/**
 * MIT License
 *
 * Copyright (c) 2026 Huawei Technologies Co., Ltd. All rights reserved.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
 * SOFTWARE.
 * */

// One data-plane node process: a MemoryIoBackend with its own store, its own
// serving relation and its own faults, reachable over two channels.
//
// Data channel. A stream socket on the endpoint of the init packet. Every
// message is an io::IoFrame, prefixed by its byte count as detail/IoWorker.h
// describes: the SQE dword grid, the client memory segments the request refers
// to, and the bytes behind them. The device resolves request addresses into
// those bytes, so it never needs client memory. The answer is the same frame
// shape with the completion in place of the SQE: the flag buffer a client of
// the request reads, so its per key results travel with it.
//
// Control channel. The descriptor in the last argument, which detail::Process
// hands to a worker. It carries one JSON packet per message, like the Agent
// workers: an init packet, then requests answered with {"result": ...} or
// {"error": ...}.
//
// Usage: kv-memory-io-backend-worker <control-fd>
//   init     {"id": 3, "address": "127.20.1.13:6810"}   port 0 picks a free one
//   request  {"op": "setNamespaces", "namespaces": ["images", 7]}
//            {"op": "setBusy", "busy": true}
//            {"op": "setLinkFailure", "failed": true}
//            {"op": "setDelay", "ms": 50}
//            {"op": "setDropCompletions", "drop": true}
//            {"op": "setForcedEntryResult", "opcode": "batchStore", "code": 3}
//            {"op": "clearForcedEntryResults"}
//            {"op": "setMembershipPolicy", "policy": "strict"}
//            {"op": "status"}
//            {"op": "violations", "since": 0}
//            {"op": "requests", "since": 0, "limit": 500}
// A namespace is a name, which the client turns into the id it puts into the
// request, or the id itself. The wire contract of both channels lives in
// detail/IoWorker.h.

#include <algorithm>
#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <optional>
#include <poll.h>
#include <set>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>
#include "IoBackend.h"
#include "IoWorker.h"
#include "detail/IoData.h"
#include "detail/IoWire.h"
#include "detail/MemoryIoBackend.h"
#include "detail/Process.h"

namespace {
using Json = nlohmann::json;
namespace cmd = ucm::kv::simulator::detail::iocmd;
namespace io = ucm::kv::simulator::io;
using ucm::kv::simulator::detail::ReceiveFrame;
using ucm::kv::simulator::detail::receivePacket;
using ucm::kv::simulator::detail::SendFrame;
using ucm::kv::simulator::detail::sendPacket;
using ucm::kv::simulator::detail::WithErrno;

constexpr int kBacklog = 16;
// Bounds the wait for a connection, so the accept loop notices the stop flag.
constexpr int kAcceptWaitMs = 100;

// MemoryIoBackend leaves a namespace without members unconstrained, while a
// node process knows exactly which namespaces it serves. A namespace outside
// that set is therefore pinned to a member that is not this node, which is what
// makes a request for it a recorded violation. The placeholder can never
// answer: the node table of this process resolves connections to this node.
constexpr std::uint32_t kElsewhereNode = 0xFFFFFFFFU;

std::string KeyHex(const io::Key& key)
{
    static const char digits[] = "0123456789abcdef";
    std::string text;
    for (const auto byte : key) {
        text.push_back(digits[byte >> 4]);
        text.push_back(digits[byte & 0xF]);
    }
    return text;
}

std::string OpcodeName(io::Opcode opcode)
{
    switch (opcode) {
        case io::Opcode::kStore: return "store";
        case io::Opcode::kRetrieve: return "retrieve";
        case io::Opcode::kDelete: return "delete";
        case io::Opcode::kExist: return "exist";
        case io::Opcode::kBatchStore: return "batchStore";
        case io::Opcode::kBatchRetrieve: return "batchRetrieve";
        default: return "unknown";
    }
}

// The batch opcodes, by name or by wire value. The backend rejects anything
// else, because only they carry per key results.
io::Opcode OpcodeOf(const Json& value)
{
    if (value.is_number_unsigned()) { return static_cast<io::Opcode>(value.get<std::uint8_t>()); }
    const auto name = value.get<std::string>();
    for (const auto opcode : {io::Opcode::kBatchStore, io::Opcode::kBatchRetrieve}) {
        if (OpcodeName(opcode) == name) { return opcode; }
    }
    throw std::invalid_argument("forced entry results apply to batch opcodes only");
}

// The per key result area a request of this opcode and batch size occupies in a
// client flag buffer. The production client reads that area for every batch
// completion, so an answer carries all of it.
std::size_t ResultDwords(io::Opcode opcode, std::uint16_t batchNumber)
{
    switch (opcode) {
        case io::Opcode::kDelete:
        case io::Opcode::kExist:
            return io::PackResultBits(std::vector<bool>(batchNumber, false)).size();
        case io::Opcode::kBatchStore:
        case io::Opcode::kBatchRetrieve:
            return io::PackResultNibbles(std::vector<std::uint8_t>(batchNumber, 0)).size();
        default: return 0;
    }
}

io::MembershipPolicy PolicyOf(const std::string& name)
{
    if (name == "permissive") { return io::MembershipPolicy::kPermissive; }
    if (name == "strict") { return io::MembershipPolicy::kStrict; }
    throw std::invalid_argument("unknown membership policy " + name);
}

std::uint32_t NamespaceIdOf(const Json& value)
{
    if (value.is_string()) { return io::NamespaceId(value.get<std::string>()); }
    if (value.is_number_unsigned()) { return value.get<std::uint32_t>(); }
    throw std::invalid_argument("a namespace is a name or an id");
}

io::Endpoint EndpointOf(const std::string& address)
{
    const auto colon = address.rfind(':');
    if (colon == std::string::npos) {
        throw std::invalid_argument("an endpoint is ip:port, not " + address);
    }
    const auto port = std::stoul(address.substr(colon + 1));
    if (port > 0xFFFF) { throw std::invalid_argument("port out of range in " + address); }
    return {address.substr(0, colon), static_cast<std::uint16_t>(port)};
}

// The node table key the backend builds from an endpoint.
io::MemoryIoBackend::NodeTable NodeTableOf(const io::Endpoint& endpoint, std::uint32_t id)
{
    return {
        {endpoint.ip + ":" + std::to_string(endpoint.port), id}
    };
}

Json ViolationJson(const io::ViolationRecord& violation)
{
    return {
        {"sequence",    violation.sequence          },
        {"node",        violation.node              },
        {"namespaceId", violation.namespaceId       },
        {"opcode",      OpcodeName(violation.opcode)},
        {"cid",         violation.cid               },
        {"key",         KeyHex(violation.key)       },
    };
}

Json RequestJson(const io::RequestRecord& record)
{
    Json keys = Json::array();
    for (const auto& key : record.keys) { keys.push_back(KeyHex(key)); }
    return {
        {"sequence",    record.sequence          },
        {"node",        record.node              },
        {"namespaceId", record.namespaceId       },
        {"opcode",      OpcodeName(record.opcode)},
        {"cid",         record.cid               },
        {"key",         KeyHex(record.key)       },
        {"length",      record.length            },
        {"status",      record.status            },
        {"matched",     record.matched           },
        {"keys",        keys                     },
    };
}

// The device this process owns: one backend, one node id, one connection to
// that node. MemoryIoBackend keeps plain containers, so every call is
// serialized. A delayed request therefore delays the whole node, which is what
// a slow device looks like.
class Node {
public:
    Node(std::uint32_t id, const io::Endpoint& endpoint);

    // Runs one request frame and returns the answer frame, or std::nullopt
    // when the completion is dropped on purpose.
    std::optional<io::IoFrame> Answer(io::IoFrame& frame);

    // Applies one control request and returns its result.
    Json Control(const Json& request);

private:
    io::IoFrame Completion(const io::IoFrame& frame, const io::Cqe& cqe,
                           std::size_t resultDwords) const;
    Json SetNamespaces(const Json& namespaces);
    Json Status() const;
    Json Violations(std::uint64_t since, std::uint64_t limit) const;
    Json Requests(std::uint64_t since, std::uint64_t limit) const;

    const std::uint32_t id_;
    const io::Endpoint endpoint_;
    std::mutex mutex_;
    io::MemoryIoBackend backend_;
    io::Handle handle_{io::kInvalidHandle};
    // The namespaces the control channel declared as served by this node.
    std::set<std::uint32_t> served_;
};

Node::Node(std::uint32_t id, const io::Endpoint& endpoint)
    : id_(id), endpoint_(endpoint), backend_(NodeTableOf(endpoint, id))
{
    if (id == kElsewhereNode) { throw std::invalid_argument("node id is reserved"); }
    handle_ = backend_.Connect(endpoint_);
}

std::optional<io::IoFrame> Node::Answer(io::IoFrame& frame)
{
    std::lock_guard lock(mutex_);
    // The backend resolves the node from the connection, so the node id of a
    // frame is informational. The answer names the node that served it.
    if (frame.nodeId != id_) {
        std::cerr << "kv-memory-io-backend-worker: a frame for node " << frame.nodeId
                  << " reached node " << id_ << '\n';
    }

    io::IoRequest submitted;
    submitted.handle = handle_;
    submitted.sqe = frame.sqe.data();
    submitted.sqeDwords = frame.sqe.size();
    submitted.data = frame.payload.data();
    submitted.dataCapacity = frame.payload.size();
    submitted.resolve = io::MakeFrameResolver(frame);

    io::Cqe cqe;
    std::size_t resultDwords = 0;
    try {
        const auto sqe = io::DecodeSqe(submitted.sqe, submitted.sqeDwords);
        resultDwords = ResultDwords(sqe.opcode, sqe.batchNumber);
        // This node serves the declared namespaces and nothing else, so a
        // request for another one is a violation the backend has to record.
        if (served_.count(sqe.namespaceId) == 0) {
            backend_.SetMembers(sqe.namespaceId, {kElsewhereNode});
        }
        const auto answer = backend_.Submit(submitted);
        if (!answer.has_value()) { return std::nullopt; }
        cqe = *answer;
    } catch (const std::invalid_argument&) {
        // A request the device cannot decode is refused with the status the
        // strict policy uses for a request it does not accept.
        cqe.cid = frame.cid;
        cqe.status = io::kStatusInvalidField;
    } catch (const std::exception& error) {
        std::cerr << "kv-memory-io-backend-worker: request failed: " << error.what() << '\n';
        cqe.cid = frame.cid;
        cqe.status = io::kStatusInternalError;
    }
    return Completion(frame, cqe, resultDwords);
}

io::IoFrame Node::Completion(const io::IoFrame& frame, const io::Cqe& cqe,
                             std::size_t resultDwords) const
{
    // The dword grid of an answer is the flag buffer a client of this request
    // reads: the head, the per key result area, and dword 3 published last.
    // It is never smaller than what the completion itself carries.
    std::vector<std::uint32_t> dwords(
        std::max(io::kCqeDwords + resultDwords, io::kCqeDwords + cqe.result.size()), 0);
    io::PublishCqe(dwords.data(), cqe);

    io::IoFrame answer;
    answer.nodeId = id_;
    answer.cid = cqe.cid;
    // The segments and the payload are the request's, so the client can map the
    // bytes the device wrote back onto its own memory.
    answer.sqe = std::move(dwords);
    answer.segments = frame.segments;
    answer.payload = frame.payload;
    return answer;
}

Json Node::Control(const Json& request)
{
    std::lock_guard lock(mutex_);
    const auto& op = request.at(cmd::Op).get_ref<const std::string&>();
    if (op == cmd::SetNamespaces) { return SetNamespaces(request.at("namespaces")); }
    if (op == cmd::SetBusy) {
        backend_.SetBusy(request.at("busy").get<bool>());
        return true;
    }
    if (op == cmd::SetLinkFailure) {
        // A node process holds one node, so the link failure is its own.
        backend_.SetNodeLinkFailure(id_, request.at("failed").get<bool>());
        return true;
    }
    if (op == cmd::SetDelay) {
        const auto milliseconds = request.at("ms").get<std::int64_t>();
        if (milliseconds < 0) { throw std::invalid_argument("a delay cannot be negative"); }
        backend_.SetDelay(std::chrono::milliseconds(milliseconds));
        return true;
    }
    if (op == cmd::SetDropCompletions) {
        backend_.SetDropCompletions(request.at("drop").get<bool>());
        return true;
    }
    if (op == cmd::SetForcedEntryResult) {
        backend_.SetForcedEntryResult(OpcodeOf(request.at("opcode")),
                                      request.at("code").get<std::uint8_t>());
        return true;
    }
    if (op == cmd::ClearForcedEntryResults) {
        backend_.ClearForcedEntryResults();
        return true;
    }
    if (op == cmd::SetMembershipPolicy) {
        backend_.SetMembershipPolicy(PolicyOf(request.at("policy").get<std::string>()));
        return true;
    }
    if (op == cmd::Status) { return Status(); }
    if (op == cmd::Violations) {
        return Violations(request.value("since", std::uint64_t{0}),
                          request.value("limit", std::uint64_t{0}));
    }
    if (op == cmd::Requests) {
        return Requests(request.value("since", std::uint64_t{0}),
                        request.value("limit", std::uint64_t{0}));
    }
    throw std::runtime_error("Unsupported command " + op);
}

Json Node::SetNamespaces(const Json& namespaces)
{
    std::set<std::uint32_t> ids;
    for (const auto& entry : namespaces) { ids.insert(NamespaceIdOf(entry)); }
    for (const auto id : ids) { backend_.SetMembers(id, {id_}); }
    served_ = std::move(ids);

    Json result = Json::array();
    for (const auto id : served_) { result.push_back(id); }
    return result;
}

Json Node::Status() const
{
    Json namespaces = Json::array();
    for (const auto id : served_) { namespaces.push_back(id); }
    return {
        {"node",       id_                               },
        {"ip",         endpoint_.ip                      },
        {"port",       endpoint_.port                    },
        {"namespaces", namespaces                        },
        {"entries",    backend_.Store().CountForNode(id_)},
    };
}

// The control channel carries one packet per reply, so a reader that wants a
// whole journal asks for it in pages: everything after since, at most limit
// records, and limit 0 means all of them.
Json Node::Violations(std::uint64_t since, std::uint64_t limit) const
{
    Json result = Json::array();
    for (const auto& violation : backend_.Violations()) {
        if (violation.sequence <= since) { continue; }
        result.push_back(ViolationJson(violation));
        if (limit != 0 && result.size() >= limit) { break; }
    }
    return result;
}

Json Node::Requests(std::uint64_t since, std::uint64_t limit) const
{
    Json result = Json::array();
    for (const auto& record : backend_.Store().Requests()) {
        if (record.sequence <= since) { continue; }
        result.push_back(RequestJson(record));
        if (limit != 0 && result.size() >= limit) { break; }
    }
    return result;
}

// One client connection: answer frames until the client closes the channel or
// sends something that is not a frame.
void ServeConnection(std::shared_ptr<Node> node, int fd)
{
    try {
        for (;;) {
            auto request = ReceiveFrame(fd);
            if (!request.has_value()) { break; }
            const auto answer = node->Answer(*request);
            // A dropped completion is answered with nothing, which the client
            // sees as a timeout.
            if (answer.has_value()) { SendFrame(fd, *answer); }
        }
    } catch (const std::exception& error) {
        std::cerr << "kv-memory-io-backend-worker: data connection closed: " << error.what()
                  << '\n';
    }
    ::close(fd);
}

// Accepts data connections and gives each one a thread. A connection that is
// already open ends with the process, which is what a node process does once
// its control channel closes.
class Listener {
public:
    explicit Listener(const io::Endpoint& endpoint);
    ~Listener();
    Listener(const Listener&) = delete;
    Listener& operator=(const Listener&) = delete;

    // The endpoint the listener is bound to, which is the requested one unless
    // the request asked for a free port.
    const io::Endpoint& Endpoint() const { return endpoint_; }

    void Start(std::shared_ptr<Node> node);
    void Stop();

private:
    void Accept(const std::shared_ptr<Node>& node);

    io::Endpoint endpoint_;
    int fd_{-1};
    std::atomic<bool> stopping_{false};
    std::thread thread_;
};

Listener::Listener(const io::Endpoint& endpoint)
{
    fd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd_ < 0) { throw std::runtime_error(WithErrno("cannot open the data socket")); }
    try {
        // A restarted node takes its endpoint back while connections of the
        // previous process are still in TIME_WAIT.
        const int reuse = 1;
        if (::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse) != 0) {
            throw std::runtime_error(WithErrno("cannot reuse the data endpoint"));
        }
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(endpoint.port);
        if (::inet_pton(AF_INET, endpoint.ip.c_str(), &address.sin_addr) != 1) {
            throw std::runtime_error("not an IPv4 data endpoint: " + endpoint.ip);
        }
        if (::bind(fd_, reinterpret_cast<sockaddr*>(&address), sizeof address) != 0) {
            throw std::runtime_error(WithErrno("cannot bind the data endpoint"));
        }
        if (::listen(fd_, kBacklog) != 0) {
            throw std::runtime_error(WithErrno("cannot listen on the data endpoint"));
        }
        socklen_t length = sizeof address;
        if (::getsockname(fd_, reinterpret_cast<sockaddr*>(&address), &length) != 0) {
            throw std::runtime_error(WithErrno("cannot read the data endpoint"));
        }
        endpoint_ = {endpoint.ip, ntohs(address.sin_port)};
    } catch (...) {
        ::close(fd_);
        throw;
    }
}

Listener::~Listener()
{
    Stop();
    ::close(fd_);
}

void Listener::Start(std::shared_ptr<Node> node)
{
    thread_ = std::thread([this, node = std::move(node)] {
        try {
            Accept(node);
        } catch (const std::exception& error) {
            std::cerr << "kv-memory-io-backend-worker: data channel stopped: " << error.what()
                      << '\n';
        }
    });
}

void Listener::Stop()
{
    if (!thread_.joinable()) { return; }
    stopping_.store(true);
    thread_.join();
}

void Listener::Accept(const std::shared_ptr<Node>& node)
{
    while (!stopping_.load()) {
        pollfd waiting{fd_, POLLIN, 0};
        const int ready = ::poll(&waiting, 1, kAcceptWaitMs);
        if (ready < 0) {
            if (errno == EINTR) { continue; }
            throw std::runtime_error(WithErrno("cannot wait for a data connection"));
        }
        if (ready == 0) { continue; }
        const int connection = ::accept4(fd_, nullptr, nullptr, SOCK_CLOEXEC);
        if (connection < 0) {
            if (errno == EINTR || errno == EAGAIN || errno == ECONNABORTED) { continue; }
            throw std::runtime_error(WithErrno("cannot accept a data connection"));
        }
        std::thread(ServeConnection, node, connection).detach();
    }
}

// Control loop of the Agent workers: one JSON packet per message, a ready reply
// for the init packet, then one reply per request.
template <class Action>
void serve(int fd, Action action)
{
    sendPacket(fd, {
                       {"result", true}
    });
    for (;;) {
        const auto request = receivePacket(fd, -1);
        if (request.is_null()) { return; }
        try {
            sendPacket(fd, {
                               {"result", action(request)}
            });
        } catch (const std::exception& error) {
            sendPacket(fd, {
                               {"error", error.what()}
            });
        }
    }
}

}  // namespace

int main(int argc, char** argv)
{
    // detail::Process appends the control descriptor after the arguments of its
    // caller, so it is the last one.
    if (argc < 2) {
        std::cerr << "usage: kv-memory-io-backend-worker <control-fd>\n";
        return 2;
    }
    const int control = std::atoi(argv[argc - 1]);
    try {
        const auto init = receivePacket(control, -1);
        if (init.is_null()) { throw std::runtime_error("no init packet on the control channel"); }
        Listener listener(EndpointOf(init.at("address").get<std::string>()));
        auto node = std::make_shared<Node>(init.at("id").get<std::uint32_t>(), listener.Endpoint());
        listener.Start(node);
        serve(control, [&](const Json& request) { return node->Control(request); });
        return 0;
    } catch (const std::exception& error) {
        try {
            sendPacket(control, {
                                    {"error", error.what()}
            });
        } catch (...) {
        }
        return 1;
    }
}
