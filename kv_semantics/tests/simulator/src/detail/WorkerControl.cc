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

#include "detail/WorkerControl.h"
#include <chrono>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "IoData.h"
#include "IoWorker.h"

namespace sim::detail {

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

namespace {

io::Opcode OpcodeFromName(std::string_view name)
{
    for (const auto opcode :
         {io::Opcode::kStore, io::Opcode::kRetrieve, io::Opcode::kDelete, io::Opcode::kExist,
          io::Opcode::kBatchStore, io::Opcode::kBatchRetrieve, io::Opcode::kKeepAlive}) {
        if (OpcodeName(opcode) == name) { return opcode; }
    }
    throw std::invalid_argument("unknown opcode " + std::string(name));
}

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

io::Key KeyFromHex(std::string_view hex)
{
    const auto digit = [&hex](std::size_t index) {
        const auto value = hex[index];
        if (value >= '0' && value <= '9') { return static_cast<std::uint8_t>(value - '0'); }
        if (value >= 'a' && value <= 'f') { return static_cast<std::uint8_t>(value - 'a' + 10); }
        throw std::invalid_argument("not a hex key: " + std::string(hex));
    };
    if (hex.size() != io::kKeyBytes * 2) {
        throw std::invalid_argument("a key is " + std::to_string(io::kKeyBytes * 2) +
                                    " hex digits");
    }
    io::Key key{};
    for (std::size_t index = 0; index < key.size(); ++index) {
        key[index] = static_cast<std::uint8_t>(digit(index * 2) << 4 | digit(index * 2 + 1));
    }
    return key;
}

// The batch opcodes, by name or by wire value. The device rejects anything
// else, because only they carry per key results.
io::Opcode BatchOpcodeOf(const nlohmann::json& value)
{
    if (value.is_number_unsigned()) { return static_cast<io::Opcode>(value.get<std::uint8_t>()); }
    const auto name = value.get<std::string>();
    for (const auto opcode : {io::Opcode::kBatchStore, io::Opcode::kBatchRetrieve}) {
        if (OpcodeName(opcode) == name) { return opcode; }
    }
    throw std::invalid_argument("forced entry results apply to batch opcodes only");
}

io::MembershipPolicy PolicyOf(const std::string& name)
{
    if (name == "permissive") { return io::MembershipPolicy::kPermissive; }
    if (name == "strict") { return io::MembershipPolicy::kStrict; }
    throw std::invalid_argument("unknown membership policy " + name);
}

std::uint32_t NamespaceIdOf(const nlohmann::json& value)
{
    if (value.is_string()) { return io::NamespaceId(value.get<std::string>()); }
    if (value.is_number_unsigned()) { return value.get<std::uint32_t>(); }
    throw std::invalid_argument("a namespace is a name or an id");
}

nlohmann::json ViolationJson(const io::ViolationRecord& violation)
{
    return {
        {iocmd::field::Sequence,    violation.sequence          },
        {iocmd::field::Node,        violation.node              },
        {iocmd::field::NamespaceId, violation.namespaceId       },
        {iocmd::field::Opcode,      OpcodeName(violation.opcode)},
        {iocmd::field::Cid,         violation.cid               },
        {iocmd::field::Key,         KeyHex(violation.key)       },
    };
}

nlohmann::json RequestJson(const io::RequestRecord& record)
{
    nlohmann::json keys = nlohmann::json::array();
    for (const auto& key : record.keys) { keys.push_back(KeyHex(key)); }
    return {
        {iocmd::field::Sequence,    record.sequence          },
        {iocmd::field::Node,        record.node              },
        {iocmd::field::NamespaceId, record.namespaceId       },
        {iocmd::field::Opcode,      OpcodeName(record.opcode)},
        {iocmd::field::Cid,         record.cid               },
        {iocmd::field::Key,         KeyHex(record.key)       },
        {iocmd::field::Length,      record.length            },
        {iocmd::field::Status,      record.status            },
        {iocmd::field::Matched,     record.matched           },
        {iocmd::field::Keys,        keys                     },
    };
}

}  // namespace

std::string OpcodeName(io::Opcode opcode)
{
    switch (opcode) {
        case io::Opcode::kStore: return "store";
        case io::Opcode::kRetrieve: return "retrieve";
        case io::Opcode::kDelete: return "delete";
        case io::Opcode::kExist: return "exist";
        case io::Opcode::kBatchStore: return "batchStore";
        case io::Opcode::kBatchRetrieve: return "batchRetrieve";
        case io::Opcode::kKeepAlive: return "keepAlive";
        default: return "unknown";
    }
}

// The records an answer carries, read back into the shapes the in-process
// device uses, so a case that talks to a node process asserts the way a case
// that talks to the device in process does.
io::ViolationRecord ViolationFromJson(const nlohmann::json& item)
{
    io::ViolationRecord record;
    record.sequence = item.at(iocmd::field::Sequence).get<std::uint64_t>();
    record.node = item.at(iocmd::field::Node).get<std::uint32_t>();
    record.namespaceId = item.at(iocmd::field::NamespaceId).get<std::uint32_t>();
    record.opcode = OpcodeFromName(item.at(iocmd::field::Opcode).get<std::string>());
    record.cid = item.at(iocmd::field::Cid).get<std::uint16_t>();
    record.key = KeyFromHex(item.at(iocmd::field::Key).get<std::string>());
    return record;
}

io::RequestRecord RequestFromJson(const nlohmann::json& item)
{
    io::RequestRecord record;
    record.sequence = item.at(iocmd::field::Sequence).get<std::uint64_t>();
    record.node = item.at(iocmd::field::Node).get<std::uint32_t>();
    record.namespaceId = item.at(iocmd::field::NamespaceId).get<std::uint32_t>();
    record.opcode = OpcodeFromName(item.at(iocmd::field::Opcode).get<std::string>());
    record.cid = item.at(iocmd::field::Cid).get<std::uint16_t>();
    record.key = KeyFromHex(item.at(iocmd::field::Key).get<std::string>());
    record.length = item.at(iocmd::field::Length).get<std::uint32_t>();
    record.status = item.at(iocmd::field::Status).get<std::uint16_t>();
    record.matched = item.at(iocmd::field::Matched).get<std::uint32_t>();
    for (const auto& key : item.at(iocmd::field::Keys)) {
        record.keys.push_back(KeyFromHex(key.get<std::string>()));
    }
    return record;
}

WorkerControl::WorkerControl(std::uint32_t id, io::Endpoint endpoint, io::MemoryIoBackend& backend)
    : id_(id), endpoint_(std::move(endpoint)), backend_(backend)
{
    // A node process serves exactly what its control channel declared, so
    // until the first declaration it serves nothing and records every request
    // as a violation.
    backend_.SetServedNamespaces({});
}

const std::vector<std::pair<std::string_view, WorkerControl::Handler>>& WorkerControl::Handlers()
{
    static const std::vector<std::pair<std::string_view, Handler>> handlers = {
        {iocmd::SetNamespaces,           &WorkerControl::SetNamespaces          },
        {iocmd::SetBusy,                 &WorkerControl::SetBusy                },
        {iocmd::SetLinkFailure,          &WorkerControl::SetLinkFailure         },
        {iocmd::SetDelay,                &WorkerControl::SetDelay               },
        {iocmd::SetDropCompletions,      &WorkerControl::SetDropCompletions     },
        {iocmd::SetForcedEntryResult,    &WorkerControl::SetForcedEntryResult   },
        {iocmd::ClearForcedEntryResults, &WorkerControl::ClearForcedEntryResults},
        {iocmd::SetMembershipPolicy,     &WorkerControl::SetMembershipPolicy    },
        {iocmd::Status,                  &WorkerControl::Status                 },
        {iocmd::Violations,              &WorkerControl::Violations             },
        {iocmd::Requests,                &WorkerControl::Requests               },
    };
    return handlers;
}

WorkerControl::Json WorkerControl::Apply(const Json& request)
{
    const auto& op = request.at(iocmd::Op).get_ref<const std::string&>();
    for (const auto& [name, handler] : Handlers()) {
        if (op == name) { return (this->*handler)(request); }
    }
    throw std::runtime_error("Unsupported command " + op);
}

WorkerControl::Json WorkerControl::SetNamespaces(const Json& request)
{
    io::NodeSet ids;
    for (const auto& entry : request.at(iocmd::field::Namespaces)) {
        ids.insert(NamespaceIdOf(entry));
    }
    // This node serves the declared namespaces and nothing else: the device
    // records a violation for a request that names any other one, and an empty
    // declaration says it serves nothing.
    backend_.SetServedNamespaces(ids);
    served_ = std::move(ids);

    Json result = Json::array();
    for (const auto id : served_) { result.push_back(id); }
    return result;
}

WorkerControl::Json WorkerControl::SetBusy(const Json& request)
{
    backend_.SetBusy(request.at(iocmd::field::Busy).get<bool>());
    return true;
}

WorkerControl::Json WorkerControl::SetLinkFailure(const Json& request)
{
    // A node process holds one node, so the link failure is its own.
    backend_.SetNodeLinkFailure(id_, request.at(iocmd::field::Failed).get<bool>());
    return true;
}

WorkerControl::Json WorkerControl::SetDelay(const Json& request)
{
    const auto milliseconds = request.at(iocmd::field::Milliseconds).get<std::int64_t>();
    if (milliseconds < 0) { throw std::invalid_argument("a delay cannot be negative"); }
    backend_.SetDelay(std::chrono::milliseconds(milliseconds));
    return true;
}

WorkerControl::Json WorkerControl::SetDropCompletions(const Json& request)
{
    backend_.SetDropCompletions(request.at(iocmd::field::Drop).get<bool>());
    return true;
}

WorkerControl::Json WorkerControl::SetForcedEntryResult(const Json& request)
{
    backend_.SetForcedEntryResult(BatchOpcodeOf(request.at(iocmd::field::Opcode)),
                                  request.at(iocmd::field::Code).get<std::uint8_t>());
    return true;
}

WorkerControl::Json WorkerControl::ClearForcedEntryResults(const Json&)
{
    backend_.ClearForcedEntryResults();
    return true;
}

WorkerControl::Json WorkerControl::SetMembershipPolicy(const Json& request)
{
    backend_.SetMembershipPolicy(PolicyOf(request.at(iocmd::field::Policy).get<std::string>()));
    return true;
}

WorkerControl::Json WorkerControl::Status(const Json&)
{
    Json namespaces = Json::array();
    for (const auto id : served_) { namespaces.push_back(id); }
    return {
        {iocmd::field::Node,       id_                               },
        {iocmd::field::Ip,         endpoint_.ip                      },
        {iocmd::field::Port,       endpoint_.port                    },
        {iocmd::field::Namespaces, namespaces                        },
        {iocmd::field::Entries,    backend_.Store().CountForNode(id_)},
    };
}

// The control channel carries one packet per reply, so a reader that wants a
// whole journal asks for it in pages: everything after since, at most limit
// records, and limit 0 means all of them.
WorkerControl::Json WorkerControl::Violations(const Json& request)
{
    const auto since = request.value(iocmd::field::Since, std::uint64_t{0});
    const auto limit = request.value(iocmd::field::Limit, std::uint64_t{0});
    Json result = Json::array();
    for (const auto& violation : backend_.Violations()) {
        if (violation.sequence <= since) { continue; }
        result.push_back(ViolationJson(violation));
        if (limit != 0 && result.size() >= limit) { break; }
    }
    return result;
}

WorkerControl::Json WorkerControl::Requests(const Json& request)
{
    const auto since = request.value(iocmd::field::Since, std::uint64_t{0});
    const auto limit = request.value(iocmd::field::Limit, std::uint64_t{0});
    Json result = Json::array();
    for (const auto& record : backend_.Store().Requests()) {
        if (record.sequence <= since) { continue; }
        result.push_back(RequestJson(record));
        if (limit != 0 && result.size() >= limit) { break; }
    }
    return result;
}

}  // namespace sim::detail
