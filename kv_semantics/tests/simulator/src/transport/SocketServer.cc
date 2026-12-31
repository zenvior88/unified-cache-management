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

#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <memory>
#include <mutex>
#include <netinet/in.h>
#include <optional>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>
#include "IoBackend.h"
#include "IoData.h"
#include "IoWire.h"
#include "IoWorker.h"
#include "detail/DataPlaneWorker.h"
#include "detail/MemoryIoBackend.h"
#include "detail/Process.h"

using namespace sim;

namespace {
io::SocketFrame Completion(uint32_t id, const io::SocketFrame& frame, const io::Cqe& cqe,
                           std::size_t resultDwords)
{
    // The dword grid of an answer is the flag buffer a client of this request
    // reads: the head, the per key result area, and dword 3 published last.
    // It is never smaller than what the completion itself carries.
    io::Dwords dwords(std::max(io::kCqeDwords + resultDwords, io::kCqeDwords + cqe.result.size()),
                      0);
    io::PublishCqe(dwords.data(), cqe);

    io::SocketFrame answer;
    answer.nodeId = id;
    answer.cid = cqe.cid;
    // The segments and the payload are the request's, so the client can map the
    // bytes the device wrote back onto its own memory.
    answer.sqe = std::move(dwords);
    answer.segments = frame.segments;
    answer.payload = frame.payload;
    return answer;
}

std::optional<io::SocketFrame> Answer(detail::DataPlaneWorker& node, io::SocketFrame& frame)
{
    std::lock_guard lock(node.mutex);
    // The backend resolves the node from the connection, so the node id of a
    // frame is informational. The answer names the node that served it.
    if (frame.nodeId != node.id) {
        std::cerr << "kv-dataplane-worker: a frame for node " << frame.nodeId << " reached node "
                  << node.id << '\n';
    }

    io::IoRequest submitted;
    submitted.handle = node.handle;
    submitted.sqe = frame.sqe.data();
    submitted.sqeDwords = frame.sqe.size();
    submitted.data = frame.payload.data();
    submitted.dataCapacity = frame.payload.size();
    submitted.resolve = io::MakeFrameResolver(frame);

    io::Cqe cqe;
    std::size_t resultDwords = 0;
    try {
        const auto sqe = io::DecodeSqe(submitted.sqe, submitted.sqeDwords);
        // The production client reads the per key result area for every batch
        // completion, so an answer carries all of it.
        resultDwords = io::ResultDwords(sqe.opcode, sqe.batchNumber);
        const auto answer = node.backend.Submit(submitted);
        if (!answer.has_value()) { return std::nullopt; }
        cqe = *answer;
    } catch (const io::UnsupportedOpcode&) {
        cqe.cid = frame.cid;
        cqe.status = io::kStatusInvalidCommandOpcode;
    } catch (const io::InvalidField&) {
        cqe.cid = frame.cid;
        cqe.status = io::kStatusInvalidField;
    } catch (const std::exception& error) {
        std::cerr << "kv-dataplane-worker: request failed: " << error.what() << '\n';
        cqe.cid = frame.cid;
        cqe.status = io::kStatusInternalError;
    }
    return Completion(node.id, frame, cqe, resultDwords);
}

// One client connection: answer frames until the client closes the channel or
// sends something that is not a frame.
void ServeConnection(std::shared_ptr<detail::DataPlaneWorker> node, int fd)
{
    try {
        // The channel owns the descriptor and closes it when it goes away.
        detail::FrameChannel channel{fd};
        for (;;) {
            auto request = channel.Receive();
            if (!request.has_value()) { break; }
            const auto answer = Answer(*node, *request);
            // A dropped completion is answered with nothing, which the client
            // sees as a timeout.
            if (answer.has_value()) { channel.Send(*answer); }
        }
    } catch (const std::exception& error) {
        std::cerr << "kv-dataplane-worker: data connection closed: " << error.what() << '\n';
    }
}

struct Listener {
    explicit Listener(const io::Endpoint& endpoint);
    ~Listener() { ::close(fd_); }
    Listener(const Listener&) = delete;
    Listener& operator=(const Listener&) = delete;
    io::Endpoint endpoint_;
    int fd_{-1};
};

Listener::Listener(const io::Endpoint& endpoint)
{
    fd_ = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd_ < 0) { throw std::runtime_error(detail::WithErrno("cannot open the data socket")); }
    try {
        // A restarted node takes its endpoint back while connections of the
        // previous process are still in TIME_WAIT.
        const int reuse = 1;
        if (::setsockopt(fd_, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse) != 0) {
            throw std::runtime_error(detail::WithErrno("cannot reuse the data endpoint"));
        }
        sockaddr_in address{};
        address.sin_family = AF_INET;
        address.sin_port = htons(endpoint.port);
        if (::inet_pton(AF_INET, endpoint.ip.c_str(), &address.sin_addr) != 1) {
            throw std::runtime_error("not an IPv4 data endpoint: " + endpoint.ip);
        }
        if (::bind(fd_, reinterpret_cast<sockaddr*>(&address), sizeof address) != 0) {
            throw std::runtime_error(detail::WithErrno("cannot bind the data endpoint"));
        }
        if (::listen(fd_, 16) != 0) {
            throw std::runtime_error(detail::WithErrno("cannot listen on the data endpoint"));
        }
        socklen_t length = sizeof address;
        if (::getsockname(fd_, reinterpret_cast<sockaddr*>(&address), &length) != 0) {
            throw std::runtime_error(detail::WithErrno("cannot read the data endpoint"));
        }
        endpoint_ = {endpoint.ip, ntohs(address.sin_port)};
    } catch (...) {
        ::close(fd_);
        throw;
    }
}

}  // namespace

void sim::detail::RunSocket(int fd, const Json& init, const io::Endpoint& endpoint)
{
    Listener listener(endpoint);
    auto node = std::make_shared<DataPlaneWorker>(fd, init, listener.endpoint_);
    node->Ready();
    pollfd channels[] = {
        {fd,           POLLIN, 0},
        {listener.fd_, POLLIN, 0}
    };
    for (;;) {
        if (::poll(channels, 2, -1) < 0) {
            if (errno == EINTR) continue;
            throw std::runtime_error(WithErrno("cannot poll data channels"));
        }
        if (channels[0].revents && !node->Service()) return;
        if (!channels[1].revents) continue;
        const int connection = ::accept4(listener.fd_, nullptr, nullptr, SOCK_CLOEXEC);
        if (connection < 0) {
            if (errno == EINTR || errno == EAGAIN || errno == ECONNABORTED) { continue; }
            throw std::runtime_error(detail::WithErrno("cannot accept a data connection"));
        }
        std::thread(ServeConnection, node, connection).detach();
    }
}
