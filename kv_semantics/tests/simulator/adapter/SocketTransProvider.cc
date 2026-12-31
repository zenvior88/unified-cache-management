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

#include "adapter/SocketTransProvider.h"
#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <utility>
#include "IoBackend.h"

namespace sim::adapter {

namespace {

// The shortest wait a connect gets, whatever the caller asked for.
constexpr std::uint32_t kMinConnectWaitMs = 200;

// Only the opcodes whose completion carries bytes the device read back into
// client memory. A store leaves the memory of the client exactly as it was.
bool WritesBack(io::Opcode opcode)
{
    return opcode == io::Opcode::kRetrieve || opcode == io::Opcode::kBatchRetrieve;
}

// One connection with a bounded wait, so an unreachable node fails the
// connection instead of hanging the client.
int Connect(const std::string& ip, std::uint16_t port, std::uint32_t timeoutMs)
{
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (fd < 0) { throw std::runtime_error(detail::WithErrno("cannot open a data socket")); }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    if (::inet_pton(AF_INET, ip.c_str(), &address.sin_addr) != 1) {
        ::close(fd);
        throw std::runtime_error("not an IPv4 data endpoint: " + ip);
    }
    const int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0 || ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) != 0) {
        const auto error = detail::WithErrno("cannot prepare the data socket");
        ::close(fd);
        throw std::runtime_error(error);
    }
    int failure = 0;
    if (::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof address) != 0) {
        if (errno != EINPROGRESS) {
            failure = errno;
        } else {
            // A caller that asks for no wait at all still gets a short one, so
            // a connect that is under way is not mistaken for a dead node.
            pollfd waiting{fd, POLLOUT, 0};
            const int ready =
                ::poll(&waiting, 1,
                       static_cast<int>(std::max<std::uint32_t>(timeoutMs, kMinConnectWaitMs)));
            if (ready == 0) {
                ::close(fd);
                throw std::runtime_error("the data endpoint did not answer: " +
                                         io::EndpointKey(ip, port));
            }
            if (ready < 0) {
                failure = errno;
            } else {
                socklen_t length = sizeof failure;
                if (::getsockopt(fd, SOL_SOCKET, SO_ERROR, &failure, &length) != 0) {
                    failure = errno;
                }
            }
        }
    }
    if (failure != 0) {
        const auto error = std::string("cannot connect to ") + io::EndpointKey(ip, port) + ": " +
                           std::strerror(failure);
        ::close(fd);
        throw std::runtime_error(error);
    }
    // Frames are written with blocking sends; the reader never waits for one.
    if (::fcntl(fd, F_SETFL, flags) != 0) {
        const auto error = detail::WithErrno("cannot restore the data socket");
        ::close(fd);
        throw std::runtime_error(error);
    }
    return fd;
}

}  // namespace

SocketTransProvider::SocketTransProvider(std::uint32_t nodeId) : nodeId_(nodeId) {}

SocketTransProvider::~SocketTransProvider()
{
    std::vector<std::shared_ptr<Channel>> channels;
    {
        std::lock_guard lock(mutex_);
        for (auto& entry : channels_) { channels.push_back(entry.second); }
        channels_.clear();
    }
    for (const auto& channel : channels) {
        std::lock_guard io(channel->mutex);
        CloseChannel(*channel);
    }
}

kv::Status SocketTransProvider::CreateConnection(const std::string&, const std::string& remoteIp,
                                                 uint32_t port, uint32_t qpNum, uint32_t timeout,
                                                 std::vector<ConnectionHandle>& connectionHandles)
{
    connectionHandles.clear();
    std::vector<std::shared_ptr<Channel>> opened;
    try {
        // One connection per channel, so closing a channel never takes the
        // other channels of the same node down with it.
        for (uint32_t index = 0; index < qpNum; ++index) {
            opened.push_back(std::make_shared<Channel>(
                Connect(remoteIp, static_cast<std::uint16_t>(port), timeout)));
        }
    } catch (const std::exception& error) {
        for (const auto& channel : opened) {
            std::lock_guard io(channel->mutex);
            CloseChannel(*channel);
        }
        return kv::Status::Error(kv::StatusCode::CONNECTION_ERROR, error.what());
    }
    std::lock_guard lock(mutex_);
    for (auto& channel : opened) {
        const auto token = reinterpret_cast<ConnectionHandle>(nextChannel_++);
        channels_.emplace(token, std::move(channel));
        connectionHandles.push_back(token);
    }
    return kv::Status::OK();
}

std::vector<kv::Status> SocketTransProvider::DeleteConnections(
    const std::vector<ConnectionHandle>& connectionHandles)
{
    std::vector<std::shared_ptr<Channel>> closing;
    {
        std::lock_guard lock(mutex_);
        for (const auto token : connectionHandles) {
            const auto it = channels_.find(token);
            if (it == channels_.end()) { continue; }
            closing.push_back(it->second);
            channels_.erase(it);
        }
    }
    for (const auto& channel : closing) {
        std::lock_guard io(channel->mutex);
        CloseChannel(*channel);
    }
    return std::vector<kv::Status>(connectionHandles.size(), kv::Status::OK());
}

std::vector<kv::Status> SocketTransProvider::Send(const std::vector<SendIoBatch>& ioBatches,
                                                  uint32_t, uint32_t)
{
    std::vector<kv::Status> results;
    results.reserve(ioBatches.size());
    for (const auto& batch : ioBatches) { results.push_back(SendOne(batch)); }
    return results;
}

kv::Status SocketTransProvider::SendOne(const SendIoBatch& batch)
{
    if (batch.sendBuffer == nullptr || batch.flagBuffer == nullptr || batch.len == 0) {
        return kv::Status::Error(kv::StatusCode::INVALID_ARGUMENT,
                                 "send buffer, flag buffer and length have to be set");
    }
    const auto* dwords = static_cast<const std::uint32_t*>(batch.sendBuffer);
    const auto count = static_cast<std::size_t>(batch.len / sizeof(std::uint32_t));
    io::Sqe sqe;
    try {
        sqe = io::DecodeSqe(dwords, count);
    } catch (const std::exception& error) {
        return kv::Status::Error(kv::StatusCode::INVALID_ARGUMENT, error.what());
    }

    io::SocketFrame frame;
    frame.nodeId = nodeId_;
    frame.cid = sqe.cid;
    frame.sqe.assign(dwords, dwords + count);
    try {
        Pack(frame, sqe);
    } catch (const std::exception& error) {
        return kv::Status::Error(kv::StatusCode::BUFFER_NOT_REGISTERED, error.what());
    }

    const auto channel = Find(batch.connectionHandle);
    if (channel == nullptr) {
        return kv::Status::Error(kv::StatusCode::CONNECTION_ERROR, "unknown connection");
    }
    std::lock_guard io(channel->mutex);
    if (!channel->frames.IsOpen()) {
        return kv::Status::Error(kv::StatusCode::CONNECTION_ERROR, "the channel is closed");
    }
    try {
        channel->frames.Send(frame);
    } catch (const std::exception& error) {
        CloseChannel(*channel);
        return kv::Status::Error(kv::StatusCode::IO_ERROR, error.what());
    }
    // A cid the client gave up on must not collect the answer of a later
    // request that reuses it.
    channel->pending.erase(
        std::remove_if(channel->pending.begin(), channel->pending.end(),
                       [&](const Pending& pending) { return pending.cid == frame.cid; }),
        channel->pending.end());
    channel->pending.push_back(
        Pending{sqe.cid, static_cast<std::uint32_t*>(batch.flagBuffer), WritesBack(sqe.opcode)});
    return kv::Status::OK();
}

// Copies the client ranges the request refers to into the frame, so the node
// resolves request addresses into the payload instead of client memory.
void SocketTransProvider::Pack(io::SocketFrame& frame, const io::Sqe& sqe)
{
    const auto append = [&](std::uint64_t address, std::uint32_t length) {
        if (address == 0 || length == 0) { return; }
        const auto* bytes = memory_.Resolve(address, length);
        if (bytes == nullptr) { throw std::runtime_error("the request buffer is not registered"); }
        frame.segments.push_back(
            {address, length, static_cast<std::uint32_t>(frame.payload.size())});
        frame.payload.insert(frame.payload.end(), bytes, bytes + length);
    };
    switch (sqe.opcode) {
        case io::Opcode::kStore:
        case io::Opcode::kRetrieve: append(sqe.bufferAddress, sqe.bufferLength); break;
        case io::Opcode::kBatchStore:
        case io::Opcode::kBatchRetrieve:
            for (const auto& entry : sqe.entries) { append(entry.bufferAddress, entry.length); }
            break;
        default: break;
    }
}

void SocketTransProvider::PollCompletion()
{
    std::vector<std::shared_ptr<Channel>> channels;
    {
        std::lock_guard lock(mutex_);
        channels.reserve(channels_.size());
        for (const auto& entry : channels_) { channels.push_back(entry.second); }
    }
    for (const auto& channel : channels) {
        std::lock_guard io(channel->mutex);
        if (!channel->frames.IsOpen() || channel->pending.empty()) { continue; }
        channel->frames.Drain(
            [this, &channel](const io::SocketFrame& answer) { Publish(*channel, answer); });
    }
}

void SocketTransProvider::Publish(Channel& channel, const io::SocketFrame& answer)
{
    const auto waiting =
        std::find_if(channel.pending.begin(), channel.pending.end(),
                     [&](const Pending& pending) { return pending.cid == answer.cid; });
    // An answer nobody waits for belongs to a request the client abandoned.
    if (waiting == channel.pending.end()) { return; }
    const Pending pending = *waiting;
    channel.pending.erase(waiting);

    if (pending.writesBack) {
        for (const auto& segment : answer.segments) {
            auto* bytes = memory_.Resolve(segment.address, segment.length);
            if (bytes == nullptr) { continue; }
            const auto start = static_cast<std::size_t>(segment.payloadOffset);
            if (start + segment.length > answer.payload.size()) { continue; }
            std::memcpy(bytes, answer.payload.data() + start, segment.length);
        }
    }
    if (answer.sqe.size() < io::kCqeDwords) { return; }

    // The answer grid is the flag buffer the client reads: the head, the per
    // key result area, and dword 3 published last.
    io::Cqe cqe;
    cqe.head = {answer.sqe[0], answer.sqe[1], answer.sqe[2]};
    cqe.cid = static_cast<std::uint16_t>(answer.sqe[3] & 0xFFFF);
    cqe.status = static_cast<std::uint16_t>((answer.sqe[3] >> 17) & 0x7FFF);
    cqe.result.assign(answer.sqe.begin() + io::kCqeDwords, answer.sqe.end());
    io::PublishCqe(pending.flag, cqe);
}

std::shared_ptr<SocketTransProvider::Channel> SocketTransProvider::Find(ConnectionHandle handle)
{
    std::lock_guard lock(mutex_);
    const auto it = channels_.find(handle);
    return it == channels_.end() ? nullptr : it->second;
}

void SocketTransProvider::CloseChannel(Channel& channel)
{
    channel.frames.Close();
    channel.pending.clear();
}

kv::Status SocketTransProvider::RegisterMemory(const std::vector<RegisterMemoryDesc>& memoryDescs,
                                               std::vector<kv::MRHandle>& mrHandles)
{
    return memory_.Register(memoryDescs, mrHandles);
}

kv::Status SocketTransProvider::BindMemory(const std::vector<BindMemoryDesc>& memoryDescs,
                                           std::vector<kv::MRHandle>& mrHandles)
{
    return memory_.Bind(memoryDescs, mrHandles);
}

std::vector<kv::Status> SocketTransProvider::UnregisterMemory(
    const std::vector<UnregisterMemoryDesc>& memoryDescs)
{
    return memory_.Unregister(memoryDescs);
}

kv::Status SocketTransProvider::AllocThread(uint32_t, const std::vector<uint32_t>&,
                                            std::vector<ThreadHandle>& threads)
{
    threads.clear();
    return kv::Status::OK();
}

std::vector<kv::Status> SocketTransProvider::FreeThread(const std::vector<ThreadHandle>& threads)
{
    return std::vector<kv::Status>(threads.size(), kv::Status::OK());
}

kv::Status SocketTransProvider::GetMemTokenId(kv::MRHandle mrHandle, uint32_t& tokenId)
{
    return memory_.TokenId(mrHandle, tokenId);
}

}  // namespace sim::adapter
