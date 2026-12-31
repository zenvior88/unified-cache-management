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

#pragma once

// Raw data-socket helpers for protocol tests. No device setup or control traffic.

#include <arpa/inet.h>
#include <cstdint>
#include <netinet/in.h>
#include <optional>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>
#include "IoBackend.h"
#include "IoData.h"
#include "IoWire.h"
#include "IoWorker.h"

namespace sim::tests {

// Client memory the frames refer to. A socket cannot reach it, so the bytes
// travel with the frame and the node resolves these addresses into them.
inline constexpr std::uint64_t kBufferAddress = 0x10000;
inline constexpr int kAnswerWaitMs = 5000;

// One entry of a batch request: a key, the client range behind it, and the
// bytes of that range.
struct BatchItem {
    io::Key key;
    std::uint64_t address;
    io::Bytes bytes;
};

// Throws std::runtime_error when nothing answers on the endpoint, which is
// what an unreachable node looks like.
inline detail::FrameChannel Connect(const io::Endpoint& endpoint)
{
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) { throw std::runtime_error("cannot open a client socket"); }
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(endpoint.port);
    if (::inet_pton(AF_INET, endpoint.ip.c_str(), &address.sin_addr) != 1) {
        ::close(fd);
        throw std::runtime_error("not an IPv4 endpoint: " + endpoint.ip);
    }
    if (::connect(fd, reinterpret_cast<sockaddr*>(&address), sizeof address) != 0) {
        ::close(fd);
        throw std::runtime_error("cannot connect to " + endpoint.ip + ":" +
                                 std::to_string(endpoint.port));
    }
    return detail::FrameChannel(fd);
}

inline io::SocketFrame SingleFrame(std::uint32_t nodeId, io::Opcode opcode, std::uint16_t cid,
                                   std::uint32_t namespaceId, const io::Key& key,
                                   const io::Bytes& bytes)
{
    io::Sqe sqe;
    sqe.cid = cid;
    sqe.opcode = opcode;
    sqe.namespaceId = namespaceId;
    sqe.bufferAddress = kBufferAddress;
    sqe.bufferLength = static_cast<std::uint32_t>(bytes.size());
    sqe.length = static_cast<std::uint32_t>(bytes.size());
    sqe.keys.push_back(key);

    io::SocketFrame frame;
    frame.nodeId = nodeId;
    frame.cid = cid;
    frame.sqe = io::EncodeSqe(sqe);
    frame.segments.push_back({kBufferAddress, static_cast<std::uint32_t>(bytes.size()), 0});
    frame.payload = bytes;
    return frame;
}

// One frame for a whole batch: every item gets its own client range and its
// own place in the payload.
inline io::SocketFrame BatchFrame(std::uint32_t nodeId, io::Opcode opcode, std::uint16_t cid,
                                  std::uint32_t namespaceId, const std::vector<BatchItem>& items)
{
    io::Sqe sqe;
    sqe.cid = cid;
    sqe.opcode = opcode;
    sqe.namespaceId = namespaceId;

    io::SocketFrame frame;
    frame.nodeId = nodeId;
    frame.cid = cid;
    std::uint32_t offset = 0;
    for (const auto& item : items) {
        const auto length = static_cast<std::uint32_t>(item.bytes.size());
        sqe.entries.push_back({0, item.key, item.address, 0, length});
        frame.segments.push_back({item.address, length, offset});
        frame.payload.insert(frame.payload.end(), item.bytes.begin(), item.bytes.end());
        offset += length;
    }
    frame.sqe = io::EncodeSqe(sqe);
    return frame;
}

// The probe of the data plane: no namespace, no key and no client memory, so
// the frame carries the SQE grid alone.
inline io::SocketFrame KeepAliveFrame(std::uint32_t nodeId, std::uint16_t cid)
{
    io::Sqe sqe;
    sqe.cid = cid;
    sqe.opcode = io::Opcode::kKeepAlive;
    sqe.fixedBits = 0;

    io::SocketFrame frame;
    frame.nodeId = nodeId;
    frame.cid = cid;
    frame.sqe = io::EncodeSqe(sqe);
    return frame;
}

// The completion of an answer, read the way a client reads it.
// One connection to the data channel of a node process.
class DataChannel {
public:
    DataChannel(std::uint32_t nodeId, const io::Endpoint& endpoint)
        : nodeId_(nodeId), channel_(Connect(endpoint))
    {
    }

    using Reply = std::optional<io::SocketFrame>;

    Reply Store(std::uint16_t cid, std::uint32_t ns, const io::Key& key, const io::Bytes& value,
                int waitMs = kAnswerWaitMs)
    {
        return Exchange(SingleFrame(nodeId_, io::Opcode::kStore, cid, ns, key, value), waitMs);
    }

    Reply StorePattern(std::uint16_t cid, std::uint32_t ns, const io::Key& key, std::size_t size)
    {
        return Store(cid, ns, key, io::MakeValue(key, size));
    }

    Reply Retrieve(std::uint16_t cid, std::uint32_t ns, const io::Key& key, std::size_t size)
    {
        return Exchange(SingleFrame(nodeId_, io::Opcode::kRetrieve, cid, ns, key, io::Bytes(size)));
    }

    Reply BatchStore(std::uint16_t cid, std::uint32_t ns, const std::vector<BatchItem>& items)
    {
        return Exchange(BatchFrame(nodeId_, io::Opcode::kBatchStore, cid, ns, items));
    }

    Reply BatchRetrieve(std::uint16_t cid, std::uint32_t ns, const std::vector<BatchItem>& items)
    {
        return Exchange(BatchFrame(nodeId_, io::Opcode::kBatchRetrieve, cid, ns, items));
    }

    Reply KeepAlive(std::uint16_t cid) { return Exchange(KeepAliveFrame(nodeId_, cid)); }

    // Sends one request frame and returns the answer, or std::nullopt when the
    // node answers nothing within the wait.
    Reply Exchange(const io::SocketFrame& request, int waitMs = kAnswerWaitMs)
    {
        channel_.Send(request);
        pollfd waiting{channel_.Fd(), POLLIN, 0};
        if (::poll(&waiting, 1, waitMs) == 0) { return std::nullopt; }
        return channel_.Receive();
    }

private:
    std::uint32_t nodeId_;
    detail::FrameChannel channel_;
};

// One key and one client buffer: the frame of a Store or a Retrieve.
inline io::CqeView Completion(const io::SocketFrame& answer, io::Opcode opcode,
                              std::uint16_t batchNumber = 0)
{
    return io::DecodeCqe(answer.sqe.data(), opcode, batchNumber);
}

// The bytes the device wrote into a client range, through the segments the
// answer echoes.
inline io::Bytes Returned(const io::SocketFrame& answer, std::uint64_t address, std::size_t length)
{
    const auto resolve = io::MakeFrameResolver(answer);
    const auto* bytes = resolve(address, length);
    if (bytes == nullptr) { throw std::runtime_error("the answer does not cover the range"); }
    return io::Bytes(bytes, bytes + length);
}

}  // namespace sim::tests
