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

// Client side of the data channel of a node process, shared by the
// process-level data-plane cases: the frames a case sends, the answers it
// reads back, and the client memory the frames refer to.

#include <arpa/inet.h>
#include <cstdint>
#include <memory>
#include <netinet/in.h>
#include <optional>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <unistd.h>
#include <vector>
#include "IoWorker.h"
#include "detail/IoData.h"
#include "detail/IoWire.h"
#include "detail/Process.h"

namespace ucm::kv::simulator::tests {

namespace io = ucm::kv::simulator::io;

// Client memory the frames refer to. A socket cannot reach it, so the bytes
// travel with the frame and the node resolves these addresses into them.
inline constexpr std::uint64_t kBufferAddress = 0x10000;
inline constexpr int kAnswerWaitMs = 5000;

// One entry of a batch request: a key, the client range behind it, and the
// bytes of that range.
struct BatchItem {
    io::Key key;
    std::uint64_t address;
    std::vector<std::uint8_t> bytes;
};

// Throws std::runtime_error when nothing answers on the endpoint, which is
// what an unreachable node looks like.
inline int Connect(const io::Endpoint& endpoint)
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
    return fd;
}

// One connection to the data channel of a node process.
class DataChannel {
public:
    explicit DataChannel(const io::Endpoint& endpoint) : endpoint_(endpoint), fd_(Connect(endpoint))
    {
    }
    ~DataChannel()
    {
        if (fd_ >= 0) { ::close(fd_); }
    }
    DataChannel(const DataChannel&) = delete;
    DataChannel& operator=(const DataChannel&) = delete;

    const io::Endpoint& Endpoint() const { return endpoint_; }

    // Sends one request frame and returns the answer, or std::nullopt when the
    // node answers nothing within the wait.
    std::optional<io::IoFrame> Exchange(const io::IoFrame& request, int waitMs = kAnswerWaitMs)
    {
        detail::SendFrame(fd_, request);
        pollfd waiting{fd_, POLLIN, 0};
        if (::poll(&waiting, 1, waitMs) == 0) { return std::nullopt; }
        return detail::ReceiveFrame(fd_);
    }

private:
    io::Endpoint endpoint_;
    int fd_;
};

// One key and one client buffer: the frame of a Store or a Retrieve.
inline io::IoFrame SingleFrame(std::uint32_t nodeId, io::Opcode opcode, std::uint16_t cid,
                               std::uint32_t namespaceId, const io::Key& key,
                               const std::vector<std::uint8_t>& bytes)
{
    io::Sqe sqe;
    sqe.cid = cid;
    sqe.opcode = opcode;
    sqe.namespaceId = namespaceId;
    sqe.bufferAddress = kBufferAddress;
    sqe.bufferLength = static_cast<std::uint32_t>(bytes.size());
    sqe.length = static_cast<std::uint32_t>(bytes.size());
    sqe.keys.push_back(key);

    io::IoFrame frame;
    frame.nodeId = nodeId;
    frame.cid = cid;
    frame.sqe = io::EncodeSqe(sqe);
    frame.segments.push_back({kBufferAddress, static_cast<std::uint32_t>(bytes.size()), 0});
    frame.payload = bytes;
    return frame;
}

// One frame for a whole batch: every item gets its own client range and its
// own place in the payload.
inline io::IoFrame BatchFrame(std::uint32_t nodeId, io::Opcode opcode, std::uint16_t cid,
                              std::uint32_t namespaceId, const std::vector<BatchItem>& items)
{
    io::Sqe sqe;
    sqe.cid = cid;
    sqe.opcode = opcode;
    sqe.namespaceId = namespaceId;

    io::IoFrame frame;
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

// The completion of an answer, read the way a client reads it.
inline io::CqeView Completion(const io::IoFrame& answer, io::Opcode opcode,
                              std::uint16_t batchNumber = 0)
{
    return io::DecodeCqe(answer.sqe.data(), opcode, batchNumber);
}

// The bytes the device wrote into a client range, through the segments the
// answer echoes.
inline std::vector<std::uint8_t> Returned(const io::IoFrame& answer, std::uint64_t address,
                                          std::size_t length)
{
    const auto resolve = io::MakeFrameResolver(answer);
    const auto* bytes = resolve(address, length);
    if (bytes == nullptr) { throw std::runtime_error("the answer does not cover the range"); }
    return std::vector<std::uint8_t>(bytes, bytes + length);
}

inline constexpr double kControlTimeout = 30;
inline constexpr double kShutdownTimeout = 5;

// One node process and a client of it: control requests through the packet
// channel of detail::Process, requests through the data socket.
class NodeProcess {
public:
    NodeProcess(detail::Directory& directory, std::uint32_t id, const std::string& ip) : id_(id)
    {
        const std::vector<std::string> argv{
            (detail::resources() / "kv-memory-io-backend-worker").string()};
        worker_ = std::make_unique<detail::Process>(directory.path, "node-" + std::to_string(id),
                                                    argv, kShutdownTimeout, true);
        // A free port keeps concurrent cases apart; the node reports the one it
        // got.
        const detail::Json init = {
            {"id",      id       },
            {"address", ip + ":0"}
        };
        worker_->call(init, kControlTimeout);
        const auto status = Command(detail::iocmd::Status);
        const io::Endpoint endpoint{status.at("ip").get<std::string>(),
                                    status.at("port").get<std::uint16_t>()};
        data_ = std::make_unique<DataChannel>(endpoint);
    }

    NodeProcess(const NodeProcess&) = delete;
    NodeProcess& operator=(const NodeProcess&) = delete;

    std::uint32_t Id() const { return id_; }
    const io::Endpoint& Endpoint() const { return data_->Endpoint(); }

    // One control request: the operation and its fields.
    detail::Json Command(std::string_view op, detail::Json fields = detail::Json::object())
    {
        fields[detail::iocmd::Op] = std::string(op);
        return worker_->call(fields, kControlTimeout);
    }

    // Sends one request frame and returns the answer, or std::nullopt when the
    // node answers nothing within the wait.
    std::optional<io::IoFrame> Exchange(const io::IoFrame& request, int waitMs = kAnswerWaitMs)
    {
        return data_->Exchange(request, waitMs);
    }

    io::IoFrame SingleFrame(io::Opcode opcode, std::uint16_t cid, std::uint32_t namespaceId,
                            const io::Key& key, const std::vector<std::uint8_t>& bytes) const
    {
        return tests::SingleFrame(id_, opcode, cid, namespaceId, key, bytes);
    }

    io::IoFrame BatchFrame(io::Opcode opcode, std::uint16_t cid, std::uint32_t namespaceId,
                           const std::vector<BatchItem>& items) const
    {
        return tests::BatchFrame(id_, opcode, cid, namespaceId, items);
    }

private:
    std::uint32_t id_;
    std::unique_ptr<detail::Process> worker_;
    std::unique_ptr<DataChannel> data_;
};

}  // namespace ucm::kv::simulator::tests
