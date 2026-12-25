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

// Wire contract of the data-plane node process, shared by the worker executable
// and its clients. It belongs to the simulator layer, not to the core: it needs
// POSIX sockets, and the control names go with the JSON channel.
//
// Data channel: one io::IoFrame per message on a connected stream socket,
// prefixed by its little endian byte count. A request carries the SQE dword
// grid, the client memory segments the request refers to, and the bytes behind
// them. The answer has the same shape: the dword grid is the flag buffer a
// client of the request reads, with the completion laid out as io::PublishCqe
// writes it, the segments are echoed so the client can map the payload back
// onto its own memory, and the payload holds the bytes the device wrote.
//
// Control channel: one JSON packet per message, named by iocmd below.

#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <vector>

// The core headers of the merged layout: the wire format with the frames, and
// the base data with the namespace id.
#include "detail/IoData.h"
#include "detail/IoWire.h"
// The merge moves the frames and the namespace id into the two headers above.
// Until it lands they still have a header of their own, and these lines stop
// being read once it deletes them.
#if __has_include("detail/IoFrame.h")
#include "detail/IoWire.h"
#endif
#if __has_include("detail/IoNamespace.h")
#include "detail/IoData.h"
#endif

namespace ucm::kv::simulator::detail {

// Sanity bound of one message. The byte count is a 32 bit field, so a corrupt
// one must not turn into an arbitrary allocation.
inline constexpr std::size_t kMaxFrameBytes = 64U * 1024U * 1024U;

// A message with the text of the current errno appended.
inline std::string WithErrno(const char* what)
{
    return std::string(what) + ": " + std::strerror(errno);
}

// Writes every byte, or throws std::runtime_error. A client that went away must
// not take the node process down with it, so the write never raises SIGPIPE.
inline void SendAll(int fd, const std::uint8_t* data, std::size_t size)
{
    while (size > 0) {
        const auto sent = ::send(fd, data, size, MSG_NOSIGNAL);
        if (sent < 0) {
            if (errno == EINTR) { continue; }
            throw std::runtime_error(WithErrno("cannot write a frame"));
        }
        data += sent;
        size -= static_cast<std::size_t>(sent);
    }
}

// Reads exactly size bytes. Returns false when the peer closed the channel
// before the first byte, and throws std::runtime_error when it closed inside
// them or the channel failed.
inline bool ReceiveAll(int fd, std::uint8_t* data, std::size_t size)
{
    std::size_t done = 0;
    while (done < size) {
        const auto received = ::recv(fd, data + done, size - done, 0);
        if (received == 0) {
            if (done == 0) { return false; }
            throw std::runtime_error("the frame channel closed inside a frame");
        }
        if (received < 0) {
            if (errno == EINTR) { continue; }
            throw std::runtime_error(WithErrno("cannot read a frame"));
        }
        done += static_cast<std::size_t>(received);
    }
    return true;
}

// Throws std::runtime_error when the channel fails.
inline void SendFrame(int fd, const io::IoFrame& frame)
{
    const auto bytes = io::EncodeFrame(frame);
    if (bytes.size() > kMaxFrameBytes) {
        throw std::runtime_error("the frame is larger than the channel accepts");
    }
    // The count and the frame go out together, so a reader never sees a frame
    // without its count.
    const auto size = static_cast<std::uint32_t>(bytes.size());
    std::vector<std::uint8_t> message{
        static_cast<std::uint8_t>(size & 0xFF),
        static_cast<std::uint8_t>((size >> 8) & 0xFF),
        static_cast<std::uint8_t>((size >> 16) & 0xFF),
        static_cast<std::uint8_t>((size >> 24) & 0xFF),
    };
    message.insert(message.end(), bytes.begin(), bytes.end());
    SendAll(fd, message.data(), message.size());
}

// Returns std::nullopt when the peer closed the channel between two messages.
// Throws std::runtime_error when the channel fails or closes inside a message,
// and std::invalid_argument when the bytes are not a frame.
inline std::optional<io::IoFrame> ReceiveFrame(int fd)
{
    std::uint8_t prefix[4];
    if (!ReceiveAll(fd, prefix, sizeof prefix)) { return std::nullopt; }
    const std::size_t size =
        static_cast<std::size_t>(prefix[0]) | (static_cast<std::size_t>(prefix[1]) << 8) |
        (static_cast<std::size_t>(prefix[2]) << 16) | (static_cast<std::size_t>(prefix[3]) << 24);
    if (size > kMaxFrameBytes) {
        throw std::runtime_error("the frame is larger than the channel accepts");
    }
    std::vector<std::uint8_t> bytes(size);
    if (!ReceiveAll(fd, bytes.data(), size)) {
        throw std::runtime_error("the frame channel closed inside a frame");
    }
    return io::DecodeFrame(bytes.data(), bytes.size());
}

namespace iocmd {

// Key of the operation name in a control request of the data-plane worker.
inline constexpr char Op[] = "op";

// The namespaces the node serves. A request for any other namespace is a
// violation the device records.
inline constexpr std::string_view SetNamespaces = "setNamespaces";

// Faults of the device.
inline constexpr std::string_view SetBusy = "setBusy";
inline constexpr std::string_view SetLinkFailure = "setLinkFailure";
inline constexpr std::string_view SetDelay = "setDelay";
inline constexpr std::string_view SetDropCompletions = "setDropCompletions";
inline constexpr std::string_view SetForcedEntryResult = "setForcedEntryResult";
inline constexpr std::string_view ClearForcedEntryResults = "clearForcedEntryResults";
inline constexpr std::string_view SetMembershipPolicy = "setMembershipPolicy";

// What the device observed.
inline constexpr std::string_view Status = "status";
inline constexpr std::string_view Violations = "violations";
inline constexpr std::string_view Requests = "requests";

}  // namespace iocmd

}  // namespace ucm::kv::simulator::detail
