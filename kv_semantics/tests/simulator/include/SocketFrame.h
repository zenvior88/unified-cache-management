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

#include "IoWire.h"

namespace sim::io {

// Socket messages carry copies of the referenced memory ranges.
struct IoSegment {
    std::uint64_t address{};
    std::uint32_t length{};
    std::uint32_t payloadOffset{};
};

using SegmentList = std::vector<IoSegment>;

struct SocketFrame {
    std::uint32_t nodeId{};
    std::uint16_t cid{};
    // The complete SQE dword grid, as the codec produced it.
    Dwords sqe;
    // Client memory ranges the request refers to.
    SegmentList segments;
    // Bytes the request writes into the device, or bytes the device returns.
    Bytes payload;
};

// Frame layout, all integers little endian:
//   magic "KVIO" | nodeId | cid | reserved | sqe dwords | payload bytes |
//   segment count | segments | sqe dwords | payload
Bytes EncodeFrame(const SocketFrame& frame);

// Throws std::invalid_argument when the bytes are not a complete frame.
SocketFrame DecodeFrame(const std::uint8_t* data, std::size_t size);

// Resolves a request address to the bytes the frame carries, or nullptr when
// the address is not covered. The resolver borrows the frame, so it must not
// outlive it; the device writes read data through the returned pointer.
AddressResolver MakeFrameResolver(const SocketFrame& frame);

inline constexpr std::size_t kFrameHeaderBytes = 24;
inline constexpr std::size_t kFrameSegmentBytes = 16;

}  // namespace sim::io
