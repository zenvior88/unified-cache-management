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

#include "SocketFrame.h"
#include <iterator>

namespace sim::io {
namespace {

constexpr std::uint8_t kMagic[4] = {'K', 'V', 'I', 'O'};

void PutU32(Bytes& out, std::uint32_t value)
{
    for (int shift = 0; shift < 32; shift += 8) {
        out.push_back(static_cast<std::uint8_t>((value >> shift) & 0xFF));
    }
}

std::uint32_t GetU32(const std::uint8_t* data)
{
    return static_cast<std::uint32_t>(data[0]) | (static_cast<std::uint32_t>(data[1]) << 8) |
           (static_cast<std::uint32_t>(data[2]) << 16) |
           (static_cast<std::uint32_t>(data[3]) << 24);
}

}  // namespace

Bytes EncodeFrame(const SocketFrame& frame)
{
    Bytes out;
    out.reserve(kFrameHeaderBytes + frame.segments.size() * kFrameSegmentBytes +
                frame.sqe.size() * 4 + frame.payload.size());
    out.insert(out.end(), std::begin(kMagic), std::end(kMagic));
    PutU32(out, frame.nodeId);
    PutU32(out, frame.cid);
    PutU32(out, static_cast<std::uint32_t>(frame.sqe.size()));
    PutU32(out, static_cast<std::uint32_t>(frame.payload.size()));
    PutU32(out, static_cast<std::uint32_t>(frame.segments.size()));
    for (const auto& segment : frame.segments) {
        PutU32(out, static_cast<std::uint32_t>(segment.address & 0xFFFFFFFFU));
        PutU32(out, static_cast<std::uint32_t>(segment.address >> 32));
        PutU32(out, segment.length);
        PutU32(out, segment.payloadOffset);
    }
    for (const auto dword : frame.sqe) { PutU32(out, dword); }
    out.insert(out.end(), frame.payload.begin(), frame.payload.end());
    return out;
}

SocketFrame DecodeFrame(const std::uint8_t* data, std::size_t size)
{
    if (data == nullptr || size < kFrameHeaderBytes) {
        throw InvalidField("frame is shorter than its header");
    }
    for (std::size_t index = 0; index < 4; ++index) {
        if (data[index] != kMagic[index]) { throw InvalidField("frame magic mismatch"); }
    }
    SocketFrame frame;
    frame.nodeId = GetU32(data + 4);
    frame.cid = static_cast<std::uint16_t>(GetU32(data + 8) & 0xFFFF);
    const auto dwords = GetU32(data + 12);
    const auto bytes = GetU32(data + 16);
    const auto segmentCount = GetU32(data + 20);
    const std::size_t segmentBytes = static_cast<std::size_t>(segmentCount) * kFrameSegmentBytes;
    const std::size_t expected = kFrameHeaderBytes + segmentBytes +
                                 static_cast<std::size_t>(dwords) * 4 +
                                 static_cast<std::size_t>(bytes);
    if (size != expected) { throw InvalidField("frame length does not match its header"); }

    const std::uint8_t* cursor = data + kFrameHeaderBytes;
    frame.segments.reserve(segmentCount);
    for (std::uint32_t index = 0; index < segmentCount; ++index) {
        IoSegment segment;
        segment.address = static_cast<std::uint64_t>(GetU32(cursor)) |
                          (static_cast<std::uint64_t>(GetU32(cursor + 4)) << 32);
        segment.length = GetU32(cursor + 8);
        segment.payloadOffset = GetU32(cursor + 12);
        frame.segments.push_back(segment);
        cursor += kFrameSegmentBytes;
    }
    frame.sqe.reserve(dwords);
    for (std::uint32_t index = 0; index < dwords; ++index) {
        frame.sqe.push_back(GetU32(cursor));
        cursor += 4;
    }
    frame.payload.assign(cursor, cursor + bytes);
    return frame;
}

AddressResolver MakeFrameResolver(const SocketFrame& frame)
{
    return [&frame](std::uint64_t address, std::size_t length) -> std::uint8_t* {
        for (const auto& segment : frame.segments) {
            if (address < segment.address) { continue; }
            const auto offset = address - segment.address;
            if (offset > segment.length || length > segment.length - offset) { continue; }
            const auto start = static_cast<std::size_t>(segment.payloadOffset) + offset;
            if (start + length > frame.payload.size()) { return nullptr; }
            return const_cast<std::uint8_t*>(frame.payload.data()) + start;
        }
        return nullptr;
    };
}

}  // namespace sim::io
