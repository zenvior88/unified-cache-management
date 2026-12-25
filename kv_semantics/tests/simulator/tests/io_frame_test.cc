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

// The socket transport frame: it carries the SQE dword grid plus the bytes the
// request refers to, so a node process never has to reach client memory.

#include <cstdint>
#include <gtest/gtest.h>
#include <stdexcept>
#include <vector>
#include "detail/IoData.h"
#include "detail/IoWire.h"

namespace {
using namespace ucm::kv::simulator;

TEST(IoFrame, RoundTripKeepsEveryField)
{
    io::IoFrame frame;
    frame.nodeId = 3;
    frame.cid = 0x1234;
    frame.sqe = {1, 2, 3, 0xDEADBEEF};
    frame.payload = {9, 8, 7};

    const auto bytes = io::EncodeFrame(frame);
    const auto decoded = io::DecodeFrame(bytes.data(), bytes.size());
    EXPECT_EQ(decoded.nodeId, 3u);
    EXPECT_EQ(decoded.cid, 0x1234);
    EXPECT_EQ(decoded.sqe, frame.sqe);
    EXPECT_EQ(decoded.payload, frame.payload);
}

TEST(IoFrame, CarriesAnEncodedSqeUnchanged)
{
    io::Sqe sqe;
    sqe.opcode = io::Opcode::kStore;
    sqe.cid = 7;
    sqe.namespaceId = 42;
    sqe.keys.push_back(io::MakeKey(5));
    io::IoFrame frame;
    frame.nodeId = 1;
    frame.cid = sqe.cid;
    frame.sqe = io::EncodeSqe(sqe);
    frame.payload = io::MakeValue(io::MakeKey(5), 512);

    const auto bytes = io::EncodeFrame(frame);
    const auto decoded = io::DecodeFrame(bytes.data(), bytes.size());
    const auto roundTripped = io::DecodeSqe(decoded.sqe.data(), decoded.sqe.size());
    EXPECT_EQ(roundTripped.opcode, io::Opcode::kStore);
    EXPECT_EQ(roundTripped.namespaceId, 42u);
    EXPECT_EQ(roundTripped.keys.front(), io::MakeKey(5));
}

TEST(IoFrame, ResolvesRequestAddressesToTheCarriedBytes)
{
    io::IoFrame frame;
    frame.segments.push_back({0x1000, 8, 0});
    frame.segments.push_back({0x2000, 4, 8});
    frame.payload.assign(12, 0);

    const auto resolve = io::MakeFrameResolver(frame);
    ASSERT_NE(resolve(0x1000, 8), nullptr);
    EXPECT_EQ(resolve(0x1004, 4), frame.payload.data() + 4);
    EXPECT_EQ(resolve(0x2000, 4), frame.payload.data() + 8);
    // Outside every segment, or longer than the segment holds.
    EXPECT_EQ(resolve(0x3000, 1), nullptr);
    EXPECT_EQ(resolve(0x1006, 4), nullptr);

    // The device writes read data through the resolved pointer.
    resolve(0x2000, 4)[0] = 0xAB;
    EXPECT_EQ(frame.payload[8], 0xAB);
}

TEST(IoFrame, RejectsIncompleteAndForeignBytes)
{
    io::IoFrame frame;
    frame.sqe = {1, 2};
    const auto bytes = io::EncodeFrame(frame);

    EXPECT_THROW(io::DecodeFrame(bytes.data(), bytes.size() - 1), std::invalid_argument);
    EXPECT_THROW(io::DecodeFrame(bytes.data(), 4), std::invalid_argument);

    auto foreign = bytes;
    foreign[0] = 'X';
    EXPECT_THROW(io::DecodeFrame(foreign.data(), foreign.size()), std::invalid_argument);
}

}  // namespace
