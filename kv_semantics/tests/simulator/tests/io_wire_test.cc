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

#include <cstdint>
#include <gtest/gtest.h>
#include <stdexcept>
#include <vector>
#include "IoData.h"
#include "SocketFrame.h"

namespace {
using namespace sim::io;

Sqe MakeSingle(Opcode opcode)
{
    Sqe sqe;
    sqe.cid = 0x1234;
    sqe.opcode = opcode;
    sqe.namespaceId = 7;
    sqe.dtype = 3;
    sqe.dspec = 9;
    sqe.bufferAddress = 0x1122334455667788ULL;
    sqe.bufferMrKey = 0xABCD;
    sqe.bufferLength = 4096;
    sqe.dptrType = kDptrStandard;
    sqe.offset = 512;
    sqe.lr = true;
    sqe.length = 512;
    sqe.keys.push_back(MakeKey(1));
    return sqe;
}

Sqe MakeKeyList(Opcode opcode, bool replyByWrite)
{
    Sqe sqe;
    sqe.cid = 0x4321;
    sqe.opcode = opcode;
    sqe.namespaceId = 11;
    sqe.replyByWrite = replyByWrite;
    sqe.responseAddress = replyByWrite ? 0x99AABBCCDDEEFF00ULL : 0;
    sqe.responseMrKey = replyByWrite ? 0x55 : 0;
    sqe.sc = true;
    sqe.keys = {MakeKey(2), MakeKey(3)};
    return sqe;
}

Sqe MakeBatch(Opcode opcode, bool replyByWrite)
{
    Sqe sqe;
    sqe.cid = 0x2222;
    sqe.opcode = opcode;
    sqe.namespaceId = 11;
    sqe.dtype = 3;
    sqe.dspec = 9;
    sqe.replyByWrite = replyByWrite;
    sqe.responseAddress = replyByWrite ? 0x2000 : 0;
    sqe.responseMrKey = replyByWrite ? 0x55 : 0;
    sqe.lr = true;

    BatchEntry first;
    first.offset = 0;
    first.key = MakeKey(2);
    first.bufferAddress = 0x1000;
    first.bufferMrKey = 0x1234;
    first.length = 512;
    BatchEntry second = first;
    second.offset = 512;
    second.key = MakeKey(3);
    second.bufferAddress = 0x2000;
    sqe.entries = {first, second};
    return sqe;
}

Sqe RoundTrip(const Sqe& sqe)
{
    const auto encoded = EncodeSqe(sqe);
    return DecodeSqe(encoded.data(), encoded.size());
}

// The probe of the data plane: the command dword and the reply target, and
// nothing else. It is the one opcode without the fixed bits.
Sqe MakeKeepAlive(bool replyByWrite)
{
    Sqe sqe;
    sqe.cid = 0x0F4;
    sqe.opcode = Opcode::kKeepAlive;
    sqe.fixedBits = 0;
    sqe.replyByWrite = replyByWrite;
    sqe.responseAddress = replyByWrite ? 0x99AABBCCDDEEFF00ULL : 0;
    sqe.responseMrKey = replyByWrite ? 0x55 : 0;
    return sqe;
}

TEST(IoWire, StoreRoundTrip)
{
    const auto original = MakeSingle(Opcode::kStore);
    const auto decoded = RoundTrip(original);
    EXPECT_EQ(decoded.cid, original.cid);
    EXPECT_EQ(decoded.opcode, Opcode::kStore);
    EXPECT_EQ(decoded.namespaceId, original.namespaceId);
    EXPECT_EQ(decoded.dtype, original.dtype);
    EXPECT_EQ(decoded.dspec, original.dspec);
    EXPECT_EQ(decoded.bufferAddress, original.bufferAddress);
    EXPECT_EQ(decoded.bufferMrKey, original.bufferMrKey);
    EXPECT_EQ(decoded.bufferLength, original.bufferLength);
    EXPECT_EQ(decoded.dptrType, original.dptrType);
    EXPECT_EQ(decoded.offset, original.offset);
    EXPECT_EQ(decoded.lr, original.lr);
    EXPECT_EQ(decoded.length, original.length);
    ASSERT_EQ(decoded.keys.size(), 1u);
    EXPECT_EQ(decoded.keys.front(), original.keys.front());
}

TEST(IoWire, SingleKeyStaysInsideTheHeader)
{
    const auto encoded = EncodeSqe(MakeSingle(Opcode::kRetrieve));
    EXPECT_EQ(encoded.size(), kSqeDwords);
    // The key entry starts at dword 12 and its trailing bytes stay zero.
    EXPECT_EQ(encoded[kSingleKeyDword + 2], 0u);
    EXPECT_EQ(encoded[kSingleKeyDword + 3], 0u);
}

TEST(IoWire, DeleteRoundTrip)
{
    const auto original = MakeKeyList(Opcode::kDelete, true);
    const auto decoded = RoundTrip(original);
    EXPECT_EQ(decoded.opcode, Opcode::kDelete);
    EXPECT_TRUE(decoded.replyByWrite);
    EXPECT_EQ(decoded.responseAddress, original.responseAddress);
    EXPECT_EQ(decoded.responseMrKey, original.responseMrKey);
    EXPECT_EQ(decoded.batchNumber, 2u);
    ASSERT_EQ(decoded.keys.size(), 2u);
    EXPECT_EQ(decoded.keys[0], original.keys[0]);
    EXPECT_EQ(decoded.keys[1], original.keys[1]);
}

TEST(IoWire, ExistRoundTrip)
{
    const auto decoded = RoundTrip(MakeKeyList(Opcode::kExist, false));
    EXPECT_EQ(decoded.opcode, Opcode::kExist);
    EXPECT_FALSE(decoded.replyByWrite);
    EXPECT_TRUE(decoded.sc);
    EXPECT_EQ(decoded.batchNumber, 2u);
}

TEST(IoWire, BatchRoundTrip)
{
    for (const auto opcode : {Opcode::kBatchStore, Opcode::kBatchRetrieve}) {
        const auto original = MakeBatch(opcode, true);
        const auto decoded = RoundTrip(original);
        EXPECT_EQ(decoded.opcode, opcode);
        EXPECT_TRUE(decoded.replyByWrite);
        EXPECT_EQ(decoded.responseAddress, original.responseAddress);
        EXPECT_EQ(decoded.responseMrKey, original.responseMrKey);
        EXPECT_TRUE(decoded.lr);
        EXPECT_EQ(decoded.batchNumber, 2u);
        ASSERT_EQ(decoded.entries.size(), 2u);
        for (std::size_t index = 0; index < decoded.entries.size(); ++index) {
            EXPECT_EQ(decoded.entries[index].offset, original.entries[index].offset);
            EXPECT_EQ(decoded.entries[index].key, original.entries[index].key);
            EXPECT_EQ(decoded.entries[index].bufferAddress, original.entries[index].bufferAddress);
            EXPECT_EQ(decoded.entries[index].bufferMrKey, original.entries[index].bufferMrKey);
            EXPECT_EQ(decoded.entries[index].length, original.entries[index].length);
        }
    }
}

TEST(IoWire, BatchDwordLayout)
{
    const auto encoded = EncodeSqe(MakeBatch(Opcode::kBatchStore, false));
    EXPECT_EQ(encoded.size(), kSqeDwords + 2 * kBatchEntryDwords);
    EXPECT_EQ(encoded[8], 2u * static_cast<std::uint32_t>(kBatchEntryBytes));
    EXPECT_EQ(encoded[9], kDptrBatch << 24);
    EXPECT_EQ(encoded[10], 2u);
    EXPECT_EQ(encoded[11], 1U << 31);
    // Reserved dwords of the first entry stay zero.
    EXPECT_EQ(encoded[kSqeDwords + 3], 0u);
    EXPECT_EQ(encoded[kSqeDwords + 4], 0u);
}

TEST(IoWire, CommandDwordLayout)
{
    const auto encoded = EncodeSqe(MakeSingle(Opcode::kStore));
    EXPECT_EQ(encoded[0], (0x1234U << 16) | (kFixedBits << 14) | 0x1U);
    EXPECT_EQ(encoded[1], 7u);
}

TEST(IoWire, KeyListDwordLayout)
{
    const auto encoded = EncodeSqe(MakeKeyList(Opcode::kExist, false));
    EXPECT_EQ(encoded.size(), kSqeDwords + 2 * kKeyEntryDwords);
    EXPECT_EQ(encoded[8], 2u * static_cast<std::uint32_t>(kKeyEntryBytes));
    EXPECT_EQ(encoded[9], kDptrBatch << 24);
    EXPECT_EQ(encoded[10], 2u | (1U << 16));
}

TEST(IoWire, CqePublishesCidAndStatus)
{
    std::vector<std::uint32_t> flag(8, 0);
    Cqe cqe;
    cqe.head = {1, 2, 3};
    cqe.cid = 0x4321;
    cqe.status = 0x732;
    cqe.result = {9};
    PublishCqe(flag.data(), cqe);
    EXPECT_EQ(flag[0], 1u);
    EXPECT_EQ(flag[1], 2u);
    EXPECT_EQ(flag[2], 3u);
    EXPECT_EQ(flag[3], 0x4321U | (0x732U << 17));
    EXPECT_EQ(flag[4], 9u);
}

TEST(IoWire, ExistCompletionCarriesCountAndBitmap)
{
    Cqe cqe;
    cqe.head[0] = 2;
    cqe.cid = 0x11;
    cqe.status = 0x732;
    cqe.result = PackResultBits({true, false, true});
    std::vector<std::uint32_t> flag(kCqeDwords + 1, 0);
    PublishCqe(flag.data(), cqe);

    const auto view = DecodeCqe(flag.data(), Opcode::kExist, 3);
    EXPECT_EQ(view.cid, 0x11);
    EXPECT_EQ(view.status, 0x732);
    EXPECT_EQ(view.existingKeyNumber, 2u);
    EXPECT_EQ(view.resultBuffer, (Bytes{1, 0, 1}));
}

TEST(IoWire, DeleteCompletionCarriesBitmapOnly)
{
    Cqe cqe;
    cqe.cid = 0x22;
    cqe.status = 0x732;
    cqe.result = PackResultBits({false, true});
    std::vector<std::uint32_t> flag(kCqeDwords + 1, 0);
    PublishCqe(flag.data(), cqe);

    const auto view = DecodeCqe(flag.data(), Opcode::kDelete, 2);
    EXPECT_EQ(view.cid, 0x22);
    EXPECT_EQ(view.existingKeyNumber, 0u);
    EXPECT_EQ(view.resultBuffer, (Bytes{0, 1}));
}

TEST(IoWire, StoreCompletionHasNoResultBuffer)
{
    Cqe cqe;
    cqe.cid = 0x33;
    std::vector<std::uint32_t> flag(kCqeDwords, 0);
    PublishCqe(flag.data(), cqe);
    EXPECT_TRUE(DecodeCqe(flag.data(), Opcode::kStore, 1).resultBuffer.empty());
}

TEST(IoWire, NibbleResultsRoundTrip)
{
    const Bytes values = {0x1, 0x2, 0xF, 0x0, 0x7, 0x8, 0x3, 0x4, 0x5};
    const auto packed = PackResultNibbles(values);
    std::vector<std::uint32_t> flag(kCqeDwords + packed.size(), 0);
    Cqe cqe;
    cqe.cid = 0x44;
    cqe.result = packed;
    PublishCqe(flag.data(), cqe);
    const auto view = DecodeCqe(flag.data(), Opcode::kBatchRetrieve, 9);
    EXPECT_EQ(view.resultBuffer, values);
}

TEST(IoWire, KeepAliveRoundTrip)
{
    for (const bool replyByWrite : {false, true}) {
        const auto original = MakeKeepAlive(replyByWrite);
        const auto decoded = RoundTrip(original);
        EXPECT_EQ(decoded.opcode, Opcode::kKeepAlive);
        EXPECT_EQ(decoded.cid, original.cid);
        EXPECT_EQ(decoded.replyByWrite, replyByWrite);
        EXPECT_EQ(decoded.responseAddress, original.responseAddress);
        EXPECT_EQ(decoded.responseMrKey, original.responseMrKey);
        // A probe names no namespace and carries no key and no buffer.
        EXPECT_EQ(decoded.namespaceId, 0u);
        EXPECT_TRUE(decoded.keys.empty());
        EXPECT_TRUE(decoded.entries.empty());
    }
}

TEST(IoWire, KeepAliveDwordLayout)
{
    const auto encoded = EncodeSqe(MakeKeepAlive(true));
    EXPECT_EQ(encoded.size(), kSqeDwords);
    // No fixed bits: the command dword is the cid, the reply bit and the opcode.
    EXPECT_EQ(encoded[0], (0x0F4U << 16) | (1U << 13) | 0xF4U);
    EXPECT_EQ(encoded[1], 0u);
    EXPECT_EQ(encoded[2], 0u);
    EXPECT_EQ(encoded[3], 0xDDEEFF00U);
    EXPECT_EQ(encoded[4], 0x99AABBCCU);
    EXPECT_EQ(encoded[5], 0x55U);
    for (std::size_t index = 6; index < kSqeDwords; ++index) {
        EXPECT_EQ(encoded[index], 0u) << "dword " << index;
    }
}

TEST(IoWire, KeepAliveRejectsReservedBits)
{
    // Everything the protocol leaves out of a probe has to stay zero, so a
    // device refuses one that carries anything else.
    auto fixedBits = EncodeSqe(MakeKeepAlive(false));
    fixedBits[0] |= (kFixedBits << 14);
    EXPECT_THROW(DecodeSqe(fixedBits.data(), fixedBits.size()), std::invalid_argument);

    auto namespaceId = EncodeSqe(MakeKeepAlive(false));
    namespaceId[1] = 7;
    EXPECT_THROW(DecodeSqe(namespaceId.data(), namespaceId.size()), std::invalid_argument);

    auto trailing = EncodeSqe(MakeKeepAlive(false));
    trailing[6] = 1;
    EXPECT_THROW(DecodeSqe(trailing.data(), trailing.size()), std::invalid_argument);
}

TEST(IoWire, KeepAliveRejectsAReplyTargetThatDisagrees)
{
    // Bit 13 set means the completion is written to dwords 3-5, clear means it
    // travels in the posted receive buffer and both stay zero.
    auto missing = EncodeSqe(MakeKeepAlive(true));
    missing[3] = 0;
    missing[4] = 0;
    EXPECT_THROW(DecodeSqe(missing.data(), missing.size()), std::invalid_argument);

    auto unexpected = EncodeSqe(MakeKeepAlive(false));
    unexpected[5] = 0x55;
    EXPECT_THROW(DecodeSqe(unexpected.data(), unexpected.size()), std::invalid_argument);

    auto request = MakeKeepAlive(true);
    request.responseMrKey = 0;
    EXPECT_THROW(EncodeSqe(request), std::invalid_argument);
}

TEST(IoWire, KeepAliveRejectsAnotherLength)
{
    // A probe is exactly one SQE, so trailing dwords are as wrong as a short
    // grid.
    auto encoded = EncodeSqe(MakeKeepAlive(false));
    encoded.push_back(0);
    EXPECT_THROW(DecodeSqe(encoded.data(), encoded.size()), std::invalid_argument);
}

TEST(IoWire, KeepAliveCarriesNoKeys)
{
    auto sqe = MakeKeepAlive(false);
    sqe.keys.push_back(MakeKey(1));
    EXPECT_THROW(EncodeSqe(sqe), std::invalid_argument);
}

TEST(IoWire, KeepAliveCompletionHasNoResultBuffer)
{
    Cqe cqe;
    cqe.cid = 0x0F4;
    std::vector<std::uint32_t> flag(kCqeDwords, 0);
    PublishCqe(flag.data(), cqe);
    const auto view = DecodeCqe(flag.data(), Opcode::kKeepAlive, 0);
    EXPECT_EQ(view.cid, 0x0F4);
    EXPECT_EQ(view.status, 0u);
    EXPECT_TRUE(view.resultBuffer.empty());
}

TEST(IoWire, DecodeRejectsShortHeader)
{
    std::vector<std::uint32_t> data(kSqeDwords - 1, 0);
    EXPECT_THROW(DecodeSqe(data.data(), data.size()), InvalidField);
}

TEST(IoWire, DecodeRejectsShortKeyList)
{
    const auto encoded = EncodeSqe(MakeKeyList(Opcode::kDelete, false));
    EXPECT_THROW(DecodeSqe(encoded.data(), encoded.size() - kKeyEntryDwords),
                 std::invalid_argument);
}

TEST(IoWire, DecodeRejectsShortBatch)
{
    const auto encoded = EncodeSqe(MakeBatch(Opcode::kBatchStore, false));
    EXPECT_THROW(DecodeSqe(encoded.data(), encoded.size() - kBatchEntryDwords),
                 std::invalid_argument);
}

Dwords BatchGrid(Opcode opcode, std::uint16_t count)
{
    Dwords grid(kSqeDwords + static_cast<std::size_t>(count) * kBatchEntryDwords, 0);
    grid[0] = (0x2222U << 16) | (kFixedBits << 14) | static_cast<std::uint32_t>(opcode);
    grid[8] = count * static_cast<std::uint32_t>(kBatchEntryBytes);
    grid[9] = kDptrBatch << 24;
    grid[10] = count;
    for (std::size_t index = 0; index < count; ++index) {
        grid[kSqeDwords + index * kBatchEntryDwords + 7] = 512;
    }
    return grid;
}

Dwords KeyListGrid(Opcode opcode, std::uint16_t count)
{
    Dwords grid(kSqeDwords + static_cast<std::size_t>(count) * kKeyEntryDwords, 0);
    grid[0] = (0x4321U << 16) | (kFixedBits << 14) | static_cast<std::uint32_t>(opcode);
    grid[8] = count * static_cast<std::uint32_t>(kKeyEntryBytes);
    grid[9] = kDptrBatch << 24;
    grid[10] = count;
    return grid;
}

TEST(IoWire, BatchNumberStaysInRange)
{
    for (const auto opcode : {Opcode::kBatchStore, Opcode::kBatchRetrieve}) {
        const auto over = BatchGrid(opcode, kMaxBatchNumber + 1);
        EXPECT_THROW(DecodeSqe(over.data(), over.size()), std::invalid_argument);
        const auto empty = BatchGrid(opcode, 0);
        EXPECT_THROW(DecodeSqe(empty.data(), empty.size()), std::invalid_argument);
        const auto atLimit = BatchGrid(opcode, kMaxBatchNumber);
        EXPECT_NO_THROW(DecodeSqe(atLimit.data(), atLimit.size()));
    }
    for (const auto opcode : {Opcode::kDelete, Opcode::kExist}) {
        const auto limit = opcode == Opcode::kDelete ? kMaxDeleteBatchNumber : kMaxExistBatchNumber;
        const auto over = KeyListGrid(opcode, limit + 1);
        EXPECT_THROW(DecodeSqe(over.data(), over.size()), std::invalid_argument);
        const auto empty = KeyListGrid(opcode, 0);
        EXPECT_THROW(DecodeSqe(empty.data(), empty.size()), std::invalid_argument);
        const auto atLimit = KeyListGrid(opcode, limit);
        EXPECT_NO_THROW(DecodeSqe(atLimit.data(), atLimit.size()));
    }
}

TEST(IoWire, EncodeRejectsBatchNumberOutOfRange)
{
    auto batch = MakeBatch(Opcode::kBatchStore, false);
    batch.entries.assign(kMaxBatchNumber + 1, batch.entries.front());
    EXPECT_THROW(EncodeSqe(batch), std::invalid_argument);

    auto del = MakeKeyList(Opcode::kDelete, false);
    del.keys.assign(kMaxDeleteBatchNumber + 1, del.keys.front());
    EXPECT_THROW(EncodeSqe(del), std::invalid_argument);

    auto exist = MakeKeyList(Opcode::kExist, false);
    exist.keys.clear();
    EXPECT_THROW(EncodeSqe(exist), std::invalid_argument);
}

TEST(IoWire, DecodeRejectsAZeroLengthTransfer)
{
    auto single = EncodeSqe(MakeSingle(Opcode::kStore));
    single[8] &= ~0xFFFFFFU;
    EXPECT_THROW(DecodeSqe(single.data(), single.size()), InvalidField);

    auto batch = EncodeSqe(MakeBatch(Opcode::kBatchStore, false));
    batch[kSqeDwords + 7] &= ~0xFFFFFFU;
    EXPECT_THROW(DecodeSqe(batch.data(), batch.size()), InvalidField);
}

TEST(IoWire, DecodeRejectsUnknownOpcode)
{
    auto encoded = EncodeSqe(MakeSingle(Opcode::kStore));
    encoded[0] = (encoded[0] & ~0xFFU) | 0x7FU;
    EXPECT_THROW(DecodeSqe(encoded.data(), encoded.size()), UnsupportedOpcode);
}

TEST(IoWire, EncodeRejectsKeyListForSingleEntryOpcode)
{
    auto sqe = MakeSingle(Opcode::kStore);
    sqe.keys.push_back(MakeKey(9));
    EXPECT_THROW(EncodeSqe(sqe), std::invalid_argument);
}

TEST(IoData, KeysAndValuesAreDeterministic)
{
    EXPECT_EQ(MakeKey(7), MakeKey(7));
    EXPECT_NE(MakeKey(7), MakeKey(8));
    EXPECT_EQ(MakeValue(MakeKey(7), 32), MakeValue(MakeKey(7), 32));
    EXPECT_EQ(MakeValue(MakeKey(7), 32).size(), 32u);
}

}  // namespace

// Socket frame layout and address resolution.
namespace {
using namespace sim;

TEST(SocketFrame, RoundTripKeepsEveryField)
{
    io::SocketFrame frame;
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

TEST(SocketFrame, CarriesAnEncodedSqeUnchanged)
{
    io::Sqe sqe;
    sqe.opcode = io::Opcode::kStore;
    sqe.cid = 7;
    sqe.namespaceId = 42;
    sqe.bufferLength = 512;
    sqe.keys.push_back(io::MakeKey(5));
    io::SocketFrame frame;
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

TEST(SocketFrame, ResolvesRequestAddressesToTheCarriedBytes)
{
    io::SocketFrame frame;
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

TEST(SocketFrame, RejectsIncompleteAndForeignBytes)
{
    io::SocketFrame frame;
    frame.sqe = {1, 2};
    const auto bytes = io::EncodeFrame(frame);

    EXPECT_THROW(io::DecodeFrame(bytes.data(), bytes.size() - 1), std::invalid_argument);
    EXPECT_THROW(io::DecodeFrame(bytes.data(), 4), std::invalid_argument);

    auto foreign = bytes;
    foreign[0] = 'X';
    EXPECT_THROW(io::DecodeFrame(foreign.data(), foreign.size()), std::invalid_argument);
}

}  // namespace
