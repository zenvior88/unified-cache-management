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
#include "detail/IoData.h"
#include "detail/IoWire.h"

namespace {
using namespace ucm::kv::simulator::io;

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
    EXPECT_EQ(view.resultBuffer, (std::vector<std::uint8_t>{1, 0, 1}));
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
    EXPECT_EQ(view.resultBuffer, (std::vector<std::uint8_t>{0, 1}));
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
    const std::vector<std::uint8_t> values = {0x1, 0x2, 0xF, 0x0, 0x7, 0x8, 0x3, 0x4, 0x5};
    const auto packed = PackResultNibbles(values);
    std::vector<std::uint32_t> flag(kCqeDwords + packed.size(), 0);
    Cqe cqe;
    cqe.cid = 0x44;
    cqe.result = packed;
    PublishCqe(flag.data(), cqe);
    const auto view = DecodeCqe(flag.data(), Opcode::kBatchRetrieve, 9);
    EXPECT_EQ(view.resultBuffer, values);
}

TEST(IoWire, DecodeRejectsShortHeader)
{
    std::vector<std::uint32_t> data(kSqeDwords - 1, 0);
    EXPECT_THROW(DecodeSqe(data.data(), data.size()), std::invalid_argument);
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

TEST(IoWire, DecodeRejectsUnknownOpcode)
{
    auto encoded = EncodeSqe(MakeSingle(Opcode::kStore));
    encoded[0] = (encoded[0] & ~0xFFU) | 0x7FU;
    EXPECT_THROW(DecodeSqe(encoded.data(), encoded.size()), std::invalid_argument);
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
