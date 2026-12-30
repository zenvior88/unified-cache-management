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

// Contract test: the test-side codec must agree with the production protocol
// implementation, dword for dword. It is the only place where both sides meet,
// so a protocol change fails here instead of breaking the simulator build.

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <gtest/gtest.h>
#include <stdexcept>
#include <vector>
#include "IoData.h"
#include "IoWire.h"
#include "key_resolver.h"
#include "kv_protocol.h"

namespace {
using namespace sim::io;

kv::BinaryKey ToProductionKey(const Key& key)
{
    kv::BinaryKey converted{};
    std::memcpy(converted.data(), key.data(), key.size());
    return converted;
}

kv::ProtocolManager& Manager()
{
    static kv::ProtocolManager manager;
    return manager;
}

// Packs a production request into a zeroed buffer of the size it reports.
std::vector<std::uint32_t> PackProduction(kv::KvOpcode opcode, const kv::SqeRequest& request)
{
    const auto bytes = Manager().GetPackedSize(opcode, request);
    std::vector<std::uint32_t> buffer(bytes / sizeof(std::uint32_t), 0);
    const auto status = Manager().PackRequest(buffer.data(), opcode, request);
    EXPECT_TRUE(status.ok()) << status.message;
    return buffer;
}

std::vector<std::uint32_t> PackCore(const Sqe& sqe) { return EncodeSqe(sqe); }

Sqe BatchSqe(Opcode opcode, bool replyByWrite)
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

kv::KvBatchStoreRequest ProductionBatchStore(bool replyByWrite)
{
    kv::KvBatchStoreRequest request;
    request.cid = 0x2222;
    request.kv_ns_id = 11;
    request.dtype = 3;
    request.dspec = 9;
    request.rflag = replyByWrite;
    request.response_buffer_addr = replyByWrite ? 0x2000 : 0;
    request.response_mr_key = replyByWrite ? 0x55 : 0;
    request.lr = true;
    request.batch_number = 2;

    kv::KvBatchStoreEntry first;
    first.offset = 0;
    first.key = ToProductionKey(MakeKey(2));
    first.buffer_addr = 0x1000;
    first.mr_key = 0x1234;
    first.length = 512;
    kv::KvBatchStoreEntry second = first;
    second.offset = 512;
    second.key = ToProductionKey(MakeKey(3));
    second.buffer_addr = 0x2000;
    request.entries = {first, second};
    return request;
}

kv::KvBatchRetrieveRequest ProductionBatchRetrieve(bool replyByWrite)
{
    kv::KvBatchRetrieveRequest request;
    request.cid = 0x2222;
    request.kv_ns_id = 11;
    request.rflag = replyByWrite;
    request.response_buffer_addr = replyByWrite ? 0x2000 : 0;
    request.response_mr_key = replyByWrite ? 0x55 : 0;
    request.lr = true;
    request.batch_number = 2;

    kv::KvBatchRetrieveEntry first;
    first.offset = 0;
    first.key = ToProductionKey(MakeKey(2));
    first.buffer_addr = 0x1000;
    first.mr_key = 0x1234;
    first.length = 512;
    kv::KvBatchRetrieveEntry second = first;
    second.offset = 512;
    second.key = ToProductionKey(MakeKey(3));
    second.buffer_addr = 0x2000;
    request.entries = {first, second};
    return request;
}

Sqe SingleSqe(Opcode opcode)
{
    Sqe sqe;
    sqe.cid = 0x1234;
    sqe.opcode = opcode;
    sqe.namespaceId = 7;
    sqe.dtype = 3;
    sqe.dspec = 9;
    sqe.bufferAddress = 0x1000;
    sqe.bufferMrKey = 0x1234;
    sqe.bufferLength = 4096;
    sqe.dptrType = kDptrStandard;
    sqe.offset = 512;
    sqe.lr = true;
    sqe.length = 512;
    sqe.keys.push_back(MakeKey(1));
    return sqe;
}

kv::KvStoreRequest ProductionStore()
{
    kv::KvStoreRequest request;
    request.cid = 0x1234;
    request.kv_ns_id = 7;
    request.dtype = 3;
    request.dspec = 9;
    request.buffer_addr = 0x1000;
    request.mr_key = 0x1234;
    request.buffer_length = 4096;
    request.offset = 512;
    request.lr = true;
    request.length = 512;
    request.key = ToProductionKey(MakeKey(1));
    return request;
}

kv::KvRetrieveRequest ProductionRetrieve()
{
    kv::KvRetrieveRequest request;
    request.cid = 0x1234;
    request.kv_ns_id = 7;
    request.buffer_addr = 0x1000;
    request.mr_key = 0x1234;
    request.buffer_length = 4096;
    request.offset = 512;
    request.lr = true;
    request.length = 512;
    request.key = ToProductionKey(MakeKey(1));
    return request;
}

Sqe KeyListSqe(Opcode opcode, bool replyByWrite)
{
    Sqe sqe;
    sqe.cid = 0x4321;
    sqe.opcode = opcode;
    sqe.namespaceId = 11;
    sqe.replyByWrite = replyByWrite;
    sqe.responseAddress = replyByWrite ? 0x2000 : 0;
    sqe.responseMrKey = replyByWrite ? 0x55 : 0;
    sqe.sc = true;
    sqe.keys = {MakeKey(2), MakeKey(3)};
    return sqe;
}

kv::KvDeleteRequest ProductionDelete(bool replyByWrite)
{
    kv::KvDeleteRequest request;
    request.cid = 0x4321;
    request.kv_ns_id = 11;
    request.rflag = replyByWrite;
    request.response_buffer_addr = replyByWrite ? 0x2000 : 0;
    request.response_mr_key = replyByWrite ? 0x55 : 0;
    request.batch_number = 2;
    request.keys = {ToProductionKey(MakeKey(2)), ToProductionKey(MakeKey(3))};
    return request;
}

kv::KvExistRequest ProductionExist(bool replyByWrite)
{
    kv::KvExistRequest request;
    request.cid = 0x4321;
    request.kv_ns_id = 11;
    request.rflag = replyByWrite;
    request.response_buffer_addr = replyByWrite ? 0x2000 : 0;
    request.response_mr_key = replyByWrite ? 0x55 : 0;
    request.sc = true;
    request.batch_number = 2;
    request.keys = {ToProductionKey(MakeKey(2)), ToProductionKey(MakeKey(3))};
    return request;
}

// The probe carries the command dword and the reply target and nothing else.
Sqe KeepAliveSqe(bool replyByWrite)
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

kv::KvKeepAliveRequest ProductionKeepAlive(bool replyByWrite)
{
    kv::KvKeepAliveRequest request;
    request.cid = 0x0F4;
    request.rflag = replyByWrite;
    request.response_buffer_addr = replyByWrite ? 0x99AABBCCDDEEFF00ULL : 0;
    request.response_mr_key = replyByWrite ? 0x55 : 0;
    return request;
}

void ExpectSameDwords(const std::vector<std::uint32_t>& production,
                      const std::vector<std::uint32_t>& core)
{
    ASSERT_EQ(core.size(), production.size());
    for (std::size_t index = 0; index < core.size(); ++index) {
        EXPECT_EQ(core[index], production[index]) << "dword " << index;
    }
}

void ExpectProductionAccepts(const std::vector<std::uint32_t>& core)
{
    const auto status =
        Manager().VerifyPackedBuffer(core.data(), core.size() * sizeof(std::uint32_t));
    EXPECT_TRUE(status.ok()) << status.message;
}

void ExpectProductionRejects(const std::vector<std::uint32_t>& core)
{
    const auto status =
        Manager().VerifyPackedBuffer(core.data(), core.size() * sizeof(std::uint32_t));
    EXPECT_FALSE(status.ok()) << status.message;
}

// A grid both sides have to refuse: the test-side codec refuses it while it
// decodes, the production protocol while it verifies.
void ExpectBothRefuse(const std::vector<std::uint32_t>& core, const char* what)
{
    SCOPED_TRACE(what);
    EXPECT_THROW(DecodeSqe(core.data(), core.size()), std::invalid_argument);
    ExpectProductionRejects(core);
}

TEST(IoContract, StorePackingMatches)
{
    const auto production = PackProduction(kv::KvOpcode::Store, ProductionStore());
    const auto core = PackCore(SingleSqe(Opcode::kStore));
    ExpectSameDwords(production, core);
    ExpectProductionAccepts(core);
}

TEST(IoContract, RetrievePackingMatches)
{
    const auto production = PackProduction(kv::KvOpcode::Retrieve, ProductionRetrieve());
    const auto core = PackCore(SingleSqe(Opcode::kRetrieve));
    ExpectSameDwords(production, core);
    ExpectProductionAccepts(core);
}

TEST(IoContract, DeletePackingMatches)
{
    for (const bool replyByWrite : {false, true}) {
        const auto production =
            PackProduction(kv::KvOpcode::Delete, ProductionDelete(replyByWrite));
        const auto core = PackCore(KeyListSqe(Opcode::kDelete, replyByWrite));
        ExpectSameDwords(production, core);
        ExpectProductionAccepts(core);
    }
}

TEST(IoContract, ExistPackingMatches)
{
    for (const bool replyByWrite : {false, true}) {
        const auto production = PackProduction(kv::KvOpcode::Exist, ProductionExist(replyByWrite));
        const auto core = PackCore(KeyListSqe(Opcode::kExist, replyByWrite));
        ExpectSameDwords(production, core);
        ExpectProductionAccepts(core);
    }
}

TEST(IoContract, BatchStorePackingMatches)
{
    for (const bool replyByWrite : {false, true}) {
        const auto production =
            PackProduction(kv::KvOpcode::BatchStore, ProductionBatchStore(replyByWrite));
        const auto core = PackCore(BatchSqe(Opcode::kBatchStore, replyByWrite));
        ExpectSameDwords(production, core);
        ExpectProductionAccepts(core);
    }
}

TEST(IoContract, BatchRetrievePackingMatches)
{
    for (const bool replyByWrite : {false, true}) {
        const auto production =
            PackProduction(kv::KvOpcode::BatchRetrieve, ProductionBatchRetrieve(replyByWrite));
        const auto core = PackCore(BatchSqe(Opcode::kBatchRetrieve, replyByWrite));
        ExpectSameDwords(production, core);
        ExpectProductionAccepts(core);
    }
}

TEST(IoContract, KeepAlivePackingMatches)
{
    for (const bool replyByWrite : {false, true}) {
        const auto production =
            PackProduction(kv::KvOpcode::KeepAlive, ProductionKeepAlive(replyByWrite));
        const auto core = PackCore(KeepAliveSqe(replyByWrite));
        ExpectSameDwords(production, core);
        ExpectProductionAccepts(core);
    }
}

TEST(IoContract, KeepAliveRefusesWhatProductionRefuses)
{
    // A probe is pinned down completely, so both sides refuse the same grids:
    // the fixed bits, a namespace, a trailing dword, and a reply target that
    // disagrees with the reply bit.
    auto fixedBits = PackCore(KeepAliveSqe(false));
    fixedBits[0] |= (kFixedBits << 14);
    ExpectBothRefuse(fixedBits, "fixed bits in dword 0");

    auto namespaceId = PackCore(KeepAliveSqe(false));
    namespaceId[1] = 11;
    ExpectBothRefuse(namespaceId, "a namespace in dword 1");

    auto dtype = PackCore(KeepAliveSqe(false));
    dtype[2] = 1U << 13;
    ExpectBothRefuse(dtype, "dtype in dword 2");

    auto trailing = PackCore(KeepAliveSqe(false));
    trailing[15] = 1;
    ExpectBothRefuse(trailing, "a reserved dword 15");

    auto missingTarget = PackCore(KeepAliveSqe(true));
    missingTarget[3] = 0;
    missingTarget[4] = 0;
    ExpectBothRefuse(missingTarget, "a reply by write without an address");

    auto unexpectedTarget = PackCore(KeepAliveSqe(false));
    unexpectedTarget[5] = 0x55;
    ExpectBothRefuse(unexpectedTarget, "a posted reply with a response key");

    auto longer = PackCore(KeepAliveSqe(false));
    longer.push_back(0);
    ExpectBothRefuse(longer, "a grid longer than one SQE");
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

TEST(IoContract, BatchNumberOutOfRangeIsRefusedByBoth)
{
    const auto batch = BatchGrid(Opcode::kBatchStore, kMaxBatchNumber + 1);
    ExpectBothRefuse(batch, "batch store with 111 entries");

    const auto del = KeyListGrid(Opcode::kDelete, kMaxDeleteBatchNumber + 1);
    ExpectBothRefuse(del, "delete with 255 keys");

    const auto exist = KeyListGrid(Opcode::kExist, kMaxExistBatchNumber + 1);
    ExpectBothRefuse(exist, "exist with 257 keys");
}

TEST(IoContract, NamespaceIdMatchesKeyResolver)
{
    const auto resolver = kv::CreateDefaultKeyResolver(kv::KeyResolutionConfig{}, 0);
    for (const std::string name : {"images", "videos", "g0-data-images", "ns_with_underscore"}) {
        kv::ResolvedCacheKey resolved;
        ASSERT_TRUE(resolver->Resolve(kv::CacheKey::FromString("cache-key"), name, resolved).ok());
        EXPECT_EQ(NamespaceId(name), resolved.gnsid) << name;
    }
}

TEST(IoContract, CompletionDecodingMatches)
{
    Cqe cqe;
    cqe.head = {2, 0, 0};
    cqe.cid = 0x4321;
    cqe.status = 0x701;
    cqe.result = PackResultBits({true, false, true});
    std::vector<std::uint32_t> flag(kCqeDwords + 1, 0);
    PublishCqe(flag.data(), cqe);

    kv::KvResponse response;
    const auto status = Manager().UnpackResponse(flag.data(), kv::KvOpcode::Exist, 3, response);
    ASSERT_TRUE(status.ok()) << status.message;

    const auto view = DecodeCqe(flag.data(), Opcode::kExist, 3);
    EXPECT_EQ(view.cid, response.cid);
    EXPECT_EQ(view.status, response.status);
    EXPECT_EQ(view.existingKeyNumber, response.existing_key_number);
    EXPECT_EQ(view.resultBuffer, response.result_buffer);

    std::uint16_t cid = 0;
    ASSERT_TRUE(Manager().PollResponseCid(flag.data(), cid).ok());
    EXPECT_EQ(cid, view.cid);
}

}  // namespace
