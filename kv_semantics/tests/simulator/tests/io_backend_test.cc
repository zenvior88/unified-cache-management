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
#include <map>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>
#include "detail/IoData.h"
#include "detail/MemoryIoBackend.h"

namespace {
using namespace ucm::kv::simulator::io;

constexpr std::uint32_t kNamespaceId = 7;

MemoryIoBackend::NodeTable TwoNodes()
{
    return {
        {"127.20.1.11:6810", 1},
        {"127.20.1.12:6810", 2}
    };
}

class IoBackendTest : public testing::Test {
protected:
    MemoryIoBackend backend{TwoNodes()};
    Handle first{backend.Connect({"127.20.1.11", 6810})};
    Handle second{backend.Connect({"127.20.1.12", 6810})};
    std::vector<std::uint32_t> flag = std::vector<std::uint32_t>(kCqeDwords + 2, 0);
    std::vector<std::uint8_t> data;
    // Buffers behind the batch entry addresses.
    std::map<std::uint64_t, std::vector<std::uint8_t>> entryBuffers;
    // Addresses the device cannot resolve, so a request can name memory the
    // backend never sees.
    std::set<std::uint64_t> unreachable;

    Sqe Single(Opcode opcode, std::uint16_t cid, std::uint32_t namespaceId, const Key& key)
    {
        Sqe sqe;
        sqe.cid = cid;
        sqe.opcode = opcode;
        sqe.namespaceId = namespaceId;
        sqe.bufferLength = 512;
        sqe.keys.push_back(key);
        return sqe;
    }

    Sqe KeyList(Opcode opcode, std::uint16_t cid, std::uint32_t namespaceId, std::vector<Key> keys)
    {
        Sqe sqe;
        sqe.cid = cid;
        sqe.opcode = opcode;
        sqe.namespaceId = namespaceId;
        sqe.keys = std::move(keys);
        return sqe;
    }

    std::optional<Cqe> Submit(Handle handle, const Sqe& sqe)
    {
        const auto encoded = EncodeSqe(sqe);
        const IoRequest request{handle,
                                encoded.data(),
                                encoded.size(),
                                data.data(),
                                data.size(),
                                flag.data(),
                                [this](std::uint64_t address, std::size_t length) -> std::uint8_t* {
                                    if (unreachable.count(address) != 0) { return nullptr; }
                                    auto& buffer = entryBuffers[address];
                                    buffer.resize(length);
                                    return buffer.data();
                                }};
        return backend.Submit(request);
    }

    void Store(Handle handle, std::uint32_t namespaceId, const Key& key,
               const std::vector<std::uint8_t>& value)
    {
        data = value;
        auto sqe = Single(Opcode::kStore, 1, namespaceId, key);
        sqe.bufferLength = static_cast<std::uint32_t>(value.size());
        const auto completion = Submit(handle, sqe);
        ASSERT_TRUE(completion.has_value());
        ASSERT_EQ(completion->status, kStatusOk);
    }

    // Publishes the completion into the flag buffer and reads it back the way a
    // client does.
    CqeView Published(const Cqe& cqe, Opcode opcode, std::uint16_t batchNumber)
    {
        PublishCqe(flag.data(), cqe);
        return DecodeCqe(flag.data(), opcode, batchNumber);
    }
};

TEST_F(IoBackendTest, ResolvesNodeFromEndpoint)
{
    std::uint32_t node = 0;
    ASSERT_TRUE(backend.ResolveNode(first, node));
    EXPECT_EQ(node, 1u);
    ASSERT_TRUE(backend.ResolveNode(second, node));
    EXPECT_EQ(node, 2u);
}

TEST_F(IoBackendTest, RejectsUnknownEndpoint)
{
    EXPECT_THROW(backend.Connect({"10.0.0.1", 6810}), std::invalid_argument);
}

TEST_F(IoBackendTest, StoreIsolatedPerNode)
{
    const auto key = MakeKey(1);
    Store(first, 5, key, {1, 2, 3});
    Store(second, 5, key, {9, 9});

    data.assign(16, 0);
    ASSERT_TRUE(Submit(first, Single(Opcode::kRetrieve, 2, 5, key)).has_value());
    EXPECT_EQ(std::vector<std::uint8_t>(data.begin(), data.begin() + 3),
              (std::vector<std::uint8_t>{1, 2, 3}));

    data.assign(16, 0);
    ASSERT_TRUE(Submit(second, Single(Opcode::kRetrieve, 3, 5, key)).has_value());
    EXPECT_EQ(std::vector<std::uint8_t>(data.begin(), data.begin() + 2),
              (std::vector<std::uint8_t>{9, 9}));
}

TEST_F(IoBackendTest, NamespaceIsolation)
{
    const auto key = MakeKey(2);
    Store(first, 1, key, {1});
    Store(first, 2, key, {2});

    data.assign(8, 0);
    auto retrieve = Single(Opcode::kRetrieve, 4, 1, key);
    retrieve.bufferLength = 8;
    ASSERT_TRUE(Submit(first, retrieve).has_value());
    EXPECT_EQ(data[0], 1u);

    data.assign(8, 0);
    retrieve.namespaceId = 2;
    ASSERT_TRUE(Submit(first, retrieve).has_value());
    EXPECT_EQ(data[0], 2u);
}

TEST_F(IoBackendTest, PreloadedContentIsVisible)
{
    const auto key = MakeKey(3);
    const auto value = MakeValue(key, 24);
    backend.MutableStore().Put(1, 9, key, value);

    data.assign(64, 0);
    auto retrieve = Single(Opcode::kRetrieve, 5, 9, key);
    retrieve.bufferLength = 64;
    const auto completion = Submit(first, retrieve);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusOk);
    EXPECT_EQ(std::vector<std::uint8_t>(data.begin(), data.begin() + 24), value);
}

TEST_F(IoBackendTest, RetrieveMissReportsKeyNotExist)
{
    data.assign(8, 0);
    const auto completion = Submit(first, Single(Opcode::kRetrieve, 6, 1, MakeKey(4)));
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusKeyNotExist);
    EXPECT_TRUE(completion->result.empty());
    EXPECT_EQ(backend.Store().Requests().back().matched, 0u);
}

TEST_F(IoBackendTest, ExistStopsAtTheFirstMissingKey)
{
    const auto present = MakeKey(5);
    const auto missing = MakeKey(6);
    const auto later = MakeKey(7);
    Store(first, 1, present, {7});
    Store(first, 1, later, {8});

    const auto completion = Submit(first, KeyList(Opcode::kExist, 7, 1, {present, missing, later}));
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusCheckResultBuffer);
    const auto view = Published(*completion, Opcode::kExist, 3);
    EXPECT_EQ(view.existingKeyNumber, 1u);
    EXPECT_EQ(view.resultBuffer, (std::vector<std::uint8_t>{1, 0, 0}));
}

TEST_F(IoBackendTest, ExistWithSeekControlScansEveryKey)
{
    const auto present = MakeKey(8);
    const auto missing = MakeKey(9);
    const auto later = MakeKey(10);
    Store(first, 1, present, {7});
    Store(first, 1, later, {8});

    auto sqe = KeyList(Opcode::kExist, 8, 1, {present, missing, later});
    sqe.sc = true;
    const auto completion = Submit(first, sqe);
    ASSERT_TRUE(completion.has_value());
    const auto view = Published(*completion, Opcode::kExist, 3);
    EXPECT_EQ(view.existingKeyNumber, 2u);
    EXPECT_EQ(view.resultBuffer, (std::vector<std::uint8_t>{1, 0, 1}));
}

TEST_F(IoBackendTest, ExistSucceedsWhenEveryKeyIsPresent)
{
    const auto first_key = MakeKey(11);
    const auto second_key = MakeKey(12);
    Store(first, 1, first_key, {1});
    Store(first, 1, second_key, {2});

    const auto completion = Submit(first, KeyList(Opcode::kExist, 9, 1, {first_key, second_key}));
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusOk);
    EXPECT_TRUE(completion->result.empty());
    EXPECT_EQ(completion->head[0], 2u);
}

TEST_F(IoBackendTest, DeleteRemovesEntriesAndStaysSuccessful)
{
    const auto present = MakeKey(13);
    const auto missing = MakeKey(14);
    Store(first, 1, present, {1, 2});

    const auto completion = Submit(first, KeyList(Opcode::kDelete, 10, 1, {present, missing}));
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusOk);
    EXPECT_TRUE(completion->result.empty());
    EXPECT_EQ(backend.Store().CountForNode(1), 0u);

    data.assign(8, 0);
    const auto after = Submit(first, Single(Opcode::kRetrieve, 11, 1, present));
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(after->status, kStatusKeyNotExist);
}

TEST_F(IoBackendTest, BatchStoreAndRetrievePerEntry)
{
    const auto firstKey = MakeKey(15);
    const auto secondKey = MakeKey(16);
    const auto missing = MakeKey(17);

    Sqe store;
    store.cid = 12;
    store.opcode = Opcode::kBatchStore;
    store.namespaceId = 3;
    BatchEntry entry;
    entry.key = firstKey;
    entry.bufferAddress = 0x1000;
    entry.length = 4;
    store.entries.push_back(entry);
    entry.key = secondKey;
    entry.bufferAddress = 0x2000;
    store.entries.push_back(entry);

    entryBuffers[0x1000] = {1, 2, 3, 4};
    entryBuffers[0x2000] = {9, 9, 9, 9};
    const auto stored = Submit(first, store);
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(stored->status, kStatusOk);
    EXPECT_EQ(backend.Store().CountForNode(1), 2u);

    Sqe retrieve;
    retrieve.cid = 13;
    retrieve.opcode = Opcode::kBatchRetrieve;
    retrieve.namespaceId = 3;
    retrieve.entries.push_back({0, firstKey, 0x3000, 0, 4});
    retrieve.entries.push_back({0, missing, 0x4000, 0, 4});
    const auto loaded = Submit(first, retrieve);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(loaded->status, kStatusCheckResultBuffer);
    const auto view = Published(*loaded, Opcode::kBatchRetrieve, 2);
    EXPECT_EQ(view.resultBuffer,
              (std::vector<std::uint8_t>{kBatchEntryOk, kBatchEntryKeyNotFound}));
    EXPECT_EQ(entryBuffers[0x3000], (std::vector<std::uint8_t>{1, 2, 3, 4}));
}

TEST_F(IoBackendTest, DropSuppressesCompletion)
{
    backend.SetDropCompletions(true);
    data = {1, 2, 3};
    auto sqe = Single(Opcode::kStore, 14, 1, MakeKey(18));
    sqe.bufferLength = 3;
    EXPECT_FALSE(Submit(first, sqe).has_value());
    // The entry is still stored, so a dropped completion is not a lost write.
    EXPECT_EQ(backend.Store().CountForNode(1), 1u);
}

TEST_F(IoBackendTest, StaleHandleIsRejected)
{
    backend.Disconnect({first});
    std::uint32_t node = 0;
    EXPECT_FALSE(backend.ResolveNode(first, node));
    EXPECT_THROW(Submit(first, Single(Opcode::kStore, 15, 1, MakeKey(19))), std::runtime_error);
}

TEST_F(IoBackendTest, MemberNodeServesWithoutViolation)
{
    backend.SetMembers(kNamespaceId, {1, 2});
    Store(first, kNamespaceId, MakeKey(30), {1});
    EXPECT_TRUE(backend.Violations().empty());
}

TEST_F(IoBackendTest, ForeignNodeIsRecordedAndStillServed)
{
    backend.SetMembers(kNamespaceId, {1});
    Store(second, kNamespaceId, MakeKey(31), {1});
    ASSERT_EQ(backend.Violations().size(), 1u);
    EXPECT_EQ(backend.Violations().front().node, 2u);
    EXPECT_EQ(backend.Violations().front().namespaceId, kNamespaceId);
    EXPECT_EQ(backend.Store().CountForNode(2), 1u);
}

TEST_F(IoBackendTest, StrictPolicyRefusesForeignNode)
{
    backend.SetMembers(kNamespaceId, {1});
    backend.SetMembershipPolicy(MembershipPolicy::kStrict);
    data = {1, 2, 3};
    auto sqe = Single(Opcode::kStore, 16, kNamespaceId, MakeKey(32));
    sqe.bufferLength = 3;
    const auto completion = Submit(second, sqe);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusInvalidField);
    EXPECT_EQ(backend.Store().CountForNode(2), 0u);
    EXPECT_EQ(backend.Violations().size(), 1u);
}

TEST_F(IoBackendTest, UnconstrainedNamespaceHasNoViolations)
{
    Store(second, 4242, MakeKey(33), {1});
    EXPECT_TRUE(backend.Violations().empty());
}

TEST(IoNamespace, IdsAreStableAndDistinct)
{
    EXPECT_EQ(NamespaceId("images"), NamespaceId("images"));
    EXPECT_NE(NamespaceId("images"), NamespaceId("videos"));
    EXPECT_EQ(NamespaceId(""), Xxh32(nullptr, 0, kNamespaceIdSeed));
}

TEST_F(IoBackendTest, BusyCompletionLeavesTheStoreUntouched)
{
    backend.SetBusy(true);
    const auto completion = Submit(first, Single(Opcode::kStore, 20, 1, MakeKey(40)));
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusResourceBusy);
    EXPECT_EQ(backend.Store().CountForNode(1), 0u);
}

TEST_F(IoBackendTest, LinkFailureIsReportedForThatNodeOnly)
{
    backend.SetNodeLinkFailure(2, true);
    const auto failed = Submit(second, Single(Opcode::kStore, 21, 1, MakeKey(41)));
    ASSERT_TRUE(failed.has_value());
    EXPECT_EQ(failed->status, kStatusInternalError);
    EXPECT_EQ(backend.Store().CountForNode(2), 0u);

    data = {1, 2, 3};
    auto served = Single(Opcode::kStore, 22, 1, MakeKey(42));
    served.bufferLength = 3;
    const auto completion = Submit(first, served);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusOk);
    EXPECT_EQ(backend.Store().CountForNode(1), 1u);
}

TEST_F(IoBackendTest, ServingSetsFromSeveralOwnersAreUnioned)
{
    backend.SetMembers(9, {1});
    backend.AddMembers(9, {2});
    Store(first, 9, MakeKey(60), {1});
    Store(second, 9, MakeKey(61), {1});
    EXPECT_TRUE(backend.Violations().empty());

    // Dropping one owner's contribution leaves the other owner's nodes serving.
    backend.RemoveMembers(9, {2});
    Store(second, 9, MakeKey(62), {1});
    ASSERT_EQ(backend.Violations().size(), 1u);
    EXPECT_EQ(backend.Violations().back().node, 2u);
}

TEST_F(IoBackendTest, OverlappingOwnersKeepTheSharedNodeServing)
{
    backend.SetMembers(9, {1, 2});
    backend.AddMembers(9, {2, 3});
    // The first owner drops node 2, which the second owner still contributes.
    backend.RemoveMembers(9, {2});
    Store(second, 9, MakeKey(63), {1});
    EXPECT_TRUE(backend.Violations().empty());

    backend.RemoveMembers(9, {2});
    Store(second, 9, MakeKey(64), {1});
    ASSERT_EQ(backend.Violations().size(), 1u);
    EXPECT_EQ(backend.Violations().back().node, 2u);
}

TEST_F(IoBackendTest, RecordsEveryRequest)
{
    Store(first, 1, MakeKey(20), {1});
    Store(second, 2, MakeKey(21), {2});
    const auto& requests = backend.Store().Requests();
    ASSERT_EQ(requests.size(), 2u);
    EXPECT_EQ(requests[0].node, 1u);
    EXPECT_EQ(requests[0].namespaceId, 1u);
    EXPECT_EQ(requests[0].opcode, Opcode::kStore);
    EXPECT_EQ(requests[1].node, 2u);
    EXPECT_EQ(requests[1].namespaceId, 2u);
}

TEST_F(IoBackendTest, StoreWithoutAReachableBufferIsRefused)
{
    auto sqe = Single(Opcode::kStore, 23, 1, MakeKey(70));
    sqe.bufferAddress = 0x9000;
    sqe.bufferLength = 4;
    unreachable.insert(0x9000);

    const auto completion = Submit(first, sqe);
    ASSERT_TRUE(completion.has_value());
    // An application level error: the client must not fail over to another
    // node, and nothing may reach the store, not even an empty value.
    EXPECT_EQ(completion->status, kStatusInvalidField);
    EXPECT_EQ(backend.Store().CountForNode(1), 0u);
    EXPECT_EQ(backend.Store().Requests().back().status, kStatusInvalidField);
}

TEST_F(IoBackendTest, RetrieveWithoutAReachableBufferIsRefused)
{
    const auto key = MakeKey(71);
    backend.MutableStore().Put(1, 1, key, {1, 2, 3});
    auto sqe = Single(Opcode::kRetrieve, 24, 1, key);
    sqe.bufferAddress = 0x9000;
    sqe.bufferLength = 4;
    unreachable.insert(0x9000);

    const auto completion = Submit(first, sqe);
    ASSERT_TRUE(completion.has_value());
    // The entry is there and the device cannot hand it back, which is not a
    // missing key.
    EXPECT_EQ(completion->status, kStatusInvalidField);
    EXPECT_EQ(backend.Store().Requests().back().matched, 0u);
}

TEST_F(IoBackendTest, BatchEntryWithoutAReachableBufferIsNotRetryable)
{
    const auto stored = MakeKey(72);
    const auto unreachableKey = MakeKey(73);

    Sqe store;
    store.cid = 25;
    store.opcode = Opcode::kBatchStore;
    store.namespaceId = 1;
    store.entries.push_back({0, stored, 0x1000, 0, 4});
    store.entries.push_back({0, unreachableKey, 0x9000, 0, 4});
    entryBuffers[0x1000] = {1, 2, 3, 4};
    unreachable.insert(0x9000);

    const auto written = Submit(first, store);
    ASSERT_TRUE(written.has_value());
    EXPECT_EQ(written->status, kStatusCheckResultBuffer);
    EXPECT_EQ(Published(*written, Opcode::kBatchStore, 2).resultBuffer,
              (std::vector<std::uint8_t>{kBatchEntryOk, kBatchEntryRetryNotAdvised}));
    // Only the entry the device could read reached the store.
    EXPECT_EQ(backend.Store().CountForNode(1), 1u);

    Sqe retrieve;
    retrieve.cid = 26;
    retrieve.opcode = Opcode::kBatchRetrieve;
    retrieve.namespaceId = 1;
    retrieve.entries.push_back({0, stored, 0x9000, 0, 4});
    retrieve.entries.push_back({0, unreachableKey, 0x1000, 0, 4});

    const auto loaded = Submit(first, retrieve);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(loaded->status, kStatusCheckResultBuffer);
    EXPECT_EQ(Published(*loaded, Opcode::kBatchRetrieve, 2).resultBuffer,
              (std::vector<std::uint8_t>{kBatchEntryRetryNotAdvised, kBatchEntryKeyNotFound}));
}

TEST_F(IoBackendTest, ForcedEntryResultOnlyRewritesASuccess)
{
    EXPECT_THROW(backend.SetForcedEntryResult(Opcode::kStore, kBatchEntryOk),
                 std::invalid_argument);
    EXPECT_THROW(backend.SetForcedEntryResult(Opcode::kBatchStore, 0x10), std::invalid_argument);

    Sqe store;
    store.cid = 27;
    store.opcode = Opcode::kBatchStore;
    store.namespaceId = 1;
    store.entries.push_back({0, MakeKey(80), 0x1000, 0, 4});
    entryBuffers[0x1000] = {1, 2, 3, 4};

    backend.SetForcedEntryResult(Opcode::kBatchStore, kBatchEntryRetryAdvised);
    auto completion = Submit(first, store);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusCheckResultBuffer);
    EXPECT_EQ(Published(*completion, Opcode::kBatchStore, 1).resultBuffer,
              std::vector<std::uint8_t>{kBatchEntryRetryAdvised});

    // A busy device answers busy: the forced result never hides a fault.
    backend.SetBusy(true);
    completion = Submit(first, store);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusResourceBusy);
    backend.SetBusy(false);

    backend.ClearForcedEntryResults();
    completion = Submit(first, store);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusOk);
    EXPECT_TRUE(completion->result.empty());
}

}  // namespace
