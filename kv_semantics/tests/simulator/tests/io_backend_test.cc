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
#include <filesystem>
#include <fstream>
#include <gtest/gtest.h>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>
#include "IoData.h"
#include "detail/MemoryIoBackend.h"

namespace {
using namespace sim::io;

constexpr std::uint32_t kNamespaceId = 7;
// The addresses a batch entry gets, so a case never invents one.
constexpr std::uint64_t kFirstEntryAddress = 0x10000;
constexpr std::uint64_t kEntryStride = 0x1000;

const Endpoint kFirstEndpoint{"127.20.1.11", 6810};
const Endpoint kSecondEndpoint{"127.20.1.12", 6810};

MemoryIoBackend::NodeTable TwoNodes()
{
    return {
        {EndpointKey(kFirstEndpoint),  1},
        {EndpointKey(kSecondEndpoint), 2}
    };
}

// The device on its own: what it stores per node and namespace, what it
// answers, and which requests it records as violations.
//
// The fixture offers one call per operation, so a case reads as a scenario.
// The wire itself stays available for the cases that need it: a request the
// device cannot decode, memory it cannot reach, a handle it no longer knows.
class IoBackendTest : public testing::Test {
protected:
    MemoryIoBackend backend{TwoNodes()};
    Handle first{backend.Connect(kFirstEndpoint)};
    Handle second{backend.Connect(kSecondEndpoint)};

    // One entry of a batch: a key and the bytes behind it.
    struct Item {
        Key key;
        Bytes value;
    };

    // A retrieve, with the bytes the device handed back.
    struct Loaded {
        Cqe completion;
        Bytes bytes;
    };

    // A batch retrieve, with the bytes the device handed back per entry.
    struct BatchLoaded {
        Cqe completion;
        std::vector<Bytes> values;
    };

    // Declares which nodes serve a namespace.
    void Serve(std::uint32_t namespaceId, NodeSet nodes)
    {
        backend.AddMembers(namespaceId, std::move(nodes));
    }

    // Stores a value and expects the device to accept it, which is what an
    // arrange step wants.
    void Store(Handle node, std::uint32_t namespaceId, const Key& key, const Bytes& value)
    {
        data = value;
        auto sqe = Single(Opcode::kStore, NextCid(), namespaceId, key);
        sqe.bufferLength = static_cast<std::uint32_t>(value.size());
        const auto completion = Submit(node, sqe);
        ASSERT_TRUE(completion.has_value());
        ASSERT_EQ(completion->status, kStatusOk);
    }

    // Reads size bytes of a key into a buffer of exactly that size.
    Loaded Retrieve(Handle node, std::uint32_t namespaceId, const Key& key, std::size_t size)
    {
        data.assign(size, 0);
        auto sqe = Single(Opcode::kRetrieve, NextCid(), namespaceId, key);
        sqe.bufferLength = static_cast<std::uint32_t>(size);
        const auto completion = Submit(node, sqe);
        // A dropped completion fails the case here, so the value below is real.
        if (!completion.has_value()) { ADD_FAILURE() << "the device dropped a retrieve"; }
        return {completion.value_or(Cqe{}), data};
    }

    std::optional<Cqe> Exists(Handle node, std::uint32_t namespaceId, const std::vector<Key>& keys,
                              bool seekControl = false)
    {
        auto sqe = KeyList(Opcode::kExist, NextCid(), namespaceId, keys);
        sqe.sc = seekControl;
        return Submit(node, sqe);
    }

    std::optional<Cqe> Erase(Handle node, std::uint32_t namespaceId, const std::vector<Key>& keys)
    {
        return Submit(node, KeyList(Opcode::kDelete, NextCid(), namespaceId, keys));
    }

    std::optional<Cqe> BatchStore(Handle node, std::uint32_t namespaceId,
                                  const std::vector<Item>& items)
    {
        Sqe sqe;
        sqe.cid = NextCid();
        sqe.opcode = Opcode::kBatchStore;
        sqe.namespaceId = namespaceId;
        auto address = kFirstEntryAddress;
        for (const auto& item : items) {
            sqe.entries.push_back(
                {0, item.key, address, 0, static_cast<std::uint32_t>(item.value.size())});
            entryBuffers[address] = item.value;
            address += kEntryStride;
        }
        return Submit(node, sqe);
    }

    BatchLoaded BatchRetrieve(Handle node, std::uint32_t namespaceId, const std::vector<Key>& keys,
                              std::size_t size)
    {
        Sqe sqe;
        sqe.cid = NextCid();
        sqe.opcode = Opcode::kBatchRetrieve;
        sqe.namespaceId = namespaceId;
        std::vector<std::uint64_t> addresses;
        auto address = kFirstEntryAddress;
        for (const auto& key : keys) {
            sqe.entries.push_back({0, key, address, 0, static_cast<std::uint32_t>(size)});
            entryBuffers[address] = Bytes(size, 0);
            addresses.push_back(address);
            address += kEntryStride;
        }
        const auto completion = Submit(node, sqe);
        // A dropped completion fails the case here, so the value below is real.
        if (!completion.has_value()) { ADD_FAILURE() << "the device dropped a batch retrieve"; }
        BatchLoaded loaded{completion.value_or(Cqe{}), {}};
        for (const auto entry : addresses) { loaded.values.push_back(entryBuffers[entry]); }
        return loaded;
    }

    // The probe of the data plane: no namespace, no key, no buffer.
    std::optional<Cqe> KeepAlive(Handle node)
    {
        Sqe sqe;
        sqe.cid = NextCid();
        sqe.opcode = Opcode::kKeepAlive;
        sqe.fixedBits = 0;
        return Submit(node, sqe);
    }

    // Publishes the completion into the flag buffer and reads it back the way a
    // client does.
    CqeView Published(const Cqe& cqe, Opcode opcode, std::uint16_t batchNumber)
    {
        PublishCqe(flag.data(), cqe);
        return DecodeCqe(flag.data(), opcode, batchNumber);
    }

    // The wire itself: one request of a single key opcode, one of a key list
    // opcode, and the submission that carries it to the device.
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

    std::vector<std::uint32_t> flag = std::vector<std::uint32_t>(kCqeDwords + 2, 0);
    Bytes data;
    // Buffers behind the batch entry addresses.
    std::map<std::uint64_t, Bytes> entryBuffers;
    // Addresses the device cannot resolve, so a request can name memory the
    // backend never sees.
    std::set<std::uint64_t> unreachable;

private:
    std::uint16_t nextCid_{1};
    std::uint16_t NextCid() { return nextCid_++; }
};

TEST_F(IoBackendTest, ResolvesNodeFromEndpoint)
{
    // A connection belongs to the node its endpoint names.
    std::uint32_t node = 0;
    ASSERT_TRUE(backend.ResolveNode(first, node));
    EXPECT_EQ(node, 1u);
    ASSERT_TRUE(backend.ResolveNode(second, node));
    EXPECT_EQ(node, 2u);
}

TEST_F(IoBackendTest, RejectsUnknownEndpoint)
{
    // The device only knows the endpoints it was built with.
    EXPECT_THROW(backend.Connect({"10.0.0.1", 6810}), std::invalid_argument);
}

TEST_F(IoBackendTest, StoreIsolatedPerNode)
{
    // The same key on two nodes holds two values.
    const auto key = MakeKey(1);
    Store(first, 5, key, {1, 2, 3});
    Store(second, 5, key, {9, 9});

    EXPECT_EQ(Retrieve(first, 5, key, 3).bytes, (Bytes{1, 2, 3}));
    EXPECT_EQ(Retrieve(second, 5, key, 2).bytes, (Bytes{9, 9}));
}

TEST_F(IoBackendTest, NamespaceIsolation)
{
    // The same key on one node holds one value per namespace.
    const auto key = MakeKey(2);
    Store(first, 1, key, {1});
    Store(first, 2, key, {2});

    EXPECT_EQ(Retrieve(first, 1, key, 1).bytes, (Bytes{1}));
    EXPECT_EQ(Retrieve(first, 2, key, 1).bytes, (Bytes{2}));
}

TEST_F(IoBackendTest, PreloadedContentIsVisible)
{
    // Content the device already holds is readable like anything it stored.
    const auto key = MakeKey(3);
    const auto value = MakeValue(key, 24);
    backend.MutableStore().Put(1, 9, key, value);

    const auto loaded = Retrieve(first, 9, key, 24);
    EXPECT_EQ(loaded.completion.status, kStatusOk);
    EXPECT_EQ(loaded.bytes, value);
}

TEST_F(IoBackendTest, RetrieveMissReportsKeyNotExist)
{
    // A single key retrieve has no per key result buffer, so a miss travels as
    // a status and the journal records that nothing matched.
    const auto loaded = Retrieve(first, 1, MakeKey(4), 8);
    EXPECT_EQ(loaded.completion.status, kStatusKeyNotExist);
    EXPECT_TRUE(loaded.completion.result.empty());
    EXPECT_EQ(backend.Store().Requests().back().matched, 0u);
}

TEST_F(IoBackendTest, ExistStopsAtTheFirstMissingKey)
{
    // Without seek control the device stops at the first missing key and
    // reports how many leading keys exist.
    const auto present = MakeKey(5);
    const auto missing = MakeKey(6);
    const auto later = MakeKey(7);
    Store(first, 1, present, {7});
    Store(first, 1, later, {8});

    const auto completion = Exists(first, 1, {present, missing, later});
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusCheckResultBuffer);
    const auto view = Published(*completion, Opcode::kExist, 3);
    EXPECT_EQ(view.existingKeyNumber, 1u);
    EXPECT_EQ(view.resultBuffer, (Bytes{1, 0, 0}));
}

TEST_F(IoBackendTest, ExistWithSeekControlScansEveryKey)
{
    // With seek control the device looks at every key, so a missing key in the
    // middle no longer hides the ones behind it.
    const auto present = MakeKey(8);
    const auto missing = MakeKey(9);
    const auto later = MakeKey(10);
    Store(first, 1, present, {7});
    Store(first, 1, later, {8});

    const auto completion = Exists(first, 1, {present, missing, later}, /*seekControl=*/true);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusCheckResultBuffer);
    const auto view = Published(*completion, Opcode::kExist, 3);
    EXPECT_EQ(view.existingKeyNumber, 2u);
    EXPECT_EQ(view.resultBuffer, (Bytes{1, 0, 1}));
}

TEST_F(IoBackendTest, ExistSucceedsWhenEveryKeyIsPresent)
{
    // Every key present means a plain success: no result buffer to read.
    const auto firstKey = MakeKey(11);
    const auto secondKey = MakeKey(12);
    Store(first, 1, firstKey, {1});
    Store(first, 1, secondKey, {2});

    const auto completion = Exists(first, 1, {firstKey, secondKey});
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusOk);
    EXPECT_TRUE(completion->result.empty());
    EXPECT_EQ(completion->head[0], 2u);
}

TEST_F(IoBackendTest, DeleteRemovesEntriesAndStaysSuccessful)
{
    // Deleting a key that is not there succeeds as well, so the completion
    // carries no per key result.
    const auto present = MakeKey(13);
    const auto missing = MakeKey(14);
    Store(first, 1, present, {1, 2});

    const auto completion = Erase(first, 1, {present, missing});
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusOk);
    EXPECT_TRUE(completion->result.empty());
    EXPECT_EQ(backend.Store().CountForNode(1), 0u);
    EXPECT_EQ(Retrieve(first, 1, present, 8).completion.status, kStatusKeyNotExist);
}

TEST_F(IoBackendTest, StagedAndEncodedRequestsShareStorage)
{
    const auto key = MakeKey(15);
    Bytes value{1, 2, 3, 4};
    Sqe sqe;
    sqe.opcode = Opcode::kBatchStore;
    sqe.namespaceId = kNamespaceId;
    sqe.batchNumber = 1;
    sqe.entries.push_back({0, key, kFirstEntryAddress, 0, 4});
    RequestBuffers local;
    local.entries.push_back({value.data(), value.size()});

    const auto written = backend.Execute(first, sqe, local);
    ASSERT_TRUE(written);
    ASSERT_EQ(written->status, kStatusOk);
    EXPECT_EQ(Retrieve(first, kNamespaceId, key, 4).bytes, value);

    ASSERT_TRUE(BatchStore(first, kNamespaceId,
                           {
                               {key, {5, 6, 7, 8}}
    }));
    sqe.opcode = Opcode::kBatchRetrieve;
    const auto loaded = backend.Execute(first, sqe, local);
    ASSERT_TRUE(loaded);
    EXPECT_EQ(loaded->status, kStatusOk);
    EXPECT_EQ(value, (Bytes{5, 6, 7, 8}));

    local.entries[0].capacity = 3;
    EXPECT_THROW(backend.Execute(first, sqe, local), InvalidField);
    EXPECT_THROW(backend.Execute(first, sqe, {}), InvalidField);
}

TEST_F(IoBackendTest, BatchStoreAndRetrievePerEntry)
{
    // Two keys go in with one batch; a third key was never stored, so the
    // completion points at the per key results and the stored key still comes
    // back.
    const auto stored = MakeKey(15);
    const auto alsoStored = MakeKey(16);
    const auto missing = MakeKey(17);

    const auto written = BatchStore(first, 3,
                                    {
                                        {stored,     {1, 2, 3, 4}},
                                        {alsoStored, {9, 9, 9, 9}}
    });
    ASSERT_TRUE(written.has_value());
    EXPECT_EQ(written->status, kStatusOk);
    EXPECT_EQ(backend.Store().CountForNode(1), 2u);

    const auto loaded = BatchRetrieve(first, 3, {stored, missing}, 4);
    EXPECT_EQ(loaded.completion.status, kStatusCheckResultBuffer);
    EXPECT_EQ(Published(loaded.completion, Opcode::kBatchRetrieve, 2).resultBuffer,
              (Bytes{kBatchEntryOk, kBatchEntryKeyNotFound}));
    EXPECT_EQ(loaded.values[0], (Bytes{1, 2, 3, 4}));
}

TEST_F(IoBackendTest, KeepAliveCompletesWithoutTouchingTheStore)
{
    // A probe asks whether the device is there: it reads and writes nothing, so
    // the completion is a plain success and the journal keeps the request.
    const auto completion = KeepAlive(first);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusOk);
    EXPECT_TRUE(completion->result.empty());
    EXPECT_EQ(backend.Store().CountForNode(1), 0u);

    const auto& requests = backend.Store().Requests();
    ASSERT_EQ(requests.size(), 1u);
    EXPECT_EQ(requests.back().opcode, Opcode::kKeepAlive);
    EXPECT_EQ(requests.back().node, 1u);
    EXPECT_TRUE(requests.back().keys.empty());
}

TEST_F(IoBackendTest, KeepAliveIsNeverANamespaceViolation)
{
    // A probe names no namespace, so a device that serves a fixed set still
    // answers it and the strict policy never refuses it.
    backend.SetServedNamespaces({kNamespaceId});
    backend.SetMembershipPolicy(MembershipPolicy::kStrict);

    const auto completion = KeepAlive(second);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusOk);
    EXPECT_TRUE(backend.Violations().empty());
}

TEST_F(IoBackendTest, KeepAliveSeesTheFaultsOfTheDevice)
{
    // Finding out whether the device answers is what a probe is for, so a busy
    // device and a broken link both show in its completion.
    backend.SetBusy(true);
    auto completion = KeepAlive(first);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusResourceBusy);
    backend.SetBusy(false);

    backend.SetNodeLinkFailure(1, true);
    completion = KeepAlive(first);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusInternalError);
}

TEST_F(IoBackendTest, StoreAtOffsetGrowsTheValueWithZeros)
{
    const auto key = MakeKey(90);
    const auto block = MakeValue(key, 512);
    data = block;
    auto sqe = Single(Opcode::kStore, 30, 1, key);
    sqe.offset = 512;
    sqe.bufferLength = 512;
    const auto completion = Submit(first, sqe);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusOk);

    data.assign(1024, 0xFF);
    auto load = Single(Opcode::kRetrieve, 31, 1, key);
    load.bufferLength = 1024;
    const auto loaded = Submit(first, load);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(loaded->status, kStatusOk);
    Bytes expected(512, 0);
    expected.insert(expected.end(), block.begin(), block.end());
    EXPECT_EQ(data, expected);
}

TEST_F(IoBackendTest, StoreAtOffsetOverwritesInPlace)
{
    const auto key = MakeKey(91);
    const auto original = MakeValue(key, 1024);
    data = original;
    auto store = Single(Opcode::kStore, 32, 1, key);
    store.bufferLength = 1024;
    ASSERT_TRUE(Submit(first, store).has_value());

    const auto patch = MakeValue(MakeKey(92), 512);
    data = patch;
    auto overwrite = Single(Opcode::kStore, 33, 1, key);
    overwrite.offset = 512;
    overwrite.bufferLength = 512;
    ASSERT_TRUE(Submit(first, overwrite).has_value());

    data.assign(1024, 0xFF);
    auto load = Single(Opcode::kRetrieve, 34, 1, key);
    load.bufferLength = 1024;
    ASSERT_TRUE(Submit(first, load).has_value());
    Bytes expected(original.begin(), original.begin() + 512);
    expected.insert(expected.end(), patch.begin(), patch.end());
    EXPECT_EQ(data, expected);
}

TEST_F(IoBackendTest, RetrieveAtOffsetZeroFillsPastTheValue)
{
    const auto key = MakeKey(93);
    data = MakeValue(key, 512);
    auto store = Single(Opcode::kStore, 35, 1, key);
    store.bufferLength = 512;
    ASSERT_TRUE(Submit(first, store).has_value());

    data.assign(1024, 0xFF);
    auto sqe = Single(Opcode::kRetrieve, 36, 1, key);
    sqe.offset = 512;
    sqe.bufferLength = 1024;
    const auto completion = Submit(first, sqe);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusOk);
    EXPECT_EQ(data, Bytes(1024, 0));
}

TEST_F(IoBackendTest, BatchEntriesHonourTheirOffset)
{
    const auto key = MakeKey(94);
    const auto block = MakeValue(key, 512);
    Sqe store;
    store.cid = 37;
    store.opcode = Opcode::kBatchStore;
    store.namespaceId = 1;
    store.entries.push_back({512, key, 0x1000, 0, 512});
    entryBuffers[0x1000] = block;

    const auto written = Submit(first, store);
    ASSERT_TRUE(written.has_value());
    EXPECT_EQ(written->status, kStatusOk);

    Sqe retrieve;
    retrieve.cid = 38;
    retrieve.opcode = Opcode::kBatchRetrieve;
    retrieve.namespaceId = 1;
    retrieve.entries.push_back({0, key, 0x2000, 0, 1024});
    entryBuffers[0x2000] = Bytes(1024, 0xFF);

    const auto loaded = Submit(first, retrieve);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(loaded->status, kStatusOk);
    Bytes expected(512, 0);
    expected.insert(expected.end(), block.begin(), block.end());
    EXPECT_EQ(entryBuffers[0x2000], expected);
}

TEST_F(IoBackendTest, DropSuppressesCompletion)
{
    // A dropped completion is not a lost write: the entry still lands.
    backend.SetDropCompletions(true);
    data = {1, 2, 3};
    auto sqe = Single(Opcode::kStore, 14, 1, MakeKey(18));
    sqe.bufferLength = 3;
    EXPECT_FALSE(Submit(first, sqe).has_value());
    EXPECT_EQ(backend.Store().CountForNode(1), 1u);
}

TEST_F(IoBackendTest, StaleHandleIsRejected)
{
    // A request on a connection the client gave up never reaches the store.
    backend.Disconnect({first});
    std::uint32_t node = 0;
    EXPECT_FALSE(backend.ResolveNode(first, node));
    EXPECT_THROW(Submit(first, Single(Opcode::kStore, 15, 1, MakeKey(19))), std::runtime_error);
}

TEST_F(IoBackendTest, MemberNodeServesWithoutViolation)
{
    // A request that reaches a node of the serving set is served quietly.
    Serve(kNamespaceId, {1, 2});
    Store(first, kNamespaceId, MakeKey(30), {1});
    EXPECT_TRUE(backend.Violations().empty());
}

TEST_F(IoBackendTest, ForeignNodeIsRecordedAndStillServed)
{
    // A routing mistake is recorded as a violation, and the permissive policy
    // serves the request anyway.
    Serve(kNamespaceId, {1});
    Store(second, kNamespaceId, MakeKey(31), {1});

    ASSERT_EQ(backend.Violations().size(), 1u);
    EXPECT_EQ(backend.Violations().front().node, 2u);
    EXPECT_EQ(backend.Violations().front().namespaceId, kNamespaceId);
    EXPECT_EQ(backend.Store().CountForNode(2), 1u);
}

TEST_F(IoBackendTest, StrictPolicyRefusesForeignNode)
{
    // The strict policy refuses the request with an application level error, so
    // the client does not fail over, and nothing reaches the store.
    Serve(kNamespaceId, {1});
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
    // A namespace nobody declared is served by every node.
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
    // A busy device answers busy and stores nothing, so the client may retry.
    backend.SetBusy(true);
    const auto completion = Submit(first, Single(Opcode::kStore, 20, 1, MakeKey(40)));
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusResourceBusy);
    EXPECT_EQ(backend.Store().CountForNode(1), 0u);
}

TEST_F(IoBackendTest, LinkFailureIsReportedForThatNodeOnly)
{
    // A broken link is an internal error of that node; the other node serves.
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
    // Two owners declare the same namespace; a node stays served while any
    // owner contributes it.
    backend.AddMembers(9, {1});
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
    // Both owners contribute node 2, so it survives the first owner dropping it
    // and only stops serving when the second one drops it too.
    backend.AddMembers(9, {1, 2});
    backend.AddMembers(9, {2, 3});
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
    // The journal keeps the node, the namespace and the opcode of every
    // request, whatever the device answered.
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
    // Memory the device cannot reach is an application level error: the client
    // must not fail over, and nothing may reach the store, not even an empty
    // value.
    auto sqe = Single(Opcode::kStore, 23, 1, MakeKey(70));
    sqe.bufferAddress = 0x9000;
    sqe.bufferLength = 4;
    unreachable.insert(0x9000);

    const auto completion = Submit(first, sqe);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusCheckResultBuffer);
    EXPECT_EQ(backend.Store().CountForNode(1), 0u);
    EXPECT_EQ(backend.Store().Requests().back().status, kStatusCheckResultBuffer);
}

TEST_F(IoBackendTest, RetrieveWithoutAReachableBufferIsRefused)
{
    // The entry is there and the device cannot hand it back, which is not a
    // missing key.
    const auto key = MakeKey(71);
    backend.MutableStore().Put(1, 1, key, {1, 2, 3});
    auto sqe = Single(Opcode::kRetrieve, 24, 1, key);
    sqe.bufferAddress = 0x9000;
    sqe.bufferLength = 4;
    unreachable.insert(0x9000);

    const auto completion = Submit(first, sqe);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusCheckResultBuffer);
    EXPECT_EQ(backend.Store().Requests().back().matched, 0u);
}

TEST_F(IoBackendTest, BatchEntryWithoutAReachableBufferIsNotRetryable)
{
    // One entry of a batch names memory the device cannot reach. That entry
    // reports an error a retry does not fix, and the entries around it still
    // work.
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
              (Bytes{kBatchEntryOk, kBatchEntryRetryNotAdvised}));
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
              (Bytes{kBatchEntryRetryNotAdvised, kBatchEntryKeyNotFound}));
}

TEST_F(IoBackendTest, ForcedEntryResultOnlyRewritesASuccess)
{
    // A forced per key result rewrites a completion that already succeeded, so
    // it never hides a fault, and it applies to the batch opcodes only.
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
              Bytes{kBatchEntryRetryAdvised});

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

TEST(IoBackend, AnObjectPastTheLimitIsRefused)
{
    MemoryIoBackend backend{TwoNodes(), std::make_unique<MemoryIoStore>(1024)};
    const auto handle = backend.Connect(kFirstEndpoint);
    Bytes data(512, 7);
    std::vector<std::uint32_t> flag(kCqeDwords + 2, 0);

    Sqe sqe;
    sqe.cid = 1;
    sqe.opcode = Opcode::kStore;
    sqe.namespaceId = 1;
    sqe.offset = 1024;
    sqe.bufferLength = 512;
    sqe.keys.push_back(MakeKey(1));

    const auto encoded = EncodeSqe(sqe);
    const IoRequest request{
        handle, encoded.data(), encoded.size(), data.data(), data.size(), flag.data(), {}};
    const auto completion = backend.Submit(request);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusOutOfCreateSize);
    EXPECT_EQ(backend.Store().CountForNode(1), 0u);
}

TEST(IoBackend, AStorageFailureIsAWriteFault)
{
    const auto root = std::filesystem::temp_directory_path() / "kv-io-not-a-directory";
    std::filesystem::remove_all(root);
    {
        std::ofstream create(root);
    }
    MemoryIoBackend backend{TwoNodes(), std::make_unique<FileIoStore>(root / "store")};
    const auto handle = backend.Connect(kFirstEndpoint);
    Bytes data(512, 7);
    std::vector<std::uint32_t> flag(kCqeDwords + 2, 0);

    Sqe sqe;
    sqe.cid = 1;
    sqe.opcode = Opcode::kStore;
    sqe.namespaceId = 1;
    sqe.bufferLength = 512;
    sqe.keys.push_back(MakeKey(1));

    const auto encoded = EncodeSqe(sqe);
    const IoRequest request{
        handle, encoded.data(), encoded.size(), data.data(), data.size(), flag.data(), {}};
    const auto completion = backend.Submit(request);
    ASSERT_TRUE(completion.has_value());
    EXPECT_EQ(completion->status, kStatusWriteFault);
    std::filesystem::remove(root);
}

}  // namespace
