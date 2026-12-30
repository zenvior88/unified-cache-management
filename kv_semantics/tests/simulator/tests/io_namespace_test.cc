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

// Production client against the in-process device. Observe routing at the store.

#include <cstdint>
#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <vector>
#include "IoData.h"
#include "detail/MemoryIoBackend.h"
#include "tests/client_io.h"

using namespace sim;

namespace {

constexpr std::size_t kValueSize = 512;

class NamespaceTest : public testing::Test {
protected:
    std::shared_ptr<io::MemoryIoBackend> storage =
        std::make_shared<io::MemoryIoBackend>(io::MemoryIoBackend::NodeTable{});

    const EndpointList nodes{
        {1, "127.20.1.11"},
        {2, "127.20.1.12"}
    };

    void SetUp() override
    {
        for (const auto& node : nodes) {
            storage->AddNode(io::EndpointKey(node.address, node.port), node.nodeId);
        }
        for (const auto* name : {"images", "videos"}) {
            storage->AddMembers(io::NamespaceId(name), {1, 2});
        }
    }
};

TEST_F(NamespaceTest, RoundTripThroughAServingNode)
{
    auto client = tests::CreateInProcessClient(nodes, storage);
    tests::ClientIo ops(*client);
    const io::Bytes value(kValueSize, 42);
    ASSERT_TRUE(ops.Put("images", "photo", value).ok());
    const auto& requests = storage->Store().Requests();
    ASSERT_FALSE(requests.empty());
    const auto& request = requests.back();
    EXPECT_EQ(request.namespaceId, io::NamespaceId("images"));
    EXPECT_TRUE(storage->Store().Contains(request.node, request.namespaceId, request.key));
    io::Bytes loaded;
    ASSERT_TRUE(ops.Get("images", "photo", kValueSize, loaded).ok());
    EXPECT_EQ(loaded, value);
    EXPECT_TRUE(storage->Violations().empty());
}

TEST_F(NamespaceTest, OneClientCanWriteTheSameKeyToDifferentNamespaces)
{
    auto client = tests::CreateInProcessClient(nodes, storage);
    tests::ClientIo ops(*client);
    const io::Bytes image(kValueSize, 8);
    const io::Bytes video(kValueSize, 9);
    ASSERT_TRUE(ops.Put("images", "shared-key", image).ok());
    ASSERT_TRUE(ops.Put("videos", "shared-key", video).ok());

    // The device sees the same resolved key. The namespace ID selects the slot.
    const auto& store = storage->Store();
    const auto& writes = store.Requests();
    ASSERT_EQ(writes.size(), 2u);
    ASSERT_EQ(writes[0].key, writes[1].key);
    io::Bytes loaded;
    ASSERT_EQ(store.Get(writes[0].node, io::NamespaceId("images"), writes[0].key, loaded),
              io::StoreResult::kOk);
    EXPECT_EQ(loaded, image);
    ASSERT_EQ(store.Get(writes[1].node, io::NamespaceId("videos"), writes[1].key, loaded),
              io::StoreResult::kOk);
    EXPECT_EQ(loaded, video);

    ASSERT_TRUE(ops.Get("images", "shared-key", kValueSize, loaded).ok());
    EXPECT_EQ(loaded, image);
    ASSERT_TRUE(ops.Get("videos", "shared-key", kValueSize, loaded).ok());
    EXPECT_EQ(loaded, video);
    EXPECT_TRUE(storage->Violations().empty());
}

TEST_F(NamespaceTest, MissingKeysAreReported)
{
    auto client = tests::CreateInProcessClient(nodes, storage);
    tests::ClientIo ops(*client);
    const std::string key = "missing";

    io::Bytes loaded;
    const auto read = ops.Get("images", key, kValueSize, loaded);
    ASSERT_EQ(read.entries.size(), 1u);
    EXPECT_FALSE(read.entries.front().ok());
    EXPECT_EQ(storage->Store().Requests().back().matched, 0u);

    const auto queried = ops.Exists("images", "missing");
    ASSERT_TRUE(queried.query.has_value());
    ASSERT_EQ(queried.query->exists.size(), 1u);
    EXPECT_EQ(queried.query->exists[0], 0);

    // Deleting a key that is not present still completes; the outcome travels in
    // the entry result rather than as a transport failure.
    const auto erased = ops.Erase("images", "missing");
    EXPECT_NE(erased.status.code, kv::StatusCode::TASK_NOT_FOUND);
    EXPECT_EQ(storage->Store().CountForNode(1) + storage->Store().CountForNode(2), 0u);
    EXPECT_TRUE(storage->Violations().empty());
}

TEST_F(NamespaceTest, MixedBatchReportsPerEntryStatus)
{
    auto client = tests::CreateInProcessClient(nodes, storage);
    tests::ClientIo ops(*client);
    ASSERT_TRUE(
        ops.PutBatch("images", {"a", "b"}, {io::Bytes(kValueSize, 1), io::Bytes(kValueSize, 2)})
            .ok());
    tests::ValueList loaded;
    const auto read =
        ops.GetBatch("images", {"a", "b", "missing-1", "missing-2"}, kValueSize, loaded);
    ASSERT_EQ(read.entries.size(), 4u);
    EXPECT_TRUE(read.entries[0].ok());
    EXPECT_TRUE(read.entries[1].ok());
    EXPECT_FALSE(read.entries[2].ok());
    EXPECT_FALSE(read.entries[3].ok());
    EXPECT_TRUE(storage->Violations().empty());
}

TEST_F(NamespaceTest, LengthsOutsideASlotAreRefused)
{
    auto client = tests::CreateInProcessClient(nodes, storage);
    tests::ClientIo ops(*client);
    const std::string key = "size-check";

    EXPECT_THROW(ops.Put("images", key, io::Bytes{}), std::invalid_argument);
    EXPECT_THROW(ops.Put("images", key, io::Bytes(511)), std::invalid_argument);
    EXPECT_THROW(ops.Put("images", key, io::Bytes(tests::ClientIo::kSlotSize + 512)),
                 std::invalid_argument);

    io::Bytes loaded;
    EXPECT_THROW(ops.Get("images", key, 0, loaded), std::invalid_argument);
    EXPECT_THROW(ops.Get("images", key, 513, loaded), std::invalid_argument);
    EXPECT_THROW(ops.Get("images", key, tests::ClientIo::kSlotSize + 512, loaded),
                 std::invalid_argument);

    // A refused length never reached the storage side.
    EXPECT_TRUE(storage->Store().Requests().empty());
}

TEST_F(NamespaceTest, ServingMismatchIsRecordedAsViolation)
{
    auto client = tests::CreateInProcessClient(nodes, storage);
    tests::ClientIo ops(*client);
    const std::string key = "stale";
    const io::Bytes value(kValueSize, 3);
    ASSERT_TRUE(ops.Put("images", key, value).ok());
    ASSERT_FALSE(storage->Store().Requests().empty());
    const auto stored = storage->Store().Requests().back();
    const auto owner = stored.node;

    // Withdraw the actual owner on the device, but leave the client view stale.
    storage->RemoveMembers(io::NamespaceId("images"), {owner});
    ASSERT_TRUE(ops.Put("images", key, value).ok());
    const auto violations = storage->Violations();
    ASSERT_EQ(violations.size(), 1u);
    EXPECT_EQ(violations.front().node, owner);
    EXPECT_EQ(violations.front().key, stored.key);
}

TEST_F(NamespaceTest, DroppedCompletionsFailAndRecover)
{
    auto client = tests::CreateInProcessClient(nodes, storage);
    tests::ClientIo ops(*client);

    storage->SetDropCompletions(true);
    const auto dropped = ops.Put("images", "dropped", io::Bytes(kValueSize, 1));
    EXPECT_FALSE(dropped.ok());
    EXPECT_NE(dropped.status.code, kv::StatusCode::TASK_NOT_FOUND);

    // A fresh client completes IO again once the storage side answers.
    storage->SetDropCompletions(false);
    auto fresh = tests::CreateInProcessClient(nodes, storage);
    tests::ClientIo recovered(*fresh);
    EXPECT_TRUE(recovered.Put("images", "new-key", io::Bytes(kValueSize, 2)).ok());
    EXPECT_TRUE(storage->Violations().empty());
}

}  // namespace
