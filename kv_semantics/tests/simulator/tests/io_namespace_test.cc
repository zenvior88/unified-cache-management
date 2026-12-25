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

// Namespace level data-plane cases. The namespace is the subject: the client
// routes each key to one serving node, and that node process applies it.

#include <cstdint>
#include <gtest/gtest.h>
#include <initializer_list>
#include <memory>
#include <set>
#include <string>
#include <vector>
#include "KVNamespace.h"
#include "detail/IoData.h"
#include "detail/MemoryIoBackend.h"

namespace {
namespace prod = ::kv;
namespace io = ucm::kv::simulator::io;
using ucm::kv::simulator::KVDataEndpoint;
using ucm::kv::simulator::KVNamespace;
using ucm::kv::simulator::io::NamespaceId;

constexpr std::size_t kValueSize = 512;

class NamespaceTest : public testing::Test {
protected:
    std::shared_ptr<io::MemoryIoBackend> storage =
        std::make_shared<io::MemoryIoBackend>(io::MemoryIoBackend::NodeTable{});

    std::unique_ptr<KVNamespace> MakeNamespace(const std::string& name,
                                               std::initializer_list<int> nodeIds)
    {
        std::vector<KVDataEndpoint> serving;
        for (const auto nodeId : nodeIds) {
            serving.push_back({nodeId, "127.20.1." + std::to_string(10 + nodeId), 6810});
        }
        return std::make_unique<KVNamespace>(name, std::move(serving), storage);
    }

    std::uint64_t StoredKeys(std::initializer_list<std::uint32_t> nodes) const
    {
        std::uint64_t total = 0;
        for (const auto node : nodes) { total += storage->Store().CountForNode(node); }
        return total;
    }
};

TEST_F(NamespaceTest, RoundTripThroughAServingNode)
{
    auto ns = MakeNamespace("images", {1, 2});

    const auto key = io::MakeKey(1);
    const auto value = io::MakeValue(key, kValueSize);
    EXPECT_TRUE(ns->Put(key, value).ok());

    const auto& request = storage->Store().Requests().back();
    EXPECT_TRUE(request.node == 1 || request.node == 2);
    EXPECT_EQ(request.namespaceId, ns->Id());
    EXPECT_EQ(request.key, key);
    EXPECT_TRUE(ns->Violations().empty());

    std::vector<std::uint8_t> loaded;
    EXPECT_TRUE(ns->Get(key, kValueSize, loaded).ok());
    EXPECT_EQ(loaded, value);
}

TEST_F(NamespaceTest, KeysSpreadAcrossServingNodes)
{
    auto ns = MakeNamespace("images", {1, 2, 3, 4});

    for (std::uint32_t index = 0; index < 512; ++index) {
        const auto key = io::MakeKey(100 + index);
        EXPECT_TRUE(ns->Put(key, io::MakeValue(key, kValueSize)).ok());
    }

    std::set<std::uint32_t> used;
    for (const auto& request : storage->Store().Requests()) { used.insert(request.node); }
    EXPECT_GT(used.size(), 1u);
    EXPECT_EQ(StoredKeys({1, 2, 3, 4}), 512u);
    EXPECT_TRUE(ns->Violations().empty());
}

TEST_F(NamespaceTest, ServingNodesFromSeveralGroupsAreUnioned)
{
    auto ns = MakeNamespace("images", {1, 2});
    ns->AddServing({3, "127.20.2.13", 6810});
    ns->AddServing({4, "127.20.2.14", 6810});
    ns->Refresh();
    EXPECT_EQ(ns->Serving().size(), 4u);

    for (std::uint32_t index = 0; index < 512; ++index) {
        const auto key = io::MakeKey(200 + index);
        EXPECT_TRUE(ns->Put(key, io::MakeValue(key, kValueSize)).ok());
    }
    for (const auto& request : storage->Store().Requests()) {
        EXPECT_TRUE(request.node >= 1 && request.node <= 4);
    }
    EXPECT_EQ(StoredKeys({1, 2, 3, 4}), 512u);
    EXPECT_TRUE(ns->Violations().empty());
}

TEST_F(NamespaceTest, NamespacesStayIsolated)
{
    auto images = MakeNamespace("images", {1, 2});
    auto videos = MakeNamespace("videos", {1, 2});
    EXPECT_NE(images->Id(), videos->Id());

    // The same key exists in both namespaces with different content on every
    // serving node, so a read that ignores the namespace returns the wrong value.
    const auto key = io::MakeKey(7);
    const auto imageValue = io::MakeValue(io::MakeKey(8), kValueSize);
    const auto videoValue = io::MakeValue(io::MakeKey(9), kValueSize);
    for (const auto node : {1u, 2u}) {
        storage->MutableStore().Put(node, images->Id(), key, imageValue);
        storage->MutableStore().Put(node, videos->Id(), key, videoValue);
    }

    std::vector<std::uint8_t> loaded;
    EXPECT_TRUE(images->Get(key, kValueSize, loaded).ok());
    EXPECT_EQ(loaded, imageValue);
    EXPECT_TRUE(videos->Get(key, kValueSize, loaded).ok());
    EXPECT_EQ(loaded, videoValue);
    EXPECT_TRUE(images->Violations().empty());
}

TEST_F(NamespaceTest, MissingKeysAreReported)
{
    auto ns = MakeNamespace("images", {1, 2});
    const auto key = io::MakeKey(9);

    std::vector<std::uint8_t> loaded;
    const auto read = ns->Get(key, kValueSize, loaded);
    ASSERT_EQ(read.entries.size(), 1u);
    EXPECT_FALSE(read.entries.front().ok());
    EXPECT_EQ(storage->Store().Requests().back().matched, 0u);

    const auto queried = ns->Exists(io::MakeKey(10));
    ASSERT_TRUE(queried.query.has_value());
    ASSERT_EQ(queried.query->exists.size(), 1u);
    EXPECT_EQ(queried.query->exists[0], 0);

    // Deleting a key that is not present still completes; the outcome travels in
    // the entry result rather than as a transport failure.
    const auto erased = ns->Erase(io::MakeKey(11));
    EXPECT_NE(erased.status.code, prod::StatusCode::TASK_NOT_FOUND);
    EXPECT_EQ(StoredKeys({1, 2}), 0u);
    EXPECT_TRUE(ns->Violations().empty());
}

TEST_F(NamespaceTest, MixedBatchReportsPerEntryStatus)
{
    auto ns = MakeNamespace("images", {1, 2, 3, 4});
    const auto present = io::MakeKey(300);
    const auto alsoPresent = io::MakeKey(301);
    EXPECT_TRUE(ns->Put({present, alsoPresent}, {io::MakeValue(present, kValueSize),
                                                 io::MakeValue(alsoPresent, kValueSize)})
                    .ok());

    std::vector<std::vector<std::uint8_t>> loaded;
    const auto read =
        ns->Get({present, alsoPresent, io::MakeKey(302), io::MakeKey(303)}, kValueSize, loaded);
    ASSERT_EQ(read.entries.size(), 4u);
    EXPECT_TRUE(read.entries[0].ok());
    EXPECT_TRUE(read.entries[1].ok());
    EXPECT_FALSE(read.entries[2].ok());
    EXPECT_FALSE(read.entries[3].ok());
    EXPECT_TRUE(ns->Violations().empty());
}

TEST_F(NamespaceTest, StringKeysUseTheHashedNamespaceId)
{
    auto ns = MakeNamespace("images", {1, 2});
    ns->ExistsText("prompt-42");
    EXPECT_EQ(storage->Store().Requests().back().namespaceId, ns->Id());
    EXPECT_EQ(ns->Id(), NamespaceId("images"));
}

TEST_F(NamespaceTest, LengthsOutsideASlotAreRefused)
{
    auto ns = MakeNamespace("images", {1, 2});
    const auto key = io::MakeKey(20);

    EXPECT_THROW(ns->Put(key, std::vector<std::uint8_t>{}), std::invalid_argument);
    EXPECT_THROW(ns->Put(key, std::vector<std::uint8_t>(511)), std::invalid_argument);
    EXPECT_THROW(ns->Put(key, std::vector<std::uint8_t>(KVNamespace::kSlotSize + 512)),
                 std::invalid_argument);

    std::vector<std::uint8_t> loaded;
    EXPECT_THROW(ns->Get(key, 0, loaded), std::invalid_argument);
    EXPECT_THROW(ns->Get(key, 513, loaded), std::invalid_argument);
    EXPECT_THROW(ns->Get(key, KVNamespace::kSlotSize + 512, loaded), std::invalid_argument);

    // A refused length never reached the storage side.
    EXPECT_TRUE(storage->Store().Requests().empty());
}

}  // namespace
