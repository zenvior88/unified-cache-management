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

// Namespace level data-plane cases over node processes. The namespace is still
// the subject: the client routes each key to one serving node, and the data
// plane process of that node applies it.

#include <cstdint>
#include <gtest/gtest.h>
#include <memory>
#include <set>
#include <string>
#include <vector>
#include "KVCluster.h"
#include "KVDataPlane.h"
#include "detail/IoData.h"
#include "tests/client_io.h"

using namespace sim;

namespace {

constexpr std::size_t kValueSize = 512;

class NamespaceProcessTest : public testing::Test {
protected:
    // The cluster only hands out node identities; the data plane of a node
    // needs neither an Agent nor a MON.
    NamespaceProcessTest()
    {
        config.first_node_ip = "127.20.6.11";
        cluster = std::make_unique<KVCluster>(config);
    }

    // A node whose data plane serves the given namespaces.
    KVNode& AddNode(const std::vector<std::string>& namespaces)
    {
        auto& node = cluster->AddNode();
        node.DataPlane().Start();
        node.Serve(namespaces);
        return node;
    }

    KVClusterConfig config{SIMULATOR_FAKE_AGENT_LIB};
    std::unique_ptr<KVCluster> cluster;
};

TEST_F(NamespaceProcessTest, RoundTripThroughAServingNodeProcess)
{
    auto& node = AddNode({"images"});
    auto client = tests::OpenOfflineSocketClient({node.DataEndpoint()});
    tests::ClientIo buffers(*client);
    const io::Bytes value(kValueSize, 42);
    kv::IoOptions options;
    options.kvns = "images";
    kv::TaskId task{};
    ASSERT_TRUE(client->StoreAsync({buffers.WriteEntry("photo", value)}, task, options).ok());
    kv::TaskResult result;
    ASSERT_TRUE(client->Wait(task, 5000, result).ok());

    const auto requests = node.Requests();
    ASSERT_FALSE(requests.empty());
    EXPECT_EQ(requests.back().node, static_cast<std::uint32_t>(node.Id()));
    EXPECT_EQ(requests.back().namespaceId, io::NamespaceId("images"));
    io::Bytes loaded;
    ASSERT_TRUE(buffers.Get("images", "photo", kValueSize, loaded).ok());
    EXPECT_EQ(loaded, value);
    EXPECT_EQ(node.EntryCount(), 1u);
}

TEST_F(NamespaceProcessTest, CrashedNodeProcessLosesItsData)
{
    auto& node = AddNode({"images"});
    const io::Bytes value(kValueSize, 2);
    {
        auto client = tests::OpenOfflineSocketClient({node.DataEndpoint()});
        tests::ClientIo ops(*client);
        ASSERT_TRUE(ops.Put("images", "photo", value).ok());
        EXPECT_EQ(node.EntryCount(), 1u);
    }
    node.DataPlane().Restart();
    EXPECT_EQ(node.EntryCount(), 0u);
    auto fresh = tests::OpenOfflineSocketClient({node.DataEndpoint()});
    tests::ClientIo recovered(*fresh);
    io::Bytes loaded;
    const auto read = recovered.Get("images", "photo", kValueSize, loaded);
    ASSERT_EQ(read.entries.size(), 1u);
    EXPECT_FALSE(read.entries.front().ok());
    EXPECT_NE(loaded, value);
}

TEST_F(NamespaceProcessTest, NamespaceIsolationHoldsAtTheProcessBoundary)
{
    auto& node = AddNode({"images"});
    auto client = tests::OpenOfflineSocketClient({node.DataEndpoint()});
    tests::ClientIo ops(*client);
    const io::Bytes image(kValueSize, 5);
    const io::Bytes video(kValueSize, 6);
    ASSERT_TRUE(ops.Put("images", "same-key", image).ok());
    // Only images is served. Permissive mode records the violation but stores both.
    ASSERT_TRUE(ops.Put("videos", "same-key", video).ok());
    const auto violations = node.Violations();
    ASSERT_EQ(violations.size(), 1u);
    EXPECT_EQ(violations.front().namespaceId, io::NamespaceId("videos"));
    EXPECT_EQ(node.EntryCount(), 2u);
    io::Bytes loaded;
    ASSERT_TRUE(ops.Get("images", "same-key", kValueSize, loaded).ok());
    EXPECT_EQ(loaded, image);
    ASSERT_TRUE(ops.Get("videos", "same-key", kValueSize, loaded).ok());
    EXPECT_EQ(loaded, video);
}

TEST_F(NamespaceProcessTest, OneBatchRoutesKeysToSeveralNodes)
{
    auto& first = AddNode({"images"});
    auto& second = AddNode({"images"});
    auto client = tests::OpenOfflineSocketClient({first.DataEndpoint(), second.DataEndpoint()});
    tests::ClientIo ops(*client);
    const tests::StringKeys keys{"a", "b", "c", "d", "e", "f", "g", "h"};
    tests::ValueList values;
    for (const auto& key : keys) { values.emplace_back(kValueSize, key.front()); }
    ASSERT_TRUE(ops.PutBatch("images", keys, values).ok());
    EXPECT_GT(first.EntryCount(), 0u);
    EXPECT_GT(second.EntryCount(), 0u);
    EXPECT_EQ(first.EntryCount() + second.EntryCount(), keys.size());
    tests::ValueList loaded;
    ASSERT_TRUE(ops.GetBatch("images", keys, kValueSize, loaded).ok());
    EXPECT_EQ(loaded, values);
}

TEST_F(NamespaceProcessTest, OneBatchSeparatesEngineGroupsOnTheSameNode)
{
    auto& node = AddNode({"images_group0", "images_group1"});
    auto client =
        tests::OpenOfflineSocketClient({node.DataEndpoint()}, kv::InferenceEngine::VLLM_ASCEND);
    tests::ClientIo ops(*client);
    // The production resolver strips the group tag from the key identity and
    // appends it to the request namespace. Submit once, without test-side splitting.
    const tests::StringKeys keys{"photo@group:0", "photo@group:1"};
    const tests::ValueList values{io::Bytes(kValueSize, 1), io::Bytes(kValueSize, 2)};
    ASSERT_TRUE(ops.PutBatch("images", keys, values).ok());
    const auto requests = node.Requests();
    ASSERT_EQ(requests.size(), 2u);
    EXPECT_EQ(requests[0].key, requests[1].key);
    const std::set<std::uint32_t> actual{requests[0].namespaceId, requests[1].namespaceId};
    EXPECT_EQ(actual, (std::set<std::uint32_t>{io::NamespaceId("images_group0"),
                                               io::NamespaceId("images_group1")}));
    EXPECT_EQ(node.EntryCount(), 2u);
    tests::ValueList loaded;
    ASSERT_TRUE(ops.GetBatch("images", keys, kValueSize, loaded).ok());
    EXPECT_EQ(loaded, values);
    EXPECT_TRUE(node.Violations().empty());
}

}  // namespace
