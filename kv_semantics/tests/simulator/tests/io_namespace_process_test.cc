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
#include <initializer_list>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>
#include "KVCluster.h"
#include "KVDataPlane.h"
#include "KVNamespace.h"
#include "detail/IoData.h"

namespace {
namespace io = ucm::kv::simulator::io;
namespace iocmd = ucm::kv::simulator::detail::iocmd;
using ucm::kv::simulator::KVCluster;
using ucm::kv::simulator::KVClusterConfig;
using ucm::kv::simulator::KVDataEndpoint;
using ucm::kv::simulator::KVNamespace;
using ucm::kv::simulator::KVNode;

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
        node.DataPlane().Serve(namespaces);
        return node;
    }

    // The namespace over the data-plane process of every serving node.
    std::unique_ptr<KVNamespace> Namespace(const std::string& name,
                                           std::initializer_list<int> nodeIds)
    {
        std::vector<KVDataEndpoint> serving;
        for (const auto id : nodeIds) {
            auto& node = cluster->GetNode(id);
            serving.push_back({id, node.Ip(), node.DataPlane().DataPort()});
        }
        return std::make_unique<KVNamespace>(name, std::move(serving));
    }

    KVClusterConfig config{SIMULATOR_FAKE_AGENT_LIB};
    std::unique_ptr<KVCluster> cluster;
};

TEST_F(NamespaceProcessTest, RoundTripThroughAServingNodeProcess)
{
    auto& node = AddNode({"images"});
    auto ns = Namespace("images", {node.Id()});

    const auto key = io::MakeKey(1);
    const auto value = io::MakeValue(key, kValueSize);
    EXPECT_TRUE(ns->Put(key, value).ok());

    // The request reached the process of the node the client routed to.
    const auto requests = node.DataPlane().Requests();
    ASSERT_FALSE(requests.empty());
    EXPECT_EQ(requests.back().at("node"), node.Id());
    EXPECT_EQ(requests.back().at("namespaceId"), ns->Id());

    std::vector<std::uint8_t> loaded;
    EXPECT_TRUE(ns->Get(key, kValueSize, loaded).ok());
    EXPECT_EQ(loaded, value);
    EXPECT_EQ(node.DataPlane().Status().at("entries"), 1u);
}

TEST_F(NamespaceProcessTest, CrashedNodeProcessLosesItsData)
{
    auto& node = AddNode({"images"});
    auto ns = Namespace("images", {node.Id()});
    const auto key = io::MakeKey(2);
    ASSERT_TRUE(ns->Put(key, io::MakeValue(key, kValueSize)).ok());
    EXPECT_EQ(node.DataPlane().Status().at("entries"), 1u);

    // The KV engine of the node dies and comes back empty.
    node.DataPlane().Restart();
    EXPECT_EQ(node.DataPlane().Status().at("entries"), 0u);
    ns->Refresh();

    std::vector<std::uint8_t> loaded;
    const auto read = ns->Get(key, kValueSize, loaded);
    ASSERT_EQ(read.entries.size(), 1u);
    EXPECT_FALSE(read.entries.front().ok());
    EXPECT_NE(loaded, io::MakeValue(key, kValueSize));
}

TEST_F(NamespaceProcessTest, NodesDoNotShareTheirStore)
{
    auto& first = AddNode({"images"});
    auto& second = AddNode({"images"});
    const auto key = io::MakeKey(3);

    // The same namespace name over two different nodes: the id the client
    // derives is the same, so only the node boundary keeps the data apart.
    auto onFirst = Namespace("images", {first.Id()});
    ASSERT_TRUE(onFirst->Put(key, io::MakeValue(key, kValueSize)).ok());

    auto onSecond = Namespace("images", {second.Id()});
    std::vector<std::uint8_t> loaded;
    const auto read = onSecond->Get(key, kValueSize, loaded);
    ASSERT_EQ(read.entries.size(), 1u);
    EXPECT_FALSE(read.entries.front().ok());
    EXPECT_EQ(second.DataPlane().Status().at("entries"), 0u);
    EXPECT_EQ(first.DataPlane().Status().at("entries"), 1u);
}

TEST_F(NamespaceProcessTest, NamespaceIsolationHoldsAtTheProcessBoundary)
{
    auto& node = AddNode({"images"});
    auto images = Namespace("images", {node.Id()});
    auto videos = Namespace("videos", {node.Id()});
    EXPECT_NE(images->Id(), videos->Id());

    const auto key = io::MakeKey(4);
    const auto imageValue = io::MakeValue(io::MakeKey(5), kValueSize);
    const auto videoValue = io::MakeValue(io::MakeKey(6), kValueSize);
    EXPECT_TRUE(images->Put(key, imageValue).ok());
    EXPECT_TRUE(videos->Put(key, videoValue).ok());

    // The node process serves images only, so it recorded the videos request
    // where the device runs.
    const auto violations = node.DataPlane().Violations();
    ASSERT_EQ(violations.size(), 1u);
    EXPECT_EQ(violations[0].at("node"), node.Id());
    EXPECT_EQ(violations[0].at("namespaceId"), videos->Id());

    // The two namespaces stay apart inside the process.
    std::vector<std::uint8_t> loaded;
    EXPECT_TRUE(images->Get(key, kValueSize, loaded).ok());
    EXPECT_EQ(loaded, imageValue);
    EXPECT_TRUE(videos->Get(key, kValueSize, loaded).ok());
    EXPECT_EQ(loaded, videoValue);

    // A node process records its own violations, so the namespace has none to
    // report on this path.
    EXPECT_THROW(images->Violations(), std::logic_error);
}

TEST_F(NamespaceProcessTest, SlowNodeProcessStillCompletes)
{
    auto& node = AddNode({"images"});
    node.DataPlane().Command(iocmd::SetDelay, {
                                                  {"ms", 100}
    });
    auto ns = Namespace("images", {node.Id()});

    const auto key = io::MakeKey(7);
    EXPECT_TRUE(ns->Put(key, io::MakeValue(key, kValueSize)).ok());
    std::vector<std::uint8_t> loaded;
    EXPECT_TRUE(ns->Get(key, kValueSize, loaded).ok());
    EXPECT_EQ(loaded, io::MakeValue(key, kValueSize));
}

}  // namespace
