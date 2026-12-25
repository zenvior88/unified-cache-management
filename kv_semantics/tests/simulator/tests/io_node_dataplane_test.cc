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

// The data plane of a node as an execution body of that node: it shares the
// node id and the node IP, answers on the data port next to the control port,
// keeps its own store, and fails without taking the Agent with it.

#include <chrono>
#include <csignal>
#include <cstdint>
#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <vector>
#include "KVCluster.h"
#include "KVDataPlane.h"
#include "detail/AgentCommand.h"
#include "detail/IoData.h"
#include "detail/MemoryIoBackend.h"
#include "detail/Process.h"
#include "io_frame_client.h"

namespace {
using namespace ucm::kv::simulator;
namespace cmd = detail::cmd;
namespace iocmd = detail::iocmd;
namespace io = ucm::kv::simulator::io;
namespace client = ucm::kv::simulator::tests;
using detail::Json;

constexpr std::size_t kValueSize = 512;
constexpr double kControlTimeout = 5;

const auto kImages = io::NamespaceId("images");
const auto kVideos = io::NamespaceId("videos");

class NodeDataPlaneTest : public testing::Test {
protected:
    // The cluster only hands out node identities here; no Agent and no MON are
    // needed to run the data plane of a node.
    NodeDataPlaneTest()
    {
        config.first_node_ip = "127.20.8.11";
        cluster = std::make_unique<KVCluster>(config);
    }

    // The Agent of a node, with the ABI fixture instead of the real library.
    std::unique_ptr<detail::Process> StartAgent(const KVNode& node)
    {
        const std::vector<std::string> args{(detail::resources() / "kv-osd-agent-worker").string(),
                                            std::string(SIMULATOR_FAKE_AGENT_LIB)};
        auto worker = std::make_unique<detail::Process>(
            directory.path, "agent-" + std::to_string(node.Id()), args, 1, true);
        worker->call(
            {
                {"host",      "127.0.0.1"                                  },
                {"key",       "dummy"                                      },
                {"id",        node.Id()                                    },
                {"uuid",      "fixture-uuid"                               },
                {"address",   node.Ip() + ":" + std::to_string(config.port)},
                {"heartbeat", 2                                            }
        },
            kControlTimeout);
        return worker;
    }

    // Stores one key on the data plane of a node and returns the answer frame.
    static std::optional<io::IoFrame> Store(client::DataChannel& channel, std::uint32_t nodeId,
                                            std::uint16_t cid, std::uint32_t namespaceId,
                                            const io::Key& key)
    {
        return channel.Exchange(client::SingleFrame(nodeId, io::Opcode::kStore, cid, namespaceId,
                                                    key, io::MakeValue(key, kValueSize)));
    }

    static std::optional<io::IoFrame> Retrieve(client::DataChannel& channel, std::uint32_t nodeId,
                                               std::uint16_t cid, std::uint32_t namespaceId,
                                               const io::Key& key)
    {
        return channel.Exchange(client::SingleFrame(nodeId, io::Opcode::kRetrieve, cid, namespaceId,
                                                    key, std::vector<std::uint8_t>(kValueSize, 0)));
    }

    KVClusterConfig config{SIMULATOR_FAKE_AGENT_LIB};
    std::unique_ptr<KVCluster> cluster;
    detail::Directory directory;
};

TEST_F(NodeDataPlaneTest, TheDataPlaneBelongsToItsNode)
{
    auto& node = cluster->AddNode();
    auto& plane = node.DataPlane();

    EXPECT_EQ(plane.Id(), node.Id());
    EXPECT_EQ(plane.Ip(), node.Ip());
    EXPECT_EQ(plane.DataPort(), config.port + KVDataPlane::kDataPortOffset);
    EXPECT_EQ(plane.Address(), node.Ip() + ":" + std::to_string(config.port + 10));
    EXPECT_FALSE(plane.IsRunning());

    plane.Start();
    EXPECT_TRUE(plane.IsRunning());
    EXPECT_GT(plane.Pid(), 0);
    const auto status = plane.Status();
    EXPECT_EQ(status.at("node"), node.Id());
    EXPECT_EQ(status.at("ip"), node.Ip());
    EXPECT_EQ(status.at("port"), plane.DataPort());

    // The data plane stops and comes back on its own; the node never moves.
    plane.Stop();
    EXPECT_FALSE(plane.IsRunning());
    plane.Start();
    EXPECT_EQ(plane.DataPort(), config.port + KVDataPlane::kDataPortOffset);
}

TEST_F(NodeDataPlaneTest, RoundTripThroughTheNodeDataPlane)
{
    auto& node = cluster->AddNode();
    auto& plane = node.DataPlane();
    plane.Start();
    client::DataChannel channel({plane.Ip(), plane.DataPort()});

    const auto key = io::MakeKey(1);
    const auto stored = Store(channel, plane.Id(), 1, kImages, key);
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(stored->nodeId, static_cast<std::uint32_t>(node.Id()));
    EXPECT_EQ(client::Completion(*stored, io::Opcode::kStore).status, io::kStatusOk);

    const auto loaded = Retrieve(channel, plane.Id(), 2, kImages, key);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(client::Completion(*loaded, io::Opcode::kRetrieve).status, io::kStatusOk);
    EXPECT_EQ(client::Returned(*loaded, client::kBufferAddress, kValueSize),
              io::MakeValue(key, kValueSize));
    EXPECT_EQ(plane.Status().at("entries"), 1u);
}

TEST_F(NodeDataPlaneTest, CrashedNodeLosesItsData)
{
    auto& node = cluster->AddNode();
    auto& plane = node.DataPlane();
    plane.Start();
    const auto key = io::MakeKey(2);
    {
        client::DataChannel channel({plane.Ip(), plane.DataPort()});
        ASSERT_TRUE(Store(channel, plane.Id(), 1, kImages, key).has_value());
        EXPECT_EQ(plane.Status().at("entries"), 1u);
    }

    plane.Crash();
    EXPECT_FALSE(plane.IsRunning());
    EXPECT_EQ(plane.Pid(), -1);

    // The node process that came back is a new device: the store died with the
    // process that owned it.
    plane.Start();
    EXPECT_EQ(plane.Status().at("entries"), 0u);
    client::DataChannel channel({plane.Ip(), plane.DataPort()});
    const auto loaded = Retrieve(channel, plane.Id(), 2, kImages, key);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(client::Completion(*loaded, io::Opcode::kRetrieve).status, io::kStatusKeyNotExist);
}

TEST_F(NodeDataPlaneTest, NodesDoNotShareTheirStore)
{
    auto& first = cluster->AddNode();
    auto& second = cluster->AddNode();
    first.DataPlane().Start();
    second.DataPlane().Start();
    client::DataChannel firstChannel({first.Ip(), first.DataPlane().DataPort()});
    client::DataChannel secondChannel({second.Ip(), second.DataPlane().DataPort()});

    const auto key = io::MakeKey(3);
    ASSERT_TRUE(Store(firstChannel, first.Id(), 1, kImages, key).has_value());

    const auto loaded = Retrieve(secondChannel, second.Id(), 2, kImages, key);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(client::Completion(*loaded, io::Opcode::kRetrieve).status, io::kStatusKeyNotExist);
    EXPECT_EQ(second.DataPlane().Status().at("entries"), 0u);
    EXPECT_EQ(first.DataPlane().Status().at("entries"), 1u);
}

TEST_F(NodeDataPlaneTest, UnreachableNodeAnswersNothing)
{
    auto& node = cluster->AddNode();
    auto& plane = node.DataPlane();
    plane.Start();
    plane.Stop();

    // Nothing listens on the data port of a node whose data plane is down.
    EXPECT_THROW(client::DataChannel channel({plane.Ip(), plane.DataPort()}), std::runtime_error);
}

TEST_F(NodeDataPlaneTest, SlowNodeAnswersLate)
{
    auto& node = cluster->AddNode();
    auto& plane = node.DataPlane();
    plane.Start();
    plane.Command(iocmd::SetDelay, {
                                       {"ms", 200}
    });
    client::DataChannel channel({plane.Ip(), plane.DataPort()});

    const auto start = std::chrono::steady_clock::now();
    const auto stored = Store(channel, plane.Id(), 1, kImages, io::MakeKey(4));
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(client::Completion(*stored, io::Opcode::kStore).status, io::kStatusOk);
    EXPECT_GE(elapsed, 200);
}

TEST_F(NodeDataPlaneTest, NamespaceIsolationHoldsAtTheProcessBoundary)
{
    auto& node = cluster->AddNode();
    auto& plane = node.DataPlane();
    plane.Start();
    plane.Serve({"images"});
    client::DataChannel channel({plane.Ip(), plane.DataPort()});

    const auto key = io::MakeKey(5);
    const auto imageValue = io::MakeValue(key, kValueSize);
    ASSERT_TRUE(Store(channel, plane.Id(), 1, kImages, key).has_value());
    EXPECT_TRUE(plane.Violations().empty());

    // The node process serves images only, so a videos request is recorded
    // where the device runs, not in the client that sent it.
    const auto foreign = Store(channel, plane.Id(), 2, kVideos, io::MakeKey(6));
    ASSERT_TRUE(foreign.has_value());
    const auto violations = plane.Violations();
    ASSERT_EQ(violations.size(), 1u);
    EXPECT_EQ(violations[0].at("node"), node.Id());
    EXPECT_EQ(violations[0].at("namespaceId"), kVideos);

    // The two namespaces stay apart inside the process.
    const auto loaded = Retrieve(channel, plane.Id(), 3, kImages, key);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(client::Returned(*loaded, client::kBufferAddress, kValueSize), imageValue);

    plane.Command(iocmd::SetMembershipPolicy, {
                                                  {"policy", "strict"}
    });
    const auto refused = Store(channel, plane.Id(), 4, kVideos, io::MakeKey(7));
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(client::Completion(*refused, io::Opcode::kStore).status, io::kStatusInvalidField);
}

TEST_F(NodeDataPlaneTest, AgentAndDataPlaneFailIndependently)
{
    auto& node = cluster->AddNode();
    auto& plane = node.DataPlane();
    plane.Start();
    auto agent = StartAgent(node);
    const auto key = io::MakeKey(8);

    // The KV engine dies; the Agent keeps answering on its control channel.
    plane.Crash();
    Json request;
    request[cmd::Op] = cmd::StopHeartbeat;
    EXPECT_TRUE(agent->call(request, kControlTimeout).get<bool>());
    EXPECT_TRUE(agent->running());

    // The data plane comes back and serves IO again.
    plane.Start();
    {
        client::DataChannel channel({plane.Ip(), plane.DataPort()});
        ASSERT_TRUE(Store(channel, plane.Id(), 1, kImages, key).has_value());
    }

    // The Agent dies; IO stays reachable on the data plane of the same node.
    agent->Signal(SIGKILL);
    detail::WaitFor(0.01, kControlTimeout, "agent exit", [&] { return !agent->running(); });
    client::DataChannel channel({plane.Ip(), plane.DataPort()});
    const auto loaded = Retrieve(channel, plane.Id(), 2, kImages, key);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(client::Completion(*loaded, io::Opcode::kRetrieve).status, io::kStatusOk);
    EXPECT_EQ(client::Returned(*loaded, client::kBufferAddress, kValueSize),
              io::MakeValue(key, kValueSize));
}

TEST_F(NodeDataPlaneTest, DataPlaneKeepsTheLastServingSetWhenTheAgentDies)
{
    auto& node = cluster->AddNode();
    auto& plane = node.DataPlane();
    plane.Start();
    plane.Serve({"images"});
    auto agent = StartAgent(node);

    // The Agent dies and the view stops moving. Nothing changes the serving
    // relation of the node on its own.
    agent->Signal(SIGKILL);
    detail::WaitFor(0.01, kControlTimeout, "agent exit", [&] { return !agent->running(); });
    client::DataChannel channel({plane.Ip(), plane.DataPort()});

    // A client that still routes with the cached view keeps being served.
    const auto key = io::MakeKey(9);
    ASSERT_TRUE(Store(channel, plane.Id(), 1, kImages, key).has_value());
    const auto loaded = Retrieve(channel, plane.Id(), 2, kImages, key);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(client::Completion(*loaded, io::Opcode::kRetrieve).status, io::kStatusOk);

    // And the namespaces the node never served are still not served.
    const auto foreign = Store(channel, plane.Id(), 3, kVideos, io::MakeKey(10));
    ASSERT_TRUE(foreign.has_value());
    const auto violations = plane.Violations();
    ASSERT_EQ(violations.size(), 1u);
    EXPECT_EQ(violations[0].at("namespaceId"), kVideos);
    const auto status = plane.Status();
    EXPECT_EQ(status.at("namespaces"), Json::array({kImages}));
}

TEST_F(NodeDataPlaneTest, NodeIdentityTakesItsDataPlaneWithIt)
{
    auto& node = cluster->AddNode();
    const auto endpoint = io::Endpoint{node.Ip(), node.DataPlane().DataPort()};
    node.DataPlane().Start();
    {
        client::DataChannel channel(endpoint);
        ASSERT_TRUE(Store(channel, node.Id(), 1, kImages, io::MakeKey(11)).has_value());
    }

    // A removed node leaves nothing behind on its data port.
    cluster->RemoveNode(node.Id());
    EXPECT_THROW(client::DataChannel channel(endpoint), std::runtime_error);
}

TEST_F(NodeDataPlaneTest, ClusterStopTakesEveryDataPlaneWithIt)
{
    auto& first = cluster->AddNode();
    auto& second = cluster->AddNode();
    first.DataPlane().Start();
    second.DataPlane().Start();
    const io::Endpoint firstEndpoint{first.Ip(), first.DataPlane().DataPort()};
    const io::Endpoint secondEndpoint{second.Ip(), second.DataPlane().DataPort()};

    cluster->Stop();
    EXPECT_THROW(client::DataChannel channel(firstEndpoint), std::runtime_error);
    EXPECT_THROW(client::DataChannel channel(secondEndpoint), std::runtime_error);
}

}  // namespace
