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
#include <future>
#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <vector>
#include "IoData.h"
#include "KVCluster.h"
#include "KVDataPlane.h"
#include "detail/AgentCommand.h"
#include "detail/Process.h"
#include "io_frames.h"

namespace {
using namespace sim;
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
                {"host", "127.0.0.1"},
                {"key", "dummy"},
                {"id", node.Id()},
                {"uuid", "fixture-uuid"},
                {"address", io::EndpointKey(node.Ip(), config.port)},
                {"heartbeat", 2}
        },
            kControlTimeout);
        return worker;
    }

    static tests::DataChannel Connect(const KVDataPlane& plane)
    {
        return {
            static_cast<std::uint32_t>(plane.Id()), {plane.Ip(), plane.DataPort()}
        };
    }

    KVClusterConfig config{SIMULATOR_FAKE_AGENT_LIB};
    std::unique_ptr<KVCluster> cluster;
    detail::Directory directory;
};

TEST_F(NodeDataPlaneTest, MissingRoceDeviceCannotFallBackToSocket)
{
    config.transport = DataTransport::Roce;
    config.node_ips = {"127.0.0.1"};
    config.roce_device = "missing-device";
    cluster = std::make_unique<KVCluster>(config);
    auto& node = cluster->AddNode();
    EXPECT_THROW(node.Start(), std::runtime_error);
    EXPECT_FALSE(node.IsRunning());
    EXPECT_FALSE(node.DataPlane().IsRunning());
}

TEST_F(NodeDataPlaneTest, TheDataPlaneBelongsToItsNode)
{
    auto& node = cluster->AddNode();
    auto& plane = node.DataPlane();

    EXPECT_EQ(plane.Id(), node.Id());
    EXPECT_EQ(plane.Ip(), node.Ip());
    EXPECT_EQ(plane.DataPort(), config.port + KVDataPlane::kDataPortOffset);
    EXPECT_EQ(plane.Address(), io::EndpointKey(node.Ip(), config.port + 10));
    EXPECT_FALSE(plane.IsRunning());

    plane.Start();
    EXPECT_TRUE(plane.IsRunning());
    EXPECT_GT(plane.Pid(), 0);
    const auto status = plane.Status();
    EXPECT_EQ(status.node, static_cast<std::uint32_t>(node.Id()));
    EXPECT_EQ(status.ip, node.Ip());
    EXPECT_EQ(status.port, plane.DataPort());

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
    auto channel = Connect(plane);

    const auto key = io::MakeKey(1);
    const auto stored = channel.StorePattern(1, kImages, key, kValueSize);
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(stored->nodeId, static_cast<std::uint32_t>(node.Id()));
    EXPECT_EQ(tests::Completion(*stored, io::Opcode::kStore).status, io::kStatusOk);

    const auto loaded = channel.Retrieve(2, kImages, key, kValueSize);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(tests::Completion(*loaded, io::Opcode::kRetrieve).status, io::kStatusOk);
    EXPECT_EQ(tests::Returned(*loaded, tests::kBufferAddress, kValueSize),
              io::MakeValue(key, kValueSize));
    EXPECT_EQ(node.EntryCount(), 1u);

    const auto writes = node.Requests(0, 1);
    ASSERT_EQ(writes.size(), 1u);
    EXPECT_EQ(writes.front().opcode, io::Opcode::kStore);
    EXPECT_EQ(writes.front().key, key);
    const auto reads = node.Requests(writes.front().sequence);
    ASSERT_EQ(reads.size(), 1u);
    EXPECT_EQ(reads.front().opcode, io::Opcode::kRetrieve);
}

TEST_F(NodeDataPlaneTest, CrashedNodeLosesItsData)
{
    auto& node = cluster->AddNode();
    auto& plane = node.DataPlane();
    plane.Start();
    const auto key = io::MakeKey(2);
    {
        auto channel = Connect(plane);
        ASSERT_TRUE(channel.StorePattern(1, kImages, key, kValueSize).has_value());
        EXPECT_EQ(node.EntryCount(), 1u);
    }

    plane.Crash();
    EXPECT_FALSE(plane.IsRunning());
    EXPECT_EQ(plane.Pid(), -1);

    // The node process that came back is a new device: the store died with the
    // process that owned it.
    plane.Start();
    EXPECT_EQ(node.EntryCount(), 0u);
    auto channel = Connect(plane);
    const auto loaded = channel.Retrieve(2, kImages, key, kValueSize);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(tests::Completion(*loaded, io::Opcode::kRetrieve).status, io::kStatusKeyNotExist);
}

TEST_F(NodeDataPlaneTest, NodesDoNotShareTheirStore)
{
    auto& first = cluster->AddNode();
    auto& second = cluster->AddNode();
    first.DataPlane().Start();
    second.DataPlane().Start();
    auto firstChannel = Connect(first.DataPlane());
    auto secondChannel = Connect(second.DataPlane());

    const auto key = io::MakeKey(3);
    ASSERT_TRUE(firstChannel.StorePattern(1, kImages, key, kValueSize).has_value());

    const auto loaded = secondChannel.Retrieve(2, kImages, key, kValueSize);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(tests::Completion(*loaded, io::Opcode::kRetrieve).status, io::kStatusKeyNotExist);
    EXPECT_EQ(second.EntryCount(), 0u);
    EXPECT_EQ(first.EntryCount(), 1u);
}

TEST_F(NodeDataPlaneTest, UnreachableNodeAnswersNothing)
{
    auto& node = cluster->AddNode();
    auto& plane = node.DataPlane();
    plane.Start();
    plane.Stop();

    // Nothing listens on the data port of a node whose data plane is down.
    EXPECT_THROW(auto channel = Connect(plane), std::runtime_error);
}

TEST_F(NodeDataPlaneTest, SlowNodeAnswersLate)
{
    auto& node = cluster->AddNode();
    auto& plane = node.DataPlane();
    plane.Start();
    node.SetDelay(200);
    auto channel = Connect(plane);

    const auto start = std::chrono::steady_clock::now();
    const auto stored = channel.StorePattern(1, kImages, io::MakeKey(4), kValueSize);
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(tests::Completion(*stored, io::Opcode::kStore).status, io::kStatusOk);
    EXPECT_GE(elapsed, 200);
}

TEST_F(NodeDataPlaneTest, NamespaceIsolationHoldsAtTheProcessBoundary)
{
    auto& node = cluster->AddNode();
    auto& plane = node.DataPlane();
    plane.Start();
    node.Serve({"images"});
    auto channel = Connect(plane);

    const auto key = io::MakeKey(5);
    const auto imageValue = io::MakeValue(key, kValueSize);
    ASSERT_TRUE(channel.StorePattern(1, kImages, key, kValueSize).has_value());
    EXPECT_TRUE(node.Violations().empty());

    // The node process serves images only, so a videos request is recorded
    // where the device runs, not in the client that sent it.
    const auto foreign = channel.StorePattern(2, kVideos, io::MakeKey(6), kValueSize);
    ASSERT_TRUE(foreign.has_value());
    const auto violations = node.Violations();
    ASSERT_EQ(violations.size(), 1u);
    EXPECT_EQ(violations[0].node, static_cast<std::uint32_t>(node.Id()));
    EXPECT_EQ(violations[0].namespaceId, kVideos);

    // The two namespaces stay apart inside the process.
    const auto loaded = channel.Retrieve(3, kImages, key, kValueSize);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(tests::Returned(*loaded, tests::kBufferAddress, kValueSize), imageValue);

    node.SetMembershipPolicy(io::MembershipPolicy::kStrict);
    const auto refused = channel.StorePattern(4, kVideos, io::MakeKey(7), kValueSize);
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(tests::Completion(*refused, io::Opcode::kStore).status, io::kStatusInvalidField);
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
    request[detail::cmd::Op] = detail::cmd::StopHeartbeat;
    EXPECT_TRUE(agent->call(request, kControlTimeout).get<bool>());
    EXPECT_TRUE(agent->running());

    // The data plane comes back and serves IO again.
    plane.Start();
    {
        auto channel = Connect(plane);
        ASSERT_TRUE(channel.StorePattern(1, kImages, key, kValueSize).has_value());
    }

    // The Agent dies; IO stays reachable on the data plane of the same node.
    agent->Signal(SIGKILL);
    detail::WaitFor(0.01, kControlTimeout, "agent exit", [&] { return !agent->running(); });
    auto channel = Connect(plane);
    const auto loaded = channel.Retrieve(2, kImages, key, kValueSize);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(tests::Completion(*loaded, io::Opcode::kRetrieve).status, io::kStatusOk);
    EXPECT_EQ(tests::Returned(*loaded, tests::kBufferAddress, kValueSize),
              io::MakeValue(key, kValueSize));
}

TEST_F(NodeDataPlaneTest, DataPlaneKeepsTheLastServingSetWhenTheAgentDies)
{
    auto& node = cluster->AddNode();
    auto& plane = node.DataPlane();
    plane.Start();
    node.Serve({"images"});
    auto agent = StartAgent(node);

    // The Agent dies and the view stops moving. Nothing changes the serving
    // relation of the node on its own.
    agent->Signal(SIGKILL);
    detail::WaitFor(0.01, kControlTimeout, "agent exit", [&] { return !agent->running(); });
    auto channel = Connect(plane);

    // A client that still routes with the cached view keeps being served.
    const auto key = io::MakeKey(9);
    ASSERT_TRUE(channel.StorePattern(1, kImages, key, kValueSize).has_value());
    const auto loaded = channel.Retrieve(2, kImages, key, kValueSize);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(tests::Completion(*loaded, io::Opcode::kRetrieve).status, io::kStatusOk);

    // And the namespaces the node never served are still not served.
    const auto foreign = channel.StorePattern(3, kVideos, io::MakeKey(10), kValueSize);
    ASSERT_TRUE(foreign.has_value());
    const auto violations = node.Violations();
    ASSERT_EQ(violations.size(), 1u);
    EXPECT_EQ(violations[0].namespaceId, kVideos);
    EXPECT_EQ(plane.Status().namespaces, (std::vector<std::uint32_t>{kImages}));
}

TEST_F(NodeDataPlaneTest, NodeIdentityTakesItsDataPlaneWithIt)
{
    auto& node = cluster->AddNode();
    const auto endpoint = io::Endpoint{node.Ip(), node.DataPlane().DataPort()};
    node.DataPlane().Start();
    {
        tests::DataChannel channel(node.Id(), endpoint);
        ASSERT_TRUE(channel.StorePattern(1, kImages, io::MakeKey(11), kValueSize).has_value());
    }

    // A removed node leaves nothing behind on its data port.
    cluster->RemoveNode(node.Id());
    EXPECT_THROW(tests::Connect(endpoint), std::runtime_error);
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
    EXPECT_THROW(tests::Connect(firstEndpoint), std::runtime_error);
    EXPECT_THROW(tests::Connect(secondEndpoint), std::runtime_error);
}

// Device commands on a running node, without an Agent or MON.
class DeviceIoTest : public NodeDataPlaneTest {
protected:
    KVNode& StartDevice()
    {
        auto& node = cluster->AddNode();
        node.DataPlane().Start();
        node.Serve({"images"});
        return node;
    }

    KVNode& device = StartDevice();
    tests::DataChannel channel = Connect(device.DataPlane());
};

TEST_F(DeviceIoTest, BatchEntriesResolveToTheirOwnBytes)
{
    const auto first = io::MakeKey(10);
    const auto second = io::MakeKey(11);
    const auto missing = io::MakeKey(12);
    const std::uint64_t firstAddress = 0x20000;
    const std::uint64_t secondAddress = 0x30000;
    const std::uint64_t missingAddress = 0x40000;

    const std::vector<tests::BatchItem> toStore{
        {first,  firstAddress,  io::MakeValue(first,  kValueSize)},
        {second, secondAddress, io::MakeValue(second, kValueSize)},
    };
    const auto stored = channel.BatchStore(1, kImages, toStore);
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(tests::Completion(*stored, io::Opcode::kBatchStore, 2).status, io::kStatusOk);

    // The batch asks for a key that was never stored, so the completion points
    // at the per key results and the stored key still comes back.
    const io::Bytes blank(kValueSize, 0);
    const std::vector<tests::BatchItem> toLoad{
        {first,   firstAddress,   blank},
        {missing, missingAddress, blank},
    };
    const auto loaded = channel.BatchRetrieve(2, kImages, toLoad);
    ASSERT_TRUE(loaded.has_value());
    const auto completion = tests::Completion(*loaded, io::Opcode::kBatchRetrieve, 2);
    EXPECT_EQ(completion.status, io::kStatusCheckResultBuffer);
    EXPECT_EQ(completion.resultBuffer, (io::Bytes{io::kBatchEntryOk, io::kBatchEntryKeyNotFound}));
    EXPECT_EQ(tests::Returned(*loaded, firstAddress, kValueSize), io::MakeValue(first, kValueSize));
}

TEST_F(DeviceIoTest, FaultsComeFromTheControlChannel)
{
    const auto key = io::MakeKey(30);
    const auto value = io::MakeValue(key, kValueSize);

    // A busy device answers without touching the store.
    device.SetBusy(true);
    auto answer = channel.Store(1, kImages, key, value);
    ASSERT_TRUE(answer.has_value());
    EXPECT_EQ(tests::Completion(*answer, io::Opcode::kStore).status, io::kStatusResourceBusy);
    EXPECT_EQ(device.EntryCount(), 0u);
    device.SetBusy(false);

    // A broken link of this node is an internal error, not a refusal.
    device.SetLinkFailure(true);
    answer = channel.Store(2, kImages, key, value);
    ASSERT_TRUE(answer.has_value());
    EXPECT_EQ(tests::Completion(*answer, io::Opcode::kStore).status, io::kStatusInternalError);
    device.SetLinkFailure(false);

    // A dropped completion is answered with nothing, and the write still lands.
    device.DropCompletions(true);
    EXPECT_FALSE(channel.Store(4, kImages, key, value, 300).has_value());
    device.DropCompletions(false);
    answer = channel.Retrieve(5, kImages, key, kValueSize);
    ASSERT_TRUE(answer.has_value());
    EXPECT_EQ(tests::Completion(*answer, io::Opcode::kRetrieve).status, io::kStatusOk);
    EXPECT_EQ(tests::Returned(*answer, tests::kBufferAddress, kValueSize), value);
}

TEST_F(DeviceIoTest, ForcedEntryResultRewritesABatchCompletion)
{
    const auto first = io::MakeKey(40);
    const std::vector<tests::BatchItem> items{
        {first, tests::kBufferAddress, io::MakeValue(first, kValueSize)},
    };

    device.ForceEntryResult(io::Opcode::kBatchStore, io::kBatchEntryKeyNotFound);
    auto answer = channel.BatchStore(1, kImages, items);
    ASSERT_TRUE(answer.has_value());
    auto completion = tests::Completion(*answer, io::Opcode::kBatchStore, 1);
    EXPECT_EQ(completion.status, io::kStatusCheckResultBuffer);
    EXPECT_EQ(completion.resultBuffer, io::Bytes{io::kBatchEntryKeyNotFound});

    device.ClearForcedEntryResults();
    answer = channel.BatchStore(2, kImages, items);
    ASSERT_TRUE(answer.has_value());
    completion = tests::Completion(*answer, io::Opcode::kBatchStore, 1);
    EXPECT_EQ(completion.status, io::kStatusOk);
    // A batch completion always carries the per key result area, and a
    // successful one reports every entry as fine.
    EXPECT_EQ(completion.resultBuffer, io::Bytes{io::kBatchEntryOk});
}

TEST_F(DeviceIoTest, KeepAliveProbesTheNodeOverTheDataSocket)
{
    const auto answer = channel.KeepAlive(1);
    ASSERT_TRUE(answer.has_value());
    const auto completion = tests::Completion(*answer, io::Opcode::kKeepAlive);
    EXPECT_EQ(completion.cid, 1u);
    EXPECT_EQ(completion.status, io::kStatusOk);
    EXPECT_TRUE(completion.resultBuffer.empty());

    // The probe names no namespace, so it is never a violation and holds
    // nothing; the journal still shows that it arrived.
    EXPECT_TRUE(device.Violations().empty());
    EXPECT_EQ(device.EntryCount(), 0u);
    const auto requests = device.Requests();
    ASSERT_EQ(requests.size(), 1u);
    EXPECT_EQ(requests[0].opcode, io::Opcode::kKeepAlive);
    EXPECT_EQ(requests[0].node, static_cast<std::uint32_t>(device.Id()));

    // A broken link is what a probe is for: it answers with the fault.
    device.SetLinkFailure(true);
    const auto failed = channel.KeepAlive(2);
    ASSERT_TRUE(failed.has_value());
    EXPECT_EQ(tests::Completion(*failed, io::Opcode::kKeepAlive).status, io::kStatusInternalError);
}

TEST_F(DeviceIoTest, AMalformedKeepAliveIsRefused)
{
    io::SocketFrame frame = tests::KeepAliveFrame(device.Id(), 9);
    // A probe leaves the fixed bits clear, so one that carries them is a grid
    // the device cannot accept.
    frame.sqe[0] |= (io::kFixedBits << 14);

    const auto answer = channel.Exchange(frame);
    ASSERT_TRUE(answer.has_value());
    const auto completion = tests::Completion(*answer, io::Opcode::kKeepAlive);
    EXPECT_EQ(completion.cid, 9);
    EXPECT_EQ(completion.status, io::kStatusInvalidField);
    EXPECT_TRUE(device.Requests().empty());
}

TEST_F(DeviceIoTest, AnUnsupportedOpcodeIsRefused)
{
    io::SocketFrame frame = tests::KeepAliveFrame(device.Id(), 9);
    frame.sqe[0] = (frame.sqe[0] & ~0xFFU) | 0x7FU;

    const auto answer = channel.Exchange(frame);
    ASSERT_TRUE(answer.has_value());
    const auto completion = tests::Completion(*answer, io::Opcode::kKeepAlive);
    EXPECT_EQ(completion.cid, 9);
    EXPECT_EQ(completion.status, io::kStatusInvalidCommandOpcode);
    EXPECT_TRUE(device.Requests().empty());
}

TEST_F(DeviceIoTest, ARequestTheDeviceCannotDecodeIsRefused)
{
    io::SocketFrame frame;
    frame.nodeId = device.Id();
    frame.cid = 9;
    // Shorter than an SQE, so the device cannot decode it.
    frame.sqe = {1, 2, 3};

    const auto answer = channel.Exchange(frame);
    ASSERT_TRUE(answer.has_value());
    const auto completion = tests::Completion(*answer, io::Opcode::kStore);
    EXPECT_EQ(completion.cid, 9);
    EXPECT_EQ(completion.status, io::kStatusInvalidField);
    // The device refused it before it reached the store or the journal.
    EXPECT_TRUE(device.Requests().empty());
    EXPECT_EQ(device.EntryCount(), 0u);
}

TEST_F(DeviceIoTest, ConcurrentWritesToOneKeyLeaveACompleteValue)
{
    const auto key = io::MakeKey(42);
    const io::Bytes first(kValueSize, 0x55);
    const io::Bytes second(kValueSize, 0xaa);
    auto other = Connect(device.DataPlane());
    auto write = [&](tests::DataChannel& connection, const io::Bytes& value) {
        for (std::uint16_t cid = 1; cid <= 32; ++cid) {
            const auto reply = connection.Store(cid, kImages, key, value);
            ASSERT_TRUE(reply.has_value());
            ASSERT_EQ(tests::Completion(*reply, io::Opcode::kStore).status, io::kStatusOk);
        }
    };
    auto writer = std::async(std::launch::async, [&] { write(other, second); });
    write(channel, first);
    writer.get();

    EXPECT_EQ(device.EntryCount(), 1u);
    const auto reply = channel.Retrieve(33, kImages, key, kValueSize);
    ASSERT_TRUE(reply.has_value());
    const auto value = tests::Returned(*reply, tests::kBufferAddress, kValueSize);
    EXPECT_TRUE(value == first || value == second);
}

}  // namespace
