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

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <gtest/gtest.h>
#include <initializer_list>
#include <iostream>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include "KVCluster.h"
#include "KVNetworkFault.h"
#include "agent_control_plane_fixture.h"
#include "detail/CephAdminAdapter.h"
#include "detail/Process.h"

using namespace ucm::kv::simulator;

namespace {
using agent_test::AgentControlPlaneTest;

class AgentRecoveryTest : public AgentControlPlaneTest {
protected:
    enum class State { kUpIn, kDownIn, kUpOut, kDownOut };

    void ExpectNodeZero(State expected, double timeout = 0)
    {
        const bool up = expected == State::kUpIn || expected == State::kUpOut;
        const bool in = expected == State::kUpIn || expected == State::kDownIn;
        if (timeout == 0) timeout = config.convergence_timeout;
        const std::string state = std::string(up ? "UP" : "DOWN") + (in ? "/IN" : "/OUT");
        detail::WaitFor(config.poll_interval, timeout, "osd.0 " + state, [&] {
            for (const auto& row : admin->GetOsdStatus())
                if (row.id == 0) return row.up == up && row.in == in;
            return false;
        });
    }

    enum class Observer { kExisting, kFresh };

    // All members remain IN. Observe MON and both Client Agent filters independently.
    void ExpectDown(const std::set<int>& down, Observer observer = Observer::kExisting)
    {
        ExpectedView all{};
        ExpectedView available{};
        all.down = down;
        for (int id : cluster->NodeIds()) {
            all.members.insert(id);
            if (!down.count(id)) available.members.insert(id);
        }

        const auto all_osds = OsdIds(all.members);
        const auto down_osds = OsdIds(down);
        detail::WaitFor(
            config.poll_interval, config.convergence_timeout,
            "MON DOWN/IN " + detail::Json(down_osds).dump(), [&] {
                std::set<int> actual;
                const auto rows = admin->GetOsdStatus();
                if (rows.size() != all_osds.size()) return false;
                for (const auto& row : rows) {
                    if (!all_osds.count(row.id)) return false;
                    if (!row.in)
                        throw std::runtime_error("Unexpected OUT: osd." + std::to_string(row.id));
                    if (!row.up) actual.insert(row.id);
                }
                return actual == down_osds;
            });
        if (observer == Observer::kFresh) clients.clear();
        ExpectView("shared", all);
        ExpectView("shared", available, ViewFilter::kUpIn);
    }
};

TEST_F(AgentControlPlaneTest, IndependentNodes)
{
    cluster->AddNode();
    cluster->AddNode();
    cluster->Start();
    EXPECT_NE(cluster->GetNode(0).Pid(), cluster->GetNode(1).Pid());

    // Registration is not membership: a DPU without a KV pool stays out.
    auto rows = admin->GetOsdStatus();
    ASSERT_EQ(rows.size(), 2u);
    for (auto& row : rows) {
        EXPECT_TRUE(row.up);
        EXPECT_FALSE(row.in);
    }
}

TEST_F(AgentControlPlaneTest, NamespaceIsolation)
{
    auto& group = cluster->AddGroup();
    group.CreatePool("alpha", 2, {"images"});
    group.CreatePool("beta", 2, {"videos"});
    cluster->Start();

    ExpectView("images", {0, 1});
    ExpectView("videos", {2, 3});
}

TEST_F(AgentControlPlaneTest, MemberOut)
{
    cluster->AddGroup().CreatePool("alpha", 4, {"images"});
    cluster->Start();
    ExpectView("images", {0, 1, 2, 3});

    // OUT leaves the other members available.
    cluster->GetNode(1).MarkOut();
    ExpectMonInOsds({0, 2, 3});
    ExpectView("images", {0, 2, 3});

    cluster->GetNode(1).MarkIn();
    ExpectMonInOsds({0, 1, 2, 3});
    ExpectView("images", {0, 1, 2, 3});
}

TEST_F(AgentControlPlaneTest, ExpandAndShrink)
{
    cluster->AddGroup().CreatePool("data", 2, {"shared"});
    cluster->Start();
    ExpectView("shared", {0, 1});

    const auto original_node_pid = cluster->GetNode(0).Pid();
    const auto original_client_pid = clients.front()->pid();

    // A second group can expose the same pool and namespace.
    auto& second = cluster->AddGroup();
    second.CreatePool("data", 2, {"shared"});
    cluster->Start();
    ExpectView("shared", {0, 1, 2, 3});

    second.DeletePool("data");
    ExpectView("shared", {0, 1});

    // Both original processes must survive the membership changes.
    EXPECT_EQ(original_node_pid, cluster->GetNode(0).Pid());
    EXPECT_EQ(original_client_pid, clients.front()->pid());
}

TEST_F(AgentControlPlaneTest, SharedPoolsAndIsolatedNamespaces)
{
    auto& first = cluster->AddGroup();
    first.CreatePool("data", 2, {"images", "videos"});
    first.CreatePool("backup", 2, {"archive"});
    auto& second = cluster->AddGroup();
    second.CreatePool("data", 2, {"videos", "images"});
    cluster->Start();

    ExpectNamespaces({"images", "videos", "archive"});
    ExpectView("images", {0, 1, 4, 5});
    ExpectView("videos", {0, 1, 4, 5});
    ExpectView("archive", {2, 3});

    second.DeletePool("data");
    ExpectView("images", {0, 1});
    ExpectView("videos", {0, 1});
    ExpectView("archive", {2, 3});
}

TEST_F(AgentControlPlaneTest, LastPoolRecreated)
{
    auto& group = cluster->AddGroup();
    group.CreatePool("data", 2, {"images"});
    cluster->Start();
    ExpectView("images", {0, 1});

    // An empty IN view alone would also match a pool whose members are OUT.
    group.DeletePool("data");
    clients.clear();
    ExpectNamespaces({});
    ExpectView("images", {});
    ExpectMonInOsds({});

    group.CreatePool("data", 2, {"images"});
    cluster->Start();
    clients.clear();
    ExpectNamespaces({"images"});
    ExpectView("images", {2, 3});
    ExpectMonInOsds({2, 3});
}

TEST_F(AgentControlPlaneTest, ClientBeforeNodes)
{
    // No UP/IN source exists yet. ABI v1's MON fallback can take 900 seconds.
    StartClient();
    ExpectNamespaces({});
    ExpectView("unknown", {});
    cluster->AddGroup().CreatePool("data", 1, {"images"});
    cluster->Start();
    EXPECT_TRUE(clients.front()->running());
    ExpectMonInOsds({0});
}

TEST_F(AgentControlPlaneTest, ClientsJoinAndRestart)
{
    auto& first = cluster->AddGroup();
    first.CreatePool("data", 2, {"shared"});
    cluster->Start();
    ExpectView("shared", {0, 1});
    ExpectView("unknown", {});

    const int early_pid = clients.front()->pid();
    const int late_pid = StartClient();
    ASSERT_NE(early_pid, late_pid);
    ExpectView("shared", {0, 1});

    auto& second = cluster->AddGroup();
    second.CreatePool("data", 2, {"shared"});
    cluster->Start();
    ExpectView("shared", {0, 1, 2, 3});

    clients.pop_back();
    second.DeletePool("data");
    ExpectView("shared", {0, 1});
    ASSERT_NE(StartClient(), late_pid);
    ExpectView("shared", {0, 1});
    EXPECT_EQ(clients.front()->pid(), early_pid);
}

TEST_F(AgentControlPlaneTest, AllMembersOutAndBack)
{
    auto& first = StartSharedPool();
    first.MarkOut();
    ExpectMonInOsds({1, 2, 3});
    ExpectView("shared", {1, 2, 3});

    for (int id : {1, 2, 3}) cluster->GetNode(id).MarkOut();
    ExpectMonInOsds({});
    clients.clear();
    ExpectView("shared", {});
    ExpectView("shared", {}, ViewFilter::kUpIn);
    ExpectNamespaces({"shared"});

    for (int id : cluster->NodeIds()) cluster->GetNode(id).MarkIn();
    ExpectMonInOsds({0, 1, 2, 3});
    clients.clear();
    ExpectView("shared", {0, 1, 2, 3});
}

TEST_F(AgentRecoveryTest, GroupFailureAndStaggeredRecovery)
{
    cluster->AddGroup().CreatePool("data", 2, {"shared"});
    cluster->AddGroup().CreatePool("data", 2, {"shared"});
    cluster->Start();
    ExpectView("shared", {0, 1, 2, 3});

    // Stop the whole group before waiting for a single timeout window.
    auto& first = cluster->GetNode(0);
    auto& second = cluster->GetNode(1);
    first.StopHeartbeat();
    second.StopHeartbeat();
    ExpectDown({0, 1});

    second.StartHeartbeat();
    ExpectDown({0});
    first.StartHeartbeat();
    ExpectDown({});
}

TEST_F(AgentRecoveryTest, AllMembersDownAndBack)
{
    auto& first = StartSharedPool();
    for (int id : cluster->NodeIds()) cluster->GetNode(id).StopHeartbeat();
    // With no live source, validate cold snapshots on each side of the gap.
    ExpectDown({0, 1, 2, 3}, Observer::kFresh);

    first.StartHeartbeat();
    ExpectDown({1, 2, 3}, Observer::kFresh);
    for (int id : {1, 2, 3}) cluster->GetNode(id).StartHeartbeat();
    ExpectDown({});
}

TEST_F(AgentRecoveryTest, AutoOutAndRejoin)
{
    auto& node = StartSharedPool();
    const auto* interval = std::getenv("KV_DOWN_OUT");
    ASSERT_NE(interval, nullptr);
    node.StopHeartbeat();
    ExpectNodeZero(State::kDownIn);
    ExpectNodeZero(State::kDownOut, std::stoi(interval) + 30);
    ExpectView("shared", {1, 2, 3});

    // Start() would force IN. Let MON decide when the Agent sends its boot message.
    node.StartHeartbeat();
    ExpectNodeZero(State::kUpIn);
    ExpectDown({});
}

TEST_F(AgentRecoveryTest, ManualOutAndAutomaticRejoin)
{
    auto& node = StartSharedPool();
    const int original_pid = node.Pid();

    node.MarkOut();
    ExpectNodeZero(State::kUpOut);
    ExpectView("shared", {1, 2, 3});

    node.StopHeartbeat();
    ExpectNodeZero(State::kDownOut);

    // Send a new boot message from the same worker, without an explicit MarkIn().
    node.StartHeartbeat();
    ExpectNodeZero(State::kUpIn);
    ExpectDown({});
    EXPECT_EQ(node.Pid(), original_pid);
}

TEST_F(AgentRecoveryTest, HeartbeatLossAndRecovery)
{
    auto& node = StartSharedPool();
    const int original_pid = node.Pid();

    node.StopHeartbeat();
    ExpectDown({0});

    node.StartHeartbeat();
    ExpectDown({});
    EXPECT_EQ(node.Pid(), original_pid);
}

TEST_F(AgentRecoveryTest, ProcessFreezeAndRecovery)
{
    auto& node = StartSharedPool();
    const int original_pid = node.Pid();

    // The worker cannot process IPC while suspended.
    node.Suspend();
    ExpectDown({0});

    node.Resume();
    ExpectDown({});
    EXPECT_EQ(node.Pid(), original_pid);
}

TEST_F(AgentRecoveryTest, ProcessCrashAndRecovery)
{
    auto& node = StartSharedPool();
    node.Kill();
    ASSERT_FALSE(node.IsRunning());
    ExpectDown({0});

    node.Start();
    ExpectDown({});
}

TEST_F(AgentRecoveryTest, RepeatedRestart)
{
    auto& node = StartSharedPool();
    for (int attempt = 0; attempt < 3; ++attempt) {
        SCOPED_TRACE(attempt);
        const int original_pid = node.Pid();
        node.Restart();
        ASSERT_NE(node.Pid(), original_pid);
        ExpectDown({});
    }
}

class AgentNetworkTest : public AgentRecoveryTest {
protected:
    using Mode = KVNetworkFault::Mode;

    void VerifyPartitionRecovery(Mode mode)
    {
        auto& node = StartSharedPool();
        const int original_pid = node.Pid();
        KVNetworkFault fault(node, mode);
        detail::WaitFor(config.poll_interval, 10, "MON traffic matching nft rule",
                        [&] { return fault.HasMatchedPackets(); });
        ExpectDown({0});

        // Only restore connectivity. The Agent must reconnect by itself.
        fault.Restore();
        ExpectDown({});
        EXPECT_EQ(node.Pid(), original_pid);
    }
};

TEST_F(AgentNetworkTest, MonitorPartition) { VerifyPartitionRecovery(Mode::kBidirectionalDrop); }
TEST_F(AgentNetworkTest, OutboundLoss) { VerifyPartitionRecovery(Mode::kOutboundDrop); }

TEST_F(AgentNetworkTest, RepeatedShortInterruptions)
{
    auto& node = StartSharedPool();
    for (int i = 0; i < 3; ++i) {
        KVNetworkFault fault(node, Mode::kBidirectionalDrop);
        std::this_thread::sleep_for(std::chrono::seconds(3));
        EXPECT_TRUE(fault.HasMatchedPackets());
        fault.Restore();
        ExpectDown({});
        std::this_thread::sleep_for(std::chrono::seconds(config.heartbeat_interval));
    }
}

TEST_F(AgentNetworkTest, ConnectionReset)
{
    auto& node = StartSharedPool();
    KVNetworkFault fault(node, Mode::kTcpReset);
    detail::WaitFor(config.poll_interval, 10, "TCP reset",
                    [&] { return fault.HasMatchedPackets(); });
    fault.Restore();

    // A cached UP map alone cannot prove that reports resumed after the reset.
    std::this_thread::sleep_for(std::chrono::seconds(report_timeout + 10));
    ExpectDown({});
}

TEST_F(AgentControlPlaneTest, IdentityIsAllocatedAndReused)
{
    cluster->AddGroup().CreatePool("data", 2, {"images"});
    cluster->Start();
    const int first = cluster->GetNode(0).OsdId();
    const int second = cluster->GetNode(1).OsdId();
    ASSERT_GE(first, 0);
    ASSERT_NE(first, second);
    ExpectView("images", {0, 1});

    // A restart reuses the recorded identity instead of registering again.
    const auto osds_before = admin->GetOsdStatus().size();
    cluster->GetNode(0).Restart();
    EXPECT_EQ(cluster->GetNode(0).OsdId(), first);
    EXPECT_EQ(cluster->GetNode(0).State(), detail::RecordState::kJoined);
    EXPECT_EQ(admin->GetOsdStatus().size(), osds_before);
    ExpectView("images", {0, 1});
}

TEST_F(AgentControlPlaneTest, ForeignIdentityIsRefused)
{
    cluster->AddGroup().CreatePool("data", 2, {"images"});
    cluster->Start();
    auto& node = cluster->GetNode(1);
    const int osd = node.OsdId();

    // The record now claims an identity the monitor does not know: the agent
    // must refuse to come up with it.
    detail::RecordRow row;
    ASSERT_TRUE(cluster->Records().Get(1, &row));
    row.uuid = "00000000-0000-4000-8000-000000000000";
    cluster->Records().Upsert(row);
    node.Stop();
    EXPECT_THROW(node.Start(), std::runtime_error);
    EXPECT_EQ(node.OsdId(), osd);
}

TEST_F(AgentControlPlaneTest, ScaleInKeepsTheIdentity)
{
    cluster->AddGroup().CreatePool("data", 2, {"images"});
    cluster->Start();
    auto& node = cluster->GetNode(1);
    const int osd = node.OsdId();

    node.RemoveFromCluster();
    EXPECT_EQ(node.OsdId(), osd);
    EXPECT_EQ(node.State(), detail::RecordState::kRegistered);
    ExpectMonInOsds({0});

    node.AddToCluster();
    EXPECT_EQ(node.OsdId(), osd);
    EXPECT_EQ(node.State(), detail::RecordState::kJoined);
    ExpectView("images", {0, 1});
}

TEST_F(AgentControlPlaneTest, PurgeRotatesTheUuid)
{
    cluster->AddGroup().CreatePool("data", 2, {"images"});
    cluster->Start();
    auto& node = cluster->GetNode(1);
    const int osd = node.OsdId();
    detail::RecordRow before;
    ASSERT_TRUE(cluster->Records().Get(1, &before));
    const std::string uuid = before.uuid;

    node.RemoveFromCluster();
    node.Retire();
    detail::WaitFor(config.poll_interval, config.convergence_timeout, "osd down", [&] {
        for (const auto& row : admin->GetOsdStatus())
            if (row.id == osd) return !row.up;
        return false;
    });
    node.Purge();

    // The next registration uses a fresh UUID and the monitor allocates again.
    node.Start();
    EXPECT_GE(node.OsdId(), 0);
    detail::RecordRow after;
    ASSERT_TRUE(cluster->Records().Get(1, &after));
    EXPECT_NE(after.uuid, uuid);
    EXPECT_EQ(after.state, detail::RecordState::kRegistered);
}

TEST_F(AgentControlPlaneTest, ControllerRejectsCommandsBeforeTheAgent)
{
    cluster->AddGroup().CreatePool("data", 2, {"images"});
    cluster->Start();
    ExpectView("images", {0, 1});

    // The controller answers on its own: the agent is never asked.
    EXPECT_THROW(cluster->GetNode(0).AddToCluster(), std::runtime_error);
    EXPECT_THROW(cluster->GetNode(1).Retire(), std::runtime_error);
    EXPECT_THROW(cluster->GetNode(0).Purge(), std::runtime_error);
    ExpectView("images", {0, 1});
}

TEST_F(AgentControlPlaneTest, ControllerUndoesAnAutomaticMarkIn)
{
    cluster->AddGroup().CreatePool("data", 2, {"images"});
    cluster->Start();
    auto& node = cluster->GetNode(1);
    node.RemoveFromCluster();
    ExpectMonInOsds({0});

    // A monitor policy marks the OSD in again; the controller puts it back out
    // because its record does not say the node is in the cluster.
    node.MarkIn();
    node.Reconcile();
    ExpectMonInOsds({0});
}

TEST_F(AgentControlPlaneTest, RetireNeedsScaleInAndPurgeReleasesTheId)
{
    cluster->AddGroup().CreatePool("data", 2, {"images"});
    cluster->Start();
    auto& node = cluster->GetNode(1);
    const int osd = node.OsdId();

    // Phase 1 refuses while the node still takes part in the cluster.
    EXPECT_THROW(node.Retire(), std::runtime_error);

    node.RemoveFromCluster();
    node.Retire();
    EXPECT_EQ(node.State(), detail::RecordState::kStandalone);
    // A retired node must not come back on its own.
    EXPECT_THROW(node.StartHeartbeat(), std::runtime_error);

    // Phase 2 needs the monitor to consider the OSD down.
    detail::WaitFor(config.poll_interval, config.convergence_timeout, "osd down", [&] {
        for (const auto& row : admin->GetOsdStatus())
            if (row.id == osd) return !row.up;
        return false;
    });
    node.Purge();
    EXPECT_EQ(node.State(), detail::RecordState::kPurged);
    EXPECT_EQ(node.OsdId(), -1);
    for (const auto& row : admin->GetOsdStatus()) EXPECT_NE(row.id, osd);
}

}  // namespace
