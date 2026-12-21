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
#include "detail/CephAdminAdapter.h"
#include "detail/Process.h"

using namespace ucm::kv::simulator;

namespace {

class AgentControlPlaneTest : public testing::Test {
protected:
    KVClusterConfig config;
    detail::Directory directory;
    std::unique_ptr<KVCluster> cluster;
    std::unique_ptr<detail::CephAdminAdapter> admin;
    std::vector<std::unique_ptr<detail::Process>> clients;
    int report_timeout = 30;
    std::string last_view;

    void TearDown() override
    {
        if (!HasFailure() || !admin) return;
        for (int id : cluster->NodeIds())
            std::cerr << "osd." << id << " pid=" << cluster->GetNode(id).Pid() << '\n';
        std::cerr << "Last client observation: " << last_view << '\n';
        for (auto& client : clients)
            std::cerr << "Client pid=" << client->pid() << " running=" << client->running() << '\n';
        try {
            for (const auto& row : admin->GetOsdStatus()) {
                std::cerr << "osd." << row.id << (row.up ? " UP" : " DOWN")
                          << (row.in ? " IN" : " OUT") << '\n';
            }
        } catch (const std::exception& e) {
            std::cerr << "MON diagnostics unavailable: " << e.what() << '\n';
        }
    }

    void SetUp() override
    {
        const auto* library_path = std::getenv("KV_AGENT_LIBRARY");
        ASSERT_NE(library_path, nullptr);
        config.agent_library = std::filesystem::canonical(library_path);
        if (const auto* timeout = std::getenv("KV_REPORT_TIMEOUT"))
            report_timeout = std::stoi(timeout);
        config.convergence_timeout = report_timeout + 30;
        cluster = std::make_unique<KVCluster>(config);
        admin = std::make_unique<detail::CephAdminAdapter>(directory.path, config.command_timeout,
                                                           config.shutdown_timeout);
    }

    enum class ViewFilter { kIn, kUpIn };

    struct ExpectedView {
        ExpectedView(std::initializer_list<int> node_ids) : members(node_ids) {}

        std::set<int> members;
        std::set<int> down = {};
    };

    int StartClient()
    {
        const auto label = "client-" + std::to_string(clients.size());
        std::vector<std::string> args{(detail::resources() / "kv-client-agent-worker").string(),
                                      config.agent_library.string()};
        auto client = std::make_unique<detail::Process>(directory.path, label, args,
                                                        config.shutdown_timeout, true);
        detail::Json init;
        init["host"] = admin->GetMonHost();
        init["key"] = admin->GetClientKey();
        init["refresh"] = 1;
        init["fetch"] = 2;
        client->call(init, config.request_timeout);
        // An uninitialized OSDMap also looks like an empty namespace list.
        detail::Json query;
        query["epoch"] = true;
        detail::WaitFor(config.poll_interval, config.convergence_timeout, "first OSDMap", [&] {
            return client->call(query, config.request_timeout).get<uint64_t>() > 0;
        });
        clients.push_back(std::move(client));
        return clients.back()->pid();
    }

    // Poll all observers in one pass, with one shared convergence deadline.
    template <typename Predicate>
    void ExpectClients(const detail::Json& query, const std::string& label, Predicate matches)
    {
        if (clients.empty()) StartClient();
        detail::WaitFor(config.poll_interval, config.convergence_timeout, label, [&] {
            for (auto& client : clients) {
                const auto result = client->call(query, config.request_timeout);
                last_view =
                    label + " pid=" + std::to_string(client->pid()) + " actual=" + result.dump();
                if (!matches(result)) return false;
            }
            return true;
        });
    }

    void ExpectNamespaces(const std::set<std::string>& expected)
    {
        detail::Json query;
        query["listNamespaces"] = true;
        ExpectClients(query, "namespaces " + detail::Json(expected).dump(),
                      [&](const detail::Json& names) {
                          return names.size() == expected.size() &&
                                 names.get<std::set<std::string>>() == expected;
                      });
    }

    bool MatchesView(const detail::Json& view, const ExpectedView& expected) const
    {
        if (view.size() != expected.members.size()) return false;
        for (int node_id : expected.members) {
            const auto key = std::to_string(node_id);
            if (!view.contains(key)) return false;

            const auto& member = view.at(key);
            const bool expected_up = expected.down.count(node_id) == 0;
            if (member.at("up") != expected_up || member.at("in") != true) return false;

            const auto& addresses = member.at("addresses");
            const auto& node_ip = cluster->GetNode(node_id).Ip();
            if (std::find(addresses.begin(), addresses.end(), node_ip) == addresses.end())
                return false;
        }
        return true;
    }

    void ExpectView(const std::string& namespace_name, const ExpectedView& expected,
                    ViewFilter filter = ViewFilter::kIn)
    {
        detail::Json query;
        query["ns"] = namespace_name;
        query["upOnly"] = filter == ViewFilter::kUpIn;
        const auto label = namespace_name + (filter == ViewFilter::kIn ? " IN " : " UP+IN ") +
                           detail::Json(expected.members).dump() +
                           " down=" + detail::Json(expected.down).dump();
        ExpectClients(query, label, [&](const auto& view) { return MatchesView(view, expected); });
    }

    KVNode& StartSharedPool()
    {
        cluster->AddGroup().CreatePool("data", 1, {"shared"});
        cluster->AddGroup().CreatePool("data", 1, {"shared"});
        cluster->Start();
        ExpectView("shared", {0, 1});
        return cluster->GetNode(0);
    }

    void ExpectMembership(const std::set<int>& members)
    {
        detail::WaitFor(config.poll_interval, config.convergence_timeout,
                        "MON IN " + detail::Json(members).dump(), [&] {
                            std::set<int> actual;
                            for (const auto& row : admin->GetOsdStatus())
                                if (row.in) actual.insert(row.id);
                            return actual == members;
                        });
    }
};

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

        detail::WaitFor(
            config.poll_interval, config.convergence_timeout,
            "MON DOWN/IN " + detail::Json(down).dump(), [&] {
                std::set<int> actual;
                const auto rows = admin->GetOsdStatus();
                if (rows.size() != all.members.size()) return false;
                for (const auto& row : rows) {
                    if (!all.members.count(row.id)) return false;
                    if (!row.in)
                        throw std::runtime_error("Unexpected OUT: osd." + std::to_string(row.id));
                    if (!row.up) actual.insert(row.id);
                }
                return actual == down;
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

    auto rows = admin->GetOsdStatus();
    ASSERT_EQ(rows.size(), 2u);
    for (auto& row : rows) EXPECT_TRUE(row.up && row.in);
}

TEST_F(AgentControlPlaneTest, NamespaceIsolation)
{
    auto& group = cluster->AddGroup();
    group.CreatePool("alpha", 2, {"images"});
    group.CreatePool("beta", 1, {"videos"});
    cluster->Start();

    ExpectView("images", {0, 1});
    ExpectView("videos", {2});
}

TEST_F(AgentControlPlaneTest, MemberOut)
{
    cluster->AddGroup().CreatePool("alpha", 3, {"images"});
    cluster->Start();
    ExpectView("images", {0, 1, 2});

    // OUT leaves the other members available.
    cluster->GetNode(1).MarkOut();
    ExpectMembership({0, 2});
    ExpectView("images", {0, 2});

    cluster->GetNode(1).MarkIn();
    ExpectMembership({0, 1, 2});
    ExpectView("images", {0, 1, 2});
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
    second.CreatePool("data", 1, {"shared"});
    cluster->Start();
    ExpectView("shared", {0, 1, 2});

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
    first.CreatePool("backup", 1, {"archive"});
    auto& second = cluster->AddGroup();
    second.CreatePool("data", 1, {"videos", "images"});
    cluster->Start();

    ExpectNamespaces({"images", "videos", "archive"});
    ExpectView("images", {0, 1, 3});
    ExpectView("videos", {0, 1, 3});
    ExpectView("archive", {2});

    second.DeletePool("data");
    ExpectView("images", {0, 1});
    ExpectView("videos", {0, 1});
    ExpectView("archive", {2});
}

TEST_F(AgentControlPlaneTest, LastPoolRecreated)
{
    auto& group = cluster->AddGroup();
    group.CreatePool("data", 1, {"images"});
    cluster->Start();
    ExpectView("images", {0});

    // An empty IN view alone would also match a pool whose members are OUT.
    group.DeletePool("data");
    clients.clear();
    ExpectNamespaces({});
    ExpectView("images", {});
    ExpectMembership({});

    group.CreatePool("data", 1, {"images"});
    cluster->Start();
    clients.clear();
    ExpectNamespaces({"images"});
    ExpectView("images", {1});
    ExpectMembership({1});
}

TEST_F(AgentControlPlaneTest, ClientBeforeNodes)
{
    // No UP/IN source exists yet. ABI v1's MON fallback can take 900 seconds.
    StartClient();
    ExpectNamespaces({});
    ExpectView("unknown", {});
    cluster->AddNode().Start();
    EXPECT_TRUE(clients.front()->running());
    ExpectMembership({0});
}

TEST_F(AgentControlPlaneTest, ClientsJoinAndRestart)
{
    auto& first = cluster->AddGroup();
    first.CreatePool("data", 1, {"shared"});
    cluster->Start();
    ExpectView("shared", {0});
    ExpectView("unknown", {});

    const int early_pid = clients.front()->pid();
    const int late_pid = StartClient();
    ASSERT_NE(early_pid, late_pid);
    ExpectView("shared", {0});

    auto& second = cluster->AddGroup();
    second.CreatePool("data", 1, {"shared"});
    cluster->Start();
    ExpectView("shared", {0, 1});

    clients.pop_back();
    second.DeletePool("data");
    ExpectView("shared", {0});
    ASSERT_NE(StartClient(), late_pid);
    ExpectView("shared", {0});
    EXPECT_EQ(clients.front()->pid(), early_pid);
}

TEST_F(AgentControlPlaneTest, AllMembersOutAndBack)
{
    auto& first = StartSharedPool();
    auto& second = cluster->GetNode(1);
    first.MarkOut();
    ExpectMembership({1});
    ExpectView("shared", {1});

    second.MarkOut();
    ExpectMembership({});
    clients.clear();
    ExpectView("shared", {});
    ExpectView("shared", {}, ViewFilter::kUpIn);
    ExpectNamespaces({"shared"});

    first.MarkIn();
    second.MarkIn();
    ExpectMembership({0, 1});
    clients.clear();
    ExpectView("shared", {0, 1});
}

TEST_F(AgentRecoveryTest, GroupFailureAndStaggeredRecovery)
{
    cluster->AddGroup().CreatePool("data", 2, {"shared"});
    cluster->AddGroup().CreatePool("data", 1, {"shared"});
    cluster->Start();
    ExpectView("shared", {0, 1, 2});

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
    auto& second = cluster->GetNode(1);
    first.StopHeartbeat();
    second.StopHeartbeat();
    // With no live source, validate cold snapshots on each side of the gap.
    ExpectDown({0, 1}, Observer::kFresh);

    first.StartHeartbeat();
    ExpectDown({1}, Observer::kFresh);
    second.StartHeartbeat();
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
    ExpectView("shared", {1});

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
    ExpectView("shared", {1});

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

}  // namespace
