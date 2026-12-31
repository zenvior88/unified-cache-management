// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include <cstdlib>
#include <fstream>
#include <gtest/gtest.h>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <vector>
#include "KVCluster.h"
#include "agent_control_plane_fixture.h"
#include "detail/Process.h"
#include "io_frames.h"

namespace {
using namespace sim;

std::string Required(const char* key)
{
    const auto value = std::getenv(key);
    if (!value || !*value) throw std::runtime_error(std::string("Missing ") + key);
    return value;
}

KVClusterConfig Config(DataTransport transport, const std::string& library)
{
    KVClusterConfig config;
    config.agent_library = library;
    config.transport = transport;
    if (transport == DataTransport::Roce) config.roce_device = Required("RXE_DEV");
    std::istringstream ips(Required("RXE_NODES"));
    for (std::string ip; ips >> ip;) config.node_ips.push_back(ip);
    return config;
}

std::unique_ptr<detail::Process> StartClient(const detail::Directory& root, KVNode& node,
                                             bool recover = false)
{
    const auto endpoint = node.DataEndpoint();
    std::vector<std::string> args{Required("KV_RXE_CLIENT"),  Required("RXE_IP"),
                                  endpoint.address,           std::to_string(endpoint.port),
                                  Required("RXE_CLIENT_GID"), "4096"};
    if (recover) args.emplace_back("--recover");
    return std::make_unique<detail::Process>(root.path, "client-" + std::to_string(node.Id()), args,
                                             2);
}

void CheckClient(KVNode& node, detail::Process& client, bool recover = false)
{
    const auto result = client.output(45);
    ASSERT_NE(result.find("RXE client PASS"), std::string::npos) << result;
    if (recover) {
        EXPECT_NE(result.find("RXE missing response reported as connection error"),
                  std::string::npos)
            << result;
    }
    const auto status = node.DataPlane().Status();
    EXPECT_EQ(status.entries, 0u);
    EXPECT_FALSE(node.Requests(0, 1).empty());
    EXPECT_GT(status.rdmaReads, 0u);
    EXPECT_GT(status.rdmaWrites, 0u);
    std::cout << node.Ip() << " rdma_reads=" << status.rdmaReads
              << " rdma_writes=" << status.rdmaWrites << std::endl;
}

// Exercise only the data plane, without starting an Agent or MON.
TEST(RoceData, Concurrent)
{
    const auto config = Config(DataTransport::Roce, SIMULATOR_FAKE_AGENT_LIB);
    ASSERT_GT(config.node_ips.size(), 1u);
    KVCluster cluster(config);
    detail::Directory root;
    std::vector<std::unique_ptr<detail::Process>> clients;
    for (const auto& ip : config.node_ips) {
        auto& node = cluster.AddNode();
        ASSERT_EQ(node.Ip(), ip);
        node.DataPlane().Start();
    }
    for (int id : cluster.NodeIds()) clients.push_back(StartClient(root, cluster.GetNode(id)));
    for (int id : cluster.NodeIds()) CheckClient(cluster.GetNode(id), *clients.at(id));
}

TEST(RoceData, Recover)
{
    KVCluster cluster(Config(DataTransport::Roce, SIMULATOR_FAKE_AGENT_LIB));
    auto& node = cluster.AddNode();
    node.DataPlane().Start();
    detail::Directory root;
    node.DropCompletions(true);
    auto client = StartClient(root, node, true);
    // Restore replies after the Store commits, before the client reconnects.
    detail::WaitFor(0.01, 8, "committed Store", [&] { return node.EntryCount() > 0; });
    node.DropCompletions(false);
    CheckClient(node, *client, true);
}

class MonitorView : public agent_test::AgentControlPlaneTest {
protected:
    void SetUp() override
    {
        config = Config(DataTransport::Roce, Required("KV_AGENT_LIBRARY"));
        AgentControlPlaneTest::SetUp();
    }
};

TEST_F(MonitorView, Roce)
{
    cluster->AddGroup().CreatePool("other", 2, {"unrelated"});
    cluster->AddGroup().CreatePool("data", 2, {"rxe-test"});
    cluster->Start();
    ExpectNamespaces({"unrelated", "rxe-test"});

    // Capture one consistent UP/IN snapshot. The client owns routing and refresh.
    const ExpectedView expected{2, 3};
    std::uint64_t epoch = 0;
    detail::Json members;
    auto read = [&](const detail::Json& query) {
        return clients.front()->call(query, config.request_timeout);
    };
    detail::WaitFor(config.poll_interval, config.convergence_timeout, "stable rxe-test view", [&] {
        epoch = read({
                         {"epoch", true}
        })
                    .get<std::uint64_t>();
        members = read({
            {"ns",     "rxe-test"},
            {"upOnly", true      }
        });
        last_view = members.dump();
        return epoch && MatchesView(members, expected) &&
               read({
                   {"epoch", true}
        }) == epoch;
    });

    const auto file = directory.path / "rxe.view";
    std::ofstream view(file);
    view << "epoch " << epoch << '\n';
    std::ostringstream ids;
    for (const auto& [id, row] : members.items()) {
        const auto ip = row.at("addresses").at(0).get<std::string>();
        const auto endpoint = cluster->GetNode(std::stoi(id)).DataEndpoint();
        ASSERT_EQ(ip, endpoint.address);
        view << "node " << id << ' ' << ip << ' ' << endpoint.port << '\n';
        ids << ' ' << id;
    }
    view << "kvns rxe-test" << ids.str() << '\n';
    view.close();
    ASSERT_TRUE(view);
    std::cout << "MON snapshot epoch=" << epoch << " members=" << members << std::endl;

    detail::Process client(directory.path, "rxe-view",
                           {Required("KV_RXE_CLIENT"), Required("RXE_IP"), "--view", file.string(),
                            Required("RXE_CLIENT_GID"), "4096"},
                           2);
    const auto result = client.output(60);
    ASSERT_NE(result.find("RXE client PASS"), std::string::npos) << result;
    std::cout << result << std::endl;

    std::uint64_t reads = 0, writes = 0;
    for (int id : cluster->NodeIds()) {
        auto& node = cluster->GetNode(id);
        const auto status = node.DataPlane().Status();
        std::cout << "osd." << id << " rdma_reads=" << status.rdmaReads
                  << " rdma_writes=" << status.rdmaWrites << std::endl;
        EXPECT_EQ(status.entries, 0u);
        if (!expected.members.count(id))
            EXPECT_TRUE(node.Requests(0, 1).empty());
        else {
            reads += status.rdmaReads;
            writes += status.rdmaWrites;
        }
    }
    EXPECT_GT(reads, 0u);
    EXPECT_GT(writes, 0u);
}

void VerifyIo(KVNode& node, DataTransport transport)
{
    const auto endpoint = node.DataEndpoint();
    const auto status = node.DataPlane().Status();
    ASSERT_EQ(status.node, node.Id());
    ASSERT_EQ(status.ip, node.Ip());
    ASSERT_EQ(status.port, endpoint.port);
    ASSERT_EQ(endpoint.address, node.Ip());
    if (transport == DataTransport::Roce) {
        detail::Directory root;
        auto client = StartClient(root, node);
        ASSERT_NO_FATAL_FAILURE(CheckClient(node, *client));
    } else {
        tests::DataChannel channel(node.Id(), {endpoint.address, endpoint.port});
        const auto reply = channel.StorePattern(1, 7, io::MakeKey(1), 512);
        ASSERT_TRUE(reply);
        ASSERT_EQ(tests::Completion(*reply, io::Opcode::kStore).status, io::kStatusOk);
        EXPECT_EQ(node.EntryCount(), 1u);
    }
    const auto records = node.Requests(0, 1);
    ASSERT_EQ(records.size(), 1u);
    EXPECT_EQ(records.front().node, node.Id());
    std::cout << "Verified osd." << node.Id() << " IP=" << node.Ip() << " data_port=" << status.port
              << " agent_pid=" << node.Pid() << " io_pid=" << node.DataPlane().Pid() << std::endl;
}

void Exercise(DataTransport transport)
{
    auto config = Config(transport, Required("KV_AGENT_LIBRARY"));
    ASSERT_FALSE(config.node_ips.empty());
    KVCluster cluster(config);
    for (const auto& ip : config.node_ips) ASSERT_EQ(cluster.AddNode().Ip(), ip);

    // StartAgent waits for MON to report the exact node IP, Agent port and UP/IN.
    cluster.Start();
    for (int id : cluster.NodeIds())
        ASSERT_NO_FATAL_FAILURE(VerifyIo(cluster.GetNode(id), transport));

    auto& node = cluster.GetNode(0);
    auto& data = node.DataPlane();
    const int worker = data.Pid();
    const int initialAgent = node.Pid();
    node.RestartAgent();
    ASSERT_NE(node.Pid(), initialAgent);
    ASSERT_EQ(data.Pid(), worker);
    ASSERT_FALSE(node.Requests(0, 1).empty());
    ASSERT_NO_FATAL_FAILURE(VerifyIo(node, transport));

    const int agent = node.Pid();
    data.Crash();
    ASSERT_TRUE(node.IsRunning());
    data.Start();
    ASSERT_NE(data.Pid(), worker);
    ASSERT_EQ(node.Pid(), agent);
    ASSERT_TRUE(node.Requests(0, 1).empty());
    ASSERT_NO_FATAL_FAILURE(VerifyIo(node, transport));

    const int restartedWorker = data.Pid();
    node.Restart();
    ASSERT_NE(node.Pid(), agent);
    ASSERT_NE(data.Pid(), restartedWorker);
    ASSERT_TRUE(node.Requests(0, 1).empty());
    ASSERT_NO_FATAL_FAILURE(VerifyIo(node, transport));
    cluster.Stop();
    for (int id : cluster.NodeIds()) {
        EXPECT_FALSE(cluster.GetNode(id).IsRunning());
        EXPECT_FALSE(cluster.GetNode(id).DataPlane().IsRunning());
    }
}

TEST(NodeTransport, Socket) { Exercise(DataTransport::Socket); }
TEST(NodeTransport, Roce) { Exercise(DataTransport::Roce); }
}  // namespace
