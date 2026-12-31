// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include <cstdlib>
#include <gtest/gtest.h>
#include <iostream>
#include <sstream>
#include <string>
#include "KVCluster.h"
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
        detail::Process client(root.path, "client",
                               {Required("KV_RXE_CLIENT"), Required("RXE_IP"), endpoint.address,
                                std::to_string(endpoint.port), Required("RXE_CLIENT_GID"), "4096"},
                               2);
        const auto result = client.output(45);
        ASSERT_NE(result.find("RXE client PASS"), std::string::npos) << result;
        EXPECT_EQ(node.EntryCount(), 0u);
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
    KVClusterConfig config;
    config.agent_library = Required("KV_AGENT_LIBRARY");
    config.transport = transport;
    if (transport == DataTransport::Roce) config.roce_device = Required("RXE_DEV");
    std::istringstream ips(Required("RXE_NODES"));
    for (std::string ip; ips >> ip;) config.node_ips.push_back(ip);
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
