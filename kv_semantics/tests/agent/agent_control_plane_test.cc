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
#include <gtest/gtest.h>
#include <set>
#include "KVCluster.h"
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
    std::unique_ptr<detail::Process> client;

    void SetUp() override
    {
        auto path = getenv("KV_AGENT_LIBRARY");
        ASSERT_NE(path, nullptr);
        config.agentLibrary = std::filesystem::canonical(path);
        cluster = std::make_unique<KVCluster>(config);
        admin = std::make_unique<detail::CephAdminAdapter>(directory.path, config.command,
                                                           config.shutdown);
    }

    void start(size_t count)
    {
        for (size_t i = 0; i < count; ++i) cluster->AddNode();
        cluster->Start();
    }

    void expectView(const std::string& ns, const std::set<int>& expected)
    {
        if (!client) {
            std::vector<std::string> args{(detail::resources() / "kv-client-agent-worker").string(),
                                          config.agentLibrary.string()};
            client = std::make_unique<detail::Process>(directory.path, "client", args,
                                                       config.shutdown, true);
            detail::Json init;
            init["host"] = admin->GetMonHost();
            init["key"] = admin->GetClientKey();
            init["refresh"] = 1;
            init["fetch"] = 2;
            client->call(init, config.request);
        }

        // An Agent callback can complete before the observer refreshes its view.
        detail::Json query;
        query["ns"] = ns;
        detail::Json rows;
        try {
            detail::WaitFor(config.poll, config.convergence, "namespace " + ns, [&] {
                rows = client->call(query, config.request);
                if (rows.size() != expected.size()) return false;
                for (int id : expected) {
                    auto key = std::to_string(id);
                    if (!rows.contains(key)) return false;
                    auto& row = rows.at(key);
                    auto& ips = row.at("addresses");
                    const auto& ip = cluster->GetNode(id).Ip();
                    if (row.at("up") != true || row.at("in") != true ||
                        std::find(ips.begin(), ips.end(), ip) == ips.end())
                        return false;
                }
                return true;
            });
        } catch (const std::runtime_error& e) {
            throw std::runtime_error(std::string(e.what()) + " last view " + rows.dump());
        }
    }
};

TEST_F(AgentControlPlaneTest, IndependentNodes)
{
    start(2);
    EXPECT_NE(cluster->GetNode(0).Pid(), cluster->GetNode(1).Pid());

    auto rows = admin->GetOsdStatus();
    ASSERT_EQ(rows.size(), 2u);
    for (auto& row : rows) EXPECT_TRUE(row.up && row.in);
}

TEST_F(AgentControlPlaneTest, NamespaceIsolation)
{
    start(3);
    cluster->CreatePool("alpha", {0, 2});
    cluster->CreatePool("beta", {1});
    cluster->CreateNamespace("alpha", "images");
    cluster->CreateNamespace("beta", "videos");

    // A shared MON must not leak nodes between unrelated namespaces.
    expectView("images", {0, 2});
    expectView("videos", {1});
}

TEST_F(AgentControlPlaneTest, MemberOut)
{
    start(3);
    cluster->CreatePool("alpha", {0, 1, 2});
    cluster->CreateNamespace("alpha", "images");
    expectView("images", {0, 1, 2});

    // Verify the MON transition independently of client-side filtering.
    cluster->GetNode(1).MarkOut();
    detail::WaitFor(config.poll, config.convergence, "osd.1 OUT", [&] {
        for (auto& row : admin->GetOsdStatus())
            if (row.id == 1) return !row.in;
        return false;
    });
    expectView("images", {0, 2});
}

TEST_F(AgentControlPlaneTest, ExpandAndShrink)
{
    start(2);
    cluster->CreatePool("alpha", {0, 1});
    cluster->CreateNamespace("alpha", "shared");
    expectView("shared", {0, 1});

    const auto first = cluster->GetNode(0).Pid();
    const auto reader = client->pid();

    // The same namespace in a second pool extends the existing view.
    cluster->AddNode().Start();
    cluster->CreatePool("beta", {2});
    cluster->CreateNamespace("beta", "shared");
    expectView("shared", {0, 1, 2});

    cluster->DeleteNamespace("beta", "shared");
    expectView("shared", {0, 1});
    cluster->DeletePool("beta", {2});
    cluster->RemoveNode(2);

    // Both original processes must survive the membership changes.
    EXPECT_EQ(first, cluster->GetNode(0).Pid());
    EXPECT_EQ(reader, client->pid());
}

}  // namespace
