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

// Management plus IO: a real MON and real Agents publish the view, and the data
// plane writes through that view. Every node serves IO from its own data-plane
// process, which is not on the view path: the namespace serving set follows the
// view, so a member that leaves the view stops receiving requests.

#include <cstdint>
#include <gtest/gtest.h>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>
#include "KVCluster.h"
#include "KVDataPlane.h"
#include "KVNamespace.h"
#include "agent_control_plane_fixture.h"
#include "detail/IoData.h"

using namespace ucm::kv::simulator;
using agent_test::AgentControlPlaneTest;

namespace {
namespace io = ucm::kv::simulator::io;

constexpr std::size_t kValueSize = 512;

class AgentDataPlaneTest : public AgentControlPlaneTest {
protected:
    // Builds the namespace from the nodes the view reports, using the data
    // endpoint of every node process, which serves the namespace it is given.
    std::unique_ptr<KVNamespace> Namespace(const std::string& name, const std::set<int>& nodes)
    {
        std::vector<KVDataEndpoint> serving;
        for (const auto id : nodes) {
            auto& node = cluster->GetNode(id);
            node.DataPlane().Serve({name});
            serving.push_back({id, node.Ip(), node.DataPlane().DataPort()});
        }
        return std::make_unique<KVNamespace>(name, std::move(serving));
    }

    void Put(KVNamespace& ns, const io::Key& key) { ns.Put(key, io::MakeValue(key, kValueSize)); }

    // The node that applied a key, read from the journal of every node process.
    std::map<io::Key, std::uint32_t> Owners() const
    {
        std::map<io::Key, std::uint32_t> owners;
        for (const auto id : cluster->NodeIds()) {
            for (const auto& record : cluster->GetNode(id).DataPlane().Requests()) {
                owners[KeyOf(record.at("key").get<std::string>())] = id;
            }
        }
        return owners;
    }

    // Requests that reached a node which does not serve the namespace, as the
    // node processes recorded them.
    std::vector<detail::Json> Violations() const
    {
        std::vector<detail::Json> violations;
        for (const auto id : cluster->NodeIds()) {
            for (const auto& violation : cluster->GetNode(id).DataPlane().Violations()) {
                violations.push_back(violation);
            }
        }
        return violations;
    }

    static io::Key KeyOf(const std::string& hex)
    {
        io::Key key{};
        for (std::size_t index = 0; index < key.size(); ++index) {
            key[index] =
                static_cast<std::uint8_t>(std::stoul(hex.substr(index * 2, 2), nullptr, 16));
        }
        return key;
    }
};

TEST_F(AgentDataPlaneTest, ViewDrivenRoundTrip)
{
    cluster->AddGroup().CreatePool("data", 2, {"images"});
    cluster->Start();
    ExpectView("images", {0, 1});

    auto ns = Namespace("images", {0, 1});
    const auto key = io::MakeKey(1);
    const auto value = io::MakeValue(key, kValueSize);
    EXPECT_TRUE(ns->Put(key, value).ok());

    std::vector<std::uint8_t> loaded;
    EXPECT_TRUE(ns->Get(key, kValueSize, loaded).ok());
    EXPECT_EQ(loaded, value);
    EXPECT_TRUE(Violations().empty());
}

TEST_F(AgentDataPlaneTest, MemberOutStopsReceivingRequests)
{
    cluster->AddGroup().CreatePool("data", 4, {"images"});
    cluster->Start();
    ExpectView("images", {0, 1, 2, 3});

    auto ns = Namespace("images", {0, 1, 2, 3});
    std::vector<io::Key> keys;
    for (std::uint32_t index = 0; index < 256; ++index) {
        keys.push_back(io::MakeKey(400 + index));
        Put(*ns, keys.back());
    }
    const auto before = Owners();
    ASSERT_EQ(before.size(), keys.size());

    // The view drops the member; the namespace follows it.
    cluster->GetNode(1).MarkOut();
    ExpectView("images", {0, 2, 3});
    ns->RemoveServing(1);
    ns->Refresh();

    for (const auto& key : keys) { Put(*ns, key); }
    const auto after = Owners();

    std::size_t moved = 0;
    for (const auto& key : keys) {
        EXPECT_NE(after.at(key), 1u) << "node outside the view still receives requests";
        if (before.at(key) == 1u) {
            ++moved;
            continue;
        }
        // Keys the removed node did not own keep their owner.
        EXPECT_EQ(after.at(key), before.at(key));
    }
    EXPECT_GT(moved, 0u);
    EXPECT_TRUE(Violations().empty());
}

}  // namespace
