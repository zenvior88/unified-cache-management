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
#include <cstdlib>
#include <filesystem>
#include <gtest/gtest.h>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>
#include "IoData.h"
#include "KVCluster.h"
#include "KVDataPlane.h"
#include "agent_control_plane_fixture.h"
#include "kv_client_impl.h"
#include "tests/client_io.h"

using namespace sim;
using agent_test::AgentControlPlaneTest;

namespace {

constexpr std::size_t kValueSize = 512;

class AgentDataPlaneTest : public AgentControlPlaneTest {
protected:
    void StartPool(int count, const std::vector<std::string>& names = {"images"})
    {
        cluster->AddGroup().CreatePool("data", count, names);
        cluster->Start();
        for (const auto id : cluster->NodeIds()) { cluster->GetNode(id).Serve(names); }
    }

    std::unique_ptr<kv::KvClient> CreateClient()
    {
        const char* conf = std::getenv("CEPH_CONF");
        if (!conf || !*conf) { throw std::runtime_error("missing isolated MON configuration"); }
        const auto keyring = std::filesystem::path(conf).parent_path() / "admin.keyring";
        kv::KvClientConfig settings;
        settings.attrs["view.provider"] = "m800";
        settings.attrs["view.role"] = "master";
        settings.attrs["view.listen_addr"] = "127.0.0.1:9100";
        settings.attrs["view.ceph.mon_host"] = admin->GetMonHost();
        settings.attrs["view.ceph.client_name"] = "client.admin";
        settings.attrs["view.ceph.keyring"] = keyring.string();
        settings.attrs["view.ceph.agent_lib"] = config.agent_library.string();
        settings.attrs["view.refresh_interval_ms"] = "500";
        settings.attrs["view.endpoint_protocol"] = "roce";
        settings.attrs["view.endpoint_port"] =
            std::to_string(config.port + KVDataPlane::kDataPortOffset);
        // Init needs transport settings indexed by OSD id. No endpoints or NS
        // membership here: the production Client Agent supplies both from Ceph.
        for (const auto& osd : admin->GetOsdStatus()) {
            settings.transportConfigs.push_back(tests::DeviceTransport(osd.id));
        }
        return tests::CreateLiveViewClient(settings);
    }

    // Observe the production client's own published snapshot. The expected
    // members are assertions only, never inputs to routing or refresh.
    void WaitForView(const kv::KvClient& client, const std::string& ns,
                     const std::set<kv::NodeId>& expected)
    {
        const auto& impl = dynamic_cast<const kv::KvClientImpl&>(client);
        detail::WaitFor(
            config.poll_interval, config.convergence_timeout, "KvClient view: " + ns, [&] {
                const auto view = impl.GetSnapshotByKvnsId(io::NamespaceId(ns));
                return view &&
                       std::set<kv::NodeId>(view->asuIds.begin(), view->asuIds.end()) == expected;
            });
    }

    // Each node has its own journal. Only inspect writes from this round.
    std::map<io::Key, std::uint32_t> Owners(const std::string& ns)
    {
        std::map<io::Key, std::uint32_t> owners;
        for (const auto id : cluster->NodeIds()) {
            auto& cursor = cursors[id];
            for (const auto& record : cluster->GetNode(id).Requests(cursor)) {
                cursor = record.sequence;
                if (record.namespaceId == io::NamespaceId(ns) &&
                    record.opcode == io::Opcode::kStore) {
                    owners[record.key] = id;
                }
            }
        }
        return owners;
    }

    std::map<int, std::uint64_t> cursors;

    // Requests that reached a node which does not serve the namespace, as the
    // node processes recorded them.
    std::vector<io::ViolationRecord> Violations() const
    {
        std::vector<io::ViolationRecord> violations;
        for (const auto id : cluster->NodeIds()) {
            for (const auto& violation : cluster->GetNode(id).Violations()) {
                violations.push_back(violation);
            }
        }
        return violations;
    }
};

TEST_F(AgentDataPlaneTest, ViewDrivenRoundTrip)
{
    StartPool(2, {"images", "videos"});
    auto client = CreateClient();
    WaitForView(*client, "images", {0, 1});
    WaitForView(*client, "videos", {0, 1});
    tests::ClientIo ops(*client);
    const std::string key = "photo";
    const io::Bytes value(kValueSize, 1);
    const io::Bytes video(kValueSize, 2);
    ASSERT_TRUE(ops.Put("images", key, value).ok());
    ASSERT_TRUE(ops.Put("videos", key, video).ok());

    io::Bytes loaded;
    EXPECT_TRUE(ops.Get("images", key, kValueSize, loaded).ok());
    EXPECT_EQ(loaded, value);
    ASSERT_TRUE(ops.Get("videos", key, kValueSize, loaded).ok());
    EXPECT_EQ(loaded, video);
    EXPECT_TRUE(Violations().empty());
}

TEST_F(AgentDataPlaneTest, MemberOutStopsReceivingRequests)
{
    StartPool(4);
    auto client = CreateClient();
    WaitForView(*client, "images", {0, 1, 2, 3});
    tests::ClientIo ops(*client);
    const io::Bytes value(kValueSize, 42);
    std::vector<std::string> keys;
    for (std::uint32_t index = 0; index < 256; ++index) {
        keys.push_back("photo-" + std::to_string(index));
        ASSERT_TRUE(ops.Put("images", keys.back(), value).ok());
    }
    const auto before = Owners("images");
    ASSERT_EQ(before.size(), keys.size());

    // The same client must refresh its own view after the management change.
    cluster->GetNode(1).MarkOut();
    WaitForView(*client, "images", {0, 2, 3});
    for (const auto& key : keys) { ASSERT_TRUE(ops.Put("images", key, value).ok()); }
    const auto after = Owners("images");
    ASSERT_EQ(after.size(), keys.size());

    std::size_t moved = 0;
    for (const auto& [key, owner] : before) {
        ASSERT_TRUE(after.count(key));
        EXPECT_NE(after.at(key), 1u) << "node outside the view still receives requests";
        if (owner == 1u) {
            ++moved;
            continue;
        }
        // Keys the removed node did not own keep their owner.
        EXPECT_EQ(after.at(key), owner);
    }
    EXPECT_GT(moved, 0u);
    EXPECT_TRUE(Violations().empty());
}

}  // namespace
