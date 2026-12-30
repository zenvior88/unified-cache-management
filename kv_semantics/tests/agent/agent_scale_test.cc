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
#include <functional>
#include <iostream>
#include <map>
#include <numeric>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>
#include "agent_control_plane_fixture.h"
#include "detail/AgentCommand.h"

namespace {
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
constexpr int groupSize = 4;

namespace cmd = sim::detail::cmd;
enum class State { Absent, Pool, Namespace };

struct Result {
    std::string_view operation;
    std::function<void()> action;
    Clock::duration elapsed{};
    std::string error{};

    void Run()
    {
        const auto start = Clock::now();
        try {
            action();
        } catch (const std::exception& e) {
            error = e.what();
        }
        elapsed = Clock::now() - start;
    }
};

class AgentScaleTest : public agent_test::AgentControlPlaneTest {
protected:
    int groups = 2;

    void SetUp() override
    {
        // Keep the worker alive long enough to measure slow operations.
        config.request_timeout = 180;
        config.command_timeout = 60;
        if (const char* value = std::getenv("KV_SCALE_NODES")) {
            const std::string count(value);
            ASSERT_TRUE(count == "8" || count == "16" || count == "32" || count == "64" ||
                        count == "128")
                << "Invalid KV_SCALE_NODES: " << count;
            groups = std::stoi(count) / groupSize;
        }
        AgentControlPlaneTest::SetUp();
    }

    static std::string Pool(int group) { return "pool_" + std::to_string(group); }
    static std::string Namespace(int group) { return "ns_" + std::to_string(group); }

    void Verify(const std::vector<std::set<int>>& members)
    {
        std::set<int> expected;
        std::set<std::string> names;
        for (int g = 0; g < groups; ++g) {
            expected.insert(members[g].begin(), members[g].end());
            if (!members[g].empty()) names.insert(Namespace(g));
        }
        ExpectMonInOsds(expected);
        ExpectNamespaces(names);
        for (int g = 0; g < groups; ++g)
            if (!members[g].empty()) ExpectView(Namespace(g), members[g]);
    }

    static void Report(std::string_view operation, const std::map<int, Result>& results)
    {
        std::vector<double> times;
        int failed = 0, slow = 0;
        for (const auto& [id, result] : results) {
            if (result.operation != operation) continue;
            const double seconds = std::chrono::duration<double>(result.elapsed).count();
            if (result.elapsed > 30s) {
                ++slow;
                ADD_FAILURE() << operation << " worker=" << id << " elapsed=" << seconds
                              << "s exceeds 30s";
            }
            if (!result.error.empty()) {
                ++failed;
                ADD_FAILURE() << operation << " worker=" << id << " elapsed=" << seconds
                              << "s: " << result.error;
                continue;
            }
            times.push_back(seconds);
        }

        if (times.empty() && !failed) return;
        std::cout << operation << " completed=" << times.size() << " failed=" << failed
                  << " slow=" << slow;
        if (!times.empty()) {
            std::sort(times.begin(), times.end());
            const auto n = times.size();
            std::cout << " seconds: min=" << times.front()
                      << " avg=" << std::accumulate(times.begin(), times.end(), 0.0) / n
                      << " p95=" << times[(95 * n - 1) / 100] << " max=" << times.back();
        }
        std::cout << std::endl;
    }

    void Measure(std::map<int, Result>& results)
    {
        std::vector<int> batch;
        std::set<std::string_view> operations;
        for (const auto& [id, result] : results) {
            batch.push_back(id);
            operations.insert(result.operation);
        }
        cluster->ReportCrushUpdates();
        std::cout << "scale-measure begin workers=" << batch.size() << std::endl;
        sim::ParallelFor(batch, cluster->sync, [&](int id) { results.at(id).Run(); });
        for (auto op : operations) Report(op, results);
        cluster->ReportCrushUpdates();
    }

    void RunBatch(int leavingGroups, bool partial = false)
    {
        // Start existing groups before registering the new nodes as OUT.
        for (int g = 0; g < groups; ++g) {
            cluster->AddGroup().CreatePool(Pool(g), groupSize, {Namespace(g)});
            if (g + 1 == leavingGroups) {
                cluster->PrepareScaleNodes(true);
                cluster->Start();
            }
        }
        cluster->PrepareScaleNodes(false);

        const auto ids = cluster->NodeIds();
        std::map<int, Result> results;
        std::vector<std::set<int>> before(groups), after(groups);
        ASSERT_EQ(ids.size(), static_cast<size_t>(groups * groupSize));
        for (size_t i = 0; i < ids.size(); ++i) {
            const int id = ids[i];
            const int group = i / groupSize;
            const bool joining = group >= leavingGroups;
            const bool keep = partial && i % groupSize == 0;
            if (!joining) before[group].insert(id);
            if (joining || keep) after[group].insert(id);
            if (keep) continue;

            auto action = [this, id, joining] {
                auto& node = cluster->GetNode(id);
                if (joining)
                    node.AddToCluster();
                else
                    node.RemoveFromCluster();
            };
            results.emplace(id, Result{joining ? "Join" : "Leave", action});
        }
        Verify(before);
        Measure(results);
        // Check the published topology independently of the setup observer.
        clients.clear();
        Verify(after);
    }

    // Check only this group's resources: peers may still be changing theirs.
    static void CheckResource(const sim::detail::Json& crush, const sim::detail::Json& osds,
                              const std::string& key, const std::set<int>& members, State expected)
    {
        bool rootFound = false, ruleFound = false;
        for (const auto& bucket : crush.at("buckets")) {
            if (bucket.at("name") != key + "-root") continue;
            rootFound = true;
            std::set<int> actual;
            for (const auto& item : bucket.at("items")) actual.insert(item.at("id").get<int>());
            if (actual != members) throw std::runtime_error(key + ": unexpected root members");
        }
        for (const auto& rule : crush.at("rules")) {
            if (rule.at("rule_name") != key + "-rule") continue;
            ruleFound = true;
            if (rule.at("steps").at(0).at("item_name") != key + "-root")
                throw std::runtime_error(key + ": unexpected rule target");
            int references = 0;
            for (const auto& pool : osds.at("pools")) {
                if (pool.at("crush_rule") != rule.at("rule_id")) continue;
                ++references;
                if (pool.value("flags_names", "").find("nodelete") != std::string::npos)
                    throw std::runtime_error(key + ": pool deletion disabled");
            }
            if (references != (expected == State::Namespace ? 1 : 0))
                throw std::runtime_error(key + ": unexpected Ceph pool references");
        }
        const bool expectPool = expected != State::Absent;
        if (rootFound != expectPool || ruleFound != expectPool)
            throw std::runtime_error(key + ": unexpected CRUSH root or rule state");
    }

    void RunResource(std::string_view operation)
    {
        const bool isPool = operation == cmd::CreatePool || operation == cmd::DeletePool;
        const bool create = operation == cmd::CreatePool || operation == cmd::CreateNamespace;
        const State empty = isPool ? State::Absent : State::Pool;
        const State populated = isPool ? State::Pool : State::Namespace;
        std::vector<sim::KVGroup*> owners;
        for (int g = 0; g < groups; ++g) {
            auto& group = cluster->AddGroup();
            group.CreatePool(Pool(g), groupSize, {Namespace(g)});
            owners.push_back(&group);
        }
        const auto ids = cluster->NodeIds();
        cluster->PrepareScaleNodes(true);

        std::map<int, Result> results;
        std::vector<std::set<int>> members(groups);
        for (int g = 0; g < groups; ++g) {
            auto& group = *owners[g];
            auto first = ids.begin() + g * groupSize;
            members[g].insert(first, first + groupSize);
            if (!isPool || !create) group.SetPoolActive(Pool(g), true);
            if (!isPool && !create) group.SetNamespacesActive(Pool(g), true);

            auto action = [&, g] {
                const auto key = owners[g]->PoolName(Pool(g));
                auto check = [&](State expected) {
                    CheckResource(admin->GetCrushMap(), admin->GetOsdMap(), key, members[g],
                                  expected);
                };
                // Include eligibility and cleanup checks in the same deletion budget.
                if (!create) check(populated);
                if (isPool)
                    owners[g]->SetPoolActive(Pool(g), create);
                else
                    owners[g]->SetNamespacesActive(Pool(g), create);
                if (!create) check(empty);
            };
            results.emplace(*first, Result{operation, action});
        }
        ExpectMonInOsds(std::set<int>(ids.begin(), ids.end()));
        Measure(results);

        // Validate the final shared state independently of individual command times.
        const auto crush = admin->GetCrushMap();
        const auto osds = admin->GetOsdMap();
        const bool hasNs = !isPool && create;
        EXPECT_EQ(osds.at("pools").size(), hasNs ? groups : 0);
        for (int g = 0; g < groups; ++g)
            CheckResource(crush, osds, owners[g]->PoolName(Pool(g)), members[g],
                          create ? populated : empty);
        if (hasNs)
            Verify(members);
        else {
            ExpectMonInOsds(std::set<int>(ids.begin(), ids.end()));
            ExpectNamespaces({});
        }
    }
};

TEST_F(AgentScaleTest, ConcurrentJoin) { RunBatch(0); }
TEST_F(AgentScaleTest, PartialLeave) { RunBatch(groups, true); }
TEST_F(AgentScaleTest, FullLeave) { RunBatch(groups); }
TEST_F(AgentScaleTest, MixedMembership) { RunBatch(groups / 2); }

TEST_F(AgentScaleTest, ConcurrentPoolCreate) { RunResource(cmd::CreatePool); }
TEST_F(AgentScaleTest, ConcurrentPoolDelete) { RunResource(cmd::DeletePool); }
TEST_F(AgentScaleTest, ConcurrentNamespaceCreate) { RunResource(cmd::CreateNamespace); }
TEST_F(AgentScaleTest, ConcurrentNamespaceDelete) { RunResource(cmd::DeleteNamespace); }

}  // namespace
