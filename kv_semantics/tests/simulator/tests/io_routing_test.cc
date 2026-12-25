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

// Serving set changes, serving mismatches and completion faults.

#include <cstdint>
#include <gtest/gtest.h>
#include <initializer_list>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <vector>
#include "KVNamespace.h"
#include "detail/IoData.h"
#include "detail/MemoryIoBackend.h"

namespace {
namespace prod = ::kv;
namespace io = ucm::kv::simulator::io;
using ucm::kv::simulator::KVDataEndpoint;
using ucm::kv::simulator::KVNamespace;

constexpr std::size_t kValueSize = 512;

class RoutingTest : public testing::Test {
protected:
    std::shared_ptr<io::MemoryIoBackend> storage =
        std::make_shared<io::MemoryIoBackend>(io::MemoryIoBackend::NodeTable{});

    std::unique_ptr<KVNamespace> MakeNamespace(const std::string& name,
                                               std::initializer_list<int> nodeIds)
    {
        std::vector<KVDataEndpoint> serving;
        for (const auto nodeId : nodeIds) {
            serving.push_back({nodeId, "127.20.1." + std::to_string(10 + nodeId), 6810});
        }
        return std::make_unique<KVNamespace>(name, std::move(serving), storage);
    }

    void Put(KVNamespace& ns, const io::Key& key) { ns.Put(key, io::MakeValue(key, kValueSize)); }

    std::map<io::Key, std::uint32_t> Owners() const
    {
        std::map<io::Key, std::uint32_t> owners;
        for (const auto& request : storage->Store().Requests()) {
            owners[request.key] = request.node;
        }
        return owners;
    }
};

TEST_F(RoutingTest, RemovedNodeStopsReceivingRequests)
{
    auto ns = MakeNamespace("images", {1, 2, 3, 4});

    std::vector<io::Key> keys;
    for (std::uint32_t index = 0; index < 512; ++index) {
        keys.push_back(io::MakeKey(400 + index));
        Put(*ns, keys.back());
    }
    const auto before = Owners();
    ASSERT_EQ(before.size(), keys.size());

    ns->RemoveServing(2);
    ns->Refresh();

    for (const auto& key : keys) { Put(*ns, key); }
    const auto after = Owners();

    std::size_t moved = 0;
    for (const auto& key : keys) {
        EXPECT_NE(after.at(key), 2u) << "removed node still receives requests";
        if (before.at(key) == 2u) {
            ++moved;
            continue;
        }
        // Keys the removed node did not own keep their owner.
        EXPECT_EQ(after.at(key), before.at(key));
    }
    EXPECT_GT(moved, 0u);
    EXPECT_TRUE(ns->Violations().empty());
}

TEST_F(RoutingTest, ServingMismatchIsRecordedAsViolation)
{
    auto ns = MakeNamespace("images", {1, 2});
    // The storage side only serves node 1, while the client still routes to both.
    storage->SetMembers(ns->Id(), {1});

    std::set<io::Key> keys;
    for (std::uint32_t index = 0; index < 512; ++index) {
        keys.insert(io::MakeKey(500 + index));
        Put(*ns, io::MakeKey(500 + index));
    }

    // Routing is deterministic, so write enough keys that some reach node 2.
    ASSERT_FALSE(ns->Violations().empty());
    for (const auto& violation : ns->Violations()) {
        EXPECT_EQ(violation.namespaceId, ns->Id());
        EXPECT_EQ(violation.node, 2u);
        EXPECT_GT(keys.count(violation.key), 0u);
    }
}

TEST_F(RoutingTest, DroppedCompletionsFailAndRecover)
{
    auto ns = MakeNamespace("images", {1, 2});

    storage->SetDropCompletions(true);
    const auto dropped = ns->Put(io::MakeKey(600), io::MakeValue(io::MakeKey(600), kValueSize));
    EXPECT_FALSE(dropped.ok());
    EXPECT_NE(dropped.status.code, prod::StatusCode::TASK_NOT_FOUND);

    // A fresh client completes IO again once the storage side answers.
    storage->SetDropCompletions(false);
    ns->Refresh();
    EXPECT_TRUE(ns->Put(io::MakeKey(601), io::MakeValue(io::MakeKey(601), kValueSize)).ok());
    EXPECT_TRUE(ns->Violations().empty());
}

}  // namespace
