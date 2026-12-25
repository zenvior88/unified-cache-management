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

// Concurrent IO through the namespace, with a larger amount of it: several
// clients of the same namespace and of different namespaces drive the shared
// storage side at the same time, while faults and serving set changes come and
// go. Every assertion is about a per key or per namespace outcome, so it does
// not depend on the order the requests arrive in.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <gtest/gtest.h>
#include <initializer_list>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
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
constexpr int kThreads = 4;
constexpr int kKeysPerThread = 250;
constexpr int kSharedKeys = 200;
constexpr int kFaultKeysPerThread = 50;

// A value that is unique per key and per writer, so a torn or mixed up answer
// can never pass for a correct one.
std::vector<std::uint8_t> ValueOf(std::uint32_t writer, const io::Key& key)
{
    auto value = io::MakeValue(key, kValueSize);
    value[0] = static_cast<std::uint8_t>(writer & 0xFF);
    value[1] = static_cast<std::uint8_t>((writer >> 8) & 0xFF);
    return value;
}

class NamespaceConcurrencyTest : public testing::Test {
protected:
    // One client of a namespace. Parallel clients of the same namespace use
    // several instances, which then race only on the storage side.
    std::unique_ptr<KVNamespace> MakeNamespace(const std::string& name,
                                               std::initializer_list<int> nodeIds)
    {
        std::vector<KVDataEndpoint> serving;
        for (const auto nodeId : nodeIds) {
            serving.push_back({nodeId, "127.20.1." + std::to_string(10 + nodeId), 6810});
        }
        return std::make_unique<KVNamespace>(name, std::move(serving), storage);
    }

    // Runs one body per thread and fails the case when a thread threw.
    static void RunThreads(int count, const std::function<void(int)>& body)
    {
        std::vector<std::string> failures;
        std::mutex failuresMutex;
        std::vector<std::thread> threads;
        threads.reserve(count);
        for (int index = 0; index < count; ++index) {
            threads.emplace_back([&, index] {
                try {
                    body(index);
                } catch (const std::exception& error) {
                    std::lock_guard lock(failuresMutex);
                    failures.push_back(std::to_string(index) + ": " + error.what());
                }
            });
        }
        for (auto& thread : threads) { thread.join(); }
        ASSERT_TRUE(failures.empty()) << failures.front();
    }

    std::uint64_t StoredKeys(std::initializer_list<std::uint32_t> nodes) const
    {
        std::uint64_t total = 0;
        for (const auto node : nodes) { total += storage->Store().CountForNode(node); }
        return total;
    }

    // The node every key of a namespace was routed to. Routing is a function of
    // the key, so a key that reached two nodes would show up here.
    std::map<io::Key, std::uint32_t> Owners(std::uint32_t namespaceId) const
    {
        std::map<io::Key, std::set<std::uint32_t>> seen;
        for (const auto& request : storage->Store().Requests()) {
            if (request.namespaceId != namespaceId) { continue; }
            seen[request.key].insert(request.node);
        }
        std::map<io::Key, std::uint32_t> owners;
        for (const auto& [key, nodes] : seen) {
            if (nodes.size() != 1) { throw std::runtime_error("a key reached more than one node"); }
            owners[key] = *nodes.begin();
        }
        return owners;
    }

    std::shared_ptr<io::MemoryIoBackend> storage =
        std::make_shared<io::MemoryIoBackend>(io::MemoryIoBackend::NodeTable{});
};

TEST_F(NamespaceConcurrencyTest, DisjointKeysFromManyThreads)
{
    std::vector<std::unique_ptr<KVNamespace>> clients;
    for (int index = 0; index < kThreads; ++index) {
        clients.push_back(MakeNamespace("images", {1, 2, 3, 4}));
    }

    // Every thread writes its own keys and reads them back.
    RunThreads(kThreads, [&](int thread) {
        auto& ns = *clients[thread];
        for (int index = 0; index < kKeysPerThread; ++index) {
            const auto key = io::MakeKey(static_cast<std::uint32_t>(thread * 10000 + index));
            const auto value = ValueOf(thread, key);
            if (!ns.Put(key, value).ok()) { throw std::runtime_error("put failed"); }
            std::vector<std::uint8_t> loaded;
            if (!ns.Get(key, kValueSize, loaded).ok() || loaded != value) {
                throw std::runtime_error("get failed");
            }
        }
    });

    // Every key landed exactly once, on one node, and the keys spread over the
    // serving nodes.
    const auto expected = static_cast<std::uint64_t>(kThreads) * kKeysPerThread;
    EXPECT_EQ(StoredKeys({1, 2, 3, 4}), expected);
    const auto owners = Owners(clients.front()->Id());
    EXPECT_EQ(owners.size(), expected);
    std::set<std::uint32_t> used;
    for (const auto& [key, node] : owners) {
        EXPECT_GE(node, 1u);
        EXPECT_LE(node, 4u);
        used.insert(node);
    }
    EXPECT_GT(used.size(), 1u);
    EXPECT_TRUE(clients.front()->Violations().empty());

    // The keys are there for a query, and an erase takes them away again.
    auto& ns = *clients.front();
    const auto key = io::MakeKey(0);
    const auto queried = ns.Exists(key);
    ASSERT_TRUE(queried.query.has_value());
    ASSERT_EQ(queried.query->exists.size(), 1u);
    EXPECT_EQ(queried.query->exists[0], 1);
    EXPECT_NE(ns.Erase(key).status.code, prod::StatusCode::TASK_NOT_FOUND);
    EXPECT_EQ(StoredKeys({1, 2, 3, 4}), expected - 1);
}

TEST_F(NamespaceConcurrencyTest, OverlappingKeysNeverTear)
{
    std::vector<std::unique_ptr<KVNamespace>> clients;
    for (int index = 0; index < kThreads; ++index) {
        clients.push_back(MakeNamespace("images", {1, 2, 3, 4}));
    }

    // Every thread writes the same keys with a value of its own, so the last
    // writer wins and a torn value would not match any of them.
    RunThreads(kThreads, [&](int thread) {
        auto& ns = *clients[thread];
        for (int index = 0; index < kSharedKeys; ++index) {
            const auto key = io::MakeKey(static_cast<std::uint32_t>(index));
            if (!ns.Put(key, ValueOf(thread, key)).ok()) { throw std::runtime_error("put failed"); }
        }
    });

    EXPECT_EQ(StoredKeys({1, 2, 3, 4}), static_cast<std::uint64_t>(kSharedKeys));

    // Whatever the interleaving was, every key holds one complete write.
    auto reader = MakeNamespace("images", {1, 2, 3, 4});
    for (int index = 0; index < kSharedKeys; ++index) {
        const auto key = io::MakeKey(static_cast<std::uint32_t>(index));
        std::vector<std::uint8_t> loaded;
        ASSERT_TRUE(reader->Get(key, kValueSize, loaded).ok());
        bool complete = false;
        for (int thread = 0; thread < kThreads && !complete; ++thread) {
            complete = loaded == ValueOf(thread, key);
        }
        EXPECT_TRUE(complete) << "key " << index << " holds a torn value";
    }
    EXPECT_TRUE(reader->Violations().empty());
}

TEST_F(NamespaceConcurrencyTest, NamespacesStayIsolatedUnderConcurrency)
{
    std::vector<std::unique_ptr<KVNamespace>> images;
    std::vector<std::unique_ptr<KVNamespace>> videos;
    for (int index = 0; index < 2; ++index) {
        images.push_back(MakeNamespace("images", {1, 2}));
        videos.push_back(MakeNamespace("videos", {1, 2}));
    }

    // Both namespaces write the same keys at the same time, each with its own
    // value, so a read that ignored the namespace would return the wrong one.
    RunThreads(4, [&](int thread) {
        const bool image = thread % 2 == 0;
        auto& ns = image ? *images[thread / 2] : *videos[thread / 2];
        for (int index = 0; index < kKeysPerThread; ++index) {
            const auto key = io::MakeKey(static_cast<std::uint32_t>(index));
            const auto value = ValueOf(image ? 1 : 2, key);
            if (!ns.Put(key, value).ok()) { throw std::runtime_error("put failed"); }
            std::vector<std::uint8_t> loaded;
            if (!ns.Get(key, kValueSize, loaded).ok() || loaded != value) {
                throw std::runtime_error("get returned another namespace");
            }
        }
    });

    EXPECT_EQ(StoredKeys({1, 2}), 2 * static_cast<std::uint64_t>(kKeysPerThread));
    for (int index = 0; index < kKeysPerThread; ++index) {
        const auto key = io::MakeKey(static_cast<std::uint32_t>(index));
        std::vector<std::uint8_t> loaded;
        ASSERT_TRUE(images.front()->Get(key, kValueSize, loaded).ok());
        EXPECT_EQ(loaded, ValueOf(1, key));
        ASSERT_TRUE(videos.front()->Get(key, kValueSize, loaded).ok());
        EXPECT_EQ(loaded, ValueOf(2, key));
    }
    EXPECT_TRUE(images.front()->Violations().empty());
    EXPECT_TRUE(videos.front()->Violations().empty());
}

TEST_F(NamespaceConcurrencyTest, FaultsDuringConcurrentIo)
{
    std::vector<std::unique_ptr<KVNamespace>> clients;
    for (int index = 0; index < kThreads; ++index) {
        clients.push_back(MakeNamespace("images", {1, 2, 3, 4}));
    }
    std::atomic<bool> running{true};
    std::atomic<int> accepted{0};

    std::thread faults([&] {
        // A fixed sequence, so the case stays reproducible.
        while (running.load()) {
            storage->SetBusy(true);
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            storage->SetBusy(false);
            storage->SetNodeLinkFailure(2, true);
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            storage->SetNodeLinkFailure(2, false);
            storage->SetDropCompletions(true);
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            storage->SetDropCompletions(false);
            storage->SetForcedEntryResult(io::Opcode::kBatchStore, io::kBatchEntryRetryAdvised);
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            storage->ClearForcedEntryResults();
        }
    });

    // Every thread keeps writing its own keys and accepts whatever the device
    // answers: a fault is a refused request, not a wrong one.
    RunThreads(kThreads, [&](int thread) {
        auto& ns = *clients[thread];
        for (int index = 0; index < kFaultKeysPerThread; ++index) {
            const auto key = io::MakeKey(static_cast<std::uint32_t>(thread * 1000 + index));
            if (ns.Put(key, ValueOf(thread, key)).ok()) { accepted.fetch_add(1); }
        }
    });
    running.store(false);
    faults.join();

    // The device is back: a clean round trip works on the same namespace.
    storage->SetBusy(false);
    storage->SetNodeLinkFailure(2, false);
    storage->SetDropCompletions(false);
    storage->ClearForcedEntryResults();

    auto reader = MakeNamespace("images", {1, 2, 3, 4});
    const auto key = io::MakeKey(999999);
    const auto value = ValueOf(99, key);
    ASSERT_TRUE(reader->Put(key, value).ok());
    std::vector<std::uint8_t> loaded;
    ASSERT_TRUE(reader->Get(key, kValueSize, loaded).ok());
    EXPECT_EQ(loaded, value);

    // A dropped completion still lands, so the store holds at least the writes
    // the device accepted and at most every key that was attempted.
    const auto entries = StoredKeys({1, 2, 3, 4});
    EXPECT_GE(entries, static_cast<std::uint64_t>(accepted.load()) + 1);
    EXPECT_LE(entries, static_cast<std::uint64_t>(kThreads) * kFaultKeysPerThread + 1);
    EXPECT_TRUE(reader->Violations().empty());
}

TEST_F(NamespaceConcurrencyTest, MembershipChangesDuringIo)
{
    auto ns = MakeNamespace("images", {1, 2, 3, 4});
    std::atomic<bool> running{true};

    // The serving set keeps changing while requests are in flight: a client
    // that still routes with the old set keeps being served.
    std::thread membership([&] {
        while (running.load()) {
            ns->RemoveServing(2);
            ns->Refresh();
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            ns->AddServing({2, "127.20.1.12", 6810});
            ns->Refresh();
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    });

    RunThreads(2, [&](int thread) {
        for (int index = 0; index < kKeysPerThread; ++index) {
            const auto key = io::MakeKey(static_cast<std::uint32_t>(thread * 10000 + index));
            ns->Put(key, ValueOf(thread, key));
        }
    });
    running.store(false);
    membership.join();

    // The only node that ever left the serving set is node 2, and every request
    // that reached it while it was out is recorded.
    for (const auto& violation : ns->Violations()) {
        EXPECT_EQ(violation.node, 2u);
        EXPECT_EQ(violation.namespaceId, ns->Id());
    }

    // After the final change no new request lands on the removed node.
    ns->RemoveServing(2);
    ns->Refresh();
    const auto before = storage->Store().Requests().back().sequence;
    for (int index = 0; index < 64; ++index) {
        const auto key = io::MakeKey(static_cast<std::uint32_t>(50000 + index));
        EXPECT_TRUE(ns->Put(key, ValueOf(7, key)).ok());
    }
    for (const auto& request : storage->Store().Requests()) {
        if (request.sequence <= before) { continue; }
        EXPECT_NE(request.node, 2u) << "a removed node still receives requests";
    }
    EXPECT_TRUE(ns->Violations().empty());
}

TEST_F(NamespaceConcurrencyTest, TwoClientsOfDifferentNamespacesShareTheNodes)
{
    auto images = MakeNamespace("images", {1, 2, 3, 4});
    auto videos = MakeNamespace("videos", {1, 2, 3, 4});

    // Two clients of two namespaces on the same nodes, at the same time.
    RunThreads(2, [&](int thread) {
        auto& ns = thread == 0 ? *images : *videos;
        const auto writer = static_cast<std::uint32_t>(thread + 1);
        for (int index = 0; index < kKeysPerThread; ++index) {
            const auto key = io::MakeKey(static_cast<std::uint32_t>(index));
            const auto value = ValueOf(writer, key);
            if (!ns.Put(key, value).ok()) { throw std::runtime_error("put failed"); }
            std::vector<std::uint8_t> loaded;
            if (!ns.Get(key, kValueSize, loaded).ok() || loaded != value) {
                throw std::runtime_error("get failed");
            }
        }
    });

    EXPECT_EQ(StoredKeys({1, 2, 3, 4}), 2 * static_cast<std::uint64_t>(kKeysPerThread));
    EXPECT_NE(images->Id(), videos->Id());
    for (int index = 0; index < 8; ++index) {
        const auto key = io::MakeKey(static_cast<std::uint32_t>(index));
        std::vector<std::uint8_t> loaded;
        ASSERT_TRUE(images->Get(key, kValueSize, loaded).ok());
        EXPECT_EQ(loaded, ValueOf(1, key));
        ASSERT_TRUE(videos->Get(key, kValueSize, loaded).ok());
        EXPECT_EQ(loaded, ValueOf(2, key));
    }
    EXPECT_TRUE(images->Violations().empty());
    EXPECT_TRUE(videos->Violations().empty());
}

}  // namespace
