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

// Many client connections against one node process at the same time, and a
// larger amount of IO than a single case carries: every connection owns its
// keys, so the outcome does not depend on the order the requests arrive in.

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <gtest/gtest.h>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include "IoWorker.h"
#include "detail/IoData.h"
#include "detail/IoWire.h"
#include "detail/MemoryIoBackend.h"
#include "detail/Process.h"
#include "io_frame_client.h"

namespace {
using namespace ucm::kv::simulator;
namespace cmd = detail::iocmd;
namespace io = ucm::kv::simulator::io;
namespace client = ucm::kv::simulator::tests;
using client::NodeProcess;

constexpr std::size_t kValueSize = 512;
constexpr int kConnections = 8;
constexpr int kKeysPerConnection = 100;
constexpr int kBatchConnections = 4;
constexpr int kBatchesPerConnection = 3;
constexpr std::size_t kBatchEntries = 100;

const auto kImages = io::NamespaceId("images");

// A value that is unique per key and per writer, so a torn or mixed up answer
// can never pass for a correct one.
std::vector<std::uint8_t> ValueOf(std::uint32_t writer, const io::Key& key)
{
    auto value = io::MakeValue(key, kValueSize);
    value[0] = static_cast<std::uint8_t>(writer & 0xFF);
    value[1] = static_cast<std::uint8_t>((writer >> 8) & 0xFF);
    return value;
}

class NodeConcurrencyTest : public testing::Test {
protected:
    // One node process that serves the namespace every connection writes to.
    NodeProcess& Node(std::uint32_t id, const std::string& ip)
    {
        auto node = std::make_unique<NodeProcess>(directory, id, ip);
        node->Command(cmd::SetNamespaces, {
                                              {"namespaces", {"images"}}
        });
        auto& reference = *node;
        nodes.push_back(std::move(node));
        return reference;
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

    // Every request the device journal holds. The control channel carries one
    // packet per reply, so a large journal is read in pages.
    static std::uint64_t CountRequests(NodeProcess& node)
    {
        std::uint64_t total = 0;
        std::uint64_t since = 0;
        for (;;) {
            const auto page = node.Command(cmd::Requests, {
                                                              {"since", since},
                                                              {"limit", 200  }
            });
            if (page.empty()) { break; }
            total += page.size();
            since = page.back().at("sequence").get<std::uint64_t>();
        }
        return total;
    }

    detail::Directory directory;
    std::vector<std::unique_ptr<NodeProcess>> nodes;
};

TEST_F(NodeConcurrencyTest, DisjointKeysFromManyConnections)
{
    auto& node = Node(1, "127.20.4.11");

    // Every connection stores its own keys and reads them back.
    RunThreads(kConnections, [&](int connection) {
        client::DataChannel channel(node.Endpoint());
        for (int index = 0; index < kKeysPerConnection; ++index) {
            const auto key = io::MakeKey(static_cast<std::uint32_t>(connection * 1000 + index));
            const auto value = ValueOf(connection, key);
            const auto stored = channel.Exchange(
                client::SingleFrame(node.Id(), io::Opcode::kStore, 1, kImages, key, value));
            if (!stored.has_value() ||
                client::Completion(*stored, io::Opcode::kStore).status != io::kStatusOk) {
                throw std::runtime_error("store failed for " + std::to_string(connection));
            }
            const auto loaded = channel.Exchange(
                client::SingleFrame(node.Id(), io::Opcode::kRetrieve, 2, kImages, key,
                                    std::vector<std::uint8_t>(kValueSize, 0)));
            if (!loaded.has_value() ||
                client::Completion(*loaded, io::Opcode::kRetrieve).status != io::kStatusOk ||
                client::Returned(*loaded, client::kBufferAddress, kValueSize) != value) {
                throw std::runtime_error("retrieve failed for " + std::to_string(connection));
            }
        }
    });

    // Every key landed exactly once, and the device saw every request.
    const auto status = node.Command(cmd::Status);
    EXPECT_EQ(status.at("entries"), kConnections * kKeysPerConnection);
    EXPECT_EQ(CountRequests(node), 2 * kConnections * kKeysPerConnection);
    EXPECT_TRUE(node.Command(cmd::Violations).empty());
}

TEST_F(NodeConcurrencyTest, BatchFramesFromManyConnections)
{
    auto& node = Node(2, "127.20.4.12");

    RunThreads(kBatchConnections, [&](int connection) {
        client::DataChannel channel(node.Endpoint());
        for (int batch = 0; batch < kBatchesPerConnection; ++batch) {
            std::vector<client::BatchItem> items;
            std::vector<io::Key> keys;
            for (std::size_t entry = 0; entry < kBatchEntries; ++entry) {
                const auto index = static_cast<std::uint32_t>(
                    (connection * kBatchesPerConnection + batch) * kBatchEntries + entry);
                const auto key = io::MakeKey(100000 + index);
                keys.push_back(key);
                items.push_back({key, 0x20000 + entry * kValueSize, ValueOf(connection, key)});
            }
            const auto stored = channel.Exchange(
                client::BatchFrame(node.Id(), io::Opcode::kBatchStore, 1, kImages, items));
            if (!stored.has_value() ||
                client::Completion(*stored, io::Opcode::kBatchStore, kBatchEntries).status !=
                    io::kStatusOk) {
                throw std::runtime_error("batch store failed");
            }

            std::vector<client::BatchItem> blanks;
            for (std::size_t entry = 0; entry < kBatchEntries; ++entry) {
                blanks.push_back({keys[entry], 0x20000 + entry * kValueSize,
                                  std::vector<std::uint8_t>(kValueSize, 0)});
            }
            const auto loaded = channel.Exchange(
                client::BatchFrame(node.Id(), io::Opcode::kBatchRetrieve, 2, kImages, blanks));
            if (!loaded.has_value() ||
                client::Completion(*loaded, io::Opcode::kBatchRetrieve, kBatchEntries).status !=
                    io::kStatusOk) {
                throw std::runtime_error("batch retrieve failed");
            }
            for (std::size_t entry = 0; entry < kBatchEntries; ++entry) {
                if (client::Returned(*loaded, 0x20000 + entry * kValueSize, kValueSize) !=
                    ValueOf(connection, keys[entry])) {
                    throw std::runtime_error("batch entry came back wrong");
                }
            }
        }
    });

    const auto expected = kBatchConnections * kBatchesPerConnection * kBatchEntries;
    EXPECT_EQ(node.Command(cmd::Status).at("entries"), expected);
    // One request per batch frame, for the store and for the retrieve.
    EXPECT_EQ(CountRequests(node), 2 * kBatchConnections * kBatchesPerConnection);
    EXPECT_TRUE(node.Command(cmd::Violations).empty());
}

TEST_F(NodeConcurrencyTest, OverlappingKeysNeverTear)
{
    auto& node = Node(3, "127.20.4.13");
    constexpr int kSharedKeys = 64;

    // Every connection writes the same keys with a value of its own, so the
    // last writer wins and a torn value would not match any of them.
    RunThreads(kConnections, [&](int connection) {
        client::DataChannel channel(node.Endpoint());
        for (int index = 0; index < kSharedKeys; ++index) {
            const auto key = io::MakeKey(static_cast<std::uint32_t>(index));
            const auto stored = channel.Exchange(client::SingleFrame(
                node.Id(), io::Opcode::kStore, 1, kImages, key, ValueOf(connection, key)));
            if (!stored.has_value() ||
                client::Completion(*stored, io::Opcode::kStore).status != io::kStatusOk) {
                throw std::runtime_error("store failed");
            }
        }
    });

    EXPECT_EQ(node.Command(cmd::Status).at("entries"), kSharedKeys);

    // Whatever the interleaving was, every key holds one complete write.
    client::DataChannel channel(node.Endpoint());
    for (int index = 0; index < kSharedKeys; ++index) {
        const auto key = io::MakeKey(static_cast<std::uint32_t>(index));
        const auto loaded =
            channel.Exchange(client::SingleFrame(node.Id(), io::Opcode::kRetrieve, 3, kImages, key,
                                                 std::vector<std::uint8_t>(kValueSize, 0)));
        ASSERT_TRUE(loaded.has_value());
        EXPECT_EQ(client::Completion(*loaded, io::Opcode::kRetrieve).status, io::kStatusOk);
        const auto returned = client::Returned(*loaded, client::kBufferAddress, kValueSize);

        bool complete = false;
        for (int connection = 0; connection < kConnections && !complete; ++connection) {
            complete = returned == ValueOf(connection, key);
        }
        EXPECT_TRUE(complete) << "key " << index << " holds a torn value";
    }
}

TEST_F(NodeConcurrencyTest, FaultsWhileConnectionsRun)
{
    auto& node = Node(4, "127.20.4.14");
    std::atomic<bool> running{true};
    std::atomic<int> stored{0};

    std::thread faults([&] {
        // A fixed sequence, so the case stays reproducible: the device refuses,
        // breaks its link, answers late, drops a completion and forces a per
        // key result, then recovers.
        while (running.load()) {
            node.Command(cmd::SetBusy, {
                                           {"busy", true}
            });
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            node.Command(cmd::SetBusy, {
                                           {"busy", false}
            });
            node.Command(cmd::SetLinkFailure, {
                                                  {"failed", true}
            });
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            node.Command(cmd::SetLinkFailure, {
                                                  {"failed", false}
            });
            node.Command(cmd::SetDelay, {
                                            {"ms", 5}
            });
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            node.Command(cmd::SetDelay, {
                                            {"ms", 0}
            });
            node.Command(cmd::SetDropCompletions, {
                                                      {"drop", true}
            });
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            node.Command(cmd::SetDropCompletions, {
                                                      {"drop", false}
            });
            node.Command(cmd::SetForcedEntryResult,
                         {
                             {"opcode", "batchStore"               },
                             {"code",   io::kBatchEntryRetryAdvised}
            });
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
            node.Command(cmd::ClearForcedEntryResults);
        }
    });

    // Every connection keeps writing its own keys and accepts whatever the
    // device answers: a fault is a refused request, not a wrong one.
    RunThreads(4, [&](int connection) {
        client::DataChannel channel(node.Endpoint());
        for (int index = 0; index < 40; ++index) {
            const auto key = io::MakeKey(static_cast<std::uint32_t>(connection * 100 + index));
            const auto answer =
                channel.Exchange(client::SingleFrame(node.Id(), io::Opcode::kStore, 1, kImages, key,
                                                     ValueOf(connection, key)),
                                 200);
            if (answer.has_value() &&
                client::Completion(*answer, io::Opcode::kStore).status == io::kStatusOk) {
                stored.fetch_add(1);
            }
        }
    });
    running.store(false);
    faults.join();

    // The device is back: a clean round trip works on the same process.
    node.Command(cmd::SetBusy, {
                                   {"busy", false}
    });
    node.Command(cmd::SetLinkFailure, {
                                          {"failed", false}
    });
    node.Command(cmd::SetDelay, {
                                    {"ms", 0}
    });
    node.Command(cmd::SetDropCompletions, {
                                              {"drop", false}
    });
    node.Command(cmd::ClearForcedEntryResults);

    client::DataChannel channel(node.Endpoint());
    const auto key = io::MakeKey(999);
    const auto value = ValueOf(99, key);
    const auto answer = channel.Exchange(
        client::SingleFrame(node.Id(), io::Opcode::kStore, 5, kImages, key, value));
    ASSERT_TRUE(answer.has_value());
    EXPECT_EQ(client::Completion(*answer, io::Opcode::kStore).status, io::kStatusOk);
    const auto loaded =
        channel.Exchange(client::SingleFrame(node.Id(), io::Opcode::kRetrieve, 6, kImages, key,
                                             std::vector<std::uint8_t>(kValueSize, 0)));
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(client::Returned(*loaded, client::kBufferAddress, kValueSize), value);

    // The store holds the keys the device accepted plus the one written above:
    // a dropped completion still lands, so the count is at least the accepted
    // ones and at most every key that was attempted.
    const auto entries = node.Command(cmd::Status).at("entries").get<std::uint64_t>();
    EXPECT_GE(entries, static_cast<std::uint64_t>(stored.load()) + 1);
    EXPECT_LE(entries, static_cast<std::uint64_t>(4 * 40) + 1);
    EXPECT_TRUE(node.Command(cmd::Violations).empty());
}

TEST_F(NodeConcurrencyTest, NodeProcessesDoNotShareUnderConcurrentClients)
{
    auto& first = Node(5, "127.20.4.15");
    auto& second = Node(6, "127.20.4.16");

    RunThreads(kConnections, [&](int connection) {
        // Half of the connections write to one node, half to the other.
        auto& node = connection % 2 == 0 ? first : second;
        client::DataChannel channel(node.Endpoint());
        for (int index = 0; index < kKeysPerConnection; ++index) {
            const auto key = io::MakeKey(static_cast<std::uint32_t>(connection * 1000 + index));
            const auto answer = channel.Exchange(client::SingleFrame(
                node.Id(), io::Opcode::kStore, 1, kImages, key, ValueOf(connection, key)));
            if (!answer.has_value() ||
                client::Completion(*answer, io::Opcode::kStore).status != io::kStatusOk) {
                throw std::runtime_error("store failed");
            }
        }
    });

    // Each node holds exactly the keys of its own connections.
    const auto perNode = kConnections / 2 * kKeysPerConnection;
    EXPECT_EQ(first.Command(cmd::Status).at("entries"), perNode);
    EXPECT_EQ(second.Command(cmd::Status).at("entries"), perNode);

    // And a key of one node is unknown to the other.
    const auto key = io::MakeKey(0);
    client::DataChannel other(second.Endpoint());
    const auto loaded =
        other.Exchange(client::SingleFrame(second.Id(), io::Opcode::kRetrieve, 2, kImages, key,
                                           std::vector<std::uint8_t>(kValueSize, 0)));
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(client::Completion(*loaded, io::Opcode::kRetrieve).status, io::kStatusKeyNotExist);
}

}  // namespace
