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

// The node process over its two channels: a store and retrieve round trip on
// the data socket, and the control channel that declares the served namespaces,
// injects faults and reads back what the device observed.

#include <chrono>
#include <cstdint>
#include <gtest/gtest.h>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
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
using detail::Json;

using client::NodeProcess;

constexpr std::size_t kValueSize = 512;

const auto kImages = io::NamespaceId("images");
const auto kVideos = io::NamespaceId("videos");

class IoNodeProcessTest : public testing::Test {
protected:
    detail::Directory directory;
};

TEST_F(IoNodeProcessTest, StoreAndRetrieveRoundTripOverTheDataSocket)
{
    NodeProcess node(directory, 1, "127.20.9.11");
    const auto key = io::MakeKey(1);
    const auto value = io::MakeValue(key, kValueSize);

    const auto stored = node.Exchange(node.SingleFrame(io::Opcode::kStore, 1, kImages, key, value));
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(stored->nodeId, 1u);
    EXPECT_EQ(client::Completion(*stored, io::Opcode::kStore).status, io::kStatusOk);

    const std::vector<std::uint8_t> blank(kValueSize, 0);
    const auto loaded =
        node.Exchange(node.SingleFrame(io::Opcode::kRetrieve, 2, kImages, key, blank));
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(client::Completion(*loaded, io::Opcode::kRetrieve).status, io::kStatusOk);
    EXPECT_EQ(client::Returned(*loaded, client::kBufferAddress, kValueSize), value);

    // The device journal saw both requests on this node.
    const auto requests = node.Command(cmd::Requests);
    ASSERT_EQ(requests.size(), 2u);
    EXPECT_EQ(requests[0].at("opcode"), "store");
    EXPECT_EQ(requests[0].at("node"), 1u);
    EXPECT_EQ(requests[0].at("key").get<std::string>().size(), io::kKeyBytes * 2);
    EXPECT_EQ(requests[1].at("opcode"), "retrieve");
    EXPECT_EQ(node.Command(cmd::Status).at("entries"), 1u);
}

TEST_F(IoNodeProcessTest, BatchEntriesResolveToTheirOwnBytes)
{
    NodeProcess node(directory, 1, "127.20.9.11");
    const auto first = io::MakeKey(10);
    const auto second = io::MakeKey(11);
    const auto missing = io::MakeKey(12);
    const std::uint64_t firstAddress = 0x20000;
    const std::uint64_t secondAddress = 0x30000;
    const std::uint64_t missingAddress = 0x40000;

    const std::vector<client::BatchItem> toStore{
        {first,  firstAddress,  io::MakeValue(first,  kValueSize)},
        {second, secondAddress, io::MakeValue(second, kValueSize)},
    };
    const auto stored =
        node.Exchange(node.BatchFrame(io::Opcode::kBatchStore, 1, kImages, toStore));
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(client::Completion(*stored, io::Opcode::kBatchStore, 2).status, io::kStatusOk);

    // The batch asks for a key that was never stored, so the completion points
    // at the per key results and the stored key still comes back.
    const std::vector<std::uint8_t> blank(kValueSize, 0);
    const std::vector<client::BatchItem> toLoad{
        {first,   firstAddress,   blank},
        {missing, missingAddress, blank},
    };
    const auto loaded =
        node.Exchange(node.BatchFrame(io::Opcode::kBatchRetrieve, 2, kImages, toLoad));
    ASSERT_TRUE(loaded.has_value());
    const auto completion = client::Completion(*loaded, io::Opcode::kBatchRetrieve, 2);
    EXPECT_EQ(completion.status, io::kStatusCheckResultBuffer);
    EXPECT_EQ(completion.resultBuffer,
              (std::vector<std::uint8_t>{io::kBatchEntryOk, io::kBatchEntryKeyNotFound}));
    EXPECT_EQ(client::Returned(*loaded, firstAddress, kValueSize),
              io::MakeValue(first, kValueSize));
}

TEST_F(IoNodeProcessTest, NamespaceTheNodeDoesNotServeIsAViolation)
{
    NodeProcess node(directory, 1, "127.20.9.11");
    const auto key = io::MakeKey(20);
    const auto value = io::MakeValue(key, kValueSize);
    node.Command(cmd::SetNamespaces, {
                                         {"namespaces", {"images"}}
    });

    const auto served = node.Exchange(node.SingleFrame(io::Opcode::kStore, 1, kImages, key, value));
    ASSERT_TRUE(served.has_value());
    EXPECT_EQ(client::Completion(*served, io::Opcode::kStore).status, io::kStatusOk);
    EXPECT_TRUE(node.Command(cmd::Violations).empty());

    // The permissive policy records the mismatch and serves the request anyway.
    const auto foreign =
        node.Exchange(node.SingleFrame(io::Opcode::kStore, 2, kVideos, key, value));
    ASSERT_TRUE(foreign.has_value());
    EXPECT_EQ(client::Completion(*foreign, io::Opcode::kStore).status, io::kStatusOk);
    const auto violations = node.Command(cmd::Violations);
    ASSERT_EQ(violations.size(), 1u);
    EXPECT_EQ(violations[0].at("node"), 1u);
    EXPECT_EQ(violations[0].at("namespaceId"), kVideos);
    EXPECT_EQ(violations[0].at("opcode"), "store");
    EXPECT_EQ(violations[0].at("cid"), 2u);

    // The strict policy refuses it and leaves the store untouched.
    node.Command(cmd::SetMembershipPolicy, {
                                               {"policy", "strict"}
    });
    const auto refused =
        node.Exchange(node.SingleFrame(io::Opcode::kStore, 3, kVideos, io::MakeKey(21), value));
    ASSERT_TRUE(refused.has_value());
    EXPECT_EQ(client::Completion(*refused, io::Opcode::kStore).status, io::kStatusInvalidField);
    EXPECT_EQ(node.Command(cmd::Violations).size(), 2u);
    EXPECT_EQ(node.Command(cmd::Status).at("entries"), 2u);

    // The journal holds both videos writes; the refused one carries its status.
    const auto requests = node.Command(cmd::Requests);
    ASSERT_EQ(requests.size(), 3u);
    const auto tail = node.Command(cmd::Requests, {
                                                      {"since", requests[1].at("sequence")}
    });
    ASSERT_EQ(tail.size(), 1u);
    EXPECT_EQ(tail[0].at("status"), io::kStatusInvalidField);
}

TEST_F(IoNodeProcessTest, FaultsComeFromTheControlChannel)
{
    NodeProcess node(directory, 1, "127.20.9.11");
    const auto key = io::MakeKey(30);
    const auto value = io::MakeValue(key, kValueSize);

    // A busy device answers without touching the store.
    node.Command(cmd::SetBusy, {
                                   {"busy", true}
    });
    auto answer = node.Exchange(node.SingleFrame(io::Opcode::kStore, 1, kImages, key, value));
    ASSERT_TRUE(answer.has_value());
    EXPECT_EQ(client::Completion(*answer, io::Opcode::kStore).status, io::kStatusResourceBusy);
    EXPECT_EQ(node.Command(cmd::Status).at("entries"), 0u);
    node.Command(cmd::SetBusy, {
                                   {"busy", false}
    });

    // A broken link of this node is an internal error, not a refusal.
    node.Command(cmd::SetLinkFailure, {
                                          {"failed", true}
    });
    answer = node.Exchange(node.SingleFrame(io::Opcode::kStore, 2, kImages, key, value));
    ASSERT_TRUE(answer.has_value());
    EXPECT_EQ(client::Completion(*answer, io::Opcode::kStore).status, io::kStatusInternalError);
    node.Command(cmd::SetLinkFailure, {
                                          {"failed", false}
    });

    // A slow device answers late.
    node.Command(cmd::SetDelay, {
                                    {"ms", 200}
    });
    const auto start = std::chrono::steady_clock::now();
    answer = node.Exchange(node.SingleFrame(io::Opcode::kStore, 3, kImages, key, value));
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - start)
                             .count();
    ASSERT_TRUE(answer.has_value());
    EXPECT_EQ(client::Completion(*answer, io::Opcode::kStore).status, io::kStatusOk);
    EXPECT_GE(elapsed, 200);
    node.Command(cmd::SetDelay, {
                                    {"ms", 0}
    });

    // A dropped completion is answered with nothing, and the write still lands.
    node.Command(cmd::SetDropCompletions, {
                                              {"drop", true}
    });
    EXPECT_FALSE(node.Exchange(node.SingleFrame(io::Opcode::kStore, 4, kImages, key, value), 300)
                     .has_value());
    node.Command(cmd::SetDropCompletions, {
                                              {"drop", false}
    });
    const std::vector<std::uint8_t> blank(kValueSize, 0);
    answer = node.Exchange(node.SingleFrame(io::Opcode::kRetrieve, 5, kImages, key, blank));
    ASSERT_TRUE(answer.has_value());
    EXPECT_EQ(client::Completion(*answer, io::Opcode::kRetrieve).status, io::kStatusOk);
    EXPECT_EQ(client::Returned(*answer, client::kBufferAddress, kValueSize), value);
}

TEST_F(IoNodeProcessTest, ForcedEntryResultRewritesABatchCompletion)
{
    NodeProcess node(directory, 1, "127.20.9.11");
    const auto first = io::MakeKey(40);
    const std::vector<client::BatchItem> items{
        {first, client::kBufferAddress, io::MakeValue(first, kValueSize)},
    };

    node.Command(cmd::SetForcedEntryResult,
                 {
                     {"opcode", "batchStore"              },
                     {"code",   io::kBatchEntryKeyNotFound}
    });
    auto answer = node.Exchange(node.BatchFrame(io::Opcode::kBatchStore, 1, kImages, items));
    ASSERT_TRUE(answer.has_value());
    auto completion = client::Completion(*answer, io::Opcode::kBatchStore, 1);
    EXPECT_EQ(completion.status, io::kStatusCheckResultBuffer);
    EXPECT_EQ(completion.resultBuffer, std::vector<std::uint8_t>{io::kBatchEntryKeyNotFound});

    node.Command(cmd::ClearForcedEntryResults);
    answer = node.Exchange(node.BatchFrame(io::Opcode::kBatchStore, 2, kImages, items));
    ASSERT_TRUE(answer.has_value());
    completion = client::Completion(*answer, io::Opcode::kBatchStore, 1);
    EXPECT_EQ(completion.status, io::kStatusOk);
    // A batch completion always carries the per key result area, and a
    // successful one reports every entry as fine.
    EXPECT_EQ(completion.resultBuffer, std::vector<std::uint8_t>{io::kBatchEntryOk});
}

TEST_F(IoNodeProcessTest, EachNodeProcessKeepsItsOwnStore)
{
    NodeProcess first(directory, 1, "127.20.9.11");
    NodeProcess second(directory, 2, "127.20.9.12");
    const auto key = io::MakeKey(50);
    const auto value = io::MakeValue(key, kValueSize);

    const auto stored =
        first.Exchange(first.SingleFrame(io::Opcode::kStore, 1, kImages, key, value));
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(client::Completion(*stored, io::Opcode::kStore).status, io::kStatusOk);

    // The second node never saw the write and holds no entry for the key.
    const std::vector<std::uint8_t> blank(kValueSize, 0);
    const auto loaded =
        second.Exchange(second.SingleFrame(io::Opcode::kRetrieve, 2, kImages, key, blank));
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(loaded->nodeId, 2u);
    EXPECT_EQ(client::Completion(*loaded, io::Opcode::kRetrieve).status, io::kStatusKeyNotExist);
    EXPECT_EQ(second.Command(cmd::Status).at("entries"), 0u);
    EXPECT_EQ(first.Command(cmd::Status).at("entries"), 1u);
}

TEST_F(IoNodeProcessTest, ARequestTheDeviceCannotDecodeIsRefused)
{
    NodeProcess node(directory, 1, "127.20.9.11");
    io::IoFrame frame;
    frame.nodeId = 1;
    frame.cid = 9;
    // Shorter than an SQE, so the device cannot decode it.
    frame.sqe = {1, 2, 3};

    const auto answer = node.Exchange(frame);
    ASSERT_TRUE(answer.has_value());
    const auto completion = client::Completion(*answer, io::Opcode::kStore);
    EXPECT_EQ(completion.cid, 9);
    EXPECT_EQ(completion.status, io::kStatusInvalidField);
    // The device refused it before it reached the store or the journal.
    EXPECT_TRUE(node.Command(cmd::Requests).empty());
    EXPECT_EQ(node.Command(cmd::Status).at("entries"), 0u);
}

}  // namespace
