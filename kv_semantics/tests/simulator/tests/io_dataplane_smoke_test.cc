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

// Data-plane smoke test: the real KvClient drives the stub provider, so packing,
// routing, memory registration and completion handling are the production code.
// The storage side is the in-memory backend.

#include <cstdint>
#include <cstring>
#include <gtest/gtest.h>
#include <memory>
#include <string>
#include <vector>
#include "adapter/StubTransProvider.h"
#include "detail/IoData.h"
#include "detail/MemoryIoBackend.h"
#include "kv_client_impl.h"

namespace {
using namespace ucm::kv::simulator;

::kv::BinaryKey ToProductionKey(const io::Key& key)
{
    ::kv::BinaryKey converted{};
    std::memcpy(converted.data(), key.data(), key.size());
    return converted;
}

constexpr std::uint32_t kNamespaceId = 7;
constexpr std::uint16_t kDataPort = 6810;

class DataPlaneSmokeTest : public testing::Test {
protected:
    std::shared_ptr<io::MemoryIoBackend> backend =
        std::make_shared<io::MemoryIoBackend>(io::MemoryIoBackend::NodeTable{
            {"127.20.1.11:" + std::to_string(kDataPort), 1}
    });
    std::unique_ptr<::kv::KvClient> client;
    std::vector<::kv::RegisteredMemory> registered;
    alignas(512) char buffer[4096]{};
    // Channel count of the node and the path a single key takes. The derived
    // fixtures change them before SetUp builds the client.
    std::uint32_t qpNum{1};
    bool batchIoForSingleKey{true};

    void SetUp() override
    {
        ::kv::KvClientConfig config;
        ::kv::TransportConfig node;
        node.nodeId = 1;
        node.deviceId = -1;
        node.qpNum = qpNum;
        node.timeoutMs = 2000;
        node.retry.taskTimeoutMs = 2000;
        node.retry.attemptTimeoutMs = 500;
        node.retry.busyRetryCount = 2;
        node.retry.failoverRetryCount = 2;
        node.endpoints.push_back({"127.20.1.11", kDataPort, ::kv::Protocol::ROCE});
        node.attrs["kv_ns_id"] = std::to_string(kNamespaceId);
        config.transportConfigs.push_back(node);
        config.timeoutMs = 2000;
        config.defaultWaitTimeoutMs = 2000;
        config.useBatchIoForSingleKey = batchIoForSingleKey;

        const ::kv::TransProviderFactory factory =
            [this](const ::kv::TransportConfig&, std::shared_ptr<::kv::TransProvider>& provider) {
                provider = std::make_shared<adapter::StubTransProvider>(backend);
                return ::kv::Status::OK();
            };
        client = ::kv::CreateKvClient({}, factory);
        ASSERT_NE(client, nullptr);
        ASSERT_TRUE(client->Init(config).ok());

        const ::kv::MemoryRegion region{::kv::MemoryType::HOST,
                                        reinterpret_cast<std::uint64_t>(buffer), sizeof(buffer), -1,
                                        -1};
        ASSERT_TRUE(client->RegisterRegions({region}, registered).ok());
        ASSERT_EQ(registered.size(), 1u);
    }

    void TearDown() override
    {
        if (client == nullptr) { return; }
        client->UnregisterRegions({registered.front().handle});
        client->Shutdown();
    }

    ::kv::KVBuffer Entry(const io::Key& key, std::uint64_t size)
    {
        ::kv::KVBuffer entry;
        entry.key = ::kv::CacheKey::FromBytes(ToProductionKey(key));
        entry.buffer.region = ::kv::MemoryRegion{
            ::kv::MemoryType::HOST, reinterpret_cast<std::uint64_t>(buffer), size, -1, -1};
        entry.buffer.handle = registered.front().handle;
        return entry;
    }

    ::kv::TaskResult Run(const std::function<::kv::Status(::kv::TaskId&)>& submit)
    {
        ::kv::TaskId task{};
        ::kv::TaskResult result;
        EXPECT_TRUE(submit(task).ok());
        EXPECT_TRUE(client->Wait(task, 5000, result).ok());
        return result;
    }
};

TEST_F(DataPlaneSmokeTest, StoreLoadQueryDelete)
{
    const auto key = io::MakeKey(1);
    std::memset(buffer, 0xAB, 512);

    const auto stored =
        Run([&](::kv::TaskId& task) { return client->StoreAsync({Entry(key, 512)}, task); });
    EXPECT_TRUE(stored.status.ok());
    const auto& requests = backend->Store().Requests();
    ASSERT_EQ(requests.size(), 1u);
    EXPECT_EQ(requests.back().node, 1u);
    EXPECT_EQ(requests.back().namespaceId, kNamespaceId);
    EXPECT_EQ(requests.back().key, key);
    // The client may pack a single key as a batch entry.
    const auto opcode = requests.back().opcode;
    EXPECT_TRUE(opcode == io::Opcode::kStore || opcode == io::Opcode::kBatchStore);

    std::memset(buffer, 0, 512);
    const auto loaded =
        Run([&](::kv::TaskId& task) { return client->LoadAsync({Entry(key, 512)}, task); });
    EXPECT_TRUE(loaded.status.ok());
    EXPECT_EQ(static_cast<unsigned char>(buffer[0]), 0xAB);

    const auto queried = Run([&](::kv::TaskId& task) {
        return client->QueryAsync({::kv::CacheKey::FromBytes(ToProductionKey(key))}, task);
    });
    ASSERT_TRUE(queried.queryResult.has_value());
    ASSERT_EQ(queried.queryResult->exists.size(), 1u);
    EXPECT_EQ(queried.queryResult->exists[0], 1);

    const auto deleted = Run([&](::kv::TaskId& task) {
        return client->DeleteAsync({::kv::CacheKey::FromBytes(ToProductionKey(key))}, task);
    });
    EXPECT_TRUE(deleted.status.ok());
    EXPECT_EQ(backend->Store().CountForNode(1), 0u);
}

TEST_F(DataPlaneSmokeTest, PreloadedContentIsReadable)
{
    const auto key = io::MakeKey(2);
    const auto value = io::MakeValue(key, 512);
    backend->MutableStore().Put(1, kNamespaceId, key, value);

    std::memset(buffer, 0, 512);
    const auto loaded =
        Run([&](::kv::TaskId& task) { return client->LoadAsync({Entry(key, 512)}, task); });
    EXPECT_TRUE(loaded.status.ok());
    EXPECT_EQ(std::memcmp(buffer, value.data(), value.size()), 0);
}

TEST_F(DataPlaneSmokeTest, MissingKeyIsReportedByTheClient)
{
    const auto key = io::MakeKey(3);
    std::memset(buffer, 0, 512);
    ::kv::TaskId task{};
    ::kv::TaskResult result;
    ASSERT_TRUE(client->LoadAsync({Entry(key, 512)}, task).ok());
    // A miss is a data result, so the wait itself must not time out or lose the
    // task; only the entry status reports the miss.
    const auto waited = client->Wait(task, 5000, result);
    EXPECT_NE(waited.code, ::kv::StatusCode::TIMEOUT);
    EXPECT_NE(waited.code, ::kv::StatusCode::TASK_NOT_FOUND);
    ASSERT_EQ(result.entryStatus.size(), 1u);
    EXPECT_FALSE(result.entryStatus.front().ok());
    EXPECT_EQ(backend->Store().Requests().back().matched, 0u);
}

// The same node over several channels: every channel is a connection of its
// own, and any of them serves a request.
class MultiChannelSmokeTest : public DataPlaneSmokeTest {
protected:
    MultiChannelSmokeTest() { qpNum = 2; }
};

TEST_F(MultiChannelSmokeTest, EveryChannelOfTheNodeServesRequests)
{
    for (std::uint32_t index = 0; index < 8; ++index) {
        const auto key = io::MakeKey(100 + index);
        std::memset(buffer, 0xAB, 512);
        const auto stored =
            Run([&](::kv::TaskId& task) { return client->StoreAsync({Entry(key, 512)}, task); });
        EXPECT_TRUE(stored.status.ok());

        std::memset(buffer, 0, 512);
        const auto loaded =
            Run([&](::kv::TaskId& task) { return client->LoadAsync({Entry(key, 512)}, task); });
        EXPECT_TRUE(loaded.status.ok());
        EXPECT_EQ(static_cast<unsigned char>(buffer[0]), 0xAB);
    }
    EXPECT_EQ(backend->Store().CountForNode(1), 8u);
    for (const auto& request : backend->Store().Requests()) { EXPECT_EQ(request.node, 1u); }
}

// One key on the single key path instead of the batch path.
class SingleKeySmokeTest : public DataPlaneSmokeTest {
protected:
    SingleKeySmokeTest() { batchIoForSingleKey = false; }
};

TEST_F(SingleKeySmokeTest, OneKeyTravelsAsASingleKeyRequest)
{
    const auto key = io::MakeKey(200);
    std::memset(buffer, 0xAB, 512);
    const auto stored =
        Run([&](::kv::TaskId& task) { return client->StoreAsync({Entry(key, 512)}, task); });
    EXPECT_TRUE(stored.status.ok());
    ASSERT_EQ(backend->Store().Requests().size(), 1u);
    EXPECT_EQ(backend->Store().Requests().back().opcode, io::Opcode::kStore);

    std::memset(buffer, 0, 512);
    const auto loaded =
        Run([&](::kv::TaskId& task) { return client->LoadAsync({Entry(key, 512)}, task); });
    EXPECT_TRUE(loaded.status.ok());
    EXPECT_EQ(static_cast<unsigned char>(buffer[0]), 0xAB);
    EXPECT_EQ(backend->Store().Requests().back().opcode, io::Opcode::kRetrieve);
}

}  // namespace
