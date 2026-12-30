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

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <gtest/gtest.h>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <vector>
#include "IoData.h"
#include "detail/MemoryIoBackend.h"

namespace {
using namespace sim::io;

const Endpoint kFirstEndpoint{"127.20.1.11", 6810};
const Endpoint kSecondEndpoint{"127.20.1.12", 6810};

MemoryIoBackend::NodeTable TwoNodes()
{
    return {
        {EndpointKey(kFirstEndpoint),  1},
        {EndpointKey(kSecondEndpoint), 2}
    };
}

class FileStoreTest : public testing::Test {
protected:
    void SetUp() override
    {
        std::random_device seed;
        const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
        root = std::filesystem::temp_directory_path() /
               ("kv-io-file-store-" + std::to_string(seed()) + "-" + std::to_string(stamp));
        std::filesystem::remove_all(root);
        Open();
    }

    void TearDown() override
    {
        backend.reset();
        std::filesystem::remove_all(root);
    }

    void Open()
    {
        auto store = std::make_unique<FileIoStore>(root);
        files = store.get();
        backend = std::make_unique<MemoryIoBackend>(TwoNodes(), std::move(store));
        first = backend->Connect(kFirstEndpoint);
        second = backend->Connect(kSecondEndpoint);
    }

    Sqe Single(Opcode opcode, std::uint16_t cid, std::uint32_t namespaceId, const Key& key)
    {
        Sqe sqe;
        sqe.cid = cid;
        sqe.opcode = opcode;
        sqe.namespaceId = namespaceId;
        sqe.keys.push_back(key);
        return sqe;
    }

    std::optional<Cqe> Submit(Handle handle, const Sqe& sqe)
    {
        const auto encoded = EncodeSqe(sqe);
        const IoRequest request{
            handle, encoded.data(), encoded.size(), data.data(), data.size(), flag.data(), {}};
        return backend->Submit(request);
    }

    std::optional<Cqe> Store(Handle handle, std::uint16_t cid, std::uint32_t namespaceId,
                             const Key& key, const Bytes& value, std::uint32_t offset = 0)
    {
        data = value;
        auto sqe = Single(Opcode::kStore, cid, namespaceId, key);
        sqe.offset = offset;
        sqe.bufferLength = static_cast<std::uint32_t>(value.size());
        return Submit(handle, sqe);
    }

    std::optional<Cqe> Retrieve(Handle handle, std::uint16_t cid, std::uint32_t namespaceId,
                                const Key& key, std::size_t size, std::uint32_t offset = 0)
    {
        data.assign(size, 0xFF);
        auto sqe = Single(Opcode::kRetrieve, cid, namespaceId, key);
        sqe.offset = offset;
        sqe.bufferLength = static_cast<std::uint32_t>(size);
        return Submit(handle, sqe);
    }

    std::optional<Cqe> Erase(Handle handle, std::uint16_t cid, std::uint32_t namespaceId,
                             const Key& key)
    {
        Sqe sqe;
        sqe.cid = cid;
        sqe.opcode = Opcode::kDelete;
        sqe.namespaceId = namespaceId;
        sqe.keys.push_back(key);
        return Submit(handle, sqe);
    }

    std::filesystem::path NamespacePath(std::uint32_t node, std::uint32_t namespaceId) const
    {
        return root / ("node-" + std::to_string(node)) / std::to_string(namespaceId);
    }

    std::filesystem::path root;
    FileIoStore* files{};
    std::unique_ptr<MemoryIoBackend> backend;
    Handle first{};
    Handle second{};
    Bytes data;
    std::vector<std::uint32_t> flag = std::vector<std::uint32_t>(kCqeDwords + 2, 0);
};

TEST_F(FileStoreTest, RoundTripThroughTheFileStore)
{
    const auto key = MakeKey(1);
    const auto value = MakeValue(key, 512);

    const auto stored = Store(first, 1, 7, key, value);
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(stored->status, kStatusOk);

    const auto loaded = Retrieve(first, 2, 7, key, 512);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(loaded->status, kStatusOk);
    EXPECT_EQ(data, value);
    EXPECT_EQ(std::filesystem::file_size(files->ObjectPath(1, 7, key)), 512u);
}

TEST_F(FileStoreTest, PreloadedContentIsVisible)
{
    const auto key = MakeKey(8);
    const auto value = MakeValue(key, 512);
    backend->MutableStore().Put(1, 7, key, value);

    Bytes preloaded;
    ASSERT_EQ(backend->Store().Get(1, 7, key, preloaded), StoreResult::kOk);
    EXPECT_EQ(preloaded, value);

    const auto loaded = Retrieve(first, 1, 7, key, 512);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(loaded->status, kStatusOk);
    EXPECT_EQ(data, value);
}

TEST_F(FileStoreTest, ObjectsArePerNodeAndNamespace)
{
    const auto key = MakeKey(2);
    const auto value = MakeValue(key, 512);

    ASSERT_TRUE(Store(first, 1, 7, key, value).has_value());
    ASSERT_TRUE(Store(first, 2, 9, key, value).has_value());
    ASSERT_TRUE(Store(second, 3, 7, key, value).has_value());

    EXPECT_TRUE(std::filesystem::exists(NamespacePath(1, 7)));
    EXPECT_TRUE(std::filesystem::exists(NamespacePath(1, 9)));
    EXPECT_TRUE(std::filesystem::exists(NamespacePath(2, 7)));
    EXPECT_EQ(backend->Store().CountForNode(1), 2u);
    EXPECT_EQ(backend->Store().CountForNode(2), 1u);
}

TEST_F(FileStoreTest, NamespacesDoNotShareAnObject)
{
    const auto key = MakeKey(3);
    const auto firstValue = MakeValue(key, 512);
    const auto secondValue = MakeValue(MakeKey(4), 512);

    ASSERT_TRUE(Store(first, 1, 7, key, firstValue).has_value());
    ASSERT_TRUE(Store(first, 2, 9, key, secondValue).has_value());

    ASSERT_TRUE(Retrieve(first, 3, 7, key, 512).has_value());
    EXPECT_EQ(data, firstValue);
    ASSERT_TRUE(Retrieve(first, 4, 9, key, 512).has_value());
    EXPECT_EQ(data, secondValue);

    ASSERT_TRUE(Erase(first, 5, 7, key).has_value());
    const auto gone = Retrieve(first, 6, 7, key, 512);
    ASSERT_TRUE(gone.has_value());
    EXPECT_EQ(gone->status, kStatusKeyNotExist);
    ASSERT_TRUE(Retrieve(first, 7, 9, key, 512).has_value());
    EXPECT_EQ(data, secondValue);
}

TEST_F(FileStoreTest, OffsetWriteLeavesTheGapUntouched)
{
    const auto key = MakeKey(5);
    const auto value = MakeValue(key, 512);
    const std::uint32_t offset = 1024 * 1024;

    const auto stored = Store(first, 1, 7, key, value, offset);
    ASSERT_TRUE(stored.has_value());
    EXPECT_EQ(stored->status, kStatusOk);

    const auto head = Retrieve(first, 2, 7, key, 512);
    ASSERT_TRUE(head.has_value());
    EXPECT_EQ(head->status, kStatusOk);
    EXPECT_EQ(data, Bytes(512, 0));

    const auto tail = Retrieve(first, 3, 7, key, 512, offset);
    ASSERT_TRUE(tail.has_value());
    EXPECT_EQ(tail->status, kStatusOk);
    EXPECT_EQ(data, value);

    EXPECT_EQ(std::filesystem::file_size(files->ObjectPath(1, 7, key)),
              static_cast<std::uintmax_t>(offset) + 512);
}

TEST_F(FileStoreTest, ObjectsOutliveTheDevice)
{
    const auto key = MakeKey(6);
    const auto value = MakeValue(key, 512);
    ASSERT_TRUE(Store(first, 1, 7, key, value).has_value());

    backend.reset();
    Open();

    const auto loaded = Retrieve(first, 2, 7, key, 512);
    ASSERT_TRUE(loaded.has_value());
    EXPECT_EQ(loaded->status, kStatusOk);
    EXPECT_EQ(data, value);
}

TEST_F(FileStoreTest, DeleteRemovesTheObject)
{
    const auto key = MakeKey(7);
    ASSERT_TRUE(Store(first, 1, 7, key, MakeValue(key, 512)).has_value());
    EXPECT_EQ(backend->Store().CountForNode(1), 1u);

    ASSERT_TRUE(Erase(first, 2, 7, key).has_value());
    EXPECT_EQ(backend->Store().CountForNode(1), 0u);
    EXPECT_FALSE(std::filesystem::exists(files->ObjectPath(1, 7, key)));
}

}  // namespace
