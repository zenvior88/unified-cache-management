// Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
// SPDX-License-Identifier: MIT

#include <array>
#include <chrono>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>
#include "kv_client.h"

namespace {
using kv::StatusCode;
constexpr char kNamespace[] = "rxe-test";
constexpr size_t kBytes = 4096;
using Block = std::array<std::byte, kBytes>;
using Batch = std::array<Block, 4>;

kv::KvClientConfig Configure(const std::string& ip, const std::string& gid,
                             const std::string& source, const std::string& value)
{
    kv::KvClientConfig config;
    config.attrs = {
        {"provider.type",                  "cpu_roce"                    },
        {"node.type",                      "M800"                        },
        {"srcIpConfig",                    ip + ",0,master," + gid + ",1"},
        {"qp.num",                         "1"                           },
        {"io.prepare.cores.per.send.core", "1"                           },
        {"sge.group.capacity",             "32"                          },
        {"batch.io.num",                   "4"                           },
        {"max.inflight.wqe",               "32"                          },
        {"keepalive.timeout.s",            "0"                           },
        {"rdma.timeout.ms",                "5000"                        },
        {"io.send.timeout.ms",             "10000"                       },
        {"reconnection.interval.s",        "1"                           }
    };
    if (source == "--view") {
        config.attrs["view.file"] = value;
    } else {
        auto& node = config.transportConfigs.emplace_back();
        node.nodeId = 1;
        node.attrs["kvns"] = kNamespace;
        auto& endpoint = node.endpoints.emplace_back();
        endpoint.ip = source;
        endpoint.port = std::stoul(value);
    }
    return config;
}

void Require(bool ok, const std::string& message)
{
    if (!ok) throw std::runtime_error(message);
}

void Check(const kv::Status& status, const char* operation, StatusCode expected = StatusCode::OK)
{
    if (status.code != expected)
        throw std::runtime_error(std::string(operation) +
                                 " status=" + std::to_string(static_cast<int>(status.code)) + " " +
                                 status.message);
}

void Exercise(const kv::KvClientConfig& config, bool recover)
{
    // Keep registered storage alive until the client has released all work.
    Batch data{}, received{};
    auto client = kv::CreateKvClient();
    Check(client->Init(config), "Init");
    std::vector<kv::RegisteredMemory> regions;
    auto region = [](Batch& batch) {
        return kv::MemoryRegion{kv::MemoryType::HOST, reinterpret_cast<uintptr_t>(batch.data()),
                                sizeof(batch)};
    };
    Check(client->RegisterRegions({region(data), region(received)}, regions), "Register");
    std::vector<kv::CacheKey> keys;
    std::vector<kv::KVBuffer> stores, loads;
    for (size_t i = 0; i < data.size(); ++i) {
        kv::BinaryKey key{};
        key.back() = std::byte(i + 1);
        keys.push_back(kv::CacheKey::FromBytes(key));
        for (size_t j = 0; j < kBytes; ++j) data[i][j] = std::byte((i + 1) * 31 + j + j / 256);
        auto slice = [&](const kv::RegisteredMemory& registration) {
            kv::KVBuffer entry;
            entry.key = keys.back();
            entry.buffer = {registration.region, registration.handle};
            entry.buffer.region.addr += i * kBytes;
            entry.buffer.region.size = kBytes;
            entry.offset = 16;
            return entry;
        };
        stores.push_back(slice(regions.at(0)));
        loads.push_back(slice(regions.at(1)));
    }

    kv::TaskId task{};
    auto complete = [&](const char* op, const kv::Status& submitted,
                        StatusCode expected = StatusCode::OK) {
        Check(submitted, op);
        kv::TaskResult result;
        Check(client->Wait(task, 15000, result), op, expected);
        Check(result.status, op, expected);
        return result;
    };
    auto query = [&](const std::vector<uint8_t>& bitmap, size_t prefix) {
        auto result = complete("Query", client->QueryAsync(kNamespace, keys, task));
        Require(result.queryResult && result.queryResult->exists == bitmap &&
                    result.queryResult->matchedKeyCount == prefix,
                "Unexpected query result");
    };

    const auto start = std::chrono::steady_clock::now();
    auto store = complete("Store", client->StoreAsync(kNamespace, stores, task),
                          recover ? StatusCode::PARTIAL_FAILED : StatusCode::OK);
    if (recover) {
        Require(store.entryStatus.size() == keys.size() &&
                    std::chrono::steady_clock::now() - start >= std::chrono::seconds(1),
                "Expected a lost Store completion");
        for (const auto& status : store.entryStatus)
            Check(status, "Store timeout", StatusCode::CONNECTION_ERROR);
    }
    // Read back the original write without replaying it after reconnect.
    query({1, 1, 1, 1}, 4);
    complete("Load", client->LoadAsync(kNamespace, loads, task));
    Require(data == received, "Round-trip mismatch");

    complete("Delete", client->DeleteAsync(kNamespace, {keys[1], keys[3]}, task));
    received = {};
    auto mixed =
        complete("Load", client->LoadAsync(kNamespace, loads, task), StatusCode::PARTIAL_FAILED);
    Require(mixed.entryStatus.size() == keys.size(), "Missing Load results");
    for (size_t i = 0; i < keys.size(); ++i) {
        Check(mixed.entryStatus[i], "Mixed Load",
              i % 2 ? StatusCode::ENTRY_KEY_NOT_FOUND : StatusCode::OK);
        Require(received[i] == (i % 2 ? Block{} : data[i]), "Mixed Load data mismatch");
    }
    // Exercise send queue reuse past its 128 slots.
    for (int i = 0; i < 128; ++i) query({1, 0, 1, 0}, 1);
    complete("Delete", client->DeleteAsync(kNamespace, {keys[0], keys[2]}, task));
    query({0, 0, 0, 0}, 0);
    Check(client->UnregisterRegions(regions), "Unregister");
    Check(client->Shutdown(), "Shutdown");
}
}  // namespace

int main(int argc, char** argv)
{
    if (argc != 5 && !(argc == 6 && std::string_view(argv[5]) == "--recover")) return 2;
    try {
        Exercise(Configure(argv[1], argv[2], argv[3], argv[4]), argc == 6);
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "RoCE IO failed: " << e.what() << std::endl;
        return 1;
    }
}
