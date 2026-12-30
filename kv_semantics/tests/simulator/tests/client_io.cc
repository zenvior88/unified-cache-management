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

#include "client_io.h"
#include <cstring>
#include <stdexcept>
#include <utility>
#include "adapter/SocketTransProvider.h"
#include "adapter/StubTransProvider.h"
#include "kv_client_impl.h"

namespace sim::tests {
kv::TransportConfig DeviceTransport(kv::NodeId id)
{
    kv::TransportConfig transport;
    transport.nodeId = id;
    transport.deviceId = -1;
    transport.qpNum = 1;
    transport.timeoutMs = 2000;
    transport.retry.taskTimeoutMs = 2000;
    transport.retry.attemptTimeoutMs = 500;
    transport.retry.busyRetryCount = 2;
    transport.retry.failoverRetryCount = 2;
    return transport;
}

namespace {
kv::Status SocketProvider(const kv::TransportConfig& transport,
                          std::shared_ptr<kv::TransProvider>& provider)
{
    provider = std::make_shared<adapter::SocketTransProvider>(transport.nodeId);
    return kv::Status::OK();
}

std::unique_ptr<kv::KvClient> CreateClient(const kv::KvClientConfig& config,
                                           kv::TransProviderFactory factory)
{
    auto client = kv::CreateKvClient({}, std::move(factory));
    if (!client) { throw std::runtime_error("client creation failed"); }
    const auto status = client->Init(config);
    if (!status.ok()) { throw std::runtime_error("client init failed: " + status.message); }
    return client;
}

kv::KvClientConfig EndpointConfig(const EndpointList& nodes)
{
    if (nodes.empty()) { throw std::invalid_argument("no serving nodes"); }
    kv::KvClientConfig config;
    for (const auto& node : nodes) {
        auto transport = DeviceTransport(node.nodeId);
        transport.endpoints.push_back({node.address, node.port, kv::Protocol::ROCE});
        config.transportConfigs.push_back(std::move(transport));
    }
    config.timeoutMs = 2000;
    config.defaultWaitTimeoutMs = 2000;
    return config;
}
}  // namespace

std::unique_ptr<kv::KvClient> CreateLiveViewClient(const kv::KvClientConfig& config)
{
    if (config.attrs.at("view.provider") != "m800") {
        throw std::invalid_argument("live IO requires the M800 view provider");
    }
    return CreateClient(config, SocketProvider);
}

std::unique_ptr<kv::KvClient> CreateNodeProcessClient(const EndpointList& nodes,
                                                      kv::InferenceEngine engine)
{
    auto config = EndpointConfig(nodes);
    config.keyResolution.engine = engine;
    return CreateClient(config, SocketProvider);
}

std::unique_ptr<kv::KvClient> CreateInProcessClient(const EndpointList& nodes,
                                                    io::BackendPtr storage)
{
    return CreateClient(
        EndpointConfig(nodes),
        [storage](const kv::TransportConfig&, std::shared_ptr<kv::TransProvider>& provider) {
            provider = std::make_shared<adapter::StubTransProvider>(storage);
            return kv::Status::OK();
        });
}

ClientIo::ClientIo(kv::KvClient& client) : client_(client)
{
    std::vector<kv::MemoryRegion> regions;
    for (auto& slot : slots_) {
        regions.push_back({kv::MemoryType::HOST, reinterpret_cast<std::uint64_t>(slot.data()),
                           slot.size(), -1, -1});
    }
    if (!client_.RegisterRegions(regions, registered_).ok()) {
        throw std::runtime_error("region registration failed");
    }
}

ClientIo::~ClientIo()
{
    std::vector<kv::MRHandle> handles;
    for (const auto& memory : registered_) { handles.push_back(memory.handle); }
    client_.UnregisterRegions(handles);
}

void ClientIo::ValidateLength(std::size_t length)
{
    if (length == 0 || length > kSlotSize || length % 512 != 0) {
        throw std::invalid_argument("length must be a non zero multiple of 512 within a slot");
    }
}

kv::KVBuffer ClientIo::Entry(const std::string& key, std::size_t slot, std::uint64_t size)
{
    kv::KVBuffer entry;
    entry.key = kv::CacheKey::FromString(key);
    entry.buffer.region = kv::MemoryRegion{
        kv::MemoryType::HOST, reinterpret_cast<std::uint64_t>(slots_[slot].data()), size, -1, -1};
    entry.buffer.handle = registered_[slot].handle;
    return entry;
}

IoResult ClientIo::Submit(const std::function<kv::Status(kv::TaskId&)>& submit)
{
    IoResult result;
    kv::TaskId task{};
    const auto submitted = submit(task);
    if (!submitted.ok()) {
        result.status = submitted;
        return result;
    }
    kv::TaskResult completed;
    result.status = client_.Wait(task, 5000, completed);
    result.entries = std::move(completed.entryStatus);
    result.query = std::move(completed.queryResult);
    return result;
}

kv::KVBuffer ClientIo::WriteEntry(const std::string& key, const io::Bytes& value, std::size_t slot)
{
    ValidateLength(value.size());
    std::memcpy(slots_.at(slot).data(), value.data(), value.size());
    return Entry(key, slot, value.size());
}

IoResult ClientIo::Put(const std::string& ns, const std::string& key, const io::Bytes& value)
{
    return PutBatch(ns, StringKeys{key}, ValueList{value});
}

IoResult ClientIo::PutBatch(const std::string& ns, const StringKeys& keys, const ValueList& values)
{
    if (keys.size() != values.size() || keys.size() > kSlotCount) {
        throw std::invalid_argument("batch needs one value per key and fits the slots");
    }
    std::vector<kv::KVBuffer> entries;
    for (std::size_t index = 0; index < keys.size(); ++index) {
        entries.push_back(WriteEntry(keys[index], values[index], index));
    }
    kv::IoOptions options;
    options.kvns = ns;
    return Submit([&](kv::TaskId& task) { return client_.StoreAsync(entries, task, options); });
}

IoResult ClientIo::Get(const std::string& ns, const std::string& key, std::size_t size,
                       io::Bytes& value)
{
    ValueList values;
    const auto result = GetBatch(ns, StringKeys{key}, size, values);
    if (!values.empty()) { value = std::move(values.front()); }
    return result;
}

IoResult ClientIo::GetBatch(const std::string& ns, const StringKeys& keys, std::size_t size,
                            ValueList& values)
{
    if (keys.size() > kSlotCount) { throw std::invalid_argument("batch does not fit the slots"); }
    ValidateLength(size);
    std::vector<kv::KVBuffer> entries;
    values.clear();
    for (std::size_t index = 0; index < keys.size(); ++index) {
        std::memset(slots_[index].data(), 0, kSlotSize);
        entries.push_back(Entry(keys[index], index, size));
    }
    kv::IoOptions options;
    options.kvns = ns;
    const auto result =
        Submit([&](kv::TaskId& task) { return client_.LoadAsync(entries, task, options); });
    for (std::size_t index = 0; index < keys.size(); ++index) {
        values.emplace_back(slots_[index].data(), slots_[index].data() + size);
    }
    return result;
}

IoResult ClientIo::Exists(const std::string& ns, const std::string& key)
{
    const kv::CacheKey cacheKey = kv::CacheKey::FromString(key);
    kv::IoOptions options;
    options.kvns = ns;
    return Submit([&](kv::TaskId& task) { return client_.QueryAsync({cacheKey}, task, options); });
}

IoResult ClientIo::Erase(const std::string& ns, const std::string& key)
{
    const kv::CacheKey cacheKey = kv::CacheKey::FromString(key);
    kv::IoOptions options;
    options.kvns = ns;
    return Submit([&](kv::TaskId& task) { return client_.DeleteAsync({cacheKey}, task, options); });
}

}  // namespace sim::tests
