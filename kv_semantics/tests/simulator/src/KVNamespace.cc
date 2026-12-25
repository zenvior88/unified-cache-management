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

#include "KVNamespace.h"
#include <algorithm>
#include <cstring>
#include <set>
#include <stdexcept>
#include <utility>
#include "adapter/SocketTransProvider.h"
#include "adapter/StubTransProvider.h"
#include "kv_client_impl.h"

namespace ucm::kv::simulator {

KVNamespace::KVNamespace(std::string name, std::vector<KVDataEndpoint> serving,
                         std::shared_ptr<io::MemoryIoBackend> storage)
    : name_(std::move(name)),
      id_(io::NamespaceId(name_)),
      serving_(std::move(serving)),
      path_(KVDataPath::kInProcess),
      storage_(std::move(storage))
{
    Prepare();
}

KVNamespace::KVNamespace(std::string name, std::vector<KVDataEndpoint> serving)
    : name_(std::move(name)),
      id_(io::NamespaceId(name_)),
      serving_(std::move(serving)),
      path_(KVDataPath::kNodeProcess)
{
    Prepare();
}

KVNamespace::~KVNamespace()
{
    std::lock_guard lock(mutex_);
    Close();
}

void KVNamespace::Prepare()
{
    if (name_.empty()) { throw std::invalid_argument("namespace name must not be empty"); }
    if (serving_.empty()) { throw std::invalid_argument("namespace needs serving nodes"); }
    slotStorage_.reserve(kSlotCount);
    for (std::size_t index = 0; index < kSlotCount; ++index) {
        slotStorage_.emplace_back(kSlotSize + 511);
        const auto base = reinterpret_cast<std::uintptr_t>(slotStorage_.back().data());
        slots_.push_back(
            reinterpret_cast<std::uint8_t*>((base + 511) & ~static_cast<std::uintptr_t>(511)));
    }
    Open();
}

std::vector<KVDataEndpoint> KVNamespace::Serving() const
{
    std::lock_guard lock(mutex_);
    return serving_;
}

bool KVNamespace::Serves(int nodeId) const
{
    std::lock_guard lock(mutex_);
    return std::any_of(serving_.begin(), serving_.end(),
                       [nodeId](const KVDataEndpoint& node) { return node.nodeId == nodeId; });
}

void KVNamespace::AddServing(KVDataEndpoint node)
{
    std::lock_guard lock(mutex_);
    if (std::none_of(serving_.begin(), serving_.end(), [&node](const KVDataEndpoint& entry) {
            return entry.nodeId == node.nodeId;
        })) {
        serving_.push_back(std::move(node));
    }
}

void KVNamespace::RemoveServing(int nodeId)
{
    std::lock_guard lock(mutex_);
    serving_.erase(
        std::remove_if(serving_.begin(), serving_.end(),
                       [nodeId](const KVDataEndpoint& node) { return node.nodeId == nodeId; }),
        serving_.end());
}

void KVNamespace::Refresh()
{
    // The client and the slots go away here, so an operation that is in flight
    // on this instance finishes first.
    std::lock_guard lock(mutex_);
    Close();
    Open();
}

void KVNamespace::Open()
{
    if (path_ == KVDataPath::kInProcess) {
        // Project the serving relation onto the storage side, then build the
        // client that routes over exactly those nodes.
        std::set<std::uint32_t> nodes;
        for (const auto& node : serving_) {
            storage_->AddNode(node.address + ":" + std::to_string(node.port),
                              static_cast<std::uint32_t>(node.nodeId));
            nodes.insert(static_cast<std::uint32_t>(node.nodeId));
        }
        // Only this namespace's own contribution changes: nodes another owner
        // contributes for the same namespace stay in the serving set.
        std::set<std::uint32_t> stale;
        for (const auto node : applied_) {
            if (nodes.count(node) == 0) { stale.insert(node); }
        }
        if (!stale.empty()) { storage_->RemoveMembers(id_, stale); }
        storage_->AddMembers(id_, nodes);
        applied_ = nodes;
    }
    // On the node process path the serving relation lives in the node: its
    // process knows which namespaces it serves and records a violation for the
    // ones it does not.

    prod::KvClientConfig config;
    for (const auto& node : serving_) {
        prod::TransportConfig transport;
        transport.nodeId = node.nodeId;
        transport.deviceId = -1;
        transport.qpNum = 1;
        transport.timeoutMs = 2000;
        // The client takes its deadlines from the retry budget, not from
        // timeoutMs, so the budget has to be set explicitly.
        transport.retry.taskTimeoutMs = 2000;
        transport.retry.attemptTimeoutMs = 500;
        transport.retry.busyRetryCount = 2;
        transport.retry.failoverRetryCount = 2;
        transport.endpoints.push_back({node.address, node.port, prod::Protocol::ROCE});
        transport.attrs["kv_ns_id"] = std::to_string(id_);
        config.transportConfigs.push_back(transport);
    }
    config.timeoutMs = 2000;
    config.defaultWaitTimeoutMs = 2000;

    const prod::TransProviderFactory factory = [this](
                                                   const prod::TransportConfig& transport,
                                                   std::shared_ptr<prod::TransProvider>& provider) {
        if (path_ == KVDataPath::kNodeProcess) {
            provider = std::make_shared<adapter::SocketTransProvider>(
                static_cast<std::uint32_t>(transport.nodeId));
        } else {
            provider = std::make_shared<adapter::StubTransProvider>(storage_);
        }
        return prod::Status::OK();
    };
    client_ = prod::CreateKvClient({}, factory);
    if (client_ == nullptr || !client_->Init(config).ok()) {
        throw std::runtime_error("namespace client init failed: " + name_);
    }

    std::vector<prod::MemoryRegion> regions;
    for (const auto* slot : slots_) {
        regions.push_back(prod::MemoryRegion{
            prod::MemoryType::HOST, reinterpret_cast<std::uint64_t>(slot), kSlotSize, -1, -1});
    }
    if (!client_->RegisterRegions(regions, registered_).ok()) {
        throw std::runtime_error("region registration failed: " + name_);
    }
}

void KVNamespace::Close()
{
    // Give up this namespace's own contribution to the shared serving set, so a
    // destroyed namespace leaves no nodes behind.
    if (!applied_.empty()) {
        storage_->RemoveMembers(id_, applied_);
        applied_.clear();
    }
    if (client_ == nullptr) { return; }
    std::vector<prod::MRHandle> handles;
    for (const auto& memory : registered_) { handles.push_back(memory.handle); }
    client_->UnregisterRegions(handles);
    client_->Shutdown();
    client_.reset();
    registered_.clear();
}

void KVNamespace::ValidateLength(std::size_t length)
{
    if (length == 0 || length > kSlotSize || length % 512 != 0) {
        throw std::invalid_argument("length must be a non zero multiple of 512 within a slot");
    }
}

std::uint8_t* KVNamespace::Slot(std::size_t index)
{
    if (index >= slots_.size()) { throw std::out_of_range("slot index out of range"); }
    return slots_[index];
}

prod::KVBuffer KVNamespace::Entry(const io::Key& key, std::size_t slot, std::uint64_t size)
{
    prod::BinaryKey converted{};
    std::memcpy(converted.data(), key.data(), key.size());
    prod::KVBuffer entry;
    entry.key = prod::CacheKey::FromBytes(converted);
    entry.buffer.region = prod::MemoryRegion{
        prod::MemoryType::HOST, reinterpret_cast<std::uint64_t>(Slot(slot)), size, -1, -1};
    entry.buffer.handle = registered_[slot].handle;
    return entry;
}

IoResult KVNamespace::Submit(const std::function<prod::Status(prod::TaskId&)>& submit)
{
    IoResult result;
    prod::TaskId task{};
    const auto submitted = submit(task);
    if (!submitted.ok()) {
        result.status = submitted;
        return result;
    }
    prod::TaskResult completed;
    result.status = client_->Wait(task, 5000, completed);
    result.entries = std::move(completed.entryStatus);
    result.query = std::move(completed.queryResult);
    return result;
}

IoResult KVNamespace::Put(const std::vector<io::Key>& keys,
                          const std::vector<std::vector<std::uint8_t>>& values)
{
    std::lock_guard lock(mutex_);
    return PutLocked(keys, values);
}

IoResult KVNamespace::Put(const io::Key& key, const std::vector<std::uint8_t>& value)
{
    std::lock_guard lock(mutex_);
    return PutLocked(std::vector<io::Key>{key}, std::vector<std::vector<std::uint8_t>>{value});
}

IoResult KVNamespace::PutLocked(const std::vector<io::Key>& keys,
                                const std::vector<std::vector<std::uint8_t>>& values)
{
    if (keys.size() != values.size() || keys.size() > kSlotCount) {
        throw std::invalid_argument("batch needs one value per key and fits the slots");
    }
    std::vector<prod::KVBuffer> entries;
    for (std::size_t index = 0; index < keys.size(); ++index) {
        ValidateLength(values[index].size());
        std::memcpy(Slot(index), values[index].data(), values[index].size());
        entries.push_back(Entry(keys[index], index, values[index].size()));
    }
    return Submit([&](prod::TaskId& task) { return client_->StoreAsync(entries, task); });
}

IoResult KVNamespace::Get(const std::vector<io::Key>& keys, std::size_t size,
                          std::vector<std::vector<std::uint8_t>>& values)
{
    std::lock_guard lock(mutex_);
    return GetLocked(keys, size, values);
}

IoResult KVNamespace::Get(const io::Key& key, std::size_t size, std::vector<std::uint8_t>& value)
{
    std::lock_guard lock(mutex_);
    std::vector<std::vector<std::uint8_t>> values;
    const auto result = GetLocked(std::vector<io::Key>{key}, size, values);
    if (!values.empty()) { value = std::move(values.front()); }
    return result;
}

IoResult KVNamespace::GetLocked(const std::vector<io::Key>& keys, std::size_t size,
                                std::vector<std::vector<std::uint8_t>>& values)
{
    if (keys.size() > kSlotCount) { throw std::invalid_argument("batch does not fit the slots"); }
    ValidateLength(size);
    std::vector<prod::KVBuffer> entries;
    values.clear();
    for (std::size_t index = 0; index < keys.size(); ++index) {
        std::memset(Slot(index), 0, kSlotSize);
        entries.push_back(Entry(keys[index], index, size));
    }
    const auto result =
        Submit([&](prod::TaskId& task) { return client_->LoadAsync(entries, task); });
    for (std::size_t index = 0; index < keys.size(); ++index) {
        values.emplace_back(Slot(index), Slot(index) + size);
    }
    return result;
}

IoResult KVNamespace::Exists(const io::Key& key)
{
    std::lock_guard lock(mutex_);
    prod::BinaryKey converted{};
    std::memcpy(converted.data(), key.data(), key.size());
    const prod::CacheKey cacheKey = prod::CacheKey::FromBytes(converted);
    return Submit([&](prod::TaskId& task) { return client_->QueryAsync({cacheKey}, task); });
}

IoResult KVNamespace::Erase(const io::Key& key)
{
    std::lock_guard lock(mutex_);
    prod::BinaryKey converted{};
    std::memcpy(converted.data(), key.data(), key.size());
    const prod::CacheKey cacheKey = prod::CacheKey::FromBytes(converted);
    return Submit([&](prod::TaskId& task) { return client_->DeleteAsync({cacheKey}, task); });
}

IoResult KVNamespace::ExistsText(const std::string& text)
{
    std::lock_guard lock(mutex_);
    prod::IoOptions options;
    options.kvns = name_;
    const prod::CacheKey cacheKey = prod::CacheKey::FromString(text);
    return Submit(
        [&](prod::TaskId& task) { return client_->QueryAsync({cacheKey}, task, options); });
}

std::vector<io::ViolationRecord> KVNamespace::Violations() const
{
    if (path_ != KVDataPath::kInProcess) {
        throw std::logic_error(
            "a node process records its own violations: read them from the node");
    }
    std::lock_guard lock(mutex_);
    std::vector<io::ViolationRecord> own;
    for (const auto& violation : storage_->Violations()) {
        if (violation.namespaceId == id_) { own.push_back(violation); }
    }
    return own;
}

}  // namespace ucm::kv::simulator
