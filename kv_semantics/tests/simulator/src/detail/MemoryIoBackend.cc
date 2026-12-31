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

#include "detail/MemoryIoBackend.h"
#include <algorithm>
#include <stdexcept>
#include <thread>
#include <utility>

namespace sim::io {
namespace {

// The client memory one request refers to, resolved before the backend takes
// its lock. A resolver may take a lock of its own, so it must never run under
// the lock of the backend.
RequestBuffers ResolveBuffers(const IoRequest& request, const Sqe& sqe)
{
    RequestBuffers buffers;
    switch (sqe.opcode) {
        case Opcode::kStore:
        case Opcode::kRetrieve:
            // Single entry requests carry the payload address in the request. A
            // caller that resolves addresses wins over the flat data pointer.
            if (request.resolve && sqe.bufferAddress != 0) {
                buffers.capacity = sqe.bufferLength;
                buffers.payload = request.resolve(sqe.bufferAddress, sqe.bufferLength);
            } else {
                buffers.capacity = request.dataCapacity;
                buffers.payload = request.data;
            }
            break;
        case Opcode::kBatchStore:
        case Opcode::kBatchRetrieve:
            if (!request.resolve) {
                throw InvalidField("batch request without an address resolver");
            }
            buffers.entries.reserve(sqe.entries.size());
            for (const auto& entry : sqe.entries) {
                buffers.entries.push_back(
                    {request.resolve(entry.bufferAddress, entry.length), entry.length});
            }
            break;
        default: break;
    }
    return buffers;
}

}  // namespace

MemoryIoBackend::MemoryIoBackend(NodeTable nodes)
    : MemoryIoBackend(std::move(nodes), std::make_unique<MemoryIoStore>())
{
}

MemoryIoBackend::MemoryIoBackend(NodeTable nodes, std::unique_ptr<IoStore> store)
    : nodes_(std::move(nodes)), store_(std::move(store))
{
    if (!store_) { throw std::invalid_argument("a device needs a store"); }
}

Handle MemoryIoBackend::Connect(const Endpoint& endpoint)
{
    std::lock_guard lock(mutex_);
    const auto it = nodes_.find(EndpointKey(endpoint));
    if (it == nodes_.end()) {
        throw std::invalid_argument("unknown endpoint " + EndpointKey(endpoint));
    }
    const Handle handle = nextHandle_++;
    connections_[handle] = Connection{it->second, true};
    return handle;
}

void MemoryIoBackend::Disconnect(const HandleList& handles)
{
    std::lock_guard lock(mutex_);
    for (const auto handle : handles) {
        const auto it = connections_.find(handle);
        if (it != connections_.end()) { it->second.alive = false; }
    }
}

void MemoryIoBackend::SetDropCompletions(bool drop)
{
    std::lock_guard lock(mutex_);
    dropCompletions_ = drop;
}

void MemoryIoBackend::SetDelay(std::chrono::milliseconds delay)
{
    std::lock_guard lock(mutex_);
    delay_ = delay;
}

void MemoryIoBackend::SetMembershipPolicy(MembershipPolicy policy)
{
    std::lock_guard lock(mutex_);
    policy_ = policy;
}

void MemoryIoBackend::SetBusy(bool busy)
{
    std::lock_guard lock(mutex_);
    busy_ = busy;
}

void MemoryIoBackend::SetNodeLinkFailure(std::uint32_t node, bool failed)
{
    std::lock_guard lock(mutex_);
    if (failed) {
        linkFailures_.insert(node);
    } else {
        linkFailures_.erase(node);
    }
}

void MemoryIoBackend::RefreshServing(std::uint32_t namespaceId)
{
    const auto entry = memberCounts_.find(namespaceId);
    if (entry == memberCounts_.end() || entry->second.empty()) {
        members_.erase(namespaceId);
        return;
    }
    NodeSet serving;
    for (const auto& [node, owners] : entry->second) {
        if (owners > 0) { serving.insert(node); }
    }
    members_[namespaceId] = std::move(serving);
}

void MemoryIoBackend::AddMembers(std::uint32_t namespaceId, const NodeSet& nodes)
{
    std::lock_guard lock(mutex_);
    // Owners are counted, so a node stays served while any owner contributes it.
    auto& counts = memberCounts_[namespaceId];
    for (const auto node : nodes) { ++counts[node]; }
    RefreshServing(namespaceId);
}

void MemoryIoBackend::RemoveMembers(std::uint32_t namespaceId, const NodeSet& nodes)
{
    std::lock_guard lock(mutex_);
    const auto entry = memberCounts_.find(namespaceId);
    if (entry == memberCounts_.end()) { return; }
    for (const auto node : nodes) {
        const auto count = entry->second.find(node);
        if (count == entry->second.end()) { continue; }
        if (--count->second <= 0) { entry->second.erase(count); }
    }
    RefreshServing(namespaceId);
}

void MemoryIoBackend::SetForcedEntryResult(Opcode opcode, std::uint8_t code)
{
    if (opcode != Opcode::kBatchStore && opcode != Opcode::kBatchRetrieve) {
        throw std::invalid_argument("forced entry results apply to batch opcodes only");
    }
    if (code > kBatchEntryNotIntegrity) {
        throw std::invalid_argument("an entry result must be one of the protocol codes");
    }
    std::lock_guard lock(mutex_);
    forcedEntryResults_[opcode] = code;
}

void MemoryIoBackend::ClearForcedEntryResults()
{
    std::lock_guard lock(mutex_);
    forcedEntryResults_.clear();
}

void MemoryIoBackend::AddNode(const std::string& endpoint, std::uint32_t nodeId)
{
    std::lock_guard lock(mutex_);
    nodes_[endpoint] = nodeId;
}

void MemoryIoBackend::SetServedNamespaces(const NodeSet& namespaces)
{
    std::lock_guard lock(mutex_);
    servedMode_ = true;
    served_ = namespaces;
}

ViolationList MemoryIoBackend::Violations() const
{
    std::lock_guard lock(mutex_);
    return violations_;
}

bool MemoryIoBackend::ResolveConnection(Handle handle, std::uint32_t& node) const
{
    const auto it = connections_.find(handle);
    if (it == connections_.end() || !it->second.alive) { return false; }
    node = it->second.node;
    return true;
}

bool MemoryIoBackend::ResolveNode(Handle handle, std::uint32_t& node) const
{
    std::lock_guard lock(mutex_);
    return ResolveConnection(handle, node);
}

std::optional<Cqe> MemoryIoBackend::Submit(const IoRequest& request)
{
    // Decoding and resolving happen before the lock is taken, and the delay
    // sleeps without it: nothing this backend calls back into may run under
    // its lock.
    const auto sqe = DecodeSqe(request.sqe, request.sqeDwords);
    return Execute(request.handle, sqe, ResolveBuffers(request, sqe));
}

std::optional<Cqe> MemoryIoBackend::Execute(Handle handle, const Sqe& sqe,
                                            const RequestBuffers& buffers)
{
    if (buffers.entries.size() != sqe.entries.size()) {
        throw InvalidField("batch buffer count mismatch");
    }

    for (std::size_t i = 0; i < sqe.entries.size(); ++i) {
        if (sqe.entries[i].length > buffers.entries[i].capacity) {
            throw InvalidField("batch buffer too small");
        }
    }
    if ((sqe.opcode == Opcode::kStore || sqe.opcode == Opcode::kRetrieve) && sqe.keys.empty()) {
        throw InvalidField("missing key");
    }

    std::chrono::milliseconds delay;
    {
        std::lock_guard lock(mutex_);
        delay = delay_;
    }
    if (delay.count() > 0) { std::this_thread::sleep_for(delay); }

    std::lock_guard lock(mutex_);
    std::uint32_t node = 0;
    if (!ResolveConnection(handle, node)) {
        throw std::runtime_error("request on a stale or unknown handle");
    }

    // A device that was told which namespaces it serves refuses every other
    // one; a device that was not is constrained only by the member sets its
    // owners declared. A keepalive names no namespace at all: it asks whether
    // the device is there, so it is never a routing mistake.
    const auto members = members_.find(sqe.namespaceId);
    const bool constrained = members != members_.end() && !members->second.empty();
    const bool foreign = sqe.opcode != Opcode::kKeepAlive &&
                         (servedMode_ ? served_.count(sqe.namespaceId) == 0
                                      : (constrained && members->second.count(node) == 0));
    if (foreign) {
        Key violatedKey{};
        if (!sqe.keys.empty()) {
            violatedKey = sqe.keys.front();
        } else if (!sqe.entries.empty()) {
            violatedKey = sqe.entries.front().key;
        }
        violations_.push_back(
            ViolationRecord{++sequence_, node, sqe.namespaceId, sqe.opcode, sqe.cid, violatedKey});
        if (policy_ == MembershipPolicy::kStrict) {
            Cqe refused;
            refused.cid = sqe.cid;
            // An application level refusal: the client must not treat it as a
            // link failure and fail over.
            refused.status = kStatusInvalidField;
            store_->Record(RequestRecord{sequence_, node, sqe.namespaceId, sqe.opcode, sqe.cid,
                                         violatedKey, sqe.bufferLength, refused.status, 0});
            if (dropCompletions_) { return std::nullopt; }
            return refused;
        }
    }

    Cqe cqe;
    cqe.cid = sqe.cid;
    cqe.status = kStatusOk;
    std::uint32_t matched = 0;

    if (busy_) {
        cqe.status = kStatusResourceBusy;
    } else if (linkFailures_.count(node) != 0) {
        cqe.status = kStatusInternalError;
    } else
        switch (sqe.opcode) {
            case Opcode::kStore: {
                const auto& key = sqe.keys.front();
                if (buffers.payload == nullptr || sqe.bufferLength > buffers.capacity) {
                    cqe.status = kStatusCheckResultBuffer;
                    break;
                }
                matched = store_->Contains(node, sqe.namespaceId, key) ? 1U : 0U;
                switch (store_->PutAt(node, sqe.namespaceId, key, sqe.offset, buffers.payload,
                                      sqe.bufferLength)) {
                    case StoreResult::kOk: break;
                    case StoreResult::kTooLarge: cqe.status = kStatusOutOfCreateSize; break;
                    case StoreResult::kWriteFailed: cqe.status = kStatusWriteFault; break;
                    default: cqe.status = kStatusInternalError; break;
                }
                break;
            }
            case Opcode::kRetrieve: {
                const auto& key = sqe.keys.front();
                if (buffers.payload == nullptr) {
                    cqe.status = store_->Contains(node, sqe.namespaceId, key)
                                     ? kStatusCheckResultBuffer
                                     : kStatusKeyNotExist;
                    break;
                }
                switch (store_->GetAt(
                    node, sqe.namespaceId, key, sqe.offset,
                    std::min(static_cast<std::size_t>(sqe.bufferLength), buffers.capacity),
                    buffers.payload)) {
                    case StoreResult::kOk: matched = 1; break;
                    case StoreResult::kNotFound: cqe.status = kStatusKeyNotExist; break;
                    case StoreResult::kReadFailed: cqe.status = kStatusUnrecoveredReadError; break;
                    case StoreResult::kTooLarge: cqe.status = kStatusOutOfCreateSize; break;
                    default: cqe.status = kStatusInternalError; break;
                }
                break;
            }
            case Opcode::kDelete: {
                std::vector<bool> failed(sqe.keys.size(), false);
                bool anyFailed = false;
                for (std::size_t index = 0; index < sqe.keys.size(); ++index) {
                    const auto& key = sqe.keys[index];
                    if (store_->Contains(node, sqe.namespaceId, key)) { ++matched; }
                    if (store_->Erase(node, sqe.namespaceId, key) != StoreResult::kOk) {
                        failed[index] = true;
                        anyFailed = true;
                    }
                }
                if (anyFailed) {
                    cqe.status = kStatusCheckResultBuffer;
                    cqe.result = PackResultBits(failed);
                }
                break;
            }
            case Opcode::kExist: {
                std::vector<bool> present(sqe.keys.size(), false);
                for (std::size_t index = 0; index < sqe.keys.size(); ++index) {
                    if (!store_->Contains(node, sqe.namespaceId, sqe.keys[index])) {
                        if (!sqe.sc) { break; }
                        continue;
                    }
                    present[index] = true;
                    ++matched;
                }
                cqe.head[0] = matched;
                if (matched != sqe.keys.size()) {
                    cqe.status = kStatusCheckResultBuffer;
                    cqe.result = PackResultBits(present);
                }
                break;
            }
            case Opcode::kBatchStore: {
                Bytes results(sqe.entries.size(), kBatchEntryOk);
                for (std::size_t index = 0; index < sqe.entries.size(); ++index) {
                    const auto& entry = sqe.entries[index];
                    auto* buffer = buffers.entries[index].data;
                    if (buffer == nullptr) {
                        results[index] = kBatchEntryRetryNotAdvised;
                        continue;
                    }
                    switch (store_->PutAt(node, sqe.namespaceId, entry.key, entry.offset, buffer,
                                          entry.length)) {
                        case StoreResult::kOk: ++matched; break;
                        default: results[index] = kBatchEntryRetryNotAdvised; break;
                    }
                }
                if (std::any_of(results.begin(), results.end(),
                                [](std::uint8_t result) { return result != kBatchEntryOk; })) {
                    cqe.status = kStatusCheckResultBuffer;
                    cqe.result = PackResultNibbles(results);
                }
                break;
            }
            case Opcode::kBatchRetrieve: {
                Bytes results(sqe.entries.size(), kBatchEntryOk);
                for (std::size_t index = 0; index < sqe.entries.size(); ++index) {
                    const auto& entry = sqe.entries[index];
                    auto* buffer = buffers.entries[index].data;
                    if (buffer == nullptr) {
                        results[index] = kBatchEntryRetryNotAdvised;
                        continue;
                    }
                    switch (store_->GetAt(node, sqe.namespaceId, entry.key, entry.offset,
                                          entry.length, buffer)) {
                        case StoreResult::kOk: ++matched; break;
                        case StoreResult::kNotFound: results[index] = kBatchEntryKeyNotFound; break;
                        default: results[index] = kBatchEntryRetryNotAdvised; break;
                    }
                }
                if (std::any_of(results.begin(), results.end(),
                                [](std::uint8_t result) { return result != kBatchEntryOk; })) {
                    cqe.status = kStatusCheckResultBuffer;
                    cqe.result = PackResultNibbles(results);
                }
                break;
            }
            case Opcode::kKeepAlive: break;
            default: throw InvalidField("unsupported KV opcode");
        }

    const auto forced = forcedEntryResults_.find(sqe.opcode);
    // A forced result rewrites a completion that already succeeded, so it never
    // hides a busy answer, a link failure or a reported per key failure.
    if (forced != forcedEntryResults_.end() && !sqe.entries.empty() && cqe.status == kStatusOk) {
        cqe.status = kStatusCheckResultBuffer;
        cqe.result = PackResultNibbles(Bytes(sqe.entries.size(), forced->second));
    }

    Key recordedKey{};
    if (!sqe.keys.empty()) {
        recordedKey = sqe.keys.front();
    } else if (!sqe.entries.empty()) {
        recordedKey = sqe.entries.front().key;
    }
    KeyList requestKeys = sqe.keys;
    if (requestKeys.empty()) {
        for (const auto& entry : sqe.entries) { requestKeys.push_back(entry.key); }
    }
    store_->Record(RequestRecord{++sequence_, node, sqe.namespaceId, sqe.opcode, sqe.cid,
                                 recordedKey, sqe.bufferLength, cqe.status, matched,
                                 std::move(requestKeys)});
    if (dropCompletions_) { return std::nullopt; }
    return cqe;
}

}  // namespace sim::io
