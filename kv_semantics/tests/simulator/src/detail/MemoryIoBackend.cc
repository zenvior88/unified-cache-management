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
struct RequestBuffers {
    // Store and Retrieve: the one buffer of the request.
    std::uint8_t* payload{};
    std::size_t capacity{};
    // The batch opcodes: one buffer per entry, in entry order.
    std::vector<std::uint8_t*> entries;
};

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
                throw std::invalid_argument("batch request without an address resolver");
            }
            buffers.entries.reserve(sqe.entries.size());
            for (const auto& entry : sqe.entries) {
                buffers.entries.push_back(request.resolve(entry.bufferAddress, entry.length));
            }
            break;
        default: break;
    }
    return buffers;
}

}  // namespace

MemoryIoBackend::MemoryIoBackend(NodeTable nodes) : nodes_(std::move(nodes)) {}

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
    if (code > 0xF) { throw std::invalid_argument("an entry result must fit a nibble"); }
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
    const auto buffers = ResolveBuffers(request, sqe);

    std::chrono::milliseconds delay;
    {
        std::lock_guard lock(mutex_);
        delay = delay_;
    }
    if (delay.count() > 0) { std::this_thread::sleep_for(delay); }

    std::lock_guard lock(mutex_);
    std::uint32_t node = 0;
    if (!ResolveConnection(request.handle, node)) {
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
            store_.Record(RequestRecord{sequence_, node, sqe.namespaceId, sqe.opcode, sqe.cid,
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
                    // The device cannot reach the memory the request wants to
                    // store. That is an application level error, not a link
                    // failure, and nothing may reach the store.
                    cqe.status = kStatusInvalidField;
                    break;
                }
                matched = store_.Contains(node, sqe.namespaceId, key) ? 1U : 0U;
                store_.Put(node, sqe.namespaceId, key,
                           Bytes(buffers.payload, buffers.payload + sqe.bufferLength));
                break;
            }
            case Opcode::kRetrieve: {
                Bytes value;
                if (!store_.Get(node, sqe.namespaceId, sqe.keys.front(), value)) {
                    // A single key retrieve has no per key result buffer, so a miss
                    // travels as the key-not-exist status.
                    cqe.status = kStatusKeyNotExist;
                    break;
                }
                if (buffers.payload == nullptr) {
                    // The entry exists and the device cannot hand it back.
                    cqe.status = kStatusInvalidField;
                    break;
                }
                matched = 1;
                const auto copied = std::min(
                    {value.size(), static_cast<std::size_t>(sqe.bufferLength), buffers.capacity});
                std::copy(value.begin(), value.begin() + static_cast<std::ptrdiff_t>(copied),
                          buffers.payload);
                break;
            }
            case Opcode::kDelete: {
                // Deleting an absent key succeeds, so a result bit only marks a
                // delete that failed. The stub never fails one, so the completion
                // stays successful and carries no result buffer.
                for (const auto& key : sqe.keys) {
                    if (store_.Contains(node, sqe.namespaceId, key)) {
                        store_.Erase(node, sqe.namespaceId, key);
                        ++matched;
                    }
                }
                break;
            }
            case Opcode::kExist: {
                // Without seek control the appliance stops at the first missing key
                // and reports how many leading keys exist.
                std::vector<bool> present(sqe.keys.size(), false);
                for (std::size_t index = 0; index < sqe.keys.size(); ++index) {
                    if (!store_.Contains(node, sqe.namespaceId, sqe.keys[index])) {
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
                    auto* buffer = buffers.entries[index];
                    if (buffer == nullptr) {
                        // Not a missing key and not something a retry fixes:
                        // the device cannot reach the memory of this entry.
                        results[index] = kBatchEntryRetryNotAdvised;
                        continue;
                    }
                    store_.Put(node, sqe.namespaceId, entry.key,
                               Bytes(buffer, buffer + entry.length));
                    ++matched;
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
                    Bytes value;
                    if (!store_.Get(node, sqe.namespaceId, entry.key, value)) {
                        results[index] = kBatchEntryKeyNotFound;
                        continue;
                    }
                    auto* buffer = buffers.entries[index];
                    if (buffer == nullptr) {
                        results[index] = kBatchEntryRetryNotAdvised;
                        continue;
                    }
                    const auto copied =
                        std::min(value.size(), static_cast<std::size_t>(entry.length));
                    std::copy(value.begin(), value.begin() + static_cast<std::ptrdiff_t>(copied),
                              buffer);
                    ++matched;
                }
                if (std::any_of(results.begin(), results.end(),
                                [](std::uint8_t result) { return result != kBatchEntryOk; })) {
                    cqe.status = kStatusCheckResultBuffer;
                    cqe.result = PackResultNibbles(results);
                }
                break;
            }
            case Opcode::kKeepAlive:
                // The probe reads and writes nothing, so a device that is there
                // completes it with a plain success and no result buffer. The
                // faults above still apply: finding out whether the device
                // answers is what a probe is for.
                break;
            default: throw std::invalid_argument("unsupported KV opcode");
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
    store_.Record(RequestRecord{++sequence_, node, sqe.namespaceId, sqe.opcode, sqe.cid,
                                recordedKey, sqe.bufferLength, cqe.status, matched,
                                std::move(requestKeys)});
    if (dropCompletions_) { return std::nullopt; }
    return cqe;
}

}  // namespace sim::io
