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

#pragma once

#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <vector>
#include "IoBackend.h"
#include "detail/IoStore.h"

namespace sim::io {

// Completion status that asks the client to read the per key result buffer.
inline constexpr std::uint16_t kStatusOk = 0;
inline constexpr std::uint16_t kStatusCheckResultBuffer = 0x732;
inline constexpr std::uint16_t kStatusInternalError = 0x006;
inline constexpr std::uint16_t kStatusInvalidField = 0x002;
inline constexpr std::uint16_t kStatusKeyNotExist = 0x701;
inline constexpr std::uint16_t kStatusResourceBusy = 0x731;

// How a request for a namespace that the receiving node does not serve is
// handled.
enum class MembershipPolicy {
    // Serve it and record a violation, so a routing mistake shows up as a
    // failed assertion instead of silently misplaced data.
    kPermissive,
    // Refuse it with an error completion and leave the store untouched.
    kStrict,
};

// A request that reached a node which does not serve its namespace.
struct ViolationRecord {
    std::uint64_t sequence{};
    std::uint32_t node{};
    std::uint32_t namespaceId{};
    Opcode opcode{};
    std::uint16_t cid{};
    Key key{};
};

// The nodes that serve a namespace, and the violations a device recorded.
using NodeSet = std::set<std::uint32_t>;
using ViolationList = std::vector<ViolationRecord>;

// Per namespace, the nodes every owner declared and how many owners declared
// each of them, so one owner never drops a node another one contributes.
using OwnerCounts = std::map<std::uint32_t, std::map<std::uint32_t, int>>;

// Per key result values. A batch entry reports one of these in four bits.
inline constexpr std::uint8_t kBatchEntryOk = 0x0;
inline constexpr std::uint8_t kBatchEntryRetryAdvised = 0x1;
inline constexpr std::uint8_t kBatchEntryRetryNotAdvised = 0x2;
inline constexpr std::uint8_t kBatchEntryKeyNotFound = 0x3;
inline constexpr std::uint8_t kBatchEntryDataNotExist = 0x4;

// In-memory backend for the data-plane stub. It resolves a node from the
// endpoint of its connection, keeps entries per node and namespace, and can
// drop or delay completions.
//
// One mutex serializes the state below, because the production client submits
// from several threads. Two rules keep it from deadlocking against the caller:
// the delay sleeps outside the lock, and the address resolver of a request is
// called before the lock is taken, never under it.
class MemoryIoBackend : public IoBackend {
public:
    // Maps "ip:port" to the node that serves it.
    using NodeTable = std::map<std::string, std::uint32_t>;

    explicit MemoryIoBackend(NodeTable nodes);

    Handle Connect(const Endpoint& endpoint) override;
    void Disconnect(const HandleList& handles) override;
    // The node a connection belongs to. Only a caller that wants to know which
    // node answered needs it, so it stays out of the IoBackend boundary.
    bool ResolveNode(Handle handle, std::uint32_t& node) const;
    std::optional<Cqe> Submit(const IoRequest& request) override;

    // Completions are suppressed while set, which the caller sees as a timeout.
    void SetDropCompletions(bool drop);
    void SetDelay(std::chrono::milliseconds delay);
    void SetMembershipPolicy(MembershipPolicy policy);

    // Faults the storage side reports without touching the store, so the client
    // can retry on the same channel or fail over to another one.
    void SetBusy(bool busy);
    void SetNodeLinkFailure(std::uint32_t node, bool failed);

    // Serving sets of the same namespace from different owners are unioned, so
    // one owner never drops the nodes another one contributes.
    void AddMembers(std::uint32_t namespaceId, const NodeSet& nodes);
    void RemoveMembers(std::uint32_t namespaceId, const NodeSet& nodes);
    // Forces the per key result of a batch opcode, so retry advice and per key
    // failures can be exercised.
    void SetForcedEntryResult(Opcode opcode, std::uint8_t code);
    void ClearForcedEntryResults();

    // Adds a data endpoint to the node table.
    void AddNode(const std::string& endpoint, std::uint32_t nodeId);

    // Declares the namespaces this device serves. A request for any other
    // namespace is then a violation, whatever the member sets say, which is
    // what a node process needs: it serves exactly what its control channel
    // declared. An empty set declares that it serves nothing; a device that
    // was never told is unconstrained.
    void SetServedNamespaces(const NodeSet& namespaces);
    // A snapshot of what the device observed, taken under the lock, so a reader
    // never races a request that is in flight.
    ViolationList Violations() const;

    // The store itself. Every request mutates it under the lock of this
    // backend, so a direct reader must not run while requests are in flight.
    const IoStore& Store() const { return store_; }
    // Direct access for preloading content without going through the protocol.
    IoStore& MutableStore() { return store_; }

private:
    struct Connection {
        std::uint32_t node{};
        bool alive{true};
    };

    // Rebuilds the effective serving set from the per node owner counts.
    void RefreshServing(std::uint32_t namespaceId);
    // The connection lookup Submit uses while it holds the lock.
    bool ResolveConnection(Handle handle, std::uint32_t& node) const;

    mutable std::mutex mutex_;
    NodeTable nodes_;
    OwnerCounts memberCounts_;
    std::map<std::uint32_t, NodeSet> members_;
    ViolationList violations_;
    MembershipPolicy policy_{MembershipPolicy::kPermissive};
    bool busy_{false};
    NodeSet linkFailures_;
    bool servedMode_{false};
    NodeSet served_;
    std::map<Opcode, std::uint8_t> forcedEntryResults_;
    std::map<Handle, Connection> connections_;
    Handle nextHandle_{1};
    IoStore store_;
    bool dropCompletions_{false};
    std::chrono::milliseconds delay_{0};
    std::uint64_t sequence_{0};
};

// A backend shared by several namespaces of one process.
using BackendPtr = std::shared_ptr<MemoryIoBackend>;

}  // namespace sim::io
