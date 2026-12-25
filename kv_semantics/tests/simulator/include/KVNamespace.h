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

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <vector>
#include "detail/IoData.h"
#include "detail/MemoryIoBackend.h"
#include "kv_client.h"

namespace ucm::kv::simulator {

namespace prod = ::kv;

// A node process that serves a namespace: the node id the client routes to and
// the data endpoint the process answers on.
struct KVDataEndpoint {
    int nodeId{};
    std::string address;
    std::uint16_t port{6810};
};

// Outcome of one data-plane operation: the task status plus the per entry
// results the client reports.
struct IoResult {
    prod::Status status;
    std::vector<prod::Status> entries;
    std::optional<prod::QueryResult> query;

    bool ok() const { return status.ok(); }
};

// Where the requests of a namespace go.
enum class KVDataPath {
    // The shared in-process backend: fast unit and contract tests.
    kInProcess,
    // The data-plane process of every serving node, over a socket.
    kNodeProcess,
};

// A namespace on the data plane: its name, the id the client derives from that
// name, the nodes that serve it, and the IO entry point. The namespace does not
// store anything itself: the client routes each key to one serving node, and
// that node process applies it.
//
// One instance is one client. Its slots, its client and its serving set are
// guarded, so several threads may drive it and a Refresh may run while requests
// are in flight. Requests of one instance are serialized; parallel clients of
// the same namespace use several instances, which then race only on the storage
// side or on the node processes.
class KVNamespace {
public:
    static constexpr std::size_t kSlotCount = 8;
    static constexpr std::size_t kSlotSize = 4096;

    KVNamespace(std::string name, std::vector<KVDataEndpoint> serving,
                std::shared_ptr<io::MemoryIoBackend> storage);
    // The same namespace over the data-plane process of every serving node.
    KVNamespace(std::string name, std::vector<KVDataEndpoint> serving);
    ~KVNamespace();
    KVNamespace(const KVNamespace&) = delete;
    KVNamespace& operator=(const KVNamespace&) = delete;

    const std::string& Name() const { return name_; }
    std::uint32_t Id() const { return id_; }
    KVDataPath DataPath() const { return path_; }

    // Serving relation, not ownership: a node may serve several namespaces.
    std::vector<KVDataEndpoint> Serving() const;
    bool Serves(int nodeId) const;
    void AddServing(KVDataEndpoint node);
    void RemoveServing(int nodeId);

    IoResult Put(const io::Key& key, const std::vector<std::uint8_t>& value);
    IoResult Get(const io::Key& key, std::size_t size, std::vector<std::uint8_t>& value);
    IoResult Exists(const io::Key& key);
    IoResult Erase(const io::Key& key);
    // String keys take the client path that derives the namespace id from the name.
    IoResult ExistsText(const std::string& text);

    IoResult Put(const std::vector<io::Key>& keys,
                 const std::vector<std::vector<std::uint8_t>>& values);
    IoResult Get(const std::vector<io::Key>& keys, std::size_t size,
                 std::vector<std::vector<std::uint8_t>>& values);

    // Rebuilds the client after the serving set changed.
    void Refresh();

    // Requests that reached a node which does not serve this namespace.
    // Violations of this namespace only: the storage side is shared. A node
    // process records its own violations, which the node it belongs to reads
    // over its control channel, so this is the in-process path only.
    std::vector<io::ViolationRecord> Violations() const;

private:
    void Prepare();
    void Open();
    static void ValidateLength(std::size_t length);
    void Close();
    std::uint8_t* Slot(std::size_t index);
    prod::KVBuffer Entry(const io::Key& key, std::size_t slot, std::uint64_t size);
    IoResult Submit(const std::function<prod::Status(prod::TaskId&)>& submit);
    IoResult PutLocked(const std::vector<io::Key>& keys,
                       const std::vector<std::vector<std::uint8_t>>& values);
    IoResult GetLocked(const std::vector<io::Key>& keys, std::size_t size,
                       std::vector<std::vector<std::uint8_t>>& values);

    mutable std::mutex mutex_;
    std::string name_;
    std::uint32_t id_;
    std::vector<KVDataEndpoint> serving_;
    KVDataPath path_;
    std::shared_ptr<io::MemoryIoBackend> storage_;
    std::unique_ptr<prod::KvClient> client_;
    std::vector<prod::RegisteredMemory> registered_;
    std::vector<std::vector<std::uint8_t>> slotStorage_;
    std::vector<std::uint8_t*> slots_;
    std::set<std::uint32_t> applied_;
};

}  // namespace ucm::kv::simulator
