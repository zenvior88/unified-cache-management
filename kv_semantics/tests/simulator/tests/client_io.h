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

#include <array>
#include <functional>
#include <memory>
#include <optional>
#include <vector>
#include "IoBackend.h"
#include "KVNode.h"
#include "kv_client.h"

namespace sim::tests {

// The three ways a test gets a production client. Every storage enclosure takes
// its view from Ceph, so that is not what tells these apart: what differs is
// who hands the client its endpoints and namespace membership, and which
// transport carries the requests.
kv::TransportConfig DeviceTransport(kv::NodeId id);
// Endpoints and membership come from the view provider named in the config,
// never from the test. The requests still travel over the socket transport to
// the data-plane process of every node the view names.
std::unique_ptr<kv::KvClient> CreateLiveViewClient(const kv::KvClientConfig& config);
// A static endpoint list, over the socket transport to the node processes.
std::unique_ptr<kv::KvClient> CreateNodeProcessClient(
    const EndpointList& nodes, kv::InferenceEngine engine = kv::InferenceEngine::GENERIC);
// A static endpoint list, through the stub provider to the in-process device.
std::unique_ptr<kv::KvClient> CreateInProcessClient(const EndpointList& nodes,
                                                    io::BackendPtr storage);

using StringKeys = std::vector<std::string>;
using ValueList = std::vector<io::Bytes>;

// Outcome of one data-plane operation: the task status plus the per entry
// results the client reports.
struct IoResult {
    kv::Status status;
    std::vector<kv::Status> entries;
    std::optional<kv::QueryResult> query;

    bool ok() const { return status.ok(); }
};

// Test-owned registered buffers and synchronous helpers. The caller owns the
// client and must keep it alive until these buffers have been unregistered.
class ClientIo {
public:
    explicit ClientIo(kv::KvClient& client);
    ~ClientIo();
    ClientIo(const ClientIo&) = delete;
    ClientIo& operator=(const ClientIo&) = delete;

    static constexpr std::size_t kSlotCount = 8;
    static constexpr std::size_t kSlotSize = 4096;

    // String keys let the production resolver use the request's namespace.
    // Binary keys instead use the configured transport-wide namespace ID.
    kv::KVBuffer WriteEntry(const std::string& key, const io::Bytes& value, std::size_t slot = 0);
    IoResult Put(const std::string& ns, const std::string& key, const io::Bytes& value);
    IoResult Get(const std::string& ns, const std::string& key, std::size_t size, io::Bytes& value);
    IoResult Exists(const std::string& ns, const std::string& key);
    IoResult Erase(const std::string& ns, const std::string& key);
    IoResult PutBatch(const std::string& ns, const StringKeys& keys, const ValueList& values);
    IoResult GetBatch(const std::string& ns, const StringKeys& keys, std::size_t size,
                      ValueList& values);

private:
    static void ValidateLength(std::size_t length);
    kv::KVBuffer Entry(const std::string& key, std::size_t slot, std::uint64_t size);
    IoResult Submit(const std::function<kv::Status(kv::TaskId&)>& submit);

    kv::KvClient& client_;
    alignas(512) std::array<std::array<std::uint8_t, kSlotSize>, kSlotCount> slots_;
    std::vector<kv::RegisteredMemory> registered_;
};

}  // namespace sim::tests
