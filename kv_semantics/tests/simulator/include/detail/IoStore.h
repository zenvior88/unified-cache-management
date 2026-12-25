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
#include <map>
#include <tuple>
#include <vector>
#include "detail/IoWire.h"

namespace ucm::kv::simulator::io {

// One submitted request as the stub observed it.
struct RequestRecord {
    std::uint64_t sequence{};
    std::uint32_t node{};
    std::uint32_t namespaceId{};
    Opcode opcode{};
    std::uint16_t cid{};
    Key key{};
    std::uint32_t length{};
    std::uint16_t status{};
    // Keys of the request that were present before it ran.
    std::uint32_t matched{};
    // Every key the request carried, so batch grouping can be verified.
    std::vector<Key> keys;
};

// Storage of the data-plane stub. Entries are addressed by node, namespace and
// key, so the same key on another node or in another namespace never collides.
//
// The store holds plain containers and takes no lock of its own: the backend
// that owns it serializes every request through it. A reader that reaches the
// store directly, through MemoryIoBackend::Store(), must not run while
// requests are in flight.
class IoStore {
public:
    void Put(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
             std::vector<std::uint8_t> value);
    bool Get(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
             std::vector<std::uint8_t>& out) const;
    bool Erase(std::uint32_t node, std::uint32_t namespaceId, const Key& key);
    bool Contains(std::uint32_t node, std::uint32_t namespaceId, const Key& key) const;
    std::size_t CountForNode(std::uint32_t node) const;
    void Record(RequestRecord record);
    const std::vector<RequestRecord>& Requests() const { return requests_; }
    void Clear();

private:
    using Slot = std::tuple<std::uint32_t, std::uint32_t, Key>;
    std::map<Slot, std::vector<std::uint8_t>> data_;
    std::vector<RequestRecord> requests_;
};

}  // namespace ucm::kv::simulator::io
