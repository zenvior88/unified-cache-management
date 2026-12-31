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
#include <filesystem>
#include <map>
#include <tuple>
#include <vector>
#include "IoTypes.h"

namespace sim::io {

enum class StoreResult { kOk, kNotFound, kTooLarge, kWriteFailed, kReadFailed };

// Storage of the data-plane stub. Entries are addressed by node, namespace and
// key, so the same key on another node or in another namespace never collides.
//
// A store takes no lock of its own. The backend that owns it serializes every
// request of that device, and a reader that reaches the store directly,
// through MemoryIoBackend::Store(), must not run while requests are in flight.
// Two devices that share one file root are not serialized against each other.
class IoStore {
public:
    virtual ~IoStore() = default;

    virtual StoreResult Put(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                            Bytes value) = 0;
    virtual StoreResult PutAt(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                              std::uint32_t offset, const std::uint8_t* data,
                              std::size_t length) = 0;
    virtual StoreResult Get(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                            Bytes& out) const = 0;
    virtual StoreResult GetAt(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                              std::uint32_t offset, std::size_t length,
                              std::uint8_t* out) const = 0;
    virtual StoreResult Erase(std::uint32_t node, std::uint32_t namespaceId, const Key& key) = 0;
    virtual bool Contains(std::uint32_t node, std::uint32_t namespaceId, const Key& key) const = 0;
    virtual std::size_t CountForNode(std::uint32_t node) const = 0;

    void Record(RequestRecord record);
    const RequestList& Requests() const { return requests_; }

private:
    RequestList requests_;
};

// The entries in the heap of the device process. A value is one buffer, so an
// offset past its end grows it with zeros, up to the object limit.
class MemoryIoStore final : public IoStore {
public:
    static constexpr std::size_t kDefaultMaxObjectBytes = std::size_t{1} << 30;

    explicit MemoryIoStore(std::size_t maxObjectBytes = kDefaultMaxObjectBytes);

    StoreResult Put(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                    Bytes value) override;
    StoreResult PutAt(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                      std::uint32_t offset, const std::uint8_t* data, std::size_t length) override;
    StoreResult Get(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                    Bytes& out) const override;
    StoreResult GetAt(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                      std::uint32_t offset, std::size_t length, std::uint8_t* out) const override;
    StoreResult Erase(std::uint32_t node, std::uint32_t namespaceId, const Key& key) override;
    bool Contains(std::uint32_t node, std::uint32_t namespaceId, const Key& key) const override;
    std::size_t CountForNode(std::uint32_t node) const override;

private:
    using Slot = std::tuple<std::uint32_t, std::uint32_t, Key>;
    std::map<Slot, Bytes> data_;
    std::size_t maxObjectBytes_;
};

// One file per object, at <root>/node-<node>/<namespace>/<key>.bin. A write
// past the end of a file leaves a hole instead of allocating, and the objects
// outlive the process that wrote them.
class FileIoStore final : public IoStore {
public:
    explicit FileIoStore(std::filesystem::path root);

    StoreResult Put(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                    Bytes value) override;
    StoreResult PutAt(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                      std::uint32_t offset, const std::uint8_t* data, std::size_t length) override;
    StoreResult Get(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                    Bytes& out) const override;
    StoreResult GetAt(std::uint32_t node, std::uint32_t namespaceId, const Key& key,
                      std::uint32_t offset, std::size_t length, std::uint8_t* out) const override;
    StoreResult Erase(std::uint32_t node, std::uint32_t namespaceId, const Key& key) override;
    bool Contains(std::uint32_t node, std::uint32_t namespaceId, const Key& key) const override;
    std::size_t CountForNode(std::uint32_t node) const override;

    std::filesystem::path ObjectPath(std::uint32_t node, std::uint32_t namespaceId,
                                     const Key& key) const;
    std::filesystem::path NodePath(std::uint32_t node) const;

private:
    std::filesystem::path root_;
};

}  // namespace sim::io
