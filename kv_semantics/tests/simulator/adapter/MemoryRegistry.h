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
#include <mutex>
#include <unordered_map>
#include <vector>
#include "trans_provider.h"

namespace sim::adapter {

// The memory regions a provider knows: what it registered, what it bound, and
// the address resolution a request needs. Every provider of the simulator needs
// exactly this bookkeeping, so it lives in one place instead of once per
// provider. It takes a lock of its own and never calls back into the provider,
// so it cannot deadlock against a provider that holds its own lock.
class MemoryRegistry {
public:
    // A registration gets a token of its own; a binding keeps the token the
    // descriptor carried, which is what a shared registration needs.
    kv::Status Register(const std::vector<kv::TransProvider::RegisterMemoryDesc>& memoryDescs,
                        std::vector<kv::MRHandle>& mrHandles)
    {
        std::lock_guard lock(mutex_);
        mrHandles.clear();
        for (const auto& desc : memoryDescs) {
            const auto handle = nextRegion_++;
            regions_[handle] = Region{desc.addr, desc.size, static_cast<std::uint32_t>(handle)};
            mrHandles.push_back(handle);
        }
        return kv::Status::OK();
    }

    kv::Status Bind(const std::vector<kv::TransProvider::BindMemoryDesc>& memoryDescs,
                    std::vector<kv::MRHandle>& mrHandles)
    {
        std::lock_guard lock(mutex_);
        mrHandles.clear();
        for (const auto& desc : memoryDescs) {
            const auto handle = nextRegion_++;
            regions_[handle] = Region{desc.addr, desc.size, desc.tokenId};
            mrHandles.push_back(handle);
        }
        return kv::Status::OK();
    }

    std::vector<kv::Status> Unregister(
        const std::vector<kv::TransProvider::UnregisterMemoryDesc>& memoryDescs)
    {
        std::lock_guard lock(mutex_);
        std::vector<kv::Status> results;
        results.reserve(memoryDescs.size());
        for (const auto& desc : memoryDescs) {
            regions_.erase(desc.mrHandle);
            results.push_back(kv::Status::OK());
        }
        return results;
    }

    kv::Status TokenId(kv::MRHandle mrHandle, std::uint32_t& tokenId)
    {
        std::lock_guard lock(mutex_);
        const auto it = regions_.find(mrHandle);
        if (it == regions_.end()) {
            return kv::Status::Error(kv::StatusCode::INVALID_ARGUMENT, "unknown memory handle");
        }
        tokenId = it->second.tokenId;
        return kv::Status::OK();
    }

    // The CPU memory behind a request address, or nullptr when no region
    // covers it.
    std::uint8_t* Resolve(std::uint64_t address, std::size_t length)
    {
        std::lock_guard lock(mutex_);
        for (const auto& entry : regions_) {
            const auto& region = entry.second;
            if (address >= region.address && address + length <= region.address + region.size) {
                return reinterpret_cast<std::uint8_t*>(static_cast<std::uintptr_t>(address));
            }
        }
        return nullptr;
    }

private:
    struct Region {
        std::uintptr_t address{};
        std::size_t size{};
        std::uint32_t tokenId{};
    };

    std::mutex mutex_;
    std::unordered_map<kv::MRHandle, Region> regions_;
    kv::MRHandle nextRegion_{1};
};

}  // namespace sim::adapter
