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

#include "adapter/StubTransProvider.h"
#include <exception>
#include <string>
#include <utility>
#include "detail/IoWire.h"

namespace ucm::kv::simulator::adapter {

StubTransProvider::StubTransProvider(std::shared_ptr<io::IoBackend> backend)
    : backend_(std::move(backend))
{
}

::kv::Status StubTransProvider::CreateConnection(const std::string&, const std::string& remoteIp,
                                                 uint32_t port, uint32_t qpNum, uint32_t,
                                                 std::vector<ConnectionHandle>& connectionHandles)
{
    connectionHandles.clear();
    try {
        // One backend connection per channel, so deleting a channel never takes
        // the other channels of the same node down with it.
        std::vector<io::Handle> handles;
        for (uint32_t index = 0; index < qpNum; ++index) {
            handles.push_back(
                backend_->Connect(io::Endpoint{remoteIp, static_cast<std::uint16_t>(port)}));
        }
        std::lock_guard lock(mutex_);
        for (const auto handle : handles) {
            const auto token = reinterpret_cast<ConnectionHandle>(nextConnection_++);
            connections_[token] = handle;
            connectionHandles.push_back(token);
        }
        return ::kv::Status::OK();
    } catch (const std::exception& error) {
        connectionHandles.clear();
        return ::kv::Status::Error(::kv::StatusCode::CONNECTION_ERROR, error.what());
    }
}

std::vector<::kv::Status> StubTransProvider::DeleteConnections(
    const std::vector<ConnectionHandle>& connectionHandles)
{
    std::vector<io::Handle> backendHandles;
    {
        std::lock_guard lock(mutex_);
        for (const auto token : connectionHandles) {
            const auto it = connections_.find(token);
            if (it == connections_.end()) { continue; }
            backendHandles.push_back(it->second);
            connections_.erase(it);
        }
    }
    if (!backendHandles.empty()) { backend_->Disconnect(backendHandles); }
    return std::vector<::kv::Status>(connectionHandles.size(), ::kv::Status::OK());
}

std::vector<::kv::Status> StubTransProvider::Send(const std::vector<SendIoBatch>& ioBatches,
                                                  uint32_t, uint32_t)
{
    std::vector<::kv::Status> results;
    results.reserve(ioBatches.size());
    for (const auto& batch : ioBatches) {
        io::Handle handle = io::kInvalidHandle;
        {
            std::lock_guard lock(mutex_);
            const auto it = connections_.find(batch.connectionHandle);
            if (it != connections_.end()) { handle = it->second; }
        }
        if (handle == io::kInvalidHandle) {
            results.push_back(
                ::kv::Status::Error(::kv::StatusCode::CONNECTION_ERROR, "unknown connection"));
            continue;
        }
        const io::IoRequest request{
            handle,
            static_cast<const std::uint32_t*>(batch.sendBuffer),
            batch.len / sizeof(std::uint32_t),
            nullptr,
            0,
            static_cast<std::uint32_t*>(batch.flagBuffer),
            [this](std::uint64_t address, std::size_t length) { return Resolve(address, length); }};
        try {
            const auto completion = backend_->Submit(request);
            if (completion.has_value()) {
                io::PublishCqe(static_cast<std::uint32_t*>(batch.flagBuffer), *completion);
            }
            results.push_back(::kv::Status::OK());
        } catch (const std::exception& error) {
            results.push_back(::kv::Status::Error(::kv::StatusCode::IO_ERROR, error.what()));
        }
    }
    return results;
}

::kv::Status StubTransProvider::RegisterMemory(const std::vector<RegisterMemoryDesc>& memoryDescs,
                                               std::vector<::kv::MRHandle>& mrHandles)
{
    std::lock_guard lock(mutex_);
    mrHandles.clear();
    for (const auto& desc : memoryDescs) {
        const auto handle = nextRegion_++;
        regions_[handle] = Region{desc.addr, desc.size, static_cast<std::uint32_t>(handle)};
        mrHandles.push_back(handle);
    }
    return ::kv::Status::OK();
}

::kv::Status StubTransProvider::BindMemory(const std::vector<BindMemoryDesc>& memoryDescs,
                                           std::vector<::kv::MRHandle>& mrHandles)
{
    std::lock_guard lock(mutex_);
    mrHandles.clear();
    for (const auto& desc : memoryDescs) {
        const auto handle = nextRegion_++;
        regions_[handle] = Region{desc.addr, desc.size, desc.tokenId};
        mrHandles.push_back(handle);
    }
    return ::kv::Status::OK();
}

std::vector<::kv::Status> StubTransProvider::UnregisterMemory(
    const std::vector<UnregisterMemoryDesc>& memoryDescs)
{
    std::lock_guard lock(mutex_);
    std::vector<::kv::Status> results;
    results.reserve(memoryDescs.size());
    for (const auto& desc : memoryDescs) {
        regions_.erase(desc.mrHandle);
        results.push_back(::kv::Status::OK());
    }
    return results;
}

::kv::Status StubTransProvider::AllocThread(uint32_t, const std::vector<uint32_t>&,
                                            std::vector<ThreadHandle>& threads)
{
    threads.clear();
    return ::kv::Status::OK();
}

std::vector<::kv::Status> StubTransProvider::FreeThread(const std::vector<ThreadHandle>& threads)
{
    return std::vector<::kv::Status>(threads.size(), ::kv::Status::OK());
}

::kv::Status StubTransProvider::GetMemTokenId(::kv::MRHandle mrHandle, uint32_t& tokenId)
{
    std::lock_guard lock(mutex_);
    const auto it = regions_.find(mrHandle);
    if (it == regions_.end()) {
        return ::kv::Status::Error(::kv::StatusCode::INVALID_ARGUMENT, "unknown memory handle");
    }
    tokenId = it->second.tokenId;
    return ::kv::Status::OK();
}

std::uint8_t* StubTransProvider::Resolve(std::uint64_t address, std::size_t length)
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

}  // namespace ucm::kv::simulator::adapter
