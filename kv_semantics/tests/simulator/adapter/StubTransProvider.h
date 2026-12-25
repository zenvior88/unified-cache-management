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

#include <cstdint>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>
#include "IoBackend.h"
#include "trans_provider.h"

namespace ucm::kv::simulator::adapter {

// Binds the self-contained IO backend to the production provider interface. It
// is the only data-plane file that knows the production types: it maps
// connections, memory registrations and submissions onto the backend, and
// nothing else.
class StubTransProvider final : public ::kv::TransProvider {
public:
    StubTransProvider(std::shared_ptr<io::IoBackend> backend);

    ::kv::Status CreateConnection(const std::string& localIp, const std::string& remoteIp,
                                  uint32_t port, uint32_t qpNum, uint32_t timeout,
                                  std::vector<ConnectionHandle>& connectionHandles) override;
    std::vector<::kv::Status> DeleteConnections(
        const std::vector<ConnectionHandle>& connectionHandles) override;
    ::kv::MemoryType ControlBufferMemory() const override { return ::kv::MemoryType::HOST_PLAIN; }
    std::vector<::kv::Status> Send(const std::vector<SendIoBatch>& ioBatches, uint32_t kernelCount,
                                   uint32_t quietCount) override;
    void PollCompletion() override {}
    ::kv::Status RegisterMemory(const std::vector<RegisterMemoryDesc>& memoryDescs,
                                std::vector<::kv::MRHandle>& mrHandles) override;
    ::kv::Status BindMemory(const std::vector<BindMemoryDesc>& memoryDescs,
                            std::vector<::kv::MRHandle>& mrHandles) override;
    std::vector<::kv::Status> UnregisterMemory(
        const std::vector<UnregisterMemoryDesc>& memoryDescs) override;
    ::kv::Status AllocThread(uint32_t threadNum, const std::vector<uint32_t>& notifyNumPerThread,
                             std::vector<ThreadHandle>& threads) override;
    std::vector<::kv::Status> FreeThread(const std::vector<ThreadHandle>& threads) override;
    ::kv::Status GetMemTokenId(::kv::MRHandle mrHandle, uint32_t& tokenId) override;

private:
    struct Region {
        std::uintptr_t address{};
        std::size_t size{};
        std::uint32_t tokenId{};
    };

    std::uint8_t* Resolve(std::uint64_t address, std::size_t length);

    std::shared_ptr<io::IoBackend> backend_;
    std::mutex mutex_;
    std::unordered_map<ConnectionHandle, io::Handle> connections_;
    std::unordered_map<::kv::MRHandle, Region> regions_;
    std::uintptr_t nextConnection_{1};
    ::kv::MRHandle nextRegion_{1};
};

}  // namespace ucm::kv::simulator::adapter
