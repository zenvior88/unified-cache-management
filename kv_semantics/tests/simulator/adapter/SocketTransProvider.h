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
#include <deque>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <vector>
#include "IoWorker.h"
#include "detail/IoWire.h"
#include "trans_provider.h"

namespace ucm::kv::simulator::adapter {

// The provider interface over the data socket of a node process. A socket
// cannot reach client memory, so a request travels as an io::IoFrame: the SQE
// dword grid, the client ranges it refers to, and the bytes behind them.
//
// Every channel is one connection to one node process. Send posts a frame and
// returns without waiting; PollCompletion reads the answers that arrived,
// writes the bytes the device returned into client memory and publishes the
// completion into the flag buffer of the request. A node that answers nothing
// therefore looks like a slow node to the client, which is what its retry and
// failover logic is for.
class SocketTransProvider final : public ::kv::TransProvider {
public:
    explicit SocketTransProvider(std::uint32_t nodeId);
    ~SocketTransProvider() override;
    SocketTransProvider(const SocketTransProvider&) = delete;
    SocketTransProvider& operator=(const SocketTransProvider&) = delete;

    ::kv::Status CreateConnection(const std::string& localIp, const std::string& remoteIp,
                                  uint32_t port, uint32_t qpNum, uint32_t timeout,
                                  std::vector<ConnectionHandle>& connectionHandles) override;
    std::vector<::kv::Status> DeleteConnections(
        const std::vector<ConnectionHandle>& connectionHandles) override;
    ::kv::MemoryType ControlBufferMemory() const override { return ::kv::MemoryType::HOST_PLAIN; }
    std::vector<::kv::Status> Send(const std::vector<SendIoBatch>& ioBatches, uint32_t kernelCount,
                                   uint32_t quietCount) override;
    void PollCompletion() override;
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

    // One request the node has not answered yet.
    struct Pending {
        std::uint16_t cid{};
        std::uint32_t* flag{};
        bool writesBack{};
    };

    // One connection to a node process. Its own lock keeps a slow write of one
    // request from holding up the completions of the others.
    struct Channel {
        std::mutex mutex;
        int fd{-1};
        std::vector<std::uint8_t> inbox;
        std::deque<Pending> pending;
    };

    std::shared_ptr<Channel> Find(ConnectionHandle handle);
    std::uint8_t* Resolve(std::uint64_t address, std::size_t length);
    ::kv::Status SendOne(const SendIoBatch& batch);
    void Pack(io::IoFrame& frame, const io::Sqe& sqe);
    void Drain(Channel& channel);
    void Publish(Channel& channel, const io::IoFrame& answer);
    static void Close(Channel& channel);

    const std::uint32_t nodeId_;
    std::mutex mutex_;
    std::unordered_map<ConnectionHandle, std::shared_ptr<Channel>> channels_;
    std::unordered_map<::kv::MRHandle, Region> regions_;
    std::uintptr_t nextChannel_{1};
    ::kv::MRHandle nextRegion_{1};
};

}  // namespace ucm::kv::simulator::adapter
