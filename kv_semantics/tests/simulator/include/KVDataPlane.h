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
#include <memory>
#include <string>
#include <string_view>
#include <vector>
#include "IoTypes.h"

namespace sim {
namespace detail {
class Process;
}

enum class DataTransport { Socket, Roce };

// The data-plane execution body of a node: one process that owns the KV engine
// of that node, with a Socket or RoCE transport and a JSON control channel.
// It is not a node of its own: it shares the id and the IP of the node it
// belongs to, and answers on the data port next to the control port of that
// node.
//
// Its lifetime is independent of the Agent. It can crash, restart or stop
// while the Agent keeps running, and the Agent can fail while IO stays
// reachable. A data plane that comes back is empty: the store died with the
// process.
//
// The serving relation is frozen at the last declaration: nothing changes it
// while the Agent is down, so a client that still routes with a cached view
// keeps reaching the namespaces the node served when the view stopped moving.
class KVDataPlane {
public:
    // Distance of the data port from the control port of the node.
    static constexpr int kDataPortOffset = 10;

    struct Config {
        int id{};
        std::string ip;
        int controlPort{};
        // Working directory of the worker process.
        std::filesystem::path root;
        double shutdownTimeout = 5;
        double requestTimeout = 20;
        DataTransport transport = DataTransport::Socket;
        std::string roceDevice;
    };

    explicit KVDataPlane(Config config);
    ~KVDataPlane();
    KVDataPlane(const KVDataPlane&) = delete;
    KVDataPlane& operator=(const KVDataPlane&) = delete;

    // True when the build produced the worker executable next to the test
    // binary. RoCE additionally requires the optional verbs build.
    static bool Available(DataTransport transport = DataTransport::Socket);

    int Id() const { return config_.id; }
    const std::string& Ip() const { return config_.ip; }
    std::uint16_t DataPort() const;
    std::string Address() const;

    bool IsRunning() const;
    int Pid() const;

    void Start();
    void Stop();
    // Ends the process the way a crashed KV engine disappears: nothing is
    // flushed and neither channel answers.
    void Crash();
    void Restart();

    // Replaces the full set of namespaces this node serves. The declaration outlives a
    // restart, the way an Agent re-applies the view to a node that came back,
    // and it stays in force while the Agent is down.
    void Serve(const std::vector<std::string>& namespaces);

    // Faults of the device, so a case can make a node refuse, break its link,
    // answer late, drop a completion or force a per key result.
    void SetBusy(bool busy);
    void SetLinkFailure(bool failed);
    void SetDelay(int milliseconds);
    void DropCompletions(bool drop);
    void ForceEntryResult(io::Opcode opcode, std::uint8_t code);
    void ClearForcedEntryResults();
    void SetMembershipPolicy(io::MembershipPolicy policy);

    // What the device holds and what it observed.
    struct DeviceStatus {
        std::uint32_t node{};
        std::string ip;
        std::uint16_t port{};
        std::vector<std::uint32_t> namespaces;
        std::size_t entries{};
        std::uint64_t rdmaReads{}, rdmaWrites{};
    };
    DeviceStatus Status();
    // Journal pages start after since; zero limit returns all remaining records.
    std::vector<io::ViolationRecord> Violations(std::uint64_t since = 0, std::uint64_t limit = 0);
    std::vector<io::RequestRecord> Requests(std::uint64_t since = 0, std::uint64_t limit = 0);

private:
    detail::Process& Worker();

    Config config_;
    std::unique_ptr<detail::Process> worker_;
    std::vector<std::string> served_;
};

}  // namespace sim
