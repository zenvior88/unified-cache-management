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
#include <memory>
#include <string>
#include <string_view>
#include <vector>
#include "IoTypes.h"

namespace sim {

// A node process that serves a namespace: the node id the client routes to and
// the data endpoint the process answers on.
struct KVDataEndpoint {
    int nodeId{};
    std::string address;
    std::uint16_t port{6810};
};

using EndpointList = std::vector<KVDataEndpoint>;

class KVCluster;
class KVDataPlane;
namespace detail {
class Process;
}

class KVNode {
public:
    ~KVNode();

    // Node level: the node identity with both of its execution bodies. The data
    // plane comes up with the Agent the first time the node starts, and again
    // after a node level stop. Afterwards the two are independent: this never
    // touches a data plane that an execution body level fault took down.
    void Start();
    void Stop();
    void Restart();

    // Execution body level, Agent only: the data plane of the node keeps its
    // store, stays reachable and keeps the serving set it was last given.
    void RestartAgent();
    void Kill();
    void Suspend();
    void Resume();
    void StartHeartbeat();
    void StopHeartbeat();
    void MarkIn();
    void MarkOut();

    void AddToCluster();
    void RemoveFromCluster();
    bool IsRunning() const;
    int Pid() const;
    int Id() const { return id; }
    const std::string& Ip() const { return ip; }

    // Device configuration and diagnostics. EntryCount covers all namespaces.
    KVDataEndpoint DataEndpoint() const;
    void Serve(const std::vector<std::string>& names);
    void SetBusy(bool busy);
    void SetLinkFailure(bool failed);
    void SetDelay(int milliseconds);
    void DropCompletions(bool drop);
    void ForceEntryResult(io::Opcode opcode, std::uint8_t code);
    void ClearForcedEntryResults();
    void SetMembershipPolicy(io::MembershipPolicy policy);
    std::size_t EntryCount() const;
    std::vector<io::RequestRecord> Requests(std::uint64_t since = 0, std::uint64_t limit = 0) const;
    io::ViolationList Violations(std::uint64_t since = 0, std::uint64_t limit = 0) const;

    // Execution body level, data plane only: it shares the node id and the node
    // IP, and answers on the control port plus ten. It can be started, stopped,
    // crashed or restarted while the Agent keeps running, and it keeps serving
    // the namespaces it was last given.
    KVDataPlane& DataPlane();

private:
    friend class KVCluster;
    friend class KVGroup;
    std::unique_ptr<detail::Process> LaunchAgent();
    void RegisterAgent(std::unique_ptr<detail::Process> child, bool markIn);
    void StartDataPlane();
    void StartNode(bool markIn);
    void StartAgent(bool markIn);
    std::string pool;
    std::vector<std::string> namespaces;

    KVNode(KVCluster& owner, int id, std::string address);
    detail::Process& Agent();
    void Command(std::string_view op);
    KVCluster& cluster;
    int id;
    std::string ip, uid, key;
    // Agent process is created on demand; dataPlane always exists and owns its own process.
    std::unique_ptr<detail::Process> agent;
    std::unique_ptr<KVDataPlane> dataPlane;
    // True while the node is down as a whole, so the next node level start
    // brings the data plane back with the Agent.
    bool nodeDown = true;
};

}  // namespace sim
