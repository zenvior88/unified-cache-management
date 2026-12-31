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

#include "KVNode.h"
#include <csignal>
#include <fstream>
#include <utility>
#include <vector>
#include "IoBackend.h"
#include "KVCluster.h"
#include "KVDataPlane.h"
#include "detail/AgentCommand.h"
#include "detail/CephAdminAdapter.h"
#include "detail/Process.h"
#include "detail/SyncStage.h"

namespace sim {
namespace {
std::string uuid()
{
    std::string value;
    if (!(std::ifstream("/proc/sys/kernel/random/uuid") >> value))
        throw std::runtime_error("UUID unavailable");
    return value;
}

bool IsReady(const std::vector<detail::OsdStatus>& rows, int id, std::string_view endpoint,
             bool require_in)
{
    for (const auto& row : rows) {
        if (row.id != id) continue;
        if (!row.up || (require_in && !row.in)) return false;
        for (std::string_view addr : row.addresses) {
            if (addr.substr(0, 3) == "v1:" || addr.substr(0, 3) == "v2:") addr.remove_prefix(3);
            if (addr.substr(0, addr.find('/')) == endpoint) return true;
        }
    }
    return false;
}

}  // namespace
KVNode::KVNode(KVCluster& owner, int id, std::string address)
    : cluster(owner), id(id), ip(std::move(address))
{
    const auto& config = cluster.config;
    dataPlane = std::make_unique<KVDataPlane>(
        KVDataPlane::Config{id, ip, config.port, cluster.directory->path, config.shutdown_timeout,
                            config.request_timeout, config.transport, config.roce_device});
}

KVNode::~KVNode()
{
    // A node never outlives its execution bodies: nothing may keep listening on
    // the data port of a node that is gone.
    agent.reset();
    dataPlane->Stop();
}
bool KVNode::IsRunning() const { return agent && agent->running(); }
int KVNode::Pid() const { return IsRunning() ? agent->pid() : -1; }
KVDataPlane& KVNode::DataPlane() { return *dataPlane; }
KVDataEndpoint KVNode::DataEndpoint() const { return {id, ip, dataPlane->DataPort()}; }
void KVNode::Serve(const std::vector<std::string>& names) { dataPlane->Serve(names); }
void KVNode::SetBusy(bool busy) { dataPlane->SetBusy(busy); }
void KVNode::SetLinkFailure(bool failed) { dataPlane->SetLinkFailure(failed); }
void KVNode::SetDelay(int milliseconds) { dataPlane->SetDelay(milliseconds); }
void KVNode::DropCompletions(bool drop) { dataPlane->DropCompletions(drop); }
void KVNode::ForceEntryResult(io::Opcode opcode, std::uint8_t code)
{
    dataPlane->ForceEntryResult(opcode, code);
}
void KVNode::ClearForcedEntryResults() { dataPlane->ClearForcedEntryResults(); }
void KVNode::SetMembershipPolicy(io::MembershipPolicy policy)
{
    dataPlane->SetMembershipPolicy(policy);
}
std::size_t KVNode::EntryCount() const { return dataPlane->Status().entries; }
std::vector<io::RequestRecord> KVNode::Requests(std::uint64_t since, std::uint64_t limit) const
{
    return dataPlane->Requests(since, limit);
}
io::ViolationList KVNode::Violations(std::uint64_t since, std::uint64_t limit) const
{
    return dataPlane->Violations(since, limit);
}

detail::Process& KVNode::Agent()
{
    if (!IsRunning()) throw std::logic_error("Node is not running");
    return *agent;
}

void KVNode::Start() { StartNode(true); }

void KVNode::StartNode(bool markIn)
{
    // The data plane comes up with the Agent the first time the node starts and
    // after a node level stop. An execution body level fault never brings it
    // back here: the Agent and the data plane are independent from then on.
    const bool bringDataPlane = nodeDown;
    const auto transport = cluster.config.transport;
    const bool startIO = bringDataPlane && !dataPlane->IsRunning() &&
                         (transport == DataTransport::Roce || KVDataPlane::Available());
    try {
        if (startIO) dataPlane->Start();
        StartAgent(markIn);
    } catch (...) {
        if (startIO) dataPlane->Stop();
        throw;
    }
    nodeDown = false;
}

void KVNode::StartAgent(bool markIn)
{
    if (IsRunning()) return;
    const auto& config = cluster.config;
    auto& admin = cluster.Admin();
    auto endpoint = io::EndpointKey(ip, static_cast<std::uint32_t>(config.port));
    auto label = "node-" + std::to_string(id);
    if (key.empty()) {
        uid = uuid();
        key = admin.CreateOsd(id, uid);
    }
    std::vector<std::string> argv{(detail::resources() / "kv-osd-agent-worker").string(),
                                  config.agent_library.string()};
    auto child = std::make_unique<detail::Process>(cluster.directory->path, label, argv,
                                                   config.shutdown_timeout, true);
    detail::Json init = {
        {"id",        id                       },
        {"uuid",      uid                      },
        {"key",       key                      },
        {"host",      admin.GetMonHost()       },
        {"address",   endpoint                 },
        {"heartbeat", config.heartbeat_interval}
    };
    child->call(init, config.request_timeout);

    auto wait_for_registration = [&](bool require_in) {
        detail::WaitFor(config.poll_interval, config.startup_timeout,
                        label + (require_in ? " IN" : " UP"), [&] {
                            if (!child->running()) throw std::runtime_error(label + " exited");
                            return IsReady(admin.GetOsdStatus(), id, endpoint, require_in);
                        });
    };
    wait_for_registration(false);
    if (markIn) {
        admin.MarkIn(id);
        wait_for_registration(true);
    } else {
        child->call(
            {
                {detail::cmd::Op, detail::cmd::MarkOut}
        },
            config.request_timeout);
    }
    agent = std::move(child);
}

void KVNode::AddToCluster()
{
    if (pool.empty()) throw std::logic_error("Node has no configured pool");
    auto& process = Agent();
    auto timeout = cluster.config.request_timeout;
    auto& sync = cluster.sync;
    sync.Process(id, detail::stage::AddBegin);
    process.call(
        {
            {detail::cmd::Op, detail::cmd::CreatePool},
            {"pool",          pool                   },
            {"ids",           {id}                   }
    },
        timeout);
    sync.Process(id, detail::stage::AddAfterCreateRoot);
    for (const auto& ns : namespaces)
        process.call(
            {
                {detail::cmd::Op, detail::cmd::CreateNamespace},
                {"pool",          pool                        },
                {"ns",            ns                          }
        },
            timeout);
    sync.Process(id, detail::stage::AddAfterCreateNamespaces);
    MarkIn();
    sync.Process(id, detail::stage::AddEnd);
}

void KVNode::RemoveFromCluster()
{
    if (pool.empty()) throw std::logic_error("Node has no configured pool");
    auto& process = Agent();
    auto timeout = cluster.config.request_timeout;
    auto& sync = cluster.sync;
    sync.Process(id, detail::stage::RemoveBegin);
    Command(detail::cmd::CrushRemove);
    sync.Process(id, detail::stage::RemoveAfterCrushRemove);
    sync.Process(id, detail::stage::RemoveBeforeCheckRootEmpty);
    bool empty = process
                     .call(
                         {
                             {detail::cmd::Op, detail::cmd::CheckRootEmpty},
                             {"pool",          pool                       }
    },
                         timeout)
                     .get<bool>();
    sync.Process(id, detail::stage::RemoveAfterCheckRootEmpty, empty);
    if (empty) {
        sync.Process(id, detail::stage::RemoveBeforeDeleteNamespaces);
        for (const auto& ns : namespaces)
            process.call(
                {
                    {detail::cmd::Op, detail::cmd::DeleteNamespace},
                    {"pool",          pool                        },
                    {"ns",            ns                          }
            },
                timeout);
        sync.Process(id, detail::stage::RemoveAfterDeleteNamespaces);
        // Already detached. Never issue another global OSD removal during root cleanup.
        process.call(
            {
                {detail::cmd::Op, detail::cmd::DeletePool},
                {"pool",          pool                   },
                {"ids",           detail::Json::array()  }
        },
            timeout);
    }
    sync.Process(id, detail::stage::RemoveBeforeMarkOut);
    MarkOut();
    sync.Process(id, detail::stage::RemoveEnd);
}

// Node level: the whole node goes down, so nothing of it keeps listening.
void KVNode::Stop()
{
    agent.reset();
    dataPlane->Stop();
    nodeDown = true;
}
void KVNode::Restart()
{
    Stop();
    Start();
}

// Execution body level: only the Agent goes down and comes back. The data
// plane of the node keeps its store and stays reachable.
void KVNode::RestartAgent()
{
    agent.reset();
    StartAgent(true);
}

void KVNode::Suspend() { Agent().Signal(SIGSTOP); }
void KVNode::Resume() { Agent().Signal(SIGCONT); }
// Only the Agent dies: the data plane keeps serving IO with the serving set it
// was last given, which is what a management-plane failure looks like.
void KVNode::Kill()
{
    Agent().Signal(SIGKILL);
    agent.reset();
}

void KVNode::Command(std::string_view op)
{
    detail::Json request;
    request[detail::cmd::Op] = std::string(op);
    Agent().call(request, cluster.config.request_timeout);
}

void KVNode::StopHeartbeat() { Command(detail::cmd::StopHeartbeat); }
void KVNode::StartHeartbeat() { Command(detail::cmd::StartHeartbeat); }
void KVNode::MarkIn() { cluster.Admin().MarkIn(id); }
void KVNode::MarkOut() { Command(detail::cmd::MarkOut); }
}  // namespace sim
