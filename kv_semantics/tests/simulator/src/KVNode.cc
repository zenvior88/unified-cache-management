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
#include "KVCluster.h"
#include "detail/AgentCommand.h"
#include "detail/CephAdminAdapter.h"
#include "detail/Process.h"
#include "detail/SyncStage.h"

namespace ucm::kv::simulator {
namespace {
bool IsReady(const std::vector<detail::OsdStatus>& rows, int id, std::string_view endpoint)
{
    for (const auto& row : rows) {
        if (row.id != id || !row.up) continue;
        for (std::string_view addr : row.addresses) {
            if (addr.substr(0, 3) == "v1:" || addr.substr(0, 3) == "v2:") addr.remove_prefix(3);
            if (addr.substr(0, addr.find('/')) == endpoint) return true;
        }
    }
    return false;
}

// The controller side owns the UUID, so a retry asks the monitor for the same
// OSD again instead of leaving another id behind.
std::string GenerateUuid()
{
    std::ifstream in("/proc/sys/kernel/random/uuid");
    std::string value;
    if (!(in >> value)) throw std::runtime_error("UUID unavailable");
    return value;
}

}  // namespace
KVNode::KVNode(KVCluster& owner, int id, std::string address)
    : cluster(owner), id(id), ip(std::move(address))
{
}

KVNode::~KVNode() = default;
bool KVNode::IsRunning() const { return worker && worker->running(); }
int KVNode::Pid() const { return IsRunning() ? worker->pid() : -1; }
detail::Process& KVNode::Worker()
{
    if (!IsRunning()) throw std::logic_error("Node is not running");
    return *worker;
}

detail::RecordState KVNode::State() const
{
    detail::RecordRow row;
    return cluster.Records().Get(id, &row) ? row.state : detail::RecordState::kPending;
}

void KVNode::RefreshIdentity(detail::Process& process)
{
    const auto identity = process.call({{detail::cmd::Op, detail::cmd::Identity}},
                                       cluster.config.request_timeout);
    osd_id = identity.at("osd").get<int>();
}

void KVNode::Start() { StartWorker(); }

void KVNode::StartWorker()
{
    const auto& config = cluster.config;
    auto& admin = cluster.Admin();
    auto& records = cluster.Records();

    // The controller decides first, even for a node that is already running: a
    // refused start never reaches the agent.
    if (const auto reason = records.AdmitStart(id); !reason.empty())
        throw std::runtime_error("controller refused to start node " + std::to_string(id) + ": " +
                                 reason);
    if (IsRunning()) return;

    detail::RecordRow working;
    const bool recorded = records.Get(id, &working);
    const bool reuse = recorded && working.state != detail::RecordState::kPurged &&
                       working.state != detail::RecordState::kPending;
    working.node_id = id;
    if (!reuse) {
        // One UUID per identity segment: keep the pending one after a partial
        // failure, and rotate it after a purge so the released id can never be
        // confused with the next registration.
        if (working.state != detail::RecordState::kPending || working.uuid.empty()) {
            do {
                working.uuid = GenerateUuid();
            } while (records.UuidTaken(working.uuid, id));
        }
        if (const auto reason = records.AdmitRegister(id, working.uuid); !reason.empty())
            throw std::runtime_error("controller refused to register node " + std::to_string(id) +
                                     ": " + reason);
        // Write ahead: the UUID is durable before the monitor ever sees it, so a
        // retry asks for the same OSD instead of leaving another id behind.
        working.state = detail::RecordState::kPending;
        working.osd_id = -1;
        working.key.clear();
        records.Upsert(working);
    }

    auto endpoint = ip + ":" + std::to_string(config.port);
    auto label = "node-" + std::to_string(id);
    std::vector<std::string> argv{(detail::resources() / "kv-osd-agent-worker").string(),
                                  config.agent_library.string()};
    auto child = std::make_unique<detail::Process>(cluster.directory->path, label, argv,
                                                   config.shutdown_timeout, true);
    detail::Json init = {
        {"dpu",          id                                            },
        {"host",         admin.GetMonHost()                            },
        {"osdId",        reuse ? working.osd_id : -1                   },
        {"uuid",         working.uuid                                  },
        {"key",          reuse ? detail::Json(working.key) : detail::Json()},
        {"registerName", "client.admin"                                },
        {"registerKey",  admin.GetClientKey()                          },
        {"address",      endpoint                                      },
        {"heartbeat",    config.heartbeat_interval                     }
    };
    child->call(init, config.request_timeout);

    // Keep what the monitor allocated: the agent returns it, the controller
    // stores it before anything else can happen to the node.
    RefreshIdentity(*child);
    if (!reuse) {
        const auto identity = child->call({{detail::cmd::Op, detail::cmd::Identity}},
                                          config.request_timeout);
        working.osd_id = identity.at("osd").get<int>();
        working.key = identity.at("key").get<std::string>();
        working.state = detail::RecordState::kRegistered;
        records.Upsert(working);
    }

    // Wait until the OSD is up and the monitor agrees with the record: a node
    // that is not recorded as joined must be out, whatever a monitor policy did.
    detail::WaitFor(config.poll_interval, config.startup_timeout, label + " UP", [&] {
        if (!child->running()) throw std::runtime_error(label + " exited");
        const auto rows = admin.GetOsdStatus();
        if (osd_id < 0 || !IsReady(rows, osd_id, endpoint)) return false;
        if (State() == detail::RecordState::kJoined) return true;
        for (const auto& row : rows) {
            if (row.id != osd_id || !row.in) continue;
            detail::Json request;
            request[detail::cmd::Op] = std::string(detail::cmd::MarkOut);
            child->call(request, config.request_timeout);
            return false;
        }
        return true;
    });
    worker = std::move(child);
}

void KVNode::AddToCluster()
{
    namespace cmd = detail::cmd;
    namespace stage = detail::stage;
    if (pool.empty()) throw std::logic_error("Node has no configured pool");
    if (const auto reason = cluster.Records().AdmitJoin(id); !reason.empty())
        throw std::runtime_error("controller refused to add node " + std::to_string(id) + ": " +
                                 reason);

    auto& agent = Worker();
    auto timeout = cluster.config.request_timeout;
    auto& sync = cluster.sync;
    sync.Process(id, stage::AddBegin);
    {
        agent.call(
            {
                {cmd::Op, cmd::CreatePool},
                {"pool",  pool           },
                {"ids",   {osd_id}       }
        },
            timeout);
        sync.Process(id, stage::AddAfterCreateRoot);
        for (const auto& ns : namespaces)
            agent.call(
                {
                    {cmd::Op, cmd::CreateNamespace},
                    {"pool",  pool                },
                    {"ns",    ns                  }
            },
                timeout);
        sync.Process(id, stage::AddAfterCreateNamespaces);
    }
    // Mark in first: a recorded membership without an in OSD would be a lie,
    // and a later reconciliation would refuse to fix it.
    Command(cmd::MarkIn);
    detail::RecordRow row;
    if (!cluster.Records().Get(id, &row)) throw std::logic_error("Node has no record");
    row.state = detail::RecordState::kJoined;
    try {
        cluster.Records().Upsert(row);
    } catch (...) {
        Command(cmd::MarkOut);
        throw;
    }
    sync.Process(id, stage::AddEnd);
}

void KVNode::RemoveFromCluster()
{
    namespace cmd = detail::cmd;
    namespace stage = detail::stage;
    if (pool.empty()) throw std::logic_error("Node has no configured pool");
    if (const auto reason = cluster.Records().AdmitLeave(id); !reason.empty())
        throw std::runtime_error("controller refused to remove node " + std::to_string(id) + ": " +
                                 reason);

    auto& agent = Worker();
    auto timeout = cluster.config.request_timeout;
    auto& sync = cluster.sync;
    sync.Process(id, stage::RemoveBegin);
    {
        Command(cmd::CrushRemove);
        sync.Process(id, stage::RemoveAfterCrushRemove);
        sync.Process(id, stage::RemoveBeforeCheckRootEmpty);
        bool empty = agent
                         .call(
                             {
                                 {cmd::Op, cmd::CheckRootEmpty},
                                 {"pool",  pool               }
        },
                             timeout)
                         .get<bool>();
        sync.Process(id, stage::RemoveAfterCheckRootEmpty, empty);
        if (empty) {
            sync.Process(id, stage::RemoveBeforeDeleteNamespaces);
            for (const auto& ns : namespaces)
                agent.call(
                    {
                        {cmd::Op, cmd::DeleteNamespace},
                        {"pool",  pool                },
                        {"ns",    ns                  }
                },
                    timeout);
            sync.Process(id, stage::RemoveAfterDeleteNamespaces);
            // Already detached. Never issue another global OSD removal during root cleanup.
            agent.call(
                {
                    {cmd::Op, cmd::DeletePool      },
                    {"pool",  pool                 },
                    {"ids",   detail::Json::array()}
        },
                timeout);
        }
    }
    sync.Process(id, stage::RemoveBeforeMarkOut);
    Command(cmd::MarkOut);
    // An ordinary scale-in keeps the identity; only the record changes.
    detail::RecordRow row;
    if (!cluster.Records().Get(id, &row)) throw std::logic_error("Node has no record");
    row.state = detail::RecordState::kRegistered;
    cluster.Records().Upsert(row);
    sync.Process(id, stage::RemoveEnd);
}

void KVNode::Retire()
{
    if (const auto reason = cluster.Records().AdmitRetire(id); !reason.empty())
        throw std::runtime_error("controller refused to retire node " + std::to_string(id) + ": " +
                                 reason);
    Command(detail::cmd::Retire);
    detail::RecordRow row;
    if (!cluster.Records().Get(id, &row)) throw std::logic_error("Node has no record");
    row.state = detail::RecordState::kStandalone;
    cluster.Records().Upsert(row);
}

void KVNode::Purge()
{
    if (const auto reason = cluster.Records().AdmitPurge(id); !reason.empty())
        throw std::runtime_error("controller refused to purge node " + std::to_string(id) + ": " +
                                 reason);
    detail::RecordRow released_row;
    if (!cluster.Records().Get(id, &released_row))
        throw std::logic_error("Node has no record");
    Command(detail::cmd::Purge);

    // The released identity is dropped; the next start picks a fresh UUID.
    released_row.state = detail::RecordState::kPurged;
    released_row.osd_id = -1;
    released_row.uuid.clear();
    released_row.key.clear();
    cluster.Records().Upsert(released_row);
    osd_id = -1;
    // The released identity is gone; a later start registers a new one.
    Stop();
}

void KVNode::Reconcile()
{
    if (osd_id < 0 || State() == detail::RecordState::kJoined) return;
    for (const auto& row : cluster.Admin().GetOsdStatus()) {
        if (row.id != osd_id || !row.in) continue;
        // A retired agent refuses monitor commands, so the controller marks the
        // OSD out through its own path.
        if (IsRunning()) {
            try {
                Command(detail::cmd::MarkOut);
                return;
            } catch (const std::exception&) {
            }
        }
        cluster.Admin().MarkOut(osd_id);
        return;
    }
}

void KVNode::Stop() { worker.reset(); }
void KVNode::Restart()
{
    Stop();
    Start();
}

void KVNode::Suspend() { Worker().Signal(SIGSTOP); }
void KVNode::Resume() { Worker().Signal(SIGCONT); }
void KVNode::Kill()
{
    Worker().Signal(SIGKILL);
    worker.reset();
}

void KVNode::Command(std::string_view op)
{
    detail::Json request;
    request[detail::cmd::Op] = std::string(op);
    Worker().call(request, cluster.config.request_timeout);
}

void KVNode::StartHeartbeat() { Command(detail::cmd::StartHeartbeat); }
void KVNode::StopHeartbeat() { Command(detail::cmd::StopHeartbeat); }
void KVNode::MarkIn() { cluster.Admin().MarkIn(osd_id); }
void KVNode::MarkOut() { Command(detail::cmd::MarkOut); }
}  // namespace ucm::kv::simulator
