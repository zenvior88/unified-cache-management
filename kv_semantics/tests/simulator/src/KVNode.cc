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

#include <fstream>
#include "KVCluster.h"
#include "detail/AgentCommand.h"
#include "detail/CephAdminAdapter.h"
#include "detail/Process.h"

namespace ucm::kv::simulator {
namespace {
std::string uuid()
{
    std::string value;
    if (!(std::ifstream("/proc/sys/kernel/random/uuid") >> value))
        throw std::runtime_error("UUID unavailable");
    return value;
}

bool IsReady(const std::vector<detail::OsdStatus>& rows, int id, std::string_view endpoint,
             bool requireIn)
{
    for (const auto& row : rows) {
        if (row.id != id) continue;
        if (!row.up || (requireIn && !row.in)) return false;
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
}

KVNode::~KVNode() = default;
bool KVNode::IsRunning() const { return worker && worker->running(); }
int KVNode::Pid() const { return IsRunning() ? worker->pid() : -1; }
detail::Process& KVNode::Worker()
{
    if (!IsRunning()) throw std::logic_error("Node is not running");
    return *worker;
}

void KVNode::Start()
{
    if (IsRunning()) return;
    auto& s = cluster.config;
    auto& admin = cluster.Admin();
    auto endpoint = ip + ":" + std::to_string(s.port);
    auto label = "node-" + std::to_string(id);
    if (key.empty()) {
        uid = uuid();
        key = admin.CreateOsd(id, uid);
    }
    std::vector<std::string> argv{(detail::resources() / "kv-osd-agent-worker").string(),
                                  s.agentLibrary.string()};
    auto child =
        std::make_unique<detail::Process>(cluster.directory->path, label, argv, s.shutdown, true);
    child->call(
        {
            {"id",        id                },
            {"uuid",      uid               },
            {"key",       key               },
            {"host",      admin.GetMonHost()},
            {"address",   endpoint          },
            {"heartbeat", s.heartbeat       }
    },
        s.request);
    auto wait = [&](bool requireIn) {
        detail::WaitFor(s.poll, s.startup, label + (requireIn ? " IN" : " UP"), [&] {
            if (!child->running()) throw std::runtime_error(label + " exited");
            return IsReady(admin.GetOsdStatus(), id, endpoint, requireIn);
        });
    };
    wait(false);
    admin.MarkIn(id);
    wait(true);
    worker = std::move(child);
}

void KVNode::Stop() { worker.reset(); }
void KVNode::Restart()
{
    Stop();
    Start();
}

void KVNode::Command(std::string_view op)
{
    detail::Json request;
    request[detail::cmd::Op] = std::string(op);
    Worker().call(request, cluster.config.request);
}

void KVNode::StopHeartbeat() { Command(detail::cmd::StopHeartbeat); }
void KVNode::StartHeartbeat() { Command(detail::cmd::StartHeartbeat); }
void KVNode::MarkOut() { Command(detail::cmd::MarkOut); }
}  // namespace ucm::kv::simulator
