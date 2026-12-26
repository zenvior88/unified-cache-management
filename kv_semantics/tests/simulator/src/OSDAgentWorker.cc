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

#include <future>
#include <string>
#include <string_view>
#include "KVAgent.h"
#include "detail/AgentCommand.h"
#include "detail/AgentWorker.h"

namespace {
namespace cmd = ucm::kv::simulator::detail::cmd;

void completed(int32_t rc, void* context)
{
    static_cast<std::promise<int>*>(context)->set_value(rc);
}

// Runs one asynchronous ABI call and waits for its callback.
int32_t Await(int32_t dispatched, std::future<int>& result)
{
    if (dispatched != 0) { return dispatched; }
    return result.get();
}

void operate(kv_agent_handle* agent, const Json& msg)
{
    const std::string_view op = msg.at(cmd::Op).get_ref<const std::string&>();
    if (op == cmd::StopHeartbeat) return check(API(kv_agent_stop_heartbeat)(agent));
    if (op == cmd::StartHeartbeat) return check(API(kv_agent_start_heartbeat)(agent));
    // The owner enforces the timeout. Never free a pending callback context.
    std::promise<int> done;
    auto result = done.get_future();
    if (op == cmd::MarkOut) {
        check(API(kv_agent_osd_out_async)(agent, completed, &done));
    } else if (op == cmd::MarkIn) {
        check(API(kv_agent_osd_in_async)(agent, completed, &done));
    } else if (op == cmd::CrushRemove) {
        check(API(kv_agent_osd_crush_rm_async)(agent, completed, &done));
    } else if (op == cmd::CreatePool || op == cmd::DeletePool) {
        auto pool = msg.at("pool").get<std::string>();
        auto ids = msg.at("ids").get<std::vector<int32_t>>();
        auto fn = op == cmd::CreatePool ? API(kv_agent_create_crush_root_async)
                                        : API(kv_agent_delete_crush_root_async);
        check(fn(agent, pool.data(), pool.size(), ids.data(), ids.size(), completed, &done));
    } else if (op == cmd::CreateNamespace || op == cmd::DeleteNamespace) {
        auto pool = msg.at("pool").get<std::string>();
        auto ns = msg.at("ns").get<std::string>();
        auto fn = op == cmd::CreateNamespace ? API(kv_agent_create_ceph_pool_async)
                                             : API(kv_agent_delete_ceph_pool_async);
        check(fn(agent, pool.data(), pool.size(), ns.data(), ns.size(), completed, &done));
    } else if (op == cmd::Retire) {
        check(Await(API(kv_agent_retire_async)(agent, completed, &done), result));
        return;
    } else if (op == cmd::Purge) {
        check(Await(API(kv_agent_purge_osd_async)(agent, completed, &done), result));
        return;
    } else {
        throw std::runtime_error("Unsupported command");
    }
    check(result.get());
}

// The simulator plays the controller side: it passes the identity it wants the
// agent to run, or asks the monitor for one, and it keeps what comes back.
void osd(int fd, const Json& msg)
{
    if (API(kv_agent_get_abi_version)() != KV_OSD_AGENT_ABI_VERSION)
        throw std::runtime_error("OSD ABI mismatch");
    kv_osd_agent_config cfg{};
    cfg.dpu_id = msg.at("dpu").get<uint32_t>();
    cfg.mon_host = text(msg, "host");
    cfg.osd_id = msg.at("osdId").get<int32_t>();
    cfg.osd_uuid = text(msg, "uuid");
    cfg.osd_keyring = msg.at("key").is_null() ? nullptr : text(msg, "key");
    cfg.register_name = text(msg, "registerName");
    cfg.register_key = text(msg, "registerKey");
    cfg.addrs = text(msg, "address");
    cfg.osd_mon_heartbeat_interval = msg.at("heartbeat").get<unsigned>();
    auto destroy = API(kv_agent_destroy);
    std::unique_ptr<kv_agent_handle, decltype(destroy)> agent(API(kv_agent_create)(), destroy);
    if (!agent) throw std::runtime_error("Cannot create OSD Agent");
    // The identity comes back from init; the worker only remembers it for the
    // controller side, which is the one that stores it.
    kv_agent_identity identity{};
    check(API(kv_agent_init)(agent.get(), &cfg, KV_OSD_AGENT_ABI_VERSION, sizeof cfg, &identity));
    check(API(kv_agent_start_heartbeat)(agent.get()));
    serve(fd, [&](const Json& request) {
        const std::string_view op = request.at(cmd::Op).get_ref<const std::string&>();
        if (op == cmd::Identity) {
            return Json{
                {"osd",  identity.osd_id     },
                {"uuid", identity.osd_uuid   },
                {"key",  identity.osd_keyring}
            };
        }
        if (op == cmd::CheckRootEmpty) {
            auto pool = request.at("pool").get<std::string>();
            bool empty = false;
            std::promise<int> done;
            auto result = done.get_future();
            check(API(kv_agent_is_crush_root_empty_async)(agent.get(), pool.data(), pool.size(),
                                                          &empty, completed, &done));
            check(result.get());
            return Json(empty);
        }
        operate(agent.get(), request);
        return Json(true);
    });
}

}  // namespace
int main(int argc, char** argv) { return runWorker(argc, argv, osd); }
