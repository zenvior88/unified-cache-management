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
 */
// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include <algorithm>
#include <atomic>
#include <boost/asio/steady_timer.hpp>
#include <boost/system/error_code.hpp>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <queue>
#include <random>
#include <set>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <system_error>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>
#include "AgentLogger.h"
#include "KVAgentImpl.h"
#include "common/async/context_pool.h"
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/ceph_json.h"
#include "common/ceph_mutex.h"
#include "common/common_init.h"
#include "common/config.h"
#include "common/errno.h"
#include "include/ceph_assert.h"
#include "include/encoding.h"
#include "messages/MOSDBeacon.h"
#include "messages/MOSDBoot.h"
#include "messages/MOSDMap.h"
#include "messages/MOSDPGCreate2.h"
#include "messages/MOSDPGCreated.h"
#include "messages/MMonGetOSDMap.h"
#include "mon/MonClient.h"
#include "msg/Messenger.h"
#include "osd/OSDMap.h"
#include "osd/osd_types.h"

namespace agent {

namespace {

// Boot 指数退避参数（编译期宏常量, 不通过C ABI配置传入）
constexpr int BOOT_RETRY_DELAY = 5;       // 秒, Boot 重试初始等待时间
constexpr int BOOT_RETRY_MAX_DELAY = 60;  // 秒, Boot 重试等待上限
constexpr int MON_DISCONNECT_DOWN_THRESHOLD_SEC = 900;
// init 失败自愈窗口内重建通信层的重试间隔
constexpr int INIT_RETRY_INTERVAL_SEC = 60;
// OSD Agent 固定监听端口, 配置未指定端口时使用此值
constexpr int KV_OSD_AGENT_DEFAULT_PORT = 6800;
constexpr uint32_t KV_OSD_AGENT_NONCE = 0;
// 创建 kv 命名空间 pool 时使用的 pg_num 固定值
constexpr int KV_OSD_AGENT_PG_NUM = 4;
constexpr int OSDMAP_CHECK_INTERVAL_SEC = 30;

std::string make_crush_root_name(std::string_view kv_pool)
{
    return std::string(kv_pool) + "-root";
}

std::string make_crush_rule_name(std::string_view kv_pool)
{
    return std::string(kv_pool) + "-rule";
}

// Append the KV Pool byte length to distinguish (a-b, c) from (a, b-c).
std::string make_ceph_pool_name(std::string_view kv_pool, std::string_view kv_ns)
{
    if (kv_pool.empty() || kv_ns.empty()) { return {}; }
    return std::string(kv_pool) + '-' + std::string(kv_ns) + '-' + std::to_string(kv_pool.size()) +
           "-pool";
}

int parse_public_addrs(const std::string& value, entity_addrvec_t* result,
                       AgentLogger* logger = nullptr)
{
    if (value.empty() || !result) { return -EINVAL; }

    entity_addrvec_t parsed;
    size_t begin = 0;
    while (begin < value.size()) {
        const auto comma = value.find(',', begin);
        const auto token = value.substr(begin, comma - begin);
        if (token.empty()) { return -EINVAL; }

        entity_addr_t address;
        if (!address.parse(token) || !address.is_ip()) {
            if (logger) {
                AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                          "parse_public_addrs: failed to parse '" + token + "'");
            }
            return -EINVAL;
        }
        address.set_type(entity_addr_t::TYPE_MSGR2);
        // 配置未指定端口时固定使用 6800, 确保 Client Agent 能从 OSDMap
        // 中获取到可连接的地址.
        if (address.get_port() == 0) { address.set_port(KV_OSD_AGENT_DEFAULT_PORT); }
        if (std::find(parsed.v.begin(), parsed.v.end(), address) != parsed.v.end()) {
            return -EINVAL;
        }
        parsed.v.push_back(address);

        if (comma == std::string::npos) { break; }
        begin = comma + 1;
        if (begin == value.size()) { return -EINVAL; }
    }

    result->v = std::move(parsed.v);
    return 0;
}

std::string format_addrs(const entity_addrvec_t& addrs)
{
    std::string result;
    for (const auto& addr : addrs.v) {
        if (!result.empty()) { result += ", "; }
        result += addr.get_legacy_str();
    }
    return result;
}

enum class AgentState {
    DOWN,       // 初始状态 / 已知自身被 MON 标 down
    BOOT_SENT,  // 已发 MOSDBoot, 等待 OSDMap确认
    ACTIVE,     // MON 已确认 up, 周期发 MOSDBeacon
};

class KVOSDMapDispatcher final : public Dispatcher {
public:
    KVOSDMapDispatcher(CephContext* cct, MonClient* monc, AgentLogger* logger, int osd_id,
                       std::function<void(epoch_t, bool)> notify_osdmap)
        : Dispatcher(cct),
          monc(monc),
          logger(logger),
          osd_id(osd_id),
          notify_osdmap(std::move(notify_osdmap))
    {
    }

    bool ms_dispatch(Message* m) override
    {
        const auto peer_type = m->get_connection()->get_peer_type();
        if (peer_type == CEPH_ENTITY_TYPE_CLIENT && m->get_type() == CEPH_MSG_OSD_MAP) {
            auto* request = static_cast<MOSDMap*>(m);
            if (request->maps.empty() && request->incremental_maps.empty() &&
                request->get_data_len() == sizeof(epoch_t)) {
                return handle_get_osdmap_request(request);
            }
        }
        // AUTH_NONE clients can pull maps, but only MON can send control messages.
        if (peer_type != CEPH_ENTITY_TYPE_MON || !m->get_source().is_mon()) {
            m->put();
            return true;
        }
        switch (m->get_type()) {
            case CEPH_MSG_OSD_MAP: return handle_osdmap(static_cast<MOSDMap*>(m));
            case MSG_OSD_PG_CREATE2: return handle_pg_create(static_cast<MOSDPGCreate2*>(m));
            default:
                AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                          "received unsupported message type=" + std::to_string(m->get_type()));
                return false;
        }
    }

    epoch_t get_osdmap_epoch() const
    {
        std::lock_guard l(lock);
        return osdmap.get_epoch();
    }

    epoch_t get_last_pg_create_epoch() const
    {
        std::lock_guard l(lock);
        return last_pg_create_epoch;
    }

    void quiesce()
    {
        std::lock_guard l(lock);
        quiesced = true;
    }

    bool ms_handle_reset(Connection* c) override
    {
        log_connection(c, "reset", ::agent::LogLevel::WARNING);
        return false;
    }

    void ms_handle_connect(Connection* c) override
    {
        log_connection(c, "connected", ::agent::LogLevel::INFO);
    }

    void ms_handle_accept(Connection* c) override
    {
        log_connection(c, "accepted", ::agent::LogLevel::INFO);
    }

    bool ms_handle_fast_authentication(Connection*) override
    {
        // Accept the connection once the authorizer has been verified by
        // MonClient::handle_auth_request.  Returning false here would cause
        // a valid authorizer to be treated as a failure.
        return true;
    }

    void ms_handle_remote_reset(Connection* c) override
    {
        log_connection(c, "remote_reset", ::agent::LogLevel::WARNING);
    }

    bool ms_handle_refused(Connection* c) override
    {
        log_connection(c, "refused", ::agent::LogLevel::ERROR);
        return false;
    }

private:
    void log_connection(Connection* c, const char* event, ::agent::LogLevel level) const
    {
        const auto peer = ceph_entity_type_name(c->get_peer_type());
        AGENT_LOG(logger, level,
                  "[CONN] osd=" + std::to_string(osd_id) + " event=" + event +
                      " peer_type=" + peer + " peer=" + c->get_peer_addr().get_legacy_str());
    }

    bool handle_osdmap(MOSDMap* msg)
    {
        std::lock_guard l(lock);

        if (quiesced) {
            msg->put();
            return true;
        }

        if (msg->fsid != osdmap.get_fsid() && osdmap.get_epoch() != 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "ignoring OSD map for a foreign fsid");
            msg->put();
            return true;
        }

        for (epoch_t e = osdmap.get_epoch() + 1; e <= msg->get_last(); ++e) {
            auto full = msg->maps.find(e);
            if (full != msg->maps.end()) {
                OSDMap next;
                next.decode(full->second);
                OSDMap::dedup(&osdmap, &next);
                osdmap.deepish_copy_from(next);

                // A full map at epoch e resets the baseline.  Incrementals
                // with epoch < e can no longer form a continuous chain, so
                // trim them from the cache.
                auto it = cached_incrementals.begin();
                while (it != cached_incrementals.end() && it->first < e) {
                    it = cached_incrementals.erase(it);
                }
                continue;
            }

            auto inc = msg->incremental_maps.find(e);
            if (inc != msg->incremental_maps.end() && osdmap.get_epoch() == e - 1) {
                OSDMap::Incremental incremental(inc->second);
                osdmap.apply_incremental(incremental);

                // Cache the raw incremental bufferlist for serving Compute
                // Agent requests with incremental responses.
                cached_incrementals[e] = inc->second;
            }
        }

        // Invalidate the cached full encoding - the local OSDMap has
        // changed, so any previously encoded full map is stale.
        cached_full.epoch = 0;
        cached_full.bl.clear();

        // We should check osdmap.is_up(osd_id) because if this osd was marked down by
        // monitor, it can still receive osdmap but all the heartbeat(beacon msg) from it
        // will be ignored by monitor. This down OSD MUST resend BOOT message so can it
        // be marked up. This process should be finished in DFX story.
        notify_osdmap(osdmap.get_epoch(), osdmap.exists(osd_id) && osdmap.is_up(osd_id));
        if (osdmap.get_epoch() != 0) {
            // Record the applied epoch so MonClient can resume subscriptions after reconnect.
            monc->sub_got("osdmap", osdmap.get_epoch());
        }
        msg->put();
        return true;
    }

    bool handle_pg_create(MOSDPGCreate2* msg)
    {
        std::lock_guard l(lock);

        if (quiesced) {
            msg->put();
            return true;
        }

        last_pg_create_epoch = std::max(last_pg_create_epoch, msg->epoch);

        for (const auto& entry : msg->pgs) {
            const auto& pgid = entry.first;
            created_pgs.insert(pgid);
            monc->send_mon_message(new MOSDPGCreated(pgid.pgid));
        }
        AGENT_LOG(logger, ::agent::LogLevel::INFO,
                  "acknowledged PG creates epoch=" + std::to_string(msg->epoch) +
                      " count=" + std::to_string(msg->pgs.size()));

        msg->put();
        return true;
    }

    bool handle_get_osdmap_request(MOSDMap* req)
    {
        std::lock_guard l(lock);

        if (quiesced) {
            req->put();
            return true;
        }

        // Decode current_epoch from the data bufferlist.
        epoch_t client_epoch = 0;
        {
            auto p = req->get_data().cbegin();
            ceph::decode(client_epoch, p);
        }
        epoch_t cur_epoch = osdmap.get_epoch();

        auto reply = ceph::make_message<MOSDMap>();
        reply->fsid = osdmap.get_fsid();

        reply->newest_map = cur_epoch;
        if (client_epoch < cur_epoch) {
            // Try to build an incremental response: check whether every
            // incremental from client_epoch+1 to cur_epoch is cached.
            bool can_incremental = client_epoch != 0;
            for (epoch_t e = client_epoch + 1; can_incremental && e <= cur_epoch; ++e) {
                if (cached_incrementals.find(e) == cached_incrementals.end()) {
                    can_incremental = false;
                    break;
                }
            }

            if (can_incremental) {
                for (epoch_t e = client_epoch + 1; e <= cur_epoch; ++e) {
                    reply->incremental_maps[e] = cached_incrementals[e];
                }
            } else {
                // Full fallback: send the complete OSDMap encoding.
                if (cached_full.epoch == cur_epoch && cached_full.bl.length() != 0) {
                    // Reuse the cached full encoding.
                    reply->maps[cur_epoch] = cached_full.bl;
                } else {
                    ceph::buffer::list bl;
                    osdmap.encode(bl, CEPH_FEATURES_ALL | CEPH_FEATURE_RESERVED);
                    reply->maps[cur_epoch] = bl;
                    cached_full.epoch = cur_epoch;
                    cached_full.bl = bl;
                }
            }
        }

        const int sent = req->get_connection()->send_message2(std::move(reply));
        if (sent < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                      "[OSDMAP] reply failed peer=" +
                          req->get_connection()->get_peer_addr().get_legacy_str() +
                          " rc=" + std::to_string(sent));
        }
        req->put();
        return true;
    }

    MonClient* monc;
    AgentLogger* logger;
    int osd_id;
    std::function<void(epoch_t, bool)> notify_osdmap;
    mutable ceph::mutex lock = ceph::make_mutex("KVOSDMapDispatcher::lock");
    OSDMap osdmap;
    epoch_t last_pg_create_epoch = 0;
    std::set<spg_t> created_pgs;
    bool quiesced = false;

    // Cached incremental maps received from MON (epoch -> raw buffer).
    // Used to build incremental responses for Compute Agent requests.
    std::map<epoch_t, ceph::buffer::list> cached_incrementals;

    // Cached full OSDMap encoding to avoid repeated encode() calls.
    struct {
        epoch_t epoch = 0;
        ceph::buffer::list bl;
    } cached_full;
};

class KVOSDAgent final : public KVAgentImpl {
public:
    ~KVOSDAgent() override
    {
        stop_heal_thread();
        shutdown();
        async_worker_stop();
    }

    int32_t check_listen_port_available(const entity_addrvec_t& addrs)
    {
        AGENT_LOG(
            logger, ::agent::LogLevel::INFO,
            "checking listen port availability for " + std::to_string(addrs.v.size()) + " addr(s)");
        for (const auto& addr : addrs.v) {
            if (!addr.is_ip()) { continue; }
            const sockaddr* sa = addr.get_sockaddr();
            int fd = ::socket(sa->sa_family, SOCK_STREAM, 0);
            if (fd < 0) { continue; }
            int opt = 1;
            ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
            int bind_ret = ::bind(fd, sa, addr.get_sockaddr_len());
            int bind_errno = errno;
            ::close(fd);
            if (bind_ret == 0 || bind_errno != EADDRINUSE) { continue; }
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "listen port is already in use: " + addr.get_legacy_str() +
                          ", please check for a leftover agent instance or another process");
            return -EADDRINUSE;
        }
        return 0;
    }

    int init(const KVAgentConfig& config, AgentLogger* agent_logger) override
    {
        logger = agent_logger;
        const auto init_begin = std::chrono::steady_clock::now();
        const auto init_elapsed_ms = [&init_begin]() {
            return std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::steady_clock::now() - init_begin)
                .count();
        };
        AGENT_LOG(logger, ::agent::LogLevel::INFO,
                  "[INIT] osd=" + std::to_string(config.osd_id) +
                      " heartbeat_s=" + std::to_string(config.osd_mon_heartbeat_interval) +
                      " boot_delay_s=" + std::to_string(config.boot_beacon_delay));
        if (config.osd_id < 0 || config.mon_host.empty() || config.osd_key.empty() ||
            config.osd_uuid.empty() || config.osd_mon_heartbeat_interval == 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "invalid configuration: " + cpp_strerror(-EINVAL));
            return -EINVAL;
        }

        // The current ABI reserves one slot for a management IP or the shared-network marker.
        constexpr size_t business_begin = 1;
        entity_addrvec_t addrs;
        if (parse_public_addrs(config.addrs, &addrs, logger) < 0 ||
            addrs.v.size() <= business_begin ||
            (addrs.v.front().is_blank_ip() && addrs.v.front().get_family() != AF_INET) ||
            std::any_of(addrs.v.begin() + 1, addrs.v.end(),
                        [](const auto& addr) { return addr.is_blank_ip(); })) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "addrs requires a management IP (or 0.0.0.0) and at least one business IP");
            return -EINVAL;
        }

        heartbeat_interval = config.osd_mon_heartbeat_interval;
        bool reconfig_rebuild = false;
        {
            std::lock_guard l(state_lock);
            if (initialized || starting) {
                if (!config_changed(config, saved_config_)) {
                    AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                              "agent is already initialized: " + cpp_strerror(-EALREADY));
                    return -EALREADY;
                }
                reconfig_rebuild = true;
                if (reinitializing_) {
                    AGENT_LOG(logger, ::agent::LogLevel::INFO,
                              "external re-config during IP switch, requesting yield");
                    ip_switch_abort_requested_ = true;
                } else {
                    AGENT_LOG(logger, ::agent::LogLevel::INFO,
                              "init: external config changed, entering reconfig "
                              "rebuild, osd_id=" +
                                  std::to_string(config.osd_id) + ", addrs=" + config.addrs);
                }
            } else {
                starting = true;
                stopping = false;
            }
        }
        if (reconfig_rebuild) { return handle_config_change(config); }

        if (!reinitializing_) {
            saved_config_ = config;
            mon_source_index_ = 0;
        }
        auto public_addrs = prepare_public_addrs(addrs, business_begin);

        CephInitParameters init_params(CEPH_ENTITY_TYPE_OSD);
        init_params.name.set(CEPH_ENTITY_TYPE_OSD, std::to_string(config.osd_id));
        try {
            cct = boost::intrusive_ptr<CephContext>(
                common_preinit(init_params, CODE_ENVIRONMENT_LIBRARY, 0), false);
        } catch (const std::system_error& error) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "failed to create Ceph context: " + std::string(error.what()) + " (" +
                          std::to_string(error.code().value()) + ")");
            std::lock_guard l(state_lock);
            starting = false;
            const int value = error.code().value();
            return value > 0 ? -value : (value < 0 ? value : -EIO);
        }
        int r = config_ceph_context(config);
        if (r < 0) { return r; }
        common_init_finish(cct.get());

        poolctx = std::make_unique<ceph::async::io_context_pool>(
            cct->_conf.get_val<std::uint64_t>("osd_asio_thread_count"));
        poolctx->start(1);
        pool_started = true;

        // 独立于心跳定时器的 MON 连接监控定时器: 无论状态机处于何种状态,
        // 都周期检查 monc->is_connected(), 一旦发现断链立即触发 DPU IP 切换.
        mon_watch_timer = std::make_unique<boost::asio::steady_timer>(poolctx->get_io_context());
        osdmap_check_timer = std::make_unique<boost::asio::steady_timer>(poolctx->get_io_context());

        monc = std::make_shared<MonClient>(cct.get(), *poolctx);
        r = monc->build_initial_monmap();
        if (r < 0) { return fail_init(r, "failed to build initial monmap"); }

        const auto msg_type = cct->_conf.get_val<std::string>("ms_type");
        // Use nonce 0 so that Compute Agents connecting with the bare
        // address (no nonce) pass the handle_client_ident target_addr check.
        // A random nonce would cause the server to reject connections from
        // clients that don't know our nonce.
        messenger.reset(Messenger::create(cct.get(), msg_type, entity_name_t::OSD(config.osd_id),
                                          "kv_osd", KV_OSD_AGENT_NONCE));
        if (!messenger) { return fail_init(-ENOMEM, "failed to create messenger"); }

        // The shared Messenger prioritizes both MON traffic and OSDMap replies.
        messenger->set_socket_priority(SOCKET_PRIORITY_MIN_DELAY);

        r = check_listen_port_available(business_addrs_);
        if (r < 0) { return fail_init(r, "agent listen port is already in use"); }

        // Listen only on business endpoints. Keep the MON source first in the
        // advertised identity and all business endpoints available for msgr2 validation.
        r = messenger->bindv(business_addrs_, public_addrs);
        if (r < 0) { return fail_init(r, "failed to bind messenger"); }

        AGENT_LOG(logger, ::agent::LogLevel::INFO,
                  "[NETWORK] osd=" + std::to_string(config.osd_id) +
                      " mode=" + (addrs.v.front().is_blank_ip() ? "shared" : "split") +
                      " config_addrs=[" + config.addrs +
                      "] selected_mon_source=" + public_addrs.v.front().get_legacy_str() +
                      " candidate=" + std::to_string(mon_source_index_ + 1) + "/" +
                      std::to_string(mon_source_count_));

        // Allow Compute Agents (CEPH_ENTITY_TYPE_CLIENT) to connect and
        // send OSDMap requests.  stateless_server permits arbitrary
        // connect/disconnect/reconnect cycles.
        messenger->set_policy(CEPH_ENTITY_TYPE_CLIENT, Messenger::Policy::stateless_server(0));

        dispatcher = std::make_unique<KVOSDMapDispatcher>(
            cct.get(), monc.get(), logger, config.osd_id,
            [this](epoch_t epoch, bool up) { handle_osdmap(epoch, up); });
        monc->set_messenger(messenger.get());
        // MonClient handles both outbound MON CephX and inbound client AUTH_NONE.
        messenger->set_auth_client(monc.get());
        messenger->set_auth_server(monc.get());
        messenger->add_dispatcher_tail(dispatcher.get());
        messenger->start();
        messenger_started = true;

        monc->set_want_keys(CEPH_ENTITY_TYPE_MON | CEPH_ENTITY_TYPE_OSD);
        // Register the dispatcher so MonClient::handle_auth_request can call
        // ms_handle_fast_authentication after verifying the authorizer.
        monc->set_handle_authentication_dispatcher(dispatcher.get());
        r = monc->init();
        if (r < 0) { return fail_init(r, "monclient init failed"); }
        monc_started = true;

        AGENT_LOG(logger, ::agent::LogLevel::INFO,
                  "authenticating osd." + std::to_string(config.osd_id) + " (timeout " +
                      std::to_string(KV_AGENT_MON_AUTH_TIMEOUT_SECONDS) + " seconds)");
        r = monc->authenticate(KV_AGENT_MON_AUTH_TIMEOUT_SECONDS);
        if (r < 0) { return fail_init(r, "[AUTH] MON CephX authentication failed"); }

        // Preserve the OSD's CephX service-key readiness check on init and rebuild.
        // Client AUTH_NONE does not change the OSD principal used with MON.
        r = monc->wait_auth_rotating(KV_AGENT_MON_AUTH_TIMEOUT_SECONDS);
        if (r < 0) {
            return fail_init(r, "[AUTH] failed to obtain rotating CephX service keys from MON");
        }

        superblock.cluster_fsid = monc->get_fsid();
        superblock.osd_fsid = cct->_conf->osd_uuid;
        if (superblock.osd_fsid.is_zero()) {
            return fail_init(-EINVAL, "osd_uuid must be configured");
        }
        superblock.whoami = config.osd_id;
        superblock.current_epoch = 0;
        superblock.weight = 1.0;
        boot_addrs = messenger->get_myaddrs();

        monc->sub_want("osdmap", 0, 0);
        monc->sub_want("osd_pg_creates", dispatcher->get_last_pg_create_epoch(), 0);
        monc->renew_subs();
        check_osdmap_version({});  // Recover immediately if the initial map is missing.

        boot_beacon_delay = std::chrono::seconds(config.boot_beacon_delay);
        // 退避参数为编译期宏常量 BOOT_RETRY_DELAY/BOOT_RETRY_MAX_DELAY, 不从 config 读取
        {
            std::lock_guard l(state_lock);
            initialized = true;
            starting = false;
            // First successful init marks the agent as externally initialized
            // stays true even if re-init by ip rotate.
            externally_initialized_ = true;
            timeout_down_fired_ = false;
        }
        clear_healing_state();
        AGENT_LOG(logger, ::agent::LogLevel::INFO,
                  "[INIT] ready osd=" + std::to_string(config.osd_id) +
                      " cost_ms=" + std::to_string(init_elapsed_ms()));
        return 0;
    }

    bool is_initialized() const override
    {
        std::lock_guard l(state_lock);
        // Report only whether the external caller has performed the first init
        // (externally_initialized_), which is different from the internal initialized flag.
        return externally_initialized_;
    }

    // after MOSDBoot sent, and received OSDMap from MON will the hb start.
    int start_heartbeat() override
    {
        std::lock_guard l(state_lock);
        if (!initialized) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "agent is not initialized: " + cpp_strerror(-ENOTCONN));
            return -ENOTCONN;
        }
        if (stopping) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "agent is stopping: " + cpp_strerror(-ESHUTDOWN));
            return -ESHUTDOWN;
        }
        if (heartbeat_running) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "heartbeat is already running: " + cpp_strerror(-EALREADY));
            return -EALREADY;
        }

        heartbeat_running = true;
        // 外部显式 start 即视为恢复, 清除"手动停止"标志 (IP 切换后不再被跳过)
        heartbeat_manually_stopped_ = false;
        heartbeat_timer = std::make_unique<boost::asio::steady_timer>(poolctx->get_io_context());
        // 状态机初始化
        state = AgentState::DOWN;
        awaiting_first_boot_ = true;
        current_retry_delay = std::chrono::seconds{0};
        // 首次启动 / IP 切换后重启: 都要尽快发 boot.
        // boot_beacon_delay 在切换时被置 0, 保证重新 boot 无 delay.
        if (boot_beacon_delay.count() > 0 && !self_healing_) {
            arm_boot();
        } else {
            // 直接进入 boot 发送路径 (不等待 boot_beacon_delay)
            send_boot();
        }
        // 启动 MON 连接监控, 检测断链并触发 IP 切换
        mon_was_connected_ = false;
        arm_mon_watch();
        AGENT_LOG(logger, ::agent::LogLevel::INFO, "OSD boot timer started");
        return 0;
    }

    int stop_heartbeat() override
    {
        std::lock_guard l(state_lock);
        if (!initialized) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "agent is not initialized: " + cpp_strerror(-ENOTCONN));
            return -ENOTCONN;
        }
        if (stopping) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "agent is stopping: " + cpp_strerror(-ESHUTDOWN));
            return -ESHUTDOWN;
        }
        if (!heartbeat_running) {
            // 已处于停止状态，幂等成功
            return 0;
        }
        // cancel触发operation_aborted, handle_heartbeat提前返回且不再加入调度
        heartbeat_timer->cancel();
        heartbeat_running = false;
        state = AgentState::DOWN;
        awaiting_first_boot_ = false;
        // 标记手动停止: IP切换重启后不再自动恢复，需外部显式start_heartbeat
        heartbeat_manually_stopped_ = true;
        AGENT_LOG(logger, ::agent::LogLevel::INFO, "OSD heartbeat stopped");
        return 0;
    }

    bool kv_agent_is_online() override
    {
        bool selfHealing = false;
        {
            std::lock_guard l(state_lock);
            selfHealing = self_healing_;
        }
        bool online = selfHealing;
        online = online || (initialized && !stopping && state == AgentState::ACTIVE);
        online = online || (initialized && !stopping && state == AgentState::BOOT_SENT);
        online = online || (initialized && !stopping && heartbeat_running &&
                            state == AgentState::DOWN && awaiting_first_boot_);
        AGENT_LOG(logger, ::agent::LogLevel::INFO,
                  "kv_agent_is_online: initialized=" + std::to_string(initialized) +
                      ", stopping=" + std::to_string(stopping) +
                      ", state=" + std::to_string(static_cast<int>(state)) +
                      ", awaiting_first_boot=" + std::to_string(awaiting_first_boot_) +
                      ", self_healing=" + std::to_string(selfHealing) +
                      " -> online=" + std::to_string(online));
        return online;
    }

    // 添加 root
    // CRUSH root创建含参数校验、OSDMap获取, CrushWrapper操作等完整流程
    // NOLINTBEGIN(huge_method)
    int32_t kv_agent_create_crush_root_impl(char* kvPoolName, uint32_t nameLen, int32_t* osdIdList,
                                            uint32_t listSize)  // NOLINT(g.STD.02-cpp)
    {
        if (kvPoolName == nullptr || strnlen(kvPoolName, nameLen + 1) != nameLen) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Invalid kvPoolName");
            return -1;
        }
        if (listSize > 0 && osdIdList == nullptr) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Invalid osdIdList");
            return -1;
        }

        // -------- 连接集群 --------
        // --------使用已认证的 monc --------
        // 查询集群中所有已存在的 OSD
        ceph::bufferlist outbl;
        std::string outs;
        int32_t ret = mon_command_sync({R"({"prefix": "osd ls"})"}, &outbl, &outs);
        if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "Failed to query OSD list: ret=" + std::to_string(ret) + " outs=" + outs);
            return ret;
        }
        std::string osd_list_str = outbl.to_str();
        ret = checkOsdInCluster(osd_list_str, osdIdList, listSize);
        if (ret < 0) { return -1; }
        AGENT_LOG(logger, ::agent::LogLevel::INFO,
                  "All " + std::to_string(listSize) + " OSDs verified to exist in cluster");

        const auto rootName = make_crush_root_name(kvPoolName);
        const auto ruleName = make_crush_rule_name(kvPoolName);

        // -------- 1. 创建 root bucket --------
        ret = mon_command_sync({std::string("{\"prefix\": \"osd crush add-bucket\", \"name\": \"") +
                                rootName + "\", \"type\": \"root\"}"},
                               &outbl, &outs);
        // 已存在判断以 outs 为准, 移出 if (ret < 0):mon 对已存在 bucket 可能返回 0
        // 但 outs 带 "already exists", 仅凭 ret < 0 会漏判.
        bool root_exists =
            (outs.find("already exists") != std::string::npos ||
             outs.find("桶已存在") != std::string::npos || ret == -17);  // EEXIST 兜底

        if (root_exists) {
            AGENT_LOG(logger, ::agent::LogLevel::INFO,
                      "RUSH root already exists, continuing: " + outs);
        } else if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Failed to create CRUSH bucket: " + outs);
            return ret;
        } else {
            AGENT_LOG(logger, ::agent::LogLevel::INFO, "CRUSH root created: " + outs);
        }

        // -------- 2. 创建 rule 并绑定到该 root --------
        outbl.clear();
        outs.clear();
        // 命令格式: ceph osd crush rule create-simple <rule-name> <root> <type>
        ret = mon_command_sync(
            {std::string("{\"prefix\": \"osd crush rule create-simple\", \"name\": \"") + ruleName +
             "\", \"root\": \"" + rootName + "\", \"type\": \"host\"}"},
            &outbl, &outs);
        // 已存在判断以 outs 为准, 移出 if (ret < 0), 与 add-bucket 处理保持一致.
        bool rule_exists =
            (outs.find("already exists") != std::string::npos ||
             outs.find("规则已存在") != std::string::npos || ret == -17);  // EEXIST 兜底
        if (rule_exists) {  // 每次都检查一遍, 避免出现 root 创建了 rule 没创建的情况.
            AGENT_LOG(logger, ::agent::LogLevel::INFO,
                      "CRUSH rule already exists, continuing: " + outs);
        } else if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Failed to create rule: " + outs);
            return ret;
        } else {
            AGENT_LOG(logger, ::agent::LogLevel::INFO, "Rule created: " + outs);
        }

        // -------- 3. 将 OSD 移动到该 root --------
        ret = moveOsd(rootName, osdIdList, listSize);
        if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "Failed to move OSDs to CRUSH bucket: " + outs);
            return ret;
        }
        AGENT_LOG(logger, ::agent::LogLevel::INFO, "OSDs moved to root: " + rootName);
        // -------- 清理资源 --------
        outbl.clear();
        outs.clear();
        return 0;
    }
    // NOLINTEND(huge_method)

    // 删除 CRUSH Root 及对应 Rule,  to do: 基于 int32_t* osdIdList, uint32_t listSize 进行缩容,
    // 只有在root为空的情况进行删除。 CRUSH Root
    // 删除含多层效验、OSDMap同步、CrushWrapper遍历删除等完整流程 NOLINTBEGIN(huge_method,
    // huge_cyclomatic_complexity)
    int32_t kv_agent_delete_crush_root_impl(char* kvPoolName, uint32_t nameLen, int32_t* osdIdList,
                                            uint32_t listSize)  // NOLINT(g.STD.02-cpp)
    {
        // -------- 输入合法性检测 --------
        if (kvPoolName == nullptr || strnlen(kvPoolName, nameLen + 1) != nameLen) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Invalid kvPoolName");
            return -1;
        }
        if (listSize > 0 && osdIdList == nullptr) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Invalid osdIdList");
            return -1;
        }

        const auto rootName = make_crush_root_name(kvPoolName);
        const auto ruleName = make_crush_rule_name(kvPoolName);

        // -------- 使用已认证的 monc --------
        ceph::bufferlist outbl;
        std::string outs;

        // -------- 1. 获取 crush dump, 查找 root 及其下的 OSD --------
        outbl.clear();
        outs.clear();
        int32_t ret = mon_command_sync({R"({"prefix": "osd crush dump"})"}, &outbl, &outs);
        if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Failed to query crush dump: " + outs);
            return ret;
        }

        std::string crush_dump_output = outbl.to_str();

        // -------- 2. 解析 crush dump JSON, 找到目标 root --------
        // 查找 root bucket
        size_t root_name_pos = crush_dump_output.find("\"" + rootName + "\"");
        if (root_name_pos == std::string::npos) {
            AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                      "Root " + rootName + " does not exist in crush map");
            return 0;
        }

        // 找到 root 下面的 items 数组, 如果上面存在肯定是能看到的
        size_t items_start = crush_dump_output.find("\"items\"", root_name_pos);
        if (items_start == std::string::npos) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "Failed to find items in crush dump for root " + rootName);
            return -1;
        }

        // 提取 items 数组
        size_t bracket_start = crush_dump_output.find("[", items_start);
        size_t bracket_end = crush_dump_output.find("]", bracket_start);
        if (bracket_start == std::string::npos || bracket_end == std::string::npos) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "Failed to parse items array for root " + rootName);
            return -1;
        }
        std::string items_str =
            crush_dump_output.substr(bracket_start + 1, bracket_end - bracket_start - 1);

        // 解析 items 中的 OSD ID
        std::vector<int32_t> osds_in_root;
        size_t item_pos = 0;
        while ((item_pos = items_str.find("\"id\"", item_pos)) != std::string::npos) {
            size_t colon_pos = items_str.find(":", item_pos);
            size_t num_start = items_str.find_first_of("0123456789-", colon_pos);
            size_t num_end = items_str.find_first_of(",}]", num_start);
            std::string id_str = items_str.substr(num_start, num_end - num_start);
            try {
                int32_t osd_id = std::stoi(id_str);
                osds_in_root.push_back(osd_id);
            } catch (...) {
                // 忽略无效 ID
            }
            item_pos = num_end;
        }

        // -------- 3. 验证入参中的 OSD 是否都属于该 root --------
        for (uint32_t i = 0; i < listSize; ++i) {
            int32_t osd_id = osdIdList[i];
            bool found = false;
            for (size_t j = 0; j < osds_in_root.size(); ++j) {
                if (osds_in_root[j] == osd_id) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                          "OSD " + std::to_string(osd_id) + " does not belong to root " + rootName +
                              ", cannot remove");
            }
        }
        AGENT_LOG(logger, ::agent::LogLevel::INFO,
                  "All " + std::to_string(listSize) + " OSDs verified");

        // -------- 4. 从 crush map 中移除传入的 OSD --------
        for (uint32_t i = 0; i < listSize; ++i) {
            outbl.clear();
            outs.clear();
            int32_t osd_id = osdIdList[i];
            std::string osd_name = "osd." + std::to_string(osd_id);
            ret = mon_command_sync(
                {std::string("{\"prefix\": \"osd crush remove\", \"name\": \"") + osd_name + "\"}"},
                &outbl, &outs);
            if (ret < 0) {
                AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                          "Warning when removing osd." + std::to_string(osd_id) + ": " + outs);
            } else {
                AGENT_LOG(
                    logger, ::agent::LogLevel::INFO,
                    "Try to remove osd." + std::to_string(osd_id) + " from crush map: " + outs);
            }
        }

        // -------- 5. 重新获取 crush dump, 检查 root 是否为空 --------
        outbl.clear();
        outs.clear();
        ret = mon_command_sync({R"({"prefix": "osd crush dump"})"}, &outbl, &outs);
        if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "Failed to query crush dump after removal: " + outs);
            return ret;
        }

        crush_dump_output = outbl.to_str();
        root_name_pos = crush_dump_output.find("\"" + rootName + "\"");
        if (root_name_pos == std::string::npos) {
            // root 不存在了, 直接删除 rule
            AGENT_LOG(logger, ::agent::LogLevel::INFO,
                      "Root " + rootName + " no longer exists, proceeding to delete rule");
        } else {
            // 再次检查 items 是否为空
            items_start = crush_dump_output.find("\"items\"", root_name_pos);
            bracket_start = crush_dump_output.find("[", items_start);
            bracket_end = crush_dump_output.find("]", bracket_start);
            std::string items_str_after =
                crush_dump_output.substr(bracket_start + 1, bracket_end - bracket_start - 1);

            // 检查 items 数组是否为空（只有空白）
            bool root_empty = true;
            for (size_t i = 0; i < items_str_after.length(); ++i) {
                if (items_str_after[i] == '{') {
                    root_empty = false;
                    break;
                }
            }

            if (!root_empty) {
                AGENT_LOG(logger, ::agent::LogLevel::INFO,
                          "Root " + rootName +
                              " is not empty after OSD removal, skipping rule and root deletion");
                return 0;
            }
            AGENT_LOG(logger, ::agent::LogLevel::INFO,
                      "Root " + rootName + " is now empty, proceeding to delete rule and root");
        }

        // -------- 6. 删除 rule --------
        outbl.clear();
        outs.clear();

        ret = mon_command_sync(
            {std::string("{\"prefix\": \"osd crush rule rm\", \"name\": \"") + ruleName + "\"}"},
            &outbl, &outs);
        if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Failed to delete rule: " + outs);
            return ret;
        } else {
            AGENT_LOG(logger, ::agent::LogLevel::INFO, "Rule deleted: " + outs);
        }

        // -------- 7. 删除 root bucket --------
        outbl.clear();
        outs.clear();

        ret = mon_command_sync(
            {std::string("{\"prefix\": \"osd crush remove\", \"name\": \"") + rootName + "\"}"},
            &outbl, &outs);
        if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Failed to delete root bucket: " + outs);
            return ret;
        }
        AGENT_LOG(logger, ::agent::LogLevel::INFO, "Root bucket deleted: " + outs);

        // -------- 清理资源 --------
        return 0;
    }
    // NOLINTEND(huge_method, huge_cyclomatic_complexity)

    // 创建cephpool
    int32_t kv_agent_create_ceph_pool_impl(char* kvPoolName, uint32_t kvPoolLen, char* kvnsName,
                                           uint32_t kvnsLen)  // NOLINT(g.STD.02-cpp)
    {
        // -------- 输入合法性检测 --------
        if (kvnsName == nullptr || strnlen(kvnsName, kvnsLen + 1) != kvnsLen) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Invalid kvnsName");
            return -1;
        }
        if (kvPoolName == nullptr || strnlen(kvPoolName, kvPoolLen + 1) != kvPoolLen) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Invalid kvPoolName");
            return -1;
        }
        // -------- 使用已认证的 monc --------
        const auto kvnsNameString = make_ceph_pool_name(kvPoolName, kvnsName);
        if (kvnsNameString.empty()) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "KV pool and KVNS names must not be empty");
            return -EINVAL;
        }
        const auto ruleName = make_crush_rule_name(kvPoolName);

        ceph::bufferlist outbl;
        std::string outs;
        // -------- 创建 ceph pool --------
        // 命令格式: ceph osd pool create <pool> [<pg_num:int>] [<pgp_num:int>]
        // [<pool_type:replicated|erasure>] [<rule>] 创建ceph pool并绑定对应的规则
        int32_t ret = mon_command_sync(
            {std::string("{\"prefix\": \"osd pool create\", \"pool\": \"") + kvnsNameString +
             "\", \"pg_num\": " + std::to_string(KV_OSD_AGENT_PG_NUM) +
             ", \"pool_type\": \"replicated\", \"rule\": \"" + ruleName + "\"}"},
            &outbl, &outs);
        AGENT_LOG(logger, ::agent::LogLevel::INFO,
                  "kv_agent_create_ceph_pool: osd pool create ret=" + std::to_string(ret) +
                      ", pool=" + kvnsNameString + ", rule=" + ruleName + ", outs=" + outs);
        // 判断"已存在"以 outs 内容为准, 不依赖 ret < 0: mon 对已存在的 pool 执行
        // create 可能返回 0 但 outs 带 "already exists" (见日志 ret = 0, outs = pool 'kvns'
        // already exists 场景), 故将其移出 if (ret < 0).
        bool ceph_pool_exists =
            (outs.find("already exists") != std::string::npos ||
             outs.find("桶已存在") != std::string::npos || ret == -17);  // EEXIST 兜底

        if (ceph_pool_exists) {
            AGENT_LOG(logger, ::agent::LogLevel::INFO,
                      "ceph pool already exists, continuing: " + outs);
            std::string boundRule;
            int32_t getRuleRet = query_pool_crush_rule(kvnsNameString, &boundRule, &outs);
            if (getRuleRet < 0) {
                AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                          "Failed to get crush rule of pool " + kvnsNameString + ": " + outs);
                return getRuleRet;
            }
            if (boundRule != ruleName) {
                AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                          "ceph pool " + kvnsNameString +
                              " already bound to another crush rule, expected: " + ruleName +
                              ", actual: " + boundRule);
                return ERR_POOL_RULE_MISMATCH;  // EEXIST: pool 已存在但绑定 rule 与期望不一致
            }
            AGENT_LOG(logger, ::agent::LogLevel::INFO,
                      "ceph pool " + kvnsNameString + " bound to expected crush rule: " + ruleName);
        } else if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Failed to create ceph pool: " + outs);
            return ret;
        }
        AGENT_LOG(logger, ::agent::LogLevel::INFO, "Ceph pool created: " + outs);
        return 0;
    }

    int32_t kv_agent_delete_ceph_pool_impl(std::string_view kvPoolName, std::string_view kvnsName)
    {
        const auto poolName = make_ceph_pool_name(kvPoolName, kvnsName);
        if (poolName.empty() || kvPoolName.find('\0') != std::string_view::npos ||
            kvnsName.find('\0') != std::string_view::npos) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Invalid KV pool or KVNS name");
            return -EINVAL;
        }

        std::string outs;
        std::string boundRule;
        int32_t ret = query_pool_crush_rule(poolName, &boundRule, &outs);
        if (ret == -ENOENT) { return 0; }
        if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "Failed to get crush rule of pool " + poolName + ": " + outs);
            return ret;
        }

        if (boundRule != make_crush_rule_name(kvPoolName)) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Unexpected CRUSH rule for " + poolName);
            return -EEXIST;
        }
        ceph::bufferlist outbl;
        outs.clear();
        ret = mon_command_sync(
            {std::string("{\"prefix\": \"osd pool delete\", \"pool\": \"") + poolName +
             "\", \"pool2\": \"" + poolName + "\", \"yes_i_really_really_mean_it\": true}"},
            &outbl, &outs);
        if (ret == -ENOENT) { return 0; }
        if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Failed to delete ceph pool: " + outs);
            return ret;
        }
        AGENT_LOG(logger, ::agent::LogLevel::INFO, "Ceph pool deleted: " + outs);
        return 0;
    }

    int32_t kv_agent_osd_out_impl()
    {
        const int32_t osd_id = saved_config_.osd_id;
        ceph::bufferlist outbl;
        std::string outs;
        int32_t ret = mon_command_sync(
            {R"({"prefix": "osd out", "ids": [")" + std::to_string(osd_id) + R"("]})"}, &outbl,
            &outs);
        if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "Failed to set osd." + std::to_string(osd_id) + " out: " + outs);
            return ret;
        }
        AGENT_LOG(logger, ::agent::LogLevel::INFO,
                  "osd." + std::to_string(osd_id) + " set out: " + outs);
        return 0;
    }

    int32_t kv_agent_osd_crush_rm_impl()
    {
        const int32_t osd_id = saved_config_.osd_id;
        ceph::bufferlist outbl;
        std::string outs;
        int32_t ret = mon_command_sync(
            {R"({"prefix": "osd crush rm", "name": "osd.)" + std::to_string(osd_id) + R"("})"},
            &outbl, &outs);
        if (ret < 0) {
            AGENT_LOG(
                logger, ::agent::LogLevel::ERROR,
                "Failed to remove osd." + std::to_string(osd_id) + " from crush map: " + outs);
            return ret;
        }
        AGENT_LOG(logger, ::agent::LogLevel::INFO,
                  "osd." + std::to_string(osd_id) + " removed from crush map: " + outs);
        return 0;
    }

    void set_timeout_down_callback(KVAgentTimeoutDownCb callback) override
    {
        {
            std::lock_guard l(state_lock);
            timeout_down_cb_ = callback;
        }
        AGENT_LOG(logger, ::agent::LogLevel::INFO,
                  "set timeout down callback: " +
                      std::string(callback != nullptr ? "registered" : "cleared") + ", agent(" +
                      std::to_string(reinterpret_cast<unsigned long long>(this)) + ")");
    }

    int32_t kv_agent_is_crush_root_empty_impl(char* kvPoolName, uint32_t nameLen, bool* isEmpty)
    {
        if (kvPoolName == nullptr || strnlen(kvPoolName, nameLen + 1) != nameLen ||
            isEmpty == nullptr) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Invalid kvPoolName or isEmpty");
            return -1;
        }

        const auto root_name = make_crush_root_name(kvPoolName);
        ceph::bufferlist outbl;
        std::string outs;

        int32_t ret = mon_command_sync(
            {R"({"prefix": "osd ls-tree", "name":")" + root_name + R"(","format":"plain"})"},
            &outbl, &outs);

        if (ret == -ENOENT) {
            *isEmpty = true;
            AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                      "ceph crush root " + root_name + " is not exist");
            return 0;
        }

        if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Failed to query osd ls-tree: " + outs);
            return ret;
        }

        if (outbl.length() > 0) {
            *isEmpty = false;
            AGENT_LOG(logger, ::agent::LogLevel::INFO,
                      "ceph crush root " + root_name + " is not empty");
        } else {
            *isEmpty = true;
            AGENT_LOG(logger, ::agent::LogLevel::INFO,
                      "ceph crush root " + root_name + " is empty");
        }

        return 0;
    }
    // ============== 异步变体 ==============
    // 4个 _async 方法将任务投递到单 worker 线程, 在 worker 内执行对应sync
    // 实现, 完成后调用回调. 单 worker 足够: 4个 crush/pool 操作共享
    // g_crush_mutex 串行执行, 多 worker 也不会并发, 反而增加资源开销.
    int32_t kv_agent_create_crush_root_async(char* kvPoolName, uint32_t nameLen, int32_t* osdIdList,
                                             uint32_t listSize, KVAgentAsyncCallback cb,
                                             void* user_data) override
    {
        // 入队前拷贝调用方缓冲区: worker 延迟执行期间调用方可能释放/复用内存,
        // 直接持有裸指针存在悬垂读风险. 拷贝值随 lambda (std::function) 一同
        // 存活, 因此任务执行期间始终安全.
        const std::string pool_name = kvPoolName ? std::string(kvPoolName, nameLen) : std::string();
        const std::vector<int32_t> osd_ids =
            (osdIdList && listSize > 0) ? std::vector<int32_t>(osdIdList, osdIdList + listSize)
                                        : std::vector<int32_t>();
        return async_dispatch(
            [this, pool_name, nameLen, osd_ids]() {
                // 空拷贝还原为 nullptr, 保持与 impl 判空语义一致
                const char* pool_name_data = pool_name.empty() ? nullptr : pool_name.data();
                const int32_t* osd_ids_data = osd_ids.empty() ? nullptr : osd_ids.data();
                return kv_agent_create_crush_root_impl(const_cast<char*>(pool_name_data), nameLen,
                                                       const_cast<int32_t*>(osd_ids_data),
                                                       static_cast<uint32_t>(osd_ids.size()));
            },
            std::move(cb), user_data);
    }

    int32_t kv_agent_delete_crush_root_async(char* kvPoolName, uint32_t nameLen, int32_t* osdIdList,
                                             uint32_t listSize, KVAgentAsyncCallback cb,
                                             void* user_data) override
    {
        // 入队前拷贝调用方缓冲区: worker 延迟执行期间调用方可能释放/复用内存,
        // 直接持有裸指针存在悬垂读风险. 拷贝值随 lambda (std::function) 一同
        // 存活, 因此任务执行期间始终安全.
        const std::string pool_name = kvPoolName ? std::string(kvPoolName, nameLen) : std::string();
        const std::vector<int32_t> osd_ids =
            (osdIdList && listSize > 0) ? std::vector<int32_t>(osdIdList, osdIdList + listSize)
                                        : std::vector<int32_t>();
        return async_dispatch(
            [this, pool_name, nameLen, osd_ids]() {
                // 空拷贝还原为 nullptr, 保持与 impl 判空语义一致
                const char* pool_name_data = pool_name.empty() ? nullptr : pool_name.data();
                const int32_t* osd_ids_data = osd_ids.empty() ? nullptr : osd_ids.data();
                return kv_agent_delete_crush_root_impl(const_cast<char*>(pool_name_data), nameLen,
                                                       const_cast<int32_t*>(osd_ids_data),
                                                       static_cast<uint32_t>(osd_ids.size()));
            },
            std::move(cb), user_data);
    }

    int32_t kv_agent_create_ceph_pool_async(char* kvPoolName, uint32_t kvPoolLen, char* kvnsName,
                                            uint32_t kvnsLen, KVAgentAsyncCallback cb,
                                            void* user_data) override
    {
        // 入队前拷贝调用方缓冲区: worker 延迟执行期间调用方可能释放/复用内存,
        // 直接持有裸指针存在悬垂读风险. 拷贝值随 lambda (std::function) 一同
        // 存活, 因此任务执行期间始终安全.
        const std::string pool_name =
            kvPoolName ? std::string(kvPoolName, kvPoolLen) : std::string();
        const std::string ns_name = kvnsName ? std::string(kvnsName, kvnsLen) : std::string();
        return async_dispatch(
            [this, pool_name, kvPoolLen, ns_name, kvnsLen]() {
                // 空拷贝还原为 nullptr, 保持与 impl 判空语义一致
                const char* pool_name_data = pool_name.empty() ? nullptr : pool_name.data();
                const char* ns_name_data = ns_name.empty() ? nullptr : ns_name.data();
                return kv_agent_create_ceph_pool_impl(const_cast<char*>(pool_name_data), kvPoolLen,
                                                      const_cast<char*>(ns_name_data), kvnsLen);
            },
            std::move(cb), user_data);
    }

    int32_t kv_agent_delete_ceph_pool_async(char* kvPoolName, uint32_t kvPoolLen, char* kvnsName,
                                            uint32_t kvnsLen, KVAgentAsyncCallback cb,
                                            void* user_data) override
    {
        // Copy both names before enqueueing.
        const std::string pool_name =
            kvPoolName ? std::string(kvPoolName, kvPoolLen) : std::string();
        const std::string ns_name = kvnsName ? std::string(kvnsName, kvnsLen) : std::string();
        return async_dispatch(
            [this, pool_name, ns_name]() {
                return kv_agent_delete_ceph_pool_impl(pool_name, ns_name);
            },
            std::move(cb), user_data);
    }

    int32_t kv_agent_osd_out_async(KVAgentAsyncCallback cb, void* user_data) override
    {
        return async_dispatch([this]() { return kv_agent_osd_out_impl(); }, std::move(cb),
                              user_data);
    }

    int32_t kv_agent_osd_crush_rm_async(KVAgentAsyncCallback cb, void* user_data) override
    {
        return async_dispatch([this]() { return kv_agent_osd_crush_rm_impl(); }, std::move(cb),
                              user_data);
    }

    int32_t kv_agent_is_crush_root_empty_async(char* kvPoolName, uint32_t nameLen, bool* isEmpty,
                                               KVAgentAsyncCallback cb, void* user_data) override
    {
        return async_dispatch(
            [this, kvPoolName, nameLen, isEmpty]() {
                return kv_agent_is_crush_root_empty_impl(kvPoolName, nameLen, isEmpty);
            },
            std::move(cb), user_data);
    }

private:
    // ============== async worker thread pool ==============
    // 单 worker 线程 + FIFO 任务队列. 任务在 worker 线程内执行 sync 实现,
    // 完成后调用回调. 调用方 (service 侧) 通过回调里的 LWT 信号量 UP 唤醒
    // LWT 任务, 避免 LWT 任务直接 pthread_cond_wait 阻塞 OS 线程.
    struct AsyncTask {
        std::function<int32_t()> fn;  // 包装的 sync 调用
        KVAgentAsyncCallback cb;      // 完成回调
        void* user_data;              // 透传指针
    };

    std::mutex async_mtx_;
    std::condition_variable async_cv_;
    std::queue<AsyncTask> async_queue_;
    std::thread async_worker_;
    bool async_worker_started_ = false;
    bool async_stop_ = false;

    void async_worker_start()
    {
        std::lock_guard<std::mutex> lock(async_mtx_);
        if (async_worker_started_) { return; }
        async_stop_ = false;
        async_worker_ = std::thread([this] { async_worker_loop(); });
        async_worker_started_ = true;
        AGENT_LOG(logger, ::agent::LogLevel::INFO, "async worker thread started");
    }

    void async_worker_stop()
    {
        {
            std::lock_guard<std::mutex> lock(async_mtx_);
            if (!async_worker_started_) { return; }
            async_stop_ = true;
            async_cv_.notify_all();
        }
        if (async_worker_.joinable()) { async_worker_.join(); }
        {
            std::lock_guard<std::mutex> lock(async_mtx_);
            async_worker_started_ = false;
            std::queue<AsyncTask> empty;
            async_queue_.swap(empty);
        }
        AGENT_LOG(logger, ::agent::LogLevel::INFO, "async worker thread stopped");
    }

    void async_worker_loop()
    {
        for (;;) {
            AsyncTask task;
            {
                std::unique_lock<std::mutex> lock(async_mtx_);
                async_cv_.wait(lock, [this] { return async_stop_ || !async_queue_.empty(); });
                if (async_stop_ && async_queue_.empty()) { return; }
                task = std::move(async_queue_.front());
                async_queue_.pop();
            }
            int32_t result = -EINVAL;
            try {
                result = task.fn();
            } catch (const std::exception& e) {
                AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                          std::string("async task exception: ") + e.what());
                result = -EIO;
            } catch (...) {
                AGENT_LOG(logger, ::agent::LogLevel::ERROR, "async task unknown exception");
                result = -EIO;
            }
            try {
                if (task.cb) { task.cb(result, task.user_data); }
            } catch (...) {
                AGENT_LOG(logger, ::agent::LogLevel::ERROR, "async callback exception swallowed");
            }
        }
    }

    // 投递任务到 worker. cb/user_data 在 worker 完成后被调用.
    // 返回 0 表示已投递; 负数表示失败 (worker 未启动 / 投递异常).
    int32_t async_dispatch(std::function<int32_t()> fn, KVAgentAsyncCallback cb, void* user_data)
    {
        if (!cb) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "async_dispatch: callback is null");
            return -EINVAL;
        }
        async_worker_start();
        {
            std::lock_guard<std::mutex> lock(async_mtx_);
            if (async_stop_) {
                AGENT_LOG(logger, ::agent::LogLevel::ERROR, "async_dispatch: worker is stopping");
                return -ESHUTDOWN;
            }
            async_queue_.push(AsyncTask{std::move(fn), std::move(cb), user_data});
        }
        async_cv_.notify_one();
        return 0;
    }

private:
    // Periodically query the MON epoch without blocking the io_context.
    void check_osdmap_version(const boost::system::error_code& ec)
    {
        if (ec == boost::asio::error::operation_aborted) { return; }
        std::lock_guard l(state_lock);
        if (stopping) { return; }
        if (ec) {
            AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                      "OSDMap version check timer failed: " + ec.message());
        } else {
            monc->get_version("osdmap", [this](boost::system::error_code error,
                                                version_t newest, version_t oldest) {
                handle_osdmap_version(error, newest, oldest);
            });
        }
        osdmap_check_timer->expires_after(std::chrono::seconds(OSDMAP_CHECK_INTERVAL_SEC));
        osdmap_check_timer->async_wait([this](const boost::system::error_code& error) {
            check_osdmap_version(error);
        });
    }

    void handle_osdmap_version(const boost::system::error_code& ec, version_t newest,
                               version_t oldest)
    {
        {
            std::lock_guard l(state_lock);
            if (stopping) { return; }
        }
        if (ec) {
            AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                      "Failed to query MON OSDMap version: " + ec.message());
            return;
        }

        // Read the latest applied epoch; normal MON pushes may race with this reply.
        const auto local = dispatcher->get_osdmap_epoch();
        if (newest <= local) { return; }

        AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                  "OSDMap is behind MON: local=" + std::to_string(local) + " newest=" +
                      std::to_string(newest) + "; requesting missing maps");
        auto request = ceph::make_message<MMonGetOSDMap>();
        // A fresh request each cycle also retries maps lost in transit.
        // oldest is MON's oldest available map. Without a usable local base,
        // incremental updates cannot be applied, so restart from the newest full map.
        if (local == 0 || local + 1 < oldest) {
            request->request_full(newest, newest);
        } else {
            // Request [local + 1, newest]; only contiguous updates can be applied.
            request->request_inc(local + 1, newest);
        }
        monc->send_mon_message(std::move(request));
    }

    // ---- DPU IP 切换: MON 连接监控 ----
    // 独立于状态机的定时器, 周期检查 monc->is_connected().
    // 一旦从 connected 变为 disconnected, 说明当前 DPU 心跳 IP (myaddrs 第一
    // 个) 不可达, 立即切换下一个 IP 并重新走 BOOT 流程
    void arm_mon_watch()
    {
        if (!mon_watch_timer) { return; }
        // 断链轮询间隔与心跳间隔 (osd_mon_heartbeat_interval) 保持一致:
        // 正常情况下每心跳周期检查一次 MON 连接; 断链切换时也按此节奏轮询.
        mon_watch_timer->expires_after(std::chrono::seconds(std::max(1, heartbeat_interval)));
        mon_watch_timer->async_wait(
            [this](const boost::system::error_code& error) { handle_mon_watch(error); });
    }

    void handle_mon_watch(const boost::system::error_code& error)
    {
        if (error == boost::asio::error::operation_aborted || stopping || !initialized) { return; }
        if (error || !heartbeat_running) { return; }

        bool need_heal = false;
        {
            std::lock_guard l(state_lock);
            if (monc && monc->is_connected()) {
                mon_was_connected_ = true;
                if (mon_disconnect_since_ != std::chrono::steady_clock::time_point{}) {
                    const auto recovered_elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                        std::chrono::steady_clock::now() - mon_disconnect_since_);
                    AGENT_LOG(logger, ::agent::LogLevel::INFO,
                              "[RECOVERY] MON connection recovered, was disconnected for " +
                                  std::to_string(recovered_elapsed.count()) + "s");
                }
                mon_disconnect_since_ = std::chrono::steady_clock::time_point{};
            } else {
                if (mon_disconnect_since_ == std::chrono::steady_clock::time_point{}) {
                    mon_disconnect_since_ = std::chrono::steady_clock::now();
                    AGENT_LOG(
                        logger, ::agent::LogLevel::WARNING,
                        "[RECOVERY] MON disconnected osd=" + std::to_string(superblock.whoami) +
                            " bound=[" + format_addrs(boot_addrs) + "]");
                }
                need_heal = true;
            }
        }

        if (need_heal) {
            trigger_healing(false);
            return;
        }

        arm_mon_watch();
    }

    int config_ceph_context(const KVAgentConfig& config)
    {
        int r = cct->_conf.set_val("mon_host", config.mon_host);
        if (r < 0) { return fail_init(r, "failed to configure mon_host"); }
        r = cct->_conf.set_val("key", config.osd_key);
        if (r < 0) { return fail_init(r, "failed to configure CephX key"); }
        r = cct->_conf.set_val("osd_uuid", config.osd_uuid);
        if (r < 0) { return fail_init(r, "failed to configure osd_uuid"); }
        // bind hb source IP to get_myaddrs().front()
        r = cct->_conf.set_val("ms_bind_before_connect", "true");
        if (r < 0) { return fail_init(r, "failed to configure ms_bind_before_connect"); }
        // AuthRegistry gives legacy auth_supported precedence over per-peer settings.
        r = cct->_conf.set_val("auth_supported", "");
        if (r < 0) { return fail_init(r, "failed to clear auth_supported"); }
        r = cct->_conf.set_val("auth_cluster_required", "cephx");
        if (r < 0) { return fail_init(r, "failed to require CephX for MON"); }
        r = cct->_conf.set_val("auth_service_required", "none");
        if (r < 0) { return fail_init(r, "failed to configure AUTH_NONE for view clients"); }
        cct->_conf.apply_changes(nullptr);
        return 0;
    }

    entity_addrvec_t prepare_public_addrs(const entity_addrvec_t& addrs, size_t business_begin)
    {
        // Keep advertised business endpoints independent of MON source rotation.
        const auto business = addrs.v.begin() + business_begin;
        business_addrs_.v.assign(business, addrs.v.end());
        for (auto& addr : business_addrs_.v) { addr.set_nonce(KV_OSD_AGENT_NONCE); }

        // Only shared networks allow MON heartbeats to use business addresses.
        const bool shared_network = addrs.v.front().is_blank_ip();
        entity_addrvec_t public_addrs;
        public_addrs.v.assign(shared_network ? business : addrs.v.begin(), addrs.v.end());
        mon_source_count_ = shared_network ? public_addrs.v.size() : business_begin;
        std::rotate(public_addrs.v.begin(), public_addrs.v.begin() + mon_source_index_,
                    public_addrs.v.begin() + mon_source_count_);
        return public_addrs;
    }

    bool rotate_mon_source()
    {
        if (mon_source_count_ < 2) { return false; }
        mon_source_index_ = (mon_source_index_ + 1) % mon_source_count_;
        AGENT_LOG(
            logger, ::agent::LogLevel::INFO,
            "[RECOVERY] rotating MON source candidate=" + std::to_string(mon_source_index_ + 1) +
                "/" + std::to_string(mon_source_count_));
        return true;
    }

    // Enter without state_lock: an IP switch may hold rebuild_mutex and need state_lock.
    int handle_config_change(const KVAgentConfig& config)
    {
        std::lock_guard rb(rebuild_mutex);
        {
            std::lock_guard l(state_lock);
            ip_switch_abort_requested_ = false;
            if (!config_changed(config, saved_config_)) { return -EALREADY; }
        }
        AGENT_LOG(logger, ::agent::LogLevel::INFO,
                  "configuration changed, rebuilding OSD agent with new config");

        bool was_heartbeat_running = false;
        {
            std::lock_guard l(state_lock);
            was_heartbeat_running = heartbeat_running;
        }
        shutdown();
        const int r = rebuild(config, false, logger);
        if (r < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "re-config rebuild failed: " + cpp_strerror(r));
            return r;
        }
        if (was_heartbeat_running) {
            const int hb = start_heartbeat();
            if (hb < 0) {
                AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                          "restart heartbeat after re-config failed: " + cpp_strerror(hb));
            }
        }
        return 0;
    }

    static bool config_changed(const KVAgentConfig& a, const KVAgentConfig& b)
    {
        return a.osd_id != b.osd_id || a.mon_host != b.mon_host || a.osd_key != b.osd_key ||
               a.osd_uuid != b.osd_uuid ||
               a.osd_mon_heartbeat_interval != b.osd_mon_heartbeat_interval || a.addrs != b.addrs;
    }

    int rebuild(const KVAgentConfig& cfg, bool rotate_ip, AgentLogger* lgr)
    {
        AGENT_LOG(lgr, ::agent::LogLevel::INFO,
                  "rebuild: rotate_ip=" + std::to_string(rotate_ip) +
                      ", osd_id=" + std::to_string(cfg.osd_id) + ", addrs=" + cfg.addrs +
                      ", mon_host=" + cfg.mon_host);
        if (rotate_ip) { reinitializing_ = true; }
        const int r = init(cfg, lgr);
        if (rotate_ip) { reinitializing_ = false; }
        return r;
    }

    // Rebuild with the selected MON source first, without reordering business endpoints.
    void restart_for_ip_switch(bool from_init_failure)
    {
        // 保存当前 logger 引用 (shutdown 后仍有效, logger 由外部持有)
        AgentLogger* saved_logger = logger;
        {
            std::lock_guard l(state_lock);
            self_healing_ = true;
        }
        const auto end_self_healing = [this]() {
            std::lock_guard l(state_lock);
            self_healing_ = false;
        };
        const KVAgentConfig original_cfg = saved_config_;
        if (!rotate_mon_source()) {
            AGENT_LOG(saved_logger, ::agent::LogLevel::WARNING,
                      "[RECOVERY] no alternate MON source, retrying current address");
        }

        while (true) {
            bool timedOutDown = false;
            bool stopRequested = false;
            {
                std::lock_guard l(state_lock);
                timedOutDown = timeout_down_fired_;
            }
            {
                std::lock_guard lk(heal_thread_mtx);
                stopRequested = heal_stop;
            }
            if (timedOutDown || stopRequested) {
                AGENT_LOG(saved_logger, ::agent::LogLevel::WARNING,
                          "self-healing aborted: agent stopped or shutdown requested");
                end_self_healing();
                return;
            }
            bool give_up = false;
            {
                std::lock_guard l(state_lock);
                if (mon_disconnect_since_ == std::chrono::steady_clock::time_point{}) {
                    mon_disconnect_since_ = std::chrono::steady_clock::now();
                }
                const auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                    std::chrono::steady_clock::now() - mon_disconnect_since_);
                AGENT_LOG(saved_logger, ::agent::LogLevel::INFO,
                          "IP switch retry: MON disconnected for " +
                              std::to_string(elapsed.count()) + "s (threshold " +
                              std::to_string(MON_DISCONNECT_DOWN_THRESHOLD_SEC) + "s)");
                give_up = elapsed.count() >= MON_DISCONNECT_DOWN_THRESHOLD_SEC;
            }
            if (give_up) {
                AGENT_LOG(saved_logger, ::agent::LogLevel::WARNING,
                          "IP switch disconnect exceeded " +
                              std::to_string(MON_DISCONNECT_DOWN_THRESHOLD_SEC) +
                              "s without reconnect, giving up and stopping heartbeat");
                end_self_healing();
                stop_for_timeout_down();
                return;
            }

            {
                std::lock_guard rb(rebuild_mutex);
                {
                    std::lock_guard l(state_lock);
                    if (config_changed(original_cfg, saved_config_)) {
                        AGENT_LOG(saved_logger, ::agent::LogLevel::INFO,
                                  "config changed externally during IP switch retry, "
                                  "abandoning IP switch");
                        self_healing_ = false;
                        return;
                    }

                    if (ip_switch_abort_requested_) {
                        ip_switch_abort_requested_ = false;
                        AGENT_LOG(saved_logger, ::agent::LogLevel::INFO,
                                  "external re-config requested yield, "
                                  "abandoning IP switch");
                        self_healing_ = false;
                        return;
                    }
                }

                shutdown();
                const int r = rebuild(original_cfg, true, saved_logger);

                if (r < 0) {
                    AGENT_LOG(saved_logger, ::agent::LogLevel::ERROR,
                              "re-init failed: " + cpp_strerror(r) + ", retrying MON connection");
                    rotate_mon_source();
                    const int retrySec = from_init_failure ? INIT_RETRY_INTERVAL_SEC
                                                           : std::max(1, heartbeat_interval);
                    for (int slept = 0; slept < retrySec; ++slept) {
                        {
                            std::lock_guard lk(heal_thread_mtx);
                            if (heal_stop) {
                                end_self_healing();
                                return;
                            }
                        }
                        std::this_thread::sleep_for(std::chrono::seconds(1));
                    }
                    continue;
                }
                // init 成功: 重新走 BOOT 流程, 不等待 boot_beacon_delay
                boot_beacon_delay = std::chrono::seconds{0};
                // 若曾主动停止发心跳 (stop_heartbeat), IP 切换重启后保持静默,
                // 不自动恢复发心跳, 需外部显式 start_heartbeat() 恢复
                if (heartbeat_manually_stopped_) {
                    AGENT_LOG(saved_logger, ::agent::LogLevel::INFO,
                              "IP switch finished but heartbeat was manually stopped, "
                              "staying silent until kv_agent_start_heartbeat");
                    end_self_healing();
                    return;
                }
                const int hb = start_heartbeat();
                if (hb < 0) {
                    AGENT_LOG(saved_logger, ::agent::LogLevel::ERROR,
                              "restart heartbeat after IP switch failed: " + cpp_strerror(hb));
                }
            }
            end_self_healing();
            return;
        }
    }

    // 统一自愈入口：MON 断连与 init 失败共用同一条重建循环；已运行时幂等返回
    void trigger_healing(bool from_init_failure)
    {
        {
            std::lock_guard l(state_lock);
            if (timeout_down_fired_) { return; }
            // 自愈窗口内保持对外在线，使盘框侧维持集群模式直到超阈值停机
            self_healing_ = true;
            externally_initialized_ = true;
        }
        bool expected = false;
        if (!healing_flag->compare_exchange_strong(expected, true)) {
            AGENT_LOG(logger, ::agent::LogLevel::INFO,
                      "self-healing already running, ignore duplicate trigger");
            return;
        }
        {
            std::lock_guard lk(heal_thread_mtx);
            if (heal_thread.joinable()) { heal_thread.join(); }
            heal_stop = false;
            const auto flag = healing_flag;
            heal_thread = std::thread([this, from_init_failure, flag] {
                restart_for_ip_switch(from_init_failure);
                flag->store(false);
            });
        }
        AGENT_LOG(logger, ::agent::LogLevel::INFO,
                  from_init_failure ? "start self-healing: init failed, retrying rebuild"
                                    : "start self-healing: MON disconnect, switching DPU IP");
    }

    // 停止并回收自愈线程；自身调用时 detach，避免自 join
    void stop_heal_thread()
    {
        const auto selfId = std::this_thread::get_id();
        bool needJoin = false;
        {
            std::lock_guard lk(heal_thread_mtx);
            heal_stop = true;
            if (heal_thread.joinable()) {
                if (heal_thread.get_id() == selfId) {
                    heal_thread.detach();
                } else {
                    needJoin = true;
                }
            }
        }
        if (needJoin) { heal_thread.join(); }
    }

    void clear_healing_state()
    {
        {
            std::lock_guard l(state_lock);
            self_healing_ = false;
        }
        stop_heal_thread();
    }

    void stop_for_timeout_down()
    {
        AgentLogger* saved_logger = logger;
        KVAgentTimeoutDownCb cb = nullptr;
        AGENT_LOG(saved_logger, ::agent::LogLevel::WARNING,
                  "timeout down: entering, stopping heartbeat and clearing cluster config");
        {
            std::unique_lock<std::mutex> rebuildGuard(rebuild_mutex, std::try_to_lock);
            if (!rebuildGuard.owns_lock()) {
                AGENT_LOG(saved_logger, ::agent::LogLevel::WARNING,
                          "timeout down deferred: rebuild in progress, "
                          "restart_for_ip_switch owns the stop decision");
                return;
            }
            {
                std::lock_guard l(state_lock);
                self_healing_ = false;
                timeout_down_fired_ = true;
            }
            shutdown();
            {
                std::lock_guard l(state_lock);
                saved_config_ = KVAgentConfig{};
                mon_source_index_ = 0;
                mon_source_count_ = 0;
                cb = timeout_down_cb_;
            }
        }
        AGENT_LOG(saved_logger, ::agent::LogLevel::WARNING,
                  "timeout down: agent stopped heartbeat and cleared cluster config");
        if (cb != nullptr) {
            AGENT_LOG(saved_logger, ::agent::LogLevel::INFO,
                      "timeout down: invoking panel cleanup callback, agent(" +
                          std::to_string(reinterpret_cast<unsigned long long>(this)) + ")");
            cb();
        } else {
            AGENT_LOG(saved_logger, ::agent::LogLevel::WARNING,
                      "timeout down: no panel cleanup callback registered, "
                      "skip notifying panel to clean cluster config, agent(" +
                          std::to_string(reinterpret_cast<unsigned long long>(this)) + ")");
        }
    }

    void arm_boot()
    {
        heartbeat_timer->expires_after(boot_beacon_delay);
        heartbeat_timer->async_wait(
            [this](const boost::system::error_code& error) { handle_boot_timer(error); });
    }

    void handle_boot_timer(const boost::system::error_code& error)
    {
        // expires_after 取消旧定时器时收到 operation_aborted, 不是错误, 不重置 heartbeat_running
        if (error == boost::asio::error::operation_aborted || stopping || !initialized) { return; }
        if (error || !heartbeat_running) {
            heartbeat_running = false;
            return;
        }
        std::lock_guard l(state_lock);
        // 仅在 DOWN 状态下处理 boot 定时器到期
        if (state != AgentState::DOWN) { return; }
        send_boot();
    }

    // 统一 MOSDBoot 发送入口, 调用者必须已持有 state_lock。
    // 守卫: stopping/未初始化/心跳未运行时不发送。
    // 哨兵值0表示首次发送, 初始化为 BOOT_RETRY_DELAY（编译期宏常量）。
    void send_boot()
    {
        if (stopping || !initialized || !heartbeat_running) { return; }

        // 同步 OSDMap epoch 到 superblock.current_epoch 与 MOSDBoot.version,
        // 两者必须与 MON 当前 osdmap.get_epoch() 一致才能避免 boot 死循环:
        // - MOSDBoot.version (构造函数第二参数 e): MON preprocess_boot 用它与
        //   up_from 比较, 若 version < up_from 则判为"过时 boot", 只回推 OSDMap
        //   不标记 up; 当 version + 1 > mon epoch 时 send_incremental 空循环不回包,
        //   导致 agent 永远收不到回复. 原生 OSD (OSD.cc:_send_boot) 传
        //   get_osdmap_epoch().
        // - sb.current_epoch: MON send_latest 的起始 epoch, 用于回推增量 OSDMap.
        superblock.current_epoch = osdmap_epoch;

        // Advertise business endpoints separately in cluster_addrs for Compute Agents.
        auto boot = new MOSDBoot(superblock, osdmap_epoch, 0, boot_addrs, boot_addrs,
                                 business_addrs_, CEPH_FEATURES_ALL);
        boot->metadata["kv_node"] = "true";
        boot->metadata["agent"] = "kv-osd";
        boot->metadata["osd_id"] = std::to_string(superblock.whoami);

        AGENT_LOG(logger, ::agent::LogLevel::INFO,
                  "[BOOT] osd=" + std::to_string(superblock.whoami) +
                      " epoch=" + std::to_string(osdmap_epoch) +
                      " boot_addrs=[" + format_addrs(boot_addrs) + "] cluster_addrs=[" +
                      format_addrs(boot->cluster_addrs) + "]");

        monc->send_mon_message(boot);
        state = AgentState::BOOT_SENT;
        awaiting_first_boot_ = false;

        if (current_retry_delay.count() == 0) {
            current_retry_delay = std::chrono::seconds(BOOT_RETRY_DELAY);
        }

        arm_boot_retry();
    }

    // 装 retry 定时器, 调用者必须已持有 state_lock.
    // 复用 heartbeat_timer: expires_after 自动取消旧 pending.
    void arm_boot_retry()
    {
        heartbeat_timer->expires_after(current_retry_delay);
        heartbeat_timer->async_wait(
            [this](const boost::system::error_code& error) { handle_boot_retry(error); });
    }

    // retry 定时器回调, 指数退避.
    // state 已被 OSDMap 转移时静默返回; 否则翻倍 current_retry_delay
    // (封顶 BOOT_RETRY_MAX_DELAY) 并重发 boot.
    void handle_boot_retry(const boost::system::error_code& error)
    {
        // expires_after 取消旧定时器时收到 operation_aborted, 不是错误, 不重置 heartbeat_running
        if (error == boost::asio::error::operation_aborted || stopping || !initialized) { return; }
        if (error || !heartbeat_running) {
            heartbeat_running = false;
            return;
        }

        std::lock_guard l(state_lock);

        if (state != AgentState::BOOT_SENT) { return; }

        current_retry_delay *= 2;

        if (current_retry_delay > std::chrono::seconds(BOOT_RETRY_MAX_DELAY)) {
            current_retry_delay = std::chrono::seconds(BOOT_RETRY_MAX_DELAY);
        }

        send_boot();
    }

    void handle_osdmap(epoch_t epoch, bool up)
    {
        std::lock_guard l(state_lock);

        // 更新 epoch
        osdmap_epoch = epoch;

        // 守卫: stopping/未初始化/心跳未运行时不处理
        if (stopping || !initialized || !heartbeat_running) { return; }

        switch (state) {
            case AgentState::DOWN:
                // DOWN 状态: 无论 up=true 还是 up=false 都忽略
                // up=true: 未发 boot, 不期望被标 up
                // up=false: 维持 DOWN
                break;

            case AgentState::BOOT_SENT:
                if (up) {
                    // BOOT_SENT + up=true -> ACTIVE
                    state = AgentState::ACTIVE;
                    AGENT_LOG(logger, ::agent::LogLevel::INFO,
                              "[STATE] BOOT_SENT->ACTIVE reason=mon_up osd=" +
                                  std::to_string(superblock.whoami) +
                                  " epoch=" + std::to_string(epoch));
                    // cancel retry 定时器 (expires_after 自动取消旧 pending)
                    // 重置退避
                    current_retry_delay = std::chrono::seconds{0};
                    // 发送首个 beacon 并装填心跳定时器
                    send_heartbeat(epoch);
                    arm_heartbeat();
                }
                // BOOT_SENT + up=false -> 维持 BOOT_SENT (MON 尚未处理 boot, 继续等 retry)
                break;

            case AgentState::ACTIVE:
                if (up) {
                    // ACTIVE + up=true -> 维持 ACTIVE, epoch 已更新
                } else {
                    // ACTIVE + up=false -> DOWN
                    AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                              "[STATE] ACTIVE->DOWN reason=mon_down osd=" +
                                  std::to_string(superblock.whoami) +
                                  " epoch=" + std::to_string(epoch));
                    demote_to_down();
                }
                break;
        }
    }

    void demote_to_down()
    {
        state = AgentState::DOWN;
        awaiting_first_boot_ = false;
        // cancel 心跳定时器 (通过后续 send_boot->arm_boot_retry 覆盖)
        // 重置退避
        current_retry_delay = std::chrono::seconds{0};
        // 立即 send_boot (不等 boot_beacon_delay, KVService 已在运行)
        send_boot();
    }

    void arm_heartbeat()
    {
        heartbeat_timer->expires_after(std::chrono::seconds(std::max(1, heartbeat_interval)) +
                                       std::chrono::milliseconds(jitter_dist(rng)));
        heartbeat_timer->async_wait(
            [this](const boost::system::error_code& error) { handle_heartbeat(error); });
    }

    void send_heartbeat(epoch_t epoch)
    {
        monc->send_mon_message(new MOSDBeacon(epoch, 0, utime_t(), heartbeat_interval));
    }

    void handle_heartbeat(const boost::system::error_code& error)
    {
        // expires_after 取消旧定时器时收到 operation_aborted, 不是错误, 不重置 heartbeat_running
        if (error == boost::asio::error::operation_aborted || stopping || !initialized) { return; }
        if (error) {
            heartbeat_running = false;
            return;
        }
        std::lock_guard l(state_lock);
        // 仅在 ACTIVE 状态下发送心跳
        if (state != AgentState::ACTIVE) { return; }
        send_heartbeat(osdmap_epoch);
        arm_heartbeat();
    }

    void request_stop()
    {
        std::lock_guard l(state_lock);
        stopping = true;
        if (heartbeat_timer) { heartbeat_timer->cancel(); }
        if (osdmap_check_timer) { osdmap_check_timer->cancel(); }
    }

    int fail_init(int r, const char* message)
    {
        AGENT_LOG(logger, ::agent::LogLevel::ERROR, std::string(message) + ": " + cpp_strerror(r));
        shutdown();
        {
            std::lock_guard l(state_lock);
            starting = false;
        }
        trigger_healing(true);
        return r;
    }

    void shutdown()
    {
        AGENT_LOG(logger, ::agent::LogLevel::INFO, "stopping OSD agent");
        std::lock_guard shutdown_guard(shutdown_lock);
        request_stop();

        if (mon_watch_timer) { mon_watch_timer->cancel(); }
        if (dispatcher) { dispatcher->quiesce(); }
        if (monc_started) {
            monc->shutdown();
            monc_started = false;
        }
        if (messenger_started) {
            messenger->shutdown();
            messenger->wait();
            messenger_started = false;
        }
        if (pool_started) {
            poolctx->stop();
            pool_started = false;
        }

        heartbeat_timer.reset();
        mon_watch_timer.reset();
        osdmap_check_timer.reset();
        dispatcher.reset();
        messenger.reset();

        std::shared_ptr<MonClient> monc_to_destroy;
        {
            std::lock_guard l(state_lock);
            monc_to_destroy = std::move(monc);
            initialized = false;
            heartbeat_running = false;
            state = AgentState::DOWN;
            awaiting_first_boot_ = false;
            current_retry_delay = std::chrono::seconds{0};
            osdmap_epoch = 0;
        }
        monc_to_destroy.reset();
        poolctx.reset();
        cct.reset();
        AGENT_LOG(logger, ::agent::LogLevel::INFO, "OSD agent stopped");
    }

    // 同步封装 monc->start_mon_command
    struct SyncContext : public Context {
        std::mutex& mtx;
        std::condition_variable& cv;
        bool& done;
        int& result;
        std::string& result_outs;
        std::string* outs;

        SyncContext(std::mutex& m, std::condition_variable& c, bool& d, int& r, std::string& ru,
                    std::string* o)
            : mtx(m), cv(c), done(d), result(r), result_outs(ru), outs(o)
        {
        }

        void finish(int r) override
        {
            std::lock_guard<std::mutex> lock(mtx);
            result = r;
            if (outs) *outs = result_outs;
            done = true;
            cv.notify_one();
        }
    };

    int32_t mon_command_sync(std::vector<std::string> cmd, ceph::bufferlist* outbl,
                             std::string* outs)
    {
        std::shared_ptr<MonClient> monc_snapshot;
        {
            std::lock_guard l(state_lock);
            if (!stopping && initialized && monc != nullptr) { monc_snapshot = monc; }
        }
        if (monc_snapshot == nullptr) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                      "mon_command_sync: agent not ready, stopping=" + std::to_string(stopping) +
                          ", initialized=" + std::to_string(initialized));
            return -ESHUTDOWN;
        }

        ceph::bufferlist inbl;
        std::mutex mtx;
        std::condition_variable cv;
        bool done = false;
        int result = 0;
        std::string result_outs;

        monc_snapshot->start_mon_command(std::move(cmd), std::move(inbl), outbl, &result_outs,
                                         new SyncContext(mtx, cv, done, result, result_outs, outs));

        std::unique_lock<std::mutex> lock(mtx);
        cv.wait(lock, [&done] { return done; });
        return (result < 0) ? result : 0;
    }

    // KV Pool roots directly contain proxy OSDs, with no host or other nested buckets.
    // ls-tree lists descendant OSDs, which in this layout are also direct children.
    // Use it for membership checks only: an empty list does not rule out empty child buckets.
    std::vector<int32_t> getOsdsInRoot(const std::string& rootName)
    {
        ceph::bufferlist outbl;
        std::string outs;
        int32_t ret = mon_command_sync(
            {R"({"prefix": "osd ls-tree", "name":")" + rootName + R"(","format":"plain"})"}, &outbl,
            &outs);
        if (ret == -ENOENT) { return {}; }
        if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                      "Failed to query osd ls-tree, skip already-in-root check: " + outs);
            return {};
        }
        return getOsds(outbl.to_str());
    }

    int32_t moveOsd(std::string rootName, int32_t* osdIdList, uint32_t listSize)
    {
        if (listSize > 0 && osdIdList == nullptr) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Invalid osdIdList in moveOsd");
            return -1;
        }

        ceph::bufferlist outbl;
        std::string outs;

        std::vector<int32_t> osds_in_root = getOsdsInRoot(rootName);

        for (uint32_t i = 0; i < listSize; ++i) {
            int32_t osd_id = osdIdList[i];

            bool already_in_root = false;
            for (size_t j = 0; j < osds_in_root.size(); ++j) {
                if (osds_in_root[j] == osd_id) {
                    already_in_root = true;
                    break;
                }
            }
            if (already_in_root) {
                AGENT_LOG(
                    logger, ::agent::LogLevel::INFO,
                    "osd." + std::to_string(osd_id) + " already in root " + rootName + ", skip");
                continue;
            }

            outbl.clear();
            outs.clear();
            std::string osd_name = "osd." + std::to_string(osd_id);
            int32_t rm_ret = mon_command_sync(
                {std::string("{\"prefix\": \"osd crush remove\", \"name\": \"") + osd_name + "\"}"},
                &outbl, &outs);
            if (rm_ret < 0) {
                AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                          "osd." + std::to_string(osd_id) + "remove failed: " + outs);
            } else {
                AGENT_LOG(logger, ::agent::LogLevel::INFO,
                          "Remove osd." + std::to_string(osd_id) + " successfully: " + outs);
            }

            outbl.clear();
            outs.clear();

            // 使用 osd crush add 添加 OSD 到 CRUSH map
            int32_t ret = mon_command_sync(
                {std::string("{\"prefix\": \"osd crush add\", \"id\": ") + std::to_string(osd_id) +
                 ", \"weight\": 1.0, \"args\": [\"root=" + rootName + "\"]}"},
                &outbl, &outs);

            if (ret < 0) {
                AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                          "Failed to add osd." + std::to_string(osd_id) + " to root " + rootName +
                              ": " + outs);
                return ret;
            } else {
                AGENT_LOG(logger, ::agent::LogLevel::INFO,
                          "Successfully added osd." + std::to_string(osd_id) + " to root " +
                              rootName + " (via add)");
            }

            // 清理, 为下一次使用准备
            outbl.clear();
            outs.clear();
        }
        int clear_ret = ClearRedundantCrushRoot();
        if (clear_ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                      "Failed to clear redundant root, ret:" + std::to_string(clear_ret) +
                          ", cleanup will be retried on next create");
        } else {
            AGENT_LOG(logger, ::agent::LogLevel::INFO, "Successfully clear redundant root.");
        }
        return 0;
    }

    // Plain MON output contains one OSD ID per line.
    std::vector<int32_t> getOsds(std::string_view osd_list)
    {
        std::vector<int32_t> existing_osds;
        while (!osd_list.empty()) {
            const auto newline = osd_list.find('\n');
            auto line = osd_list.substr(0, newline);
            osd_list.remove_prefix(newline == std::string_view::npos ? osd_list.size()
                                                                     : newline + 1);

            const auto start = line.find_first_not_of(" \t\r\v\f");
            if (start == std::string_view::npos) { continue; }
            line.remove_prefix(start);
            // Match stoi's optional '+' and numeric prefix handling.
            if (line.front() == '+') {
                line.remove_prefix(1);
                if (line.empty() || line.front() < '0' || line.front() > '9') { continue; }
            }
            int32_t osd_id;
            if (std::from_chars(line.data(), line.data() + line.size(), osd_id).ec == std::errc{}) {
                existing_osds.push_back(osd_id);
            }
        }
        return existing_osds;
    }

    // 确认列表中的osd是否都在集群中
    int32_t checkOsdInCluster(std::string osd_list_str, int32_t* osdIdList, uint32_t listSize)
    {
        if (listSize > 0 && osdIdList == nullptr) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Invalid osdIdList in checkOsdInCluster");
            return -1;
        }

        std::vector<int32_t> existing_osds = getOsds(osd_list_str);

        // 检查请求的每个 OSD 是否存在
        for (uint32_t i = 0; i < listSize; ++i) {
            int32_t osd_id = osdIdList[i];
            bool found = false;
            for (size_t j = 0; j < existing_osds.size(); ++j) {
                if (existing_osds[j] == osd_id) {
                    found = true;
                    break;
                }
            }
            if (!found) {
                AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                          "OSD " + std::to_string(osd_id) + " does not exist in cluster");
                return -1;
            }
        }
        return 0;
    }

    // Return 0 with the rule name, a MON error, or -EIO for an invalid reply.
    int32_t query_pool_crush_rule(const std::string& poolName, std::string* boundRule,
                                  std::string* outs)
    {
        ceph::bufferlist outbl;
        outs->clear();
        int32_t ret = mon_command_sync({R"({"prefix":"osd pool get","pool":")" + poolName +
                                        R"(","var":"crush_rule","format":"json"})"},
                                       &outbl, outs);
        if (ret < 0) { return ret; }

        JSONParser response;
        auto* rule = response.parse(outbl.c_str(), outbl.length()) ? response.find_obj("crush_rule")
                                                                   : nullptr;
        if (!rule || !rule->get_data_val().quoted) {
            *outs = "invalid crush rule reply from monitor";
            return -EIO;
        }
        *boundRule = rule->get_data();
        return 0;
    }

    int32_t ClearRedundantCrushRoot()
    {
        ceph::bufferlist outbl;
        std::string outs;

        outbl.clear();
        outs.clear();
        int32_t ret = mon_command_sync({R"({"prefix": "osd crush dump"})"}, &outbl, &outs);
        if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Failed to query crush dump: " + outs);
            return ret;
        }
        JSONParser crush_dump;
        auto* buckets = crush_dump.parse(outbl.c_str(), outbl.length())
                            ? crush_dump.find_obj("buckets")
                            : nullptr;
        if (!buckets || !buckets->is_array()) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Invalid CRUSH bucket dump");
            return -EIO;
        }

        std::vector<std::string> empty_roots;
        for (auto it = buckets->find_first(); !it.end(); ++it) {
            auto* bucket = *it;
            auto* type = bucket->find_obj("type_name");
            auto* name = bucket->find_obj("name");
            auto* items = bucket->find_obj("items");
            if (!type || type->get_data() != "root" || !name || !name->get_data_val().quoted ||
                name->get_data().empty() || name->get_data() == "default" || !items ||
                !items->is_array() || !items->find_first().end()) {
                continue;
            }
            empty_roots.push_back(name->get_data());
            AGENT_LOG(logger, ::agent::LogLevel::INFO,
                      "Crush root " + name->get_data() + " is empty, will be cleaned up");
        }

        if (empty_roots.empty()) {
            AGENT_LOG(logger, ::agent::LogLevel::INFO,
                      "No empty crush root found, nothing to clean");
            return 0;
        }

        outbl.clear();
        outs.clear();
        ret = mon_command_sync({R"({"prefix": "osd crush rule dump"})"}, &outbl, &outs);
        if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Failed to query crush rule dump: " + outs);
            return ret;
        }
        JSONParser rule_dump;
        if (!rule_dump.parse(outbl.c_str(), outbl.length())) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Invalid CRUSH rule dump");
            return -EIO;
        }
        auto* rules = rule_dump.is_array() ? &rule_dump : rule_dump.find_obj("rules");
        if (!rules || !rules->is_array()) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Missing CRUSH rules in rule dump");
            return -EIO;
        }

        outbl.clear();
        outs.clear();
        ret = mon_command_sync({R"({"prefix": "osd pool ls"})"}, &outbl, &outs);
        if (ret < 0) {
            AGENT_LOG(logger, ::agent::LogLevel::ERROR, "Failed to query pool list: " + outs);
            return ret;
        }
        std::string pool_list_str = outbl.to_str();
        std::vector<std::string> pool_names;
        size_t ppos = 0;
        while (ppos < pool_list_str.length()) {
            size_t pnl = pool_list_str.find('\n', ppos);
            if (pnl == std::string::npos) { pnl = pool_list_str.length(); }
            std::string one = pool_list_str.substr(ppos, pnl - ppos);
            size_t lead_pos = one.find_first_not_of(" \t\r\n");
            if (lead_pos != std::string::npos) {
                size_t tail_pos = one.find_last_not_of(" \t\r\n");
                pool_names.push_back(one.substr(lead_pos, tail_pos - lead_pos + 1));
            }
            ppos = pnl + 1;
        }

        // 逐个清理空 root
        for (size_t i = 0; i < empty_roots.size(); ++i) {
            const std::string& root_name = empty_roots[i];
            AGENT_LOG(logger, ::agent::LogLevel::INFO,
                      "Cleaning up redundant crush root: " + root_name);

            std::vector<std::string> bound_rules;
            for (auto it = rules->find_first(); !it.end(); ++it) {
                auto* rule = *it;
                auto* rule_name = rule->find_obj("rule_name");
                auto* steps = rule->find_obj("steps");
                if (!rule_name || !rule_name->get_data_val().quoted || !steps ||
                    !steps->is_array()) {
                    continue;
                }
                for (auto step = steps->find_first(); !step.end(); ++step) {
                    auto* item_name = (*step)->find_obj("item_name");
                    if (item_name && item_name->get_data() == root_name) {
                        bound_rules.push_back(rule_name->get_data());
                        break;
                    }
                }
            }

            bool pool_delete_failed = false;
            for (size_t r = 0; r < bound_rules.size(); ++r) {
                const std::string& bound_rule = bound_rules[r];
                for (size_t p = 0; p < pool_names.size(); ++p) {
                    const std::string& pool_name = pool_names[p];
                    std::string pool_rule;
                    int32_t get_ret = query_pool_crush_rule(pool_name, &pool_rule, &outs);
                    if (get_ret < 0) {
                        AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                                  "Failed to get crush rule of pool " + pool_name + ": " + outs);
                        continue;
                    }
                    if (pool_rule != bound_rule) { continue; }
                    // 删除绑定的 ceph pool
                    outbl.clear();
                    outs.clear();
                    int32_t del_ret = mon_command_sync(
                        {std::string("{\"prefix\": \"osd pool delete\", \"pool\": \"") + pool_name +
                         "\", \"pool2\": \"" + pool_name +
                         "\", \"yes_i_really_really_mean_it\": true}"},
                        &outbl, &outs);
                    if (del_ret < 0) {
                        AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                                  "Failed to delete pool " + pool_name + ": " + outs);
                        pool_delete_failed = true;
                    } else {
                        AGENT_LOG(
                            logger, ::agent::LogLevel::INFO,
                            "Deleted ceph pool " + pool_name + " bound to rule " + bound_rule);
                    }
                }
            }
            if (pool_delete_failed) {
                AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                          "Skip deleting crush root " + root_name +
                              " because bound ceph pool cleanup failed");
                continue;
            }

            bool rule_delete_failed = false;
            for (size_t r = 0; r < bound_rules.size(); ++r) {
                const std::string& bound_rule = bound_rules[r];
                outbl.clear();
                outs.clear();
                ret = mon_command_sync(
                    {std::string("{\"prefix\": \"osd crush rule rm\", \"name\": \"") + bound_rule +
                     "\"}"},
                    &outbl, &outs);
                if (ret < 0) {
                    AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                              "Failed to delete crush rule " + bound_rule + ": " + outs);
                    rule_delete_failed = true;
                    continue;
                }
                AGENT_LOG(logger, ::agent::LogLevel::INFO, "Deleted crush rule: " + bound_rule);
            }
            if (rule_delete_failed) {
                AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                          "Skip deleting crush root " + root_name +
                              " because bound crush rule cleanup failed");
                continue;
            }

            // 删除 root bucket
            outbl.clear();
            outs.clear();
            ret = mon_command_sync({std::string("{\"prefix\": \"osd crush remove\", \"name\": \"") +
                                    root_name + "\"}"},
                                   &outbl, &outs);
            if (ret == -EBUSY) {
                AGENT_LOG(logger, ::agent::LogLevel::WARNING,
                          "Crush root " + root_name + " is still in use, skip cleanup: " + outs);
                continue;
            }
            if (ret < 0) {
                AGENT_LOG(logger, ::agent::LogLevel::ERROR,
                          "Failed to delete crush root " + root_name + ": " + outs);
                continue;
            }
            AGENT_LOG(logger, ::agent::LogLevel::INFO, "Deleted crush root: " + root_name);
        }
        return 0;
    }

    boost::intrusive_ptr<CephContext> cct;
    std::unique_ptr<ceph::async::io_context_pool> poolctx;
    std::shared_ptr<MonClient> monc;
    std::unique_ptr<Messenger> messenger;
    std::unique_ptr<KVOSDMapDispatcher> dispatcher;
    std::unique_ptr<boost::asio::steady_timer> heartbeat_timer;
    OSDSuperblock superblock;
    entity_addrvec_t boot_addrs;
    entity_addrvec_t business_addrs_;

    mutable std::mutex state_lock;
    std::mutex shutdown_lock;
    bool starting = false;
    // internal state. Will briefly becomes false during the IP-switch rebuild
    // (shutdown+re-init) window
    bool initialized = false;
    // Flag for whether the external caller has performed the first init: set to
    // true on the first successful init and never reset.
    bool externally_initialized_ = false;
    bool heartbeat_running = false;
    // 主动停止发心跳 (stop_heartbeat) 标记: 为 true 时 IP 切换重启后不自动
    // 恢复发心跳, 需外部显式 start_heartbeat() 恢复
    bool heartbeat_manually_stopped_ = false;
    AgentState state = AgentState::DOWN;
    bool awaiting_first_boot_ = false;
    bool self_healing_ = false;
    // 被动停机已执行：让仍在自旋的重建线程退出，直接新的 init 成功
    bool timeout_down_fired_ = false;
    std::mutex heal_thread_mtx;
    std::thread heal_thread;
    bool heal_stop = false;
    std::shared_ptr<std::atomic<bool>> healing_flag = std::make_shared<std::atomic<bool>>(false);
    std::chrono::seconds current_retry_delay{
        0};  // 0 = 哨兵值, send_boot 中初始化为 BOOT_RETRY_DELAY
    bool stopping = false;
    bool pool_started = false;
    bool messenger_started = false;
    bool monc_started = false;
    int heartbeat_interval = 1;
    // 业务错误码：ceph pool 已存在但其绑定crush rule 与期望不一致
    static constexpr int32_t ERR_POOL_RULE_MISMATCH = 1044;
    static constexpr int jitter_ms_range = 1000;  // 心跳随机抖动时间, 毫秒为单位
    std::mt19937 rng{std::random_device{}()};
    std::uniform_int_distribution<int> jitter_dist{-jitter_ms_range, jitter_ms_range};
    epoch_t osdmap_epoch = 0;
    std::chrono::seconds boot_beacon_delay{0};
    AgentLogger* logger = nullptr;
    KVAgentTimeoutDownCb timeout_down_cb_ = nullptr;

    // ---- DPU IP 切换 feature 状态 ----
    KVAgentConfig saved_config_;  // Configuration before source rotation.
    size_t mon_source_index_ = 0;
    size_t mon_source_count_ = 0;
    std::unique_ptr<boost::asio::steady_timer> mon_watch_timer;  // MON断链监控定时器
    std::unique_ptr<boost::asio::steady_timer> osdmap_check_timer;
    bool mon_was_connected_ = false;                             // 上一次 monc->is_connected() 结果
    std::chrono::steady_clock::time_point mon_disconnect_since_{};
    bool reinitializing_ = false;  // Preserve the selected MON source while rebuilding.
    bool ip_switch_abort_requested_ = false;
    std::mutex rebuild_mutex;
};

}  // namespace

}  // namespace agent

namespace agent {

std::unique_ptr<KVAgentImpl> create_kv_osd_agent() { return std::make_unique<KVOSDAgent>(); }

}  // namespace agent
