/*
 * Copyright (c) Huawei Technologies Co., Ltd. 2026-2026. All rights reserved.
 * Description: KV OSD Client Agent实现
 */

// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>
#include "KVClientAgentImpl.h"
// Ceph auth headers use ceph_assert in template definitions.
#include "include/ceph_assert.h"
#include "auth/AuthClient.h"
#include "auth/none/AuthNoneProtocol.h"
#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "common/common_init.h"
#include "common/config.h"
#include "include/ceph_fs.h"
#include "include/encoding.h"
#include "messages/MOSDMap.h"
#include "msg/Dispatcher.h"
#include "msg/Messenger.h"
#include "osd/OSDMap.h"

namespace agent {
namespace {

// OSD Agent 固定监听端口, 与 KVOSDAgent 中 KV_OSD_AGENT_DEFAULT_PORT 一致.
// OSDMap 中地址端口为 0 时用此值补齐.
constexpr int KV_OSD_AGENT_DEFAULT_PORT = 6800;

constexpr char KV_CLIENT_NAME[] = "client.kv-direct";

// Handle the msgr2 AUTH_NONE handshake for OSDMap requests to DPUs without a MON session.
class NoneAuthClient final : public AuthClient {
public:
    void set_logger(AgentLogger* logger) { logger_ = logger; }

    int get_auth_request(Connection* con, AuthConnectionMeta*, uint32_t* method,
                         std::vector<uint32_t>* modes, ceph::buffer::list* out) override
    {
        if (con->get_peer_type() != CEPH_ENTITY_TYPE_OSD) { return -EACCES; }
        // The DPU's MonClient still reads the client identity from the AUTH_NONE authorizer.
        AuthNoneAuthorizer authorizer;
        EntityName name;
        name.from_str(KV_CLIENT_NAME);
        authorizer.build_authorizer(name, 0);
        *method = CEPH_AUTH_NONE;
        // Offer only CRC mode because AUTH_NONE does not negotiate a session key.
        *modes = {CEPH_CON_MODE_CRC};
        *out = std::move(authorizer.bl);
        return 0;
    }

    int handle_auth_reply_more(Connection*, AuthConnectionMeta*, const ceph::buffer::list&,
                               ceph::buffer::list*) override
    {
        return -EACCES;
    }

    int handle_auth_done(Connection* con, AuthConnectionMeta*, uint64_t, uint32_t mode,
                         const ceph::buffer::list&, CryptoKey*, std::string*) override
    {
        if (mode != CEPH_CON_MODE_CRC) {
            AGENT_LOG(logger_, LogLevel::WARNING,
                      "[AUTH] AUTH_NONE unexpected connection mode=" + std::to_string(mode) +
                          " peer=" + con->get_peer_addr().get_legacy_str());
            return -EACCES;
        }
        return 0;
    }

    int handle_auth_bad_method(Connection* con, AuthConnectionMeta*, uint32_t method, int result,
                               const std::vector<uint32_t>& methods,
                               const std::vector<uint32_t>& modes) override
    {
        std::string allowed = " allowed_methods=";
        for (auto value : methods) { allowed += " " + std::to_string(value); }
        allowed += " allowed_modes=";
        for (auto value : modes) { allowed += " " + std::to_string(value); }
        AGENT_LOG(logger_, LogLevel::WARNING,
                  "[AUTH] AUTH_NONE rejected peer=" + con->get_peer_addr().get_legacy_str() +
                      " method=" + std::to_string(method) + " result=" + std::to_string(result) +
                      allowed);
        return -EACCES;
    }

private:
    AgentLogger* logger_ = nullptr;
};

struct ViewRefreshState {
    std::thread thread;
    std::condition_variable cv;
    std::mutex mutex;
    std::atomic<bool> stop{false};
    ConnectionRef pending_conn;
    bool reply_ok = false;
    std::chrono::seconds interval{KV_VIEW_REFRESH_INTERVAL_DEFAULT};
    std::chrono::seconds timeout{KV_VIEW_FETCH_TIMEOUT_DEFAULT};
};

class KVOSDClientAgent final : public KVClientAgentImpl, public Dispatcher {
public:
    KVOSDClientAgent() : Dispatcher(nullptr) {}

    ~KVOSDClientAgent() override { shutdown(); }

    int init(const KVClientAgentConfig& config, AgentLogger* agent_logger) override
    {
        std::lock_guard guard(lock);
        if (quiesced) { return -ESHUTDOWN; }
        if (initialized) { return -EALREADY; }
        logger = agent_logger;
        if (!parse_config(config)) {
            AGENT_LOG(logger, LogLevel::ERROR, "[INIT] invalid DPU seed list or expected FSID");
            return -EINVAL;
        }

        CephInitParameters params(CEPH_ENTITY_TYPE_CLIENT);
        params.name.from_str(KV_CLIENT_NAME);
        context = boost::intrusive_ptr<CephContext>(
            common_preinit(params, CODE_ENVIRONMENT_LIBRARY, 0), false);
        common_init_finish(context.get());
        Dispatcher::cct = context.get();
        messenger.reset(Messenger::create_client_messenger(context.get(), "kv-client-agent"));
        if (!messenger) { return -ENOMEM; }
        auth_client_.set_logger(logger);
        messenger->set_auth_client(&auth_client_);
        messenger->add_dispatcher_tail(this);
        const int r = messenger->start();
        if (r < 0) { return r; }

        if (config.view_refresh_interval > 0) {
            refresh_.interval = std::chrono::seconds(config.view_refresh_interval);
        }
        if (config.view_fetch_timeout > 0) {
            refresh_.timeout = std::chrono::seconds(config.view_fetch_timeout);
        }
        initialized = true;
        AGENT_LOG(logger, LogLevel::INFO,
                  "[INIT] seeds=[" + config.dpu_seed_addrs +
                      "] expected_fsid=" + expected_fsid_.to_string() +
                      " auth=none mode=crc refresh_s=" + std::to_string(refresh_.interval.count()) +
                      " fetch_timeout_s=" + std::to_string(refresh_.timeout.count()));
        return 0;
    }

    int start() override { return start_view_refresh(); }

    uint64_t get_epoch() const override
    {
        std::lock_guard guard(lock);
        return osdmap.get_epoch();
    }

    std::vector<KVClientNodeView> get_view() const override
    {
        std::lock_guard guard(lock);
        std::vector<KVClientNodeView> result;
        for (int osd = 0; osd < osdmap.get_max_osd(); ++osd) {
            if (!osdmap.exists(osd)) { continue; }
            KVClientNodeView node{
                .osd_id = osd,
                .up = osdmap.is_up(osd),
                .in = osdmap.is_in(osd),
            };
            for (const auto& address : osdmap.get_cluster_addrs(osd).v) {
                const auto ip = address.ip_only_to_str();
                if (std::find(node.addrs.begin(), node.addrs.end(), ip) == node.addrs.end()) {
                    node.addrs.push_back(ip);
                }
            }
            result.push_back(std::move(node));
        }
        return result;
    }

    std::vector<KVClientNodeView> get_view_by_ns(const std::string& ns, bool up,
                                                 bool in) const override
    {
        std::lock_guard guard(lock);
        std::vector<KVClientNodeView> result;

        for (int32_t osd : get_ns_osds(ns)) {
            if (osd < 0 || !osdmap.exists(osd)) { continue; }
            if (osdmap.is_up(osd) != up || osdmap.is_in(osd) != in) { continue; }
            KVClientNodeView node{
                .osd_id = osd,
                .up = osdmap.is_up(osd),
                .in = osdmap.is_in(osd),
            };
            for (const auto& address : osdmap.get_cluster_addrs(osd).v) {
                const auto ip = address.ip_only_to_str();
                if (std::find(node.addrs.begin(), node.addrs.end(), ip) == node.addrs.end()) {
                    node.addrs.push_back(ip);
                }
            }
            result.push_back(std::move(node));
        }
        return result;
    }

    std::vector<KVClientNodeView> get_up_in_by_ns(const std::string& ns) const override
    {
        return get_view_by_ns(ns, true, true);
    }

    std::vector<KVClientNodeView> get_down_in_by_ns(const std::string& ns) const override
    {
        return get_view_by_ns(ns, false, true);
    }

    std::vector<KVClientNodeView> get_up_out_by_ns(const std::string& ns) const override
    {
        return get_view_by_ns(ns, true, false);
    }

    std::vector<KVClientNodeView> get_down_out_by_ns(const std::string& ns) const override
    {
        return get_view_by_ns(ns, false, false);
    }

    std::vector<KVClientNodeView> get_in() const override
    {
        std::lock_guard guard(lock);
        std::vector<KVClientNodeView> result;
        for (int osd = 0; osd < osdmap.get_max_osd(); ++osd) {
            if (!osdmap.exists(osd)) { continue; }
            if (!osdmap.is_in(osd)) { continue; }
            KVClientNodeView node{
                .osd_id = osd,
                .up = osdmap.is_up(osd),
                .in = osdmap.is_in(osd),
            };
            for (const auto& address : osdmap.get_cluster_addrs(osd).v) {
                const auto ip = address.ip_only_to_str();
                if (std::find(node.addrs.begin(), node.addrs.end(), ip) == node.addrs.end()) {
                    node.addrs.push_back(ip);
                }
            }
            result.push_back(std::move(node));
        }
        return result;
    }

    std::vector<KVClientNodeView> get_in_by_ns(const std::string& ns) const override
    {
        std::lock_guard guard(lock);
        std::vector<KVClientNodeView> result;

        for (int32_t osd : get_ns_osds(ns)) {
            if (osd < 0 || !osdmap.exists(osd)) { continue; }
            if (!osdmap.is_in(osd)) { continue; }
            KVClientNodeView node{
                .osd_id = osd,
                .up = osdmap.is_up(osd),
                .in = osdmap.is_in(osd),
            };
            for (const auto& address : osdmap.get_cluster_addrs(osd).v) {
                const auto ip = address.ip_only_to_str();
                if (std::find(node.addrs.begin(), node.addrs.end(), ip) == node.addrs.end()) {
                    node.addrs.push_back(ip);
                }
            }
            result.push_back(std::move(node));
        }
        return result;
    }

    std::vector<std::string> get_all_ns_names() const override
    {
        std::lock_guard guard(lock);
        std::set<std::string> names;
        for (const auto& [pool_id, pool] : osdmap.get_pools()) {
            auto ns = extract_kvns_name(osdmap.get_pool_name(pool_id), pool.get_crush_rule());
            if (!ns.empty()) { names.insert(std::move(ns)); }
        }
        return {names.begin(), names.end()};
    }

    int start_view_refresh() override
    {
        std::lock_guard guard(lock);
        if (!initialized) { return -ENOTCONN; }
        if (refresh_.thread.joinable()) { return -EALREADY; }
        refresh_.stop = false;
        refresh_.thread = std::thread(&KVOSDClientAgent::view_refresh_loop, this);
        return 0;
    }

    int stop_view_refresh() override
    {
        {
            std::lock_guard guard(refresh_.mutex);
            refresh_.stop = true;
            refresh_.cv.notify_all();
        }
        if (refresh_.thread.joinable()) { refresh_.thread.join(); }
        return 0;
    }

    // Lifecycle calls must not run concurrently; repeated calls are safe.
    void shutdown() override
    {
        stop_view_refresh();
        {
            std::lock_guard guard(lock);
            quiesced = true;
        }
        if (initialized) {
            messenger->shutdown();
            messenger->wait();
            initialized = false;
        }
        messenger.reset();
        Dispatcher::cct = nullptr;
        context.reset();
    }

    bool ms_dispatch(Message* message) override
    {
        if (message->get_type() != CEPH_MSG_OSD_MAP) { return false; }
        auto* map = static_cast<MOSDMap*>(message);
        {
            std::lock_guard guard(refresh_.mutex);
            const auto& conn = map->get_connection();
            if (conn && conn == refresh_.pending_conn && map->get_source().is_osd()) {
                finish_fetch_locked(conn.get(), apply_osdmap(*map));
            }
        }
        map->put();
        return true;
    }

    bool ms_handle_reset(Connection* c) override
    {
        handle_disconnect(c, "reset");
        return false;
    }

    void ms_handle_remote_reset(Connection* c) override { handle_disconnect(c, "remote_reset"); }
    bool ms_handle_refused(Connection* c) override
    {
        handle_disconnect(c, "refused");
        return false;
    }

private:
    void handle_disconnect(Connection* c, const char* reason)
    {
        {
            std::lock_guard guard(refresh_.mutex);
            if (refresh_.pending_conn.get() != c) { return; }
            finish_fetch_locked(c, false);
        }
        AGENT_LOG(logger, LogLevel::WARNING,
                  "[CONN] peer=" + c->get_peer_addr().get_legacy_str() + " event=" + reason);
    }

    bool parse_config(const KVClientAgentConfig& config)
    {
        if (!expected_fsid_.parse(config.expected_fsid.c_str()) || expected_fsid_.is_zero()) {
            return false;
        }
        std::vector<entity_addr_t> seeds;
        for (size_t begin = 0;;) {
            const auto comma = config.dpu_seed_addrs.find(',', begin);
            const auto token = config.dpu_seed_addrs.substr(begin, comma - begin);
            entity_addr_t seed;
            const char* end = nullptr;
            if (!seed.parse(token.c_str(), &end) || *end != '\0' || !seed.is_ip() ||
                seed.is_blank_ip()) {
                return false;
            }
            seed.set_type(entity_addr_t::TYPE_MSGR2);
            if (seed.get_port() == 0) { seed.set_port(KV_OSD_AGENT_DEFAULT_PORT); }
            seeds.push_back(seed);
            if (comma == std::string::npos) { break; }
            begin = comma + 1;
        }
        seed_addrs_ = std::move(seeds);
        return true;
    }

    void finish_fetch_locked(Connection* connection, bool ok)
    {
        if (refresh_.pending_conn.get() != connection) { return; }
        refresh_.reply_ok = ok;
        refresh_.pending_conn.reset();
        refresh_.cv.notify_all();
    }

    bool matches_fsid(const uuid_d& fsid) const
    {
        if (fsid == expected_fsid_) { return true; }
        AGENT_LOG(logger, LogLevel::WARNING,
                  "[OSDMAP] FSID mismatch expected=" + expected_fsid_.to_string() +
                      " received=" + fsid.to_string());
        return false;
    }

    bool apply_osdmap(const MOSDMap& message)
    {
        std::lock_guard guard(lock);
        const auto current = osdmap.get_epoch();
        if (quiesced) { return false; }
        if (message.newest_map == 0) {
            AGENT_LOG(logger, LogLevel::WARNING,
                      "[OSDMAP] DPU not ready peer=" +
                          message.get_connection()->get_peer_addr().get_legacy_str());
            return false;
        }
        if (!matches_fsid(message.fsid)) { return false; }
        if (message.newest_map < current) {
            AGENT_LOG(logger, LogLevel::WARNING,
                      "[OSDMAP] stale reply peer=" +
                          message.get_connection()->get_peer_addr().get_legacy_str() +
                          " local=" + std::to_string(current) +
                          " remote=" + std::to_string(message.newest_map));
            return false;
        }
        if (message.maps.empty() && message.incremental_maps.empty()) {
            if (message.newest_map == current) { return true; }
            AGENT_LOG(logger, LogLevel::WARNING,
                      "[OSDMAP] empty reply for newer epoch=" + std::to_string(message.newest_map));
            return false;
        }

        OSDMap next;
        try {
            if (!message.maps.empty()) {
                auto map_data = message.maps.rbegin()->second.cbegin();
                next.decode(map_data);
                if (!matches_fsid(next.get_fsid())) { return false; }
            } else {
                if (current == 0) {
                    AGENT_LOG(logger, LogLevel::WARNING, "[OSDMAP] incremental without base map");
                    return false;
                }
                next.deepish_copy_from(osdmap);
                for (const auto& [epoch, encoded] : message.incremental_maps) {
                    if (epoch != next.get_epoch() + 1) {
                        AGENT_LOG(logger, LogLevel::WARNING,
                                  "[OSDMAP] incremental gap expected=" +
                                      std::to_string(next.get_epoch() + 1) +
                                      " received=" + std::to_string(epoch));
                        return false;
                    }
                    auto update_data = encoded.cbegin();
                    OSDMap::Incremental update(update_data);
                    if (!matches_fsid(update.fsid)) { return false; }
                    if (update.epoch != epoch || next.apply_incremental(update) < 0 ||
                        next.get_epoch() != epoch) {
                        AGENT_LOG(logger, LogLevel::WARNING,
                                  "[OSDMAP] invalid incremental epoch=" + std::to_string(epoch));
                        return false;
                    }
                    // An incremental can replace the map with an embedded full map.
                    if (!matches_fsid(next.get_fsid())) { return false; }
                }
            }
        } catch (const ceph::buffer::error& e) {
            AGENT_LOG(logger, LogLevel::WARNING,
                      "[OSDMAP] decode failed: " + std::string(e.what()));
            return false;
        }
        if (next.get_epoch() != message.newest_map) {
            AGENT_LOG(logger, LogLevel::WARNING,
                      "[OSDMAP] epoch mismatch decoded=" + std::to_string(next.get_epoch()) +
                          " advertised=" + std::to_string(message.newest_map));
            return false;
        }
        osdmap.deepish_copy_from(next);
        AGENT_LOG(logger, LogLevel::INFO,
                  "[OSDMAP] epoch=" + std::to_string(current) + "->" +
                      std::to_string(osdmap.get_epoch()) +
                      " type=" + (message.maps.empty() ? "incremental" : "full") +
                      " peer=" + message.get_connection()->get_peer_addr().get_legacy_str());
        return true;
    }

    // Use the rule to verify the KV Pool prefix and its byte length suffix.
    std::string extract_kvns_name(std::string_view pool_name, int rule_id) const
    {
        constexpr std::string_view pool_suffix = "-pool";
        constexpr std::string_view rule_suffix = "-rule";
        if (!pool_name.ends_with(pool_suffix)) { return {}; }

        const char* name = osdmap.crush->get_rule_name(rule_id);
        if (!name) { return {}; }
        std::string_view kv_pool(name);
        if (!kv_pool.ends_with(rule_suffix) || kv_pool.size() == rule_suffix.size()) { return {}; }
        kv_pool.remove_suffix(rule_suffix.size());

        pool_name.remove_suffix(pool_suffix.size());
        const auto length_suffix = '-' + std::to_string(kv_pool.size());
        if (!pool_name.ends_with(length_suffix)) { return {}; }
        pool_name.remove_suffix(length_suffix.size());
        if (!pool_name.starts_with(kv_pool)) { return {}; }
        pool_name.remove_prefix(kv_pool.size());
        if (pool_name.size() <= 1 || pool_name.front() != '-') { return {}; }
        return std::string(pool_name.substr(1));
    }

    // The caller holds lock so all members are resolved against the same OSDMap.
    std::set<int32_t> get_ns_osds(const std::string& ns) const
    {
        if (ns.empty()) { return {}; }
        std::set<int32_t> osds;
        for (const auto& [pool_id, pool] : osdmap.get_pools()) {
            const auto pool_name = osdmap.get_pool_name(pool_id);
            const int rule_id = pool.get_crush_rule();
            if (extract_kvns_name(pool_name, rule_id) != ns) { continue; }

            std::set<int> roots;
            osdmap.crush->find_takes_by_rule(rule_id, &roots);
            if (roots.empty()) {
                AGENT_LOG(logger, LogLevel::ERROR,
                          "ns view: skipping pool " + pool_name + " for ns " + ns +
                              ", no CRUSH roots for rule " + std::to_string(rule_id));
                continue;
            }

            std::set<int> member_osds;
            bool valid = true;
            for (int root : roots) {
                const int ret = osdmap.crush->get_all_children(root, &member_osds);
                if (ret < 0) {
                    AGENT_LOG(logger, LogLevel::ERROR,
                              "ns view: skipping pool " + pool_name + " for ns " + ns + ", rule=" +
                                  std::to_string(rule_id) + ", root=" + std::to_string(root) +
                                  ", ret=" + std::to_string(ret));
                    valid = false;
                    break;
                }
            }
            if (valid) { osds.insert(member_osds.begin(), member_osds.end()); }
        }
        return osds;
    }

    struct DpuTarget {
        int osd_id;
        entity_addrvec_t addrs;
    };

    struct DpuCursor {
        int next_osd_id = 0;
        std::vector<size_t> next_addr_idx_by_osd;
    };

    bool refresh_from_dpus(epoch_t epoch, DpuCursor& cursor, std::set<entity_addr_t>& attempted)
    {
        std::vector<DpuTarget> targets;
        size_t max_addrs = 0;
        {
            std::lock_guard guard(lock);
            cursor.next_addr_idx_by_osd.resize(osdmap.get_max_osd());
            for (int id = 0; id < osdmap.get_max_osd(); ++id) {
                if (!osdmap.exists(id) || !osdmap.is_up(id) || !osdmap.is_in(id)) {
                    cursor.next_addr_idx_by_osd[id] = 0;
                    continue;
                }
                const auto& addrs = osdmap.get_cluster_addrs(id);
                if (addrs.v.empty()) { continue; }
                targets.push_back({id, addrs});
                max_addrs = std::max(max_addrs, addrs.v.size());
            }
        }
        const auto first = std::find_if(targets.begin(), targets.end(), [&cursor](const auto& dpu) {
            return dpu.osd_id >= cursor.next_osd_id;
        });
        std::rotate(targets.begin(), first, targets.end());

        // Give each DPU one attempt per pass. Advance its address even on failure so a
        // healthy peer cannot indefinitely mask the next business address of this DPU.
        for (size_t i = 0; i < max_addrs; ++i) {
            for (const auto& dpu : targets) {
                if (refresh_.stop.load()) { return false; }
                const auto count = dpu.addrs.v.size();
                if (i >= count) { continue; }
                auto& next_idx = cursor.next_addr_idx_by_osd[dpu.osd_id];
                const auto idx = next_idx % count;
                next_idx = (idx + 1) % count;
                const auto& addr = dpu.addrs.v[idx];
                if (!attempted.insert(addr).second) { continue; }
                if (fetch_osdmap(addr, epoch)) {
                    cursor.next_osd_id = dpu.osd_id + 1;
                    return true;
                }
            }
        }
        return false;
    }

    bool refresh_from_seeds(epoch_t epoch, size_t& next_seed_idx,
                            std::set<entity_addr_t>& attempted, bool probe_only)
    {
        for (size_t i = 0; i < seed_addrs_.size() && !refresh_.stop.load(); ++i) {
            const auto& addr = seed_addrs_[next_seed_idx];
            next_seed_idx = (next_seed_idx + 1) % seed_addrs_.size();
            if (!attempted.insert(addr).second) { continue; }
            const bool ok = fetch_osdmap(addr, epoch);
            if (ok || probe_only) { return ok; }
        }
        return false;
    }

    void view_refresh_loop()
    {
        using Clock = std::chrono::steady_clock;
        constexpr auto probe_interval = std::chrono::minutes(15);
        auto next_probe = Clock::now() + probe_interval;
        bool refresh_failed = false;
        DpuCursor cursor;
        size_t next_seed_idx = 0;
        while (!refresh_.stop.load()) {
            const auto epoch = static_cast<epoch_t>(get_epoch());
            std::set<entity_addr_t> attempted;
            bool ok = epoch != 0 && refresh_from_dpus(epoch, cursor, attempted);
            if (!ok) {
                ok = refresh_from_seeds(epoch, next_seed_idx, attempted, false);
                next_probe = Clock::now() + probe_interval;
            } else if (get_epoch() != epoch) {
                next_probe = Clock::now() + probe_interval;
            } else if (Clock::now() >= next_probe) {
                // Responsive DPUs can share a stale map. Probe one seed without invalidating
                // success.
                refresh_from_seeds(epoch, next_seed_idx, attempted, true);
                next_probe = Clock::now() + probe_interval;
            }
            if (refresh_.stop.load()) { break; }
            if (!ok && !refresh_failed) {
                AGENT_LOG(logger, LogLevel::WARNING,
                          "[REFRESH] all candidates failed, cached_epoch=" + std::to_string(epoch));
            } else if (ok && refresh_failed) {
                AGENT_LOG(logger, LogLevel::INFO, "[REFRESH] OSDMap refresh recovered");
            }
            refresh_failed = !ok;
            std::unique_lock guard(refresh_.mutex);
            refresh_.cv.wait_for(guard, refresh_.interval, [this] { return refresh_.stop.load(); });
        }
    }

    bool fetch_osdmap(const entity_addr_t& address, epoch_t epoch)
    {
        if (!address.is_msgr2() || address.is_blank_ip()) { return false; }
        auto conn = messenger->connect_to_osd(entity_addrvec_t(address));
        if (!conn) {
            AGENT_LOG(logger, LogLevel::WARNING,
                      "[FETCH] cannot connect to DPU " + address.get_legacy_str());
            return false;
        }
        {
            std::lock_guard guard(refresh_.mutex);
            refresh_.pending_conn = conn;
            refresh_.reply_ok = false;
        }
        auto request = ceph::make_message<MOSDMap>();
        ceph::buffer::list data;
        ceph::encode(epoch, data);
        request->set_data(data);
        const int sent = conn->send_message2(std::move(request));

        bool ok;
        bool timed_out = false;
        {
            std::unique_lock guard(refresh_.mutex);
            if (sent >= 0) {
                timed_out = !refresh_.cv.wait_for(guard, refresh_.timeout, [this] {
                    return refresh_.stop.load() || !refresh_.pending_conn;
                });
            }
            ok = refresh_.reply_ok;
            refresh_.pending_conn.reset();
        }
        if (timed_out) {
            AGENT_LOG(logger, LogLevel::WARNING,
                      "[FETCH] timed out peer=" + address.get_legacy_str() +
                          " epoch=" + std::to_string(epoch));
        } else if (sent < 0) {
            AGENT_LOG(logger, LogLevel::WARNING,
                      "[FETCH] send failed peer=" + address.get_legacy_str() +
                          " result=" + std::to_string(sent));
        }
        if (!ok) { conn->mark_down(); }
        return ok && !refresh_.stop.load();
    }

    NoneAuthClient auth_client_;
    std::vector<entity_addr_t> seed_addrs_;
    uuid_d expected_fsid_;
    boost::intrusive_ptr<CephContext> context;
    std::unique_ptr<Messenger> messenger;
    mutable std::mutex lock;
    OSDMap osdmap;
    AgentLogger* logger = nullptr;
    bool initialized = false;
    bool quiesced = false;
    ViewRefreshState refresh_;
};

}  // namespace

std::unique_ptr<KVClientAgentImpl> create_kv_client_agent()
{
    return std::make_unique<KVOSDClientAgent>();
}

}  // namespace agent
