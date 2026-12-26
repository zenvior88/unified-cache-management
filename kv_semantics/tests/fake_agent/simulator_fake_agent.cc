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

// Test-only ABI fixture. Never linked into the simulator or the production library.
// It stands in for the monitor as well: it allocates the OSD id when the caller
// asks for one, and it enforces that a DPU only touches its own OSD.
#include <cerrno>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <string>
#include <string_view>
#include <unistd.h>
#include "KVAgent.h"
#include "KVClientAgentABI.h"

// Each isolated worker runs one level below the supervisor's temporary directory.
static std::filesystem::path state(const std::string& name)
{
    return std::filesystem::current_path().parent_path() / name;
}

struct kv_agent_handle {
    bool active = false;
    kv_agent_identity identity{};
};
struct kv_client_agent_handle {};

uint32_t kv_agent_get_abi_version() { return KV_OSD_AGENT_ABI_VERSION; }
kv_agent_handle* kv_agent_create() { return new kv_agent_handle; }
void kv_agent_destroy(kv_agent_handle* h) { delete h; }

int32_t kv_agent_init(kv_agent_handle* h, const kv_osd_agent_config* c, uint32_t v, size_t n,
                      kv_agent_identity* identity)
{
    if (identity == nullptr || n != sizeof(*c) || v != KV_OSD_AGENT_ABI_VERSION ||
        c->osd_uuid == nullptr || c->register_key == nullptr ||
        std::string(c->register_key) != "dummy") {
        return -1;
    }
    if (c->osd_id >= 0) {
        // The caller owns an identity already; reuse it as it is.
        if (c->osd_keyring == nullptr) { return -1; }
        h->identity.osd_id = c->osd_id;
        std::snprintf(h->identity.osd_uuid, sizeof(h->identity.osd_uuid), "%s", c->osd_uuid);
        std::snprintf(h->identity.osd_keyring, sizeof(h->identity.osd_keyring), "%s",
                      c->osd_keyring);
    } else {
        // Stand in for "osd new": the monitor allocates the id.
        h->identity.osd_id = static_cast<int32_t>(c->dpu_id);
        std::snprintf(h->identity.osd_uuid, sizeof(h->identity.osd_uuid), "%s", c->osd_uuid);
        std::snprintf(h->identity.osd_keyring, sizeof(h->identity.osd_keyring), "AQfixture==");
    }
    *identity = h->identity;
    std::ofstream(state("agents"), std::ios::app) << c->dpu_id << " " << getpid() << "\n";
    return 0;
}

int32_t kv_agent_start_heartbeat(kv_agent_handle* h)
{
    h->active = true;
    return 0;
}

int32_t kv_agent_stop_heartbeat(kv_agent_handle* h)
{
    if (!h->active) return -2;
    h->active = false;
    return 0;
}

int32_t kv_agent_osd_in_async(kv_agent_handle*, kv_agent_async_cb cb, void* ctx)
{
    std::ofstream(state("commands"), std::ios::app) << "osd_in\n";
    cb(0, ctx);
    return 0;
}

int32_t kv_agent_osd_out_async(kv_agent_handle*, kv_agent_async_cb cb, void* ctx)
{
    std::ofstream(state("commands"), std::ios::app) << "osd_out\n";
    cb(0, ctx);
    return 0;
}

int32_t kv_agent_retire_async(kv_agent_handle* h, kv_agent_async_cb cb, void* ctx)
{
    std::ofstream(state("commands"), std::ios::app) << "retire\n";
    h->active = false;
    cb(0, ctx);
    return 0;
}

int32_t kv_agent_purge_osd_async(kv_agent_handle* h, kv_agent_async_cb cb, void* ctx)
{
    std::ofstream(state("commands"), std::ios::app) << "purge " << h->identity.osd_id << "\n";
    cb(h->identity.osd_id >= 0 ? 0 : -22, ctx);
    return 0;
}

// Only the OSD this DPU runs may appear in a CRUSH request.
static bool owns(kv_agent_handle* h, const int32_t* ids, uint32_t count)
{
    for (uint32_t i = 0; i < count; ++i)
        if (ids[i] != h->identity.osd_id) return false;
    return true;
}

uint32_t kv_client_agent_get_abi_version() { return KV_CLIENT_AGENT_ABI_VERSION; }
kv_client_agent_handle* kv_client_agent_create() { return new kv_client_agent_handle; }
void kv_client_agent_destroy(kv_client_agent_handle* h) { delete h; }
int32_t kv_client_agent_init(kv_client_agent_handle*, const kv_client_agent_config*,
                             uint32_t version, size_t size)
{
    return version == KV_CLIENT_AGENT_ABI_VERSION && size == sizeof(kv_client_agent_config) ? 0
                                                                                            : -1;
}

int32_t kv_client_agent_start(kv_client_agent_handle*)
{
    std::ofstream(state("agents"), std::ios::app) << "-1 " << getpid() << "\n";
    return 0;
}

int32_t kv_client_agent_stop(kv_client_agent_handle*) { return 0; }
void kv_client_agent_free_node_views(kv_client_agent_handle*, kv_client_agent_node_view*, size_t) {}

int32_t kv_agent_create_crush_root_async(kv_agent_handle* h, char* pool, uint32_t len, int32_t* ids,
                                         uint32_t count, kv_agent_async_cb cb, void* ctx)
{
    std::ofstream(state("commands"), std::ios::app) << "create_crush_root\n";
    cb(std::string_view(pool, len) == "alpha" && owns(h, ids, count) ? 0 : -22, ctx);
    return 0;
}

int32_t kv_agent_create_ceph_pool_async(kv_agent_handle*, char* pool, uint32_t len, char* ns,
                                        uint32_t count, kv_agent_async_cb cb, void* ctx)
{
    std::ofstream(state("commands"), std::ios::app) << "create_ceph_pool\n";
    cb(std::string_view(pool, len) == "alpha" && std::string_view(ns, count) == "images" ? 0 : -22,
       ctx);
    return 0;
}

int32_t kv_agent_delete_crush_root_async(kv_agent_handle* h, char* pool, uint32_t len, int32_t* ids,
                                         uint32_t count, kv_agent_async_cb cb, void* ctx)
{
    std::ofstream(state("commands"), std::ios::app) << "delete_crush_root\n";
    cb(std::string_view(pool, len) == "alpha" && owns(h, ids, count) ? 0 : -22, ctx);
    return 0;
}

int32_t kv_agent_delete_ceph_pool_async(kv_agent_handle*, char* pool, uint32_t len, char* ns,
                                        uint32_t count, kv_agent_async_cb cb, void* ctx)
{
    std::ofstream(state("commands"), std::ios::app) << "delete_ceph_pool\n";
    cb(std::string_view(pool, len) == "alpha" && std::string_view(ns, count) == "images" ? 0 : -22,
       ctx);
    return 0;
}

int32_t kv_agent_osd_crush_rm_async(kv_agent_handle*, kv_agent_async_cb cb, void* ctx)
{
    std::ofstream(state("commands"), std::ios::app) << "osd_crush_rm\n";
    cb(0, ctx);
    return 0;
}

int32_t kv_agent_is_crush_root_empty_async(kv_agent_handle*, char*, uint32_t, bool* isEmpty,
                                           kv_agent_async_cb cb, void* ctx)
{
    *isEmpty = true;
    cb(0, ctx);
    return 0;
}
