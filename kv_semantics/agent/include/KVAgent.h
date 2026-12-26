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
#pragma once

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include "AgentLogger.h"

/*
 * ABI v3.
 *
 * The agent owns no state. It never stores an identity, never keeps a record
 * and never calls back into the caller: everything it needs is passed in, and
 * everything it learns is returned. The caller decides whether a DPU may
 * register, which identity it reuses and when it joins or leaves the cluster.
 */
#define KV_OSD_AGENT_ABI_VERSION 3U

#define INVALID_AGENT_HANDLE (-20000)

#if defined(__GNUC__)
#define KV_AGENT_EXPORT __attribute__((visibility("default")))
#else
#define KV_AGENT_EXPORT
#endif

#ifdef __cplusplus
extern "C" {
#endif

typedef struct kv_agent_handle kv_agent_handle;

typedef struct kv_osd_agent_config {
    /* Diagnostics only: the agent never uses it for a decision. */
    uint32_t dpu_id;
    const char* mon_host;
    /* Directory for the agent log. NULL keeps the built in default. */
    const char* log_dir;
    /*
     * Identity of the OSD this DPU runs.
     *
     * osd_id < 0 asks the monitor to allocate one. osd_uuid is always supplied
     * by the caller, so a retry after a partial failure asks for the same OSD
     * again. osd_keyring may be NULL when the monitor generates the secret.
     */
    int32_t osd_id;
    const char* osd_uuid;
    const char* osd_keyring;
    /*
     * Bootstrap CephX entity ("client.<name>"), used only to allocate an
     * identity, to check one and to release it. It never runs the OSD.
     */
    const char* register_name;
    const char* register_key;
    const char* addrs;
    uint32_t osd_mon_heartbeat_interval;
    uint32_t boot_beacon_delay;
} kv_osd_agent_config;

/* Filled by kv_agent_init: the identity the agent ended up running. */
typedef struct kv_agent_identity {
    int32_t osd_id;
    char osd_uuid[64];
    char osd_keyring[256];
} kv_agent_identity;

KV_AGENT_EXPORT uint32_t kv_agent_get_abi_version(void);
KV_AGENT_EXPORT kv_agent_handle* kv_agent_create(void);
/*
 * Starts the agent for one OSD identity. identity is mandatory: when the
 * configuration asks the monitor to allocate an id, this is where the caller
 * learns the id and the secret, and it is the caller's job to keep them.
 */
KV_AGENT_EXPORT int32_t kv_agent_init(kv_agent_handle* agent, const kv_osd_agent_config* config,
                                      uint32_t abi_version, size_t config_size,
                                      kv_agent_identity* identity);
KV_AGENT_EXPORT int32_t kv_agent_is_initialized(kv_agent_handle* agent);
KV_AGENT_EXPORT int32_t kv_agent_is_online(kv_agent_handle* agent);
// Starts the asynchronous heartbeat timer and returns immediately.
KV_AGENT_EXPORT int32_t kv_agent_start_heartbeat(kv_agent_handle* agent);
// 主动停止发心跳: 仅停MOSDBeacon发送并将状态置为down
// 保留通信层与句柄, 可再次kv_agent_start_heartbeat恢复
KV_AGENT_EXPORT int32_t kv_agent_stop_heartbeat(kv_agent_handle* agent);
KV_AGENT_EXPORT void kv_agent_destroy(kv_agent_handle* agent);

/*
 * 异步回调API —— agent内部用线程池执行mon命令
 * 避免调用方在LWT协作式调用上下文被pthread_cond_wait阻塞
 * 回调原型 void cb(int32_t result, void *user_data)
 *   - result 操作返回值 0表示成功 负数表示错误码
 *   - user_data 调用方传入的不透明指针
 * 调用方需保证:
 *   - cb非空, user_data可以为null
 *   - 回调在agent
 * worker线程内被调用, 禁止在其中执行长耗时操作或者反向调用agent的其他API（会与worker现场串行死锁）
 *   - 回调里唤醒调用方线程/任务的同步原语由调用方提供（例如LWT信号量）
 * 入参缓冲区 (kvPoolName/kvnsName/osdIdList 指向的内存) 由 agent 在调用返回前
 * 完成拷贝, 调用方可在返回后立即释放或复用, 无需保持有效直至回调.
 */
typedef void (*kv_agent_async_cb)(int32_t result, void* user_data);

/* Marks this OSD in or out on the monitor. No state is kept by the agent. */
KV_AGENT_EXPORT int32_t kv_agent_osd_in_async(kv_agent_handle* agent, kv_agent_async_cb cb,
                                              void* user_data);
KV_AGENT_EXPORT int32_t kv_agent_osd_out_async(kv_agent_handle* agent, kv_agent_async_cb cb,
                                               void* user_data);

/*
 * Stops the OSD and forbids every automatic restart path of this process: no
 * boot, no heartbeat, no self healing. It sends no monitor command. The caller
 * decides afterwards whether the DPU may be started again.
 */
KV_AGENT_EXPORT int32_t kv_agent_retire_async(kv_agent_handle* agent, kv_agent_async_cb cb,
                                              void* user_data);

/*
 * Asks the monitor to purge the OSD this agent runs ("osd purge-actual") so the
 * id can be handed to another DPU. It always uses the bootstrap entity, because
 * the purge deletes the OSD's own CephX entity, and it fails with -EBUSY while
 * the monitor still considers the OSD up. An OSD that is already gone is
 * success.
 */
KV_AGENT_EXPORT int32_t kv_agent_purge_osd_async(kv_agent_handle* agent, kv_agent_async_cb cb,
                                                 void* user_data);

/*
 * The CRUSH and pool calls below only accept the OSD id this agent was started
 * with. Any other id fails with -EPERM.
 */
KV_AGENT_EXPORT int32_t kv_agent_create_crush_root_async(kv_agent_handle* agent, char* kvPoolName,
                                                         uint32_t nameLen, int32_t* osdIdList,
                                                         uint32_t listSize, kv_agent_async_cb cb,
                                                         void* user_data);
KV_AGENT_EXPORT int32_t kv_agent_delete_crush_root_async(kv_agent_handle* agent, char* kvPoolName,
                                                         uint32_t nameLen, int32_t* osdIdList,
                                                         uint32_t listSize, kv_agent_async_cb cb,
                                                         void* user_data);
KV_AGENT_EXPORT int32_t kv_agent_create_ceph_pool_async(kv_agent_handle* agent, char* kvPoolName,
                                                        uint32_t kvPoolLen, char* kvnsName,
                                                        uint32_t kvnsLen, kv_agent_async_cb cb,
                                                        void* user_data);
KV_AGENT_EXPORT int32_t kv_agent_delete_ceph_pool_async(kv_agent_handle* agent, char* kvPoolName,
                                                        uint32_t kvPoolLen, char* kvnsName,
                                                        uint32_t kvnsLen, kv_agent_async_cb cb,
                                                        void* user_data);
KV_AGENT_EXPORT int32_t kv_agent_osd_crush_rm_async(kv_agent_handle* agent, kv_agent_async_cb cb,
                                                    void* user_data);
KV_AGENT_EXPORT int32_t kv_agent_is_crush_root_empty_async(kv_agent_handle* agent, char* kvPoolName,
                                                           uint32_t nameLen, bool* isEmpty,
                                                           kv_agent_async_cb cb, void* user_data);

#ifdef __cplusplus
}
#endif
