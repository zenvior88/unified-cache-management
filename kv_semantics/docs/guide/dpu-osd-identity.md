# OSD identity bound to the DPU

## Problem

The OSD id, UUID and CephX secret used to be configuration inputs. Nothing tied
them to the DPU that ran the agent, so the same identity could be started on two
DPUs, and one DPU could move or remove an OSD that belonged to another. CRUSH
updates are serialised by `crush_version`, but that cannot tell which DPU is
allowed to touch which OSD.

## Rule

One DPU owns exactly one OSD identity for its whole lifetime, and it may only
change cluster resources for that OSD.

The split of duties matters as much as the rule:

- The controller side owns the record, decides whether a command may run at
  all, and passes the identity and the intent to the agent. A command it
  refuses never reaches the agent.
- The agent owns no state. It never stores an identity, never keeps a record,
  never writes a file other than its log, and never calls back into the
  controller. It talks to the monitor and returns what it learns through
  `kv_agent_init`.

## Identity

The caller passes the identity it wants the agent to run:

```c
kv_osd_agent_config config = {
    .dpu_id = dpu,
    .mon_host = mon,
    .log_dir = "/var/log/kv-agent",
    .osd_id = recorded_osd_id,   /* -1 asks the monitor to allocate one */
    .osd_uuid = recorded_uuid,   /* always supplied by the controller */
    .osd_keyring = recorded_key, /* may be NULL when the monitor generates it */
    .register_name = "client.<name>",
    .register_key = "AQ...",
    ...
};
kv_agent_identity identity;
kv_agent_init(agent, &config, KV_OSD_AGENT_ABI_VERSION, sizeof(config), &identity);
```

With `osd_id < 0` the agent sends `osd new <uuid>` so the monitor allocates the
id, asks the monitor for the secret with `auth get-or-create osd.<id>` and the
smallest caps it needs (`mon allow profile osd` plus the pool and config
commands it issues), marks the new OSD out, and returns id, UUID and secret
through `identity`. The controller keeps them; the agent does not.

With an existing identity the agent checks with `osd info` that the monitor
still maps that id to the same UUID and reuses it. A mismatch, a missing OSD or
an unreadable answer fails the call: the id may belong to somebody else, and the
DPU must not come up with it.

The controller owns the UUID. It generates one per identity segment, stores it
before the agent ever talks to the monitor, and keeps it across retries, so a
partial failure asks for the same OSD again instead of leaving another id
behind. A UUID that another DPU already claims is refused before the agent is
called.

After a purge the identity is gone, so the next registration rotates to a fresh
UUID: the released id can never be confused with the new registration, and a
stale purge in flight cannot be mistaken for the new one.

## Admission

The controller answers before the agent is called:

| Command | Refused when |
|---|---|
| start | the DPU is retired, or its recorded identity is incomplete |
| register | the UUID already belongs to another DPU, or the DPU owns another identity |
| join | the DPU has no identity, is already in the cluster, or is retired |
| leave | the DPU is not in the cluster |
| retire | the DPU is still in the cluster |
| purge | the DPU has not completed the retirement |

## Lifecycle

The record lives on the controller side:

| State | Meaning |
|---|---|
| `pending` | UUID stored, the monitor has not allocated an id yet |
| `registered` | identity allocated, not in the KV cluster |
| `joined` | identity allocated and in the KV cluster |
| `standalone` | retirement phase 1 done, single machine mode |
| `purged` | retirement phase 2 done, identity released |

An ordinary scale-in moves `joined` back to `registered` and keeps the identity,
so a later join reuses it without registering again. The record is the source of
truth for membership: while it does not say `joined`, the controller marks the
OSD out again if a monitor policy marked it in.

## Retirement

Phase 1 is local: `kv_agent_retire_async` blocks boot, heartbeat and self
healing, stops the OSD and tears the session down once the queued tasks drained.
It sends no monitor command. The controller records `standalone` and refuses to
start the DPU again.

Phase 2 releases the id: `kv_agent_purge_osd_async` sends `osd purge-actual`
for the OSD this agent runs, which removes it from the OSDMap, from CRUSH and
from the auth database. It always runs through the bootstrap entity, because the
purge deletes the OSD's own CephX entity, and it fails with `-EBUSY` while the
monitor still considers the OSD up. An OSD that is already gone is success. The
controller then clears its record and stops the agent; the next start registers
with a fresh UUID.

Operational constraints for phase 2, because the released id can be handed to
another DPU:

1. no new node registration may be in flight,
2. no new registration until the purge finished and no delete command is left,
3. a DPU that comes back with a different OSD id than its record is rejected.

## Guard rails

- CRUSH and pool calls reject any OSD id other than the one the agent runs, and
  purge only ever releases that same OSD.
- A retired agent refuses boot, heartbeat, self healing and every cluster
  mutation for the rest of its process lifetime; the controller marks the OSD
  out through its own path.
- The agent never calls back into the controller. Its only output is a return
  code, the identity from `kv_agent_init` and its log.
- The register entity must be allowed `osd new`, `auth get-or-create`, `osd
  out`, `osd info` and `osd purge-actual`; it never runs the OSD.

## Sequence diagrams

### First start: the monitor allocates the identity

```mermaid
sequenceDiagram
    autonumber
    participant C as 盘框控制面(记录库)
    participant A as OSD Agent
    participant M as Monitor

    Note over C: 准入通过后才会调用 Agent
    C->>A: kv_agent_init(osd_id=-1, uuid, register 凭据)
    A->>M: osd new <uuid>
    M-->>A: 分配 osd_id
    A->>M: auth get-or-create osd.<id>（最小 caps）
    M-->>A: cephx secret
    A->>M: osd out <id>
    Note over M: 注册 ≠ 入群，新 OSD 保持 OUT
    A-->>C: identity(osd_id, uuid, secret)
    C->>C: 记录 state=registered
    Note over A: 用 osd.<id> 建立会话并 boot
```

### Restart: the controller hands the identity back

```mermaid
sequenceDiagram
    autonumber
    participant C as 盘框控制面(记录库)
    participant A as OSD Agent
    participant M as Monitor

    C->>C: 读记录，准入
    C->>A: kv_agent_init(osd_id, uuid, key)
    A->>M: osd info <id>
    alt ID 仍属于本 DPU
        M-->>A: osd_info.uuid == 传入 uuid
        A-->>C: 0（复用，不重新注册）
    else ID 已易主 / OSD 不存在 / 解析失败
        M-->>A: uuid 不匹配 或 -ENOENT/-EINVAL
        A-->>C: -EBUSY / -EIO（fail-closed）
    end
```

### Join and ordinary scale-in

```mermaid
sequenceDiagram
    autonumber
    participant C as 盘框控制面(记录库)
    participant A as OSD Agent
    participant M as Monitor

    Note over C: AddToCluster，先做准入
    C->>A: create_crush_root(pool, ids=[自己的 osd])
    A->>M: getcrushmap + crush set(prior_version) CAS
    C->>A: create_ceph_pool(pool, ns) ×N
    A->>M: osd pool create（绑定 rule）
    C->>C: 记录 state=joined
    C->>A: kv_agent_osd_in_async()
    A->>M: osd in <id>

    Note over C: RemoveFromCluster，先做准入
    C->>A: osd_crush_rm()
    A->>M: crush set(prior_version) CAS
    C->>A: is_crush_root_empty(pool)
    alt root 已空
        C->>A: delete_ceph_pool(pool, ns) ×N
        C->>A: delete_crush_root(pool, ids=[])
        A->>M: 删除 rule / root（CAS）
    end
    C->>A: kv_agent_osd_out_async()
    A->>M: osd out <id>
    C->>C: 记录 state=registered（身份保留）
    Note over C: 之后可再次 add，直接复用身份
```

### Permanent retirement, two phases

```mermaid
sequenceDiagram
    autonumber
    participant C as 盘框控制面(记录库)
    participant A as OSD Agent
    participant M as Monitor

    Note over C: 阶段一 —— 纯本地，不发 monitor 命令
    C->>C: 准入（仍在群则直接报错）
    C->>A: kv_agent_retire_async()
    A->>A: 阻断 boot/心跳/自愈，队列排空后关闭会话
    A-->>C: 0
    C->>C: 记录 state=standalone

    Note over C: 阶段二 —— 释放 OSD ID
    C->>C: 准入（必须已完成阶段一）
    C->>A: kv_agent_purge_osd_async(osd_id)
    A->>M: osd purge-actual <id>（bootstrap 实体）
    alt monitor 仍认为 OSD up
        M-->>A: -EBUSY
        A-->>C: -EBUSY（等 monitor 标 down 后重试）
    else 成功或 OSD 已不存在
        M-->>A: 0
        A-->>C: 0
        C->>C: 记录 state=purged，清空身份
    end
```

### Record state machine, controller side

```mermaid
stateDiagram-v2
    [*] --> pending: 盘框生成 UUID 并先落库
    pending --> registered: monitor 分配 ID
    registered --> joined: add（记录入群 + osd in）
    joined --> registered: 普通缩容（身份保留）
    registered --> standalone: retire 阶段一
    standalone --> purged: retire 阶段二（osd purge）
    purged --> registered: 重新注册（拿到新的 OSD ID）
```

## Invariants

1. One DPU owns exactly one OSD identity for its lifetime; the monitor
   allocates the id and the controller keeps it.
2. The agent keeps nothing and never calls back into the controller.
3. The record is the only source of truth for membership; IN/OUT is its
   projection on the OSDMap.
4. A DPU may only change CRUSH and pool resources of its own OSD.
5. A retired DPU cannot be brought back automatically; only phase 2 releases
   the id.
