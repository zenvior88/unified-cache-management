# KV 模拟盘框架构审查

下文用 `ns` 表示 Pool 下的 KVNamespace（KVNS）。主图描述接入 Ceph 的 M800 模式。离线设备测试不运行 Ceph，不验证视图刷新。图中实线表示主要调用或归属，虚线表示配置、观测或可选路径，具体含义见连线。时序图中的虚线表示返回。每个 Mermaid 代码块可独立渲染。

## 01 ｜ KV 集群总体架构：管理面与数据面

ns 是 Pool 下的逻辑子空间。生产 KvClient 从 Ceph 管理面获取各 ns 的成员视图，再按请求的 ns 和 Key 选择盘框。

```mermaid
flowchart LR
    subgraph TOP[资源模型 · 测试编排]
        direction TB
        K[KVCluster · 集群]:::top --> G[KVGroup · 分组]:::top
        G --> P[KV Pool · 存储池]:::top
        P -->|逻辑子空间| NS["ns · 逻辑空间<br/>images / videos"]:::host
        P -->|物理成员| V[KVNode A、B<br/>每节点固定 ID 与 IP]:::top
    end
    subgraph M[管理面 · 成员与视图]
        direction TB
        A[OSD Agent A、B<br/>每节点一个进程]:::mgmt
        MON[(Ceph MON<br/>拓扑 · UP / IN · OSDMap)]:::mgmt
        CA[Client Agent<br/>读取 Ceph 成员信息]:::mgmt
        A <-->|资源操作与心跳| MON
        MON -.->|集群状态| CA
        A -->|成员视图| CA
        CA --> E[M800 View · Master<br/>按 ns 获取成员与地址]:::host
    end
    subgraph D[数据面 · 按 Key 路由]
        direction TB
        C[生产 KvClient<br/>按 ns 选视图，按 Key 路由]:::prod
        S[SocketTransProvider<br/>TCP · SocketFrame]:::io
        C -->|ns ID + Key| S
        S -->|发往 A| WA[盘框进程 A<br/>MemoryIoBackend<br/>IoStore A]:::io
        S -->|发往 B| WB[盘框进程 B<br/>MemoryIoBackend<br/>IoStore B]:::io
    end
    TOP -->|创建资源| M
    M -.->|按 ns 刷新快照| D
    TOP -.->|KVDataPlane<br/>设备控制| D
    classDef top fill:#edf2f7,stroke:#8092a9,color:#193854
    classDef mgmt fill:#e7edff,stroke:#5871bf,color:#203e87
    classDef host fill:#fff3d9,stroke:#ce8e32,color:#744706
    classDef prod fill:#12375b,stroke:#12375b,color:#ffffff
    classDef io fill:#e2f6ef,stroke:#238678,color:#11594d
    style M fill:#f4f6ff,stroke:#b3c1e9
    style D fill:#f0faf7,stroke:#a4d6c9
```

- **视图来自 Ceph**：`KvClient` 的 M800 Master 通过 Client Agent 读取视图。测试只观察客户端发布的快照，不写入成员列表。MON 和 Agent 不转发 KV 数据。
- **一个节点，两个进程**：每个 `KVNode` 对应一个 OSD Agent 和一个独立盘框进程。`node.Serve` 配置盘框服务范围；`node.Requests` 检查最终落点。两台盘框分别运行 MemoryIoBackend。

源码：`src/KVCluster.cc` · `src/KVNode.cc` · `../agent/agent_dataplane_test.cc` · `tests/client_io.cc`

## 02 ｜ 数据面：真实客户端与盘框进程

测试使用生产 `KvClient`，以 Socket 替代硬件传输。每个节点的盘框进程独立持有数据，Agent 不转发读写请求。

```mermaid
flowchart TB
    subgraph H[测试进程 · 真实客户端与控制入口]
        direction TB
        N[KVNode<br/>节点身份与盘框操作]:::test
        C[KvClient<br/>生产客户端 · 路由]:::prod
        P[SocketTransProvider<br/>请求封装与完成回写]:::bridge
        C --> P
        T[测试用例]:::test -->|准备设备| N
        T -->|提交 ns 与 Key| C
    end
    subgraph W[节点 A · 盘框进程]
        direction TB
        CTRL[WorkerControl<br/>配置与诊断]:::bridge
        IO[数据端口<br/>接收 SocketFrame]:::bridge
        B[MemoryIoBackend<br/>执行设备命令]:::device
        S[(IoStore<br/>节点 A 的数据)]:::device
        CTRL --> B
        IO --> B --> S
    end
    N -.->|KVDataPlane · JSON| CTRL
    P -->|TCP| IO
    P -.->|其他 Key| W2[节点 B · 独立盘框进程<br/>独立后端与存储]:::device
    classDef test fill:#eef2ff,stroke:#6579c1,color:#243b79
    classDef prod fill:#12375b,stroke:#12375b,color:#ffffff
    classDef bridge fill:#fff5df,stroke:#ce8e32,color:#744706
    classDef device fill:#e2f6ef,stroke:#238678,color:#11594d
```

- **主路径**：测试持有真实客户端；`SocketTransProvider` 实现传输接口，不负责选节点。原始 Frame 只用于协议和设备边界测试。
- **另一种部署**：快速测试用 `StubTransProvider` 直接调用进程内的同一个设备实现，跳过网络和子进程。它不能验证进程故障隔离。

源码：`tests/client_io.cc` · `adapter/SocketTransProvider.cc` · `src/MemoryIoBackendWorker.cc`

## 03 ｜ 节点 OUT 后，同一个客户端如何更新路由？

示例中，节点 B 被标记为 OUT，但盘框进程没有停止。测试等生产客户端发布新快照，不替换客户端，也不手工删除路由。

```mermaid
sequenceDiagram
    participant T as 测试用例
    participant M as Ceph 管理面
    participant A as Client Agent
    participant V as M800 Master
    participant C as 同一个 KvClient
    T->>M: 创建 Pool 和 ns，启动节点 A、B
    T->>C: Init，启用 M800 View
    C->>V: 获取所有 ns 的视图
    V->>A: 查询 epoch、ns 名称、各 ns 的 IN 成员
    A->>M: 读取 Ceph 视图
    M-->>A: images 由 A、B 服务
    A-->>V: 返回节点 ID 与地址
    V-->>C: 发布 images 快照，候选 A、B
    T->>M: B.MarkOut
    C->>V: 后台刷新，查询更新后的视图
    V->>A: 获取已收敛的成员状态
    A-->>V: images 只剩 A
    V-->>C: 更新快照，后续请求只路由到 A
    T->>C: 观察新快照后复用原客户端写入
```

- **配置不是路由**：`Init` 需要按 OSD ID 注册传输参数。集成测试从 Ceph 查询 OSD ID，不填写端点；实际成员与 IP 由 Client Agent 提供，数据端口由设备协议配置。
- **三个不同状态**：管理面的 IN 集合、客户端当前快照、盘框的 `Serve` 声明可以暂时不同。测试通过 `WaitForView` 等待快照，再按节点日志游标检查本轮请求。

源码：`../agent/agent_dataplane_test.cc` · `src/client/view/m800_view_master_server.cc` · `src/client/kv_client_impl.cc`

## 04 ｜ 对象边界：谁拥有客户端和注册内存？

管理面负责视图，测试持有客户端和注册内存。一个 KvClient 可访问多个 ns；它不由某个 ns 创建，也不绑定某个 ns。

```mermaid
flowchart TB
    T[测试用例]:::test
    T -->|持有| C[kv::KvClient<br/>真实客户端实例]:::prod
    T -->|持有| R[tests::ClientIo<br/>注册缓冲区 · 同步辅助]:::test
    T -->|管理节点| N[KVNode<br/>EntryCount · Requests · SetBusy]:::node
    N -->|拥有| D[KVDataPlane<br/>进程启停 · 配置重放]:::node
    C -->|管理| F[M800 View<br/>Client Agent]:::view
    F -->|读取| M[Ceph 管理面]:::view
    C -->|维护| S[按 ns 发布的视图快照]:::view
    R -.->|借用引用 · 注册与注销| C
    D -->|管理生命周期| W[盘框进程]:::node
    classDef test fill:#eef2ff,stroke:#6579c1,color:#243b79
    classDef view fill:#fff5df,stroke:#ce8e32,color:#744706
    classDef prod fill:#12375b,stroke:#12375b,color:#ffffff
    classDef node fill:#e2f6ef,stroke:#238678,color:#11594d
```

- **生命周期**：`CreateLiveViewClient(config)` 返回 `unique_ptr<kv::KvClient>`。`ClientIo` 借用 `KvClient&`，不持有 ns，不替代路由、重试或任务调度。
- **请求决定目标**：字符串 Key 使用 `IoOptions.kvns` 及引擎解析规则。二进制 Key 使用初始化配置的固定 ID，不能只靠更改 `IoOptions` 切换 ns。

源码：`include/KVNode.h` · `../agent/agent_dataplane_test.cc` · `tests/client_io.h` · `tests/io_namespace_process_test.cc`

## 05 ｜ 一次 IO 如何从 ns 落到 IoStore？

一个盘框进程只有一份 IoStore。ns ID 是每次数据命令携带的索引字段，不是指向某个存储对象的指针。

```mermaid
flowchart TB
    I["同一 KvClient · 两次请求<br/>Key 都是 photo"]:::prod
    I -->|请求 1| X["IoOptions.kvns = images"]:::ns
    I -->|请求 2| Y["IoOptions.kvns = videos"]:::ns
    X --> RX["KeyResolver → ns ID x<br/>解析后的 Key = k"]:::ns
    Y --> RY["KeyResolver → ns ID y<br/>解析后的 Key = k"]:::ns
    RX -->|按 images 视图路由| QX["节点 A · SQE DW1 = x"]:::wire
    RY -->|按 videos 视图路由| QY["节点 A · SQE DW1 = y"]:::wire
    QX --> B["盘框 A · MemoryIoBackend<br/>从连接确定节点，从 SQE 取 ns ID 与 Key"]:::device
    QY --> B
    B -->|Put / Get| S[("IoStore · 节点 A 的内存表")]:::device
    S --> V1["索引 (A, x, k) → 图片值"]:::ns
    S --> V2["索引 (A, y, k) → 视频值"]:::ns
    classDef prod fill:#12375b,stroke:#12375b,color:#ffffff
    classDef ns fill:#eef2ff,stroke:#6579c1,color:#243b79
    classDef wire fill:#fff5df,stroke:#ce8e32,color:#744706
    classDef device fill:#e2f6ef,stroke:#238678,color:#11594d
```

- **读写隔离**：示例假设两个 ns 都命中 A。`data_[Slot{node, namespaceId, key}]` 保存字节；只有三个字段都相同才命中同一条记录。`Serve` 声明服务范围，不预分配数据。
- **批次边界**：同一 ns 的批次可以按节点拆分。静态视图可按节点和 ns ID 分组；M800 拒绝一次提交跨多个 ns。多 ns 请求要分别提交，可复用同一客户端。

源码：`src/client/key_resolver.cc` · `src/client/task/task_manager.cc` · `src/detail/IoWire.cc` · `src/detail/IoStore.cc`

## 06 ｜ 写入时序：从 StoreAsync 到盘框落点

这是一笔单 Key 正常写入的逻辑时序。提交返回任务 ID 与设备完成是两件事；测试还要从盘框侧核对实际落点。

```mermaid
sequenceDiagram
    participant T as 测试用例
    participant C as 真实 KvClient
    participant P as SocketTransProvider
    participant W as 盘框进程
    participant B as MemoryIoBackend
    T->>C: 注册缓冲区，调用 StoreAsync
    C-->>T: 提交状态与 TaskId
    T->>C: Wait(TaskId)
    C->>C: 解析 ns ID 与 Key，按该 ns 快照选节点
    C->>P: 提交 SQE 与内存段
    P->>W: TCP 发送 SocketFrame（CID、命令、内存段、数据）
    W->>B: 解析帧并调用 Submit
    B->>B: 检查服务集合与故障，写入 IoStore，记录请求
    B-->>W: CQE 与逐项结果
    W-->>P: 返回完成帧
    P-->>C: PollCompletion 按 CID 匹配并发布完成
    C-->>T: Wait 返回任务与逐项状态
    T->>W: 经节点控制接口查询 Requests 与 EntryCount
    W-->>T: 实际节点、ns、Key、状态与条目数
```

- **数据边界**：进程间不能直接解引用指针。传输层把内存段和字节装入帧；读取时再把结果写回注册内存。图示为逻辑顺序，异步处理可以早于 `Wait` 开始。
- **结果验证**：`EntryCount()` 是该节点所有 ns 当前的条目总数，不是写入次数。判断哪次写入落在哪个节点，要按节点游标读取 `Requests`，再匹配 ns、操作和 Key。

源码：`tests/io_namespace_process_test.cc` · `tests/agent/agent_dataplane_test.cc` · `adapter/SocketTransProvider.cc` · `src/detail/IoStore.cc`

## 07 ｜ 设备内部：请求为何成功、被拒或超时？

合法请求在设备端经过服务范围和故障检查。是否执行存储操作、是否记录请求、是否返回完成，需要分别判断。

```mermaid
flowchart LR
    Q{SQE 合法？}
    Q -->|否| X[InvalidField<br/>不进入设备日志]:::bad
    Q -->|是| M{服务该 ns？}
    M -->|否| V[记录 Violation]:::warn
    V -->|严格| R[拒绝请求<br/>不修改存储]:::bad
    V -->|宽松| F{设备状态}
    M -->|是 / 探活| F
    F -->|故障| E[忙或链路失败<br/>不修改存储]:::bad
    F -->|正常| O[执行命令<br/>按需访问 IoStore]:::ok
    R --> J[记录 Request]:::log
    E --> J
    O --> J
    J --> L{丢弃完成？}
    L -->|是| D[不返回完成帧]:::warn
    L -->|否| C[返回 CQE]:::ok
    classDef bad fill:#fce9e6,stroke:#b35245,color:#84362c
    classDef warn fill:#fff5df,stroke:#ce8e32,color:#744706
    classDef ok fill:#e2f6ef,stroke:#238678,color:#11594d
    classDef log fill:#eef2ff,stroke:#6579c1,color:#243b79
```

- **最易误判**：`DropCompletions(true)` 发生在执行和记账之后。客户端等不到完成，不能据此推断写入没有发生。可恢复响应后再读取同一个 Key 验证。
- **判定范围**：KeepAlive 不属于任何 ns，跳过成员检查但仍受设备故障影响。图只画已收到完整帧的主要分支，不包含 TCP 断开、坏帧或批量逐项结果的全部细节。

源码：`src/MemoryIoBackendWorker.cc` · `src/detail/MemoryIoBackend.cc` · `tests/io_backend_test.cc`

## 08 ｜ 故障边界：Agent 和盘框可以独立重启

同一节点共享 ID 和 IP，但 Agent 进程和盘框进程分别运行。判断故障影响时，先区分哪个进程退出，再看状态由谁保存。

```mermaid
sequenceDiagram
    participant T as 测试用例
    participant A as 节点 Agent
    participant D as KVDataPlane
    participant W as 盘框进程
    T->>D: 通过 node.Serve 配置 images、videos
    D->>W: 设置服务集合，父进程保留声明
    T->>W: 通过真实客户端写入 Key
    W-->>T: 写入成功
    T->>A: node.Kill，仅结束 Agent
    T->>W: 沿用客户端已有端点读取
    W-->>T: 仍可读取原值
    T->>A: node.RestartAgent，不重建盘框
    T->>D: node.DataPlane().Restart()
    D->>W: 停止旧进程，在原端口启动新进程
    D->>W: 重放最后的服务集合，不重放数据和故障
    T->>W: 新客户端读取原 Key
    W-->>T: 条目不存在，节点存储为空
```

- **故障注入**：`node.SetBusy(true)` 只改变设备行为；`node.Kill()` 只作用于 Agent；`node.DataPlane().Restart()` 只重启盘框；`node.Stop()` 会停止两个进程。
- **审查点**：当前 worker 的数据请求与控制命令共用节点锁。长延迟可能阻塞控制查询；控制调用超时后 `Process::call` 可能终止 worker。两条通道不代表调度完全独立。

源码：`src/KVNode.cc` · `src/KVDataPlane.cc` · `src/Process.cc` · `tests/io_node_dataplane_test.cc`
