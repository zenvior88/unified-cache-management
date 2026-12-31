# IO 数据面：协议与设备实现

模拟盘框（存储侧）的 IO 面：线格式、状态码与逐 key 结果、设备实现、节点进程。
本文只记录当前实现。

## 1. 线格式

### 1.1 请求（SQE）

固定 16 个 dword 的头，批量与 key 列表在头之后追加条目。

| dword | 内容 |
|---|---|
| 0 | `cid << 16` \| fixed bits(14-15) \| rflag(13) \| opcode(0-7) |
| 1 | namespace id |
| 2 | dtype / dspec（Store、BatchStore） |
| 3-5 | 应答地址与 MR key（rflag=1 时有效） |
| 6-11 | 客户端内存地址、长度、offset 等（Store、Retrieve） |
| 12 | 单键的 key（8 字节） |
| 16+ | 批量条目（每条 9 dword）或 key 条目（每条 4 dword） |

| opcode | 值 | 条数上限 |
|---|---|---|
| Store | 0x1 | — |
| Retrieve | 0x2 | — |
| Delete | 0x8 | 254 |
| Exist | 0xC | 256 |
| BatchStore | 0x45 | 110 |
| BatchRetrieve | 0x46 | 110 |
| KeepAlive | 0xF4 | — |

- 条数必须在 `[1, 上限]`，越界或为 0 的请求被拒。
- `offset` 是**对象内的偏移**：写从该偏移落位、越过对象末尾时补零增长；读从该偏移取、对象不够长时补零。单键在 dword 10，批量条目在条目 dword 0。
- KeepAlive 只带命令字和应答目标：dword 0 不带 fixed bits，dword 1-2 与 6-15 必须为零，rflag 与 dword 3-5 必须一致。

### 1.2 完成（CQE）

| dword | 内容 |
|---|---|
| 0-2 | 头；Exist 在 dword 0 给出存在的 key 数 |
| 3 | `cid`（低 16 位）\| `status << 17`；最后发布 |
| 4+ | 逐 key 结果区 |

状态字段沿用 NVMe 的布局：

```
bit 31   30   29:28   27:25   24:17   16
    DNR   M    CRD      SCT      SC      P
```

我们取 bit 17..31 共 15 位（不含 phase tag），状态码写作 `(SCT << 8) | SC`。

### 1.3 状态码

| 码 | SCT / SC | 含义 | 设备是否产生 |
|---|---|---|---|
| 0x000 | — | 成功 | 是 |
| 0x001 | 0 / 01 | 不支持的操作码 | 是 |
| 0x002 | 0 / 02 | 命令解析错误，存在无效字段 | 是 |
| 0x006 | 0 / 06 | 内部错误 | 是（注入的链路故障） |
| 0x280 | 2 / 80 | 写介质失败 | 是（存储写失败） |
| 0x281 | 2 / 81 | 读介质失败 | 是（存储读失败） |
| 0x287 | 2 / 87 | 读到未写入/已回收的块 | 否 |
| 0x701 | 7 / 01 | key not exist | 是（单键读缺失） |
| 0x712 | 7 / 12 | 写超过 value size 上限 | 是（对象超过设备上限） |
| 0x716 | 7 / 16 | IO 等待超时 | 否 |
| 0x723 | 7 / 23 | key already exist | 否 |
| 0x731 | 7 / 31 | 资源繁忙 | 是（注入的 busy） |
| 0x732 | 7 / 32 | 批量存在失败，逐 key 结果在结果区 | 是 |
| 0x733 | 7 / 33 | value 数据块未写完整 | 否 |

### 1.4 逐 key 结果

批量操作每个 key 4 个比特，Delete / Exist 每个 key 1 个比特，都放在 dword 4 起的结果区。

| 值 | 批量（4 bit） |
|---|---|
| 0x0 | 成功 |
| 0x1 | 一般错误，建议重试（busy、资源不足） |
| 0x2 | 一般错误，不建议重试（介质、索引、内部错误、超时） |
| 0x3 | not found |
| 0x4 | data not exist |
| 0x5 | value block is not integrity |

| 操作 | 0 | 1 |
|---|---|---|
| Delete | 删除成功 | 删除失败 |
| Exist | key 不存在 | key 存在 |

协议里这个字段叫 KR；代码沿用 `result` / `resultBuffer` / `kBatchEntry*`。

## 2. 设备

`MemoryIoBackend` 是盘框本体：解码请求、判定 namespace 归属、读写存储、产生完成。

- **存储寻址**是 `(node, namespace, key)`，同 key 在不同节点或不同 namespace 互不相干。
- **两种存储**：
  - `MemoryIoStore`：进程内内存，单对象默认上限 1 GiB（可注入）。
  - `FileIoStore`：每个对象一个文件，`<root>/node-<node>/<namespace>/<key 的十六进制>.bin`；越过文件末尾的写留空洞，对象跨进程存活。
- **存储不抛异常**：返回 `StoreResult{kOk, kNotFound, kTooLarge, kWriteFailed, kReadFailed}`，由设备映射成状态码，所以每个请求都以一个完成结束。
- **namespace 归属**：`SetServedNamespaces`（节点进程用）或 `AddMembers`/`RemoveMembers`。请求落在不服务该 namespace 的节点上会记一条违规；严格策略直接拒绝（0x002），宽松策略记录后照常处理。
- **故障注入**：busy、节点链路故障、延迟、丢弃完成、强制批量条目结果、归属策略。
- **请求日志**：每个请求记录节点、namespace、opcode、cid、状态与匹配数，可按 `since`/`limit` 分页读取。
- 设备用一把锁串行处理所有请求。

## 3. 节点进程

`kv-memory-io-backend-worker` 把设备装进一个进程，两条通道：

- **数据通道**：每个消息一个 `SocketFrame`（magic、nodeId、cid、SQE dword 网格、客户端内存段与字节），单帧上限 64 MiB。socket 到不了客户端内存，所以请求引用的内存随请求一起走，设备把地址解析到帧内字节。
- **控制通道**：JSON 包。init 包 `{"id", "address", "store"?}`（给了 `store` 就用文件盘框）；操作有 `setNamespaces`、`setBusy`、`setLinkFailure`、`setDelay`、`setDropCompletions`、`setForcedEntryResult`、`clearForcedEntryResults`、`setMembershipPolicy`、`status`、`violations`、`requests`。

每个数据连接一个线程，节点自身的设备仍串行。

## 4. 代码位置

| 文件 | 内容 |
|---|---|
| `include/IoTypes.h` | opcode、key、状态码、逐 key 结果取值、请求与违规记录 |
| `include/IoWire.h`、`src/detail/IoWire.cc` | SQE/CQE 编解码、结果区打包 |
| `include/SocketFrame.h`、`src/detail/SocketFrame.cc` | Socket 帧编解码及内存映射 |
| `include/detail/IoStore.h`、`src/detail/IoStore.cc` | 存储接口与两种实现 |
| `include/detail/MemoryIoBackend.h`、`src/detail/MemoryIoBackend.cc` | 设备 |
| `include/IoWorker.h`、`src/MemoryIoBackendWorker.cc`、`include/detail/WorkerControl.h` | 节点进程的两条通道与控制操作 |
| `tests/io_wire_test.cc`、`tests/io_backend_test.cc`、`tests/io_file_store_test.cc` | 编解码、设备、文件盘框的用例 |
| `tests/io_contract_test.cc` | 与生产 `kv_protocol.cc` 的打包对齐 |
| `tests/io_node_dataplane_test.cc` | 节点进程端到端 |

## 5. 已知差距

- 设备不校验：512 字节对齐、dptr 类型、`data[8]` 与条数一致、保留位、key 条目尾部保留字节、全零 key、网格长度必须精确、`cid` 不得为 0。
- `rflag`（按地址回写完成）不兑现：完成始终在应答帧里。
- 0x287、0x716、0x723、0x733 目前不产生（设备没有对应概念；未写区域按补零处理）。
- 够不着客户端内存（0x732）、注入的链路故障（0x006）、严格策略拒绝外来 namespace（0x002）这三个场景，协议表里没有对应码，取值是照客户端的参考实现定的。
- 没有副本与迁移：视图变化把某个 key 的路由换到另一台节点后，那台节点上没有这个对象。
- 客户端的码表缺 0x287 与 0x733，逐 key 结果解码不认识 0x5；设备一旦回这些值，客户端会按未知码兜底成链路故障。

## 6. 构建与测试

```sh
cmake -S kv_semantics/tests/simulator -B build -DKV_DATAPLANE_STUB=ON
cmake --build build
ctest --test-dir build -L io-stub
```

带上 `-DKV_DATAPLANE_ADAPTER=ON -DKV_DATAPLANE_KV_CLIENT_LIB=<libkv_client.so>` 才会构建经过生产客户端的用例（label `io-dataplane`）。
