# Testing the KV storage device

`MemoryIoBackend` is the device implementation in both modes. Fast tests call it
in process. For isolation and restart tests, `kv-memory-io-backend-worker` runs
one backend per node, **not one per namespace**. The store indexes data by node,
namespace and key. A restart loses the contents of that node only.

## CPU RoCE transport

The optional `kv-roce-worker` uses the RC handshake and queue setup adapted from
`kvclient/impl`'s `tests/rxe_appliance.cc`. Set `KV_ROCE_CLIENT_ROOT` to the absolute
path of that checkout's `kv_semantics` directory and install libibverbs development
headers to build it. The default Socket build has no verbs dependency.

Both paths execute commands in `MemoryIoBackend::Execute`. Socket requests resolve
addresses into a frame payload. The RoCE worker stages batch values in a registered
buffer per entry, writes back only successful loads, then publishes CQE word 3 last.
It supports batch Store/Load, Exist, Delete and KeepAlive with one RC QP per session.

Run `kv-roce-worker IP PORT DEVICE GID [--recover]` on an isolated test network.
Each process owns its store. In recovery mode the first Store commits without a
completion and a second connection reads it back from the same backend. Separate
Socket and RoCE processes do not share live data. The standalone checks run four
independent client/worker pairs without a MON or an Agent.

## Managed node transports

The cluster defaults to Socket when its worker is built. An Agent-only build
keeps working without that binary. A RoCE cluster must have the verbs worker,
an explicit device and a list of IPv4 addresses already configured on the host.

```cpp
sim::KVClusterConfig config;
config.agent_library = agentLibrary;
config.transport = sim::DataTransport::Roce;
config.roce_device = "rxe0";
config.node_ips = {"10.200.0.11", "10.200.0.12"};
sim::KVCluster cluster(config);
cluster.AddNode();
cluster.AddNode();
cluster.Start();
```

Each address is leased to one node until removal. Stop and restart preserve
its address. The Agent registers on port 6800 by default and the worker binds
the same IP on port 6810. The worker finds the GID matching this IP on port 1.
The MON can stay on loopback in a shared network namespace. Only the CI host
script creates addresses and devices.

The managed RoCE process accepts successive single-QP sessions and retains
its backend across disconnects. Both transports use the same control channel.
Restarting the Agent keeps the worker alive. Restarting the worker clears
its memory store. Stopping a node stops both processes. The lifecycle test
passes the validated endpoint to the client explicitly and does not depend
on native client discovery.

## Choose a test entry point

| What to verify | Start here |
| --- | --- |
| Device semantics, isolation, error codes and fault injection | [io_backend_test.cc](../tests/io_backend_test.cc) |
| Request, completion and socket frame layout | [io_wire_test.cc](../tests/io_wire_test.cc) |
| Compatibility with production protocol bytes | [io_contract_test.cc](../tests/io_contract_test.cc) |
| Node lifecycle, concurrent writes and behavior over sockets | [io_node_dataplane_test.cc](../tests/io_node_dataplane_test.cc) |
| Production client with the in-process backend | [io_namespace_test.cc](../tests/io_namespace_test.cc) |
| Production client across the process boundary | [io_namespace_process_test.cc](../tests/io_namespace_process_test.cc) |
| Ceph view-driven client and same-client refresh | [agent_dataplane_test.cc](../agent/agent_dataplane_test.cc) |

Prefer a backend test for new device behavior. Add a socket case only if the
process boundary changes what can go wrong. The namespace process suites use
an explicit test endpoint list and a static client view. Use
`agent_dataplane_test.cc` when testing view refresh or Ceph-to-client behavior.

## Device configuration and IO are separate

```text
Test setup  -> KVDataPlane   -> JSON control socket -> WorkerControl
                                                          |
                                                    MemoryIoBackend
                                                          |
KvClient -> SocketTransProvider  --+-> data socket -> worker
Raw protocol test -> DataChannel -+
```

`KVDataPlane` owns the device process and sends control commands to
`WorkerControl` inside it. Neither implements client routing.

For the [overall architecture](architecture.md), distinguish the management
observer from the production IO client. In a standalone test, start the device
without an Agent and declare the **whole** serving set. `DataEndpoint()`
supplies the ID, IP and fixed data port (control port + 10).

```cpp
node.DataPlane().Start();
node.Serve({"images", "videos"});
auto client = tests::CreateNodeProcessClient({node.DataEndpoint()});
tests::ClientIo ops(*client);

const auto key = "photo";
const auto value = io::MakeValue(io::MakeKey(1), 512);
ASSERT_TRUE(ops.Put("images", key, value).ok());
io::Bytes loaded;
ASSERT_TRUE(ops.Get("images", key, 512, loaded).ok());
EXPECT_EQ(loaded, value);
EXPECT_EQ(node.EntryCount(), 1u);
```

`Serve` replaces the set; calling it twice with one name each leaves only the
second name. The node records requests to unserved namespaces as violations.
A namespace is a logical space in the pool, not a client or buffer owner.
`KVNode::DataEndpoint()` describes a node endpoint; it never changes what a
device serves. `EntryCount()`
counts stored keys across namespaces, not requests.

In live Ceph tests, use `tests::CreateLiveViewClient(config)` instead. Configure the
M800 provider and Client Agent from the isolated MON, then pass the same client
to `tests::ClientIo`. The client reads its namespace snapshots and endpoints
from Ceph and refreshes them itself. Do not populate its routing view from a
expected member list. `Init` still takes transport settings keyed by OSD ID;
the integration test queries the OSD IDs from MON without supplying endpoints.

For socket tests, `DeviceIoTest` starts one node serving `images` without a
live Agent or MON. Its `device` is a `KVNode` with just the data plane started;
`channel` sends requests to that device, without simulating client routing.

```cpp
device.SetBusy(true);
const auto reply = channel.Store(1, kImages, key, value);
ASSERT_TRUE(reply.has_value());
EXPECT_EQ(tests::Completion(*reply, io::Opcode::kStore).status, io::kStatusResourceBusy);
EXPECT_EQ(device.EntryCount(), 0u);
```

Use `channel.Store` and `channel.Retrieve` for ordinary requests. Reserve
`channel.Exchange(frame)` for tests that modify wire fields directly.
[io_frames.h](../tests/io_frames.h) contains only test helpers. A `SocketFrame`
carries the SQE, memory segments and payload because a worker cannot dereference
addresses in another process. The production client uses `SocketTransProvider` for this transport.

## Failure boundaries

| Operation | Agent | Device |
| --- | --- | --- |
| First `KVNode::Start()` | Starts | Starts when available |
| `KVNode::Stop()` / `Restart()` | Stops / restarts | Stops / restarts, data lost |
| `Kill()`, `RestartAgent()`, `Suspend()`, `Resume()` on the node | Affected | Unchanged, data kept |
| `DataPlane().Crash()` / `Restart()` | Unchanged | Process lost / restarted empty |
| Remove node or stop cluster | Stops | Stops |

`KVDataPlane` replays the last `Serve` declaration after restart, not the data
or injected faults. An Agent outage alone does not change the declaration;
a client with a cached view can still reach the device.

## Concurrency and diagnostics

- `tests::ClientIo` borrows a production client and reuses registered slots.
  Do not share a slot across in-flight requests. Destroy the helper before the
  client. Separate clients can share the same device endpoints and use
different namespace requests.
- The worker accepts multiple connections but serializes device requests and
  control commands on one node. An injected delay can also delay `Status()`.
  Keep it below the control timeout unless testing process failure.
- In process, `MemoryIoBackend` protects its state, but direct `IoStore` reads
  require quiescent IO. In a worker, use `Requests(since, limit)` and
  `Violations(since, limit)`. Each reply must fit in one control packet. Page
  large journals using the last returned sequence as the next exclusive cursor.

## Run the standalone suites

From the repository root on Linux with CMake, GoogleTest and nlohmann_json:

```sh
cmake -S kv_semantics/tests/simulator -B build/kv-simulator \
  -DBUILD_TESTING=ON -DKV_DATAPLANE_STUB=ON
cmake --build build/kv-simulator
ctest --test-dir build/kv-simulator -L io-stub --output-on-failure
```

The production-client suites additionally require the adapter and KV client
library; see the [build flags](../README.md#data-plane).
