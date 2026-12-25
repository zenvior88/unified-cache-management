# Data-plane node process

Design note for the process-level data plane of the simulator.

## Why

The data plane used to share one in-process `MemoryIoBackend` for every node and
every namespace. Real DPUs are independent processes with their own memory, so
node independence (a crash loses that node's data, nothing is shared across
nodes) could not be modelled. The control plane already runs one Agent process
per node (`KVNode` wraps `detail::Process`, each node has a unique loopback IP
and a stable id); the data plane mirrors that.

## Decisions

- One backend **process per KV node**, not per namespace. A node serves many
  namespaces; a namespace's data only lives on the nodes that serve it.
- Ceph and the Agents publish the view only. They are not on the IO path.
- The in-process `MemoryIoBackend` stays: it is the device implementation
  inside a worker process, and it keeps the fast unit and contract tests.
- A socket cannot reach client memory, so a request travels as an `IoFrame`:
  the SQE dword grid, the client memory segments it refers to, and the bytes.
  The worker resolves request addresses to frame payload bytes.
- The control channel uses JSON over a socket, the same pattern as the Agent
  workers.
- The serving relation lives in the node process: it knows which namespaces it
  serves and records a violation when a request names one it does not serve.

## One node identity, two execution bodies

A node keeps one identity (id, IP) and two execution bodies that fail on their
own:

- the **Agent** process, which publishes the view;
- the **data plane** process (`KVNode::DataPlane()`), which owns the KV engine
  of that node and answers on the data port, the control port plus ten.

The data plane is not a node class of its own: it shares the id and the IP of
the node it belongs to. Its lifecycle is independent of the Agent:

| operation | Agent | data plane |
| --- | --- | --- |
| `KVNode::Start()`, first start | up | up with it |
| `KVNode::Stop()`, `Restart()` (node level) | down / restarts | down / restarts, store lost |
| `KVNode::Kill()`, `RestartAgent()`, `Suspend()`, `Resume()` | fails / restarts | untouched: IO reachable, store kept |
| `DataPlane().Crash()`, `.Restart()`, `.Stop()`, `.Start()` | untouched: view readable | fails / restarts, store lost |
| `KVCluster::RemoveNode(id)`, `KVCluster::Stop()`, destructor | down | down with the node |

"Starts with the Agent" holds for the first node start and after a node level
stop only. From then on the two are independent: an Agent restart never touches
the data plane, so it never clears the memory of the node, and a data plane
restart never touches the Agent. Node identity level operations always take the
data plane with them, so a removed or stopped node leaves nothing listening.

## The serving set is frozen at the last declaration

The data plane serves the namespaces it was last given over its control
channel. Nothing changes that set on its own: while the Agent is down the view
stops moving, the node keeps serving what it served, and a client that still
routes with a cached view keeps reaching it. A namespace the node never served
stays a recorded violation. This is what makes control-plane state and IO
reachability independent of each other.

## Concurrency

The production client submits from its worker, completion and retry threads, so
everything behind the provider interface has to survive that:

- `MemoryIoBackend` takes one mutex around its state. Two things never run under
  it: the delay sleeps outside it, and the address resolver of a request is
  called before it is taken. A resolver that takes a lock of its own therefore
  cannot deadlock against the backend.
- `IoStore` holds plain containers and takes no lock: every request reaches it
  through the backend, and a reader that takes the store directly must not run
  while requests are in flight.
- The node worker serializes its device with a mutex of its own, and gives
  every data connection a thread, so many clients of one node process are safe.
- `SocketTransProvider` keeps one connection per channel behind its own lock and
  only takes the map lock for short lookups.
- A `KVNamespace` instance is one client: its slots, its client and its serving
  set are guarded, so a `Refresh` may run while requests are in flight and
  requests of one instance are serialized. Parallel clients of the same
  namespace use several instances, which then race only on the storage side or
  on the node processes.

The control channel carries one packet per reply, so a reader that wants a whole
journal asks for it in pages with `limit`.

## Slices

1. Done: `IoFrame`, `IoSegment` and `MakeFrameResolver` in
   `include/detail/IoWire.h`, with unit tests in `tests/io_frame_test.cc`.
2. Done: `MemoryIoBackendWorker` executable: socket listener, decode a frame,
   build an `IoRequest` with `MakeFrameResolver`, call `backend.Submit`, answer
   with a completion frame. Control channel: set the served namespaces, inject
   faults (busy, link failure, delay, dropped completions), read violations and
   the request journal.
3. Done: the data plane as an execution body of a node: `KVDataPlane` wraps the
   worker process, `KVNode::DataPlane()` exposes it, and the node level and
   execution body level failures stay apart.
4. Done: adapter socket transport, `adapter/SocketTransProvider.{h,cc}`.
   `kv::TransProvider` stays unchanged: registered memory is packed into frame
   segments, `Send` posts a frame and returns without waiting, and
   `PollCompletion` writes the returned bytes back and publishes the completion.
   `KVNamespace` picks the path: the shared in-process backend for the fast
   cases, the node processes otherwise.
5. Done: the data-plane cases run on node processes
   (`tests/io_node_dataplane_test.cc`, `tests/io_namespace_process_test.cc`):
   a crashed node loses its data, nothing is shared across nodes, an
   unreachable or slow node, namespace isolation at the process boundary, and
   the two failure levels kept apart.
6. Done: concurrency and a larger amount of IO
   (`tests/io_node_concurrency_test.cc`, `tests/io_concurrency_test.cc`):
   many connections and many clients at once, disjoint and overlapping keys,
   several namespaces, faults and serving set changes during IO.

## Acceptance for slice 2

- The worker builds in CI and a store/retrieve round trip works over a socket.
- The control channel can set the served namespaces and read violations.
- No change to the existing in-process tests.

## Key files

- core: `include/detail/{IoData,IoWire,IoStore,MemoryIoBackend}.h`,
  `include/IoBackend.h` and their `src/detail/*.cc`
- node process: `include/IoWorker.h`, `src/MemoryIoBackendWorker.cc`,
  `include/KVDataPlane.h`, `src/KVDataPlane.cc`, `include/KVNode.h`,
  `src/KVNode.cc`
- adapter: `adapter/StubTransProvider.{h,cc}`,
  `adapter/SocketTransProvider.{h,cc}`
- concept layer: `include/KVNamespace.h`, `src/KVNamespace.cc`
- tests: `tests/io_*_test.cc`, `tests/io_frame_client.h`,
  `kv_semantics/tests/agent/agent_dataplane_test.cc`
- build and CI: `CMakeLists.txt`, `.github/workflows/kv-io-stub.yml`,
  `.github/workflows/kv-io-integration.yml`
