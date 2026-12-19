# KV Cluster Simulator

The Linux C++17 test library runs one Agent per process. Each node gets
a unique loopback IP and a stable integer ID. The client observer runs
in a separate process. Tests use the public Agent ABI to change resources
and read the resulting views from the Client Agent. The simulator keeps
no copy of pool membership or namespace state. It does not implement KV I/O.

## Use in a live test

```cpp
#include "KVCluster.h"

using namespace ucm::kv::simulator;

void example(const std::filesystem::path& library)
{
    KVCluster cluster({library});
    cluster.AddNode();
    cluster.AddNode();
    cluster.Start();
    cluster.CreatePool("alpha", {0, 1});
    cluster.CreateNamespace("alpha", "images");

    cluster.AddNode().Start();
    cluster.CreatePool("beta", {2});
    cluster.CreateNamespace("beta", "images");

    cluster.DeleteNamespace("beta", "images");
    cluster.DeletePool("beta", {2});
    cluster.RemoveNode(2);
}
```

AddNode allocates a node. Start launches pending nodes and waits for
MON to report UP and IN. Stop ends processes. RemoveNode marks a running
node OUT and releases its process without purging MON metadata. Delete
resources before removing their members. Node references remain valid
until removal or cluster destruction. IDs are never reused within a cluster.

Resource calls wait for the ABI callback. Client views converge separately.
See [agent_control_plane_test.cc](../agent/agent_control_plane_test.cc) for bounded waits and assertions.
A timeout can leave a mutation in flight. Discard the isolated MON after a
failed case. Use one controller thread per cluster.

## Offline checks

From the repository root, with CMake, GoogleTest and nlohmann-json installed,
run the following commands. These tests use a small ABI fixture.

```sh
cmake -S kv_semantics/tests/simulator -B /tmp/kv-unit
cmake --build /tmp/kv-unit --parallel 4
ctest --test-dir /tmp/kv-unit --output-on-failure
```

## Control-plane checks

In the Ceph development container, run the following from the repository root.

```sh
kv_semantics/scripts/build-kv-agent.sh /tmp/agent-build
kv_semantics/scripts/build-kv-simulator.sh /tmp/agent-build /tmp/kv-live
ctest --test-dir /tmp/kv-live --no-tests=error --output-on-failure -R '^kv_cluster_simulator_test$'
kv_semantics/scripts/run-kv-agent-smoke.sh /tmp/agent-build
kv_semantics/scripts/run-kv-agent-integration.sh /tmp/agent-build /tmp/kv-live
```

CI pulls the pinned development image once. Separate containers share the same
build paths. The smoke tools share one MON. The integration command runs only
the control-plane suite and reuses the library path configured at build time.
Each test has 180 seconds after MON startup. Failures are reported together.

The runner creates a fresh MON per control-plane case using the shared scripts in
[ceph](../../scripts/ceph). Keep the kv-osd-agent-worker and kv-client-agent-worker executables beside
the test binary. The public headers are in include/. Headers in include/detail/
are internal to the test harness.
