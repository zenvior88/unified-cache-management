# KV Cluster Simulator

The Linux C++17 test library runs one Agent per process. Each node gets
a unique loopback IP and a stable integer ID. The client observer runs
in a separate process. Tests use the public Agent ABI to change resources
and read the resulting views from the Client Agent. Groups describe the requested topology. Tests read live membership from MON
and the Client Agent. The simulator does not implement KV I/O.

## Use in a live test

```cpp
#include "KVCluster.h"

using namespace ucm::kv::simulator;

void example(const std::filesystem::path& library)
{
    KVCluster cluster({library});
    auto& first = cluster.AddGroup();
    first.CreatePool("data", 2, {"images", "videos"});
    cluster.Start();

    auto& second = cluster.AddGroup();
    second.CreatePool("data", 1, {"images", "videos"});
    cluster.Start();

    second.DeletePool("data");
}
```

CreatePool allocates distinct members. Pool names and namespace names are
unique within a group. Across groups, pools with the same name must declare
the same namespace set in any order. The simulator prefixes the pool name
with a group ID for MON. The Client Agent sees the original namespace and
combines members from matching pools.

Start launches pending nodes, waits for UP and IN, then applies pending pools.
DeletePool removes the namespaces and pool, marks its members OUT and releases
their processes. Node references expire on removal. IDs are never reused.
Use AddNode for standalone nodes without a pool.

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

## Selecting live cases

Build once. The integration script defaults to `functional`. Use CTest 3.21+
for JUnit reports. The optional last argument is a CTest name regex.

```sh
runner=kv_semantics/scripts/run-kv-agent-integration.sh
ctest --test-dir /tmp/kv-live -N -L agent
"$runner" /tmp/agent-build /tmp/kv-live functional
"$runner" /tmp/agent-build /tmp/kv-live recovery
"$runner" /tmp/agent-build /tmp/kv-live recovery AutoOutAndRejoin
KV_CEPH_PROFILE=standard "$runner" /tmp/agent-build /tmp/kv-live recovery HeartbeatLossAndRecovery
```

Every live case has a fresh MON. A CTest resource lock protects the shared ports
within one CTest invocation. Use separate network namespaces and writable build
directories for concurrent invocations. CTest writes `agent-<suite>.xml` in the
build directory. Select `-L unit` for offline tests. Both recovery and network
carry the additional `slow` label.

| Profile | Report timeout | DOWN to automatic OUT | Case budget after MON startup |
|---|---:|---:|---:|
| fast (default) | 10 s | 120 s | 180 s |
| fast, AutoOutAndRejoin | 10 s | 15 s | 180 s |
| standard | 30 s | 900 s | 180 s, or 1100 s for AutoOutAndRejoin |

The isolated MON checks its live settings before each case. The subtree limit
is set to `osd` (type 0) and adaptive OUT timing is disabled. Both minimum
ratios are zero. Only `ManualOutAndAutomaticRejoin` enables
`mon_osd_auto_mark_in` so a boot after manual OUT can restore membership.
`AutoOutAndRejoin` keeps that setting off and enables `mon_osd_auto_mark_auto_out_in`.
Both tests resume heartbeats without calling KVNode::Start() or MarkIn()
during recovery. Smoke keeps its own
startup policy. The profiles change MON timing, not Agent internal timers.

The ABI v1 client can wait 900 seconds before falling back to MON when no
UP/IN source remains. Empty-cluster, last-pool and total outage checks use a
fresh observer after the transition and require a nonzero OSDMap epoch.
Partial group failures use the same live observer across changes.

## Network isolation

Use `network` only in a disposable Linux container with `--network none`,
`--cap-add NET_ADMIN` and `nft`. The `all` selector includes network cases.
The legacy `KV_NETWORK_FAULTS=1` selector still works when no suite is supplied.

```sh
kv_semantics/scripts/run-kv-agent-integration.sh /tmp/agent-build /tmp/kv-live network
```

Rules target one node and the private MON. Tests check packet counters,
remove their own nft table and wait for automatic recovery. Discard the
container after the run, including on timeout. Never use the host network.
