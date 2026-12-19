# Ceph SDK for KV Agent CI

The SDK repackages an existing Ubuntu 22.04 Ceph development image for
Linux amd64. Only the infrequent SDK build needs the full image. Validation
jobs pull the compact image by digest.

The export keeps the headers, generated configuration, Boost includes,
MON tools, CLI Python bindings, runtime libraries and erasure-code plugins
from the same Ceph build. The final stage excludes the original build
tree, Git metadata, static archives, test corpora and debug symbols.
The SDK has no MON state, authentication keys or UCM binaries.

The small CMake project in this directory exposes the prebuilt
`libceph-common.so.2` through the existing `ceph-common` target. It fails
when the library is missing. The original mutex configuration is kept
because it affects the C++ ABI. Use a full checkout to modify Ceph itself.

## Rebuild and verify

From the repository root with Docker and access to the source image:

```bash
source_image=$(awk '/^      SOURCE: / {print $2}' .github/workflows/kv-ceph-slim.yml)
docker build --build-arg SOURCE="$source_image" -t kv-ceph-sdk:local kv_semantics/ci/ceph
docker run --rm --network none -v "$PWD:/work:ro" -w /work kv-ceph-sdk:local bash -ec '
  kv_semantics/scripts/build-kv-agent.sh /tmp/agent
  kv_semantics/scripts/build-kv-simulator.sh /tmp/agent /tmp/sim
  ctest --test-dir /tmp/sim --no-tests=error --output-on-failure -R "^kv_cluster_simulator_test$"
  kv_semantics/scripts/run-kv-agent-smoke.sh /tmp/agent
  kv_semantics/scripts/run-kv-agent-integration.sh /tmp/agent /tmp/sim
'
```

## Rollout

Maintain the image on `ci/kv-ceph-sdk`. After branch creation, pushes changing
the SDK directory or its workflow run the build and publish checks. Only update
the image digest on `ci/kv-semantics-validation`.

When updating Ceph, change the source digest and versioned SDK tag in
`kv-ceph-slim.yml` together. The workflow publishes only after the offline
build and tests pass. Pin the published digest in `kv-agent-validation.yml`
and check the ordinary workflow on a fresh runner. Restore its previous
digest to roll back. A tag update alone does not change the validation job.
