# KV Ceph SDK images

The ordinary validation job on `ci/kv-semantics-validation` pins the amd64
[SDK](ceph/README.md). The standby image uses the same Ceph 20.2.5 release,
export script, runtime Dockerfile, size gate and offline tests on native ARM64.

```sh
docker pull ghcr.io/zenvior88/kv-ceph-dev:tentacle-20.2.5-slim-arm64
```

## Rebuilding ARM64

On `ci/kv-ceph-sdk`, pushes changing `kv_semantics/ci/ceph-arm64/**` trigger
the ARM64 job. Workflow-only edits do not republish the standby image.
For a packaging-only retry, rerun a failed job or update the ARM64 directory
on the maintenance branch. Changes in the shared `ceph/` directory trigger
the amd64 workflow, so review those separately.

The ARM64 job saves a temporary Docker image in the Actions cache before
exporting the SDK. Only the final SDK goes to GHCR. The cache key covers
the toolchain Dockerfile and build script. Bump the cache key version when
refreshing the Ubuntu base or packages without changing the build recipe.
Cache eviction or a changed key causes a fresh build.

For a local one-shot build on Linux ARM64 with Docker Buildx, run from here:

```sh
docker buildx bake -f ceph-arm64/docker-bake.hcl --load sdk
```

## Release images

Release images use the same slim SDK layout but keep symbols in the delivered
`libceph-common.so.2`; every other shared object and tool is still stripped.
They are built manually from the maintenance branch with the
`Build KV Ceph Release SDKs` workflow:

- `ghcr.io/zenvior88/kv-ceph-dev:tentacle-20.2.5-release-amd64`
- `ghcr.io/zenvior88/kv-ceph-dev:tentacle-20.2.5-release-arm64`

The amd64 image is exported from the pinned full Ceph image; the arm64 image
reuses the cached ARM64 toolchain image and rebuilds Ceph only on a cache miss.
The internal `-slim` and `-slim-arm64` images remain unchanged for fast tests.

## Checking shared libraries

The `kv-ceph-abi.yml` workflow builds the Agent offline on both architectures
and reports the runtime glibc version and imported GLIBC, GLIBCXX and CXXABI
symbol versions. Update the two digests in that workflow to check new images.
Pushing the workflow change to the maintenance branch runs both checks.
