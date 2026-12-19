#!/usr/bin/env bash
# Build only the control-plane targets from the original amd64 bake.
set -euxo pipefail
test "$(dpkg --print-architecture)" = arm64
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y --no-install-recommends \
    build-essential cmake ninja-build git python3 python3-pip python3-dev \
    sudo lsb-release ca-certificates curl pkg-config jq python3-prettytable

git clone --depth 1 --branch v20.2.5 https://github.com/ceph/ceph.git /ceph
cd /ceph
test "$(git rev-parse HEAD)" = ed27c686770872022f4c1de04f6b0ac5d5384ded
git submodule update --init --recursive --recommend-shallow
./install-deps.sh

ARGS="-DWITH_TESTS=OFF -DWITH_RBD=OFF -DWITH_CEPHFS=OFF -DWITH_RADOSGW=OFF \
    -DWITH_MGR=OFF -DWITH_MGR_DASHBOARD_FRONTEND=OFF -DWITH_JAEGER=OFF \
    -DWITH_KRBD=OFF -DWITH_OPENLDAP=OFF -DWITH_LTTNG=OFF" ./do_cmake.sh

for target in ceph-common ceph-mon ceph-authtool monmaptool cython_rados erasure_code_plugins; do
    cmake --build build --parallel 4 --target "$target"
done
build/bin/ceph-mon --version

# MON loads these at startup from the configured install prefix.
install -d /usr/local/lib/ceph/erasure-code
install -m 755 build/lib/libec_*.so /usr/local/lib/ceph/erasure-code/
