#!/usr/bin/env bash
# Experiment only (exp/kv-soft-roce): add the RDMA user-space stack to the
# existing Ceph SDK image. Runs inside the container, after it was started.
set -uo pipefail

export DEBIAN_FRONTEND=noninteractive

echo "===== container OS ====="
cat /etc/os-release || true
uname -a

echo "===== what the image already ships ====="
for pkg in rdma-core libibverbs1 libibverbs-dev ibverbs-providers ibverbs-utils \
           librdmacm1 librdmacm-dev rdmacm-utils perftest iproute2; do
    if dpkg -s "$pkg" >/dev/null 2>&1; then
        echo "$pkg: installed ($(dpkg-query -W -f='${Version}' "$pkg"))"
    else
        echo "$pkg: not installed"
    fi
done

echo "===== apt-get update ====="
apt-get update || exit 1

# The Ceph image is Ubuntu based, so these package names are the right ones;
# they are still installed one by one so a single missing name cannot hide the
# rest of the stack.
PACKAGES=(
    rdma-core
    libibverbs-dev
    ibverbs-providers
    ibverbs-utils
    librdmacm-dev
    rdmacm-utils
    iproute2
    perftest
)

echo "===== install ====="
if ! apt-get install -y --no-install-recommends "${PACKAGES[@]}"; then
    echo "bulk install failed, retrying package by package"
    for pkg in "${PACKAGES[@]}"; do
        if apt-get install -y --no-install-recommends "$pkg"; then
            echo "OK: $pkg"
        else
            echo "FAILED: $pkg"
        fi
    done
fi

echo "===== installed versions ====="
dpkg -l | grep -E 'rdma|ibverbs|perftest|iproute2' || true

echo "===== providers on disk ====="
ls -l /usr/lib/x86_64-linux-gnu/libibverbs/ 2>&1 || true
ls -l /etc/libibverbs.d/ 2>&1 || true

echo "===== tools ====="
for tool in rdma ibv_devices ibv_devinfo show_gids rping ibv_rc_pingpong \
            ib_send_bw ib_write_bw ib_read_bw; do
    if command -v "$tool" >/dev/null 2>&1; then
        echo "$tool: $(command -v "$tool")"
    else
        echo "$tool: MISSING"
    fi
done

echo "===== container RDMA dependency install done ====="
