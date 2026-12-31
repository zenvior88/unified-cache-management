#!/usr/bin/env bash
# Experiment only (exp/kv-soft-roce): prepare Soft-RoCE on the GitHub hosted
# runner so that the existing Ceph SDK container can use it.
#
# Topology (everything stays inside the runner, no external network is touched):
#
#   rxe-veth0 (10.200.0.1/24) <--veth--> rxe-veth1 (10.200.0.2/24)
#        |
#      rxe0  (RDMA device, RoCE v2 over UDP)
#
# The veth pair is created only for this experiment; the runner's default route
# and its external connectivity are left untouched.
#
# Two independent processes inside the same container talk to each other over
# rxe0 using the device's own address. Since the destination is a local address,
# the RDMA core resolves the destination MAC to the source device's own MAC and
# rdma_rxe loops the packet back into its own receive path, so no extra module
# parameter is needed (older kernels needed rdma_rxe rxe_loopback=1).
set -uo pipefail

RXE_DEV=${RXE_DEV:-rxe0}
RXE_IFACE=${RXE_IFACE:-rxe-veth0}
RXE_PEER=${RXE_PEER:-rxe-veth1}
RXE_IP=${RXE_IP:-10.200.0.1}
RXE_PEER_IP=${RXE_PEER_IP:-10.200.0.2}

fail() { echo "FATAL: $*" >&2; exit 1; }

echo "===== install host-side tooling ====="
sudo apt-get update -qq
sudo apt-get install -y --no-install-recommends iproute2 rdma-core ibverbs-utils rdmacm-utils

echo "===== make sure rdma_rxe exists for the running kernel ====="
if ! modinfo rdma_rxe >/dev/null 2>&1; then
    echo "rdma_rxe is not installed, trying linux-modules-extra-$(uname -r)"
    sudo apt-get install -y "linux-modules-extra-$(uname -r)" || true
fi
if ! modinfo rdma_rxe >/dev/null 2>&1; then
    echo "--- available kernel module packages ---"
    apt-cache search 'linux-modules-extra' || true
    apt-cache policy "linux-modules-extra-$(uname -r)" || true
    fail "rdma_rxe is not available for kernel $(uname -r)"
fi
modinfo rdma_rxe

echo "===== load the RDMA stack ====="
sudo modprobe ib_core || true
sudo modprobe ib_uverbs || true
sudo modprobe rdma_ucm || true

if lsmod | grep -q '^rdma_rxe'; then
    echo "rdma_rxe already loaded, reloading it to apply parameters"
    sudo modprobe -r rdma_rxe || true
fi

if modinfo -F parm rdma_rxe 2>/dev/null | tr ' ' '\n' | grep -qx rxe_loopback; then
    echo "loading rdma_rxe with rxe_loopback=1"
    sudo modprobe rdma_rxe rxe_loopback=1 || fail "modprobe rdma_rxe rxe_loopback=1 failed"
else
    echo "this rdma_rxe has no rxe_loopback parameter; loopback is decided by the"
    echo "resolved destination MAC, which is the device's own MAC for a local address"
    sudo modprobe rdma_rxe || fail "modprobe rdma_rxe failed"
fi

lsmod | grep -E '^(ib_|rdma|rxe)' || true
echo "--- /sys/module/rdma_rxe/parameters ---"
ls -l /sys/module/rdma_rxe/parameters 2>&1 || true
for p in /sys/module/rdma_rxe/parameters/*; do
    [ -r "$p" ] && echo "$(basename "$p")=$(cat "$p")"
done

echo "===== create an isolated veth pair ====="
sudo rdma link del "$RXE_DEV" 2>/dev/null || true
sudo ip link del "$RXE_IFACE" 2>/dev/null || true
sudo ip link add "$RXE_IFACE" type veth peer name "$RXE_PEER"
sudo ip addr add "$RXE_IP/24" dev "$RXE_IFACE"
sudo ip addr add "$RXE_PEER_IP/24" dev "$RXE_PEER"
sudo ip link set "$RXE_IFACE" up
sudo ip link set "$RXE_PEER" up
sudo ip link set lo up
sudo sysctl -w net.ipv4.conf.all.rp_filter=0
sudo sysctl -w "net.ipv4.conf.${RXE_IFACE}.rp_filter=0"
sudo sysctl -w "net.ipv4.conf.${RXE_PEER}.rp_filter=0"

echo "===== create the RXE device ====="
sudo rdma link add "$RXE_DEV" type rxe netdev "$RXE_IFACE" \
    || fail "rdma link add failed"
sudo rdma link show

echo "===== wait for the uverbs device nodes ====="
for _ in $(seq 1 20); do
    [ -e "/dev/infiniband/uverbs0" ] && break
    sleep 1
done
ls -l /dev/infiniband || fail "/dev/infiniband is empty"

echo "===== IP connectivity over the veth pair ====="
ping -c 2 -W 2 "$RXE_PEER_IP" || fail "veth pair is not usable"

echo "===== host-side RDMA CM probe ====="
# The container side reports that rping blocks in rdma_listen. Running the same
# probe here tells whether the block comes from the container or from the
# runner's RDMA stack (the runner also exposes a real HCAs).
if command -v rping >/dev/null 2>&1; then
    timeout 5 stdbuf -o0 -e0 rping -s -a "$RXE_IP" -p 18525 -d > /tmp/host-rping.log 2>&1
    echo "host rping probe exit=$? (124 means it was still running after 5s)"
    cat /tmp/host-rping.log
else
    echo "rping is not available on the host"
fi

echo "===== host-side view of the device ====="
rdma link show
ibv_devices
ibv_devinfo -d "$RXE_DEV" -v | head -60

# Hand the values to the later workflow steps.
if [ -n "${GITHUB_ENV:-}" ]; then
    {
        echo "RXE_DEV=$RXE_DEV"
        echo "RXE_IFACE=$RXE_IFACE"
        echo "RXE_PEER=$RXE_PEER"
        echo "RXE_IP=$RXE_IP"
        echo "RXE_PEER_IP=$RXE_PEER_IP"
    } >>"$GITHUB_ENV"
fi

echo "===== host setup done ====="
