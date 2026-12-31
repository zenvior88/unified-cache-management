#!/usr/bin/env bash
# Experiment only (exp/kv-soft-roce): report what a GitHub hosted runner offers
# for Soft-RoCE. Never fails the job, it only collects evidence.
set -uo pipefail

section() { printf '\n===== %s =====\n' "$1"; }

section "uname -a"
uname -a

section "/etc/os-release"
cat /etc/os-release

section "kernel packages installed"
dpkg -l | grep -E '^ii +linux-(image|modules|headers|azure|generic)' || true

section "packages matching the running kernel $(uname -r)"
dpkg -l | grep -F "$(uname -r)" || echo "(none)"

section "/lib/modules"
ls -1 /lib/modules || true

section "ip -br link"
ip -br link

section "ip address"
ip address

section "lsmod"
lsmod

section "lsmod | rdma/ib"
lsmod | grep -E '^(ib_|rdma|rxe)' || echo "(no RDMA modules loaded)"

section "modinfo rdma_rxe"
modinfo rdma_rxe || echo "(modinfo rdma_rxe failed: module not available)"

section "modinfo rdma_rxe parameters"
modinfo -F parm rdma_rxe 2>/dev/null || echo "(no parameters listed)"

section "/boot/config-$(uname -r)"
ls -l "/boot/config-$(uname -r)" 2>&1 || true
grep -E '^CONFIG_(INFINIBAND|RDMA_RXE|INFINIBAND_USER_VERBS|INFINIBAND_USER_MEM|INFINIBAND_ADDR_TRANS|INFINIBAND_RDMAVT|IPV6|NET_UDP_TUNNEL)' \
    "/boot/config-$(uname -r)" 2>/dev/null || echo "(no matching CONFIG_ entries found)"

section "/dev/infiniband"
ls -l /dev/infiniband 2>&1 || echo "(missing)"

section "/sys/class/infiniband"
ls -l /sys/class/infiniband 2>&1 || echo "(missing)"

section "rdma link show"
rdma link show 2>&1 || echo "(rdma tool unavailable or no links)"

section "tool availability"
for tool in rdma ip modprobe ibv_devinfo ibv_devices show_gids rping ibv_rc_pingpong; do
    if command -v "$tool" >/dev/null 2>&1; then
        echo "$tool: $(command -v "$tool")"
    else
        echo "$tool: MISSING"
    fi
done

section "ibv_devinfo (unprivileged)"
ibv_devinfo 2>&1 | head -40 || true

section "docker"
docker version --format '{{.Server.Version}}' 2>&1 || true

section "end of probe"
