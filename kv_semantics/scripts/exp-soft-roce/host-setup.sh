#!/usr/bin/env bash
# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
# SPDX-License-Identifier: MIT
set -euo pipefail

if ! modinfo rdma_rxe >/dev/null 2>&1; then
    sudo apt-get update -qq
    sudo apt-get install -y --no-install-recommends "linux-modules-extra-$(uname -r)"
fi
sudo modprobe ib_uverbs
sudo modprobe rdma_rxe

# Keep the client and node addresses on a dedicated link in the runner namespace.
sudo ip link add "$RXE_IFACE" type veth peer name rxe-veth1
sudo ip link set rxe-veth1 up
sudo ip link set "$RXE_IFACE" up
sudo ip addr add "$RXE_IP/24" dev "$RXE_IFACE"
for ip in $RXE_NODES; do
    sudo ip addr add "$ip/32" dev "$RXE_IFACE"
done
sudo rdma link add "$RXE_DEV" type rxe netdev "$RXE_IFACE"

# Pass through only the verbs device belonging to this RXE link.
for _ in {1..20}; do
    for dev in /sys/class/infiniband_verbs/uverbs*; do
        [[ -r "$dev/ibdev" && $(<"$dev/ibdev") == "$RXE_DEV" ]] || continue
        node="/dev/infiniband/${dev##*/}"
        if [[ -c "$node" ]]; then
            echo "RXE_UVERBS=$node" >>"$GITHUB_ENV"
            exit 0
        fi
    done
    sleep 0.5
done
echo "Missing verbs device for $RXE_DEV" >&2
exit 1
