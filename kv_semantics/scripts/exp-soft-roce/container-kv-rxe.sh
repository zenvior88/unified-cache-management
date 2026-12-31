#!/usr/bin/env bash
# Copyright (c) Huawei Technologies Co., Ltd. 2026. All rights reserved.
# SPDX-License-Identifier: MIT
set -euo pipefail
gid() {
    local ip=$1 index hex file
    IFS=. read -r a b c d <<<"$ip"
    printf -v hex '0000:0000:0000:0000:0000:ffff:%02x%02x:%02x%02x' "$a" "$b" "$c" "$d"
    for file in /sys/class/infiniband/"$RXE_DEV"/ports/1/gids/*; do
        if [[ $(<"$file") == "$hex" ]]; then
            index=${file##*/}
            echo "$RXE_DEV $ip gid=$index" >&2
            echo "$index"
            return
        fi
    done
    echo "No GID for $ip" >&2
    return 1
}
client=$(gid "$RXE_IP")
export RXE_CLIENT_GID="$client" KV_RXE_CLIENT=/build/client/kvclient_rxe_client
case "$1" in
    kv) exec timeout 100 /build/io/bin/node_transport_test --gtest_filter=RoceData.Concurrent ;;
    recover) exec timeout 100 /build/io/bin/node_transport_test --gtest_filter=RoceData.Recover ;;
    nodes|view|ping) ;;
    *) exit 2 ;;
esac
if [[ $1 == nodes || $1 == view ]]; then
    export KV_AGENT_LIBRARY=/build/agent/lib/libkv_agent.so
    export LD_LIBRARY_PATH="/build/agent/lib:${LD_LIBRARY_PATH:-}"
    export KV_AGENT_CASE=1 KV_AUTO_MARK_IN=false KV_CEPH_PROFILE=fast
    if [[ $1 == view ]]; then
        exec timeout -k 10 360 kv_semantics/scripts/ceph/run-with-ceph-mon.sh \
            /build/io/bin/node_transport_test --gtest_filter=MonitorView.Roce
    fi
    for transport in Socket Roce; do
        timeout -k 10 360 kv_semantics/scripts/ceph/run-with-ceph-mon.sh \
            /build/io/bin/node_transport_test --gtest_filter="NodeTransport.$transport"
    done
    exit 0
fi
dir=$(mktemp -d)
trap 'jobs -pr | xargs -r kill 2>/dev/null || true; wait; cat "$dir"/*.log' EXIT
read -ra nodes <<<"$RXE_NODES"
for i in "${!nodes[@]}"; do
    ip=${nodes[i]}
    server=$(gid "$ip")
    log="$dir/$ip.log"
    port=$((18600 + i))
    args=(-d "$RXE_DEV" -p "$port" -s 1024 -n 20)
    timeout 20 ibv_rc_pingpong "${args[@]}" -g "$server" >"$log" 2>&1 &
    pid=$!
    sleep 0.3
    timeout 15 ibv_rc_pingpong "${args[@]}" -g "$client" "$ip"
    wait "$pid"
done
