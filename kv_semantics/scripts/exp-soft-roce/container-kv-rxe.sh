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
if [[ $1 == nodes ]]; then
    export RXE_CLIENT_GID="$client" KV_RXE_CLIENT=/build/client/kvclient_rxe_client
    export KV_AGENT_LIBRARY=/build/agent/lib/libkv_agent.so
    export LD_LIBRARY_PATH="/build/agent/lib:${LD_LIBRARY_PATH:-}"
    export KV_AGENT_CASE=1 KV_AUTO_MARK_IN=false KV_CEPH_PROFILE=fast
    for transport in Socket Roce; do
        timeout -k 10 360 kv_semantics/scripts/ceph/run-with-ceph-mon.sh \
            /build/io/bin/node_transport_test --gtest_filter="NodeTransport.$transport"
    done
    exit 0
fi
dir=$(mktemp -d)
trap 'jobs -pr | xargs -r kill 2>/dev/null || true; wait; cat "$dir"/*.log' EXIT
read -ra nodes <<<"$RXE_NODES"
pids=()
mode=()
if [[ $1 == recover ]]; then
    nodes=("${nodes[0]}")
    mode=(--recover)
fi
for i in "${!nodes[@]}"; do
    ip=${nodes[i]}
    server=$(gid "$ip")
    log="$dir/$ip.log"
    if [[ $1 == ping ]]; then
        port=$((18600 + i))
        args=(-d "$RXE_DEV" -p "$port" -s 1024 -n 20)
        timeout 20 ibv_rc_pingpong "${args[@]}" -g "$server" >"$log" 2>&1 &
        pid=$!
        sleep 0.3
        timeout 15 ibv_rc_pingpong "${args[@]}" -g "$client" "$ip"
        wait "$pid"
        continue
    fi
    timeout 75 /build/io/bin/kv-roce-worker "$ip" 6810 "$RXE_DEV" "$server" "${mode[@]}" >"$log" 2>&1 &
    pids+=("$!")
done
if [[ $1 == ping ]]; then exit 0; fi
for ip in "${nodes[@]}"; do
    for _ in {1..150}; do
        if grep -qF "READY $ip " "$dir/$ip.log"; then break; fi
        sleep 0.1
    done
    grep -qF "READY $ip " "$dir/$ip.log"
    timeout 60 /build/client/kvclient_rxe_client "$RXE_IP" "$ip" 6810 "$client" 4096 "${mode[@]}" >"$dir/$ip-client.log" 2>&1 &
    pids+=("$!")
done
status=0
for pid in "${pids[@]}"; do wait "$pid" || status=1; done
for ip in "${nodes[@]}"; do
    grep -Eq 'MemoryIoBackend commands=[1-9][0-9]* remaining=0$' "$dir/$ip.log"
    if [[ $1 == recover ]]; then
        grep -q 'RXE missing response reported as connection error' "$dir/$ip-client.log"
    fi
    grep -q 'RXE client PASS' "$dir/$ip-client.log"
    grep -Eq 'rdma_reads=[1-9][0-9]* rdma_writes=[1-9]' "$dir/$ip.log"
done
exit "$status"
