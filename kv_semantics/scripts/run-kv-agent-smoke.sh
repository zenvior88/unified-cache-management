#!/usr/bin/env bash
set +x
set -euo pipefail
# shellcheck source=ceph/run-with-ceph-mon.sh
source "$(dirname "$0")/ceph/run-with-ceph-mon.sh"
build=$(realpath "${1:-agent-build}")
export LD_LIBRARY_PATH="$build/lib"
command -v jq >/dev/null || { echo "Missing jq" >&2; exit 1; }
[[ -x "$build/bin/kv-osd-agent-smoke" && -f "$build/lib/libkv_agent.so" ]] || {
    echo "Run build-kv-agent.sh first" >&2
    exit 1
}

osd_id=2
endpoint=127.20.1.12:6800
start_monitor
echo "Registering osd.$osd_id"
uuid=$(cat /proc/sys/kernel/random/uuid)
key=$(monitor identity "$osd_id" "$uuid")
monitor out "$osd_id"
echo "Starting OSD Agent"
timeout -k 5 60 "$build/bin/kv-osd-agent-smoke" \
    --library "$build/lib/libkv_agent.so" --mon-host "$KV_MON_HOST" \
    --osd-id "$osd_id" --osd-key "$key" --osd-uuid "$uuid" \
    --addrs "$endpoint" --heartbeat-interval 2 --runtime 20 --restart-count 1 \
    --log-dir /home/ibc_os_hs/agent_log >"${root:?}/smoke.out" 2>&1 &
smoke_pid=$!
unset key

seen=0
while kill -0 "$smoke_pid" 2>/dev/null; do
    if monitor dump 2>/dev/null | jq -e --argjson id "$osd_id" --arg endpoint "$endpoint" '
        any(.osds[]? | select(.osd == $id and .up == 1);
            any((.public_addr, .public_addrs.addrvec[]?.addr) | strings;
                sub("^v[12]:"; "") | split("/")[0] == $endpoint))
    ' >/dev/null; then
        seen=1
        break
    fi
    sleep 1
done
rc=0
wait "$smoke_pid" || rc=$?
smoke_pid=
cat "${root:?}/smoke.out"
echo "osd.$osd_id endpoint=$endpoint smoke_rc=$rc seen_up=$seen"
(( rc == 0 && seen == 1 ))
