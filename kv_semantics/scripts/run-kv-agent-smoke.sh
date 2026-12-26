#!/usr/bin/env bash
set +x
set -euo pipefail
# shellcheck source=ceph/run-with-ceph-mon.sh
source "$(dirname "$0")/ceph/run-with-ceph-mon.sh"
build=$(realpath "${1:-agent-build}")
export LD_LIBRARY_PATH="$build/lib"
command -v jq >/dev/null || { echo "Missing jq" >&2; exit 1; }
[[ -x "$build/bin/kv-osd-agent-smoke" && -x "$build/bin/kv-osdmap-pull-smoke" &&
   -f "$build/lib/libkv_agent.so" ]] || {
    echo "Run build-kv-agent.sh first" >&2
    exit 1
}

dpu_id=1
endpoint=127.20.1.12:6800
start_monitor
client_key=$(monitor client)
# The controller side owns the UUID; the monitor allocates the OSD id.
osd_uuid=$(cat /proc/sys/kernel/random/uuid)
echo "Starting OSD Agent; the monitor allocates its OSD id"
timeout -k 5 60 "$build/bin/kv-osd-agent-smoke" \
    --library "$build/lib/libkv_agent.so" --mon-host "$KV_MON_HOST" \
    --dpu-id "$dpu_id" --osd-uuid "$osd_uuid" \
    --register-name client.admin --register-key "$client_key" \
    --addrs "$endpoint" --heartbeat-interval 2 --runtime 35 --restart-count 1 \
    --log-dir "${root:?}" >"${root:?}/smoke.out" 2>&1 &
smoke_pid=$!

pull_map() {
    timeout -k 1 8 "$build/bin/kv-osdmap-pull-smoke" \
        --mon-host "$KV_MON_HOST" --client-name client.admin --client-key "$client_key" \
        --target-addr "$endpoint" --current-epoch "$1" --expect "$2" --wait 5 \
        --log-dir "${root:?}" 2>"$root/pull.err"
}

# The agent registers itself, so discover the OSD id the monitor assigned.
osd_id=
seen=0
while kill -0 "$smoke_pid" 2>/dev/null; do
    if osd_id=$(monitor dump 2>/dev/null | jq -r --arg endpoint "$endpoint" '
        first(.osds[]? | select(.up == 1 and
            any((.public_addr, .public_addrs.addrvec[]?.addr) | strings;
                sub("^v[12]:"; "") | split("/")[0] == $endpoint)) | .osd) // empty
    '); [[ -n $osd_id ]]; then
        seen=1
        break
    fi
    sleep 1
done
verified=0
if (( seen )); then
    # The map keeps moving while the agent boots, so take a full map and the
    # matching "nothing new" answer together and retry if the epoch moved.
    for attempt in 1 2 3; do
        echo "Pulling OSDMap from $endpoint (attempt $attempt)"
        if pull_map 0 full >"$root/view" &&
            awk -v id="osd.$osd_id" -v ip="addr=${endpoint%:*}" '
                $1 == id && $2 == "up=1" {
                    for (i=4; i<=NF; i++) if ($i == ip) found=1
                }
                END { exit !found }
            ' "$root/view"; then
            epoch=$(awk '/^result: full OSD map epoch / {print $NF}' "$root/view")
            if [[ $epoch =~ ^[1-9][0-9]*$ ]] && pull_map "$epoch" empty >"$root/empty" &&
                grep -Fxq "result: already up to date at epoch $epoch" "$root/empty"; then
                verified=1
                echo "Verified full and unchanged OSDMap at epoch $epoch"
                break
            fi
        fi
        sleep 1
    done
    (( verified )) || { echo "No stable full OSDMap with the expected UP endpoint" >&2; exit 1; }
fi

rc=0
wait "$smoke_pid" || rc=$?
smoke_pid=
echo "dpu $dpu_id osd.${osd_id:-unknown} endpoint=$endpoint smoke_rc=$rc seen_up=$seen"
(( rc == 0 && seen == 1 && verified ))
