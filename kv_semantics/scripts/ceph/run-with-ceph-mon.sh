#!/usr/bin/env bash
# Start one disposable MON per command. Smoke also sources start_monitor directly.
set +x
set -euo pipefail

monitor() {
    timeout -k 2 10 sh "$KV_MON_HELPER" "$@"
}

cleanup_monitor() {
    local pid
    for pid in "${smoke_pid:-}" "${mon_pid:-}"; do
        [[ -n "$pid" ]] || continue
        kill "$pid" 2>/dev/null || true
        for _ in {1..50}; do
            kill -0 "$pid" 2>/dev/null || break
            sleep 0.1
        done
        kill -KILL "$pid" 2>/dev/null || true
        wait "$pid" 2>/dev/null || true
    done
    rm -rf -- "${root:?}"
}

start_monitor() {
    local tool fsid actual deadline
    umask 077
    unset CEPH_ARGS CEPH_KEYRING
    export PATH="${CEPH_BUILD_DIR:-${CEPH_SOURCE_DIR:-/ceph}/build}/bin:$PATH"
    export LD_LIBRARY_PATH="${CEPH_BUILD_DIR:-${CEPH_SOURCE_DIR:-/ceph}/build}/lib${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
    for tool in ceph ceph-mon ceph-authtool monmaptool timeout; do
        command -v "$tool" >/dev/null || { echo "Missing $tool" >&2; exit 1; }
    done
    export KV_MON_HOST='[v2:127.20.1.1:3300,v1:127.20.1.1:6789]'
    KV_MON_HELPER=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/ceph-cluster-ops.sh
    export KV_MON_HELPER
    root=$(mktemp -d)
    root=$(realpath "$root")
    mon_pid=
    smoke_pid=
    trap cleanup_monitor EXIT
    trap 'exit 130' INT
    trap 'exit 143' TERM
    export CEPH_CONF="$root/ceph.conf"
    fsid=$(cat /proc/sys/kernel/random/uuid)
    cat >"$CEPH_CONF" <<CONF
[global]
fsid = $fsid
mon host = $KV_MON_HOST
mon initial members = a
auth cluster required = cephx
auth service required = cephx
auth client required = cephx
run dir = $root
log to file = false
[mon.a]
mon data = $root/mon
admin socket = $root/mon.asok
mon allow pool delete = true
mon osd min up ratio = 0
mon osd min in ratio = 0
mon osd report timeout = 30
mon osd down out interval = 900
mon max pg per osd = 2048
CONF
    monitor init "$fsid"
    (cd "$root" && exec ceph-mon -i a -c "$CEPH_CONF" -f) >"$root/mon.log" 2>&1 &
    mon_pid=$!
    deadline=$((SECONDS + 60))
    until actual=$(monitor fsid 2>/dev/null); do
        if ! kill -0 "$mon_pid" 2>/dev/null || (( SECONDS >= deadline )); then
            echo "MON failed to become ready" >&2
            tail -40 "$root/mon.log" >&2
            exit 1
        fi
        sleep 1
    done
    [[ "$actual" == "$fsid" ]] || { echo "Unexpected MON identity" >&2; exit 1; }
    echo "Private MON ready: $fsid" >&2
}

if [[ ${BASH_SOURCE[0]} == "$0" ]]; then
    (( $# )) || { echo "Usage: run-with-ceph-mon.sh COMMAND [ARGS...]" >&2; exit 2; }
    start_monitor
    "$@"
    kill -0 "$mon_pid"
fi
