#!/usr/bin/env bash
# Experiment only (exp/kv-soft-roce): prove that two independent processes
# inside the existing Ceph SDK container exchange real RDMA traffic over the
# runner's Soft-RoCE device.
#
# TCP is used only for connection negotiation (the tools exchange QP parameters
# over a TCP socket), the payload itself travels through the RC QP on rxe0.
set -uo pipefail

DEV=${RXE_DEV:-rxe0}
IP=${RXE_IP:-10.200.0.1}
OUT=${RXE_OUT:-/tmp/soft-roce}
mkdir -p "$OUT"

section() { printf '\n===== %s =====\n' "$1"; }

section "container RDMA environment"
echo "hostname: $(hostname)  pid: $$"
uname -a
echo "--- rdma link show ---"
rdma link show
echo "--- ibv_devices ---"
ibv_devices
echo "--- ls -l /dev/infiniband ---"
ls -l /dev/infiniband
echo "--- ulimit -l (memlock) ---"
ulimit -l
echo "--- ip -br addr ---"
ip -br addr
echo "--- show_gids ---"
show_gids 2>&1 || echo "(show_gids is not installed, the GID table is read from sysfs instead)"
echo "--- ibv_devinfo -d $DEV -v ---"
ibv_devinfo -d "$DEV" -v 2>&1 | head -80

section "select the GID of $DEV that carries $IP"
GID_DIR="/sys/class/infiniband/$DEV/ports/1/gids"
GID_TYPES="/sys/class/infiniband/$DEV/ports/1/gid_attrs/types"

# A sysfs GID is printed as eight hex groups, an IPv4 address shows up as the
# IPv4 mapped form 0000:0000:0000:0000:0000:ffff:aabb:ccdd.
ipv4_of_gid() {
    local g=$1 high low
    case "$g" in
        *:ffff:*) ;;
        *) return 1 ;;
    esac
    low=${g##*:}
    high=${g%:*}
    high=${high##*:}
    printf '%d.%d.%d.%d\n' "$((16#${high:0:2}))" "$((16#${high:2:2}))" \
        "$((16#${low:0:2}))" "$((16#${low:2:2}))"
}

GID_INDEX=""
GID_VALUE=""
for i in $(seq 0 63); do
    [ -r "$GID_DIR/$i" ] || continue
    g=$(cat "$GID_DIR/$i" 2>/dev/null || true)
    [ -n "$g" ] || continue
    type=$(cat "$GID_TYPES/$i" 2>/dev/null || echo unknown)
    if v4=$(ipv4_of_gid "$g"); then
        echo "gid[$i] = $g  ipv4=$v4  type=$type"
        if [ "$v4" = "$IP" ]; then
            case "$type" in
                *v2*) GID_INDEX=$i; GID_VALUE=$g; break ;;
                *) [ -n "$GID_INDEX" ] || { GID_INDEX=$i; GID_VALUE=$g; } ;;
            esac
        fi
    else
        echo "gid[$i] = $g  type=$type"
    fi
done
if [ -z "$GID_INDEX" ]; then
    echo "FATAL: no GID for $IP on $DEV"
    exit 1
fi
echo "device=$DEV ip=$IP gid_index=$GID_INDEX gid=$GID_VALUE"

RESULTS=()

wait_port() {
    local port=$1
    for _ in $(seq 1 40); do
        if ss -ltn 2>/dev/null | grep -q ":${port} "; then
            return 0
        fi
        sleep 0.5
    done
    return 1
}

# run_pair <name> <tcp port> <server argv...> :: <client argv...>
run_pair() {
    local name=$1 port=$2
    shift 2
    local -a srv=() cli=()
    local after_sep=0
    for arg in "$@"; do
        if [ "$arg" = "::" ]; then
            after_sep=1
            continue
        fi
        if [ "$after_sep" -eq 0 ]; then srv+=("$arg"); else cli+=("$arg"); fi
    done

    local srvlog="$OUT/${name}.server.log" clilog="$OUT/${name}.client.log"
    echo "--- [$name] server: ${srv[*]}"
    echo "--- [$name] client: ${cli[*]}"

    timeout 90 "${srv[@]}" >"$srvlog" 2>&1 &
    local srv_pid=$!

    if ! wait_port "$port"; then
        echo "!!! [$name] server never opened TCP port $port"
        echo "----- [$name] listening sockets -----"
        ss -ltnp 2>&1 || true
        echo "----- [$name] server output -----"
        cat "$srvlog" || true
        kill "$srv_pid" 2>/dev/null || true
        RESULTS+=("$name=FAIL(server-not-listening)")
        return 1
    fi

    local cli_rc=0
    timeout 90 "${cli[@]}" >"$clilog" 2>&1 || cli_rc=$?
    local srv_rc=0
    wait "$srv_pid" || srv_rc=$?

    echo "--- [$name] server pid=$srv_pid exit=$srv_rc  client exit=$cli_rc"
    echo "----- [$name] server output -----"
    cat "$srvlog" || true
    echo "----- [$name] client output -----"
    cat "$clilog" || true

    if [ "$cli_rc" -eq 0 ] && [ "$srv_rc" -eq 0 ]; then
        RESULTS+=("$name=OK")
        return 0
    fi
    RESULTS+=("$name=FAIL(server=$srv_rc,client=$cli_rc)")
    return 1
}

section "1. RC Send/Recv: ibv_rc_pingpong (two processes)"
run_pair rc_send_recv 18515 \
    ibv_rc_pingpong -d "$DEV" -g "$GID_INDEX" -s 1024 -n 20 -p 18515 \
    :: \
    ibv_rc_pingpong -d "$DEV" -g "$GID_INDEX" -s 1024 -n 20 -p 18515 "$IP"

section "2. RDMA CM: rping (two processes)"
if command -v rping >/dev/null 2>&1; then
    # rping writes to a pipe or a file here, so its stdout is block buffered and
    # a killed server would leave no trace. stdbuf keeps the probe readable.
    echo "--- does the rping binary run at all ---"
    timeout 5 rping -h > /tmp/rping-help.log 2>&1
    echo "rping -h exit=$?"
    head -20 /tmp/rping-help.log
    echo "--- rping server probe, bound to $IP ---"
    timeout 5 stdbuf -o0 -e0 rping -s -a "$IP" -p 18520 -d > /tmp/rping-probe.log 2>&1
    echo "rping probe exit=$? (124 means it was still running after 5s)"
    cat /tmp/rping-probe.log
    echo "--- rping server probe, no source address ---"
    timeout 5 stdbuf -o0 -e0 rping -s -p 18521 -d > /tmp/rping-probe2.log 2>&1
    echo "rping probe exit=$? (124 means it was still running after 5s)"
    cat /tmp/rping-probe2.log
    echo "--- other RDMA CM tools in the image ---"
    for tool in rdma_server rdma_client ucmatose udpping rstream mckey; do
        if command -v "$tool" >/dev/null 2>&1; then
            echo "$tool: $(command -v "$tool")"
        else
            echo "$tool: MISSING"
        fi
    done
    run_pair rping 18516 \
        stdbuf -o0 -e0 rping -s -a "$IP" -p 18516 -C 5 -S 1024 -v \
        :: \
        stdbuf -o0 -e0 rping -c -a "$IP" -p 18516 -C 5 -S 1024 -v
else
    echo "rping is not installed"
    RESULTS+=("rping=SKIP")
fi

section "3. RDMA WRITE: ib_write_bw (two processes)"
if command -v ib_write_bw >/dev/null 2>&1; then
    run_pair rdma_write 18517 \
        ib_write_bw -d "$DEV" -x "$GID_INDEX" -s 1024 -n 200 -p 18517 \
        :: \
        ib_write_bw -d "$DEV" -x "$GID_INDEX" -s 1024 -n 200 -p 18517 "$IP"
else
    echo "ib_write_bw is not installed"
    RESULTS+=("rdma_write=SKIP")
fi

section "4. RDMA READ: ib_read_bw (two processes)"
if command -v ib_read_bw >/dev/null 2>&1; then
    run_pair rdma_read 18518 \
        ib_read_bw -d "$DEV" -x "$GID_INDEX" -s 1024 -n 200 -p 18518 \
        :: \
        ib_read_bw -d "$DEV" -x "$GID_INDEX" -s 1024 -n 200 -p 18518 "$IP"
else
    echo "ib_read_bw is not installed"
    RESULTS+=("rdma_read=SKIP")
fi

section "5. RDMA Send bandwidth: ib_send_bw (two processes)"
if command -v ib_send_bw >/dev/null 2>&1; then
    run_pair rdma_send_bw 18519 \
        ib_send_bw -d "$DEV" -x "$GID_INDEX" -s 1024 -n 200 -p 18519 \
        :: \
        ib_send_bw -d "$DEV" -x "$GID_INDEX" -s 1024 -n 200 -p 18519 "$IP"
else
    echo "ib_send_bw is not installed"
    RESULTS+=("rdma_send_bw=SKIP")
fi

section "summary"
echo "device=$DEV gid_index=$GID_INDEX gid=$GID_VALUE ip=$IP"
for entry in "${RESULTS[@]}"; do
    echo "result: $entry"
done
echo "logs in $OUT"

# Only the raw verbs tests gate the job. The RDMA CM probe (rping) and the send
# bandwidth test are reported but do not fail the run, they exercise a
# different code path.
fail_count=0
for entry in "${RESULTS[@]}"; do
    case "$entry" in
        rc_send_recv=*|rdma_write=*|rdma_read=*)
            case "$entry" in
                *=OK) ;;
                *) fail_count=$((fail_count + 1)) ;;
            esac
            ;;
    esac
done
if [ "$fail_count" -ne 0 ]; then
    echo "FATAL: $fail_count core RDMA check(s) failed"
    exit 1
fi
echo "core RDMA checks (RC Send/Recv, RDMA WRITE, RDMA READ) passed"
