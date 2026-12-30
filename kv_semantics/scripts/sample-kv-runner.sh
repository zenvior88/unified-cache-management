#!/usr/bin/env bash
# MIT License
#
# Copyright (c) 2026 Huawei Technologies Co., Ltd. All rights reserved.
#
# Permission is hereby granted, free of charge, to any person obtaining a copy
# of this software and associated documentation files (the "Software"), to deal
# in the Software without restriction, including without limitation the rights
# to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
# copies of the Software, and to permit persons to whom the Software is
# furnished to do so, subject to the following conditions:
#
# The above copyright notice and this permission notice shall be included in all
# copies or substantial portions of the Software.
#
# THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
# IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
# FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
# AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
# LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
# OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
# SOFTWARE.

# Host-wide load plus the threads and RSS of the simulated cluster.
set -eu
echo "runner cpus=$(nproc) memory_MiB=$(awk '/^MemTotal:/ {print int($2/1024)}' /proc/meminfo)"
previous=0
while true; do
    read -r _ user nice system idle wait irq soft steal _ < /proc/stat
    total=$((user + nice + system + idle + wait + irq + soft + steal))
    if (( previous && total > previous )); then
        cpu=$((100 - 100 * (idle + wait - previous_idle) / (total - previous)))
        memory=$(awk '/^MemTotal:/ {m=$2} /^MemAvailable:/ {print int((m-$2)/1024)}' /proc/meminfo)
        stats=$(ps -e -o comm=,nlwp=,rss= | awk '
            {threads += $2}
            /^kv-osd-agent-wo/ {nodes++; workers += $2; rss += $3}
            /^ceph-mon / {mon += $2}
            END {printf "threads=%d workers=%d worker_threads=%d worker_rss_MiB=%d mon_threads=%d",
                        threads, nodes, workers, rss/1024, mon}')
        echo "runner cpu_pct=$cpu used_MiB=$memory $stats"
    fi
    previous=$total
    previous_idle=$((idle + wait))
    sleep 5
done
