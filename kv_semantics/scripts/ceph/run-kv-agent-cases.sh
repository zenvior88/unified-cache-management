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

# gtest_add_tests supplies one filter. Keep the timeout inside the MON wrapper
# so its EXIT trap can clean up even if the worker hangs.
set -euo pipefail
wrapper=$(cd "$(dirname "$0")" && pwd)/run-with-ceph-mon.sh
filter=$1
binary=$2
case "$filter" in
    --gtest_filter=AgentNetworkTest.*)
        command -v nft >/dev/null || { echo "Network tests require nft and NET_ADMIN" >&2; exit 1; }
        ;;
    --gtest_filter=AgentControlPlaneTest.*|--gtest_filter=AgentRecoveryTest.*) ;;
    *) echo "Invalid test filter: $filter" >&2; exit 2 ;;
esac

export KV_AGENT_CASE=1
export KV_TEST_AUTO_OUT=0
export KV_AUTO_MARK_IN=false
export KV_CEPH_PROFILE=${KV_CEPH_PROFILE:-fast}
budget=180
if [[ $filter == --gtest_filter=AgentRecoveryTest.AutoOutAndRejoin ]]; then
    export KV_TEST_AUTO_OUT=1
    if [[ $KV_CEPH_PROFILE == standard ]]; then budget=1100; fi
elif [[ $filter == --gtest_filter=AgentRecoveryTest.ManualOutAndAutomaticRejoin ]]; then
    export KV_AUTO_MARK_IN=true
fi
exec "$wrapper" timeout -k 5 "$budget" "$binary" "$filter"
