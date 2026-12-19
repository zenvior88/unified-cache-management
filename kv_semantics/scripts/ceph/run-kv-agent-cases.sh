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

# Each GoogleTest case reuses OSD IDs, so each needs a fresh MON.
set -euo pipefail
wrapper=$(cd "$(dirname "$0")" && pwd)/run-with-ceph-mon.sh
binary=$1
listing=$("$binary" --gtest_list_tests --gtest_color=no)
mapfile -t cases < <(awk '
    /^[^ ]/ { suite = $1 }
    suite == "AgentControlPlaneTest." && /^  [A-Za-z]/ { print suite $1 }
' <<<"$listing")
(( ${#cases[@]} )) || { echo "No control-plane tests discovered" >&2; exit 1; }

failed=()
for test in "${cases[@]}"; do
    start=$SECONDS
    echo "Running $test with a fresh MON"
    # Bound the test process separately so the wrapper can still clean up its MON.
    if "$wrapper" timeout -k 5 180 "$binary" --gtest_filter="$test"; then
        echo "PASS $test ($((SECONDS - start))s)"
    else
        rc=$?
        echo "FAIL $test ($((SECONDS - start))s, exit $rc)" >&2
        failed+=("$test")
    fi
done

echo "Control-plane tests: ${#cases[@]} total, ${#failed[@]} failed"
if (( ${#failed[@]} )); then
    printf '  FAILED %s\n' "${failed[@]}" >&2
    exit 1
fi
