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

set -euo pipefail

# Stage only SDK inputs. No build graph, objects, test data or git history.
out=/sdk
mkdir -p "$out/ceph/build"
cd /
grep -E '^(ceph_SOURCE_DIR|WITH_CEPH_DEBUG_MUTEX|WITH_ASAN|ASAN_LIBRARY):' \
    ceph/build/CMakeCache.txt > "$out/ceph/build/CMakeCache.txt"
cp --parents ceph/COPYING* "$out"
dirs=(ceph/src ceph/build/src)
if [[ -d ceph/build/include ]]; then dirs+=(ceph/build/include); fi
# Some public librados headers are symlinks. Materialize their contents.
find "${dirs[@]}" -xtype f \
    \( -name '*.h' -o -name '*.hpp' -o -name '*.hxx' -o -name '*.inc' \
       -o -name '*.inl' -o -name '*.ipp' -o -name '*.def' -o -name '*.tcc' \) \
    -exec cp -L --parents -t "$out" {} +
find ceph/build -maxdepth 1 -xtype f -name '*.h' -exec cp -L --parents -t "$out" {} +
test -s "$out/ceph/src/include/rados/buffer.h"
cp -rL --parents ceph/build/boost/include "$out"

# The in-tree Ceph CLI discovers Python modules relative to init-ceph.
cp -L --parents ceph/build/bin/{ceph,init-ceph} ceph/src/pybind/ceph_{argparse,daemon}.py "$out"
artifacts=(
    ceph/build/bin/{ceph-mon,ceph-authtool,monmaptool}
    ceph/build/lib/libceph-common.so.2
    ceph/build/lib/cython_modules/lib.*/rados*.so
    usr/local/lib/ceph/erasure-code/libec_*.so
)
cp -L --parents "${artifacts[@]}" "$out"

# Follow dynamic dependencies, including plugins loaded only at MON startup.
export LD_LIBRARY_PATH=/ceph/build/lib
ldd "${artifacts[@]}" > /tmp/ceph-deps
if grep -F 'not found' /tmp/ceph-deps; then exit 1; fi
awk '$2 == "=>" && $3 ~ /^\// {print $3}' /tmp/ceph-deps | sort -u |
while read -r lib; do
    if [[ "$lib" == /ceph/* || "$lib" == /usr/local/* ]]; then
        cp -L --parents "${lib#/}" "$out"
    fi
done
# Release images keep symbols in the delivered Ceph runtime library while
# still stripping every other shared object and tool.
find "$out/ceph/build/lib" "$out/usr/local/lib" -type f -name '*.so*' | while read -r lib; do
    if [[ ${KEEP_DELIVERED_SYMBOLS:-0} == 1 &&
          "$lib" == "$out/ceph/build/lib/libceph-common.so.2" ]]; then
        continue
    fi
    strip --strip-unneeded "$lib"
done
strip --strip-unneeded "$out"/ceph/build/bin/{ceph-mon,ceph-authtool,monmaptool}
du -sh "$out"/*
