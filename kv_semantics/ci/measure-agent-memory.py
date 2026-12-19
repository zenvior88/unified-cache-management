"""Sample the OSD Agent child during the isolated MON smoke test."""

import statistics
import subprocess
import time
from pathlib import Path


def snapshot(pid):
    totals = [0, 0, 0, 0, 0]
    mapped = False
    for line in (pid / "smaps").read_text().splitlines():
        key, value, *_ = line.split()
        if "-" in key and not key.endswith(":"):
            mapped = line.endswith("/libceph-common.so.2")
        elif key in ("Size:", "Rss:", "Pss:"):
            index = ("Size:", "Rss:", "Pss:").index(key)
            if mapped:
                totals[index] += int(value)
            if index:
                totals[index + 2] += int(value)
    return totals


samples = []
with subprocess.Popen(["kv_semantics/scripts/run-kv-agent-smoke.sh", "/tmp/agent"]) as smoke:
    while smoke.poll() is None:
        for pid in Path("/proc").glob("[0-9]*"):
            try:
                if (pid / "exe").resolve(strict=True).name == "kv-osd-agent-smoke":
                    values = snapshot(pid)
                    if values[0]:
                        samples.append(values)
            except (FileNotFoundError, ProcessLookupError, PermissionError):
                # Short-lived monitor clients may exit during the scan.
                continue
        time.sleep(1)
    if smoke.returncode:
        raise SystemExit(smoke.returncode)

if not samples:
    raise SystemExit("No Ceph mappings observed")
print(f"Memory: {len(samples)} samples at 1 second intervals")
names = ("Ceph file mappings Size", "Ceph file mappings RSS", "Ceph file mappings PSS",
         "OSD Agent process RSS", "OSD Agent process PSS")
for name, values in zip(names, zip(*samples)):
    print(f"Memory: {name} median={statistics.median(values)} KiB max={max(values)} KiB")
