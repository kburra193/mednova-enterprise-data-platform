"""Measure a command: wall time, peak memory of its whole process tree and peak disk use.

Linux only (reads /proc). Memory is the sum of resident set sizes of the command and all
its children, sampled twice a second, so very short spikes can be missed.
"""

import os
import shutil
import subprocess
import threading
import time
from pathlib import Path


def _tree_rss_bytes(root: int) -> int:
    children: dict[int, list[int]] = {}
    rss: dict[int, int] = {}
    page = os.sysconf("SC_PAGE_SIZE")
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            fields = (entry / "stat").read_text().rsplit(")", 1)[1].split()
        except OSError:
            continue
        pid = int(entry.name)
        children.setdefault(int(fields[1]), []).append(pid)
        rss[pid] = int(fields[21]) * page
    total, pending = 0, [root]
    while pending:
        pid = pending.pop()
        total += rss.get(pid, 0)
        pending += children.get(pid, [])
    return total


def run(command: list[str], log: Path, env: dict | None = None, timeout: float = 7200) -> dict:
    disk_before = shutil.disk_usage(".").used
    peak = {"rss": 0, "disk": 0}
    start = time.perf_counter()
    done = threading.Event()
    with open(log, "w") as output:
        process = subprocess.Popen(
            command, env={**os.environ, **(env or {})}, stdout=output, stderr=subprocess.STDOUT
        )

        def sample() -> None:
            while not done.wait(0.5):
                peak["rss"] = max(peak["rss"], _tree_rss_bytes(process.pid))
                peak["disk"] = max(peak["disk"], shutil.disk_usage(".").used - disk_before)

        sampler = threading.Thread(target=sample, daemon=True)
        sampler.start()
        try:
            code = process.wait(timeout)
        except subprocess.TimeoutExpired:
            process.kill()
            code = -9
        done.set()
        sampler.join()
    return {
        "exit_code": code,
        "seconds": round(time.perf_counter() - start, 1),
        "peak_memory_mb": round(peak["rss"] / 1e6),
        "peak_extra_disk_mb": round(peak["disk"] / 1e6),
    }


def size_mb(path: Path) -> float:
    return round(sum(p.stat().st_size for p in Path(path).rglob("*") if p.is_file()) / 1e6, 1)
