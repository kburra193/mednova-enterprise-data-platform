"""Total the task metrics in a Spark event log: shuffle, spill and garbage collection."""

import json
from pathlib import Path


def summarise(folder: Path) -> dict:
    totals = dict.fromkeys(
        ["tasks", "shuffle_write_mb", "spill_disk_mb", "spill_memory_mb", "gc_seconds"], 0.0
    )
    for path in Path(folder).rglob("*"):
        if not path.is_file():
            continue
        with path.open(encoding="utf-8", errors="replace") as handle:
            for line in handle:
                if '"SparkListenerTaskEnd"' not in line:
                    continue
                metrics = json.loads(line).get("Task Metrics") or {}
                totals["tasks"] += 1
                shuffle = metrics.get("Shuffle Write Metrics") or {}
                totals["shuffle_write_mb"] += shuffle.get("Shuffle Bytes Written", 0) / 1e6
                totals["spill_disk_mb"] += metrics.get("Disk Bytes Spilled", 0) / 1e6
                totals["spill_memory_mb"] += metrics.get("Memory Bytes Spilled", 0) / 1e6
                totals["gc_seconds"] += metrics.get("JVM GC Time", 0) / 1000
    return {name: round(value, 1) for name, value in totals.items()}
