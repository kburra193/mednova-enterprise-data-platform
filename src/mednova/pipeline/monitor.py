"""Read the run logs and report anything an operator should look at.

python -m mednova.pipeline.monitor --lake lake
"""

import argparse
import json
import sys
from pathlib import Path

MAX_QUARANTINE_RATE = 0.02
MAX_VOLUME_CHANGE = 0.30


def load_runs(lake: Path) -> list[dict]:
    paths = sorted((Path(lake) / "_runs").glob("*.json"))
    return [json.loads(p.read_text(encoding="utf-8")) for p in paths]


def alerts(runs: list[dict]) -> list[str]:
    if not runs:
        return ["no runs recorded"]
    latest, found = runs[-1], []
    if latest["status"] != "succeeded":
        return [f"last run {latest['run_id']} {latest['status']}: {latest.get('error', '')}"]
    claim = latest.get("counts", {}).get("claim")
    if claim and claim["input"]:
        rate = claim["quarantined"] / claim["input"]
        if rate > MAX_QUARANTINE_RATE:
            found.append(f"quarantine rate {rate:.1%} is above {MAX_QUARANTINE_RATE:.0%}")
    # Compare volume only between runs of the same kind.
    history = [
        r["counts"]["claim"]["input"]
        for r in runs[:-1]
        if r["status"] == "succeeded"
        and r.get("mode") == latest.get("mode")
        and "claim" in r.get("counts", {})
    ][-7:]
    if claim and history:
        average = sum(history) / len(history)
        if average and abs(claim["input"] - average) / average > MAX_VOLUME_CHANGE:
            found.append(f"claim volume {claim['input']} differs from average {average:.0f}")
    return found


def main() -> int:
    parser = argparse.ArgumentParser(prog="python -m mednova.pipeline.monitor")
    parser.add_argument("--lake", type=Path, default=Path("lake"))
    found = alerts(load_runs(parser.parse_args().lake))
    print("\n".join(f"ALERT: {a}" for a in found) or "OK")
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
