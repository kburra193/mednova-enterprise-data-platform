"""Summarise the last two pipeline runs for CI and fail if the rerun changed anything."""

import json
import os
import sys
from pathlib import Path


def main(lake: str) -> int:
    logs = sorted((Path(lake) / "_runs").glob("*.json"))
    first, second = (json.loads(p.read_text(encoding="utf-8")) for p in logs[-2:])

    def counts(run: dict) -> str:
        return "; ".join(
            f"{name}: " + " ".join(f"{k}={v}" for k, v in row.items())
            for name, row in run["counts"].items()
        )

    same = first["fingerprint"] == second["fingerprint"] and first["counts"] == second["counts"]
    lines = [
        f"::notice title=Reconciliation::{counts(first)}",
        f"::notice title=Run 1::new files={first['bronze']['files_new']} "
        f"seconds={first['seconds']}",
        f"::notice title=Run 2 (rerun)::new files={second['bronze']['files_new']} "
        f"skipped={second['bronze']['files_skipped']} seconds={second['seconds']}",
        f"::notice title=Quarantine by reason::{first['quarantine_by_reason']}",
        f"::notice title=Silver partitions::{first['partitions']}",
        f"::notice title=Idempotency::identical counts and table fingerprints: {same}",
    ]
    print("\n".join(lines))
    summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as handle:
            handle.write("## Pipeline run\n```json\n" + json.dumps(first, indent=2) + "\n```\n")
    return 0 if same and second["bronze"]["files_new"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1]))
