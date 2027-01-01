"""Save benchmark results from public CI runs as files a dashboard can read.

    python scripts/collect_results.py RUN_ID [RUN_ID ...]

Every number comes from the run's own notices. Nothing is typed in by hand.
"""

import json
import sys
import urllib.request
from pathlib import Path

API = "https://api.github.com/repos/kburra193/mednova-enterprise-data-platform"
OUT = Path("benchmarks/results")


def get(url: str):
    with urllib.request.urlopen(url) as response:
        return json.load(response)


def results(run_id: str):
    run = get(f"{API}/actions/runs/{run_id}")
    for job in get(run["jobs_url"])["jobs"]:
        notes = get(job["check_run_url"] + "/annotations")
        environment = next(
            (json.loads(a["message"]) for a in notes if a.get("title") == "Environment"), {}
        )
        for note in notes:
            if str(note.get("title", "")).startswith("Result "):
                result = json.loads(note["message"])
                result.update(environment=environment, source_run=run["html_url"])
                yield result


def summarise(result: dict) -> dict:
    pipeline = result.get("pipeline", {})
    counts = pipeline.get("counts", {})
    records = (
        sum(counts.get(t, {}).get("input", 0) for t in ("claim", "claim_line", "claim_event"))
        or None
    )
    seconds = pipeline.get("seconds")
    spark = pipeline.get("spark", {})
    incremental = result.get("incremental_test", {})
    return {
        "run_id": result["environment"].get("run_id"),
        "scale": result["scale"],
        "label": result["label"],
        "status": result["status"],
        "settings": result["settings"],
        "unique_claims": result.get("generate", {}).get("unique_claims"),
        "claim_line_event_records": records,
        "pipeline_seconds": seconds,
        "records_per_second": round(records / seconds) if records and seconds else None,
        "peak_memory_mb": pipeline.get("peak_memory_mb"),
        "peak_extra_disk_mb": pipeline.get("peak_extra_disk_mb"),
        "raw_mb": result.get("generate", {}).get("raw_mb"),
        "lake_mb": sum(pipeline.get("size_mb", {}).values()) or None,
        "shuffle_write_mb": spark.get("shuffle_write_mb"),
        "spill_disk_mb": spark.get("spill_disk_mb"),
        "gc_seconds": spark.get("gc_seconds"),
        "ground_truth_passed": result.get("verify", {}).get("passed"),
        "incremental_seconds": incremental.get("incremental", {}).get("seconds"),
        "full_rebuild_seconds": incremental.get("full_rebuild", {}).get("seconds"),
        "source_run": result["source_run"],
    }


def main(run_ids: list[str]) -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    for run_id in run_ids:
        for result in results(run_id):
            name = f"{result['scale']:03d}x-{result['label'] or 'run'}-{run_id}.json"
            (OUT / name).write_text(
                json.dumps(result, indent=1) + "\n", encoding="utf-8", newline="\n"
            )
    saved = [json.loads(p.read_text(encoding="utf-8")) for p in sorted(OUT.glob("*x-*.json"))]
    index = {
        "note": "Single-machine Spark local mode on GitHub-hosted runners.",
        "results": [summarise(r) for r in saved],
    }
    (OUT / "summary.json").write_text(
        json.dumps(index, indent=1) + "\n", encoding="utf-8", newline="\n"
    )
    print(f"{len(saved)} results saved")


if __name__ == "__main__":
    main(sys.argv[1:])
