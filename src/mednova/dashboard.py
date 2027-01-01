"""Shape, validate and write the JSON files the dashboard reads. No Spark needed.

Every file says what kind of numbers it holds, so business metrics about the fictional
hospitals are never confused with engineering measurements about the pipeline.

    python -m mednova.dashboard            # engineering file from benchmarks/results
    python -m mednova.dashboard --check    # validate all committed files
"""

import argparse
import json
import sys
from pathlib import Path

DATA = Path("dashboard/public/data")
RESULTS = Path("benchmarks/results")
KINDS = {
    "business_metrics": "business",
    "data_quality": "data_quality",
    "engineering_benchmarks": "engineering",
}


class InvalidDocument(ValueError):
    pass


def _envelope(name: str, source: str, body: dict) -> dict:
    return {"kind": KINDS[name], "synthetic": True, "schema_version": 1, "source": source, **body}


def business(results: dict) -> dict:
    kpis = {**results["kpi_summary"][0], **results["accounts_receivable"][0]}
    return _envelope(
        "business_metrics",
        "Gold tables built from the 1x synthetic dataset (seed 42)",
        {
            "disclaimer": "Invented data about a fictional health system. Not real results.",
            "kpis": kpis,
            "by_facility": results["denial_rate_by_facility"],
            "by_payer": results["payer_ranking"],
            "denial_reasons": results["denial_reasons"],
            "monthly_trend": results["monthly_trend"],
            "top_procedures": results["top_procedures"],
        },
    )


def data_quality(counts, by_reason, warnings, integrity, finances, events_excluded, rows) -> dict:
    return _envelope(
        "data_quality",
        "Silver and Gold run logs for the 1x synthetic dataset",
        {
            "reconciliation": counts,
            "quarantine_by_reason": by_reason,
            "warnings": warnings,
            "events_excluded_from_gold": events_excluded,
            "gold_rows": rows,
            "integrity": {
                "orphan_keys": sum(integrity["orphan_keys"].values()),
                "grain_violations": sum(integrity["grain_violations"].values()),
                "relationships_checked": len(integrity["orphan_keys"]),
                "unknown_member_rows": integrity["unknown_member_rows"],
                "not_applicable_rows": integrity["not_applicable_rows"],
            },
            "financial_checks": finances,
        },
    )


def engineering(results_folder: Path = RESULTS) -> dict:
    raw = [
        json.loads(p.read_text(encoding="utf-8"))
        for p in sorted(Path(results_folder).glob("*x-*.json"))
    ]
    summary = json.loads((Path(results_folder) / "summary.json").read_text(encoding="utf-8"))
    runs = summary["results"]
    incremental, joins = [], []
    for result in raw:
        test = result.get("incremental_test")
        if test:
            tables = test["compare"]["tables"]
            incremental.append(
                {
                    "scale": result["scale"],
                    "initial_load_seconds": test["initial_load"]["seconds"],
                    "incremental_seconds": test["incremental"]["seconds"],
                    "full_rebuild_seconds": test["full_rebuild"]["seconds"],
                    "results_match": all(t["match"] for t in tables.values()),
                    "source_run": result["source_run"],
                }
            )
        plans = result.get("plans")
        if plans:
            joins.append(
                {
                    "scale": result["scale"],
                    "broadcast_seconds": plans["join_broadcast"]["median_seconds"],
                    "sort_merge_seconds": plans["join_sort_merge"]["median_seconds"],
                    "source_run": result["source_run"],
                }
            )
    return _envelope(
        "engineering_benchmarks",
        "benchmarks/results, measured in CI (Milestone 2B)",
        {
            "environment": {
                "mode": "Spark local mode",
                "nodes": 1,
                "cpus": 4,
                "memory_gb": 16,
                "runner": "GitHub-hosted",
            },
            "runs": runs,
            "incremental_vs_full": sorted(incremental, key=lambda r: r["scale"]),
            "broadcast_join": sorted(joins, key=lambda r: r["scale"]),
            "memory_findings": [
                {
                    "scale": r["scale"],
                    "driver_memory": "1g (default)",
                    "outcome": r["status"],
                    "source_run": r["source_run"],
                }
                for r in runs
                if "MEDNOVA_DRIVER_MEMORY" not in r["settings"]
            ],
            "caveats": [
                "Single machine, not a cluster.",
                "Most timings are single runs; runner machines differ by up to about a third.",
                "Only compare timings taken in the same CI job.",
                "The out-of-memory cause has not been root-caused.",
            ],
        },
    )


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise InvalidDocument(message)


def validate(name: str, document: dict) -> None:
    """Fail loudly if a file is incomplete or internally inconsistent."""
    _require(document.get("kind") == KINDS[name], f"{name}: wrong kind")
    _require(document.get("synthetic") is True, f"{name}: must be marked synthetic")
    if name == "business_metrics":
        kpis = document["kpis"]
        for key in (
            "first_pass_denial_rate",
            "paid_without_correction_rate",
            "net_collection_ratio",
        ):
            _require(0 <= kpis[key] <= 1.05, f"{name}: {key} out of range")
        for section in ("by_facility", "by_payer", "denial_reasons", "monthly_trend"):
            _require(len(document[section]) > 0, f"{name}: {section} is empty")
        for section in ("by_facility", "monthly_trend"):
            _require(
                sum(r["claims"] for r in document[section]) == kpis["claims"],
                f"{name}: {section} claims do not add up",
            )
            _require(
                abs(sum(r["billed"] for r in document[section]) - kpis["billed"]) < 0.01,
                f"{name}: {section} billed does not add up",
            )
    elif name == "data_quality":
        _require(
            all(r["balanced"] for r in document["reconciliation"].values()),
            f"{name}: unbalanced counts",
        )
        _require(document["integrity"]["orphan_keys"] == 0, f"{name}: orphan keys")
        _require(document["integrity"]["grain_violations"] == 0, f"{name}: duplicate grain")
        _require(
            all(r["match"] for r in document["financial_checks"]["totals"].values()),
            f"{name}: financial mismatch",
        )
    else:
        _require(len(document["runs"]) > 0, f"{name}: no runs")
        _require(
            all(r["source_run"].startswith("https://") for r in document["runs"]),
            f"{name}: every measurement needs a source",
        )
        _require(len(document["incremental_vs_full"]) > 0, f"{name}: no incremental results")


def render(document: dict) -> str:
    return json.dumps(document, indent=1, sort_keys=True) + "\n"


def write(out: Path, name: str, document: dict) -> None:
    validate(name, document)
    out.mkdir(parents=True, exist_ok=True)
    (out / f"{name}.json").write_text(render(document), encoding="utf-8", newline="\n")


def main() -> int:
    parser = argparse.ArgumentParser(prog="python -m mednova.dashboard")
    parser.add_argument("--check", action="store_true")
    if parser.parse_args().check:
        for name in KINDS:
            validate(name, json.loads((DATA / f"{name}.json").read_text(encoding="utf-8")))
            print(f"valid: {name}")
    else:
        write(DATA, "engineering_benchmarks", engineering())
        print(f"written to {DATA}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
