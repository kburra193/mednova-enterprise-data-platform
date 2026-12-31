"""Test harness: compare pipeline results with the generator's defect manifest.

The pipeline itself never reads the manifest.
"""

import argparse
import csv
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BLOCKING = {"DQ-01", "DQ-02", "DQ-03", "DQ-05", "DQ-06", "DQ-07"}


def compare(spark: SparkSession, source: Path, lake: Path) -> dict[str, tuple[int, int, int]]:
    """Return check name -> (expected, missed, unexpected)."""
    with (Path(source) / "manifest" / "defects.csv").open(encoding="utf-8", newline="") as handle:
        manifest = list(csv.DictReader(handle))

    def key(row) -> str:
        return f"{row['facility_code']}|{row['claim_number']}|{row['claim_version']}"

    def claims_in(table: str):
        frame = spark.read.parquet(str(Path(lake) / "quarantine" / table))
        return frame.where(F.col("dataset") == "claim")

    silver = spark.read.parquet(str(Path(lake) / "silver" / "claim"))

    def flagged(column: str) -> set[str]:
        return {key(r.asDict()) for r in silver.where(column).collect()}

    checks = {
        "quarantined": (
            {
                (key(m), m["rule_id"])
                for m in manifest
                if m["rule_id"] in BLOCKING and m["defect_type"] != "exact_duplicate"
            },
            {
                (r.record_key, r.code)
                for r in claims_in("record")
                .select("record_key", F.explode("reason_codes").alias("code"))
                .collect()
            },
        ),
        "duplicates": (
            {key(m) for m in manifest if m["defect_type"] == "exact_duplicate"},
            {r.record_key for r in claims_in("duplicate").select("record_key").collect()},
        ),
        "unknown_code_flags": (
            {key(m) for m in manifest if m["rule_id"] == "DQ-04"},
            flagged("has_unknown_code"),
        ),
        "paid_over_allowed_flags": (
            {key(m) for m in manifest if m["rule_id"] == "DQ-09"},
            flagged("paid_exceeds_allowed"),
        ),
    }
    return {
        name: (len(want), len(want - got), len(got - want)) for name, (want, got) in checks.items()
    }


def main() -> int:
    parser = argparse.ArgumentParser(prog="python -m mednova.pipeline.verify")
    parser.add_argument("--input", type=Path, default=Path("data/raw"))
    parser.add_argument("--lake", type=Path, default=Path("lake"))
    args = parser.parse_args()
    from mednova.pipeline.session import get_spark

    results = compare(get_spark(), args.input, args.lake)
    for name, (expected, missed, unexpected) in results.items():
        print(f"{name:>24}: expected={expected} missed={missed} unexpected={unexpected}")
    return 1 if any(missed or extra for _, missed, extra in results.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
