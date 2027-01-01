"""Export dashboard JSON from Gold and the Silver run log.

python -m mednova.pipeline.export --lake lake --out dashboard/public/data
"""

import argparse
import json
from decimal import Decimal
from pathlib import Path

from pyspark.sql import SparkSession

from mednova import dashboard
from mednova.pipeline.gold import ANALYTICS, register_gold
from mednova.pipeline.query import load_queries


def _plain(value):
    return float(value) if isinstance(value, Decimal) else value


def _rows(spark: SparkSession, sql: str) -> list[dict]:
    return [{k: _plain(v) for k, v in row.asDict().items()} for row in spark.sql(sql).collect()]


def _latest(lake: Path, mode: str) -> dict:
    runs = [json.loads(p.read_text(encoding="utf-8")) for p in (lake / "_runs").glob("*.json")]
    matching = [r for r in runs if r.get("mode") == mode and r["status"] == "succeeded"]
    return max(matching, key=lambda r: r["started_at"])


def export(spark: SparkSession, lake: Path, out: Path) -> dict[str, dict]:
    lake = Path(lake)
    register_gold(spark, lake)
    queries = load_queries(ANALYTICS)
    results = {name: _rows(spark, sql) for name, sql in queries.items()}
    silver_run, gold_run = _latest(lake, "full"), _latest(lake, "gold")
    warnings = _rows(
        spark,
        """
        SELECT COUNT_IF(paid_exceeds_allowed) AS paid_exceeds_allowed,
               COUNT_IF(has_newer_quarantined_version) AS newer_version_quarantined
        FROM fact_claim""",
    )[0]

    business = dashboard.business(results)
    quality = dashboard.data_quality(
        silver_run["counts"],
        silver_run["quarantine_by_reason"],
        warnings,
        gold_run["integrity"],
        gold_run["finances"],
        gold_run["events_excluded"],
        gold_run["rows"],
    )
    documents = {"business_metrics": business, "data_quality": quality}
    for name, document in documents.items():
        dashboard.write(Path(out), name, document)
    return documents


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m mednova.pipeline.export")
    parser.add_argument("--lake", type=Path, default=Path("lake"))
    parser.add_argument("--out", type=Path, default=Path("dashboard/public/data"))
    args = parser.parse_args()
    from mednova.pipeline.session import get_spark

    export(get_spark(), args.lake, args.out)
    print(f"written to {args.out}")


if __name__ == "__main__":
    main()
