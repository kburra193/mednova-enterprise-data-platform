"""Build the Gold star schema from Silver, check it, and publish it only if it is sound.

python -m mednova.pipeline.gold --lake lake
"""

import argparse
import logging
import shutil
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import SparkSession

from mednova.pipeline.lock import lake_lock
from mednova.pipeline.query import load_queries
from mednova.pipeline.runlog import RunLog

MODEL = Path("sql/gold/model.sql")
ANALYTICS = Path("sql/gold_analytics.sql")

# fact table -> {key column: (dimension, dimension key)}
RELATIONSHIPS = {
    "fact_claim": {
        "facility_sk": ("dim_facility", "facility_sk"),
        "payer_sk": ("dim_payer", "payer_sk"),
        "provider_sk": ("dim_provider", "provider_sk"),
        "patient_sk": ("dim_patient", "patient_sk"),
        "diagnosis_sk": ("dim_diagnosis", "diagnosis_sk"),
        "denial_reason_sk": ("dim_denial_reason", "denial_reason_sk"),
        "status_sk": ("dim_claim_status", "status_sk"),
        "service_date_sk": ("dim_date", "date_sk"),
        "submitted_date_sk": ("dim_date", "date_sk"),
        "paid_date_sk": ("dim_date", "date_sk"),
    },
    "fact_claim_line": {
        "claim_sk": ("fact_claim", "claim_sk"),
        "procedure_sk": ("dim_procedure", "procedure_sk"),
        "service_date_sk": ("dim_date", "date_sk"),
    },
    "fact_claim_event": {
        "claim_sk": ("fact_claim", "claim_sk"),
        "status_sk": ("dim_claim_status", "status_sk"),
        "event_date_sk": ("dim_date", "date_sk"),
    },
}
GRAIN = {
    "dim_facility": ["facility_sk"],
    "dim_payer": ["payer_sk"],
    "dim_provider": ["provider_sk"],
    "dim_patient": ["patient_sk"],
    "dim_procedure": ["procedure_sk"],
    "dim_diagnosis": ["diagnosis_sk"],
    "dim_denial_reason": ["denial_reason_sk"],
    "dim_claim_status": ["status_sk"],
    "dim_date": ["date_sk"],
    "fact_claim": ["claim_sk"],
    "fact_claim_line": ["claim_sk", "line_number"],
    "fact_claim_event": ["event_id"],
}


class GoldCheckError(RuntimeError):
    pass


def _scalar(spark: SparkSession, sql: str):
    return spark.sql(sql).first()[0]


def check_integrity(spark: SparkSession) -> dict:
    """Every key resolves, and every table has one row per its declared grain."""
    orphans, unknown, not_applicable, duplicates = {}, {}, {}, {}
    for fact, keys in RELATIONSHIPS.items():
        for column, (dimension, key) in keys.items():
            orphans[f"{fact}.{column}"] = _scalar(
                spark,
                f"""
                SELECT COUNT(*) FROM {fact} f LEFT ANTI JOIN {dimension} d
                ON f.{column} = d.{key}""",
            )
            for member, found in ((-1, unknown), (-2, not_applicable)):
                count = _scalar(spark, f"SELECT COUNT(*) FROM {fact} WHERE {column} = {member}")
                if count:
                    found[f"{fact}.{column}"] = count
    for table, columns in GRAIN.items():
        duplicates[table] = _scalar(
            spark,
            f"""
            SELECT COUNT(*) FROM (SELECT 1 FROM {table}
            GROUP BY {", ".join(columns)} HAVING COUNT(*) > 1)""",
        )
    return {
        "orphan_keys": orphans,
        "unknown_member_rows": unknown,
        "not_applicable_rows": not_applicable,
        "grain_violations": duplicates,
    }


def check_finances(spark: SparkSession) -> dict:
    """Each entry is a pair of totals that must be exactly equal."""

    def total(sql: str) -> str:
        return str(_scalar(spark, sql))

    billed = total("SELECT SUM(billed_amount) FROM fact_claim")
    pairs = {
        "billed: silver latest claims vs fact_claim": (
            total("SELECT SUM(total_charge) FROM claim WHERE is_latest_version"),
            billed,
        ),
        "billed: fact_claim vs fact_claim_line": (
            billed,
            total("SELECT SUM(line_charge_amount) FROM fact_claim_line"),
        ),
        "billed vs paid + patient + contractual + denied + pending": (
            billed,
            total("""SELECT SUM(paid_amount + patient_responsibility_amount
                + contractual_adjustment_amount + denied_amount + pending_amount)
                FROM fact_claim"""),
        ),
        "paid: silver latest claims vs fact_claim": (
            total("SELECT SUM(paid_amount) FROM claim WHERE is_latest_version"),
            total("SELECT SUM(paid_amount) FROM fact_claim"),
        ),
        "billed: fact_claim vs monthly aggregate": (
            billed,
            total("SELECT SUM(billed_amount) FROM agg_revenue_cycle_monthly"),
        ),
        "claims: silver distinct claims vs fact_claim": (
            total("SELECT COUNT(DISTINCT facility_code, claim_number) FROM claim"),
            total("SELECT COUNT(*) FROM fact_claim"),
        ),
    }
    claim_level = _scalar(
        spark,
        """
        SELECT COUNT(*) FROM fact_claim c
        LEFT JOIN (SELECT claim_sk, SUM(line_charge_amount) AS lines
                   FROM fact_claim_line GROUP BY claim_sk) l USING (claim_sk)
        WHERE l.lines IS NULL OR abs(c.billed_amount - l.lines) > 0.01""",
    )
    return {
        "totals": {
            name: {"left": a, "right": b, "match": a == b} for name, (a, b) in pairs.items()
        },
        "claims_where_header_differs_from_lines": claim_level,
    }


def failures(integrity: dict, finances: dict) -> list[str]:
    found = [f"orphan keys in {k}" for k, v in integrity["orphan_keys"].items() if v]
    found += [f"duplicate grain in {k}" for k, v in integrity["grain_violations"].items() if v]
    found += [name for name, row in finances["totals"].items() if not row["match"]]
    if finances["claims_where_header_differs_from_lines"]:
        found.append("claim header and line amounts differ")
    return found


def register_silver(spark: SparkSession, lake: Path) -> None:
    for table in (Path(lake) / "silver").iterdir():
        if table.is_dir():
            spark.read.parquet(str(table)).createOrReplaceTempView(table.name)


def register_gold(spark: SparkSession, lake: Path) -> None:
    for table in (Path(lake) / "gold").iterdir():
        if table.is_dir():
            spark.read.parquet(str(table)).createOrReplaceTempView(table.name)


def build_gold(spark: SparkSession, lake: Path) -> dict:
    lake = Path(lake)
    with lake_lock(lake):
        run = RunLog(lake)
        run.data["mode"] = "gold"
        staging = lake / "_staging" / run.run_id
        try:
            with run.stage("build"):
                register_silver(spark, lake)
                rows = {}
                for name, sql in load_queries(MODEL).items():
                    frame = spark.sql(sql).persist(StorageLevel.MEMORY_AND_DISK)
                    frame.coalesce(4).write.parquet(str(staging / name))
                    # Later tables query the written result, not the plan that produced it.
                    spark.read.parquet(str(staging / name)).createOrReplaceTempView(name)
                    rows[name] = frame.count()
                    frame.unpersist()
                run.data["rows"] = rows
                run.data["events_excluded"] = _scalar(
                    spark, "SELECT COUNT(*) FROM claim_event WHERE NOT has_valid_claim"
                )
            with run.stage("checks"):
                run.data["integrity"] = check_integrity(spark)
                run.data["finances"] = check_finances(spark)
                broken = failures(run.data["integrity"], run.data["finances"])
                if broken:
                    raise GoldCheckError("; ".join(broken))
            with run.stage("publish"):
                target, old = lake / "gold", staging.with_name(f"{run.run_id}-previous")
                if target.exists():
                    target.rename(old)
                staging.rename(target)
                shutil.rmtree(old, ignore_errors=True)
        except Exception as error:
            shutil.rmtree(staging, ignore_errors=True)
            run.finish("failed", f"{type(error).__name__}: {error}")
            raise
        finally:
            spark.catalog.clearCache()
        run.finish("succeeded")
        return run.data


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m mednova.pipeline.gold")
    parser.add_argument("--lake", type=Path, default=Path("lake"))
    parser.add_argument("--queries", action="store_true", help="also run the analytics SQL")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    from mednova.pipeline.session import get_spark

    spark = get_spark()
    result = build_gold(spark, args.lake)
    print(result["rows"])
    if args.queries:
        register_gold(spark, args.lake)
        for name, sql in load_queries(ANALYTICS).items():
            print(f"\n=== {name}")
            spark.sql(sql).show(12, truncate=False)


if __name__ == "__main__":
    main()
