"""Orchestrate one run: Bronze, Silver, reconcile, then publish."""

import shutil
from datetime import UTC, datetime
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from mednova.pipeline import bronze, silver
from mednova.pipeline.files import REFERENCE_TABLES, discover
from mednova.pipeline.lock import lake_lock
from mednova.pipeline.reconcile import ReconciliationError, check, require_balanced
from mednova.pipeline.runlog import RunLog

RULE_REFERENCES = {"facilities", "payers", "procedure_codes", "diagnosis_codes"}
PARTITIONS = {"claim": "service_month", "claim_line": "service_month", "claim_event": "event_month"}


def _outcomes(classified: DataFrame, input_count: int) -> dict[str, int]:
    found = {r.outcome: r["count"] for r in classified.groupBy("outcome").count().collect()}
    return {
        "input": input_count,
        **{o: found.get(o, 0) for o in ("accepted", "duplicate", "quarantined")},
    }


def _write(frame: DataFrame, folder: Path, name: str) -> None:
    partition = PARTITIONS.get(name)
    if partition:
        # One shuffle so that each partition folder gets one file instead of many tiny ones.
        frame.repartition(partition).write.partitionBy(partition).parquet(str(folder / name))
    else:
        frame.repartition(1).write.parquet(str(folder / name))


def fingerprint(
    spark: SparkSession, folder: Path, fmt: str = "parquet", ignore: tuple = ()
) -> dict[str, dict]:
    """Row count and order-independent checksum for each table."""
    result = {}
    for table in sorted(p for p in Path(folder).iterdir() if p.is_dir()):
        frame = spark.read.format(fmt).load(str(table))
        columns = sorted(c for c in frame.columns if c not in ignore)
        row = frame.agg(
            F.count(F.lit(1)).alias("rows"),
            F.sum(F.xxhash64(*columns).cast("decimal(38,0)")).alias("checksum"),
        ).first()
        result[table.name] = {"rows": row.rows, "checksum": str(row.checksum)}
    return result


def _build_silver(spark: SparkSession, records: DataFrame, staging: Path) -> dict:
    """Write Silver, quarantine and duplicate tables to staging and return the counts."""
    cache = StorageLevel.MEMORY_AND_DISK
    out, counts = staging / "silver", {}
    quarantine = duplicates = silver.empty_rejected(spark)
    inputs = {r.dataset: r["count"] for r in records.groupBy("dataset").count().collect()}

    codes, reference_counts = {}, {}
    for table, (_, key) in REFERENCE_TABLES.items():
        classified = silver.classify_reference(records, table).persist(cache)
        reference_counts[table] = _outcomes(classified, classified.count())
        _write(silver.silver_reference(classified, table), out, table)
        quarantine = quarantine.unionByName(silver.rejected(classified, table, "quarantined"))
        duplicates = duplicates.unionByName(silver.rejected(classified, table, "duplicate"))
        if table in RULE_REFERENCES:  # never pull large tables such as patients to the driver
            ids = spark.read.parquet(str(out / table)).select(key).collect()
            codes[table] = [r[key] for r in ids]
    counts["reference"] = {
        k: sum(row[k] for row in reference_counts.values())
        for k in ("input", "accepted", "duplicate", "quarantined")
    }

    claim_records, occurrences, csv_lines = silver.normalise_claims(records)
    # persist: this result is reused several times, so do not recompute it for each action.
    classified = silver.classify_claims(
        claim_records, codes["facilities"], codes["payers"]
    ).persist(cache)
    claims = silver.silver_claims(
        classified, codes["procedure_codes"], codes["diagnosis_codes"]
    ).persist(cache)
    _write(claims.drop("lines"), out, "claim")
    _write(silver.silver_lines(claims), out, "claim_line")
    counts["claim"] = _outcomes(
        classified, inputs.get("claims_csv", 0) + inputs.get("claims_json", 0)
    )
    quarantine = quarantine.unionByName(silver.rejected(classified, "claim", "quarantined"))
    duplicates = duplicates.unionByName(silver.rejected(classified, "claim", "duplicate"))

    # Lines: input is counted from the sources, independently of the outcome logic.
    json_lines = (
        silver.parse_json_claims(records)
        .agg(F.sum(F.coalesce(F.size("lines"), F.lit(0))))
        .first()[0]
        or 0
    )
    line_row = (
        silver.line_outcomes(classified, occurrences)
        .agg(*[F.sum(o).alias(o) for o in ("accepted", "duplicate", "quarantined", "orphan")])
        .first()
    )
    counts["claim_line"] = {
        "input": inputs.get("claim_lines_csv", 0) + json_lines,
        **{k: v or 0 for k, v in line_row.asDict().items()},
    }
    orphans = silver.orphan_lines(csv_lines, claim_records).select(
        F.lit("claim_line").alias("dataset"),
        F.concat_ws("|", "facility_code", "claim_number", "claim_version").alias("record_key"),
        F.array(F.lit("DQ-12")).alias("reason_codes"),
        "raw_record",
        "source_file",
        "file_id",
        "ingested_at",
    )
    quarantine = quarantine.unionByName(orphans)

    events = silver.classify_events(records).persist(cache)
    _write(silver.silver_events(events, claims), out, "claim_event")
    counts["claim_event"] = _outcomes(events, inputs.get("events", 0))
    quarantine = quarantine.unionByName(silver.rejected(events, "claim_event", "quarantined"))
    duplicates = duplicates.unionByName(silver.rejected(events, "claim_event", "duplicate"))

    _write(quarantine, staging / "quarantine", "record")
    _write(duplicates, staging / "quarantine", "duplicate")
    return counts


def _check_amounts(spark: SparkSession, folder: Path) -> dict:
    """Header money and line money must agree after all the processing."""
    claim = (
        spark.read.parquet(str(folder / "claim"))
        .agg(F.count(F.lit(1)).alias("claims"), F.sum("total_charge").alias("billed"))
        .first()
    )
    lines = (
        spark.read.parquet(str(folder / "claim_line"))
        .agg(F.sum("charge_amount").alias("billed"))
        .first()
    )
    difference = abs((claim.billed or 0) - (lines.billed or 0))
    if difference > claim.claims * 0.01:
        raise ReconciliationError(f"header and line amounts differ by {difference}")
    return {"claim_billed": str(claim.billed), "line_billed": str(lines.billed)}


def describe(spark: SparkSession, lake: Path) -> dict:
    """What an operator wants to know after a run: why records failed and how data is laid out."""
    rows = (
        spark.read.parquet(str(lake / "quarantine" / "record"))
        .select("dataset", F.explode("reason_codes").alias("reason"))
        .groupBy("dataset", "reason")
        .count()
        .orderBy("dataset", "reason")
        .collect()
    )
    return {
        "quarantine_by_reason": {f"{r.dataset} {r.reason}": r["count"] for r in rows},
        "partitions": {
            table: sorted(p.name for p in (lake / "silver" / table).glob(f"{column}=*"))
            for table, column in PARTITIONS.items()
        },
    }


def _publish(staging: Path, lake: Path) -> None:
    """Swap the new tables in. A failed run never reaches this, so old data stays."""
    for name in ("silver", "quarantine"):
        target, old = lake / name, staging / f"{name}_previous"
        if target.exists():
            target.rename(old)
        (staging / name).rename(target)
    shutil.rmtree(staging)


def run_pipeline(spark: SparkSession, source: Path, lake: Path) -> dict:
    """Full rebuild of Silver from all of Bronze. Only one run per lake at a time."""
    with lake_lock(Path(lake)):
        return _run(spark, source, lake)


def _run(spark: SparkSession, source: Path, lake: Path) -> dict:
    lake = Path(lake)
    run = RunLog(lake)
    run.data["mode"] = "full"
    staging = lake / "_staging" / run.run_id
    try:
        with run.stage("bronze"):
            files = discover(source)  # fails on a wrong header before anything is written
            run.data["bronze"] = bronze.ingest(spark, files, lake, run.run_id, datetime.now(UTC))
            records = bronze.read(spark, lake)
            bronze.verify_counts(records, files)
            run.data["bronze"]["records_total"] = records.count()
        with run.stage("silver"):
            counts = _build_silver(spark, records, staging)
        with run.stage("reconcile"):
            run.data["counts"] = check(counts)
            require_balanced(run.data["counts"])
            run.data["amounts"] = _check_amounts(spark, staging / "silver")
        with run.stage("publish"):
            _publish(staging, lake)
            run.data["fingerprint"] = fingerprint(spark, lake / "silver")
            run.data.update(describe(spark, lake))
    except Exception as error:
        shutil.rmtree(staging, ignore_errors=True)
        run.finish("failed", f"{type(error).__name__}: {error}")
        raise
    finally:
        spark.catalog.clearCache()
    run.finish("succeeded")
    return run.data
