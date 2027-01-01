"""Incremental Silver on Delta Lake: reprocess only the claims a delivery touches.

    python -m mednova.pipeline.incremental --input data/raw --lake lake_delta

1. Append new files to a Bronze table; append their parsed records to a ledger.
2. The "affected" claim numbers are those mentioned by files not yet processed.
3. Re-run the same classification rules over every ledger record for those claims.
4. MERGE the result into Silver: update, insert, and delete rows that are no longer valid.
5. Mark the files processed, last of all.

Each Delta commit is atomic for ONE table. There is no transaction across tables. A run that
fails part way leaves its files unprocessed, so the next run repeats the same work, and the
merges give the same result the second time.

Assumption: a CSV claim header and its lines arrive in the same delivery.
"""

import argparse
import json
import logging
from datetime import UTC, datetime
from pathlib import Path

from delta.tables import DeltaTable
from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from mednova.pipeline import bronze, silver
from mednova.pipeline.files import REFERENCE_TABLES, discover
from mednova.pipeline.lock import lake_lock
from mednova.pipeline.reconcile import check, require_balanced
from mednova.pipeline.runlog import RunLog

CLAIM_KEY = ["facility_code", "claim_number", "claim_version"]
# Changing any of these can change the verdict on old claims, so everything is reprocessed.
RULE_REFERENCES = {"facilities", "payers", "procedure_codes", "diagnosis_codes"}


def _exists(spark: SparkSession, path: Path) -> bool:
    return DeltaTable.isDeltaTable(spark, str(path))


def _read(spark: SparkSession, path: Path) -> DataFrame:
    return spark.read.format("delta").load(str(path))


def _semi(frame: DataFrame, keys: DataFrame, column: str) -> DataFrame:
    """Rows of `frame` whose column appears in `keys`, treating null as a value."""
    wanted = keys.select(F.col(column).alias("wanted"))
    return frame.join(wanted, F.col(column).eqNullSafe(F.col("wanted")), "left_semi")


def _replace_files(spark: SparkSession, frame: DataFrame, path: Path, pending: list[str]) -> None:
    """Append rows for new files; first remove any left behind by a failed earlier attempt."""
    if _exists(spark, path):
        DeltaTable.forPath(spark, str(path)).delete(F.col("file_id").isin(pending))
    frame.write.format("delta").mode("append").save(str(path))


def _metrics(spark: SparkSession, path: Path) -> dict:
    row = DeltaTable.forPath(spark, str(path)).history(1).first()
    wanted = (
        "numTargetRowsInserted",
        "numTargetRowsUpdated",
        "numTargetRowsDeleted",
        "numTargetFilesAdded",
        "numTargetFilesRemoved",
        "numOutputRows",
    )
    return {k: int(v) for k, v in row.operationMetrics.items() if k in wanted}


def merge(
    spark: SparkSession,
    new: DataFrame,
    path: Path,
    keys: list[str],
    scope: DataFrame,
    scope_column: str,
    partition: str,
) -> dict:
    """Make the rows in `scope` look exactly like `new`, in one atomic commit."""
    if not _exists(spark, path):
        new.repartition(partition).write.format("delta").partitionBy(partition).save(str(path))
        return _metrics(spark, path)

    existing = _semi(_read(spark, path), scope, scope_column)
    # Rows that exist now but are no longer produced (for example, now quarantined).
    dead = existing.join(new.select(*keys), keys, "left_anti").withColumn("_delete", F.lit(True))
    changes = (
        new.withColumn("_delete", F.lit(False))
        .unionByName(dead)
        .persist(StorageLevel.MEMORY_AND_DISK)
    )
    # Naming the partitions that can match lets Delta skip the others entirely.
    touched = {
        r[0]
        for r in changes.select(partition).union(existing.select(partition)).distinct().collect()
    }
    months = ", ".join(f"'{m}'" for m in sorted(m for m in touched if m))
    pruning = f"t.{partition} IN ({months}) OR t.{partition} IS NULL" if months else "true"
    match = " AND ".join(f"t.{k} <=> s.{k}" for k in keys) + f" AND ({pruning})"
    differs = " OR ".join(f"NOT (t.{c} <=> s.{c})" for c in new.columns if c not in keys)
    values = {c: f"s.{c}" for c in new.columns}
    (
        DeltaTable.forPath(spark, str(path))
        .alias("t")
        .merge(changes.alias("s"), match)
        .whenMatchedDelete("s._delete")
        .whenMatchedUpdate(f"NOT s._delete AND ({differs})", values)
        .whenNotMatchedInsert("NOT s._delete", values)
        .execute()
    )
    changes.unpersist()
    return _metrics(spark, path)


def _rejected_table(
    spark: SparkSession,
    rows: DataFrame,
    path: Path,
    dataset: str,
    scope: DataFrame,
    pending: list[str],
) -> None:
    """Replace the audit rows for the affected records. Two commits: delete, then append."""
    rows = rows.withColumn("claim_number", F.split("record_key", r"\|").getItem(1))
    if _exists(spark, path):
        stale = _semi(_read(spark, path).where(F.col("dataset") == dataset), scope, "record_key")
        stale = stale.select("record_key").distinct()
        DeltaTable.forPath(spark, str(path)).alias("t").merge(
            stale.alias("s"), f"t.dataset = '{dataset}' AND t.record_key = s.record_key"
        ).whenMatchedDelete().execute()
        DeltaTable.forPath(spark, str(path)).delete(
            (F.col("dataset") == dataset) & F.col("file_id").isin(pending)
        )
    rows.write.format("delta").mode("append").save(str(path))


def _apply(spark: SparkSession, source: Path, lake: Path, run: RunLog) -> None:
    tables = {
        name: lake / "delta" / name
        for name in ("bronze", "ledger_claims", "ledger_events", "processed")
    }
    out = lake / "silver"
    with run.stage("bronze"):
        files = discover(source)
        stored = set()
        if _exists(spark, tables["bronze"]):
            stored = {
                r[0] for r in _read(spark, tables["bronze"]).select("file_id").distinct().collect()
            }
        new_files = [f for f in files if f.file_id not in stored]
        if new_files:
            at = datetime.now(UTC)
            frames = [
                bronze.frame(spark, f, run.run_id, at).withColumn("file_id", F.lit(f.file_id))
                for f in new_files
            ]
            union = frames[0]
            for frame in frames[1:]:
                union = union.unionByName(frame)
            union.write.format("delta").mode("append").partitionBy("dataset").save(
                str(tables["bronze"])
            )
        everything = _read(spark, tables["bronze"])
        done = set()
        if _exists(spark, tables["processed"]):
            done = {r[0] for r in _read(spark, tables["processed"]).collect()}
        pending_rows = everything.select("file_id", "dataset").distinct().collect()
        pending = sorted({r.file_id for r in pending_rows if r.file_id not in done})
        datasets = {r.dataset for r in pending_rows if r.file_id not in done}
        run.data["bronze"] = {"files_new": len(new_files), "files_pending": len(pending)}
    if not pending:
        run.data["note"] = "nothing to process"
        return

    delta_rows = everything.where(F.col("file_id").isin(pending))
    full = not done or bool(datasets & RULE_REFERENCES)
    run.data["reprocessed"] = "everything" if full else "affected claims only"

    with run.stage("reference"):
        codes = {}
        for table, (_, key) in REFERENCE_TABLES.items():
            if table in datasets or not _exists(spark, out / table):
                classified = silver.classify_reference(everything, table)
                silver.silver_reference(classified, table).coalesce(1).write.format("delta").mode(
                    "overwrite"
                ).save(str(out / table))
            if table in RULE_REFERENCES:
                codes[table] = [r[0] for r in _read(spark, out / table).select(key).collect()]

    with run.stage("ledger"):
        records, _, csv_lines = silver.normalise_claims(delta_rows)
        records = records.persist(StorageLevel.MEMORY_AND_DISK)
        _replace_files(spark, records, tables["ledger_claims"], pending)
        events = (
            delta_rows.where(F.col("dataset") == "events")
            .withColumn("j", F.from_json("raw_record", "event_id STRING, claim_number STRING"))
            .select("*", "j.event_id", "j.claim_number")
            .drop("j")
        )
        _replace_files(spark, events, tables["ledger_events"], pending)
        new_events = _read(spark, tables["ledger_events"]).where(F.col("file_id").isin(pending))
        ledger = _read(spark, tables["ledger_claims"])
        affected = (
            (ledger if full else records)
            .select("claim_number")
            .distinct()
            .persist(StorageLevel.MEMORY_AND_DISK)
        )
        run.data["affected_claim_numbers"] = affected.count()

    with run.stage("claims"):
        history = ledger if full else _semi(ledger, affected, "claim_number")
        # A resent CSV header shares the lines of every delivery of the same claim.
        same_key = Window.partitionBy(*CLAIM_KEY)
        complete = (
            F.col("facility_code").isNotNull()
            & F.col("claim_number").isNotNull()
            & F.col("claim_version").isNotNull()
        )
        shared = F.array_sort(F.array_distinct(F.flatten(F.collect_list("lines").over(same_key))))
        is_csv = ~F.col("source_file").endswith(".ndjson")
        history = history.withColumn(
            "lines",
            F.when(is_csv & complete & (F.size(shared) > 0), shared).otherwise(F.col("lines")),
        )
        classified = silver.classify_claims(history, codes["facilities"], codes["payers"]).persist(
            StorageLevel.MEMORY_AND_DISK
        )
        found = {r.outcome: r["count"] for r in classified.groupBy("outcome").count().collect()}
        run.data["counts"] = check(
            {
                "claim": {
                    "input": history.count(),
                    **{o: found.get(o, 0) for o in ("accepted", "duplicate", "quarantined")},
                }
            }
        )
        require_balanced(run.data["counts"])
        claims = silver.silver_claims(
            classified, codes["procedure_codes"], codes["diagnosis_codes"]
        ).persist(StorageLevel.MEMORY_AND_DISK)
        run.data["merge"] = {
            "claim": merge(
                spark,
                claims.drop("lines"),
                out / "claim",
                CLAIM_KEY,
                affected,
                "claim_number",
                "service_month",
            )
        }

    with run.stage("claim_lines"):
        run.data["merge"]["claim_line"] = merge(
            spark,
            silver.silver_lines(claims),
            out / "claim_line",
            [*CLAIM_KEY, "line_number"],
            affected,
            "claim_number",
            "service_month",
        )
        keys = classified.select("record_key").distinct()
        for outcome, name in (("quarantined", "record"), ("duplicate", "duplicate")):
            _rejected_table(
                spark,
                silver.rejected(classified, "claim", outcome),
                lake / "quarantine" / name,
                "claim",
                keys,
                pending,
            )
        orphans = silver.orphan_lines(csv_lines, records).select(
            F.lit("claim_line").alias("dataset"),
            F.concat_ws("|", *CLAIM_KEY).alias("record_key"),
            F.array(F.lit("DQ-12")).alias("reason_codes"),
            "raw_record",
            "source_file",
            "file_id",
            "ingested_at",
        )
        _rejected_table(
            spark,
            orphans,
            lake / "quarantine" / "record",
            "claim_line",
            orphans.select("record_key"),
            pending,
        )

    with run.stage("events"):
        event_ledger = _read(spark, tables["ledger_events"])
        if full:
            event_history = event_ledger
            ids = event_ledger.select("event_id").distinct()
        else:
            ids = (
                _semi(event_ledger, affected, "claim_number")
                .select("event_id")
                .union(new_events.select("event_id"))
                .distinct()
            )
            event_history = _semi(event_ledger, ids, "event_id")
        classified_events = silver.classify_events(event_history).persist(
            StorageLevel.MEMORY_AND_DISK
        )
        silver_events = silver.silver_events(
            classified_events, _read(spark, out / "claim").select(*CLAIM_KEY)
        )
        run.data["merge"]["claim_event"] = merge(
            spark, silver_events, out / "claim_event", ["event_id"], ids, "event_id", "event_month"
        )
        keys = classified_events.select("record_key").distinct()
        for outcome, name in (("quarantined", "record"), ("duplicate", "duplicate")):
            _rejected_table(
                spark,
                silver.rejected(classified_events, "claim_event", outcome),
                lake / "quarantine" / name,
                "claim_event",
                keys,
                pending,
            )

    # Last: until this commit succeeds, the next run repeats the work above.
    spark.createDataFrame([(f,) for f in pending], "file_id string").write.format("delta").mode(
        "append"
    ).save(str(tables["processed"]))


def apply(spark: SparkSession, source: Path, lake: Path) -> dict:
    lake = Path(lake)
    with lake_lock(lake):
        run = RunLog(lake)
        run.data["mode"] = "incremental"
        try:
            _apply(spark, Path(source), lake, run)
        except Exception as error:
            run.finish("failed", f"{type(error).__name__}: {error}")
            raise
        finally:
            spark.catalog.clearCache()
        run.finish("succeeded")
        return run.data


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m mednova.pipeline.incremental")
    parser.add_argument("--input", type=Path, default=Path("data/raw"))
    parser.add_argument("--lake", type=Path, default=Path("lake_delta"))
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    from mednova.pipeline.session import get_spark

    result = apply(get_spark(delta=True), args.input, args.lake)
    print(json.dumps(result, indent=2, default=str))


if __name__ == "__main__":
    main()
