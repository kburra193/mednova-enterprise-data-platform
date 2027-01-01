"""Bronze: keep each source record exactly as received, plus where and when it came from."""

from datetime import datetime
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from mednova.pipeline.files import SourceFile


def frame(spark: SparkSession, source: SourceFile, run_id: str, ingested_at: datetime) -> DataFrame:
    """One source file as Bronze rows. Reading as text keeps even a malformed line."""
    rows = spark.read.text(str(source.path))
    if source.header:
        rows = rows.where(F.col("value") != source.header)
    return rows.select(
        F.col("value").alias("raw_record"),
        F.lit(source.dataset).alias("dataset"),
        F.lit(source.facility).alias("source_facility"),
        F.lit(source.relative).alias("source_file"),
        F.lit(source.sha256).alias("source_sha256"),
        F.lit(run_id).alias("ingest_run_id"),
        F.lit(ingested_at).alias("ingested_at"),
    )


def ingest(
    spark: SparkSession,
    files: list[SourceFile],
    lake: Path,
    run_id: str,
    ingested_at: datetime,
) -> dict:
    """Append files not seen before. A file already stored is skipped, never rewritten."""
    result = {"files_new": 0, "files_skipped": 0}
    for source in files:
        target = Path(lake) / "bronze" / "records" / f"file_id={source.file_id}"
        # Spark writes _SUCCESS only when a write finishes, so a half-written folder is redone.
        if (target / "_SUCCESS").exists():
            result["files_skipped"] += 1
            continue
        frame(spark, source, run_id, ingested_at).write.mode("overwrite").parquet(str(target))
        result["files_new"] += 1
    return result


def read(spark: SparkSession, lake: Path) -> DataFrame:
    return spark.read.parquet(str(Path(lake) / "bronze" / "records"))


def verify_counts(bronze: DataFrame, files: list[SourceFile]) -> None:
    """Every record in every delivered file must be in Bronze."""
    stored = {row.file_id: row["count"] for row in bronze.groupBy("file_id").count().collect()}
    for source in files:
        expected, actual = source.record_count(), stored.get(source.file_id, 0)
        if expected != actual:
            raise RuntimeError(f"{source.relative}: file has {expected}, Bronze has {actual}")
