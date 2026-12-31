"""Proves that PySpark and Java work and can read both source layouts.

This is a smoke test, not the Bronze or Silver pipeline (those are Milestone 2).
"""

import csv
import json
import os
import shutil
import sys
from decimal import Decimal

import pytest

pytestmark = pytest.mark.spark

# CI sets REQUIRE_SPARK=1 so a missing Java or PySpark fails loudly instead of skipping.
REQUIRED = os.environ.get("REQUIRE_SPARK") == "1"


@pytest.fixture(scope="module")
def spark():
    if not REQUIRED and not (shutil.which("java") or os.environ.get("JAVA_HOME")):
        pytest.skip("Java not found")
    if not REQUIRED:
        pytest.importorskip("pyspark")
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[2]")
        .appName("mednova-smoke")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    yield session
    session.stop()


def expected_totals(root):
    """The same figures, computed without Spark."""
    totals: dict[str, list] = {}
    rows = []
    for path in root.glob("claims/*/claims.csv"):
        with path.open(encoding="utf-8", newline="") as handle:
            rows += [(r["facility_code"], r["total_charge"]) for r in csv.DictReader(handle)]
    for path in root.glob("claims/*/claims.ndjson"):
        docs = map(json.loads, path.read_text(encoding="utf-8").splitlines())
        rows += [(d["facilityCode"], d["amounts"]["billed"]) for d in docs]
    for facility, amount in rows:
        entry = totals.setdefault(facility, [0, Decimal(0)])
        entry[0] += 1
        entry[1] += Decimal(amount)
    return {name: tuple(value) for name, value in totals.items()}


def test_read_both_layouts_query_and_write_parquet(spark, defective, tmp_path):
    root = defective[0]
    csv_paths = [str(p) for p in sorted(root.glob("claims/*/claims.csv"))]
    json_paths = [str(p) for p in sorted(root.glob("claims/*/claims.ndjson"))]

    from_csv = spark.read.csv(csv_paths, header=True).selectExpr(
        "facility_code", "claim_number", "total_charge"
    )
    from_json = spark.read.json(json_paths).selectExpr(
        "facilityCode AS facility_code", "claimId AS claim_number", "amounts.billed AS total_charge"
    )
    from_csv.unionByName(from_json).createOrReplaceTempView("claims")

    typed = spark.sql("""
        SELECT facility_code, claim_number,
               CAST(total_charge AS DECIMAL(12, 2)) AS total_charge
        FROM claims
    """)
    target = str(tmp_path / "claims_parquet")
    typed.write.partitionBy("facility_code").parquet(target)
    spark.read.parquet(target).createOrReplaceTempView("claims_parquet")

    result = spark.sql("""
        SELECT facility_code, COUNT(*) AS records, SUM(total_charge) AS billed
        FROM claims_parquet
        GROUP BY facility_code
    """).collect()

    actual = {row.facility_code: (row.records, row.billed) for row in result}
    assert actual == expected_totals(root)

    java = spark.sparkContext._jvm.java.lang.System.getProperty("java.version")
    print(
        f"\n::notice title=Spark smoke::Spark {spark.version}, Java {java}, "
        f"{sum(r.records for r in result)} records reconciled"
    )
