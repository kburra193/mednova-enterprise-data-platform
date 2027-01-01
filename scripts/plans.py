"""Inspect physical plans and time equivalent queries, against one finished lake.

Each pair returns the same rows; only the execution strategy differs.
"""

import json
import re
import statistics
import sys
import time
from pathlib import Path

from mednova.pipeline import bronze, silver
from mednova.pipeline.query import register_views
from mednova.pipeline.session import get_spark

OPERATORS = [
    "Exchange",
    "BroadcastExchange",
    "BroadcastHashJoin",
    "SortMergeJoin",
    "Window",
    "AdaptiveSparkPlan",
]
JOIN = """SELECT p.payer_name, COUNT(*) AS claims, SUM(c.total_charge) AS billed
          FROM claim c JOIN payers p ON p.payer_id = c.payer_id GROUP BY p.payer_name"""
PRUNED = "SELECT COUNT(*), SUM(total_charge) FROM claim WHERE service_month = '2026-12'"
UNPRUNED = (
    "SELECT COUNT(*), SUM(total_charge) FROM claim "
    "WHERE service_date BETWEEN DATE'2026-12-01' AND DATE'2026-12-31'"
)


def plan(frame) -> str:
    return frame._jdf.queryExecution().executedPlan().toString()


def operators(text: str) -> dict:
    names = re.findall(r"^[\s:+\-*()\d]*([A-Za-z]+)", text, flags=re.MULTILINE)
    return {name: names.count(name) for name in OPERATORS if name in names}


def measure(spark, sql: str) -> dict:
    spark.sql(sql).collect()  # warm up
    times = []
    for _ in range(5):
        start = time.perf_counter()
        rows = spark.sql(sql).collect()
        times.append(time.perf_counter() - start)
    frame = spark.sql(sql)
    text = plan(frame)
    pruned = re.search(r"PartitionFilters: \[([^\]]*)\]", text)
    return {
        "median_seconds": round(statistics.median(times), 3),
        "min_seconds": round(min(times), 3),
        "max_seconds": round(max(times), 3),
        "rows": len(rows),
        "operators": operators(text),
        "partition_filters": pruned.group(1)[:120] if pruned else None,
    }


def main(lake: str) -> None:
    spark = get_spark()
    register_views(spark, Path(lake))
    default = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    result = {"join_broadcast": measure(spark, JOIN)}
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    result["join_sort_merge"] = measure(spark, JOIN)
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", default)
    result["filter_on_partition_column"] = measure(spark, PRUNED)
    result["filter_on_other_column"] = measure(spark, UNPRUNED)

    records, _, _ = silver.normalise_claims(bronze.read(spark, Path(lake)))
    classified = silver.classify_claims(records, ["HSP01"], ["SYN-PAY-01"])
    text = plan(classified)
    result["classify_claims_plan"] = operators(text)
    Path("bench_out").mkdir(exist_ok=True)
    Path("bench_out/classify_plan.txt").write_text(text)
    print("PLANS " + json.dumps(result))


if __name__ == "__main__":
    main(sys.argv[1])
