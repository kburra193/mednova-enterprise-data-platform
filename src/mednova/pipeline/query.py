"""Run the example Spark SQL in sql/silver_examples.sql against the Silver tables."""

import argparse
from pathlib import Path

SQL_FILE = Path("sql/silver_examples.sql")


def load_queries(path: Path = SQL_FILE) -> dict[str, str]:
    """Each query starts with a line `-- name: something`."""
    queries = {}
    for block in Path(path).read_text(encoding="utf-8").split("-- name:")[1:]:
        name, _, body = block.partition("\n")
        queries[name.strip()] = body.strip().rstrip(";")
    return queries


def register_views(spark, lake: Path) -> None:
    for folder in ("silver", "quarantine"):
        for table in (Path(lake) / folder).iterdir():
            if table.is_dir():
                name = table.name if folder == "silver" else f"quarantine_{table.name}"
                spark.read.parquet(str(table)).createOrReplaceTempView(name)


def main() -> None:
    parser = argparse.ArgumentParser(prog="python -m mednova.pipeline.query")
    parser.add_argument("--lake", type=Path, default=Path("lake"))
    parser.add_argument("--sql", type=Path, default=SQL_FILE)
    args = parser.parse_args()
    from mednova.pipeline.session import get_spark

    spark = get_spark()
    register_views(spark, args.lake)
    for name, query in load_queries(args.sql).items():
        print(f"\n=== {name}")
        spark.sql(query).show(12, truncate=False)


if __name__ == "__main__":
    main()
