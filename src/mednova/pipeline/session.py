import os
import sys

from pyspark.sql import SparkSession


def get_spark(app: str = "mednova") -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName(app)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # 200 is Spark's default and far too many for a few hundred thousand rows.
        .config("spark.sql.shuffle.partitions", "8")
        # Keep partition values as text: a hex file id must never be read as a number.
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark
