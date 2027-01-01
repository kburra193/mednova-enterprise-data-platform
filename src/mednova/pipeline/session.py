import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

# Environment variable -> Spark setting. Unset variables keep the defaults.
TUNABLE = {
    "MEDNOVA_DRIVER_MEMORY": "spark.driver.memory",
    "MEDNOVA_SHUFFLE_PARTITIONS": "spark.sql.shuffle.partitions",
    "MEDNOVA_AQE": "spark.sql.adaptive.enabled",
    "MEDNOVA_BROADCAST_THRESHOLD": "spark.sql.autoBroadcastJoinThreshold",
    "MEDNOVA_LOCAL_DIR": "spark.local.dir",
}


def get_spark(app: str = "mednova") -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        # 200 is Spark's default and far too many for a few hundred thousand rows.
        .config("spark.sql.shuffle.partitions", "8")
        # Keep partition values as text: a hex file id must never be read as a number.
        .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
    )
    for variable, setting in TUNABLE.items():
        if os.environ.get(variable):
            builder = builder.config(setting, os.environ[variable])
    if os.environ.get("MEDNOVA_EVENTLOG"):
        folder = Path(os.environ["MEDNOVA_EVENTLOG"]).resolve().as_uri()
        builder = (
            builder.config("spark.eventLog.enabled", "true")
            .config("spark.eventLog.rolling.enabled", "false")
            .config("spark.eventLog.compress", "false")
            .config("spark.eventLog.dir", folder)
        )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
