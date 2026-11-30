"""
utils/spark_session.py
----------------------
One place to build a Delta-enabled SparkSession and to read Silver tables.

configure_spark_with_delta_pip() adds the Delta Lake jars that match the
installed delta-spark package (downloaded once from Maven into ~/.ivy2).
"""

import os
import sys

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession

# Bookkeeping columns kept in Silver for incremental merges. Gold jobs never
# need them, so read_silver() drops them.
SILVER_METADATA_COLUMNS = ("_source_file", "_snapshot_ts")


def delta_builder(app_name: str, master: str | None = None) -> SparkSession.Builder:
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
    )
    if master:
        builder = builder.master(master)
    return builder


def get_spark(app_name: str, master: str | None = None, extra_conf: dict | None = None) -> SparkSession:
    # Spark workers must run the same Python minor version as the driver.
    # Pin both to the interpreter running this job, so a machine-wide
    # PYSPARK_PYTHON pointing at another Python version can't break it.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    builder = delta_builder(app_name, master)
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    return configure_spark_with_delta_pip(builder).getOrCreate()


def read_silver(spark: SparkSession, path: str) -> DataFrame:
    """Read a Silver Delta table without its incremental bookkeeping columns."""
    df = spark.read.format("delta").load(path)
    return df.drop(*[c for c in SILVER_METADATA_COLUMNS if c in df.columns])
