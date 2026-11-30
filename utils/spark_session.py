"""
utils/spark_session.py
----------------------
One place to build a Delta-enabled SparkSession and to read Silver tables.

The Delta Lake jars are downloaded from Maven into the local Ivy cache on the
first run (configure_spark_with_delta_pip); after that they are loaded
straight from the cache.
"""

import glob
import os
import sys
from importlib.metadata import version

from delta import configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession

# Jars Delta needs at runtime, as file-name patterns in the Ivy cache.
# {v} is the installed delta-spark version.
DELTA_RUNTIME_JARS = [
    "io.delta_delta-spark_*-{v}.jar",
    "io.delta_delta-storage-{v}.jar",
    "io.delta_delta-kernel-api-{v}.jar",
    "io.delta_delta-kernel-defaults-{v}.jar",
    "io.delta_delta-kernel-unitycatalog-{v}.jar",
    "io.unitycatalog_unitycatalog-client-*.jar",
    "com.fasterxml.jackson.datatype_jackson-datatype-jdk8-*.jar",
]
IVY_JAR_DIRS = [
    os.path.join(os.path.expanduser("~"), ".ivy2.5.2", "jars"),
    os.path.join(os.path.expanduser("~"), ".ivy2", "jars"),
]

# delta-spark's Maven dependencies include ~25 jars (Hadoop client, Parquet,
# Jackson, log4j, ...) that PySpark already ships, about 70 MB. Excluding them
# keeps the first-run download to the Delta jars plus one small library
# PySpark doesn't include.
DELTA_DUPLICATE_DEPENDENCIES = ",".join(
    [
        "com.fasterxml.jackson.core:jackson-annotations",
        "com.fasterxml.jackson.core:jackson-core",
        "com.fasterxml.jackson.core:jackson-databind",
        "com.github.luben:zstd-jni",
        "com.google.code.findbugs:jsr305",
        "commons-logging:commons-logging",
        "commons-pool:commons-pool",
        "io.airlift:aircompressor",
        "org.apache.hadoop:hadoop-client-api",
        "org.apache.hadoop:hadoop-client-runtime",
        "org.apache.logging.log4j:log4j-api",
        "org.apache.logging.log4j:log4j-core",
        "org.apache.logging.log4j:log4j-slf4j2-impl",
        "org.apache.parquet:parquet-column",
        "org.apache.parquet:parquet-common",
        "org.apache.parquet:parquet-encoding",
        "org.apache.parquet:parquet-format-structures",
        "org.apache.parquet:parquet-hadoop",
        "org.apache.parquet:parquet-jackson",
        "org.locationtech.jts:jts-core",
        "org.roaringbitmap:RoaringBitmap",
        "org.roaringbitmap:shims",
        "org.slf4j:slf4j-api",
        "org.xerial.snappy:snappy-java",
    ]
)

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
        .config("spark.jars.excludes", DELTA_DUPLICATE_DEPENDENCIES)
    )
    if master:
        builder = builder.master(master)
    return builder


def cached_delta_jars() -> list[str] | None:
    """Paths of the Delta runtime jars in the local Ivy cache, or None if any is missing."""
    delta_version = version("delta-spark")
    found = []
    for pattern in DELTA_RUNTIME_JARS:
        matches = []
        for jar_dir in IVY_JAR_DIRS:
            matches += glob.glob(os.path.join(jar_dir, pattern.format(v=delta_version)))
        if not matches:
            return None
        found.append(sorted(matches)[-1])
    return found


def get_spark(app_name: str, master: str | None = None, extra_conf: dict | None = None) -> SparkSession:
    # Spark workers must run the same Python minor version as the driver.
    # Pin both to the interpreter running this job, so a machine-wide
    # PYSPARK_PYTHON pointing at another Python version can't break it.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    builder = delta_builder(app_name, master)
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)

    # Spark always runs in local mode here (one JVM), so when the Delta jars
    # are already cached, put them straight on the driver classpath. Passing
    # them as packages instead makes Spark copy each jar to its own executor
    # through its internal file server at start-up, and on Windows that copy
    # sometimes stalls and hangs start-up for ~10 minutes.
    jars = cached_delta_jars()
    if jars:
        return builder.config("spark.driver.extraClassPath", os.pathsep.join(jars)).getOrCreate()

    # First run on a machine: let Spark download Delta from Maven into the
    # Ivy cache. Later runs take the classpath route above.
    return configure_spark_with_delta_pip(builder).getOrCreate()


def read_silver(spark: SparkSession, path: str) -> DataFrame:
    """Read a Silver Delta table without its incremental bookkeeping columns."""
    df = spark.read.format("delta").load(path)
    return df.drop(*[c for c in SILVER_METADATA_COLUMNS if c in df.columns])
