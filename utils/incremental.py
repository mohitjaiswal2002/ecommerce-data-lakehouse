"""
utils/incremental.py
--------------------
Helpers for incremental Bronze -> Silver processing with Delta Lake.

How a Silver run works:
  1. list the Bronze snapshot files for the entity,
  2. drop the ones already recorded in the processed-files log,
  3. read only the new files and keep the newest version of each record,
  4. MERGE those rows into the Silver Delta table (newer snapshot wins),
  5. record the new files in the processed-files log.

Step 5 runs after the MERGE commits. If a job dies in between, the next run
re-reads the same files and the MERGE simply rewrites identical rows, so the
whole thing is safe to re-run.
"""

import os
import re
import shutil
from datetime import datetime, timedelta

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from utils.config import PROCESSED_FILES_LOG_PATH, SILVER_LEGACY_PATH

SNAPSHOT_TS_FORMAT = "%Y%m%d_%H%M%S"
_SNAPSHOT_RE = re.compile(r"_(\d{8}_\d{6})\.json$")

PROCESSED_FILES_SCHEMA = StructType(
    [
        StructField("entity", StringType(), False),
        StructField("file_name", StringType(), False),
        StructField("snapshot_ts", TimestampType(), True),
        StructField("processed_at", TimestampType(), False),
    ]
)


# ---------------------------------------------------------------------------
# Bronze file bookkeeping (plain Python, unit tested without Spark)
# ---------------------------------------------------------------------------
def snapshot_ts_from_name(file_name: str) -> datetime | None:
    """products_20261018_180011.json -> datetime(2026, 10, 18, 18, 0, 11)."""
    match = _SNAPSHOT_RE.search(os.path.basename(file_name))
    return datetime.strptime(match.group(1), SNAPSHOT_TS_FORMAT) if match else None


def list_bronze_snapshots(bronze_dir: str) -> list[str]:
    """Snapshot file names in *bronze_dir*, oldest first. Other files are ignored."""
    if not os.path.isdir(bronze_dir):
        return []
    names = [n for n in os.listdir(bronze_dir) if snapshot_ts_from_name(n)]
    return sorted(names, key=snapshot_ts_from_name)


def select_unprocessed(all_names: list[str], processed_names: set[str]) -> list[str]:
    return [n for n in all_names if n not in processed_names]


def select_bronze_files_to_delete(
    all_names: list[str],
    processed_names: set[str],
    now: datetime,
    retention_days: int,
    min_keep: int,
) -> list[str]:
    """
    Bronze retention rule. A snapshot is deleted only if ALL of these hold:
      - a Silver job has already merged it (it is in the processed-files log),
      - it is older than *retention_days*,
      - it is not one of the newest *min_keep* snapshots.
    """
    ordered = sorted(all_names, key=snapshot_ts_from_name)
    protected = set(ordered[-min_keep:]) if min_keep > 0 else set()
    cutoff = now - timedelta(days=retention_days)
    return [
        n
        for n in ordered
        if n in processed_names
        and n not in protected
        and snapshot_ts_from_name(n) < cutoff
    ]


# ---------------------------------------------------------------------------
# Processed-files log (a small Delta table under data/_state)
# ---------------------------------------------------------------------------
def read_processed_files(spark: SparkSession, entity: str) -> set[str]:
    if not DeltaTable.isDeltaTable(spark, PROCESSED_FILES_LOG_PATH):
        return set()
    rows = (
        spark.read.format("delta").load(PROCESSED_FILES_LOG_PATH)
        .filter(F.col("entity") == entity)
        .select("file_name")
        .collect()
    )
    return {r["file_name"] for r in rows}


def record_processed_files(spark: SparkSession, entity: str, file_names: list[str]) -> None:
    if not file_names:
        return
    now = datetime.now()
    updates = spark.createDataFrame(
        [(entity, n, snapshot_ts_from_name(n), now) for n in file_names],
        PROCESSED_FILES_SCHEMA,
    )
    if not DeltaTable.isDeltaTable(spark, PROCESSED_FILES_LOG_PATH):
        updates.write.format("delta").mode("append").save(PROCESSED_FILES_LOG_PATH)
        return
    (
        DeltaTable.forPath(spark, PROCESSED_FILES_LOG_PATH).alias("t")
        .merge(updates.alias("s"), "t.entity = s.entity AND t.file_name = s.file_name")
        .whenNotMatchedInsertAll()
        .execute()
    )


# ---------------------------------------------------------------------------
# Spark helpers
# ---------------------------------------------------------------------------
def read_bronze_files(spark: SparkSession, bronze_dir: str, file_names: list[str]) -> DataFrame:
    """Read only *file_names* and add _source_file / _snapshot_ts columns."""
    paths = [os.path.join(bronze_dir, n) for n in file_names]
    raw_df = spark.read.options(multiline="true").json(paths)
    file_name = F.element_at(F.split(F.col("_metadata.file_path"), "/"), -1)
    return raw_df.withColumn("_source_file", file_name).withColumn(
        "_snapshot_ts",
        F.to_timestamp(F.regexp_extract(file_name, r"(\d{8}_\d{6})\.json$", 1), "yyyyMMdd_HHmmss"),
    )


def is_delta(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def move_legacy_parquet(spark: SparkSession, path: str, logger) -> None:
    """
    One-time migration: if *path* holds the old Parquet output (not Delta),
    move it under silver/_legacy_parquet/ so the new Delta table starts clean.
    Nothing is deleted; remove the legacy folder by hand once you're happy.
    """
    if not os.path.exists(path) or is_delta(spark, path):
        return
    stamp = datetime.now().strftime(SNAPSHOT_TS_FORMAT)
    target = os.path.join(SILVER_LEGACY_PATH, f"{os.path.basename(path)}_{stamp}")
    os.makedirs(SILVER_LEGACY_PATH, exist_ok=True)
    logger.warning(f"{path} is old Parquet output, moving it to {target} before the first Delta write")
    shutil.move(path, target)


def drop_stale_rows(spark: SparkSession, df: DataFrame, path: str, key_col: str) -> DataFrame:
    """
    Remove rows whose snapshot is older than the version already in Silver.
    Only matters if an older Bronze file shows up after a newer one was merged.
    """
    if not is_delta(spark, path):
        return df
    current = spark.read.format("delta").load(path).select(
        F.col(key_col), F.col("_snapshot_ts").alias("_current_ts")
    )
    return (
        df.join(current, on=key_col, how="left")
        .filter(F.col("_current_ts").isNull() | (F.col("_snapshot_ts") >= F.col("_current_ts")))
        .drop("_current_ts")
    )


def upsert(
    spark: SparkSession,
    df: DataFrame,
    path: str,
    key_col: str,
    partition_by: str | None = None,
) -> None:
    """
    MERGE *df* into the Delta table at *path* on *key_col*.
    The first run (no Delta table yet) just writes the table.
    Records missing from newer snapshots are kept, the same as the old
    full-rebuild behaviour (it unioned every snapshot).
    """
    if not is_delta(spark, path):
        writer = df.write.format("delta").mode("overwrite")
        if partition_by:
            writer = writer.partitionBy(partition_by)
        writer.save(path)
        return
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(df.alias("s"), f"t.{key_col} = s.{key_col}")
        .whenMatchedUpdateAll(condition="s._snapshot_ts >= t._snapshot_ts")
        .whenNotMatchedInsertAll()
        .execute()
    )


def replace_children(
    spark: SparkSession,
    df: DataFrame,
    path: str,
    parent_col: str,
    parent_ids: list,
) -> None:
    """
    Replace every child row of *parent_ids* with the rows in *df*, atomically.

    Used for cart_items: a cart's item list is replaced as a whole, because a
    cart can drop products and can list the same product twice (seen in the
    DummyJSON data), so a row-level MERGE key does not exist. The MERGE
    condition is never true, so every source row is inserted and the target
    rows of the affected carts are deleted, all in one commit.
    """
    if not is_delta(spark, path):
        df.write.format("delta").mode("overwrite").save(path)
        return
    if not parent_ids:
        return
    (
        DeltaTable.forPath(spark, path).alias("t")
        .merge(df.alias("s"), "1 = 0")
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete(condition=F.col(f"t.{parent_col}").isin(parent_ids))
        .execute()
    )
