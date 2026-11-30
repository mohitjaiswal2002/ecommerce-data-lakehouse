"""
quality/check_gold.py
---------------------
Data quality gate for the Gold layer. Runs after the three Gold jobs in the
Airflow DAG and exits non-zero (failing the task) if any check fails.

Checks per table:
    - row count: at least `min_rows`, or exactly equal to another table / a
      Silver Delta table ("same_rows_as") for tables that should have one row
      per entity
    - not null:  listed columns contain no nulls
    - unique:    listed key columns have no duplicate values

Rules are deliberately simple and live in GOLD_RULES below so they're easy to
tune. Thresholds marked GUESS were picked from the 2026-10-18 data and should
be confirmed.
"""

import os
import sys
from dataclasses import dataclass, field

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from utils import config
from utils.logger import get_logger
from utils.spark_session import get_spark, read_silver

logger = get_logger(__name__)


@dataclass
class TableRule:
    path: str
    min_rows: int = 1
    same_rows_as: str | None = None    # path of a table that must have the same row count
    max_rows: int | None = None
    not_null: list[str] = field(default_factory=list)
    unique: list[str] = field(default_factory=list)


GOLD_RULES: dict[str, TableRule] = {
    # --- gold_products.py ---
    "category_summary": TableRule(
        config.GOLD_CATEGORY_SUMMARY,
        not_null=["category", "total_products", "avg_discounted_price", "top_brand"],
        unique=["category"],
    ),
    "brand_performance": TableRule(
        config.GOLD_BRAND_PERFORMANCE,
        not_null=["brand", "total_products", "brand_tier"],
        unique=["brand"],
    ),
    "product_enriched": TableRule(
        config.GOLD_PRODUCT_ENRICHED,
        same_rows_as=config.SILVER_PRODUCTS_PATH,
        not_null=["product_id", "category", "price", "discounted_price", "price_tier", "stock"],
        unique=["product_id"],
    ),
    # --- gold_carts.py ---
    "product_metrics": TableRule(
        config.GOLD_PRODUCT_METRICS,
        same_rows_as=config.SILVER_PRODUCTS_PATH,
        not_null=["product_id", "category", "price", "total_quantity_in_carts",
                  "cart_appearances", "revenue_estimate", "is_low_stock"],
        unique=["product_id"],
    ),
    "category_metrics": TableRule(
        config.GOLD_CATEGORY_METRICS,
        same_rows_as=config.GOLD_CATEGORY_SUMMARY,
        not_null=["category", "product_count", "total_revenue_estimate"],
        unique=["category"],
    ),
    "user_metrics": TableRule(
        config.GOLD_USER_METRICS,
        same_rows_as=config.SILVER_USERS_PATH,
        not_null=["user_id", "total_carts", "total_spend_estimate"],
        unique=["user_id"],
    ),
    # Zero low-stock products is a legitimate (good) day, so no minimum.
    "low_stock_alerts": TableRule(
        config.GOLD_LOW_STOCK_ALERTS,
        min_rows=0,
        not_null=["product_id", "stock"],
        unique=["product_id"],
    ),
    "top_products": TableRule(
        config.GOLD_TOP_PRODUCTS,
        min_rows=1,
        max_rows=config.TOP_N_PRODUCTS,
        not_null=["rank", "product_id"],
        unique=["rank", "product_id"],
    ),
    # --- gold_users.py ---
    "user_enriched": TableRule(
        config.GOLD_USER_ENRICHED,
        same_rows_as=config.SILVER_USERS_PATH,
        not_null=["user_id", "total_spent", "total_carts", "value_segment"],
        unique=["user_id"],
    ),
    "user_spend_metrics": TableRule(
        config.GOLD_USER_SPEND,
        not_null=["user_id", "total_carts", "total_spent"],
        unique=["user_id"],
    ),
    "demographic_metrics": TableRule(
        config.GOLD_DEMOGRAPHIC_METRICS,
        # GUESS: age_group/gender/country can legitimately be "Unknown" but
        # should never be null after Silver's fillna.
        not_null=["age_group", "gender", "country", "total_users"],
    ),
    "top_users": TableRule(
        config.GOLD_TOP_USERS,
        min_rows=1,
        max_rows=config.TOP_N_USERS,
        not_null=["rank", "user_id", "total_spent"],
        unique=["rank", "user_id"],
    ),
    "user_segments": TableRule(
        config.GOLD_USER_SEGMENTS,
        same_rows_as=config.SILVER_USERS_PATH,
        not_null=["user_id", "segment_name"],
        unique=["user_id"],
    ),
}


def read_table(spark: SparkSession, path: str) -> DataFrame:
    """Silver tables are Delta, Gold tables are plain Parquet."""
    if os.path.isdir(os.path.join(path, "_delta_log")):
        return read_silver(spark, path)
    return spark.read.parquet(path)


def check_table(spark: SparkSession, name: str, rule: TableRule) -> list[str]:
    """Return a list of human-readable failures for one table (empty = pass)."""
    try:
        df = read_table(spark, rule.path)
    except Exception as e:  # missing folder, no Parquet files, unreadable schema
        return [f"{name}: cannot read {rule.path} ({type(e).__name__})"]

    failures = []
    rows = df.count()

    if rule.same_rows_as:
        try:
            expected = read_table(spark, rule.same_rows_as).count()
        except Exception as e:
            failures.append(f"{name}: cannot read reference {rule.same_rows_as} ({type(e).__name__})")
        else:
            if rows != expected:
                failures.append(
                    f"{name}: {rows} rows, expected {expected} to match {rule.same_rows_as}"
                )
            if expected == 0:
                failures.append(f"{name}: reference table {rule.same_rows_as} is empty")
    if rows < rule.min_rows:
        failures.append(f"{name}: {rows} rows, expected at least {rule.min_rows}")
    if rule.max_rows is not None and rows > rule.max_rows:
        failures.append(f"{name}: {rows} rows, expected at most {rule.max_rows}")

    missing = [c for c in rule.not_null + rule.unique if c not in df.columns]
    if missing:
        failures.append(f"{name}: missing columns {missing}")

    present_not_null = [c for c in rule.not_null if c in df.columns]
    if present_not_null and rows:
        null_counts = df.select(
            [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in present_not_null]
        ).first()
        for col in present_not_null:
            if null_counts[col]:
                failures.append(f"{name}: {null_counts[col]} null values in {col}")

    for col in rule.unique:
        if col in df.columns and rows:
            dupes = df.groupBy(col).count().filter(F.col("count") > 1).count()
            if dupes:
                failures.append(f"{name}: {dupes} duplicated values in {col}")

    if not failures:
        logger.info(f"DQ PASS {name}: {rows} rows")
    return failures


def run_checks(spark: SparkSession, rules: dict[str, TableRule] = GOLD_RULES) -> list[str]:
    failures = []
    for name, rule in rules.items():
        failures.extend(check_table(spark, name, rule))
    return failures


def main() -> int:
    logger.info("=== Gold Data Quality Checks — START ===")
    spark = get_spark(
        "GoldQualityChecks",
        master="local[*]",
        extra_conf={"spark.sql.shuffle.partitions": "4"},
    )
    try:
        failures = run_checks(spark)
    finally:
        spark.stop()

    if failures:
        for failure in failures:
            logger.error(f"DQ FAIL {failure}")
        logger.error(f"=== Gold Data Quality Checks — {len(failures)} FAILURE(S) ===")
        return 1

    logger.info("=== Gold Data Quality Checks — ALL PASSED ===")
    return 0


if __name__ == "__main__":
    sys.exit(main())
