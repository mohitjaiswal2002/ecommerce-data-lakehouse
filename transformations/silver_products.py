import os
import sys

from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from utils.config import BRONZE_PRODUCTS_PATH, LOW_STOCK_THRESHOLD, SILVER_PRODUCTS_PATH
from utils.incremental import (
    drop_stale_rows,
    is_delta,
    list_bronze_snapshots,
    move_legacy_parquet,
    read_bronze_files,
    read_processed_files,
    record_processed_files,
    select_unprocessed,
    upsert,
)
from utils.logger import get_logger
from utils.spark_session import get_spark
from utils.transforms import add_product_derived_columns, keep_latest_snapshot


logger = get_logger(__name__)

ENTITY = "products"


def transform_products():
    logger.info("=== Silver Products Pipeline - START ===")

    spark = get_spark("ProductsBronzeToSilver")

    # ---------------------------------------------------------------------------
    # 1. Read only the Bronze snapshots not merged yet
    # ---------------------------------------------------------------------------
    for path in [SILVER_PRODUCTS_PATH]:
        move_legacy_parquet(spark, path, logger)

    all_files = list_bronze_snapshots(BRONZE_PRODUCTS_PATH)
    # If the Silver table is missing, rebuild it from every Bronze snapshot
    # still on disk instead of trusting the processed-files log.
    silver_exists = all(is_delta(spark, path) for path in [SILVER_PRODUCTS_PATH])
    processed = read_processed_files(spark, ENTITY) if silver_exists else set()
    new_files = select_unprocessed(all_files, processed)
    logger.info(
        f"Bronze snapshots: {len(all_files)} on disk, {len(processed)} already processed, "
        f"{len(new_files)} new"
    )
    if not new_files:
        logger.info("No new Bronze snapshots - Silver is already up to date")
        spark.stop()
        return

    logger.info(f"Reading new Bronze files from {BRONZE_PRODUCTS_PATH}: {new_files}")
    raw_df = read_bronze_files(spark, BRONZE_PRODUCTS_PATH, new_files)

    # ---------------------------------------------------------------------------
    # 2. Flatten Product Records
    # ---------------------------------------------------------------------------
    df = raw_df.select(
        F.col("_source_file"),
        F.col("_snapshot_ts"),
        F.explode("products").alias("product"),
    ).select(
        F.col("_source_file"),
        F.col("_snapshot_ts"),
        F.col("product.id").alias("id"),
        F.col("product.title").alias("title"),
        F.col("product.description").alias("description"),
        F.col("product.price").alias("price"),
        F.col("product.discountPercentage").alias("discountPercentage"),
        F.col("product.rating").alias("rating"),
        F.col("product.stock").alias("stock"),
        F.col("product.brand").alias("brand"),
        F.col("product.category").alias("category"),
    )

    logger.info(f"Bronze row count: {df.count()}")

    # ---------------------------------------------------------------------------
    # 3. Deduplicate Products
    # ---------------------------------------------------------------------------
    before = df.count()
    # Bronze keeps every snapshot; keep only the most recent version of each product.
    df = keep_latest_snapshot(df, order_col="_snapshot_ts", drop_order_col=False)
    after = df.count()
    logger.info(f"Deduplication: {before - after} older/duplicate product versions removed")

    # ---------------------------------------------------------------------------
    # 4. Enforce Silver Schema
    # ---------------------------------------------------------------------------
    df = df.select(
        F.col("id").cast(IntegerType()).alias("product_id"),
        F.col("title").cast(StringType()).alias("title"),
        F.col("description").cast(StringType()).alias("description"),
        F.col("price").cast(DoubleType()).alias("price"),
        F.col("discountPercentage").cast(DoubleType()).alias("discount_percentage"),
        F.col("rating").cast(DoubleType()).alias("rating"),
        F.col("stock").cast(IntegerType()).alias("stock"),
        F.col("brand").cast(StringType()).alias("brand"),
        F.col("category").cast(StringType()).alias("category"),
        F.current_date().alias("ingestion_date"),
        F.col("_source_file"),
        F.col("_snapshot_ts"),
    )

    # ---------------------------------------------------------------------------
    # 5. Handle Null Values
    # ---------------------------------------------------------------------------
    df = df.fillna(
        {
            "price": 0.0,
            "discount_percentage": 0.0,
            "rating": 0.0,
            "stock": 0,
            "brand": "Unknown",
            "category": "Uncategorized",
            "description": "",
        }
    )

    # ---------------------------------------------------------------------------
    # 6. Apply Data Quality Rules
    # ---------------------------------------------------------------------------
    invalid_price = df.filter(F.col("price") < 0).count()
    invalid_stock = df.filter(F.col("stock") < 0).count()
    invalid_rating = df.filter((F.col("rating") < 0) | (F.col("rating") > 5)).count()

    if invalid_price > 0:
        logger.warning(f"Found {invalid_price} rows with negative price - dropping them")
        df = df.filter(F.col("price") >= 0)

    if invalid_stock > 0:
        logger.warning(f"Found {invalid_stock} rows with negative stock - dropping them")
        df = df.filter(F.col("stock") >= 0)

    if invalid_rating > 0:
        logger.warning(f"Found {invalid_rating} rows with invalid rating - dropping them")
        df = df.filter((F.col("rating") >= 0) & (F.col("rating") <= 5))

    # ---------------------------------------------------------------------------
    # 7. Add Derived Product Columns
    # ---------------------------------------------------------------------------
    df = add_product_derived_columns(df, LOW_STOCK_THRESHOLD)

    # ---------------------------------------------------------------------------
    # 8. Preview Silver Output
    # ---------------------------------------------------------------------------
    logger.info("Sample Silver products data:")
    df.select(
        "product_id",
        "title",
        "price",
        "discounted_price",
        "stock_status",
        "category",
    ).show(5, truncate=False)
    logger.info(f"Final Silver row count: {df.count()}")

    # ---------------------------------------------------------------------------
    # 9. Merge into the Silver Products Delta table
    # ---------------------------------------------------------------------------
    df = drop_stale_rows(spark, df, SILVER_PRODUCTS_PATH, "product_id")
    logger.info(f"Merging {df.count()} product rows into Silver Delta table: {SILVER_PRODUCTS_PATH}")
    upsert(spark, df, SILVER_PRODUCTS_PATH, "product_id", partition_by="category")
    record_processed_files(spark, ENTITY, new_files)

    logger.info("=== Silver Products Pipeline - COMPLETE ===")
    spark.stop()


if __name__ == "__main__":
    transform_products()
