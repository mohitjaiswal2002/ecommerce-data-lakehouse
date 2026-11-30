"""
maintenance/bronze_retention.py
-------------------------------
Bronze retention and Silver housekeeping, run after the Silver jobs.

1. Bronze retention: deletes Bronze snapshot files that
     - a Silver job has already merged (listed in the processed-files log),
     - are older than BRONZE_RETENTION_DAYS, and
     - are not among the newest BRONZE_MIN_SNAPSHOTS_TO_KEEP for that entity.
   While BRONZE_RETENTION_DRY_RUN is True (the default) it only logs what it
   would delete. Pass --apply to delete regardless of the config flag.

2. Silver VACUUM: removes Delta data files no longer referenced by a Silver
   table and older than SILVER_VACUUM_RETAIN_HOURS. Skipped in dry-run mode.

Run:
    python maintenance/bronze_retention.py            # dry run (default config)
    python maintenance/bronze_retention.py --apply    # really delete
"""

import argparse
import os
import sys
from datetime import datetime

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from delta.tables import DeltaTable

from utils.config import (
    BRONZE_CARTS_PATH,
    BRONZE_MIN_SNAPSHOTS_TO_KEEP,
    BRONZE_PRODUCTS_PATH,
    BRONZE_RETENTION_DAYS,
    BRONZE_RETENTION_DRY_RUN,
    BRONZE_USERS_PATH,
    SILVER_CARTS_PATH,
    SILVER_PRODUCTS_PATH,
    SILVER_USERS_PATH,
    SILVER_VACUUM_RETAIN_HOURS,
)
from utils.incremental import (
    is_delta,
    list_bronze_snapshots,
    read_processed_files,
    select_bronze_files_to_delete,
)
from utils.logger import get_logger
from utils.spark_session import get_spark

logger = get_logger(__name__)

BRONZE_ENTITIES = {
    "products": BRONZE_PRODUCTS_PATH,
    "users": BRONZE_USERS_PATH,
    "carts": BRONZE_CARTS_PATH,
}

SILVER_TABLES = [
    SILVER_PRODUCTS_PATH,
    SILVER_USERS_PATH,
    os.path.join(SILVER_CARTS_PATH, "cart_summary"),
    os.path.join(SILVER_CARTS_PATH, "cart_items"),
]


def apply_bronze_retention(spark, dry_run: bool) -> None:
    now = datetime.now()
    for entity, bronze_dir in BRONZE_ENTITIES.items():
        all_files = list_bronze_snapshots(bronze_dir)
        processed = read_processed_files(spark, entity)
        to_delete = select_bronze_files_to_delete(
            all_files, processed, now, BRONZE_RETENTION_DAYS, BRONZE_MIN_SNAPSHOTS_TO_KEEP
        )
        unprocessed = len([n for n in all_files if n not in processed])
        logger.info(
            f"[{entity}] {len(all_files)} snapshots, {unprocessed} not yet merged into Silver, "
            f"{len(to_delete)} past retention"
        )
        for name in to_delete:
            path = os.path.join(bronze_dir, name)
            if dry_run:
                logger.info(f"[{entity}] DRY RUN - would delete {path}")
            else:
                os.remove(path)
                logger.info(f"[{entity}] deleted {path}")


def vacuum_silver(spark, dry_run: bool) -> None:
    for path in SILVER_TABLES:
        if not is_delta(spark, path):
            logger.info(f"Skipping VACUUM, not a Delta table yet: {path}")
            continue
        if dry_run:
            logger.info(f"DRY RUN - would VACUUM {path} (retain {SILVER_VACUUM_RETAIN_HOURS}h)")
            continue
        DeltaTable.forPath(spark, path).vacuum(SILVER_VACUUM_RETAIN_HOURS)
        logger.info(f"VACUUM done: {path}")


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[1])
    parser.add_argument("--apply", action="store_true", help="delete files even if config says dry run")
    args = parser.parse_args(argv)
    dry_run = BRONZE_RETENTION_DRY_RUN and not args.apply

    logger.info(f"=== Bronze Retention - START (dry_run={dry_run}) ===")
    spark = get_spark("BronzeRetention")
    apply_bronze_retention(spark, dry_run)
    vacuum_silver(spark, dry_run)
    logger.info("=== Bronze Retention - COMPLETE ===")
    spark.stop()


if __name__ == "__main__":
    main()
