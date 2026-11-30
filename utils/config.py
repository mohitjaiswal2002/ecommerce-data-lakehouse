import os

#======================================
# API configuration
#======================================

PRODUCTS_API_URL = "https://dummyjson.com/products"
USERS_API_URL = "https://dummyjson.com/users"
CARTS_API_URL = "https://dummyjson.com/carts"
API_LIMIT = 100

#======================================
# Project paths
#======================================
BASE_DIR = os.path.dirname(
    os.path.dirname(os.path.abspath(__file__))
)

DATA_PATH = os.path.join(BASE_DIR, "data")

BRONZE_PATH = os.path.join(DATA_PATH, "bronze")

SILVER_PATH = os.path.join(DATA_PATH, "silver")

GOLD_PATH = os.path.join(DATA_PATH, "gold")

#======================================
# Layer paths
#======================================

# Bronze paths: raw JSON data from APIs.
BRONZE_PRODUCTS_PATH = os.path.join(BRONZE_PATH, "products")
BRONZE_USERS_PATH = os.path.join(BRONZE_PATH, "users")
BRONZE_CARTS_PATH = os.path.join(BRONZE_PATH, "carts")

# Silver paths: cleaned and flattened Parquet data.
SILVER_PRODUCTS_PATH = os.path.join(SILVER_PATH, "products")
SILVER_USERS_PATH    = os.path.join(SILVER_PATH, "users")
SILVER_CARTS_PATH    = os.path.join(SILVER_PATH, "carts")


# Gold paths: business KPI tables. Every table has its own folder so that
# overwrite-mode writes from one job can never delete another job's output.

# gold_products.py
GOLD_CATEGORY_SUMMARY    = os.path.join(GOLD_PATH, "category_summary")
GOLD_BRAND_PERFORMANCE   = os.path.join(GOLD_PATH, "brand_performance")
GOLD_PRODUCT_ENRICHED    = os.path.join(GOLD_PATH, "product_enriched")

# gold_carts.py
GOLD_PRODUCT_METRICS     = os.path.join(GOLD_PATH, "product_metrics")
GOLD_CATEGORY_METRICS    = os.path.join(GOLD_PATH, "category_metrics")
GOLD_USER_METRICS        = os.path.join(GOLD_PATH, "user_metrics")
GOLD_LOW_STOCK_ALERTS    = os.path.join(GOLD_PATH, "low_stock_alerts")
GOLD_TOP_PRODUCTS        = os.path.join(GOLD_PATH, "top_products")

# gold_users.py
GOLD_USER_ENRICHED       = os.path.join(GOLD_PATH, "user_enriched")
GOLD_DEMOGRAPHIC_METRICS = os.path.join(GOLD_PATH, "demographic_metrics")
GOLD_USER_SPEND          = os.path.join(GOLD_PATH, "user_spend_metrics")
GOLD_USER_SEGMENTS       = os.path.join(GOLD_PATH, "user_segments")
GOLD_TOP_USERS           = os.path.join(GOLD_PATH, "top_users")

#======================================
# Incremental processing / Delta Lake
#======================================
# Silver tables are Delta tables. The processed-files log records which Bronze
# snapshot files each Silver job has already merged, so a run only reads new
# snapshots. Keyed by file *name*, not full path, so it works both on Windows
# and inside the Airflow container where the project is mounted elsewhere.
STATE_PATH               = os.path.join(DATA_PATH, "_state")
PROCESSED_FILES_LOG_PATH = os.path.join(STATE_PATH, "processed_files")

# Old Parquet Silver folders are moved here (not deleted) the first time a
# Silver job writes Delta to the same path.
SILVER_LEGACY_PATH       = os.path.join(SILVER_PATH, "_legacy_parquet")

# Bronze retention. GUESSES - review before turning deletion on:
#   keep any snapshot newer than BRONZE_RETENTION_DAYS, always keep the newest
#   BRONZE_MIN_SNAPSHOTS_TO_KEEP per entity, never touch unprocessed snapshots.
BRONZE_RETENTION_DAYS        = 30
BRONZE_MIN_SNAPSHOTS_TO_KEEP = 3
# While True the retention job only logs what it would delete.
BRONZE_RETENTION_DRY_RUN     = True

# Delta VACUUM retention for Silver tables (Delta's default safety floor is 7 days).
SILVER_VACUUM_RETAIN_HOURS   = 168

#======================================
# log path
#======================================
LOG_PATH              = os.path.join(BASE_DIR, "logs", "pipeline.log")
LOW_STOCK_THRESHOLD   = 10
TOP_N_PRODUCTS        = 10
TOP_N_USERS           = 10


