"""
Small, hand-checked Silver datasets shared by the Gold job tests.

The Gold jobs read Silver Delta tables from the paths in utils/config.py and
write Gold Parquet back to disk, so each test writes these frames to a temp folder
and points the job's path constants at it (see point_job_at_tmp below).

Expected values in the tests are worked out by hand from these rows.
"""

import datetime
import os

from pyspark.sql import SparkSession

INGESTION_DATE = datetime.date(2026, 10, 18)

# product_id, title, description, price, discount_percentage, rating, stock,
# brand, discounted_price, stock_status, category
PRODUCTS = [
    (1, "Lipstick",   "", 10.0,   10.0, 4.5, 0,  "Glam",  9.0,   "Out of Stock", "beauty"),
    (2, "Mascara",    "", 20.0,   0.0,  4.0, 5,  "Glam",  20.0,  "Low Stock",    "beauty"),
    (3, "Perfume",    "", 150.0,  20.0, 4.8, 50, "Scent", 120.0, "In Stock",     "fragrances"),
    (4, "Laptop",     "", 1000.0, 10.0, 4.8, 20, "Tech",  900.0, "In Stock",     "laptops"),
    (5, "Eye Shadow", "", 30.0,   0.0,  4.5, 10, "Shade", 30.0,  "In Stock",     "beauty"),
    (6, "Cologne",    "", 50.0,   0.0,  4.0, 8,  "Aroma", 50.0,  "Low Stock",    "fragrances"),
]
PRODUCT_COLS = [
    "product_id", "title", "description", "price", "discount_percentage",
    "rating", "stock", "brand", "discounted_price", "stock_status", "category",
]

# user_id, first_name, last_name, gender, age, email, city, country, full_name, age_group
USERS = [
    (1, "Emily",   "Johnson", "female", 25, "emily@x.com",   "Phoenix", "United States", "Emily Johnson",   "18-29"),
    (2, "Michael", "Williams", "male",  40, "michael@x.com", "Houston", "United States", "Michael Williams", "30-44"),
    (3, "Sophia",  "Brown",   "female", 28, "sophia@x.com",  "Phoenix", "United States", "Sophia Brown",    "18-29"),
    (4, "James",   "Davis",   "male",   65, "james@x.com",   "Denver",  "United States", "James Davis",     "60+"),
]
USER_COLS = [
    "user_id", "first_name", "last_name", "gender", "age", "email",
    "city", "country", "full_name", "age_group",
]

# cart_id, user_id, total_products, total_quantity, discounted_total
# User 1: 2 carts, user 2: 1 cart, user 3: never shopped, user 4: 4 carts.
CART_SUMMARY = [
    (1, 1, 2, 3, 138.0),
    (2, 1, 1, 1, 9.0),
    (3, 2, 2, 3, 1140.0),
    (4, 4, 1, 1, 10.0),
    (5, 4, 1, 1, 10.0),
    (6, 4, 1, 1, 10.0),
    (7, 4, 1, 1, 10.0),
]
CART_SUMMARY_COLS = ["cart_id", "user_id", "total_products", "total_quantity", "discounted_total"]

# cart_id, user_id, product_id, quantity
CART_ITEMS = [
    (1, 1, 1, 2),
    (1, 1, 3, 1),
    (2, 1, 1, 1),
    (3, 2, 4, 1),
    (3, 2, 3, 2),
    (4, 4, 2, 1),
    (5, 4, 2, 1),
    (6, 4, 2, 1),
    (7, 4, 2, 1),
]
CART_ITEM_COLS = ["cart_id", "user_id", "product_id", "quantity"]


def _with_date(spark: SparkSession, rows, cols):
    return spark.createDataFrame(
        [row + (INGESTION_DATE,) for row in rows], cols + ["ingestion_date"]
    )


def write_silver(spark: SparkSession, root) -> dict:
    """Write the fixture Silver Delta tables under *root*; return their paths."""
    paths = {
        "products": os.path.join(root, "silver", "products"),
        "users": os.path.join(root, "silver", "users"),
        "carts": os.path.join(root, "silver", "carts"),
    }
    (
        _with_date(spark, PRODUCTS, PRODUCT_COLS)
        .write.format("delta").mode("overwrite").partitionBy("category").save(paths["products"])
    )
    _with_date(spark, USERS, USER_COLS).write.format("delta").mode("overwrite").save(paths["users"])
    _with_date(spark, CART_SUMMARY, CART_SUMMARY_COLS).write.format("delta").mode("overwrite").save(
        os.path.join(paths["carts"], "cart_summary")
    )
    _with_date(spark, CART_ITEMS, CART_ITEM_COLS).write.format("delta").mode("overwrite").save(
        os.path.join(paths["carts"], "cart_items")
    )
    return paths


def point_job_at_tmp(monkeypatch, module, root, silver_paths) -> dict:
    """
    Redirect every SILVER_*/GOLD_* path constant the job module imported to
    temp folders, so tests never read or overwrite the real data/ folder.
    Returns {constant_name: temp_path} for the Gold outputs.
    """
    gold = {}
    for name in dir(module):
        if name.startswith("SILVER_") and name.endswith("_PATH"):
            key = name[len("SILVER_"):-len("_PATH")].lower()
            monkeypatch.setattr(module, name, silver_paths[key])
        elif name.startswith("GOLD_"):
            path = os.path.join(root, "gold", name[len("GOLD_"):].lower())
            monkeypatch.setattr(module, name, path)
            gold[name] = path
    return gold
