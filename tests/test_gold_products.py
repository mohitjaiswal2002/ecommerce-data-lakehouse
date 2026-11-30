"""
End-to-end tests for transformations/gold_products.py against the small
Silver fixture in tests/gold_fixtures.py.
"""

import pytest

from tests.gold_fixtures import PRODUCTS, point_job_at_tmp
from transformations import gold_products


@pytest.fixture
def gold(spark, silver, tmp_path, monkeypatch, keep_spark_running):
    paths = point_job_at_tmp(monkeypatch, gold_products, str(tmp_path), silver)
    gold_products.transform_products()
    return {
        "category_summary": spark.read.parquet(paths["GOLD_CATEGORY_SUMMARY"]),
        "brand_performance": spark.read.parquet(paths["GOLD_BRAND_PERFORMANCE"]),
        "product_enriched": spark.read.parquet(paths["GOLD_PRODUCT_ENRICHED"]),
    }


def by_key(df, key):
    return {row[key]: row for row in df.collect()}


def test_writes_one_row_per_product_category_and_brand(gold):
    assert gold["product_enriched"].count() == len(PRODUCTS)
    assert gold["category_summary"].count() == 3
    assert gold["brand_performance"].count() == 5


def test_price_tier_boundaries(gold):
    tiers = {
        row["product_id"]: row["price_tier"]
        for row in gold["product_enriched"].collect()
    }
    # discounted prices: 9, 20, 120, 900, 30, 50 — a tier's lower bound is inclusive
    assert tiers == {
        1: "Budget",
        2: "Mid-Range",
        3: "Premium",
        4: "Luxury",
        5: "Mid-Range",
        6: "Mid-Range",
    }


def test_category_summary_beauty(gold):
    beauty = by_key(gold["category_summary"], "category")["beauty"]

    assert beauty["total_products"] == 3
    assert beauty["avg_original_price"] == 20.0
    assert beauty["avg_discounted_price"] == 19.67
    assert beauty["avg_rating"] == 4.33
    assert beauty["total_stock"] == 15
    assert beauty["total_inventory_value"] == 400.0  # 9*0 + 20*5 + 30*10
    assert beauty["out_of_stock_count"] == 1
    assert beauty["low_stock_count"] == 1
    assert beauty["top_brand"] == "Glam"


def test_top_brand_tie_is_broken_alphabetically_without_duplicating_category(gold):
    rows = gold["category_summary"].filter("category = 'fragrances'").collect()

    # Scent and Aroma both have one fragrance product.
    assert len(rows) == 1
    assert rows[0]["top_brand"] == "Aroma"


def test_brand_performance(gold):
    brands = by_key(gold["brand_performance"], "brand")

    assert brands["Glam"]["total_products"] == 2
    assert brands["Glam"]["avg_discounted_price"] == 14.5
    assert brands["Glam"]["brand_tier"] == "Budget"
    assert brands["Tech"]["brand_tier"] == "Luxury"
    assert brands["Tech"]["revenue_potential"] == 18000.0  # 900 * 20
    assert brands["Scent"]["brand_tier"] == "Premium"


def test_product_enriched_derived_columns(gold):
    products = by_key(gold["product_enriched"], "product_id")

    assert products[1]["savings_per_unit"] == 1.0
    assert products[3]["inventory_value"] == 6000.0
    # Ties in rating share rank 1 (rank, not row_number).
    assert products[1]["rating_rank_in_category"] == 1
    assert products[5]["rating_rank_in_category"] == 1
    assert products[2]["rating_rank_in_category"] == 3
    assert products[1]["is_top_rated_in_category"] is True
    assert products[2]["is_top_rated_in_category"] is False
