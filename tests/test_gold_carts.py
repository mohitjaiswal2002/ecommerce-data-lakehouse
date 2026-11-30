"""
Tests for the KPI builders in transformations/gold_carts.py against the small
Silver fixture in tests/gold_fixtures.py.
"""

import pytest

from tests.gold_fixtures import PRODUCTS, USERS, point_job_at_tmp
from transformations import gold_carts


@pytest.fixture
def job(spark, silver, tmp_path, monkeypatch, keep_spark_running):
    paths = point_job_at_tmp(monkeypatch, gold_carts, str(tmp_path), silver)
    monkeypatch.setattr(gold_carts, "get_spark", lambda: spark)
    return paths


@pytest.fixture
def product_metrics(spark, job):
    return gold_carts.build_product_metrics(spark)


def by_key(df, key):
    return {row[key]: row for row in df.collect()}


def test_product_metrics_keeps_every_product(product_metrics):
    assert product_metrics.count() == len(PRODUCTS)


def test_product_metrics_cart_aggregates(product_metrics):
    rows = by_key(product_metrics, "product_id")

    # product 1: qty 2 in cart 1 + qty 1 in cart 2
    assert rows[1]["total_quantity_in_carts"] == 3
    assert rows[1]["cart_appearances"] == 2
    assert rows[1]["revenue_estimate"] == 30.0  # uses list price, not discounted
    assert rows[2]["cart_appearances"] == 4
    # products never carted get zeros, not nulls
    assert rows[5]["total_quantity_in_carts"] == 0
    assert rows[5]["cart_appearances"] == 0
    assert rows[5]["revenue_estimate"] == 0.0


def test_low_stock_threshold_is_exclusive(product_metrics):
    flags = {row["product_id"]: row["is_low_stock"] for row in product_metrics.collect()}

    # stock: 0, 5, 50, 20, 10, 8 with LOW_STOCK_THRESHOLD = 10
    assert flags == {1: True, 2: True, 3: False, 4: False, 5: False, 6: True}


def test_category_metrics(product_metrics):
    df = gold_carts.build_category_metrics(product_metrics)
    rows = df.collect()

    assert [row["category"] for row in rows] == ["laptops", "fragrances", "beauty"]
    beauty = rows[2]
    assert beauty["product_count"] == 3
    assert beauty["total_revenue_estimate"] == 110.0  # 30 + 80 + 0
    assert beauty["low_stock_product_count"] == 2


def test_low_stock_alerts_sorted_by_stock(product_metrics):
    df = gold_carts.build_low_stock_alerts(product_metrics)

    assert [row["product_id"] for row in df.collect()] == [1, 2, 6]


def test_top_products_ranks_by_cart_appearances_with_id_tiebreak(product_metrics):
    df = gold_carts.build_top_products(product_metrics, n=3)

    # appearances: p2=4, p1=2, p3=2 (tie broken by product_id), p4=1
    assert [(row["rank"], row["product_id"]) for row in df.collect()] == [
        (1, 2), (2, 1), (3, 3),
    ]


def test_user_metrics(spark, job):
    df = gold_carts.build_user_metrics(spark)
    rows = by_key(df, "user_id")

    assert df.count() == len(USERS)
    assert [row["user_id"] for row in df.collect()] == [2, 1, 4, 3]
    assert rows[1]["total_carts"] == 2
    assert rows[1]["total_items_ordered"] == 4
    assert rows[1]["total_spend_estimate"] == 147.0
    assert rows[1]["avg_spend_per_cart"] == 73.5
    # user 3 never shopped: zeros, not nulls
    assert (rows[3]["total_carts"], rows[3]["total_spend_estimate"]) == (0, 0.0)


def test_main_writes_all_five_tables(spark, job):
    gold_carts.main()

    for name in [
        "GOLD_PRODUCT_METRICS", "GOLD_CATEGORY_METRICS", "GOLD_USER_METRICS",
        "GOLD_LOW_STOCK_ALERTS", "GOLD_TOP_PRODUCTS",
    ]:
        assert spark.read.parquet(job[name]).count() > 0, name
