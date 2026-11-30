"""
End-to-end tests for transformations/gold_users.py against the small Silver
fixture in tests/gold_fixtures.py.
"""

import pytest

from tests.gold_fixtures import CART_SUMMARY, USERS, point_job_at_tmp
from transformations import gold_users


@pytest.fixture
def gold(spark, silver, tmp_path, monkeypatch, keep_spark_running):
    paths = point_job_at_tmp(monkeypatch, gold_users, str(tmp_path), silver)
    monkeypatch.setattr(gold_users, "TOP_N_USERS", 2)
    gold_users.transform_users()
    return {
        name[len("GOLD_"):].lower(): spark.read.parquet(path)
        for name, path in paths.items()
    }


def by_user(df):
    return {row["user_id"]: row for row in df.collect()}


def test_user_tables_keep_every_user(gold):
    for name in ["user_enriched", "user_segments"]:
        assert gold[name].count() == len(USERS), name
    # spend metrics only covers users with at least one cart
    assert gold["user_spend"].count() == 3


def test_user_spend_metrics(gold):
    spend = by_user(gold["user_spend"])

    assert spend[1]["total_carts"] == 2
    assert spend[1]["total_spent"] == 147.0
    assert spend[1]["avg_cart_value"] == 73.5
    assert spend[1]["total_products_purchased"] == 3
    assert (spend[1]["max_cart_value"], spend[1]["min_cart_value"]) == (138.0, 9.0)


def test_user_who_never_shopped_gets_zeros(gold):
    sophia = by_user(gold["user_enriched"])[3]

    assert sophia["total_carts"] == 0
    assert sophia["total_spent"] == 0.0
    assert sophia["avg_cart_value"] == 0.0


def test_segments(gold):
    segments = {
        row["user_id"]: row["segment_name"] for row in gold["user_segments"].collect()
    }

    # spend: u2=1140, u1=147, u4=40, u3=0 -> percent_rank 0, 1/3, 2/3, 1.
    # 1/3 is just above the 0.33 cut-off, so user 1 lands in Mid Value.
    assert segments == {
        2: "High Value - One-time Buyer",
        1: "Mid Value - Occasional Shopper",
        4: "Mid Value - Regular Shopper",
        3: "Low Value - Never Shopped",
    }


def test_demographic_metrics_reconcile_with_total_spend(gold):
    demo = gold["demographic_metrics"]
    rows = {
        (row["age_group"], row["gender"]): row for row in demo.collect()
    }

    young_women = rows[("18-29", "female")]
    assert young_women["total_users"] == 2
    assert young_women["avg_spending"] == 73.5
    assert young_women["avg_age"] == 27.0  # (25 + 28) / 2 rounded half up

    total = sum(row["total_demographic_spending"] for row in demo.collect())
    assert total == pytest.approx(sum(cart[4] for cart in CART_SUMMARY))
    assert sum(row["total_users"] for row in demo.collect()) == len(USERS)


def test_top_users(gold):
    top = gold["top_users"].orderBy("rank").collect()

    assert [(row["rank"], row["user_id"]) for row in top] == [(1, 2), (2, 1)]
