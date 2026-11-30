from datetime import datetime

import pytest

import utils.incremental as inc
from utils.incremental import (
    list_bronze_snapshots,
    replace_children,
    select_bronze_files_to_delete,
    select_unprocessed,
    snapshot_ts_from_name,
    upsert,
)


# ---------------------------------------------------------------------------
# Plain-Python helpers
# ---------------------------------------------------------------------------
def test_snapshot_ts_from_name():
    assert snapshot_ts_from_name("products_20261018_180011.json") == datetime(2026, 10, 18, 18, 0, 11)
    assert snapshot_ts_from_name("/x/y/carts_20260101_000000.json") == datetime(2026, 1, 1)
    assert snapshot_ts_from_name("notes.txt") is None


def test_list_bronze_snapshots_sorts_by_time_and_ignores_other_files(tmp_path):
    for name in ["users_20260301_000000.json", "users_20260101_000000.json", "README.md"]:
        (tmp_path / name).write_text("{}")

    assert list_bronze_snapshots(str(tmp_path)) == [
        "users_20260101_000000.json",
        "users_20260301_000000.json",
    ]
    assert list_bronze_snapshots(str(tmp_path / "missing")) == []


def test_select_unprocessed():
    assert select_unprocessed(["a", "b", "c"], {"a", "c"}) == ["b"]


def test_retention_only_deletes_old_processed_files_outside_min_keep():
    files = [
        "p_20260101_000000.json",  # old, processed            -> delete
        "p_20260102_000000.json",  # old, NOT processed        -> keep
        "p_20260103_000000.json",  # old, processed, newest 2  -> keep
        "p_20260301_000000.json",  # recent                    -> keep
    ]
    processed = {files[0], files[2], files[3]}

    result = select_bronze_files_to_delete(
        files, processed, now=datetime(2026, 3, 10), retention_days=30, min_keep=2
    )

    assert result == ["p_20260101_000000.json"]


def test_retention_keeps_everything_when_min_keep_covers_all():
    files = ["p_20250101_000000.json", "p_20250102_000000.json"]
    assert select_bronze_files_to_delete(
        files, set(files), now=datetime(2026, 1, 1), retention_days=1, min_keep=5
    ) == []


# ---------------------------------------------------------------------------
# Delta MERGE helpers
# ---------------------------------------------------------------------------
def _ts(day):
    return datetime(2026, 1, day)


def _rows(spark, path, key):
    df = spark.read.format("delta").load(path)
    return {r[key]: r.asDict() for r in df.collect()}


def test_upsert_newer_snapshot_wins_and_missing_keys_are_kept(spark, tmp_path):
    path = str(tmp_path / "products")
    cols = ["product_id", "price", "_snapshot_ts"]

    upsert(spark, spark.createDataFrame([(1, 10.0, _ts(1)), (2, 5.0, _ts(1))], cols), path, "product_id")
    # Day 3: product 1 changes, product 3 is new, product 2 is absent.
    upsert(spark, spark.createDataFrame([(1, 12.0, _ts(3)), (3, 7.0, _ts(3))], cols), path, "product_id")
    # A late day-2 snapshot must not overwrite the day-3 price.
    upsert(spark, spark.createDataFrame([(1, 11.0, _ts(2))], cols), path, "product_id")

    rows = _rows(spark, path, "product_id")
    assert {k: v["price"] for k, v in rows.items()} == {1: 12.0, 2: 5.0, 3: 7.0}


def test_upsert_is_idempotent(spark, tmp_path):
    path = str(tmp_path / "users")
    df = spark.createDataFrame([(1, "a", _ts(1))], ["user_id", "name", "_snapshot_ts"])

    upsert(spark, df, path, "user_id")
    upsert(spark, df, path, "user_id")

    assert spark.read.format("delta").load(path).count() == 1


def test_replace_children_swaps_whole_item_list_per_cart(spark, tmp_path):
    path = str(tmp_path / "cart_items")
    cols = ["cart_id", "product_id", "quantity"]

    replace_children(
        spark,
        spark.createDataFrame([(1, 10, 1), (1, 11, 1), (2, 20, 1)], cols),
        path, "cart_id", [1, 2],
    )
    # Cart 1 drops product 11 and lists product 10 twice; cart 2 is untouched.
    replace_children(
        spark,
        spark.createDataFrame([(1, 10, 2), (1, 10, 3)], cols),
        path, "cart_id", [1],
    )

    rows = sorted(tuple(r) for r in spark.read.format("delta").load(path).select(*cols).collect())
    assert rows == [(1, 10, 2), (1, 10, 3), (2, 20, 1)]


def test_processed_files_log_round_trip(spark, tmp_path, monkeypatch):
    monkeypatch.setattr(inc, "PROCESSED_FILES_LOG_PATH", str(tmp_path / "processed_files"))

    assert inc.read_processed_files(spark, "products") == set()

    inc.record_processed_files(spark, "products", ["products_20260101_000000.json"])
    inc.record_processed_files(spark, "products", ["products_20260101_000000.json", "products_20260102_000000.json"])
    inc.record_processed_files(spark, "users", ["users_20260101_000000.json"])

    assert inc.read_processed_files(spark, "products") == {
        "products_20260101_000000.json",
        "products_20260102_000000.json",
    }
    assert spark.read.format("delta").load(str(tmp_path / "processed_files")).count() == 3
