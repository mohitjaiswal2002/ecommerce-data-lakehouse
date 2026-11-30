"""Tests for the Gold data quality gate in quality/check_gold.py."""

import os

from quality.check_gold import GOLD_RULES, TableRule, check_table, run_checks


def write(spark, tmp_path, name, rows, cols):
    path = os.path.join(str(tmp_path), name)
    spark.createDataFrame(rows, cols).write.mode("overwrite").parquet(path)
    return path


def test_clean_table_passes(spark, tmp_path):
    path = write(spark, tmp_path, "t", [(1, "a"), (2, "b")], ["id", "name"])

    assert check_table(spark, "t", TableRule(path, not_null=["id", "name"], unique=["id"])) == []


def test_empty_table_fails_min_rows(spark, tmp_path):
    path = write(spark, tmp_path, "t", [], "id INT, name STRING")

    failures = check_table(spark, "t", TableRule(path))

    assert failures == ["t: 0 rows, expected at least 1"]


def test_empty_table_allowed_when_min_rows_zero(spark, tmp_path):
    path = write(spark, tmp_path, "t", [], "id INT, name STRING")

    assert check_table(spark, "t", TableRule(path, min_rows=0, not_null=["id"])) == []


def test_nulls_are_reported_with_counts(spark, tmp_path):
    path = write(spark, tmp_path, "t", [(1, None), (2, None), (3, "c")], "id INT, name STRING")

    failures = check_table(spark, "t", TableRule(path, not_null=["id", "name"]))

    assert failures == ["t: 2 null values in name"]


def test_duplicate_keys_fail(spark, tmp_path):
    path = write(spark, tmp_path, "t", [(1, "a"), (1, "b")], ["id", "name"])

    failures = check_table(spark, "t", TableRule(path, unique=["id"]))

    assert failures == ["t: 1 duplicated values in id"]


def test_row_count_must_match_reference(spark, tmp_path):
    silver = write(spark, tmp_path, "silver", [(1,), (2,), (3,)], ["id"])
    gold = write(spark, tmp_path, "gold", [(1,), (2,)], ["id"])

    failures = check_table(spark, "gold", TableRule(gold, same_rows_as=silver))

    assert len(failures) == 1
    assert "2 rows, expected 3" in failures[0]


def test_row_count_reference_can_be_a_silver_delta_table(spark, tmp_path):
    silver = os.path.join(str(tmp_path), "silver_delta")
    spark.createDataFrame([(1, "f1"), (2, "f1")], ["id", "_source_file"]).write.format(
        "delta"
    ).save(silver)
    gold = write(spark, tmp_path, "gold", [(1,), (2,)], ["id"])

    assert check_table(spark, "gold", TableRule(gold, same_rows_as=silver)) == []


def test_max_rows(spark, tmp_path):
    path = write(spark, tmp_path, "t", [(i,) for i in range(11)], ["rank"])

    failures = check_table(spark, "t", TableRule(path, max_rows=10))

    assert failures == ["t: 11 rows, expected at most 10"]


def test_missing_table_and_missing_column_fail(spark, tmp_path):
    missing = os.path.join(str(tmp_path), "nope")
    path = write(spark, tmp_path, "t", [(1,)], ["id"])

    assert "cannot read" in check_table(spark, "nope", TableRule(missing))[0]
    assert check_table(spark, "t", TableRule(path, not_null=["user_id"])) == [
        "t: missing columns ['user_id']"
    ]


def test_rules_cover_all_thirteen_gold_tables():
    assert len(GOLD_RULES) == 13
    assert len({rule.path for rule in GOLD_RULES.values()}) == 13


def test_run_checks_collects_failures_from_every_table(spark, tmp_path):
    good = write(spark, tmp_path, "good", [(1,)], ["id"])
    bad = write(spark, tmp_path, "bad", [(None,)], "id INT")

    failures = run_checks(spark, {
        "good": TableRule(good, not_null=["id"]),
        "bad": TableRule(bad, not_null=["id"]),
    })

    assert failures == ["bad: 1 null values in id"]
