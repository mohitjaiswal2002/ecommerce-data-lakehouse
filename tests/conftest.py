import os
import sys

import pytest

# Spark workers must run the same Python minor version as the driver, so
# override any machine-wide PYSPARK_PYTHON with the interpreter running pytest.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


@pytest.fixture(scope="session")
def spark():
    # Delta-enabled so the incremental MERGE tests can run. Only one
    # SparkSession exists per test run, so every Spark test shares this one.
    from utils.spark_session import get_spark

    session = get_spark(
        "lakehouse-tests",
        master="local[1]",
        extra_conf={
            "spark.sql.shuffle.partitions": "1",
            "spark.ui.enabled": "false",
            "spark.databricks.delta.snapshotPartitions": "1",
        },
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture
def keep_spark_running(monkeypatch):
    """
    The Gold jobs call spark.stop() when they finish. getOrCreate() hands them
    the shared test session, so make stop() a no-op for the test's duration.
    """
    from pyspark.sql import SparkSession

    monkeypatch.setattr(SparkSession, "stop", lambda self: None)


@pytest.fixture
def silver(spark, tmp_path):
    """Hand-checked Silver Delta tables in a temp folder (tests/gold_fixtures.py)."""
    from tests.gold_fixtures import write_silver

    return write_silver(spark, str(tmp_path))
