
"""Shared pytest fixtures for local PySpark tests."""

import csv
import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Create one local Spark session for all tests."""

    session = (
        SparkSession.builder
        .master("local[2]")
        .appName("RetailOpsTests")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )

    yield session

    session.stop()


@pytest.fixture()
def load_fixture(spark):
    """Load CSV or JSON test data from the fixtures folder."""

    def _loader(filename):
        path = Path(__file__).resolve().parent.parent / "fixtures" / filename

        if path.suffix.lower() == ".csv":
            with path.open(newline="") as f:
                rows = list(csv.DictReader(f))
            return spark.createDataFrame(rows)

        if path.suffix.lower() == ".json":
            rows = json.loads(path.read_text())
            return spark.createDataFrame(rows)

        raise ValueError(f"Unsupported fixture type: {filename}")

    return _loader
