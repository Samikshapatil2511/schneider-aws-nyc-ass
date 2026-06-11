"""Shared test fixtures for the ETL test suite."""

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Provide a single SparkSession shared across all tests."""
    session = (
        SparkSession.builder
        .appName("DataQualityTest")
        .master("local[2]")
        .config("spark.sql.adaptive.enabled", "false")
        .getOrCreate()
    )
    yield session
    session.stop()
