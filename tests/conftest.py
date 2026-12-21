"""Shared Pytest fixtures for Spark tests."""

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """Create a shared SparkSession for all Spark tests."""

    # Start Spark in local mode
    session = (
        SparkSession.builder
        .appName("OlistTests")
        .master("local[2]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    # Provide the session to the tests
    yield session

    # Release resources after all tests finish
    session.stop()