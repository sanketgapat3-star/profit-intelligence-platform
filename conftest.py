"""
tests/conftest.py
-----------------
Shared pytest fixtures for all unit tests.
Provides a local SparkSession that is reused across the test session.
"""

import pytest
from pyspark.sql import SparkSession


@pytest.fixture(scope="session")
def spark():
    """
    Creates a local SparkSession for the test session.
    Reused across all tests — created once, torn down after all tests complete.
    """
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("ProfitIntelligence-Tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    yield spark
    spark.stop()
