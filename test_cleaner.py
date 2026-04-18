"""
tests/test_cleaner.py
---------------------
Unit tests for transformation/cleaner.py
"""

import pytest
from pyspark.sql import Row
from transformation.cleaner import clean


def test_deduplication(spark):
    data = [
        Row(transaction_id="T1", order_id="O1", product_id="P1", category="Electronics",
            quantity=1, selling_price=100.0, cost_price=60.0,
            shipping_cost=5.0, discount=0.0, transaction_date="2024-01-01", region="NORTH"),
        # Duplicate
        Row(transaction_id="T1", order_id="O1", product_id="P1", category="Electronics",
            quantity=1, selling_price=100.0, cost_price=60.0,
            shipping_cost=5.0, discount=0.0, transaction_date="2024-01-01", region="NORTH"),
    ]
    df = spark.createDataFrame(data)
    result = clean(df)
    assert result.count() == 1


def test_null_filling(spark):
    data = [
        Row(transaction_id="T2", order_id="O2", product_id="P2", category=None,
            quantity=2, selling_price=50.0, cost_price=30.0,
            shipping_cost=None, discount=None, transaction_date="2024-01-01", region=None),
    ]
    df = spark.createDataFrame(data)
    result = clean(df).collect()[0]
    assert result["shipping_cost"] == 0.0
    assert result["discount"] == 0.0
    assert result["category"] == "UNKNOWN"
    assert result["region"] == "UNKNOWN"


def test_filters_zero_quantity(spark):
    data = [
        Row(transaction_id="T3", order_id="O3", product_id="P3", category="Books",
            quantity=0, selling_price=20.0, cost_price=10.0,
            shipping_cost=2.0, discount=0.0, transaction_date="2024-01-01", region="SOUTH"),
    ]
    df = spark.createDataFrame(data)
    result = clean(df)
    assert result.count() == 0


def test_filters_negative_selling_price(spark):
    data = [
        Row(transaction_id="T4", order_id="O4", product_id="P4", category="Books",
            quantity=1, selling_price=-5.0, cost_price=10.0,
            shipping_cost=2.0, discount=0.0, transaction_date="2024-01-01", region="EAST"),
    ]
    df = spark.createDataFrame(data)
    result = clean(df)
    assert result.count() == 0


def test_valid_record_passes(spark):
    data = [
        Row(transaction_id="T5", order_id="O5", product_id="P5", category="Sports",
            quantity=3, selling_price=80.0, cost_price=40.0,
            shipping_cost=7.0, discount=5.0, transaction_date="2024-01-01", region="WEST"),
    ]
    df = spark.createDataFrame(data)
    result = clean(df)
    assert result.count() == 1
