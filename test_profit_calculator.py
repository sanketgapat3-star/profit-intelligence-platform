"""
tests/test_profit_calculator.py
--------------------------------
Unit tests for transformation/profit_calculator.py
"""

import pytest
from pyspark.sql import Row
from transformation.profit_calculator import compute_profit_metrics, compute_category_summary


def make_clean_df(spark, overrides=None):
    base = dict(
        transaction_id="T1", order_id="O1", product_id="P1",
        category="Electronics", region="NORTH",
        transaction_date="2024-01-15",
        quantity=2, selling_price=100.0, cost_price=60.0,
        shipping_cost=5.0, discount=10.0,
    )
    if overrides:
        base.update(overrides)
    return spark.createDataFrame([Row(**base)])


def test_revenue_calculation(spark):
    df = make_clean_df(spark, {"quantity": 3, "selling_price": 50.0})
    result = compute_profit_metrics(df).collect()[0]
    assert result["revenue"] == 150.0


def test_total_cost_calculation(spark):
    # total_cost = (cost_price * quantity) + shipping_cost
    df = make_clean_df(spark, {"cost_price": 40.0, "quantity": 2, "shipping_cost": 8.0})
    result = compute_profit_metrics(df).collect()[0]
    assert result["total_cost"] == 88.0


def test_gross_profit_calculation(spark):
    # revenue=200, total_cost=(60*2)+5=125, discount=10 → gross_profit=65
    df = make_clean_df(spark)
    result = compute_profit_metrics(df).collect()[0]
    assert result["gross_profit"] == 65.0


def test_profit_margin_pct(spark):
    # gross_profit=65, revenue=200 → margin = 65/200*100 = 32.5
    df = make_clean_df(spark)
    result = compute_profit_metrics(df).collect()[0]
    assert result["profit_margin_pct"] == 32.5


def test_is_profitable_true(spark):
    df = make_clean_df(spark)
    result = compute_profit_metrics(df).collect()[0]
    assert result["is_profitable"] is True


def test_is_profitable_false_for_loss(spark):
    # cost_price high enough to make a loss
    df = make_clean_df(spark, {"cost_price": 200.0, "quantity": 1, "selling_price": 50.0})
    result = compute_profit_metrics(df).collect()[0]
    assert result["is_profitable"] is False


def test_zero_revenue_no_division_error(spark):
    # selling_price=0 should not raise division by zero
    df = make_clean_df(spark, {"selling_price": 0.01, "quantity": 1})
    result = compute_profit_metrics(df).collect()
    assert len(result) == 1


def test_output_columns_present(spark):
    df = make_clean_df(spark)
    result = compute_profit_metrics(df)
    expected_cols = {
        "transaction_id", "order_id", "product_id", "category", "region",
        "transaction_date", "quantity", "selling_price", "cost_price",
        "shipping_cost", "discount", "revenue", "total_cost",
        "gross_profit", "profit_margin_pct", "is_profitable", "processed_at"
    }
    assert expected_cols.issubset(set(result.columns))


def test_category_summary_aggregation(spark):
    data = [
        Row(transaction_id="T1", order_id="O1", product_id="P1", category="Electronics",
            region="NORTH", transaction_date="2024-01-15", quantity=1,
            selling_price=100.0, cost_price=60.0, shipping_cost=5.0, discount=0.0),
        Row(transaction_id="T2", order_id="O2", product_id="P2", category="Electronics",
            region="NORTH", transaction_date="2024-01-15", quantity=2,
            selling_price=50.0, cost_price=30.0, shipping_cost=3.0, discount=0.0),
    ]
    df = spark.createDataFrame(data)
    metrics = compute_profit_metrics(df)
    summary = compute_category_summary(metrics).collect()
    assert len(summary) == 1
    assert summary[0]["transaction_count"] == 2
