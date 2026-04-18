"""
transformation/profit_calculator.py
-------------------------------------
Core profit metric computation logic.

Computes per-transaction profitability:
    revenue           = selling_price × quantity
    total_cost        = (cost_price × quantity) + shipping_cost
    gross_profit      = revenue − total_cost − discount
    profit_margin_pct = (gross_profit / revenue) × 100
    is_profitable     = profit_margin_pct > 0

Also computes daily category-level and region-level aggregates.

Can be run standalone:
    python transformation/profit_calculator.py --env local
    python transformation/profit_calculator.py --env prod
"""

import argparse
import yaml
from datetime import datetime, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from ingestion.s3_reader import read_raw_transactions, get_batch_date
from transformation.cleaner import clean
from validation.expectations import validate
from warehouse.hive_writer import write_profit_metrics
from utils.spark_session import get_spark_session
from utils.logger import get_logger

logger = get_logger("profit_calculator")


# ─────────────────────────────────────────────
# Core Computation
# ─────────────────────────────────────────────

def compute_profit_metrics(df: DataFrame) -> DataFrame:
    """
    Computes per-transaction profit metrics.

    Args:
        df: Cleaned transactions DataFrame.

    Returns:
        DataFrame with profit metrics columns added.
    """
    logger.info("Computing profit metrics")

    df = df.withColumn(
        "revenue",
        F.round(F.col("selling_price") * F.col("quantity"), 2)
    ).withColumn(
        "total_cost",
        F.round((F.col("cost_price") * F.col("quantity")) + F.col("shipping_cost"), 2)
    ).withColumn(
        "gross_profit",
        F.round(F.col("revenue") - F.col("total_cost") - F.col("discount"), 2)
    ).withColumn(
        "profit_margin_pct",
        F.round(
            F.when(F.col("revenue") > 0,
                   (F.col("gross_profit") / F.col("revenue")) * 100
                   ).otherwise(0.0),
            4
        )
    ).withColumn(
        "is_profitable",
        F.col("profit_margin_pct") > 0
    ).withColumn(
        "processed_at",
        F.lit(datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
    )

    # Keep only warehouse columns in final order
    output_cols = [
        "transaction_id", "order_id", "product_id", "category", "region",
        "transaction_date", "quantity", "selling_price", "cost_price",
        "shipping_cost", "discount", "revenue", "total_cost",
        "gross_profit", "profit_margin_pct", "is_profitable", "processed_at"
    ]

    return df.select(output_cols)


def compute_category_summary(df: DataFrame) -> DataFrame:
    """
    Aggregates profit metrics by category and transaction_date.
    Useful for daily category-level profitability reporting.
    """
    return df.groupBy("transaction_date", "category", "region").agg(
        F.count("transaction_id").alias("transaction_count"),
        F.sum("revenue").alias("total_revenue"),
        F.sum("gross_profit").alias("total_gross_profit"),
        F.avg("profit_margin_pct").alias("avg_profit_margin_pct"),
        F.sum(F.when(F.col("is_profitable"), 1).otherwise(0)).alias("profitable_count"),
    ).withColumn(
        "profitability_rate_pct",
        F.round((F.col("profitable_count") / F.col("transaction_count")) * 100, 2)
    )


# ─────────────────────────────────────────────
# Entry Point
# ─────────────────────────────────────────────

def run(env: str = None):
    with open("config/config.yaml") as f:
        cfg = yaml.safe_load(f)

    if env:
        cfg["pipeline"]["environment"] = env

    batch_date = get_batch_date(cfg)
    logger.info("Pipeline started", batch_date=batch_date, env=cfg["pipeline"]["environment"])

    spark = get_spark_session(env=cfg["pipeline"]["environment"])

    # 1. Ingest
    raw_df = read_raw_transactions(spark, cfg)

    # 2. Clean
    clean_df = clean(raw_df)

    # 3. Validate
    validate(clean_df, cfg)

    # 4. Compute metrics
    metrics_df = compute_profit_metrics(clean_df)

    # 5. Write to warehouse
    write_profit_metrics(metrics_df, cfg, batch_date)

    logger.info("Pipeline complete", batch_date=batch_date)
    spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Profit Intelligence Pipeline")
    parser.add_argument("--env", type=str, default=None, help="local | prod")
    args = parser.parse_args()
    run(env=args.env)
