"""
transformation/cleaner.py
--------------------------
Cleans raw transaction data:
  - Drops duplicates on transaction_id
  - Fills nulls with safe defaults
  - Casts and validates critical columns
  - Filters out clearly corrupt records
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from utils.logger import get_logger

logger = get_logger("cleaner")


def clean(df: DataFrame) -> DataFrame:
    """
    Applies all cleaning steps to raw transactions DataFrame.

    Steps:
        1. Deduplicate on transaction_id (keep first occurrence)
        2. Fill null shipping_cost and discount with 0
        3. Fill null category and region with 'UNKNOWN'
        4. Drop records where quantity <= 0 or selling_price <= 0
        5. Drop records where cost_price < 0

    Args:
        df: Raw transactions DataFrame.

    Returns:
        Cleaned DataFrame.
    """
    before = df.count()
    logger.info("Starting cleaning", input_rows=before)

    # Step 1: Deduplicate
    df = df.dropDuplicates(["transaction_id"])
    after_dedup = df.count()
    logger.info("After deduplication", rows=after_dedup, dropped=before - after_dedup)

    # Step 2: Fill numeric nulls
    df = df.fillna({
        "shipping_cost": 0.0,
        "discount": 0.0,
    })

    # Step 3: Fill categorical nulls
    df = df.fillna({
        "category": "UNKNOWN",
        "region": "UNKNOWN",
    })

    # Step 4: Filter corrupt records
    df = df.filter(
        (F.col("quantity") > 0) &
        (F.col("selling_price") > 0) &
        (F.col("cost_price") >= 0)
    )

    after_filter = df.count()
    logger.info(
        "Cleaning complete",
        output_rows=after_filter,
        total_dropped=before - after_filter
    )

    return df
