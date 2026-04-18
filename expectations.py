"""
validation/expectations.py
---------------------------
Data quality validation using Great Expectations-style checks
implemented natively in PySpark (no GE dependency required).

Raises ValueError if any critical check fails, halting the pipeline
before bad data reaches the warehouse.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from utils.logger import get_logger

logger = get_logger("validator")


class ValidationError(Exception):
    """Raised when a critical data quality check fails."""
    pass


def _check_min_row_count(df: DataFrame, min_rows: int):
    count = df.count()
    if count < min_rows:
        raise ValidationError(
            f"Row count {count} is below minimum threshold {min_rows}"
        )
    logger.info("Row count check passed", count=count, min_required=min_rows)


def _check_null_rate(df: DataFrame, col_name: str, max_null_pct: float):
    total = df.count()
    null_count = df.filter(F.col(col_name).isNull()).count()
    null_pct = null_count / total if total > 0 else 0.0
    if null_pct > max_null_pct:
        raise ValidationError(
            f"Column '{col_name}' null rate {null_pct:.4f} exceeds max {max_null_pct}"
        )
    logger.info("Null rate check passed", column=col_name, null_pct=round(null_pct, 4))


def _check_value_range(df: DataFrame, col_name: str, min_val: float, max_val: float):
    out_of_range = df.filter(
        (F.col(col_name) < min_val) | (F.col(col_name) > max_val)
    ).count()
    if out_of_range > 0:
        raise ValidationError(
            f"Column '{col_name}' has {out_of_range} values outside [{min_val}, {max_val}]"
        )
    logger.info("Value range check passed", column=col_name, min=min_val, max=max_val)


def _check_no_duplicates(df: DataFrame, key_col: str):
    total = df.count()
    distinct = df.select(key_col).distinct().count()
    if total != distinct:
        raise ValidationError(
            f"Duplicate values found in '{key_col}': {total - distinct} duplicates"
        )
    logger.info("Duplicate check passed", column=key_col)


def validate(df: DataFrame, cfg: dict):
    """
    Runs all data quality checks against the cleaned DataFrame.
    Raises ValidationError on any failure — pipeline halts immediately.

    Checks performed:
        1. Minimum row count
        2. Null rate on transaction_id
        3. Null rate on selling_price
        4. selling_price must be >= 0
        5. No duplicate transaction_ids

    Args:
        df:  Cleaned transactions DataFrame.
        cfg: Loaded config.yaml dict.
    """
    val_cfg = cfg["validation"]
    logger.info("Running data quality validation")

    _check_min_row_count(df, val_cfg["min_row_count"])
    _check_null_rate(df, "transaction_id", val_cfg["max_null_pct_transaction_id"])
    _check_null_rate(df, "selling_price",  val_cfg["max_null_pct_selling_price"])
    _check_value_range(df, "selling_price", val_cfg["min_selling_price"], float("inf"))
    _check_no_duplicates(df, "transaction_id")

    logger.info("All validation checks passed")
