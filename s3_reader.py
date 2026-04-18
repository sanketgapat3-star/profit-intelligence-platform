"""
ingestion/s3_reader.py
-----------------------
Reads raw transaction data from S3 into a Spark DataFrame.
Supports CSV, JSON, and Parquet formats.
"""

import yaml
from datetime import date, timedelta
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

from ingestion.schema_definitions import RAW_TRANSACTION_SCHEMA
from utils.logger import get_logger
from utils.s3_utils import build_s3_path

logger = get_logger("s3_reader")


def get_batch_date(cfg: dict) -> str:
    """
    Returns the batch date to process.
    Defaults to yesterday if not set in config.
    """
    batch_date = cfg["pipeline"].get("batch_date", "")
    if not batch_date:
        batch_date = (date.today() - timedelta(days=1)).strftime("%Y-%m-%d")
    return batch_date


def read_raw_transactions(spark: SparkSession, cfg: dict) -> DataFrame:
    """
    Reads raw transaction CSV files for the configured batch date from S3.

    Expects files at:
        s3://<bucket>/raw/transactions/transaction_date=YYYY-MM-DD/

    Args:
        spark: Active SparkSession.
        cfg:   Loaded config.yaml dict.

    Returns:
        Raw transactions DataFrame with enforced schema.
    """
    batch_date = get_batch_date(cfg)
    bucket = cfg["aws"]["s3_bucket"]
    prefix = cfg["aws"]["raw_prefix"]

    s3_path = build_s3_path(bucket, prefix, f"transaction_date={batch_date}")

    logger.info("Reading raw transactions", path=s3_path, batch_date=batch_date)

    df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("dateFormat", "yyyy-MM-dd")
        .schema(RAW_TRANSACTION_SCHEMA)
        .load(s3_path)
    )

    row_count = df.count()
    logger.info("Raw data loaded", row_count=row_count, batch_date=batch_date)

    return df
