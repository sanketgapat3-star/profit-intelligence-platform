"""
warehouse/hive_writer.py
------------------------
Writes computed profit metrics to the Hive-compatible data warehouse on S3.

- Output format: Parquet (Snappy compressed)
- Partitioned by: transaction_date, region
- Write mode: overwrite partition (idempotent - safe to re-run)
- Compatible with: AWS Glue Data Catalog + Athena + Hive on EMR
"""

import yaml
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from utils.logger import get_logger
from utils.s3_utils import build_s3_path

logger = get_logger("hive_writer")


def write_profit_metrics(df: DataFrame, cfg: dict, batch_date: str):
    """
    Writes profit metrics DataFrame to the Hive warehouse on S3
    as partitioned Parquet files.

    Partition scheme: transaction_date= / region=
    This enables efficient partition pruning in Hive/Athena queries like:
        WHERE transaction_date = '2024-01-15' AND region = 'WEST'

    Args:
        df:          Profit metrics DataFrame (output of profit_calculator).
        cfg:         Loaded config.yaml dict.
        batch_date:  Date string 'YYYY-MM-DD' for the current batch.
    """
    bucket = cfg["aws"]["s3_bucket"]
    prefix = cfg["aws"]["warehouse_prefix"]
    database = cfg["hive"]["database"]
    table = cfg["hive"]["output_table"]

    output_path = build_s3_path(bucket, prefix)

    logger.info(
        "Writing profit metrics to warehouse",
        path=output_path,
        batch_date=batch_date,
        partition_cols=["transaction_date", "region"]
    )

    row_count = df.count()

    (
        df.write
        .format("parquet")
        .mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("transaction_date", "region")
        .save(output_path)
    )

    logger.info(
        "Write complete",
        rows_written=row_count,
        table=f"{database}.{table}",
        path=output_path
    )

    # Register/refresh Hive partition metadata (EMR only)
    _refresh_hive_partitions(df, database, table, output_path)


def _refresh_hive_partitions(df: DataFrame, database: str, table: str, path: str):
    """
    Runs MSCK REPAIR TABLE to register new partitions in Hive/Glue metastore.
    Only runs in environments where Hive support is enabled.
    """
    try:
        spark = df.sparkSession
        spark.sql(f"USE {database}")
        spark.sql(f"MSCK REPAIR TABLE {table}")
        logger.info("Hive partitions refreshed", table=f"{database}.{table}")
    except Exception as e:
        # In local mode, Hive support may not be enabled — log and continue
        logger.warning(
            "Could not refresh Hive partitions (expected in local mode)",
            error=str(e)
        )
