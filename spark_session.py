"""
utils/spark_session.py
----------------------
SparkSession factory that supports both local development and AWS EMR modes.
Reads config from config.yaml automatically.
"""

import yaml
from pyspark.sql import SparkSession


def get_spark_session(app_name: str = None, env: str = None) -> SparkSession:
    """
    Returns a configured SparkSession.

    In local mode: runs in-process with reduced parallelism.
    In prod mode: connects to the EMR cluster with tuned settings
                  and Glue catalog as Hive metastore.

    Args:
        app_name: Override the application name from config.
        env:      Override the environment ('local' | 'prod').

    Returns:
        SparkSession
    """
    with open("config/config.yaml") as f:
        cfg = yaml.safe_load(f)

    environment = env or cfg["pipeline"]["environment"]
    name = app_name or cfg["pipeline"]["app_name"]
    spark_cfg = cfg["spark"]

    builder = (
        SparkSession.builder
        .appName(name)
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
    )

    if environment == "local":
        builder = (
            builder
            .master("local[*]")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.driver.memory", "2g")
        )
    else:
        # EMR / prod: use Glue Data Catalog as Hive metastore
        builder = (
            builder
            .config("spark.executor.memory", spark_cfg["executor_memory"])
            .config("spark.executor.cores", str(spark_cfg["executor_cores"]))
            .config("spark.driver.memory", spark_cfg["driver_memory"])
            .config("spark.sql.shuffle.partitions", str(spark_cfg["shuffle_partitions"]))
            .config(
                "hive.metastore.client.factory.class",
                "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory"
            )
            .enableHiveSupport()
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
