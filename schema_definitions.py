"""
ingestion/schema_definitions.py
---------------------------------
Explicit Spark schema definitions for all raw source datasets.
Defining schemas explicitly avoids costly schema inference on large S3 files.
"""

from pyspark.sql.types import (
    StructType, StructField,
    StringType, IntegerType, DoubleType, DateType, TimestampType
)

# Raw transactions landing from upstream source systems
RAW_TRANSACTION_SCHEMA = StructType([
    StructField("transaction_id",   StringType(),  nullable=False),
    StructField("order_id",         StringType(),  nullable=False),
    StructField("product_id",       StringType(),  nullable=False),
    StructField("category",         StringType(),  nullable=True),
    StructField("quantity",         IntegerType(), nullable=False),
    StructField("selling_price",    DoubleType(),  nullable=False),
    StructField("cost_price",       DoubleType(),  nullable=False),
    StructField("shipping_cost",    DoubleType(),  nullable=True),
    StructField("discount",         DoubleType(),  nullable=True),
    StructField("transaction_date", DateType(),    nullable=False),
    StructField("region",           StringType(),  nullable=True),
])

# Product dimension table (for enrichment joins)
PRODUCT_DIM_SCHEMA = StructType([
    StructField("product_id",    StringType(), nullable=False),
    StructField("product_name",  StringType(), nullable=True),
    StructField("category",      StringType(), nullable=True),
    StructField("sub_category",  StringType(), nullable=True),
    StructField("brand",         StringType(), nullable=True),
])
