-- warehouse/ddl/create_tables.hql
-- Hive DDL for the Profit Intelligence Platform
-- Run this once to set up the warehouse schema.
-- Compatible with: Hive on EMR, AWS Glue Data Catalog, Amazon Athena

-- ─────────────────────────────────────────────
-- Create Database
-- ─────────────────────────────────────────────

CREATE DATABASE IF NOT EXISTS profit_intelligence
COMMENT 'Profit Intelligence Platform - computes per-transaction profitability'
LOCATION 's3://your-profit-intelligence-bucket/warehouse/';


-- ─────────────────────────────────────────────
-- Raw Transactions (staging table)
-- ─────────────────────────────────────────────

CREATE EXTERNAL TABLE IF NOT EXISTS profit_intelligence.raw_transactions (
    transaction_id   STRING    COMMENT 'Unique transaction identifier',
    order_id         STRING    COMMENT 'Order identifier',
    product_id       STRING    COMMENT 'Product SKU',
    category         STRING    COMMENT 'Product category',
    quantity         INT       COMMENT 'Units sold',
    selling_price    DOUBLE    COMMENT 'Price at which item was sold',
    cost_price       DOUBLE    COMMENT 'Cost to procure/manufacture',
    shipping_cost    DOUBLE    COMMENT 'Fulfillment and shipping cost',
    discount         DOUBLE    COMMENT 'Discount applied (absolute value)',
    region           STRING    COMMENT 'Geographic region'
)
PARTITIONED BY (
    transaction_date DATE      COMMENT 'Date of transaction - partition key'
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
    "separatorChar" = ",",
    "quoteChar"     = "\""
)
STORED AS TEXTFILE
LOCATION 's3://your-profit-intelligence-bucket/raw/transactions/'
TBLPROPERTIES (
    'skip.header.line.count' = '1',
    'classification'         = 'csv'
);


-- ─────────────────────────────────────────────
-- Profit Metrics (core output table)
-- ─────────────────────────────────────────────

CREATE EXTERNAL TABLE IF NOT EXISTS profit_intelligence.profit_metrics (
    transaction_id     STRING    COMMENT 'Unique transaction identifier',
    order_id           STRING    COMMENT 'Order identifier',
    product_id         STRING    COMMENT 'Product SKU',
    category           STRING    COMMENT 'Product category',
    quantity           INT       COMMENT 'Units sold',
    selling_price      DOUBLE    COMMENT 'Price at which item was sold',
    cost_price         DOUBLE    COMMENT 'Cost to procure/manufacture',
    shipping_cost      DOUBLE    COMMENT 'Fulfillment cost',
    discount           DOUBLE    COMMENT 'Discount applied',
    revenue            DOUBLE    COMMENT 'selling_price x quantity',
    total_cost         DOUBLE    COMMENT '(cost_price x quantity) + shipping_cost',
    gross_profit       DOUBLE    COMMENT 'revenue - total_cost - discount',
    profit_margin_pct  DOUBLE    COMMENT 'gross_profit / revenue * 100',
    is_profitable      BOOLEAN   COMMENT 'true if profit_margin_pct > 0',
    processed_at       TIMESTAMP COMMENT 'Pipeline run timestamp (UTC)'
)
PARTITIONED BY (
    transaction_date   DATE      COMMENT 'Date of transaction - partition key',
    region             STRING    COMMENT 'Geographic region - partition key'
)
STORED AS PARQUET
LOCATION 's3://your-profit-intelligence-bucket/warehouse/profit_metrics/'
TBLPROPERTIES (
    'parquet.compression' = 'SNAPPY',
    'classification'      = 'parquet'
);


-- ─────────────────────────────────────────────
-- Register partitions (run after each pipeline load)
-- ─────────────────────────────────────────────

MSCK REPAIR TABLE profit_intelligence.profit_metrics;


-- ─────────────────────────────────────────────
-- Verification queries
-- ─────────────────────────────────────────────

-- Check row counts by date
SELECT
    transaction_date,
    COUNT(*)                        AS transaction_count,
    ROUND(SUM(revenue), 2)          AS total_revenue,
    ROUND(SUM(gross_profit), 2)     AS total_profit,
    ROUND(AVG(profit_margin_pct), 2) AS avg_margin_pct
FROM profit_intelligence.profit_metrics
GROUP BY transaction_date
ORDER BY transaction_date DESC
LIMIT 10;
