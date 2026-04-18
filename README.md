# Profit Intelligence Platform

A production-grade, end-to-end data engineering platform that computes profitability metrics across millions of daily retail transactions using PySpark, Apache Hive, Apache Airflow, and AWS EMR.

---

## Architecture Overview

```
Raw Data (S3)
     │
     ▼
[Ingestion Layer]          ← PySpark on EMR: reads CSV/JSON/Parquet from S3
     │
     ▼
[Transformation Layer]     ← PySpark: cleans, enriches, computes profit metrics
     │
     ▼
[Validation Layer]         ← Great Expectations: data quality checks
     │
     ▼
[Warehouse Layer]          ← Hive tables on S3 (Parquet, partitioned)
     │
     ▼
[Orchestration]            ← Apache Airflow DAG: schedules full pipeline daily
```

---

## Project Structure

```
profit-intelligence-platform/
├── ingestion/
│   ├── s3_reader.py              # Reads raw data from S3 into Spark DataFrames
│   └── schema_definitions.py     # Source schema definitions
├── transformation/
│   ├── cleaner.py                # Null handling, deduplication, type casting
│   ├── enricher.py               # Joins with dimension tables (products, orders)
│   └── profit_calculator.py      # Core profit metric computation logic
├── validation/
│   └── expectations.py           # Great Expectations data quality suite
├── warehouse/
│   ├── hive_writer.py            # Writes Parquet output to Hive-compatible S3 paths
│   └── ddl/
│       └── create_tables.hql     # Hive DDL for all warehouse tables
├── orchestration/
│   └── profit_pipeline_dag.py    # Airflow DAG: full daily pipeline
├── utils/
│   ├── spark_session.py          # SparkSession factory (local + EMR modes)
│   ├── logger.py                 # Structured logging utility
│   └── s3_utils.py               # S3 helper functions
├── config/
│   ├── config.yaml               # Pipeline configuration (paths, thresholds)
│   └── emr_cluster.json          # AWS EMR cluster bootstrap config
├── scripts/
│   ├── bootstrap.sh              # EMR bootstrap script (installs dependencies)
│   ├── submit_job.sh             # spark-submit command for EMR
│   └── generate_mock_data.py     # Generates mock transaction data for testing
├── tests/
│   ├── test_cleaner.py
│   ├── test_profit_calculator.py
│   └── conftest.py
├── docs/
│   └── data_dictionary.md        # Field definitions for all tables
├── requirements.txt
├── .gitignore
└── README.md
```

---

## Quick Start

### 1. Prerequisites
- Python 3.9+
- AWS CLI configured (`aws configure`)
- Apache Airflow 2.7+
- Java 11 (for local PySpark)

### 2. Install dependencies
```bash
pip install -r requirements.txt
```

### 3. Configure the pipeline
Edit `config/config.yaml` with your S3 bucket names and AWS region.

### 4. Generate mock data and upload to S3
```bash
python scripts/generate_mock_data.py
aws s3 cp data/mock_transactions.csv s3://YOUR_BUCKET/raw/transactions/
```

### 5. Run locally (without EMR)
```bash
python transformation/profit_calculator.py --env local
```

### 6. Submit to AWS EMR
```bash
bash scripts/submit_job.sh
```

### 7. Trigger Airflow DAG
```bash
airflow dags trigger profit_intelligence_pipeline
```

---

## Data Model

### Input: `raw_transactions`
| Column | Type | Description |
|---|---|---|
| transaction_id | STRING | Unique transaction identifier |
| order_id | STRING | Order identifier |
| product_id | STRING | Product SKU |
| category | STRING | Product category |
| quantity | INT | Units sold |
| selling_price | DOUBLE | Price at which item was sold |
| cost_price | DOUBLE | Cost to procure/manufacture |
| shipping_cost | DOUBLE | Fulfilment/shipping cost |
| discount | DOUBLE | Discount applied (absolute) |
| transaction_date | DATE | Date of transaction |
| region | STRING | Geographic region |

### Output: `profit_metrics`
| Column | Type | Description |
|---|---|---|
| transaction_id | STRING | Unique identifier |
| order_id | STRING | Order identifier |
| product_id | STRING | Product SKU |
| category | STRING | Product category |
| region | STRING | Geographic region |
| transaction_date | DATE | Date |
| revenue | DOUBLE | selling_price × quantity |
| total_cost | DOUBLE | (cost_price × quantity) + shipping_cost |
| gross_profit | DOUBLE | revenue − total_cost − discount |
| profit_margin_pct | DOUBLE | gross_profit / revenue × 100 |
| is_profitable | BOOLEAN | profit_margin_pct > 0 |
| processed_at | TIMESTAMP | Pipeline run timestamp |

---

## AWS Infrastructure

| Service | Usage |
|---|---|
| S3 | Raw data landing zone + Hive warehouse storage |
| EMR | PySpark cluster for distributed processing |
| Airflow (MWAA) | Pipeline orchestration |
| Glue Catalog | Hive metastore |
| CloudWatch | EMR and pipeline monitoring |

---

## Key Features

- **Modular ETL** — each stage (ingest → transform → validate → load) is independently runnable
- **Great Expectations** — automated data quality checks before writing to warehouse
- **Partitioned Hive tables** — partitioned by `transaction_date` and `region` for query performance
- **Local + EMR modes** — run the full pipeline locally with mock data or on EMR at scale
- **Idempotent writes** — safe to re-run; overwrites existing partitions cleanly
- **Structured logging** — JSON logs compatible with CloudWatch

---

## Running Tests
```bash
pytest tests/ -v
```
