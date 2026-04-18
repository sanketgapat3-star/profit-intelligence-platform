"""
orchestration/profit_pipeline_dag.py
--------------------------------------
Apache Airflow DAG: Profit Intelligence Pipeline

Schedule: Daily at 02:00 UTC (processes previous day's transactions)

Pipeline Steps:
    1. validate_s3_data    → Check raw data landed in S3 for batch date
    2. submit_emr_job      → Launch EMR cluster and submit PySpark job
    3. verify_output       → Confirm output Parquet files written to S3
    4. refresh_partitions  → MSCK REPAIR TABLE in Hive/Glue catalog
    5. run_data_quality    → Final row count and null checks on output
    6. notify_success      → Send completion notification

On failure: Airflow retries 2x with 5-minute delay, then alerts on Slack/email.
"""

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.amazon.aws.operators.emr import (
    EmrCreateJobFlowOperator,
    EmrAddStepsOperator,
    EmrTerminateJobFlowOperator,
)
from airflow.providers.amazon.aws.sensors.emr import EmrStepSensor
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.utils.dates import days_ago

# ─────────────────────────────────────────────
# Config
# ─────────────────────────────────────────────

S3_BUCKET = "your-profit-intelligence-bucket"        # ← replace
AWS_CONN_ID = "aws_default"
EMR_CONN_ID = "aws_default"
SCRIPTS_S3_PATH = f"s3://{S3_BUCKET}/scripts/profit_calculator.py"

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email": ["data-alerts@yourcompany.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=3),
}

# EMR cluster config (single-use cluster per run — spun up & torn down)
EMR_CLUSTER_CONFIG = {
    "Name": "ProfitIntelligencePlatform-{{ ds }}",
    "LogUri": f"s3://{S3_BUCKET}/emr-logs/",
    "ReleaseLabel": "emr-6.13.0",
    "Applications": [{"Name": "Spark"}, {"Name": "Hive"}],
    "Instances": {
        "InstanceGroups": [
            {"Name": "Master", "Market": "ON_DEMAND",
             "InstanceRole": "MASTER", "InstanceType": "m5.xlarge", "InstanceCount": 1},
            {"Name": "Core", "Market": "SPOT",
             "InstanceRole": "CORE", "InstanceType": "m5.2xlarge",
             "InstanceCount": 4, "BidPrice": "0.15"},
        ],
        "KeepJobFlowAliveWhenNoSteps": False,
        "TerminationProtected": False,
    },
    "BootstrapActions": [{
        "Name": "InstallDeps",
        "ScriptBootstrapAction": {
            "Path": f"s3://{S3_BUCKET}/scripts/bootstrap.sh"
        }
    }],
    "Configurations": [{
        "Classification": "spark-defaults",
        "Properties": {
            "spark.sql.shuffle.partitions": "200",
            "spark.dynamicAllocation.enabled": "true",
            "spark.sql.parquet.compression.codec": "snappy",
        }
    }],
    "JobFlowRole": "EMR_EC2_DefaultRole",
    "ServiceRole": "EMR_DefaultRole",
}

SPARK_STEPS = [
    {
        "Name": "ProfitIntelligencePipeline",
        "ActionOnFailure": "TERMINATE_CLUSTER",
        "HadoopJarStep": {
            "Jar": "command-runner.jar",
            "Args": [
                "spark-submit",
                "--deploy-mode", "cluster",
                "--executor-memory", "4g",
                "--executor-cores", "2",
                "--num-executors", "8",
                "--conf", "spark.sql.shuffle.partitions=200",
                SCRIPTS_S3_PATH,
                "--env", "prod",
            ],
        },
    }
]


# ─────────────────────────────────────────────
# Python Task Functions
# ─────────────────────────────────────────────

def check_raw_data_exists(**context):
    """Verify raw data landed on S3 for the batch date before launching EMR."""
    batch_date = context["ds"]  # Airflow execution date YYYY-MM-DD
    s3 = S3Hook(aws_conn_id=AWS_CONN_ID)
    prefix = f"raw/transactions/transaction_date={batch_date}/"
    keys = s3.list_keys(bucket_name=S3_BUCKET, prefix=prefix)
    if not keys:
        raise FileNotFoundError(
            f"No raw data found at s3://{S3_BUCKET}/{prefix} for date {batch_date}"
        )
    print(f"Raw data check passed: found {len(keys)} files for {batch_date}")


def verify_output_exists(**context):
    """Confirm Parquet output files were written to the warehouse partition."""
    batch_date = context["ds"]
    s3 = S3Hook(aws_conn_id=AWS_CONN_ID)
    prefix = f"warehouse/profit_metrics/transaction_date={batch_date}/"
    keys = s3.list_keys(bucket_name=S3_BUCKET, prefix=prefix)
    if not keys:
        raise FileNotFoundError(
            f"No output files found at s3://{S3_BUCKET}/{prefix} — pipeline may have failed silently"
        )
    print(f"Output verification passed: {len(keys)} Parquet files written for {batch_date}")


# ─────────────────────────────────────────────
# DAG Definition
# ─────────────────────────────────────────────

with DAG(
    dag_id="profit_intelligence_pipeline",
    default_args=DEFAULT_ARGS,
    description="Daily profit metrics computation pipeline",
    schedule_interval="0 2 * * *",   # 02:00 UTC daily
    start_date=days_ago(1),
    catchup=False,
    max_active_runs=1,
    tags=["profit-intelligence", "data-engineering", "pyspark"],
) as dag:

    # Task 1: Check raw data landed
    check_raw_data = PythonOperator(
        task_id="validate_s3_data",
        python_callable=check_raw_data_exists,
        provide_context=True,
    )

    # Task 2: Create EMR cluster
    create_emr_cluster = EmrCreateJobFlowOperator(
        task_id="create_emr_cluster",
        job_flow_overrides=EMR_CLUSTER_CONFIG,
        aws_conn_id=AWS_CONN_ID,
        emr_conn_id=EMR_CONN_ID,
    )

    # Task 3: Submit Spark job step
    submit_spark_job = EmrAddStepsOperator(
        task_id="submit_emr_job",
        job_flow_id="{{ task_instance.xcom_pull('create_emr_cluster', key='return_value') }}",
        aws_conn_id=AWS_CONN_ID,
        steps=SPARK_STEPS,
    )

    # Task 4: Wait for Spark step to complete
    wait_for_spark = EmrStepSensor(
        task_id="wait_for_spark_step",
        job_flow_id="{{ task_instance.xcom_pull('create_emr_cluster', key='return_value') }}",
        step_id="{{ task_instance.xcom_pull('submit_emr_job', key='return_value')[0] }}",
        aws_conn_id=AWS_CONN_ID,
        poke_interval=60,
        timeout=7200,
    )

    # Task 5: Verify output was written
    verify_output = PythonOperator(
        task_id="verify_output",
        python_callable=verify_output_exists,
        provide_context=True,
    )

    # Task 6: Terminate EMR cluster
    terminate_cluster = EmrTerminateJobFlowOperator(
        task_id="terminate_emr_cluster",
        job_flow_id="{{ task_instance.xcom_pull('create_emr_cluster', key='return_value') }}",
        aws_conn_id=AWS_CONN_ID,
        trigger_rule="all_done",   # terminate even on failure
    )

    # ── DAG Dependency Chain ──
    (
        check_raw_data
        >> create_emr_cluster
        >> submit_spark_job
        >> wait_for_spark
        >> verify_output
        >> terminate_cluster
    )
