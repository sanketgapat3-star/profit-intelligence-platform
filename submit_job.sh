#!/bin/bash
# scripts/submit_job.sh
# ----------------------
# Submits the Profit Intelligence PySpark job to AWS EMR.
# Packages the project, uploads to S3, creates a cluster, and runs the job.
#
# Usage:
#   bash scripts/submit_job.sh
#   bash scripts/submit_job.sh --date 2024-01-15    # specific batch date
#
# Prerequisites:
#   - AWS CLI configured (aws configure)
#   - S3 bucket created and set in config/config.yaml
#   - EMR roles exist: EMR_EC2_DefaultRole, EMR_DefaultRole

set -e

# ── Config ──────────────────────────────────────────────────────────────
BUCKET="your-profit-intelligence-bucket"        # ← replace with your bucket
REGION="us-east-1"
BATCH_DATE="${1:-$(date -d 'yesterday' '+%Y-%m-%d')}"
SCRIPTS_PREFIX="scripts"
CLUSTER_CONFIG="config/emr_cluster.json"

echo "========================================"
echo " Profit Intelligence Pipeline"
echo " Batch Date : $BATCH_DATE"
echo " S3 Bucket  : $BUCKET"
echo "========================================"

# ── Step 1: Package and upload project to S3 ────────────────────────────
echo "[1/4] Packaging project..."
zip -r /tmp/profit_intelligence.zip . \
    --exclude "*.git*" \
    --exclude "data/*" \
    --exclude "__pycache__/*" \
    --exclude "*.pyc" \
    --exclude "tests/*"

echo "[1/4] Uploading package to S3..."
aws s3 cp /tmp/profit_intelligence.zip \
    "s3://${BUCKET}/scripts/profit_intelligence.zip" \
    --region "$REGION"

aws s3 cp transformation/profit_calculator.py \
    "s3://${BUCKET}/scripts/profit_calculator.py" \
    --region "$REGION"

aws s3 cp scripts/bootstrap.sh \
    "s3://${BUCKET}/scripts/bootstrap.sh" \
    --region "$REGION"

# ── Step 2: Create EMR Cluster ───────────────────────────────────────────
echo "[2/4] Creating EMR cluster..."
CLUSTER_ID=$(aws emr create-cluster \
    --cli-input-json file://${CLUSTER_CONFIG} \
    --region "$REGION" \
    --query 'JobFlowId' \
    --output text)

echo "      Cluster ID: $CLUSTER_ID"

# ── Step 3: Add Spark Step ───────────────────────────────────────────────
echo "[3/4] Submitting Spark job..."
STEP_ID=$(aws emr add-steps \
    --cluster-id "$CLUSTER_ID" \
    --region "$REGION" \
    --steps "[{
        \"Name\": \"ProfitIntelligencePipeline\",
        \"ActionOnFailure\": \"TERMINATE_CLUSTER\",
        \"HadoopJarStep\": {
            \"Jar\": \"command-runner.jar\",
            \"Args\": [
                \"spark-submit\",
                \"--deploy-mode\", \"cluster\",
                \"--executor-memory\", \"4g\",
                \"--executor-cores\", \"2\",
                \"--num-executors\", \"8\",
                \"--py-files\", \"s3://${BUCKET}/scripts/profit_intelligence.zip\",
                \"s3://${BUCKET}/scripts/profit_calculator.py\",
                \"--env\", \"prod\"
            ]
        }
    }]" \
    --query 'StepIds[0]' \
    --output text)

echo "      Step ID: $STEP_ID"

# ── Step 4: Wait for completion ──────────────────────────────────────────
echo "[4/4] Waiting for job to complete (polling every 60s)..."
aws emr wait step-complete \
    --cluster-id "$CLUSTER_ID" \
    --step-id "$STEP_ID" \
    --region "$REGION"

STATUS=$(aws emr describe-step \
    --cluster-id "$CLUSTER_ID" \
    --step-id "$STEP_ID" \
    --region "$REGION" \
    --query 'Step.Status.State' \
    --output text)

echo "========================================"
if [ "$STATUS" == "COMPLETED" ]; then
    echo " Job SUCCEEDED for batch date: $BATCH_DATE"
else
    echo " Job FAILED with status: $STATUS"
    echo " Check logs: s3://${BUCKET}/emr-logs/${CLUSTER_ID}/steps/${STEP_ID}/"
    exit 1
fi
echo "========================================"
