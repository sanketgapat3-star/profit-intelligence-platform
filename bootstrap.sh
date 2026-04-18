#!/bin/bash
# scripts/bootstrap.sh
# --------------------
# EMR Bootstrap Action: runs on every node before Spark starts.
# Installs Python dependencies required by the PySpark job.

set -e

echo "Starting bootstrap: installing Python dependencies..."

sudo python3 -m pip install --upgrade pip
sudo python3 -m pip install \
    pyyaml==6.0.1 \
    boto3==1.34.0 \
    great-expectations==0.18.8

echo "Bootstrap complete."
