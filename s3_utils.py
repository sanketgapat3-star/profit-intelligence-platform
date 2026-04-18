"""
utils/s3_utils.py
-----------------
Helper functions for S3 operations used across the pipeline.
"""

import boto3
from botocore.exceptions import ClientError
from utils.logger import get_logger

logger = get_logger("s3_utils")


def get_s3_client(region: str = "us-east-1"):
    return boto3.client("s3", region_name=region)


def path_exists(bucket: str, prefix: str, region: str = "us-east-1") -> bool:
    """Check if any objects exist under the given S3 prefix."""
    s3 = get_s3_client(region)
    response = s3.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
    return response.get("KeyCount", 0) > 0


def upload_file(local_path: str, bucket: str, s3_key: str, region: str = "us-east-1"):
    """Upload a local file to S3."""
    s3 = get_s3_client(region)
    try:
        s3.upload_file(local_path, bucket, s3_key)
        logger.info("Uploaded file to S3", local_path=local_path, s3_key=s3_key)
    except ClientError as e:
        logger.error("Failed to upload file", error=str(e), local_path=local_path)
        raise


def delete_prefix(bucket: str, prefix: str, region: str = "us-east-1"):
    """Delete all objects under a given S3 prefix (for idempotent overwrites)."""
    s3 = get_s3_client(region)
    paginator = s3.get_paginator("list_objects_v2")
    deleted = 0
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        objects = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
        if objects:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": objects})
            deleted += len(objects)
    logger.info("Deleted S3 objects", prefix=prefix, count=deleted)


def build_s3_path(bucket: str, *parts: str) -> str:
    """Build a clean s3:// path from parts."""
    key = "/".join(p.strip("/") for p in parts if p)
    return f"s3://{bucket}/{key}"
