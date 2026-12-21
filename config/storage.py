"""Unified S3-compatible object storage adapter for RustFS, MinIO, and Cloudflare R2."""

import logging
import os
from pathlib import Path
from typing import Optional

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")

logger = logging.getLogger("ObjectStorage")


def _parse_bool(value: Optional[str], default: bool = True) -> bool:
    if value is None or value.strip() == "":
        return default
    return value.strip().lower() in {"1", "true", "yes", "on"}


def get_s3_config() -> dict:
    """Resolve S3 configuration from S3_* env vars with MINIO_* fallbacks."""
    endpoint_url = (os.getenv("S3_ENDPOINT_URL") or "").strip()
    if not endpoint_url:
        minio_endpoint = (os.getenv("MINIO_ENDPOINT") or "http://localhost:9000").strip()
        if "://" not in minio_endpoint:
            endpoint_url = f"http://{minio_endpoint}"
        else:
            endpoint_url = minio_endpoint

    access_key_id = (
        os.getenv("S3_ACCESS_KEY_ID")
        or os.getenv("MINIO_ACCESS_KEY")
        or ""
    ).strip()
    secret_access_key = (
        os.getenv("S3_SECRET_ACCESS_KEY")
        or os.getenv("MINIO_SECRET_KEY")
        or ""
    ).strip()
    region = (os.getenv("S3_REGION") or "auto").strip()
    bucket_bronze = (
        os.getenv("S3_BUCKET_BRONZE")
        or os.getenv("MINIO_BUCKET_BRONZE")
        or "lakehouse-bronze"
    ).strip()
    bucket_silver = (
        os.getenv("S3_BUCKET_SILVER")
        or os.getenv("MINIO_BUCKET_SILVER")
        or "lakehouse-silver"
    ).strip()
    auto_create_bucket = _parse_bool(os.getenv("S3_AUTO_CREATE_BUCKET"), default=True)

    return {
        "endpoint_url": endpoint_url,
        "access_key_id": access_key_id,
        "secret_access_key": secret_access_key,
        "region": region,
        "bucket_bronze": bucket_bronze,
        "bucket_silver": bucket_silver,
        "auto_create_bucket": auto_create_bucket,
    }


def get_s3_client(config: Optional[dict] = None):
    """Create a path-style SigV4 boto3 S3 client."""
    cfg = config or get_s3_config()
    if not cfg["access_key_id"] or not cfg["secret_access_key"]:
        raise ValueError(
            "S3_ACCESS_KEY_ID/S3_SECRET_ACCESS_KEY (or MINIO_ACCESS_KEY/MINIO_SECRET_KEY) "
            "must be configured."
        )

    return boto3.client(
        "s3",
        endpoint_url=cfg["endpoint_url"],
        aws_access_key_id=cfg["access_key_id"],
        aws_secret_access_key=cfg["secret_access_key"],
        region_name=cfg["region"] or "auto",
        config=Config(
            signature_version="s3v4",
            s3={"addressing_style": "path"},
            retries={"max_attempts": 3, "mode": "standard"},
            connect_timeout=10,
            read_timeout=30,
        ),
    )


def ensure_bucket_exists(client, bucket: str) -> None:
    """
    Ensure the target bucket exists when S3_AUTO_CREATE_BUCKET is enabled.
    Treats 403 AccessDenied from restricted R2 object tokens as non-fatal.
    """
    cfg = get_s3_config()
    if not cfg["auto_create_bucket"]:
        return

    try:
        client.head_bucket(Bucket=bucket)
        return
    except ClientError as exc:
        error_code = str(exc.response.get("Error", {}).get("Code", ""))
        http_status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")

        if http_status == 403 or error_code in {"403", "AccessDenied", "Forbidden"}:
            logger.warning(
                "head_bucket returned 403/AccessDenied for bucket '%s'; "
                "assuming bucket already exists for object-scoped credentials.",
                bucket,
            )
            return

        if http_status != 404 and error_code not in {"404", "NoSuchBucket", "NotFound"}:
            raise

    region = cfg["region"]
    try:
        if region in {"", "us-east-1", "auto"}:
            client.create_bucket(Bucket=bucket)
        else:
            client.create_bucket(
                Bucket=bucket,
                CreateBucketConfiguration={"LocationConstraint": region},
            )
        logger.info("Created S3 bucket: %s", bucket)
    except ClientError as exc:
        error_code = str(exc.response.get("Error", {}).get("Code", ""))
        http_status = exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode")
        if error_code in {"BucketAlreadyOwnedByYou", "BucketAlreadyExists"}:
            return
        if http_status == 403 or error_code in {"403", "AccessDenied", "Forbidden"}:
            logger.warning(
                "create_bucket returned 403/AccessDenied for bucket '%s'; "
                "continuing assuming bucket exists.",
                bucket,
            )
            return
        raise


def put_bytes(
    client,
    bucket: str,
    key: str,
    data: bytes,
    content_type: str = "application/octet-stream",
) -> None:
    """Upload raw bytes to an S3 object key."""
    client.put_object(
        Bucket=bucket,
        Key=key,
        Body=data,
        ContentType=content_type,
    )


def get_bytes(client, bucket: str, key: str) -> bytes:
    """Download an S3 object and return its raw bytes."""
    response = client.get_object(Bucket=bucket, Key=key)
    body = response["Body"]
    try:
        return body.read()
    finally:
        body.close()


def upload_file(
    client,
    bucket: str,
    key: str,
    file_path,
    content_type: Optional[str] = None,
) -> None:
    """Upload a local file to an S3 object key."""
    extra_args = {"ContentType": content_type} if content_type else None
    if extra_args:
        client.upload_file(str(file_path), bucket, key, ExtraArgs=extra_args)
    else:
        client.upload_file(str(file_path), bucket, key)


def list_keys(client, bucket: str, prefix: str = "") -> list[str]:
    """List all object keys under a bucket prefix using a paginator."""
    paginator = client.get_paginator("list_objects_v2")
    keys: list[str] = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            key = item.get("Key")
            if key:
                keys.append(key)
    return keys
