"""
Bronze to Silver Batch Transformation Job
Supports both Native PyArrow (optimized for Windows/local environments without winutils errors)
and direct push to MinIO Silver Lakehouse (S3).

- Reads raw TomTom traffic JSON records from MinIO or local Bronze
- Flattens nested JSON structures
- Standardizes timestamps & timezones (UTC -> Asia/Ho_Chi_Minh)
- Applies data quality checks (filter nulls, speed > 0, confidence >= 0.5)
- Computes Speed Reduction Rate (SRR) and Travel Delay (TDT)
- Assigns congestion level classification
- Deduplicates on (point_id, timestamp_vn)
- Writes partitioned Parquet and uploads to MinIO lakehouse-silver
"""

import os
import sys
import json
import logging
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("BronzeToSilver")

PROJECT_ROOT = Path(__file__).resolve().parents[2]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
load_dotenv(PROJECT_ROOT / ".env")

from config.storage import (
    ensure_bucket_exists,
    get_bytes,
    get_s3_client,
    get_s3_config,
    list_keys,
    upload_file,
)


def read_latest_minio_flow_batch():
    s3_cfg = get_s3_config()
    bucket_bronze = s3_cfg["bucket_bronze"]
    client = get_s3_client(s3_cfg)
    object_pattern = re.compile(r"traffic_raw_(\d{8}_\d{6})\.json$")
    utc_today = datetime.now(timezone.utc).date()
    matching_objects = []
    for day_offset in (1, 0):
        batch_date = utc_today - timedelta(days=day_offset)
        prefix = f"tomtom/flow/{batch_date:%Y/%m/%d}/"
        matching_objects.extend(
            (match.group(1), key)
            for key in list_keys(client, bucket_bronze, prefix=prefix)
            if (match := object_pattern.search(key))
        )
    if not matching_objects:
        raise FileNotFoundError(
            f"No Flow Bronze batches found for {utc_today} or the previous day "
            f"in {bucket_bronze}."
        )

    batch_id, object_name = max(matching_objects)
    raw_data = json.loads(get_bytes(client, bucket_bronze, object_name).decode("utf-8"))
    logger.info("Reading latest Flow Bronze batch %s from %s", batch_id, object_name)
    return raw_data


read_latest_s3_flow_batch = read_latest_minio_flow_batch


def process_bronze_to_silver(
    input_json_path: str | None = None,
    output_parquet_dir: str = "data/silver_traffic_parquet",
    input_data: list[dict] | None = None,
) -> None:
    if input_data is None:
        if input_json_path is None:
            raise ValueError("Provide either input_json_path or input_data.")
        logger.info(f"Reading raw Bronze data from {input_json_path}...")
        with open(input_json_path, "r", encoding="utf-8") as f:
            raw_data = json.load(f)
    else:
        raw_data = input_data

    cleaned_rows = []
    for item in raw_data:
        meta = item.get("metadata", {})
        payload = item.get("payload", {})

        # 1. Filter only successful API responses
        if meta.get("status") != "SUCCESS" or not payload:
            continue

        flow = payload.get("flowSegmentData", {})
        if not flow:
            continue

        current_speed = float(flow.get("currentSpeed", 0.0))
        free_flow_speed = float(flow.get("freeFlowSpeed", 0.0))
        confidence = float(flow.get("confidence", 0.0))

        # 2. Data Quality Filtering
        if free_flow_speed <= 0 or current_speed < 0 or confidence < 0.5:
            continue

        # 3. Timestamp conversion & Timezone handling (UTC -> VN UTC+7)
        ingest_time_str = meta.get("ingestion_timestamp_utc")
        if ingest_time_str:
            dt_utc = datetime.fromisoformat(ingest_time_str)
            dt_vn = dt_utc.astimezone(timezone.utc).replace(tzinfo=None) + pd.Timedelta(hours=7)
        else:
            dt_vn = datetime.now()

        current_travel_time = int(flow.get("currentTravelTime", 0))
        free_flow_travel_time = int(flow.get("freeFlowTravelTime", 0))

        # 4. Derived Traffic Analytics Metrics
        # Speed Reduction Rate: ((freeFlowSpeed - currentSpeed) / freeFlowSpeed) * 100
        speed_reduction = round(((free_flow_speed - current_speed) / free_flow_speed) * 100.0, 2)
        travel_delay = current_travel_time - free_flow_travel_time

        if speed_reduction < 20:
            congestion_level = "LOW / FREE_FLOW"
        elif speed_reduction < 50:
            congestion_level = "MODERATE"
        else:
            congestion_level = "HEAVY / CONGESTED"

        cleaned_rows.append({
            "corridor_id": meta.get("corridor_id"),
            "corridor_name": meta.get("corridor_name"),
            "district": meta.get("district"),
            "point_id": meta.get("point_id"),
            "point_name": meta.get("point_name"),
            "latitude": meta.get("request_latitude"),
            "longitude": meta.get("request_longitude"),
            "frc": flow.get("frc"),
            "current_speed_kmh": current_speed,
            "free_flow_speed_kmh": free_flow_speed,
            "current_travel_time_sec": current_travel_time,
            "free_flow_travel_time_sec": free_flow_travel_time,
            "confidence": confidence,
            "road_closure": bool(flow.get("roadClosure", False)),
            "speed_reduction_ratio_pct": speed_reduction,
            "travel_delay_seconds": travel_delay,
            "congestion_level": congestion_level,
            "timestamp_vn": dt_vn
        })

    if not cleaned_rows:
        logger.warning("No valid records found after data quality cleaning.")
        return

    df = pd.DataFrame(cleaned_rows)

    # 5. Deduplication by (point_id, timestamp_vn)
    before_dedup = len(df)
    df = df.drop_duplicates(subset=["point_id", "timestamp_vn"])
    logger.info(f"Cleaned {len(df)} records (deduplicated {before_dedup - len(df)} duplicate records).")

    # 6. Save as Parquet partitioned by corridor_id
    os.makedirs(output_parquet_dir, exist_ok=True)
    table = pa.Table.from_pandas(df)
    pq.write_to_dataset(
        table,
        root_path=output_parquet_dir,
        partition_cols=["corridor_id"],
        compression="snappy"
    )
    logger.info(f"Partitioned Parquet written successfully to: {output_parquet_dir}")

    # 7. Upload to MinIO lakehouse-silver
    upload_silver_to_minio(output_parquet_dir)

def upload_silver_to_minio(parquet_dir: str):
    s3_cfg = get_s3_config()
    bucket_silver = s3_cfg["bucket_silver"]

    try:
        client = get_s3_client(s3_cfg)
        ensure_bucket_exists(client, bucket_silver)

        uploaded_count = 0
        for root, _, files in os.walk(parquet_dir):
            for file in files:
                if file.endswith(".parquet"):
                    local_path = os.path.join(root, file)
                    rel_path = os.path.relpath(local_path, parquet_dir).replace("\\", "/")
                    s3_path = f"traffic_flow/{rel_path}"
                    upload_file(client, bucket_silver, s3_path, local_path)
                    uploaded_count += 1

        logger.info(f"Uploaded {uploaded_count} Parquet files to S3: s3://{bucket_silver}/traffic_flow/")
    except Exception as e:
        logger.error(f"Failed to upload Silver Parquet to S3: {e}")
        if os.getenv("STRICT_OBJECT_STORAGE", "false").lower() == "true":
            raise


upload_silver_to_s3 = upload_silver_to_minio

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Transform TomTom Flow Bronze data to Silver")
    parser.add_argument("input_json_path", nargs="?", help="Local Bronze JSON input path")
    parser.add_argument(
        "output_parquet_dir",
        nargs="?",
        help="Output directory for Silver Parquet",
    )
    parser.add_argument(
        "--output",
        "--output-dir",
        dest="output_option",
        default=None,
        help="Output directory for Silver Parquet",
    )
    parser.add_argument(
        "--latest-minio-batch",
        "--latest-s3-batch",
        dest="latest_s3_batch",
        action="store_true",
        help="Read the latest Flow batch from today or the previous UTC day in S3 Bronze",
    )
    args = parser.parse_args()
    output_parquet_dir = (
        args.output_option
        or args.output_parquet_dir
        or "data/silver_traffic_parquet"
    )

    if args.latest_s3_batch:
        if args.input_json_path:
            parser.error("input_json_path cannot be used with --latest-minio-batch/--latest-s3-batch")
        bronze_data = read_latest_minio_flow_batch()
        process_bronze_to_silver(
            output_parquet_dir=output_parquet_dir,
            input_data=bronze_data,
        )
    else:
        input_path = args.input_json_path or "collector/sample_batch.json"
        process_bronze_to_silver(input_path, output_parquet_dir)
