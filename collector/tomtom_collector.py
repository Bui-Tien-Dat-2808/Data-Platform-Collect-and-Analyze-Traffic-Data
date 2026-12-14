import argparse
import os
import sys
import json
import time
import logging
from datetime import datetime, timezone
from pathlib import Path
import requests
from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger("TomTomCollector")

# Load environment variables
load_dotenv(PROJECT_ROOT / ".env")

TOMTOM_API_KEY = (os.getenv("TOMTOM_API_KEY") or "").strip()
KAFKA_TOPIC_TRAFFIC_RAW = os.getenv("KAFKA_TOPIC_TRAFFIC_RAW", "traffic.raw.tomtom")

FLOW_SEGMENT_URL = "https://api.tomtom.com/traffic/services/4/flowSegmentData/relative0/10/json"

def fetch_traffic_flow(lat: float, lon: float, api_key: str, max_retries: int = 3) -> dict:
    """
    Fetch traffic flow data for a specific coordinate from TomTom API.
    Includes retry mechanism with exponential backoff.
    """
    params = {
        "point": f"{lat},{lon}",
        "unit": "KMPH",
        "key": api_key
    }
    
    for attempt in range(1, max_retries + 1):
        try:
            start_time = time.time()
            response = requests.get(FLOW_SEGMENT_URL, params=params, timeout=10)
            elapsed_ms = round((time.time() - start_time) * 1000, 2)
            
            if response.status_code == 200:
                payload = response.json()
                return {
                    "status": "SUCCESS",
                    "http_status": 200,
                    "elapsed_ms": elapsed_ms,
                    "data": payload
                }
            elif response.status_code == 429:
                logger.warning(f"Rate limit exceeded (429). Retrying attempt {attempt}/{max_retries}...")
                time.sleep(2 ** attempt)
            else:
                logger.error(f"TomTom API HTTP {response.status_code}: {response.text}")
                return {
                    "status": "FAILED",
                    "http_status": response.status_code,
                    "elapsed_ms": elapsed_ms,
                    "error": response.text
                }
        except requests.exceptions.RequestException as e:
            logger.error(f"Connection error on attempt {attempt}: {str(e)}")
            time.sleep(1.5 * attempt)
            
    return {
        "status": "FAILED",
        "http_status": None,
        "elapsed_ms": None,
        "error": "Max retries reached without success."
    }

def save_json_atomic(path, payload, max_retries=3):
    """Write JSON atomically via a PID-scoped temp file and os.replace."""
    target_path = Path(path)
    target_path.parent.mkdir(parents=True, exist_ok=True)
    # Windows bind mounts reject O_TRUNC while another process holds the file open;
    # writing a temp file then renaming avoids truncating it in place.
    tmp_path = target_path.with_name(f"{target_path.name}.{os.getpid()}.tmp")
    for attempt in range(max_retries):
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(payload, f, ensure_ascii=False, indent=2)
            os.replace(tmp_path, target_path)
            return
        except OSError as error:
            if attempt == max_retries - 1:
                raise
            logger.warning(f"Saving {target_path.name} failed ({error}); retrying in 1s...")
            time.sleep(1)


def run_collector(config_path: str = "config/hanoi_corridors.json", direct_s3: bool | None = None):
    """
    Main ingestion execution loop across all configured monitoring points.
    Appends audit metadata for data lineage & lakehouse ingestion.
    """
    if not TOMTOM_API_KEY:
        raise ValueError("TOMTOM_API_KEY is not defined in environment variables or .env file.")

    cfg_file = Path(config_path)
    if not cfg_file.exists():
        cfg_file = PROJECT_ROOT / config_path

    with open(cfg_file, "r", encoding="utf-8") as f:
        config = json.load(f)

    use_direct_s3 = (
        bool(direct_s3)
        if direct_s3 is not None
        else os.getenv("DIRECT_S3", "false").strip().lower() in {"1", "true", "yes", "on"}
    )

    corridors = config.get("corridors", [])
    collected_records = []
    batch_datetime = datetime.now(timezone.utc)
    batch_timestamp = batch_datetime.isoformat()
    batch_id = batch_datetime.strftime("%Y%m%d_%H%M%S")

    logger.info(f"Starting ingestion cycle at {batch_timestamp} for {len(corridors)} corridors...")

    for corridor in corridors:
        c_id = corridor["corridor_id"]
        c_name = corridor["corridor_name"]
        district = corridor["district"]

        for point in corridor.get("monitoring_points", []):
            p_id = point["point_id"]
            p_name = point["name"]
            lat = point["latitude"]
            lon = point["longitude"]

            logger.info(f"Querying [{c_id}] Point: {p_name} ({lat}, {lon})...")
            result = fetch_traffic_flow(lat, lon, TOMTOM_API_KEY)

            record = {
                "metadata": {
                    "ingestion_timestamp_utc": batch_timestamp,
                    "collector_version": "1.0.0",
                    "source": "TomTom_Traffic_API_FlowSegment",
                    "corridor_id": c_id,
                    "corridor_name": c_name,
                    "district": district,
                    "point_id": p_id,
                    "point_name": p_name,
                    "request_latitude": lat,
                    "request_longitude": lon,
                    "latency_ms": result.get("elapsed_ms"),
                    "status": result.get("status")
                },
                "payload": result.get("data") if result.get("status") == "SUCCESS" else None,
                "error": result.get("error") if result.get("status") != "SUCCESS" else None
            }
            collected_records.append(record)
            time.sleep(0.3)  # Gentle pacing to prevent sudden quota burst

    logger.info(f"Cycle completed. Collected {len(collected_records)} raw records.")

    # Save local copy
    sample_file = PROJECT_ROOT / "collector" / "sample_batch.json"
    save_json_atomic(sample_file, collected_records)
    logger.info(f"Sample data persisted to {sample_file}")

    if use_direct_s3:
        from config.storage import (
            ensure_bucket_exists,
            get_s3_client,
            get_s3_config,
            put_bytes,
        )
        s3_cfg = get_s3_config()
        bucket_bronze = s3_cfg["bucket_bronze"]
        s3_client = get_s3_client(s3_cfg)
        ensure_bucket_exists(s3_client, bucket_bronze)

        object_key = (
            f"tomtom/flow/{batch_datetime.strftime('%Y/%m/%d')}/"
            f"traffic_raw_{batch_id}.json"
        )
        encoded = json.dumps(
            collected_records, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
        put_bytes(
            s3_client,
            bucket_bronze,
            object_key,
            encoded,
            content_type="application/json",
        )
        logger.info("Uploaded Flow batch %s directly to s3://%s/%s", batch_id, bucket_bronze, object_key)
    else:
        from collector.kafka_producer import publish_batch
        publish_batch(
            KAFKA_TOPIC_TRAFFIC_RAW,
            f"flow:{batch_id}",
            {
                "schema_version": 1,
                "data_type": "traffic_flow",
                "batch_id": batch_id,
                "payload": collected_records,
            },
        )
        logger.info("Published Flow batch %s to Kafka topic %s", batch_id, KAFKA_TOPIC_TRAFFIC_RAW)

    return collected_records


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="TomTom Hanoi Traffic Flow Collector")
    parser.add_argument("--config", default="config/hanoi_corridors.json", help="Path to hanoi_corridors.json")
    parser.add_argument(
        "--direct-s3",
        action="store_true",
        default=None,
        help="Upload Bronze JSON directly to S3 instead of Kafka",
    )
    args = parser.parse_args()
    records = run_collector(
        config_path=args.config,
        direct_s3=True if args.direct_s3 else None,
    )

