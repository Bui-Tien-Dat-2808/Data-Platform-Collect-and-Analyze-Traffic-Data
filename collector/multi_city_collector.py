"""
Multi-City Incident Collector (Hanoi, HCMC, Da Nang).
Polls TomTom Incident Details API for all configured cities,
tags city metadata, normalizes geometry/delays, and publishes batches to Kafka.
"""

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

# ----------------------------------------------------
# 1. CONFIGURATION
# ----------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
load_dotenv(PROJECT_ROOT / ".env")

TOMTOM_API_KEY = (os.getenv("TOMTOM_API_KEY") or "").strip()

KAFKA_TOPIC_TRAFFIC_RAW = os.getenv("KAFKA_TOPIC_TRAFFIC_RAW", "traffic.raw.tomtom")

API_URL = "https://api.tomtom.com/traffic/services/5/incidentDetails"
CONFIG_PATH = PROJECT_ROOT / "config" / "cities_config.json"
SAMPLE_OUTPUT_DIR = PROJECT_ROOT / "collector"

FIELDS = (
    "{incidents{type,geometry{type,coordinates},properties{"
    "id,iconCategory,magnitudeOfDelay,delay,length,from,to,"
    "events{description}"
    "}}}"
)

from config.constants import INCIDENT_TYPE_MAP as TYPE_MAP

# ----------------------------------------------------
# 2. LOGGING
# ----------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] MultiCityCollector: %(message)s"
)
logger = logging.getLogger("MultiCityCollector")

# ----------------------------------------------------
# 3. HELPER FUNCTIONS
# ----------------------------------------------------
def load_cities_config(config_path=CONFIG_PATH):
    with open(config_path, "r", encoding="utf-8") as file:
        return json.load(file)

def build_bbox_str(bbox):
    return f"{bbox['min_lon']},{bbox['min_lat']},{bbox['max_lon']},{bbox['max_lat']}"

def extract_coordinates(geometry):
    if not geometry:
        return None, None
    coordinates = geometry.get("coordinates")
    if not coordinates:
        return None, None
    geometry_type = geometry.get("type")

    try:
        if geometry_type == "Point":
            lon, lat = coordinates[0], coordinates[1]
        elif geometry_type == "LineString":
            lon, lat = coordinates[0][0], coordinates[0][1]
        else:
            return None, None
        return float(lon), float(lat)
    except (TypeError, ValueError, IndexError):
        return None, None

def normalize_incident(incident, city_id, city_name):
    properties = incident.get("properties") or {}
    geometry = incident.get("geometry") or {}
    longitude, latitude = extract_coordinates(geometry)
    events = properties.get("events") or []
    description = events[0].get("description") if events and isinstance(events[0], dict) else None

    return {
        "city_id": city_id,
        "city_name": city_name,
        "incident_id": properties.get("id"),
        "incident_type": properties.get("iconCategory"),
        "type_label": TYPE_MAP.get(properties.get("iconCategory"), "Unknown"),
        "magnitude": properties.get("magnitudeOfDelay"),
        "delay_seconds": properties.get("delay"),
        "length_m": properties.get("length"),
        "road_from": properties.get("from"),
        "road_to": properties.get("to"),
        "description": description,
        "longitude": longitude,
        "latitude": latitude,
        "geometry_type": geometry.get("type"),
        "geometry_coordinates": geometry.get("coordinates")
    }

def fetch_incidents(bbox_str, api_key, max_retries=3):
    params = {
        "key": api_key,
        "bbox": bbox_str,
        "fields": FIELDS,
        "timeValidityFilter": "present",
        "language": "en-GB"
    }

    for attempt in range(max_retries):
        try:
            response = requests.get(API_URL, params=params, timeout=20)
            if response.status_code == 200:
                return response.json()
            if response.status_code == 429:
                logger.warning(f"Rate limit 429 (Attempt {attempt + 1}/{max_retries})")
            else:
                response.raise_for_status()
        except requests.Timeout:
            logger.warning(f"Request timeout (Attempt {attempt + 1}/{max_retries})")
        except requests.RequestException as error:
            status_code = getattr(error.response, "status_code", None)
            if status_code != 429:
                logger.error(f"HTTP Error: {error}")
                raise
            logger.warning("TomTom API rate limit 429 via exception")

        if attempt < max_retries - 1:
            wait_seconds = 2 ** (attempt + 1)
            logger.info(f"Retrying in {wait_seconds}s...")
            time.sleep(wait_seconds)

    raise RuntimeError(f"Failed to fetch incidents after {max_retries} attempts.")

def save_json_atomic(path, payload, max_retries=3):
    # Windows bind mounts reject O_TRUNC while another process holds the file open
    # (OSError Errno 22); writing a temp file then renaming avoids truncating it.
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    for attempt in range(max_retries):
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(payload, f, ensure_ascii=False, indent=2)
            os.replace(tmp_path, path)
            return
        except OSError as error:
            if attempt == max_retries - 1:
                raise
            logger.warning(f"Saving {path.name} failed ({error}); retrying in 1s...")
            time.sleep(1)

# ----------------------------------------------------
# 4. MAIN COLLECTOR EXECUTION
# ----------------------------------------------------
def _is_direct_s3_enabled(direct_s3: bool | None = None) -> bool:
    if direct_s3 is not None:
        return bool(direct_s3)
    return os.getenv("DIRECT_S3", "false").strip().lower() in {"1", "true", "yes", "on"}


def run_multi_city_collector(
    config_path=CONFIG_PATH,
    include_all_tiers=False,
    direct_s3: bool | None = None,
):
    if not TOMTOM_API_KEY:
        raise ValueError("TOMTOM_API_KEY is not defined in environment variables or .env")

    all_cities = load_cities_config(config_path)
    cities = (
        all_cities
        if include_all_tiers
        else [city for city in all_cities if int(city.get("tier", 1)) == 1]
    )

    use_direct_s3 = _is_direct_s3_enabled(direct_s3)
    s3_client = None
    bucket_bronze = None
    publish_batch = None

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
    else:
        from collector.kafka_producer import publish_batch as kafka_publish_batch
        publish_batch = kafka_publish_batch

    all_city_results = {}
    failed_cities = []
    batch_timestamp = datetime.now(timezone.utc)
    ts_str = batch_timestamp.strftime("%Y%m%d_%H%M%S")

    logger.info(
        f"Starting Multi-City collection for {len(cities)} cities "
        f"(include_all_tiers={include_all_tiers}, mode={'direct-s3' if use_direct_s3 else 'kafka'})..."
    )

    for city in cities:
        c_id = city["city_id"]
        c_name = city["city_name"]
        try:
            bbox_str = build_bbox_str(city["bbox"])

            logger.info(f"Fetching incidents for {c_name} ({c_id}) [bbox={bbox_str}]...")
            raw_response = fetch_incidents(bbox_str, TOMTOM_API_KEY)
            incidents_raw = raw_response.get("incidents") or []

            incidents = [normalize_incident(item, c_id, c_name) for item in incidents_raw]
            logger.info(f"-> {c_name}: Found {len(incidents)} incidents.")

            city_payload = {
                "metadata": {
                    "city_id": c_id,
                    "city_name": c_name,
                    "ingestion_timestamp_utc": batch_timestamp.isoformat(),
                    "source": "TomTom Incident Details API",
                    "bbox": bbox_str,
                    "total_incidents": len(incidents)
                },
                "incidents": incidents,
                "raw_response": raw_response
            }

            if use_direct_s3:
                object_key = (
                    f"tomtom/incidents/city={c_id}/"
                    f"{batch_timestamp.strftime('%Y/%m/%d')}/"
                    f"incidents_{c_id}_{ts_str}.json"
                )
                encoded = json.dumps(
                    city_payload, ensure_ascii=False, separators=(",", ":")
                ).encode("utf-8")
                put_bytes(
                    s3_client,
                    bucket_bronze,
                    object_key,
                    encoded,
                    content_type="application/json",
                )
                logger.info(
                    "Uploaded %s incidents batch directly to s3://%s/%s",
                    c_id,
                    bucket_bronze,
                    object_key,
                )
            else:
                city_file = SAMPLE_OUTPUT_DIR / f"sample_incidents_{c_id.lower()}.json"
                save_json_atomic(city_file, city_payload)
                publish_batch(
                    KAFKA_TOPIC_TRAFFIC_RAW,
                    f"incidents:{c_id}:{ts_str}",
                    {
                        "schema_version": 1,
                        "data_type": "traffic_incidents",
                        "batch_id": ts_str,
                        "city_id": c_id,
                        "payload": city_payload,
                    },
                )
                logger.info("Published %s incidents batch to Kafka topic %s", c_id, KAFKA_TOPIC_TRAFFIC_RAW)

            all_city_results[c_id] = city_payload
        except Exception as exc:
            failed_cities.append(c_id)
            logger.exception("Failed collecting/publishing incidents for %s (%s): %s", c_name, c_id, exc)
        time.sleep(0.5)

    if cities and not all_city_results:
        raise RuntimeError(f"All cities failed incident collection: {', '.join(failed_cities)}")

    if not use_direct_s3:
        combined_file = SAMPLE_OUTPUT_DIR / "sample_incidents.json"
        save_json_atomic(combined_file, all_city_results)

    if failed_cities:
        logger.warning(
            "Multi-City ingestion completed with partial failures (succeeded=%s, failed=%s).",
            list(all_city_results.keys()),
            failed_cities,
        )
    else:
        logger.info("Multi-City ingestion cycle completed successfully!")
    return all_city_results

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Multi-city TomTom incident collector")
    parser.add_argument(
        "--all-tiers",
        action="store_true",
        help="Collect both Tier 1 and Tier 2 cities instead of Tier 1 only",
    )
    parser.add_argument(
        "--direct-s3",
        action="store_true",
        default=None,
        help="Upload Bronze JSON directly to S3 instead of Kafka",
    )
    args = parser.parse_args()
    run_multi_city_collector(
        include_all_tiers=args.all_tiers,
        direct_s3=True if args.direct_s3 else None,
    )
