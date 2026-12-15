"""
Sync monitored cities catalog from config/cities_config.json into PostgreSQL stg_cities.
Acts as the single source of truth feeding dbt dim_city and the web API.
"""

import json
import logging
import math
import sys
from pathlib import Path
from typing import Any, Dict, List

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.db_config import connect_postgres

DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "cities_config.json"
MAX_TOMTOM_BBOX_KM2 = 10000.0
VALID_REGIONS = ("Miền Bắc", "Miền Trung", "Miền Nam")

load_dotenv(PROJECT_ROOT / ".env")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] SyncCities: %(message)s",
)
logger = logging.getLogger("SyncCities")


def bbox_area_km2(bbox: Dict[str, Any]) -> float:
    """Compute approximate rectangular bounding-box area in km^2."""
    min_lon = float(bbox["min_lon"])
    min_lat = float(bbox["min_lat"])
    max_lon = float(bbox["max_lon"])
    max_lat = float(bbox["max_lat"])
    if max_lon <= min_lon or max_lat <= min_lat:
        raise ValueError(f"Invalid bounding box coordinates: {bbox}")

    mid_lat_rad = math.radians((min_lat + max_lat) / 2.0)
    height_km = (max_lat - min_lat) * 111.32
    width_km = (max_lon - min_lon) * 111.32 * math.cos(mid_lat_rad)
    return width_km * height_km


def load_and_validate_cities(config_path: Path = DEFAULT_CONFIG_PATH) -> List[Dict[str, Any]]:
    """Load and validate all city entries from cities_config.json."""
    with open(config_path, "r", encoding="utf-8") as f:
        cities = json.load(f)

    if not isinstance(cities, list) or not cities:
        raise ValueError("cities_config.json must be a non-empty JSON list.")

    seen_ids = set()
    validated = []
    for entry in cities:
        city_id = str(entry.get("city_id", "")).strip().upper()
        city_name = str(entry.get("city_name", "")).strip()
        region = str(entry.get("region") or "Miền Bắc").strip()
        center = entry.get("center")
        zoom = int(entry.get("zoom", 12))
        tier = int(entry.get("tier", 1))
        bbox = entry.get("bbox")

        if not city_id or not city_name:
            raise ValueError(f"City entry missing city_id or city_name: {entry}")
        if city_id in seen_ids:
            raise ValueError(f"Duplicate city_id in cities_config.json: {city_id}")
        seen_ids.add(city_id)

        if region not in VALID_REGIONS:
            raise ValueError(
                f"City {city_id} has invalid region={region!r}; expected one of {VALID_REGIONS}."
            )
        if not isinstance(center, list) or len(center) != 2:
            raise ValueError(f"City {city_id} must define center [lat, lon].")
        if tier not in (1, 2):
            raise ValueError(f"City {city_id} has invalid tier={tier}; expected 1 or 2.")
        if not isinstance(bbox, dict):
            raise ValueError(f"City {city_id} missing bbox.")

        area_km2 = bbox_area_km2(bbox)
        if area_km2 > MAX_TOMTOM_BBOX_KM2:
            raise ValueError(
                f"City {city_id} bbox area ({area_km2:.1f} km^2) exceeds TomTom 10,000 km^2 limit."
            )

        validated.append({
            "city_id": city_id,
            "city_name": city_name,
            "region": region,
            "center_latitude": float(center[0]),
            "center_longitude": float(center[1]),
            "default_zoom": zoom,
            "tier": tier,
            "min_lon": float(bbox["min_lon"]),
            "min_lat": float(bbox["min_lat"]),
            "max_lon": float(bbox["max_lon"]),
            "max_lat": float(bbox["max_lat"]),
        })

    return validated


def sync_cities_to_postgres(config_path: Path = DEFAULT_CONFIG_PATH) -> int:
    """Upsert cities_config.json entries into PostgreSQL table stg_cities."""
    cities = load_and_validate_cities(config_path)

    conn = connect_postgres()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS stg_cities (
                    city_id VARCHAR(20) PRIMARY KEY,
                    city_name VARCHAR(100) NOT NULL,
                    region VARCHAR(30) NOT NULL DEFAULT 'Miền Bắc',
                    center_latitude DOUBLE PRECISION NOT NULL,
                    center_longitude DOUBLE PRECISION NOT NULL,
                    default_zoom INTEGER NOT NULL DEFAULT 12,
                    tier INTEGER NOT NULL DEFAULT 1,
                    min_lon DOUBLE PRECISION NOT NULL,
                    min_lat DOUBLE PRECISION NOT NULL,
                    max_lon DOUBLE PRECISION NOT NULL,
                    max_lat DOUBLE PRECISION NOT NULL
                );
                ALTER TABLE stg_cities
                    ADD COLUMN IF NOT EXISTS region VARCHAR(30) NOT NULL DEFAULT 'Miền Bắc';
            """)

            upsert_sql = """
                INSERT INTO stg_cities (
                    city_id, city_name, region, center_latitude, center_longitude,
                    default_zoom, tier, min_lon, min_lat, max_lon, max_lat
                )
                VALUES (
                    %(city_id)s, %(city_name)s, %(region)s, %(center_latitude)s, %(center_longitude)s,
                    %(default_zoom)s, %(tier)s, %(min_lon)s, %(min_lat)s, %(max_lon)s, %(max_lat)s
                )
                ON CONFLICT (city_id) DO UPDATE SET
                    city_name = EXCLUDED.city_name,
                    region = EXCLUDED.region,
                    center_latitude = EXCLUDED.center_latitude,
                    center_longitude = EXCLUDED.center_longitude,
                    default_zoom = EXCLUDED.default_zoom,
                    tier = EXCLUDED.tier,
                    min_lon = EXCLUDED.min_lon,
                    min_lat = EXCLUDED.min_lat,
                    max_lon = EXCLUDED.max_lon,
                    max_lat = EXCLUDED.max_lat;
            """
            for city in cities:
                cur.execute(upsert_sql, city)

            active_ids = [city["city_id"] for city in cities]
            cur.execute("SELECT to_regclass('public.fact_traffic_incidents');")
            has_fact_incidents = bool(cur.fetchone()[0])
            if has_fact_incidents:
                cur.execute(
                    """
                    DELETE FROM stg_cities
                    WHERE NOT (city_id = ANY(%s))
                      AND NOT EXISTS (
                          SELECT 1
                          FROM fact_traffic_incidents f
                          WHERE f.city_id = stg_cities.city_id
                      );
                    """,
                    (active_ids,),
                )
            else:
                cur.execute(
                    "DELETE FROM stg_cities WHERE NOT (city_id = ANY(%s));",
                    (active_ids,),
                )
        conn.commit()
        logger.info("Synchronized %d cities into stg_cities.", len(cities))
        return len(cities)
    finally:
        conn.close()


if __name__ == "__main__":
    sync_cities_to_postgres()
