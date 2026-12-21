"""
OpenWeatherMap 2.5 Collector for all 63 Vietnamese provinces.
Fetches current weather (plus 3-hour forecast for Tier 1 or --forecast-all),
respects OpenWeatherMap 60 req/min free rate limit, optionally writes Bronze
JSON to S3 (--direct-s3), and upserts into PostgreSQL stg_weather_observations.
"""

import argparse
import json
import logging
import os
import sys
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

import requests
from dotenv import load_dotenv
from psycopg2.extras import execute_values

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

load_dotenv(PROJECT_ROOT / ".env")

from config.db_config import connect_postgres

VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")
CITIES_CONFIG_PATH = PROJECT_ROOT / "config" / "cities_config.json"
OPENWEATHER_CURRENT_URL = "https://api.openweathermap.org/data/2.5/weather"
OPENWEATHER_FORECAST_URL = "https://api.openweathermap.org/data/2.5/forecast"

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] WeatherCollector: %(message)s",
)
logger = logging.getLogger("WeatherCollector")


class SlidingWindowRateLimiter:
    """Thread-safe sliding-window rate limiter to stay under 60 OpenWeather calls/min."""

    def __init__(self, max_calls: int = 55, window_seconds: float = 60.0):
        self.max_calls = max(1, int(max_calls))
        self.window_seconds = float(window_seconds)
        self._lock = threading.Lock()
        self._timestamps: deque[float] = deque()

    def acquire(self) -> None:
        while True:
            sleep_for = 0.0
            with self._lock:
                now = time.monotonic()
                cutoff = now - self.window_seconds
                while self._timestamps and self._timestamps[0] <= cutoff:
                    self._timestamps.popleft()
                if len(self._timestamps) < self.max_calls:
                    self._timestamps.append(now)
                    return
                sleep_for = (self._timestamps[0] + self.window_seconds) - now + 0.05
            if sleep_for > 0:
                time.sleep(min(sleep_for, 5.0))


def load_cities(config_path: Path = CITIES_CONFIG_PATH, tier1_only: bool = False) -> List[Dict[str, Any]]:
    """Load province catalog from config/cities_config.json."""
    cities = json.loads(Path(config_path).read_text(encoding="utf-8"))
    if tier1_only:
        cities = [c for c in cities if int(c.get("tier", 1)) == 1]
    return cities


def _request_with_retry(
    url: str,
    params: Dict[str, Any],
    limiter: Optional[SlidingWindowRateLimiter],
    max_retries: int = 2,
) -> Dict[str, Any]:
    last_exc: Optional[Exception] = None
    for attempt in range(max_retries):
        if limiter is not None:
            limiter.acquire()
        try:
            resp = requests.get(url, params=params, timeout=12)
            if resp.status_code == 429:
                last_exc = RuntimeError(f"HTTP 429 Too Many Requests for {url}")
                wait = 2.0 * (attempt + 1)
                logger.warning("OpenWeatherMap 429 rate limit; sleeping %.1fs", wait)
                time.sleep(wait)
                continue
            resp.raise_for_status()
            return resp.json()
        except requests.RequestException as exc:
            last_exc = exc
            if attempt < max_retries - 1:
                time.sleep(1.0)
    raise RuntimeError(f"OpenWeatherMap request failed for {url}: {last_exc}")


def _extract_forecast_summary(forecast_payload: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    if not isinstance(forecast_payload, dict):
        return {
            "forecast_rain_3h_mm": None,
            "forecast_temp_3h_c": None,
            "forecast_weather_main": None,
        }
    slots = forecast_payload.get("list") or []
    if not slots:
        return {
            "forecast_rain_3h_mm": None,
            "forecast_temp_3h_c": None,
            "forecast_weather_main": None,
        }
    rain_values = [
        float(((slot.get("rain") or {}).get("3h")) or 0.0)
        for slot in slots
        if isinstance(slot, dict)
    ]
    first = slots[0] if isinstance(slots[0], dict) else {}
    first_main = first.get("main") or {}
    first_weather = (first.get("weather") or [{}])[0]
    return {
        "forecast_rain_3h_mm": round(max(rain_values, default=0.0), 2),
        "forecast_temp_3h_c": (
            float(first_main["temp"]) if first_main.get("temp") is not None else None
        ),
        "forecast_weather_main": first_weather.get("main"),
    }


def normalize_weather_record(
    city: Dict[str, Any],
    current_payload: Dict[str, Any],
    forecast_payload: Optional[Dict[str, Any]],
    observed_utc: datetime,
) -> Dict[str, Any]:
    """Normalize OpenWeatherMap current + forecast JSON into a staging row."""
    observed_vn = observed_utc.astimezone(VN_TZ)
    main = current_payload.get("main") or {}
    wind = current_payload.get("wind") or {}
    clouds = current_payload.get("clouds") or {}
    rain = current_payload.get("rain") or {}
    weather_list = current_payload.get("weather") or [{}]
    weather = weather_list[0] if isinstance(weather_list[0], dict) else {}

    forecast_summary = _extract_forecast_summary(forecast_payload)

    return {
        "city_id": str(city["city_id"]).strip().upper(),
        "city_name": str(city["city_name"]).strip(),
        "observed_at_utc": observed_utc,
        "observed_at_vn": observed_vn,
        "temp_c": float(main["temp"]) if main.get("temp") is not None else None,
        "feels_like_c": float(main["feels_like"]) if main.get("feels_like") is not None else None,
        "humidity_pct": int(main["humidity"]) if main.get("humidity") is not None else None,
        "pressure_hpa": int(main["pressure"]) if main.get("pressure") is not None else None,
        "wind_speed_ms": float(wind["speed"]) if wind.get("speed") is not None else None,
        "visibility_m": int(current_payload["visibility"]) if current_payload.get("visibility") is not None else None,
        "clouds_pct": int(clouds["all"]) if clouds.get("all") is not None else None,
        "rain_1h_mm": float(rain.get("1h") or 0.0),
        "weather_main": weather.get("main"),
        "weather_desc": weather.get("description"),
        "weather_icon": weather.get("icon"),
        "forecast_rain_3h_mm": forecast_summary["forecast_rain_3h_mm"],
        "forecast_temp_3h_c": forecast_summary["forecast_temp_3h_c"],
        "forecast_weather_main": forecast_summary["forecast_weather_main"],
        "dt": observed_vn.date(),
    }


def _fetch_city_weather(
    city: Dict[str, Any],
    api_key: str,
    observed_utc: datetime,
    include_forecast: bool,
    limiter: Optional[SlidingWindowRateLimiter],
) -> tuple[Dict[str, Any], Dict[str, Any]]:
    lat, lon = city["center"]
    base_params = {
        "lat": lat,
        "lon": lon,
        "units": "metric",
        "lang": "vi",
        "appid": api_key,
    }
    current_payload = _request_with_retry(OPENWEATHER_CURRENT_URL, base_params, limiter)
    forecast_payload = None
    if include_forecast:
        forecast_params = {**base_params, "cnt": 2}
        forecast_payload = _request_with_retry(OPENWEATHER_FORECAST_URL, forecast_params, limiter)

    record = normalize_weather_record(city, current_payload, forecast_payload, observed_utc)
    raw_entry = {
        "city_id": record["city_id"],
        "city_name": record["city_name"],
        "observed_at_utc": observed_utc.isoformat(),
        "current": current_payload,
        "forecast": forecast_payload,
    }
    return record, raw_entry


def ensure_weather_table(cur) -> None:
    cur.execute(
        """
        CREATE TABLE IF NOT EXISTS stg_weather_observations (
            city_id VARCHAR(20) NOT NULL,
            city_name VARCHAR(100) NOT NULL,
            observed_at_utc TIMESTAMPTZ NOT NULL,
            observed_at_vn TIMESTAMPTZ NOT NULL,
            temp_c DOUBLE PRECISION,
            feels_like_c DOUBLE PRECISION,
            humidity_pct INTEGER,
            pressure_hpa INTEGER,
            wind_speed_ms DOUBLE PRECISION,
            visibility_m INTEGER,
            clouds_pct INTEGER,
            rain_1h_mm DOUBLE PRECISION DEFAULT 0.0,
            weather_main VARCHAR(50),
            weather_desc VARCHAR(150),
            weather_icon VARCHAR(20),
            forecast_rain_3h_mm DOUBLE PRECISION,
            forecast_temp_3h_c DOUBLE PRECISION,
            forecast_weather_main VARCHAR(50),
            dt DATE NOT NULL,
            PRIMARY KEY (city_id, observed_at_utc)
        );
        CREATE INDEX IF NOT EXISTS idx_stg_weather_city_observed
            ON stg_weather_observations (city_id, observed_at_utc DESC);
        """
    )


def upsert_weather_observations(records: List[Dict[str, Any]]) -> int:
    """Persist normalized weather observations to PostgreSQL stg_weather_observations."""
    if not records:
        return 0
    cols = [
        "city_id",
        "city_name",
        "observed_at_utc",
        "observed_at_vn",
        "temp_c",
        "feels_like_c",
        "humidity_pct",
        "pressure_hpa",
        "wind_speed_ms",
        "visibility_m",
        "clouds_pct",
        "rain_1h_mm",
        "weather_main",
        "weather_desc",
        "weather_icon",
        "forecast_rain_3h_mm",
        "forecast_temp_3h_c",
        "forecast_weather_main",
        "dt",
    ]
    values = [tuple(r[col] for col in cols) for r in records]
    sql = f"""
        INSERT INTO stg_weather_observations ({", ".join(cols)})
        VALUES %s
        ON CONFLICT (city_id, observed_at_utc) DO UPDATE SET
            temp_c = EXCLUDED.temp_c,
            feels_like_c = EXCLUDED.feels_like_c,
            humidity_pct = EXCLUDED.humidity_pct,
            pressure_hpa = EXCLUDED.pressure_hpa,
            wind_speed_ms = EXCLUDED.wind_speed_ms,
            visibility_m = EXCLUDED.visibility_m,
            clouds_pct = EXCLUDED.clouds_pct,
            rain_1h_mm = EXCLUDED.rain_1h_mm,
            weather_main = EXCLUDED.weather_main,
            weather_desc = EXCLUDED.weather_desc,
            weather_icon = EXCLUDED.weather_icon,
            forecast_rain_3h_mm = EXCLUDED.forecast_rain_3h_mm,
            forecast_temp_3h_c = EXCLUDED.forecast_temp_3h_c,
            forecast_weather_main = EXCLUDED.forecast_weather_main;
    """
    conn = connect_postgres()
    try:
        with conn.cursor() as cur:
            ensure_weather_table(cur)
            execute_values(cur, sql, values, page_size=100)
        conn.commit()
        logger.info("Upserted %d weather observations into stg_weather_observations.", len(values))
        return len(values)
    finally:
        conn.close()


def run_weather_collector(
    config_path: Path = CITIES_CONFIG_PATH,
    tier1_only: bool = False,
    forecast_all: bool = False,
    direct_s3: Optional[bool] = None,
    skip_db: bool = False,
    max_calls_per_minute: int = 55,
) -> List[Dict[str, Any]]:
    """Collect weather for configured provinces, write Bronze JSON if --direct-s3, and upsert DB."""
    api_key = (os.getenv("OPENWEATHER_API_KEY") or "").strip()
    if not api_key:
        logger.warning("OPENWEATHER_API_KEY is not configured; skipping weather collection cleanly.")
        return []

    use_direct_s3 = (
        bool(direct_s3)
        if direct_s3 is not None
        else os.getenv("DIRECT_S3", "false").strip().lower() in {"1", "true", "yes", "on"}
    )

    cities = load_cities(config_path=config_path, tier1_only=tier1_only)
    observed_utc = datetime.now(timezone.utc)
    ts_str = observed_utc.strftime("%Y%m%d_%H%M%S")
    limiter = SlidingWindowRateLimiter(max_calls=max_calls_per_minute, window_seconds=60.0)

    records: List[Dict[str, Any]] = []
    raw_batch: List[Dict[str, Any]] = []
    failed_cities: List[str] = []

    logger.info(
        "Starting OpenWeatherMap collection for %d provinces (tier1_only=%s, forecast_all=%s, direct_s3=%s)...",
        len(cities),
        tier1_only,
        forecast_all,
        use_direct_s3,
    )

    with ThreadPoolExecutor(max_workers=4) as executor:
        future_map = {
            executor.submit(
                _fetch_city_weather,
                city,
                api_key,
                observed_utc,
                forecast_all or int(city.get("tier", 1)) == 1,
                limiter,
            ): city
            for city in cities
        }
        for future in as_completed(future_map):
            city = future_map[future]
            try:
                record, raw_entry = future.result()
                records.append(record)
                raw_batch.append(raw_entry)
            except Exception as exc:
                failed_cities.append(city["city_id"])
                logger.warning("Weather fetch failed for %s: %s", city["city_id"], exc)

    if cities and not records:
        raise RuntimeError(f"All weather requests failed ({len(failed_cities)} cities).")

    if use_direct_s3 and raw_batch:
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
        object_key = f"openweather/{observed_utc.strftime('%Y/%m/%d')}/weather_batch_{ts_str}.json"
        encoded = json.dumps(raw_batch, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        put_bytes(s3_client, bucket_bronze, object_key, encoded, content_type="application/json")
        logger.info("Uploaded weather Bronze batch to s3://%s/%s", bucket_bronze, object_key)

    if not skip_db and records:
        upsert_weather_observations(records)

    logger.info(
        "Weather collection completed (succeeded=%d, failed=%d).",
        len(records),
        len(failed_cities),
    )
    return records


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="OpenWeatherMap 2.5 multi-province weather collector")
    parser.add_argument("--config", default=str(CITIES_CONFIG_PATH), help="Path to cities_config.json")
    parser.add_argument("--tier1-only", action="store_true", help="Fetch weather for Tier 1 cities only")
    parser.add_argument("--forecast-all", action="store_true", help="Fetch 3h forecast for all provinces")
    parser.add_argument(
        "--direct-s3",
        action="store_true",
        default=None,
        help="Upload Bronze JSON batch directly to S3",
    )
    parser.add_argument("--skip-db", action="store_true", help="Skip Postgres upsert")
    args = parser.parse_args()

    run_weather_collector(
        config_path=Path(args.config),
        tier1_only=args.tier1_only,
        forecast_all=args.forecast_all,
        direct_s3=True if args.direct_s3 else None,
        skip_db=args.skip_db,
    )
