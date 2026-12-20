"""
On-demand Tier 2 city incident fetcher with TTL caching and singleflight locking.
Keeps TomTom API quota low by polling Tier 1 cities on schedule while fetching
Tier 2 provinces only when requested by users (and caching results in PostgreSQL).
"""

from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
import logging
import os
from pathlib import Path
import threading
from typing import Any, Dict, List, Optional
from zoneinfo import ZoneInfo

import psycopg2
from psycopg2.extras import execute_values
import requests

from config.constants import INCIDENT_TYPE_MAP
from web.database import get_db_connection, release_db_connection

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CITIES_CONFIG_PATH = PROJECT_ROOT / "config" / "cities_config.json"
TOMTOM_INCIDENTS_URL = "https://api.tomtom.com/traffic/services/5/incidentDetails"
INCIDENT_FIELDS = (
    "{incidents{type,geometry{type,coordinates},properties{"
    "id,iconCategory,magnitudeOfDelay,delay,length,from,to,"
    "events{description}"
    "}}}"
)
VN_TZ = ZoneInfo("Asia/Ho_Chi_Minh")

logger = logging.getLogger("TrafficOnDemand")

_cities_cache: Optional[Dict[str, Dict[str, Any]]] = None
_cities_lock = threading.Lock()
_city_locks: Dict[str, threading.Lock] = {}
_city_locks_guard = threading.Lock()
_last_checked_utc: Dict[str, datetime] = {}
_memory_daily_quota: Dict[date, int] = {}
_quota_lock = threading.Lock()


def get_cache_ttl_minutes() -> int:
    """Return configured Tier 2 cache TTL in minutes."""
    raw = os.getenv("ON_DEMAND_CACHE_TTL_MINUTES", "10").strip()
    try:
        return max(1, int(raw))
    except ValueError:
        return 10


def get_tier1_stale_minutes() -> int:
    """Return staleness threshold (minutes) before Tier 1 falls back to live TomTom fetch."""
    raw = os.getenv("TIER1_STALE_FALLBACK_MINUTES", "15").strip()
    try:
        return max(1, int(raw))
    except ValueError:
        return 15


def get_daily_limit() -> int:
    """Return daily Tier 2 on-demand TomTom request budget."""
    raw = os.getenv("ON_DEMAND_DAILY_LIMIT", "300").strip()
    try:
        return max(0, int(raw))
    except ValueError:
        return 300


def _consume_daily_quota(now_utc: datetime) -> bool:
    """Atomically check and increment the daily Tier 2 TomTom request counter."""
    limit = get_daily_limit()
    if limit <= 0:
        logger.warning("On-demand TomTom quota disabled (ON_DEMAND_DAILY_LIMIT=%d).", limit)
        return False

    quota_date_vn = now_utc.astimezone(VN_TZ).date()
    conn = None
    had_error = False
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE TABLE IF NOT EXISTS on_demand_quota_log (
                    quota_date_vn DATE PRIMARY KEY,
                    request_count INT NOT NULL DEFAULT 0,
                    updated_at_utc TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                """
            )
            cur.execute(
                """
                INSERT INTO on_demand_quota_log (quota_date_vn, request_count, updated_at_utc)
                VALUES (%s, 1, NOW())
                ON CONFLICT (quota_date_vn) DO UPDATE
                SET request_count = on_demand_quota_log.request_count + 1,
                    updated_at_utc = NOW()
                WHERE on_demand_quota_log.request_count < %s
                RETURNING request_count;
                """,
                (quota_date_vn, limit),
            )
            row = cur.fetchone()
        conn.commit()
        if row is None:
            with _quota_lock:
                _memory_daily_quota[quota_date_vn] = limit
            logger.warning(
                "On-demand Tier 2 daily TomTom limit reached (%d/%d for %s).",
                limit,
                limit,
                quota_date_vn,
            )
            return False
        with _quota_lock:
            _memory_daily_quota[quota_date_vn] = int(row[0])
        return True
    except Exception as err:
        had_error = True
        if conn is not None:
            try:
                conn.rollback()
            except Exception:
                pass
        logger.warning(
            "Postgres on-demand quota check failed (%s); falling back to in-memory counter.",
            err,
        )
        with _quota_lock:
            current = _memory_daily_quota.get(quota_date_vn, 0)
            if current >= limit:
                logger.warning(
                    "On-demand Tier 2 in-memory daily limit reached (%d/%d for %s).",
                    current,
                    limit,
                    quota_date_vn,
                )
                return False
            _memory_daily_quota[quota_date_vn] = current + 1
            return True
    finally:
        if conn is not None:
            try:
                release_db_connection(conn, close=had_error)
            except Exception:
                pass


def load_cities_map(config_path: Path = CITIES_CONFIG_PATH) -> Dict[str, Dict[str, Any]]:
    """Load city configurations keyed by uppercase city_id."""
    global _cities_cache
    with _cities_lock:
        if _cities_cache is not None and config_path == CITIES_CONFIG_PATH:
            return _cities_cache
        with open(config_path, "r", encoding="utf-8") as f:
            cities = json.load(f)
        mapping = {
            str(entry["city_id"]).strip().upper(): entry
            for entry in cities
            if entry.get("city_id")
        }
        if config_path == CITIES_CONFIG_PATH:
            _cities_cache = mapping
        return mapping


def get_city_config(city_id: str) -> Optional[Dict[str, Any]]:
    """Return city metadata from cities_config.json for city_id."""
    return load_cities_map().get(str(city_id).strip().upper())


def _get_city_lock(city_id: str) -> threading.Lock:
    with _city_locks_guard:
        if city_id not in _city_locks:
            _city_locks[city_id] = threading.Lock()
        return _city_locks[city_id]


def _extract_point(geometry: Dict[str, Any]) -> tuple[Optional[float], Optional[float]]:
    coords = geometry.get("coordinates") if isinstance(geometry, dict) else None
    geom_type = geometry.get("type") if isinstance(geometry, dict) else None
    if not coords:
        return None, None
    try:
        if geom_type == "Point":
            return float(coords[0]), float(coords[1])
        if geom_type == "LineString":
            return float(coords[0][0]), float(coords[0][1])
    except (TypeError, ValueError, IndexError):
        return None, None
    return None, None


def _build_bbox_str(bbox: Dict[str, Any]) -> str:
    return f"{bbox['min_lon']},{bbox['min_lat']},{bbox['max_lon']},{bbox['max_lat']}"


def _fetch_tomtom_incidents(city: Dict[str, Any], api_key: str) -> List[Dict[str, Any]]:
    params = {
        "key": api_key,
        "bbox": _build_bbox_str(city["bbox"]),
        "fields": INCIDENT_FIELDS,
        "timeValidityFilter": "present",
        "language": "en-GB",
    }
    response = requests.get(TOMTOM_INCIDENTS_URL, params=params, timeout=15)
    response.raise_for_status()
    payload = response.json()
    return payload.get("incidents") or []


def _normalize_records(
    raw_incidents: List[Dict[str, Any]],
    city: Dict[str, Any],
    fetched_utc: datetime,
) -> List[Dict[str, Any]]:
    fetched_vn = fetched_utc.astimezone(VN_TZ)
    dt_val = fetched_vn.date()
    hour_key = int(fetched_vn.hour)
    city_id = city["city_id"].upper()
    city_name = city["city_name"]

    records = []
    seen_ids = set()
    for item in raw_incidents:
        if not isinstance(item, dict):
            continue
        props = item.get("properties") or {}
        incident_id = props.get("id")
        if not incident_id or not str(incident_id).strip():
            continue
        incident_id = str(incident_id).strip()
        if incident_id in seen_ids:
            continue
        seen_ids.add(incident_id)

        delay_seconds = props.get("delay")
        if delay_seconds is not None:
            delay_seconds = int(delay_seconds)
            if delay_seconds < 0:
                continue
        delay_minutes = (delay_seconds / 60.0) if delay_seconds is not None else None

        length_m = float(props["length"]) if props.get("length") is not None else None
        length_km = (length_m / 1000.0) if length_m is not None else None

        incident_type = props.get("iconCategory")
        incident_type = int(incident_type) if incident_type is not None else 0
        type_label = INCIDENT_TYPE_MAP.get(incident_type, "Unknown")
        magnitude = props.get("magnitudeOfDelay")
        magnitude = int(magnitude) if magnitude is not None else None

        events = props.get("events") or []
        description = events[0].get("description") if events and isinstance(events[0], dict) else None

        geometry = item.get("geometry") or {}
        longitude, latitude = _extract_point(geometry)
        geom_coords = geometry.get("coordinates")
        geom_coords_str = json.dumps(geom_coords) if geom_coords else None
        geom_type = geometry.get("type") or "Point"

        fact_ts_str = fetched_utc.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f+00:00")
        fact_key_raw = f"{city_id}_{incident_id}_{fact_ts_str}"
        fact_id = hashlib.md5(fact_key_raw.encode("utf-8")).hexdigest()

        records.append({
            "fact_id": fact_id,
            "city_id": city_id,
            "city_name": city_name,
            "incident_id": incident_id,
            "incident_type": incident_type,
            "type_label": type_label,
            "magnitude": magnitude,
            "delay_seconds": delay_seconds,
            "delay_minutes": delay_minutes,
            "length_m": length_m,
            "length_km": length_km,
            "road_from": props.get("from"),
            "road_to": props.get("to"),
            "description": description,
            "longitude": longitude,
            "latitude": latitude,
            "geometry_type": geom_type,
            "geometry_coordinates": geom_coords_str,
            "fetched_at_utc": fetched_utc,
            "fetched_at_vn": fetched_vn,
            "date_key": dt_val,
            "hour_key": hour_key,
            "dt": dt_val,
        })

    return records


def _run_db_with_retry(db_fn):
    """Execute a DB operation with pooled cleanup and 1x retry on transient disconnects."""
    for attempt in range(2):
        conn = None
        had_error = False
        try:
            conn = get_db_connection()
            return db_fn(conn)
        except (psycopg2.OperationalError, psycopg2.InterfaceError) as exc:
            had_error = True
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            if attempt == 0:
                logger.warning("Transient DB error in on-demand worker, retrying once: %s", exc)
                continue
            raise
        except Exception:
            had_error = True
            if conn is not None:
                try:
                    conn.rollback()
                except Exception:
                    pass
            raise
        finally:
            if conn is not None:
                release_db_connection(conn, close=had_error)


def _get_latest_db_snapshot_utc(city_id: str) -> Optional[datetime]:
    def _op(conn):
        with conn.cursor() as cur:
            cur.execute(
                "SELECT MAX(fetched_at_utc) FROM fact_traffic_incidents WHERE city_id = %s;",
                (city_id,),
            )
            row = cur.fetchone()
            latest = row[0] if row else None
            if latest is not None and latest.tzinfo is None:
                latest = latest.replace(tzinfo=timezone.utc)
            return latest

    return _run_db_with_retry(_op)


def _persist_snapshot(records: List[Dict[str, Any]]) -> int:
    if not records:
        return 0

    def _op(conn):
        with conn.cursor() as cur:
            stg_cols = [
                "city_id", "city_name", "incident_id", "incident_type", "type_label",
                "magnitude", "delay_seconds", "delay_minutes", "length_m", "length_km",
                "road_from", "road_to", "description", "longitude", "latitude",
                "geometry_type", "geometry_coordinates", "fetched_at_utc", "fetched_at_vn", "dt",
            ]
            stg_values = [tuple(r[c] for c in stg_cols) for r in records]
            execute_values(
                cur,
                f"""
                INSERT INTO stg_traffic_incidents ({", ".join(stg_cols)})
                VALUES %s
                ON CONFLICT (city_id, incident_id, fetched_at_utc) DO NOTHING;
                """,
                stg_values,
            )

            fact_cols = [
                "fact_id", "city_id", "city_name", "incident_id", "incident_type", "type_label",
                "magnitude", "delay_seconds", "delay_minutes", "length_m", "length_km",
                "road_from", "road_to", "description", "longitude", "latitude",
                "geometry_type", "geometry_coordinates", "fetched_at_utc", "fetched_at_vn",
                "date_key", "hour_key", "dt",
            ]
            fact_values = [tuple(r[c] for c in fact_cols) for r in records]
            fact_ids = [r["fact_id"] for r in records]
            cur.execute(
                "SELECT fact_id FROM fact_traffic_incidents WHERE fact_id = ANY(%s);",
                (fact_ids,),
            )
            existing_ids = {row[0] for row in cur.fetchall()}
            new_fact_values = [
                row for row in fact_values if row[0] not in existing_ids
            ]
            if new_fact_values:
                execute_values(
                    cur,
                    f"""
                    INSERT INTO fact_traffic_incidents ({", ".join(fact_cols)})
                    VALUES %s;
                    """,
                    new_fact_values,
                )
        conn.commit()
        return len(new_fact_values)

    return _run_db_with_retry(_op)


def ensure_city_fresh(city_id: str) -> Dict[str, Any]:
    """
    Ensure incident data for city_id (or 'ALL' Tier-1 cities) is fresh in PostgreSQL.
    Tier 2 cities poll on-demand when older than ON_DEMAND_CACHE_TTL_MINUTES (with daily cap).
    Tier 1 cities fall back to live TomTom polling only when DB data is older than
    TIER1_STALE_FALLBACK_MINUTES (default 15m, e.g., during CI cron jitter).
    Never raises so the dashboard can gracefully fall back to existing database data.
    """
    normalized_id = str(city_id).strip().upper()
    cities_map = load_cities_map()

    if normalized_id == "ALL":
        tier1_ids = [
            entry["city_id"]
            for entry in cities_map.values()
            if int(entry.get("tier", 1)) == 1
        ]
        if not tier1_ids:
            return {"action": "checked_all", "city_id": "ALL", "results": []}
        with ThreadPoolExecutor(max_workers=3) as executor:
            results = list(executor.map(ensure_city_fresh, tier1_ids))
        return {"action": "checked_all", "city_id": "ALL", "results": results}

    city = cities_map.get(normalized_id)
    if not city:
        return {"action": "skip", "reason": "unknown_city", "city_id": normalized_id}

    is_tier1 = int(city.get("tier", 1)) == 1
    ttl = timedelta(
        minutes=get_tier1_stale_minutes() if is_tier1 else get_cache_ttl_minutes()
    )
    city_lock = _get_city_lock(normalized_id)

    with city_lock:
        now_utc = datetime.now(timezone.utc)
        last_checked = _last_checked_utc.get(normalized_id)
        if last_checked is not None and (now_utc - last_checked) < ttl:
            return {"action": "cache_hit", "source": "memory", "city_id": normalized_id}

        try:
            latest_db_utc = _get_latest_db_snapshot_utc(normalized_id)
            if latest_db_utc is not None and (now_utc - latest_db_utc) < ttl:
                _last_checked_utc[normalized_id] = latest_db_utc
                return {"action": "cache_hit", "source": "db", "city_id": normalized_id}
        except Exception as err:
            logger.warning("On-demand DB freshness check failed for %s: %s", normalized_id, err)
            return {"action": "error", "stage": "db_check", "city_id": normalized_id}

        api_key = os.getenv("TOMTOM_API_KEY", "").strip()
        if not api_key:
            logger.warning("TOMTOM_API_KEY not configured; skipping on-demand fetch for %s.", normalized_id)
            return {"action": "skip", "reason": "missing_api_key", "city_id": normalized_id}

        if not is_tier1 and not _consume_daily_quota(now_utc):
            return {"action": "skip", "reason": "daily_limit_reached", "city_id": normalized_id}

        try:
            raw_incidents = _fetch_tomtom_incidents(city, api_key)
            records = _normalize_records(raw_incidents, city, now_utc)
            inserted = _persist_snapshot(records)
            _last_checked_utc[normalized_id] = now_utc
            logger.info(
                "On-demand %s fetch completed for %s: raw=%d valid=%d inserted=%d",
                "Tier 1 fallback" if is_tier1 else "Tier 2",
                normalized_id,
                len(raw_incidents),
                len(records),
                inserted,
            )
            return {
                "action": "fetched",
                "city_id": normalized_id,
                "count": len(records),
                "inserted": inserted,
            }
        except Exception as err:
            logger.warning("On-demand TomTom fetch/persist failed for %s: %s", normalized_id, err)
            return {"action": "error", "stage": "fetch_or_persist", "city_id": normalized_id}
