"""
Database connection pool and query utilities for Traffic Intelligence Web API.
"""

import functools
import os
import json
import logging
import threading
import time
from datetime import datetime, timedelta
from typing import List, Dict, Any, Optional, Callable, Tuple, TypeVar
from urllib.parse import parse_qs, urlparse
from zoneinfo import ZoneInfo
import psycopg2
from psycopg2 import pool
from psycopg2.extras import RealDictCursor
from dotenv import load_dotenv
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
CITIES_CONFIG_PATH = PROJECT_ROOT / "config" / "cities_config.json"
load_dotenv(PROJECT_ROOT / ".env")

DATABASE_URL = os.getenv("DATABASE_URL", "").strip()
DB_HOST = os.getenv("POSTGRES_HOST", "localhost")
DB_PORT = int(os.getenv("POSTGRES_PORT", "5433"))
DB_NAME = os.getenv("POSTGRES_DB", "traffic_dw")
DB_USER = os.getenv("POSTGRES_USER", "postgres")
DB_PASS = os.getenv("POSTGRES_PASSWORD", "")
DB_SSLMODE = os.getenv("POSTGRES_SSLMODE", "prefer").strip() or "prefer"

logger = logging.getLogger("TrafficDB")

db_pool: Optional[pool.ThreadedConnectionPool] = None
_pool_lock = threading.Lock()
T = TypeVar("T")


def _get_pool_kwargs() -> Dict[str, Any]:
    """Build psycopg2 connection pool keyword arguments supporting DATABASE_URL and POSTGRES_*."""
    database_url = os.getenv("DATABASE_URL", DATABASE_URL).strip()
    sslmode_env = os.getenv("POSTGRES_SSLMODE", "").strip()
    keepalive_kwargs: Dict[str, Any] = {
        "connect_timeout": 10,
        "keepalives": 1,
        "keepalives_idle": 30,
        "keepalives_interval": 10,
        "keepalives_count": 5,
    }

    if database_url:
        kwargs: Dict[str, Any] = {"dsn": database_url, **keepalive_kwargs}
        has_url_ssl = "sslmode" in parse_qs(urlparse(database_url).query)
        if sslmode_env:
            kwargs["sslmode"] = sslmode_env
        elif not has_url_ssl:
            kwargs["sslmode"] = DB_SSLMODE
        return kwargs

    return {
        "host": DB_HOST,
        "port": DB_PORT,
        "dbname": DB_NAME,
        "user": DB_USER,
        "password": DB_PASS,
        "sslmode": sslmode_env or DB_SSLMODE,
        **keepalive_kwargs,
    }


def _init_db_pool() -> Optional[pool.ThreadedConnectionPool]:
    """Initialize the PostgreSQL threaded connection pool if not already created."""
    global db_pool
    with _pool_lock:
        if db_pool is not None:
            return db_pool
        try:
            db_pool = pool.ThreadedConnectionPool(
                minconn=2,
                maxconn=10,
                **_get_pool_kwargs(),
            )
            logger.info("Database connection pool initialized successfully.")
        except Exception as e:
            logger.error("Failed to initialize database pool: %s", e)
            db_pool = None
        return db_pool


_init_db_pool()


def get_db_connection():
    """Acquire a pooled PostgreSQL connection, lazily initializing the pool if needed."""
    if db_pool is None:
        _init_db_pool()
    if db_pool is None:
        raise ConnectionError("Database connection pool is not available.")
    return db_pool.getconn()


def release_db_connection(conn, close: bool = False):
    """Return a connection to the pool, closing it if requested or already closed."""
    if db_pool and conn:
        db_pool.putconn(conn, close=close or bool(getattr(conn, "closed", 0)))


def _safe_rollback_and_close(conn) -> None:
    """Safely rollback and discard a broken or errored pooled connection."""
    if conn is None:
        return
    try:
        conn.rollback()
    except Exception:
        pass
    try:
        release_db_connection(conn, close=True)
    except Exception:
        pass


def _run_query(query_fn: Callable[[Any], T]) -> T:
    """Execute a query with pooled connection cleanup and 1x retry on stale connections."""
    for attempt in range(2):
        conn = None
        try:
            conn = get_db_connection()
            result = query_fn(conn)
            release_db_connection(conn, close=False)
            return result
        except (psycopg2.OperationalError, psycopg2.InterfaceError) as exc:
            _safe_rollback_and_close(conn)
            if attempt == 0:
                logger.warning("Transient DB connection error, retrying once: %s", exc)
                continue
            raise
        except Exception:
            _safe_rollback_and_close(conn)
            raise


def check_db_health() -> bool:
    """Execute a lightweight SELECT 1 probe against PostgreSQL with 1x retry. Never raises."""
    def _probe(conn):
        with conn.cursor() as cur:
            cur.execute("SELECT 1;")
            cur.fetchone()
        return True

    try:
        return bool(_run_query(_probe))
    except Exception as e:
        logger.warning("Database health check failed: %s", e)
        return False

_INCIDENT_SELECT_COLUMNS = """
    f.incident_id,
    f.city_id,
    f.city_name,
    f.incident_type,
    f.type_label,
    f.magnitude,
    f.delay_seconds,
    f.delay_minutes,
    f.length_km,
    f.length_m,
    f.road_from,
    f.road_to,
    f.description,
    f.latitude,
    f.longitude,
    f.geometry_type,
    f.geometry_coordinates,
    TO_CHAR(f.fetched_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh', 'YYYY-MM-DD HH24:MI:SS') AS fetched_at_vn,
    -- Color code & congestion level aligned with frontend Legend
    CASE 
        WHEN f.incident_type = 1 THEN 'accident'
        WHEN f.incident_type IN (7, 8, 9) THEN 'closure'
        WHEN f.delay_minutes >= 15.0 THEN 'standstill'
        WHEN f.delay_minutes >= 5.0 OR f.magnitude >= 3 THEN 'severe'
        WHEN f.delay_minutes >= 2.0 OR f.magnitude = 2 THEN 'moderate'
        ELSE 'light'
    END AS congestion_severity,
    CASE 
        WHEN f.incident_type = 1 THEN '#7434A4'
        WHEN f.incident_type IN (7, 8, 9) THEN '#30336B'
        WHEN f.delay_minutes >= 15.0 THEN '#880000'
        WHEN f.delay_minutes >= 5.0 OR f.magnitude >= 3 THEN '#EA2027'
        WHEN f.delay_minutes >= 2.0 OR f.magnitude = 2 THEN '#F97316'
        ELSE '#10AC84'
    END AS color_hex
"""


@functools.lru_cache(maxsize=1)
def load_raw_cities_config() -> Tuple[Dict[str, Any], ...]:
    """Load and cache raw province/city entries from config/cities_config.json."""
    if not CITIES_CONFIG_PATH.exists():
        return ()
    try:
        with open(CITIES_CONFIG_PATH, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
        return tuple(entry for entry in raw if isinstance(entry, dict) and entry.get("city_id"))
    except Exception as exc:
        logger.warning("Failed to load cities config from %s: %s", CITIES_CONFIG_PATH, exc)
        return ()


@functools.lru_cache(maxsize=1)
def _load_cities_catalog() -> List[Dict[str, Any]]:
    """Load normalized province catalog from cached config/cities_config.json entries."""
    catalog: List[Dict[str, Any]] = []
    for entry in load_raw_cities_config():
        cid = str(entry.get("city_id", "")).strip().upper()
        center = entry.get("center") or [21.0285, 105.8542]
        if not cid or len(center) < 2:
            continue
        catalog.append({
            "city_id": cid,
            "city_name": str(entry.get("city_name") or cid),
            "center_latitude": float(center[0]),
            "center_longitude": float(center[1]),
            "default_zoom": int(entry.get("zoom", 12)),
            "tier": int(entry.get("tier", 2)),
            "region": str(entry.get("region") or "Miền Bắc"),
        })
    return catalog


def get_monitored_cities() -> List[Dict[str, Any]]:
    """Retrieve all monitored cities merged with config/cities_config.json (63 provinces + regions)."""
    catalog = _load_cities_catalog()
    db_by_id: Dict[str, Dict[str, Any]] = {}

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("""
                SELECT city_id, city_name, center_latitude, center_longitude, default_zoom, tier
                FROM dim_city
                ORDER BY tier ASC, city_name ASC;
            """)
            return cur.fetchall()

    try:
        db_rows = _run_query(_query)
        db_by_id = {str(r["city_id"]).strip().upper(): dict(r) for r in db_rows if r.get("city_id")}
    except Exception as exc:
        if not catalog:
            raise
        logger.warning("Falling back to cities_config.json for /api/cities (%s)", exc)

    if catalog:
        merged: List[Dict[str, Any]] = []
        for item in catalog:
            db_row = db_by_id.get(item["city_id"])
            if db_row:
                merged.append({
                    "city_id": item["city_id"],
                    "city_name": item["city_name"],
                    "center_latitude": float(db_row.get("center_latitude") or item["center_latitude"]),
                    "center_longitude": float(db_row.get("center_longitude") or item["center_longitude"]),
                    "default_zoom": int(db_row.get("default_zoom") or item["default_zoom"]),
                    "tier": int(item["tier"]),
                    "region": item["region"],
                })
            else:
                merged.append(item)
        merged.sort(key=lambda c: (int(c["tier"]), str(c["city_name"])))
        return merged

    return [
        {**dict(row), "region": row.get("region") or "Miền Bắc"}
        for row in db_by_id.values()
    ]


_ALL_INCIDENTS_CACHE_TTL_SECONDS = 30.0
_all_incidents_cache_lock = threading.Lock()
_all_incidents_cache: Optional[Tuple[float, List[Dict[str, Any]]]] = None


def clear_nationwide_incidents_cache() -> None:
    """Invalidate the 30-second in-memory cache for nationwide 'ALL' map incidents."""
    global _all_incidents_cache
    with _all_incidents_cache_lock:
        _all_incidents_cache = None


def get_live_city_incidents(city_id: str) -> List[Dict[str, Any]]:
    """
    Retrieve real-time traffic incidents for the selected city (or 'ALL' nationwide)
    from the latest snapshot. Uses a balanced per-province cap and a 30s TTL cache
    for 'ALL' mode so smaller provinces remain visible and single-city requests stay fast.
    """
    global _all_incidents_cache
    normalized_id = str(city_id).strip().upper()
    if normalized_id == "ALL":
        now_mono = time.monotonic()
        with _all_incidents_cache_lock:
            if _all_incidents_cache is not None:
                cached_at, cached_rows = _all_incidents_cache
                if (now_mono - cached_at) < _ALL_INCIDENTS_CACHE_TTL_SECONDS:
                    return [dict(r) for r in cached_rows]

        query = f"""
            WITH latest_per_city AS (
                SELECT city_id, MAX(fetched_at_utc) AS max_utc
                FROM fact_traffic_incidents
                GROUP BY city_id
            ),
            ranked AS (
                SELECT
                    {_INCIDENT_SELECT_COLUMNS},
                    COALESCE(c.tier, 2) AS city_tier,
                    ROW_NUMBER() OVER (
                        PARTITION BY f.city_id
                        ORDER BY f.delay_minutes DESC NULLS LAST, f.length_km DESC NULLS LAST
                    ) AS city_rn
                FROM fact_traffic_incidents f
                JOIN latest_per_city l
                  ON f.city_id = l.city_id AND f.fetched_at_utc = l.max_utc
                LEFT JOIN dim_city c ON c.city_id = f.city_id
            )
            SELECT
                incident_id, city_id, city_name, incident_type, type_label,
                magnitude, delay_seconds, delay_minutes, length_km, length_m,
                road_from, road_to, description, latitude, longitude,
                geometry_type, geometry_coordinates, fetched_at_vn,
                congestion_severity, color_hex
            FROM ranked
            WHERE city_rn <= CASE WHEN city_tier = 1 THEN 150 ELSE 25 END
            ORDER BY city_rn ASC, delay_minutes DESC NULLS LAST, length_km DESC NULLS LAST
            LIMIT 500;
        """

        def _query_all(conn):
            with conn.cursor(cursor_factory=RealDictCursor) as cur:
                cur.execute(query)
                return [dict(r) for r in cur.fetchall()]

        rows = _run_query(_query_all)
        with _all_incidents_cache_lock:
            _all_incidents_cache = (time.monotonic(), rows)
        return [dict(r) for r in rows]

    query = f"""
        WITH latest_snapshot AS (
            SELECT MAX(fetched_at_utc) AS max_utc
            FROM fact_traffic_incidents
            WHERE city_id = %s
        )
        SELECT
            {_INCIDENT_SELECT_COLUMNS}
        FROM fact_traffic_incidents f
        JOIN latest_snapshot s ON f.fetched_at_utc = s.max_utc
        WHERE f.city_id = %s
        ORDER BY f.delay_minutes DESC NULLS LAST;
    """
    params = (normalized_id, normalized_id)

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(query, params)
            return cur.fetchall()

    return _run_query(_query)


def get_live_city_kpi(city_id: str) -> Dict[str, Any]:
    """Retrieve key operational metrics for the latest snapshot of a city or 'ALL'."""
    normalized_id = str(city_id).strip().upper()
    if normalized_id == "ALL":
        query = """
            WITH latest_per_city AS (
                SELECT city_id, MAX(fetched_at_utc) AS max_utc
                FROM fact_traffic_incidents
                GROUP BY city_id
            ),
            city_data AS (
                SELECT f.*
                FROM fact_traffic_incidents f
                JOIN latest_per_city l
                  ON f.city_id = l.city_id AND f.fetched_at_utc = l.max_utc
            )
            SELECT
                COUNT(*) AS total_incidents,
                COALESCE(ROUND(SUM(length_km)::numeric, 2), 0.0) AS total_congestion_length_km,
                COALESCE(ROUND(AVG(delay_minutes)::numeric, 1), 0.0) AS avg_delay_minutes,
                COALESCE(ROUND(MAX(delay_minutes)::numeric, 1), 0.0) AS max_delay_minutes,
                (
                    SELECT CONCAT(city_name, ': ', road_from, ' -> ', road_to)
                    FROM city_data
                    WHERE road_from IS NOT NULL AND road_from != ''
                    ORDER BY delay_minutes DESC NULLS LAST
                    LIMIT 1
                ) AS top_congested_corridor,
                (
                    SELECT TO_CHAR(MAX(fetched_at_vn) AT TIME ZONE 'Asia/Ho_Chi_Minh', 'HH24:MI:SS DD/MM/YYYY')
                    FROM city_data
                ) AS last_updated_time
            FROM city_data;
        """
        params: tuple = ()
    else:
        query = """
            WITH latest_snapshot AS (
                SELECT MAX(fetched_at_utc) AS max_utc
                FROM fact_traffic_incidents
                WHERE city_id = %s
            ),
            city_data AS (
                SELECT f.*
                FROM fact_traffic_incidents f
                JOIN latest_snapshot s ON f.fetched_at_utc = s.max_utc
                WHERE f.city_id = %s
            )
            SELECT 
                COUNT(*) AS total_incidents,
                COALESCE(ROUND(SUM(length_km)::numeric, 2), 0.0) AS total_congestion_length_km,
                COALESCE(ROUND(AVG(delay_minutes)::numeric, 1), 0.0) AS avg_delay_minutes,
                COALESCE(ROUND(MAX(delay_minutes)::numeric, 1), 0.0) AS max_delay_minutes,
                (
                    SELECT CONCAT(road_from, ' -> ', road_to)
                    FROM city_data
                    WHERE road_from IS NOT NULL AND road_from != ''
                    ORDER BY delay_minutes DESC NULLS LAST
                    LIMIT 1
                ) AS top_congested_corridor,
                (
                    SELECT TO_CHAR(MAX(fetched_at_vn) AT TIME ZONE 'Asia/Ho_Chi_Minh', 'HH24:MI:SS DD/MM/YYYY')
                    FROM city_data
                ) AS last_updated_time
            FROM city_data;
        """
        params = (normalized_id, normalized_id)

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(query, params)
            result = cur.fetchone()
            return result or {
                "total_incidents": 0,
                "total_congestion_length_km": 0.0,
                "avg_delay_minutes": 0.0,
                "max_delay_minutes": 0.0,
                "top_congested_corridor": "Không có",
                "last_updated_time": "Chưa có dữ liệu"
            }

    return _run_query(_query)


def get_incident_type_distribution(city_id: str) -> List[Dict[str, Any]]:
    """Retrieve breakdown of incident categories for charting (city or 'ALL')."""
    normalized_id = str(city_id).strip().upper()
    if normalized_id == "ALL":
        query = """
            WITH latest_per_city AS (
                SELECT city_id, MAX(fetched_at_utc) AS max_utc
                FROM fact_traffic_incidents
                GROUP BY city_id
            )
            SELECT
                f.type_label,
                COUNT(*) AS incident_count,
                ROUND(SUM(f.length_km)::numeric, 2) AS sum_length_km
            FROM fact_traffic_incidents f
            JOIN latest_per_city l
              ON f.city_id = l.city_id AND f.fetched_at_utc = l.max_utc
            GROUP BY f.type_label
            ORDER BY incident_count DESC;
        """
        params: tuple = ()
    else:
        query = """
            WITH latest_snapshot AS (
                SELECT MAX(fetched_at_utc) AS max_utc
                FROM fact_traffic_incidents
                WHERE city_id = %s
            )
            SELECT 
                f.type_label,
                COUNT(*) AS incident_count,
                ROUND(SUM(f.length_km)::numeric, 2) AS sum_length_km
            FROM fact_traffic_incidents f
            JOIN latest_snapshot s ON f.fetched_at_utc = s.max_utc
            WHERE f.city_id = %s
            GROUP BY f.type_label
            ORDER BY incident_count DESC;
        """
        params = (normalized_id, normalized_id)

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(query, params)
            return cur.fetchall()

    return _run_query(_query)


def get_city_hourly_trends(city_id: str, hours: int = 24) -> List[Dict[str, Any]]:
    """
    Retrieve continuous N-hour chronological incident trends (in Asia/Ho_Chi_Minh),
    deduplicating per (city_id, hour, incident_id) across 5-minute snapshots and
    optionally falling back to agg_hourly_incident_summary when present.
    """
    normalized_id = str(city_id).strip().upper()
    window_hours = max(1, int(hours))

    base_ctes = """
        WITH vn_now AS (
            SELECT DATE_TRUNC('hour', NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') AS end_hour
        ),
        slots AS (
            SELECT generate_series(
                (SELECT end_hour - make_interval(hours => %s - 1) FROM vn_now),
                (SELECT end_hour FROM vn_now),
                INTERVAL '1 hour'
            ) AS slot_vn
        ),
        fact_deduped AS (
            SELECT
                city_id,
                DATE_TRUNC('hour', fetched_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh') AS slot_vn,
                incident_id,
                MAX(delay_minutes) AS max_delay_minutes,
                MAX(length_km) AS max_length_km
            FROM fact_traffic_incidents
            WHERE (%s = 'ALL' OR city_id = %s)
              AND (fetched_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh')
                  >= (SELECT end_hour - make_interval(hours => %s - 1) FROM vn_now)
            GROUP BY 1, 2, 3
        ),
        fact_hourly AS (
            SELECT
                slot_vn,
                COUNT(*)::INT AS total_incidents,
                ROUND(COALESCE(AVG(max_delay_minutes), 0)::NUMERIC, 1)::FLOAT AS avg_delay_minutes,
                ROUND(COALESCE(SUM(max_length_km), 0)::NUMERIC, 1)::FLOAT AS total_length_km
            FROM fact_deduped
            GROUP BY 1
        ),
    """

    agg_cte = """
        agg_hourly AS (
            SELECT
                (date_key::timestamp + make_interval(hours => hour_key)) AS slot_vn,
                COALESCE(SUM(total_incidents), 0)::INT AS total_incidents,
                CASE
                    WHEN COALESCE(SUM(total_incidents), 0) > 0
                    THEN ROUND((SUM(avg_delay_minutes * total_incidents) / SUM(total_incidents))::NUMERIC, 1)::FLOAT
                    ELSE 0.0
                END AS avg_delay_minutes,
                ROUND(COALESCE(SUM(total_length_km), 0)::NUMERIC, 1)::FLOAT AS total_length_km
            FROM agg_hourly_incident_summary
            WHERE (%s = 'ALL' OR city_id = %s)
              AND (date_key::timestamp + make_interval(hours => hour_key))
                  >= (SELECT end_hour - make_interval(hours => %s - 1) FROM vn_now)
            GROUP BY 1
        ),
        combined AS (
            SELECT * FROM fact_hourly
            UNION ALL
            SELECT a.* FROM agg_hourly a
            WHERE NOT EXISTS (SELECT 1 FROM fact_hourly f WHERE f.slot_vn = a.slot_vn)
        )
    """

    fact_only_cte = """
        combined AS (
            SELECT * FROM fact_hourly
        )
    """

    tail_select = """
        SELECT
            TO_CHAR(s.slot_vn, 'YYYY-MM-DD') AS date_key,
            EXTRACT(HOUR FROM s.slot_vn)::INT AS hour_key,
            TO_CHAR(s.slot_vn, 'HH24:00') AS hour_label,
            COALESCE(c.total_incidents, 0)::INT AS total_incidents,
            COALESCE(c.avg_delay_minutes, 0.0)::FLOAT AS avg_delay_minutes,
            COALESCE(c.total_length_km, 0.0)::FLOAT AS total_length_km
        FROM slots s
        LEFT JOIN combined c ON c.slot_vn = s.slot_vn
        ORDER BY s.slot_vn ASC;
    """

    fact_params = (window_hours, normalized_id, normalized_id, window_hours)
    agg_params = (normalized_id, normalized_id, window_hours)

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT to_regclass('public.agg_hourly_incident_summary') IS NOT NULL AS exists;")
            has_agg = bool((cur.fetchone() or {}).get("exists"))
            if has_agg:
                cur.execute(base_ctes + agg_cte + tail_select, fact_params + agg_params)
            else:
                cur.execute(base_ctes + fact_only_cte + tail_select, fact_params)
            return cur.fetchall()

    return _run_query(_query)


def get_severity_breakdown(city_id: str) -> List[Dict[str, Any]]:
    """Retrieve incident counts across the 6 legend severity tiers for a city or 'ALL'."""
    normalized_id = str(city_id).strip().upper()
    snapshot_cte = (
        """
        WITH latest_per_city AS (
            SELECT city_id, MAX(fetched_at_utc) AS max_utc
            FROM fact_traffic_incidents
            GROUP BY city_id
        ),
        latest_rows AS (
            SELECT f.*
            FROM fact_traffic_incidents f
            JOIN latest_per_city l
              ON f.city_id = l.city_id AND f.fetched_at_utc = l.max_utc
        )
        """
        if normalized_id == "ALL"
        else """
        WITH latest_snapshot AS (
            SELECT MAX(fetched_at_utc) AS max_utc
            FROM fact_traffic_incidents
            WHERE city_id = %s
        ),
        latest_rows AS (
            SELECT f.*
            FROM fact_traffic_incidents f
            JOIN latest_snapshot s ON f.fetched_at_utc = s.max_utc
            WHERE f.city_id = %s
        )
        """
    )
    query = f"""
        {snapshot_cte},
        tiers(severity, label, color_hex, sort_order) AS (
            VALUES
                ('standstill', 'Tắc nghiêm trọng', '#880000', 1),
                ('severe', 'Ùn tắc', '#EA2027', 2),
                ('moderate', 'Chậm', '#F97316', 3),
                ('light', 'Thông thoáng', '#10AC84', 4),
                ('closure', 'Đóng đường / thi công', '#30336B', 5),
                ('accident', 'Tai nạn giao thông', '#7434A4', 6)
        ),
        counts AS (
            SELECT
                CASE
                    WHEN incident_type = 1 THEN 'accident'
                    WHEN incident_type IN (7, 8, 9) THEN 'closure'
                    WHEN delay_minutes >= 15.0 THEN 'standstill'
                    WHEN delay_minutes >= 5.0 OR magnitude >= 3 THEN 'severe'
                    WHEN delay_minutes >= 2.0 OR magnitude = 2 THEN 'moderate'
                    ELSE 'light'
                END AS severity,
                COUNT(*)::INT AS incident_count
            FROM latest_rows
            GROUP BY 1
        )
        SELECT
            t.severity,
            t.label,
            t.color_hex,
            COALESCE(c.incident_count, 0)::INT AS incident_count
        FROM tiers t
        LEFT JOIN counts c ON c.severity = t.severity
        ORDER BY t.sort_order ASC;
    """
    params: tuple = () if normalized_id == "ALL" else (normalized_id, normalized_id)

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(query, params)
            return cur.fetchall()

    return _run_query(_query)


def get_top_congested_roads(city_id: str, limit: int = 5) -> List[Dict[str, Any]]:
    """Retrieve top N worst congested roads from the latest snapshot for a city or 'ALL'."""
    normalized_id = str(city_id).strip().upper()
    top_n = max(1, int(limit))
    if normalized_id == "ALL":
        query = """
            WITH latest_per_city AS (
                SELECT city_id, MAX(fetched_at_utc) AS max_utc
                FROM fact_traffic_incidents
                GROUP BY city_id
            )
            SELECT
                f.road_from,
                f.road_to,
                f.city_id,
                f.city_name,
                COALESCE(ROUND(f.delay_minutes::NUMERIC, 1), 0.0)::FLOAT AS delay_minutes,
                COALESCE(ROUND(f.length_km::NUMERIC, 2), 0.0)::FLOAT AS length_km,
                f.type_label,
                CASE
                    WHEN f.incident_type = 1 THEN '#7434A4'
                    WHEN f.incident_type IN (7, 8, 9) THEN '#30336B'
                    WHEN f.delay_minutes >= 15.0 THEN '#880000'
                    WHEN f.delay_minutes >= 5.0 OR f.magnitude >= 3 THEN '#EA2027'
                    WHEN f.delay_minutes >= 2.0 OR f.magnitude = 2 THEN '#F97316'
                    ELSE '#10AC84'
                END AS color_hex
            FROM fact_traffic_incidents f
            JOIN latest_per_city l
              ON f.city_id = l.city_id AND f.fetched_at_utc = l.max_utc
            ORDER BY f.delay_minutes DESC NULLS LAST, f.length_km DESC NULLS LAST
            LIMIT %s;
        """
        params: tuple = (top_n,)
    else:
        query = """
            WITH latest_snapshot AS (
                SELECT MAX(fetched_at_utc) AS max_utc
                FROM fact_traffic_incidents
                WHERE city_id = %s
            )
            SELECT
                f.road_from,
                f.road_to,
                f.city_id,
                f.city_name,
                COALESCE(ROUND(f.delay_minutes::NUMERIC, 1), 0.0)::FLOAT AS delay_minutes,
                COALESCE(ROUND(f.length_km::NUMERIC, 2), 0.0)::FLOAT AS length_km,
                f.type_label,
                CASE
                    WHEN f.incident_type = 1 THEN '#7434A4'
                    WHEN f.incident_type IN (7, 8, 9) THEN '#30336B'
                    WHEN f.delay_minutes >= 15.0 THEN '#880000'
                    WHEN f.delay_minutes >= 5.0 OR f.magnitude >= 3 THEN '#EA2027'
                    WHEN f.delay_minutes >= 2.0 OR f.magnitude = 2 THEN '#F97316'
                    ELSE '#10AC84'
                END AS color_hex
            FROM fact_traffic_incidents f
            JOIN latest_snapshot s ON f.fetched_at_utc = s.max_utc
            WHERE f.city_id = %s
            ORDER BY f.delay_minutes DESC NULLS LAST, f.length_km DESC NULLS LAST
            LIMIT %s;
        """
        params = (normalized_id, normalized_id, top_n)

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(query, params)
            return cur.fetchall()

    return _run_query(_query)


def get_multi_city_comparison() -> List[Dict[str, Any]]:
    """Retrieve latest-snapshot congestion metrics across all monitored cities."""
    query = """
        WITH latest_per_city AS (
            SELECT city_id, MAX(fetched_at_utc) AS max_utc
            FROM fact_traffic_incidents
            GROUP BY city_id
        )
        SELECT
            l.city_id,
            COALESCE(c.city_name, MAX(f.city_name), l.city_id) AS city_name,
            COALESCE(c.tier, 2)::INT AS tier,
            COUNT(DISTINCT f.incident_id)::INT AS total_incidents,
            ROUND(COALESCE(AVG(f.delay_minutes), 0)::NUMERIC, 1)::FLOAT AS avg_delay_minutes,
            ROUND(COALESCE(SUM(f.length_km), 0)::NUMERIC, 1)::FLOAT AS total_length_km,
            TO_CHAR(l.max_utc AT TIME ZONE 'Asia/Ho_Chi_Minh', 'HH24:MI DD/MM') AS last_updated_short
        FROM latest_per_city l
        JOIN fact_traffic_incidents f
          ON f.city_id = l.city_id AND f.fetched_at_utc = l.max_utc
        LEFT JOIN dim_city c ON c.city_id = l.city_id
        GROUP BY l.city_id, c.city_name, c.tier, l.max_utc
        ORDER BY total_incidents DESC, COALESCE(c.tier, 2) ASC, COALESCE(c.city_name, MAX(f.city_name), l.city_id) ASC;
    """

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(query)
            return cur.fetchall()

    rows = [dict(r) for r in _run_query(_query)]
    catalog_by_id = {c["city_id"]: c for c in _load_cities_catalog()}
    for row in rows:
        cid = str(row.get("city_id") or "").strip().upper()
        cat = catalog_by_id.get(cid)
        if cat:
            if not row.get("city_name") or row["city_name"] == cid:
                row["city_name"] = cat["city_name"]
            row["tier"] = int(cat.get("tier", row.get("tier", 2)))
    rows.sort(
        key=lambda r: (
            -(int(r.get("total_incidents") or 0)),
            int(r.get("tier") or 2),
            str(r.get("city_name") or ""),
        )
    )
    return rows


def get_incident_lifecycle_summary(city_id: str) -> Dict[str, Any]:
    """
    Retrieve Incident Lifecycle & Mean Time To Clear (MTTC) summary for city_id or 'ALL'.
    Prefers dbt `fact_incident_lifecycle` when populated and falls back to live
    24h aggregation over `fact_traffic_incidents`.
    """
    normalized_id = str(city_id).strip().upper()
    default_summary: Dict[str, Any] = {
        "total_unique_incidents": 0,
        "active_incidents": 0,
        "cleared_incidents": 0,
        "avg_clear_minutes": 0.0,
        "max_duration_minutes": 0.0,
    }

    lifecycle_query = """
        SELECT
            COUNT(*)::INT AS total_unique_incidents,
            COUNT(*) FILTER (WHERE is_active)::INT AS active_incidents,
            COUNT(*) FILTER (WHERE NOT is_active)::INT AS cleared_incidents,
            ROUND(
                COALESCE(
                    AVG(duration_minutes) FILTER (WHERE NOT is_active),
                    AVG(duration_minutes),
                    0
                )::NUMERIC,
                1
            )::FLOAT AS avg_clear_minutes,
            ROUND(COALESCE(MAX(duration_minutes), 0)::NUMERIC, 1)::FLOAT AS max_duration_minutes
        FROM fact_incident_lifecycle
        WHERE (%s = 'ALL' OR city_id = %s)
          AND last_seen_utc >= NOW() - INTERVAL '24 hours';
    """

    live_fallback_query = """
        WITH city_latest AS (
            SELECT city_id, MAX(fetched_at_utc) AS latest_city_utc
            FROM fact_traffic_incidents
            WHERE (%s = 'ALL' OR city_id = %s)
              AND fetched_at_utc >= NOW() - INTERVAL '24 hours'
            GROUP BY city_id
        ),
        grouped AS (
            SELECT
                f.city_id,
                f.incident_id,
                MIN(f.fetched_at_utc) AS first_seen_utc,
                MAX(f.fetched_at_utc) AS last_seen_utc,
                MAX(c.latest_city_utc) AS latest_city_utc
            FROM fact_traffic_incidents f
            JOIN city_latest c ON f.city_id = c.city_id
            WHERE f.fetched_at_utc >= NOW() - INTERVAL '24 hours'
            GROUP BY f.city_id, f.incident_id
        ),
        enriched AS (
            SELECT
                ROUND(
                    GREATEST(
                        5.0,
                        EXTRACT(EPOCH FROM (last_seen_utc - first_seen_utc)) / 60.0
                    )::NUMERIC,
                    1
                ) AS duration_minutes,
                (last_seen_utc >= latest_city_utc - INTERVAL '10 minutes') AS is_active
            FROM grouped
        )
        SELECT
            COUNT(*)::INT AS total_unique_incidents,
            COUNT(*) FILTER (WHERE is_active)::INT AS active_incidents,
            COUNT(*) FILTER (WHERE NOT is_active)::INT AS cleared_incidents,
            ROUND(
                COALESCE(
                    AVG(duration_minutes) FILTER (WHERE NOT is_active),
                    AVG(duration_minutes),
                    0
                )::NUMERIC,
                1
            )::FLOAT AS avg_clear_minutes,
            ROUND(COALESCE(MAX(duration_minutes), 0)::NUMERIC, 1)::FLOAT AS max_duration_minutes
        FROM enriched;
    """

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT to_regclass('public.fact_incident_lifecycle') IS NOT NULL AS exists;")
            has_lifecycle = bool((cur.fetchone() or {}).get("exists"))
            if has_lifecycle:
                cur.execute(lifecycle_query, (normalized_id, normalized_id))
                row = cur.fetchone()
                if row and int(row.get("total_unique_incidents") or 0) > 0:
                    return dict(row)

            cur.execute(live_fallback_query, (normalized_id, normalized_id))
            row = cur.fetchone()
            return dict(row) if row else dict(default_summary)

    return _run_query(_query)


def get_city_weather(city_id: str) -> Optional[Dict[str, Any]]:
    """Retrieve latest OpenWeatherMap observation for city_id (or None for 'ALL'/missing)."""
    normalized_id = str(city_id).strip().upper()
    if normalized_id == "ALL":
        return None

    query = """
        SELECT
            city_id,
            ROUND(temp_c::NUMERIC, 1)::FLOAT AS temp_c,
            ROUND(feels_like_c::NUMERIC, 1)::FLOAT AS feels_like_c,
            humidity_pct,
            pressure_hpa,
            clouds_pct,
            ROUND(wind_speed_ms::NUMERIC, 1)::FLOAT AS wind_speed_ms,
            visibility_m,
            ROUND(COALESCE(rain_1h_mm, 0)::NUMERIC, 1)::FLOAT AS rain_1h_mm,
            weather_main,
            weather_desc,
            weather_icon,
            ROUND(COALESCE(forecast_rain_3h_mm, 0)::NUMERIC, 1)::FLOAT AS forecast_rain_3h_mm,
            ROUND(forecast_temp_3h_c::NUMERIC, 1)::FLOAT AS forecast_temp_3h_c,
            forecast_weather_main,
            TO_CHAR(observed_at_utc AT TIME ZONE 'Asia/Ho_Chi_Minh', 'YYYY-MM-DD HH24:MI:SS') AS observed_at_vn
        FROM stg_weather_observations
        WHERE city_id = %s
        ORDER BY observed_at_utc DESC
        LIMIT 1;
    """

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT to_regclass('public.stg_weather_observations') IS NOT NULL AS exists;")
            if not bool((cur.fetchone() or {}).get("exists")):
                return None
            cur.execute(query, (normalized_id,))
            row = cur.fetchone()
            return dict(row) if row else None

    return _run_query(_query)


def _classify_forecast_risk(pred_inc: float, pred_delay: float, is_all: bool) -> str:
    """Classify congestion risk level consistently across single-city and ALL modes."""
    if is_all:
        if pred_inc >= 400 or pred_delay >= 8.0:
            return "Rất cao"
        if pred_inc >= 220 or pred_delay >= 6.0:
            return "Cao"
        if pred_inc >= 80 or pred_delay >= 4.0:
            return "Trung bình"
        return "Thấp"
    if pred_inc >= 120 or pred_delay >= 8.0:
        return "Rất cao"
    if pred_inc >= 50 or pred_delay >= 6.0:
        return "Cao"
    if pred_inc >= 15 or pred_delay >= 3.5:
        return "Trung bình"
    return "Thấp"


HOURLY_DIURNAL_PROFILE: Dict[int, float] = {
    0: 0.30,
    1: 0.26,
    2: 0.24,
    3: 0.25,
    4: 0.34,
    5: 0.55,
    6: 0.84,
    7: 1.22,
    8: 1.34,
    9: 1.12,
    10: 0.94,
    11: 1.05,
    12: 0.96,
    13: 0.88,
    14: 0.92,
    15: 0.98,
    16: 1.12,
    17: 1.32,
    18: 1.38,
    19: 1.16,
    20: 0.92,
    21: 0.76,
    22: 0.58,
    23: 0.42,
}


def _rush_multiplier(hour_vn: int) -> float:
    """Return 24-hour Vietnam urban traffic diurnal multiplier for local hour (0-23)."""
    return HOURLY_DIURNAL_PROFILE.get(int(hour_vn) % 24, 1.0)


def _build_live_fallback_forecast_points(
    normalized_id: str,
    current_inc: int,
    current_delay: float,
    weather_row: Optional[Dict[str, Any]],
    vn_now: datetime,
    hourly_history: Optional[Dict[int, Dict[str, float]]] = None,
) -> List[Dict[str, Any]]:
    """
    Compute deterministic +1h..+3h forecast points blending historical hourly averages
    (55%), the 24-hour Vietnam diurnal curve (45%), weather multipliers, and horizon
    mean-reversion so consecutive horizons move realistically instead of staying flat.
    """
    is_all = normalized_id == "ALL"
    base_hour = vn_now.replace(minute=0, second=0, microsecond=0)
    cur_hour = base_hour.hour
    cur_diurnal = _rush_multiplier(cur_hour)
    history = hourly_history or {}
    cur_hist_row = history.get(cur_hour) or {}
    cur_hist_inc = float(cur_hist_row.get("avg_incidents") or 0.0)
    cur_hist_delay = float(cur_hist_row.get("avg_delay") or 0.0)

    rain_now = float((weather_row or {}).get("rain_1h_mm") or 0.0)
    rain_3h = float((weather_row or {}).get("forecast_rain_3h_mm") or 0.0)
    vis_m = (weather_row or {}).get("visibility_m")
    vis_km = (float(vis_m) / 1000.0) if vis_m is not None else 10.0

    points: List[Dict[str, Any]] = []
    for horizon in (1, 2, 3):
        target_vn = base_hour + timedelta(hours=horizon)
        target_hour = target_vn.hour
        target_diurnal = _rush_multiplier(target_hour)
        diurnal_ratio = target_diurnal / cur_diurnal if cur_diurnal > 0 else 1.0

        tgt_hist_row = history.get(target_hour) or {}
        tgt_hist_inc = float(tgt_hist_row.get("avg_incidents") or 0.0)
        tgt_hist_delay = float(tgt_hist_row.get("avg_delay") or 0.0)

        if cur_hist_inc > 0 and tgt_hist_inc > 0:
            hist_ratio = tgt_hist_inc / cur_hist_inc
            inc_ratio = (0.55 * hist_ratio) + (0.45 * diurnal_ratio)
        else:
            inc_ratio = diurnal_ratio
        inc_ratio = max(0.55, min(1.55, inc_ratio))

        diurnal_delay_ratio = 0.72 + 0.28 * diurnal_ratio
        if cur_hist_delay > 0 and tgt_hist_delay > 0:
            hist_delay_ratio = tgt_hist_delay / cur_hist_delay
            delay_ratio = (0.55 * hist_delay_ratio) + (0.45 * diurnal_delay_ratio)
        else:
            delay_ratio = diurnal_delay_ratio
        delay_ratio = max(0.65, min(1.45, delay_ratio))

        rain_val = rain_now if horizon == 1 and rain_now > rain_3h else max(rain_now, rain_3h)
        if rain_val >= 5.0:
            weather_mult = 1.35
            rain_note = "Mưa lớn có thể làm tăng ùn tắc ~35%"
        elif rain_val >= 1.0:
            weather_mult = 1.15
            rain_note = "Mưa nhẹ có thể làm tăng ùn tắc ~15%"
        else:
            weather_mult = 1.0
            rain_note = "Thời tiết khô ráo, ít ảnh hưởng giao thông"

        if vis_km < 3.0:
            weather_mult += 0.10
            rain_note = f"{rain_note}; tầm nhìn giảm ({vis_km:.1f} km)"

        if target_hour in (7, 8, 9, 17, 18, 19):
            note = f"Khung giờ cao điểm; {rain_note.lower()}"
        elif target_hour in (11, 16):
            note = f"Giờ chuyển giao mật độ tăng; {rain_note.lower()}"
        else:
            note = rain_note

        reversion_weight = 0.08 * horizon
        anchor_inc = float(current_inc) * inc_ratio
        baseline_inc = tgt_hist_inc if tgt_hist_inc > 0 else (float(current_inc) * diurnal_ratio)
        pred_inc = round(
            max(0.0, ((1.0 - reversion_weight) * anchor_inc + reversion_weight * baseline_inc) * weather_mult),
            1,
        )

        anchor_delay = float(current_delay) * delay_ratio
        baseline_delay = tgt_hist_delay if tgt_hist_delay > 0 else (float(current_delay) * diurnal_delay_ratio)
        weather_delay_mult = 1.0 + (weather_mult - 1.0) * 0.7
        pred_delay = round(
            max(0.0, ((1.0 - reversion_weight) * anchor_delay + reversion_weight * baseline_delay) * weather_delay_mult),
            1,
        )
        risk = _classify_forecast_risk(pred_inc, pred_delay, is_all=is_all)

        points.append({
            "forecast_for_vn": target_vn.strftime("%Y-%m-%d %H:%M"),
            "hour_label": target_vn.strftime("%H:00"),
            "horizon_hours": horizon,
            "predicted_incidents": pred_inc,
            "predicted_avg_delay_minutes": pred_delay,
            "risk_level": risk,
            "weather_impact_note": note,
            "model_type": "baseline_weather_weighted",
            "mae_incidents": None,
        })
    return points


def _build_ml_impact_factors(
    current_inc: int,
    current_delay: float,
    weather_row: Optional[Dict[str, Any]],
    vn_now: datetime,
    is_all: bool,
) -> List[Dict[str, Any]]:
    """Build 5 structured impact drivers (0-100) for #mlImpactChart."""
    next_hour = (vn_now + timedelta(hours=1)).hour
    if next_hour in (7, 8, 9, 17, 18, 19) or vn_now.hour in (7, 8, 9, 17, 18, 19):
        rush_score, rush_level = 85, "high"
        rush_text = f"{next_hour:02d}:00 (Cao điểm)"
    elif next_hour in (6, 10, 16, 20):
        rush_score, rush_level = 50, "medium"
        rush_text = f"{next_hour:02d}:00 (Chuyển giao)"
    else:
        rush_score, rush_level = 20, "low"
        rush_text = f"{next_hour:02d}:00 (Ngoài cao điểm)"

    if weather_row:
        rain_now = float(weather_row.get("rain_1h_mm") or 0.0)
        rain_3h = float(weather_row.get("forecast_rain_3h_mm") or 0.0)
        vis_m = weather_row.get("visibility_m")
        vis_km = (float(vis_m) / 1000.0) if vis_m is not None else 10.0

        if rain_now >= 5.0:
            rnow_score, rnow_level = min(100, int(68 + rain_now * 4)), "high"
        elif rain_now >= 1.0:
            rnow_score, rnow_level = min(70, int(35 + rain_now * 7)), "medium"
        elif rain_now > 0:
            rnow_score, rnow_level = 25, "low"
        else:
            rnow_score, rnow_level = 5, "low"
        rnow_text = f"{rain_now:.1f} mm/h"

        if rain_3h >= 5.0:
            r3_score, r3_level = min(100, int(70 + rain_3h * 3)), "high"
        elif rain_3h >= 1.0:
            r3_score, r3_level = min(70, int(38 + rain_3h * 6)), "medium"
        elif rain_3h > 0:
            r3_score, r3_level = 25, "low"
        else:
            r3_score, r3_level = 5, "low"
        r3_text = f"{rain_3h:.1f} mm/3h"

        if vis_km < 2.0:
            vis_score, vis_level = 85, "high"
        elif vis_km < 5.0:
            vis_score, vis_level = 55, "medium"
        elif vis_km < 8.0:
            vis_score, vis_level = 30, "medium"
        else:
            vis_score, vis_level = 10, "low"
        vis_text = f"{vis_km:.1f} km"
    else:
        rnow_score, rnow_level, rnow_text = 0, "low", "Chưa có dữ liệu"
        r3_score, r3_level, r3_text = 0, "low", "Chưa có dữ liệu"
        vis_score, vis_level, vis_text = 0, "low", "Chưa có dữ liệu"

    raw_cong = (current_inc * (0.16 if is_all else 0.70)) + (current_delay * 5.0)
    cong_score = max(0, min(100, int(round(raw_cong))))
    cong_level = "high" if cong_score >= 65 else ("medium" if cong_score >= 35 else "low")
    cong_text = f"{current_inc} điểm · {current_delay:.1f} phút"

    return [
        {"key": "rush_hour", "label": "Khung giờ cao điểm", "score": rush_score, "value_text": rush_text, "level": rush_level},
        {"key": "rain_now", "label": "Lượng mưa hiện tại", "score": rnow_score, "value_text": rnow_text, "level": rnow_level},
        {"key": "rain_3h", "label": "Dự báo mưa 3h tới", "score": r3_score, "value_text": r3_text, "level": r3_level},
        {"key": "visibility", "label": "Tầm nhìn ngang", "score": vis_score, "value_text": vis_text, "level": vis_level},
        {"key": "congestion_now", "label": "Mật độ ùn tắc hiện tại", "score": cong_score, "value_text": cong_text, "level": cong_level},
    ]


def get_city_ml_forecast(city_id: str) -> Dict[str, Any]:
    """
    Retrieve upcoming +1h..+3h ML congestion forecast, live current snapshot,
    model metrics, and 5 structured weather/traffic impact drivers.
    Falls back cleanly to live weather-weighted baseline when pred_traffic_forecast
    has no upcoming rows for city_id.
    """
    normalized_id = str(city_id).strip().upper()
    is_all = normalized_id == "ALL"

    current_query = """
        WITH latest_per_city AS (
            SELECT city_id, MAX(fetched_at_utc) AS max_utc
            FROM fact_traffic_incidents
            WHERE (%s = 'ALL' OR city_id = %s)
            GROUP BY city_id
        )
        SELECT
            COUNT(DISTINCT f.incident_id)::INT AS total_incidents,
            ROUND(COALESCE(AVG(f.delay_minutes), 0)::NUMERIC, 1)::FLOAT AS avg_delay_minutes
        FROM latest_per_city l
        JOIN fact_traffic_incidents f
          ON f.city_id = l.city_id AND f.fetched_at_utc = l.max_utc;
    """

    weather_single_query = """
        SELECT
            ROUND(COALESCE(rain_1h_mm, 0)::NUMERIC, 1)::FLOAT AS rain_1h_mm,
            ROUND(COALESCE(forecast_rain_3h_mm, 0)::NUMERIC, 1)::FLOAT AS forecast_rain_3h_mm,
            visibility_m
        FROM stg_weather_observations
        WHERE city_id = %s
        ORDER BY observed_at_utc DESC
        LIMIT 1;
    """

    weather_all_query = """
        WITH latest_w AS (
            SELECT DISTINCT ON (city_id)
                rain_1h_mm,
                forecast_rain_3h_mm,
                visibility_m
            FROM stg_weather_observations
            ORDER BY city_id ASC, observed_at_utc DESC
        )
        SELECT
            ROUND(COALESCE(AVG(rain_1h_mm), 0)::NUMERIC, 1)::FLOAT AS rain_1h_mm,
            ROUND(COALESCE(AVG(forecast_rain_3h_mm), 0)::NUMERIC, 1)::FLOAT AS forecast_rain_3h_mm,
            ROUND(COALESCE(AVG(visibility_m), 10000)::NUMERIC, 0)::INT AS visibility_m
        FROM latest_w;
    """

    model_metrics_query = """
        SELECT
            model_type,
            training_rows::INT AS training_rows,
            ROUND(mae_incidents::NUMERIC, 2)::FLOAT AS mae_incidents,
            ROUND(rmse_incidents::NUMERIC, 2)::FLOAT AS rmse_incidents,
            ROUND(mae_delay::NUMERIC, 2)::FLOAT AS mae_delay,
            TO_CHAR(trained_at_utc AT TIME ZONE 'Asia/Ho_Chi_Minh', 'YYYY-MM-DD HH24:MI') AS trained_at_vn
        FROM ml_model_metrics
        ORDER BY trained_at_utc DESC
        LIMIT 1;
    """

    single_city_query = """
        WITH latest_per_horizon AS (
            SELECT DISTINCT ON (horizon_hours)
                forecast_for_vn,
                horizon_hours,
                predicted_incidents,
                predicted_avg_delay_minutes,
                risk_level,
                weather_impact_note,
                model_type,
                mae_incidents,
                generated_at_utc
            FROM pred_traffic_forecast
            WHERE city_id = %s
              AND forecast_for_vn >= DATE_TRUNC('hour', NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') + INTERVAL '1 hour'
            ORDER BY horizon_hours ASC, generated_at_utc DESC
        )
        SELECT
            TO_CHAR(forecast_for_vn, 'YYYY-MM-DD HH24:MI') AS forecast_for_vn,
            TO_CHAR(forecast_for_vn, 'HH24:00') AS hour_label,
            horizon_hours::INT AS horizon_hours,
            ROUND(COALESCE(predicted_incidents, 0)::NUMERIC, 1)::FLOAT AS predicted_incidents,
            ROUND(COALESCE(predicted_avg_delay_minutes, 0)::NUMERIC, 1)::FLOAT AS predicted_avg_delay_minutes,
            risk_level,
            weather_impact_note,
            model_type,
            ROUND(mae_incidents::NUMERIC, 2)::FLOAT AS mae_incidents
        FROM latest_per_horizon
        ORDER BY horizon_hours ASC;
    """

    all_cities_query = """
        WITH latest_city_horizon AS (
            SELECT DISTINCT ON (city_id, horizon_hours)
                city_id,
                forecast_for_vn,
                horizon_hours,
                predicted_incidents,
                predicted_avg_delay_minutes,
                risk_level,
                weather_impact_note,
                model_type,
                mae_incidents,
                generated_at_utc
            FROM pred_traffic_forecast
            WHERE forecast_for_vn >= DATE_TRUNC('hour', NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') + INTERVAL '1 hour'
            ORDER BY city_id ASC, horizon_hours ASC, generated_at_utc DESC
        )
        SELECT
            TO_CHAR(MAX(forecast_for_vn), 'YYYY-MM-DD HH24:MI') AS forecast_for_vn,
            TO_CHAR(MAX(forecast_for_vn), 'HH24:00') AS hour_label,
            horizon_hours::INT AS horizon_hours,
            ROUND(COALESCE(SUM(predicted_incidents), 0)::NUMERIC, 1)::FLOAT AS predicted_incidents,
            ROUND(COALESCE(AVG(predicted_avg_delay_minutes), 0)::NUMERIC, 1)::FLOAT AS predicted_avg_delay_minutes,
            MAX(risk_level) AS risk_level,
            MAX(weather_impact_note) AS weather_impact_note,
            MAX(model_type) AS model_type,
            ROUND(AVG(mae_incidents)::NUMERIC, 2)::FLOAT AS mae_incidents
        FROM latest_city_horizon
        GROUP BY horizon_hours
        ORDER BY horizon_hours ASC;
    """

    hourly_agg_query = """
        WITH daily_hourly AS (
            SELECT
                date_key,
                hour_key,
                SUM(total_incidents)::FLOAT AS total_incidents,
                CASE
                    WHEN COALESCE(SUM(total_incidents), 0) > 0
                    THEN SUM(avg_delay_minutes * total_incidents) / SUM(total_incidents)
                    ELSE 0.0
                END AS avg_delay
            FROM agg_hourly_incident_summary
            WHERE (%s = 'ALL' OR city_id = %s)
            GROUP BY date_key, hour_key
        )
        SELECT
            hour_key::INT AS hour_key,
            AVG(total_incidents)::FLOAT AS avg_incidents,
            AVG(avg_delay)::FLOAT AS avg_delay
        FROM daily_hourly
        GROUP BY hour_key;
    """

    hourly_fact_query = """
        WITH fact_deduped AS (
            SELECT
                city_id,
                DATE_TRUNC('hour', fetched_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh') AS slot_vn,
                EXTRACT(HOUR FROM (fetched_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh'))::INT AS hour_key,
                incident_id,
                MAX(delay_minutes) AS max_delay_minutes
            FROM fact_traffic_incidents
            WHERE (%s = 'ALL' OR city_id = %s)
            GROUP BY 1, 2, 3, 4
        ),
        slot_totals AS (
            SELECT
                slot_vn,
                hour_key,
                COUNT(*)::FLOAT AS slot_incidents,
                COALESCE(AVG(max_delay_minutes), 0)::FLOAT AS slot_delay
            FROM fact_deduped
            GROUP BY 1, 2
        )
        SELECT
            hour_key,
            AVG(slot_incidents)::FLOAT AS avg_incidents,
            AVG(slot_delay)::FLOAT AS avg_delay
        FROM slot_totals
        GROUP BY hour_key;
    """

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute(current_query, (normalized_id, normalized_id))
            cur_row = cur.fetchone() or {}
            current_inc = int(cur_row.get("total_incidents") or 0)
            current_delay = float(cur_row.get("avg_delay_minutes") or 0.0)
            current_payload = {
                "total_incidents": current_inc,
                "avg_delay_minutes": current_delay,
            }

            cur.execute(
                """
                SELECT
                    to_regclass('public.pred_traffic_forecast') IS NOT NULL AS has_pred,
                    to_regclass('public.stg_weather_observations') IS NOT NULL AS has_weather,
                    to_regclass('public.ml_model_metrics') IS NOT NULL AS has_metrics,
                    to_regclass('public.agg_hourly_incident_summary') IS NOT NULL AS has_agg;
                """
            )
            tables = cur.fetchone() or {}

            weather_row: Optional[Dict[str, Any]] = None
            if bool(tables.get("has_weather")):
                if is_all:
                    cur.execute(weather_all_query)
                else:
                    cur.execute(weather_single_query, (normalized_id,))
                w_res = cur.fetchone()
                if w_res:
                    weather_row = dict(w_res)

            model_info: Optional[Dict[str, Any]] = None
            if bool(tables.get("has_metrics")):
                cur.execute(model_metrics_query)
                m_res = cur.fetchone()
                if m_res:
                    model_info = dict(m_res)

            rows: List[Dict[str, Any]] = []
            if bool(tables.get("has_pred")):
                if is_all:
                    cur.execute(all_cities_query)
                else:
                    cur.execute(single_city_query, (normalized_id,))
                rows = [dict(r) for r in cur.fetchall()]

            vn_now = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
            by_horizon: Dict[int, Dict[str, Any]] = {}
            for row in rows:
                h_val = row.get("horizon_hours")
                if h_val is not None and int(h_val) in (1, 2, 3):
                    by_horizon.setdefault(int(h_val), row)

            if len(by_horizon) < 3:
                hourly_history: Dict[int, Dict[str, float]] = {}
                if bool(tables.get("has_agg")):
                    cur.execute(hourly_agg_query, (normalized_id, normalized_id))
                    for h_row in cur.fetchall():
                        hk = h_row.get("hour_key")
                        if hk is not None:
                            hourly_history[int(hk)] = {
                                "avg_incidents": float(h_row.get("avg_incidents") or 0.0),
                                "avg_delay": float(h_row.get("avg_delay") or 0.0),
                            }
                if len(hourly_history) < 4:
                    cur.execute(hourly_fact_query, (normalized_id, normalized_id))
                    for h_row in cur.fetchall():
                        hk = h_row.get("hour_key")
                        if hk is not None and int(hk) not in hourly_history:
                            hourly_history[int(hk)] = {
                                "avg_incidents": float(h_row.get("avg_incidents") or 0.0),
                                "avg_delay": float(h_row.get("avg_delay") or 0.0),
                            }

                fallback_points = _build_live_fallback_forecast_points(
                    normalized_id=normalized_id,
                    current_inc=current_inc,
                    current_delay=current_delay,
                    weather_row=weather_row,
                    vn_now=vn_now,
                    hourly_history=hourly_history,
                )
                fb_by_horizon = {int(pt["horizon_hours"]): pt for pt in fallback_points}
                rows = [by_horizon.get(h) or fb_by_horizon[h] for h in (1, 2, 3)]
            else:
                rows = [by_horizon[h] for h in (1, 2, 3)]

            factors = _build_ml_impact_factors(
                current_inc=current_inc,
                current_delay=current_delay,
                weather_row=weather_row,
                vn_now=vn_now,
                is_all=is_all,
            )

            risk_rank = {"Thấp": 1, "Trung bình": 2, "Cao": 3, "Rất cao": 4}
            peak_row = max(rows, key=lambda r: risk_rank.get(str(r.get("risk_level") or ""), 0))
            first = rows[0]
            ml_rows = [r for r in rows if "hist" in str(r.get("model_type") or "").lower()]
            rep_row = ml_rows[0] if ml_rows else first
            return {
                "points": rows,
                "model_type": rep_row.get("model_type"),
                "mae_incidents": rep_row.get("mae_incidents"),
                "weather_impact_note": peak_row.get("weather_impact_note") or first.get("weather_impact_note"),
                "risk_level": peak_row.get("risk_level") or first.get("risk_level"),
                "current": current_payload,
                "model_info": model_info,
                "factors": factors,
            }

    return _run_query(_query)

