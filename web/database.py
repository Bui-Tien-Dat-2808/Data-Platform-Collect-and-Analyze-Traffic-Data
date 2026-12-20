"""
Database connection pool and query utilities for Traffic Intelligence Web API.
"""

import functools
import os
import json
import logging
import threading
from typing import List, Dict, Any, Optional, Callable, TypeVar
from urllib.parse import parse_qs, urlparse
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
    """Execute a lightweight SELECT 1 probe against PostgreSQL. Never raises."""
    conn = None
    had_error = False
    try:
        conn = get_db_connection()
        with conn.cursor() as cur:
            cur.execute("SELECT 1;")
            cur.fetchone()
        return True
    except Exception as e:
        had_error = True
        logger.warning("Database health check failed: %s", e)
        return False
    finally:
        if conn is not None:
            try:
                release_db_connection(conn, close=had_error)
            except Exception:
                pass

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
def _load_cities_catalog() -> List[Dict[str, Any]]:
    """Load authoritative province catalog from config/cities_config.json."""
    if not CITIES_CONFIG_PATH.exists():
        return []
    try:
        with open(CITIES_CONFIG_PATH, "r", encoding="utf-8") as fh:
            raw = json.load(fh)
        catalog: List[Dict[str, Any]] = []
        for entry in raw:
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
    except Exception as exc:
        logger.warning("Failed to load cities catalog from %s: %s", CITIES_CONFIG_PATH, exc)
        return []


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


def get_live_city_incidents(city_id: str) -> List[Dict[str, Any]]:
    """
    Retrieve real-time traffic incidents for the selected city (or 'ALL' nationwide)
    from the latest snapshot. Includes severity color mapping aligned with Legend.
    """
    normalized_id = str(city_id).strip().upper()
    if normalized_id == "ALL":
        query = f"""
            WITH latest_per_city AS (
                SELECT city_id, MAX(fetched_at_utc) AS max_utc
                FROM fact_traffic_incidents
                GROUP BY city_id
            )
            SELECT
                {_INCIDENT_SELECT_COLUMNS}
            FROM fact_traffic_incidents f
            JOIN latest_per_city l
              ON f.city_id = l.city_id AND f.fetched_at_utc = l.max_utc
            ORDER BY f.delay_minutes DESC NULLS LAST, f.length_km DESC NULLS LAST
            LIMIT 500;
        """
        params: tuple = ()
    else:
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


def get_city_ml_forecast(city_id: str) -> Dict[str, Any]:
    """Retrieve upcoming +1h..+3h ML congestion forecast from pred_traffic_forecast."""
    normalized_id = str(city_id).strip().upper()
    empty_result: Dict[str, Any] = {
        "points": [],
        "model_type": None,
        "mae_incidents": None,
        "weather_impact_note": None,
        "risk_level": None,
    }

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
              AND forecast_for_vn >= (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - INTERVAL '30 minutes'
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
            WHERE forecast_for_vn >= (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - INTERVAL '30 minutes'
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

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT to_regclass('public.pred_traffic_forecast') IS NOT NULL AS exists;")
            if not bool((cur.fetchone() or {}).get("exists")):
                return dict(empty_result)
            if normalized_id == "ALL":
                cur.execute(all_cities_query)
            else:
                cur.execute(single_city_query, (normalized_id,))
            rows = [dict(r) for r in cur.fetchall()]
            if not rows:
                return dict(empty_result)

            risk_rank = {"Thấp": 1, "Trung bình": 2, "Cao": 3, "Rất cao": 4}
            peak_row = max(rows, key=lambda r: risk_rank.get(str(r.get("risk_level") or ""), 0))
            first = rows[0]
            return {
                "points": rows,
                "model_type": first.get("model_type"),
                "mae_incidents": first.get("mae_incidents"),
                "weather_impact_note": peak_row.get("weather_impact_note") or first.get("weather_impact_note"),
                "risk_level": peak_row.get("risk_level") or first.get("risk_level"),
            }

    return _run_query(_query)

