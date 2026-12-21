"""Live traffic incident, KPI, distribution, and monitored city queries."""

import threading
import time
from typing import Any, Dict, List, Optional, Tuple

from psycopg2.extras import RealDictCursor

from web.db.pool import _load_cities_catalog, _resolve_facade, _run_query, dispatch_query, logger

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

_ALL_INCIDENTS_CACHE_TTL_SECONDS = 30.0
_all_incidents_cache_lock = threading.Lock()
_all_incidents_cache: Optional[Tuple[float, List[Dict[str, Any]]]] = None


def clear_nationwide_incidents_cache() -> None:
    """Invalidate the 30-second in-memory cache for nationwide 'ALL' map incidents."""
    global _all_incidents_cache
    with _all_incidents_cache_lock:
        _all_incidents_cache = None


def get_monitored_cities() -> List[Dict[str, Any]]:
    """Retrieve all monitored cities merged with config/cities_config.json (63 provinces + regions)."""
    catalog_fn = _resolve_facade("_load_cities_catalog", _load_cities_catalog)
    catalog = catalog_fn()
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
        db_rows = dispatch_query(_run_query, _query)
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

        rows = dispatch_query(_run_query, _query_all)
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

    return dispatch_query(_run_query, _query)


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
                "last_updated_time": "Chưa có dữ liệu",
            }

    return dispatch_query(_run_query, _query)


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

    return dispatch_query(_run_query, _query)
