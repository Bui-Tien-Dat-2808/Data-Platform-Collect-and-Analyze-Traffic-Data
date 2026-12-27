"""Analytics, hourly trend, multi-city comparison, and incident lifecycle queries."""

from typing import Any, Dict, List

from psycopg2.extras import RealDictCursor

from web.db.pool import _load_cities_catalog, _resolve_facade, _run_query, dispatch_query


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

    label_format = "DD/MM HH24:00" if window_hours > 24 else "HH24:00"
    tail_select = f"""
        SELECT
            TO_CHAR(s.slot_vn, 'YYYY-MM-DD') AS date_key,
            EXTRACT(HOUR FROM s.slot_vn)::INT AS hour_key,
            TO_CHAR(s.slot_vn, '{label_format}') AS hour_label,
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

    return dispatch_query(_run_query, _query)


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

    return dispatch_query(_run_query, _query)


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

    return dispatch_query(_run_query, _query)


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

    rows = [dict(r) for r in dispatch_query(_run_query, _query)]
    catalog_fn = _resolve_facade("_load_cities_catalog", _load_cities_catalog)
    catalog_by_id = {c["city_id"]: c for c in catalog_fn()}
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


def get_incident_lifecycle_summary(city_id: str, hours: int = 24) -> Dict[str, Any]:
    """
    Retrieve Incident Lifecycle & Mean Time To Clear (MTTC) summary for city_id or 'ALL'.
    Prefers dbt `fact_incident_lifecycle` when populated and falls back to live
    N-hour aggregation over `fact_traffic_incidents`.
    """
    normalized_id = str(city_id).strip().upper()
    window_hours = max(6, min(168, int(hours)))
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
          AND last_seen_utc >= NOW() - make_interval(hours => %s);
    """

    live_fallback_query = """
        WITH city_latest AS (
            SELECT city_id, MAX(fetched_at_utc) AS latest_city_utc
            FROM fact_traffic_incidents
            WHERE (%s = 'ALL' OR city_id = %s)
              AND fetched_at_utc >= NOW() - make_interval(hours => %s)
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
            WHERE f.fetched_at_utc >= NOW() - make_interval(hours => %s)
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
                cur.execute(lifecycle_query, (normalized_id, normalized_id, window_hours))
                row = cur.fetchone()
                if row and int(row.get("total_unique_incidents") or 0) > 0:
                    return dict(row)

            cur.execute(live_fallback_query, (normalized_id, normalized_id, window_hours, window_hours))
            row = cur.fetchone()
            return dict(row) if row else dict(default_summary)

    return dispatch_query(_run_query, _query)


def get_weather_traffic_correlation(city_id: str, hours: int = 168) -> Dict[str, Any]:
    """
    Compare average hourly incidents and congestion delay across weather buckets
    (Khô ráo vs Mưa nhẹ vs Mưa lớn) using mart_traffic_weather_features.
    """
    normalized_id = str(city_id).strip().upper()
    window_hours = max(24, min(720, int(hours)))
    bucket_defs = [
        ("dry", "Khô ráo"),
        ("light_rain", "Mưa nhẹ"),
        ("heavy_rain", "Mưa lớn"),
    ]
    empty_result: Dict[str, Any] = {
        "buckets": [
            {"key": k, "label": lbl, "hours_count": 0, "avg_incidents": 0.0, "avg_delay_minutes": 0.0}
            for k, lbl in bucket_defs
        ],
        "rain_incident_lift_pct": None,
        "rain_delay_lift_pct": None,
        "total_observed_hours": 0,
    }

    query = """
        WITH scoped AS (
            SELECT
                city_id,
                date_key,
                hour_key,
                total_incidents,
                avg_delay_minutes,
                rain_1h_mm
            FROM mart_traffic_weather_features
            WHERE (%s = 'ALL' OR city_id = %s)
              AND rain_1h_mm IS NOT NULL
              AND (date_key::timestamp + make_interval(hours => hour_key))
                  >= (NOW() AT TIME ZONE 'Asia/Ho_Chi_Minh') - make_interval(hours => %s)
        ),
        bucketed AS (
            SELECT
                CASE
                    WHEN rain_1h_mm >= 5.0 THEN 'heavy_rain'
                    WHEN rain_1h_mm > 0.1 THEN 'light_rain'
                    ELSE 'dry'
                END AS bucket_key,
                total_incidents,
                avg_delay_minutes
            FROM scoped
        )
        SELECT
            bucket_key,
            COUNT(*)::INT AS hours_count,
            ROUND(COALESCE(AVG(total_incidents), 0)::NUMERIC, 1)::FLOAT AS avg_incidents,
            ROUND(COALESCE(AVG(avg_delay_minutes), 0)::NUMERIC, 1)::FLOAT AS avg_delay_minutes
        FROM bucketed
        GROUP BY bucket_key;
    """

    def _query(conn):
        with conn.cursor(cursor_factory=RealDictCursor) as cur:
            cur.execute("SELECT to_regclass('public.mart_traffic_weather_features') IS NOT NULL AS exists;")
            if not bool((cur.fetchone() or {}).get("exists")):
                return dict(empty_result)
            cur.execute(query, (normalized_id, normalized_id, window_hours))
            rows = {str(r["bucket_key"]): dict(r) for r in cur.fetchall()}

            buckets = []
            total_hours = 0
            for key, label in bucket_defs:
                row = rows.get(key) or {}
                cnt = int(row.get("hours_count") or 0)
                total_hours += cnt
                buckets.append({
                    "key": key,
                    "label": label,
                    "hours_count": cnt,
                    "avg_incidents": float(row.get("avg_incidents") or 0.0),
                    "avg_delay_minutes": float(row.get("avg_delay_minutes") or 0.0),
                })

            dry_b = next(b for b in buckets if b["key"] == "dry")
            rain_buckets = [b for b in buckets if b["key"] in ("light_rain", "heavy_rain") and b["hours_count"] > 0]
            rain_inc_lift = None
            rain_delay_lift = None
            if dry_b["hours_count"] > 0 and rain_buckets:
                rain_hours = sum(b["hours_count"] for b in rain_buckets)
                rain_avg_inc = sum(b["avg_incidents"] * b["hours_count"] for b in rain_buckets) / rain_hours
                rain_avg_delay = sum(b["avg_delay_minutes"] * b["hours_count"] for b in rain_buckets) / rain_hours
                if dry_b["avg_incidents"] > 0:
                    rain_inc_lift = round(((rain_avg_inc - dry_b["avg_incidents"]) / dry_b["avg_incidents"]) * 100.0, 1)
                if dry_b["avg_delay_minutes"] > 0:
                    rain_delay_lift = round(((rain_avg_delay - dry_b["avg_delay_minutes"]) / dry_b["avg_delay_minutes"]) * 100.0, 1)

            return {
                "buckets": buckets,
                "rain_incident_lift_pct": rain_inc_lift,
                "rain_delay_lift_pct": rain_delay_lift,
                "total_observed_hours": total_hours,
            }

    return dispatch_query(_run_query, _query)
