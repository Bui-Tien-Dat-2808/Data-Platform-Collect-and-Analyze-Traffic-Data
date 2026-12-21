{{ config(
    materialized='incremental',
    unique_key=['city_id', 'incident_id'],
    incremental_strategy='delete+insert',
    post_hook=[
        "CREATE INDEX IF NOT EXISTS idx_fact_lifecycle_city_active ON {{ this }} (city_id, is_active)",
        "CREATE INDEX IF NOT EXISTS idx_fact_lifecycle_city_first_seen ON {{ this }} (city_id, first_seen_utc DESC)"
    ]
) }}

WITH latest_city_snapshot AS (
    SELECT
        city_id,
        MAX(fetched_at_utc) AS latest_city_snapshot_utc
    FROM {{ ref('fact_traffic_incidents') }}
    GROUP BY city_id
),

recent_fact_snapshots AS (
    SELECT
        f.city_id,
        f.city_name,
        f.incident_id,
        f.incident_type,
        f.type_label,
        f.road_from,
        f.road_to,
        f.description,
        f.fetched_at_utc,
        f.fetched_at_vn,
        f.delay_minutes,
        f.length_km,
        f.magnitude
    FROM {{ ref('fact_traffic_incidents') }} f
    {% if is_incremental() %}
    WHERE f.fetched_at_utc >= (
        SELECT COALESCE(
            MAX(last_seen_utc),
            TIMESTAMPTZ '1900-01-01 00:00:00+00'
        ) - INTERVAL '24 hours'
        FROM {{ this }}
    )
    {% endif %}
),

{% if is_incremental() %}
existing_lifecycle AS (
    SELECT
        city_id,
        city_name,
        incident_id,
        incident_type,
        type_label,
        road_from,
        road_to,
        description,
        first_seen_utc,
        last_seen_utc,
        first_seen_vn,
        last_seen_vn,
        snapshot_count,
        max_delay_minutes,
        avg_delay_minutes,
        max_length_km,
        max_magnitude
    FROM {{ this }}
    WHERE is_active = TRUE
       OR (city_id, incident_id) IN (
           SELECT DISTINCT city_id, incident_id FROM recent_fact_snapshots
       )
),

delta_agg AS (
    SELECT
        r.city_id,
        r.incident_id,
        (ARRAY_AGG(r.city_name ORDER BY r.fetched_at_utc DESC NULLS LAST))[1] AS city_name,
        (ARRAY_AGG(r.incident_type ORDER BY r.fetched_at_utc DESC NULLS LAST))[1] AS incident_type,
        (ARRAY_AGG(r.type_label ORDER BY r.fetched_at_utc DESC NULLS LAST))[1] AS type_label,
        (ARRAY_AGG(r.road_from ORDER BY r.fetched_at_utc DESC NULLS LAST))[1] AS road_from,
        (ARRAY_AGG(r.road_to ORDER BY r.fetched_at_utc DESC NULLS LAST))[1] AS road_to,
        (ARRAY_AGG(r.description ORDER BY r.fetched_at_utc DESC NULLS LAST))[1] AS description,
        MIN(r.fetched_at_utc) AS min_seen_utc,
        MAX(r.fetched_at_utc) AS max_seen_utc,
        MIN(r.fetched_at_vn) AS min_seen_vn,
        MAX(r.fetched_at_vn) AS max_seen_vn,
        COUNT(*) FILTER (
            WHERE e.last_seen_utc IS NULL OR r.fetched_at_utc > e.last_seen_utc
        ) AS added_snapshots,
        SUM(r.delay_minutes) FILTER (
            WHERE (e.last_seen_utc IS NULL OR r.fetched_at_utc > e.last_seen_utc)
              AND r.delay_minutes IS NOT NULL
        ) AS added_delay_sum,
        COUNT(r.delay_minutes) FILTER (
            WHERE (e.last_seen_utc IS NULL OR r.fetched_at_utc > e.last_seen_utc)
              AND r.delay_minutes IS NOT NULL
        ) AS added_delay_count,
        MAX(r.delay_minutes) AS delta_max_delay_minutes,
        MAX(r.length_km) AS delta_max_length_km,
        MAX(r.magnitude) AS delta_max_magnitude
    FROM recent_fact_snapshots r
    LEFT JOIN existing_lifecycle e
        ON r.city_id = e.city_id
       AND r.incident_id = e.incident_id
    GROUP BY r.city_id, r.incident_id
),

merged AS (
    SELECT
        COALESCE(d.city_id, e.city_id) AS city_id,
        COALESCE(d.city_name, e.city_name) AS city_name,
        COALESCE(d.incident_id, e.incident_id) AS incident_id,
        COALESCE(d.incident_type, e.incident_type) AS incident_type,
        COALESCE(d.type_label, e.type_label) AS type_label,
        COALESCE(d.road_from, e.road_from) AS road_from,
        COALESCE(d.road_to, e.road_to) AS road_to,
        COALESCE(d.description, e.description) AS description,
        CASE
            WHEN e.first_seen_utc IS NULL THEN d.min_seen_utc
            WHEN d.min_seen_utc IS NULL THEN e.first_seen_utc
            ELSE LEAST(e.first_seen_utc, d.min_seen_utc)
        END AS first_seen_utc,
        CASE
            WHEN e.last_seen_utc IS NULL THEN d.max_seen_utc
            WHEN d.max_seen_utc IS NULL THEN e.last_seen_utc
            ELSE GREATEST(e.last_seen_utc, d.max_seen_utc)
        END AS last_seen_utc,
        CASE
            WHEN e.first_seen_vn IS NULL THEN d.min_seen_vn
            WHEN d.min_seen_vn IS NULL THEN e.first_seen_vn
            ELSE LEAST(e.first_seen_vn, d.min_seen_vn)
        END AS first_seen_vn,
        CASE
            WHEN e.last_seen_vn IS NULL THEN d.max_seen_vn
            WHEN d.max_seen_vn IS NULL THEN e.last_seen_vn
            ELSE GREATEST(e.last_seen_vn, d.max_seen_vn)
        END AS last_seen_vn,
        COALESCE(e.snapshot_count, 0) + COALESCE(d.added_snapshots, 0) AS snapshot_count,
        CASE
            WHEN e.max_delay_minutes IS NULL THEN d.delta_max_delay_minutes
            WHEN d.delta_max_delay_minutes IS NULL THEN e.max_delay_minutes
            ELSE GREATEST(e.max_delay_minutes, d.delta_max_delay_minutes)
        END AS max_delay_minutes,
        CASE
            WHEN COALESCE(d.added_delay_count, 0) = 0 THEN e.avg_delay_minutes
            WHEN e.avg_delay_minutes IS NULL THEN ROUND((COALESCE(d.added_delay_sum, 0.0) / NULLIF(d.added_delay_count, 0))::NUMERIC, 2)::DOUBLE PRECISION
            ELSE ROUND(
                (
                    (COALESCE(e.avg_delay_minutes, 0.0) * COALESCE(e.snapshot_count, 0) + COALESCE(d.added_delay_sum, 0.0))
                    / NULLIF(COALESCE(e.snapshot_count, 0) + COALESCE(d.added_delay_count, 0), 0)
                )::NUMERIC,
                2
            )::DOUBLE PRECISION
        END AS avg_delay_minutes,
        CASE
            WHEN e.max_length_km IS NULL THEN d.delta_max_length_km
            WHEN d.delta_max_length_km IS NULL THEN e.max_length_km
            ELSE GREATEST(e.max_length_km, d.delta_max_length_km)
        END AS max_length_km,
        CASE
            WHEN e.max_magnitude IS NULL THEN d.delta_max_magnitude
            WHEN d.delta_max_magnitude IS NULL THEN e.max_magnitude
            ELSE GREATEST(e.max_magnitude, d.delta_max_magnitude)
        END AS max_magnitude
    FROM delta_agg d
    FULL OUTER JOIN existing_lifecycle e
        ON d.city_id = e.city_id
       AND d.incident_id = e.incident_id
)
{% else %}
merged AS (
    SELECT
        r.city_id,
        (ARRAY_AGG(r.city_name ORDER BY r.fetched_at_utc DESC NULLS LAST))[1] AS city_name,
        r.incident_id,
        (ARRAY_AGG(r.incident_type ORDER BY r.fetched_at_utc DESC NULLS LAST))[1] AS incident_type,
        (ARRAY_AGG(r.type_label ORDER BY r.fetched_at_utc DESC NULLS LAST))[1] AS type_label,
        (ARRAY_AGG(r.road_from ORDER BY r.fetched_at_utc DESC NULLS LAST))[1] AS road_from,
        (ARRAY_AGG(r.road_to ORDER BY r.fetched_at_utc DESC NULLS LAST))[1] AS road_to,
        (ARRAY_AGG(r.description ORDER BY r.fetched_at_utc DESC NULLS LAST))[1] AS description,
        MIN(r.fetched_at_utc) AS first_seen_utc,
        MAX(r.fetched_at_utc) AS last_seen_utc,
        MIN(r.fetched_at_vn) AS first_seen_vn,
        MAX(r.fetched_at_vn) AS last_seen_vn,
        COUNT(*) AS snapshot_count,
        MAX(r.delay_minutes) AS max_delay_minutes,
        ROUND(AVG(r.delay_minutes)::NUMERIC, 2)::DOUBLE PRECISION AS avg_delay_minutes,
        MAX(r.length_km) AS max_length_km,
        MAX(r.magnitude) AS max_magnitude
    FROM recent_fact_snapshots r
    GROUP BY r.city_id, r.incident_id
)
{% endif %}

SELECT
    MD5(CONCAT(m.city_id, '_', m.incident_id)) AS lifecycle_id,
    m.city_id,
    m.city_name,
    m.incident_id,
    m.incident_type,
    m.type_label,
    m.road_from,
    m.road_to,
    m.description,
    m.first_seen_utc,
    m.last_seen_utc,
    m.first_seen_vn,
    m.last_seen_vn,
    ROUND(
        GREATEST(5.0, EXTRACT(EPOCH FROM (m.last_seen_utc - m.first_seen_utc)) / 60.0)::NUMERIC,
        1
    )::DOUBLE PRECISION AS duration_minutes,
    m.snapshot_count,
    m.max_delay_minutes,
    m.avg_delay_minutes,
    m.max_length_km,
    m.max_magnitude,
    COALESCE(m.last_seen_utc >= l.latest_city_snapshot_utc - INTERVAL '10 minutes', FALSE) AS is_active,
    CAST(m.first_seen_vn AT TIME ZONE 'Asia/Ho_Chi_Minh' AS DATE) AS date_key
FROM merged m
LEFT JOIN latest_city_snapshot l
    ON m.city_id = l.city_id
