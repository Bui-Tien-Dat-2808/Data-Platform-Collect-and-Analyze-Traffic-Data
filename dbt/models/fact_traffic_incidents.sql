{{ config(
    materialized='incremental',
    unique_key=['city_id', 'incident_id', 'fetched_at_utc'],
    post_hook=[
        "CREATE INDEX IF NOT EXISTS idx_fact_incidents_city_fetched ON {{ this }} (city_id, fetched_at_utc DESC)",
        "CREATE INDEX IF NOT EXISTS idx_fact_incidents_fact_id ON {{ this }} (fact_id)"
    ]
) }}

WITH source_data AS (
    SELECT
        MD5(
            CONCAT(
                COALESCE(city_id, 'HAN'),
                '_',
                incident_id,
                '_',
                TO_CHAR(fetched_at_utc AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"+00:00"')
            )
        ) AS fact_id,
        COALESCE(city_id, 'HAN') AS city_id,
        COALESCE(city_name, 'Hà Nội') AS city_name,
        incident_id,
        incident_type,
        type_label,
        magnitude,
        delay_seconds,
        delay_minutes,
        length_m,
        length_km,
        road_from,
        road_to,
        description,
        longitude,
        latitude,
        geometry_type,
        geometry_coordinates,
        fetched_at_utc,
        fetched_at_vn,
        CAST(fetched_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh' AS DATE) AS date_key,
        EXTRACT(HOUR FROM (fetched_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh'))::INT AS hour_key,
        dt
    FROM {{ source('silver_traffic', 'stg_traffic_incidents') }}
    {% if is_incremental() %}
    -- Lookback 2 giờ để bắt late/retried batch; giảm MVCC dead-tuple churn trên Postgres
    WHERE fetched_at_utc >= (
        SELECT COALESCE(
            MAX(fetched_at_utc),
            TIMESTAMPTZ '1900-01-01 00:00:00+00'
        ) - INTERVAL '2 hours'
        FROM {{ this }}
    )
    {% endif %}
)

SELECT *
FROM source_data
