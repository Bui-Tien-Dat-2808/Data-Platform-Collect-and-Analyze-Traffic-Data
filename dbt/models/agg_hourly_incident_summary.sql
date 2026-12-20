{{ config(
    materialized='incremental',
    unique_key=['city_id', 'date_key', 'hour_key', 'incident_type'],
    post_hook="CREATE INDEX IF NOT EXISTS idx_agg_hourly_city_date_hour ON {{ this }} (city_id, date_key, hour_key);"
) }}

WITH source_data AS (
    SELECT
        COALESCE(city_id, 'HAN') AS city_id,
        COALESCE(city_name, 'Hà Nội') AS city_name,
        date_key,
        hour_key,
        EXTRACT(DOW FROM (fetched_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh'))::INT AS day_of_week,
        incident_id,
        incident_type,
        type_label,
        delay_minutes,
        length_km
    FROM {{ ref('fact_traffic_incidents') }}
    {% if is_incremental() %}
    -- Tính lại 3 ngày gần nhất để tổng hợp luôn khớp fact khi có late data
    WHERE date_key >= (
        SELECT COALESCE(
            MAX(date_key),
            DATE '1900-01-01'
        ) - 3
        FROM {{ this }}
    )
    {% endif %}
),

deduped_incidents AS (
    SELECT
        city_id,
        date_key,
        hour_key,
        incident_type,
        incident_id,
        MAX(city_name) AS city_name,
        MAX(type_label) AS type_label,
        MIN(day_of_week) AS day_of_week,
        MAX(delay_minutes) AS delay_minutes,
        MAX(length_km) AS length_km
    FROM source_data
    GROUP BY
        city_id,
        date_key,
        hour_key,
        incident_type,
        incident_id
)

SELECT
    city_id,
    MAX(city_name) AS city_name,
    date_key,
    hour_key,
    MIN(day_of_week) AS day_of_week,
    incident_type,
    MAX(type_label) AS type_label,
    COUNT(*) AS total_incidents,
    ROUND(AVG(delay_minutes)::NUMERIC, 2) AS avg_delay_minutes,
    ROUND(SUM(delay_minutes)::NUMERIC, 2) AS total_delay_minutes,
    ROUND(AVG(length_km)::NUMERIC, 2) AS avg_length_km,
    ROUND(SUM(length_km)::NUMERIC, 2) AS total_length_km
FROM deduped_incidents
GROUP BY
    city_id,
    date_key,
    hour_key,
    incident_type
