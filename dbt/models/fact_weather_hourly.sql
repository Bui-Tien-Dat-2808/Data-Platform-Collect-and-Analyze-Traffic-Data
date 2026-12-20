{{ config(
    materialized='incremental',
    unique_key=['city_id', 'date_key', 'hour_key'],
    incremental_strategy='delete+insert',
    post_hook="CREATE INDEX IF NOT EXISTS idx_fact_weather_city_date_hour ON {{ this }} (city_id, date_key, hour_key);"
) }}

WITH source_data AS (
    SELECT
        city_id,
        city_name,
        observed_at_utc,
        CAST(observed_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh' AS DATE) AS date_key,
        EXTRACT(HOUR FROM (observed_at_vn AT TIME ZONE 'Asia/Ho_Chi_Minh'))::INT AS hour_key,
        temp_c,
        humidity_pct,
        wind_speed_ms,
        visibility_m,
        rain_1h_mm,
        forecast_rain_3h_mm,
        weather_main,
        weather_desc
    FROM {{ source('silver_traffic', 'stg_weather_observations') }}
    {% if is_incremental() %}
    WHERE dt >= (
        SELECT COALESCE(MAX(date_key), DATE '1900-01-01') - 3
        FROM {{ this }}
    )
    {% endif %}
)

SELECT
    city_id,
    MAX(city_name) AS city_name,
    date_key,
    hour_key,
    ROUND(AVG(temp_c)::NUMERIC, 2)::DOUBLE PRECISION AS temp_c,
    ROUND(AVG(humidity_pct)::NUMERIC, 2)::DOUBLE PRECISION AS humidity_pct,
    ROUND(AVG(wind_speed_ms)::NUMERIC, 2)::DOUBLE PRECISION AS wind_speed_ms,
    ROUND(AVG(COALESCE(visibility_m, 10000) / 1000.0)::NUMERIC, 2)::DOUBLE PRECISION AS visibility_km,
    ROUND(COALESCE(MAX(rain_1h_mm), 0.0)::NUMERIC, 2)::DOUBLE PRECISION AS rain_1h_mm,
    ROUND(MAX(forecast_rain_3h_mm)::NUMERIC, 2)::DOUBLE PRECISION AS forecast_rain_3h_mm,
    (ARRAY_AGG(weather_main ORDER BY observed_at_utc DESC NULLS LAST))[1] AS weather_main,
    (ARRAY_AGG(weather_desc ORDER BY observed_at_utc DESC NULLS LAST))[1] AS weather_desc
FROM source_data
GROUP BY
    city_id,
    date_key,
    hour_key
