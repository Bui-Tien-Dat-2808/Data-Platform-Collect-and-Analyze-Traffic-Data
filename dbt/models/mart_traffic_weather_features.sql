{{ config(
    materialized='table'
) }}

WITH traffic_hourly AS (
    SELECT
        city_id,
        MAX(city_name) AS city_name,
        date_key,
        hour_key,
        MIN(day_of_week) AS day_of_week,
        SUM(total_incidents)::INT AS total_incidents,
        ROUND(
            (
                SUM(COALESCE(avg_delay_minutes, 0.0) * total_incidents)
                / NULLIF(SUM(total_incidents), 0)
            )::NUMERIC,
            2
        )::DOUBLE PRECISION AS avg_delay_minutes
    FROM {{ ref('agg_hourly_incident_summary') }}
    GROUP BY
        city_id,
        date_key,
        hour_key
),

joined AS (
    SELECT
        t.city_id,
        t.city_name,
        t.date_key,
        t.hour_key,
        ROUND(SIN(2 * PI() * t.hour_key / 24.0)::NUMERIC, 6)::DOUBLE PRECISION AS hour_sin,
        ROUND(COS(2 * PI() * t.hour_key / 24.0)::NUMERIC, 6)::DOUBLE PRECISION AS hour_cos,
        t.day_of_week,
        (t.day_of_week IN (0, 6)) AS is_weekend,
        ((t.hour_key BETWEEN 7 AND 9) OR (t.hour_key BETWEEN 17 AND 19)) AS is_rush_hour,
        COALESCE(
            LAG(t.total_incidents, 1) OVER (PARTITION BY t.city_id ORDER BY t.date_key, t.hour_key),
            t.total_incidents
        )::DOUBLE PRECISION AS lag_1h_incidents,
        COALESCE(
            LAG(t.avg_delay_minutes, 1) OVER (PARTITION BY t.city_id ORDER BY t.date_key, t.hour_key),
            t.avg_delay_minutes,
            0.0
        )::DOUBLE PRECISION AS lag_1h_delay,
        COALESCE(
            ROUND(
                AVG(t.total_incidents) OVER (
                    PARTITION BY t.city_id
                    ORDER BY t.date_key, t.hour_key
                    ROWS BETWEEN 3 PRECEDING AND 1 PRECEDING
                )::NUMERIC,
                2
            )::DOUBLE PRECISION,
            t.total_incidents::DOUBLE PRECISION
        ) AS rolling_3h_incidents,
        COALESCE(w.rain_1h_mm, 0.0)::DOUBLE PRECISION AS rain_1h_mm,
        (COALESCE(w.rain_1h_mm, 0.0) > 0.1) AS is_raining,
        (COALESCE(w.rain_1h_mm, 0.0) >= 5.0) AS heavy_rain,
        COALESCE(w.visibility_km, 10.0)::DOUBLE PRECISION AS visibility_km,
        COALESCE(w.temp_c, 27.0)::DOUBLE PRECISION AS temp_c,
        COALESCE(w.humidity_pct, 75.0)::DOUBLE PRECISION AS humidity_pct,
        COALESCE(w.forecast_rain_3h_mm, 0.0)::DOUBLE PRECISION AS forecast_rain_3h_mm,
        t.total_incidents,
        COALESCE(t.avg_delay_minutes, 0.0)::DOUBLE PRECISION AS avg_delay_minutes
    FROM traffic_hourly t
    LEFT JOIN {{ ref('fact_weather_hourly') }} w
        ON t.city_id = w.city_id
       AND t.date_key = w.date_key
       AND t.hour_key = w.hour_key
)

SELECT *
FROM joined
