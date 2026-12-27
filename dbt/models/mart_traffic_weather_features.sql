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
        ROUND(SIN(2 * PI() * t.day_of_week / 7.0)::NUMERIC, 6)::DOUBLE PRECISION AS dow_sin,
        ROUND(COS(2 * PI() * t.day_of_week / 7.0)::NUMERIC, 6)::DOUBLE PRECISION AS dow_cos,
        (t.day_of_week IN (0, 6)) AS is_weekend,
        ((t.hour_key BETWEEN 7 AND 9) OR (t.hour_key BETWEEN 17 AND 19)) AS is_rush_hour,
        (t.day_of_week = 5 AND t.hour_key BETWEEN 16 AND 20) AS is_friday_evening,
        (t.day_of_week = 1 AND t.hour_key BETWEEN 7 AND 9) AS is_monday_morning,
        (
            TO_CHAR(t.date_key::DATE, 'MM-DD') IN ('01-01', '04-30', '05-01', '09-02', '09-03')
            OR TO_CHAR(t.date_key::DATE, 'YYYY-MM-DD') IN (
                '2025-01-28', '2025-01-29', '2025-01-30', '2025-01-31', '2025-02-01', '2025-04-07',
                '2026-02-16', '2026-02-17', '2026-02-18', '2026-02-19', '2026-02-20', '2026-04-26',
                '2027-02-05', '2027-02-06', '2027-02-07', '2027-02-08', '2027-02-09', '2027-04-16',
                '2028-01-25', '2028-01-26', '2028-01-27', '2028-01-28', '2028-01-29', '2028-04-04',
                '2029-02-12', '2029-02-13', '2029-02-14', '2029-02-15', '2029-02-16', '2029-04-23',
                '2030-02-02', '2030-02-03', '2030-02-04', '2030-02-05', '2030-02-06', '2030-04-12'
            )
        ) AS is_vn_holiday,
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
        w.rain_1h_mm::DOUBLE PRECISION AS rain_1h_mm,
        COALESCE(w.rain_1h_mm > 0.1, FALSE) AS is_raining,
        COALESCE(w.rain_1h_mm >= 5.0, FALSE) AS heavy_rain,
        w.visibility_km::DOUBLE PRECISION AS visibility_km,
        w.temp_c::DOUBLE PRECISION AS temp_c,
        w.humidity_pct::DOUBLE PRECISION AS humidity_pct,
        w.forecast_rain_3h_mm::DOUBLE PRECISION AS forecast_rain_3h_mm,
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
