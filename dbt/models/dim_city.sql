{{ config(
    materialized='table'
) }}

SELECT
    city_id,
    city_name,
    center_latitude,
    center_longitude,
    default_zoom,
    tier,
    COALESCE(region, 'Miền Bắc') AS region
FROM {{ source('silver_traffic', 'stg_cities') }}
ORDER BY tier ASC, city_name ASC
