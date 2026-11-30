SELECT
    *
FROM raguram_learning.maintenance_weather.bronze_weather_api;


SELECT COUNT(*) AS silver_records
FROM raguram_learning.maintenance_weather.silver_weather_hourly;


SELECT
    forecast_timestamp,
    temperature_c,
    humidity_pct,
    precipitation_probability_pct,
    precipitation_mm,
    weather_code,
    visibility_m,
    wind_speed_kmh,
    wind_gust_kmh
FROM raguram_learning.maintenance_weather.silver_weather_hourly
ORDER BY forecast_timestamp;




SELECT COUNT(*) AS work_order_count
FROM raguram_learning.maintenance_weather.silver_work_orders;


SELECT *
FROM raguram_learning.maintenance_weather.silver_work_orders
WHERE planned_start_ts IS NULL
   OR planned_end_ts IS NULL;


SELECT
    work_order_id,
    activity_type,
    planned_start_ts,
    planned_end_ts,
    planned_duration_hours,
    location,
    priority
FROM raguram_learning.maintenance_weather.silver_work_orders
ORDER BY planned_start_ts;


SELECT
    MIN(forecast_timestamp) AS weather_start,
    MAX(forecast_timestamp) AS weather_end
FROM raguram_learning.maintenance_weather.silver_weather_hourly;