WITH distinct_hours AS (
    SELECT DISTINCT
        DATE_TRUNC('hour', observed_at_utc) AS date_hour_key,
        CAST(observed_at_utc AS DATE) AS calendar_date,
        EXTRACT(YEAR FROM observed_at_utc) AS year_num,
        EXTRACT(MONTH FROM observed_at_utc) AS month_num,
        EXTRACT(DAY FROM observed_at_utc) AS day_num,
        EXTRACT(HOUR FROM observed_at_utc) AS hour_utc,
        STRFTIME(observed_at_utc, '%A') AS day_name,
        EXTRACT(ISODOW FROM observed_at_utc) IN (6, 7) AS is_weekend
    FROM {{ ref('stg_opensky_observations') }}
)

SELECT
    date_hour_key,
    calendar_date,
    year_num,
    month_num,
    day_num,
    hour_utc,
    day_name,
    is_weekend,
    CASE
        WHEN hour_utc BETWEEN 6 AND 10 THEN 'Morning Wave (06-10 UTC)'
        WHEN hour_utc BETWEEN 11 AND 16 THEN 'Midday Wave (11-16 UTC)'
        WHEN hour_utc BETWEEN 17 AND 22 THEN 'Evening Wave (17-22 UTC)'
        ELSE 'Night / Red-Eye (23-05 UTC)'
    END AS traffic_wave_window
FROM distinct_hours