-- Business Question 1: Which Moroccan airports experience the sharpest hourly traffic
-- concentration across morning, midday, and evening waves?
SELECT
    a.icao_code,
    a.iata_code,
    a.airport_name,
    a.municipality,
    a.hub_tier,
    d.hour_utc,
    d.traffic_wave_window,
    COUNT(DISTINCT f.icao24) AS unique_aircraft,
    COUNT(*) AS total_observations,
    COUNT(DISTINCT CASE WHEN f.is_terminal_traffic THEN f.icao24 END) AS terminal_aircraft,
    ROUND(AVG(f.effective_altitude_m), 1) AS avg_altitude_m
FROM {{ ref('fct_airspace_observation') }} f
JOIN {{ ref('dim_airport') }} a ON f.nearest_airport_icao = a.icao_code
JOIN {{ ref('dim_date') }} d ON f.date_hour_key = d.date_hour_key
GROUP BY 1, 2, 3, 4, 5, 6, 7
ORDER BY unique_aircraft DESC, hour_utc ASC