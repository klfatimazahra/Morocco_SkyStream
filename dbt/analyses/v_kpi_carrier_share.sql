-- Business Question 3: Which airline callsign prefixes and aircraft registration countries
-- account for the largest share of movements across Moroccan airspace sectors?
SELECT
    s.sector_name,
    ac.airline_prefix,
    ac.origin_country,
    COUNT(DISTINCT f.icao24) AS unique_aircraft,
    COUNT(*) AS total_observations,
    COUNT(DISTINCT CASE WHEN f.is_terminal_traffic THEN f.icao24 END) AS terminal_aircraft
FROM {{ ref('fct_airspace_observation') }} f
JOIN {{ ref('dim_aircraft') }} ac ON f.icao24 = ac.icao24
JOIN {{ ref('dim_airspace_sector') }} s ON f.sector_id = s.sector_id
GROUP BY 1, 2, 3
ORDER BY unique_aircraft DESC