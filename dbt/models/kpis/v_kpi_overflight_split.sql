-- Business Question 2: What share of aircraft detected in Moroccan airspace are
-- high-altitude overflights versus flights operating in terminal airspace near a Moroccan airport?
SELECT
    s.sector_name,
    COUNT(DISTINCT f.icao24) AS total_unique_aircraft,
    COUNT(DISTINCT CASE WHEN f.is_overflight THEN f.icao24 END) AS overflight_aircraft,
    COUNT(DISTINCT CASE WHEN f.is_terminal_traffic THEN f.icao24 END) AS terminal_aircraft,
    ROUND(
        100.0 * COUNT(DISTINCT CASE WHEN f.is_overflight THEN f.icao24 END)
        / NULLIF(COUNT(DISTINCT f.icao24), 0),
        2
    ) AS overflight_share_pct,
    ROUND(
        100.0 * COUNT(DISTINCT CASE WHEN f.is_terminal_traffic THEN f.icao24 END)
        / NULLIF(COUNT(DISTINCT f.icao24), 0),
        2
    ) AS terminal_share_pct
FROM {{ ref('fct_airspace_observation') }} f
JOIN {{ ref('dim_airspace_sector') }} s ON f.sector_id = s.sector_id
GROUP BY 1
ORDER BY total_unique_aircraft DESC