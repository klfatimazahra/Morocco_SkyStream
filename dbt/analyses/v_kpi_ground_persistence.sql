-- Business Question 4: Which aircraft remain On Ground at the same Moroccan airport across
-- multiple consecutive snapshots versus transitioning between flight phases (powered by SCD2)?
SELECT
    sn.icao24,
    sn.callsign,
    sn.origin_country,
    sn.nearest_airport_icao,
    a.airport_name,
    a.municipality,
    sn.flight_phase,
    sn.airspace_sector,
    sn.dbt_valid_from,
    sn.dbt_valid_to,
    COALESCE(
        ROUND(EXTRACT(EPOCH FROM (COALESCE(sn.dbt_valid_to, CURRENT_TIMESTAMP) - sn.dbt_valid_from)) / 60.0, 1),
        sn.observation_span_minutes
    ) AS state_duration_minutes,
    COUNT(*) OVER (PARTITION BY sn.icao24) AS total_scd2_versions
FROM {{ ref('snap_aircraft_status') }} sn
LEFT JOIN {{ ref('dim_airport') }} a
    ON sn.nearest_airport_icao = a.icao_code
ORDER BY state_duration_minutes DESC