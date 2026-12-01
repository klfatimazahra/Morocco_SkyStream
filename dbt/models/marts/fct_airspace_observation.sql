SELECT
    o.observation_id,
    o.icao24,
    o.nearest_airport_icao,
    s.sector_id,
    DATE_TRUNC('hour', o.observed_at_utc) AS date_hour_key,
    o.observed_at_utc,
    o.observation_date,
    o.latitude,
    o.longitude,
    o.baro_altitude_m,
    o.effective_altitude_m,
    o.ground_speed_kmh,
    o.true_track_deg,
    o.vertical_rate_ms,
    o.on_ground,
    o.flight_phase,
    o.distance_to_airport_km,
    o.is_terminal_traffic,
    o.is_overflight
FROM {{ ref('stg_opensky_observations') }} o
LEFT JOIN {{ ref('dim_airspace_sector') }} s
    ON o.airspace_sector = s.sector_name