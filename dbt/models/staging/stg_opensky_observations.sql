WITH silver AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['icao24', 'event_epoch']) }} AS observation_id,
        LOWER(TRIM(icao24)) AS icao24,
        COALESCE(NULLIF(UPPER(TRIM(callsign)), ''), 'UNKNOWN') AS callsign,
        TRIM(origin_country) AS origin_country,
        CAST(event_epoch AS BIGINT) AS event_epoch,
        CAST(observed_at_utc AS TIMESTAMP) AS observed_at_utc,
        CAST(latitude AS DOUBLE) AS latitude,
        CAST(longitude AS DOUBLE) AS longitude,
        CAST(baro_altitude_m AS DOUBLE) AS baro_altitude_m,
        CAST(geo_altitude_m AS DOUBLE) AS geo_altitude_m,
        CAST(effective_altitude_m AS DOUBLE) AS effective_altitude_m,
        CAST(on_ground AS BOOLEAN) AS on_ground,
        CAST(ground_speed_kmh AS DOUBLE) AS ground_speed_kmh,
        CAST(true_track_deg AS DOUBLE) AS true_track_deg,
        CAST(vertical_rate_ms AS DOUBLE) AS vertical_rate_ms,
        TRIM(squawk) AS squawk,
        TRIM(flight_phase) AS flight_phase,
        TRIM(airspace_sector) AS airspace_sector,
        CAST(dt AS DATE) AS observation_date
    FROM {{ source('minio_lakehouse', 'silver_observations') }}
    WHERE icao24 IS NOT NULL
      AND latitude IS NOT NULL
      AND longitude IS NOT NULL
),

airports AS (
    SELECT * FROM {{ ref('stg_airports') }}
),

with_airport_distances AS (
    SELECT
        s.*,
        a.icao_code AS nearest_airport_icao,
        ROUND(
            6371.0 * ACOS(
                LEAST(
                    1.0,
                    GREATEST(
                        -1.0,
                        COS(RADIANS(s.latitude)) * COS(RADIANS(a.latitude))
                        * COS(RADIANS(a.longitude) - RADIANS(s.longitude))
                        + SIN(RADIANS(s.latitude)) * SIN(RADIANS(a.latitude))
                    )
                )
            ),
            2
        ) AS distance_to_airport_km
    FROM silver s
    CROSS JOIN airports a
),

ranked_nearest AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY observation_id
            ORDER BY distance_to_airport_km ASC, nearest_airport_icao ASC
        ) AS airport_rank
    FROM with_airport_distances
)

SELECT
    observation_id,
    icao24,
    callsign,
    origin_country,
    event_epoch,
    observed_at_utc,
    observation_date,
    latitude,
    longitude,
    baro_altitude_m,
    geo_altitude_m,
    effective_altitude_m,
    on_ground,
    ground_speed_kmh,
    true_track_deg,
    vertical_rate_ms,
    squawk,
    flight_phase,
    airspace_sector,
    nearest_airport_icao,
    distance_to_airport_km,
    (effective_altitude_m < 3000.0 AND distance_to_airport_km <= 35.0) AS is_terminal_traffic,
    (effective_altitude_m >= 8000.0 AND NOT on_ground) AS is_overflight
FROM ranked_nearest
WHERE airport_rank = 1