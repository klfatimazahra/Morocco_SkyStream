{% snapshot snap_aircraft_status %}

{{
    config(
        target_schema='snapshots',
        unique_key='icao24',
        strategy='check',
        check_cols=['flight_phase', 'nearest_airport_icao', 'airspace_sector'],
        invalidate_hard_deletes=True
    )
}}

WITH ranked_observations AS (
    SELECT
        icao24,
        callsign,
        origin_country,
        flight_phase,
        on_ground,
        nearest_airport_icao,
        airspace_sector,
        observed_at_utc,
        ROUND(
            date_diff(
                'second',
                MIN(observed_at_utc) OVER (PARTITION BY icao24, flight_phase),
                observed_at_utc
            ) / 60.0,
            2
        ) AS observation_span_minutes,
        ROW_NUMBER() OVER (PARTITION BY icao24 ORDER BY observed_at_utc DESC) AS rn
    FROM {{ ref('stg_opensky_observations') }}
)

SELECT
    icao24,
    callsign,
    origin_country,
    flight_phase,
    on_ground,
    nearest_airport_icao,
    airspace_sector,
    observed_at_utc,
    observation_span_minutes
FROM ranked_observations
WHERE rn = 1

{% endsnapshot %}