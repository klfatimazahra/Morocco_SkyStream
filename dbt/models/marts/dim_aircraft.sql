WITH latest_aircraft AS (
    SELECT
        icao24,
        callsign,
        origin_country,
        ROW_NUMBER() OVER (PARTITION BY icao24 ORDER BY observed_at_utc DESC) AS rn
    FROM {{ ref('stg_opensky_observations') }}
)

SELECT
    icao24,
    callsign,
    COALESCE(NULLIF(REGEXP_EXTRACT(callsign, '^[A-Z]{3}', 0), ''), 'UNKNOWN') AS airline_prefix,
    origin_country
FROM latest_aircraft
WHERE rn = 1