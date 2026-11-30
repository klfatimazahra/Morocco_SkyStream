SELECT
    icao_code,
    iata_code,
    airport_name,
    airport_type,
    municipality,
    region,
    latitude,
    longitude,
    CASE
        WHEN airport_type = 'large_airport' THEN 'Primary International Hub'
        ELSE 'Regional Airport'
    END AS hub_tier
FROM {{ ref('stg_airports') }}