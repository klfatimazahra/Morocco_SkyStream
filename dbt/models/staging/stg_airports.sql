SELECT
    UPPER(TRIM(icao_code)) AS icao_code,
    COALESCE(NULLIF(UPPER(TRIM(iata_code)), ''), 'N/A') AS iata_code,
    TRIM(airport_name) AS airport_name,
    LOWER(TRIM(airport_type)) AS airport_type,
    TRIM(municipality) AS municipality,
    TRIM(region) AS region,
    CAST(latitude AS DOUBLE) AS latitude,
    CAST(longitude AS DOUBLE) AS longitude
FROM {{ ref('moroccan_airports') }}
WHERE icao_code IS NOT NULL