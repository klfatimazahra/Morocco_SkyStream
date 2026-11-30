-- Singular SQL test: fails if any fact observation falls outside the Moroccan airspace bounding box
SELECT
    observation_id,
    icao24,
    latitude,
    longitude
FROM {{ ref('fct_airspace_observation') }}
WHERE latitude < 21.3
   OR latitude > 36.0
   OR longitude < -17.1
   OR longitude > -1.0