#!/usr/bin/env python3
"""Fetch active Moroccan airports from MoroccoAPI v2 into a deterministic dbt seed CSV."""

import csv
from pathlib import Path
import requests

API_URL = "https://moroccoapi.dev/api/v2/airports"
OUTPUT_CSV = Path(__file__).resolve().parents[1] / "dbt" / "seeds" / "moroccan_airports.csv"
EXCLUDED_TYPES = {"closed", "heliport"}

# Fallback active Moroccan airports if moroccoapi.dev is temporarily unreachable
FALLBACK_AIRPORTS = [
    {"icao_code": "GMAD", "iata_code": "AGA", "airport_name": "Agadir Al Massira Airport", "airport_type": "large_airport", "municipality": "Agadir", "region": "Souss-Massa", "latitude": 30.325001, "longitude": -9.41307},
    {"icao_code": "GMFF", "iata_code": "FEZ", "airport_name": "Fès–Saïs Airport", "airport_type": "medium_airport", "municipality": "Fès", "region": "Fès-Meknès", "latitude": 33.927299, "longitude": -4.97796},
    {"icao_code": "GMFO", "iata_code": "OUD", "airport_name": "Angads Airport", "airport_type": "medium_airport", "municipality": "Oujda", "region": "Oriental", "latitude": 34.787201, "longitude": -1.92399},
    {"icao_code": "GMME", "iata_code": "RBA", "airport_name": "Rabat–Salé Airport", "airport_type": "medium_airport", "municipality": "Rabat", "region": "Rabat-Salé-Kénitra", "latitude": 34.051498, "longitude": -6.75152},
    {"icao_code": "GMMH", "iata_code": "VIL", "airport_name": "Dakhla Airport", "airport_type": "medium_airport", "municipality": "Dakhla", "region": "Dakhla-Oued Ed-Dahab", "latitude": 23.7183, "longitude": -15.932},
    {"icao_code": "GMML", "iata_code": "EUN", "airport_name": "Hassan I Airport", "airport_type": "medium_airport", "municipality": "Laayoune", "region": "Laâyoune-Sakia El Hamra", "latitude": 27.151699, "longitude": -13.2192},
    {"icao_code": "GMMN", "iata_code": "CMN", "airport_name": "Mohammed V International Airport", "airport_type": "large_airport", "municipality": "Casablanca", "region": "Casablanca-Settat", "latitude": 33.3675, "longitude": -7.58997},
    {"icao_code": "GMMW", "iata_code": "NDR", "airport_name": "Nador International Airport", "airport_type": "medium_airport", "municipality": "Nador", "region": "Oriental", "latitude": 34.9888, "longitude": -3.02821},
    {"icao_code": "GMMX", "iata_code": "RAK", "airport_name": "Marrakesh Menara Airport", "airport_type": "large_airport", "municipality": "Marrakesh", "region": "Marrakech-Safi", "latitude": 31.606899, "longitude": -8.0363},
    {"icao_code": "GMMZ", "iata_code": "OZZ", "airport_name": "Ouarzazate Airport", "airport_type": "medium_airport", "municipality": "Ouarzazate", "region": "Drâa-Tafilalet", "latitude": 30.9391, "longitude": -6.90943},
    {"icao_code": "GMTA", "iata_code": "AHU", "airport_name": "Cherif Al Idrissi Airport", "airport_type": "medium_airport", "municipality": "Al Hoceima", "region": "Tanger-Tétouan-Al Hoceïma", "latitude": 35.177101, "longitude": -3.83953},
    {"icao_code": "GMTT", "iata_code": "TNG", "airport_name": "Tangier Ibn Battouta Airport", "airport_type": "large_airport", "municipality": "Tangier", "region": "Tanger-Tétouan-Al Hoceïma", "latitude": 35.726898, "longitude": -5.91689},
]


def fetch_all_airports() -> list[dict]:
    records: list[dict] = []
    limit = 100
    offset = 0

    while True:
        resp = requests.get(API_URL, params={"limit": limit, "offset": offset}, timeout=15)
        resp.raise_for_status()
        payload = resp.json()

        batch = payload.get("data", payload) if isinstance(payload, dict) else payload
        if not batch:
            break

        records.extend(batch)
        if len(batch) < limit:
            break
        offset += limit

    return records


def main() -> None:
    try:
        raw_airports = fetch_all_airports()
        cleaned = []
        for row in raw_airports:
            airport_type = (row.get("type") or "").strip().lower()
            icao = (row.get("icao") or row.get("icao_code") or "").strip().upper()
            lat = row.get("latitude")
            lon = row.get("longitude")

            if airport_type in EXCLUDED_TYPES or not icao or lat is None or lon is None:
                continue

            region_val = row.get("region")
            region_name = (
                (region_val.get("name_fr") or region_val.get("name") or "")
                if isinstance(region_val, dict)
                else str(region_val or "")
            )

            cleaned.append(
                {
                    "icao_code": icao,
                    "iata_code": (row.get("iata") or row.get("iata_code") or "").strip().upper(),
                    "airport_name": (row.get("name") or "").strip(),
                    "airport_type": airport_type,
                    "municipality": (row.get("municipality") or row.get("city") or "").strip(),
                    "region": region_name.strip(),
                    "latitude": round(float(lat), 6),
                    "longitude": round(float(lon), 6),
                }
            )
        if not cleaned:
            raise ValueError("Empty airport list returned from API")
    except Exception as exc:
        print(f"Warning: MoroccoAPI unavailable ({exc}); using built-in Moroccan airports list.")
        cleaned = FALLBACK_AIRPORTS

    cleaned.sort(key=lambda r: r["icao_code"])

    OUTPUT_CSV.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "icao_code",
        "iata_code",
        "airport_name",
        "airport_type",
        "municipality",
        "region",
        "latitude",
        "longitude",
    ]

    with OUTPUT_CSV.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(cleaned)

    print(f"Saved {len(cleaned)} active Moroccan airports -> {OUTPUT_CSV}")


if __name__ == "__main__":
    main()