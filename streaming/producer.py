import json
import logging
import math
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import requests
import yaml
from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("opensky_kafka_producer")

TOKEN_URL = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"

MOROCCO_AIRPORTS = [
    ("GMMN", "Casablanca — Mohammed V International", 33.3675, -7.5899),
    ("GMMX", "Marrakech — Menara Airport", 31.6069, -8.0363),
    ("GMTT", "Tangier — Ibn Battouta Airport", 35.7269, -5.9169),
    ("GMAD", "Agadir — Al Massira Airport", 30.3250, -9.4131),
    ("GMFF", "Fès — Saïss Airport", 33.9273, -4.9779),
    ("GMME", "Rabat — Salé Airport", 34.0515, -6.7515),
    ("GMFO", "Oujda — Angads Airport", 34.7872, -1.9240),
    ("GMMW", "Nador — El Aroui Airport", 34.9888, -3.0282),
    ("GMTA", "Al Hoceima — Cherif Al Idrissi Airport", 35.1771, -3.8395),
    ("GMMZ", "Ouarzazate Airport", 30.9391, -6.9094),
    ("GMML", "Laayoune — Hassan I Airport", 27.1517, -13.2192),
    ("GMMH", "Dakhla Airport", 23.7183, -15.9320),
]

_TOKEN_CACHE = {"access_token": None, "expires_at": 0.0}
_FLIGHT_SESSIONS: dict[str, dict] = {}


def get_auth_headers(force_refresh: bool = False) -> dict[str, str]:
    client_id = (os.getenv("OPENSKY_CLIENT_ID") or "").strip()
    client_secret = (os.getenv("OPENSKY_CLIENT_SECRET") or "").strip()
    if not client_id or not client_secret:
        return {}

    now = time.monotonic()
    if not force_refresh and _TOKEN_CACHE["access_token"] and now < _TOKEN_CACHE["expires_at"]:
        return {"Authorization": f"Bearer {_TOKEN_CACHE['access_token']}"}

    try:
        resp = requests.post(
            TOKEN_URL,
            data={
                "grant_type": "client_credentials",
                "client_id": client_id,
                "client_secret": client_secret,
            },
            timeout=15,
        )
        resp.raise_for_status()
        data = resp.json()
        token = data.get("access_token")
        expires_in = int(data.get("expires_in", 1800))
        if token:
            _TOKEN_CACHE["access_token"] = token
            _TOKEN_CACHE["expires_at"] = now + max(60, expires_in - 180)
            logger.info("Obtained OpenSky OAuth2 Bearer token (valid for ~%dm)", expires_in // 60)
            return {"Authorization": f"Bearer {token}"}
    except Exception as exc:
        logger.warning("OAuth2 token request failed (%s); falling back to anonymous mode.", exc)

    return {}


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def nearest_airport(lat: float, lon: float) -> tuple[str, str, float]:
    best = min(MOROCCO_AIRPORTS, key=lambda ap: haversine_km(lat, lon, ap[2], ap[3]))
    return best[0], best[1], round(haversine_km(lat, lon, best[2], best[3]), 1)


def classify_phase(on_ground: bool, alt_m: float, vrate: float) -> str:
    if on_ground:
        return "On Ground"
    if alt_m >= 8000:
        return "Cruising Transit"
    if vrate >= 2.5:
        return "Climbing / Departure"
    if vrate <= -2.5:
        return "Descending / Approach"
    return "Terminal / Low Altitude"


def resolve_departure_info(
    icao24: str,
    callsign: str,
    on_ground: bool,
    alt_m: float,
    vrate: float,
    ap_name: str,
    dist_km: float,
    obs_dt: datetime,
) -> dict[str, str]:
    """Track departure date, departure time, and origin airport for each live flight."""
    session = _FLIGHT_SESSIONS.get(icao24)
    obs_date_str = obs_dt.strftime("%Y-%m-%d")
    obs_time_str = obs_dt.strftime("%Y-%m-%d %H:%M:%S UTC")

    if on_ground:
        _FLIGHT_SESSIONS[icao24] = {
            "callsign": callsign,
            "was_on_ground": True,
            "ground_airport": ap_name if dist_km <= 25 else "Airport Apron",
            "departure_date": obs_date_str,
            "departure_time_utc": "Not Departed Yet (On Ground)",
            "departure_airport": ap_name if dist_km <= 25 else "On Ground",
        }
        return _FLIGHT_SESSIONS[icao24]

    if session is None:
        origin_label = (
            f"{ap_name} (Climbout)"
            if (dist_km <= 45 and alt_m < 3000 and vrate > 2.0)
            else "En-Route (In Flight)"
        )
        _FLIGHT_SESSIONS[icao24] = {
            "callsign": callsign,
            "was_on_ground": False,
            "ground_airport": None,
            "departure_date": obs_date_str,
            "departure_time_utc": f"{obs_time_str} (First Radar Contact)",
            "departure_airport": origin_label,
        }
    elif session.get("was_on_ground") or session.get("callsign") != callsign:
        origin_ap = session.get("ground_airport") or (ap_name if dist_km <= 35 else "Moroccan Airport")
        _FLIGHT_SESSIONS[icao24] = {
            "callsign": callsign,
            "was_on_ground": False,
            "ground_airport": origin_ap,
            "departure_date": obs_date_str,
            "departure_time_utc": f"{obs_time_str} (Confirmed Takeoff)",
            "departure_airport": origin_ap,
        }

    return _FLIGHT_SESSIONS[icao24]


def load_config() -> dict:
    cfg_path = Path(os.getenv("PIPELINE_CONFIG_PATH", "/app/config/pipeline.yml"))
    with cfg_path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def run_stream() -> None:
    cfg = load_config()
    osky = cfg["opensky"]
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "opensky-live")
    interval = int(os.getenv("STREAM_INTERVAL_SECONDS", "30"))

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        api_version=(3, 8, 0),
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        linger_ms=50,
    )
    auth_mode = (
        "OAuth2 Authenticated (4,000 credits/day)"
        if os.getenv("OPENSKY_CLIENT_ID")
        else "Anonymous (400 credits/day)"
    )
    logger.info("Connected to Kafka (%s) | Mode: %s | Interval: %ss", bootstrap, auth_mode, interval)

    while True:
        started = time.monotonic()
        try:
            headers = get_auth_headers()
            resp = requests.get(
                osky["states_url"],
                params=osky["bbox"],
                headers=headers,
                timeout=osky.get("request_timeout_seconds", 15),
            )
            if resp.status_code == 401 and headers:
                headers = get_auth_headers(force_refresh=True)
                resp = requests.get(
                    osky["states_url"],
                    params=osky["bbox"],
                    headers=headers,
                    timeout=osky.get("request_timeout_seconds", 15),
                )

            if resp.status_code == 429:
                retry_s = int(resp.headers.get("X-Rate-Limit-Retry-After-Seconds", 60))
                logger.warning("OpenSky rate limit (429) hit. Sleeping %ss...", retry_s)
                time.sleep(max(retry_s, 30))
                continue

            resp.raise_for_status()
            remaining = resp.headers.get("X-Rate-Limit-Remaining", "unknown")
            payload = resp.json()
            states = payload.get("states") or []

            extracted_dt = datetime.now(timezone.utc)
            api_unix = payload.get("time")
            radar_dt = (
                datetime.fromtimestamp(int(api_unix), tz=timezone.utc)
                if api_unix
                else extracted_dt
            )

            extracted_iso = extracted_dt.isoformat()
            radar_iso = radar_dt.isoformat()
            batch_id = extracted_dt.strftime("%Y%m%dT%H%M%SZ")
            sent = 0

            for sv in states:
                icao24 = (sv[0] or "").strip().lower()
                lon, lat = sv[5], sv[6]
                if not icao24 or lat is None or lon is None:
                    continue

                callsign = (sv[1] or "").strip() or "UNKNOWN"
                alt_m = float(sv[13] if sv[13] is not None else (sv[7] or 0.0))
                on_ground = bool(sv[8])
                speed_kmh = round(float(sv[9] or 0.0) * 3.6, 1)
                heading = float(sv[10] or 0.0)
                vrate = float(sv[11] or 0.0)
                ap_icao, ap_name, dist_km = nearest_airport(float(lat), float(lon))

                dep = resolve_departure_info(
                    icao24=icao24,
                    callsign=callsign,
                    on_ground=on_ground,
                    alt_m=alt_m,
                    vrate=vrate,
                    ap_name=ap_name,
                    dist_km=dist_km,
                    obs_dt=radar_dt,
                )

                event = {
                    "batch_id": batch_id,
                    "extracted_at_utc": extracted_iso,
                    "observed_at_utc": radar_iso,
                    "icao24": icao24,
                    "callsign": callsign,
                    "airline_prefix": (
                        callsign[:3].upper()
                        if len(callsign) >= 3 and callsign != "UNKNOWN"
                        else "UNKNOWN"
                    ),
                    "origin_country": (sv[2] or "Unknown").strip(),
                    "latitude": float(lat),
                    "longitude": float(lon),
                    "effective_altitude_m": alt_m,
                    "ground_speed_kmh": speed_kmh,
                    "true_track_deg": heading,
                    "on_ground": on_ground,
                    "flight_phase": classify_phase(on_ground, alt_m, vrate),
                    "nearest_airport_icao": ap_icao,
                    "airport_full_name": ap_name,
                    "distance_to_airport_km": dist_km,
                    "departure_date": dep["departure_date"],
                    "departure_time_utc": dep["departure_time_utc"],
                    "departure_airport": dep["departure_airport"],
                }
                producer.send(topic, key=icao24, value=event)
                sent += 1

            producer.flush()
            logger.info(
                "Published %d live aircraft to '%s' | Extracted: %s | Credits left: %s",
                sent,
                topic,
                extracted_dt.strftime("%H:%M:%S UTC"),
                remaining,
            )
        except Exception as exc:
            logger.error("Stream poll error: %s", exc)

        elapsed = time.monotonic() - started
        time.sleep(max(1.0, interval - elapsed))


if __name__ == "__main__":
    run_stream()