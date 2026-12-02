"""Bronze layer ingestion: automatically runs in OAuth2 Account mode or Anonymous mode depending on .env."""

import json
import logging
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import boto3
import requests
import yaml
from botocore.client import Config

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("bronze_ingest")

TOKEN_URL = "https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token"


def load_config() -> dict:
    cfg_path = Path(os.getenv("PIPELINE_CONFIG_PATH", "/opt/airflow/config/pipeline.yml"))
    with cfg_path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def get_auth_headers() -> tuple[dict[str, str], str]:
    """Return (headers, mode_label) based on OPENSKY_CLIENT_ID / OPENSKY_CLIENT_SECRET in .env."""
    client_id = (os.getenv("OPENSKY_CLIENT_ID") or "").strip()
    client_secret = (os.getenv("OPENSKY_CLIENT_SECRET") or "").strip()

    if not client_id or not client_secret:
        return {}, "Anonymous (400 credits/day)"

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
        token = resp.json().get("access_token")
        if token:
            return {"Authorization": f"Bearer {token}"}, "OAuth2 Account (4,000 credits/day)"
    except Exception as exc:
        logger.warning("OAuth2 token request failed (%s); falling back to Anonymous mode.", exc)

    return {}, "Anonymous Fallback (400 credits/day)"


def get_s3_client():
    endpoint = os.getenv("MINIO_ENDPOINT", "minio:9000")
    return boto3.client(
        "s3",
        endpoint_url=f"http://{endpoint}",
        aws_access_key_id=os.getenv("MINIO_ROOT_USER", "minioadmin"),
        aws_secret_access_key=os.getenv("MINIO_ROOT_PASSWORD", "minioadmin"),
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_bucket_exists(s3, bucket: str) -> None:
    try:
        s3.head_bucket(Bucket=bucket)
    except Exception:
        s3.create_bucket(Bucket=bucket)


def run_ingestion(target_date: str | None = None) -> str:
    cfg = load_config()
    bucket = os.getenv("LAKEHOUSE_BUCKET", cfg["lakehouse"]["bucket"])
    bronze_prefix = cfg["lakehouse"]["bronze_prefix"]
    osky_cfg = cfg["opensky"]

    s3 = get_s3_client()
    ensure_bucket_exists(s3, bucket)
    headers, mode_label = get_auth_headers()

    now_utc = datetime.now(timezone.utc)
    dt_str = target_date or now_utc.strftime("%Y-%m-%d")
    run_id = now_utc.strftime("%Y%m%dT%H%M%SZ")

    logger.info("Starting OpenSky micro-batch | Mode: %s | dt=%s | run_id=%s", mode_label, dt_str, run_id)

    polls = int(osky_cfg.get("polls_per_run", 1))
    interval = int(osky_cfg.get("poll_interval_seconds", 10))
    saved_files = 0

    for poll_idx in range(1, polls + 1):
        poll_started = time.monotonic()
        try:
            resp = requests.get(
                osky_cfg["states_url"],
                params=osky_cfg["bbox"],
                headers=headers,
                timeout=osky_cfg["request_timeout_seconds"],
            )
            if resp.status_code == 401 and headers:
                headers, mode_label = get_auth_headers()
                resp = requests.get(
                    osky_cfg["states_url"],
                    params=osky_cfg["bbox"],
                    headers=headers,
                    timeout=osky_cfg["request_timeout_seconds"],
                )

            if resp.status_code == 429:
                retry_s = resp.headers.get("X-Rate-Limit-Retry-After-Seconds", "unknown")
                logger.warning("OpenSky rate limit (429) hit on poll %d; retry-after=%ss.", poll_idx, retry_s)
                break

            resp.raise_for_status()
            remaining = resp.headers.get("X-Rate-Limit-Remaining", "unknown")
            raw_payload = resp.json()
            states = raw_payload.get("states") or []

            envelope = {
                "run_id": run_id,
                "poll_index": poll_idx,
                "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
                "bbox": osky_cfg["bbox"],
                "api_time": raw_payload.get("time"),
                "states": states,
            }

            object_key = f"{bronze_prefix}/dt={dt_str}/run_{run_id}_poll_{poll_idx:02d}.json"
            s3.put_object(
                Bucket=bucket,
                Key=object_key,
                Body=json.dumps(envelope).encode("utf-8"),
                ContentType="application/json",
            )
            saved_files += 1
            logger.info(
                "Poll %d/%d -> s3://%s/%s (%d aircraft | credits left: %s)",
                poll_idx,
                polls,
                bucket,
                object_key,
                len(states),
                remaining,
            )
        except Exception as exc:
            logger.error("Poll %d/%d failed: %s", poll_idx, polls, exc)

        if poll_idx < polls:
            sleep_for = max(0.0, interval - (time.monotonic() - poll_started))
            if sleep_for > 0:
                time.sleep(sleep_for)

    if saved_files == 0:
        raise RuntimeError("No Bronze files were saved during this ingestion batch.")

    return dt_str


if __name__ == "__main__":
    run_ingestion()