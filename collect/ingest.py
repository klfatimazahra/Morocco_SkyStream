"""Bronze layer ingestion: polls OpenSky anonymously every 10s and lands raw JSON in S3/MinIO."""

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


def load_config() -> dict:
    cfg_path = Path(os.getenv("PIPELINE_CONFIG_PATH", "/opt/airflow/config/pipeline.yml"))
    with cfg_path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f)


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
        logger.info("Created S3 lakehouse bucket: %s", bucket)


def run_ingestion(target_date: str | None = None) -> str:
    cfg = load_config()
    bucket = os.getenv("LAKEHOUSE_BUCKET", cfg["lakehouse"]["bucket"])
    bronze_prefix = cfg["lakehouse"]["bronze_prefix"]
    osky_cfg = cfg["opensky"]

    s3 = get_s3_client()
    ensure_bucket_exists(s3, bucket)

    now_utc = datetime.now(timezone.utc)
    dt_str = target_date or now_utc.strftime("%Y-%m-%d")
    run_id = now_utc.strftime("%Y%m%dT%H%M%SZ")

    logger.info("Starting anonymous OpenSky micro-batch for dt=%s, run_id=%s", dt_str, run_id)

    polls = int(osky_cfg["polls_per_run"])
    interval = int(osky_cfg["poll_interval_seconds"])
    saved_files = 0

    for poll_idx in range(1, polls + 1):
        poll_started = time.monotonic()
        try:
            resp = requests.get(
                osky_cfg["states_url"],
                params=osky_cfg["bbox"],
                timeout=osky_cfg["request_timeout_seconds"],
            )
            if resp.status_code == 429:
                retry_after = resp.headers.get("X-Rate-Limit-Retry-After-Seconds", "unknown")
                logger.warning("OpenSky rate limit (429) hit on poll %d; retry-after=%ss.", poll_idx, retry_after)
                break

            resp.raise_for_status()
            raw_payload = resp.json()
            state_count = len(raw_payload.get("states") or [])

            envelope = {
                "run_id": run_id,
                "poll_index": poll_idx,
                "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
                "bbox": osky_cfg["bbox"],
                "api_time": raw_payload.get("time"),
                "states": raw_payload.get("states") or [],
            }

            object_key = f"{bronze_prefix}/dt={dt_str}/run_{run_id}_poll_{poll_idx:02d}.json"
            s3.put_object(
                Bucket=bucket,
                Key=object_key,
                Body=json.dumps(envelope).encode("utf-8"),
                ContentType="application/json",
            )
            saved_files += 1
            logger.info("Poll %d/%d -> s3://%s/%s (%d aircraft)", poll_idx, polls, bucket, object_key, state_count)

        except requests.RequestException as exc:
            logger.error("Poll %d/%d failed: %s", poll_idx, polls, exc)

        if poll_idx < polls:
            elapsed = time.monotonic() - poll_started
            sleep_for = max(0.0, interval - elapsed)
            if sleep_for > 0:
                time.sleep(sleep_for)

    if saved_files == 0:
        raise RuntimeError("No Bronze files were saved during this OpenSky ingestion batch.")

    logger.info("Completed Bronze batch: %d raw JSON files written for dt=%s", saved_files, dt_str)
    return dt_str


if __name__ == "__main__":
    run_ingestion()