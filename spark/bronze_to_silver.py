"""Silver layer PySpark job: cleans Bronze OpenSky JSON into partitioned Parquet on MinIO."""

import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import yaml
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ArrayType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("silver_spark")


def load_config() -> dict:
    cfg_path = Path(os.getenv("PIPELINE_CONFIG_PATH"))
    with cfg_path.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def build_spark_session(cfg: dict) -> SparkSession:
    endpoint = os.getenv("MINIO_ENDPOINT")
    access_key = os.getenv("MINIO_ROOT_USER")
    secret_key = os.getenv("MINIO_ROOT_PASSWORD")
    silver_cfg = cfg["silver"]

    spark = (
        SparkSession.builder.appName("BronzeToSilver")
        .master("local[*]")
        .config("spark.driver.memory", silver_cfg["spark_driver_memory"])
        .config("spark.sql.shuffle.partitions", str(silver_cfg["spark_shuffle_partitions"]))
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.hadoop.fs.s3a.endpoint", f"http://{endpoint}")
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def run_silver_transform(target_date: str | None = None) -> str:
    cfg = load_config()
    bucket = os.getenv("LAKEHOUSE_BUCKET", cfg["lakehouse"]["bucket"])
    bronze_prefix = cfg["lakehouse"]["bronze_prefix"]
    silver_prefix = cfg["lakehouse"]["silver_prefix"]
    deadband = float(cfg["silver"]["vertical_rate_deadband_ms"])

    dt_str = target_date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    bronze_path = f"s3a://{bucket}/{bronze_prefix}/dt={dt_str}/*.json"
    silver_path = f"s3a://{bucket}/{silver_prefix}"

    spark = build_spark_session(cfg)

    try:
        # OpenSky states array contains heterogeneous primitive/array elements; read elements as strings and cast safely
        bronze_schema = StructType(
            [
                StructField("run_id", StringType(), True),
                StructField("poll_index", IntegerType(), True),
                StructField("ingested_at_utc", StringType(), True),
                StructField("api_time", LongType(), True),
                StructField("states", ArrayType(ArrayType(StringType())), True),
            ]
        )

        logger.info("Reading Bronze JSON files from %s", bronze_path)
        raw_df = spark.read.schema(bronze_schema).json(bronze_path)

        exploded_df = raw_df.select(
            F.col("run_id"),
            F.col("poll_index"),
            F.to_timestamp("ingested_at_utc").alias("ingested_at_utc"),
            F.col("api_time"),
            F.explode_outer("states").alias("sv"),
        ).filter(F.col("sv").isNotNull())

        # Map OpenSky fixed positional state-vector indices (0..16)
        parsed_df = exploded_df.select(
            F.lower(F.trim(F.col("sv")[0])).alias("icao24"),
            F.coalesce(F.nullif(F.trim(F.col("sv")[1]), F.lit("")), F.lit("UNKNOWN")).alias("callsign"),
            F.trim(F.col("sv")[2]).alias("origin_country"),
            F.col("sv")[3].cast(LongType()).alias("time_position"),
            F.col("sv")[4].cast(LongType()).alias("last_contact"),
            F.col("sv")[5].cast(DoubleType()).alias("longitude"),
            F.col("sv")[6].cast(DoubleType()).alias("latitude"),
            F.col("sv")[7].cast(DoubleType()).alias("baro_altitude_m"),
            F.col("sv")[8].cast("boolean").alias("on_ground"),
            F.col("sv")[9].cast(DoubleType()).alias("velocity_ms"),
            F.col("sv")[10].cast(DoubleType()).alias("true_track_deg"),
            F.col("sv")[11].cast(DoubleType()).alias("vertical_rate_ms"),
            F.col("sv")[13].cast(DoubleType()).alias("geo_altitude_m"),
            F.trim(F.col("sv")[14]).alias("squawk"),
            F.col("sv")[16].cast(IntegerType()).alias("position_source"),
            F.col("run_id"),
            F.col("poll_index"),
            F.col("ingested_at_utc"),
            F.col("api_time"),
        ).filter(
            F.col("icao24").isNotNull()
            & F.col("latitude").isNotNull()
            & F.col("longitude").isNotNull()
        )

        # Deduplicate identical transponder state updates across overlapping polls
        dedup_df = parsed_df.withColumn(
            "event_epoch", F.coalesce(F.col("time_position"), F.col("last_contact"), F.col("api_time"))
        )
        dedup_window = Window.partitionBy("icao24", "event_epoch").orderBy(F.col("ingested_at_utc").desc())
        clean_df = (
            dedup_df.withColumn("rn", F.row_number().over(dedup_window))
            .filter(F.col("rn") == 1)
            .drop("rn")
        )

        # Enrich with speed in km/h, deadband-filtered flight_phase, and Moroccan airspace_sector
        enriched_df = (
            clean_df.withColumn("observed_at_utc", F.to_timestamp(F.from_unixtime(F.col("event_epoch"))))
            .withColumn("ground_speed_kmh", F.round(F.coalesce(F.col("velocity_ms"), F.lit(0.0)) * 3.6, 2))
            .withColumn(
                "effective_altitude_m",
                F.coalesce(F.col("baro_altitude_m"), F.col("geo_altitude_m"), F.lit(0.0)),
            )
            .withColumn(
                "flight_phase",
                F.when(F.col("on_ground") == F.lit(True), F.lit("On Ground"))
                .when(F.col("vertical_rate_ms") >= F.lit(deadband), F.lit("Climbing / Departure"))
                .when(F.col("vertical_rate_ms") <= F.lit(-deadband), F.lit("Descending / Approach"))
                .when(F.col("effective_altitude_m") >= F.lit(8000.0), F.lit("Cruising Transit"))
                .otherwise(F.lit("Terminal / Low Altitude")),
            )
            .withColumn(
                "airspace_sector",
                F.when(F.col("latitude") >= F.lit(34.2), F.lit("North / Gibraltar"))
                .when(F.col("latitude") >= F.lit(31.5), F.lit("Atlantic Central"))
                .when(F.col("latitude") >= F.lit(27.5), F.lit("Atlas / South"))
                .otherwise(F.lit("Sahara")),
            )
            .withColumn("dt", F.lit(dt_str))
        )

        row_count = enriched_df.count()
        logger.info("Writing %d deduplicated Silver records to %s/dt=%s", row_count, silver_path, dt_str)

        (
            enriched_df.coalesce(1)
            .write.mode("overwrite")
            .partitionBy("dt")
            .parquet(silver_path)
        )

        return dt_str
    finally:
        spark.stop()


if __name__ == "__main__":
    arg_date = sys.argv[1] if len(sys.argv) > 1 else None
    run_silver_transform(arg_date)