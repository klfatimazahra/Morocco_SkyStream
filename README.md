# Moroccan Airspace & Airport Utilization — Lambda & Medallion Lakehouse

An end-to-end data engineering platform and analytics dashboard tracking aircraft movements, terminal hub waves, and transit overflights across Moroccan airspace. The stack runs locally via Docker Compose—combining a **real-time Apache Kafka speed layer** (dedicated strictly to the live airspace radar map and live departure board) with a **batch Medallion Lakehouse** (**MinIO S3**, **Apache Airflow**, **PySpark**, **dbt + DuckDB**, and **Streamlit**).

---

## 1. Data Sources & Dual-Pipeline Rationale

- **Live Telemetry — OpenSky Network REST API (`/api/states/all`):**

  - **Coverage:** Bounded to Moroccan airspace (`21.3°N–36.0°N, -17.1°W–-1.0°W`), spanning Tangier (`GMTT`) in the north down to Laayoune (`GMML`) and Dakhla (`GMMH`) in the south.Supports optional OpenSky OAuth2 client credentials (`OPENSKY_CLIENT_ID` / `OPENSKY_CLIENT_SECRET`) for 4,000 daily API credits, or runs out-of-the-box in anonymous mode.

  ![morocco bbox](image.png)
- **Why split into Speed + Batch:**

  - **Streaming Speed Layer (Live Radar Map Only):** `streaming/producer.py` polls live state vectors (`icao24`, `callsign`, coordinates, altitude, ground speed, heading) and publishes them directly to Kafka (`opensky-live`). This feeds **only the live radar map and live flight departure board** in Streamlit so aircraft positions update immediately without batch scheduling delay.
  - **Batch Medallion Layer (Historical & Operational Analytics):** Scheduled Airflow DAGs land raw JSON snapshots in MinIO Bronze, clean and enrich them with PySpark into Silver Parquet, and build Gold star-schema marts and **SCD Type 2** flight-phase histories in DuckDB/dbt.
- **Reference Airports — MoroccoAPI v2 (`dbt seed`):**

  - **Coverage:** Active Moroccan commercial and regional airports (`dbt/seeds/moroccan_airports.csv`), deterministically fetched via `scripts/fetch_airports.py` (filtering out closed airfields and heliports).
  - **Why chosen:** Airport coordinates and ICAO codes change rarely; versioning them as a committed `dbt seed` guarantees reproducible spatial joins (`nearest_airport_icao` and Haversine distance) offline without adding runtime API failure points.

---

## 2. System Architecture

```mermaid
flowchart LR
    subgraph Sources ["External & Seed Data"]
        OS["OpenSky Network API<br/>(/api/states/all)"]
        MA["moroccan_airports.csv<br/>(dbt seed from MoroccoAPI)"]
    end

    subgraph Streaming ["Real-Time Speed Layer (Live Radar Map Only)"]
        KP["Kafka Producer<br/>(streaming/producer.py)"]
        KF[("Apache Kafka<br/>Topic: opensky-live")]
        KUI["Kafka UI (:8085)<br/>Inspect Live Stream"]
        KP --> KF
        KF -.-> KUI
    end

    subgraph Orchestration ["Airflow Chained DAGs (Batch Layer)"]
        D1["DAG 01: Bronze Ingest<br/>(collect/ingest.py)"]
        D2["DAG 02: Silver Transform<br/>(spark/bronze_to_silver.py)"]
        D3["DAG 03: Gold Warehouse<br/>(dbt + DuckDB: seed, freshness, snapshot, build)"]
        D1 -->|TriggerDagRunOperator| D2
        D2 -->|TriggerDagRunOperator| D3
    end

    subgraph MinIO ["MinIO S3 Lakehouse (s3://lakehouse)"]
        B[("Bronze Layer<br/>bronze/opensky/dt=*/run_*.json")]
        S[("Silver Layer<br/>silver/observations/dt=*/.parquet")]
        G[("Gold Layer<br/>gold/*.parquet + snap_aircraft_status")]
    end

    subgraph Consumption ["Visual Inspection & BI"]
        ST["Streamlit Dashboard (:8501)<br/>Embedded DuckDB + Live Radar & Gold KPIs"]
    end

    OS --> KP
    OS --> D1 --> B
    B --> D2 --> S
    S -->|DuckDB httpfs read_parquet| D3
    MA --> D3
    D3 -->|DuckDB COPY TO Parquet| G
    KF -.->|Live radar map & departure board| ST
    G -.->|DuckDB httpfs read_parquet| ST
```

### Key Architectural Guarantees

- **Dedicated Speed vs. Batch Isolation:** Kafka powers the real-time radar map and departure tracker on the main dashboard tab, while all multi-batch airport waves, carrier shares, and ground turnaround analytics read cleanly from the Gold lakehouse layer.
- **Stateful SCD Type 2 Persistence:** `dbt snapshot` maintains `snap_aircraft_status` inside a mounted DuckDB database (`./data/duckdb/warehouse.duckdb`) so historical `dbt_valid_from` / `dbt_valid_to` intervals survive container restarts, then exports every Gold model and snapshot as `.parquet` to `s3://lakehouse/gold/`.
- **Telemetry Noise Deadband:** PySpark applies a `±2.5 m/s` vertical-rate deadband before classifying `flight_phase` so minor barometric altitude jitter does not create false SCD Type 2 version thrashing.

---

## 3. How to Deploy & Run

### Prerequisites

- **Docker Desktop** (with at least 4 GB RAM allocated)
- Optional: **DuckDB CLI** installed locally if you want to launch the Silver browser UI (`make silver-ui`)

### Quickstart

1. **Configure environment variables** (never commit `.env`):

   ```bash
   cp .env.example .env
   ```

   *(Works out of the box in anonymous OpenSky mode; optionally add `OPENSKY_CLIENT_ID` and `OPENSKY_CLIENT_SECRET` in `.env` for 4,000 daily credits.)*
2. **Build and start the entire stack:**

   ```bash
   docker compose up -d --build
   ```

   This builds the images, provisions the MinIO `lakehouse` bucket automatically via `minio-init`, starts Kafka + Kafka UI + the live producer for the radar map, and launches Airflow and Streamlit.


### Service Interfaces

| Service                                  | URL                                           | Credentials / Notes                                                                  |
| :--------------------------------------- | :-------------------------------------------- | :----------------------------------------------------------------------------------- |
| **Streamlit Operations Dashboard** | [http://localhost:8501](http://localhost:8501) | Live Kafka radar map, departure board, executive KPIs & historical Gold charts       |
| **Airflow Web UI**                 | [http://localhost:8080](http://localhost:8080) | `admin` / `admin` (orchestrates Bronze → Silver → Gold batch DAGs)             |
| **Kafka UI**                       | [http://localhost:8085](http://localhost:8085) | Inspect the `opensky-live` topic, broker health & real-time aircraft JSON messages |
| **MinIO S3 Console**               | [http://localhost:9001](http://localhost:9001) | browse `bronze/`, `silver/`, and `gold/` objects                               |

---

## 4. Data Model & Business Questions Answered

- **Fact Table (`fct_airspace_observation`):** Grain = 1 deduplicated aircraft transponder observation per poll (`observation_id`), linked to `dim_aircraft`, `dim_airport`, `dim_airspace_sector`, and `dim_date`.
- **SCD Type 2 Snapshot (`snap_aircraft_status`):** Tracks changes in `flight_phase`, `nearest_airport_icao`, and `airspace_sector` per `icao24` transponder.
- **Data Quality Tests:** `unique` and `not_null` on all primary/surrogate keys, `relationships` between fact and all 4 dimensions, `accepted_values` on sectors and flight phases, `dbt source freshness` on raw Bronze JSON arrival timestamps, and a singular SQL test (`assert_valid_morocco_bounds.sql`).
- **Business Question Models (`dbt/models/kpis/`):**
  1. `v_kpi_airport_waves`: *Which Moroccan airports experience the sharpest hourly traffic concentration across morning, midday, and evening waves?*
  2. `v_kpi_overflight_split`: *What share of aircraft detected in Moroccan airspace are high-altitude overflights (`>= 8,000 m`) versus terminal traffic (`< 3,000 m` within 35 km of an airport)?*
  3. `v_kpi_carrier_share`: *Which airline callsign prefixes and registration countries dominate traffic across Morocco's four airspace sectors?*
  4. `v_kpi_ground_persistence`: *Which aircraft remain `On Ground` across multiple consecutive batches versus transitioning flight phases (powered by SCD2)?*

---
