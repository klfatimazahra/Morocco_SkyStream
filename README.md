# Moroccan Airspace & Airport Utilization — Medallion Lakehouse

An end-to-end batch data engineering pipeline and analytics dashboard tracking aircraft movements, terminal hub waves, and transit overflights across Moroccan airspace. The entire stack runs locally with a single `docker compose up` command—combining **MinIO (S3)**, **Apache Airflow** (3 chained DAGs), **PySpark**, **dbt + DuckDB**, and **Streamlit**.

---

## 1. Data Sources & Rationale

* **Live Telemetry — OpenSky Network REST API (`/api/states/all`):**
  * **Coverage:** Bounded to Moroccan airspace (`21.3°N–36.0°N, -17.1°W–-1.0°W`), spanning Tangier (`GMTT`) in the north down to Laayoune (`GMML`) and Dakhla (`GMMH`) in the south.
  * **Why chosen:** Updates every 10 seconds with live transponder state vectors (`icao24`, `callsign`, `origin_country`, coordinates, barometric altitude, ground speed, vertical rate, and `on_ground` status). Polling in short 10-second bursts captures true flight-phase transitions (`On Ground`, `Climbing / Departure`, `Cruising Transit`, `Descending / Approach`) for **SCD Type 2** tracking while staying within OpenSky's free daily credit tier.
* **Reference Airports — MoroccoAPI v2 (`dbt seed`):**
  * **Coverage:** Active Moroccan commercial and regional airports (`dbt/seeds/moroccan_airports.csv`), deterministically fetched via `scripts/fetch_airports.py` (filtering out closed airfields and heliports).
  * **Why chosen:** Airport coordinates and ICAO codes change rarely; versioning them as a committed `dbt seed` guarantees reproducible spatial joins (`nearest_airport_icao` and Haversine distance) offline without adding runtime API failure points.

---

## 2. System Architecture

```mermaid
flowchart LR
    subgraph Sources ["External & Seed Data"]
        OS["OpenSky Network API<br/>(10s micro-batch polls)"]
        MA["moroccan_airports.csv<br/>(dbt seed from MoroccoAPI)"]
    end

    subgraph Orchestration ["Airflow Chained DAGs"]
        D1["DAG 01: Bronze Ingest<br/>(collect/ingest.py)"]
        D2["DAG 02: Silver Transform<br/>(spark/bronze_to_silver.py)"]
        D3["DAG 03: Gold Warehouse<br/>(dbt seed, freshness, snapshot, build)"]
        D1 -->|TriggerDagRunOperator| D2
        D2 -->|TriggerDagRunOperator| D3
    end

    subgraph MinIO ["MinIO S3 Lakehouse (s3://lakehouse)"]
        B[("Bronze Layer<br/>bronze/opensky/dt=*/run_*.json")]
        S[("Silver Layer<br/>silver/observations/dt=*/.parquet")]
        G[("Gold Layer<br/>gold/*.parquet + snap_aircraft_status")]
    end

    subgraph Consumption ["Visual Inspection & BI"]
        UI["DuckDB Browser UI (:4213)<br/>Inspect Silver Parquet"]
        ST["Streamlit Dashboard (:8501)<br/>Auto-refreshing Gold KPIs"]
    end

    OS --> D1 --> B
    B --> D2 --> S
    S --> D3
    MA --> D3
    D3 --> G
    S -.->|httpfs read_parquet| UI
    G -.->|httpfs read_parquet| ST
```

### Key Architectural Guarantees
* **Stateful SCD Type 2 Persistence:** `dbt snapshot` maintains `snap_aircraft_status` inside a mounted DuckDB database (`./data/duckdb/warehouse.duckdb`) so historical `dbt_valid_from` / `dbt_valid_to` intervals survive container restarts, then exports every Gold model and snapshot as `.parquet` to `s3://lakehouse/gold/`.
* **Zero File-Lock Contention:** Streamlit and the DuckDB Silver UI query MinIO Parquet files over HTTP (`httpfs`) using isolated `:memory:` DuckDB sessions—never locking `warehouse.duckdb` while Airflow runs.
* **Telemetry Noise Deadband:** PySpark applies a `±2.5 m/s` vertical-rate deadband before classifying `flight_phase` so minor barometric altitude jitter does not create false SCD Type 2 version thrashing.

---

## 3. How to Deploy & Run

### Prerequisites
* Docker Desktop (with at least 4 GB RAM allocated)
* Optional: DuckDB CLI installed locally if you want to launch the Silver browser UI (`make silver-ui`)

### Quickstart
1. **Configure environment variables** (never commit `.env`):
   ```bash
   cp .env.example .env
   ```
   *(Works out of the box in anonymous OpenSky mode; optionally add `OPENSKY_CLIENT_ID` and `OPENSKY_CLIENT_SECRET` in `.env` for 4,000 daily credits.)*

2. **Start the entire stack in one command:**
   ```bash
   make up
   ```
   This builds the images, provisions the MinIO `lakehouse` bucket automatically via `minio-init`, and starts Airflow and Streamlit.

3. **Trigger the end-to-end pipeline:**
   ```bash
   make trigger
   ```
   `01_bronze_ingest_opensky` runs automatically every hour (`@hourly`) and chains into `02_silver_spark_transform` and `03_gold_dbt_warehouse`.

### Service Interfaces
| Service | URL | Credentials / Notes |
| :--- | :--- | :--- |
| **Streamlit Gold Dashboard** | `http://localhost:8501` | Auto-refreshing executive KPIs, airspace map & SCD2 explorer |
| **Airflow Web UI** | `http://localhost:8080` | Check container logs (`docker logs morocco-airflow`) for generated `admin` password |
| **MinIO S3 Console** | `http://localhost:9001` | `minioadmin` / `minioadmin` (browse `bronze/`, `silver/`, `gold/` objects) |
| **DuckDB Silver Table UI** | `http://localhost:4213` | Run `make silver-ui` locally to inspect Silver Parquet rows & column profiles |

---

## 4. Data Model & Business Questions Answered

* **Fact Table (`fct_airspace_observation`):** Grain = 1 deduplicated aircraft transponder observation per poll (`observation_id`), linked to `dim_aircraft`, `dim_airport`, `dim_airspace_sector`, and `dim_date`.
* **SCD Type 2 Snapshot (`snap_aircraft_status`):** Tracks changes in `flight_phase`, `nearest_airport_icao`, and `airspace_sector` per `icao24` transponder.
* **Data Quality Tests:** `unique` and `not_null` on all primary/surrogate keys, `relationships` between fact and all 4 dimensions, `accepted_values` on sectors and flight phases, `dbt source freshness` on raw Bronze JSON arrival timestamps, and a singular SQL test (`assert_valid_morocco_bounds.sql`).
* **Business Question Models (`dbt/models/analyses/`):**
  1. `v_kpi_airport_waves`: *Which Moroccan airports experience the sharpest hourly traffic concentration across morning, midday, and evening waves?*
  2. `v_kpi_overflight_split`: *What share of aircraft detected in Moroccan airspace are high-altitude overflights (`>= 8,000 m`) versus terminal traffic (`< 3,000 m` within 35 km of an airport)?*
  3. `v_kpi_carrier_share`: *Which airline callsign prefixes and registration countries dominate traffic across Morocco's four airspace sectors?*
  4. `v_kpi_ground_persistence`: *Which aircraft remain `On Ground` across multiple consecutive batches versus transitioning flight phases (powered by SCD2)?*

---

## 5. Honest Limitations & Proxy Metrics

* **Batch Sampling Proxy vs. Continuous ATC Radar:** Because Airflow ingests short 10-second bursts once per hour rather than streaming 24/7, observation counts and SCD2 state durations represent **periodic statistical utilization samples**, not an exhaustive log of every takeoff and landing.
* **ADS-B Receiver Coverage Blind Spots:** OpenSky relies on community ground-based ADS-B receivers. High-altitude en-route traffic is captured reliably nationwide, whereas low-altitude and apron (`On Ground`) signals have stronger coverage around major hubs (`GMMN`, `GMMX`, `GMTT`, `GMAD`) than over the High Atlas mountains or deep Sahara.
* **Heuristic Flight Phase & Terminal Classification:** `flight_phase` and `is_terminal_traffic` are inferred from barometric altitude, vertical rate (`±2.5 m/s` deadband), and Haversine distance to the nearest airport rather than official ONDA/air-traffic-control flight plans.

---

## 6. Security & Cost

* **Zero Cloud Cost:** Runs 100% locally on Docker with open-source components (MinIO, Apache Airflow, PySpark, DuckDB, dbt Core, Streamlit).
* **Secret Hygiene:** `.env`, runtime `data/duckdb/*.duckdb`, and `data/minio/` volumes are excluded via `.gitignore`.