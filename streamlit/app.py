import os
from datetime import datetime, timezone
import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

st.set_page_config(
    page_title="Morocco Airspace & Airport Intelligence",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# Completely hide sidebar & toggle button + style executive cards & top filter bar
st.markdown(
    """
    <style>
    [data-testid="stSidebar"], [data-testid="collapsedControl"] {
        display: none !important;
    }
    .block-container {
        padding-top: 1.4rem;
        padding-bottom: 1.5rem;
        max-width: 96%;
    }
    div[data-testid="stMetric"] {
        background: linear-gradient(145deg, #111622, #0b0f17);
        border: 1px solid #232b3e;
        padding: 16px 20px;
        border-radius: 12px;
        box-shadow: 0 4px 12px rgba(0, 0, 0, 0.25);
    }
    .header-banner {
        display: flex;
        justify-content: space-between;
        align-items: center;
        padding: 12px 20px;
        background: #111622;
        border: 1px solid #232b3e;
        border-radius: 12px;
        margin-bottom: 14px;
    }
    .live-pill {
        background: rgba(16, 185, 129, 0.15);
        color: #34d399;
        border: 1px solid rgba(52, 211, 153, 0.4);
        padding: 4px 12px;
        border-radius: 999px;
        font-size: 0.82rem;
        font-weight: 600;
    }
    </style>
    """,
    unsafe_allow_html=True,
)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
GOLD_BUCKET_PATH = f"s3://{os.getenv('LAKEHOUSE_BUCKET', 'lakehouse')}/gold"

PHASE_COLORS = {
    "On Ground": "#f59e0b",
    "Climbing / Departure": "#10b981",
    "Descending / Approach": "#ef4444",
    "Cruising Transit": "#3b82f6",
    "Terminal / Low Altitude": "#a855f7",
}


def get_duckdb_conn() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("INSTALL httpfs; LOAD httpfs;")
    con.execute(
        f"""
        CREATE OR REPLACE SECRET minio_secret (
            TYPE s3,
            PROVIDER config,
            KEY_ID '{MINIO_ACCESS_KEY}',
            SECRET '{MINIO_SECRET_KEY}',
            ENDPOINT '{MINIO_ENDPOINT}',
            URL_STYLE 'path',
            USE_SSL false
        );
        """
    )
    return con


@st.cache_data(ttl=25, show_spinner=False)
def query_gold(sql: str) -> pd.DataFrame:
    con = get_duckdb_conn()
    try:
        return con.execute(sql).df()
    finally:
        con.close()


@st.cache_data(ttl=120, show_spinner=False)
def load_airport_options() -> list[str]:
    try:
        df = query_gold(
            f"""
            SELECT DISTINCT icao_code, municipality
            FROM read_parquet('{GOLD_BUCKET_PATH}/dim_airport.parquet')
            ORDER BY icao_code
            """
        )
        return ["All Airports"] + [
            f"{row.icao_code} — {row.municipality}" for row in df.itertuples()
        ]
    except Exception:
        return ["All Airports"]


# --- Top Executive Header Bar ---
hdr_left, hdr_right = st.columns([4.5, 1])
with hdr_left:
    st.markdown(
        """
        <div class="header-banner">
            <div>
                <span style="font-size: 1.35rem; font-weight: 700; color: #f8fafc;">
                    ✈️ Moroccan Airspace & Airport Utilization Intelligence
                </span>
                <div style="font-size: 0.85rem; color: #94a3b8; margin-top: 2px;">
                    Medallion Lakehouse (Bronze OpenSky → Silver PySpark → Gold dbt/DuckDB)
                </div>
            </div>
            <span class="live-pill">● AUTO-REFRESH: 30s</span>
        </div>
        """,
        unsafe_allow_html=True,
    )
with hdr_right:
    st.write("")
    if st.button("🔄 Refresh Now", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

# --- Top Horizontal Filter Bar ---
with st.container(border=True):
    f1, f2, f3, f4 = st.columns([1.6, 1.3, 1.2, 1.2])
    with f1:
        sector_filter = st.multiselect(
            "Airspace Sector",
            options=["North / Gibraltar", "Atlantic Central", "Atlas / South", "Sahara"],
            default=["North / Gibraltar", "Atlantic Central", "Atlas / South", "Sahara"],
        )
    with f2:
        selected_airport_label = st.selectbox(
            "Focus Airport (ICAO)",
            options=load_airport_options(),
        )
        selected_airport = (
            "All Airports"
            if selected_airport_label == "All Airports"
            else selected_airport_label.split(" — ")[0].strip()
        )
    with f3:
        traffic_scope = st.selectbox(
            "Traffic Classification",
            options=[
                "All Traffic",
                "Terminal / Airport (<3,000m)",
                "En-Route Overflight (≥8,000m)",
            ],
        )
    with f4:
        phase_filter = st.selectbox(
            "Flight Phase",
            options=[
                "All Phases",
                "On Ground",
                "Climbing / Departure",
                "Descending / Approach",
                "Cruising Transit",
                "Terminal / Low Altitude",
            ],
        )


@st.fragment(run_every=30)
def render_live_dashboard() -> None:
    try:
        fct = query_gold(
            f"""
            SELECT
                f.*,
                a.airport_name,
                a.iata_code,
                a.municipality,
                a.hub_tier,
                ac.callsign,
                ac.airline_prefix,
                ac.origin_country,
                s.sector_name
            FROM read_parquet('{GOLD_BUCKET_PATH}/fct_airspace_observation.parquet') f
            LEFT JOIN read_parquet('{GOLD_BUCKET_PATH}/dim_airport.parquet') a
                ON f.nearest_airport_icao = a.icao_code
            LEFT JOIN read_parquet('{GOLD_BUCKET_PATH}/dim_aircraft.parquet') ac
                ON f.icao24 = ac.icao24
            LEFT JOIN read_parquet('{GOLD_BUCKET_PATH}/dim_airspace_sector.parquet') s
                ON f.sector_id = s.sector_id
            """
        )
    except Exception:
        st.info(
            "⏳ **Waiting for Gold Parquet files...** "
            "Once `gold_dbt_warehouse` completes in Airflow (`http://localhost:8080`), "
            "this view will populate automatically within 30 seconds."
        )
        return

    try:
        snap = query_gold(
            f"SELECT * FROM read_parquet('{GOLD_BUCKET_PATH}/snap_aircraft_status.parquet')"
        )
    except Exception:
        snap = pd.DataFrame()

    if fct.empty:
        st.warning("Gold tables exist in S3 but contain 0 observations yet.")
        return

    # Freshness timestamp banner
    latest_ts = pd.to_datetime(fct["observed_at_utc"], utc=True).max()
    age_mins = max(0, int((datetime.now(timezone.utc) - latest_ts).total_seconds() // 60))
    last_ui_refresh = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    st.caption(
        f"Latest Telemetry Batch: **{latest_ts.strftime('%Y-%m-%d %H:%M:%S UTC')}** "
        f"({age_mins}m ago)  •  Dashboard Synced: **{last_ui_refresh}**"
    )

    # Apply Top Filters
    df = fct[fct["sector_name"].isin(sector_filter)].copy()
    if selected_airport != "All Airports":
        df = df[df["nearest_airport_icao"] == selected_airport]
    if traffic_scope == "Terminal / Airport (<3,000m)":
        df = df[df["is_terminal_traffic"]]
    elif traffic_scope == "En-Route Overflight (≥8,000m)":
        df = df[df["is_overflight"]]
    if phase_filter != "All Phases":
        df = df[df["flight_phase"] == phase_filter]

    if df.empty:
        st.warning("No aircraft match the selected top filters. Broaden your filter selection above.")
        return

    # --- Executive KPI Row ---
    total_aircraft = df["icao24"].nunique()
    terminal_share = df["is_terminal_traffic"].mean() * 100
    overflight_share = df["is_overflight"].mean() * 100

    terminal_only = df[df["is_terminal_traffic"]]
    top_hub = (
        terminal_only.groupby(["nearest_airport_icao", "municipality"])["icao24"]
        .nunique()
        .sort_values(ascending=False)
    )
    top_hub_label = f"{top_hub.index[0][0]} ({top_hub.index[0][1]})" if len(top_hub) else "None in Terminal"
    top_hub_sub = f"{top_hub.iloc[0]} terminal aircraft" if len(top_hub) else "All aircraft en-route"

    ground_persisted = 0
    if not snap.empty and "observation_span_minutes" in snap.columns:
        ground_persisted = snap[
            (snap["flight_phase"] == "On Ground")
            & (snap["observation_span_minutes"].fillna(0) >= 10)
        ]["icao24"].nunique()

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Unique Airframes Tracked", f"{total_aircraft:,}", f"{len(df):,} deduplicated vectors")
    k2.metric("Terminal vs. Overflight", f"{terminal_share:.1f}% Terminal", f"{overflight_share:.1f}% Overflight")
    k3.metric("Busiest Airport Hub", top_hub_label, top_hub_sub)
    k4.metric("Ground Stays (SCD2)", f"{ground_persisted}", "≥ 10m On Ground")

    st.write("")

    # --- 4 Business Question Tabs ---
    tab1, tab2, tab3, tab4 = st.tabs(
        [
            "🗺️ 1. Live Airspace & Airport Waves",
            "🛫 2. Overflight vs. Terminal Split",
            "🏢 3. Airline & Country Market Share",
            "🕒 4. SCD2 State & Ground History",
        ]
    )

    with tab1:
        col_map, col_wave = st.columns([1.2, 1])
        with col_map:
            st.subheader("Latest Aircraft Positions by Flight Phase")
            latest_positions = (
                df.sort_values("observed_at_utc")
                .groupby("icao24", as_index=False)
                .last()
                .dropna(subset=["latitude", "longitude"])
            )
            fig_map = px.scatter_mapbox(
                latest_positions,
                lat="latitude",
                lon="longitude",
                color="flight_phase",
                color_discrete_map=PHASE_COLORS,
                hover_name="callsign",
                hover_data={
                    "icao24": True,
                    "nearest_airport_icao": True,
                    "municipality": True,
                    "effective_altitude_m": ":.0f",
                    "ground_speed_kmh": ":.0f",
                    "latitude": False,
                    "longitude": False,
                },
                zoom=4.6,
                center={"lat": 30.8, "lon": -7.5},
                mapbox_style="carto-darkmatter",
                height=440,
            )
            fig_map.update_traces(marker=dict(size=9, opacity=0.9))
            fig_map.update_layout(margin=dict(l=0, r=0, t=6, b=0), legend_title_text="Flight Phase")
            st.plotly_chart(fig_map, use_container_width=True)

        with col_wave:
            st.subheader("Traffic Concentration by Airport & Hour (UTC)")
            df["hour_utc"] = pd.to_datetime(df["observed_at_utc"], utc=True).dt.hour
            top_6_icaos = df.groupby("nearest_airport_icao")["icao24"].nunique().nlargest(6).index
            waves = (
                df[df["nearest_airport_icao"].isin(top_6_icaos)]
                .groupby(["hour_utc", "nearest_airport_icao"], as_index=False)["icao24"]
                .nunique()
            )
            fig_wave = px.bar(
                waves,
                x="hour_utc",
                y="icao24",
                color="nearest_airport_icao",
                labels={
                    "hour_utc": "Hour (UTC)",
                    "icao24": "Unique Aircraft",
                    "nearest_airport_icao": "Nearest Airport",
                },
                height=440,
            )
            fig_wave.update_layout(margin=dict(l=0, r=0, t=6, b=0), bargap=0.2)
            st.plotly_chart(fig_wave, use_container_width=True)

    with tab2:
        st.subheader("Transit Corridor Workload vs. Terminal Airport Demand by Sector")
        df["traffic_category"] = df.apply(
            lambda r: "High-Altitude Overflight (≥8,000m)"
            if r["is_overflight"]
            else ("Terminal Operations (<3,000m)" if r["is_terminal_traffic"] else "Mid-Altitude Climb/Descent"),
            axis=1,
        )
        sector_split = (
            df.groupby(["sector_name", "traffic_category"], as_index=False)["icao24"]
            .nunique()
        )
        fig_sector = px.bar(
            sector_split,
            x="sector_name",
            y="icao24",
            color="traffic_category",
            barmode="group",
            labels={
                "sector_name": "Moroccan Airspace Sector",
                "icao24": "Unique Aircraft",
                "traffic_category": "Traffic Segment",
            },
            height=410,
        )
        st.plotly_chart(fig_sector, use_container_width=True)

    with tab3:
        c_air, c_country = st.columns(2)
        with c_air:
            st.subheader("Top Airlines by ICAO Callsign Prefix")
            carriers = (
                df[df["airline_prefix"].notna() & (df["airline_prefix"] != "UNKNOWN")]
                .groupby("airline_prefix", as_index=False)["icao24"]
                .nunique()
                .nlargest(12, "icao24")
                .sort_values("icao24")
            )
            fig_carriers = px.bar(
                carriers,
                x="icao24",
                y="airline_prefix",
                orientation="h",
                labels={"icao24": "Unique Aircraft", "airline_prefix": "Carrier Prefix"},
                height=410,
            )
            st.plotly_chart(fig_carriers, use_container_width=True)

        with c_country:
            st.subheader("Aircraft Registration Country Footprint")
            countries = (
                df.groupby("origin_country", as_index=False)["icao24"]
                .nunique()
                .nlargest(12, "icao24")
            )
            fig_countries = px.treemap(
                countries,
                path=["origin_country"],
                values="icao24",
                height=410,
            )
            st.plotly_chart(fig_countries, use_container_width=True)

    with tab4:
        st.subheader("SCD Type 2 Aircraft Phase & Sector Transitions (`snap_aircraft_status`)")
        if snap.empty:
            st.info("Snapshot table `snap_aircraft_status.parquet` is not available yet.")
        else:
            aircraft_ids = sorted(snap["icao24"].dropna().unique().tolist())
            chosen_icao = st.selectbox("Select Aircraft Transponder (`icao24`)", aircraft_ids)
            history = snap[snap["icao24"] == chosen_icao].sort_values("dbt_valid_from", ascending=False)
            st.dataframe(
                history[
                    [
                        "icao24",
                        "callsign",
                        "flight_phase",
                        "nearest_airport_icao",
                        "airspace_sector",
                        "dbt_valid_from",
                        "dbt_valid_to",
                    ]
                ],
                use_container_width=True,
                hide_index=True,
            )


render_live_dashboard()