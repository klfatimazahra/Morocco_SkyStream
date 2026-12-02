import json
import os
import urllib.parse
from datetime import datetime, timedelta, timezone

import duckdb
import pandas as pd
import plotly.express as px
import pydeck as pdk
import streamlit as st

st.set_page_config(
    page_title="Moroccan Airspace & Airport Operations",
    page_icon="✈️",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# Hide sidebar completely & style executive cards, extraction banner, and top filter bar
st.markdown(
    """
    <style>
    [data-testid="stSidebar"], [data-testid="collapsedControl"] {
        display: none !important;
    }
    .block-container {
        padding-top: 1.1rem;
        padding-bottom: 1.5rem;
        max-width: 96%;
    }
    div[data-testid="stMetric"] {
        background: linear-gradient(145deg, #111827, #0b101b);
        border: 1px solid #243044;
        padding: 16px 20px;
        border-radius: 12px;
        box-shadow: 0 4px 12px rgba(0, 0, 0, 0.25);
    }
    .header-banner {
        display: flex;
        justify-content: space-between;
        align-items: center;
        padding: 14px 22px;
        background: #111827;
        border: 1px solid #243044;
        border-radius: 12px;
        margin-bottom: 12px;
    }
    .live-pill {
        background: rgba(16, 185, 129, 0.15);
        color: #34d399;
        border: 1px solid rgba(52, 211, 153, 0.4);
        padding: 5px 14px;
        border-radius: 999px;
        font-size: 0.84rem;
        font-weight: 600;
    }
    .map-timestamp-bar {
        display: flex;
        flex-wrap: wrap;
        justify-content: space-between;
        align-items: center;
        gap: 10px;
        background: linear-gradient(90deg, #0f172a, #1e293b);
        border: 1px solid #334155;
        border-left: 4px solid #facc15;
        border-radius: 8px;
        padding: 9px 14px;
        margin-bottom: 8px;
        font-size: 0.86rem;
        color: #e2e8f0;
    }
    </style>
    """,
    unsafe_allow_html=True,
)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin")
BUCKET_NAME = os.getenv("LAKEHOUSE_BUCKET", "lakehouse")
GOLD_BUCKET_PATH = f"s3://{BUCKET_NAME}/gold"
SILVER_BUCKET_PATH = f"s3://{BUCKET_NAME}/silver/observations"

MOROCCO_TZ = timezone(timedelta(hours=1))

# Crisp yellow airplane SVG pointing North (0 deg), rotated dynamically by flight heading
PLANE_SVG = """
<svg xmlns="http://www.w3.org/2000/svg" width="64" height="64" viewBox="0 0 64 64">
  <path fill="#FACC15" stroke="#0F172A" stroke-width="2.5" stroke-linejoin="round"
        d="M32 4 L36 22 L58 34 L58 40 L36 34 L36 50 L44 56 L44 60 L32 57 L20 60 L20 56 L28 50 L28 34 L6 40 L6 34 L28 22 Z"/>
</svg>
""".strip()
PLANE_ICON_URL = f"data:image/svg+xml;charset=utf-8,{urllib.parse.quote(PLANE_SVG)}"

FALLBACK_AIRPORTS = [
    ("GMMN", "CMN", "Casablanca", "Mohammed V International", "Primary International Hub", 33.3675, -7.5899),
    ("GMMX", "RAK", "Marrakech", "Menara Airport", "Primary International Hub", 31.6069, -8.0363),
    ("GMTT", "TNG", "Tangier", "Ibn Battouta Airport", "International Gateway", 35.7269, -5.9169),
    ("GMAD", "AGA", "Agadir", "Al Massira Airport", "International Gateway", 30.3250, -9.4131),
    ("GMFF", "FEZ", "Fès", "Saïss Airport", "Regional International", 33.9273, -4.9779),
    ("GMME", "RBA", "Rabat", "Salé Airport", "Capital Airport", 34.0515, -6.7515),
    ("GMFO", "OUD", "Oujda", "Angads Airport", "Regional International", 34.7872, -1.9240),
    ("GMMW", "NDR", "Nador", "El Aroui Airport", "Regional International", 34.9888, -3.0282),
    ("GMTA", "AHU", "Al Hoceima", "Cherif Al Idrissi Airport", "Regional Airport", 35.1771, -3.8395),
    ("GMMZ", "OZZ", "Ouarzazate", "Ouarzazate Airport", "Regional Airport", 30.9391, -6.9094),
    ("GMML", "EUN", "Laayoune", "Hassan I Airport", "Southern Hub", 27.1517, -13.2192),
    ("GMMH", "VIL", "Dakhla", "Dakhla Airport", "Southern Hub", 23.7183, -15.9320),
]

AIRLINE_FULL_NAMES = {
    "RAM": "Royal Air Maroc",
    "MAC": "Air Arabia Maroc",
    "RYR": "Ryanair",
    "RUK": "Ryanair UK",
    "EZY": "easyJet",
    "EJU": "easyJet Europe",
    "EZS": "easyJet Switzerland",
    "AFR": "Air France",
    "TVF": "Transavia France",
    "TRA": "Transavia",
    "VLG": "Vueling Airlines",
    "IBE": "Iberia",
    "IBS": "Iberia Express",
    "AEA": "Air Europa",
    "ANE": "Air Nostrum",
    "TAP": "TAP Air Portugal",
    "THY": "Turkish Airlines",
    "BAW": "British Airways",
    "EFW": "BA Euroflyer",
    "DLH": "Lufthansa",
    "EWG": "Eurowings",
    "CFG": "Condor",
    "KLM": "KLM Royal Dutch Airlines",
    "BEL": "Brussels Airlines",
    "SWR": "Swiss International Air Lines",
    "EDW": "Edelweiss Air",
    "ITY": "ITA Airways",
    "QTR": "Qatar Airways",
    "UAE": "Emirates",
    "ETD": "Etihad Airways",
    "SVA": "Saudia",
    "RJA": "Royal Jordanian",
    "MSR": "EgyptAir",
    "TAR": "Tunisair",
    "DAH": "Air Algérie",
    "TUI": "TUI fly",
    "TFL": "TUI fly Netherlands",
    "BLX": "TUI fly Nordic",
    "TOM": "TUI Airways",
    "EXS": "Jet2.com",
    "WZZ": "Wizz Air",
    "WMT": "Wizz Air Malta",
    "NOZ": "Norwegian Air Shuttle",
    "NSZ": "Norwegian Air Sweden",
    "SAS": "Scandinavian Airlines",
    "FIN": "Finnair",
    "LOT": "LOT Polish Airlines",
    "AUA": "Austrian Airlines",
    "EIN": "Aer Lingus",
    "LGL": "Luxair",
    "ACA": "Air Canada",
    "TSC": "Air Transat",
    "UAL": "United Airlines",
    "DAL": "Delta Air Lines",
    "AAL": "American Airlines",
    "CND": "Corendon Dutch Airlines",
    "CAI": "Corendon Airlines",
    "NJE": "NetJets Europe",
    "VJT": "VistaJet",
    "MAV": "Mavi Gök Airlines",
    "FHY": "Freebird Airlines",
    "SXS": "SunExpress",
}

PHASE_DISPLAY = {
    "On Ground": "Parked on Ground",
    "Climbing / Departure": "Taking Off / Climbing",
    "Descending / Approach": "Landing / Descending",
    "Cruising Transit": "Cruising at High Altitude",
    "Terminal / Low Altitude": "Low-Altitude / Airport Zone",
}


def resolve_airline_name(prefix: str | None) -> str:
    code = (prefix or "").strip().upper()
    if not code or code == "UNKNOWN":
        return "Private / Unidentified Operator"
    if code in AIRLINE_FULL_NAMES:
        return AIRLINE_FULL_NAMES[code]
    return f"Other Airline ({code})"


def assign_sector_name(lat: float) -> str:
    if lat >= 34.0:
        return "North / Gibraltar"
    if lat >= 31.0:
        return "Atlantic Central"
    if lat >= 27.0:
        return "Atlas / South"
    return "Sahara"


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
def load_airports_df() -> pd.DataFrame:
    try:
        df = query_gold(
            f"""
            SELECT DISTINCT
                icao_code,
                iata_code,
                municipality,
                airport_name,
                hub_tier,
                latitude,
                longitude
            FROM read_parquet('{GOLD_BUCKET_PATH}/dim_airport.parquet')
            ORDER BY municipality, airport_name
            """
        )
        if not df.empty:
            return df
    except Exception:
        pass

    return pd.DataFrame(
        FALLBACK_AIRPORTS,
        columns=[
            "icao_code",
            "iata_code",
            "municipality",
            "airport_name",
            "hub_tier",
            "latitude",
            "longitude",
        ],
    )


@st.cache_data(ttl=10, show_spinner=False)
def load_live_kafka_planes() -> pd.DataFrame:
    """Read the last 3 minutes of Kafka telemetry and keep each aircraft's latest position."""
    from kafka import KafkaConsumer, TopicPartition

    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    topic = os.getenv("KAFKA_TOPIC", "opensky-live")
    consumer = KafkaConsumer(
        bootstrap_servers=bootstrap,
        api_version=(3, 8, 0),
        request_timeout_ms=5000,
        consumer_timeout_ms=1500,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )
    try:
        tp = TopicPartition(topic, 0)
        consumer.assign([tp])
        end_offset = consumer.end_offsets([tp]).get(tp, 0)
        if end_offset == 0:
            return pd.DataFrame()

        # Pull last ~1,200 messages (~3-4 minutes of stream updates) to bridge brief receiver gaps
        start_offset = max(0, end_offset - 1200)
        consumer.seek(tp, start_offset)

        records = []
        deadline = datetime.now(timezone.utc).timestamp() + 2.0
        while datetime.now(timezone.utc).timestamp() < deadline:
            batch = consumer.poll(timeout_ms=300, max_records=1200)
            if not batch:
                if records:
                    break
                continue
            for msgs in batch.values():
                for msg in msgs:
                    records.append(msg.value)
            if consumer.position(tp) >= end_offset:
                break

        if not records:
            return pd.DataFrame()

        kdf = pd.DataFrame(records)
        kdf["obs_dt"] = pd.to_datetime(kdf["observed_at_utc"], format="ISO8601", utc=True)
        cutoff = kdf["obs_dt"].max() - timedelta(minutes=3)

        # Keep every active aircraft seen in the last 3 minutes using its newest coordinates
        kdf = (
            kdf[kdf["obs_dt"] >= cutoff]
            .sort_values("obs_dt")
            .drop_duplicates(subset=["icao24"], keep="last")
            .copy()
        )

        kdf["airline_full_name"] = kdf["airline_prefix"].apply(resolve_airline_name)
        kdf["flight_status"] = kdf["flight_phase"].map(PHASE_DISPLAY).fillna(kdf["flight_phase"])
        kdf["flight_number"] = kdf["callsign"].apply(
            lambda c: "Private / Unlisted Flight" if not c or c == "UNKNOWN" else str(c).strip()
        )
        kdf["sector_name"] = kdf["latitude"].astype(float).apply(assign_sector_name)
        kdf["is_terminal_traffic"] = kdf["on_ground"].fillna(False) | (
            kdf["effective_altitude_m"].fillna(0) < 3000
        )
        kdf["is_overflight"] = (~kdf["on_ground"].fillna(False)) & (
            kdf["effective_altitude_m"].fillna(0) >= 8000
        )
        for col, default in [
            ("departure_date", kdf["obs_dt"].dt.strftime("%Y-%m-%d")),
            ("departure_time_utc", kdf["obs_dt"].dt.strftime("%Y-%m-%d %H:%M:%S UTC")),
            ("departure_airport", "En-Route (In Flight)"),
            ("extracted_at_utc", kdf["observed_at_utc"]),
        ]:
            if col not in kdf.columns:
                kdf[col] = default
        return kdf
    finally:
        consumer.close()


def apply_top_filters(
    data: pd.DataFrame,
    sectors: list[str],
    airport_icao: str,
    scope: str,
    status_label: str,
) -> pd.DataFrame:
    if data.empty:
        return data
    out = data[data["sector_name"].isin(sectors)].copy()
    if airport_icao != "ALL":
        out = out[out["nearest_airport_icao"] == airport_icao]
    if scope == "Local Airport Arrivals & Departures":
        out = out[out["is_terminal_traffic"].fillna(False)]
    elif scope == "High-Altitude Overflights (Passing Through)":
        out = out[out["is_overflight"].fillna(False)]
    if status_label != "All Statuses":
        out = out[out["flight_status"] == status_label]
    return out


def build_airplane_radar_map(df: pd.DataFrame, airports_df: pd.DataFrame) -> pdk.Deck:
    """Render Flightradar24-style dark map with crisp, accurately oriented yellow aircraft."""
    latest = (
        df.sort_values("observed_at_utc")
        .groupby("icao24", as_index=False)
        .last()
        .dropna(subset=["latitude", "longitude"])
        .copy()
    )

    heading = pd.to_numeric(latest.get("true_track_deg", 0), errors="coerce").fillna(0.0)
    latest["icon_angle"] = (360.0 - heading) % 360.0
    latest["icon_data"] = [
        {"url": PLANE_ICON_URL, "width": 64, "height": 64, "anchorX": 32, "anchorY": 32}
        for _ in range(len(latest))
    ]
    latest["alt_fmt"] = latest["effective_altitude_m"].fillna(0).round(0).astype(int).astype(str) + " m"
    latest["spd_fmt"] = latest["ground_speed_kmh"].fillna(0).round(0).astype(int).astype(str) + " km/h"
    latest["dist_fmt"] = latest["distance_to_airport_km"].fillna(0).round(0).astype(int).astype(str) + " km"
    latest["dep_date_fmt"] = latest.get("departure_date", "N/A").fillna("N/A")
    latest["dep_time_fmt"] = latest.get("departure_time_utc", "N/A").fillna("N/A")
    latest["dep_origin_fmt"] = latest.get("departure_airport", "En-Route").fillna("En-Route")

    layers = []

    if not airports_df.empty:
        ap = airports_df.copy()
        layers.append(
            pdk.Layer(
                "ScatterplotLayer",
                data=ap,
                get_position="[longitude, latitude]",
                get_fill_color=[56, 189, 248, 210],
                get_line_color=[15, 23, 42, 255],
                line_width_min_pixels=1.5,
                get_radius=6000,
                radius_min_pixels=4,
                radius_max_pixels=6,
                pickable=False,
            )
        )
        layers.append(
            pdk.Layer(
                "TextLayer",
                data=ap,
                get_position="[longitude, latitude]",
                get_text="municipality",
                character_set="auto",
                get_size=11,
                get_color=[226, 232, 240, 225],
                get_alignment_baseline="'top'",
                get_pixel_offset=[0, 8],
                pickable=False,
            )
        )

    layers.append(
        pdk.Layer(
            "IconLayer",
            data=latest,
            get_icon="icon_data",
            get_position="[longitude, latitude]",
            get_angle="icon_angle",
            get_size=18,
            size_scale=1,
            size_min_pixels=13,
            size_max_pixels=20,
            pickable=True,
        )
    )

    view_state = pdk.ViewState(
        latitude=30.0,
        longitude=-8.5,
        zoom=4.6,
        pitch=0,
    )

    tooltip = {
        "html": (
            "<div style='font-family: sans-serif; font-size: 12px; line-height: 1.55;'>"
            "<b style='color:#FACC15; font-size:13px;'>✈️ {flight_number}</b> "
            "<span style='color:#94A3B8;'>({icao24})</span><br/>"
            "<b>Airline:</b> {airline_full_name}<br/>"
            "<b>Departure Date:</b> {dep_date_fmt}<br/>"
            "<b>Departure / Origin:</b> {dep_time_fmt}<br/>"
            "<b>Status:</b> {flight_status}<br/>"
            "<b>Nearest Airport:</b> {airport_full_name} ({dist_fmt})<br/>"
            "<b>Altitude:</b> {alt_fmt} &nbsp;|&nbsp; <b>Speed:</b> {spd_fmt}"
            "</div>"
        ),
        "style": {
            "backgroundColor": "#0F172A",
            "color": "#F8FAFC",
            "border": "1px solid #334155",
            "borderRadius": "8px",
            "padding": "9px 13px",
        },
    }

    return pdk.Deck(
        layers=layers,
        initial_view_state=view_state,
        map_style="https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json",
        tooltip=tooltip,
    )


# --- Executive Header ---
hdr_left, hdr_right = st.columns([4.6, 1])
with hdr_left:
    st.markdown(
        """
        <div class="header-banner">
            <div>
                <span style="font-size: 1.4rem; font-weight: 700; color: #f8fafc;">
                    ✈️ Moroccan Airspace & Airport Operations Monitor
                </span>
                <div style="font-size: 0.88rem; color: #94a3b8; margin-top: 3px;">
                    Real-Time Radar Stream, Airport Traffic Peaks, Airline Market Share & Ground Turnaround Times
                </div>
            </div>
            <span class="live-pill">● LIVE AUTO-REFRESH (15s)</span>
        </div>
        """,
        unsafe_allow_html=True,
    )
with hdr_right:
    st.write("")
    if st.button("🔄 Refresh Now", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

airports_df = load_airports_df()
airport_lookup = {
    row.icao_code: f"{row.municipality} — {row.airport_name}"
    for row in airports_df.itertuples()
}
airport_display_options = ["All Moroccan Airports"] + sorted(airport_lookup.values())
reverse_airport_lookup = {v: k for k, v in airport_lookup.items()}

# --- Top Horizontal Filter Bar ---
with st.container(border=True):
    f1, f2, f3, f4 = st.columns([1.5, 1.5, 1.3, 1.2])
    with f1:
        sector_filter = st.multiselect(
            "Airspace Region",
            options=["North / Gibraltar", "Atlantic Central", "Atlas / South", "Sahara"],
            default=["North / Gibraltar", "Atlantic Central", "Atlas / South", "Sahara"],
        )
    with f2:
        selected_airport_label = st.selectbox(
            "Airport",
            options=airport_display_options,
        )
        selected_airport_icao = (
            "ALL"
            if selected_airport_label == "All Moroccan Airports"
            else reverse_airport_lookup.get(selected_airport_label, "ALL")
        )
    with f3:
        traffic_scope = st.selectbox(
            "Flight Category",
            options=[
                "All Flights",
                "Local Airport Arrivals & Departures",
                "High-Altitude Overflights (Passing Through)",
            ],
        )
    with f4:
        phase_filter_label = st.selectbox(
            "Current Flight Status",
            options=["All Statuses"] + list(PHASE_DISPLAY.values()),
        )


@st.fragment(run_every=15)
def render_live_dashboard() -> None:
    kafka_error = None
    live_kafka_raw = pd.DataFrame()
    try:
        live_kafka_raw = load_live_kafka_planes()
    except Exception as exc:
        kafka_error = str(exc)

    gold_ready = False
    fct = pd.DataFrame()
    try:
        fct = query_gold(
            f"""
            SELECT
                f.*,
                a.airport_name,
                a.municipality,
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
        if not fct.empty:
            gold_ready = True
    except Exception:
        gold_ready = False

    if not gold_ready and live_kafka_raw.empty:
        st.info(
            "⏳ **Waiting for initial flight telemetry...** "
            "As soon as the Kafka live stream or warehouse pipeline produces its first batch, "
            "aircraft and airport charts will appear here automatically."
        )
        if kafka_error:
            st.caption(f"Stream connection status: `{kafka_error}`")
        return

    if gold_ready:
        if "true_track_deg" not in fct.columns:
            try:
                headings = query_gold(
                    f"""
                    SELECT LOWER(TRIM(icao24)) AS icao24, LAST(true_track_deg) AS true_track_deg
                    FROM read_parquet('{SILVER_BUCKET_PATH}/**/*.parquet', hive_partitioning=true)
                    GROUP BY 1
                    """
                )
                fct = fct.merge(headings, on="icao24", how="left")
            except Exception:
                fct["true_track_deg"] = 0.0

        fct["airport_full_name"] = fct.apply(
            lambda r: f"{r['municipality']} — {r['airport_name']}"
            if pd.notna(r.get("airport_name")) and pd.notna(r.get("municipality"))
            else str(r.get("nearest_airport_icao", "Unknown Airport")),
            axis=1,
        )
        fct["airline_full_name"] = fct["airline_prefix"].apply(resolve_airline_name)
        fct["flight_status"] = fct["flight_phase"].map(PHASE_DISPLAY).fillna(fct["flight_phase"])
        fct["flight_number"] = fct["callsign"].apply(
            lambda c: "Private / Unlisted Flight" if not c or c == "UNKNOWN" else str(c).strip()
        )
        fct_obs_dt = pd.to_datetime(fct["observed_at_utc"], format="ISO8601", utc=True)
        fct["departure_date"] = fct_obs_dt.dt.strftime("%Y-%m-%d")
        fct["departure_time_utc"] = fct_obs_dt.dt.strftime("%Y-%m-%d %H:%M UTC")
        fct["departure_airport"] = "Warehouse Snapshot"

    # Apply Top Filters to both Live Stream (Kafka) and Historical Warehouse (Gold)
    live_df = apply_top_filters(
        live_kafka_raw, sector_filter, selected_airport_icao, traffic_scope, phase_filter_label
    )
    hist_df = apply_top_filters(
        fct, sector_filter, selected_airport_icao, traffic_scope, phase_filter_label
    )

    # For map fallback when Kafka is starting, use ONLY the single newest warehouse timestamp
    latest_hist_snapshot = pd.DataFrame()
    if not hist_df.empty:
        newest_ts = hist_df["observed_at_utc"].max()
        latest_hist_snapshot = hist_df[hist_df["observed_at_utc"] == newest_ts].copy()

    active_df = live_df if not live_kafka_raw.empty else latest_hist_snapshot

    if active_df.empty:
        st.warning("No flights match your current filter selection. Try selecting 'All' in the filters above.")
        return

    # --- Top Executive KPI Summary ---
    total_aircraft = active_df["icao24"].nunique()
    terminal_share = active_df["is_terminal_traffic"].fillna(False).mean() * 100
    overflight_share = active_df["is_overflight"].fillna(False).mean() * 100

    terminal_only = active_df[active_df["is_terminal_traffic"].fillna(False)]
    top_hub = (
        terminal_only.groupby("airport_full_name")["icao24"]
        .nunique()
        .sort_values(ascending=False)
    )
    busiest_airport_name = top_hub.index[0].split(" — ")[0] if len(top_hub) else "No Local Traffic"
    busiest_airport_sub = (
        f"{top_hub.iloc[0]} aircraft near airport" if len(top_hub) else "All filtered flights are high-altitude"
    )

    if not hist_df.empty:
        ground_obs = hist_df[hist_df["flight_phase"] == "On Ground"].copy()
        if ground_obs.empty:
            parked_long = 0
        else:
            ground_obs["obs_ts"] = pd.to_datetime(ground_obs["observed_at_utc"], format="ISO8601", utc=True)
            ground_spans = (
                ground_obs.groupby("icao24")["obs_ts"]
                .agg(lambda s: float((s.max() - s.min()).total_seconds() / 60.0))
            )
            parked_long = int((pd.to_numeric(ground_spans, errors="coerce").fillna(0.0) >= 5.0).sum())
        parked_sub = "Stationary for 5+ min"
    else:
        parked_long = int((active_df["flight_phase"] == "On Ground").sum())
        parked_sub = "Currently on apron/runway"

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Active Aircraft Tracked", f"{total_aircraft:,}", "Live 3-min radar window")
    k2.metric("Airport Traffic vs. Overflights", f"{terminal_share:.0f}% Local", f"{overflight_share:.0f}% Passing Over")
    k3.metric("Busiest Airport", busiest_airport_name, busiest_airport_sub)
    k4.metric("Aircraft Parked on Ground", f"{parked_long}", parked_sub)

    st.write("")

    # --- 4 Clear Business Tabs ---
    tab1, tab2, tab3, tab4 = st.tabs(
        [
            "🗺️ Live Airspace Radar & Airport Activity",
            "🛫 Overflights vs. Local Airport Traffic",
            "🏢 Airlines & Aircraft Countries",
            "⏱️ Ground Turnaround & Flight History",
        ]
    )

    with tab1:
        col_map, col_wave = st.columns([1.25, 1])
        with col_map:
            if not live_kafka_raw.empty:
                extracted_dt = pd.to_datetime(live_kafka_raw["extracted_at_utc"], format="ISO8601", utc=True).max()
                radar_dt = pd.to_datetime(live_kafka_raw["observed_at_utc"], format="ISO8601", utc=True).max()
                age_sec = max(0, int((datetime.now(timezone.utc) - extracted_dt).total_seconds()))
                morocco_local_str = extracted_dt.astimezone(MOROCCO_TZ).strftime("%H:%M:%S")
                utc_str = extracted_dt.strftime("%Y-%m-%d %H:%M:%S UTC")
                radar_str = radar_dt.strftime("%H:%M:%S UTC")

                st.subheader("Live Airspace Radar (Real-Time Kafka Stream)")
                st.markdown(
                    f"""
                    <div class="map-timestamp-bar">
                        <span>📡 <b>Data Extracted At:</b> {utc_str} ({morocco_local_str} Morocco Time)</span>
                        <span>🛰️ <b>Radar Timestamp:</b> {radar_str} ({age_sec}s ago)</span>
                        <span>✈️ <b>Live Aircraft:</b> {len(live_df)}</span>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )
                deck = build_airplane_radar_map(live_df, airports_df)
            else:
                wh_dt = pd.to_datetime(latest_hist_snapshot["observed_at_utc"], format="ISO8601", utc=True).max()
                wh_local = wh_dt.astimezone(MOROCCO_TZ).strftime("%H:%M:%S")
                wh_utc = wh_dt.strftime("%Y-%m-%d %H:%M:%S UTC")
                st.subheader("Airspace Radar Map")
                st.markdown(
                    f"""
                    <div class="map-timestamp-bar">
                        <span>🕒 <b>Snapshot Extracted At:</b> {wh_utc} ({wh_local} Morocco Time)</span>
                        <span>⏳ <b>Status:</b> Connecting to live Kafka stream...</span>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )
                if kafka_error:
                    st.caption(f"Kafka stream note: `{kafka_error}`")
                deck = build_airplane_radar_map(latest_hist_snapshot, airports_df)

            st.pydeck_chart(deck, use_container_width=True, height=490)

        with col_wave:
            st.subheader("Busiest Airports by Aircraft Activity")
            st.caption("Unique aircraft detected near each Moroccan airport.")
            chart_source = hist_df if not hist_df.empty else active_df
            airport_counts = (
                chart_source.groupby("airport_full_name", as_index=False)["icao24"]
                .nunique()
                .rename(columns={"icao24": "Unique Aircraft"})
                .sort_values("Unique Aircraft", ascending=True)
                .tail(10)
            )
            fig_airports = px.bar(
                airport_counts,
                x="Unique Aircraft",
                y="airport_full_name",
                orientation="h",
                text_auto=True,
                color="Unique Aircraft",
                color_continuous_scale="Blues",
                labels={
                    "airport_full_name": "",
                    "Unique Aircraft": "Number of Unique Aircraft",
                },
                height=525,
            )
            fig_airports.update_layout(
                margin=dict(l=0, r=10, t=8, b=0),
                coloraxis_showscale=False,
            )
            st.plotly_chart(fig_airports, use_container_width=True)

        # Live Flight Schedule & Departure Tracker Table right below the map
        st.markdown("#### 📋 Live Flight Departure & Telemetry Board")
        board_df = (
            active_df.sort_values(["flight_status", "flight_number"])[
                [
                    "flight_number",
                    "airline_full_name",
                    "departure_date",
                    "departure_time_utc",
                    "flight_status",
                    "airport_full_name",
                    "effective_altitude_m",
                    "ground_speed_kmh",
                ]
            ]
            .rename(
                columns={
                    "flight_number": "Flight",
                    "airline_full_name": "Airline",
                    "departure_date": "Departure Date",
                    "departure_time_utc": "Departure / Origin Time",
                    "flight_status": "Status",
                    "airport_full_name": "Nearest Airport",
                    "effective_altitude_m": "Altitude (m)",
                    "ground_speed_kmh": "Speed (km/h)",
                }
            )
        )
        st.dataframe(board_df, use_container_width=True, hide_index=True, height=280)

    with tab2:
        st.subheader("Local Airport Flights vs. High-Altitude Overflights by Region")
        st.caption(
            "Compares flights arriving or departing Moroccan airports against international flights cruising overhead."
        )
        chart_source = (hist_df if not hist_df.empty else active_df).copy()
        chart_source["flight_category_label"] = chart_source.apply(
            lambda r: "High-Altitude Overflight (Cruising ≥ 8,000 m)"
            if bool(r["is_overflight"])
            else (
                "Local Airport Arrival / Departure (< 3,000 m)"
                if bool(r["is_terminal_traffic"])
                else "Mid-Altitude Climb or Descent"
            ),
            axis=1,
        )
        sector_split = (
            chart_source.groupby(["sector_name", "flight_category_label"], as_index=False)["icao24"]
            .nunique()
            .rename(columns={"icao24": "Unique Aircraft"})
        )
        fig_sector = px.bar(
            sector_split,
            x="sector_name",
            y="Unique Aircraft",
            color="flight_category_label",
            barmode="group",
            text_auto=True,
            color_discrete_map={
                "Local Airport Arrival / Departure (< 3,000 m)": "#10b981",
                "Mid-Altitude Climb or Descent": "#f59e0b",
                "High-Altitude Overflight (Cruising ≥ 8,000 m)": "#3b82f6",
            },
            labels={
                "sector_name": "Moroccan Airspace Region",
                "Unique Aircraft": "Number of Unique Aircraft",
                "flight_category_label": "Flight Category",
            },
            height=430,
        )
        fig_sector.update_layout(legend_title_text="Flight Category")
        st.plotly_chart(fig_sector, use_container_width=True)

    with tab3:
        chart_source = hist_df if not hist_df.empty else active_df
        c_air, c_country = st.columns(2)
        with c_air:
            st.subheader("Top Airlines Operating in Moroccan Airspace")
            st.caption("Ranked by number of active aircraft (excludes unidentified private flights).")
            carriers = (
                chart_source[chart_source["airline_full_name"] != "Private / Unidentified Operator"]
                .groupby("airline_full_name", as_index=False)["icao24"]
                .nunique()
                .rename(columns={"icao24": "Unique Aircraft"})
                .nlargest(12, "Unique Aircraft")
                .sort_values("Unique Aircraft", ascending=True)
            )
            fig_carriers = px.bar(
                carriers,
                x="Unique Aircraft",
                y="airline_full_name",
                orientation="h",
                text_auto=True,
                color="Unique Aircraft",
                color_continuous_scale="Teal",
                labels={
                    "airline_full_name": "",
                    "Unique Aircraft": "Number of Unique Aircraft",
                },
                height=430,
            )
            fig_carriers.update_layout(coloraxis_showscale=False)
            st.plotly_chart(fig_carriers, use_container_width=True)

        with c_country:
            st.subheader("Aircraft Country of Registration")
            st.caption("Breakdown of where active aircraft in Moroccan skies are registered.")
            countries = (
                chart_source.groupby("origin_country", as_index=False)["icao24"]
                .nunique()
                .rename(columns={"icao24": "Unique Aircraft"})
                .nlargest(12, "Unique Aircraft")
                .sort_values("Unique Aircraft", ascending=True)
            )
            fig_countries = px.bar(
                countries,
                x="Unique Aircraft",
                y="origin_country",
                orientation="h",
                text_auto=True,
                color="Unique Aircraft",
                color_continuous_scale="Purp",
                labels={
                    "origin_country": "",
                    "Unique Aircraft": "Number of Unique Aircraft",
                },
                height=430,
            )
            fig_countries.update_layout(coloraxis_showscale=False)
            st.plotly_chart(fig_countries, use_container_width=True)

    with tab4:
        st.subheader("Ground Turnaround & Flight Status History")
        st.caption(
            "Tracks how long aircraft remain parked on the ground at Moroccan airports and how their status changes over time."
        )
        if hist_df.empty:
            st.info(
                "⏳ Waiting for historical warehouse batches to accumulate multi-minute ground turnaround history."
            )
        else:
            history_df = (
                hist_df.groupby(
                    [
                        "icao24",
                        "airline_full_name",
                        "flight_number",
                        "airport_full_name",
                        "sector_name",
                        "flight_status",
                    ],
                    as_index=False,
                )
                .agg(
                    first_seen=("observed_at_utc", "min"),
                    last_seen=("observed_at_utc", "max"),
                    readings=("observed_at_utc", "count"),
                )
            )
            first_seen_dt = pd.to_datetime(history_df["first_seen"], format="ISO8601", utc=True)
            last_seen_dt = pd.to_datetime(history_df["last_seen"], format="ISO8601", utc=True)
            history_df["duration_mins"] = (
                (last_seen_dt - first_seen_dt)
                .dt.total_seconds()
                .div(60.0)
                .round(1)
            )
            history_df["flight_label"] = (
                history_df["airline_full_name"]
                + " — "
                + history_df["flight_number"]
                + " ("
                + history_df["icao24"].str.upper()
                + ")"
            )

            left_hist, right_hist = st.columns([1.25, 1])
            with left_hist:
                st.markdown("**Aircraft Parked on Ground at Moroccan Airports**")
                ground_df = (
                    history_df[history_df["flight_status"] == "Parked on Ground"]
                    .sort_values(["duration_mins", "last_seen"], ascending=[False, False])
                    .head(15)
                )
                if ground_df.empty:
                    st.info("No aircraft are currently detected parked on the ground under the active filters.")
                else:
                    display_ground = ground_df[
                        [
                            "airline_full_name",
                            "flight_number",
                            "airport_full_name",
                            "duration_mins",
                            "last_seen",
                        ]
                    ].rename(
                        columns={
                            "airline_full_name": "Airline",
                            "flight_number": "Flight Number",
                            "airport_full_name": "Airport",
                            "duration_mins": "Observed Ground Time (Min)",
                            "last_seen": "Last Detected (UTC)",
                        }
                    )
                    st.dataframe(display_ground, use_container_width=True, hide_index=True)

            with right_hist:
                st.markdown("**Inspect a Specific Flight's Journey**")
                flight_choices = sorted(history_df["flight_label"].unique().tolist())
                selected_flight = st.selectbox("Choose a Flight", options=flight_choices)
                single_flight = (
                    history_df[history_df["flight_label"] == selected_flight]
                    .sort_values("first_seen", ascending=False)[
                        ["flight_status", "airport_full_name", "sector_name", "first_seen", "last_seen"]
                    ]
                    .rename(
                        columns={
                            "flight_status": "Flight Status",
                            "airport_full_name": "Nearest Airport",
                            "sector_name": "Airspace Region",
                            "first_seen": "From (UTC)",
                            "last_seen": "To (UTC)",
                        }
                    )
                )
                st.dataframe(single_flight, use_container_width=True, hide_index=True)


render_live_dashboard()