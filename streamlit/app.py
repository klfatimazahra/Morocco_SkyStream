import os
import urllib.parse
from datetime import datetime, timezone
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

# Hide sidebar completely & style executive KPI cards and top filter bar
st.markdown(
    """
    <style>
    [data-testid="stSidebar"], [data-testid="collapsedControl"] {
        display: none !important;
    }
    .block-container {
        padding-top: 1.2rem;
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
        margin-bottom: 14px;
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

# Crisp yellow airplane SVG icon pointing North (0 deg), rotated dynamically by flight heading
PLANE_SVG = """
<svg xmlns="http://www.w3.org/2000/svg" width="64" height="64" viewBox="0 0 64 64">
  <path fill="#FACC15" stroke="#0F172A" stroke-width="2.5" stroke-linejoin="round"
        d="M32 4 L36 22 L58 34 L58 40 L36 34 L36 50 L44 56 L44 60 L32 57 L20 60 L20 56 L28 50 L28 34 L6 40 L6 34 L28 22 Z"/>
</svg>
""".strip()
PLANE_ICON_URL = f"data:image/svg+xml;charset=utf-8,{urllib.parse.quote(PLANE_SVG)}"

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
        return query_gold(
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
    except Exception:
        return pd.DataFrame()


def build_airplane_radar_map(df: pd.DataFrame, airports_df: pd.DataFrame) -> pdk.Deck:
    """Render Flightradar24-style dark map with rotated yellow airplane icons."""
    latest = (
        df.sort_values("observed_at_utc")
        .groupby("icao24", as_index=False)
        .last()
        .dropna(subset=["latitude", "longitude"])
        .copy()
    )

    heading = pd.to_numeric(latest.get("true_track_deg", 0), errors="coerce").fillna(0.0)
    # PyDeck IconLayer rotates counter-clockwise; convert clockwise compass heading to CCW angle
    latest["icon_angle"] = (360.0 - heading) % 360.0
    latest["icon_data"] = [
        {"url": PLANE_ICON_URL, "width": 64, "height": 64, "anchorX": 32, "anchorY": 32}
        for _ in range(len(latest))
    ]
    latest["alt_fmt"] = latest["effective_altitude_m"].fillna(0).round(0).astype(int).astype(str) + " m"
    latest["spd_fmt"] = latest["ground_speed_kmh"].fillna(0).round(0).astype(int).astype(str) + " km/h"
    latest["dist_fmt"] = latest["distance_to_airport_km"].fillna(0).round(0).astype(int).astype(str) + " km"

    layers = []

    # Subtle Moroccan airport markers & city labels
    if not airports_df.empty:
        ap = airports_df.copy()
        layers.append(
            pdk.Layer(
                "ScatterplotLayer",
                data=ap,
                get_position="[longitude, latitude]",
                get_fill_color=[56, 189, 248, 190],
                get_line_color=[15, 23, 42, 255],
                line_width_min_pixels=1.5,
                get_radius=6500,
                radius_min_pixels=4,
                radius_max_pixels=7,
                pickable=False,
            )
        )
        layers.append(
            pdk.Layer(
                "TextLayer",
                data=ap,
                get_position="[longitude, latitude]",
                get_text="municipality",
                get_size=12,
                get_color=[226, 232, 240, 220],
                get_alignment_baseline="'top'",
                get_pixel_offset=[0, 8],
                pickable=False,
            )
        )

    # Yellow airplane icons oriented in direction of flight
    layers.append(
        pdk.Layer(
            "IconLayer",
            data=latest,
            get_icon="icon_data",
            get_position="[longitude, latitude]",
            get_angle="icon_angle",
            get_size=28,
            size_scale=1,
            size_min_pixels=18,
            size_max_pixels=34,
            pickable=True,
        )
    )

    view_state = pdk.ViewState(
        latitude=31.2,
        longitude=-7.5,
        zoom=4.8,
        pitch=0,
    )

    tooltip = {
        "html": (
            "<div style='font-family: sans-serif; font-size: 12px; line-height: 1.5;'>"
            "<b style='color:#FACC15; font-size:13px;'>✈️ {flight_number}</b><br/>"
            "<b>Airline:</b> {airline_full_name}<br/>"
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
            "padding": "8px 12px",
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
                    Flight Activity, Airport Traffic Peaks, Airline Market Share & Ground Turnaround Times
                </div>
            </div>
            <span class="live-pill">● AUTO-REFRESH (30s)</span>
        </div>
        """,
        unsafe_allow_html=True,
    )
with hdr_right:
    st.write("")
    if st.button("🔄 Refresh Data", use_container_width=True):
        st.cache_data.clear()
        st.rerun()

airports_df = load_airports_df()
airport_lookup = (
    {
        row.icao_code: f"{row.municipality} — {row.airport_name}"
        for row in airports_df.itertuples()
    }
    if not airports_df.empty
    else {}
)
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


@st.fragment(run_every=30)
def render_live_dashboard() -> None:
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
    except Exception:
        st.info(
            "⏳ **Waiting for initial flight data...** "
            "As soon as the first batch finishes processing, aircraft positions and airport charts will appear automatically."
        )
        return

    if fct.empty:
        st.warning("No flight records have been received yet.")
        return

    # Pull flight heading (true_track_deg) from Silver if not yet materialized in Gold fact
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

    # Full human-readable labels for non-technical users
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

    # Freshness status line
    latest_ts = pd.to_datetime(fct["observed_at_utc"], utc=True).max()
    age_mins = max(0, int((datetime.now(timezone.utc) - latest_ts).total_seconds() // 60))
    synced_time = datetime.now(timezone.utc).strftime("%H:%M:%S UTC")
    st.caption(
        f"Latest Radar Batch: **{latest_ts.strftime('%Y-%m-%d %H:%M UTC')}** "
        f"({age_mins} min ago)  •  Screen Refreshed: **{synced_time}**"
    )

    # Apply Top Filters
    df = fct[fct["sector_name"].isin(sector_filter)].copy()
    if selected_airport_icao != "ALL":
        df = df[df["nearest_airport_icao"] == selected_airport_icao]
    if traffic_scope == "Local Airport Arrivals & Departures":
        df = df[df["is_terminal_traffic"]]
    elif traffic_scope == "High-Altitude Overflights (Passing Through)":
        df = df[df["is_overflight"]]
    if phase_filter_label != "All Statuses":
        df = df[df["flight_status"] == phase_filter_label]

    if df.empty:
        st.warning("No flights match your current filter selection. Try selecting 'All' in the filters above.")
        return

    # --- Top Executive KPI Summary ---
    total_aircraft = df["icao24"].nunique()
    terminal_share = df["is_terminal_traffic"].mean() * 100
    overflight_share = df["is_overflight"].mean() * 100

    terminal_only = df[df["is_terminal_traffic"]]
    top_hub = (
        terminal_only.groupby("airport_full_name")["icao24"]
        .nunique()
        .sort_values(ascending=False)
    )
    busiest_airport_name = top_hub.index[0].split(" — ")[0] if len(top_hub) else "No Local Traffic"
    busiest_airport_sub = (
        f"{top_hub.iloc[0]} aircraft near airport" if len(top_hub) else "All filtered flights are high-altitude"
    )

    ground_spans = (
        df[df["flight_phase"] == "On Ground"]
        .groupby("icao24")["observed_at_utc"]
        .agg(lambda s: (pd.to_datetime(s).max() - pd.to_datetime(s).min()).total_seconds() / 60.0)
    )
    parked_long = int((ground_spans >= 5).sum())

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Active Aircraft Tracked", f"{total_aircraft:,}", "Unique aircraft in view")
    k2.metric("Airport Traffic vs. Overflights", f"{terminal_share:.0f}% Local", f"{overflight_share:.0f}% Passing Over")
    k3.metric("Busiest Airport", busiest_airport_name, busiest_airport_sub)
    k4.metric("Aircraft Parked on Ground", f"{parked_long}", "Stationary for 5+ min")

    st.write("")

    # --- 4 Clear Business Tabs ---
    tab1, tab2, tab3, tab4 = st.tabs(
        [
            "🗺️ Airspace Radar & Airport Activity",
            "🛫 Overflights vs. Local Airport Traffic",
            "🏢 Airlines & Aircraft Countries",
            "⏱️ Ground Turnaround & Flight History",
        ]
    )

    with tab1:
        col_map, col_wave = st.columns([1.25, 1])
        with col_map:
            st.subheader("Airspace Radar Map")
            st.caption("Each airplane points in its actual direction of flight. Hover over any plane for flight details.")
            deck = build_airplane_radar_map(df, airports_df)
            st.pydeck_chart(deck, use_container_width=True, height=490)

        with col_wave:
            st.subheader("Busiest Airports by Aircraft Activity")
            st.caption("Total unique aircraft detected near each Moroccan airport during the selected period.")
            airport_counts = (
                df.groupby("airport_full_name", as_index=False)["icao24"]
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
                height=490,
            )
            fig_airports.update_layout(
                margin=dict(l=0, r=10, t=8, b=0),
                coloraxis_showscale=False,
            )
            st.plotly_chart(fig_airports, use_container_width=True)

    with tab2:
        st.subheader("Local Airport Flights vs. High-Altitude Overflights by Region")
        st.caption(
            "Compares flights arriving or departing Moroccan airports against international flights cruising overhead."
        )
        df["flight_category_label"] = df.apply(
            lambda r: "High-Altitude Overflight (Cruising ≥ 8,000 m)"
            if r["is_overflight"]
            else (
                "Local Airport Arrival / Departure (< 3,000 m)"
                if r["is_terminal_traffic"]
                else "Mid-Altitude Climb or Descent"
            ),
            axis=1,
        )
        sector_split = (
            df.groupby(["sector_name", "flight_category_label"], as_index=False)["icao24"]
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
        c_air, c_country = st.columns(2)
        with c_air:
            st.subheader("Top Airlines Operating in Moroccan Airspace")
            st.caption("Ranked by number of active aircraft (excludes unidentified private flights).")
            carriers = (
                df[df["airline_full_name"] != "Private / Unidentified Operator"]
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
                df.groupby("origin_country", as_index=False)["icao24"]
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

        history_df = (
            df.groupby(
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
        history_df["duration_mins"] = (
            (pd.to_datetime(history_df["last_seen"]) - pd.to_datetime(history_df["first_seen"]))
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