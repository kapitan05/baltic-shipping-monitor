"""Streamlit dashboard for Baltic Weather & Shipping Monitor.

Supports two data backends selectable in the sidebar:
- HBase Thrift (:9090) + Gold Parquet directory (for live VM demos)
- Local fixture preview (`tests/fixtures/`) for offline demos without the VM

Run locally:
    uv run streamlit run src/baltic_monitor/dashboard/app.py
"""

from __future__ import annotations

import pathlib
from typing import Any

import pandas as pd

from baltic_monitor.contracts import (
    WEATHER_POINTS,
    is_storm_condition,
    nearest_weather_point,
)
from baltic_monitor.serving.hbase_client import HBaseStore

DEFAULT_FIXTURES = pathlib.Path(__file__).resolve().parents[3] / "tests" / "fixtures"


def load_fixture_snapshot(fixtures_dir: pathlib.Path = DEFAULT_FIXTURES) -> dict[str, pd.DataFrame]:
    """Build live-like DataFrames from local fixture Parquet files for offline preview."""
    pos_df = pd.read_parquet(fixtures_dir / "s1_positions_sample.parquet")
    wx_df = pd.read_parquet(fixtures_dir / "w1_weather_sample.parquet")
    latest_wx = wx_df.sort_values("time_utc").groupby("point_id", as_index=False).tail(1)
    wx_map = latest_wx.set_index("point_id").to_dict("index")

    enriched: list[dict[str, Any]] = []
    for row in pos_df.to_dict("records"):
        pt = nearest_weather_point(float(row["lat"]), float(row["lon"]))
        w = wx_map.get(pt.point_id, {})
        gust = w.get("wind_gusts_10m")
        wave = w.get("wave_height")
        enriched.append(
            {
                "mmsi": int(row["mmsi"]),
                "lat": float(row["lat"]),
                "lon": float(row["lon"]),
                "sog": row.get("sog"),
                "point_id": pt.point_id,
                "wind_speed_10m": w.get("wind_speed_10m"),
                "wind_gusts_10m": gust,
                "wave_height": wave,
                "is_storm": is_storm_condition(gust, wave),
            }
        )

    return {
        "vessels": pd.DataFrame(enriched),
        "weather": latest_wx,
        "delays": pd.DataFrame(),
        "events": pd.DataFrame(),
    }


def load_hbase_snapshot(host: str, port: int) -> dict[str, pd.DataFrame]:
    """Read live serving tables directly from HBase via Thrift."""
    store = HBaseStore.connect(host=host, port=port)
    try:
        return {
            "vessels": pd.DataFrame(store.scan_vessel_states(limit=1000)),
            "weather": pd.DataFrame(list(store.get_weather_now_map().values())),
            "delays": pd.DataFrame(store.scan_port_delays()),
            "events": pd.DataFrame(store.scan_events()),
        }
    finally:
        store.close()


def load_optional_parquet(path: pathlib.Path) -> pd.DataFrame:
    if not path.exists():
        return pd.DataFrame()
    return pd.read_parquet(path)


def render_app() -> None:
    import plotly.express as px
    import streamlit as st

    st.set_page_config(page_title="Baltic Weather & Shipping Monitor", layout="wide")
    st.title("Baltic Weather & Shipping Monitor — Gulf of Finland")

    mode = st.sidebar.radio("Data source", ["Local Fixtures Preview", "Live HBase + Gold Parquet"])
    gold_dir = pathlib.Path(st.sidebar.text_input("Local Gold Parquet Dir", "data/gold"))

    if mode == "Live HBase + Gold Parquet":
        hb_host = st.sidebar.text_input("HBase Thrift Host", "localhost")
        hb_port = int(st.sidebar.number_input("HBase Thrift Port", value=9090, step=1))
        try:
            snap = load_hbase_snapshot(hb_host, hb_port)
        except Exception as exc:
            st.error(f"Could not connect to HBase at {hb_host}:{hb_port}: {exc}")
            st.stop()
    else:
        snap = load_fixture_snapshot(DEFAULT_FIXTURES)

    vessels = snap["vessels"]
    weather = snap["weather"]
    delays = snap["delays"]
    events = snap["events"]

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Tracked Vessels", len(vessels))
    storm_cnt = int(vessels["is_storm"].sum()) if "is_storm" in vessels and len(vessels) else 0
    c2.metric("Vessels in Storm (UC5)", storm_cnt)
    c3.metric("Weather Points", len(weather) if len(weather) else len(WEATHER_POINTS))
    c4.metric("D1 Dark Events", len(events))

    tab_live, tab_weather, tab_anomalies = st.tabs(
        [
            "Live Fleet & Storm Exposure (UC5)",
            "Weather & Delays (UC1/UC2/UC4)",
            "AIS Anomalies (D1)",
        ]
    )

    with tab_live:
        if len(vessels):
            fig = px.scatter_mapbox(
                vessels,
                lat="lat",
                lon="lon",
                color="is_storm",
                hover_data=["mmsi", "sog", "point_id", "wind_gusts_10m", "wave_height"],
                zoom=6,
                center={"lat": 60.05, "lon": 25.5},
                height=480,
                mapbox_style="open-street-map",
            )
            st.plotly_chart(fig, use_container_width=True)
            st.dataframe(vessels.head(50), use_container_width=True)
        else:
            st.info("No vessel state records available yet.")

    with tab_weather:
        st.subheader("Current Weather Across 8 Gulf of Finland Points")
        if len(weather):
            st.dataframe(weather, use_container_width=True)

        st.subheader("Daily Port Delays (HBase `port_delay_daily`)")
        if len(delays):
            fig_d = px.bar(
                delays,
                x="dt",
                y="avg_delay_min",
                color="port_to_visit",
                barmode="group",
                title="Average Arrival Delay (ATA - ETA, minutes)",
            )
            st.plotly_chart(fig_d, use_container_width=True)
        else:
            uc1_gold = load_optional_parquet(gold_dir / "arrival_delay_weather")
            if len(uc1_gold):
                st.dataframe(uc1_gold.head(50), use_container_width=True)
            else:
                st.info("Run batch ETL and load_batch_views.py to populate port delay views.")

        uc2_gold = load_optional_parquet(gold_dir / "speed_vs_weather")
        if len(uc2_gold):
            st.subheader("Speed vs Weather (UC2)")
            st.dataframe(uc2_gold, use_container_width=True)

    with tab_anomalies:
        st.subheader("Going-Dark Events (D1)")
        if len(events):
            st.dataframe(events, use_container_width=True)
        else:
            st.info("No D1 dark events loaded into HBase yet.")

        sf_gold = load_optional_parquet(gold_dir / "shadow_fleet_profile")
        if len(sf_gold):
            st.subheader("Shadow Fleet Statistical Summary")
            st.dataframe(sf_gold, use_container_width=True)


if __name__ == "__main__":
    render_app()
