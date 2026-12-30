"""Tests for HBaseStore serving layer and speed-layer micro-batch processing."""

from __future__ import annotations

import pathlib

import pandas as pd
import pytest

from baltic_monitor.serving.hbase_client import HBaseStore
from baltic_monitor.streaming.ais_speed_layer import (
    WeatherNowCache,
    enrich_and_sink_ais_rows,
    process_ais_microbatch,
    process_weather_microbatch,
)

FIXTURES_DIR = pathlib.Path(__file__).resolve().parent / "fixtures"


def test_hbase_store_vessel_state_and_track_ordering() -> None:
    store = HBaseStore.in_memory()
    store.upsert_vessel_states(
        [
            {
                "mmsi": 230992580,
                "lat": 60.15,
                "lon": 24.95,
                "sog": 10.0,
                "ts_external_ms": 1_700_000_000_000,
                "point_id": "FIHEL",
                "wind_gusts_10m": 12.0,
                "is_storm": False,
            },
            {
                "mmsi": 230992580,
                "lat": 60.16,
                "lon": 24.97,
                "sog": 11.5,
                "ts_external_ms": 1_700_000_060_000,
                "point_id": "FIHEL",
                "wind_gusts_10m": 22.5,
                "is_storm": True,
            },
        ]
    )

    state = store.get_vessel_state(230992580)
    assert state is not None
    assert state["lat"] == 60.16
    assert state["is_storm"] is True

    track = store.scan_vessel_track(230992580, limit=10)
    assert len(track) == 2
    assert track[0]["ts_external_ms"] == 1_700_000_060_000  # newest first
    assert track[1]["ts_external_ms"] == 1_700_000_000_000


def test_hbase_store_weather_delays_and_events() -> None:
    store = HBaseStore.in_memory()
    store.upsert_weather_now(
        [
            {
                "point_id": "FIHEL",
                "time_utc": "2026-12-29T12:00",
                "lat": 60.15,
                "lon": 24.95,
                "wind_speed_10m": 16.0,
                "wind_gusts_10m": 23.0,
                "wave_height": 2.4,
            }
        ]
    )
    wx = store.get_weather_now_map()
    assert wx["FIHEL"]["is_storm"] is True

    store.upsert_port_delays(
        [
            {
                "port_to_visit": "FIHEL",
                "dt": "2026-12-29",
                "arrivals_cnt": 14,
                "avg_delay_min": 28.5,
                "median_delay_min": 15.0,
                "avg_wind_ms": 12.1,
                "avg_gust_ms": 19.4,
                "avg_wave_m": 1.8,
            }
        ]
    )
    delays = store.scan_port_delays("FIHEL")
    assert len(delays) == 1
    assert delays[0]["avg_delay_min"] == 28.5

    store.upsert_events(
        [
            {
                "mmsi": 273123456,
                "imo": "9123456",
                "vessel_name": "TEST VESSEL",
                "ship_category": "tanker",
                "gap_minutes": 185.0,
                "last_lat": 60.0,
                "last_lon": 26.5,
                "is_sanctioned": True,
                "sanction_risk": "sanction;mare.shadow",
                "dt": "2026-12-29",
            }
        ],
        event_type="D1_DARK",
    )
    events = store.scan_events("D1_DARK")
    assert len(events) == 1
    assert events[0]["is_sanctioned"] is True


def test_enrich_and_sink_flags_storm_vessels_from_real_fixtures() -> None:
    store = HBaseStore.in_memory()
    wx_df = pd.read_parquet(FIXTURES_DIR / "w1_weather_sample.parquet")
    latest_wx = wx_df.sort_values("time_utc").groupby("point_id").tail(1).to_dict("records")
    # Force FIHEL into storm conditions to verify UC5 flagging end-to-end
    for r in latest_wx:
        if r["point_id"] == "FIHEL":
            r["wind_gusts_10m"] = 24.5
    store.upsert_weather_now(latest_wx)

    pos_rows = pd.read_parquet(FIXTURES_DIR / "s1_positions_sample.parquet").to_dict("records")
    cache = WeatherNowCache(store, ttl_seconds=900)
    count = enrich_and_sink_ais_rows(pos_rows, store, cache)
    assert count == len(pos_rows)

    states = store.scan_vessel_states()
    assert any(s["point_id"] == "FIHEL" and s["is_storm"] for s in states)


def test_spark_microbatch_bronze_and_hbase(tmp_path: pathlib.Path) -> None:
    pyspark = pytest.importorskip("pyspark")
    spark = (
        pyspark.sql.SparkSession.builder.master("local[1]")
        .appName("test-speed-layer")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        store = HBaseStore.in_memory()
        wx_df = spark.read.parquet(str(FIXTURES_DIR / "w1_weather_sample.parquet"))
        wx_written = process_weather_microbatch(
            wx_df,
            0,
            bronze_path=str(tmp_path / "bronze/weather"),
            store=store,
        )
        assert wx_written == 8

        ais_df = spark.read.parquet(str(FIXTURES_DIR / "s1_positions_sample.parquet"))
        # Duplicate a row to confirm micro-batch deduplication
        dup_df = ais_df.unionByName(ais_df.limit(5))
        cache = WeatherNowCache(store)
        ais_written = process_ais_microbatch(
            dup_df,
            1,
            bronze_path=str(tmp_path / "bronze/ais"),
            store=store,
            weather_cache=cache,
        )
        assert ais_written == ais_df.count()
        bronze_out = spark.read.parquet(str(tmp_path / "bronze/ais"))
        assert bronze_out.count() == ais_df.count()
    finally:
        spark.stop()
