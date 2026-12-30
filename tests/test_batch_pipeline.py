"""End-to-end local PySpark 3.5 tests for Silver ETL, Gold analytics, and HBase loader."""

from __future__ import annotations

import pathlib

import pandas as pd
import pytest

from baltic_monitor.batch.gold_analytics import run_gold_analytics
from baltic_monitor.batch.silver_etl import run_silver_etl
from baltic_monitor.serving.hbase_client import HBaseStore
from baltic_monitor.serving.load_batch_views import load_batch_views_to_hbase

FIXTURES_DIR = pathlib.Path(__file__).resolve().parent / "fixtures"


def _seed_local_bronze(lake: pathlib.Path) -> tuple[int, str]:
    """Copy real fixtures into bronze + inject one 3h dark gap on a sanctioned ship."""
    (lake / "bronze/ais").mkdir(parents=True)
    (lake / "bronze/vessels").mkdir(parents=True)
    (lake / "bronze/portcalls").mkdir(parents=True)
    (lake / "bronze/weather").mkdir(parents=True)
    (lake / "reference/sanctions").mkdir(parents=True)

    pos_df = pd.read_parquet(FIXTURES_DIR / "s1_positions_sample.parquet")
    ves_df = pd.read_parquet(FIXTURES_DIR / "s1_vessels_sample.parquet")
    pc_df = pd.read_parquet(FIXTURES_DIR / "s2_portcalls_sample.parquet")
    wx_df = pd.read_parquet(FIXTURES_DIR / "w1_weather_sample.parquet")
    san_df = pd.read_parquet(FIXTURES_DIR / "r1_sanctions_sample.parquet")

    # Pick a sanctioned vessel present in s1_vessels_sample (or fallback to first vessel)
    san_imos = set(san_df["imo"].dropna().astype(str))
    matched_ves = ves_df[ves_df["imo"].astype(str).isin(san_imos)]
    target_mmsi = (
        int(matched_ves.iloc[0]["mmsi"]) if len(matched_ves) else int(pos_df.iloc[0]["mmsi"])
    )
    target_imo = str(matched_ves.iloc[0]["imo"]) if len(matched_ves) else "9999999"

    # Inject a 180-minute AIS gap + moving sample so D1 and UC2/UC4 run deterministically
    base_ts = int(pos_df["ts_external_ms"].median())
    gap_start_dt = pd.Timestamp(base_ts - 180 * 60_000, unit="ms", tz="UTC").strftime("%Y-%m-%d")
    extra_pos = pd.DataFrame(
        [
            {
                "mmsi": target_mmsi,
                "lat": 60.15,
                "lon": 24.95,
                "sog": 12.0,
                "cog": 90.0,
                "heading": 90,
                "rot": 0.0,
                "nav_stat": 0,
                "pos_acc": True,
                "raim": False,
                "ts_external_ms": base_ts - 180 * 60_000,
                "ingest_ts_ms": base_ts,
                "source": "digitraffic_s1",
                "dt": gap_start_dt,
            },
            {
                "mmsi": target_mmsi,
                "lat": 60.18,
                "lon": 25.10,
                "sog": 8.5,
                "cog": 85.0,
                "heading": 85,
                "rot": 0.0,
                "nav_stat": 0,
                "pos_acc": True,
                "raim": False,
                "ts_external_ms": base_ts,
                "ingest_ts_ms": base_ts,
                "source": "digitraffic_s1",
                "dt": pd.Timestamp(base_ts, unit="ms", tz="UTC").strftime("%Y-%m-%d"),
            },
        ]
    )
    pos_all = pd.concat([pos_df[pos_df["mmsi"] != target_mmsi], extra_pos], ignore_index=True)

    # Ensure at least one FIHEL port call has valid ATA & ETA aligned to weather fixture
    wx_hour = str(wx_df[wx_df["point_id"] == "FIHEL"].iloc[0]["time_utc"])
    extra_pc = pd.DataFrame(
        [
            {
                "port_call_id": 9999991,
                "mmsi": target_mmsi,
                "imo": target_imo,
                "vessel_name": "TEST BALTIC",
                "vessel_type_code": 80,
                "port_to_visit": "FIHEL",
                "prev_port": "FIPOR",
                "next_port": "FIKTK",
                "berth_name": "TEST_BERTH",
                "eta_utc": f"{wx_hour}:00Z",
                "ata_utc": (
                    pd.Timestamp(f"{wx_hour}:00Z") + pd.Timedelta(minutes=45)
                ).strftime("%Y-%m-%dT%H:%M:%SZ"),
                "etd_utc": None,
                "atd_utc": None,
                "dt": wx_hour[:10],
            }
        ]
    )
    pc_all = pd.concat([pc_df, extra_pc], ignore_index=True)

    pos_all.to_parquet(lake / "bronze/ais/part-000.parquet", index=False)
    ves_df.to_parquet(lake / "bronze/vessels/part-000.parquet", index=False)
    pc_all.to_parquet(lake / "bronze/portcalls/part-000.parquet", index=False)
    wx_df.to_parquet(lake / "bronze/weather/part-000.parquet", index=False)
    san_df.to_parquet(lake / "reference/sanctions/sanctions_latest.parquet", index=False)

    return target_mmsi, wx_hour[:10]


def test_full_silver_gold_and_hbase_batch_pipeline(tmp_path: pathlib.Path) -> None:
    pyspark = pytest.importorskip("pyspark")
    lake = tmp_path / "lake"
    target_mmsi, expected_dt = _seed_local_bronze(lake)

    spark = (
        pyspark.sql.SparkSession.builder.master("local[2]")
        .appName("test-batch-pipeline")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        silver_counts = run_silver_etl(spark, str(lake))
        assert silver_counts["weather_hourly"] > 0
        assert silver_counts["dim_vessel"] > 0
        assert silver_counts["port_calls"] > 0
        assert silver_counts["positions"] > 0

        gold_counts = run_gold_analytics(spark, str(lake))
        assert gold_counts["arrival_delay_weather"] > 0
        assert gold_counts["speed_vs_weather"] > 0
        assert gold_counts["traffic_storm"] > 0
        assert gold_counts["dark_events"] >= 1
        assert gold_counts["shadow_fleet_profile"] >= 1

        # Verify our synthetic 180-minute dark gap was detected and flagged as sanctioned
        dark_rows = spark.read.parquet(str(lake / "gold/dark_events")).collect()
        hits = [r for r in dark_rows if int(r["mmsi"]) == target_mmsi]
        assert len(hits) == 1
        assert float(hits[0]["gap_minutes"]) == pytest.approx(180.0, abs=1.0)
        assert bool(hits[0]["is_sanctioned"]) is True

        # Verify HBase serving loader populates all 3 tables cleanly
        store = HBaseStore.in_memory()
        loaded = load_batch_views_to_hbase(spark, str(lake), store)
        assert loaded["port_delay_daily"] >= 1
        assert loaded["events"] >= 1
        assert loaded["weather_now"] == 8

        fihel_delays = store.scan_port_delays("FIHEL")
        assert any(d["dt"] == expected_dt for d in fihel_delays)
        d1_events = store.scan_events("D1_DARK")
        assert any(e["mmsi"] == target_mmsi and e["is_sanctioned"] for e in d1_events)
    finally:
        spark.stop()
