"""Tests for S1/S2/W1/R1 parsers, backfill Parquet writer, and real fixture snapshots."""

from __future__ import annotations

import pathlib

import pandas as pd

from baltic_monitor.contracts import WEATHER_POINTS_BY_ID
from baltic_monitor.ingestion.parsers import (
    parse_digitraffic_locations,
    parse_digitraffic_portcalls,
    parse_digitraffic_vessels,
    parse_open_meteo_hourly,
    parse_opensanctions_csv,
)

FIXTURES_DIR = pathlib.Path(__file__).resolve().parent / "fixtures"


def test_parse_digitraffic_locations_filters_bbox() -> None:
    payload = {
        "features": [
            {
                "mmsi": 230992580,
                "geometry": {"type": "Point", "coordinates": [24.95, 60.15]},
                "properties": {
                    "sog": 11.2,
                    "cog": 90.0,
                    "navStat": 0,
                    "timestampExternal": 1700000,
                },
            },
            {
                "mmsi": 261000001,
                "geometry": {"type": "Point", "coordinates": [18.65, 54.35]},
                "properties": {"sog": 5.0, "timestampExternal": 1700000},
            },
        ]
    }
    rows = parse_digitraffic_locations(payload, ingest_ts_ms=1700005, filter_bbox=True)
    assert len(rows) == 1
    assert rows[0]["mmsi"] == 230992580
    assert rows[0]["lat"] == 60.15
    assert rows[0]["source"] == "digitraffic_s1"


def test_parse_digitraffic_vessels_normalizes_imo() -> None:
    rows = parse_digitraffic_vessels(
        [{"mmsi": 246878000, "name": " Coral Energy ", "imo": 9617698, "shipType": 82}]
    )
    assert rows[0]["name"] == "Coral Energy"
    assert rows[0]["imo"] == "9617698"


def test_parse_digitraffic_portcalls_expands_berths() -> None:
    payload = {
        "portCalls": [
            {
                "portCallId": 1001,
                "mmsi": 246878000,
                "imoLloyds": "IMO9617698",
                "vesselName": "Coral Energy",
                "vesselTypeCode": 82,
                "portToVisit": "FIPOR",
                "portAreaDetails": [
                    {
                        "berthName": "B1",
                        "eta": "2026-12-29T09:00:00Z",
                        "ata": "2026-12-29T09:30:00Z",
                    },
                    {"berthName": "B2", "eta": "2026-12-29T12:00:00Z", "ata": None},
                ],
            }
        ]
    }
    rows = parse_digitraffic_portcalls(payload, fallback_dt="2026-12-29")
    assert len(rows) == 2
    assert rows[0]["imo"] == "9617698"
    assert rows[0]["berth_name"] == "B1"
    assert rows[1]["berth_name"] == "B2"


def test_parse_open_meteo_merges_weather_and_marine() -> None:
    pt = WEATHER_POINTS_BY_ID["FIHEL"]
    wx = {
        "hourly": {
            "time": ["2026-12-29T00:00", "2026-12-29T01:00"],
            "wind_speed_10m": [10.5, 14.2],
            "wind_gusts_10m": [16.0, 22.4],
            "precipitation": [0.0, 1.2],
            "visibility": [20000.0, 4000.0],
        }
    }
    marine = {
        "hourly": {
            "time": ["2026-12-29T00:00", "2026-12-29T01:00"],
            "wave_height": [1.1, 3.4],
        }
    }
    rows = parse_open_meteo_hourly(pt, wx, marine)
    assert len(rows) == 2
    assert rows[1]["wind_gusts_10m"] == 22.4
    assert rows[1]["wave_height"] == 3.4
    assert rows[1]["dt"] == "2026-12-29"


def test_parse_opensanctions_csv_filters_vessels() -> None:
    sample = (
        "id,type,caption,imo,mmsi,flag,risk,datasets\n"
        "nk-1,VESSEL,SHADOW ONE,IMO9123456,273123456;273000000,ru,sanction;mare.shadow,eu\n"
        "org-1,ORGANIZATION,ACME SHIPPING,,,cy,sanction,eu\n"
    )
    rows = parse_opensanctions_csv(sample)
    assert len(rows) == 1
    assert rows[0]["imo"] == "9123456"
    assert rows[0]["mmsi"] == "273123456"


def test_fixture_parquet_files_present_and_non_empty() -> None:
    expected = [
        "s1_positions_sample.parquet",
        "s1_vessels_sample.parquet",
        "s2_portcalls_sample.parquet",
        "w1_weather_sample.parquet",
        "r1_sanctions_sample.parquet",
    ]
    for name in expected:
        df = pd.read_parquet(FIXTURES_DIR / name)
        assert len(df) > 0, f"Fixture {name} is empty"
