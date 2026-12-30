"""Canonical data contracts, constants, and HBase key helpers shared across layers."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Final

from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Spatial & domain constants
# ---------------------------------------------------------------------------

GULF_OF_FINLAND_BBOX: Final[dict[str, float]] = {
    "lat_min": 59.0,
    "lat_max": 61.0,
    "lon_min": 22.0,
    "lon_max": 30.5,
}

STORM_WIND_GUST_MS: Final[float] = 20.0
STORM_WAVE_HEIGHT_M: Final[float] = 3.0
DARK_GAP_MINUTES: Final[int] = 120
MAX_EPOCH_MS: Final[int] = 9_999_999_999_999  # 13-digit max for inverted HBase keys


@dataclass(frozen=True)
class WeatherPoint:
    point_id: str
    name: str
    lat: float
    lon: float
    locode: str | None = None
    is_port: bool = False


# 8 representative points covering major Gulf of Finland ports & shipping lanes
WEATHER_POINTS: Final[tuple[WeatherPoint, ...]] = (
    WeatherPoint("FIHEL", "Helsinki", 60.15, 24.95, locode="FIHEL", is_port=True),
    WeatherPoint("FIKTK", "Kotka", 60.45, 26.95, locode="FIKTK", is_port=True),
    WeatherPoint("FIHMN", "Hamina", 60.52, 27.18, locode="FIHMN", is_port=True),
    WeatherPoint("FIPOR", "Porvoo / Skoldvik", 60.30, 25.55, locode="FIPOR", is_port=True),
    WeatherPoint("GOF_WEST", "Gulf of Finland West", 59.55, 23.00),
    WeatherPoint("GOF_MID_W", "Helsinki-Tallinn Fairway", 59.85, 24.80),
    WeatherPoint("GOF_MID_E", "Central Gulf of Finland", 60.05, 26.50),
    WeatherPoint("GOF_EAST", "Eastern Gulf of Finland", 60.15, 28.00),
)

WEATHER_POINTS_BY_ID: Final[dict[str, WeatherPoint]] = {p.point_id: p for p in WEATHER_POINTS}


# ---------------------------------------------------------------------------
# Infrastructure naming contracts (Kafka, HDFS, HBase)
# ---------------------------------------------------------------------------

KAFKA_TOPICS: Final[dict[str, dict[str, str | int]]] = {
    "ais.position.v1": {
        "partitions": 6,
        "cleanup_policy": "delete",
        "retention_ms": 48 * 3600 * 1000,
        "retention_bytes": 512 * 1024 * 1024,
        "compression_type": "zstd",
    },
    "ais.vessel.v1": {
        "partitions": 3,
        "cleanup_policy": "compact",
        "retention_ms": 7 * 24 * 3600 * 1000,
        "retention_bytes": 128 * 1024 * 1024,
        "compression_type": "zstd",
    },
    "port.calls.v1": {
        "partitions": 3,
        "cleanup_policy": "compact",
        "retention_ms": 7 * 24 * 3600 * 1000,
        "retention_bytes": 256 * 1024 * 1024,
        "compression_type": "zstd",
    },
    "weather.hourly.v1": {
        "partitions": 1,
        "cleanup_policy": "delete",
        "retention_ms": 48 * 3600 * 1000,
        "retention_bytes": 64 * 1024 * 1024,
        "compression_type": "zstd",
    },
    "dlq.ingest.v1": {
        "partitions": 1,
        "cleanup_policy": "delete",
        "retention_ms": 7 * 24 * 3600 * 1000,
        "retention_bytes": 128 * 1024 * 1024,
        "compression_type": "zstd",
    },
}

HDFS_SUBPATHS: Final[dict[str, str]] = {
    "bronze_ais": "bronze/ais",
    "bronze_vessels": "bronze/vessels",
    "bronze_portcalls": "bronze/portcalls",
    "bronze_weather": "bronze/weather",
    "reference_sanctions": "reference/sanctions",
    "silver_positions": "silver/positions",
    "silver_port_calls": "silver/port_calls",
    "silver_weather_hourly": "silver/weather_hourly",
    "silver_dim_vessel": "silver/dim_vessel",
    "gold_arrival_delay_weather": "gold/arrival_delay_weather",
    "gold_speed_vs_weather": "gold/speed_vs_weather",
    "gold_traffic_storm": "gold/traffic_storm",
    "gold_dark_events": "gold/dark_events",
    "gold_shadow_fleet_profile": "gold/shadow_fleet_profile",
    "deadletter": "deadletter",
    "checkpoints": "checkpoints",
}

HBASE_TABLES: Final[dict[str, dict[str, dict[str, int]]]] = {
    "vessel_state": {"s": {"max_versions": 1}, "w": {"max_versions": 1}},
    "vessel_track": {"p": {"max_versions": 1, "time_to_live": 7 * 24 * 3600}},
    "weather_now": {"w": {"max_versions": 1}},
    "port_delay_daily": {"d": {"max_versions": 1}},
    "events": {"e": {"max_versions": 1}},
}


# ---------------------------------------------------------------------------
# Pydantic record schemas (Kafka / Bronze / Reference contracts)
# ---------------------------------------------------------------------------


class AisPositionRecord(BaseModel):
    mmsi: int
    lat: float = Field(ge=-90.0, le=90.0)
    lon: float = Field(ge=-180.0, le=180.0)
    sog: float | None = None
    cog: float | None = None
    heading: int | None = None
    rot: float | None = None
    nav_stat: int | None = None
    pos_acc: bool | None = None
    raim: bool | None = None
    ts_external_ms: int
    ingest_ts_ms: int | None = None
    source: str = "digitraffic_s1"


class AisVesselRecord(BaseModel):
    mmsi: int
    name: str | None = None
    imo: str | None = None
    call_sign: str | None = None
    ship_type: int | None = None
    destination: str | None = None
    eta: int | None = None
    draught: float | None = None
    updated_ts_ms: int | None = None


class PortCallRecord(BaseModel):
    port_call_id: int
    mmsi: int | None = None
    imo: str | None = None
    vessel_name: str | None = None
    vessel_type_code: int | None = None
    port_to_visit: str
    prev_port: str | None = None
    next_port: str | None = None
    berth_name: str | None = None
    eta_utc: str | None = None
    ata_utc: str | None = None
    etd_utc: str | None = None
    atd_utc: str | None = None
    dt: str


class WeatherHourlyRecord(BaseModel):
    point_id: str
    time_utc: str
    lat: float
    lon: float
    wind_speed_10m: float | None = None
    wind_gusts_10m: float | None = None
    wind_direction_10m: float | None = None
    precipitation: float | None = None
    rain: float | None = None
    snowfall: float | None = None
    visibility: float | None = None
    wave_height: float | None = None
    wind_wave_height: float | None = None
    swell_wave_height: float | None = None
    dt: str


class SanctionedVesselRecord(BaseModel):
    entity_id: str
    caption: str | None = None
    imo: str | None = None
    mmsi: str | None = None
    flag: str | None = None
    risk: str | None = None
    datasets: str | None = None


# ---------------------------------------------------------------------------
# Pure helper functions (row keys, spatial, classification)
# ---------------------------------------------------------------------------


def reverse_mmsi(mmsi: int | str) -> str:
    """Reverse zero-padded 9-digit MMSI to prevent HBase region hot-spotting."""
    digits = str(mmsi).strip().zfill(9)
    return digits[::-1]


def vessel_track_key(mmsi: int | str, ts_ms: int) -> str:
    """Row key `rev_mmsi#(MAX_EPOCH_MS - ts_ms)` so newest positions scan first."""
    inv_ts = max(0, MAX_EPOCH_MS - int(ts_ms))
    return f"{reverse_mmsi(mmsi)}#{inv_ts:013d}"


def port_delay_key(locode: str, dt: object) -> str:
    """Row key `LOCODE#YYYYMMDD` for daily port delay views."""
    compact_dt = str(dt).replace("-", "")
    return f"{locode.strip().upper()}#{compact_dt}"


def event_key(event_type: str, dt: object, mmsi: int | str) -> str:
    """Row key `TYPE#YYYYMMDD#MMSI` for anomaly events (e.g. D1_DARK)."""
    compact_dt = str(dt).replace("-", "")
    return f"{event_type.strip().upper()}#{compact_dt}#{str(mmsi).strip().zfill(9)}"


def is_in_gulf_of_finland(lat: float, lon: float) -> bool:
    return (
        GULF_OF_FINLAND_BBOX["lat_min"] <= lat <= GULF_OF_FINLAND_BBOX["lat_max"]
        and GULF_OF_FINLAND_BBOX["lon_min"] <= lon <= GULF_OF_FINLAND_BBOX["lon_max"]
    )


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance in kilometers."""
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def nearest_weather_point(lat: float, lon: float) -> WeatherPoint:
    """Return the closest configured Gulf of Finland weather point."""
    return min(WEATHER_POINTS, key=lambda p: haversine_km(lat, lon, p.lat, p.lon))


def is_storm_condition(
    wind_gust_ms: float | None,
    wave_height_m: float | None,
) -> bool:
    """True when wind gusts > 20 m/s or significant wave height > 3 m."""
    if wind_gust_ms is not None and wind_gust_ms > STORM_WIND_GUST_MS:
        return True
    if wave_height_m is not None and wave_height_m > STORM_WAVE_HEIGHT_M:
        return True
    return False


def ship_type_category(ship_type_code: int | None) -> str:
    """Map AIS numeric shipType code into coarse analytical buckets."""
    if ship_type_code is None:
        return "other"
    if 60 <= ship_type_code <= 69:
        return "passenger"
    if 70 <= ship_type_code <= 79:
        return "cargo"
    if 80 <= ship_type_code <= 89:
        return "tanker"
    if 30 <= ship_type_code <= 39:
        return "fishing_or_tug"
    return "other"


def normalize_imo(raw_imo: str | int | None) -> str | None:
    """Strip 'IMO' prefix and whitespace; return 7-digit string or None."""
    if raw_imo is None:
        return None
    cleaned = str(raw_imo).strip().upper()
    if cleaned.startswith("IMO"):
        cleaned = cleaned[3:].strip()
    digits = "".join(ch for ch in cleaned if ch.isdigit())
    return digits if len(digits) == 7 else None
