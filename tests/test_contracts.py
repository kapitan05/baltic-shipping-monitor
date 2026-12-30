"""Unit tests for shared schemas, spatial helpers, and HBase row-key contracts."""

from baltic_monitor.contracts import (
    WEATHER_POINTS,
    AisPositionRecord,
    event_key,
    is_in_gulf_of_finland,
    is_storm_condition,
    nearest_weather_point,
    normalize_imo,
    port_delay_key,
    reverse_mmsi,
    ship_type_category,
    vessel_track_key,
)


def test_reverse_mmsi_pads_and_reverses() -> None:
    assert reverse_mmsi(230992580) == "085299032"
    assert reverse_mmsi("12345") == "543210000"


def test_vessel_track_key_orders_newest_first() -> None:
    older = vessel_track_key(230992580, 1_700_000_000_000)
    newer = vessel_track_key(230992580, 1_700_000_060_000)
    assert newer < older
    assert newer.startswith("085299032#")


def test_port_delay_and_event_keys() -> None:
    assert port_delay_key("fihel", "2026-12-29") == "FIHEL#20261229"
    assert event_key("d1_dark", "2026-12-29", 230992580) == "D1_DARK#20261229#230992580"


def test_gulf_of_finland_bbox() -> None:
    assert is_in_gulf_of_finland(60.15, 24.95) is True  # Helsinki
    assert is_in_gulf_of_finland(54.35, 18.65) is False  # Gdansk


def test_nearest_weather_point() -> None:
    assert len(WEATHER_POINTS) == 8
    assert nearest_weather_point(60.16, 24.94).point_id == "FIHEL"
    assert nearest_weather_point(60.46, 26.92).point_id == "FIKTK"


def test_storm_threshold() -> None:
    assert is_storm_condition(21.0, 1.0) is True
    assert is_storm_condition(10.0, 3.2) is True
    assert is_storm_condition(15.0, 2.5) is False
    assert is_storm_condition(None, None) is False


def test_ship_type_category() -> None:
    assert ship_type_category(60) == "passenger"
    assert ship_type_category(70) == "cargo"
    assert ship_type_category(82) == "tanker"
    assert ship_type_category(31) == "fishing_or_tug"
    assert ship_type_category(None) == "other"


def test_normalize_imo() -> None:
    assert normalize_imo("IMO9617698") == "9617698"
    assert normalize_imo("  9617698 ") == "9617698"
    assert normalize_imo("123") is None
    assert normalize_imo(None) is None


def test_ais_position_record_validation() -> None:
    rec = AisPositionRecord(
        mmsi=255806299,
        lat=60.15,
        lon=24.95,
        sog=12.4,
        ts_external_ms=1794906703523,
    )
    assert rec.source == "digitraffic_s1"
