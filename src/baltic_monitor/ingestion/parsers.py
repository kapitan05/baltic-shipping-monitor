"""Pure parsers converting raw S1, S2, W1, and R1 API payloads into canonical records."""

from __future__ import annotations

import csv
import io
from typing import Any

from baltic_monitor.contracts import (
    WeatherPoint,
    is_in_gulf_of_finland,
    normalize_imo,
)


def parse_digitraffic_locations(
    payload: dict[str, Any],
    ingest_ts_ms: int,
    *,
    filter_bbox: bool = True,
) -> list[dict[str, Any]]:
    """Flatten Digitraffic `/api/ais/v1/locations` GeoJSON FeatureCollection."""
    rows: list[dict[str, Any]] = []
    for feat in payload.get("features", []):
        coords = (feat.get("geometry") or {}).get("coordinates") or []
        props = feat.get("properties") or {}
        mmsi = feat.get("mmsi") or props.get("mmsi")
        ts_ext = props.get("timestampExternal")
        if mmsi is None or ts_ext is None or len(coords) < 2:
            continue
        lon, lat = float(coords[0]), float(coords[1])
        if filter_bbox and not is_in_gulf_of_finland(lat, lon):
            continue
        rows.append(
            {
                "mmsi": int(mmsi),
                "lat": lat,
                "lon": lon,
                "sog": float(props["sog"]) if props.get("sog") is not None else None,
                "cog": float(props["cog"]) if props.get("cog") is not None else None,
                "heading": int(props["heading"]) if props.get("heading") is not None else None,
                "rot": float(props["rot"]) if props.get("rot") is not None else None,
                "nav_stat": int(props["navStat"]) if props.get("navStat") is not None else None,
                "pos_acc": bool(props["posAcc"]) if props.get("posAcc") is not None else None,
                "raim": bool(props["raim"]) if props.get("raim") is not None else None,
                "ts_external_ms": int(ts_ext),
                "ingest_ts_ms": int(ingest_ts_ms),
                "source": "digitraffic_s1",
            }
        )
    return rows


def parse_digitraffic_vessels(payload: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Normalize Digitraffic `/api/ais/v1/vessels` JSON array."""
    rows: list[dict[str, Any]] = []
    for item in payload:
        mmsi = item.get("mmsi")
        if mmsi is None:
            continue
        rows.append(
            {
                "mmsi": int(mmsi),
                "name": (item.get("name") or "").strip() or None,
                "imo": normalize_imo(item.get("imo")),
                "call_sign": (item.get("callSign") or "").strip() or None,
                "ship_type": int(item["shipType"]) if item.get("shipType") is not None else None,
                "destination": (item.get("destination") or "").strip() or None,
                "eta": int(item["eta"]) if item.get("eta") is not None else None,
                "draught": float(item["draught"]) if item.get("draught") is not None else None,
                "updated_ts_ms": (
                    int(item["timestamp"]) if item.get("timestamp") is not None else None
                ),
            }
        )
    return rows


def parse_digitraffic_portcalls(
    payload: dict[str, Any],
    fallback_dt: str,
) -> list[dict[str, Any]]:
    """Flatten Digitraffic `/api/port-call/v1/port-calls` into one row per berth."""
    rows: list[dict[str, Any]] = []
    for pc in payload.get("portCalls", []):
        pc_id = pc.get("portCallId")
        port_code = (pc.get("portToVisit") or "").strip()
        if pc_id is None or not port_code:
            continue
        areas = pc.get("portAreaDetails") or [{}]
        for area in areas:
            eta = area.get("eta")
            ata = area.get("ata")
            etd = area.get("etd")
            atd = area.get("atd")
            ref_ts = ata or eta or fallback_dt
            dt = str(ref_ts)[:10] if ref_ts else fallback_dt
            rows.append(
                {
                    "port_call_id": int(pc_id),
                    "mmsi": int(pc["mmsi"]) if pc.get("mmsi") is not None else None,
                    "imo": normalize_imo(pc.get("imoLloyds")),
                    "vessel_name": (pc.get("vesselName") or "").strip() or None,
                    "vessel_type_code": (
                        int(pc["vesselTypeCode"])
                        if pc.get("vesselTypeCode") is not None
                        else None
                    ),
                    "port_to_visit": port_code,
                    "prev_port": (pc.get("prevPort") or "").strip() or None,
                    "next_port": (pc.get("nextPort") or "").strip() or None,
                    "berth_name": (area.get("berthName") or "").strip() or None,
                    "eta_utc": eta,
                    "ata_utc": ata,
                    "etd_utc": etd,
                    "atd_utc": atd,
                    "dt": dt,
                }
            )
    return rows


def parse_open_meteo_hourly(
    point: WeatherPoint,
    weather_payload: dict[str, Any],
    marine_payload: dict[str, Any] | None = None,
) -> list[dict[str, Any]]:
    """Pivot Open-Meteo columnar weather + marine JSON responses into hourly rows."""
    wx = weather_payload.get("hourly") or {}
    times: list[str] = wx.get("time") or []

    marine_by_time: dict[str, dict[str, float | None]] = {}
    if marine_payload:
        mh = marine_payload.get("hourly") or {}
        m_times: list[str] = mh.get("time") or []
        for idx, t in enumerate(m_times):
            marine_by_time[t] = {
                "wave_height": _get_float(mh.get("wave_height"), idx),
                "wind_wave_height": _get_float(mh.get("wind_wave_height"), idx),
                "swell_wave_height": _get_float(mh.get("swell_wave_height"), idx),
            }

    rows: list[dict[str, Any]] = []
    for idx, t in enumerate(times):
        mvals = marine_by_time.get(t, {})
        rows.append(
            {
                "point_id": point.point_id,
                "time_utc": t,
                "lat": point.lat,
                "lon": point.lon,
                "wind_speed_10m": _get_float(wx.get("wind_speed_10m"), idx),
                "wind_gusts_10m": _get_float(wx.get("wind_gusts_10m"), idx),
                "wind_direction_10m": _get_float(wx.get("wind_direction_10m"), idx),
                "precipitation": _get_float(wx.get("precipitation"), idx),
                "rain": _get_float(wx.get("rain"), idx),
                "snowfall": _get_float(wx.get("snowfall"), idx),
                "visibility": _get_float(wx.get("visibility"), idx),
                "wave_height": mvals.get("wave_height"),
                "wind_wave_height": mvals.get("wind_wave_height"),
                "swell_wave_height": mvals.get("swell_wave_height"),
                "dt": t[:10],
            }
        )
    return rows


def parse_opensanctions_csv(csv_text: str) -> list[dict[str, Any]]:
    """Filter OpenSanctions maritime CSV to vessel entities and normalize IMO/MMSI."""
    reader = csv.DictReader(io.StringIO(csv_text))
    rows: list[dict[str, Any]] = []
    for rec in reader:
        kind = (rec.get("type") or rec.get("schema") or "").strip().upper()
        if kind != "VESSEL":
            continue
        entity_id = (rec.get("id") or "").strip()
        if not entity_id:
            continue
        raw_mmsi = (rec.get("mmsi") or "").strip()
        first_mmsi = raw_mmsi.split(";")[0].strip() if raw_mmsi else None
        raw_imo = (rec.get("imo") or "").strip()
        first_imo = normalize_imo(raw_imo.split(";")[0]) if raw_imo else None
        rows.append(
            {
                "entity_id": entity_id,
                "caption": (rec.get("caption") or "").strip() or None,
                "imo": first_imo,
                "mmsi": first_mmsi or None,
                "flag": (rec.get("flag") or rec.get("countries") or "").strip() or None,
                "risk": (rec.get("risk") or rec.get("topics") or "").strip() or None,
                "datasets": (rec.get("datasets") or rec.get("dataset") or "").strip() or None,
            }
        )
    return rows


def _get_float(seq: list[Any] | None, idx: int) -> float | None:
    if not seq or idx >= len(seq) or seq[idx] is None:
        return None
    return float(seq[idx])
