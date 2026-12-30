#!/usr/bin/env python3
"""Historical backfill (S2 port calls + W1 Open-Meteo archive/marine) and fixture snapshotter.

Writes date-partitioned Parquet (`dt=YYYY-MM-DD/part-000.parquet`) to a local directory,
and optionally pushes partitions to HDFS (`--hdfs-root /lake`) using `hdfs dfs -put -f`.

Usage:
    # Backfill 90 days of S2 + W1 to local data/bronze (or also push to HDFS on VM)
    uv run python scripts/backfill_history.py --start-date 2026-10-01 --end-date 2026-12-29 \
        --out-dir data/bronze [--hdfs-root /lake]

    # Capture small real fixtures for local unit & PySpark tests
    uv run python scripts/backfill_history.py --snapshot-fixtures --out-dir tests/fixtures
"""

from __future__ import annotations

import argparse
import datetime as dt_mod
import os
import pathlib
import subprocess
import time
from typing import Any

import pandas as pd
import requests

from baltic_monitor.contracts import WEATHER_POINTS
from baltic_monitor.ingestion.parsers import (
    parse_digitraffic_locations,
    parse_digitraffic_portcalls,
    parse_digitraffic_vessels,
    parse_open_meteo_hourly,
    parse_opensanctions_csv,
)

DIGITRAFFIC_BASE = "https://meri.digitraffic.fi"
OPEN_METEO_ARCHIVE = "https://archive-api.open-meteo.com/v1/archive"
OPEN_METEO_MARINE = "https://marine-api.open-meteo.com/v1/marine"
OPENSANCTIONS_URL = "https://data.opensanctions.org/datasets/latest/maritime/maritime.csv"

WEATHER_VARS = (
    "wind_speed_10m,wind_gusts_10m,wind_direction_10m,"
    "precipitation,rain,snowfall,visibility"
)
MARINE_VARS = "wave_height,wind_wave_height,swell_wave_height"


def make_session() -> requests.Session:
    sess = requests.Session()
    user = os.environ.get("DIGITRAFFIC_USER", "pw-mini-bigdata-project")
    sess.headers.update({"Digitraffic-User": user, "Accept-Encoding": "gzip"})
    return sess


def write_partitioned_parquet(
    rows: list[dict[str, Any]],
    base_dir: pathlib.Path,
    partition_col: str = "dt",
) -> list[pathlib.Path]:
    """Write rows grouped by `dt=YYYY-MM-DD/part-000.parquet`."""
    if not rows:
        return []
    df = pd.DataFrame(rows)
    written: list[pathlib.Path] = []
    for part_val, group in df.groupby(partition_col):
        part_dir = base_dir / f"{partition_col}={part_val}"
        part_dir.mkdir(parents=True, exist_ok=True)
        out_path = part_dir / "part-000.parquet"
        group.drop(columns=[partition_col]).to_parquet(out_path, index=False)
        written.append(out_path)
    return written


def push_to_hdfs(local_dir: pathlib.Path, hdfs_target: str) -> None:
    subprocess.run(["hdfs", "dfs", "-mkdir", "-p", hdfs_target], check=True)
    for part_dir in sorted(local_dir.glob("dt=*")):
        subprocess.run(
            ["hdfs", "dfs", "-put", "-f", str(part_dir), f"{hdfs_target}/"],
            check=True,
        )


def backfill_portcalls(
    session: requests.Session,
    start: dt_mod.date,
    end: dt_mod.date,
    out_dir: pathlib.Path,
    sleep_s: float = 0.25,
) -> int:
    all_rows: list[dict[str, Any]] = []
    cur = start
    while cur <= end:
        iso = cur.isoformat()
        resp = session.get(
            f"{DIGITRAFFIC_BASE}/api/port-call/v1/port-calls",
            params={"date": iso},
            timeout=30,
        )
        resp.raise_for_status()
        day_rows = parse_digitraffic_portcalls(resp.json(), fallback_dt=iso)
        all_rows.extend(day_rows)
        cur += dt_mod.timedelta(days=1)
        if sleep_s > 0:
            time.sleep(sleep_s)
    write_partitioned_parquet(all_rows, out_dir / "portcalls")
    return len(all_rows)


def backfill_weather(
    session: requests.Session,
    start: dt_mod.date,
    end: dt_mod.date,
    out_dir: pathlib.Path,
    sleep_s: float = 0.4,
) -> int:
    all_rows: list[dict[str, Any]] = []
    start_s, end_s = start.isoformat(), end.isoformat()
    for pt in WEATHER_POINTS:
        wx_resp = session.get(
            OPEN_METEO_ARCHIVE,
            params={
                "latitude": pt.lat,
                "longitude": pt.lon,
                "start_date": start_s,
                "end_date": end_s,
                "hourly": WEATHER_VARS,
                "wind_speed_unit": "ms",
                "timezone": "UTC",
            },
            timeout=45,
        )
        wx_resp.raise_for_status()

        marine_resp = session.get(
            OPEN_METEO_MARINE,
            params={
                "latitude": pt.lat,
                "longitude": pt.lon,
                "start_date": start_s,
                "end_date": end_s,
                "hourly": MARINE_VARS,
                "timezone": "UTC",
            },
            timeout=45,
        )
        marine_payload = marine_resp.json() if marine_resp.status_code == 200 else None

        all_rows.extend(parse_open_meteo_hourly(pt, wx_resp.json(), marine_payload))
        if sleep_s > 0:
            time.sleep(sleep_s)

    write_partitioned_parquet(all_rows, out_dir / "weather")
    return len(all_rows)


def snapshot_fixtures(session: requests.Session, out_dir: pathlib.Path) -> None:
    """Download compact real snapshots of S1, S2, W1, and R1 for local tests."""
    out_dir.mkdir(parents=True, exist_ok=True)
    now_ms = int(time.time() * 1000)
    today = dt_mod.date.today()
    yesterday = today - dt_mod.timedelta(days=1)

    # S1 locations (cap at 120 Gulf of Finland vessels)
    loc_resp = session.get(f"{DIGITRAFFIC_BASE}/api/ais/v1/locations", timeout=30)
    loc_resp.raise_for_status()
    loc_rows = parse_digitraffic_locations(loc_resp.json(), now_ms, filter_bbox=True)[:120]
    for r in loc_rows:
        r["dt"] = dt_mod.datetime.fromtimestamp(
            r["ts_external_ms"] / 1000, tz=dt_mod.UTC
        ).strftime("%Y-%m-%d")
    pd.DataFrame(loc_rows).to_parquet(out_dir / "s1_positions_sample.parquet", index=False)

    # S1 vessels matching the sampled MMSIs
    sampled_mmsis = {r["mmsi"] for r in loc_rows}
    ves_resp = session.get(f"{DIGITRAFFIC_BASE}/api/ais/v1/vessels", timeout=30)
    ves_resp.raise_for_status()
    ves_rows = [
        r for r in parse_digitraffic_vessels(ves_resp.json()) if r["mmsi"] in sampled_mmsis
    ]
    pd.DataFrame(ves_rows).to_parquet(out_dir / "s1_vessels_sample.parquet", index=False)

    # S2 port calls (yesterday)
    pc_resp = session.get(
        f"{DIGITRAFFIC_BASE}/api/port-call/v1/port-calls",
        params={"date": yesterday.isoformat()},
        timeout=30,
    )
    pc_resp.raise_for_status()
    pc_rows = parse_digitraffic_portcalls(pc_resp.json(), fallback_dt=yesterday.isoformat())
    pd.DataFrame(pc_rows).to_parquet(out_dir / "s2_portcalls_sample.parquet", index=False)

    # W1 weather + marine (last 3 days, 8 points)
    w_start = today - dt_mod.timedelta(days=3)
    w_rows: list[dict[str, Any]] = []
    for pt in WEATHER_POINTS:
        wx_r = session.get(
            OPEN_METEO_ARCHIVE,
            params={
                "latitude": pt.lat,
                "longitude": pt.lon,
                "start_date": w_start.isoformat(),
                "end_date": yesterday.isoformat(),
                "hourly": WEATHER_VARS,
                "wind_speed_unit": "ms",
                "timezone": "UTC",
            },
            timeout=30,
        )
        wx_r.raise_for_status()
        mr_r = session.get(
            OPEN_METEO_MARINE,
            params={
                "latitude": pt.lat,
                "longitude": pt.lon,
                "start_date": w_start.isoformat(),
                "end_date": yesterday.isoformat(),
                "hourly": MARINE_VARS,
                "timezone": "UTC",
            },
            timeout=30,
        )
        w_rows.extend(
            parse_open_meteo_hourly(
                pt, wx_r.json(), mr_r.json() if mr_r.status_code == 200 else None
            )
        )
        time.sleep(0.2)
    pd.DataFrame(w_rows).to_parquet(out_dir / "w1_weather_sample.parquet", index=False)

    # R1 OpenSanctions (keep vessels matching sampled MMSIs/IMOs + 200 additional rows)
    san_resp = session.get(OPENSANCTIONS_URL, timeout=60)
    san_resp.raise_for_status()
    san_all = parse_opensanctions_csv(san_resp.text)
    sampled_imos = {r["imo"] for r in ves_rows if r.get("imo")}
    matched = [
        r
        for r in san_all
        if (
            r.get("mmsi") is not None
            and r["mmsi"].isdigit()
            and int(r["mmsi"]) in sampled_mmsis
        )
        or (r.get("imo") in sampled_imos)
    ]
    seen_ids = {r["entity_id"] for r in matched}
    extras = [r for r in san_all if r["entity_id"] not in seen_ids][:200]
    pd.DataFrame(matched + extras).to_parquet(
        out_dir / "r1_sanctions_sample.parquet", index=False
    )

    print(
        f"Saved fixtures to {out_dir}: "
        f"S1={len(loc_rows)} pos / {len(ves_rows)} vessels, "
        f"S2={len(pc_rows)} portcalls, W1={len(w_rows)} hourly, "
        f"R1={len(matched) + len(extras)} sanctions ({len(matched)} matched)"
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Backfill historical S2/W1 data or fetch fixtures."
    )
    parser.add_argument("--start-date", type=dt_mod.date.fromisoformat)
    parser.add_argument("--end-date", type=dt_mod.date.fromisoformat)
    parser.add_argument("--out-dir", type=pathlib.Path, default=pathlib.Path("data/bronze"))
    parser.add_argument("--hdfs-root", default=None, help="If set (e.g. /lake), upload to HDFS.")
    parser.add_argument("--snapshot-fixtures", action="store_true")
    args = parser.parse_args()

    session = make_session()
    if args.snapshot_fixtures:
        snapshot_fixtures(session, args.out_dir)
        return

    end = args.end_date or (dt_mod.date.today() - dt_mod.timedelta(days=1))
    start = args.start_date or (end - dt_mod.timedelta(days=89))
    print(f"Backfilling {start} .. {end} -> {args.out_dir}")
    n_pc = backfill_portcalls(session, start, end, args.out_dir)
    print(f"Port calls written: {n_pc} rows")
    n_wx = backfill_weather(session, start, end, args.out_dir)
    print(f"Weather+marine written: {n_wx} rows")

    if args.hdfs_root:
        push_to_hdfs(args.out_dir / "portcalls", f"{args.hdfs_root.rstrip('/')}/bronze/portcalls")
        push_to_hdfs(args.out_dir / "weather", f"{args.hdfs_root.rstrip('/')}/bronze/weather")
        print(f"Uploaded partitions to HDFS under {args.hdfs_root}/bronze/")


if __name__ == "__main__":
    main()
