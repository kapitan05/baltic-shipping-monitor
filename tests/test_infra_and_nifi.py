"""Validation tests for VM setup scripts, Hive DDLs, Jolt specs, and NiFi blueprint."""

from __future__ import annotations

import json
import pathlib
import subprocess
import sys

from baltic_monitor.contracts import HDFS_SUBPATHS, KAFKA_TOPICS, WEATHER_POINTS

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "scripts"))

import deploy_nifi  # noqa: E402


def test_shell_scripts_syntax() -> None:
    for rel in ("infra/setup.sh", "infra/check_disk.sh", "scripts/check_sources.sh"):
        res = subprocess.run(
            ["bash", "-n", str(REPO_ROOT / rel)],
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"{rel} syntax error: {res.stderr}"


def test_setup_dry_run_lists_all_topics() -> None:
    res = subprocess.run(
        ["bash", str(REPO_ROOT / "infra/setup.sh"), "--dry-run"],
        capture_output=True,
        text=True,
        check=True,
    )
    for topic in KAFKA_TOPICS:
        assert topic in res.stdout
    assert "chmod -R 777 /lake" in res.stdout


def test_jolt_specs_are_valid_chains() -> None:
    spec_files = [
        "ais_locations_jolt.json",
        "ais_vessels_jolt.json",
        "portcalls_jolt.json",
        "weather_jolt.json",
    ]
    for name in spec_files:
        raw = json.loads((REPO_ROOT / "nifi/specs" / name).read_text(encoding="utf-8"))
        assert isinstance(raw, list) and len(raw) >= 1
        assert all("operation" in step and "spec" in step for step in raw)


def test_hive_ddl_matches_medallion_paths() -> None:
    hql = (REPO_ROOT / "sql/hive_tables.hql").read_text(encoding="utf-8")
    expected_keys = [
        "reference_sanctions",
        "silver_positions",
        "silver_port_calls",
        "silver_weather_hourly",
        "silver_dim_vessel",
        "gold_arrival_delay_weather",
        "gold_speed_vs_weather",
        "gold_traffic_storm",
        "gold_dark_events",
        "gold_shadow_fleet_profile",
    ]
    for key in expected_keys:
        assert f"/lake/{HDFS_SUBPATHS[key]}" in hql


def test_nifi_blueprint_covers_all_groups_and_connections() -> None:
    groups = deploy_nifi.build_blueprint()
    assert [g.name for g in groups] == [
        "ingest-ais",
        "ingest-portcalls",
        "ingest-weather",
        "load-reference",
    ]
    for g in groups:
        keys = {p.key for p in g.processors}
        for c in g.connections:
            assert c.source in keys, f"{g.name}: unknown source {c.source}"
            assert c.target in keys, f"{g.name}: unknown target {c.target}"

    seed = json.loads(deploy_nifi.weather_points_seed_json())
    assert len(seed) == len(WEATHER_POINTS) == 8
