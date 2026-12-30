"""Tests for Streamlit dashboard data loaders and runbook/documentation files."""

from __future__ import annotations

import pathlib

from baltic_monitor.dashboard.app import load_fixture_snapshot

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_dashboard_fixture_snapshot_loader() -> None:
    snap = load_fixture_snapshot(REPO_ROOT / "tests" / "fixtures")
    vessels = snap["vessels"]
    weather = snap["weather"]
    assert len(vessels) > 0
    assert len(weather) == 8
    for col in ("mmsi", "lat", "lon", "point_id", "wind_gusts_10m", "is_storm"):
        assert col in vessels.columns


def test_docs_exist_and_non_empty() -> None:
    for rel in ("docs/VM_RUNBOOK.md", "docs/FUNCTIONAL_TESTS.md"):
        content = (REPO_ROOT / rel).read_text(encoding="utf-8")
        assert len(content) > 500
