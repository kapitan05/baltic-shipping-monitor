#!/usr/bin/env python3
"""Programmatic NiFi 1.28 flow deployer and exporter via the NiFi REST API.

Targets the unauthenticated course VM endpoint (default: http://localhost:9443/nifi-api).
Creates the shared Parameter Context (`baltic-monitor`), 4 Process Groups
(`ingest-ais`, `ingest-portcalls`, `ingest-weather`, `load-reference`), Controller Services,
Processors, and Connections.

Usage:
    uv run python scripts/deploy_nifi.py --dry-run
    uv run python scripts/deploy_nifi.py --nifi-url http://localhost:9443/nifi-api --export-dir nifi
"""

from __future__ import annotations

import argparse
import json
import pathlib
from dataclasses import dataclass, field
from typing import Any

import requests

from baltic_monitor.contracts import GULF_OF_FINLAND_BBOX, WEATHER_POINTS

REPO_ROOT = pathlib.Path(__file__).resolve().parents[1]
SPECS_DIR = REPO_ROOT / "nifi" / "specs"


@dataclass(frozen=True)
class ProcessorSpec:
    key: str
    name: str
    type_name: str
    position: tuple[float, float]
    properties: dict[str, str] = field(default_factory=dict)
    scheduling_period: str = "0 sec"
    auto_terminate: tuple[str, ...] = ()
    kafka_lookup: bool = False


@dataclass(frozen=True)
class ConnectionSpec:
    source: str
    target: str
    relationships: tuple[str, ...]


@dataclass(frozen=True)
class GroupSpec:
    name: str
    position: tuple[float, float]
    processors: tuple[ProcessorSpec, ...]
    connections: tuple[ConnectionSpec, ...]
    needs_csv_parquet: bool = False


def load_jolt(filename: str) -> str:
    return (SPECS_DIR / filename).read_text(encoding="utf-8")


def weather_points_seed_json() -> str:
    rows = [
        {"point_id": p.point_id, "lat": p.lat, "lon": p.lon}
        for p in WEATHER_POINTS
    ]
    return json.dumps(rows)


def build_parameter_context_spec() -> dict[str, str]:
    return {
        "kafka.bootstrap": "localhost:9092",
        "hadoop.conf": (
            "/usr/local/hadoop/etc/hadoop/core-site.xml,"
            "/usr/local/hadoop/etc/hadoop/hdfs-site.xml"
        ),
        "hdfs.lake.root": "/lake",
        "digitraffic.user": "pw-mini-bigdata-project",
    }


def build_blueprint() -> list[GroupSpec]:
    """Return the complete 4-group NiFi topology matching schemas/contracts.py."""
    bbox = GULF_OF_FINLAND_BBOX
    ais_filter_sql = (
        "SELECT mmsi, lat, lon, sog, cog, heading, rot, nav_stat, pos_acc, raim, "
        "ts_external_ms FROM FLOWFILE "
        f"WHERE lat BETWEEN {bbox['lat_min']} AND {bbox['lat_max']} "
        f"AND lon BETWEEN {bbox['lon_min']} AND {bbox['lon_max']} "
        "AND mmsi IS NOT NULL AND ts_external_ms IS NOT NULL"
    )
    sanctions_sql = (
        "SELECT id AS entity_id, caption, "
        "REPLACE(UPPER(COALESCE(imo, '')), 'IMO', '') AS imo, "
        "mmsi, countries AS flag, topics AS risk, dataset AS datasets "
        "FROM FLOWFILE WHERE schema = 'Vessel' OR UPPER(COALESCE(type, '')) = 'VESSEL'"
    )

    ingest_ais = GroupSpec(
        name="ingest-ais",
        position=(100.0, 100.0),
        processors=(
            # --- S1 locations (60s) ---
            ProcessorSpec(
                key="gen_loc",
                name="Trigger S1 Locations (60s)",
                type_name="org.apache.nifi.processors.standard.GenerateFlowFile",
                position=(50.0, 80.0),
                scheduling_period="60 sec",
            ),
            ProcessorSpec(
                key="http_loc",
                name="Fetch S1 Locations",
                type_name="org.apache.nifi.processors.standard.InvokeHTTP",
                position=(420.0, 80.0),
                properties={
                    "HTTP Method": "GET",
                    "HTTP URL": "https://meri.digitraffic.fi/api/ais/v1/locations",
                    "Digitraffic-User": "#{digitraffic.user}",
                    "Connection Timeout": "15 secs",
                    "Read Timeout": "30 secs",
                },
                auto_terminate=("Original", "No Retry"),
            ),
            ProcessorSpec(
                key="jolt_loc",
                name="Flatten GeoJSON -> Records",
                type_name="org.apache.nifi.processors.standard.JoltTransformJSON",
                position=(790.0, 80.0),
                properties={
                    "jolt-transform": "jolt-transform-chain",
                    "jolt-spec": load_jolt("ais_locations_jolt.json"),
                },
            ),
            ProcessorSpec(
                key="query_loc",
                name="Filter Gulf of Finland BBox",
                type_name="org.apache.nifi.processors.standard.QueryRecord",
                position=(1160.0, 80.0),
                properties={
                    "record-reader": "{{JSON_READER}}",
                    "record-writer": "{{JSON_WRITER}}",
                    "include-zero-record-flowfiles": "false",
                    "valid": ais_filter_sql,
                },
                auto_terminate=("original",),
            ),
            ProcessorSpec(
                key="update_loc",
                name="Add Ingest Metadata",
                type_name="org.apache.nifi.processors.standard.UpdateRecord",
                position=(1530.0, 80.0),
                properties={
                    "record-reader": "{{JSON_READER}}",
                    "record-writer": "{{JSON_WRITER}}",
                    "replacement-value-strategy": "literal-value",
                    "/source": "digitraffic_s1",
                    "/ingest_ts_ms": "${now():toNumber()}",
                },
            ),
            ProcessorSpec(
                key="kafka_loc",
                name="Publish ais.position.v1",
                type_name="org.apache.nifi.processors.kafka.pubsub.PublishKafkaRecord_2_6",
                position=(1900.0, 80.0),
                properties={
                    "bootstrap.servers": "#{kafka.bootstrap}",
                    "topic": "ais.position.v1",
                    "record-reader": "{{JSON_READER}}",
                    "record-writer": "{{JSON_WRITER}}",
                    "message-key-field": "mmsi",
                    "delivery.guarantee": "1",
                    "compression.type": "zstd",
                },
                auto_terminate=("success",),
                kafka_lookup=True,
            ),
            # --- S1 vessels metadata (1h) ---
            ProcessorSpec(
                key="gen_ves",
                name="Trigger S1 Vessels (1h)",
                type_name="org.apache.nifi.processors.standard.GenerateFlowFile",
                position=(50.0, 360.0),
                scheduling_period="1 hour",
            ),
            ProcessorSpec(
                key="http_ves",
                name="Fetch S1 Vessels",
                type_name="org.apache.nifi.processors.standard.InvokeHTTP",
                position=(420.0, 360.0),
                properties={
                    "HTTP Method": "GET",
                    "HTTP URL": "https://meri.digitraffic.fi/api/ais/v1/vessels",
                    "Digitraffic-User": "#{digitraffic.user}",
                    "Connection Timeout": "15 secs",
                    "Read Timeout": "30 secs",
                },
                auto_terminate=("Original", "No Retry"),
            ),
            ProcessorSpec(
                key="jolt_ves",
                name="Map Vessel Fields",
                type_name="org.apache.nifi.processors.standard.JoltTransformJSON",
                position=(790.0, 360.0),
                properties={
                    "jolt-transform": "jolt-transform-chain",
                    "jolt-spec": load_jolt("ais_vessels_jolt.json"),
                },
            ),
            ProcessorSpec(
                key="kafka_ves",
                name="Publish ais.vessel.v1",
                type_name="org.apache.nifi.processors.kafka.pubsub.PublishKafkaRecord_2_6",
                position=(1160.0, 360.0),
                properties={
                    "bootstrap.servers": "#{kafka.bootstrap}",
                    "topic": "ais.vessel.v1",
                    "record-reader": "{{JSON_READER}}",
                    "record-writer": "{{JSON_WRITER}}",
                    "message-key-field": "mmsi",
                    "delivery.guarantee": "1",
                    "compression.type": "zstd",
                },
                auto_terminate=("success",),
                kafka_lookup=True,
            ),
            # --- Shared Retry + Deadletter ---
            ProcessorSpec(
                key="retry_ais",
                name="Retry HTTP (3x)",
                type_name="org.apache.nifi.processors.standard.RetryFlowFile",
                position=(420.0, 620.0),
                properties={
                    "retry-attribute": "retry.count",
                    "maximum-retries": "3",
                    "penalize-retries": "true",
                },
                auto_terminate=("failure",),
            ),
            ProcessorSpec(
                key="dlq_ais",
                name="Deadletter HDFS (ais)",
                type_name="org.apache.nifi.processors.hadoop.PutHDFS",
                position=(1160.0, 620.0),
                properties={
                    "Hadoop Configuration Resources": "#{hadoop.conf}",
                    "Directory": "#{hdfs.lake.root}/deadletter/ais",
                    "Conflict Resolution Strategy": "replace",
                },
                auto_terminate=("success", "failure"),
            ),
        ),
        connections=(
            ConnectionSpec("gen_loc", "http_loc", ("success",)),
            ConnectionSpec("http_loc", "jolt_loc", ("Response",)),
            ConnectionSpec("http_loc", "retry_ais", ("Retry", "Failure")),
            ConnectionSpec("jolt_loc", "query_loc", ("success",)),
            ConnectionSpec("jolt_loc", "dlq_ais", ("failure",)),
            ConnectionSpec("query_loc", "update_loc", ("valid",)),
            ConnectionSpec("query_loc", "dlq_ais", ("failure",)),
            ConnectionSpec("update_loc", "kafka_loc", ("success",)),
            ConnectionSpec("update_loc", "dlq_ais", ("failure",)),
            ConnectionSpec("kafka_loc", "dlq_ais", ("failure",)),
            ConnectionSpec("gen_ves", "http_ves", ("success",)),
            ConnectionSpec("http_ves", "jolt_ves", ("Response",)),
            ConnectionSpec("http_ves", "dlq_ais", ("Retry", "Failure")),
            ConnectionSpec("jolt_ves", "kafka_ves", ("success",)),
            ConnectionSpec("jolt_ves", "dlq_ais", ("failure",)),
            ConnectionSpec("kafka_ves", "dlq_ais", ("failure",)),
            ConnectionSpec("retry_ais", "http_loc", ("retry",)),
            ConnectionSpec("retry_ais", "dlq_ais", ("retries_exceeded",)),
        ),
    )

    ingest_portcalls = GroupSpec(
        name="ingest-portcalls",
        position=(550.0, 100.0),
        processors=(
            ProcessorSpec(
                key="gen_pc",
                name="Trigger S2 Port Calls (1h)",
                type_name="org.apache.nifi.processors.standard.GenerateFlowFile",
                position=(50.0, 80.0),
                scheduling_period="1 hour",
            ),
            ProcessorSpec(
                key="http_pc",
                name="Fetch S2 Port Calls",
                type_name="org.apache.nifi.processors.standard.InvokeHTTP",
                position=(420.0, 80.0),
                properties={
                    "HTTP Method": "GET",
                    "HTTP URL": (
                        "https://meri.digitraffic.fi/api/port-call/v1/port-calls"
                        "?date=${now():format('yyyy-MM-dd','UTC')}"
                    ),
                    "Digitraffic-User": "#{digitraffic.user}",
                    "Connection Timeout": "15 secs",
                    "Read Timeout": "30 secs",
                },
                auto_terminate=("Original", "No Retry"),
            ),
            ProcessorSpec(
                key="jolt_pc",
                name="Flatten Port Calls",
                type_name="org.apache.nifi.processors.standard.JoltTransformJSON",
                position=(790.0, 80.0),
                properties={
                    "jolt-transform": "jolt-transform-chain",
                    "jolt-spec": load_jolt("portcalls_jolt.json"),
                },
            ),
            ProcessorSpec(
                key="kafka_pc",
                name="Publish port.calls.v1",
                type_name="org.apache.nifi.processors.kafka.pubsub.PublishKafkaRecord_2_6",
                position=(1160.0, 80.0),
                properties={
                    "bootstrap.servers": "#{kafka.bootstrap}",
                    "topic": "port.calls.v1",
                    "record-reader": "{{JSON_READER}}",
                    "record-writer": "{{JSON_WRITER}}",
                    "message-key-field": "port_call_id",
                    "delivery.guarantee": "1",
                    "compression.type": "zstd",
                },
                auto_terminate=("success",),
                kafka_lookup=True,
            ),
            ProcessorSpec(
                key="dlq_pc",
                name="Deadletter HDFS (portcalls)",
                type_name="org.apache.nifi.processors.hadoop.PutHDFS",
                position=(790.0, 340.0),
                properties={
                    "Hadoop Configuration Resources": "#{hadoop.conf}",
                    "Directory": "#{hdfs.lake.root}/deadletter/portcalls",
                    "Conflict Resolution Strategy": "replace",
                },
                auto_terminate=("success", "failure"),
            ),
        ),
        connections=(
            ConnectionSpec("gen_pc", "http_pc", ("success",)),
            ConnectionSpec("http_pc", "jolt_pc", ("Response",)),
            ConnectionSpec("http_pc", "dlq_pc", ("Retry", "Failure")),
            ConnectionSpec("jolt_pc", "kafka_pc", ("success",)),
            ConnectionSpec("jolt_pc", "dlq_pc", ("failure",)),
            ConnectionSpec("kafka_pc", "dlq_pc", ("failure",)),
        ),
    )

    ingest_weather = GroupSpec(
        name="ingest-weather",
        position=(100.0, 360.0),
        processors=(
            ProcessorSpec(
                key="seed_pts",
                name="Seed 8 Weather Points (1h)",
                type_name="org.apache.nifi.processors.standard.GenerateFlowFile",
                position=(50.0, 80.0),
                properties={"generate-ff-custom-text": weather_points_seed_json()},
                scheduling_period="1 hour",
            ),
            ProcessorSpec(
                key="split_pts",
                name="Split Points Array",
                type_name="org.apache.nifi.processors.standard.SplitJson",
                position=(400.0, 80.0),
                properties={"JsonPath Expression": "$[*]"},
                auto_terminate=("original",),
            ),
            ProcessorSpec(
                key="eval_pts",
                name="Extract point.id/lat/lon",
                type_name="org.apache.nifi.processors.standard.EvaluateJsonPath",
                position=(750.0, 80.0),
                properties={
                    "Destination": "flowfile-attribute",
                    "point.id": "$.point_id",
                    "point.lat": "$.lat",
                    "point.lon": "$.lon",
                },
                auto_terminate=("unmatched",),
            ),
            ProcessorSpec(
                key="http_wx",
                name="Fetch Open-Meteo Forecast",
                type_name="org.apache.nifi.processors.standard.InvokeHTTP",
                position=(1100.0, 80.0),
                properties={
                    "HTTP Method": "GET",
                    "HTTP URL": (
                        "https://api.open-meteo.com/v1/forecast"
                        "?latitude=${point.lat}&longitude=${point.lon}"
                        "&hourly=wind_speed_10m,wind_gusts_10m,wind_direction_10m,"
                        "precipitation,rain,snowfall,visibility"
                        "&wind_speed_unit=ms&forecast_days=1"
                    ),
                    "Connection Timeout": "15 secs",
                    "Read Timeout": "30 secs",
                },
                auto_terminate=("Original", "No Retry"),
            ),
            ProcessorSpec(
                key="jolt_wx",
                name="Pivot Columnar JSON -> Rows",
                type_name="org.apache.nifi.processors.standard.JoltTransformJSON",
                position=(1450.0, 80.0),
                properties={
                    "jolt-transform": "jolt-transform-chain",
                    "jolt-spec": load_jolt("weather_jolt.json"),
                },
            ),
            ProcessorSpec(
                key="enrich_wx",
                name="Attach point_id & coords",
                type_name="org.apache.nifi.processors.standard.UpdateRecord",
                position=(1800.0, 80.0),
                properties={
                    "record-reader": "{{JSON_READER}}",
                    "record-writer": "{{JSON_WRITER}}",
                    "replacement-value-strategy": "literal-value",
                    "/point_id": "${point.id}",
                    "/lat": "${point.lat}",
                    "/lon": "${point.lon}",
                },
            ),
            ProcessorSpec(
                key="kafka_wx",
                name="Publish weather.hourly.v1",
                type_name="org.apache.nifi.processors.kafka.pubsub.PublishKafkaRecord_2_6",
                position=(2150.0, 80.0),
                properties={
                    "bootstrap.servers": "#{kafka.bootstrap}",
                    "topic": "weather.hourly.v1",
                    "record-reader": "{{JSON_READER}}",
                    "record-writer": "{{JSON_WRITER}}",
                    "message-key-field": "point_id",
                    "delivery.guarantee": "1",
                    "compression.type": "zstd",
                },
                auto_terminate=("success",),
                kafka_lookup=True,
            ),
            ProcessorSpec(
                key="dlq_wx",
                name="Deadletter HDFS (weather)",
                type_name="org.apache.nifi.processors.hadoop.PutHDFS",
                position=(1450.0, 360.0),
                properties={
                    "Hadoop Configuration Resources": "#{hadoop.conf}",
                    "Directory": "#{hdfs.lake.root}/deadletter/weather",
                    "Conflict Resolution Strategy": "replace",
                },
                auto_terminate=("success", "failure"),
            ),
        ),
        connections=(
            ConnectionSpec("seed_pts", "split_pts", ("success",)),
            ConnectionSpec("split_pts", "eval_pts", ("split",)),
            ConnectionSpec("split_pts", "dlq_wx", ("failure",)),
            ConnectionSpec("eval_pts", "http_wx", ("matched",)),
            ConnectionSpec("eval_pts", "dlq_wx", ("failure",)),
            ConnectionSpec("http_wx", "jolt_wx", ("Response",)),
            ConnectionSpec("http_wx", "dlq_wx", ("Retry", "Failure")),
            ConnectionSpec("jolt_wx", "enrich_wx", ("success",)),
            ConnectionSpec("jolt_wx", "dlq_wx", ("failure",)),
            ConnectionSpec("enrich_wx", "kafka_wx", ("success",)),
            ConnectionSpec("enrich_wx", "dlq_wx", ("failure",)),
            ConnectionSpec("kafka_wx", "dlq_wx", ("failure",)),
        ),
    )

    load_reference = GroupSpec(
        name="load-reference",
        position=(550.0, 360.0),
        needs_csv_parquet=True,
        processors=(
            ProcessorSpec(
                key="gen_ref",
                name="Trigger OpenSanctions (24h)",
                type_name="org.apache.nifi.processors.standard.GenerateFlowFile",
                position=(50.0, 80.0),
                scheduling_period="24 hours",
            ),
            ProcessorSpec(
                key="http_ref",
                name="Download OpenSanctions CSV",
                type_name="org.apache.nifi.processors.standard.InvokeHTTP",
                position=(420.0, 80.0),
                properties={
                    "HTTP Method": "GET",
                    "HTTP URL": "https://data.opensanctions.org/datasets/latest/maritime/maritime.csv",
                    "Connection Timeout": "15 secs",
                    "Read Timeout": "60 secs",
                },
                auto_terminate=("Original", "No Retry"),
            ),
            ProcessorSpec(
                key="query_ref",
                name="Filter VESSEL + Convert Parquet",
                type_name="org.apache.nifi.processors.standard.QueryRecord",
                position=(790.0, 80.0),
                properties={
                    "record-reader": "{{CSV_READER}}",
                    "record-writer": "{{PARQUET_WRITER}}",
                    "include-zero-record-flowfiles": "false",
                    "vessels": sanctions_sql,
                },
                auto_terminate=("original",),
            ),
            ProcessorSpec(
                key="name_ref",
                name="Set Filename sanctions.parquet",
                type_name="org.apache.nifi.processors.standard.UpdateAttribute",
                position=(1160.0, 80.0),
                properties={"filename": "sanctions_latest.parquet"},
            ),
            ProcessorSpec(
                key="hdfs_ref",
                name="Write Parquet to HDFS",
                type_name="org.apache.nifi.processors.hadoop.PutHDFS",
                position=(1530.0, 80.0),
                properties={
                    "Hadoop Configuration Resources": "#{hadoop.conf}",
                    "Directory": "#{hdfs.lake.root}/reference/sanctions",
                    "Conflict Resolution Strategy": "replace",
                },
                auto_terminate=("success",),
            ),
            ProcessorSpec(
                key="dlq_ref",
                name="Deadletter HDFS (sanctions)",
                type_name="org.apache.nifi.processors.hadoop.PutHDFS",
                position=(790.0, 340.0),
                properties={
                    "Hadoop Configuration Resources": "#{hadoop.conf}",
                    "Directory": "#{hdfs.lake.root}/deadletter/sanctions",
                    "Conflict Resolution Strategy": "replace",
                },
                auto_terminate=("success", "failure"),
            ),
        ),
        connections=(
            ConnectionSpec("gen_ref", "http_ref", ("success",)),
            ConnectionSpec("http_ref", "query_ref", ("Response",)),
            ConnectionSpec("http_ref", "dlq_ref", ("Retry", "Failure")),
            ConnectionSpec("query_ref", "name_ref", ("vessels",)),
            ConnectionSpec("query_ref", "dlq_ref", ("failure",)),
            ConnectionSpec("name_ref", "hdfs_ref", ("success",)),
            ConnectionSpec("hdfs_ref", "dlq_ref", ("failure",)),
        ),
    )

    return [ingest_ais, ingest_portcalls, ingest_weather, load_reference]


class NiFiClient:
    """Minimal wrapper around NiFi 1.28 REST API."""

    def __init__(self, api_url: str) -> None:
        self.api_url = api_url.rstrip("/")
        self.session = requests.Session()
        self.session.headers.update({"Content-Type": "application/json"})

    def get(self, path: str) -> dict[str, Any]:
        resp = self.session.get(f"{self.api_url}{path}", timeout=30)
        resp.raise_for_status()
        return resp.json()

    def post(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        resp = self.session.post(f"{self.api_url}{path}", json=payload, timeout=30)
        resp.raise_for_status()
        return resp.json()

    def put(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        resp = self.session.put(f"{self.api_url}{path}", json=payload, timeout=30)
        resp.raise_for_status()
        return resp.json()

    def detect_kafka_processor_type(self) -> str:
        types = self.get("/flow/processor-types").get("processorTypes", [])
        candidates = sorted(
            t["type"] for t in types if "PublishKafkaRecord" in t.get("type", "")
        )
        return candidates[-1] if candidates else (
            "org.apache.nifi.processors.kafka.pubsub.PublishKafkaRecord_2_6"
        )

    def ensure_parameter_context(self, name: str, params: dict[str, str]) -> str:
        existing = self.get("/flow/parameter-contexts").get("parameterContexts", [])
        for ctx in existing:
            if ctx["component"]["name"] == name:
                return ctx["id"]
        payload = {
            "revision": {"version": 0},
            "component": {
                "name": name,
                "parameters": [
                    {"parameter": {"name": k, "value": v, "sensitive": False}}
                    for k, v in params.items()
                ],
            },
        }
        return self.post("/parameter-contexts", payload)["id"]

    def create_service(self, pg_id: str, type_name: str, props: dict[str, str]) -> str:
        created = self.post(
            f"/process-groups/{pg_id}/controller-services",
            {
                "revision": {"version": 0},
                "component": {"type": type_name, "properties": props},
            },
        )
        svc_id = created["id"]
        self.put(
            f"/controller-services/{svc_id}/run-status",
            {"revision": created["revision"], "state": "ENABLED"},
        )
        return svc_id

    def deploy_group(
        self,
        root_id: str,
        ctx_id: str,
        group: GroupSpec,
        kafka_type: str,
    ) -> str:
        pg = self.post(
            f"/process-groups/{root_id}/process-groups",
            {
                "revision": {"version": 0},
                "component": {
                    "name": group.name,
                    "position": {"x": group.position[0], "y": group.position[1]},
                    "parameterContext": {"id": ctx_id},
                },
            },
        )
        pg_id = pg["id"]

        svc_map: dict[str, str] = {
            "{{JSON_READER}}": self.create_service(
                pg_id,
                "org.apache.nifi.json.JsonTreeReader",
                {"schema-access-strategy": "infer-schema"},
            ),
            "{{JSON_WRITER}}": self.create_service(
                pg_id,
                "org.apache.nifi.json.JsonRecordSetWriter",
                {"output-grouping": "output-oneline"},
            ),
        }
        if group.needs_csv_parquet:
            svc_map["{{CSV_READER}}"] = self.create_service(
                pg_id,
                "org.apache.nifi.csv.CSVReader",
                {
                    "schema-access-strategy": "infer-schema",
                    "Treat First Line as Header": "true",
                },
            )
            svc_map["{{PARQUET_WRITER}}"] = self.create_service(
                pg_id,
                "org.apache.nifi.parquet.ParquetRecordSetWriter",
                {},
            )

        proc_ids: dict[str, str] = {}
        for p in group.processors:
            resolved_props = {
                k: svc_map.get(v, v) for k, v in p.properties.items()
            }
            ptype = kafka_type if p.kafka_lookup else p.type_name
            created = self.post(
                f"/process-groups/{pg_id}/processors",
                {
                    "revision": {"version": 0},
                    "component": {
                        "name": p.name,
                        "type": ptype,
                        "position": {"x": p.position[0], "y": p.position[1]},
                        "config": {
                            "schedulingPeriod": p.scheduling_period,
                            "properties": resolved_props,
                            "autoTerminatedRelationships": list(p.auto_terminate),
                        },
                    },
                },
            )
            proc_ids[p.key] = created["id"]

        for conn in group.connections:
            self.post(
                f"/process-groups/{pg_id}/connections",
                {
                    "revision": {"version": 0},
                    "component": {
                        "source": {
                            "id": proc_ids[conn.source],
                            "groupId": pg_id,
                            "type": "PROCESSOR",
                        },
                        "destination": {
                            "id": proc_ids[conn.target],
                            "groupId": pg_id,
                            "type": "PROCESSOR",
                        },
                        "selectedRelationships": list(conn.relationships),
                    },
                },
            )
        return pg_id

    def export_group(self, pg_id: str, dest: pathlib.Path) -> None:
        resp = self.session.get(
            f"{self.api_url}/process-groups/{pg_id}/download",
            timeout=30,
        )
        resp.raise_for_status()
        dest.write_text(resp.text, encoding="utf-8")


def main() -> None:
    parser = argparse.ArgumentParser(description="Deploy NiFi 1.28 flows via REST API.")
    parser.add_argument("--nifi-url", default="http://localhost:9443/nifi-api")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--export-dir", type=pathlib.Path, default=None)
    args = parser.parse_args()

    params = build_parameter_context_spec()
    groups = build_blueprint()

    if args.dry_run:
        print(f"Parameter Context: baltic-monitor ({len(params)} params)")
        for g in groups:
            print(
                f"  Group '{g.name}': {len(g.processors)} processors, "
                f"{len(g.connections)} connections"
            )
        return

    client = NiFiClient(args.nifi_url)
    about = client.get("/flow/about")["about"]
    print(f"Connected to NiFi {about.get('version')} at {args.nifi_url}")
    root_id = client.get("/process-groups/root")["id"]
    ctx_id = client.ensure_parameter_context("baltic-monitor", params)
    kafka_type = client.detect_kafka_processor_type()
    print(f"Using Kafka processor: {kafka_type}")

    for g in groups:
        pg_id = client.deploy_group(root_id, ctx_id, g, kafka_type)
        print(f"Deployed process group '{g.name}' (id={pg_id})")
        if args.export_dir is not None:
            args.export_dir.mkdir(parents=True, exist_ok=True)
            out = args.export_dir / f"{g.name}.json"
            client.export_group(pg_id, out)
            print(f"  Exported flow definition -> {out}")


if __name__ == "__main__":
    main()
