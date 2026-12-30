# Baltic Weather & Shipping Monitor

Lambda-architecture Big Data system analyzing maritime traffic, weather-induced delays and speed loss, and AIS dark-activity anomalies in the Gulf of Finland.

## Architecture

```text
Digitraffic AIS (S1) ──┐
Digitraffic Ports (S2) ┼──► Apache NiFi 1.28 ──► Apache Kafka 3.9 ──► Spark Streaming (60s) ──► HBase (live state)
Open-Meteo (W1, 8 pts) ┘          │                                            │
OpenSanctions (R1) ───────────────┼──► Parquet ──► HDFS Bronze ◄───────────────┘
Historical Backfill (Python) ─────┘                     │
                                                        ▼
                                            Spark Batch (Silver/Gold) ──► Hive 4.1 (EXTERNAL) ──► Beeline / Jupyter
                                                        │
                                                        └──► HappyBase Loader ──► HBase ──► Streamlit Dashboard
```

## Core Analytical Scope

- **UC1 (`arrival_delay_weather`):** Port arrival delay (`ATA - ETA`) vs wind, gusts, precipitation, visibility, and waves (S2 + W1 multi-month history).
- **UC2 (`speed_vs_weather`):** Vessel SOG drop vs vessel median by ship category, wind, and wave buckets (S1 + W1).
- **UC4 (`traffic_storm`):** Active vessel density on a `0.1° × 0.1°` grid during storms vs calm conditions (S1 + W1).
- **UC5 (`vessel_state` / `weather_now`):** Live HBase serving view flagging vessels in zones with gusts `> 20 m/s` or waves `> 3 m`.
- **D1 (`dark_events` + `shadow_fleet_profile`):** AIS silence gaps `> 2 h` inside the Gulf of Finland joined with OpenSanctions (R1).

> Optional stretch items (outside core MVP): D2 (STS encounters), UC3 (anchorage wait), S3 (winter navigation). S4 (`aisstream.io`) was dropped from core scope after DNS unavailability verified on 2026-12-30.

## Repository Structure

```text
report/             # LaTeX project proposal (revised) + compiled main.pdf
schemas/            # Shared data contract documentation
src/baltic_monitor/ # Shared contracts, streaming, batch ETL, HBase serving, Streamlit app
infra/              # VM bootstrap script (Kafka, HDFS, HBase, disk guard)
sql/                # Hive 4.1 EXTERNAL TABLE DDLs
scripts/            # Source probes, NiFi REST API deployer, S2/W1 historical backfill
tests/              # Unit & local PySpark integration tests + fixtures
docs/               # Functional test checklist & runbooks
```

## Division of Work

- **Maksim Razantsau:** Repo setup & shared contracts (`schemas/`), `infra/setup.sh`, `scripts/deploy_nifi.py` & `scripts/backfill_history.py`, Spark Structured Streaming (`speed layer`), Spark Batch (`silver`, UC2, UC4, D1, `shadow_fleet_profile`), HBase loaders, Streamlit dashboard, Spark/HBase/E2E functional tests.
- **Mateusz Jamroż:** VM operations (`bigdata-start`, Thrift `:9090`, disk/NiFi repo limits), running `setup.sh`, deploying & verifying all NiFi flows on the VM (including exporting `nifi/*.json`), Hive 4.1 `EXTERNAL TABLE` verification in `beeline`, UC1 analysis & Jupyter charts, NiFi/Kafka/HDFS/Hive functional tests.

## Local Development (macOS / Linux without VM)

```bash
uv sync --python 3.12 --extra dev --extra spark   # add --extra vm on the course VM for HappyBase
uv run pytest
uv run ruff check src tests scripts
```

See [`report/main.pdf`](report/main.pdf) for the full architectural design and updated schedule.
