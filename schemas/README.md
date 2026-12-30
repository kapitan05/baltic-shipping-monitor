# Data Contracts

Shared interface between ingestion (NiFi / backfill), streaming, batch, and serving layers.
Canonical definitions live in [`src/baltic_monitor/contracts.py`](../src/baltic_monitor/contracts.py).

## 1. Kafka Topics

| Topic | Key | Partitions | Policy / Retention | Producer → Consumer |
|---|---|---:|---|---|
| `ais.position.v1` | `mmsi` | 6 | delete, 48h, zstd, 512 MB | NiFi `ingest-ais` → Spark Streaming |
| `ais.vessel.v1` | `mmsi` | 3 | compact, zstd, 128 MB | NiFi `ingest-ais` → Spark Batch (`dim_vessel`) |
| `port.calls.v1` | `portCallId` | 3 | compact, zstd, 256 MB | NiFi `ingest-portcalls` → Spark Batch (`port_calls`) |
| `weather.hourly.v1` | `point_id` | 1 | delete, 48h, zstd, 64 MB | NiFi `ingest-weather` → Streaming (`weather_now`), Batch |
| `dlq.ingest.v1` | `source` | 1 | delete, 7d, zstd, 128 MB | Failed ingestion inspection |

## 2. HDFS Medallion Layout (`/lake`)

```text
/lake/bronze/ais/dt=YYYY-MM-DD/
/lake/bronze/vessels/dt=YYYY-MM-DD/
/lake/bronze/portcalls/dt=YYYY-MM-DD/
/lake/bronze/weather/dt=YYYY-MM-DD/
/lake/reference/sanctions/
/lake/silver/{positions, port_calls, weather_hourly, dim_vessel}/
/lake/gold/{arrival_delay_weather, speed_vs_weather, traffic_storm, dark_events, shadow_fleet_profile}/
/lake/deadletter/<source>/
/lake/checkpoints/ais_speed_layer/
```

All Parquet tables are written directly by Spark and exposed in Hive 4.1 via `CREATE EXTERNAL TABLE` in `sql/hive_tables.hql`.

## 3. HBase Row Keys

| Table | Row Key | Column Families | Purpose |
|---|---|---|---|
| `vessel_state` | `rev_mmsi` (reversed 9-digit MMSI) | `s`, `w` | Latest position, nearest weather, storm flag (UC5) |
| `vessel_track` | `rev_mmsi#(9999999999999 - ts_ms)` | `p` (TTL 7 days) | Prefix scan returns newest track points first |
| `weather_now` | `point_id` (e.g. `FIHEL`) | `w` | Latest weather & wave height for the 8 points |
| `port_delay_daily` | `LOCODE#YYYYMMDD` | `d` | Daily port delay & weather summary (UC1) |
| `events` | `TYPE#YYYYMMDD#MMSI` | `e` | Anomaly events such as `D1_DARK` |

## 4. Weather Monitoring Points (8 Gulf of Finland locations)

`FIHEL` (Helsinki), `FIKTK` (Kotka), `FIHMN` (Hamina), `FIPOR` (Porvoo/Skoldvik), `GOF_WEST`, `GOF_MID_W`, `GOF_MID_E`, `GOF_EAST`.
All Open-Meteo requests use `wind_speed_unit=ms` so storm threshold checks (`wind_gusts_10m > 20 m/s` or `wave_height > 3 m`) are unit-consistent everywhere.
