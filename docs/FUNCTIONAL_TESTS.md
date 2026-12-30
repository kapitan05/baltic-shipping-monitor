# Functional Test Plan & Evidence Log

Per course grading requirements (`Requirements-bigdata.pdf`), every implemented component must document: **Goal**, **Steps**, **Expected Result**, and **Confirmation (screenshot / command log)**.

| ID | Component | Owner | Status |
|---|---|---|---|
| FT-01 | NiFi `ingest-ais` (S1 GeoJSON → Jolt → QueryRecord bbox → Kafka) | Mateusz | Pending VM run |
| FT-02 | NiFi `load-reference` (R1 CSV → QueryRecord VESSEL + IMO norm → Parquet → HDFS) | Mateusz | Pending VM run |
| FT-03 | NiFi `ingest-weather` & `ingest-portcalls` (W1 8 pts + S2 → Kafka + DLQ) | Mateusz | Pending VM run |
| FT-04 | Kafka topic buffering, retention & partitioning (`kafka-topics.sh`, consumer) | Mateusz | Pending VM run |
| FT-05 | Spark Structured Streaming (Kafka → dedup → HDFS bronze + HBase live + UC5) | Maksim | Unit-tested locally; pending VM |
| FT-06 | Spark Batch Silver & Gold (`silver_etl.py`, `gold_analytics.py`: UC1/UC2/UC4/D1) | Maksim | Unit-tested locally; pending VM |
| FT-07 | Hive 4.1 `EXTERNAL TABLE` queries over Parquet in `beeline` (UC1/D1) | Mateusz | Pending VM run |
| FT-08 | HBase serving views (`vessel_state`, `vessel_track`, `port_delay_daily`, `events`) | Maksim | Unit-tested locally; pending VM |
| FT-09 | End-to-End Streamlit Dashboard & Disk Guard (`infra/check_disk.sh`) | Maksim | Local preview verified; pending VM |

---

## Detailed Test Templates

### FT-01 · NiFi `ingest-ais` → Kafka `ais.position.v1`
- **Goal:** Verify Digitraffic GeoJSON is flattened, filtered to Gulf of Finland (`59–61°N, 22–30.5°E`), enriched, and published to Kafka with zero bulletins.
- **Steps:** Start `ingest-ais` in NiFi UI; run `kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic ais.position.v1 --max-messages 5`.
- **Expected:** Valid JSON records containing `mmsi`, `lat`, `lon`, `ts_external_ms`, `source="digitraffic_s1"`; all coordinates inside bbox; `/lake/deadletter/ais` empty.
- **Evidence:** _Attach screenshot of green NiFi canvas + consumer output log._

### FT-02 · NiFi `load-reference` (CSV → Parquet in HDFS)
- **Goal:** Verify OpenSanctions CSV is filtered to `VESSEL`, `IMO` prefix removed, converted to Parquet, and written to `/lake/reference/sanctions/`.
- **Steps:** Trigger `load-reference` once; run `hdfs dfs -ls /lake/reference/sanctions` and `beeline` `SELECT * FROM baltic.dim_sanctioned_vessel LIMIT 5;`.
- **Expected:** Non-empty `.parquet` file (~20k vessel rows), clean 7-digit IMOs without `IMO` prefix.
- **Evidence:** _Attach NiFi canvas + `hdfs dfs -ls` + `beeline` output._

### FT-05 · Spark Structured Streaming Speed Layer
- **Goal:** Confirm micro-batch deduplication, HDFS bronze writes, HBase `vessel_state`/`vessel_track` updates, and restart safety via HDFS checkpoint.
- **Steps:** Run `ais_speed_layer.py` for 3 minutes, stop (`Ctrl+C`), restart, verify `hdfs dfs -ls -R /lake/bronze/ais` and `hbase shell` `scan 'vessel_state', {LIMIT => 5}`.
- **Expected:** Partitioned Parquet files appear under `/lake/bronze/ais/dt=...`; HBase rows show reversed MMSI keys, nearest `point_id`, and `w:is_storm` boolean; restart resumes cleanly from checkpoint.
- **Evidence:** _Attach `speed_layer.log` + `hdfs dfs -ls` + `hbase shell` scan._

### FT-06 · Spark Batch Silver/Gold & Synthetic D1 Validation
- **Goal:** Verify all silver/gold Parquet tables compute cleanly and a synthetic 3-hour silence gap on a sanctioned vessel yields 1 `dark_events` row with `is_sanctioned=true`.
- **Steps:** Run `uv run pytest tests/test_batch_pipeline.py -v` locally, then run `silver_etl.py` and `gold_analytics.py` on the VM.
- **Expected:** All 4 silver and 5 gold tables populated; `shadow_fleet_profile` shows `is_sanctioned` comparison.
- **Evidence:** _Attach `pytest` log + VM `silver_etl.log` / `gold_analytics.log`._

### FT-08 · HBase Random-Read Serving Latency & Key Ordering
- **Goal:** Verify O(1) vessel lookup, newest-first prefix scan on `vessel_track`, and port/event range scans.
- **Steps:** Run `load_batch_views.py`; execute `get 'vessel_state', '<rev_mmsi>'`, `scan 'vessel_track', {ROWPREFIXFILTER => '<rev_mmsi>#', LIMIT => 5}`, `scan 'port_delay_daily', {ROWPREFIXFILTER => 'FIHEL#'}`, `scan 'events', {ROWPREFIXFILTER => 'D1_DARK#'}`.
- **Expected:** Responses return in `< 1 s`; `vessel_track` timestamps decrease monotonically.
- **Evidence:** _Attach `hbase shell` output and timing screenshot._
