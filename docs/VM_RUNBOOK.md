# VM Deployment & Operations Runbook

Target environment: course Ubuntu 24.04 VM (4 vCPU, 11 GiB RAM, 25 GB disk) with Hadoop 3.4.1, Hive 4.1.0, HBase 2.6.7, Kafka 3.9.2, NiFi 1.28.0 (`:9443`, no login), Spark 3.5.6, Python 3.12.

---

## Phase 1 — Mateusz (Weekday VM Setup & Live Ingestion)

### 1. Start services & verify health
```bash
sudo bigdata-start
bigdata-status
hdfs dfsadmin -safemode get                       # must be OFF
ss -ltn | grep -E ':(9092|9443|9870|16010|8088)\b'
```

### 2. Clone repo & install Python helper deps
```bash
git clone https://github.com/kapitan05/baltic-shipping-monitor.git ~/baltic-shipping-monitor
cd ~/baltic-shipping-monitor
python3 -m venv .venv
source .venv/bin/activate
pip install requests pandas pyarrow pydantic happybase streamlit plotly
```

### 3. Bootstrap HDFS, Kafka, HBase (+ Thrift), and Hive external tables
```bash
bash infra/setup.sh
```
Check Thrift `:9090` is listening: `ss -ltn | grep ':9090'`.

### 4. Deploy NiFi flows & start Phase 1 collection (`ingest-ais`, `load-reference`)
```bash
python3 scripts/deploy_nifi.py --nifi-url http://localhost:9443/nifi-api --export-dir nifi
```
In NiFi UI (`http://localhost:9443/nifi`):
1. Open `ingest-ais` and `load-reference`, confirm Controller Services are enabled (⚡).
2. Test with **Run Once**, inspect queue content + Kafka consumer:
   ```bash
   kafka-console-consumer.sh --bootstrap-server localhost:9092 \
     --topic ais.position.v1 --from-beginning --max-messages 3
   hdfs dfs -ls /lake/reference/sanctions
   ```
3. Start `ingest-ais` and `load-reference` so AIS positions accumulate continuously.
4. Add disk guard cron (`crontab -e`):
   ```cron
   */15 * * * * /home/vagrant/baltic-shipping-monitor/infra/check_disk.sh >> /home/vagrant/disk_guard.log 2>&1
   ```

---

## Phase 1 — Maksim (Weekend 1: Speed Layer)

Launch Spark Structured Streaming (60 s trigger, 1 GiB driver cap):
```bash
cd ~/baltic-shipping-monitor
PYTHONPATH=src spark-submit \
  --master local[2] --driver-memory 1g \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 \
  src/baltic_monitor/streaming/ais_speed_layer.py \
  --kafka-bootstrap localhost:9092 \
  --lake-root hdfs://localhost:8020/lake \
  --hbase-host localhost --hbase-port 9090 \
  2>&1 | tee ~/logs/speed_layer.log
```
Verify:
```bash
hdfs dfs -ls -R /lake/bronze/ais | tail -n 10
echo "scan 'vessel_state', {LIMIT => 5}" | hbase shell -n
```

---

## Phase 2 — Mateusz (Remaining NiFi Flows + Historical Backfill + Hive Verification)

1. Verify & start `ingest-weather` (8 points) and `ingest-portcalls` in NiFi; commit updated `nifi/*.json`.
2. Run one-time 3-month historical backfill (S2 port calls + W1 archive & marine):
   ```bash
   source .venv/bin/activate
   PYTHONPATH=src python scripts/backfill_history.py \
     --start-date 2026-10-01 --end-date 2026-12-29 \
     --out-dir /tmp/backfill_bronze --hdfs-root /lake
   rm -rf /tmp/backfill_bronze
   ```
3. Repair Hive partitions & verify queries in `beeline`:
   ```bash
   beeline -u jdbc:hive2://localhost:10000/ -n vagrant -e "
     USE baltic;
     MSCK REPAIR TABLE silver_positions;
     MSCK REPAIR TABLE silver_port_calls;
     MSCK REPAIR TABLE silver_weather_hourly;
     SELECT COUNT(*) FROM dim_sanctioned_vessel;
   "
   ```

---

## Phase 2 — Maksim (Weekend 2: Batch Silver/Gold & HBase Serving)

Run batch jobs sequentially (avoid overlapping Spark JVMs on 11 GiB VM):
```bash
cd ~/baltic-shipping-monitor
PYTHONPATH=src spark-submit --master local[2] --driver-memory 1g \
  src/baltic_monitor/batch/silver_etl.py --lake-root hdfs://localhost:8020/lake \
  2>&1 | tee ~/logs/silver_etl.log

PYTHONPATH=src spark-submit --master local[2] --driver-memory 1g \
  src/baltic_monitor/batch/gold_analytics.py --lake-root hdfs://localhost:8020/lake \
  2>&1 | tee ~/logs/gold_analytics.log

PYTHONPATH=src spark-submit --master local[1] --driver-memory 1g \
  src/baltic_monitor/serving/load_batch_views.py \
  --lake-root hdfs://localhost:8020/lake --hbase-host localhost --hbase-port 9090 \
  2>&1 | tee ~/logs/hbase_loader.log
```

## Phase 3 — Live Dashboard

```bash
source .venv/bin/activate
PYTHONPATH=src streamlit run src/baltic_monitor/dashboard/app.py --server.port 8501
```
Forward port `8501` via SSH (`-L 8501:localhost:8501`) and open `http://localhost:8501`.
