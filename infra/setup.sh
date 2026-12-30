#!/usr/bin/env bash
# Idempotent VM bootstrap for Baltic Weather & Shipping Monitor.
# Creates HDFS medallion directories, Kafka topics, HBase tables (+ Thrift), and Hive external tables.
# Usage: bash infra/setup.sh [--dry-run] [--skip-hive]
set -euo pipefail

DRY_RUN=0
SKIP_HIVE=0
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY_RUN=1 ;;
    --skip-hive) SKIP_HIVE=1 ;;
    *) echo "Unknown option: $arg" >&2; exit 1 ;;
  esac
done

KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP:-localhost:9092}"
LAKE_ROOT="${HDFS_LAKE_ROOT_PATH:-/lake}"
HIVE_JDBC="${HIVE_JDBC:-jdbc:hive2://localhost:10000/}"
HIVE_USER="${HIVE_USER:-vagrant}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

run() {
  if [[ "$DRY_RUN" -eq 1 ]]; then
    echo "[dry-run] $*"
  else
    echo "+ $*"
    "$@"
  fi
}

echo "=== 1. HDFS medallion directories ($LAKE_ROOT) ==="
HDFS_DIRS=(
  "$LAKE_ROOT/bronze/ais"
  "$LAKE_ROOT/bronze/vessels"
  "$LAKE_ROOT/bronze/portcalls"
  "$LAKE_ROOT/bronze/weather"
  "$LAKE_ROOT/reference/sanctions"
  "$LAKE_ROOT/silver/positions"
  "$LAKE_ROOT/silver/port_calls"
  "$LAKE_ROOT/silver/weather_hourly"
  "$LAKE_ROOT/silver/dim_vessel"
  "$LAKE_ROOT/gold/arrival_delay_weather"
  "$LAKE_ROOT/gold/speed_vs_weather"
  "$LAKE_ROOT/gold/traffic_storm"
  "$LAKE_ROOT/gold/dark_events"
  "$LAKE_ROOT/gold/shadow_fleet_profile"
  "$LAKE_ROOT/deadletter/ais"
  "$LAKE_ROOT/deadletter/vessels"
  "$LAKE_ROOT/deadletter/portcalls"
  "$LAKE_ROOT/deadletter/weather"
  "$LAKE_ROOT/deadletter/sanctions"
  "$LAKE_ROOT/checkpoints/ais_speed_layer"
)
run hdfs dfs -mkdir -p "${HDFS_DIRS[@]}"
# NiFi writes as its own OS user; open permissions prevent PutHDFS Permission denied errors.
run hdfs dfs -chmod -R 777 "$LAKE_ROOT"

echo "=== 2. Kafka topics ($KAFKA_BOOTSTRAP) ==="
create_topic() {
  local name=$1 partitions=$2 policy=$3 ret_ms=$4 ret_bytes=$5
  run kafka-topics.sh --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$name" \
    --partitions "$partitions" \
    --replication-factor 1 \
    --config "cleanup.policy=$policy" \
    --config "retention.ms=$ret_ms" \
    --config "retention.bytes=$ret_bytes" \
    --config "segment.bytes=104857600" \
    --config "compression.type=zstd"
}

create_topic "ais.position.v1"   6 "delete"  172800000 536870912
create_topic "ais.vessel.v1"     3 "compact" 604800000 134217728
create_topic "port.calls.v1"     3 "compact" 604800000 268435456
create_topic "weather.hourly.v1" 1 "delete"  172800000  67108864
create_topic "dlq.ingest.v1"     1 "delete"  604800000 134217728

echo "=== 3. HBase tables + Thrift server (:9090) ==="
run hbase shell -n "$SCRIPT_DIR/hbase_init.hb"

if [[ "$DRY_RUN" -eq 1 ]]; then
  echo "[dry-run] check ss -ltn for :9090 and start hbase-daemon.sh start thrift if needed"
else
  if ! ss -ltn | grep -q ':9090\b'; then
    echo "+ hbase-daemon.sh start thrift"
    hbase-daemon.sh start thrift
    sleep 3
  fi
fi

if [[ "$SKIP_HIVE" -eq 0 ]]; then
  echo "=== 4. Hive 4.1 external tables ==="
  run beeline -u "$HIVE_JDBC" -n "$HIVE_USER" -f "$REPO_ROOT/sql/hive_tables.hql"
else
  echo "=== 4. Hive DDL skipped (--skip-hive) ==="
fi

echo "=== Setup complete ==="
