"""Spark 3.5 Structured Streaming speed layer (Kafka -> HDFS bronze + HBase live views).

Designed for the course VM (11 GiB RAM):
- Single lightweight app (`--master local[2] --driver-memory 1g`).
- 60 s trigger matching S1 polling (prevents HDFS small-file explosion).
- In-memory 15-minute cache of the 8-row HBase `weather_now` table for UC5 storm flags
  instead of a heavy stream-stream join.

Run on VM:
    spark-submit \
      --master local[2] --driver-memory 1g \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.6 \
      src/baltic_monitor/streaming/ais_speed_layer.py \
      --kafka-bootstrap localhost:9092 \
      --lake-root hdfs://localhost:8020/lake \
      --hbase-host localhost --hbase-port 9090
"""

from __future__ import annotations

import argparse
import time
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any

from baltic_monitor.contracts import (
    GULF_OF_FINLAND_BBOX,
    is_storm_condition,
    nearest_weather_point,
)
from baltic_monitor.serving.hbase_client import HBaseStore

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession


class WeatherNowCache:
    """Driver-side cache of the 8 Gulf of Finland weather points from HBase `weather_now`."""

    def __init__(self, store: HBaseStore, ttl_seconds: int = 900) -> None:
        self._store = store
        self._ttl = ttl_seconds
        self._cached_at = 0.0
        self._data: dict[str, dict[str, Any]] = {}

    def get(self, *, now: float | None = None) -> dict[str, dict[str, Any]]:
        ts = time.monotonic() if now is None else now
        if not self._data or (ts - self._cached_at) >= self._ttl:
            self._data = self._store.get_weather_now_map()
            self._cached_at = ts
        return self._data


def enrich_and_sink_ais_rows(
    rows: Iterable[dict[str, Any]],
    store: HBaseStore,
    weather_cache: WeatherNowCache,
) -> int:
    """Attach nearest weather point + UC5 storm flag and upsert into HBase."""
    weather_map = weather_cache.get()
    enriched: list[dict[str, Any]] = []
    for row in rows:
        lat, lon = row.get("lat"), row.get("lon")
        if lat is None or lon is None or row.get("mmsi") is None:
            continue
        pt = nearest_weather_point(float(lat), float(lon))
        wx = weather_map.get(pt.point_id, {})
        gust = wx.get("wind_gusts_10m")
        wave = wx.get("wave_height")
        enriched.append(
            {
                **row,
                "point_id": pt.point_id,
                "wind_speed_10m": wx.get("wind_speed_10m"),
                "wind_gusts_10m": gust,
                "wave_height": wave,
                "is_storm": is_storm_condition(gust, wave),
            }
        )
    return store.upsert_vessel_states(enriched)


def get_ais_spark_schema() -> Any:
    from pyspark.sql import types as T

    return T.StructType(
        [
            T.StructField("mmsi", T.LongType(), True),
            T.StructField("lat", T.DoubleType(), True),
            T.StructField("lon", T.DoubleType(), True),
            T.StructField("sog", T.DoubleType(), True),
            T.StructField("cog", T.DoubleType(), True),
            T.StructField("heading", T.IntegerType(), True),
            T.StructField("rot", T.DoubleType(), True),
            T.StructField("nav_stat", T.IntegerType(), True),
            T.StructField("pos_acc", T.BooleanType(), True),
            T.StructField("raim", T.BooleanType(), True),
            T.StructField("ts_external_ms", T.LongType(), True),
            T.StructField("ingest_ts_ms", T.LongType(), True),
            T.StructField("source", T.StringType(), True),
        ]
    )


def get_weather_spark_schema() -> Any:
    from pyspark.sql import types as T

    return T.StructType(
        [
            T.StructField("point_id", T.StringType(), True),
            T.StructField("time_utc", T.StringType(), True),
            T.StructField("lat", T.DoubleType(), True),
            T.StructField("lon", T.DoubleType(), True),
            T.StructField("wind_speed_10m", T.DoubleType(), True),
            T.StructField("wind_gusts_10m", T.DoubleType(), True),
            T.StructField("wind_direction_10m", T.DoubleType(), True),
            T.StructField("precipitation", T.DoubleType(), True),
            T.StructField("rain", T.DoubleType(), True),
            T.StructField("snowfall", T.DoubleType(), True),
            T.StructField("visibility", T.DoubleType(), True),
            T.StructField("wave_height", T.DoubleType(), True),
            T.StructField("wind_wave_height", T.DoubleType(), True),
            T.StructField("swell_wave_height", T.DoubleType(), True),
        ]
    )


def normalize_ais_dataframe(df: DataFrame) -> DataFrame:
    """Filter Gulf of Finland bbox, deduplicate on (mmsi, ts_external_ms), add `dt`."""
    from pyspark.sql import functions as F

    bbox = GULF_OF_FINLAND_BBOX
    return (
        df.filter(
            F.col("mmsi").isNotNull()
            & F.col("ts_external_ms").isNotNull()
            & F.col("lat").between(bbox["lat_min"], bbox["lat_max"])
            & F.col("lon").between(bbox["lon_min"], bbox["lon_max"])
        )
        .dropDuplicates(["mmsi", "ts_external_ms"])
        .withColumn("event_ts", (F.col("ts_external_ms") / F.lit(1000.0)).cast("timestamp"))
        .withColumn("dt", F.date_format("event_ts", "yyyy-MM-dd"))
        .withColumn("source", F.coalesce(F.col("source"), F.lit("digitraffic_s1")))
        .drop("event_ts")
    )


def process_ais_microbatch(
    batch_df: DataFrame,
    batch_id: int,
    *,
    bronze_path: str,
    store: HBaseStore,
    weather_cache: WeatherNowCache,
) -> int:
    """Write normalized micro-batch to HDFS bronze Parquet and HBase live views."""
    clean_df = normalize_ais_dataframe(batch_df).cache()
    try:
        rows = [r.asDict(recursive=True) for r in clean_df.collect()]
        if not rows:
            return 0
        clean_df.coalesce(1).write.mode("append").partitionBy("dt").parquet(bronze_path)
        written = enrich_and_sink_ais_rows(rows, store, weather_cache)
        print(f"[ais batch {batch_id}] bronze + hbase written: {written} positions")
        return written
    finally:
        clean_df.unpersist()


def process_weather_microbatch(
    batch_df: DataFrame,
    batch_id: int,
    *,
    bronze_path: str,
    store: HBaseStore,
) -> int:
    """Write weather.hourly.v1 micro-batch to HDFS bronze Parquet and HBase `weather_now`."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    clean_df = (
        batch_df.filter(F.col("point_id").isNotNull() & F.col("time_utc").isNotNull())
        .withColumn("dt", F.substring("time_utc", 1, 10))
        .dropDuplicates(["point_id", "time_utc"])
        .cache()
    )
    try:
        if clean_df.rdd.isEmpty():
            return 0
        clean_df.coalesce(1).write.mode("append").partitionBy("dt").parquet(bronze_path)
        w = Window.partitionBy("point_id").orderBy(F.desc("time_utc"))
        latest_rows = [
            r.asDict(recursive=True)
            for r in clean_df.withColumn("rn", F.row_number().over(w))
            .filter(F.col("rn") == 1)
            .drop("rn")
            .collect()
        ]
        written = store.upsert_weather_now(latest_rows)
        print(f"[weather batch {batch_id}] updated weather_now: {written} points")
        return written
    finally:
        clean_df.unpersist()


def run_streaming(
    spark: SparkSession,
    *,
    kafka_bootstrap: str,
    lake_root: str,
    hbase_host: str,
    hbase_port: int,
    trigger_seconds: int = 60,
    starting_offsets: str = "latest",
) -> None:
    from pyspark.sql import functions as F

    lake = lake_root.rstrip("/")
    store = HBaseStore.connect(host=hbase_host, port=hbase_port)
    weather_cache = WeatherNowCache(store, ttl_seconds=900)

    ais_raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", "ais.position.v1")
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
        .select(F.from_json(F.col("value").cast("string"), get_ais_spark_schema()).alias("d"))
        .select("d.*")
        .withColumn("event_ts", (F.col("ts_external_ms") / F.lit(1000.0)).cast("timestamp"))
        .withWatermark("event_ts", "10 minutes")
        .dropDuplicates(["mmsi", "ts_external_ms"])
        .drop("event_ts")
    )

    ais_query = (
        ais_raw.writeStream.trigger(processingTime=f"{trigger_seconds} seconds")
        .option("checkpointLocation", f"{lake}/checkpoints/ais_speed_layer")
        .foreachBatch(
            lambda df, bid: process_ais_microbatch(
                df,
                bid,
                bronze_path=f"{lake}/bronze/ais",
                store=store,
                weather_cache=weather_cache,
            )
        )
        .start()
    )

    weather_raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", "weather.hourly.v1")
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
        .select(F.from_json(F.col("value").cast("string"), get_weather_spark_schema()).alias("d"))
        .select("d.*")
    )

    weather_query = (
        weather_raw.writeStream.trigger(processingTime="300 seconds")
        .option("checkpointLocation", f"{lake}/checkpoints/weather_speed_layer")
        .foreachBatch(
            lambda df, bid: process_weather_microbatch(
                df,
                bid,
                bronze_path=f"{lake}/bronze/weather",
                store=store,
            )
        )
        .start()
    )

    try:
        spark.streams.awaitAnyTermination()
    finally:
        ais_query.stop()
        weather_query.stop()
        store.close()


def main() -> None:
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description="Baltic Monitor Spark Structured Streaming.")
    parser.add_argument("--kafka-bootstrap", default="localhost:9092")
    parser.add_argument("--lake-root", default="hdfs://localhost:8020/lake")
    parser.add_argument("--hbase-host", default="localhost")
    parser.add_argument("--hbase-port", type=int, default=9090)
    parser.add_argument("--trigger-seconds", type=int, default=60)
    parser.add_argument("--starting-offsets", default="latest")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("baltic-ais-speed-layer")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    run_streaming(
        spark,
        kafka_bootstrap=args.kafka_bootstrap,
        lake_root=args.lake_root,
        hbase_host=args.hbase_host,
        hbase_port=args.hbase_port,
        trigger_seconds=args.trigger_seconds,
        starting_offsets=args.starting_offsets,
    )


if __name__ == "__main__":
    main()
