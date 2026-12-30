"""Load Spark gold/silver Parquet views into HBase serving tables.

Populates `port_delay_daily`, `events`, and `weather_now`.

Run on VM:
    spark-submit --master local[1] --driver-memory 1g \
      src/baltic_monitor/serving/load_batch_views.py \
      --lake-root hdfs://localhost:8020/lake --hbase-host localhost --hbase-port 9090
"""

from __future__ import annotations

import argparse
from typing import TYPE_CHECKING

from pyspark.sql import Window
from pyspark.sql import functions as F

from baltic_monitor.serving.hbase_client import HBaseStore

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def load_batch_views_to_hbase(
    spark: SparkSession,
    lake_root: str,
    store: HBaseStore,
) -> dict[str, int]:
    """Push daily port delays, dark events, and latest weather snapshots into HBase."""
    lake = lake_root.rstrip("/")
    loaded: dict[str, int] = {}

    # 1. port_delay_daily (collapse gold_arrival_delay_weather to 1 row per port + dt)
    delay_df = spark.read.parquet(f"{lake}/gold/arrival_delay_weather")
    daily_delays = (
        delay_df.groupBy("port_to_visit", "dt")
        .agg(
            F.sum("arrivals_cnt").cast("bigint").alias("arrivals_cnt"),
            F.round(
                F.sum(F.col("avg_delay_min") * F.col("arrivals_cnt"))
                / F.greatest(F.sum("arrivals_cnt"), F.lit(1)),
                2,
            ).alias("avg_delay_min"),
            F.round(F.avg("median_delay_min"), 2).alias("median_delay_min"),
            F.round(F.avg("avg_wind_ms"), 2).alias("avg_wind_ms"),
            F.round(F.avg("avg_gust_ms"), 2).alias("avg_gust_ms"),
            F.round(F.avg("avg_wave_m"), 2).alias("avg_wave_m"),
        )
        .collect()
    )
    loaded["port_delay_daily"] = store.upsert_port_delays(
        [r.asDict(recursive=True) for r in daily_delays]
    )

    # 2. events (D1 dark events)
    events_rows = [
        r.asDict(recursive=True)
        for r in spark.read.parquet(f"{lake}/gold/dark_events").collect()
    ]
    loaded["events"] = store.upsert_events(events_rows, event_type="D1_DARK")

    # 3. weather_now (latest hourly observation per weather point)
    wx_df = spark.read.parquet(f"{lake}/silver/weather_hourly")
    w = Window.partitionBy("point_id").orderBy(F.desc("time_utc"))
    latest_wx = [
        r.asDict(recursive=True)
        for r in wx_df.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .collect()
    ]
    loaded["weather_now"] = store.upsert_weather_now(latest_wx)

    return loaded


def main() -> None:
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description="Load gold/silver views into HBase.")
    parser.add_argument("--lake-root", default="hdfs://localhost:8020/lake")
    parser.add_argument("--hbase-host", default="localhost")
    parser.add_argument("--hbase-port", type=int, default=9090)
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("baltic-hbase-batch-loader")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    store = HBaseStore.connect(host=args.hbase_host, port=args.hbase_port)
    try:
        loaded = load_batch_views_to_hbase(spark, args.lake_root, store)
        print("Loaded HBase serving views:", loaded)
    finally:
        store.close()
        spark.stop()


if __name__ == "__main__":
    main()
