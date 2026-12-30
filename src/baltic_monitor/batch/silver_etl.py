"""Spark 3.5 Silver ETL: bronze Parquet -> cleaned, weather-enriched silver Parquet tables.

Tables written (matching `sql/hive_tables.hql` EXTERNAL TABLE schemas):
- `/lake/silver/weather_hourly` (partitioned by `dt`)
- `/lake/silver/dim_vessel`
- `/lake/silver/port_calls` (partitioned by `dt`)
- `/lake/silver/positions` (partitioned by `dt`, 1 pos/min/vessel + nearest weather)

Run on VM:
    spark-submit --master local[2] --driver-memory 1g \
      src/baltic_monitor/batch/silver_etl.py --lake-root hdfs://localhost:8020/lake
"""

from __future__ import annotations

import argparse
from typing import TYPE_CHECKING

from pyspark.sql import Window
from pyspark.sql import functions as F

from baltic_monitor.contracts import (
    GULF_OF_FINLAND_BBOX,
    STORM_WAVE_HEIGHT_M,
    STORM_WIND_GUST_MS,
    WEATHER_POINTS,
)

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession


def ship_category_expr(col_name: str) -> Column:
    c = F.col(col_name)
    return (
        F.when(c.between(60, 69), F.lit("passenger"))
        .when(c.between(70, 79), F.lit("cargo"))
        .when(c.between(80, 89), F.lit("tanker"))
        .when(c.between(30, 39), F.lit("fishing_or_tug"))
        .otherwise(F.lit("other"))
    )


def nearest_point_id_expr(lat_col: str = "lat", lon_col: str = "lon") -> Column:
    """Pure Spark SQL expression picking the closest of the 8 Gulf of Finland weather points."""
    lat = F.col(lat_col)
    lon = F.col(lon_col)
    # Approximate squared Euclidean distance with cos(60 deg) ~= 0.5 lon scaling
    structs = [
        F.struct(
            (F.pow(lat - F.lit(p.lat), 2) + F.pow((lon - F.lit(p.lon)) * F.lit(0.5), 2)).alias(
                "dist2"
            ),
            F.lit(p.point_id).alias("point_id"),
        )
        for p in WEATHER_POINTS
    ]
    return F.array_sort(F.array(*structs))[0]["point_id"]


def build_silver_weather(bronze_weather_df: DataFrame) -> DataFrame:
    """Deduplicate hourly weather + marine rows and attach `is_storm` flag."""
    return (
        bronze_weather_df.filter(F.col("point_id").isNotNull() & F.col("time_utc").isNotNull())
        .withColumn("dt", F.substring("time_utc", 1, 10))
        .dropDuplicates(["point_id", "time_utc"])
        .withColumn(
            "is_storm",
            (F.coalesce(F.col("wind_gusts_10m"), F.lit(0.0)) > F.lit(STORM_WIND_GUST_MS))
            | (F.coalesce(F.col("wave_height"), F.lit(0.0)) > F.lit(STORM_WAVE_HEIGHT_M)),
        )
        .select(
            F.col("point_id").cast("string"),
            F.col("time_utc").cast("string"),
            F.col("lat").cast("double"),
            F.col("lon").cast("double"),
            F.col("wind_speed_10m").cast("double"),
            F.col("wind_gusts_10m").cast("double"),
            F.col("wind_direction_10m").cast("double"),
            F.col("precipitation").cast("double"),
            F.col("rain").cast("double"),
            F.col("snowfall").cast("double"),
            F.col("visibility").cast("double"),
            F.col("wave_height").cast("double"),
            F.col("wind_wave_height").cast("double"),
            F.col("swell_wave_height").cast("double"),
            F.col("is_storm").cast("boolean"),
            F.col("dt").cast("string"),
        )
    )


def build_silver_dim_vessel(bronze_vessels_df: DataFrame) -> DataFrame:
    """Keep the latest vessel metadata snapshot per MMSI with ship category."""
    w = Window.partitionBy("mmsi").orderBy(F.col("updated_ts_ms").desc_nulls_last())
    return (
        bronze_vessels_df.filter(F.col("mmsi").isNotNull())
        .withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .withColumn("ship_category", ship_category_expr("ship_type"))
        .select(
            F.col("mmsi").cast("bigint"),
            F.col("name").cast("string"),
            F.col("imo").cast("string"),
            F.col("call_sign").cast("string"),
            F.col("ship_type").cast("int"),
            F.col("ship_category").cast("string"),
            F.col("destination").cast("string"),
            F.col("draught").cast("double"),
            F.col("updated_ts_ms").cast("bigint"),
        )
    )


def build_silver_port_calls(bronze_portcalls_df: DataFrame) -> DataFrame:
    """Standardize port calls (one row per berth) and compute arrival delay & stay duration."""
    eta_ts = F.to_timestamp("eta_utc")
    ata_ts = F.to_timestamp("ata_utc")
    atd_ts = F.to_timestamp("atd_utc")
    raw_delay = (F.unix_timestamp(ata_ts) - F.unix_timestamp(eta_ts)) / F.lit(60.0)
    raw_stay = (F.unix_timestamp(atd_ts) - F.unix_timestamp(ata_ts)) / F.lit(3600.0)

    return (
        bronze_portcalls_df.filter(
            F.col("port_call_id").isNotNull() & F.col("port_to_visit").isNotNull()
        )
        .dropDuplicates(["port_call_id", "berth_name"])
        .withColumn("ship_category", ship_category_expr("vessel_type_code"))
        .withColumn(
            "delay_min",
            F.when(raw_delay.between(-4320.0, 4320.0), F.round(raw_delay, 2)),
        )
        .withColumn(
            "stay_hours",
            F.when(raw_stay.between(0.0, 720.0), F.round(raw_stay, 2)),
        )
        .withColumn(
            "arrival_hour_utc",
            F.date_format(F.date_trunc("hour", F.coalesce(ata_ts, eta_ts)), "yyyy-MM-dd'T'HH:00"),
        )
        .withColumn(
            "dt",
            F.coalesce(F.substring("arrival_hour_utc", 1, 10), F.col("dt").cast("string")),
        )
        .select(
            F.col("port_call_id").cast("bigint"),
            F.col("mmsi").cast("bigint"),
            F.col("imo").cast("string"),
            F.col("vessel_name").cast("string"),
            F.col("vessel_type_code").cast("int"),
            F.col("ship_category").cast("string"),
            F.col("port_to_visit").cast("string"),
            F.col("prev_port").cast("string"),
            F.col("next_port").cast("string"),
            F.col("berth_name").cast("string"),
            F.col("eta_utc").cast("string"),
            F.col("ata_utc").cast("string"),
            F.col("etd_utc").cast("string"),
            F.col("atd_utc").cast("string"),
            F.col("delay_min").cast("double"),
            F.col("stay_hours").cast("double"),
            F.col("arrival_hour_utc").cast("string"),
            F.col("dt").cast("string"),
        )
    )


def build_silver_positions(
    bronze_ais_df: DataFrame,
    silver_weather_df: DataFrame,
) -> DataFrame:
    """Downsample AIS to 1 position/min/vessel and join nearest hourly weather."""
    bbox = GULF_OF_FINLAND_BBOX
    minute_ts = (F.floor(F.col("ts_external_ms") / F.lit(60_000)) * F.lit(60_000)).cast("bigint")
    w_min = Window.partitionBy("mmsi", "minute_ts_ms").orderBy(F.desc("ts_external_ms"))

    pos = (
        bronze_ais_df.filter(
            F.col("mmsi").isNotNull()
            & F.col("ts_external_ms").isNotNull()
            & F.col("lat").between(bbox["lat_min"], bbox["lat_max"])
            & F.col("lon").between(bbox["lon_min"], bbox["lon_max"])
        )
        .withColumn("minute_ts_ms", minute_ts)
        .withColumn("rn", F.row_number().over(w_min))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .withColumn("point_id", nearest_point_id_expr("lat", "lon"))
        .withColumn("event_ts", (F.col("minute_ts_ms") / F.lit(1000.0)).cast("timestamp"))
        .withColumn(
            "hour_utc",
            F.date_format(F.date_trunc("hour", "event_ts"), "yyyy-MM-dd'T'HH:00"),
        )
        .withColumn("dt", F.date_format("event_ts", "yyyy-MM-dd"))
        .drop("event_ts")
    )

    wx = silver_weather_df.select(
        F.col("point_id").alias("wx_point_id"),
        F.col("time_utc").alias("wx_hour_utc"),
        "wind_speed_10m",
        "wind_gusts_10m",
        "precipitation",
        "visibility",
        "wave_height",
        "is_storm",
    )

    return (
        pos.join(
            F.broadcast(wx),
            (pos["point_id"] == wx["wx_point_id"]) & (pos["hour_utc"] == wx["wx_hour_utc"]),
            how="left",
        )
        .select(
            F.col("mmsi").cast("bigint"),
            F.col("minute_ts_ms").cast("bigint"),
            F.col("lat").cast("double"),
            F.col("lon").cast("double"),
            F.col("sog").cast("double"),
            F.col("cog").cast("double"),
            F.col("heading").cast("int"),
            F.col("nav_stat").cast("int"),
            F.col("point_id").cast("string"),
            F.col("hour_utc").cast("string"),
            F.col("wind_speed_10m").cast("double"),
            F.col("wind_gusts_10m").cast("double"),
            F.col("precipitation").cast("double"),
            F.col("visibility").cast("double"),
            F.col("wave_height").cast("double"),
            F.coalesce(F.col("is_storm"), F.lit(False)).cast("boolean").alias("is_storm"),
            F.col("dt").cast("string"),
        )
    )


def run_silver_etl(spark: SparkSession, lake_root: str) -> dict[str, int]:
    """Run all 4 silver ETL jobs from `{lake_root}/bronze/*` into `{lake_root}/silver/*`."""
    lake = lake_root.rstrip("/")
    counts: dict[str, int] = {}

    wx_df = build_silver_weather(spark.read.parquet(f"{lake}/bronze/weather")).cache()
    wx_df.write.mode("overwrite").partitionBy("dt").parquet(f"{lake}/silver/weather_hourly")
    counts["weather_hourly"] = wx_df.count()

    vessel_df = build_silver_dim_vessel(spark.read.parquet(f"{lake}/bronze/vessels"))
    vessel_df.coalesce(1).write.mode("overwrite").parquet(f"{lake}/silver/dim_vessel")
    counts["dim_vessel"] = vessel_df.count()

    pc_df = build_silver_port_calls(spark.read.parquet(f"{lake}/bronze/portcalls"))
    pc_df.write.mode("overwrite").partitionBy("dt").parquet(f"{lake}/silver/port_calls")
    counts["port_calls"] = pc_df.count()

    pos_df = build_silver_positions(spark.read.parquet(f"{lake}/bronze/ais"), wx_df)
    pos_df.write.mode("overwrite").partitionBy("dt").parquet(f"{lake}/silver/positions")
    counts["positions"] = pos_df.count()

    wx_df.unpersist()
    return counts


def main() -> None:
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description="Run Spark Silver ETL.")
    parser.add_argument("--lake-root", default="hdfs://localhost:8020/lake")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("baltic-silver-etl")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        counts = run_silver_etl(spark, args.lake_root)
        print("Silver ETL complete:", counts)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
