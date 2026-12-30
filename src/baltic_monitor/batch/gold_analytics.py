"""Spark 3.5 Gold Analytics: UC1, UC2, UC4, D1 (going dark), and shadow_fleet_profile.

Reads `/lake/silver/*` + `/lake/reference/sanctions` and writes Parquet to `/lake/gold/*`
matching the Hive 4.1 `EXTERNAL TABLE` schemas in `sql/hive_tables.hql`.

Run on VM:
    spark-submit --master local[2] --driver-memory 1g \
      src/baltic_monitor/batch/gold_analytics.py --lake-root hdfs://localhost:8020/lake
"""

from __future__ import annotations

import argparse
from typing import TYPE_CHECKING

from pyspark.sql import Window
from pyspark.sql import functions as F

from baltic_monitor.contracts import DARK_GAP_MINUTES

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame, SparkSession


def wind_bucket_expr(col_name: str = "wind_speed_10m") -> Column:
    c = F.col(col_name)
    return (
        F.when(c.isNull(), F.lit("unknown"))
        .when(c < 8.0, F.lit("0_calm_<8ms"))
        .when(c < 14.0, F.lit("1_moderate_8_14ms"))
        .when(c < 20.0, F.lit("2_strong_14_20ms"))
        .otherwise(F.lit("3_gale_>=20ms"))
    )


def wave_bucket_expr(col_name: str = "wave_height") -> Column:
    c = F.col(col_name)
    return (
        F.when(c.isNull(), F.lit("unknown"))
        .when(c < 1.0, F.lit("0_calm_<1m"))
        .when(c < 2.0, F.lit("1_moderate_1_2m"))
        .when(c < 3.0, F.lit("2_rough_2_3m"))
        .otherwise(F.lit("3_high_>=3m"))
    )


def build_gold_arrival_delay_weather(
    silver_port_calls: DataFrame,
    silver_weather: DataFrame,
) -> DataFrame:
    """UC1: Port arrival delay (ATA - ETA) grouped by port, date, ship type, and weather buckets."""
    pc = silver_port_calls.filter(
        F.col("delay_min").isNotNull() & F.col("arrival_hour_utc").isNotNull()
    )
    wx = silver_weather.select(
        F.col("point_id").alias("wx_point_id"),
        F.col("time_utc").alias("wx_time_utc"),
        "wind_speed_10m",
        "wind_gusts_10m",
        "precipitation",
        "visibility",
        "wave_height",
    )

    joined = pc.join(
        F.broadcast(wx),
        (pc["port_to_visit"] == wx["wx_point_id"])
        & (pc["arrival_hour_utc"] == wx["wx_time_utc"]),
        how="left",
    )

    return (
        joined.withColumn("dt", F.col("dt").cast("string"))
        .withColumn("wind_bucket", wind_bucket_expr("wind_speed_10m"))
        .withColumn("wave_bucket", wave_bucket_expr("wave_height"))
        .withColumn(
            "precip_flag",
            F.coalesce(F.col("precipitation"), F.lit(0.0)) > F.lit(0.2),
        )
        .withColumn(
            "low_vis_flag",
            F.col("visibility").isNotNull() & (F.col("visibility") < F.lit(4000.0)),
        )
        .groupBy(
            "port_to_visit",
            "dt",
            "ship_category",
            "wind_bucket",
            "wave_bucket",
            "precip_flag",
            "low_vis_flag",
        )
        .agg(
            F.count("*").cast("bigint").alias("arrivals_cnt"),
            F.round(F.avg("delay_min"), 2).alias("avg_delay_min"),
            F.round(F.percentile_approx("delay_min", 0.5), 2).alias("median_delay_min"),
            F.round(F.percentile_approx("delay_min", 0.9), 2).alias("p90_delay_min"),
            F.round(F.avg("wind_speed_10m"), 2).alias("avg_wind_ms"),
            F.round(F.avg("wind_gusts_10m"), 2).alias("avg_gust_ms"),
            F.round(F.avg("wave_height"), 2).alias("avg_wave_m"),
        )
    )


def build_gold_speed_vs_weather(
    silver_positions: DataFrame,
    silver_dim_vessel: DataFrame,
) -> DataFrame:
    """UC2: Vessel SOG change relative to each vessel's median speed by weather & ship type."""
    moving = silver_positions.filter(F.col("sog").isNotNull() & (F.col("sog") > F.lit(0.5)))

    baseline = moving.groupBy("mmsi").agg(
        F.percentile_approx("sog", 0.5).alias("vessel_median_sog")
    )
    vessels = silver_dim_vessel.select("mmsi", "ship_category")

    enriched = (
        moving.join(baseline, on="mmsi", how="inner")
        .join(F.broadcast(vessels), on="mmsi", how="left")
        .withColumn("ship_category", F.coalesce(F.col("ship_category"), F.lit("other")))
        .withColumn("sog_delta", F.col("sog") - F.col("vessel_median_sog"))
        .withColumn("wind_bucket", wind_bucket_expr("wind_speed_10m"))
        .withColumn("wave_bucket", wave_bucket_expr("wave_height"))
    )

    return enriched.groupBy("ship_category", "wind_bucket", "wave_bucket").agg(
        F.count("*").cast("bigint").alias("sample_cnt"),
        F.countDistinct("mmsi").cast("bigint").alias("vessel_cnt"),
        F.round(F.avg("sog"), 2).alias("avg_sog"),
        F.round(F.avg("sog_delta"), 2).alias("avg_sog_delta"),
        F.round(F.percentile_approx("sog_delta", 0.5), 2).alias("median_sog_delta"),
    )


def build_gold_traffic_storm(silver_positions: DataFrame) -> DataFrame:
    """UC4: Active vessel density on a 0.1 deg x 0.1 deg grid during storms vs calm hours."""
    hourly_grid = (
        silver_positions.withColumn("grid_lat", F.round("lat", 1))
        .withColumn("grid_lon", F.round("lon", 1))
        .groupBy("grid_lat", "grid_lon", "hour_utc", "is_storm")
        .agg(
            F.countDistinct("mmsi").alias("vessels_in_hour"),
            F.avg("sog").alias("hour_avg_sog"),
        )
    )

    return hourly_grid.groupBy("grid_lat", "grid_lon", "is_storm").agg(
        F.count("*").cast("bigint").alias("hour_cnt"),
        F.round(F.avg("vessels_in_hour"), 2).alias("avg_vessels_hr"),
        F.round(F.avg("hour_avg_sog"), 2).alias("avg_sog"),
    )


def _join_sanctions(vessels_df: DataFrame, sanctions_df: DataFrame) -> DataFrame:
    """Match vessel records to OpenSanctions on normalized IMO or MMSI."""
    san_by_imo = (
        sanctions_df.filter(F.col("imo").isNotNull() & (F.col("imo") != ""))
        .select(
            F.col("imo").alias("san_imo"),
            F.col("risk").alias("imo_risk"),
        )
        .dropDuplicates(["san_imo"])
    )
    san_by_mmsi = (
        sanctions_df.filter(F.col("mmsi").isNotNull() & (F.col("mmsi") != ""))
        .select(
            F.col("mmsi").cast("string").alias("san_mmsi"),
            F.col("risk").alias("mmsi_risk"),
        )
        .dropDuplicates(["san_mmsi"])
    )

    return (
        vessels_df.join(
            F.broadcast(san_by_imo),
            vessels_df["imo"] == san_by_imo["san_imo"],
            how="left",
        )
        .join(
            F.broadcast(san_by_mmsi),
            vessels_df["mmsi"].cast("string") == san_by_mmsi["san_mmsi"],
            how="left",
        )
        .withColumn(
            "is_sanctioned",
            F.col("san_imo").isNotNull() | F.col("san_mmsi").isNotNull(),
        )
        .withColumn(
            "sanction_risk",
            F.coalesce(F.col("imo_risk"), F.col("mmsi_risk")),
        )
        .drop("san_imo", "imo_risk", "san_mmsi", "mmsi_risk")
    )


def build_gold_dark_events(
    silver_positions: DataFrame,
    silver_dim_vessel: DataFrame,
    sanctions_df: DataFrame,
    *,
    min_gap_minutes: float = float(DARK_GAP_MINUTES),
    max_gap_minutes: float = 7.0 * 24.0 * 60.0,
) -> DataFrame:
    """D1: Detect AIS silence gaps (>= 2h, <= 7d) within the Gulf of Finland joined with R1."""
    w = Window.partitionBy("mmsi").orderBy("minute_ts_ms")
    gaps = (
        silver_positions.withColumn("gap_start_ts_ms", F.lag("minute_ts_ms").over(w))
        .withColumn("last_lat", F.lag("lat").over(w))
        .withColumn("last_lon", F.lag("lon").over(w))
        .withColumn(
            "gap_minutes",
            (F.col("minute_ts_ms") - F.col("gap_start_ts_ms")) / F.lit(60_000.0),
        )
        .filter(
            F.col("gap_start_ts_ms").isNotNull()
            & (F.col("gap_minutes") >= F.lit(min_gap_minutes))
            & (F.col("gap_minutes") <= F.lit(max_gap_minutes))
        )
        .select(
            "mmsi",
            "gap_start_ts_ms",
            F.col("minute_ts_ms").alias("gap_end_ts_ms"),
            F.round("gap_minutes", 2).alias("gap_minutes"),
            "last_lat",
            "last_lon",
            F.col("lat").alias("reappear_lat"),
            F.col("lon").alias("reappear_lon"),
            "dt",
        )
    )

    vessels = silver_dim_vessel.select(
        "mmsi",
        "imo",
        F.col("name").alias("vessel_name"),
        "ship_category",
    )
    enriched = _join_sanctions(gaps.join(F.broadcast(vessels), on="mmsi", how="left"), sanctions_df)

    return enriched.select(
        F.col("mmsi").cast("bigint"),
        F.col("imo").cast("string"),
        F.col("vessel_name").cast("string"),
        F.coalesce(F.col("ship_category"), F.lit("other")).cast("string").alias("ship_category"),
        F.col("gap_start_ts_ms").cast("bigint"),
        F.col("gap_end_ts_ms").cast("bigint"),
        F.col("gap_minutes").cast("double"),
        F.col("last_lat").cast("double"),
        F.col("last_lon").cast("double"),
        F.col("reappear_lat").cast("double"),
        F.col("reappear_lon").cast("double"),
        F.col("is_sanctioned").cast("boolean"),
        F.col("sanction_risk").cast("string"),
        F.col("dt").cast("string"),
    )


def build_gold_shadow_fleet_profile(
    silver_positions: DataFrame,
    silver_dim_vessel: DataFrame,
    sanctions_df: DataFrame,
    dark_events_df: DataFrame,
) -> DataFrame:
    """Compare D1 going-dark frequency for sanctioned vs non-sanctioned vessels."""
    observed = (
        silver_positions.select("mmsi")
        .distinct()
        .join(
            F.broadcast(silver_dim_vessel.select("mmsi", "imo")),
            on="mmsi",
            how="left",
        )
    )
    flagged_vessels = _join_sanctions(observed, sanctions_df)

    vessel_counts = flagged_vessels.groupBy("is_sanctioned").agg(
        F.countDistinct("mmsi").cast("bigint").alias("vessel_cnt")
    )
    event_counts = dark_events_df.groupBy("is_sanctioned").agg(
        F.count("*").cast("bigint").alias("dark_event_cnt"),
        F.round(F.avg("gap_minutes"), 2).alias("avg_gap_minutes"),
    )

    return (
        vessel_counts.join(event_counts, on="is_sanctioned", how="left")
        .withColumn("dark_event_cnt", F.coalesce(F.col("dark_event_cnt"), F.lit(0)).cast("bigint"))
        .withColumn(
            "dark_events_per_vessel",
            F.round(F.col("dark_event_cnt") / F.greatest(F.col("vessel_cnt"), F.lit(1)), 4),
        )
        .select(
            "is_sanctioned",
            "vessel_cnt",
            "dark_event_cnt",
            "dark_events_per_vessel",
            "avg_gap_minutes",
        )
    )


def run_gold_analytics(spark: SparkSession, lake_root: str) -> dict[str, int]:
    """Compute and write all 5 core gold tables to `{lake_root}/gold/*`."""
    lake = lake_root.rstrip("/")
    pos = spark.read.parquet(f"{lake}/silver/positions").cache()
    pc = spark.read.parquet(f"{lake}/silver/port_calls")
    wx = spark.read.parquet(f"{lake}/silver/weather_hourly")
    dim_v = spark.read.parquet(f"{lake}/silver/dim_vessel").cache()
    sanctions = spark.read.parquet(f"{lake}/reference/sanctions")

    counts: dict[str, int] = {}

    uc1 = build_gold_arrival_delay_weather(pc, wx)
    uc1.coalesce(1).write.mode("overwrite").parquet(f"{lake}/gold/arrival_delay_weather")
    counts["arrival_delay_weather"] = uc1.count()

    uc2 = build_gold_speed_vs_weather(pos, dim_v)
    uc2.coalesce(1).write.mode("overwrite").parquet(f"{lake}/gold/speed_vs_weather")
    counts["speed_vs_weather"] = uc2.count()

    uc4 = build_gold_traffic_storm(pos)
    uc4.coalesce(1).write.mode("overwrite").parquet(f"{lake}/gold/traffic_storm")
    counts["traffic_storm"] = uc4.count()

    d1 = build_gold_dark_events(pos, dim_v, sanctions).cache()
    d1.coalesce(1).write.mode("overwrite").parquet(f"{lake}/gold/dark_events")
    counts["dark_events"] = d1.count()

    sf = build_gold_shadow_fleet_profile(pos, dim_v, sanctions, d1)
    sf.coalesce(1).write.mode("overwrite").parquet(f"{lake}/gold/shadow_fleet_profile")
    counts["shadow_fleet_profile"] = sf.count()

    d1.unpersist()
    pos.unpersist()
    dim_v.unpersist()
    return counts


def main() -> None:
    from pyspark.sql import SparkSession

    parser = argparse.ArgumentParser(description="Run Spark Gold analytics (UC1, UC2, UC4, D1).")
    parser.add_argument("--lake-root", default="hdfs://localhost:8020/lake")
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("baltic-gold-analytics")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        counts = run_gold_analytics(spark, args.lake_root)
        print("Gold analytics complete:", counts)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
