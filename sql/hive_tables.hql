-- Hive 4.1 EXTERNAL TABLE definitions over Parquet written by Spark / NiFi.
-- Spark writes Parquet directly to HDFS (/lake/...), avoiding Spark 3.5 <-> Hive 4.1 metastore mismatch.
-- Run via: beeline -u jdbc:hive2://localhost:10000/ -n vagrant -f sql/hive_tables.hql

CREATE DATABASE IF NOT EXISTS baltic;
USE baltic;

-- ============================================================================
-- REFERENCE LAYER (written daily by NiFi load-reference)
-- ============================================================================

CREATE EXTERNAL TABLE IF NOT EXISTS dim_sanctioned_vessel (
    entity_id STRING,
    caption   STRING,
    imo       STRING,
    mmsi      STRING,
    flag      STRING,
    risk      STRING,
    datasets  STRING
)
STORED AS PARQUET
LOCATION '/lake/reference/sanctions';

-- ============================================================================
-- SILVER LAYER (written by src/baltic_monitor/batch/silver_etl.py)
-- ============================================================================

CREATE EXTERNAL TABLE IF NOT EXISTS silver_positions (
    mmsi              BIGINT,
    minute_ts_ms      BIGINT,
    lat               DOUBLE,
    lon               DOUBLE,
    sog               DOUBLE,
    cog               DOUBLE,
    heading           INT,
    nav_stat          INT,
    point_id          STRING,
    hour_utc          STRING,
    wind_speed_10m    DOUBLE,
    wind_gusts_10m    DOUBLE,
    precipitation     DOUBLE,
    visibility        DOUBLE,
    wave_height       DOUBLE,
    is_storm          BOOLEAN
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '/lake/silver/positions';

CREATE EXTERNAL TABLE IF NOT EXISTS silver_port_calls (
    port_call_id      BIGINT,
    mmsi              BIGINT,
    imo               STRING,
    vessel_name       STRING,
    vessel_type_code  INT,
    ship_category     STRING,
    port_to_visit     STRING,
    prev_port         STRING,
    next_port         STRING,
    berth_name        STRING,
    eta_utc           STRING,
    ata_utc           STRING,
    etd_utc           STRING,
    atd_utc           STRING,
    delay_min         DOUBLE,
    stay_hours        DOUBLE,
    arrival_hour_utc  STRING
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '/lake/silver/port_calls';

CREATE EXTERNAL TABLE IF NOT EXISTS silver_weather_hourly (
    point_id          STRING,
    time_utc          STRING,
    lat               DOUBLE,
    lon               DOUBLE,
    wind_speed_10m    DOUBLE,
    wind_gusts_10m    DOUBLE,
    wind_direction_10m DOUBLE,
    precipitation     DOUBLE,
    rain              DOUBLE,
    snowfall          DOUBLE,
    visibility        DOUBLE,
    wave_height       DOUBLE,
    wind_wave_height  DOUBLE,
    swell_wave_height DOUBLE,
    is_storm          BOOLEAN
)
PARTITIONED BY (dt STRING)
STORED AS PARQUET
LOCATION '/lake/silver/weather_hourly';

CREATE EXTERNAL TABLE IF NOT EXISTS silver_dim_vessel (
    mmsi              BIGINT,
    name              STRING,
    imo               STRING,
    call_sign         STRING,
    ship_type         INT,
    ship_category     STRING,
    destination       STRING,
    draught           DOUBLE,
    updated_ts_ms     BIGINT
)
STORED AS PARQUET
LOCATION '/lake/silver/dim_vessel';

-- ============================================================================
-- GOLD LAYER (written by src/baltic_monitor/batch/gold_analytics.py)
-- ============================================================================

CREATE EXTERNAL TABLE IF NOT EXISTS gold_arrival_delay_weather (
    port_to_visit     STRING,
    dt                STRING,
    ship_category     STRING,
    wind_bucket       STRING,
    wave_bucket       STRING,
    precip_flag       BOOLEAN,
    low_vis_flag      BOOLEAN,
    arrivals_cnt      BIGINT,
    avg_delay_min     DOUBLE,
    median_delay_min  DOUBLE,
    p90_delay_min     DOUBLE,
    avg_wind_ms       DOUBLE,
    avg_gust_ms       DOUBLE,
    avg_wave_m        DOUBLE
)
STORED AS PARQUET
LOCATION '/lake/gold/arrival_delay_weather';

CREATE EXTERNAL TABLE IF NOT EXISTS gold_speed_vs_weather (
    ship_category     STRING,
    wind_bucket       STRING,
    wave_bucket       STRING,
    sample_cnt        BIGINT,
    vessel_cnt        BIGINT,
    avg_sog           DOUBLE,
    avg_sog_delta     DOUBLE,
    median_sog_delta  DOUBLE
)
STORED AS PARQUET
LOCATION '/lake/gold/speed_vs_weather';

CREATE EXTERNAL TABLE IF NOT EXISTS gold_traffic_storm (
    grid_lat          DOUBLE,
    grid_lon          DOUBLE,
    is_storm          BOOLEAN,
    hour_cnt          BIGINT,
    avg_vessels_hr    DOUBLE,
    avg_sog           DOUBLE
)
STORED AS PARQUET
LOCATION '/lake/gold/traffic_storm';

CREATE EXTERNAL TABLE IF NOT EXISTS gold_dark_events (
    mmsi              BIGINT,
    imo               STRING,
    vessel_name       STRING,
    ship_category     STRING,
    gap_start_ts_ms   BIGINT,
    gap_end_ts_ms     BIGINT,
    gap_minutes       DOUBLE,
    last_lat          DOUBLE,
    last_lon          DOUBLE,
    reappear_lat      DOUBLE,
    reappear_lon      DOUBLE,
    is_sanctioned     BOOLEAN,
    sanction_risk     STRING,
    dt                STRING
)
STORED AS PARQUET
LOCATION '/lake/gold/dark_events';

CREATE EXTERNAL TABLE IF NOT EXISTS gold_shadow_fleet_profile (
    is_sanctioned     BOOLEAN,
    vessel_cnt        BIGINT,
    dark_event_cnt    BIGINT,
    dark_events_per_vessel DOUBLE,
    avg_gap_minutes   DOUBLE
)
STORED AS PARQUET
LOCATION '/lake/gold/shadow_fleet_profile';

-- After Spark writes new partitions, run:
-- MSCK REPAIR TABLE baltic.silver_positions;
-- MSCK REPAIR TABLE baltic.silver_port_calls;
-- MSCK REPAIR TABLE baltic.silver_weather_hourly;
SHOW TABLES;
