"""Explicit PySpark StructType schemas for Dublin Bikes Bronze, Silver, Quarantine, and Gold Delta tables."""
from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

RAW_STATION_STATUS_CSV_SCHEMA = StructType(
    [
        StructField("system_id", StringType(), True),
        StructField("last_reported", StringType(), True),
        StructField("station_id", StringType(), True),
        StructField("num_bikes_available", StringType(), True),
        StructField("num_docks_available", StringType(), True),
        StructField("is_installed", StringType(), True),
        StructField("is_renting", StringType(), True),
        StructField("is_returning", StringType(), True),
        StructField("name", StringType(), True),
        StructField("short_name", StringType(), True),
        StructField("address", StringType(), True),
        StructField("lat", StringType(), True),
        StructField("lon", StringType(), True),
        StructField("region_id", StringType(), True),
        StructField("capacity", StringType(), True),
    ]
)

RAW_STATIONS_REFERENCE_CSV_SCHEMA = StructType(
    [
        StructField("Number", StringType(), True),
        StructField("Name", StringType(), True),
        StructField("Address", StringType(), True),
        StructField("Latitude", StringType(), True),
        StructField("Longitude", StringType(), True),
    ]
)

SILVER_STATION_STATUS_SCHEMA = StructType(
    [
        StructField("station_id", IntegerType(), False),
        StructField("station_name", StringType(), False),
        StructField("address", StringType(), True),
        StructField("latitude", DoubleType(), False),
        StructField("longitude", DoubleType(), False),
        StructField("geo_zone", StringType(), False),
        StructField("reported_ts_utc", TimestampType(), False),
        StructField("dublin_local_ts_str", StringType(), False),
        StructField("report_date", DateType(), False),
        StructField("source_month", StringType(), False),
        StructField("dublin_hour", IntegerType(), False),
        StructField("dublin_minute", IntegerType(), False),
        StructField("day_of_week_iso", IntegerType(), False),
        StructField("is_weekend", BooleanType(), False),
        StructField("is_irish_bank_holiday", BooleanType(), False),
        StructField("commuter_period", StringType(), False),
        StructField("capacity", IntegerType(), False),
        StructField("num_bikes_available", IntegerType(), False),
        StructField("num_docks_available", IntegerType(), False),
        StructField("occupancy_ratio", DoubleType(), False),
        StructField("is_installed", BooleanType(), False),
        StructField("is_renting", BooleanType(), False),
        StructField("is_returning", BooleanType(), False),
        StructField("is_operational_stand", BooleanType(), False),
        StructField("is_empty_for_renter", BooleanType(), False),
        StructField("is_full_for_returner", BooleanType(), False),
    ]
)

DQ_EXPECTATION_SUMMARY_SCHEMA = StructType(
    [
        StructField("run_ts_utc", TimestampType(), False),
        StructField("expectation_id", StringType(), False),
        StructField("layer", StringType(), False),
        StructField("severity", StringType(), False),
        StructField("rule_description", StringType(), False),
        StructField("evaluated_rows", LongType(), False),
        StructField("failed_rows", LongType(), False),
        StructField("pass_rate", DoubleType(), False),
        StructField("passed", BooleanType(), False),
    ]
)
