# Databricks notebook source
"""Task 01 — Bronze Ingestion: Checksummed Smart Dublin CSV.GZ Volume -> Unity Catalog Bronze Delta Tables."""
from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def _bootstrap_src_path() -> None:
    candidates: list[Path] = []
    if "dbutils" in globals():
        try:
            ws_src = globals()["dbutils"].widgets.get("src_workspace_dir")
            if ws_src:
                candidates.append(Path(ws_src))
        except Exception:
            pass
    if "__file__" in globals():
        candidates.append(Path(__file__).resolve().parent.parent / "src")
    candidates.append(Path(os.getcwd()).resolve().parent / "src")
    for c in candidates:
        if c.exists() and str(c) not in sys.path:
            sys.path.insert(0, str(c))
            return


_bootstrap_src_path()

from dublin_bikes.schemas import RAW_STATION_STATUS_CSV_SCHEMA, RAW_STATIONS_REFERENCE_CSV_SCHEMA  # noqa: E402
from dublin_bikes.transforms import prepare_bronze_station_status, prepare_bronze_stations  # noqa: E402


def run_bronze_ingest(
    spark: SparkSession,
    *,
    catalog: str = "workspace",
    schema: str = "dublin_bikes",
    volume_base: str = "/Volumes/workspace/dublin_bikes/raw_landing",
) -> dict[str, object]:
    t0 = time.perf_counter()
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

    stations_raw = (
        spark.read.schema(RAW_STATIONS_REFERENCE_CSV_SCHEMA)
        .option("header", "true")
        .csv(f"{volume_base}/reference/dublin.csv.gz")
    )
    bronze_stations = prepare_bronze_stations(stations_raw, source_file_label="dublin.csv.gz")
    stations_table = f"{catalog}.{schema}.bronze_stations"
    bronze_stations.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(stations_table)

    status_raw = (
        spark.read.schema(RAW_STATION_STATUS_CSV_SCHEMA)
        .option("header", "true")
        .csv(f"{volume_base}/station_status/*.csv.gz")
        .select("*", F.col("_metadata.file_name").alias("_source_file"))
    )
    bronze_status = prepare_bronze_station_status(status_raw)
    status_table = f"{catalog}.{schema}.bronze_station_status"

    # Partition Bronze by source_month so single-month backfills can use idempotent replaceWhere
    (
        bronze_status.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("source_month")
        .saveAsTable(status_table)
    )

    stations_cnt = int(spark.table(stations_table).count())
    status_cnt = int(spark.table(status_table).count())
    months_cnt = int(spark.table(status_table).select("source_month").distinct().count())
    elapsed = round(time.perf_counter() - t0, 2)

    summary = {
        "stations_table": stations_table,
        "stations_rows": stations_cnt,
        "status_table": status_table,
        "status_rows": status_cnt,
        "distinct_months": months_cnt,
        "elapsed_seconds": elapsed,
    }
    out_dir = Path(f"{volume_base}/_outputs")
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "bronze_summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print("BRONZE COMPLETE:", json.dumps(summary))
    return summary


if __name__ == "__main__" or "spark" in globals():
    _spark = globals().get("spark") or SparkSession.builder.getOrCreate()
    run_bronze_ingest(_spark)
