# Databricks notebook source
"""Task 04: time one question against the raw CSV files, the same raw text in Delta, and two prepared Delta layouts."""
from __future__ import annotations

import datetime as dt
import json
import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

RAW_CSV_DDL_SCHEMA = (
    "system_id STRING, last_reported STRING, station_id STRING, "
    "num_bikes_available STRING, num_docks_available STRING, "
    "is_installed STRING, is_renting STRING, is_returning STRING, "
    "name STRING, short_name STRING, address STRING, "
    "lat STRING, lon STRING, region_id STRING, capacity STRING"
)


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

from dublin_bikes.benchmark import (  # noqa: E402
    FIRST_DAY,
    LAST_DAY,
    QUESTION,
    STATION_IDS,
    build_benchmark_query,
    time_in_turns,
)


def _layout(spark: SparkSession, table_fqn: str) -> dict[str, object]:
    row = spark.sql(f"DESCRIBE DETAIL {table_fqn}").first().asDict()
    return {"files": int(row["numFiles"]), "bytes": int(row["sizeInBytes"])}


def _csv_files(volume_base: str) -> str:
    """Only the six monthly files the question needs."""
    return f"""read_files(
                '{volume_base}/station_status/*_{{01,02,03,04,05,06}}2026.csv.gz',
                format => 'csv',
                header => true,
                schema => '{RAW_CSV_DDL_SCHEMA}'
            )"""


def _query_on_raw_text(source: str) -> str:
    """The same question asked of unprepared text, so types and Irish time are worked out as it runs."""
    stations = ", ".join(str(x) for x in STATION_IDS)
    return f"""
        WITH parsed AS (
            SELECT
                try_cast(trim(station_id) AS INT) AS station_id,
                upper(trim(name)) AS station_name,
                convert_timezone('UTC', 'Europe/Dublin', try_cast(trim(last_reported) AS TIMESTAMP_NTZ)) AS dub_ntz,
                try_cast(trim(num_bikes_available) AS INT) AS bikes,
                try_cast(trim(num_docks_available) AS INT) AS docks,
                try_cast(trim(capacity) AS INT) AS cap,
                try_cast(trim(lat) AS DOUBLE) AS lat,
                try_cast(trim(lon) AS DOUBLE) AS lon,
                lower(trim(is_installed)) = 'true' AS is_inst,
                lower(trim(is_renting)) = 'true' AS is_rent,
                lower(trim(is_returning)) = 'true' AS is_ret
            FROM {source}
        ),
        enriched AS (
            SELECT
                station_id,
                station_name,
                to_date(dub_ntz) AS report_date,
                extract(DAYOFWEEK_ISO FROM dub_ntz) AS dow_iso,
                hour(dub_ntz) * 60 + minute(dub_ntz) AS mins,
                bikes,
                docks,
                ROUND(bikes / CAST(cap AS DOUBLE), 6) AS occupancy_ratio,
                (is_inst AND (CAST(bikes AS BIGINT) + CAST(docks AS BIGINT)) > 0 AND is_rent AND bikes = 0) AS is_empty_for_renter,
                (is_inst AND (CAST(bikes AS BIGINT) + CAST(docks AS BIGINT)) > 0 AND is_ret AND docks = 0) AS is_full_for_returner
            FROM parsed
            WHERE station_id IN ({stations})
              AND dub_ntz IS NOT NULL
              AND bikes >= 0 AND docks >= 0 AND cap > 0
              AND bikes <= cap AND docks <= cap
              AND (CAST(bikes AS BIGINT) + CAST(docks AS BIGINT)) <= CAST(cap AS BIGINT)
              AND lat BETWEEN 53.25 AND 53.45 AND lon BETWEEN -6.40 AND -6.15
        )
        SELECT
            station_id,
            MAX(station_name) AS station_name,
            CASE
                WHEN mins >= 420 AND mins < 570 THEN 'AM_PEAK'
                ELSE 'PM_PEAK'
            END AS commuter_period,
            COUNT(*) AS peak_obs,
            SUM(CASE WHEN is_empty_for_renter THEN 1 ELSE 0 END) AS empty_obs,
            SUM(CASE WHEN is_full_for_returner THEN 1 ELSE 0 END) AS full_obs,
            ROUND(AVG(occupancy_ratio) * 100.0, 2) AS avg_occ_pct
        FROM enriched
        WHERE report_date BETWEEN DATE '{FIRST_DAY}' AND DATE '{LAST_DAY}'
          AND dow_iso BETWEEN 1 AND 5
          AND date_format(report_date, 'yyyy-MM-dd') NOT IN ('2026-01-01','2026-02-02','2026-03-17','2026-04-06','2026-05-04','2026-06-01')
          AND ((mins >= 420 AND mins < 570) OR (mins >= 990 AND mins < 1140))
        GROUP BY station_id, CASE WHEN mins >= 420 AND mins < 570 THEN 'AM_PEAK' ELSE 'PM_PEAK' END
        ORDER BY station_id, commuter_period
    """


def run_performance_benchmark(
    spark: SparkSession,
    *,
    catalog: str = "workspace",
    schema: str = "dublin_bikes",
    volume_base: str = "/Volumes/workspace/dublin_bikes/raw_landing",
) -> dict[str, object]:
    clustered = f"{catalog}.{schema}.silver_station_status"
    partitioned = f"{catalog}.{schema}.silver_station_status_partitioned_bench"
    (
        spark.table(clustered)
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("source_month")
        .saveAsTable(partitioned)
    )
    bronze = f"{catalog}.{schema}.bronze_station_status"
    layouts = {
        "bronze_delta_raw_text": _layout(spark, bronze),
        "silver_delta_by_month": _layout(spark, partitioned),
        "silver_delta_liquid_clustered": _layout(spark, clustered),
    }
    manifest = json.loads(Path(f"{volume_base}/_ingest_manifest.json").read_text(encoding="utf-8"))
    six = [m for m in manifest["monthly_files"] if m["source_month"].startswith("2026-")]
    layouts["gzipped_csv"] = {"files": len(six), "bytes": sum(int(m["gz_bytes"]) for m in six)}

    timed = time_in_turns(
        lambda query: [tuple(r) for r in spark.sql(query).collect()],
        {
            "gzipped_csv": _query_on_raw_text(_csv_files(volume_base)),
            "bronze_delta_raw_text": _query_on_raw_text(
                f"(SELECT * FROM {bronze} WHERE source_month BETWEEN '2026-01' AND '2026-06')"
            ),
            "silver_delta_by_month": build_benchmark_query(partitioned),
            "silver_delta_liquid_clustered": build_benchmark_query(clustered),
        },
        rounds=8,
    )
    spark.sql(f"DROP TABLE IF EXISTS {partitioned}")

    medians = {name: t["median_seconds"] for name, t in timed["timings"].items()}
    report = {
        "generated_at_utc": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "question": QUESTION,
        "result_rows": timed["rows"],
        "result_columns": timed["columns"],
        "rounds": timed["rounds"],
        "order": timed["order"],
        "layouts": {name: {**layouts[name], **timed["timings"][name]} for name in timed["timings"]},
        "times_faster_than_csv": {
            name: round(medians["gzipped_csv"] / medians[name], 1) for name in medians if name != "gzipped_csv"
        },
    }
    out_dir = Path(f"{volume_base}/_outputs")
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "benchmark_results.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    for name, layout in report["layouts"].items():
        print(f"{name:<28} median {layout['median_seconds']:.2f}s  ({layout['min_seconds']:.2f} to {layout['max_seconds']:.2f}, {layout['files']} files)")
    return report


if __name__ == "__main__" or "spark" in globals():
    _spark = globals().get("spark") or SparkSession.builder.getOrCreate()
    run_performance_benchmark(_spark)
