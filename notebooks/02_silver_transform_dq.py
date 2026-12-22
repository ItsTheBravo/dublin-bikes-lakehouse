# Databricks notebook source
"""Task 02 — Silver Transformation, Quarantine Routing, Declarative DQ Expectations & Delta Liquid Clustering."""
from __future__ import annotations

import datetime as dt
import json
import os
import sys
import time
from pathlib import Path

from pyspark.sql import SparkSession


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

from dublin_bikes.dq import SILVER_DELTA_CHECK_CONSTRAINTS  # noqa: E402
from dublin_bikes.transforms import build_silver_station_status  # noqa: E402


def _apply_delta_check_constraints(spark: SparkSession, table_fqn: str, constraints: dict[str, str]) -> list[str]:
    applied: list[str] = []
    props = (
        spark.sql(f"SHOW TBLPROPERTIES {table_fqn}")
        .toPandas()
        .set_index("key")["value"]
        .to_dict()
    )
    for cname, expr in constraints.items():
        prop_key = f"delta.constraints.{cname}"
        if props.get(prop_key) != expr:
            if prop_key in props:
                spark.sql(f"ALTER TABLE {table_fqn} DROP CONSTRAINT {cname}")
            spark.sql(f"ALTER TABLE {table_fqn} ADD CONSTRAINT {cname} CHECK ({expr})")
        applied.append(cname)
    return applied


def run_silver_transform(
    spark: SparkSession,
    *,
    catalog: str = "workspace",
    schema: str = "dublin_bikes",
    volume_base: str = "/Volumes/workspace/dublin_bikes/raw_landing",
) -> dict[str, object]:
    t0 = time.perf_counter()
    bronze_status = spark.table(f"{catalog}.{schema}.bronze_station_status")
    bronze_stations = spark.table(f"{catalog}.{schema}.bronze_stations")

    silver_clean, quarantine_df, dq_summary_df, stats = build_silver_station_status(
        spark,
        bronze_status,
        bronze_stations,
    )

    silver_table = f"{catalog}.{schema}.silver_station_status"
    quarantine_table = f"{catalog}.{schema}.silver_quarantine_station_status"
    dq_table = f"{catalog}.{schema}.silver_dq_metrics"

    # Write Quarantine & DQ Metrics Delta tables
    quarantine_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(quarantine_table)
    dq_summary_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(dq_table)

    # Write Silver table with Unity Catalog Delta Liquid Clustering on (station_id, report_date)
    # Set 4 MiB targetFileSize so OPTIMIZE maintains ~16 clustered files (~64 MB total) and enables multi-file skipping
    silver_clean.createOrReplaceTempView("_tmp_silver_station_status_clean")
    spark.sql(
        f"""
        CREATE OR REPLACE TABLE {silver_table}
        USING DELTA
        CLUSTER BY (station_id, report_date)
        TBLPROPERTIES ('delta.targetFileSize' = '4194304')
        AS SELECT * FROM _tmp_silver_station_status_clean
        """
    )
    spark.sql(f"OPTIMIZE {silver_table}")

    applied_constraints = _apply_delta_check_constraints(spark, silver_table, SILVER_DELTA_CHECK_CONSTRAINTS)
    elapsed = round(time.perf_counter() - t0, 2)

    serializable_dq = []
    for rec in stats["dq_expectations"]:  # type: ignore[union-attr]
        item = dict(rec)
        if isinstance(item.get("run_ts_utc"), dt.datetime):
            item["run_ts_utc"] = item["run_ts_utc"].strftime("%Y-%m-%dT%H:%M:%SZ")
        serializable_dq.append(item)

    payload = {
        "generated_at_utc": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "silver_table": silver_table,
        "quarantine_table": quarantine_table,
        "dq_metrics_table": dq_table,
        "silver_rows": stats["silver_rows"],
        "quarantined_rows": stats["quarantined_rows"],
        "duplicates_removed": stats["duplicates_removed"],
        "delta_check_constraints_enforced": applied_constraints,
        "liquid_clustering_columns": ["station_id", "report_date"],
        "elapsed_seconds": elapsed,
        "expectations": serializable_dq,
    }
    out_dir = Path(f"{volume_base}/_outputs")
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "dq_audit_summary.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    print("SILVER COMPLETE:", json.dumps({k: v for k, v in payload.items() if k != "expectations"}))
    return payload


if __name__ == "__main__" or "spark" in globals():
    _spark = globals().get("spark") or SparkSession.builder.getOrCreate()
    run_silver_transform(_spark)
