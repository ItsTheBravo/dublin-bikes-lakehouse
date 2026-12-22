# Databricks notebook source
"""Task 03: build the Gold tables and save the answers to the question."""
from __future__ import annotations

import csv
import datetime as dt
import json
import os
import sys
import time
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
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

from dublin_bikes.transforms import (  # noqa: E402
    MAX_HOLD_MINUTES,
    PEAK_WINDOWS,
    build_gold_hourly_network_profile,
    build_gold_monthly_station_usability,
    build_gold_station_commuter_reliability,
)

GOLD_TABLES = {
    "gold_station_commuter_reliability": build_gold_station_commuter_reliability,
    "gold_hourly_network_profile": build_gold_hourly_network_profile,
    "gold_monthly_station_usability": build_gold_monthly_station_usability,
}
YORK_STREET_WEST = 51
# A stand reverses if it's empty at one peak and full at the other for at least this share of the time
REVERSAL_PCT = 10.0


def _without_the_dead_stand_guard(silver_df: DataFrame) -> DataFrame:
    """What the answer would be if a stand reporting no bikes and no docks counted as both empty and full."""
    on = F.col("is_installed")
    return (
        silver_df.withColumn("is_operational_stand", on)
        .withColumn("is_empty_for_renter", on & F.col("is_renting") & (F.col("num_bikes_available") == 0))
        .withColumn("is_full_for_returner", on & F.col("is_returning") & (F.col("num_docks_available") == 0))
    )


def run_gold_marts(
    spark: SparkSession,
    *,
    catalog: str = "workspace",
    schema: str = "dublin_bikes",
    volume_base: str = "/Volumes/workspace/dublin_bikes/raw_landing",
) -> dict[str, object]:
    t0 = time.perf_counter()
    silver_df = spark.table(f"{catalog}.{schema}.silver_station_status")
    for name, build in GOLD_TABLES.items():
        build(silver_df).write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
            f"{catalog}.{schema}.{name}"
        )
    spark.sql(f"DROP TABLE IF EXISTS {catalog}.{schema}.gold_monthly_station_sla")  # its old name

    saved = {name: spark.table(f"{catalog}.{schema}.{name}") for name in GOLD_TABLES}
    stands = saved["gold_station_commuter_reliability"].orderBy("commuter_period", "rank_most_empty").collect()
    rows = [r.asDict() for r in stands]

    def top(period: str, rank: str) -> list[dict[str, object]]:
        return sorted((r for r in rows if r["commuter_period"] == period), key=lambda r: r[rank])[:10]

    def share(period: str, part: str, whole: str) -> float:
        mine = [r for r in rows if r["commuter_period"] == period]
        return round(100.0 * sum(r[part] for r in mine) / sum(r[whole] for r in mine), 2)

    peaks = silver_df.filter(F.col("commuter_period").isin(*PEAK_WINDOWS))
    days = {r["commuter_period"]: r["n"] for r in peaks.groupBy("commuter_period").agg(F.countDistinct("report_date").alias("n")).collect()}

    by_stand: dict[tuple, dict[str, dict]] = {}
    for r in rows:
        by_stand.setdefault((r["station_id"], r["station_name"]), {})[r["commuter_period"]] = r
    reversals = []
    for (_, name), p in by_stand.items():
        am, pm = p.get("AM_PEAK"), p.get("PM_PEAK")
        if not am or not pm:
            continue
        for first, second in (("empty", "full"), ("full", "empty")):
            if am[f"pct_time_{first}"] >= REVERSAL_PCT and pm[f"pct_time_{second}"] >= REVERSAL_PCT:
                reversals.append(
                    {"station_name": name, "morning": first, "morning_pct": am[f"pct_time_{first}"], "evening": second, "evening_pct": pm[f"pct_time_{second}"]}
                )

    dead = [
        r.asDict()
        for r in silver_df.filter(
            F.col("is_installed") & (F.col("is_renting") | F.col("is_returning")) & ~F.col("is_operational_stand")
        )
        .groupBy("station_id", "station_name")
        .agg(F.count(F.lit(1)).alias("readings_with_no_bikes_and_no_docks"))
        .orderBy(F.col("readings_with_no_bikes_and_no_docks").desc())
        .limit(5)
        .collect()
    ]
    is_york_am = (F.col("station_id") == YORK_STREET_WEST) & (F.col("commuter_period") == "AM_PEAK")
    kept = ["pct_time_empty", "rank_most_empty", "pct_time_full", "rank_most_full"]
    unguarded = build_gold_station_commuter_reliability(_without_the_dead_stand_guard(silver_df))

    answers = {
        "generated_at_utc": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "method": {
            "peaks_minutes_after_midnight_irish_time": PEAK_WINDOWS,
            "a_reading_holds_until_the_next_for_at_most_minutes": MAX_HOLD_MINUTES,
            "reversal_means_at_least_pct_each_way": REVERSAL_PCT,
        },
        "tables": {name: int(df.count()) for name, df in saved.items()},
        "network": {
            p: {
                "working_days": days[p],
                "stands": sum(r["commuter_period"] == p for r in rows),
                "pct_of_peak_time_with_a_reading": round(
                    100.0
                    * sum(r["observed_minutes"] for r in rows if r["commuter_period"] == p)
                    / sum(r["working_days"] * (PEAK_WINDOWS[p][1] - PEAK_WINDOWS[p][0]) for r in rows if r["commuter_period"] == p),
                    2,
                ),
                "pct_time_empty": share(p, "empty_minutes", "renting_minutes"),
                "pct_time_full": share(p, "full_minutes", "returning_minutes"),
            }
            for p in PEAK_WINDOWS
        },
        "morning_most_empty": top("AM_PEAK", "rank_most_empty"),
        "morning_most_full": top("AM_PEAK", "rank_most_full"),
        "evening_most_empty": top("PM_PEAK", "rank_most_empty"),
        "evening_most_full": top("PM_PEAK", "rank_most_full"),
        "reversals": sorted(reversals, key=lambda r: -(r["morning_pct"] + r["evening_pct"])),
        "dead_stands": dead,
        "york_street_west_morning": {
            "without_the_guard": unguarded.filter(is_york_am).select(*kept).first().asDict(),
            "with_the_guard": saved["gold_station_commuter_reliability"].filter(is_york_am).select(*kept).first().asDict(),
        },
        "weekday_by_hour": [
            r.asDict()
            for r in saved["gold_hourly_network_profile"]
            .filter(F.col("day_category") == "WORKING_WEEKDAY")
            .orderBy("geo_zone", "dublin_hour")
            .collect()
        ],
        "elapsed_seconds": round(time.perf_counter() - t0, 2),
    }

    out_dir = Path(f"{volume_base}/_outputs")
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / "commuter_answers.json").write_text(json.dumps(answers, indent=2) + "\n", encoding="utf-8")
    with (out_dir / "gold_station_commuter_reliability.csv").open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=list(rows[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)

    print("Rows written:", answers["tables"], "| seconds:", answers["elapsed_seconds"])
    return answers


# COMMAND ----------

if __name__ == "__main__" or "spark" in globals():
    _spark = globals().get("spark") or SparkSession.builder.getOrCreate()
    _answers = run_gold_marts(_spark)

# COMMAND ----------

# The answer: the three worst stands at each peak, and how long the problem usually lasts
if "display" in globals():
    display(  # noqa: F821
        _spark.sql("""
            WITH problems AS (
                SELECT commuter_period, station_name, 'No bikes' AS problem, pct_time_empty AS pct_of_peak_time,
                       median_empty_spell_minutes AS usual_minutes, rank_most_empty AS place
                FROM workspace.dublin_bikes.gold_station_commuter_reliability
                UNION ALL
                SELECT commuter_period, station_name, 'No free docks', pct_time_full, median_full_spell_minutes, rank_most_full
                FROM workspace.dublin_bikes.gold_station_commuter_reliability
            )
            SELECT IF(commuter_period = 'AM_PEAK', 'Morning', 'Evening') AS peak, problem, place, station_name,
                   pct_of_peak_time, usual_minutes
            FROM problems WHERE place <= 3 ORDER BY commuter_period, problem, place
        """)
    )
