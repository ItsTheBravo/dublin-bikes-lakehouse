"""Declarative PySpark Data Quality Expectations engine with row-level quarantine routing and critical assertions."""
from __future__ import annotations

import datetime as dt
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from dublin_bikes.schemas import DQ_EXPECTATION_SUMMARY_SCHEMA


class DataQualityFailureError(RuntimeError):
    """Raised when a CRITICAL table-level Data Quality Expectation fails."""


def require_schema(df: DataFrame, expected: StructType) -> None:
    """Stop the run if a table's columns or types aren't the declared ones, in the declared order."""
    got = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
    want = [(f.name, f.dataType.simpleString()) for f in expected.fields]
    if got != want:
        raise DataQualityFailureError(f"Silver doesn't match its declared schema: {sorted(set(got) ^ set(want)) or 'column order'}")


@dataclass(frozen=True)
class RowExpectation:
    expectation_id: str
    rule_description: str
    valid_condition: Column


def build_row_quarantine_expectations() -> tuple[RowExpectation, ...]:
    """Construct row-level quarantine Column expressions lazily once a SparkSession is active."""
    return (
        RowExpectation(
            expectation_id="EXP_01_VALID_KEYS_AND_TIMESTAMP",
            rule_description="station_id > 0 and reported_ts_utc parsed cleanly as a non-null UTC instant",
            valid_condition=(
                F.col("station_id").isNotNull()
                & (F.col("station_id") > 0)
                & F.col("reported_ts_utc").isNotNull()
            ),
        ),
        RowExpectation(
            expectation_id="EXP_02_NON_NEGATIVE_AVAILABILITY",
            rule_description="num_bikes_available >= 0 and num_docks_available >= 0",
            valid_condition=(
                F.col("num_bikes_available").isNotNull()
                & (F.col("num_bikes_available") >= 0)
                & F.col("num_docks_available").isNotNull()
                & (F.col("num_docks_available") >= 0)
            ),
        ),
        RowExpectation(
            expectation_id="EXP_03_POSITIVE_CAPACITY",
            rule_description="station physical dock capacity > 0",
            valid_condition=F.col("capacity").isNotNull() & (F.col("capacity") > 0),
        ),
        RowExpectation(
            expectation_id="EXP_04_DOCK_CONSERVATION_BOUND",
            rule_description="available bikes <= capacity, available docks <= capacity, and bikes + docks <= capacity",
            valid_condition=(
                F.col("num_bikes_available").isNotNull()
                & F.col("num_docks_available").isNotNull()
                & F.col("capacity").isNotNull()
                & (F.col("num_bikes_available") <= F.col("capacity"))
                & (F.col("num_docks_available") <= F.col("capacity"))
                & (
                    (F.col("num_bikes_available").cast("bigint") + F.col("num_docks_available").cast("bigint"))
                    <= F.col("capacity").cast("bigint")
                )
            ),
        ),
        RowExpectation(
            expectation_id="EXP_05_DUBLIN_COORDINATE_BOUNDS",
            rule_description="station GPS coordinates fall within Greater Dublin bounding box (53.25..53.45, -6.40..-6.15)",
            valid_condition=(
                F.col("latitude").isNotNull()
                & F.col("longitude").isNotNull()
                & F.col("latitude").between(53.25, 53.45)
                & F.col("longitude").between(-6.40, -6.15)
            ),
        ),
    )


def evaluate_and_quarantine_silver(
    spark: SparkSession,
    candidate_df: DataFrame,
    *,
    deduped_clean_df: DataFrame,
    duplicate_rows_removed: int,
    max_quarantine_rate: float = 0.01,
) -> tuple[DataFrame, DataFrame, DataFrame, list[dict[str, object]]]:
    """
    Evaluate all row-level quarantine rules in a single aggregated pass plus table-level CRITICAL gates.

    Returns:
      (valid_candidates_df, quarantine_df, dq_summary_df, dq_records_list)
    """
    row_expectations = build_row_quarantine_expectations()
    reason_exprs = [
        F.when(~ F.coalesce(exp.valid_condition, F.lit(False)), F.lit(exp.expectation_id))
        for exp in row_expectations
    ]
    tagged_df = candidate_df.withColumn("quarantine_reasons", F.array_compact(F.array(*reason_exprs)))

    # Single-pass aggregation across all row expectations
    agg_exprs: list[Column] = [
        F.count(F.lit(1)).alias("total_rows"),
        F.coalesce(F.sum(F.when(F.size(F.col("quarantine_reasons")) > 0, 1).otherwise(0)), F.lit(0)).alias(
            "quarantined_rows"
        ),
    ]
    for exp in row_expectations:
        agg_exprs.append(
            F.coalesce(
                F.sum(F.when(~F.coalesce(exp.valid_condition, F.lit(False)), 1).otherwise(0)),
                F.lit(0),
            ).alias(f"fail_{exp.expectation_id}")
        )

    metrics_row = tagged_df.agg(*agg_exprs).collect()[0].asDict()
    total_rows = int(metrics_row["total_rows"] or 0)
    quarantined_rows = int(metrics_row["quarantined_rows"] or 0)

    # Verify grain uniqueness on deduplicated Silver output
    post_counts = deduped_clean_df.agg(
        F.count(F.lit(1)).alias("silver_rows"),
        F.countDistinct("station_id", "reported_ts_utc").alias("distinct_keys"),
    ).collect()[0]
    silver_rows = int(post_counts["silver_rows"] or 0)
    distinct_keys = int(post_counts["distinct_keys"] or 0)
    remaining_dups = silver_rows - distinct_keys

    run_ts = dt.datetime.now(dt.UTC).replace(microsecond=0)
    dq_records: list[dict[str, object]] = []

    for exp in row_expectations:
        failed = int(metrics_row[f"fail_{exp.expectation_id}"] or 0)
        pass_rate = 1.0 if total_rows == 0 else round((total_rows - failed) / total_rows, 8)
        dq_records.append(
            {
                "run_ts_utc": run_ts,
                "expectation_id": exp.expectation_id,
                "layer": "SILVER",
                "severity": "QUARANTINE",
                "rule_description": exp.rule_description,
                "evaluated_rows": total_rows,
                "failed_rows": failed,
                "pass_rate": pass_rate,
                "passed": True,  # Row-level violations are cleanly isolated into silver_quarantine_station_status
            }
        )

    # EXP_06: CRITICAL post-dedup primary key uniqueness
    dq_records.append(
        {
            "run_ts_utc": run_ts,
            "expectation_id": "EXP_06_UNIQUE_STATION_TIMESTAMP_GRAIN",
            "layer": "SILVER",
            "severity": "CRITICAL",
            "rule_description": f"(station_id, reported_ts_utc) unique in Silver ({duplicate_rows_removed:,} upstream duplicates removed)",
            "evaluated_rows": silver_rows,
            "failed_rows": remaining_dups,
            "pass_rate": 1.0 if silver_rows == 0 else round((silver_rows - remaining_dups) / silver_rows, 8),
            "passed": remaining_dups == 0 and silver_rows > 0,
        }
    )

    # EXP_07: CRITICAL quarantine volume circuit-breaker (< 1.0% of raw rows)
    q_rate = 0.0 if total_rows == 0 else (quarantined_rows / total_rows)
    q_passed = total_rows > 0 and q_rate <= max_quarantine_rate
    dq_records.append(
        {
            "run_ts_utc": run_ts,
            "expectation_id": "EXP_07_QUARANTINE_RATE_CIRCUIT_BREAKER",
            "layer": "SILVER",
            "severity": "CRITICAL",
            "rule_description": f"Total quarantined row share ({q_rate:.4%}) must stay <= {max_quarantine_rate:.2%} and total_rows > 0",
            "evaluated_rows": total_rows,
            "failed_rows": quarantined_rows,
            "pass_rate": 0.0 if total_rows == 0 else round(1.0 - q_rate, 8),
            "passed": q_passed,
        }
    )

    critical_failures = [r["expectation_id"] for r in dq_records if r["severity"] == "CRITICAL" and not r["passed"]]
    if critical_failures:
        raise DataQualityFailureError(
            f"CRITICAL Data Quality Expectation(s) failed: {', '.join(str(x) for x in critical_failures)}"
        )

    valid_df = tagged_df.filter(F.size(F.col("quarantine_reasons")) == 0).drop("quarantine_reasons")
    quarantine_df = tagged_df.filter(F.size(F.col("quarantine_reasons")) > 0).withColumn(
        "_quarantined_at_utc", F.current_timestamp()
    )
    dq_summary_df = spark.createDataFrame(dq_records, schema=DQ_EXPECTATION_SUMMARY_SCHEMA)
    return valid_df, quarantine_df, dq_summary_df, dq_records


SILVER_DELTA_CHECK_CONSTRAINTS: dict[str, str] = {
    "chk_station_id_positive": "station_id > 0",
    "chk_capacity_positive": "capacity > 0",
    "chk_non_negative_counts": "num_bikes_available >= 0 AND num_docks_available >= 0",
    "chk_dock_conservation": "CAST(num_bikes_available AS BIGINT) + CAST(num_docks_available AS BIGINT) <= CAST(capacity AS BIGINT)",
    "chk_dublin_hour_range": "dublin_hour BETWEEN 0 AND 23",
}
