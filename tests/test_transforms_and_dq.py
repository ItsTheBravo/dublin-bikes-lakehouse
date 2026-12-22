"""Unit & edge-case tests for Dublin Bikes PySpark transformations and DQ engine (runs standalone without Databricks)."""
from __future__ import annotations

import datetime as dt

import pytest
from pyspark.sql import DataFrame, SparkSession

from dublin_bikes.benchmark import time_in_turns
from dublin_bikes.dq import DataQualityFailureError, require_schema
from dublin_bikes.schemas import RAW_STATION_STATUS_CSV_SCHEMA, RAW_STATIONS_REFERENCE_CSV_SCHEMA
from dublin_bikes.transforms import (
    build_gold_hourly_network_profile,
    build_gold_monthly_station_usability,
    build_gold_station_commuter_reliability,
    build_silver_station_status,
    hold_until_next_reading,
    prepare_bronze_station_status,
    prepare_bronze_stations,
)


def _make_stations_df(spark: SparkSession):
    rows = [
        ("1", "CLARENDON ROW", "Clarendon Row", "53.340927", "-6.262501"),
        ("42", "SMITHFIELD NORTH", "Smithfield North", "53.349562", "-6.278198"),
        ("92", "HEUSTON BRIDGE (NORTH)", "Heuston Bridge", "53.347802", "-6.292432"),
        ("100", "GRAND CANAL DOCK", "Grand Canal Dock", "53.342638", "-6.238695"),
    ]
    raw = spark.createDataFrame(rows, schema=RAW_STATIONS_REFERENCE_CSV_SCHEMA)
    return prepare_bronze_stations(raw)


def _status_row(
    ts_utc: str,
    station_id: str = "1",
    bikes: str = "10",
    docks: str = "21",
    cap: str = "31",
    inst: str = "true",
    rent: str = "true",
    ret: str = "true",
    name: str = "CLARENDON ROW",
    lat: str = "53.340927",
    lon: str = "-6.262501",
) -> tuple[str, ...]:
    return (
        "dublin_bikes",
        ts_utc,
        station_id,
        bikes,
        docks,
        inst,
        rent,
        ret,
        name,
        "",
        name.title(),
        lat,
        lon,
        "",
        cap,
    )


def _silver(spark: SparkSession, rows: list[tuple[str, ...]]) -> DataFrame:
    raw = spark.createDataFrame(rows, schema=RAW_STATION_STATUS_CSV_SCHEMA)
    bronze = prepare_bronze_station_status(raw, default_source_file="dublin-bikes_station_status_012026.csv.gz")
    return build_silver_station_status(spark, bronze, _make_stations_df(spark))[0]


def _every(minutes: int, start: str, end: str, **state: str) -> list[tuple[str, ...]]:
    """Readings from start up to but not including end, `minutes` apart."""
    t, stop, out = dt.datetime.fromisoformat(start), dt.datetime.fromisoformat(end), []
    while t < stop:
        out.append(_status_row(f"{t:%Y-%m-%d %H:%M:%S}", **state))
        t += dt.timedelta(minutes=minutes)
    return out


def _peaks(silver_df: DataFrame) -> dict[str, dict]:
    return {r["commuter_period"]: r.asDict() for r in build_gold_station_commuter_reliability(silver_df).collect()}


EMPTY, FINE = {"bikes": "0", "docks": "31"}, {"bikes": "10", "docks": "21"}


def test_timezone_localization_is_invariant_to_spark_session_timezone(spark: SparkSession) -> None:
    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    try:
        # Deliberately set a non-UTC / non-Dublin session timezone to prove session-TZ invariance
        spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
        stations_df = _make_stations_df(spark)
        raw_status = spark.createDataFrame(
            [
                # Summer IST (UTC+1): 07:05 UTC -> 08:05 Europe/Dublin (Tuesday -> AM_PEAK)
                _status_row("2025-07-01 07:05:00", station_id="1"),
                # Winter GMT (UTC+0): 07:05 UTC -> 07:05 Europe/Dublin (Thursday -> AM_PEAK)
                _status_row("2026-01-15 07:05:00", station_id="1"),
                # US spring-forward gap in America/Los_Angeles (2026-03-08 02:05:00 is nonexistent in LA, valid in Dublin GMT)
                _status_row("2026-03-08 02:05:00", station_id="1"),
                # Irish spring-forward Sunday 2026-03-29: 01:05 UTC -> 02:05 IST (Sunday -> WEEKEND_OR_HOLIDAY)
                _status_row("2026-03-29 01:05:00", station_id="1"),
            ],
            schema=RAW_STATION_STATUS_CSV_SCHEMA,
        )
        bronze_df = prepare_bronze_station_status(raw_status, default_source_file="dublin-bikes_station_status_072025.csv.gz")
        silver_df, quarantine_df, _, stats = build_silver_station_status(spark, bronze_df, stations_df)

        assert quarantine_df.count() == 0
        assert stats["silver_rows"] == 4
        rows = {r["dublin_local_ts_str"]: r for r in silver_df.collect()}
        assert "2025-07-01 08:05:00" in rows
        assert rows["2025-07-01 08:05:00"]["dublin_hour"] == 8
        assert rows["2025-07-01 08:05:00"]["commuter_period"] == "AM_PEAK"

        assert "2026-01-15 07:05:00" in rows
        assert rows["2026-01-15 07:05:00"]["dublin_hour"] == 7
        assert rows["2026-01-15 07:05:00"]["commuter_period"] == "AM_PEAK"

        # Proves dublin_local_ts_str does not implicitly convert through America/Los_Angeles DST gap
        assert "2026-03-08 02:05:00" in rows
        assert rows["2026-03-08 02:05:00"]["dublin_hour"] == 2

        assert "2026-03-29 02:05:00" in rows
        assert rows["2026-03-29 02:05:00"]["is_weekend"] is True
        assert rows["2026-03-29 02:05:00"]["commuter_period"] == "WEEKEND_OR_HOLIDAY"
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)


def test_commuter_peak_boundaries_and_irish_bank_holiday_exclusion(spark: SparkSession) -> None:
    stations_df = _make_stations_df(spark)
    # 2026-01-15 is a working Thursday in winter (GMT == UTC); 2026-06-01 is June Bank Holiday Monday (IST == UTC+1)
    raw_status = spark.createDataFrame(
        [
            _status_row("2026-01-15 06:55:00"),  # 06:55 GMT -> WEEKDAY_OFF_PEAK
            _status_row("2026-01-15 07:00:00"),  # 07:00 GMT -> AM_PEAK
            _status_row("2026-01-15 09:25:00"),  # 09:25 GMT -> AM_PEAK
            _status_row("2026-01-15 09:30:00"),  # 09:30 GMT -> WEEKDAY_OFF_PEAK
            _status_row("2026-01-15 16:25:00"),  # 16:25 GMT -> WEEKDAY_OFF_PEAK
            _status_row("2026-01-15 16:30:00"),  # 16:30 GMT -> PM_PEAK
            _status_row("2026-01-15 18:55:00"),  # 18:55 GMT -> PM_PEAK
            _status_row("2026-01-15 19:00:00"),  # 19:00 GMT -> WEEKDAY_OFF_PEAK
            _status_row("2026-06-01 07:30:00", bikes="0", docks="31"),  # 08:30 IST on June Bank Holiday -> WEEKEND_OR_HOLIDAY
        ],
        schema=RAW_STATION_STATUS_CSV_SCHEMA,
    )
    bronze_df = prepare_bronze_station_status(raw_status, default_source_file="test.csv.gz")
    silver_df, _, _, _ = build_silver_station_status(spark, bronze_df, stations_df)
    by_local = {r["dublin_local_ts_str"]: r for r in silver_df.collect()}

    assert by_local["2026-01-15 06:55:00"]["commuter_period"] == "WEEKDAY_OFF_PEAK"
    assert by_local["2026-01-15 07:00:00"]["commuter_period"] == "AM_PEAK"
    assert by_local["2026-01-15 09:25:00"]["commuter_period"] == "AM_PEAK"
    assert by_local["2026-01-15 09:30:00"]["commuter_period"] == "WEEKDAY_OFF_PEAK"
    assert by_local["2026-01-15 16:25:00"]["commuter_period"] == "WEEKDAY_OFF_PEAK"
    assert by_local["2026-01-15 16:30:00"]["commuter_period"] == "PM_PEAK"
    assert by_local["2026-01-15 18:55:00"]["commuter_period"] == "PM_PEAK"
    assert by_local["2026-01-15 19:00:00"]["commuter_period"] == "WEEKDAY_OFF_PEAK"
    assert by_local["2026-06-01 08:30:00"]["is_irish_bank_holiday"] is True
    assert by_local["2026-06-01 08:30:00"]["commuter_period"] == "WEEKEND_OR_HOLIDAY"

    # The bank holiday reading was empty, and must not count
    assert _peaks(silver_df)["AM_PEAK"]["empty_minutes"] == 0


def test_ansi_safe_quarantine_routing_and_reference_backfill(spark: SparkSession) -> None:
    stations_df = _make_stations_df(spark)
    # 5 bad rows + 1 clean row with blank name/GPS backfilled from stations_df (allow max_quarantine_rate=0.90 here)
    raw_status = spark.createDataFrame(
        [
            _status_row("2026-01-15 08:00:00", station_id="100", name="", lat="", lon="", bikes="5", docks="25", cap="30"),
            _status_row("2026-01-15 08:05:00", station_id="NOT_AN_INT"),
            _status_row("2026-01-15 08:10:00", bikes="-2"),
            _status_row("2026-01-15 08:15:00", cap="0", bikes="0", docks="0"),
            _status_row("2026-01-15 08:20:00", bikes="2000000000", docks="2000000000", cap="2100000000"),  # BIGINT overflow-safe addition > cap
            _status_row("2026-01-15 08:25:00", station_id="999", lat="0.0", lon="0.0"),
        ],
        schema=RAW_STATION_STATUS_CSV_SCHEMA,
    )
    bronze_df = prepare_bronze_station_status(raw_status, default_source_file="test.csv.gz")
    silver_df, quarantine_df, _, stats = build_silver_station_status(
        spark, bronze_df, stations_df, max_quarantine_rate=0.90
    )

    assert stats["silver_rows"] == 1
    assert stats["quarantined_rows"] == 5
    clean = silver_df.collect()[0]
    assert clean["station_name"] == "GRAND CANAL DOCK"
    assert clean["geo_zone"] == "Docklands & East CBD"

    q_reasons = {r["quarantine_reasons"][0] for r in quarantine_df.collect()}
    assert q_reasons == {
        "EXP_01_VALID_KEYS_AND_TIMESTAMP",
        "EXP_02_NON_NEGATIVE_AVAILABILITY",
        "EXP_03_POSITIVE_CAPACITY",
        "EXP_04_DOCK_CONSERVATION_BOUND",
        "EXP_05_DUBLIN_COORDINATE_BOUNDS",
    }


def test_circuit_breaker_halts_pipeline_when_quarantine_exceeds_threshold(spark: SparkSession) -> None:
    stations_df = _make_stations_df(spark)
    raw_status = spark.createDataFrame(
        [
            _status_row("2026-01-15 08:00:00"),
            _status_row("2026-01-15 08:05:00", bikes="25", docks="10", cap="31"),  # 50% quarantine > 1% default
        ],
        schema=RAW_STATION_STATUS_CSV_SCHEMA,
    )
    bronze_df = prepare_bronze_station_status(raw_status, default_source_file="test.csv.gz")
    with pytest.raises(DataQualityFailureError, match="EXP_07_QUARANTINE_RATE_CIRCUIT_BREAKER"):
        build_silver_station_status(spark, bronze_df, stations_df, max_quarantine_rate=0.01)


def test_duplicates_gaps_and_closures(spark: SparkSession) -> None:
    heuston = {"station_id": "92", "cap": "40", "lat": "53.347802", "lon": "-6.292432"}
    raw_status = spark.createDataFrame(
        [
            _status_row("2026-01-15 08:00:00", bikes="0", docks="40", **heuston),
            _status_row("2026-01-15 08:00:00", bikes="0", docks="40", **heuston),  # the same reading loaded twice
            _status_row("2026-01-15 08:05:00", bikes="0", docks="40", **heuston),  # then nothing for 40 minutes
            _status_row("2026-01-15 08:45:00", bikes="0", docks="40", **heuston),
            _status_row("2026-01-15 08:50:00", bikes="6", docks="34", **heuston),
            _status_row("2026-01-15 08:55:00", bikes="0", docks="40", rent="false", **heuston),  # not renting, so not "empty"
            _status_row("2026-01-15 17:00:00", bikes="40", docks="0", **heuston),
            _status_row("2026-01-15 17:05:00", bikes="40", docks="0", **heuston),
            _status_row("2026-01-15 17:10:00", bikes="35", docks="5", **heuston),
        ],
        schema=RAW_STATION_STATUS_CSV_SCHEMA,
    )
    bronze_df = prepare_bronze_station_status(raw_status, default_source_file="dublin-bikes_station_status_012026.csv.gz")
    silver_df, _, _, stats = build_silver_station_status(spark, bronze_df, _make_stations_df(spark))
    assert stats["duplicates_removed"] == 1
    assert stats["silver_rows"] == 8

    peaks = _peaks(silver_df)
    am = peaks["AM_PEAK"]
    # 08:05 holds for 15 minutes and no longer, so the rest of the 40-minute gap is unknown, not empty
    assert (am["observed_minutes"], am["renting_minutes"], am["empty_minutes"]) == (45.0, 30.0, 25.0)
    assert am["pct_time_empty"] == 83.33
    assert (am["readings"], am["pct_readings_empty"]) == (5, 75.0)
    assert (am["empty_spells"], am["max_empty_spell_minutes"], am["median_empty_spell_minutes"]) == (2, 20.0, 12.5)

    pm = peaks["PM_PEAK"]
    assert (pm["full_minutes"], pm["returning_minutes"], pm["pct_time_full"]) == (10.0, 15.0, 66.67)
    assert (pm["full_spells"], pm["max_full_spell_minutes"]) == (1, 10.0)

    # 08:55 holds until 09:10, so its minutes are split between two hours
    hours = {r["dublin_hour"]: r["observed_minutes"] for r in build_gold_hourly_network_profile(silver_df).collect()}
    assert hours == {8: 35.0, 9: 10.0, 17: 15.0}
    month = build_gold_monthly_station_usability(silver_df).collect()[0]
    assert (month["month"], month["observed_minutes"], month["pct_time_usable"]) == ("2026-01", 60.0, 16.67)


def test_a_stuck_station_that_reports_less_often_is_not_undercounted(spark: SparkSession) -> None:
    # Empty for the first hour with a reading every 10 minutes, then fine with one every 5
    rows = _every(10, "2026-01-15 07:00", "2026-01-15 08:00", **EMPTY) + _every(5, "2026-01-15 08:00", "2026-01-15 09:35", **FINE)
    am = _peaks(_silver(spark, rows))["AM_PEAK"]
    assert am["observed_minutes"] == 150.0
    assert am["pct_time_empty"] == 40.0
    assert am["pct_readings_empty"] == 25.0


def test_a_reading_just_before_the_peak_counts_from_when_the_peak_starts(spark: SparkSession) -> None:
    rows = [_status_row("2026-01-15 06:55:00", **EMPTY), _status_row("2026-01-15 07:05:00", **FINE)]
    am = _peaks(_silver(spark, rows))["AM_PEAK"]
    assert (am["empty_minutes"], am["observed_minutes"], am["readings"]) == (5.0, 10.0, 1)


def test_a_spell_is_followed_to_its_real_end(spark: SparkSession) -> None:
    rows = _every(10, "2026-01-15 06:00", "2026-01-15 11:00", **EMPTY) + [_status_row("2026-01-15 11:00:00", **FINE)]
    am = _peaks(_silver(spark, rows))["AM_PEAK"]
    assert am["pct_time_empty"] == 100.0
    assert (am["empty_spells"], am["median_empty_spell_minutes"]) == (1, 300.0)


def test_an_overnight_spell_counts_once_in_each_peak_it_touches(spark: SparkSession) -> None:
    rows = _every(15, "2026-01-15 18:00", "2026-01-16 08:00", **EMPTY) + [_status_row("2026-01-16 08:00:00", **FINE)]
    peaks = _peaks(_silver(spark, rows))
    for period in ("AM_PEAK", "PM_PEAK"):
        assert (peaks[period]["empty_spells"], peaks[period]["median_empty_spell_minutes"]) == (1, 840.0)


def test_the_autumn_clock_change_does_not_stretch_or_shrink_a_reading(spark: SparkSession) -> None:
    # 26 Oct 2025: 00:55 UTC is 01:55 in Dublin, and 01:05 UTC is 01:05 again
    rows = [_status_row("2025-10-26 00:55:00"), _status_row("2025-10-26 01:05:00"), _status_row("2025-10-26 01:15:00")]
    held = {r["dublin_local_ts_str"][11:16]: r["_hold"] for r in hold_until_next_reading(_silver(spark, rows)).collect()}
    assert held == {"01:55": 10.0, "01:05": 10.0, "01:15": 5.0}


def test_an_id_reused_for_a_different_stand_gives_two_rows(spark: SparkSession) -> None:
    rows = [_status_row("2026-01-15 08:00:00", name="OLD STAND"), _status_row("2026-01-16 08:00:00", name="NEW STAND")]
    found = build_gold_station_commuter_reliability(_silver(spark, rows)).collect()
    assert {(r["station_id"], r["station_name"]) for r in found} == {(1, "OLD STAND"), (1, "NEW STAND")}


def test_a_stand_with_no_bikes_and_no_docks_is_neither_empty_nor_full(spark: SparkSession) -> None:
    rows = [
        _status_row("2026-01-15 08:00:00", bikes="0", docks="0"),
        _status_row("2026-01-15 08:05:00", **EMPTY),
        _status_row("2026-01-15 08:10:00", bikes="15", docks="16"),
    ]
    am = _peaks(_silver(spark, rows))["AM_PEAK"]
    assert (am["observed_minutes"], am["dead_stand_minutes"], am["renting_minutes"]) == (15.0, 5.0, 10.0)
    assert (am["pct_time_empty"], am["pct_time_full"]) == (50.0, 0.0)


def test_silver_must_match_its_declared_schema(spark: SparkSession) -> None:
    with pytest.raises(DataQualityFailureError, match="declared schema"):
        require_schema(spark.createDataFrame([("1",)], "station_id string"), RAW_STATIONS_REFERENCE_CSV_SCHEMA)


def test_benchmark_takes_turns_and_rejects_different_answers() -> None:
    calls: list[str] = []

    def run(query: str) -> list[tuple]:
        calls.append(query)
        return [(1, 2)]

    timed = time_in_turns(run, {"a": "A", "b": "B", "c": "C"}, rounds=6)
    assert calls[:3] == ["A", "B", "C"]  # the untimed warm-up
    assert sorted(turn[0] for turn in timed["order"]) == ["a", "a", "b", "b", "c", "c"]
    assert all(len(t["seconds"]) == 6 for t in timed["timings"].values())
    with pytest.raises(RuntimeError, match="different results"):
        time_in_turns(lambda query: [(query,)], {"a": "A", "b": "B"}, rounds=2)
