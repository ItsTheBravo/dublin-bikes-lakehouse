"""Pure, session-timezone-invariant PySpark transformations for Dublin Bikes Bronze -> Silver -> Gold."""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dublin_bikes.catalog_manifest import IRISH_PUBLIC_HOLIDAYS_2025_2026
from dublin_bikes.dq import evaluate_and_quarantine_silver, require_schema
from dublin_bikes.schemas import SILVER_STATION_STATUS_SCHEMA

# Minutes after midnight, Irish time. A peak runs up to, but doesn't include, its end.
PEAK_WINDOWS: dict[str, tuple[int, int]] = {"AM_PEAK": (7 * 60, 9 * 60 + 30), "PM_PEAK": (16 * 60 + 30, 19 * 60)}
# 99.96% of readings are followed by another within 15 minutes
MAX_HOLD_MINUTES = 15.0
MINUTES_PER_DAY = 1440


def _parse_bool_col(col_name: str) -> Column:
    norm = F.lower(F.trim(F.col(col_name)))
    return F.when(norm.isin("true", "1", "t", "yes"), F.lit(True)).when(
        norm.isin("false", "0", "f", "no"), F.lit(False)
    )


def assign_dublin_geo_zone(lat_col: Column, lon_col: Column) -> Column:
    """Classify Dublin Bikes stations into 4 interpretable commuter zones around the Liffey & Docklands."""
    return (
        F.when(lon_col >= F.lit(-6.248), F.lit("Docklands & East CBD"))
        .when(lon_col <= F.lit(-6.272), F.lit("West & Heuston Corridor"))
        .when(lat_col < F.lit(53.3468), F.lit("South Core CBD"))
        .otherwise(F.lit("North Core CBD"))
    )


def prepare_bronze_stations(raw_stations_df: DataFrame, source_file_label: str = "dublin.csv.gz") -> DataFrame:
    return (
        raw_stations_df.select(
            F.trim(F.col("Number")).alias("Number"),
            F.trim(F.col("Name")).alias("Name"),
            F.trim(F.col("Address")).alias("Address"),
            F.trim(F.col("Latitude")).alias("Latitude"),
            F.trim(F.col("Longitude")).alias("Longitude"),
        )
        .withColumn("_source_file", F.lit(source_file_label))
        .withColumn("_ingested_at_utc", F.current_timestamp())
    )


def prepare_bronze_station_status(raw_status_df: DataFrame, default_source_file: str | None = None) -> DataFrame:
    df = raw_status_df
    if "_source_file" not in df.columns:
        if default_source_file is not None:
            df = df.withColumn("_source_file", F.lit(default_source_file))
        else:
            df = df.withColumn("_source_file", F.col("_metadata.file_name"))

    # Extract MMYYYY -> YYYY-MM from filename like dublin-bikes_station_status_072025.csv.gz, else fallback to last_reported[:7]
    mm = F.regexp_extract(F.col("_source_file"), r"_(\d{2})(\d{4})\.csv", 1)
    yyyy = F.regexp_extract(F.col("_source_file"), r"_(\d{2})(\d{4})\.csv", 2)
    derived_month = F.when(
        (F.length(yyyy) == 4) & (F.length(mm) == 2), F.concat(yyyy, F.lit("-"), mm)
    ).otherwise(F.substring(F.trim(F.col("last_reported")), 1, 7))

    if "source_month" not in df.columns:
        df = df.withColumn("source_month", derived_month)
    return df.withColumn("_ingested_at_utc", F.current_timestamp())


def stage_silver_candidates(
    bronze_status_df: DataFrame,
    bronze_stations_df: DataFrame,
    *,
    bank_holidays: tuple[str, ...] = IRISH_PUBLIC_HOLIDAYS_2025_2026,
) -> DataFrame:
    """
    Parse ANSI-safe types, broadcast-join station reference metadata, and localize UTC -> Europe/Dublin
    without depending on spark.sql.session.timeZone.
    """
    dim_stations = (
        bronze_stations_df.select(
            F.expr("try_cast(trim(Number) as int)").alias("ref_station_id"),
            F.upper(F.trim(F.col("Name"))).alias("ref_station_name"),
            F.trim(F.col("Address")).alias("ref_address"),
            F.expr("try_cast(trim(Latitude) as double)").alias("ref_latitude"),
            F.expr("try_cast(trim(Longitude) as double)").alias("ref_longitude"),
        )
        .filter(F.col("ref_station_id").isNotNull())
        .dropDuplicates(["ref_station_id"])
    )

    parsed = bronze_status_df.select(
        F.expr("try_cast(trim(station_id) as int)").alias("station_id"),
        F.trim(F.col("last_reported")).alias("raw_last_reported"),
        # Session-timezone-invariant UTC instant & Europe/Dublin local wall-clock conversion
        F.expr(
            "try_to_timestamp(concat(trim(last_reported), 'Z'), 'yyyy-MM-dd HH:mm:ssX')"
        ).alias("reported_ts_utc"),
        F.expr(
            "convert_timezone('UTC', 'Europe/Dublin', try_cast(trim(last_reported) AS TIMESTAMP_NTZ))"
        ).alias("dublin_local_ntz"),
        F.expr("try_cast(trim(num_bikes_available) as int)").alias("num_bikes_available"),
        F.expr("try_cast(trim(num_docks_available) as int)").alias("num_docks_available"),
        F.expr("try_cast(trim(capacity) as int)").alias("capacity"),
        _parse_bool_col("is_installed").alias("raw_is_installed"),
        _parse_bool_col("is_renting").alias("raw_is_renting"),
        _parse_bool_col("is_returning").alias("raw_is_returning"),
        F.upper(F.trim(F.col("name"))).alias("raw_name"),
        F.trim(F.col("address")).alias("raw_address"),
        F.expr("try_cast(trim(lat) as double)").alias("raw_lat"),
        F.expr("try_cast(trim(lon) as double)").alias("raw_lon"),
        F.col("source_month"),
        F.col("_source_file"),
        F.col("_ingested_at_utc"),
    )

    joined = parsed.join(F.broadcast(dim_stations), parsed["station_id"] == dim_stations["ref_station_id"], "left")

    station_name = F.coalesce(
        F.when(F.length(F.col("raw_name")) > 0, F.col("raw_name")),
        F.col("ref_station_name"),
        F.concat(F.lit("STATION "), F.col("station_id").cast("string")),
    )
    address = F.coalesce(
        F.when(F.length(F.col("raw_address")) > 0, F.col("raw_address")),
        F.col("ref_address"),
    )
    latitude = F.coalesce(F.col("raw_lat"), F.col("ref_latitude"))
    longitude = F.coalesce(F.col("raw_lon"), F.col("ref_longitude"))

    report_date = F.to_date(F.col("dublin_local_ntz"))
    dublin_hour = F.hour(F.col("dublin_local_ntz"))
    dublin_minute = F.minute(F.col("dublin_local_ntz"))
    day_of_week_iso = F.expr("extract(DAYOFWEEK_ISO FROM dublin_local_ntz)").cast("int")
    is_weekend = day_of_week_iso >= 6
    holiday_strs = list(bank_holidays)
    is_holiday = F.date_format(report_date, "yyyy-MM-dd").isin(holiday_strs) if holiday_strs else F.lit(False)

    mins_of_day = dublin_hour * 60 + dublin_minute
    (am_start, am_end), (pm_start, pm_end) = PEAK_WINDOWS["AM_PEAK"], PEAK_WINDOWS["PM_PEAK"]
    commuter_period = (
        F.when(is_weekend | is_holiday, F.lit("WEEKEND_OR_HOLIDAY"))
        .when((mins_of_day >= am_start) & (mins_of_day < am_end), F.lit("AM_PEAK"))
        .when((mins_of_day >= pm_start) & (mins_of_day < pm_end), F.lit("PM_PEAK"))
        .otherwise(F.lit("WEEKDAY_OFF_PEAK"))
    )

    is_installed = F.coalesce(F.col("raw_is_installed"), F.lit(False))
    is_renting = F.coalesce(F.col("raw_is_renting"), F.lit(False))
    is_returning = F.coalesce(F.col("raw_is_returning"), F.lit(False))
    # Guard against 'zombie-open' stands (e.g. York Street West) where bikes=0 AND docks=0 while renting/returning flags remain true;
    # cast to BIGINT before addition so extreme INT inputs cannot trigger ANSI overflow prior to quarantine.
    is_operational_stand = is_installed & (
        (F.col("num_bikes_available").cast("bigint") + F.col("num_docks_available").cast("bigint")) > 0
    )

    return joined.select(
        F.col("station_id"),
        station_name.alias("station_name"),
        address.alias("address"),
        latitude.alias("latitude"),
        longitude.alias("longitude"),
        assign_dublin_geo_zone(latitude, longitude).alias("geo_zone"),
        F.col("reported_ts_utc"),
        # Format TIMESTAMP_NTZ directly via string slice (avoids Spark 4 date_format implicit cast via session.timeZone)
        F.regexp_replace(F.substring(F.col("dublin_local_ntz").cast("string"), 1, 19), "T", " ").alias(
            "dublin_local_ts_str"
        ),
        report_date.alias("report_date"),
        F.coalesce(F.col("source_month"), F.date_format(report_date, "yyyy-MM")).alias("source_month"),
        dublin_hour.alias("dublin_hour"),
        dublin_minute.alias("dublin_minute"),
        day_of_week_iso.alias("day_of_week_iso"),
        is_weekend.alias("is_weekend"),
        is_holiday.alias("is_irish_bank_holiday"),
        commuter_period.alias("commuter_period"),
        F.col("capacity"),
        F.col("num_bikes_available"),
        F.col("num_docks_available"),
        F.when(F.col("capacity") > 0, F.round(F.col("num_bikes_available") / F.col("capacity"), 6))
        .otherwise(F.lit(0.0))
        .alias("occupancy_ratio"),
        is_installed.alias("is_installed"),
        is_renting.alias("is_renting"),
        is_returning.alias("is_returning"),
        is_operational_stand.alias("is_operational_stand"),
        (is_operational_stand & is_renting & (F.col("num_bikes_available") == 0)).alias("is_empty_for_renter"),
        (is_operational_stand & is_returning & (F.col("num_docks_available") == 0)).alias("is_full_for_returner"),
        F.col("raw_last_reported"),
        F.col("_source_file"),
        F.col("_ingested_at_utc"),
    )


def build_silver_station_status(
    spark: SparkSession,
    bronze_status_df: DataFrame,
    bronze_stations_df: DataFrame,
    *,
    bank_holidays: tuple[str, ...] = IRISH_PUBLIC_HOLIDAYS_2025_2026,
    max_quarantine_rate: float = 0.01,
) -> tuple[DataFrame, DataFrame, DataFrame, dict[str, object]]:
    """
    Full Bronze -> Silver transformation with row-level quarantine routing, deterministic deduplication,
    and CRITICAL grain/circuit-breaker enforcement.
    """
    candidates = stage_silver_candidates(bronze_status_df, bronze_stations_df, bank_holidays=bank_holidays)

    # Filter clean candidates first to deterministically deduplicate on (station_id, reported_ts_utc)
    from dublin_bikes.dq import build_row_quarantine_expectations

    all_valid_cond = F.lit(True)
    for exp in build_row_quarantine_expectations():
        all_valid_cond = all_valid_cond & F.coalesce(exp.valid_condition, F.lit(False))

    valid_pre_dedup = candidates.filter(all_valid_cond)
    pre_dedup_count = int(valid_pre_dedup.count())

    dedup_win = Window.partitionBy("station_id", "reported_ts_utc").orderBy(
        F.col("_source_file").desc_nulls_last(),
        F.col("_ingested_at_utc").desc_nulls_last(),
        F.col("num_bikes_available").desc_nulls_last(),
        F.col("num_docks_available").desc_nulls_last(),
        F.col("capacity").desc_nulls_last(),
        F.col("is_installed").desc_nulls_last(),
        F.col("is_renting").desc_nulls_last(),
        F.col("is_returning").desc_nulls_last(),
        F.col("station_name").asc_nulls_last(),
    )
    silver_clean = (
        valid_pre_dedup.withColumn("_rn", F.row_number().over(dedup_win))
        .filter(F.col("_rn") == 1)
        .drop("_rn", "raw_last_reported", "_source_file", "_ingested_at_utc")
    )
    require_schema(silver_clean, SILVER_STATION_STATUS_SCHEMA)
    post_dedup_count = int(silver_clean.count())
    duplicates_removed = pre_dedup_count - post_dedup_count

    _, quarantine_df, dq_summary_df, dq_records = evaluate_and_quarantine_silver(
        spark,
        candidates,
        deduped_clean_df=silver_clean,
        duplicate_rows_removed=duplicates_removed,
        max_quarantine_rate=max_quarantine_rate,
    )

    stats = {
        "valid_pre_dedup_rows": pre_dedup_count,
        "silver_rows": post_dedup_count,
        "duplicates_removed": duplicates_removed,
        "quarantined_rows": int(next(r["failed_rows"] for r in dq_records if r["expectation_id"] == "EXP_07_QUARANTINE_RATE_CIRCUIT_BREAKER")),
        "dq_expectations": dq_records,
    }
    return silver_clean, quarantine_df, dq_summary_df, stats


def _peaks() -> Column:
    return F.array(
        *[
            F.struct(F.lit(name).alias("name"), F.lit(start).alias("start"), F.lit(end).alias("end"))
            for name, (start, end) in PEAK_WINDOWS.items()
        ]
    )


def _is_working_day() -> Column:
    return ~F.col("is_weekend") & ~F.col("is_irish_bank_holiday")


def _pct(part: Column, whole: Column) -> Column:
    return F.when(whole > 0, F.round(part * 100.0 / whole, 2)).otherwise(F.lit(0.0))


def _minutes_where(condition: Column) -> Column:
    return F.sum(F.when(condition, F.col("_minutes")).otherwise(F.lit(0.0)))


def hold_until_next_reading(silver_df: DataFrame, *, max_hold_minutes: float = MAX_HOLD_MINUTES) -> DataFrame:
    """
    Give each reading the time it stands for: until that station's next reading, for at most `max_hold_minutes`.

    Stations that are empty or full report less often than busy ones, so counting readings understates how long they
    stay that way. Past the limit the station's state is treated as unknown rather than guessed.
    """
    w = Window.partitionBy("station_id").orderBy("reported_ts_utc")
    to_next = (F.unix_timestamp(F.lead("reported_ts_utc").over(w)) - F.unix_timestamp("reported_ts_utc")) / 60.0
    seconds = F.substring("dublin_local_ts_str", 18, 2).cast("int")
    return (
        silver_df.withColumn("_hold", F.least(F.coalesce(to_next, F.lit(5.0)), F.lit(float(max_hold_minutes))))
        .withColumn("_day", F.datediff(F.col("report_date"), F.to_date(F.lit("1970-01-01"))))
        .withColumn("_start", F.col("dublin_hour") * 60 + F.col("dublin_minute") + seconds / 60.0)
    )


def _minutes_in_peaks(held: DataFrame) -> DataFrame:
    """One row per reading and weekday peak it overlaps, with the minutes that fall inside the peak."""
    return (
        held.filter(_is_working_day())
        .withColumn("_peak", F.explode(_peaks()))
        .withColumn(
            "_minutes",
            F.least(F.col("_start") + F.col("_hold"), F.col("_peak.end").cast("double"))
            - F.greatest(F.col("_start"), F.col("_peak.start").cast("double")),
        )
        .filter(F.col("_minutes") > 0)
        .withColumn("commuter_period", F.col("_peak.name"))
        .withColumn("_reported_in_peak", F.col("_start") >= F.col("_peak.start"))
    )


def _spells_touching_peaks(
    held: DataFrame, *, flag_col: str, prefix: str, max_hold_minutes: float = MAX_HOLD_MINUTES
) -> DataFrame:
    """
    How long empty or full spells last, for every spell that overlaps a weekday peak.

    A spell is followed to its real end, even when that is hours outside the peak. It ends when a reading shows the
    station has recovered, or when readings stop for longer than `max_hold_minutes`.
    """
    w = Window.partitionBy("station_id").orderBy("reported_ts_utc")
    since_last = (F.unix_timestamp("reported_ts_utc") - F.unix_timestamp(F.lag("reported_ts_utc").over(w))) / 60.0
    was_on = F.coalesce(F.lag(flag_col).over(w), F.lit(False))
    starts = F.col(flag_col) & (~was_on | (since_last > F.lit(float(max_hold_minutes))))

    spells = (
        held.withColumn("_starts", F.when(starts, 1).otherwise(0))
        .withColumn("_spell", F.sum("_starts").over(w))
        .filter(F.col(flag_col))
        .groupBy("station_id", "station_name", "_spell")
        .agg(
            F.min(F.col("_day") * MINUTES_PER_DAY + F.col("_start")).alias("_from"),
            F.max(F.col("_day") * MINUTES_PER_DAY + F.col("_start") + F.col("_hold")).alias("_to"),
            (
                F.max(F.unix_timestamp("reported_ts_utc") / 60.0 + F.col("_hold"))
                - F.min(F.unix_timestamp("reported_ts_utc") / 60.0)
            ).alias("_length"),
        )
    )
    working_days = held.filter(_is_working_day()).select("_day").distinct()
    first_day = F.floor(F.col("_from") / MINUTES_PER_DAY).cast("int")
    last_day = F.floor(F.col("_to") / MINUTES_PER_DAY).cast("int")
    touching = (
        spells.withColumn("_day", F.explode(F.sequence(first_day, last_day)))
        .join(F.broadcast(working_days), on="_day", how="inner")
        .withColumn("_peak", F.explode(_peaks()))
        .filter(
            (F.col("_from") < F.col("_day") * MINUTES_PER_DAY + F.col("_peak.end"))
            & (F.col("_to") > F.col("_day") * MINUTES_PER_DAY + F.col("_peak.start"))
        )
        .select("station_id", "station_name", F.col("_peak.name").alias("commuter_period"), "_spell", "_length")
        .distinct()
    )
    return touching.groupBy("station_id", "station_name", "commuter_period").agg(
        F.count(F.lit(1)).alias(f"{prefix}_spells"),
        F.round(F.median("_length"), 1).alias(f"median_{prefix}_spell_minutes"),
        F.round(F.avg("_length"), 1).alias(f"mean_{prefix}_spell_minutes"),
        F.round(F.max("_length"), 1).alias(f"max_{prefix}_spell_minutes"),
    )


def build_gold_station_commuter_reliability(
    silver_df: DataFrame, *, max_hold_minutes: float = MAX_HOLD_MINUTES
) -> DataFrame:
    """
    Which stations are empty or full at commuter times, for how much of the time, and how long it lasts.

    One row per stand and weekday peak (07:00 to 09:30 and 16:30 to 19:00, Irish time, bank holidays excluded).
    Grouped by name as well as ID, because one ID was reused for a different stand part-way through the year.
    """
    held = hold_until_next_reading(silver_df, max_hold_minutes=max_hold_minutes)
    keys = ["station_id", "station_name", "commuter_period"]
    can_rent = F.col("is_operational_stand") & F.col("is_renting")
    can_return = F.col("is_operational_stand") & F.col("is_returning")
    reported = F.col("_reported_in_peak")
    switched_on_but_dead = (
        F.col("is_installed") & (F.col("is_renting") | F.col("is_returning")) & ~F.col("is_operational_stand")
    )

    def readings(condition: Column) -> Column:
        return F.sum(F.when(reported & condition, 1).otherwise(0))

    latest = Window.partitionBy("station_id", "station_name").orderBy(F.col("reported_ts_utc").desc())
    stand = (
        silver_df.withColumn("_rn", F.row_number().over(latest))
        .filter(F.col("_rn") == 1)
        .select("station_id", "station_name", "geo_zone", "latitude", "longitude", "capacity")
    )

    peaks = (
        _minutes_in_peaks(held)
        .groupBy(*keys)
        .agg(
            F.countDistinct("report_date").alias("working_days"),
            readings(F.lit(True)).alias("readings"),
            F.round(F.sum("_minutes"), 1).alias("observed_minutes"),
            F.round(_minutes_where(switched_on_but_dead), 1).alias("dead_stand_minutes"),
            F.round(_minutes_where(can_rent), 1).alias("renting_minutes"),
            F.round(_minutes_where(F.col("is_empty_for_renter")), 1).alias("empty_minutes"),
            _pct(_minutes_where(F.col("is_empty_for_renter")), _minutes_where(can_rent)).alias("pct_time_empty"),
            _pct(_minutes_where(can_rent & (F.col("num_bikes_available") <= 2)), _minutes_where(can_rent)).alias(
                "pct_time_two_bikes_or_fewer"
            ),
            _pct(readings(F.col("is_empty_for_renter")), readings(can_rent)).alias("pct_readings_empty"),
            F.round(_minutes_where(can_return), 1).alias("returning_minutes"),
            F.round(_minutes_where(F.col("is_full_for_returner")), 1).alias("full_minutes"),
            _pct(_minutes_where(F.col("is_full_for_returner")), _minutes_where(can_return)).alias("pct_time_full"),
            _pct(_minutes_where(can_return & (F.col("num_docks_available") <= 2)), _minutes_where(can_return)).alias(
                "pct_time_two_docks_or_fewer"
            ),
            _pct(readings(F.col("is_full_for_returner")), readings(can_return)).alias("pct_readings_full"),
            _pct(
                F.sum(F.when(F.col("is_operational_stand"), F.col("occupancy_ratio") * F.col("_minutes"))),
                _minutes_where(F.col("is_operational_stand")),
            ).alias("avg_occupancy_pct"),
        )
    )
    spells = {
        prefix: _spells_touching_peaks(held, flag_col=flag, prefix=prefix, max_hold_minutes=max_hold_minutes)
        for prefix, flag in (("empty", "is_empty_for_renter"), ("full", "is_full_for_returner"))
    }
    combined = (
        peaks.join(F.broadcast(stand), on=["station_id", "station_name"], how="inner")
        .join(spells["empty"], on=keys, how="left")
        .join(spells["full"], on=keys, how="left")
        .fillna(0, subset=["empty_spells", "full_spells"])
        .fillna(
            0.0,
            subset=[f"{stat}_{p}_spell_minutes" for p in ("empty", "full") for stat in ("median", "mean", "max")],
        )
    )

    def rank(pct: str, minutes: str) -> Column:
        w = Window.partitionBy("commuter_period").orderBy(
            F.col(pct).desc(), F.col(minutes).desc(), F.col("station_id"), F.col("station_name")
        )
        return F.row_number().over(w)

    return combined.withColumn("rank_most_empty", rank("pct_time_empty", "empty_minutes")).withColumn(
        "rank_most_full", rank("pct_time_full", "full_minutes")
    )


def build_gold_hourly_network_profile(silver_df: DataFrame, *, max_hold_minutes: float = MAX_HOLD_MINUTES) -> DataFrame:
    """How full each part of the city is through the day. The few minutes a reading holds past midnight are left out."""
    can_rent = F.col("is_operational_stand") & F.col("is_renting")
    can_return = F.col("is_operational_stand") & F.col("is_returning")
    hour_start = F.col("_hour") * 60
    by_hour = (
        hold_until_next_reading(silver_df, max_hold_minutes=max_hold_minutes)
        .filter(F.col("is_operational_stand"))
        # A reading holds for minutes, not hours, so it can only reach into the next hour
        .withColumn("_hour", F.explode(F.array(F.col("dublin_hour"), F.col("dublin_hour") + 1)))
        .filter(F.col("_hour") < 24)
        .withColumn(
            "_minutes",
            F.least(F.col("_start") + F.col("_hold"), hour_start + 60.0) - F.greatest(F.col("_start"), hour_start + 0.0),
        )
        .filter(F.col("_minutes") > 0)
        .withColumn(
            "day_category",
            F.when(_is_working_day(), F.lit("WORKING_WEEKDAY")).otherwise(F.lit("WEEKEND_OR_HOLIDAY")),
        )
        .withColumn("dublin_hour", F.col("_hour"))
    )
    return (
        by_hour.groupBy("day_category", "geo_zone", "dublin_hour")
        .agg(
            F.round(F.sum("_minutes"), 1).alias("observed_minutes"),
            _pct(F.sum(F.col("occupancy_ratio") * F.col("_minutes")), F.sum("_minutes")).alias("avg_occupancy_pct"),
            _pct(_minutes_where(F.col("is_empty_for_renter")), _minutes_where(can_rent)).alias("pct_time_empty"),
            _pct(_minutes_where(F.col("is_full_for_returner")), _minutes_where(can_return)).alias("pct_time_full"),
        )
        .orderBy("day_category", "geo_zone", "dublin_hour")
    )


def build_gold_monthly_station_usability(
    silver_df: DataFrame, *, max_hold_minutes: float = MAX_HOLD_MINUTES
) -> DataFrame:
    """Share of weekday peak time each stand could both hand out a bike and take one back, by month."""
    usable = (
        F.col("is_operational_stand")
        & F.col("is_renting")
        & F.col("is_returning")
        & (F.col("num_bikes_available") >= 1)
        & (F.col("num_docks_available") >= 1)
    )
    held = hold_until_next_reading(silver_df, max_hold_minutes=max_hold_minutes)
    return (
        _minutes_in_peaks(held)
        .filter(F.col("is_operational_stand"))
        .withColumn("month", F.date_format("report_date", "yyyy-MM"))
        .groupBy("month", "station_id", "station_name", "geo_zone")
        .agg(
            F.round(F.sum("_minutes"), 1).alias("observed_minutes"),
            _pct(_minutes_where(usable), F.sum("_minutes")).alias("pct_time_usable"),
            _pct(_minutes_where(F.col("is_empty_for_renter")), F.sum("_minutes")).alias("pct_time_empty"),
            _pct(_minutes_where(F.col("is_full_for_returner")), F.sum("_minutes")).alias("pct_time_full"),
        )
        .orderBy("month", "station_id", "station_name")
    )
