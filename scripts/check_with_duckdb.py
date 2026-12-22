"""
Work out the main Gold table again from the raw CSV files, in DuckDB instead of Spark, and compare every row.

The SQL shares no code with the pipeline, so an error would have to be made twice, in two languages, to slip through.
Needs the raw files in data/raw (scripts/stage_to_uc_volume.py downloads them).
"""
from __future__ import annotations

import csv
import json
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
ARTIFACTS = ROOT / "artifacts"
# Typed in here on purpose, so a wrong date in the pipeline's own list would show up as a difference
BANK_HOLIDAYS = [
    "2025-08-04", "2025-10-27", "2025-12-25", "2025-12-26", "2026-01-01",
    "2026-02-02", "2026-03-17", "2026-04-06", "2026-05-04", "2026-06-01",
]  # fmt: skip
FIGURES = {  # column: how far apart two correctly rounded figures can be
    "working_days": 0,
    "readings": 0,
    "observed_minutes": 0.11,
    "pct_time_empty": 0.011,
    "pct_time_full": 0.011,
    "pct_readings_empty": 0.011,
    "pct_readings_full": 0.011,
    "empty_spells": 0,
    "median_empty_spell_minutes": 0.11,
    "full_spells": 0,
    "median_full_spell_minutes": 0.11,
}

READINGS = """
CREATE TEMP TABLE r AS
WITH raw AS (
    SELECT CAST(station_id AS INT) id, upper(trim(name)) stand, CAST(last_reported AS TIMESTAMP) utc,
           CAST(num_bikes_available AS INT) bikes, CAST(num_docks_available AS INT) docks, CAST(capacity AS INT) cap,
           is_installed = 'true' installed, is_renting = 'true' can_rent, is_returning = 'true' can_return
    FROM read_csv(?, all_varchar = true, union_by_name = true)
),
clean AS (
    SELECT DISTINCT ON (id, utc) * FROM raw
    WHERE bikes >= 0 AND docks >= 0 AND cap > 0 AND bikes + docks <= cap ORDER BY id, utc
)
SELECT *, (utc AT TIME ZONE 'UTC') AT TIME ZONE 'Europe/Dublin' irish, installed AND bikes + docks > 0 works,
       least(coalesce(date_diff('second', utc, lead(utc) OVER w) / 60.0, 5), {limit}) hold,
       date_diff('second', lag(utc) OVER w, utc) / 60.0 since
FROM clean WINDOW w AS (PARTITION BY id ORDER BY utc)
"""

PEAKS = """
CREATE TEMP TABLE peak AS
SELECT on_day, period, on_day + CAST(a AS INTERVAL) starts, on_day + CAST(b AS INTERVAL) ends
FROM (SELECT DISTINCT CAST(irish AS DATE) on_day FROM r),
     (VALUES ('AM_PEAK', '7 hours', '9 hours 30 minutes'), ('PM_PEAK', '16 hours 30 minutes', '19 hours')) p(period, a, b)
WHERE isodow(on_day) < 6 AND NOT list_contains(?, CAST(on_day AS VARCHAR))
"""

SHARES = """
WITH m AS (
    SELECT id, stand, period, on_day, works, can_rent, can_return, bikes, docks, irish >= starts reported_in_peak,
           date_diff('second', greatest(irish, starts), least(irish + to_seconds(CAST(hold * 60 AS BIGINT)), ends)) / 60.0 mins
    FROM r JOIN peak ON on_day = CAST(irish AS DATE) AND irish < ends AND irish + to_seconds(CAST(hold * 60 AS BIGINT)) > starts
)
SELECT id, stand, period, count(DISTINCT on_day), count(*) FILTER (reported_in_peak), sum(mins),
       100 * coalesce(sum(mins) FILTER (works AND can_rent AND bikes = 0), 0) / sum(mins) FILTER (works AND can_rent),
       100 * coalesce(sum(mins) FILTER (works AND can_return AND docks = 0), 0) / sum(mins) FILTER (works AND can_return),
       100.0 * count(*) FILTER (reported_in_peak AND works AND can_rent AND bikes = 0) / count(*) FILTER (reported_in_peak AND works AND can_rent),
       100.0 * count(*) FILTER (reported_in_peak AND works AND can_return AND docks = 0) / count(*) FILTER (reported_in_peak AND works AND can_return)
FROM m GROUP BY ALL
"""

SPELLS = """
WITH f AS (SELECT *, works AND {condition} AS hit FROM r),
s AS (
    SELECT *, sum(CASE WHEN hit AND (NOT coalesce(before, false) OR since > {limit}) THEN 1 ELSE 0 END) OVER (PARTITION BY id ORDER BY utc) spell
    FROM (SELECT *, lag(hit) OVER (PARTITION BY id ORDER BY utc) before FROM f)
),
spells AS (
    SELECT id, stand, spell, min(irish) began, max(irish + to_seconds(CAST(hold * 60 AS BIGINT))) ended,
           date_diff('second', min(utc), max(utc + to_seconds(CAST(hold * 60 AS BIGINT)))) / 60.0 mins
    FROM s WHERE hit GROUP BY ALL
),
touching AS (SELECT DISTINCT id, stand, period, spell, mins FROM spells JOIN peak ON began < ends AND ended > starts)
SELECT id, stand, period, count(*), median(mins) FROM touching GROUP BY ALL
"""


# How many minutes one reading covers during the peaks (until the next one, 15 at most), by what state the station is in
RHYTHM = """
SELECT avg(hold) FILTER (works AND ((can_rent AND bikes = 0) OR (can_return AND docks = 0))),
       avg(hold) FILTER (works AND bikes > 0 AND docks > 0)
FROM r JOIN peak ON on_day = CAST(irish AS DATE) AND irish >= starts AND irish < ends
"""


# If the files' clock is UTC, the morning rush should arrive an hour earlier on it in summer than in winter
RUSH = """
WITH h AS (
    SELECT irish - utc = INTERVAL 1 HOUR summer, hour(utc) * 60 + minute(utc) clock, avg(bikes / cap) filled
    FROM r WHERE stand = 'BENSON STREET' AND works AND isodow(irish) < 6 AND NOT list_contains(?, CAST(CAST(irish AS DATE) AS VARCHAR))
    GROUP BY ALL
),
half AS (SELECT summer, (min(filled) FILTER (clock BETWEEN 300 AND 480) + max(filled) FILTER (clock BETWEEN 480 AND 720)) / 2 level FROM h GROUP BY summer)
SELECT summer, min(clock) FROM h JOIN half USING (summer) WHERE clock > 300 AND filled >= level GROUP BY summer ORDER BY summer
"""

MISSING_DAYS = """
SELECT period, list(CAST(d AS VARCHAR) ORDER BY d) FROM (
    SELECT CAST(d AS DATE) d, period FROM generate_series(DATE '2025-07-01', DATE '2026-06-30', INTERVAL 1 DAY) g(d), (VALUES ('AM_PEAK'), ('PM_PEAK')) p(period)
    WHERE isodow(d) < 6 AND NOT list_contains(?, CAST(CAST(d AS DATE) AS VARCHAR))
    EXCEPT SELECT DISTINCT on_day, period FROM r JOIN peak ON on_day = CAST(irish AS DATE) AND irish >= starts AND irish < ends
) GROUP BY period ORDER BY period
"""


def recompute(limit: int = 15) -> tuple[dict[tuple[int, str, str], dict[str, float]], dict]:
    files = sorted(str(p) for p in (ROOT / "data" / "raw").glob("*station_status*.csv.gz"))
    if len(files) != 12:
        raise SystemExit(f"Expected 12 monthly files in data/raw, found {len(files)}. Run scripts/stage_to_uc_volume.py first.")
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    con.execute(READINGS.format(limit=limit), [files])
    con.execute(PEAKS, [BANK_HOLIDAYS])
    names = ["working_days", "readings", "observed_minutes", "pct_time_empty", "pct_time_full", "pct_readings_empty", "pct_readings_full"]
    out = {(r[0], r[1], r[2]): dict(zip(names, map(float, r[3:]), strict=True)) for r in con.execute(SHARES).fetchall()}
    for what, condition in (("empty", "can_rent AND bikes = 0"), ("full", "can_return AND docks = 0")):
        for row in out.values():
            row[f"{what}_spells"] = row[f"median_{what}_spell_minutes"] = 0.0
        for i, stand, period, n, median in con.execute(SPELLS.format(condition=condition, limit=limit)).fetchall():
            out[(i, stand, period)].update({f"{what}_spells": float(n), f"median_{what}_spell_minutes": float(median)})
    rhythm = dict(zip(("stuck", "not_stuck"), (round(float(x), 2) for x in con.execute(RHYTHM).fetchone()), strict=True))
    rush = {("summer" if s else "winter"): f"{m // 60:02d}:{m % 60:02d}" for s, m in con.execute(RUSH, [BANK_HOLIDAYS]).fetchall()}
    missing = dict(con.execute(MISSING_DAYS, [BANK_HOLIDAYS]).fetchall())
    soon = con.execute("SELECT 100.0 * count(*) FILTER (since <= 15) / count(since) FROM r").fetchone()[0]
    return out, {
        "readings_followed_by_another_within_15_minutes_pct": round(float(soon), 2),
        "average_minutes_a_reading_covers_at_peaks": rhythm,
        "file_clock_when_benson_street_is_half_way_to_its_morning_high": rush,
        "working_days_with_no_readings": missing,
    }


def try_other_limits(mine: dict[tuple[int, str, str], dict[str, float]]) -> dict[str, dict[str, float]]:
    """How much the answers move if a reading may hold for 10 or 30 minutes instead of 15."""
    stuck = {
        "grangegorman_morning_empty_median_minutes": (104, "GRANGEGORMAN LOWER (CENTRAL)", "AM_PEAK", "median_empty_spell_minutes"),
        "heuston_station_evening_full_median_minutes": (93, "HEUSTON STATION (CENTRAL)", "PM_PEAK", "median_full_spell_minutes"),
    }
    out: dict[str, dict[str, float]] = {"15": {name: mine[k[:3]][k[3]] for name, k in stuck.items()}}
    for limit in (10, 30):
        other, _ = recompute(limit)
        moved = max(abs(other[k][f] - mine[k][f]) for k in mine for f in ("pct_time_empty", "pct_time_full"))
        out[str(limit)] = {"largest_change_in_a_share_points": round(moved, 2), **{name: other[k[:3]][k[3]] for name, k in stuck.items()}}
    return out


def main() -> int:
    mine, about_the_data = recompute()
    with (ARTIFACTS / "gold_station_commuter_reliability.csv").open(encoding="utf-8", newline="") as fh:
        spark = {(int(r["station_id"]), r["station_name"], r["commuter_period"]): r for r in csv.DictReader(fh)}
    different = [f"{k}: only in one of the two" for k in sorted(set(mine) ^ set(spark))]
    for key in sorted(set(mine) & set(spark)):
        for figure, tolerance in FIGURES.items():
            a, b = float(spark[key][figure]), mine[key][figure]
            if abs(a - b) > tolerance:
                different.append(f"{key} {figure}: Databricks {a}, DuckDB {b:.4f}")
    answers = json.loads((ARTIFACTS / "commuter_answers.json").read_text(encoding="utf-8"))
    result = {
        "databricks_run": answers["generated_at_utc"],
        "rows_compared": len(set(mine) & set(spark)),
        "figures_compared": len(set(mine) & set(spark)) * len(FIGURES),
        "different": len(different),
        "figures": list(FIGURES),
        **about_the_data,
        "if_a_reading_could_hold_for_other_limits": try_other_limits(mine),
    }
    (ARTIFACTS / "independent_check.json").write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(f"{result['figures_compared']:,} figures in {result['rows_compared']} rows compared, {len(different)} different")
    for line in different[:20]:
        print("  ", line)
    return 1 if different else 0


if __name__ == "__main__":
    raise SystemExit(main())
