"""Time the same question against different storage layouts, taking turns so no layout always goes first."""
from __future__ import annotations

import statistics
import time
from collections.abc import Callable
from typing import Any

STATION_IDS: tuple[int, ...] = (1, 5, 16, 21, 30, 33, 42, 49, 54, 76, 92, 100)
FIRST_DAY, LAST_DAY = "2026-01-01", "2026-06-30"
QUESTION = "How often were 12 commuter stations empty or full at peak times from January to June 2026?"


def build_benchmark_query(table_fqn: str) -> str:
    stations = ", ".join(str(x) for x in STATION_IDS)
    return f"""
        SELECT
            station_id,
            MAX(station_name) AS station_name,
            commuter_period,
            COUNT(*) AS peak_obs,
            SUM(CASE WHEN is_empty_for_renter THEN 1 ELSE 0 END) AS empty_obs,
            SUM(CASE WHEN is_full_for_returner THEN 1 ELSE 0 END) AS full_obs,
            ROUND(AVG(occupancy_ratio) * 100.0, 2) AS avg_occ_pct
        FROM {table_fqn}
        WHERE station_id IN ({stations})
          AND report_date BETWEEN DATE '{FIRST_DAY}' AND DATE '{LAST_DAY}'
          AND commuter_period IN ('AM_PEAK', 'PM_PEAK')
        GROUP BY station_id, commuter_period
        ORDER BY station_id, commuter_period
    """


def time_in_turns(run: Callable[[str], list[tuple]], queries: dict[str, str], *, rounds: int = 6) -> dict[str, Any]:
    """
    Run every query once per round, starting each round with a different one, after an untimed warm-up of each.

    Every layout must return the same rows every time, otherwise the comparison means nothing.
    """
    if rounds < len(queries):
        raise ValueError("Use at least one round per query, so each one gets to go first")
    names = list(queries)
    answer = run(queries[names[0]])
    for name in names[1:]:
        if run(queries[name]) != answer:
            raise RuntimeError(f"{name} returned different results")
    seconds: dict[str, list[float]] = {name: [] for name in names}
    order = []
    for i in range(rounds):
        turn = names[i % len(names) :] + names[: i % len(names)]
        order.append(turn)
        for name in turn:
            t0 = time.perf_counter()
            rows = run(queries[name])
            seconds[name].append(round(time.perf_counter() - t0, 4))
            if rows != answer:
                raise RuntimeError(f"{name} returned different results in round {i + 1}")
    return {
        "rows": len(answer),
        "columns": len(answer[0]) if answer else 0,
        "rounds": rounds,
        "order": order,
        "timings": {
            name: {
                "seconds": s,
                "median_seconds": round(statistics.median(s), 4),
                "min_seconds": min(s),
                "max_seconds": max(s),
            }
            for name, s in seconds.items()
        },
    }
