"""Verify committed cloud run artifacts, README number parity, and zero credential/PII leakage."""
from __future__ import annotations

import json
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ARTIFACTS = ROOT / "artifacts"


def test_ingest_manifest_completeness_and_utc_dst_proof() -> None:
    manifest = json.loads((ARTIFACTS / "ingest_manifest.json").read_text(encoding="utf-8"))
    assert manifest["months_staged"] == 12
    assert manifest["window_start_month"] == "2025-07"
    assert manifest["window_end_month"] == "2026-06"
    assert manifest["total_status_rows"] == 7_145_706
    assert manifest["verified_timestamp_semantics"] == "UTC"
    assert len(manifest["monthly_files"]) == 12
    assert sum(m["row_count"] for m in manifest["monthly_files"]) == manifest["total_status_rows"]


def _load(name: str) -> dict:
    return json.loads((ARTIFACTS / name).read_text(encoding="utf-8"))


def _stand(answers: dict, key: str, name: str) -> dict:
    return next(r for r in answers[key] if r["station_name"] == name)


def test_the_saved_run_is_complete_and_every_reading_is_accounted_for() -> None:
    bronze, quality, job = _load("bronze_summary.json"), _load("dq_audit_summary.json"), _load("job_run_summary.json")
    assert job["overall_result_state"] == "SUCCESS"
    assert [t["result_state"] for t in job["tasks"]] == ["SUCCESS"] * 4
    assert bronze["status_rows"] == quality["silver_rows"] + quality["quarantined_rows"] + quality["duplicates_removed"]
    assert all(e["passed"] for e in quality["expectations"] if e["severity"] == "CRITICAL")


def test_duckdb_agreed_with_this_run() -> None:
    check, answers = _load("independent_check.json"), _load("commuter_answers.json")
    assert check["databricks_run"] == answers["generated_at_utc"], "Run scripts/check_with_duckdb.py again"
    assert check["rows_compared"] == answers["tables"]["gold_station_commuter_reliability"]
    assert check["different"] == 0


def test_every_figure_in_the_readme_comes_from_the_saved_run() -> None:
    answers, benchmark, quality = _load("commuter_answers.json"), _load("benchmark_results.json"), _load("dq_audit_summary.json")
    evening_full = _stand(answers, "evening_most_full", "HEUSTON BRIDGE (SOUTH)")
    morning_empty = _stand(answers, "morning_most_empty", "HEUSTON BRIDGE (SOUTH)")
    benson = next(r for r in answers["reversals"] if r["station_name"] == "BENSON STREET")
    stuck = _stand(answers, "morning_most_empty", "GRANGEGORMAN LOWER (CENTRAL)")
    layouts, faster, check = benchmark["layouts"], benchmark["times_faster_than_csv"], _load("independent_check.json")
    covers, rush = check["average_minutes_a_reading_covers_at_peaks"], check["file_clock_when_benson_street_is_half_way_to_its_morning_high"]
    assert answers["morning_most_empty"][0]["station_name"] == "MOUNTJOY SQUARE EAST"
    assert answers["evening_most_full"][0]["station_name"] == "HEUSTON BRIDGE (SOUTH)"
    assert answers["york_street_west_morning"]["without_the_guard"]["rank_most_empty"] == 1
    assert answers["york_street_west_morning"]["without_the_guard"]["rank_most_full"] == 1

    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    for expected in (
        f"no free docks for **{evening_full['pct_time_full']:.1f}%**",
        f"{evening_full['pct_readings_full']:.1f}% of evening peak readings showed no free docks. Weighted by time, that becomes {evening_full['pct_time_full']:.1f}%",
        f"Mountjoy Square East has none for **{answers['morning_most_empty'][0]['pct_time_empty']:.1f}%**",
        f"Eccles Street East for **{_stand(answers, 'evening_most_empty', 'ECCLES STREET EAST')['pct_time_empty']:.1f}%**",
        f"at `{rush['summer']}` in summer and `{rush['winter']}` in winter",
        f"it was `{faster['bronze_delta_raw_text']}` times faster, and `{faster['silver_delta_liquid_clustered']}` times once",
        f"in the morning (**{morning_empty['pct_time_empty']:.1f}%** of the time)",
        f"within **{morning_empty['median_empty_spell_minutes']:.0f}** minutes",
        f"last more than **{int(stuck['median_empty_spell_minutes'] // 60)}** hours",
        f"full in the morning (**{benson['morning_pct']:.1f}%**), empty in the evening (**{benson['evening_pct']:.1f}%**)",
        f"`{answers['dead_stands'][0]['readings_with_no_bikes_and_no_docks']:,}` readings",
        f"`{quality['quarantined_rows']}` were impossible",
        f"{answers['network']['AM_PEAK']['working_days']} morning peaks and {answers['network']['PM_PEAK']['working_days']} evening peaks",
        f"All `{check['figures_compared']:,}` figures match: {check['rows_compared'] // 2} stations, two peaks, {len(check['figures'])} figures each",
        f"covers {covers['stuck']:.1f} minutes on average, and one from a station with both bikes and free docks covers {covers['not_stuck']:.1f}",
        *(f"| `{layouts[k]['median_seconds']:.2f}s` | {layouts[k]['min_seconds']:.2f}s to {layouts[k]['max_seconds']:.2f}s |" for k in layouts),
    ):
        assert expected in readme, f"Not in the README: {expected}"


def test_zero_secrets_tokens_workspace_urls_or_personal_paths_in_tracked_files() -> None:
    secret_re = re.compile(
        r"(dapi[0-9a-f]{20,}|dbc-[0-9a-f]{6,}-[0-9a-f]{4}\.cloud\.databricks\.com|"
        r"(?!ItsTheBravo@users\.noreply\.github\.com)[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}|"
        r"[A-Za-z]:\\Users\\)",
        re.IGNORECASE,
    )
    skip_dirs = {".git", ".venv", "venv", "data", "__pycache__", ".pytest_cache", ".ruff_cache"}
    text_exts = {".py", ".md", ".json", ".yml", ".yaml", ".toml", ".svg", ".mmd", ".txt", ".example"}

    for path in ROOT.rglob("*"):
        if any(part in skip_dirs for part in path.parts) or not path.is_file():
            continue
        if path.name == ".env":
            continue
        if path.suffix.lower() in text_exts:
            txt = path.read_text(encoding="utf-8", errors="replace")
            m = secret_re.search(txt)
            assert m is None, f"Forbidden token/host/email/path pattern found in {path.relative_to(ROOT)}: {m.group(0)[:8]}..."
