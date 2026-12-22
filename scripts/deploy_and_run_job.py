"""Deploy package & notebooks to Databricks Workspace, configure the 4-task Scheduled Workflow Job, execute, and pull artifacts."""
from __future__ import annotations

import argparse
import base64
import datetime as dt
import json
import os
import time
from pathlib import Path
from typing import Any

import requests

ROOT = Path(__file__).resolve().parent.parent
ARTIFACTS_DIR = ROOT / "artifacts"
UC_VOLUME_OUTPUTS = "/Volumes/workspace/dublin_bikes/raw_landing/_outputs"
JOB_NAME = "dublin-bikes-medallion-pipeline"


def _load_dotenv(env_path: Path) -> None:
    if not env_path.exists():
        return
    for raw in env_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())


def _api(method: str, host: str, token: str, path: str, *, json_body: dict[str, Any] | None = None) -> dict[str, Any]:
    url = f"{host.rstrip('/')}{path}"
    resp = requests.request(
        method,
        url,
        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
        json=json_body,
        timeout=60,
    )
    if resp.status_code not in (200, 201, 204):
        raise RuntimeError(f"{method} {path} failed with HTTP {resp.status_code}: {resp.text[:400]}")
    return resp.json() if resp.content else {}


def _import_workspace_file(host: str, token: str, remote_path: str, local_path: Path, *, is_notebook: bool) -> None:
    b64 = base64.b64encode(local_path.read_bytes()).decode("ascii")
    body: dict[str, Any] = {
        "path": remote_path,
        "content": b64,
        "overwrite": True,
        "format": "SOURCE" if is_notebook else "AUTO",
    }
    if is_notebook:
        body["language"] = "PYTHON"
    _api("POST", host, token, "/api/2.0/workspace/import", json_body=body)


def _download_output(host: str, token: str, filename: str) -> bytes:
    url = f"{host.rstrip('/')}/api/2.0/fs/files{UC_VOLUME_OUTPUTS}/{filename}"
    resp = requests.get(url, headers={"Authorization": f"Bearer {token}"}, timeout=60)
    if resp.status_code != 200:
        raise RuntimeError(f"Downloading {filename} failed with HTTP {resp.status_code}")
    return resp.content


def deploy_and_run(*, trigger_run: bool = True) -> dict[str, Any]:
    _load_dotenv(ROOT / ".env")
    host = os.environ.get("DATABRICKS_HOST", "").strip()
    token = os.environ.get("DATABRICKS_TOKEN", "").strip()
    if not host or not token:
        raise RuntimeError("DATABRICKS_HOST and DATABRICKS_TOKEN must be set in .env or environment")

    me = _api("GET", host, token, "/api/2.0/preview/scim/v2/Me")
    user_name = str(me["userName"])
    ws_root = "/".join(["", "Workspace", "Users", user_name, "dublin-bikes-lakehouse"])

    for sub in ("src/dublin_bikes", "notebooks"):
        _api("POST", host, token, "/api/2.0/workspace/mkdirs", json_body={"path": f"{ws_root}/{sub}"})

    for py_file in sorted((ROOT / "src" / "dublin_bikes").glob("*.py")):
        _import_workspace_file(
            host,
            token,
            f"{ws_root}/src/dublin_bikes/{py_file.name}",
            py_file,
            is_notebook=False,
        )

    notebook_names: list[str] = []
    for nb_file in sorted((ROOT / "notebooks").glob("*.py")):
        stem = nb_file.stem
        _import_workspace_file(
            host,
            token,
            f"{ws_root}/notebooks/{stem}",
            nb_file,
            is_notebook=True,
        )
        notebook_names.append(stem)

    print(f"Synced src/dublin_bikes + {len(notebook_names)} notebooks to Workspace.", flush=True)

    job_settings: dict[str, Any] = {
        "name": JOB_NAME,
        "max_concurrent_runs": 1,
        "schedule": {
            "quartz_cron_expression": "0 0 6 ? * MON",
            "timezone_id": "Europe/Dublin",
            "pause_status": "PAUSED",
        },
        "tasks": [
            {
                "task_key": "01_bronze_ingest",
                "notebook_task": {
                    "notebook_path": f"{ws_root}/notebooks/01_bronze_ingest",
                    "source": "WORKSPACE",
                    "base_parameters": {"src_workspace_dir": f"{ws_root}/src"},
                },
            },
            {
                "task_key": "02_silver_transform_dq",
                "depends_on": [{"task_key": "01_bronze_ingest"}],
                "notebook_task": {
                    "notebook_path": f"{ws_root}/notebooks/02_silver_transform_dq",
                    "source": "WORKSPACE",
                    "base_parameters": {"src_workspace_dir": f"{ws_root}/src"},
                },
            },
            {
                "task_key": "03_gold_commuter_marts",
                "depends_on": [{"task_key": "02_silver_transform_dq"}],
                "notebook_task": {
                    "notebook_path": f"{ws_root}/notebooks/03_gold_commuter_marts",
                    "source": "WORKSPACE",
                    "base_parameters": {"src_workspace_dir": f"{ws_root}/src"},
                },
            },
            {
                "task_key": "04_performance_benchmark",
                "depends_on": [{"task_key": "03_gold_commuter_marts"}],
                "notebook_task": {
                    "notebook_path": f"{ws_root}/notebooks/04_performance_benchmark",
                    "source": "WORKSPACE",
                    "base_parameters": {"src_workspace_dir": f"{ws_root}/src"},
                },
            },
        ],
    }

    existing_jobs = _api("GET", host, token, "/api/2.1/jobs/list").get("jobs", [])
    match = next((j for j in existing_jobs if j.get("settings", {}).get("name") == JOB_NAME), None)
    if match:
        job_id = int(match["job_id"])
        _api("POST", host, token, "/api/2.1/jobs/reset", json_body={"job_id": job_id, "new_settings": job_settings})
        print(f"Updated existing Workflow Job '{JOB_NAME}'.", flush=True)
    else:
        created = _api("POST", host, token, "/api/2.1/jobs/create", json_body=job_settings)
        job_id = int(created["job_id"])
        print(f"Created Workflow Job '{JOB_NAME}'.", flush=True)

    if not trigger_run:
        return {"job_name": JOB_NAME, "triggered": False}

    triggered = _api("POST", host, token, "/api/2.1/jobs/run-now", json_body={"job_id": job_id})
    run_id = int(triggered["run_id"])
    print("Triggered Serverless Workflow run; polling task progression...", flush=True)

    t0 = time.perf_counter()
    while True:
        run_info = _api("GET", host, token, f"/api/2.1/jobs/runs/get?run_id={run_id}")
        state = run_info.get("state", {})
        lc = state.get("life_cycle_state")
        task_statuses = [
            f"{t['task_key']}:{t.get('state', {}).get('result_state') or t.get('state', {}).get('life_cycle_state')}"
            for t in run_info.get("tasks", [])
        ]
        print(f"  [{int(time.perf_counter() - t0)}s] job={lc} | {' | '.join(task_statuses)}", flush=True)
        if lc in ("TERMINATED", "INTERNAL_ERROR", "SKIPPED"):
            break
        time.sleep(10)

    res_state = state.get("result_state")
    if res_state != "SUCCESS":
        # Fetch failed task output message safely
        err_details: list[str] = []
        for t in run_info.get("tasks", []):
            if t.get("state", {}).get("result_state") != "SUCCESS" and t.get("run_id"):
                out = _api("GET", host, token, f"/api/2.1/jobs/runs/get-output?run_id={t['run_id']}")
                err_details.append(f"{t['task_key']}: {out.get('error')} | {str(out.get('error_trace', ''))[-800:]}")
        raise RuntimeError(f"Workflow run finished with {res_state}: {' || '.join(err_details)}")

    # Pull public-safe cloud artifacts down to repo artifacts/
    ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)
    for fname in (
        "bronze_summary.json",
        "dq_audit_summary.json",
        "commuter_answers.json",
        "benchmark_results.json",
        "gold_station_commuter_reliability.csv",
    ):
        (ARTIFACTS_DIR / fname).write_bytes(_download_output(host, token, fname))

    # Save strictly public-safe job run metadata (zero host URLs, zero emails, zero internal workspace IDs)
    tasks_summary = []
    for t in run_info.get("tasks", []):
        st_ms = int(t.get("start_time") or 0)
        en_ms = int(t.get("end_time") or 0)
        tasks_summary.append(
            {
                "task_key": t["task_key"],
                "result_state": t.get("state", {}).get("result_state"),
                "execution_duration_seconds": round(max(en_ms - st_ms, 0) / 1000.0, 2),
            }
        )

    schedule = _api("GET", host, token, f"/api/2.1/jobs/get?job_id={job_id}").get("settings", {}).get("schedule", {})
    run_start_ms = int(run_info.get("start_time") or 0)
    run_end_ms = int(run_info.get("end_time") or 0)
    job_summary = {
        "completed_at_utc": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "job_name": JOB_NAME,
        "compute_mode": "Databricks Free Edition Serverless",
        "unity_catalog_namespace": "workspace.dublin_bikes",
        "schedule_cron": schedule.get("quartz_cron_expression"),
        "schedule_timezone": schedule.get("timezone_id"),
        "schedule_pause_status": schedule.get("pause_status"),
        "execution_trigger": run_info.get("trigger"),
        "overall_result_state": res_state,
        "databricks_run_duration_seconds": round(max(run_end_ms - run_start_ms, 0) / 1000.0, 2),
        "client_observed_elapsed_seconds": round(time.perf_counter() - t0, 2),
        "tasks": tasks_summary,
    }
    (ARTIFACTS_DIR / "job_run_summary.json").write_text(json.dumps(job_summary, indent=2) + "\n", encoding="utf-8")
    print("WORKFLOW SUCCEEDED:", json.dumps(job_summary))
    return job_summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Deploy and execute Dublin Bikes Medallion Workflow on Databricks.")
    parser.add_argument("--deploy-only", action="store_true", help="Deploy job without triggering an immediate run")
    args = parser.parse_args(argv)
    deploy_and_run(trigger_run=not args.deploy_only)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
