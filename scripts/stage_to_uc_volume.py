"""Download CC BY 4.0 Smart Dublin CSVs, verify SHA-256 & DST semantics, compress to .csv.gz, and stage to Unity Catalog Volume."""
from __future__ import annotations

import argparse
import csv
import datetime as dt
import gzip
import hashlib
import json
import os
import shutil
import subprocess
import sys
from collections import Counter
from pathlib import Path
from typing import Any

import requests

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from dublin_bikes.catalog_manifest import (  # noqa: E402
    DATASET_LICENCE,
    DATASET_PACKAGE_ID,
    DATASET_PORTAL_URL,
    MONTHLY_STATUS_RESOURCES,
    STATIONS_RESOURCE_URL,
)

DEFAULT_RAW_DIR = ROOT / "data" / "raw"
DEFAULT_MANIFEST = ROOT / "artifacts" / "ingest_manifest.json"
UC_VOLUME_BASE = "/Volumes/workspace/dublin_bikes/raw_landing"


def load_dotenv_into_os(env_path: Path) -> None:
    if not env_path.exists():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())


def _download_file(url: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    if shutil.which("curl.exe"):
        cmd = ["curl.exe", "-sSL", "--fail", "--retry", "3", "--ssl-no-revoke", "-o", str(tmp), url]
        subprocess.run(cmd, check=True)
    else:
        with requests.get(url, stream=True, timeout=120) as resp:
            resp.raise_for_status()
            with tmp.open("wb") as fh:
                for chunk in resp.iter_content(chunk_size=1 << 20):
                    if chunk:
                        fh.write(chunk)
    tmp.replace(dest)


def _inspect_and_gzip_csv(
    csv_path: Path,
    gz_path: Path,
    *,
    is_status_csv: bool = True,
    check_dst_dates: tuple[str, ...] = (),
) -> dict[str, Any]:
    h_raw = hashlib.sha256()
    with csv_path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h_raw.update(chunk)
    raw_sha256 = h_raw.hexdigest()
    raw_bytes = csv_path.stat().st_size

    row_count = 0
    header: list[str] = []
    min_ts = ""
    max_ts = ""
    dst_station1_counts: dict[str, Counter[str]] = {d: Counter() for d in check_dst_dates}

    tmp_gz = gz_path.with_suffix(gz_path.suffix + ".part")
    with csv_path.open("rt", encoding="utf-8", newline="") as fin, gzip.open(
        tmp_gz, "wt", encoding="utf-8", newline="", compresslevel=6
    ) as fout:
        for line_idx, line in enumerate(fin):
            fout.write(line)
            if line_idx == 0:
                header = next(csv.reader([line]))
                continue
            if not line.strip():
                continue
            row_count += 1
            # Fast prefix parse: "dublin_bikes","2025-10-26 01:05:00","1",...
            if is_status_csv:
                parts = line.split(",", 4)
                if len(parts) >= 3:
                    ts = parts[1].strip('"')
                    sid = parts[2].strip('"')
                    if not min_ts or ts < min_ts:
                        min_ts = ts
                    if not max_ts or ts > max_ts:
                        max_ts = ts
                    if check_dst_dates and sid == "1":
                        d_prefix = ts[:10]
                        hm = ts[11:16]
                        if d_prefix in dst_station1_counts and "00:55" <= hm <= "02:10":
                            dst_station1_counts[d_prefix][ts] += 1

    tmp_gz.replace(gz_path)
    h_gz = hashlib.sha256()
    with gz_path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h_gz.update(chunk)

    out: dict[str, Any] = {
        "raw_bytes": raw_bytes,
        "raw_sha256": raw_sha256,
        "gz_filename": gz_path.name,
        "gz_bytes": gz_path.stat().st_size,
        "gz_sha256": h_gz.hexdigest(),
        "row_count": row_count,
        "columns": header,
    }
    if is_status_csv:
        out["min_timestamp"] = min_ts
        out["max_timestamp"] = max_ts
    if check_dst_dates:
        out["dst_probe_station_1"] = {d: dict(sorted(c.items())) for d, c in dst_station1_counts.items()}
    return out


def _ensure_uc_schema_and_volume(
    host: str,
    token: str,
    *,
    catalog: str = "workspace",
    schema: str = "dublin_bikes",
    volume: str = "raw_landing",
) -> None:
    """Idempotently create the Unity Catalog schema and Managed Volume on a fresh Databricks workspace."""
    hdrs = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    base = host.rstrip("/")

    r_schema = requests.get(f"{base}/api/2.1/unity-catalog/schemas/{catalog}.{schema}", headers=hdrs, timeout=30)
    if r_schema.status_code == 404:
        r_create_s = requests.post(
            f"{base}/api/2.1/unity-catalog/schemas",
            headers=hdrs,
            json={"catalog_name": catalog, "name": schema, "comment": "Dublin Bikes Medallion Lakehouse"},
            timeout=30,
        )
        if r_create_s.status_code not in (200, 201):
            raise RuntimeError(f"Failed creating UC schema {catalog}.{schema}: HTTP {r_create_s.status_code}")
    elif r_schema.status_code != 200:
        raise RuntimeError(f"GET UC schema {catalog}.{schema} failed: HTTP {r_schema.status_code}")

    r_vol = requests.get(
        f"{base}/api/2.1/unity-catalog/volumes/{catalog}.{schema}.{volume}", headers=hdrs, timeout=30
    )
    if r_vol.status_code == 404:
        r_create_v = requests.post(
            f"{base}/api/2.1/unity-catalog/volumes",
            headers=hdrs,
            json={
                "catalog_name": catalog,
                "schema_name": schema,
                "name": volume,
                "volume_type": "MANAGED",
                "comment": "Smart Dublin CC BY 4.0 raw CSV.GZ landing volume",
            },
            timeout=30,
        )
        if r_create_v.status_code not in (200, 201):
            raise RuntimeError(f"Failed creating UC volume {catalog}.{schema}.{volume}: HTTP {r_create_v.status_code}")
    elif r_vol.status_code != 200:
        raise RuntimeError(f"GET UC volume {catalog}.{schema}.{volume} failed: HTTP {r_vol.status_code}")


def _upload_to_uc_volume(local_path: Path, remote_rel_path: str, host: str, token: str) -> None:
    url = f"{host.rstrip('/')}/api/2.0/fs/files{UC_VOLUME_BASE}/{remote_rel_path.lstrip('/')}?overwrite=true"
    with local_path.open("rb") as fh:
        resp = requests.put(
            url,
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/octet-stream"},
            data=fh,
            timeout=300,
        )
    if resp.status_code not in (200, 201, 204):
        raise RuntimeError(f"UC Volume PUT {remote_rel_path} failed with HTTP {resp.status_code}")


def stage_all(*, raw_dir: Path = DEFAULT_RAW_DIR, manifest_out: Path = DEFAULT_MANIFEST, upload_uc: bool = True) -> dict[str, Any]:
    load_dotenv_into_os(ROOT / ".env")
    host = os.environ.get("DATABRICKS_HOST", "").strip()
    token = os.environ.get("DATABRICKS_TOKEN", "").strip()
    if upload_uc and (not host or not token):
        raise RuntimeError("DATABRICKS_HOST and DATABRICKS_TOKEN must be set in .env or environment when upload_uc=True")
    if upload_uc:
        _ensure_uc_schema_and_volume(host, token)

    # If a baseline manifest already exists in repo, verify downloaded raw SHA-256 digests against it
    expected_raw_shas: dict[str, str] = {}
    if manifest_out.exists():
        prev = json.loads(manifest_out.read_text(encoding="utf-8"))
        if prev.get("stations_reference", {}).get("raw_sha256"):
            expected_raw_shas["dublin.csv"] = str(prev["stations_reference"]["raw_sha256"])
        for mf in prev.get("monthly_files", []):
            if mf.get("filename") and mf.get("raw_sha256"):
                expected_raw_shas[str(mf["filename"])] = str(mf["raw_sha256"])

    raw_dir.mkdir(parents=True, exist_ok=True)
    stations_csv = raw_dir / "dublin.csv"
    stations_gz = raw_dir / "dublin.csv.gz"
    if not stations_csv.exists():
        _download_file(STATIONS_RESOURCE_URL, stations_csv)
    stations_meta = _inspect_and_gzip_csv(stations_csv, stations_gz, is_status_csv=False)
    if "dublin.csv" in expected_raw_shas and stations_meta["raw_sha256"] != expected_raw_shas["dublin.csv"]:
        raise RuntimeError("SHA-256 mismatch on dublin.csv against committed baseline manifest")
    stations_meta["url"] = STATIONS_RESOURCE_URL
    if upload_uc:
        _upload_to_uc_volume(stations_gz, f"reference/{stations_gz.name}", host, token)

    monthly_entries: list[dict[str, Any]] = []
    total_status_rows = 0
    total_raw_bytes = 0
    total_gz_bytes = 0

    for res in MONTHLY_STATUS_RESOURCES:
        csv_path = raw_dir / res.filename
        gz_path = raw_dir / f"{res.filename}.gz"
        if not csv_path.exists():
            print(f"Downloading {res.source_month} ({res.filename})...", flush=True)
            _download_file(res.url, csv_path)
        dst_dates: tuple[str, ...] = ()
        if res.source_month == "2025-10":
            dst_dates = ("2025-10-26",)
        elif res.source_month == "2026-03":
            dst_dates = ("2026-03-29",)
        meta = _inspect_and_gzip_csv(csv_path, gz_path, check_dst_dates=dst_dates)
        if res.filename in expected_raw_shas and meta["raw_sha256"] != expected_raw_shas[res.filename]:
            raise RuntimeError(f"SHA-256 mismatch on {res.filename} against committed baseline manifest")
        meta["source_month"] = res.source_month
        meta["resource_id"] = res.resource_id
        meta["filename"] = res.filename
        meta["url"] = res.url
        if upload_uc:
            print(f"Uploading {gz_path.name} ({meta['gz_bytes'] / 1e6:.2f} MB) -> UC Volume...", flush=True)
            _upload_to_uc_volume(gz_path, f"station_status/{gz_path.name}", host, token)
        # Remove uncompressed 80MB CSV after gzip + SHA-256 verification to keep local disk tidy
        csv_path.unlink(missing_ok=True)

        total_status_rows += int(meta["row_count"])
        total_raw_bytes += int(meta["raw_bytes"])
        total_gz_bytes += int(meta["gz_bytes"])
        monthly_entries.append(meta)
        print(f"  Staged {res.source_month}: {meta['row_count']:,} rows ({meta['raw_bytes'] / 1e6:.2f} MB raw -> {meta['gz_bytes'] / 1e6:.2f} MB gz)", flush=True)

    # Determine empirical timestamp semantics from 2026-03-29 spring-forward probe
    mar_entry = next((m for m in monthly_entries if m["source_month"] == "2026-03"), {})
    mar_probe = (mar_entry.get("dst_probe_station_1") or {}).get("2026-03-29", {})
    has_0105_on_spring_forward = any(ts.startswith("2026-03-29 01:") for ts in mar_probe)
    oct_entry = next((m for m in monthly_entries if m["source_month"] == "2025-10"), {})
    oct_probe = (oct_entry.get("dst_probe_station_1") or {}).get("2025-10-26", {})
    max_oct_01_dups = max([cnt for ts, cnt in oct_probe.items() if ts.startswith("2025-10-26 01:")] or [0])

    ts_semantics = (
        "UTC"
        if (has_0105_on_spring_forward and max_oct_01_dups == 1)
        else "Europe/Dublin_local_wall_clock"
    )

    manifest = {
        "generated_at_utc": dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "dataset_package_id": DATASET_PACKAGE_ID,
        "dataset_portal_url": DATASET_PORTAL_URL,
        "licence": DATASET_LICENCE,
        "unity_catalog_volume": UC_VOLUME_BASE,
        "window_start_month": MONTHLY_STATUS_RESOURCES[0].source_month,
        "window_end_month": MONTHLY_STATUS_RESOURCES[-1].source_month,
        "months_staged": len(monthly_entries),
        "total_status_rows": total_status_rows,
        "total_raw_csv_bytes": total_raw_bytes,
        "total_gz_bytes": total_gz_bytes,
        "verified_timestamp_semantics": ts_semantics,
        "dst_verification": {
            "autumn_fallback_2025_10_26_station_1": oct_probe,
            "spring_forward_2026_03_29_station_1": mar_probe,
        },
        "stations_reference": stations_meta,
        "monthly_files": monthly_entries,
    }
    manifest_out.parent.mkdir(parents=True, exist_ok=True)
    manifest_out.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    if upload_uc:
        _upload_to_uc_volume(manifest_out, "_ingest_manifest.json", host, token)
    return manifest


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Stage Smart Dublin CC BY 4.0 data into Unity Catalog Volume.")
    parser.add_argument("--no-upload", action="store_true", help="Download and verify locally without uploading to Databricks")
    args = parser.parse_args(argv)
    m = stage_all(upload_uc=not args.no_upload)
    print(
        f"COMPLETE: {m['months_staged']} months | {m['total_status_rows']:,} status rows | "
        f"{m['total_raw_csv_bytes'] / 1e6:.2f} MB raw -> {m['total_gz_bytes'] / 1e6:.2f} MB gz | "
        f"timestamp_semantics={m['verified_timestamp_semantics']}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
