"""Draw the architecture diagram and the results chart from the files the Databricks run saved."""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

ROOT = Path(__file__).resolve().parent.parent
ARTIFACTS = ROOT / "artifacts"
IMG_DIR = ROOT / "docs" / "img"
INK, SOFT, PAPER = "#1F2933", "#52606D", "#FFFFFF"


def _load(name: str) -> dict:
    return json.loads((ARTIFACTS / name).read_text(encoding="utf-8"))


def station(name: str) -> str:
    return name.title().replace("'S", "'s").replace("'c", "'C")


def draw_architecture() -> None:
    quality, tables = _load("dq_audit_summary.json"), _load("commuter_answers.json")["tables"]
    raw = _load("ingest_manifest.json")["total_status_rows"]
    fig, ax = plt.subplots(figsize=(13.2, 5.4), dpi=150)
    ax.set_xlim(0, 132)
    ax.set_ylim(0, 54)
    ax.axis("off")

    def box(x: float, y: float, w: float, h: float, title: str, body: str, colour: str) -> None:
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.2,rounding_size=1.2", fc=PAPER, ec=colour, lw=1.8))
        ax.text(x + w / 2, y + h - 3.6, title, ha="center", va="center", fontsize=11.5, fontweight="bold", color=colour)
        ax.text(x + w / 2, (y + h - 6) / 2 + y / 2 + 0.4, body, ha="center", va="center", fontsize=9.6, color=INK, linespacing=1.45)

    def arrow(x1: float, y1: float, x2: float, y2: float) -> None:
        ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=14, lw=1.6, color=SOFT))

    box(1, 25, 23, 20, "Open data", f"12 monthly CSV files\nfrom Smart Dublin\n{raw / 1e6:.2f} million readings", "#7B8794")
    box(32, 25, 23, 20, "Bronze", "Loaded exactly as\npublished, with the\nsource file on every row", "#9C5B1E")
    box(63, 25, 25, 20, "Silver", f"Typed, in Irish time,\nchecked and de-duplicated\n{quality['silver_rows'] / 1e6:.2f} million readings", "#52606D")
    box(96, 25, 35, 20, "Gold", f"Each stand at each peak: {tables['gold_station_commuter_reliability']} rows\nEach area by hour: {tables['gold_hourly_network_profile']} rows\nEach stand by month: {tables['gold_monthly_station_usability']:,} rows", "#B7791F")
    box(63, 6, 25, 11.5, "Set aside", f"{quality['quarantined_rows']} impossible readings,\nkept with the reason", "#B03A2E")
    for start, end in ((24.4, 31.6), (55.4, 62.6), (88.4, 95.6)):
        arrow(start, 35, end, 35)
    arrow(75.5, 24.6, 75.5, 18.2)
    ax.text(1, 51, "One Databricks job runs Bronze to Gold, on demand", fontsize=10.5, color=SOFT, va="center")
    ax.plot([1, 131], [48.6, 48.6], color="#CBD2D9", lw=1.2)
    ax.text(1, 11.5, "GitHub Actions tests the same\nPySpark code on every push,\nwithout Databricks", fontsize=10, color=SOFT, va="center", linespacing=1.5)
    fig.savefig(IMG_DIR / "architecture.png", facecolor=PAPER, bbox_inches="tight", pad_inches=0.15)
    plt.close(fig)


def draw_results() -> None:
    answers = _load("commuter_answers.json")
    fig, axes = plt.subplots(2, 2, figsize=(13.2, 8.6), dpi=150)
    panels = (
        (axes[0, 0], "morning_most_empty", "pct_time_empty", "Morning peak: no bikes", "#B03A2E"),
        (axes[0, 1], "morning_most_full", "pct_time_full", "Morning peak: no free docks", "#1F618D"),
        (axes[1, 0], "evening_most_empty", "pct_time_empty", "Evening peak: no bikes", "#B03A2E"),
        (axes[1, 1], "evening_most_full", "pct_time_full", "Evening peak: no free docks", "#1F618D"),
    )
    for ax, key, figure, title, colour in panels:
        rows = answers[key][:8][::-1]
        values = [r[figure] for r in rows]
        bars = ax.barh([station(r["station_name"]) for r in rows], values, color=colour, height=0.66)
        ax.bar_label(bars, labels=[f"{v:.0f}%" for v in values], padding=4, fontsize=9.5, color=INK)
        ax.set_title(title, fontsize=12.5, fontweight="bold", color=INK, loc="left", pad=8)
        ax.set_xlim(0, 75)
        ax.xaxis.set_visible(False)
        ax.tick_params(axis="y", length=0, labelsize=9.5, labelcolor=INK)
        for side in ("top", "right", "bottom", "left"):
            ax.spines[side].set_visible(False)
    fig.text(0.01, 0.012, "Share of peak time, weekdays July 2025 to June 2026. Morning is 07:00 to 09:30, evening 16:30 to 19:00.", fontsize=9.5, color=SOFT)
    fig.tight_layout(rect=(0, 0.035, 1, 1), h_pad=2.2, w_pad=2.5)
    fig.savefig(IMG_DIR / "commuter_reliability.png", facecolor=PAPER)
    plt.close(fig)


if __name__ == "__main__":
    IMG_DIR.mkdir(parents=True, exist_ok=True)
    draw_architecture()
    draw_results()
    print("Drew architecture.png and commuter_reliability.png")
