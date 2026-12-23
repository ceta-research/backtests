#!/usr/bin/env python3
"""
Generate charts for PEAD event study.

Produces 3 charts:
  1. CAR by window bar chart (US beats vs misses)
  2. Quintile heatmap (Q1-Q5 across windows)
  3. Exchange comparison bar chart (beats T+63 sorted)

Usage:
    python3 pead/generate_charts.py
    python3 pead/generate_charts.py --output <dir>
"""

import glob
import json
import os
import argparse
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from chart_utils import add_footnotes, comparable_markets

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import numpy as np


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------
RESULTS_DIR = os.path.join(os.path.dirname(__file__), "results")
DEFAULT_OUTPUT = os.path.join(os.path.dirname(__file__), "charts")

EXCHANGE_LABELS = {
    "NYSE_NASDAQ_AMEX": "US",
    "TSX": "Canada", "TSX_TSXV": "Canada",
    "LSE": "UK",
    "JPX": "Japan",
    "NSE": "India",
    "XETRA": "Germany",
    "SHZ_SHH": "China",
    "KSC": "Korea",
    "STO": "Sweden",
    "HKSE": "Hong Kong",
    "ASX": "Australia",
    "SAO": "Brazil",
    "SIX": "Switzerland",
    "TAI": "Taiwan", "TAI_TWO": "Taiwan",
    "SET": "Thailand",
    "OSL": "Norway",
}

# Colour palette (colour-blind friendly)
COL_BEAT = "#2563eb"   # blue
COL_MISS = "#dc2626"   # red
COL_POS  = "#16a34a"   # green
COL_NEG  = "#dc2626"   # red
COL_NEUTRAL = "#9ca3af"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def load_us_data():
    path = os.path.join(RESULTS_DIR, "pead_NYSE_NASDAQ_AMEX.json")
    if not os.path.exists(path):
        path = os.path.join(RESULTS_DIR, "pead_US_MAJOR.json")
    with open(path) as f:
        return json.load(f)


def load_comparison():
    path = os.path.join(RESULTS_DIR, "exchange_comparison.json")
    with open(path) as f:
        return json.load(f)


def ensure_output(output_dir):
    os.makedirs(output_dir, exist_ok=True)


def save(fig, output_dir, filename):
    path = os.path.join(output_dir, filename)
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"  Saved: {path}")
    return path


# ---------------------------------------------------------------------------
# Chart 1: CAR by window — beats vs misses (US)
# ---------------------------------------------------------------------------
def chart_car_by_window(us_data, output_dir):
    """Grouped bar chart: beats and misses CAR at each event window."""
    windows = ["T+1", "T+5", "T+21", "T+63"]
    keys    = ["car_1d", "car_5d", "car_21d", "car_63d"]

    beats  = [us_data["car_metrics"]["positive"][k]["mean"] for k in keys]
    misses = [us_data["car_metrics"]["negative"][k]["mean"] for k in keys]

    x = np.arange(len(windows))
    width = 0.35

    fig, ax = plt.subplots(figsize=(9, 5))

    rects1 = ax.bar(x - width / 2, beats,  width, color=COL_BEAT, label="Beats")
    rects2 = ax.bar(x + width / 2, misses, width, color=COL_MISS, label="Misses")

    # Zero line
    ax.axhline(0, color="black", linewidth=0.8, linestyle="--", alpha=0.5)

    # Value labels
    for rect in rects1:
        v = rect.get_height()
        ax.text(rect.get_x() + rect.get_width() / 2, v + 0.03 if v >= 0 else v - 0.1,
                f"{v:+.2f}%", ha="center", va="bottom" if v >= 0 else "top",
                fontsize=8, color=COL_BEAT, fontweight="bold")
    for rect in rects2:
        v = rect.get_height()
        ax.text(rect.get_x() + rect.get_width() / 2, v + 0.03 if v >= 0 else v - 0.1,
                f"{v:+.2f}%", ha="center", va="bottom" if v >= 0 else "top",
                fontsize=8, color=COL_MISS, fontweight="bold")

    ax.set_xticks(x)
    ax.set_xticklabels(windows)
    ax.set_ylabel("Mean CAR vs SPY (%)")
    ax.set_title("Post-Earnings Drift: US Beats vs Misses (MOC Entry)\n"
                 f"(NYSE+NASDAQ+AMEX, 2000–2025, N={us_data['car_metrics']['overall']['n_events']:,})",
                 fontsize=11, fontweight="bold")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)

    fig.text(0.99, 0.01, "Data: Ceta Research (FMP warehouse) · cetaresearch.com",
             ha="right", va="bottom", fontsize=7, color="gray")

    return save(fig, output_dir, "1_us_car_by_window.png")


# ---------------------------------------------------------------------------
# Chart 2: Quintile heatmap (US, all windows)
# ---------------------------------------------------------------------------
def chart_quintile_heatmap(us_data, output_dir):
    """Heatmap of mean CAR by quintile (rows) and window (columns)."""
    qa = us_data.get("quintile_analysis", {})
    if not qa:
        print("  Skipping quintile heatmap — no quintile_analysis in results")
        return

    quintiles = ["Q1", "Q2", "Q3", "Q4", "Q5"]
    keys_map  = {"T+1": "car_1d", "T+5": "car_5d", "T+21": "car_21d", "T+63": "car_63d"}
    windows   = list(keys_map.keys())

    matrix = []
    for q in quintiles:
        row = []
        for w, k in keys_map.items():
            row.append(qa.get(q, {}).get(k, 0.0))
        matrix.append(row)

    data = np.array(matrix, dtype=float)

    fig, ax = plt.subplots(figsize=(7, 5))

    # Symmetric colour scale
    vmax = max(abs(data.min()), abs(data.max()))
    im = ax.imshow(data, cmap="RdYlGn", aspect="auto",
                   vmin=-vmax, vmax=vmax)

    ax.set_xticks(range(len(windows)))
    ax.set_xticklabels(windows)
    ax.set_yticks(range(len(quintiles)))
    ax.set_yticklabels(["Q1 (worst misses)", "Q2", "Q3", "Q4", "Q5 (biggest beats)"])

    # Annotations
    for i in range(len(quintiles)):
        for j in range(len(windows)):
            v = data[i, j]
            colour = "white" if abs(v) > vmax * 0.6 else "black"
            ax.text(j, i, f"{v:+.2f}%", ha="center", va="center",
                    fontsize=9, color=colour, fontweight="bold")

    plt.colorbar(im, ax=ax, label="Mean CAR (%)")
    ax.set_title("PEAD Quintile Heatmap — US\n"
                 "(NYSE+NASDAQ+AMEX, T+63 CAR by surprise quintile)",
                 fontsize=11, fontweight="bold")

    fig.text(0.99, 0.01, "Data: Ceta Research (FMP warehouse) · cetaresearch.com",
             ha="right", va="bottom", fontsize=7, color="gray")

    return save(fig, output_dir, "2_us_quintile_heatmap.png")


# ---------------------------------------------------------------------------
# Chart 3: Exchange comparison bar chart (beats T+63)
# ---------------------------------------------------------------------------
def chart_exchange_comparison(comparison_data, output_dir):
    """Horizontal bar chart of beats CAR at T+63, sorted by magnitude."""
    # ⚠️ Do NOT source this chart from exchange_comparison.json. That file is the
    # superseded March run AND it benchmarks SIX/OSL/SET/STO against SPY, which flips
    # the sign on Thailand (-2.85 vs +1.05 under ^SET.BK) and Switzerland (-1.30 vs
    # +0.82 under ^SSMI). It also carries no US row and includes ASX/SAO. Read the
    # canonical per-exchange files instead.
    #
    # Withdrawn 2026-08-29: LSE and XETRA universes are majority non-domestic
    # (binding check: LSE 31.7% home / 36.8% US, XETRA 39.3% / 36.4%), so a per-leg
    # CAR against a GBP/EUR national index measures domicile mix, not drift.
    # ASX and SAO are excluded from the study for adjClose data quality.
    # See docs/sessions/completed/2026-08-29/EVENT_STUDY_DIRECTION_SWEEP.md
    EXCLUDED = {"LSE", "XETRA", "ASX", "SAO"}

    results = {}
    for path in sorted(glob.glob(os.path.join(RESULTS_DIR, "pead_*.json"))):
        ex_key = os.path.basename(path)[len("pead_"):-len(".json")]
        if ex_key in EXCLUDED:
            continue
        with open(path) as fh:
            results[ex_key] = json.load(fh)
    markets, note = comparable_markets(results)
    if not markets:
        return

    rows = []
    for ex_key, d in markets.items():
        label = EXCHANGE_LABELS.get(ex_key, ex_key)
        val   = d["car_metrics"]["positive"]["car_63d"]["mean"]
        rows.append((label, val))

    # Sort descending
    rows.sort(key=lambda x: x[1], reverse=True)
    labels = [r[0] for r in rows]
    vals   = [r[1] for r in rows]
    colours = [COL_POS if v >= 0 else COL_NEG for v in vals]

    fig, ax = plt.subplots(figsize=(9, 6))
    y = np.arange(len(labels))

    bars = ax.barh(y, vals, color=colours, height=0.6)

    ax.axvline(0, color="black", linewidth=0.8, linestyle="--", alpha=0.5)

    # Scale the label gap and the axis padding to the data range. A fixed 0.05
    # gap runs labels into the y-tick labels once the bars get long.
    span = (max(vals) - min(vals)) or 1.0
    gap  = span * 0.02
    ax.set_xlim(min(min(vals), 0) - span * 0.18, max(max(vals), 0) + span * 0.18)

    for bar, v in zip(bars, vals):
        x_pos = v + gap if v >= 0 else v - gap
        ha    = "left" if v >= 0 else "right"
        ax.text(x_pos, bar.get_y() + bar.get_height() / 2,
                f"{v:+.2f}%", va="center", ha=ha, fontsize=8, fontweight="bold",
                color=COL_POS if v >= 0 else COL_NEG)

    ax.set_yticks(y)
    ax.set_yticklabels(labels)
    ax.set_xlabel("Beats Mean CAR at T+63 (%)")
    ax.set_title(f"Post-Earnings Drift, Beats at T+63: {len(rows)} Global Exchanges\n"
                 "(MOC entry, local index benchmarks, 2000-2025. UK and Germany "
                 "withdrawn: majority non-domestic universes)",
                 fontsize=11, fontweight="bold")
    ax.grid(axis="x", alpha=0.3)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)

    pos_patch = mpatches.Patch(color=COL_POS, label="Positive drift")
    neg_patch = mpatches.Patch(color=COL_NEG, label="Negative drift / reversal")
    # Rows sort descending, so the most-negative row sits at the TOP (bar runs left)
    # and the most-positive at the BOTTOM (bar runs right). That always leaves the
    # upper-right and lower-left quadrants free; pick whichever is wider.
    legend_loc = "upper right" if max(vals) > abs(min(vals)) else "lower left"
    ax.legend(handles=[pos_patch, neg_patch], loc=legend_loc, fontsize=8,
              framealpha=0.95)

    fig.text(0.99, 0.01, "Data: Ceta Research (FMP warehouse) · cetaresearch.com",
             ha="right", va="bottom", fontsize=7, color="gray")

    add_footnotes(fig, note)
    return save(fig, output_dir, "3_global_exchange_comparison.png")


# ---------------------------------------------------------------------------
# Chart 4+: Regional CAR by window charts (India, Canada, Japan, China, Taiwan)
# ---------------------------------------------------------------------------
def chart_regional_car(exchange_key, label, benchmark_label, output_dir, filename):
    """Grouped bar chart: beats and misses CAR at each event window for a given exchange."""
    path = os.path.join(RESULTS_DIR, f"pead_{exchange_key}.json")
    if not os.path.exists(path):
        print(f"  Skipping {label} — file not found: {path}")
        return

    with open(path) as f:
        data = json.load(f)

    windows = ["T+1", "T+5", "T+21", "T+63"]
    keys    = ["car_1d", "car_5d", "car_21d", "car_63d"]

    beats  = [data["car_metrics"]["positive"][k]["mean"] for k in keys]
    misses = [data["car_metrics"]["negative"][k]["mean"] for k in keys]

    x = np.arange(len(windows))
    width = 0.35

    fig, ax = plt.subplots(figsize=(9, 5))

    rects1 = ax.bar(x - width / 2, beats,  width, color=COL_BEAT, label="Beats")
    rects2 = ax.bar(x + width / 2, misses, width, color=COL_MISS, label="Misses")

    ax.axhline(0, color="black", linewidth=0.8, linestyle="--", alpha=0.5)

    for rect in rects1:
        v = rect.get_height()
        ax.text(rect.get_x() + rect.get_width() / 2, v + 0.05 if v >= 0 else v - 0.15,
                f"{v:+.2f}%", ha="center", va="bottom" if v >= 0 else "top",
                fontsize=8, color=COL_BEAT, fontweight="bold")
    for rect in rects2:
        v = rect.get_height()
        ax.text(rect.get_x() + rect.get_width() / 2, v + 0.05 if v >= 0 else v - 0.15,
                f"{v:+.2f}%", ha="center", va="bottom" if v >= 0 else "top",
                fontsize=8, color=COL_MISS, fontweight="bold")

    ax.set_xticks(x)
    ax.set_xticklabels(windows)
    ax.set_ylabel(f"Mean CAR vs {benchmark_label} (%)")
    n_total = data.get("n_total_events", "")
    period  = data.get("period", "2000–2025")
    ax.set_title(f"Post-Earnings Drift: {label} Beats vs Misses\n"
                 f"({label}, {period}, N={n_total:,})",
                 fontsize=11, fontweight="bold")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)

    fig.text(0.99, 0.01, "Data: Ceta Research (FMP warehouse) · cetaresearch.com",
             ha="right", va="bottom", fontsize=7, color="gray")

    return save(fig, output_dir, filename)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    parser = argparse.ArgumentParser(description="Generate PEAD charts")
    parser.add_argument("--output", default=DEFAULT_OUTPUT,
                        help="Output directory for chart images")
    args = parser.parse_args()

    ensure_output(args.output)

    print("Loading data...")
    us_data    = load_us_data()
    comparison = load_comparison()

    print("Generating charts...")
    chart_car_by_window(us_data, args.output)
    chart_quintile_heatmap(us_data, args.output)
    chart_exchange_comparison(comparison, args.output)

    # Regional charts (local currency benchmarks)
    chart_regional_car("NSE",   "India",  "Sensex",        args.output, "1_india_car_by_window.png")
    chart_regional_car("TSX_TSXV",  "Canada", "TSX Composite", args.output, "1_canada_car_by_window.png")
    chart_regional_car("JPX",       "Japan",  "Nikkei 225",    args.output, "1_japan_car_by_window.png")
    chart_regional_car("SHZ_SHH",   "China",  "SSE Composite", args.output, "1_china_car_by_window.png")
    chart_regional_car("TAI_TWO",   "Taiwan", "TAIEX",         args.output, "1_taiwan_car_by_window.png")

    print(f"\nDone. Charts saved to: {args.output}/")


if __name__ == "__main__":
    main()
