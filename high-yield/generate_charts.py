#!/usr/bin/env python3
"""
Generate charts for High Dividend Yield Quality backtest results.

Reads results/exchange_comparison.json and generates:
- Cumulative growth charts (per exchange)
- Annual returns bar charts (per exchange)
- CAGR comparison across exchanges

Usage:
    cd backtests
    python3 high-yield/generate_charts.py
"""

import json
import os
import sys

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np


SCRIPT_DIR = os.path.dirname(os.path.abspath(__file__))
# Run as `python3 high-yield/generate_charts.py` from the backtests root, so
# sys.path[0] is THIS directory; the shared helper lives one level up.
sys.path.insert(0, os.path.dirname(SCRIPT_DIR))
from chart_utils import (benchmark_label, benchmark_legend, currency_prefix, localize_money_title, money,
                         money_axis_label, money_formatter, comparison_legend, has_cagrs, not_ranked_lines,
                         own_index_handles, own_index_verdict, style_own_index_bars)

RESULTS_DIR = os.path.join(SCRIPT_DIR, "results")
CHARTS_DIR = os.path.join(SCRIPT_DIR, "charts")

EXCHANGE_LABELS = {
    "NYSE_NASDAQ_AMEX": "US", "NSE": "India", "XETRA": "Germany",
    "STO": "Sweden", "TSX": "Canada", "SHZ_SHH": "China",
    "HKSE": "Hong Kong", "JPX": "Japan", "LSE": "UK", "ASX": "Australia",
    "KSC": "Korea", "SAO": "Brazil", "SIX": "Switzerland",
    "TAI": "Taiwan", "SET": "Thailand", "SGX": "Singapore",
    "SAU": "Saudi Arabia", "JNB": "South Africa",
}


def load_results():
    path = os.path.join(RESULTS_DIR, "exchange_comparison.json")
    if not os.path.exists(path):
        print(f"Results not found at {path}")
        print("Run: python3 high-yield/backtest.py --global --output results/exchange_comparison.json")
        sys.exit(1)
    with open(path) as f:
        return json.load(f)


def plot_cumulative(data, exchange_key, label, bench_label="S&P 500"):
    annual = data.get("annual_returns", [])
    if not annual:
        return

    years = [a["year"] for a in annual]
    port_vals = [1.0]
    spy_vals = [1.0]
    for a in annual:
        port_vals.append(port_vals[-1] * (1 + a["portfolio"] / 100))
        spy_vals.append(spy_vals[-1] * (1 + a["spy"] / 100))

    fig, ax = plt.subplots(figsize=(10, 6))
    ax.plot(years + [years[-1] + 1], port_vals, "b-", linewidth=2, label="High Yield Quality")
    ax.plot(years + [years[-1] + 1], spy_vals, "r--", linewidth=1.5, label=bench_label)
    ax.set_title(f"High Dividend Yield Quality: Cumulative Growth ({label})", fontsize=14)
    ax.set_xlabel("Year")
    ax.set_ylabel("Growth of " + currency_prefix(exchange_key) + "1")
    ax.legend()
    ax.grid(True, alpha=0.3)
    ax.yaxis.set_major_formatter(money_formatter(exchange_key, decimals=1))

    os.makedirs(CHARTS_DIR, exist_ok=True)
    slug = label.lower().replace(" ", "_")
    path = os.path.join(CHARTS_DIR, f"1_{slug}_cumulative_growth.png")
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"  Saved {path}")


def plot_annual(data, exchange_key, label, bench_label="S&P 500"):
    annual = data.get("annual_returns", [])
    if not annual:
        return

    years = [str(a["year"]) for a in annual]
    port_ret = [a["portfolio"] for a in annual]
    spy_ret = [a["spy"] for a in annual]

    x = np.arange(len(years))
    width = 0.35

    fig, ax = plt.subplots(figsize=(12, 6))
    ax.bar(x - width/2, port_ret, width, label="High Yield Quality", color="#2196F3")
    ax.bar(x + width/2, spy_ret, width, label=bench_label, color="#FF5722", alpha=0.7)
    ax.set_title(f"High Dividend Yield Quality: Annual Returns ({label})", fontsize=14)
    ax.set_xlabel("Year")
    ax.set_ylabel("Return (%)")
    ax.set_xticks(x)
    ax.set_xticklabels(years, rotation=45, ha="right")
    ax.legend()
    ax.grid(True, alpha=0.3, axis="y")
    ax.axhline(y=0, color="black", linewidth=0.5)

    os.makedirs(CHARTS_DIR, exist_ok=True)
    slug = label.lower().replace(" ", "_")
    path = os.path.join(CHARTS_DIR, f"2_{slug}_annual_returns.png")
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"  Saved {path}")


def plot_cagr_comparison(all_results):
    keys = [k for k, v in sorted(all_results.items()) if "error" not in v and has_cagrs(v)]
    exchanges = [EXCHANGE_LABELS.get(k, k) for k in keys]
    cagrs = [all_results[k]["portfolio"]["cagr"] for k in keys]
    verdicts = [own_index_verdict(all_results, k) for k in keys]

    if not exchanges:
        return

    fig, ax = plt.subplots(figsize=(10, max(6, len(exchanges) * 0.4)))
    y_pos = np.arange(len(exchanges))
    bars = ax.barh(y_pos, cagrs, height=0.6, alpha=0.85)
    style_own_index_bars(bars, verdicts)
    comparison_legend(ax, own_index_handles(verdicts))
    ax.set_yticks(y_pos)
    ax.set_yticklabels(exchanges)
    ax.set_xlabel("CAGR (%)")
    ax.set_title("High Dividend Yield Quality: CAGR by Exchange", fontsize=14)
    ax.grid(True, alpha=0.3, axis="x")

    for i, v in enumerate(cagrs):
        ax.text(v + 0.2, i, f"{v:.1f}%", va="center", fontsize=9)

    os.makedirs(CHARTS_DIR, exist_ok=True)
    fig.tight_layout()
    notes = not_ranked_lines(all_results, keys, verdicts)
    if notes:
        fig.text(0.5, -0.01, "\n".join(notes), ha="center", va="top", fontsize=8, color="#555555")
    path = os.path.join(CHARTS_DIR, "3_comparison_cagr.png")
    fig.savefig(path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"  Saved {path}")


US_KEYS = ("US_MAJOR", "NYSE_NASDAQ_AMEX")


def _bench_series(entry):
    """The benchmark series an entry actually stores, as a comparable tuple."""
    return tuple((a["year"], a.get("spy")) for a in (entry or {}).get("annual_returns") or [])


def main():
    print("Generating High Yield Quality charts...")
    all_results = load_results()

    # Not every entry in this file came from the local-benchmark rerun: SAO and
    # ASX still hold the older run whose "spy" series IS the S&P 500 (identical
    # to US_MAJOR's, to the cent). For those the hardcoded "S&P 500" is the
    # TRUE label, and printing "Bovespa"/"ASX 200" over an S&P 500 line would
    # be worse than leaving it alone (see scripts/classify_chart_bug.py).
    # The series decides, never the stamp, and never a hardcoded exchange list:
    # rerun those exchanges and the series diverges, so the local label starts
    # flowing through here on its own.
    us_series = {_bench_series(all_results[k]) for k in US_KEYS
                 if isinstance(all_results.get(k), dict)}
    us_series.discard(())

    for key, data in all_results.items():
        if "error" in data or not data.get("portfolio"):
            continue
        label = EXCHANGE_LABELS.get(key, key)
        bench = benchmark_label(all_results, key)
        if _bench_series(data) in us_series:
            bench = "S&P 500"
        print(f"\n  {label} ({key}) vs {bench}:")
        plot_cumulative(data, key, label, benchmark_legend(all_results, key, name=bench))
        plot_annual(data, key, label, bench)

    print("\n  Comparison:")
    plot_cagr_comparison(all_results)
    print(f"\nAll charts saved to {CHARTS_DIR}/")


if __name__ == "__main__":
    main()
