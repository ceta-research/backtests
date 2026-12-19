#!/usr/bin/env python3
"""
Generate charts for Sector-Adjusted Momentum (Relative Strength) strategy.

Creates cumulative growth and annual returns charts for each eligible exchange,
plus CAGR and max drawdown comparison charts.

Charts are saved to relative-strength/charts/ and must be moved to:
  ts-content-creator/content/_current/momentum-07-relative-strength/blogs/{region}/

Usage:
    cd backtests
    python3 relative-strength/generate_charts.py
"""

import json
import os as _cu_os, sys as _cu_sys
_cu_sys.path.insert(0, _cu_os.path.dirname(_cu_os.path.dirname(_cu_os.path.abspath(__file__))))
from chart_utils import (benchmark_legend, money, money_axis_label, money_formatter, currency_prefix,
                         localize_money_title, is_usd_benchmark_proxy, period_end_years)
import os
import sys

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import matplotlib.ticker as mtick
    import numpy as np
except ImportError:
    print("Error: matplotlib not installed. Run: pip install matplotlib")
    sys.exit(1)

RESULTS_DIR = os.path.join(os.path.dirname(__file__), "results")
CHARTS_DIR = os.path.join(os.path.dirname(__file__), "charts")

STRATEGY_COLOR = "#1565C0"    # Deep blue (precision, signal clarity)
BENCHMARK_COLOR = "#9E9E9E"   # Gray
POSITIVE_COLOR = "#43A047"    # Green
NEGATIVE_COLOR = "#E53935"    # Red

# Exchange label map (key = JSON key used in exchange_comparison.json)
EXCHANGE_LABELS = {
    "NYSE_NASDAQ_AMEX": ("US (NYSE + NASDAQ + AMEX)", "us"),
    "NSE":          ("India (NSE)", "india"),
    "LSE":              ("UK (LSE)", "uk"),
    "XETRA":            ("Germany (XETRA)", "germany"),
    "JPX":              ("Japan (JPX)", "japan"),
    "SHZ_SHH":          ("China (SHZ + SHH)", "china"),
    "HKSE":             ("Hong Kong (HKSE)", "hongkong"),
    "KSC":              ("Korea (KSC)", "korea"),
    "TAI":              ("Taiwan (TAI)", "taiwan"),
    "TSX":              ("Canada (TSX)", "canada"),
    "SIX":              ("Switzerland (SIX)", "switzerland"),
    "STO":              ("Sweden (STO)", "sweden"),
    "SET":              ("Thailand (SET)", "thailand"),
    "JNB":              ("South Africa (JNB)", "southafrica"),
    "OSL":              ("Norway (OSL)", "norway"),
    "MIL":              ("Italy (MIL)", "italy"),
    "SES":              ("Singapore (SES)", "singapore"),
}


def cumulative_growth(returns):
    """Compute cumulative growth index starting at 1.0."""
    curve = [1.0]
    for r in returns:
        curve.append(curve[-1] * (1 + r / 100))
    return curve


def plot_cumulative(data, label, output_path, all_data, key):
    """Cumulative growth chart: Relative Strength vs SPY."""
    annual = data["annual_returns"]
    years = [ar["year"] for ar in annual]
    port_rets = [ar["portfolio"] for ar in annual]
    spy_rets = [ar["spy"] for ar in annual]

    port_curve = cumulative_growth(port_rets)
    spy_curve = cumulative_growth(spy_rets)

    bench_name = data.get("benchmark_name", "S&P 500")
    legend_name = benchmark_legend(all_data, key, name=bench_name)

    x = period_end_years(years, data)
    fig, ax = plt.subplots(figsize=(10, 6))

    ax.plot(x, port_curve, color=STRATEGY_COLOR, linewidth=2.5,
            label=f"Relative Strength  (CAGR: {data['portfolio']['cagr']:.1f}%)")
    ax.plot(x, spy_curve, color=BENCHMARK_COLOR, linewidth=1.8, linestyle="--",
            label=f"{legend_name}  (CAGR: {data['spy']['cagr']:.1f}%)")

    ax.set_title(f"Sector-Adjusted Momentum vs {bench_name}\n{label}",
                 fontsize=14, fontweight="bold", pad=12)
    ax.set_xlabel("Year", fontsize=12)
    ax.set_ylabel("Portfolio Value (" + currency_prefix(data.get("universe")) + "1 Start)", fontsize=12)
    ax.yaxis.set_major_formatter(money_formatter(data.get("universe"), decimals=1))
    ax.legend(fontsize=11)
    ax.grid(True, alpha=0.3, linestyle=":")
    ax.set_xlim(x[0] - 0.5, x[-1] + 0.5)

    stats = data.get("comparison", {})
    down_capture = stats.get("down_capture")
    excess = stats.get("excess_cagr")
    n = data.get("n_periods", 0)
    # B006: divide by total_rebalances, not n_periods. Cash is counted over
    # every rebalance the strategy ran; n_periods counts only the
    # benchmark-priced ones. Fallback keeps pre-B006 result files renderable.
    tr = data.get("total_rebalances") or n
    cash_pct = round(data.get("cash_periods", 0) * 100 / tr, 0) if tr > 0 else 0

    info_text = (
        f"Max Drawdown: {data['portfolio']['max_drawdown']:.1f}%\n"
        f"Down Capture: {down_capture:.1f}%\n"
        f"Excess CAGR: {excess:+.2f}%\n"
        f"Cash periods: {cash_pct:.0f}%"
    )
    ax.text(0.02, 0.97, info_text,
            transform=ax.transAxes, fontsize=9,
            verticalalignment="top", fontfamily="monospace",
            bbox=dict(boxstyle="round,pad=0.4", facecolor="white",
                      edgecolor="lightgray", alpha=0.9))

    plt.tight_layout()
    plt.savefig(output_path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {output_path}")


def plot_annual_returns(data, label, output_path):
    """Annual returns bar chart: Relative Strength vs SPY."""
    annual = data["annual_returns"]
    years = [ar["year"] for ar in annual]
    port_rets = [ar["portfolio"] for ar in annual]
    spy_rets = [ar["spy"] for ar in annual]

    bench_name = data.get("benchmark_name", "S&P 500")

    x = np.arange(len(years))
    width = 0.38

    fig, ax = plt.subplots(figsize=(12, 6))
    ax.bar(x - width / 2, port_rets, width,
           color=[POSITIVE_COLOR if r >= 0 else NEGATIVE_COLOR for r in port_rets],
           alpha=0.85, label="Relative Strength")
    ax.bar(x + width / 2, spy_rets, width,
           color=BENCHMARK_COLOR, alpha=0.6, label=bench_name)

    ax.set_title(f"Annual Returns: Sector-Adjusted Momentum vs {bench_name}\n{label}",
                 fontsize=14, fontweight="bold", pad=12)
    ax.set_xlabel("Year", fontsize=12)
    ax.set_ylabel("Annual Return (%)", fontsize=12)
    ax.yaxis.set_major_formatter(mtick.PercentFormatter())
    ax.set_xticks(x)
    ax.set_xticklabels(years, rotation=45, ha="right", fontsize=9)
    ax.legend(fontsize=11)
    ax.grid(True, alpha=0.3, linestyle=":", axis="y")
    ax.axhline(y=0, color="black", linewidth=0.8)

    plt.tight_layout()
    plt.savefig(output_path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {output_path}")


def measured_span(data):
    """'2013-2025' for a leg whose benchmark priced only part of the run, else None."""
    if not data.get("window_truncated"):
        return None
    start, end = data.get("measured_start"), data.get("measured_end")
    return f"{start[:4]}-{end[:4]}" if start and end else data.get("window_label")


def ranked_legs(all_data):
    """Legs fit to rank across markets, plus a footnote naming the ones left out.

    A leg measured over a shorter window (Norway: its index starts in 2013) does
    not rank against full-window CAGRs and drawdowns.
    """
    legs, cut = {}, []
    for key, data in all_data.items():
        if "error" in data or not data.get("portfolio"):
            continue
        if data.get("window_truncated"):
            label = EXCHANGE_LABELS.get(key, (key, None))[0]
            cut.append(f"{label}, measured {measured_span(data)}")
        else:
            legs[key] = data
    note = ("Not ranked, benchmark covers only part of the window: " + "; ".join(cut) + "."
            if cut else "")
    return legs, note


def full_window(legs):
    """'2000-2025': first and last annual-return year across the ranked legs."""
    years = [ar["year"] for d in legs.values() for ar in d.get("annual_returns") or []]
    return f"{min(years)}-{max(years)}" if years else ""


BENCH_LEGEND = "Benchmark (local index unless noted)"


def usd_benchmark_note(all_data, legs):
    """Footnote naming the ranked legs measured against the S&P 500 in USD (no local index)."""
    names = [EXCHANGE_LABELS.get(k, (k, None))[0] for k in legs
             if is_usd_benchmark_proxy(all_data, k)]
    if not names:
        return ""
    names = names[0] if len(names) == 1 else ", ".join(names[:-1]) + " and " + names[-1]
    return f"{names}: benchmark is the S&P 500 in USD, not a local index."


def add_footnotes(fig, *notes):
    """Footnotes under the figure. Call after tight_layout."""
    text = "\n".join(n for n in notes if n)
    if text:
        fig.text(0.5, -0.01, text, ha="center", va="top", fontsize=9, color="#555555")


def plot_cagr_comparison(all_data, output_path):
    """Horizontal bar chart comparing CAGR across all exchanges."""
    items = []
    legs, cut_note = ranked_legs(all_data)
    for key, data in legs.items():
        label, _ = EXCHANGE_LABELS.get(key, (key, key.lower()))
        cagr = data["portfolio"].get("cagr")
        spy_cagr = data["spy"].get("cagr")
        excess = data["comparison"].get("excess_cagr")
        if cagr is not None:
            items.append((label, cagr, spy_cagr or 0, excess or 0))

    if not items:
        print("  No data for CAGR comparison chart.")
        return

    items.sort(key=lambda x: x[1], reverse=True)
    labels = [i[0] for i in items]
    strategy_cagrs = [i[1] for i in items]
    spy_cagrs = [i[2] for i in items]
    excesses = [i[3] for i in items]

    y = np.arange(len(labels))
    height = 0.35

    fig, ax = plt.subplots(figsize=(11, max(6, len(labels) * 0.55)))
    bars1 = ax.barh(y + height / 2, strategy_cagrs, height,
                    color=STRATEGY_COLOR, alpha=0.85, label="Relative Strength")
    bars2 = ax.barh(y - height / 2, spy_cagrs, height,
                    color=BENCHMARK_COLOR, alpha=0.65, label=BENCH_LEGEND)

    # Annotate excess CAGR
    for i, (bar, exc) in enumerate(zip(bars1, excesses)):
        color = POSITIVE_COLOR if exc >= 0 else NEGATIVE_COLOR
        ax.text(bar.get_width() + 0.1, bar.get_y() + bar.get_height() / 2,
                f"{exc:+.1f}%", va="center", ha="left", fontsize=8, color=color)

    ax.set_title(f"Sector-Adjusted Momentum: CAGR by Exchange ({full_window(legs)})",
                 fontsize=14, fontweight="bold", pad=12)
    ax.set_xlabel("CAGR (%)", fontsize=12)
    ax.set_yticks(y)
    ax.set_yticklabels(labels, fontsize=10)
    ax.xaxis.set_major_formatter(mtick.PercentFormatter())
    ax.legend(fontsize=11)
    ax.grid(True, alpha=0.3, linestyle=":", axis="x")
    ax.axvline(x=0, color="black", linewidth=0.8)

    plt.tight_layout()
    add_footnotes(fig, usd_benchmark_note(all_data, legs), cut_note)
    plt.savefig(output_path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {output_path}")


def plot_drawdown_comparison(all_data, output_path):
    """Bar chart comparing max drawdown across all exchanges."""
    items = []
    legs, cut_note = ranked_legs(all_data)
    for key, data in legs.items():
        label, _ = EXCHANGE_LABELS.get(key, (key, key.lower()))
        maxdd = data["portfolio"].get("max_drawdown")
        spy_dd = data["spy"].get("max_drawdown")
        if maxdd is not None:
            items.append((label, maxdd, spy_dd or 0))

    if not items:
        print("  No data for drawdown comparison chart.")
        return

    items.sort(key=lambda x: x[1])  # Least negative first
    labels = [i[0] for i in items]
    strat_dds = [i[1] for i in items]
    spy_dds = [i[2] for i in items]

    y = np.arange(len(labels))
    height = 0.35

    fig, ax = plt.subplots(figsize=(11, max(6, len(labels) * 0.55)))
    ax.barh(y + height / 2, strat_dds, height,
            color=NEGATIVE_COLOR, alpha=0.75, label="Relative Strength")
    ax.barh(y - height / 2, spy_dds, height,
            color=BENCHMARK_COLOR, alpha=0.5, label=BENCH_LEGEND)

    ax.set_title(f"Sector-Adjusted Momentum: Max Drawdown by Exchange ({full_window(legs)})",
                 fontsize=14, fontweight="bold", pad=12)
    ax.set_xlabel("Max Drawdown (%)", fontsize=12)
    ax.set_yticks(y)
    ax.set_yticklabels(labels, fontsize=10)
    ax.xaxis.set_major_formatter(mtick.PercentFormatter())
    ax.legend(fontsize=11)
    ax.grid(True, alpha=0.3, linestyle=":", axis="x")

    plt.tight_layout()
    add_footnotes(fig, usd_benchmark_note(all_data, legs), cut_note)
    plt.savefig(output_path, dpi=150, bbox_inches="tight")
    plt.close()
    print(f"  Saved: {output_path}")


def main():
    os.makedirs(CHARTS_DIR, exist_ok=True)

    # Load exchange comparison results
    comparison_path = os.path.join(RESULTS_DIR, "exchange_comparison.json")
    if not os.path.exists(comparison_path):
        print(f"Error: {comparison_path} not found. Run backtest.py --global first.")
        sys.exit(1)

    with open(comparison_path) as f:
        all_data = json.load(f)

    print(f"Loaded results for {len(all_data)} exchanges.")
    print(f"Charts will be saved to: {CHARTS_DIR}\n")

    # Per-exchange charts
    for key, data in all_data.items():
        if "error" in data or not data.get("annual_returns"):
            print(f"  Skipping {key}: no data or error")
            continue

        label, slug = EXCHANGE_LABELS.get(key, (key, key.lower().replace("_", "")))
        print(f"Generating charts for {key} ({label})...")

        cum_path = os.path.join(CHARTS_DIR, f"1_{slug}_cumulative_growth.png")
        bar_path = os.path.join(CHARTS_DIR, f"2_{slug}_annual_returns.png")

        plot_cumulative(data, label, cum_path, all_data, key)
        plot_annual_returns(data, label, bar_path)

    print("\nGenerating comparison charts...")

    cagr_path = os.path.join(CHARTS_DIR, "1_comparison_cagr.png")
    dd_path = os.path.join(CHARTS_DIR, "2_comparison_drawdown.png")

    plot_cagr_comparison(all_data, cagr_path)
    plot_drawdown_comparison(all_data, dd_path)

    print(f"\nDone. Move charts from {CHARTS_DIR}/ to the matching blog directories:")
    print("  ts-content-creator/content/_current/momentum-07-relative-strength/blogs/{{region}}/")
    print("\nRemember: use 'mv' not 'cp' to avoid orphan files in the backtests repo.")


if __name__ == "__main__":
    main()
