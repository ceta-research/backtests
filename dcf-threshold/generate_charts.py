#!/usr/bin/env python3
"""
Generate charts for DCF Threshold backtest results.

Generates PNG charts from backtests/dcf-threshold/results/exchange_comparison.json.
The generator reads returns_*.json files only when there is no comparison file.
To redraw one market, write its rerun to dcf-threshold/results/returns_<KEY>.json, <KEY>
as in the comparison file, then fold in that market alone (a full rebuild would also add the
older files kept under country names, such as returns_uk.json beside LSE):
    python3 scripts/rebuild_comparison.py dcf-threshold --only LSE

Usage:
    python3 dcf-threshold/generate_charts.py
    python3 dcf-threshold/generate_charts.py --results-dir path/to/results
    python3 dcf-threshold/generate_charts.py --output-dir path/to/charts
    python3 dcf-threshold/generate_charts.py --exchange NYSE_NASDAQ_AMEX
"""

import argparse
import os as _cu_os, sys as _cu_sys
_cu_sys.path.insert(0, _cu_os.path.dirname(_cu_os.path.dirname(_cu_os.path.abspath(__file__))))
from chart_utils import (currency_code, localize_money_title, money, money_axis_label,
                         money_formatter, period_end_years, cagr_keys, sp500_keys, sp500_cagr, sp500_excess,
                         style_sp500_comparison, hatch_unranked, add_footnotes, unranked_note)
import json
import os
import sys

STRATEGY_NAME = "DCF Threshold"
STRATEGY_COLOR = "#1a6faf"   # deep blue (value theme)
SPY_COLOR = "#ff7f0e"        # orange

EXCHANGE_LABELS = {
    "NYSE_NASDAQ_AMEX": "United States",
    "BSE_NSE":          "India",   # results still key India as BSE_NSE
    "NSE":          "India",
    "JPX":              "Japan",
    "LSE":              "United Kingdom",
    "SHZ_SHH":          "China",
    "HKSE":             "Hong Kong",
    "TAI_TWO":          "Taiwan",
    "SET":              "Thailand",
    "XETRA":            "Germany",
    "KSC":              "South Korea",
    "TSX":              "Canada",
    "STO":              "Sweden",
    "SIX":              "Switzerland",
    "SES":              "Singapore",
    "JNB":              "South Africa",
}

EXCHANGE_COLORS = {
    "NYSE_NASDAQ_AMEX": "#1f77b4",
    "BSE_NSE":          "#e07b39",
    "NSE":          "#e07b39",
    "JPX":              "#e74c3c",
    "LSE":              "#8e44ad",
    "SHZ_SHH":          "#c0392b",
    "HKSE":             "#16a085",
    "TAI_TWO":          "#27ae60",
    "SET":              "#f39c12",
    "XETRA":            "#2980b9",
    "KSC":              "#8e44ad",
    "TSX":              "#c0392b",
    "STO":              "#17a589",
    "SIX":              "#7f8c8d",
    "SES":              "#d35400",
    "JNB":              "#2e4057",
}


def load_results(results_dir):
    """Load the comparison or fall back to individual market results."""
    results = {}
    comp_path = os.path.join(results_dir, "exchange_comparison.json")
    if os.path.exists(comp_path):
        with open(comp_path) as f:
            return json.load(f)

    for fname in sorted(os.listdir(results_dir)):
        if fname.startswith("returns_") and fname.endswith(".json"):
            exchange = fname[len("returns_"):-len(".json")]
            with open(os.path.join(results_dir, fname)) as f:
                results[exchange] = json.load(f)

    return results


def generate_cumulative_chart(exchange, result, output_dir):
    """Generate cumulative growth chart for one exchange."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
        import matplotlib.ticker as mticker
    except ImportError:
        print("matplotlib not installed. Run: pip install matplotlib")
        return None

    annual = result.get("annual_returns", [])
    if not annual:
        return None

    years = [a["year"] for a in annual]
    port_ret = [a["portfolio"] / 100 for a in annual]
    spy_ret = [a["spy"] / 100 for a in annual]

    # Build cumulative series
    port_cum = [1.0]
    spy_cum = [1.0]
    for pr, sr in zip(port_ret, spy_ret):
        port_cum.append(port_cum[-1] * (1 + pr))
        spy_cum.append(spy_cum[-1] * (1 + sr))

    x_labels = [str(y) for y in period_end_years(years)]
    label = EXCHANGE_LABELS.get(exchange, exchange)
    color = EXCHANGE_COLORS.get(exchange, STRATEGY_COLOR)

    fig, ax = plt.subplots(figsize=(10, 6))
    ax.plot(range(len(port_cum)), port_cum, color=color, linewidth=2, label=STRATEGY_NAME)
    ax.plot(range(len(spy_cum)), spy_cum, color=SPY_COLOR, linewidth=2,
            linestyle="--", label="S&P 500 (SPY)")

    ax.set_xticks(range(len(x_labels)))
    ax.set_xticklabels(x_labels, rotation=45, ha="right", fontsize=9)
    ax.yaxis.set_major_formatter(money_formatter(exchange, decimals=1))
    ax.set_title(localize_money_title(
                     f"{STRATEGY_NAME}: Cumulative Growth — {label}\n$1 invested, 2000–2025",
                     exchange),
                 fontsize=13, pad=12)
    ax.set_ylabel(money_axis_label(exchange))
    ax.legend()
    ax.grid(axis="y", alpha=0.3)

    # Annotate final values
    ax.annotate(money(port_cum[-1], exchange, decimals=2), xy=(len(port_cum) - 1, port_cum[-1]),
                fontsize=9, color=color, ha="left", va="bottom")
    # Every exchange here was run against SPY, which is USD, not local money.
    ccy = currency_code(exchange)
    spy_end = f"${spy_cum[-1]:,.2f}" if ccy == "USD" else f"US${spy_cum[-1]:,.2f}"
    ax.annotate(spy_end, xy=(len(spy_cum) - 1, spy_cum[-1]),
                fontsize=9, color=SPY_COLOR, ha="left", va="top")
    if ccy and ccy != "USD":
        fig.text(0.5, -0.01, f"Strategy returns in {ccy}; S&P 500 (SPY) benchmark in USD",
                 ha="center", fontsize=8, color="#7f8c8d")

    fig.tight_layout()
    out_path = os.path.join(output_dir, f"1_{exchange.lower()}_cumulative_growth.png")
    fig.savefig(out_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"  Saved: {out_path}")
    return out_path


def generate_annual_returns_chart(exchange, result, output_dir):
    """Generate annual returns bar chart for one exchange."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return None

    annual = result.get("annual_returns", [])
    if not annual:
        return None

    years = [a["year"] for a in annual]
    port_ret = [a["portfolio"] for a in annual]
    spy_ret = [a["spy"] for a in annual]

    label = EXCHANGE_LABELS.get(exchange, exchange)
    color = EXCHANGE_COLORS.get(exchange, STRATEGY_COLOR)
    x = range(len(years))
    width = 0.4

    fig, ax = plt.subplots(figsize=(12, 5))
    ax.bar([i - width/2 for i in x], port_ret, width, label=STRATEGY_NAME,
           color=color, alpha=0.85)
    ax.bar([i + width/2 for i in x], spy_ret, width, label="S&P 500 (SPY)",
           color=SPY_COLOR, alpha=0.85)

    ax.axhline(0, color="black", linewidth=0.5)
    ax.set_xticks(list(x))
    ax.set_xticklabels([str(y) for y in years], rotation=45, ha="right", fontsize=9)
    ax.yaxis.set_major_formatter(lambda x, _: f"{x:.0f}%")
    ax.set_title(f"{STRATEGY_NAME}: Annual Returns — {label}", fontsize=13, pad=12)
    ax.set_ylabel("Annual Return (%)")
    ax.legend()
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()

    out_path = os.path.join(output_dir, f"2_{exchange.lower()}_annual_returns.png")
    fig.savefig(out_path, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"  Saved: {out_path}")
    return out_path


def generate_comparison_chart(all_results, output_dir):
    """Generate CAGR and drawdown comparison charts across exchanges."""
    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt
    except ImportError:
        return

    keys = sp500_keys(all_results)   # the S&P 500 ranking leaves out truncated legs and ones on another S&P 500 CAGR
    if len(keys) >= 2:
        cagr_comparison_chart(plt, all_results, keys, output_dir)
    keys = cagr_keys(all_results)
    if len(keys) >= 2:
        drawdown_comparison_chart(plt, all_results, keys, output_dir)


def labels_and_colours(keys):
    return [EXCHANGE_LABELS.get(k, k) for k in keys], [EXCHANGE_COLORS.get(k, STRATEGY_COLOR) for k in keys]


def cagr_comparison_chart(plt, all_results, keys, output_dir):
    labels, _ = labels_and_colours(keys)
    port_cagr = [all_results[k]["portfolio"]["cagr"] for k in keys]
    spy = sp500_cagr(all_results)
    excess = [sp500_excess(all_results, k, spy) for k in keys]

    x = range(len(labels))
    width = 0.28
    fig, ax = plt.subplots(figsize=(14, 6))
    # one strategy colour: exchange colours would clash with the verdict colours of the excess bars
    ax.bar([i - width for i in x], port_cagr, width, label=STRATEGY_NAME,
           color=STRATEGY_COLOR, alpha=0.85)
    ax.bar([i for i in x], [spy] * len(labels), width, label="SPY",
           color=SPY_COLOR, alpha=0.75)
    bars = ax.bar([i + width for i in x], excess, width, alpha=0.85)
    handles, _ = ax.get_legend_handles_labels()
    handles.extend(style_sp500_comparison(ax, bars, all_results, keys))

    ax.axhline(0, color="black", linewidth=0.5)
    ax.set_xticks(list(x))
    ax.set_xticklabels(labels, rotation=45, ha="right", fontsize=9)
    ax.set_title(f"{STRATEGY_NAME}: CAGR Comparison Across Exchanges (2000–2025)",
                 fontsize=13, pad=12)
    ax.set_ylabel("CAGR (%)")
    ax.legend(handles=handles, loc="upper right", ncol=2, fontsize=9,
              title="Third bar of each market: excess CAGR over SPY", title_fontsize=9)
    ax.grid(axis="y", alpha=0.3)
    fig.tight_layout()
    out1 = os.path.join(output_dir, "1_comparison_cagr.png")
    fig.savefig(out1, dpi=150, bbox_inches="tight")
    plt.close(fig)
    print(f"  Saved: {out1}")


def drawdown_comparison_chart(plt, all_results, keys, output_dir):
    labels, colors = labels_and_colours(keys)
    x = range(len(labels))
    width = 0.28
    port_dd = [all_results[k]["portfolio"]["max_drawdown"] for k in keys]
    spy_dd = [all_results[k]["spy"]["max_drawdown"] for k in keys]

    fig2, ax2 = plt.subplots(figsize=(14, 5))
    bars = ax2.bar([i - width/2 for i in x], port_dd, width, label=STRATEGY_NAME,
                   color=colors, alpha=0.85)
    hatch_unranked(bars, all_results, keys, against_spy=True)
    add_footnotes(fig2, unranked_note(k for k in keys if currency_code(k) != "USD"))
    ax2.bar([i + width/2 for i in x], spy_dd, width, label="SPY",
            color=SPY_COLOR, alpha=0.75)

    ax2.set_xticks(list(x))
    ax2.set_xticklabels(labels, rotation=45, ha="right", fontsize=9)
    ax2.set_title(f"{STRATEGY_NAME}: Max Drawdown Comparison Across Exchanges",
                  fontsize=13, pad=12)
    ax2.set_ylabel("Max Drawdown (%)")
    ax2.legend()
    ax2.grid(axis="y", alpha=0.3)
    fig2.tight_layout()
    out2 = os.path.join(output_dir, "2_comparison_drawdown.png")
    fig2.savefig(out2, dpi=150, bbox_inches="tight")
    plt.close(fig2)
    print(f"  Saved: {out2}")


def main():
    parser = argparse.ArgumentParser(description=f"Generate {STRATEGY_NAME} backtest charts")
    parser.add_argument("--results-dir", default=None,
                        help="Path to results directory (default: dcf-threshold/results/)")
    parser.add_argument("--output-dir", default=None,
                        help="Chart directory (default: --results-dir if given, else dcf-threshold/charts/)")
    parser.add_argument("--exchange", default=None,
                        help="Generate charts for specific exchange only")
    args = parser.parse_args()

    base_dir = os.path.dirname(os.path.abspath(__file__))
    results_dir = args.results_dir or os.path.join(base_dir, "results")
    output_dir = args.output_dir or args.results_dir or os.path.join(base_dir, "charts")

    if not os.path.exists(results_dir):
        print(f"Results directory not found: {results_dir}")
        sys.exit(1)

    os.makedirs(output_dir, exist_ok=True)

    print(f"Loading results from: {results_dir}")
    all_results = load_results(results_dir)
    print(f"Found results for: {list(all_results.keys())}")

    if not all_results:
        print("No result files found.")
        return

    if args.exchange:
        target = {args.exchange: all_results.get(args.exchange, {})}
    else:
        target = all_results

    for exchange, result in target.items():
        if "error" in result or not result.get("annual_returns"):
            print(f"  Skipping {exchange} (no annual returns data)")
            continue
        print(f"\nGenerating charts for {exchange}...")
        generate_cumulative_chart(exchange, result, output_dir)
        generate_annual_returns_chart(exchange, result, output_dir)

    if len(all_results) >= 2 and not args.exchange:
        print("\nGenerating comparison charts...")
        generate_comparison_chart(all_results, output_dir)

    print("\nDone.")


if __name__ == "__main__":
    main()
