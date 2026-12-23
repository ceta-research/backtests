"""Generate all Graham Net-Net charts for blog posts from results files."""
import matplotlib.pyplot as plt
import os as _cu_os, sys as _cu_sys
_cu_sys.path.insert(0, _cu_os.path.dirname(_cu_os.path.dirname(_cu_os.path.abspath(__file__))))
from chart_utils import (market_bars, benchmark_legend, benchmark_money, localize_money_title, money,
                         money_axis_label, money_formatter)
import matplotlib.ticker as mticker
import json
from pathlib import Path

results_dir = Path(__file__).parent / "results"
charts_dir = Path(__file__).parent / "charts"
charts_dir.mkdir(exist_ok=True)

# Load comparison data (has US_MAJOR, JPX, HKSE, India, KSC, LSE, TSX, TAI)
with open(results_dir / "exchange_comparison.json") as f:
    data = json.load(f)

# India leg is NSE-only (returns_India.json); charts key it as NSE
data["NSE"] = data["India"]

# Color palette
COLORS = {
    "US_MAJOR": "#1a5276",
    "JPX": "#d35400",
    "HKSE": "#8e44ad",
    "NSE": "#e67e22",
    "KSC": "#16a085",
    "TSX": "#7f8c8d",
    "LSE": "#27ae60",
    "TAI": "#2980b9",
    "SPY": "#aab7b8",
}

EXCHANGE_LABELS = {
    "US_MAJOR": "Net-Net US (NYSE+NASDAQ+AMEX)",
    "JPX": "Net-Net JPX (Japan)",
    "HKSE": "Net-Net HKSE (Hong Kong)",
    "NSE": "Net-Net NSE (India)",
    "KSC": "Net-Net KSC (Korea)",
    "TSX": "Net-Net TSX (Canada)",
    "LSE": "Net-Net LSE (UK)",
    "TAI": "Net-Net TAI (Taiwan)",
}

# Benchmark label per exchange key (must match backtest.py: local index per exchange).
BENCHMARK_LABELS = {
    "US_MAJOR": "S&P 500",
    "JPX": "Nikkei 225",
    "HKSE": "Hang Seng",
    "NSE": "Sensex",
    "India": "Sensex",
    "KSC": "KOSPI",
    "TSX": "TSX Composite",
    "LSE": "FTSE 100",
    "TAI": "TAIEX",
}

FOOTER = "Data: Ceta Research | Graham Net-Net (price < NCAV/share), annual rebalance April, equal weight, 2001-2025"


def get_cumulative_growth(exchange_key, initial=10000):
    """Compute cumulative growth from annual returns."""
    ex = data[exchange_key]
    values = [initial]
    # "year" is the period START year (April Y -> April Y+1): initial at the first start, each value at its end
    years = [ex["annual_returns"][0]["year"]]
    for ar in ex["annual_returns"]:
        values.append(values[-1] * (1 + ar["portfolio"] / 100))
        years.append(ar["year"] + 1)
    return years, values


def get_benchmark_cumulative(ex_key, initial=10000):
    """Cumulative growth of the exchange's own benchmark series (local index)."""
    ex = data.get(ex_key, {})
    if not ex.get("annual_returns"):
        return [], []

    values = [initial]
    years = [ex["annual_returns"][0]["year"]]
    for ar in ex["annual_returns"]:
        values.append(values[-1] * (1 + ar["spy"] / 100))
        years.append(ar["year"] + 1)
    return years, values


def chart_cumulative(exchanges, filename, title, footer_universe):
    """Generate cumulative growth chart for given exchanges vs their local benchmark."""
    fig, ax = plt.subplots(figsize=(12, 6))

    bench_key = exchanges[0]
    bench_label = BENCHMARK_LABELS.get(bench_key, "S&P 500")
    spy_years, spy_vals = get_benchmark_cumulative(bench_key)
    if spy_years:
        spy_cagr = data.get(bench_key, {}).get("spy", {}).get("cagr", "?")
        ax.plot(spy_years, spy_vals, color=COLORS["SPY"], linewidth=1.8,
                label=f"{benchmark_legend(data, bench_key, name=bench_label)} ({spy_cagr}% CAGR)", linestyle="--")

    for ex_key in exchanges:
        if (ex_key not in data or data[ex_key]["invested_periods"] == 0
                or data[ex_key].get("window_truncated", False)):
            continue
        ex = data[ex_key]
        years, vals = get_cumulative_growth(ex_key)
        cagr = ex["portfolio"]["cagr"]
        label = f"{EXCHANGE_LABELS.get(ex_key, ex_key)} ({cagr}% CAGR)"
        ax.plot(years, vals, color=COLORS.get(ex_key, "#95a5a6"), linewidth=2.2, label=label)

        final_k = vals[-1] / 1000
        ax.annotate(money(final_k, exchanges[0], suffix="K"),
                    xy=(years[-1], vals[-1]),
                    xytext=(8, 0), textcoords="offset points",
                    fontsize=9, fontweight="bold", color=COLORS.get(ex_key, "#95a5a6"))

    if spy_years:
        spy_final_k = spy_vals[-1] / 1000
        ax.annotate(benchmark_money(spy_final_k, data, bench_key, suffix="K"),
                    xy=(spy_years[-1], spy_vals[-1]),
                    xytext=(8, -12), textcoords="offset points",
                    fontsize=9, fontweight="bold", color=COLORS["SPY"])

    ax.set_ylabel(money_axis_label(exchanges[0]), fontsize=12, fontweight="bold")
    ax.set_title(localize_money_title(title, exchanges[0]), fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10, loc="upper left")
    ax.yaxis.set_major_formatter(money_formatter(exchanges[0]))
    ax.set_ylim(0, None)
    ax.grid(True, alpha=0.3, linestyle="--")
    ax.set_axisbelow(True)

    fig.text(0.5, -0.02, f"Data: Ceta Research | {footer_universe}", ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_annual_bars(exchanges, filename, title, footer_universe):
    """Generate annual returns bar chart for given exchanges vs SPY."""
    active = [e for e in exchanges if e in data and data[e]["invested_periods"] > 0
              and not data[e].get("window_truncated", False)]
    if not active:
        print(f"  Skipping {filename}: no data for {exchanges}")
        return

    ex = data[active[0]]
    years = [ar["year"] for ar in ex["annual_returns"]]
    spy_returns = [ar["spy"] for ar in ex["annual_returns"]]

    n_series = len(active) + 1
    fig, ax = plt.subplots(figsize=(14, 5))

    width = 0.8 / n_series
    x = list(range(len(years)))

    offsets = [i - (n_series - 1) * width / 2 for i in x]
    bench_label = BENCHMARK_LABELS.get(active[0], "S&P 500")
    ax.bar([o + 0 * width for o in offsets], spy_returns, width,
           label=bench_label, color=COLORS["SPY"], alpha=0.7)

    for idx, ex_key in enumerate(active):
        returns = [ar["portfolio"] for ar in data[ex_key]["annual_returns"]]
        ax.bar([o + (idx + 1) * width for o in offsets], returns, width,
               label=EXCHANGE_LABELS.get(ex_key, ex_key), color=COLORS.get(ex_key, "#95a5a6"), alpha=0.85)

    ax.set_ylabel("Annual Return (%)", fontsize=12, fontweight="bold")
    ax.set_title(title, fontsize=14, fontweight="bold", pad=15)
    ax.set_xticks(x)
    ax.set_xticklabels(years, rotation=45, ha="right", fontsize=9)
    ax.legend(fontsize=9, loc="upper left", ncol=min(n_series, 3))
    ax.axhline(y=0, color="black", linewidth=0.5)
    ax.grid(True, alpha=0.2, axis="y", linestyle="--")
    ax.set_axisbelow(True)

    fig.text(0.5, -0.06, f"Data: Ceta Research | {footer_universe}", ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_comparison_cagr(filename):
    """Horizontal bar chart: CAGR by exchange."""
    include = ["US_MAJOR", "JPX", "NSE", "HKSE", "KSC", "TSX", "LSE", "TAI"]
    exchanges_with_data = [
        (k, data[k]) for k in include
        if k in data and data[k]["invested_periods"] > 0
        and not data[k].get("window_truncated", False)
    ]
    exchanges_with_data.sort(key=lambda x: x[1]["portfolio"]["cagr"], reverse=True)
    if not exchanges_with_data:
        print(f"  Skipping {filename}: no exchange with invested periods")
        return

    names = [EXCHANGE_LABELS.get(k, k).replace("Net-Net ", "").replace(" (", "\n(") for k, _ in exchanges_with_data]
    cagrs = [v["portfolio"]["cagr"] for _, v in exchanges_with_data]
    colors = [COLORS.get(k, "#95a5a6") for k, _ in exchanges_with_data]

    fig, ax = plt.subplots(figsize=(10, max(5, len(names) * 0.8)))
    bars = market_bars(ax, data, [k for k, _ in exchanges_with_data], cagrs, colors)

    spy_cagr = data.get("US_MAJOR", {}).get("spy", {}).get("cagr")
    if spy_cagr:
        ax.axvline(x=spy_cagr, color="#e74c3c", linewidth=1.5, linestyle="--",
                   label=f"S&P 500, USD ({spy_cagr}% CAGR)")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=10)
    ax.invert_yaxis()
    ax.set_xlabel("CAGR (%)", fontsize=12, fontweight="bold")
    ax.set_title("Graham Net-Net CAGR by Exchange (2001-2025)", fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10, loc="lower right")  # "best" landed on the LSE bar
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (bar, cagr) in enumerate(zip(bars, cagrs)):
        x_pos = max(cagr, 0) + 0.1
        ax.text(x_pos, i, f"{cagr:.1f}%", va="center", fontsize=10, fontweight="bold")

    fig.text(0.5, -0.02, FOOTER, ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_comparison_drawdown(filename):
    """Horizontal bar chart: Max drawdown by exchange."""
    include = ["US_MAJOR", "JPX", "NSE", "HKSE", "KSC", "TSX", "LSE", "TAI"]
    exchanges_with_data = [
        (k, data[k]) for k in include
        if k in data and data[k]["invested_periods"] > 0
        and not data[k].get("window_truncated", False)
    ]
    exchanges_with_data.sort(key=lambda x: x[1]["portfolio"]["max_drawdown"], reverse=True)
    if not exchanges_with_data:
        print(f"  Skipping {filename}: no exchange with invested periods")
        return

    names = [EXCHANGE_LABELS.get(k, k).replace("Net-Net ", "").replace(" (", "\n(") for k, _ in exchanges_with_data]
    drawdowns = [v["portfolio"]["max_drawdown"] for _, v in exchanges_with_data]
    colors = [COLORS.get(k, "#95a5a6") for k, _ in exchanges_with_data]

    fig, ax = plt.subplots(figsize=(10, max(5, len(names) * 0.8)))
    bars = market_bars(ax, data, [k for k, _ in exchanges_with_data], drawdowns, colors)

    spy_dd = data.get("US_MAJOR", {}).get("spy", {}).get("max_drawdown")
    if spy_dd:
        ax.axvline(x=spy_dd, color="#e74c3c", linewidth=1.5, linestyle="--",
                   label=f"S&P 500, USD ({spy_dd:.1f}%)")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=10)
    ax.invert_yaxis()
    ax.set_xlabel("Max Drawdown (%)", fontsize=12, fontweight="bold")
    ax.set_title("Graham Net-Net Max Drawdown by Exchange (2001-2025)", fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10, loc="upper left")  # shallowest bar on top leaves this corner empty
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (bar, dd) in enumerate(zip(bars, drawdowns)):
        x_pos = dd - 1.5
        ax.text(x_pos, i, f"{dd:.1f}%", va="center", fontsize=10, fontweight="bold")

    fig.text(0.5, -0.02, FOOTER, ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


# ---- Generate all charts ----

print("Generating charts for US...")
chart_cumulative(
    ["US_MAJOR"], "us_cumulative_growth.png",
    "Growth of $10,000: Graham Net-Net US vs S&P 500 (2001-2025)",
    "NYSE + NASDAQ + AMEX, annual rebalance April, equal weight"
)
chart_annual_bars(
    ["US_MAJOR"], "us_annual_returns.png",
    "Graham Net-Net US vs S&P 500: Year-by-Year Returns (2001-2025)",
    "NYSE + NASDAQ + AMEX, annual rebalance April, equal weight"
)

print("Generating charts for Japan...")
chart_cumulative(
    ["JPX"], "japan_cumulative_growth.png",
    "Growth of $10,000: Graham Net-Net Japan vs Nikkei 225 (2001-2025)",
    "JPX (returns and benchmark in JPY)"
)
chart_annual_bars(
    ["JPX"], "japan_annual_returns.png",
    "Graham Net-Net Japan vs Nikkei 225: Year-by-Year Returns (2001-2025)",
    "JPX (returns in JPY)"
)

print("Generating charts for India (NSE)...")
chart_cumulative(
    ["NSE"], "india_cumulative_growth.png",
    "Growth of $10,000: Graham Net-Net India (NSE) vs Sensex (2001-2025)",
    "NSE, annual rebalance April, equal weight"
)
chart_annual_bars(
    ["NSE"], "india_annual_returns.png",
    "Graham Net-Net India (NSE) vs Sensex: Year-by-Year Returns (2001-2025)",
    "NSE, annual rebalance April, equal weight"
)

print("Generating charts for Korea (KSC)...")
chart_cumulative(
    ["KSC"], "korea_cumulative_growth.png",
    "Growth of $10,000: Graham Net-Net Korea vs KOSPI (2001-2025)",
    "KSC, annual rebalance April, equal weight"
)
chart_annual_bars(
    ["KSC"], "korea_annual_returns.png",
    "Graham Net-Net Korea vs KOSPI: Year-by-Year Returns (2001-2025)",
    "KSC, annual rebalance April, equal weight"
)

print("Generating charts for Canada (TSX)...")
chart_cumulative(
    ["TSX"], "canada_cumulative_growth.png",
    "Growth of $10,000: Graham Net-Net Canada vs TSX Composite (2001-2025)",
    "TSX, annual rebalance April, equal weight"
)
chart_annual_bars(
    ["TSX"], "canada_annual_returns.png",
    "Graham Net-Net Canada vs TSX Composite: Year-by-Year Returns (2001-2025)",
    "TSX, annual rebalance April, equal weight"
)

print("Generating charts for Hong Kong (HKSE)...")
chart_cumulative(
    ["HKSE"], "hongkong_cumulative_growth.png",
    "Growth of $10,000: Graham Net-Net Hong Kong vs Hang Seng (2001-2025)",
    "HKSE, annual rebalance April, equal weight"
)
chart_annual_bars(
    ["HKSE"], "hongkong_annual_returns.png",
    "Graham Net-Net Hong Kong vs Hang Seng: Year-by-Year Returns (2001-2025)",
    "HKSE, annual rebalance April, equal weight"
)

print("Generating charts for UK (LSE)...")
chart_cumulative(
    ["LSE"], "uk_cumulative_growth.png",
    "Growth of $10,000: Graham Net-Net UK vs FTSE 100 (2001-2025)",
    "LSE, annual rebalance April, equal weight"
)
chart_annual_bars(
    ["LSE"], "uk_annual_returns.png",
    "Graham Net-Net UK vs FTSE 100: Year-by-Year Returns (2001-2025)",
    "LSE, annual rebalance April, equal weight"
)

print("Generating charts for Taiwan (TAI)...")
chart_cumulative(
    ["TAI"], "taiwan_cumulative_growth.png",
    "Growth of $10,000: Graham Net-Net Taiwan vs TAIEX (2001-2025)",
    "TAI+TWO, annual rebalance April, equal weight"
)
chart_annual_bars(
    ["TAI"], "taiwan_annual_returns.png",
    "Graham Net-Net Taiwan vs TAIEX: Year-by-Year Returns (2001-2025)",
    "TAI+TWO, annual rebalance April, equal weight"
)

print("Generating comparison charts...")
chart_comparison_cagr("comparison_cagr.png")
chart_comparison_drawdown("comparison_drawdown.png")

print(f"\nDone. Charts generated in {charts_dir}/")
