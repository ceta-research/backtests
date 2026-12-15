"""Generate all Dividend Coverage charts for blog posts from exchange_comparison.json."""
import matplotlib.pyplot as plt
import os as _cu_os, sys as _cu_sys
_cu_sys.path.insert(0, _cu_os.path.dirname(_cu_os.path.dirname(_cu_os.path.abspath(__file__))))
from chart_utils import (benchmark_legend, benchmark_money, localize_money_title, money,
                         money_axis_label, money_formatter)
import matplotlib.ticker as mticker
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
import json
from pathlib import Path

results_dir = Path(__file__).parent / "results"
charts_dir = Path(__file__).parent / "charts"
charts_dir.mkdir(exist_ok=True)

with open(results_dir / "exchange_comparison.json") as f:
    data = json.load(f)

# Color palette
COLORS = {
    "NYSE_NASDAQ_AMEX": "#1a5276",
    "NSE": "#e67e22",
    "XETRA": "#27ae60",
    "LSE": "#2980b9",
    "STO": "#8e44ad",
    "TSX": "#7f8c8d",
    "ASX": "#d35400",
    "JPX": "#c0392b",
    "TAI": "#16a085",
    "HKSE": "#9b59b6",
    "SIX": "#f39c12",
    "SHZ_SHH": "#e74c3c",
    "KSC": "#95a5a6",
    "SPY": "#aab7b8",
}

EXCHANGE_LABELS = {
    "NYSE_NASDAQ_AMEX": "Coverage US",
    "NSE": "Coverage India (NSE)",
    "XETRA": "Coverage Germany (XETRA)",
    "LSE": "Coverage UK (LSE)",
    "STO": "Coverage Sweden (STO)",
    "TSX": "Coverage Canada (TSX)",
    "ASX": "Coverage Australia (ASX)",
    "JPX": "Coverage Japan (JPX)",
    "TAI": "Coverage Taiwan (TAI)",
    "HKSE": "Coverage Hong Kong (HKSE)",
    "SIX": "Coverage Switzerland (SIX)",
    "SHZ_SHH": "Coverage China (SHZ+SHH)",
    "KSC": "Coverage Korea (KSC)",
}

# Local benchmark name per exchange (stored in each result's "spy" field for backward compat)
BENCH_NAMES = {
    "NYSE_NASDAQ_AMEX": "S&P 500", "NSE": "Sensex", "XETRA": "DAX", "LSE": "FTSE 100",
    "STO": "OMX Stockholm 30", "TSX": "TSX Composite", "JPX": "Nikkei 225",
    "HKSE": "Hang Seng", "TAI": "TAIEX", "SHZ_SHH": "SSE Composite", "KSC": "KOSPI", "SIX": "SMI",
}

# Exchanges with dedicated blogs
DEDICATED = ["NYSE_NASDAQ_AMEX", "NSE", "XETRA", "LSE", "STO", "TSX", "JPX"]
# All exchanges with data (for comparison charts)
ALL_WITH_DATA = [k for k in data if data[k].get("invested_periods", 0) > 0
                 and not data[k].get("window_truncated", False)]


def get_cumulative_growth(exchange_key, initial=10000):
    """Compute cumulative growth from annual returns."""
    ex = data[exchange_key]
    values = [initial]
    years = [ex["annual_returns"][0]["year"] - 1]
    for ar in ex["annual_returns"]:
        values.append(values[-1] * (1 + ar["portfolio"] / 100))
        years.append(ar["year"])
    return years, values


def get_benchmark_cumulative(exchange_key, initial=10000):
    """Cumulative growth of the exchange's local benchmark (stored in 'spy' field)."""
    ex = data[exchange_key]
    values = [initial]
    years = [ex["annual_returns"][0]["year"] - 1]
    for ar in ex["annual_returns"]:
        values.append(values[-1] * (1 + ar["spy"] / 100))
        years.append(ar["year"])
    return years, values


def chart_cumulative(exchanges, filename, title, footer_universe):
    """Generate cumulative growth chart for given exchanges vs SPY."""
    fig, ax = plt.subplots(figsize=(12, 6))

    bench_key = exchanges[0]
    bench_name = BENCH_NAMES.get(bench_key, "S&P 500")
    spy_years, spy_vals = get_benchmark_cumulative(bench_key)
    ax.plot(spy_years, spy_vals, color=COLORS["SPY"], linewidth=1.8,
            label=f"{benchmark_legend(data, bench_key, name=bench_name)} ({data[bench_key]['spy']['cagr']}% CAGR)",
            linestyle="--")

    for ex_key in exchanges:
        ex = data[ex_key]
        years, vals = get_cumulative_growth(ex_key)
        cagr = ex["portfolio"]["cagr"]
        label = f"{EXCHANGE_LABELS[ex_key]} ({cagr}% CAGR)"
        ax.plot(years, vals, color=COLORS[ex_key], linewidth=2.2, label=label)

        final_k = vals[-1] / 1000
        ax.annotate(money(final_k, exchanges[0], suffix="K"),
                    xy=(years[-1], vals[-1]),
                    xytext=(8, 0), textcoords="offset points",
                    fontsize=9, fontweight="bold", color=COLORS[ex_key])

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

    fig.text(0.5, -0.02,
             f"Data: Ceta Research | {footer_universe}, annual rebalance (July), equal weight, 2000-2025",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_annual_bars(exchanges, filename, title, footer_universe):
    """Generate annual returns bar chart for given exchanges vs SPY."""
    ex = data[exchanges[0]]
    years = [ar["year"] for ar in ex["annual_returns"]]
    spy_returns = [ar["spy"] for ar in ex["annual_returns"]]

    bench_name = BENCH_NAMES.get(exchanges[0], "S&P 500")
    n_series = len(exchanges) + 1
    fig, ax = plt.subplots(figsize=(14, 5))

    width = 0.8 / n_series
    x = list(range(len(years)))

    offsets = [i - (n_series - 1) * width / 2 for i in x]
    ax.bar([o + 0 * width for o in offsets], spy_returns, width,
           label=bench_name, color=COLORS["SPY"], alpha=0.7)

    for idx, ex_key in enumerate(exchanges):
        returns = [ar["portfolio"] for ar in data[ex_key]["annual_returns"]]
        ax.bar([o + (idx + 1) * width for o in offsets], returns, width,
               label=EXCHANGE_LABELS[ex_key], color=COLORS[ex_key], alpha=0.85)

    ax.set_ylabel("Annual Return (%)", fontsize=12, fontweight="bold")
    ax.set_title(title, fontsize=14, fontweight="bold", pad=15)
    ax.set_xticks(x)
    ax.set_xticklabels(years, rotation=45, ha="right", fontsize=9)
    ax.legend(fontsize=9, loc="upper left", ncol=min(n_series, 3))
    ax.axhline(y=0, color="black", linewidth=0.5)
    ax.grid(True, alpha=0.2, axis="y", linestyle="--")
    ax.set_axisbelow(True)

    fig.text(0.5, -0.06,
             f"Data: Ceta Research | {footer_universe}, annual rebalance (July), equal weight, 2000-2025",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


# Annualised rise of USD/local (% a year) over the backtest window, 2000-07-03 to
# 2025-07-01, from the warehouse forex series. HKD is pegged: no adjustment, as the post does.
FX_RISE_PCT = {
    "NYSE_NASDAQ_AMEX": 0.0, "NSE": 2.64, "XETRA": -0.86, "LSE": 0.39, "STO": 0.29,
    "TSX": -0.33, "JPX": 1.23, "HKSE": 0.0, "TAI": -0.19, "SHZ_SHH": -0.57,
    "KSC": 0.79, "SIX": -2.87,
}


def usd_cagr(exchange_key, local_cagr):
    """Rough USD CAGR = (1 + local) / (1 + USD/local rise) - 1. KeyError if no FX entry."""
    return ((1 + local_cagr / 100) / (1 + FX_RISE_PCT[exchange_key] / 100) - 1) * 100


def chart_comparison_cagr(filename):
    """Local-currency CAGR bars with a rough USD estimate each, against the S&P 500 in USD.

    Bar colour is the USD verdict: a local bar crossing the USD line is not a beat.
    """
    exchanges_with_data = [
        (k, v) for k, v in data.items()
        if v.get("invested_periods", 0) > 0 and not v.get("window_truncated", False)
    ]
    exchanges_with_data.sort(key=lambda x: x[1]["portfolio"]["cagr"], reverse=True)

    keys = [k for k, v in exchanges_with_data]
    names = [EXCHANGE_LABELS[k].replace("Coverage ", "", 1) for k in keys]
    cagrs = [v["portfolio"]["cagr"] for k, v in exchanges_with_data]
    spy_cagr = data["NYSE_NASDAQ_AMEX"]["spy"]["cagr"]
    usds = [usd_cagr(k, c) for k, c in zip(keys, cagrs)]
    beats = [u > spy_cagr for u in usds]
    colors = ["#27ae60" if b else "#95a5a6" for b in beats]

    fig, ax = plt.subplots(figsize=(11, 7))
    ax.barh(range(len(names)), cagrs, color=colors, alpha=0.85, height=0.6)
    fx_rows = [i for i, k in enumerate(keys) if k != "NYSE_NASDAQ_AMEX"]
    ax.scatter([usds[i] for i in fx_rows], fx_rows, marker="D", s=40, color="black", zorder=3)
    ax.axvline(x=spy_cagr, color="#e74c3c", linewidth=1.5, linestyle="--")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=11)
    ax.invert_yaxis()
    ax.set_xlabel("CAGR (%, local currency)", fontsize=12, fontweight="bold")
    ax.set_xlim(0, max(cagrs + usds) + 6)
    ax.set_title("Dividend Coverage CAGR by Exchange (2000-2025)", fontsize=14, fontweight="bold", pad=15)
    ax.legend(handles=[
        Patch(color="#27ae60", alpha=0.85, label="Clears S&P 500 in USD (est.)"),
        Patch(color="#95a5a6", alpha=0.85, label="Trails S&P 500 in USD (est.)"),
        Line2D([], [], color="black", marker="D", linestyle="none", markersize=6, label="Est. USD CAGR"),
        Line2D([], [], color="#e74c3c", linewidth=1.5, linestyle="--", label=f"S&P 500 ({spy_cagr}%, USD)"),
    ], fontsize=9, loc="lower right")
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (k, c, u) in enumerate(zip(keys, cagrs, usds)):
        label = f"{c:.1f}%" if k == "NYSE_NASDAQ_AMEX" else f"{c:.1f}%  (USD ~{u:.1f}%)"
        ax.text(max(c, u, 0) + 0.45, i, label, va="center", fontsize=9.5, fontweight="bold",
                bbox=dict(facecolor="white", edgecolor="none", pad=1, alpha=0.85))

    winners = sorted((u, n.split(" (")[0]) for u, n, b in zip(usds, names, beats) if b)[::-1]
    fig.text(0.5, -0.05,
             "Data: Ceta Research | Coverage screen, annual rebalance (July), equal weight, 2000-2025\n"
             "Bars: CAGR in local currency. Diamonds: rough USD CAGR at each currency's move vs the dollar, "
             "July 2000 to July 2025.\n"
             f"Dashed line: S&P 500 total return (SPY) in USD. In USD, {len(winners)} of {len(keys)} clear it: "
             f"{', '.join(n for u, n in winners)}.",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_comparison_drawdown(filename):
    """Horizontal bar chart: Max drawdown by exchange."""
    exchanges_with_data = [
        (k, v) for k, v in data.items()
        if v.get("invested_periods", 0) > 0 and not v.get("window_truncated", False)
    ]
    exchanges_with_data.sort(key=lambda x: x[1]["portfolio"]["max_drawdown"], reverse=True)

    names = [k for k, v in exchanges_with_data]
    drawdowns = [v["portfolio"]["max_drawdown"] for k, v in exchanges_with_data]
    colors = [COLORS.get(k, "#95a5a6") for k in names]

    fig, ax = plt.subplots(figsize=(10, 7))
    bars = ax.barh(range(len(names)), drawdowns, color=colors, alpha=0.85, height=0.6)

    spy_dd = data["NYSE_NASDAQ_AMEX"]["spy"]["max_drawdown"]
    ax.axvline(x=spy_dd, color="#e74c3c", linewidth=1.5, linestyle="--",
               label=f"S&P 500 ({spy_dd:.1f}%)")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=11)
    ax.invert_yaxis()
    ax.set_xlabel("Max Drawdown (%)", fontsize=12, fontweight="bold")
    ax.set_title("Dividend Coverage Max Drawdown by Exchange (2000-2025)", fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10, loc="lower left")
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (bar, dd) in enumerate(zip(bars, drawdowns)):
        x_pos = dd - 1.5
        ax.text(x_pos, i, f"{dd:.1f}%", va="center", fontsize=10, fontweight="bold")

    fig.text(0.5, -0.02,
             "Data: Ceta Research | Coverage screen, annual rebalance (July), equal weight, 2000-2025",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


# ---- Generate all charts ----

# Per-exchange: cumulative growth + annual returns
per_exchange_charts = {
    "us": (["NYSE_NASDAQ_AMEX"], "NYSE + NASDAQ + AMEX"),
    "india": (["NSE"], "NSE (returns in INR)"),
    "germany": (["XETRA"], "XETRA (returns in EUR)"),
    "uk": (["LSE"], "LSE (returns in GBP)"),
    "sweden": (["STO"], "STO (returns in SEK)"),
    "canada": (["TSX"], "TSX (returns in CAD)"),
    "japan": (["JPX"], "JPX (returns in JPY)"),
}

for region, (exchanges, universe) in per_exchange_charts.items():
    print(f"Generating charts for {region}...")
    bench_name = BENCH_NAMES.get(exchanges[0], "S&P 500")
    chart_cumulative(
        exchanges, f"1_{region}_cumulative_growth.png",
        f"Growth of $10,000: Dividend Coverage {region.title()} vs {bench_name} (2000-2025)",
        universe
    )
    chart_annual_bars(
        exchanges, f"2_{region}_annual_returns.png",
        f"Dividend Coverage {region.title()} vs {bench_name}: Annual Returns (2000-2024)",
        universe
    )

print("Generating comparison charts...")
chart_comparison_cagr("1_comparison_cagr.png")
chart_comparison_drawdown("2_comparison_drawdown.png")

print(f"\nDone. Charts generated in {charts_dir}/")
