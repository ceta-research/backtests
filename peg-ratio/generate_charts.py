"""Generate all PEG Ratio charts for blog posts from exchange_comparison.json."""
import matplotlib.pyplot as plt
import os as _cu_os, sys as _cu_sys
_cu_sys.path.insert(0, _cu_os.path.dirname(_cu_os.path.dirname(_cu_os.path.abspath(__file__))))
from chart_utils import (market_bars, localize_money_title, money, money_axis_label, money_formatter,
                         is_usd_benchmark_proxy, benchmark_money, benchmark_legend, currency_code,
                         period_end_years)
import matplotlib.ticker as mticker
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
    "JNB": "#27ae60",
    "TSX": "#8e44ad",
    "STO": "#2980b9",
    "OSL": "#d35400",
    "JKT": "#c0392b",
    "SHZ_SHH": "#e74c3c",
    "XETRA": "#16a085",
    "SIX": "#2c3e50",
    "TAI": "#7f8c8d",
    "KSC": "#95a5a6",
    "SES": "#bdc3c7",
    "HKSE": "#a569bd",
    "SET": "#f39c12",
    "KLS": "#1abc9c",
    "MIL": "#e91e63",
    "SPY": "#aab7b8",
}

EXCHANGE_LABELS = {
    "NYSE_NASDAQ_AMEX": "PEG US (NYSE+NASDAQ+AMEX)",
    "NSE": "PEG India (NSE)",
    "JNB": "PEG South Africa (JSE)",
    "TSX": "PEG Canada (TSX)",
    "STO": "PEG Sweden (STO)",
    "OSL": "PEG Norway (OSL)",
    "JKT": "PEG Indonesia (JKT)",
    "SHZ_SHH": "PEG China (SHZ+SHH)",
    "SHH": "PEG China (SHH)",
    "XETRA": "PEG Germany (XETRA)",
    "SIX": "PEG Switzerland (SIX)",
    "TAI": "PEG Taiwan (TAI)",
    "TAI_TWO": "PEG Taiwan (TAI)",
    "KSC": "PEG Korea (KSC)",
    "SES": "PEG Singapore (SES)",
    "HKSE": "PEG Hong Kong (HKSE)",
    "SET": "PEG Thailand (SET)",
    "KLS": "PEG Malaysia (KLS)",
    "MIL": "PEG Italy (MIL)",
    "JPX": "PEG Japan (JPX)",
    "LSE": "PEG UK (LSE)",
}

# Local benchmark name per exchange key. The "spy" field in each JSON
# carries values for whichever benchmark the strategy used.
BENCHMARK_NAMES = {
    "NYSE_NASDAQ_AMEX": "S&P 500",
    "NSE": "Sensex",
    "JNB": "S&P 500",
    "TSX": "TSX Composite",
    "STO": "OMX Stockholm 30",
    "OSL": "Oslo All Share",
    "JKT": "S&P 500",
    "SHZ_SHH": "SSE Composite",
    "SHH": "SSE Composite",
    "XETRA": "DAX",
    "SIX": "SMI",
    "TAI": "TAIEX",
    "TAI_TWO": "TAIEX",
    "KSC": "KOSPI",
    "SES": "STI",
    "HKSE": "Hang Seng",
    "SET": "SET Index",
    "KLS": "S&P 500",
    "MIL": "S&P 500",
    "JPX": "Nikkei 225",
    "LSE": "FTSE 100",
}


def get_cumulative_growth(exchange_key, initial=10000):
    """Compute cumulative growth from annual returns."""
    ex = data[exchange_key]
    values = [initial]
    years = period_end_years([ar["year"] for ar in ex["annual_returns"]], ex)
    for ar in ex["annual_returns"]:
        values.append(values[-1] * (1 + ar["portfolio"] / 100))
    return years, values


def get_benchmark_cumulative(ref_key="NYSE_NASDAQ_AMEX", initial=10000):
    """Get cumulative growth of the benchmark series stored under 'spy' key."""
    ex = data[ref_key]
    values = [initial]
    years = period_end_years([ar["year"] for ar in ex["annual_returns"]], ex)
    for ar in ex["annual_returns"]:
        values.append(values[-1] * (1 + ar["spy"] / 100))
    return years, values


def chart_cumulative(exchanges, filename, title, footer_universe, ref_key=None):
    """Generate cumulative growth chart for given exchanges vs local benchmark."""
    fig, ax = plt.subplots(figsize=(12, 6))

    if ref_key is None:
        ref_key = exchanges[0]
    bench_years, bench_vals = get_benchmark_cumulative(ref_key)
    bench_cagr = data[ref_key]["spy"]["cagr"]
    # S&P 500 standing in for a missing local index is in USD, not local currency
    usd_proxy = is_usd_benchmark_proxy(data, ref_key)
    bench_name = (benchmark_legend(data, ref_key) if usd_proxy
                  else BENCHMARK_NAMES.get(ref_key, "Benchmark"))
    ax.plot(bench_years, bench_vals, color=COLORS["SPY"], linewidth=1.8,
            label=f"{bench_name} ({bench_cagr}% CAGR)", linestyle="--")

    for ex_key in exchanges:
        ex = data[ex_key]
        years, vals = get_cumulative_growth(ex_key)
        cagr = ex["portfolio"]["cagr"]
        ccy = f", {currency_code(ex_key)}" if usd_proxy else ""
        label = f"{EXCHANGE_LABELS.get(ex_key, ex_key)} ({cagr}% CAGR{ccy})"
        ax.plot(years, vals, color=COLORS.get(ex_key, "#95a5a6"), linewidth=2.2, label=label)

        final_k = vals[-1] / 1000
        ax.annotate(money(final_k, ex_key, suffix="K"),
                    xy=(years[-1], vals[-1]),
                    xytext=(8, 0), textcoords="offset points",
                    fontsize=9, fontweight="bold", color=COLORS.get(ex_key, "#95a5a6"))

    bench_final_k = bench_vals[-1] / 1000
    ax.annotate(benchmark_money(bench_final_k, data, ref_key, suffix="K"),
                xy=(bench_years[-1], bench_vals[-1]),
                xytext=(8, -12), textcoords="offset points",
                fontsize=9, fontweight="bold", color=COLORS["SPY"])

    # one currency per axis only when strategy and benchmark share it
    ylabel = "Portfolio Value" if usd_proxy else money_axis_label(exchanges[0])
    ax.set_ylabel(ylabel, fontsize=12, fontweight="bold")
    ax.set_title(localize_money_title(title, exchanges[0]), fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10, loc="upper left")
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, p: f"{x:,.0f}"))
    ax.set_ylim(0, None)
    ax.grid(True, alpha=0.3, linestyle="--")
    ax.set_axisbelow(True)

    fig.text(0.5, -0.02,
             f"Data: Ceta Research | {footer_universe}, quarterly rebalance, equal weight, 2000-2025",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_annual_bars(exchanges, filename, title, footer_universe):
    """Generate annual returns bar chart for given exchanges vs local benchmark."""
    ex_key = exchanges[0]
    ex = data[ex_key]
    years = [ar["year"] for ar in ex["annual_returns"]]
    bench_returns = [ar["spy"] for ar in ex["annual_returns"]]
    bench_name = BENCHMARK_NAMES.get(ex_key, "Benchmark")

    n_series = len(exchanges) + 1
    fig, ax = plt.subplots(figsize=(14, 5))

    width = 0.8 / n_series
    x = list(range(len(years)))
    offsets = [i - (n_series - 1) * width / 2 for i in x]

    ax.bar([o + 0 * width for o in offsets], bench_returns, width,
           label=bench_name, color=COLORS["SPY"], alpha=0.7)

    for idx, ex_key in enumerate(exchanges):
        returns = [ar["portfolio"] for ar in data[ex_key]["annual_returns"]]
        ax.bar([o + (idx + 1) * width for o in offsets], returns, width,
               label=EXCHANGE_LABELS.get(ex_key, ex_key),
               color=COLORS.get(ex_key, "#95a5a6"), alpha=0.85)

    ax.set_ylabel("Annual Return (%)", fontsize=12, fontweight="bold")
    ax.set_title(title, fontsize=14, fontweight="bold", pad=15)
    ax.set_xticks(x)
    ax.set_xticklabels(years, rotation=45, ha="right", fontsize=9)
    ax.legend(fontsize=9, loc="upper left", ncol=min(n_series, 3))
    ax.axhline(y=0, color="black", linewidth=0.5)
    ax.grid(True, alpha=0.2, axis="y", linestyle="--")
    ax.set_axisbelow(True)

    fig.text(0.5, -0.06,
             f"Data: Ceta Research | {footer_universe}, quarterly rebalance, equal weight, 2000-2025",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_comparison_cagr(filename):
    """Horizontal bar chart: CAGR by exchange (all exchanges with data)."""
    exchanges_with_data = [
        (k, v) for k, v in data.items()
        if v["invested_periods"] > 0 and not v.get("window_truncated", False)
    ]
    exchanges_with_data.sort(key=lambda x: x[1]["portfolio"]["cagr"], reverse=True)

    names = [EXCHANGE_LABELS.get(k, k) for k, v in exchanges_with_data]
    cagrs = [v["portfolio"]["cagr"] for k, v in exchanges_with_data]
    colors = [COLORS.get(k, "#95a5a6") for k, v in exchanges_with_data]

    fig, ax = plt.subplots(figsize=(12, 8))
    bars = market_bars(ax, data, [k for k, _ in exchanges_with_data], cagrs, colors)

    spy_cagr = data["NYSE_NASDAQ_AMEX"]["spy"]["cagr"]
    ax.axvline(x=spy_cagr, color="#e74c3c", linewidth=1.5, linestyle="--",
               label=f"S&P 500 ({spy_cagr}% CAGR)")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=10)
    ax.invert_yaxis()
    ax.set_xlabel("CAGR (%)", fontsize=12, fontweight="bold")
    ax.set_title("PEG Ratio CAGR by Exchange (2000-2025)", fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10)
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (bar, cagr) in enumerate(zip(bars, cagrs)):
        x_pos = max(cagr, 0) + 0.3
        ax.text(x_pos, i, f"{cagr:.1f}%", va="center", fontsize=9, fontweight="bold")

    fig.text(0.5, -0.02,
             "Data: Ceta Research | Same PEG screen, quarterly rebalance, equal weight. Local currency returns.",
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
        if v["invested_periods"] > 0 and not v.get("window_truncated", False)
    ]
    exchanges_with_data.sort(key=lambda x: x[1]["portfolio"]["max_drawdown"], reverse=True)

    names = [EXCHANGE_LABELS.get(k, k) for k, v in exchanges_with_data]
    drawdowns = [v["portfolio"]["max_drawdown"] for k, v in exchanges_with_data]
    colors = [COLORS.get(k, "#95a5a6") for k, v in exchanges_with_data]

    fig, ax = plt.subplots(figsize=(12, 8))
    bars = market_bars(ax, data, [k for k, _ in exchanges_with_data], drawdowns, colors)

    spy_dd = data["NYSE_NASDAQ_AMEX"]["spy"]["max_drawdown"]
    ax.axvline(x=spy_dd, color="#e74c3c", linewidth=1.5, linestyle="--",
               label=f"S&P 500 ({spy_dd:.1f}%)")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=10)
    ax.invert_yaxis()
    ax.set_xlabel("Max Drawdown (%)", fontsize=12, fontweight="bold")
    ax.set_title("PEG Ratio Max Drawdown by Exchange (2000-2025)", fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10, loc="lower left")
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (bar, dd) in enumerate(zip(bars, drawdowns)):
        x_pos = dd - 1.5
        ax.text(x_pos, i, f"{dd:.1f}%", va="center", fontsize=9, fontweight="bold",
                ha="right")

    fig.text(0.5, -0.02,
             "Data: Ceta Research | Same PEG screen, quarterly rebalance, equal weight.",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


# ---- Generate all charts ----

print("Generating charts for blogs/us/...")
chart_cumulative(
    ["NYSE_NASDAQ_AMEX"], "us_cumulative_growth.png",
    "Growth of $10,000: PEG Ratio US vs S&P 500 (2000-2025)",
    "NYSE + NASDAQ + AMEX"
)
chart_annual_bars(
    ["NYSE_NASDAQ_AMEX"], "us_annual_returns.png",
    "PEG Ratio US vs S&P 500: Year-by-Year Returns (2000-2025)",
    "NYSE + NASDAQ + AMEX"
)

print("Generating charts for blogs/india/...")
chart_cumulative(
    ["NSE"], "india_cumulative_growth.png",
    "Growth of 10,000: PEG Ratio India vs Sensex (2000-2025)",
    "NSE (returns in INR, benchmark Sensex in INR)"
)
chart_annual_bars(
    ["NSE"], "india_annual_returns.png",
    "PEG Ratio India vs Sensex: Year-by-Year Returns (2000-2025)",
    "NSE (returns in INR)"
)

print("Generating charts for blogs/southafrica/...")
chart_cumulative(
    ["JNB"], "southafrica_cumulative_growth.png",
    "Growth of 10,000: PEG Ratio South Africa vs S&P 500 (2000-2025)",
    "JNB (returns in ZAR, benchmark S&P 500 in USD)"
)
chart_annual_bars(
    ["JNB"], "southafrica_annual_returns.png",
    "PEG Ratio South Africa vs S&P 500: Year-by-Year Returns (2000-2025)",
    "JNB (returns in ZAR)"
)

print("Generating charts for blogs/canada/...")
chart_cumulative(
    ["TSX"], "canada_cumulative_growth.png",
    "Growth of 10,000: PEG Ratio Canada vs TSX Composite (2000-2025)",
    "TSX (returns in CAD, benchmark TSX Composite in CAD)"
)
chart_annual_bars(
    ["TSX"], "canada_annual_returns.png",
    "PEG Ratio Canada vs TSX Composite: Year-by-Year Returns (2000-2025)",
    "TSX (returns in CAD)"
)

print("Generating charts for blogs/sweden/...")
chart_cumulative(
    ["STO"], "sweden_cumulative_growth.png",
    "Growth of 10,000: PEG Ratio Sweden vs OMX Stockholm 30 (2000-2025)",
    "STO (returns in SEK, benchmark OMX30 in SEK)"
)
chart_annual_bars(
    ["STO"], "sweden_annual_returns.png",
    "PEG Ratio Sweden vs OMX Stockholm 30: Year-by-Year Returns (2000-2025)",
    "STO (returns in SEK)"
)

print("Generating charts for blogs/japan/...")
chart_cumulative(
    ["JPX"], "japan_cumulative_growth.png",
    "Growth of 10,000: PEG Ratio Japan vs Nikkei 225 (2000-2025)",
    "JPX (returns in JPY, benchmark Nikkei 225 in JPY)"
)
chart_annual_bars(
    ["JPX"], "japan_annual_returns.png",
    "PEG Ratio Japan vs Nikkei 225: Year-by-Year Returns (2000-2025)",
    "JPX (returns in JPY)"
)

print("Generating charts for blogs/comparison/...")
chart_comparison_cagr("comparison_cagr.png")
chart_comparison_drawdown("comparison_drawdown.png")

print(f"\nDone. Charts saved to {charts_dir}/")
print("Note: Copy charts to the appropriate blogs/ subdirectory before publishing.")
print("  us/1_us_cumulative_growth.png, us/2_us_annual_returns.png")
print("  india/1_india_cumulative_growth.png, india/2_india_annual_returns.png")
print("  southafrica/1_southafrica_cumulative_growth.png, southafrica/2_southafrica_annual_returns.png")
print("  canada/1_canada_cumulative_growth.png, canada/2_canada_annual_returns.png")
print("  sweden/1_sweden_cumulative_growth.png, sweden/2_sweden_annual_returns.png")
print("  comparison/1_comparison_cagr.png, comparison/2_comparison_drawdown.png")
