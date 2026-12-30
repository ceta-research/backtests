"""Generate all P/E Compression charts for blog posts from exchange_comparison.json."""
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import json
import os as _os
import sys as _sys
from pathlib import Path

# This script runs as `python3 pe-compression/generate_charts.py` from the
# backtests root, so sys.path[0] is the topic dir, not the repo root.
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
from chart_utils import (market_bars, benchmark_label, benchmark_legend, benchmark_money, localize_money_title,
                         benchmark_currency_footer, money_axis_label, money_formatter, period_end_years)

results_dir = Path(__file__).parent / "results"
charts_dir = Path(__file__).parent / "charts"
charts_dir.mkdir(exist_ok=True)

with open(results_dir / "exchange_comparison.json") as f:
    data = json.load(f)

# Color palette
COLORS = {
    "NYSE_NASDAQ_AMEX": "#1a5276",
    "NSE": "#e67e22",
    "JPX": "#c0392b",
    "LSE": "#8e44ad",
    "SHZ_SHH": "#e74c3c",
    "HKSE": "#a569bd",
    "TAI": "#7f8c8d",
    "SET": "#f39c12",
    "XETRA": "#16a085",
    "KSC": "#95a5a6",
    "TSX": "#8e44ad",
    "STO": "#2980b9",
    "SIX": "#2c3e50",
    "JKT": "#d35400",
    "JNB": "#27ae60",
    "OSL": "#e67e22",
    "SES": "#1abc9c",
    "MIL": "#e91e63",
    "KLS": "#bdc3c7",
    "WSE": "#f1c40f",
    "SAU": "#16a085",
    "SPY": "#aab7b8",
}

# Returns are in each exchange's local currency, so the axis and the annotations
# must not all say "$". A EUR chart labelled "$10,000" contradicts the blog beside it.
CURRENCY = {
    "NYSE_NASDAQ_AMEX": "$", "NSE": "₹", "JPX": "¥", "LSE": "£",
    "SHZ_SHH": "¥", "HKSE": "HK$", "TAI": "NT$", "SET": "฿",
    "XETRA": "€", "KSC": "₩", "TSX": "C$", "STO": "kr ",
    "SIX": "CHF ", "JKT": "Rp", "JNB": "R", "OSL": "kr ", "SES": "S$",
    "MIL": "€", "KLS": "RM", "WSE": "zł ", "SAU": "SAR ",
}


def cur(exchange_key):
    return CURRENCY.get(exchange_key, "$")


EXCHANGE_LABELS = {
    "NYSE_NASDAQ_AMEX": "P/E Compression US (NYSE+NASDAQ+AMEX)",
    "NSE": "P/E Compression India (NSE)",
    "JPX": "P/E Compression Japan (JPX)",
    "LSE": "P/E Compression UK (LSE)",
    "SHZ_SHH": "P/E Compression China (SHZ+SHH)",
    "HKSE": "P/E Compression Hong Kong (HKSE)",
    "TAI": "P/E Compression Taiwan (TAI)",
    "SET": "P/E Compression Thailand (SET)",
    "XETRA": "P/E Compression Germany (XETRA)",
    "KSC": "P/E Compression Korea (KSC)",
    "TSX": "P/E Compression Canada (TSX)",
    "STO": "P/E Compression Sweden (STO)",
    "SIX": "P/E Compression Switzerland (SIX)",
    "JKT": "P/E Compression Indonesia (JKT)",
    "JNB": "P/E Compression South Africa (JNB)",
    "OSL": "P/E Compression Norway (OSL)",
    "SES": "P/E Compression Singapore (SES)",
    "MIL": "P/E Compression Italy (MIL)",
    "KLS": "P/E Compression Malaysia (KLS)",
    "WSE": "P/E Compression Poland (WSE)",
    "SAU": "P/E Compression Saudi Arabia (SAU)",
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
    """Cumulative growth of THAT exchange's own benchmark.

    The `spy` key is a legacy field name. Since the local-benchmark migration
    it holds whichever index the exchange was measured against (Sensex, DAX,
    FTSE 100...), so this series is exchange-specific and must never be read
    from a different exchange's entry.
    """
    ex = data[ref_key]
    values = [initial]
    years = period_end_years([ar["year"] for ar in ex["annual_returns"]], ex)
    for ar in ex["annual_returns"]:
        values.append(values[-1] * (1 + ar["spy"] / 100))
    return years, values


def chart_cumulative(exchanges, filename, title, footer_universe, ref_key=None):
    """Generate cumulative growth chart for given exchanges vs their benchmark."""
    fig, ax = plt.subplots(figsize=(12, 6))

    if ref_key is None:
        ref_key = exchanges[0]
    spy_years, spy_vals = get_benchmark_cumulative(ref_key)
    spy_cagr = data[ref_key]["spy"]["cagr"]
    bench = benchmark_legend(data, ref_key)
    sym = cur(ref_key)
    ax.plot(spy_years, spy_vals, color=COLORS["SPY"], linewidth=1.8,
            label=f"{bench} ({spy_cagr}% CAGR)", linestyle="--")

    for ex_key in exchanges:
        ex = data[ex_key]
        years, vals = get_cumulative_growth(ex_key)
        cagr = ex["portfolio"]["cagr"]
        label = f"{EXCHANGE_LABELS.get(ex_key, ex_key)} ({cagr}% CAGR)"
        ax.plot(years, vals, color=COLORS.get(ex_key, "#95a5a6"), linewidth=2.2, label=label)

        final_k = vals[-1] / 1000
        ax.annotate(f"{sym}{final_k:,.0f}K",
                    xy=(years[-1], vals[-1]),
                    xytext=(8, 0), textcoords="offset points",
                    fontsize=9, fontweight="bold", color=COLORS.get(ex_key, "#95a5a6"))

    spy_final_k = spy_vals[-1] / 1000
    ax.annotate(benchmark_money(spy_final_k, data, ref_key, suffix="K", prefix=sym),
                xy=(spy_years[-1], spy_vals[-1]),
                xytext=(8, -12), textcoords="offset points",
                fontsize=9, fontweight="bold", color=COLORS["SPY"])

    ax.set_ylabel(f"Portfolio Value ({sym.strip()})", fontsize=12, fontweight="bold")
    ax.set_title(localize_money_title(title, exchanges[0]), fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10, loc="upper left")
    ax.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, p: f"{sym}{x:,.0f}"))
    ax.set_ylim(0, None)
    ax.grid(True, alpha=0.3, linestyle="--")
    ax.set_axisbelow(True)

    fig.text(0.5, -0.02,
             f"Data: Ceta Research | {footer_universe}, annual rebalance, equal weight, 2000-2025",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_annual_bars(exchanges, filename, title, footer_universe):
    """Generate annual returns bar chart for given exchanges vs their benchmark."""
    ex = data[exchanges[0]]
    bench = benchmark_label(data, exchanges[0])
    years = [ar["year"] for ar in ex["annual_returns"]]
    spy_returns = [ar["spy"] for ar in ex["annual_returns"]]

    n_series = len(exchanges) + 1
    fig, ax = plt.subplots(figsize=(14, 5))

    width = 0.8 / n_series
    x = list(range(len(years)))
    offsets = [i - (n_series - 1) * width / 2 for i in x]

    ax.bar([o + 0 * width for o in offsets], spy_returns, width,
           label=bench, color=COLORS["SPY"], alpha=0.7)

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
             f"Data: Ceta Research | {footer_universe}, annual rebalance, equal weight, 2000-2025",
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
        if isinstance(v, dict) and v.get("invested_periods", 0) >= MIN_INVESTED_PERIODS
        and not v.get("window_truncated", False)
           and v.get("portfolio", {}).get("cagr") is not None
    ]
    exchanges_with_data.sort(key=lambda x: x[1]["portfolio"]["cagr"], reverse=True)

    names = [EXCHANGE_LABELS.get(k, k) for k, v in exchanges_with_data]
    cagrs = [v["portfolio"]["cagr"] for k, v in exchanges_with_data]
    colors = [COLORS.get(k, "#95a5a6") for k, v in exchanges_with_data]

    fig, ax = plt.subplots(figsize=(12, max(6, len(names) * 0.5)))
    bars = market_bars(ax, data, [k for k, _ in exchanges_with_data], cagrs, colors)

    ref_key = "NYSE_NASDAQ_AMEX" if "NYSE_NASDAQ_AMEX" in data else list(data.keys())[0]
    spy_cagr = data[ref_key]["spy"]["cagr"]
    ax.axvline(x=spy_cagr, color="#e74c3c", linewidth=1.5, linestyle="--",
               label=f"S&P 500 ({spy_cagr}% CAGR)")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=9)
    ax.invert_yaxis()
    ax.set_xlabel("CAGR (%)", fontsize=12, fontweight="bold")
    ax.set_title("P/E Compression CAGR by Exchange (2000-2025)", fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10)
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (bar, cagr) in enumerate(zip(bars, cagrs)):
        x_pos = max(cagr, 0) + 0.3
        ax.text(x_pos, i, f"{cagr:.1f}%", va="center", fontsize=9, fontweight="bold")

    fig.text(0.5, -0.02,
             "Data: Ceta Research | Same P/E compression screen, annual rebalance, equal weight. Local currency returns.",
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
        if isinstance(v, dict) and v.get("invested_periods", 0) >= MIN_INVESTED_PERIODS
        and not v.get("window_truncated", False)
           and v.get("portfolio", {}).get("max_drawdown") is not None
    ]
    exchanges_with_data.sort(key=lambda x: x[1]["portfolio"]["max_drawdown"], reverse=True)

    names = [EXCHANGE_LABELS.get(k, k) for k, v in exchanges_with_data]
    drawdowns = [v["portfolio"]["max_drawdown"] for k, v in exchanges_with_data]
    colors = [COLORS.get(k, "#95a5a6") for k, v in exchanges_with_data]

    fig, ax = plt.subplots(figsize=(12, max(6, len(names) * 0.5)))
    bars = market_bars(ax, data, [k for k, _ in exchanges_with_data], drawdowns, colors)

    ref_key = "NYSE_NASDAQ_AMEX" if "NYSE_NASDAQ_AMEX" in data else list(data.keys())[0]
    spy_dd = data[ref_key]["spy"]["max_drawdown"]
    ax.axvline(x=spy_dd, color="#e74c3c", linewidth=1.5, linestyle="--",
               label=f"S&P 500 ({spy_dd:.1f}%)")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=9)
    ax.invert_yaxis()
    ax.set_xlabel("Max Drawdown (%)", fontsize=12, fontweight="bold")
    ax.set_title("P/E Compression Max Drawdown by Exchange (2000-2025)", fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10, loc="lower left")
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (bar, dd) in enumerate(zip(bars, drawdowns)):
        x_pos = dd - 1.5
        ax.text(x_pos, i, f"{dd:.1f}%", va="center", fontsize=9, fontweight="bold", ha="right")

    fig.text(0.5, -0.02,
             "Data: Ceta Research | Same P/E compression screen, annual rebalance, equal weight.",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


# ---- Generate charts for each available exchange ----
# Eligibility is about DATA COVERAGE, not about whether the strategy worked.
# Dropping losers would cherry-pick: Thailand stays in at -0.80% excess
# precisely because it is now one of the clearest failures in the study.
# `invested_periods > 0` was too weak. Norway has 2 investable periods (its
# benchmark, ^OSEAX, has no price data before 2013) and Singapore has 3, and
# both were being plotted as though they were 25-year records.
MIN_INVESTED_PERIODS = 10
valid_exchanges = [
    k for k, v in data.items()
    if isinstance(v, dict) and v.get("invested_periods", 0) >= MIN_INVESTED_PERIODS
       and not v.get("window_truncated", False)
       and v.get("portfolio", {}).get("cagr") is not None
]
_dropped = [(k, v.get("invested_periods", 0)) for k, v in data.items()
            if isinstance(v, dict) and k not in valid_exchanges]
if _dropped:
    print(f"Excluded for coverage (<{MIN_INVESTED_PERIODS}/25 invested): "
          + ", ".join(f"{k} ({n}/25)" for k, n in _dropped))

print(f"Valid exchanges with data: {valid_exchanges}")

# Standard per-exchange charts
EXCHANGE_CHART_CONFIGS = [
    ("NYSE_NASDAQ_AMEX", "us", "NYSE + NASDAQ + AMEX"),
    ("NSE", "india", "NSE (returns in INR)"),
    ("JPX", "japan", "JPX (returns in JPY)"),
    ("LSE", "uk", "LSE (returns in GBP)"),
    ("SHZ_SHH", "china", "SHZ + SHH (returns in CNY)"),
    ("HKSE", "hongkong", "HKSE (returns in HKD)"),
    ("TAI", "taiwan", "TAI (returns in TWD)"),
    ("SET", "thailand", "SET (returns in THB)"),
    ("XETRA", "germany", "XETRA (returns in EUR)"),
    ("KSC", "korea", "KSC (returns in KRW)"),
    ("TSX", "canada", "TSX (returns in CAD)"),
    ("STO", "sweden", "STO (returns in SEK)"),
    ("SIX", "switzerland", "SIX (returns in CHF)"),
    ("JKT", "indonesia", "JKT (returns in IDR, benchmark in USD)"),
    ("JNB", "southafrica", "JNB (returns in ZAR, benchmark in USD)"),
    ("OSL", "norway", "OSL (returns in NOK)"),
    ("SES", "singapore", "SES (returns in SGD)"),
    ("MIL", "italy", benchmark_currency_footer(data, "MIL")),
    ("KLS", "malaysia", "KLS (returns in MYR, benchmark in USD)"),
    ("WSE", "poland", "WSE (returns in PLN, benchmark in USD)"),
    ("SAU", "saudi", "SAU (returns in SAR, benchmark in USD)"),
]

for ex_key, region_slug, footer in EXCHANGE_CHART_CONFIGS:
    if ex_key not in valid_exchanges:
        continue
    print(f"\nGenerating charts for blogs/{region_slug}/...")
    ex = data[ex_key]
    start_year = ex["annual_returns"][0]["year"] if ex["annual_returns"] else 2000
    end_year = ex["annual_returns"][-1]["year"] if ex["annual_returns"] else 2025
    # Each exchange is measured against its own local index. Hardcoding
    # "S&P 500" here would print the wrong index name over a real Sensex,
    # DAX or FTSE line and overstate the result.
    bench = benchmark_label(data, ex_key)
    chart_cumulative(
        [ex_key], f"{region_slug}_cumulative_growth.png",
        f"Growth of {cur(ex_key)}10,000: P/E Compression {region_slug.title()} "
        f"vs {bench} ({start_year}-{end_year + 1})",
        footer
    )
    chart_annual_bars(
        [ex_key], f"{region_slug}_annual_returns.png",
        f"P/E Compression {region_slug.title()} vs {bench}: Year-by-Year Returns ({start_year}-{end_year})",
        footer
    )

print("\nGenerating comparison charts...")
chart_comparison_cagr("comparison_cagr.png")
chart_comparison_drawdown("comparison_drawdown.png")

print(f"\nDone. Charts saved to {charts_dir}/")
print("Copy into the content repo with:")
print("  python3 scripts/copy_charts_to_content.py pe-compression --apply")
print("  (content lives under content/_ready/, and the helper resolves the 1_/2_ prefixes)")
