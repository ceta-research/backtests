"""Generate all EV/EBITDA Value Screen charts for blog posts from exchange_comparison.json."""
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import json
from pathlib import Path
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
from chart_utils import (market_bars, benchmark_cumulative, benchmark_label, benchmark_legend, benchmark_money,
                         benchmark_currency_footer, localize_money_title, money, money_axis_label, money_formatter,
                         period_end_years)

results_dir = Path(__file__).parent / "results"
charts_dir = Path(__file__).parent / "charts"
charts_dir.mkdir(exist_ok=True)

with open(results_dir / "exchange_comparison.json") as f:
    data = json.load(f)

# Color palette
COLORS = {
    "NYSE_NASDAQ_AMEX": "#1a5276",
    "NSE": "#e67e22",
    "TSX": "#8e44ad",
    "STO": "#2980b9",
    "XETRA": "#16a085",
    "MIL": "#e91e63",
    "SIX": "#2c3e50",
    "SHZ_SHH": "#e74c3c",
    "SET": "#f39c12",
    "KSC": "#95a5a6",
    "TAI": "#7f8c8d",
    "HKSE": "#a569bd",
    "TLV": "#1abc9c",
    "JNB": "#27ae60",
    "OSL": "#d35400",
    "SES": "#bdc3c7",
    "SPY": "#aab7b8",
}

EXCHANGE_LABELS = {
    "NYSE_NASDAQ_AMEX": "EV/EBITDA US (NYSE+NASDAQ+AMEX)",
    "NSE": "EV/EBITDA India (NSE)",
    "TSX": "EV/EBITDA Canada (TSX)",
    "STO": "EV/EBITDA Sweden (STO)",
    "XETRA": "EV/EBITDA Germany (XETRA)",
    "MIL": "EV/EBITDA Italy (MIL)",
    "SIX": "EV/EBITDA Switzerland (SIX)",
    "SHZ_SHH": "EV/EBITDA China (SHZ+SHH)",
    "SET": "EV/EBITDA Thailand (SET)",
    "KSC": "EV/EBITDA Korea (KSC)",
    "TAI": "EV/EBITDA Taiwan (TAI)",
    "HKSE": "EV/EBITDA Hong Kong (HKSE)",
    "TLV": "EV/EBITDA Israel (TLV)",
    "JNB": "EV/EBITDA South Africa (JNB)",
    "OSL": "EV/EBITDA Norway (OSL)",
    "SES": "EV/EBITDA Singapore (SES)",
}


def get_cumulative_growth(exchange_key, initial=10000):
    """Compute cumulative growth from annual returns."""
    ex = data[exchange_key]
    values = [initial]
    years = period_end_years([ar["year"] for ar in ex["annual_returns"]], ex)
    for ar in ex["annual_returns"]:
        values.append(values[-1] * (1 + ar["portfolio"] / 100))
    return years, values


def get_spy_cumulative(ref_key, initial=10000):
    """Get SPY cumulative from any exchange (all have same SPY data)."""
    ex = data[ref_key]
    values = [initial]
    years = period_end_years([ar["year"] for ar in ex["annual_returns"]], ex)
    for ar in ex["annual_returns"]:
        values.append(values[-1] * (1 + ar["spy"] / 100))
    return years, values


def chart_cumulative(exchanges, filename, title, footer_universe, ref_key=None):
    """Generate cumulative growth chart for given exchanges vs SPY."""
    fig, ax = plt.subplots(figsize=(12, 6))

    if ref_key is None:
        ref_key = exchanges[0]
    spy_years, spy_vals = get_spy_cumulative(ref_key)
    spy_cagr = data[ref_key]["spy"]["cagr"]
    ax.plot(spy_years, spy_vals, color=COLORS["SPY"], linewidth=1.8,
            label=f"{benchmark_legend(data, exchanges[0])} ({spy_cagr}% CAGR)", linestyle="--")

    for ex_key in exchanges:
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

    spy_final_k = spy_vals[-1] / 1000
    # S&P proxy line is USD, not the local currency
    ax.annotate(benchmark_money(spy_final_k, data, exchanges[0], suffix="K"),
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
             f"Data: Ceta Research | {footer_universe}, annual rebalance, equal weight, 2000-2025",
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

    n_series = len(exchanges) + 1
    fig, ax = plt.subplots(figsize=(14, 5))

    width = 0.8 / n_series
    x = list(range(len(years)))
    offsets = [i - (n_series - 1) * width / 2 for i in x]

    ax.bar([o + 0 * width for o in offsets], spy_returns, width,
           label=benchmark_label(data, exchanges[0]), color=COLORS["SPY"], alpha=0.7)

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
        if v.get("invested_periods", 0) > 0 and not v.get("window_truncated", False)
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
    ax.set_title("EV/EBITDA Value Screen CAGR by Exchange (2000-2025)", fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10)
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (bar, cagr) in enumerate(zip(bars, cagrs)):
        x_pos = max(cagr, 0) + 0.2
        ax.text(x_pos, i, f"{cagr:.1f}%", va="center", fontsize=9, fontweight="bold")

    fig.text(0.5, -0.02,
             "Data: Ceta Research | Same EV/EBITDA screen, annual rebalance, equal weight. Local currency returns.",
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

    names = [EXCHANGE_LABELS.get(k, k) for k, v in exchanges_with_data]
    drawdowns = [abs(v["portfolio"]["max_drawdown"]) for k, v in exchanges_with_data]
    colors = [COLORS.get(k, "#95a5a6") for k, v in exchanges_with_data]

    fig, ax = plt.subplots(figsize=(12, 8))
    bars = market_bars(ax, data, [k for k, _ in exchanges_with_data], drawdowns, colors)

    spy_dd = abs(data["NYSE_NASDAQ_AMEX"]["spy"]["max_drawdown"])
    ax.axvline(x=spy_dd, color="#e74c3c", linewidth=1.5, linestyle="--",
               label=f"S&P 500 ({spy_dd:.1f}%)")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=10)
    ax.invert_yaxis()
    ax.set_xlabel("Max Drawdown (%)", fontsize=12, fontweight="bold")
    ax.set_title("EV/EBITDA Value Screen Max Drawdown by Exchange (2000-2025)", fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10, loc="lower right")
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (bar, dd) in enumerate(zip(bars, drawdowns)):
        x_pos = dd + 0.5
        ax.text(x_pos, i, f"{dd:.1f}%", va="center", fontsize=9, fontweight="bold")

    fig.text(0.5, -0.02,
             "Data: Ceta Research | Same EV/EBITDA screen, annual rebalance, equal weight.",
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
    "Growth of $10,000: EV/EBITDA US vs S&P 500 (2000-2025)",
    "NYSE + NASDAQ + AMEX"
)
chart_annual_bars(
    ["NYSE_NASDAQ_AMEX"], "us_annual_returns.png",
    "EV/EBITDA US vs S&P 500: Year-by-Year Returns (2000-2025)",
    "NYSE + NASDAQ + AMEX"
)

print("Generating charts for blogs/india/...")
chart_cumulative(
    ["NSE"], "india_cumulative_growth.png",
    f"Growth of $10,000: EV/EBITDA India vs {benchmark_label(data, 'NSE')} (2000-2025)",
    "NSE (returns in INR)"
)
chart_annual_bars(
    ["NSE"], "india_annual_returns.png",
    f"EV/EBITDA India vs {benchmark_label(data, 'NSE')}: Year-by-Year Returns (2000-2025)",
    "NSE (returns in INR)"
)

print("Generating charts for blogs/canada/...")
chart_cumulative(
    ["TSX"], "canada_cumulative_growth.png",
    f"Growth of $10,000: EV/EBITDA Canada vs {benchmark_label(data, 'TSX')} (2000-2025)",
    "TSX (returns in CAD)"
)
chart_annual_bars(
    ["TSX"], "canada_annual_returns.png",
    f"EV/EBITDA Canada vs {benchmark_label(data, 'TSX')}: Year-by-Year Returns (2000-2025)",
    "TSX (returns in CAD)"
)

print("Generating charts for blogs/sweden/...")
chart_cumulative(
    ["STO"], "sweden_cumulative_growth.png",
    f"Growth of $10,000: EV/EBITDA Sweden vs {benchmark_label(data, 'STO')} (2000-2025)",
    "STO (returns in SEK)"
)
chart_annual_bars(
    ["STO"], "sweden_annual_returns.png",
    f"EV/EBITDA Sweden vs {benchmark_label(data, 'STO')}: Year-by-Year Returns (2000-2025)",
    "STO (returns in SEK)"
)

print("Generating charts for blogs/italy/...")
chart_cumulative(
    ["MIL"], "italy_cumulative_growth.png",
    f"Growth of $10,000: EV/EBITDA Italy vs {benchmark_label(data, 'MIL')} (2000-2025)",
    benchmark_currency_footer(data, "MIL")
)
chart_annual_bars(
    ["MIL"], "italy_annual_returns.png",
    f"EV/EBITDA Italy vs {benchmark_label(data, 'MIL')}: Year-by-Year Returns (2000-2025)",
    "MIL (returns in EUR)"
)

print("Generating charts for blogs/germany/...")
chart_cumulative(
    ["XETRA"], "germany_cumulative_growth.png",
    f"Growth of $10,000: EV/EBITDA Germany vs {benchmark_label(data, 'XETRA')} (2000-2025)",
    "XETRA (returns in EUR)"
)
chart_annual_bars(
    ["XETRA"], "germany_annual_returns.png",
    f"EV/EBITDA Germany vs {benchmark_label(data, 'XETRA')}: Year-by-Year Returns (2000-2025)",
    "XETRA (returns in EUR)"
)

print("Generating charts for blogs/comparison/...")
chart_comparison_cagr("comparison_cagr.png")
chart_comparison_drawdown("comparison_drawdown.png")

print(f"\nDone. Charts saved to {charts_dir}/")
print("Note: Copy charts to the appropriate blogs/ subdirectory before publishing.")
print("  us/: 1_us_cumulative_growth.png, 2_us_annual_returns.png")
print("  india/: 1_india_cumulative_growth.png, 2_india_annual_returns.png")
print("  canada/: 1_canada_cumulative_growth.png, 2_canada_annual_returns.png")
print("  sweden/: 1_sweden_cumulative_growth.png, 2_sweden_annual_returns.png")
print("  italy/: 1_italy_cumulative_growth.png, 2_italy_annual_returns.png")
print("  germany/: 1_germany_cumulative_growth.png, 2_germany_annual_returns.png")
print("  comparison/: 1_comparison_cagr.png, 2_comparison_drawdown.png")
