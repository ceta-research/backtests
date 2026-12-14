"""Generate all High Yield + Quality charts for blog posts from per-exchange result JSONs."""
import matplotlib.pyplot as plt
import os as _cu_os, sys as _cu_sys
_cu_sys.path.insert(0, _cu_os.path.dirname(_cu_os.path.dirname(_cu_os.path.abspath(__file__))))
from chart_utils import (benchmark_legend, benchmark_money, localize_money_title, money,
                         money_axis_label, money_formatter)
import matplotlib.ticker as mticker
import json
from pathlib import Path

results_dir = Path(__file__).parent / "results"
charts_dir = Path(__file__).parent / "charts"
charts_dir.mkdir(exist_ok=True)

# Load all exchange results
EXCHANGES = [
    "us", "india", "germany", "uk", "hongkong", "sweden", "china",
    "switzerland", "taiwan", "japan", "korea", "thailand", "southafrica",
    "canada", "singapore",
]
data = {}
for ex in EXCHANGES:
    path = results_dir / f"{ex}.json"
    if path.exists():
        data[ex] = json.load(open(path))

# Color palette
COLORS = {
    "us": "#1a5276",
    "india": "#e67e22",
    "germany": "#27ae60",
    "uk": "#2980b9",
    "hongkong": "#8e44ad",
    "sweden": "#f39c12",
    "china": "#c0392b",
    "switzerland": "#16a085",
    "taiwan": "#d35400",
    "japan": "#e74c3c",
    "korea": "#95a5a6",
    "thailand": "#7f8c8d",
    "southafrica": "#bdc3c7",
    "canada": "#34495e",
    "singapore": "#2c3e50",
    "SPY": "#aab7b8",
}

EXCHANGE_LABELS = {
    "us": "HYQ US (NYSE+NASDAQ+AMEX)",
    "india": "HYQ India (NSE)",
    "germany": "HYQ Germany (XETRA)",
    "uk": "HYQ UK (LSE)",
    "hongkong": "HYQ Hong Kong (HKSE)",
    "sweden": "HYQ Sweden (STO)",
    "china": "HYQ China (SHH+SHZ)",
    "switzerland": "HYQ Switzerland (SIX)",
    "taiwan": "HYQ Taiwan (TAI+TWO)",
    "japan": "HYQ Japan (TSE)",
    "korea": "HYQ Korea (KSC)",
    "thailand": "HYQ Thailand (SET)",
    "southafrica": "HYQ South Africa (JNB)",
    "canada": "HYQ Canada (TSX)",
    "singapore": "HYQ Singapore (SES)",
}


def get_cumulative_growth(exchange_key, initial=10000):
    """Compute cumulative growth from annual returns."""
    ex = data[exchange_key]
    values = [initial]
    years = [ex["annual_returns"][0]["year"] - 1]
    for ar in ex["annual_returns"]:
        values.append(values[-1] * (1 + ar["portfolio"] / 100))
        years.append(ar["year"])
    return years, values


def get_spy_cumulative(initial=10000):
    """Get SPY cumulative from US results (all have same SPY data)."""
    ex = data["us"]
    values = [initial]
    years = [ex["annual_returns"][0]["year"] - 1]
    for ar in ex["annual_returns"]:
        values.append(values[-1] * (1 + ar["spy"] / 100))
        years.append(ar["year"])
    return years, values


def get_benchmark_cumulative(exchange_key, initial=10000):
    """Get local benchmark cumulative from a single exchange's results.

    The `spy` JSON field actually holds the local benchmark series after the
    MOC/local-benchmark refactor; the key name is preserved for backward compat.
    """
    ex = data[exchange_key]
    values = [initial]
    years = [ex["annual_returns"][0]["year"] - 1]
    for ar in ex["annual_returns"]:
        values.append(values[-1] * (1 + ar["spy"] / 100))
        years.append(ar["year"])
    return years, values


def chart_cumulative(exchanges, filename, title, footer_universe):
    """Generate cumulative growth chart for given exchanges.

    Single-exchange charts use that exchange's local benchmark. Multi-exchange
    charts use SPY as the cross-market reference.
    """
    fig, ax = plt.subplots(figsize=(12, 6))

    if len(exchanges) == 1:
        bench_key = exchanges[0]
        bench_years, bench_vals = get_benchmark_cumulative(bench_key)
        bench_cagr = data[bench_key]["spy"]["cagr"]
        bench_name = data[bench_key].get("benchmark_name", "S&P 500")
    else:
        bench_key = "us"
        bench_years, bench_vals = get_spy_cumulative()
        bench_cagr = data[bench_key]["spy"]["cagr"]
        bench_name = "S&P 500"
    spy_years, spy_vals = bench_years, bench_vals
    ax.plot(spy_years, spy_vals, color=COLORS["SPY"], linewidth=1.8,
            label=f"{benchmark_legend(data, bench_key, name=bench_name)} ({bench_cagr}% CAGR)", linestyle="--")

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
             f"Data: Ceta Research | {footer_universe}, annual rebalance, equal weight, 2000-2025",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_annual_bars(exchanges, filename, title, footer_universe):
    """Generate annual returns bar chart for given exchanges vs local benchmark."""
    ex = data[exchanges[0]]
    years = [ar["year"] for ar in ex["annual_returns"]]
    spy_returns = [ar["spy"] for ar in ex["annual_returns"]]
    bench_label = ex.get("benchmark_name", "S&P 500") if len(exchanges) == 1 else "S&P 500"

    n_series = len(exchanges) + 1
    fig, ax = plt.subplots(figsize=(14, 5))

    width = 0.8 / n_series
    x = list(range(len(years)))

    offsets = [i - (n_series - 1) * width / 2 for i in x]
    ax.bar([o + 0 * width for o in offsets], spy_returns, width,
           label=bench_label, color=COLORS["SPY"], alpha=0.7)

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
             f"Data: Ceta Research | {footer_universe}, annual rebalance, equal weight, 2000-2025",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_comparison_cagr(filename):
    """Horizontal bar chart: CAGR by exchange."""
    items = [(k, v) for k, v in data.items() if v["invested_periods"] > 0
             and not v.get("window_truncated", False)]
    items.sort(key=lambda x: x[1]["portfolio"]["cagr"], reverse=True)

    names = [EXCHANGE_LABELS.get(k, k) for k, v in items]
    cagrs = [v["portfolio"]["cagr"] for k, v in items]
    colors = [COLORS.get(k, "#95a5a6") for k, v in items]

    fig, ax = plt.subplots(figsize=(10, 8))
    bars = ax.barh(range(len(names)), cagrs, color=colors, alpha=0.85, height=0.6)

    spy_cagr = data["us"]["spy"]["cagr"]
    ax.axvline(x=spy_cagr, color="#e74c3c", linewidth=1.5, linestyle="--",
               label=f"S&P 500 ({spy_cagr}% CAGR)")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=10)
    ax.invert_yaxis()
    ax.set_xlabel("CAGR (%)", fontsize=12, fontweight="bold")
    ax.set_title("High Yield + Quality: CAGR by Exchange (2000-2025)",
                 fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10)
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (bar, cagr) in enumerate(zip(bars, cagrs)):
        x_pos = max(cagr, 0) + 0.2
        ax.text(x_pos, i, f"{cagr:.1f}%", va="center", fontsize=10, fontweight="bold")

    fig.text(0.5, -0.02,
             "Data: Ceta Research | Yield 4-15%, payout < 80%, FCF > 0, ROE > 8%, D/E < 2.0, annual rebalance",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_comparison_drawdown(filename):
    """Horizontal bar chart: Max drawdown by exchange."""
    items = [(k, v) for k, v in data.items() if v["invested_periods"] > 0
             and not v.get("window_truncated", False)]
    items.sort(key=lambda x: x[1]["portfolio"]["max_drawdown"], reverse=True)

    names = [EXCHANGE_LABELS.get(k, k) for k, v in items]
    drawdowns = [v["portfolio"]["max_drawdown"] for k, v in items]
    colors = [COLORS.get(k, "#95a5a6") for k, v in items]

    fig, ax = plt.subplots(figsize=(10, 8))
    bars = ax.barh(range(len(names)), drawdowns, color=colors, alpha=0.85, height=0.6)

    spy_dd = data["us"]["spy"]["max_drawdown"]
    ax.axvline(x=spy_dd, color="#e74c3c", linewidth=1.5, linestyle="--",
               label=f"S&P 500 ({spy_dd:.1f}%)")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=10)
    ax.invert_yaxis()
    ax.set_xlabel("Max Drawdown (%)", fontsize=12, fontweight="bold")
    ax.set_title("High Yield + Quality: Max Drawdown by Exchange (2000-2025)",
                 fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10, loc="lower left")
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (bar, dd) in enumerate(zip(bars, drawdowns)):
        x_pos = dd - 1.5
        ax.text(x_pos, i, f"{dd:.1f}%", va="center", fontsize=10, fontweight="bold")

    fig.text(0.5, -0.02,
             "Data: Ceta Research | Yield 4-15%, payout < 80%, FCF > 0, ROE > 8%, D/E < 2.0, annual rebalance",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


# ---- Generate all charts ----

print("Generating charts for US blog...")
chart_cumulative(
    ["us"], "us_cumulative_growth.png",
    "Growth of $10,000: High Yield + Quality US vs S&P 500 (2000-2025)",
    "NYSE + NASDAQ + AMEX"
)
chart_annual_bars(
    ["us"], "us_annual_returns.png",
    "High Yield + Quality US vs S&P 500: Year-by-Year Returns (2000-2025)",
    "NYSE + NASDAQ + AMEX"
)

print("Generating charts for India blog...")
chart_cumulative(
    ["india"], "india_cumulative_growth.png",
    "Growth of $10,000: High Yield + Quality India vs Sensex (2000-2025)",
    "NSE (returns in INR vs Sensex)"
)
chart_annual_bars(
    ["india"], "india_annual_returns.png",
    "High Yield + Quality India vs Sensex: Year-by-Year Returns (2000-2025)",
    "NSE (returns in INR vs Sensex)"
)

print("Generating charts for Germany blog...")
chart_cumulative(
    ["germany"], "germany_cumulative_growth.png",
    "Growth of $10,000: High Yield + Quality Germany vs DAX (2000-2025)",
    "XETRA (returns in EUR vs DAX)"
)
chart_annual_bars(
    ["germany"], "germany_annual_returns.png",
    "High Yield + Quality Germany vs DAX: Year-by-Year Returns (2000-2025)",
    "XETRA (returns in EUR vs DAX)"
)

print("Generating charts for UK blog...")
chart_cumulative(
    ["uk"], "uk_cumulative_growth.png",
    "Growth of $10,000: High Yield + Quality UK vs FTSE 100 (2000-2025)",
    "LSE (returns in GBP vs FTSE 100)"
)
chart_annual_bars(
    ["uk"], "uk_annual_returns.png",
    "High Yield + Quality UK vs FTSE 100: Year-by-Year Returns (2000-2025)",
    "LSE (returns in GBP vs FTSE 100)"
)

print("Generating charts for Hong Kong blog...")
chart_cumulative(
    ["hongkong"], "hongkong_cumulative_growth.png",
    "Growth of $10,000: High Yield + Quality Hong Kong vs Hang Seng (2000-2025)",
    "HKSE (returns in HKD vs Hang Seng)"
)
chart_annual_bars(
    ["hongkong"], "hongkong_annual_returns.png",
    "High Yield + Quality Hong Kong vs Hang Seng: Year-by-Year Returns (2000-2025)",
    "HKSE (returns in HKD vs Hang Seng)"
)

print("Generating charts for Sweden blog...")
chart_cumulative(
    ["sweden"], "sweden_cumulative_growth.png",
    "Growth of $10,000: High Yield + Quality Sweden vs OMX Stockholm 30 (2000-2025)",
    "STO (returns in SEK vs OMX30)"
)
chart_annual_bars(
    ["sweden"], "sweden_annual_returns.png",
    "High Yield + Quality Sweden vs OMX Stockholm 30: Year-by-Year Returns (2000-2025)",
    "STO (returns in SEK vs OMX30)"
)

print("Generating charts for Canada blog...")
chart_cumulative(
    ["canada"], "canada_cumulative_growth.png",
    "Growth of $10,000: High Yield + Quality Canada vs TSX Composite (2000-2025)",
    "TSX (returns in CAD vs TSX Composite)"
)
chart_annual_bars(
    ["canada"], "canada_annual_returns.png",
    "High Yield + Quality Canada vs TSX Composite: Year-by-Year Returns (2000-2025)",
    "TSX (returns in CAD vs TSX Composite)"
)

print("Generating comparison charts...")
chart_comparison_cagr("comparison_cagr.png")
chart_comparison_drawdown("comparison_drawdown.png")

print(f"\nDone. Charts generated in {charts_dir}/")
