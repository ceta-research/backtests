"""Generate all Low P/E charts for blog posts from exchange_comparison.json."""
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import json
from pathlib import Path
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
from chart_utils import (market_bars, proxy_keys, unranked_note,
                         benchmark_cumulative, benchmark_label, benchmark_legend, benchmark_money,
                         localize_money_title, money, money_axis_label, money_formatter,
                         period_end_years)

results_dir = Path(__file__).parent / "results"
charts_dir = Path(__file__).parent / "charts"
charts_dir.mkdir(exist_ok=True)

with open(results_dir / "exchange_comparison.json") as f:
    data = json.load(f)

# Color palette
COLORS = {
    "US_MAJOR": "#1a5276",
    "NYSE": "#2980b9",
    "NASDAQ": "#7fb3d8",
    "NSE": "#e67e22",
    "NSE": "#f39c12",
    "XETRA": "#27ae60",
    "SHZ": "#c0392b",
    "SHH": "#e74c3c",
    "HKSE": "#8e44ad",
    "KSC": "#95a5a6",
    "ASX": "#bdc3c7",
    "TSX": "#7f8c8d",
    "JPX": "#d35400",
    "LSE": "#16a085",
    "SPY": "#aab7b8",
}

EXCHANGE_LABELS = {
    "US_MAJOR": "Low P/E US (NYSE+NASDAQ+AMEX)",
    "NYSE": "Low P/E NYSE",
    "NASDAQ": "Low P/E NASDAQ",
    "NSE": "Low P/E India (NSE)",
    "NSE": "Low P/E NSE (India)",
    "XETRA": "Low P/E XETRA (Germany)",
    "SHZ": "Low P/E Shenzhen",
    "SHH": "Low P/E Shanghai",
    "HKSE": "Low P/E HKSE (Hong Kong)",
    "KSC": "Low P/E KSC (Korea)",
    "ASX": "Low P/E ASX (Australia)",
    "TSX": "Low P/E TSX (Canada)",
    "JPX": "Low P/E JPX (Japan)",
    "LSE": "Low P/E LSE (UK)",
}

FOOTER = "Data: Ceta Research | Low P/E (P/E<15, ROE>10%, D/E<1), quarterly rebalance, equal weight, 2000-2025"


def get_cumulative_growth(exchange_key, initial=10000):
    """Compute cumulative growth from annual returns."""
    ex = data[exchange_key]
    values = [initial]
    years = period_end_years([ar["year"] for ar in ex["annual_returns"]], ex)
    for ar in ex["annual_returns"]:
        values.append(values[-1] * (1 + ar["portfolio"] / 100))
    return years, values


def get_spy_cumulative(ref_key, initial=10000):
    """Cumulative growth of THAT exchange's own benchmark series.

    The "spy" field holds whichever index the exchange was measured against,
    which for non-US markets is the local index.
    """
    return benchmark_cumulative(data, ref_key, initial)


def usable_legs(exchanges, filename):
    """The exchanges a chart can draw. With none, the chart an earlier run left goes too, so it can't be copied."""
    active = [e for e in exchanges if e in data and data[e]["invested_periods"] > 0
              and not data[e].get("window_truncated", False)]
    if not active:
        print(f"  Skipping {filename}: no data for {exchanges}")
        (charts_dir / filename).unlink(missing_ok=True)
    return active


def chart_cumulative(exchanges, filename, title, footer_universe):
    """Generate cumulative growth chart for given exchanges vs SPY."""
    exchanges = usable_legs(exchanges, filename)
    if not exchanges:
        return
    fig, ax = plt.subplots(figsize=(12, 6))

    spy_years, spy_vals = get_spy_cumulative(exchanges[0])
    if spy_years:
        # Per-exchange, not US_MAJOR: the series and benchmark_label are both per-exchange,
        # so a global CAGR here labelled FTSE's 1.36% line as the S&P's 8.02%.
        spy_cagr = data.get(exchanges[0], {}).get("spy", {}).get("cagr", "?")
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

    if spy_years:
        spy_final_k = spy_vals[-1] / 1000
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

    fig.text(0.5, -0.02, f"Data: Ceta Research | {footer_universe}", ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_annual_bars(exchanges, filename, title, footer_universe):
    """Generate annual returns bar chart for given exchanges vs SPY."""
    active = usable_legs(exchanges, filename)
    if not active:
        return

    ex = data[active[0]]
    years = [ar["year"] for ar in ex["annual_returns"]]
    spy_returns = [ar["spy"] for ar in ex["annual_returns"]]

    n_series = len(active) + 1
    fig, ax = plt.subplots(figsize=(14, 5))

    width = 0.8 / n_series
    x = list(range(len(years)))

    offsets = [i - (n_series - 1) * width / 2 for i in x]
    ax.bar([o + 0 * width for o in offsets], spy_returns, width,
           label=benchmark_label(data, exchanges[0]), color=COLORS["SPY"], alpha=0.7)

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
    exchanges_with_data = [
        (k, v) for k, v in data.items()
        if v["invested_periods"] > 0 and not v.get("window_truncated", False)
    ]
    exchanges_with_data.sort(key=lambda x: x[1]["portfolio"]["cagr"], reverse=True)

    names = [k for k, _ in exchanges_with_data]
    cagrs = [v["portfolio"]["cagr"] for _, v in exchanges_with_data]
    colors = [COLORS.get(k, "#95a5a6") for k in names]

    fig, ax = plt.subplots(figsize=(10, max(5, len(names) * 0.8)))
    bars = market_bars(ax, data, names, cagrs, colors)

    spy_cagr = data.get("US_MAJOR", {}).get("spy", {}).get("cagr")
    if spy_cagr:
        ax.axvline(x=spy_cagr, color="#e74c3c", linewidth=1.5, linestyle="--",
                   label=f"S&P 500 ({spy_cagr}% CAGR)")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=11)
    ax.invert_yaxis()
    ax.set_xlabel("CAGR (%)", fontsize=12, fontweight="bold")
    ax.set_title("Low P/E CAGR by Exchange (2000-2025)", fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10)
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (bar, cagr) in enumerate(zip(bars, cagrs)):
        x_pos = max(cagr, 0) + 0.3
        ax.text(x_pos, i, f"{cagr:.1f}%", va="center", fontsize=10, fontweight="bold")

    fig.text(0.5, -0.02, FOOTER, ha="center", fontsize=8, color="#7f8c8d")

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

    names = [k for k, _ in exchanges_with_data]
    drawdowns = [v["portfolio"]["max_drawdown"] for _, v in exchanges_with_data]
    colors = [COLORS.get(k, "#95a5a6") for k in names]

    fig, ax = plt.subplots(figsize=(10, max(5, len(names) * 0.8)))
    bars = market_bars(ax, data, names, drawdowns, colors)

    spy_dd = data.get("US_MAJOR", {}).get("spy", {}).get("max_drawdown")
    if spy_dd:
        ax.axvline(x=spy_dd, color="#e74c3c", linewidth=1.5, linestyle="--",
                   label=f"S&P 500 ({spy_dd:.1f}%)")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=11)
    ax.invert_yaxis()
    ax.set_xlabel("Max Drawdown (%)", fontsize=12, fontweight="bold")
    ax.set_title("Low P/E Max Drawdown by Exchange (2000-2025)", fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10, loc="lower left")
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


def chart_comparison_sortino(filename):
    """Horizontal bar chart: Sortino ratio by exchange."""
    exchanges_with_data = [
        (k, v) for k, v in data.items()
        if v["invested_periods"] > 0 and not v.get("window_truncated", False)
        and v["portfolio"].get("sortino_ratio") is not None
    ]
    if not exchanges_with_data:
        print(f"  Skipping {filename}: no sortino_ratio data (re-run backtest to generate)")
        return

    exchanges_with_data.sort(key=lambda x: x[1]["portfolio"]["sortino_ratio"], reverse=True)

    names = [k for k, _ in exchanges_with_data]
    sortinos = [v["portfolio"]["sortino_ratio"] for _, v in exchanges_with_data]
    colors = [COLORS.get(k, "#95a5a6") for k in names]

    fig, ax = plt.subplots(figsize=(10, max(5, len(names) * 0.8)))
    bars = market_bars(ax, data, names, sortinos, colors)

    spy_sortino = data.get("US_MAJOR", {}).get("spy", {}).get("sortino_ratio")
    if spy_sortino is not None:
        ax.axvline(x=spy_sortino, color="#e74c3c", linewidth=1.5, linestyle="--",
                   label=f"S&P 500 ({spy_sortino:.3f})")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=11)
    ax.invert_yaxis()
    ax.set_xlabel("Sortino Ratio", fontsize=12, fontweight="bold")
    ax.set_title("Low P/E Sortino Ratio by Exchange (2000-2025)", fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10)
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (bar, val) in enumerate(zip(bars, sortinos)):
        x_pos = max(val, 0) + 0.02
        ax.text(x_pos, i, f"{val:.3f}", va="center", fontsize=10, fontweight="bold")

    fig.text(0.5, -0.02, FOOTER, ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_comparison_capture(filename):
    """Scatter plot: Up capture (x) vs Down capture (y) by exchange."""
    proxies = proxy_keys(data)
    exchanges_with_data = [
        (k, v) for k, v in data.items()
        if k not in proxies and v["invested_periods"] > 0 and not v.get("window_truncated", False)
        and v.get("comparison", {}).get("up_capture") is not None
        and v.get("comparison", {}).get("down_capture") is not None
    ]
    if not exchanges_with_data:
        print(f"  Skipping {filename}: no capture data (re-run backtest to generate)")
        return

    fig, ax = plt.subplots(figsize=(10, 10))

    for k, v in exchanges_with_data:
        up = v["comparison"]["up_capture"]
        down = v["comparison"]["down_capture"]
        color = COLORS.get(k, "#95a5a6")
        ax.scatter(up, down, color=color, s=120, zorder=5, edgecolors="white", linewidth=1)
        ax.annotate(k, (up, down), textcoords="offset points", xytext=(8, 4),
                    fontsize=10, fontweight="bold", color=color)

    ax.axvline(x=100, color="#bdc3c7", linewidth=1, linestyle="--", alpha=0.7)
    ax.axhline(y=100, color="#bdc3c7", linewidth=1, linestyle="--", alpha=0.7)

    ax.annotate("Ideal zone\n(high up, low down)",
                xy=(0.95, 0.05), xycoords="axes fraction",
                fontsize=9, color="#27ae60", alpha=0.6, ha="right",
                bbox=dict(boxstyle="round,pad=0.3", facecolor="#e8f8f5", edgecolor="#27ae60", alpha=0.3))

    ax.set_xlabel("Up Capture (%)", fontsize=12, fontweight="bold")
    ax.set_ylabel("Down Capture (%)", fontsize=12, fontweight="bold")
    ax.set_title("Low P/E Up/Down Capture by Exchange (2000-2025)", fontsize=14, fontweight="bold", pad=15)
    ax.grid(True, alpha=0.3, linestyle="--")
    ax.set_axisbelow(True)

    fig.text(0.5, -0.02, FOOTER, ha="center", fontsize=8, color="#7f8c8d")

    if proxies:
        fig.text(0.5, -0.05, unranked_note(proxies), ha="center", va="top", fontsize=8)
    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


# ---- Generate all charts ----

print("Generating charts for US...")
chart_cumulative(
    ["US_MAJOR"], "us_cumulative_growth.png",
    "Growth of $10,000: Low P/E US vs S&P 500 (2000-2025)",
    "NYSE + NASDAQ + AMEX, quarterly rebalance, equal weight"
)
chart_annual_bars(
    ["US_MAJOR"], "us_annual_returns.png",
    "Low P/E US vs S&P 500: Year-by-Year Returns (2000-2024)",
    "NYSE + NASDAQ + AMEX, quarterly rebalance, equal weight"
)

print("Generating charts for India...")
chart_cumulative(
    ["NSE"], "india_cumulative_growth.png",
    f"Growth of $10,000: Low P/E India vs {benchmark_label(data, 'NSE')} (2000-2025)",
    "NSE (returns and benchmark in INR)"
)
chart_annual_bars(
    ["NSE"], "india_annual_returns.png",
    f"Low P/E India vs {benchmark_label(data, 'NSE')}: Year-by-Year Returns (2000-2024)",
    "NSE (returns in INR)"
)

print("Generating charts for Germany...")
chart_cumulative(
    ["XETRA"], "germany_cumulative_growth.png",
    f"Growth of $10,000: Low P/E Germany vs {benchmark_label(data, 'XETRA')} (2000-2025)",
    "XETRA (returns and benchmark in EUR)"
)
chart_annual_bars(
    ["XETRA"], "germany_annual_returns.png",
    f"Low P/E Germany vs {benchmark_label(data, 'XETRA')}: Year-by-Year Returns (2000-2024)",
    "XETRA (returns in EUR)"
)

print("Generating charts for Hong Kong...")
chart_cumulative(
    ["HKSE"], "hongkong_cumulative_growth.png",
    f"Growth of $10,000: Low P/E Hong Kong vs {benchmark_label(data, 'HKSE')} (2000-2025)",
    "HKSE (HKD pegged to USD)"
)
chart_annual_bars(
    ["HKSE"], "hongkong_annual_returns.png",
    f"Low P/E Hong Kong vs {benchmark_label(data, 'HKSE')}: Year-by-Year Returns (2000-2024)",
    "HKSE (HKD pegged to USD)"
)

print("Generating charts for UK...")
chart_cumulative(
    ["LSE"], "uk_cumulative_growth.png",
    f"Growth of $10,000: Low P/E UK vs {benchmark_label(data, 'LSE')} (2000-2025)",
    "LSE (returns and benchmark in GBP)"
)

print("Generating comparison charts...")
chart_comparison_cagr("comparison_cagr.png")
chart_comparison_drawdown("comparison_drawdown.png")
chart_comparison_sortino("comparison_sortino.png")
chart_comparison_capture("comparison_capture.png")

print(f"\nDone. Charts generated in {charts_dir}/")
