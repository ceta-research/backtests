"""Generate all Asset Growth charts for blog posts from exchange_comparison.json."""
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
from matplotlib.lines import Line2D
from matplotlib.patches import Patch
import json
from pathlib import Path
import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
from chart_utils import (annual_bars, benchmark_label, benchmark_legend, benchmark_money, growth_series,
                         hatch_partial, is_usd_benchmark_proxy, localize_money_title,
                         money, money_axis_label, money_formatter,
                         partial_note, window_end, window_text, windows_text)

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
    "STO": "#2e86c1",
    "TSX": "#7f8c8d",
    "SHZ_SHH": "#c0392b",
    "HKSE": "#8e44ad",
    "JPX": "#6e2f1a",
    "LSE": "#154360",
    "ASX": "#148f77",
    "KSC": "#6c3483",
    "SAO": "#cb4335",
    "SIX": "#d68910",
    "TAI": "#1a252f",
    "SET": "#5b2c6f",
    "SAU": "#1e8449",
    "SPY": "#aab7b8",
}

EXCHANGE_LABELS = {
    "NYSE_NASDAQ_AMEX": "Asset Growth US",
    "NSE": "Asset Growth India",
    "XETRA": "Asset Growth Germany",
    "STO": "Asset Growth Sweden",
    "TSX": "Asset Growth Canada",
    "SHZ_SHH": "Asset Growth China",
    "HKSE": "Asset Growth HK",
    "JPX": "Asset Growth Japan",
    "LSE": "Asset Growth UK",
    "ASX": "Asset Growth Australia",
    "KSC": "Asset Growth Korea",
    "SAO": "Asset Growth Brazil",
    "SIX": "Asset Growth Switzerland",
    "TAI": "Asset Growth Taiwan",
    "SET": "Asset Growth Thailand",
    "SAU": "Asset Growth Saudi",
}


def get_cumulative_growth(exchange_key, field="portfolio", initial=10000):
    """Growth of `initial` through an exchange's annual returns, then its partial year if it has one.

    field "spy" is the exchange's own benchmark, which for non-US markets is the local index.
    """
    return growth_series(data[exchange_key], field, initial)


# Local benchmark names for non-US exchanges
LOCAL_BENCHMARK_NAMES = {
    "NSE": "Sensex",
    "XETRA": "DAX",
    "LSE": "FTSE 100",
    "JPX": "Nikkei 225",
    "TSX": "TSX Composite",
    "SHZ_SHH": "Shanghai Composite",
    "HKSE": "Hang Seng",
    "SAO": "Ibovespa",
    "STO": "OMX Stockholm 30",
    "SIX": "SMI",
    "KSC": "KOSPI",
    "TAI": "TAIEX",
    "SET": "SET Index",
    "SAU": "Tadawul",
    "ASX": "ASX 200",
}


def chart_cumulative(exchanges, filename, title, footer_universe,
                     benchmark_exchange=None, benchmark_label=None):
    """Generate cumulative growth chart for given exchanges vs benchmark.

    If benchmark_exchange is set, use that exchange's local benchmark.
    Otherwise use SPY. The title gets the window the results record.
    """
    bench_key = benchmark_exchange or exchanges[0]
    if not all(data[k].get("annual_returns") for k in exchanges + [bench_key]):
        print(f"  SKIP {filename}: empty annual_returns")
        return
    ex = data[exchanges[0]]
    fig, ax = plt.subplots(figsize=(12, 6))

    if benchmark_exchange:
        bench_years, bench_vals = get_cumulative_growth(benchmark_exchange, "spy")
        bench_cagr = data[benchmark_exchange]["spy"]["cagr"]
        bench_name = benchmark_label or LOCAL_BENCHMARK_NAMES.get(benchmark_exchange, "Benchmark")
    else:
        bench_years, bench_vals = get_cumulative_growth(exchanges[0], "spy")
        bench_cagr = ex["spy"]["cagr"]
        bench_name = "S&P 500"

    ax.plot(bench_years, bench_vals, color=COLORS["SPY"], linewidth=1.8,
            label=f"{benchmark_legend(data, bench_key, name=bench_name)} ({bench_cagr}% CAGR)", linestyle="--")

    for ex_key in exchanges:
        leg = data[ex_key]
        years, vals = get_cumulative_growth(ex_key)
        cagr = leg["portfolio"]["cagr"]
        label = f"{EXCHANGE_LABELS[ex_key]} ({cagr}% CAGR)"
        ax.plot(years, vals, color=COLORS[ex_key], linewidth=2.2, label=label)

        final_k = vals[-1] / 1000
        end = window_end(leg)
        ax.annotate(money(final_k, exchanges[0], suffix="K") + (f" on {end}" if end else ""),
                    xy=(years[-1], vals[-1]),
                    xytext=(8, 0), textcoords="offset points",
                    fontsize=9, fontweight="bold", color=COLORS[ex_key])

    bench_final_k = bench_vals[-1] / 1000
    ax.annotate(benchmark_money(bench_final_k, data, bench_key, suffix="K"),
                xy=(bench_years[-1], bench_vals[-1]),
                xytext=(8, -12), textcoords="offset points",
                fontsize=9, fontweight="bold", color=COLORS["SPY"])

    ax.set_ylabel(money_axis_label(exchanges[0]), fontsize=12, fontweight="bold")
    ax.set_title(localize_money_title(f"{title} ({window_text(ex)})", exchanges[0]),
                 fontsize=14, fontweight="bold", pad=15)
    ax.legend(fontsize=10, loc="upper left")
    ax.yaxis.set_major_formatter(money_formatter(exchanges[0]))
    ax.set_ylim(0, None)
    ax.grid(True, alpha=0.3, linestyle="--")
    ax.set_axisbelow(True)

    fig.text(0.5, -0.02,
             f"Data: Ceta Research | {footer_universe}, annual rebalance, {window_text(ex)}",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_annual_bars(exchanges, filename, title, footer_universe,
                      benchmark_label=None):
    """Generate annual returns bar chart; a partial final year is the last, hatched bar."""
    if not all(data[k].get("annual_returns") for k in exchanges):
        print(f"  SKIP {filename}: empty annual_returns")
        return
    ex = data[exchanges[0]]
    years, spy_returns = annual_bars(ex, "spy")
    bench_name = benchmark_label or "S&P 500"

    n_series = len(exchanges) + 1
    fig, ax = plt.subplots(figsize=(14, 5))

    width = 0.8 / n_series
    x = list(range(len(years)))

    offsets = [i - (n_series - 1) * width / 2 for i in x]
    groups = [ax.bar([o + 0 * width for o in offsets], spy_returns, width,
                     label=bench_name, color=COLORS["SPY"], alpha=0.7)]

    for idx, ex_key in enumerate(exchanges):
        returns = annual_bars(data[ex_key])[1]
        groups.append(ax.bar([o + (idx + 1) * width for o in offsets], returns, width,
                             label=EXCHANGE_LABELS[ex_key], color=COLORS[ex_key], alpha=0.85))
    hatch_partial(groups, ex)

    ax.set_ylabel("Annual Return (%)", fontsize=12, fontweight="bold")
    ax.set_title(f"{title} ({window_text(ex, bars=True)})", fontsize=14, fontweight="bold", pad=15)
    ax.set_xticks(x)
    ax.set_xticklabels(years, rotation=45, ha="right", fontsize=9)
    ax.legend(fontsize=9, loc="upper left")
    ax.axhline(y=0, color="black", linewidth=0.5)
    ax.grid(True, alpha=0.2, axis="y", linestyle="--")

    note = partial_note(ex)
    fig.text(0.5, -0.06,
             f"Data: Ceta Research | {footer_universe}, annual rebalance, {window_text(ex)}"
             + (f". {note}" if note else ""),
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_comparison_cagr(filename):
    """CAGR by exchange, each against its own benchmark (marker)."""
    excluded = sorted(k for k, v in data.items()
                      if v["invested_periods"] == 0 or v.get("window_truncated", False))
    exchanges_with_data = [(k, v) for k, v in data.items() if k not in excluded]
    exchanges_with_data.sort(key=lambda x: x[1]["portfolio"]["cagr"], reverse=True)
    if not exchanges_with_data:  # max() below needs at least one exchange
        print(f"  SKIP {filename}: no exchange with a full window and invested periods")
        return

    names = [k for k, v in exchanges_with_data]
    cagrs = [v["portfolio"]["cagr"] for k, v in exchanges_with_data]
    benches = [v["spy"]["cagr"] for k, v in exchanges_with_data]
    excesses = [v.get("comparison", {}).get("excess_cagr", c - b)
                for (k, v), c, b in zip(exchanges_with_data, cagrs, benches)]
    # No local index: measured against the S&P 500 in USD, a cross-currency gap.
    cross_ccy = [k for k in names if is_usd_benchmark_proxy(data, k)]
    colors = ["#9E9E9E" if k in cross_ccy else "#27ae60" if c > b else "#c0392b"
              for k, c, b in zip(names, cagrs, benches)]

    fig, ax = plt.subplots(figsize=(11, max(6, len(names) * 0.6)))
    ax.barh(range(len(names)), cagrs, color=colors, alpha=0.85, height=0.6)
    ax.scatter(benches, range(len(names)), marker="|", s=500, linewidths=3, color="black", zorder=3)

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=11)
    ax.invert_yaxis()
    ax.set_xlabel("CAGR (%, local currency)", fontsize=12, fontweight="bold")
    ax.set_xlim(right=max(max(cagrs), max(benches)) + 7)
    ax.set_title(f"Asset Growth: CAGR vs Own Benchmark by Exchange ({windows_text(data, names)})",
                 fontsize=14, fontweight="bold", pad=15)
    ax.legend(handles=[
        Patch(color="#27ae60", alpha=0.85, label="Beat its own benchmark"),
        Patch(color="#c0392b", alpha=0.85, label="Trailed its own benchmark"),
        Patch(color="#9E9E9E", alpha=0.85, label="No local index (vs S&P 500, USD)"),
        Line2D([], [], color="black", marker="|", linestyle="none", markersize=14,
               markeredgewidth=3, label="Benchmark CAGR"),
    ], fontsize=9, loc="lower right")
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (k, c, b, e) in enumerate(zip(names, cagrs, benches, excesses)):
        ax.text(max(c, b, 0) + 0.3, i, f"{c:.2f}% ({e:+.2f} vs {benchmark_label(data, k)})",
                va="center", fontsize=9)

    beat = sum(c > b for k, c, b in zip(names, cagrs, benches) if k not in cross_ccy)
    footer = ("Data: Ceta Research | Asset growth -20% to +10% plus quality filters, "
              "annual rebalance, equal weight\nReturns in local currency, each against its own "
              "market's index")
    if cross_ccy:
        footer += f"; {', '.join(cross_ccy)} against the S&P 500 in USD"
    footer += f". {beat} of {len(names) - len(cross_ccy)} beat their own benchmark."
    if excluded:
        footer += f"\nExcluded (truncated window or never invested): {', '.join(excluded)}."
    # va="top" keeps a third (exclusions) line clear of the x-axis label.
    fig.text(0.5, 0, footer, ha="center", va="top", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / filename
    plt.savefig(out, dpi=200, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def main():
    """Generate all charts; each title and footer takes its window from the results."""
    print("Generating charts for Asset Growth blogs...")

    print("US charts...")
    chart_cumulative(
        ["NYSE_NASDAQ_AMEX"], "us_cumulative_growth.png",
        "Growth of $10,000: Asset Growth US vs S&P 500",
        "NYSE + NASDAQ + AMEX"
    )
    chart_annual_bars(
        ["NYSE_NASDAQ_AMEX"], "us_annual_returns.png",
        "Asset Growth US: Year-by-Year Returns",
        "NYSE + NASDAQ + AMEX"
    )

    print("India charts...")
    chart_cumulative(
        ["NSE"], "india_cumulative_growth.png",
        f"Growth of $10,000: Asset Growth India vs {benchmark_label(data, 'NSE')}",
        "NSE (returns in INR)",
        benchmark_exchange="NSE",
    )
    chart_annual_bars(
        ["NSE"], "india_annual_returns.png",
        "Asset Growth India: Year-by-Year Returns",
        "NSE (returns in INR)",
        benchmark_label=benchmark_label(data, "NSE"),
    )

    print("UK charts...")
    chart_cumulative(
        ["LSE"], "uk_cumulative_growth.png",
        "Growth of $10,000: Asset Growth UK vs FTSE 100",
        "LSE (London Stock Exchange)",
        benchmark_exchange="LSE",
    )
    chart_annual_bars(
        ["LSE"], "uk_annual_returns.png",
        "Asset Growth UK: Year-by-Year Returns",
        "LSE (London Stock Exchange)",
        benchmark_label="FTSE 100",
    )

    print("Japan charts...")
    chart_cumulative(
        ["JPX"], "japan_cumulative_growth.png",
        "Growth of $10,000: Asset Growth Japan vs Nikkei 225",
        "JPX (Tokyo Stock Exchange)",
        benchmark_exchange="JPX",
    )
    chart_annual_bars(
        ["JPX"], "japan_annual_returns.png",
        "Asset Growth Japan: Year-by-Year Returns",
        "JPX (Tokyo Stock Exchange)",
        benchmark_label="Nikkei 225",
    )

    print("Germany charts...")
    chart_cumulative(
        ["XETRA"], "germany_cumulative_growth.png",
        "Growth of $10,000: Asset Growth Germany vs DAX",
        "XETRA (Frankfurt)",
        benchmark_exchange="XETRA",
    )
    chart_annual_bars(
        ["XETRA"], "germany_annual_returns.png",
        "Asset Growth Germany: Year-by-Year Returns",
        "XETRA (Frankfurt)",
        benchmark_label="DAX",
    )

    print("Brazil charts...")
    chart_cumulative(
        ["SAO"], "brazil_cumulative_growth.png",
        "Growth of $10,000: Asset Growth Brazil vs Ibovespa",
        "B3 (Sao Paulo)",
        benchmark_exchange="SAO",
    )
    chart_annual_bars(
        ["SAO"], "brazil_annual_returns.png",
        "Asset Growth Brazil: Year-by-Year Returns",
        "B3 (Sao Paulo)",
        benchmark_label="Ibovespa",
    )

    print("Canada charts...")
    chart_cumulative(
        ["TSX"], "canada_cumulative_growth.png",
        "Growth of $10,000: Asset Growth Canada vs TSX Composite",
        "TSX (Toronto)",
        benchmark_exchange="TSX",
    )
    chart_annual_bars(
        ["TSX"], "canada_annual_returns.png",
        "Asset Growth Canada: Year-by-Year Returns",
        "TSX (Toronto)",
        benchmark_label="TSX Composite",
    )

    print("Sweden charts...")
    chart_cumulative(
        ["STO"], "sweden_cumulative_growth.png",
        "Growth of $10,000: Asset Growth Sweden vs OMX Stockholm 30",
        "Nasdaq Stockholm",
        benchmark_exchange="STO",
    )
    chart_annual_bars(
        ["STO"], "sweden_annual_returns.png",
        "Asset Growth Sweden: Year-by-Year Returns",
        "Nasdaq Stockholm",
        benchmark_label="OMX Stockholm 30",
    )

    print("Switzerland charts...")
    chart_cumulative(
        ["SIX"], "switzerland_cumulative_growth.png",
        "Growth of $10,000: Asset Growth Switzerland vs SMI",
        "SIX (Zurich)",
        benchmark_exchange="SIX",
    )
    chart_annual_bars(
        ["SIX"], "switzerland_annual_returns.png",
        "Asset Growth Switzerland: Year-by-Year Returns",
        "SIX (Zurich)",
        benchmark_label="SMI",
    )

    print("Comparison charts...")
    chart_comparison_cagr("comparison_cagr.png")
    # The comparison post's feature image is 1_comparison_cagr_excess.png.
    chart_comparison_cagr("comparison_cagr_excess.png")

    print(f"\nDone. Charts generated in {charts_dir}/")


if __name__ == "__main__":
    main()
