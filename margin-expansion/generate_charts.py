"""Generate margin expansion backtest charts from result JSON files."""
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from chart_utils import (market_bars, benchmark_label, benchmark_legend, benchmark_money, localize_money_title,
                         money, money_axis_label, money_formatter, period_end_years, add_footnotes,
                         comparison_legend, not_ranked_lines, own_index_cagr_lines, own_index_handles,
                         portfolio_verdict, style_own_index_bars)

results_dir = Path(__file__).parent / "results"
charts_dir = Path(__file__).parent / "charts"
charts_dir.mkdir(exist_ok=True)

US_KEY = "US_MAJOR"   # the one entry actually measured against SPY

REGION_MAP = {
    "US_MAJOR": "us",
    "NSE": "india",
    "Canada": "canada",
    "XETRA": "germany",
    "China": "china",
    "HKSE": "hongkong",
    "LSE": "uk",
    "SIX": "switzerland",
    "STO": "sweden",
    "KSC": "korea",
    "SAO": "brazil",
    "Taiwan": "taiwan",
    "SES": "singapore",
    "JSE": "southafrica",
    "PAR": "france",
}

REGION_LABELS = {
    "US_MAJOR": "US (NYSE + NASDAQ + AMEX)",
    "NSE": "India (NSE)",
    "Canada": "Canada (TSX + TSXV)",
    "XETRA": "Germany (XETRA)",
    "China": "China (SHZ + SHH)",
    "HKSE": "Hong Kong (HKSE)",
    "LSE": "UK (LSE)",
    "SIX": "Switzerland (SIX)",
    "STO": "Sweden (STO)",
    "KSC": "Korea (KSC)",
    "SAO": "Brazil (SAO)",
    "Taiwan": "Taiwan (TAI + TWO)",
    "SES": "Singapore (SGX)",
    "JSE": "South Africa (JSE)",
    "PAR": "France (PAR)",
}

# Colors
C_EXP = "#16a34a"     # green - Expanding
C_STB = "#6b7280"     # gray - Stable
C_CON = "#dc2626"     # red - Contracting
C_SPY = "#111827"     # black - SPY


def load_exchange_comparison():
    """Load the exchange_comparison.json if it exists."""
    comp_path = results_dir / "exchange_comparison.json"
    if comp_path.exists():
        with open(comp_path) as f:
            return json.load(f)
    return None


def load_all_results():
    """Load all per-exchange result JSONs or exchange_comparison.json."""
    # Try exchange_comparison.json first
    comp = load_exchange_comparison()
    if comp:
        data = {}
        for universe, d in comp.items():
            if "error" in d:
                print(f"  Skipping {universe}: {d['error']}")
                continue
            if "annual_returns" not in d:
                print(f"  Skipping {universe}: no annual_returns")
                continue
            data[universe] = d
        return data

    # Fallback: per-exchange files
    data = {}
    for path in sorted(results_dir.glob("margin_expansion_*.json")):
        with open(path) as f:
            d = json.load(f)
        universe = d.get("universe", "")
        if "error" in d or "annual_returns" not in d:
            print(f"  Skipping {universe}: {d.get('error', 'no annual data')}")
            continue
        data[universe] = d
    return data


def cumulative_growth(returns, initial=10000):
    values = [initial]
    for r in returns:
        values.append(values[-1] * (1 + r / 100))
    return values


def chart_cumulative_growth(data, universe, region):
    """Chart 1: Cumulative growth - Expanding vs Stable vs Contracting vs SPY."""
    d = data[universe]
    ar = d["annual_returns"]
    years = period_end_years([row["year"] for row in ar], d)

    exp_returns = [row["expanding"] for row in ar]
    stb_returns = [row["stable"] for row in ar]
    con_returns = [row["contracting"] for row in ar]
    spy_returns = [row["spy"] for row in ar]

    exp_cum = cumulative_growth(exp_returns)
    stb_cum = cumulative_growth(stb_returns)
    con_cum = cumulative_growth(con_returns)
    spy_cum = cumulative_growth(spy_returns)

    exp_cagr = d["portfolios"]["expanding"]["cagr"]
    stb_cagr = d["portfolios"]["stable"]["cagr"]
    con_cagr = d["portfolios"]["contracting"]["cagr"]
    spy_cagr = d["portfolios"]["sp500"]["cagr"]
    bench = benchmark_label(data, universe)

    fig, ax = plt.subplots(figsize=(12, 7))

    ax.plot(years, exp_cum, color=C_EXP, linewidth=2.2,
            label=f"Expanding >+1pp ({exp_cagr}% CAGR)")
    ax.plot(years, stb_cum, color=C_STB, linewidth=1.6, alpha=0.7,
            label=f"Stable ({stb_cagr}% CAGR)")
    ax.plot(years, con_cum, color=C_CON, linewidth=1.6, alpha=0.7,
            label=f"Contracting <-1pp ({con_cagr}% CAGR)")
    ax.plot(years, spy_cum, color=C_SPY, linewidth=1.8, linestyle="--",
            label=f"{benchmark_legend(data, universe)} ({spy_cagr}% CAGR)")

    for vals, color, offset_y in [
        (exp_cum, C_EXP, 0),
        (stb_cum, C_STB, -14),
        (con_cum, C_CON, 14),
        (spy_cum, C_SPY, -14),
    ]:
        final_k = vals[-1] / 1000
        ax.annotate(benchmark_money(final_k, data, universe, suffix="K") if vals is spy_cum
                    else money(final_k, universe, suffix="K"),
                    xy=(years[-1], vals[-1]),
                    xytext=(8, offset_y), textcoords="offset points",
                    fontsize=9, fontweight="bold", color=color)

    label = REGION_LABELS.get(universe, universe)
    ax.set_ylabel(money_axis_label(universe), fontsize=12, fontweight="bold")
    ax.set_title(localize_money_title(
                     f"Growth of $10,000: Margin Expansion Portfolios vs {bench} - {label}",
                     universe),
                 fontsize=13, fontweight="bold", pad=15)
    ax.legend(fontsize=10, loc="upper left")
    ax.yaxis.set_major_formatter(money_formatter(universe))
    ax.set_ylim(0, None)
    ax.grid(True, alpha=0.2, linestyle="--")
    ax.set_axisbelow(True)

    fig.text(0.5, -0.02,
             f"Data: Ceta Research | {label}, annual rebalance, equal weight, 2000-2025",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / f"1_{region}_cumulative_growth.png"
    plt.savefig(out, dpi=150, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_annual_returns(data, universe, region):
    """Chart 2: Annual returns bar chart - Expanding vs SPY."""
    d = data[universe]
    ar = d["annual_returns"]
    years = [row["year"] for row in ar]
    exp_returns = [row["expanding"] for row in ar]
    spy_returns = [row["spy"] for row in ar]
    bench = benchmark_label(data, universe)

    fig, ax = plt.subplots(figsize=(12, 7))

    x = list(range(len(years)))
    width = 0.35
    offsets = [i - width / 2 for i in x]

    ax.bar([o for o in offsets], exp_returns, width,
           label="Expanding (>+1pp)", color=C_EXP, alpha=0.85)
    ax.bar([o + width for o in offsets], spy_returns, width,
           label=bench, color=C_SPY, alpha=0.4)

    label = REGION_LABELS.get(universe, universe)
    ax.set_ylabel("Annual Return (%)", fontsize=12, fontweight="bold")
    ax.set_title(f"Margin Expanders vs {bench}: Year-by-Year Returns - {label}",
                 fontsize=13, fontweight="bold", pad=15)
    ax.set_xticks(x)
    ax.set_xticklabels(years, rotation=45, ha="right", fontsize=9)
    ax.legend(fontsize=10, loc="upper left")
    ax.axhline(y=0, color="black", linewidth=0.5)
    ax.grid(True, alpha=0.2, axis="y", linestyle="--")
    ax.set_axisbelow(True)

    fig.text(0.5, -0.04,
             f"Data: Ceta Research | {label}, annual rebalance, equal weight, 2000-2025",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / f"2_{region}_annual_returns.png"
    plt.savefig(out, dpi=150, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_comparison_cagr(data):
    """Chart 3: CAGR comparison across all exchanges (horizontal bar)."""
    keys = sorted(data, key=lambda u: data[u]["portfolios"]["expanding"]["cagr"], reverse=True)
    names = [REGION_LABELS.get(u, u) for u in keys]
    cagrs = [data[u]["portfolios"]["expanding"]["cagr"] for u in keys]
    verdicts = [portfolio_verdict(data, u, "expanding", "expanding_vs_spy") for u in keys]

    # Cross-market reference line. This is legitimately the S&P 500, so read
    # it from the US entry explicitly: taking whichever exchange happened to
    # sort first would draw that market's LOCAL benchmark under this label.
    spy_cagr = data[US_KEY]["portfolios"]["sp500"]["cagr"]

    fig, ax = plt.subplots(figsize=(12, max(7, len(keys) * 0.6)))

    bars = ax.barh(range(len(keys)), cagrs, alpha=0.85, height=0.6)
    style_own_index_bars(bars, verdicts)

    spy_line = ax.axvline(x=spy_cagr, color="#dc2626", linewidth=1.5, linestyle="--",
                          label=f"S&P 500 ({spy_cagr}% CAGR, USD)")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=10)
    ax.invert_yaxis()
    ax.set_xlabel("CAGR (%)", fontsize=12, fontweight="bold")
    ax.set_title("Margin Expansion Portfolio CAGR by Exchange (2000-2025)",
                 fontsize=13, fontweight="bold", pad=15)
    comparison_legend(ax, own_index_handles(verdicts) + [spy_line])
    ax.grid(True, alpha=0.2, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (bar, cagr) in enumerate(zip(bars, cagrs)):
        x_pos = max(cagr, 0) + 0.2
        ax.text(x_pos, i, f"{cagr:.1f}%", va="center", fontsize=10, fontweight="bold")

    plt.tight_layout()
    add_footnotes(fig,
                  "Data: Ceta Research | Expanding margins (>+1pp vs 3yr avg), annual rebalance, equal weight",
                  *own_index_cagr_lines(keys, verdicts), *not_ranked_lines(data, keys, verdicts, cohort="expanding"))
    out = charts_dir / "1_comparison_cagr.png"
    plt.savefig(out, dpi=150, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


def chart_comparison_drawdown(data):
    """Chart 4: Max drawdown comparison across all exchanges."""
    items = []
    for universe, d in data.items():
        dd = d["portfolios"]["expanding"]["max_drawdown"]
        # Shallower drawdown than the benchmark IT was measured against.
        bench_dd = d["portfolios"]["sp500"]["max_drawdown"]
        items.append((universe, dd, abs(dd) < abs(bench_dd)))
    items.sort(key=lambda x: x[1], reverse=True)

    names = [REGION_LABELS.get(u, u) for u, _, _ in items]
    drawdowns = [dd for _, dd, _ in items]

    # Cross-market reference: the US entry's S&P 500 drawdown, explicitly.
    spy_dd = data[US_KEY]["portfolios"]["sp500"]["max_drawdown"]

    fig, ax = plt.subplots(figsize=(12, max(7, len(items) * 0.6)))

    colors = [C_EXP if shallower else "#94a3b8" for _, _, shallower in items]
    bars = market_bars(ax, data, [u for u, _, _ in items], drawdowns, colors)

    ax.axvline(x=spy_dd, color="#dc2626", linewidth=1.5, linestyle="--",
               label=f"S&P 500 ({spy_dd:.1f}%) — green is shallower than its local benchmark")

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=10)
    ax.invert_yaxis()
    ax.set_xlabel("Max Drawdown (%)", fontsize=12, fontweight="bold")
    ax.set_title("Margin Expansion Portfolio Max Drawdown by Exchange (2000-2025)",
                 fontsize=13, fontweight="bold", pad=15)
    ax.legend(fontsize=10, loc="lower left")
    ax.grid(True, alpha=0.2, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    for i, (bar, dd) in enumerate(zip(bars, drawdowns)):
        x_pos = dd - 1.5
        ax.text(x_pos, i, f"{dd:.1f}%", va="center", fontsize=10, fontweight="bold")

    fig.text(0.5, -0.02,
             "Data: Ceta Research | Expanding margins (>+1pp vs 3yr avg), annual rebalance, equal weight",
             ha="center", fontsize=8, color="#7f8c8d")

    plt.tight_layout()
    out = charts_dir / "2_comparison_drawdown.png"
    plt.savefig(out, dpi=150, bbox_inches="tight", facecolor="white")
    print(f"  Saved: {out}")
    plt.close()


if __name__ == "__main__":
    print("Loading results...")
    data = load_all_results()

    if not data:
        print("No valid result files found in results/")
        exit(1)

    print(f"\nFound {len(data)} exchanges with valid data.\n")

    for universe in data:
        region = REGION_MAP.get(universe)
        if not region:
            print(f"  Skipping {universe}: no region mapping")
            continue
        print(f"Generating charts for {universe}...")
        chart_cumulative_growth(data, universe, region)
        chart_annual_returns(data, universe, region)

    if len(data) >= 3:
        print("\nGenerating comparison charts...")
        chart_comparison_cagr(data)
        chart_comparison_drawdown(data)

    print(f"\nDone. Charts saved to {charts_dir}/")
