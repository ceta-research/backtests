#!/usr/bin/env python3
"""
Generate charts for the Index Reconstitution event study.

Reads from results/ directory (produced by backtest.py) and generates
publication-ready PNG charts for use in blog posts.

Charts produced:
  1. car_by_window.png           - Mean CAR at T+1/T+5/T+21/T+63, additions beside removals
  2. addition_car_comparison.png - Additions: S&P 500 vs NASDAQ-100
  3. removal_car_comparison.png  - Removals: S&P 500 vs NASDAQ-100
  4. addition_car_by_decade.png  - S&P 500 additions: T+5 and T+21 by decade
  5. removal_distribution.png    - Box plot of T+21 CAR distribution (shows outlier issue)

Usage:
    cd backtests
    python3 event-index-recon/generate_charts.py

    # Custom directories
    python3 event-index-recon/generate_charts.py \\
        --results-dir event-index-recon/results \\
        --output-dir event-index-recon/charts
"""

import argparse
import csv
import json
import os
import statistics
import sys
from datetime import date

try:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import numpy as np
except ImportError:
    print("matplotlib and numpy required: pip install matplotlib numpy")
    sys.exit(1)

RESULTS_DIR = os.path.join(os.path.dirname(__file__), "results")
CHARTS_DIR = os.path.join(os.path.dirname(__file__), "charts")

WINDOWS = ["T+1", "T+5", "T+21", "T+63"]

COLORS = {
    "sp500_addition": "#c0392b",
    "sp500_removal": "#27ae60",
    "ndx_addition": "#e67e22",
    "ndx_removal": "#2980b9",
    "zero": "#bdc3c7",
    "sig_marker": "#f39c12",
}

STYLE = {
    "fig_width": 10,
    "fig_height": 6,
    "bar_width": 0.35,
    "fontsize_title": 14,
    "fontsize_axis": 11,
    "fontsize_tick": 10,
    "fontsize_annot": 9,
    "dpi": 150,
}


def load_results(results_dir):
    """Load SP500 and NDX result JSONs."""
    results = {}
    for slug, fname in [("sp500", "results_SP500.json"), ("ndx", "results_NDX.json")]:
        path = os.path.join(results_dir, fname)
        if not os.path.exists(path):
            print(f"  WARNING: {path} not found — skipping")
            continue
        with open(path) as f:
            results[slug] = json.load(f)
    return results


def load_event_returns(results_dir):
    """Load event-level CSV files. Returns {slug: [row_dict, ...]}."""
    data = {}
    for slug, fname in [("sp500", "event_returns_SP500.csv"), ("ndx", "event_returns_NDX.csv")]:
        path = os.path.join(results_dir, fname)
        if not os.path.exists(path):
            continue
        rows = []
        with open(path, newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                rows.append(row)
        data[slug] = rows
    return data


def car_cell(results, slug, category, window):
    """One index's CAR summary for a category and window ({} when absent)."""
    return (results.get(slug, {})
            .get("car_summary", {})
            .get(category, {})
            .get("windows", {})
            .get(window, {}))


def get_car_values(results, slug, category, window):
    """Extract mean CAR, t-stat, significance for one cell."""
    car_data = car_cell(results, slug, category, window)
    return (
        car_data.get("mean_car_pct"),
        car_data.get("t_stat"),
        car_data.get("sig_5pct", False),
        car_data.get("sig_1pct", False),
        car_data.get("n", 0),
    )


def event_days(rows):
    """The rows' event dates. A results folder from before the reasons were quoted has rows broken over two lines."""
    for row in rows:
        try:
            yield date.fromisoformat(row["event_date"])
        except (TypeError, ValueError):
            pass


def footnote(rows, lead="* |t-stat| above 1.96   ** above 2.576."):
    """The significance key, the days the charted events span and the source, under a chart."""
    days = list(event_days(rows))
    span = f" Events from {min(days):%Y} to {max(days):%B %Y}." if days else ""
    plt.figtext(0.5, -0.04, f"{lead}{span} Data: Ceta Research / FMP.",
                ha="center", fontsize=STYLE["fontsize_annot"] - 1, color="gray")


def stars(cell):
    return "**" if cell[3] else "*" if cell[2] else ""


def paired_bars(ax, labels, series):
    """Two bars a label, one for each (name, colour, cells), each with its significance stars.

    The axis is widened so no star or count reaches its edge."""
    x = np.arange(len(labels))
    bw = STYLE["bar_width"]
    means = [cell[0] or 0 for _, _, cells in series for cell in cells]
    low, high = min(means + [0]), max(means + [0])
    pad = (high - low) * 0.18
    ax.set_ylim(low - pad, high + pad)
    for side, (name, colour, cells) in zip((-0.5, 0.5), series):
        at = x + side * bw
        ax.bar(at, [cell[0] or 0 for cell in cells], bw, color=colour, alpha=0.85, label=name,
               edgecolor="white", linewidth=0.5)
        for i, cell in enumerate(cells):
            up = (cell[0] or 0) >= 0
            ax.annotate(stars(cell), (at[i], cell[0] or 0), xytext=(0, 3 if up else -3), textcoords="offset points",
                        ha="center", va="bottom" if up else "top", fontsize=STYLE["fontsize_annot"] + 1,
                        color=COLORS["sig_marker"], fontweight="bold")
    ax.axhline(0, color=COLORS["zero"], linewidth=1.0, linestyle="--")
    ax.set_xticks(x)
    ax.set_xticklabels(labels, fontsize=STYLE["fontsize_tick"])
    ax.set_ylabel("Mean CAR (%)", fontsize=STYLE["fontsize_axis"])
    ax.yaxis.set_tick_params(labelsize=STYLE["fontsize_tick"])
    ax.spines["top"].set_visible(False)
    ax.spines["right"].set_visible(False)
    return x


def index_series(results, category):
    """Both indices' cells for a category, as paired_bars takes them."""
    return [(name, COLORS[f"{slug}_{category}"], [get_car_values(results, slug, category, w) for w in WINDOWS])
            for slug, name in (("sp500", "S&P 500"), ("ndx", "NASDAQ-100"))]


def save(fig, output_dir, name):
    fig.tight_layout()
    path = os.path.join(output_dir, name)
    fig.savefig(path, dpi=STYLE["dpi"], bbox_inches="tight")
    plt.close(fig)
    print(f"  Saved: {path}")


def chart_car_by_window(results, event_data, output_dir):
    """Bar chart: mean CAR at each window for additions and removals, both indices."""
    fig, axes = plt.subplots(1, 2, figsize=(STYLE["fig_width"] * 1.4, STYLE["fig_height"]),
                             sharey=False)
    fig.suptitle("Index Changes: Mean Return Relative to the Index ETF",
                 fontsize=STYLE["fontsize_title"], fontweight="bold", y=1.02)
    for category, corner, ax in (("addition", "lower left", axes[0]), ("removal", "upper left", axes[1])):
        paired_bars(ax, WINDOWS, index_series(results, category))
        ax.set_xlabel("Window (trading days)", fontsize=STYLE["fontsize_axis"])
        ax.set_title(f"{category.title()}s", fontsize=STYLE["fontsize_axis"] + 1, fontweight="semibold")
        ax.legend(fontsize=STYLE["fontsize_tick"], loc=corner)
    footnote(sum(event_data.values(), []))
    save(fig, output_dir, "car_by_window.png")


def chart_car_comparison(results, event_data, output_dir, category):
    """Side by side: S&P 500 vs NDX CAR at all windows for one category, with each bar's event count."""
    fig, ax = plt.subplots(figsize=(STYLE["fig_width"], STYLE["fig_height"]))
    fig.suptitle(f"Return After {category.title()}, Relative to the Index ETF",
                 fontsize=STYLE["fontsize_title"], fontweight="bold")
    series = index_series(results, category)
    x = paired_bars(ax, WINDOWS, series)
    additions = category == "addition"
    low, high = ax.get_ylim()
    room = (high - low) * 0.12
    ax.set_ylim(low, high + 2 * room)   # room for the counts, or for the note over the tallest bars
    for side, (_, _, cells) in zip((-0.5, 0.5), series):
        for i, cell in enumerate(cells):
            ax.text(x[i] + side * STYLE["bar_width"], high + room if additions else low,
                    f"N={cell[4]}", ha="center", va="bottom", fontsize=STYLE["fontsize_annot"] - 1, color="gray")
    ax.set_xlabel("Window (trading days)", fontsize=STYLE["fontsize_axis"])
    ax.legend(fontsize=STYLE["fontsize_tick"], loc="lower left" if additions else "upper left")
    if not additions:
        note = []
        for slug, label in (("sp500", "S&P 500"), ("ndx", "NDX")):
            median = car_cell(results, slug, category, "T+21").get("median_car_pct")
            cell = get_car_values(results, slug, category, "T+21")
            if cell[0] is not None and median is not None:
                note.append(f"{label} T+21: {cell[0]:+.2f}%{stars(cell)} mean ({median:+.2f}% median)")
        ax.text(0.98, 0.98, "\n".join(note), transform=ax.transAxes, ha="right", va="top",
                fontsize=STYLE["fontsize_annot"], color="gray",
                bbox=dict(boxstyle="round,pad=0.3", facecolor="white", edgecolor="lightgray"))
    footnote([row for rows in event_data.values() for row in rows if row["category"] == category])
    save(fig, output_dir, f"{category}_car_comparison.png")


def chart_addition_decades(results, event_data, output_dir):
    """Bar chart: S&P 500 additions' mean CAR at T+5 and T+21 in each decade."""
    shown = ("T+5", "T+21")
    decades = {}
    for name, summary in results.get("sp500", {}).get("car_by_decade", {}).items():
        additions = summary.get("addition", {"windows": {}})
        if all(w in additions["windows"] for w in shown):   # a window with under two returns has no summary
            decades[name] = additions
    if not decades:
        print("  Skipping the decade chart (no decade of S&P 500 additions in the results)")
        return
    fig, ax = plt.subplots(figsize=(STYLE["fig_width"], STYLE["fig_height"]))
    fig.suptitle("S&P 500 Additions: Return Relative to SPY, by Decade",
                 fontsize=STYLE["fontsize_title"], fontweight="bold")
    series = [(f"{w} mean CAR", colour,
               [(c["mean_car_pct"], c["t_stat"], c["sig_5pct"], c["sig_1pct"], c["n"])
                for c in (decades[d]["windows"][w] for d in decades)])
              for w, colour in zip(shown, (COLORS["sp500_addition"], COLORS["ndx_removal"]))]
    x = paired_bars(ax, [f"{d}\n({decades[d]['n_events']} events)" for d in decades], series)
    for side, (_, _, cells) in zip((-0.5, 0.5), series):
        for i, cell in enumerate(cells):
            ax.text(x[i] + side * STYLE["bar_width"], cell[0] / 2, f"{cell[0]:.2f}%", ha="center", va="center",
                    fontsize=STYLE["fontsize_annot"], color="white", fontweight="bold")
    ax.legend(fontsize=STYLE["fontsize_tick"], loc="lower center")
    footnote([row for row in event_data.get("sp500", []) if row["category"] == "addition"])
    save(fig, output_dir, "addition_car_by_decade.png")


def chart_removal_distribution(event_data, output_dir):
    """Box plot of T+21 CAR distribution for removals — shows outlier contamination."""
    fig, axes = plt.subplots(1, 2, figsize=(STYLE["fig_width"], STYLE["fig_height"]),
                             sharey=False)
    fig.suptitle("S&P 500 vs NASDAQ-100 Removals: T+21 CAR Distribution",
                 fontsize=STYLE["fontsize_title"], fontweight="bold", y=1.02)

    plotted = []
    for ax, (slug, label, color) in zip(axes, [
        ("sp500", "S&P 500", COLORS["sp500_removal"]),
        ("ndx", "NASDAQ-100", COLORS["ndx_removal"]),
    ]):
        cars = []
        for row in event_data.get(slug, []):
            if row.get("category") == "removal":
                val = row.get("car_T21")
                if val not in (None, ""):
                    try:
                        cars.append(float(val))
                        plotted.append(row)
                    except ValueError:
                        pass

        if not cars:
            ax.text(0.5, 0.5, "No data", ha="center", va="center", transform=ax.transAxes)
            continue

        bp = ax.boxplot([cars], vert=True, patch_artist=True,
                        boxprops=dict(facecolor=color, alpha=0.6),
                        medianprops=dict(color="black", linewidth=2),
                        whiskerprops=dict(color="gray"),
                        capprops=dict(color="gray"),
                        flierprops=dict(marker="o", color=color, alpha=0.4, markersize=4))

        median = statistics.median(cars)
        mean = sum(cars) / len(cars)
        ax.axhline(mean, color="navy", linewidth=1.5, linestyle="--", alpha=0.8, label=f"Mean: {mean:+.1f}%")
        ax.axhline(0, color=COLORS["zero"], linewidth=1.0, linestyle=":")

        ax.set_title(f"{label}\nN={len(cars)}, Median={median:+.1f}%, Mean={mean:+.1f}%",
                     fontsize=STYLE["fontsize_axis"])
        ax.set_ylabel("T+21 CAR (%)", fontsize=STYLE["fontsize_axis"])
        ax.set_xticks([])
        ax.legend(fontsize=STYLE["fontsize_tick"])
        ax.spines["top"].set_visible(False)
        ax.spines["right"].set_visible(False)

    footnote(plotted, "Box: IQR. Whiskers: 1.5x IQR. Dots: outliers.")

    save(fig, output_dir, "removal_distribution.png")


def main():
    parser = argparse.ArgumentParser(description="Generate index reconstitution charts")
    parser.add_argument("--results-dir", default=RESULTS_DIR,
                        help=f"Directory with results JSON files (default: {RESULTS_DIR})")
    parser.add_argument("--output-dir", default=CHARTS_DIR,
                        help=f"Output directory for PNG charts (default: {CHARTS_DIR})")
    args = parser.parse_args()

    os.makedirs(args.output_dir, exist_ok=True)

    print(f"Loading results from: {args.results_dir}")
    results = load_results(args.results_dir)
    event_data = load_event_returns(args.results_dir)

    if not results:
        print("No results found. Run backtest.py --global first.")
        sys.exit(1)

    print(f"Generating charts to: {args.output_dir}\n")

    chart_car_by_window(results, event_data, args.output_dir)
    for category in ("addition", "removal"):
        chart_car_comparison(results, event_data, args.output_dir, category)

    if event_data:
        chart_removal_distribution(event_data, args.output_dir)
    else:
        print("  Skipping distribution chart (no event CSV data)")
    chart_addition_decades(results, event_data, args.output_dir)

    print(f"\nDone. {len(os.listdir(args.output_dir))} files in {args.output_dir}")


if __name__ == "__main__":
    main()
