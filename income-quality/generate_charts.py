#!/usr/bin/env python3
"""
Generate charts for Income Quality backtest results.

Reads exchange_comparison.json and produces:
- Per-exchange: cumulative growth + annual returns bar charts
- Comparison: CAGR across exchanges, max drawdown comparison

Usage:
    python3 income-quality/generate_charts.py
"""

import json
import os
import sys
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import numpy as np

import os as _os, sys as _sys
_sys.path.insert(0, _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__))))
from chart_utils import (hatch_unranked, unranked_benchmark, unranked_note,
                         benchmark_label, benchmark_legend, currency_code, is_usd_benchmark_proxy,
                         localize_money_title, money_axis_label, money_formatter, comparison_legend,
                         has_cagrs, leg_excess, own_index_handles, own_index_verdict, style_own_index_bars)

CHART_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "charts")
RESULTS_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                            "results", "exchange_comparison.json")

# Chart style
plt.rcParams.update({
    'figure.figsize': (12, 6),
    'font.size': 12,
    'axes.grid': True,
    'grid.alpha': 0.3,
    'axes.spines.top': False,
    'axes.spines.right': False,
})

COLORS = {
    'high': '#2563eb',    # Blue
    'medium': '#f59e0b',  # Amber
    'low': '#dc2626',     # Red
    'spy': '#6b7280',     # Gray
}

REGION_MAP = {
    'US_MAJOR': 'us',
    'NSE': 'india',       # --global keys entries by preset name; the pre-2026-10 file used 'India'
    'XETRA': 'germany',
    'LSE': 'uk',
    'China': 'china',
    'HKSE': 'hongkong',
    'Canada': 'canada',
    'SIX': 'switzerland',
    'KSC': 'korea',
    'STO': 'sweden',
    'Taiwan': 'taiwan',
    'SES': 'singapore',
    'SAO': 'brazil',
    'JSE': 'southafrica',
}

# Title display names for internal keys; unlisted keys show as-is.
TITLE_NAME = {'US_MAJOR': 'US'}

# Comparison-chart rows: country names, not exchange codes.
COUNTRY = {'US_MAJOR': 'US', 'NSE': 'India', 'XETRA': 'Germany', 'LSE': 'UK', 'HKSE': 'Hong Kong',
           'SIX': 'Switzerland', 'KSC': 'Korea', 'STO': 'Sweden', 'SES': 'Singapore',
           'SAO': 'Brazil', 'JSE': 'South Africa', 'PAR': 'France'}
# '{x:.0f}' printed a 7.5 tick as "8%"; 'g' keeps the half.
PCT = mticker.FuncFormatter(lambda x, p: f'{x:g}%')


def country_labels(all_data, keys, mark_usd=True):
    """Row labels; '*' marks a non-US market benchmarked to the S&P 500."""
    usd = [k for k in keys if mark_usd and unranked_benchmark(all_data, k)]
    return [COUNTRY.get(k, k) + ('*' if k in usd else '') for k in keys], usd


def cumulative_growth(returns):
    """Convert list of period returns to cumulative growth of $10,000."""
    growth = [10000]
    for r in returns:
        growth.append(growth[-1] * (1 + r / 100))
    return growth


def plot_cumulative(data, exchange_name, region_key):
    """Plot cumulative growth: high IQ vs SPY."""
    annual = data.get('annual_returns', [])
    if not annual:
        return

    years = [a['year'] for a in annual]
    high_rets = [a['high'] for a in annual]
    spy_rets = [a['spy'] for a in annual]

    high_growth = cumulative_growth(high_rets)
    spy_growth = cumulative_growth(spy_rets)

    x_labels = years + [years[-1] + 1]

    fig, ax = plt.subplots(figsize=(12, 6))
    ax.plot(x_labels, high_growth, color=COLORS['high'],
            linewidth=2.5, label=f'High IQ >1.2 ({data["portfolios"]["high"]["cagr"]}% CAGR)')
    # The "sp500" bucket holds whichever benchmark this exchange ran against.
    bench = benchmark_label({exchange_name: data}, exchange_name)
    # An S&P 500 proxy line is USD on a local-currency axis: say so.
    usd_proxy = is_usd_benchmark_proxy({exchange_name: data}, exchange_name)
    ax.plot(x_labels, spy_growth, color=COLORS['spy'],
            linewidth=2, linestyle='--',
            label=f'{benchmark_legend({exchange_name: data}, exchange_name)} '
                  f'({data["portfolios"]["sp500"]["cagr"]}% CAGR)')

    ax.set_title(localize_money_title(
                     f'Growth of $10,000: High Income Quality vs {bench} ({TITLE_NAME.get(exchange_name, exchange_name)})',
                     exchange_name),
                 fontsize=14, fontweight='bold')
    ax.set_xlabel('Year')
    ax.set_ylabel(money_axis_label(exchange_name))
    ax.yaxis.set_major_formatter(money_formatter(exchange_name))
    ax.legend(loc='upper left', fontsize=11)

    start_yr = years[0]
    end_yr = years[-1] + 1
    footer = f'{start_yr}-{end_yr}, Annual Rebalance, Equal Weight, Size-Tiered Costs'
    if usd_proxy:
        footer += f'. Portfolio in {currency_code(exchange_name)}; S&P 500 line in USD'
    ax.annotate(footer,
                xy=(0.5, -0.12), xycoords='axes fraction', ha='center',
                fontsize=9, color='gray')

    plt.tight_layout()
    fname = f'1_{region_key}_cumulative_growth.png'
    plt.savefig(os.path.join(CHART_DIR, fname), dpi=150, bbox_inches='tight')
    plt.close()
    print(f"  Saved {fname}")


def plot_annual_returns(data, exchange_name, region_key):
    """Plot annual returns bar chart: high IQ vs SPY."""
    annual = data.get('annual_returns', [])
    if not annual:
        return

    years = [a['year'] for a in annual]
    high_rets = [a['high'] for a in annual]
    spy_rets = [a['spy'] for a in annual]

    x = np.arange(len(years))
    width = 0.35

    fig, ax = plt.subplots(figsize=(14, 6))
    ax.bar(x - width/2, high_rets, width, color=COLORS['high'],
           label='High IQ (>1.2)', alpha=0.85)
    bench = benchmark_label({exchange_name: data}, exchange_name)
    ax.bar(x + width/2, spy_rets, width, color=COLORS['spy'],
           label=bench, alpha=0.85)

    ax.axhline(y=0, color='black', linewidth=0.5)
    ax.set_title(f'Annual Returns: High Income Quality vs {bench} ({TITLE_NAME.get(exchange_name, exchange_name)})',
                 fontsize=14, fontweight='bold')
    ax.set_xlabel('Year')
    ax.set_ylabel('Return (%)')
    ax.set_xticks(x)
    ax.set_xticklabels(years, rotation=45, ha='right', fontsize=9)
    ax.legend(loc='upper left', fontsize=11)
    ax.yaxis.set_major_formatter(PCT)

    plt.tight_layout()
    fname = f'2_{region_key}_annual_returns.png'
    plt.savefig(os.path.join(CHART_DIR, fname), dpi=150, bbox_inches='tight')
    plt.close()
    print(f"  Saved {fname}")


def plot_comparison_cagr(all_data):
    """Plot CAGR comparison across exchanges."""
    rows = []
    for key, data in all_data.items():
        if 'error' in data:
            continue
        portfolios = data.get('portfolios') or {}
        leg = {'portfolio': portfolios.get('high'), 'spy': portfolios.get('sp500'),
               'excess_cagr': data.get('high_excess_cagr')}
        if has_cagrs(leg):
            verdict = own_index_verdict(all_data, key, excess=leg_excess(leg))
            rows.append((key, leg['portfolio']['cagr'], leg['spy']['cagr'], verdict))
    if not rows:
        return
    rows.sort(key=lambda row: row[1], reverse=True)
    exchanges, high_cagrs, spy_cagrs, verdicts = zip(*rows)

    x = np.arange(len(exchanges))
    width = 0.35

    fig, ax = plt.subplots(figsize=(14, 7))
    bars = ax.barh(x - width/2, high_cagrs, width, alpha=0.85)
    style_own_index_bars(bars, verdicts)
    benchmark = ax.barh(x + width/2, spy_cagrs, width, color=COLORS['spy'],
                        label='Local benchmark', alpha=0.85)

    ax.set_title('Income Quality CAGR by Exchange',
                 fontsize=14, fontweight='bold')
    ax.set_xlabel('CAGR (%)')
    ax.set_yticks(x)
    labels, usd = country_labels(all_data, exchanges)
    ax.set_yticklabels(labels, fontsize=11)
    comparison_legend(ax, own_index_handles(verdicts) + [benchmark])
    ax.axvline(x=0, color='black', linewidth=0.5)
    ax.xaxis.set_major_formatter(PCT)
    if usd:
        fig.text(0.99, -0.01, '* ' + unranked_note(usd), ha='right', va='top', fontsize=9, color=COLORS['spy'])

    plt.tight_layout()
    fname = '1_comparison_cagr.png'
    plt.savefig(os.path.join(CHART_DIR, fname), dpi=150, bbox_inches='tight')
    plt.close()
    print(f"  Saved {fname}")


def plot_comparison_drawdown(all_data):
    """Plot max drawdown comparison across exchanges."""
    exchanges = []
    high_dd = []
    spy_dd = []

    for name, data in all_data.items():
        if 'error' in data:
            continue
        exchanges.append(name)
        high_dd.append(data['portfolios']['high']['max_drawdown'])
        spy_dd.append(data['portfolios']['sp500']['max_drawdown'])

    # Sort by high drawdown (least negative first)
    sorted_idx = sorted(range(len(high_dd)), key=lambda i: high_dd[i], reverse=True)
    exchanges = [exchanges[i] for i in sorted_idx]
    high_dd = [high_dd[i] for i in sorted_idx]
    spy_dd = [spy_dd[i] for i in sorted_idx]

    x = np.arange(len(exchanges))
    width = 0.35

    fig, ax = plt.subplots(figsize=(14, 7))
    bars = ax.barh(x - width/2, high_dd, width, color=COLORS['high'],
                   label='High Income Quality', alpha=0.85)
    hatch_unranked(bars, all_data, exchanges)
    ax.barh(x + width/2, spy_dd, width, color=COLORS['spy'],
            label='Local benchmark', alpha=0.85)

    ax.set_title('Maximum Drawdown by Exchange',
                 fontsize=14, fontweight='bold')
    ax.set_xlabel('Max Drawdown (%)')
    ax.set_yticks(x)
    labels, usd = country_labels(all_data, exchanges)
    ax.set_yticklabels(labels, fontsize=11)
    ax.legend(loc='lower left', fontsize=11)
    ax.xaxis.set_major_formatter(PCT)
    if usd:
        fig.text(0.99, 0.01, '* ' + unranked_note(usd), ha='right', fontsize=9, color=COLORS['spy'])

    plt.tight_layout()
    fname = '2_comparison_drawdown.png'
    plt.savefig(os.path.join(CHART_DIR, fname), dpi=150, bbox_inches='tight')
    plt.close()
    print(f"  Saved {fname}")


def plot_comparison_spread(all_data):
    """Plot high-low spread across exchanges."""
    exchanges = []
    spreads = []

    for name, data in all_data.items():
        if 'error' in data:
            continue
        exchanges.append(name)
        spreads.append(data.get('high_low_spread', 0))

    # Sort by spread descending
    sorted_idx = sorted(range(len(spreads)), key=lambda i: spreads[i], reverse=True)
    exchanges = [exchanges[i] for i in sorted_idx]
    spreads = [spreads[i] for i in sorted_idx]

    colors = ['#2563eb' if s > 0 else '#dc2626' for s in spreads]

    fig, ax = plt.subplots(figsize=(14, 7))
    ax.barh(range(len(exchanges)), spreads, color=colors, alpha=0.85)

    ax.set_title('Income Quality Spread (High IQ - Low IQ CAGR) by Exchange',
                 fontsize=14, fontweight='bold')
    ax.set_xlabel('CAGR Spread (%)')
    ax.set_yticks(range(len(exchanges)))
    ax.set_yticklabels(country_labels(all_data, exchanges, mark_usd=False)[0], fontsize=11)
    ax.axvline(x=0, color='black', linewidth=0.5)
    ax.xaxis.set_major_formatter(mticker.FuncFormatter(lambda x, p: f'{x:+g}%'))

    plt.tight_layout()
    fname = '3_comparison_spread.png'
    plt.savefig(os.path.join(CHART_DIR, fname), dpi=150, bbox_inches='tight')
    plt.close()
    print(f"  Saved {fname}")


def main():
    os.makedirs(CHART_DIR, exist_ok=True)

    if not os.path.exists(RESULTS_FILE):
        print(f"Results file not found: {RESULTS_FILE}")
        print("Run: python3 income-quality/backtest.py --global --output income-quality/results/exchange_comparison.json")
        sys.exit(1)

    with open(RESULTS_FILE) as f:
        all_data = json.load(f)

    print("Generating charts...")

    # Per-exchange charts
    for exchange_key, region_key in REGION_MAP.items():
        if exchange_key not in all_data or 'error' in all_data[exchange_key]:
            print(f"  Skipping {exchange_key} (no data)")
            continue
        print(f"\n  {exchange_key}:")
        plot_cumulative(all_data[exchange_key], exchange_key, region_key)
        plot_annual_returns(all_data[exchange_key], exchange_key, region_key)

    # Comparison charts
    print(f"\n  Comparison:")
    plot_comparison_cagr(all_data)
    plot_comparison_drawdown(all_data)
    plot_comparison_spread(all_data)

    print(f"\nAll charts saved to {CHART_DIR}/")
    print(f"Move to ts-content-creator blog dirs before publishing.")


if __name__ == '__main__':
    main()
