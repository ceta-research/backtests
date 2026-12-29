#!/usr/bin/env python3
"""Pairs trading candidate screen.

Finds US large-cap stock pairs with high return correlation (>= 0.80)
within the same sector. Reduces about 5.9 million possible pairs among US
stocks to a manageable set of candidates for cointegration testing.

The screen runs per-sector to keep memory and compute within API limits.
For the full multi-sector run, use --global which runs each sector
sequentially and aggregates results.

Usage:
    # Screen a single sector (fast, 1-2 min)
    python3 pairs-screening/screen.py --sector Energy

    # Screen all sectors and save results (about 3 min)
    python3 pairs-screening/screen.py --global --output pairs-screening/results/candidate_pairs.csv

    # Show current universe size by sector
    python3 pairs-screening/screen.py --universe

See README.md for methodology and data source details.
"""

import argparse
import csv
import functools
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cr_client import CetaResearch
from data_utils import UNIVERSE_RULES_V7, screen_not_shell_sql, screen_ordinary_sql
from pairs_universe import PROFILE_RANK, distinct_sql, leave_out_sql, other_lines

QUERY_OPTIONS = dict(memory_mb=16384, threads=6, timeout=600, strict=True)
# Funds, ETFs, notes, preferreds, units and warrants out; ADRs, trusts and LPs stay (METHODOLOGY.md, "Universe Rules")
LINE_RULES = {**UNIVERSE_RULES_V7, "version": "ur-7 without its index rule", "index_rule": False,
              "known": tuple(e for e in UNIVERSE_RULES_V7["known"] if e[1] != "ADR")}
# A line that moves this much in one day, up or down, has an unadjusted split or an event that decides its correlations.
# It is 1.8 less a hair: as doubles, 10.50 * 1.8 is more than 18.90
MAX_DAY_FACTOR = 1.799999999
# A line with this many days between two bars stopped trading, or its ticker passed to another company
MAX_GAP_DAYS = 60

# Minimum correlation threshold (Gatev et al. 2006: 0.80 is industry standard)
MIN_CORRELATION = 0.80

# Minimum overlapping trading days (252 = 1 full year)
MIN_COMMON_DAYS = 252

# Maximum market cap ratio (avoid pairing $200B vs $2B)
MAX_MKTCAP_RATIO = 5.0

# US minimum market cap (large-cap: $1B USD)
MIN_MKTCAP_USD = 1_000_000_000

# First price day in the screening window
LOOKBACK_DATE = "2024-01-01"

SECTORS = [
    "Financial Services",
    "Real Estate",
    "Energy",
    "Consumer Cyclical",
    "Utilities",
    "Communication Services",
    "Technology",
    "Healthcare",
    "Industrials",
    "Basic Materials",
    "Consumer Defensive",
]

US_LINES = f"""p.country = 'US'
      AND p.sector IS NOT NULL
      AND p.symbol NOT LIKE '%.%'
      AND p.symbol NOT LIKE '%-%'
      AND LENGTH(p.symbol) <= 5
      AND {screen_ordinary_sql("p.symbol", cfg=LINE_RULES)}
      AND {screen_not_shell_sql("p.symbol")}
      AND NOT EXISTS (SELECT 1 FROM profile _b WHERE _b.symbol = p.symbol
                      AND _b.description ILIKE '%business development company%')"""

CAP_FILTER = f"""period = 'FY'
      AND marketCap IS NOT NULL
      AND marketCap > {MIN_MKTCAP_USD}"""
MKTCAP_SQL = f"""
    SELECT symbol, marketCap,
        ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY date DESC) AS rn
    FROM key_metrics
    WHERE {CAP_FILTER}"""

UNIVERSE_CTE = """
WITH mktcap AS ({mktcap_sql}
),
universe AS (
    SELECT p.symbol, p.sector, p.industry, m.marketCap
    FROM profile p JOIN mktcap m ON p.symbol = m.symbol AND m.rn = 1
    WHERE {us_lines} {leave_out}
    QUALIFY {profile_rank} = 1
)
"""

UNIVERSE_SQL = """
SELECT sector, COUNT(*) AS stocks
FROM universe
GROUP BY sector
ORDER BY stocks DESC
"""

PRICE_WINDOW_SQL = f"""
SELECT MIN(date) AS prices_from, MAX(date) AS prices_to
FROM stock_eod
WHERE symbol IN (SELECT symbol FROM universe) AND date >= '{LOOKBACK_DATE}'
"""

BARS_SQL = f"""
    SELECT symbol, CAST(date AS DATE) AS trade_date, adjClose,
        LAG(adjClose) OVER (PARTITION BY symbol ORDER BY date) AS prev_close,
        LAG(CAST(date AS DATE)) OVER (PARTITION BY symbol ORDER BY date) AS prev_date
    FROM stock_eod
    WHERE symbol IN (SELECT symbol FROM {{lines}})
      AND date >= '{LOOKBACK_DATE}'"""
# True on a bar of BARS_SQL that keeps its line out of every pair
PRICE_FAULT = f"""adjClose >= {MAX_DAY_FACTOR} * prev_close
                     OR prev_close >= {MAX_DAY_FACTOR} * adjClose
                     OR trade_date - prev_date >= {MAX_GAP_DAYS}"""

SECTOR_PAIRS_SQL = """
, sector_stocks AS (
    SELECT * FROM universe WHERE sector = '{sector}'
),
bars AS ({bars}
),
daily_ret AS (
    SELECT symbol, trade_date, (adjClose - prev_close) / NULLIF(prev_close, 0) AS ret
    FROM bars
    QUALIFY NOT BOOL_OR({price_fault}) OVER (PARTITION BY symbol)
)
SELECT
    a.symbol AS symbol_a,
    b.symbol AS symbol_b,
    sa.sector,
    sa.industry AS industry_a,
    sb.industry AS industry_b,
    (sa.industry = sb.industry) AS same_industry,
    ROUND(CORR(a.ret, b.ret), 4) AS correlation,
    COUNT(*) AS common_days,
    ROUND(sa.marketCap / 1e9, 2) AS mktcap_a_bn,
    ROUND(sb.marketCap / 1e9, 2) AS mktcap_b_bn,
    ROUND(
        GREATEST(sa.marketCap, sb.marketCap)
        / NULLIF(LEAST(sa.marketCap, sb.marketCap), 0), 2
    ) AS mktcap_ratio
FROM daily_ret a
JOIN daily_ret b ON a.trade_date = b.trade_date AND a.symbol < b.symbol
JOIN sector_stocks sa ON a.symbol = sa.symbol
JOIN sector_stocks sb ON b.symbol = sb.symbol
WHERE a.ret IS NOT NULL AND b.ret IS NOT NULL
GROUP BY a.symbol, b.symbol, sa.sector, sa.industry, sb.industry,
    sa.marketCap, sb.marketCap
HAVING COUNT(*) >= {min_common_days}
  AND CORR(a.ret, b.ret) >= {min_corr}
  AND {distinct_returns}
  AND GREATEST(sa.marketCap, sb.marketCap)
      / NULLIF(LEAST(sa.marketCap, sb.marketCap), 0) <= {max_mktcap_ratio}
ORDER BY correlation DESC, symbol_a, symbol_b
"""


def print_universe(rows):
    """Show current universe size by sector."""
    total = sum(r["stocks"] for r in rows)
    print(f"{'Sector':<30} {'Stocks':>6}")
    print("-" * 38)
    for r in rows:
        print(f"{r['sector']:<30} {r['stocks']:>6,}")
    print("-" * 38)
    print(f"{'TOTAL':<30} {total:>6,}")
    print(f"\nMin market cap: ${MIN_MKTCAP_USD/1e9:.0f}B | Universe: US only")


def other_lines_term(cr):
    """The term that keeps one line of each company, the same in a one-sector run and a --global one. A line with a
    price fault gives way to one without, such as a renamed company's old ticker."""
    large = f"key_metrics WHERE {CAP_FILTER}"
    where = f"{US_LINES} AND p.symbol IN (SELECT symbol FROM {large})"
    sound = (f"p.symbol NOT IN (SELECT symbol FROM ({BARS_SQL.format(lines=large)}) "
             f"GROUP BY symbol HAVING BOOL_OR({PRICE_FAULT}))")
    return leave_out_sql(other_lines(cr, where, f"DATE '{LOOKBACK_DATE}'", MIN_COMMON_DAYS, sound), "p.symbol")


def run_sector(cr, sector, universe, min_corr, verbose=False):
    """Run the pairwise correlation screen for one sector."""
    sql = universe + SECTOR_PAIRS_SQL.format(
        sector=sector.replace("'", "''"),
        distinct_returns=distinct_sql("a.ret", "b.ret"),
        bars=BARS_SQL.format(lines="sector_stocks"),
        price_fault=PRICE_FAULT,
        min_common_days=MIN_COMMON_DAYS,
        min_corr=min_corr,
        max_mktcap_ratio=MAX_MKTCAP_RATIO,
    )
    if verbose:
        print(f"Screening sector: {sector}")
    rows = cr.query(sql, verbose=verbose)
    return rows or []


def print_pairs(rows, sector=None, limit=20):
    """Print a summary of candidate pairs."""
    if not rows:
        print("  No candidate pairs found.")
        return
    header = f"{'Symbol A':<10} {'Symbol B':<10} {'Corr':>6} {'Industry':<35} {'MCap Ratio':>10}"
    print(header)
    print("-" * len(header))
    for r in rows[:limit]:
        industry = (r.get("industry_a") or "")[:33]
        if r.get("same_industry") is False:
            industry += "*"
        print(
            f"{r['symbol_a']:<10} {r['symbol_b']:<10} "
            f"{float(r['correlation']):>6.4f} {industry:<35} {float(r['mktcap_ratio']):>10.1f}x"
        )
    if len(rows) > limit:
        print(f"  ... and {len(rows) - limit} more pairs")
    print(f"\n  Total: {len(rows)} candidate pairs")
    if any(r.get("same_industry") is False for r in rows[:limit]):
        print("  * = cross-industry pair (same sector, different industry)")


def save_csv(rows, output_path):
    """Save candidate pairs to CSV."""
    if not rows:
        return
    fieldnames = list(rows[0].keys())
    with open(output_path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Saved {len(rows)} pairs to {output_path}")


def correlation_stats(rows):
    correlations = [float(r["correlation"]) for r in rows]
    return {
        "avg_correlation": round(sum(correlations) / len(correlations), 4),
        "max_correlation": max(correlations),
    }


def screen_sectors(cr, universe, args):
    pairs = []
    breakdown = []
    for sector in SECTORS:
        rows = run_sector(cr, sector, universe, args.min_corr, args.verbose)
        same = sum(1 for r in rows if r.get("same_industry"))
        print(f"  {sector:<30} {len(rows):>5} pairs ({same} same-industry)")
        if rows:
            pairs.extend(rows)
            breakdown.append({
                "sector": sector,
                "pair_count": len(rows),
                "same_industry_count": same,
                **correlation_stats(rows),
                "min_correlation": min(float(r["correlation"]) for r in rows),
            })

    return pairs, breakdown


def run_global(cr, universe, args):
    pairs, breakdown = screen_sectors(cr, universe, args)
    if not pairs:
        print("No candidate pairs found.")
        return

    same = sum(s["same_industry_count"] for s in breakdown)
    stats = correlation_stats(pairs)
    print(f"\nTotal candidate pairs: {len(pairs)}")
    print(f"Same-industry: {same} ({100 * same / len(pairs):.1f}%)")
    print(f"Avg correlation: {stats['avg_correlation']:.4f}")
    if not args.output:
        return

    sizes = [r["stocks"] for r in cr.query(universe + UNIVERSE_SQL, verbose=args.verbose)]
    window, = cr.query(universe + PRICE_WINDOW_SQL, verbose=args.verbose)
    summary = {
        "run_date": datetime.now(timezone.utc).date().isoformat(),
        "prices_from": str(window["prices_from"]),
        "prices_to": str(window["prices_to"]),
        "universe_size": sum(sizes),
        "same_sector_pairs": sum(n * (n - 1) // 2 for n in sizes),
        "screen_rules": LINE_RULES["version"],
        "total_pairs": len(pairs),
        "min_correlation_threshold": args.min_corr,
        "max_mktcap_ratio": MAX_MKTCAP_RATIO,
        "min_common_days": MIN_COMMON_DAYS,
        **stats,
        "same_industry_pairs": same,
        "cross_industry_pairs": sum(r.get("same_industry") is False for r in pairs),
        "sector_breakdown": sorted(breakdown, key=lambda s: s["sector"]),
    }
    save_csv(pairs, args.output)
    with Path(args.output).with_name("screening_summary.json").open("w") as f:
        json.dump(summary, f, indent=2)
        f.write("\n")


def main():
    parser = argparse.ArgumentParser(
        description="Pairs trading candidate screen (US large-cap)"
    )
    parser.add_argument(
        "--sector",
        type=str,
        help=f"Screen a specific sector. Options: {', '.join(SECTORS)}",
    )
    parser.add_argument(
        "--global",
        dest="global_screen",
        action="store_true",
        help="Screen all sectors and aggregate results",
    )
    parser.add_argument(
        "--universe",
        action="store_true",
        help="Show current universe size by sector (no correlation computation)",
    )
    parser.add_argument("--output", type=str, help="Save results to CSV")
    parser.add_argument(
        "--min-corr",
        type=float,
        default=MIN_CORRELATION,
        help=f"Minimum correlation threshold (default: {MIN_CORRELATION})",
    )
    parser.add_argument("--verbose", action="store_true", help="Show API progress")
    parser.add_argument("--api-key", type=str, help="API key (or set CR_API_KEY env var)")
    args = parser.parse_args()

    cr = CetaResearch(api_key=args.api_key)
    cr.query = functools.partial(cr.query, **QUERY_OPTIONS)
    universe = UNIVERSE_CTE.format(mktcap_sql=MKTCAP_SQL, us_lines=US_LINES, leave_out=other_lines_term(cr),
                                   profile_rank=PROFILE_RANK)
    if args.universe:
        print_universe(cr.query(universe + UNIVERSE_SQL, verbose=args.verbose))
        return

    print(f"Pairs Screening: US stocks > ${MIN_MKTCAP_USD/1e9:.0f}B market cap")
    print(f"Filters: correlation >= {args.min_corr}, mktcap ratio <= {MAX_MKTCAP_RATIO}x, "
          f">= {MIN_COMMON_DAYS} common days\n")

    if args.global_screen:
        run_global(cr, universe, args)
        return

    sector = args.sector or "Energy"
    if args.sector:
        print(f"Sector: {sector}\n")
    else:
        print(f"Running demo sector: {sector}")
        print("(Use --sector <name> for a specific sector, or --global for all)\n")
    rows = run_sector(cr, sector, universe, args.min_corr, args.verbose)
    print_pairs(rows)
    if args.sector and args.output:
        save_csv(rows, args.output)


if __name__ == "__main__":
    main()
