#!/usr/bin/env python3
"""
Post-Stock Split Performance Event Study

Measures cumulative abnormal returns (CAR) around forward stock splits, 2000-2025.
Tests the "post-split drift" hypothesis from Fama et al. (1969) and Ikenberry et al. (1996).

Key finding: Positive pre-split CAR (+1.31% at T-5, t=3.81). No significant post-split drift (+0.58% at T+252, ns).
  2-for-1 splits: +2.58% at T+252 (t=2.45, significant). The published 5-for-1+ -11.67% (t=-4.00)
  decomposes into fund/ETF share splits and mis-encoded >25:1 records; the genuine common-stock leg
  is -7.14% (t=-1.47, ns). Both artifact groups are now excluded by default (see --include-funds,
  --max-ratio), so a fresh run yields a smaller, cleaner sample than the committed results/.
The traditional long-side signal does NOT hold in 2000-2025 US data.

Usage:
    python3 stock-split/backtest.py                                      # default settings
    python3 stock-split/backtest.py --output results/ --verbose
    python3 stock-split/backtest.py --min-mktcap 1000000000 --verbose   # $1B+ only
    python3 stock-split/backtest.py --start-year 2010 --end-year 2025   # recent period only
    python3 stock-split/backtest.py --exchange NYSE,NASDAQ,AMEX --verbose  # US only

Data source: Ceta Research SQL API (FMP financial data warehouse)
Requires: CR_API_KEY environment variable (get key at cetaresearch.com)
"""

import argparse
import duckdb
import json
import math
import os
import sys
import csv
from datetime import date, timedelta
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import known_defects
from cr_client import CetaResearch
from data_utils import (query_parquet, get_local_benchmark, LOCAL_INDEX_BENCHMARKS, LagRule, LAG_RULES_V3,
                        EVENT_CAP_COLUMNS, typed_if_empty, undated_cap_sql)
from cli_utils import get_mktcap_threshold, EXCHANGE_PRESETS

# ─── Parameters ───────────────────────────────────────────────────────────────
LAG_RULES = LAG_RULES_V3
STRATEGY_NAME = "Post-Stock Split Performance"
# DEFAULT_MKTCAP_MIN removed - now computed per-exchange via get_mktcap_threshold(use_low_threshold=True)
DEFAULT_MIN_RATIO = 1.5             # Minimum forward split ratio
DEFAULT_MAX_RATIO = 25.0            # Above this: mis-encoded reverse splits / IPO conversions
DEFAULT_START_YEAR = 2000
DEFAULT_END_YEAR = 2025
WINDOWS = [1, 5, 21, 63, 126, 252]  # Post-event windows (trading days)
PRE_WINDOWS = [-5]                   # Pre-event window
MAX_RETURN_CAP = 2.0                 # Cap extreme single-window returns (data artifacts)


def classify_split_ratio(ratio: float) -> str:
    if abs(ratio - 2.0) < 0.01:
        return "2-for-1"
    elif abs(ratio - 3.0) < 0.01:
        return "3-for-1"
    elif abs(ratio - 4.0) < 0.01:
        return "4-for-1"
    elif ratio >= 5.0:
        return "5-for-1+"
    return "other"


# ─── Data Fetching ────────────────────────────────────────────────────────────

def fetch_splits_and_prices(client, con, args, verbose, benchmark_symbol="SPY", lag=None):
    """Load split events, market cap filter, benchmark prices, and stock prices into DuckDB."""
    lag = lag if lag is not None else LagRule(LAG_RULES)

    # 1. Load splits events
    exchange_filter = ""
    sym_filter = "1=1"
    if args.exchanges:
        ex_list = ", ".join(f"'{e}'" for e in args.exchanges)
        exchange_filter = f"AND p.exchange IN ({ex_list})"
        sym_filter = f"symbol IN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({ex_list}))"

    # Fund/ETF share splits are not the retail "stock split" event this study is
    # about, and they carried the retired -11.7% 5-for-1+ headline (fund splits
    # -12.4 n=98 plus mis-encoded reverse splits at ratios > 25, -40.9 n=11).
    # Guard both by default; --include-funds / --max-ratio restore the old universe.
    fund_filter = ""
    if not args.include_funds:
        fund_filter = ("AND (p.symbol IS NULL OR "
                       "(COALESCE(p.isFund, FALSE) = FALSE AND COALESCE(p.isEtf, FALSE) = FALSE))")

    print("  Loading split events...")
    splits_sql = f"""
        SELECT s.symbol,
               CAST(s.date AS DATE) AS event_date,
               CAST(s.numerator AS FLOAT) / NULLIF(s.denominator, 0) AS split_ratio
        FROM splits_calendar s
        LEFT JOIN profile p ON s.symbol = p.symbol
        WHERE s.numerator IS NOT NULL
          AND s.denominator IS NOT NULL
          AND s.denominator > 0
          AND s.numerator > s.denominator
          AND CAST(s.numerator AS FLOAT) / s.denominator >= {args.min_ratio}
          AND CAST(s.numerator AS FLOAT) / s.denominator <= {args.max_ratio}
          AND CAST(s.date AS DATE) >= '{args.start_year}-01-01'
          AND CAST(s.date AS DATE) <= '{args.end_year}-12-31'
          {exchange_filter}
          {fund_filter}
    """
    n_splits = query_parquet(client, splits_sql, con, "raw_splits",
                             verbose=verbose, memory_mb=4096, threads=2)
    print(f"    -> {n_splits} raw forward split events")

    # 2. Market cap filter (most recent FY key_metrics before event)
    print("  Applying market cap filter...")
    km_sql = f"""
        SELECT symbol, dateEpoch AS filing_epoch, marketCap
        FROM key_metrics
        WHERE period = 'FY' AND marketCap IS NOT NULL AND marketCap > 0
          AND {sym_filter}
    """
    n_caps = query_parquet(client, km_sql, con, "km_cache", verbose=verbose, memory_mb=4096, threads=2)
    typed_if_empty(con, "km_cache", n_caps, EVENT_CAP_COLUMNS)
    lag.load(client, con, args.exchanges, ["km_cache"], sym_filter, verbose=verbose)

    con.execute(f"""
        CREATE TABLE events AS
        WITH ranked AS (
            SELECT s.symbol, s.event_date, s.split_ratio, km.marketCap,
                   ROW_NUMBER() OVER (PARTITION BY s.symbol, s.event_date
                                      ORDER BY km.filing_epoch DESC, km.marketCap DESC NULLS LAST,
                                               s.split_ratio DESC NULLS LAST) AS rn
            FROM raw_splits s
            LEFT JOIN km_cache km ON s.symbol = km.symbol AND km.avail_epoch <= EPOCH(s.event_date)
        )
        SELECT symbol, event_date, split_ratio
        FROM ranked
        WHERE rn = 1 AND (marketCap IS NULL OR marketCap > {args.min_mktcap})
          AND NOT {undated_cap_sql("km_cache", "ranked.symbol", "EPOCH(event_date)")}
        QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, event_date ORDER BY split_ratio DESC) = 1
    """)

    n_events = con.execute("SELECT COUNT(*) FROM events").fetchone()[0]
    cat_rows = con.execute("""
        SELECT CASE
                 WHEN ABS(split_ratio - 2.0) < 0.01 THEN '2-for-1'
                 WHEN ABS(split_ratio - 3.0) < 0.01 THEN '3-for-1'
                 WHEN ABS(split_ratio - 4.0) < 0.01 THEN '4-for-1'
                 WHEN split_ratio >= 5.0 THEN '5-for-1+'
                 ELSE 'other'
               END AS cat, COUNT(*) AS n
        FROM events GROUP BY 1 ORDER BY 2 DESC
    """).fetchall()
    cat_str = ", ".join(f"{cat}: {n}" for cat, n in cat_rows)
    print(f"    -> {n_events} events after market cap filter ({cat_str})")

    # 3. Benchmark prices
    print(f"  Loading benchmark prices ({benchmark_symbol})...")
    bench_sql = f"""
        SELECT CAST(date AS DATE) AS trade_date, adjClose
        FROM stock_eod
        WHERE symbol = '{benchmark_symbol}'
          AND CAST(date AS DATE) >= '{args.start_year - 1}-01-01'
          AND CAST(date AS DATE) <= '{args.end_year + 1}-12-31'
          AND adjClose IS NOT NULL AND adjClose > 0
    """
    n_bench = query_parquet(client, bench_sql, con, "benchmark_prices",
                          verbose=verbose, memory_mb=4096, threads=2)
    print(f"    -> {n_bench} {benchmark_symbol} price records")

    # 4. Stock prices in batches
    unique_syms = [r[0] for r in con.execute("SELECT DISTINCT symbol FROM events").fetchall()]
    print(f"  Loading prices for {len(unique_syms)} unique symbols (may take a few minutes)...")
    batch_size = 500
    batches = [unique_syms[i:i + batch_size] for i in range(0, len(unique_syms), batch_size)]

    for i, batch in enumerate(batches):
        sym_list = ", ".join(f"'{s}'" for s in batch)
        price_sql = f"""
            SELECT symbol, CAST(date AS DATE) AS trade_date, adjClose
            FROM stock_eod
            WHERE symbol IN ({sym_list})
              AND CAST(date AS DATE) >= '{args.start_year - 1}-01-01'
              AND CAST(date AS DATE) <= '{args.end_year + 1}-12-31'
              AND adjClose IS NOT NULL AND adjClose > 0
        """
        query_parquet(client, price_sql, con, f"prices_batch_{i}",
                      verbose=False, memory_mb=4096, threads=2)
        if verbose:
            print(f"    Batch {i + 1}/{len(batches)} loaded")

    # Merge price batches
    if batches:
        union_sql = " UNION ALL ".join(f"SELECT * FROM prices_batch_{i}" for i in range(len(batches)))
        con.execute(f"CREATE TABLE stock_prices AS {union_sql}")
    else:
        con.execute("CREATE TABLE stock_prices (symbol VARCHAR, trade_date DATE, adjClose DOUBLE)")

    n_prices = con.execute("SELECT COUNT(*) FROM stock_prices").fetchone()[0]
    print(f"    -> {n_prices} stock price records loaded")


# ─── Event Study (DuckDB SQL) ─────────────────────────────────────────────────

def run_event_study(con, all_windows, verbose, offset_days=0):
    """Compute CAR for all events at all windows using DuckDB SQL.

    Args:
        offset_days: int - for post-event windows, shift base price forward by N
                     trading days (1 = MOC execution, 0 = same-day legacy)
    """
    print("  Building trading day index...")
    con.execute("""
        CREATE TABLE trading_days AS
        SELECT trade_date, ROW_NUMBER() OVER (ORDER BY trade_date) AS day_num
        FROM benchmark_prices
        ORDER BY trade_date
    """)

    print("  Mapping events to T0 trading days...")
    # For each event, find nearest trading day at or after event_date (up to +5 calendar days)
    con.execute("""
        CREATE TABLE event_t0 AS
        WITH nearest AS (
            SELECT e.symbol, e.event_date, e.split_ratio,
                   td.day_num AS t0_num, td.trade_date AS t0_date,
                   ROW_NUMBER() OVER (PARTITION BY e.symbol, e.event_date ORDER BY td.trade_date) AS rn
            FROM events e
            JOIN trading_days td
                ON td.trade_date >= e.event_date
                AND td.trade_date <= e.event_date + INTERVAL '5' DAY
        )
        SELECT symbol, event_date, split_ratio, t0_num, t0_date
        FROM nearest WHERE rn = 1
    """)

    print(f"  Getting base prices (offset={offset_days})...")
    if offset_days > 0:
        con.execute(f"""
            CREATE TABLE event_base_prices AS
            SELECT t.symbol, t.event_date, t.split_ratio, t.t0_num, t.t0_date,
                   sp_t0.adjClose AS t0_stock, bench_t0.adjClose AS t0_bench,
                   sp_t1.adjClose AS t1_stock, bench_t1.adjClose AS t1_bench
            FROM event_t0 t
            JOIN stock_prices sp_t0 ON sp_t0.symbol = t.symbol AND sp_t0.trade_date = t.t0_date
            JOIN benchmark_prices bench_t0 ON bench_t0.trade_date = t.t0_date
            JOIN trading_days td_t1 ON td_t1.day_num = t.t0_num + {offset_days}
            JOIN stock_prices sp_t1 ON sp_t1.symbol = t.symbol AND sp_t1.trade_date = td_t1.trade_date
            JOIN benchmark_prices bench_t1 ON bench_t1.trade_date = td_t1.trade_date
            WHERE sp_t0.adjClose > 0 AND bench_t0.adjClose > 0
              AND sp_t1.adjClose > 0 AND bench_t1.adjClose > 0
        """)
    else:
        con.execute("""
            CREATE TABLE event_base_prices AS
            SELECT t.symbol, t.event_date, t.split_ratio, t.t0_num, t.t0_date,
                   sp.adjClose AS t0_stock, bench.adjClose AS t0_bench,
                   sp.adjClose AS t1_stock, bench.adjClose AS t1_bench
            FROM event_t0 t
            JOIN stock_prices sp ON sp.symbol = t.symbol AND sp.trade_date = t.t0_date
            JOIN benchmark_prices bench ON bench.trade_date = t.t0_date
            WHERE sp.adjClose > 0 AND bench.adjClose > 0
        """)

    n_with_base = con.execute("SELECT COUNT(*) FROM event_base_prices").fetchone()[0]
    print(f"    -> {n_with_base} events with base prices")

    # Compute CAR for each event at each window
    # Pre-event windows (offset < 0): base = T0 prices (event date close)
    # Post-event windows (offset >= 0): base = T1 prices (MOC execution base)
    windows_values = ", ".join(f"({w})" for w in all_windows)
    print(f"  Computing CAR for windows {all_windows}...")
    con.execute(f"""
        CREATE TABLE car_results AS
        WITH windows AS (
            SELECT * FROM (VALUES {windows_values}) t(window_offset)
        ),
        event_windows AS (
            SELECT t.symbol, t.event_date, t.split_ratio, t.t0_num,
                   t.t0_stock, t.t0_bench, t.t1_stock, t.t1_bench,
                   w.window_offset
            FROM event_base_prices t CROSS JOIN windows w
        ),
        window_dates AS (
            SELECT ew.*, td.trade_date AS window_date
            FROM event_windows ew
            JOIN trading_days td ON td.day_num = ew.t0_num + ew.window_offset
        ),
        raw_returns AS (
            SELECT
                wd.symbol, wd.event_date, wd.split_ratio, wd.window_offset,
                CASE WHEN wd.window_offset < 0
                     THEN (sp.adjClose - wd.t0_stock) / wd.t0_stock
                     ELSE (sp.adjClose - wd.t1_stock) / wd.t1_stock
                END * 100 AS stock_ret,
                CASE WHEN wd.window_offset < 0
                     THEN (bench.adjClose - wd.t0_bench) / wd.t0_bench
                     ELSE (bench.adjClose - wd.t1_bench) / wd.t1_bench
                END * 100 AS bench_ret,
                CASE
                    WHEN ABS(wd.split_ratio - 2.0) < 0.01 THEN '2-for-1'
                    WHEN ABS(wd.split_ratio - 3.0) < 0.01 THEN '3-for-1'
                    WHEN ABS(wd.split_ratio - 4.0) < 0.01 THEN '4-for-1'
                    WHEN wd.split_ratio >= 5.0 THEN '5-for-1+'
                    ELSE 'other'
                END AS category
            FROM window_dates wd
            JOIN stock_prices sp ON sp.symbol = wd.symbol AND sp.trade_date = wd.window_date
            JOIN benchmark_prices bench ON bench.trade_date = wd.window_date
            WHERE sp.adjClose > 0 AND bench.adjClose > 0
        )
        SELECT symbol, event_date, split_ratio, window_offset,
               stock_ret, bench_ret,
               stock_ret - bench_ret AS car,
               category
        FROM raw_returns
        WHERE ABS(stock_ret / 100) <= {MAX_RETURN_CAP}
          AND ABS(bench_ret / 100) <= {MAX_RETURN_CAP}
    """)

    n_results = con.execute("SELECT COUNT(*) FROM car_results").fetchone()[0]
    print(f"    -> {n_results} event-window CAR observations")
    return n_results


# ─── Aggregation ─────────────────────────────────────────────────────────────

def aggregate(con, all_windows):
    """Compute summary statistics by window and by category using DuckDB SQL."""

    def window_label(w):
        return f"T{'+' if w >= 0 else ''}{w}"

    # Overall CAR by window
    overall = {}
    for w in all_windows:
        lbl = window_label(w)
        row = con.execute(f"""
            SELECT COUNT(*) as n,
                   ROUND(AVG(car), 3) as mean_car,
                   ROUND(MEDIAN(car), 3) as median_car,
                   ROUND(AVG(car) / NULLIF(STDDEV(car) / SQRT(COUNT(*)), 0), 2) as t_stat,
                   ROUND(SUM(CASE WHEN car > 0 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) as hit_rate
            FROM car_results
            WHERE window_offset = {w}
        """).fetchone()
        n, mean, median, t, hit = row
        overall[lbl] = {
            "mean_car": mean,
            "median_car": median,
            "t_stat": t,
            "n": n,
            "hit_rate": hit,
            "significant_5pct": abs(t or 0) > 1.96,
            "significant_1pct": abs(t or 0) > 2.576,
        }

    # By category
    categories = ["2-for-1", "3-for-1", "4-for-1", "5-for-1+", "other"]
    by_cat = {}
    for cat in categories:
        n_total = con.execute(f"""
            SELECT COUNT(DISTINCT symbol || '_' || CAST(event_date AS VARCHAR))
            FROM car_results WHERE category = '{cat}'
        """).fetchone()[0]
        cat_windows = {}
        for w in all_windows:
            lbl = window_label(w)
            row = con.execute(f"""
                SELECT COUNT(*) as n,
                       ROUND(AVG(car), 3) as mean_car,
                       ROUND(MEDIAN(car), 3) as median_car,
                       ROUND(AVG(car) / NULLIF(STDDEV(car) / SQRT(COUNT(*)), 0), 2) as t_stat,
                       ROUND(SUM(CASE WHEN car > 0 THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 1) as hit_rate
                FROM car_results
                WHERE window_offset = {w} AND category = '{cat}'
            """).fetchone()
            n, mean, median, t, hit = row
            if n and n > 0:
                cat_windows[lbl] = {
                    "mean_car": mean,
                    "median_car": median,
                    "t_stat": t,
                    "n": n,
                    "hit_rate": hit,
                    "significant_5pct": abs(t or 0) > 1.96,
                    "significant_1pct": abs(t or 0) > 2.576,
                }
        by_cat[cat] = {"n": n_total, "windows": cat_windows}

    return overall, by_cat


# ─── Output ──────────────────────────────────────────────────────────────────

def save_results(con, overall, by_cat, all_windows, output_dir, args,
                 benchmark_symbol="SPY", benchmark_name="S&P 500", offset_days=0, *, lag):
    """Save summary_metrics.json and event_returns.csv."""
    os.makedirs(output_dir, exist_ok=True)

    # Date range
    date_row = con.execute("""
        SELECT MIN(CAST(event_date AS VARCHAR)), MAX(CAST(event_date AS VARCHAR))
        FROM car_results
    """).fetchone()
    total_events = con.execute("""
        SELECT COUNT(DISTINCT symbol || '_' || CAST(event_date AS VARCHAR))
        FROM car_results
    """).fetchone()[0]

    summary = {
        "strategy": STRATEGY_NAME,
        "total_events": total_events,
        "date_range": {"first": date_row[0], "last": date_row[1]},
        "parameters": {
            "min_mktcap": args.min_mktcap,
            "min_ratio": args.min_ratio,
            "max_ratio": args.max_ratio,
            "include_funds": args.include_funds,
            "start_year": args.start_year,
            "end_year": args.end_year,
            "exchanges": args.exchanges,
            "windows": all_windows,
            "benchmark": benchmark_symbol,
            "benchmark_name": benchmark_name,
            "offset_days": offset_days,
            "execution": "MOC (next-day base)" if offset_days > 0 else "Same-day",
        },
        "cumulative_abnormal_returns": overall,
        "by_category": by_cat,
        "lag_rule": lag.block(),
        **known_defects.results_block(con),
    }

    json_path = os.path.join(output_dir, "summary_metrics.json")
    with open(json_path, "w") as f:
        json.dump(summary, f, indent=2, default=str)
    print(f"  Saved {json_path}")

    # event_returns.csv (all events, all windows)
    csv_path = os.path.join(output_dir, "event_returns.csv")
    rows = con.execute("""
        SELECT symbol, CAST(event_date AS VARCHAR) as event_date, split_ratio, category,
               window_offset, ROUND(stock_ret, 4) as stock_ret,
               ROUND(bench_ret, 4) as bench_ret, ROUND(car, 4) as car
        FROM car_results
        ORDER BY event_date, symbol, window_offset
    """).fetchall()
    with open(csv_path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["symbol", "event_date", "split_ratio", "category",
                    "window", "stock_ret_pct", "bench_ret_pct", "car_pct"])
        w.writerows(rows)
    print(f"  Saved {csv_path}")

    # event_frequency.csv
    freq_path = os.path.join(output_dir, "event_frequency.csv")
    freq_rows = con.execute("""
        SELECT YEAR(event_date) as year, COUNT(DISTINCT symbol || '_' || CAST(event_date AS VARCHAR)) as total,
               COUNT(DISTINCT CASE WHEN ABS(split_ratio - 2.0) < 0.01 THEN symbol END) as "2-for-1",
               COUNT(DISTINCT CASE WHEN ABS(split_ratio - 3.0) < 0.01 THEN symbol END) as "3-for-1",
               COUNT(DISTINCT CASE WHEN ABS(split_ratio - 4.0) < 0.01 THEN symbol END) as "4-for-1",
               COUNT(DISTINCT CASE WHEN split_ratio >= 5.0 THEN symbol END) as "5-for-1+",
               COUNT(DISTINCT CASE WHEN ABS(split_ratio - 2.0) >= 0.01
                                    AND ABS(split_ratio - 3.0) >= 0.01
                                    AND ABS(split_ratio - 4.0) >= 0.01
                                    AND split_ratio < 5.0 THEN symbol END) as other
        FROM car_results
        WHERE window_offset = 1
        GROUP BY 1 ORDER BY 1
    """).fetchall()
    with open(freq_path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["year", "total", "2-for-1", "3-for-1", "4-for-1", "5-for-1+", "other"])
        w.writerows(freq_rows)
    print(f"  Saved {freq_path}")


def print_summary(overall, all_windows, benchmark_name="S&P 500"):
    """Print results table to console."""
    print("\n" + "=" * 65)
    print(f"  RESULTS: Post-Split CAR (vs {benchmark_name})")
    print("=" * 65)
    print(f"  {'Window':<8}  {'Mean CAR':>9}  {'t-stat':>7}  {'N':>7}  {'Hit%':>6}  Sig")
    print(f"  {'-'*8}  {'-'*9}  {'-'*7}  {'-'*7}  {'-'*6}  ---")
    for w in all_windows:
        lbl = f"T{'+' if w >= 0 else ''}{w}"
        s = overall.get(lbl, {})
        if not s:
            continue
        sig = "**" if s["significant_1pct"] else ("*" if s["significant_5pct"] else "  ")
        t_str = f"{s['t_stat']:>+7.2f}" if s['t_stat'] is not None else "    N/A"
        print(f"  {lbl:<8}  {s['mean_car']:>+9.3f}%  {t_str}  {s['n']:>7,}  "
              f"{s['hit_rate']:>5.1f}%  {sig}")
    print(f"\n  * p<0.05  ** p<0.01")


# ─── Main ─────────────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="Post-Stock Split Performance Event Study")
    parser.add_argument("--api-key", type=str, help="API key (or set CR_API_KEY env var)")
    parser.add_argument("--base-url", type=str, help="API base URL")
    parser.add_argument("--exchange", type=str,
                        help="Exchange filter, comma-separated (e.g. NYSE,NASDAQ,AMEX). "
                             "Default: all exchanges with splits data")
    parser.add_argument("--preset", type=str, choices=sorted(EXCHANGE_PRESETS.keys()),
                        help="Use a preset exchange group (e.g. us, india, uk)")
    parser.add_argument("--output", type=str, default="stock-split/results",
                        help="Output directory (default: stock-split/results)")
    parser.add_argument("--verbose", "-v", action="store_true")
    parser.add_argument("--min-mktcap", type=float, default=None,
                        help="Minimum market cap in local currency (default: auto per exchange)")
    parser.add_argument("--min-ratio", type=float, default=DEFAULT_MIN_RATIO,
                        help=f"Minimum split ratio (default: {DEFAULT_MIN_RATIO})")
    parser.add_argument("--max-ratio", type=float, default=DEFAULT_MAX_RATIO,
                        help=f"Maximum split ratio (default: {DEFAULT_MAX_RATIO}). Ratios above "
                             "this are almost always mis-encoded reverse splits or IPO share "
                             "conversions, not genuine forward splits")
    parser.add_argument("--include-funds", action="store_true",
                        help="Include fund/ETF share splits (excluded by default; they are "
                             "distributions mechanics, not the stock-split event)")
    parser.add_argument("--start-year", type=int, default=DEFAULT_START_YEAR)
    parser.add_argument("--end-year", type=int, default=DEFAULT_END_YEAR)
    parser.add_argument("--no-next-day", action="store_true",
                        help="Use same-day close as base (legacy biased behavior)")
    args = parser.parse_args()

    # Resolve exchanges from --preset or --exchange
    if args.preset:
        preset = EXCHANGE_PRESETS[args.preset]
        args.exchanges = preset["exchanges"]
    elif args.exchange:
        args.exchanges = [e.strip().upper() for e in args.exchange.split(",")]
    else:
        args.exchanges = None

    if args.min_mktcap is None:
        args.min_mktcap = get_mktcap_threshold(args.exchanges, use_low_threshold=True)

    # Execution model
    offset_days = 0 if args.no_next_day else 1
    exec_model = "Same-day (legacy)" if args.no_next_day else "MOC (next-day base)"

    # Benchmark
    benchmark_symbol, benchmark_name = get_local_benchmark(args.exchanges)

    client = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    con = duckdb.connect(":memory:")

    print("=" * 65)
    print(f"  {STRATEGY_NAME}")
    period = f"{args.start_year}-{args.end_year}"
    exch = " | ".join(args.exchanges) if args.exchanges else "All exchanges"
    print(f"  Period: {period} | Exchange: {exch}")
    mktcap_label = f"{args.min_mktcap/1e9:.0f}B" if args.min_mktcap >= 1e9 else f"{args.min_mktcap/1e6:.0f}M"
    print(f"  Min mktcap: {mktcap_label} local | Min split ratio: {args.min_ratio}x")
    print(f"  Execution: {exec_model} | Benchmark: {benchmark_name} ({benchmark_symbol})")
    print("=" * 65)

    all_windows = PRE_WINDOWS + WINDOWS

    print("\nPhase 1: Loading data...")
    lag = LagRule(LAG_RULES)
    fetch_splits_and_prices(client, con, args, args.verbose,
                            benchmark_symbol=benchmark_symbol, lag=lag)

    print("\nPhase 2: Running event study...")
    run_event_study(con, all_windows, args.verbose, offset_days=offset_days)

    print("\nPhase 3: Aggregating results...")
    overall, by_cat = aggregate(con, all_windows)

    print_summary(overall, all_windows, benchmark_name)

    print("\nPhase 4: Saving results...")
    save_results(con, overall, by_cat, all_windows, args.output, args,
                 benchmark_symbol=benchmark_symbol, benchmark_name=benchmark_name,
                 offset_days=offset_days, lag=lag)
    print("\nDone.")


if __name__ == "__main__":
    main()
