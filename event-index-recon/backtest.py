#!/usr/bin/env python3
"""
Index Reconstitution Event Study
S&P 500 and NASDAQ-100 addition/removal effects, 2000-2025.

Measures cumulative abnormal returns (CAR) around index changes and simulates
a "long removals at T+21" portfolio strategy to produce CAGR/Sharpe/MaxDD metrics.

Key data note: each constituent history table (historical_sp500_constituent,
historical_nasdaq_constituent, historical_dowjones_constituent) is a change log. The event
date for BOTH additions and removals is 'dateAdded' (text, parsed via TRY_STRPTIME): a removed
stock leaves on the day its replacement joins. The 'date' column has held the change date since
April 2026, but on some rows it falls a day or more off 'dateAdded', so it isn't used.

A row with the same ticker in symbol and removedTicker is a company that left with nobody named
in its place: a removal, never an addition.

Usage:
    # S&P 500 (default)
    python3 event-index-recon/backtest.py

    # NASDAQ-100
    python3 event-index-recon/backtest.py --index nasdaq100

    # Both indices
    python3 event-index-recon/backtest.py --global

    # Save results
    python3 event-index-recon/backtest.py --output results/sp500_results.json --verbose
"""

import argparse
import csv
import json
import os
import statistics
import sys
import time
from datetime import date, datetime, timedelta

import duckdb

TOPIC_DIR = os.path.dirname(os.path.abspath(__file__))
sys.path[:0] = [TOPIC_DIR, os.path.dirname(TOPIC_DIR)]
import known_defects
from cr_client import CetaResearch
from data_utils import remove_price_oscillations
from metrics import compute_metrics, compute_annual_returns, format_metrics
from price_faults import adjustment_jumps, split_faults

STRATEGY_NAME = "Index Reconstitution Event Study"
START_YEAR = 2000
END_DATE = "2026-01-31"
WINDOWS = [1, 5, 21, 63]      # Trading-day windows for CAR measurement
HOLD_WINDOW = 21               # Primary hold window for portfolio simulation
RISK_FREE_RATE = 0.02          # US 10Y Treasury proxy

# Data quality thresholds
MIN_ENTRY_PRICE = 1.0          # skip stocks with entry price < $1 (bad adjClose)
MAX_SINGLE_RETURN = 2.0        # cap single-event return at 200% in portfolio sim

INDEX_CONFIGS = {
    "sp500": {
        "name": "S&P 500",
        "table": "historical_sp500_constituent",
        "benchmark_etf": "SPY",
        "slug": "SP500",
    },
    "nasdaq100": {
        "name": "NASDAQ-100",
        "table": "historical_nasdaq_constituent",
        "benchmark_etf": "QQQ",
        "slug": "NDX",
    },
}

ALL_INDICES = ["sp500", "nasdaq100"]


# ---------------------------------------------------------------------------
# Phase 1: Fetch events from API
# ---------------------------------------------------------------------------

def log_events(rows):
    """Addition and removal events in the change log's rows, one per ticker, day and category, oldest first.

    Each is a dict with keys: symbol, event_date, category, reason.
    """
    events = {}
    for row in rows:
        raw_dt = row.get("event_date")
        if isinstance(raw_dt, str):
            evt_date = date.fromisoformat(raw_dt[:10])
        elif isinstance(raw_dt, datetime):
            evt_date = raw_dt.date()
        elif isinstance(raw_dt, date):
            evt_date = raw_dt
        else:
            continue

        added = (row.get("symbol") or "").strip()
        removed = (row.get("removedTicker") or "").strip()
        if added == removed:   # the company left and nobody is named in its place
            added = ""
        for symbol, category in ((added, "addition"), (removed, "removal")):
            if symbol:
                events.setdefault((symbol, evt_date, category), {
                    "symbol": symbol,
                    "event_date": evt_date,
                    "category": category,
                    "reason": row.get("reason", ""),
                })

    return sorted(events.values(), key=lambda e: e["event_date"])


def fetch_events(client, table, verbose=False):
    """Fetch addition and removal events from a constituent history table (see log_events)."""
    sql = f"""
        SELECT DISTINCT
            symbol,
            removedTicker,
            TRY_STRPTIME(dateAdded, '%B %d, %Y') AS event_date,
            reason
        FROM {table}
        WHERE TRY_STRPTIME(dateAdded, '%B %d, %Y') IS NOT NULL
          AND TRY_STRPTIME(dateAdded, '%B %d, %Y') >= '{START_YEAR}-01-01'
          AND TRY_STRPTIME(dateAdded, '%B %d, %Y') <= '{END_DATE}'
        ORDER BY event_date, symbol, removedTicker, reason
    """
    return log_events(client.query(sql, verbose=verbose, strict=True) or [])


# ---------------------------------------------------------------------------
# Phase 2: Fetch prices
# ---------------------------------------------------------------------------

def fetch_prices(client, symbols, benchmark_etf, verbose=False, record=None):
    """Fetch daily prices for event symbols + benchmark, up to each one's last trade: after a takeover, bars repeat
    the last price with no volume. A halted stock trades again, so its bars stay.

    Returns (adjClose, close), each {symbol -> {date_obj -> price}}
    """
    all_syms = list(set(symbols) | {benchmark_etf})
    sym_list = ", ".join(f"'{s}'" for s in all_syms)

    sql = f"""
        SELECT symbol, CAST(date AS DATE) AS trade_date, adjClose, close
        FROM stock_eod
        WHERE symbol IN ({sym_list})
          AND CAST(date AS DATE) >= '{START_YEAR}-01-01'
          AND CAST(date AS DATE) <= '{END_DATE}'
          AND adjClose > 0
        QUALIFY date <= MAX(date) FILTER (WHERE volume > 0) OVER (PARTITION BY symbol)
        ORDER BY symbol, date, adjClose, close NULLS FIRST
    """
    if verbose:
        print(f"  Fetching prices for {len(all_syms)} symbols...")
    rows = client.query(sql, format="json", verbose=verbose, timeout=600, strict=True)
    rows = known_defects.leave_out_rows(rows or [], client, record)
    prices, closes = {}, {}
    for row in rows or []:
        sym = row["symbol"]
        raw_dt = row["trade_date"]
        px = row["adjClose"]
        if raw_dt is None or px is None:
            continue
        if isinstance(raw_dt, str):
            trade_date = date.fromisoformat(raw_dt[:10])
        elif isinstance(raw_dt, datetime):
            trade_date = raw_dt.date()
        else:
            trade_date = raw_dt
        close = row["close"]
        prices.setdefault(sym, {})[trade_date] = float(px)
        closes.setdefault(sym, {})[trade_date] = float(close) if close is not None else None

    return prices, closes


def build_trading_calendar(prices, benchmark_etf):
    """Extract sorted list of trading dates from benchmark price data."""
    bench_prices = prices.get(benchmark_etf, {})
    return sorted(bench_prices.keys())


def clean_price_oscillations(prices, verbose=False):
    """Remove price oscillations from fetched price dict via DuckDB.

    Loads dict into a temporary DuckDB table, runs remove_price_oscillations(),
    then converts back. Catches phantom holiday rows and broken split adjustments.
    """
    price_rows = []
    for sym, dates in prices.items():
        for d, px in dates.items():
            price_rows.append((sym, d, px))

    if not price_rows:
        return prices

    con = duckdb.connect()
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_date DATE, adjClose DOUBLE)")
    con.executemany("INSERT INTO prices_cache VALUES (?, ?, ?)", price_rows)

    result = remove_price_oscillations(con, table_name="prices_cache", verbose=verbose)

    if result["rows_removed"] > 0:
        cleaned = con.execute("SELECT symbol, trade_date, adjClose FROM prices_cache").fetchall()
        prices = {}
        for sym, d, px in cleaned:
            if sym not in prices:
                prices[sym] = {}
            prices[sym][d] = px

    con.close()
    return prices


def get_price_at_offset(prices, symbol, event_date, offset_days, calendar):
    """Get the price at T+offset_days trading days from event_date.

    Returns (price, actual_date) or (None, None) if not found.
    """
    # Find the calendar index for event_date (or next trading day)
    for i, d in enumerate(calendar):
        if d >= event_date:
            target_idx = i + offset_days
            if 0 <= target_idx < len(calendar):
                target_date = calendar[target_idx]
                px = prices.get(symbol, {}).get(target_date)
                if px is not None:
                    return px, target_date
            break
    return None, None


# ---------------------------------------------------------------------------
# Phase 3: Event study analysis
# ---------------------------------------------------------------------------

def compute_event_returns(events, prices, benchmark_etf, calendar, windows, verbose=False):
    """Compute CAR for each event at each window.

    Returns list of dicts with event details + returns at each window.
    """
    results = []
    missing_prices = 0
    total = len(events)

    for i, evt in enumerate(events):
        sym = evt["symbol"]
        event_date = evt["event_date"]
        cat = evt["category"]

        if verbose and i % 100 == 0:
            print(f"  Processing event {i+1}/{total}...")

        # T+0 price (entry)
        p0, t0_date = get_price_at_offset(prices, sym, event_date, 0, calendar)
        bench_p0, _ = get_price_at_offset(prices, benchmark_etf, event_date, 0, calendar)

        if p0 is None or bench_p0 is None:
            missing_prices += 1
            continue

        if p0 < MIN_ENTRY_PRICE:
            missing_prices += 1
            continue

        row = {
            "symbol": sym,
            "event_date": event_date.isoformat(),
            "t0_date": t0_date.isoformat() if t0_date else None,
            "category": cat,
            "reason": evt.get("reason", ""),
            "p0": p0,
        }

        for w in windows:
            pN, tN_date = get_price_at_offset(prices, sym, event_date, w, calendar)
            bench_pN, _ = get_price_at_offset(prices, benchmark_etf, event_date, w, calendar)

            if pN is not None and bench_pN is not None and p0 > 0 and bench_p0 > 0:
                stock_ret = (pN - p0) / p0
                bench_ret = (bench_pN - bench_p0) / bench_p0
                car = stock_ret - bench_ret
                row[f"ret_T{w}"] = round(stock_ret * 100, 4)
                row[f"bench_T{w}"] = round(bench_ret * 100, 4)
                row[f"car_T{w}"] = round(car * 100, 4)
            else:
                row[f"ret_T{w}"] = None
                row[f"bench_T{w}"] = None
                row[f"car_T{w}"] = None

        results.append(row)

    if verbose:
        print(f"  Computed returns for {len(results)}/{total} events ({missing_prices} missing prices)")
    return results


def compute_car_summary(results, windows):
    """Compute mean CAR, t-stat, hit rate by category and window."""
    import math

    categories = ["addition", "removal", "all"]
    summary = {}

    for cat in categories:
        if cat == "all":
            subset = results
        else:
            subset = [r for r in results if r["category"] == cat]

        if not subset:
            continue

        summary[cat] = {"n_events": len(subset), "windows": {}}

        for w in windows:
            key = f"car_T{w}"
            cars = [r[key] for r in subset if r.get(key) is not None]
            n = len(cars)
            if n < 2:
                continue

            mean_car = sum(cars) / n
            median_car = statistics.median(cars)
            variance = sum((x - mean_car) ** 2 for x in cars) / (n - 1)
            std = math.sqrt(variance)
            t_stat = (mean_car / (std / math.sqrt(n))) if std > 0 else 0
            hit_rate = sum(1 for c in cars if c > 0) / n * 100

            summary[cat]["windows"][f"T+{w}"] = {
                "mean_car_pct": round(mean_car, 4),
                "median_car_pct": round(median_car, 4),
                "t_stat": round(t_stat, 3),
                "n": n,
                "hit_rate_pct": round(hit_rate, 1),
                "sig_5pct": abs(t_stat) > 1.96,
                "sig_1pct": abs(t_stat) > 2.576,
            }

    return summary


def car_by_decade(results, windows):
    """{"2000s": the compute_car_summary of that decade's events, ...}, by event date."""
    decades = {}
    for r in results:
        decades.setdefault(f"{str(r['event_date'])[:3]}0s", []).append(r)
    return {decade: compute_car_summary(events, windows) for decade, events in sorted(decades.items())}


# ---------------------------------------------------------------------------
# Phase 4: Portfolio simulation (long removals at T+21)
# ---------------------------------------------------------------------------

def simulate_removal_portfolio(results, benchmark_etf, prices, calendar,
                               hold_window=21, entry_offset=0, verbose=False):
    """Simulate a monthly portfolio that goes long on every removal event.

    For each calendar month:
    - Enter all removal events starting in that month at T+entry_offset
    - Exit at T+entry_offset+hold_window
    - Portfolio return = equal-weight average of per-event returns
    - Benchmark return = same-month benchmark return (first to last trading day)

    Args:
        entry_offset: 0 = event-day close (T+0), 1 = next-day close (MOC execution)
        verbose: print skipped events

    Returns list of dicts: {month, portfolio_return, benchmark_return, n_events}
    """
    removals = [r for r in results if r["category"] == "removal"]
    if not removals:
        return []

    # Compute per-event returns with entry offset
    by_month = {}
    skipped_quality = 0
    for r in removals:
        sym = r["symbol"]
        evt_str = r["event_date"]
        if isinstance(evt_str, str):
            event_date = date.fromisoformat(evt_str[:10])
        elif isinstance(evt_str, datetime):
            event_date = evt_str.date()
        else:
            event_date = evt_str

        # Entry at T+entry_offset, exit at T+entry_offset+hold_window
        p_entry, _ = get_price_at_offset(prices, sym, event_date, entry_offset, calendar)
        p_exit, _ = get_price_at_offset(prices, sym, event_date,
                                        entry_offset + hold_window, calendar)

        if p_entry is None or p_exit is None or p_entry <= 0:
            continue

        # Data quality: skip penny stocks and extreme returns (M&A artifacts)
        if p_entry < MIN_ENTRY_PRICE:
            skipped_quality += 1
            continue

        stock_ret = (p_exit - p_entry) / p_entry
        if stock_ret > MAX_SINGLE_RETURN:
            skipped_quality += 1
            if verbose:
                print(f"      Portfolio sim: skipped {sym} ({evt_str[:10]}): "
                      f"return {stock_ret*100:.0f}% > {MAX_SINGLE_RETURN*100:.0f}% cap")
            continue

        ym = evt_str[:7]
        if ym not in by_month:
            by_month[ym] = []
        by_month[ym].append(stock_ret)

    # Compute benchmark monthly returns from calendar
    bench_prices = prices.get(benchmark_etf, {})
    bench_monthly = {}
    for d in calendar:
        ym = d.strftime("%Y-%m")
        if ym not in bench_monthly:
            bench_monthly[ym] = {"start": None, "end": None}
        bench_monthly[ym]["end"] = bench_prices.get(d)
        if bench_monthly[ym]["start"] is None:
            bench_monthly[ym]["start"] = bench_prices.get(d)

    if skipped_quality > 0 and verbose:
        print(f"      Portfolio sim: {skipped_quality} events skipped (data quality)")

    # Build period results for months that had removal events
    period_results = []
    for ym in sorted(by_month.keys()):
        rets = by_month[ym]
        if not rets:
            continue
        port_ret = sum(rets) / len(rets)

        bench_info = bench_monthly.get(ym, {})
        b_start = bench_info.get("start")
        b_end = bench_info.get("end")
        if b_start and b_end and b_start > 0:
            bench_ret = (b_end - b_start) / b_start
        else:
            bench_ret = 0.0

        period_results.append({
            "month": ym,
            "portfolio_return": round(port_ret, 6),
            "benchmark_return": round(bench_ret, 6),
            "n_events": len(rets),
        })

    return period_results


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def write_event_csv(path, event_results):
    """One line an event, a missing value written as None; the reasons hold commas and line breaks."""
    headers = list(event_results[0].keys())
    with open(path, "w", newline="") as f:
        out = csv.writer(f, lineterminator="\n")
        out.writerow(headers)
        out.writerows([str(row.get(h, "")) for h in headers] for row in event_results)


def run_index(client, index_key, verbose=False, output_dir=None, entry_offset=1):
    """Run the full event study for one index. Returns summary dict."""
    config = INDEX_CONFIGS[index_key]
    table = config["table"]
    name = config["name"]
    benchmark_etf = config["benchmark_etf"]
    slug = config["slug"]
    exec_model = "T+0 (event-day close)" if entry_offset == 0 else f"T+{entry_offset} (next-day close, MOC)"

    print(f"\n{'=' * 65}")
    print(f"  INDEX RECONSTITUTION EVENT STUDY: {name}")
    print(f"  Table: {table}")
    print(f"  Benchmark: {benchmark_etf}")
    print(f"  Period: {START_YEAR}-2025")
    print(f"  Hold window: T+{HOLD_WINDOW} trading days")
    print(f"  Execution: {exec_model}")
    print(f"{'=' * 65}")

    t0 = time.time()

    # 1. Fetch events
    print(f"\nPhase 1: Fetching events from {table}...")
    events = fetch_events(client, table, verbose=verbose)
    if not events:
        print("  ERROR: No events returned.")
        return None

    additions = [e for e in events if e["category"] == "addition"]
    removals = [e for e in events if e["category"] == "removal"]
    print(f"  {len(events)} total events: {len(additions)} additions, {len(removals)} removals")
    print(f"  Date range: {events[0]['event_date']} to {events[-1]['event_date']}")

    # 2. Fetch prices
    print(f"\nPhase 2: Fetching prices...")
    event_symbols = list(set(e["symbol"] for e in events))
    with duckdb.connect() as con:
        prices, closes = fetch_prices(client, event_symbols, benchmark_etf, verbose=verbose, record=con)
        defects = known_defects.results_block(con)

    # Data quality: remove price oscillations (phantom holidays, broken splits)
    prices = clean_price_oscillations(prices, verbose=verbose)

    calendar = build_trading_calendar(prices, benchmark_etf)
    print(f"  {len(prices)} symbols loaded, {len(calendar)} trading days")

    # 3. Compute event returns
    print(f"\nPhase 3: Computing event returns...")
    event_results = compute_event_returns(events, prices, benchmark_etf, calendar,
                                          WINDOWS, verbose=verbose)
    jumps = adjustment_jumps(prices, closes, calendar)
    if benchmark_etf in jumps:
        raise ValueError(f"{benchmark_etf}'s adjClose jumps without its close on {min(jumps[benchmark_etf])}")
    event_results, excluded_events = split_faults(event_results, jumps, calendar, max(WINDOWS))
    for event in excluded_events:
        print(f"  Excluded {event['symbol']} {event['event_date']} {event['category']}: {event['fault']}")
    car_summary = compute_car_summary(event_results, WINDOWS)

    # Print CAR table
    print(f"\n  CAR Summary ({name}):")
    print(f"  {'Window':<10} {'Category':<12} {'Mean CAR':>10} {'t-stat':>8} {'N':>7} {'Hit Rate':>10} {'Sig?':>6}")
    print(f"  {'-' * 64}")
    for cat in ["addition", "removal"]:
        cat_data = car_summary.get(cat, {})
        for w in WINDOWS:
            w_key = f"T+{w}"
            w_data = cat_data.get("windows", {}).get(w_key)
            if w_data:
                sig = "**" if w_data["sig_1pct"] else ("*" if w_data["sig_5pct"] else "")
                print(f"  {w_key:<10} {cat:<12} {w_data['mean_car_pct']:>9.3f}% "
                      f"{w_data['t_stat']:>8.2f} {w_data['n']:>7} "
                      f"{w_data['hit_rate_pct']:>9.1f}% {sig:>6}")

    # 4. Portfolio simulation
    print(f"\nPhase 4: Simulating 'long removals T+{HOLD_WINDOW}' portfolio ({exec_model})...")
    period_results = simulate_removal_portfolio(event_results, benchmark_etf, prices, calendar,
                                                HOLD_WINDOW, entry_offset=entry_offset,
                                                verbose=verbose)

    if len(period_results) < 12:
        print(f"  WARNING: Only {len(period_results)} monthly periods — not enough for metrics.")
        port_metrics = None
    else:
        port_returns = [p["portfolio_return"] for p in period_results]
        bench_returns = [p["benchmark_return"] for p in period_results]
        port_metrics = compute_metrics(port_returns, bench_returns,
                                       periods_per_year=12, risk_free_rate=RISK_FREE_RATE)

        print(format_metrics(port_metrics, f"{slug} Removals", benchmark_etf))

        # Annual returns
        period_dates = [p["month"] + "-01" for p in period_results]
        annual = compute_annual_returns(port_returns, bench_returns, period_dates, 12)
        if annual:
            print(f"\n  {'Year':<8} {'Long Removals':>14} {benchmark_etf:>10} {'Excess':>10} {'Events':>8}")
            print(f"  {'-' * 52}")
            for ar in annual:
                yr = ar["year"]
                yr_events = sum(p["n_events"] for p in period_results if p["month"].startswith(str(yr)))
                print(f"  {yr:<8} {ar['portfolio']*100:>13.1f}% {ar['benchmark']*100:>9.1f}% "
                      f"{ar['excess']*100:>+9.1f}% {yr_events:>8}")

    elapsed = time.time() - t0
    print(f"\n  Completed in {elapsed:.0f}s")

    # Build output
    result = {
        "strategy": STRATEGY_NAME,
        "index": name,
        "table": table,
        "benchmark": benchmark_etf,
        "period": f"{START_YEAR}-2025",
        "execution_model": exec_model,
        "entry_offset": entry_offset,
        "n_events": len(event_results),
        "n_additions": len([r for r in event_results if r["category"] == "addition"]),
        "n_removals": len([r for r in event_results if r["category"] == "removal"]),
        "excluded_events": excluded_events,
        **defects,
        "hold_window_days": HOLD_WINDOW,
        "car_summary": car_summary,
        "car_by_decade": car_by_decade(event_results, WINDOWS),
        "portfolio_simulation": {
            "strategy": f"Long removals at T+{HOLD_WINDOW}",
            "entry": f"T+{entry_offset}",
            "exit": f"T+{entry_offset + HOLD_WINDOW}",
            "n_months": len(period_results),
            "avg_events_per_month": (sum(p["n_events"] for p in period_results) / len(period_results)
                                      if period_results else 0),
        },
    }

    if port_metrics:
        p = port_metrics["portfolio"]
        b = port_metrics["benchmark"]
        c = port_metrics["comparison"]
        result["portfolio_simulation"].update({
            "cagr_pct": round(p["cagr"] * 100, 2) if p["cagr"] is not None else None,
            "spy_cagr_pct": round(b["cagr"] * 100, 2) if b["cagr"] is not None else None,
            "excess_cagr_pct": round(c["excess_cagr"] * 100, 2) if c["excess_cagr"] is not None else None,
            "max_drawdown_pct": round(p["max_drawdown"] * 100, 2) if p["max_drawdown"] is not None else None,
            "sharpe_ratio": round(p["sharpe_ratio"], 3) if p["sharpe_ratio"] is not None else None,
            "sortino_ratio": round(p["sortino_ratio"], 3) if p["sortino_ratio"] is not None else None,
            "win_rate_pct": round(c["win_rate"] * 100, 1) if c["win_rate"] is not None else None,
        })
        period_dates = [p["month"] + "-01" for p in period_results]
        annual = compute_annual_returns(port_returns, bench_returns, period_dates, 12)
        result["annual_returns"] = [
            {"year": ar["year"], "portfolio_pct": round(ar["portfolio"] * 100, 2),
             "benchmark_pct": round(ar["benchmark"] * 100, 2),
             "excess_pct": round(ar["excess"] * 100, 2)}
            for ar in annual
        ]

    # Save to disk
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)
        fname = os.path.join(output_dir, f"results_{slug}.json")
        with open(fname, "w") as f:
            json.dump(result, f, indent=2)
        print(f"\n  Results saved to {fname}")

        # Save event-level CSV
        csv_path = os.path.join(output_dir, f"event_returns_{slug}.csv")
        if event_results:
            write_event_csv(csv_path, event_results)
            print(f"  Event returns saved to {csv_path}")

    return result


def main():
    parser = argparse.ArgumentParser(description=STRATEGY_NAME)
    parser.add_argument("--index", choices=list(INDEX_CONFIGS.keys()),
                        default="sp500", help="Index to analyze (default: sp500)")
    parser.add_argument("--global", dest="global_bt", action="store_true",
                        help="Run all indices (S&P 500 + NASDAQ-100)")
    parser.add_argument("--no-next-day", action="store_true",
                        help="Use event-day close (T+0) for portfolio entry instead of T+1 (MOC)")
    parser.add_argument("--api-key", type=str, help="API key (or set CR_API_KEY env var)")
    parser.add_argument("--base-url", type=str, help="API base URL")
    parser.add_argument("--output", type=str, default=None,
                        help="Output directory for results (default: event-index-recon/results/)")
    parser.add_argument("--verbose", "-v", action="store_true")
    args = parser.parse_args()

    entry_offset = 0 if args.no_next_day else 1
    output_dir = args.output or os.path.join(os.path.dirname(__file__), "results")
    indices = ALL_INDICES if args.global_bt else [args.index]

    client = CetaResearch(api_key=args.api_key, base_url=args.base_url)

    all_results = {}
    for idx in indices:
        r = run_index(client, idx, verbose=args.verbose, output_dir=output_dir,
                      entry_offset=entry_offset)
        if r:
            all_results[idx] = r

    # Save comparison summary if running multiple indices
    if len(all_results) > 1:
        comparison = {}
        for idx_key, r in all_results.items():
            sim = r.get("portfolio_simulation", {})
            comparison[r["index"]] = {
                "n_removals": r["n_removals"],
                **({"known_defects": r["known_defects"]} if "known_defects" in r else {}),
                "cagr_pct": sim.get("cagr_pct"),
                "benchmark_cagr_pct": sim.get("spy_cagr_pct"),
                "excess_cagr_pct": sim.get("excess_cagr_pct"),
                "max_drawdown_pct": sim.get("max_drawdown_pct"),
                "sharpe_ratio": sim.get("sharpe_ratio"),
                "removal_T21_car_pct": (
                    r.get("car_summary", {}).get("removal", {})
                    .get("windows", {}).get("T+21", {}).get("mean_car_pct")
                ),
            }

        comp_path = os.path.join(output_dir, "index_comparison.json")
        with open(comp_path, "w") as f:
            json.dump(comparison, f, indent=2)
        print(f"\nComparison saved to {comp_path}")

        print("\n=== CROSS-INDEX COMPARISON ===")
        print(f"  {'Index':<16} {'Removals':>10} {'CAGR':>8} {'Excess':>8} {'MaxDD':>8} {'Sharpe':>8} {'T+21 CAR':>10}")
        print(f"  {'-' * 72}")
        for idx_name, v in comparison.items():
            cagr = f"{v['cagr_pct']:.1f}%" if v['cagr_pct'] is not None else "N/A"
            exc = f"{v['excess_cagr_pct']:+.1f}%" if v['excess_cagr_pct'] is not None else "N/A"
            dd = f"{v['max_drawdown_pct']:.1f}%" if v['max_drawdown_pct'] is not None else "N/A"
            sh = f"{v['sharpe_ratio']:.2f}" if v['sharpe_ratio'] is not None else "N/A"
            t21 = f"{v['removal_T21_car_pct']:+.3f}%" if v['removal_T21_car_pct'] is not None else "N/A"
            print(f"  {idx_name:<16} {v['n_removals']:>10} {cagr:>8} {exc:>8} {dd:>8} {sh:>8} {t21:>10}")


if __name__ == "__main__":
    main()
