#!/usr/bin/env python3
"""
Graham Number Timing Multi-Exchange Backtest

Benjamin Graham's intrinsic value formula as a timing signal. Backtested 2000-2025.

Signal: Price < Graham Number, where Graham Number = sqrt(22.5 × EPS × BVPS)
        Plus quality filters: ROE > 10%, positive earnings, positive equity
Portfolio: Top 30 by deepest discount to Graham Number. Equal weight. Cash if < 10.
Rebalancing: Quarterly (Jan/Apr/Jul/Oct), 2000-2025.

Usage:
    # Backtest US stocks (default)
    python3 graham-timing/backtest.py

    # Backtest Indian stocks
    python3 graham-timing/backtest.py --exchange BSE,NSE

    # Backtest all exchanges
    python3 graham-timing/backtest.py --global

    # Custom parameters
    python3 graham-timing/backtest.py --frequency semi-annual --verbose

See README.md for details.
"""

import argparse
import duckdb
import json
import os
import sys
import time
from datetime import date, datetime, timedelta
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import known_defects
from cr_client import CetaResearch
from data_utils import query_parquet, get_prices, generate_rebalance_dates, filter_returns, entry_buyable_prices, get_local_benchmark, get_benchmark_return, remove_price_oscillations, LtpExits, add_exit_method_arg, utc_epoch, LagRule, LAG_RULES_V3_LISTED
from metrics import (compute_metrics as _compute_metrics, compute_annual_returns,
                     format_metrics, period_accounting)
from costs import tiered_cost
from cli_utils import add_common_args, resolve_exchanges, print_header, get_mktcap_threshold

# --- Signal parameters ---
ROE_MIN = 0.10
MAX_PUBLIC_AGE_DAYS = 400  # a FY row made public longer ago is not used
MIN_STOCKS = 10
MAX_STOCKS = 30  # Top 30 most undervalued
DEFAULT_FREQUENCY = "quarterly"
LAG_RULES = LAG_RULES_V3_LISTED

# Presets to run for --global
PRESETS_TO_RUN = [
    ("us", ["NYSE", "NASDAQ", "AMEX"]),
    ("india", ["NSE"]),
    ("germany", ["XETRA"]),
    ("china", ["SHZ", "SHH"]),
    ("hongkong", ["HKSE"]),
    ("korea", ["KSC"]),
    ("canada", ["TSX"]),
    ("thailand", ["SET"]),
    ("taiwan", ["TAI"]),
    ("japan", ["JPX"]),
    ("uk", ["LSE"]),
    ("switzerland", ["SIX"]),
    ("sweden", ["STO"]),
    ("indonesia", ["JKT"]),
]

def fetch_data_via_api(client, exchanges, rebalance_dates, benchmark_symbol="SPY", verbose=False, lag=None):
    """Load DuckDB tables. FY caches also include public_epoch.

        universe(symbol VARCHAR)
        metrics_cache(symbol, returnOnEquity, marketCap, filing_epoch, period, avail_epoch)
        income_cache(symbol, netIncome, revenue, filing_epoch, period, avail_epoch)
        balance_cache(symbol, totalStockholdersEquity, filing_epoch, period, avail_epoch)
        prices_cache(symbol, trade_epoch, adjClose, volume)
    """
    lag = lag if lag is not None else LagRule(LAG_RULES)
    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        exchange_where_direct = f"WHERE exchange IN ({ex_filter})"
        sym_filter_sql = f"symbol IN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({ex_filter}))"
    else:
        exchange_where_direct = ""
        sym_filter_sql = "1=1"

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='4GB'")

    # 1. Universe
    print("  Fetching exchange membership...")
    profile_sql = f"SELECT DISTINCT symbol, exchange FROM profile {exchange_where_direct}"
    profiles = client.query(profile_sql, verbose=verbose)
    if not profiles:
        print("  No symbols found.")
        return None
    print(f"  Universe: {len(profiles)} symbols")

    sym_values = ",".join(f"('{r['symbol']}')" for r in profiles)
    con.execute(f"CREATE TABLE universe(symbol VARCHAR); INSERT INTO universe VALUES {sym_values}")

    # 2-5: Financial data
    queries = [
        ("metrics_cache", f"""
            SELECT symbol, returnOnEquity, marketCap, dateEpoch as filing_epoch, period
            FROM key_metrics
            WHERE period = 'FY' AND returnOnEquity IS NOT NULL AND {sym_filter_sql}
        """, "key metrics"),
        ("income_cache", f"""
            SELECT symbol, netIncome, revenue, dateEpoch as filing_epoch, period
            FROM income_statement
            WHERE period = 'FY' AND {sym_filter_sql}
        """, "income statements"),
        ("balance_cache", f"""
            SELECT symbol, totalStockholdersEquity, dateEpoch as filing_epoch, period
            FROM balance_sheet
            WHERE period = 'FY' AND {sym_filter_sql}
        """, "balance sheets"),
    ]

    for table_name, sql, label in queries:
        print(f"  Fetching {label}...")
        count = query_parquet(client, sql, con, table_name, verbose=verbose,
                              memory_mb=4096, threads=2)
        print(f"    -> {count} rows")
    lag.load(client, con, exchanges, [table for table, _, _ in queries], sym_filter_sql, verbose=verbose)

    # 6. Prices (at rebalance dates + 11-day window)
    print("  Fetching prices...")
    date_conditions = []
    for d in rebalance_dates:
        end = d + timedelta(days=11)  # covers get_prices' [d+1, d+11] with offset_days=1
        date_conditions.append(f"(date >= '{d.isoformat()}' AND date <= '{end.isoformat()}')")
    date_filter = " OR ".join(date_conditions)

    from data_utils import LOCAL_INDEX_BENCHMARKS
    bench_symbols = {"'SPY'", f"'{benchmark_symbol}'"}
    if exchanges:
        for ex in exchanges:
            sym = LOCAL_INDEX_BENCHMARKS.get(ex)
            if sym:
                bench_symbols.add(f"'{sym}'")
    bench_list = ", ".join(bench_symbols)

    price_sql = f"""
        SELECT symbol, dateEpoch as trade_epoch, adjClose, volume
        FROM stock_eod
        WHERE ({date_filter})
          AND (
            symbol IN ({bench_list})
            OR symbol IN (
                SELECT DISTINCT symbol FROM income_statement WHERE period = 'FY'
                    {f"AND {sym_filter_sql}" if sym_filter_sql != "1=1" else ""}
                INTERSECT
                SELECT DISTINCT symbol FROM balance_sheet WHERE period = 'FY'
                    {f"AND {sym_filter_sql}" if sym_filter_sql != "1=1" else ""}
            )
          )
    """
    count = query_parquet(client, price_sql, con, "prices_cache", verbose=verbose,
                          limit=5000000, timeout=600, memory_mb=4096, threads=2)
    con.execute("CREATE INDEX idx_prices_sym_epoch ON prices_cache(symbol, trade_epoch)")
    remove_price_oscillations(con, verbose=verbose)
    print(f"    -> {count} price rows")

    return con


def screen_stocks(con, target_date, mktcap_min):
    """Screen for stocks trading below Graham Number.

    Graham Number = sqrt(22.5 × EPS × BVPS)
    Where:
        EPS = Net Income / Shares Outstanding
        BVPS = Total Equity / Shares Outstanding
        Shares Outstanding ≈ Market Cap / Current Price

    Read listed FY rows up to MAX_PUBLIC_AGE_DAYS from publication.
    Returns list of (symbol, price_to_graham_ratio, market_cap) sorted by ratio ASC.
    """
    target_epoch = utc_epoch(target_date)
    oldest_epoch = utc_epoch(target_date - timedelta(days=MAX_PUBLIC_AGE_DAYS))

    # Price window epochs
    price_start_epoch = utc_epoch(target_date)
    price_end_epoch = utc_epoch(target_date + timedelta(days=10))

    # Rank public rows by period end independently in each table.
    # Join by symbol because the latest eligible periods can differ across tables.
    rows = con.execute("""
        WITH inc AS (
            SELECT symbol, netIncome, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, netIncome DESC NULLS LAST) AS rn
            FROM income_cache
            WHERE avail_epoch <= ? AND public_epoch > ?
        ),
        bal AS (
            SELECT symbol, totalStockholdersEquity, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    totalStockholdersEquity DESC NULLS LAST) AS rn
            FROM balance_cache
            WHERE avail_epoch <= ? AND public_epoch > ?
        ),
        met AS (
            SELECT symbol, marketCap, returnOnEquity, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, marketCap DESC NULLS LAST,
                    returnOnEquity DESC NULLS LAST) AS rn
            FROM metrics_cache
            WHERE avail_epoch <= ? AND public_epoch > ?
        ),
        prices AS (
            SELECT symbol, adjClose AS price,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY trade_epoch DESC, adjClose DESC NULLS LAST) AS rn
            FROM prices_cache
            WHERE trade_epoch BETWEEN ? AND ?
        )
        SELECT
            i.symbol,
            i.netIncome,
            b.totalStockholdersEquity,
            m.marketCap,
            m.returnOnEquity,
            p.price
        FROM inc i
        JOIN bal b ON i.symbol = b.symbol AND b.rn = 1
        JOIN met m ON i.symbol = m.symbol AND m.rn = 1
        JOIN prices p ON i.symbol = p.symbol AND p.rn = 1
        WHERE i.rn = 1
          AND i.netIncome > 0
          AND b.totalStockholdersEquity > 0
          AND m.returnOnEquity > ?
          AND m.marketCap > ?
          AND p.price > 0
    """, [target_epoch, oldest_epoch,
          target_epoch, oldest_epoch,
          target_epoch, oldest_epoch,
          price_start_epoch, price_end_epoch,
          ROE_MIN, mktcap_min]).fetchall()

    results = []
    for symbol, net_income, equity, mkt_cap, roe, price in rows:
        # Compute shares outstanding from market cap and price
        shares = mkt_cap / price if price > 0 else 0
        if shares <= 0:
            continue

        # Compute EPS and BVPS
        eps = net_income / shares
        bvps = equity / shares

        if eps <= 0 or bvps <= 0:
            continue

        # Graham Number = sqrt(22.5 × EPS × BVPS)
        graham_number = (22.5 * eps * bvps) ** 0.5

        if graham_number <= 0:
            continue

        # Price-to-Graham ratio (< 1.0 means undervalued)
        price_to_graham = price / graham_number

        if price_to_graham < 1.0:  # Only stocks below Graham Number
            results.append((symbol, price_to_graham, mkt_cap))

    # Sort by price-to-graham ASC (most undervalued first)
    results.sort(key=lambda x: (x[1], x[0]))
    return results[:MAX_STOCKS]  # Top 30


def run_backtest(exchanges, start_year=2000, end_year=2025, frequency=DEFAULT_FREQUENCY,
                 apply_costs=True, risk_free_rate=None, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", benchmark_name="S&P 500",
                 exit_method="drop"):
    """Run Graham Number timing backtest on specified exchanges."""

    exec_model = "same-day close" if offset_days == 0 else "next-day close (MOC)"
    print(f"\n{'='*70}")
    print(f"Graham Number Timing Backtest")
    print(f"Exchanges: {', '.join(exchanges)}")
    print(f"Period: {start_year}-{end_year} ({frequency} rebalancing)")
    print(f"Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    print(f"{'='*70}\n")

    client = CetaResearch()
    rebalance_dates = generate_rebalance_dates(start_year, end_year, frequency)

    # Get exchange-specific market cap threshold and risk-free rate
    mktcap_min = get_mktcap_threshold(exchanges)
    if risk_free_rate is None:
        risk_free_rate = 0.02  # Default 2%

    print(f"Market cap threshold: {mktcap_min:,.0f} (local currency)")
    print(f"Risk-free rate: {risk_free_rate*100:.1f}%\n")

    lag = LagRule(LAG_RULES)
    con = fetch_data_via_api(client, exchanges, rebalance_dates, benchmark_symbol=benchmark_symbol,
                             verbose=verbose, lag=lag)
    if not con:
        return None
    # Remote: prices_cache holds only 11-day windows around rebalance dates.
    ltp = LtpExits(client, con, verbose=verbose) if exit_method != "drop" else None

    print(f"\n{'='*70}")
    print(f"Running backtest ({len(rebalance_dates)} periods)...")
    print(f"{'='*70}\n")

    portfolio_returns = []
    spy_returns = []
    period_data = []
    ltp_returns = {}  # period index -> LTP-book return (fraction), both mode only

    for i, target_date in enumerate(rebalance_dates[:-1]):
        exit_date = rebalance_dates[i + 1]

        if verbose or (i % 10 == 0):
            print(f"  Period {i+1}/{len(rebalance_dates)-1}: {target_date.isoformat()} -> {exit_date.isoformat()}")

        # Screen stocks
        stocks = screen_stocks(con, target_date, mktcap_min)

        if len(stocks) < MIN_STOCKS:
            # Cash period
            portfolio_returns.append(0.0)
            period_data.append({
                "rebalance_date": target_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "stocks_held": 0,
                "screened": len(stocks),
                "entry_buyable": None,
                "min_stocks": MIN_STOCKS,
                "holdings": "CASH",
                "portfolio_return": 0.0,
            })
            if verbose:
                print(f"    -> CASH (only {len(stocks)} stocks qualify, need {MIN_STOCKS})")
        else:
            # Get prices
            symbols = [s[0] for s in stocks]
            entry_prices = get_prices(con, symbols, target_date, offset_days=offset_days)
            exit_prices = get_prices(con, symbols, exit_date, offset_days=offset_days)
            # LTP fills only for periods that clear the entry-side cash guard below.
            ltp_fill = (ltp.fill(symbols, entry_prices, exit_prices, target_date, exit_date,
                                 offset_days=offset_days, min_entry_price=1.0)
                        if ltp and entry_buyable_prices(symbols, entry_prices) >= MIN_STOCKS else {})
            exit_ltp = {**exit_prices, **ltp_fill}

            def book(xmap):
                # Compute raw returns: (symbol, entry_price, exit_price, market_cap)
                raw_returns = []
                for symbol, _, mkt_cap in stocks:
                    entry = entry_prices.get(symbol)
                    exit_ = xmap.get(symbol)
                    if entry and exit_ and entry > 0:
                        raw_returns.append((symbol, entry, exit_, mkt_cap))

                # filter_returns returns (clean_list, skipped_list)
                # clean_list contains (symbol, raw_return_fraction, market_cap)
                clean_returns, _ = filter_returns(raw_returns, verbose=verbose)
                return clean_returns

            clean_returns = book(exit_ltp if exit_method == "ltp" else exit_prices)

            # Checked on `buyable`, NOT on len(clean_returns). filter_returns
            # drops a name for a missing EXIT price and for a realised return
            # over its max_single_return, and `raw_returns` above is ALREADY
            # built with the exit price filtered out, so len(clean_returns) was
            # doubly exit-conditioned. None of that is knowable on the rebalance
            # date, and deciding cash from it is look-ahead that flatters: a
            # period the strategy really held and really lost gets rewritten as
            # a flat 0.0%. If the book cleared the floor at entry the strategy
            # ENTERED, so the exit-side survivors are averaged below exactly as
            # they were before. That survivor-averaging has its own known
            # weakness; it is pre-existing, logged in DATA_QUALITY_ISSUES.md,
            # and deliberately not changed here.
            #
            # No min_entry_price, matching this topic's own filter_returns call,
            # which takes the $1.00 default.
            buyable = entry_buyable_prices(symbols, entry_prices)
            if buyable >= MIN_STOCKS:
                def net(clean_returns):
                    # Apply transaction costs and average
                    total_return = 0.0
                    for symbol, raw_return, mkt_cap in clean_returns:
                        if apply_costs:
                            cost_rate = tiered_cost(mkt_cap)
                            net_return = raw_return - (2 * cost_rate)  # Round-trip
                        else:
                            net_return = raw_return
                        total_return += net_return

                    # `if clean_returns else 0.0` is load-bearing, not defensive
                    # noise. The cash rule above is decided on `buyable`, so this
                    # branch is now reachable with an EMPTY clean_returns: every
                    # name buyable at entry, none surviving to the exit side
                    # (coverage ending mid-period, a halt, a mass delisting, or
                    # every survivor tripping max_single_return). Under the old
                    # exit-conditioned guard that case took the else branch.
                    return (total_return / len(clean_returns)
                            if clean_returns else 0.0)

                period_return = net(clean_returns)
                portfolio_returns.append(period_return)

                period_data.append({
                    "rebalance_date": target_date.isoformat(),
                    "exit_date": exit_date.isoformat(),
                    "stocks_held": len(clean_returns),
                    "screened": len(stocks),
                    "entry_buyable": buyable,
                    "min_stocks": MIN_STOCKS,
                    "holdings": ",".join([s[0] for s in clean_returns[:10]]) + ("..." if len(clean_returns) > 10 else ""),
                    "portfolio_return": round(period_return * 100, 2),
                })
                if exit_method == "both":
                    c_ltp = book(exit_ltp)
                    ltp_returns[i] = net(c_ltp)
                    # Percent at 2dp, like portfolio_return in this record.
                    period_data[-1].update({"portfolio_return_ltp": round(ltp_returns[i] * 100, 2),
                                            "stocks_held_ltp": len(c_ltp),
                                            "ltp_filled": sum(1 for s, _, _ in c_ltp if s in ltp_fill)})

                if verbose:
                    print(f"    -> {len(clean_returns)} stocks, return: {period_return*100:+.2f}%")
            else:
                # Too few names were buyable at entry. The old label here said
                # "data quality filter", which described a post-exit rejection
                # that this branch no longer reads.
                portfolio_returns.append(0.0)
                period_data.append({
                    "rebalance_date": target_date.isoformat(),
                    "exit_date": exit_date.isoformat(),
                    "stocks_held": 0,
                    "screened": len(stocks),
                    "entry_buyable": buyable,
                    "min_stocks": MIN_STOCKS,
                    "holdings": (f"CASH ({buyable} buyable at entry of "
                                 f"{len(symbols)} screened)"),
                    "portfolio_return": 0.0,
                })

        # Local benchmark
        bench_return = get_benchmark_return(
            con, benchmark_symbol, target_date, exit_date, offset_days=offset_days)
        spy_returns.append(bench_return)
        if bench_return is None and verbose:
            print(f"    {benchmark_symbol}: Missing price data")

    defects = known_defects.results_block(con)
    con.close()

    # Compute metrics over benchmark-priced periods only; unpriced periods stay
    # in period_data (executed) and are reported as unmeasured via period_accounting.
    periods_per_year = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}[frequency]
    universe = "+".join(sorted(set(exchanges)))
    valid_idx = [j for j, s in enumerate(spy_returns) if s is not None]
    valid = [period_data[j] for j in valid_idx]
    valid_portfolio_returns = [portfolio_returns[j] for j in valid_idx]
    valid_spy_returns = [spy_returns[j] for j in valid_idx]

    _acct = period_accounting(
        period_data, valid,
        sum(1 for pd in period_data if pd["stocks_held"] == 0),
        benchmark_symbol=benchmark_symbol,
        universe_name=universe)
    n_periods = _acct["n_periods"]
    cash_periods = _acct["cash_periods"]
    invested_periods = _acct["invested_periods"]
    avg_stocks = sum(pd["stocks_held"] for pd in period_data if pd["stocks_held"] > 0)
    avg_stocks_when_invested = avg_stocks / invested_periods if invested_periods > 0 else 0

    years = n_periods / periods_per_year

    metrics = _compute_metrics(
        valid_portfolio_returns, valid_spy_returns,
        periods_per_year=periods_per_year,
        risk_free_rate=risk_free_rate
    )
    # results_block computes drop/ltp return metrics over valid (benchmark-priced)
    # periods only; its fill provenance audit still covers all executed periods.
    ltp_block = ltp.results_block(exit_method, [
        {"portfolio_return": portfolio_returns[j],
         "spy_return": spy_returns[j],
         "portfolio_return_ltp": ltp_returns.get(j, portfolio_returns[j])}
        for j in valid_idx
    ], periods_per_year, risk_free_rate) if ltp else None

    # Convert dates to ISO strings for compute_annual_returns
    period_dates = [rebalance_dates[j].isoformat() for j in valid_idx]
    annual_returns = compute_annual_returns(
        valid_portfolio_returns, valid_spy_returns, period_dates,
        periods_per_year
    )

    result = {
        "universe": universe,
        "frequency": frequency,
        "lag_rule": lag.block(),
        **defects,
        # B006: n_periods, total_rebalances, cash_periods, invested_periods and
        # the window-provenance block, from the _acct computed above. No key
        # below may re-declare one of these -- gate 8 enforces that.
        **_acct,
        "years": round(years, 1),
        "avg_stocks_when_invested": round(avg_stocks_when_invested, 1),
        "portfolio": metrics["portfolio"],
        "spy": metrics["benchmark"],
        "comparison": metrics["comparison"],
        "annual_returns": annual_returns,
        "period_data": period_data,
        **({"exit_method": exit_method, "ltp": ltp_block} if ltp_block else {}),
    }

    return result


def main():
    parser = argparse.ArgumentParser(description="Graham Number Timing Backtest")
    add_common_args(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--start-year", type=int, default=2000)
    parser.add_argument("--end-year", type=int, default=2025)
    args = parser.parse_args()

    offset_days = 0 if args.no_next_day else 1

    if args.global_bt:
        # Run all presets
        all_results = {}
        for preset_name, preset_exchanges in PRESETS_TO_RUN:
            print(f"\n{'#'*70}")
            print(f"# Running preset: {preset_name.upper()}")
            print(f"{'#'*70}")

            bsym, bname = get_local_benchmark(preset_exchanges)
            try:
                result = run_backtest(
                    preset_exchanges,
                    start_year=args.start_year,
                    end_year=args.end_year,
                    frequency=args.frequency or DEFAULT_FREQUENCY,
                    apply_costs=not args.no_costs,
                    risk_free_rate=args.risk_free_rate,
                    verbose=args.verbose,
                    offset_days=offset_days,
                    benchmark_symbol=bsym,
                    benchmark_name=bname,
                    exit_method=args.exit_method,
                )
            except Exception as e:   # one market failing must not lose the others (output is written at the end)
                print(f"\nERROR on {preset_name}: {e}")
                all_results["+".join(sorted(set(preset_exchanges)))] = {"error": str(e)}
                continue

            if result:
                all_results[result["universe"]] = result
                cagr = (result.get("portfolio") or {}).get("cagr")
                n_measured = result.get("n_periods", 0)
                if cagr is not None:
                    cagr_str = f"{cagr * 100:.2f}% CAGR"
                elif n_measured == 0:
                    cagr_str = "no measured periods"
                else:
                    cagr_str = f"N/A CAGR ({n_measured} measured period{'s' if n_measured != 1 else ''})"
                print(f"\nCompleted {preset_name}: {cagr_str}")
            else:
                print(f"\nSkipped {preset_name}: No data")

        # Save results
        if args.output:
            with open(args.output, 'w') as f:
                json.dump(all_results, f, indent=2)
            print(f"\n\nSaved results to: {args.output}")

            # Print summary
            print(f"\n{'='*70}")
            print(f"SUMMARY: {len(all_results)} exchanges tested")
            print(f"{'='*70}\n")
            for name, r in all_results.items():   # format_metrics takes one metrics dict, not a results map
                cagr = (r.get("portfolio") or {}).get("cagr")
                print(f"  {name:<20} " + (f"{cagr * 100:.2f}% CAGR" if cagr is not None else r.get("error", "no data")))
    else:
        # Single exchange run
        exchanges, universe_name = resolve_exchanges(args)
        bsym, bname = get_local_benchmark(exchanges)
        result = run_backtest(
            exchanges,
            start_year=args.start_year,
            end_year=args.end_year,
            frequency=args.frequency or DEFAULT_FREQUENCY,
            apply_costs=not args.no_costs,
            risk_free_rate=args.risk_free_rate,
            verbose=args.verbose,
            offset_days=offset_days,
            benchmark_symbol=bsym,
            benchmark_name=bname,
            exit_method=args.exit_method,
        )

        if result:
            if args.output:
                with open(args.output, 'w') as f:
                    json.dump({result["universe"]: result}, f, indent=2)
                p = result['portfolio']
                s = result['spy']
                c = result['comparison']
                fmt_pct = lambda v, sign="": f"{v*100:{sign}7.2f}%" if v is not None else "     N/A"
                fmt_num = lambda v: f"{v:>7.3f}" if v is not None else "    N/A"
                fmt_cap = lambda v: f"{v*100:>7.1f}%" if v is not None else "     N/A"
                print(f"\n{'='*70}")
                print(f"✅ BACKTEST COMPLETE: {result['universe']}")
                print(f"{'='*70}")
                print(f"  CAGR:      {fmt_pct(p['cagr'])}  ({bname}: {fmt_pct(s['cagr']).strip()})")
                print(f"  Excess:    {fmt_pct(c['excess_cagr'], '+')}")
                print(f"  Sharpe:    {fmt_num(p['sharpe_ratio'])}")
                print(f"  Max DD:    {fmt_pct(p['max_drawdown'])}")
                print(f"  Down Cap:  {fmt_cap(c['down_capture'])}")
                print(f"  Cash:      {result['cash_periods']}"
                      f"/{result.get('total_rebalances') or result['n_periods']} periods")
                print(f"  Avg Stks:  {result['avg_stocks_when_invested']:.1f}")
                if result.get("window_truncated"):
                    print(f"  Window:    {result['window_label']}")
                print(f"\nResults saved to: {args.output}")
            else:
                print(f"\n✅ Backtest complete. Use --output to save results.")


if __name__ == "__main__":
    main()
