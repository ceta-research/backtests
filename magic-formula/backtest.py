#!/usr/bin/env python3
"""
Magic Formula (Greenblatt) Multi-Exchange Backtest

Combined rank of Earnings Yield + Return on Capital Employed.
Top 30 by combined rank, quarterly rebalancing, 2000-2025.
Fetches data via Ceta Research API, caches in DuckDB, runs locally.

Signal: Rank(EY DESC) + Rank(ROCE DESC), top 30 combined
Filters: EY > 0, ROCE > 0, MCap > $1B, exclude Financials/Utilities
Portfolio: Equal weight top 30. Cash if < 10 qualify.
Rebalancing: Quarterly (Jan/Apr/Jul/Oct), 2000-2025.

Usage:
    # Backtest US stocks (default)
    python3 magic-formula/backtest.py

    # Backtest Indian stocks
    python3 magic-formula/backtest.py --exchange BSE,NSE

    # Backtest all exchanges
    python3 magic-formula/backtest.py --global

    # Without sector exclusion
    python3 magic-formula/backtest.py --no-sector-filter

See README.md for methodology and data source setup.
"""

import argparse
import duckdb
import json
import os
import sys
import time
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cr_client import CetaResearch
from data_utils import (query_parquet, get_prices, generate_rebalance_dates, filter_returns, entry_buyable,
                        get_local_benchmark, get_benchmark_return, LOCAL_INDEX_BENCHMARKS, remove_price_oscillations,
                        record_benchmark,
                        entry_buyable_prices, LtpExits, add_exit_method_arg, utc_epoch, LagRule, LAG_RULES_V3_LISTED)
from metrics import (compute_metrics, compute_annual_returns, format_metrics,
                     period_accounting)
from costs import tiered_cost, apply_costs, get_fx_per_usd
from cli_utils import add_common_args, resolve_exchanges, print_header, get_mktcap_threshold

# --- Signal parameters ---
# MKTCAP_MIN removed - now computed per-exchange via get_mktcap_threshold()
MAX_STOCKS = 30
MIN_STOCKS = 10
DEFAULT_FREQUENCY = "quarterly"
LAG_RULES = LAG_RULES_V3_LISTED
EXCLUDED_SECTORS = ["Financial Services", "Utilities"]


def fetch_data_via_api(client, exchanges, rebalance_dates, exclude_sectors=True, verbose=False, lag=None):
    """Fetch financial data and load into DuckDB.

    Populates tables:
        universe(symbol VARCHAR, sector VARCHAR)
        metrics_cache(symbol, earningsYield, returnOnCapitalEmployed,
                      marketCap, filing_epoch, period, avail_epoch)
        prices_cache(symbol, trade_epoch, adjClose)

    Returns DuckDB connection or None.
    """
    lag = lag if lag is not None else LagRule(LAG_RULES)
    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        exchange_where = f"WHERE exchange IN ({ex_filter})"
    else:
        exchange_where = ""

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='4GB'")

    # 1. Universe (with sector for filtering)
    print("  Fetching exchange membership...")
    profile_sql = f"SELECT DISTINCT symbol, exchange, sector FROM profile {exchange_where}"
    profiles = client.query(profile_sql, verbose=verbose)
    if not profiles:
        print("  No symbols found for these exchanges.")
        return None

    # Filter out excluded sectors
    if exclude_sectors:
        before = len(profiles)
        profiles = [p for p in profiles if p.get("sector") not in EXCLUDED_SECTORS]
        excluded = before - len(profiles)
        print(f"  Universe: {len(profiles)} symbols ({excluded} excluded: {', '.join(EXCLUDED_SECTORS)})")
    else:
        print(f"  Universe: {len(profiles)} symbols (no sector filter)")

    if not profiles:
        print("  No symbols remaining after sector filter.")
        return None

    # Build universe table with sector
    sym_values = ",".join(
        f"('{r['symbol']}', '{(r.get('sector') or '').replace(chr(39), '')}')"
        for r in profiles
    )
    con.execute(f"CREATE TABLE universe(symbol VARCHAR, sector VARCHAR); INSERT INTO universe VALUES {sym_values}")

    if exchanges:
        sym_filter_sql = f"""symbol IN (
            SELECT DISTINCT symbol FROM profile
            WHERE exchange IN ({ex_filter})
              {f"AND sector NOT IN ({','.join(repr(s) for s in EXCLUDED_SECTORS)})" if exclude_sectors else ""}
        )"""
    else:
        if exclude_sectors:
            sym_filter_sql = f"""symbol IN (
                SELECT DISTINCT symbol FROM profile
                WHERE sector NOT IN ({','.join(repr(s) for s in EXCLUDED_SECTORS)})
            )"""
        else:
            sym_filter_sql = "1=1"

    # 2. Key metrics (earningsYield, ROCE, marketCap)
    print("  Fetching key metrics (EY, ROCE, market cap)...")
    metrics_sql = f"""
        SELECT symbol, earningsYield, returnOnCapitalEmployed, marketCap,
               dateEpoch as filing_epoch, period
        FROM key_metrics
        WHERE period = 'FY'
          AND earningsYield IS NOT NULL
          AND returnOnCapitalEmployed IS NOT NULL
          AND {sym_filter_sql}
    """
    count = query_parquet(client, metrics_sql, con, "metrics_cache", verbose=verbose)
    print(f"    -> {count} rows")
    lag.load(client, con, exchanges, ["metrics_cache"], sym_filter_sql, verbose=verbose)

    # 3. Prices (only at rebalance dates)
    print("  Fetching prices...")
    date_conditions = []
    for d in rebalance_dates:
        end = d + timedelta(days=11)  # covers get_prices' [d+1, d+11] with offset_days=1
        date_conditions.append(f"(date >= '{d.isoformat()}' AND date <= '{end.isoformat()}')")
    date_filter = " OR ".join(date_conditions)

    # Build benchmark symbol list (SPY + local index)
    bench_symbols = {"'SPY'"}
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
                SELECT DISTINCT symbol FROM key_metrics WHERE period = 'FY'
                    {f"AND {sym_filter_sql}" if sym_filter_sql != "1=1" else ""}
            )
          )
    """
    count = query_parquet(client, price_sql, con, "prices_cache",
                          verbose=verbose, limit=5000000, timeout=600)
    con.execute("CREATE INDEX idx_prices_sym_epoch ON prices_cache(symbol, trade_epoch)")
    remove_price_oscillations(con, verbose=verbose)
    print(f"    -> {count} price rows")

    return con


def screen_stocks(con, target_date, mktcap_min):
    """Screen using Magic Formula: combined rank of EY + ROCE.

    Returns list of (symbol, market_cap) tuples, ordered by combined rank.
    """
    target_epoch = utc_epoch(target_date)

    rows = con.execute("""
        WITH m AS (
            SELECT symbol, earningsYield, returnOnCapitalEmployed, marketCap, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, marketCap DESC NULLS LAST,
                    earningsYield DESC NULLS LAST, returnOnCapitalEmployed DESC NULLS LAST) AS rn
            FROM metrics_cache
            WHERE avail_epoch <= ?
        ),
        qualified AS (
            SELECT symbol, earningsYield, returnOnCapitalEmployed, marketCap
            FROM m
            WHERE rn = 1
              AND earningsYield > 0
              AND returnOnCapitalEmployed > 0
              AND marketCap > ?
        ),
        ranked AS (
            SELECT symbol, marketCap,
                RANK() OVER (ORDER BY earningsYield DESC) AS ey_rank,
                RANK() OVER (ORDER BY returnOnCapitalEmployed DESC) AS roce_rank
            FROM qualified
        )
        SELECT symbol, marketCap, (ey_rank + roce_rank) AS combined_rank
        FROM ranked
        ORDER BY combined_rank ASC, symbol
        LIMIT ?
    """, [target_epoch, mktcap_min, MAX_STOCKS]).fetchall()

    return [(r[0], r[1]) for r in rows]


def run_backtest(con, rebalance_dates, mktcap_min, use_costs=True, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", ltp=None, exit_method="drop", fx_per_usd=1.0):
    """Run Magic Formula backtest. Returns list of period result dicts."""
    results = []

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]

        portfolio = screen_stocks(con, entry_date, mktcap_min)

        if len(portfolio) < MIN_STOCKS:
            bench_return = get_benchmark_return(
                con, benchmark_symbol, entry_date, exit_date, offset_days=offset_days)

            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": round(bench_return, 6) if bench_return is not None else None,
                "stocks_held": 0,
                "screened": len(portfolio),
                "entry_buyable": None,
                "min_stocks": MIN_STOCKS,
                "holdings": f"CASH ({len(portfolio)} passed)",
            })
            if verbose:
                print(f"    {entry_date}: {len(portfolio)} passed (< {MIN_STOCKS}), CASH")
            continue

        symbols = [s for s, _ in portfolio]
        mcaps = {s: mc for s, mc in portfolio}

        entry_prices = get_prices(con, symbols, entry_date, offset_days=offset_days)
        exit_prices = get_prices(con, symbols, exit_date, offset_days=offset_days)
        # LTP fills only for periods that clear the entry-side cash guard below.
        ltp_fill = (ltp.fill(symbols, entry_prices, exit_prices, entry_date, exit_date,
                             offset_days=offset_days, min_entry_price=1.0)
                    if ltp and entry_buyable_prices(symbols, entry_prices) >= MIN_STOCKS else {})
        exit_ltp = {**exit_prices, **ltp_fill}

        # Collect raw returns with prices for data quality filtering
        def book(xmap):
            return [(sym, entry_prices.get(sym), xmap.get(sym), mcaps.get(sym)) for sym in symbols]

        # symbol_returns keeps the DROP exits so the entry-only cash guard below reads it unchanged.
        symbol_returns = book(exit_prices)
        clean_returns, skipped = filter_returns(book(exit_ltp) if exit_method == "ltp" else symbol_returns,
                                                verbose=verbose)

        # The cash rule has to be re-checked HERE, not just on the screen count.
        # Screening can pass 30 names while only a handful of them have a usable
        # ENTRY price, and averaging 1-4 survivors reports a single stock's year
        # as a diversified portfolio return.
        #
        # Checked on `buyable`, NOT on len(clean_returns). filter_returns also
        # drops a name for a missing EXIT price and for a realised return over
        # its max_single_return, neither of which is knowable on the rebalance
        # date. Deciding cash from those is look-ahead and it flatters: a period
        # the strategy really held and really lost gets rewritten as a flat 0.0%.
        # If the book cleared the floor at entry the strategy ENTERED, so the
        # exit-side survivors are averaged below exactly as they were before this
        # guard existed. That survivor-averaging has its own known weakness; it
        # is pre-existing, logged in DATA_QUALITY_ISSUES.md, and deliberately
        # not changed here.
        #
        # No min_entry_price here, matching this topic's own filter_returns call,
        # which takes the $1.00 default.
        buyable = entry_buyable(symbol_returns)
        if buyable < MIN_STOCKS:
            bench_return = get_benchmark_return(
                con, benchmark_symbol, entry_date, exit_date, offset_days=offset_days)

            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": round(bench_return, 6) if bench_return is not None else None,
                "stocks_held": 0,
                "screened": len(portfolio),
                "entry_buyable": buyable,
                "min_stocks": MIN_STOCKS,
                "holdings": f"CASH ({buyable} buyable at entry of {len(portfolio)} screened)",
            })
            if verbose:
                print(f"    {entry_date}: only {buyable} of {len(portfolio)} screened "
                      f"names were buyable at entry (< {MIN_STOCKS}), CASH")
            continue

        returns = []
        for sym, raw_ret, mcap in clean_returns:
            if use_costs:
                cost = tiered_cost(mcap, fx_per_usd=fx_per_usd)
                net_ret = apply_costs(raw_ret, cost)
            else:
                net_ret = raw_ret
            returns.append(net_ret)

        port_return = sum(returns) / len(returns) if returns else 0.0

        bench_return = get_benchmark_return(
            con, benchmark_symbol, entry_date, exit_date, offset_days=offset_days)

        results.append({
            "rebalance_date": entry_date.isoformat(),
            "exit_date": exit_date.isoformat(),
            "portfolio_return": round(port_return, 6),
            "spy_return": round(bench_return, 6) if bench_return is not None else None,
            "stocks_held": len(returns),
            "screened": len(portfolio),
            "entry_buyable": buyable,
            "min_stocks": MIN_STOCKS,
            "holdings": ",".join(sym for sym, _, _ in clean_returns[:10]) + ("..." if len(clean_returns) > 10 else ""),
        })
        if exit_method == "both":
            c_ltp, _ = filter_returns(book(exit_ltp))
            r_ltp = [apply_costs(rr, tiered_cost(mc, fx_per_usd=fx_per_usd)) if use_costs else rr
                     for _, rr, mc in c_ltp]
            results[-1].update({"portfolio_return_ltp": round(sum(r_ltp) / len(r_ltp), 6) if r_ltp else 0.0,
                                "stocks_held_ltp": len(r_ltp), "ltp_filled": sum(1 for s, _, _ in c_ltp if s in ltp_fill)})

        if verbose:
            excess = ""
            if bench_return is not None:
                excess = f"  ex={((port_return - bench_return) * 100):+.1f}%"
            print(f"    {entry_date}: {len(returns)} stocks, "
                  f"port={port_return * 100:.1f}%, bench={bench_return * 100 if bench_return else 0:.1f}%{excess}")

    return results


def main():
    parser = argparse.ArgumentParser(description="Magic Formula (Greenblatt) multi-exchange backtest")
    add_common_args(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute (Projects API)")
    parser.add_argument("--no-sector-filter", action="store_true",
                        help="Don't exclude Financial Services and Utilities")
    args = parser.parse_args()

    if args.cloud:
        from cloud_runner import run_backtest_cloud
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = run_backtest_cloud("magic-formula", args_str=" ".join(cloud_args),
                                    api_key=args.api_key, base_url=args.base_url,
                                    verbose=True)
        print(result.get("stdout", ""))
        if result.get("stderr"):
            print(result["stderr"], file=sys.stderr)
        return

    exchanges, universe_name = resolve_exchanges(args)
    frequency = args.frequency or DEFAULT_FREQUENCY
    use_costs = not args.no_costs
    exclude_sectors = not args.no_sector_filter
    mktcap_min = get_mktcap_threshold(exchanges)

    from cli_utils import get_risk_free_rate
    risk_free_rate = get_risk_free_rate(exchanges, args.risk_free_rate)

    offset_days = 0 if args.no_next_day else 1
    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)
    exec_model = "same-day close (legacy)" if offset_days == 0 else "next-day close (MOC)"

    freq_map = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}
    periods_per_year = freq_map[frequency]

    sector_note = " (ex. Financials/Utilities)" if exclude_sectors else ""
    signal_desc = (f"Rank(EY) + Rank(ROCE), top {MAX_STOCKS}, "
                   f"MCap > {mktcap_min:,} (local currency){sector_note}")
    print_header("MAGIC FORMULA BACKTEST", universe_name, exchanges, signal_desc)
    print(f"  Frequency: {frequency}, Costs: {'size-tiered' if use_costs else 'none'}")
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    print("=" * 65)

    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)

    # Phase 1: Fetch data
    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = generate_rebalance_dates(2000, 2025, frequency)
    t0 = time.time()
    lag = LagRule(LAG_RULES)
    con = fetch_data_via_api(cr, exchanges, rebalance_dates,
                              exclude_sectors=exclude_sectors, verbose=args.verbose, lag=lag)
    if con is None:
        print("No data available. Exiting.")
        sys.exit(1)
    fetch_time = time.time() - t0
    print(f"\nData fetched in {fetch_time:.0f}s")

    # Phase 2: Run backtest
    print(f"\nPhase 2: Running {frequency} backtest (2000-2025)...")
    t1 = time.time()
    ltp = LtpExits(cr, con, verbose=args.verbose) if args.exit_method != "drop" else None
    results = run_backtest(con, rebalance_dates, mktcap_min, use_costs=use_costs, verbose=args.verbose,
                           offset_days=offset_days, benchmark_symbol=benchmark_symbol,
                           ltp=ltp, exit_method=args.exit_method,
                           fx_per_usd=get_fx_per_usd(exchanges))
    bt_time = time.time() - t1
    print(f"Backtest completed in {bt_time:.0f}s")

    # Phase 3: Compute metrics
    valid = [r for r in results if r["portfolio_return"] is not None and r["spy_return"] is not None]
    port_returns = [r["portfolio_return"] for r in valid]
    spy_returns = [r["spy_return"] for r in valid]

    metrics = compute_metrics(port_returns, spy_returns, periods_per_year,
                              risk_free_rate=risk_free_rate)

    # Print formatted results
    print(format_metrics(metrics, "Magic Formula", benchmark_name))
    ltp_block = ltp.results_block(args.exit_method, valid, periods_per_year, risk_free_rate) if ltp else None

    # Portfolio metadata
    # B006: count over `executed` (every rebalance the strategy actually ran),
    # not `valid` (only those the benchmark can also price). Keeps the honest
    # full-window cash rate: an OSL leg that sat in cash before ^OSEAX starts
    # still sat in cash. invested_periods is derived in period_accounting.
    executed = [r for r in results if r["portfolio_return"] is not None]
    cash_periods = sum(1 for r in executed if r["stocks_held"] == 0)
    invested = [r["stocks_held"] for r in executed if r["stocks_held"] > 0]
    avg_stocks = sum(invested) / len(invested) if invested else 0
    print(f"\n  Cash periods: {cash_periods} / {len(executed)}")
    print(f"  Avg stocks (invested): {avg_stocks:.1f}")

    # Annual returns
    period_dates = [r["rebalance_date"] for r in valid]
    annual = compute_annual_returns(port_returns, spy_returns, period_dates, periods_per_year)
    if annual:
        bench_label = benchmark_name[:10]
        print(f"\n  {'Year':<8} {'MagicFmla':>10} {bench_label:>10} {'Excess':>10}")
        print("  " + "-" * 40)
        for ar in annual:
            print(f"  {ar['year']:<8} {ar['portfolio']*100:>9.1f}% {ar['benchmark']*100:>9.1f}% "
                  f"{ar['excess']*100:>+9.1f}%")

    total_time = time.time() - t0
    print(f"\n  Total time: {total_time:.0f}s (fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

    # Save results
    if args.output:
        p = metrics["portfolio"]
        b = metrics["benchmark"]
        c = metrics["comparison"]

        def pct(v):
            return round(v * 100, 2) if v is not None else None

        def rnd(v, d=3):
            return round(v, d) if v is not None else None

        def format_series(s):
            return {
                "total_return": pct(s.get("total_return")),
                "cagr": pct(s.get("cagr")),
                "max_drawdown": pct(s.get("max_drawdown")),
                "annualized_volatility": pct(s.get("annualized_volatility")),
                "sharpe_ratio": rnd(s.get("sharpe_ratio")),
                "sortino_ratio": rnd(s.get("sortino_ratio")),
                "calmar_ratio": rnd(s.get("calmar_ratio")),
                "var_95": pct(s.get("var_95")),
                "max_consecutive_losses": s.get("max_consecutive_losses"),
                "pct_negative_periods": pct(s.get("pct_negative_periods")),
            }

        output = {
            "strategy": "magic-formula",
            "universe": universe_name,
            # B006: n_periods, total_rebalances, cash_periods, invested_periods
            # and the window-provenance block. `executed` is every rebalance the
            # strategy ran; `valid` is the benchmark-priced subset metrics use.
            # No key below may re-declare one of these -- gate 8 enforces that.
            **period_accounting(
                [r for r in results if r["portfolio_return"] is not None],
                valid, cash_periods, universe_name=universe_name),
            "years": round(len(valid) / periods_per_year, 1),
            "frequency": frequency,
            "avg_stocks_when_invested": round(avg_stocks, 1),
            "period_data": results,
            **({"exit_method": args.exit_method, "ltp": ltp_block} if ltp_block else {}),
            "sector_exclusion": EXCLUDED_SECTORS if exclude_sectors else [],
            "portfolio": format_series(p),
            "spy": format_series(b),
            "comparison": {
                "excess_cagr": pct(c.get("excess_cagr")),
                "win_rate": pct(c.get("win_rate")),
                "information_ratio": rnd(c.get("information_ratio")),
                "tracking_error": pct(c.get("tracking_error")),
                "up_capture": pct(c.get("up_capture")),
                "down_capture": pct(c.get("down_capture")),
                "beta": rnd(c.get("beta")),
                "alpha": pct(c.get("alpha")),
            },
            "excess_cagr": pct(c.get("excess_cagr")),
            "win_rate_vs_spy": pct(c.get("win_rate")),
            "annual_returns": [
                {"year": ar["year"],
                 "portfolio": round(ar["portfolio"] * 100, 2),
                 "spy": round(ar["benchmark"] * 100, 2),
                 "excess": round(ar["excess"] * 100, 2)}
                for ar in annual
            ],
        }
        record_benchmark(output, exchanges, benchmark_symbol, benchmark_name)
        output.update({"lag_rule": lag.block()})
        with open(args.output, "w") as f:
            json.dump(output, f, indent=2)
        print(f"\n  Results saved to {args.output}")

    con.close()


if __name__ == "__main__":
    main()
