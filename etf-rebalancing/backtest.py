#!/usr/bin/env python3
"""
ETF Rebalancing Drag Backtest

Annual rebalancing (July), equal weight, top 30 stocks with lowest ETF ownership ratio.
Uses current ETF holdings snapshot as rebalancing exposure signal + point-in-time financials.

Signal: Lowest ETF ownership ratio among quality stocks.
  - ETF ownership ratio = SUM(etf_holder.marketValue) / stock.marketCap
  - Low ratio = less of the stock's float controlled by passive/ETF money
  - Less passive ownership = less forced trading during index reconstitution
Portfolio: Bottom 30 by ownership ratio (least rebalancing exposure), equal weight.
  Cash if < 10 qualify.
Rebalancing: Annual (July), 2005-2025.
The screen reads each FY row from the day lag rule lr-3-listed makes it readable.

Academic basis: Petajisto (2011) estimated index reconstitution costs S&P 500 investors
20-28 bps annually. Chen et al. (2004) showed S&P 500 additions gain +3.5%, deletions
lose -8.8% between announcement and effective dates. Stocks with lower ETF ownership
are less subject to this forced-trading tax.

IMPORTANT CAVEAT: ETF holdings data (etf_holder) is a current snapshot, not historical.
Ownership ratios are applied retrospectively across all backtest periods. The quality
filters (ROE, P/E, market cap) use point-in-time FY data. This means the ownership
signal has look-ahead bias while the quality filters do not. Results should be
interpreted as "how would a portfolio of currently low-ETF-ownership quality stocks
have performed?" rather than a fully point-in-time strategy.

Distinction from etf-02 (Anti-Crowding): etf-02 uses raw ETF COUNT (number of ETFs
holding a stock). This strategy uses ETF OWNERSHIP RATIO (fraction of market cap held
by ETFs). A stock could be held by 50 ETFs with tiny positions (low ratio, high count)
or 3 ETFs with large positions (high ratio, low count). The ratio captures the dollar
magnitude of forced rebalancing exposure more accurately.

Usage:
    python3 etf-rebalancing/backtest.py
    python3 etf-rebalancing/backtest.py --preset india
    python3 etf-rebalancing/backtest.py --global --output results/exchange_comparison.json --verbose
    python3 etf-rebalancing/backtest.py --no-costs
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
from data_utils import (query_parquet, get_prices, generate_rebalance_dates, filter_returns,
                        entry_buyable, entry_buyable_prices, LtpExits, add_exit_method_arg,
                        get_local_benchmark, get_benchmark_return, LOCAL_INDEX_BENCHMARKS,
                        record_benchmark,
                        remove_price_oscillations, utc_epoch, LagRule, LAG_RULES_V3_LISTED)
from metrics import (compute_metrics, compute_annual_returns, format_metrics,
                     period_accounting)
from costs import tiered_cost, apply_costs, get_fx_per_usd
from cli_utils import (add_common_args, resolve_exchanges, print_header,
                       get_risk_free_rate, get_mktcap_threshold, EXCHANGE_PRESETS)

# --- Signal parameters ---
ROE_MIN = 0.10             # Return on equity > 10%
PE_MIN = 0.0               # P/E > 0 (profitable companies only)
PE_MAX = 40.0              # P/E < 40 (exclude extreme growth valuations)
MIN_ETF_OWNERS = 1         # Must be held by at least 1 ETF (has some visibility)
MAX_STOCKS = 30
MIN_STOCKS = 10
DEFAULT_FREQUENCY = "annual"
DEFAULT_REBALANCE_MONTHS = [7]  # July (annual filings available by then)
LAG_RULES = LAG_RULES_V3_LISTED
MAX_SINGLE_RETURN = 2.0    # Cap individual stock returns at 200%
MIN_ENTRY_PRICE = 1.0      # Skip stocks with entry price < $1


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False, lag=None):
    """Fetch ETF ownership ratios, financial data, and prices into DuckDB.

    Tables created:
        ownership_cache(symbol VARCHAR, etf_count INTEGER, total_etf_value DOUBLE, ownership_ratio DOUBLE)
        metrics_cache(symbol, returnOnEquity, marketCap, filing_epoch, period, avail_epoch)
        ratios_cache(symbol, priceToEarningsRatio, filing_epoch, period, avail_epoch)
        prices_cache(symbol, trade_epoch, adjClose)

    Returns DuckDB connection or None.
    """
    lag = lag if lag is not None else LagRule(LAG_RULES)
    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        exchange_where = f"WHERE p.exchange IN ({ex_filter})"
        exchange_and = f"AND p.exchange IN ({ex_filter})"
    else:
        exchange_where = ""
        exchange_and = ""

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='4GB'")

    # 1. ETF ownership ratios (current snapshot, joined with profile + key_metrics_ttm for mktcap)
    # Filter: marketValue > 0, marketCap > 0, ratio between 0 and 1 (0-100% ownership)
    print("  Fetching ETF ownership data...")
    # ownership_ratio is the ranking key: DECIMAL sums exactly, so parallel add order can't flip its 6-dp rounding.
    # TRY_CAST + the count guard drop a name with any NaN/inf/>=1e32 row (as the float sum did) instead of erroring.
    ownership_sql = f"""
        WITH raw AS (
            SELECT
                eh.asset as symbol,
                COUNT(DISTINCT eh.symbol) as etf_count,
                CAST(SUM(TRY_CAST(eh.marketValue AS DECIMAL(38,6))) AS DOUBLE) as total_etf_value,
                k.marketCap as market_cap
            FROM etf_holder eh
            JOIN profile p ON eh.asset = p.symbol
            JOIN key_metrics_ttm k ON eh.asset = k.symbol
            {exchange_where}
              AND eh.marketValue > 0
              AND k.marketCap > 0
            GROUP BY eh.asset, k.marketCap
            HAVING COUNT(DISTINCT eh.symbol) >= {MIN_ETF_OWNERS}
               AND COUNT(TRY_CAST(eh.marketValue AS DECIMAL(38,6))) = COUNT(*)
        )
        SELECT
            symbol,
            etf_count,
            total_etf_value,
            ROUND(total_etf_value / market_cap, 6) as ownership_ratio
        FROM raw
        WHERE total_etf_value / market_cap > 0
          AND total_etf_value / market_cap < 1.0
    """
    ownership_rows = client.query(ownership_sql, verbose=verbose, timeout=300,
                                   memory_mb=4096, threads=2)
    if not ownership_rows:
        print("  No ETF ownership data for these exchanges.")
        return None

    # Load ownership into DuckDB
    con.execute("""CREATE TABLE ownership_cache(
        symbol VARCHAR, etf_count INTEGER,
        total_etf_value DOUBLE, ownership_ratio DOUBLE
    )""")
    for r in ownership_rows:
        con.execute("INSERT INTO ownership_cache VALUES (?, ?, ?, ?)",
                    [r['symbol'], r['etf_count'],
                     r.get('total_etf_value', 0), r.get('ownership_ratio', 0)])
    print(f"    -> {len(ownership_rows)} stocks with ETF data (>= {MIN_ETF_OWNERS} ETF)")

    # Stats on ownership ratio distribution
    stats = con.execute("""
        SELECT
            ROUND(MIN(ownership_ratio), 4) as min_ratio,
            ROUND(AVG(ownership_ratio), 4) as avg_ratio,
            ROUND(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY ownership_ratio), 4) as median_ratio,
            ROUND(MAX(ownership_ratio), 4) as max_ratio
        FROM ownership_cache
    """).fetchone()
    if stats and verbose:
        print(f"    Ownership ratio: min={stats[0]}, avg={stats[1]}, "
              f"median={stats[2]}, max={stats[3]}")

    if exchanges:
        sym_filter_sql = f"symbol IN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({ex_filter}))"
    else:
        sym_filter_sql = "1=1"

    # 2. Financial data (FY for point-in-time quality filters)
    queries = [
        ("metrics_cache", f"""
            SELECT symbol, returnOnEquity, marketCap,
                   dateEpoch as filing_epoch, period
            FROM key_metrics
            WHERE period = 'FY'
              AND returnOnEquity IS NOT NULL
              AND {sym_filter_sql}
        """, "key metrics (ROE, market cap)"),
        ("ratios_cache", f"""
            SELECT symbol, priceToEarningsRatio,
                   dateEpoch as filing_epoch, period
            FROM financial_ratios
            WHERE period = 'FY'
              AND priceToEarningsRatio IS NOT NULL
              AND {sym_filter_sql}
        """, "financial ratios (P/E)"),
    ]

    for table_name, sql, label in queries:
        print(f"  Fetching {label}...")
        count = query_parquet(client, sql, con, table_name, verbose=verbose)
        print(f"    -> {count} rows")
    lag.load(client, con, exchanges, [table for table, _, _ in queries], sym_filter_sql, verbose=verbose)

    # 3. Prices at rebalance dates
    print("  Fetching prices...")
    date_conditions = []
    for d in rebalance_dates:
        end = d + timedelta(days=11)  # covers get_prices' [d+1, d+11] with offset_days=1
        date_conditions.append(f"(date >= '{d.isoformat()}' AND date <= '{end.isoformat()}')")
    date_filter = " OR ".join(date_conditions)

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
                          verbose=verbose, limit=5000000, timeout=600,
                          memory_mb=4096, threads=2)
    con.execute("CREATE INDEX idx_prices_sym_epoch ON prices_cache(symbol, trade_epoch)")
    remove_price_oscillations(con, verbose=verbose)
    print(f"    -> {count} price rows")

    return con


def screen_stocks(con, target_date, mktcap_min):
    """Screen for quality stocks with lowest ETF ownership ratio at a given date.

    Quality filters read each FY row from the day lag rule lr-3-listed makes it readable.
    Ownership ratio uses current snapshot (static across all periods).

    Returns list of (symbol, market_cap, ownership_ratio, etf_count) sorted by
    ownership_ratio ASC.
    """
    target_epoch = utc_epoch(target_date)

    rows = con.execute("""
        WITH km AS (
            SELECT symbol, returnOnEquity, marketCap, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    marketCap DESC NULLS LAST, returnOnEquity DESC NULLS LAST) AS rn
            FROM metrics_cache
            WHERE avail_epoch <= ?
        ),
        fr AS (
            SELECT symbol, priceToEarningsRatio, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    priceToEarningsRatio DESC NULLS LAST) AS rn
            FROM ratios_cache
            WHERE avail_epoch <= ?
        )
        SELECT km.symbol, km.marketCap, oc.ownership_ratio, oc.etf_count
        FROM km
        JOIN fr ON km.symbol = fr.symbol AND fr.rn = 1
        JOIN ownership_cache oc ON km.symbol = oc.symbol
        WHERE km.rn = 1
          AND km.returnOnEquity > ?
          AND fr.priceToEarningsRatio > ?
          AND fr.priceToEarningsRatio < ?
          AND km.marketCap > ?
        ORDER BY oc.ownership_ratio ASC, km.symbol
        LIMIT ?
    """, [target_epoch, target_epoch,
          ROE_MIN, PE_MIN, PE_MAX,
          mktcap_min, MAX_STOCKS]).fetchall()

    return [(r[0], r[1], r[2], r[3]) for r in rows]


def run_backtest(con, rebalance_dates, mktcap_min, use_costs=True, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", ltp=None, exit_method="drop", fx_per_usd=1.0):
    """Run ETF Rebalancing Drag backtest. Returns list of period result dicts."""
    results = []

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]

        portfolio = screen_stocks(con, entry_date, mktcap_min)

        if len(portfolio) < MIN_STOCKS:
            spy_return = get_benchmark_return(
                con, benchmark_symbol, entry_date, exit_date, offset_days=offset_days)

            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": spy_return,
                "stocks_held": 0,
                "screened": len(portfolio),
                "entry_buyable": None,
                "min_stocks": MIN_STOCKS,
                "avg_ownership_ratio": 0,
                "avg_etf_count": 0,
                "holdings": f"CASH ({len(portfolio)} passed)",
            })
            if verbose:
                print(f"    {entry_date}: {len(portfolio)} passed (< {MIN_STOCKS}), CASH")
            continue

        symbols = [s for s, _, _, _ in portfolio]
        mcaps = {s: mc for s, mc, _, _ in portfolio}
        avg_ownership = sum(r for _, _, r, _ in portfolio) / len(portfolio)
        avg_etf = sum(ec for _, _, _, ec in portfolio) / len(portfolio)

        entry_prices = get_prices(con, symbols, entry_date, offset_days=offset_days)
        exit_prices = get_prices(con, symbols, exit_date, offset_days=offset_days)
        # LTP fills only for periods that clear the entry-side cash guard below.
        ltp_fill = (ltp.fill(symbols, entry_prices, exit_prices, entry_date, exit_date,
                             offset_days=offset_days, min_entry_price=MIN_ENTRY_PRICE)
                    if ltp and entry_buyable_prices(symbols, entry_prices, min_entry_price=MIN_ENTRY_PRICE) >= MIN_STOCKS else {})
        exit_ltp = {**exit_prices, **ltp_fill}

        def book(xmap):
            return [(sym, entry_prices.get(sym), xmap.get(sym), mcaps.get(sym))
                    for sym in symbols]

        # symbol_data keeps the DROP exits so the entry-only cash guard below reads it unchanged.
        symbol_data = book(exit_prices)
        clean, skipped = filter_returns(book(exit_ltp) if exit_method == "ltp" else symbol_data,
                                         min_entry_price=MIN_ENTRY_PRICE,
                                         max_single_return=MAX_SINGLE_RETURN,
                                         verbose=verbose)

        # The cash rule has to be re-checked HERE, not just on the screen count.
        # Screening can pass 30 names while only a handful of them have a usable
        # ENTRY price, and averaging 1-4 survivors reports a single stock's year
        # as a diversified portfolio return.
        #
        # Checked on `buyable`, NOT on len(clean). filter_returns also drops a
        # name for a missing EXIT price and for a realised return over
        # MAX_SINGLE_RETURN, neither of which is knowable on the rebalance date.
        # Deciding cash from those is look-ahead and it flatters: a period the
        # strategy really held and really lost gets rewritten as a flat 0.0%. If
        # the book cleared the floor at entry the strategy ENTERED, so the
        # exit-side survivors are averaged below exactly as they were before this
        # guard existed. That survivor-averaging has its own known weakness; it
        # is pre-existing, logged in DATA_QUALITY_ISSUES.md, and deliberately
        # not changed here.
        buyable = entry_buyable(symbol_data, min_entry_price=MIN_ENTRY_PRICE)
        if buyable < MIN_STOCKS:
            spy_return = get_benchmark_return(
                con, benchmark_symbol, entry_date, exit_date, offset_days=offset_days)

            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": spy_return,
                "stocks_held": 0,
                "screened": len(portfolio),
                "entry_buyable": buyable,
                "min_stocks": MIN_STOCKS,
                "avg_ownership_ratio": 0,
                "avg_etf_count": 0,
                "holdings": f"CASH ({buyable} buyable at entry of {len(portfolio)} screened)",
            })
            if verbose:
                print(f"    {entry_date}: only {buyable} of {len(portfolio)} screened "
                      f"names were buyable at entry (< {MIN_STOCKS}), CASH")
            continue

        returns = []
        for sym, raw_ret, mcap in clean:
            if use_costs:
                cost = tiered_cost(mcap, fx_per_usd=fx_per_usd)
                net_ret = apply_costs(raw_ret, cost)
            else:
                net_ret = raw_ret
            returns.append(net_ret)

        port_return = sum(returns) / len(returns) if returns else 0.0

        spy_return = get_benchmark_return(
            con, benchmark_symbol, entry_date, exit_date, offset_days=offset_days)

        results.append({
            "rebalance_date": entry_date.isoformat(),
            "exit_date": exit_date.isoformat(),
            "portfolio_return": round(port_return, 6),
            "spy_return": round(spy_return, 6) if spy_return is not None else None,
            "stocks_held": len(returns),
            "screened": len(portfolio),
            "entry_buyable": buyable,
            "min_stocks": MIN_STOCKS,
            "avg_ownership_ratio": round(avg_ownership, 4),
            "avg_etf_count": round(avg_etf, 1),
            "holdings": ",".join(sym for sym, _, _ in clean),
        })
        if exit_method == "both":
            c_ltp, _ = filter_returns(book(exit_ltp), min_entry_price=MIN_ENTRY_PRICE,
                                      max_single_return=MAX_SINGLE_RETURN)
            r_ltp = [apply_costs(rr, tiered_cost(mc, fx_per_usd=fx_per_usd)) if use_costs else rr
                     for _, rr, mc in c_ltp]
            results[-1].update({"portfolio_return_ltp": round(sum(r_ltp) / len(r_ltp), 6) if r_ltp else 0.0,
                                "stocks_held_ltp": len(r_ltp), "ltp_filled": sum(1 for s, _, _ in c_ltp if s in ltp_fill)})

        if verbose:
            excess = ""
            if spy_return is not None:
                excess = f"  ex={((port_return - spy_return) * 100):+.1f}%"
            print(f"    {entry_date}: {len(returns)} stocks (avg ratio={avg_ownership:.4f}, "
                  f"avg ETFs={avg_etf:.0f}), port={port_return * 100:.1f}%, "
                  f"spy={spy_return * 100 if spy_return else 0:.1f}%{excess}")

    return results


def build_output(metrics, annual, valid, results, universe_name, frequency,
                 periods_per_year, cash_periods, avg_stocks, avg_ownership_ratio,
                 avg_etf_count):
    """Build JSON output in standard format."""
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

    return {
        "universe": universe_name,
        # B006: n_periods, total_rebalances, cash_periods, invested_periods and
        # the window-provenance block. `executed` is every rebalance the
        # strategy ran; `valid` is the benchmark-priced subset metrics use. No
        # key below may re-declare one of these -- gate 8 enforces that.
        **period_accounting(
            [r for r in results if r["portfolio_return"] is not None],
            valid, cash_periods, universe_name=universe_name),
        "years": round(len(valid) / periods_per_year, 1),
        "frequency": frequency,
        "avg_stocks_when_invested": round(avg_stocks, 1),
        "period_data": results,
        "avg_ownership_ratio": round(avg_ownership_ratio, 4),
        "avg_etf_count": round(avg_etf_count, 1),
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
        "caveat": "ETF ownership ratio uses current snapshot data (look-ahead bias). "
                   "Quality filters are point-in-time correct. "
                   "Distinct from etf-02 (which uses ETF count, not ownership ratio).",
    }


def run_single(cr, exchanges, universe_name, frequency, use_costs,
               risk_free_rate, verbose, output_path=None,
               offset_days=1, benchmark_symbol="SPY", benchmark_name="S&P 500", exit_method="drop"):
    """Run backtest for a single exchange set. Returns output dict or None."""
    periods_per_year = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}[frequency]

    mktcap_threshold = get_mktcap_threshold(exchanges)
    mktcap_label = f"{mktcap_threshold/1e9:.0f}B" if mktcap_threshold >= 1e9 else f"{mktcap_threshold/1e6:.0f}M"
    signal_desc = (f"Lowest ETF ownership ratio (>= {MIN_ETF_OWNERS} ETF), "
                   f"ROE > {ROE_MIN*100:.0f}%, P/E {PE_MIN:.0f}-{PE_MAX:.0f}, "
                   f"MCap > {mktcap_label} local, bottom {MAX_STOCKS} by ownership ratio")
    print_header("ETF REBALANCING DRAG BACKTEST", universe_name, exchanges, signal_desc)
    print(f"  Frequency: {frequency}, Costs: {'size-tiered' if use_costs else 'none'}")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    exec_model = "same-day" if offset_days == 0 else "next-day (MOC)"
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    print("=" * 65)

    # Phase 1: Fetch data
    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = generate_rebalance_dates(2005, 2025, frequency,
                                                months=DEFAULT_REBALANCE_MONTHS)
    t0 = time.time()
    lag = LagRule(LAG_RULES)
    con = fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=verbose, lag=lag)
    if con is None:
        print("No data available. Skipping.")
        return None
    fetch_time = time.time() - t0
    print(f"\nData fetched in {fetch_time:.0f}s")

    # Phase 2: Run backtest
    print(f"\nPhase 2: Running {frequency} backtest (2005-2025)...")
    t1 = time.time()
    # prices_cache holds only [R, R+11] windows, so LTP reads remote stock_eod.
    ltp = LtpExits(cr, con, verbose=verbose) if exit_method != "drop" else None
    results = run_backtest(con, rebalance_dates, mktcap_threshold,
                           use_costs=use_costs, verbose=verbose,
                           offset_days=offset_days, benchmark_symbol=benchmark_symbol,
                           ltp=ltp, exit_method=exit_method,
                           fx_per_usd=get_fx_per_usd(exchanges))
    bt_time = time.time() - t1
    print(f"Backtest completed in {bt_time:.0f}s")

    # Phase 3: Compute metrics
    valid = [r for r in results if r["portfolio_return"] is not None and r["spy_return"] is not None]
    if not valid:
        print("No valid periods. Skipping.")
        con.close()
        return None

    port_returns = [r["portfolio_return"] for r in valid]
    spy_returns = [r["spy_return"] for r in valid]

    metrics = compute_metrics(port_returns, spy_returns, periods_per_year,
                              risk_free_rate=risk_free_rate)
    print(format_metrics(metrics, "Low Rebal Exposure", benchmark_name))
    ltp_block = ltp.results_block(exit_method, valid, periods_per_year, risk_free_rate) if ltp else None

    # B006: count over `executed` (every rebalance the strategy actually ran),
    # not `valid` (only those the benchmark can also price). Keeps the honest
    # full-window cash rate: an OSL leg that sat in cash before ^OSEAX starts
    # still sat in cash. invested_periods is derived in period_accounting.
    executed = [r for r in results if r["portfolio_return"] is not None]
    cash_periods = sum(1 for r in executed if r["stocks_held"] == 0)
    invested = [r for r in executed if r["stocks_held"] > 0]
    avg_stocks = sum(r["stocks_held"] for r in invested) / len(invested) if invested else 0
    avg_ownership = sum(r["avg_ownership_ratio"] for r in invested) / len(invested) if invested else 0
    avg_etf = sum(r["avg_etf_count"] for r in invested) / len(invested) if invested else 0
    print(f"\n  Cash periods: {cash_periods} / {len(executed)}")
    print(f"  Avg stocks (invested): {avg_stocks:.1f}")
    print(f"  Avg ETF ownership ratio (portfolio): {avg_ownership:.4f}")
    print(f"  Avg ETF count (portfolio): {avg_etf:.1f}")

    period_dates = [r["rebalance_date"] for r in valid]
    annual = compute_annual_returns(port_returns, spy_returns, period_dates, periods_per_year)
    if annual:
        bench_label = benchmark_name[:6] if len(benchmark_name) > 6 else benchmark_name
        print(f"\n  {'Year':<8} {'LowRebal':>12} {bench_label:>10} {'Excess':>10}")
        print("  " + "-" * 42)
        for ar in annual:
            print(f"  {ar['year']:<8} {ar['portfolio']*100:>11.1f}% {ar['benchmark']*100:>9.1f}% "
                  f"{ar['excess']*100:>+9.1f}%")

    total_time = time.time() - t0
    print(f"\n  Total time: {total_time:.0f}s (fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

    output = build_output(metrics, annual, valid, results, universe_name,
                          frequency, periods_per_year, cash_periods, avg_stocks,
                          avg_ownership, avg_etf)
    record_benchmark(output, exchanges, benchmark_symbol, benchmark_name)
    output.update({"lag_rule": lag.block()})
    if ltp_block:
        output.update({"exit_method": exit_method, "ltp": ltp_block})

    if output_path:
        os.makedirs(os.path.dirname(output_path) if os.path.dirname(output_path) else ".", exist_ok=True)
        with open(output_path, "w") as f:
            json.dump(output, f, indent=2)
        print(f"\n  Results saved to {output_path}")

    con.close()
    return output


def main():
    parser = argparse.ArgumentParser(description="ETF Rebalancing Drag backtest")
    add_common_args(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute (Projects API)")
    args = parser.parse_args()

    if args.cloud:
        from cloud_runner import run_backtest_cloud
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = run_backtest_cloud("etf-rebalancing", args_str=" ".join(cloud_args),
                                    api_key=args.api_key, base_url=args.base_url,
                                    verbose=True)
        print(result.get("stdout", ""))
        if result.get("stderr"):
            print(result["stderr"], file=sys.stderr)
        return

    exchanges, universe_name = resolve_exchanges(args)
    frequency = args.frequency or DEFAULT_FREQUENCY
    use_costs = not args.no_costs

    # --global mode: loop all presets
    if exchanges is None and universe_name in ("Global", "GLOBAL"):
        print("=" * 65)
        print("  GLOBAL MODE: Running all exchange presets")
        print("=" * 65)

        all_results = {}
        presets_to_run = [
            ("us", ["NYSE", "NASDAQ"]),     # Exclude AMEX (2.8% FY data coverage)
            ("india", ["NSE"]),
            ("germany", ["XETRA"]),
            ("japan", ["JPX"]),
            ("uk", ["LSE"]),
            ("china", ["SHZ", "SHH"]),
            ("hongkong", ["HKSE"]),
            ("korea", ["KSC"]),
            ("taiwan", ["TAI"]),
            ("canada", ["TSX"]),
            ("australia", ["ASX"]),
            ("sweden", ["STO"]),
            ("switzerland", ["SIX"]),
            ("brazil", ["SAO"]),
            ("thailand", ["SET"]),
            ("singapore", ["SES"]),         # SES not SGX (FMP code)
            ("southafrica", ["JNB"]),
            ("norway", ["OSL"]),
        ]

        cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)

        offset_days = 0 if args.no_next_day else 1

        for preset_name, preset_exchanges in presets_to_run:
            uni_name = "_".join(preset_exchanges)
            rfr = get_risk_free_rate(preset_exchanges, args.risk_free_rate)
            bsym, bname = get_local_benchmark(preset_exchanges)
            output_path = None
            if args.output:
                out_dir = os.path.dirname(args.output) or "."
                output_path = os.path.join(out_dir, f"returns_{uni_name}.json")

            print(f"\n{'#' * 65}")
            print(f"# {preset_name.upper()} ({uni_name})")
            print(f"{'#' * 65}")

            try:
                result = run_single(cr, preset_exchanges, uni_name, frequency,
                                    use_costs, rfr, args.verbose, output_path,
                                    offset_days=offset_days, benchmark_symbol=bsym,
                                    benchmark_name=bname, exit_method=args.exit_method)
                if result:
                    all_results[uni_name] = result
            except Exception as e:
                print(f"\n  ERROR on {uni_name}: {e}")
                all_results[uni_name] = {"error": str(e)}

        # Save comparison
        if args.output:
            with open(args.output, "w") as f:
                json.dump(all_results, f, indent=2)
            print(f"\n\nExchange comparison saved to {args.output}")

        # Print summary
        print(f"\n\n{'=' * 95}")
        print("EXCHANGE COMPARISON SUMMARY")
        print(f"{'=' * 95}")
        print(f"{'Exchange':<20} {'CAGR':>8} {'Excess':>8} {'Sharpe':>8} {'MaxDD':>8} "
              f"{'Cash%':>8} {'AvgStk':>8} {'AvgRatio':>9}")
        print("-" * 95)
        for uni, r in sorted(all_results.items(),
                              key=lambda x: (x[1].get("portfolio") or {}).get("cagr") or -999,
                              reverse=True):
            if "error" in r or not r.get("portfolio"):
                print(f"{uni:<20} {'ERROR / NO DATA':>8}")
                continue
            p = r.get("portfolio", {})
            c = r.get("comparison", {})
            n = r.get("n_periods", 0)
            # B006: divide by total_rebalances, not n_periods. Cash is counted
            # over every rebalance the strategy ran; n_periods counts only the
            # benchmark-priced ones. Fallback keeps pre-B006 JSONs renderable.
            tr = r.get("total_rebalances", n)
            cp = r.get("cash_periods", 0)
            cash_pct = round(cp * 100 / tr, 0) if tr > 0 else 0
            # B006: this table prints to STDOUT; period_accounting's truncation
            # warning goes to STDERR. A `> log.txt` re-run therefore kept the
            # numbers and lost the caveat, which is the shape defect (b) takes
            # downstream. Names the exchange so the note stands alone, and
            # prints nothing at all on an untruncated leg.
            if r.get("window_truncated"):
                print(f"  {uni}: MEASURED {r.get('window_label')}")
            cagr = p.get("cagr")
            excess = c.get("excess_cagr")
            sharpe = p.get("sharpe_ratio")
            maxdd = p.get("max_drawdown")
            avg = r.get("avg_stocks_when_invested")
            avg_r = r.get("avg_ownership_ratio")
            print(f"{uni:<20} {cagr if cagr is not None else 'N/A':>7}% "
                  f"{f'{excess:+.2f}' if excess is not None else 'N/A':>7}% "
                  f"{sharpe if sharpe is not None else 'N/A':>8} "
                  f"{maxdd if maxdd is not None else 'N/A':>7}% "
                  f"{cash_pct:>7.0f}% {avg if avg is not None else 'N/A':>8} "
                  f"{avg_r if avg_r is not None else 'N/A':>9}")
        print("=" * 95)
        return

    # Single exchange mode
    risk_free_rate = get_risk_free_rate(exchanges, args.risk_free_rate)
    offset_days = 0 if args.no_next_day else 1
    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)
    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    run_single(cr, exchanges, universe_name, frequency, use_costs,
               risk_free_rate, args.verbose, args.output,
               offset_days=offset_days, benchmark_symbol=benchmark_symbol,
               benchmark_name=benchmark_name, exit_method=args.exit_method)


if __name__ == "__main__":
    main()
