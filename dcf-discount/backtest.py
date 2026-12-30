#!/usr/bin/env python3
"""
DCF Discount Value Strategy Backtest

Screens for stocks trading below their intrinsic value using a computed DCF
based on the Gordon Growth Model:

    DCF_per_share = FCF * (1+g)/(r-g) / shares_outstanding
                  = FCF * 13.67 * price / marketCap

    discount_pct  = (DCF_per_share - price) / DCF_per_share
                  = 1 - marketCap / (FCF * 13.67)

Key insight: screening condition FCF*13.67/MarketCap >= 1.20 (a 16.7% discount,
  1 - 1/1.20) is equivalent to FCF/MarketCap >= 8.78% (price-independent signal).

Parameters:
    g = 2.5% terminal growth, r = 10% discount rate, multiple = 13.67
    Valuation threshold: DCF value >= 1.20x market cap (16.7% discount, FCF yield >= 8.78%)
    FCF yield cap: 50% (the published regional screens use the same 8.78% to 50% band)
    MarketCap minimum: $1B
    Portfolio: Top 50 by FCF yield (= deepest discount), equal weight
    Rebalancing: Annual (April, after most FY filings are available)
    The screen reads each FY row from the day lag rule lr-3-listed makes it readable.
    It tests each company's latest available FY period ending within the past 540 days
    and excludes companies without positive free cash flow in the market's reporting currency.

Academic reference: Gordon (1959) "Dividends, Earnings, and Stock Prices".
Margin of safety concept: Graham & Dodd (1934) "Security Analysis".

Usage:
    python3 dcf-discount/backtest.py                   # US default
    python3 dcf-discount/backtest.py --preset india    # India
    python3 dcf-discount/backtest.py --preset germany  # Germany XETRA
    python3 dcf-discount/backtest.py --global --output results/exchange_comparison.json
    python3 dcf-discount/backtest.py --no-costs        # Without transaction costs
    python3 dcf-discount/backtest.py --cloud           # Run on Ceta Research cloud

See README.md for strategy details and METHODOLOGY.md for metric definitions.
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
from data_utils import load_floor_fx
from data_utils import (query_parquet, typed_if_empty, PRICES_CACHE_COLUMNS,
                        get_prices, generate_rebalance_dates, RunWindow, filter_returns,
                        entry_buyable, entry_buyable_prices, LtpExits, add_exit_method_arg, utc_epoch,
                        get_local_benchmark, get_local_currency, get_benchmark_return,
                        record_benchmark,
                        LOCAL_INDEX_BENCHMARKS, remove_price_oscillations,
                        campaign_listing_condition, campaign_listing_label, isin_dedup_sql, load_isin_map,
                        LagRule, LAG_RULES_V3_LISTED)
from metrics import (compute_metrics, compute_annual_returns, format_metrics,
                     period_accounting)
from costs import tiered_cost, apply_costs
from cli_utils import (add_common_args, resolve_exchanges, print_header,
                       get_risk_free_rate, floor_rules, EXCHANGE_PRESETS)

# --- Signal parameters ---
GROWTH_RATE = 0.025         # g = 2.5% terminal growth
DISCOUNT_RATE = 0.10        # r = 10% discount rate
DCF_MULTIPLE = (1 + GROWTH_RATE) / (DISCOUNT_RATE - GROWTH_RATE)  # 13.67
DISCOUNT_THRESHOLD = 0.20   # Value >= 1.20x market cap (16.7% discount to DCF, 1 - 1/1.20)
# Condition: FCF * DCF_MULTIPLE / marketCap >= (1 + DISCOUNT_THRESHOLD)
# Equivalent FCF yield: (1 + DISCOUNT_THRESHOLD) / DCF_MULTIPLE
FCF_YIELD_MIN = (1 + DISCOUNT_THRESHOLD) / DCF_MULTIPLE  # ~8.78%
FCF_YIELD_MAX = 0.50        # FCF yield cap, as in the published regional screens

# MKTCAP_MIN removed - now computed per-exchange via floor_rules()
MAX_STOCKS = 50
MIN_STOCKS = 10
BACKTEST_START = 2000
DEFAULT_FREQUENCY = "annual"
DEFAULT_REBALANCE_MONTHS = [4]  # April (most FY filings available by then)
LAG_RULES = LAG_RULES_V3_LISTED
MAX_SINGLE_RETURN = 2.0     # Cap individual returns at 200% (data quality)
MIN_ENTRY_PRICE = 1.0       # Guard against bad adjClose in local quote units (METHODOLOGY.md).

GLOBAL_LEGS = [
    ("us", ["NYSE", "NASDAQ", "AMEX"]),
    ("india", ["NSE"]),
    ("china", ["SHZ", "SHH"]),
    ("germany", ["XETRA"]),
    ("hongkong", ["HKSE"]),
    ("korea", ["KSC"]),
    ("taiwan", ["TAI", "TWO"]),
    ("thailand", ["SET"]),
    ("canada", ["TSX"]),
    ("australia", ["ASX"]),
    ("sweden", ["STO"]),
    ("uk", ["LSE"]),
    ("japan", ["JPX"]),
    ("switzerland", ["SIX"]),
    ("brazil", ["SAO"]),
    ("singapore", ["SES"]),
    ("saudi", ["SAU"]),
]


leg_rules = floor_rules


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False, win=None, lag=None):
    """Fetch financial data and load into DuckDB.

    Populates tables:
        universe(symbol VARCHAR)
        fcf_cache(symbol, freeCashFlow, ccy_ok, filing_epoch, period, avail_epoch)
        metrics_cache(symbol, marketCap, reportedCurrency, filing_epoch, period, avail_epoch)
        prices_cache(symbol, trade_epoch, adjClose)

    Returns DuckDB connection or None.

    A screen passes win to cut price windows at the last completed day.
    """
    lag = lag if lag is not None else LagRule(LAG_RULES)
    win = win if win is not None else RunWindow.typed()
    # Quality filters at universe selection: exclude funds and ETFs.
    # isActivelyTrading is deliberately NOT used: it is today's snapshot, so it would
    # drop names delisted since and add survivorship bias to a historical run (B041).
    # Currency rule: a cash-flow filing counts only in the leg's reporting currency (ccy_ok,
    # tested in screen_stocks on the latest filing). It keeps the universe to local reporters;
    # key_metrics.marketCap is in the reporting currency too, so it is not a unit fix.
    quality_filters = "AND isFund = false AND isEtf = false"
    local_ccy = get_local_currency(exchanges) if exchanges else None
    ccy_ok_sql = f"reportedCurrency = '{local_ccy}'" if local_ccy else "TRUE"
    # Campaign listing rule; sym_filter_sql carries it (the screen skips `universe`).
    listing_cond = campaign_listing_condition(exchanges)
    listing_and = f" AND {listing_cond}" if listing_cond else ""

    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        exchange_where = f"WHERE exchange IN ({ex_filter}) {quality_filters}{listing_and}"
        sym_filter_sql = (
            f"symbol IN (SELECT DISTINCT symbol FROM profile "
            f"WHERE exchange IN ({ex_filter}) {quality_filters}{listing_and})"
        )
    else:
        exchange_where = f"WHERE 1=1 {quality_filters}"
        sym_filter_sql = (
            f"symbol IN (SELECT DISTINCT symbol FROM profile "
            f"WHERE 1=1 {quality_filters})"
        )
    if listing_cond:
        print(f"  Listing filter: {listing_cond}")

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='4GB'")

    # 1. Universe
    print("  Fetching exchange membership...")
    profile_sql = f"SELECT DISTINCT symbol, exchange FROM profile {exchange_where}"
    profiles = client.query(profile_sql, verbose=verbose)
    if not profiles:
        print("  No symbols found for these exchanges.")
        return None
    print(f"  Universe: {len(profiles)} symbols (post quality filters)")
    if local_ccy:
        print(f"  Currency filter: reportedCurrency = '{local_ccy}'")

    sym_values = ",".join(f"('{r['symbol']}')" for r in profiles)
    con.execute(f"CREATE TABLE universe(symbol VARCHAR); INSERT INTO universe VALUES {sym_values}")
    # symbol -> ISIN (+ live, home-currency flags) for screen_stocks' same-security dedup, every leg.
    load_isin_map(client, con, exchanges, sym_filter_sql, verbose=verbose)

    # 2. Every FY cash-flow and key-metrics filing, passing or not: screen_stocks tests the LATEST one.
    queries = [
        ("fcf_cache", f"""
            SELECT symbol, freeCashFlow, {ccy_ok_sql} AS ccy_ok, dateEpoch AS filing_epoch, period
            FROM cash_flow_statement
            WHERE period = 'FY'
              AND {sym_filter_sql}
        """, "cash flow (free cash flow)"),

        ("metrics_cache", f"""
            SELECT symbol, marketCap, reportedCurrency, dateEpoch AS filing_epoch, period
            FROM key_metrics
            WHERE period = 'FY'
              AND {sym_filter_sql}
        """, "key metrics (market cap)"),
    ]

    for table_name, sql, label in queries:
        print(f"  Fetching {label}...")
        count = query_parquet(client, sql, con, table_name, verbose=verbose,
                              limit=2000000, timeout=600, memory_mb=4096, threads=2)
        print(f"    -> {count} rows")
    lag.load(client, con, exchanges, [table for table, _, _ in queries], sym_filter_sql, verbose=verbose)
    load_floor_fx(client, con, exchanges, rebalance_dates, verbose=verbose)

    # 3. Prices (only at rebalance dates, +11 day window each)
    print("  Fetching prices...")
    date_conditions = []
    for d in rebalance_dates:
        end = win.fetch_end(d, 11)  # covers get_prices' [d+1, d+11] with offset_days=1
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
        SELECT symbol, dateEpoch AS trade_epoch, adjClose, volume
        FROM stock_eod
        WHERE ({date_filter})
          AND (
            symbol IN ({bench_list})
            OR symbol IN (
                SELECT DISTINCT symbol FROM cash_flow_statement
                WHERE period = 'FY' AND freeCashFlow > 0
                  AND {sym_filter_sql}
            )
          )
    """
    count = query_parquet(client, price_sql, con, "prices_cache",
                          verbose=verbose, limit=5000000, timeout=600,
                          memory_mb=4096, threads=2)
    typed_if_empty(con, "prices_cache", count, PRICES_CACHE_COLUMNS)
    con.execute("CREATE INDEX idx_prices_sym_epoch ON prices_cache(symbol, trade_epoch)")
    remove_price_oscillations(con, verbose=verbose)
    print(f"    -> {count} price rows")

    return con


def screen_stocks(con, target_date, mktcap_min, offset_days=1, figures=False):
    """Screen for high FCF yield (= deep DCF discount) stocks.

    Signal: FCF/MarketCap from FCF_YIELD_MIN (DCF value >= 1.20x market cap, 16.7% discount) to FCF_YIELD_MAX,
    on each company's latest FY filing.
    Returns list of (symbol, market_cap) tuples sorted by FCF yield DESC (deepest discount first).
    With figures=True each tuple also includes the FCF yield.
    """
    # Read each FY row from the day lag rule lr-3-listed makes it readable.
    target_epoch = utc_epoch(target_date)
    # Measure age from the FY period end to the rebalance date.
    earliest_epoch = utc_epoch(target_date - timedelta(days=540))

    # Latest FY filing first, THEN the tests: testing first kept a name on its last positive-FCF filing.
    candidates = f"""
        WITH fcf AS (
            SELECT symbol, freeCashFlow, ccy_ok, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    freeCashFlow DESC NULLS LAST, ccy_ok DESC NULLS LAST) AS rn
            FROM fcf_cache
            WHERE avail_epoch <= ? AND filing_epoch >= ?
        ),
        km AS (
            SELECT symbol, marketCap, reportedCurrency, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    marketCap DESC NULLS LAST, reportedCurrency DESC NULLS LAST) AS rn
            FROM metrics_cache
            WHERE avail_epoch <= ? AND filing_epoch >= ?
        )
        SELECT f.symbol, km.marketCap,
            f.freeCashFlow / km.marketCap AS fcf_yield
        FROM fcf f
        JOIN km ON f.symbol = km.symbol AND km.rn = 1
        WHERE f.rn = 1
          AND f.freeCashFlow > 0
          AND f.ccy_ok
          AND isfinite(km.marketCap) AND km.marketCap >= ? * floor_fx(km.reportedCurrency, {target_epoch})
          AND f.freeCashFlow / km.marketCap >= ?
          AND f.freeCashFlow / km.marketCap <= ?
    """
    # One row per ISIN BEFORE the top-N cut, so a collapsed twin frees its slot.
    rows = con.execute(f"""
        SELECT symbol, marketCap, fcf_yield
        FROM ({isin_dedup_sql(candidates, target_date, offset_days, MIN_ENTRY_PRICE)})
        ORDER BY fcf_yield DESC, symbol
        LIMIT ?
    """, [target_epoch, earliest_epoch, target_epoch, earliest_epoch,
          mktcap_min, FCF_YIELD_MIN, FCF_YIELD_MAX, MAX_STOCKS]).fetchall()

    return rows if figures else [row[:2] for row in rows]


def run_backtest(con, rebalance_dates, mktcap_min, use_costs=True, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", ltp=None, exit_method="drop"):
    """Run DCF Discount backtest. Returns list of period result dicts."""
    results = []

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]

        portfolio = screen_stocks(con, entry_date, mktcap_min, offset_days=offset_days)

        if len(portfolio) < MIN_STOCKS:
            bench_return = get_benchmark_return(
                con, benchmark_symbol, entry_date, exit_date, offset_days=offset_days)

            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": bench_return,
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
                             offset_days=offset_days, min_entry_price=MIN_ENTRY_PRICE)
                    if ltp and entry_buyable_prices(symbols, entry_prices, MIN_ENTRY_PRICE) >= MIN_STOCKS else {})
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
            bench_return = get_benchmark_return(
                con, benchmark_symbol, entry_date, exit_date, offset_days=offset_days)

            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": bench_return,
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
        for sym, raw_ret, mcap in clean:
            if use_costs:
                cost = tiered_cost(mcap)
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
            "holdings": ",".join(sym for sym, _, _ in clean[:10]),
        })
        if exit_method == "both":
            c_ltp, _ = filter_returns(book(exit_ltp), min_entry_price=MIN_ENTRY_PRICE,
                                      max_single_return=MAX_SINGLE_RETURN)
            r_ltp = [apply_costs(rr, tiered_cost(mc)) if use_costs else rr for _, rr, mc in c_ltp]
            results[-1].update({"portfolio_return_ltp": round(sum(r_ltp) / len(r_ltp), 6) if r_ltp else 0.0,
                                "stocks_held_ltp": len(r_ltp), "ltp_filled": sum(1 for s, _, _ in c_ltp if s in ltp_fill)})

        if verbose:
            excess = ""
            if bench_return is not None:
                excess = f"  ex={((port_return - bench_return) * 100):+.1f}%"
            print(f"    {entry_date}: {len(returns)} stocks, "
                  f"port={port_return * 100:.1f}%, bench={bench_return * 100 if bench_return else 0:.1f}%{excess}")

    return results


def build_output(metrics, annual, valid, results, universe_name, frequency,
                 periods_per_year, cash_periods, avg_stocks):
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


def run_single(cr, exchanges, universe_name, frequency, use_costs,
               risk_free_rate, verbose, output_path=None, offset_days=1, exit_method="drop"):
    """Run backtest for a single exchange set. Returns output dict or None."""
    periods_per_year = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}[frequency]

    mktcap_min = leg_rules(exchanges)["mktcap_min"]
    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)
    exec_model = "Same-day close" if offset_days == 0 else "Next-day MOC"
    implied_discount = (1 - 1 / (1 + DISCOUNT_THRESHOLD)) * 100
    signal_desc = (f"FCF yield {FCF_YIELD_MIN*100:.2f}% "
                   f"(value >= {1 + DISCOUNT_THRESHOLD:.2f}x MCap, {implied_discount:.1f}% DCF discount) to "
                   f"{FCF_YIELD_MAX*100:.0f}% on the latest FY filing, "
                   f"MCap >= {mktcap_min/1e9:.0f}B local, top {MAX_STOCKS} by FCF yield")
    print_header("DCF DISCOUNT BACKTEST", universe_name, exchanges, signal_desc)
    print(f"  Gordon Growth Model: g={GROWTH_RATE*100:.1f}%, r={DISCOUNT_RATE*100:.0f}%, "
          f"multiple={DCF_MULTIPLE:.2f}x")
    print(f"  Frequency: {frequency}, Costs: {'size-tiered' if use_costs else 'none'}")
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    print("=" * 65)

    # Phase 1: Fetch data
    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = generate_rebalance_dates(BACKTEST_START, 2025, frequency,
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
    print(f"\nPhase 2: Running {frequency} backtest (2000-2025)...")
    t1 = time.time()
    # prices_cache only holds [R, R+11d] windows, so LTP reads remote stock_eod.
    ltp = LtpExits(cr, con, verbose=verbose) if exit_method != "drop" else None
    results = run_backtest(con, rebalance_dates, mktcap_min, use_costs=use_costs,
                           verbose=verbose, offset_days=offset_days,
                           benchmark_symbol=benchmark_symbol, ltp=ltp, exit_method=exit_method)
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
    print(format_metrics(metrics, "DCF Discount", benchmark_name))
    ltp_block = ltp.results_block(exit_method, valid, periods_per_year, risk_free_rate) if ltp else None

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

    period_dates = [r["rebalance_date"] for r in valid]
    annual = compute_annual_returns(port_returns, spy_returns, period_dates, periods_per_year)
    if annual:
        print(f"\n  {'Year':<8} {'DCF Disc':>12} {benchmark_name:>10} {'Excess':>10}")
        print("  " + "-" * 42)
        for ar in annual:
            print(f"  {ar['year']:<8} {ar['portfolio']*100:>11.1f}% {ar['benchmark']*100:>9.1f}% "
                  f"{ar['excess']*100:>+9.1f}%")

    total_time = time.time() - t0
    print(f"\n  Total time: {total_time:.0f}s (fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

    output = build_output(metrics, annual, valid, results, universe_name,
                          frequency, periods_per_year, cash_periods, avg_stocks)
    record_benchmark(output, exchanges, benchmark_symbol, benchmark_name)
    output.update({"lag_rule": lag.block()})
    output.update({"listing_filter": campaign_listing_label(exchanges), "isin_dedup": True})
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
    parser = argparse.ArgumentParser(description="DCF Discount Value Strategy backtest")
    add_common_args(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute (Projects API)")
    args = parser.parse_args()

    if args.cloud:
        from cloud_runner import run_backtest_cloud
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = run_backtest_cloud("dcf-discount", args_str=" ".join(cloud_args),
                                    api_key=args.api_key, base_url=args.base_url,
                                    verbose=True)
        print(result.get("stdout", ""))
        if result.get("stderr"):
            print(result["stderr"], file=sys.stderr)
        return

    exchanges, universe_name = resolve_exchanges(args)
    frequency = args.frequency or DEFAULT_FREQUENCY
    use_costs = not args.no_costs
    offset_days = 0 if args.no_next_day else 1

    # --global mode: loop all presets
    if exchanges is None and universe_name in ("Global", "GLOBAL"):
        print("=" * 65)
        print("  GLOBAL MODE: Running all exchange presets")
        print("=" * 65)

        all_results = {}
        cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)

        for preset_name, preset_exchanges in GLOBAL_LEGS:
            uni_name = "_".join(preset_exchanges)
            rfr = get_risk_free_rate(preset_exchanges, args.risk_free_rate)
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
                                    offset_days=offset_days, exit_method=args.exit_method)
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
        print(f"\n\n{'=' * 80}")
        print("EXCHANGE COMPARISON SUMMARY")
        print(f"{'=' * 80}")
        print(f"{'Exchange':<20} {'CAGR':>8} {'Excess':>8} {'Sharpe':>8} {'MaxDD':>8} "
              f"{'Cash%':>8} {'AvgStk':>8}")
        print("-" * 80)
        for uni, r in sorted(all_results.items(),
                             key=lambda x: (x[1].get("portfolio") or {}).get("cagr") or -999,
                             reverse=True):
            if "error" in r or not r.get("portfolio"):
                print(f"{uni:<20} {'ERROR / NO DATA'}")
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
            print(f"{uni:<20} {cagr if cagr is not None else 'N/A':>7}% "
                  f"{f'{excess:+.2f}' if excess is not None else 'N/A':>7}% "
                  f"{sharpe if sharpe is not None else 'N/A':>8} "
                  f"{maxdd if maxdd is not None else 'N/A':>7}% "
                  f"{cash_pct:>7.0f}% {avg if avg is not None else 'N/A':>8}")
        print("=" * 80)
        return

    # Single exchange mode
    risk_free_rate = get_risk_free_rate(exchanges, args.risk_free_rate)
    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    run_single(cr, exchanges, universe_name, frequency, use_costs,
               risk_free_rate, args.verbose, args.output, offset_days=offset_days,
               exit_method=args.exit_method)


if __name__ == "__main__":
    main()
