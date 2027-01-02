#!/usr/bin/env python3
"""
Price-to-Sales (P/S) Value Backtest

Quarterly rebalancing, equal weight, top 30 by lowest P/S.
Fetches data via configurable provider, caches in DuckDB, runs locally.

Signal: P/S 0-1.0, Gross Margin > 20%, Operating Margin > 5%,
        ROE > 10%, Market Cap > local currency threshold
The screen reads each FY row from the day lag rule lr-3-listed makes it readable.
Portfolio: Top 30 by lowest P/S, equal weight. Cash if < 10 qualify.
Rebalancing: Quarterly (Jan/Apr/Jul/Oct), 2000-2025.

Academic reference:
  Barbee, W., Mukherji, S. & Raines, G. (1996). "Do Sales-Price and Debt-Equity
  Explain Stock Returns Better than Book-Market and Firm Size?" Financial Analysts
  Journal, 52(2), 56-60.
  Fisher, K. (1984). "Super Stocks." Dow Jones-Irwin.
  Gray, W. & Vogel, J. (2012). "Analyzing Valuation Measures: A Performance
  Horse-Race over the Past 40 Years." Journal of Portfolio Management, 39(1), 112-121.

Usage:
    # Backtest US stocks (default)
    python3 price-to-sales/backtest.py

    # Backtest Indian stocks
    python3 price-to-sales/backtest.py --preset india

    # Backtest all exchanges
    python3 price-to-sales/backtest.py --global --output results/exchange_comparison.json --verbose

    # Without transaction costs
    python3 price-to-sales/backtest.py --no-costs

See README.md for strategy details.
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
                        entry_buyable, LtpExits, add_exit_method_arg,
                        get_local_benchmark, get_benchmark_return, LOCAL_INDEX_BENCHMARKS,
                        record_benchmark,
                         remove_price_oscillations, domicile_sql_condition, utc_epoch,
                        campaign_listing_condition, campaign_listing_label, isin_dedup_sql, load_isin_map,
                        LagRule, LAG_RULES_V3_LISTED)
from metrics import (compute_metrics, compute_annual_returns, format_metrics,
                     period_accounting)
from costs import tiered_cost, apply_costs
from cli_utils import (add_common_args, resolve_exchanges, print_header,
                       get_risk_free_rate, get_mktcap_threshold)

# --- Signal parameters ---
PS_MAX = 1.0               # P/S < 1.0 (revenue is cheap relative to price)
PS_MIN = 0.0               # Must be positive
GROSS_MARGIN_MIN = 0.20    # Gross margin > 20% (not a margin-destroying business)
OP_MARGIN_MIN = 0.05       # Operating margin > 5% (operationally profitable)
ROE_MIN = 0.10             # Return on equity > 10% (quality filter)
MAX_STOCKS = 30            # Top 30 by P/S, equal weight
MIN_STOCKS = 10            # Hold cash if fewer qualify
BACKTEST_START = 2000
DEFAULT_FREQUENCY = "quarterly"
DEFAULT_REBALANCE_MONTHS = [1, 4, 7, 10]  # Jan/Apr/Jul/Oct
LAG_RULES = LAG_RULES_V3_LISTED
MAX_SINGLE_RETURN = 2.0    # Cap individual stock returns at 200% (data quality guard)
MIN_ENTRY_PRICE = 1.0      # Skip stocks with entry price < $1 (price data artifact)
MAX_FILING_AGE_DAYS = 540  # a company whose latest FY filing is older drops out (as in graham-net-net)

GLOBAL_LEGS = [
    ("us", ["NYSE", "NASDAQ", "AMEX"]),
    ("india", ["NSE"]),
    ("china", ["SHZ", "SHH"]),
    ("hongkong", ["HKSE"]),
    ("taiwan", ["TAI"]),
    ("thailand", ["SET"]),
    ("germany", ["XETRA"]),
    ("korea", ["KSC"]),
    ("canada", ["TSX"]),
    ("sweden", ["STO"]),
    ("switzerland", ["SIX"]),
    ("southafrica", ["JNB"]),
    ("norway", ["OSL"]),
    ("singapore", ["SES"]),
    ("brazil", ["SAO"]),
    ("malaysia", ["KLS"]),
    ("japan", ["JPX"]),
    ("uk", ["LSE"]),
]


def leg_rules(exchanges, domicile=False, exclude_funds=False):
    """The market cap floor and optional listing filters for this leg."""
    return {"mktcap_min": get_mktcap_threshold(exchanges), "domicile": domicile, "exclude_funds": exclude_funds}


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False, domicile=False,
                       exclude_funds=False, win=None, lag=None):
    """Fetch financial data and load into DuckDB.

    Populates tables:
        universe(symbol VARCHAR)
        metrics_cache(symbol, returnOnEquity, marketCap, reportedCurrency, filing_epoch, period, avail_epoch)
        ratios_cache(symbol, priceToSalesRatio, grossProfitMargin,
                     operatingProfitMargin, filing_epoch, period, avail_epoch)
        prices_cache(symbol, trade_epoch, adjClose)

    Returns DuckDB connection or None.

    A screen passes win to cut price windows at the last completed day.
    """
    lag = lag if lag is not None else LagRule(LAG_RULES)
    win = win if win is not None else RunWindow.typed()
    # EXPERIMENTAL, opt-in via --domicile-filter, default OFF. Restricts the
    # universe to companies domiciled in the exchange's home country, stripping
    # foreign secondary listings. No published result uses it. See
    # DATA_QUALITY_ISSUES.md and data_utils.EXCHANGE_COUNTRY.
    # Campaign listing rule; sym_filter_sql carries it (the screen skips `universe`).
    listing_cond = campaign_listing_condition(exchanges)
    conds = []
    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        conds.append(f"exchange IN ({ex_filter})")
        if listing_cond:
            conds.append(listing_cond)
        if domicile:
            dom = domicile_sql_condition(exchanges)
            if dom:
                conds.append(dom)
    # Diagnostic, opt-in via --exclude-funds, default OFF (as in revenue-accel). No published result uses it.
    if exclude_funds:
        conds.append("isFund = false AND isEtf = false")
    exchange_where = ("WHERE " + " AND ".join(conds)) if conds else ""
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
    print(f"  Universe: {len(profiles)} symbols")

    sym_values = ",".join(f"('{r['symbol']}')" for r in profiles)
    con.execute(f"CREATE TABLE universe(symbol VARCHAR); INSERT INTO universe VALUES {sym_values}")

    if conds:
        sym_filter_sql = f"symbol IN (SELECT DISTINCT symbol FROM profile {exchange_where})"
    else:
        sym_filter_sql = "1=1"
    # symbol -> ISIN (+ live, home-currency flags) for screen_stocks' same-security dedup, every leg.
    load_isin_map(client, con, exchanges, sym_filter_sql, verbose=verbose)

    # 2. Key metrics (ROE, market cap) — from key_metrics table
    # Every FY filing, passing or not: screen_stocks tests each company's LATEST one.
    queries = [
        ("metrics_cache", f"""
            SELECT symbol, returnOnEquity, marketCap, reportedCurrency, dateEpoch as filing_epoch, period
            FROM key_metrics
            WHERE period = 'FY'
              AND returnOnEquity IS NOT NULL
              AND marketCap IS NOT NULL
              AND {sym_filter_sql}
        """, "key metrics (ROE, market cap)"),
        # 3. Financial ratios (P/S, gross margin, op margin) — from financial_ratios table
        ("ratios_cache", f"""
            SELECT symbol, priceToSalesRatio, grossProfitMargin, operatingProfitMargin,
                   dateEpoch as filing_epoch, period
            FROM financial_ratios
            WHERE period = 'FY'
              AND priceToSalesRatio IS NOT NULL
              AND {sym_filter_sql}
        """, "financial ratios (P/S, gross margin, op margin)"),
    ]

    for table_name, sql, label in queries:
        print(f"  Fetching {label}...")
        count = query_parquet(client, sql, con, table_name, verbose=verbose,
                              memory_mb=4096, threads=2)
        print(f"    -> {count} rows")
    lag.load(client, con, exchanges, [table for table, _, _ in queries], sym_filter_sql, verbose=verbose)
    load_floor_fx(client, con, exchanges, rebalance_dates, verbose=verbose)

    # 4. Prices (only at rebalance dates)
    print("  Fetching prices...")
    date_conditions = []
    for d in rebalance_dates:
        end = win.fetch_end(d, 11)  # covers get_prices' [d+1, d+11] with offset_days=1
        date_conditions.append(f"(date >= '{d.isoformat()}' AND date <= '{end.isoformat()}')")
    date_filter = " OR ".join(date_conditions)

    # Build benchmark symbol list (SPY + local index if applicable)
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
                SELECT DISTINCT symbol FROM financial_ratios WHERE period = 'FY'
                    {f"AND {sym_filter_sql}" if sym_filter_sql != "1=1" else ""}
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
    """Screen for low P/S stocks with quality filters.

    Returns list of (symbol, market_cap) tuples sorted by P/S ascending.
    Reads each FY row from the day lag rule lr-3-listed makes it readable.
    With figures=True each tuple also includes the P/S ratio.
    """
    target_epoch = utc_epoch(target_date)
    earliest_epoch = utc_epoch(target_date - timedelta(days=MAX_FILING_AGE_DAYS))

    # Latest FY filing first, THEN the six tests: testing first kept a name on its last passing filing.
    candidates = f"""
        WITH m AS (
            SELECT symbol, returnOnEquity, marketCap, reportedCurrency, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    marketCap DESC NULLS LAST, returnOnEquity DESC NULLS LAST, reportedCurrency DESC NULLS LAST) AS rn
            FROM metrics_cache WHERE avail_epoch <= ? AND filing_epoch >= ?
        ),
        r AS (
            SELECT symbol, priceToSalesRatio, grossProfitMargin, operatingProfitMargin,
                   filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    priceToSalesRatio DESC NULLS LAST, grossProfitMargin DESC NULLS LAST,
                    operatingProfitMargin DESC NULLS LAST) AS rn
            FROM ratios_cache WHERE avail_epoch <= ? AND filing_epoch >= ?
        )
        SELECT m.symbol, m.marketCap, r.priceToSalesRatio
        FROM m
        JOIN r ON m.symbol = r.symbol AND r.rn = 1
        WHERE m.rn = 1
          AND r.priceToSalesRatio > ?
          AND r.priceToSalesRatio < ?
          AND r.grossProfitMargin > ?
          AND r.operatingProfitMargin > ?
          AND m.returnOnEquity > ?
          AND isfinite(m.marketCap) AND m.marketCap > ? * floor_fx(m.reportedCurrency, {target_epoch})
    """
    # One row per ISIN BEFORE the top-N cut, so a collapsed twin frees its slot.
    rows = con.execute(f"""
        SELECT symbol, marketCap, priceToSalesRatio
        FROM ({isin_dedup_sql(candidates, target_date, offset_days, MIN_ENTRY_PRICE)})
        ORDER BY priceToSalesRatio ASC, symbol
        LIMIT ?
    """, [target_epoch, earliest_epoch, target_epoch, earliest_epoch,
          PS_MIN, PS_MAX, GROSS_MARGIN_MIN, OP_MARGIN_MIN, ROE_MIN, mktcap_min,
          MAX_STOCKS]).fetchall()

    return rows if figures else [row[:2] for row in rows]


def run_backtest(con, rebalance_dates, mktcap_min, use_costs=True, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", ltp=None, exit_method="drop"):
    """Run P/S backtest. Returns list of period result dicts."""
    results = []

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]

        portfolio = screen_stocks(con, entry_date, mktcap_min, offset_days=offset_days)

        bench_return = get_benchmark_return(con, benchmark_symbol, entry_date, exit_date,
                                            offset_days=offset_days)

        if len(portfolio) < MIN_STOCKS:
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

        symbol_data = [(sym, entry_prices.get(sym), exit_prices.get(sym), mcaps.get(sym))
                       for sym in symbols]
        # LTP fills only for periods that clear the entry-side cash guard below.
        ltp_fill = (ltp.fill(symbols, entry_prices, exit_prices, entry_date, exit_date,
                             offset_days=offset_days, min_entry_price=MIN_ENTRY_PRICE)
                    if ltp and entry_buyable(symbol_data, min_entry_price=MIN_ENTRY_PRICE) >= MIN_STOCKS else {})
        exit_ltp = {**exit_prices, **ltp_fill}

        def book(xmap, verbose=verbose):
            # symbol_data with the exit slot taken from xmap
            clean, skipped = filter_returns([(sym, ep, xmap.get(sym), mcap) for sym, ep, _, mcap in symbol_data],
                                            min_entry_price=MIN_ENTRY_PRICE,
                                            max_single_return=MAX_SINGLE_RETURN,
                                            verbose=verbose)
            returns = []
            for sym, raw_ret, mcap in clean:
                if use_costs:
                    cost = tiered_cost(mcap)
                    net_ret = apply_costs(raw_ret, cost)
                else:
                    net_ret = raw_ret
                returns.append(net_ret)
            return clean, returns

        clean, returns = book(exit_ltp if exit_method == "ltp" else exit_prices)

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

        port_return = sum(returns) / len(returns) if returns else 0.0

        results.append({
            "rebalance_date": entry_date.isoformat(),
            "exit_date": exit_date.isoformat(),
            "portfolio_return": round(port_return, 6),
            "spy_return": round(bench_return, 6) if bench_return is not None else None,
            "stocks_held": len(returns),
            "screened": len(portfolio),
            "entry_buyable": buyable,
            "min_stocks": MIN_STOCKS,
            "holdings": ",".join(sym for sym, _, _ in clean[:10]) + ("..." if len(clean) > 10 else ""),
        })
        if exit_method == "both":
            c_ltp, r_ltp = book(exit_ltp, verbose=False)
            results[-1].update({"portfolio_return_ltp": round(sum(r_ltp) / len(r_ltp), 6) if r_ltp else 0.0,
                                "stocks_held_ltp": len(r_ltp), "ltp_filled": sum(1 for s, _, _ in c_ltp if s in ltp_fill)})

        if verbose:
            excess = ""
            if bench_return is not None:
                excess = f"  ex={((port_return - bench_return) * 100):+.1f}%"
            print(f"    {entry_date}: {len(returns)} stocks, "
                  f"port={port_return * 100:.1f}%, bench={bench_return * 100 if bench_return else 0:.1f}%{excess}")

    return results


def build_output(metrics, annual, valid, results, universe_name, frequency, periods_per_year,
                 cash_periods, avg_stocks):
    """Build JSON output in standard format."""
    p = metrics["portfolio"]
    b = metrics["benchmark"]
    c = metrics["comparison"]

    def pct(v):
        return round(v * 100, 2) if v is not None else None

    def rnd(v, d=3):
        return round(v, d) if v is not None else None

    def fmt(s):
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
        "portfolio": fmt(p),
        "spy": fmt(b),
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
               risk_free_rate, mktcap_threshold=None, verbose=False, output_path=None,
               offset_days=1, benchmark_symbol="SPY", benchmark_name="S&P 500",
               domicile=False, exclude_funds=False, exit_method="drop"):
    """Run one leg, using its market cap floor unless the caller supplies mktcap_threshold."""
    periods_per_year = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}[frequency]
    if mktcap_threshold is None:
        mktcap_threshold = leg_rules(exchanges)["mktcap_min"]

    signal_desc = (f"P/S {PS_MIN}-{PS_MAX}, GrossMargin > {GROSS_MARGIN_MIN*100:.0f}%, "
                   f"OpMargin > {OP_MARGIN_MIN*100:.0f}%, ROE > {ROE_MIN*100:.0f}%, "
                   f"MCap > {mktcap_threshold/1e9:.0f}B local, top {MAX_STOCKS}")
    print_header("PRICE-TO-SALES BACKTEST", universe_name, exchanges, signal_desc)
    exec_model = "same-bar (close)" if offset_days == 0 else "next-bar (MOC)"
    print(f"  Frequency: {frequency}, Costs: {'size-tiered' if use_costs else 'none'}")
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    if exclude_funds:
        print("  Universe guard: closed-end funds and ETFs excluded (isFund/isEtf)")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    print("=" * 65)

    # Phase 1: Fetch data
    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = generate_rebalance_dates(BACKTEST_START, 2025, frequency,
                                               months=DEFAULT_REBALANCE_MONTHS)
    t0 = time.time()
    lag = LagRule(LAG_RULES)
    con = fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=verbose,
                             domicile=domicile, exclude_funds=exclude_funds, lag=lag)
    if con is None:
        print("No data available. Skipping.")
        return None
    fetch_time = time.time() - t0
    print(f"\nData fetched in {fetch_time:.0f}s")

    # Phase 2: Run backtest
    print(f"\nPhase 2: Running {frequency} backtest (2000-2025)...")
    t1 = time.time()
    # prices_cache holds rebalance-date windows only, so LTP reads remote stock_eod.
    ltp = LtpExits(cr, con, verbose=verbose) if exit_method != "drop" else None
    results = run_backtest(con, rebalance_dates, mktcap_threshold, use_costs=use_costs, verbose=verbose,
                           offset_days=offset_days, benchmark_symbol=benchmark_symbol,
                           ltp=ltp, exit_method=exit_method)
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
    print(format_metrics(metrics, "Price-to-Sales", benchmark_name))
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
        bench_label = benchmark_name[:8] if len(benchmark_name) > 8 else benchmark_name
        print(f"\n  {'Year':<8} {'P/S':>12} {bench_label:>10} {'Excess':>10}")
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
    parser = argparse.ArgumentParser(description="Price-to-Sales value backtest")
    add_common_args(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute (Projects API)")
    parser.add_argument("--domicile-filter", action="store_true",
                        help="EXPERIMENTAL: restrict the universe to companies domiciled "
                             "in the exchange's home country, removing foreign secondary "
                             "listings. Default OFF; no published result uses it.")
    parser.add_argument("--exclude-funds", action="store_true",
                        help="Exclude closed-end funds and ETFs from the universe "
                             "(diagnostic: their investment income is reported as revenue)")
    args = parser.parse_args()

    if args.cloud:
        from cloud_runner import run_backtest_cloud
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = run_backtest_cloud("price-to-sales", args_str=" ".join(cloud_args),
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

            bench_sym, bench_name = get_local_benchmark(preset_exchanges)
            try:
                result = run_single(cr, preset_exchanges, uni_name, frequency,
                                    use_costs, rfr, verbose=args.verbose, output_path=output_path,
                                    offset_days=offset_days,
                                    benchmark_symbol=bench_sym, benchmark_name=bench_name,
                                    exclude_funds=args.exclude_funds,
                                    exit_method=args.exit_method)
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
        print(f"{'Exchange':<20} {'CAGR':>8} {'Excess':>8} {'Sharpe':>8} "
              f"{'MaxDD':>8} {'Cash%':>8} {'AvgStk':>8}")
        print("-" * 80)
        for uni, r in sorted(all_results.items(),
                              key=lambda x: (x[1].get("portfolio") or {}).get("cagr") or -999,
                              reverse=True):
            if "error" in r or not r.get("portfolio"):
                print(f"{uni:<20} {'ERROR / NO DATA':>40}")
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
    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)
    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    run_single(cr, exchanges, universe_name, frequency, use_costs,
               risk_free_rate, verbose=args.verbose, output_path=args.output,
               offset_days=offset_days, benchmark_symbol=benchmark_symbol,
               benchmark_name=benchmark_name,
               domicile=getattr(args, "domicile_filter", False),
               exclude_funds=args.exclude_funds,
               exit_method=args.exit_method)


if __name__ == "__main__":
    main()
