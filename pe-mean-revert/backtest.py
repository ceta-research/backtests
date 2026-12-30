#!/usr/bin/env python3
"""
P/E Mean Reversion (Sector-Relative) Backtest

Annual rebalancing, equal weight, top 30 most compressed relative to sector peers.
Fetches data via configurable provider, caches in DuckDB, runs locally.

Signal: Stock's current P/E is < 60% of its sector's median P/E (same exchange),
        with quality fundamentals intact (ROE > 8%, D/E < 2.0, P/E 3-50).
Portfolio: Top 30 by lowest (stock PE / sector median PE), equal weight.
           Cash if < 10 stocks qualify.
Rebalancing: Annual (January), 2000-2025.

Distinct from P/E Compression (reversion-05):
  - Compression uses stock's OWN 5-year average as baseline (intrinsic mean reversion)
  - This uses the SECTOR MEDIAN P/E as baseline (relative mean reversion)
  - Captures: "stock is cheap vs peers now" vs "stock is cheap vs its own history"
  - Works for companies without 5+ years of P/E history

Academic reference:
  Fama, E.F. & French, K.R. (1992). The Cross-Section of Expected Stock Returns.
  Journal of Finance, 47(2), 427-465.
  (Value premium within industries: sector-relative valuation predicts returns.)

Usage:
    # Backtest US stocks (default)
    python3 pe-mean-revert/backtest.py

    # Backtest Indian stocks
    python3 pe-mean-revert/backtest.py --preset india

    # Backtest all exchanges
    python3 pe-mean-revert/backtest.py --global --output results/exchange_comparison.json --verbose

    # Without transaction costs
    python3 pe-mean-revert/backtest.py --no-costs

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
                        entry_buyable, entry_buyable_prices, LtpExits, add_exit_method_arg,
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
PE_MIN = 3.0               # Exclude near-zero / negative earnings
PE_MAX = 50.0              # Exclude speculative stocks with extreme valuations
SECTOR_RATIO_MAX = 0.60    # Stock P/E must be < 60% of sector median (40%+ discount)
ROE_MIN = 0.08             # Return on equity > 8% (fundamental quality)
DE_MAX = 2.0               # Debt-to-equity < 2.0 (not dangerously leveraged)
MAX_STOCKS = 30            # Top 30 by sector-relative compression, equal weight
MIN_STOCKS = 10            # Hold cash if fewer qualify
SECTOR_MIN_STOCKS = 5      # Need at least 5 stocks in sector to compute meaningful median
BACKTEST_START = 2000
DEFAULT_FREQUENCY = "annual"
DEFAULT_REBALANCE_MONTHS = [1]  # January
LAG_RULES = LAG_RULES_V3_LISTED
MAX_SINGLE_RETURN = 2.0    # Cap individual stock returns at 200% (data quality guard)
MIN_ENTRY_PRICE = 1.0      # Skip stocks with entry price < $1 (price data artifact)
MAX_FILING_AGE_DAYS = 540  # Maximum age of the FY period end at rebalance

GLOBAL_LEGS = [
    ("us", ["NYSE", "NASDAQ", "AMEX"]),
    ("india", ["NSE"]),
    ("japan", ["JPX"]),
    ("uk", ["LSE"]),
    ("china", ["SHZ", "SHH"]),
    ("hongkong", ["HKSE"]),
    ("taiwan", ["TAI", "TWO"]),
    ("thailand", ["SET"]),
    ("germany", ["XETRA"]),
    ("korea", ["KSC"]),
    ("canada", ["TSX"]),
    ("sweden", ["STO"]),
    ("switzerland", ["SIX"]),
]


def leg_rules(exchanges, domicile=False):
    """The market cap floor and optional listing filter for this leg."""
    return {"mktcap_min": get_mktcap_threshold(exchanges), "domicile": domicile}


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False, domicile=False, lag=None, win=None):
    """Fetch financial data and load into DuckDB.

    Populates tables:
        profile_cache(symbol VARCHAR, sector VARCHAR, exchange VARCHAR)
        ratios_cache(symbol, priceToEarningsRatio, debtToEquityRatio, filing_epoch, period, avail_epoch)
        metrics_cache(symbol, returnOnEquity, marketCap, reportedCurrency, filing_epoch, period, avail_epoch)
        prices_cache(symbol, trade_epoch, adjClose)

    Returns DuckDB connection or None.

    A screen passes win to cut price windows at the last completed day.
    """
    lag = lag if lag is not None else LagRule(LAG_RULES)
    win = win if win is not None else RunWindow.typed()
    # Opt-in domicile filter: restrict to companies HEADQUARTERED in the
    # exchange's country, not merely listed on it. Off by default.
    dom_cond = domicile_sql_condition(exchanges) if domicile else ""
    dom_and = f" AND {dom_cond}" if dom_cond else ""
    # Campaign listing rule; sym_filter_sql carries it (sector medians included).
    listing_cond = campaign_listing_condition(exchanges)
    listing_and = f" AND {listing_cond}" if listing_cond else ""

    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        exchange_where = f"WHERE exchange IN ({ex_filter}){dom_and}{listing_and}"
        exchange_and = f"AND exchange IN ({ex_filter}){dom_and}{listing_and}"
    else:
        exchange_where = f"WHERE {dom_cond}" if dom_cond else ""
        exchange_and = dom_and
    if listing_cond:
        print(f"  Listing filter: {listing_cond}")

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='4GB'")

    # 1. Universe with sector classification
    print("  Fetching exchange membership and sectors...")
    profile_sql = f"SELECT DISTINCT symbol, exchange, sector FROM profile {exchange_where}"
    profiles = client.query(profile_sql, verbose=verbose)
    profiles = [p for p in profiles or [] if p.get("sector")]
    if not profiles:
        print("  No symbols found for these exchanges.")
        return None
    print(f"  Universe: {len(profiles)} symbols with sector data")

    sym_values = ",".join(f"('{r['symbol']}','{r['exchange']}','{r['sector'].replace(chr(39), chr(39)+chr(39))}')"
                          for r in profiles)
    con.execute("""
        CREATE TABLE profile_cache(symbol VARCHAR, exchange VARCHAR, sector VARCHAR)
    """)
    con.execute(f"INSERT INTO profile_cache VALUES {sym_values}")

    if exchanges:
        sym_filter_sql = (f"symbol IN (SELECT DISTINCT symbol FROM profile "
                          f"WHERE exchange IN ({ex_filter}){dom_and}{listing_and})")
    elif dom_cond:
        sym_filter_sql = f"symbol IN (SELECT DISTINCT symbol FROM profile WHERE {dom_cond})"
    else:
        sym_filter_sql = "1=1"
    # symbol -> ISIN (+ live, home-currency flags) for screen_stocks' same-security dedup, every leg.
    load_isin_map(client, con, exchanges, sym_filter_sql, verbose=verbose)

    # 2. Financial ratios — fetch ALL FY rows (P/E, D/E)
    # Every FY filing, in the P/E band or not: screen_stocks tests each company's LATEST one.
    queries = [
        ("ratios_cache", f"""
            SELECT symbol, priceToEarningsRatio, debtToEquityRatio,
                   dateEpoch as filing_epoch, period
            FROM financial_ratios
            WHERE period = 'FY'
              AND priceToEarningsRatio IS NOT NULL
              AND {sym_filter_sql}
        """, "financial ratios (P/E, D/E)"),
        ("metrics_cache", f"""
            SELECT symbol, returnOnEquity, marketCap, reportedCurrency, dateEpoch as filing_epoch, period
            FROM key_metrics
            WHERE period = 'FY'
              AND returnOnEquity IS NOT NULL
              AND marketCap IS NOT NULL
              AND {sym_filter_sql}
        """, "key metrics (ROE, market cap)"),
    ]

    for table_name, sql, label in queries:
        print(f"  Fetching {label}...")
        count = query_parquet(client, sql, con, table_name, verbose=verbose,
                              memory_mb=4096, threads=2)
        print(f"    -> {count} rows")
        if not count:  # every pick needs a row in each table
            con.close()
            return None
    lag.load(client, con, exchanges, [table for table, _, _ in queries], sym_filter_sql, verbose=verbose)
    load_floor_fx(client, con, exchanges, rebalance_dates, verbose=verbose)

    # 3. Prices (only at rebalance dates)
    print("  Fetching prices...")
    date_conditions = []
    for d in rebalance_dates:
        end = win.fetch_end(d, 11)  # covers get_prices' [d+1, d+11] with offset_days=1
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
    """Screen for sector-relatively cheap stocks with quality fundamentals.

    Returns list of (symbol, market_cap) tuples sorted by sector P/E ratio ascending.
    With figures=True each tuple also includes P/E, sector median P/E and their unrounded ratio.

    Logic:
    - Read each FY row from the day lag rule lr-3-listed makes it readable
    - For each symbol, take the latest available period end at most MAX_FILING_AGE_DAYS before rebalance
    - Compute the sector median P/E across all in-band stocks in that exchange/sector at this date
    - Screen for stocks where (stock P/E / sector median P/E) < SECTOR_RATIO_MAX
    - Apply quality filters: ROE > 8%, D/E < 2.0, market cap threshold
    """
    target_epoch = utc_epoch(target_date)
    earliest_epoch = utc_epoch(target_date - timedelta(days=MAX_FILING_AGE_DAYS))

    # Latest FY filing first, THEN the P/E band: testing first kept a name on its last in-band P/E.
    candidates = f"""
        WITH latest_ratios AS (
            -- Latest FY P/E per symbol available on the rebalance date
            SELECT
                r.symbol,
                r.priceToEarningsRatio AS pe,
                r.debtToEquityRatio,
                ROW_NUMBER() OVER (PARTITION BY r.symbol ORDER BY r.filing_epoch DESC,
                    r.priceToEarningsRatio DESC NULLS LAST, r.debtToEquityRatio DESC NULLS LAST) AS rn
            FROM ratios_cache r
            WHERE r.avail_epoch <= ? AND r.filing_epoch >= ?
        ),
        latest_metrics AS (
            -- Latest FY ROE and market cap per symbol available on the rebalance date
            SELECT
                symbol, returnOnEquity, marketCap, reportedCurrency,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    marketCap DESC NULLS LAST, returnOnEquity DESC NULLS LAST, reportedCurrency DESC NULLS LAST) AS rn
            FROM metrics_cache
            WHERE avail_epoch <= ? AND filing_epoch >= ?
        ),
        current_stocks AS (
            -- Join ratios, metrics, sector info; the band is tested here, so medians stay in-band only
            SELECT
                lr.symbol,
                pc.sector,
                lr.pe,
                lr.debtToEquityRatio,
                lm.returnOnEquity,
                lm.marketCap
            FROM latest_ratios lr
            JOIN latest_metrics lm ON lr.symbol = lm.symbol AND lm.rn = 1
            JOIN profile_cache pc ON lr.symbol = pc.symbol
            WHERE lr.rn = 1
              AND lr.pe BETWEEN ? AND ?
              AND lm.returnOnEquity > ?
              AND (lr.debtToEquityRatio IS NULL
                   OR (lr.debtToEquityRatio >= 0 AND lr.debtToEquityRatio < ?))
              AND isfinite(lm.marketCap) AND lm.marketCap > ? * floor_fx(lm.reportedCurrency, {target_epoch})
        ),
        sector_medians AS (
            -- Sector median P/E (requires at least SECTOR_MIN_STOCKS stocks per sector)
            SELECT
                sector,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY pe) AS median_pe,
                COUNT(*) AS n_sector_stocks
            FROM current_stocks
            GROUP BY sector
            HAVING COUNT(*) >= ?
        )
        SELECT
            cs.symbol,
            cs.marketCap,
            cs.pe,
            sm.median_pe,
            cs.pe / sm.median_pe AS pe_ratio
        FROM current_stocks cs
        JOIN sector_medians sm ON cs.sector = sm.sector
        WHERE cs.pe / sm.median_pe < ?
    """
    # One row per ISIN BEFORE the top-N cut, so a collapsed twin frees its slot (medians still count twins).
    rows = con.execute(f"""
        SELECT symbol, marketCap, pe, median_pe, pe_ratio
        FROM ({isin_dedup_sql(candidates, target_date, offset_days, MIN_ENTRY_PRICE)})
        ORDER BY pe_ratio ASC, symbol
        LIMIT ?
    """, [target_epoch, earliest_epoch,
          target_epoch, earliest_epoch,
          PE_MIN, PE_MAX,
          ROE_MIN, DE_MAX, mktcap_min,
          SECTOR_MIN_STOCKS,
          SECTOR_RATIO_MAX,
          MAX_STOCKS]).fetchall()

    return rows if figures else [row[:2] for row in rows]


def run_backtest(con, rebalance_dates, mktcap_min, use_costs=True, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", ltp=None, exit_method="drop"):
    """Run P/E mean reversion backtest. Returns list of period result dicts."""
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
               offset_days=1, domicile=False, exit_method="drop"):
    """Run one leg, using its market cap floor unless the caller supplies mktcap_threshold."""
    periods_per_year = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}[frequency]

    if mktcap_threshold is None:
        mktcap_threshold = leg_rules(exchanges)["mktcap_min"]

    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)
    exec_model = "same-day close" if offset_days == 0 else "next-day close (MOC)"

    signal_desc = (f"PE {PE_MIN}-{PE_MAX}, sector-ratio < {SECTOR_RATIO_MAX*100:.0f}% of sector median, "
                   f"ROE > {ROE_MIN*100:.0f}%, D/E < {DE_MAX}, "
                   f"MCap > {mktcap_threshold/1e9:.0f}B local, top {MAX_STOCKS}")
    print_header("P/E MEAN REVERSION (SECTOR-RELATIVE) BACKTEST", universe_name, exchanges, signal_desc)
    print(f"  Frequency: {frequency}, Costs: {'size-tiered' if use_costs else 'none'}")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    print(f"  Universe basis: {'domicile (HQ country)' if domicile else 'exchange listing'}")
    print("=" * 65)

    # Phase 1: Fetch data
    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = generate_rebalance_dates(BACKTEST_START, 2025, frequency,
                                               months=DEFAULT_REBALANCE_MONTHS)
    t0 = time.time()
    lag = LagRule(LAG_RULES)
    con = fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=verbose, domicile=domicile, lag=lag)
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
    results = run_backtest(con, rebalance_dates, mktcap_threshold, use_costs=use_costs,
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
    print(format_metrics(metrics, "P/E Mean Reversion", benchmark_name))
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
        print(f"\n  {'Year':<8} {'P/E Mean Reversion':>19} {benchmark_name:>15} {'Excess':>10}")
        print("  " + "-" * 55)
        for ar in annual:
            print(f"  {ar['year']:<8} {ar['portfolio']*100:>18.1f}% {ar['benchmark']*100:>14.1f}% "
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
    parser = argparse.ArgumentParser(description="P/E Mean Reversion (Sector-Relative) backtest")
    add_common_args(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute (Projects API)")
    parser.add_argument("--domicile-filter", action="store_true",
                        help="Restrict the universe to companies domiciled in the exchange's "
                             "country, excluding foreign secondary listings (default: off)")
    args = parser.parse_args()

    if args.cloud:
        from cloud_runner import run_backtest_cloud
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = run_backtest_cloud("pe-mean-revert", args_str=" ".join(cloud_args),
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
                                    use_costs, rfr, verbose=args.verbose, output_path=output_path,
                                    offset_days=offset_days, domicile=args.domicile_filter,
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
    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    run_single(cr, exchanges, universe_name, frequency, use_costs,
               risk_free_rate, verbose=args.verbose, output_path=args.output,
               offset_days=offset_days, domicile=args.domicile_filter,
               exit_method=args.exit_method)


if __name__ == "__main__":
    main()
