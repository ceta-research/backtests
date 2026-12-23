#!/usr/bin/env python3
"""
Deleveraging Strategy Backtest

Quarterly rebalancing, equal weight, top 30 by largest year-over-year D/E reduction.
Fetches data via configurable provider, caches in DuckDB, runs locally.

Signal: D/E YoY reduction > 10%, prior D/E > 0.1, current D/E > 0.01, ROE > 8%
Portfolio: Top 30 by magnitude of deleveraging, equal weight. Cash if < 10 qualify.
Rebalancing: Quarterly (Jan/Apr/Jul/Oct), from 2000 to the latest close (METHODOLOGY.md, "Run Window");
             the published window is 2000-2025 (--end-year 2025).

Academic basis: Deleveraging as a contrarian signal for balance sheet improvement.
Companies reducing leverage signal management discipline, improved cash flows,
and reduced financial distress risk.

Usage:
    # Backtest US stocks (default)
    python3 deleveraging/backtest.py

    # Backtest Indian stocks
    python3 deleveraging/backtest.py --preset india

    # Backtest all exchanges
    python3 deleveraging/backtest.py --global --output results/exchange_comparison.json --verbose

    # Without transaction costs
    python3 deleveraging/backtest.py --no-costs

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
from data_utils import (LagRule, LAG_RULES_V2, PRIOR_FY_MIN_DAYS, PRIOR_FY_MAX_DAYS,
                        query_parquet, get_prices, RunWindow, with_partial_year, filter_returns,
                        entry_buyable, LtpExits, add_exit_method_arg, utc_epoch,
                        get_local_benchmark, get_benchmark_return, LOCAL_INDEX_BENCHMARKS,
                         remove_price_oscillations,
                        campaign_listing_condition, campaign_listing_label, isin_dedup_sql, load_isin_map,
                        DATA_CHECKS_V1, DataChecks, clean_price_cache, mark_nvdr_twins, load_cap_check,
                        load_splits, empty_cap_check, cap_used_sql, CAP_FAIL_TEST)
from metrics import (compute_metrics, format_metrics,
                     period_accounting)
from costs import tiered_cost, apply_costs
from cli_utils import (add_common_args, add_end_date_arg, resolve_exchanges, print_header,
                       get_risk_free_rate, get_mktcap_threshold, EXCHANGE_PRESETS)

# --- Signal parameters ---
DE_CHANGE_THRESHOLD = -0.10   # D/E must drop at least 10% YoY
DE_PRIOR_MIN = 0.1            # Prior D/E must be meaningful (had actual debt)
DE_CURRENT_MIN = 0.01         # Excludes zero D/E (FMP FY2012 data errors)
ROE_MIN = 0.08                # Return on equity > 8% (profitable deleveraging)
MAX_STOCKS = 30
MIN_STOCKS = 10
DEFAULT_FREQUENCY = "quarterly"
DEFAULT_REBALANCE_MONTHS = [1, 4, 7, 10]  # Jan/Apr/Jul/Oct
LAG_RULES = LAG_RULES_V2
MAX_PUBLIC_AGE_DAYS = 400  # Exclude current FY rows made public this many days ago or earlier.
BACKTEST_START = 2000         # the grid's first year
MIN_ENTRY_PRICE = 1.0         # Skip stocks with entry price < $1 (price artifact)
# No return cap: data checks dc-1 (traded bars, NVDR twins, market-cap check at the floor) clean
# the inputs, and every kept move over +100% or under -50% is listed in the results.
DATA_CHECKS = DATA_CHECKS_V1

# ASX and SAO excluded: adjClose split artifacts affect return calculation
GLOBAL_LEGS = [
    ("us",          ["NYSE", "NASDAQ", "AMEX"]),
    ("india",       ["NSE"]),
    ("japan",       ["JPX"]),
    ("uk",          ["LSE"]),
    ("germany",     ["XETRA"]),
    ("canada",      ["TSX"]),
    ("thailand",    ["SET"]),
    ("sweden",      ["STO"]),
    ("hongkong",    ["HKSE"]),
    ("china",       ["SHZ", "SHH"]),
    ("switzerland", ["SIX"]),
    ("southafrica", ["JNB"]),
    ("norway",      ["OSL"]),
    ("singapore",   ["SES"]),
    ("taiwan",      ["TAI", "TWO"]),
    ("korea",       ["KSC"]),
]


def leg_rules(exchanges, data_checks="on", full_holdings=False):
    """The leg's size floor and data checks, by the fetch's and screen_stocks' argument names: run_single and
    screen.py (through screens.run_day) build theirs here."""
    return {
        "mktcap_min": get_mktcap_threshold(exchanges),
        "dc": DataChecks(data_checks, DATA_CHECKS, full_holdings=full_holdings),
    }


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False, mktcap_min=None, dc=None, win=None, lag=None):
    """Fetch financial data and load into DuckDB.

    Populates tables:
        universe(symbol VARCHAR)
        ratios_cache(symbol, debtToEquityRatio, filing_epoch, period, avail_epoch)
        metrics_cache(symbol, returnOnEquity, marketCap, filing_epoch, period, avail_epoch)
        prices_cache(symbol, trade_epoch, adjClose, close, volume)
        cap_check (empty unless dc is on), and with dc on: splits, prices_dropped

    dc: a data_utils.DataChecks; when on, the fetch runs checks T, N and M (mktcap_min is the floor).
    win: the leg's data_utils.RunWindow; its fetch_end cuts the price windows at the run's end date.
    lag: the leg's data_utils.LagRule (LAG_RULES), which dates the FY rows (avail_epoch).
    Returns DuckDB connection or None.
    """
    lag = lag if lag is not None else LagRule(LAG_RULES)
    checks = dc is not None and dc.on
    win = win if win is not None else RunWindow.typed()
    # Campaign listing rule; sym_filter_sql carries it (the screen skips `universe`).
    listing_cond = campaign_listing_condition(exchanges)
    listing_and = f" AND {listing_cond}" if listing_cond else ""
    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        exchange_where = f"WHERE exchange IN ({ex_filter}){listing_and}"
    else:
        exchange_where = ""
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

    if exchanges:
        sym_filter_sql = f"symbol IN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({ex_filter}){listing_and})"
    else:
        sym_filter_sql = "1=1"
    # symbol -> ISIN (+ live, home-currency flags) for screen_stocks' same-security dedup, every leg.
    load_isin_map(client, con, exchanges, sym_filter_sql, verbose=verbose)
    if checks:   # check N: SET NVDR lines share their ordinary line's security key
        dc.record_twins_linked(mark_nvdr_twins(con))

    # 2-3. Financial data (need both FY D/E and quality metrics)
    queries = [
        ("ratios_cache", f"""
            SELECT symbol, debtToEquityRatio, dateEpoch as filing_epoch, period
            FROM financial_ratios
            WHERE period = 'FY'
              AND debtToEquityRatio IS NOT NULL
              AND {sym_filter_sql}
        """, "financial ratios (D/E ratio)"),
        ("metrics_cache", f"""
            SELECT symbol, returnOnEquity, marketCap,
                   dateEpoch as filing_epoch, period
            FROM key_metrics
            WHERE period = 'FY'
              AND returnOnEquity IS NOT NULL
              AND {sym_filter_sql}
        """, "key metrics (ROE, market cap)"),
    ]

    for table_name, sql, label in queries:
        print(f"  Fetching {label}...")
        count = query_parquet(client, sql, con, table_name, verbose=verbose)
        print(f"    -> {count} rows")

    lag.load(client, con, exchanges, ["ratios_cache", "metrics_cache"], sym_filter_sql, verbose=verbose)

    # Check M (the floor reads cap_used) and the splits check F flags; cap_check stays empty when off.
    if checks:
        print("  Fetching market-cap check inputs and splits...")
        dc.record_cap(load_cap_check(client, con, sym_filter_sql, mktcap_min, dc.cfg, verbose=verbose))
        load_splits(client, con, sym_filter_sql, verbose=verbose)
    else:
        empty_cap_check(con)

    # 4. Prices (only at rebalance dates + 10 day window)
    print("  Fetching prices...")
    date_conditions = []
    for d in rebalance_dates:
        end = win.fetch_end(d, 11)  # covers get_prices' [d+1, d+11] with offset_days=1
        date_conditions.append(f"(date >= '{d.isoformat()}' AND date <= '{end.isoformat()}')")
    date_filter = " OR ".join(date_conditions)

    # Include SPY + local benchmark symbols
    bench_symbols = {"'SPY'"}
    if exchanges:
        for ex in exchanges:
            sym = LOCAL_INDEX_BENCHMARKS.get(ex)
            if sym:
                bench_symbols.add(f"'{sym}'")
    bench_list = ", ".join(bench_symbols)

    price_sql = f"""
        SELECT symbol, dateEpoch as trade_epoch, adjClose, close, volume
        FROM stock_eod
        WHERE ({date_filter})
          AND (
            symbol IN ({bench_list})
            OR symbol IN (
                SELECT DISTINCT symbol FROM financial_ratios
                WHERE period = 'FY'
                  AND debtToEquityRatio IS NOT NULL
                  {f"AND {sym_filter_sql}" if sym_filter_sql != "1=1" else ""}
            )
          )
    """
    count = query_parquet(client, price_sql, con, "prices_cache",
                          verbose=verbose, limit=5000000, timeout=600,
                          memory_mb=2048, threads=1)
    con.execute("CREATE INDEX idx_prices_sym_epoch ON prices_cache(symbol, trade_epoch)")
    if checks:   # check T: closed days, zero-volume and flat lines, non-positive prices, sibling-class gaps
        dc.record_clean(clean_price_cache(con, bench_symbols, rebalance_dates, dc.cfg, siblings="cap_inputs"))
    remove_price_oscillations(con, verbose=verbose)
    print(f"    -> {count} price rows")

    return con


def _candidates_sql(cap_test, events=False):
    """The screen's candidate SELECT. Its market-cap floor reads cap_used (check M), the screen
    reports cap_used as the market cap, and the km tie-break stays on the raw cap. cap_test is the
    floor clause ("km.cap_used > ?", or CAP_FAIL_TEST for M's events, which also need km_epoch and
    raw_cap)."""
    extra = ", km.filing_epoch AS km_epoch, km.marketCap AS raw_cap" if events else ""
    return f"""
        WITH current_fy AS (
            SELECT symbol, debtToEquityRatio AS de_current, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, debtToEquityRatio DESC NULLS LAST) AS rn
            FROM ratios_cache
            WHERE avail_epoch <= ? AND avail_epoch > ?
        ),
        prior_fy AS (
            SELECT symbol, debtToEquityRatio AS de_prior, filing_epoch AS prior_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, debtToEquityRatio DESC NULLS LAST) AS rn
            FROM ratios_cache
            JOIN (SELECT symbol AS sym, filing_epoch AS curr_epoch FROM current_fy WHERE rn = 1) c ON c.sym = symbol
            WHERE filing_epoch BETWEEN curr_epoch - ? AND curr_epoch - ?
        ),
        km AS (
            SELECT m.symbol, m.returnOnEquity, m.marketCap, m.filing_epoch,
                {cap_used_sql()} AS cap_used,
                ROW_NUMBER() OVER (PARTITION BY m.symbol ORDER BY m.filing_epoch DESC, m.marketCap DESC NULLS LAST,
                    m.returnOnEquity DESC NULLS LAST) AS rn
            FROM metrics_cache m
            LEFT JOIN cap_check cc ON cc.symbol = m.symbol AND cc.filing_epoch = m.filing_epoch
            WHERE m.avail_epoch <= ?
        )
        SELECT cf.symbol, km.cap_used AS marketCap,
            (cf.de_current - pf.de_prior) / pf.de_prior AS de_change{extra}
        FROM current_fy cf
        JOIN prior_fy pf ON cf.symbol = pf.symbol AND pf.rn = 1
        JOIN km ON cf.symbol = km.symbol AND km.rn = 1
        WHERE cf.rn = 1
          AND pf.de_prior > ?
          AND cf.de_current >= ?
          AND (cf.de_current - pf.de_prior) / pf.de_prior < ?
          AND km.returnOnEquity > ?
          AND {cap_test}
    """


def screen_stocks(con, target_date, mktcap_min, offset_days=1, dc=None, figures=False):
    """Screen for deleveraging stocks.

    Finds stocks where D/E ratio dropped >10% year-over-year, company was profitable
    (ROE > 8%), and had meaningful debt to reduce (prior D/E > 0.1).
    dc (data_utils.DataChecks): when on, NVDR twins share a security (check N); it also records
    the screen's twin and market-cap events.

    Returns (symbol, market_cap) tuples in order of largest D/E reduction first.
    With figures=True each tuple also includes the fractional change in D/E.
    """
    target_epoch = utc_epoch(target_date)
    oldest_epoch = utc_epoch(target_date - timedelta(days=MAX_PUBLIC_AGE_DAYS))

    candidates = _candidates_sql("km.cap_used > ?")
    params = [target_epoch, oldest_epoch, PRIOR_FY_MAX_DAYS * 86400, PRIOR_FY_MIN_DAYS * 86400, target_epoch,
              DE_PRIOR_MIN, DE_CURRENT_MIN, DE_CHANGE_THRESHOLD, ROE_MIN, mktcap_min]
    # One row per ISIN BEFORE the top-N cut, so a collapsed twin frees its slot.
    rows = con.execute(f"""
        SELECT symbol, marketCap, de_change
        FROM ({isin_dedup_sql(candidates, target_date, offset_days, MIN_ENTRY_PRICE,
                              twin_key=dc is not None and dc.on)})
        ORDER BY de_change ASC, symbol
        LIMIT ?
    """, params + [MAX_STOCKS]).fetchall()

    if dc is not None:
        dc.twins(con, candidates, params, target_date, offset_days, MIN_ENTRY_PRICE, [row[0] for row in rows])
        dc.caps(con, _candidates_sql(CAP_FAIL_TEST, events=True), params + [mktcap_min], target_date, mktcap_min)
    return rows if figures else [row[:2] for row in rows]


def run_backtest(con, rebalance_dates, mktcap_min, use_costs=True, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", ltp=None, exit_method="drop", dc=None, win=None):
    """Run Deleveraging backtest. Returns list of period result dicts.

    dc: the leg's data_utils.DataChecks. Without one, no check runs (the "uncapped" mode); either
    way there is no return cap. win: the leg's data_utils.RunWindow (its grid made rebalance_dates):
    the partial exit is priced at the close on the end date (the caller marks the rows: RunWindow.mark)."""
    results = []
    dc = dc if dc is not None else DataChecks("uncapped", DATA_CHECKS)
    win = win if win is not None else RunWindow.typed()

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]
        x_off = win.exit_offset(exit_date, offset_days)

        portfolio = screen_stocks(con, entry_date, mktcap_min, offset_days=offset_days, dc=dc)

        bench_return = get_benchmark_return(con, benchmark_symbol, entry_date, exit_date,
                                            offset_days=offset_days, exit_offset_days=x_off)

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
                **dc.row(entry_date, screened=True, priced=False),
                "holdings": f"CASH ({len(portfolio)} passed)",
            })
            if verbose:
                print(f"    {entry_date}: {len(portfolio)} passed (< {MIN_STOCKS}), CASH")
            continue

        symbols = [s for s, _ in portfolio]
        mcaps = {s: mc for s, mc in portfolio}

        entry_prices = get_prices(con, symbols, entry_date, offset_days=offset_days)
        exit_prices = get_prices(con, symbols, exit_date, offset_days=x_off)

        symbol_data = [(sym, entry_prices.get(sym), exit_prices.get(sym), mcaps.get(sym))
                       for sym in symbols]
        # LTP fills only for periods that clear the entry-side cash guard below.
        ltp_fill = (ltp.fill(symbols, entry_prices, exit_prices, entry_date, exit_date,
                             offset_days=offset_days, min_entry_price=MIN_ENTRY_PRICE)
                    if ltp and entry_buyable(symbol_data, min_entry_price=MIN_ENTRY_PRICE) >= MIN_STOCKS else {})
        exit_ltp = {**exit_prices, **ltp_fill}

        def book(xmap, verbose=verbose, record=True):
            # symbol_data with the exit slot taken from xmap; no return cap (data checks dc-1)
            clean, skipped = filter_returns([(sym, ep, xmap.get(sym), mcap) for sym, ep, _, mcap in symbol_data],
                                             min_entry_price=MIN_ENTRY_PRICE,
                                             max_single_return=None,
                                             verbose=verbose)
            clean = dc.hand(clean, entry_date, exit_date, filled=ltp_fill, record=record)   # dc-3's hand list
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
        # name for a missing EXIT price, which is not knowable on the rebalance
        # date (this topic sets no return cap; a cap would be a second such drop).
        # Deciding cash from those is look-ahead and it flatters: a period the
        # strategy really held and really lost gets rewritten as a flat 0.0%. If
        # the book cleared the floor at entry the strategy ENTERED, so the
        # exit-side survivors are averaged below exactly as they were before this
        # guard existed. That survivor-averaging has its own known weakness; it
        # is pre-existing, logged in DATA_QUALITY_ISSUES.md, and deliberately
        # not changed here.
        buyable = entry_buyable(symbol_data, min_entry_price=MIN_ENTRY_PRICE)
        if buyable < MIN_STOCKS:
            # window bars only: T's bar events, no book to flag
            dc.prices(con, entry_date, exit_date, symbol_data, offset_days, MIN_ENTRY_PRICE, held=False,
                      exit_offset_days=x_off)
            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": bench_return,
                "stocks_held": 0,
                "screened": len(portfolio),
                "entry_buyable": buyable,
                "min_stocks": MIN_STOCKS,
                **dc.row(entry_date, screened=True, priced=True),
                "holdings": f"CASH ({buyable} buyable at entry of {len(portfolio)} screened)",
            })
            if verbose:
                print(f"    {entry_date}: only {buyable} of {len(portfolio)} screened "
                      f"names were buyable at entry (< {MIN_STOCKS}), CASH")
            continue

        port_return = sum(returns) / len(returns) if returns else 0.0
        # window bars only (never the LTP fills): T's bar events, L and F's flags
        dc.prices(con, entry_date, exit_date, symbol_data, offset_days, MIN_ENTRY_PRICE, held=True,
                  exit_offset_days=x_off)

        results.append({
            "rebalance_date": entry_date.isoformat(),
            "exit_date": exit_date.isoformat(),
            "portfolio_return": round(port_return, 6),
            "spy_return": round(bench_return, 6) if bench_return is not None else None,
            "stocks_held": len(returns),
            "screened": len(portfolio),
            "entry_buyable": buyable,
            "min_stocks": MIN_STOCKS,
            **dc.row(entry_date, screened=True, priced=True),
            "holdings": ",".join(sym for sym, _, _ in clean),
            **dc.holdings_full(con, clean, entry_prices, exit_ltp if exit_method == "ltp" else exit_prices,
                               ltp_fill if exit_method == "ltp" else {}, entry_date, exit_date, offset_days, ltp,
                               exit_offset_days=x_off),
        })
        if exit_method == "both":
            c_ltp, r_ltp = book(exit_ltp, verbose=False, record=False)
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
               risk_free_rate, verbose, output_path=None, offset_days=1, exit_method="drop",
               data_checks="on", full_holdings=False, *, win):
    """Run backtest for a single exchange set. Returns output dict or None.

    data_checks: "on" (data checks dc-1), or "uncapped" (no check and no cap: attribution only).
    full_holdings: every invested period row also lists each booked name (holdings_full).
    win: the run's data_utils.RunWindow (main builds it from --end-date or --end-year)."""
    win = win.for_leg(universe_name)
    periods_per_year = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}[frequency]
    rules = leg_rules(exchanges, data_checks, full_holdings)
    dc = rules["dc"]
    mktcap_threshold = rules["mktcap_min"]
    mktcap_label = f"{mktcap_threshold/1e9:.0f}B" if mktcap_threshold >= 1e9 else f"{mktcap_threshold/1e6:.0f}M"
    signal_desc = (f"D/E YoY < {DE_CHANGE_THRESHOLD*100:.0f}%, prior D/E > {DE_PRIOR_MIN}, "
                   f"ROE > {ROE_MIN*100:.0f}%, MCap > {mktcap_label} local, top {MAX_STOCKS}")
    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)
    exec_model = "MOC (next-day close)" if offset_days == 1 else "same-bar close"
    print_header("DELEVERAGING BACKTEST", universe_name, exchanges, signal_desc)
    print(f"  Frequency: {frequency}, Costs: {'size-tiered' if use_costs else 'none'}")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    print("=" * 65)

    # Phase 1: Fetch data
    print("\nPhase 1: Fetching data via API...")
    # Start from 2000 so we have prior-year data for 2001 rebalances
    rebalance_dates = win.grid(BACKTEST_START, frequency, months=DEFAULT_REBALANCE_MONTHS, offset_days=offset_days)
    t0 = time.time()
    lag = LagRule(LAG_RULES)
    con = fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=verbose,
                             mktcap_min=mktcap_threshold, dc=dc, win=win, lag=lag)
    if con is None:
        print("No data available. Skipping.")
        return None
    fetch_time = time.time() - t0
    print(f"\nData fetched in {fetch_time:.0f}s")

    # Phase 2: Run backtest
    print(f"\nPhase 2: Running {frequency} backtest ({rebalance_dates[0]} to {rebalance_dates[-1]})...")
    t1 = time.time()
    # prices_cache holds only [R, R+10] windows at rebalance dates, so LTP reads remote stock_eod.
    ltp = (LtpExits(cr, con, verbose=verbose, traded_only=dc.on, end_date=win.end_date, cfg=dc.cfg)
           if exit_method != "drop" else None)
    results = run_backtest(con, rebalance_dates, mktcap_threshold, use_costs=use_costs,
                           verbose=verbose, offset_days=offset_days,
                           benchmark_symbol=benchmark_symbol, ltp=ltp, win=win,
                           exit_method=exit_method, dc=dc)
    win.mark(results)
    bt_time = time.time() - t1
    print(f"Backtest completed in {bt_time:.0f}s")
    print(f"  {dc.summary()}")

    # Phase 3: Compute metrics
    valid = [r for r in results if r["portfolio_return"] is not None and r["spy_return"] is not None]
    if not valid:
        print("No valid periods. Skipping.")
        con.close()
        return None

    port_returns = [r["portfolio_return"] for r in valid]
    spy_returns = [r["spy_return"] for r in valid]

    fractions = win.fractions(valid)
    metrics = compute_metrics(port_returns, spy_returns, periods_per_year,
                              risk_free_rate=risk_free_rate, fractions=fractions)
    print(format_metrics(metrics, "Deleveraging", benchmark_name))
    ltp_block = (ltp.results_block(exit_method, valid, periods_per_year, risk_free_rate, fractions=fractions)
                 if ltp else None)
    if ltp_block:
        dc.annotate_ltp(con, ltp, ltp_block)   # F's flags on the fills, inside the ltp block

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

    annual, partial_year = win.annual(valid, periods_per_year)
    if annual:
        bench_col = benchmark_name[:9]
        print(f"\n  {'Year':<8} {'Deleverag':>10} {bench_col:>10} {'Excess':>10}")
        print("  " + "-" * 42)
        for ar in with_partial_year(annual, partial_year):
            print(f"  {ar['year']:<8} {ar['portfolio']*100:>9.1f}% {ar['benchmark']*100:>9.1f}% "
                  f"{ar['excess']*100:>+9.1f}%")

    total_time = time.time() - t0
    print(f"\n  Total time: {total_time:.0f}s (fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

    output = build_output(metrics, annual, valid, results, universe_name,
                          frequency, periods_per_year, cash_periods, avg_stocks)
    output.update({**win.fields(con, benchmark_symbol, valid, periods_per_year, partial_year, offset_days),
                   "listing_filter": campaign_listing_label(exchanges), "isin_dedup": True})
    output["data_checks"] = dc.block()   # window bars and the screen only: equal in drop, ltp and both
    output.update({"lag_rule": lag.block()})   # the screen's FY reads: equal in drop, ltp and both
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
    parser = argparse.ArgumentParser(description="Deleveraging strategy backtest")
    add_common_args(parser)
    add_end_date_arg(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--data-checks", choices=DataChecks.MODES, default="on",
                        help="Data checks dc-1 (default on). 'uncapped' turns every check off and sets no "
                             "return cap: the same-day attribution arm only, never published")
    parser.add_argument("--full-holdings", action="store_true",
                        help="Also list every booked name per invested period (holdings_full: entry and exit "
                             "bars and prices, return before costs), for review")
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute (Projects API)")
    args = parser.parse_args()

    if args.cloud:
        from cloud_runner import run_backtest_cloud
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = run_backtest_cloud("deleveraging", args_str=" ".join(cloud_args),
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

    # --global mode: loop all eligible exchange presets
    if exchanges is None and universe_name in ("Global", "GLOBAL"):
        print("=" * 65)
        print("  GLOBAL MODE: Running all exchange presets")
        print("=" * 65)

        all_results = {}
        cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
        # one end date for every leg: the latest day every leg traded, or the pin
        win = RunWindow.from_args(args, cr, {"_".join(ex): ex for _, ex in GLOBAL_LEGS})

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
                                    offset_days=offset_days, exit_method=args.exit_method,
                                    data_checks=args.data_checks, full_holdings=args.full_holdings, win=win)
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
        print(f"\n\n{'=' * 90}")
        print("EXCHANGE COMPARISON SUMMARY")
        print(f"{'=' * 90}")
        print(f"{'Exchange':<20} {'CAGR':>8} {'Excess':>8} {'Sharpe':>8} "
              f"{'MaxDD':>8} {'Cash%':>8} {'AvgStk':>8}")
        print("-" * 90)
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
            print(f"{uni:<20} {cagr if cagr is not None else 'N/A':>7}% "
                  f"{f'{excess:+.2f}' if excess is not None else 'N/A':>7}% "
                  f"{sharpe if sharpe is not None else 'N/A':>8} "
                  f"{maxdd if maxdd is not None else 'N/A':>7}% "
                  f"{cash_pct:>7.0f}% {avg if avg is not None else 'N/A':>8}")
        print("=" * 90)
        return

    # Single exchange mode
    risk_free_rate = get_risk_free_rate(exchanges, args.risk_free_rate)
    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    win = RunWindow.from_args(args, cr, {universe_name: exchanges})
    run_single(cr, exchanges, universe_name, frequency, use_costs,
               risk_free_rate, args.verbose, args.output, offset_days=offset_days,
               exit_method=args.exit_method, data_checks=args.data_checks, full_holdings=args.full_holdings,
               win=win)


if __name__ == "__main__":
    main()
