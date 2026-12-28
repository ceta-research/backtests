#!/usr/bin/env python3
"""
Low Debt Quality Backtest

Annual rebalancing (July), equal weight, all qualifying stocks.
Fetches data via configurable provider, caches in DuckDB, runs locally.

Signal: D/E < 0.5 (FY) + Piotroski F-Score >= 7 + MCap > local-currency threshold
Portfolio: All qualifying stocks, equal weight. Cash if < 10 qualify.
Rebalancing: Annual (July), 2000-2025.

Academic references:
  - Piotroski (2000) "Value Investing: The Use of Historical Financial Statement
    Information to Separate Winners from Losers", Journal of Accounting Research 38, 1-41.
  - Graham & Dodd (1934) "Security Analysis", McGraw-Hill.

Usage:
    # Backtest US stocks (default)
    python3 low-debt/backtest.py

    # Backtest Indian stocks
    python3 low-debt/backtest.py --preset india

    # Backtest all exchanges
    python3 low-debt/backtest.py --global --output results/exchange_comparison.json --verbose

    # Without transaction costs
    python3 low-debt/backtest.py --no-costs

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
from data_utils import (query_parquet, typed_if_empty, PRICES_CACHE_COLUMNS,
                        get_prices, generate_rebalance_dates, RunWindow, filter_returns,
                        entry_buyable, LtpExits, add_exit_method_arg, utc_epoch,
                        get_local_benchmark, get_benchmark_return, LOCAL_INDEX_BENCHMARKS,
                         remove_price_oscillations,
                        campaign_listing_condition, campaign_listing_label, isin_dedup_sql, load_isin_map,
                        LagRule, LAG_RULES_V3_LISTED)
from metrics import (compute_metrics, compute_annual_returns, format_metrics,
                     period_accounting)
from costs import tiered_cost, apply_costs
from cli_utils import (add_common_args, resolve_exchanges, print_header,
                       get_risk_free_rate, floor_rules, EXCHANGE_PRESETS)

# --- Signal parameters ---
DE_MAX = 0.50              # Debt/Equity < 0.5
PIOTROSKI_MIN = 7          # Piotroski F-Score >= 7 (out of 9)
MIN_STOCKS = 10            # Hold cash if fewer qualify
MAX_SINGLE_RETURN = 2.0    # Cap individual stock returns at 200% (data quality guard)
MIN_ENTRY_PRICE = 1.0      # Skip stocks with entry price < $1 (price data artifact)
MAX_FY_AGE_DAYS = 595      # A current FY row ends less than 595 days before the rebalance
PRIOR_FY_MIN_DAYS = 300    # Prior FY row: 300-430 days before the company's own current row
PRIOR_FY_MAX_DAYS = 430    # (52/53-week years and a moved year-end fit; a skipped year does not)
BACKTEST_START = 2000
DEFAULT_FREQUENCY = "annual"
DEFAULT_REBALANCE_MONTHS = [7]  # July (use FY rows readable under lag rule lr-3-listed)
LAG_RULES = LAG_RULES_V3_LISTED

GLOBAL_LEGS = [
    ("us", ["NYSE", "NASDAQ", "AMEX"]),
    ("india", ["NSE"]),
    ("japan", ["JPX"]),
    ("uk", ["LSE"]),
    ("china", ["SHZ", "SHH"]),
    ("hongkong", ["HKSE"]),
    ("korea", ["KSC"]),
    ("taiwan", ["TAI", "TWO"]),
    ("germany", ["XETRA"]),
    ("canada", ["TSX"]),
    ("thailand", ["SET"]),
    ("sweden", ["STO"]),
    ("switzerland", ["SIX"]),
    ("singapore", ["SES"]),
    ("southafrica", ["JNB"]),
    # ASX excluded: adjClose split/adjustment issues
    # SAO excluded: adjClose split/adjustment issues
]


leg_rules = floor_rules


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False, win=None, lag=None):
    """Fetch financial data and load into DuckDB.

    Populates tables:
        universe(symbol VARCHAR)
        income_cache(symbol, netIncome, grossProfit, revenue, filing_epoch, period, avail_epoch)
        balance_cache(symbol, totalAssets, totalCurrentAssets, totalCurrentLiabilities,
                      longTermDebt, totalStockholdersEquity, filing_epoch, period, avail_epoch)
        cashflow_cache(symbol, operatingCashFlow, filing_epoch, period, avail_epoch)
        ratios_cache(symbol, debtToEquityRatio, filing_epoch, period, avail_epoch)
        metrics_cache(symbol, marketCap, filing_epoch, period, avail_epoch)
        prices_cache(symbol, trade_epoch, adjClose)

    Returns DuckDB connection or None.

    A screen passes win to cut price windows at the last completed day.
    """
    lag = lag if lag is not None else LagRule(LAG_RULES)
    win = win if win is not None else RunWindow.typed()
    # Campaign listing rule; sym_filter_sql carries it (the screen skips `universe`).
    listing_cond = campaign_listing_condition(exchanges)
    listing_and = f" AND {listing_cond}" if listing_cond else ""
    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        exchange_where = f"WHERE exchange IN ({ex_filter}){listing_and}"
        sym_filter_sql = f"symbol IN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({ex_filter}){listing_and})"
    else:
        exchange_where = ""
        sym_filter_sql = "1=1"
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
    # symbol -> ISIN (+ live, home-currency flags) for screen_stocks' same-security dedup, every leg.
    load_isin_map(client, con, exchanges, sym_filter_sql, verbose=verbose)

    # 2-6: Financial data (via parquet for bulk transfer efficiency)
    queries = [
        ("income_cache", f"""
            SELECT symbol, netIncome, grossProfit, revenue,
                   dateEpoch as filing_epoch, period
            FROM income_statement
            WHERE period = 'FY'
              AND netIncome IS NOT NULL
              AND {sym_filter_sql}
        """, "income statements"),
        ("balance_cache", f"""
            SELECT symbol, totalAssets, totalCurrentAssets, totalCurrentLiabilities,
                   longTermDebt, totalStockholdersEquity,
                   dateEpoch as filing_epoch, period
            FROM balance_sheet
            WHERE period = 'FY'
              AND totalAssets IS NOT NULL
              AND totalAssets > 0
              AND {sym_filter_sql}
        """, "balance sheets"),
        ("cashflow_cache", f"""
            SELECT symbol, operatingCashFlow,
                   dateEpoch as filing_epoch, period
            FROM cash_flow_statement
            WHERE period = 'FY'
              AND operatingCashFlow IS NOT NULL
              AND {sym_filter_sql}
        """, "cash flow statements"),
        ("ratios_cache", f"""
            SELECT symbol, debtToEquityRatio,
                   dateEpoch as filing_epoch, period
            FROM financial_ratios
            WHERE period = 'FY'
              AND debtToEquityRatio IS NOT NULL
              AND {sym_filter_sql}
        """, "financial ratios (D/E)"),
        ("metrics_cache", f"""
            SELECT symbol, marketCap,
                   dateEpoch as filing_epoch, period
            FROM key_metrics
            WHERE period = 'FY'
              AND marketCap IS NOT NULL
              AND {sym_filter_sql}
        """, "key metrics (market cap)"),
    ]

    for table_name, sql, label in queries:
        print(f"  Fetching {label}...")
        count = query_parquet(client, sql, con, table_name, verbose=verbose)
        print(f"    -> {count} rows")
    lag.load(client, con, exchanges, [table for table, _, _ in queries], sym_filter_sql, verbose=verbose)

    # 7. Prices (only at rebalance dates + 1 day for MOC execution)
    print("  Fetching prices...")
    date_conditions = []
    for d in rebalance_dates:
        end = win.fetch_end(d, 12)  # +12 to cover offset_days=1 + window_days=10
        date_conditions.append(f"(date >= '{d.isoformat()}' AND date <= '{end.isoformat()}')")
    date_filter = " OR ".join(date_conditions)

    # Always fetch SPY + any local benchmark for the exchange(s)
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
                SELECT DISTINCT symbol FROM income_statement WHERE period = 'FY'
                    {f"AND {sym_filter_sql}" if sym_filter_sql != "1=1" else ""}
                INTERSECT
                SELECT DISTINCT symbol FROM balance_sheet WHERE period = 'FY'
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
    """Screen for low D/E + high Piotroski stocks.

    Computes Piotroski F-Score from two consecutive FY filings.
    D/E < 0.5 from financial_ratios FY.
    Returns list of (symbol, market_cap) tuples for all qualifying stocks.
    With figures=True each tuple also includes the F-score and D/E.
    """
    # Read each FY row from the day lag rule lr-3-listed makes it readable.
    target_epoch = utc_epoch(target_date)
    # Measure the current row's age from its period end.
    stale_cutoff_epoch = utc_epoch(target_date - timedelta(days=MAX_FY_AGE_DAYS))
    # Prior FY is measured from each company's OWN current row, not from the rebalance date:
    # a date window (410-595 days back) never matched a year-end between May 18 and Nov 13.
    prior_gap_min, prior_gap_max = PRIOR_FY_MIN_DAYS * 86400, PRIOR_FY_MAX_DAYS * 86400

    candidates = """
        WITH
        -- Most recent FY readable by the rebalance (current year)
        inc_curr AS (
            SELECT symbol, netIncome, grossProfit, revenue, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    netIncome DESC NULLS LAST, grossProfit DESC NULLS LAST, revenue DESC NULLS LAST) AS rn
            FROM income_cache
            WHERE avail_epoch <= ? AND filing_epoch > ?
        ),
        -- Prior FY (for YoY comparisons): latest filing 300-430 days before the current row
        -- No avail_epoch term: the prior FY ends at least 300 days earlier and no filing lag exceeds 180 days.
        -- Both rows share the line's first bar.
        inc_prev AS (
            SELECT symbol, netIncome, grossProfit, revenue, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    netIncome DESC NULLS LAST, grossProfit DESC NULLS LAST, revenue DESC NULLS LAST) AS rn
            FROM income_cache
            JOIN (SELECT symbol AS sym, filing_epoch AS curr_epoch FROM inc_curr WHERE rn = 1) c ON c.sym = symbol
            WHERE filing_epoch BETWEEN curr_epoch - ? AND curr_epoch - ?
        ),
        bal_curr AS (
            SELECT symbol, totalAssets, totalCurrentAssets, totalCurrentLiabilities,
                longTermDebt, totalStockholdersEquity, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    totalAssets DESC NULLS LAST, totalCurrentAssets DESC NULLS LAST,
                    totalCurrentLiabilities DESC NULLS LAST, longTermDebt DESC NULLS LAST,
                    totalStockholdersEquity DESC NULLS LAST) AS rn
            FROM balance_cache
            WHERE avail_epoch <= ? AND filing_epoch > ?
        ),
        bal_prev AS (
            SELECT symbol, totalAssets, totalCurrentAssets, totalCurrentLiabilities,
                longTermDebt, totalStockholdersEquity, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    totalAssets DESC NULLS LAST, totalCurrentAssets DESC NULLS LAST,
                    totalCurrentLiabilities DESC NULLS LAST, longTermDebt DESC NULLS LAST,
                    totalStockholdersEquity DESC NULLS LAST) AS rn
            FROM balance_cache
            JOIN (SELECT symbol AS sym, filing_epoch AS curr_epoch FROM bal_curr WHERE rn = 1) c ON c.sym = symbol
            WHERE filing_epoch BETWEEN curr_epoch - ? AND curr_epoch - ?
        ),
        cf_curr AS (
            SELECT symbol, operatingCashFlow, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, operatingCashFlow DESC NULLS LAST) AS rn
            FROM cashflow_cache
            WHERE avail_epoch <= ? AND filing_epoch > ?
        ),
        rat AS (
            SELECT symbol, debtToEquityRatio, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, debtToEquityRatio DESC NULLS LAST) AS rn
            FROM ratios_cache
            WHERE avail_epoch <= ? AND filing_epoch > ?
        ),
        met AS (
            SELECT symbol, marketCap, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, marketCap DESC NULLS LAST) AS rn
            FROM metrics_cache
            WHERE avail_epoch <= ?
        ),
        -- Compute Piotroski F-Score
        scored AS (
            SELECT
                ic.symbol,
                met.marketCap,
                rat.debtToEquityRatio,
                -- F1: Positive net income
                CASE WHEN ic.netIncome > 0 THEN 1 ELSE 0 END AS f1_ni,
                -- F2: Positive operating cash flow
                CASE WHEN cf.operatingCashFlow > 0 THEN 1 ELSE 0 END AS f2_ocf,
                -- F3: ROA improving (net income / total assets)
                CASE WHEN bc.totalAssets > 0 AND bp.totalAssets > 0
                     AND (ic.netIncome / bc.totalAssets) > (ip.netIncome / bp.totalAssets) THEN 1 ELSE 0 END AS f3_roa,
                -- F4: Accrual quality (OCF > net income = earnings backed by cash)
                CASE WHEN cf.operatingCashFlow > ic.netIncome THEN 1 ELSE 0 END AS f4_accrual,
                -- F5: Leverage decreasing (long-term debt / total assets)
                CASE WHEN bc.totalAssets > 0 AND bp.totalAssets > 0
                     AND (COALESCE(bc.longTermDebt, 0) / bc.totalAssets) <
                         (COALESCE(bp.longTermDebt, 0) / bp.totalAssets) THEN 1 ELSE 0 END AS f5_leverage,
                -- F6: Current ratio improving
                CASE WHEN bc.totalCurrentAssets > 0 AND bc.totalCurrentLiabilities > 0
                     AND bp.totalCurrentAssets > 0 AND bp.totalCurrentLiabilities > 0
                     AND (bc.totalCurrentAssets / bc.totalCurrentLiabilities) >
                         (bp.totalCurrentAssets / bp.totalCurrentLiabilities) THEN 1 ELSE 0 END AS f6_liquidity,
                -- F7: No equity dilution (shares not increased)
                CASE WHEN bc.totalStockholdersEquity >= bp.totalStockholdersEquity THEN 1 ELSE 0 END AS f7_no_dilution,
                -- F8: Asset turnover improving
                CASE WHEN ic.revenue > 0 AND ip.revenue > 0
                     AND bc.totalAssets > 0 AND bp.totalAssets > 0
                     AND (ic.revenue / bc.totalAssets) > (ip.revenue / bp.totalAssets) THEN 1 ELSE 0 END AS f8_turnover,
                -- F9: Gross margin improving
                CASE WHEN ic.grossProfit > 0 AND ip.grossProfit > 0
                     AND ic.revenue > 0 AND ip.revenue > 0
                     AND (ic.grossProfit / ic.revenue) > (ip.grossProfit / ip.revenue) THEN 1 ELSE 0 END AS f9_margin
            FROM inc_curr ic
            JOIN inc_prev ip ON ic.symbol = ip.symbol AND ip.rn = 1
            JOIN bal_curr bc ON ic.symbol = bc.symbol AND bc.rn = 1
            JOIN bal_prev bp ON ic.symbol = bp.symbol AND bp.rn = 1
            JOIN cf_curr cf ON ic.symbol = cf.symbol AND cf.rn = 1
            JOIN rat ON ic.symbol = rat.symbol AND rat.rn = 1
            JOIN met ON ic.symbol = met.symbol AND met.rn = 1
            WHERE ic.rn = 1
              AND bc.filing_epoch != bp.filing_epoch
              AND met.marketCap > ?
        )
        -- Apply D/E < 0.5 and Piotroski >= 7 filters
        SELECT symbol, marketCap,
            (f1_ni + f2_ocf + f3_roa + f4_accrual + f5_leverage + f6_liquidity
             + f7_no_dilution + f8_turnover + f9_margin) AS f_score,
            debtToEquityRatio
        FROM scored
        WHERE debtToEquityRatio >= 0
          AND debtToEquityRatio < ?
          AND (f1_ni + f2_ocf + f3_roa + f4_accrual + f5_leverage + f6_liquidity
               + f7_no_dilution + f8_turnover + f9_margin) >= ?
    """
    # One row per ISIN BEFORE the MIN_STOCKS count and the equal-weight book (no top-N cut here).
    rows = con.execute(f"""
        SELECT symbol, marketCap, f_score, debtToEquityRatio
        FROM ({isin_dedup_sql(candidates, target_date, offset_days, MIN_ENTRY_PRICE)})
        ORDER BY marketCap DESC, symbol
    """, [
        target_epoch, stale_cutoff_epoch,      # inc_curr
        prior_gap_max, prior_gap_min,          # inc_prev
        target_epoch, stale_cutoff_epoch,        # bal_curr
        prior_gap_max, prior_gap_min,            # bal_prev
        target_epoch, stale_cutoff_epoch,        # cf_curr
        target_epoch, stale_cutoff_epoch,        # rat
        target_epoch,                            # met
        mktcap_min,
        DE_MAX,
        PIOTROSKI_MIN,
    ]).fetchall()

    return rows if figures else [row[:2] for row in rows]


def run_backtest(con, rebalance_dates, mktcap_min, use_costs=True, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", ltp=None, exit_method="drop"):
    """Run Low Debt Quality backtest. Returns list of period result dicts."""
    results = []

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]

        portfolio = screen_stocks(con, entry_date, mktcap_min, offset_days=offset_days)

        spy_return = get_benchmark_return(
            con, benchmark_symbol, entry_date, exit_date, offset_days=offset_days)

        if len(portfolio) < MIN_STOCKS:
            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": spy_return,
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
                "spy_return": spy_return,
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
            "spy_return": round(spy_return, 6) if spy_return is not None else None,
            "stocks_held": len(returns),
            "screened": len(portfolio),
            "entry_buyable": buyable,
            "min_stocks": MIN_STOCKS,
            "holdings": ",".join(sym for sym, _, _ in clean[:20]),  # first 20 actually held
        })
        if exit_method == "both":
            c_ltp, r_ltp = book(exit_ltp, verbose=False)
            results[-1].update({"portfolio_return_ltp": round(sum(r_ltp) / len(r_ltp), 6) if r_ltp else 0.0,
                                "stocks_held_ltp": len(r_ltp), "ltp_filled": sum(1 for s, _, _ in c_ltp if s in ltp_fill)})

        if verbose:
            excess = ""
            if spy_return is not None:
                excess = f"  ex={((port_return - spy_return) * 100):+.1f}%"
            print(f"    {entry_date}: {len(returns)} stocks, "
                  f"port={port_return * 100:.1f}%, spy={spy_return * 100 if spy_return else 0:.1f}%{excess}")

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

    mktcap_threshold = leg_rules(exchanges)["mktcap_min"]
    mktcap_label = f"{mktcap_threshold/1e9:.0f}B" if mktcap_threshold >= 1e9 else f"{mktcap_threshold/1e6:.0f}M"
    signal_desc = (f"D/E < {DE_MAX}, Piotroski >= {PIOTROSKI_MIN}, MCap > {mktcap_label} local")
    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)
    exec_model = "same-day" if offset_days == 0 else "next-day (MOC)"
    print_header("LOW DEBT QUALITY BACKTEST", universe_name, exchanges, signal_desc)
    print(f"  Frequency: {frequency}, Costs: {'size-tiered' if use_costs else 'none'}")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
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
    # prices_cache holds only [R, R+12] windows at rebalance dates, so LTP reads remote stock_eod.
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
    print(format_metrics(metrics, "Low Debt Quality", benchmark_name))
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
        bench_col = benchmark_name[:8]
        print(f"\n  {'Year':<8} {'LowDebt':>12} {bench_col:>10} {'Excess':>10}")
        print("  " + "-" * 42)
        for ar in annual:
            print(f"  {ar['year']:<8} {ar['portfolio']*100:>11.1f}% {ar['benchmark']*100:>9.1f}% "
                  f"{ar['excess']*100:>+9.1f}%")

    total_time = time.time() - t0
    print(f"\n  Total time: {total_time:.0f}s (fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

    output = build_output(metrics, annual, valid, results, universe_name,
                          frequency, periods_per_year, cash_periods, avg_stocks)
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
    parser = argparse.ArgumentParser(description="Low Debt Quality backtest")
    add_common_args(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute (Projects API)")
    args = parser.parse_args()

    if args.cloud:
        from cloud_runner import run_backtest_cloud
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = run_backtest_cloud("low-debt", args_str=" ".join(cloud_args),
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
        print(f"{'Exchange':<20} {'CAGR':>8} {'Excess':>8} {'Sharpe':>8} {'MaxDD':>8} {'Cash%':>8} {'AvgStk':>8}")
        print("-" * 80)
        for uni, r in sorted(all_results.items(), key=lambda x: (x[1].get("portfolio") or {}).get("cagr") or -999, reverse=True):
            if "error" in r or not r.get("portfolio"):
                print(f"{uni:<20} {'ERROR / NO DATA':<20}")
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
