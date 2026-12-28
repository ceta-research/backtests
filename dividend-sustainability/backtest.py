#!/usr/bin/env python3
"""
Dividend Sustainability Score Backtest

Annual rebalancing (July), equal weight, top 30 by 5-component sustainability score.
Fetches data via API, caches in DuckDB, runs locally.

Signal: 5-component composite score (0-10):
  - Payout ratio: <50%=2, 50-80%=1, >80%=0
  - Debt/Equity: <0.5=2, 0.5-1.5=1, >1.5=0
  - FCF Coverage (FCF/|dividendsPaid|): >2x=2, 1-2x=1, <1x=0
  - ROE: >15%=2, 8-15%=1, <8%=0
  - Piotroski F-Score: >=7=2, 5-6=1, <5=0 (computed from historical statements)

Portfolio: Top 30 by score DESC (yield tiebreak), score >= 7, yield > 2%.
           Cash if < 10 qualify.
Rebalancing: Annual (July), 2000-2025.

Academic references:
  DeAngelo, DeAngelo & Skinner (1992) "Dividends and Losses"
  Piotroski (2000) "Value Investing: Historical Financial Statement Information"
  Benartzi, Michaely & Thaler (1997) "Do Changes in Dividends Signal the Future or the Past?"

Usage:
    python3 dividend-sustainability/backtest.py
    python3 dividend-sustainability/backtest.py --preset india
    python3 dividend-sustainability/backtest.py --global --output results/exchange_comparison.json --verbose
    python3 dividend-sustainability/backtest.py --no-costs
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
                        entry_buyable, entry_buyable_prices, LtpExits, add_exit_method_arg,
                        get_local_benchmark, get_benchmark_return, LOCAL_INDEX_BENCHMARKS,
                         remove_price_oscillations, utc_epoch,
                        campaign_listing_condition, campaign_listing_label, isin_dedup_sql, load_isin_map,
                        LagRule, LAG_RULES_V3_LISTED, prior_fy_sql, prior_year_guard, record_unpaired)
from metrics import (compute_metrics, compute_annual_returns, format_metrics,
                     period_accounting)
from costs import tiered_cost, apply_costs
from cli_utils import (add_common_args, resolve_exchanges, print_header,
                       get_risk_free_rate, floor_rules, EXCHANGE_PRESETS)

# --- Signal parameters ---
YIELD_MIN = 0.02           # Minimum dividend yield (2%)
MIN_SCORE = 7              # Minimum sustainability score for portfolio inclusion
MAX_PUBLIC_AGE_DAYS = 400  # Piotroski's current FY row became public in the 400 days to the rebalance
MAX_STOCKS = 30
MIN_STOCKS = 10
BACKTEST_START = 2000
DEFAULT_FREQUENCY = "annual"
DEFAULT_REBALANCE_MONTHS = [7]  # July
LAG_RULES = LAG_RULES_V3_LISTED
MAX_SINGLE_RETURN = 2.0    # Cap individual stock returns at 200%
MIN_ENTRY_PRICE = 1.0      # Skip penny stocks

GLOBAL_LEGS = [
    ("us", ["NYSE", "NASDAQ", "AMEX"]),
    ("uk", ["LSE"]),
    ("japan", ["JPX"]),
    ("germany", ["XETRA"]),
    ("canada", ["TSX"]),
    ("india", ["NSE"]),
    ("sweden", ["STO"]),
    ("china", ["SHZ", "SHH"]),
    ("hongkong", ["HKSE"]),
    ("switzerland", ["SIX"]),
    ("australia", ["ASX"]),
    ("korea", ["KSC"]),
    ("taiwan", ["TAI"]),
    ("france", ["PAR"]),
    ("southafrica", ["JNB"]),
]


leg_rules = floor_rules


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False, win=None, lag=None):
    """Fetch financial statements, ratios, and price data into DuckDB.

    The five FY tables also include public_epoch.
      - financial_ratios: payout, D/E, yield, avail_epoch
      - cash_flow_statement: FCF, dividends paid, operating cash flow, avail_epoch
      - key_metrics: ROE, market cap, avail_epoch
      - income_statement: net income, gross profit, revenue, reportedCurrency, avail_epoch (for Piotroski)
      - balance_sheet: assets, liabilities, equity, reportedCurrency, avail_epoch (for Piotroski)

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

    # 2-6: Financial data (all FY period)
    queries = [
        ("ratios_cache", f"""
            SELECT symbol, dividendPayoutRatio, debtToEquityRatio, dividendYield,
                   dateEpoch as filing_epoch, period
            FROM financial_ratios
            WHERE period = 'FY'
              AND dividendYield IS NOT NULL
              AND {sym_filter_sql}
        """, "financial ratios (payout, D/E, yield)"),
        ("cashflow_cache", f"""
            SELECT symbol, freeCashFlow, commonDividendsPaid, operatingCashFlow,
                   dateEpoch as filing_epoch, period
            FROM cash_flow_statement
            WHERE period = 'FY'
              AND {sym_filter_sql}
        """, "cash flow statements (FCF, dividends, OCF)"),
        ("metrics_cache", f"""
            SELECT symbol, returnOnEquity, marketCap,
                   dateEpoch as filing_epoch, period
            FROM key_metrics
            WHERE period = 'FY'
              AND marketCap IS NOT NULL
              AND {sym_filter_sql}
        """, "key metrics (ROE, market cap)"),
        ("income_cache", f"""
            SELECT symbol, netIncome, grossProfit, revenue, reportedCurrency,
                   dateEpoch as filing_epoch, period
            FROM income_statement
            WHERE period = 'FY' AND {sym_filter_sql}
        """, "income statements (for Piotroski)"),
        ("balance_cache", f"""
            SELECT symbol, totalAssets, totalCurrentAssets, totalCurrentLiabilities,
                   longTermDebt, totalStockholdersEquity, reportedCurrency,
                   dateEpoch as filing_epoch, period
            FROM balance_sheet
            WHERE period = 'FY' AND {sym_filter_sql}
        """, "balance sheets (for Piotroski)"),
    ]

    for table_name, sql, label in queries:
        print(f"  Fetching {label}...")
        count = query_parquet(client, sql, con, table_name, verbose=verbose)
        print(f"    -> {count} rows")
    lag.load(client, con, exchanges, [table for table, _, _ in queries], sym_filter_sql, verbose=verbose)

    # 7. Prices (at rebalance dates)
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
                SELECT DISTINCT symbol FROM cash_flow_statement
                WHERE period = 'FY' AND commonDividendsPaid < 0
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


def screen_stocks(con, target_date, mktcap_min, offset_days=1, figures=False, guard=None):
    """Screen for high-sustainability dividend stocks.

    Read listed FY rows under lr-3-listed.
    Computes 5-component sustainability score:
    1. Payout ratio (<50%=2, 50-80%=1, >80%=0)
    2. Debt/Equity (<0.5=2, 0.5-1.5=1, >1.5=0)
    3. FCF Coverage (>2x=2, 1-2x=1, <1x=0)
    4. ROE (>15%=2, 8-15%=1, <8%=0)
    5. Piotroski F-Score (>=7=2, 5-6=1, <5=0) -- computed from historical statements

    A missing income or balance pair gives zero Piotroski points.
    Filters: score >= MIN_SCORE, yield > YIELD_MIN, mktcap > mktcap_min
    Returns list of (symbol, market_cap, score) sorted by score DESC, yield DESC.
    With figures=True each tuple also includes the dividend yield.
    """
    target_epoch = utc_epoch(target_date)
    fresh_since_epoch = utc_epoch(target_date - timedelta(days=MAX_PUBLIC_AGE_DAYS))

    income = "SELECT symbol, filing_epoch AS curr_epoch, reportedCurrency AS curr_ccy FROM inc_curr WHERE rn = 1"
    balance = "SELECT symbol, filing_epoch AS curr_epoch, reportedCurrency AS curr_ccy FROM bal_curr WHERE rn = 1"
    income_order = "netIncome DESC NULLS LAST, grossProfit DESC NULLS LAST, revenue DESC NULLS LAST"
    balance_order = ("totalAssets DESC NULLS LAST, totalCurrentAssets DESC NULLS LAST, "
                     "totalCurrentLiabilities DESC NULLS LAST, longTermDebt DESC NULLS LAST, "
                     "totalStockholdersEquity DESC NULLS LAST")
    inputs = f"""
        WITH
        -- Latest public financial ratios
        fr AS (
            SELECT symbol, dividendPayoutRatio, debtToEquityRatio, dividendYield, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    dividendPayoutRatio DESC NULLS LAST, debtToEquityRatio DESC NULLS LAST,
                    dividendYield DESC NULLS LAST) AS rn
            FROM ratios_cache WHERE avail_epoch <= ?
        ),
        -- Latest public cash flow (for FCF coverage component)
        cf AS (
            SELECT symbol, freeCashFlow, commonDividendsPaid, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    freeCashFlow DESC NULLS LAST, commonDividendsPaid DESC NULLS LAST) AS rn
            FROM cashflow_cache WHERE avail_epoch <= ?
        ),
        -- Current-year cash flow (for Piotroski OCF signals)
        cf_curr AS (
            SELECT symbol, operatingCashFlow, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, operatingCashFlow DESC NULLS LAST) AS rn
            FROM cashflow_cache WHERE avail_epoch <= ? AND public_epoch > ?
        ),
        -- Latest public key metrics
        km AS (
            SELECT symbol, returnOnEquity, marketCap, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    marketCap DESC NULLS LAST, returnOnEquity DESC NULLS LAST) AS rn
            FROM metrics_cache WHERE avail_epoch <= ?
        ),
        -- Current-year income (for Piotroski)
        inc_curr AS (
            SELECT symbol, netIncome, grossProfit, revenue, filing_epoch, reportedCurrency,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    {income_order}, reportedCurrency DESC NULLS LAST) AS rn
            FROM income_cache WHERE avail_epoch <= ? AND public_epoch > ?
        ),
        inc_prev AS ({prior_fy_sql("income_cache", income, ("netIncome", "grossProfit", "revenue"), income_order)}),
        bal_curr AS (
            SELECT symbol, totalAssets, totalCurrentAssets, totalCurrentLiabilities,
                longTermDebt, totalStockholdersEquity, filing_epoch, reportedCurrency,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    {balance_order}, reportedCurrency DESC NULLS LAST) AS rn
            FROM balance_cache WHERE avail_epoch <= ? AND public_epoch > ?
        ),
        bal_prev AS ({prior_fy_sql("balance_cache", balance,
                                   ("totalAssets", "totalCurrentAssets", "totalCurrentLiabilities",
                                    "longTermDebt", "totalStockholdersEquity"), balance_order)}),
        eligible AS (
            SELECT fr.symbol, fr.dividendPayoutRatio, fr.debtToEquityRatio, fr.dividendYield,
                cf.freeCashFlow, cf.commonDividendsPaid, km.returnOnEquity, km.marketCap
            FROM fr
            JOIN cf ON fr.symbol = cf.symbol AND cf.rn = 1
            JOIN km ON fr.symbol = km.symbol AND km.rn = 1
            WHERE fr.rn = 1
              AND fr.dividendPayoutRatio > 0
              AND cf.commonDividendsPaid < 0
              AND fr.dividendYield > ?
              AND km.marketCap > ?
        )
    """
    params = [target_epoch,                     # fr
              target_epoch,                     # cf
              target_epoch, fresh_since_epoch,  # cf_curr
              target_epoch,                     # km
              target_epoch, fresh_since_epoch,  # inc_curr
              target_epoch, fresh_since_epoch,  # bal_curr
              YIELD_MIN, mktcap_min]
    candidates = f"""
        {inputs},
        -- Piotroski F-Score computed from historical financial statements (0-9)
        piotroski AS (
            SELECT ic.symbol,
                -- F1: Positive net income (ROA > 0)
                CASE WHEN ic.netIncome > 0 THEN 1 ELSE 0 END
                -- F2: Positive operating cash flow
                + CASE WHEN cfc.operatingCashFlow > 0 THEN 1 ELSE 0 END
                -- F3: ROA increasing (NI/TA improved)
                + CASE WHEN bc.totalAssets > 0 AND bp.totalAssets > 0
                       AND (ic.netIncome / bc.totalAssets) > (ip.netIncome / bp.totalAssets)
                       THEN 1 ELSE 0 END
                -- F4: Accruals quality (OCF > NI)
                + CASE WHEN cfc.operatingCashFlow > ic.netIncome THEN 1 ELSE 0 END
                -- F5: Leverage decreased (LTD/TA lower)
                + CASE WHEN bc.totalAssets > 0 AND bp.totalAssets > 0
                       AND (COALESCE(bc.longTermDebt,0) / bc.totalAssets)
                         < (COALESCE(bp.longTermDebt,0) / bp.totalAssets)
                       THEN 1 ELSE 0 END
                -- F6: Liquidity improved (current ratio increased)
                + CASE WHEN bc.totalCurrentAssets > 0 AND bc.totalCurrentLiabilities > 0
                       AND bp.totalCurrentAssets > 0 AND bp.totalCurrentLiabilities > 0
                       AND (bc.totalCurrentAssets / bc.totalCurrentLiabilities)
                         > (bp.totalCurrentAssets / bp.totalCurrentLiabilities)
                       THEN 1 ELSE 0 END
                -- F7: No equity dilution
                + CASE WHEN bc.totalStockholdersEquity >= bp.totalStockholdersEquity
                       THEN 1 ELSE 0 END
                -- F8: Asset turnover increased (Rev/TA improved)
                + CASE WHEN ic.revenue > 0 AND ip.revenue > 0
                       AND bc.totalAssets > 0 AND bp.totalAssets > 0
                       AND (ic.revenue / bc.totalAssets) > (ip.revenue / bp.totalAssets)
                       THEN 1 ELSE 0 END
                -- F9: Gross margin increased
                + CASE WHEN ic.grossProfit > 0 AND ip.grossProfit > 0
                       AND ic.revenue > 0 AND ip.revenue > 0
                       AND (ic.grossProfit / ic.revenue) > (ip.grossProfit / ip.revenue)
                       THEN 1 ELSE 0 END
                AS f_score
            FROM inc_curr ic
            JOIN inc_prev ip ON ic.symbol = ip.symbol AND ip.prior_guard IS NULL
            JOIN bal_curr bc ON ic.symbol = bc.symbol AND bc.rn = 1
            JOIN bal_prev bp ON ic.symbol = bp.symbol AND bp.prior_guard IS NULL
            JOIN cf_curr cfc ON ic.symbol = cfc.symbol AND cfc.rn = 1
            WHERE ic.rn = 1
        ),
        -- Compute sustainability score (0-10)
        scored AS (
            SELECT e.symbol, e.marketCap, e.dividendYield,
                -- Component 1: Payout ratio
                CASE WHEN e.dividendPayoutRatio > 0 AND e.dividendPayoutRatio < 0.5 THEN 2
                     WHEN e.dividendPayoutRatio >= 0.5 AND e.dividendPayoutRatio < 0.8 THEN 1
                     ELSE 0 END AS c_payout,
                -- Component 2: Debt/Equity
                CASE WHEN e.debtToEquityRatio >= 0 AND e.debtToEquityRatio < 0.5 THEN 2
                     WHEN e.debtToEquityRatio >= 0 AND e.debtToEquityRatio < 1.5 THEN 1
                     ELSE 0 END AS c_debt,
                -- Component 3: FCF Coverage
                CASE WHEN e.freeCashFlow > 0 AND e.commonDividendsPaid < 0
                          AND e.freeCashFlow / ABS(e.commonDividendsPaid) > 2 THEN 2
                     WHEN e.freeCashFlow > 0 AND e.commonDividendsPaid < 0
                          AND e.freeCashFlow / ABS(e.commonDividendsPaid) > 1 THEN 1
                     ELSE 0 END AS c_fcf,
                -- Component 4: ROE
                CASE WHEN e.returnOnEquity > 0.15 THEN 2
                     WHEN e.returnOnEquity > 0.08 THEN 1
                     ELSE 0 END AS c_roe,
                -- Component 5: Piotroski F-Score (from historical statements)
                CASE WHEN p.f_score >= 7 THEN 2
                     WHEN p.f_score >= 5 THEN 1
                     ELSE 0 END AS c_piotroski
            FROM eligible e
            LEFT JOIN piotroski p ON e.symbol = p.symbol
        )
        SELECT symbol, marketCap,
            c_payout + c_debt + c_fcf + c_roe + COALESCE(c_piotroski, 0) AS sustainability_score,
            dividendYield
        FROM scored
        WHERE c_payout + c_debt + c_fcf + c_roe + COALESCE(c_piotroski, 0) >= ?
    """
    # One row per ISIN BEFORE the top-N cut, so a collapsed twin frees its slot.
    rows = con.execute(f"""
        SELECT symbol, marketCap, sustainability_score, dividendYield
        FROM ({isin_dedup_sql(candidates, target_date, offset_days, MIN_ENTRY_PRICE)})
        ORDER BY sustainability_score DESC, dividendYield DESC, symbol
        LIMIT ?
    """, params + [MIN_SCORE, MAX_STOCKS]).fetchall()

    unpaired = f"""
        {inputs}
        SELECT e.symbol, COALESCE(ip.prior_guard || '_income', bp.prior_guard || '_balance') AS prior_guard
        FROM eligible e
        JOIN inc_prev ip ON e.symbol = ip.symbol
        JOIN bal_prev bp ON e.symbol = bp.symbol
        JOIN cf_curr cf ON e.symbol = cf.symbol AND cf.rn = 1
    """
    record_unpaired(guard, con, unpaired, params, target_date)
    return rows if figures else [row[:3] for row in rows]


def run_backtest(con, rebalance_dates, mktcap_min, use_costs=True, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", ltp=None, exit_method="drop", guard=None):
    """Run Dividend Sustainability backtest. Returns list of period result dicts."""
    results = []

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]

        portfolio = screen_stocks(con, entry_date, mktcap_min, offset_days=offset_days, guard=guard)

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

        symbols = [s for s, _, _ in portfolio]
        mcaps = {s: mc for s, mc, _ in portfolio}
        scores = {s: sc for s, _, sc in portfolio}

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

        avg_score = sum(scores[s] for s in symbols if s in scores) / len(symbols)

        results.append({
            "rebalance_date": entry_date.isoformat(),
            "exit_date": exit_date.isoformat(),
            "portfolio_return": round(port_return, 6),
            "spy_return": round(bench_return, 6) if bench_return is not None else None,
            "stocks_held": len(returns),
            "screened": len(portfolio),
            "entry_buyable": buyable,
            "min_stocks": MIN_STOCKS,
            "avg_score": round(avg_score, 1),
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
            print(f"    {entry_date}: {len(returns)} stocks (avg score {avg_score:.1f}), "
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

    # Avg sustainability score across invested periods
    invested_results = [r for r in results if r["stocks_held"] > 0]
    avg_score = (sum(r.get("avg_score", 0) for r in invested_results) /
                 len(invested_results)) if invested_results else 0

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
        "avg_sustainability_score": round(avg_score, 1),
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
    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)
    exec_model = "Next-day close (MOC)" if offset_days == 1 else "Same-day close"
    signal_desc = (f"Score >= {MIN_SCORE}/10, Yield > {YIELD_MIN*100:.0f}%, "
                   f"MCap > {mktcap_label} local, top {MAX_STOCKS}")
    print_header("DIVIDEND SUSTAINABILITY BACKTEST", universe_name, exchanges, signal_desc)
    print(f"  Frequency: {frequency}, Costs: {'size-tiered' if use_costs else 'none'}")
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    print(f"  Components: Payout + D/E + FCF Coverage + ROE + Piotroski(historical)")
    print("=" * 65)

    # Phase 1: Fetch data
    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = generate_rebalance_dates(BACKTEST_START, 2025, frequency,
                                                months=DEFAULT_REBALANCE_MONTHS)
    t0 = time.time()
    lag = LagRule(LAG_RULES)
    guard = prior_year_guard("lines with all current F-score rows that "
                             "pass the payout, dividends paid, yield and market-cap tests before scoring", ("income", "balance"))
    con = fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=verbose, lag=lag)
    if con is None:
        print("No data available. Skipping.")
        return None
    fetch_time = time.time() - t0
    print(f"\nData fetched in {fetch_time:.0f}s")

    # Phase 2: Run backtest
    print(f"\nPhase 2: Running {frequency} backtest (2000-2025)...")
    t1 = time.time()
    # prices_cache holds only [d, d+11] per rebalance date, so LTP reads remote stock_eod.
    ltp = LtpExits(cr, con, verbose=verbose) if exit_method != "drop" else None
    results = run_backtest(con, rebalance_dates, mktcap_threshold, use_costs=use_costs,
                           verbose=verbose, offset_days=offset_days,
                           benchmark_symbol=benchmark_symbol, ltp=ltp, exit_method=exit_method, guard=guard)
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
    print(format_metrics(metrics, "DivSustain", benchmark_name))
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
        bench_label = benchmark_name[:10]
        print(f"\n  {'Year':<8} {'DivSust':>12} {bench_label:>10} {'Excess':>10}")
        print("  " + "-" * 42)
        for ar in annual:
            print(f"  {ar['year']:<8} {ar['portfolio']*100:>11.1f}% {ar['benchmark']*100:>9.1f}% "
                  f"{ar['excess']*100:>+9.1f}%")

    total_time = time.time() - t0
    print(f"\n  Total time: {total_time:.0f}s (fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

    output = build_output(metrics, annual, valid, results, universe_name,
                          frequency, periods_per_year, cash_periods, avg_stocks)
    output.update({"prior_year_guard": guard.block(), "lag_rule": lag.block()})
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
    parser = argparse.ArgumentParser(description="Dividend Sustainability Score backtest")
    add_common_args(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute (Projects API)")
    args = parser.parse_args()

    if args.cloud:
        from cloud_runner import run_backtest_cloud
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = run_backtest_cloud("dividend-sustainability", args_str=" ".join(cloud_args),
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
        print(f"\n\n{'=' * 90}")
        print("EXCHANGE COMPARISON SUMMARY")
        print(f"{'=' * 90}")
        print(f"{'Exchange':<20} {'CAGR':>8} {'Excess':>8} {'Sharpe':>8} {'MaxDD':>8} "
              f"{'Cash%':>8} {'AvgStk':>8} {'AvgScr':>8}")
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
            avg_sc = r.get("avg_sustainability_score")
            print(f"{uni:<20} {cagr if cagr is not None else 'N/A':>7}% "
                  f"{f'{excess:+.2f}' if excess is not None else 'N/A':>7}% "
                  f"{sharpe if sharpe is not None else 'N/A':>8} "
                  f"{maxdd if maxdd is not None else 'N/A':>7}% "
                  f"{cash_pct:>7.0f}% {avg if avg is not None else 'N/A':>8} "
                  f"{avg_sc if avg_sc is not None else 'N/A':>8}")
        print("=" * 90)
        return

    # Single exchange mode
    risk_free_rate = get_risk_free_rate(exchanges, args.risk_free_rate)
    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    run_single(cr, exchanges, universe_name, frequency, use_costs,
               risk_free_rate, args.verbose, args.output, offset_days=offset_days,
               exit_method=args.exit_method)


if __name__ == "__main__":
    main()
