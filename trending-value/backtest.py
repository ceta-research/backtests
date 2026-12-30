#!/usr/bin/env python3
"""
Trending Small-Cap Value Backtest

Quarterly rebalancing, equal weight, top 25 by composite value+momentum score.

The core insight: pure value strategies buy cheap stocks that keep getting cheaper
("value traps"). Adding momentum sorts within the value universe avoids falling
knives and captures stocks that are cheap AND starting to re-rate upward.

Signal construction:
  1. Universe: Small/mid-cap (5%-300% of exchange standard mktcap threshold)
  2. Value screen: EV/EBITDA > 0 AND < 15 (cheaper than market)
  3. Quality guard: ROE > 8%, D/E < 2.0, positive operating cash flow
  4. Composite value rank: average percentile of (EV/EBITDA, P/E, P/B) — all ascending
  5. Momentum sort: 6-month price return, skip last month (avoid reversal)
  6. Final selection: top 25 from cheapest 30% ranked by momentum

Portfolio: Equal weight top 25, cash if < 8 qualify.
Rebalancing: Quarterly (Jan/Apr/Jul/Oct), 2000-2025.
The screen reads each FY row from the day lag rule lr-3-listed makes it readable.

Academic references:
  - O'Shaughnessy (2011) "What Works on Wall Street" — trending value as top strategy
  - Asness, Moskowitz, Pedersen (2013) "Value and Momentum Everywhere", J Finance
  - Novy-Marx (2012) "Is Momentum Really Momentum?", J Financial Economics
  - Lakonishok, Shleifer & Vishny (1994) "Contrarian Investment", J Finance 49(5)
  - Fama & French (1992) "The Cross-Section of Expected Stock Returns"
  - Greenblatt (2005) "The Little Book That Beats the Market" (earnings yield + ROIC)

Usage:
    python3 trending-value/backtest.py --preset india
    python3 trending-value/backtest.py --preset india --verbose
    python3 trending-value/backtest.py --preset india --output trending-value/results/returns_NSE.json
    python3 trending-value/backtest.py --global --output trending-value/results/exchange_comparison.json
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
from costs import tiered_cost, apply_costs
from cli_utils import (add_common_args, resolve_exchanges, print_header,
                       get_risk_free_rate, get_mktcap_threshold, MKTCAP_THRESHOLD_MAP)

# --- Signal parameters ---
EV_EBITDA_MAX = 15.0       # Enterprise Value / EBITDA < 15 (value territory)
PE_MAX = 25.0              # P/E < 25 (not speculative)
ROE_MIN = 0.08             # Return on equity > 8% (avoid value traps)
DE_MAX = 2.0               # Debt-to-equity < 2.0 (leverage guard)
MAX_STOCKS = 25            # Top 25 by composite score
MIN_STOCKS = 8             # Hold cash if fewer qualify
VALUE_DECILE_PCT = 0.30    # Take cheapest 30% by composite value rank
DEFAULT_FREQUENCY = "quarterly"
DEFAULT_REBALANCE_MONTHS = [1, 4, 7, 10]
LAG_RULES = LAG_RULES_V3_LISTED
MAX_SINGLE_RETURN = 3.0    # Cap individual stock returns at 300% (matches small-value)
MIN_ENTRY_PRICE = 1.0      # Skip stocks below $1 (matches value-momentum / price-momentum)
MOMENTUM_DAYS = 180        # 6-month momentum lookback
MOMENTUM_SKIP_DAYS = 30    # Skip last month (short-term reversal)
MAX_MOMENTUM = 5.0         # Cap momentum signal at 500% (filters data artifacts)
MIN_MOMENTUM_PRICE = 1.0   # Skip stocks with price < $1 in momentum calc

# Small/mid-cap bounds (wider than small-value to include mid-caps)
SMALL_CAP_MIN_FACTOR = 0.05   # 5% of standard threshold (micro-cap floor)
SMALL_CAP_MAX_FACTOR = 3.0    # 300% of standard threshold (mid-cap ceiling)


def get_cap_bounds(exchanges):
    """Return (min_cap, max_cap) for small/mid-cap filtering."""
    default = 1_000_000_000
    if not exchanges:
        standard = default
    else:
        thresholds = [MKTCAP_THRESHOLD_MAP.get(ex, default) for ex in exchanges]
        standard = min(thresholds)
    return int(standard * SMALL_CAP_MIN_FACTOR), int(standard * SMALL_CAP_MAX_FACTOR)


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False, lag=None):
    """Fetch fundamental + price data into DuckDB."""
    lag = lag if lag is not None else LagRule(LAG_RULES)
    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        exchange_where = f"WHERE exchange IN ({ex_filter})"
        sym_filter_sql = f"symbol IN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({ex_filter}))"
    else:
        exchange_where = ""
        sym_filter_sql = "1=1"

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='4GB'")

    # 1. Universe
    print("  Fetching exchange membership...")
    profile_sql = f"SELECT DISTINCT symbol, exchange, sector FROM profile {exchange_where}"
    profiles = client.query(profile_sql, verbose=verbose)
    if not profiles:
        print("  No symbols found.")
        return None
    print(f"  Universe: {len(profiles)} symbols")
    sym_values = ",".join(f"('{r['symbol']}', '{(r.get('sector') or 'Unknown').replace(chr(39), '')}')" for r in profiles)
    con.execute(f"CREATE TABLE universe(symbol VARCHAR, sector VARCHAR); INSERT INTO universe VALUES {sym_values}")

    # 2. Valuation ratios: P/E, P/B, D/E from financial_ratios (FY)
    print("  Fetching valuation ratios (financial_ratios FY)...")
    ratios_sql = f"""
        SELECT symbol, priceToEarningsRatio, priceToBookRatio, debtToEquityRatio,
               dateEpoch as filing_epoch, period
        FROM financial_ratios
        WHERE period = 'FY' AND {sym_filter_sql}
    """
    count = query_parquet(client, ratios_sql, con, "ratios_cache", verbose=verbose,
                          memory_mb=4096, threads=2)
    print(f"    -> {count} rows")

    # 3. EV/EBITDA, ROE, market cap from key_metrics (FY)
    print("  Fetching EV/EBITDA, ROE, market cap (key_metrics FY)...")
    metrics_sql = f"""
        SELECT symbol, evToEBITDA, returnOnEquity, marketCap,
               dateEpoch as filing_epoch, period
        FROM key_metrics
        WHERE period = 'FY'
          AND marketCap IS NOT NULL AND marketCap > 0
          AND {sym_filter_sql}
    """
    count = query_parquet(client, metrics_sql, con, "metrics_cache", verbose=verbose,
                          memory_mb=4096, threads=2)
    print(f"    -> {count} rows")

    # 4. Operating cash flow from cash_flow_statement (FY) — quality guard
    print("  Fetching operating cash flow (cash_flow_statement FY)...")
    cf_sql = f"""
        SELECT symbol, operatingCashFlow, dateEpoch as filing_epoch, period
        FROM cash_flow_statement
        WHERE period = 'FY' AND {sym_filter_sql}
    """
    count = query_parquet(client, cf_sql, con, "cf_cache", verbose=verbose,
                          memory_mb=4096, threads=2)
    print(f"    -> {count} rows")
    lag.load(client, con, exchanges, ["ratios_cache", "metrics_cache", "cf_cache"], sym_filter_sql, verbose=verbose)

    # 5. Prices: need rebalance dates + momentum lookback
    print("  Fetching prices (rebalance + momentum windows)...")
    date_conditions = []
    for d in rebalance_dates:
        # Entry/exit window (rebalance day + 11 days buffer)
        end = d + timedelta(days=11)  # covers get_prices' [d+1, d+11] with offset_days=1
        date_conditions.append(f"(date >= '{d.isoformat()}' AND date <= '{end.isoformat()}')")
        # Momentum lookback window
        mom_start = d - timedelta(days=MOMENTUM_DAYS + 10)
        mom_end = d - timedelta(days=MOMENTUM_SKIP_DAYS)
        date_conditions.append(f"(date >= '{mom_start.isoformat()}' AND date <= '{mom_end.isoformat()}')")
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
          AND (symbol IN ({bench_list}) OR {sym_filter_sql})
    """
    count = query_parquet(client, price_sql, con, "prices_cache",
                          verbose=verbose, limit=10000000, timeout=600,
                          memory_mb=8192, threads=4)
    con.execute("CREATE INDEX idx_prices_sym_epoch ON prices_cache(symbol, trade_epoch)")
    remove_price_oscillations(con, verbose=verbose)
    print(f"    -> {count} price rows")

    return con


def compute_momentum(con, symbol, target_date):
    """Compute 6-month momentum (skip last month) for a symbol.

    Returns float momentum or None if insufficient data.
    """
    end_epoch = utc_epoch(target_date - timedelta(days=MOMENTUM_SKIP_DAYS))
    start_epoch = utc_epoch(target_date - timedelta(days=MOMENTUM_DAYS))

    rows = con.execute("""
        SELECT trade_epoch, adjClose FROM prices_cache
        WHERE symbol = ? AND trade_epoch >= ? AND trade_epoch <= ?
        ORDER BY trade_epoch, adjClose DESC NULLS LAST
    """, [symbol, start_epoch, end_epoch]).fetchall()

    if len(rows) < 20:  # Need at least 20 trading days
        return None

    first_price = rows[0][1]
    last_price = rows[-1][1]

    if first_price is None or last_price is None or first_price <= 0:
        return None

    # Price floor: skip stocks with prices below threshold (data artifact guard)
    if first_price < MIN_MOMENTUM_PRICE or last_price < MIN_MOMENTUM_PRICE:
        return None

    momentum = (last_price / first_price) - 1.0

    # Cap extreme momentum signals (split artifacts, data errors)
    if momentum > MAX_MOMENTUM:
        return None

    return momentum


def screen_stocks(con, target_date, cap_min, cap_max):
    """Screen for small/mid-cap value stocks with quality guard.

    Returns list of (symbol, market_cap, composite_value_rank, momentum) tuples.
    Reads each FY row from the day lag rule lr-3-listed makes it readable.
    """
    target_epoch = utc_epoch(target_date)

    # Step 1: Fundamental screen — value + quality
    rows = con.execute("""
        WITH r AS (
            SELECT symbol, priceToEarningsRatio, priceToBookRatio, debtToEquityRatio, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    priceToEarningsRatio DESC NULLS LAST, priceToBookRatio DESC NULLS LAST,
                    debtToEquityRatio DESC NULLS LAST) AS rn
            FROM ratios_cache WHERE avail_epoch <= ?
        ),
        m AS (
            SELECT symbol, evToEBITDA, returnOnEquity, marketCap, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    marketCap DESC NULLS LAST, evToEBITDA DESC NULLS LAST,
                    returnOnEquity DESC NULLS LAST) AS rn
            FROM metrics_cache WHERE avail_epoch <= ?
        ),
        cf AS (
            SELECT symbol, operatingCashFlow, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, operatingCashFlow DESC NULLS LAST) AS rn
            FROM cf_cache WHERE avail_epoch <= ?
        )
        SELECT r.symbol, m.marketCap,
               m.evToEBITDA as ev_ebitda,
               r.priceToEarningsRatio as pe,
               r.priceToBookRatio as pb
        FROM r
        JOIN m ON r.symbol = m.symbol AND m.rn = 1
        LEFT JOIN cf ON r.symbol = cf.symbol AND cf.rn = 1
        WHERE r.rn = 1
          -- Value filters
          AND m.evToEBITDA > 0
          AND m.evToEBITDA < ?
          AND r.priceToEarningsRatio > 0
          AND r.priceToEarningsRatio < ?
          -- Quality filters
          AND m.returnOnEquity > ?
          AND (r.debtToEquityRatio IS NULL OR (r.debtToEquityRatio >= 0 AND r.debtToEquityRatio < ?))
          AND (cf.operatingCashFlow IS NULL OR cf.operatingCashFlow > 0)
          -- Size filter
          AND m.marketCap >= ?
          AND m.marketCap <= ?
        ORDER BY r.symbol
    """, [target_epoch, target_epoch, target_epoch,
          EV_EBITDA_MAX, PE_MAX, ROE_MIN, DE_MAX,
          cap_min, cap_max]).fetchall()

    if not rows:
        return []

    # Step 2: Composite value rank (average percentile of EV/EBITDA, P/E, P/B — all ascending = cheaper is better)
    stocks = []
    for r in rows:
        sym, mcap, ev_ebitda, pe, pb = r
        stocks.append({
            "symbol": sym, "mcap": mcap,
            "ev_ebitda": ev_ebitda or 999,
            "pe": pe or 999,
            "pb": pb or 999,
        })

    n = len(stocks)
    if n < MIN_STOCKS:
        return []

    # Percentile rank each value metric (lower = cheaper = better rank)
    for metric in ["ev_ebitda", "pe", "pb"]:
        sorted_by = sorted(stocks, key=lambda x: (x[metric], x["symbol"]))
        for i, s in enumerate(sorted_by):
            s[f"{metric}_pctile"] = i / max(n - 1, 1)

    # Composite = average of percentiles (lower = better value)
    for s in stocks:
        s["composite_value"] = (
            s["ev_ebitda_pctile"] + s["pe_pctile"] + s["pb_pctile"]
        ) / 3.0

    # Step 3: Take cheapest VALUE_DECILE_PCT by composite value
    stocks.sort(key=lambda x: (x["composite_value"], x["symbol"]))
    value_cutoff = max(MIN_STOCKS, int(n * VALUE_DECILE_PCT))
    value_stocks = stocks[:value_cutoff]

    # Step 4: Compute momentum for value stocks and sort by momentum (highest first)
    for s in value_stocks:
        s["momentum"] = compute_momentum(con, s["symbol"], target_date)

    # Filter out stocks with no momentum data
    with_momentum = [s for s in value_stocks if s["momentum"] is not None]

    # Sort by momentum descending (trending stocks first)
    with_momentum.sort(key=lambda x: (-x["momentum"], x["symbol"]))

    # Take top MAX_STOCKS
    selected = with_momentum[:MAX_STOCKS]

    return [(s["symbol"], s["mcap"], s["composite_value"], s["momentum"]) for s in selected]


def run_backtest(con, rebalance_dates, cap_min, cap_max,
                 use_costs=True, verbose=False, offset_days=1,
                 benchmark_symbol="SPY", ltp=None, exit_method="drop"):
    """Run Trending Value backtest. Returns list of period result dicts."""
    results = []

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]

        portfolio = screen_stocks(con, entry_date, cap_min, cap_max)

        if len(portfolio) < MIN_STOCKS:
            bench_return = get_benchmark_return(
                con, benchmark_symbol, entry_date, exit_date,
                offset_days=offset_days)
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

        symbols = [s for s, _, _, _ in portfolio]
        mcaps = {s: mc for s, mc, _, _ in portfolio}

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
                con, benchmark_symbol, entry_date, exit_date,
                offset_days=offset_days)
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
            con, benchmark_symbol, entry_date, exit_date,
            offset_days=offset_days)

        # Log top holdings with momentum. Read the names off the priced book, not
        # the screened list: names that never priced were not held.
        moms = {s: m for s, _, _, m in portfolio}
        top_holdings = [f"{s}({moms[s]*100:+.0f}%)" for s, _, _ in clean[:5]]
        holdings_str = ", ".join(top_holdings) + ("..." if len(clean) > 5 else "")

        results.append({
            "rebalance_date": entry_date.isoformat(),
            "exit_date": exit_date.isoformat(),
            "portfolio_return": round(port_return, 6),
            "spy_return": round(bench_return, 6) if bench_return is not None else None,
            "stocks_held": len(returns),
            "screened": len(portfolio),
            "entry_buyable": buyable,
            "min_stocks": MIN_STOCKS,
            "holdings": holdings_str,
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
            avg_mom = sum(m for _, _, _, m in portfolio) / len(portfolio) * 100
            print(f"    {entry_date}: {len(returns)} stocks, "
                  f"port={port_return * 100:.1f}%, bench={bench_return * 100 if bench_return else 0:.1f}%{excess}"
                  f"  avg_mom={avg_mom:+.0f}%")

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
        "strategy": "Trending Small-Cap Value",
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
               risk_free_rate, verbose, output_path=None, offset_days=1,
               benchmark_symbol="SPY", benchmark_name="S&P 500", exit_method="drop"):
    """Run backtest for a single exchange set."""
    periods_per_year = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}[frequency]

    cap_min, cap_max = get_cap_bounds(exchanges)
    min_label = f"{cap_min/1e9:.1f}B" if cap_min >= 1e9 else f"{cap_min/1e6:.0f}M"
    max_label = f"{cap_max/1e9:.0f}B" if cap_max >= 1e9 else f"{cap_max/1e6:.0f}M"

    exec_model = "same-day close" if offset_days == 0 else "next-day close (MOC)"
    signal_desc = (f"MCap {min_label}–{max_label}, EV/EBITDA<{EV_EBITDA_MAX}, PE<{PE_MAX}, "
                   f"ROE>{ROE_MIN*100:.0f}%, D/E<{DE_MAX}, top {VALUE_DECILE_PCT*100:.0f}% value → "
                   f"sort by {MOMENTUM_DAYS}d momentum, top {MAX_STOCKS}")
    print_header("TRENDING SMALL-CAP VALUE BACKTEST", universe_name, exchanges, signal_desc)
    print(f"  Frequency: {frequency}, Costs: {'size-tiered' if use_costs else 'none'}")
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    print("=" * 65)

    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = generate_rebalance_dates(2000, 2025, frequency,
                                               months=DEFAULT_REBALANCE_MONTHS)
    t0 = time.time()
    lag = LagRule(LAG_RULES)
    con = fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=verbose, lag=lag)
    if con is None:
        print("No data available. Skipping.")
        return None
    fetch_time = time.time() - t0
    print(f"\nData fetched in {fetch_time:.0f}s")

    print(f"\nPhase 2: Running {frequency} backtest (2000–2025)...")
    t1 = time.time()
    # Remote LTP: the cache has no bars for 2025-09-02..09-30 (last holding period).
    ltp = LtpExits(cr, con, verbose=verbose) if exit_method != "drop" else None
    results = run_backtest(con, rebalance_dates, cap_min, cap_max,
                           use_costs=use_costs, verbose=verbose,
                           offset_days=offset_days,
                           benchmark_symbol=benchmark_symbol,
                           ltp=ltp, exit_method=exit_method)
    bt_time = time.time() - t1
    print(f"Backtest completed in {bt_time:.0f}s")

    valid = [r for r in results if r["portfolio_return"] is not None and r["spy_return"] is not None]
    if not valid:
        print("No valid periods. Skipping.")
        con.close()
        return None

    port_returns = [r["portfolio_return"] for r in valid]
    spy_returns = [r["spy_return"] for r in valid]

    metrics = compute_metrics(port_returns, spy_returns, periods_per_year,
                              risk_free_rate=risk_free_rate)
    print(format_metrics(metrics, "Trending Value", benchmark_name))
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
        print(f"\n  {'Year':<8} {'TrendVal':>12} {benchmark_name:>10} {'Excess':>10}")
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
    parser = argparse.ArgumentParser(description="Trending Small-Cap Value backtest")
    add_common_args(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute (Projects API)")
    args = parser.parse_args()

    if args.cloud:
        from cloud_runner import run_backtest_cloud
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = run_backtest_cloud("trending-value", args_str=" ".join(cloud_args),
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
        presets_to_run = [
            ("us", ["NYSE", "NASDAQ", "AMEX"]),
            ("india", ["NSE"]),
            ("germany", ["XETRA"]),
            ("sweden", ["STO"]),
            ("canada", ["TSX"]),
            ("china", ["SHZ", "SHH"]),
            ("hongkong", ["HKSE"]),
            ("japan", ["JPX"]),
            ("uk", ["LSE"]),
            ("korea", ["KSC"]),
            ("switzerland", ["SIX"]),
            ("taiwan", ["TAI"]),
            ("thailand", ["SET"]),
            ("southafrica", ["JNB"]),
        ]

        cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)

        for preset_name, preset_exchanges in presets_to_run:
            uni_name = "_".join(preset_exchanges)
            rfr = get_risk_free_rate(preset_exchanges, args.risk_free_rate)
            benchmark_symbol, benchmark_name = get_local_benchmark(preset_exchanges)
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
                                    offset_days=offset_days,
                                    benchmark_symbol=benchmark_symbol,
                                    benchmark_name=benchmark_name,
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
        print(f"{'Exchange':<20} {'CAGR':>8} {'Excess':>8} {'Sharpe':>8} {'MaxDD':>8}")
        print("-" * 56)
        for uni, r in sorted(all_results.items(),
                              key=lambda x: (x[1].get("portfolio") or {}).get("cagr") or -999,
                              reverse=True):
            if "error" in r or not r.get("portfolio"):
                print(f"{uni:<20} {'ERROR / NO DATA':>8}")
                continue
            p = r.get("portfolio", {})
            c = r.get("comparison", {})
            cagr = p.get("cagr")
            excess = c.get("excess_cagr")
            sharpe = p.get("sharpe_ratio")
            maxdd = p.get("max_drawdown")
            print(f"{uni:<20} {cagr if cagr is not None else 'N/A':>7}% "
                  f"{f'{excess:+.2f}' if excess is not None else 'N/A':>7}% "
                  f"{sharpe if sharpe is not None else 'N/A':>8} "
                  f"{maxdd if maxdd is not None else 'N/A':>7}%")
        print("=" * 56)
        return

    # Single exchange mode
    risk_free_rate = get_risk_free_rate(exchanges, args.risk_free_rate)
    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)
    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    output_path = args.output

    result = run_single(cr, exchanges, universe_name, frequency, use_costs,
                        risk_free_rate, args.verbose, output_path,
                        offset_days=offset_days,
                        benchmark_symbol=benchmark_symbol,
                        benchmark_name=benchmark_name,
                        exit_method=args.exit_method)
    if result is None:
        sys.exit(1)


if __name__ == "__main__":
    main()
