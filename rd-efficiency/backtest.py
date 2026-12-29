#!/usr/bin/env python3
"""
R&D Efficiency Backtest

Annual rebalancing (July), equal weight, top 30 by highest R&D efficiency score.
Fetches data via configurable provider, caches in DuckDB, runs locally.

Signal: R&D/Revenue 2%-30%, Gross Margin > 40%, ROE > 10%, MCap > local threshold
Ranking: GrossProfit / R&D_Expenses (descending) — most efficient R&D spenders first
Portfolio: Top 30 by R&D efficiency, equal weight. Cash if < 10 qualify.
Rebalancing: Annual (July), 2000-2025.

R&D efficiency = how much gross profit a company generates per dollar of R&D.
High gross margin + disciplined R&D spending = compounding IP-based moat.

Academic reference: Lev & Sougiannis (1996) "The capitalization, amortization,
and value-relevance of R&D", Journal of Accounting & Economics 21(1), 107-138.
Chan, Lakonishok & Sougiannis (2001) "The stock market valuation of research
and development expenditures", Journal of Finance 56(6), 2431-2456.

Usage:
    # Backtest US stocks (default)
    python3 rd-efficiency/backtest.py

    # Backtest German stocks
    python3 rd-efficiency/backtest.py --preset germany

    # Backtest all exchanges
    python3 rd-efficiency/backtest.py --global --output results/exchange_comparison.json --verbose

    # Without transaction costs
    python3 rd-efficiency/backtest.py --no-costs

See README.md for strategy details.
"""

import argparse
import duckdb
import json
import os
import sys
import time
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import known_defects
from cr_client import CetaResearch
from data_utils import (query_parquet, get_prices, generate_rebalance_dates, filter_returns,
                        entry_buyable, LtpExits, add_exit_method_arg,
                        get_local_benchmark, get_benchmark_return, LOCAL_INDEX_BENCHMARKS,
                        remove_price_oscillations, domicile_sql_condition, utc_epoch, LagRule, LAG_RULES_V3_LISTED)
from metrics import (compute_metrics, compute_annual_returns, format_metrics,
                     period_accounting)
from costs import tiered_cost, apply_costs
from cli_utils import (add_common_args, resolve_exchanges, print_header,
                       get_risk_free_rate, get_mktcap_threshold)

# --- Signal parameters ---
RD_RATIO_MIN = 0.02      # R&D must be >= 2% of revenue
RD_RATIO_MAX = 0.30      # R&D must be <= 30% of revenue (exclude pre-profit biotech)
GROSS_MARGIN_MIN = 0.40  # Gross margin >= 40% (IP-based moat)
ROE_MIN = 0.10           # Return on equity >= 10%
MAX_STOCKS = 30
MIN_STOCKS = 10
DEFAULT_FREQUENCY = "annual"
LAG_RULES = LAG_RULES_V3_LISTED
DEFAULT_REBALANCE_MONTHS = [7]   # July
MAX_SINGLE_RETURN = 2.0          # Cap individual stock returns at 200% (data quality guard)
MIN_ENTRY_PRICE = 1.0            # Skip stocks below $1 (price artifact guard)


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False, domicile=False, lag=None):
    """Fetch financial data and load into DuckDB.

    Populates tables:
        universe(symbol VARCHAR)
        income_cache(symbol, revenue, grossProfit, researchAndDevelopmentExpenses,
                     filing_epoch, period, avail_epoch)
        metrics_cache(symbol, returnOnEquity, marketCap, filing_epoch, period, avail_epoch)
        prices_cache(symbol, trade_epoch, adjClose, volume)

    Returns DuckDB connection or None.
    """
    lag = lag if lag is not None else LagRule(LAG_RULES)
    # Collect benchmark symbols (SPY + local index if applicable)
    _bench_symbols = {"'SPY'"}
    if exchanges:
        for ex in exchanges:
            sym = LOCAL_INDEX_BENCHMARKS.get(ex)
            if sym:
                _bench_symbols.add(f"'{sym}'")
    _bench_list = ", ".join(_bench_symbols)

    # EXPERIMENTAL, opt-in via --domicile-filter, default OFF. Restricts the
    # universe to companies domiciled in the exchange's home country, stripping
    # foreign secondary listings. No published result uses it. See
    # DATA_QUALITY_ISSUES.md and data_utils.EXCHANGE_COUNTRY.
    conds = []
    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        conds.append(f"exchange IN ({ex_filter})")
        if domicile:
            dom = domicile_sql_condition(exchanges)
            if dom:
                conds.append(dom)
    profile_where = " AND ".join(conds)
    exchange_where = ("WHERE " + profile_where) if conds else ""

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='4GB'")

    # 1. Universe
    print("  Fetching exchange membership...")
    profile_sql = (f"SELECT DISTINCT symbol, exchange, companyName "
                   f"FROM profile {exchange_where}")
    profiles = client.query(profile_sql, verbose=verbose)
    if not profiles:
        print("  No symbols found for these exchanges.")
        return None
    print(f"  Universe: {len(profiles)} symbols")

    sym_values = ",".join(f"('{r['symbol']}')" for r in profiles)
    con.execute(f"CREATE TABLE universe(symbol VARCHAR); INSERT INTO universe VALUES {sym_values}")

    # symbol -> companyName, used by screen_stocks to collapse a company's multiple
    # listings (share classes, preferred lines) to one portfolio slot. Without this a
    # single company can occupy several of the MAX_STOCKS slots and get a multiple of
    # its intended weight: Becton Dickinson held 3 of 30 US slots in 2000-2005 and
    # Ziff Davis 2 slots in 13 of the last 15 years before this guard existed.
    con.execute("CREATE TABLE company_names(symbol VARCHAR, companyName VARCHAR)")
    con.executemany("INSERT INTO company_names VALUES (?, ?)",
                    [(r["symbol"], r.get("companyName")) for r in profiles])

    if exchanges:
        # Must carry the same conditions as the profile query above: screen_stocks
        # joins income_cache to metrics_cache directly, so this is the only place
        # the universe is actually constrained.
        sym_filter_sql = (f"symbol IN (SELECT DISTINCT symbol FROM profile "
                          f"WHERE {profile_where})")
    else:
        sym_filter_sql = "1=1"

    # 2. Income statement (R&D, revenue, gross profit)
    queries = [
        ("income_cache", f"""
            SELECT symbol, revenue, grossProfit, researchAndDevelopmentExpenses,
                   dateEpoch as filing_epoch, period
            FROM income_statement
            WHERE period = 'FY'
              AND revenue > 0
              AND grossProfit > 0
              AND researchAndDevelopmentExpenses > 0
              AND {sym_filter_sql}
        """, "income statement (revenue, gross profit, R&D)"),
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
    lag.load(client, con, exchanges, [table for table, _, _ in queries], sym_filter_sql, verbose=verbose)

    # 3. Prices (only at rebalance dates)
    print("  Fetching prices...")
    date_conditions = []
    for d in rebalance_dates:
        end = d + timedelta(days=11)  # covers get_prices' [d+1, d+11] with offset_days=1
        date_conditions.append(f"(date >= '{d.isoformat()}' AND date <= '{end.isoformat()}')")
    date_filter = " OR ".join(date_conditions)

    price_sql = f"""
        SELECT symbol, dateEpoch as trade_epoch, adjClose, volume
        FROM stock_eod
        WHERE ({date_filter})
          AND (
            symbol IN ({_bench_list})
            OR symbol IN (
                SELECT DISTINCT symbol FROM income_statement WHERE period = 'FY'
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
    """Screen for high R&D efficiency stocks.

    Reads each FY row from the day lag rule lr-3-listed makes it readable.
    Returns list of (symbol, market_cap) tuples sorted by R&D efficiency DESC
    (highest GrossProfit/R&D first).
    """
    target_epoch = utc_epoch(target_date)

    rows = con.execute("""
        WITH inc AS (
            SELECT symbol, revenue, grossProfit, researchAndDevelopmentExpenses,
                   filing_epoch,
                   ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                       revenue DESC NULLS LAST, grossProfit DESC NULLS LAST,
                       researchAndDevelopmentExpenses DESC NULLS LAST) AS rn
            FROM income_cache
            WHERE avail_epoch <= ?
        ),
        km AS (
            SELECT symbol, returnOnEquity, marketCap, filing_epoch,
                   ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                       marketCap DESC NULLS LAST, returnOnEquity DESC NULLS LAST) AS rn
            FROM metrics_cache
            WHERE avail_epoch <= ?
        )
        SELECT inc.symbol, km.marketCap,
               inc.grossProfit / inc.researchAndDevelopmentExpenses AS rd_efficiency
        FROM inc
        JOIN km ON inc.symbol = km.symbol AND km.rn = 1
        LEFT JOIN company_names cn ON inc.symbol = cn.symbol
        WHERE inc.rn = 1
          AND inc.researchAndDevelopmentExpenses / inc.revenue > ?
          AND inc.researchAndDevelopmentExpenses / inc.revenue < ?
          AND inc.grossProfit / inc.revenue > ?
          AND km.returnOnEquity > ?
          AND km.marketCap > ?
        -- One slot per company. COALESCE matters: a bare PARTITION BY on a NULL
        -- companyName groups every unnamed symbol into a single slot. The tiebreak is
        -- point-in-time marketCap, deliberately NOT profile.averageVolume (which the
        -- live doc screens use): averageVolume is a current snapshot and would leak
        -- look-ahead into a historical screen. symbol breaks exact ties deterministically.
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY COALESCE(cn.companyName, inc.symbol)
            ORDER BY km.marketCap DESC, inc.symbol
        ) = 1
        ORDER BY rd_efficiency DESC, inc.symbol
        LIMIT ?
    """, [target_epoch, target_epoch,
          RD_RATIO_MIN, RD_RATIO_MAX, GROSS_MARGIN_MIN, ROE_MIN,
          mktcap_min, MAX_STOCKS]).fetchall()

    return [(r[0], r[1]) for r in rows]


def run_backtest(con, rebalance_dates, mktcap_min, use_costs=True, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", ltp=None, exit_method="drop"):
    """Run R&D Efficiency backtest. Returns list of period result dicts."""
    results = []

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]

        portfolio = screen_stocks(con, entry_date, mktcap_min)

        if len(portfolio) < MIN_STOCKS:
            bench_return = get_benchmark_return(con, benchmark_symbol, entry_date, exit_date,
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
            bench_return = get_benchmark_return(con, benchmark_symbol, entry_date, exit_date,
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

        port_return = sum(returns) / len(returns) if returns else 0.0

        bench_return = get_benchmark_return(con, benchmark_symbol, entry_date, exit_date,
                                            offset_days=offset_days)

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


def build_output(metrics, annual, valid, results, universe_name, frequency,
                 periods_per_year, cash_periods, avg_stocks,
                 benchmark="SPY", benchmark_name="S&P 500", domicile=False):
    """Build JSON output in standard format.

    The "spy" block and every annual_returns[].spy value hold whichever index
    this run was measured against, which outside the US is the local one. The
    "benchmark"/"benchmark_name" stamps say which, so charts and content can
    label the series they actually plot.
    """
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

    # year -> names actually held, taken from the per-period records. Annual frequency means
    # one period per year; for finer frequencies this keeps the last period of the year.
    held_by_year = {}
    for r in (valid or []):
        held_by_year[str(r["rebalance_date"])[:4]] = r.get("stocks_held")

    return {
        "universe": universe_name,
        "benchmark": benchmark,
        "benchmark_name": benchmark_name,
        "execution": "MOC (next-day close)",
        "domicile_filter": domicile,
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
             "excess": round(ar["excess"] * 100, 2),
             # Names actually HELD, after the entry-price and single-period-return guards
             # drop positions. This is NOT what MIN_STOCKS gates on: that test runs against
             # screen output, before the drops, so the held book can and does fall below the
             # floor. Published "average book of N names" claims hide that; without this
             # field the only way to check one is a --verbose re-run.
             "stocks_held": held_by_year.get(str(ar["year"]), None)}
            for ar in annual
        ],
    }


def run_single(cr, exchanges, universe_name, frequency, use_costs,
               risk_free_rate, verbose, output_path=None, offset_days=1,
               domicile=False, exit_method="drop"):
    """Run backtest for a single exchange set. Returns output dict or None."""
    periods_per_year = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}[frequency]

    mktcap_threshold = get_mktcap_threshold(exchanges)
    mktcap_label = f"{mktcap_threshold/1e9:.0f}B" if mktcap_threshold >= 1e9 else f"{mktcap_threshold/1e6:.0f}M"
    signal_desc = (f"R&D/Rev {RD_RATIO_MIN*100:.0f}%-{RD_RATIO_MAX*100:.0f}%, "
                   f"GrossMargin > {GROSS_MARGIN_MIN*100:.0f}%, "
                   f"ROE > {ROE_MIN*100:.0f}%, MCap > {mktcap_label} local, "
                   f"top {MAX_STOCKS} by GrossProfit/R&D")
    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)
    exec_model = "next-day close (MOC)" if offset_days == 1 else "same-day close"
    print_header("R&D EFFICIENCY BACKTEST", universe_name, exchanges, signal_desc)
    print(f"  Frequency: {frequency}, Costs: {'size-tiered' if use_costs else 'none'}")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    if domicile:
        print(f"  Domicile filter: ON ({domicile_sql_condition(exchanges) or 'no mapping, inactive'})")
    print("=" * 65)

    # Phase 1: Fetch data
    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = generate_rebalance_dates(2000, 2025, frequency,
                                                months=DEFAULT_REBALANCE_MONTHS)
    t0 = time.time()
    lag = LagRule(LAG_RULES)
    con = fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=verbose,
                             domicile=domicile, lag=lag)
    if con is None:
        print("No data available. Skipping.")
        return None
    fetch_time = time.time() - t0
    print(f"\nData fetched in {fetch_time:.0f}s")

    # Phase 2: Run backtest
    print(f"\nPhase 2: Running {frequency} backtest (2000-2025)...")
    t1 = time.time()
    # prices_cache holds only [d, d+11] windows at rebalance dates, so LTP reads remote stock_eod.
    ltp = LtpExits(cr, con, verbose=verbose) if exit_method != "drop" else None
    results = run_backtest(con, rebalance_dates, mktcap_threshold,
                           use_costs=use_costs, verbose=verbose,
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
    print(format_metrics(metrics, "R&D Efficiency", benchmark_name))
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
        bench_col = benchmark_name[:10]
        print(f"\n  {'Year':<8} {'R&D Effic':>12} {bench_col:>10} {'Excess':>10}")
        print("  " + "-" * 44)
        for ar in annual:
            print(f"  {ar['year']:<8} {ar['portfolio']*100:>11.1f}% {ar['benchmark']*100:>9.1f}% "
                  f"{ar['excess']*100:>+9.1f}%")

    total_time = time.time() - t0
    print(f"\n  Total time: {total_time:.0f}s (fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

    output = build_output(metrics, annual, valid, results, universe_name,
                          frequency, periods_per_year, cash_periods, avg_stocks,
                          benchmark=benchmark_symbol, benchmark_name=benchmark_name,
                          domicile=domicile)
    output.update({"lag_rule": lag.block()})
    output.update(known_defects.results_block(con))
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
    parser = argparse.ArgumentParser(description="R&D Efficiency backtest")
    add_common_args(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute (Projects API)")
    parser.add_argument("--domicile-filter", action="store_true",
                        help="EXPERIMENTAL: restrict the universe to companies domiciled "
                             "in the exchange's home country, dropping foreign secondary "
                             "listings. Default OFF; no published result uses it.")
    args = parser.parse_args()

    if args.cloud:
        from cloud_runner import run_backtest_cloud
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = run_backtest_cloud("rd-efficiency", args_str=" ".join(cloud_args),
                                    api_key=args.api_key, base_url=args.base_url,
                                    verbose=True)
        print(result.get("stdout", ""))
        if result.get("stderr"):
            print(result["stderr"], file=sys.stderr)
        return

    exchanges, universe_name = resolve_exchanges(args)
    frequency = args.frequency or DEFAULT_FREQUENCY
    use_costs = not args.no_costs
    offset_days = 0 if getattr(args, "no_next_day", False) else 1

    # --global mode: loop all eligible exchanges
    if exchanges is None and universe_name in ("Global", "GLOBAL"):
        print("=" * 65)
        print("  GLOBAL MODE: Running all exchange presets")
        print("=" * 65)

        all_results = {}
        # Exchanges with sufficient R&D data quality and universe depth
        # Excluded: ASX (adjClose split issues), SAO/Brazil (too few R&D companies),
        #           TSX (marginal universe), KSC (too few pre-2010)
        presets_to_run = [
            ("us", ["NYSE", "NASDAQ", "AMEX"]),
            ("germany", ["XETRA"]),
            ("uk", ["LSE"]),
            ("switzerland", ["SIX"]),
            ("sweden", ["STO"]),
            ("japan", ["JPX"]),
            ("india", ["NSE"]),
            ("china", ["SHZ", "SHH"]),
            ("hongkong", ["HKSE"]),
            ("taiwan", ["TAI"]),
            ("korea", ["KSC"]),
        ]

        cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)

        for preset_name, preset_exchanges in presets_to_run:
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
                                    offset_days=offset_days,
                                    domicile=getattr(args, "domicile_filter", False),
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
        print(f"{'Exchange':<20} {'CAGR':>8} {'Excess':>8} {'Sharpe':>8} {'MaxDD':>8} {'Cash%':>8} {'AvgStk':>8}")
        print("-" * 80)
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
        print("=" * 80)
        return

    # Single exchange mode
    risk_free_rate = get_risk_free_rate(exchanges, args.risk_free_rate)
    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    run_single(cr, exchanges, universe_name, frequency, use_costs,
               risk_free_rate, args.verbose, args.output, offset_days=offset_days,
               domicile=getattr(args, "domicile_filter", False),
               exit_method=args.exit_method)


if __name__ == "__main__":
    main()
