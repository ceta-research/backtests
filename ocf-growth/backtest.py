#!/usr/bin/env python3
"""
OCF Growth / Cash Flow Momentum Strategy Backtest

Annual rebalancing (July), equal weight, top 30 by highest OCF-earnings divergence.
Fetches data via configurable provider, caches in DuckDB, runs locally.

Signal: OCF Growth > 10%, OCF Growth > NI Growth (positive divergence),
        ROE > 10%, Operating Margin > 5%, Market Cap > local-currency threshold
Portfolio: Top 30 by divergence (OCF growth - NI growth), equal weight. Cash if < 10 qualify.
Rebalancing: Annual (July), 2000-2025.

Academic reference:
  Chan, K. et al. (2006) "Earnings Quality and Stock Returns" Journal of Business 79(3).
  Sloan, R. (1996) "Do Stock Prices Fully Reflect Information in Accruals and Cash Flows?"
  Dechow, P. (1994) "Accounting Earnings and Cash Flows as Measures of Firm Performance"

Usage:
    python3 ocf-growth/backtest.py
    python3 ocf-growth/backtest.py --preset india
    python3 ocf-growth/backtest.py --global --output results/exchange_comparison.json --verbose
    python3 ocf-growth/backtest.py --no-costs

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
import known_defects
from cr_client import CetaResearch
from data_utils import (query_parquet, get_prices, generate_rebalance_dates, filter_returns, entry_buyable_prices,
                        get_local_benchmark, get_benchmark_return, LOCAL_INDEX_BENCHMARKS,
                        remove_price_oscillations, LtpExits, add_exit_method_arg, utc_epoch,
                        LagRule, LAG_RULES_V3_LISTED,
                        newest_year_sql, prior_fy_sql, guarded_sql, prior_year_guard, record_unpaired)
from metrics import (compute_metrics, compute_annual_returns, format_metrics,
                     period_accounting)
from costs import tiered_cost, apply_costs
from cli_utils import (add_common_args, resolve_exchanges, save_results, print_header,
                       get_risk_free_rate, get_mktcap_threshold, EXCHANGE_PRESETS)

# --- Signal parameters ---
OCF_GROWTH_MIN = 0.10      # OCF growth > 10% YoY
OCF_GROWTH_MAX = 5.0       # Cap at 500% to exclude recovery-from-zero artifacts
ROE_MIN = 0.10             # Return on equity > 10%
OPM_MIN = 0.05             # Operating profit margin > 5%
MAX_STOCKS = 30
MIN_STOCKS = 10
DEFAULT_FREQUENCY = "annual"
DEFAULT_REBALANCE_MONTHS = [7]  # July
LAG_RULES = LAG_RULES_V3_LISTED

# Presets to skip in global mode (data quality or covered by broader preset)
EXCLUDED_PRESETS = {
    "brazil",       # SAO: adjClose split artifacts
    "australia",    # ASX: adjClose split artifacts
    "nyse",         # Covered by "us" preset
    "nasdaq",       # Covered by "us" preset
}


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False, lag=None):
    """Fetch financial data and load into DuckDB.

    Populates tables:
        universe(symbol VARCHAR)
        ocf_growth_cache(symbol, growthOCF, growthFCF, filing_epoch, period, avail_epoch)
        income_cache(symbol, netIncome, reportedCurrency, filing_epoch, period, avail_epoch)
        metrics_cache(symbol, returnOnEquity, marketCap, filing_epoch, period, avail_epoch)
        ratios_cache(symbol, operatingProfitMargin, filing_epoch, period, avail_epoch)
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
        sym_filter_sql = f"symbol IN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({ex_filter}))"
    else:
        sym_filter_sql = "1=1"

    # 2. Cash flow growth (FY)
    queries = [
        ("ocf_growth_cache", f"""
            SELECT symbol, growthOperatingCashFlow as growthOCF,
                   growthFreeCashFlow as growthFCF,
                   dateEpoch as filing_epoch, period
            FROM cash_flow_statement_growth
            WHERE period = 'FY'
              AND growthOperatingCashFlow IS NOT NULL
              AND {sym_filter_sql}
        """, "cash flow growth (OCF, FCF)"),
        # 3. Net income (FY). The warehouse income_statement_growth table lost its historical rows
        # (only the most recent fiscal year is populated), so screen_stocks computes the growth from
        # these rows, using FMP's (curr-prev)/prev convention.
        ("income_cache", f"""
            SELECT symbol, netIncome, reportedCurrency,
                   dateEpoch as filing_epoch, period
            FROM income_statement
            WHERE period = 'FY'
              AND netIncome IS NOT NULL
              AND {sym_filter_sql}
        """, "net income (income_statement)"),
        # 4. Key metrics (ROE, market cap)
        ("metrics_cache", f"""
            SELECT symbol, returnOnEquity, marketCap,
                   dateEpoch as filing_epoch, period
            FROM key_metrics
            WHERE period = 'FY'
              AND returnOnEquity IS NOT NULL
              AND {sym_filter_sql}
        """, "key metrics (ROE, market cap)"),
        # 5. Financial ratios (operating margin)
        ("ratios_cache", f"""
            SELECT symbol, operatingProfitMargin,
                   dateEpoch as filing_epoch, period
            FROM financial_ratios
            WHERE period = 'FY'
              AND operatingProfitMargin IS NOT NULL
              AND {sym_filter_sql}
        """, "financial ratios (operating margin)"),
    ]

    for table_name, sql, label in queries:
        print(f"  Fetching {label}...")
        count = query_parquet(client, sql, con, table_name, verbose=verbose)
        print(f"    -> {count} rows")
    lag.load(client, con, exchanges, ["ocf_growth_cache", "income_cache", "metrics_cache", "ratios_cache"],
             sym_filter_sql, verbose=verbose)

    # 6. Prices (only at rebalance dates + 11-day window)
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
                SELECT DISTINCT symbol FROM cash_flow_statement_growth WHERE period = 'FY'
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


def screen_stocks(con, target_date, mktcap_min, guard=None):
    """Screen for OCF momentum stocks with positive divergence.

    Reads each FY row from the day lag rule lr-3-listed makes it readable.
    Returns list of (symbol, market_cap, divergence) tuples."""
    target_epoch = utc_epoch(target_date)

    candidates = f"""
        WITH ocf AS (
            SELECT * FROM ocf_growth_cache WHERE avail_epoch <= ?
        ),
        inc AS (
            SELECT symbol, netIncome, filing_epoch, reportedCurrency
            FROM income_cache WHERE avail_epoch <= ?
        ),
        -- Match the latest readable cash-flow year to its nearest readable net income year.
        y AS (
            SELECT ocf.symbol, ocf.growthOCF, ni.netIncome, ni.filing_epoch, ni.reportedCurrency,
                ROW_NUMBER() OVER (PARTITION BY ocf.symbol ORDER BY ocf.filing_epoch DESC,
                    ABS(ni.filing_epoch - ocf.filing_epoch), ni.filing_epoch DESC,
                    ocf.growthOCF DESC NULLS LAST, ni.netIncome DESC NULLS LAST, ni.reportedCurrency DESC NULLS LAST) AS rn
            FROM ocf JOIN inc ni ON ocf.symbol = ni.symbol
                AND ABS(ni.filing_epoch - ocf.filing_epoch) < 180 * 86400
        ),
        ni_prior AS ({prior_fy_sql("inc", newest_year_sql("y"), ("netIncome",), "netIncome DESC NULLS LAST")}),
        m AS (
            SELECT symbol, returnOnEquity, marketCap, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    marketCap DESC NULLS LAST, returnOnEquity DESC NULLS LAST) AS rn
            FROM metrics_cache WHERE avail_epoch <= ?
        ),
        r AS (
            SELECT symbol, operatingProfitMargin, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, operatingProfitMargin DESC NULLS LAST) AS rn
            FROM ratios_cache WHERE avail_epoch <= ?
        )
        SELECT y.symbol, m.marketCap, p.prior_guard, y.growthOCF,
               (y.netIncome - p.netIncome) / NULLIF(p.netIncome, 0) AS growthNI
        FROM y
        JOIN ni_prior p ON y.symbol = p.symbol
        JOIN m ON y.symbol = m.symbol AND m.rn = 1
        JOIN r ON y.symbol = r.symbol AND r.rn = 1
        WHERE y.rn = 1
          AND y.growthOCF > ?
          AND y.growthOCF < ?
          AND m.returnOnEquity > ?
          AND r.operatingProfitMargin > ?
          AND m.marketCap > ?
    """
    params = [target_epoch, target_epoch, target_epoch, target_epoch,
              OCF_GROWTH_MIN, OCF_GROWTH_MAX, ROE_MIN, OPM_MIN, mktcap_min]
    picks = guarded_sql("prior_guard", candidates) + " AND growthOCF > growthNI"
    rows = con.execute(f"""
        SELECT symbol, marketCap, (growthOCF - growthNI) AS divergence
        FROM ({picks})
        ORDER BY divergence DESC, symbol
        LIMIT ?
    """, params + [MAX_STOCKS]).fetchall()
    record_unpaired(guard, con, candidates, params, target_date)

    return [(r[0], r[1], r[2]) for r in rows]


def run_backtest(con, rebalance_dates, mktcap_min, use_costs=True, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", ltp=None, exit_method="drop", guard=None):
    """Run OCF growth backtest. Returns list of period result dicts."""
    results = []

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]

        portfolio = screen_stocks(con, entry_date, mktcap_min, guard=guard)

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

        entry_prices = get_prices(con, symbols, entry_date, offset_days=offset_days)
        exit_prices = get_prices(con, symbols, exit_date, offset_days=offset_days)
        # LTP fills only for periods that clear the entry-side cash guard below (1.0 = filter_returns' default floor).
        ltp_fill = (ltp.fill(symbols, entry_prices, exit_prices, entry_date, exit_date,
                             offset_days=offset_days, min_entry_price=1.0)
                    if ltp and entry_buyable_prices(symbols, entry_prices) >= MIN_STOCKS else {})
        exit_ltp = {**exit_prices, **ltp_fill}

        def book(xmap):
            # Collect raw data for filter_returns (caps artifacts at 200%)
            raw_data = []
            for sym in symbols:
                ep = entry_prices.get(sym)
                xp = xmap.get(sym)
                if ep and xp and ep > 0:
                    raw_data.append((sym, ep, xp, mcaps.get(sym)))

            return filter_returns(raw_data, verbose=verbose)

        clean, skipped = book(exit_ltp if exit_method == "ltp" else exit_prices)

        # The cash rule has to be re-checked HERE, not just on the screen count.
        # Screening can pass 30 names while only a handful of them have a usable
        # ENTRY price, and averaging 1-4 survivors reports a single stock's year
        # as a diversified portfolio return.
        #
        # Checked on `buyable`, NOT on len(clean). filter_returns also drops a
        # name for a missing EXIT price and for a realised return over its
        # max_single_return, neither of which is knowable on the rebalance date.
        # Deciding cash from those is look-ahead and it flatters: a period the
        # strategy really held and really lost gets rewritten as a flat 0.0%. If
        # the book cleared the floor at entry the strategy ENTERED, so the
        # exit-side survivors are averaged below exactly as they were before this
        # guard existed. That survivor-averaging has its own known weakness; it
        # is pre-existing, logged in DATA_QUALITY_ISSUES.md, and deliberately
        # not changed here.
        #
        # `raw_data` above is built with the EXIT price already filtered out, so
        # entry_buyable() over it would still be exit-conditioned. Count from the
        # screened symbols and the entry-price map instead. No min_entry_price,
        # matching this topic's own filter_returns call, which takes the $1.00
        # default.
        buyable = entry_buyable_prices(symbols, entry_prices)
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
            "holdings": ",".join(sym for sym, _, _ in clean[:10]) + ("..." if len(clean) > 10 else ""),
        })
        if exit_method == "both":
            c_ltp, _ = book(exit_ltp)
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


def main():
    parser = argparse.ArgumentParser(description="OCF Growth / Cash Flow Momentum backtest")
    add_common_args(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute (Projects API)")
    args = parser.parse_args()

    if args.cloud:
        from cloud_runner import run_backtest_cloud
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = run_backtest_cloud("ocf-growth", args_str=" ".join(cloud_args),
                                    api_key=args.api_key, base_url=args.base_url,
                                    verbose=True)
        print(result.get("stdout", ""))
        if result.get("stderr"):
            print(result["stderr"], file=sys.stderr)
        return

    exchanges, universe_name = resolve_exchanges(args)
    frequency = args.frequency or DEFAULT_FREQUENCY
    use_costs = not args.no_costs
    risk_free_rate = get_risk_free_rate(exchanges, args.risk_free_rate)
    mktcap_threshold = get_mktcap_threshold(exchanges)

    freq_map = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}
    periods_per_year = freq_map[frequency]

    offset_days = 0 if args.no_next_day else 1
    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)

    signal_desc = (f"OCF Growth {OCF_GROWTH_MIN*100:.0f}-{OCF_GROWTH_MAX*100:.0f}%, "
                   f"Divergence > 0, ROE > {ROE_MIN*100:.0f}%, OPM > {OPM_MIN*100:.0f}%, "
                   f"MCap > {mktcap_threshold/1e9:.0f}B local, top {MAX_STOCKS}")
    exec_model = "same-day close" if args.no_next_day else "next-day open (MOC)"
    print_header("OCF GROWTH BACKTEST", universe_name, exchanges, signal_desc)
    print(f"  Frequency: {frequency}, Costs: {'size-tiered' if use_costs else 'none'}")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    print("=" * 65)

    if exchanges is None:
        all_results = {}
        for preset_name, preset in EXCHANGE_PRESETS.items():
            ex_list = preset["exchanges"]
            key = preset["name"]
            if preset_name in EXCLUDED_PRESETS:
                print(f"\nSkipping {key} ({', '.join(ex_list)}) - excluded")
                continue
            if key in all_results:
                continue

            print(f"\n{'='*65}")
            print(f"  Running: {key} ({', '.join(ex_list)})")
            print(f"{'='*65}")
            single_result = _run_single(args, ex_list, key, frequency, use_costs,
                                        verbose=args.verbose, offset_days=offset_days)
            if single_result:
                all_results[key] = single_result

        if args.output:
            with open(args.output, "w") as f:
                json.dump(all_results, f, indent=2)
            print(f"\n  Global results saved to {args.output}")
        return

    result = _run_single(args, exchanges, universe_name, frequency, use_costs,
                         verbose=args.verbose, output_path=args.output, offset_days=offset_days)


def _run_single(args, exchanges, universe_name, frequency, use_costs,
                verbose=False, output_path=None, offset_days=1):
    """Run backtest for a single exchange set. Returns result dict or None."""
    risk_free_rate = get_risk_free_rate(exchanges, getattr(args, 'risk_free_rate', None))
    mktcap_threshold = get_mktcap_threshold(exchanges)
    freq_map = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}
    periods_per_year = freq_map[frequency]

    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)

    cr = CetaResearch(api_key=getattr(args, 'api_key', None),
                      base_url=getattr(args, 'base_url', None))

    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = generate_rebalance_dates(2000, 2025, frequency,
                                               months=DEFAULT_REBALANCE_MONTHS)
    t0 = time.time()
    lag = LagRule(LAG_RULES)
    guard = prior_year_guard(
        "lines with matching cash-flow and income years that pass the OCF growth, ROE, operating margin and market-cap tests")
    con = fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=verbose, lag=lag)
    if con is None:
        print("  No data available. Skipping.")
        return None
    fetch_time = time.time() - t0
    print(f"\n  Data fetched in {fetch_time:.0f}s")

    print(f"\nPhase 2: Running {frequency} backtest (2000-2025)...")
    t1 = time.time()
    exit_method = getattr(args, 'exit_method', 'drop')
    # prices_cache is rebalance-date windows only, so LTP reads remote stock_eod.
    ltp = LtpExits(cr, con, verbose=verbose) if exit_method != "drop" else None
    results = run_backtest(con, rebalance_dates, mktcap_threshold, use_costs=use_costs,
                           verbose=verbose, offset_days=offset_days,
                           benchmark_symbol=benchmark_symbol, ltp=ltp, exit_method=exit_method, guard=guard)
    bt_time = time.time() - t1
    print(f"  Backtest completed in {bt_time:.0f}s")

    valid = [r for r in results if r["portfolio_return"] is not None and r["spy_return"] is not None]
    if not valid:
        print("  No valid periods. Skipping.")
        con.close()
        return None

    port_returns = [r["portfolio_return"] for r in valid]
    bench_returns = [r["spy_return"] for r in valid]

    metrics = compute_metrics(port_returns, bench_returns, periods_per_year,
                              risk_free_rate=risk_free_rate)

    print(format_metrics(metrics, "OCF Growth", benchmark_name))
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
    annual = compute_annual_returns(port_returns, bench_returns, period_dates, periods_per_year)
    if annual:
        print(f"\n  {'Year':<8} {'OCF Growth':>10} {benchmark_name:>12} {'Excess':>10}")
        print("  " + "-" * 42)
        for ar in annual:
            print(f"  {ar['year']:<8} {ar['portfolio']*100:>9.1f}% {ar['benchmark']*100:>11.1f}% "
                  f"{ar['excess']*100:>+9.1f}%")

    total_time = time.time() - t0
    print(f"\n  Total time: {total_time:.0f}s (fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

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
        "universe": universe_name,
        "benchmark_symbol": benchmark_symbol,
        "benchmark_name": benchmark_name,
        # B006: n_periods, total_rebalances, cash_periods, invested_periods and
        # the window-provenance block. `executed` is every rebalance the
        # strategy ran; `valid` is the benchmark-priced subset metrics use. No
        # key below may re-declare one of these -- gate 8 enforces that.
        **period_accounting(
            [r for r in results if r["portfolio_return"] is not None],
            valid, cash_periods, universe_name=universe_name,
            benchmark_symbol=benchmark_symbol),
        "years": round(len(valid) / periods_per_year, 1),
        "frequency": frequency,
        "avg_stocks_when_invested": round(avg_stocks, 1),
        "period_data": results,
        **({"exit_method": exit_method, "ltp": ltp_block} if ltp_block else {}),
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
    output.update({"prior_year_guard": guard.block(), "lag_rule": lag.block()})
    output.update(known_defects.results_block(con))

    if output_path:
        with open(output_path, "w") as f:
            json.dump(output, f, indent=2)
        print(f"\n  Results saved to {output_path}")

    con.close()
    return output


if __name__ == "__main__":
    main()
