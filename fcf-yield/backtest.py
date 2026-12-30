#!/usr/bin/env python3
"""
FCF Yield Value Strategy Backtest

Annual rebalancing (July), equal weight, top 30 by highest FCF yield.
Fetches data via configurable provider, caches in DuckDB, runs locally.

Signal: FCF Yield > 8%, ROE > 10%, Interest Coverage > 3, Operating Margin > 10%,
        Market Cap > local-currency threshold (standard)
Portfolio: Top 30 by highest FCF yield, equal weight. Cash if < 10 qualify.
Rebalancing: Annual (July), 2000-2025.

Academic reference: Gray & Vogel (2012) "Analyzing Valuation Measures: A Performance
Horse Race Over the Past 40 Years", Journal of Portfolio Management 39(1), 112-121.
FCF/TEV was the second-best performing metric (16.6% annually, 1971-2010).

Usage:
    # Backtest US stocks (default)
    python3 fcf-yield/backtest.py

    # Backtest German stocks
    python3 fcf-yield/backtest.py --preset germany

    # Backtest all exchanges (loop)
    python3 fcf-yield/backtest.py --global --output results/exchange_comparison.json --verbose

    # Without transaction costs (academic baseline)
    python3 fcf-yield/backtest.py --no-costs

See README.md for strategy details.
"""

import argparse
import duckdb
import json
import os
import sys
import time
from datetime import date, datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cr_client import CetaResearch
from data_utils import load_floor_fx
from data_utils import (query_parquet, typed_if_empty, PRICES_CACHE_COLUMNS,
                        get_prices, generate_rebalance_dates, RunWindow,
                        get_local_benchmark, get_benchmark_return, LOCAL_INDEX_BENCHMARKS,
                        remove_price_oscillations, filter_returns,
                        entry_buyable_prices, LtpExits, add_exit_method_arg, utc_epoch,
                        campaign_listing_condition, campaign_listing_label, isin_dedup_sql, load_isin_map,
                        LagRule, LAG_RULES_V3_LISTED)
from metrics import (compute_metrics, compute_annual_returns, format_metrics,
                     period_accounting)
from costs import tiered_cost, apply_costs
from cli_utils import (add_common_args, resolve_exchanges, save_results, print_header,
                       get_risk_free_rate, get_mktcap_threshold, EXCHANGE_PRESETS)

# --- Signal parameters ---
FCF_YIELD_MIN = 0.08       # FCF yield > 8% (top ~20% of large-cap universe)
FCF_YIELD_MAX = 0.50       # FCF yield < 50% (removes data artifacts: FMP has multi-million% outliers)
ROE_MIN = 0.10             # Return on equity > 10%
IC_MIN = 3.0               # Interest coverage > 3x (can service debt comfortably)
OPM_MIN = 0.10             # Operating profit margin > 10% (genuine pricing power)
MAX_STOCKS = 30
MIN_STOCKS = 10
MIN_ENTRY_PRICE = 1.0      # Guard against bad adjClose in local quote units (METHODOLOGY.md).
MAX_SINGLE_RETURN = 2.0    # skip stocks with single-period return > 200% (price artifacts)

# EXPERIMENTAL, opt-in via --domicile-filter. Home country per exchange, used to
# strip foreign secondary listings from the universe. The default universe is
# every company LISTED on the exchange, which outside the US is mostly foreign
# companies' secondary lines (the 2015 XETRA screen was 32 of 36 US-domiciled).
EXCHANGE_COUNTRY = {
    "NYSE": ("US",), "NASDAQ": ("US",), "AMEX": ("US",),
    "XETRA": ("DE",), "FSX": ("DE",),
    "LSE": ("GB",),
    "NSE": ("IN",), "BSE": ("IN",),
    "JPX": ("JP",),
    "HKSE": ("HK", "CN"),          # mainland issuers are local to the HK market
    "TSX": ("CA",), "TSXV": ("CA",),
    "SIX": ("CH",),
    "STO": ("SE",),
    "KSC": ("KR",), "KOE": ("KR",),
    "TAI": ("TW",), "TWO": ("TW",),
    "SHH": ("CN",), "SHZ": ("CN",),
    "SET": ("TH",),
}
BACKTEST_START = 2000
DEFAULT_FREQUENCY = "annual"
LAG_RULES = LAG_RULES_V3_LISTED
DEFAULT_REBALANCE_MONTHS = [7]  # July (use FY rows available under lag rule lr-3-listed)

# Exchanges with known data quality issues - excluded from global run
# Presets to skip in global mode (data quality or too thin)
EXCLUDED_PRESETS = {
    "brazil",       # SAO: adjClose split artifacts
    "australia",    # ASX: adjClose split artifacts
    "southafrica",  # JNB: historically <8 qualifying stocks (too thin)
    "france",       # PAR: pipeline gap (1 FY symbol in warehouse)
    "singapore",    # SES/SGX: 0 symbols in profile table
    "mexico",       # MEX: not part of the published study
    "nyse",         # Covered by "us" preset
    "nasdaq",       # Covered by "us" preset
}

GLOBAL_LEGS = [(p["name"], p["exchanges"]) for key, p in EXCHANGE_PRESETS.items() if key not in EXCLUDED_PRESETS]


def leg_rules(exchanges, domicile=False):
    """The market cap floor and optional listing filter for this leg."""
    return {"mktcap_min": get_mktcap_threshold(exchanges), "domicile": domicile}


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False, domicile=False, lag=None, win=None):
    """Fetch financial data and load into DuckDB.

    Populates tables:
        universe(symbol VARCHAR)
        metrics_cache(symbol, freeCashFlowYield, returnOnEquity, marketCap, reportedCurrency, filing_epoch, period, avail_epoch)
        ratios_cache(symbol, interestCoverageRatio, operatingProfitMargin, filing_epoch, period, avail_epoch)
        prices_cache(symbol, trade_epoch, adjClose)

    Args:
        domicile: bool - EXPERIMENTAL. Restrict the universe to companies whose
            profile.country matches the exchange's home country, removing
            foreign secondary listings. Off by default; no published result
            uses it. See --domicile-filter.

    Returns DuckDB connection or None.

    A screen passes win to cut price windows at the last completed day.
    """
    lag = lag if lag is not None else LagRule(LAG_RULES)
    win = win if win is not None else RunWindow.typed()
    # Campaign listing rule; profile_where feeds the universe and sym_filter_sql.
    listing_cond = campaign_listing_condition(exchanges)
    conds = []
    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        conds.append(f"exchange IN ({ex_filter})")
        if listing_cond:
            conds.append(listing_cond)
        if domicile:
            countries = sorted({c for e in exchanges
                                for c in EXCHANGE_COUNTRY.get(e, ())})
            domicile_cond = "country IN (" + ", ".join(f"'{c}'" for c in countries) + ")"
            # XETRA/SIX: the listing rule already is the home-country condition.
            if countries and domicile_cond != listing_cond:
                conds.append(domicile_cond)
    profile_where = ("WHERE " + " AND ".join(conds)) if conds else ""
    if listing_cond:
        print(f"  Listing filter: {listing_cond}")

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='4GB'")

    # 1. Universe
    print("  Fetching exchange membership...")
    profile_sql = f"SELECT DISTINCT symbol, exchange FROM profile {profile_where}"
    profiles = client.query(profile_sql, verbose=verbose)
    if not profiles:
        print("  No symbols found for these exchanges.")
        return None
    print(f"  Universe: {len(profiles)} symbols")

    sym_values = ",".join(f"('{r['symbol']}')" for r in profiles)
    con.execute(f"CREATE TABLE universe(symbol VARCHAR); INSERT INTO universe VALUES {sym_values}")

    if exchanges:
        sym_filter_sql = f"symbol IN (SELECT DISTINCT symbol FROM profile {profile_where})"
    else:
        sym_filter_sql = "1=1"
    # symbol -> ISIN (+ live, home-currency flags) for screen_stocks' same-security dedup, every leg.
    load_isin_map(client, con, exchanges, sym_filter_sql, verbose=verbose)

    # 2-3. Financial data (FY, annual filings)
    queries = [
        ("metrics_cache", f"""
            SELECT symbol, freeCashFlowYield, returnOnEquity, marketCap, reportedCurrency,
                   dateEpoch as filing_epoch, period
            FROM key_metrics
            WHERE period = 'FY'
              AND freeCashFlowYield IS NOT NULL
              AND {sym_filter_sql}
        """, "key metrics (FCF yield, ROE, market cap)"),
        ("ratios_cache", f"""
            SELECT symbol, interestCoverageRatio, operatingProfitMargin,
                   dateEpoch as filing_epoch, period
            FROM financial_ratios
            WHERE period = 'FY'
              AND interestCoverageRatio IS NOT NULL
              AND {sym_filter_sql}
        """, "financial ratios (interest coverage, operating margin)"),
    ]

    for table_name, sql, label in queries:
        print(f"  Fetching {label}...")
        count = query_parquet(client, sql, con, table_name, verbose=verbose)
        print(f"    -> {count} rows")
        if not count:  # every pick needs a row in each table
            con.close()
            return None
    lag.load(client, con, exchanges, [table for table, _, _ in queries], sym_filter_sql, verbose=verbose)
    load_floor_fx(client, con, exchanges, rebalance_dates, verbose=verbose)

    # 4. Prices (only at rebalance dates + 11-day window, extra day for MOC execution offset)
    print("  Fetching prices...")
    date_conditions = []
    for d in rebalance_dates:
        end = win.fetch_end(d, 11)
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
                          verbose=verbose, limit=5000000, timeout=600)
    typed_if_empty(con, "prices_cache", count, PRICES_CACHE_COLUMNS)
    con.execute("CREATE INDEX idx_prices_sym_epoch ON prices_cache(symbol, trade_epoch)")
    remove_price_oscillations(con, verbose=verbose)
    print(f"    -> {count} price rows")

    return con


def screen_stocks(con, target_date, mktcap_min, offset_days=1, figures=False):
    """Screen for high FCF yield stocks.

    Returns list of (symbol, market_cap) tuples sorted by FCF yield descending.
    With figures=True each tuple also includes the FCF yield.
    """
    target_epoch = utc_epoch(target_date)

    candidates = f"""
        WITH m AS (
            SELECT symbol, freeCashFlowYield, returnOnEquity, marketCap, reportedCurrency, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    freeCashFlowYield DESC NULLS LAST, returnOnEquity DESC NULLS LAST,
                    marketCap DESC NULLS LAST, reportedCurrency DESC NULLS LAST) AS rn
            FROM metrics_cache WHERE avail_epoch <= ?
        ),
        r AS (
            SELECT symbol, interestCoverageRatio, operatingProfitMargin, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    interestCoverageRatio DESC NULLS LAST, operatingProfitMargin DESC NULLS LAST) AS rn
            FROM ratios_cache WHERE avail_epoch <= ?
        )
        SELECT m.symbol, m.marketCap, m.freeCashFlowYield
        FROM m
        JOIN r ON m.symbol = r.symbol AND r.rn = 1
        WHERE m.rn = 1
          AND m.freeCashFlowYield > ?
          AND m.freeCashFlowYield < ?
          AND m.returnOnEquity > ?
          AND r.interestCoverageRatio > ?
          AND r.operatingProfitMargin > ?
          AND isfinite(m.marketCap) AND m.marketCap > ? * floor_fx(m.reportedCurrency, {target_epoch})
    """
    # One row per ISIN BEFORE the top-N cut, so a collapsed twin frees its slot.
    rows = con.execute(f"""
        SELECT symbol, marketCap, freeCashFlowYield
        FROM ({isin_dedup_sql(candidates, target_date, offset_days, MIN_ENTRY_PRICE)})
        ORDER BY freeCashFlowYield DESC, symbol
        LIMIT ?
    """, [target_epoch, target_epoch,
          FCF_YIELD_MIN, FCF_YIELD_MAX, ROE_MIN, IC_MIN, OPM_MIN, mktcap_min, MAX_STOCKS]).fetchall()

    return rows if figures else [row[:2] for row in rows]


def run_backtest(con, rebalance_dates, mktcap_min, use_costs=True, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", ltp=None, exit_method="drop"):
    """Run FCF yield backtest. Returns list of period result dicts."""
    results = []

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]

        portfolio = screen_stocks(con, entry_date, mktcap_min, offset_days=offset_days)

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
                    if ltp and entry_buyable_prices(symbols, entry_prices,
                                                    min_entry_price=MIN_ENTRY_PRICE) >= MIN_STOCKS else {})
        exit_ltp = {**exit_prices, **ltp_fill}

        def book(xmap, verbose=verbose):
            symbol_data = [(sym, entry_prices.get(sym), xmap.get(sym), mcaps.get(sym))
                           for sym in symbols
                           if entry_prices.get(sym) and xmap.get(sym)]
            return filter_returns(symbol_data,
                                  min_entry_price=MIN_ENTRY_PRICE,
                                  max_single_return=MAX_SINGLE_RETURN,
                                  verbose=verbose)

        clean, skipped = book(exit_ltp if exit_method == "ltp" else exit_prices)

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
        #
        # `symbol_data` above is built with the EXIT price already filtered out,
        # so entry_buyable() over it would still be exit-conditioned. Count from
        # the screened symbols and the entry-price map instead.
        buyable = entry_buyable_prices(symbols, entry_prices,
                                       min_entry_price=MIN_ENTRY_PRICE)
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
                "holdings": f"CASH ({buyable} buyable at entry of {len(portfolio)} screened)",
            })
            if verbose:
                print(f"    {entry_date}: only {buyable} of {len(portfolio)} screened "
                      f"names were buyable at entry (< {MIN_STOCKS}), CASH")
            continue

        returns = []
        for sym, raw_ret, mcap in clean:
            if use_costs:
                net_ret = apply_costs(raw_ret, tiered_cost(mcap))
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
            "holdings": ",".join(sym for sym, _, _ in clean[:10]) + ("..." if len(clean) > 10 else ""),
        })
        if exit_method == "both":
            c_ltp, _ = book(exit_ltp, verbose=False)
            r_ltp = [apply_costs(rr, tiered_cost(mc)) if use_costs else rr for _, rr, mc in c_ltp]
            results[-1].update({"portfolio_return_ltp": round(sum(r_ltp) / len(r_ltp), 6) if r_ltp else 0.0,
                                "stocks_held_ltp": len(r_ltp), "ltp_filled": sum(1 for s, _, _ in c_ltp if s in ltp_fill)})

        if verbose:
            excess = ""
            if spy_return is not None:
                excess = f"  ex={((port_return - spy_return) * 100):+.1f}%"
            print(f"    {entry_date}: {len(returns)} stocks, "
                  f"port={port_return * 100:.1f}%, spy={spy_return * 100 if spy_return else 0:.1f}%{excess}")

    return results


def main():
    parser = argparse.ArgumentParser(description="FCF Yield Value Strategy backtest")
    add_common_args(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute (Projects API)")
    parser.add_argument("--domicile-filter", action="store_true",
                        help="EXPERIMENTAL: restrict the universe to companies domiciled "
                             "in the exchange's home country, removing foreign secondary "
                             "listings. Off by default; published results do not use it.")
    args = parser.parse_args()

    if args.cloud:
        from cloud_runner import run_backtest_cloud
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = run_backtest_cloud("fcf-yield", args_str=" ".join(cloud_args),
                                    api_key=args.api_key, base_url=args.base_url,
                                    verbose=True)
        print(result.get("stdout", ""))
        if result.get("stderr"):
            print(result["stderr"], file=sys.stderr)
        return

    exchanges, universe_name = resolve_exchanges(args)
    frequency = args.frequency or DEFAULT_FREQUENCY
    use_costs = not args.no_costs

    # Handle global mode: loop over all eligible exchanges individually
    if exchanges is None:
        all_results = {}
        for key, ex_list in GLOBAL_LEGS:
            print(f"\n{'='*65}")
            print(f"  Running: {key} ({', '.join(ex_list)})")
            print(f"{'='*65}")
            single_result = _run_single(args, ex_list, key, frequency, use_costs, verbose=args.verbose)
            if single_result:
                all_results[key] = single_result

        if args.output:
            with open(args.output, "w") as f:
                json.dump(all_results, f, indent=2)
            print(f"\n  Global results saved to {args.output}")
        return

    result = _run_single(args, exchanges, universe_name, frequency, use_costs,
                         verbose=args.verbose, output_path=args.output)


def _run_single(args, exchanges, universe_name, frequency, use_costs,
                verbose=False, output_path=None):
    """Run backtest for a single exchange set. Returns result dict or None."""
    risk_free_rate = get_risk_free_rate(exchanges, getattr(args, 'risk_free_rate', None))
    mktcap_threshold = leg_rules(exchanges)["mktcap_min"]
    freq_map = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}
    periods_per_year = freq_map[frequency]

    signal_desc = (f"FCF Yield {FCF_YIELD_MIN*100:.0f}-{FCF_YIELD_MAX*100:.0f}%, ROE > {ROE_MIN*100:.0f}%, "
                   f"IC > {IC_MIN:.0f}x, OPM > {OPM_MIN*100:.0f}%, "
                   f"MCap > {mktcap_threshold/1e9:.0f}B local, top {MAX_STOCKS}")
    print_header("FCF YIELD BACKTEST", universe_name, exchanges, signal_desc)
    print(f"  Frequency: {frequency}, Costs: {'size-tiered' if use_costs else 'none'}")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    print("=" * 65)

    offset_days = 0 if getattr(args, 'no_next_day', False) else 1
    exec_model = "next-day close (MOC)" if offset_days == 1 else "same-day close"
    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges or [])
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")

    cr = CetaResearch(api_key=getattr(args, 'api_key', None),
                      base_url=getattr(args, 'base_url', None))

    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = generate_rebalance_dates(BACKTEST_START, 2025, frequency,
                                               months=DEFAULT_REBALANCE_MONTHS)
    t0 = time.time()
    lag = LagRule(LAG_RULES)
    con = fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=verbose,
                             domicile=getattr(args, "domicile_filter", False), lag=lag)
    if con is None:
        print("  No data available. Skipping.")
        return None
    fetch_time = time.time() - t0
    print(f"\n  Data fetched in {fetch_time:.0f}s")

    print(f"\nPhase 2: Running {frequency} backtest (2000-2025)...")
    t1 = time.time()
    exit_method = getattr(args, "exit_method", "drop")
    # Price cache is rebalance-date windows only, so LTP reads remote stock_eod.
    ltp = LtpExits(cr, con, verbose=verbose) if exit_method != "drop" else None
    results = run_backtest(con, rebalance_dates, mktcap_threshold, use_costs=use_costs,
                           verbose=verbose, offset_days=offset_days,
                           benchmark_symbol=benchmark_symbol, ltp=ltp, exit_method=exit_method)
    bt_time = time.time() - t1
    print(f"  Backtest completed in {bt_time:.0f}s")

    valid = [r for r in results if r["portfolio_return"] is not None and r["spy_return"] is not None]
    if not valid:
        print("  No valid periods. Skipping.")
        con.close()
        return None

    port_returns = [r["portfolio_return"] for r in valid]
    spy_returns = [r["spy_return"] for r in valid]

    metrics = compute_metrics(port_returns, spy_returns, periods_per_year,
                              risk_free_rate=risk_free_rate)

    print(format_metrics(metrics, "FCF Yield", benchmark_name))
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
        print(f"\n  {'Year':<8} {'FCF Yield':>10} {benchmark_name:>12} {'Excess':>10}")
        print("  " + "-" * 40)
        for ar in annual:
            print(f"  {ar['year']:<8} {ar['portfolio']*100:>9.1f}% {ar['benchmark']*100:>9.1f}% "
                  f"{ar['excess']*100:>+9.1f}%")

    total_time = time.time() - t0
    print(f"\n  Total time: {total_time:.0f}s (fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

    # Build output dict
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
        "benchmark_name": benchmark_name,
        "benchmark_symbol": benchmark_symbol,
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
        "listing_filter": campaign_listing_label(exchanges),
        "isin_dedup": True,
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
    output.update({"lag_rule": lag.block()})

    if output_path:
        with open(output_path, "w") as f:
            json.dump(output, f, indent=2)
        print(f"\n  Results saved to {output_path}")

    con.close()
    return output


if __name__ == "__main__":
    main()
