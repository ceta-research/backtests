#!/usr/bin/env python3
"""
Cash Conversion Cycle (CCC) Backtest

Annual rebalancing (April), equal weight, four portfolio tracks.
Fetches data via API, caches in local DuckDB, runs locally.

Signal: Cash Conversion Cycle from FY key_metrics.
  CCC = DSO + DIO - DPO (days, pre-computed in key_metrics)

Portfolios:
  Low CCC (< 30 days): Capital-efficient companies
  Mid CCC (30-90 days): Average efficiency
  High CCC (> 90 days): Capital-intensive companies
  Low + Decreasing: Low CCC with YoY improvement (strongest signal)
  A bucket with fewer than 10 names buyable at entry holds cash that year.

Universe: Non-financial stocks above exchange-specific market cap threshold.
Benchmark: S&P 500 (SPY).

Usage:
    python3 cash-conversion/backtest.py
    python3 cash-conversion/backtest.py --preset india --verbose
    python3 cash-conversion/backtest.py --global --output results/exchange_comparison.json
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
                        generate_rebalance_dates, RunWindow, filter_returns,
                        get_local_benchmark, get_benchmark_return, LOCAL_INDEX_BENCHMARKS,
                         remove_price_oscillations, entry_usable, entry_buyable_prices, LtpExits,
                        add_exit_method_arg, utc_epoch,
                        campaign_listing_condition, campaign_listing_label, isin_dedup_sql, load_isin_map,
                        LagRule, LAG_RULES_V3_LISTED,
                        year_chain_sql, prior_year_guard, record_unpaired)
from metrics import compute_metrics as _compute_metrics
from costs import tiered_cost, apply_costs
from cli_utils import (add_common_args, resolve_exchanges, print_header,
                       floor_rules, get_risk_free_rate,
                       EXCHANGE_PRESETS)

# --- Config ---
CCC_LOW = 30       # Below this = "low CCC" (capital-efficient)
CCC_HIGH = 90      # Above this = "high CCC" (capital-intensive)
LAG_RULES = LAG_RULES_V3_LISTED
EXCLUDED_SECTORS = ("Financial Services",)  # CCC meaningless for banks/insurance
BACKTEST_START = 2000
END_YEAR = 2025
DEFAULT_FREQUENCY = "annual"
DEFAULT_REBALANCE_MONTHS = [4]  # April
# Per bucket: fewer names buyable at entry -> that bucket is cash. Not named MIN_STOCKS:
# test_floor_guard.py drives every MIN_STOCKS topic as a one-book topic; this one has four buckets.
MIN_BUCKET_STOCKS = 10
TRACKS = ("low", "mid", "high", "low_decreasing")

GLOBAL_LEGS = [(name, EXCHANGE_PRESETS[name]["exchanges"]) for name in (
    "us", "india", "germany", "china", "hongkong", "japan", "canada",
    "uk", "switzerland", "sweden", "korea", "brazil",
    "taiwan", "singapore", "southafrica", "france",
)]


leg_rules = floor_rules


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False, lag=None, win=None):
    """Fetch CCC data and prices into DuckDB.

    A screen passes win to cut price windows at the last completed day.
    """
    lag = lag if lag is not None else LagRule(LAG_RULES)
    win = win if win is not None else RunWindow.typed()
    # Campaign listing rule: XETRA/SIX home country, LSE pence lines.
    listing_cond = campaign_listing_condition(exchanges)
    listing_and = f" AND {listing_cond}" if listing_cond else ""
    if listing_cond:
        print(f"  Listing filter: {listing_cond}")
    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        sym_filter_sql = f"""
            symbol IN (
                SELECT DISTINCT symbol FROM profile
                WHERE exchange IN ({ex_filter}){listing_and}
                  AND COALESCE(sector, '') NOT IN ('Financial Services')
            )
        """
        profile_where = f"WHERE exchange IN ({ex_filter}){listing_and}"
    else:
        sym_filter_sql = """
            symbol IN (
                SELECT DISTINCT symbol FROM profile
                WHERE COALESCE(sector, '') NOT IN ('Financial Services')
            )
        """
        profile_where = ""

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='4GB'")

    # 1. Universe
    print("  Fetching exchange membership...")
    profile_sql = f"SELECT DISTINCT symbol, exchange, sector FROM profile {profile_where}"
    profiles = client.query(profile_sql, verbose=verbose, timeout=120)
    if not profiles:
        print("  No symbols found for these exchanges.")
        return None

    filtered = [p for p in profiles if p.get("sector") not in EXCLUDED_SECTORS]
    excluded_count = len(profiles) - len(filtered)
    print(f"  Universe: {len(profiles)} symbols, {excluded_count} financials excluded, "
          f"{len(filtered)} remaining")

    if not filtered:
        return None

    sym_values = ",".join(f"('{r['symbol']}')" for r in filtered)
    con.execute(f"CREATE TABLE universe(symbol VARCHAR); INSERT INTO universe VALUES {sym_values}")
    # symbol -> ISIN (+ live, home-currency flags) for screen_stocks' same-security dedup, every leg.
    load_isin_map(client, con, exchanges, sym_filter_sql, verbose=verbose)

    # 2. Key metrics (CCC + market cap)
    print("  Fetching key metrics (CCC)...")
    metrics_sql = f"""
        SELECT symbol,
            cashConversionCycle,
            daysOfSalesOutstanding,
            daysOfInventoryOutstanding,
            daysOfPayablesOutstanding,
            marketCap,
            reportedCurrency,
            dateEpoch as filing_epoch
        FROM key_metrics
        WHERE period = 'FY'
          AND cashConversionCycle IS NOT NULL
          AND {sym_filter_sql}
    """
    count = query_parquet(client, metrics_sql, con, "metrics_cache", verbose=verbose,
                          limit=5000000, timeout=600,
                          memory_mb=4096, threads=2)
    typed_if_empty(con, "metrics_cache", count, "symbol VARCHAR, cashConversionCycle DOUBLE, marketCap DOUBLE,"
                                                " reportedCurrency VARCHAR, filing_epoch BIGINT")
    print(f"    -> {count:,} rows")
    lag.load(client, con, exchanges, ["metrics_cache"], sym_filter_sql, verbose=verbose)
    load_floor_fx(client, con, exchanges, rebalance_dates, verbose=verbose)

    # 3. Prices (only at rebalance dates + 11-day windows)
    print("  Fetching prices...")
    date_conditions = []
    for d in rebalance_dates:
        end = win.fetch_end(d, 11)  # covers get_price's [d+1, d+11] with offset_days=1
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
                SELECT DISTINCT symbol FROM key_metrics
                WHERE period = 'FY'
                  AND cashConversionCycle IS NOT NULL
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
    print(f"    -> {count:,} price rows")

    return con


def low_ccc_rows(picks):
    """The full Low CCC book, shortest cycle first, then symbol."""
    rows = [(sym, p["mcap"], p["ccc"], p["ccc_change"], int(p["direction"] == "decreasing"))
            for sym, p in picks.items() if p["bucket"] == "low"]
    return sorted(rows, key=lambda row: (row[2], row[0]))


def screen_stocks(con, target_date, mktcap_min, offset_days=1, figures=False, guard=None):
    """Screen stocks by CCC at a rebalance date.

    Reads each FY row from the day lag rule lr-3-listed makes it readable.

    Returns dict: {symbol: {"ccc": float, "ccc_prior": float|None,
                             "ccc_change": float|None, "bucket": str,
                             "direction": str, "mcap": float}}
    With figures=True returns low_ccc_rows of that dict as (symbol, market_cap, ccc, ccc_change, improving).
    """
    target_epoch = utc_epoch(target_date)

    candidates = f"""
        WITH metrics AS (
            SELECT symbol, cashConversionCycle AS ccc, marketCap, reportedCurrency AS cap_ccy, filing_epoch, reportedCurrency
            FROM metrics_cache
            WHERE avail_epoch <= ?
        ),
        {year_chain_sql("metrics", ("marketCap", "ccc", "cap_ccy"), "marketCap DESC NULLS LAST, ccc DESC NULLS LAST", 1)}
        SELECT c.symbol, c.ccc_0 AS ccc, c.ccc_1 AS ccc_prior, c.ccc_0 - c.ccc_1 AS ccc_change,
               c.marketCap_0 AS marketCap, c.prior_guard
        FROM year_chain c
        JOIN universe u ON c.symbol = u.symbol
        WHERE isfinite(c.marketCap_0) AND c.marketCap_0 > ? * floor_fx(c.cap_ccy_0, {target_epoch})
          AND c.ccc_0 IS NOT NULL
    """
    params = [target_epoch, mktcap_min]
    # Keep lines without a prior CCC in their bucket, with no change or direction.
    rows = con.execute(f"""
        SELECT symbol, ccc, ccc_prior, ccc_change, marketCap
        FROM ({isin_dedup_sql(candidates, target_date, offset_days, 1.0)})
        ORDER BY symbol
    """, params).fetchall()
    record_unpaired(guard, con, candidates, params, target_date)

    result = {}
    for sym, ccc, ccc_prior, ccc_change, mcap in rows:
        if ccc < CCC_LOW:
            bucket = "low"
        elif ccc <= CCC_HIGH:
            bucket = "mid"
        else:
            bucket = "high"

        if ccc_prior is not None and ccc_change is not None:
            direction = "decreasing" if ccc_change < 0 else "increasing"
        else:
            direction = "unknown"

        result[sym] = {
            "ccc": ccc,
            "ccc_prior": ccc_prior,
            "ccc_change": ccc_change,
            "bucket": bucket,
            "direction": direction,
            "mcap": mcap,
        }

    return low_ccc_rows(result) if figures else result


def get_price(con, symbol, target_date, offset_days=0):
    """Get adjusted close on or just after target_date + offset_days."""
    shifted = target_date + timedelta(days=offset_days)
    target_epoch = utc_epoch(shifted)
    end_epoch = utc_epoch(shifted + timedelta(days=10))
    row = con.execute("""
        SELECT adjClose FROM prices_cache
        WHERE symbol = ? AND trade_epoch >= ? AND trade_epoch <= ?
        ORDER BY trade_epoch ASC, adjClose DESC NULLS LAST LIMIT 1
    """, [symbol, target_epoch, end_epoch]).fetchone()
    return row[0] if row else None


def compute_portfolio_return(con, portfolio, entry_date, exit_date,
                             use_costs=True, verbose=False, offset_days=1, priced=None):
    """Compute equal-weighted return for a portfolio."""
    if not portfolio:
        return 0.0, 0, 0

    symbol_returns = []
    for sym, info in portfolio.items():
        if priced is not None:
            # --exit-method ltp/both: (entry, exit) maps priced once per period.
            ep, xp = priced[0].get(sym), priced[1].get(sym)
        else:
            ep = get_price(con, sym, entry_date, offset_days=offset_days)
            xp = get_price(con, sym, exit_date, offset_days=offset_days)
        symbol_returns.append((sym, ep, xp, info["mcap"]))

    clean, skipped = filter_returns(symbol_returns, verbose=verbose)

    if not clean:
        return 0.0, 0, len(skipped)

    returns = []
    for sym, raw_ret, mcap in clean:
        if use_costs:
            cost = tiered_cost(mcap)
            net_ret = apply_costs(raw_ret, cost)
        else:
            net_ret = raw_ret
        returns.append(net_ret)

    mean_ret = sum(returns) / len(returns)
    return mean_ret, len(returns), len(skipped)


def run_backtest(con, rebalance_dates, mktcap_min, use_costs=True, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", ltp=None, exit_method="drop", guard=None):
    """Run the full CCC backtest with four portfolio tracks."""
    print(f"Phase 2: Running annual backtest "
          f"({rebalance_dates[0].year}-{rebalance_dates[-1].year})...")
    periods = []

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]

        scored = screen_stocks(con, entry_date, mktcap_min, offset_days=offset_days, guard=guard)
        if not scored:
            if verbose:
                print(f"  {entry_date.year}: No scored stocks found, skipping")
            continue

        # Split into portfolios
        low = {s: v for s, v in scored.items() if v["bucket"] == "low"}
        mid = {s: v for s, v in scored.items() if v["bucket"] == "mid"}
        high = {s: v for s, v in scored.items() if v["bucket"] == "high"}
        low_decreasing = {s: v for s, v in scored.items()
                          if v["bucket"] == "low" and v["direction"] == "decreasing"}
        tracks = [("low", low), ("mid", mid), ("high", high), ("low_decreasing", low_decreasing)]

        # Price once per period. The floor reads ENTRY prices only: never exits, never LTP fills.
        eps = {s: get_price(con, s, entry_date, offset_days=offset_days) for s in scored}
        xps = {s: get_price(con, s, exit_date, offset_days=offset_days) for s in scored}
        # min_entry_price=1.0 is the filter_returns default this topic runs with.
        buyable = {name: entry_buyable_prices(list(p), eps, 1.0) for name, p in tracks}
        cash = {name for name, _ in tracks if buyable[name] < MIN_BUCKET_STOCKS}

        ltp_fill = {}
        if ltp:
            # low/mid/high partition scored: ONE LTP query per period, invested buckets only
            # (low_decreasing is inside low, so it is invested only if low is).
            held = [s for s, v in scored.items() if v["bucket"] not in cash]
            ltp_fill = ltp.fill(held, eps, xps, entry_date, exit_date,
                                offset_days=offset_days, min_entry_price=1.0)
        xps_ltp = {**xps, **ltp_fill}

        # Compute returns for each track
        track_data = {}
        audit = {}
        for name, portfolio in tracks:
            if name in cash:
                track_data[name] = {"return": 0.0, "count": 0, "skipped": 0}
                if ltp:
                    audit[name] = {"missing": 0, "filled": []}
                continue
            ret, cnt, skip = compute_portfolio_return(
                con, portfolio, entry_date, exit_date,
                use_costs=use_costs, verbose=verbose, offset_days=offset_days,
                priced=(eps, xps_ltp if exit_method == "ltp" else xps)
            )
            track_data[name] = {"return": ret, "count": cnt, "skipped": skip}
            if ltp:
                if exit_method == "both" and portfolio:
                    ret_ltp, cnt_ltp, _ = compute_portfolio_return(
                        con, portfolio, entry_date, exit_date,
                        use_costs=use_costs, offset_days=offset_days, priced=(eps, xps_ltp)
                    )
                    track_data[name].update({"return_ltp": ret_ltp, "count_ltp": cnt_ltp})
                miss = [s for s in portfolio if xps[s] is None and entry_usable(eps[s], 1.0)]
                audit[name] = {"missing": len(miss), "filled": [s for s in miss if s in ltp_fill]}

        # Benchmark (local index or SPY)
        spy_ret = get_benchmark_return(con, benchmark_symbol, entry_date, exit_date,
                                       offset_days=offset_days)

        periods.append({
            "year": entry_date.year,
            "entry": entry_date.isoformat(),
            "exit": exit_date.isoformat(),
            "low_return": track_data["low"]["return"],
            "mid_return": track_data["mid"]["return"],
            "high_return": track_data["high"]["return"],
            "low_decreasing_return": track_data["low_decreasing"]["return"],
            "spy_return": spy_ret,
            "low_count": track_data["low"]["count"],
            "mid_count": track_data["mid"]["count"],
            "high_count": track_data["high"]["count"],
            "low_decreasing_count": track_data["low_decreasing"]["count"],
            "total_count": sum(
                track_data[t]["count"] for t in ["low", "mid", "high"]
            ),
            # Entry funnel per bucket: screened >= buyable >= count; cash iff buyable < MIN_BUCKET_STOCKS.
            **{f"{name}_screened": len(p) for name, p in tracks},
            **{f"{name}_buyable": buyable[name] for name, _ in tracks},
        })
        if exit_method == "both":
            periods[-1].update({f"{t}_{k}": v for t, d in track_data.items()
                                for k, v in d.items() if k.endswith("_ltp")})
        if ltp:
            periods[-1]["ltp_audit"] = audit

        if verbose:
            s = track_data
            spy_pct = spy_ret * 100 if spy_ret else 0
            f = lambda t: (f"CASH ({buyable[t]} buyable)" if t in cash
                           else f"{s[t]['return']*100:+.1f}% ({s[t]['count']})")
            print(f"  {entry_date.year}: Low={f('low')}, Mid={f('mid')}, High={f('high')}, "
                  f"Low+Dec={f('low_decreasing')}, SPY={spy_pct:+.1f}%")

    print(f"Phase 2 complete: {len(periods)} annual periods.\n")
    return periods


def build_output(periods, universe_name, risk_free_rate, periods_per_year):
    """Build output dict with all tracks + analysis."""
    valid = [p for p in periods if p["spy_return"] is not None]
    n = len(valid)
    if n == 0:
        return {"universe": universe_name, "error": "No valid periods"}

    spy_returns = [p["spy_return"] for p in valid]

    def rnd(v, d=3):
        return round(v, d) if v is not None else None

    results = {}
    for track, key in [("low", "low_return"), ("mid", "mid_return"),
                       ("high", "high_return"),
                       ("low_decreasing", "low_decreasing_return"),
                       ("spy", "spy_return")]:
        rets = [p[key] for p in valid]
        m = _compute_metrics(rets, spy_returns, periods_per_year,
                             risk_free_rate=risk_free_rate)
        pm = m["portfolio"]

        results[track] = {
            "cagr": round(pm["cagr"] * 100, 2),
            "total_return": round(pm["total_return"] * 100, 2),
            "volatility": round(pm["annualized_volatility"] * 100, 2),
            "sharpe": rnd(pm["sharpe_ratio"]),
            "sortino": rnd(pm["sortino_ratio"]),
            "calmar": rnd(pm["calmar_ratio"]),
            "max_drawdown": round(pm["max_drawdown"] * 100, 1),
            "var_95": round(pm["var_95"] * 100, 1) if pm["var_95"] is not None else None,
            "pct_negative_years": round(pm["pct_negative_periods"] * 100, 0),
            "max_consecutive_losses": pm["max_consecutive_losses"],
        }

        # Comparison metrics for key tracks
        if track in ("low", "low_decreasing"):
            c = m["comparison"]
            results[f"{track}_vs_spy"] = {
                "excess_cagr": round(c["excess_cagr"] * 100, 2),
                "information_ratio": rnd(c["information_ratio"]),
                "tracking_error": (round(c["tracking_error"] * 100, 2)
                                   if c["tracking_error"] is not None else None),
                "up_capture": (round(c["up_capture"] * 100, 1)
                               if c["up_capture"] is not None else None),
                "down_capture": (round(c["down_capture"] * 100, 1)
                                 if c["down_capture"] is not None else None),
                "beta": rnd(c["beta"]),
                "alpha": (round(c["alpha"] * 100, 2)
                          if c["alpha"] is not None else None),
            }

    # Decade breakdown
    decades = {}
    for p in valid:
        yr = p["year"]
        if yr < 2005:
            d = "2000-04"
        elif yr < 2010:
            d = "2005-09"
        elif yr < 2015:
            d = "2010-14"
        elif yr < 2020:
            d = "2015-19"
        else:
            d = "2020-25"

        if d not in decades:
            decades[d] = {"low": [], "high": [], "spy": []}
        decades[d]["low"].append(p["low_return"])
        decades[d]["high"].append(p["high_return"])
        decades[d]["spy"].append(p["spy_return"])

    decade_results = []
    for d in ["2000-04", "2005-09", "2010-14", "2015-19", "2020-25"]:
        if d in decades:
            l_avg = sum(decades[d]["low"]) / len(decades[d]["low"]) * 100
            h_avg = sum(decades[d]["high"]) / len(decades[d]["high"]) * 100
            spy_avg = sum(decades[d]["spy"]) / len(decades[d]["spy"]) * 100
            decade_results.append({
                "period": d,
                "low_return": round(l_avg, 1),
                "high_return": round(h_avg, 1),
                "spread": round(l_avg - h_avg, 1),
                "spy_return": round(spy_avg, 1),
            })

    # Aggregate
    low_high_spread = results["low"]["cagr"] - results["high"]["cagr"]
    low_vs_spy_cagr = results["low"]["cagr"] - results["spy"]["cagr"]

    # Per bucket: over invested periods only (the cash predicate's complement); total: all n.
    inv = {t: [p[f"{t}_count"] for p in valid if p[f"{t}_buyable"] >= MIN_BUCKET_STOCKS]
           for t in TRACKS}
    avg_low, avg_mid, avg_high, avg_low_dec = (
        sum(inv[t]) / len(inv[t]) if inv[t] else 0 for t in TRACKS)
    avg_total = sum(p["total_count"] for p in valid) / n

    # Over `valid`, like every other count here. The floor decides cash, not count == 0:
    # an invested bucket whose names all lost their exit price also holds 0.
    cash = {t: sum(1 for p in valid if p[f"{t}_buyable"] < MIN_BUCKET_STOCKS) for t in TRACKS}

    output = {
        "universe": universe_name,
        "period": f"{valid[0]['year']}-{valid[-1]['year'] + 1} ({n} years)",
        "rebalancing": "annual (April 1)",
        "weighting": "equal weight",
        "transaction_costs": "0.1-0.5% per trade (size-tiered)",
        "sector_exclusions": "Financial Services",
        "ccc_thresholds": {"low": f"< {CCC_LOW} days", "high": f"> {CCC_HIGH} days"},
        "portfolios": {
            "low_ccc": results["low"],
            "mid_ccc": results["mid"],
            "high_ccc": results["high"],
            "low_decreasing": results["low_decreasing"],
            "sp500": results["spy"],
        },
        "spread_cagr": round(low_high_spread, 2),
        "low_vs_spy": round(low_vs_spy_cagr, 2),
        "avg_stock_counts": {
            "low": round(avg_low, 0),
            "mid": round(avg_mid, 0),
            "high": round(avg_high, 0),
            "low_decreasing": round(avg_low_dec, 0),
            "total": round(avg_total, 0),
        },
        "min_stocks": MIN_BUCKET_STOCKS,
        # Per bucket, cash + invested == n (the periods counted in `period`).
        "cash_periods": {
            "low": cash["low"],
            "mid": cash["mid"],
            "high": cash["high"],
            "low_decreasing": cash["low_decreasing"],
        },
        "invested_periods": {
            "low": n - cash["low"],
            "mid": n - cash["mid"],
            "high": n - cash["high"],
            "low_decreasing": n - cash["low_decreasing"],
        },
        "decade_breakdown": decade_results,
    }

    if "low_vs_spy" in results:
        output["low_vs_spy_detail"] = results["low_vs_spy"]
    if "low_decreasing_vs_spy" in results:
        output["low_decreasing_vs_spy"] = results["low_decreasing_vs_spy"]

    # Period-level data for charts
    output["annual_returns"] = [
        {
            "year": p["year"],
            "low": round(p["low_return"] * 100, 2),
            "mid": round(p["mid_return"] * 100, 2),
            "high": round(p["high_return"] * 100, 2),
            "low_decreasing": round(p["low_decreasing_return"] * 100, 2),
            "spy": round(p["spy_return"] * 100, 2),
            "low_count": p["low_count"],
            "mid_count": p["mid_count"],
            "high_count": p["high_count"],
            "low_decreasing_count": p["low_decreasing_count"],
            **{f"{t}_{k}": p[f"{t}_{k}"] for t in TRACKS for k in ("screened", "buyable")},
            # --exit-method both only: the LTP book next to the drop book.
            **{f"{t}_ltp": round(p[f"{t}_return_ltp"] * 100, 2)
               for t in ("low", "mid", "high", "low_decreasing") if f"{t}_return_ltp" in p},
            **{f"{t}_count_ltp": p[f"{t}_count_ltp"]
               for t in ("low", "mid", "high", "low_decreasing") if f"{t}_count_ltp" in p},
        }
        for p in valid
    ]

    return output


def print_summary(m):
    """Print formatted backtest results."""
    if "error" in m:
        print(f"\nERROR: {m['error']}")
        return

    p = m["portfolios"]
    print("\n" + "=" * 95)
    print(f"CASH CONVERSION CYCLE BACKTEST: {m['universe']}")
    print("=" * 95)
    print(f"Period: {m['period']}")
    print(f"Rebalancing: {m['rebalancing']}")
    print(f"Costs: {m['transaction_costs']}")
    print(f"Excluded: {m['sector_exclusions']}")
    counts = m["avg_stock_counts"]
    print(f"Avg stocks: Low={counts['low']:.0f}, Mid={counts['mid']:.0f}, "
          f"High={counts['high']:.0f}, Low+Dec={counts['low_decreasing']:.0f}, "
          f"Total={counts['total']:.0f}")
    cash = m["cash_periods"]
    if any(cash.values()):
        print(f"Cash periods (<{m['min_stocks']} buyable): Low={cash['low']}, Mid={cash['mid']}, "
              f"High={cash['high']}, Low+Dec={cash['low_decreasing']}")
    print("-" * 95)

    header = (f"{'Portfolio':<22} {'CAGR':>8} {'Vol':>8} {'Sharpe':>8} "
              f"{'Sortino':>8} {'Calmar':>8} {'MaxDD':>8} {'VaR95':>8}")
    print(header)
    print("-" * 95)

    bench_label = m.get("benchmark", {}).get("name", "S&P 500")
    for name, label in [("low_ccc", "Low CCC (<30d)"),
                         ("low_decreasing", "Low + Decreasing"),
                         ("mid_ccc", "Mid CCC (30-90d)"),
                         ("high_ccc", "High CCC (>90d)"),
                         ("sp500", bench_label)]:
        d = p[name]
        sortino = d.get('sortino')
        calmar = d.get('calmar')
        var95 = d.get('var_95')
        s_str = f"{sortino:>8.3f}" if sortino is not None else f"{'N/A':>8}"
        c_str = f"{calmar:>8.3f}" if calmar is not None else f"{'N/A':>8}"
        v_str = f"{var95:>7.1f}%" if var95 is not None else f"{'N/A':>8}"
        sharpe = d.get('sharpe')
        sh_str = f"{sharpe:>8.3f}" if sharpe is not None else f"{'N/A':>8}"
        print(f"{label:<22} {d['cagr']:>7.1f}% {d['volatility']:>7.1f}% "
              f"{sh_str} {s_str} {c_str} "
              f"{d['max_drawdown']:>7.1f}% {v_str}")

    bench_label = m.get("benchmark", {}).get("name", "S&P 500")
    print(f"\nLow-High CCC spread: {m['spread_cagr']:.1f}% per year")
    print(f"Low CCC vs {bench_label}: {m['low_vs_spy']:+.1f}%")

    lvs = m.get("low_vs_spy_detail")
    if lvs:
        print(f"\nLow CCC vs {bench_label}:")
        print(f"  Excess CAGR: {lvs['excess_cagr']:+.2f}%")
        if lvs.get('information_ratio') is not None:
            print(f"  Information Ratio: {lvs['information_ratio']:.3f}")
        if lvs.get('up_capture') is not None:
            print(f"  Up Capture: {lvs['up_capture']:.1f}%  |  "
                  f"Down Capture: {lvs['down_capture']:.1f}%")
        if lvs.get('beta') is not None:
            print(f"  Beta: {lvs['beta']:.3f}  |  Alpha: {lvs['alpha']:+.2f}%")

    if m.get("decade_breakdown"):
        print(f"\n{'Period':<12} {'Low CCC':>10} {'High CCC':>10} "
              f"{'Spread':>10} {bench_label:>10}")
        print("-" * 55)
        for d in m["decade_breakdown"]:
            print(f"{d['period']:<12} {d['low_return']:>9.1f}% "
                  f"{d['high_return']:>9.1f}% "
                  f"{d['spread']:>+9.1f}% {d['spy_return']:>9.1f}%")

    print("=" * 95)


def run_single_exchange(args, preset_name=None, preset_data=None):
    """Run backtest for a single exchange/preset."""
    if preset_data:
        exchanges = preset_data["exchanges"]
        universe_name = preset_data["name"]
    else:
        exchanges, universe_name = resolve_exchanges(
            args,
            default_exchanges=["NYSE", "NASDAQ", "AMEX"],
            default_name="US_MAJOR"
        )

    risk_free_rate = get_risk_free_rate(exchanges, args.risk_free_rate)
    mktcap_threshold = leg_rules(exchanges)["mktcap_min"]
    mktcap_label = (f"{mktcap_threshold/1e9:.0f}B" if mktcap_threshold >= 1e9
                    else f"{mktcap_threshold/1e6:.0f}M")
    use_costs = not args.no_costs
    periods_per_year = 1

    offset_days = 0 if args.no_next_day else 1
    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)
    exec_model = "same-day close (legacy)" if args.no_next_day else "next-day close (MOC)"

    signal_desc = (f"CCC buckets (<{CCC_LOW}d / {CCC_LOW}-{CCC_HIGH}d / >{CCC_HIGH}d), "
                   f"MCap > {mktcap_label} local, excl. financials")
    print_header("CASH CONVERSION CYCLE BACKTEST", universe_name,
                 exchanges, signal_desc)
    print(f"  Portfolios: Low (<{CCC_LOW}d), Mid ({CCC_LOW}-{CCC_HIGH}d), "
          f"High (>{CCC_HIGH}d), Low+Decreasing; cash if <{MIN_BUCKET_STOCKS} buyable")
    print(f"  Rebalancing: Annual (April 1), {BACKTEST_START}-{END_YEAR}")
    print(f"  Costs: {'size-tiered' if use_costs else 'none'}, "
          f"Rf: {risk_free_rate*100:.1f}%")
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    print("=" * 75)

    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)

    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = generate_rebalance_dates(
        BACKTEST_START, END_YEAR, DEFAULT_FREQUENCY, months=DEFAULT_REBALANCE_MONTHS
    )
    t0 = time.time()
    lag = LagRule(LAG_RULES)
    guard = prior_year_guard(
        "non-financial lines above the market-cap floor with a current CCC, before same-security deduplication")
    con = fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=args.verbose, lag=lag)
    if con is None:
        print("No data available.")
        return {"universe": universe_name, "error": "No data"}
    fetch_time = time.time() - t0
    print(f"\nData fetched in {fetch_time:.0f}s")

    t1 = time.time()
    # prices_cache holds only [d, d+11] per rebalance date, so LTP reads remote stock_eod.
    ltp = LtpExits(cr, con, verbose=args.verbose) if args.exit_method != "drop" else None
    periods = run_backtest(con, rebalance_dates, mktcap_threshold,
                           use_costs=use_costs, verbose=args.verbose,
                           offset_days=offset_days, benchmark_symbol=benchmark_symbol,
                           ltp=ltp, exit_method=args.exit_method, guard=guard)
    bt_time = time.time() - t1

    output = build_output(periods, universe_name, risk_free_rate, periods_per_year)
    output.update({"prior_year_guard": guard.block(), "lag_rule": lag.block()})
    output.update({"listing_filter": campaign_listing_label(exchanges), "isin_dedup": True})
    output["benchmark"] = {"symbol": benchmark_symbol, "name": benchmark_name}
    output["execution"] = exec_model
    print_summary(output)
    if ltp and "error" not in output:
        # Headline block = low_ccc with run-wide counts; one sub-block per track with its own counts.
        valid = [p for p in periods if p["spy_return"] is not None]
        block = ltp.results_block(args.exit_method, valid, periods_per_year, risk_free_rate, key="low_return")
        for t in ("low", "mid", "high", "low_decreasing"):
            fills = [{"year": p["year"], "symbol": s} for p in periods for s in p["ltp_audit"][t]["filled"]]
            missing = sum(p["ltp_audit"][t]["missing"] for p in periods)
            sub = {"missing_exits": missing, "ltp_filled": len(fills),
                   "still_missing": missing - len(fills), "fills": fills}
            if args.exit_method == "both":
                m = block if t == "low" else ltp.results_block(
                    "both", valid, periods_per_year, risk_free_rate, key=f"{t}_return")
                sub.update({"drop_portfolio": m["drop_portfolio"], "ltp_portfolio": m["ltp_portfolio"]})
            block[f"{t}_track"] = sub
        output.update({"exit_method": args.exit_method, "ltp": block})

    total_time = time.time() - t0
    print(f"\nTotal time: {total_time:.0f}s "
          f"(fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

    con.close()
    return output


def main():
    parser = argparse.ArgumentParser(
        description="Cash Conversion Cycle backtest"
    )
    add_common_args(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute")
    args = parser.parse_args()

    if args.cloud:
        from cloud_runner import run_backtest_cloud
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = run_backtest_cloud(
            "cash-conversion", args_str=" ".join(cloud_args),
            api_key=args.api_key, base_url=args.base_url, verbose=True
        )
        print(result.get("stdout", ""))
        if result.get("stderr"):
            print(result["stderr"], file=sys.stderr)
        return

    if args.global_bt:
        all_results = {}
        for preset_name, exchanges in GLOBAL_LEGS:
            preset = {"name": EXCHANGE_PRESETS[preset_name]["name"], "exchanges": exchanges}
            print(f"\n{'#' * 80}")
            print(f"# Exchange: {preset['name']} ({preset_name})")
            print(f"{'#' * 80}")
            try:
                output = run_single_exchange(args, preset_name, preset)
                all_results[preset["name"]] = output
            except Exception as e:
                print(f"  ERROR: {e}")
                import traceback
                traceback.print_exc()
                all_results[preset["name"]] = {
                    "universe": preset["name"],
                    "error": str(e),
                }

        # Print comparison summary
        print("\n" + "=" * 100)
        print("EXCHANGE COMPARISON SUMMARY")
        print("=" * 100)
        print(f"{'Exchange':<16} {'Low CAGR':>10} {'High CAGR':>10} "
              f"{'Spread':>10} {'Low+Dec':>10} {'SPY CAGR':>10} "
              f"{'Avg Low':>10} {'Avg Hi':>10}")
        print("-" * 100)
        for name, r in all_results.items():
            if "error" in r:
                print(f"{name:<16} {'ERROR':>10}  {r.get('error', '')[:50]}")
                continue
            p = r["portfolios"]
            avg = r["avg_stock_counts"]
            print(f"{name:<16} {p['low_ccc']['cagr']:>9.1f}% "
                  f"{p['high_ccc']['cagr']:>9.1f}% "
                  f"{r['spread_cagr']:>+9.1f}% "
                  f"{p['low_decreasing']['cagr']:>9.1f}% "
                  f"{p['sp500']['cagr']:>9.1f}% "
                  f"{avg['low']:>10.0f} "
                  f"{avg['high']:>10.0f}")
        print("=" * 100)

        if args.output:
            out_dir = os.path.dirname(args.output) or "."
            os.makedirs(out_dir, exist_ok=True)
            with open(args.output, "w") as f:
                json.dump(all_results, f, indent=2)
            print(f"\nResults saved to {args.output}")
    else:
        output = run_single_exchange(args)

        if args.output:
            out_dir = os.path.dirname(args.output) or "."
            os.makedirs(out_dir, exist_ok=True)
            with open(args.output, "w") as f:
                json.dump(output, f, indent=2)
            print(f"Results saved to {args.output}")


if __name__ == "__main__":
    main()
