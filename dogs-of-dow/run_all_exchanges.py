#!/usr/bin/env python3
"""
Run Dogs of the Dow backtest across all eligible exchanges.
Aggregates results into a single exchange_comparison.json file.

US uses true Dow 30 membership. Other exchanges use top 30 by market cap.

Usage:
    python3 dogs-of-dow/run_all_exchanges.py --verbose
    python3 dogs-of-dow/run_all_exchanges.py --output dogs-of-dow/results/exchange_comparison.json
"""

import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from cr_client import CetaResearch
from data_utils import query_parquet, get_prices, generate_rebalance_dates, get_local_benchmark, LtpExits, add_exit_method_arg, LagRule
from data_utils import campaign_listing_label
from metrics import compute_metrics, compute_annual_returns, period_accounting
from costs import tiered_cost, apply_costs
from cli_utils import get_risk_free_rate, get_mktcap_threshold, REGIONAL_RISK_FREE_RATES

from backtest import (
    fetch_data_via_api, run_backtest, is_us_exchange, size_excluded,
    DOGS_COUNT, BLUECHIP_COUNT, MIN_STOCKS, DEFAULT_FREQUENCY, LAG_RULES,
)

# Exchanges to test — ordered by expected data quality
# Excluded exchanges (see DATA_QUALITY_ISSUES.md):
#   ASX, SAO — broken adjClose (unadjusted stock splits, >1000x price ratios)
EXCHANGE_CONFIGS = [
    {"name": "US_MAJOR", "exchanges": ["NYSE", "NASDAQ", "AMEX"]},
    {"name": "BSE", "exchanges": ["BSE"]},
    {"name": "NSE", "exchanges": ["NSE"]},
    {"name": "XETRA", "exchanges": ["XETRA"]},
    {"name": "HKSE", "exchanges": ["HKSE"]},
    {"name": "SHZ", "exchanges": ["SHZ"]},
    {"name": "SHH", "exchanges": ["SHH"]},
    {"name": "KSC", "exchanges": ["KSC"]},
    {"name": "TSX", "exchanges": ["TSX", "TSXV"]},
    {"name": "SET", "exchanges": ["SET"]},
    {"name": "TAI", "exchanges": ["TAI"]},
    {"name": "STO", "exchanges": ["STO"]},
    {"name": "SIX", "exchanges": ["SIX"]},
    {"name": "JPX", "exchanges": ["JPX"]},
    {"name": "LSE", "exchanges": ["LSE"]},
    {"name": "JNB", "exchanges": ["JNB"]},
    {"name": "SAU", "exchanges": ["SAU"]},
]


def main():
    import argparse
    parser = argparse.ArgumentParser(description="Run Dogs of the Dow backtest on all exchanges")
    parser.add_argument("--output", type=str, default="dogs-of-dow/results/exchange_comparison.json")
    parser.add_argument("--verbose", "-v", action="store_true")
    parser.add_argument("--api-key", type=str)
    parser.add_argument("--base-url", type=str)
    parser.add_argument("--no-costs", action="store_true")
    parser.add_argument("--frequency", type=str, default=DEFAULT_FREQUENCY)
    add_exit_method_arg(parser)
    args = parser.parse_args()

    freq_map = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}
    periods_per_year = freq_map[args.frequency]
    use_costs = not args.no_costs

    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)

    all_results = {}
    total_start = time.time()

    for config in EXCHANGE_CONFIGS:
        name = config["name"]
        exchanges = config["exchanges"]
        risk_free_rate = get_risk_free_rate(exchanges)
        mktcap_threshold = get_mktcap_threshold(exchanges)
        use_dow = is_us_exchange(exchanges)

        strategy_label = "Dogs of the Dow" if use_dow else "High Yield Blue Chips"

        print(f"\n{'='*65}")
        print(f"  {name} ({', '.join(exchanges)}) — {strategy_label}")
        print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
        print(f"{'='*65}")

        benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)

        try:
            t0 = time.time()
            rebalance_dates = generate_rebalance_dates(2000, 2025, args.frequency)
            lag = LagRule(LAG_RULES)
            con = fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=args.verbose, lag=lag)

            if con is None:
                print(f"  SKIPPED: No data for {name}")
                all_results[name] = {"status": "no_data"}
                continue

            ltp = LtpExits(cr, con, verbose=args.verbose) if args.exit_method != "drop" else None
            results = run_backtest(con, rebalance_dates, use_dow=use_dow,
                                    use_costs=use_costs, verbose=args.verbose,
                                    mktcap_min=mktcap_threshold,
                                    offset_days=1,
                                    benchmark_symbol=benchmark_symbol,
                                    ltp=ltp, exit_method=args.exit_method)

            valid = [r for r in results if r["portfolio_return"] is not None and r["spy_return"] is not None]
            if not valid:
                print(f"  SKIPPED: No valid periods for {name}")
                all_results[name] = {"status": "no_valid_periods"}
                con.close()
                continue

            port_returns = [r["portfolio_return"] for r in valid]
            spy_returns = [r["spy_return"] for r in valid]

            metrics = compute_metrics(port_returns, spy_returns, periods_per_year,
                                      risk_free_rate=risk_free_rate)

            p = metrics["portfolio"]
            b = metrics["benchmark"]
            c = metrics["comparison"]

            # B006: the counting SCOPE here was already right (the full run, not
            # just the benchmark-priced subset). What was wrong was the
            # derivation below, which subtracted this full-window count from
            # len(valid). `executed` refines `results` by dropping trailing
            # stubs the strategy never ran.
            executed = [r for r in results if r["portfolio_return"] is not None]
            cash_periods = sum(1 for r in executed if r["stocks_held"] == 0)
            invested = [r["stocks_held"] for r in executed if r["stocks_held"] > 0]
            avg_stocks = sum(invested) / len(invested) if invested else 0

            period_dates = [r["rebalance_date"] for r in valid]
            annual = compute_annual_returns(port_returns, spy_returns, period_dates, periods_per_year)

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

            exchange_result = {
                "universe": name,
                "exchanges": exchanges,
                "strategy": strategy_label,
                "benchmark_symbol": benchmark_symbol,
                "benchmark_name": benchmark_name,
                "execution": "Next-day close (MOC)",
                # B006: n_periods, total_rebalances, cash_periods,
                # invested_periods and the window-provenance block. No key below
                # may re-declare one of these -- gate 8 enforces that.
                **period_accounting(executed, valid, cash_periods,
                                    universe_name=name,
                                    benchmark_symbol=benchmark_symbol),
                "years": round(len(valid) / periods_per_year, 1),
                "frequency": args.frequency,
                "listing_filter": campaign_listing_label(exchanges),
                "isin_dedup": True,
                "lag_rule": lag.block(),
                **({} if use_dow else {"size_excluded": size_excluded(con, rebalance_dates, mktcap_threshold, offset_days=1)}),
                "avg_stocks_when_invested": round(avg_stocks, 1),
                **({"exit_method": args.exit_method,
                    "ltp": ltp.results_block(args.exit_method, valid, periods_per_year, risk_free_rate)} if ltp else {}),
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
                "status": "completed",
                "elapsed_seconds": round(time.time() - t0, 1),
            }

            all_results[name] = exchange_result
            con.close()

            # Print summary
            cagr = exchange_result["portfolio"]["cagr"]
            spy_cagr = exchange_result["spy"]["cagr"]
            sharpe = exchange_result["portfolio"]["sharpe_ratio"]
            max_dd = exchange_result["portfolio"]["max_drawdown"]
            print(f"\n  CAGR: {cagr}% (SPY: {spy_cagr}%), Sharpe: {sharpe}, "
                  f"MaxDD: {max_dd}%, Cash: {cash_periods}/{len(executed)}, "
                  f"Avg stocks: {avg_stocks:.0f}")

        except Exception as e:
            print(f"  ERROR: {name} failed: {e}")
            import traceback
            traceback.print_exc()
            all_results[name] = {"status": "error", "error": str(e)}

    # Save aggregated results
    os.makedirs(os.path.dirname(args.output) if os.path.dirname(args.output) else ".", exist_ok=True)
    with open(args.output, "w") as f:
        json.dump(all_results, f, indent=2)

    total_time = time.time() - total_start
    print(f"\n{'='*65}")
    print(f"  ALL EXCHANGES COMPLETE ({total_time:.0f}s)")
    print(f"  Results saved to {args.output}")
    print(f"{'='*65}")

    # Print comparison table
    print(f"\n{'Exchange':<12} {'CAGR':>8} {'SPY':>8} {'Excess':>8} {'Sharpe':>8} {'MaxDD':>8} {'Cash':>6} {'Stocks':>7}")
    print("-" * 75)
    for name, r in sorted(all_results.items(), key=lambda x: x[1].get("portfolio", {}).get("cagr", 0) or 0, reverse=True):
        if r.get("status") != "completed":
            print(f"{name:<12} {'SKIPPED':>8} ({r.get('status', 'unknown')})")
            continue
        p = r["portfolio"]
        sharpe_str = f"{p['sharpe_ratio']:>8.3f}" if p.get('sharpe_ratio') is not None else f"{'N/A':>8}"
        print(f"{name:<12} {p['cagr']:>7.1f}% {r['spy']['cagr']:>7.1f}% "
              f"{r['excess_cagr']:>+7.1f}% {sharpe_str} "
              f"{p['max_drawdown']:>7.1f}% "
              f"{r['cash_periods']:>5}/{r.get('total_rebalances') or r['n_periods']:<1} "
              f"{r['avg_stocks_when_invested']:>5.0f}")
        # B006: the cash count is over every rebalance the strategy ran, so it
        # is paired with total_rebalances above, never with n_periods (which
        # counts only benchmark-priced periods). The two are different
        # populations and the design's rule is that they are never related.
        # Gate 9 cannot see this shape -- it is an f-string slash, not a
        # division -- so it stayed wrong while the gate reported all clean.
        if r.get("window_truncated"):
            print(f"{'':<12} MEASURED {r.get('window_label')}")


if __name__ == "__main__":
    main()
