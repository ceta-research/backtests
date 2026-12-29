"""Rebalance and report one leg of a RunWindow backtest.

Topics bind their own selector and rules, and supply their output builder and rule
blocks. The two cost conventions share the same entry test and booked returns.
"""
import json
import os
import time
from contextlib import closing

import known_defects
from costs import TradeWalk, apply_costs, tiered_cost
from data_utils import (DataChecks, LtpExits, RunWindow, campaign_listing_label, entry_buyable,
                        entry_usable, filter_returns, with_partial_year)
from metrics import compute_metrics, format_metrics


def _six(value):
    return round(value, 6) if value is not None else None


def run_periods(con, rebalance_dates, mktcap_min, use_costs, verbose, offset_days, benchmark_symbol, ltp,
                win, exit_method, dc, *, select, get_prices, get_benchmark_return, cfg, MIN_STOCKS,
                MIN_ENTRY_PRICE, fx=1.0, trades=False, unpriced_names=True, average=None,
                expansion=False, benchmark_label="bench"):
    """Build the period rows. select returns ranked (symbol, cap, *figures) rows, or an expansion
    signal and those rows. average supplies an optional result key, precision and verbose format.
    Only entry prices decide cash. The optional second book uses LTP fills without recording
    the same hand event twice. Window checks always see the unfilled prices."""
    results = []
    dc = dc if dc is not None else DataChecks("uncapped", cfg)
    win = win if win is not None else RunWindow.typed()
    walk = TradeWalk.for_run(exit_method, use_costs) if trades else TradeWalk()

    for entry_date, exit_date in zip(rebalance_dates, rebalance_dates[1:]):
        x_off = win.exit_offset(exit_date, offset_days)
        picks = select(con, entry_date, mktcap_min, offset_days=offset_days, dc=dc)
        signal, portfolio = picks if expansion else ({}, picks)
        bench_return = get_benchmark_return(
            con, benchmark_symbol, entry_date, exit_date, offset_days=offset_days, exit_offset_days=x_off)
        # Typed-year reruns reproduce the original files, including unrounded cash rows.
        cash_benchmark = bench_return if win.legacy else _six(bench_return)
        detail = ""
        if expansion:
            ratio = signal["expansion_ratio"]
            signal = {**signal, "expansion_ratio": round(ratio, 3)}
            detail = f" (exp={ratio:.1%})"

        active = signal.get("signal_active", True)
        if not active or len(portfolio) < MIN_STOCKS:
            if not active:
                reason = f"exp_ratio={ratio:.1%}"
                message = f"CASH (expansion={ratio:.1%}, n={signal['n_signal_stocks']})"
            elif expansion:
                reason = f"only {len(portfolio)} qualified with revenue growth > 0"
                message = f"CASH ({len(portfolio)} < {MIN_STOCKS} min)"
            else:
                reason = f"{len(portfolio)} passed" + (f", need {MIN_STOCKS}" if trades else "")
                message = f"{len(portfolio)} passed (< {MIN_STOCKS}), CASH"
            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": cash_benchmark,
                "stocks_held": 0,
                "screened": len(portfolio) if active else None,
                "entry_buyable": None,
                **({"entry_unpriced": None} if unpriced_names else {}),
                "min_stocks": MIN_STOCKS,
                **signal,
                **dc.row(entry_date, screened=active, priced=False, signal=expansion),
                "holdings": f"CASH ({reason})",
            })
            walk.cash()
            if verbose:
                print(f"    {entry_date}: {message}")
            continue

        symbols = [p[0] for p in portfolio]
        entry_prices = get_prices(con, symbols, entry_date, offset_days=offset_days)
        exit_prices = get_prices(con, symbols, exit_date, offset_days=x_off)
        symbol_data = [(s, entry_prices.get(s), exit_prices.get(s), mc) for s, mc, *_ in portfolio]
        unpriced = sorted(s for s in symbols if not entry_usable(entry_prices.get(s), MIN_ENTRY_PRICE))
        buyable = entry_buyable(symbol_data, min_entry_price=MIN_ENTRY_PRICE)
        ltp_fill = (ltp.fill(symbols, entry_prices, exit_prices, entry_date, exit_date,
                             offset_days=offset_days, min_entry_price=MIN_ENTRY_PRICE)
                    if ltp and buyable >= MIN_STOCKS else {})
        exit_ltp = {**exit_prices, **ltp_fill}

        def book(xmap, verbose=verbose, record=True):
            clean, _ = filter_returns([(s, ep, xmap.get(s), mc) for s, ep, _, mc in symbol_data],
                                      min_entry_price=MIN_ENTRY_PRICE, max_single_return=None, verbose=verbose)
            clean = dc.hand(clean, entry_date, exit_date, filled=ltp_fill, record=record)
            rates = {s: tiered_cost(mc, fx_per_usd=fx) if use_costs else None for s, _, mc in clean}
            if trades:
                return clean, [rr for _, rr, _ in clean], rates
            return clean, [apply_costs(rr, rates[s]) if use_costs else rr for s, rr, _ in clean], None

        booked = exit_ltp if exit_method == "ltp" else exit_prices
        clean, returns, rates = book(booked)
        if buyable < MIN_STOCKS:
            dc.prices(con, entry_date, exit_date, symbol_data, offset_days, MIN_ENTRY_PRICE, held=False,
                      exit_offset_days=x_off)
            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": cash_benchmark,
                "stocks_held": 0,
                "screened": len(portfolio),
                "entry_buyable": buyable,
                **({"entry_unpriced": unpriced} if unpriced_names else {}),
                "min_stocks": MIN_STOCKS,
                **signal,
                **dc.row(entry_date, screened=True, priced=True, signal=expansion),
                "holdings": f"CASH ({buyable} buyable at entry of {len(portfolio)} screened)",
            })
            walk.cash()
            if verbose:
                print(f"    {entry_date}: only {buyable} of {len(portfolio)} screened "
                      f"names were buyable at entry (< {MIN_STOCKS}), CASH")
            continue

        port_return = sum(returns) / len(returns) if returns else 0.0
        figures = {}
        if average:
            key, digits, label = average
            mean = sum(p[2] for p in portfolio) / len(portfolio)
            figures[key] = round(mean, digits)
            detail = label.format(mean)
        dc.prices(con, entry_date, exit_date, symbol_data, offset_days, MIN_ENTRY_PRICE, held=True,
                  exit_offset_days=x_off)
        results.append({
            "rebalance_date": entry_date.isoformat(),
            "exit_date": exit_date.isoformat(),
            "portfolio_return": round(port_return, 6),
            "spy_return": _six(bench_return),
            "stocks_held": len(returns),
            "screened": len(portfolio),
            "entry_buyable": buyable,
            **({"entry_unpriced": unpriced} if unpriced_names else {}),
            "min_stocks": MIN_STOCKS,
            **signal,
            **dc.row(entry_date, screened=True, priced=True, signal=expansion),
            **figures,
            "holdings": ",".join(sym for sym, _, _ in (clean[:10] if expansion else clean)),
            **dc.holdings_full(con, clean, entry_prices, booked, ltp_fill if exit_method == "ltp" else {},
                               entry_date, exit_date, offset_days, ltp, exit_offset_days=x_off, cost_rates=rates),
        })
        walk.book("portfolio_return", results[-1], clean, rates, port_return)
        if exit_method == "both":
            c_ltp, r_ltp, rates_ltp = book(exit_ltp, verbose=False, record=False)
            mean_ltp = sum(r_ltp) / len(r_ltp) if r_ltp else 0.0
            results[-1].update({"portfolio_return_ltp": round(mean_ltp, 6),
                                "stocks_held_ltp": len(r_ltp), "ltp_filled": sum(1 for s, _, _ in c_ltp if s in ltp_fill)})
            walk.book("portfolio_return_ltp", results[-1], c_ltp, rates_ltp, mean_ltp)
        if verbose:
            note = " before costs" if use_costs and trades else ""
            excess = f"  ex={((port_return - bench_return) * 100):+.1f}%{note}" if bench_return is not None else ""
            print(f"    {entry_date}: {len(returns)} stocks{detail}, port={port_return * 100:.1f}%{note}, "
                  f"{benchmark_label}={bench_return * 100 if bench_return else 0:.1f}%{excess}")

    walk.apply()
    return results


def _print_years(annual, partial_year, benchmark_name, *, label, width=12, bench_width=10, limit=10, rule=42):
    print(f"\n  {'Year':<8} {label:>{width}} {benchmark_name[:limit]:>{bench_width}} {'Excess':>10}")
    print("  " + "-" * rule)
    for ar in with_partial_year(annual, partial_year):
        print(f"  {ar['year']:<8} {ar['portfolio']*100:>{width-1}.1f}% "
              f"{ar['benchmark']*100:>{bench_width-1}.1f}% {ar['excess']*100:>+9.1f}%")


def leg_report(con, report, *args):
    """Read the leg's rule counts and excluded days together after its last fill."""
    return {**report(*args), **known_defects.results_block(con)}


def run_leg(cr, con, exchanges, universe_name, frequency, use_costs, risk_free_rate, verbose, output_path,
            offset_days, exit_method, win, rebalance_dates, mktcap_threshold, benchmark_symbol, benchmark_name,
            t0, *, dc, run_backtest, build_output, report, title, table, ur=None):
    """Run a fetched leg, including the no-data and unpriced cases. report() returns the topic's
    ordered rule blocks. Pass ur for topics on the same-bars check."""
    if con is None:
        print("No data available. Skipping.")
        return None
    with closing(con):
        fetch_time = time.time() - t0
        print(f"\nData fetched in {fetch_time:.0f}s")
        print(f"\nPhase 2: Running {frequency} backtest ({rebalance_dates[0]} to {rebalance_dates[-1]})...")
        t1 = time.time()
        ltp = (LtpExits(cr, con, verbose=verbose, traded_only=dc.on, end_date=win.end_date, cfg=dc.cfg)
               if exit_method != "drop" else None)
        results = run_backtest(con, rebalance_dates, mktcap_threshold, use_costs=use_costs, verbose=verbose,
                               offset_days=offset_days, benchmark_symbol=benchmark_symbol, ltp=ltp,
                               win=win, exit_method=exit_method, dc=dc)
        win.mark(results)
        bt_time = time.time() - t1
        print(f"Backtest completed in {bt_time:.0f}s")
        print(f"  {dc.summary()}")
        blocks = report()
        valid = [r for r in results if r["portfolio_return"] is not None and r["spy_return"] is not None]
        if not valid:
            print("No valid periods. Skipping.")
            return None

        periods_per_year = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}[frequency]
        port_returns = [r["portfolio_return"] for r in valid]
        spy_returns = [r["spy_return"] for r in valid]
        fractions = win.fractions(valid)
        metrics = compute_metrics(port_returns, spy_returns, periods_per_year,
                                  risk_free_rate=risk_free_rate, fractions=fractions)
        print(format_metrics(metrics, title, benchmark_name))
        ltp_block = (ltp.results_block(exit_method, valid, periods_per_year, risk_free_rate, fractions=fractions)
                     if ltp else None)
        if ltp_block:
            dc.annotate_ltp(con, ltp, ltp_block)

        # Cash counts every executed rebalance, including periods with no benchmark price.
        executed = [r for r in results if r["portfolio_return"] is not None]
        cash_periods = sum(1 for r in executed if r["stocks_held"] == 0)
        invested = [r["stocks_held"] for r in executed if r["stocks_held"] > 0]
        avg_stocks = sum(invested) / len(invested) if invested else 0
        print(f"\n  Cash periods: {cash_periods} / {len(executed)}")
        if "signal_active" in results[0]:
            signal_off = sum(1 for r in executed if not r["signal_active"])
            print(f"  Signal OFF (contraction) periods: {signal_off}")
        print(f"  Avg stocks (invested): {avg_stocks:.1f}")
        if "signal_active" in results[0]:
            print("\n  Expansion signal by period:")
            for r in results:
                if r["n_signal_stocks"] > 0:
                    status = "IN" if r["signal_active"] and r["stocks_held"] > 0 else "CASH"
                    print(f"    {r['rebalance_date']}: {status} (exp={r['expansion_ratio']:.1%}, n={r['n_signal_stocks']})")
        annual, partial_year = win.annual(valid, periods_per_year)
        if annual:
            _print_years(annual, partial_year, benchmark_name, **table)
        print(f"\n  Total time: {time.time() - t0:.0f}s (fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

        output = build_output(metrics, annual, valid, results, universe_name,
                              frequency, periods_per_year, cash_periods, avg_stocks)
        output.update({**win.fields(con, benchmark_symbol, valid, periods_per_year, partial_year, offset_days),
                       "listing_filter": campaign_listing_label(exchanges), "isin_dedup": True})
        output["data_checks"] = dc.block()
        output.update(blocks)
        if ur is not None:
            same_bars_block = dc.same_bars(con, results, ur=ur, offset_days=offset_days, isin_dedup=True)
            if same_bars_block:
                output["same_bars"] = same_bars_block
        if ltp_block:
            output.update({"exit_method": exit_method, "ltp": ltp_block})

        if output_path:
            os.makedirs(os.path.dirname(output_path) or ".", exist_ok=True)
            with open(output_path, "w") as f:
                json.dump(output, f, indent=2)
            print(f"\n  Results saved to {output_path}")
        return output
