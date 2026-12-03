#!/usr/bin/env python3
"""Dividend Growth screen: the 30 names a rebalance on the screen's day would pick.

It runs the backtest's own fetch and screen on that one date (backtest.fetch_data_via_api, screen_stocks), with
data checks dc-3 on, so it ranks as the backtest does:
  - Universe: ordinary shares under universe rules ur-4, less the lines its line starts and line ends leave out.
  - Streak: a run of 5 or more calendar years of dividend rises ending the year before the day, read under the
    backtest's streak rules (backtest.streak_years: the rise tolerance, the one-off list, re-basing a missed split,
    a factor-only rise counted only where a split explains it). On any day of a year it reads the year before's
    dividends.
  - Quality: payout 0 to 80%, free cash flow over 0 and market cap over the leg's threshold (check M's cap_used),
    each from the line's latest FY row readable on the day under lag rule lr-1.
  - Picks: the top 30 by streak, ties to the larger cap_used, then the symbol, one line per security. They come
    before the backtest's entry test and cash rule, which need an entry bar the day doesn't have yet.
One leg at a time. The fetch's progress goes to stderr, the picks to stdout.

Usage:
    python3 dividend-growth/screen.py                     # US (default)
    python3 dividend-growth/screen.py --preset india
    python3 dividend-growth/screen.py --exchange XETRA
    python3 dividend-growth/screen.py --preset us --csv
"""

import argparse
import contextlib
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cr_client import CetaResearch
from cli_utils import EXCHANGE_PRESETS, get_mktcap_threshold
from data_utils import DataChecks, UniverseRules
from backtest import DATA_CHECKS, UNIVERSE_RULES, fetch_data_via_api, screen_stocks


def screen(client, exchanges, day=None, verbose=False):
    """The picks on day (today in UTC when None) on these exchanges, before the entry test and cash rule:
    [(symbol, cap_used, streak)] in rank order, [] when the leg has no data."""
    day = day or datetime.now(timezone.utc).date()
    mktcap_min = get_mktcap_threshold(exchanges)
    dc, ur = DataChecks("on", DATA_CHECKS), UniverseRules(UNIVERSE_RULES)
    con = fetch_data_via_api(client, exchanges, [day], verbose=verbose, mktcap_min=mktcap_min, dc=dc, ur=ur)
    if con is None:
        return []
    try:
        return screen_stocks(con, day, mktcap_min, dc=dc, ur=ur)
    finally:
        con.close()


def main():
    parser = argparse.ArgumentParser(description="Dividend Growth screen (live): the backtest's 30 picks today, "
                                                 "before its entry test")
    parser.add_argument("--exchange", type=str, help="Exchange code(s), comma-separated (e.g. SHZ,SHH)")
    parser.add_argument("--preset", type=str, choices=sorted(EXCHANGE_PRESETS.keys()), help="Exchange preset")
    parser.add_argument("--api-key", type=str, help="API key (or set CR_API_KEY env var)")
    parser.add_argument("--base-url", type=str)
    parser.add_argument("--csv", action="store_true", help="Output as CSV")
    parser.add_argument("--verbose", action="store_true")
    args = parser.parse_args()

    if args.preset:
        exchanges = EXCHANGE_PRESETS[args.preset]["exchanges"]
    elif args.exchange:
        exchanges = [e.strip().upper() for e in args.exchange.split(",")]
    else:
        exchanges = ["NYSE", "NASDAQ", "AMEX"]

    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    day = datetime.now(timezone.utc).date()
    with contextlib.redirect_stdout(sys.stderr):
        book = screen(cr, exchanges, day, verbose=args.verbose)

    if args.csv:
        print("rank,symbol,market_cap,streak")
        for i, (s, cap, streak) in enumerate(book, 1):
            print(f"{i},{s},{cap},{streak}")
        return
    print(f"Dividend Growth Screen: {', '.join(exchanges)} on {day}")
    print(f"Universe: ordinary shares (universe rules ur-4), market cap over "
          f"{get_mktcap_threshold(exchanges) / 1e9:g}B in the reporting currency (data checks dc-3)")
    print(f"Signal: a run of yearly dividend rises ending in {day.year - 1}, payout 0-80%, FCF > 0\n")
    if not book:
        print("No qualifying stocks found.")
        return
    print(f"{'Rank':>4}  {'Symbol':<14} {'MCap (B)':>12} {'Streak':>7}")
    for i, (s, cap, streak) in enumerate(book, 1):
        print(f"{i:>4}  {s:<14} {cap / 1e9:>12.2f} {streak:>7}")
    print("\nData: Ceta Research (FMP financial data warehouse)")


if __name__ == "__main__":
    main()
