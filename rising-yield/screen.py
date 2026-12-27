#!/usr/bin/env python3
"""Rising Dividend Yield screen: the 30 names a rebalance on the screen's day would pick.

It runs the backtest's own fetch and screen on that one date (backtest.fetch_data_via_api, screen_stocks), with
data checks dc-3 on, so it ranks as the backtest does:
  - Universe: ordinary shares under universe rules ur-6 (load_universe, then the screen's semi-join on its universe
    table), less the lines its line starts and line ends leave out on the day.
  - Rows: each company's latest FY row readable on the day under lag rule lr-3-listed and at most 540 days old, and the two
    fiscal years before it, each 300 to 430 days before the next in the same reporting currency.
  - Signal: three strictly rising dividend yields and a DPS above the year before's; ROE over 10%, payout 0 to 75%;
    market cap over the leg's threshold, read as check M's cap_used, in the reporting currency.
  - Yield rule: each of the three rows passes the backtest's YIELD_REACH and the leg's YIELD_HAND entries.
  - Picks: the top 30 by the two-year yield rise, then the symbol, one line per security. They come before the
    backtest's entry test and cash rule, which need an entry bar the day doesn't have yet: a rebalance then drops a
    pick with no entry price of at least 1.00 and holds cash when fewer than 10 picks pass.
One leg at a time. The fetch's progress goes to stderr, the picks to stdout.

Usage:
    python3 rising-yield/screen.py                     # US (default)
    python3 rising-yield/screen.py --preset india
    python3 rising-yield/screen.py --exchange XETRA
    python3 rising-yield/screen.py --preset us --csv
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
from backtest import DATA_CHECKS, UNIVERSE_RULES, YieldGuard, fetch_data_via_api, screen_stocks


def screen(client, exchanges, day=None, verbose=False):
    """The picks on day (today in UTC when None) on these exchanges, before the entry test and cash rule:
    [(symbol, cap_used, yield_change_2yr)] in rank order, [] when the leg has no data."""
    day = day or datetime.now(timezone.utc).date()
    mktcap_min = get_mktcap_threshold(exchanges)
    dc, ur, yields = DataChecks("on", DATA_CHECKS), UniverseRules(UNIVERSE_RULES), YieldGuard("_".join(exchanges))
    con = fetch_data_via_api(client, exchanges, [day], verbose=verbose, mktcap_min=mktcap_min, dc=dc, ur=ur)
    if con is None:
        return []
    try:
        yields.check_hand(con)
        if yields.stale:
            print(f"  WARNING: hand_stale yield entries {yields.stale}")
        return screen_stocks(con, day, mktcap_min, verbose=verbose, dc=dc, ur=ur, yields=yields)
    finally:
        con.close()


def main():
    parser = argparse.ArgumentParser(description="Rising Dividend Yield screen (live): the backtest's 30 picks "
                                                 "today, before its entry test")
    parser.add_argument("--exchange", type=str,
                        help="Exchange code(s), comma-separated (e.g. SHZ,SHH)")
    parser.add_argument("--preset", type=str, choices=sorted(EXCHANGE_PRESETS.keys()),
                        help="Exchange preset")
    parser.add_argument("--api-key", type=str,
                        help="API key (or set CR_API_KEY env var)")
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

    rows = [(i, s, cap, rise * 100) for i, (s, cap, rise) in enumerate(book, 1)]
    if args.csv:
        print("rank,symbol,market_cap,yield_rise_2yr_pct")
        for r in rows:
            print(",".join(str(v) for v in r))
        return
    print(f"Rising Dividend Yield Screen: {', '.join(exchanges)} on {day}")
    print(f"Universe: ordinary shares (universe rules ur-6), market cap over "
          f"{get_mktcap_threshold(exchanges) / 1e9:g}B in the reporting currency (data checks dc-3)")
    print("Signal: three fiscal years of rising dividend yield with DPS growth, ROE over 10%, payout under 75%\n")
    if not rows:
        print("No qualifying stocks found.")
        return
    print(f"{'Rank':>4}  {'Symbol':<14} {'MCap (B)':>12} {'2y rise (pts)':>14}")
    for i, s, cap, rise in rows:
        print(f"{i:>4}  {s:<14} {cap / 1e9:>12.2f} {rise:>14.2f}")
    print("\nData: Ceta Research (FMP financial data warehouse)")


if __name__ == "__main__":
    main()
