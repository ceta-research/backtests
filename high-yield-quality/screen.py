#!/usr/bin/env python3
"""High Yield + Quality screen: the 30 names a rebalance on the screen's day would pick.

It runs the backtest's own fetch and screen on that one date (backtest.fetch_data_via_api, screen_stocks), so it
ranks as the backtest does:
  - Signal: dividend yield from 4% to 15%, ROE over 8%, free cash flow over 0, D/E from 0 to under 2.0, payout
    over 0 and under 80%, market cap over the exchange's floor (cli_utils.get_mktcap_threshold).
  - Each figure comes from the latest FY row in financial_ratios, key_metrics or cash_flow_statement
    readable by the screen's day under lag rule lr-3-listed.
  - Picks: the top 30 by dividend yield, ties to the symbol. They come before the backtest's entry test and cash
    rule (fewer than 10 buyable names), which need an entry bar the day doesn't have yet.
The fetch's progress goes to stderr, the picks to stdout.

Usage:
    python3 high-yield-quality/screen.py                     # US (default)
    python3 high-yield-quality/screen.py --preset india
    python3 high-yield-quality/screen.py --exchange XETRA
"""

import argparse
import contextlib
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cr_client import CetaResearch
from cli_utils import add_common_args, resolve_exchanges, get_mktcap_threshold
from backtest import (DIVIDEND_YIELD_MIN, DIVIDEND_YIELD_MAX, ROE_MIN, DE_MAX, PAYOUT_MAX,
                      fetch_data_via_api, screen_stocks)


def screen(client, exchanges, day=None, verbose=False):
    """The picks on day (today in UTC when None) on these exchanges, before the entry test and cash rule:
    [(symbol, dividend_yield, market_cap)] in rank order, [] when no profile line is on these exchanges."""
    day = day or datetime.now(timezone.utc).date()
    mktcap_min = get_mktcap_threshold(exchanges)
    con = fetch_data_via_api(client, exchanges, [day], verbose=verbose, prices=False)
    if con is None:
        return []
    try:
        return screen_stocks(con, day, mktcap_min)
    finally:
        con.close()


def main():
    parser = argparse.ArgumentParser(description="High Yield + Quality screen (live): the backtest's 30 picks "
                                                 "today, before its entry test")
    add_common_args(parser)
    args = parser.parse_args()
    exchanges, universe_name = resolve_exchanges(args)

    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    day = datetime.now(timezone.utc).date()
    with contextlib.redirect_stdout(sys.stderr):
        book = screen(cr, exchanges, day, verbose=args.verbose)

    print(f"High Yield + Quality Screen: {universe_name} on {day}")
    print(f"Signal: yield {DIVIDEND_YIELD_MIN*100:.0f}% to {DIVIDEND_YIELD_MAX*100:.0f}%, "
          f"ROE > {ROE_MIN*100:.0f}%, FCF > 0, D/E 0 to < {DE_MAX}, payout 0 to < {PAYOUT_MAX*100:.0f}%, "
          f"market cap > {get_mktcap_threshold(exchanges) / 1e9:g}B local, "
          "latest FY rows readable by the day under lag rule lr-3-listed\n")
    if not book:
        print("No qualifying stocks found.")
        return
    print(f"{'Rank':>4}  {'Symbol':<14} {'Yield':>8} {'MCap (B)':>12}")
    for i, (s, dy, cap) in enumerate(book, 1):
        print(f"{i:>4}  {s:<14} {dy * 100:>7.2f}% {cap / 1e9:>12.2f}")
    print("\nData: Ceta Research (FMP financial data warehouse)")


if __name__ == "__main__":
    main()
