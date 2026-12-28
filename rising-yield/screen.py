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

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens


def _yield_rules(con, exchanges, verbose):
    yields = backtest.YieldGuard("_".join(exchanges))
    yields.check_hand(con)
    if yields.stale:
        print(f"  WARNING: hand_stale yield entries {yields.stale}")
    return dict(yields=yields, verbose=verbose)


screen = partial(screens.live_screen, backtest, checks=backtest.DataChecks, prepare=_yield_rules)


def main():
    screens.live_main(
        screen, "Rising Dividend Yield",
        "three fiscal years of rising dividend yield with DPS growth, ROE over 10%, payout under 75%",
        f"{'MCap (B)':>12} {'2y rise (pts)':>14}",
        lambda i, s, cap, rise: f"{i:>4}  {s:<14} {cap / 1e9:>12.2f} {rise:>14.2f}",
        universe="ur-6", csv_field="yield_rise_2yr_pct", scale=100)


if __name__ == "__main__":
    main()
