#!/usr/bin/env python3
"""Dividend Growth screen: the 30 names a rebalance on the screen's day would pick.

It runs the backtest's own fetch and screen on that one date (backtest.fetch_data_via_api, screen_stocks), with
data checks dc-3 on, so it ranks as the backtest does:
  - Universe: ordinary shares under universe rules ur-5, less the lines its line starts and line ends leave out.
  - Streak: a run of 5 or more calendar years of dividend rises ending the year before the day, under the
    backtest's streak rules (backtest.STREAK_RULE). On any day of a year it reads the year before's dividends.
  - Quality: payout 0 to 80%, free cash flow over 0 and market cap over the leg's threshold (check M's cap_used),
    each from the line's latest FY row readable on the day under lag rule lr-3-listed.
  - Picks: the top 30 by streak, ties to the larger cap_used, then the symbol, one line per security. They come
    before the backtest's entry test and cash rule, which need an entry bar the day doesn't have yet.
One leg at a time. The fetch's progress goes to stderr, the picks to stdout.

Usage:
    python3 dividend-growth/screen.py                     # US (default)
    python3 dividend-growth/screen.py --preset india
    python3 dividend-growth/screen.py --exchange XETRA
    python3 dividend-growth/screen.py --preset us --csv
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens


screen = partial(screens.live_screen, backtest, checks=backtest.DataChecks)


def main():
    screens.live_main(
        screen, "Dividend Growth",
        "a run of yearly dividend rises ending in {year}, payout 0-80%, FCF > 0",
        f"{'MCap (B)':>12} {'Streak':>7}",
        lambda i, s, cap, streak: f"{i:>4}  {s:<14} {cap / 1e9:>12.2f} {streak:>7}",
        universe="ur-5", csv_field="streak")


if __name__ == "__main__":
    main()
