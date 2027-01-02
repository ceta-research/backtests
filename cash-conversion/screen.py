#!/usr/bin/env python3
"""List the Low CCC picks a Cash Conversion Cycle rebalance would make before the entry test and cash rule.

The backtest groups non-financial securities above the leg's market cap floor
by cash conversion cycle (CCC), using annual figures readable under lag rule lr-3-listed
(METHODOLOGY.md, Filing Lag). The screen lists every cycle under 30 days,
shortest first, and marks the Low + Decreasing book.

The backtest rebalances annually on April 1. On another day the screen shows
what a rebalance would pick from that day's filings.

By default the screen uses the leg's latest good day (the latest common day with --global), and its
picks are provisional; --date selects a day before today. How the fetch matches a backtest run, and
what can still differ on a live day: METHODOLOGY.md, Universe Rules.

Usage:
    python3 cash-conversion/screen.py --preset india
    python3 cash-conversion/screen.py --exchange NYSE --date 2015-04-01 --csv
    python3 cash-conversion/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "Cash Conversion Cycle", ("ccc", "ccc_change", "improving"), [
        f"Non-financial lines above the leg's floor with a cycle under {backtest.CCC_LOW} days, "
        "shortest first and one line per security.",
        "ccc_change is the change in days on the year before, which ends 300 to 430 days earlier in the "
        "same currency (N/A with none).",
        "improving is 1 when the cycle fell, the backtest's Low + Decreasing book.",
        "The backtest's Mid and High books are not listed.",
        f"A book with fewer than {backtest.MIN_BUCKET_STOCKS} picks buyable at entry holds cash.",
    ])


if __name__ == "__main__":
    main()
