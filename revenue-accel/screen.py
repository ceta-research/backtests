#!/usr/bin/env python3
"""List the picks a revenue acceleration rebalance would make before the entry test and cash rule.

The backtest ranks up to 30 securities by the largest increase in annual revenue
growth, using the latest positive revenue lag rule lr-3-listed makes readable and
those of the two years before it (METHODOLOGY.md, Filing Lag). Revenue and debt-to-equity (D/E) figures must have
become public in the last five years. Current growth must exceed both 5% and
prior growth. The screen requires return on equity above 10%, nonnegative D/E
below 1.5 and market cap above the leg's floor.

The backtest rebalances annually on April 1. On another day the screen shows
what a rebalance would pick from that day's filings.

By default the screen uses the leg's latest good day (the latest common day with --global), and its
picks are provisional; --date selects a day before today. How the fetch matches a backtest run, and
what can still differ on a live day: METHODOLOGY.md, Universe Rules.

Usage:
    python3 revenue-accel/screen.py --preset india
    python3 revenue-accel/screen.py --exchange NYSE --date 2015-07-01 --csv
    python3 revenue-accel/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "Revenue Acceleration", ("revenue_growth", "prior_growth", "acceleration"), [
        f"Top {backtest.MAX_STOCKS} by largest increase in annual revenue growth, with one line per security.",
        f"Current growth above both prior growth and {backtest.REV_GROWTH_MIN:.0%}, "
        f"ROE > {backtest.ROE_MIN:.0%}, nonnegative D/E < {backtest.DE_MAX:g} "
        "and market cap above the leg's floor.",
        f"The backtest holds cash if fewer than {backtest.MIN_STOCKS} picks are buyable at entry.",
    ])


if __name__ == "__main__":
    main()
