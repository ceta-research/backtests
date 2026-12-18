#!/usr/bin/env python3
"""List stocks trading below their Graham Number before the entry test and cash rule.

The backtest ranks up to 30 securities by lowest price divided by the Graham
Number from the latest annual filing 45 to 540 days old. The price must be
positive and below that figure, and market cap must exceed the leg's floor.
The old screen ranked trailing twelve-month (TTM) P/E times P/B. This one
compares the adjusted close with the Graham Number in the same currency and
quote units.

The annual rebalance falls on January 1. The screen defaults to the latest good
day, common to the 17 markets with --global. Use --date YYYY-MM-DD to see what
a rebalance would pick on another day before today.

A pick must have positive volume and adjusted close on at least one of the
14 days through the screen day or it drops out without replacement. While the
entry window is open, the picks are provisional and recent trading breaks ties
between lines of the same security after the entry price test.

Usage:
    python3 graham-number/screen.py --preset india
    python3 graham-number/screen.py --exchange NYSE --date 2016-01-01 --csv
    python3 graham-number/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "Graham Number", ("price_to_gn",), [
        f"Top {backtest.MAX_STOCKS} by deepest discount to the Graham Number, with one line per security.",
        "Positive adjusted close below the Graham Number in the price's units. "
        "Market cap above the leg's floor.",
        f"The backtest holds cash if fewer than {backtest.MIN_STOCKS} picks are buyable at entry.",
    ])


if __name__ == "__main__":
    main()
