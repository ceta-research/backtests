#!/usr/bin/env python3
"""List the picks an FCF Yield rebalance would make before the entry test and cash rule.

The backtest ranks up to 30 securities by highest free cash flow (FCF) yield,
using the latest annual figures readable under lag rule lr-3-listed (METHODOLOGY.md,
Filing Lag). FCF yield must be above 8% and below 50%. The screen requires return
on equity above 10%, interest coverage above 3 times, operating margin above 10%
and market cap above the leg's floor.

The backtest rebalances annually on July 1. On another day the screen shows
what a rebalance would pick from that day's filings.

By default the screen uses the leg's latest good day (the latest common day with --global), and its
picks are provisional; --date selects a day before today. How the fetch matches a backtest run, and
what can still differ on a live day: METHODOLOGY.md, Universe Rules.

Usage:
    python3 fcf-yield/screen.py --preset india
    python3 fcf-yield/screen.py --exchange NYSE --date 2015-07-01 --csv
    python3 fcf-yield/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "FCF Yield", ("fcf_yield",), [
        f"Top {backtest.MAX_STOCKS} by highest FCF yield, with "
        f"{backtest.FCF_YIELD_MIN:.0%} < FCF yield < {backtest.FCF_YIELD_MAX:.0%} and one line per security.",
        f"ROE > {backtest.ROE_MIN:.0%}, interest coverage > {backtest.IC_MIN:g}x, "
        f"operating margin > {backtest.OPM_MIN:.0%} and market cap above the leg's floor.",
        f"The backtest holds cash if fewer than {backtest.MIN_STOCKS} picks are buyable at entry.",
    ])


if __name__ == "__main__":
    main()
