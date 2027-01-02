#!/usr/bin/env python3
"""List the picks a price-to-sales rebalance would make before the entry test and cash rule.

The backtest ranks up to 30 securities by lowest price-to-sales ratio (P/S),
using the latest annual figures readable under lag rule lr-3-listed (METHODOLOGY.md,
Filing Lag), with a period end at most 540 days old. P/S must be positive and
below 1, and market cap must exceed the leg's floor. The screen requires gross
margin above 20%, operating margin above 5% and return on equity above 10%.

The backtest rebalances on the first of January, April, July and October. On
another day the screen shows what a rebalance would pick from that day's filings.

By default the screen uses the leg's latest good day (the latest common day with --global), and its
picks are provisional; --date selects a day before today. How the fetch matches a backtest run, and
what can still differ on a live day: METHODOLOGY.md, Universe Rules.

Usage:
    python3 price-to-sales/screen.py --preset india
    python3 price-to-sales/screen.py --exchange NYSE --date 2015-07-01 --csv
    python3 price-to-sales/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "Price-to-Sales", ("ps_ratio",), [
        f"Top {backtest.MAX_STOCKS} by lowest P/S, with {backtest.PS_MIN:g} < P/S < {backtest.PS_MAX:g} "
        "and one line per security.",
        f"Gross margin > {backtest.GROSS_MARGIN_MIN:.0%}, operating margin > {backtest.OP_MARGIN_MIN:.0%}, "
        f"ROE > {backtest.ROE_MIN:.0%} and market cap above the leg's floor.",
        f"The backtest holds cash if fewer than {backtest.MIN_STOCKS} picks are buyable at entry.",
    ])


if __name__ == "__main__":
    main()
