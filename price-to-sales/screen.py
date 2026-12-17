#!/usr/bin/env python3
"""List the picks a price-to-sales rebalance would make before the entry test and cash rule.

The backtest ranks up to 30 securities by lowest price-to-sales ratio (P/S),
using the latest annual figures 45 to 540 days old. P/S must be positive and
below 1, and market cap must exceed the leg's floor. The screen requires gross
margin above 20%, operating margin above 5% and return on equity above 10%.

The backtest rebalances on the first of January, April, July and October. On
another day the screen shows what a rebalance would pick from that day's filings.
The old screen used trailing twelve-month figures and kept the lowest passing
P/S for each symbol.

The default is the leg's latest good day (the latest common day with --global).
The picks are provisional. Use --date to select a day before today. The screen
reads no bar from today. A pick with no traded bar on the 14 days to the day
leaves the list (screens.traded), as the backtest's entry test drops a line it
can't buy. On a live day the same-security dedup has no entry bar, so it prefers
a line that traded on those 14 days before its other tie-breakers. The oscillation
filter counts a line's mild price flips over the fetched windows. The backtest
counts them over the run's whole history.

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
