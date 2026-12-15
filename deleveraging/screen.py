#!/usr/bin/env python3
"""List the picks a deleveraging rebalance would make on a day, before the entry test and cash rule.

The screen uses the backtest's fetch and selection. It applies a 45-day lag to
annual figures and ranks up to 30 stocks by the largest year-over-year drop in
debt to equity (D/E). D/E must fall by more than 10%, from above 0.1 to at least
0.01. Return on equity must exceed 8% and market cap must exceed the leg's floor.
Each security gets one line.

The default is the leg's latest good day (the latest common day with --global).
Its picks are provisional. Use --date to select a day before today; no bar from today
is read. The fetch takes the rebalance dates the backtest's data checks compare
(screens.window_dates), so they see what a backtest run sees. A pick with no traded bar on
the 14 days to the day leaves the list (screens.traded), as the backtest's entry test
drops a line it can't buy. Two things can still differ from a run: the oscillation filter
counts a line's mild price flips over the fetched windows, not the run's whole
history, and on a live day the same-security dedup has no entry bar to prefer the
buyable line, so where the line it keeps hasn't traded, the security leaves the list,
though once a twin has a qualifying entry bar the backtest could select that twin.

Usage:
    python3 deleveraging/screen.py --preset india
    python3 deleveraging/screen.py --exchange NYSE --date 2015-07-01 --csv
    python3 deleveraging/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "Deleveraging", ("de_change",), [
        f"Top {backtest.MAX_STOCKS} by annual D/E reduction, with a decline greater than "
        f"{-backtest.DE_CHANGE_THRESHOLD:.0%}.",
        f"Prior D/E > {backtest.DE_PRIOR_MIN}, current D/E >= {backtest.DE_CURRENT_MIN}, "
        f"ROE > {backtest.ROE_MIN:.0%} and market cap above the leg's floor.",
    ])


if __name__ == "__main__":
    main()
