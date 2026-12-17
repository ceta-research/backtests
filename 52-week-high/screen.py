#!/usr/bin/env python3
"""List the picks a 52-week-high rebalance would make on a day, before the entry test and cash rule.

The backtest's own fetch and screen select ordinary shares whose latest available annual
market cap clears the leg's floor. Each share needs a traded close within the last 10 days
and at least 100 bars of history. That close divided by the highest high of the 252 bars
ending there gives its proximity ratio. The top 30 ratios qualify, one line per security,
with ties going to the larger checked market cap and then to the symbol in ascending order.

By default the screen uses the leg's latest good day, or the latest good day shared by
all legs with --global. Later prints and filings can change these provisional picks.
Use --date to select a day before today; no bar from today is read. The fetch takes the
rebalance dates the backtest's data checks and lookback compare (screens.window_dates),
so they see what a backtest run sees. A pick with no traded bar on the 14 days to the day
would leave the list (screens.traded); the 10-day traded close above already keeps such
lines out. On a live day the rule that keeps one line per security has no entry bar, so it
prefers a line that traded on those 14 days before its other tie-breakers. One other
difference remains: the oscillation filter counts a line's mild price flips over the
fetched windows, not the run's whole history.

Usage:
    python3 52-week-high/screen.py --preset india
    python3 52-week-high/screen.py --exchange XETRA --date 2015-07-01 --csv
    python3 52-week-high/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "52-Week High Proximity", ("proximity_ratio",), [
        "Ordinary shares with a checked market cap above the leg's floor, one line per security.",
        f"Top {backtest.MAX_STOCKS} by traded close divided by the highest high in the trailing 252 bars.",
        f"At least {backtest.MIN_HISTORY_ROWS} bars and a traded close within {backtest.SIGNAL_TOLERANCE_DAYS} days.",
    ])


if __name__ == "__main__":
    main()
