#!/usr/bin/env python3
"""List every qualifying low-debt security before the backtest's entry test and cash rule.

The backtest computes the Piotroski F-score from consecutive annual filings with a
45-day lag. It requires a score of at least 7 out of 9, debt to equity (D/E) of at
least zero and below 0.5, and market cap above the leg's floor. It takes every
qualifying security in descending market cap order and holds cash if fewer than
10 picks are buyable at entry.

The backtest rebalances on July 1. On another day the screen shows what a rebalance
would pick from that day's filings. The old screen used trailing twelve-month
profitability and interest coverage as a proxy for the F-score and listed only
the 30 lowest D/E ratios.

The default is the leg's latest good day (the latest common day with --global).
The picks are provisional. Use --date to select a day before today. The screen
reads no bar from today. A pick with no traded bar on the 14 days to the day
leaves the list (screens.traded), as the backtest's entry test drops a line it
can't buy. On a live day the same-security dedup has no entry bar, so it prefers
a line that traded on those 14 days before its other tie-breakers. The oscillation
filter counts a line's mild price flips over the fetched windows. The backtest
counts them over the run's whole history.

Usage:
    python3 low-debt/screen.py --preset india
    python3 low-debt/screen.py --exchange NYSE --date 2015-07-01 --csv
    python3 low-debt/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "Low Debt Quality", ("f_score", "debt_to_equity"), [
        "Every qualifying security, one line each, by descending market cap.",
        f"Piotroski F-score >= {backtest.PIOTROSKI_MIN}/9, 0 <= D/E < {backtest.DE_MAX} "
        "and market cap above the leg's floor.",
        f"The backtest holds cash if fewer than {backtest.MIN_STOCKS} picks are buyable at entry.",
    ])


if __name__ == "__main__":
    main()
