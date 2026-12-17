#!/usr/bin/env python3
"""List the picks a dividend sustainability rebalance would make before the entry test and cash rule.

The backtest scores payout, debt to equity, free cash flow coverage, return on equity
and the historical Piotroski F-score using annual figures with a 45-day lag. It requires
a positive payout ratio, common dividends paid, a score of at least 7 out of 10,
yield above 2% and market cap above the leg's floor. It ranks up to 30 securities
by score, breaking ties by higher yield and then symbol.

The backtest rebalances on July 1. On another day the screen shows what a rebalance
would pick from that day's filings. The old screen took up to 50 stocks using the
latest figures without a filing lag and read the current Piotroski score from scores.

The default is the leg's latest good day (the latest common day with --global).
The picks are provisional. Use --date to select a day before today. The screen
reads no bar from today. A pick with no traded bar on the 14 days to the day
leaves the list (screens.traded), as the backtest's entry test drops a line it
can't buy. On a live day the same-security dedup has no entry bar, so it prefers
a line that traded on those 14 days before its other tie-breakers. The oscillation
filter counts a line's mild price flips over the fetched windows. The backtest
counts them over the run's whole history.

Usage:
    python3 dividend-sustainability/screen.py --preset india
    python3 dividend-sustainability/screen.py --exchange NYSE --date 2015-07-01 --csv
    python3 dividend-sustainability/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "Dividend Sustainability", ("sustainability_score", "dividend_yield"), [
        f"Top {backtest.MAX_STOCKS} by sustainability score, then dividend yield, with one line per security.",
        f"Score >= {backtest.MIN_SCORE}/10, yield > {backtest.YIELD_MIN:.0%} and market cap above the leg's floor.",
        f"The backtest holds cash if fewer than {backtest.MIN_STOCKS} picks are buyable at entry.",
    ])


if __name__ == "__main__":
    main()
