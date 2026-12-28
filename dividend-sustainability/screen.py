#!/usr/bin/env python3
"""List the picks a dividend sustainability rebalance would make before the entry test and cash rule.

The backtest scores payout, debt to equity, free cash flow coverage, return on equity
and the historical Piotroski F-score using annual figures read from the day lag rule lr-3-listed
makes them readable (METHODOLOGY.md, Filing Lag). It requires a positive payout ratio,
common dividends paid, a score of at least 7 out of 10, yield above 2% and market cap
above the leg's floor. It ranks up to 30 securities
by score, breaking ties by higher yield and then symbol.

The backtest rebalances on July 1. On another day the screen shows what a rebalance
would pick from that day's filings.

By default the screen uses the leg's latest good day (the latest common day with --global), and its
picks are provisional; --date selects a day before today. How the fetch matches a backtest run, and
what can still differ on a live day: METHODOLOGY.md, Universe Rules.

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
