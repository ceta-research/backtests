#!/usr/bin/env python3
"""List every qualifying low-debt security before the backtest's entry test and cash rule.

The backtest computes the Piotroski F-score from consecutive annual filings, each read
from the day lag rule lr-3-listed makes it readable (METHODOLOGY.md, Filing Lag). It requires a
score of at least 7 out of 9, debt to equity (D/E) of at least zero and below 0.5, and
market cap above the leg's floor. It takes every qualifying security in descending
market cap order and holds cash if fewer than 10 picks are buyable at entry.

The backtest rebalances on July 1. On another day the screen shows what a rebalance
would pick from that day's filings.

By default the screen uses the leg's latest good day (the latest common day with --global), and its
picks are provisional; --date selects a day before today. How the fetch matches a backtest run, and
what can still differ on a live day: METHODOLOGY.md, Universe Rules.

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
