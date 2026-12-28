#!/usr/bin/env python3
"""List the day's dividend growth picks before the entry test and cash rule.

The screen ranks ordinary shares under universe rules ur-5 by the longest run of yearly dividend
rises, then the larger checked market cap, then the symbol. On any day of a year it reads the year
before's dividends. It requires a streak of at least 5 years ending that year, payout from 0% to 80%,
free cash flow above 0 and market cap above the leg's floor. The financial filters use the latest
fiscal-year rows readable on the screen day (lag rule lr-3-listed: METHODOLOGY.md, Filing Lag).
It selects up to 30 stocks, one line per security.

The backtest rebalances only in July. On another day the screen shows what a rebalance would
pick from that day's filings. The portfolio held since July can differ.

By default the screen uses the leg's latest good day (the latest common day with --global), and its
picks are provisional; --date selects a day before today. A pick with no traded bar in the 14 days
ending on the screen day leaves the list (screens.traded), as the backtest's entry test drops a line
it can't buy. How the fetch matches a backtest run, and what can still differ on a live day:
METHODOLOGY.md, Universe Rules.

Usage:
    python3 dividend-growth/screen.py --preset india
    python3 dividend-growth/screen.py --exchange NYSE --date 2015-07-01 --csv
    python3 dividend-growth/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "Dividend Growth", ("streak",), [
        f"Top {backtest.MAX_STOCKS} by longest run of yearly dividend rises, "
        f"{backtest.MIN_STREAK} or more, ending the year before the screen day.",
        f"Payout from {backtest.PAYOUT_MIN:.0%} to {backtest.PAYOUT_MAX:.0%}, "
        f"free cash flow above {backtest.FCF_MIN} and market cap above the leg's floor.",
    ])


if __name__ == "__main__":
    main()
