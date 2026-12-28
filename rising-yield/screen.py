#!/usr/bin/env python3
"""List the day's rising dividend yield picks before the entry test and cash rule.

The screen ranks ordinary shares under universe rules ur-6 by the rise in dividend yield over two
years, then the symbol. It requires 3 fiscal years of strictly rising positive yields, each passing
the backtest's yield rule, and a dividend per share above the year before's. The latest ratios and
key metrics rows readable on the screen day (lag rule lr-3-listed: METHODOLOGY.md, Filing Lag) must
be at most 540 days old. Each prior fiscal year must end 300 to 430 days before the next in the same
reporting currency. ROE must be above 10%, payout from 0% to 75% and market cap above the leg's floor.
It selects up to 30 stocks, one line per security. yield_change_2yr is a fraction: 0.01 is one
percentage point.

The backtest rebalances only in July. On another day the screen shows what a rebalance would
pick from that day's filings. The portfolio held since July can differ.

By default the screen uses the leg's latest good day (the latest common day with --global), and its
picks are provisional; --date selects a day before today. A pick with no traded bar in the 14 days
ending on the screen day leaves the list (screens.traded), as the backtest's entry test drops a line
it can't buy. How the fetch matches a backtest run, and what can still differ on a live day:
METHODOLOGY.md, Universe Rules.

Usage:
    python3 rising-yield/screen.py --preset india
    python3 rising-yield/screen.py --exchange NYSE --date 2015-07-01 --csv
    python3 rising-yield/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "Rising Dividend Yield", ("yield_change_2yr",), [
        f"Top {backtest.MAX_STOCKS} by the rise in dividend yield over two years, "
        f"with yields rising each year across {backtest.CONSECUTIVE_YEARS} fiscal years "
        "and a dividend per share above the year before's.",
        f"ROE above {backtest.ROE_MIN:.0%}, payout from {backtest.PAYOUT_MIN:.0%} to {backtest.PAYOUT_MAX:.0%} "
        "and market cap above the leg's floor.",
        "Each year's yield passes the backtest's yield rule.",
        "yield_change_2yr is a fraction. One hundredth is one percentage point.",
    ])


if __name__ == "__main__":
    main()
