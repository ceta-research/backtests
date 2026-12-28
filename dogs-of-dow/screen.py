#!/usr/bin/env python3
"""List the picks a Dogs of the Dow rebalance would make before the entry test and cash rule.

The backtest ranks securities by highest positive dividend yield, using annual
figures readable under lag rule lr-3-listed (METHODOLOGY.md, Filing Lag). It picks
up to ten of the Dow's current members in the US. Elsewhere it picks from
the 30 largest securities above the leg's market cap floor.

The backtest rebalances annually on January 1. On another day the screen shows
what a rebalance would pick from that day's filings.

By default the screen uses the leg's latest good day (the latest common day with --global), and its
picks are provisional; --date selects a day before today. How the fetch matches a backtest run, and
what can still differ on a live day: METHODOLOGY.md, Universe Rules.

Usage:
    python3 dogs-of-dow/screen.py --preset india
    python3 dogs-of-dow/screen.py --exchange NYSE --date 2015-01-01 --csv
    python3 dogs-of-dow/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "Dogs of the Dow", ("dividend_yield",), [
        f"In the US, the {backtest.DOGS_COUNT} highest dividend yields among the Dow's current members.",
        f"Elsewhere, the {backtest.DOGS_COUNT} highest among the {backtest.BLUECHIP_COUNT} largest lines "
        "above the leg's floor.",
        "Outside the US, a line with no entry bar yet is sized on its last traded bar.",
        f"The backtest holds cash if fewer than {backtest.MIN_STOCKS} picks are buyable at entry.",
    ])


if __name__ == "__main__":
    main()
