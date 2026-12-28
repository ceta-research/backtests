#!/usr/bin/env python3
"""List the picks a P/E mean reversion rebalance would make before the entry test and cash rule.

The backtest ranks up to 30 securities by lowest P/E relative to the sector
median, using the latest annual figures readable under lag rule lr-3-listed
(METHODOLOGY.md, Filing Lag), with a period end at most 540 days old. P/E must
be 3 to 50 inclusive, return on equity above 8% and market cap above the leg's
floor. Debt to equity must be nonnegative and below 2 when reported. Sectors
need at least five qualifying stocks, and a pick's P/E must be below 60% of
its sector's median P/E.

The backtest rebalances annually on January 1. On another day the screen shows
what a rebalance would pick from that day's filings.

By default the screen uses the leg's latest good day (the latest common day with --global), and its
picks are provisional; --date selects a day before today. How the fetch matches a backtest run, and
what can still differ on a live day: METHODOLOGY.md, Universe Rules.

Usage:
    python3 pe-mean-revert/screen.py --preset india
    python3 pe-mean-revert/screen.py --exchange NYSE --date 2015-07-01 --csv
    python3 pe-mean-revert/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "P/E Mean Reversion", ("pe", "sector_median_pe", "pe_to_sector_median"), [
        f"Top {backtest.MAX_STOCKS} by lowest P/E relative to the sector median, with one line per security.",
        f"{backtest.PE_MIN:g} <= P/E <= {backtest.PE_MAX:g}, ROE > {backtest.ROE_MIN:.0%}, "
        f"nonnegative D/E < {backtest.DE_MAX:g} when reported and market cap above the leg's floor.",
        f"P/E < {backtest.SECTOR_RATIO_MAX:.0%} of the sector median, "
        f"with at least {backtest.SECTOR_MIN_STOCKS} qualifying stocks per sector.",
        f"The backtest holds cash if fewer than {backtest.MIN_STOCKS} picks are buyable at entry.",
    ])


if __name__ == "__main__":
    main()
