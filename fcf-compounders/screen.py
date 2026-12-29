#!/usr/bin/env python3
"""List the picks an FCF Compounders rebalance would make before the entry test and cash rule.

The backtest ranks up to 30 securities by highest return on invested capital
(ROIC), using annual figures readable under lag rule lr-3-listed (METHODOLOGY.md,
Filing Lag). Free cash flow (FCF) must be positive in the latest fiscal year and
the five before it and grow in at least four of the five year-over-year
comparisons. ROIC and operating margin must each exceed 15%, and market cap must
exceed the leg's floor.

The backtest rebalances annually on July 1. On another day the screen shows
what a rebalance would pick from that day's filings.

By default the screen uses the leg's latest good day (the latest common day with --global), and its
picks are provisional; --date selects a day before today. How the fetch matches a backtest run, and
what can still differ on a live day: METHODOLOGY.md, Universe Rules.

Usage:
    python3 fcf-compounders/screen.py --preset india
    python3 fcf-compounders/screen.py --exchange NYSE --date 2015-07-01 --csv
    python3 fcf-compounders/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "FCF Compounders", ("fcf_growth_years", "roic"), [
        f"Top {backtest.MAX_STOCKS} by highest ROIC, with one line per security.",
        f"FCF positive throughout and rising in at least {backtest.FCF_GROWTH_YEARS_MIN} "
        f"of the last {backtest.FCF_LOOKBACK_YEARS} years.",
        f"ROIC > {backtest.ROIC_MIN:.0%}, operating margin > {backtest.OPM_MIN:.0%} "
        "and market cap above the leg's floor.",
        f"The backtest holds cash if fewer than {backtest.MIN_STOCKS} picks are buyable at entry.",
    ])


if __name__ == "__main__":
    main()
