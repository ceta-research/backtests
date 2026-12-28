#!/usr/bin/env python3
"""List the day's defensive-quality picks before the entry test and cash rule.

The screen uses FY rows from the day lag rule lr-3-listed makes them readable until their period end is
540 days old. It ranks up to 30 ordinary shares in Consumer Defensive, Utilities and Healthcare by
highest dividend yield. It requires ROE above 6%, operating margin above 8% and market cap above the
leg's floor, and allows missing D/E or yield. When reported, D/E must be below 2.5 and yield must be
above 0.5%, at most 25% and, for cross-currency yields, consistent with the company's dividends
paid. Each security gets one line.

The backtest rebalances only in July. On another day the screen shows what a rebalance would
pick from that day's filings. The portfolio held since July can differ.

By default the screen uses the leg's latest good day (the latest common day with --global), and its
picks are provisional; --date selects a day before today. A pick with no traded bar in the 14 days
ending on the screen day leaves the list (screens.traded), as the backtest's entry test drops a line
it can't buy. How the fetch matches a backtest run, and what can still differ on a live day:
METHODOLOGY.md, Universe Rules.

Usage:
    python3 defensive-quality/screen.py --preset india
    python3 defensive-quality/screen.py --exchange NYSE --date 2015-07-01 --csv
    python3 defensive-quality/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "Defensive Quality", ("dividend_yield",), [
        f"Top {backtest.MAX_STOCKS} by dividend yield in {', '.join(backtest.DEFENSIVE_SECTORS)}.",
        f"ROE > {backtest.ROE_MIN:.0%}, operating margin > {backtest.OPM_MIN:.0%}, "
        f"D/E < {backtest.DE_MAX} or missing, yield > {backtest.DIV_YIELD_MIN:.1%} or missing, "
        "and market cap above the leg's floor.",
    ])


if __name__ == "__main__":
    main()
