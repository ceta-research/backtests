#!/usr/bin/env python3
"""List the picks a defensive-quality rebalance would make on a day, before the entry test and cash rule.

The screen uses FY rows 45 to 540 days old to rank up to 30 ordinary shares in Consumer Defensive,
Utilities and Healthcare by highest dividend yield. It requires ROE above 6%, operating margin
above 8% and market cap above the leg's floor, and allows missing D/E or yield. When reported,
D/E must be below 2.5 and yield must be above 0.5%, at most 25% and, for cross-currency yields,
consistent with the company's dividends paid. Each security gets one line.

The backtest rebalances only in July. On another day the screen shows what a rebalance would
pick from that day's filings. The portfolio held since July can differ.

By default the screen uses the leg's latest good day (the latest common day with --global).
Those picks are provisional. Use --date to select a day before today. The fetch reads no bar
from today. It includes the rebalance dates the backtest's data checks compare (screens.window_dates).
A pick with no traded bar in the 14 days ending on the screen day leaves the list (screens.traded),
as the backtest's entry test drops a line it can't buy.

The oscillation filter counts a line's mild price flips over the fetched windows. A full run counts
them over its whole history. On a live day, when several lines represent one security, the screen
has no entry bar to prefer a buyable line. If the line it keeps hasn't traded, the security leaves
the list.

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
