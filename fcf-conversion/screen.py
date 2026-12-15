#!/usr/bin/env python3
"""List the picks an FCF conversion rebalance would make on a day, before the entry test and cash rule.

The screen uses FY rows with period ends at least 45 but less than 410 days before the screen
day, pairing the cash-flow and income rows in the same currency with period ends within 31 days.
It requires free cash flow over net income above 100% and below 300%, FCF margin, ROE and operating
margin each above 10%, and market cap above the leg's floor. It selects up to 30 ordinary shares
under universe rules ur-3 by highest FCF conversion. Each security gets one line.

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
    python3 fcf-conversion/screen.py --preset india
    python3 fcf-conversion/screen.py --exchange NYSE --date 2015-07-01 --csv
    python3 fcf-conversion/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "FCF Conversion", ("fcf_conversion",), [
        f"Top {backtest.MAX_STOCKS} by FCF conversion (free cash flow over net income), from "
        f"{backtest.FCF_CONVERSION_MIN:.0%} to {backtest.FCF_CONVERSION_MAX:.0%}.",
        f"FCF margin above {backtest.FCF_MARGIN_MIN:.0%}, ROE above {backtest.ROE_MIN:.0%}, "
        f"operating margin above {backtest.OPM_MIN:.0%} and market cap above the leg's floor.",
    ])


if __name__ == "__main__":
    main()
