#!/usr/bin/env python3
"""List the picks a DCF discount rebalance would make before the entry test and cash rule.

The backtest ranks up to 50 securities by highest free cash flow (FCF) yield using
the latest annual filings 45 to 540 days old. Yield must be between the model's
minimum (about 8.78%) and 50% inclusive, and market cap must meet the leg's floor.
Funds and ETFs are excluded, and the cash flow statement must use the leg's
reporting currency when the leg has a single currency.

The backtest rebalances on April 1. On another day the screen shows what a rebalance
would pick from that day's filings. The old screen took the latest positive FCF
and above-floor cap, listed up to 30 stocks without a yield ceiling and offered
optional quality filters.

The default is the leg's latest good day (the latest common day with --global).
While SGX has no listed lines, --global leaves Singapore out of the day choice
and prints its empty book.
The picks are provisional. Use --date to select a day before today. The screen
reads no bar from today. A pick with no traded bar on the 14 days to the day
leaves the list (screens.traded), as the backtest's entry test drops a line it
can't buy. On a live day the same-security dedup has no entry bar, so it prefers
a line that traded on those 14 days before its other tie-breakers. The oscillation
filter counts a line's mild price flips over the fetched windows. The backtest
counts them over the run's whole history.

Usage:
    python3 dcf-discount/screen.py --preset india
    python3 dcf-discount/screen.py --exchange NYSE --date 2015-04-01 --csv
    python3 dcf-discount/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "DCF Discount", ("fcf_yield",), [
        f"Top {backtest.MAX_STOCKS} by FCF yield, from {backtest.FCF_YIELD_MIN:.2%} "
        f"to {backtest.FCF_YIELD_MAX:.0%} inclusive, with one line per security.",
        "Market cap at or above the leg's floor. Exclude funds and ETFs and require the leg's "
        "reporting currency when it has one.",
        f"The backtest holds cash if fewer than {backtest.MIN_STOCKS} picks are buyable at entry.",
    ])


if __name__ == "__main__":
    main()
