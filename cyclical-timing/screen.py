#!/usr/bin/env python3
"""Show the expansion signal and, when it is on, the picks a cyclical-timing rebalance would make on a day.

The screen uses the backtest's fetch, signal and selection. The signal turns on
when at least half the qualifying cyclical rows show positive year-over-year
revenue growth. When it is on, the screen ranks up to 30 growing stocks by
return on equity (ROE), taking one line per security with ROE of at least 5%.
Both the signal and the picks read check M's checked market cap against the
leg's floor. The picks come before the entry test and cash rule: under 10 names,
or under 10 with an entry price, the backtest would hold cash.

The signal counts both twins with the same ISIN and counts a symbol twice if it
has a second cyclical profile row. Annual figures enter with a 45-day lag from
the fiscal period end. ROE is a fraction. The backtest rebalances only in July.
On another day the screen shows what a rebalance on that day's filings would decide.

The default is the leg's latest good day (the latest common day with --global).
Its picks are provisional. Use --date to select a day before today. No bar from today
is read. The fetch takes the rebalance dates the backtest's data checks compare
(screens.window_dates), so they see what a backtest run sees. A pick with no traded bar on
the 14 days to the day leaves the list (screens.traded), as the backtest's entry test
drops a line it can't buy. The oscillation filter counts a line's mild price flips
over the fetched windows alone. On a live day the same-security dedup has no entry
bar to prefer the buyable line, so where the line it keeps hasn't traded, the security
leaves the list, though once a twin has a qualifying entry bar the backtest could
select that twin.

Usage:
    python3 cyclical-timing/screen.py --preset india
    python3 cyclical-timing/screen.py --exchange NYSE --date 2015-07-01 --csv
    python3 cyclical-timing/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def signal_text(sig):
    if not sig:
        return "Expansion signal unavailable. No data for this leg."
    state = "ON" if sig["signal_active"] else "OFF (cash)"
    ratio, n = sig["expansion_ratio"], sig["n_signal_stocks"]
    return (f"Expansion signal {state}. Revenue grew in {round(ratio * n)} of {n} rows "
            f"({ratio:.1%}, threshold {backtest.EXPANSION_THRESHOLD:.0%}).")


def main():
    screens.main(backtest, "Cyclical Sector Timing", ("roe",), [
        "Expansion requires positive year-over-year revenue growth in at least "
        f"{backtest.EXPANSION_THRESHOLD:.0%} of qualifying cyclical rows.",
        f"Top {backtest.MAX_STOCKS} by ROE (fraction) with positive revenue growth, "
        f"ROE >= {backtest.ROE_MIN:.0%} and market cap above the leg's floor.",
    ], signal_text)


if __name__ == "__main__":
    main()
