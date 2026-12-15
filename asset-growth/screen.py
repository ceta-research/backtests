#!/usr/bin/env python3
"""List the picks an asset growth rebalance would make on a day, before the entry test and cash rule.

The screen compares total assets from a fiscal year that ended at least 45 but less than 410 days
before the screen day with the prior fiscal year, which must end 300 to 430 days earlier and use
the same reporting currency. It requires asset growth above -20% and below +10%, ROE above 8%,
ROA above 5%, operating margin above 10% and market cap above the leg's low floor. It selects up
to 30 ordinary shares under universe rules ur-2 by lowest asset growth. Each security gets one line.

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
    python3 asset-growth/screen.py --preset india
    python3 asset-growth/screen.py --exchange NYSE --date 2015-07-01 --csv
    python3 asset-growth/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "Asset Growth", ("asset_growth",), [
        f"Top {backtest.MAX_STOCKS} by lowest annual total asset growth, "
        f"above {backtest.ASSET_GROWTH_MIN:.0%} and below {backtest.ASSET_GROWTH_MAX:+.0%}.",
        f"ROE above {backtest.ROE_MIN:.0%}, ROA above {backtest.ROA_MIN:.0%}, "
        f"operating margin above {backtest.OPM_MIN:.0%} and market cap above the leg's low floor.",
    ])


if __name__ == "__main__":
    main()
