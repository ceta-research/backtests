#!/usr/bin/env python3
"""List Graham net-nets before the backtest's entry test and cash rule.

The backtest ranks up to 30 securities by lowest price relative to net current
asset value (NCAV) per share from annual filings 45 to 540 days old. The adjusted
close must exceed 0.50 and fall below NCAV per share, and market cap must exceed
the leg's net-net floor. The old screen compared prices with trailing twelve-month
(TTM) figures even when the currencies differed and printed two top 50 lists,
one with extra quality tests. This screen converts NCAV to the price's currency
and units and shows one list.

The backtest rebalances on April 1. Use --date YYYY-MM-DD to try a rebalance on
any day before today. The default is the latest good day, shared across the eight
markets with --global. While the entry window is open, picks are provisional and
a recently traded line is preferred among otherwise equally buyable twins.

Each pick needs a bar with positive volume and adjusted close in the 14 days
ending on the screen day. The screen then applies the sr-1 ordinary-share rule
as of that day. Neither filter replaces a dropped pick.

Usage:
    python3 graham-net-net/screen.py --preset japan
    python3 graham-net-net/screen.py --exchange NYSE --date 2015-04-01 --csv
    python3 graham-net-net/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest, ordinary=True)


def main():
    screens.main(backtest, "Graham Net-Net", ("price_to_ncav",), [
        f"Top {backtest.MAX_STOCKS} by lowest price to NCAV per share, with one line per security.",
        "Adjusted close above 0.50 and below NCAV per share in the price's units. "
        "Market cap above the leg's net-net floor.",
        f"The backtest holds cash if fewer than {backtest.MIN_STOCKS} picks are buyable at entry.",
    ], ordinary=True)


if __name__ == "__main__":
    main()
