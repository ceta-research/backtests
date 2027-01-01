#!/usr/bin/env python3
"""List the Graham net-nets a rebalance would pick before the entry test and cash rule.

The backtest ranks up to 30 securities by lowest price to net current asset value (NCAV) per share,
from the latest annual figures readable under lag rule lr-3-listed (METHODOLOGY.md, Filing Lag), with a
period end at most 540 days old. NCAV is restated in the price's unit (sub-unit
quotes such as pence x100, a USDxxx rate at most 7 days old across currencies; a line with no
currency or no fresh rate, or a depositary receipt across currencies, drops out). The adjusted close
must be above 0.50 and below NCAV, and market cap above the leg's net-net floor. The listing rules
and the same-security dedup apply as in the backtest.

The screen adjusts NCAV per share if it still uses pre-split shares and drops lines the statements rule out.

The backtest rebalances on April 1. On another day the screen shows what a rebalance would pick from
that day's filings. On top of the backtest's book the screen drops the picks that aren't ordinary
shares (screen rules sr-1 on the screen day: warrants, preferreds, units, rights, funds), without
replacing them.

By default the screen uses the leg's latest good day (the latest common day with --global, over
run_all_exchanges.py's eight markets, not the backtest's pooled --global run), and its picks are
provisional; --date selects a day before today. The old screen compared trailing NCAV with the price
in whatever currencies they were in, listed the top 50 and printed a second quality list; this one
does none of that. How the fetch matches a backtest run, and what can still differ on a live day:
METHODOLOGY.md, Universe Rules.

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
        "The screen leaves out a line when its statements rule out its NCAV per share.",
        f"The backtest holds cash if fewer than {backtest.MIN_STOCKS} picks are buyable at entry.",
    ], ordinary=True)


if __name__ == "__main__":
    main()
