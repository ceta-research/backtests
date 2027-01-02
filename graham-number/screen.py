#!/usr/bin/env python3
"""List the stocks below their Graham Number a rebalance would pick before the entry test and cash rule.

The backtest ranks up to 30 securities by lowest price to Graham Number, from the latest annual
figures readable under lag rule lr-3-listed (METHODOLOGY.md, Filing Lag), with a period end at most 540
days old. The Graham Number is restated in the price's unit (sub-unit quotes such
as pence x100, a USDxxx rate at most 7 days old across currencies; a line with no currency or no
fresh rate, or a depositary receipt across currencies, drops out). The adjusted close must be
positive and below the Graham Number, and market cap above the leg's floor. The listing rules and
the same-security dedup apply as in the backtest.

The screen adjusts the Graham Number if it still uses pre-split shares and drops lines the statements rule out.

The backtest rebalances on January 1. On another day the screen shows what a rebalance would pick
from that day's filings.

By default the screen uses the leg's latest good day (the latest common day with --global, over
run_all_exchanges.py's 17 markets, not the backtest's pooled --global run), and its picks are
provisional; --date selects a day before today. The old screen ranked trailing P/E x P/B with no
currency restatement, listing rule or dedup; this one doesn't. How the fetch matches a backtest run,
and what can still differ on a live day: METHODOLOGY.md, Universe Rules.

Usage:
    python3 graham-number/screen.py --preset india
    python3 graham-number/screen.py --exchange NYSE --date 2016-01-01 --csv
    python3 graham-number/screen.py --global --json
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens

screen = partial(screens.screen, backtest)


def main():
    screens.main(backtest, "Graham Number", ("price_to_gn",), [
        f"Top {backtest.MAX_STOCKS} by deepest discount to the Graham Number, with one line per security.",
        "Positive adjusted close below the Graham Number in the price's units. "
        "Market cap above the leg's floor.",
        "The screen leaves out a line when its statements rule out its Graham Number.",
        f"The backtest holds cash if fewer than {backtest.MIN_STOCKS} picks are buyable at entry.",
    ])


if __name__ == "__main__":
    main()
