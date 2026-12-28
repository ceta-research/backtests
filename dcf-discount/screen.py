#!/usr/bin/env python3
"""List the picks a DCF discount rebalance would make before the entry test and cash rule.

The backtest ranks up to 50 securities by highest free cash flow (FCF) yield using
the latest annual figures readable under lag rule lr-3-listed (METHODOLOGY.md, Filing Lag),
with a period end at most 540 days old. Yield must be between the model's
minimum (about 8.78%, where DCF value is at least 1.20x market cap, a 16.7% discount)
and 50% inclusive, and market cap must meet the leg's floor.
Funds and ETFs are excluded, and the cash flow statement must use the leg's
reporting currency when the leg has a single currency.

The backtest rebalances on April 1. On another day the screen shows what a rebalance
would pick from that day's filings.

By default the screen uses the leg's latest good day (the latest common day with --global), and its
picks are provisional; --date selects a day before today. How the fetch matches a backtest run,
and what can still differ on a live day: METHODOLOGY.md, Universe Rules.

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
    discount = 1 - 1 / (1 + backtest.DISCOUNT_THRESHOLD)
    screens.main(backtest, "DCF Discount", ("fcf_yield",), [
        f"Top {backtest.MAX_STOCKS} by FCF yield, from {backtest.FCF_YIELD_MIN:.2%} "
        f"(DCF value >= {1 + backtest.DISCOUNT_THRESHOLD:.2f}x market cap, {discount:.1%} discount) "
        f"to {backtest.FCF_YIELD_MAX:.0%} inclusive, with one line per security.",
        "Market cap at or above the leg's floor. Exclude funds and ETFs and require the leg's "
        "reporting currency when it has one.",
        f"The backtest holds cash if fewer than {backtest.MIN_STOCKS} picks are buyable at entry.",
    ])


if __name__ == "__main__":
    main()
