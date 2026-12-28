#!/usr/bin/env python3
"""List the pairs the backtest forms for the screen day's calendar year before its entry test and cash rule.

Pairs appear in formation order for the largest portfolio. The rolling
z-score ends on the latest common bar, while spread volatility measures
daily changes in the previous calendar year.

side gives the direction implied by the entry threshold on z_date. It does
not report an open position. The January entry test may have excluded the
pair, and an earlier trade may still be open, have stopped out or have closed.

Usage:
    python3 pairs-multi-pair/screen.py --preset germany
    python3 pairs-multi-pair/screen.py --exchange XETRA --date 2024-07-01 --csv
    python3 pairs-multi-pair/screen.py --global --json
"""

import os
import sys
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import pairs_screens


def figures(con, pair, day, bar):
    values = pairs_screens.rolling_figures(backtest, con, pair, bar)
    year = day.year - 1
    values["spread_vol"] = backtest.compute_spread_vol_during_formation(
        con, pair[0], pair[1], values["beta"], date(year, 1, 1), date(year, 12, 31))
    return values


def main():
    pairs_screens.main(backtest, "Multi-Pair Portfolio", figures, ("half_life", "spread_vol"), [
        *pairs_screens.rolling_rules(backtest, max(backtest.PORTFOLIO_SIZES)),
        "spread_vol is the annualised volatility of daily spread changes in the previous calendar year.",
    ])


if __name__ == "__main__":
    main()
