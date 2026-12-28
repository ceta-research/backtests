#!/usr/bin/env python3
"""List the pairs the backtest forms for the screen day's calendar year before its entry test and cash rule.

Pairs appear in formation order for the largest portfolio. The rolling
z-score ends on the latest common bar, while spread volatility measures
daily changes in the previous calendar year.

Usage:
    python3 pairs-multi-pair/screen.py --preset germany
    python3 pairs-multi-pair/screen.py --exchange XETRA --date 2024-07-01 --csv
    python3 pairs-multi-pair/screen.py --global --json
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import pairs_screens


def figures(con, pair, day, bar):
    beta, z, z_date, extra = pairs_screens.rolling_figures(backtest, con, pair, day, bar)
    extra["spread_vol"] = backtest.compute_spread_vol_during_formation(
        con, pair[0], pair[1], beta, *backtest.formation_dates(day.year))
    return beta, z, z_date, extra


def main():
    pairs_screens.main(backtest, "Multi-Pair Portfolio", figures, ("half_life", "spread_vol"), [
        *pairs_screens.rolling_rules(backtest, max(backtest.PORTFOLIO_SIZES)),
        "spread_vol is the annualised volatility of daily spread changes in the previous calendar year.",
    ])


if __name__ == "__main__":
    main()
