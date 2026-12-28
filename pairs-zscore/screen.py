#!/usr/bin/env python3
"""List the pairs the backtest forms for the screen day's calendar year before its entry test and cash rule.

The backtest filters pairs by spread half-life. The rolling z-score ends
on the pair's most recent common bar in the screen year, if available.

side gives the direction implied by the entry threshold on z_date. It does
not report an open position. The January entry test may have excluded the
pair, and an earlier trade may still be open, have stopped out or have closed.

Usage:
    python3 pairs-zscore/screen.py --preset germany
    python3 pairs-zscore/screen.py --exchange XETRA --date 2024-07-01 --csv
    python3 pairs-zscore/screen.py --global --json
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import pairs_screens


def figures(con, pair, day, bar):
    return pairs_screens.rolling_figures(backtest, con, pair, bar)


def main():
    pairs_screens.main(backtest, "Z-Score Pairs Trading", figures, ("half_life",),
                       pairs_screens.rolling_rules(backtest, backtest.MAX_PAIRS))


if __name__ == "__main__":
    main()
