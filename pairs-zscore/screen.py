#!/usr/bin/env python3
"""List the pairs the backtest forms for the screen day's calendar year before its entry test and cash rule.

The backtest filters pairs by spread half-life. The rolling z-score ends
on the pair's most recent common bar in the screen year, if available.

Usage:
    python3 pairs-zscore/screen.py --preset germany
    python3 pairs-zscore/screen.py --exchange XETRA --date 2024-07-01 --csv
    python3 pairs-zscore/screen.py --global --json
"""

import functools
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import pairs_screens

figures = functools.partial(pairs_screens.rolling_figures, backtest)


def main():
    pairs_screens.main(backtest, "Z-Score Pairs Trading", figures, ("half_life",),
                       pairs_screens.rolling_rules(backtest, backtest.MAX_PAIRS))


if __name__ == "__main__":
    main()
