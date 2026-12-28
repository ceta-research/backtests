#!/usr/bin/env python3
"""List the pairs the backtest forms for the screen day's calendar year before its entry test and cash rule.

The entry z-score uses the last common bar of the previous calendar year.
Its date can differ from last_bar, which shows recent trading in the screen year.

side gives the direction implied by the entry threshold on z_date. It does
not report an open position. The January entry test may have excluded the
pair, and an earlier trade may still be open, have stopped out or have closed.

Usage:
    python3 pairs-fundamentals/screen.py --preset germany
    python3 pairs-fundamentals/screen.py --exchange XETRA --date 2024-07-01 --csv
    python3 pairs-fundamentals/screen.py --global --json
"""

import os
import sys
from datetime import timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import pairs_screens
from pairs_universe import last_common_bar


def figures(con, pair, day, bar):
    a, b = pair[:2]
    start, end = backtest.formation_dates(day.year)
    params = backtest.compute_spread_params(con, a, b, start, end)
    if params is None:
        return {"beta": None, "z": None, "z_date": None}
    beta, mean, std, spread_end = params
    common = last_common_bar(con, a, b, start - timedelta(days=1), end, {})
    return {"beta": beta, "z": (spread_end - mean) / std, "z_date": common[0]}


def main():
    pairs_screens.main(backtest, "Pairs Trading", figures, (), [
        pairs_screens.formation_rule(backtest, backtest.MAX_PAIRS),
        "z compares the spread on the previous year's last common bar with that year's mean and standard deviation.",
    ])


if __name__ == "__main__":
    main()
