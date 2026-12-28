#!/usr/bin/env python3
"""High Yield + Quality screen: the 30 names a rebalance on the screen's day would pick.

It runs the backtest's own fetch and screen on that one date (backtest.fetch_data_via_api, screen_stocks), so it
ranks as the backtest does:
  - Signal: dividend yield from 4% to 15%, ROE over 8%, free cash flow over 0, D/E from 0 to under 2.0, payout
    over 0 and under 80%, market cap over the exchange's floor (cli_utils.get_mktcap_threshold).
  - Each figure comes from the latest FY row in financial_ratios, key_metrics or cash_flow_statement
    readable by the screen's day under lag rule lr-3-listed.
  - Picks: the top 30 by dividend yield, ties to the symbol. They come before the backtest's entry test and cash
    rule (fewer than 10 buyable names), which need an entry bar the day doesn't have yet.
The fetch's progress goes to stderr, the picks to stdout.

Usage:
    python3 high-yield-quality/screen.py                     # US (default)
    python3 high-yield-quality/screen.py --preset india
    python3 high-yield-quality/screen.py --exchange XETRA
"""

import os
import sys
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import backtest
import screens


screen = partial(screens.live_screen, backtest)


def main():
    screens.live_main(
        screen, "High Yield + Quality",
        f"yield {backtest.DIVIDEND_YIELD_MIN*100:.0f}% to {backtest.DIVIDEND_YIELD_MAX*100:.0f}%, "
        f"ROE > {backtest.ROE_MIN*100:.0f}%, FCF > 0, D/E 0 to < {backtest.DE_MAX}, "
        f"payout 0 to < {backtest.PAYOUT_MAX*100:.0f}%, "
        "market cap > {floor:g}B local, latest FY rows readable by the day under lag rule lr-3-listed",
        f"{'Yield':>8} {'MCap (B)':>12}",
        lambda i, s, dy, cap: f"{i:>4}  {s:<14} {dy * 100:>7.2f}% {cap / 1e9:>12.2f}")


if __name__ == "__main__":
    main()
