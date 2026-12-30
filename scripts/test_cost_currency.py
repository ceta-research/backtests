#!/usr/bin/env python3
"""Run the exchange CLI through both books of each converted round-trip strategy, offline."""
import contextlib
import io
import sys
from unittest.mock import patch

import duckdb_threads  # noqa: F401
from test_floor_guard import ENTRY, EXIT, EXIT_PX, Stubs, load, shape

# Number of columns the topic's screen returns. The cap comes second except in value-momentum.
TOPICS = {
    "52-week-low": 3, "dividend-coverage": 2, "earnings-consistency": 2, "etf-concentration": 3,
    "etf-crowding": 3, "etf-rebalancing": 4, "etf-underowned": 3, "ev-ebitda": 2, "ev-ebitda-relative": 2,
    "garp": 2, "magic-formula": 2, "net-debt-ebitda": 2, "oversold-quality": 3, "owner-earnings": 2,
    "pe-compression": 2, "peg-ratio": 2, "price-momentum": 3, "price-to-book": 2, "quality-momentum": 3,
    "relative-strength": 6, "value-momentum": 5,
}

# Each stock earns 10% before costs. The two breakpoints are inclusive in local currency.
CASES = (
    ("OSL", 21_800_000_000 - 1, .090), ("OSL", 21_800_000_000, .094),
    ("OSL", 109_000_000_000 - 1, .094), ("OSL", 109_000_000_000, .098),
    ("PAR", 1_840_000_000 - 1, .090), ("PAR", 1_840_000_000, .094),
    ("PAR", 9_200_000_000 - 1, .094), ("PAR", 9_200_000_000, .098),
    ("JPX", 1e12, .094), ("LSE", 8e9, .098), ("BSE,NSE", 100e9, .090),
    ("NYSE", 5e9, .094), ("UNKNOWN", 5e9, .094),
)


class Booked(Exception):
    """Stop after the real period loop, before the CLI computes metrics or writes a file."""


def period(mod, topic, exchange, cap, mode="both", free=False):
    names = [f"S{i}" for i in range(mod.MIN_STOCKS + 1)]
    data = Stubs(names, entry_priced=names, exit_priced=names[:-1])
    index = 2 if topic == "value-momentum" else 1
    data._shaped = [(*row[:index], cap, *row[index + 1:]) for row in shape(names, TOPICS[topic])]
    data.fill = lambda *a, **kw: {names[-1]: EXIT_PX}
    mod.screen_stocks = data.screen
    mod.get_prices = data.get_prices
    mod.get_benchmark_return = data.get_benchmark_return
    mod.CetaResearch = lambda **kw: None
    mod.fetch_data_via_api = lambda *a, **kw: data
    mod.generate_rebalance_dates = lambda *a, **kw: [ENTRY, EXIT]
    mod.LtpExits = lambda *a, **kw: data
    loop = mod.run_backtest

    def book(*args, **kwargs):
        row, = loop(*args, **kwargs)
        raise Booked(row)

    argv = ["backtest.py", "--exchange", exchange, "--exit-method", mode]
    if free:
        argv.append("--no-costs")
    with patch.object(sys, "argv", argv), patch.object(mod, "run_backtest", book), contextlib.redirect_stdout(io.StringIO()):
        try:
            mod.main()
        except Booked as done:
            return done.args[0]
    raise AssertionError(f"{topic} on {exchange} didn't run the period loop")


def main():
    for topic in TOPICS:
        mod = load(topic)
        for exchange, cap, want in CASES:
            row = period(mod, topic, exchange, cap)
            for suffix, held in (("", mod.MIN_STOCKS), ("_ltp", mod.MIN_STOCKS + 1)):
                got = row["portfolio_return" + suffix], row["stocks_held" + suffix]
                if got != (want, held):
                    raise AssertionError(f"{topic} {exchange} at {cap}: book{suffix} got {got}, want {(want, held)}")
        for free, want in ((False, .094), (True, .100)):
            row = period(mod, topic, "JPX", 1e12, "ltp", free)
            if row["portfolio_return"] != want or row["stocks_held"] != mod.MIN_STOCKS + 1:
                raise AssertionError(f"{topic} JPX LTP with no-costs={free}: {row}")
    print(f"test_cost_currency: PASS ({len(TOPICS)} topics, {len(CASES)} cases in both books, LTP with and without costs)")


if __name__ == "__main__":
    main()
