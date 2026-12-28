#!/usr/bin/env python3
"""Offline check of the daily bars in the 52-week high, in both input orders.

Run with python scripts/test_52wh_daily_bars.py [repo root].
"""
import duckdb_threads  # noqa: F401  (before other imports)
import test_52wh_selection as wh
from test_52wh_selection import D, FLOOR, bar, flat, line


def cases():
    # Each expectation is (close, high_52w, row_count, signal_guard, proximity_ratio).
    clean = (100, 100, 120, None, 1.0)
    return {
        "CLEAN": (line(flat(120)), clean),
        "ZERO": (line(flat(120), dup=[(0, 99, 99, 250, 0)]), clean),
        "MISSING": (line(flat(120), dup=[(0, 99, 99, 250, None)]), clean),
        "PAST": (line(flat(120), dup=[(-30, 99, 99, 250, 0)]), clean),
        "HIGHER": (line(flat(120), dup=[(-30, 130, 130, 250, None)]), clean),
        "IDENTICAL": (line(flat(120), dup=[(-30, 100, 100, 100, 1e6)]), clean),
        # The losing traded row has a higher adjusted close, high and volume.
        "TRADED": (line(flat(120), dup=[(0, 110, 99, 250, 2e6)]), clean),
        "TIED": (line(bar(flat(120), 0, high=105), dup=[(0, 100, 100, 125, 1)]),
                 (100, 125, 120, None, 0.8)),
        "OLDEST": (line(bar(flat(252), -251, high=200), dup=[(-30, 99, 99, 100, 0)]),
                   (100, 200, 252, None, 0.5)),
        "OUTSIDE": (line(bar(flat(253), -252, high=200)), (100, 100, 252, None, 1.0)),
        "SHORT": (line(flat(99), dup=[(-5, 99, 99, 100, None)]), (100, 100, 99, "short_history", 1.0)),
        "LONE": (line(bar(flat(100), -60, high=160, vol=0)), (100, 160, 100, None, 0.625)),
        "UNTRADED": (line(bar(flat(100), -60, high=110, vol=0), dup=[(-60, 90, 90, 160, None)]),
                     (100, 160, 100, None, 0.625)),
        "STALE": (line(flat(100, end=-11)), (None, None, None, "no_traded_bar", None)),
        # No fallback to a previous close or to an untraded twin when the signal close is missing.
        "BAD_CLOSE": (line(bar(flat(120), 0, close=None), dup=[(0, 110, 110, 110, 0)]), None),
        "EMPTY": (line({}), None),
    }


def check(reverse):
    bt = wh.load(wh.SRC)
    data = cases()
    universe = {s: item for s, (item, _) in data.items()}
    if reverse:
        for item in universe.values():
            item["bars"].reverse()
    with wh.cache(bt, universe, [D]) as con:
        sql = bt._candidates_sql(D, "km.cap_used > ?")
        rows = con.execute(f"SELECT symbol, close, high_52w, row_count, signal_guard, proximity_ratio "
                           f"FROM ({sql}) ORDER BY symbol", [wh.ep(D), FLOOR]).fetchall()
        book = bt.screen_stocks(con, D, FLOOR, top_n=None)
    expected = sorted((s, *want) for s, (_, want) in data.items() if want is not None)
    if rows != expected:
        raise AssertionError(f"reverse={reverse}, unexpected rows {sorted(set(rows) - set(expected))}, "
                             f"missing {sorted(set(expected) - set(rows))}")
    picks = sorted(((s, ratio) for s, _, _, _, reason, ratio in expected if reason is None),
                   key=lambda row: (-row[1], row[0]))
    if [(s, ratio) for s, _, ratio in book] != picks:
        raise AssertionError(f"reverse={reverse}, got {book}, want {picks}")


if __name__ == "__main__":
    check(False)
    check(True)
    print("test_52wh_daily_bars: PASS (one bar per day, both input orders)")
