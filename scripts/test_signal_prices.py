#!/usr/bin/env python3
"""Offline tests for data checks dc-5's ranking table, data_utils.build_signal_prices (no key, no network).

The table a price-ranked topic reads: each row of the raw fetch is kept or left out on bars dated on or before it.
S1 cuts crafted and seeded random caches at each date and drops, changes or adds the rows after it: the rows kept up
to the cut stay the same. The rest pin the rule on exact survivor sets, on the shapes it was measured on: the
2009-12-24 and 2017-06-15 holiday rows on Sao Paulo, NATU3.SA's two prints of 36.86 in 2025, BRSR3.SA's untraded
quotes in 2009 and HHI.L's adjClose flips in 2000, then bounds, halts, holiday weeks, duplicates and refusals. Each
source mutant in MUTANTS has to fail the scenario it names.

Usage: python scripts/test_signal_prices.py
"""
import json
import os
import random
import sys
from datetime import date, timedelta

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import data_utils as du   # noqa: E402
from bulk_rows import insert_rows   # noqa: E402
from source_text import from_text   # noqa: E402
from test_data_checks import weekdays   # noqa: E402
from test_low_debt_selection import mutant_results   # noqa: E402

BENCH = {"'^BVSP'"}   # quoted, as the topics hold them
D0 = date(2010, 1, 4)
CONFIG = {"closed_day_ratio": 0.5, "closed_day_dates": 10, "closed_day_days": 20, "closed_day_min_dates": 3,
          "closed_day_min_ref": 20, "spike_ratio": 2.0, "spike_dates": 5, "spike_days": 20, "quote_ratio": 1.3,
          "quote_days": 400}
REASONS = ("closed_day", "spike", "stale_quote", "nonpositive")


def day(n, start=D0):
    return start + timedelta(days=n)


def source(rows, table="prices_cache"):
    """(symbol, date, close, volume[, adjClose]) rows as a topic's fetch loads them."""
    con = duckdb.connect()
    con.execute(f"CREATE TABLE {table}(symbol VARCHAR, trade_epoch UINTEGER, adjClose DOUBLE, close DOUBLE,"
                " high DOUBLE, volume DOUBLE)")
    insert_rows(con, table, [(r[0], du.utc_epoch(r[1]), r[4] if len(r) > 4 else r[2], r[2], r[2], r[3]) for r in rows])
    return con


def in_order(rows):
    return sorted(rows, key=lambda r: [(x is None, 0 if x is None else x) for x in r])


def dump(con, table="signal_prices"):
    return in_order((s, du.utc_date(e), c, v) for s, e, c, v in con.execute(
        f"SELECT symbol, trade_epoch, close, volume FROM {table}").fetchall())


def built(m, rows, cfg=None, **kw):
    """(kept rows, stats) of the table built from rows."""
    con = source(rows)
    stats = m.build_signal_prices(con, BENCH, cfg or m.DATA_CHECKS_V5, **kw)
    return dump(con), stats


def left_out(m, rows, **kw):
    """The (symbol, date, close) left out, sorted; a duplicate counts each time."""
    kept = [k[:3] for k in built(m, rows, **kw)[0]]
    gone = [(r[0], r[1], r[2]) for r in rows]
    for k in kept:
        gone.remove(k)
    return in_order(gone)


def line(sym, prices, start=D0, vol=1000.0, step=1):
    return [(sym, day(i * step, start), p, vol) for i, p in enumerate(prices)]


def same(f, label, got, want):
    if got != want:
        f.append(f"{label}: {got}, want {want}")


def market(days, n=30, traded=lambda d: 30, quoted=True):
    """n lines at 50; the first traded(d) trade on d, the others print an untraded copy (or nothing)."""
    return [(f"F{i:03d}", d, 50.0, 1000.0 if i < traded(d) else 0.0) for d in days for i in range(n)
            if quoted or i < traded(d)]


# ---------------------------------------------------------------- S1: no later bar

def random_rows(rng, n_days=45):
    """Lines that jump, flip, halt, quote and duplicate over days on which the market sometimes shuts."""
    rows, days = [], list(weekdays(D0, day(n_days)))
    shut = {d for d in days if rng.random() < 0.08}
    for i in range(40):
        px, start = rng.choice((0.02, 5.0, 80.0)), rng.randrange(8)
        for d in days[start:]:
            r = rng.random()
            if r < 0.05:
                px *= rng.choice((0.3, 0.5, 2.0, 3.0))
            if r > 0.97:
                continue
            p = px * (rng.choice((0.25, 1.4, 4.0)) if 0.05 < r < 0.13 else 1.0)
            vol = rng.choice((0.0, None)) if d in shut or rng.random() < 0.2 else 500.0
            if i == 39:
                vol = 0.0   # a line that never trades
            rows += [(f"L{i:02d}", d, p, vol)] * (2 if rng.random() < 0.03 else 1)
    return rows + [("^BVSP", d, 1000.0, 0.0) for d in days]


def later_bar_failures(m=du):
    f = []
    crafted = market([day(i) for i in range(12)], traded=lambda d: 2 if d == day(6) else 30) + \
        line("STEP", [10.0] * 5 + [30.0] * 7) + line("PRINT", [10.0] * 6 + [40.0] + [10.0] * 5) + \
        line("QUIET", [5.0, 5.0, 9.0, 5.0, 5.0, 5.0, 5.0, 5.0], vol=0.0) + line("QUIET", [2.0] * 4, day(8))
    cases = [("crafted", crafted)] + [(f"seed {s}", random_rows(random.Random(s))) for s in range(6)]
    for label, rows in cases:
        full = built(m, rows)[0]
        if len(full) == len(rows):
            f.append(f"{label}: nothing left out, so the cuts show nothing")
        for cut in sorted({r[1] for r in rows})[::3]:
            want = [k for k in full if k[1] <= cut]
            upto = [r for r in rows if r[1] <= cut]
            after = [r for r in rows if r[1] > cut]
            for how, more in (("dropped", []), ("changed", [(s, d, p * 7, 900.0) for s, d, p, _ in after]),
                              ("added", after + [(s, day(1, cut), 1e4, 1.0) for s in {r[0] for r in rows}]
                               + [(f"N{i:03d}", day(1, cut), 9.0, 1.0) for i in range(200)])):
                got = [k for k in built(m, upto + more)[0] if k[1] <= cut]
                if got != want:
                    f.append(f"{label}: rows after {cut} {how} change "
                             f"{in_order(set(got) ^ set(want))[:3]}")
                    if len(f) == 5:   # enough to report, and a mutant caught
                        return f
    return f


def own_row_failures(m=du):
    """A row never vouches for itself, nor one print of a date for another print of that date."""
    f = []
    same(f, "a print after two bars", left_out(m, line("A", [10.0, 10.0, 31.0])), [("A", day(2), 31.0)])
    same(f, "two bad prints on one date", left_out(m, line("A", [10.0, 10.0]) + [("A", day(2), 31.0, 5.0),
                                                                              ("A", day(2), 32.0, 5.0)]),
         [("A", day(2), 31.0), ("A", day(2), 32.0)])
    same(f, "a quote beside its date's own trade", left_out(m, line("A", [10.0, 10.0, 10.0]) + [
        ("A", day(3), 14.0, 5.0), ("A", day(3), 14.0, 0.0)]), [("A", day(3), 14.0)])
    same(f, "a volume-free line's spike", left_out(m, line("A", [10.0, 10.0, 31.0], vol=0.0)), [("A", day(2), 31.0)])
    return f


# ---------------------------------------------------------------- closed days

def closed_day_failures(m=du):
    """The two Sao Paulo holidays the ranking met, by their counts, and the benchmark's own row."""
    f = []
    for label, n, usual, on_day in (("2009-12-24", 335, 201, 2), ("2017-06-15", 376, 236, 1)):
        days = list(weekdays(D0, day(15)))
        rows = market(days, n, lambda d: on_day if d == days[10] else usual)
        rows += [("^BVSP", d, 60000.0 if d != days[10] else 180000.0, 0.0) for d in days]
        kept, stats = built(m, rows)
        same(f, f"{label} rows kept on the day", [k[0] for k in kept if k[1] == days[10]], ["^BVSP"])
        same(f, f"{label} rows kept", len(kept), len(rows) - n)
        same(f, f"{label} dates", stats["closed_dates"],
             [{"date": days[10].isoformat(), "traded": on_day, "ref": float(usual)}])
    # 19 lines and a benchmark that trades: the benchmark would lift the count to the floor of 20
    days = [day(i) for i in range(6)]
    rows = market(days, 19, lambda d: 1 if d == days[5] else 19) + [("^BVSP", d, 100.0, 9.0) for d in days]
    same(f, "a benchmark in the count", built(m, rows)[1]["closed_day"], 0)
    return f


def holiday_week_failures(m=du):
    days = [day(i) for i in range(24)]
    shut = set(days[10:18])
    kept = built(m, market(days, 30, lambda d: 0 if d in shut else 30))[0]
    f = []
    same(f, "dates kept over eight holidays", sorted({k[1] for k in kept}), [d for d in days if d not in shut])
    # a line's prints of a closed day, day 6, are no reference for its next bar
    base = market(days[:8], 30, lambda d: 1 if d == days[6] else 30, quoted=False)
    for label, prices, vols in (("a trade", (10.0, 31.0, 31.0), (5.0, 5.0, 5.0)),
                                ("a quote", (10.0, 13.0, 16.5), (5.0, 5.0, 0.0)),
                                ("an early quote", (10.0, 31.0, 31.0), (0.0, 0.0, 0.0))):
        rows = [("A", days[5 + i], p, v) for i, (p, v) in enumerate(zip(prices, vols))]
        same(f, f"{label} after a closed day's print", [r[1] for r in left_out(m, base + rows) if r[0] == "A"],
             days[6:8])
    return f


def closed_floor_failures(m=du):
    f = []
    run = lambda counts, step=1: [d["date"] for d in built(m, market(
        [day(i * step) for i in range(len(counts))], 100, lambda d: counts[(d - D0).days // step],
        quoted=False))[1]["closed_dates"]]
    iso = lambda *ns: [day(n).isoformat() for n in ns]
    same(f, "two earlier dates", run([30, 30, 1]), [])
    same(f, "three earlier dates", run([30, 30, 30, 1]), iso(3))
    same(f, "a median of 19", run([19, 19, 19, 1]), [])
    same(f, "a median of 20", run([20, 20, 20, 1]), iso(3))
    same(f, "exactly half", run([100] * 5 + [50] * 5), [])
    # the third reference date to age out frees the market: dates 0 to 4 at 100 lines, 49 from then on
    same(f, "a market that falls for good", run([100] * 5 + [49] * 25), iso(*range(5, 23)))
    # the median of the ten dates is 80, of the last nine or of all eleven 60
    same(f, "ten dates back and no more", run([60] + [100] * 5 + [60] * 5 + [35]), iso(11))
    same(f, "references 20 days old", run([30, 30, 30, 1], step=6), iso(18))
    same(f, "the oldest over 20 days old", run([30, 30, 30, 1], step=7), [])
    return f


# ---------------------------------------------------------------- traded rows

NATU3 = [10.46, 10.5, 10.29, 10.51, 10.47, 10.99, 10.87, 36.86, 36.86, 10.19, 10.35, 10.51, 10.41, 10.42]


def spike_failures(m=du):
    f = []
    same(f, "NATU3.SA", left_out(m, line("NATU3.SA", NATU3)), [("NATU3.SA", day(7), 36.86), ("NATU3.SA", day(8), 36.86)])
    for to in (30.0, 10 / 3):
        same(f, f"a lasting move to {to:.4g}", left_out(m, line("A", [10.0] * 6 + [to] * 6)),
             [("A", day(i), to) for i in (6, 7, 8)])
    for to in (20.0, 5.0):
        same(f, f"exactly 2x, to {to}", left_out(m, line("A", [10.0] * 6 + [to] * 6)), [])
    for to in (20.01, 4.99):
        same(f, f"just past 2x, to {to}", left_out(m, line("A", [10.0] * 6 + [to] * 6)),
             [("A", day(i), to) for i in (6, 7, 8)])
    # the last bar's five dates are 10, 10, 10, 31 and 31, so it goes; a sixth, another 31, would tie and keep it
    same(f, "five dates back and no more", left_out(m, line("A", [31.0, 10.0, 10.0, 10.0, 31.0, 31.0, 31.0])),
         [("A", day(1), 10.0), ("A", day(4), 31.0), ("A", day(5), 31.0), ("A", day(6), 31.0)])
    same(f, "a first bar", left_out(m, line("A", [10.0])), [])
    same(f, "one agreeing bar of two", left_out(m, line("A", [10.0, 31.0, 10.0])), [("A", day(1), 31.0)])
    return f


def halt_failures(m=du):
    f = []
    for gap, want in ((20, [("A", day(24), 31.0)]), (21, [])):   # the last of five bars is gap days old
        rows = line("A", [10.0], day(4)) + [("A", day(4 + gap), 31.0, 5.0)]
        same(f, f"a move after {gap} days", left_out(m, rows), want)
    for gap, want in ((400, [("A", day(400), 31.0)]), (401, [])):
        same(f, f"a quote {gap} days after the last trade",
             left_out(m, line("A", [10.0]) + [("A", day(gap), 31.0, 0.0)]), want)
    weekly = line("W", [10.0, 10.0, 10.0, 31.0, 10.0], step=7)
    same(f, "a line that trades weekly", left_out(m, weekly), [("W", day(21), 31.0)])
    return f


# ---------------------------------------------------------------- untraded rows

BRSR3 = [(2.42, 1), (2.27, 1), (6.55, 0), (2.35, 1), (6.8, 0), (6.8, 0), (2.27, 1), (6.54, 0), (2.49, 1), (7.19, 0),
         (7.19, 0), (2.49, 1), (2.5, 1), (7.22, 0), (7.22, 0), (2.51, 1), (2.51, 1), (7.0, 0), (2.51, 1)]


def quote_failures(m=du):
    f = []
    rows = [("BRSR3.SA", day(i), p, 266.0 if t else 0.0) for i, (p, t) in enumerate(BRSR3)]
    same(f, "BRSR3.SA", left_out(m, rows), sorted((s, d, p) for s, d, p, v in rows if not v))
    a = line("A", [10.0] * 5) + [("A", day(5), 35.0, 9.0), ("A", day(6), 10.0, 0.0), ("A", day(7), 35.0, 0.0)]
    same(f, "quotes after a rejected trade", left_out(m, a), [("A", day(5), 35.0), ("A", day(7), 35.0)])
    for vol in (0.0, None, -1.0):
        rows = line("A", [10.0] * 3) + [("A", day(3 + i), p, vol) for i, p in enumerate((13.0, 13.01, 7.7, 7.6))]
        same(f, f"quotes about 1.3x, volume {vol}", left_out(m, rows), [("A", day(4), 13.01), ("A", day(6), 7.6)])
    # 1.3 x 1.4 falls just under 1.82 in floating point, and 2.47 / 1.90 just over 1.3
    same(f, "2680.HK, exactly 1.3x", left_out(m, line("2680.HK", [1.4]) + [("2680.HK", day(1), 1.82, 0.0)]), [])
    for cents in range(10, 2000, 10):   # every bound a two-decimal price can sit on, both ways: 2.47 / 1.90 rounds over
        p, q = cents / 100, cents * 13 / 1000
        if left_out(m, line("A", [p]) + [("A", day(1), q, 0.0)]) or left_out(m, line("A", [q]) + [("A", day(1), p, 0.0)]):
            f.append(f"exactly 1.3x between {p} and {q} left out")
            break
    return f


def never_traded_failures(m=du):
    f = []
    same(f, "a line with no volume", left_out(m, line("A", [10.0] * 5 + [31.0] + [15.0] * 4, vol=0.0)),
         [("A", day(5), 31.0)])
    # traded once, then 21 stale quotes at another price: the trade still judges them, and the resumed trade stays
    rows = line("A", [10.0]) + line("A", [35.0] * 21, day(1), vol=0.0) + [("A", day(22), 10.0, 5.0)]
    same(f, "stale quotes over a halt", left_out(m, rows), [("A", day(i), 35.0) for i in range(1, 22)])
    # quotes before the first trade are judged on the quotes before them
    rows = line("A", [35.0] * 4, vol=0.0) + line("A", [10.0] * 3, day(4))
    same(f, "quotes before the first trade", left_out(m, rows), [])
    return f


# ---------------------------------------------------------------- shape of the call

def duplicate_failures(m=du):
    f, rng = [], random.Random(4)
    rows = random_rows(rng) + [("L00", day(9), 7.0, 5.0), ("L00", day(9), 9.0, 0.0)]
    want = built(m, rows)[0]
    for _ in range(3):
        rng.shuffle(rows)
        same(f, "another insert order", built(m, rows)[0] == want, True)
    # five copies of one bad print are one date, so the return bar still has three of its four dates
    rows = line("A", [10.0] * 3) + [("A", day(3), 31.0, 5.0)] * 5 + [("A", day(4), 10.0, 5.0)]
    same(f, "copies of a bad print", left_out(m, rows), [("A", day(3), 31.0)] * 5)
    # a date's highest price is the one that votes, and the one a quote is held to
    two = line("A", [10.0]) + [("A", day(1), 10.0, 5.0)]
    same(f, "two prints of a date vote", left_out(m, two + [("A", day(1), 31.0, 5.0), ("A", day(2), 31.0, 5.0)]),
         [("A", day(1), 31.0)])
    same(f, "a quote after two prints", left_out(m, two + [("A", day(1), 13.0, 5.0), ("A", day(2), 16.5, 0.0)]), [])
    days = [day(i) for i in range(5)]
    rows = market(days, 30, lambda d: 10 if d == days[4] else 30, quoted=False)
    rows += [r for r in rows if r[1] == days[4]]
    same(f, "copies in the closed-day count", built(m, rows)[1]["closed_dates"],
         [{"date": days[4].isoformat(), "traded": 10, "ref": 30.0}])
    return f


HHI = [(118.0, 23.83), (116.25, 114.36), (118.0, 23.83), (116.5, 114.6), (117.0, 23.63), (119.5, 24.13),
       (118.5, 116.57), (120.0, 24.23), (119.0, 117.06), (119.0, 24.03)]


def price_column_failures(m=du):
    f = []
    rows = [("HHI.L", day(i), c, 1000.0, a) for i, (c, a) in enumerate(HHI)]
    same(f, "HHI.L on the close", left_out(m, rows), [])
    same(f, "HHI.L on adjClose", left_out(m, rows, price="adjClose"),
         [("HHI.L", day(i), HHI[i][0]) for i in (1, 3, 6, 8)])
    return f


def stats_failures(m=du):
    f = []
    rows = random_rows(random.Random(9)) + [("L01", day(3), None, 5.0), ("L01", day(4), 0.0, 5.0),
                                            ("L01", day(5), -2.0, 0.0)]
    kept, stats = built(m, rows)
    same(f, "keys", sorted(stats), sorted(("rows", "kept", "closed_dates", *REASONS)))
    same(f, "rows and kept", (stats.get("rows"), stats.get("kept")), (len(rows), len(kept)))
    same(f, "reasons", sum(stats.get(k, 0) for k in REASONS), len(rows) - len(kept))
    same(f, "nonpositive", stats.get("nonpositive"), 3)
    for bad in (float("nan"), float("inf")):   # DuckDB orders nan above every number
        kept, s = built(m, line("A", [bad, 5.0, 5.0]))
        same(f, f"a price of {bad}", ([k[2] for k in kept], s["nonpositive"]), ([5.0, 5.0], 1))
    if not all(stats.get(k) for k in REASONS):
        f.append(f"a reason never met: {stats}")
    quoted = line("O'K.L", [10.0] * 4 + [31.0])
    same(f, "a quote in a symbol", left_out(m, quoted), [("O'K.L", day(4), 31.0)])
    return f


def refusal_failures(m=du):
    """A refused or broken call writes nothing; a second call gives the same table."""
    f = []
    rows = random_rows(random.Random(2))

    def refused(label, con, cfg, say, src="prices_cache", **kw):
        before = con.execute(f"SELECT * FROM {src} ORDER BY ALL").fetchall()
        try:
            m.build_signal_prices(con, BENCH, cfg, source=src, **kw)
            f.append(f"{label}: not refused")
        except ValueError as e:
            if say not in str(e):
                f.append(f"{label}: refused with {e}")
        same(f, f"{label}: source", con.execute(f"SELECT * FROM {src} ORDER BY ALL").fetchall() == before, True)
        same(f, f"{label}: tables", [t for t, in con.execute("SHOW TABLES").fetchall()], [src])

    v5 = m.DATA_CHECKS_V5
    refused("dc-4", source(rows), m.DATA_CHECKS_V4, "dc-4")
    for key in CONFIG:
        for bad in (None, "2", True, -1, float("nan")):
            refused(f"{key} {bad}", source(rows[:9]), {**v5, "signal_prices": {**v5["signal_prices"], key: bad}}, key)
    refused("no such price", source(rows), v5, "open", price="open")
    for col in ("symbol", "volume"):
        con = source(rows[:9])
        con.execute(f"ALTER TABLE prices_cache DROP COLUMN {col}")
        refused(f"no {col}", con, v5, col)
    refused("a working table's name", source(rows), v5, "_sp_rows", table="_sp_rows")
    refused("the table as its own source", source(rows), v5, "prices_cache", table="prices_cache")
    con = source(rows)
    con.execute("ALTER TABLE prices_cache ADD COLUMN rowid INTEGER DEFAULT 1")
    refused("a rowid column", con, v5, "rowid")
    con = duckdb.connect()
    con.execute("CREATE TABLE prices_cache(dummy INTEGER)")
    refused("an empty fetch", con, v5, "trade_epoch")

    con = source([])
    stats = m.build_signal_prices(con, BENCH, v5)
    same(f, "a typed empty source", (dump(con), stats["rows"], stats["kept"]), ([], 0, 0))
    con = source(rows, "fetched")
    raw = dump(con, "fetched")
    m.build_signal_prices(con, BENCH, v5, source="fetched", table="ranked")
    first = dump(con, "ranked")
    same(f, "other table names", first == built(m, rows)[0], True)
    m.build_signal_prices(con, BENCH, v5, source="fetched", table="ranked")
    same(f, "a second call", dump(con, "ranked") == first, True)
    same(f, "the source after two calls", dump(con, "fetched") == raw, True)
    same(f, "columns", [r[:2] for r in con.execute("DESCRIBE ranked").fetchall()],
         [r[:2] for r in con.execute("DESCRIBE fetched").fetchall()])

    class Breaks:
        """A connection whose n-th statement raises."""

        def __init__(self, con, n):
            self.con, self.n = con, n

        def execute(self, *a):
            self.n -= 1
            if self.n < 0:
                raise RuntimeError("injected")
            return self.con.execute(*a)

    broke = 0
    for n in range(60):
        con = source(rows)
        con.execute("CREATE TABLE signal_prices AS SELECT * FROM prices_cache LIMIT 3")
        old, raw = dump(con), dump(con, "prices_cache")
        try:
            m.build_signal_prices(Breaks(con, n), BENCH, v5)
            break
        except RuntimeError:
            broke += 1
        if dump(con, "prices_cache") != raw:
            f.append(f"an error at statement {n} changed the source")
        if dump(con) not in (old, first):
            f.append(f"an error at statement {n} left part of a table")
        m.build_signal_prices(con, BENCH, v5)
        if dump(con) != first:
            f.append(f"a retry after an error at statement {n} differs")
    if broke < 3:
        f.append(f"only {broke} statements to break")
    return f[:6]


def config_failures(m=du):
    f = []
    v4, v5 = m.DATA_CHECKS_V4, m.DATA_CHECKS_V5
    same(f, "dc-5 beside dc-4", {k: v for k, v in v5.items() if k not in ("version", "signal_prices")},
         {k: v for k, v in v4.items() if k != "version"})
    same(f, "version", (v5["version"], m.DATA_CHECKS_BY_VERSION.get("dc-5") is v5), ("dc-5", True))
    cfg = v5.get("signal_prices", {})
    same(f, "numbers", {k: v for k, v in cfg.items() if k != "rule"}, CONFIG)
    if not isinstance(cfg.get("rule"), str):
        f.append("no rule text")
    for v, c in m.DATA_CHECKS_BY_VERSION.items():
        if v in ("dc-1", "dc-2", "dc-3", "dc-4") and "signal_prices" in c:
            f.append(f"signal_prices on {v}")
        if ("signal_prices" in m.DataChecks("on", c).block()) != ("signal_prices" in c):
            f.append(f"{v}'s block and config disagree on signal_prices")
    rows = random_rows(random.Random(1))
    con, dc = source(rows), m.DataChecks("on", v5)
    same(f, "a block with nothing recorded", dc.block().get("signal_prices", "absent"), None)
    dc.rank_table(con, BENCH)
    kept, stats = built(m, rows)
    same(f, "the table and the block", (dump(con) == kept, dc.block().get("signal_prices")), (True, stats))
    con = source(line("HHI.L", [118.0, 118.0, 118.0]) + [("HHI.L", day(3), 118.0, 1000.0, 23.83)])
    dc = m.DataChecks("on", v5)
    dc.rank_table(con, BENCH, price="adjClose")
    same(f, "the price ranked on", len(dump(con)), 3)
    # uncapped checks nothing: the table is prices_cache as the run leaves it
    con, off = source(rows), m.DataChecks("uncapped", v5)
    off.rank_table(con, BENCH)
    con.execute("DELETE FROM prices_cache WHERE symbol = 'L00'")
    same(f, "uncapped", (dump(con) == dump(con, "prices_cache"), off.block()["signal_prices"]), (True, None))
    try:
        json.dumps(dc.block())
    except TypeError as e:
        f.append(f"the block isn't JSON: {e}")
    return f


SCENARIOS = {"no later bar": later_bar_failures, "own row": own_row_failures, "closed days": closed_day_failures,
             "a holiday week": holiday_week_failures, "closed-day floors": closed_floor_failures,
             "spikes": spike_failures, "halts": halt_failures, "quotes": quote_failures,
             "lines that never trade": never_traded_failures, "duplicates": duplicate_failures,
             "price column": price_column_failures, "stats": stats_failures, "refusals": refusal_failures,
             "config": config_failures}
UNSIGNED = "an unsigned date subtracted the wrong way"   # the one that has to raise, as it would on a fetch
# {label: (scenario, old, new)}: a replacement in data_utils.py that the scenario has to catch
MUTANTS = {
    "closed-day reference looks ahead": ("no later bar", "GROUP BY trade_epoch ORDER BY trade_epoch ASC",
                                          "GROUP BY trade_epoch ORDER BY trade_epoch DESC"),
    "later prices in the history": ("no later bar", "LAG({col}, {i}) OVER w", "{'LEAD' if col == 'px' else 'LAG'}({col}, {i}) OVER w"),
    "ever traded instead of traded before today": ("no later bar", "t.trade_epoch IS NULL AS before_trade",
                                                    "r.symbol NOT IN (SELECT symbol FROM kept) AS before_trade"),
    "trade sees its own date": ("own row", 'r.trade_epoch > f.trade_epoch"""', 'r.trade_epoch >= f.trade_epoch"""'),
    "quote sees today's trade": ("own row", "r.trade_epoch > t.trade_epoch", "r.trade_epoch >= t.trade_epoch"),
    "early quote sees its own date": ("own row", "r.trade_epoch > f.trade_epoch\n", "r.trade_epoch >= f.trade_epoch\n"),
    "zero closed-day ratio": ("closed days", '"closed_day_ratio": 0.5, "closed_day_dates"',
                              '"closed_day_ratio": 0, "closed_day_dates"'),
    "benchmark counted": ("closed days", "WHERE {nonbench}\n        GROUP BY trade_epoch",
                          "GROUP BY trade_epoch"),
    "benchmark tested": ("closed days", 'FROM {source} p WHERE {nonbench}"""', 'FROM {source} p"""'),
    "one reference date": ("spikes", '"spike_dates": 5', '"spike_dates": 1'),
    "one agreeing price suffices": ("spikes", "c['spike_ratio'])}, 1, -1)", "c['spike_ratio'])}, {c['spike_dates']}, -1)"),
    "all prices must agree": ("spikes", "c['spike_ratio'])}, 1, -1)", "c['spike_ratio'])}, 0, -1)"),
    "quotes vote on trades": ("quotes", '_signal_history("trades", c)',
                              '_signal_history("(SELECT * FROM _sp_rows WHERE reason IS NULL)", c)'),
    "rejected trade vouches for quotes": ("quotes", "WHERE NOT spike GROUP BY symbol, trade_epoch",
                                         "GROUP BY symbol, trade_epoch"),
    "six dates vote": ("spikes", '"spike_dates": 5', '"spike_dates": 6'),
    "nine dates in the median": ("closed-day floors", '"closed_day_dates": 10', '"closed_day_dates": 9'),
    "eleven dates in the median": ("closed-day floors", '"closed_day_dates": 10', '"closed_day_dates": 11'),
    "a date's lowest price votes": ("duplicates", "MAX(px) AS px FROM {rows}", "MIN(px) AS px FROM {rows}"),
    "a quote held to the lowest trade": ("duplicates", "MAX(px) AS px FROM _sp_trades", "MIN(px) AS px FROM _sp_trades"),
    UNSIGNED: ("spikes", "r.trade_epoch - f.trade_epoch BETWEEN {LAG_DAY} AND {span}",
               "f.trade_epoch - r.trade_epoch BETWEEN -{span} AND -{LAG_DAY}"),
    "a working table's name let in": ("refusals", " or source.lower() in temps or table.lower() in temps", ""),
    "three quarters must agree": ("spikes", "c['spike_ratio'])}, 1, -1)", "c['spike_ratio'])}, 1, -3)"),
    "upward spikes only": ("spikes", "GREATEST({a}, {b}) / LEAST({a}, {b})", "{a} / {b}"),
    "exclusive spike bound": ("spikes", "ratio * (1 + 1e-9)", "ratio * (1 - 1e-9)"),
    "closed dates in history": ("a holiday week", "continue\n        history.append((epoch, traded))",
                                "pass\n        history.append((epoch, traded))"),
    "no room for the division's rounding": ("quotes", "ratio * (1 + 1e-9)", "ratio"),
    "a nan price passes": ("stats", " OR NOT isfinite({price}::DOUBLE)", ""),
    "a rowid column let in": ("refusals", 'if "rowid" in columns:', "if False:"),
    "closed day's trades vote": ("a holiday week", '_signal_history("trades", c)',
                                 "_signal_history(\"(FROM _sp_rows WHERE traded AND COALESCE(reason, '') <> 'nonpositive')\", c)"),
    "closed day's quotes vote": ("a holiday week", '_signal_history("early", c)', "_signal_history(\"(FROM early UNION ALL "
                                 "BY NAME SELECT symbol, trade_epoch, px FROM _sp_rows WHERE reason = 'closed_day')\", c)"),
    "closed day's trades vouch for quotes": (
        "a holiday week", "MAX(px) AS px FROM _sp_trades\n                      WHERE NOT spike",
        "MAX(px) AS px FROM (FROM _sp_trades UNION ALL BY NAME SELECT symbol, trade_epoch, px, FALSE AS spike "
        "FROM _sp_rows WHERE traded AND reason = 'closed_day')\n                      WHERE NOT spike"),
    "no check before the first trade": ("lines that never trade", "FROM quotes WHERE before_trade)",
                                        "FROM quotes WHERE FALSE)"),
    "use the early quote test after a halt": ("lines that never trade", "t.trade_epoch IS NULL AS before_trade",
                                              "t.trade_epoch IS NULL OR r.trade_epoch - t.trade_epoch > "
                                              '{c["spike_days"] * LAG_DAY} AS before_trade'),
    "trade reference expires early": ("halts", '"spike_days": 20', '"spike_days": 19'),
    "trade reference expires late": ("halts", '"spike_days": 20', '"spike_days": 21'),
    "quote reference expires early": ("halts", '"quote_days": 400', '"quote_days": 399'),
    "quote reference expires late": ("halts", '"quote_days": 400', '"quote_days": 401'),
    "two dates suffice": ("closed-day floors", '"closed_day_min_dates": 3', '"closed_day_min_dates": 2'),
    "four dates needed": ("closed-day floors", '"closed_day_min_dates": 3', '"closed_day_min_dates": 4'),
    "median floor one lower": ("closed-day floors", '"closed_day_min_ref": 20, "spike_ratio"',
                               '"closed_day_min_ref": 19, "spike_ratio"'),
    "median floor one higher": ("closed-day floors", '"closed_day_min_ref": 20, "spike_ratio"',
                                '"closed_day_min_ref": 21, "spike_ratio"'),
    "half the market closed": ("closed-day floors", 'traded < c["closed_day_ratio"]', 'traded <= c["closed_day_ratio"]'),
    "closed-day reference expires early": ("closed-day floors", '"closed_day_days": 20', '"closed_day_days": 19'),
    "closed-day reference expires late": ("closed-day floors", '"closed_day_days": 20', '"closed_day_days": 21'),
    # Take the last frame for each date after LAG has counted every copy.
    "each print votes": ("duplicates",
                          "FROM ({daily}) WINDOW w AS (PARTITION BY symbol ORDER BY trade_epoch)",
                          "FROM {rows} WINDOW w AS (PARTITION BY symbol ORDER BY trade_epoch, rid) "
                          "QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, trade_epoch ORDER BY rid DESC) = 1"),
    "each print counts as a symbol": ("duplicates", "COUNT(DISTINCT symbol) FILTER (WHERE volume > 0)",
                                      "COUNT(symbol) FILTER (WHERE volume > 0)"),
    "signal prices on dc-4": ("config", 'DATA_CHECKS_V4 = {**DATA_CHECKS_V3,',
                              'DATA_CHECKS_V4 = {**DATA_CHECKS_V3, "signal_prices": {},'),
    "rank table drops its counts": ("config", "self.signal_prices = build_signal_prices(", "build_signal_prices("),
    "rank table drops its price": ("config", "self.cfg, price=price)", "self.cfg)"),
    "rank table a copy when uncapped": ("config", "CREATE OR REPLACE VIEW signal_prices", "CREATE OR REPLACE TABLE signal_prices"),
    "always write signal prices": ("config", ' if "signal_prices" in self.cfg else {}', ""),
    "no same-table check": ("refusals", "source.lower() == table.lower() or ", ""),
    "delete rejected rows from source": ("refusals", "p.rowid = d.rid",
                                         "p.rowid = d.rid; DELETE FROM {source} WHERE rowid IN (SELECT rid FROM _sp_drop)"),
    "ignore price column": ("price column", "price = identifier(price)", 'price = identifier("close")'),
    "omit spike count": ("stats", "COUNT(*) FROM _sp_drop GROUP BY reason",
                         "COUNT(*) FROM _sp_drop WHERE reason <> 'spike' GROUP BY reason"),
}


def main():
    ran = 0
    for name, failures in SCENARIOS.items():
        got = failures()
        if got:
            raise SystemExit(f"FAIL: {name}: {got}")
        ran += 1
    text = open(du.__file__).read()
    for label, (scenario, old, new) in MUTANTS.items():
        def check(src, failures=SCENARIOS[scenario]):
            try:
                return failures(from_text(src, du.__file__, "data_utils_mutant"))
            except duckdb.OutOfRangeException as e:
                return [f"error: {e}"]

        survived, raised = mutant_results(text, {label: [(old, new)]}, check, "test_signal_prices")
        if survived or bool(raised) != (label == UNSIGNED):
            raise SystemExit(f"FAIL: must-fail mutant {'passed' if survived else 'failed by raising, or did not'}: {label}")
        ran += 1
    print(f"test_signal_prices: PASS ({ran} checks)")


if __name__ == "__main__":
    main()
