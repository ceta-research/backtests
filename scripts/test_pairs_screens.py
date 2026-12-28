#!/usr/bin/env python3
"""Offline check of the three pairs screens against their backtests (no network).

pairs-fundamentals/screen.py, pairs-zscore/screen.py and pairs-multi-pair/screen.py list the pairs their backtest
forms for the screen day's calendar year (pairs_screens.run_day: the backtest's own fetch and form_pairs). The
oracle is the code at BEFORE, the commit these screens still had their own SQL at: its backtest.py and its
pairs_universe.py, loaded together, form each year's pairs on the made-up markets of the three topic tests
(test_pairs_fundamentals, test_pairs_zscore, test_pairs_multi_pair) and on the lines added below. The backtests
themselves must still run as they did there: the same results JSON and the same warehouse SQL.

The z-scores are redone with pairs_math's plain arithmetic. pairs-fundamentals gives the one its backtest enters on,
on the pair's last common bar of the year before; the other two the 40-bar one of the pair's last bar, which is a
bar of the screen's year on one of the 14 days to the day, inside the pair's delisting bound.

Every mutant must trip a check on a wrong value; one caught only by an exception fails the test.

Usage:
    python scripts/test_pairs_screens.py [repo root]
"""
import ast
import contextlib
import csv
import functools
import importlib.util
import io
import itertools
import json
import math
import os
import sys
import tempfile
from datetime import date, timedelta
from unittest import mock

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))

import test_pairs_multi_pair as M  # noqa: E402  (blocks the network; adds its lines to Z's market)
import test_pairs_fundamentals as F  # noqa: E402
import data_utils  # noqa: E402
import pairs_screens  # noqa: E402
import pairs_universe  # noqa: E402
import screens  # noqa: E402
from bulk_rows import insert_rows  # noqa: E402
from cr_client import RowLimitError  # noqa: E402
from lag_fixture import fixture_lag  # noqa: E402
from pairs_math import ols_beta, spread_vol, zscore  # noqa: E402
from source_text import from_text, git_text  # noqa: E402
from test_52wh_selection import Capped, bound  # noqa: E402

Z = M.Z
BEFORE = "e0efc0ac"   # main before the screens ran their backtests' code
TOPICS = ("pairs-fundamentals", "pairs-zscore", "pairs-multi-pair")
TESTS = dict(zip(TOPICS, (F, Z, M)))                     # each topic's own test: its load() and its market
WH = {"pairs-fundamentals": F.WH, "pairs-zscore": Z.WH, "pairs-multi-pair": Z.WH}
ROLLING = TOPICS[1:]
XETRA = ["XETRA"]
ONE = timedelta(days=1)
D = date
JUL1, TODAY = D(2020, 7, 1), D(2021, 1, 5)
BASE = ("symbol_a", "symbol_b", "sector", "correlation", "beta", "z", "z_date", "side", "last_bar")
EXTRA = {"pairs-fundamentals": (), "pairs-zscore": ("half_life",), "pairs-multi-pair": ("half_life", "spread_vol")}
SHORT_A, LONG_A = "short A, long B", "long A, short B"


# --- lines this file adds to the z-score market -----------------------------------------------------

def slow(target, amp):
    """(A, B) bars that form on 2019 with a half-life of `target` days, then flat as formed() leaves them."""
    a, b = Z.tuned(target, amp)
    for d in Z.span(Z.T20, Z.END):
        a[d], b[d] = 100.0 * math.exp(Z.noise(d)), 100.0
    return a, b


SLOW = 60.5        # past the 60 days a pair may take
GAP39 = (D(2019, 10, 13), D(2019, 12, 22))   # 80 days before 2020 to here: 39 bars follow by 30 January 2020
MAR2 = D(2020, 3, 2)
# A one-day jump of the oscillation filter's second tier. It deletes a line's flagged bars from 5 on: a jump between
# two lone bars is one, a jump in 2019's full run is two (itself and the drop after it).
FLIP = 1.75
FLIP_DAYS = [D(y, 6, 11) for y in (2010, 2011, 2012)]
FLIP_2019 = D(2019, 6, 11)
_mark = [len(rows) for rows in (Z.PROFILE, Z.METRICS, Z.EOD)]
_taken = set(Z.PX) | {row[1] for row in Z.PROFILE}
ADDED = {
    # half-lives: XH1 ranks second of four and is out; XH3A has a twin, so the leg holds 8 candidates of 9 listed
    "ZHALF": {"XH0": Z.formed(2019, Z.AMP), "XH1": slow(SLOW, 0.060), "XH2": Z.formed(2019, Z.AMP + 0.012),
              "XH3": Z.formed(2019, Z.AMP + 0.014)},
    # last bars: XB0's A leg is delisted on 2 March 2020 and its last print repeats; XB1's left the list a month
    # before 2020 began, so another holder's; XB2 has 39 common bars on 30 January; XB3's spread is flat in 2020
    "ZLAST": {"XB0": Z.formed(2019, Z.AMP), "XB1": Z.formed(2019, Z.AMP + 0.002),
              "XB2": Z.formed(2019, Z.AMP + 0.004, b_gap=GAP39),
              "XB3": Z.formed(2019, Z.AMP + 0.006, a_flat=100.0)},
    # the oscillation filter over a line's whole history: XF5A holds five flagged bars, XF4A four, two each in 2019
    "ZFLIP": {"XF5": Z.formed(2019, Z.AMP), "XF4": Z.formed(2019, Z.AMP + 0.002)},
}
for _name, _flips in (("XF5", FLIP_DAYS), ("XF4", FLIP_DAYS[1:])):
    _a = ADDED["ZFLIP"][_name][0]
    for _d in _flips:
        _a.update({_d - ONE: 100.0, _d: 100.0 * FLIP, _d + ONE: 100.0})
    _a[FLIP_2019] *= FLIP
for _leg, _pairs in ADDED.items():
    for _name, _legs in _pairs.items():
        for _side, _px in zip("AB", _legs):
            Z.line(_name + _side, _leg, _name, _px)
Z.line("XH3AX", "ZHALF", "XH3", {d: 1.1 * p for d, p in ADDED["ZHALF"]["XH3"][0].items()})
CLASH = sorted(_taken & (set(ADDED) | {row[0] for row in Z.PROFILE[_mark[0]:]}))
for _table, _rows, _n in zip(("profile", "key_metrics", "stock_eod"), (Z.PROFILE, Z.METRICS, Z.EOD), _mark):
    insert_rows(Z.WH.con, _table, _rows[_n:])   # the stand-in warehouse was loaded before these lines existed
Z.WH.con.execute("INSERT INTO delisted_companies VALUES ('XB0A', '2020-03-02'), ('XB1A', '2019-12-01')")


# --- the two sides ----------------------------------------------------------------------------------

put = mock.patch.object


def file_text(path):
    with open(os.path.join(ROOT, path), encoding="utf-8") as fh:
        return fh.read()


LAG = fixture_lag({row[1] for row in Z.PROFILE} | {row[1] for row in F.PROFILE})
OLD, NOW, SCREEN = {}, {}, {}      # {topic: module}, filled by load_all


def load_all():
    """The three topics at BEFORE, on its pairs_universe.py, and as they are, each with its screen.py."""
    old = from_text(git_text(ROOT, BEFORE, "pairs_universe.py"), pairs_universe.__file__, "pairs_universe")
    old.print = lambda *a, **k: None
    old.LAG_RULES = pairs_universe.LAG_RULES = LAG
    for topic, test in TESTS.items():
        with bound("pairs_universe", old):
            OLD[topic] = test.load(git_text(ROOT, BEFORE, f"{topic}/backtest.py"))
        NOW[topic] = test.load(file_text(f"{topic}/backtest.py"))
        spec = importlib.util.spec_from_file_location("screen_" + topic.replace("-", "_"),
                                                      os.path.join(ROOT, topic, "screen.py"))
        SCREEN[topic] = importlib.util.module_from_spec(spec)
        with bound("backtest", NOW[topic]):
            spec.loader.exec_module(SCREEN[topic])


_OLD_RUNS = {}


def before(topic, leg, offset_days=1):
    """{year: (the pairs BEFORE's backtest publishes, its entered pairs or None, its candidate count)} on a leg."""
    key = topic, tuple(leg), offset_days
    if key not in _OLD_RUNS:
        mod, wh = OLD[topic], WH[topic]
        with put(mod, "MIN_CANDIDATES", 0):
            con, per_year = mod.fetch_data_via_api(wh, leg, offset_days=offset_days)
        ltp = mod.PairLtp(con, mod.load_delist_bounds(wh))
        if topic == "pairs-multi-pair":
            recs = [{"year": r["year"], **r["formation"], "entered": {(p["sym_a"], p["sym_b"]): p for p in r["pairs"]}}
                    for r in mod.run_backtest_multi(con, offset_days=offset_days, ltp=ltp)[0]]
        else:
            recs = mod.run_backtest(con, offset_days=offset_days, ltp=ltp)
            recs = recs[0] if topic == "pairs-zscore" else recs
        _OLD_RUNS[key] = {r["year"]: ([(p["a"], p["b"], p["sector"], p["corr"]) for p in r["pairs"]], r.get("entered"),
                                      r["pairs_entered"], per_year[r["year"]]["candidates"]) for r in recs}
        con.close()
    return _OLD_RUNS[key]


def rows_of(topic, leg, day, offset_days=1, today=TODAY):
    """pairs_screens.run_day on a leg, as the topic's screen.py calls it: (rows, candidates)."""
    scr = SCREEN[topic]
    with contextlib.redirect_stdout(io.StringIO()):
        return pairs_screens.run_day(scr.backtest, scr.figures, WH[topic], leg, day, offset_days=offset_days, today=today)


def by_pair(topic, leg, day, **kw):
    """{pair name: its row}: every pair of the markets is <name>A and <name>B."""
    return {r["symbol_a"][:-1]: r for r in rows_of(topic, leg, day, **kw)[0]}


def names(rows):
    return [(r["symbol_a"], r["symbol_b"], r["sector"], r["correlation"]) for r in rows]


def near(x, y, tol=1.5e-6):
    return x is y if x is None or y is None else abs(x - y) <= tol * max(1.0, abs(y))


# --- D1 to D4, D9: the pairs -------------------------------------------------------------------------

def book_checks():
    """The screen's pairs are the published selection of a run, in its order, on two years, at both offsets."""
    legs = {"pairs-fundamentals": (XETRA, ["ZCASH", "ZTHREE"], ["ZSIG"]),
            "pairs-zscore": (XETRA, ["ZWIN", "ZWOUT"], ["ZHALF"], ["ZFLIP"]),
            "pairs-multi-pair": (XETRA, ["MPBOUND", "MPOUT"], ["ZHALF"])}
    for topic in TOPICS:
        for leg in legs[topic]:
            for day in (JUL1, D(2019, 7, 1)):
                want, _, _, count = before(topic, leg)[day.year]
                rows, got_count = rows_of(topic, leg, day)
                if names(rows) != want or (day == JUL1 and not want and leg != ["ZFLIP"]):
                    yield f"{topic} {leg} {day}: {names(rows)} != the backtest's {want}"
                if got_count != count:
                    yield f"{topic} {leg} {day}: {got_count} candidates, the backtest has {count}"
                if any(tuple(r) != BASE + EXTRA[topic] for r in rows):
                    yield f"{topic}: a row's fields are {[tuple(r) for r in rows][:1]}"
        want = before(topic, XETRA, 0)[2020][0]
        if names(rows_of(topic, XETRA, JUL1, offset_days=0)[0]) != want:
            yield f"{topic}: the pairs at offset 0 are not the backtest's"


def cut_checks():
    """What the hand-made lines pin: the 20-pair cut, the half-life, the listing rule, both exchanges, the twins."""
    for topic in TOPICS:
        rows = rows_of(topic, XETRA, JUL1)[0]
        legs = {s for r in rows for s in (r["symbol_a"], r["symbol_b"])}
        if len(rows) != 20 or "P20A" in legs:
            yield f"{topic}: {len(rows)} pairs on XETRA (want 20, without the 21st)"
        if "USX" in legs or "P09B" not in legs and topic != "pairs-fundamentals":
            yield f"{topic}: a foreign line on XETRA took part: {sorted(legs)}"
        if "P00AX" in legs or "P01AX" in legs:
            yield f"{topic}: a twin took part"
    two = {"pairs-fundamentals": (["ZCASH", "ZTHREE"], {"C1", "C2", "T1", "T2", "T3"}),
           "pairs-zscore": (["ZWIN", "ZWOUT"], {"W0", "W1", "W2", "W3", "X0", "X1", "X2"}),
           "pairs-multi-pair": (["MPBOUND", "MPOUT"], {"MBD1", "MBD2", "MBD3", "MBD4", "MBD5",
                                                       "MOUT1", "MOUT2", "MOUT3", "MOUT4"})}
    for topic, (leg, want) in two.items():
        got = set(by_pair(topic, leg, JUL1))
        if got != want:
            yield f"{topic}: {leg} forms {sorted(got)}, want {sorted(want)}"
        if topic in ROLLING and not before(topic, leg)[2020][2] < len(want):
            yield f"fixture: every pair of {leg} is entered"
    for topic in ROLLING:
        got = [r["symbol_a"][:-1] for r in rows_of(topic, ["ZHALF"], JUL1)[0]]
        if got != ["XH0", "XH2", "XH3"]:
            yield f"{topic}: ZHALF forms {got}: XH1's half-life is {SLOW} days, past the 60 a pair may take"
        flips = list(by_pair(topic, ["ZFLIP"], JUL1))
        if flips != ["XF5"]:
            yield f"{topic}: ZFLIP forms {flips}: five flagged bars go, four stay and break the correlation"


def spread_none_checks():
    """A formed pair whose spread parameters are None stays listed, with no beta, z or side."""
    mod = NOW["pairs-fundamentals"]
    real = mod.compute_spread_params
    with put(mod, "compute_spread_params", lambda con, a, b, *x: None if a == "P02A" else real(con, a, b, *x)):
        rows = by_pair("pairs-fundamentals", XETRA, JUL1)
    got = rows.get("P02")
    if got is None or any(got[k] is not None for k in ("beta", "z", "z_date", "side")) or got["last_bar"] != "2020-07-01":
        yield f"a pair without spread parameters: {got}"
    if len(rows) != 20 or rows["P01"]["z"] is None:
        yield "a pair without spread parameters took another's place or its figures"


# --- D5 to D8: the figures ----------------------------------------------------------------------------

def rolling_wanted(name, bar):
    """(beta, half-life, 40-bar z on `bar`) of a z-score market pair that formed on 2019."""
    a, b = Z.PX[name + "A"], Z.PX[name + "B"]
    beta = ols_beta(a, b, Z.T19, Z.Y19_END)
    days = [d for d in Z.span(D(2019, 6, 1), bar) if d in a and d in b][-40:]
    return beta, Z.half_life(a, b), zscore([math.log(a[d]) - beta * math.log(b[d]) for d in days])


def rolling_checks():
    """pairs-zscore's and pairs-multi-pair's figures against plain arithmetic, on a leg with bars after the day."""
    march = D(2020, 3, 10)      # P00's spread jumps that day
    for topic in ROLLING:
        for day in (JUL1, march):
            rows = by_pair(topic, XETRA, day)
            for name in ("P00", "P01", "P11", "P19"):
                r, (beta, hl, z) = rows[name], rolling_wanted(name, day)
                if (not near(r["beta"], beta) or not near(r["half_life"], hl, 1e-4) or not near(r["z"], z, 1e-5)
                        or r["z_date"] != day.isoformat() or r["last_bar"] != day.isoformat()):
                    yield f"{topic} {name} on {day}: {r}, want beta {beta}, half-life {hl}, z {z}"
        if rows["P00"]["side"] != SHORT_A or rows["P01"]["side"] != "":
            yield f"{topic}: sides on {march}: {rows['P00']['side']!r}, {rows['P01']['side']!r}"
    published = before("pairs-multi-pair", XETRA)[2020][1]
    for (a, b), p in published.items():
        r = rows[a[:-1]]
        want = spread_vol(Z.PX[a], Z.PX[b], Z.T19, Z.Y19_END)
        if not near(r["spread_vol"], want, 1e-5) or not near(r["spread_vol"], p["spread_vol_ann"], 1e-5):
            yield f"pairs-multi-pair {a}: spread_vol {r['spread_vol']}, want {want}, the run's {p['spread_vol_ann']}"


def fundamentals_checks():
    """pairs-fundamentals' figures: the z its backtest enters on, whatever the screen's day."""
    for day in (D(2020, 1, 5), JUL1):
        rows = by_pair("pairs-fundamentals", XETRA, day)
        for name, side in (("P00", SHORT_A), ("P01", LONG_A), ("P03", SHORT_A), ("P04", ""), ("P05", LONG_A),
                           ("P06", ""), ("P07", SHORT_A), ("P08", "")):
            r = rows[name]
            beta = ols_beta(F.PX[name + "A"], F.PX[name + "B"], F.T19, F.Y19_END)
            if (not near(r["z"], F.Z_END[name], 1e-5) or not near(r["beta"], beta) or r["side"] != side
                    or r["z_date"] != "2019-12-31"):
                yield f"pairs-fundamentals {name} on {day}: {r}, want z {F.Z_END[name]} on 2019-12-31, side {side!r}"
    late = by_pair("pairs-fundamentals", XETRA, D(2020, 1, 5))["P13"]     # its B leg's first bar is 12 January
    if late["last_bar"] is not None or late["z"] is None or late["z_date"] != "2019-12-31":
        yield f"pairs-fundamentals P13 before its first bar: {late}"
    sig = by_pair("pairs-fundamentals", ["ZSIG"], JUL1)      # S3's and S4's last common bar is 29 December
    if [(sig[k]["z_date"], round(sig[k]["z"], 4)) for k in ("S3", "S4")] != [("2019-12-29", 1.0), ("2019-12-29", -1.0)]:
        yield f"pairs-fundamentals: z on the last common bar: {sig}"


def side_checks():
    """The entry threshold itself gives a side; a hair under it gives none; no z gives None."""
    got = [pairs_screens.side(z, 2.0) for z in (2.0, 1.99, 0.0, -1.99, -2.0, None)]
    if got != [SHORT_A, "", "", "", LONG_A, None]:
        yield f"side at 2.0, 1.99, 0, -1.99, -2.0 and no z: {got}"


def last_bar_checks():
    """The pair's last common bar: of the year, on one of the 14 days to the day, inside the delisting bound."""
    cases = [("ZSTOP", "Y2", D(2020, 1, 25), "2020-01-12"),       # A stops on 12 January: 13 days before
             ("ZSTOP", "Y2", D(2020, 1, 26), None),               # 14
             ("ZWIN", "W2", D(2020, 1, 5), None),                 # no bar of 2020 yet, though December's are near
             ("ZWIN", "W2", D(2020, 1, 12), "2020-01-12"),
             ("ZLAST", "XB0", MAR2, "2020-03-02"),                # delisted that day: bars count 7 days on
             ("ZLAST", "XB0", D(2020, 3, 20), "2020-03-09"),
             ("ZLAST", "XB0", JUL1, None),                        # its repeats still print
             ("ZLAST", "XB1", JUL1, "2020-07-01"),                # an earlier holder's delisting
             ("ZLAST", "XB2", D(2020, 1, 30), "2020-01-30"),
             ("ZLAST", "XB3", JUL1, "2020-07-01")]
    for topic in ROLLING:
        rows_at = functools.cache(lambda leg, day, topic=topic: by_pair(topic, [leg], day))
        for leg, name, day, want in cases:
            r = rows_at(leg, day).get(name)
            if r is None or r["last_bar"] != want:
                yield f"{topic} {name} on {day}: last bar {r and r['last_bar']}, want {want}"
            elif want is None and any(r[k] is not None for k in ("z", "z_date", "side")):
                yield f"{topic} {name} on {day}: a z without a last bar: {r}"
        rows = rows_at("ZLAST", D(2020, 1, 30))
        if any(rows["XB2"][k] is not None for k in ("z", "z_date", "side")):
            yield f"{topic}: a z on 39 common bars: {rows['XB2']}"
        if rows_at("ZLAST", D(2020, 1, 31))["XB2"]["z"] is None:
            yield f"{topic}: no z on 40 common bars"
        flat = rows_at("ZLAST", JUL1)["XB3"]
        if any(flat[k] is not None for k in ("z", "z_date", "side")):
            yield f"{topic}: a z on a flat window: {flat}"
    dead = by_pair("pairs-fundamentals", XETRA, D(2020, 6, 25))["P16"]     # B delisted on 10 June, bars to 10 July
    if dead["last_bar"] != "2020-06-17":
        yield f"pairs-fundamentals P16: last bar {dead['last_bar']}, want 2020-06-17"


def day_checks():
    """run_day refuses a day that isn't over, and reads no bar from today."""
    for day in (TODAY, TODAY + ONE):
        try:
            rows_of("pairs-zscore", XETRA, day)
            yield f"run_day ran on {day}, today being {TODAY}"
        except ValueError:
            pass
    rows, count = rows_of("pairs-zscore", ["ZNONE"], JUL1)
    if (list(rows), count) != ([], 0):
        yield f"a leg with no lines gives {rows}, {count}"
    for topic in TOPICS:
        seen, real = [], NOW[topic].fetch_data_via_api

        def spy(*a, real=real, seen=seen, **kw):
            out = real(*a, **kw)
            seen.extend(out[0].execute(f"SELECT MAX(trade_epoch) FROM {t}").fetchone()[0]
                        for t in ("entry_px", "prices_cache"))
            return out

        with put(NOW[topic], "fetch_data_via_api", spy):
            rows_of(topic, XETRA, D(2020, 1, 3), today=D(2020, 1, 5))
        if seen != [Z.ep(D(2020, 1, 4))] * 2:
            yield f"{topic}: the last entry bar and the last price fetched on 5 January: {seen}"


# --- D10, D11: the backtests are as they were ----------------------------------------------------------

def run_output(mod, test, offset_days):
    """A topic's run_single on XETRA: (the results files' text by name, the warehouse SQL sent)."""
    wh = (Z if test is M else test).WH
    sent = len(wh.sent)
    files = {}
    modes = ("drop", "ltp", "both") if test is F else ("ltp",)
    kw = dict(benchmark_symbol=Z.BENCH, benchmark_name="DAX") if test is M else {}
    end = put(mod, "END_YEAR", M.YEARS3[-1]) if test is M else contextlib.nullcontext()
    for mode in modes:
        with tempfile.TemporaryDirectory() as tmp, end, M.quiet():
            mod.run_single(wh, XETRA, "XETRA", True, 0.03, False, os.path.join(tmp, "returns_XETRA.json"),
                           offset_days=offset_days, exit_method=mode, **kw)
            for name in sorted(os.listdir(tmp)):
                with open(os.path.join(tmp, name)) as fh:
                    files[mode, name] = fh.read()
    return files, wh.sent[sent:]


_OLD_OUTPUT = {}


def run_checks():
    """Each topic's run writes the same files from the same SQL as at BEFORE, at both offsets."""
    for topic, test in TESTS.items():
        for offset in (1, 0):
            if (topic, offset) not in _OLD_OUTPUT:
                _OLD_OUTPUT[topic, offset] = run_output(OLD[topic], test, offset)
            (files, sql), (got, sent) = _OLD_OUTPUT[topic, offset], run_output(NOW[topic], test, offset)
            if not files or got != files:
                yield f"{topic} at offset {offset}: the results files differ: {sorted(files)}, {sorted(got)}"
            if not sql or sent != sql:
                yield f"{topic} at offset {offset}: the warehouse SQL differs"


def window_checks():
    """fetch_universe and fetch_prices read no entry bar and no price past the window's end; a typed window and
    none send the same SQL."""
    years, end = (2020, 2021), D(2020, 1, 5)

    def fetched(win):
        con, sent = duckdb.connect(), len(Z.WH.sent)
        with contextlib.closing(con):
            with M.quiet():
                pairs_universe.fetch_universe(Z.WH, con, XETRA, years, win=win)
                pairs_universe.build_candidates(con, years, 1, 1.0, 30, 200)
                pairs_universe.fetch_prices(Z.WH, con, None, [Z.BENCH], win=win)
            return (con.execute("SELECT MIN(trade_epoch), MAX(trade_epoch) FROM entry_px").fetchone(),
                    con.execute("SELECT MIN(trade_date), MAX(trade_date) FROM prices_cache").fetchone(),
                    Z.WH.sent[sent:])

    ended, plain, typed = (fetched(win) for win in (data_utils.RunWindow(end_date=end), None,
                                                    data_utils.RunWindow.typed(2020)))
    for (entry, price, _), last in ((ended, end), (plain, Z.END)):
        if entry != (Z.ep(Z.T20), Z.ep(last)) or price != (Z.ORIGIN, last):
            yield f"a fetch whose last day is {last}: entry bars {entry}, prices {price}"
    if plain[2] != typed[2]:
        yield "a typed window changes the SQL"


# --- D9, D12, D14, D15: main() -------------------------------------------------------------------------

def run_main(topic, args, today=TODAY, client=None, out=None):
    """The topic's screen.py main() with args: (stdout, stderr)."""
    out, err = out or io.StringIO(), io.StringIO()
    with (put(screens, "CetaResearch", lambda **k: client or WH[topic]), put(screens, "utc_today", lambda: today),
          put(screens, "screen_day", lambda *a, **k: today - ONE), put(sys, "argv", ["screen.py", *args]),
          contextlib.redirect_stdout(out), contextlib.redirect_stderr(err)):
        SCREEN[topic].main()
    return out.getvalue(), err.getvalue()


def provisional_checks():
    """The pairs are provisional on the default day and while the entry window from 1 January is open."""
    jan = ["--exchange", "ZWIN", "--json", "--date", "2020-01-05"]
    for args, today, want in ((jan, D(2020, 1, 12), True), (jan, D(2020, 1, 13), False),
                              (jan + ["--no-next-day"], D(2020, 1, 11), True),
                              (jan + ["--no-next-day"], D(2020, 1, 12), False),
                              (jan[:3], TODAY, True), (jan[:3], D(2020, 7, 2), True),
                              (jan[:4] + ["2020-06-30"], D(2020, 7, 1), False)):
        doc = json.loads(run_main("pairs-zscore", args, today)[0])
        if doc["provisional"] is not want:
            yield f"{args} on {today}: provisional is {doc['provisional']}, want {want}"


def main_checks():
    """Each wrapper's table, CSV, JSON and --output hold run_day's rows; refused days and flags."""
    for topic in TOPICS:
        title = {"pairs-fundamentals": "Pairs Trading", "pairs-zscore": "Z-Score Pairs Trading",
                 "pairs-multi-pair": "Multi-Pair Portfolio"}[topic]
        leg, day = {"pairs-fundamentals": "ZTHREE"}.get(topic, "ZWIN"), D(2020, 1, 5)
        args = ["--exchange", leg, "--date", day.isoformat()]
        rows, count = rows_of(topic, [leg], day)
        want = {"leg": leg, "day": day.isoformat(), "provisional": False, "candidates": count,
                "pairs": [{"rank": i, **r} for i, r in enumerate(rows, 1)]}
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "out.json")
            table, _ = run_main(topic, args + ["--output", path])
            with open(path, encoding="utf-8") as fh:
                saved = json.load(fh)
        text, _ = run_main(topic, args + ["--json"])
        if not rows or json.loads(text) != want or saved != want or list(json.loads(text)) != list(want):
            yield f"{topic} --json: {text}\nwant {json.dumps(want)}"
            continue
        columns = ["rank", *BASE, *EXTRA[topic]]
        sheet, note = run_main(topic, args + ["--csv"])
        got = list(csv.reader(io.StringIO(sheet)))
        cells = [["" if p[c] is None else str(p[c]) for c in columns] for p in want["pairs"]]
        if got != [columns, *cells] or day.isoformat() not in note:
            yield f"{topic} --csv: {got}\nwant {[columns, *cells]}"
        if not table.startswith(f"{title} Screen: {leg} on {day}\n") or "provisional" in table:
            yield f"{topic}'s table head: {table[:200]}"
        if f"Candidates: {count}, under 20" not in table:
            yield f"{topic}'s table doesn't give the leg's {count} candidates against the backtest's 20:\n{table}"
        lines = table.splitlines()
        for p in want["pairs"]:
            line = [x for x in lines if f" {p['symbol_a']} " in x and f" {p['symbol_b']} " in x]
            figures = ["N/A" if p[c] is None else p[c] if isinstance(p[c], str) else f"{p[c]:.4f}"
                       for c in columns[3:] if p[c] != ""]
            at, ok = 0, len(line) == 1
            for cell in figures if ok else ():
                at = line[0].find(cell, at)
                ok, at = ok and at >= 0, at + len(cell)
                if not ok:
                    break
            if not ok:
                yield f"{topic}: {p} isn't on one table line in column order: {line}"
        for bad in (["--date", TODAY.isoformat()], ["--date", "2018-12-31"], ["--frequency", "annual"],
                    ["--risk-free-rate", "0.03"], ["--no-costs"], ["--min-corr", "0.8"], ["--top-n", "5"]):
            try:
                run_main(topic, ["--exchange", leg, *bad])
                yield f"{topic} {' '.join(bad)} ran"
            except SystemExit:
                pass
    full, _ = run_main("pairs-zscore", ["--exchange", "XETRA", "--date", "2020-07-01"])
    count = before("pairs-zscore", XETRA)[2020][3]
    if f"Candidates: {count}\n" not in full:
        yield f"a leg over the minimum: want 'Candidates: {count}' alone:\n{full[:400]}"
    seen, mod = [], NOW["pairs-zscore"]
    real = mod.fetch_data_via_api
    with put(mod, "fetch_data_via_api", lambda *a, **kw: seen.append(kw.get("offset_days")) or real(*a, **kw)):
        for more in ([], ["--no-next-day"]):
            run_main("pairs-zscore", ["--exchange", "ZWIN", "--date", "2020-07-01", *more])
    if seen != [1, 0]:
        yield f"the fetch's offset_days, without and with --no-next-day: {seen}, want [1, 0]"


class Boom:
    """A client whose queries of the ZBOOM leg raise."""

    def __init__(self, wh):
        self.wh = wh

    def query(self, sql, **kw):
        if "'ZBOOM'" in sql:
            raise RuntimeError("the warehouse is down")
        return self.wh.query(sql, **kw)


def capped_checks():
    """A result the plan's row cap cut stops the screen: no list comes from part of the prices."""
    out = io.StringIO()
    try:
        run_main("pairs-zscore", ["--exchange", "ZWIN", "--date", "2020-07-01"], client=Capped(Z.WH, "AS trade_date"), out=out)
        yield f"a screen ran on a cut price history: {out.getvalue()[:200]}"
    except RowLimitError:
        if out.getvalue():
            yield f"stdout before the cut result stopped the screen: {out.getvalue()[:200]}"


def old_legs(topic):
    """The --global legs main() held at BEFORE."""
    for node in ast.walk(ast.parse(git_text(ROOT, BEFORE, f"{topic}/backtest.py"))):
        if isinstance(node, ast.Assign) and ast.unparse(node.targets[0]) == "presets_to_run":
            return ast.literal_eval(node.value)


def global_checks():
    """--global runs GLOBAL_LEGS, the legs main() held before: a table or document a leg, an empty leg included."""
    for topic, n in zip(TOPICS, (15, 12, 12)):
        want = [(name, list(ex)) for name, ex in old_legs(topic)]
        if len(want) != n or [(name, list(ex)) for name, ex in NOW[topic].GLOBAL_LEGS] != want:
            yield f"{topic}: GLOBAL_LEGS is not the {n} legs --global ran: {NOW[topic].GLOBAL_LEGS}"
    topic, mod = "pairs-zscore", NOW["pairs-zscore"]
    args = ["--global", "--date", "2020-07-01"]
    with put(mod, "GLOBAL_LEGS", [("one", ["ZWIN"]), ("none", ["ZNONE"]), ("two", ["ZWOUT", "ZSTOP"])]), \
            put(mod, "print", print), put(pairs_universe, "print", print):
        docs, _ = run_main(topic, args + ["--json"])
        table, _ = run_main(topic, args)
        sheet, _ = run_main(topic, args + ["--csv"])
    docs = json.loads(docs)
    got = [(d["leg"], d["candidates"], [p["symbol_a"][:-1] for p in d["pairs"]]) for d in docs]
    if got != [("one", 8, ["W0", "W1", "W2", "W3"]), ("none", 0, []), ("two", 12, ["X0", "Y0", "X1", "Y1", "X2", "Y2"])]:
        yield f"--global --json: {got}"
    heads = [x for x in table.splitlines() if " Screen: " in x]
    if (len(heads) != 3 or "none on 2020-07-01" not in heads[1] or table.count("No line qualifies as a candidate.") != 1
            or "No pairs formed." in table):
        yield f"--global's tables:\n{table}"
    lines = list(csv.DictReader(io.StringIO(sheet)))
    if [(x["leg"], x["rank"], x["symbol_a"]) for x in lines] != [
            (d["leg"], str(p["rank"]), p["symbol_a"]) for d in docs for p in d["pairs"]]:
        yield f"--global --csv: {sheet}"


def failing_leg_checks():
    """A second leg that fails leaves stdout empty and --output as it was: nothing goes out before every leg is in."""
    mod, out = NOW["pairs-zscore"], io.StringIO()
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "out.json")
        with open(path, "w") as fh:
            fh.write("kept")
        with (put(mod, "GLOBAL_LEGS", [("one", ["ZWIN"]), ("two", ["ZBOOM"])]), put(mod, "print", print)):
            try:
                run_main("pairs-zscore", ["--global", "--date", "2020-07-01", "--output", path], client=Boom(Z.WH), out=out)
                yield "a failing leg didn't stop --global"
            except RuntimeError:
                pass
        with open(path) as fh:
            if fh.read() != "kept":
                yield "--output was written though a leg failed"
    if out.getvalue():
        yield f"stdout before a leg failed: {out.getvalue()[:200]}"


def no_pairs_checks():
    """A leg with candidates and no pair says so, and not that it has no lines."""
    table, _ = run_main("pairs-zscore", ["--exchange", "ZFETCH", "--date", "2020-07-01"])
    if "No pairs formed." not in table or "No line qualifies" in table:
        yield f"a leg with no pair:\n{table}"


# --- D16: the single-stock screens print as they did -----------------------------------------------------

class Stub:
    """A single-stock backtest, for screens.main alone: run_day is replaced."""
    GLOBAL_LEGS = [("us", ["NYSE"]), ("uk", ["LSE"])]


def screens_checks():
    """screens.main's stdout, stderr, --output file and refusals equal BEFORE's, with run_day, the day's choice, the
    names and the clock replaced on both sides."""
    if "old" not in _OLD_OUTPUT:
        _OLD_OUTPUT["old"] = from_text(git_text(ROOT, BEFORE, "screens.py"), screens.__file__, "screens")
    outs = []
    today = D(2020, 7, 20)
    for mod in (_OLD_OUTPUT["old"], screens):
        got = []
        with (put(mod, "CetaResearch", lambda **k: mock.Mock()), put(mod, "utc_today", lambda: today),
              put(mod, "screen_day", lambda *a, **k: D(2020, 7, 17)),
              put(mod, "names", lambda client, symbols: {"AAA": "Alpha"}),
              put(mod, "run_day", lambda m, client, ex, day, verbose, offset, now, **k:
                  print("progress") or ([("AAA", 5e9, 0.25), ("BBB", None, None)] if ex == ["NYSE"] else []))):
            for args in ([], ["--date", "2020-07-10"], ["--date", "2020-07-08"], ["--date", "2020-07-09", "--no-next-day"],
                         ["--csv"], ["--json"], ["--global"], ["--global", "--csv"], ["--global", "--json"],
                         ["--date", "2020-07-20"], ["--no-costs"], ["--frequency", "annual"], ["--risk-free-rate", "0.1"],
                         ["--preset", "us", "--json", "--date", "2020-07-08"]):
                out, err = io.StringIO(), io.StringIO()
                with tempfile.TemporaryDirectory() as tmp:
                    path = os.path.join(tmp, "o.json")
                    with put(sys, "argv", ["screen.py", *args, "--output", path]), contextlib.redirect_stdout(out), \
                            contextlib.redirect_stderr(err):
                        try:
                            mod.main(Stub, "Stub", ("figure",), ["A rule."], ordinary="--csv" in args)
                            end = "ran"
                        except SystemExit as e:
                            end = f"exit {e.code}"
                    saved = None
                    if os.path.exists(path):
                        with open(path) as fh:
                            saved = fh.read()
                got.append((args, end, out.getvalue(), err.getvalue(), saved))
        outs.append(got)
    if not any("provisional" in g[2] for g in outs[0]) or sum(g[1] == "ran" for g in outs[0]) != 10:
        yield f"fixture: BEFORE's screens.main ran {[g[:2] for g in outs[0]]}"
    for old, new in zip(*outs):
        if old != new:
            yield f"screens.main {' '.join(old[0])}: {new[1:]} != {old[1:]}"


# --- the made-up lines ----------------------------------------------------------------------------------

def fixture_problems():
    """What the added lines are for, on BEFORE's code."""
    if CLASH:
        yield f"added symbols or exchanges already in the market: {CLASH}"
    a, b = ADDED["ZHALF"]["XH1"]
    if not 60.4 < Z.half_life(a, b) < 60.6:
        yield f"XH1's half-life is {Z.half_life(a, b)}"
    with put(OLD["pairs-zscore"], "HALF_LIFE_MAX", 61):
        _OLD_RUNS.clear()
        got = [p[0] for p in before("pairs-zscore", ["ZHALF"])[2020][0]]
        _OLD_RUNS.clear()
    if got.index("XH1A") not in (1, 2):
        yield f"XH1 doesn't rank between two others: {got}"
    if before("pairs-zscore", ["ZHALF"])[2020][3] != 8:
        yield f"ZHALF holds {before('pairs-zscore', ['ZHALF'])[2020][3]} candidates, want 8 after its twin"
    if [p[0] for p in before("pairs-zscore", ["ZFLIP"])[2020][0]] != ["XF5A"]:
        yield f"ZFLIP forms {before('pairs-zscore', ['ZFLIP'])[2020][0]}, want XF5 alone"
    if len(before("pairs-zscore", ["ZLAST"])[2020][0]) != 4:
        yield f"ZLAST forms {before('pairs-zscore', ['ZLAST'])[2020][0]}, want four pairs"


# --- mutants --------------------------------------------------------------------------------------------

@contextlib.contextmanager
def every(topics, name, make):
    """Each topic's NOW module with `name` replaced by make(module, the real one)."""
    with contextlib.ExitStack() as stack:
        for t in topics:
            stack.enter_context(put(NOW[t], name, make(NOW[t], getattr(NOW[t], name))))
        yield


def const(name, value, topics=TOPICS):
    return lambda: every(topics, name, lambda mod, real: value)


def fetch_with(change, topics=TOPICS):
    """The topics' fetch with its arguments changed: change(exchanges, kw) -> exchanges."""
    return lambda: every(topics, "fetch_data_via_api", lambda mod, real: functools.wraps(real)(
        lambda cr, ex, **kw: real(cr, change(ex, kw), **kw)))


def form_with(change, topics=TOPICS):
    """The topics' form_pairs with its answer changed: change(con, year, real)."""
    return lambda: every(topics, "form_pairs", lambda mod, real: lambda con, year: change(con, year, real))


def loose_prices(mod, real):
    """fetch_prices on a client whose queries aren't strict."""
    return lambda cr, *a, **kw: real(mock.Mock(query=lambda sql, **k: cr.query(sql, **{**k, "strict": False})), *a, **kw)


def unbounded(topic, name):
    """The topic's call of a pairs_universe fetch with its window left out."""
    return lambda: every([topic], name, lambda mod, real: lambda *a, win=None, **kw: real(*a, **kw))


def text(path, name, old, new):
    """A module of the repo root run again in place from its source with one text change."""
    @contextlib.contextmanager
    def patch():
        src, real = file_text(path), sys.modules[name]
        if src.count(old) != 1:
            raise AssertionError(f"mutant anchor not unique in {path}: {old!r}")
        saved = dict(real.__dict__)
        try:
            exec(compile(src.replace(old, new), real.__file__, "exec"), real.__dict__)
            yield
        finally:
            real.__dict__.clear()
            real.__dict__.update(saved)
    return patch


def entered_only(con, year, real):
    """form_pairs' answer without the pairs whose legs have no bar at 1.00 or more in the first days."""
    selected, *rest = real(con, year)
    good = {s for (s,) in con.execute("""SELECT symbol FROM prices_cache WHERE trade_date BETWEEN ? AND ?
                                         GROUP BY symbol HAVING ARG_MIN(adjClose, trade_date) >= 1.0""",
                                      [D(year, 1, 2), D(year, 1, 12)]).fetchall()}
    return ([p for p in selected if p[0] in good and p[1] in good], *rest)


def reversed_pairs(con, year, real):
    selected, *rest = real(con, year)
    return (selected[::-1], *rest)


def no_listing_rule():
    return put(pairs_universe, "campaign_listing_condition", lambda exchanges: "")


def as_run(mod, real):
    """The fetch with the backtest's minimum applied to the screen's one year."""
    def fetch(*a, **kw):
        out = real(*a, **kw)
        return None if out is None or max(c["candidates"] for c in out[1].values()) < mod.MIN_CANDIDATES else out
    return fetch


def flipped(z, entry, real=None):
    return {SHORT_A: LONG_A, LONG_A: SHORT_A}.get(real(z, entry), real(z, entry))


def late_twins(mod, real):
    """drop_twins without its new counts: the count before twins."""
    def drop(con, per_year, *a):
        kept = {y: dict(c) for y, c in per_year.items()}
        real(con, per_year, *a)
        per_year.update(kept)
    return drop


def one_offset(day, today=None, offset_days=1, real=screens.provisional):
    return real(day, today, 1)


runner = functools.partial(text, "pairs_screens.py", "pairs_screens")
universe = functools.partial(text, "pairs_universe.py", "pairs_universe")
# name -> (the check that must fail, a patch): each changes what the screens or the backtests run
MUTANTS = {
    "formation on the day's own year": (book_checks, form_with(lambda con, y, real: real(con, y - 1))),
    "entered pairs only": (book_checks, form_with(entered_only)),
    "the pairs in another order": (book_checks, form_with(reversed_pairs)),
    "the run's pairs in another order": (run_checks, form_with(reversed_pairs)),
    "a pair without parameters skipped": (spread_none_checks, lambda: put(
        pairs_screens, "run_day", lambda *a, real=pairs_screens.run_day, **k: (
            [r for r in real(*a, **k)[0] if r["beta"] is not None], 1))),
    "a half-life of 61 days": (cut_checks, const("HALF_LIFE_MAX", 61, ROLLING)),
    "21 pairs": (cut_checks, const("MAX_PAIRS", 21, TOPICS[:2])),
    "21 pairs in pairs-multi-pair": (cut_checks, const("PORTFOLIO_SIZES", [5, 10, 15, 21], TOPICS[2:])),
    "no listing rule": (cut_checks, no_listing_rule),
    "the leg's first exchange alone": (cut_checks, fetch_with(lambda ex, kw: ex[:1])),
    "twins left in": (cut_checks, const("drop_twins", lambda *a: None)),
    "the count before twins": (book_checks, lambda: every(TOPICS, "drop_twins", late_twins)),
    "the backtest's minimum on the screen's year": (book_checks, lambda: every(TOPICS, "fetch_data_via_api", as_run)),
    "a z window of 39 bars": (rolling_checks, const("Z_LOOKBACK", 39, ROLLING)),
    "the sides swapped": (rolling_checks, lambda: put(pairs_screens, "side", functools.partial(
        flipped, real=pairs_screens.side))),
    "pairs-fundamentals' sides swapped": (fundamentals_checks, lambda: put(pairs_screens, "side", functools.partial(
        flipped, real=pairs_screens.side))),
    "no delisting bound": (last_bar_checks, lambda: put(pairs_universe, "LTP_DELIST_GRACE_DAYS", 400)),
    "an old delisting binds": (last_bar_checks, lambda: put(pairs_universe, "LTP_EARLIER_HOLDER_DAYS", 60)),
    "prices from 2019 on": (cut_checks, lambda: put(pairs_universe, "PRICES_FROM", "2019-01-01")),
    "the run's prices from 2005": (run_checks, lambda: put(pairs_universe, "PRICES_FROM", "2005-01-01")),
    "offset 0's window at offset 1's end": (provisional_checks, lambda: put(screens, "provisional", one_offset)),
    "an empty leg left out": (global_checks, lambda: put(
        pairs_screens, "run_day", lambda *a, real=pairs_screens.run_day, **k: (
            (lambda got: got if got[1] else ([], 1))(real(*a, **k))))),
    "a leg of another list": (global_checks, const("GLOBAL_LEGS", [("us", ["NYSE"])])),
    "screens.main without the provisional line": (screens_checks, lambda: put(
        screens, "provisional", lambda *a, **k: False)),
    "a side only past the threshold": (side_checks, runner("if z >= entry:", "if z > entry:")),
    "a long side only past the threshold": (side_checks, runner("if z <= -entry:", "if z < -entry:")),
    "a last bar 14 days back": (last_bar_checks, runner(
        "timedelta(days=SCREEN_TRADED_DAYS)", "timedelta(days=SCREEN_TRADED_DAYS + 1)")),
    "a last bar from the year before": (last_bar_checks, runner(
        "max(start - timedelta(days=1), day - timedelta(days=SCREEN_TRADED_DAYS))",
        "day - timedelta(days=SCREEN_TRADED_DAYS)")),
    "the delisting judged from the 14 days": (last_bar_checks, runner(
        "anchors={a: start, b: start}", "anchors=None")),
    "the last bar past the delisting bound": (last_bar_checks, runner("day, bounds, anchors", "day, {}, anchors")),
    "the newest z whatever its date": (last_bar_checks, runner("if not rows or rows[-1][0] != bar:", "if not rows:")),
    "a pair without a last bar left out": (last_bar_checks, runner(
        "            beta, z, z_date, extra = figures(",
        "            if bar is None:\n                continue\n            beta, z, z_date, extra = figures(")),
    "prices read from today": (day_checks, runner("win=RunWindow(end_date=end)", "win=RunWindow(end_date=end + timedelta(days=1))")),
    **{f"{topic}'s {name} without the window": (day_checks, unbounded(topic, name))
       for topic in TOPICS for name in ("fetch_universe", "fetch_prices")},
    "provisional judged on the screen day": (provisional_checks, runner(
        "screens.provisional(date(day.year, 1, 1), today, offset_days)", "screens.provisional(day, today, offset_days)")),
    "--no-next-day not passed on": (main_checks, runner(
        "args.verbose, offset_days, today, load_bounds)", "args.verbose, 1, today, load_bounds)")),
    "days before the first year run": (main_checks, runner("first_day=date(mod.START_YEAR, 1, 1)", "first_day=None")),
    "a column's values under the next one's name": (main_checks, runner(
        "screens.figure_text(pair[key]) for key in columns]",
        "screens.figure_text(pair[key]) for key in (*columns[1:], columns[0])]")),
    "a thin leg not named": (main_checks, runner("if 0 < count < minimum:", "if False:")),
    "no lines told as no pairs": (global_checks, runner(
        'print("No pairs formed." if count else "No line qualifies as a candidate.")', 'print("No pairs formed.")')),
    "no pairs told as no lines": (no_pairs_checks, runner(
        'print("No pairs formed." if count else "No line qualifies as a candidate.")',
        'print("No line qualifies as a candidate.")')),
    "the fetch's progress on stdout": (failing_leg_checks, runner(
        "with contextlib.redirect_stdout(sys.stderr):", "with contextlib.nullcontext():")),
    "--output written after each leg": (failing_leg_checks, runner(
        "    screens.emit_json(documents, args)", "            screens.emit_json(documents, args)")),
    "a cut price history taken as whole": (capped_checks, lambda: every(TOPICS, "fetch_prices", loose_prices)),
    "a cut result taken as whole": (capped_checks, text(
        "screens.py", "screens", "functools.partial(client.query, strict=True)", "client.query")),
    "entry bars past the window": (window_checks, universe("({wins}){_price_end_sql(win)}", "({wins})")),
    "prices past the window": (window_checks, universe("adjClose > 0{_price_end_sql(win)}", "adjClose > 0")),
    "the first year's window for every year": (window_checks, universe(
        "for y in years)\n    print(f\"  Fetching entry bars", "for y in years[:1])\n    print(f\"  Fetching entry bars")),
}

CHECKS = (book_checks, cut_checks, spread_none_checks, rolling_checks, fundamentals_checks, side_checks, last_bar_checks,
          day_checks, run_checks, window_checks, provisional_checks, main_checks, global_checks, failing_leg_checks, capped_checks,
          no_pairs_checks, screens_checks)


def problems(check, limit=None):
    """A check's first `limit` problems, or the error it raised."""
    try:
        with contextlib.closing(check()) as found:
            return list(itertools.islice(found, limit))
    except (Exception, SystemExit) as e:
        return [f"error: {type(e).__name__}: {e}"]


def main():
    load_all()
    for check in (fixture_problems, *CHECKS):
        got = problems(check)
        if got:
            print(f"test_pairs_screens: FAIL ({check.__name__})")
            for g in got:
                print("   ", g)
            sys.exit(1)
    survived, errored = [], []
    for name, (check, patch) in MUTANTS.items():
        with patch():
            got = problems(check, 1)
        if not got:
            survived.append(name)
        elif all(g.startswith("error:") for g in got):
            errored.append(f"{name}: {got[0]}")
    if survived or errored:
        print("test_pairs_screens: FAIL (mutants survived:", survived, "; caught only by an error:", errored, ")")
        sys.exit(1)
    if Z.WH.problems or F.WH.problems:
        print("test_pairs_screens: FAIL", (Z.WH.problems + F.WH.problems)[:3])
        sys.exit(1)
    print(f"test_pairs_screens: PASS ({len(TOPICS)} topics, {len(CHECKS)} checks, {len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
