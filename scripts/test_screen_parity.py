#!/usr/bin/env python3
"""Offline parity of the live screens with their backtests (no network).

A topic's screen.py lists what its backtest selects on a day: the backtest's own fetch_data_via_api, over the
rebalance dates screens.window_dates gives, and its own screen_stocks, with the size floor and rule objects its
leg_rules(exchanges) gives (the same call run_single builds its own from). The screen asks the selector for its
ranking figure (figures=True) where the selector takes one.

The oracle is the backtest's own run: run_single on a fixture leg (campaign_fixture's warehouse with check M's
inputs, the typed 2025 window, drop exits), with screen_stocks recorded per call. For each topic and leg the test
requires a call on every grid date but the last and that run_single built its rules through leg_rules; then on each
compared date T, screen(client, [leg], T) must return the recorded tuples (its ranking figure after them), main()
with --date T must print the same symbols, and the symbols must be the hand-written book, so two equal wrong lists
still fail.

deleveraging, on 2015-07-01 and 2015-04-01: XETRA keeps home lines (FRGN.DE leaves by the listing rule), LSE keeps
pence lines (FRGN.L, Irish but pence-quoted, stays; the 0-lines, NBS.L and EEE.L leave), NYSE keeps every line and
FLOR, 1.2 times the 1B floor, while UNDR at 0.8 times it stays out. Each twin keeps one line: on 2015-07-01 BBB over
AAA, whose entry bar is under 1.00; on 2015-04-01, with no entry bar for either, AAA. DDD over the retired CCC, FFF
over EEE in another currency. Every line's D/E halves (-50%), so the book runs in symbol order. STAL, like GEHCV a
when-issued NYSE line with no ISIN, not trading, whose last bar is in 2013, passes the backtest's screen on both days;
the backtest's entry test finds no bar for it after the day, and the screen, with no such bar to read on a live day,
drops it for having no traded bar in the 14 days to the day (screens.traded). That drop is the one thing the screen
adds to the backtest's selection here; every other line trades the day before each compared day, outside every grid
window, so the backtest's run is unchanged. Not tested, because the screen doesn't do it: on a live day a security
whose dedup-kept line hasn't traded, while its twin has, leaves the list (the deleveraging README states it).

52-week-high on NYSE on 2015-07-01: every line closes at a new high each weekday, so each ranks at 1.0 in symbol
order, but HOME's bar on 2015-04-06 has no volume and ten times its close as its high. It sits inside the 2015-04-01
grid window and the 390-day lookback, so the backtest's check T moves it and HOME ranks at 1.0; a fetch over the
day's window alone keeps it and ranks HOME last.

screens.py: window_dates (the calendar's dates, from BACKTEST_START to the end date, whose [d, d + 11] window reaches
within 400 days of a window the screen reads: the day's, or for 52-week-high one in its 390-day lookback, so on
2015-07-01 back to 2013-07-01 (400 days before 2014-07-01, the first window in the lookback) and forward to
2016-07-01; deleveraging, which reads no prices before the day, back to
2014-07-01, which counts for 2015-08-15, 410 days later; on 2000-04-01 nothing before 2000-01-01; with 2015-12-31 as
the end, nothing after it), screen_day (the leg's latest good day before today: a Friday on the Sunday after), traded
(a bar on the day or 13 days before it counts; 14 days before, with no volume, with no positive adjClose, or after
the day doesn't), the traded rule in the table and on a CSV run's stderr,
run_day's end (a screen on D the day before today reads no bar from today: BBB's entry bar on D + 1 is today's, so the
twin goes to AAA, alphabetical; a screen on today itself is refused), main(): a table, --csv (with its day on
stderr), --json and --output, a leg with no picks printing "No qualifying stocks found.", the fetch's progress on
stderr only, --global running the topic's GLOBAL_LEGS one leg each (JSON, one table per leg, and CSV with a leading
leg column on one screen_day for every leg), a run without --date taking screen_day's day for the leg and marking the
picks provisional, a --date whose entry window isn't over marked provisional (D with today D + 5 and D + 11, its
window's last day not yet read; not with today D + 12), each --global table listing its own leg's picks, the
--global CSV's records equal to the --global JSON's in leg order, --no-next-day reaching screen_stocks as
offset_days 0, and --date today, --frequency, --risk-free-rate and --no-costs refused.

Each screen-side mutant (the screen's fetch over the day's window alone, its data checks off, its floor at 0, its
ranking figure dropped, its windows not cut before today, its traded test off) must fail a check on a wrong value,
not an error.

Usage:
    python scripts/test_screen_parity.py [repo root]
"""
import contextlib
import csv
import functools
import importlib.util
import io
import json
import os
import sys
import tempfile
from datetime import date, timedelta

import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import campaign_fixture as cf  # noqa: E402
import data_utils as du  # noqa: E402
import screens  # noqa: E402
import test_52wh_selection as wh  # noqa: E402  (bound, screen_main, listed, leg_rules_with, values)
import test_data_checks as tdc  # noqa: E402  (FakeClient)
from cli_utils import get_mktcap_threshold  # noqa: E402

D = cf.D
EARLIER = date(2015, 4, 1)      # the grid date before D: its window holds no entry bar for either twin
TYPED_END = 2025


def load(topic, name="backtest.py", modname=None):
    path = os.path.join(ROOT, topic, name)
    spec = importlib.util.spec_from_file_location(modname or f"par_{topic.replace('-', '_')}_{name[:-3]}", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def quiet():
    stack = contextlib.ExitStack()
    stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
    stack.enter_context(contextlib.redirect_stderr(io.StringIO()))
    return stack


# ---------------------------------------------------------------- fixtures
def name_lines(src):
    """profile's companyName, which screens.py joins for display: 'Co <symbol>' on every line."""
    src.execute("ALTER TABLE profile ADD COLUMN IF NOT EXISTS companyName VARCHAR")
    src.execute("UPDATE profile SET companyName = 'Co ' || symbol")


def add_line(src, sym, ex, country, isin, ccy, cap, px=50.0, days=(cf.BAR, date(2016, 7, 5)), live=True):
    """One more line passing every topic's screen, as campaign_fixture's are, at FY cap `cap`, trading on `days`."""
    src.execute("INSERT INTO profile (symbol, exchange, country, isin, sector, marketCap, isActivelyTrading, currency,"
                " isAdr) VALUES (?, ?, ?, ?, 'Industrials', ?, ?, ?, FALSE)", [sym, ex, country, isin, cap, live, ccy])
    cf.fy_rows(src, sym, cf.FY_TABLES, reportedCurrency=ccy, marketCap=cap)
    for day in days:
        src.execute("INSERT INTO stock_eod (symbol, date, dateEpoch, adjClose, volume, close) VALUES (?, ?, ?, ?, 1e6, ?)",
                    [sym, day, cf.ep(day), px, px])


NYSE_FLOOR = get_mktcap_threshold(["NYSE"])
STALE = "STAL"   # like GEHCV, a when-issued line: its filings pass the screen, its last trade was in 2013
# Each line but STALE also trades the day before each compared day, outside every grid window ([d, d + 11]), so the
# backtest's run is unchanged and the screen's traded test (screens.traded) finds a bar.
PRE_BARS = (EARLIER - timedelta(days=1), D - timedelta(days=1))


def delev_source():
    src = cf.source_db()
    add_line(src, "FLOR", "NYSE", "US", "US00FLOR0001", "USD", 1.2 * NYSE_FLOOR)
    add_line(src, "UNDR", "NYSE", "US", "US00UNDR0001", "USD", 0.8 * NYSE_FLOOR)
    for day in PRE_BARS:
        src.execute("INSERT INTO stock_eod SELECT symbol, ?, ?, adjClose, volume, close FROM stock_eod WHERE date = ?",
                    [day, cf.ep(day), cf.BAR])
    add_line(src, STALE, "NYSE", "US", None, "USD", 5e9, days=(date(2013, 1, 2),), live=False)
    cf.rule_columns(src)
    name_lines(src)
    cf.rows_checks(src)
    return src


WH_TRADED = (D - timedelta(days=430), date(2016, 7, 15))   # every weekday in it, for the NYSE leg's lines
WH_SPIKE = date(2015, 4, 6)                                  # inside the 2015-04-01 window and D's lookback


def wh52_source():
    """The NYSE leg's lines trade every weekday at a close 0.1% over the day before (each bar a new high), adjClose
    and high equal to it; AAA from 0.50, under the entry floor through D + 11. HOME's WH_SPIKE bar: no volume, its
    high ten times its close."""
    src = cf.source_db()
    cf.rule_columns(src)
    src.execute("ALTER TABLE profile ADD COLUMN industry VARCHAR")
    name_lines(src)
    src.execute("ALTER TABLE stock_eod ADD COLUMN high DOUBLE")
    src.execute("DELETE FROM stock_eod")
    syms = [r[0] for r in src.execute("SELECT DISTINCT symbol FROM profile WHERE exchange = 'NYSE'"
                                      " AND symbol NOT LIKE 'DEAR%' ORDER BY 1").fetchall()]
    rows = []
    for s in syms:
        base = 0.5 if s == "AAA" else 50.0
        for n, d in enumerate(tdc.weekdays(*WH_TRADED)):
            px = round(base * 1.001 ** n, 6)
            spike = s == "HOME" and d == WH_SPIKE
            rows.append((s, d.isoformat(), cf.ep(d), px, 0.0 if spike else 1e6, px, px * 10 if spike else px))
    src.execute("INSERT INTO stock_eod (symbol, date, dateEpoch, adjClose, volume, close, high) VALUES "
                + wh.values(rows))
    cf.rows_checks(src)
    return src


# ---------------------------------------------------------------- the cases
DELEV = "deleveraging"
WH52 = "52-week-high"
DELEV_BOOKS = {
    ("XETRA", D): ["BBB.DE", "DDD.DE", "FFF.DE", "HOME.DE", "NOI1.DE", "NOI2.DE"],
    ("XETRA", EARLIER): ["AAA.DE", "DDD.DE", "FFF.DE", "HOME.DE", "NOI1.DE", "NOI2.DE"],
    ("LSE", D): ["BBB.L", "DDD.L", "FFF.L", "FRGN.L", "HOME.L", "NOI1.L", "NOI2.L"],
    ("NYSE", D): ["BBB", "DDD", "FFF", "FLOR", "FRGN", "HOME", "NOI1", "NOI2", STALE],
    ("NYSE", EARLIER): ["AAA", "DDD", "FFF", "FLOR", "FRGN", "HOME", "NOI1", "NOI2", STALE],
}


def live(book):
    """A backtest book as the screen lists it: STALE, with no traded bar in the screen's TRADED_DAYS, left out."""
    return [s for s in book if s != STALE]
WH52_BOOKS = {("NYSE", D): ["BBB", "DDD", "FFF", "FRGN", "HOME", "NOI1", "NOI2"]}
# topic -> (fixture, {(leg, T): book}, the figure each screen tuple carries after the recorded ones)
CASES = {DELEV: (delev_source, DELEV_BOOKS, ("de_change", -0.5)),
         WH52: (wh52_source, WH52_BOOKS, ("proximity_ratio", 1.0))}
_SRC, _REF = {}, {}


def source(topic):
    if topic not in _SRC:
        _SRC[topic] = CASES[topic][0]()
    return _SRC[topic]


def reference(topic, ex):
    """({T: tuples}, leg_rules' calls, grid): what the backtest's own run_single selects on each grid date of the
    fixture leg, read from its screen_stocks calls."""
    key = (topic, ex)
    if key not in _REF:
        mod = load(topic)
        calls, rules, orig, orig_rules = {}, [], mod.screen_stocks, mod.leg_rules

        def spy(con, day, mktcap_min, *a, **k):
            out = orig(con, day, mktcap_min, *a, **k)
            calls[day] = [tuple(r) for r in out]
            return out

        def rules_spy(exchanges, *a, **k):
            rules.append(list(exchanges))
            return orig_rules(exchanges, *a, **k)

        mod.screen_stocks, mod.leg_rules = spy, rules_spy
        with quiet():
            mod.run_single(tdc.FakeClient(source(topic)), [ex], ex, mod.DEFAULT_FREQUENCY, True, 0.02, False, None,
                           offset_days=1, exit_method="drop", win=du.RunWindow.typed(TYPED_END))
        grid = du.generate_rebalance_dates(2000, TYPED_END, mod.DEFAULT_FREQUENCY, mod.DEFAULT_REBALANCE_MONTHS)
        _REF[key] = (calls, rules, grid)
    return _REF[key]


def screen_module(topic):
    """screen.py loaded as a run from the root loads it: `backtest` is a fresh load of the topic's own."""
    bt = load(topic, modname="backtest")
    with wh.bound("backtest", bt):
        scr = load(topic, "screen.py", modname=f"screen_{topic.replace('-', '_')}")
    return scr, bt


def screen_main(scr, src, args):
    """screen.py's main() with args on the fixture: (stdout, stderr)."""
    err = io.StringIO()
    out = wh.screen_main(scr, tdc.FakeClient(src), args, err)
    return out, err.getvalue()


def parity_failures(topic, patch=None):
    """Each (leg, T) of the topic's case: the reference's calls, its leg_rules call, the screen's tuples, main's
    --csv symbols and the hand book. patch(scr, bt, screens) returns a context that mutates the screen side."""
    _make, books, (figure, value) = CASES[topic]
    out = []
    for (ex, day), book in books.items():
        try:
            calls, rules, grid = reference(topic, ex)
        except Exception as e:
            return [f"error: {topic} {ex}: the reference run: {type(e).__name__}: {e}"]
        if sorted(calls) != grid[:-1]:
            out.append(f"{topic} {ex}: run_single screened {len(calls)} dates, want each of the {len(grid) - 1}")
        if rules != [[ex]]:
            out.append(f"{topic} {ex}: run_single's leg_rules calls {rules}, want one for [{ex!r}]")
        want = calls.get(day, [])
        if [t[0] for t in want] != book:
            out.append(f"{topic} {ex} {day}: the backtest selected {[t[0] for t in want]}, the hand book is {book}")
        scr, bt = screen_module(topic)
        n = len(want[0]) if want else 0
        listed = [t for t in want if t[0] in live(book)]   # the screen drops only STALE
        with patch(scr, bt, screens) if patch else contextlib.nullcontext():
            try:
                with quiet():
                    got = scr.screen(tdc.FakeClient(source(topic)), [ex], day)
                if [t[:n] for t in got] != listed:
                    out.append(f"{topic} {ex} {day}: the screen returned {[t[:n] for t in got]}, want the backtest's "
                               f"{listed}")
                if any(len(t) != 3 or round(t[-1], 9) != value for t in got):
                    out.append(f"{topic} {ex} {day}: the screen's {figure} isn't {value} after the recorded tuple: "
                               f"{got}")
            except Exception as e:
                out.append(f"error: {topic} {ex} {day}: screen(): {type(e).__name__}: {e}")
            try:
                csv_out, err = screen_main(scr, source(topic), ["--exchange", ex, "--date", day.isoformat(), "--csv"])
            except (Exception, SystemExit) as e:
                out.append(f"error: {topic} {ex} {day}: main(): {type(e).__name__}: {e}")
                continue
        lines = csv_out.strip().splitlines()
        rows = [r.split(",") for r in lines[1:]]
        if not lines or lines[0] != f"rank,symbol,name,market_cap,{figure}":
            out.append(f"{topic} {ex} {day}: main --csv header {lines[:1]}")
        elif [r[1] for r in rows] != live(book) or any(len(r) != 5 for r in rows):
            out.append(f"{topic} {ex} {day}: main --csv printed {lines}")
        elif rows and rows[0][2] != f"Co {book[0]}":
            out.append(f"{topic} {ex} {day}: main --csv names {rows[0][2]!r}, want 'Co {book[0]}'")
        if "Fetching" not in err or f"screen on {day}" not in err or screens.TRADED_RULE not in err:
            out.append(f"{topic} {ex} {day}: stderr lacks the fetch's progress, the screen's day or its traded rule")
    if topic == DELEV and STALE not in books[("NYSE", D)]:
        out.append(f"the fixture's {STALE} isn't in the backtest's NYSE book on {D}, so nothing tests the traded rule")
    return out


def traded_failures():
    """screens.traded on D: a traded bar on D or 13 days before it counts; one 14 days before, one with no volume,
    one with no positive adjClose and one after D don't."""
    src = duckdb.connect()
    src.execute("CREATE TABLE stock_eod(symbol VARCHAR, date DATE, adjClose DOUBLE, volume DOUBLE)")
    bars = [("ONDAY", D, 50.0, 1e6), ("EDGE", D - timedelta(days=13), 50.0, 1e6),
            ("PAST", D - timedelta(days=14), 50.0, 1e6), ("ZERO", D - timedelta(days=1), 50.0, 0.0),
            ("NOPX", D, 0.0, 1e6), ("AFTER", D + timedelta(days=1), 50.0, 1e6)]
    src.execute("INSERT INTO stock_eod VALUES " + wh.values((s, d.isoformat(), px, v) for s, d, px, v in bars))
    try:
        got = screens.traded(tdc.FakeClient(src), [b[0] for b in bars], D)
        none = screens.traded(tdc.FakeClient(src), [], D)
    except Exception as e:
        return [f"error: screens.traded: {type(e).__name__}: {e}"]
    want = {"ONDAY", "EDGE"}
    return [] if got == want and none == set() else [f"screens.traded on {D}: {got} and {none}, want {want} and set()"]


# ---------------------------------------------------------------- screens.py
def window_failures():
    far = date(2026, 1, 1)
    quarters = du.generate_rebalance_dates(2000, 2016, "quarterly")
    cases = {   # (topic, day, end) -> the dates
        (WH52, D, far): [d for d in quarters if date(2013, 7, 1) <= d <= date(2016, 7, 1)],
        (DELEV, D, far): [d for d in quarters if date(2014, 7, 1) <= d <= date(2016, 7, 1)],
        (DELEV, date(2015, 8, 15), far): sorted([d for d in quarters if date(2014, 7, 1) <= d <= date(2016, 7, 1)]
                                                + [date(2015, 8, 15)]),
        (WH52, date(2000, 4, 1), far): [d for d in quarters if d <= date(2001, 4, 1)],
        (DELEV, D, date(2015, 12, 31)): [d for d in quarters if date(2014, 7, 1) <= d <= date(2015, 10, 1)],
    }
    out = []
    for (topic, day, end), want in cases.items():
        try:
            got = screens.window_dates(load(topic), day, end)
        except Exception as e:
            return [f"error: window_dates: {type(e).__name__}: {e}"]
        if got != want:
            out.append(f"window_dates({topic}, {day}, {end}): {got}, want {want}")
    return out


CUT_BOOK = ["AAA", "DDD", "FFF", "FLOR", "FRGN", "HOME", "NOI1", "NOI2"]
RECENT = {5: True, 11: True, 12: False}   # --date D with today D + n: whether the picks are provisional


def cut_failures(patch=None):
    """deleveraging on NYSE on D with today D + 1: BBB's entry bar (D + 1) is today's, so the fetch doesn't read it
    and the twin goes to AAA; a screen on today itself is refused."""
    scr, bt = screen_module(DELEV)
    out = []
    with patch(scr, bt, screens) if patch else contextlib.nullcontext():
        try:
            with quiet():
                got = [t[0] for t in scr.screen(tdc.FakeClient(source(DELEV)), ["NYSE"], D,
                                                today=D + timedelta(days=1))]
        except Exception as e:
            return [f"error: a screen on the day before today: {type(e).__name__}: {e}"]
        if got != CUT_BOOK:
            out.append(f"a screen on the day before today picked {got}, want {CUT_BOOK}")
        try:
            with quiet():
                scr.screen(tdc.FakeClient(source(DELEV)), ["NYSE"], D, today=D)
            out.append("a screen on today itself ran")
        except ValueError:
            pass
    return out


SUNDAY, FRIDAY = date(2015, 7, 12), date(2015, 7, 10)


def day_source():
    """The two tables screen_day reads: five NYSE lines and SPY trading every weekday of the 60 days to FRIDAY."""
    src = duckdb.connect()
    src.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR)")
    src.execute("CREATE TABLE stock_eod(symbol VARCHAR, date DATE, adjClose DOUBLE, volume DOUBLE)")
    lines = ["HOME", "BBB", "DDD", "FFF", "NOI1"]
    src.execute("INSERT INTO profile VALUES " + wh.values((s, "NYSE") for s in lines))
    src.execute("INSERT INTO stock_eod VALUES " + wh.values(
        (s, d.isoformat(), 50.0, 1e6) for s in ["SPY", *lines]
        for d in tdc.weekdays(FRIDAY - timedelta(days=59), FRIDAY)))
    return src


def day_failures():
    try:
        with quiet():
            got = screens.screen_day(tdc.FakeClient(day_source()), {"NYSE": ["NYSE"]}, today=SUNDAY)
    except Exception as e:
        return [f"error: screen_day: {type(e).__name__}: {e}"]
    return [] if got == FRIDAY else [f"screen_day on Sunday {SUNDAY}: {got}, want Friday {FRIDAY}"]


def main_failures():
    """deleveraging's main() on the NYSE leg on D: the table, --json, --output, an empty leg, the default day,
    --global, --no-next-day and the refused flags."""
    src, book = source(DELEV), live(DELEV_BOOKS[("NYSE", D)])
    out, days, offsets = [], [], []

    def stub(client, legs, today=None):
        days.append(legs)
        return D

    try:
        scr, bt = screen_module(DELEV)
        select = bt.screen_stocks
        with setattr_ctx(bt, "screen_stocks", functools.wraps(select)(
                lambda *a, **k: offsets.append(k.get("offset_days")) or select(*a, **k))):
            screen_main(scr, src, ["--exchange", "NYSE", "--date", D.isoformat(), "--no-next-day"])
        if offsets != [0]:
            out.append(f"main --no-next-day passed offset_days {offsets} to screen_stocks, want [0]")
        for args in (["--date", screens.utc_today().isoformat()], ["--frequency", "annual"],
                     ["--risk-free-rate", "0.03"], ["--no-costs"]):
            try:
                screen_main(scr, src, ["--exchange", "NYSE", *args])
                out.append(f"main {' '.join(args)} ran")
            except SystemExit:
                pass
        table, _ = screen_main(scr, src, ["--exchange", "NYSE", "--date", D.isoformat()])
        doc, _ = screen_main(scr, src, ["--exchange", "NYSE", "--date", D.isoformat(), "--json"])
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "out.json")
            table2, _ = screen_main(scr, src, ["--exchange", "NYSE", "--date", D.isoformat(), "--output", path])
            with open(path) as fh:
                saved = json.load(fh)
        empty, _ = screen_main(scr, src, ["--exchange", "STO", "--date", D.isoformat()])
        with setattr_ctx(screens, "screen_day", stub):
            default, _ = screen_main(scr, src, ["--exchange", "NYSE"])
        glob, _ = screen_main(scr, src, ["--global", "--date", D.isoformat(), "--json"])
        glob_tables, _ = screen_main(scr, src, ["--global", "--date", D.isoformat()])
        with setattr_ctx(screens, "screen_day", stub):
            glob_csv, glob_err = screen_main(scr, src, ["--global", "--csv"])
        recent = {}   # --date D with today D + n: (the table, the JSON document)
        for n in RECENT:
            with setattr_ctx(screens, "utc_today", lambda n=n: D + timedelta(days=n)):
                recent[n] = (screen_main(scr, src, ["--exchange", "NYSE", "--date", D.isoformat()])[0],
                             screen_main(scr, src, ["--exchange", "NYSE", "--date", D.isoformat(), "--json"])[0])
    except (Exception, SystemExit) as e:
        return [f"error: main: {type(e).__name__}: {e}"]
    listed = wh.listed(table)
    if listed != book or D.isoformat() not in table or "provisional" in table or screens.TRADED_RULE not in table:
        out.append(f"main's table lists {listed} (want {book}), dated {D}, not provisional, with the traded rule:\n"
                   f"{table}")
    try:
        doc = json.loads(doc)
    except ValueError:
        return out + [f"main --json printed {doc!r}"]
    want_doc = {"leg": "NYSE", "day": D.isoformat(), "provisional": False}
    if {k: doc.get(k) for k in want_doc} != want_doc or [p.get("symbol") for p in doc.get("picks", [])] != book:
        out.append(f"main --json printed {doc}")
    elif doc["picks"][0] != {"rank": 1, "symbol": book[0], "name": f"Co {book[0]}", "market_cap": 5e9,
                             "de_change": -0.5}:
        out.append(f"main --json's first pick {doc['picks'][0]}")
    if saved != doc or wh.listed(table2) != book:
        out.append(f"main --output wrote {saved} and printed {table2!r}")
    if "No qualifying stocks found." not in empty:
        out.append(f"main on an empty leg printed {empty!r}")
    dlisted = wh.listed(default)
    if days != [{"NYSE": ["NYSE"]}, dict(bt.GLOBAL_LEGS)]:   # once for the NYSE run, once for --global's legs
        out.append(f"screen_day's calls {days}, want one call for NYSE, then one call with all GLOBAL_LEGS")
    if dlisted != book or "provisional" not in default:
        out.append(f"main without --date listed {dlisted}, provisional {'provisional' in default}")
    try:
        glob = json.loads(glob)
    except ValueError:
        return out + [f"main --global --json printed {glob!r}"]
    legs = [n for n, _ in bt.GLOBAL_LEGS]
    got = {g.get("leg"): [p["symbol"] for p in g.get("picks", [])] for g in glob}
    held = {"us": book, "germany": DELEV_BOOKS[("XETRA", D)], "uk": DELEV_BOOKS[("LSE", D)],
            "switzerland": [s.replace(".DE", ".SW") for s in DELEV_BOOKS[("XETRA", D)]],
            "norway": cf.SLOT_NAMES[:30]}     # the slot leg's 31 securities, cut to 30
    want_global = {leg: held.get(leg, []) for leg in legs}
    if [g.get("leg") for g in glob] != legs:
        out.append(f"main --global ran legs {[g.get('leg') for g in glob]}, want GLOBAL_LEGS' {legs}")
    elif got != want_global:
        out.append(f"main --global picks {got}")
    title = "Deleveraging Screen: "
    sections = []   # (leg, its table's lines from its title to the next), in print order
    for ln in glob_tables.splitlines():
        if ln.startswith(title):
            sections.append((ln[len(title):].split(" on ")[0], []))
        elif sections:
            sections[-1][1].append(ln)
    if [leg for leg, _ in sections] != legs:
        out.append(f"main --global printed tables for {[leg for leg, _ in sections]}, want one per GLOBAL_LEGS leg")
    for leg, lines in sections:
        want = want_global.get(leg, [])
        if wh.listed(lines) != want or (not want and "No qualifying stocks found." not in lines):
            out.append(f"main --global's {leg} table lists {wh.listed(lines)}, want {want}")
    want_rows = [["leg", "rank", "symbol", "name", "market_cap", "de_change"]] + [
        [g["leg"], str(p["rank"]), p["symbol"], p["name"], str(p["market_cap"]), str(p["de_change"])]
        for g in glob for p in g["picks"]]
    got_rows = list(csv.reader(io.StringIO(glob_csv)))
    if got_rows != want_rows:
        out.append(f"main --global --csv printed {got_rows[:3]}..., want the --json picks in leg order")
    if f"screen on {D}, provisional" not in glob_err:
        out.append(f"main --global --csv without --date: stderr {glob_err[-200:]!r}")
    for n, late in RECENT.items():
        table_n, doc_n = recent[n]
        if ("provisional" in table_n) != late or json.loads(doc_n).get("provisional") is not late:
            out.append(f"main --date {D} with today D + {n}: provisional should be {late}")
    return out


# ---------------------------------------------------------------- screen-side mutants
@contextlib.contextmanager
def setattr_ctx(obj, name, value):
    saved = getattr(obj, name)
    setattr(obj, name, value)
    try:
        yield
    finally:
        setattr(obj, name, saved)


def no_figures(scr, bt, s):
    orig = bt.screen_stocks
    return setattr_ctx(bt, "screen_stocks", functools.wraps(orig)(
        lambda *a, **k: orig(*a, **{x: v for x, v in k.items() if x != "figures"})))


def no_cut(scr, bt, s):
    """The fetch's windows not cut before today: the win run_day passes is dropped."""
    fetch = bt.fetch_data_via_api
    return setattr_ctx(bt, "fetch_data_via_api", functools.wraps(fetch)(
        lambda *a, **k: fetch(*a, **{x: v for x, v in k.items() if x != "win"})))


# name -> (the check it must fail, the patch on the screen side)
MUTANTS = {
    "the screen's fetch over the day's window alone": (functools.partial(parity_failures, WH52),
                                                       lambda scr, bt, s: setattr_ctx(
                                                           s, "window_dates", lambda mod, day, end: [day])),
    "the screen's data checks off": (functools.partial(parity_failures, WH52), lambda scr, bt, s: wh.leg_rules_with(
        bt, lambda b: {"dc": du.DataChecks("uncapped", b.DATA_CHECKS)})),
    "the screen's floor at 0": (functools.partial(parity_failures, DELEV),
                                lambda scr, bt, s: wh.leg_rules_with(bt, lambda b: {"mktcap_min": 0})),
    "the screen's ranking figure dropped": (functools.partial(parity_failures, DELEV), no_figures),
    "the screen's windows not cut before today": (cut_failures, no_cut),
    "the screen keeps a line with no recent trade": (functools.partial(parity_failures, DELEV),
                                                     lambda scr, bt, s: setattr_ctx(
                                                         s, "traded", lambda client, symbols, day: set(symbols))),
}


def main():
    checks = [("window_dates", window_failures), ("screen_day", day_failures), ("the cut", cut_failures),
              ("screens.traded", traded_failures),
              (DELEV, lambda: parity_failures(DELEV)), (WH52, lambda: parity_failures(WH52)),
              ("main", main_failures)]
    for what, check in checks:
        got = check()
        if got:
            print(f"test_screen_parity: FAIL ({what})")
            for g in got:
                print("   ", g)
            sys.exit(1)
    survived, errored = [], []
    for name, (check, patch) in MUTANTS.items():
        got = check(patch)
        if not got:
            survived.append(name)
        elif all(x.startswith("error:") for x in got):
            errored.append(f"{name}: {got[0]}")
    if survived or errored:
        print("test_screen_parity: FAIL (mutants survived:", survived, "; caught only by an error:", errored, ")")
        sys.exit(1)
    print(f"test_screen_parity: PASS ({len(CASES)} topics, {sum(len(c[1]) for c in CASES.values())} leg-days, "
          f"{len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
