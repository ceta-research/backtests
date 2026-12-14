#!/usr/bin/env python3
"""Offline parity of the live screens with their backtests (no network).

A topic's screen.py lists what its backtest selects on a day: the backtest's own fetch_data_via_api, over the
backtest's rebalance dates whose fetch window reaches within screens.WINDOW_DAYS (400) days of the day, either side,
plus the day, and its own screen_stocks, with the size floor and rule objects its leg_rules(exchanges) gives (the same call run_single builds
its own from). The screen asks the selector for its ranking figure (figures=True) where the selector takes one.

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
over EEE in another currency. Every line's D/E halves (-50%), so the book runs in symbol order.

52-week-high on NYSE on 2015-07-01: every line closes at a new high each weekday, so each ranks at 1.0 in symbol
order, but HOME's bar on 2015-04-06 has no volume and ten times its close as its high. It sits inside the 2015-04-01
grid window and the 390-day lookback, so the backtest's check T moves it and HOME ranks at 1.0; a fetch over the
day's window alone keeps it and ranks HOME last.

screens.py: window_dates (the calendar's dates whose [d, d + 11] window reaches within 400 days of the day, either
side, plus the day: 2014-07-01 counts for 2015-08-15, 410 days later), screen_day (the leg's
latest good day before today: a Friday on the Sunday after), main(): a table, --csv, --json and --output, a leg with
no picks printing "No qualifying stocks found.", the fetch's progress on stderr only, --global running the topic's
GLOBAL_LEGS one leg each, and a run without --date taking screen_day's day for the leg and marking the picks
provisional.

Each screen-side mutant (the screen's fetch over the day's window alone, its data checks off, its floor at 0, its
ranking figure dropped) must fail a check on a wrong value, not an error.

Usage:
    python scripts/test_screen_parity.py [repo root]
"""
import contextlib
import importlib.util
import io
import json
import os
import sys
import tempfile
from datetime import date, timedelta

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import campaign_fixture as cf  # noqa: E402
import data_utils as du  # noqa: E402
import test_52wh_selection as wh  # noqa: E402  (bound, screen_main)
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


def screens_module():
    import screens
    return screens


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


def add_line(src, sym, ex, country, isin, ccy, cap, px=50.0):
    """One more line passing every topic's screen, as campaign_fixture's are, at FY cap `cap`."""
    src.execute("INSERT INTO profile (symbol, exchange, country, isin, sector, marketCap, isActivelyTrading, currency,"
                " isAdr) VALUES (?, ?, ?, ?, 'Industrials', ?, TRUE, ?, FALSE)", [sym, ex, country, isin, cap, ccy])
    cf.fy_rows(src, sym, cf.FY_TABLES, reportedCurrency=ccy, marketCap=cap)
    for day in (cf.BAR, date(2016, 7, 5)):
        src.execute("INSERT INTO stock_eod (symbol, date, dateEpoch, adjClose, volume, close) VALUES (?, ?, ?, ?, 1e6, ?)",
                    [sym, day, cf.ep(day), px, px])


NYSE_FLOOR = get_mktcap_threshold(["NYSE"])


def delev_source():
    src = cf.source_db()
    add_line(src, "FLOR", "NYSE", "US", "US00FLOR0001", "USD", 1.2 * NYSE_FLOOR)
    add_line(src, "UNDR", "NYSE", "US", "US00UNDR0001", "USD", 0.8 * NYSE_FLOOR)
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
    days = [WH_TRADED[0] + timedelta(days=i) for i in range((WH_TRADED[1] - WH_TRADED[0]).days + 1)]
    days = [d for d in days if d.weekday() < 5]
    rows = []
    for s in syms:
        base = 0.5 if s == "AAA" else 50.0
        for n, d in enumerate(days):
            px = round(base * 1.001 ** n, 6)
            spike = s == "HOME" and d == WH_SPIKE
            rows.append((s, d, cf.ep(d), px, 0.0 if spike else 1e6, px, px * 10 if spike else px))
    src.executemany("INSERT INTO stock_eod (symbol, date, dateEpoch, adjClose, volume, close, high)"
                    " VALUES (?, ?, ?, ?, ?, ?, ?)", rows)
    cf.rows_checks(src)
    return src


# ---------------------------------------------------------------- the cases
DELEV = "deleveraging"
WH52 = "52-week-high"
DELEV_BOOKS = {
    ("XETRA", D): ["BBB.DE", "DDD.DE", "FFF.DE", "HOME.DE", "NOI1.DE", "NOI2.DE"],
    ("XETRA", EARLIER): ["AAA.DE", "DDD.DE", "FFF.DE", "HOME.DE", "NOI1.DE", "NOI2.DE"],
    ("LSE", D): ["BBB.L", "DDD.L", "FFF.L", "FRGN.L", "HOME.L", "NOI1.L", "NOI2.L"],
    ("NYSE", D): ["BBB", "DDD", "FFF", "FLOR", "FRGN", "HOME", "NOI1", "NOI2"],
    ("NYSE", EARLIER): ["AAA", "DDD", "FFF", "FLOR", "FRGN", "HOME", "NOI1", "NOI2"],
}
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
        calls, rules, orig, orig_rules = {}, [], mod.screen_stocks, getattr(mod, "leg_rules", None)

        def spy(con, day, mktcap_min, *a, **k):
            out = orig(con, day, mktcap_min, *a, **k)
            calls[day] = [tuple(r) for r in out]
            return out

        def rules_spy(exchanges, *a, **k):
            rules.append(list(exchanges))
            return orig_rules(exchanges, *a, **k)

        mod.screen_stocks = spy
        if orig_rules is not None:
            mod.leg_rules = rules_spy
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
        try:
            scr, bt = screen_module(topic)
            ctx = patch(scr, bt, screens_module()) if patch else contextlib.nullcontext()
            with ctx:
                with quiet():
                    got = [tuple(t) for t in scr.screen(tdc.FakeClient(source(topic)), [ex], day)]
                csv_out, err = screen_main(scr, source(topic), ["--exchange", ex, "--date", day.isoformat(), "--csv"])
        except (Exception, SystemExit) as e:
            out.append(f"error: {topic} {ex} {day}: the screen: {type(e).__name__}: {e}")
            continue
        n = len(want[0]) if want else 0
        if [t[:n] for t in got] != want:
            out.append(f"{topic} {ex} {day}: the screen returned {[t[:n] for t in got]}, the backtest {want}")
        if any(len(t) != 3 or round(t[-1], 9) != value for t in got):
            out.append(f"{topic} {ex} {day}: the screen's {figure} isn't {value} after the recorded tuple: {got}")
        lines = csv_out.strip().splitlines()
        rows = [r.split(",") for r in lines[1:]]
        if not lines or lines[0] != f"rank,symbol,name,market_cap,{figure}":
            out.append(f"{topic} {ex} {day}: main --csv header {lines[:1]}")
        elif [r[1] for r in rows] != book or any(len(r) != 5 for r in rows):
            out.append(f"{topic} {ex} {day}: main --csv printed {lines}")
        elif rows and rows[0][2] != f"Co {book[0]}":
            out.append(f"{topic} {ex} {day}: main --csv names {rows[0][2]!r}, want 'Co {book[0]}'")
        if "Fetching" not in err:
            out.append(f"{topic} {ex} {day}: the fetch's progress isn't on stderr")
    return out


# ---------------------------------------------------------------- screens.py
def window_failures():
    try:
        s = screens_module()
        got = s.window_dates(load(WH52), D)
        off = s.window_dates(load(WH52), date(2015, 8, 15))
    except Exception as e:
        return [f"error: window_dates: {type(e).__name__}: {e}"]
    want = [date(2014, 7, 1), date(2014, 10, 1), date(2015, 1, 1), EARLIER, D, date(2015, 10, 1), date(2016, 1, 1),
            date(2016, 4, 1), date(2016, 7, 1)]
    want_off = [date(2014, 7, 1), date(2014, 10, 1), date(2015, 1, 1), EARLIER, D, date(2015, 8, 15),
                date(2015, 10, 1), date(2016, 1, 1), date(2016, 4, 1), date(2016, 7, 1)]
    out = []
    if got != want:
        out.append(f"window_dates on {D}: {got}, want {want}")
    if off != want_off:
        out.append(f"window_dates on 2015-08-15: {off}, want {want_off}")
    return out


SUNDAY, FRIDAY = date(2015, 7, 12), date(2015, 7, 10)


def day_source():
    """NYSE lines and SPY trading every weekday of the 60 days to FRIDAY."""
    src = cf.source_db()
    src.execute("DELETE FROM stock_eod")
    rows = []
    for s in ["SPY", "HOME", "BBB", "DDD", "FFF", "NOI1"]:
        for i in range(60):
            d = FRIDAY - timedelta(days=i)
            if d.weekday() < 5:
                rows.append((s, d, cf.ep(d), 50.0 + i, 1e6, 50.0 + i))
    src.executemany("INSERT INTO stock_eod VALUES (?, ?, ?, ?, ?, ?)", rows)
    return src


def day_failures():
    try:
        with quiet():
            got = screens_module().screen_day(tdc.FakeClient(day_source()), {"NYSE": ["NYSE"]}, today=SUNDAY)
    except Exception as e:
        return [f"error: screen_day: {type(e).__name__}: {e}"]
    return [] if got == FRIDAY else [f"screen_day on Sunday {SUNDAY}: {got}, want Friday {FRIDAY}"]


def main_failures(patch=None):
    """deleveraging's main() on the NYSE leg on D: the table, --json, --output, an empty leg, the default day and
    --global."""
    src, book = source(DELEV), DELEV_BOOKS[("NYSE", D)]
    out = []
    try:
        scr, bt = screen_module(DELEV)
        s = screens_module()
        days = []

        def stub(client, legs, today=None):
            days.append(legs)
            return D

        ctx = patch(scr, bt, s) if patch else contextlib.nullcontext()
        with ctx:
            table, _ = screen_main(scr, src, ["--exchange", "NYSE", "--date", D.isoformat()])
            doc, _ = screen_main(scr, src, ["--exchange", "NYSE", "--date", D.isoformat(), "--json"])
            with tempfile.TemporaryDirectory() as tmp:
                path = os.path.join(tmp, "out.json")
                table2, _ = screen_main(scr, src, ["--exchange", "NYSE", "--date", D.isoformat(), "--output", path])
                with open(path) as fh:
                    saved = json.load(fh)
            empty, _ = screen_main(scr, src, ["--exchange", "STO", "--date", D.isoformat()])
            saved_day, s.screen_day = s.screen_day, stub
            try:
                default, _ = screen_main(scr, src, ["--exchange", "NYSE"])
            finally:
                s.screen_day = saved_day
            glob, _ = screen_main(scr, src, ["--global", "--date", D.isoformat(), "--json"])
    except (Exception, SystemExit) as e:
        return [f"error: main: {type(e).__name__}: {e}"]
    listed = [ln.split()[1] for ln in table.splitlines() if ln.split()[:1] and ln.split()[0].isdigit()]
    if listed != book or D.isoformat() not in table or "provisional" in table:
        out.append(f"main's table lists {listed} (want {book}), dated {D}, not provisional:\n{table}")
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
    if saved != doc or [ln.split()[1] for ln in table2.splitlines()
                        if ln.split()[:1] and ln.split()[0].isdigit()] != book:
        out.append(f"main --output wrote {saved} and printed {table2!r}")
    if "No qualifying stocks found." not in empty:
        out.append(f"main on an empty leg printed {empty!r}")
    dlisted = [ln.split()[1] for ln in default.splitlines() if ln.split()[:1] and ln.split()[0].isdigit()]
    if days != [{"NYSE": ["NYSE"]}] or dlisted != book or "provisional" not in default:
        out.append(f"main without --date: screen_day got {days}, listed {dlisted}, provisional "
                   f"{'provisional' in default}")
    try:
        glob = json.loads(glob)
    except ValueError:
        return out + [f"main --global --json printed {glob!r}"]
    legs = [n for n, _ in bt.GLOBAL_LEGS]
    got = {g.get("leg"): [p["symbol"] for p in g.get("picks", [])] for g in glob}
    held = {"us": book, "germany": DELEV_BOOKS[("XETRA", D)], "uk": DELEV_BOOKS[("LSE", D)],
            "switzerland": [s.replace(".DE", ".SW") for s in DELEV_BOOKS[("XETRA", D)]],
            "norway": cf.SLOT_NAMES[:30]}     # the slot leg's 31 securities, cut to 30
    if [g.get("leg") for g in glob] != legs:
        out.append(f"main --global ran legs {[g.get('leg') for g in glob]}, want GLOBAL_LEGS' {legs}")
    elif got != {leg: held.get(leg, []) for leg in legs}:
        out.append(f"main --global picks {got}")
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


def rules_with(**over):
    """A patch: the screen's leg_rules with these values replaced."""
    def patch(scr, bt, s):
        orig = bt.leg_rules
        return setattr_ctx(bt, "leg_rules", lambda ex, *a, **k: {**orig(ex, *a, **k), **{
            key: (v(bt) if callable(v) else v) for key, v in over.items()}})
    return patch


def no_figures(scr, bt, s):
    orig = bt.screen_stocks
    return setattr_ctx(bt, "screen_stocks", lambda *a, **k: orig(*a, **{x: v for x, v in k.items() if x != "figures"}))


MUTANTS = {
    "the screen's fetch over the day's window alone": (WH52, lambda scr, bt, s: setattr_ctx(
        s, "window_dates", lambda mod, day: [day])),
    "the screen's data checks off": (WH52, rules_with(dc=lambda bt: du.DataChecks("uncapped", bt.DATA_CHECKS))),
    "the screen's floor at 0": (DELEV, rules_with(mktcap_min=0)),
    "the screen's ranking figure dropped": (DELEV, no_figures),
}


def main():
    checks = [("window_dates", window_failures), ("screen_day", day_failures),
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
    for name, (topic, patch) in MUTANTS.items():
        got = parity_failures(topic, patch)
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
