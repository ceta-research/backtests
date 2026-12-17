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
window, so the backtest's run is unchanged. On a live day with no entry bar, the dedup prefers a twin that traded in
the 14 days to the day before its other tie-breakers, so when only the later twin traded the security stays listed
under that twin, and only when neither twin traded does the security leave the list (traded_twin_failures).

52-week-high on NYSE on 2015-07-01: every line closes at a new high each weekday, so each ranks at 1.0 in symbol
order, but HOME's bar on 2015-04-06 has no volume and ten times its close as its high. It sits inside the 2015-04-01
grid window and the 390-day lookback, so the backtest's check T moves it and HOME ranks at 1.0; a fetch over the
day's window alone keeps it and ranks HOME last.

fcf-conversion, asset-growth and defensive-quality, the July topics, on D (XETRA, LSE, NYSE and OSL) and on
PRIOR_JULY (NYSE), on july_source: on D NOI2, NOI1 and HOME, each a step better on its newest filing, rank first and
the rest follow by symbol; on PRIOR_JULY every line ties. OSL's 31 tied securities are cut to 30 (defensive-quality
ranks them by yield, S25 to S30 over the 25% ceiling). On NYSE AAA holds its twin's slot, BBB's entry bar having no
volume, which check T moves; FLOR passes every floor, UNDR and CAPM (check M's cap, 0.8B) only asset-growth's low
one, LOWW none; ur-3's hand list (JP) and line start (TKO) leave fcf-conversion's books only; defensive-quality's
yield rule drops XCCY, quoted in euros against its dollar dividends paid, and NULLY, retired and with no yield, ranks
last. check M reads its divisor from CAP_DIV (checked_caps): the fixture holds no bars it could measure one from.

For every topic, run_single hands its fetch and each screen_stocks call the floor and objects its one leg_rules call
gave, and the screen's fetch and selector get equal ones (rules_failures). Both main()s' --global read the one
GLOBAL_LEGS, and each July topic's is the list its main() held (global_failures). main --csv's rows carry the
backtest's ranks and caps, the company names and the hand figures.

screens.py: window_dates (the calendar's dates, from BACKTEST_START to the end date, whose [d, d + 11] window reaches
within 400 days of a window the screen reads: the day's, or for 52-week-high one in its 390-day lookback, so on
2015-07-01 back to 2013-07-01 (400 days before 2014-07-01, the first window in the lookback) and forward to
2016-07-01; deleveraging, which reads no prices before the day, back to
2014-07-01, which counts for 2015-08-15, 410 days later; on 2000-04-01 nothing before 2000-01-01; with 2015-12-31 as
the end, nothing after it; for the July topics' annual calendar on 2015-07-01, the Julys of 2014, 2015 and 2016, on
2015-09-15 that day between the Julys of 2015 and 2016, and with 2016-06-30 as the end, no 2016 July), screen_day
(the leg's latest good day before today: a Friday on the Sunday after), traded (a bar on the day or 13 days before it
counts; 14 days before, with no volume, with no positive adjClose, or after the day doesn't), the traded rule in the
table and on a CSV run's stderr, a table row as wide as its header whatever its company name's length,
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
ranking figure dropped, its windows not cut before today, its traded test off; for the July topics a floor, universe
rules or data checks other than the backtest's, the sector switch on, the ranking figure dropped) must fail a check
on a wrong value, not an error.

Usage:
    python scripts/test_screen_parity.py [repo root]
"""
import contextlib
import csv
import functools
import importlib.util
import inspect
import io
import json
import os
import sys
import tempfile
import types
from datetime import date, timedelta

import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import campaign_fixture as cf  # noqa: E402
import data_utils as du  # noqa: E402
import screens  # noqa: E402
import test_52wh_selection as wh  # noqa: E402  (bound, screen_main, listed, leg_rules_with, values)
import test_data_checks as tdc  # noqa: E402  (FakeClient, cap_insert)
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


def trade_before(src, days):
    """Every line also trades on each of days, at its BAR close and volume."""
    for day in days:
        src.execute("INSERT INTO stock_eod SELECT symbol, ?, ?, adjClose, volume, close FROM stock_eod WHERE date = ?",
                    [day, cf.ep(day), cf.BAR])


def delev_source():
    src = cf.source_db()
    add_line(src, "FLOR", "NYSE", "US", "US00FLOR0001", "USD", 1.2 * NYSE_FLOOR)
    add_line(src, "UNDR", "NYSE", "US", "US00UNDR0001", "USD", 0.8 * NYSE_FLOOR)
    trade_before(src, PRE_BARS)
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


FCF, AG, DQ = "fcf-conversion", "asset-growth", "defensive-quality"
PRIOR_JULY = date(2014, 7, 1)   # the July topics' grid date before D
# NYSE lines the July topics' fixture adds, each passing every topic's screen as campaign_fixture's lines do:
# (symbol, FY market cap, profile currency, live in profile)
JULY_LINES = (("FLOR", 1.2 * NYSE_FLOOR, "USD", True),    # over every floor
              ("UNDR", 0.8 * NYSE_FLOOR, "USD", True),    # over asset-growth's low floor (half the default) only
              ("LOWW", 0.4 * NYSE_FLOOR, "USD", True),    # under every floor
              ("TKO", 5e9, "USD", True),                  # ur-3's line start (2023-09-12)
              ("JP", 5e9, "USD", True),                   # on ur-3's hand list, an ADR the profile doesn't flag
              ("NULLY", 5e9, "USD", False),               # retired in profile, with no dividend yield
              ("XCCY", 5e9, "EUR", True),                 # quoted in euros, reporting in dollars
              ("CAPM", 8e9, "USD", True))                 # check M divides its cap by CAP_DIV's 10
CAP_DIV = {"CAPM": 10.0}
BUMPS = {"NOI2": 3, "NOI1": 2, "HOME": 1}   # on every leg, that many steps better on its newest filing


def july_source(topic):
    """campaign_fixture's warehouse for a July topic: JULY_LINES on NYSE; every line also trading the day before D
    and PRIOR_JULY; BBB's NYSE entry bar on D + 1 with no volume, which check T moves; NULLY with no dividend yield;
    BUMPS' lines ranking first on D (free cash flow 10 higher, total assets 10 lower and the dividend yield 1% higher
    a step); then the topic's rows (XCCY's cash-flow rows in dollars for defensive-quality, whose yield rule then
    finds its euro quote's yield disagree with its dividends paid), company names and check M's tables."""
    src = cf.source_db()
    for sym, cap, ccy, live in JULY_LINES:
        add_line(src, sym, "NYSE", "US", f"US00{sym:0<5}01", ccy, cap, live=live)
    trade_before(src, (PRIOR_JULY - timedelta(days=1), D - timedelta(days=1)))
    src.execute("UPDATE stock_eod SET volume = 0 WHERE symbol = 'BBB' AND date = ?", [cf.BAR])
    src.execute("UPDATE financial_ratios SET dividendYield = NULL WHERE symbol = 'NULLY'")
    for root, steps in BUMPS.items():
        for table, col, step in (("cash_flow_statement", "freeCashFlow", 10.0), ("balance_sheet", "totalAssets", -10.0),
                                 ("financial_ratios", "dividendYield", 0.01)):
            src.execute(f"UPDATE {table} SET {col} = {col} + ? WHERE (symbol = ? OR symbol LIKE ?) AND date = ?",
                        [step * steps, root, f"{root}.%", cf.FYS[-1]])
    cf.WAVE3_ROWS[topic](src)
    if topic == DQ:
        src.execute("UPDATE cash_flow_statement SET reportedCurrency = 'USD' WHERE symbol = 'XCCY'")
    name_lines(src)
    cf.rows_checks(src)
    return src


def checked_caps(mod):
    """mod with check M reading CAP_DIV's divisor on every FY row of its lines (the fixture holds no bars or splits
    check M could find one from), over the real rule's rows for every other line."""
    real = mod.load_cap_check

    def load_cap_check(client, con, *a, **k):
        counts = real(client, con, *a, **k)
        con.execute(f"DELETE FROM cap_check WHERE symbol IN ({du._sql_list(CAP_DIV)})")
        tdc.cap_insert(con, [{"symbol": s, "filing_epoch": cf.ep(fy), "rule": "cap_over_k", "cap_div": div}
                             for s, div in CAP_DIV.items() for fy in cf.FYS], table="cap_check")
        return counts

    mod.load_cap_check = load_cap_check
    return mod


def bumped(sym):
    return BUMPS.get(sym.split(".")[0], 0)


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
# The July topics' books. On D BUMPS' lines rank first, then the rest by the symbol tie-break; on PRIOR_JULY, whose
# filings no bump touched, every line ties. BBB's twin AAA holds the NYSE slot (check T moved BBB's entry bar).
JULY_XETRA = ["NOI2.DE", "NOI1.DE", "HOME.DE", "BBB.DE", "DDD.DE", "FFF.DE"]
JULY_LSE = ["NOI2.L", "NOI1.L", "HOME.L", "BBB.L", "DDD.L", "FFF.L", "FRGN.L"]
FCF_BOOKS = {   # JP (ur-3's hand list), TKO (not started), CAPM (checked cap 0.8B), UNDR and LOWW stay out
    ("XETRA", D): JULY_XETRA, ("LSE", D): JULY_LSE,
    ("NYSE", D): ["NOI2", "NOI1", "HOME", "AAA", "DDD", "FFF", "FLOR", "FRGN", "NULLY", "XCCY"],
    ("NYSE", PRIOR_JULY): ["AAA", "DDD", "FFF", "FLOR", "FRGN", "HOME", "NOI1", "NOI2", "NULLY", "XCCY"],
    ("OSL", D): cf.SLOT_NAMES[:30],    # 31 securities tie: the top 30 by symbol, S30 cut
}
AG_BOOKS = {    # ur-2 keeps JP and TKO; the low floor keeps CAPM and UNDR
    ("XETRA", D): JULY_XETRA, ("LSE", D): JULY_LSE,
    ("NYSE", D): ["NOI2", "NOI1", "HOME", "AAA", "CAPM", "DDD", "FFF", "FLOR", "FRGN", "JP", "NULLY", "TKO", "UNDR",
                  "XCCY"],
    ("NYSE", PRIOR_JULY): ["AAA", "CAPM", "DDD", "FFF", "FLOR", "FRGN", "HOME", "JP", "NOI1", "NOI2", "NULLY", "TKO",
                           "UNDR", "XCCY"],
    ("OSL", D): cf.SLOT_NAMES[:30],
}
DQ_BOOKS = {    # ur-1 keeps JP and TKO; the yield rule drops XCCY; NULLY, with no yield, ranks last
    ("XETRA", D): JULY_XETRA, ("LSE", D): JULY_LSE,
    ("NYSE", D): ["NOI2", "NOI1", "HOME", "AAA", "DDD", "FFF", "FLOR", "FRGN", "JP", "TKO", "NULLY"],
    ("NYSE", PRIOR_JULY): ["AAA", "DDD", "FFF", "FLOR", "FRGN", "HOME", "JP", "NOI1", "NOI2", "TKO", "NULLY"],
    ("OSL", D): [cf.SLOT_NAMES[k] for k in range(24, -1, -1)],   # by yield; over the 25% ceiling, S25 to S30 drop
}


def dq_yield(sym, day):
    if sym == "NULLY":
        return None
    if sym.endswith(".OL"):
        return 0.01 * (cf.SLOT_NAMES.index(sym) + 1)
    return 0.04 + 0.01 * bumped(sym) if day == D else 0.038


# topic -> its fixture, {(leg, T): book}, the ranking figure a screen row carries after its cap and the figure's
# value(symbol, T), and the width of the selector's own tuples
CASES = {
    DELEV: {"source": delev_source, "books": DELEV_BOOKS, "figure": "de_change", "value": lambda s, d: -0.5,
            "width": 2},
    WH52: {"source": wh52_source, "books": WH52_BOOKS, "figure": "proximity_ratio", "value": lambda s, d: 1.0,
           "width": 3},
    FCF: {"source": functools.partial(july_source, FCF), "books": FCF_BOOKS, "figure": "fcf_conversion",
          "value": lambda s, d: 1.5 + 0.1 * bumped(s) if d == D else 1.75, "width": 2},
    AG: {"source": functools.partial(july_source, AG), "books": AG_BOOKS, "figure": "asset_growth",
         "value": lambda s, d: 0.05 - 0.01 * bumped(s) if d == D else 0.0, "width": 2},
    DQ: {"source": functools.partial(july_source, DQ), "books": DQ_BOOKS, "figure": "dividend_yield",
         "value": dq_yield, "width": 3},
}
_SRC, _REF = {}, {}


def source(topic):
    if topic not in _SRC:
        _SRC[topic] = CASES[topic]["source"]()
    return _SRC[topic]


def topic_module(topic, modname=None):
    """The topic's backtest.py, with CAP_DIV's check M (a no-op on a fixture without CAP_DIV's lines)."""
    return checked_caps(load(topic, modname=modname))


def reference(topic, ex):
    """What the backtest's own run_single selects on each grid date of the fixture leg, and what it hands its fetch
    and selector: calls ({T: screen_stocks' tuples}), made (leg_rules' calls as (exchanges, the rules it gave)),
    seen (the fetch's and screen_stocks' calls as (name, their keyword arguments, mktcap_min among them)) and
    grid."""
    key = (topic, ex)
    if key not in _REF:
        mod = topic_module(topic)
        calls, made, seen = {}, [], []
        orig, orig_fetch, orig_rules = mod.screen_stocks, mod.fetch_data_via_api, mod.leg_rules

        def spy(con, day, mktcap_min, *a, **k):
            seen.append(("screen_stocks", {**k, "mktcap_min": mktcap_min}))
            out = orig(con, day, mktcap_min, *a, **k)
            calls[day] = [tuple(r) for r in out]
            return out

        def fetch_spy(client, exchanges, dates, *a, **k):
            seen.append(("fetch_data_via_api", k))
            return orig_fetch(client, exchanges, dates, *a, **k)

        def rules_spy(exchanges, *a, **k):
            made.append((list(exchanges), orig_rules(exchanges, *a, **k)))
            return made[-1][1]

        mod.screen_stocks, mod.fetch_data_via_api, mod.leg_rules = spy, fetch_spy, rules_spy
        with quiet():
            mod.run_single(tdc.FakeClient(source(topic)), [ex], ex, mod.DEFAULT_FREQUENCY, True, 0.02, False, None,
                           offset_days=1, exit_method="drop", win=du.RunWindow.typed(TYPED_END))
        grid = du.generate_rebalance_dates(2000, TYPED_END, mod.DEFAULT_FREQUENCY, mod.DEFAULT_REBALANCE_MONTHS)
        _REF[key] = types.SimpleNamespace(calls=calls, made=made, seen=seen, grid=grid)
    return _REF[key]


def screen_module(topic):
    """screen.py loaded as a run from the root loads it: `backtest` is a fresh load of the topic's own."""
    bt = topic_module(topic, modname="backtest")
    with wh.bound("backtest", bt):
        scr = load(topic, "screen.py", modname=f"screen_{topic.replace('-', '_')}")
    return scr, bt


def close(a, b):
    return a is None and b is None or a is not None and b is not None and abs(a - b) < 1e-9


def screen_main(scr, src, args):
    """screen.py's main() with args on the fixture: (stdout, stderr)."""
    err = io.StringIO()
    out = wh.screen_main(scr, tdc.FakeClient(src), args, err)
    return out, err.getvalue()


def parity_failures(topic, patch=None, legs=None):
    """Each (leg, T) of the topic's case (those in legs, when given): the reference's calls, its leg_rules call, its
    tuples' width, the screen's tuples and figures, every row main --csv prints (rank, symbol, name, cap, figure) and
    the hand book. patch(scr, bt, screens) returns a context that mutates the screen side."""
    case = CASES[topic]
    figure, value, n = case["figure"], case["value"], case["width"]
    out = []
    for (ex, day), book in case["books"].items():
        if legs is not None and (ex, day) not in legs:
            continue
        try:
            ref = reference(topic, ex)
        except Exception as e:
            return [f"error: {topic} {ex}: the reference run: {type(e).__name__}: {e}"]
        if sorted(ref.calls) != ref.grid[:-1]:
            out.append(f"{topic} {ex}: run_single screened {len(ref.calls)} dates, want each of the "
                       f"{len(ref.grid) - 1}")
        if [e for e, _ in ref.made] != [[ex]]:
            out.append(f"{topic} {ex}: run_single's leg_rules calls {[e for e, _ in ref.made]}, want one for [{ex!r}]")
        want = ref.calls.get(day, [])
        if [t[0] for t in want] != book:
            out.append(f"{topic} {ex} {day}: the backtest selected {[t[0] for t in want]}, the hand book is {book}")
        if any(len(t) != n for t in want):
            out.append(f"{topic} {ex} {day}: screen_stocks' own tuples aren't {n} wide: {want[:1]}")
        scr, bt = screen_module(topic)
        listed = [t for t in want if t[0] in live(book)]   # the screen drops only STALE
        with patch(scr, bt, screens) if patch else contextlib.nullcontext():
            try:
                with quiet():
                    got = scr.screen(tdc.FakeClient(source(topic)), [ex], day)
                if [t[:n] for t in got] != listed:
                    out.append(f"{topic} {ex} {day}: the screen returned {[t[:n] for t in got]}, want the backtest's "
                               f"{listed}")
                if any(len(t) != 3 or not close(t[-1], value(t[0], day)) for t in got):
                    out.append(f"{topic} {ex} {day}: the screen's {figure} after the recorded tuple isn't the hand "
                               f"figure: {got}")
            except Exception as e:
                out.append(f"error: {topic} {ex} {day}: screen(): {type(e).__name__}: {e}")
            try:
                csv_out, err = screen_main(scr, source(topic), ["--exchange", ex, "--date", day.isoformat(), "--csv"])
            except (Exception, SystemExit) as e:
                out.append(f"error: {topic} {ex} {day}: main(): {type(e).__name__}: {e}")
                continue
        rows = list(csv.reader(io.StringIO(csv_out)))
        want_rows = [[str(rank), s, f"Co {s}", str(cap)] for rank, (s, cap, *_rest) in enumerate(listed, 1)]
        if rows[:1] != [["rank", "symbol", "name", "market_cap", figure]]:
            out.append(f"{topic} {ex} {day}: main --csv header {rows[:1]}")
        elif ([r[:4] for r in rows[1:]] != want_rows or any(len(r) != 5 for r in rows[1:])
              or not all(close(float(r[4]) if r[4] else None, value(r[1], day)) for r in rows[1:])):
            out.append(f"{topic} {ex} {day}: main --csv printed {rows[1:]}, want {want_rows} with each hand figure")
        if "Fetching" not in err or f"screen on {day}" not in err or screens.TRADED_RULE not in err:
            out.append(f"{topic} {ex} {day}: stderr lacks the fetch's progress, the screen's day or its traded rule")
    if topic == DELEV and STALE not in case["books"][("NYSE", D)]:
        out.append(f"the fixture's {STALE} isn't in the backtest's NYSE book on {D}, so nothing tests the traded rule")
    return out


RULE_ATTRS = ("mode", "cfg", "sectors")


def rule_key(value):
    """What a leg_rules value is, to compare two builds of it: a number or None itself, an object its type and its
    settings (a DataChecks' mode and version, a UniverseRules' version, a SectorExclusion's sectors)."""
    if value is None or isinstance(value, (int, float)):
        return value
    return (type(value).__name__, *(getattr(value, a, None) for a in RULE_ATTRS))


def taken(func, rules):
    """The leg_rules items func takes, by its argument names."""
    params = inspect.signature(func).parameters
    return {k: v for k, v in rules.items() if k in params}


def rules_failures(topic, patch=None):
    """run_single hands the fetch and every screen_stocks call the very objects and floor its one leg_rules call gave
    (the same object, or an equal number), on each fixture leg; and on the case's first (leg, T) the screen's fetch
    and selector get rules equal to those (rule_key), each key to whichever of the two takes it. patch: as
    parity_failures'."""
    out, books, first = [], CASES[topic]["books"], None
    scr, bt = screen_module(topic)
    for ex in dict.fromkeys(ex for ex, _ in books):
        try:
            ref = reference(topic, ex)
        except Exception as e:
            return [f"error: {topic} {ex}: the reference run: {type(e).__name__}: {e}"]
        rules = ref.made[0][1] if ref.made else {}
        first = rules if first is None else first
        if {name for name, _ in ref.seen} != {"fetch_data_via_api", "screen_stocks"}:
            out.append(f"{topic} {ex}: run_single called {sorted({name for name, _ in ref.seen})}")
        for name, kwargs in ref.seen:
            wrong = [k for k, v in taken(getattr(bt, name), rules).items()
                     if not (kwargs.get(k) is v or isinstance(v, (int, float)) and kwargs.get(k) == v)]
            if wrong:
                out.append(f"{topic} {ex}: run_single hands {name} {wrong} other than leg_rules gave")
    (ex, day), got, rules = next(iter(books)), {}, first

    def recorded(name, func):
        @functools.wraps(func)
        def record(*a, **k):
            got.setdefault(name, k)     # run_day passes the floor by keyword too
            return func(*a, **k)
        return record

    for name in ("fetch_data_via_api", "screen_stocks"):
        setattr(bt, name, recorded(name, getattr(bt, name)))
    with patch(scr, bt, screens) if patch else contextlib.nullcontext():
        try:
            with quiet():
                scr.screen(tdc.FakeClient(source(topic)), [ex], day)
        except Exception as e:
            return out + [f"error: {topic} {ex} {day}: screen(): {type(e).__name__}: {e}"]
    for name in ("fetch_data_via_api", "screen_stocks"):
        kwargs = got.get(name, {})
        wrong = [k for k, v in taken(getattr(bt, name), rules).items() if rule_key(kwargs.get(k)) != rule_key(v)]
        if wrong:
            out.append(f"{topic} {ex} {day}: the screen hands {name} {wrong} unlike run_single's "
                       f"{[(k, rule_key(rules[k])) for k in wrong]}")
    return out


SENTINEL_LEGS = [("first", ["NYSE"]), ("second", ["XETRA"])]
# Each July topic's --global legs as its main() listed them before they moved to GLOBAL_LEGS.
JULY_GLOBAL = ["us:NYSE,NASDAQ,AMEX", "india:NSE", "germany:XETRA", "sweden:STO", "canada:TSX", "china:SHZ,SHH",
               "hongkong:HKSE", "japan:JPX", "uk:LSE", "australia:ASX", "korea:KSC", "brazil:SAO", "switzerland:SIX",
               "taiwan:TAI", "thailand:SET", "saudi:SAU"]
GLOBAL_WAS = {FCF: JULY_GLOBAL, AG: JULY_GLOBAL,
              DQ: ["us:NYSE,NASDAQ,AMEX", "india:NSE", "china:SHZ,SHH", "hongkong:HKSE", "thailand:SET", "japan:JPX",
                   "uk:LSE", "germany:XETRA", "taiwan:TAI,TWO", "korea:KSC", "canada:TSX", "switzerland:SIX",
                   "sweden:STO", "malaysia:KLS", "indonesia:JKT"]}


def global_failures(topic):
    """--global reads the topic's one GLOBAL_LEGS: with it set to SENTINEL_LEGS, the screen's main() takes the day
    for those legs (screen_day) and runs those legs in order and no other, and the backtest's main() takes its end
    date for them (RunWindow.from_args, keyed as the backtest keys its legs) and hands run_single the same legs. A
    July topic's GLOBAL_LEGS is its main()'s list before the move (GLOBAL_WAS)."""
    scr, bt = screen_module(topic)
    out, days, ran, run, windows = [], [], [], [], []
    if topic in GLOBAL_WAS and [f"{n}:{','.join(ex)}" for n, ex in bt.GLOBAL_LEGS] != GLOBAL_WAS[topic]:
        out.append(f"{topic}: GLOBAL_LEGS {bt.GLOBAL_LEGS}, want main()'s list as it was, {GLOBAL_WAS[topic]}")
    spy_window = types.SimpleNamespace(from_args=lambda args, client, legs: windows.append(dict(legs)))
    try:
        with setattr_ctx(bt, "GLOBAL_LEGS", SENTINEL_LEGS), \
                setattr_ctx(screens, "screen_day", lambda client, legs, today=None: days.append(dict(legs)) or D), \
                setattr_ctx(screens, "run_day", lambda mod, client, ex, *a, **k: ran.append(list(ex)) or []):
            doc, _ = screen_main(scr, duckdb.connect(), ["--global", "--json"])
            argv, sys.argv = sys.argv, ["backtest.py", "--global"]
            try:
                with setattr_ctx(bt, "RunWindow", spy_window), setattr_ctx(bt, "CetaResearch", lambda **_k: None), \
                        setattr_ctx(bt, "run_single", lambda cr, ex, *a, **k: run.append(list(ex))), quiet():
                    bt.main()
            finally:
                sys.argv = argv
    except (Exception, SystemExit) as e:
        return out + [f"error: {topic} --global: {type(e).__name__}: {e}"]
    legs = [ex for _, ex in SENTINEL_LEGS]
    if days != [dict(SENTINEL_LEGS)] or ran != legs or [g.get("leg") for g in json.loads(doc)] != ["first", "second"]:
        out.append(f"{topic}: the screen's --global took its day for {days}, ran {ran} and printed {doc[:200]}")
    if windows != [{"_".join(ex): ex for ex in legs}] or run != legs:
        out.append(f"{topic}: the backtest's --global took its end date for {windows} and ran {run}")
    return out


def traded_failures():
    """screens.traded on D: queries by exchange (short SQL, no symbol list); a traded bar on D or 13 days before it
    counts; one 14 days before, with zero/NULL volume, with nonpositive/NULL adjClose, after D or on another exchange
    doesn't; None reads every exchange; [] returns set() without querying; empty parquet bytes return set()."""
    src = duckdb.connect()
    src.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR)")
    src.execute("CREATE TABLE stock_eod(symbol VARCHAR, date DATE, adjClose DOUBLE, volume DOUBLE)")
    bars = [("ONDAY", "NYSE", D, 50.0, 1e6), ("EDGE", "NYSE", D - timedelta(days=13), 50.0, 1e6),
            ("PAST", "NYSE", D - timedelta(days=14), 50.0, 1e6), ("ZERO", "NYSE", D - timedelta(days=1), 50.0, 0.0),
            ("NOPX", "NYSE", D, 0.0, 1e6), ("NULLV", "NYSE", D, 50.0, None), ("NULLP", "NYSE", D, None, 1e6),
            (None, "NYSE", D, 50.0, 1e6),
            ("AFTER", "NYSE", D + timedelta(days=1), 50.0, 1e6), ("OTHER", "LSE", D, 50.0, 1e6)]
    src.executemany("INSERT INTO profile VALUES (?, ?)", [(s, ex) for s, ex, *_ in bars])
    src.executemany("INSERT INTO stock_eod VALUES (?, ?, ?, ?)",
                    [(s, d.isoformat(), px, v) for s, _ex, d, px, v in bars])
    out = []
    try:
        nyse_client = tdc.FakeClient(src)
        got = screens.traded(nyse_client, ["NYSE"], D)
        all_ex = screens.traded(tdc.FakeClient(src), None, D)
        sorted(all_ex)
        empty_client = tdc.FakeClient(src)
        none = screens.traded(empty_client, [], D)
        empty_bytes = screens.traded(tdc.EmptyBytesClient(src), ["XETRA"], D)
    except Exception as e:
        return [f"error: screens.traded: {type(e).__name__}: {e}"]
    if got != {"ONDAY", "EDGE"}:
        out.append(f"screens.traded(['NYSE']) on {D}: {got}, want {{'ONDAY', 'EDGE'}}")
    if all_ex != {"ONDAY", "EDGE", "OTHER"}:
        out.append(f"screens.traded(None) on {D}: {all_ex}, want {{'ONDAY', 'EDGE', 'OTHER'}}")
    if none != set() or empty_client.sqls:
        out.append(f"screens.traded([]) returned {none} with {len(empty_client.sqls)} queries")
    if empty_bytes != set():
        out.append(f"screens.traded on empty parquet bytes returned {empty_bytes}, want set()")
    if len(nyse_client.sqls) != 1 or len(nyse_client.sqls[0]) > 1000 or "ONDAY" in nyse_client.sqls[0]:
        out.append(f"screens.traded(['NYSE']) sent unexpected SQL: {nyse_client.sqls}")
    return out


LIVE_TWIN_BOOK = ["BBB", "DDD", "FFF", "FLOR", "FRGN", "HOME", "NOI1", "NOI2"]
LIVE_NEITHER_BOOK = ["DDD", "FFF", "FLOR", "FRGN", "HOME", "NOI1", "NOI2"]
LIVE_FCF_TWIN_BOOK = ["NOI2", "NOI1", "HOME", "BBB", "DDD", "FFF", "FLOR", "FRGN", "NULLY", "XCCY"]
FINALIZED_NO_FFF_BOOK = ["BBB", "DDD", "FLOR", "FRGN", "HOME", "NOI1", "NOI2"]


def _untrade(src, symbols):
    """Remove every traded bar of symbols in [D - 13, D] and add boundary/invalid bars on AAA."""
    since = D - timedelta(days=screens.TRADED_DAYS - 1)
    syms = du._sql_list(symbols)
    src.execute(f"DELETE FROM stock_eod WHERE symbol IN ({syms}) AND date >= ? AND date <= ?", [since, D])


def traded_twin_failures(patch=None):
    """On a live day (today = D + 1, no entry bars), the dedup prefers a twin that traded in TRADED_DAYS over an
    untraded twin, for both deleveraging and a twin_key=True July topic (fcf-conversion); drops the security when
    neither twin traded; and enforces buyable > traded > ordinary > live > home > symbol in both isin_dedup_sql
    variants without fanning out on duplicate traded rows or changing the default SQL."""
    out = []
    scr, bt = screen_module(DELEV)
    fcf_scr, fcf_bt = screen_module(FCF)

    # 1. End-to-end deleveraging on NYSE on live day D (today = D + 1): AAA untraded (plus boundary/zero bars),
    # BBB traded -> BBB listed.
    src_one = delev_source()
    _untrade(src_one, ["AAA"])
    src_one.executemany(
        "INSERT INTO stock_eod (symbol, date, dateEpoch, adjClose, volume, close) VALUES (?, ?, ?, ?, ?, ?)",
        [("AAA", D - timedelta(days=screens.TRADED_DAYS), cf.ep(D - timedelta(days=screens.TRADED_DAYS)),
          50.0, 1e6, 50.0),
         ("AAA", D - timedelta(days=1), cf.ep(D - timedelta(days=1)), 50.0, 0.0, 50.0),
         ("AAA", D, cf.ep(D), 0.0, 1e6, 0.0)])
    # 2. Neither twin traded -> security dropped completely.
    src_none = delev_source()
    _untrade(src_none, ["AAA", "BBB"])
    # 3. July twin_key=True topic (fcf-conversion) on live day D (today = D + 1): AAA untraded, BBB traded -> BBB.
    src_fcf = july_source(FCF)
    _untrade(src_fcf, ["AAA"])
    # 3b. Finalized historical day (today = D + 30, entry window closed): both EEE and FFF have valid entry bars,
    # only EEE traded in [D - 13, D]. The dedup stays on historical rules (keeping FFF), then traded drops FFF
    # rather than substituting EEE.
    src_hist = delev_source()
    _untrade(src_hist, ["FFF"])

    # 4. Direct unit check of isin_dedup_sql (twin_key=False and twin_key=True) and nvdr_twins_sql priority order.
    con = duckdb.connect()
    con.execute("CREATE TABLE isin_map(symbol VARCHAR, isin VARCHAR, isActivelyTrading BOOLEAN, home_ccy BOOLEAN,"
                " sec_key VARCHAR, nvdr BOOLEAN, class_twin BOOLEAN)")
    pairs = [
        # (symbol, isin, live, home, sec_key, nvdr, class_twin)
        # Entry-bar beats traded (even when the entry-buyable line didn't trade recently)
        ("ENT_UN", "ISIN_ENT", True, True, None, None, None),
        ("NOE_TR", "ISIN_ENT", True, True, None, None, None),
        # Live day (no entry bar): traded beats alphabetical
        ("AAA_UN", "ISIN_ALP", True, True, None, None, None),
        ("ZZZ_TR", "ISIN_ALP", True, True, None, None, None),
        # Live day: traded beats isActivelyTrading
        ("DEAD_TR", "ISIN_LIV", False, True, None, None, None),
        ("LIVE_UN", "ISIN_LIV", True, True, None, None, None),
        # Live day: traded beats home_ccy
        ("FX_TR", "ISIN_CCY", True, False, None, None, None),
        ("HOME_UN", "ISIN_CCY", True, True, None, None, None),
        # Live day (twin_key=True): traded beats ordinary over NVDR and class twin
        ("TWN.BK", "TH0001010001", True, True, None, None, None),
        ("TWN-R.BK", "TH0001010R19", True, True, "TH0001010001", True, None),
        ("CLS3.SA", "BRCLS0ACNOR1", True, True, None, None, None),
        ("CLS4.SA", "BRCLS0ACNPR9", True, True, "BRCLS0ACNOR1", None, True),
        # Live day: both traded -> ordinary / alphabetical tie-breaker preserved
        ("ORD.BK", "TH0002010001", True, True, None, None, None),
        ("ORD-R.BK", "TH0002010R19", True, True, "TH0002010001", True, None),
        ("BOTH_A", "ISIN_BTH", True, True, None, None, None),
        ("BOTH_B", "ISIN_BTH", True, True, None, None, None),
    ]
    con.executemany("INSERT INTO isin_map VALUES (?, ?, ?, ?, ?, ?, ?)", pairs)
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE)")
    con.execute("INSERT INTO prices_cache VALUES ('ENT_UN', ?, 50.0)", [cf.ep(cf.BAR)])
    con.execute("CREATE TABLE cands AS SELECT symbol FROM isin_map")
    traded_syms = ["NOE_TR", "ZZZ_TR", "DEAD_TR", "FX_TR", "TWN-R.BK", "CLS4.SA",
                   "ORD.BK", "ORD-R.BK", "BOTH_A", "BOTH_B", "ZZZ_TR"]   # duplicate ZZZ_TR must not fan out
    con.execute("CREATE TABLE traded_symbols AS SELECT UNNEST(?::VARCHAR[]) AS symbol", [traded_syms])

    with patch(scr, bt, screens) if patch else contextlib.nullcontext():
        try:
            with quiet():
                got_one = [t[0] for t in scr.screen(tdc.FakeClient(src_one), ["NYSE"], D, today=D + timedelta(days=1))]
                got_none = [t[0] for t in scr.screen(tdc.FakeClient(src_none), ["NYSE"], D, today=D + timedelta(days=1))]
                got_fcf = [t[0] for t in fcf_scr.screen(tdc.FakeClient(src_fcf), ["NYSE"], D,
                                                        today=D + timedelta(days=1))]
                got_hist = [t[0] for t in scr.screen(tdc.FakeClient(src_hist), ["NYSE"], D,
                                                     today=D + timedelta(days=30))]
        except Exception as e:
            return [f"error: live traded twin: {type(e).__name__}: {e}"]
        if got_one != LIVE_TWIN_BOOK:
            out.append(f"deleveraging live day (AAA untraded, BBB traded): {got_one}, want {LIVE_TWIN_BOOK}")
        if got_none != LIVE_NEITHER_BOOK:
            out.append(f"deleveraging live day (neither twin traded): {got_none}, want {LIVE_NEITHER_BOOK}")
        if got_fcf != LIVE_FCF_TWIN_BOOK:
            out.append(f"fcf-conversion live day (AAA untraded, BBB traded): {got_fcf}, want {LIVE_FCF_TWIN_BOOK}")
        if got_hist != FINALIZED_NO_FFF_BOOK:
            out.append(f"finalized historical day (FFF untraded, both buyable): {got_hist}, want {FINALIZED_NO_FFF_BOOK}")
        try:
            default_sql = du.isin_dedup_sql("SELECT symbol FROM cands", D, 1, 1.0)
            default_tw_sql = du.isin_dedup_sql("SELECT symbol FROM cands", D, 1, 1.0, twin_key=True)
            if "_tr" in default_sql or "_tr" in default_tw_sql:
                out.append("default isin_dedup_sql carries traded join outside dedup_prefer_traded")
            with du.dedup_prefer_traded("traded_symbols"):
                got_std = [r[0] for r in con.execute(
                    du.isin_dedup_sql("SELECT symbol FROM cands", D, 1, 1.0)).fetchall()]
                got_tw = [r[0] for r in con.execute(
                    du.isin_dedup_sql("SELECT symbol FROM cands", D, 1, 1.0, twin_key=True)).fetchall()]
                raw_tw = con.execute(
                    du._twin_ranked_sql("SELECT symbol FROM cands", D, 1, 1.0)).fetchall()
                nvdr_rows = sorted(con.execute(
                    du.nvdr_twins_sql("SELECT symbol FROM cands", D, 1, 1.0)).fetchall())
        except Exception as e:
            return out + [f"error: isin_dedup_sql traded priority: {type(e).__name__}: {e}"]
        want_std = ["BOTH_A", "CLS3.SA", "CLS4.SA", "DEAD_TR", "ENT_UN", "FX_TR",
                    "ORD-R.BK", "ORD.BK", "TWN-R.BK", "TWN.BK", "ZZZ_TR"]
        want_tw = ["BOTH_A", "CLS4.SA", "DEAD_TR", "ENT_UN", "FX_TR", "ORD.BK", "TWN-R.BK", "ZZZ_TR"]
        if sorted(got_std) != want_std or len(got_std) != len(want_std):
            out.append(f"isin_dedup_sql(twin_key=False) with traded preference: {sorted(got_std)}, want {want_std}")
        if sorted(got_tw) != want_tw or len(got_tw) != len(want_tw):
            out.append(f"isin_dedup_sql(twin_key=True) with traded preference: {sorted(got_tw)}, want {want_tw}")
        if len(raw_tw) != len(pairs):
            out.append(f"_twin_ranked_sql with duplicate traded_symbols fanned out: {len(raw_tw)} rows, want {len(pairs)}")
        want_nvdr = [("ORD.BK", "ORD-R.BK", False), ("TWN-R.BK", "TWN.BK", True)]
        if nvdr_rows != want_nvdr:
            out.append(f"nvdr_twins_sql with traded preference: {nvdr_rows}, want {want_nvdr}")
    return out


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
        # the July topics' annual calendar: one window each side of the day's within 400 days
        **{(t, D, far): [PRIOR_JULY, D, date(2016, 7, 1)] for t in (FCF, AG, DQ)},
        (FCF, date(2015, 9, 15), far): [D, date(2015, 9, 15), date(2016, 7, 1)],
        (AG, D, date(2016, 6, 30)): [PRIOR_JULY, D],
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


def table_failures():
    """A table row with a 40-character company name is as wide as the header: the name is cut to its column."""
    doc = {"leg": "NYSE", "day": D.isoformat(), "provisional": False,
           "picks": [{"rank": 1, "symbol": "LONG", "name": "N" * 40, "market_cap": 5e9, "de_change": -0.5}]}
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        screens._print_table(doc, "Deleveraging", ("de_change",), [])
    lines = out.getvalue().splitlines()
    header, row = next(ln for ln in lines if ln.startswith("Rank")), next(ln for ln in lines if ln.split()[:1] == ["1"])
    return [] if len(row) == len(header) else [f"a 40-character name widens its table row: {row!r}"]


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


def rules_with(**over):
    """A screen-side mutant: the screen's leg_rules with these values, each a callable of the backtest module (so
    each call builds its own objects) or a number."""
    return lambda scr, bt, s: wh.leg_rules_with(bt, lambda b: {k: v(b) if callable(v) else v for k, v in over.items()})


NYSE_D = {("NYSE", D)}     # where the witnesses of every mutant but 52-week-high's sit


def at_nyse(topic):
    return functools.partial(parity_failures, topic, legs=NYSE_D)


def drop_traded_clause(fn_name, std_only=False):
    """Mutant removing the traded-symbol ORDER BY term from data_utils.<fn_name>."""
    term = "CASE WHEN _tr.symbol IS NOT NULL THEN 0 ELSE 1 END,\n                         "

    def patch(scr, bt, s):
        orig = getattr(du, fn_name)

        def wrapped(*a, **k):
            sql = orig(*a, **k)
            if std_only and k.get("twin_key", False):
                return sql
            if du._DEDUP_TRADED_TABLE.get() or k.get("traded_table"):
                if term not in sql:
                    raise AssertionError(f"mutant anchor missing in {fn_name}")
                return sql.replace(term, "")
            return sql

        return setattr_ctx(du, fn_name, wrapped)

    return patch


def drop_traded_distinct(scr, bt, s):
    """Mutant removing DISTINCT from _dedup_traded_clauses's traded_symbols subquery."""
    orig = du._dedup_traded_clauses

    def wrapped(traded_table):
        order, join = orig(traded_table)
        if join:
            if "SELECT DISTINCT symbol FROM " not in join:
                raise AssertionError("mutant anchor missing in _dedup_traded_clauses")
            join = join.replace("SELECT DISTINCT symbol FROM ", "SELECT symbol FROM ")
        return order, join

    return setattr_ctx(du, "_dedup_traded_clauses", wrapped)


def expect_failure(check_fn, needle):
    """Wrap a check so a mutant is caught only when a failure matching `needle` is reported."""
    def wrapped(patch=None):
        got = check_fn(patch)
        return [g for g in got if g.startswith("error:") or needle in g]
    return wrapped


UNCAPPED = rules_with(dc=lambda b: du.DataChecks("uncapped", b.DATA_CHECKS))
UR_V2 = rules_with(ur=lambda b: du.UniverseRules(du.UNIVERSE_RULES_V2))
# name -> (the check it must fail, the patch on the screen side)
MUTANTS = {
    "the screen's fetch over the day's window alone": (functools.partial(parity_failures, WH52),
                                                       lambda scr, bt, s: setattr_ctx(
                                                           s, "window_dates", lambda mod, day, end: [day])),
    "the screen's data checks off": (functools.partial(parity_failures, WH52), UNCAPPED),
    "the screen's floor at 0": (at_nyse(DELEV), rules_with(mktcap_min=0)),
    "the screen's ranking figure dropped": (at_nyse(DELEV), no_figures),
    "the screen's windows not cut before today": (cut_failures, no_cut),
    "the screen keeps a line with no recent trade": (at_nyse(DELEV), lambda scr, bt, s: setattr_ctx(
        s, "traded", lambda client, exchanges, day, verbose=False: {
            r["symbol"] for r in client.query("SELECT DISTINCT symbol FROM profile")})),
    "the screen's dedup ignores recent trades": (
        expect_failure(traded_twin_failures, "deleveraging live day (AAA untraded, BBB traded)"),
        lambda scr, bt, s: setattr_ctx(du, "dedup_prefer_traded", lambda *a, **k: contextlib.nullcontext())),
    "the screen's traded dedup leaks onto finalized historical dates": (
        expect_failure(traded_twin_failures, "finalized historical day"),
        lambda scr, bt, s: setattr_ctx(s, "provisional", lambda *a, **k: True)),
    "isin_dedup_sql drops traded preference (standard)": (
        expect_failure(traded_twin_failures, "isin_dedup_sql(twin_key=False)"),
        drop_traded_clause("isin_dedup_sql", std_only=True)),
    "isin_dedup_sql drops traded preference (twin_key)": (
        expect_failure(traded_twin_failures, "isin_dedup_sql(twin_key=True)"),
        drop_traded_clause("_twin_ranked_sql")),
    "traded_symbols join fans out on duplicates": (
        expect_failure(traded_twin_failures, "fanned out"),
        drop_traded_distinct),
    "fcf-conversion's floor at 0": (at_nyse(FCF), rules_with(mktcap_min=0)),
    "fcf-conversion's universe rules at ur-2": (at_nyse(FCF), UR_V2),
    "fcf-conversion's sector switch on": (at_nyse(FCF), rules_with(sectors=lambda b: b.SectorExclusion("Industrials"))),
    "fcf-conversion's data checks off": (at_nyse(FCF), UNCAPPED),
    "fcf-conversion's data checks at dc-1": (functools.partial(rules_failures, FCF), rules_with(
        dc=lambda b: du.DataChecks("on", du.DATA_CHECKS_V1))),
    "asset-growth's floor at the default one": (at_nyse(AG), rules_with(mktcap_min=NYSE_FLOOR)),
    "asset-growth's universe rules at ur-3": (at_nyse(AG), rules_with(
        ur=lambda b: du.UniverseRules(du.UNIVERSE_RULES_V3))),
    "asset-growth's data checks off": (at_nyse(AG), UNCAPPED),
    "asset-growth's ranking figure dropped": (at_nyse(AG), no_figures),
    "defensive-quality's floor at 0": (at_nyse(DQ), rules_with(mktcap_min=0)),
    "defensive-quality's data checks off": (at_nyse(DQ), UNCAPPED),
    "defensive-quality's universe rules at ur-2": (functools.partial(rules_failures, DQ), UR_V2),
}


def main():
    checks = [("window_dates", window_failures), ("screen_day", day_failures), ("the cut", cut_failures),
              ("screens.traded", traded_failures), ("live traded twins", traded_twin_failures),
              ("the table", table_failures)]
    checks += [(t, functools.partial(parity_failures, t)) for t in CASES]
    checks += [(f"{t}'s rules", functools.partial(rules_failures, t)) for t in CASES]
    checks += [(f"{t} --global", functools.partial(global_failures, t)) for t in CASES]
    checks += [("main", main_failures)]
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
    print(f"test_screen_parity: PASS ({len(CASES)} topics, {sum(len(c['books']) for c in CASES.values())} leg-days, "
          f"{len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
