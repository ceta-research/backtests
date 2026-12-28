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

cyclical-timing has a signal as well as picks: its backtest's select(con, day, floor, offset_days, dc) gives both,
and run_backtest and the screen (screens.run_day's signal) both call it. Its fixture (cyc_source) is july_source's
NYSE lines, CAPL and shrinkers (Energy lines whose revenue fell, ROE 0.02: counted, never picked) on NYSE and XETRA,
with no CAP_DIV: check M finds CAPM's and CAPL's divisor (10) from their bars, so CAPM's 8B FY cap is 0.8B, under
the floor, and out of both the signal and the picks, and CAPL's 20B is 2B. On D NYSE's signal is 13 of 26 securities,
at the 50% threshold (SHR13's filing goes public on D itself). XETRA's is 6 of 17, off, though six lines
would be picked; LSE's is on with 7 picks, too few to invest. run_single on each leg must call select once a grid
date, the signal inside it on the same connection, day, floor and checks, the picks only when it's on, and leg_rules
once; the signal, its rows and check M's events for CAPM must be the hand ones, and run_day's picks and signal
must equal select's. On a control with one line per security, run_backtest's rows match the code before select (OLD_CYC)
and between them reach the four branches (off, too few picked, too few buyable, invested); with select faked to
report the signal off everywhere, every row is that cash row. The old screen's witnesses (cyc_rules_source) give
the backtest's rules: CAPLOW (FY cap under the floor) and CAPEQ (on it) out, ROE 5% in, BOOM picked but past the
signal's 10x, and 31 picks cut to 30. main() prints each leg's signal in the table, on --csv's stderr and in the
JSON; a leg with the signal off prints the signal line and no rows. Its --global legs are the list its main() held.

graham-net-net and graham-number have no run_single: their oracle is main() with --exchange <leg> --exit-method drop
on graham_source (campaign_fixture's lines with the Graham figure at 100 and BUMPS' raised on FY2014, every line also
trading on each compared day and the day before, USDEUR on those days), the topic's ccy_excluded recorded too. Books
run by price / figure: AAA (0.75) first, then on the newer day BUMPS' lines and EURR (NYSE, reports EUR: 0.45), the
rest at 0.5 and EDGI at 0.999; EDGO at 1.0, CHFR (no fresh FX) and UFLR (under both floors) stay out; LSE's pence
lines take their figure x100; OSL's 31 slots are cut to 30. graham-number's 2015-01-01 can't see FY2014 (its
period end, fy_shifted to 30 Nov, is 32 days back: unreadable at 45 days and under the lag rule), so no bump shows there.
graham-net-net's screen applies sr-1 on top (screens.non_ordinary): its US legs' six
odd GNET lines and OSL's fund S05.OL leave, with no line taking their place, and COG, whose line ends 2021-10-01,
stays in 2015; graham-number's lists its odd line GNET-WT. Both main()s' results are those of GRAHAM_MAIN's code on
priced_source, a Graham screen on a closed day before today lists nothing and asks sr-1 nothing, CUTX, priced only
on today's bar, isn't listed, an off-grid day's screen is the backtest's fetch and selector run on it, each
GLOBAL_LEGS is its run_all_exchanges.py list on GRAHAM_MAIN (read by ast) and run_all reads it without running at
import, and the backtest's own --global stays one pooled run at the global default floor.

fcf-yield, fcf-compounders, revenue-accel and pe-mean-revert (LISTED), on july_source with lines just inside and just
outside each filter (EDGES): XETRA keeps home lines and LSE pence lines, as above; on SAO PETR3.SA and PETR4.SA, two
share classes with an ISIN each, both stay as in the backtest, while PETR3F.SA, the first one's other board, doesn't;
OSL's 31 ties are cut to 30. LATE has a worse filing whose year ended 31 days before the day, not public yet, so it
stays. STALE is in the backtest's NYSE book and not in the screen. pe-mean-revert's medians are its dear peers' 30.
fcf-yield has no run_single, so main() is its oracle, as for the Graham topics. On OFF_MAY, off every grid, the screen
is the backtest's fetch and selector run on that day.

cash-conversion and dogs-of-dow are LISTED topics too. cash-conversion's run buys four books from one dict, and the
screen lists the first, Low CCC (under 30 days: C30, on 30 itself, is out), shortest cycle first and uncut (OSL's 31),
with the cycle, its change on the year before (none for NEWC, which has no year before) and whether it fell (not when
flat). dogs-of-dow's screen lists the ten highest yields: in the US of the Dow's members (UNDX the eleventh, NONM no
member), elsewhere of the 30 largest lines, sized on the entry bar. A live day has no entry bar, so while the entry
window is open a line stands on its last traded bar of the 14 days to the day (standin_failures: a bar 13 days back
counts and one 14 days back doesn't, an exchange rate seven days older than the bar counts and one eight days older
doesn't, a bar with no volume or no adjusted close is passed over, a real entry bar wins even when it is too cheap to
buy or looks like a bad print beside the days before, the twin at 50 beats the one at 0.75, and once the window is
over, a day sooner with --no-next-day, only an entry bar counts). Its US leg ranks the whole Dow whichever exchange it
names, and shows no cap for a member with none filed (dow_failures). GLOBAL_LEGS is run_all_exchanges.py's list, and
run_all writes the results it wrote before (dogs_runall_failures). For every LISTED topic, an FY table the API sends as
no bytes gives the picks of an empty one (no_filings_failures).

dividend-growth and rising-yield (WINDOW), July topics on the run window with data checks, on july_source: their books
also test the listing rule, Brazil's one line a company, the streak's fifth rise and STALE. Their results are those of
the code before their screens moved, and rising-yield's hand list is keyed by the leg's exchanges whichever flag names
the leg, in the run (hand_run_failures) and in the screen, which prints a stale entry (hand_screen_failures).

For every topic, the backtest's run hands its fetch and each screen_stocks call the floor and objects its one
leg_rules call gave, and the screen's fetch and selector get equal ones (rules_failures). Both main()s' --global read the one
GLOBAL_LEGS, and each July topic's is the list its main() held (global_failures). main --csv's rows carry the
backtest's ranks and caps, the company names and the hand figures.

screens.py: window_dates (the calendar's dates, from BACKTEST_START to the end date, whose [d, d + 11] window reaches
within 400 days of a window the screen reads: the day's, or for 52-week-high one in its 390-day lookback, so on
2015-07-01 back to 2013-07-01 (400 days before 2014-07-01, the first window in the lookback) and forward to
2016-07-01; deleveraging, which reads no prices before the day, back to
2014-07-01, which counts for 2015-08-15, 410 days later; on 2000-04-01 nothing before 2000-01-01; with 2015-12-31 as
the end, nothing after it; for the July topics' annual calendar on 2015-07-01, the Julys of 2014, 2015 and 2016, on
2015-09-15 that day between the Julys of 2015 and 2016, and with 2016-06-30 as the end, no 2016 July), screen_day
(the leg's latest good day before today: a Friday on the Sunday after; a leg with no line in profile left out and
named on stderr; one whose lines trade on its last day alone, or with no benchmark bar, refused), traded (a bar on the day or 13 days before it
counts; 14 days before, with no volume, with no positive adjClose, or after the day doesn't), the traded rule in the
table and on a CSV run's stderr, a table row as wide as its header whatever its company name's length,
run_day's end (a screen on D the day before today reads no bar from today: BBB's entry bar on D + 1 is today's, so the
twin goes to AAA, alphabetical; a screen on today itself is refused; the typed topics on a Sunday the day
before today, whose price window the API sends as no bytes, give the picks of an empty price table), main(): a table, --csv (with its day on
stderr), --json and --output, a leg with no picks printing "No qualifying stocks found.", the fetch's progress on
stderr only, --global running the topic's GLOBAL_LEGS one leg each (JSON, one table per leg, and CSV with a leading
leg column on one screen_day for every leg), a run without --date taking screen_day's day for the leg and marking the
picks provisional, a --date whose entry window isn't over marked provisional (D with today D + 5 and D + 11, its
window's last day not yet read; not with today D + 12), each --global table listing its own leg's picks, the
--global CSV's records equal to the --global JSON's in leg order, --no-next-day reaching screen_stocks as
offset_days 0, and --date today, --frequency, --risk-free-rate and --no-costs refused.

Each screen-side mutant (the screen's fetch over the day's window alone, its data checks off, its floor at 0, its
ranking figure dropped, its windows not cut before today, its traded test off, screen_day leaving out a thinly
traded leg, an empty price window's placeholder kept; for the July topics a floor, universe
rules or data checks other than the backtest's, the sector switch on, the ranking figure dropped; for cyclical-timing
the floor at 0, the data checks off, screen_stocks in place of select, the signal not handed back or not in the
documents; for the Graham topics the floor at 0, the figure or its order dropped, the FX table emptied, the fetch
over the grid alone, the cut removed, a GLOBAL_LEGS leg renamed, sr-1 off on graham-net-net or on for
graham-number, sr-1's line ends on UTC today, the cut refilled after sr-1, graham-number's FY rows read on the period end, sr-1 queried
with no picks) and each of cyclical-timing's backtest mutants (the threshold strict, no listing rule, the signal's or the
picks' floor on the raw cap, the signal read a day early, select picking with the signal off, run_backtest on its own
gate) must fail a check on a wrong value, not an error.

Usage:
    python scripts/test_screen_parity.py [repo root]
"""
import argparse
import ast
import contextlib
import csv
import functools
import importlib.util
import inspect
import io
import itertools
import json
import os
import subprocess
import sys
import tempfile
import types
from datetime import date, timedelta

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import campaign_fixture as cf  # noqa: E402
import data_utils as du  # noqa: E402
import screens  # noqa: E402
import test_52wh_selection as wh  # noqa: E402  (bound, screen_main, listed, leg_rules_with, values)
import test_data_checks as tdc  # noqa: E402  (FakeClient, cap_insert)
from lag_fixture import readable_after  # noqa: E402
from cli_utils import EXCHANGE_PRESETS, get_mktcap_threshold  # noqa: E402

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


def add_bars(src, syms, bars):
    """Each of syms trades on each (day, px) of bars at close px, where it has no bar that day."""
    days, pxs = zip(*bars)
    src.execute("INSERT INTO stock_eod (symbol, date, dateEpoch, adjClose, volume, close)"
                " SELECT s.symbol, b.day, b.epoch, b.px, 1e6, b.px"
                " FROM (SELECT UNNEST(?::VARCHAR[]) AS symbol) s,"
                " (SELECT UNNEST(?::DATE[]) AS day, UNNEST(?::BIGINT[]) AS epoch, UNNEST(?::DOUBLE[]) AS px) b"
                " WHERE NOT EXISTS (SELECT 1 FROM stock_eod o WHERE o.symbol = s.symbol AND o.date = b.day)",
                [sorted(set(syms)), list(days), [cf.ep(d) for d in days], list(pxs)])


def delev_source():
    """campaign_fixture's warehouse for deleveraging, its FY rows fy_shifted (its 2015-04-01 book needs FY2014)."""
    src = cf.source_db()
    add_line(src, "FLOR", "NYSE", "US", "US00FLOR0001", "USD", 1.2 * NYSE_FLOOR)
    add_line(src, "UNDR", "NYSE", "US", "US00UNDR0001", "USD", 0.8 * NYSE_FLOOR)
    trade_before(src, PRE_BARS)
    add_line(src, STALE, "NYSE", "US", None, "USD", 5e9, days=(date(2013, 1, 2),), live=False)
    cf.rule_columns(src)
    name_lines(src)
    cf.rows_checks(src)
    return fy_shifted(src)


WH_TRADED = (D - timedelta(days=430), date(2016, 7, 15))   # every weekday in it, for the NYSE leg's lines
WH_SPIKE = date(2015, 4, 6)                                  # inside the 2015-04-01 window and D's lookback


def wh52_source():
    """The NYSE leg's lines trade every weekday at a close 0.1% over the day before (each bar a new high), adjClose
    and high equal to it; AAA from 0.50, under the entry floor through D + 11. HOME's WH_SPIKE bar: no volume, its
    high ten times its close."""
    src = cf.source_db()
    cf.rule_columns(src, version=4)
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
JULY_PRE = (PRIOR_JULY - timedelta(days=1), D - timedelta(days=1))


def bump(src, table, col, step):
    """BUMPS' lines' newest `table` filing, on every leg: `col` up by `step` a step."""
    for root, steps in BUMPS.items():
        src.execute(f"UPDATE {table} SET {col} = {col} + ? WHERE (symbol = ? OR symbol LIKE ?) AND date = ?",
                    [step * steps, root, f"{root}.%", cf.FYS[-1]])


FY_SHIFT = 31     # days: a 30 Nov period end, which the 45-day cut and the lag rule read on the same grid dates


def fy_shifted(src):
    """src with every FY row's period end FY_SHIFT days earlier: on a quarter-start grid date the 45-day cut and
    the filing rule (105 days on NYSE, 60 to 120 elsewhere) then read the same rows, so the old code's book is the new one's."""
    for table in cf.FY_TABLES:
        src.execute(f"UPDATE {table} SET date = date - INTERVAL {FY_SHIFT} DAY,"
                    f" dateEpoch = dateEpoch - {FY_SHIFT * 86400}")
    return src


def july_source(topic):
    """campaign_fixture's warehouse for a July topic: JULY_LINES on NYSE; every line also trading the day before D
    and PRIOR_JULY; BBB's NYSE entry bar on D + 1 with no volume, which check T moves; NULLY with no dividend yield;
    BUMPS' lines ranking first on D (free cash flow 10 higher, total assets 10 lower and the dividend yield 1% higher
    a step); then the topic's rows (TOPIC_ROWS', else campaign_fixture's; XCCY's cash-flow rows in dollars for
    defensive-quality, whose yield rule then finds its euro quote's yield disagree with its dividends paid), company
    names and check M's tables; for a TYPED topic, its FY rows fy_shifted."""
    src = cf.source_db()
    for sym, cap, ccy, live in JULY_LINES:
        add_line(src, sym, "NYSE", "US", f"US00{sym:0<5}01", ccy, cap, live=live)
    trade_before(src, JULY_PRE)
    src.execute("UPDATE stock_eod SET volume = 0 WHERE symbol = 'BBB' AND date = ?", [cf.BAR])
    src.execute("UPDATE financial_ratios SET dividendYield = NULL WHERE symbol = 'NULLY'")
    for table, col, step in (("cash_flow_statement", "freeCashFlow", 10.0), ("balance_sheet", "totalAssets", -10.0),
                             ("financial_ratios", "dividendYield", 0.01)):
        bump(src, table, col, step)
    (TOPIC_ROWS.get(topic) or cf.WAVE3_ROWS[topic])(src)
    if topic == DQ:
        src.execute("UPDATE cash_flow_statement SET reportedCurrency = 'USD' WHERE symbol = 'XCCY'")
    name_lines(src)
    cf.rows_checks(src)
    return fy_shifted(src) if topic in TYPED else src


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


# The four topics with no data checks, on july_source with their own rows below.
DS, LD, PS, DCF = "dividend-sustainability", "low-debt", "price-to-sales", "dcf-discount"
DCF_DAY = EARLIER               # dcf-discount's April grid date
DCF_YIELDS = {"NOI2": 0.50, "NOI1": 0.45, "HOME": 0.40}     # on the newest filing; every other line 0.30
DS_YIELDS = {"Y200": 0.02, "Y201": 0.0201, cf.SLOT_NAMES[0]: 0.025, cf.SLOT_NAMES[1]: 0.0201}


def more_lines(src, *syms):
    """NYSE lines passing every topic's screen, as JULY_LINES' do, at 5B, trading on the bars july_source's lines
    trade on; and ATFL, the same at NYSE_FLOOR itself (in where the floor admits equality: dcf-discount)."""
    for sym in syms + ("ATFL",):
        add_line(src, sym, "NYSE", "US", f"US00{sym:0<5}01", "USD", NYSE_FLOOR if sym == "ATFL" else 5e9,
                 days=(cf.BAR, date(2016, 7, 5), *JULY_PRE))


def funds(src, *syms):
    """profile's isFund and isEtf, FALSE but on syms, a fund each."""
    for col in ("isFund", "isEtf"):
        src.execute(f"ALTER TABLE profile ADD COLUMN IF NOT EXISTS {col} BOOLEAN DEFAULT FALSE")
    src.execute(f"UPDATE profile SET isFund = TRUE WHERE symbol IN ({du._sql_list(syms)})")


def rows_ds(src):
    """dividend-sustainability's boundary lines. SC7: payout 0.6, D/E 1.0 and ROE 0.10 on every filing, a point off
    each part: a score of 7 on D (in) and 6 on PRIOR_JULY, whose F-score part is 1 (out). SC6: SC7 with free cash flow
    1.5 times its dividends, 6 on D (out). NOF: no income rows before its newest, so no F-score, counted 0: 8 (in on
    both days). DS_YIELDS' lines at those yields on every filing: Y200 at YIELD_MIN, 2.00% (out), Y201 at 2.01% (in);
    OSL's S00 (and its twin) and S01 raised over it, so 31 lines qualify there and the top-30 cut takes S01."""
    more_lines(src, "SC7", "SC6", "NOF", "Y200", "Y201")
    for sym, y in DS_YIELDS.items():
        src.execute("UPDATE financial_ratios SET dividendYield = ? WHERE symbol = ? OR symbol = ?",
                    [y, sym, sym.replace(".OL", "B.OL")])
    src.execute("UPDATE financial_ratios SET dividendPayoutRatio = 0.6, debtToEquityRatio = 1.0"
                " WHERE symbol IN ('SC7', 'SC6')")
    src.execute("UPDATE key_metrics SET returnOnEquity = 0.10 WHERE symbol IN ('SC7', 'SC6')")
    src.execute("UPDATE cash_flow_statement SET freeCashFlow = 75.0 WHERE symbol = 'SC6'")
    src.execute("DELETE FROM income_statement WHERE symbol = 'NOF' AND date < ?", [cf.FYS[-1]])


def rows_ld(src):
    """low-debt's boundary lines, each changed on its newest filing only: DEIN at a D/E of 0.499 (in), DEOUT at 0.5
    (out); FS7 with long-term debt 105 (its share of assets as the year before's) and current assets as the year
    before's, so F5 and F6 lost: an F-score of 7 (in); FS6, FS7 with gross profit back to 300 as well, F9 lost: 6
    (out). Every other line scores 9 on D and 5 on PRIOR_JULY (only the newest year improves)."""
    more_lines(src, "DEIN", "DEOUT", "FS7", "FS6")
    for sym, de in (("DEIN", 0.499), ("DEOUT", 0.5)):
        src.execute("UPDATE financial_ratios SET debtToEquityRatio = ? WHERE symbol = ? AND date = ?",
                    [de, sym, cf.FYS[-1]])
    src.execute("UPDATE balance_sheet SET longTermDebt = 105.0, totalCurrentAssets = 400.0"
                " WHERE symbol IN ('FS7', 'FS6') AND date = ?", [cf.FYS[-1]])
    src.execute("UPDATE income_statement SET grossProfit = 300.0 WHERE symbol = 'FS6' AND date = ?", [cf.FYS[-1]])


def rows_ps(src):
    """price-to-sales' lines: BUMPS' lines' P/S 0.1 lower a step on their newest filing (0.5 elsewhere); PSIN at 0.99
    (in), PSOUT at 1.0 (out); FUND a fund (in: the fund switch is off, as is the domicile switch, which keeps FRGN).
    test_ps_latest_filing.py holds the newest-filing-first rule."""
    more_lines(src, "PSIN", "PSOUT", "FUND")
    bump(src, "financial_ratios", "priceToSalesRatio", -0.1)
    for sym, ps in (("PSIN", 0.99), ("PSOUT", 1.0)):
        src.execute("UPDATE financial_ratios SET priceToSalesRatio = ? WHERE symbol = ?", [ps, sym])
    funds(src, "FUND")


def rows_dcf(src):
    """dcf-discount's lines: free cash flow yields 0.30 on the newest filing (campaign_fixture's rows_dcf), BUMPS'
    lines DCF_YIELDS' (NOI2 at FCF_YIELD_MAX, in); YMAX 1e-9 over FCF_YIELD_MAX (out), YMIN at FCF_YIELD_MIN (in),
    YLOW 1e-9 under it (out); FUND a fund (out). Every line also trades the day before DCF_DAY."""
    more_lines(src, "YMAX", "YMIN", "YLOW", "FUND")
    cf.rows_dcf(src, latest=0.30)
    low = load(DCF).FCF_YIELD_MIN
    yields = {**DCF_YIELDS, "YMAX": 0.5 + 1e-9, "YMIN": low, "YLOW": low - 1e-9}
    for root, y in yields.items():
        src.execute("UPDATE cash_flow_statement AS c SET freeCashFlow = k.marketCap * ? FROM key_metrics AS k"
                    " WHERE k.symbol = c.symbol AND k.date = c.date AND c.date = ? AND (c.symbol = ? OR c.symbol LIKE ?)",
                    [y, cf.FYS[-1], root, f"{root}.%"])
    funds(src, "FUND")
    trade_before(src, (DCF_DAY - timedelta(days=1),))


# Six more typed-year topics, on july_source with their own rows below; revenue-accel's and cash-conversion's grid
# date is in April, pe-mean-revert's and dogs-of-dow's in January.
FY, FC, RA, PE = "fcf-yield", "fcf-compounders", "revenue-accel", "pe-mean-revert"
CC, DOGS = "cash-conversion", "dogs-of-dow"
LISTED = (FY, FC, RA, PE, CC, DOGS)     # the topics whose books also test the listing rule and Brazil's class twins
APRILS, JANUARIES = (EARLIER, date(2014, 4, 1)), (date(2016, 1, 1), date(2015, 1, 1))
LISTED_DAYS = {FY: (D, PRIOR_JULY), FC: (D, PRIOR_JULY), RA: APRILS, PE: JANUARIES,
               CC: APRILS, DOGS: JANUARIES}                   # each one's newer and older compared grid dates
OFF_MAY = date(2015, 5, 10)     # on none of their grids; every line trades before it and in its own entry window
OFF_BARS = (date(2015, 5, 5), date(2015, 5, 12))
SAO_LINES = (("PETR3.SA", "BRPETRACNOR9"), ("PETR3F.SA", "BRPETRACNOR9"),    # one share on two boards: one security
             ("PETR4.SA", "BRPETRACNPR6"), ("VALE3.SA", "BRVALEACNOR0"))     # PETR4, another class, its own ISIN
SAO_BOOK = ["PETR3.SA", "PETR4.SA", "VALE3.SA"]
# Each topic's boundary lines on NYSE: symbol -> (table, column, its value on every filing). The lines named
# *OUT, and DENEG, sit on one filter or just outside it, the rest just inside, every other figure passing.
KM, FR = "key_metrics", "financial_ratios"
EDGES = {
    FY: {"YHIN": (KM, "freeCashFlowYield", 0.499), "YLIN": (KM, "freeCashFlowYield", 0.0801),
         "ROEIN": (KM, "returnOnEquity", 0.101), "ICIN": (FR, "interestCoverageRatio", 3.01),
         "OMIN": (FR, "operatingProfitMargin", 0.101),
         "YHOUT": (KM, "freeCashFlowYield", 0.50), "YLOUT": (KM, "freeCashFlowYield", 0.08),
         "ROEOUT": (KM, "returnOnEquity", 0.10), "ICOUT": (FR, "interestCoverageRatio", 3.0),
         "OMOUT": (FR, "operatingProfitMargin", 0.10)},
    FC: {"RCIN": (KM, "returnOnInvestedCapital", 0.151), "OMIN": (FR, "operatingProfitMargin", 0.151),
         "RCOUT": (KM, "returnOnInvestedCapital", 0.15), "OMOUT": (FR, "operatingProfitMargin", 0.15)},
    RA: {"ROEIN": (KM, "returnOnEquity", 0.101), "DEIN": (FR, "debtToEquityRatio", 1.49),
         "DEZERO": (FR, "debtToEquityRatio", 0.0),
         "ROEOUT": (KM, "returnOnEquity", 0.10), "DEOUT": (FR, "debtToEquityRatio", 1.5),
         "DENEG": (FR, "debtToEquityRatio", -0.1)},
    PE: {"BDIN": (FR, "priceToEarningsRatio", 17.9), "PEIN": (FR, "priceToEarningsRatio", 3.0),
         "ROEIN": (KM, "returnOnEquity", 0.081), "DEIN": (FR, "debtToEquityRatio", 1.99),
         "DENULL": (FR, "debtToEquityRatio", None),
         "BDOUT": (FR, "priceToEarningsRatio", 18.0), "PEOUT": (FR, "priceToEarningsRatio", 2.99),
         "ROEOUT": (KM, "returnOnEquity", 0.08), "DEOUT": (FR, "debtToEquityRatio", 2.0),
         "DENEG": (FR, "debtToEquityRatio", -0.1)},
    # Low is under 30 days, Mid 30 to 90: C30 and C90 are Mid, C91 High
    CC: {"C29": (KM, "cashConversionCycle", 29.9), "NEGC": (KM, "cashConversionCycle", -15.0),
         "C30": (KM, "cashConversionCycle", 30.0), "C90": (KM, "cashConversionCycle", 90.0),
         "C91": (KM, "cashConversionCycle", 90.1)},
    # the Dow's tenth and eleventh lines, and NONM, no member, at the highest yield
    DOGS: {"TENX": (FR, "dividendPayoutRatio", 0.3), "UNDX": (FR, "dividendPayoutRatio", 0.3),
           "NONM": (FR, "dividendYield", 0.20)},
}
# fcf-compounders' free cash flow, a value per filing (every other line grows each year, 100 to 150): four growth
# years in, three out, and a zero or a negative year out though four pairs grow.
FCF_PATHS = {"G4": (100, 110, 110, 130, 140, 150), "G3": (100, 110, 110, 130, 130, 150),
             "ZERO": (0, 110, 120, 130, 140, 150), "NEGNEW": (100, 110, 120, 130, 140, -5)}
# revenue-accel's last three revenues: growth 5.1% in, 5% itself out, and growth slowing from 20% to 10% out.
REVENUES = {"G5IN": (990, 1000, 1051), "G5OUT": (990, 1000, 1050), "SLOW": (1000, 1200, 1320)}


def rows_cc(src):
    """cash-conversion's other lines: every cycle 20 days on every filing but EDGES', RISE's 25 on its newest one, NEWC
    with no filing before its newest (22 days), and FINX, a financial."""
    more_lines(src, "RISE", "NEWC", "FINX")
    src.execute("UPDATE key_metrics SET cashConversionCycle = 20.0 WHERE cashConversionCycle IS NOT NULL")
    src.execute("UPDATE key_metrics SET cashConversionCycle = 25.0 WHERE symbol = 'RISE' AND date = ?", [cf.FYS[-1]])
    src.execute("DELETE FROM key_metrics WHERE symbol = 'NEWC' AND date < ?", [cf.FYS[-1]])
    src.execute("UPDATE key_metrics SET cashConversionCycle = 22.0 WHERE symbol = 'NEWC'")
    src.execute("UPDATE profile SET sector = 'Financial Services' WHERE symbol = 'FINX'")


XETRA_FLOOR = get_mktcap_threshold(["XETRA"])


def rows_dogs(src):
    """dogs-of-dow's other rows: TENX, UNDX and LATE in the Dow beside campaign_fixture's lines; on XETRA ATFL.DE at
    the floor (in) and UNDR.DE under it (out); no DEAR lines, which would take blue-chip slots; LATE's extra ratios
    filing pays nothing; and each line's entry bar three days after each compared day, which the size reads."""
    src.execute("INSERT INTO dowjones_constituent VALUES ('TENX'), ('UNDX'), ('LATE'), (?)", [STALE])
    for sym, cap in (("ATFL", XETRA_FLOOR), ("UNDR", 0.8 * XETRA_FLOOR)):
        add_line(src, f"{sym}.DE", "XETRA", "DE", f"DE00{sym}0001", "EUR", cap)
    src.execute("DELETE FROM profile WHERE symbol LIKE 'DEAR%'")
    day = LISTED_DAYS[DOGS][0]
    src.execute("INSERT INTO financial_ratios (symbol, period, date, dateEpoch, dividendYield)"
                " VALUES ('LATE', 'FY', ?, ?, 0)", [day, cf.ep(day)])
    trade_before(src, tuple(d + timedelta(days=3) for d in LISTED_DAYS[DOGS]))


def sao_and_stale(src):
    """SAO_LINES on SAO, and STALE, which last traded in 2013."""
    for sym, isin in SAO_LINES:
        add_line(src, sym, "SAO", "BR", isin, "BRL", 5e9, days=(cf.BAR, date(2016, 7, 5), *JULY_PRE))
    add_line(src, STALE, "NYSE", "US", None, "USD", 5e9, days=(date(2013, 1, 2),), live=False)


def rows_listed(topic, src):
    """A LISTED topic's rows: EDGES' lines (and FCF_PATHS', REVENUES', rows_cc's or rows_dogs'), FUND, a fund the
    switches keep, and LATE, whose extra key_metrics filing (ROE and ROIC 0, a 60-day cycle) ended FY_SHIFT days before
    the newer compared day: not public yet, it takes LATE out only when read too early. SAO_LINES on SAO. BUMPS' lines
    rank first on the newer day. For pe-mean-revert, dear peers over each floor hold every sector's median P/E at 30.
    Every line also trades the day before each compared day and around OFF_MAY; STALE last traded in 2013, so only the
    backtest's book holds it."""
    days = LISTED_DAYS[topic]
    more_lines(src, *EDGES[topic], *(FCF_PATHS if topic == FC else REVENUES if topic == RA else ()), "FUND", "LATE")
    sao_and_stale(src)
    if topic in (CC, DOGS):
        (rows_cc if topic == CC else rows_dogs)(src)
    for sym, (table, col, value) in EDGES[topic].items():
        src.execute(f"UPDATE {table} SET {col} = ? WHERE symbol = ?", [value, sym])
    if topic == FC:
        for sym, path in FCF_PATHS.items():
            for fy, value in zip(cf.FYS, path):
                src.execute("UPDATE cash_flow_statement SET freeCashFlow = ? WHERE symbol = ? AND date = ?",
                            [value, sym, fy])
        # a seventh filing, negative: the screen reads six
        src.execute("INSERT INTO cash_flow_statement (symbol, period, date, dateEpoch, freeCashFlow)"
                    " VALUES ('OMIN', 'FY', ?, ?, -1)", [date(2008, 12, 31), cf.ep(date(2008, 12, 31))])
    if topic == RA:
        for sym, path in REVENUES.items():
            for fy, value in zip(cf.FYS[-3:], path):
                src.execute("UPDATE income_statement SET revenue = ? WHERE symbol = ? AND date = ?", [value, sym, fy])
    if topic == PE:
        src.execute("UPDATE key_metrics SET marketCap = 1e10 WHERE symbol LIKE 'DEAR%'")
        for ex, sfx, country, ccy, ids in (("NYSE", "", "US", "USD", range(20, 60)),
                                           (cf.SLOT_LEG, ".OL", "NO", "NOK", range(40)),
                                           ("SAO", ".SA", "BR", "BRL", range(10))):
            cf.dear_lines(src, ex, sfx, country, ccy, "Industrials", ids, cap=1e10)
    # july_source's own bump on the dividend yield is dogs-of-dow's
    for table, col, step in {FY: [(KM, "freeCashFlowYield", 0.01)], FC: [(KM, "returnOnInvestedCapital", 0.01)],
                             RA: [("income_statement", "revenue", 10.0)], PE: [(FR, "priceToEarningsRatio", -0.5)],
                             CC: [(KM, "cashConversionCycle", -2.0)], DOGS: []}[topic]:
        bump(src, table, col, step)
    # fy_shifted moves the row to FY_SHIFT days before the day
    src.execute("INSERT INTO key_metrics (symbol, period, date, dateEpoch, returnOnEquity, returnOnInvestedCapital,"
                " freeCashFlowYield, cashConversionCycle, marketCap) VALUES ('LATE', 'FY', ?, ?, 0, 0, 0.1, 60, 5e9)",
                [days[0], cf.ep(days[0])])
    funds(src, "FUND")
    trade_before(src, tuple(d - timedelta(days=1) for d in days if d - timedelta(days=1) not in JULY_PRE) + OFF_BARS)
    src.execute("UPDATE stock_eod SET volume = 1e6" + (
        "" if topic == DOGS else f" WHERE date IN ('{OFF_BARS[0]}', '{OFF_BARS[1]}')"))


# Two July topics on the run window, with data checks and rule objects of their own (dividend-growth's streak record,
# rising-yield's yield rule and its hand list), on july_source with rows_window's rows.
DG, RY = "dividend-growth", "rising-yield"
WINDOW = (DG, RY)


def rows_window(topic, src):
    """A WINDOW topic's rows: ATFL at the floor (out), SAO_LINES, where a company holds one line, and STALE, which last
    traded in 2013. Every line also trades around OFF_MAY. dividend-growth: every line raised its dividend each year
    from 2009, six rises on D and five on PRIOR_JULY; BUMPS' lines began that many years sooner; FIVE's rises start in
    2010 (in on D alone) and FOUR's in 2011 (out). rising-yield: OSL's yields rise as every other line's do, so its 31
    tie."""
    more_lines(src, *(("FIVE", "FOUR") if topic == DG else ()))
    sao_and_stale(src)
    if topic == DG:
        first = {"FIVE": 2009, "FOUR": 2010}
        src.execute("DELETE FROM dividend_calendar")
        syms = [s for s, in src.execute("SELECT DISTINCT symbol FROM profile WHERE symbol NOT LIKE 'DEAR%'").fetchall()]
        cf.insert_rows(src, "dividend_calendar", [
            (s, date(y, 5, 15), 1.0 + 0.1 * (y - 2000)) for s in syms
            for y in range(first.get(s, 2008 - bumped(s)), 2015)])
    else:
        src.execute("UPDATE financial_ratios SET dividendYield = 0.04 - 0.002 * (2014 - year(date))"
                    " WHERE symbol LIKE '%.OL'")
    cf.WAVE3_ROWS[topic](src)
    trade_before(src, OFF_BARS)
    src.execute("UPDATE stock_eod SET volume = 1e6 WHERE date IN (?, ?)", list(OFF_BARS))


TOPIC_ROWS = {DS: rows_ds, LD: rows_ld, PS: rows_ps, DCF: rows_dcf,
              **{t: functools.partial(rows_listed, t) for t in LISTED},
              **{t: functools.partial(rows_window, t) for t in WINDOW}}
SAO_ONE_LINE = ["PETR3.SA", "VALE3.SA"]     # ur-5 and ur-6: PETR4, the other class, is the same company's
DG_BOOKS = {    # by streak, then the checked cap, then symbol; JP, TKO, CAPM, UNDR, LOWW, ATFL and FOUR out
    ("NYSE", D): ["NOI2", "NOI1", "HOME", "AAA", "DDD", "FFF", "FRGN", "NULLY", STALE, "XCCY", "FLOR", "FIVE"],
    ("NYSE", PRIOR_JULY): ["NOI2", "NOI1", "HOME", "AAA", "DDD", "FFF", "FRGN", "NULLY", STALE, "XCCY", "FLOR"],
    ("XETRA", D): JULY_XETRA, ("LSE", D): JULY_LSE, ("SAO", D): SAO_ONE_LINE,
    ("OSL", D): cf.SLOT_NAMES[:30],     # by cap: S30, the smallest, cut
}
RY_BOOKS = {    # by the two-year yield rise, then symbol; NULLY, with no yield, out too
    ("NYSE", D): ["NOI2", "NOI1", "HOME", "AAA", "DDD", "FFF", "FLOR", "FRGN", STALE, "XCCY"],
    ("NYSE", PRIOR_JULY): ["AAA", "DDD", "FFF", "FLOR", "FRGN", "HOME", "NOI1", "NOI2", STALE, "XCCY"],
    ("XETRA", D): JULY_XETRA, ("LSE", D): JULY_LSE, ("SAO", D): SAO_ONE_LINE,
    ("OSL", D): cf.SLOT_NAMES[:30],     # 31 tie: S30 cut
}
SLOTS_BY_YIELD = [cf.SLOT_NAMES[k] for k in range(30, -1, -1)]
DS_BOOKS = {    # by score, then yield; NULLY (no yield), SC6, Y200, ATFL, UNDR and LOWW out; BBB holds its twin's slot on D
    ("XETRA", D): JULY_XETRA, ("LSE", D): JULY_LSE,
    ("NYSE", D): ["NOI2", "NOI1", "HOME", "BBB", "CAPM", "DDD", "FFF", "FLOR", "FRGN", "JP", "TKO", "XCCY", "Y201",
                  "NOF", "SC7"],
    ("NYSE", PRIOR_JULY): ["AAA", "CAPM", "DDD", "FFF", "FLOR", "FRGN", "HOME", "JP", "NOI1", "NOI2", "TKO", "XCCY",
                           "Y201", "NOF"],
    ("OSL", D): SLOTS_BY_YIELD[:29] + [cf.SLOT_NAMES[0]],    # S30 down to S02, then S00 at 2.5%: S01 cut at 30
}
LD_BOOKS = {    # every qualifying line, by cap: CAPM's 8B first, FLOR's 1.2B last; DEOUT, FS6 and ATFL out
    ("XETRA", D): ["BBB.DE", "DDD.DE", "FFF.DE", "HOME.DE", "NOI1.DE", "NOI2.DE"],
    ("LSE", D): ["BBB.L", "DDD.L", "FFF.L", "FRGN.L", "HOME.L", "NOI1.L", "NOI2.L"],
    ("NYSE", D): ["CAPM", "BBB", "DDD", "DEIN", "FFF", "FRGN", "FS7", "HOME", "JP", "NOI1", "NOI2", "NULLY", "TKO",
                  "XCCY", "FLOR"],
    ("NYSE", PRIOR_JULY): [],
    ("OSL", D): list(cf.SLOT_NAMES),    # all 31: no top-N cut
}
PS_BOOKS = {    # by P/S, then symbol; PSOUT, ATFL, UNDR and LOWW out
    ("XETRA", D): JULY_XETRA, ("LSE", D): JULY_LSE,
    ("NYSE", D): ["NOI2", "NOI1", "HOME", "BBB", "CAPM", "DDD", "FFF", "FLOR", "FRGN", "FUND", "JP", "NULLY", "TKO",
                  "XCCY", "PSIN"],
    ("OSL", D): cf.SLOT_NAMES[:30],     # 31 tie: S30 cut
}
DCF_BOOKS = {   # by yield, then symbol; no entry bar in the window, so AAA holds its twin's slot; ATFL at the floor in
    ("NYSE", DCF_DAY): ["NOI2", "NOI1", "HOME", "AAA", "ATFL", "CAPM", "DDD", "FFF", "FLOR", "FRGN", "JP", "NULLY",
                        "TKO", "XCCY", "YMIN"],
    ("OSL", DCF_DAY): list(cf.SLOT_NAMES),  # 31, under the 50 cut
}


def listed_books(topic, first, ties, last):
    """A LISTED topic's books: on NYSE `first`, BUMPS' lines on the newer day, the lines tied on the ranking figure
    (BUMPS' among them on the older day) by symbol, then `last`. On a July day BBB, priced in the entry window, holds
    its twin's slot on the newer day; without an entry bar AAA does. fcf-compounders has five filings on the older
    day, one short of five changes: no line."""
    new, old = LISTED_DAYS[topic]
    twin = "BBB" if new == D else "AAA"
    plain = ["CAPM", "DDD", "FFF", "FLOR", "FRGN", "FUND", "JP", "LATE", "NULLY", STALE, "TKO", "XCCY", *ties]
    return {("NYSE", new): [*first, "NOI2", "NOI1", "HOME", *sorted([twin, *plain]), *last],
            ("NYSE", old): [] if topic == FC else [*first, *sorted(["AAA", *BUMPS, *plain]), *(
                s for s in last if s != "G5IN")],
            ("XETRA", new): [s.replace("BBB", twin) for s in JULY_XETRA],
            ("LSE", new): [s.replace("BBB", twin) for s in JULY_LSE],
            ("SAO", new): SAO_BOOK,
            ("OSL", new): cf.SLOT_NAMES[:30]}      # 31 tie: S30 cut


LISTED_BOOKS = {FY: listed_books(FY, ["YHIN"], ["ROEIN", "ICIN", "OMIN"], ["YLIN"]),
                FC: listed_books(FC, [], ["OMIN", "G4"], ["RCIN"]),
                RA: listed_books(RA, [], ["ROEIN", "DEIN", "DEZERO"], ["G5IN"]),
                PE: listed_books(PE, ["PEIN"], ["ROEIN", "DEIN", "DENULL"], ["BDIN"])}
# cash-conversion's Low CCC book, shortest cycle first and uncut: OSL's 31. On the older day RISE ties with the rest
# and NEWC has no filing yet.
_cc = listed_books(CC, ["NEGC"], [], ["NEWC", "RISE", "C29"])
LISTED_BOOKS[CC] = {
    **_cc, ("NYSE", APRILS[1]): ["NEGC", *sorted([*_cc[("NYSE", APRILS[1])][1:-3], "RISE"]), "C29"],
    ("OSL", APRILS[0]): list(cf.SLOT_NAMES)}
# dogs-of-dow: the ten highest yields, ties by symbol. In the US of the Dow's members, UNDX the eleventh and NONM no
# member; elsewhere of the 30 largest lines, so OSL's S30, the smallest and the highest yield, is out. The entry bar
# three days after the day is BBB's: AAA's is under 1.00.
LISTED_BOOKS[DOGS] = {
    ("NYSE", JANUARIES[0]): ["NOI2", "NOI1", "HOME", "BBB", "DDD", "FFF", "FRGN", "LATE", STALE, "TENX"],
    ("NYSE", JANUARIES[1]): ["BBB", "DDD", "FFF", "FRGN", "HOME", "LATE", "NOI1", "NOI2", STALE, "TENX"],
    ("XETRA", JANUARIES[0]): ["NOI2.DE", "NOI1.DE", "HOME.DE", "ATFL.DE", "BBB.DE", "DDD.DE", "FFF.DE"],
    ("LSE", JANUARIES[0]): JULY_LSE, ("SAO", JANUARIES[0]): SAO_BOOK,
    ("OSL", JANUARIES[0]): [cf.SLOT_NAMES[k] for k in range(29, 19, -1)]}


def listed_figures(topic, sym, day):
    """A LISTED topic's figures after the cap, by hand."""
    up = bumped(sym) if day == LISTED_DAYS[topic][0] else 0
    if topic == FY:
        return ({"YHIN": 0.499, "YLIN": 0.0801}.get(sym, 0.1 + 0.01 * up),)
    if topic == FC:
        return 4 if sym == "G4" else 5, 0.151 if sym == "RCIN" else 0.2 + 0.01 * up
    if topic == RA:
        r3, r2, r1 = REVENUES.get(sym) or ((850, 900, 1000 + 10 * up) if day == LISTED_DAYS[RA][0] else (820, 850, 900))
        now, prior = (r1 - r2) / r2, (r2 - r3) / r3
        return now, prior, now - prior
    if topic == CC:     # the cycle, its change on the year before and whether it fell
        if day == LISTED_DAYS[CC][0] and sym in ("RISE", "NEWC"):
            return (25.0, 5.0, 0) if sym == "RISE" else (22.0, None, 0)
        return {"NEGC": -15.0, "C29": 29.9}.get(sym, 20.0 - 2 * up), -2.0 * up, int(up > 0)
    if topic == DOGS:
        if sym.endswith(".OL"):
            return (0.01 * (cf.SLOT_NAMES.index(sym) + 1),)
        return (0.04 + 0.01 * up if day == LISTED_DAYS[DOGS][0] else 0.038,)
    pe = {"PEIN": 3.0, "BDIN": 17.9}.get(sym, 5.0 - 0.5 * up)
    return pe, 30.0, pe / 30.0


LISTED_FIGURES = {FY: ("fcf_yield",), FC: ("fcf_growth_years", "roic"),
                  RA: ("revenue_growth", "prior_growth", "acceleration"),
                  PE: ("pe", "sector_median_pe", "pe_to_sector_median"),
                  CC: ("ccc", "ccc_change", "improving"), DOGS: ("dividend_yield",)}


def ds_figures(sym, day):
    score = {"NOF": 8, "SC7": 7}.get(sym, 10 if day == D else 9)
    return score, DS_YIELDS.get(sym, dq_yield(sym, day))


def dcf_yield(sym, day):
    return load(DCF).FCF_YIELD_MIN if sym == "YMIN" else DCF_YIELDS.get(sym.split(".")[0], 0.30)


# The two Graham topics: no run_single, so main() is their reference (reference_main).
GNN, GN = "graham-net-net", "graham-number"
GRAHAM = (GNN, GN)
GRAHAM_COL = {GNN: "grahamNetNet", GN: "grahamNumber"}
# Each one's newer and older compared grid dates: FY2014 and FY2013 are each the latest filing readable there, at 45
# days or under the lag rule (the 30 Nov period ends fy_shifted gives them).
GRAHAM_DAYS = {GNN: (EARLIER, date(2014, 4, 1)), GN: (date(2016, 1, 1), date(2015, 1, 1))}
US_LEGS = "NYSE,NASDAQ,AMEX"
SR1_LINE = "fail the sr-1 ordinary-share rule"   # graham-net-net's rule line alone
ODD_GNET = [s for s, _ in cf.odd_kinds("GNET")]
COG = "COG"                     # on sr-1's line-end list (2021-10-01): ordinary until then
GRAHAM_FUND = "S05.OL"
EDGE = {"EDGI": 0.999, "EDGO": 1.0}     # price / figure on every filing: EDGI in, EDGO (not under) out
ODD_PX = 10.0                   # the odd lines' price: a ratio of 0.1, ahead of every plain line


def graham_source(topic):
    """campaign_fixture's warehouse for a Graham topic, its figure 100 a share on every filing, so a 50.0 line sits
    at 0.5: BUMPS' lines' figure 10 higher a step on FY2014 only; on NYSE EURR (quoted in dollars, reporting euros:
    USDEUR 0.9 on each compared day, so 0.45), CHFR (reporting francs, no USDCHF within a week: out), EDGE's pair,
    UFLR (a 40M cap, under both floors), COG and the six odd lines (three on NASDAQ) at ODD_PX; GRAHAM_FUND a fund.
    Every line trades at its BAR close on each compared day (its signal bar) and on the day before (the screen's
    traded test). Its FY rows are fy_shifted."""
    src = cf.source_db()
    col, days = GRAHAM_COL[topic], GRAHAM_DAYS[topic]
    for sym, ccy, cap in (("EURR", "EUR", 5e9), ("CHFR", "CHF", 5e9), ("EDGI", "USD", 5e9), ("EDGO", "USD", 5e9),
                          ("UFLR", "USD", 40e6), (COG, "USD", 5e9)):
        add_line(src, sym, "NYSE", "US", f"US00{sym:0<5}01", "USD", cap)
        src.execute("UPDATE key_metrics SET reportedCurrency = ? WHERE symbol = ?", [ccy, sym])
    for sym, prof in cf.odd_kinds("GNET"):
        add_line(src, sym, prof.get("exchange", "NYSE"), "US", f"US00{sym.replace('-', ''):0<5}01", "USD", 5e9,
                 px=ODD_PX)
    for sym, ratio in EDGE.items():
        src.execute(f"UPDATE key_metrics SET {col} = ? WHERE symbol = ?", [50.0 / ratio, sym])
    bump(src, "key_metrics", col, 10.0)
    for day in days:
        src.execute("INSERT INTO forex_prices_daily VALUES ('USDEUR', ?, ?, 0.9)", [day, cf.ep(day)])
    trade_before(src, days + tuple(d - timedelta(days=1) for d in days))
    cf.rule_columns(src)
    name_lines(src)
    src.execute("UPDATE profile SET isFund = TRUE WHERE symbol IN (?, ?)", ["GNETF", GRAHAM_FUND])
    src.execute("UPDATE profile SET companyName = 'Chesapeake Energy Corporation' WHERE symbol = 'CHKEL'")
    return fy_shifted(src)


ODD_NYSE = ["GNET-PA", "GNET-WT", "GNETF"]


def graham_books(new, old, us=False):
    """A Graham topic's books by price / figure, then symbol: AAA (0.75) and the odd lines (ODD_PX) first; on the
    newer day BUMPS' lines, with EURR's 0.45 among them, then the rest at 0.5; EDGI's 0.999 last. AAA holds its
    twin's slot (no entry bar in [d + 1, d + 11]: the live line, the home currency, then the symbol), DDD its retired
    twin's, FFF its other-currency twin's. CHFR (no fresh FX), EDGO (at its figure) and UFLR (under both floors) stay
    out. On OSL the 31 slots: net-net ties them all at 0.5, graham-number ranks S00 first; S30 is cut either way. us:
    the US legs too, where the three NASDAQ odd lines join."""
    nyse_new = ["AAA", *ODD_NYSE, "NOI2", "NOI1", "EURR", "HOME", COG, "DDD", "FFF", "FRGN", "EDGI"]
    books = {("NYSE", new): nyse_new,
             ("NYSE", old): ["AAA", *ODD_NYSE, "EURR", COG, "DDD", "FFF", "FRGN", "HOME", "NOI1", "NOI2", "EDGI"],
             ("XETRA", new): ["AAA.DE", "NOI2.DE", "NOI1.DE", "HOME.DE", "DDD.DE", "FFF.DE"],
             ("LSE", new): ["AAA.L", "NOI2.L", "NOI1.L", "HOME.L", "DDD.L", "FFF.L", "FRGN.L"],
             ("OSL", new): cf.SLOT_NAMES[:30]}
    if us:
        books[(US_LEGS, new)] = ["AAA", "CHKEL", "GNET-PA", "GNET-WT", "GNETF", "GNETR", "GNETU", *nyse_new[4:]]
    return books


def graham_ratio(topic, sym, day):
    """A Graham screen row's figure: price / figure, the figure in the price's unit (x100 on a pence line)."""
    if sym in EDGE:
        return (EDGE[sym],)
    if sym == "EURR":
        return (0.45,)
    stem = sym.split(".")[0]
    if sym.endswith(".OL") and topic == GN:
        fig = 1000.0 - 10 * int(stem[1:3])
    else:
        fig = 100.0 + 10.0 * (BUMPS.get(stem, 0) if day == GRAHAM_DAYS[topic][0] else 0)
    px = ODD_PX if sym in ODD_GNET else 0.75 if stem == "AAA" else 50.0
    return (px / (fig * (100 if sym.endswith(".L") else 1)),)


# each Graham topic's floor on a leg, by hand: graham-net-net's own table (its global default 50M), graham-number's
# the shared one
NETNET_FLOORS = {"NYSE": 50e6, "NASDAQ": 50e6, "AMEX": 50e6, "XETRA": 20e6, "LSE": 15e6, "OSL": 200e6}
GRAHAM_FLOOR = {GNN: lambda exs: 50e6 if exs is None else min(NETNET_FLOORS[e] for e in exs),
                GN: get_mktcap_threshold}


def run_main(mod, client, args):
    """The backtest's main() with args, its CetaResearch standing in as client, its output quieted."""
    argv, sys.argv, saved = sys.argv, ["backtest.py", *args], mod.CetaResearch
    mod.CetaResearch = lambda *a, **k: client
    try:
        with quiet():
            mod.main()
    finally:
        sys.argv, mod.CetaResearch = argv, saved


# topic -> its fixture, {(leg, T): book}, the figures a screen row carries after its cap and their values
# value(symbol, T), and the width of the selector's own tuples
CASES = {
    DELEV: {"source": delev_source, "books": DELEV_BOOKS, "figures": ("de_change",), "value": lambda s, d: (-0.5,),
            "width": 2},
    WH52: {"source": wh52_source, "books": WH52_BOOKS, "figures": ("proximity_ratio",), "value": lambda s, d: (1.0,),
           "width": 3},
    FCF: {"source": functools.partial(july_source, FCF), "books": FCF_BOOKS, "figures": ("fcf_conversion",),
          "value": lambda s, d: (1.5 + 0.1 * bumped(s) if d == D else 1.75,), "width": 2},
    AG: {"source": functools.partial(july_source, AG), "books": AG_BOOKS, "figures": ("asset_growth",),
         "value": lambda s, d: (0.05 - 0.01 * bumped(s) if d == D else 0.0,), "width": 2},
    DQ: {"source": functools.partial(july_source, DQ), "books": DQ_BOOKS, "figures": ("dividend_yield",),
         "value": lambda s, d: (dq_yield(s, d),), "width": 3},
    DS: {"source": functools.partial(july_source, DS), "books": DS_BOOKS,
         "figures": ("sustainability_score", "dividend_yield"), "value": ds_figures, "width": 3},
    LD: {"source": functools.partial(july_source, LD), "books": LD_BOOKS, "figures": ("f_score", "debt_to_equity"),
         "value": lambda s, d: (7 if s == "FS7" else 9, 0.499 if s == "DEIN" else 0.2), "width": 2},
    PS: {"source": functools.partial(july_source, PS), "books": PS_BOOKS, "figures": ("ps_ratio",),
         "value": lambda s, d: (0.99 if s == "PSIN" else 0.5 - 0.1 * bumped(s),), "width": 2},
    DCF: {"source": functools.partial(july_source, DCF), "books": DCF_BOOKS, "figures": ("fcf_yield",),
          "value": lambda s, d: (dcf_yield(s, d),), "width": 2},
    # drop: the book's lines the screen leaves out (net-net's sr-1: the odd lines and the fund)
    GNN: {"source": functools.partial(graham_source, GNN), "books": graham_books(*GRAHAM_DAYS[GNN], us=True),
          "figures": ("price_to_ncav",), "value": functools.partial(graham_ratio, GNN), "width": 2,
          "drop": {*ODD_GNET, GRAHAM_FUND}},
    GN: {"source": functools.partial(graham_source, GN), "books": graham_books(*GRAHAM_DAYS[GN]),
         "figures": ("price_to_gn",), "value": functools.partial(graham_ratio, GN), "width": 2},
    **{t: {"source": functools.partial(july_source, t), "books": LISTED_BOOKS[t], "figures": LISTED_FIGURES[t],
           "value": functools.partial(listed_figures, t), "width": 2} for t in LISTED},
    DG: {"source": functools.partial(july_source, DG), "books": DG_BOOKS, "figures": ("streak",),
         "value": lambda s, d: (5 if s == "FIVE" else (6 if d == D else 5) + bumped(s),), "width": 3},
    RY: {"source": functools.partial(july_source, RY), "books": RY_BOOKS, "figures": ("yield_change_2yr",),
         "value": lambda s, d: (0.004 + 0.01 * bumped(s) * (d == D),), "width": 3},
}
_SRC, _REF = {}, {}


def source(topic):
    if topic not in _SRC:
        _SRC[topic] = CASES[topic]["source"]()
    return _SRC[topic]


def topic_module(topic, modname=None):
    """The topic's backtest.py, with CAP_DIV's check M where it has one (a no-op on a fixture without CAP_DIV's
    lines)."""
    mod = load(topic, modname=modname)
    return checked_caps(mod) if hasattr(mod, "load_cap_check") else mod


def low_ccc(picks):
    """The backtest's Low CCC portfolio from cash-conversion's screen_stocks dict, as (symbol, cap): the names its run
    buys for that book, shortest cycle first, then symbol."""
    return [(s, v["mcap"]) for s, v in sorted(picks.items(), key=lambda p: (p[1]["ccc"], p[0])) if v["bucket"] == "low"]


def reference(topic, ex):
    """What the backtest's own run selects on each grid date of the fixture leg (ex: exchanges joined by commas), and
    what it hands its fetch and selector: calls ({T: screen_stocks' tuples}), made (leg_rules' calls as (exchanges,
    the rules it gave)), seen (the fetch's, screen_stocks' and a Graham topic's ccy_excluded's calls as (name, their
    keyword arguments, mktcap_min among them)) and grid. The run is run_single on a typed run window, or for
    a TYPED or Graham topic main() with --exchange ex --exit-method drop."""
    key = (topic, ex)
    if key not in _REF:
        mod = topic_module(topic)
        calls, made, seen = {}, [], []
        orig, orig_fetch, orig_rules = mod.screen_stocks, mod.fetch_data_via_api, mod.leg_rules
        orig_ccy = getattr(mod, "ccy_excluded", None)

        def spy(con, day, *a, **k):
            out = orig(con, day, *a, **k)
            if k.get("excluded"):       # dogs-of-dow's count of the lines its size rule drops, no selection
                return out
            seen.append(("screen_stocks", inspect.signature(orig).bind(con, day, *a, **k).arguments))
            calls[day] = low_ccc(out) if topic == CC else [tuple(r) for r in out]
            return out

        def fetch_spy(client, exchanges, dates, *a, **k):
            seen.append(("fetch_data_via_api", k))
            return orig_fetch(client, exchanges, dates, *a, **k)

        def rules_spy(exchanges, *a, **k):
            made.append((list(exchanges), orig_rules(exchanges, *a, **k)))
            return made[-1][1]

        def ccy_spy(con, day, mktcap_min, *a, **k):
            seen.append(("ccy_excluded", {**k, "mktcap_min": mktcap_min}))
            return orig_ccy(con, day, mktcap_min, *a, **k)

        mod.screen_stocks, mod.fetch_data_via_api, mod.leg_rules = spy, fetch_spy, rules_spy
        if topic in GRAHAM:
            mod.ccy_excluded = ccy_spy
        if topic in TYPED or topic in GRAHAM:
            run_main(mod, tdc.FakeClient(source(topic)), ["--exchange", ex, "--exit-method", "drop"])
        else:
            with quiet():
                mod.run_single(tdc.FakeClient(source(topic)), **run_kwargs(mod, ex),
                               win=du.RunWindow.typed(TYPED_END))
        grid = du.generate_rebalance_dates(mod.BACKTEST_START if topic in GRAHAM else 2000, TYPED_END,
                                           mod.DEFAULT_FREQUENCY, getattr(mod, "DEFAULT_REBALANCE_MONTHS", None))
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


def same(got, want):
    return len(got) == len(want) and all(close(a, b) for a, b in zip(got, want))


def screen_main(scr, src, args):
    """screen.py's main() with args on the fixture: (stdout, stderr)."""
    err = io.StringIO()
    out = wh.screen_main(scr, tdc.FakeClient(src), args, err)
    return out, err.getvalue()


def parity_failures(topic, patch=None, legs=None):
    """Each (leg, T) of the topic's case (those in legs, when given): the reference's calls, its leg_rules call, its
    tuples' width, the screen's tuples and figures, every row main --csv prints (rank, symbol, name, cap, figures)
    and the hand book, and the sr-1 rule line on stderr, graham-net-net's alone. The screen lists the backtest's
    book less STALE and the case's drop. patch(scr, bt, screens)
    returns a context that mutates the screen side."""
    case = CASES[topic]
    figures, value, n = case["figures"], case["value"], case["width"]
    out = []
    if legs is not None and not legs & set(case["books"]):
        return [f"{topic}: none of {sorted(legs)} is a case"]
    for (ex, day), book in case["books"].items():
        if legs is not None and (ex, day) not in legs:
            continue
        try:
            ref = reference(topic, ex)
        except Exception as e:
            return [f"error: {topic} {ex}: the reference run: {type(e).__name__}: {e}"]
        if sorted(ref.calls) != ref.grid[:-1]:
            out.append(f"{topic} {ex}: the run screened {len(ref.calls)} dates, want each of the "
                       f"{len(ref.grid) - 1}")
        exs = ex.split(",")
        if [e for e, _ in ref.made] != [exs]:
            out.append(f"{topic} {ex}: the run's leg_rules calls {[e for e, _ in ref.made]}, want one for {exs}")
        want = ref.calls.get(day, [])
        if [t[0] for t in want] != book:
            out.append(f"{topic} {ex} {day}: the backtest selected {[t[0] for t in want]}, the hand book is {book}")
        if any(len(t) != n for t in want):
            out.append(f"{topic} {ex} {day}: screen_stocks' own tuples aren't {n} wide: {want[:1]}")
        scr, bt = screen_module(topic)
        listed = [t for t in want if t[0] in live(book) and t[0] not in case.get("drop", ())]
        with patch(scr, bt, screens) if patch else contextlib.nullcontext():
            try:
                with quiet():
                    got = scr.screen(tdc.FakeClient(source(topic)), exs, day)
                if [t[:n] for t in got] != listed:
                    out.append(f"{topic} {ex} {day}: the screen returned {[t[:n] for t in got]}, want the backtest's "
                               f"{listed}")
                if any(len(t) != 2 + len(figures) or not same(t[2:], value(t[0], day)) for t in got):
                    out.append(f"{topic} {ex} {day}: the screen's {figures} after the cap aren't the hand figures: "
                               f"{got}")
            except Exception as e:
                out.append(f"error: {topic} {ex} {day}: screen(): {type(e).__name__}: {e}")
            try:
                csv_out, err = screen_main(scr, source(topic), ["--exchange", ex, "--date", day.isoformat(), "--csv"])
            except (Exception, SystemExit) as e:
                out.append(f"error: {topic} {ex} {day}: main(): {type(e).__name__}: {e}")
                continue
        rows = list(csv.reader(io.StringIO(csv_out)))
        want_rows = [[str(rank), s, f"Co {s}", str(cap)] for rank, (s, cap, *_rest) in enumerate(listed, 1)]
        if rows[:1] != [["rank", "symbol", "name", "market_cap", *figures]]:
            out.append(f"{topic} {ex} {day}: main --csv header {rows[:1]}")
        elif ([r[:4] for r in rows[1:]] != want_rows or any(len(r) != 4 + len(figures) for r in rows[1:])
              or not all(same([float(x) if x else None for x in r[4:]], value(r[1], day)) for r in rows[1:])):
            out.append(f"{topic} {ex} {day}: main --csv printed {rows[1:]}, want {want_rows} with each hand figure")
        if "Fetching" not in err or f"screen on {day}" not in err or screens.TRADED_RULE not in err:
            out.append(f"{topic} {ex} {day}: stderr lacks the fetch's progress, the screen's day or its traded rule")
        if (SR1_LINE in err) != (topic == GNN):
            out.append(f"{topic} {ex} {day}: stderr {'lacks' if topic == GNN else 'carries'} the sr-1 rule line")
    if topic == DELEV and STALE not in case["books"][("NYSE", D)]:
        out.append(f"the fixture's {STALE} isn't in the backtest's NYSE book on {D}, so nothing tests the traded rule")
    return out


def direct_and_screened(topic, src, day, patch=None, today=None):
    """(want, got, error) for topic on NYSE on day: want is the backtest's fetch over [day] and its screen_stocks
    run directly, got the screen's rows (None after an error). patch: as parity_failures'."""
    scr, bt = screen_module(topic)
    try:
        rules = bt.leg_rules(["NYSE"])
        with quiet():
            con = bt.fetch_data_via_api(tdc.FakeClient(src), ["NYSE"], [day], **taken(bt.fetch_data_via_api, rules))
            want = [tuple(r) for r in bt.screen_stocks(con, day, **taken(bt.screen_stocks, {**rules, "figures": True}))]
    except Exception as e:
        return None, None, f"error: {topic} NYSE {day}: the direct run: {type(e).__name__}: {e}"
    with patch(scr, bt, screens) if patch else contextlib.nullcontext():
        try:
            with quiet():
                got = [tuple(t) for t in scr.screen(tdc.FakeClient(src), ["NYSE"], day, today=today)]
        except Exception as e:
            return want, None, f"error: {topic} NYSE {day}: screen(): {type(e).__name__}: {e}"
    return want, got, None


def same_rows(got, want):
    """Same symbols and caps in order, and the same figures."""
    return [t[:2] for t in got] == [t[:2] for t in want] and all(same(g[2:], w[2:]) for g, w in zip(got, want))


OFFGRID = {DCF: D, **dict.fromkeys((*LISTED, *WINDOW), OFF_MAY)}     # a day on none of the topic's grid: D is off dcf-discount's


def offgrid_failures(topic, patch=None):
    """The topic screened on NYSE on its OFFGRID day: the screen's rows are the backtest's fetch over that day alone and
    its screen_stocks run directly, less STALE, and BBB, priced in the day's window, holds its twin's slot (AAA's entry
    price leaves it under the floor). patch: as parity_failures'."""
    day = OFFGRID[topic]
    want, got, error = direct_and_screened(topic, source(topic), day, patch)
    if want is None:
        return [error]
    want = [t for t in want if t[0] != STALE]
    out = []
    if "BBB" not in [t[0] for t in want] or "AAA" in [t[0] for t in want]:
        out.append(f"{topic} NYSE {day}: the direct run selected {[t[0] for t in want]}, want BBB and not AAA")
    if got is None:
        return out + [error]
    if not same_rows(got, want):
        out.append(f"{topic} NYSE {day}: the screen returned {got}, want the direct run's {want}")
    return out


SWITCHES = {PS: ("exclude_funds", "domicile"), FY: ("domicile",), RA: ("exclude_funds",), PE: ("domicile",)}


def switch_failures():
    """Each SWITCHES topic's switches on its backtest's own fetch, on its TYPED_LEG: exclude_funds drops FUND alone of
    the book, domicile FRGN alone."""
    out = []
    for topic, switches in SWITCHES.items():
        ex, day = TYPED_LEG[topic]
        bt, book = load(topic, modname="switches"), CASES[topic]["books"][(ex, day)]
        for switch in switches:
            gone = {"exclude_funds": "FUND", "domicile": "FRGN"}[switch]
            try:
                with quiet():
                    con = bt.fetch_data_via_api(tdc.FakeClient(source(topic)), [ex], [day], **{switch: True})
                    got = [t[0] for t in bt.screen_stocks(con, day, NYSE_FLOOR)]
            except Exception as e:
                return [f"error: {topic} {switch}: {type(e).__name__}: {e}"]
            if got != [s for s in book if s != gone]:
                out.append(f"{topic} with {switch} on picked {got}, want the book less {gone}")
    return out


def sectorless_failures():
    """pe-mean-revert on a leg whose lines have no sector: its fetch returns None and its screen is empty."""
    scr, bt = screen_module(PE)
    src, (ex, day) = cf.clone(source(PE)), TYPED_LEG[PE]
    src.execute("UPDATE profile SET sector = NULL WHERE exchange = ?", [ex])
    try:
        with quiet():
            con = bt.fetch_data_via_api(tdc.FakeClient(src), [ex], [day])
            got = scr.screen(tdc.FakeClient(src), [ex], day, today=day + timedelta(days=30))
    except Exception as e:
        return [f"error: {PE} with no sectors: {type(e).__name__}: {e}"]
    return [] if con is None and not got else [f"{PE} with no sectors: fetched {con}, screened {got}, want None and none"]


# the FY tables each LISTED or WINDOW topic's fetch reads
FILINGS = {FY: (KM, FR), FC: ("cash_flow_statement", KM, FR), RA: ("income_statement", KM, FR), PE: (KM, FR),
           CC: (KM,), DOGS: (KM, FR, "income_statement"), **dict.fromkeys(WINDOW, (KM, FR, "cash_flow_statement"))}


def no_filings_failures(patch=None):
    """Each FILINGS topic on XETRA and NYSE with one of its FY tables empty at a time: no bytes from the API give the
    picks an empty table gives. patch: as parity_failures'."""
    out = []
    for topic, tables in FILINGS.items():
        (scr, bt), day = screen_module(topic), LISTED_DAYS.get(topic, (D,))[0]
        for table, ex in itertools.product(tables, ("XETRA", "NYSE")):
            src, books = cf.clone(source(topic)), []
            src.execute(f"DELETE FROM {table}")
            with patch(scr, bt, screens) if patch else contextlib.nullcontext():
                for client in (tdc.FakeClient(src), tdc.EmptyBytesClient(src)):
                    try:
                        with quiet():
                            books.append(scr.screen(client, [ex], day))
                    except Exception as e:
                        books.append(f"{type(e).__name__}: {e}")
            if not isinstance(books[0], list) or books[1] != books[0]:
                out.append(f"{topic} {ex} with no {table} row: {books[1]} with no bytes, want {books[0]}")
    return out


# main before each TYPED or WINDOW topic's screen moved onto screens.py
TYPED_MAIN = {**dict.fromkeys((DS, LD, PS, DCF), "a110f83"), **dict.fromkeys(LISTED, "31ece64"),
              **dict.fromkeys(WINDOW, "b4e2294")}
WINDOW_FLAGS = ["--end-year", str(TYPED_END), "--full-holdings"]     # a WINDOW topic's run ends in a typed year here


def run_kwargs(mod, ex):
    """run_single's arguments as a published run on leg ex passes them, by name."""
    return {"exchanges": [ex], "universe_name": ex, "frequency": mod.DEFAULT_FREQUENCY, "use_costs": True,
          "risk_free_rate": 0.02, "verbose": False, "output_path": None, "offset_days": 1, "exit_method": "drop"}


BENCHMARKS = tuple(sorted({"SPY", "VGK", *(du.get_local_benchmark([ex])[0] for ex in (*cf.LEGS, cf.SLOT_LEG))}))


def priced_source(topic, mod):
    """The topic's fixture with a bar the day after each of its grid dates from 2013 to 2017, for every line and
    BENCHMARKS, the price 2% higher each date but the third, where it falls: periods with returns, up and down,
    invested and not."""
    src = cf.clone(source(topic))
    grid = du.generate_rebalance_dates(2013, 2017, mod.DEFAULT_FREQUENCY, getattr(mod, "DEFAULT_REBALANCE_MONTHS", None))
    syms = [r[0] for r in src.execute("SELECT DISTINCT symbol FROM stock_eod").fetchall()] + list(BENCHMARKS)
    if getattr(mod, "LAG_RULES", {}).get("first_bar"):
        add_bars(src, syms, [(cf.FYS[0], 50.0)])   # listed before the first FY row is public
    add_bars(src, syms, [(d + timedelta(days=1), 48.0 if i == 2 else 50.0 * (1 + 0.02 * i))
                         for i, d in enumerate(grid)])
    return src


def without_lag_block(mod, text):
    """A run's results JSON text without the lag_rule block mod's lag rule adds, and what's wrong with that block
    (None when mod has no LAG_RULES and wrote none, or wrote its rule's version)."""
    got = json.loads(text)
    block = got.pop("lag_rule", None) if isinstance(got, dict) else None
    want = getattr(mod, "LAG_RULES", None)
    if want is None:
        return text, None if block is None else "a lag_rule block from a topic with no LAG_RULES"
    if (block or {}).get("version") != want["version"]:
        return text, f"lag_rule block {block and block.get('version')!r}, want {want['version']!r}"
    return json.dumps(got, sort_keys=True, default=str), None


def results_json(mod, src, ex, tmp, flags=(), by="--exchange"):
    """The results JSON mod's main() writes for leg ex (by: the flag that names it) with flags added, its keys sorted."""
    path = os.path.join(tmp, f"{mod.__name__}_{ex}.json")
    run_main(mod, tdc.FakeClient(src), [by, ex, "--exit-method", "drop", "--output", path, *flags])
    with open(path) as fh:
        return json.dumps(json.load(fh), sort_keys=True)


def invested(results):
    """Whether a run's results hold a period with a stock in it (cash-conversion's: in its Low CCC book)."""
    return any(p["stocks_held"] for p in results.get("period_data", [])) or any(
        p.get("low_count") for p in results.get("annual_returns", []))


def main_backtest(topic, tmp, modname):
    """The topic's backtest as its TYPED_MAIN has it."""
    return tdc.topic_from_text(git_text(TYPED_MAIN[topic], f"{topic}/backtest.py"), tmp, modname)


def typed_results_failures():
    """Each TYPED or WINDOW topic's run on NYSE and OSL on priced_source, as on its TYPED_MAIN and as now: results with
    periods, for a LISTED or WINDOW topic an invested one, and the same JSON."""
    out = []
    for topic in sorted({*TYPED, *WINDOW}):
        flags = WINDOW_FLAGS if topic in WINDOW else ()
        try:
            new = load(topic, modname="typed_new")
            src = priced_source(topic, new)
            with tempfile.TemporaryDirectory() as tmp:
                old = main_backtest(topic, tmp, f"typed_old_{topic.replace('-', '_')}")
                runs = {ex: [results_json(mod, src, ex, tmp, flags) for mod in (old, new)] for ex in ("NYSE", "OSL")}
            for ex, got in runs.items():
                if getattr(old, "LAG_RULES", {}).get("version") != new.LAG_RULES["version"]:    # moved since TYPED_MAIN
                    for i, mod in enumerate((old, new)):
                        got[i], problem = without_lag_block(mod, got[i])
                        if problem:
                            out.append(f"{topic} {ex}: {problem}")
                if topic in (*LISTED, *WINDOW) and not invested(json.loads(got[0])):
                    out.append(f"{topic} {ex}: no invested period on the priced fixture")
                elif got[0] != got[1]:
                    out.append(f"{topic} {ex}: the run's results changed from {TYPED_MAIN[topic]}'s")
        except Exception as e:
            out.append(f"error: {topic}: {type(e).__name__}: {e}")
    return out


# rising-yield's hand list on the US leg: DDD's FY2013 row as the vendor gives it, and FFF's newest, whose yield moved
US_LEG = "NYSE_NASDAQ_AMEX"
US_HAND = (("DDD", "2013-12-31", US_LEG, "scale", 0.038, 5e9, "a made-up entry"),
           ("FFF", "2014-12-31", US_LEG, "scale", 0.09, 5e9, "a made-up entry"))


def hand_run_failures():
    """rising-yield's run keys the hand list by the leg's exchanges, whatever flag names the leg: --preset us applies
    US_HAND, as --exchange does; FFF's entry is stale. --exchange's results are TYPED_MAIN's, and --preset's are the
    same but for the universe's name."""
    try:
        new, runs = load(RY, modname="hand_new"), {}
        src = priced_source(RY, new)
        with tempfile.TemporaryDirectory() as tmp:
            old = main_backtest(RY, tmp, "hand_old")
            old.YIELD_HAND = new.YIELD_HAND = US_HAND
            for name, mod, by, leg in (("old", old, "--exchange", US_LEG.replace("_", ",")),
                                       ("new", new, "--exchange", US_LEG.replace("_", ",")),
                                       ("new", new, "--preset", "us")):
                runs[name, by] = json.loads(results_json(mod, src, leg, tmp, WINDOW_FLAGS, by))
    except Exception as e:
        return [f"error: {RY}'s hand list: {type(e).__name__}: {e}"]
    out = []
    for key, res in runs.items():
        block = res["yield_guard"]
        got = [e["symbol"] for e in block["hand"]], [e["symbol"] for e in block["hand_stale"]], sorted(
            d["symbol"] for d in block["drops"] if d["rebalance_date"] == D.isoformat())
        want = ["DDD", "FFF"], ["FFF"], ["DDD", "FFF"]
        if got != want:
            out.append(f"{RY} {key}: the hand list, its stale entries and the drops on {D} are {got}, want {want}")
    if runs["new", "--exchange"] != runs["old", "--exchange"]:
        out.append(f"{RY} --exchange: the run's results changed from {TYPED_MAIN[RY]}'s")
    names = [runs["new", by].pop("universe") for by in ("--preset", "--exchange")]
    if runs["new", "--preset"] != runs["new", "--exchange"] or names[0] == names[1]:
        out.append(f"{RY}: --preset us and --exchange differ beyond the universe's name {names}")
    return out


def hand_screen_failures(patch=None):
    """rising-yield's screen on --preset us with US_HAND: each listed line leaves the NYSE book to its same-ISIN twin,
    and one stderr line names FFF's stale entry alone. patch: as parity_failures'."""
    scr, bt = screen_module(RY)
    bt.YIELD_HAND = US_HAND
    with patch(scr, bt, screens) if patch else contextlib.nullcontext():
        try:
            text, err = screen_main(scr, source(RY), ["--preset", "us", "--date", D.isoformat(), "--csv"])
        except (Exception, SystemExit) as e:
            return [f"error: {RY} --preset us: {type(e).__name__}: {e}"]
    got, out = [r[1] for r in list(csv.reader(io.StringIO(text)))[1:]], []
    want = [{"DDD": "CCC", "FFF": "EEE"}.get(s, s) for s in live(RY_BOOKS[("NYSE", D)])]
    if got != want:
        out.append(f"{RY} --preset us picked {got}, want {want}")
    stale = [line for line in err.splitlines() if "hand_stale" in line]
    if len(stale) != 1 or "FFF" not in stale[0] or "DDD" in stale[0]:
        out.append(f"{RY} --preset us: the stale entries on stderr are {stale}, want one line naming FFF alone")
    return out


# ---------------------------------------------------------------- the Graham topics' own checks
GRAHAM_MAIN = "79cdcdb"     # main before the Graham screens moved onto screens.py
GRAHAM_CCY = {GNN: "ncav_ccy_excluded", GN: "gn_ccy_excluded"}


def git_text(ref, path):
    return subprocess.run(["git", "-C", ROOT, "show", f"{ref}:{path}"], capture_output=True, text=True,
                          check=True).stdout


def graham_results_failures():
    """Each Graham topic's main() with --exit-method drop --output on NYSE and OSL on priced_source, as on GRAHAM_MAIN
    and as now: the same JSON, with an invested period, and on NYSE the currency exclusion counted."""
    out = []
    for topic in GRAHAM:
        try:
            with tempfile.TemporaryDirectory() as tmp:
                old = tdc.topic_from_text(git_text(GRAHAM_MAIN, f"{topic}/backtest.py"), tmp,
                                          f"graham_old_{topic.replace('-', '_')}")
                new = load(topic, modname="graham_new")
                src = priced_source(topic, new)
                for ex in ("NYSE", "OSL"):
                    got = [results_json(mod, src, ex, tmp) for mod in (old, new)]
                    text, problem = without_lag_block(new, got[1])
                    if problem:
                        out.append(f"{topic} {ex}: {problem}")
                    got = [json.loads(got[0]), json.loads(text)]
                    if got[0] != got[1]:
                        out.append(f"{topic} {ex}: main()'s results changed from {GRAHAM_MAIN}'s")
                    if not any(not str(p.get("holdings", "CASH")).startswith("CASH") for p in got[1]["period_data"]):
                        out.append(f"{topic} {ex}: no invested period on the priced fixture")
                    if ex == "NYSE" and not got[1][GRAHAM_CCY[topic]]["total"]:
                        out.append(f"{topic} NYSE: {GRAHAM_CCY[topic]} counted no line")
        except Exception as e:
            out.append(f"error: {topic}: {type(e).__name__}: {e}")
    return out


def graham_closed_failures(patch=None):
    """Each Graham topic screened on NYSE on CLOSED_DAY, the day before today: its selector prices inside
    [day, day + 10], which holds no bar yet, so both clients give [] and raise nothing, and no sr-1 query runs.
    patch: as parity_failures'."""
    out = []
    for topic in GRAHAM:
        scr, bt = screen_module(topic)
        src = source(topic)
        if src.execute("SELECT count(*) FROM stock_eod WHERE date BETWEEN ? AND ?",
                       [CLOSED_DAY, CLOSED_DAY + timedelta(days=10)]).fetchone()[0]:
            return [f"error: the {topic} fixture trades within ten days of {CLOSED_DAY}"]
        with patch(scr, bt, screens) if patch else contextlib.nullcontext():
            for client in (tdc.FakeClient(src), tdc.EmptyBytesClient(src)):
                try:
                    with quiet():
                        got = scr.screen(client, ["NYSE"], CLOSED_DAY, today=CLOSED_DAY + timedelta(days=1))
                except Exception as e:
                    out.append(f"error: {topic} {type(client).__name__} on {CLOSED_DAY}: {type(e).__name__}: {e}")
                    continue
                if got:
                    out.append(f"{topic} NYSE on {CLOSED_DAY}, the day before today: {got}, want []")
                if any("_sr" in q for q in client.sqls):
                    out.append(f"{topic} NYSE on {CLOSED_DAY}: an sr-1 query ran with no picks")
    return out


def copy_line(src, sym, new, isin):
    """new: sym's rows in every table under another symbol, name and ISIN."""
    for (table,) in src.execute("SELECT DISTINCT table_name FROM information_schema.columns "
                                "WHERE column_name = 'symbol'").fetchall():
        src.execute(f"INSERT INTO {table} SELECT * REPLACE (? AS symbol) FROM {table} WHERE symbol = ?", [new, sym])
    src.execute("UPDATE profile SET isin = ?, companyName = 'Co ' || symbol WHERE symbol = ?", [isin, new])


def cut_source(topic, day):
    """graham_source plus CUTX, HOME's copy on its own ISIN, trading the day before day and on day + 1 alone."""
    src = graham_source(topic)
    copy_line(src, "HOME", "CUTX", "XX000CUTX000")
    src.execute("DELETE FROM stock_eod WHERE symbol = 'CUTX' AND date <> ?", [day - timedelta(days=1)])
    nxt = day + timedelta(days=1)
    src.execute("INSERT INTO stock_eod SELECT * REPLACE (CAST(? AS DATE) AS date, ? AS dateEpoch) FROM stock_eod "
                "WHERE symbol = 'CUTX'", [nxt, cf.ep(nxt)])
    return src


def graham_cut_failures(topic, patch=None):
    """The topic on NYSE on its newer day with today the day after: CUTX's one signal bar is today's, so it isn't
    listed; with today a day later it is. patch: as parity_failures'."""
    day = GRAHAM_DAYS[topic][0]
    scr, bt = screen_module(topic)
    src, got = cut_source(topic, day), {}
    with patch(scr, bt, screens) if patch else contextlib.nullcontext():
        for n in (1, 2):
            try:
                with quiet():
                    got[n] = [t[0] for t in scr.screen(tdc.FakeClient(src), ["NYSE"], day,
                                                       today=day + timedelta(days=n))]
            except Exception as e:
                return [f"error: {topic} NYSE {day}, today + {n}: {type(e).__name__}: {e}"]
    out = []
    if "CUTX" in got[1]:
        out.append(f"{topic} NYSE {day} with today the day after: CUTX listed on today's bar")
    if "CUTX" not in got[2]:
        return [f"error: {topic} NYSE {day} with today two days after: CUTX not listed, {got[2]}"]
    return out


OFF_DAY = date(2015, 9, 15)     # off both Graham grids


def graham_offgrid_failures(topic, patch=None):
    """The topic screened on NYSE on OFF_DAY, every line trading then and the day before: the screen's rows are the
    backtest's fetch over [OFF_DAY] and its screen_stocks run directly. patch: as parity_failures'."""
    src = graham_source(topic)
    trade_before(src, (OFF_DAY - timedelta(days=1), OFF_DAY))
    want, got, error = direct_and_screened(topic, src, OFF_DAY, patch, today=OFF_DAY + timedelta(days=30))
    if want is None:
        return [error]
    if not want:
        return [f"error: {topic} NYSE {OFF_DAY}: the direct run selected nothing"]
    if got is None:
        return [error]
    drop = CASES[topic].get("drop", ())
    want = [t for t in want if t[0] not in drop]
    if not same_rows(got, want):
        return [f"{topic} NYSE {OFF_DAY}: the screen returned {got}, want the direct run's {want}"]
    return []


def old_exchanges(topic, ref=GRAHAM_MAIN, name="EXCHANGES"):
    """run_all_exchanges.py's list of markets on ref, read by ast (never run)."""
    tree = ast.parse(git_text(ref, f"{topic}/run_all_exchanges.py"))
    return next(ast.literal_eval(n.value) for n in tree.body if isinstance(n, ast.Assign)
                and any(getattr(t, "id", None) == name for t in n.targets))


def resolved(flags):
    """(exchanges, universe name) a run_all row's flags resolve to, as the backtest resolves them."""
    from cli_utils import resolve_exchanges
    ap = argparse.ArgumentParser()
    ap.add_argument("--preset")
    ap.add_argument("--exchange")
    args = ap.parse_args(flags)
    args.global_bt = False
    return resolve_exchanges(args)


def run_all_module(topic, bt):
    """The topic's run_all_exchanges.py imported with bt as its backtest, any subprocess run or directory made
    recorded instead: (the module, what it ran or made)."""
    did = []
    folder = os.path.join(ROOT, topic)
    sys.path.insert(0, folder)
    try:
        with wh.bound("backtest", bt), \
                setattr_ctx(subprocess, "run", lambda *a, **k: did.append(("run", a))), \
                setattr_ctx(os, "makedirs", lambda *a, **k: did.append(("makedirs", a))), \
                setattr_ctx(__import__("pathlib").Path, "mkdir", lambda *a, **k: did.append(("mkdir", a))), quiet():
            mod = load(topic, "run_all_exchanges.py", modname=f"run_all_{topic.replace('-', '_')}")
    finally:
        sys.path.remove(folder)
    return mod, did


def graham_runall_failures(topic, patch=None):
    """GLOBAL_LEGS is the topic's run_all list on GRAHAM_MAIN: graham-net-net's EXCHANGES verbatim, graham-number's
    17 rows by name with the exchanges and universe name each row's flags resolve to. run_all builds its rows from
    it, each resolving as before (so its result files keep their names), and importing it runs and makes nothing.
    patch: as parity_failures'."""
    scr, bt = screen_module(topic)
    out = []
    with patch(scr, bt, screens) if patch else contextlib.nullcontext():
        try:
            was = old_exchanges(topic)
            legs = [(n, list(ex)) for n, ex in getattr(bt, "GLOBAL_LEGS", None) or []]
            run_all, did = run_all_module(topic, bt)
        except Exception as e:
            return [f"error: {topic}: run_all: {type(e).__name__}: {e}"]
    if did:
        out.append(f"{topic}: importing run_all_exchanges.py ran or made {did}")
    rows = [(n, list(x)) for n, x in run_all.EXCHANGES]
    if topic == GNN:
        if legs != was or rows != was:
            out.append(f"{topic}: GLOBAL_LEGS {legs} and run_all's rows {rows}, want {GRAHAM_MAIN}'s {was}")
        return out
    want = [(n, resolved(flags)) for n, flags in was]
    if legs != [(n, r[0]) for n, r in want]:
        out.append(f"{topic}: GLOBAL_LEGS {legs}, want {GRAHAM_MAIN}'s rows resolved, {[(n, r[0]) for n, r in want]}")
    if [(n, resolved(flags)) for n, flags in rows] != want:
        out.append(f"{topic}: run_all's rows {rows} resolve unlike {GRAHAM_MAIN}'s {was}")
    return out


def dogs_runall_failures(patch=None):
    """dogs-of-dow's GLOBAL_LEGS is run_all_exchanges.py's EXCHANGE_CONFIGS on TYPED_MAIN (read by ast), and run_all's
    main() writes the results it wrote there, leg for leg, on priced_source, whose NYSE, XETRA, STO, SIX and LSE
    legs hold lines (the seconds each leg took aside). patch: as parity_failures'."""
    scr, bt = screen_module(DOGS)
    text, out = git_text(TYPED_MAIN[DOGS], f"{DOGS}/run_all_exchanges.py"), []
    was = old_exchanges(DOGS, TYPED_MAIN[DOGS], "EXCHANGE_CONFIGS")
    with patch(scr, bt, screens) if patch else contextlib.nullcontext(), tempfile.TemporaryDirectory() as tmp:
        try:
            legs = [(n, list(ex)) for n, ex in getattr(bt, "GLOBAL_LEGS", None) or []]
            if legs != [(c["name"], c["exchanges"]) for c in was]:
                return [f"{DOGS}: GLOBAL_LEGS {legs}, want {TYPED_MAIN[DOGS]}'s run_all list {was}"]
            run_all, did = run_all_module(DOGS, bt)
            if did:
                out.append(f"{DOGS}: importing run_all_exchanges.py ran or made {did}")
            old_bt = tdc.topic_from_text(git_text(TYPED_MAIN[DOGS], f"{DOGS}/backtest.py"), tmp, "dogs_old")
            with wh.bound("backtest", old_bt):
                old = tdc.topic_from_text(text, tmp, "dogs_run_all_old")
            src, got = priced_source(DOGS, bt), []
            for mod in (old, run_all):
                path = os.path.join(tmp, f"{len(got)}.json")
                run_main(mod, tdc.FakeClient(src), ["--exit-method", "drop", "--output", path])
                with open(path) as fh:
                    got.append({leg: {k: v for k, v in node.items() if k != "elapsed_seconds"}
                                for leg, node in json.load(fh).items()})
        except Exception as e:
            return out + [f"error: {DOGS}: run_all: {type(e).__name__}: {e}"]
    done = [leg for leg, node in got[0].items() if node["status"] == "completed"]
    if old_bt.LAG_RULES["version"] != bt.LAG_RULES["version"]:    # moved since TYPED_MAIN
        for mod, legs in zip((old_bt, bt), got):
            for leg in set(done) & legs.keys():
                text, problem = without_lag_block(mod, json.dumps(legs[leg]))
                legs[leg] = json.loads(text)
                if problem:
                    out.append(f"{DOGS} {leg}: {problem}")
    if done != ["US_MAJOR", "XETRA", "STO", "SIX", "LSE"]:
        out.append(f"{DOGS}: run_all on {TYPED_MAIN[DOGS]} completed {done}")
    if list(got[0]) != list(got[1]) or got[0] != got[1]:
        changed = [leg for leg in {**got[0], **got[1]} if got[0].get(leg) != got[1].get(leg)]
        out.append(f"{DOGS}: run_all's results changed from {TYPED_MAIN[DOGS]}'s on {changed}")
    return out


LIVE = JANUARIES[0]     # the day the stand-in bar is tested on
# dogs-of-dow's XETRA lines for it: symbol -> (yield, its own shares or None, its key_metrics currency, its bars as
# (days from LIVE, close, volume, adjClose)). 20M shares size a line at its bar's close; the rest at the 5B cap.
STANDIN = {
    # BTWN's twin, buyable two days before LIVE but not on its last bar
    "ATWN": (0.18, None, "EUR", [(-2, 50.0, 1e6, 50.0), (-1, 50.0, 1e6, 0.5)]),
    "BTWN": (0.18, None, "EUR", [(-1, 50.0, 1e6, 50.0)]),
    "W14": (0.17, None, "EUR", [(-14, 50.0, 1e6, 50.0)]),               # a day too old
    "FX8": (0.16, None, "USD", [(-12, 50.0, 1e6, 50.0)]),               # its rate eight days old: over the ceiling
    "W13": (0.15, None, "USD", [(-13, 50.0, 1e6, 50.0)]),               # the oldest bar, its rate seven days old
    "ZVOL": (0.14, 2e7, "EUR", [(-5, 50.0, 1e6, 50.0), (-2, 30.0, 1e6, 0.0), (-1, 30.0, 0.0, 30.0)]),
    "LDAY": (0.13, 2e7, "EUR", [(-1, 30.0, 1e6, 30.0), (0, 50.0, 1e6, 50.0)]),
    "ENTR": (0.12, 2e7, "EUR", [(-1, 50.0, 1e6, 50.0), (1, 40.0, 1e6, 40.0)]),
    "UBAR": (0.11, None, "EUR", [(-1, 50.0, 1e6, 50.0), (1, 0.4, 1e6, 0.4)]),   # its entry bar is under 1.00
    # the same, and between the bars around it that one looks like a bad print
    "DIPB": (0.108, None, "EUR", [(-1, 50.0, 1e6, 50.0), (1, 0.4, 1e6, 0.4), (2, 50.0, 1e6, 50.0)]),
}
# today, in days from LIVE -> the XETRA book as (line, cap in billions of euros). The day after LIVE every line stands
# on its last traded bar; a day later ENTR, UBAR and DIPB have entry bars; at 12 days the entry window is over and only
# an entry bar counts.
STANDIN_BOOKS = {
    1: [("BTWN", 5), ("W13", 4.5), ("ZVOL", 1), ("LDAY", 1), ("ENTR", 1), ("UBAR", 5), ("DIPB", 5), ("NOI2", 5),
        ("NOI1", 5), ("HOME", 5)],
    12: [("ENTR", 0.8), ("NOI2", 5), ("NOI1", 5), ("HOME", 5), ("ATFL", 0.5), ("BBB", 5), ("DDD", 5), ("FFF", 5)],
}
STANDIN_BOOKS[2] = STANDIN_BOOKS[3] = [("BTWN", 5), ("W13", 4.5), ("ZVOL", 1), ("LDAY", 1), *STANDIN_BOOKS[12][:6]]
# with --no-next-day the entry window is LIVE to LIVE + 10, over once today is LIVE + 11
STANDIN_SAME_DAY = [("LDAY", 1), *STANDIN_BOOKS[12]]


@functools.lru_cache(maxsize=None)
def standin_source():
    """dogs-of-dow's fixture with STANDIN's lines on XETRA and one USDEUR close near LIVE, 20 days before it."""
    src = cf.clone(source(DOGS))
    for sym, (dy, shares, ccy, bars) in STANDIN.items():
        line = f"{sym}.DE"
        copy_line(src, "HOME.DE", line, f"DE00{sym:0<5}01")
        src.execute("DELETE FROM stock_eod WHERE symbol = ? AND date > ?", [line, cf.FYS[0]])
        src.execute("UPDATE financial_ratios SET dividendYield = ? WHERE symbol = ?", [dy, line])
        src.execute("UPDATE key_metrics SET reportedCurrency = ? WHERE symbol = ?", [ccy, line])
        if shares:
            src.execute("UPDATE income_statement SET weightedAverageShsOut = ? WHERE symbol = ?", [shares, line])
        for n, px, volume, adj in bars:
            day = LIVE + timedelta(days=n)
            src.execute("INSERT INTO stock_eod (symbol, date, dateEpoch, adjClose, volume, close)"
                        " VALUES (?, ?, ?, ?, ?, ?)", [line, day, cf.ep(day), adj, volume, px])
    src.execute("UPDATE profile SET isin = 'DE00TWIN0001' WHERE symbol IN ('ATWN.DE', 'BTWN.DE')")
    rate = LIVE - timedelta(days=20)
    src.execute("INSERT INTO forex_prices_daily VALUES ('USDEUR', ?, ?, 0.9)", [rate, cf.ep(rate)])
    return src


def standin_failures(patch=None):
    """dogs-of-dow outside the US on LIVE while its entry window is open: STANDIN_BOOKS through the screen, the day
    after LIVE also from the fetch and the selector themselves, without the screen's traded test; the same selector
    not told the day is provisional lists nothing; the same-day window ends a day earlier (STANDIN_SAME_DAY); the
    other legs' live books are their finished ones; and a leg with no price since 2009 lists nothing, whether the API
    sends an empty table or no bytes. patch: as parity_failures'."""
    scr, bt = screen_module(DOGS)
    src, out, leg = standin_source(), [], ["XETRA"]
    with patch(scr, bt, screens) if patch else contextlib.nullcontext():
        try:
            with quiet():
                got = {n: [t[:2] for t in scr.screen(tdc.FakeClient(src), leg, LIVE, today=LIVE + timedelta(days=n))]
                       for n in STANDIN_BOOKS}
                same_day = [t[:2] for t in screens.run_day(bt, tdc.FakeClient(src), leg, LIVE, offset_days=0,
                                                           today=LIVE + timedelta(days=11))]
                rules = taken(bt.screen_stocks, bt.leg_rules(leg))
                con = bt.fetch_data_via_api(tdc.FakeClient(src), leg, [LIVE], win=du.RunWindow(end_date=LIVE),
                                            provisional=True)
                direct = [tuple(t) for t in bt.screen_stocks(con, LIVE, provisional=True, **rules)]
                finished = bt.screen_stocks(con, LIVE, **rules)
                tomorrow = LIVE + timedelta(days=1)
                others = {ex: [t[0] for t in scr.screen(tdc.FakeClient(src), [ex], LIVE, today=tomorrow)]
                          for ex in ("LSE", "SAO", "OSL")}
                bare = cf.clone(src)
                bare.execute("DELETE FROM stock_eod WHERE date > ?", [cf.FYS[0]])
                empty = [scr.screen(client(bare), leg, LIVE, today=tomorrow)
                         for client in (tdc.FakeClient, tdc.EmptyBytesClient)]
        except Exception as e:
            return [f"error: {DOGS} on a live day: {type(e).__name__}: {e}"]
    for n, book, want in [*((f"today + {n}", b, STANDIN_BOOKS[n]) for n, b in got.items()),
                          ("same day, today + 11", same_day, STANDIN_SAME_DAY),
                          ("the selector itself", direct, STANDIN_BOOKS[1])]:
        if [s for s, _ in book] != [f"{s}.DE" for s, _ in want] or not all(
                abs(cap - 1e9 * b) < 1 for (_, cap), (_, b) in zip(book, want)):
            out.append(f"{DOGS} XETRA on {LIVE}, {n}: {book}, want {want}")
    if finished:
        out.append(f"{DOGS} XETRA: with no entry bar and provisional off the selector picked {finished}")
    want = {ex: LISTED_BOOKS[DOGS][(ex, LIVE)] for ex in others}
    if others != want:
        out.append(f"{DOGS} on {LIVE}, today + 1: {others}, want {want}")
    if empty != [[], []]:
        out.append(f"{DOGS} XETRA with no price since 2009: {empty}, want no pick")
    return out


def dow_failures(patch=None):
    """dogs-of-dow's --exchange NYSE ranks the whole Dow, TENX among it once it is listed on NASDAQ. With no cap filed
    for TENX the screen gives none (N/A in the table), and the backtest's selector keeps its 100 billion default.
    patch: as parity_failures'."""
    scr, bt = screen_module(DOGS)
    src, out, day = cf.clone(source(DOGS)), [], LISTED_DAYS[DOGS][0]
    want = live(LISTED_BOOKS[DOGS][("NYSE", day)])
    src.execute("UPDATE profile SET exchange = 'NASDAQ' WHERE symbol = 'TENX'")
    src.execute("UPDATE key_metrics SET marketCap = NULL WHERE symbol = 'TENX'")
    with patch(scr, bt, screens) if patch else contextlib.nullcontext():
        try:
            with quiet():
                caps = {t[0]: t[1] for t in scr.screen(tdc.FakeClient(src), ["NYSE"], day)}
                con = bt.fetch_data_via_api(tdc.FakeClient(src), ["NYSE"], [day])
                booked = dict(bt.screen_stocks(con, day, **bt.leg_rules(["NYSE"])))
            table, _ = screen_main(scr, src, ["--exchange", "NYSE", "--date", day.isoformat()])
        except (Exception, SystemExit) as e:
            return [f"error: {DOGS} with a Dow member on NASDAQ: {type(e).__name__}: {e}"]
    if list(caps) != want:
        out.append(f"{DOGS} NYSE on {day} with TENX on NASDAQ: {list(caps)}, want {want}")
    if caps.get("TENX", "absent") is not None or booked.get("TENX") != 1e11:
        out.append(f"{DOGS}: TENX's missing cap is {caps.get('TENX', 'absent')} on the screen (want None) and"
                   f" {booked.get('TENX')} in the backtest (want 1e11)")
    if [ln.split()[-2] for ln in table.splitlines() if " TENX " in ln] != ["N/A"]:
        out.append(f"{DOGS}: the table doesn't give TENX's cap as N/A:\n{table}")
    return out


def ordinary_failures(patch=None):
    """screens.non_ordinary on graham-net-net's fixture: COG kept on its line end, 2021-10-01, and dropped the day
    after; a pick with no profile row kept; CLR, an ended line with no profile row, dropped; DUPL, with HOME's profile
    row and the fund's, dropped; one query a call, none for no picks. patch: as parity_failures'."""
    src = graham_source(GNN)
    src.execute("INSERT INTO profile SELECT * REPLACE ('DUPL' AS symbol) FROM profile WHERE symbol IN ('HOME', ?)",
                [GRAHAM_FUND])
    cases = [(["COG", "HOME"], date(2021, 10, 1), set()), (["COG", "HOME"], date(2021, 10, 2), {"COG"}),
             (["NOPROF"], date(2021, 10, 2), set()), (["CLR", "HOME"], date(2023, 1, 2), {"CLR"}),
             (["DUPL", "HOME"], date(2021, 10, 2), {"DUPL"}), ([], date(2021, 10, 2), set())]
    out = []
    with patch(None, None, screens) if patch else contextlib.nullcontext():
        for syms, day, want in cases:
            client = tdc.FakeClient(src)
            try:
                got = set(screens.non_ordinary(client, syms, day))
            except Exception as e:
                out.append(f"error: non_ordinary({syms}, {day}): {type(e).__name__}: {e}")
                continue
            if got != want:
                out.append(f"non_ordinary({syms}, {day}): {sorted(got)}, want {sorted(want)}")
            if len(client.sqls) != (1 if syms else 0):
                out.append(f"non_ordinary({syms}, {day}) ran {len(client.sqls)} queries, want {1 if syms else 0}")
    return out


RULE_ATTRS = ("mode", "cfg", "sectors", "leg", "reach")


def rule_key(value):
    """What a leg_rules value is, to compare two builds of it: a number or None itself, an object its type and its
    settings (a DataChecks' mode and version, a UniverseRules' version, a SectorExclusion's sectors, a YieldGuard's leg
    and reach)."""
    if value is None or isinstance(value, (int, float)):
        return value
    return (type(value).__name__, *(getattr(value, a, None) for a in RULE_ATTRS))


def taken(func, rules):
    """The leg_rules items func takes, by its argument names."""
    params = inspect.signature(func).parameters
    return {k: v for k, v in rules.items() if k in params}


def rules_failures(topic, patch=None):
    """The backtest's run hands the fetch and every screen_stocks call (and a Graham topic's both ccy_excluded
    passes) the very objects and floor its one leg_rules call gave (the same object, or an equal number), on each
    fixture leg; and on the case's first (leg, T) the screen's fetch and selector get rules equal to those (rule_key),
    each key to whichever of the two takes it. patch: as parity_failures'."""
    out, books, first = [], CASES[topic]["books"], None
    scr, bt = screen_module(topic)
    for ex in dict.fromkeys(ex for ex, _ in books):
        try:
            ref = reference(topic, ex)
        except Exception as e:
            return [f"error: {topic} {ex}: the reference run: {type(e).__name__}: {e}"]
        rules = ref.made[0][1] if ref.made else {}
        first = rules if first is None else first
        if topic in TYPED or topic in GRAHAM:
            want = {"mktcap_min": GRAHAM_FLOOR[topic](ex.split(",")) if topic in GRAHAM else get_mktcap_threshold([ex]),
                    **dict.fromkeys(SWITCHES.get(topic, ()), False)}
            if topic == DOGS:
                want["use_dow"] = ex == "NYSE"
            if rules != want:
                out.append(f"{topic} {ex}: leg_rules gave {rules}, want {want}")
        called = {"fetch_data_via_api", "screen_stocks", *(["ccy_excluded"] if topic in GRAHAM else [])}
        if {name for name, _ in ref.seen} != called:
            out.append(f"{topic} {ex}: the run called {sorted({name for name, _ in ref.seen})}, want {sorted(called)}")
        if topic in GRAHAM and sorted({bool(k.get("receipts")) for n, k in ref.seen if n == "ccy_excluded"}) != [
                False, True]:
            out.append(f"{topic} {ex}: main() didn't run both ccy_excluded passes (lines and receipts)")
        for name, kwargs in ref.seen:
            wrong = [k for k, v in taken(getattr(bt, name), rules).items()
                     if not (kwargs.get(k) is v or isinstance(v, (int, float)) and kwargs.get(k) == v)]
            if wrong:
                out.append(f"{topic} {ex}: the run hands {name} {wrong} other than leg_rules gave")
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
                scr.screen(tdc.FakeClient(source(topic)), ex.split(","), day)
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
                   "sweden:STO", "malaysia:KLS", "indonesia:JKT"],
              "cyclical-timing": ["us:NYSE,NASDAQ,AMEX", "india:NSE", "germany:XETRA", "uk:LSE", "canada:TSX",
                                  "china:SHZ,SHH", "hongkong:HKSE", "japan:JPX", "korea:KSC", "australia:ASX",
                                  "taiwan:TAI,TWO", "sweden:STO", "switzerland:SIX", "brazil:SAO", "southafrica:JNB",
                                  "saudi:SAU"],
              DS: ["us:NYSE,NASDAQ,AMEX", "uk:LSE", "japan:JPX", "germany:XETRA", "canada:TSX", "india:NSE", "sweden:STO",
                   "china:SHZ,SHH", "hongkong:HKSE", "switzerland:SIX", "australia:ASX", "korea:KSC", "taiwan:TAI",
                   "france:PAR", "southafrica:JNB"],
              LD: ["us:NYSE,NASDAQ,AMEX", "india:NSE", "japan:JPX", "uk:LSE", "china:SHZ,SHH", "hongkong:HKSE", "korea:KSC",
                   "taiwan:TAI,TWO", "germany:XETRA", "canada:TSX", "thailand:SET", "sweden:STO", "switzerland:SIX",
                   "singapore:SES", "southafrica:JNB"],
              PS: ["us:NYSE,NASDAQ,AMEX", "india:NSE", "china:SHZ,SHH", "hongkong:HKSE", "taiwan:TAI", "thailand:SET",
                   "germany:XETRA", "korea:KSC", "canada:TSX", "sweden:STO", "switzerland:SIX", "southafrica:JNB",
                   "norway:OSL", "singapore:SES", "brazil:SAO", "malaysia:KLS", "japan:JPX", "uk:LSE"],
              DCF: ["us:NYSE,NASDAQ,AMEX", "india:NSE", "china:SHZ,SHH", "germany:XETRA", "hongkong:HKSE", "korea:KSC",
                    "taiwan:TAI,TWO", "thailand:SET", "canada:TSX", "australia:ASX", "sweden:STO", "uk:LSE", "japan:JPX",
                    "switzerland:SIX", "brazil:SAO", "singapore:SES", "saudi:SAU"],
              FY: ["US_MAJOR:NYSE,NASDAQ,AMEX", "Canada:TSX,TSXV", "LSE:LSE", "XETRA:XETRA", "SIX:SIX", "STO:STO",
                   "OSL:OSL", "NSE:NSE", "China:SHZ,SHH", "HKSE:HKSE", "JPX:JPX", "KSC:KSC", "Taiwan:TAI,TWO",
                   "SET:SET", "SAU:SAU", "TLV:TLV"],
              FC: ["us:NYSE,NASDAQ,AMEX", "india:NSE", "germany:XETRA", "uk:LSE", "canada:TSX", "china:SHZ,SHH",
                   "hongkong:HKSE", "japan:JPX", "korea:KSC", "switzerland:SIX", "sweden:STO", "norway:OSL",
                   "taiwan:TAI", "thailand:SET", "singapore:SES", "southafrica:JNB", "saudi:SAU", "israel:TLV"],
              RA: ["us:NYSE,NASDAQ,AMEX", "india:NSE", "japan:JPX", "uk:LSE", "china:SHZ,SHH", "hongkong:HKSE",
                   "korea:KSC", "taiwan:TAI,TWO", "germany:XETRA", "canada:TSX", "thailand:SET", "sweden:STO",
                   "switzerland:SIX", "singapore:SES", "southafrica:JNB"],
              PE: ["us:NYSE,NASDAQ,AMEX", "india:NSE", "japan:JPX", "uk:LSE", "china:SHZ,SHH", "hongkong:HKSE",
                   "taiwan:TAI,TWO", "thailand:SET", "germany:XETRA", "korea:KSC", "canada:TSX", "sweden:STO",
                   "switzerland:SIX"],
              CC: ["us:NYSE,NASDAQ,AMEX", "india:NSE", "germany:XETRA", "china:SHZ,SHH", "hongkong:HKSE", "japan:JPX",
                   "canada:TSX,TSXV", "uk:LSE", "switzerland:SIX", "sweden:STO", "korea:KSC", "brazil:SAO",
                   "taiwan:TAI,TWO", "singapore:SES", "southafrica:JNB", "france:PAR"],
              DG: ["us:NYSE,NASDAQ,AMEX", "uk:LSE", "japan:JPX", "germany:XETRA", "canada:TSX", "india:NSE", "sweden:STO",
                   "china:SHZ,SHH", "hongkong:HKSE", "switzerland:SIX", "australia:ASX", "taiwan:TAI", "korea:KSC",
                   "southafrica:JNB"],
              RY: ["us:NYSE,NASDAQ,AMEX", "uk:LSE", "japan:JPX", "germany:XETRA", "canada:TSX", "india:NSE", "sweden:STO",
                   "china:SHZ,SHH", "hongkong:HKSE", "switzerland:SIX", "australia:ASX", "taiwan:TAI", "korea:KSC",
                   "southafrica:JNB", "singapore:SES", "brazil:SAO", "thailand:SET"]}
# topics whose grid ends in a typed year (their --global asks for no run window), each with a NYSE leg-day its
# mutants run on
TYPED_LEG = {DS: ("NYSE", D), LD: ("NYSE", D), PS: ("NYSE", D), DCF: ("NYSE", DCF_DAY),
             **{t: ("NYSE", days[0]) for t, days in LISTED_DAYS.items()}}
TYPED = set(TYPED_LEG)


def global_failures(topic):
    """--global reads the topic's one GLOBAL_LEGS: with it set to SENTINEL_LEGS, the screen's main() takes the day
    for those legs (screen_day) and runs those legs in order and no other, and the backtest's main() takes its end
    date for them (RunWindow.from_args, keyed as the backtest keys its legs; none for a TYPED topic) and hands
    run_single the same legs. GLOBAL_WAS' topics' GLOBAL_LEGS is its main()'s list before the move. cash-conversion's
    legs are preset names, which key its results. A Graham backtest's and dogs-of-dow's --global stays one pooled
    run: its fetch gets exchanges None, its floor the global default (pooled_run)."""
    scr, bt = cyc_screen_module() if topic == CYC else screen_module(topic)
    out, days, ran, run, windows = [], [], [], [], []
    legs_now = getattr(bt, "GLOBAL_LEGS", None)
    if topic in GLOBAL_WAS and [f"{n}:{','.join(ex)}" for n, ex in legs_now or []] != GLOBAL_WAS[topic]:
        return [f"{topic}: GLOBAL_LEGS {legs_now}, want main()'s list as it was, {GLOBAL_WAS[topic]}"]
    spy_window = types.SimpleNamespace(from_args=lambda args, client, legs: windows.append(dict(legs)))
    sentinel = list(zip(("france", "sweden"), (ex for _, ex in SENTINEL_LEGS))) if topic == CC else SENTINEL_LEGS
    one_leg = next(n for n in ("run_single", "_run_single", "run_single_exchange", "run_backtest") if hasattr(bt, n))

    def leg_run(_first, ex, *a, **k):       # run_single_exchange(args, preset name, {"name", "exchanges"})
        run.append(list(a[0]["exchanges"] if topic == CC else ex))
        return {"universe": ex, "error": "a stand-in"}
    try:
        with setattr_ctx(bt, "GLOBAL_LEGS", sentinel), \
                setattr_ctx(screens, "screen_day", lambda client, legs, today=None: days.append(dict(legs)) or D), \
                setattr_ctx(screens, "run_day", lambda mod, client, ex, *a, **k: ran.append(list(ex)) or []):
            doc, _ = screen_main(scr, duckdb.connect(), ["--global", "--json"])
            if topic in POOLED:
                pooled = pooled_run(bt, "size_excluded" if topic == DOGS else "ccy_excluded")
            else:
                argv, sys.argv = sys.argv, ["backtest.py", "--global"]
                try:
                    with setattr_ctx(bt, "RunWindow", spy_window), \
                            setattr_ctx(bt, "CetaResearch", lambda **_k: None), \
                            setattr_ctx(bt, one_leg, leg_run), quiet():
                        bt.main()
                finally:
                    sys.argv = argv
    except (Exception, SystemExit) as e:
        return out + [f"error: {topic} --global: {type(e).__name__}: {e}"]
    legs = [ex for _, ex in SENTINEL_LEGS]
    if days != [dict(sentinel)] or ran != legs or [g.get("leg") for g in json.loads(doc)] != [n for n, _ in sentinel]:
        out.append(f"{topic}: the screen's --global took its day for {days}, ran {ran} and printed {doc[:200]}")
    if topic in POOLED:
        floor = GRAHAM_FLOOR.get(topic, get_mktcap_threshold)(None)
        if pooled != ([None], {floor}):
            out.append(f"{topic}: the backtest's --global fetched for {pooled[0]} at floors {pooled[1]}, want one "
                       f"pooled run ([None]) at the global default {floor}")
    elif windows != ([] if topic in TYPED else [{"_".join(ex): ex for ex in legs}]) or run != legs:
        out.append(f"{topic}: the backtest's --global took its end date for {windows} and ran {run}")
    return out


class StopRun(Exception):
    pass


POOLED = (*GRAHAM, DOGS)


def pooled_run(bt, count):
    """A POOLED backtest's main() with --global, stopped at run_backtest: (the exchanges each fetch got, the floors
    run_backtest and count, its count of excluded lines, got)."""
    fetched, floors = [], set()

    def stop(con, dates, mktcap_min, *a, **k):
        floors.add(mktcap_min)
        raise StopRun

    with setattr_ctx(bt, "fetch_data_via_api", lambda client, exchanges, *a, **k: fetched.append(exchanges)
                     or duckdb.connect()), \
            setattr_ctx(bt, count, lambda con, d, mktcap_min, *a, **k: floors.add(mktcap_min) or 0), \
            setattr_ctx(bt, "run_backtest", stop):
        try:
            run_main(bt, None, ["--global", "--exit-method", "drop"])
        except StopRun:
            pass
    return fetched, floors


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
def window_failures(patch=None):
    """screens.window_dates on each case (patch: as parity_failures', given no screen or backtest)."""
    with patch(None, None, screens) if patch else contextlib.nullcontext():
        return _window_failures()


def _window_failures():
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
        (CYC, D, far): [PRIOR_JULY, D, date(2016, 7, 1)],
        (CYC, date(2001, 7, 1), far): [date(2001, 7, 1), date(2002, 7, 1)],     # from BACKTEST_START, 2001
        # no data checks and no price lookback: the day alone, on its grid or off it, whatever the end
        **{(t, day, end): [day] for t, (_ex, grid_day) in TYPED_LEG.items()
           for day, end in ((grid_day, far), (date(2015, 9, 15), far), (grid_day, grid_day + timedelta(days=30)))},
        (PS, date(2015, 7, 2), far): [date(2015, 7, 2)],    # the day after a grid date: not that date's window
        # the Graham topics, no data checks and no lookback either: the day alone, on the grid or off it
        **{(t, day, far): [day] for t in GRAHAM for day in (GRAHAM_DAYS[t][0], OFF_DAY)},
        # no data checks, a 30-day lookback: a grid date d is in when [d, d + 11] meets [day - 30, day), so up to
        # 41 days before day
        (LOOKBACK, date(2015, 8, 5), far): [D, date(2015, 8, 5)],
        (LOOKBACK, D + timedelta(days=41), far): [D, D + timedelta(days=41)],
        (LOOKBACK, D + timedelta(days=42), far): [D + timedelta(days=42)],
        (LOOKBACK, date(2016, 1, 15), far): [date(2016, 1, 1), date(2016, 1, 15)],    # over the year's turn
        (LOOKBACK, D, far): [D],
        (LOOKBACK, date(2015, 8, 5), date(2015, 6, 30)): [date(2015, 8, 5)],          # D after end
    }
    out = []
    for (topic, day, end), want in cases.items():
        try:
            got = screens.window_dates(LOOKBACK_MOD if topic == LOOKBACK else load(topic), day, end)
        except Exception as e:
            return [f"error: window_dates: {type(e).__name__}: {e}"]
        if got != want:
            out.append(f"window_dates({topic}, {day}, {end}): {got}, want {want}")
    return out


# A topic with no data checks and a 30-day price lookback on the quarterly calendar.
LOOKBACK = "a 30-day lookback"
LOOKBACK_MOD = types.SimpleNamespace(PRICE_LOOKBACK_DAYS=30, BACKTEST_START=2000, DEFAULT_FREQUENCY="quarterly",
                                     DEFAULT_REBALANCE_MONTHS=[1, 4, 7, 10])


CUT_BOOK = ["AAA", "DDD", "FFF", "FLOR", "FRGN", "HOME", "NOI1", "NOI2"]
RECENT = {5: True, 11: True, 12: False}   # --date D with today D + n: whether the picks are provisional
RECENT_SAME_DAY = {10: True, 11: False}   # the same with --no-next-day, whose entry window ends a day earlier


def cut_failures(patch=None):
    """deleveraging on NYSE on D with today D + 1: BBB's entry bar (D + 1) is today's, so the fetch doesn't read it
    and the twin goes to AAA; a screen on today itself is refused. Each TYPED topic the same: BBB not listed."""
    out = []
    for topic in sorted(TYPED):
        scr, bt = screen_module(topic)
        with patch(scr, bt, screens) if patch else contextlib.nullcontext():
            try:
                with quiet():
                    got = [t[0] for t in scr.screen(tdc.FakeClient(source(topic)), ["NYSE"], D,
                                                    today=D + timedelta(days=1))]
            except Exception as e:
                out.append(f"error: {topic}: a screen on the day before today: {type(e).__name__}: {e}")
                continue
        if "BBB" in got:
            out.append(f"{topic}: a screen on the day before today read today's bar: it picked {got}")
    scr, bt = screen_module(DELEV)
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


def day_source(thin=False):
    """The two tables screen_day reads: five NYSE lines and SPY trading every weekday of the 60 days to FRIDAY, and
    two XETRA lines trading on them (thin: on FRIDAY alone, a zero median) with no bar of XETRA's benchmark. SGX has
    no line."""
    src = duckdb.connect()
    src.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR)")
    src.execute("CREATE TABLE stock_eod(symbol VARCHAR, date DATE, adjClose DOUBLE, volume DOUBLE)")
    lines = ["HOME", "BBB", "DDD", "FFF", "NOI1"]
    src.execute("INSERT INTO profile VALUES " + wh.values(
        [(s, "NYSE") for s in lines] + [("HOME.DE", "XETRA"), ("BBB.DE", "XETRA")]))
    src.execute("INSERT INTO stock_eod VALUES " + wh.values(
        (s, d.isoformat(), 50.0, 1e6) for s in ["SPY", *lines, "HOME.DE", "BBB.DE"]
        for d in tdc.weekdays(FRIDAY - timedelta(days=59), FRIDAY)))
    if thin:
        src.execute("UPDATE stock_eod SET volume = 0 WHERE symbol LIKE '%.DE' AND date < ?", [FRIDAY])
    return src


def left_out_lines(err):
    """screen_day's stderr lines that leave a leg out."""
    return [ln for ln in err.splitlines() if "left out" in ln]


def day_failures(patch=None):
    """screen_day on Sunday: Friday for NYSE; with SGX, a leg with no line, left out and named in one stderr line;
    SGX alone, and XETRA (lines but no benchmark bar, so no good day), still refused, also when its lines trade on
    FRIDAY alone. patch: as parity_failures'."""
    out = []
    with patch(None, None, screens) if patch else contextlib.nullcontext():
        out += _day_failures()
    return out


def _day_failures():
    out = []
    for legs, want_left in (({"NYSE": ["NYSE"]}, []), ({"NYSE": ["NYSE"], "singapore": ["SGX"]}, ["singapore"])):
        err = io.StringIO()
        try:
            with quiet(), contextlib.redirect_stderr(err):
                got = screens.screen_day(tdc.FakeClient(day_source()), legs, today=SUNDAY)
        except Exception as e:
            out.append(f"error: screen_day {sorted(legs)}: {type(e).__name__}: {e}")
            continue
        left = left_out_lines(err.getvalue())
        if got != FRIDAY:
            out.append(f"screen_day {sorted(legs)} on Sunday {SUNDAY}: {got}, want Friday {FRIDAY}")
        if len(left) != len(want_left) or not all(n in ln for n, ln in zip(want_left, left)):
            out.append(f"screen_day {sorted(legs)} printed {left}, want one line naming each of {want_left}")
    germany = {"NYSE": ["NYSE"], "germany": ["XETRA"]}
    for legs, thin in (({"singapore": ["SGX"]}, False), (germany, False), (germany, True)):
        try:
            with quiet(), contextlib.redirect_stderr(io.StringIO()):
                got = screens.screen_day(tdc.FakeClient(day_source(thin)), legs, today=SUNDAY)
            out.append(f"screen_day {sorted(legs)}{' (thin XETRA)' if thin else ''} gave {got}, want it refused")
        except ValueError:
            pass
        except Exception as e:
            out.append(f"error: screen_day {sorted(legs)}: {type(e).__name__}: {e}")
    return out


CLOSED_DAY = date(2015, 7, 5)   # a Sunday: with today the Monday after, the screen's price window holds no bar


def closed_day_failures(patch=None, topics=None):
    """Each typed or WINDOW topic screened on NYSE on CLOSED_DAY, the day before today: its fetch's price window holds
    no bar, which the API sends as no bytes (EmptyBytesClient). The picks are those of a client sending the empty table
    with its columns (FakeClient), and the run raises nothing. The fetch gets the day alone: a data-checks topic's
    nearby windows hold bars. patch: as parity_failures'; topics: these alone."""
    out = []
    for topic in topics or sorted({*TYPED, *WINDOW}):
        scr, bt = screen_module(topic)
        src = source(topic)
        if src.execute("SELECT count(*) FROM stock_eod WHERE date = ?", [CLOSED_DAY]).fetchone()[0]:
            return [f"error: the {topic} fixture trades on {CLOSED_DAY}"]
        books = []
        with (setattr_ctx(screens, "window_dates", lambda mod, day, end: [day]),
              patch(scr, bt, screens) if patch else contextlib.nullcontext()):
            for client in (tdc.FakeClient(src), tdc.EmptyBytesClient(src)):
                try:
                    with quiet():
                        books.append(screens.run_day(bt, client, ["NYSE"], CLOSED_DAY,
                                                     today=CLOSED_DAY + timedelta(days=1)))
                except Exception as e:
                    books.append(f"{type(e).__name__}: {e}")
        if not isinstance(books[0], list) or not books[0] or books[1] != books[0]:
            out.append(f"{topic} NYSE on {CLOSED_DAY}, the day before today: {books[1]} with no price bytes,"
                       f" want the picks with an empty price table, {books[0]}")
    return out


def empty_leg_failures():
    """dcf-discount's main() with --global and no --date, its GLOBAL_LEGS us and singapore (SGX, no line), today the
    day after DCF_DAY, SPY and every NYSE line trading each weekday of the 60 days to DCF_DAY: one stderr line
    leaves singapore out of the day, and the output is --global --date DCF_DAY's, us's picks and singapore empty."""
    scr, bt = screen_module(DCF)
    src = CASES[DCF]["source"]()
    syms = [r[0] for r in src.execute("SELECT DISTINCT p.symbol FROM profile p WHERE p.exchange = 'NYSE'").fetchall()]
    add_bars(src, ["SPY", *syms], [(d, 50.0) for d in tdc.weekdays(DCF_DAY - timedelta(days=59), DCF_DAY)])
    legs = [("us", ["NYSE"]), ("singapore", ["SGX"])]
    try:
        with setattr_ctx(bt, "GLOBAL_LEGS", legs), \
                setattr_ctx(screens, "utc_today", lambda: DCF_DAY + timedelta(days=1)):
            dated, _ = screen_main(scr, src, ["--global", "--date", DCF_DAY.isoformat(), "--json"])
            undated, err = screen_main(scr, src, ["--global", "--json"])
    except (Exception, SystemExit) as e:
        return [f"error: main --global with an empty leg: {type(e).__name__}: {e}"]
    out, left = [], left_out_lines(err)
    if len(left) != 1 or "singapore" not in left[0]:
        out.append(f"main --global printed {left} on stderr, want one line leaving singapore out")
    try:
        dated, undated = json.loads(dated), json.loads(undated)
    except ValueError:
        return out + [f"main --global --json printed {dated!r} and {undated!r}"]
    picks = {g.get("leg"): [p["symbol"] for p in g.get("picks", [])] for g in undated}
    if [g.get("leg") for g in undated] != ["us", "singapore"] or not picks["us"] or picks["singapore"]:
        out.append(f"main --global with no --date picked {picks}, want us's picks and singapore empty")
    if [{**g, "provisional": None} for g in undated] != [{**g, "provisional": None} for g in dated]:
        out.append(f"main --global with no --date printed {undated}, want --date {DCF_DAY}'s {dated}")
    return out


def dcf_singapore_global_failures(patch=None):
    """dcf-discount's real GLOBAL_LEGS maps singapore to SES (matching EXCHANGE_PRESETS), and both --global backtest
    run_single and screen.py --global select SES Singapore lines on an offline fixture, with Singapore participating
    in screen_day's common-day choice (US trades one day past DCF_DAY; Singapore ends on DCF_DAY)."""
    scr, bt = screen_module(DCF)
    src = CASES[DCF]["source"]()
    # Keep NYSE lines plus one qualifying Singapore (SES) line so only us and singapore are listed in profile.
    src.execute("DELETE FROM profile WHERE exchange != 'NYSE'")
    nyse_syms = [r[0] for r in src.execute("SELECT DISTINCT symbol FROM profile").fetchall()]
    sg_cap = float(get_mktcap_threshold(["SES"]))
    src.execute("INSERT INTO profile (symbol, exchange, country, isin, sector, marketCap, isActivelyTrading, currency,"
                " isAdr, isFund, isEtf, companyName) VALUES ('SG_OK.SI', 'SES', 'SG', 'SG0000000001', 'Industrials',"
                " ?, TRUE, 'SGD', FALSE, FALSE, FALSE, 'Co SG_OK.SI')", [sg_cap])
    src.execute("INSERT INTO cash_flow_statement (symbol, period, date, dateEpoch, freeCashFlow, reportedCurrency)"
                " VALUES ('SG_OK.SI', 'FY', ?, ?, ?, 'SGD')", [cf.FYS[-1], cf.ep(cf.FYS[-1]), 0.30 * sg_cap])
    src.execute("INSERT INTO key_metrics (symbol, period, date, dateEpoch, marketCap)"
                " VALUES ('SG_OK.SI', 'FY', ?, ?, ?)", [cf.FYS[-1], cf.ep(cf.FYS[-1]), sg_cap])
    # US trades one weekday past DCF_DAY while Singapore ends on DCF_DAY, so undated --global picks DCF_DAY only
    # when Singapore participates in screen_day's common-day choice.
    add_bars(src, ["SPY", *nyse_syms],
             [(d, 50.0) for d in tdc.weekdays(DCF_DAY - timedelta(days=59), DCF_DAY + timedelta(days=1))])
    add_bars(src, ["^STI", "SG_OK.SI"],
             [(d, 50.0) for d in tdc.weekdays(DCF_DAY - timedelta(days=59), DCF_DAY)])
    out = []
    with patch(scr, bt, screens) if patch else contextlib.nullcontext():
        sg_ex = dict(bt.GLOBAL_LEGS).get("singapore")
        want_ex = EXCHANGE_PRESETS["singapore"]["exchanges"]
        if sg_ex != want_ex:
            out.append(f"dcf-discount GLOBAL_LEGS singapore is {sg_ex}, want {want_ex}")
        # Exercise the real run_single -> fetch_data_via_api -> run_backtest -> screen_stocks path for --global's
        # singapore leg (skipping the other 16 legs to keep the check fast).
        sg_calls = {}
        orig_run_single, orig_screen = bt.run_single, bt.screen_stocks

        def _spy_screen(con, day, mktcap_min, *a, **k):
            rows = orig_screen(con, day, mktcap_min, *a, **k)
            sg_calls[day] = [r[0] for r in rows]
            return rows

        def _run_sg_only(cr, exchanges, *a, **k):
            return orig_run_single(cr, exchanges, *a, **k) if exchanges == sg_ex else None

        argv, sys.argv = sys.argv, ["backtest.py", "--global", "--exit-method", "drop"]
        try:
            with setattr_ctx(bt, "CetaResearch", lambda **_k: tdc.FakeClient(src)), \
                    setattr_ctx(bt, "run_single", _run_sg_only), \
                    setattr_ctx(bt, "screen_stocks", _spy_screen), quiet():
                bt.main()
        except (Exception, SystemExit) as e:
            return out + [f"error: dcf-discount backtest --global: {type(e).__name__}: {e}"]
        finally:
            sys.argv = argv
        if sg_calls.get(DCF_DAY) != ["SG_OK.SI"]:
            out.append(f"dcf-discount backtest --global singapore book on {DCF_DAY} is {sg_calls.get(DCF_DAY)},"
                       " want ['SG_OK.SI']")
        # Screen --global (dated and undated) on the real GLOBAL_LEGS
        try:
            with setattr_ctx(screens, "utc_today", lambda: DCF_DAY + timedelta(days=2)):
                dated, _ = screen_main(scr, src, ["--global", "--date", DCF_DAY.isoformat(), "--json"])
                undated, err = screen_main(scr, src, ["--global", "--json"])
        except (Exception, SystemExit) as e:
            return out + [f"error: dcf-discount screen --global: {type(e).__name__}: {e}"]
        sg_left = [ln for ln in left_out_lines(err) if "singapore" in ln]
        if sg_left:
            out.append(f"dcf-discount screen --global left singapore out on stderr: {sg_left}")
        try:
            dated, undated = json.loads(dated), json.loads(undated)
        except ValueError:
            return out + [f"dcf-discount screen --global --json printed {dated!r} and {undated!r}"]
        days = {g.get("day") for g in undated}
        if days != {DCF_DAY.isoformat()}:
            out.append(f"dcf-discount screen --global undated chose days {sorted(days)}, want {[DCF_DAY.isoformat()]}")
        picks = {g.get("leg"): [p["symbol"] for p in g.get("picks", [])] for g in undated}
        if picks.get("singapore") != ["SG_OK.SI"] or not picks.get("us"):
            out.append(f"dcf-discount screen --global picked {picks}, want us non-empty and singapore ['SG_OK.SI']")
        if [{**g, "provisional": None} for g in undated] != [{**g, "provisional": None} for g in dated]:
            out.append(f"dcf-discount screen --global undated {undated} != dated {dated}")
    return out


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


def main_failures(patch=None):
    """deleveraging's main() on the NYSE leg on D: the table, --json, --output, an empty leg, the default day,
    --global, --no-next-day and the refused flags. patch: as parity_failures'."""
    if patch:
        with patch(*screen_module(DELEV), screens):
            return main_failures()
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
            for n, late in RECENT_SAME_DAY.items():
                with setattr_ctx(screens, "utc_today", lambda n=n: D + timedelta(days=n)):
                    same_day, _ = screen_main(
                        scr, src, ["--exchange", "NYSE", "--date", D.isoformat(), "--no-next-day", "--json"])
                if json.loads(same_day).get("provisional") is not late:
                    out.append(f"main --no-next-day --date {D} with today D + {n}: provisional should be {late}")
        if offsets != [0] * len(RECENT_SAME_DAY):
            out.append(f"main --no-next-day passed offset_days {offsets} to screen_stocks, want 0 each time")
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


# ---------------------------------------------------------------- cyclical-timing
CYC = "cyclical-timing"
CYC_LEGS = ("NYSE", "XETRA", "LSE")
CYC_GRID = du.generate_rebalance_dates(2001, TYPED_END, "annual", [7])
OLD_CYC = "9321cf6"     # main before cyclical-timing's backtest gave select
# git show reads this pre-select version for the control and the own_gate mutant.
_CYC = {}


def cap_evidence(src, sym):
    """Check M's evidence against sym's FY caps: on each FY end a close of 50 and an unadjusted close of 5, so its
    price factor is 10 (cap_over_pf, divisor 10)."""
    for fy in cf.FYS:
        src.execute("INSERT INTO stock_eod (symbol, date, dateEpoch, adjClose, volume, close) VALUES (?, ?, ?, 50, 1e6,"
                    " 50)", [sym, fy, cf.ep(fy)])
        src.execute("INSERT INTO stock_prices_non_split_adjusted_daily VALUES (?, ?, ?, 5, 1e6)", [sym, fy, cf.ep(fy)])


def shrinker(src, sym, ex, country, ccy):
    """An Energy line whose FY2014 revenue (800) is under its FY2013 one, with ROE 0.02: counted in the signal,
    never picked."""
    add_line(src, sym, ex, country, f"{country}00{sym.split('.')[0]}01", ccy, 5e9)
    src.execute("UPDATE profile SET sector = 'Energy' WHERE symbol = ?", [sym])
    src.execute("UPDATE key_metrics SET returnOnEquity = 0.02 WHERE symbol = ?", [sym])
    src.execute("UPDATE income_statement SET revenue = 800 WHERE symbol = ? AND date = ?", [sym, cf.FYS[-1]])


def cyc_source():
    """campaign_fixture's warehouse for cyclical-timing: JULY_LINES and CAPL (FY cap 20B) on NYSE, CAPM's and CAPL's
    check M evidence (cap_used 0.8B and 2B), shrinkers SHR01 to SHR13 on NYSE and SHK01.DE to SHK11.DE on XETRA,
    SHR13's FY2014 rows public on D itself (105 days: no filing date) and its FY2013 ones 425 days older, every line
    trading the day before D and PRIOR_JULY, BBB's NYSE entry bar on D + 1 with no volume (check T moves it), and
    BUMPS' lines' FY2014 ROE a step (0.01) higher."""
    src = cf.source_db()
    for sym, cap, ccy, live in JULY_LINES + (("CAPL", 20e9, "USD", True),):
        add_line(src, sym, "NYSE", "US", f"US00{sym:0<5}01", ccy, cap, live=live)
    for i in range(1, 14):
        shrinker(src, f"SHR{i:02d}", "NYSE", "US", "USD")
    for i in range(1, 12):
        shrinker(src, f"SHK{i:02d}.DE", "XETRA", "DE", "EUR")
    for table in ("income_statement", "key_metrics"):
        for fy, back in ((cf.FYS[-1], 105), (cf.FYS[-2], 530)):
            src.execute(f"UPDATE {table} SET dateEpoch = ? WHERE symbol = 'SHR13' AND date = ?",
                        [cf.ep(D - timedelta(days=back)), fy])
    trade_before(src, (PRIOR_JULY - timedelta(days=1), D - timedelta(days=1)))
    src.execute("UPDATE stock_eod SET volume = 0 WHERE symbol = 'BBB' AND date = ?", [cf.BAR])
    for root, steps in BUMPS.items():
        src.execute("UPDATE key_metrics SET returnOnEquity = returnOnEquity + ? WHERE (symbol = ? OR symbol LIKE ?)"
                    " AND date = ?", [0.01 * steps, root, f"{root}.%", cf.FYS[-1]])
    name_lines(src)
    cf.rows_checks(src)
    for sym in ("CAPM", "CAPL"):
        cap_evidence(src, sym)
    return src


def cyc_results_source():
    """One profile and ISIN per symbol, so OLD_CYC's ticker count equals the security count.
    Put SHR13's rows on their period ends, as every other line's: public on D, they'd still be a
    current year on the next July's grid date, where OLD_CYC read them as their own year before and dropped them."""
    src = cyc_source()
    src.execute("DELETE FROM profile WHERE symbol LIKE 'NOI1%' AND sector = 'Energy'")
    src.execute("UPDATE profile SET isin = symbol")
    trade_before(src, (cf.FYS[0] - timedelta(days=1),))   # listed throughout the comparison
    for table in ("income_statement", "key_metrics"):
        for fy in cf.FYS[-2:]:
            src.execute(f"UPDATE {table} SET dateEpoch = ? WHERE symbol = 'SHR13' AND date = ?", [cf.ep(fy), fy])
    return src


def rules_line(src, sym, sector, revs, roe, cap=5e9, profile_cap=5e9):
    """A NYSE line in sector with FY revenue {days before D: revenue} and one FY key_metrics row (roe, cap) 120 days
    before D; its profile cap profile_cap."""
    add_line(src, sym, "NYSE", "US", f"US00{sym:0<6}01", "USD", profile_cap)
    src.execute("UPDATE profile SET sector = ? WHERE symbol = ?", [sector, sym])
    for table in ("income_statement", "key_metrics"):
        src.execute(f"DELETE FROM {table} WHERE symbol = ?", [sym])
    for back, rev in revs.items():
        day = D - timedelta(days=back)
        src.execute("INSERT INTO income_statement (symbol, period, date, dateEpoch, revenue, netIncome,"
                    " weightedAverageShsOut) VALUES (?, 'FY', ?, ?, ?, 100, 1e12)", [sym, day, cf.ep(day), rev])
    day = D - timedelta(days=120)
    src.execute("INSERT INTO key_metrics (symbol, period, date, dateEpoch, returnOnEquity, marketCap, reportedCurrency)"
                " VALUES (?, 'FY', ?, ?, ?, ?, 'USD')", [sym, day, cf.ep(day), roe, cap])


def cyc_rules_source():
    """The old screen's witnesses (test_screens' cyclical case) on NYSE on D, in a warehouse of their own."""
    src = cf.source_db()
    for table in ("profile", "income_statement", "key_metrics", "stock_eod"):
        src.execute(f"DELETE FROM {table}")
    rules_line(src, "CYA", "Industrials", {485: 1000.0, 120: 1100.0}, 0.20, profile_cap=0.5e9)   # the FY cap decides
    rules_line(src, "CYB", "Energy", {485: 1000.0, 120: 1050.0}, 0.10)
    rules_line(src, "CYC", "Basic Materials", {485: 1000.0, 120: 900.0}, 0.30)           # shrinks: counts, not picked
    rules_line(src, "LAG", "Consumer Cyclical", {485: 1000.0, 120: 1200.0, 90: 500.0}, 0.15)   # 90 days: not yet
    rules_line(src, "TECH", "Technology", {485: 1000.0, 120: 2000.0}, 0.40)              # not a cyclical sector
    rules_line(src, "ONE", "Industrials", {500: 1000.0}, 0.25)                          # no year before
    rules_line(src, "BOOM", "Energy", {485: 100.0, 120: 1500.0}, 0.08)                   # past 10x: picked, not counted
    rules_line(src, "LOWROE", "Industrials", {485: 1000.0, 120: 1100.0}, 0.02)           # counts, not picked
    rules_line(src, "CAPLOW", "Industrials", {485: 1000.0, 120: 1300.0}, 0.25, cap=0.5e9)   # FY cap under the floor
    rules_line(src, "CAPEQ", "Industrials", {485: 1000.0, 120: 1300.0}, 0.25, cap=NYSE_FLOOR)   # on it: strict
    rules_line(src, "ROE5", "Industrials", {485: 1000.0, 120: 1100.0}, 0.05)             # on the ROE floor: inclusive
    for i in range(26):                                     # with ROE5, 31 picks: Z25 is cut
        rules_line(src, f"Z{i:02d}", "Industrials", {485: 1000.0, 120: 1100.0}, 0.05)
    trade_before(src, (D - timedelta(days=1),))
    name_lines(src)
    cf.rows_checks(src)
    return src


def cyc_src(which=cyc_source):
    if which not in _CYC:
        _CYC[which] = which()
    return _CYC[which]


def signal(active, ratio, n):
    return {"signal_active": active, "expansion_ratio": ratio, "n_signal_stocks": n}


def same_signal(got, want):
    return (isinstance(got, dict) and set(got) == set(want) and got["signal_active"] is want["signal_active"]
            and got["n_signal_stocks"] == want["n_signal_stocks"]
            and close(got["expansion_ratio"], want["expansion_ratio"]))


CYC_NYSE = ["NOI2", "NOI1", "HOME", "AAA", "CAPL", "DDD", "FFF", "FLOR", "FRGN", "JP", "NULLY", "TKO", "XCCY"]
# (leg, day) -> (the signal, the picks). NYSE D: 13 of 26 securities grow, the threshold itself; XETRA D: 6 of 17, off,
# though six growers would be selectable; PRIOR_JULY: every row grows and every pick ties on ROE.
CYC_BOOKS = {
    ("NYSE", D): (signal(True, 0.5, 26), CYC_NYSE),
    ("NYSE", PRIOR_JULY): (signal(True, 1.0, 26), sorted(CYC_NYSE)),
    ("XETRA", D): (signal(False, 6 / 17, 17), []),
    ("LSE", D): (signal(True, 1.0, 7), JULY_LSE),
}
CYC_CAPS = {"CAPL": 2e9, "FLOR": 1.2 * NYSE_FLOOR}      # check M's cap_used for CAPL; every other pick 5e9
SIGNAL_TWINS = ["AAA", "CCC", "EEE"]   # same fiscal year, first symbol, even for the retired CCC
# NOI1's two profiles count once. CAPM, UNDR and LOWW fail the floor. XETRA excludes FRGN.DE and LSE excludes EEE.L.
CYC_ROWS = {
    "NYSE": sorted(SIGNAL_TWINS + ["CAPL", "FLOR", "FRGN", "HOME", "JP", "NOI1", "NOI2", "NULLY", "TKO", "XCCY"]
                   + [f"SHR{i:02d}" for i in range(1, 14)]),
    "XETRA": sorted([f"{s}.DE" for s in SIGNAL_TWINS + ["HOME", "NOI1", "NOI2"]]
                    + [f"SHK{i:02d}.DE" for i in range(1, 12)]),
    "LSE": sorted(f"{s}.L" for s in ["AAA", "CCC", "FFF", "FRGN", "HOME", "NOI1", "NOI2"]),
}
# check M's events on NYSE on D: CAPM out of the signal, then out of the picks; CAPL, over the floor at 2B, none
CAPM_EVENTS = [(check, "CAPM", "2014-12-31", 8e9, "cap_over_pf", 10.0, 8e8, NYSE_FLOOR)
               for check in ("signal_cap", "cap")]
CAPM_ROWS = [("CAPL", "cap_over_pf", 10.0), ("CAPM", "cap_over_pf", 10.0)]
CYC_RULES = (signal(True, 31 / 32, 32), ["CYA", "LAG", "CYB", "BOOM", "ROE5"] + [f"Z{i:02d}" for i in range(25)])
CYC_RULES_ROE = {"CYA": 0.20, "LAG": 0.15, "CYB": 0.10, "BOOM": 0.08}   # 0.05 for the rest


def cyc_roe(sym, day):
    return 0.2 + 0.01 * bumped(sym) if day == D else 0.2


def cyc_load(name, text=None, then=None):
    """cyclical-timing's backtest as module name: its source, or text (a mutant of it); then(mod) patches it."""
    if text is None:
        mod = load(CYC, modname=name)
    else:
        with tempfile.TemporaryDirectory() as tmp:
            mod = tdc.topic_from_text(text, tmp, name)
    return then(mod) if then else mod


def cyc_text(old, new):
    """A loader of the backtest with old replaced by new (each anchor must be in the source)."""
    with open(os.path.join(ROOT, CYC, "backtest.py")) as fh:
        text = fh.read()
    if old not in text:
        raise ValueError(f"anchor not in cyclical-timing/backtest.py: {old!r}")
    return functools.partial(cyc_load, text=text.replace(old, new))


def cyc_old():
    text = subprocess.run(["git", "-C", ROOT, "show", f"{OLD_CYC}:{CYC}/backtest.py"], capture_output=True, text=True,
                          check=True).stdout
    return cyc_load("cyc_old", text=text)


def cyc_signal_failures(loader=cyc_load):
    """A and B share one ISIN. Count the freshest eligible FY once without looking at entry prices."""
    bt, out = loader("cyc_signal"), []
    day, fy = cf.ep(D), cf.ep(D - timedelta(days=120))
    one_grower = (False, 1 / 3, 3)
    with duckdb.connect() as con:
        def check(label, want, dc=None):
            got = bt.compute_expansion_signal(con, D, 1e9, dc=dc)
            if got != want:
                out.append(f"{CYC} {label}: {got}, want {want}")

        con.execute("CREATE TABLE lines(symbol VARCHAR, isin VARCHAR, rev DOUBLE)")
        con.execute("INSERT INTO lines VALUES ('A', ' xx01 ', 120), ('B', 'XX01', 120), ('C', NULL, 90), ('D', ' ', 100)")
        con.execute("CREATE TABLE profile_cache AS SELECT symbol FROM lines")
        con.execute("CREATE TABLE isin_map AS SELECT symbol, isin, symbol = 'B' AS isActivelyTrading,"
                    " symbol = 'B' AS home_ccy FROM lines")
        con.execute("CREATE TABLE metrics_cache AS SELECT symbol, 5e9 AS marketCap, ? AS filing_epoch FROM lines", [fy])
        con.execute("CREATE TABLE revenue_cache AS SELECT symbol, rev AS revenue, ? AS filing_epoch"
                    " FROM lines UNION ALL SELECT symbol, 100, ? FROM lines", [fy, fy - 365 * 86400])
        readable_after(con, ("metrics_cache", "revenue_cache"), 120)
        du.empty_cap_check(con)
        check("two growing tickers, one security", one_grower)
        con.execute("INSERT INTO profile_cache VALUES ('A')")
        con.execute("INSERT INTO isin_map VALUES ('A', 'ZZ', FALSE, FALSE), ('A', '', FALSE, FALSE),"
                    " ('B', 'XX01', TRUE, TRUE)")
        check("extra profile and map rows", one_grower)
        con.execute("BEGIN")
        con.execute("DELETE FROM profile_cache WHERE symbol = 'C'")
        check("half grow", (True, 0.5, 2))
        con.execute("ROLLBACK")
        con.execute("BEGIN")
        con.execute("DELETE FROM isin_map")
        check("empty map, four distinct symbols", (True, 0.5, 4))
        con.execute("INSERT INTO isin_map VALUES ('A', 'C', FALSE, FALSE), ('B', ' c ', TRUE, TRUE)")
        check("a missing-ISIN symbol spells another security's ISIN", one_grower)
        con.execute("ROLLBACK")

        con.execute("UPDATE revenue_cache SET revenue = 90 WHERE symbol = 'A' AND filing_epoch = ?", [fy])
        check("equal years, declining A before growing B", (False, 0.0, 3))
        con.execute("CREATE OR REPLACE TABLE revenue_cache AS FROM revenue_cache ORDER BY symbol DESC")
        con.execute("CREATE TABLE prices_cache AS SELECT 'B' AS symbol, ? AS trade_epoch, 5.0 AS adjClose", [day + 86400])
        con.execute("CREATE TABLE traded_symbols AS SELECT 'B' AS symbol")
        with du.dedup_prefer_traded("traded_symbols"):
            check("same year, only B trades", (False, 0.0, 3))
        con.execute("BEGIN")
        con.execute("INSERT INTO revenue_cache (symbol, revenue, filing_epoch, public_epoch, avail_epoch)"
                    " VALUES ('B', 120, ?, ?, ?)", [fy + 86400, day + 86400, day + 86400])
        check("B's newer year isn't public yet", (False, 0.0, 3))
        con.execute("UPDATE revenue_cache SET public_epoch = ?, avail_epoch = ? WHERE public_epoch > ?", [day, day, day])
        check("B's newer year is public", one_grower)
        con.execute("ROLLBACK")
        con.execute("BEGIN")
        con.execute("UPDATE revenue_cache SET avail_epoch = ? WHERE symbol = 'A'", [day + 86400])
        check("A's first bar is tomorrow, B counts", one_grower)
        con.execute("ROLLBACK")
        con.execute("BEGIN")
        con.execute("UPDATE revenue_cache SET filing_epoch = filing_epoch - 400*86400,"
                    " public_epoch = public_epoch - 400*86400, avail_epoch = ? WHERE symbol = 'C'", [day])
        check("C's first bar today cannot refresh a 400-day-old filing", (False, 0.0, 2))
        con.execute("ROLLBACK")
        for label, change in (
                ("A on the cap floor", "UPDATE metrics_cache SET marketCap = 1e9 WHERE symbol = 'A'"),
                ("A below the growth floor", "UPDATE revenue_cache SET revenue = 0.5 WHERE symbol = 'A' AND revenue = 90"),
                ("A without a prior FY", "DELETE FROM revenue_cache WHERE symbol = 'A' AND revenue = 100")):
            con.execute("BEGIN")
            con.execute(change)
            check(label, one_grower)
            con.execute("ROLLBACK")

        dc = du.DataChecks("on", bt.DATA_CHECKS)
        tdc.cap_insert(con, [{"symbol": sym, "filing_epoch": fy, "rule": "cap_over_pf", "cap_div": 10}
                             for sym in ("A", "B")], table="cap_check")
        check("both twins fail check M", (False, 0.0, 2), dc)
        events = [(e["check"], e["symbol"], e["cap_used"]) for e in dc.events]
        if events != [("signal_cap", "A", 5e8), ("signal_cap", "B", 5e8)]:
            out.append(f"{CYC} check M must report both lines once, got {events}")
    return out


def cyc_reference(ex, loader=cyc_load):
    """run_single on the leg: order (each select, compute_expansion_signal and screen_stocks call as [name, its
    bound arguments, what it returned], in call order), made (leg_rules' calls), events (check M's events for CAPM
    and CAPL on D), cap_rows (cap_check's rules for them) and rows (the signal's symbols on D)."""
    key = (ex, loader)
    if key in _REF:
        return _REF[key]
    mod = loader("cyc_ref")
    ref = types.SimpleNamespace(order=[], made=[], events=[], cap_rows=None, rows=None)

    def spy(name):
        orig = getattr(mod, name)

        @functools.wraps(orig)
        def call(*a, **k):
            bound = inspect.signature(orig).bind(*a, **k)
            bound.apply_defaults()
            entry = [name, dict(bound.arguments), None]
            ref.order.append(entry)
            if name == "compute_expansion_signal" and bound.arguments["target_date"] == D and ref.rows is None:
                con, floor = bound.arguments["con"], bound.arguments["mktcap_min"]
                day, oldest = du.utc_epoch(D), du.utc_epoch(D - timedelta(days=400))
                ref.rows = sorted(r[0] for r in con.execute(mod._signal_sql("km.cap_used > ?"), [
                    day, oldest, day, floor]).fetchall())
                ref.cap_rows = con.execute("SELECT DISTINCT symbol, rule, cap_div FROM cap_check"
                                           " WHERE symbol IN ('CAPM', 'CAPL') ORDER BY 1").fetchall()
            entry[2] = orig(*a, **k)
            return entry[2]
        setattr(mod, name, call)

    for name in ("select", "compute_expansion_signal", "screen_stocks"):
        spy(name)
    rules = mod.leg_rules

    def rules_spy(exchanges, *a, **k):
        ref.made.append((list(exchanges), rules(exchanges, *a, **k)))
        return ref.made[-1][1]
    mod.leg_rules = rules_spy
    with quiet():
        mod.run_single(tdc.FakeClient(cyc_src()), [ex], ex, mod.DEFAULT_FREQUENCY, True, 0.02, False, None,
                       offset_days=1, exit_method="drop", win=du.RunWindow.typed(TYPED_END))
    if ref.made:
        ref.events = [(e["check"], e["symbol"], e["fy"], e["cap"], e["rule"], e["cap_div"], e["cap_used"], e["floor"])
                      for e in ref.made[0][1]["dc"].events
                      if e["symbol"] in ("CAPM", "CAPL") and e["rebalance_date"] == D.isoformat()]
    if loader is cyc_load:
        _REF[key] = ref
    return ref


def order_failures(ex, ref):
    """One select per grid date but the last, in order; inside each, compute_expansion_signal on its connection,
    day, floor and check object, then screen_stocks on the same and its offset_days only when the signal is on;
    one leg_rules call, whose floor and checks select gets."""
    out = []
    selects = [e for e in ref.order if e[0] == "select"]
    if [e[1]["target_date"] for e in selects] != CYC_GRID[:-1]:
        out.append(f"{CYC} {ex}: run_single's select days {[str(e[1]['target_date']) for e in selects][:4]}..., "
                   f"want each July from 2001 to {CYC_GRID[-2].year}")
    want = []
    for e in selects:
        want += [e] + [["compute_expansion_signal"], ["screen_stocks"]][:1 + bool(e[2] and e[2][0]["signal_active"])]
    if [e[0] for e in ref.order] != [e[0] for e in want]:
        out.append(f"{CYC} {ex}: the calls ran as {[e[0] for e in ref.order][:6]}..., want select, its signal and "
                   "its picks when on")
    if [e for e, _ in ref.made] != [[ex]]:
        return out + [f"{CYC} {ex}: run_single's leg_rules calls {[e for e, _ in ref.made]}, want one for [{ex!r}]"]
    rules, current = ref.made[0][1], None
    for name, args, _ in ref.order:
        if name == "select":
            current = args
            if args["mktcap_min"] != rules["mktcap_min"] or args["dc"] is not rules["dc"]:
                out.append(f"{CYC} {ex}: select on {args['target_date']} got a floor or checks other than leg_rules'")
        elif current is None or any(args[k] is not current[k] for k in ("con", "dc")) or any(
                args[k] != current[k] for k in ("target_date", "mktcap_min")) or (
                name == "screen_stocks" and args["offset_days"] != current["offset_days"]):
            out.append(f"{CYC} {ex}: {name} on {args.get('target_date')} ran outside select or on other arguments")
    return out[:3]


def cyc_screen_module(loader=cyc_load):
    bt = loader("backtest")
    with wh.bound("backtest", bt):
        scr = load(CYC, "screen.py", modname="screen_cyclical_timing")
    return scr, bt


def cyc_failures(patch=None, legs=None, loader=cyc_load):
    """Each (leg, day) of CYC_BOOKS (those in legs, when given): the reference's calls and recorded select result
    against the hand signal and picks, and screens.run_day(signal=) against both; on NYSE D the signal's rows and
    check M's rows and events; screen() on XETRA D, rows only. patch: a screen-side mutant (as parity_failures');
    loader: a backtest mutant, both sides."""
    out = []
    for (ex, day), (want_sig, book) in CYC_BOOKS.items():
        if legs is not None and (ex, day) not in legs:
            continue
        try:
            ref = cyc_reference(ex, loader)
        except Exception as e:
            return out + [f"error: {CYC} {ex}: the reference run: {type(e).__name__}: {e}"]
        out += order_failures(ex, ref)
        rec = next((e[2] for e in ref.order if e[0] == "select" and e[1]["target_date"] == day), None)
        rec_sig, rec_picks = rec if rec else ({}, [])
        if not same_signal(rec_sig, want_sig) or [t[0] for t in rec_picks] != book:
            out.append(f"{CYC} {ex} {day}: the backtest's select gave {rec_sig} and {[t[0] for t in rec_picks]}, the "
                       f"hand values are {want_sig} and {book}")
        if any(len(t) != 3 or not close(t[1], CYC_CAPS.get(t[0], 5e9)) or not close(t[2], cyc_roe(t[0], day))
               for t in rec_picks):
            out.append(f"{CYC} {ex} {day}: the picks' caps or ROE aren't the hand ones: {rec_picks}")
        if (ex, day) == ("NYSE", D) and (ref.rows != CYC_ROWS[ex] or ref.events != CAPM_EVENTS
                                         or ref.cap_rows != CAPM_ROWS):
            out.append(f"{CYC} {ex} {day}: the signal's rows {ref.rows}, check M's events {ref.events} and rows "
                       f"{ref.cap_rows}, want {CYC_ROWS[ex]}, {CAPM_EVENTS} and {CAPM_ROWS}")
        elif day == D and ex != "NYSE" and ref.rows != CYC_ROWS[ex]:
            out.append(f"{CYC} {ex} {day}: the signal's rows {ref.rows}, want {CYC_ROWS[ex]}")
        scr, bt = cyc_screen_module(loader)
        sig = {"stale": True}
        with patch(scr, bt, screens) if patch else contextlib.nullcontext():
            try:
                with quiet():
                    got = screens.run_day(bt, tdc.FakeClient(cyc_src()), [ex], day, signal=sig)
                    rows_only = scr.screen(tdc.FakeClient(cyc_src()), [ex], day) if (ex, day) == ("XETRA", D) else []
            except Exception as e:
                out.append(f"error: {CYC} {ex} {day}: run_day: {type(e).__name__}: {e}")
                continue
        if [tuple(t) for t in got] != [tuple(t) for t in rec_picks] or not same_signal(sig, rec_sig):
            out.append(f"{CYC} {ex} {day}: the screen gave {sig} and {[t[0] for t in got]}, want the backtest's "
                       f"{rec_sig} and {[t[0] for t in rec_picks]}")
        if rows_only != []:
            out.append(f"{CYC} {ex} {day}: screen() with the signal off returned {rows_only}")
    return out


def cyc_rules_failures():
    """The old screen's witnesses on the backtest's rules (cyc_rules_source): the hand signal and picks."""
    try:
        _scr, bt = cyc_screen_module()
        sig = {}
        with quiet():
            got = screens.run_day(bt, tdc.FakeClient(cyc_src(cyc_rules_source)), ["NYSE"], D, signal=sig)
    except Exception as e:
        return [f"error: {CYC} witnesses: run_day: {type(e).__name__}: {e}"]
    want_sig, book = CYC_RULES
    if not same_signal(sig, want_sig) or [t[0] for t in got] != book or any(
            not close(t[2], CYC_RULES_ROE.get(t[0], 0.05)) or not close(t[1], 5e9) for t in got):
        return [f"{CYC} witnesses: the signal {sig} and picks {got}, want {want_sig} and {book}"]
    return []


def cyc_results_failures(loader=cyc_load):
    """The backtest's period rows from run_backtest at OLD_CYC and now, on one fetch per leg each: equal, and among
    them each of the four branches (signal off, too few selected, too few buyable, invested). Then run_backtest on
    a select that reports the signal off at 0.123 of 7 everywhere: every row is that cash row."""
    out, kinds, win = [], set(), du.RunWindow.typed(TYPED_END)

    def rows(mod, ex, then=None):
        dates = win.grid(mod.BACKTEST_START, "annual", months=[7], offset_days=1)
        dc = du.DataChecks("on", mod.DATA_CHECKS)
        floor = get_mktcap_threshold([ex])
        with quiet():
            con = mod.fetch_data_via_api(tdc.FakeClient(cyc_src(cyc_results_source)), [ex], dates, mktcap_min=floor,
                                         dc=dc, win=win)
            if then:
                then(mod)
            return mod.run_backtest(con, dates, floor, offset_days=1, exit_method="drop", dc=dc, win=win)
    try:
        old = cyc_old()
        for ex in CYC_LEGS:
            before, after = rows(old, ex), rows(loader(f"cyc_new_{ex}"), ex)
            if before != after:
                diff = next((a, b) for a, b in zip(before + [None] * len(after), after + [None] * len(before))
                            if a != b)
                out.append(f"{CYC} {ex}: run_backtest's rows changed, first {diff}")
            for r in after:
                kinds.add("off" if not r["signal_active"] else "few selected" if r["entry_buyable"] is None
                          else "few buyable" if r["stocks_held"] == 0 else "invested")

        def fake(mod):
            mod.select = lambda con, day, *a, **k: (signal(False, 0.123, 7), [])
        faked = rows(loader("cyc_fake"), "LSE", then=fake)
    except Exception as e:
        return out + [f"error: {CYC} results: {type(e).__name__}: {e}"]
    if kinds != {"off", "few selected", "few buyable", "invested"}:
        out.append(f"{CYC}: the fixture's rows reach {sorted(kinds)}, want all four branches")
    if not faked or any((r["signal_active"], r["expansion_ratio"], r["n_signal_stocks"], r["stocks_held"])
                        != (False, 0.123, 7, 0) for r in faked):
        out.append(f"{CYC}: run_backtest's rows don't follow select's signal: {faked[:1]}")
    return out


class NoMetricsClient(tdc.EmptyBytesClient):
    """EmptyBytesClient whose key_metrics fetch comes back empty: lines and revenue, but no FY metrics."""

    def query(self, sql, format="json", **kw):
        if format == "parquet" and "FROM key_metrics" in sql:
            self.sqls.append(sql)
            return b""
        return super().query(sql, format=format, **kw)


def cyc_empty_failures():
    """No traceback on empty data, and the signal dict cleared on entry: a leg with no lines, and one with no FY
    metrics (the fetch returns None: no signal), and a day before every filing (off at 0.0 of 0)."""
    out, src = [], cyc_src()
    _scr, bt = cyc_screen_module()
    early = date(2005, 7, 1)
    for client, ex, day, want in ((tdc.EmptyBytesClient(src), "TSX", D, {}), (NoMetricsClient(src), "NYSE", D, {}),
                                  (tdc.FakeClient(src), "NYSE", early, signal(False, 0.0, 0))):
        sig = {"stale": True}
        try:
            with quiet():
                got = screens.run_day(bt, client, [ex], day, signal=sig)
        except Exception as e:
            out.append(f"error: {CYC} {ex} {day} on {type(client).__name__}: {type(e).__name__}: {e}")
            continue
        if got != [] or (sig != want if not want else not same_signal(sig, want)):
            out.append(f"{CYC} {ex} {day} on {type(client).__name__}: {got} and {sig}, want [] and {want}")
    return out


TWO_LEGS = [("us", ["NYSE"]), ("germany", ["XETRA"])]


def cyc_main_failures(patch=None):
    """main(): --csv (with each leg's signal line on stderr), --json and --output (the signal dict), the table (its
    signal line; off, that line and no rows in place of "No qualifying stocks found."), --global on TWO_LEGS (NYSE
    D on, XETRA D off) and --no-next-day reaching select as offset_days 0."""
    src, out, errors, offsets = cyc_src(), [], [], []
    (on, book), (off, _none) = CYC_BOOKS[("NYSE", D)], CYC_BOOKS[("XETRA", D)]
    day = ["--date", D.isoformat()]

    def run(*args):     # each run on its own, so one that raises leaves the others' values to check
        try:
            return screen_main(scr, src, [*args, *day])
        except (Exception, SystemExit) as e:
            errors.append(f"error: {CYC} main {' '.join(args)}: {type(e).__name__}: {e}")
            return "", ""
    try:
        scr, bt = cyc_screen_module()
        on_text, off_text, none_text = scr.signal_text(on), scr.signal_text(off), scr.signal_text({})
        select = bt.select
    except Exception as e:
        return [f"error: {CYC} main: {type(e).__name__}: {e}"]
    with patch(scr, bt, screens) if patch else contextlib.nullcontext():
        csv_out, err = run("--exchange", "NYSE", "--csv")
        doc, _ = run("--exchange", "NYSE", "--json")
        table, _ = run("--exchange", "NYSE")
        off_table, _ = run("--exchange", "XETRA")
        with setattr_ctx(bt, "GLOBAL_LEGS", TWO_LEGS), tempfile.TemporaryDirectory() as tmp:
            gdoc, _ = run("--global", "--json")
            path = os.path.join(tmp, "out.json")
            gtable, _ = run("--global", "--output", path)
            saved = json.load(open(path)) if os.path.exists(path) else None
            _gcsv, gerr = run("--global", "--csv")
        with setattr_ctx(bt, "select", functools.wraps(select)(
                lambda *a, **k: offsets.append(k.get("offset_days")) or select(*a, **k))):
            run("--exchange", "NYSE", "--no-next-day")
    if on_text == off_text or str(on["n_signal_stocks"]) not in on_text or str(off["n_signal_stocks"]) not in off_text \
            or not isinstance(none_text, str) or none_text in (on_text, off_text):
        out.append(f"{CYC}: signal_text gives {on_text!r} on, {off_text!r} off and {none_text!r} with no data")
    rows = list(csv.reader(io.StringIO(csv_out)))
    if rows[:1] != [["rank", "symbol", "name", "market_cap", "roe"]] or [r[:3] for r in rows[1:]] != [
            [str(k), s, f"Co {s}"] for k, s in enumerate(book, 1)] or not all(
            close(float(r[3]), CYC_CAPS.get(r[1], 5e9)) and close(float(r[4]), cyc_roe(r[1], D)) for r in rows[1:]):
        out.append(f"{CYC} main --csv printed {rows[:3]}...")
    if not any("NYSE" in ln and on_text in ln for ln in err.splitlines()):
        out.append(f"{CYC} main --csv: no NYSE signal line on stderr: {err[-300:]!r}")
    try:
        doc, gdoc = json.loads(doc), json.loads(gdoc)
    except ValueError:
        return out + [f"{CYC} main --json printed {doc!r} and {gdoc!r}"] + errors
    if not same_signal(doc.get("signal"), on) or [p["symbol"] for p in doc.get("picks", [])] != book:
        out.append(f"{CYC} main --json printed {str(doc)[:300]}")
    if table.count(on_text) != 1 or wh.listed(table) != book:
        out.append(f"{CYC} main's table: its signal line {table.count(on_text)} times, picks {wh.listed(table)}")
    if on_text in off_table or off_text not in off_table or wh.listed(off_table) or "No qualifying" in off_table:
        out.append(f"{CYC} main's table with the signal off:\n{off_table}")
    if ([g.get("leg") for g in gdoc] != ["us", "germany"] or not same_signal(gdoc[0].get("signal"), on)
            or not same_signal(gdoc[1].get("signal"), off) or saved != gdoc
            or [[p["symbol"] for p in g["picks"]] for g in gdoc] != [book, []]):
        out.append(f"{CYC} main --global --json printed {str(gdoc)[:300]}, --output wrote {str(saved)[:100]}")
    title = "Cyclical Sector Timing Screen: "
    sections = [s.split("\n", 1)[-1] for s in gtable.split(title)[1:]]
    if len(sections) != 2 or on_text not in sections[0] or off_text not in sections[1]:
        out.append(f"{CYC} main --global's tables:\n{gtable}")
    if not all(any(leg in ln and text in ln for ln in gerr.splitlines())
               for leg, text in (("us", on_text), ("germany", off_text))):
        out.append(f"{CYC} main --global --csv: each leg's signal line not on stderr: {gerr[-300:]!r}")
    if offsets != [0]:
        out.append(f"{CYC} main --no-next-day passed offset_days {offsets} to select, want [0]")
    return out + errors


@contextlib.contextmanager
def without(obj, name):
    saved = getattr(obj, name)
    delattr(obj, name)
    try:
        yield
    finally:
        setattr(obj, name, saved)


def day_off(mod):
    """The signal read a day before the picks' day."""
    orig = mod.compute_expansion_signal
    mod.compute_expansion_signal = functools.wraps(orig)(
        lambda con, day, *a, **k: orig(con, day - timedelta(days=1), *a, **k))
    return mod


def own_gate(mod):
    """run_backtest as it was: its own signal and selector calls, no select."""
    old = cyc_old().run_backtest
    # The old loop imported its pricing and cost helpers itself. Keep today's selectors and spies.
    for name in old.__code__.co_names:
        if name in old.__globals__:
            vars(mod).setdefault(name, old.__globals__[name])
    mod.run_backtest = types.FunctionType(old.__code__, vars(mod), "run_backtest", old.__defaults__)
    return mod


def blind_select(mod):
    """select picking whatever its signal says."""
    orig = mod.select
    mod.select = functools.wraps(orig)(lambda con, day, mktcap_min, offset_days=1, dc=None: (
        orig(con, day, mktcap_min, offset_days=offset_days, dc=dc)[0],
        mod.screen_stocks(con, day, mktcap_min, offset_days=offset_days, dc=dc)))
    return mod


def no_signal(scr, bt, s):
    run_day = s.run_day
    return setattr_ctx(s, "run_day", lambda *a, signal=None, **k: run_day(*a, **k))


def no_document_signal(scr, bt, s):
    document = s._document
    return setattr_ctx(s, "_document", lambda *a, **k: {
        key: v for key, v in document(*a, **k).items() if key != "signal"})


def cyc_at(*legs, loader=cyc_load):
    return functools.partial(cyc_failures, legs=set(legs), loader=loader)


CYC_NYSE_D, CYC_XETRA_D = ("NYSE", D), ("XETRA", D)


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


def never_empty(scr, bt, s):
    """The fetch told every query returned a row."""
    return setattr_ctx(bt, "query_parquet", lambda *a, real=bt.query_parquet, **k: real(*a, **k) or 1)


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


def at_leg(topic, *legs):
    return functools.partial(parity_failures, topic, legs=set(legs))


def one_petrobras(scr, bt, s):
    """The screen's fetch giving PETR4.SA its ordinary share's ISIN."""
    real = bt.load_isin_map

    def load_isin_map(client, con, *a, **k):
        n = real(client, con, *a, **k)
        con.execute("UPDATE isin_map SET isin = 'BRPETRACNOR9' WHERE symbol = 'PETR4.SA'")
        return n
    return setattr_ctx(bt, "load_isin_map", load_isin_map)


def constant(name, value):
    """The backtest's name replaced with value."""
    return lambda scr, bt, s: setattr_ctx(bt, name, value)


def selector_text(topic, old, new, name="screen_stocks"):
    """The screen on its backtest's screen_stocks (or the function named) with old replaced by new in the source (old
    must be there once)."""
    def patch(scr, bt, s):
        with open(os.path.join(ROOT, topic, "backtest.py")) as fh:
            text = fh.read()
        if text.count(old) != 1:
            raise ValueError(f"anchor not once in {topic}/backtest.py: {old!r}")
        with tempfile.TemporaryDirectory() as tmp:
            mod = tdc.topic_from_text(text.replace(old, new), tmp, f"selector_{topic.replace('-', '_')}")
        return setattr_ctx(bt, name, getattr(mod, name))
    return patch


def all_traded(scr, bt, s):
    return setattr_ctx(s, "traded", lambda client, exchanges, day, verbose=False: {
        r["symbol"] for r in client.query("SELECT DISTINCT symbol FROM profile")})


def always_provisional(scr, bt, s):
    return setattr_ctx(s, "provisional", lambda *a, **k: True)


def never_provisional(scr, bt, s):
    return setattr_ctx(s, "provisional", lambda *a, **k: False)


def next_day_window(scr, bt, s):
    """A same-day screen's entry window taken to end when a next-day one's does."""
    real = s.provisional
    return setattr_ctx(s, "provisional", lambda day, today=None, offset_days=1: real(day, today))


def fetch_then(change):
    """The screen's fetch with change(con) run on the connection it returns."""
    def patch(scr, bt, s):
        fetch = bt.fetch_data_via_api

        def changed(*a, **k):
            con = fetch(*a, **k)
            if con is not None:
                change(con)
            return con
        return setattr_ctx(bt, "fetch_data_via_api", functools.wraps(fetch)(changed))
    return patch


def fetched_from(table, col, days):
    """The screen's fetch holding no row of table, where it makes one, from more than days before LIVE."""
    def cut(con):
        if con.execute("SELECT 1 FROM information_schema.tables WHERE table_name = ?", [table]).fetchone():
            con.execute(f"DELETE FROM {table} WHERE {col} < ?", [cf.ep(LIVE - timedelta(days=days))])
    return fetch_then(cut)


def keep_financials(scr, bt, s):
    """cash-conversion's fetch on a warehouse where no line is a financial."""
    fetch = bt.fetch_data_via_api

    def unmarked(client, *a, **k):
        src = cf.clone(client.src)
        src.execute("UPDATE profile SET sector = 'Industrials' WHERE sector = 'Financial Services'")
        return fetch(tdc.FakeClient(src), *a, **k)
    return setattr_ctx(bt, "fetch_data_via_api", functools.wraps(fetch)(unmarked))


# Each LISTED topic's filters moved just past EDGES' line outside it (pe-mean-revert's PE_MAX: under its dear peers, whose
# P/E sets the medians)
MOVED = {FY: {"FCF_YIELD_MIN": 0.079, "FCF_YIELD_MAX": 0.51, "ROE_MIN": 0.09, "IC_MIN": 2.9, "OPM_MIN": 0.09},
         FC: {"FCF_GROWTH_YEARS_MIN": 3, "ROIC_MIN": 0.14, "OPM_MIN": 0.14},
         RA: {"REV_GROWTH_MIN": 0.049, "ROE_MIN": 0.09, "DE_MAX": 1.6},
         PE: {"PE_MIN": 2.9, "PE_MAX": 29.0, "SECTOR_RATIO_MAX": 0.61, "ROE_MIN": 0.07, "DE_MAX": 2.1},
         CC: {"CCC_LOW": 30.5}, DOGS: {"DOGS_COUNT": 11}}
UNCUT = (CC, DOGS)      # the LISTED topics with no MAX_STOCKS


def rows_through(change):
    """The screen's rows passed through change(rows)."""
    def patch(scr, bt, s):
        orig = bt.screen_stocks
        return setattr_ctx(bt, "screen_stocks", functools.wraps(orig)(lambda *a, **k: change(orig(*a, **k))))
    return patch


# dividend-sustainability's selector with its yield order dropped: score, then symbol
by_score = rows_through(lambda rows: sorted(rows, key=lambda t: (-t[2], t[0])))


def grid_only(scr, bt, s):
    """window_dates fetching the topic's grid dates within a year of the day, the day itself left out."""
    def dates(mod, day, end):
        grid = du.generate_rebalance_dates(mod.BACKTEST_START, day.year + 2, mod.DEFAULT_FREQUENCY,
                                           getattr(mod, "DEFAULT_REBALANCE_MONTHS", None))
        return [d for d in grid if abs((d - day).days) <= 366 and d <= end]
    return setattr_ctx(s, "window_dates", dates)


def checks_formula(scr, bt, s):
    """window_dates giving a topic without data checks the data-checks formula, at a 365-day span."""
    orig = s.window_dates

    def dates(mod, day, end):
        if getattr(mod, "DATA_CHECKS", None) is None:
            mod = types.SimpleNamespace(
                DATA_CHECKS={"sibling": {"ref_days": 365}, "fetch_window_days": screens.ENTRY_WINDOW_DAYS},
                BACKTEST_START=mod.BACKTEST_START, DEFAULT_FREQUENCY=mod.DEFAULT_FREQUENCY,
                DEFAULT_REBALANCE_MONTHS=getattr(mod, "DEFAULT_REBALANCE_MONTHS", None),
                PRICE_LOOKBACK_DAYS=getattr(mod, "PRICE_LOOKBACK_DAYS", 0))
        return orig(mod, day, end)
    return setattr_ctx(s, "window_dates", dates)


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


def median_listed(scr, bt, s):
    """screen_day judging a leg listed by a traded-line median above zero, so a thinly traded leg is left out."""
    def day(client, legs, today=None):
        markets = du.window_legs(legs)
        ratios = du.traded_ratios(client, markets, today - timedelta(days=1))
        active = {name: market for name, market in markets.items() if ratios[0][name]} or markets
        for name in set(markets) - set(active):
            print(f"screen day: {name} left out", file=sys.stderr)
        return du.RunWindow.latest(client, active, today=today, ratios=ratios).end_date
    return setattr_ctx(s, "screen_day", day)


def expect_failure(check_fn, needle):
    """Wrap a check so a mutant is caught only when a failure matching `needle` is reported."""
    def wrapped(patch=None):
        got = check_fn(patch)
        return [g for g in got if g.startswith("error:") or needle in g]
    return wrapped


# The screen's fetch with its FX table emptied: a line reporting in another currency has no rate
empty_fx = fetch_then(lambda con: con.execute("DELETE FROM fx_cache"))


def renamed_leg(scr, bt, s):
    return setattr_ctx(bt, "GLOBAL_LEGS", [("US", ex) if n == "US_MAJOR" else (n, ex) for n, ex in bt.GLOBAL_LEGS])


def with_ordinary(scr, bt, s):
    """run_day with sr-1 on whatever the screen asks."""
    run_day = s.run_day
    return setattr_ctx(s, "run_day", functools.wraps(run_day)(lambda *a, **k: run_day(*a, **{**k, "ordinary": True})))


def on_utc_today(scr, bt, s):
    """non_ordinary reading sr-1's line ends on UTC today, not the screen day."""
    helper = s.non_ordinary
    return setattr_ctx(s, "non_ordinary", lambda client, symbols, day: helper(client, symbols, None))


def sr1_always(scr, bt, s):
    """non_ordinary sending its query even with no picks."""
    helper = s.non_ordinary
    return setattr_ctx(s, "non_ordinary", lambda client, symbols, day: helper(client, list(symbols) or ["NONE"], day))


@fetch_then
def period_end_reads(con):
    """The fetch's FY rows readable from their period end: publication and availability both set to filing_epoch."""
    for (table,) in con.execute("SELECT table_name FROM information_schema.columns"
                                " WHERE column_name = 'avail_epoch'").fetchall():
        con.execute(f"UPDATE {table} SET avail_epoch = filing_epoch, public_epoch = filing_epoch")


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
    "the screen keeps a line with no recent trade": (at_nyse(DELEV), all_traded),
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
    "cyclical-timing's screen floor at 0": (cyc_at(CYC_NYSE_D), rules_with(mktcap_min=0)),
    "cyclical-timing's screen data checks off": (cyc_at(CYC_NYSE_D), UNCAPPED),
    "cyclical-timing's screen without select": (cyc_at(CYC_XETRA_D), lambda scr, bt, s: without(bt, "select")),
    "cyclical-timing's screen dropping the signal": (cyc_at(CYC_NYSE_D, CYC_XETRA_D), no_signal),
    "cyclical-timing's documents without the signal": (cyc_main_failures, no_document_signal),
    **{f"{t}'s floor at 0": (at_leg(t, leg), rules_with(mktcap_min=0)) for t, leg in TYPED_LEG.items() if t != DOGS},
    **{f"{t}'s figures dropped": (at_leg(t, leg), no_figures) for t, leg in TYPED_LEG.items()},
    **{f"{t}'s listing rule off on {ex}": (at_leg(t, (ex, LISTED_DAYS[t][0])),
                                                constant("campaign_listing_condition", lambda exchanges: ""))
       for t in LISTED for ex in ("XETRA", "LSE")},
    **{f"{t}'s class twins as one security": (at_leg(t, ("SAO", LISTED_DAYS[t][0])), one_petrobras) for t in LISTED},
    **{f"{t}'s cut at 31": (at_leg(t, ("OSL", LISTED_DAYS[t][0])), constant("MAX_STOCKS", 31))
       for t in LISTED if t not in UNCUT},
    **{f"{t}'s {name} at {value}": (at_leg(t, TYPED_LEG[t]), constant(name, value))
       for t, moved in MOVED.items() for name, value in moved.items()},
    **{f"{t}'s FY rows read on the period end": (at_leg(t, TYPED_LEG[t]), period_end_reads) for t in LISTED},
    "fcf-compounders reading seven filings": (at_nyse(FC), selector_text(FC, "WHERE rn <= 6", "WHERE rn <= 7")),
    "fcf-compounders on four changes": (at_leg(FC, ("NYSE", PRIOR_JULY)), selector_text(
        FC, "HAVING COUNT(*) >= 5", "HAVING COUNT(*) >= 4")),
    "fcf-compounders needing five growth years": (at_nyse(FC), constant("FCF_GROWTH_YEARS_MIN", 5)),
    "fcf-compounders passing a zero prior FCF": (at_nyse(FC), selector_text(FC, "  AND fs.min_prev_fcf > 0\n", "\n")),
    "revenue-accel passing slower growth": (at_leg(RA, TYPED_LEG[RA]), selector_text(
        RA, "WHERE rc.growth_current > rc.growth_prior", "WHERE rc.growth_current > 0")),
    "cash-conversion's Low CCC book cut at 30": (at_leg(CC, ("OSL", APRILS[0])), rows_through(lambda rows: rows[:30])),
    "cash-conversion's flat cycle called improving": (at_leg(CC, TYPED_LEG[CC]), selector_text(
        CC, '"decreasing" if ccc_change < 0', '"decreasing" if ccc_change <= 0')),
    "cash-conversion's missing prior year as no change": (at_leg(CC, TYPED_LEG[CC]), rows_through(
        lambda rows: [(*r[:3], r[3] or 0.0, r[4]) for r in rows])),
    "cash-conversion with its financials": (at_leg(CC, TYPED_LEG[CC]), keep_financials),
    "dogs-of-dow's floor halved": (at_leg(DOGS, ("XETRA", JANUARIES[0])), rules_with(mktcap_min=XETRA_FLOOR / 2)),
    "dogs-of-dow's US screen on the size rule": (
        at_leg(DOGS, TYPED_LEG[DOGS]), constant("is_us_exchange", lambda exchanges: False)),
    "dogs-of-dow's blue chips cut at 31": (at_leg(DOGS, ("OSL", JANUARIES[0])), constant("BLUECHIP_COUNT", 31)),
    **{f"{t}'s empty price window's placeholder kept": (
        functools.partial(closed_day_failures, topics=[t]), constant("typed_if_empty", lambda *a: None))
       for t in (*UNCUT, *WINDOW)},
    "dogs-of-dow's stand-in bar on a finished day": (standin_failures, always_provisional),
    "dogs-of-dow with no stand-in bar on a live day": (standin_failures, never_provisional),
    "dogs-of-dow's stand-in prices from 12 days back": (standin_failures, fetched_from("recent_bars", "trade_epoch", 12)),
    "dogs-of-dow's entry bars cleaned with the days before": (standin_failures, selector_text(
        DOGS, "BETWEEN {utc_epoch(d + lookback)} AND", "BETWEEN {utc_epoch(d)} AND", "fetch_data_via_api")),
    "dogs-of-dow's stand-in bar the day the same-day window is over": (standin_failures, next_day_window),
    "a same-day screen marked provisional a day too long": (main_failures, next_day_window),
    "dogs-of-dow's traded test on the named exchange alone": (
        dow_failures, constant("traded_exchanges", lambda exchanges: exchanges)),
    "dogs-of-dow's default cap shown as a filed one": (
        dow_failures, selector_text(DOGS, '{"filed_cap" if figures else "marketCap"}', "marketCap")),
    "an empty annual table's placeholder kept": (no_filings_failures, constant("typed_if_empty", lambda *a: None)),
    "dogs-of-dow's stand-in FX from 19 days back": (standin_failures, fetched_from("fx_cache", "fx_epoch", 19)),
    "dogs-of-dow's stand-in reading today's bar": (standin_failures, no_cut),
    "dogs-of-dow's stand-in bar from 14 days back": (standin_failures, constant("SCREEN_TRADED_DAYS", 15)),
    **{f"dogs-of-dow's stand-in {name}": (standin_failures, selector_text(DOGS, old, new)) for name, old, new in (
        ("without volume", "volume > 0 AND adjClose > 0)", "adjClose > 0)"),
        ("at a zero price", "volume > 0 AND adjClose > 0)", "volume > 0)"),
        ("being the oldest bar", "trade_epoch DESC, adjClose DESC", "trade_epoch ASC, adjClose DESC"),
        ("for an entry bar under 1.00", "BETWEEN {lo} AND {hi}\n", "BETWEEN {lo} AND {hi} AND adjClose >= 1.0\n"),
        ("on the entry window's FX", "SELECT symbol, trade_epoch, adjClose, close FROM (\n",
         "SELECT symbol, GREATEST(trade_epoch, {lo}) AS trade_epoch, adjClose, close FROM (\n"),
        ("outside the dedup's window", "first, 1.0, window_days=window,", "offset_days, 1.0,"),
        ("not the dedup's bar", "window_days=window, prices_table=prices_table)", "window_days=window)"))},
    "dogs-of-dow's GLOBAL_LEGS with a leg renamed": (dogs_runall_failures, renamed_leg),
    **{f"{t} keeping a line with no recent trade": (at_leg(t, TYPED_LEG[t]), all_traded) for t in LISTED},
    **{f"{t}'s fetch over the grid alone, off the grid": (functools.partial(offgrid_failures, t), grid_only)
       for t in OFFGRID},
    **{f"{t}'s {switch} switch on": (at_leg(t, TYPED_LEG[t]), rules_with(**{switch: True}))
       for t, switches in SWITCHES.items() for switch in switches},
    **{f"{t}'s floor at 0": (at_nyse(t), rules_with(mktcap_min=0)) for t in WINDOW},
    **{f"{t}'s data checks off": (at_nyse(t), UNCAPPED) for t in WINDOW},
    **{f"{t}'s universe rules at ur-2": (at_nyse(t), UR_V2) for t in WINDOW},
    **{f"{t}'s listing rule off on {ex}": (at_leg(t, (ex, D)), constant("campaign_listing_condition", lambda exchanges: ""))
       for t in WINDOW for ex in ("XETRA", "LSE")},
    **{f"{t}'s cut at 31": (at_leg(t, ("OSL", D)), constant("MAX_STOCKS", 31)) for t in WINDOW},
    **{f"{t} keeping a line with no recent trade": (at_nyse(t), all_traded) for t in WINDOW},
    "dividend-growth on a run of four": (at_nyse(DG), constant("MIN_STREAK", 4)),
    "rising-yield's hand list on no leg": (functools.partial(rules_failures, RY), rules_with(yields=lambda b: b.YieldGuard())),
    "rising-yield's hand list keyed by the preset's name": (
        hand_screen_failures, rules_with(yields=lambda b: b.YieldGuard("US_MAJOR"))),
    "rising-yield's hand list not checked for stale entries": (
        hand_screen_failures, lambda scr, bt, s: setattr_ctx(bt.YieldGuard, "check_hand", lambda self, con: None)),
    "dividend-sustainability's yield order dropped": (at_nyse(DS), by_score),
    "no data checks on the data-checks formula": (window_failures, checks_formula),
    "screen_day leaving out a thinly traded leg": (day_failures, median_listed),
    "an empty price window's placeholder kept": (closed_day_failures, constant("typed_if_empty", lambda *a: None)),
    "an empty annual table read as one with rows": (no_filings_failures, never_empty),
    **{f"{t}'s floor at 0": (at_leg(t, ("NYSE", GRAHAM_DAYS[t][0])), rules_with(mktcap_min=0)) for t in GRAHAM},
    **{f"{t}'s figures dropped": (at_leg(t, ("NYSE", GRAHAM_DAYS[t][0])), no_figures) for t in GRAHAM},
    **{f"{t}'s ratio order dropped": (at_leg(t, ("NYSE", GRAHAM_DAYS[t][0])), by_score) for t in GRAHAM},
    **{f"{t}'s FX table emptied": (at_leg(t, ("NYSE", GRAHAM_DAYS[t][0])), empty_fx) for t in GRAHAM},
    **{f"{t}'s fetch over the grid alone, off the grid": (functools.partial(graham_offgrid_failures, t), grid_only)
       for t in GRAHAM},
    **{f"{t}'s windows not cut before today": (functools.partial(graham_cut_failures, t), no_cut) for t in GRAHAM},
    **{f"{t}'s GLOBAL_LEGS with a leg renamed": (functools.partial(graham_runall_failures, t), renamed_leg)
       for t in GRAHAM},
    "graham-net-net's screen without sr-1": (at_leg(GNN, (US_LEGS, GRAHAM_DAYS[GNN][0])), lambda scr, bt, s: setattr_ctx(
        s, "non_ordinary", lambda client, symbols, day: set())),
    "graham-number's screen with sr-1": (at_leg(GN, ("NYSE", GRAHAM_DAYS[GN][0])), with_ordinary),
    "graham-net-net's rule lines without sr-1's": (
        expect_failure(at_leg(GNN, ("NYSE", GRAHAM_DAYS[GNN][0])), "the sr-1 rule line"),
        lambda scr, bt, s: setattr_ctx(s, "ORDINARY_RULE", "")),
    "graham-number's rule lines with sr-1's": (
        expect_failure(at_leg(GN, ("NYSE", GRAHAM_DAYS[GN][0])), "the sr-1 rule line"),
        lambda scr, bt, s: setattr_ctx(s, "TRADED_RULE", f"{s.TRADED_RULE}\n{s.ORDINARY_RULE}")),
    "sr-1's line ends on UTC today (the screen)": (at_leg(GNN, ("NYSE", GRAHAM_DAYS[GNN][0])), on_utc_today),
    "sr-1's line ends on UTC today (the helper)": (ordinary_failures, on_utc_today),
    "graham-net-net's screen refilling the cut after sr-1": (at_leg(GNN, ("OSL", GRAHAM_DAYS[GNN][0])),
                                                             constant("MAX_STOCKS", 31)),
    "graham-number's screen FY rows read on the period end": (at_leg(GN, ("NYSE", GRAHAM_DAYS[GN][1])),
                                                              period_end_reads),
    "a Graham screen querying sr-1 with no picks": (graham_closed_failures, sr1_always),
    "dcf-discount --global singapore as SGX": (dcf_singapore_global_failures, lambda scr, bt, s: setattr_ctx(
        bt, "GLOBAL_LEGS", [(n, ["SGX"] if n == "singapore" else ex) for n, ex in bt.GLOBAL_LEGS])),
    "dcf-discount --global singapore omitted from screen_day": (
        dcf_singapore_global_failures,
        lambda scr, bt, s, orig=screens.screen_day: setattr_ctx(
            s, "screen_day", lambda client, legs, today=None: orig(
                client, {k: v for k, v in legs.items() if k != "singapore"}, today=today))),
}
# name -> a loader of a backtest-side mutant of cyclical-timing, which cyc_failures must fail
CYC_MUTANTS = {
    "the threshold strict": cyc_text("expansion_ratio >= EXPANSION_THRESHOLD", "expansion_ratio > EXPANSION_THRESHOLD"),
    "no listing rule": cyc_text("listing_cond = campaign_listing_condition(exchanges)", 'listing_cond = ""'),
    "the signal on the raw cap": cyc_text('rows = con.execute(_signal_sql("km.cap_used > ?")',
                                          'rows = con.execute(_signal_sql("km.marketCap > ?")'),
    "the picks on the raw cap": cyc_text('candidates = _candidates_sql("km.cap_used > ?")',
                                         'candidates = _candidates_sql("km.marketCap > ?")'),
    "the signal a day early": functools.partial(cyc_load, then=day_off),
    "select ignoring its signal": functools.partial(cyc_load, then=blind_select),
    "run_backtest on its own gate": functools.partial(cyc_load, then=own_gate),
}


def main():
    checks = [("window_dates", window_failures), ("screen_day", day_failures),
              ("an empty --global leg", empty_leg_failures),
              ("dcf-discount --global singapore SES", dcf_singapore_global_failures),
              ("a closed day before today", closed_day_failures),
              ("the cut", cut_failures),
              ("screens.traded", traded_failures), ("live traded twins", traded_twin_failures),
              ("the table", table_failures)]
    checks += [(t, functools.partial(parity_failures, t)) for t in CASES]
    checks += [(f"{t}'s rules", functools.partial(rules_failures, t)) for t in CASES]
    checks += [(f"{t} --global", functools.partial(global_failures, t)) for t in CASES]
    checks += [("main", main_failures), ("no sectors", sectorless_failures),
               ("no annual filings", no_filings_failures),
               ("rising-yield's hand list", hand_run_failures), ("its screen's hand list", hand_screen_failures),
               ("the opt-in switches", switch_failures), ("the typed topics' results", typed_results_failures),
               ("dogs-of-dow's stand-in bar", standin_failures), ("dogs-of-dow's run_all", dogs_runall_failures),
               ("a Dow member listed elsewhere", dow_failures)]
    checks += [(f"{t} off the grid", functools.partial(offgrid_failures, t)) for t in OFFGRID]
    checks += [("the Graham topics' results", graham_results_failures),
               ("a Graham screen on a closed day", graham_closed_failures), ("sr-1's helper", ordinary_failures)]
    checks += [(f"{t} {what}", functools.partial(fn, t)) for t in GRAHAM for what, fn in (
        ("the cut", graham_cut_failures), ("off the grid", graham_offgrid_failures),
        ("run_all", graham_runall_failures))]
    checks += [(f"{CYC}'s signal", cyc_signal_failures),
               (CYC, cyc_failures), (f"{CYC}'s rules", cyc_rules_failures), (f"{CYC}'s results", cyc_results_failures),
               (f"{CYC} on empty data", cyc_empty_failures), (f"{CYC} main", cyc_main_failures),
               (f"{CYC} --global", functools.partial(global_failures, CYC))]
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
    for name, loader in CYC_MUTANTS.items():
        got = cyc_failures(loader=loader)
        if not got:
            survived.append(f"{CYC}: {name}")
        elif all(x.startswith("error:") for x in got):
            errored.append(f"{CYC}: {name}: {got[0]}")
    if survived or errored:
        print("test_screen_parity: FAIL (mutants survived:", survived, "; caught only by an error:", errored, ")")
        sys.exit(1)
    days = sum(len(c['books']) for c in CASES.values()) + len(CYC_BOOKS)
    print(f"test_screen_parity: PASS ({len(CASES) + 1} topics, {days} leg-days, "
          f"{len(MUTANTS) + len(CYC_MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
