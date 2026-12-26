#!/usr/bin/env python3
"""Offline check that dividend-growth's streak ENDS at the last complete year (no network).

The streak is the number of consecutive calendar years, ending at the year before the rebalance,
in which the year's adjDividend sum (by ex-date) rose over the prior year's. A year with no
dividend, a cut or a flat year breaks it, and the first paid year after a gap is not an increase.
A July 2021 rebalance reads 2020 as the last complete year; 2021's dividends are not read at all.
Counting the increase-years after the last recorded decrease let a company that stopped paying
keep its streak for good and a skipped year count as an increase: 13 of Sweden's top 30 in
July 2021 had paid nothing in 2020.

The screen runs on the topic's own fetch over a made-up NYSE warehouse: lag rule lr-1 on each of its three
fiscal-year tables (LATE: a row filed after the July 2021 screen stays out), ur-5's hand list (AAC, MFIC), the
payout, cash-flow and size tests, the tie order and the same-security dedup. The streak rules run one line at a
time (STREAK_CASES: the rise tolerance, the one-off list, re-basing a missed split, the clip, the factor-only
rule, the raw-row repair, the flags), StreakRecord on a made-up leg (REC_LINES), the results file on the
synthetic SET leg (its keys, cost_model, a no-costs run, the same verdicts with the data checks on and off), and
screen.py on the backtest's fetch and screen. Every mutant of the topic's source, or of screen.py, must trip a
check by a wrong answer, not an error.

Usage:
    python scripts/test_dividend_growth_selection.py [repo root]
"""
import ast
import contextlib
import hashlib
import io
import json
import os
import sys
import tempfile
import types
from datetime import date, datetime, timedelta, timezone

import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PATH = os.path.join(ROOT, "dividend-growth", "backtest.py")
with open(PATH) as fh:
    SRC = fh.read()
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import test_data_checks as tdc  # noqa: E402
import test_52wh_selection as wh  # noqa: E402  (NoWalk, WalkCalled, bound, load, screen_main)
from cli_utils import get_mktcap_threshold  # noqa: E402
from costs import get_fx_per_usd  # noqa: E402

TOPIC = "dividend-growth"
D21, D20 = date(2021, 7, 1), date(2020, 7, 1)   # last complete years: 2020 and 2019
FLOOR = 1e9
CUT = 5                                         # a top-N small enough to bite on the made-up book
_SHARED = {}                                    # fixtures built once: the fake clients only read them


def ep(d):
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp())


def load(src):
    mod = types.ModuleType("dg_selection")
    mod.__file__ = PATH
    exec(compile(src, PATH, "exec"), mod.__dict__)
    return mod


def up(first, last, skip=()):
    """{year: dividend}, one a year from `first` to `last`, each above the one before; `skip` years pay nothing."""
    return {y: 1.0 + 0.1 * (y - first) for y in range(first, last + 1) if y not in skip}


OK = (0.40, 100.0)      # dividendPayoutRatio, freeCashFlow
# symbol: ({year: dividend}, marketCap, payout, FCF). Streaks are as of year-end 2020 / 2019.
COMPANIES = {
    "CLEAN": (up(2009, 2021), 5e9, *OK),                            # 11 / 10; 2021's rise is not read
    "FUTURE_CUT": ({**up(2009, 2020), 2021: 0.2}, 4e9, *OK),        # 11 / 10; the cut comes after both year-ends
    "RESTART": (up(2000, 2020, skip=(2010,)), 9e9, *OK),            # 9 / 8: 2011 follows a gap, the run starts 2012
    "TWIN_A": (up(2012, 2020), 3e9, *OK),                           # 8 / 7; one ISIN with TWIN_B
    "TWIN_B": (up(2012, 2020), 3.5e9, *OK),
    "TIE_A": (up(2013, 2020), 2e9, *OK),                            # 7 / 6; same size, symbol decides
    "TIE_B": (up(2013, 2020), 2e9, *OK),
    "CUT_2015": ({**up(2008, 2014), **{y: 0.1 * (y - 2010) for y in range(2015, 2021)}}, 2.5e9, *OK),   # 5 / 4
    "EDGE": (up(2015, 2020), 1.5e9, *OK),                           # 5 / 4: first paid 2015
    "STOPPED_2020": (up(2009, 2019), 8e9, *OK),                     # 0 / 10: nothing in 2020 (the Sweden shape)
    "STOPPED_LONG": (up(2005, 2015), 8e9, *OK),                     # 0 / 0: silent since 2015
    "GAP_SKIP": (up(2010, 2020, skip=(2018,)), 8e9, *OK),           # 1 / 0: 2019 beats 2017 but follows a gap
    "GAP_4": (up(2005, 2020, skip=(2015,)), 8e9, *OK),              # 4 / 3: the run restarts after the gap
    "CUT_2018": ({**up(2008, 2017), 2018: 0.5, 2019: 0.6, 2020: 0.7}, 8e9, *OK),   # 2 / 1
    "FLAT_2020": ({**up(2009, 2019), 2020: up(2009, 2019)[2019]}, 7e9, *OK),       # 0 / 10
    "CUT_2020": ({**up(2009, 2019), 2020: 0.3}, 6e9, *OK),          # 0 / 10
    "INCOMPLETE": (up(2016, 2021), 8e9, *OK),                       # 4 / 3: the fifth rise is in 2021
    "HIGH_PAYOUT": (up(2009, 2020), 8e9, 0.95, 100.0),              # 11, payout over the cap
    "NEG_PAYOUT": (up(2009, 2020), 8e9, -0.20, 100.0),              # 11, a negative payout (a loss)
    "PAYOUT_FELL": (up(2009, 2020), 1.2e9, *OK),                    # 11 / 10: over the cap before FY2020 (EARLY)
    "NEG_FCF": (up(2009, 2020), 8e9, 0.40, -5.0),                   # 11, negative FCF
    "SMALL": (up(2009, 2020), 5e8, *OK),                            # 11, under the size floor
    # 1 / 0 under the rules, 11 / 10 on the vendor's rows: its 2019 rise is under the tolerance
    "ROUNDED": ({**up(2009, 2018), 2019: up(2009, 2018)[2018] * 1.00003, 2020: up(2009, 2018)[2018] * 1.1}, 8.5e9, *OK),
    # 5 / 4, fiscal years ending 31 March (LATE_FY): each one's FY2021 row fails one test (LATE) and is filed on
    # 15 July 2021, after the July 2021 screen, so lag rule lr-1 reads its FY2020 row there, in all three tables
    "LATE_PAYOUT": (up(2015, 2020), 2.4e9, *OK),
    "LATE_FCF": (up(2015, 2020), 2.3e9, *OK),
    "LATE_CAP": (up(2015, 2020), 2.2e9, *OK),
    # 5 / 4: a blank-check shell on ur-4's hand list and not on ur-3's, and a business development company on ur-5's
    # and not on ur-4's, so ur-5 removes both at the fetch
    "AAC": (up(2015, 2020), 1.6e9, *OK),
    "MFIC": (up(2015, 2020), 1.7e9, *OK),
}
LATE = {"LATE_PAYOUT": {"payout": 0.95}, "LATE_FCF": {"fcf": -5.0}, "LATE_CAP": {"mcap": 5e8}}
EARLY = {"PAYOUT_FELL": {"payout": 0.95}}   # on every FY row but the last: the latest readable row decides
LATE_FY = [date(2019, 3, 31), date(2020, 3, 31), date(2021, 3, 31)]   # each filed 106 days after it ends
# streak DESC, marketCap DESC, symbol; one line per ISIN
BOOK_2021 = [("CLEAN", 5e9), ("FUTURE_CUT", 4e9), ("PAYOUT_FELL", 1.2e9), ("RESTART", 9e9), ("TWIN_A", 3e9), ("TIE_A", 2e9), ("TIE_B", 2e9),
             ("CUT_2015", 2.5e9), ("LATE_PAYOUT", 2.4e9), ("LATE_FCF", 2.3e9), ("LATE_CAP", 2.2e9), ("EDGE", 1.5e9)]
# a year earlier the 2020 stoppers are still in: 2020 was not complete in July 2020
BOOK_2020 = [("STOPPED_2020", 8e9), ("FLAT_2020", 7e9), ("CUT_2020", 6e9), ("CLEAN", 5e9), ("FUTURE_CUT", 4e9),
             ("RESTART", 9e9), ("TWIN_A", 3e9), ("TIE_A", 2e9), ("TIE_B", 2e9)]


def warehouse():
    """A DuckDB stand-in for the warehouse holding COMPANIES on NYSE: profile (ur-5's columns, every line an
    ordinary share), FY rows for 2018 to 2020 filed 60 days after the year end (LATE's: LATE_FY, each filed 106
    days after it ends, the last with LATE's values; EARLY's values on every row but the last), dividend_calendar (both columns equal), no splits, and a bar
    the day after each rebalance date."""
    src = duckdb.connect()
    src.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR, country VARCHAR, isin VARCHAR, "
                "sector VARCHAR, marketCap DOUBLE, isActivelyTrading BOOLEAN, currency VARCHAR, companyName VARCHAR, "
                "cik VARCHAR, isFund BOOLEAN, isEtf BOOLEAN, isAdr BOOLEAN, industry VARCHAR)")
    for t, cols in (("financial_ratios", "dividendPayoutRatio DOUBLE"), ("key_metrics", "marketCap DOUBLE"),
                    ("cash_flow_statement", "freeCashFlow DOUBLE, reportedCurrency VARCHAR"),
                    ("income_statement", "filingDate VARCHAR")):
        src.execute(f"CREATE TABLE {t}(symbol VARCHAR, period VARCHAR, date VARCHAR, dateEpoch BIGINT, {cols})")
    src.execute("CREATE TABLE dividend_calendar(symbol VARCHAR, date VARCHAR, adjDividend DOUBLE, dividend DOUBLE)")
    src.execute("CREATE TABLE splits_calendar(symbol VARCHAR, date VARCHAR, dateEpoch BIGINT, numerator DOUBLE, "
                "denominator DOUBLE)")
    src.execute("CREATE TABLE stock_eod(symbol VARCHAR, date VARCHAR, dateEpoch BIGINT, adjClose DOUBLE, "
                "close DOUBLE, volume DOUBLE)")
    for s, (divs, mcap, payout, fcf) in COMPANIES.items():
        isin = "XX000TWIN" if s.startswith("TWIN") else f"XX000{s}"
        src.execute("INSERT INTO profile VALUES (?, 'NYSE', 'US', ?, 'Industrials', ?, TRUE, 'USD', ?, NULL, "
                    "FALSE, FALSE, FALSE, 'Machinery')", [s, isin, mcap, f"{s.title()} Corp"])
        src.executemany("INSERT INTO dividend_calendar VALUES (?, ?, ?, ?)",
                        [(s, f"{y}-05-15", v, v) for y, v in divs.items()])
        fys, lag = (LATE_FY, 106) if s in LATE else ([date(fy, 12, 31) for fy in (2018, 2019, 2020)], 60)
        for d in fys:
            v = {"payout": payout, "mcap": mcap, "fcf": fcf,
                 **(LATE.get(s, {}) if d == fys[-1] else EARLY.get(s, {}))}
            src.execute("INSERT INTO financial_ratios VALUES (?, 'FY', ?, ?, ?)", [s, d.isoformat(), ep(d), v["payout"]])
            src.execute("INSERT INTO key_metrics VALUES (?, 'FY', ?, ?, ?)", [s, d.isoformat(), ep(d), v["mcap"]])
            src.execute("INSERT INTO cash_flow_statement VALUES (?, 'FY', ?, ?, ?, 'USD')",
                        [s, d.isoformat(), ep(d), v["fcf"]])
            src.execute("INSERT INTO income_statement VALUES (?, 'FY', ?, ?, ?)",
                        [s, d.isoformat(), ep(d), (d + timedelta(days=lag)).isoformat()])
        for d in (D20, D21):
            day = d + timedelta(days=1)
            src.execute("INSERT INTO stock_eod VALUES (?, ?, ?, 50.0, 50.0, 1e6)", [s, day.isoformat(), ep(day)])
    return src


def fetch(mod):
    """The topic's own fetch_data_via_api over the warehouse, data checks off: div_yoy is built by its rules."""
    mod.print = lambda *a, **k: None
    if "warehouse" not in _SHARED:   # built once: the fake client only reads it
        _SHARED["warehouse"] = warehouse()
    return mod.fetch_data_via_api(tdc.FakeClient(_SHARED["warehouse"]), ["NYSE"], [D20, D21])


def failures(src):
    try:
        mod = load(src)
        con = fetch(mod)
        got21 = mod.screen_stocks(con, D21, FLOOR, offset_days=1)
        got20 = mod.screen_stocks(con, D20, FLOOR, offset_days=1)
        mod.MAX_STOCKS = CUT
        cut21 = mod.screen_stocks(con, D21, FLOOR, offset_days=1)
    except Exception as e:  # a mutant that breaks the module fails loudly
        return [f"error: {type(e).__name__}: {e}"]
    out = []
    for label, got, want in (("July 2021 book", got21, BOOK_2021), ("July 2020 book", got20, BOOK_2020),
                             (f"July 2021 top {CUT}", cut21, BOOK_2021[:CUT])):
        if [(s, c) for s, c, _ in got] != want:
            out.append(f"{label} {[s for s, _, _ in got]} != {[s for s, _ in want]}")
    return out


HAVING = "HAVING COUNT(*) >= ? AND MAX(d.yr) = ?"
ORDER = "ORDER BY consecutive_years DESC, marketCap DESC NULLS LAST, symbol"
MAX_YEAR = "max_year = target_date.year - 1\n"
MUTANTS = {
    # the old bug, half one: a skipped year read as an increase
    "the year after a gap not a break": ('            out[y] = (False, "gap")\n', "            continue\n"),
    "a gap year compared with the last paid year": ("        if y - 1 not in adj:\n", "        if False:\n"),
    # the old bug, half two: the run need not end at the last complete year
    "streak not anchored": (HAVING, "HAVING COUNT(*) >= ? AND ? IS NOT NULL"),
    "anchored a year early": (HAVING, "HAVING COUNT(*) >= ? AND MAX(d.yr) >= ? - 1"),
    "reads the rebalance year": (MAX_YEAR, "max_year = target_date.year\n"),
    "last complete year a year stale": (MAX_YEAR, "max_year = target_date.year - 2\n"),
    "a later cut hides the streak": ("WHERE increased = 0 AND yr <= ?", "WHERE increased = 0 AND ? IS NOT NULL"),
    "later increases counted": ("d.increased = 1 AND d.yr <= ?", "d.increased = 1 AND ? IS NOT NULL"),
    # threshold, ranking, tie-break and the wiring around them stay as they were
    "no payout floor": ("AND fr.dividendPayoutRatio >= ? AND", "AND ? IS NOT NULL AND"),
    "the oldest payout row read first": ("ORDER BY filing_epoch DESC, dividendPayoutRatio DESC",
                                         "ORDER BY filing_epoch ASC, dividendPayoutRatio DESC"),
    "flat year counted as an increase":("elif not adj[y] > adj[y - 1] * (1 + tol):", "elif not adj[y] >= adj[y - 1]:"),
    "no minimum streak": (HAVING, "HAVING ? IS NOT NULL AND MAX(d.yr) = ?"),
    "minimum streak exclusive": (HAVING, "HAVING COUNT(*) > ? AND MAX(d.yr) = ?"),
    "floor and anchor parameters swapped": ("streak_params = [max_year, max_year, MIN_STREAK, max_year]",
                                            "streak_params = [max_year, max_year, max_year, MIN_STREAK]"),
    "ranked by size first": (ORDER, "ORDER BY marketCap DESC, consecutive_years DESC, symbol"),
    "shortest streak first": (ORDER, "ORDER BY consecutive_years, marketCap DESC, symbol"),
    "tie-break reversed": (ORDER, ORDER + " DESC"),
    "no same-security dedup": ("FROM ({isin_dedup_sql(candidates, target_date,",
                               "FROM ({(lambda *a, **k: candidates)(candidates, target_date,"),
    "cut before the dedup": ("FROM streak s JOIN ({passing_sql}) p ON p.symbol = s.symbol\n",
                             "FROM streak s JOIN ({passing_sql}) p ON p.symbol = s.symbol ORDER BY"
                             f" s.consecutive_years DESC, p.marketCap DESC, s.symbol LIMIT {CUT}\n"),
    "the payout read without the lag rule": ("FROM ratios_cache WHERE avail_epoch <= ?",
                                             "FROM ratios_cache WHERE ? IS NOT NULL"),
    "the market cap read without the lag rule": ("WHERE m.avail_epoch <= ?", "WHERE ? IS NOT NULL"),
    "the cash flow read without the lag rule": ("FROM cashflow_cache WHERE avail_epoch <= ?",
                                                "FROM cashflow_cache WHERE ? IS NOT NULL"),
    "the universe on ur-3's rules": ("UNIVERSE_RULES = UNIVERSE_RULES_V5",
                                     "UNIVERSE_RULES = __import__('data_utils').UNIVERSE_RULES_V3"),
    "the universe on ur-4's rules": ("UNIVERSE_RULES = UNIVERSE_RULES_V5",
                                     "UNIVERSE_RULES = __import__('data_utils').UNIVERSE_RULES_V4"),
    "no payout cap": ("AND fr.dividendPayoutRatio <= ?", "AND ? IS NOT NULL"),
    "no FCF test": ("AND cf.freeCashFlow > ?", "AND ? IS NOT NULL"),
    "no size floor": ('_passing_sql("km.cap_used > ?")', '_passing_sql("? IS NOT NULL")'),
    "the screen reads the vendor's verdicts": (
        'rows += [(s, y, int(v[0])) for y, v in self.lines[s]["years"].items() if v[0] is not None]',
        'rows += [(s, y, int(v[1])) for y, v in self.lines[s]["years"].items() if v[1] is not None]'),
}


# ---------------------------------------------------------------- the streak rules, one line at a time
# streak_years(rows, splits, one_off, first_day, cross): rows are (ex-date, adjDividend, dividend), splits
# (epoch, numerator, denominator), one_off the line's entries (ex-date, raw amount, raw kept, kind, source).

def yearly(*spec, q=1.0, day="05-15"):
    """One row a year: spec is (year, adj) pairs, raw = adj / q."""
    return [(f"{y}-{day}", a, a / q) for y, a in spec]


def rising(first, last, start=1.0, step=0.1, q=1.0):
    return yearly(*[(y, start + step * (y - first)) for y in range(first, last + 1)], q=q)


def ep_of(day):
    return ep(date.fromisoformat(day))


HPQ_ROW = ("2000-06-05", 7.0797, 31.179)
HPQ_Q = 7.0797 / 31.179
SPIN = ("2000-06-05", 31.179, 0.0, "spin-off", "a source")
# 1414.T's shape: a 4:1 split on 2025-12-29 the vendor never applied, its split-day row on the new basis.
MISSED = [("2023-06-28", 70.0, 70.0), ("2023-12-27", 70.0, 70.0), ("2024-06-27", 74.0, 74.0),
          ("2024-12-26", 74.0, 74.0), ("2025-06-27", 111.5, 111.5), ("2025-12-29", 20.5, 20.5),
          ("2026-06-26", 25.0, 25.0)]
DUP_SPLITS = [(1766966000, 4.0, 1.0), (1766966400, 4.0, 1.0)]   # the same 4:1, 400 s apart (UTC 12-28 and 12-29)
# A 2:1 split on 2010-06-01 with two rows a year: before it adj = raw / q when applied.
def two_for_one(applied, record=(2.0, 1.0), raw_after=None, day_raw=None, q=2.0):
    before = [("2009-05-01", 0.50, 0.50), ("2009-11-01", 0.52, 0.52), ("2010-03-01", 0.54, 0.54)]
    after = [("2010-11-01", 0.28, 0.28), ("2011-05-01", 0.29, 0.29)] if raw_after is None else raw_after
    rows = [(d, a / q if applied else a, w) for d, a, w in before] + after
    if day_raw is not None:
        rows.append(("2010-06-01", day_raw if not applied else day_raw / 2, day_raw))
    return {"rows": rows, "splits": [(ep_of("2010-06-01"), *record)]}


# name: (kwargs for streak_years, {year: (rose, rose under the vendor's adjDividend, reason)} wanted for the years
# listed, other wanted keys)
STREAK_CASES = {
    "a rise under the tolerance is no rise; one over it is": (
        {"rows": yearly((2015, 1.0), (2016, 1.1), (2017, 1.2), (2018, 1.3), (2019, 1.4), (2020, 1.40005),
                        (2021, 1.4003))},
        {2019: (True, True, "rise"), 2020: (False, True, "rounding"), 2021: (True, True, "rise")}, {}),
    "a raw rise under the tolerance is no raw rise": (
        {"rows": [("2015-05-15", 1.0, 1.0), ("2016-05-15", 1.0003, 1.00005)]},
        {2016: (False, True, "factor_only")}, {}),
    "a listed spin-off row leaves both columns": (
        {"rows": [(f"{y}-0{m}-01", v * HPQ_Q, v) for y, v in ((1997, 0.14), (1998, 0.15), (1999, 0.16), (2000, 0.16),
                                                               (2001, 0.17)) for m in (3, 9)] + [HPQ_ROW],
         "one_off": [SPIN]},
        {1999: (True, True, "rise"), 2000: (False, True, "one_off"), 2001: (True, False, "one_off")},
        {"stale": [], "spikes": []}),
    "a listed special that made a false break no longer breaks": (
        {"rows": rising(1996, 2003, 0.20, 0.01) + [("2001-12-03", 0.972, 0.972)],
         "one_off": [("2001-12-03", 0.972, 0.0, "spin-off", "a source")]},
        {2001: (True, True, "rise"), 2002: (True, False, "one_off"), 2003: (True, True, "rise")}, {}),
    "an entry's kept amount is booked at its row's adjustment": (
        {"rows": [("2008-05-19", 0.13, 0.26), ("2009-05-19", 0.165, 0.33), ("2009-09-19", 0.105, 0.21),
                  ("2010-05-19", 0.15, 0.30)],
         "one_off": [("2009-05-19", 0.33, 0.07, "special", "a source")]},
        {2009: (True, True, "rise"), 2010: (True, False, "one_off")}, {"sums": {2009: 0.14}}),
    "a scale entry takes a row the vendor holds at a multiple back to the amount paid, so a flat year stays flat": (
        {"rows": [("2009-07-03", 1.25, 6.25), ("2010-07-02", 2.25, 11.25), ("2011-06-30", 194.36, 971.8),
                  ("2012-06-28", 237.55, 1187.75)],
         "one_off": [("2011-06-30", 971.8, 11.25, "scale", "a source"),
                     ("2012-06-28", 1187.75, 13.75, "scale", "a source")]},
        {2010: (True, True, "rise"), 2011: (False, True, "one_off"), 2012: (True, True, "rise")},
        {"sums": {2011: 2.25, 2012: 2.75}, "stale": []}),
    "an entry whose row moved or changed is stale and changes nothing": (
        {"rows": rising(2010, 2014) + [("2012-07-01", 3.0, 3.0)],
         "one_off": [("2012-07-01", 2.5, 0.0, "special", "a source"), ("2013-01-02", 1.0, 0.0, "special", "a")]},
        {2012: (True, True, "rise"), 2013: (False, False, "adj")}, {"stale": ["2012-07-01", "2013-01-02"]}),
    "a factor-only rise with a split that year counts, and is recorded": (
        {"rows": [("2012-05-15", 1.2, 1.2), ("2013-05-15", 1.3, 1.3), ("2014-05-15", 1.4, 1.3)],
         "splits": [(ep_of("2014-02-01"), 6.0, 5.0)]},
        {2014: (True, True, "rise")}, {"explained": [(2014, 1.2, "split")]}),
    "a factor-only rise with a split the year before counts": (
        {"rows": [("2012-05-15", 1.2, 1.2), ("2013-05-15", 1.3, 1.3), ("2014-05-15", 1.4, 1.3)],
         "splits": [(ep_of("2013-02-01"), 6.0, 5.0)]},
        {2014: (True, True, "rise")}, {"explained": [(2014, 1.2, "split")]}),
    "a factor-only rise with a split two years before breaks": (
        {"rows": [("2012-05-15", 1.2, 1.2), ("2013-05-15", 1.3, 1.3), ("2014-05-15", 1.4, 1.3)],
         "splits": [(ep_of("2012-02-01"), 6.0, 5.0)]},
        {2014: (False, True, "factor_only")}, {"explained": []}),
    "a factor-only rise with no split breaks": (
        {"rows": [("2012-05-15", 1.2, 1.2), ("2013-05-15", 1.3, 1.3), ("2014-05-15", 1.4, 1.3)]},
        {2014: (False, True, "factor_only")}, {}),
    "a ratio with a term over 20 explains a rise and is not a plain split": (
        {"rows": [("2012-05-15", 1.2, 1.2), ("2013-05-15", 1.3, 1.3), ("2014-05-15", 1.4, 1.3)],
         "splits": [(ep_of("2014-02-01"), 2000.0, 1653.0)]},
        {2014: (True, True, "rise")}, {"explained": [(2014, round(2000 / 1653, 6), "other")]}),
    # CAG's 2002 shape: one quarterly raw row reads 0.18 where its neighbours' ratios (1.0 and 1.04) give 0.2304
    "an isolated raw row is repaired from its neighbours' mean ratio": (
        {"rows": [(f"{y}-{m:02d}-15", v, {(2002, 8): 0.18, (2002, 11): v / 1.04}.get((y, m), v))
                  for y, v in ((2001, 0.225), (2002, 0.235), (2003, 0.24)) for m in (2, 5, 8, 11)]},
        {2002: (True, True, "rise"), 2003: (True, True, "rise")},
        {"repaired": [("2002-08-15", 0.18, 0.235 / ((1.0 + 0.235 / (0.235 / 1.04)) / 2))], "factor_only": []}),
    # the same row inflated: repaired down, its year's raw rise goes and the factor-only rule breaks it
    "a repair that takes a raw rise away": (
        {"rows": [(f"{y}-{m:02d}-15", v, 0.30 if (y, m) == (2002, 8) else v * 0.95 if y == 2002 else v)
                  for y, v in ((2001, 0.225), (2002, 0.235), (2003, 0.24)) for m in (2, 5, 8, 11)]},
        {2002: (False, True, "repaired")}, {"factor_only": [2002]}),
    # ratios 1.0, 1.3, 1.6, 1.6, 1.6: 2011 is off both neighbours, but they disagree; 2013 agrees with both
    "a row its neighbours agree with, or neighbours that disagree, leave it alone": (
        {"rows": [("2010-05-15", 1.0, 1.0), ("2011-05-15", 1.1, 1.1 / 1.3), ("2012-05-15", 1.2, 1.2 / 1.6),
                  ("2013-05-15", 1.3, 1.3 / 1.6), ("2014-05-15", 1.4, 1.4 / 1.6)]},
        {}, {"repaired": []}),
    # ratios 1.0, 1.04, 1.0, 1.06, 1.02: 2011 is 4% off both neighbours, 2013 6% off one and 4% off the other
    "a row 4% off both neighbours, or over 5% off one only, is left alone": (
        {"rows": [("2010-05-15", 1.0, 1.0), ("2011-05-15", 1.1, 1.1 / 1.04), ("2012-05-15", 1.2, 1.2),
                  ("2013-05-15", 1.3, 1.3 / 1.06), ("2014-05-15", 1.4, 1.4 / 1.02)]},
        {}, {"repaired": []}),
    "years with no nonzero raw row let adj decide": (
        {"rows": [(d, a, 0.0) for d, a, _ in rising(2010, 2013)] + rising(2014, 2016, 1.4)},
        {2013: (True, True, "rise"), 2014: (True, True, "rise"), 2016: (True, True, "rise")}, {}),
    "a split the vendor missed is applied once, its split-day row on the new basis": (
        {"rows": MISSED, "splits": DUP_SPLITS},
        {2024: (True, True, "rise"), 2025: (True, False, "rebased")},
        {"sums": {2024: 37.0, 2025: 48.375}, "rebased": [("2025-12-29", 4.0, "missed", "new")]}),
    "an applied split changes nothing": (
        two_for_one(True), {}, {"rebased": [("2010-06-01", 2.0, "applied", None)], "sums": {2009: 0.51, 2010: 0.55}}),
    "an applied split whose record is inverted changes nothing": (
        two_for_one(True, record=(1.0, 2.0)), {},
        {"rebased": [("2010-06-01", 0.5, "applied_inverted", None)], "sums": {2009: 0.51, 2010: 0.55}}),
    "a missed split whose record is inverted is applied the right way round": (
        two_for_one(False, record=(1.0, 2.0)), {},
        {"rebased": [("2010-06-01", 0.5, "missed_inverted", None)], "sums": {2009: 0.51, 2010: 0.55}}),
    "a split-day row on the old basis is re-based with the rows before it": (
        two_for_one(False, day_raw=0.54), {},
        {"rebased": [("2010-06-01", 2.0, "missed", "old")], "sums": {2009: 0.51, 2010: 0.82}}),
    "a record whose adjustment and raw both stay flat is left alone": (
        two_for_one(False, raw_after=[("2010-11-01", 0.56, 0.56), ("2011-05-01", 0.58, 0.58)]), {},
        {"rebased": [("2010-06-01", 2.0, "flat", None)], "sums": {2009: 1.02, 2010: 1.1}}),
    "a step 1.6 times the ratio's log, far from applied, inverted and flat, is left alone": (
        two_for_one(True, q=2 ** 1.6), {}, {"rebased": [("2010-06-01", 2.0, "other", None)]}),
    "a ratio under 1.5 is left alone": (
        two_for_one(False, record=(21.0, 20.0)), {}, {"rebased": [("2010-06-01", 1.05, "small", None)]}),
    "a record outside the ratio bounds is skipped": (
        two_for_one(False, record=(0.0, 1.0)), {}, {"rebased": [("2010-06-01", 0.0, "skipped", None)]}),
    "a split with no row on one side is left alone": (
        two_for_one(False, raw_after=[]), {}, {"rebased": [("2010-06-01", 2.0, "one_side", None)]}),
    "each split's rows stop at its neighbour's date": (   # unbounded, the 2:1 would read 0.30 and 0.105 after it
        {"rows": [("2009-05-01", 0.58, 0.58), ("2010-05-01", 0.60, 0.60), ("2010-12-01", 0.30, 0.30),
                  ("2011-05-01", 0.105, 0.105), ("2012-05-01", 0.11, 0.11)],
         "splits": [(ep_of("2010-11-01"), 2.0, 1.0), (ep_of("2011-02-01"), 3.0, 1.0)]}, {},
        {"rebased": [("2010-11-01", 2.0, "missed", None), ("2011-02-01", 3.0, "missed", None)],
         "sums": {2010: 0.2, 2011: 0.105, 2012: 0.11}}),
    "a line that reports in another currency is left alone": (
        {"rows": MISSED + [("2021-06-28", 50.0, 50.0), ("2021-12-28", 50.0, 50.0), ("2022-06-28", 60.0, 50.0),
                           ("2022-12-28", 60.0, 50.0)], "splits": DUP_SPLITS, "cross": True},
        {2022: (False, True, "factor_only")},
        {"rebased": [("2025-12-29", 4.0, "cross_currency", None)], "sums": {2024: 148.0}, "factor_only": [2022]}),
    "the first paid year after a gap is a break": (
        {"rows": yearly((2010, 1.0), (2011, 1.1), (2013, 1.3), (2014, 1.4))},
        {2011: (True, True, "rise"), 2013: (False, False, "adj"), 2014: (True, True, "rise")}, {}),
    "exact duplicate rows count once": (
        {"rows": rising(2015, 2018) + [("2018-05-15", 1.3, 1.3)]},
        {2018: (True, True, "rise")}, {"sums": {2018: 1.3}}),
    "a clipped line's rows before its first own day are cut": (
        {"rows": rising(2012, 2020) + [("2017-11-15", 0.5, 0.5)], "first_day": "2017-06-01"},
        {2016: (None, True, "clipped"), 2017: (None, True, "clipped"), 2018: (True, False, "clipped")},
        {"sums": {2017: 0.5}}),
    "a spike row off the list is flagged": (
        {"rows": rising(2012, 2016) + [("2015-09-01", 6.0, 6.0)]}, {},
        {"spikes": [("2015-09-01", 6.0)]}),
    "a year whose adj didn't rise while raw did is recorded": (
        {"rows": [("2015-05-15", 1.0, 1.0), ("2016-05-15", 0.99, 1.02)]},
        {2016: (False, False, "adj")}, {"reverse": [2016]}),
    "a year whose raw rose when adj didn't, with a split that year, is not recorded": (
        {"rows": [("2015-05-15", 1.0, 1.0), ("2016-05-15", 0.99, 1.02)], "splits": [(ep_of("2016-03-01"), 21.0, 20.0)]},
        {2016: (False, False, "adj")}, {"reverse": []}),
}


# SCL.TO's 2009 special row under the topic's own entry, which keeps that quarter's regular 0.07: 2009 sums to 0.27
SCL_ROWS = [("2008-08-19", 0.25, 0.25), ("2009-05-19", 0.26, 0.26), ("2009-08-19", 0.20, 0.20),
            ("2010-08-19", 0.30, 0.30)]


def streak_failures(src):
    out = []
    try:
        mod = load(src)
        got = {}
        for name, (kw, _, _) in STREAK_CASES.items():
            got[name] = mod.streak_years(**{"splits": [], **kw})
        scl = mod.streak_years(SCL_ROWS, [], [e[1:] for e in mod.ONE_OFF_PAYMENTS if e[0] == "SCL.TO"])
    except Exception as e:
        return [f"error: {type(e).__name__}: {e}"]
    if abs(scl["sums"].get(2009, -1) - 0.27) > 1e-9:
        out.append(f"SCL.TO's 2009 sums to {scl['sums'].get(2009)} under its entry, want 0.27 (kept 0.07)")
    listed = [n.value for n in ast.parse(src).body if isinstance(n, ast.Assign)
              and [getattr(t, "id", None) for t in n.targets] == ["ONE_OFF_PAYMENTS"]]
    try:   # contentkit reads the list from the code with ast.literal_eval
        if [ast.literal_eval(v) for v in listed] != [mod.ONE_OFF_PAYMENTS]:
            out.append("ONE_OFF_PAYMENTS isn't assigned once as the literal the module holds")
    except ValueError:
        out.append("ONE_OFF_PAYMENTS isn't a pure literal, so contentkit can't read it from the code")
    for name, (_, years, other) in STREAK_CASES.items():
        g = got[name]
        for y, want in years.items():
            have = g["years"].get(y)
            if have != want:
                out.append(f"{name}: {y} reads {have}, want {want}")
        for key, want in other.items():
            have = g.get(key)
            if key == "sums":
                bad = {y: (round(have.get(y, -1), 9), w) for y, w in want.items() if abs(have.get(y, -1) - w) > 1e-9}
                if bad:
                    out.append(f"{name}: sums {bad}")
            elif have != want:
                out.append(f"{name}: {key} {have}, want {want}")
    return out


# ---------------------------------------------------------------- the streak record (StreakRecord)
# On the July 2021 screen, every line a candidate: ROUND's 2019 rise is under the tolerance (rules 1, vendor 11);
# CROSS too, and its FY rows report in USD against its THB listing; FLAG's 2020 row is over 0.20 of its entry bar's
# close (15.0), though not of its adjClose (60.0); SPIKE's 2014 row is a spike inside its streak window (it breaks
# 2015, so both readings give 5); CLEAN and HPQ are clean and stay out; GBX.L lists in pence and reports in pounds,
# which is the same currency. HPQ is the one line here on the one-off list, so its entry is the leg's only one.
# FIXED's 2015 raw row reads 0.8 of its adjDividend: repaired, its streak is the vendor's, and the repair is listed.
# SPLIT's raw stays flat in 2014 across a 6:5 split the vendor applied to its earlier rows: a factor-only rise the
# split explains, so both readings give 11 and it is recorded for that alone; the split is listed as small.
# CLIP and START begin on 2016-01-01 (line starts), and only CLIP is a lookback clip: its rows before then are cut.
# HALVED's 2:1 in 2015 is one the vendor applied: counted, not listed, and its 2015 rise is explained.
# SHORT's streak is 7 (cuts in 2011 and 2013), and its one flagged row, 2010's, is outside that window.
# BROKEN's 2017 spike reads as a rise and breaks 2018, so both readings give 2: listed for the spike alone.
REC_RAW = {**{("FIXED", 2015): 0.8}, **{("SPLIT", y): 1.2 for y in range(2009, 2014)},
           **{("HALVED", y): 2.0 for y in range(2009, 2015)}}
REC_SPLITS = {"SPLIT": [(ep(date(2014, 2, 1)), 6.0, 5.0)], "HALVED": [(ep(date(2015, 2, 1)), 2.0, 1.0)]}
REC_PRICES = {"FLAG": (60.0, 15.0), "SHORT": (40.0, 40.0)}   # (adjClose, close) at each entry bar; 50.0 otherwise
REC_LINES = {
    "FIXED": (up(2009, 2020), "THB", "THB"),
    "ROUND": ({**up(2009, 2018), 2019: up(2009, 2018)[2018] * 1.00003, 2020: 2.5}, "THB", "THB"),
    "CROSS": ({**up(2009, 2018), 2019: up(2009, 2018)[2018] * 1.00003, 2020: 2.5}, "THB", "USD"),
    "FLAG": ({**up(2009, 2019), 2020: 4.0}, "THB", "THB"),
    "SPIKE": ({**up(2009, 2020), 2014: 10.0}, "THB", "THB"),
    "CLEAN": (up(2009, 2020), "THB", "THB"),
    "HPQ": (up(2009, 2020), "USD", "USD"),
    "GBX.L": (up(2009, 2020), "GBp", "GBP"),
    "SPLIT": ({y: v / 1.2 if y < 2014 else up(2009, 2020)[2013] if y == 2014 else v
               for y, v in up(2009, 2020).items()}, "THB", "THB"),
    "CLIP": (up(2009, 2020), "THB", "THB"),
    "START": (up(2009, 2020), "THB", "THB"),
    "HALVED": (up(2009, 2020), "THB", "THB"),
    "SHORT": ({2009: 1.0, 2010: 9.0, 2011: 1.1, 2012: 1.2, **{y: 1.0 + 0.1 * (y - 2013) for y in range(2013, 2021)}},
              "THB", "THB"),
    "BROKEN": ({**up(2009, 2020), 2017: 10.0}, "THB", "THB"),
}


class _Rules:
    starts, clips = {"CLIP": ("2016-01-01", "a line start"), "START": ("2016-01-01", "a line start")}, ["CLIP"]


def record_con(lines=REC_LINES, prices=REC_PRICES, days=(D21,)):
    con = duckdb.connect()
    con.execute("CREATE TABLE div_calendar(symbol VARCHAR, date VARCHAR, adjDividend DOUBLE, dividend DOUBLE)")
    con.execute("CREATE TABLE splits(symbol VARCHAR, split_epoch BIGINT, numerator DOUBLE, denominator DOUBLE)")
    con.execute("CREATE TABLE cashflow_cache(symbol VARCHAR, filing_epoch BIGINT, reportedCurrency VARCHAR)")
    con.execute("CREATE TABLE line_ccy(symbol VARCHAR, currency VARCHAR)")
    con.execute("CREATE TABLE universe(symbol VARCHAR)")
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE,"
                " volume DOUBLE)")
    for s, (divs, listing, fy) in lines.items():
        con.executemany("INSERT INTO div_calendar VALUES (?, ?, ?, ?)",
                        [(s, f"{y}-05-15", v, v * REC_RAW.get((s, y), 1.0)) for y, v in divs.items()])
        for x in REC_SPLITS.get(s, []):
            con.execute("INSERT INTO splits VALUES (?, ?, ?, ?)", [s, *x])
        con.execute("INSERT INTO cashflow_cache VALUES (?, ?, ?)", [s, ep(date(2020, 12, 31)), fy])
        con.execute("INSERT INTO line_ccy VALUES (?, ?)", [s, listing])
        con.execute("INSERT INTO universe VALUES (?)", [s])
        for d in days:
            con.execute("INSERT INTO prices_cache VALUES (?, ?, ?, ?, 1e6)",
                        [s, ep(d + timedelta(days=1)), *prices.get((s, d), prices.get(s, (50.0, 50.0)))])
    return con


# Two screens, July 2020 and July 2021. LAGGED (ROUND's shape: its window reaches back to 2009, though the rules'
# run is 1) is no candidate in 2020 and its close is 7.25 at both entry bars. Each screen tests every line on the
# years no earlier screen tested on it, so each of its rows over 1.45, from 2014 on, is flagged once. DROPPED has
# no row over 0.20 of its 2020 close (50.0) and closes at 7.25 in 2021: only its 2020 row is tested then.
LAG_LINES = {"LAGGED": (REC_LINES["ROUND"][0], "THB", "THB"), "DROPPED": REC_LINES["CLEAN"],
             "CLEAN": REC_LINES["CLEAN"]}
LAG_FLAGS = {"LAGGED": [f"{y}-05-15" for y in range(2014, 2021)], "DROPPED": ["2020-05-15"]}


def flag_failures(mod):
    rec = mod.StreakRecord()
    con = record_con(LAG_LINES, {"LAGGED": (7.25, 7.25), ("DROPPED", D21): (7.25, 7.25)}, (D20, D21))
    rec.build(con, _Rules())
    rec.record(con, D20, ["CLEAN"], 1)
    rec.record(con, D21, sorted(LAG_LINES), 1)
    lines = {x["symbol"]: x for x in rec.periods[1]["lines"]}
    have = {s: [f[0] for f in lines.get(s, {}).get("flags", [])] for s in LAG_FLAGS}
    return [] if have == LAG_FLAGS else [f"the flags in July 2021 {have}, want {LAG_FLAGS}"]


def record_failures(src):
    try:
        mod = load(src)
        rec = mod.StreakRecord()
        con = record_con()
        rec.build(con, _Rules())
        rec.record(con, D21, sorted(REC_LINES), 1)
        blk = rec.block()
        out = flag_failures(mod)
    except Exception as e:
        return [f"error: {type(e).__name__}: {e}"]
    lines = {x["symbol"]: x for x in blk["periods"][0]["lines"]}
    if list(lines) != ["BROKEN", "CLIP", "CROSS", "FIXED", "FLAG", "HALVED", "ROUND", "SPIKE", "SPLIT"]:
        out.append(f"recorded {list(lines)}, want BROKEN, CLIP, CROSS, FIXED, FLAG, HALVED, ROUND, SPIKE and SPLIT")
    x = lines.get("BROKEN", {})
    if (x.get("streak"), x.get("vendor_streak"), x.get("spikes")) != (2, 2, [["2017-05-15", 10.0]]):
        out.append(f"BROKEN: {x.get('streak')}, {x.get('vendor_streak')}, {x.get('spikes')}")
    x = lines.get("CLIP", {})
    if (x.get("streak"), x.get("vendor_streak")) != (4, 11) or {w for _, w in x.get("changed", [])} != {"clipped"}:
        out.append(f"CLIP: {x.get('streak')}, {x.get('vendor_streak')}, {x.get('changed')}")
    x = lines.get("SPLIT", {})
    if (x.get("streak"), x.get("vendor_streak"), x.get("changed"), x.get("explained")) != (11, 11, [], [[2014, 1.2, "split"]]):
        out.append(f"SPLIT: {x.get('streak')}, {x.get('vendor_streak')}, {x.get('changed')}, {x.get('explained')}")
    if blk.get("splits") != [["SPLIT", "2014-02-01", 1.2, "small", None]]:
        out.append(f"the block's splits {blk.get('splits')}, want SPLIT's 6:5 as small")
    fix = ["2015-05-15", up(2009, 2020)[2015] * 0.8, up(2009, 2020)[2015]]
    x = lines.get("FIXED", {})
    if (x.get("streak"), x.get("vendor_streak"), x.get("changed"), x.get("repaired")) != (11, 11, [], [fix]):
        out.append(f"FIXED: {x.get('streak')}, {x.get('vendor_streak')}, {x.get('changed')}, {x.get('repaired')}")
    if blk.get("repaired") != [["FIXED", *fix]]:
        out.append(f"the block's repairs {blk.get('repaired')}, want FIXED's")
    for s in ("ROUND", "CROSS"):
        x = lines.get(s, {})
        if (x.get("streak"), x.get("vendor_streak"), x.get("changed")) != (1, 11, [[2019, "rounding"]]):
            out.append(f"{s}: {x.get('streak')}, {x.get('vendor_streak')}, {x.get('changed')}")
    if lines.get("CROSS", {}).get("cross_currency") is not True or "cross_currency" in lines.get("ROUND", {}):
        out.append("only CROSS is marked cross_currency")
    flags = lines.get("FLAG", {}).get("flags")
    if not flags or [f[0] for f in flags] != ["2020-05-15"] or flags[0][2] != 15.0:
        out.append(f"FLAG's flags {flags}, want its 2020 row against the close 15.0")
    if lines.get("SPIKE", {}).get("spikes") != [["2014-05-15", 10.0]]:
        out.append(f"SPIKE's spikes {lines.get('SPIKE', {}).get('spikes')}")
    want = {"lines": 14, "cross_currency_lines": 1, "changed_line_years": {"clipped": 7, "rounding": 2},
            "flagged_rows": 1, "spike_rows": 2, "reverse_years": 0, "repaired_rows": 1,
            "split_outcomes": {"applied": 1, "small": 1}}
    if blk["counts"] != want:
        out.append(f"counts {blk['counts']}, want {want}")
    entries = blk["one_off"]["entries"]
    if [e[0] for e in entries] != ["HPQ"] or blk["one_off"]["entries_sha256"] != hashlib.sha256(
            json.dumps(entries).encode()).hexdigest():
        out.append(f"one-off entries {[e[0] for e in entries]} with their sha")
    return out


# ---------------------------------------------------------------- the results file
RESULT_KEYS = ["isin_dedup", "data_checks", "universe_rules", "dividend_streak", "lag_rule", "cost_model",
               "exit_method", "ltp"]


def on_file_failures(on):
    """The data-checks-on file's keys and cost_model."""
    f, keys = [], list(on)
    if keys[keys.index("isin_dedup"):] != RESULT_KEYS:
        f.append(f"the file ends {keys[keys.index('isin_dedup'):]}, want {RESULT_KEYS}")
    want = {"function": "costs.tiered_cost", "fx_per_usd": get_fx_per_usd(["SET"]), "turnover": "trades"}
    if on["cost_model"] != want or list(on["cost_model"]) != list(want):
        f.append(f"cost_model {on['cost_model']}, want {want}")
    return f + loose_rows(on)


def loose_rows(res):
    """Rows whose benchmark return carries more than 6 decimals: contentkit reads them at 6 and refuses more."""
    loose = [r["rebalance_date"] for r in res["period_data"]
             if r["spy_return"] is not None and round(r["spy_return"], 6) != r["spy_return"]]
    return [f"rows whose benchmark return carries more than 6 decimals: {loose}"] if loose else []


def results_failures(src):
    """run_single on the synthetic SET leg (test_data_checks.dg_source), ltp, --end-year 2025: the file ends with
    RESULT_KEYS in that order; cost_model is costs.tiered_cost at the leg's rate on the trades convention, and null
    on a no-costs run, which never walks a series; dividend_streak is the same under both and drop as under ltp; every
    row's benchmark return has 6 decimals, on an all-cash run too (the cash rows); the streak
    rules give every line the same yearly verdicts with
    the data checks on and off, since the splits load in every mode (A05.BK's 2019 rise explained by its split in
    both arms)."""
    built = []
    try:
        mod = load(src)

        class Kept(mod.StreakRecord):
            def build(self, con, ur):
                super().build(con, ur)
                built.append(self)

        mod.StreakRecord = Kept
        with tempfile.TemporaryDirectory() as tmp:
            on = tdc.run_topic(TOPIC, dg_leg(), "ltp", "on", tmp, mod=mod)[0]
            f = on_file_failures(on)
            if f:   # a wrong answer already: the other runs would add nothing
                return f
            for method in ("both", "drop"):
                if tdc.run_topic(TOPIC, dg_leg(), method, "on", tmp, mod=mod)[0]["dividend_streak"] != on["dividend_streak"]:
                    return [f"dividend_streak differs between exit methods ltp and {method}"]
            # every year to cash, as South Africa's leg is: too few screened, then too few buyable at entry
            for name, value in (("MIN_STOCKS", 10 ** 6), ("MIN_ENTRY_PRICE", 1e12)):
                cash_mod = load(src)
                setattr(cash_mod, name, value)
                cash = tdc.run_topic(TOPIC, dg_leg(), "ltp", "on", tmp, mod=cash_mod, tag=f".cash.{name}")[0]
                f = loose_rows(cash) + ([] if all(r["stocks_held"] == 0 for r in cash["period_data"]) else
                                        [f"the all-cash run ({name}) held stocks"])
                if f:
                    return f
            tdc.run_topic(TOPIC, dg_leg(), "ltp", "uncapped", tmp, mod=mod)
            mod.TradeWalk = wh.NoWalk
            try:
                free = tdc.run_topic(TOPIC, dg_leg(), "ltp", "on", tmp, mod=mod, use_costs=False, tag=".free")[0]
            except wh.WalkCalled:
                return ["a no-costs run walks a series"]
    except Exception as e:
        return [f"error: {type(e).__name__}: {e}"]
    if free["cost_model"] is not None:
        f.append(f"a no-costs run's cost_model {free['cost_model']}, want null")
    verdicts = [{s: x["years"] for s, x in b.lines.items()} for b in built]
    if len(verdicts) != 5 or any(v != verdicts[0] for v in verdicts):   # ltp, both, drop, uncapped, no costs
        f.append("the streak verdicts differ between the data checks on and off")
    if not built or built[0].lines.get("A05.BK", {}).get("explained") != [(2019, 2.0, "split")]:
        f.append(f"A05.BK's explained years {built[0].lines.get('A05.BK', {}).get('explained') if built else None}")
    return f


RESULTS_MUTANTS = {
    "the benchmark return left at full precision": ("return None if x is None else round(x, 6)", "return x"),
    "a cash row on too few screened left unrounded": (
        '"spy_return": _six(bench_return),\n                "stocks_held": 0,\n                "screened": len(portfolio),\n'
        '                "entry_buyable": None,',
        '"spy_return": bench_return,\n                "stocks_held": 0,\n                "screened": len(portfolio),\n'
        '                "entry_buyable": None,'),
    "a cash row on too few buyable left unrounded": (
        '"spy_return": _six(bench_return),\n                "stocks_held": 0,\n                "screened": len(portfolio),\n'
        '                "entry_buyable": buyable,',
        '"spy_return": bench_return,\n                "stocks_held": 0,\n                "screened": len(portfolio),\n'
        '                "entry_buyable": buyable,'),
    "the splits loaded only with the data checks on": (
        "    load_splits(client, con, sym_filter_sql, verbose=verbose)",
        "    load_splits(client, con, sym_filter_sql if checks else '1=0', verbose=verbose)"),
    "a no-costs run walks the series": ("TradeWalk.for_run(exit_method, use_costs)", "TradeWalk.for_run(exit_method, True)"),
    "cost_model written on a no-costs run": ('"turnover": "trades"} if use_costs else None,', '"turnover": "trades"},'),
    "dividend_streak depends on the exit method": ('        "dividend_streak": sb,',
                                                   '        "dividend_streak": {**sb, "exit_method": exit_method},'),
    "dividend_streak after lag_rule": (
        '        "dividend_streak": sb,           # the screen only: equal in drop, ltp and both\n'
        '        "lag_rule": lag.block(),         # the screen\'s FY reads: equal in drop, ltp and both\n',
        '        "lag_rule": lag.block(),         # the screen\'s FY reads: equal in drop, ltp and both\n'
        '        "dividend_streak": sb,           # the screen only: equal in drop, ltp and both\n'),
}


# ---------------------------------------------------------------- the live screen (screen.py)
SCREEN_PATH = os.path.join(ROOT, "dividend-growth", "screen.py")
with open(SCREEN_PATH) as fh:
    SCREEN_SRC = fh.read()
SCREEN_DAY = date(2001, 7, 1)   # every line's streak there: the rises of 1991 to 2000
NO_STREAK_DAY = date(2027, 1, 1)   # the leg's dividends end in 2025, so no streak ends the year before this


def clock(day):
    """A datetime whose now() is day at midnight in the zone asked: screen.py's clock in the test."""
    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(day.year, day.month, day.day, tzinfo=tz)
    return Clock


def dg_leg():
    """test_data_checks.dg_source(), built once: the fake client only reads it."""
    if "leg" not in _SHARED:
        _SHARED["leg"] = tdc.dg_source()
    return _SHARED["leg"]


def backtest_picks():
    """The real backtest's own fetch and screen on the synthetic SET leg on SCREEN_DAY, data checks on (once)."""
    if "picks" not in _SHARED:
        bt, floor = load(SRC), get_mktcap_threshold(["SET"])
        dc, ur = bt.DataChecks("on", bt.DATA_CHECKS), bt.UniverseRules(bt.UNIVERSE_RULES)
        with contextlib.redirect_stdout(io.StringIO()):
            con = bt.fetch_data_via_api(tdc.FakeClient(dg_leg()), ["SET"], [SCREEN_DAY], mktcap_min=floor, dc=dc, ur=ur)
        _SHARED["picks"] = bt.screen_stocks(con, SCREEN_DAY, floor, dc=dc, ur=ur)
    return _SHARED["picks"]


def screen_failures(src):
    """screen.py on the backtest's rules: on the synthetic SET leg on SCREEN_DAY its picks are the backtest's own
    fetch and screen with data checks on (INFL.BK out on check M, TWN-R.BK folded into TWN.BK), each line at a
    streak of 10, whatever its clock says (NO_STREAK_DAY). main(), its clock on SCREEN_DAY, prints them as CSV,
    ranked, and only them, with the fetch's progress on stderr. Neither reads the day the test runs."""
    err = io.StringIO()
    try:
        with wh.bound("backtest", load(SRC)):
            mod = wh.load(src, SCREEN_PATH)
        mod.datetime = clock(NO_STREAK_DAY)
        with contextlib.redirect_stdout(io.StringIO()):
            got = mod.screen(tdc.FakeClient(dg_leg()), ["SET"], SCREEN_DAY)
        want = backtest_picks()
        mod.datetime = clock(SCREEN_DAY)
        out = wh.screen_main(mod, tdc.FakeClient(dg_leg()), ["--exchange", "SET", "--csv"], err)
    except (Exception, SystemExit) as e:
        return [f"error: {type(e).__name__}: {e}"]
    f = []
    if got != want or not got or {s for s, _, _ in got} & {"INFL.BK", "TWN-R.BK"} or {n for _, _, n in got} != {10}:
        f.append(f"the screen's picks {got}, want the backtest's {want}, without INFL.BK or TWN-R.BK, at 10")
    rows = [f"{i},{s},{cap},{n}" for i, (s, cap, n) in enumerate(want, 1)]
    if out.splitlines() != ["rank,symbol,market_cap,streak", *rows]:
        f.append(f"main --csv printed {out.splitlines()[:3]}..., want the header and the backtest's {len(rows)} picks")
    if "Fetching dividend calendar" not in err.getvalue():
        f.append("main: the fetch's progress belongs on stderr")
    return f


SCREEN_MUTANTS = {
    "the screen with data checks off": ('DataChecks("on", DATA_CHECKS)', 'DataChecks("uncapped", DATA_CHECKS)'),
    "the screen with no floor": ("mktcap_min = get_mktcap_threshold(exchanges)\n", "mktcap_min = 0\n"),
    "the screen ignores its day": ("day = day or datetime.now(timezone.utc).date()",
                                   "day = datetime.now(timezone.utc).date()"),
    "main ignores --exchange": ('exchanges = [e.strip().upper() for e in args.exchange.split(",")]',
                                'exchanges = ["NYSE", "NASDAQ", "AMEX"]'),
    "main's progress on stdout": ("with contextlib.redirect_stdout(sys.stderr):", "if True:"),
    "main's progress thrown away": ("with contextlib.redirect_stdout(sys.stderr):",
                                    'with contextlib.redirect_stdout(open(os.devnull, "w")):'),
    "main --csv prints the top 10": ('enumerate(book, 1):\n            print(f"{i},{s},{cap},{streak}")',
                                     'enumerate(book[:10], 1):\n            print(f"{i},{s},{cap},{streak}")'),
}


RECORD_MUTANTS = {
    "flags read adjClose": ("SELECT symbol, close FROM prices_cache", "SELECT symbol, adjClose AS close FROM prices_cache"),
    "the flag's share not applied": ("AND d.adjDividend > ? * p.close", "AND d.adjDividend > ? * p.close * 100"),
    "every one-off entry recorded on every leg": ("entries = [list(e) for e in ONE_OFF_PAYMENTS if e[0] in self.lines]",
                                                  "entries = [list(e) for e in ONE_OFF_PAYMENTS]"),
    "a minor unit read as another currency": ("MINOR_UNITS.get(fy, fy) != MINOR_UNITS.get(cur, cur)", "fy != cur"),
    "a line the rules didn't move recorded": (
        "and (run != vendor or any(entry[k] for k in FLAG_KEYS))", "and True"),
    "a line with only a flag left out": ("any(entry[k] for k in FLAG_KEYS)", "False"),
    "flagged rows not counted": ('"flagged_rows": sum(len(x["flags"]) for x in lines)', '"flagged_rows": 0'),
    "a line with only a repair left out": ('FLAG_KEYS = ("explained", "repaired", "reverse", "flags")',
                                           'FLAG_KEYS = ("explained", "reverse", "flags")'),
    "a spike on a line under the minimum streak left out": ('if entry["spikes"] or (', "if ("),
    "a line with only an explained rise left out": ('FLAG_KEYS = ("explained", ', 'FLAG_KEYS = ('),
    "the split records not listed": (
        '"splits": sorted([s, *o] for s, x in self.lines.items() for o in x["rebased"] if o[2] != "applied"),',
        '"splits": [],'),
    "split outcomes not counted": ('"split_outcomes": dict(sorted(', '"split_outcomes": dict() and dict(sorted('),
    "applied records not counted": ('for o in x["rebased"]).items()))}',
                                    'for o in x["rebased"] if o[2] != "applied").items()))}'),
    "applied records listed": (' for o in x["rebased"] if o[2] != "applied"),', ' for o in x["rebased"]),'),
    "a line with no flagged row left untested": ("FROM p LEFT JOIN div_calendar d", "FROM p JOIN div_calendar d"),
    "a flagged row outside the window listed": ("for x in self.flagged.get(s, []) if read(x)]",
                                                "for x in self.flagged.get(s, [])]"),
    "the lookback clips not passed": ("clips = {s: ur.starts[s][0] for s in ur.clips}", "clips = {}"),
    "every line start clipped": ("for s in ur.clips}", "for s in ur.starts}"),
    "only the screen's last year tested for flags": ("int(str(d)[:4]) > self.read_to.get(s, 0)",
                                                     "int(str(d)[:4]) == max_year"),
    "each screen tests every year again": ("self.read_to.update((s, max_year) for s, *_ in rows)", "pass"),
    "the record window read from the shorter streak": ("lo = max_year - max(run, vendor)",
                                                       "lo = max_year - min(run, vendor)"),
    "the leg's repairs not listed": ('"repaired": sorted([s, *r] for s, x in self.lines.items() for r in x["repaired"])',
                                     '"repaired": []'),
    "repaired rows not counted": ('"repaired_rows": sum(len(x["repaired"]) for x in self.lines.values())',
                                  '"repaired_rows": 0'),
}


STREAK_MUTANTS = {
    "no rise tolerance": ("RISE_TOLERANCE = 1e-4 ", "RISE_TOLERANCE = 0.0 "),
    "SCL.TO's entry keeps nothing": ('("SCL.TO", "2009-05-19", 0.26, 0.07, "special",',
                                     '("SCL.TO", "2009-05-19", 0.26, 0.0, "special",'),
    "a name inside the one-off list": ('("MMM", "1996-07-16", 2.0067, 0.0, "spin-off",',
                                       '("MMM", "1996-07-16", 2.0067, 0.0, str("spin-off"),'),
    "a step anywhere within the ratio's log read as a split": ("return name if dist <= abs(lr) / 2 else None",
                                                                "return name if dist <= abs(lr) else None"),
    "the tolerance on adj only": ("raw_rose = raw[y] > raw[y - 1] * (1 + tol)", "raw_rose = raw[y] > raw[y - 1]"),
    "the vendor's verdict read with the tolerance": ("vendor = _rises(rows, by_year, 0.0, False)",
                                                     "vendor = _rises(rows, by_year, RISE_TOLERANCE, False)"),
    "no raw row repaired": ("fixed, repaired = _repair(clip)", "fixed, repaired = clip, []"),
    "a row repaired though its neighbours disagree": ("if abs(q0 / q1 - 1) <= REPAIR_SHARE and abs(q / q0", "if abs(q / q0"),
    "a row repaired when off one neighbour only": (" and abs(q / q1 - 1) > REPAIR_SHARE:", ":"),
    "a row repaired from the row before alone": ("out[i] = (d, a, a / ((q0 + q1) / 2))", "out[i] = (d, a, a / q0)"),
    "a repair's change named factor_only": ('("factor_only", _rises(clip, by_year, RISE_TOLERANCE, True)[0])',
                                            '("factor_only", _rises(fixed, by_year, RISE_TOLERANCE, True)[0])'),
    "exact duplicate rows counted twice": ("rows = sorted({(_day(d), float(a), float(x or 0.0)) for d, a, x in rows"
                                           " if a and a > 0})",
                                           "rows = sorted([(_day(d), float(a), float(x or 0.0)) for d, a, x in rows"
                                           " if a and a > 0])"),
    "a listed payment left in raw": ("out[i] = (d, a * kept / x, kept)", "out[i] = (d, a * kept / x, x)"),
    "a kept amount booked unadjusted": ("out[i] = (d, a * kept / x, kept)", "out[i] = (d, kept, kept)"),
    "a listed payment left whole": ("out[i] = (d, a * kept / x, kept)", "out[i] = (d, a, x)"),
    "an entry matched on its date alone": (" and abs(x - amount) <= ONE_OFF_TOLERANCE * amount", ""),
    "a stale entry not recorded": ("            stale.append(day)\n", "            pass\n"),
    "no factor-only rule": ("final, sums = _rises(fixed, by_year, RISE_TOLERANCE, True)",
                            "final, sums = _rises(fixed, by_year, RISE_TOLERANCE, False)"),
    "a split two years back explains a rise": ("return splits_by_year.get(y) or splits_by_year.get(y - 1) or []",
                                              "return splits_by_year.get(y) or splits_by_year.get(y - 1)"
                                              " or splits_by_year.get(y - 2) or []"),
    "years with no nonzero raw row read on raw": ("raw_read = rule2 and nraw[y] and nraw[y - 1]", "raw_read = rule2"),
    "only a plain split explains a rise": ("        if _is_split(r):\n            by_year",
                                           "        if _is_split(r) and max(n, m) <= ODD_TERM:\n            by_year"),
    "an odd ratio recorded as a plain split": ('"split" if max(n, m) <= ODD_TERM else "other"', '"split"'),
    "duplicate split records each applied": ("if out and abs(out[-1][1] - n / d) < 1e-9", "if False"),
    "a duplicate split kept on its earlier date": ("            out[-1] = (day, n / d, n, d)\n", "            pass\n"),
    "no floor on the ratio re-basing reads": ("REBASE_MIN_RATIO = 1.5 ", "REBASE_MIN_RATIO = 1.0 "),
    "applied and inverted swapped": ('{"down": "applied", "up": "applied_inverted"',
                                     '{"down": "applied_inverted", "up": "applied"'),
    "a missed inverted record divided by its own ratio": ('"up": ("missed_inverted", 1 / r)', '"up": ("missed_inverted", r)'),
    "each split's rows not stopped at its neighbours": ("lo, hi = max(day - w, lo or day - w), min(day + w, hi or day + w)",
                                                        "lo, hi = day - w, day + w"),
    "a split-day row's basis read the wrong way round": ('return "new" if abs(m + math.log(f)) < abs(m) else "old"',
                                                         'return "old" if abs(m + math.log(f)) < abs(m) else "new"'),
    "a line in another currency re-based": ('("cross_currency", None) if cross else', '("cross_currency", None) if False else'),
    "no clip": ("first_day is None or str(t[0]) >= first_day", "True"),
    "a spike needs ten times the other rows": ("SPIKE_RATIO = 3.0 ", "SPIKE_RATIO = 10.0 "),
    "a listed row flagged as a spike": ("for d, a in _spikes(rows) if str(d) not in listed]", "for d, a in _spikes(rows)]"),
    "the reverse case recorded where a split explains it": (
        '"reverse" if raw_read and raw_rose and not _explaining(splits_by_year, y) else "adj"',
        '"reverse" if raw_read and raw_rose else "adj"'),
}


def checks(src):
    """The streak checks first: the fetch-based screen runs only when they find no wrong answer."""
    f = streak_failures(src) + record_failures(src)
    return f if any(not x.startswith("error:") for x in f) else f + failures(src)


def main():
    # (what, the source, its check, its mutants): the results runs and the screen take their own mutants only
    groups = [("the screen and the streak rules", SRC, checks, {**MUTANTS, **STREAK_MUTANTS, **RECORD_MUTANTS}),
              ("the results file", SRC, results_failures, RESULTS_MUTANTS),
              ("the live screen", SCREEN_SRC, screen_failures, SCREEN_MUTANTS)]
    survived, errored = [], []
    for what, text, check, mutants in groups:
        base = check(text)
        if base:
            print(f"test_dividend_growth_selection: FAIL ({what})", base)
            sys.exit(1)
        for name, (old, new) in mutants.items():
            if text.count(old) != 1:
                print(f"test_dividend_growth_selection: FAIL (mutant anchor not unique: {name})")
                sys.exit(1)
            got = check(text.replace(old, new))
            if not got:
                survived.append(name)
            elif all(f.startswith("error:") for f in got):
                errored.append(name)
    if survived or errored:
        print("test_dividend_growth_selection: FAIL (mutants survived:", survived, "; caught only by an error:",
              errored, ")")
        sys.exit(1)
    print(f"test_dividend_growth_selection: PASS ({len(COMPANIES)} companies, {len(STREAK_CASES)} streak cases, "
          f"{len(REC_LINES)} recorded lines, the results file, the live screen; "
          f"{sum(len(g[3]) for g in groups)} mutants caught)")


if __name__ == "__main__":
    main()
