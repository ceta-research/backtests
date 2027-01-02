#!/usr/bin/env python3
"""Offline check of which FY rows dividend-sustainability's screen reads under its lag rule (no network).

Each row's public and availability days are set by hand. The payout, D/E, FCF and ROE reads
take the latest row readable on the rebalance date. The Piotroski F-score's current year is the latest row made
public in the MAX_PUBLIC_AGE_DAYS to it, and its year before is the latest row ending 300 to 430 days before that one
in the same reportedCurrency (data_utils.prior_fy_sql), for income and balance alike. A line with no year before
still ranks on its other components, and the guard counts it by reason and statement, income first. Every company
scores 8 on the first four components, so its score shows its F-score component: 8 without one, 9 for an F of 5 or 6,
10 for 7 or more. Every mutant of the topic's source must trip a check, by changing the book or the guard's count and
not by raising.

Usage:
    python scripts/test_ds_selection.py [repo root]
"""
import os
import sys
import types
from datetime import date, datetime, timedelta, timezone

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PATH = os.path.join(ROOT, "dividend-sustainability", "backtest.py")
with open(PATH) as fh:
    SRC = fh.read()
sys.path.insert(0, ROOT)
from bulk_rows import insert_rows  # noqa: E402
from lag_fixture import unit_floor  # noqa: E402
from test_low_debt_selection import REASONS, mutant_results  # noqa: E402
from window_mutants import (ANY_CURRENCY, EARLIEST, NULLS_APART, PRIOR_WINDOW, SeenGuard, prior_call,  # noqa: E402
                            tie_flipped)

D = date(2020, 7, 1)
FLOOR = 1e9
NEXT = D + timedelta(days=1)


def ep(d):
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp())


def back(days):
    return D - timedelta(days=days)


def load(src):
    mod = types.ModuleType("ds_selection")
    mod.__file__ = PATH
    exec(compile(src, PATH, "exec"), mod.__dict__)
    return mod


# income (netIncome, grossProfit, revenue); balance (totalAssets, totalCurrentAssets, totalCurrentLiabilities,
# longTermDebt, totalStockholdersEquity). CURR against PRIOR scores F = 9, against MID 8 (no gross-margin gain).
PRIOR_I, MID_I, CURR_I = (80, 300, 900), (80, 360, 900), (100, 400, 1000)
PRIOR_B, CURR_B = (1000, 400, 200, 100, 500), (1050, 500, 200, 50, 600)
# rows BETTER than CURR: taken as the year before, either one alone drops F to 6
DECOY_I, DECOY_B = (300, 900, 2000), (1000, 900, 200, 10, 900)
BAD_I, BAD_B = (-50, 100, 500), (2000, 100, 400, 1500, 100)
# ratios (payout, D/E, yield), cash flow (FCF, dividends paid, OCF), metrics ROE (or ROE and cap): 2 points each
GOOD_FR, GOOD_CF, GOOD_ROE = (0.3, 0.2, 0.03), (300.0, -100.0, 150.0), 0.2
BAD_FR, BAD_CF, BAD_ROE = (0.9, 2.0, 0.03), (-10.0, -100.0, -500.0), 0.0
TABLES = ("inc", "bal", "fr", "cf", "roe")


def row(end, public, inc=CURR_I, bal=CURR_B, fr=GOOD_FR, cf=GOOD_CF, roe=GOOD_ROE, at=None, ccy="USD"):
    """One FY row per table at period end `end`, made public on `public`; at={table: day} makes one table's row
    public on another day, and a None value drops that table's row. ccy: the
    reportedCurrency of the income and balance rows."""
    vals = dict(zip(TABLES, (inc, bal, fr, cf, roe)))
    return [(t, end, (at or {}).get(t, public), (*v, ccy) if t in ("inc", "bal") else v)
            for t, v in vals.items() if v is not None]


def year(prev_inc=PRIOR_I, prev_bal=PRIOR_B, **kw):
    """The year before (ending 2018-12-31, public 2019-03-01) for a current row ending 2019-12-31."""
    return row(date(2018, 12, 31), date(2019, 3, 1), inc=prev_inc, bal=prev_bal) + row(date(2019, 12, 31), **kw)


def stub(table, decoy):
    """A row of table ending between the two years, public only the day after the rebalance."""
    other = {"inc": "bal", "bal": "inc"}[table]
    return (row(date(2019, 3, 31), date(2019, 5, 1), inc=PRIOR_I, bal=PRIOR_B)
            + row(date(2019, 12, 31), NEXT, **{table: decoy, other: None, "fr": None, "cf": None, "roe": None})
            + row(date(2020, 3, 31), date(2020, 5, 1)))


def twice(table):
    """DEC's two years and a second row of table for the current year, the same figures dated a day before it."""
    alone = {"inc": None, "bal": None, "fr": None, "cf": None, "roe": None, table: {"inc": CURR_I, "bal": CURR_B}[table]}
    return year(public=date(2020, 3, 1)) + row(date(2019, 12, 30), date(2020, 3, 1), **alone)


def before(table, days, older=False, ccy="USD", **kw):
    """DEC with table's year before ending `days` before the current one, in ccy; older=True puts one DEC would lose on
    429 back."""
    rows = year(**kw, public=date(2020, 3, 1), **{{"inc": "prev_inc", "bal": "prev_bal"}[table]: None})
    alone = {"inc": None, "bal": None, "fr": None, "cf": None, "roe": None}
    ends = [(days, {"inc": PRIOR_I, "bal": PRIOR_B})] + [(429, {"inc": DECOY_I, "bal": DECOY_B})] * older
    for gap, figures in ends:
        end = date(2019, 12, 31) - timedelta(days=gap)
        rows += row(end, end + timedelta(days=60), **{**alone, table: figures[table]}, ccy=ccy)
    return rows


def older_pair(table):
    """DEC with two rows of table in the window: the later, which DEC would lose on, in EUR."""
    end, alone = date(2019, 12, 31) - timedelta(days=334), dict.fromkeys(TABLES)
    decoy = {"inc": DECOY_I, "bal": DECOY_B}[table]
    return before(table, 396) + row(end, end + timedelta(days=60), **{**alone, table: decoy}, ccy="EUR")


def second(table):
    """DEC with a second current row of table, in EUR and loaded first, the same figures."""
    alone = {**dict.fromkeys(TABLES), table: {"inc": CURR_I, "bal": CURR_B}[table]}
    return row(date(2019, 12, 31), date(2020, 3, 1), **alone, ccy="EUR") + year(public=date(2020, 3, 1))


def aged(table, days):
    """The current row of table made public `days` before the rebalance, every other table's 120."""
    return (row(date(2017, 12, 31), date(2018, 3, 1), inc=PRIOR_I, bal=PRIOR_B)
            + row(date(2018, 12, 31), back(120), at={table: back(days)}))


def three(table, oldest, before, current):
    """Three years, each (period end, public day): the oldest a decoy in table, then the year before and the current
    one."""
    decoy = {"inc": {"inc": DECOY_I, "bal": PRIOR_B}, "bal": {"inc": PRIOR_I, "bal": DECOY_B}}[table]
    return row(*oldest, **decoy) + row(*before, inc=PRIOR_I, bal=PRIOR_B) + row(*current)


# symbol: (rows, score)
COMPANIES = {
    "DEC": (year(public=date(2020, 3, 1)), 10),
    # a March year filed in June both years: its year before was public 382 days back, inside the age bound
    **{f"MAR_LATE_{t.upper()}": (three(t, (date(2018, 3, 31), date(2018, 6, 15)), (date(2019, 3, 31), date(2019, 6, 15)),
                                       (date(2020, 3, 31), date(2020, 6, 15))), 10) for t in ("inc", "bal")},
    # a moved year-end: the year before ends 305 days before the current one, and 397 days before the rebalance
    **{f"MOVED_{t.upper()}": (three(t, (date(2018, 5, 31), date(2018, 8, 31)), (date(2019, 5, 31), date(2019, 8, 15)),
                                    (date(2020, 3, 31), date(2020, 5, 15))), 10) for t in ("inc", "bal")},
    # three balance years: the latest before the current one is the year before
    "THREE_BAL": (row(date(2017, 12, 31), date(2018, 3, 1), inc=PRIOR_I, bal=DECOY_B) + year(public=date(2020, 3, 1)),
                  10),
    # public on the day is read; public the day after is not, in any table
    "ON_DAY": (year(public=D), 10),
    "LATE": (year(prev_inc=MID_I, public=date(2020, 3, 1))
             + row(date(2020, 3, 31), NEXT, inc=BAD_I, bal=BAD_B, fr=BAD_FR, cf=BAD_CF, roe=BAD_ROE), 10),
    # the vendor's second row of the current year, a day off, is not the year before; the year before ends 300 to
    # 430 days before it, and is the later of two such rows
    **{f"TWICE_{t.upper()}": (twice(t), 10) for t in ("inc", "bal")},
    **{f"GAP_{days}_{t.upper()}": (before(t, days), score) for t in ("inc", "bal")
       for days, score in ((299, 8), (300, 10), (430, 10), (431, 8), (730, 8))},
    **{f"PAIR_{t.upper()}": (before(t, 301, older=True), 10) for t in ("inc", "bal")},
    # the reporting currency: another one doesn't pair, nor does none with USD; none pairs with none
    **{f"SWITCH_{t.upper()}": (before(t, 365, ccy="EUR"), 8) for t in ("inc", "bal")},
    **{f"NULLUSD_{t.upper()}": (before(t, 365, ccy=None), 8) for t in ("inc", "bal")},
    "NULLNULL": (row(date(2018, 12, 31), date(2019, 3, 1), inc=PRIOR_I, bal=PRIOR_B, ccy=None)
                 + row(date(2019, 12, 31), date(2020, 3, 1), ccy=None), 10),
    **{f"OLDER_{t.upper()}": (older_pair(t), 10) for t in ("inc", "bal")},
    **{f"SECOND_{t.upper()}": (second(t), 10) for t in ("inc", "bal")},
    # no year before and too few points: out of the book, and counted; failing a test on its own newest year: not counted
    "GAP_WEAK": (before("inc", 431, fr=(0.9, 2.0, 0.03)), None),
    "GAP_LOW_YIELD": (before("inc", 431, fr=(0.3, 0.2, 0.01)), None),
    "GAP_SMALL": (before("inc", 431, roe=(GOOD_ROE, 1e6)), None),
    "GAP_NO_PAYOUT": (before("inc", 431, fr=(0.0, 0.2, 0.03)), None),
    "GAP_NO_DIVIDENDS": (before("inc", 431, cf=(300.0, 0.0, 150.0)), None),
    "GAP_OLD_CASH": (before("inc", 431, at={"cf": back(400)}), 8),
    # a stub row ending between the two years but public after the day is not the year before
    "STUB_INC": (stub("inc", DECOY_I), 10),
    "STUB_BAL": (stub("bal", DECOY_B), 10),
    # each current-year read takes a row made public 399 days back, not 400 (then no F-score: 8)
    **{f"AGE_IN_{t.upper()}": (aged(t, 399), 10) for t in ("inc", "bal", "cf")},
    **{f"AGE_OUT_{t.upper()}": (aged(t, 400), 8) for t in ("inc", "bal", "cf")},
}
EXPECT = sorted(((s, 5e9, score) for s, (_, score) in COMPANIES.items() if score), key=lambda r: (-r[2], r[0]))
# The lines the guard counts: every F-score row of the current year there, and no year before.
UNPAIRED = {f"{name}_{t.upper()}": f"{why}_{kind}" for t, kind in (("inc", "income"), ("bal", "balance"))
            for name, why in (("GAP_299", "no_prior_in_window"), ("GAP_431", "no_prior_in_window"),
                              ("GAP_730", "no_prior_in_window"), ("SWITCH", "currency_switch"),
                              ("NULLUSD", "currency_switch"))}
UNPAIRED["GAP_WEAK"] = "no_prior_in_window_income"


def db(companies):
    """The caches screen_stocks reads, with publication and availability on the same day."""
    con = duckdb.connect()
    e = "filing_epoch UINTEGER, period VARCHAR, avail_epoch BIGINT, public_epoch BIGINT"
    con.execute(f"CREATE TABLE ratios_cache(symbol VARCHAR, dividendPayoutRatio DOUBLE, debtToEquityRatio DOUBLE,"
                f" dividendYield DOUBLE, {e})")
    con.execute(f"CREATE TABLE cashflow_cache(symbol VARCHAR, freeCashFlow DOUBLE, commonDividendsPaid DOUBLE,"
                f" operatingCashFlow DOUBLE, {e})")
    con.execute(f"CREATE TABLE metrics_cache(symbol VARCHAR, returnOnEquity DOUBLE, marketCap DOUBLE, {e})")
    con.execute("CREATE TABLE income_cache(symbol VARCHAR, netIncome DOUBLE, grossProfit DOUBLE, revenue DOUBLE,"
                f" reportedCurrency VARCHAR, {e})")
    con.execute("CREATE TABLE balance_cache(symbol VARCHAR, totalAssets DOUBLE, totalCurrentAssets DOUBLE,"
                f" totalCurrentLiabilities DOUBLE, longTermDebt DOUBLE, totalStockholdersEquity DOUBLE,"
                f" reportedCurrency VARCHAR, {e})")
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, volume DOUBLE)")
    con.execute("CREATE TABLE isin_map(symbol VARCHAR, isin VARCHAR, isActivelyTrading BOOLEAN, home_ccy BOOLEAN)")
    cache = {"inc": "income_cache", "bal": "balance_cache", "fr": "ratios_cache", "cf": "cashflow_cache",
             "roe": "metrics_cache"}
    filed = {t: [] for t in cache}
    for s, (rows, _) in companies.items():
        for t, end, public, v in rows:
            filed[t].append((s, *((v, 5e9) if isinstance(v, float) else v), ep(end), "FY", ep(public), ep(public)))
    for t, rows in filed.items():
        insert_rows(con, cache[t], rows)
    insert_rows(con, "prices_cache", [(s, ep(NEXT), 5.0, 1e6) for s in companies])
    insert_rows(con, "isin_map", [(s, None, True, True) for s in companies])
    unit_floor(con)
    return con


def failures(src):
    """The whole book against EXPECT, which holds more lines than the topic's cut, then the cut itself."""
    guard = SeenGuard(REASONS)
    try:
        mod, con = load(src), db(COMPANIES)
        cut, mod.MAX_STOCKS = mod.MAX_STOCKS, len(COMPANIES)
        got = [tuple(r) for r in mod.screen_stocks(con, D, FLOOR, offset_days=1, guard=guard)]
        mod.MAX_STOCKS = cut
        top = [tuple(r) for r in mod.screen_stocks(con, D, FLOOR, offset_days=1)]
    except Exception as e:  # reported as an error: main() does not count it as a caught mutant
        return [f"error: {type(e).__name__}: {e}"]
    seen = guard.failures(UNPAIRED, D) + ([] if len(got) > cut == len(top) and top == got[:cut] else [f"cut {len(top)}"])
    if got == EXPECT:
        return seen
    have, want = {r[0]: r for r in got}, {r[0]: r for r in EXPECT}
    diff = [f"{s}: {have.get(s)} != {want.get(s)}" for s in sorted(set(have) | set(want)) if have.get(s) != want.get(s)]
    return seen + diff or [f"order {[r[0] for r in got]} != {[r[0] for r in EXPECT]}"]


DAY = "target_epoch = utc_epoch(target_date)"
CURR = "FROM {} WHERE avail_epoch <= ? AND public_epoch > ?"


def cut(table, curr=False):
    """The table's read cut on the period end."""
    old = CURR.format(table) if curr else f"FROM {table} WHERE avail_epoch <= ?\n"
    return [(old, old.replace("avail_epoch <= ?", "filing_epoch <= ?", 1))]


def upto(cut):
    """The year before as the latest row up to an epoch, whatever the current one's."""
    return f'.replace("{PRIOR_WINDOW}", "{cut}")'


# name: [(old, new), ...]; every `old` must occur once in the source
MUTANTS = {
    "the ratios read cut on the period end": cut("ratios_cache"),
    "the cash-flow read cut on the period end": cut("cashflow_cache"),
    "the metrics read cut on the period end": cut("metrics_cache"),
    "the current cash-flow read cut on the period end": cut("cashflow_cache", True),
    "the current income read cut on the period end": cut("income_cache", True),
    "the current balance read cut on the period end": cut("balance_cache", True),
    "every read a day early": [(DAY, DAY + " - 86400")],
    "every read a day late": [(DAY, DAY + " + 86400")],
    **{f"the current {t} read without its age bound": [(CURR.format(f"{t}_cache"),
                                                        CURR.format(f"{t}_cache").replace("public_epoch > ?",
                                                                                          "? IS NOT NULL"))]
       for t in ("income", "balance", "cashflow")},
    "a 365-day age bound": [("MAX_PUBLIC_AGE_DAYS = 400", "MAX_PUBLIC_AGE_DAYS = 365")],
    "a 401-day age bound": [("MAX_PUBLIC_AGE_DAYS = 400", "MAX_PUBLIC_AGE_DAYS = 401")],
    **{f"the {t} year before {label}": prior_call(f"{t}_cache", edit) for t in ("income", "balance") for label, edit in (
        ("made public before the age bound", upto(f"t.avail_epoch <= {ep(back(400))}")),
        ("on the old period-end cut", upto(f"t.filing_epoch <= {ep(back(445))}")),
        ("as the current year itself", upto("t.filing_epoch <= cur.curr_epoch")),
        ("as the earliest row", EARLIEST), ("in any currency", ANY_CURRENCY), ("never in no currency", NULLS_APART))},
    **{f"the {t} year before {label}": prior_call(f"{t}_cache", **days) for t in ("income", "balance") for label, days in (
        ("a day or more back", {"min_days": 1}), ("over 300 days back", {"min_days": 301}),
        ("under 430 days back", {"max_days": 429}), ("up to 860 days back", {"max_days": 860}))},
    **{f"the current {t} year's currency tie-break flipped": tie_flipped(f)
       for t, f in (("income", "INCOME_FIGURES"), ("balance", "BALANCE_FIGURES"))},
    "the guard counting lines that fail the other tests": [
        ("FROM eligible e\n        JOIN inc_prev", "FROM (SELECT symbol FROM inc_curr WHERE rn = 1) e\n        JOIN inc_prev")],
    "the guard counting lines with no current cash flow": [
        ("        JOIN cf_curr cf ON e.symbol = cf.symbol AND cf.rn = 1\n", "")],
}


def main():
    base = failures(SRC)
    if base:
        print("test_ds_selection: FAIL", base)
        sys.exit(1)
    survived, broken = mutant_results(SRC, MUTANTS, failures, "test_ds_selection")
    if survived or broken:
        print("test_ds_selection: FAIL (mutants survived:", survived, "; mutants that raised:", broken, ")")
        sys.exit(1)
    print(f"test_ds_selection: PASS ({len(COMPANIES)} companies, {len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
