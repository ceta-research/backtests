#!/usr/bin/env python3
"""Offline check that low-debt compares each company's current FY row with ITS OWN prior year (no network).

screen_stocks takes the latest FY row readable on the rebalance date (avail_epoch, which a stand-in
for the lag rule sets 45 days after each period end here) and ending less than 595 days before it,
then pairs it with the same company's previous fiscal year: the latest row 300-430 days before
THAT row in the same reportedCurrency (NULL matches NULL), through data_utils.prior_fy_sql, for the
income statement and the balance sheet each. The prior row used to come from a window off the rebalance date (410-595 days back,
185 days wide), which no fiscal year ending between May 18 and Nov 13 can fall in at a July
rebalance, so June, September and October year-ends were never screened on any market. A company
that skipped a year has no prior row and stays out. The guard counts the lines that pass the D/E and
size tests with no prior row, by reason and statement, the income statement's first. Every mutant of the topic's source must trip
a check, by changing the book and not by raising.

Usage:
    python scripts/test_low_debt_selection.py [repo root]
"""
import calendar
import os
import sys
import types
from datetime import date, datetime, timedelta, timezone

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PATH = os.path.join(ROOT, "low-debt", "backtest.py")
with open(PATH) as fh:
    SRC = fh.read()
sys.path.insert(0, ROOT)
from lag_fixture import readable_after  # noqa: E402
from window_mutants import (ANY_CURRENCY, EARLIEST, NULLS_APART, PRIOR_WINDOW, SeenGuard, prior_call,  # noqa: E402
                            tie_flipped)

D = date(2020, 7, 1)
FLOOR = 1e9
CUTOFF = D - timedelta(days=45)         # 2020-05-17, readable on D
TOO_OLD = D - timedelta(days=595)       # 2018-11-14, exclusive
FY17, FY18, FY19 = date(2017, 12, 31), date(2018, 12, 31), date(2019, 12, 31)
STUB = date(2019, 6, 30)                # 184 days before FY19
IN_LAG = date(2020, 6, 15)


def ep(d):
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp())


def back(d, days):
    return d - timedelta(days=days)


def load(src):
    mod = types.ModuleType("low_debt_selection")
    mod.__file__ = PATH
    exec(compile(src, PATH, "exec"), mod.__dict__)
    return mod


# income (netIncome, grossProfit, revenue); balance (totalAssets, totalCurrentAssets,
# totalCurrentLiabilities, longTermDebt, totalStockholdersEquity). CURR against PRIOR scores F = 9.
PRIOR_I, CURR_I = (80, 300, 900), (100, 400, 1000)
PRIOR_B, CURR_B = (1000, 400, 200, 100, 500), (1050, 500, 200, 50, 600)
# rows BETTER than CURR: taken as the prior year, either one alone drops F to 6
DECOY_I, DECOY_B = (300, 900, 2000), (1000, 900, 200, 10, 900)
BAD_I, BAD_B = (-50, 100, 500), (2000, 100, 400, 1500, 100)
DILUTED_B = PRIOR_B[:4] + (700,)        # a prior year with more equity: CURR scores F = 8 against it
OCF = 150.0


def co(*days, inc=None, bal=None, de=None, ocf=None, mcaps=None, mcap=5e9, px=5.0, isin=None, skip=None, ccy=None,
       twice=None):
    """One FY row per day in every table: the last day gets the CURR values, earlier days PRIOR.

    inc/bal override a day's income/balance values (None drops that statement's row), de its D/E,
    ocf its operating cash flow and mcaps its market cap; skip maps a table to the days it has no row for.
    ccy maps "inc" or "bal" to {day: reportedCurrency} (USD otherwise), and twice to {day: the currency of a second
    row with the same figures}.
    """
    i = {d: (CURR_I if d == days[-1] else PRIOR_I) for d in days}
    b = {d: (CURR_B if d == days[-1] else PRIOR_B) for d in days}
    i.update(inc or {})
    b.update(bal or {})
    return {"days": days, "inc": i, "bal": b, "de": de or {}, "ocf": ocf or {}, "mcaps": mcaps or {}, "mcap": mcap,
            "px": px, "isin": isin, "skip": skip or {}, "ccy": ccy or {}, "twice": twice or {}}


def year(curr, gap=365, **kw):
    return co(back(curr, gap), curr, **kw)


AGED = ("income_cache", "balance_cache", "cashflow_cache", "ratios_cache")


def stale_in(table):
    """Current on FY19 in every table but `table`, whose latest row ends 595 days before the rebalance."""
    old = (back(TOO_OLD, 365), TOO_OLD)
    skip = {t: ({FY18, FY19} if t == table else set(old)) for t in AGED + ("metrics_cache",)}
    return co(*old, FY18, FY19, inc={TOO_OLD: CURR_I}, bal={TOO_OLD: CURR_B}, skip=skip)


TWO_BACK, ONE_BACK = date(2018, 11, 30), date(2019, 1, 31)     # 396 and 334 days before FY19


def currencies(kind, decoy):
    """One statement's currency cases, its current year on FY19. SWITCH: the year before in EUR (out). NULLUSD: in no
    currency (out). OLDER: the later of two rows in the window in EUR, so the earlier one is the prior year (in).
    TWICE: a second current row, in EUR and loaded first, with the same figures: the USD one is read (in)."""
    other = {"inc": "bal", "bal": "inc"}[kind]
    return {f"SWITCH_{kind.upper()}": year(FY19, ccy={kind: {FY18: "EUR"}}),
            f"NULLUSD_{kind.upper()}": year(FY19, ccy={kind: {FY18: None}}),
            f"OLDER_{kind.upper()}": co(TWO_BACK, ONE_BACK, FY19, **{kind: {ONE_BACK: decoy}, other: {TWO_BACK: None}},
                                        ccy={kind: {ONE_BACK: "EUR"}}),
            f"TWICE_{kind.upper()}": year(FY19, twice={kind: {FY19: "EUR"}})}


STALE_IN = {f"STALE_{t.split('_')[0].upper()}": stale_in(t) for t in AGED}
COMPANIES = {
    # fiscal calendars: the last five have year-ends in the old dead zone (May 18 - Nov 13)
    "DEC": year(FY19, mcap=6e9),
    "MAR": co(date(2019, 3, 31), date(2020, 3, 31), mcap=6e9),
    "WK53": co(date(2018, 12, 29), date(2020, 1, 4)),            # 53-week year, 371 days
    "JUN": year(date(2019, 6, 30), mcap=9e9),
    "SEP": year(date(2019, 9, 30), mcap=8e9),
    "OCT": year(date(2019, 10, 31), mcap=7e9),
    "MAY31": year(date(2019, 5, 31)),
    "NOV13": year(date(2019, 11, 13)),
    "WK52": co(date(2018, 9, 29), date(2019, 9, 28)),            # 52-week year, 364 days
    # a skipped year (in both statements, or in one): no prior row, out
    "GAP": co(FY17, FY19),
    "GAP_JUN": co(date(2017, 6, 30), date(2019, 6, 30)),
    "GAP_INC": co(FY17, FY18, FY19, inc={FY18: None}),
    "GAP_BAL": co(FY17, FY18, FY19, bal={FY18: None}),
    # an extra FY row 184 days before the current one (a stub period) is not the prior year: in
    "STUB_INC": co(FY18, STUB, FY19, inc={STUB: DECOY_I}, bal={STUB: None}),
    "STUB_BAL": co(FY18, STUB, FY19, bal={STUB: DECOY_B}, inc={STUB: None}),
    # two rows inside the window (396 and 334 days back): the later one is the prior year: in
    "TWO_INC": co(date(2018, 11, 30), date(2019, 1, 31), FY19,
                  inc={date(2018, 11, 30): DECOY_I}, bal={date(2018, 11, 30): None}),
    "TWO_BAL": co(date(2018, 11, 30), date(2019, 1, 31), FY19,
                  bal={date(2018, 11, 30): DECOY_B}, inc={date(2018, 11, 30): None}),
    # the gap bounds are inclusive
    "EDGE_MIN": year(FY19, gap=300),
    "EDGE_MAX": year(FY19, gap=430),
    "UNDER_MIN": year(FY19, gap=299),
    "OVER_MAX": year(FY19, gap=431),
    # current-row rule: public on the day is in, the day after is out, 595 days old is out, and a row in the lag
    # is ignored in every table
    "EDGE_LAG": year(CUTOFF),
    "EDGE_LATE": year(CUTOFF + timedelta(days=1)),
    "EDGE_FRESH": year(TOO_OLD + timedelta(days=1)),
    "EDGE_STALE": year(TOO_OLD),
    "STALE": year(date(2018, 10, 31)),
    # the age bound holds in each table on its own (out), and market cap has none (in)
    **STALE_IN,
    "STALE_METRICS": stale_in("metrics_cache"),
    "LAGGED": co(FY18, FY19, IN_LAG, inc={FY19: CURR_I, IN_LAG: BAD_I},
                 bal={FY18: DILUTED_B, FY19: CURR_B, IN_LAG: BAD_B}, de={IN_LAG: 0.9}, ocf={IN_LAG: -500.0},
                 mcaps={IN_LAG: 1e6}),
    # the tests themselves, unchanged: F-score, D/E on the latest row, size
    "WORSE": co(FY18, FY19, inc={FY18: CURR_I, FY19: PRIOR_I}, bal={FY18: CURR_B, FY19: PRIOR_B}),
    "LEVERED": year(FY19, de={FY19: 0.9}),
    "SMALL": year(FY19, mcap=1e6),
    # the reporting currency
    **currencies("inc", DECOY_I), **currencies("bal", DECOY_B),
    "SWITCH_BOTH": year(FY19, ccy={"inc": {FY18: "EUR"}, "bal": {FY18: "EUR"}}),
    "NULLNULL": year(FY19, ccy={"inc": {FY18: None, FY19: None}, "bal": {FY18: None, FY19: None}}),
    # no prior row, and a test that doesn't read it failed: out, and not counted by the guard
    "GAP_LEVERED": co(FY17, FY19, de={FY19: 0.9}),
    "GAP_NEGATIVE": co(FY17, FY19, de={FY19: -0.5}),
    "GAP_SMALL": co(FY17, FY19, mcap=1e6),
    # same ISIN: the line with an entry price is kept
    "TWIN_A": year(FY19, px=None, isin="US0000000001"),
    "TWIN_B": year(FY19, isin="US0000000001"),
}
# The lines the guard counts. EDGE_LATE's current row is the year before's, which has none before it.
UNPAIRED = {**dict.fromkeys(("GAP", "GAP_JUN", "GAP_INC", "UNDER_MIN", "OVER_MAX", "EDGE_LATE"),
                            "no_prior_in_window_income"), "GAP_BAL": "no_prior_in_window_balance",
            **dict.fromkeys(("SWITCH_INC", "NULLUSD_INC", "SWITCH_BOTH"), "currency_switch_income"),
            **dict.fromkeys(("SWITCH_BAL", "NULLUSD_BAL"), "currency_switch_balance")}
REASONS = [f"{why}_{kind}" for kind in ("income", "balance") for why in ("currency_switch", "no_prior_in_window")]
OUT = {*UNPAIRED, "EDGE_STALE", "STALE", *STALE_IN, "WORSE", "LEVERED", "SMALL", "GAP_LEVERED", "GAP_NEGATIVE", "GAP_SMALL", "TWIN_A"}
EXPECT = sorted(((s, c["mcap"]) for s, c in COMPANIES.items() if s not in OUT),
                key=lambda r: (-r[1], r[0]))            # marketCap DESC, symbol


def db(companies, epoch_type="UINTEGER"):
    """The caches screen_stocks reads, each row readable 45 days after its period end. The warehouse's dateEpoch
    is unsigned 32-bit."""
    con = duckdb.connect()
    e = f"filing_epoch {epoch_type}, period VARCHAR"
    con.execute("CREATE TABLE income_cache(symbol VARCHAR, netIncome DOUBLE, grossProfit DOUBLE, revenue DOUBLE,"
                f" reportedCurrency VARCHAR, {e})")
    con.execute("CREATE TABLE balance_cache(symbol VARCHAR, totalAssets DOUBLE, totalCurrentAssets DOUBLE,"
                " totalCurrentLiabilities DOUBLE, longTermDebt DOUBLE, totalStockholdersEquity DOUBLE,"
                f" reportedCurrency VARCHAR, {e})")
    con.execute(f"CREATE TABLE cashflow_cache(symbol VARCHAR, operatingCashFlow DOUBLE, {e})")
    con.execute(f"CREATE TABLE ratios_cache(symbol VARCHAR, debtToEquityRatio DOUBLE, {e})")
    con.execute(f"CREATE TABLE metrics_cache(symbol VARCHAR, marketCap DOUBLE, {e})")
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, volume DOUBLE)")
    con.execute("CREATE TABLE isin_map(symbol VARCHAR, isin VARCHAR, isActivelyTrading BOOLEAN, home_ccy BOOLEAN)")
    for s, c in companies.items():
        for d in c["days"]:
            paired = {f"{t}_cache": [[*c[k][d], ccy] for ccy in (*([c["twice"][k][d]] if d in c["twice"].get(k, {}) else []),
                                                                 c["ccy"].get(k, {}).get(d, "USD"))]
                      if c[k][d] else [] for t, k in (("income", "inc"), ("balance", "bal"))}
            rows = {**paired,
                    "cashflow_cache": [[c["ocf"].get(d, OCF)]],
                    "ratios_cache": [[c["de"].get(d, 0.2)]],
                    "metrics_cache": [[c["mcaps"].get(d, c["mcap"])]]}
            for table, vals in ((t, v) for t, vs in rows.items() for v in vs):
                if d not in c["skip"].get(table, ()):
                    marks = ", ".join("?" * (len(vals) + 2))
                    con.execute(f"INSERT INTO {table} VALUES ({marks}, 'FY')", [s, *vals, ep(d)])
        if c["px"]:
            con.execute("INSERT INTO prices_cache VALUES (?, ?, ?, 1e6)", [s, ep(D + timedelta(days=1)), c["px"]])
        con.execute("INSERT INTO isin_map VALUES (?, ?, TRUE, TRUE)", [s, c["isin"]])
    readable_after(con, ("income_cache", "balance_cache", "cashflow_cache", "ratios_cache", "metrics_cache"), 45)
    return con


# Sweep: one company per fiscal calendar (12 month-ends and the old window's four edge days),
# FY2009-FY2021 rows that improve every year, screened at every July rebalance 2012-2021.
SWEEP_YEARS = range(2012, 2022)
CALENDARS = {calendar.month_abbr[m].upper(): (m, calendar.monthrange(2021, m)[1]) for m in range(1, 13)}
CALENDARS.update({"MAY17": (5, 17), "MAY18": (5, 18), "NOV13": (11, 13), "NOV14": (11, 14)})


def improving(k):
    """(income, balance, operatingCashFlow) for year k: all nine F-score terms beat year k-1 and k-2."""
    ta = 1000.0 + 50 * k
    rev = ta * (0.90 + 0.02 * k)
    ni = ta * (0.08 + 0.005 * k)
    return ((ni, rev * (0.30 + 0.01 * k), rev),
            (ta, 400.0 + 40 * k, 200.0, ta * (0.10 - 0.005 * k), 500.0 + 20 * k), ni * 1.5)


def sweep_companies():
    out = {}
    for name, (m, dd) in CALENDARS.items():
        out[name] = {date(y, m, dd): improving(y - 2009) for y in range(2009, 2022)}
    # every second year missing: never two consecutive years on file
    out["GAPPY_DEC"] = {d: v for d, v in out["DEC"].items() if d.year % 2 == 0}
    out["GAPPY_JUN"] = {d: v for d, v in out["JUN"].items() if d.year % 2 == 0}
    return {s: {"days": tuple(rows), "inc": {d: v[0] for d, v in rows.items()},
                "bal": {d: v[1] for d, v in rows.items()}, "ocf": {d: v[2] for d, v in rows.items()},
                "de": {}, "mcaps": {}, "mcap": 5e9, "px": None, "isin": None, "skip": {}, "ccy": {}, "twice": {}}
            for s, rows in out.items()}


def dated(first, last):
    """The year before read from a window off the rebalance date, not the current row."""
    return f'.replace("{PRIOR_WINDOW}", "t.filing_epoch <= {ep(back(D, first))} AND t.filing_epoch > {ep(back(D, last))}")'


def sweep(mod):
    con, out = db(sweep_companies()), []
    for y in SWEEP_YEARS:
        got = {r[0] for r in mod.screen_stocks(con, date(y, 7, 1), FLOOR, offset_days=1)}
        if got != set(CALENDARS):
            out.append(f"{y}: missing {sorted(set(CALENDARS) - got)}, extra {sorted(got - set(CALENDARS))}")
    return out


def failures(src, epoch_types=("UINTEGER",)):
    try:
        mod = load(src)
        out = []
        for t in epoch_types:
            guard = SeenGuard(REASONS)
            got = [(r[0], r[1]) for r in mod.screen_stocks(db(COMPANIES, t), D, FLOOR, offset_days=1, guard=guard)]
            out += guard.failures(UNPAIRED, D)
            if got != EXPECT:
                names, want = [r[0] for r in got], [r[0] for r in EXPECT]
                out.append(f"book ({t}): missing {sorted(set(want) - set(names))},"
                           f" extra {sorted(set(names) - set(want))}" if set(names) != set(want)
                           else f"book ({t}): order {names} != {want}")
        return out + sweep(mod)
    except Exception as e:  # reported as an error: main() does not count it as a caught mutant
        return [f"error: {type(e).__name__}: {e}"]


DAY = "target_epoch = utc_epoch(target_date)"
CURR = "FROM {}\n            WHERE avail_epoch <= ?"


def cut(table):
    """The table's read cut on the period end."""
    return [(CURR.format(table), CURR.format(table).replace("avail_epoch", "filing_epoch"))]


def aged(table, term):
    """The table's age bound replaced by term."""
    return [(CURR.format(table) + " AND filing_epoch > ?", CURR.format(table) + term)]


PAIRED = ("income", "balance")
# name: [(old, new), ...]; every `old` must occur once in the source
MUTANTS = {
    # the old bug: the prior row taken from a window off the rebalance date
    **{f"old date window ({t})": prior_call(f"{t}_cache", dated(410, 595)) for t in PAIRED},
    **{f"date window, 5-year lookback ({t})": prior_call(f"{t}_cache", dated(410, 5 * 365)) for t in PAIRED},
    **{f"{label} ({t})": prior_call(f"{t}_cache", **days) for t in PAIRED for label, days in (
        ("no upper gap bound", {"max_days": 9999}), ("no lower gap bound", {"min_days": 1}),
        ("lower gap bound 301 days", {"min_days": 301}), ("upper gap bound 429 days", {"max_days": 429}),
        ("upper gap bound admits a skipped year", {"max_days": 800}))},
    **{f"{label} ({t})": prior_call(f"{t}_cache", edit) for t in PAIRED for label, edit in (
        ("earliest row in the window", EARLIEST), ("the currency ignored", ANY_CURRENCY),
        ("a NULL currency never matched", NULLS_APART))},
    **{f"the newest year's currency tie-break flipped ({t})": tie_flipped(f)
       for t, f in zip(PAIRED, ("INCOME_FIGURES", "BALANCE_FIGURES"))},
    "no maximum age for current rows": [("stale_cutoff_epoch = utc_epoch(target_date - timedelta(days=MAX_FY_AGE_DAYS))",
                                         "stale_cutoff_epoch = 0")],
    **{f"no maximum age ({t})": aged(t, " AND ? IS NOT NULL") for t in AGED},
    **{f"maximum age inclusive ({t})": aged(t, " AND filing_epoch >= ?") for t in AGED},
    "maximum age on market cap": [(CURR.format("metrics_cache"),
                                   CURR.format("metrics_cache") + f" AND filing_epoch > {ep(TOO_OLD)}")],
    "maximum age 594 days": [("MAX_FY_AGE_DAYS = 595", "MAX_FY_AGE_DAYS = 594")],
    "maximum age 596 days": [("MAX_FY_AGE_DAYS = 595", "MAX_FY_AGE_DAYS = 596")],
    "every read a day early": [(DAY, DAY + " - 86400")],
    "every read a day late": [(DAY, DAY + " + 86400")],
    "the income read cut on the period end": cut("income_cache"),
    "the balance read cut on the period end": cut("balance_cache"),
    "the cash-flow read cut on the period end": cut("cashflow_cache"),
    "the ratios read cut on the period end": cut("ratios_cache"),
    "the metrics read cut on the period end": cut("metrics_cache"),
    "same-ISIN dedup removed": [("FROM ({isin_dedup_sql(candidates, target_date, offset_days, MIN_ENTRY_PRICE)})",
                                 "FROM ({candidates})")],
    "no D/E ceiling": [("          AND debtToEquityRatio < ?\n", "          AND ? IS NOT NULL\n")],
    "a negative D/E let in": [("              AND debtToEquityRatio >= 0\n", "")],
    "no size floor": [("met.marketCap > ? * floor_fx(met.reportedCurrency, {target_epoch})", "? IS NOT NULL")],
    "no F-score floor": [("+ f7_no_dilution + f8_turnover + f9_margin) >= ?",
                          "+ f7_no_dilution + f8_turnover + f9_margin) >= 0 AND ? IS NOT NULL")],
}


def mutant_results(source, mutants, check, label):
    """(survived, raised): the mutants check catches nothing on, and those it catches only by raising."""
    survived, broken = [], []
    for name, edits in mutants.items():
        src = source
        for old, new in edits:
            if source.count(old) != 1:
                print(f"{label}: FAIL (mutant anchor not once in the source: {name})")
                sys.exit(1)
            src = src.replace(old, new)
        got = check(src)
        if not got:
            survived.append(name)
        elif any(f.startswith("error:") for f in got):
            broken.append((name, got))
    return survived, broken


def main():
    base = failures(SRC, epoch_types=("UINTEGER", "BIGINT"))
    if base:
        print("test_low_debt_selection: FAIL", base)
        sys.exit(1)
    survived, broken = mutant_results(SRC, MUTANTS, failures, "test_low_debt_selection")
    if survived or broken:
        print("test_low_debt_selection: FAIL (mutants survived:", survived, "; mutants that raised:", broken, ")")
        sys.exit(1)
    print(f"test_low_debt_selection: PASS ({len(COMPANIES)} companies, {len(CALENDARS)} fiscal calendars"
          f" x {len(SWEEP_YEARS)} rebalances, {len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
