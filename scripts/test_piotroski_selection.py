#!/usr/bin/env python3
"""piotroski's screen_and_score compares the same two fiscal years across its statements, a run with fewer than
two valid periods writes its error file, and every run's file carries its leg's lag_rule block.

On a 90-day market in April 2020 the current-year window holds both FY2019 (readable 30 March 2020) and FY2018
(readable 31 March 2019). The income rows set the two years: a line missing its FY2019 balance sheet, its FY2019
cash flow or its FY2018 balance sheet is not scored, rather than scored against another year, and so is one whose
current balance sheet or cash flow is readable only after the rebalance. The year before
is the latest income row ending 300 to 430 days before the current one, never a second FY2019 row a day off. The year
before's balance sheet ends 300 to 430 days before the current year's, so one sheet never stands for both years; of two
current sheets as near the income row, with the same figures, the later one counts, whatever order they load in. Each
statement's year before is in the reportedCurrency of its own current row (NULL matches NULL): a nearer row in another
currency doesn't stop a farther one in the same currency from pairing, and of two current rows of one day the USD one is
read before the EUR one. The guard counts the lines with every current statement and no year before, by reason, the income
statement's first. Mutants of data_utils.fiscal_year_pair_sql that break any of these must fail. 52-week-low's
concentration sweep, which runs its topic's fetch itself, writes each of its sizes with the same lag_rule block beside it,
and the prior_year_guard block of its run.
"""
import contextlib
import io
import json
import os
import sys
import tempfile
from datetime import date, timedelta
from unittest import mock

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from data_utils import fiscal_year_pair_sql, utc_epoch as ep   # noqa: E402
from bulk_rows import insert_rows   # noqa: E402
from test_data_checks import ROOT, check, load_topic, topic_from_text   # noqa: E402
from test_low_debt_selection import REASONS   # noqa: E402
from window_mutants import SeenGuard   # noqa: E402

R = date(2020, 4, 1)
LAG = timedelta(days=90)
YEARS = (2017, 2018, 2019)
FY2019 = date(2019, 12, 31)


def before(*days):
    """Income's years: FY2017, FY2019 and rows ending these days before FY2019's end."""
    return (2017, 2019, *(FY2019 - timedelta(days=d) for d in days))


def years_in(ccy, *entries):
    """YEARS with the year before in ccy, and more entries."""
    return (2017, (2018, ccy), 2019, *entries)


NO_CCY = tuple((y, None) for y in YEARS)
# line: the years each statement has (income, balance, cash flow), or a row's period end where it isn't 31 December; a
# (year, currency) pair where the row isn't in USD, and a third item that multiplies its figures
LINES = {
    "FULL": (YEARS, YEARS, YEARS),
    "NO_BAL_2019": (YEARS, (2017, 2018), YEARS),
    "NO_CF_2019": (YEARS, YEARS, (2017, 2018)),
    "NO_BAL_2018": (YEARS, (2017, 2019), YEARS),
    # a current row five days after the income year, so readable on 4 April, after the rebalance
    "LATE_BAL": (YEARS, (2017, 2018, date(2020, 1, 5)), YEARS),
    "LATE_CF": (YEARS, YEARS, (2017, 2018, date(2020, 1, 5))),
    "NO_INC_2018": (before(), YEARS, YEARS),
    "TWO_INC_2019": (before(1), YEARS, YEARS),
    **{f"GAP_{d}": (before(d), YEARS, YEARS) for d in (299, 300, 430, 431)},
    "PAIR": (before(301, 429), YEARS, YEARS),   # two rows in the window: the later one is the year before
    **{f"SHEETS_{d}": (YEARS, before(d), YEARS) for d in (299, 300, 430, 431)},
    # income years 300 days apart: one sheet midway is within 180 days of both
    "ONE_SHEET": (before(300), (FY2019 - timedelta(days=150),), YEARS),
    # sheets 310 or 311 days apart, one of them over 180 days from its income year
    "NEW_SHEET_OFF": (before(430), (FY2019 - timedelta(days=190), FY2019 - timedelta(days=500)), YEARS),
    "OLD_SHEET_OFF": (before(300), (FY2019 - timedelta(days=170), FY2019 - timedelta(days=481)), YEARS),
    # current sheets a day each side of an income year 10 days before FY2019's end: 299 or 301 days after the older one
    **{f"TIED_{a}_FIRST": ((2017, FY2019 - timedelta(days=10), FY2019 - timedelta(days=310)),
                           tuple(FY2019 - timedelta(days=d) for d in (a, 20 - a, 310)), YEARS) for a in (9, 11)},
    # no year before, and no current sheet or cash flow either: not counted
    "NO_PAIR_NO_BAL": (before(), (2017, 2018), YEARS),
    "NO_PAIR_NO_CF": (before(), YEARS, (2017, 2018)),
    "INC_EUR": (years_in("EUR"), YEARS, YEARS),
    "BAL_EUR": (YEARS, years_in("EUR"), YEARS),
    "BOTH_EUR": (years_in("EUR"), years_in("EUR"), YEARS),
    "INC_NULL": (years_in(None), YEARS, YEARS),
    "BAL_NULL": (YEARS, years_in(None), YEARS),
    "NO_CCY": (NO_CCY, NO_CCY, YEARS),
    # each statement in a currency of its own
    "TWO_CCY": (YEARS, tuple((y, "EUR") for y in YEARS), YEARS),
    # the nearer row in EUR, a farther one in USD
    "INC_FARTHER": ((2017, 2019, (FY2019 - timedelta(days=301), "EUR"), FY2019 - timedelta(days=429)), YEARS, YEARS),
    "BAL_FARTHER": (YEARS, years_in("EUR", FY2019 - timedelta(days=400)), YEARS),
    # two current rows of one day, loaded in each order
    "INC_USD_FIRST": ((*YEARS, (2019, "EUR")), YEARS, YEARS),
    "INC_EUR_FIRST": (((2019, "EUR"), *YEARS), YEARS, YEARS),
    "BAL_USD_FIRST": (YEARS, (*YEARS, (2019, "EUR")), YEARS),
    "BAL_EUR_FIRST": (YEARS, ((2019, "EUR"), *YEARS), YEARS),
    # the larger of two current rows of one day is read, whatever its currency: here the EUR one
    "INC_EUR_LARGER": ((*YEARS, (2019, "EUR", 2)), YEARS, YEARS),
    "BAL_EUR_LARGER": (YEARS, (*YEARS, (2019, "EUR", 2)), YEARS),
    # a sheet or cash flow 179 or 180 days from its income year
    **{f"SHEET_{d}": (YEARS, (FY2019 - timedelta(days=d), FY2019 - timedelta(days=d + 365)), YEARS) for d in (179, 180)},
    **{f"CASH_{d}": (YEARS, YEARS, (FY2019 - timedelta(days=d),)) for d in (179, 180)},
    **{f"OLD_SHEET_{530 - d}": (before(d), (FY2019 - timedelta(days=100), FY2019 - timedelta(days=530)), YEARS)
       for d in (350, 351)},
    # the year before's sheet is the one nearest its income row, 35 days off, not the later one, 64 days off
    "NEAREST": (YEARS, (FY2019 - timedelta(days=400), FY2019 - timedelta(days=301), 2019), YEARS),
    # a sheet in another currency outside the window is no switch
    "BAL_EUR_OLD": (YEARS, ((2017, "EUR"), 2019), YEARS),
}
# the lines the guard counts: every current statement, and no year before in one of them
UNPAIRED = {**dict.fromkeys(("NO_INC_2018", "TWO_INC_2019", "GAP_299", "GAP_431"), "no_prior_in_window_income"),
            **dict.fromkeys(("NO_BAL_2018", "SHEETS_299", "SHEETS_431", "ONE_SHEET", "OLD_SHEET_OFF", "OLD_SHEET_180",
                             "BAL_EUR_OLD"),
                            "no_prior_in_window_balance"),
            **dict.fromkeys(("INC_EUR", "INC_NULL", "BOTH_EUR", "INC_EUR_LARGER"), "currency_switch_income"),
            **dict.fromkeys(("BAL_EUR", "BAL_NULL", "BAL_EUR_LARGER"), "currency_switch_balance")}
SCORED = (sorted(["FULL", "GAP_300", "GAP_430", "PAIR", "SHEETS_300", "SHEETS_430", "TIED_11_FIRST", "TIED_9_FIRST", "NO_CCY",
                  "TWO_CCY", "INC_FARTHER", "BAL_FARTHER", "INC_USD_FIRST", "INC_EUR_FIRST", "BAL_USD_FIRST", "BAL_EUR_FIRST",
                  "SHEET_179", "CASH_179", "OLD_SHEET_179", "NEAREST"]),
          [ep(FY2019 - timedelta(days=301)), ep(FY2019 - timedelta(days=400))], [])
TABLES = {
    "income_cache": ("netIncome DOUBLE, grossProfit DOUBLE, revenue DOUBLE, reportedCurrency VARCHAR", (1e8, 4e8, 1e9)),
    "balance_cache": ("totalAssets DOUBLE, totalCurrentAssets DOUBLE, totalCurrentLiabilities DOUBLE,"
                      " longTermDebt DOUBLE, totalStockholdersEquity DOUBLE, reportedCurrency VARCHAR", (2e9, 8e8, 4e8, 3e8, 1e9)),
    "cashflow_cache": ("operatingCashFlow DOUBLE", (2e8,)),
    "metrics_cache": ("marketCap DOUBLE", (1e10,)),
    "ratios_cache": ("priceToBookRatio DOUBLE", (1.0,)),
}


def db():
    """The leg: each line's statements for its years, filed on the period end and readable 90 days on."""
    con = duckdb.connect()
    for t, (cols, vals) in TABLES.items():
        con.execute(f"CREATE TABLE {t}(symbol VARCHAR, {cols}, filing_epoch BIGINT, period VARCHAR, avail_epoch BIGINT, public_epoch BIGINT)")
    rows = {t: [] for t in TABLES}
    for s, (inc, bal, cf) in LINES.items():
        for t, years in zip(TABLES, (inc, bal, cf, YEARS, YEARS)):
            cols, vals = TABLES[t]
            for entry in years:
                y, ccy, times = (*(entry if isinstance(entry, tuple) else (entry, "USD")), 1)[:3]
                end = date(y, 12, 31) if isinstance(y, int) else y
                rows[t].append((s, *[v * times * (1 + 0.1 * (end.year - 2017)) for v in vals], *([ccy] if "reportedCurrency" in cols else []),
                                ep(end), "FY", ep(end + LAG), ep(end + LAG)))
    for t, made in rows.items():
        insert_rows(con, t, made)
    return con


def scored(mod):
    """The lines scored, the period ends of PAIR's income row and NEAREST's sheet of the year before, and what is wrong
    with the guard's count."""
    con, guard = db(), SeenGuard(REASONS)
    prev = [con.execute(f"WITH {mod.fiscal_year_pair_sql(ep(R))} SELECT {sql}").fetchone()[0] for sql in (
        "max(prev_epoch) FROM years WHERE symbol = 'PAIR'", "max(filing_epoch) FROM bal_prev WHERE symbol = 'NEAREST' AND rn = 1")]
    return sorted(mod.screen_and_score(con, R, 0, guard=guard)), prev, guard.failures(UNPAIRED, R)


CUT = f"WHERE avail_epoch <= {ep(R)}" + " AND ABS(filing_epoch - y.{0}_epoch) < 180 * 86400"
NO_CUT = "WHERE ABS(filing_epoch - y.curr_epoch) < 180 * 86400"
BAL = "FROM balance_cache JOIN years y USING (symbol)\n            "
BAL_PREV = "WHERE rn = 1) b USING (symbol)\n            "
CF = "FROM cashflow_cache JOIN years y USING (symbol)\n            "
SHEETS = f"\n              AND filing_epoch BETWEEN b.bal_epoch - {430 * 86400} AND b.bal_epoch - {300 * 86400}"
SHEET_CCY = "WHERE reportedCurrency IS NOT DISTINCT FROM bal_ccy"
INC_CCY = "WHERE w.reportedCurrency IS NOT DISTINCT FROM w.curr_ccy"
INC_TIE = "revenue DESC NULLS LAST, reportedCurrency DESC NULLS LAST) AS rn"
TIE = ", filing_epoch DESC, reportedCurrency DESC NULLS LAST)"
# The first three let a statement take any year up to the income row's, as the windows before the fix did.
MUTANTS = {
    "the current balance sheet picks its own year": (BAL + CUT.format("curr"),
                                                     BAL + "WHERE filing_epoch <= y.curr_epoch"),
    "the previous balance sheet picks its own year": (BAL_PREV + CUT.format("prev"),
                                                      BAL_PREV + "WHERE filing_epoch <= y.prev_epoch"),
    "the cash flow picks its own year": (CF + CUT.format("curr"),
                                         CF + "WHERE filing_epoch <= y.curr_epoch"),
    "the current balance sheet read before it is public": (BAL + CUT.format("curr"), BAL + NO_CUT),
    "the cash flow read before it is public": (CF + CUT.format("curr"), CF + NO_CUT),
    **{f"the year-before window's {old} days at {new}": (f"cur.curr_epoch - {old * 86400}", f"cur.curr_epoch - {new * 86400}")
       for old, new in ((300, 1), (300, 301), (430, 429), (430, 800))},
    "the oldest row in the window taken as the year before": ("ORDER BY w.filing_epoch DESC", "ORDER BY w.filing_epoch ASC"),
    "one balance sheet for both years": (SHEETS, ""),
    "two current sheets as near, either one": (TIE, ")"),
    "two current sheets as near, the earlier one": (TIE, TIE.replace("filing_epoch DESC", "filing_epoch ASC")),
    **{f"the balance sheets' {old} days at {new}": (SHEETS, SHEETS.replace(str(old * 86400), str(new * 86400)))
       for old, new in ((300, 299), (300, 301), (430, 429), (430, 431))},
    **{f"{name} up to 180 days off": (text, text.replace("< 180", "<= 180")) for name, text in (
        ("the current sheet", BAL + CUT.format("curr")), ("the year before's sheet", BAL_PREV + CUT.format("prev")),
        ("the cash flow", CF + CUT.format("curr")))},
    "the latest sheet in the window taken, not the nearest": ("ORDER BY ABS(filing_epoch - prev_epoch), ",
                                                              "ORDER BY filing_epoch DESC, "),
    "an income year before in any currency": (INC_CCY, ""),
    "a sheet of the year before in any currency": (SHEET_CCY, ""),
    "an income row in no currency never paired": (INC_CCY, INC_CCY.replace("IS NOT DISTINCT FROM", "=")),
    "a sheet in no currency never paired": (SHEET_CCY, SHEET_CCY.replace("IS NOT DISTINCT FROM", "=")),
    "the current income row's currency tie-break flipped": (INC_TIE, INC_TIE.replace("Currency DESC", "Currency ASC")),
    "the current sheet's currency tie-break flipped": (TIE, TIE.replace("Currency DESC", "Currency ASC")),
    "the current sheet read for paired income rows alone": (BAL + CUT.format("curr"),
                                                            BAL + CUT.format("curr") + " AND y.prev_epoch IS NOT NULL"),
    "the income statement's reason dropped": ("WHEN y.prior_guard IS NOT NULL THEN y.prior_guard || '_income'",
                                              "WHEN FALSE THEN NULL"),
    "a sheet in another currency called no row": ("THEN 'currency_switch_balance'", "THEN 'no_prior_in_window_balance'"),
}


GUARD = ("    if \"error\" in output:\n        print(f\"\\n{universe_name}: {output['error']}\")\n    else:\n"
         "        print_summary(output, benchmark_name=benchmark_name)\n")


COUNTS = {"exchanges": ("NYSE",), "rows": 7, "us_dated": 5, "unread": {"OTC": 3}}
BLOCK = '{"prior_year_guard": guard.block(), "lag_rule": lag.block()}'
PERIODS = [{"year": y, "high_return": r + 0.02, "low_return": r - 0.02, "all_return": r, "spy_return": r + 0.01,
            "high_count": 20, "low_count": 20, "all_count": 60}
           for y, r in ((2000, -0.1), (2001, 0.05), (2002, 0.12), (2003, 0.2))]


def fetch(cr, exchanges, dates, verbose=False, lag=None):
    """A fetch that sets the leg's lag counts as load() would, to COUNTS."""
    for k, v in COUNTS.items():
        setattr(lag, k, v)
    return duckdb.connect()


def counted_run(periods):
    """A run_backtest that gives periods and counts one line without a year before."""
    def run(*_args, guard, **_kw):
        guard.record([("GAP", REASONS[0])], R)
        return list(periods)
    return run


def blocks_right(got, block):
    """Whether got holds its run's guard count, and the lag_rule block just after it."""
    keys = list(got or {})
    return (bool(got and got.get("prior_year_guard")) and keys[keys.index("prior_year_guard") + 1:][:1] == ["lag_rule"]
            and got["lag_rule"] == block and got["prior_year_guard"]["by_reason"] == {**dict.fromkeys(REASONS, 0), REASONS[0]: 1}
            and [p["rebalance_date"] for p in got["prior_year_guard"]["by_period"]] == [R.isoformat()])


def run_main(mod, out, periods=()):
    """main's file and error, if any, for a US run whose backtest gives these periods, through fakes of its client."""
    mod.CetaResearch = lambda **kw: None
    mod.fetch_data_via_api = fetch
    mod.run_backtest = counted_run(periods)
    argv, sys.argv = sys.argv, ["backtest.py", "--preset", "us", "--exit-method", "drop", "--output", out]
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            mod.main()
    except Exception as e:   # noqa: BLE001 (the mutant's KeyError)
        return None, e
    finally:
        sys.argv = argv
    with open(out) as fh:
        return json.load(fh), None


def concentration(src):
    """The summary 52-week-low/run_concentration.py's text src writes, through fakes of its client, fetch and run."""
    mod, out = load_topic("52-week-low"), io.StringIO()
    out.close = lambda: None
    mod.fetch_data_via_api = fetch
    mod.run_backtest = counted_run([{**p, "portfolio_return": p["all_return"], "stocks_held": 20} for p in PERIODS])
    path = os.path.join(ROOT, "52-week-low", "run_concentration.py")
    argv, sys.argv = sys.argv, [path, "--exit-method", "drop"]
    try:
        with contextlib.redirect_stdout(io.StringIO()), mock.patch.dict(sys.modules, backtest=mod), \
                mock.patch("cr_client.CetaResearch", lambda: None):
            exec(compile(src, path, "exec"), {"__name__": "__main__", "__file__": path, "open": lambda *a: out})
    finally:
        sys.argv = argv
    return json.loads(out.getvalue())


def main():
    with tempfile.TemporaryDirectory() as tmp:
        mod = load_topic("piotroski")
        block = json.loads(json.dumps(mod.LagRule(mod.LAG_RULES, **COUNTS).block()))
        for n in (0, 1):    # metrics need two periods
            got, err = run_main(mod, os.path.join(tmp, "out.json"), PERIODS[:n])
            check(err is None and got and "error" in got and blocks_right(got, block),
                  f"a run with {n} valid periods writes its error, its guard count and its leg's lag_rule {block}, got {got} ({err})")
        with open(os.path.join(ROOT, "piotroski", "backtest.py")) as fh:
            src = fh.read()
        check(src.count(BLOCK) == 1, "the two blocks are not once in piotroski/backtest.py")
        for i, new in enumerate((BLOCK.replace("lag.block()", "None"), BLOCK.replace("lag.", "LagRule(LAG_RULES)."),
                                 BLOCK.replace("guard.block()", "None"), '{"lag_rule": lag.block()}')):
            got, _ = run_main(topic_from_text(src.replace(BLOCK, new), tmp, f"piotroski_block_{i}"),
                               os.path.join(tmp, f"block{i}.json"))
            check(not blocks_right(got, block), f"mutant missed: the error file's blocks as {new}")
        got, err = run_main(mod, os.path.join(tmp, "full.json"), PERIODS)
        check(err is None and got and "portfolios" in got and blocks_right(got, block),
              f"a run with valid periods writes its results, its guard count and its leg's lag_rule {block}, got {got} ({err})")
        limit = "if n < 2:"
        check(src.count(limit) == 1, f"{limit} is not once in piotroski/backtest.py")
        for text, want in ((src, True), (src.replace(limit, "if n < 3:"), False)):
            got, err = run_main(topic_from_text(text, tmp, f"piotroski_two_{want}"), os.path.join(tmp, "rising.json"), PERIODS[2:])
            right = err is None and "portfolios" in got and blocks_right(got, block)
            check(right == want, f"a run of two periods whose benchmark never fell writes its results: {want} wanted, got {got} ({err})")
        src_empty = src.replace(f"    output.update({BLOCK})", f'    if "error" in output:\n        output.update({BLOCK})')
        got, err = run_main(topic_from_text(src_empty, tmp, "piotroski_block_empty"), os.path.join(tmp, "full2.json"), PERIODS)
        check(err is None and "lag_rule" not in got, f"mutant missed: the lag_rule block on an error file alone ({err})")
        check(src.count(GUARD) == 1, "the error guard is not once in piotroski/backtest.py")
        _, err = run_main(topic_from_text(src.replace(GUARD, "    print_summary(output, benchmark_name=benchmark_name)\n"),
                                           tmp, "piotroski_noguard"), os.path.join(tmp, "out2.json"))
        check(err is not None, "mutant missed: the error result printed as a summary")
    with open(os.path.join(ROOT, "52-week-low", "run_concentration.py")) as fh:
        src = fh.read()
    entry, count, dump = '"lag_rule": lag.block()', '"prior_year_guard": guard.block()', "json.dump(summary, "
    for text in (entry, count):
        check(src.count(text) == 1, f"{text} is not once in 52-week-low/run_concentration.py")
    check(src.count(dump) == 1, "the summary is not written once in 52-week-low/run_concentration.py")
    for text, want in ((src, True), (src.replace(entry, '"lag_rule": LagRule(bt.LAG_RULES).block()'), False),
                       (src.replace(count, '"prior_year_guard": None'), False),
                       (src.replace(dump, "json.dump({30: summary[30]}, "), False)):
        sizes = concentration(text)
        right = [n for n, s in sizes.items() if blocks_right(s, block)] == ["10", "15", "20", "30"]
        check(right == want, f"the concentration sweep writes its four sizes, each with its run's guard count and its leg's "
                             f"lag_rule: {want} wanted, got {sizes}")
    got = scored(load_topic("piotroski"))
    check(got == SCORED, f"only the lines with every statement for FY2019 and FY2018 are scored, PAIR's year before is the later "
          f"row and NEAREST's the nearer sheet: {SCORED}, got {got}")
    mod, pair = load_topic("piotroski"), fiscal_year_pair_sql(ep(R))
    for label, (anchor, new) in MUTANTS.items():
        check(pair.count(anchor) == 1, f"mutant anchor {anchor!r} is not once in data_utils.fiscal_year_pair_sql")
        mod.fiscal_year_pair_sql = lambda epoch, sql=pair.replace(anchor, new): sql
        check(scored(mod) != SCORED, f"mutant missed: {label}")
    print(f"test_piotroski_selection: PASS ({len(MUTANTS) + 10} mutants caught)")


if __name__ == "__main__":
    main()
