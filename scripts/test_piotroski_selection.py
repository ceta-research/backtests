#!/usr/bin/env python3
"""piotroski's screen_and_score compares the same two fiscal years across its statements, and a run with no valid
period writes its error file.

On a 90-day market in April 2020 the current-year window holds both FY2019 (readable 30 March 2020) and FY2018
(readable 31 March 2019). The income rows set the two years: a line missing its FY2019 balance sheet, its FY2019
cash flow or its FY2018 balance sheet is not scored, rather than scored against another year. Mutants that let a
statement pick its own year must fail.
"""
import contextlib
import io
import json
import os
import sys
import tempfile
from datetime import date, timedelta

import duckdb

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from data_utils import utc_epoch as ep   # noqa: E402
from test_data_checks import ROOT, check, load_topic, topic_from_text   # noqa: E402

R = date(2020, 4, 1)
LAG = timedelta(days=90)
YEARS = (2017, 2018, 2019)
# line: the years each statement has (income, balance, cash flow)
LINES = {
    "FULL": (YEARS, YEARS, YEARS),
    "NO_BAL_2019": (YEARS, (2017, 2018), YEARS),
    "NO_CF_2019": (YEARS, YEARS, (2017, 2018)),
    "NO_BAL_2018": (YEARS, (2017, 2019), YEARS),
}
TABLES = {
    "income_cache": ("netIncome DOUBLE, grossProfit DOUBLE, revenue DOUBLE", (1e8, 4e8, 1e9)),
    "balance_cache": ("totalAssets DOUBLE, totalCurrentAssets DOUBLE, totalCurrentLiabilities DOUBLE,"
                      " longTermDebt DOUBLE, totalStockholdersEquity DOUBLE", (2e9, 8e8, 4e8, 3e8, 1e9)),
    "cashflow_cache": ("operatingCashFlow DOUBLE", (2e8,)),
    "metrics_cache": ("marketCap DOUBLE", (1e10,)),
    "ratios_cache": ("priceToBookRatio DOUBLE", (1.0,)),
}


def db():
    """The leg: each line's statements for its years, filed on the period end and readable 90 days on."""
    con = duckdb.connect()
    for t, (cols, vals) in TABLES.items():
        con.execute(f"CREATE TABLE {t}(symbol VARCHAR, {cols}, filing_epoch BIGINT, period VARCHAR, avail_epoch BIGINT)")
    for s, (inc, bal, cf) in LINES.items():
        for t, years in zip(TABLES, (inc, bal, cf, YEARS, YEARS)):
            vals = TABLES[t][1]
            marks = ", ".join("?" * (len(vals) + 4))
            for y in years:
                end = date(y, 12, 31)
                con.execute(f"INSERT INTO {t} VALUES ({marks})",
                            [s, *[v * (1 + 0.1 * (y - 2017)) for v in vals], ep(end), "FY", ep(end + LAG)])
    return con


def scored(mod):
    return sorted(mod.screen_and_score(db(), R, 0))


CUT = "WHERE avail_epoch <= ? AND ABS(filing_epoch - y.{0}_epoch) < 180 * 86400"
BAL = "FROM balance_cache JOIN years y USING (symbol)\n            "
CF = "FROM cashflow_cache JOIN years y USING (symbol)\n            "
# Each lets a statement take any readable year up to the income row's, as the windows before the fix did.
MUTANTS = {
    "the current balance sheet picks its own year": (BAL + CUT.format("curr"),
                                                     BAL + "WHERE avail_epoch <= ? AND filing_epoch <= y.curr_epoch"),
    "the previous balance sheet picks its own year": (BAL + CUT.format("prev"),
                                                      BAL + "WHERE avail_epoch <= ? AND filing_epoch <= y.prev_epoch"),
    "the cash flow picks its own year": (CF + CUT.format("curr"),
                                         CF + "WHERE avail_epoch <= ? AND filing_epoch <= y.curr_epoch"),
}


GUARD = ("    if \"error\" in output:\n        print(f\"\\n{universe_name}: {output['error']}\")\n    else:\n"
         "        print_summary(output, benchmark_name=benchmark_name)\n")


COUNTS = {"exchanges": ("NYSE",), "rows": 7, "us_dated": 5, "unread": {"OTC": 3}}
ERROR_BLOCK = '"lag_rule": lag_rule, "error": "No valid periods"'


def fetch(cr, exchanges, dates, verbose=False, lag=None):
    """A fetch that sets the leg's lag counts as load() would, to COUNTS."""
    for k, v in COUNTS.items():
        setattr(lag, k, v)
    return duckdb.connect()


def empty_run(mod, out):
    """main's file and error, if any, for a US run whose backtest gives no period, through fakes of its client."""
    mod.CetaResearch = lambda **kw: None
    mod.fetch_data_via_api = fetch
    mod.run_backtest = lambda *a, **kw: []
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


def main():
    with tempfile.TemporaryDirectory() as tmp:
        mod = load_topic("piotroski")
        block = json.loads(json.dumps(mod.LagRule(mod.LAG_RULES, **COUNTS).block()))
        got, err = empty_run(mod, os.path.join(tmp, "out.json"))
        check(err is None and got and "error" in got and got.get("lag_rule") == block,
              f"a run with no valid period writes its error and its leg's lag_rule {block}, got {got} ({err})")
        with open(os.path.join(ROOT, "piotroski", "backtest.py")) as fh:
            src = fh.read()
        check(src.count(ERROR_BLOCK) == 1, "the error result is not once in piotroski/backtest.py")
        for i, new in enumerate(('"lag_rule": None, "error": "No valid periods"',
                                 '"lag_rule": LagRule(LAG_RULES).block(), "error": "No valid periods"')):
            got, _ = empty_run(topic_from_text(src.replace(ERROR_BLOCK, new), tmp, f"piotroski_block_{i}"),
                               os.path.join(tmp, f"block{i}.json"))
            check(got is None or got.get("lag_rule") != block, f"mutant missed: the error file's lag_rule as {new}")
        check(src.count(GUARD) == 1, "the error guard is not once in piotroski/backtest.py")
        _, err = empty_run(topic_from_text(src.replace(GUARD, "    print_summary(output, benchmark_name=benchmark_name)\n"),
                                           tmp, "piotroski_noguard"), os.path.join(tmp, "out2.json"))
        check(err is not None, "mutant missed: the error result printed as a summary")
    got = scored(load_topic("piotroski"))
    check(got == ["FULL"], f"only the line with every statement for FY2019 and FY2018 is scored, got {got}")
    with open(os.path.join(ROOT, "piotroski", "backtest.py")) as fh:
        src = fh.read()
    with tempfile.TemporaryDirectory() as tmp:
        for i, (label, (anchor, new)) in enumerate(MUTANTS.items()):
            check(src.count(anchor) == 1, f"mutant anchor {anchor!r} is not once in piotroski/backtest.py")
            got = scored(topic_from_text(src.replace(anchor, new), tmp, f"piotroski_years_{i}"))
            check(got != ["FULL"], f"mutant missed: {label}")
    print(f"test_piotroski_selection: PASS ({len(MUTANTS) + 3} mutants caught)")


if __name__ == "__main__":
    main()
