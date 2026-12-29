#!/usr/bin/env python3
"""Offline check of the year before in the eight live screens with their own SQL for it (no network).

fcf-growth's, industry-leader's, market-share's, working-capital's, garp's and small-cap's run_screen, and
earnings-consistency's main, which holds its query, run on a small in-memory warehouse
through a client that answers with DuckDB's rows. Each line passes every other filter, so its year before decides:
the latest row 300 to 430 days before its newest in the same reportedCurrency (NULL matches NULL), as
data_utils.prior_fy_sql pairs it. A line up from 800 to 1,000 is listed with its growth. One with no year before, a
skipped year, a row 299 or 431 days back or a year before in another currency is not, and neither is a flat or falling
one, or one under the cap floor. Of two rows in the window the later is read, of two on one day the larger, and a
second row of the newest year a day off is not the year before. Of two rows of the newest day, USD is read before EUR.
earnings-consistency needs three years before, each up on the one before it: its lines have two more years behind the
one above, each measured from the year after it, and STREAKS breaks them there. The output keeps its columns. Every
mutant of a screen must fail.

52-week-low's run_screen scores an F-Score on data_utils.fiscal_year_pair_sql(None)'s two years, on a warehouse of its
own (F_LINES): its lines sit 4% above their low and improve every year, so one with both years scores 8 or 9 and is
listed, nearest its low first. The income rows and the balance sheets each need their year before, in one currency, and
the sheets and the cash flow are those of the income rows' years. However old the newest year is, it is read.

Usage:
    python scripts/test_growth_screens.py
"""
import contextlib
import importlib.util
import io
import os
import sys
from datetime import date, timedelta
from unittest.mock import patch

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
from bulk_rows import insert_rows  # noqa: E402
from data_utils import utc_epoch as ep  # noqa: E402
from window_mutants import ANY_CURRENCY, EARLIEST, FLIP_TIE, FLIPPED, NULLS_APART, TIE, chain_edit, prior_edit  # noqa: E402

NEWEST = date(2025, 12, 31)
FLOOR = 1e9


def back(days):
    return NEWEST - timedelta(days=days)


def line(*prior, newest=1000.0, ccy="USD", cap=5e9):
    """A line's figure on its newest year, in ccy, and on earlier ones: (days before the newest, figure, currency)."""
    return {"rows": [(NEWEST, newest, ccy), *((back(d), v, c) for d, v, c in prior)], "cap": cap}


# symbol: (line, listed)
LINES = {
    "UP": (line((365, 800.0, "USD")), True),
    "AT_300": (line((300, 800.0, "USD")), True),
    "AT_430": (line((430, 800.0, "USD")), True),
    "NULLNULL": (line((365, 800.0, None), ccy=None), True),
    "TWO": (line((334, 800.0, "USD"), (396, 5000.0, "USD")), True),
    "OLDER": (line((334, 5000.0, "EUR"), (396, 800.0, "USD")), True),
    "SECOND": (line((1, 1000.0, "USD"), (365, 800.0, "USD")), True),
    "TIED": (line((365, 700.0, "USD"), (365, 800.0, "USD")), True),
    "TIED_TOO": (line((365, 800.0, "USD"), (365, 700.0, "USD")), True),
    "TWO_CCY": (line((0, 1000.0, "EUR"), (365, 800.0, "USD")), True),
    "TWO_CCY_TOO": (line((0, 1000.0, "USD"), (365, 800.0, "USD"), ccy="EUR"), True),
    # a newest year in the epoch's first weeks, which an unsigned epoch can't go 300 days back from
    "EARLY": ({"rows": [(date(1970, 1, 11), 1000.0, "USD")], "cap": 5e9}, False),
    "ALONE": (line(), False),
    "SKIPPED": (line((730, 800.0, "USD")), False),
    "AT_299": (line((299, 800.0, "USD")), False),
    "AT_431": (line((431, 800.0, "USD")), False),
    "SWITCH": (line((365, 800.0, "EUR")), False),
    "NULLUSD": (line((365, 800.0, None)), False),
    "FLAT": (line((365, 1000.0, "USD")), False),
    "FALLING": (line((365, 1200.0, "USD")), False),
    "SMALL": (line((365, 800.0, "USD"), cap=1e6), False),
}


def streak(spec):
    """The line with a year of 600 and one of 400 behind its row of 800, 365 days apart and in that row's currency."""
    back_years = [(d - timedelta(days=365 * k), v, c) for d, was, c in spec["rows"] if was == 800.0 for k, v in ((1, 600.0), (2, 400.0))]
    return {**spec, "rows": spec["rows"] + back_years}


def years(*older):
    """A line up from 800, with the older years given as line's are."""
    return line((365, 800.0, "USD"), *older)


# earnings-consistency's lines: LINES' with the years behind, and those whose older years decide
STREAKS = {**{s: (streak(spec), listed) for s, (spec, listed) in LINES.items()},
           "HOP2_300": (years((665, 600.0, "USD"), (1095, 400.0, "USD")), True),
           "HOP2_299": (years((664, 600.0, "USD"), (1030, 400.0, "USD")), False),
           "HOP2_431": (years((796, 600.0, "USD"), (1161, 400.0, "USD")), False),
           "HOP2_EUR": (years((730, 600.0, "EUR"), (1095, 400.0, "USD")), False),
           "HOP3_430": (years((730, 600.0, "USD"), (1160, 400.0, "USD")), True),
           "HOP3_431": (years((730, 600.0, "USD"), (1161, 400.0, "USD")), False),
           "HOP3_NULL": (years((730, 600.0, "USD"), (1095, 400.0, None)), False),
           "HOP3_GONE": (years((730, 600.0, "USD")), False),
           "FELL": (years((730, 900.0, "USD"), (1095, 400.0, "USD")), False),
           "FELL_FIRST": (years((730, 600.0, "USD"), (1095, 700.0, "USD")), False),
           "LOSS": (years((730, 600.0, "USD"), (1095, -400.0, "USD")), False)}
# market-share ranks against its sector's median: slow growers hold it at 2%
SLOW = {f"SLOW{i:02d}": line((365, 1000.0 / 1.02, "USD")) for i in range(25)}
COLUMNS = {
    "fcf-growth": ["symbol", "companyName", "exchange", "sector", "fcf_growth_pct", "ocf_growth_pct", "fcf_bn", "roe_pct",
                   "de_ratio", "mktcap_b"],
    "industry-leader": ["symbol", "companyName", "exchange", "industry", "revenue_b", "rev_growth_pct",
                        "industry_growth_pct", "mktcap_b", "filing_date", "rev_rank"],
    "market-share": ["symbol", "companyName", "exchange", "sector", "rev_growth_pct", "excess_growth_pct", "roe_pct",
                     "opm_pct", "mktcap_b"],
    "working-capital": ["symbol", "companyName", "exchange", "sector", "wc_to_revenue", "roe_pct", "opm_pct", "mktcap_b",
                        "revenue_b", "working_capital_b"],
    "garp": ["symbol", "companyName", "exchange", "sector", "peg_ratio", "pe_ratio", "roe_pct", "debt_to_equity",
             "rev_growth_pct", "mktcap_b"],
    "small-cap": ["symbol", "companyName", "exchange", "sector", "industry", "rev_growth_pct", "net_income_m", "mktcap_m",
                  "de_ratio"],
    "earnings-consistency": ["symbol", "companyName", "exchange", "roe_pct", "debt_to_equity", "market_cap_billions",
                             "ni_3yr_growth_pct", "ni_yr0_m", "ni_yr1_m", "ni_yr2_m", "ni_yr3_m"]}
# The topics that read the years before from data_utils.year_chain_sql
CHAINS = ("garp", "small-cap", "earnings-consistency")
# What each listed line shows in the columns that read its years. small-cap's profit is its figure less 900: a loss the year
# before.
SHOWN = {"fcf-growth": {"fcf_growth_pct": 25.0},
         **dict.fromkeys(("industry-leader", "market-share", "garp"), {"rev_growth_pct": 25.0}),
         "small-cap": {"rev_growth_pct": 25.0, "net_income_m": 100.0},
         "earnings-consistency": {"ni_3yr_growth_pct": 150.0, "ni_yr0_m": 1000.0, "ni_yr1_m": 800.0, "ni_yr2_m": 600.0,
                                  "ni_yr3_m": 400.0}}
FAIL = []


def check(cond, what):
    if not cond:
        FAIL.append(what)
    return cond


class Client:
    """Answers query() with the rows DuckDB gives, as dicts, and keeps the last ones and their columns."""

    def __init__(self, con):
        self.con, self.columns, self.rows = con, None, []

    def query(self, sql, **_kw):
        cur = self.con.execute(sql)
        self.columns = [c[0] for c in cur.description]
        self.rows = [dict(zip(self.columns, r)) for r in cur.fetchall()]
        return self.rows


def warehouse(lines, industry_each=False, costs=0.0):
    """The tables the screens read, the income statement's in millions: revenue, and net income costs below it. industry_each
    puts each line in an industry of its own."""
    con = duckdb.connect()
    fy = "symbol VARCHAR, period VARCHAR, date VARCHAR, dateEpoch UINTEGER, reportedCurrency VARCHAR"
    con.execute(f"CREATE TABLE income_statement({fy}, revenue DOUBLE, netIncome DOUBLE)")
    con.execute(f"CREATE TABLE key_metrics({fy}, marketCap DOUBLE)")
    con.execute(f"CREATE TABLE financial_ratios({fy}, debtToEquityRatio DOUBLE)")
    con.execute(f"CREATE TABLE cash_flow_statement({fy}, freeCashFlow DOUBLE, operatingCashFlow DOUBLE)")
    con.execute(f"CREATE TABLE balance_sheet({fy}, totalCurrentAssets DOUBLE, totalCurrentLiabilities DOUBLE)")
    con.execute("CREATE TABLE key_metrics_ttm(symbol VARCHAR, returnOnEquityTTM DOUBLE, marketCap DOUBLE)")
    con.execute("CREATE TABLE financial_ratios_ttm(symbol VARCHAR, debtToEquityRatioTTM DOUBLE,"
                " operatingProfitMarginTTM DOUBLE, priceToEarningsRatioTTM DOUBLE, priceToEarningsGrowthRatioTTM DOUBLE)")
    con.execute("CREATE TABLE profile(symbol VARCHAR, companyName VARCHAR, exchange VARCHAR, sector VARCHAR,"
                " industry VARCHAR, isFund BOOLEAN, isEtf BOOLEAN, isAdr BOOLEAN, isActivelyTrading BOOLEAN,"
                " currency VARCHAR, isin VARCHAR, cik VARCHAR, country VARCHAR, marketCap DOUBLE)")
    con.execute("CREATE TABLE stock_eod(symbol VARCHAR, date DATE, dateEpoch UINTEGER, adjClose DOUBLE, close DOUBLE,"
                " volume DOUBLE)")
    inc, cash, bal, prof, metrics, ratios, caps, debts = [], [], [], [], [], [], [], []
    for s, spec in lines.items():
        for d, v, ccy in spec["rows"]:
            key = (s, "FY", d.isoformat(), ep(d), ccy)
            inc.append((*key, v * 1e6, (v - costs) * 1e6))
            caps.append((*key, spec["cap"]))
            debts.append((*key, 0.2))
            cash.append((*key, v, v))
            bal.append((*key, 300.0, 200.0))
        prof.append((s, f"Company {s}", "NYSE", "Industrials", f"Industry {s}" if industry_each else "Machinery",
                     False, False, False, True, "USD", None, None, "US", spec["cap"]))
        # garp lists the lowest PEG first and earnings-consistency the highest ROE: the lines in their order here
        metrics.append((s, 0.3 - len(metrics) / 1000, spec["cap"]))
        ratios.append((s, 0.2, 0.3, 20.0, 1 + len(ratios) / 1000))
    for table, rows in (("income_statement", inc), ("cash_flow_statement", cash), ("balance_sheet", bal), ("profile", prof),
                        ("key_metrics_ttm", metrics), ("financial_ratios_ttm", ratios), ("key_metrics", caps),
                        ("financial_ratios", debts)):
        insert_rows(con, table, rows)
    con.execute("INSERT INTO stock_eod SELECT symbol, d, epoch(d), 20, 20, 1e6 FROM profile,"
                " (SELECT current_date - CAST(i AS INTEGER) AS d FROM range(0, 15) t(i))")
    con.execute("CREATE TABLE delisted_companies(symbol VARCHAR, delistedDate DATE)")
    return con


def load(topic, src):
    path = os.path.join(ROOT, topic, "screen.py")
    spec = importlib.util.spec_from_loader(f"growth_screen_{topic.replace('-', '_')}", loader=None)
    mod = importlib.util.module_from_spec(spec)
    mod.__file__ = path
    exec(compile(src, path, "exec"), mod.__dict__)
    return mod


def screened(topic, mod, client):
    """The rows the topic's screen lists on the client's warehouse, small-cap's under a ceiling every line is under."""
    if topic != "earnings-consistency":
        return mod.run_screen(client, ["NYSE"], FLOOR, *((1e10,) if topic == "small-cap" else ()))
    mod.CetaResearch = lambda **_kw: client
    with patch.object(sys, "argv", ["screen.py", "--exchange", "NYSE"]), contextlib.redirect_stdout(io.StringIO()):
        mod.main()
    return client.rows


def failures(topic, src):
    """What is wrong with the topic's screen from src. industry-leader lists an industry's leaders, so there each line
    has its own industry and an industry of one is enough."""
    mod, out = load(topic, src), []
    cases = STREAKS if topic == "earnings-consistency" else LINES
    lines, listed = {s: spec for s, (spec, _) in cases.items()}, {s for s, (_, want) in cases.items() if want}
    if topic == "market-share":
        lines.update(SLOW)
    if topic == "industry-leader":
        mod.MIN_INDUSTRY_SIZE = 1
    client = Client(warehouse(lines, industry_each=topic == "industry-leader", costs=900.0 if topic == "small-cap" else 0.0))
    rows = screened(topic, mod, client)
    got = {r["symbol"] for r in rows}
    if got != listed or len(rows) != len(got):
        out.append(f"{topic}: missing {sorted(listed - got)}, extra {sorted(got - listed)}, {len(rows)} rows")
    if client.columns != COLUMNS[topic]:
        out.append(f"{topic}: columns {client.columns}")
    if topic in ("garp", "earnings-consistency") and [r["symbol"] for r in rows] != [s for s in cases if s in got]:
        out.append(f"{topic}: order {[r['symbol'] for r in rows]}")
    want = SHOWN.get(topic, {})
    shown = {r["symbol"]: {c: r[c] for c in want} for r in rows if r["symbol"] in listed}
    if wrong := {s: figures for s, figures in shown.items() if figures != want}:
        out.append(f"{topic}: shows {wrong}, want {want}")
    return out


def f_line(inc=((0, "USD"), (365, "USD")), bal=None, cash=None, cap=5e9, newest=NEWEST):
    """A 52-week-low line: (days before newest, currency) of its income rows and of its sheets (the same when not
    given), and the days of its cash flow rows (the newest income row's)."""
    return {"inc": inc, "bal": inc if bal is None else bal, "cash": (min(d for d, _ in inc),) if cash is None else cash,
            "cap": cap, "newest": newest}


def both(days, ccy="USD", newest="USD"):
    return ((0, newest), (days, ccy))


# symbol: (line, listed)
F_LINES = {
    "UP": (f_line(), True),
    "AT_300": (f_line(both(300)), True),
    "AT_430": (f_line(both(430)), True),
    "NULLNULL": (f_line(both(365, None, None)), True),
    "OLD": (f_line(newest=back(900)), True),                                    # no age limit: a live screen's never had one
    "SECOND": (f_line(((0, "USD"), (1, "USD"), (365, "USD"))), True),           # a second row of the newest year
    "OLDER": (f_line(((0, "USD"), (334, "EUR"), (396, "USD"))), True),          # an older row, in the newest one's currency
    "NEWER_SHEET": (f_line(bal=((-365, "USD"), (0, "USD"), (365, "USD"))), True),    # a sheet of a year with no income row yet
    "NEWER_CASH": (f_line(cash=(-365, 0)), True),
    "TWO_CCY": (f_line(((0, "EUR"), (0, "USD"), (365, "USD"))), True),
    "TWO_CCY_TOO": (f_line(((0, "USD"), (0, "EUR"), (365, "USD"))), True),
    "EARLY": (f_line(((0, "USD"),), newest=date(1970, 1, 11)), False),
    "ALONE": (f_line(((0, "USD"),)), False),
    "SKIPPED": (f_line(both(730)), False),
    "AT_299": (f_line(both(299)), False),
    "AT_431": (f_line(both(431)), False),
    "INC_EUR": (f_line(both(365, "EUR"), both(365)), False),
    "BAL_EUR": (f_line(bal=both(365, "EUR")), False),
    "INC_SKIPPED": (f_line(both(730), both(365)), False),
    "BAL_SKIPPED": (f_line(bal=both(730)), False),
    "NO_SHEET": (f_line(bal=((365, "USD"), (730, "USD"))), False),              # no sheet for the newest income year
    "NO_CASH": (f_line(cash=(365,)), False),
    "SMALL": (f_line(cap=1e6), False),
}
F_COLUMNS = ["symbol", "companyName", "exchange", "sector", "industry", "piotroski_score", "current_price", "low_52w",
             "pct_above_low", "mktcap_b", "roe_ttm", "pe_ttm"]


def f_warehouse():
    """The tables 52-week-low's screen reads. A figure's worth grows with its period end; a decoy row, newer than its line's
    newest year or a day before it, loses money."""
    con = warehouse({s: {"rows": [], "cap": spec["cap"]} for s, (spec, _) in F_LINES.items()})
    fy = "symbol VARCHAR, period VARCHAR, date VARCHAR, dateEpoch UINTEGER, reportedCurrency VARCHAR"
    con.execute(f"CREATE OR REPLACE TABLE income_statement({fy}, netIncome DOUBLE, grossProfit DOUBLE, revenue DOUBLE)")
    con.execute(f"CREATE OR REPLACE TABLE balance_sheet({fy}, totalAssets DOUBLE, totalCurrentAssets DOUBLE,"
                " totalCurrentLiabilities DOUBLE, longTermDebt DOUBLE, totalStockholdersEquity DOUBLE)")
    con.execute(f"CREATE OR REPLACE TABLE cash_flow_statement({fy}, operatingCashFlow DOUBLE)")
    inc, bal, cash = [], [], []
    for s, (spec, _) in F_LINES.items():
        def key(days, ccy):
            d = spec["newest"] - timedelta(days=days)
            return s, "FY", d.isoformat(), ep(d), ccy
        for days, ccy in spec["inc"]:
            g = 2 - days / 1000
            inc.append((*key(days, ccy), *((-1.0, 1.0, 1.0) if days == 1 else (100 * g * g, 400 * g * g, 1000 * g))))
        for days, ccy in spec["bal"]:
            g = 2 - days / 1000
            bal.append((*key(days, ccy), 1000.0, 500 * g, 200.0, *((900.0, 1.0) if days < 0 else (100 / g, 600 * g))))
        cash += [(*key(days, "USD"), -500.0 if days < 0 else 900.0) for days in spec["cash"]]
    for table, rows in (("income_statement", inc), ("balance_sheet", bal), ("cash_flow_statement", cash)):
        insert_rows(con, table, rows)
    # the later in F_LINES, the nearer its low of 20: 52-week-low lists the nearest first
    con.execute("UPDATE stock_eod SET adjClose = 20 + 0.05 * (1 + (SELECT list_position(?, symbol))) WHERE date = current_date",
                [list(F_LINES)[::-1]])
    return con


def f_failures(topic, src):
    """What is wrong with 52-week-low's screen from src."""
    client = Client(f_warehouse())
    got = [r["symbol"] for r in load("52-week-low", src).run_screen(client, ["NYSE"], FLOOR)]
    want = [s for s, (_, listed) in F_LINES.items() if listed][::-1]
    out = [] if got == want else [f"52-week-low: missing {sorted({*want} - {*got})}, extra {sorted({*got} - {*want})}, order {got}"]
    return out + ([] if client.columns == F_COLUMNS else [f"52-week-low: columns {client.columns}"])


F_CALL = "fiscal_year_pair_sql(None)"
F_MUTANTS = {
    "an income year before in any currency": F_CALL + ANY_CURRENCY,
    "a sheet of the year before in any currency":
        F_CALL + '.replace("WHERE reportedCurrency IS NOT DISTINCT FROM bal_ccy", "")',
    "a year before up to 800 days back": F_CALL + f'.replace("{430 * 86400}", "{800 * 86400}")',
    "the latest sheet and cash flow, whatever the income year":
        F_CALL + '.replace("ABS(filing_epoch - y.curr_epoch) < 180 * 86400", "TRUE")'
                 '.replace("ORDER BY ABS(filing_epoch - y.curr_epoch)", "ORDER BY filing_epoch DESC")',
}

F_MUTANTS = {name: (F_CALL, new) for name, new in F_MUTANTS.items()}


PRIOR_CALL = "prior_fy_sql("
MUTANTS = {
    "a year before up to 431 days back": ("", {"max_days": 431}),
    "a year before under 430 days back": ("", {"max_days": 429}),
    "a year before 299 days back": ("", {"min_days": 299}),
    "a year before over 300 days back": ("", {"min_days": 301}),
    "the earliest row in the window": (EARLIEST, {}),
    "the currency ignored": (ANY_CURRENCY, {}),
    "a NULL currency never matched": (NULLS_APART, {}),
}
CHAIN_MUTANTS = {name: ("year_chain_sql(", chain_edit(edit, **days)) for name, (edit, days) in
                 {**MUTANTS, "the newest year's currency tie-break flipped": (FLIP_TIE, {})}.items()}
MUTANTS = {name: (PRIOR_CALL, prior_edit(edit, **days)) for name, (edit, days) in MUTANTS.items()}
MUTANTS["the newest year's currency tie-break flipped"] = (TIE, FLIPPED)
YEAR_MUTANTS = {"small-cap": {"the year before's profit": ("netIncome_0 AS netIncome", "netIncome_1 AS netIncome")},
                "earnings-consistency": {f"year {k + 1}'s profit shown for year {k}": (
                    f"ROUND(netIncome_{k} / 1e6, 1)", f"ROUND(netIncome_{k + 1} / 1e6, 1)") for k in range(3)}}


def main():
    for topic, wrong, mutants in (
            *((t, failures, {**(CHAIN_MUTANTS if t in CHAINS else MUTANTS), **YEAR_MUTANTS.get(t, {})}) for t in COLUMNS),
            ("52-week-low", f_failures, F_MUTANTS)):
        with open(os.path.join(ROOT, topic, "screen.py")) as fh:
            src = fh.read()
        for f in wrong(topic, src):
            check(False, f)
        for name, (old, new) in mutants.items():
            if not check(src.count(old) == 1, f"{topic}: screen.py doesn't hold {old} once"):
                continue
            try:
                caught = wrong(topic, src.replace(old, new))
            except Exception as e:   # a mutant must change the list, not raise
                check(False, f"{topic}: mutant {name} raises {type(e).__name__}: {e}")
                continue
            check(caught, f"{topic}: mutant survived: {name}")
    if FAIL:
        print("test_growth_screens: FAIL", *FAIL, sep="\n  ")
        sys.exit(1)
    print(f"test_growth_screens: PASS ({len(COLUMNS)} screens, {len(LINES)} lines, or {len(STREAKS)}, {len(MUTANTS)} mutants each; "
          f"52-week-low, {len(F_LINES)} lines, {len(F_MUTANTS)} mutants)")


if __name__ == "__main__":
    main()
