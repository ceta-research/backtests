#!/usr/bin/env python3
"""Offline check of twenty-three live screens that once stopped before printing a row (no network).

deleveraging, revenue-accel and low-debt: each screen.py compiles, and its SQL for NSE runs on a warehouse built
from the data-explorer schema's column types (SCHEMA), returning the one line in it that passes. With --preset
india, main() in its default mode sends that SQL once and prints that row as a table row. With --cloud it sends
the Code Execution API one program and prints what the run printed; the program compiles and, run against a
stand-in cr_client, sends the same SQL and prints the row.

high-yield-quality: screen.py runs its backtest's own fetch and screen on the day it runs, and reads no prices.
On a made-up NYSE warehouse on DAY its picks are NYSE_WANT: yield from 4% to 15% inclusive, ROE over 8%, FCF over
0, D/E from 0 to under 2.0, payout over 0 and under 80% and market cap over the floor, each table's latest
non-null FY row dated 45 days or more before the day; a quarterly row and a line on another exchange don't count.
On AMEX, 32 passing lines give the top 30 by yield, ties to the symbol whatever the insertion order (AMEX_WANT).
An exchange with no lines gives none. main() prints AMEX_WANT ranked, yields in percent and caps in billions, with
the fetch's progress on stderr; --global runs too.

Nine screens bound stock_eod's text date by CURRENT_DATE (DATED): quality-momentum, price-momentum,
relative-strength, value-momentum, volume-confirmed-momentum, oversold-quality, pairs-fundamentals, pairs-zscore and
pairs-multi-pair. With --preset us, main() sends SQL that runs on the typed warehouse, its last query returns the
rows DATED wants, and it prints the first of them. The pairs' figures come from pair_reference, built on the pairs
tests' own arithmetic, and their returns pair only within a sector. Each date cast taken out (CASTS per screen, and
deleveraging's) must fail on the binder's refusal; each widened window and the cross-sector join must change the
rows.

Ten screens named a column or table the warehouse doesn't hold (NAMED): 52-week-low, cyclical-timing,
etf-concentration, industry-leader, fcf-compounders, price-to-book, small-value, pead, pre-earnings and
graham-net-net. Each runs the same way with --preset us (pre-earnings with --category habitual_beater too), its
last query returns the rows NAMED wants, and it prints each of its token lines, a missing value as N/A.
cyclical-timing takes its backtest's rule: FY rows count once 45 days old, the prior year is the latest filed 410
days back and another filing, ROE and market cap come from FY key_metrics, the signal counts growth from -99% to
10x and the picks need growth over 0 and ROE of 5%. fcf-compounders reads the six latest FY filings: five
changes, four of them growth, every FCF over 0. Each fixed name put back (MOVED, one mutant a line) must fail on
the binder's refusal; each rule loosened must change the rows or the signal printed.

Seven of them list ordinary shares only, by data_utils' screen_ordinary_sql (universe rules sr-1): small-value,
price-to-book, industry-leader, graham-net-net, 52-week-low, pead and etf-concentration. Each one's warehouse also
holds six lines that pass its screen ahead of its picks and aren't ordinary shares (odd_kinds: a warrant, a
preferred, a SPAC unit, a SPAC right, a fund and CHKEL, a warrant only the hand list names): its rows stay as above,
and no line main() prints names one. industry-leader's Gold reaches three lines and 5% growth only with them;
small-value lists an ADR, which stays. pead with --global also lists PD7, a surprise whose line has no profile row.
Each place a screen applies the rule, taken out, must fail. run_screen_cloud uploads the screen and every repo-root
module it imports for the three screens whose --cloud runs it.

Each mutant of a screen, or of high-yield-quality's backtest.py, must fail a check by a wrong answer.

Usage:
    python scripts/test_screens.py [repo root]
"""
import contextlib
import functools
import io
import os
import re
import statistics
import sys
from datetime import date, datetime, timedelta, timezone

import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import test_data_checks as tdc  # noqa: E402  (FakeClient, EmptyBytesClient)
import test_52wh_selection as wh  # noqa: E402  (bound, load, screen_main)
import test_split_check as tsc  # noqa: E402  (fake_cr_client)
import pairs_math as pm  # noqa: E402  (the pairs tests' arithmetic)
from cli_utils import EXCHANGE_PRESETS, get_mktcap_threshold  # noqa: E402
from data_utils import utc_epoch  # noqa: E402

TODAY = datetime.now(timezone.utc).date()


def path(topic, name="screen.py"):
    return os.path.join(ROOT, topic, name)


def read(p):
    with open(p) as fh:
        return fh.read()


def compiles(src, p):
    """[] when src compiles, else the failure."""
    try:
        compile(src, p, "exec")
    except SyntaxError as e:
        return [f"{os.path.relpath(p, ROOT)} does not compile: {e}"]
    return []


def in_order(line, tokens):
    """Each token appears in line, each after the one before."""
    at = 0
    for t in tokens:
        at = line.find(t, at)
        if at < 0:
            return False
        at += len(t)
    return True


# ---------------------------------------------------------------- the three screens that needed a brace
class RowClient:
    """Stands in for CetaResearch in default mode: query returns the canned row and records the SQL."""

    def __init__(self, row):
        self.row, self.sqls = row, []

    def query(self, sql, **_kw):
        self.sqls.append(sql)
        return [dict(self.row)]


class CodeClient:
    """Stands in for CetaResearch under --cloud: records the program sent to execute_code."""
    STDOUT = "what the cloud run printed"

    def __init__(self):
        self.codes = []

    def execute_code(self, code, **_kw):
        self.codes.append(code)
        return {"stdout": self.STDOUT, "stderr": ""}


INDIA = EXCHANGE_PRESETS["india"]["exchanges"]   # not the default leg, and a floor of its own
# topic: (the row its SQL returns on screens_warehouse(), its table row's tokens in default mode, the --cloud
# program's row tokens)
BRACE = {
    "deleveraging": (
        {"symbol": "DLV", "companyName": "Deleverage Co", "exchange": "NSE", "sector": "Industrials",
         "de_current": 0.9, "de_prior": 1.2, "de_change_pct": -25.0, "roe_pct": 12.0, "market_cap_bn": 35.0,
         "fy_end": str(TODAY - timedelta(days=100))},
        ["DLV", "Deleverage Co", "-25.0%", "1.20→ 0.90", "12.0%", "35.00B"],
        ["DLV", "Deleverage Co", "-25.0%", "1.2→  0.9", "ROE= 12.0%", "MCap=   35.0B"]),
    "revenue-accel": (
        {"exchange": "NSE", "symbol": "RAC", "companyName": "Accel Co", "sector": "Technology", "growth_pct": 12.0,
         "prior_growth_pct": 8.0, "acceleration_ppt": 4.0, "roe_pct": 18.0, "de_ratio": 0.45, "mktcap_b": 25.0},
        ["RAC", "Accel Co", "Technology", "12.0%", "8.0%", "+4.0pp", "18.0%", "0.45", "25.00B"],
        ["RAC", "accel=+4.0pp", "growth=12.0%"]),
    "low-debt": (
        {"exchange": "NSE", "symbol": "LDQ", "companyName": "Low Debt Co", "sector": "Utilities", "de_ratio": 0.123,
         "roe_pct": 15.0, "opm_pct": 20.0, "interest_coverage": 12.5, "fcf_yield_pct": 4.0, "mktcap_b": 72.5},
        ["LDQ", "Low Debt Co", "Utilities", "0.123", "15.0%", "20.0%", "12.5", "72.50B"],
        ["LDQ", "D/E=0.123", "ROE=15.0%"]),
}
# The warehouse's types for each column the screens read (the data-explorer schema, 10 and 11 Dec 2026)
SCHEMA = {
    "financial_ratios": {"symbol": "VARCHAR", "debtToEquityRatio": "DOUBLE", "date": "VARCHAR", "period": "VARCHAR"},
    "income_statement": {"symbol": "VARCHAR", "revenue": "DOUBLE", "netIncome": "DOUBLE", "grossProfit": "DOUBLE",
                         "date": "VARCHAR", "dateEpoch": "INTEGER", "period": "VARCHAR"},
    "balance_sheet": {"symbol": "VARCHAR", "totalAssets": "DOUBLE", "totalCurrentAssets": "DOUBLE",
                      "totalCurrentLiabilities": "DOUBLE", "longTermDebt": "DOUBLE",
                      "totalStockholdersEquity": "DOUBLE", "dateEpoch": "INTEGER", "period": "VARCHAR"},
    "cash_flow_statement": {"symbol": "VARCHAR", "operatingCashFlow": "DOUBLE", "freeCashFlow": "DOUBLE",
                            "date": "VARCHAR", "dateEpoch": "INTEGER", "period": "VARCHAR"},
    "key_metrics_ttm": {"symbol": "VARCHAR", "returnOnEquityTTM": "DOUBLE", "marketCap": "DOUBLE",
                        "freeCashFlowYieldTTM": "DOUBLE", "returnOnAssetsTTM": "DOUBLE", "incomeQualityTTM": "DOUBLE",
                        "currentRatioTTM": "DOUBLE", "netDebtToEBITDATTM": "DOUBLE",
                        "returnOnInvestedCapitalTTM": "DOUBLE", "grahamNetNetTTM": "DOUBLE"},
    "financial_ratios_ttm": {"symbol": "VARCHAR", "debtToEquityRatioTTM": "DOUBLE",
                             "operatingProfitMarginTTM": "DOUBLE", "interestCoverageRatioTTM": "DOUBLE",
                             "grossProfitMarginTTM": "DOUBLE", "netProfitMarginTTM": "DOUBLE",
                             "priceToEarningsRatioTTM": "DOUBLE", "priceToBookRatioTTM": "DOUBLE",
                             "bookValuePerShareTTM": "DOUBLE", "freeCashFlowPerShareTTM": "DOUBLE"},
    "profile": {"symbol": "VARCHAR", "companyName": "VARCHAR", "exchange": "VARCHAR", "sector": "VARCHAR",
                "industry": "VARCHAR", "marketCap": "DOUBLE", "isActivelyTrading": "BOOLEAN", "isFund": "BOOLEAN",
                "isEtf": "BOOLEAN", "isAdr": "BOOLEAN", "isin": "VARCHAR"},
    "key_metrics": {"symbol": "VARCHAR", "marketCap": "DOUBLE", "returnOnEquity": "DOUBLE", "dateEpoch": "INTEGER",
                    "period": "VARCHAR"},
    "stock_eod": {"symbol": "VARCHAR", "date": "VARCHAR", "dateEpoch": "INTEGER", "adjClose": "DOUBLE",
                  "volume": "DOUBLE"},
    "etf_holder": {"symbol": "VARCHAR", "asset": "VARCHAR", "weightPercentage": "DOUBLE"},
    "earnings_surprises": {"symbol": "VARCHAR", "date": "VARCHAR", "epsActual": "DOUBLE", "epsEstimated": "DOUBLE"},
    "earnings_calendar": {"symbol": "VARCHAR", "date": "VARCHAR", "epsEstimated": "DOUBLE"},
}
# (table, row): one line for each screen on NSE today, each passing its own screen only
SCREEN_ROWS = [
    ("financial_ratios", {"symbol": "DLV", "debtToEquityRatio": 0.9, "date": BRACE["deleveraging"][0]["fy_end"],
                          "period": "FY"}),
    ("financial_ratios", {"symbol": "DLV", "debtToEquityRatio": 1.2, "date": str(TODAY - timedelta(days=465)),
                          "period": "FY"}),
    ("income_statement", {"symbol": "RAC", "revenue": 100.0, "dateEpoch": utc_epoch(TODAY - timedelta(days=800)),
                          "period": "FY"}),
    ("income_statement", {"symbol": "RAC", "revenue": 108.0, "dateEpoch": utc_epoch(TODAY - timedelta(days=435)),
                          "period": "FY"}),
    ("income_statement", {"symbol": "RAC", "revenue": 120.96, "dateEpoch": utc_epoch(TODAY - timedelta(days=70)),
                          "period": "FY"}),
    ("key_metrics_ttm", {"symbol": "DLV", "returnOnEquityTTM": 0.12, "marketCap": 35e9}),
    ("key_metrics_ttm", {"symbol": "RAC", "returnOnEquityTTM": 0.18, "marketCap": 25e9}),
    ("key_metrics_ttm", {"symbol": "LDQ", "returnOnEquityTTM": 0.15, "marketCap": 72.5e9, "freeCashFlowYieldTTM": 0.04}),
    ("financial_ratios_ttm", {"symbol": "RAC", "debtToEquityRatioTTM": 0.45}),
    ("financial_ratios_ttm", {"symbol": "LDQ", "debtToEquityRatioTTM": 0.123, "operatingProfitMarginTTM": 0.20,
                              "interestCoverageRatioTTM": 12.5}),
] + [("profile", {"symbol": r["symbol"], "companyName": r["companyName"], "exchange": "NSE", "sector": r["sector"],
                  "isActivelyTrading": True}) for r, _, _ in BRACE.values()]


def create(con, table):
    """table, empty, its columns typed as SCHEMA types them."""
    con.execute(f"CREATE TABLE {table}({', '.join(f'{c} {ty}' for c, ty in SCHEMA[table].items())})")


def typed_warehouse(rows):
    """SCHEMA's tables, empty but for rows [(table, row)], with CURRENT_DATE taken in UTC like TODAY."""
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    for t in SCHEMA:
        create(con, t)
    for t, row in rows:
        con.execute(f"INSERT INTO {t} ({', '.join(row)}) VALUES ({', '.join('?' * len(row))})", list(row.values()))
    return con


@functools.cache
def screens_warehouse():
    """SCHEMA's tables, empty but for SCREEN_ROWS."""
    return typed_warehouse(SCREEN_ROWS)


def shown(label, out, tokens):
    """[] when a line of out that names tokens[0] (a symbol or word) holds the tokens in order, else the failure.
    tokens may be a list of such lists, each checked."""
    f = []
    for want in (tokens if isinstance(tokens[0], list) else [tokens]):
        lines = [ln for ln in out.splitlines() if want[0] in ln.split()]
        if not any(in_order(ln, want) for ln in lines):
            f.append(f"{label} printed {lines!r}, want a line with {want} in order")
    return f


def sql_failed(topic, e):
    return [f"{topic}: its SQL fails on the warehouse: {str(e).splitlines()[0]}"]


def printed(label, sqls, out, tokens, want_sql):
    """label sent want_sql once and printed the tokens in order on the line that names their symbol."""
    f = [] if [s.strip() for s in sqls] == [want_sql] else [f"{label} sent {len(sqls)} queries, not want_sql once"]
    return f + shown(label, out, tokens)


def cloud_failures(topic, code, row, tokens, want_sql):
    """topic's --cloud program compiles and, run on a stand-in cr_client, sends want_sql once and prints row."""
    label = f"{topic}'s --cloud program"
    try:
        program = compile(code, label, "exec")
    except SyntaxError as e:
        return [f"{label} does not compile: {e}"]
    runner, out, saved = RowClient(row), io.StringIO(), list(sys.path)
    try:
        with tsc.fake_cr_client(runner), contextlib.redirect_stdout(out):
            exec(program, {"__name__": "__main__"})
    except Exception as e:
        return [f"error: {label}: {type(e).__name__}: {e}"]
    finally:
        sys.path[:] = saved          # two of the programs put '.' on sys.path
    return printed(label, runner.sqls, out.getvalue(), tokens, want_sql)


def brace_failures(topic, src):
    """topic's screen.py compiles; its SQL runs on the typed warehouse; default mode and --cloud each send it and
    print the row."""
    p = path(topic)
    bad = compiles(src, p)
    if bad:
        return bad
    row, local_tokens, cloud_tokens = BRACE[topic]
    client, sender = RowClient(row), CodeClient()
    try:
        mod = wh.load(src, p)
        want_sql = mod.build_screen_sql(INDIA, get_mktcap_threshold(INDIA)).strip()
        out = wh.screen_main(mod, client, ["--preset", "india"])
        with tsc.fake_cr_client(sender):
            cloud_out = wh.screen_main(mod, sender, ["--preset", "india", "--cloud"])
    except (Exception, SystemExit) as e:
        return [f"error: {topic}: {type(e).__name__}: {e}"]
    try:
        got = tdc.FakeClient(screens_warehouse()).query(want_sql)
    except (duckdb.Error, SystemExit) as e:      # FakeClient exits on a ';' in the SQL
        return sql_failed(topic, e)
    f = [] if got == [row] else [f"{topic}: its SQL on the typed warehouse returned {got}, want [{row}]"]
    f += printed(f"{topic} in default mode", client.sqls, out, local_tokens, want_sql)
    if CodeClient.STDOUT not in cloud_out:
        f.append(f"{topic}: --cloud didn't print the run's stdout")
    if len(sender.codes) != 1:
        return f + [f"{topic}: --cloud sent {len(sender.codes)} programs, want 1"]
    return f + cloud_failures(topic, sender.codes[0], row, cloud_tokens, want_sql)


def brace_mutants(fmt):
    """The mutants every brace screen takes; fmt is the repaired '...:.1f}}%' figure in its --cloud row."""
    return {"the lone brace back": (fmt, fmt.replace("}}%", "}%")),
            "the --cloud row's figure to 2 places": (fmt, fmt.replace(".1f}}", ".2f}}")),
            "the --cloud program sends other SQL": ("cr.query('''{sql}'''", "cr.query('''{sql[:-9]}'''"),
            "the --cloud run's stdout dropped": ('print(result.get("stdout", ""))', 'print("")')}


DATE_CAST = re.compile(r"CAST\(((?:\w+\.)?date) AS DATE\)")
BIND = "values of type VARCHAR and"   # DuckDB's refusal of a text date against a DATE or TIMESTAMP


def cast_mutants(text):
    """One mutant per line that casts the text date in a CURRENT_DATE bound: that line with the cast taken out,
    which must fail on the binder's refusal."""
    return {f"the cast taken out of {ln.strip()!r}": (ln, DATE_CAST.sub(r"\1", ln), BIND)
            for ln in text.splitlines(True) if DATE_CAST.search(ln) and "CURRENT_DATE" in ln}


BRACE_MUTANTS = {
    "deleveraging": {
        **brace_mutants("{{r['de_change_pct']:>7.1f}}%"),
        **cast_mutants(read(path("deleveraging"))),
        "the alias that hid CURRENT_DATE": ("date AS fy_end\n", "date AS fy_end, date AS current_date\n"),
        "the prior year read 18 months back": ("CURRENT_DATE - INTERVAL 12 MONTH", "CURRENT_DATE - INTERVAL 18 MONTH"),
    },
    "revenue-accel": {
        **brace_mutants("growth={{r.get('growth_pct',0):.1f}}%"),
        "deceleration picked": ("WHERE rc.growth_current > rc.growth_prior", "WHERE rc.growth_current < rc.growth_prior"),
    },
    "low-debt": {
        **brace_mutants("ROE={{r.get('roe_pct',0):.1f}}%"),
        "inactive lines picked": ("AND p.isActivelyTrading = true", "AND p.isActivelyTrading = false"),
    },
}


# ---------------------------------------------------------------- high-yield-quality
HYQ = "high-yield-quality"
HYQ_SRC, HYQ_BT_SRC = read(path(HYQ)), read(path(HYQ, "backtest.py"))
DAY = date(2024, 7, 1)
FLOOR = get_mktcap_threshold(["NYSE"])
OK = {"y": 0.06, "pay": 0.5, "de": 1.0, "cap": 5e9, "roe": 0.15, "fcf": 100.0}
# symbol: [(days before the day, the FY row's values that differ from OK)], one row in each table per entry
NYSE_LINES = {
    "Y04": [(180, {"y": 0.04})],
    "Y15": [(180, {"y": 0.15})],
    "Y0399": [(180, {"y": 0.0399})],
    "Y1501": [(180, {"y": 0.1501})],
    "ROE08": [(180, {"roe": 0.08})],
    "FCF0": [(180, {"fcf": 0.0})],
    "DE0": [(180, {"de": 0.0, "y": 0.065})],
    "DE2": [(180, {"de": 2.0})],
    "DENEG": [(180, {"de": -0.1})],
    "PAY0": [(180, {"pay": 0.0})],
    "PAY08": [(180, {"pay": 0.8})],
    "CAPF": [(180, {"cap": FLOOR})],
    "LATE": [(30, {"y": 0.30}), (400, {"y": 0.07})],    # its newest rows aren't readable yet; its older ones rank
    "NEW": [(30, {"y": 0.09})],                         # no row readable on the day
    "EDGE45": [(45, {"y": 0.08})],                      # dated 45 days before: readable
    "EDGE44": [(44, {"y": 0.085})],                     # 44 days before: not yet
    "NULLY": [(90, {"y": None}), (400, {"y": 0.075, "cap": 2e9})],   # yield from its older row, cap from its newer
}
QUARTERLY = "QTR"           # a passing NYSE line whose only financial_ratios row is a Q4
OTHER = "OTH"               # a passing NASDAQ line
AMEX_Y = [round(0.10 - 0.001 * i, 3) if i < 29 else 0.05 for i in range(32)]   # A29, A30 and A31 tie at 30th
AMEX_LINES = {f"A{i:02d}": [(180, {"y": y})] for i, y in enumerate(AMEX_Y)}
NYSE_WANT = [("Y15", 0.15, 5e9), ("EDGE45", 0.08, 5e9), ("NULLY", 0.075, 5e9), ("LATE", 0.07, 5e9),
             ("DE0", 0.065, 5e9), ("Y04", 0.04, 5e9)]
AMEX_WANT = [(f"A{i:02d}", y, 5e9) for i, y in enumerate(AMEX_Y[:30])]


@functools.cache
def warehouse(day):
    """profile, the three FY tables and one stock_eod bar a line, the rows dated back from day."""
    con = duckdb.connect()
    con.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR)")
    con.execute("CREATE TABLE financial_ratios(symbol VARCHAR, dividendYield DOUBLE, dividendPayoutRatio DOUBLE, "
                "debtToEquityRatio DOUBLE, dateEpoch INTEGER, period VARCHAR)")
    con.execute("CREATE TABLE key_metrics(symbol VARCHAR, marketCap DOUBLE, returnOnEquity DOUBLE, "
                "dateEpoch INTEGER, period VARCHAR)")
    con.execute("CREATE TABLE cash_flow_statement(symbol VARCHAR, freeCashFlow DOUBLE, dateEpoch INTEGER, "
                "period VARCHAR)")
    create(con, "stock_eod")
    # AMEX in reverse, so its tie at places 30 and 31 doesn't fall to insertion order
    lines = ([(s, "NYSE", r) for s, r in NYSE_LINES.items()]
             + [(s, "AMEX", r) for s, r in reversed(list(AMEX_LINES.items()))]
             + [(QUARTERLY, "NYSE", [(180, {"y": 0.12})]), (OTHER, "NASDAQ", [(180, {"y": 0.14})])])
    for s, ex, rows in lines:
        con.execute("INSERT INTO profile VALUES (?, ?)", [s, ex])
        for back, over in rows:
            v, e = {**OK, **over}, utc_epoch(day - timedelta(days=back))
            period = "Q4" if s == QUARTERLY else "FY"
            con.execute("INSERT INTO financial_ratios VALUES (?, ?, ?, ?, ?, ?)",
                        [s, v["y"], v["pay"], v["de"], e, period])
            con.execute("INSERT INTO key_metrics VALUES (?, ?, ?, ?, 'FY')", [s, v["cap"], v["roe"], e])
            con.execute("INSERT INTO cash_flow_statement VALUES (?, ?, ?, 'FY')", [s, v["fcf"], e])
        con.execute("INSERT INTO stock_eod VALUES (?, ?, ?, 100.0, 1e6)", [s, str(day), utc_epoch(day)])
    return con


RANKED = re.compile(r"\s*(\d+)\s+(\S+)\s+([\d.]+)%\s+([\d.]+)\s*$")


def ranked(out):
    """main()'s table rows: [(rank, symbol, yield %, cap in billions)] as printed."""
    return [m.groups() for m in map(RANKED.match, out.splitlines()) if m]


def hyq_failures(src, bt_src=HYQ_BT_SRC):
    """high-yield-quality's screen.py on its backtest (bt_src): its picks on DAY and main()'s table today."""
    p = path(HYQ)
    bad = compiles(src, p) + compiles(bt_src, path(HYQ, "backtest.py"))
    if bad:
        return bad
    clients, err = [], io.StringIO()

    def client(day):
        clients.append(tdc.EmptyBytesClient(warehouse(day)))
        return clients[-1]

    try:
        bt = wh.load(bt_src, path(HYQ, "backtest.py"))
        with wh.bound("backtest", bt):
            mod = wh.load(src, p)
        with contextlib.redirect_stdout(io.StringIO()):
            nyse = mod.screen(client(DAY), ["NYSE"], DAY)
            amex = mod.screen(client(DAY), ["AMEX"], DAY)
            none = mod.screen(client(DAY), ["XETRA"], DAY)
        out = wh.screen_main(mod, client(TODAY), ["--exchange", "AMEX"], err)
        world = wh.screen_main(mod, client(TODAY), ["--global"])
    except (Exception, SystemExit) as e:
        return [f"error: {HYQ}: {type(e).__name__}: {e}"]
    f = []
    if [tuple(r) for r in nyse] != NYSE_WANT:
        f.append(f"the NYSE picks on {DAY}: {nyse}, want {NYSE_WANT}")
    if [tuple(r) for r in amex] != AMEX_WANT:
        f.append(f"the AMEX picks on {DAY}: {amex}, want {AMEX_WANT}")
    if none != []:
        f.append(f"XETRA, with no lines, picked {none}")
    if any("stock_eod" in s for c in clients for s in c.sqls):
        f.append("the screen fetched prices, which screen_stocks never reads")
    want = [(str(i), s, f"{y * 100:.2f}", "5.00") for i, (s, y, _) in enumerate(AMEX_WANT, 1)]
    if ranked(out) != want:
        f.append(f"main --exchange AMEX printed {ranked(out)}, want {want}")
    if "Signal: yield 4% to 15%" not in out or "Fetching" in out or "Fetching financial ratios" not in err.getvalue():
        f.append("main: the signal belongs in the header, the fetch's progress on stderr, the picks on stdout")
    if [r[1] for r in ranked(world)[:2]] != ["Y15", OTHER] or len(ranked(world)) != 30:
        f.append(f"main --global printed {ranked(world)[:3]}..., want Y15 then {OTHER} and 30 rows")
    return f


HYQ_MUTANTS = {
    "the screen with no floor": ("mktcap_min = get_mktcap_threshold(exchanges)\n", "mktcap_min = 0\n"),
    "the screen ignores its day": ("day = day or datetime.now(timezone.utc).date()",
                                   "day = datetime.now(timezone.utc).date()"),
    "the screen fetches prices": ("verbose=verbose, prices=False)", "verbose=verbose)"),
    "main's progress on stdout": ("with contextlib.redirect_stdout(sys.stderr):", "if True:"),
    "main prints the top 10": ("enumerate(book, 1)", "enumerate(book[:10], 1)"),
    "main prints the yield as a fraction": ("{dy * 100:>7.2f}%", "{dy:>7.2f}%"),
    "a lone brace": ('f"{i:>4}  ', 'f"{i:>4}}  '),
}
HYQ_BT_MUTANTS = {
    "yield floor exclusive": ("AND r.dividendYield >= ?", "AND r.dividendYield > ?"),
    "yield cap exclusive": ("AND r.dividendYield <= ?", "AND r.dividendYield < ?"),
    "yield floor lower": ("DIVIDEND_YIELD_MIN = 0.04 ", "DIVIDEND_YIELD_MIN = 0.039 "),
    "yield cap higher": ("DIVIDEND_YIELD_MAX = 0.15 ", "DIVIDEND_YIELD_MAX = 0.16 "),
    "ROE at 8% passes": ("AND m.returnOnEquity > ?", "AND m.returnOnEquity >= ?"),
    "FCF of 0 passes": ("AND f.freeCashFlow > 0", "AND f.freeCashFlow >= 0"),
    "D/E of 0 fails": ("AND r.debtToEquityRatio >= 0", "AND r.debtToEquityRatio > 0"),
    "negative D/E passes": ("AND r.debtToEquityRatio >= 0\n", "\n"),
    "D/E of 2.0 passes": ("AND r.debtToEquityRatio < ?", "AND r.debtToEquityRatio <= ?"),
    "payout of 0 passes": ("AND r.dividendPayoutRatio > 0", "AND r.dividendPayoutRatio >= 0"),
    "payout of 80% passes": ("AND r.dividendPayoutRatio < ?", "AND r.dividendPayoutRatio <= ?"),
    "cap at the floor passes": ("AND m.marketCap > ?", "AND m.marketCap >= ?"),
    "no filing lag": ("timedelta(days=45)", "timedelta(days=0)"),
    "a row dated on the cutoff not read": ("FROM ratios_cache WHERE filing_epoch <= ?",
                                           "FROM ratios_cache WHERE filing_epoch < ?"),
    "quarterly ratios read": ("WHERE period = 'FY' AND dividendYield IS NOT NULL", "WHERE dividendYield IS NOT NULL"),
    "null yields read": ("WHERE period = 'FY' AND dividendYield IS NOT NULL", "WHERE period = 'FY'"),
    "every exchange's rows read": (
        'sym_filter_sql = f"symbol IN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({ex_filter}))"',
        'sym_filter_sql = "1=1"'),
    "prices fetched whatever the caller says": ("    if not prices:\n        return con\n", ""),
    "ties to the later symbol": ("ORDER BY r.dividendYield DESC, r.symbol\n",
                                 "ORDER BY r.dividendYield DESC, r.symbol DESC\n"),
    "top 31": ("MAX_STOCKS = 30\n", "MAX_STOCKS = 31\n"),
}


# ---------------------------------------------------------------- the screens that bound stock_eod's text date
class Near:
    """A float the SQL rounds to dp places: equal to any float within half its last place."""

    def __init__(self, x, dp):
        self.x, self.dp = x, dp

    def __eq__(self, other):
        return isinstance(other, float) and abs(other - self.x) <= 0.5 * 10 ** -self.dp + 1e-9

    def __repr__(self):
        return f"~{self.x:.{self.dp + 2}f}"


def day(back):
    return TODAY - timedelta(days=back)


def listed(sym, sector="Technology", ttm=None, ratios=None, bars=(), fy_cap=False, **profile):
    """sym's NYSE profile row (with any further profile columns), its TTM rows (market cap 5e9) when given, an FY
    market cap row when fy_cap, and its stock_eod bars [(days back, adjClose, volume)]."""
    rows = [("profile", {"symbol": sym, "companyName": f"{sym} Inc", "exchange": "NYSE", "sector": sector,
                         "isActivelyTrading": True, **profile})]
    if ttm is not None:
        rows.append(("key_metrics_ttm", {"symbol": sym, "marketCap": 5e9, **ttm}))
    if ratios is not None:
        rows.append(("financial_ratios_ttm", {"symbol": sym, **ratios}))
    if fy_cap:
        rows.append(("key_metrics", {"symbol": sym, "marketCap": 5e9, "dateEpoch": utc_epoch(day(200)),
                                     "period": "FY"}))
    return rows + [("stock_eod", {"symbol": sym, "date": str(day(back)), "dateEpoch": utc_epoch(day(back)),
                                  "adjClose": px, "volume": vol}) for back, px, vol in bars]


def closes(points):
    return [(back, px, 1e6) for back, px in points.items()]


QUALITY = {"ttm": {"returnOnEquityTTM": 0.20},
           "ratios": {"debtToEquityRatioTTM": 0.5, "grossProfitMarginTTM": 0.40}}
CAP = {"market_cap_billions": 5.0}
# RSI: from 100 on day 30, 14 one-point moves to day 2, 2 of them rises: RSI = 100 - 100 / (1 + 2/12) = 14.3
RSI_MOVES = [-1, -1, 1, -1, -1, -1, -1, 1, -1, -1, -1, -1, -1, -1]
RSI_PX = [100 + sum(RSI_MOVES[:i]) for i in range(15)]
OVERSOLD = {"returnOnAssetsTTM": 0.08, "returnOnEquityTTM": 0.18, "incomeQualityTTM": 1.5, "currentRatioTTM": 2.0,
            "netDebtToEBITDATTM": 1.0}


def pair_closes():
    """PA's and PB's closes {day: adjClose}: one a day from 360 to 112 days back, then every other day from 109 to
    1, so the 100- and 110-day windows hold 50 and 55 bars, none on their edge. PB's return cycles a 7-bar pattern,
    PA's adds a 5-bar one, and PA alone gains 3% on the last bar."""
    pa, pb, a, b = 40.0, 50.0, {}, {}
    for i, back in enumerate([*range(360, 111, -1), *range(109, 0, -2)]):
        if i:
            rb = 0.01 * [1.0, -0.6, 0.8, -1.1, 0.4, -0.3, 0.9][i % 7]
            pb *= 1 + rb
            pa *= 1 + rb + 0.003 * [1.0, -1.0, 0.5, -0.5, 0.0][i % 5] + (0.03 if back == 1 else 0)
        a[day(back)], b[day(back)] = pa, pb
    return a, b


PA, PB = pair_closes()


def pair_reference(log_days):
    """The pair's figures from the pairs tests' own arithmetic: the correlation of bar-to-bar returns over every
    bar, then, over the last log_days days, the OLS beta of the log closes, the spread's last value, its 40-bar
    mean, sample stddev and z-score, and the annualised deviation of its daily change (over 110 days, 54 changes:
    the whole window sits inside pairs-multi-pair's 60-bar frame, whose first bar has none)."""
    days = sorted(PA)
    rets = [[(s[d] - s[p]) / s[p] for p, d in zip(days, days[1:])] for s in (PA, PB)]
    first, last = day(log_days), day(1)
    beta = pm.ols_beta(PA, PB, first, last)
    la, lb = pm.common_logs(PA, PB, first, last)
    spread = [x - beta * y for x, y in zip(la, lb)][-40:]
    return {"corr": pm.pearson(*rets), "beta": beta, "spread": spread[-1], "mean": pm.mean(spread),
            "std": statistics.stdev(spread), "z": pm.zscore(spread), "vol": pm.spread_vol(PA, PB, first, last, beta)}


ZS, MP = pair_reference(100), pair_reference(110)
# PA and PB in Technology; PC in Energy on PB's closes, which a pair across sectors would rank first
PAIRS = sum((listed(s, sector=sector, bars=closes({(TODAY - d).days: px for d, px in px_by_day.items()}),
                    fy_cap=True)
             for s, sector, px_by_day in (("PA", "Technology", PA), ("PB", "Technology", PB),
                                          ("PC", "Energy", PB))), [])
# topic: (its lines, the rows its last query returns, the tokens main() prints on the first row's line)
DATED = {
    "quality-momentum": (
        listed("QMO", **QUALITY, bars=closes({365: 50.0, 5: 75.0}))
        + listed("QST", **QUALITY, bars=closes({365: 50.0, 20: 60.0})),
        [{"symbol": s, "companyName": f"{s} Inc", "exchange": "NYSE", "roe_pct": 20.0, "debt_to_equity": 0.5,
          "gross_margin_pct": 40.0, **CAP, "return_12m_pct": r} for s, r in (("QMO", 50.0), ("QST", None))],
        ["QMO", "QMO Inc", "NYSE", "20.0", "0.5", "40.0", "5.0", "50.0"]),
    "price-momentum": (
        listed("PMO", ttm={}, bars=closes({365: 50.0, 30: 80.0, 5: 84.0}))
        + listed("PST", ttm={}, bars=closes({365: 50.0, 30: 80.0, 20: 82.0})),
        [{"symbol": "PMO", "companyName": "PMO Inc", "exchange": "NYSE", **CAP, "return_12m_1m_pct": 60.0,
          "return_1m_pct": 5.0}],
        ["PMO", "PMO Inc", "NYSE", "5.0", "60.0", "5.0"]),
    "relative-strength": (
        sum((listed(f"R{k}", ttm={}, bars=closes({365: 100.0, 30: 100.0 + 10 * k, 5: (100.0 + 10 * k) * 1.05}))
             for k in range(1, 6)), [])
        + listed("RX", sector="Energy", ttm={}, bars=closes({365: 100.0, 30: 150.0, 5: 157.5}))
        + listed("RST", ttm={}, bars=closes({365: 100.0, 30: 160.0, 20: 161.0})),
        [{"symbol": f"R{k}", "companyName": f"R{k} Inc", "exchange": "NYSE", "sector": "Technology", **CAP,
          "raw_mom_12m_1m_pct": 10.0 * k, "sector_avg_pct": 30.0, "relative_strength_pct": 10.0 * k - 30.0,
          "return_1m_pct": 5.0, "sector_count": 5} for k in range(5, 0, -1)],
        ["R5", "R5 Inc", "Technology", "5.0", "50.0", "30.0", "20.0", "5.0"]),
    "value-momentum": (
        sum((listed(s, ttm={"returnOnEquityTTM": 0.15},
                    ratios={"priceToEarningsRatioTTM": pe, "debtToEquityRatioTTM": 0.5},
                    bars=closes(px)) for s, pe, px in (
            ("VA", 8.0, {365: 100.0, 5: 120.0}), ("VB", 12.0, {365: 100.0, 5: 150.0}),
            ("VC", 16.0, {365: 100.0, 5: 135.0}), ("VST", 10.0, {365: 100.0, 20: 110.0}))), []),
        [{"symbol": s, "companyName": f"{s} Inc", "exchange": "NYSE", "pe_ratio": pe, "roe_pct": 15.0,
          "debt_to_equity": 0.5, **CAP, "return_12m_pct": r, "composite_score": c}
         for s, pe, r, c in (("VB", 12.0, 50.0, 75.0), ("VA", 8.0, 20.0, 50.0), ("VC", 16.0, 35.0, 25.0))],
        ["VB", "VB Inc", "NYSE", "12.0", "15.0", "0.5", "5.0", "50.0", "75.0"]),
    "volume-confirmed-momentum": (
        # a bar every 5 days but day 95; 2e6 traded on the 18 under 95 days back, 1e6 on the 58 before
        listed("VCM", ttm={}, ratios={"netProfitMarginTTM": 0.125},
               bars=[(b, {30: 80.0, 365: 50.0}.get(b, 60.0), 2e6 if b < 95 else 1e6)
                     for b in range(5, 390, 5) if b != 95]),
        [{"symbol": "VCM", "companyName": "VCM Inc", "exchange": "NYSE", "net_margin_pct": 12.5, **CAP,
          "return_11m_pct": 60.0, "vol_ratio": 1.62}],     # 2e6 / (94e6 / 76)
        ["VCM", "VCM Inc", "NYSE", "12.50", "5.00", "60.00", "1.62"]),
    "oversold-quality": (
        listed("OQ", ttm=OVERSOLD, bars=closes({30 - 2 * i: px for i, px in enumerate(RSI_PX)}))
        + listed("OST", ttm=OVERSOLD, bars=closes({68 - 2 * i: px for i, px in enumerate(RSI_PX)})),
        [{"symbol": "OQ", "rsi_14": 14.3}],
        ["OQ", "OQ Inc", "14.3", "18.0", "8.0", "1.5", "2.0", "1.0", "5.0"]),
    "pairs-fundamentals": (
        PAIRS,
        [{"symbol_a": "PA", "symbol_b": "PB", "sector": "Technology", "correlation": Near(ZS["corr"], 4),
          "common_days": 303}],
        ["PA", "PB", "Technology", "303"]),
    "pairs-zscore": (
        PAIRS,
        [{"sym_a": "PA", "sym_b": "PB", "sector": "Technology", "corr": Near(round(ZS["corr"], 4), 3),
          "beta": Near(ZS["beta"], 3),
          "spread": Near(ZS["spread"], 4), "spread_mean": Near(ZS["mean"], 4), "spread_std": Near(ZS["std"], 4),
          "z_score": Near(ZS["z"], 3), "last_date": day(1)}],
        ["PA", "PB", "Technology"]),
    "pairs-multi-pair": (
        PAIRS,
        [{"sym_a": "PA", "sym_b": "PB", "sector": "Technology", "corr": Near(round(MP["corr"], 4), 3),
          "beta": Near(MP["beta"], 3),
          "z_score": Near(MP["z"], 3), "spread_vol_ann": Near(MP["vol"], 4), "last_date": day(1),
          "price_a": Near(PA[day(1)], 2), "price_b": Near(PB[day(1)], 2)}],
        ["PA", "PB", "Technology"]),
}
# The date bounds each screen casts, one mutant each (deleveraging's run in BRACE_MUTANTS)
CASTS = {"deleveraging": 3, "quality-momentum": 2, "price-momentum": 3, "relative-strength": 3, "value-momentum": 2,
         "volume-confirmed-momentum": 6, "oversold-quality": 1, "pairs-fundamentals": 1, "pairs-zscore": 2,
         "pairs-multi-pair": 2}
# oversold-quality: its TTM filter, then its RSI on the lines that pass. cyclical-timing: its signal, then its picks.
# graham-net-net: its plain list, then its quality list.
QUERIES = {"oversold-quality": 2, "cyclical-timing": 2, "graham-net-net": 2}
ARGS = {"pre-earnings": ["--preset", "us", "--category", "habitual_beater"]}
ANSWER = "its last query returned"
BINDER = "Binder Error"     # DuckDB's refusal of a column or table the warehouse doesn't hold


@functools.lru_cache(maxsize=1)     # main() checks one screen at a time: keep only its connection open
def run_warehouse(topic):
    return typed_warehouse(RUNS[topic][0])


@functools.cache
def topic_backtest(topic):
    return wh.load(read(path(topic, "backtest.py")), path(topic, "backtest.py"))


def load_screen(topic, src):
    """topic's screen.py from src, its backtest.py bound as `backtest` (graham-net-net imports from it)."""
    with wh.bound("backtest", topic_backtest(topic)):
        return wh.load(src, path(topic))


def run_failures(topic, src, args=None, answer=None):
    """topic's screen.py against RUNS[topic] (the module docstring says what that checks), run with args (else
    ARGS[topic] or --preset us); answer replaces RUNS[topic]'s rows and token lines."""
    p = path(topic)
    bad = compiles(src, p)
    if bad:
        return bad
    want, tokens = answer or RUNS[topic][1:]
    client = tdc.FakeClient(run_warehouse(topic))
    try:
        out = wh.screen_main(load_screen(topic, src), client, args or ARGS.get(topic, ["--preset", "us"]))
    except duckdb.Error as e:
        return sql_failed(topic, e)
    except (Exception, SystemExit) as e:          # FakeClient exits on a ';' in the SQL
        return [f"error: {topic}: {type(e).__name__}: {e}"]
    if len(client.sqls) != QUERIES.get(topic, 1):
        return [f"{topic}: main sent {len(client.sqls)} queries, want {QUERIES.get(topic, 1)}"]
    got = tdc.FakeClient(run_warehouse(topic)).query(client.sqls[-1])
    f = [] if got == want else [f"{topic}: {ANSWER} {got}, want {want}"]
    printed = set(out.split())
    f += [f"{topic} printed a line that isn't an ordinary share: {s}" for s in sorted(ODD.get(topic, ()))
          if s in printed]
    return f + shown(topic, out, tokens)


NOW_15 = "WHERE CAST(date AS DATE) >= CURRENT_DATE - INTERVAL '15' DAY"
WIDER_NOW = {"the latest price read 25 days back": (NOW_15, NOW_15.replace("'15'", "'25'"), ANSWER)}
# The SELECT's 3-month average, not HAVING's
VOL_3M = "           AVG(CASE WHEN CAST(date AS DATE) >= CURRENT_DATE - INTERVAL '95' DAY"
# Keyed on the day alone, the US leg's every pair of large caps a day ran out of 16 GB; PC then pairs across sectors
CROSS = {"returns paired across sectors": (" AND a.sector = b.sector", "", ANSWER)}
# The windows and keys the screens' rows depend on, each loosened: the SQL runs and returns other rows
DATED_MUTANTS = {
    "quality-momentum": WIDER_NOW,
    "price-momentum": WIDER_NOW,
    "relative-strength": WIDER_NOW,
    "value-momentum": WIDER_NOW,
    "volume-confirmed-momentum": {"the 3-month volume read 200 days back": (VOL_3M, VOL_3M.replace("95", "200"),
                                                                            ANSWER)},
    "oversold-quality": {"prices read 70 days back": ("(CURRENT_DATE - INTERVAL 35 DAY)",
                                                      "(CURRENT_DATE - INTERVAL 70 DAY)", ANSWER)},
    "pairs-fundamentals": CROSS,
    "pairs-zscore": CROSS,
    "pairs-multi-pair": {**CROSS, "spread vol over 40 days": ("ROWS BETWEEN 59 PRECEDING", "ROWS BETWEEN 39 PRECEDING",
                                                              ANSWER)},
}


# ---------------------------------------------------------------- the screens that named a column the warehouse lacks
def fy(table, sym, back, **cols):
    """sym's FY row in table, filed `back` days ago: its dateEpoch, and its text date where SCHEMA has one."""
    row = {"symbol": sym, "dateEpoch": utc_epoch(day(back)), "period": "FY"}
    if "date" in SCHEMA[table]:
        row["date"] = str(day(back))
    return table, {**row, **cols}


# Piotroski's nine tests all pass: the FY filed 15 days ago against the one filed 380 days ago
F9 = [("income_statement", 380, {"netIncome": 80.0, "revenue": 900.0, "grossProfit": 340.0}),
      ("income_statement", 15, {"netIncome": 100.0, "revenue": 1000.0, "grossProfit": 400.0}),
      ("balance_sheet", 380, {"totalAssets": 1000.0, "totalCurrentAssets": 450.0, "totalCurrentLiabilities": 225.0,
                              "longTermDebt": 150.0, "totalStockholdersEquity": 550.0}),
      ("balance_sheet", 15, {"totalAssets": 1000.0, "totalCurrentAssets": 500.0, "totalCurrentLiabilities": 200.0,
                             "longTermDebt": 100.0, "totalStockholdersEquity": 600.0}),
      ("cash_flow_statement", 15, {"operatingCashFlow": 150.0})]


def low_line(sym, now, ttm, ratios=None, **profile):
    """sym, a Piotroski 9 whose 52-week low is 50 (300 days back), closing at `now` 2 days back."""
    return ([fy(t, sym, back, **cols) for t, back, cols in F9]
            + listed(sym, ttm=ttm, ratios=ratios, bars=closes({300: 50.0, 100: 70.0, 2: now}), **profile))


def cyclical(sym, sector, revs, roe, cap=5e9, **profile):
    """sym's profile, its FY revenue rows {days back: revenue} and an FY key_metrics row 60 days back."""
    return (listed(sym, sector=sector, **profile) + [fy("income_statement", sym, b, revenue=r) for b, r in revs.items()]
            + [fy("key_metrics", sym, 60, returnOnEquity=roe, marketCap=cap)])


def held(asset, n, weight):
    """asset held at weight (%) by n ETFs."""
    return [("etf_holder", {"symbol": f"ETF{i}", "asset": asset, "weightPercentage": weight}) for i in range(n)]


def grower(sym, industry, prior, now, filed=True, **profile):
    """sym in industry with FY revenue `prior` 400 days back and `now` 30 days back (that row's date blank unless
    filed)."""
    return (listed(sym, ttm={}, industry=industry, **profile)
            + [fy("income_statement", sym, 400, revenue=prior),
               fy("income_statement", sym, 30, revenue=now, **({} if filed else {"date": None}))])


def fcf_line(sym, fcfs, roic, per_share=3.5):
    """sym's FY free cash flows, newest first, a year apart from 30 days back; TTM ROIC roic, margin 20%."""
    return (listed(sym, ttm={"returnOnInvestedCapitalTTM": roic},
                   ratios={"operatingProfitMarginTTM": 0.20, "freeCashFlowPerShareTTM": per_share})
            + [fy("cash_flow_statement", sym, 30 + 365 * k, freeCashFlow=v) for k, v in enumerate(fcfs)])


def surprise(sym, back, actual):
    return "earnings_surprises", {"symbol": sym, "date": str(day(back)), "epsActual": actual, "epsEstimated": 1.0}


def reports(sym, beats, n=10):
    """sym's n reports a quarter apart from 30 days back, the newest `beats` of them beats."""
    return [surprise(sym, 30 + 91 * i, 1.1 if i < beats else 0.9) for i in range(n)]


def upcoming(sym, ahead, est=1.0):
    return "earnings_calendar", {"symbol": sym, "date": str(day(-ahead)), "epsEstimated": est}


def netnet(sym, close, roe, ratios=True, **profile):
    """sym, NCAV 20 a share and current ratio 2, its latest close `close` 2 days back (30 ten days back)."""
    return listed(sym, ttm={"grahamNetNetTTM": 20.0, "currentRatioTTM": 2.0, "returnOnEquityTTM": roe},
                  ratios={} if ratios else None, bars=closes({10: 30.0, 2: close}), **profile)


def rows_with(rows, **same):
    return [{**same, **r} for r in rows]


def odd_kinds(stem):
    """The lines a screen must not list, from a four-letter stem (symbol, profile columns): a warrant, a preferred, a
    SPAC unit and a SPAC right (each read by its ticker), a fund (read by its profile flag) and CHKEL, a warrant only
    the screens' hand list names."""
    return [(f"{stem}-WT", {}), (f"{stem}-PA", {}), (f"{stem}U", {"exchange": "NASDAQ"}),
            (f"{stem}R", {"exchange": "NASDAQ"}), (f"{stem}F", {"isFund": True}),
            ("CHKEL", {"exchange": "NASDAQ", "companyName": "Chesapeake Energy Corporation"})]


def odd(topic, make):
    """make(symbol, **profile)'s rows for each of the topic's odd_kinds, each set to pass its screen ahead of its
    picks."""
    return [row for sym, prof in odd_kinds(ODD_STEMS[topic]) for row in make(sym, **prof)]


# topic: the stem of its odd lines
ODD_STEMS = {"52-week-low": "LOWQ", "etf-concentration": "ETFC", "industry-leader": "GOLD", "price-to-book": "PBVX",
             "small-value": "SVAL", "pead": "PEAD", "graham-net-net": "GNET"}
ODD = {t: {s for s, _ in odd_kinds(stem)} for t, stem in ODD_STEMS.items()}


# topic: (its lines, the rows its last query returns, the token lines main() prints)
NAMED = {
    "52-week-low": (
        low_line("LOW1", 55.0, {"returnOnEquityTTM": 0.15}, {"priceToEarningsRatioTTM": 12.5})
        + low_line("LOW2", 54.0, {})                              # no ratios row, no ROE: listed all the same
        + low_line("LOW3", 60.0, {"returnOnEquityTTM": 0.15}, {"priceToEarningsRatioTTM": 10.0})    # 20% off
        + odd("52-week-low", lambda s, **p: low_line(s, 52.0, {"returnOnEquityTTM": 0.15},
                                                     {"priceToEarningsRatioTTM": 11.0}, **p)),     # 4% off
        [{"symbol": s, "companyName": f"{s} Inc", "exchange": "NYSE", "sector": "Technology", "industry": None,
          "piotroski_score": 9, "current_price": px, "low_52w": 50.0, "pct_above_low": pct, "mktcap_b": 5.0,
          "roe_ttm": roe, "pe_ttm": pe}
         for s, px, pct, roe, pe in (("LOW2", 54.0, 8.0, None, None), ("LOW1", 55.0, 10.0, 15.0, 12.5))],
        [["LOW2", "LOW2 Inc", "NYSE", "9", "54.0", "50.0", "8.0", "5.0", "N/A"],
         ["LOW1", "LOW1 Inc", "NYSE", "9", "55.0", "50.0", "10.0", "5.0", "15.0"]]),
    "cyclical-timing": (
        # CYA's profile cap is under the floor and CAPLOW's over it: the FY caps decide
        cyclical("CYA", "Industrials", {425: 1000.0, 60: 1100.0}, 0.20, marketCap=0.5e9)
        + cyclical("CYB", "Energy", {425: 1000.0, 60: 1050.0}, 0.10)
        + cyclical("CYC", "Basic Materials", {425: 1000.0, 60: 900.0}, 0.30)
        + cyclical("LAG", "Consumer Cyclical", {425: 1000.0, 60: 1200.0, 30: 500.0}, 0.15)   # 30 days: not yet
        + cyclical("TECH", "Technology", {425: 1000.0, 60: 2000.0}, 0.40)
        + cyclical("ONE", "Industrials", {500: 1000.0}, 0.25)          # one filing, both windows' row
        + cyclical("BOOM", "Energy", {425: 100.0, 60: 1500.0}, 0.08)    # picked, but past the signal's 10x
        + cyclical("LOWROE", "Industrials", {425: 1000.0, 60: 1100.0}, 0.02)   # counts, isn't picked
        + cyclical("CAPLOW", "Industrials", {425: 1000.0, 60: 1300.0}, 0.25, cap=0.5e9, marketCap=5e9),
        rows_with([{"symbol": "CYA", "sector": "Industrials", "rev_growth_pct": 10.0, "roe_pct": 20.0},
                   {"symbol": "LAG", "sector": "Consumer Cyclical", "rev_growth_pct": 20.0, "roe_pct": 15.0},
                   {"symbol": "CYB", "sector": "Energy", "rev_growth_pct": 5.0, "roe_pct": 10.0},
                   {"symbol": "BOOM", "sector": "Energy", "rev_growth_pct": 1400.0, "roe_pct": 8.0}],
                  exchange="NYSE", market_cap_b=5.0),
        [["CYA", "Industrials", "10.0%", "20.0%", "5.0B"], ["Growing", "YoY:", "4", "(80.0%)"]]),
    "etf-concentration": (
        listed("EF", ttm={"returnOnEquityTTM": 0.15}, ratios={"priceToEarningsRatioTTM": 20.0}) + held("EF", 5, 1.0)
        + listed("ET", ttm={"returnOnEquityTTM": 0.12}, ratios={"priceToEarningsRatioTTM": 15.0}) + held("ET", 10, 0.6)
        + listed("E4", ttm={"returnOnEquityTTM": 0.12}, ratios={"priceToEarningsRatioTTM": 15.0}) + held("E4", 4, 0.1)
        + listed("EPE", ttm={"returnOnEquityTTM": 0.12}, ratios={"priceToEarningsRatioTTM": 45.0})
        + held("EPE", 5, 0.05)
        + odd("etf-concentration", lambda s, **p: listed(s, ttm={"returnOnEquityTTM": 0.15},
                                                         ratios={"priceToEarningsRatioTTM": 20.0}, **p)
              + held(s, 6, 0.3)),
        rows_with([{"symbol": "ET", "companyName": "ET Inc", "roe_pct": 12.0, "pe": 15.0, "etf_count": 10,
                    "avg_wt_pct": 0.6, "total_wt_pct": 6.0, "max_wt_pct": 0.6},
                   {"symbol": "EF", "companyName": "EF Inc", "roe_pct": 15.0, "pe": 20.0, "etf_count": 5,
                    "avg_wt_pct": 1.0, "total_wt_pct": 5.0, "max_wt_pct": 1.0}],
                  sector="Technology", exchange="NYSE", mcap_b=5.0),
        [["ET", "ET Inc", "Technology", "12.0", "15.0", "5.00", "10", "0.6000", "6.00", "0.6000"]]),
    "industry-leader": (
        grower("IA", "Software", 2.5e9, 3e9) + grower("IB", "Software", 1.9e9, 2e9, companyName=None)
        + grower("IC", "Software", 1.6e9, 1.5e9, filed=False)    # a shrinking leader
        + grower("ID", "Software", 0.45e9, 0.5e9)                # fourth by revenue
        + grower("SA", "Steel", 2e9, 1.8e9) + grower("SB", "Steel", 1e9, 0.9e9) + grower("SC", "Steel", 0.5e9, 0.45e9)
        # Gold's two lines are flat and lead it by revenue: it reaches three lines and 5% growth only with the odd ones
        + grower("GA", "Gold", 3e9, 3e9) + grower("GB", "Gold", 2.8e9, 2.8e9)
        + odd("industry-leader", lambda s, **p: grower(s, "Gold", 1e9, 1.5e9, **p)),
        rows_with([{"symbol": "IA", "companyName": "IA Inc", "revenue_b": 3.0, "rev_growth_pct": 20.0,
                    "filing_date": str(day(30)), "rev_rank": 1},
                   {"symbol": "IB", "companyName": None, "revenue_b": 2.0, "rev_growth_pct": 5.26,
                    "filing_date": str(day(30)), "rev_rank": 2},
                   {"symbol": "IC", "companyName": "IC Inc", "revenue_b": 1.5, "rev_growth_pct": -6.25,
                    "filing_date": None, "rev_rank": 3}],
                  exchange="NYSE", industry="Software", industry_growth_pct=7.53, mktcap_b=5.0),
        [["IA", "IA Inc", "3.0", "20.0", "7.53", "5.0", str(day(30))], ["IB", "2.0", "5.26", "7.53"],
         ["IC", "IC Inc", "1.5", "-6.25", "7.53", "5.0"]]),
    "fcf-compounders": (
        fcf_line("FA", [160.0, 150.0, 140.0, 145.0, 130.0, 120.0, 110.0], 0.20)      # 4 of its last 5
        + fcf_line("FB", [160.0, 150.0, 155.0, 145.0, 150.0, 140.0, 130.0], 0.25)   # 3 of 5; a 4th before them
        + fcf_line("FC", [200.0, 190.0, 180.0, 170.0, 160.0, 150.0, -10.0], 0.30, per_share=4.25)   # 7th negative
        + fcf_line("FD", [160.0, 150.0, 140.0, 130.0, 120.0], 0.35)                  # four changes only
        + fcf_line("FZ", [160.0, 150.0, 140.0, 130.0, 120.0, 0.0], 0.40),            # its oldest of six is 0
        rows_with([{"symbol": "FC", "companyName": "FC Inc", "growth_years": 5, "roic_pct": 30.0,
                    "fcf_per_share": 4.25},
                   {"symbol": "FA", "companyName": "FA Inc", "growth_years": 4, "roic_pct": 20.0,
                    "fcf_per_share": 3.5}],
                  exchange="NYSE", sector="Technology", total_years=5, op_margin_pct=20.0, market_cap_billions=5.0),
        [["FC", "FC Inc", "NYSE", "Technology", "5", "5", "30.0%", "20.0%", "$4.25", "$5.0B"]]),
    "price-to-book": (
        listed("PB1", ttm={"returnOnEquityTTM": 0.12},
               ratios={"priceToBookRatioTTM": 0.8, "bookValuePerShareTTM": 25.0})
        + listed("PB2", ttm={"returnOnEquityTTM": 0.10}, ratios={"priceToBookRatioTTM": 1.2})
        + listed("PB3", ttm={"returnOnEquityTTM": 0.12}, ratios={"priceToBookRatioTTM": 1.6})
        + listed("PB4", ttm={"returnOnEquityTTM": 0.05}, ratios={"priceToBookRatioTTM": 0.5})
        + odd("price-to-book", lambda s, **p: listed(s, ttm={"returnOnEquityTTM": 0.12},
                                                     ratios={"priceToBookRatioTTM": 0.5}, **p)),
        rows_with([{"symbol": "PB1", "companyName": "PB1 Inc", "pb_ratio": 0.8, "roe_pct": 12.0,
                    "book_value_per_share": 25.0},
                   {"symbol": "PB2", "companyName": "PB2 Inc", "pb_ratio": 1.2, "roe_pct": 10.0,
                    "book_value_per_share": None}], exchange="NYSE", sector="Technology", mktcap_b=5.0),
        [["PB1", "PB1 Inc", "0.8", "12.0", "25.0", "5.0"], ["PB2", "PB2 Inc", "1.2", "10.0", "N/A", "5.0"]]),
    "small-value": (
        listed("SV1", ttm={"returnOnEquityTTM": 0.08, "marketCap": 1.5e9}, ratios={"priceToBookRatioTTM": 0.9})
        + listed("SV2", ttm={"returnOnEquityTTM": 0.10, "marketCap": 0.8e9},
                 ratios={"priceToBookRatioTTM": 1.1, "debtToEquityRatioTTM": 1.0})
        + listed("SV3", ttm={"returnOnEquityTTM": 0.10, "marketCap": 1e9},
                 ratios={"priceToBookRatioTTM": 0.7, "debtToEquityRatioTTM": 2.6})
        + listed("SV4", ttm={"returnOnEquityTTM": 0.10, "marketCap": 3e9},
                 ratios={"priceToBookRatioTTM": 0.6, "debtToEquityRatioTTM": 0.5})
        + odd("small-value", lambda s, **p: listed(s, ttm={"returnOnEquityTTM": 0.10, "marketCap": 1e9},
                                                   ratios={"priceToBookRatioTTM": 0.5}, **p))
        # an ADR of an ordinary share stays listed
        + listed("ADRS", ttm={"returnOnEquityTTM": 0.10, "marketCap": 1e9}, ratios={"priceToBookRatioTTM": 0.55},
                 isAdr=True),
        rows_with([{"symbol": "ADRS", "companyName": "ADRS Inc", "pb_ratio": 0.55, "roe_pct": 10.0, "de_ratio": 0.0,
                    "mktcap_b": 1.0},
                   {"symbol": "SV1", "companyName": "SV1 Inc", "pb_ratio": 0.9, "roe_pct": 8.0, "de_ratio": 0.0,
                    "mktcap_b": 1.5},
                   {"symbol": "SV2", "companyName": "SV2 Inc", "pb_ratio": 1.1, "roe_pct": 10.0, "de_ratio": 1.0,
                    "mktcap_b": 0.8}], exchange="NYSE", sector="Technology"),
        [["SV1", "SV1 Inc", "0.9", "8.0", "0.0", "1.5"]]),
    "pead": (
        listed("PD1", ttm={}) + [surprise("PD1", 5, 1.2), surprise("PD1", 20, 1.1)]   # the newer beat kept
        + listed("PD2") + [surprise("PD2", 10, 1.5)]                                  # no TTM row
        + listed("PD3", ttm={}) + [surprise("PD3", 8, 0.8)]                           # a miss
        + listed("PD4", ttm={"marketCap": 0.3e9}) + [surprise("PD4", 6, 1.3)]         # under $500M
        + listed("PD5", ttm={}) + [surprise("PD5", 40, 1.4)]                          # before the window
        + listed("PD6", ttm={}) + [surprise("PD6", 3, 1.3), surprise("PD6", 3, 1.06)]  # one day: the larger kept
        + [surprise("PD7", 7, 1.25)]                                  # no profile row: listed with --global only
        + odd("pead", lambda s, **p: listed(s, ttm={}, **p) + [surprise(s, 4, 1.8)]),
        rows_with([{"symbol": "PD2", "event_date": day(10), "epsActual": 1.5, "surprise_pct": 50.0,
                    "mktcap_bn": None},
                   {"symbol": "PD6", "event_date": day(3), "epsActual": 1.3, "surprise_pct": 30.0, "mktcap_bn": 5.0},
                   {"symbol": "PD1", "event_date": day(5), "epsActual": 1.2, "surprise_pct": 20.0, "mktcap_bn": 5.0}],
                  epsEstimated=1.0, direction="BEAT"),
        [["PD2", str(day(10)), "1.50", "1.00", "+50.0%", "BEAT", "N/A"],
         ["PD1", str(day(5)), "1.20", "1.00", "+20.0%", "BEAT", "5.0"]]),
    "pre-earnings": (
        listed("PR1", ttm={}) + reports("PR1", 9)
        + [upcoming("PR1", 3), upcoming("PR1", 3, 1.2), upcoming("PR1", 10)]   # the nearer, its larger estimate
        + listed("PR2") + reports("PR2", 1) + [upcoming("PR2", 5)]      # a misser with no TTM row
        + listed("PR3") + reports("PR3", 8) + [upcoming("PR3", 7)]      # a beater with no TTM row
        + listed("PR4", ttm={"marketCap": 0.5e9}) + reports("PR4", 9) + [upcoming("PR4", 4)],
        rows_with([{"symbol": "PR1", "earnings_date": day(-3), "beat_rate_pct": 90.0, "beats": 9, "mktcap_bn": 5.0,
                    "epsEstimated": 1.2},
                   {"symbol": "PR3", "earnings_date": day(-7), "beat_rate_pct": 80.0, "beats": 8,
                    "mktcap_bn": None}],
                  epsEstimated=1.0, total_reports=10, category="habitual_beater", last_report_date=day(30)),
        [["PR1", str(day(-3)), "90.0%", "10", "habitual_beater", "5.0"],
         ["PR3", str(day(-7)), "80.0%", "10", "habitual_beater", "N/A"]]),
    "graham-net-net": (
        netnet("GN1", 10.0, 0.05) + netnet("GN2", 12.0, -0.02)    # GN2's ROE is under 0: the plain list only
        + netnet("GN3", 16.0, 0.10, ratios=False)                  # no ratios row: both lists
        + odd("graham-net-net", lambda s, **p: netnet(s, 8.0, 0.05, **p)),
        rows_with([{"symbol": "GN1", "price": 10.0, "price_to_ncav": 0.5, "discount_pct": 50.0, "roe_pct": 5.0},
                   {"symbol": "GN3", "price": 16.0, "price_to_ncav": 0.8, "discount_pct": 20.0, "roe_pct": 10.0}],
                  exchange="NYSE", sector="Technology", ncav_per_share=20.0, current_ratio=2.0,
                  mktcap_m_local=5000.0),
        [["GN1", "NYSE", "10.00", "20.00", "0.500", "50.0%", "Technology"],
         ["GN1", "NYSE", "10.00", "20.00", "0.500", "2.00", "5.0%", "Technology"],
         ["GN2", "NYSE", "12.00", "20.00", "0.600", "40.0%"], ["GN3", "NYSE", "16.00", "20.00", "0.800", "20.0%"],
         ["GN3", "NYSE", "16.00", "20.00", "0.800", "2.00", "10.0%"]]),
}
RUNS = {**DATED, **NAMED}


def moved_mutants(text, right, wrong):
    """One mutant per line that reads the fixed name `right`: that line with `wrong` back, which the binder refuses."""
    return {f"{wrong} back in {ln.strip()!r}": (ln, ln.replace(right, wrong), BINDER)
            for ln in text.splitlines(True) if right in ln}


# topic: [(the name the fix reads, the name it replaced, the lines that read it)]
MOVED = {
    "52-week-low": [("r.priceToEarningsRatioTTM", "k.priceToEarningsTTM", 1)],
    "etf-concentration": [("k.marketCap", "k.marketCapTTM", 2)],
    "fcf-compounders": [("r.freeCashFlowPerShareTTM", "k.freeCashFlowPerShareTTM", 1)],
    "price-to-book": [("r.priceToBookRatioTTM", "k.priceToBookRatioTTM", 5),
                      ("r.bookValuePerShareTTM", "k.bookValuePerShareTTM", 1)],
    "small-value": [("r.priceToBookRatioTTM", "k.priceToBookRatioTTM", 5),
                    ("r.debtToEquityRatioTTM", "k.debtToEquityTTM", 2)],
    "pead": [("ORDER BY su.event_date DESC", "ORDER BY k.date DESC", 1)],
    "pre-earnings": [("ORDER BY u.earnings_date,", "ORDER BY k.date DESC,", 1)],
    "graham-net-net": [("k.returnOnEquityTTM", "r.returnOnEquityTTM", 2)],
}
CAP_TEST = "(k.marketCap IS NULL OR k.marketCap > {mcap_threshold})"
# The rules each fix brought, each undone or loosened: the SQL runs and returns other rows (or prints another signal)
NAMED_MUTANTS = {
    "52-week-low": {"lines without a ratios row dropped": ("LEFT JOIN financial_ratios_ttm r",
                                                           "JOIN financial_ratios_ttm r", ANSWER)},
    "cyclical-timing": {
        "no filing lag": ("FILING_LAG_DAYS = 45", "FILING_LAG_DAYS = 0", ANSWER),
        "the prior year read at the current cutoff": ("PRIOR_LAG_DAYS = FILING_LAG_DAYS + 365",
                                                      "PRIOR_LAG_DAYS = FILING_LAG_DAYS"),
        "the ROE floor at 15%": ("ROE_MIN = 0.05", "ROE_MIN = 0.15", ANSWER),
        "Technology read as cyclical": ("'Consumer Cyclical')", "'Consumer Cyclical', 'Technology')", ANSWER),
        "a filing read as its own prior year": ("AND rc.dateEpoch != rp.de_prior", "AND TRUE", "printed"),
    },
    "industry-leader": {"marketCapTTM back in key_mc's SELECT": ("SELECT symbol, marketCap\n",
                                                                 "SELECT symbol, marketCapTTM AS marketCap\n", BINDER),
                        "marketCapTTM back in its null test": ("WHERE marketCap IS NOT NULL",
                                                               "WHERE marketCapTTM IS NOT NULL", BINDER),
                        "marketCapTTM back in its positive test": ("AND marketCap > 0", "AND marketCapTTM > 0",
                                                                   BINDER)},
    "fcf-compounders": {
        "seven filings read": ("WHERE rn <= 6", "WHERE rn <= 7", ANSWER),
        "four changes enough": ("HAVING COUNT(*) >= 5", "HAVING COUNT(*) >= 4", ANSWER),
        "five growth years needed": ("fs.growth_years >= 4", "fs.growth_years >= 5", ANSWER),
        "a zero prior FCF passes": ("  AND fs.min_prev_fcf > 0\n", "\n", ANSWER),
    },
    "pead": {"the oldest surprise kept": ("ORDER BY su.event_date DESC", "ORDER BY su.event_date ASC", ANSWER)},
    "pre-earnings": {"the furthest report kept": ("ORDER BY u.earnings_date,", "ORDER BY u.earnings_date DESC,",
                                                  ANSWER),
                     "a null cap skips the category": (CAP_TEST, CAP_TEST[1:-1], ANSWER)},
}


# pead with --global reads no exchange, so PD7, whose line has no profile row, lists too
PEAD_GLOBAL = (NAMED["pead"][1][:2] + rows_with([{"symbol": "PD7", "event_date": day(7), "epsActual": 1.25,
                                                  "surprise_pct": 25.0, "mktcap_bn": None}],
                                                epsEstimated=1.0, direction="BEAT") + NAMED["pead"][1][2:],
               NAMED["pead"][2] + [["PD7", str(day(7)), "1.25", "1.00", "+25.0%", "BEAT", "N/A"]])
RULE = "screen_ordinary_sql("
# topic: the places it applies the rule: calls of screen_ordinary_sql, and graham-net-net's template placeholders
RULE_SITES = {t: {RULE: 1} for t in ODD_STEMS}
RULE_SITES["graham-net-net"]["{ordinary_filter}"] = 2
NO_RULE = {RULE: '(lambda *_a: "TRUE")(', "{ordinary_filter}": ""}


def rule_mutants(text, sites, ctx=200):
    """One mutant per place text applies the rule (each occurrence of a sites token, with the ctx characters before
    it as the anchor), that place's rule taken out: {token: count} wanted, else None."""
    out = {}
    for token, n in sites.items():
        found = list(re.finditer(re.escape(token), text))
        if len(found) != n:
            return None
        for i, m in enumerate(found):
            anchor = text[max(0, m.start() - ctx):m.end()]
            out[f"the rule taken out at {token} #{i + 1}"] = (anchor, anchor[:-len(token)] + NO_RULE[token])
    return out


CLOUD_RUNNER = os.path.join(ROOT, "cloud_runner.py")
CLOUD_SCREENS = ("52-week-low", "industry-leader", "pead")     # the screens whose --cloud runs run_screen_cloud
TOP_IMPORT = re.compile(r"^(?:from|import) (\w+)", re.M)


class ProjectClient:
    """Stands in for CetaResearch in cloud_runner: the project calls do nothing."""
    api_key = "key"

    def upsert_file(self, *_a, **_kw):
        pass

    def run_project(self, *_a, **_kw):
        return {}


def upload_failures(src):
    """run_screen_cloud uploads, for each of CLOUD_SCREENS, its screen and every repo-root module the screen imports
    at its top."""
    mod, sent = wh.load(src, CLOUD_RUNNER), []
    mod.CetaResearch = lambda **_kw: ProjectClient()
    mod._find_or_create_project = lambda cr, strategy: {"id": 1}
    mod._upload_files = lambda cr, project_id, files, verbose=False: sent.append(set(files))
    f = []
    for t in CLOUD_SCREENS:
        sent.clear()
        mod.run_screen_cloud(t)
        need = {f"{t}/screen.py"} | {f"{m}.py" for m in TOP_IMPORT.findall(read(path(t)))
                                     if os.path.exists(os.path.join(ROOT, f"{m}.py"))}
        if len(sent) != 1 or need - sent[0]:
            f.append(f"run_screen_cloud({t!r}) uploaded {sent}, want {sorted(need)} among them")
    return f


UPLOAD_MUTANTS = {"data_utils.py not uploaded with a screen": ('"cli_utils.py", "data_utils.py", screen_path]',
                                                               '"cli_utils.py", screen_path]')}


def main():
    # (what, the source, its check, its mutants)
    groups = [(f"{t}/screen.py", read(path(t)), lambda s, t=t: brace_failures(t, s), BRACE_MUTANTS[t])
              for t in BRACE]
    groups += [(f"{HYQ}/screen.py", HYQ_SRC, hyq_failures, HYQ_MUTANTS),
               (f"{HYQ}/backtest.py", HYQ_BT_SRC, lambda s: hyq_failures(HYQ_SRC, s), HYQ_BT_MUTANTS)]
    casts = {t: cast_mutants(read(path(t))) for t in CASTS}
    if {t: len(m) for t, m in casts.items()} != CASTS:
        print("test_screens: FAIL (date casts per screen:", {t: len(m) for t, m in casts.items()}, "; want", CASTS, ")")
        sys.exit(1)
    for t in RUNS:
        src = read(path(t))
        mutants = {**casts.get(t, {}), **DATED_MUTANTS.get(t, {}), **NAMED_MUTANTS.get(t, {})}
        for right, wrong, n in MOVED.get(t, []):
            moved = moved_mutants(src, right, wrong)
            if len(moved) != n:
                print(f"test_screens: FAIL ({t}: {len(moved)} lines read {right}, want {n})")
                sys.exit(1)
            mutants.update(moved)
        if t in RULE_SITES:
            rules = rule_mutants(src, RULE_SITES[t])
            if rules is None:
                print(f"test_screens: FAIL ({t} applies the ordinary-share rule at other places than {RULE_SITES[t]})")
                sys.exit(1)
            mutants.update(rules)
        groups.append((f"{t}/screen.py", src, lambda s, t=t: run_failures(t, s), mutants))
    groups += [("pead/screen.py --global", read(path("pead")),
                lambda s: run_failures("pead", s, ["--global"], PEAD_GLOBAL), {}),
               ("cloud_runner.py", read(CLOUD_RUNNER), upload_failures, UPLOAD_MUTANTS)]
    survived, errored = [], []
    for what, text, check, mutants in groups:
        base = check(text)
        if base:
            print(f"test_screens: FAIL ({what})", base)
            sys.exit(1)
        for name, (old, new, *must) in mutants.items():    # must: the text its failure has to hold
            if text.count(old) != 1:
                print(f"test_screens: FAIL (mutant anchor not unique in {what}: {name})")
                sys.exit(1)
            got = check(text.replace(old, new))
            if not got or (must and not any(must[0] in x for x in got)):
                survived.append(f"{what}: {name}" + (f" (failed, but not on {must[0]!r})" if got else ""))
            elif all(x.startswith("error:") for x in got):
                errored.append(f"{what}: {name}")
    if survived or errored:
        print("test_screens: FAIL (mutants survived:", survived, "; caught only by an error:", errored, ")")
        sys.exit(1)
    print(f"test_screens: PASS ({len(BRACE) + 1 + len(RUNS)} screens, {sum(len(g[3]) for g in groups)} mutants "
          "caught)")


if __name__ == "__main__":
    main()
