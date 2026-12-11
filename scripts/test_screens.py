#!/usr/bin/env python3
"""Offline check of thirteen live screens that once stopped before printing a row (no network).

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
tests' own arithmetic, and their returns self-join must be keyed on the day and the sector (join_keys reads the
plan). Each date cast taken out (CASTS per screen), each widened window and each cross-sector join must fail.

Each mutant of a screen, or of high-yield-quality's backtest.py, must fail a check by a wrong answer.

Usage:
    python scripts/test_screens.py [repo root]
"""
import contextlib
import functools
import io
import json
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
import test_pairs_multi_pair as tpm  # noqa: E402  (ols_beta, common_logs, spread_vol; Z: pearson, mean, zscore)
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
    "income_statement": {"symbol": "VARCHAR", "revenue": "DOUBLE", "dateEpoch": "INTEGER", "period": "VARCHAR"},
    "key_metrics_ttm": {"symbol": "VARCHAR", "returnOnEquityTTM": "DOUBLE", "marketCap": "DOUBLE",
                        "freeCashFlowYieldTTM": "DOUBLE", "returnOnAssetsTTM": "DOUBLE", "incomeQualityTTM": "DOUBLE",
                        "currentRatioTTM": "DOUBLE", "netDebtToEBITDATTM": "DOUBLE"},
    "financial_ratios_ttm": {"symbol": "VARCHAR", "debtToEquityRatioTTM": "DOUBLE",
                             "operatingProfitMarginTTM": "DOUBLE", "interestCoverageRatioTTM": "DOUBLE",
                             "grossProfitMarginTTM": "DOUBLE", "netProfitMarginTTM": "DOUBLE",
                             "priceToEarningsRatioTTM": "DOUBLE"},
    "profile": {"symbol": "VARCHAR", "companyName": "VARCHAR", "exchange": "VARCHAR", "sector": "VARCHAR",
                "isActivelyTrading": "BOOLEAN"},
    "key_metrics": {"symbol": "VARCHAR", "marketCap": "DOUBLE", "dateEpoch": "INTEGER", "period": "VARCHAR"},
    "stock_eod": {"symbol": "VARCHAR", "date": "VARCHAR", "dateEpoch": "INTEGER", "adjClose": "DOUBLE",
                  "volume": "DOUBLE"},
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


def printed(label, sqls, out, row, tokens, want_sql):
    """label sent want_sql once and printed row's tokens in order on the line that names its symbol."""
    line = next((ln for ln in out.splitlines() if row["symbol"] in ln.split()), "")
    f = [] if [s.strip() for s in sqls] == [want_sql] else [f"{label} sent {len(sqls)} queries, not want_sql once"]
    return f + ([] if in_order(line, tokens) else [f"{label} printed {line!r}, want {tokens} in order"])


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
    return printed(label, runner.sqls, out.getvalue(), row, tokens, want_sql)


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
        return [f"{topic}: its SQL fails on the warehouse: {str(e).splitlines()[0]}"]
    f = [] if got == [row] else [f"{topic}: its SQL on the typed warehouse returned {got}, want [{row}]"]
    f += printed(f"{topic} in default mode", client.sqls, out, row, local_tokens, want_sql)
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


BRACE_MUTANTS = {
    "deleveraging": {
        **brace_mutants("{{r['de_change_pct']:>7.1f}}%"),
        "the alias that hid CURRENT_DATE": ("date AS fy_end\n", "date AS fy_end, date AS current_date\n"),
        "the text date compared with a timestamp": ("AND CAST(date AS DATE) >= CURRENT_DATE - INTERVAL 18 MONTH",
                                                    "AND date >= CURRENT_DATE - INTERVAL 18 MONTH"),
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


def listed(sym, sector="Technology", ttm=None, ratios=None, bars=(), fy_cap=False):
    """sym's NYSE profile row, its TTM rows (market cap 5e9) when given, an FY market cap row when fy_cap, and its
    stock_eod bars [(days back, adjClose, volume)]."""
    rows = [("profile", {"symbol": sym, "companyName": f"{sym} Inc", "exchange": "NYSE", "sector": sector,
                         "isActivelyTrading": True})]
    if ttm is not None:
        rows.append(("key_metrics_ttm", {"symbol": sym, "marketCap": 5e9, **ttm}))
    if ratios is not None:
        rows.append(("financial_ratios_ttm", {"symbol": sym, **ratios}))
    if fy_cap:
        rows.append(("key_metrics", {"symbol": sym, "marketCap": 5e9, "dateEpoch": utc_epoch(day(200)),
                                     "period": "FY"}))
    return rows + [("stock_eod", {"symbol": sym, "date": str(day(back)), "dateEpoch": utc_epoch(day(back)),
                                  "adjClose": px, "volume": vol}) for back, px, vol in bars]


def closes(points, vol=1e6):
    return [(back, px, vol) for back, px in points.items()]


QUALITY = {"returnOnEquityTTM": 0.20}, {"debtToEquityRatioTTM": 0.5, "grossProfitMarginTTM": 0.40}
VALUE = {"returnOnEquityTTM": 0.15}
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
    beta = tpm.ols_beta(PA, PB, first, last)
    la, lb = tpm.common_logs(PA, PB, first, last)
    spread = [x - beta * y for x, y in zip(la, lb)][-40:]
    return {"corr": tpm.Z.pearson(*rets), "beta": beta, "spread": spread[-1], "mean": tpm.Z.mean(spread),
            "std": statistics.stdev(spread), "z": tpm.Z.zscore(spread), "vol": tpm.spread_vol(PA, PB, first, last, beta)}


ZS, MP = pair_reference(100), pair_reference(110)
PAIR = {"sector": "Technology"}
PAIRS = sum((listed(s, bars=[((TODAY - d).days, px, 1e6) for d, px in px_by_day.items()], fy_cap=True)
             for s, px_by_day in (("PA", PA), ("PB", PB))), [])
# topic: (its lines, the rows its last query returns, the tokens main() prints on the first row's line)
DATED = {
    "quality-momentum": (
        listed("QMO", ttm=QUALITY[0], ratios=QUALITY[1], bars=closes({365: 50.0, 5: 75.0}))
        + listed("QST", ttm=QUALITY[0], ratios=QUALITY[1], bars=closes({365: 50.0, 20: 60.0})),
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
        sum((listed(s, ttm=VALUE, ratios={"priceToEarningsRatioTTM": pe, "debtToEquityRatioTTM": 0.5},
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
        [{"symbol_a": "PA", "symbol_b": "PB", **PAIR, "correlation": Near(ZS["corr"], 4), "common_days": 303}],
        ["PA", "PB", "Technology", "303"]),
    "pairs-zscore": (
        PAIRS,
        [{"sym_a": "PA", "sym_b": "PB", **PAIR, "corr": Near(round(ZS["corr"], 4), 3), "beta": Near(ZS["beta"], 3),
          "spread": Near(ZS["spread"], 4), "spread_mean": Near(ZS["mean"], 4), "spread_std": Near(ZS["std"], 4),
          "z_score": Near(ZS["z"], 3), "last_date": day(1)}],
        ["PA", "PB", "Technology"]),
    "pairs-multi-pair": (
        PAIRS,
        [{"sym_a": "PA", "sym_b": "PB", **PAIR, "corr": Near(round(MP["corr"], 4), 3), "beta": Near(MP["beta"], 3),
          "z_score": Near(MP["z"], 3), "spread_vol_ann": Near(MP["vol"], 4), "last_date": day(1),
          "price_a": Near(PA[day(1)], 2), "price_b": Near(PB[day(1)], 2)}],
        ["PA", "PB", "Technology"]),
}
# The date bounds each screen casts, one mutant each
CASTS = {"quality-momentum": 2, "price-momentum": 3, "relative-strength": 3, "value-momentum": 2,
         "volume-confirmed-momentum": 6, "oversold-quality": 1, "pairs-fundamentals": 1, "pairs-zscore": 2,
         "pairs-multi-pair": 2}
DATE_CAST = re.compile(r"CAST\(((?:\w+\.)?date) AS DATE\)")


@functools.cache
def dated_warehouse(topic):
    return typed_warehouse(DATED[topic][0])


# The pairs screens join each day's returns pairwise. Keyed on the day alone, the US leg's every pair of large caps
# a day ran out of 16 GB; keyed on the day and the sector, it runs. The rows are the same either way.
PAIR_TOPICS = ("pairs-fundamentals", "pairs-zscore", "pairs-multi-pair")
PAIR_KEYS = {"trade_date = trade_date", "sector = sector", "symbol < symbol"}
CROSS_SECTOR = "its returns self-join isn't keyed on the day and the sector"


def join_keys(con, sql):
    """The condition sets of the joins DuckDB plans for sql."""
    keys, todo = [], json.loads(con.execute(f"EXPLAIN (FORMAT json) {sql}").fetchall()[0][1])
    while todo:
        node = todo.pop()
        cond = node.get("extra_info", {}).get("Conditions")
        if cond:
            keys.append({cond} if isinstance(cond, str) else set(cond))
        todo += node.get("children", [])
    return keys


QUERIES = {"oversold-quality": 2}     # its TTM filter, then its RSI on the lines that pass
BIND = "values of type VARCHAR and"   # DuckDB's refusal of a text date against a DATE or TIMESTAMP
ANSWER = "its last query returned"


def dated_failures(topic, src):
    """topic's screen.py compiles; main() with --preset us sends SQL that runs on the typed warehouse, its last
    query returns the rows DATED wants, and it prints the first of them."""
    p = path(topic)
    bad = compiles(src, p)
    if bad:
        return bad
    _, want, tokens = DATED[topic]
    client = tdc.FakeClient(dated_warehouse(topic))
    try:
        out = wh.screen_main(wh.load(src, p), client, ["--preset", "us"])
    except duckdb.Error as e:
        return [f"{topic}: its SQL fails on the warehouse: {str(e).splitlines()[0]}"]
    except (Exception, SystemExit) as e:          # FakeClient exits on a ';' in the SQL
        return [f"error: {topic}: {type(e).__name__}: {e}"]
    if len(client.sqls) != QUERIES.get(topic, 1):
        return [f"{topic}: main sent {len(client.sqls)} queries, want {QUERIES.get(topic, 1)}"]
    got = tdc.FakeClient(dated_warehouse(topic)).query(client.sqls[-1])
    f = [] if got == want else [f"{topic}: its last query returned {got}, want {want}"]
    if topic in PAIR_TOPICS and PAIR_KEYS not in join_keys(dated_warehouse(topic), client.sqls[-1]):
        f.append(f"{topic}: {CROSS_SECTOR}")
    line = next((ln for ln in out.splitlines() if tokens[0] in ln.split()), "")
    return f + ([] if in_order(line, tokens) else [f"{topic} printed {line!r}, want {tokens} in order"])


def cast_mutants(text):
    """One mutant per line that casts the text date in a CURRENT_DATE bound: that line with the cast taken out,
    which must fail on the binder's refusal."""
    return {f"the cast taken out of {ln.strip()!r}": (ln, DATE_CAST.sub(r"\1", ln), BIND)
            for ln in text.splitlines(True) if DATE_CAST.search(ln) and "CURRENT_DATE" in ln}


NOW_15 = "WHERE CAST(date AS DATE) >= CURRENT_DATE - INTERVAL '15' DAY"
WIDER_NOW = {"the latest price read 25 days back": (NOW_15, NOW_15.replace("'15'", "'25'"), ANSWER)}
VOL_3M = "           AVG(CASE WHEN CAST(date AS DATE) >= CURRENT_DATE - INTERVAL '95' DAY"   # the SELECT's, not HAVING's
# The windows the screens' rows depend on, each widened: the SQL runs and returns other rows
DATED_MUTANTS = {
    "quality-momentum": WIDER_NOW,
    "price-momentum": WIDER_NOW,
    "relative-strength": WIDER_NOW,
    "value-momentum": WIDER_NOW,
    "volume-confirmed-momentum": {"the 3-month volume read 200 days back": (VOL_3M, VOL_3M.replace("95", "200"),
                                                                            ANSWER)},
    "oversold-quality": {"prices read 70 days back": ("(CURRENT_DATE - INTERVAL 35 DAY)",
                                                      "(CURRENT_DATE - INTERVAL 70 DAY)", ANSWER)},
    "pairs-multi-pair": {"spread vol over 40 days": ("ROWS BETWEEN 59 PRECEDING", "ROWS BETWEEN 39 PRECEDING",
                                                     ANSWER)},
}
for _t in PAIR_TOPICS:
    DATED_MUTANTS.setdefault(_t, {})["returns paired across sectors"] = (" AND a.sector = b.sector", "", CROSS_SECTOR)


def main():
    # (what, the source, its check, its mutants)
    groups = [(f"{t}/screen.py", read(path(t)), lambda s, t=t: brace_failures(t, s), BRACE_MUTANTS[t])
              for t in BRACE]
    groups += [(f"{HYQ}/screen.py", HYQ_SRC, hyq_failures, HYQ_MUTANTS),
               (f"{HYQ}/backtest.py", HYQ_BT_SRC, lambda s: hyq_failures(HYQ_SRC, s), HYQ_BT_MUTANTS)]
    dated = {t: read(path(t)) for t in DATED}
    casts = {t: len(cast_mutants(s)) for t, s in dated.items()}
    if casts != CASTS:
        print("test_screens: FAIL (date casts per screen:", casts, "; want", CASTS, ")")
        sys.exit(1)
    groups += [(f"{t}/screen.py", s, lambda s, t=t: dated_failures(t, s),
                {**cast_mutants(s), **DATED_MUTANTS.get(t, {})}) for t, s in dated.items()]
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
    print(f"test_screens: PASS ({4 + len(DATED)} screens, {sum(len(g[3]) for g in groups)} mutants caught)")


if __name__ == "__main__":
    main()
