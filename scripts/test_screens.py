#!/usr/bin/env python3
"""Offline check of four live screens that once stopped on a SyntaxError before running anything (no network).

deleveraging, revenue-accel and low-debt: each screen.py compiles, and its SQL for NSE runs on a warehouse built
from the data-explorer schema's column types (SCHEMA), returning the one line in it that passes. With --preset
india, main() in its default mode sends that SQL once and prints that row as a table row. With --cloud it sends
the Code Execution API one program and prints what the run printed; the program compiles and, run against a
stand-in cr_client, sends the same SQL and prints the row.

high-yield-quality: screen.py runs its backtest's own fetch and screen on the day it runs, with no price fetch
(the API answers an empty price window with no bytes). On a made-up NYSE warehouse on DAY its picks are NYSE_WANT:
yield from 4% to 15% inclusive, ROE over 8%, FCF over 0, D/E from 0 to under 2.0, payout over 0 and under 80% and
market cap over the floor, each table's latest non-null FY row dated 45 days or more before the day; a quarterly
row and a line on another exchange don't count. On AMEX, 32 passing lines give the top 30 by yield, ties to the
symbol whatever the insertion order (AMEX_WANT). An exchange with no lines gives none. main() prints AMEX_WANT
ranked, yields in percent and caps in billions, with the fetch's progress on stderr; --global runs too.

Each mutant of a screen, or of high-yield-quality's backtest.py, must fail a check by a wrong answer.

Usage:
    python scripts/test_screens.py [repo root]
"""
import contextlib
import io
import os
import re
import sys
from datetime import date, datetime, timedelta, timezone

import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import test_data_checks as tdc  # noqa: E402  (EmptyBytesClient)
import test_52wh_selection as wh  # noqa: E402  (bound, load)
import test_split_check as tsc  # noqa: E402  (fake_cr_client)
from cli_utils import EXCHANGE_PRESETS, get_mktcap_threshold  # noqa: E402
from data_utils import utc_epoch  # noqa: E402


_WAREHOUSES = {}            # each fixture built once: the checks and fake clients only read them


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


def run_main(mod, args):
    """mod.main() with args: (stdout, stderr)."""
    out, err, argv, sys.argv = io.StringIO(), io.StringIO(), sys.argv, ["screen.py", *args]
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            mod.main()
    finally:
        sys.argv = argv
    return out.getvalue(), err.getvalue()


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


TODAY = datetime.now(timezone.utc).date()
INDIA = EXCHANGE_PRESETS["india"]["exchanges"]   # not the default leg, and a floor of its own
# topic: (the row its SQL returns on SCREENS_WAREHOUSE, its table row's tokens in default mode, the --cloud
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
# The warehouse's types for each column the three screens read (the data-explorer schema, 10 Dec 2026)
SCHEMA = {
    "financial_ratios": {"symbol": "VARCHAR", "debtToEquityRatio": "DOUBLE", "date": "VARCHAR", "period": "VARCHAR"},
    "income_statement": {"symbol": "VARCHAR", "revenue": "DOUBLE", "dateEpoch": "INTEGER", "period": "VARCHAR"},
    "key_metrics_ttm": {"symbol": "VARCHAR", "returnOnEquityTTM": "DOUBLE", "marketCap": "DOUBLE",
                        "freeCashFlowYieldTTM": "DOUBLE"},
    "financial_ratios_ttm": {"symbol": "VARCHAR", "debtToEquityRatioTTM": "DOUBLE",
                             "operatingProfitMarginTTM": "DOUBLE", "interestCoverageRatioTTM": "DOUBLE"},
    "profile": {"symbol": "VARCHAR", "companyName": "VARCHAR", "exchange": "VARCHAR", "sector": "VARCHAR",
                "isActivelyTrading": "BOOLEAN"},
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


def screens_warehouse():
    """SCHEMA's tables, empty but for SCREEN_ROWS (built once: the checks only read it)."""
    if "screens" not in _WAREHOUSES:
        con = _WAREHOUSES["screens"] = duckdb.connect()
        for t, cols in SCHEMA.items():
            con.execute(f"CREATE TABLE {t}({', '.join(f'{c} {ty}' for c, ty in cols.items())})")
        for t, row in SCREEN_ROWS:
            con.execute(f"INSERT INTO {t} ({', '.join(row)}) VALUES ({', '.join('?' * len(row))})", list(row.values()))
    return _WAREHOUSES["screens"]


def row_line(out, symbol):
    return next((ln for ln in out.splitlines() if symbol in ln.split()), "")


def brace_failures(topic, src):
    """topic's screen.py compiles; default mode and --cloud each send build_screen_sql's SQL and print the row."""
    p = path(topic)
    bad = compiles(src, p)
    if bad:
        return bad
    row, local_tokens, cloud_tokens = BRACE[topic]
    try:
        mod = wh.load(src, p)
        want_sql = mod.build_screen_sql(INDIA, get_mktcap_threshold(INDIA)).strip()
        client = RowClient(row)
        mod.CetaResearch = lambda **_kw: client
        out, _ = run_main(mod, ["--preset", "india"])

        sender = CodeClient()
        mod.CetaResearch = lambda **_kw: sender
        with tsc.fake_cr_client(sender):
            cloud_out, _ = run_main(mod, ["--preset", "india", "--cloud"])
    except (Exception, SystemExit) as e:
        return [f"error: {topic}: {type(e).__name__}: {e}"]
    f = []
    try:
        cur = screens_warehouse().execute(want_sql)
        got = [dict(zip([c[0] for c in cur.description], r)) for r in cur.fetchall()]
    except duckdb.Error as e:
        return [f"{topic}: its SQL fails on the warehouse's column types: {str(e).splitlines()[0]}"]
    if got != [row]:
        f.append(f"{topic}: its SQL on the typed warehouse returned {got}, want [{row}]")
    if [s.strip() for s in client.sqls] != [want_sql]:
        f.append(f"{topic}: default mode sent {len(client.sqls)} queries, not its build_screen_sql for NSE once")
    if not in_order(row_line(out, row["symbol"]), local_tokens):
        f.append(f"{topic}: default mode printed {row_line(out, row['symbol'])!r}, want {local_tokens} in order")
    if CodeClient.STDOUT not in cloud_out:
        f.append(f"{topic}: --cloud didn't print the run's stdout")
    if len(sender.codes) != 1:
        return f + [f"{topic}: --cloud sent {len(sender.codes)} programs, want 1"]
    code = sender.codes[0]
    bad = compiles(code, f"{topic} --cloud program")
    if bad:
        return f + bad
    runner = RowClient(row)
    out, saved = io.StringIO(), list(sys.path)
    try:
        with tsc.fake_cr_client(runner), contextlib.redirect_stdout(out):
            exec(compile(code, f"{topic} --cloud program", "exec"), {"__name__": "__main__"})
    except Exception as e:
        return f + [f"error: {topic} --cloud program: {type(e).__name__}: {e}"]
    finally:
        sys.path[:] = saved
    if [s.strip() for s in runner.sqls] != [want_sql]:
        f.append(f"{topic}: the --cloud program sent {len(runner.sqls)} queries, not its build_screen_sql once")
    if not in_order(row_line(out.getvalue(), row["symbol"]), cloud_tokens):
        f.append(f"{topic}: the --cloud program printed {out.getvalue()!r}, want {cloud_tokens} in order")
    return f


DROP_CLOUD_OUT = ('print(result.get("stdout", ""))', 'print("")')
BRACE_MUTANTS = {
    "deleveraging": {
        "the lone brace back": (":>7.1f}}%  {{r['de_prior']", ":>7.1f}%  {{r['de_prior']"),
        "the --cloud program sends other SQL": ("cr.query('''{sql}''')", "cr.query('''{sql[:-9]}''')"),
        "the --cloud row's change to 2 places": (":>7.1f}}%  {{r['de_prior']", ":>7.2f}}%  {{r['de_prior']"),
        "the --cloud run's stdout dropped": DROP_CLOUD_OUT,
        "the alias that hid CURRENT_DATE": ("date AS fy_end\n", "date AS fy_end, date AS current_date\n"),
        "the text date compared with a timestamp": ("AND CAST(date AS DATE) >= CURRENT_DATE - INTERVAL 18 MONTH",
                                                    "AND date >= CURRENT_DATE - INTERVAL 18 MONTH"),
        "the prior year read 18 months back": ("CURRENT_DATE - INTERVAL 12 MONTH", "CURRENT_DATE - INTERVAL 18 MONTH"),
    },
    "revenue-accel": {
        "the lone brace back": ("growth={{r.get('growth_pct',0):.1f}}%", "growth={{r.get('growth_pct',0):.1f}%"),
        "the --cloud program sends other SQL": ("cr.query('''{sql}'''", "cr.query('''{sql[:-9]}'''"),
        "the --cloud row's growth to 2 places": ("growth={{r.get('growth_pct',0):.1f}}%",
                                                 "growth={{r.get('growth_pct',0):.2f}}%"),
        "the --cloud run's stdout dropped": DROP_CLOUD_OUT,
        "deceleration picked": ("WHERE rc.growth_current > rc.growth_prior", "WHERE rc.growth_current < rc.growth_prior"),
    },
    "low-debt": {
        "the lone brace back": ("ROE={{r.get('roe_pct',0):.1f}}%", "ROE={{r.get('roe_pct',0):.1f}%"),
        "the --cloud program sends other SQL": ("cr.query('''{sql}'''", "cr.query('''{sql[:-9]}'''"),
        "the --cloud row's ROE to 2 places": ("ROE={{r.get('roe_pct',0):.1f}}%", "ROE={{r.get('roe_pct',0):.2f}}%"),
        "the --cloud run's stdout dropped": DROP_CLOUD_OUT,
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
AMEX_LINES = {f"A{i:02d}": [(180, {"y": round(0.10 - 0.001 * i, 3) if i < 29 else 0.05})] for i in range(32)}
NYSE_WANT = [("Y15", 0.15, 5e9), ("EDGE45", 0.08, 5e9), ("NULLY", 0.075, 5e9), ("LATE", 0.07, 5e9),
             ("DE0", 0.065, 5e9), ("Y04", 0.04, 5e9)]
AMEX_WANT = [(f"A{i:02d}", round(0.10 - 0.001 * i, 3) if i < 29 else 0.05, 5e9) for i in range(30)]


def warehouse(day):
    """profile, the three FY tables and one stock_eod bar a line, the rows dated back from day."""
    if day in _WAREHOUSES:
        return _WAREHOUSES[day]
    con = _WAREHOUSES[day] = duckdb.connect()
    con.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR)")
    con.execute("CREATE TABLE financial_ratios(symbol VARCHAR, dividendYield DOUBLE, dividendPayoutRatio DOUBLE, "
                "debtToEquityRatio DOUBLE, dateEpoch INTEGER, period VARCHAR)")
    con.execute("CREATE TABLE key_metrics(symbol VARCHAR, marketCap DOUBLE, returnOnEquity DOUBLE, "
                "dateEpoch INTEGER, period VARCHAR)")
    con.execute("CREATE TABLE cash_flow_statement(symbol VARCHAR, freeCashFlow DOUBLE, dateEpoch INTEGER, "
                "period VARCHAR)")
    con.execute("CREATE TABLE stock_eod(symbol VARCHAR, date VARCHAR, dateEpoch INTEGER, adjClose DOUBLE, "
                "volume DOUBLE)")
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
    today = datetime.now(timezone.utc).date()
    clients = []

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
        mod.CetaResearch = lambda **_kw: client(today)
        out, err = run_main(mod, ["--exchange", "AMEX"])
        world, _ = run_main(mod, ["--global"])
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
        f.append("the screen fetched prices: an empty price window comes back as no bytes")
    want = [(str(i), s, f"{y * 100:.2f}", "5.00") for i, (s, y, _) in enumerate(AMEX_WANT, 1)]
    if ranked(out) != want:
        f.append(f"main --exchange AMEX printed {ranked(out)}, want {want}")
    if "Signal: yield 4% to 15%" not in out or "Fetching" in out or "Fetching financial ratios" not in err:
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


def main():
    # (what, the source, its check, its mutants)
    groups = [(f"{t}/screen.py", read(path(t)), lambda s, t=t: brace_failures(t, s), BRACE_MUTANTS[t])
              for t in BRACE]
    groups += [(f"{HYQ}/screen.py", HYQ_SRC, hyq_failures, HYQ_MUTANTS),
               (f"{HYQ}/backtest.py", HYQ_BT_SRC, lambda s: hyq_failures(HYQ_SRC, s), HYQ_BT_MUTANTS)]
    survived, errored = [], []
    for what, text, check, mutants in groups:
        base = check(text)
        if base:
            print(f"test_screens: FAIL ({what})", base)
            sys.exit(1)
        for name, (old, new) in mutants.items():
            if text.count(old) != 1:
                print(f"test_screens: FAIL (mutant anchor not unique in {what}: {name})")
                sys.exit(1)
            got = check(text.replace(old, new))
            if not got:
                survived.append(f"{what}: {name}")
            elif all(x.startswith("error:") for x in got):
                errored.append(f"{what}: {name}")
    if survived or errored:
        print("test_screens: FAIL (mutants survived:", survived, "; caught only by an error:", errored, ")")
        sys.exit(1)
    print(f"test_screens: PASS (4 screens, {sum(len(g[3]) for g in groups)} mutants caught)")


if __name__ == "__main__":
    main()
