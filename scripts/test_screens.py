#!/usr/bin/env python3
"""Offline check of twenty live screens that once stopped before printing a row (no network).

deleveraging's, cyclical-timing's, low-debt's and graham-net-net's screens run their backtests' own fetch and
screen now: scripts/test_screen_parity.py checks them.

revenue-accel: its screen.py compiles, and its SQL for NSE runs on a warehouse built
from the data-explorer schema's column types (SCHEMA), returning the one line in it that passes. With --preset
india, main() sends that SQL once and prints that row as a table row.

stock-split: with --min-ratio alone, main() prints the row in the columns its query returns.

high-yield-quality: screen.py runs its backtest's own fetch and screen on the day it runs, and reads no prices.
On a made-up NYSE warehouse on DAY its picks are NYSE_WANT: yield from 4% to 15% inclusive, ROE over 8%, FCF over
0, D/E from 0 to under 2.0, payout over 0 and under 80% and market cap over the floor, each table's latest
non-null FY row public by the day (a US row's filing date, or 105 days without one); a quarterly row and a line on
another exchange don't count.
On AMEX, 32 passing lines give the top 30 by yield, ties to the symbol whatever the insertion order (AMEX_WANT).
An exchange with no lines gives none. main() prints AMEX_WANT ranked, yields in percent and caps in billions, with
the fetch's progress on stderr; --global runs too.

Nine screens bound stock_eod's text date by CURRENT_DATE (DATED): quality-momentum, price-momentum,
relative-strength, value-momentum, volume-confirmed-momentum, oversold-quality, pairs-fundamentals, pairs-zscore and
pairs-multi-pair. With --preset us, main() sends SQL that runs on the typed warehouse, its last query returns the
rows DATED wants, and it prints the first of them. The pairs' figures come from pair_reference, built on the pairs
tests' own arithmetic, and their returns pair only within a sector. Each date cast taken out (CASTS per screen)
must fail on the binder's refusal; each widened window and the cross-sector join must change the
rows.

Eight screens named a column or table the warehouse doesn't hold (NAMED): 52-week-low, etf-concentration,
industry-leader, fcf-compounders, price-to-book, small-value, pead and pre-earnings. Each runs the
same way with --preset us (pre-earnings with --category habitual_beater too), its last query returns the rows NAMED
wants, and it prints each of its token lines, a missing value as N/A. fcf-compounders reads the six latest FY
filings: five changes, four of them growth, every FCF over 0. Each fixed name put back (MOVED, one mutant a line)
must fail on the binder's refusal; each rule loosened must change the rows printed.

Six of them list ordinary shares only, by data_utils' screen_ordinary_sql (universe rules sr-1): small-value,
price-to-book, industry-leader, 52-week-low, pead and etf-concentration. Each one's warehouse also
holds six lines that pass its screen ahead of its picks and aren't ordinary shares (odd_kinds: a warrant, a
preferred, a SPAC unit, a SPAC right, a fund and CHKEL, a warrant only the hand list names): its rows stay as above,
and no line main() prints names one. industry-leader's Gold reaches three lines and 5% growth only with them;
small-value lists an ADR, which stays. pead with --global also lists PD7, a surprise whose line has no profile row.
Each place a screen applies the rule, taken out, must fail.

industry-leader, price-to-book, small-value, 52-week-low, pead and etf-concentration also list only lines traded on
the 14 days to today, by data_utils' screen_traded_sql, and a line with no such bar is no candidate, so the next line
takes its place (UNTRADED). In industry-leader's Banks, OLDB, a renamed company's old line with the most revenue,
ranks nowhere and counts in no average; Coal reaches three lines and Rail 5% growth only with their old lines.
price-to-book's cheapest lines (OLDPB, FAR at 15 days back, VOL0 and PX0) stay out of its 30, which NEAR at 12 days
back joins; small-value's cheapest, SVOLD, stays out. 52-week-low's line nearest its low, LOWOLD, last traded 14 days
back, the first day outside the window; etf-concentration's least held, ETOLD, and pead's largest beat, PDOLD, 60
days back. Each stays out, PDOLD with --global too, where PD7 lists by its bar alone. Each call taken out must fail,
pead's under --global as well.

price-to-book and small-value (BOOK_CHECKED) also drop a line any profile row of which, on any exchange, is in the
Shell Companies industry (SHL1, SHL2), and a line whose P/B times the equity on its latest balance sheet is under a
tenth or over ten times its market cap, where that equity is over 0, the cap is over 0 and a profile row of the line
has the sheet's currency (BAND_OUT). The latest sheet is picked before it is tested, and an FY row wins a same-day
tie with a quarter, then the earlier period, the larger equity and the first currency; a line with no such sheet, a ratio of 0.1 or 10 on the dot, a sheet in another currency, a
latest sheet with no equity, NaN equity, no currency, a blank currency, equity of 0 or under, or a profile row with
no currency stays (BAND_IN, BAND_KEPT), and so does a ratio on 0.1 or 10 in decimals that floating point puts a hair
outside. Eighteen kept lines push price-to-book's fillers PBF09 to PBF27 out of its 30. Both screens also run with
--global and list the same rows. Each call taken out must fail, and so must each data_utils mutant (BAND_MUTANTS),
run through both screens, the helpers' guards on bad column names (BAD_COLUMNS) and the band's lines it can't test
(BAND_EDGES).

Each mutant of a screen, or of high-yield-quality's backtest.py, must fail a check by a wrong answer.

Usage:
    python scripts/test_screens.py [repo root]
"""
import contextlib
import functools
import io
import math
import os
import re
import statistics
import sys
from datetime import date, datetime, timedelta, timezone

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import test_data_checks as tdc  # noqa: E402  (FakeClient, EmptyBytesClient)
import test_52wh_selection as wh  # noqa: E402  (bound, load, screen_main)
from bulk_rows import insert_rows  # noqa: E402
import pairs_math as pm  # noqa: E402  (the pairs tests' arithmetic)
from cli_utils import EXCHANGE_PRESETS, get_mktcap_threshold  # noqa: E402
from campaign_fixture import odd_kinds  # noqa: E402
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
    """Stands in for CetaResearch: query returns the canned row and records the SQL."""

    def __init__(self, row):
        self.row, self.sqls = row, []

    def query(self, sql, **_kw):
        self.sqls.append(sql)
        return [dict(self.row)]


INDIA = EXCHANGE_PRESETS["india"]["exchanges"]   # not the default leg, and a floor of its own
# topic: (the row its SQL returns on screens_warehouse(), its table row's tokens)
BRACE = {
    "revenue-accel": (
        {"exchange": "NSE", "symbol": "RAC", "companyName": "Accel Co", "sector": "Technology", "growth_pct": 12.0,
         "prior_growth_pct": 8.0, "acceleration_ppt": 4.0, "roe_pct": 18.0, "de_ratio": 0.45, "mktcap_b": 25.0},
        ["RAC", "Accel Co", "Technology", "12.0%", "8.0%", "+4.0pp", "18.0%", "0.45", "25.00B"]),
}
# The warehouse's types for each column the screens read (the data-explorer schema, 10 and 11 Dec 2026)
SCHEMA = {
    "income_statement": {"symbol": "VARCHAR", "revenue": "DOUBLE", "netIncome": "DOUBLE", "grossProfit": "DOUBLE",
                         "date": "VARCHAR", "dateEpoch": "INTEGER", "period": "VARCHAR"},
    "balance_sheet": {"symbol": "VARCHAR", "totalAssets": "DOUBLE", "totalCurrentAssets": "DOUBLE",
                      "totalCurrentLiabilities": "DOUBLE", "longTermDebt": "DOUBLE",
                      "totalStockholdersEquity": "DOUBLE", "dateEpoch": "INTEGER", "period": "VARCHAR",
                      "reportedCurrency": "VARCHAR"},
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
                "isEtf": "BOOLEAN", "isAdr": "BOOLEAN", "isin": "VARCHAR", "currency": "VARCHAR", "cik": "VARCHAR",
                "country": "VARCHAR", "fetchedAtEpoch": "BIGINT"},
    "key_metrics": {"symbol": "VARCHAR", "marketCap": "DOUBLE", "returnOnEquity": "DOUBLE", "date": "VARCHAR",
                    "dateEpoch": "INTEGER", "period": "VARCHAR"},
    "stock_eod": {"symbol": "VARCHAR", "date": "VARCHAR", "dateEpoch": "INTEGER", "close": "DOUBLE",
                  "adjClose": "DOUBLE", "volume": "DOUBLE"},
    "forex_prices_daily": {"symbol": "VARCHAR", "dateEpoch": "INTEGER", "close": "DOUBLE"},
    "etf_holder": {"symbol": "VARCHAR", "asset": "VARCHAR", "weightPercentage": "DOUBLE"},
    "earnings_surprises": {"symbol": "VARCHAR", "date": "VARCHAR", "epsActual": "DOUBLE", "epsEstimated": "DOUBLE"},
    "earnings_calendar": {"symbol": "VARCHAR", "date": "VARCHAR", "epsEstimated": "DOUBLE"},
}
# (table, row): one line for each screen on NSE today, each passing its own screen only
SCREEN_ROWS = [
    ("income_statement", {"symbol": "RAC", "revenue": 100.0, "dateEpoch": utc_epoch(TODAY - timedelta(days=800)),
                          "period": "FY"}),
    ("income_statement", {"symbol": "RAC", "revenue": 108.0, "dateEpoch": utc_epoch(TODAY - timedelta(days=435)),
                          "period": "FY"}),
    ("income_statement", {"symbol": "RAC", "revenue": 120.96, "dateEpoch": utc_epoch(TODAY - timedelta(days=70)),
                          "period": "FY"}),
    ("key_metrics_ttm", {"symbol": "RAC", "returnOnEquityTTM": 0.18, "marketCap": 25e9}),
    ("financial_ratios_ttm", {"symbol": "RAC", "debtToEquityRatioTTM": 0.45}),
] + [("profile", {"symbol": r["symbol"], "companyName": r["companyName"], "exchange": "NSE", "sector": r["sector"],
                  "isActivelyTrading": True}) for r, _ in BRACE.values()]


def create(con, table):
    """table, empty, its columns typed as SCHEMA types them."""
    con.execute(f"CREATE TABLE {table}({', '.join(f'{c} {ty}' for c, ty in SCHEMA[table].items())})")


def typed_warehouse(rows):
    """SCHEMA's tables, empty but for rows [(table, row)], with CURRENT_DATE taken in UTC like TODAY."""
    con = duckdb.connect()
    con.execute("SET TimeZone = 'UTC'")
    for t, row in rows:
        assert row.keys() <= SCHEMA[t].keys(), f"{t} has no column {row.keys() - SCHEMA[t].keys()}"
    for t, cols in SCHEMA.items():
        create(con, t)
        insert_rows(con, t, [tuple(row.get(c) for c in cols) for table, row in rows if table == t])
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


def brace_failures(topic, src):
    """topic's screen.py compiles; its SQL runs on the typed warehouse; main() sends it and prints the row."""
    p = path(topic)
    bad = compiles(src, p)
    if bad:
        return bad
    row, tokens = BRACE[topic]
    client = RowClient(row)
    try:
        mod = wh.load(src, p)
        want_sql = mod.build_screen_sql(INDIA, get_mktcap_threshold(INDIA)).strip()
        out = wh.screen_main(mod, client, ["--preset", "india"])
    except (Exception, SystemExit) as e:
        return [f"error: {topic}: {type(e).__name__}: {e}"]
    try:
        got = tdc.FakeClient(screens_warehouse()).query(want_sql)
    except (duckdb.Error, SystemExit) as e:      # FakeClient exits on a ';' in the SQL
        return sql_failed(topic, e)
    f = [] if got == [row] else [f"{topic}: its SQL on the typed warehouse returned {got}, want [{row}]"]
    return f + printed(topic, client.sqls, out, tokens, want_sql)


DATE_CAST = re.compile(r"CAST\(((?:\w+\.)?date) AS DATE\)")
BIND = "values of type VARCHAR and"   # DuckDB's refusal of a text date against a DATE or TIMESTAMP


def cast_mutants(text):
    """One mutant per line that casts the text date in a CURRENT_DATE bound, or in one named {since}: that line with the cast taken out,
    which must fail on the binder's refusal."""
    return {f"the cast taken out of {ln.strip()!r}": (ln, DATE_CAST.sub(r"\1", ln), BIND)
            for ln in text.splitlines(True) if DATE_CAST.search(ln) and ("CURRENT_DATE" in ln or "{since}" in ln)}


BRACE_MUTANTS = {
    "revenue-accel": {
        "deceleration picked": ("WHERE rc.growth_current > rc.growth_prior", "WHERE rc.growth_current < rc.growth_prior"),
    },
}


# ---------------------------------------------------------------- stock-split
SPLIT_ROW = {"symbol": "SPL", "split_date": "2026-12-01", "split_desc": "3-for-1", "split_ratio": 3.0, "mktcap_bn": 5.1}


def split_failures(src):
    client = RowClient(SPLIT_ROW)
    try:
        out = wh.screen_main(wh.load(src, path("stock-split")), client, ["--min-ratio", "2.0"])
    except Exception as e:
        return [f"stock-split --min-ratio: {type(e).__name__}: {e}"]
    return shown("stock-split --min-ratio", out, ["SPL", "2026-12-01", "3-for-1", "3.0", "$5.1"])


SPLIT_MUTANTS = {"the columns picked by --min-mktcap alone": ("    if advanced:\n        headers",
                                                             "    if args.min_mktcap:\n        headers")}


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
    "FILED": [(60, {"y": 0.078, "filed": 0})],          # filed on the day: readable, 60 days after its period end
    "FILEL": [(60, {"y": 0.079, "filed": -1})],         # filed the day after: not yet
    "EDGE105": [(105, {"y": 0.08})],                    # a US row with no filing date, 105 days old: readable
    "EDGE104": [(104, {"y": 0.085})],                   # 104 days old: not yet
    "NULLY": [(120, {"y": None}), (400, {"y": 0.075, "cap": 2e9})],   # yield from its older row, cap from its newer
}
QUARTERLY = "QTR"           # a passing NYSE line whose only financial_ratios row is a Q4
OTHER = "OTH"               # a passing NASDAQ line
AMEX_Y = [round(0.10 - 0.001 * i, 3) if i < 29 else 0.05 for i in range(32)]   # A29, A30 and A31 tie at 30th
AMEX_LINES = {f"A{i:02d}": [(180, {"y": y})] for i, y in enumerate(AMEX_Y)}
NYSE_WANT = [("Y15", 0.15, 5e9), ("EDGE105", 0.08, 5e9), ("FILED", 0.078, 5e9), ("NULLY", 0.075, 5e9),
             ("LATE", 0.07, 5e9), ("DE0", 0.065, 5e9), ("Y04", 0.04, 5e9)]
AMEX_WANT = [(f"A{i:02d}", y, 5e9) for i, y in enumerate(AMEX_Y[:30])]


@functools.cache
def warehouse(day):
    """profile, the three FY tables, an income row a period with its filing date (none unless "filed" gives its days
    back from day), and one stock_eod bar a line, the rows dated back from day."""
    con = duckdb.connect()
    con.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR)")
    con.execute("CREATE TABLE financial_ratios(symbol VARCHAR, dividendYield DOUBLE, dividendPayoutRatio DOUBLE, "
                "debtToEquityRatio DOUBLE, dateEpoch INTEGER, period VARCHAR)")
    con.execute("CREATE TABLE key_metrics(symbol VARCHAR, marketCap DOUBLE, returnOnEquity DOUBLE, "
                "dateEpoch INTEGER, period VARCHAR)")
    con.execute("CREATE TABLE cash_flow_statement(symbol VARCHAR, freeCashFlow DOUBLE, dateEpoch INTEGER, "
                "period VARCHAR)")
    con.execute("CREATE TABLE income_statement(symbol VARCHAR, date VARCHAR, dateEpoch INTEGER, filingDate VARCHAR, "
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
            filed = str(day - timedelta(days=v["filed"])) if "filed" in v else None
            con.execute("INSERT INTO income_statement VALUES (?, ?, ?, ?, 'FY')",
                        [s, str(day - timedelta(days=back)), e, filed])
        con.execute("INSERT INTO stock_eod VALUES (?, ?, ?, 100.0, 100.0, 1e6)", [s, str(day), utc_epoch(day)])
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
    "no filing lag": ("FROM ratios_cache WHERE avail_epoch <= ?", "FROM ratios_cache WHERE filing_epoch <= ?"),
    "a row public on the day not read": ("FROM ratios_cache WHERE avail_epoch <= ?",
                                         "FROM ratios_cache WHERE avail_epoch < ?"),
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
        rows.append(("key_metrics", {"symbol": sym, "marketCap": 5e9, "date": str(day(200)),
                                     "dateEpoch": utc_epoch(day(200)), "period": "FY"}))
    return rows + eod(sym, bars)


def eod(sym, bars):
    """sym's stock_eod bars [(days back, adjClose, volume)]."""
    return [("stock_eod", {"symbol": sym, "date": str(day(back)), "dateEpoch": utc_epoch(day(back)),
                           "close": px, "adjClose": px, "volume": vol}) for back, px, vol in bars]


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


def beside(freq, other):
    """Two lines' closes on PA's days. The first one's return is a sine of its own frequency, so it moves with no other
    line here; the second's is other(i, that return) on bar i."""
    a, b, two = {}, {}, [30.0, 30.0]
    for i, d in enumerate(sorted(PA)):
        ra = 0.01 * math.sin(freq * i) if i else 0.0
        two = [two[0] * (1 + ra), two[1] * (1 + (other(i, ra) if i else 0.0))]
        a[d], b[d] = two
    return a, b


LAST_BAR = len(PA) - 1
# Pairs no screen may list, each ending on a move apart, so its z-score passes: 0.997 correlated; the same return on
# 285 of 302 bars, at 0.9; two lines of one company at 0.95; a line whose price is frozen
NEAR_ONE = beside(1.1, lambda i, r: r + (0.005 if i == LAST_BAR else 0.0003 * (-1) ** i))
SAME_DAYS = beside(1.7, lambda i, r: r + (0.02 if i == LAST_BAR else 0.012 * (-1) ** (i // 19) if i % 19 == 0 else 0.0))
COMPANY = beside(2.3, lambda i, r: r + (0.02 if i == LAST_BAR else 0.002 * (-1) ** i))
FROZEN = ({d: 20.0 for d in PA}, beside(2.9, lambda i, r: r)[0])
# None of PA's company's other lines may stand for it: P, a shorter ticker with ten bars, too few to pair; O, a shorter
# one that stopped trading 20 days ago; OA, first of its length and hardly traded.
# PA and PB in Technology; PC in Energy on PB's closes, which a pair across sectors would rank first
PAIRS = sum((listed(s, sector=sector, bars=[((TODAY - d).days, px, 1.0 if s == "OA" else 1e6)
                                             for d, px in px_by_day.items()],
                    fy_cap=True, country="US", currency="USD", industry="Software", isin=f"US{s}", cik=cik)
             for s, sector, px_by_day, cik in (
                 ("PA", "Technology", PA, "55"), ("P", "Technology", dict(sorted(PA.items())[-10:]), "55"),
                 ("O", "Technology", {d: px for d, px in PA.items() if d <= day(20)}, "55"), ("OA", "Technology", PA, "55"),
                 ("PB", "Technology", PB, None), ("PC", "Energy", PB, None),
                 ("NA", "Technology", NEAR_ONE[0], None), ("NB", "Technology", NEAR_ONE[1], None),
                 ("SA", "Technology", SAME_DAYS[0], None), ("SB", "Technology", SAME_DAYS[1], None),
                 ("CA", "Technology", COMPANY[0], "0077"), ("CB", "Technology", COMPANY[1], "77"),
                 ("FA", "Technology", FROZEN[0], None), ("FB", "Technology", FROZEN[1], None))), [])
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
    "pairs-screening": (
        PAIRS,
        [{"symbol_a": "PA", "symbol_b": "PB", "sector": "Technology", "industry_a": "Software", "industry_b": "Software",
          "same_industry": True, "correlation": Near(ZS["corr"], 4), "common_days": 303, "mktcap_a_bn": 5.0,
          "mktcap_b_bn": 5.0, "mktcap_ratio": 1.0}],
        ["PA", "PB", "Software", "1.0x"]),
}
# pairs-screening --universe: PC, and the Technology lines less CB, O and OA, whose companies CA and PA stand for
PAIRS_UNIVERSE = ([{"sector": "Technology", "stocks": 10}, {"sector": "Energy", "stocks": 1}], ["Technology", "10"])
# The date bounds each screen casts, one mutant each
CASTS = {"quality-momentum": 2, "price-momentum": 3, "relative-strength": 3, "value-momentum": 2,
         "volume-confirmed-momentum": 6, "oversold-quality": 1, "pairs-fundamentals": 1, "pairs-zscore": 2,
         "pairs-multi-pair": 2}
# oversold-quality: its TTM filter, then its RSI on the lines that pass; the pairs screens: each company's other lines first
QUERIES = {"oversold-quality": 2, "pairs-fundamentals": 2, "pairs-zscore": 2, "pairs-multi-pair": 2, "pairs-screening": 2}
ARGS = {"pairs-screening": ["--sector", "Technology"], "pre-earnings": ["--preset", "us", "--category", "habitual_beater"]}
ANSWER = "its last query returned"
BINDER = "Binder Error"     # DuckDB's refusal of a column or table the warehouse doesn't hold


@functools.lru_cache(maxsize=1)     # main() checks one screen at a time: keep only its connection open
def run_warehouse(topic):
    return typed_warehouse(RUNS[topic][0])


@functools.cache
def topic_backtest(topic):
    return wh.load(read(path(topic, "backtest.py")), path(topic, "backtest.py"))


def load_screen(topic, src, du=None):
    """topic's screen.py from src, its backtest.py bound as `backtest` and du, when given, as `data_utils`."""
    own = wh.bound("backtest", topic_backtest(topic)) if os.path.exists(path(topic, "backtest.py")) else contextlib.nullcontext()
    with own, (wh.bound("data_utils", du) if du else contextlib.nullcontext()):
        return wh.load(src, path(topic))


def run_failures(topic, src, args=None, answer=None, du=None):
    """topic's screen.py against RUNS[topic] (the module docstring says what that checks), run with args (else
    ARGS[topic] or --preset us) and du as its data_utils when given; answer replaces RUNS[topic]'s rows and token
    lines."""
    p = path(topic)
    bad = compiles(src, p)
    if bad:
        return bad
    want, tokens = answer or RUNS[topic][1:]
    client = tdc.FakeClient(run_warehouse(topic))
    try:
        out = wh.screen_main(load_screen(topic, src, du), client, args or ARGS.get(topic, ["--preset", "us"]))
    except duckdb.Error as e:
        return sql_failed(topic, e)
    except (Exception, SystemExit) as e:          # FakeClient exits on a ';' in the SQL
        return [f"error: {topic}: {type(e).__name__}: {e}"]
    if len(client.sqls) != QUERIES.get(topic, 1):
        return [f"{topic}: main sent {len(client.sqls)} queries, want {QUERIES.get(topic, 1)}"]
    got = tdc.FakeClient(run_warehouse(topic)).query(client.sqls[-1])
    f = [] if got == want else [f"{topic}: {ANSWER} {got}, want {want}"]
    words = set(out.split())
    f += [f"{topic} printed a line that isn't an ordinary share: {s}" for s in sorted(ODD.get(topic, ()))
          if s in words]
    f += [f"{topic} printed a line with no traded bar: {s}" for s in sorted(UNTRADED.get(topic, ())) if s in words]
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


def low_line(sym, now, ttm, ratios=None, last_back=2, **profile):
    """sym, a Piotroski 9 whose 52-week low is 50 (300 days back), closing at `now` last_back days back."""
    return ([fy(t, sym, back, **cols) for t, back, cols in F9]
            + listed(sym, ttm=ttm, ratios=ratios, bars=closes({300: 50.0, 100: 70.0, last_back: now}), **profile))


def held(asset, n, weight):
    """asset held at weight (%) by n ETFs."""
    return [("etf_holder", {"symbol": f"ETF{i}", "asset": asset, "weightPercentage": weight}) for i in range(n)]


TRADED = [(2, 100.0, 1e6)]     # a traded bar 2 days back: the line passes screen_traded_sql
STALE = [(60, 100.0, 1e6)]     # a renamed company's old line, its last bar 60 days back
BAND_CAP = 1.5e9                # inside small-value's US bounds (50M to 2B) and over price-to-book's 1B floor
NEW, OLD = 30, 400              # days back of a line's latest balance sheet and an older one


def sheet(sym, back, equity, currency="USD", period="FY"):
    """sym's balance_sheet row filed `back` days ago."""
    return "balance_sheet", {"symbol": sym, "dateEpoch": utc_epoch(day(back)), "period": period,
                             "totalStockholdersEquity": equity, "reportedCurrency": currency}


def book(pb, ratio):
    """The equity at which a P/B of pb is `ratio` times BAND_CAP over that equity."""
    return ratio * BAND_CAP / pb


def band_line(sym, pb, sheets=(), bars=TRADED, profiles=(), cap=BAND_CAP, **profile):
    """sym, traded and passing both book screens' TTM tests at P/B pb (cap `cap`, ROE 10%, industry Software,
    currency USD), with balance sheets `sheets` and further profile rows `profiles` (the columns that differ)."""
    rows = listed(sym, ttm={"returnOnEquityTTM": 0.10, "marketCap": cap}, ratios={"priceToBookRatioTTM": pb},
                  bars=bars, **{"industry": "Software", "currency": "USD", **profile})
    return rows + [("profile", {**rows[0][1], **p}) for p in profiles] + list(sheets)


# Lines both book screens drop. A sheet's ratio is P/B x equity / cap: in [0.1, 10] it agrees with the vendor P/B.
BAND_OUT = (
    band_line("BADBV", 0.002, [sheet("BADBV", NEW, book(0.002, 0.004))])
    + band_line("OUT11", 0.003, [sheet("OUT11", NEW, book(0.003, 11))])
    + band_line("OUT09", 0.004, [sheet("OUT09", NEW, book(0.004, 0.09))])
    # the latest sheet disagrees, an older one agrees
    + band_line("OLDOK", 0.005, [sheet("OLDOK", NEW, book(0.005, 0.001)), sheet("OLDOK", OLD, book(0.005, 1))])
    + band_line("SHL1", 0.007, [sheet("SHL1", NEW, book(0.007, 1))], industry="Shell Companies")
    # a shell by its second profile row alone, on another exchange
    + band_line("SHL2", 0.008, profiles=[{"exchange": "LSE", "industry": "Shell Companies"}])
    # one profile row in the sheet's currency is enough to test it
    + band_line("DUPCCY", 0.009, [sheet("DUPCCY", NEW, book(0.009, 0.001))], profiles=[{"currency": "CNY"}])
    # the FY row wins a same-day tie with a quarter, whichever was filed first
    + band_line("TIEFY", 0.0095, [sheet("TIEFY", NEW, book(0.0095, 0.001)),
                                  sheet("TIEFY", NEW, book(0.0095, 1), period="Q4")])
    # Further same-day ties, each pair in both orders: the earlier period (Q1 over Q2), the larger equity, and the
    # first currency (AUD, a profile currency, over XXX, which none has) decide which sheet is read
    + sum((band_line(s, pb, [sheet(s, NEW, *a), sheet(s, NEW, *b)][::d], profiles=[{"currency": "AUD"}])
           for s, pb, a, b, d in [
               ("TIEP1", 0.0096, (book(0.0096, 0.001), "USD", "Q1"), (book(0.0096, 1), "USD", "Q2"), 1),
               ("TIEP2", 0.0097, (book(0.0097, 0.001), "USD", "Q1"), (book(0.0097, 1), "USD", "Q2"), -1),
               ("TIEE1", 0.0098, (book(0.0098, 11),), (book(0.0098, 1),), 1),
               ("TIEE2", 0.0099, (book(0.0099, 11),), (book(0.0099, 1),), -1),
               ("TIEC1", 0.00991, (book(0.00991, 0.001), "AUD"), (book(0.00991, 0.001), "XXX"), 1),
               ("TIEC2", 0.00992, (book(0.00992, 0.001), "AUD"), (book(0.00992, 0.001), "XXX"), -1)]), []))
# Lines both keep, (symbol, P/B[, cap]), and their rows
BAND_KEPT = [("FPHI", 0.544, 1.36e9), ("FPLO", 0.565, 1.13e9), ("AT01", 0.5), ("IN95", 0.61), ("IN105", 0.62),
             ("AT10", 0.625), ("FXBV", 0.64), ("NEWOK", 0.67), ("NULLCCY", 0.68), ("DUPOK", 0.69), ("LNULL", 0.70),
             ("LNOCCY", 0.71), ("LNEG", 0.72), ("LZERO", 0.73),
             ("LFX", 0.74), ("TIEQ", 0.75), ("LNAN", 0.76), ("LBLANK", 0.77)]
BAND_IN = (
    band_line("AT01", 0.5, [sheet("AT01", NEW, 3e8)])               # 0.5 x 3e8 = cap / 10, on the dot
    + band_line("IN95", 0.61, [sheet("IN95", NEW, book(0.61, 9.5))])
    + band_line("IN105", 0.62, [sheet("IN105", NEW, book(0.62, 0.105))])
    + band_line("AT10", 0.625, [sheet("AT10", NEW, 2.4e10)])        # 0.625 x 2.4e10 = cap x 10, on the dot
    # on the dot in decimals, where floating point lands a hair outside: 0.565 x 2e8 under 1.13e9 / 10, and
    # 0.544 x 2.5e10 over 1.36e9 x 10
    + band_line("FPLO", 0.565, [sheet("FPLO", NEW, 2e8)], cap=1.13e9)
    + band_line("FPHI", 0.544, [sheet("FPHI", NEW, 2.5e10)], cap=1.36e9)
    + band_line("FXBV", 0.64, [sheet("FXBV", NEW, book(0.64, 0.001), currency="CNY")])
    + band_line("NEWOK", 0.67, [sheet("NEWOK", NEW, book(0.67, 1)), sheet("NEWOK", OLD, book(0.67, 0.001))])
    + band_line("NULLCCY", 0.68, [sheet("NULLCCY", NEW, book(0.68, 0.001))], currency=None)
    + band_line("DUPOK", 0.69, [sheet("DUPOK", NEW, book(0.69, 1))], profiles=[{}])
    # the latest sheet can't be tested, and the older one that disagrees isn't read in its place
    + sum((band_line(s, pb, [sheet(s, NEW, eq, currency=ccy), sheet(s, OLD, book(pb, 0.001))])
           for s, pb, eq, ccy in [("LNULL", 0.70, None, "USD"), ("LNOCCY", 0.71, book(0.71, 1), None),
                                  ("LNEG", 0.72, -1e9, "USD"), ("LZERO", 0.73, 0.0, "USD"),
                                  ("LFX", 0.74, book(0.74, 1), "CNY"), ("LNAN", 0.76, float("nan"), "USD")]), [])
    + band_line("TIEQ", 0.75, [sheet("TIEQ", NEW, book(0.75, 0.001), period="Q4"), sheet("TIEQ", NEW, book(0.75, 1))])
    # a blank currency on both sides is no known currency
    + band_line("LBLANK", 0.77, [sheet("LBLANK", NEW, book(0.77, 0.001), currency=" ")], currency=" "))


def grower(sym, industry, prior, now, filed=True, bars=TRADED, **profile):
    """sym in industry with FY revenue `prior` 400 days back and `now` 30 days back (that row's date blank unless
    filed), and its bars."""
    return (listed(sym, ttm={}, industry=industry, bars=bars, **profile)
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


def rows_with(rows, **same):
    return [{**same, **r} for r in rows]


def odd(topic, make):
    """make(symbol, **profile)'s rows for each of the topic's odd_kinds, each set to pass its screen ahead of its
    picks."""
    return [row for sym, prof in odd_kinds(ODD_STEMS[topic]) for row in make(sym, **prof)]


# topic: the stem of its odd lines
ODD_STEMS = {"52-week-low": "LOWQ", "etf-concentration": "ETFC", "industry-leader": "GOLD", "price-to-book": "PBVX",
             "small-value": "SVAL", "pead": "PEAD"}
ODD = {t: {s for s, _ in odd_kinds(stem)} for t, stem in ODD_STEMS.items()}
# topic: its lines with no traded bar on the 14 days to today, which no line main() prints may name
UNTRADED = {"industry-leader": {"OLDB", "OLDC", "OLDR"}, "price-to-book": {"OLDPB", "FAR", "VOL0", "PX0"},
            "small-value": {"SVOLD"}, "etf-concentration": {"ETOLD"}, "pead": {"PDOLD"},
            "52-week-low": {"LOWOLD"}}
# The screens that also drop shells and lines whose P/B their balance sheet can't support (BAND_OUT, BAND_IN)
BOOK_CHECKED = ("price-to-book", "small-value")


def book_rows(rows, roe, **same):
    """rows [(P/B, row)] and BAND_KEPT's rows (ROE roe, their cap), cheapest first, the screens' 30."""
    kept = [(pb, {"symbol": s, "companyName": f"{s} Inc", "pb_ratio": pb, "roe_pct": roe, **same,
                  **({"mktcap_b": cap[0] / 1e9} if cap else {})})
            for s, pb, *cap in BAND_KEPT]
    return [r for _, r in sorted(rows + kept, key=lambda x: x[0])][:30]


# topic: (its lines, the rows its last query returns, the token lines main() prints)
NAMED = {
    "52-week-low": (
        low_line("LOW1", 55.0, {"returnOnEquityTTM": 0.15}, {"priceToEarningsRatioTTM": 12.5})
        + low_line("LOW2", 54.0, {})                              # no ratios row, no ROE: listed all the same
        + low_line("LOW3", 60.0, {"returnOnEquityTTM": 0.15}, {"priceToEarningsRatioTTM": 10.0})    # 20% off
        # 2% off, but its last bar is 14 days back, the first day outside the traded window
        + low_line("LOWOLD", 51.0, {"returnOnEquityTTM": 0.15}, {"priceToEarningsRatioTTM": 11.0}, last_back=14)
        + odd("52-week-low", lambda s, **p: low_line(s, 52.0, {"returnOnEquityTTM": 0.15},
                                                     {"priceToEarningsRatioTTM": 11.0}, **p)),     # 4% off
        [{"symbol": s, "companyName": f"{s} Inc", "exchange": "NYSE", "sector": "Technology", "industry": None,
          "piotroski_score": 9, "current_price": px, "low_52w": 50.0, "pct_above_low": pct, "mktcap_b": 5.0,
          "roe_ttm": roe, "pe_ttm": pe}
         for s, px, pct, roe, pe in (("LOW2", 54.0, 8.0, None, None), ("LOW1", 55.0, 10.0, 15.0, 12.5))],
        [["LOW2", "LOW2 Inc", "NYSE", "9", "54.0", "50.0", "8.0", "5.0", "N/A"],
         ["LOW1", "LOW1 Inc", "NYSE", "9", "55.0", "50.0", "10.0", "5.0", "15.0"]]),
    "etf-concentration": (
        listed("EF", ttm={"returnOnEquityTTM": 0.15}, ratios={"priceToEarningsRatioTTM": 20.0}, bars=TRADED)
        + held("EF", 5, 1.0)
        + listed("ET", ttm={"returnOnEquityTTM": 0.12}, ratios={"priceToEarningsRatioTTM": 15.0}, bars=TRADED)
        + held("ET", 10, 0.6)
        + listed("E4", ttm={"returnOnEquityTTM": 0.12}, ratios={"priceToEarningsRatioTTM": 15.0}, bars=TRADED)
        + held("E4", 4, 0.1)
        + listed("EPE", ttm={"returnOnEquityTTM": 0.12}, ratios={"priceToEarningsRatioTTM": 45.0}, bars=TRADED)
        + held("EPE", 5, 0.05)
        # the least held, but its last bar is 60 days back
        + listed("ETOLD", ttm={"returnOnEquityTTM": 0.15}, ratios={"priceToEarningsRatioTTM": 20.0}, bars=STALE)
        + held("ETOLD", 6, 0.2)
        + odd("etf-concentration", lambda s, **p: listed(s, ttm={"returnOnEquityTTM": 0.15},
                                                         ratios={"priceToEarningsRatioTTM": 20.0}, bars=TRADED, **p)
              + held(s, 6, 0.3)),
        rows_with([{"symbol": "ET", "companyName": "ET Inc", "roe_pct": 12.0, "pe": 15.0, "etf_count": 10,
                    "avg_wt_pct": 0.6, "total_wt_pct": 6.0, "max_wt_pct": 0.6},
                   {"symbol": "EF", "companyName": "EF Inc", "roe_pct": 15.0, "pe": 20.0, "etf_count": 5,
                    "avg_wt_pct": 1.0, "total_wt_pct": 5.0, "max_wt_pct": 1.0}],
                  sector="Technology", exchange="NYSE", mcap_b=5.0),
        [["ET", "ET Inc", "Technology", "12.0", "15.0", "5.00", "10", "0.6000", "6.00", "0.6000"],
         ["EF", "EF Inc", "Technology", "15.0", "20.0", "5.00", "5", "1.0000", "5.00", "1.0000"]]),
    "industry-leader": (
        grower("IA", "Software", 2.5e9, 3e9) + grower("IB", "Software", 1.9e9, 2e9, companyName=None)
        + grower("IC", "Software", 1.6e9, 1.5e9, filed=False)    # a shrinking leader
        + grower("ID", "Software", 0.45e9, 0.5e9)                # fourth by revenue
        + grower("SA", "Steel", 2e9, 1.8e9) + grower("SB", "Steel", 1e9, 0.9e9) + grower("SC", "Steel", 0.5e9, 0.45e9)
        # Gold's two lines are flat and lead it by revenue: it reaches three lines and 5% growth only with the odd ones
        + grower("GA", "Gold", 3e9, 3e9) + grower("GB", "Gold", 2.8e9, 2.8e9)
        + odd("industry-leader", lambda s, **p: grower(s, "Gold", 1e9, 1.5e9, **p))
        # Banks: OLDB, the old line beside NEWB, leads by revenue and grows 5%; untraded, it ranks nowhere and
        # counts in no average
        + grower("NEWB", "Banks", 3.5e9, 4e9) + grower("OLDB", "Banks", 4e9, 4.2e9, bars=STALE)
        + grower("B2", "Banks", 2.7e9, 3e9) + grower("B3", "Banks", 1.8e9, 2e9)
        # Coal reaches three lines only with OLDC, Rail 5% growth only with OLDR
        + grower("C1", "Coal", 1.8e9, 2e9) + grower("C2", "Coal", 0.9e9, 1e9)
        + grower("OLDC", "Coal", 1.35e9, 1.5e9, bars=STALE)
        + grower("R1", "Rail", 1e9, 1.04e9) + grower("R2", "Rail", 0.9e9, 0.936e9) + grower("R3", "Rail", 0.8e9, 0.832e9)
        + grower("OLDR", "Rail", 0.1e9, 0.13e9, bars=STALE),
        rows_with([{"symbol": "NEWB", "companyName": "NEWB Inc", "revenue_b": 4.0, "rev_growth_pct": 14.29,
                    "filing_date": str(day(30)), "rev_rank": 1},
                   {"symbol": "B2", "companyName": "B2 Inc", "revenue_b": 3.0, "rev_growth_pct": 11.11,
                    "filing_date": str(day(30)), "rev_rank": 2},
                   {"symbol": "B3", "companyName": "B3 Inc", "revenue_b": 2.0, "rev_growth_pct": 11.11,
                    "filing_date": str(day(30)), "rev_rank": 3}],
                  exchange="NYSE", industry="Banks", industry_growth_pct=12.17, mktcap_b=5.0)
        + rows_with([{"symbol": "IA", "companyName": "IA Inc", "revenue_b": 3.0, "rev_growth_pct": 20.0,
                    "filing_date": str(day(30)), "rev_rank": 1},
                   {"symbol": "IB", "companyName": None, "revenue_b": 2.0, "rev_growth_pct": 5.26,
                    "filing_date": str(day(30)), "rev_rank": 2},
                   {"symbol": "IC", "companyName": "IC Inc", "revenue_b": 1.5, "rev_growth_pct": -6.25,
                    "filing_date": None, "rev_rank": 3}],
                  exchange="NYSE", industry="Software", industry_growth_pct=7.53, mktcap_b=5.0),
        [["IA", "IA Inc", "3.0", "20.0", "7.53", "5.0", str(day(30))], ["IB", "2.0", "5.26", "7.53"],
         ["IC", "IC Inc", "1.5", "-6.25", "7.53", "5.0"], ["NEWB", "NEWB Inc", "4.0", "14.29", "12.17", "5.0"]]),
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
               ratios={"priceToBookRatioTTM": 0.8, "bookValuePerShareTTM": 25.0}, bars=TRADED)
        + listed("PB2", ttm={"returnOnEquityTTM": 0.10}, ratios={"priceToBookRatioTTM": 1.2}, bars=TRADED)
        + listed("PB3", ttm={"returnOnEquityTTM": 0.12}, ratios={"priceToBookRatioTTM": 1.6}, bars=TRADED)
        + listed("PB4", ttm={"returnOnEquityTTM": 0.05}, ratios={"priceToBookRatioTTM": 0.5}, bars=TRADED)
        + odd("price-to-book", lambda s, **p: listed(s, ttm={"returnOnEquityTTM": 0.12},
                                                     ratios={"priceToBookRatioTTM": 0.5}, bars=TRADED, **p))
        # The cheapest lines haven't traded on the 14 days to today: OLDPB (a renamed company's old line), FAR (last
        # bar 15 days back), VOL0 (no volume) and PX0 (no price). NEAR's bar 12 days back counts. 31 lines trade and
        # pass, so the 30 listed are the cheapest of them.
        + sum((listed(s, ttm={"returnOnEquityTTM": 0.12}, ratios={"priceToBookRatioTTM": pb}, bars=bars)
               for s, pb, bars in [("OLDPB", 0.001, STALE), ("FAR", 0.9, [(15, 100.0, 1e6)]),
                                   ("VOL0", 0.3, [(2, 100.0, 0.0)]), ("PX0", 0.4, [(2, 0.0, 1e6)]),
                                   ("NEAR", 1.0, [(12, 100.0, 1e6)])]
               + [(f"PBF{i:02d}", 1.25 + 0.005 * i, TRADED) for i in range(28)]), [])
        + BAND_OUT + BAND_IN,
        # BAND_KEPT's 18 lines push PBF09 to PBF27 out of the 30
        rows_with(book_rows(
                      [(0.8, {"symbol": "PB1", "companyName": "PB1 Inc", "pb_ratio": 0.8, "roe_pct": 12.0,
                              "book_value_per_share": 25.0, "mktcap_b": 5.0}),
                       (1.0, {"symbol": "NEAR", "companyName": "NEAR Inc", "pb_ratio": 1.0, "roe_pct": 12.0,
                              "book_value_per_share": None, "mktcap_b": 5.0}),
                       (1.2, {"symbol": "PB2", "companyName": "PB2 Inc", "pb_ratio": 1.2, "roe_pct": 10.0,
                              "book_value_per_share": None, "mktcap_b": 5.0})]
                      + [(1.25 + 0.005 * i, {"symbol": f"PBF{i:02d}", "companyName": f"PBF{i:02d} Inc",
                                             "pb_ratio": Near(1.25 + 0.005 * i, 3), "roe_pct": 12.0,
                                             "book_value_per_share": None, "mktcap_b": 5.0}) for i in range(28)],
                      10.0, book_value_per_share=None, mktcap_b=1.5),
                  exchange="NYSE", sector="Technology"),
        [["PB1", "PB1 Inc", "0.8", "12.0", "25.0", "5.0"], ["PB2", "PB2 Inc", "1.2", "10.0", "N/A", "5.0"]]),
    "small-value": (
        listed("SV1", ttm={"returnOnEquityTTM": 0.08, "marketCap": 1.5e9}, ratios={"priceToBookRatioTTM": 0.9},
               bars=TRADED)
        + listed("SV2", ttm={"returnOnEquityTTM": 0.10, "marketCap": 0.8e9},
                 ratios={"priceToBookRatioTTM": 1.1, "debtToEquityRatioTTM": 1.0}, bars=TRADED)
        + listed("SV3", ttm={"returnOnEquityTTM": 0.10, "marketCap": 1e9},
                 ratios={"priceToBookRatioTTM": 0.7, "debtToEquityRatioTTM": 2.6}, bars=TRADED)
        + listed("SV4", ttm={"returnOnEquityTTM": 0.10, "marketCap": 3e9},
                 ratios={"priceToBookRatioTTM": 0.6, "debtToEquityRatioTTM": 0.5}, bars=TRADED)
        + odd("small-value", lambda s, **p: listed(s, ttm={"returnOnEquityTTM": 0.10, "marketCap": 1e9},
                                                   ratios={"priceToBookRatioTTM": 0.5}, bars=TRADED, **p))
        # an ADR of an ordinary share stays listed
        + listed("ADRS", ttm={"returnOnEquityTTM": 0.10, "marketCap": 1e9}, ratios={"priceToBookRatioTTM": 0.55},
                 bars=TRADED, isAdr=True)
        # the cheapest line, a renamed company's old one, hasn't traded on the 14 days to today
        + band_line("SVOLD", 0.001, bars=STALE)
        + BAND_OUT + BAND_IN,
        rows_with(book_rows([(0.55, {"symbol": "ADRS", "companyName": "ADRS Inc", "pb_ratio": 0.55, "roe_pct": 10.0,
                                     "de_ratio": 0.0, "mktcap_b": 1.0}),
                             (0.9, {"symbol": "SV1", "companyName": "SV1 Inc", "pb_ratio": 0.9, "roe_pct": 8.0,
                                    "de_ratio": 0.0, "mktcap_b": 1.5}),
                             (1.1, {"symbol": "SV2", "companyName": "SV2 Inc", "pb_ratio": 1.1, "roe_pct": 10.0,
                                    "de_ratio": 1.0, "mktcap_b": 0.8})], 10.0, de_ratio=0.0, mktcap_b=1.5),
                  exchange="NYSE", sector="Technology"),
        [["SV1", "SV1 Inc", "0.9", "8.0", "0.0", "1.5"]]),
    "pead": (
        listed("PD1", ttm={}, bars=TRADED) + [surprise("PD1", 5, 1.2), surprise("PD1", 20, 1.1)]  # the newer beat
        + listed("PD2", bars=TRADED) + [surprise("PD2", 10, 1.5)]                     # no TTM row
        + listed("PD3", ttm={}, bars=TRADED) + [surprise("PD3", 8, 0.8)]              # a miss
        + listed("PD4", ttm={"marketCap": 0.3e9}, bars=TRADED) + [surprise("PD4", 6, 1.3)]   # under $500M
        + listed("PD5", ttm={}, bars=TRADED) + [surprise("PD5", 40, 1.4)]             # before the window
        + listed("PD6", ttm={}, bars=TRADED) + [surprise("PD6", 3, 1.3), surprise("PD6", 3, 1.06)]  # the larger
        + eod("PD7", TRADED) + [surprise("PD7", 7, 1.25)]             # no profile row: listed with --global only
        + listed("PDOLD", ttm={}, bars=STALE) + [surprise("PDOLD", 4, 1.9)]           # its last bar 60 days back
        + odd("pead", lambda s, **p: listed(s, ttm={}, bars=TRADED, **p) + [surprise(s, 4, 1.8)]),
        rows_with([{"symbol": "PD2", "event_date": day(10), "epsActual": 1.5, "surprise_pct": 50.0,
                    "mktcap_bn": None},
                   {"symbol": "PD6", "event_date": day(3), "epsActual": 1.3, "surprise_pct": 30.0, "mktcap_bn": 5.0},
                   {"symbol": "PD1", "event_date": day(5), "epsActual": 1.2, "surprise_pct": 20.0, "mktcap_bn": 5.0}],
                  epsEstimated=1.0, direction="BEAT"),
        [["PD2", str(day(10)), "1.50", "1.00", "+50.0%", "BEAT", "N/A"],
         ["PD6", str(day(3)), "1.30", "1.00", "+30.0%", "BEAT", "5.0"],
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
    "price-to-book": [("r.priceToBookRatioTTM", "k.priceToBookRatioTTM", 6),
                      ("r.bookValuePerShareTTM", "k.bookValuePerShareTTM", 1)],
    "small-value": [("r.priceToBookRatioTTM", "k.priceToBookRatioTTM", 6),
                    ("r.debtToEquityRatioTTM", "k.debtToEquityTTM", 2)],
    "pead": [("ORDER BY su.event_date DESC", "ORDER BY k.date DESC", 1)],
    "pre-earnings": [("ORDER BY u.earnings_date,", "ORDER BY k.date DESC,", 1)],
}
CAP_TEST = "(k.marketCap IS NULL OR k.marketCap > {mcap_threshold})"
# The rules each fix brought, each undone or loosened: the SQL runs and returns other rows
NAMED_MUTANTS = {
    "52-week-low": {"lines without a ratios row dropped": ("LEFT JOIN financial_ratios_ttm r",
                                                           "JOIN financial_ratios_ttm r", ANSWER)},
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
TRADED_TERM = "screen_traded_sql("
SHELL_TERM = "screen_not_shell_sql("
BAND_TERM = "screen_pb_band_sql("
# topic: the places it applies a rule, its calls of screen_ordinary_sql, screen_traded_sql, screen_not_shell_sql
# and screen_pb_band_sql
RULE_SITES = {t: {RULE: 1, **({TRADED_TERM: 1} if t in UNTRADED else {}),
                  **({SHELL_TERM: 1, BAND_TERM: 1} if t in BOOK_CHECKED else {})} for t in ODD_STEMS}
NO_RULE = {term: '(lambda *_a: "TRUE")(' for term in (RULE, TRADED_TERM, SHELL_TERM, BAND_TERM)}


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
            out[f"the rule taken out at {token} #{i + 1}"] = (anchor, anchor[:-len(token)] + NO_RULE[token], ANSWER)
    return out


DATA_UTILS = os.path.join(ROOT, "data_utils.py")
# data_utils' shell and band rules, each undone or loosened: both book screens return other rows
SHELL_SQL = ("""(f"NOT EXISTS (SELECT 1 FROM profile _sh WHERE _sh.symbol = {symbol}"\n"""
             """            f" AND _sh.industry = '{SCREEN_SHELL_INDUSTRY}')")""")
PC_SQL = "EXISTS (SELECT 1 FROM profile _pc WHERE _pc.symbol = {symbol} AND _pc.currency = _pb.currency)"
BAND_MUTANTS = {
    "the shell industry misnamed": ('SCREEN_SHELL_INDUSTRY = "Shell Companies"',
                                    'SCREEN_SHELL_INDUSTRY = "Shell Company"', ANSWER),
    "only the joined profile row read for a shell": (SHELL_SQL, """f"COALESCE(p.industry, '') <> 'Shell Companies'\"""",
                                                     ANSWER),
    "a null industry read as a shell": (SHELL_SQL, """f"p.industry <> 'Shell Companies'\"""", ANSWER),
    "every other industry read as a shell": ("AND _sh.industry = '", "AND _sh.industry <> '", ANSWER),
    "the band widened to 20": ("SCREEN_PB_BAND = 10.0", "SCREEN_PB_BAND = 20.0", ANSWER),
    "the band narrowed to 5": ("SCREEN_PB_BAND = 10.0", "SCREEN_PB_BAND = 5.0", ANSWER),
    "no period tie-break": (" period, totalStockholdersEquity", " totalStockholdersEquity", ANSWER),
    "no equity tie-break": (" period, totalStockholdersEquity DESC NULLS LAST,", " period,", ANSWER),
    "no currency tie-break": (" DESC NULLS LAST,\"\n              \" reportedCurrency)",
                              " DESC NULLS LAST)\"\n              \"", ANSWER),
    "no slack on the tenth": ("_pb.equity * (1 + {SCREEN_PB_SLACK}) <", "_pb.equity <", ANSWER),
    "no slack on ten times": (" * (1 + {SCREEN_PB_SLACK})))", "))", ANSWER),
    "the slack widened": ("SCREEN_PB_SLACK = 1e-9", "SCREEN_PB_SLACK = 0.2", ANSWER),
    "the oldest sheet read": ("ORDER BY dateEpoch DESC NULLS LAST", "ORDER BY dateEpoch ASC NULLS LAST", ANSWER),
    "a quarter ahead of the FY on one day": ("CASE WHEN period = 'FY' THEN 0 ELSE 1 END",
                                             "CASE WHEN period = 'FY' THEN 1 ELSE 0 END", ANSWER),
    "untestable sheets skipped before the latest is picked": (
        ' AS rn FROM balance_sheet"', ' AS rn FROM balance_sheet'
        ' WHERE totalStockholdersEquity > 0 AND reportedCurrency IS NOT NULL"', ANSWER),
    "sheets in other currencies skipped before the latest is picked": (
        ' AS rn FROM balance_sheet"', " AS rn FROM balance_sheet WHERE reportedCurrency = 'USD'\"", ANSWER),
    "negative equity tested": (" AND _pb.equity > 0", "", ANSWER),
    "a nonpositive cap tested": (" AND {mktcap} > 0", "", ANSWER),
    "NaN equity tested": (" AND isfinite(_pb.equity)", "", ANSWER),
    "a NaN cap tested": (" AND isfinite({mktcap})", "", ANSWER),
    "a NaN P/B tested": (" AND isfinite({pb})", "", ANSWER),
    "a blank currency tested": (" AND TRIM(_pb.currency) <> ''", "", ANSWER),
    "a sheet in any currency tested": (" AND " + PC_SQL, "", ANSWER),
    "a profile with no currency matching": ("AND _pc.currency = _pb.currency",
                                            "AND COALESCE(_pc.currency, _pb.currency) = _pb.currency", ANSWER),
    "the currency read from the joined profile row": (PC_SQL, "p.currency = _pb.currency", ANSWER),
    "a line with no sheet dropped": ('return (f"NOT EXISTS (SELECT 1 FROM ({latest})',
                                     'return (f"EXISTS (SELECT 1 FROM balance_sheet WHERE symbol = {symbol})'
                                     ' AND NOT EXISTS (SELECT 1 FROM ({latest})', ANSWER),
}
# Each must raise: a bare or malformed name, or one with the helper's own alias in any case
BAD_COLUMNS = {"screen_not_shell_sql": ("_sh", "_SH"), "screen_pb_band_sql": ("_pb", "_PC")}
# (symbol, P/B, cap) the band can't test, each kept, and CTRL, which it drops
BAND_EDGES = [("CAP0", 0.001, 0.0), ("CAPNEG", 0.001, -1.0), ("CAPNULL", 0.001, None), ("PBNULL", None, BAND_CAP),
              ("CAPNAN", 0.001, float("nan")), ("PBNAN", float("nan"), BAND_CAP), ("CTRL", 0.001, BAND_CAP)]


def guard_failures(du):
    """[] when each book-rule helper of du raises ValueError on every bad column name, and takes good ones."""
    f = []
    for helper, own in BAD_COLUMNS.items():
        good = ["k.symbol", "r.pb", "k.marketCap"][:1 if helper == "screen_not_shell_sql" else 3]
        bad = ["symbol", "k.", ".symbol", "k.symbol)", "k.symbol OR TRUE"] + [f"{a}.symbol" for a in own]
        for i in range(len(good)):
            for name in bad:
                args = good[:i] + [name] + good[i + 1:]
                try:
                    getattr(du, helper)(*args)
                except ValueError:
                    continue
                f.append(f"{helper}{tuple(args)} took a bad column name")
        try:
            getattr(du, helper)(*good)
        except ValueError as e:
            f.append(f"{helper}{tuple(good)} refused good names: {e}")
    return f


def band_edge_failures(du):
    """[] when du's band keeps each BAND_EDGES line it can't test and drops CTRL, its USD sheet at 0.001."""
    con = typed_warehouse([row for s, pb, cap in BAND_EDGES for row in [
        ("profile", {"symbol": s, "currency": "USD"}), sheet(s, NEW, book(0.001, 0.001)),
        ("key_metrics_ttm", {"symbol": s, "marketCap": cap}), ("financial_ratios_ttm", {"symbol": s,
                                                                                         "priceToBookRatioTTM": pb})]])
    got = [s for (s,) in con.execute(
        "SELECT k.symbol FROM key_metrics_ttm k JOIN financial_ratios_ttm r ON k.symbol = r.symbol WHERE "
        + du.screen_pb_band_sql("k.symbol", "r.priceToBookRatioTTM", "k.marketCap") + " ORDER BY k.symbol").fetchall()]
    want = sorted(s for s, _, _ in BAND_EDGES if s != "CTRL")
    return [] if got == want else [f"the band's edge lines: {ANSWER} {got}, want {want}"]


def data_utils_failures(src):
    """data_utils.py from src: its book-rule helpers' guards and edge lines, and both book screens' runs with it."""
    bad = compiles(src, DATA_UTILS)
    if bad:
        return bad
    du = wh.load(src, DATA_UTILS)
    f = []
    for check in (guard_failures, band_edge_failures):
        try:
            f += check(du)
        except (AttributeError, duckdb.Error) as e:
            f.append(f"error: data_utils.py: {check.__name__}: {type(e).__name__}: {e}")
    # the screens run whatever the direct checks found, so a mutant naming their own aliases fails on its rows
    return f + [x for t in BOOK_CHECKED for x in run_failures(t, read(path(t)), du=du)]


def main():
    # (what, the source, its check, its mutants)
    groups = [(f"{t}/screen.py", read(path(t)), lambda s, t=t: brace_failures(t, s), BRACE_MUTANTS[t])
              for t in BRACE]
    groups += [("stock-split/screen.py", read(path("stock-split")), split_failures, SPLIT_MUTANTS),
               (f"{HYQ}/screen.py", HYQ_SRC, hyq_failures, HYQ_MUTANTS),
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
                print(f"test_screens: FAIL ({t} applies its screen rules at other places than {RULE_SITES[t]})")
                sys.exit(1)
            mutants.update(rules)
        groups.append((f"{t}/screen.py", src, lambda s, t=t: run_failures(t, s), mutants))
    groups += [(f"{t}/screen.py --global", read(path(t)), lambda s, t=t: run_failures(t, s, ["--global"]), {})
               for t in BOOK_CHECKED]
    groups += [("data_utils.py", read(DATA_UTILS), data_utils_failures, BAND_MUTANTS),
               ("pead/screen.py --global", read(path("pead")),
                lambda s: run_failures("pead", s, ["--global"], PEAD_GLOBAL),
                rule_mutants(read(path("pead")), {TRADED_TERM: 1}))]
    groups.append(("pairs-screening/screen.py --universe", read(path("pairs-screening")),
                   lambda s: run_failures("pairs-screening", s, ["--universe"], PAIRS_UNIVERSE),
                   {"a company's other lines counted": ("WHERE {us_lines} {leave_out}", "WHERE {us_lines}")}))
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
    print(f"test_screens: PASS ({len(BRACE) + 2 + len(RUNS)} screens, {sum(len(g[3]) for g in groups)} mutants "
          "caught)")


if __name__ == "__main__":
    main()
