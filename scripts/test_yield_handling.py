#!/usr/bin/env python3
"""Offline check of dividend_yield.py's handling of a wrong vendor yield (yh-1), on test_dividend_yield_audit's
made-up warehouse (no network).

WANT holds, for each line's fiscal 2020 row, the action, guard and yield it must get, typed here and not read from
HANDLING. Then: a topic's own ratios and cash tables before and after apply(), the states apply() and fetch() refuse,
high-yield's own screen, the yield rule on handled rows, and one leg's record. Every changed setting in SETTINGS and
every text replacement in MUTANTS must trip a check.

Usage:
    python scripts/test_yield_handling.py [repo root]
"""
import json
import os
import sys
import tempfile
from datetime import date

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import test_dividend_yield_audit as audit
from data_utils import utc_epoch, yield_rule_sql
from test_data_checks import load_topic
from test_dividend_yield_audit import FY, LINES, PATHS, YieldWarehouse, close_to

FOUR = [(50, 0.125), (140, 0.125), (230, 0.125), (320, 0.125)]
TWO = [(100, 0.25), (280, 0.25)]
THREE = [(100, 0.2), (200, 0.15), (280, 0.15)]
FIFTH = {"y": 0.25, "cap": 200.0, "shares": 20.0}   # share_basis: five times the calendar's 5%
CNY = {"ccy": "CNY", "quote": "CNY", "exchange": "SHH", "y": 0.15, "paid": -150.0, "net_paid": -150.0}
KEEP, REPLACE, GUARDED, DROP = "keep", "replace", "guarded", "drop"
AUDITED = ("PLAIN", "NOCAPAGREES", "GONE", "POUNDCAP", "NODIV", "HALF", "STRADDLE", "CNYPAID", "PREFERRED", "TWOCAPS",
           "PRICELOW", "PRICEHIGH", "PRICELOWNODIV", "O.QUIET", "NEGYIELD", "NULLYIELD")


def years(symbol, ends, change, name="H"):
    """One line per year in ends, all of `symbol`, each with change."""
    return {f"{symbol}{name}{y}": ({"symbol": symbol, "end": date(y, 12, 31), **change}, None) for y in ends}


EXTRA = {
    "FIFTH": (FIFTH, None),
    "TWOWINDOWS": ({**FIFTH, "divs": [(400, 1.0), (100, 0.5)]}, None),   # 5% on the year, 10% on the lag
    "LAGONLY": ({**FIFTH, "divs": [(400, 0.5)]}, None),
    "SHORT": ({**FIFTH, "divs": TWO}, None), **years("SHORT", (2017, 2018, 2019), {"divs": FOUR}),
    "USUAL": ({**FIFTH, "divs": FOUR}, None), **years("USUAL", (2017, 2018, 2019), {"divs": FOUR}),
    "TWOYEARS": ({**FIFTH, "divs": TWO}, None), **years("TWOYEARS", (2018, 2019), {"divs": FOUR}),
    "WRONGYEARS": ({**FIFTH, "divs": TWO}, None), **years("WRONGYEARS", (2017, 2018, 2019), {**FIFTH, "divs": FOUR}),
    "MEDIAN": ({**FIFTH, "divs": TWO}, None), **years("MEDIAN", (2016, 2017), {"divs": TWO}),
    **years("MEDIAN", (2018, 2019), {"divs": THREE}),
    "LATER": ({**FIFTH, "divs": TWO}, None), **years("LATER", (2021, 2022, 2023), {"divs": FOUR}),
    "WINDOW": ({**FIFTH, "divs": TWO + [(400, 0.01), (470, 0.01)]}, None),   # 2 in the year, 4 with the lag's
    **years("WINDOW", (2017, 2018, 2019), {"divs": FOUR}),
    "INFINITE": ({"y": float("inf")}, None),
    "CEILAT": ({"y": 1.25, "cap": 40.0, "shares": 4.0, "divs": [(100, 2.5)]}, None),       # 25% on the calendar
    "CEILOVER": ({"y": 1.25, "cap": 40.0, "shares": 4.0, "divs": [(100, 2.51)]}, None),    # and 25.1%
    "CEILEXACT": ({"y": 1.25, "cap": 40.0, "shares": 40 / 1.2, "px": 1.2, "bars": [(0, 1.2)],
                   "divs": [(100, 0.1), (200, 0.2)]}, None),   # 25%, which floating point puts a hair over
    "COMMONOK": ({**CNY, "paid": -50.0}, None),          # the ordinary dividend, beside 150 with interest
    "COMMONEDGE": ({**CNY, "paid": -62.5}, None),        # 1.25 times the calendar's 50
    "COMMONOVER": ({**CNY, "paid": -62.6}, None),
    "COMMONEXACT": ({**CNY, "cap": 490.0, "px": 4.9, "bars": [(0, 4.9)], "divs": [(100, 0.1)], "paid": -12.5,
                     "net_paid": -73.5}, None),   # at its limit, which floating point puts a hair under
    "COMMONLAG": ({**CNY, "paid": -120.0, "divs": [(400, 1.0), (100, 0.5)]}, None),   # 1.2 times the lag window's 100
    "CNYGUARDED": ({**CNY, "divs": TWO}, None), **years("CNYGUARDED", (2017, 2018, 2019),
                                                       {"ccy": "CNY", "quote": "CNY", "exchange": "SHH", "divs": FOUR}),
    "CNYSCALED": ({**CNY, "paid": -120.0, "divs": TWO}, None),   # under 1.25 times four payments' 100, over two's 50
    **years("CNYSCALED", (2017, 2018, 2019), {"ccy": "CNY", "quote": "CNY", "exchange": "SHH", "divs": FOUR}),
    "CNYMORE": ({**CNY, "paid": -60.0, "divs": [(d, 0.125) for d in (10, 40, 70, 100)]}, None),   # 4, where 2 is usual
    **years("CNYMORE", (2017, 2018, 2019), {"ccy": "CNY", "quote": "CNY", "exchange": "SHH", "divs": TWO}),
}
CASES = {**{s: LINES[s] for s in AUDITED}, **EXTRA}
WANT = {   # line: cause, action, guard, used yield
    "PLAIN": ("agrees", KEEP, None, 0.05), "NOCAPAGREES": ("calendar_only", KEEP, None, 0.05),
    "GONE": ("no_price", DROP, None, None), "POUNDCAP": ("cap_currency", DROP, None, None),
    "NODIV": ("unchecked", KEEP, None, 0.05), "HALF": ("reads_low", KEEP, None, 0.025),
    "STRADDLE": ("unexplained", KEEP, None, 0.05), "CNYPAID": ("paid_basis", REPLACE, None, 0.05),
    "PREFERRED": ("paid_basis", REPLACE, None, 0.05), "TWOCAPS": ("class_cap", REPLACE, None, 0.05),
    "PRICELOW": ("price_basis", REPLACE, None, 0.05), "PRICEHIGH": ("price_basis", REPLACE, None, 0.05),
    "PRICELOWNODIV": ("price_basis", GUARDED, "no_calendar", 0.125),
    "FIFTH": ("share_basis", REPLACE, None, 0.05), "TWOWINDOWS": ("share_basis", REPLACE, None, 0.05),
    "LAGONLY": ("share_basis", GUARDED, "no_calendar", 0.25),
    "SHORT": ("share_basis", GUARDED, "few_payments", 0.25), "USUAL": ("share_basis", REPLACE, None, 0.05),
    "TWOYEARS": ("share_basis", REPLACE, None, 0.05), "WRONGYEARS": ("share_basis", REPLACE, None, 0.05),
    "MEDIAN": ("share_basis", GUARDED, "few_payments", 0.25),
    "LATER": ("share_basis", GUARDED, "few_payments", 0.25),
    "CEILAT": ("share_basis", REPLACE, None, 0.25), "CEILOVER": ("share_basis", GUARDED, "above_ceiling", 1.25),
    "CEILEXACT": ("share_basis", REPLACE, None, 0.25), "COMMONEXACT": ("paid_basis", REPLACE, None, 0.1 / 4.9),
    "COMMONOK": ("paid_basis", REPLACE, None, 0.05), "COMMONEDGE": ("paid_basis", REPLACE, None, 0.05),
    "COMMONOVER": ("paid_basis", REPLACE, None, 0.05), "COMMONLAG": ("paid_basis", REPLACE, None, 0.05),
    "CNYGUARDED": ("paid_basis", GUARDED, "few_payments", 0.15),
    "CNYSCALED": ("paid_basis", GUARDED, "few_payments", 0.15),
    "CNYMORE": ("paid_basis", REPLACE, None, 0.05),
    "WINDOW": ("share_basis", GUARDED, "few_payments", 0.25),
}
COMMON_GONE = {"CNYPAID", "COMMONOVER", "CNYGUARDED"}   # paid_basis lines whose common dividends are too high as well
WAREHOUSE = YieldWarehouse(CASES, {})
EPOCH = utc_epoch(FY)
HANDLING_SETTINGS = [("HANDLING", cause, other) for cause, other in (
    ("agrees", DROP), ("calendar_only", DROP), ("no_price", KEEP), ("cap_currency", REPLACE), ("unchecked", DROP),
    ("reads_low", REPLACE), ("unexplained", DROP), ("paid_basis", KEEP), ("share_basis", KEEP), ("price_basis", KEEP),
    ("class_cap", KEEP))]
SETTINGS = HANDLING_SETTINGS + [("CALENDAR_MAX", None, 0.3), ("CALENDAR_MAX", None, 0.2), ("USUAL_MIN_ROWS", None, 2),
                                ("USUAL_MIN_ROWS", None, 4)]
MUTANTS = [   # (label, text in dividend_yield.py, its replacement)
    ("lag yield replaces the vendor's", "THEN year_yield", "THEN lag_yield"),
    ("wrong guard for a missing year", "THEN 'no_calendar'", "THEN 'few_payments'"),
    ("a guard drops the row", "policy, 'guarded'", "policy, 'drop'"),
    ("no payment count guard", "WHEN pays < usual_pays THEN 'few_payments'", ""),
    ("usual count guarded", "pays < usual_pays", "pays <= usual_pays"),
    ("payments counted on the lag window", "FILTER (WHERE in_year) AS pays", "FILTER (WHERE in_lag) AS pays"),
    ("payments counted on both windows", "FILTER (WHERE in_year) AS pays", "AS pays"),
    ("infinite yields handled", '"isfinite(dividendYield)"', '"TRUE"'),
    ("an empty screen refused", " if rows else ([], [], [])", ""),
    ("common limit from an incomplete year", "if(guard = 'few_payments', usual_pays / pays, 1)", "1"),
    ("common limit scaled down on a fuller year", "if(guard = 'few_payments', usual_pays / pays, 1)",
     "coalesce(usual_pays / pays, 1)"),
    ("all causes set the usual count", "if(cause = 'agrees', pays, NULL)", "pays"),
    ("minimum payment count", "median(agreed_pays)", "min(agreed_pays)"),
    ("earlier years only", "FROM windows WINDOW w AS (PARTITION BY symbol)",
     "FROM windows WINDOW w AS (PARTITION BY symbol ORDER BY epoch ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING)"),
    ("ceiling guarded", "year_yield > {CALENDAR_MAX}", "year_yield >= {CALENDAR_MAX}"),
    ("ceiling tested on an unrounded yield", "round({_ratio('dps / close', 'dps close')}, 12)",
     "{_ratio('dps / close', 'dps close')}"),
    ("common limit with no tolerance", " * {1 + LIMIT_TOL}", ""),
    ("a yield gone since the fetch accepted", "(r.dividendYield > 0 OR h.symbol IS NOT NULL)", "r.dividendYield > 0"),
    ("common limit off", "{YIELD_AGREE[1]} * cap *", "cap *"),
    ("common at the limit removed", "h.common_max * {1 + LIMIT_TOL}", "h.common_max * {1 - LIMIT_TOL}"),
    ("common tested on the year alone", "pays, 1), lag_yield)", "pays, 1))"),
    ("payout kept", "cause <> 'paid_basis' AS payout_ok", "TRUE AS payout_ok"),
    ("guarded payout kept", "cause <> 'paid_basis' AS payout_ok",
     "cause <> 'paid_basis' OR guard IS NOT NULL AS payout_ok"),
    ("nonpositive yields audited", "AND dividendYield > 0 {where}", "{where}"),
    ("nonpositive yields checked", "(r.dividendYield > 0 OR h.symbol IS NOT NULL) AND ", ""),
    ("a second apply allowed", 'raise ValueError(f"{ratios} already has yield_action")',
     'return "dividendpayoutratio" in columns'),
    ("a changed or second yield accepted", "r.dividendYield IS DISTINCT FROM h.vendor_yield", "h.vendor_yield IS NULL"),
    ("missing year accepted", "IS DISTINCT FROM h.vendor_yield", "<> h.vendor_yield"),
    ("missing cash column ignored", "if cash is not None:",
     'if cash is not None and "commonDividendsPaid" in [c[0] for c in con.execute(f"DESCRIBE {cash}").fetchall()]:'),
    ("ratios committed before cash",
     'if cash is not None:\n                _apply_cash(con, cash)\n            con.execute("COMMIT")',
     'con.execute("COMMIT")\n            if cash is not None:\n                _apply_cash(con, cash)'),
    ("cut result accepted", "if client.last_query_cut:", "if False:"),
    ("empty result left untyped", "typed_if_empty(con, \"yield_handling\", count, HANDLING_COLUMNS)", ""),
    ("dropped rows deleted", "AND r.dividendYield > 0\n",
     "AND r.dividendYield > 0 WHERE h.action IS DISTINCT FROM 'drop'\n"),
    ("vendor yield ranked", "r.dividendYield, h.used_yield", "r.dividendYield, h.vendor_yield"),
    ("rule on every vendor yield", "CASE WHEN {t}.yield_action IN ('keep', 'guarded') THEN {t}.vendor_yield END",
     "{t}.vendor_yield"),
    ("rule on every used yield", "CASE WHEN {t}.yield_action IN ('keep', 'guarded') THEN {t}.vendor_yield END",
     "{t}.dividendYield"),
    ("current reads_low reviewed", ' and back > 0', ""),
    ("a repeated date appended", "self.periods[day] =", "self.periods[(day, len(self.periods))] ="),
    ("guarded counted as replace", "counts[action] += n", "counts['replace' if action == 'guarded' else action] += n"),
]


class Client:
    """The API client fetch() is handed: WAREHOUSE's rows as parquet bytes, none as no bytes, or a cut result."""

    def __init__(self, cut=False):
        self.cut, self.last_query_cut, self.sqls = cut, None, []

    def query(self, sql, format="json", **_kw):
        assert format == "parquet"
        self.sqls.append(sql)
        self.last_query_cut = self.cut
        if not WAREHOUSE.con.execute(f"SELECT count(*) FROM ({sql})").fetchone()[0]:
            return b""
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "q.parquet")
            WAREHOUSE.con.execute(f"COPY ({sql}) TO '{path}' (FORMAT PARQUET)")
            with open(path, "rb") as fh:
                return fh.read()


def leg(payout=True, shuffled=False):
    """A topic's own connection: the ratios and cash rows of every line, as its fetch would cache them."""
    own, wh = audit.Warehouse([]), WAREHOUSE.con
    order = "ORDER BY hash(symbol || dateEpoch)" if shuffled else "ORDER BY symbol, dateEpoch"
    ratios = wh.execute(f"SELECT symbol, dividendYield, dateEpoch FROM financial_ratios WHERE symbol <> 'INFINITE' {order}").fetchall()
    own.load("ratios_cache", [("symbol", "VARCHAR"), ("dividendYield", "DOUBLE"),
                              *([("dividendPayoutRatio", "DOUBLE")] if payout else []), ("filing_epoch", "UINTEGER"),
                              ("period", "VARCHAR"), ("avail_epoch", "BIGINT")],
             [(s, y, *([0.4] if payout else []), e, "FY", e + 1) for s, y, e in ratios])
    cash = wh.execute("SELECT symbol, commonDividendsPaid, dateEpoch FROM cash_flow_statement").fetchall()
    own.load("cashflow_cache", [("symbol", "VARCHAR"), ("commonDividendsPaid", "DOUBLE"), ("freeCashFlow", "DOUBLE"),
                                ("filing_epoch", "UINTEGER")],
             [(s, paid, 9.0, e) for s, paid, e in cash]
             + [("CNYPAID", -40.0, 8.0, EPOCH), ("CNYPAID", None, 8.0, EPOCH)])   # other rows of the same year
    return own.con


def handled(mod, con, where="", client=None, **kw):
    h = mod.YieldHandling()
    h.fetch(client or Client(), con, where)
    h.apply(con, **kw)
    return h


def decision_failures(mod):
    """handling_sql(): one row a year, and each fiscal 2020 row's cause, action, guard and yields."""
    rows = WAREHOUSE.query(mod.handling_sql())
    out = [] if len({(r["symbol"], r["filing_epoch"]) for r in rows}) == len(rows) else ["a line-year has two rows"]
    got = {r["symbol"]: r for r in rows if r["filing_epoch"] == EPOCH}
    if sorted(got) != sorted(WANT):
        out.append(f"lines {sorted(set(got) ^ set(WANT))} are missing or extra")
    for s, (cause, action, guard, used) in WANT.items():
        r = got.get(s, {})
        same = r.get("used_yield") is None if used is None else close_to(r.get("used_yield"), used)
        if (r.get("cause"), r.get("action"), r.get("guard")) != (cause, action, guard) or not same:
            out.append(f"{s}: {[r.get(k) for k in ('cause', 'action', 'guard', 'used_yield')]}, "
                       f"want {[cause, action, guard, used]}")
        if r.get("payout_ok") is not (cause != "paid_basis"):
            out.append(f"{s}: payout_ok {r.get('payout_ok')}")
        if (r.get("common_max") is not None) != (cause == "paid_basis"):
            out.append(f"{s}: common_max {r.get('common_max')}")
    one = {r["symbol"] for r in WAREHOUSE.query(mod.handling_sql("symbol = 'FIFTH' OR symbol = 'O.QUIET'"))}
    if one != {"FIFTH"}:
        out.append(f"a condition with OR reads {sorted(one)}")
    return out


def table_failures(mod):
    """apply(): the two tables' values, the untouched rows and columns, and a table with no payout column."""
    con, out = leg(), []
    before = {(s, e): y for s, y, e in con.execute("SELECT symbol, dividendYield, filing_epoch FROM ratios_cache")
              .fetchall()}
    handled(mod, con, cash="cashflow_cache")
    rows = {r[0]: r[1:] for r in con.execute(
        "SELECT symbol, dividendYield, vendor_yield, yield_action, dividendPayoutRatio, period, avail_epoch "
        f"FROM ratios_cache WHERE filing_epoch = {EPOCH}").fetchall()}
    n = con.execute("SELECT count(*) FROM ratios_cache").fetchone()[0]
    if n != len(before):
        out.append(f"{n} ratios rows, want {len(before)}")
    for s, (y, vendor, action, payout, period, avail) in rows.items():
        cause, act, _, used = WANT.get(s, (None, None, None, before[(s, EPOCH)]))
        if (action, vendor) != (act, before[(s, EPOCH)]):
            out.append(f"{s}: action {action}, vendor yield {vendor}")
        if y != used and not (y is not None and used is not None and close_to(y, used)):
            out.append(f"{s}: yield {y}, want {used}")
        if (payout is None) != (cause == "paid_basis") or (period, avail) != ("FY", EPOCH + 1):
            out.append(f"{s}: payout {payout}, period {period}, avail_epoch {avail}")
    cash = con.execute(f"SELECT symbol, freeCashFlow, commonDividendsPaid FROM cashflow_cache "
                       f"WHERE filing_epoch = {EPOCH}").fetchall()
    gone = {s for s, fcf, paid in cash if fcf == 9.0 and paid is None}
    if gone != COMMON_GONE:
        out.append(f"common dividends gone on {sorted(gone)}")
    if [c for s, fcf, c in cash if fcf == 8.0 and c is not None] != [-40.0]:
        out.append("a second cash row within the limit isn't as it was")
    con = leg(payout=False)
    handled(mod, con)
    cols = [c[0] for c in con.execute("DESCRIBE ratios_cache").fetchall()]
    if cols != ["symbol", "dividendYield", "filing_epoch", "period", "avail_epoch", "vendor_yield", "yield_action"]:
        out.append(f"columns {cols}")
    if con.execute("SELECT count(*) FROM cashflow_cache WHERE symbol = 'COMMONOVER' AND commonDividendsPaid IS NULL"
                   ).fetchone()[0]:
        out.append("the cash table changed without being handed over")
    return out


def refusal_failures(mod):
    """Each state apply() or fetch() must refuse, with both tables as they were."""
    out = []
    snap = lambda con: [con.execute(f"SELECT * FROM {t} ORDER BY ALL").fetchall()
                        for t in ("ratios_cache", "cashflow_cache")]
    for label, spoil, kw in (
            ("a yield the vendor has changed", "UPDATE ratios_cache SET dividendYield = 0.051 WHERE symbol = 'PLAIN'", {}),
            ("a second yield for one year", "INSERT INTO ratios_cache SELECT * REPLACE (0.01 AS dividendYield) FROM "
             "ratios_cache WHERE symbol = 'PLAIN'", {}),
            ("a year with no handling row", "INSERT INTO ratios_cache SELECT * REPLACE ('NEW' AS symbol) FROM "
             "ratios_cache WHERE symbol = 'PLAIN'", {}),
            ("a yield that is gone since", "UPDATE ratios_cache SET dividendYield = NULL WHERE symbol = 'PLAIN'", {}),
            ("a yield that is 0 since", "UPDATE ratios_cache SET dividendYield = 0 WHERE symbol = 'PLAIN'", {}),
            ("an infinite yield", "INSERT INTO ratios_cache SELECT * REPLACE ('INFINITE' AS symbol, "
             "'inf'::DOUBLE AS dividendYield) FROM ratios_cache WHERE symbol = 'PLAIN'", {}),
            ("a cash table without the column", "ALTER TABLE cashflow_cache RENAME commonDividendsPaid TO paid",
             {"cash": "cashflow_cache"})):
        con = leg()
        con.execute(spoil)
        was = snap(con)
        try:
            handled(mod, con, **kw)
            out.append(f"not refused: {label}")
        except Exception:   # noqa: BLE001 - any refusal will do
            if snap(con) != was:
                out.append(f"a table changed on {label}")
    con = leg()
    h = handled(mod, con, cash="cashflow_cache")
    was = snap(con)
    try:
        h.apply(con, cash="cashflow_cache")
        out.append("not refused: a second apply")
    except ValueError:
        if snap(con) != was:
            out.append("a table changed on a second apply")
    try:
        mod.YieldHandling().fetch(Client(cut=True), leg(), "")
        out.append("not refused: a result the row cap cut")
    except Exception:   # noqa: BLE001
        pass
    con = leg()
    try:
        handled(mod, con, "symbol = 'NOBODY'")
        out.append("not refused: no handling rows beside positive yields")
    except ValueError:
        pass
    con.execute("DELETE FROM ratios_cache WHERE dividendYield > 0")
    h = handled(mod, con, "symbol = 'NOBODY'")   # again on the same connection
    if h.block()["rows"] or con.execute("SELECT count(yield_action) FROM ratios_cache").fetchone()[0]:
        out.append("a leg with no positive yield isn't empty")
    return out


def screen_failures(mod):
    """high-yield's own screen before and after: GONE leaves, though its 2019 row qualifies, and FIFTH's 14% ranks on
    its calendar's 5%, below OTHER's 7%."""
    topic, con = load_topic("high-yield"), audit.Warehouse([]).con
    rows = [("GONE", 0.10, 2020), ("GONE", 0.08, 2019), ("FIFTH", 0.14, 2020), ("OTHER", 0.07, 2020)]
    epoch = lambda y: utc_epoch(date(y, 12, 31))
    con.execute("CREATE TABLE ratios_cache(symbol VARCHAR, dividendYield DOUBLE, dividendPayoutRatio DOUBLE, "
                "debtToEquityRatio DOUBLE, filing_epoch BIGINT, avail_epoch BIGINT)")
    con.executemany("INSERT INTO ratios_cache VALUES (?, ?, 0.4, 0.5, ?, ?)",
                    [(s, y, epoch(n), epoch(n)) for s, y, n in rows])
    con.execute("CREATE TABLE metrics_cache AS SELECT symbol, 0.2 AS returnOnEquity, 1e12 AS marketCap, filing_epoch, "
                "avail_epoch FROM ratios_cache")
    con.execute("CREATE TABLE cashflow_cache AS SELECT symbol, 1e9 AS freeCashFlow, filing_epoch, avail_epoch "
                "FROM ratios_cache")
    screen = lambda: [s for s, _ in topic.screen_stocks(con, date(2021, 7, 1), 1e9)]
    out = [] if screen() == ["FIFTH", "GONE", "OTHER"] else [f"before: {screen()}"]
    con.execute("CREATE TABLE yield_handling AS SELECT * FROM (VALUES "
                f"('GONE', {epoch(2020)}, 'no_price', 'drop', NULL, 0.10, NULL, TRUE, NULL::DOUBLE), "
                f"('GONE', {epoch(2019)}, 'agrees', 'keep', NULL, 0.08, 0.08, TRUE, NULL), "
                f"('FIFTH', {epoch(2020)}, 'share_basis', 'replace', NULL, 0.14, 0.05, TRUE, NULL), "
                f"('OTHER', {epoch(2020)}, 'agrees', 'keep', NULL, 0.07, 0.07, TRUE, NULL)) t(symbol, filing_epoch, "
                "cause, action, guard, vendor_yield, used_yield, payout_ok, common_max)")
    con.execute("CREATE OR REPLACE TABLE yield_handling AS SELECT * REPLACE (vendor_yield::DOUBLE AS vendor_yield, "
                "used_yield::DOUBLE AS used_yield) FROM yield_handling")
    con.execute("UPDATE yield_handling SET vendor_yield = r.dividendYield FROM ratios_cache r "
                "WHERE r.symbol = yield_handling.symbol AND r.filing_epoch = yield_handling.filing_epoch")
    mod.YieldHandling().apply(con)
    return out + ([] if screen() == ["OTHER", "FIFTH"] else [f"after: {screen()}"])


def rule_failures(mod):
    """data_utils' yield rule on rule_vendor_sql: a corrected or dropped row passes it, any other is tested as before."""
    con, out = audit.Warehouse([]).con, []
    rule = yield_rule_sql(mod.rule_vendor_sql("r"), "r.paid", "r.cap", "r.trade", "r.report")
    for label, action, vendor, used, report, want in (
            ("replaced from 40%", REPLACE, 0.40, 0.05, "USD", None),
            ("replaced across currencies", REPLACE, 0.15, 0.05, "EUR", None),
            ("dropped", DROP, 0.40, None, "USD", None),
            ("guarded", GUARDED, 0.40, 0.40, "USD", "above_ceiling"),
            ("kept", KEEP, 0.40, 0.40, "USD", "above_ceiling"),
            ("kept across currencies", KEEP, 0.05, 0.05, "EUR", "cross_currency"),
            ("no yield", None, None, None, "USD", None)):
        got = con.execute(f"SELECT {rule} FROM (SELECT ?::VARCHAR AS yield_action, ?::DOUBLE AS vendor_yield, "
                          "?::DOUBLE AS dividendYield, -150.0 AS paid, 1000.0 AS cap, 'USD' AS trade, ? AS report) r",
                          [action, vendor, used, report]).fetchone()[0]
        if got != want:
            out.append(f"the yield rule on a row {label}: {got}, want {want}")
    return out


def record_failures(mod):
    """record() and block(): the leg's counts, a date's picks, a date recorded again, and the review list."""
    out, con = [], leg()
    h = handled(mod, con)
    first, second = date(2021, 7, 1), date(2022, 7, 1)
    h.record(con, [("PLAIN", EPOCH, 0), ("FIFTH", EPOCH, 0), ("GONE", EPOCH, 0)], second)
    h.record(con, [("PLAIN", EPOCH, 0)], second)   # the same date again, with fewer picks
    h.record(con, [("HALF", EPOCH, 0), ("HALF", EPOCH, 2), ("O.QUIET", EPOCH, 0), ("SHORT", EPOCH, 0),
                   ("PRICELOWNODIV", EPOCH, 1), ("FIFTH", EPOCH, 0), ("CNYPAID", EPOCH, 0)], first)
    h.record(con, [], date(2023, 7, 1))   # a screen with no picks
    b = h.block()
    count = lambda rows=0, keep=0, replace=0, guarded=0, drop=0: {"rows": rows, "keep": keep, "replace": replace,
                                                                  "guarded": guarded, "drop": drop}
    want = {"agrees": count(1, keep=1), "no_yield": count(1), "paid_basis": count(1, replace=1),
            "price_basis": count(1, guarded=1), "reads_low": count(2, keep=2),
            "share_basis": count(2, replace=1, guarded=1)}
    if b.get("picks") != want:
        out.append(f"picks {b.get('picks')}")
    review = [("FIFTH", 0, "share_basis", REPLACE, None, 0.25, 0.05), ("HALF", 2, "reads_low", KEEP, None, 0.025, 0.025),
              ("PRICELOWNODIV", 1, "price_basis", GUARDED, "no_calendar", 0.125, 0.125),
              ("SHORT", 0, "share_basis", GUARDED, "few_payments", 0.25, 0.25)]
    keys = ("rebalance_date", "symbol", "fy", "years_back", "cause", "action", "guard", "vendor_yield", "used_yield")
    if b.get("review") != [dict(zip(keys, ("2021-07-01", s, "2020-12-31", *rest))) for s, *rest in review]:
        out.append(f"review {b.get('review')}")
    causes = {c: 0 for c, _, _, _ in WANT.values()}
    for r in WAREHOUSE.query(mod.handling_sql()):
        causes[r["cause"]] += 1
    if {c: v["rows"] for c, v in b["rows"].items()} != causes or list(b["rows"]) != sorted(b["rows"]):
        out.append(f"rows {b['rows']}, want {causes}")
    if any(v["rows"] != v["keep"] + v["replace"] + v["guarded"] + v["drop"] for v in b["rows"].values()):
        out.append("a cause's actions don't add up to its rows")
    guarded = sum(v["guarded"] for v in b["rows"].values())
    if guarded != sum(1 for w in WANT.values() if w[1] == GUARDED):
        out.append(f"{guarded} guarded rows")
    if (b["version"], b["calendar_max"], b["usual_min_rows"], len(b["handling"])) != ("yh-1", 0.25, 3, 11) \
            or not b["rule"]:
        out.append("the block's version or settings")
    if json.dumps(handled(mod, leg(shuffled=True)).block()["rows"]) != json.dumps(b["rows"]):
        out.append("the block follows the order of the rows")
    return out


CHECKS = (decision_failures, table_failures, refusal_failures, screen_failures, rule_failures, record_failures)


def failures(mod, first=False):
    """Every check's failures, or the first failing check's; an exception in one is a failure of it."""
    out = []
    for check in CHECKS:
        if first and out:
            break
        try:
            out += check(mod)
        except Exception as e:   # noqa: BLE001 - a mutant may break the SQL itself
            out.append(f"{check.__name__}: {type(e).__name__}: {str(e)[:200]}")
    return out


def main():
    bad = failures(audit.load().causes)
    with open(PATHS["dividend_yield"]) as fh:
        text = fh.read()
    for name, key, value in SETTINGS:
        mod = audit.load().causes
        if key is None:
            setattr(mod, name, value)
        else:
            getattr(mod, name)[key] = value
        if not failures(mod, first=True):
            bad.append(f"mutant survived: {name} {key or ''} = {value}")
    for label, old, new in MUTANTS:
        if text.count(old) != 1:
            bad.append(f"mutant {label}: its anchor occurs {text.count(old)} times")
        elif not failures(audit.load(dividend_yield=text.replace(old, new)).causes, first=True):
            bad.append(f"mutant survived: {label}")
    for b in bad:
        print("FAIL", b)
    print(f"{len(WANT)} lines, {len(SETTINGS) + len(MUTANTS)} mutants: {'FAILED' if bad else 'ok'}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
