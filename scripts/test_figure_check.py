#!/usr/bin/env python3
"""Offline check that graham-net-net and graham-number leave out a line whose per-share figure its own statements
rule out (data_utils.load_figure_basis, figure_check_sql; no network).

A figure per share times a share count can't exceed what the statements hold: total current assets for the NCAV,
sqrt(22.5 x net income x equity) for the Graham Number. The count is market cap over the year-end close, or
weightedAverageShsOut without a close; after a split the price followed, the larger of the first times the split and
the second. Over 3x rules the line out; a line with neither count stays and
is counted as unchecked. Each case is one line of a made-up warehouse that the topic's own fetch and screen read. Every
mutant of data_utils.py or of a topic must trip a check, and not by an error.

Usage:
    python scripts/test_figure_check.py
"""
import contextlib
import io
import json
import os
import sys
import tempfile
from datetime import date, datetime, timedelta, timezone

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from bulk_rows import insert_rows  # noqa: E402
from lag_fixture import PeriodEndLag  # noqa: E402
from source_text import from_text  # noqa: E402
from test_data_checks import FakeClient  # noqa: E402
from window_mutants import mutated  # noqa: E402

NET, GN = "graham-net-net", "graham-number"
DAY = {NET: date(2020, 4, 1), GN: date(2020, 1, 1)}     # a rebalance of each topic
FINAL = {NET: date(2025, 4, 1), GN: date(2025, 1, 1)}   # its last date, an exit only
FY, OLD_FY, FINAL_FY = date(2019, 6, 30), date(2018, 12, 31), date(2024, 6, 30)
NEXT_FY, THIRD_FY = date(2020, 6, 30), date(2021, 6, 30)
FLOOR = 1e6
NAN, INF = float("nan"), float("inf")
IN, OUT, UNCHECKED = "in", "out", "unchecked"


def ep(d):
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp())


def days(n):
    return FY + timedelta(days=n)


# ---- one line per case. A sound line: figure 10 a share, price 5, 100M shares, cap 500M, year-end close 5, bound 1bn,
# so either share count gives 1.0x the bound. `bars`: (day, close, adjClose) around the year end.
SOUND = {"fig": 10.0, "price": 5.0, "shares": 100e6, "cap": 500e6, "bound": 1e9, "bars": [(FY, 5.0, 5.0)],
         "quote": "USD", "ccy": "USD"}
NO_BARS = {"bars": []}
PRESPLIT = {"fig": 40.0, "shares": 25e6, "bars": [(FY, 20.0, 20.0)]}     # SOUND before a 4:1 split
CASES = {
    "SOUND": ({}, IN),
    # one count over at a time: the statement's can be on another split basis than the price, so the cap's decides
    "SHARES": ({"shares": 400e6}, IN),
    "SPLIT": ({"cap": 2e9}, OUT),
    # a split since the year end: the figure and the year-end close are per old share, the price per new share. Its day in
    # the calendar can be up to a year after the entry, and counts only once the price has fallen with it
    "SPLITON": ({**PRESPLIT, "splits": [("entry", 0, 4, 1)]}, OUT),
    "SPLITYEAR": ({**PRESPLIT, "splits": [("entry", 365, 4, 1)]}, OUT),
    "SPLITOVER": ({**PRESPLIT, "splits": [("entry", 366, 4, 1)]}, IN),
    "SPLITLATE": ({**PRESPLIT, "price": 20.0, "splits": [("entry", 1, 4, 1)]}, IN),
    "SPLITDONE": ({"shares": 400e6, "splits": [("entry", 0, 4, 1)]}, IN),
    # a stray bar on the old basis between the two days
    "SPLITSTRAY": ({"moves": [("entry", -3, 20.0)], "splits": [("entry", 0, 4, 1)]}, IN),
    "SPLITFY": ({**PRESPLIT, "splits": [("fy", 0, 4, 1)]}, IN),
    # the fall is at least the square root of the ratio, on adjClose: here a dividend of 7 a share took the close down
    "SPLITROOT": ({**PRESPLIT, "price": 10.0, "splits": [("entry", 0, 4, 1)]}, OUT),
    "SPLITLESS": ({**PRESPLIT, "price": 10.01, "splits": [("entry", 0, 4, 1)]}, IN),
    "SPLITDIV": ({"shares": 400e6, "cap": 1.2e9, "bars": [(FY, 12.0, 5.0)], "splits": [("entry", 0, 4, 1)]}, IN),
    **{f"SPLIT{k}": ({**PRESPLIT, "bars": [(FY, 20.0, v)], "splits": [("entry", 0, 4, 1)]}, IN)
       for k, v in (("NAN", NAN), ("INF", INF), ("ZERO", 0.0))},
    # one bar gives both prices: of two on the day the higher adjClose, and none when the newest has none
    "SPLITBARS": ({**PRESPLIT, "bars": [(FY, 20.0, 5.0), (FY, 20.0, 20.0)], "splits": [("entry", 0, 4, 1)]}, OUT),
    "SPLITNULL": ({**PRESPLIT, "bars": [(days(-1), 20.0, 20.0), (FY, 20.0, None)], "splits": [("entry", 0, 4, 1)]}, IN),
    **{f"SPLITBAR{k}": ({**PRESPLIT, "bars": [(FY, 20.0, v), (FY, 20.0, 20.0)], "splits": [("entry", 0, 4, 1)]}, OUT)
       for k, v in (("INF", INF), ("NAN", NAN))},
    # a calendar row that is no ratio, before a split that is
    **{f"SPLITBAD{k}": ({**PRESPLIT, "splits": [("fy", 9, new, old), ("entry", 0, 4, 1)]}, OUT)
       for k, new, old in (("0", 1, 0), ("INF", INF, 1), ("NAN", NAN, 1))},
    # the smallest split read, one just under it, and a reverse split
    "SPLITHALF": ({"price": 3.0, "shares": 400e6, "splits": [("entry", 0, 3, 2)]}, OUT),
    "SPLITUNDER": ({"price": 3.0, "shares": 400e6, "splits": [("entry", 0, 149, 100)]}, IN),
    "REVERSE": ({"cap": 2e9, "splits": [("fy", 9, 1, 4)]}, OUT),
    # SBSP3.SA: the vendor's cap is four times too small, and the statement counts the new shares
    "SPLITCAP": ({**PRESPLIT, "cap": 125e6, "shares": 100e6, "splits": [("entry", 0, 4, 1)]}, OUT),
    # two splits of 2:1, one listed on two days, and a second one the price hasn't followed yet
    "SPLITTWO": ({**PRESPLIT, "splits": [("fy", 9, 2, 1), ("entry", 0, 2, 1)]}, OUT),
    "SPLITTWICE": ({"fig": 20.0, "shares": 50e6, "bars": [(FY, 10.0, 10.0)],
                    "splits": [("entry", 0, 2, 1), ("entry", 1, 2, 1)]}, IN),
    "SPLITNEXT": ({**PRESPLIT, "splits": [("fy", 9, 4, 1), ("entry", 99, 10, 1)]}, OUT),
    # 2 and 8 are as near to a fall of 4: the first split counts
    "SPLITEVEN": ({**PRESPLIT, "splits": [("fy", 9, 2, 1), ("entry", 0, 4, 1)]}, IN),
    # the next year's count, not public at the entry: the same, twice and four times this year's, then one without a cap
    **{f"STEP{k}": ({**PRESPLIT, "splits": [("entry", 0, 4, 1)], "next": [(NEXT_FY, cap)]}, want)
       for k, cap, want in (("1", 125e6, IN), ("UNDER", 249e6, IN), ("2", 250e6, OUT), ("4", 500e6, OUT), ("NONE", 0.0, OUT))},
    # only the next year's: not the one after it when that year has no cap or no row, nor one over 540 days on
    "STEPGAP": ({**PRESPLIT, "splits": [("entry", 0, 4, 1)], "next": [(days(300), 0.0), (days(540), 125e6)]}, OUT),
    "STEPNOBAR": ({**PRESPLIT, "splits": [("entry", 0, 4, 1)],
                   "next": [(days(300), 500e6, None), (days(540), 125e6)]}, OUT),
    # a second metric row of the next year whose cap is no number
    **{f"STEP{k}": ({**PRESPLIT, "splits": [("entry", 0, 4, 1)], "next": [(NEXT_FY, 125e6), (NEXT_FY, v)]}, IN)
       for k, v in (("INF", INF), ("NAN", NAN))},
    # a next year that ended before the split can't show it; the first year to end on its day or later can
    **{f"STEPOVER{k}": ({**PRESPLIT, "splits": [("entry", after, 4, 1)], "next": [(-21, 125e6), *third]}, want)
       for k, after, third, want in (("", -5, (), OUT), ("4", -5, [(345, 500e6)], OUT), ("1", -5, [(345, 125e6)], IN),
                                     ("SAME", -21, (), IN), ("ENTRY", 0, (), OUT))},
    # a split still to come: the next year decides, whatever a later one shows
    **{f"STEPAHEAD{k}": ({**PRESPLIT, "splits": [("entry", 1, 4, 1)], "next": [(-21, 125e6), (345, cap)]}, IN)
       for k, cap in (("1", 125e6), ("4", 500e6))},
    **{f"STEPAHEAD{n}": ({**PRESPLIT, "splits": [("entry", 1, 4, 1)], "next": [(days(n), 125e6)]}, want)
       for n, want in ((540, IN), (541, OUT))},
    "STEPABSENT": ({**PRESPLIT, "splits": [("entry", 0, 4, 1)], "next": [(THIRD_FY, 125e6)]}, OUT),
    **{f"STEP{n}": ({**PRESPLIT, "splits": [("entry", 0, 4, 1)], "next": [(days(n), 125e6)]}, want)
       for n, want in ((540, IN), (541, OUT))},
    # the limit: 3.0 on each count, a decimal product DuckDB rounds up, then just over
    "AT3S": ({"shares": 300e6, **NO_BARS}, IN),
    "AT3C": ({"cap": 1.5e9}, IN),
    "DECI": ({"fig": 1.12, "price": 0.9, "shares": 300e6, "cap": 90e6, "bound": 112e6, **NO_BARS}, IN),
    "OVERS": ({"shares": 301e6, **NO_BARS}, OUT),
    "OVERC": ({"cap": 1.505e9}, OUT),
    # nothing to test with
    "NOBAL": ({"no_balance": True}, UNCHECKED),
    "NOARMS": ({"shares": None, **NO_BARS}, UNCHECKED),
    # one count missing: the other decides
    "CAPIN": ({"shares": None}, IN),
    "CAPOUT": ({"shares": None, "cap": 2e9}, OUT),
    "SHSIN": (NO_BARS, IN),
    "SHSOUT": ({"shares": 400e6, **NO_BARS}, OUT),
    # units: the cap / close count needs the figure in the price's unit
    "PENCE": ({"quote": "GBp", "ccy": "GBP", "price": 500.0, "bars": [(FY, 500.0, 500.0)]}, IN),
    "PENCEX": ({"quote": "GBp", "ccy": "GBP", "price": 500.0, "bars": [(FY, 500.0, 500.0)], "cap": 2e9}, OUT),
    "RUPEE": ({"ccy": "INR", "fig": 750.0, "cap": 500e6 * 75, "bound": 75e9}, IN),
    "RUPEEX": ({"ccy": "INR", "fig": 750.0, "cap": 2e9 * 75, "bound": 75e9}, OUT),
    # the lira goes from 5 to 20 a dollar between the year end and the rebalance: the year end's rate gives the count
    "DRIFT": ({"quote": "TRY", "price": 40.0, "bars": [(FY, 25.0, 25.0)]}, IN),
    "DRIFTX": ({"ccy": "TRY", "fig": 200.0, "cap": 1e10, "bound": 2e10}, OUT),
    # a rate 7 days old still serves, one 8 days old doesn't, on either side of the pair
    "RATE7": ({"ccy": "PLN", "fig": 40.0, "cap": 8e9, "bound": 4e9}, OUT),
    "RATE8": ({"ccy": "CZK", "fig": 40.0, "cap": 8e9, "bound": 4e9}, IN),
    "QUOTE7": ({"quote": "PLN", "price": 20.0, "cap": 2e9, "bars": [(FY, 20.0, 20.0)]}, OUT),
    "QUOTE8": ({"quote": "CZK", "price": 20.0, "cap": 2e9, "bars": [(FY, 20.0, 20.0)]}, IN),
    # the year-end close: close and not adjClose, the newest in the 12 days to the period end
    "ADJ": ({"bars": [(FY, 5.0, 1.0)]}, IN),
    "DAY12": ({"bars": [(days(-12), 1.0, 1.0)]}, OUT),
    "DAY13": ({"bars": [(days(-13), 1.0, 1.0)]}, IN),
    "AFTER": ({"bars": [(days(1), 1.0, 1.0)]}, IN),
    "NEWEST": ({"bars": [(days(-10), 1.0, 1.0), (days(-1), 5.0, 5.0)]}, IN),
    "ZEROCL": ({"shares": None, "bars": [(days(-1), 5.0, 5.0), (FY, 0.0, 0.0)]}, IN),
    # a statement in another currency than the figure is no bound
    "CCYBAL": ({"balance_ccy": "EUR", "bound": 1e6}, UNCHECKED),
    # and one beside it in the figure's own currency still is
    "TWOBAL": ({"bound": 1e6, "second": {"balance_ccy": "EUR", "income_ccy": "EUR", "bound": 1e12}}, OUT),
    "TWOINC": ({"second": {"income_ccy": "EUR", "shares": 900e6}, **NO_BARS}, IN),
    # unusable numbers switch off their own count or bound
    **{f"SH{k}": ({"shares": v, **NO_BARS}, UNCHECKED) for k, v in (("NAN", NAN), ("INF", INF), ("ZERO", 0.0), ("NEG", -400e6))},
    **{f"SX{k}": ({"shares": v, "cap": 2e9}, OUT) for k, v in (("NAN", NAN), ("INF", INF), ("ZERO", 0.0), ("NEG", -1.0))},
    **{f"CL{k}": ({"bars": [(FY, v, v)]}, IN) for k, v in (("NAN", NAN), ("INF", INF), ("NEG", -5.0))},
    **{f"CAP{k}": ({"cap": v}, IN) for k, v in (("NAN", NAN), ("INF", INF))},
    # the latest filing decides, and only its own statements test it
    "LASTBAD": ({"cap": 2e9, "older": {}}, OUT),
    "LASTOK": ({"older": {"cap": 2e9, "shares": 900e6, "bound": 1e6}}, IN),
    # a quarter that ends on the same day isn't the year's statement
    "QUARTER": ({"quarter": {"shares": 900e6}, **NO_BARS}, IN),
    "QUARTERX": ({"bound": 1e6, "quarter": {"bound": 1e12}}, OUT),
    # priced above its figure: ruled out, but no candidate, so not counted
    "ABOVE": ({"price": 20.0, "cap": 2e9}, OUT),
}
ONLY = {
    NET: {
        # a second metric row, not the one the screen takes, has the next year's count already
        "STEPTWIN": ({**PRESPLIT, "splits": [("entry", 0, 4, 1)], "next": [(NEXT_FY, 500e6)],
                      "twin_metric": {"fig": 10.0, "cap": 2e9}}, OUT),
        # LOAN on 2025-12-31: receivables of 60bn inside current assets of 1.87M, and the figure follows them
        "LOANLIKE": ({"fig": 3964.8, "price": 3.5, "shares": 11438024.0, "cap": 53186811.6, "bound": 1871064.0,
                      "bars": [(FY, 4.65, 4.65)], "parts": (204889000.0, 60218841000.0, 0.0, 19251187.0)}, OUT),
        "INCCCY": ({"income_ccy": "EUR"}, IN),              # the NCAV bound reads no income, and shares have no currency
        "CANEG": ({"bound": -1e9}, UNCHECKED),
        # an insurer or broker reports no current assets and the vendor writes 0: total assets are the limit
        "ZEROCA": ({"bound": 0.0, "ta": 1e9}, IN),
        "ZEROCAX": ({"bound": 0.0, "ta": 1e8}, OUT),
        "ZEROTA": ({"bound": 0.0, "ta": 0.0}, UNCHECKED),
        "INFTA": ({"bound": 0.0, "ta": INF}, UNCHECKED),
        "CANAN": ({"bound": NAN}, UNCHECKED),
        "CAINF": ({"bound": INF}, UNCHECKED),
    },
    GN: {
        "LOSS": ({"ni": -1e8, "eq": 1e9}, OUT),
        "LOSSNA": ({"ni": -1e8, "eq": 1e9, "shares": None, **NO_BARS}, UNCHECKED),
        "NEGEQ": ({"ni": 1e8, "eq": -1e9}, OUT),
        "BOTHNEG": ({"ni": -1e9, "eq": -1e10}, OUT),        # their product alone would allow the figure
        "ZERONI": ({"ni": 0.0, "eq": 1e9}, UNCHECKED),
        "ZEROEQ": ({"ni": 1e8, "eq": 0.0}, UNCHECKED),
        "NONI": ({"ni": None, "eq": 1e9}, UNCHECKED),
        "NOEQ": ({"ni": 1e8, "eq": None}, UNCHECKED),
        "NANNI": ({"ni": NAN, "eq": 1e9}, UNCHECKED),
        "INFEQ": ({"ni": 1e8, "eq": INF}, UNCHECKED),
        "INCCCY": ({"income_ccy": "EUR", "ni": 1.0, "eq": 1e9}, UNCHECKED),
    },
}
# Twins on one ISIN: TWA sorts first, so it takes the slot unless it is ruled out before the dedup
TWINS = {"TWA": ({"cap": 2e9}, OUT), "TWB": ({}, IN)}
RECEIPT = "ADRX"        # a receipt across currencies: dropped by the currency rule, in neither figure count


def cases(topic):
    return {**CASES, **ONLY[topic], **TWINS}


def statements(topic, spec):
    """(balance values, income values) that give the topic's bound: totalCurrentAssets, equity, the NCAV parts; net
    income, shares."""
    b = spec["bound"]
    ni, eq = spec.get("ni", None if b is None else b / 22.5), spec.get("eq", b)     # sqrt(22.5 x b / 22.5 x b) = b
    parts = spec.get("parts", (0.0, 0.0, 0.0, 0.0))
    return (b, eq, spec.get("ta", 1e12), *parts), (ni, spec["shares"])


TABLES = {
    "profile": "symbol VARCHAR, exchange VARCHAR, country VARCHAR, isin VARCHAR, isActivelyTrading BOOLEAN,"
               " currency VARCHAR, isAdr BOOLEAN",
    "key_metrics": "symbol VARCHAR, period VARCHAR, date DATE, dateEpoch UINTEGER, grahamNetNet DOUBLE,"
                   " grahamNumber DOUBLE, marketCap DOUBLE, currentRatio DOUBLE, reportedCurrency VARCHAR",
    "balance_sheet": "symbol VARCHAR, period VARCHAR, date DATE, dateEpoch UINTEGER, reportedCurrency VARCHAR,"
                     " totalCurrentAssets DOUBLE, totalStockholdersEquity DOUBLE, totalAssets DOUBLE, cashAndShortTermInvestments DOUBLE,"
                     " netReceivables DOUBLE, inventory DOUBLE, totalLiabilities DOUBLE",
    "income_statement": "symbol VARCHAR, period VARCHAR, date DATE, dateEpoch UINTEGER, reportedCurrency VARCHAR,"
                        " netIncome DOUBLE, weightedAverageShsOut DOUBLE",
    "stock_eod": "symbol VARCHAR, date DATE, dateEpoch UINTEGER, close DOUBLE, adjClose DOUBLE, volume DOUBLE",
    "forex_prices_daily": "symbol VARCHAR, date DATE, dateEpoch UINTEGER, close DOUBLE",
    "splits_calendar": "symbol VARCHAR, date DATE, dateEpoch UINTEGER, numerator DOUBLE, denominator DOUBLE",
}


class Source:
    """The made-up warehouse: rows gathered per table, then loaded in the order given (or reversed)."""

    def __init__(self, topic):
        self.topic, self.rows = topic, {t: [] for t in TABLES}

    def fy(self, sym, spec, fy, period="FY"):
        s = {**SOUND, **spec}
        bal, inc = statements(self.topic, s)
        if period == "FY":
            self.rows["key_metrics"].append((sym, period, fy, ep(fy), s["fig"], s["fig"], s["cap"], 2.0, s["ccy"]))
        if not s.get("no_balance"):
            self.rows["balance_sheet"].append((sym, period, fy, ep(fy), s.get("balance_ccy", s["ccy"]), *bal))
        self.rows["income_statement"].append((sym, period, fy, ep(fy), s.get("income_ccy", s["ccy"]), *inc))

    def bar(self, sym, day, close, adj="close"):
        self.rows["stock_eod"].append((sym, day, ep(day), close, close if adj == "close" else adj, 1e6))

    def line(self, sym, spec, fy=FY, day=None, isin=None, adr=False):
        s = {**SOUND, **spec}
        self.rows["profile"].append((sym, "NYSE", "US", isin or f"US{sym:0<10}", True, s["quote"], adr))
        self.fy(sym, spec, fy)
        if "older" in s:
            self.fy(sym, s["older"], OLD_FY)
        entry = (day or DAY[self.topic]) + timedelta(days=1)
        for d, cap, *close in s.get("next", ()):        # d: a date, or days from the entry
            d = entry + timedelta(days=d) if isinstance(d, int) else d
            self.fy(sym, {**spec, "cap": cap}, d)
            if close != [None]:
                self.bar(sym, d, 5.0)
        if "twin_metric" in s:
            self.fy(sym, {**spec, **s["twin_metric"]}, fy)
            self.rows["balance_sheet"].pop()
            self.rows["income_statement"].pop()
        if "second" in s:
            self.fy(sym, s["second"], fy)
            self.rows["key_metrics"].pop()
        if "quarter" in s:
            self.fy(sym, s["quarter"], fy, period="Q4")
        for d, close, adj in s["bars"]:
            self.bar(sym, d + (fy - FY), close, adj)
        self.bar(sym, entry, s["price"])
        base = {"entry": entry, "fy": fy}
        for start, after, close in s.get("moves", ()):
            self.bar(sym, base[start] + timedelta(days=after), close)
        for start, after, new, old in s.get("splits", ()):
            d = base[start] + timedelta(days=after)
            self.rows["splits_calendar"].append((sym, d, ep(d), new, old))

    def fx(self, day):
        # Size reads the previous close. The figure's own rate still comes from the entry bar.
        for ccy, rate in (("GBP", 0.8), ("INR", 75.0), ("TWD", 30.0), ("TRY", 20.0), ("PLN", 4.0), ("CZK", 4.0)):
            before = day - timedelta(days=2)
            self.rows["forex_prices_daily"].append((f"USD{ccy}", before, ep(before), rate))
        for ccy, rate, year_end, age in (("INR", 75.0, 75.0, 0), ("TWD", 30.0, 30.0, 0), ("EUR", 0.9, 0.9, 0),
                                         ("TRY", 20.0, 5.0, 0), ("PLN", 4.0, 4.0, 7), ("CZK", 4.0, 4.0, 8)):
            for d, x in ((day, rate), (days(-age), year_end)):
                self.rows["forex_prices_daily"].append((f"USD{ccy}", d, ep(d), x))

    def db(self, backwards=False):
        con = duckdb.connect()
        for table, cols in TABLES.items():
            con.execute(f"CREATE TABLE {table}({cols})")
            insert_rows(con, table, self.rows[table][::-1] if backwards else self.rows[table])
        return con


def case_source(topic):
    src = Source(topic)
    for sym, (spec, _) in cases(topic).items():
        src.line(sym, spec, isin="US00000TWIN1" if sym in TWINS else None)
    src.line(RECEIPT, {"ccy": "TWD", "fig": 300.0, "cap": 2e9}, adr=True)
    src.fx(DAY[topic] + timedelta(days=1))
    return src


def basis_query(sql):
    return "totalCurrentAssets" in sql or "totalStockholdersEquity" in sql


class Client(FakeClient):
    """CetaResearch on a source database. `basis` changes what the statement query returns: "cut" flags it as cut by
    the row cap, "empty" sends a typed file with no rows, "bytes" nothing at all, "fail" raises."""

    def __init__(self, src, basis=None):
        super().__init__(src)
        self.basis, self.last_query_cut = basis, None

    def query(self, sql, format="json", **kw):
        mode = self.basis if basis_query(sql) else None
        self.last_query_cut = mode == "cut"
        if mode == "fail":
            raise ConnectionError("the statement query failed")
        if mode == "bytes":
            return b""
        return super().query(f"SELECT * FROM ({sql}) LIMIT 0" if mode == "empty" else sql, format=format, **kw)


def load(topic, edits=()):
    """The topic's module, with `edits` applied to whichever of its source and data_utils.py holds each anchor."""
    path = os.path.join(ROOT, topic, "backtest.py")
    with open(path) as fh, mutated(fh.read(), edits, "data_utils") as src:
        return from_text(src, path, topic.replace("-", "_"))


def fetch(mod, client, topic):
    with contextlib.redirect_stdout(io.StringIO()):
        return mod.fetch_data_via_api(client, ["NYSE"], [DAY[topic]], lag=PeriodEndLag(45))


def conv(mod, con, topic):
    ctes, params = (mod.ncav_lines_sql if topic == NET else mod.gn_lines_sql)(DAY[topic], FLOOR)
    return con.execute(ctes + " SELECT symbol, ruled_out, unchecked FROM conv", params).fetchall()


def book(mod, con, topic):
    mod.MAX_STOCKS = 1000
    return {r[0] for r in mod.screen_stocks(con, DAY[topic], FLOOR)}


def screen_failures(mod, topic):
    out, want = [], {s: w for s, (_, w) in cases(topic).items()}
    con = fetch(mod, Client(case_source(topic).db()), topic)
    rows = conv(mod, con, topic)
    if (RECEIPT, True, False) not in rows:
        out.append("the receipt isn't over its limit, so its absence from the counts shows nothing")
    rows = [r for r in rows if r[0] != RECEIPT]
    out += [f"{s}: a flag is NULL ({r}, {u})" for s, r, u in rows if r is None or u is None]
    if sorted(r[0] for r in rows) != sorted(want):
        out.append(f"conv holds {len(rows)} rows for {len(want)} lines")
    got = {s: OUT if r else UNCHECKED if u else IN for s, r, u in rows}
    out += [f"{s}: {got.get(s)}, want {w}" for s, w in want.items() if got.get(s) != w]
    held = {s for s, w in want.items() if w != OUT}
    if book(mod, con, topic) != held:
        out.append(f"book differs by {sorted(book(mod, con, topic) ^ held)}")
    n_out = sum(w == OUT for s, w in want.items() if s != "ABOVE")
    counts = tuple(mod.figure_counts(con, DAY[topic], FLOOR))
    if counts != (n_out, sum(w == UNCHECKED for w in want.values())):
        out.append(f"counts {counts}, want {n_out} ruled out")
    if mod.ccy_excluded(con, DAY[topic], FLOOR) != 1:
        out.append("the currency count changed")
    return out


def order_failures(mod, topic):
    """Two statements, two bars or two metric rows on one date: one conv row, and the same answer whichever came first."""
    src = Source(topic)
    for sym, spec in (("DUPB", {"bound": 1e6}), ("DUPI", {"shares": 900e6})):
        src.line(sym, NO_BARS)
        src.fy(sym, spec, FY)
        src.rows["key_metrics"].pop()
    src.line("DUPC", {})
    src.bar("DUPC", FY, 1.0)
    src.line("DUPM", {})
    src.rows["key_metrics"].append(src.rows["key_metrics"][-1][:-1] + ("EUR",))
    got = [sorted(conv(mod, fetch(mod, Client(src.db(back)), topic), topic)) for back in (False, True)]
    out = [] if got[0] == got[1] else [f"the answer follows the row order: {got}"]
    there, back = (dict((r[0], r[1:]) for r in conv(mod, fetch(mod, Client(case_source(topic).db(b)), topic), topic))
                   for b in (False, True))
    out += [f"{s}: the row order changes it" for s in there if there[s] != back.get(s)]
    if [r[0] for r in got[0]] != ["DUPB", "DUPC", "DUPI", "DUPM"]:
        out.append(f"duplicate rows give {len(got[0])} conv rows for 4 lines")
    return out


def fetch_failures(mod, topic):
    out, src = [], case_source(topic)
    for basis, what in (("cut", "a cut result"), ("empty", "an empty file"), ("bytes", "no file")):
        try:
            fetch(mod, Client(src.db(), basis), topic)
            out.append(f"{what} from the statement query passes")
        except RuntimeError:
            pass
    try:
        fetch(mod, Client(src.db(), "fail"), topic)
        out.append("a failed statement query passes")
    except ConnectionError:
        pass
    return out


def results_failures(mod, topic):
    """main()'s results block. One line of each kind on one rebalance, too few to invest, so a cash period counts;
    and a ruled-out line on the last date, which is only an exit. BIG: over each topic's own size floor."""
    big = {"cap": 5e9, "shares": 1e9, "bound": 1e10}
    src = Source(topic)
    src.line("GOOD", big)
    src.line("BAD", {**big, "cap": 2e10}, isin="US00000TWIN1")
    src.line("BADTWIN", {**big, "cap": 2e10}, isin="US00000TWIN1")
    src.line("NOTEST", {**big, "no_balance": True})
    src.line("DEAR", {**big, "price": 20.0, "cap": 2e10})
    src.line(RECEIPT, {**big, "ccy": "TWD", "fig": 300.0, "cap": 2e10}, adr=True)
    src.line("LATE", {**big, "cap": 2e10}, fy=FINAL_FY, day=FINAL[topic])
    grid = [date(y, DAY[topic].month, 1) for y in range(2000, 2026)]
    for k, d in enumerate(grid):
        src.fx(d + timedelta(days=1))
        for n in (0, 1, 2):
            src.bar("SPY", d + timedelta(days=n), 100.0 + k + (k % 3))
    con = src.db()
    argv, saved = sys.argv, (mod.CetaResearch, mod.LagRule)
    lag = PeriodEndLag(45)
    lag.block = lambda: {}
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "r.json")
        sys.argv = ["backtest.py", "--exchange", "NYSE", "--exit-method", "drop", "--output", path]
        mod.CetaResearch, mod.LagRule = (lambda *a, **k: Client(con)), (lambda *a, **k: lag)
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                mod.main()
            with open(path) as fh:
                block = json.load(fh).get("figure_check")
        finally:
            sys.argv, (mod.CetaResearch, mod.LagRule) = argv, saved
    first = 2001 if topic == NET else 2000
    want = {k: {"total": n, "by_period": {d.isoformat(): n * (d == DAY[topic]) for d in grid
                                          if first <= d.year < 2025}} for k, n in (("ruled_out", 2), ("unchecked", 1))}
    want["max_multiple"] = 3.0
    return [] if block == want else [f"results block {block}"]


CHECKS = (screen_failures, order_failures, fetch_failures, results_failures)


def failures(topic, edits=(), wanted=None):
    """What the checks say; with `wanted`, only up to the first check that fails with it."""
    out = []
    mod = load(topic, edits)
    for check in CHECKS:
        try:
            out += check(mod, topic)
        except Exception as e:
            out.append(f"error: {check.__name__}: {type(e).__name__}: {str(e).splitlines()[0][:160]}")
        if wanted and caught(out, wanted):
            break
    return out


def caught(found, wanted):
    return any(wanted in x and not x.startswith("error:") for x in found)


# ---- every rule can fail: name -> (topics, [(anchor, its replacement)], what a failure must say)
FIG = {NET: "ncav", GN: "gn"}
BOTH = (NET, GN)
QUARTER = " AND s.period = 'FY'"
MUTANTS = {
    "no statement-share count": (BOTH, [("isfinite(b.shares) THEN b.shares END", "isfinite(b.shares) THEN NULL::DOUBLE END")], "SHSOUT: unchecked"),
    "no cap / close count": (BOTH, [("p.marketCap / b.year_close", "NULL::DOUBLE")], "SPLIT: in"),
    "bound from the parts": ((NET,), [('_fy_statement_sql("balance_sheet", [amount, *others])', '_fy_statement_sql("balance_sheet",'
                                       ' [amount, *others]).replace("s.totalCurrentAssets::DOUBLE", "(s.cashAndShortTermInvestments'
                                       ' + s.netReceivables + s.inventory)")')], "LOANLIKE: in"),
    "limit 2": (BOTH, [("FIGURE_MAX_MULTIPLE = 3.0", "FIGURE_MAX_MULTIPLE = 2.0")], "AT3S: out"),
    "limit 10": (BOTH, [("FIGURE_MAX_MULTIPLE = 3.0", "FIGURE_MAX_MULTIPLE = 10.0")], "OVERC: in"),
    "no room for rounding": ((NET,), [(" * bound * (1 + 1e-9)", " * bound")], "DECI: out"),
    "nothing to test with means out": (BOTH, [("(1 + 1e-9), FALSE)", "(1 + 1e-9), TRUE)")], "NOBAL: out"),
    "either count over": (BOTH, [("COALESCE(by_cap, by_statement)", "GREATEST(by_cap, by_statement)")], "SHARES: out"),
    "the statement's count first": (BOTH, [("COALESCE(by_cap, by_statement)", "COALESCE(by_statement, by_cap)")],
                                    "SPLIT: in"),
    "both counts needed": (BOTH, [("COALESCE(by_cap, by_statement)", "by_cap + 0 * by_statement")], "CAPOUT: unchecked"),
    "no split": (BOTH, [("THEN GREATEST(by_cap * since, by_statement)", "THEN by_cap")], "SPLITON: in"),
    "the cap's count alone after a split": (BOTH, [("GREATEST(by_cap * since, by_statement)", "by_cap * since")],
                                            "SPLITCAP: in"),
    "the larger count, no split applied": (BOTH, [("GREATEST(by_cap * since,", "GREATEST(by_cap,")], "SPLITON: in"),
    "a split the price didn't follow": (BOTH, [("fell >= sqrt(since) AND", "since > 1 AND")], "SPLITDONE: out"),
    "a fall over the root only": (BOTH, [("fell >= sqrt(since)", "fell > sqrt(since)")], "SPLITROOT: in"),
    "a fall just under the root": (BOTH, [("fell >= sqrt(since)", "fell >= 0.999 * sqrt(since)")], "SPLITLESS: out"),
    "the close's fall": (BOTH, [("'adj': e.adjClose", "'adj': e.close")],
                         "SPLITDIV: out"),
    "a NaN or infinite adjClose": (BOTH, [("CASE WHEN isfinite(c.year_adj) THEN c.year_adj END", "c.year_adj")],
                                   "SPLITNAN: out"),
    "the next year unread": (BOTH, [(" AND (later_count IS NULL OR later_count >= by_cap * sqrt(since))", "")], "STEP1: out"),
    "a next year needed": (BOTH, [("(later_count IS NULL OR later_count", "(later_count")], "SPLITON: in"),
    "a step over the root only": (BOTH, [("later_count >= by_cap", "later_count > by_cap")], "STEP2: in"),
    "a step just under the root": (BOTH, [("later_count >= by_cap", "later_count >= 0.99 * by_cap")], "STEPUNDER: out"),
    "a next year without a cap": (BOTH, [("CASE WHEN k.marketCap > 0", "CASE WHEN k.marketCap >= 0")], "STEPNONE: in"),
    "the year before as the next": (BOTH, [("LEAD(count)", "LAG(count)")], "STEPAHEAD1: out"),
    "the next year for a past split": (BOTH, [("THEN split.count ELSE next_count", "THEN next_count ELSE next_count")], "STEPOVER: in"),
    "the year after a coming split": (BOTH, [("THEN split.count ELSE next_count", "THEN split.count ELSE split.count")],
                                      "STEPAHEAD4: out"),
    "a split on the entry day to come": (BOTH, [("split.day <= trade_epoch", "split.day < trade_epoch")], "STEPOVERENTRY: in"),
    "a split the day after passed": (BOTH, [("split.day <= trade_epoch", "split.day <= trade_epoch + 86400")], "STEPAHEAD4: out"),
    "a year ending on the split's day unread": (BOTH, [("p.day <= n.filing_epoch", "p.day < n.filing_epoch")], "STEPOVERSAME: out"),
    "the next year with a count": (BOTH, [("WHERE k.period = 'FY' AND k.symbol IN", "WHERE k.period = 'FY' AND"
                                           " k.marketCap > 0 AND k.symbol IN")], "STEPGAP: in"),
    "a next year at any distance": (BOTH, [("<= {FIGURE_NEXT_YEAR_DAYS * 86400}", "> 0")], "STEPABSENT: in"),
    "a next year 539 days on": (BOTH, [("FIGURE_NEXT_YEAR_DAYS = 540", "FIGURE_NEXT_YEAR_DAYS = 539")], "STEP540: out"),
    "a next year 541 days on": (BOTH, [("FIGURE_NEXT_YEAR_DAYS = 540", "FIGURE_NEXT_YEAR_DAYS = 541")], "STEP541: in"),
    "another metric row's count": ((NET,), [("later_count >= by_cap * sqrt(since)", "later_count >= (SELECT MAX(m.cap) FROM"
                                             " (SELECT symbol AS s, filing_epoch AS f, marketCap AS cap FROM metrics_cache) m"
                                             " WHERE m.s = symbol AND m.f = filing_epoch) / 20 * sqrt(since)")], "STEPTWIN: in"),
    "a bar between the two days": (BOTH, [("CASE WHEN isfinite(c.year_adj) THEN c.year_adj END AS year_adj",
                                           "(SELECT MAX(e.adjClose) FROM stock_eod e WHERE e.symbol = k.symbol"
                                           " AND e.dateEpoch >= k.filing_epoch) AS year_adj")], "SPLITSTRAY: out"),
    "the lower adjClose of the day": (BOTH, [("THEN e.adjClose ELSE 0 END)) AS bar", "THEN -e.adjClose ELSE 0 END)) AS bar")], "SPLITBARS: in"),
    "an infinite adjClose first": (BOTH, [("CASE WHEN isfinite(e.adjClose) THEN e.adjClose ELSE 0 END", "e.adjClose")],
                                   "SPLITBARINF: in"),
    "a year without a close skipped": (BOTH, [("FROM key_metrics k LEFT JOIN year_closes c", "FROM key_metrics k JOIN year_closes c")],
                                       "STEPNOBAR: in"),
    "an infinite next cap": (BOTH, [("k.marketCap > 0 AND isfinite(k.marketCap)", "k.marketCap > 0")], "STEPINF: out"),
    "an older adjClose": (BOTH, [("WHERE e.close > 0 AND isfinite(e.close)", "WHERE e.close > 0 AND isfinite(e.close)"
                                  " AND e.adjClose IS NOT NULL")], "SPLITNULL: out"),
    "a tie to the later split": (BOTH, [("b.year_adj), u.s.day)", "b.year_adj), -u.s.day)")], "SPLITEVEN: out"),
    "a zero denominator": (BOTH, [("AND denominator > 0 AND", "AND")], "SPLITBAD0: in"),
    "an infinite numerator": (BOTH, [(" AND isfinite(numerator)", "")], "SPLITBADINF: in"),
    "the last product": (BOTH, [("arg_min(u.s, (GREATEST(", "arg_max(u.s, (GREATEST(")], "SPLITNEXT: in"),
    "each split alone": (BOTH, [("product(s.ratio) OVER (PARTITION BY k.symbol, k.filing_epoch, k.reported_ccy ORDER BY s.day)",
                                 "s.ratio")], "SPLITTWO: in"),
    "a split passed at the entry only": (BOTH, [("FIGURE_SPLIT_AHEAD_DAYS = 365", "FIGURE_SPLIT_AHEAD_DAYS = 364")],
                                         "SPLITYEAR: in"),
    "a split over a year ahead": (BOTH, [("FIGURE_SPLIT_AHEAD_DAYS = 365", "FIGURE_SPLIT_AHEAD_DAYS = 366")], "SPLITOVER: out"),
    "a split on the year end": (BOTH, [("s.day > k.filing_epoch", "s.day >= k.filing_epoch")], "SPLITFY: out"),
    "splits over 1.5 only": (BOTH, [("numerator >= {FIGURE_SPLIT_RATIO}", "numerator > {FIGURE_SPLIT_RATIO}")], "SPLITHALF: in"),
    "splits from 1.49": (BOTH, [("FIGURE_SPLIT_RATIO = 1.5", "FIGURE_SPLIT_RATIO = 1.49")], "SPLITUNDER: out"),
    "a reverse split": (BOTH, [(" AND numerator >= {FIGURE_SPLIT_RATIO} * denominator", "")], "REVERSE: in"),
    "a zero bound is out without a count": ((GN,), [("COALESCE(implied >", "COALESCE(bound = 0 OR implied >")],
                                            "LOSSNA: out"),
    "receipts counted": (BOTH, [("FROM conv WHERE adjClose < {figure_px}", "FROM conv WHERE adjClose < {figure_px} OR dr")],
                         "counts ("),
    "a loss read as income": ((GN,), [("GREATEST(i.netIncome, 0)", "abs(i.netIncome)")], "LOSS: in"),
    "negative equity read as equity": ((GN,), [("GREATEST(b.amount, 0)", "abs(b.amount)")], "NEGEQ: in"),
    "a NaN income as a bound": ((GN,), [(" AND isfinite(i.netIncome)", "")], "NANNI: in"),
    "an infinite equity as a bound": ((GN,), [("AND isfinite(b.amount)", "")], "INFEQ: in"),
    "a NaN bound": ((NET,), [("AND isfinite(b.amount)", "")], "CANAN: in"),
    "negative assets as a bound": ((NET,), [("CASE WHEN b.amount > 0 THEN", "CASE WHEN b.amount <> 0 THEN")], "CANEG: out"),
    "zero assets as a bound": ((NET,), [("CASE WHEN b.amount > 0 THEN", "CASE WHEN b.amount >= 0 THEN")], "ZEROCA: out"),
    "zero total assets as a bound": ((NET,), [(" AND b.totalAssets > 0", "")], "ZEROTA: out"),
    "infinite total assets as a bound": ((NET,), [(" AND isfinite(b.totalAssets)", "")], "INFTA: in"),
    "zero income as a bound": ((GN,), [(" AND i.netIncome <> 0", "")], "ZERONI: out"),
    "zero equity as a bound": ((GN,), [(" AND b.amount <> 0", "")], "ZEROEQ: out"),
    "pence read as pounds": (BOTH, [("THEN 100\" for c in", "THEN 1\" for c in")], "PENCEX: in"),
    "no exchange rate": (BOTH, [("CASE WHEN c.quote = c.reported_ccy THEN 1", "CASE WHEN TRUE THEN 1")], "RUPEE: out"),
    "a rate of any age for the reporting currency": (BOTH, [(
        "WHEN c.filing_epoch - f.fx_epoch <= {FIGURE_FX_DAYS * 86400} THEN f.per_usd END AS r_usd",
        "WHEN TRUE THEN f.per_usd END AS r_usd")], "RATE8: out"),
    "a rate of any age for the quote": (BOTH, [(
        "WHEN c.filing_epoch - f.fx_epoch <= {FIGURE_FX_DAYS * 86400} THEN f.per_usd END\n",
        "WHEN TRUE THEN f.per_usd END\n")], "QUOTE8: out"),
    "a rate 6 days old at most": (BOTH, [("FIGURE_FX_DAYS = 7", "FIGURE_FX_DAYS = 6")], "RATE7: in"),
    "a NaN or infinite cap": (BOTH, [("CASE WHEN isfinite(p.marketCap) THEN", "CASE WHEN p.marketCap IS NOT NULL THEN")], "CAPNAN: out"),
    "any currency's statement first": (BOTH, [("same_ccy DESC NULLS LAST, ", "")], "TWOBAL: unchecked"),
    "adjClose at the year end": (BOTH, [("{'close': e.close,", "{'close': e.adjClose,")], "ADJ: out"),
    "an 11-day window": (BOTH, [("FIGURE_CLOSE_DAYS = 12", "FIGURE_CLOSE_DAYS = 11")], "DAY12: in"),
    "a 13-day window": (BOTH, [("FIGURE_CLOSE_DAYS = 12", "FIGURE_CLOSE_DAYS = 13")], "DAY13: out"),
    "a close after the year end": (BOTH, [("AND k.filing_epoch\n            WHERE", "AND k.filing_epoch + 86400\n"
                                          "            WHERE")], "AFTER: out"),
    "the oldest close": (BOTH, [("arg_max({{'close'", "arg_min({{'close'")], "NEWEST: out"),
    "a zero close": (BOTH, [("WHERE e.close > 0 AND isfinite(e.close)\n            GROUP BY k", "WHERE e.close >= 0 AND"
                             " isfinite(e.close)\n            GROUP BY k")], "ZEROCL"),
    "a NaN close": (BOTH, [("WHERE e.close > 0 AND isfinite(e.close)\n            GROUP BY k", "WHERE e.close > 0\n"
                            "            GROUP BY k")], "CLNAN: out"),
    "the check after the dedup": (BOTH, [("AS price_to_{f}\n        FROM conv", "AS price_to_{f}, ruled_out\n        FROM conv"),
                                         ("< {f}_px AND NOT ruled_out", "< {f}_px"),
                                         ("ORDER BY price_to_{f} ASC", "WHERE NOT ruled_out ORDER BY price_to_{f} ASC")],
                                  "book differs by ['TWB']"),
    "no check in the screen": (BOTH, [(" AND NOT ruled_out", "")], "book differs"),
    "any year's statement": (BOTH, [(" AND b.filing_epoch = p.filing_epoch", "")], "conv holds"),
    "any currency's basis row": (BOTH, [("AND b.reported_ccy IS NOT DISTINCT FROM p.rccy", "")], "conv rows"),
    **{f"no last tie-break on the currency, {topic}": (
        (topic,), [(f"{last} DESC NULLS LAST,\n                    reportedCurrency DESC NULLS LAST) AS rn",
                    f"{last} DESC NULLS LAST) AS rn")], "follows the row order")
       for topic, last in ((NET, "marketCap"), (GN, "grahamNumber"))},
    "a quarter's balance sheet": (BOTH, [(QUARTER, "")], "QUARTERX: in"),
    "a quarter's income": (BOTH, [(QUARTER, "")], "QUARTER: out"),
    "every statement row": (BOTH, [("for c in figures])}) = 1", "for c in figures])}) >= 1")], "conv rows"),
    "a cut result passes": (BOTH, [('if getattr(client, "last_query_cut", None):', "if False:")], "a cut result"),
    "an empty result passes": (BOTH, [('    if not n:\n        raise RuntimeError("The figure', '    if False:\n        raise'
                                       ' RuntimeError("The figure')], "an empty file"),
    "a balance sheet in another currency": (BOTH, [("b.same_ccy AND", "")], "CCYBAL: out"),
    "income in another currency": ((GN,), [("i.same_ccy AND", "")], "INCCCY: out"),
    "a negative share count": (BOTH, [("b.shares > 0 AND isfinite(b.shares)", "isfinite(b.shares)")], "SHNEG: in"),
    "an infinite share count": (BOTH, [("b.shares > 0 AND isfinite(b.shares)", "b.shares > 0")], "SHINF: out"),
    "lines above their figure counted": (BOTH, [("FROM conv WHERE adjClose < {figure_px}", "FROM conv")], "counts ("),
    "the last date counted": (BOTH, [("figure_counts(con, d, mktcap_min) for d in rebalance_dates[:-1]",
                                      "figure_counts(con, d, mktcap_min) for d in rebalance_dates")], "results block"),
    "no results block": (BOTH, [('            "figure_check": figure_check,\n', "")], "results block None"),
}


def mutant_failures():
    """What is wrong with each mutant: it survived, or no failure of its own check named it."""
    out = []
    for name, (topics, edits, expect) in MUTANTS.items():
        for topic in topics:
            here = [tuple(x.replace("{f}", FIG[topic]) for x in e) for e in edits]
            got = failures(topic, here, expect)
            if not caught(got, expect):
                out.append(f"mutant '{name}' on {topic}: want '{expect}', got {got[:3]}")
    return out


def main():
    bad = [f"{t}: {x}" for t in BOTH for x in failures(t)] or mutant_failures()
    if bad:
        print("test_figure_check: FAIL\n  " + "\n  ".join(bad))
        sys.exit(1)
    print(f"test_figure_check: PASS ({sum(len(cases(t)) for t in BOTH)} lines on 2 topics,"
          f" {sum(len(m[0]) for m in MUTANTS.values())} mutants caught)")


if __name__ == "__main__":
    main()
