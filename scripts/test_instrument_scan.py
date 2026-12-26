#!/usr/bin/env python3
"""Offline test of scripts/instrument_scan.py and of gate 15's reading of its record (no network).

A made-up warehouse (every date a string, as the live tables hold them) holds, for each of the scan's signals, the
lines it must find and the lines one step past each limit:
  reuse  a 60-day gap between traded days with the listing day up to 10 days after it; found over untraded bars;
         not found for 59 days, a listing day 11 days after or on the last old day, none, or a line that kept trading;
  cik    two CIKs in consecutive fiscal years, dated by the later of the year end and the filing; not found for one CIK
         written two ways, an empty or zero one, or a quarter's row;
  twin   a line that stops printing its namesake's closes; not found for a small move, the smaller of two moves, too
         few shared days on either side, a match under 90% before or over 50% after, another exchange or no name.
judge() reads findings against made-up legs: what a line end, a review and the leg's own days cover, and what they
don't. main() runs on result files in a temp folder with a stand-in client. The gate's walk runs on a temp repo.

Usage: python scripts/test_instrument_scan.py
"""
import contextlib
import hashlib
import io
import json
import os
import pathlib
import sys
import tempfile
import types
from datetime import date, timedelta

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PATH = os.path.join(ROOT, "scripts", "instrument_scan.py")
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import verify_floor_guard as guard   # noqa: E402
from test_low_debt_selection import mutant_results   # noqa: E402
from test_split_check import Warehouse   # noqa: E402

DAY0 = date(2019, 1, 1)
COLUMNS = ("signal", "symbol", "last_old", "first_new", "note")


def on(n):
    """The ISO day n days after DAY0."""
    return (DAY0 + timedelta(days=n)).isoformat()


# ---------------------------------------------------------------- the warehouse
def reuse_line(gap, ipo, between=()):
    """(bars, ipoDate): ten traded days to day 9, the bars `between`, then ten from day 9 + gap; ipo is days after the
    first new day, or a value to store as it is."""
    new = 9 + gap
    bars = [(i, 10.0, 100.0) for i in range(10)] + list(between) + [(new + i, 50.0, 100.0) for i in range(10)]
    return bars, on(new + ipo) if isinstance(ipo, int) else ipo


REUSE = {   # line: (bars, ipoDate); those in REUSE_FOUND are found, from day 9 to the day given
    "RE1": reuse_line(150, 0),
    "RE60": reuse_line(60, 10),
    "REQUIET": reuse_line(150, 0, [(60, 10.0, 0.0), (120, 10.0, None)]),
    "RE59": reuse_line(59, 0),
    "REIPO11": reuse_line(150, 11),
    "REIPOOLD": reuse_line(150, -150),
    "REIPONONE": reuse_line(150, None),
    "REIPOBLANK": reuse_line(150, ""),
    "RETRADED": reuse_line(150, 0, [(i, 10.0, 100.0) for i in range(20, 159, 20)]),
}
REUSE_FOUND = {"RE1": 159, "RE60": 69, "REQUIET": 159}

# line: income rows (period, date, filingDate, cik)
FY = lambda year, cik, filed=None: ("FY", f"{year}-12-31", filed, cik)
CIK = {
    "CK1": [FY(2018, "0000000123"), FY(2019, "0000000123"), FY(2020, "0000000456", "2021-02-20")],
    "CKNOFILE": [FY(2019, "0000000123"), FY(2020, "0000000456")],
    "CKBLANKFILE": [FY(2019, "0000000123"), FY(2020, "0000000456", "")],
    "CKEARLYFILE": [FY(2019, "0000000123"), FY(2020, "0000000456", "2020-06-30")],
    "CKSKIP": [FY(2018, "0000000123"), FY(2019, None), FY(2020, "0000000456")],
    "CKTWICE": [FY(2019, "0000000123"), FY(2020, "0000000456", "2021-02-20"),
                FY(2020, "0000000456", "2021-02-20")],
    "CKBACK": [FY(2018, "0000000123"), FY(2019, "0000000456"), FY(2020, "0000000123")],
    "CKPAD": [FY(2019, "0000000123"), FY(2020, "123")],
    "CKZERO": [FY(2018, "0000000123"), FY(2019, "0"), FY(2020, "0000000123")],
    "CKTEXT": [FY(2018, "0000000123"), FY(2019, ""), FY(2020, "n/a")],
    "CKQUARTER": [FY(2019, "0000000123"), ("Q1", "2020-03-31", None, "0000000456"), FY(2020, "0000000123")],
}
CIK_FOUND = [("CK1", "2019-12-31", "2021-02-20"), ("CKNOFILE", "2019-12-31", "2020-12-31"),
             ("CKBLANKFILE", "2019-12-31", "2020-12-31"), ("CKEARLYFILE", "2019-12-31", "2020-12-31"),
             ("CKSKIP", "2018-12-31", "2020-12-31"), ("CKTWICE", "2019-12-31", "2021-02-20"),
             ("CKBACK", "2018-12-31", "2019-12-31"), ("CKBACK", "2019-12-31", "2020-12-31")]


def twin(before, after, other=None, names=("Twin Co", "Twin Co"), exchanges=("X", "X"), missing=(), rows=1):
    """A line and its namesake. before and after: the line's close over the namesake's on each day; other: the
    namesake's own close on each day (10 throughout); missing: days without a namesake's bar; rows: bar rows a day."""
    ratios = list(before) + list(after)
    base = other or [10.0] * len(ratios)
    pair = [(i, c * r, c) for i, (c, r) in enumerate(zip(base, ratios))]
    return {"line": [(i, a, 100.0) for i, a, _ in pair for _ in range(rows)],
            "twin": [(i, b, 100.0) for i, _, b in pair if i not in missing for _ in range(rows)], "names": names,
            "exchanges": exchanges}


SAME, JUMP = [1.0] * 100, [2.0] * 100
TWIN = {   # line: its bars and its namesake's (LINE + "-B"); TWIN_FOUND gives the days
    "TW1": twin(SAME, JUMP),
    "TWFLIP": twin(SAME, [2.0, 2.0, 1.0] * 33),   # as BCE-PY.TO: back on the common's price now and then
    "TW60": twin(SAME[:60], JUMP),
    "TW59": twin(SAME[:59], JUMP),
    "TWAFTER20": twin(SAME, JUMP[:20]),
    "TWAFTER19": twin(SAME, JUMP[:19]),
    "TWMATCH90": twin([1.01] * 10 + SAME[:90], JUMP),
    "TWMATCH89": twin([1.01] * 11 + SAME[:89], JUMP),
    "TWBACK50": twin(SAME, JUMP[:50] + SAME[:50]),
    "TWBACK51": twin(SAME, JUMP[:49] + SAME[:51]),
    "TWLONG": twin([1.5] * 100 + SAME + SAME + SAME[:50], JUMP + JUMP[:20] + SAME + SAME),
    "TWAGAIN": twin(SAME, JUMP + SAME + SAME + SAME[:50] + JUMP),   # leaves its namesake twice
    "TWAGAIN60": twin(SAME, JUMP[:1] + SAME[:59] + JUMP),   # leaves it again 60 days on: one switch
    "TWAGAIN61": twin(SAME, JUMP[:1] + SAME[:60] + JUMP),
    "TWNEAR": twin([1.0019] * 100, JUMP),
    "TWOFF": twin([1.003] * 100, JUMP),
    "TWMOVE16": twin(SAME, [1.17] * 100),   # log 0.157
    "TWMOVE14": twin(SAME, [1.15] * 100),   # log 0.140
    "TWFALL": twin(SAME, [0.5] * 100),
    "TWSMALLER": twin(SAME, [0.5] * 100, other=[10.0] * 100 + [30.0] * 100),   # up 50% as its namesake trebles
    "TWALONE": twin(SAME[:99], [2.0] * 101, missing=(99,)),   # a bar of its own at the new price first
    "TWTWICE": twin(SAME[:35], JUMP, rows=2),
    "TWPADDED": twin(SAME, JUMP, names=(" twin padded ", "TWIN PADDED")),
    "TWEXCHANGE": twin(SAME, JUMP, exchanges=("X", "Y")),
    "TWNAME": twin(SAME, JUMP, names=("Twin Name One", "Twin Name Two")),
    "TWBLANK": twin(SAME, JUMP, names=("", " ")),
    "TWNULL": twin(SAME, JUMP, names=(None, None)),
}
TWIN_FOUND = {"TW1": 100, "TWFLIP": 100, "TW60": 60, "TWAFTER20": 100, "TWMATCH90": 100, "TWBACK50": 100, "TWLONG": 350,
              "TWAGAIN": 100, "TWAGAIN60": 100, "TWAGAIN61": 100, "TWNEAR": 100, "TWMOVE16": 100, "TWFALL": 100, "TWALONE": 100, "TWPADDED": 100}
PLAIN = ["PLAIN"]   # a line with bars and rows and nothing to find
HELD = sorted([*REUSE, *CIK, *TWIN, "TW1-B", *PLAIN])


def want_rows():
    rows = [("reuse", s, on(9), on(d)) for s, d in REUSE_FOUND.items()]
    rows += [("cik", *r) for r in CIK_FOUND]
    rows += [("twin", s, on(98 if s == "TWALONE" else d - 1), on(d)) for s, d in TWIN_FOUND.items()]
    return sorted([*rows, ("twin", "TWAGAIN", on(449), on(450)), ("twin", "TWAGAIN61", on(160), on(161))])


WANT = want_rows()


class Client(Warehouse):
    """Stands in for CetaResearch: the tables in DuckDB, and what each query was sent with. fail_at: the query that
    raises, counted from 1; answer: what every query gives back."""
    built = None   # every client's tables, built once: the scan only reads them

    def __init__(self, fail_at=None, answer=None):
        self.sqls, self.sent, self.fail_at, self.answer = [], [], fail_at, answer
        if Client.built is None:
            self.con = Client.built = duckdb.connect()
            self.build()
        self.con = Client.built

    def build(self):
        bars, profile, income = [], [], []
        for s, (b, ipo) in REUSE.items():
            bars += [(s, *x) for x in b]
            profile.append((s, "X", f"{s} Inc", ipo))
        for s, rows in CIK.items():
            income += [(s, *r) for r in rows]
            profile.append((s, "X", f"{s} Inc", None))
        for i, (s, t) in enumerate(TWIN.items()):
            for sym, side, name, ex in zip((s, s + "-B"), ("line", "twin"), t["names"], t["exchanges"]):
                bars += [(sym, *x) for x in t[side]]
                row = (sym, ex, f"{name} {i}" if name == "Twin Co" else name, None)
                profile += [row] * (2 if s in ("TW59", "TWAFTER19") else 1)   # a second profile row adds no shared day
        bars += [("PLAIN", i, 10.0, 100.0) for i in range(200)] + [("PLAIN", 201, 0.0, 100.0), ("PLAIN", 202, None, None)]
        income += [("PLAIN", *FY(y, "0000000123")) for y in (2018, 2019, 2020)]
        self.load("stock_eod", (("symbol", "VARCHAR"), ("date", "VARCHAR"), ("close", "DOUBLE"),
                                ("adjClose", "DOUBLE"), ("volume", "DOUBLE")),
                  [(s, on(n), c, c, v) for s, n, c, v in bars])
        self.load("profile", (("symbol", "VARCHAR"), ("exchange", "VARCHAR"), ("companyName", "VARCHAR"),
                              ("ipoDate", "VARCHAR")), profile)
        self.load("income_statement", (("symbol", "VARCHAR"), ("period", "VARCHAR"), ("date", "VARCHAR"),
                                       ("filingDate", "VARCHAR"), ("cik", "VARCHAR")), income)

    def query(self, sql, **kw):
        self.sent.append((sql, kw))
        if len(self.sent) == self.fail_at:
            raise RuntimeError("query failed")
        if self.answer is not None:
            return self.answer
        return super().query(sql)


def find_failures(mod):
    """findings() on every made-up line: the rows wanted and no other, the same in groups under a lowered limit."""
    key = lambda rows: sorted(tuple(r[c] for c in COLUMNS[:4]) for r in rows)
    client = Client()
    rows = mod.findings(client, HELD)
    got, f = key(rows), []
    if got != sorted(WANT):
        f.append(f"found and not wanted {sorted(set(got) - set(WANT))}, wanted and not found "
                 f"{sorted(set(WANT) - set(got))}, or a row twice")
    if any(set(r) != set(COLUMNS) or not str(r["note"]).strip() for r in rows):
        f.append("a finding without its five columns or its note")
    if not all(kw.get("strict") is True and kw.get("memory_mb") == 16384 and kw.get("threads") == 6
               and kw.get("timeout") == 900 for _, kw in client.sent):
        f.append(f"a query sent with {[kw for _, kw in client.sent][:1]}")
    one = mod.fetch_sql(HELD)
    lone = max(len(mod.fetch_sql([s])[0]) for s in HELD)
    few = mod.fetch_sql(HELD, lone + 200)
    if len(one) != 1 or len(few) < 3 or any(len(q) > lone + 200 for q in few):
        f.append(f"{len(one)} query under the usual limit, {len(few)} under a lowered one")
    if any(sum(f"'{s}'" in q for q in few) != 1 for s in HELD):
        f.append("a line in two of the grouped queries or in none")
    if key([r for q in few for r in client.query(q)]) != sorted(WANT):
        f.append("the grouped queries' rows aren't the one query's")
    if mod.fetch_sql([]) != [] or mod.findings(quiet := Client(), []) != [] or quiet.sent:
        f.append("a leg that holds no line sends a query")
    for answer in ("text", {"rows": []}, [["a"]], [{"signal": "cik", "symbol": "A"}]):
        with contextlib.suppress(ValueError):
            mod.findings(Client(answer=answer), ["A"])
            f.append(f"an answer of {answer!r} is read as findings")
    try:
        mod.fetch_sql(["A'B"])
        f.append("a symbol with a quote reached the SQL")
    except ValueError:
        pass
    return f


# ---------------------------------------------------------------- judge
NEW = "2020-06-01"


def leg(*rows, starts=None, ends=None, fills=(), method="ltp"):
    """A results dict: rows (rebalance, exit, holdings, {symbol: exit bar}); starts and ends {symbol: day}; fills
    (symbol, rebalance, last bar)."""
    lines = lambda day, d: {"lines": [{"symbol": s, day: x, "evidence": "e"} for s, x in d.items()]}
    period = []
    for reb, ext, held, bars in rows:
        names = held.split(",") if held else []
        row = {"rebalance_date": reb, "exit_date": ext, "stocks_held": len(names) or len(bars), "holdings": held}
        if bars:
            row["holdings_full"] = [{"symbol": s, "entry_bar": reb, "exit_bar": b} for s, b in bars.items()]
        period.append(row)
    ur = {"version": "ur-7"}
    if starts:
        ur["line_starts"] = lines("first_day", starts)
    if ends:
        ur["line_ends"] = lines("last_day", ends)
    return {"universe": "LEG", "period_data": period, "universe_rules": ur, "exit_method": method,
            "ltp": {"fills": [dict(zip(("symbol", "entry_date", "last_bar"), x)) for x in fills]}}


def finding(signal="reuse", symbol="A", first_new=NEW):
    return dict(zip(COLUMNS, (signal, symbol, "2020-01-01", first_new, "note")))


BEFORE = ("2019-07-01", "2020-01-01", "A,B", {})   # ended, its exit window too, before NEW
ACROSS = ("2020-01-01", "2020-07-01", "A,B", {})
AFTER = ("2020-07-01", "2021-01-01", "A,B", {})
CLOSED = ("2020-01-01", "2020-07-01", "A,B", {"A": "2020-03-02", "B": "2020-07-02"})   # A left at its last bar
JUDGE = [   # what, the leg, the findings, reviews, then the (signal, symbol) left and covered
    ("a hold across a reuse", leg(ACROSS), [finding()], (), [("reuse", "A")], []),
    ("a hold that ended before it, with no handling", leg(BEFORE), [finding()], (), [("reuse", "A")], []),
    ("a hold after it", leg(AFTER), [finding()], (), [], []),
    ("a hold on the day itself", leg(AFTER), [finding(first_new="2020-07-01")], (), [], []),
    ("another line's finding", leg(ACROSS), [finding(symbol="C")], (), [], []),
    ("a line end before it", leg(BEFORE, ends={"A": "2020-01-01"}), [finding()], (), [], [("reuse", "A")]),
    ("a line end on the day", leg(BEFORE, ends={"A": NEW}), [finding()], (), [("reuse", "A")], []),
    ("another line's end", leg(BEFORE, ends={"B": "2020-01-01"}), [finding()], (), [("reuse", "A")], []),
    ("a line end and a hold across a reuse", leg(ACROSS, ends={"A": "2020-01-01"}), [finding()], (),
     [("reuse", "A")], []),
    ("a line end and a hold across a twin's switch", leg(ACROSS, ends={"A": "2020-01-01"}), [finding("twin")], (),
     [("twin", "A")], []),
    ("a line end and a hold across a new CIK", leg(ACROSS, ends={"A": "2020-01-01"}), [finding("cik")], (), [],
     [("cik", "A")]),
    ("the last traded bar before the switch", leg(CLOSED, ends={"A": "2020-03-02"}), [finding()], (), [],
     [("reuse", "A")]),
    ("the other name of that row, still held", leg(CLOSED, ends={"B": "2020-03-02"}), [finding(symbol="B")], (),
     [("reuse", "B")], []),
    ("sold at its last price before the switch", leg(ACROSS, fills=[("A", "2020-01-01", "2020-03-02")]), [finding()],
     (("A", "reuse", NEW, "reused", "e"),), [], [("reuse", "A")]),
    ("another period's last price", leg(BEFORE, ACROSS, fills=[("A", "2019-07-01", "2019-09-02")]), [finding()],
     (("A", "reuse", NEW, "reused", "e"),), [("reuse", "A")], []),
    ("another line's last price", leg(ACROSS, fills=[("B", "2020-01-01", "2020-03-02")]), [finding()],
     (("A", "reuse", NEW, "reused", "e"),), [("reuse", "A")], []),
    ("a last price for a line its row leaves out", leg(ACROSS, fills=[("C", "2020-01-01", "2020-07-02")]),
     [finding(symbol="C")], (), [], []),
    ("the same in a file of both exit methods", leg(ACROSS, fills=[("C", "2020-01-01", "2020-07-02")], method="both"),
     [finding(symbol="C")], (), [("reuse", "C")], []),
    ("an exit window that reaches the day", leg(("2019-11-22", "2020-05-22", "A", {}), ends={"A": "2020-01-01"}),
     [finding()], (), [("reuse", "A")], []),
    ("one hold before and one across", leg(BEFORE, ACROSS, ends={"A": "2020-01-01"}), [finding()], (),
     [("reuse", "A")], []),
    ("reviewed the same company", leg(ACROSS), [finding("cik")], (("A", "cik", NEW, "same", "e"),), [], [("cik", "A")]),
    ("reviewed as reused, held before", leg(BEFORE), [finding()], (("A", "reuse", NEW, "reused", "e"),), [],
     [("reuse", "A")]),
    ("reviewed as reused, held across", leg(ACROSS), [finding()], (("A", "reuse", NEW, "reused", "e"),),
     [("reuse", "A")], []),
    ("a review of another day", leg(BEFORE), [finding()], (("A", "reuse", "2020-06-02", "same", "e"),),
     [("reuse", "A")], []),
    ("a review of another signal", leg(BEFORE), [finding()], (("A", "cik", NEW, "same", "e"),), [("reuse", "A")], []),
    ("a review of another line", leg(BEFORE), [finding()], (("B", "reuse", NEW, "same", "e"),), [("reuse", "A")], []),
    ("two findings on a line, one reviewed", leg(BEFORE), [finding(), finding("cik")],
     (("A", "cik", NEW, "same", "e"),), [("reuse", "A")], [("cik", "A")]),
    ("held before its first own day", leg(BEFORE, starts={"A": "2020-01-01"}), [], (), [("line_start", "A")], []),
    ("a finding before that day too", leg(BEFORE, starts={"A": NEW}), [finding()], (("A", "reuse", NEW, "same", "e"),),
     [("line_start", "A")], [("reuse", "A")]),
    ("held from its first own day", leg(AFTER, starts={"A": "2020-07-01"}), [finding()], (), [], []),
    ("bought after its last own day", leg(AFTER, ends={"A": "2020-06-30"}), [], (), [("line_end", "A")], []),
    ("bought on its last own day", leg(AFTER, ends={"A": "2020-07-01"}), [], (), [], []),
    ("a name in the full list alone", leg(("2020-01-01", "2020-07-01", "B", {"A": "2020-07-02", "B": "2020-07-02"})),
     [finding()], (), [("reuse", "A")], []),
    ("the ticker CASH", leg(("2020-01-01", "2020-07-01", "CASH,B", {})), [finding(symbol="CASH")], (),
     [("reuse", "CASH")], []),
    ("a period in cash", leg(("2020-01-01", "2020-07-01", "", {})), [finding(symbol="CASH")], (), [], []),
    ("a leg with no rules block", {k: v for k, v in leg(BEFORE).items() if k != "universe_rules"}, [finding()], (),
     [("reuse", "A")], []),
]


def judge_failures(mod):
    f, keep = [], mod.REVIEWED
    try:
        for label, res, rows, reviewed, left, covered in JUDGE:
            mod.REVIEWED = reviewed
            got = mod.judge(res, rows)
            pairs = [sorted((x["signal"], x["symbol"]) for x in part) for part in got]
            if pairs != [sorted(left), sorted(covered)]:
                f.append(f"{label}: left {pairs[0]}, covered {pairs[1]}; want {left} and {covered}")
            if any(set(x) != {*COLUMNS, "why"} or not x["why"].strip() for part in got for x in part):
                f.append(f"{label}: an entry without its fields or its reason")
    finally:
        mod.REVIEWED = keep
    cash = leg(("2020-01-01", "2020-07-01", "CASH (3 passed)", {}))
    cash["period_data"][0]["stocks_held"] = 0
    if mod.holds(cash) or mod.holds(leg(CLOSED)) != [("A", "2020-01-01", "2020-03-02"), ("B", "2020-01-01", "2020-07-02")]:
        f.append(f"holds: {mod.holds(cash)}, {mod.holds(leg(CLOSED))}")
    if mod.holds(leg(BEFORE)) != [("A", "2019-07-01", "2020-01-12"), ("B", "2019-07-01", "2020-01-12")]:
        f.append(f"holds with no exit bar: {mod.holds(leg(BEFORE))}")
    if mod.holds({k: v for k, v in leg(BEFORE).items() if k not in ("ltp", "exit_method")}) != mod.holds(leg(BEFORE)) or \
            mod.holds({**leg(BEFORE), "ltp": None}) != mod.holds(leg(BEFORE)):
        f.append("holds of a file with no ltp block")
    return f


def reviewed_failures(mod):
    """The reviewed list: no finding twice, a known signal and verdict, an ISO day and evidence that cites no issue."""
    f = []
    keys = [r[:3] for r in mod.REVIEWED]
    if not keys or len(set(keys)) != len(keys):
        f.append("the reviewed list is empty or names a finding twice")
    for s, signal, day, verdict, evidence in mod.REVIEWED:
        if signal not in ("reuse", "cik", "twin") or verdict not in ("same", "reused") or \
                date.fromisoformat(day).isoformat() != day or not evidence.strip() or "#" in evidence:
            f.append(f"reviewed {s} {signal} {day} {verdict}")
    return f


# ---------------------------------------------------------------- main
def run(mod, argv, client):
    """(exit code or the exception raised, what it printed)."""
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        try:
            code = mod.main(argv, client=client)
        except Exception as e:
            code = e
    return code, out.getvalue()


def main_failures(mod):
    f = []
    held = lambda *names: leg(("2019-01-01", "2019-03-01", ",".join(names), {}))
    legs = {"clean.json": held("PLAIN"), "found.json": held("RE1", "PLAIN"), "other.json": held(*HELD),
            "cash.json": leg(), "short.json": held("PLAIN", "PLAIN2")}
    legs["short.json"]["period_data"][0]["holdings"] = "PLAIN"   # one of the two names held
    with tempfile.TemporaryDirectory() as tmp:
        path = lambda n: os.path.join(tmp, n)
        for name, res in legs.items():
            with open(path(name), "w") as fh:
                json.dump(res, fh, indent=1)
        out = path("instrument_scan/legs.json")   # in a folder no earlier scan made
        code, text = run(mod, [path("clean.json"), path("found.json"), path("cash.json"), path("clean.json"), "--json",
                               out], client := Client())
        if len(client.sent) != 1:
            f.append(f"main on three legs whose lines fit one query sends {len(client.sent)}")
        rec = json.load(open(out)) if os.path.exists(out) else {}
        got = [(x["file"], x["universe"], x["held_lines"], [y["symbol"] for y in x["left"]], x["covered"])
               for x in rec.get("legs", [])]
        want = [("clean.json", "LEG", 1, [], []), ("found.json", "LEG", 2, ["RE1"], []), ("cash.json", "LEG", 0, [], [])]
        if code != 1 or got != want or "RE1" not in text:
            f.append(f"main on three legs, one named twice, exits {code!r} and records {got}")
            return f
        shas = [hashlib.sha256(open(path(x["file"]), "rb").read()).hexdigest() for x in rec.get("legs", [])]
        if [x["sha256"] for x in rec.get("legs", [])] != shas or tmp in json.dumps(rec):
            f.append("the record's sha256s aren't the files', or it names their folder")
        for names in (["clean.json"], ["cash.json"], ["clean.json", "cash.json"]):
            code, _ = run(mod, [path(n) for n in names], client := Client())
            if code != 0 or len(client.sent) != ("clean.json" in names):
                f.append(f"main on {names} exits {code!r} after {len(client.sent)} queries")
        listing = lambda: sorted(os.listdir(os.path.dirname(out)))
        before, limit, listed = open(out).read(), mod.MAX_SQL, listing()
        code, _ = run(mod, [path("clean.json"), path("short.json"), "--json", out], client := Client())
        if not isinstance(code, ValueError) or "--full-holdings" not in str(code) or client.sent or \
                open(out).read() != before:
            f.append(f"a leg that lists one of its two names: main gives {code!r} after {len(client.sent)} queries")
        # a later query fails: the record on disk stays as it was, with nothing left beside it
        try:
            mod.MAX_SQL = max(len(mod.fetch_sql([s])[0]) for s in HELD) + 200
            code, _ = run(mod, [path("other.json"), "--json", out], failing := Client(fail_at=2))
            if not isinstance(code, RuntimeError) or len(failing.sent) != 2 or open(out).read() != before or \
                    listing() != listed:
                f.append(f"a failed second query: main gives {code!r}, the record or the folder changed")
        finally:
            mod.MAX_SQL = limit
        # the file changes while its query runs: the record holds the bytes that were judged
        judged = hashlib.sha256(open(path("clean.json"), "rb").read()).hexdigest()

        class Swap(Client):
            def query(self, sql, **kw):
                with open(path("clean.json"), "a") as fh:
                    fh.write(" ")
                return super().query(sql, **kw)
        run(mod, [path("clean.json"), "--json", out], Swap())
        if [x["sha256"] for x in json.load(open(out))["legs"]] != [judged]:
            f.append("the record's sha256 isn't that of the bytes judged")
    return f


# ---------------------------------------------------------------- gate 15
def gate_failures(walk):
    """The walk over a temp repo's rising-yield folder: which files each record clears."""
    def node(version="ur-7"):
        return {"universe": "LEG", "data_checks": {"mode": "on"}, "universe_rules": {"version": version},
                "period_data": [{"rebalance_date": "2020-07-01", "holdings_full": [{"symbol": "A"}]}]}

    def entry(body, left=()):
        return {"file": "returns_LEG.json", "sha256": hashlib.sha256(body.encode()).hexdigest(), "left": list(left),
                "covered": [], "held_lines": 1}

    body = json.dumps(node())
    bare = {**node(), "period_data": [{"rebalance_date": "2020-07-01"}]}   # the node a comparison holds
    ok, folder = {"legs": [entry(body)]}, object()
    without = lambda k: {"legs": [{x: v for x, v in entry(body).items() if x != k}]}
    cases = [   # what, the leg file, the record (None: no file), the comparison, whether each is refused
        ("cleared", body, ok, None, False, False),
        ("cleared, with its comparison", body, ok, {"LEG": bare}, False, False),
        ("a comparison changed after its leg", body, ok, {"LEG": {**bare, "universe": "OTHER"}}, False, True),
        ("a comparison whose leg isn't cleared", body, {"legs": [entry(body, [{"symbol": "A"}])]}, {"LEG": bare}, True,
         True),
        ("no record", body, None, None, True, False),
        ("bytes changed since the scan", body + " ", ok, None, True, False),
        ("a finding left", body, {"legs": [entry(body, [{"symbol": "A"}])]}, None, True, False),
        ("two entries for the file", body, {"legs": [entry(body), entry(body)]}, None, True, False),
        ("a clean entry of another file", body, {"legs": [entry("other")]}, None, True, False),
        ("left missing", body, without("left"), None, True, False),
        ("left null", body, {"legs": [{**entry(body), "left": None}]}, None, True, False),
        ("left false", body, {"legs": [{**entry(body), "left": False}]}, None, True, False),
        ("covered missing", body, without("covered"), None, True, False),
        ("no sha256", body, without("sha256"), None, True, False),
        ("a record that is a list", body, [], None, True, False),
        ("a record that isn't JSON", body, "{", None, True, False),
        ("a record that is a folder", body, folder, None, True, False),
    ]
    for version, refused in (("ur-1", False), ("ur-6", False), ("ur-7", True), ("ur-10", True), ("ur-07", True),
                             ("ur-0", True), ("UR-7", True), ("ur-x", True), ("ur-6 ", True), ("ur-6\n", True),
                             ("", True), (7, True), (None, True)):
        text = json.dumps(node(version))
        cases.append((f"version {version!r} with no record", text, None, None, refused, False))
        cases.append((f"version {version!r} in a comparison", json.dumps(node("ur-6")), None, {"LEG": node(version)},
                      False, refused))
    cases.append(("no universe_rules block", json.dumps({"data_checks": {"mode": "on"}}), None, None, False, False))
    f, base = [], "rising-yield/results/"
    for label, text, record, comparison, leg_refused, comp_refused in cases:
        with tempfile.TemporaryDirectory() as tmp:
            res = pathlib.Path(tmp) / base
            (res / "instrument_scan").mkdir(parents=True)
            (res / "returns_LEG.json").write_text(text)
            if comparison is not None:
                (res / "exchange_comparison.json").write_text(json.dumps(comparison))
            if record is folder:
                (res / "instrument_scan" / "legs.json").mkdir()
            elif record is not None:
                (res / "instrument_scan" / "legs.json").write_text(record if isinstance(record, str) else
                                                                   json.dumps(record))
            try:
                got = sorted(p for p, _ in walk(pathlib.Path(tmp))[1])
            except Exception as e:   # a raise would stop every gate after this one
                f.append(f"{label}: the walk raises {type(e).__name__}: {e}")
                continue
        want = [base + "exchange_comparison.json[LEG]"] * comp_refused + [base + "returns_LEG.json"] * leg_refused
        if got != want:
            f.append(f"{label}: refused {got}, want {want}")
    return f


GATE_MUTANTS = {   # name: [(text in verify_floor_guard.py, its replacement), ...]
    "the digest not read": [("ok = hashlib.sha256(raw).hexdigest() in shas", "ok = bool(shas)")],
    "left read for its truth": [('for k in ("left", "covered")', 'for k in ("covered",)'),
                                ('if x["left"] == [] and', 'if not x.get("left") and')],
    "covered not checked": [('for k in ("left", "covered")', 'for k in ("left",)')],
    "a second entry allowed": [(' and shas.count(x["sha256"]) == 1', "")],
    "versions compared as text": [("int(m[1]) < UR_SCAN_FROM", 'm[1] < "7"')],
    "a version read from its start": [("UR_VERSION.fullmatch(v)", "UR_VERSION.match(v)")],
    "a comparison's nodes not read": [("instrument_problem(node, node in cleared,", "instrument_problem(None, True,")],
    "any comparison node cleared": [("node in cleared,", "bool(cleared),")],
    "a comparison compared with its full leg": [("cleared.append(lean(res))", "cleared.append(res)")],
    "an unreadable record raises": [("except (OSError, ValueError, KeyError, TypeError) as e:",
                                     "except (ValueError, KeyError, TypeError) as e:")],
}
MUTANTS = {   # name: [(text in instrument_scan.py, its replacement), ...]
    "a gap of 59 days": [("d - prev >= 60", "d - prev >= 59")],
    "a gap of 61 days": [("d - prev >= 60", "d - prev >= 61")],
    "an IPO on the last old day": [("ipo > prev", "ipo >= prev")],
    "only nine days for the IPO": [("ipo <= d + 10", "ipo <= d + 9")],
    "eleven days for the IPO": [("ipo <= d + 10", "ipo <= d + 11")],
    "untraded days counted": [("WHERE volume > 0", "")],
    "a gap from the first trade instead of the previous one": [
        ("LAG(d) OVER (PARTITION BY symbol ORDER BY d)", "FIRST_VALUE(d) OVER (PARTITION BY symbol ORDER BY d)")],
    "quarterly rows included": [("WHERE period = 'FY'", "")],
    "CIKs compared as text": [("TRY_CAST(cik AS BIGINT)", "cik"),
                               ("WHERE issuer > 0", "WHERE TRY_CAST(issuer AS BIGINT) > 0")],
    "zero CIKs counted": [("WHERE issuer > 0", "WHERE issuer >= 0")],
    "each CIK compared with the first": [("LAG(issuer) OVER years", "FIRST_VALUE(issuer) OVER years")],
    "filing date ignored": [("GREATEST(d, filed)", "d")],
    "early filing used before year end": [("GREATEST(d, filed)", "COALESCE(filed, d)")],
    "another exchange allowed": [("a.exchange = b.exchange AND ", "")],
    "empty names allowed": [("WHERE a.company <> ''", "")],
    "names compared as stored": [("UPPER(TRIM(companyName))", "companyName")],
    "different names allowed": [("a.company = b.company AND ", "")],
    "duplicate bars counted as days": [("MAX(close)", "close"), ("MAX(volume)", "volume"),
                                       ("GROUP BY symbol, d", "")],
    "closes within 0.1 percent": [("BETWEEN 0.998 AND 1.002", "BETWEEN 0.999 AND 1.001")],
    "closes within 0.3 percent": [("BETWEEN 0.998 AND 1.002", "BETWEEN 0.997 AND 1.003")],
    "59 shared days before": [("n_before >= 60", "n_before >= 59")],
    "61 shared days before": [("n_before >= 60", "n_before >= 61")],
    "89 percent before": [("rate_before >= 0.90", "rate_before >= 0.89")],
    "91 percent before": [("rate_before >= 0.90", "rate_before >= 0.91")],
    "19 shared days from the switch": [("n_after >= 20", "n_after >= 19")],
    "21 shared days from the switch": [("n_after >= 20", "n_after >= 21")],
    "49 percent after": [("rate_after <= 0.50", "rate_after <= 0.49")],
    "51 percent after": [("rate_after <= 0.50", "rate_after <= 0.51")],
    "the 250 days include the switch": [("250 PRECEDING AND 1 PRECEDING", "249 PRECEDING AND CURRENT ROW")],
    "the 120 days exclude the switch": [("CURRENT ROW AND 119 FOLLOWING", "1 FOLLOWING AND 120 FOLLOWING")],
    # TWLONG first crosses the rates at 250 matches in 278 days before and 121 in 241 days from the switch.
    "too far back for 90 percent": [("250 PRECEDING", "278 PRECEDING")],
    "too far ahead for 50 percent": [("119 FOLLOWING", "240 FOLLOWING")],
    "a log move of at least 0.16": [("own_move >= 0.15", "own_move >= 0.16")],
    "the smaller move": [("own_move > twin_move", "own_move < twin_move")],
    "the other move ignored": [(" AND own_move > twin_move", "")],
    "a fall ignored": [("ABS(LN(a.price / LAG(a.price) OVER days))", "LN(a.price / LAG(a.price) OVER days)")],
    "each day of one switch counted": [
        ("QUALIFY COALESCE(d - LAG(d) OVER (PARTITION BY symbol, twin ORDER BY d) > 60, TRUE)", "")],
    "switches 60 days apart counted twice": [("ORDER BY d) > 60, TRUE)", "ORDER BY d) > 59, TRUE)")],
    "switches 61 days apart counted once": [("ORDER BY d) > 60, TRUE)", "ORDER BY d) > 61, TRUE)")],
    "a pair's first switch alone counted": [
        ("QUALIFY COALESCE(d - LAG(d) OVER (PARTITION BY symbol, twin ORDER BY d) > 60, TRUE)",
         "QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, twin ORDER BY d) = 1")],
    "the actual exit bar ignored": [("exits.get(symbol) or fills", "fills")],
    "the scheduled exit used for the window": [("(symbol, reb), end)", '(symbol, reb), row["exit_date"])')],
    "the last price's bar ignored": [("fills.get((symbol, reb), end)", "end")],
    "a last price read in any period": [
        ("fills.get((symbol, reb), end)", "{s: d for (s, _), d in fills.items()}.get(symbol, end)")],
    "the other book of both exit methods ignored": [('dict(fills) if res.get("exit_method") == "both" else {}', "{}")],
    "a line its row leaves out always held": [('dict(fills) if res.get("exit_method") == "both" else {}', "dict(fills)")],
    "a row that lists fewer names accepted": [('len(names) < row["stocks_held"]', "False")],
    "a second profile row adds shared days": [("SELECT DISTINCT a.symbol", "SELECT a.symbol")],
    "the record's folder not made": [("path.parent.mkdir(parents=True, exist_ok=True)", "pass")],
    "a file named twice recorded twice": [
        ("list({book[1]: book for book in map(_read, args.results)}.values())", "list(map(_read, args.results))")],
    "names in the full list alone ignored": [('spans({"period_data": [row]})',
                                              'spans({"period_data": [dict(row, holdings_full=[])]})')],
    "the ticker CASH ignored": [("for line, day in out.items()", 'for line, day in out.items() if line[0] != "CASH"')],
    "line starts ignored": [("if symbol in starts and reb < starts[symbol]:", "if False:")],
    "line ends ignored at entry": [("if symbol in ends and reb > ends[symbol]:", "if False:")],
    "a purchase on the first day refused": [("reb < starts[symbol]", "reb <= starts[symbol]")],
    "a purchase on the last day refused": [("reb > ends[symbol]", "reb >= ends[symbol]")],
    "a hold after the switch counted": [(" in by_symbol[symbol] if reb < day", " in by_symbol[symbol]")],
    "a hold on the switch counted": [("if reb < day", "if reb <= day")],
    "a review of another symbol": [("(s, k, d): (v, e)", "(k, d): (v, e)"),
                                   ("reviews.get((symbol, signal, day)", "reviews.get((signal, day)")],
    "a review of another signal": [("(s, k, d): (v, e)", "(s, d): (v, e)"),
                                   ("reviews.get((symbol, signal, day)", "reviews.get((symbol, day)")],
    "a review of another day": [("(s, k, d): (v, e)", "(s, k): (v, e)"),
                                ("reviews.get((symbol, signal, day)", "reviews.get((symbol, signal)")],
    "same ignored": [('if verdict == "same":', "if False:")],
    "reused ignored": [('elif verdict == "reused":', "elif False:")],
    "reused covers a crossing": [('if verdict == "same":', 'if verdict in ("same", "reused"):')],
    "a line end on the switch covers it": [("ends[symbol] < day", "ends[symbol] <= day")],
    "an earlier line end ignored": [("elif ended:", "elif False:")],
    "holds across the switch ignored": [("max(exits) >= day", "False")],
    "only the earliest exit checked": [("max(exits) >= day", "min(exits) >= day")],
    "a line end covers a crossing in the bars": [('not (signal == "cik" and ended)', "not ended")],
    "a line end never covers a crossing CIK": [(' and not (signal == "cik" and ended)', "")],
    "an unreviewed switch after exit covered": [('left.append(dict(row, why="No earlier',
                                                 'covered.append(dict(row, why="No earlier')],
    "strict dropped": [(", strict=True", "")],
    "the last query group skipped": [("for sql in fetch_sql(symbols):", "for sql in fetch_sql(symbols)[:-1]:")],
    "always exits zero": [('return int(any(leg["left"] for leg in legs))', "return 0")],
    "the record written before the queries finish": [
        ("rows = findings(client, {", "if args.json:\n        _write_record(args.json, [])\n"
                                      "    rows = findings(client, {")],
    "a query for each file": [
        ("rows = findings(client, {", "[findings(client, held_lines(book[2])) for book in books]\n"
                                      "    rows = findings(client, {")],
    "the digest of a second read": [("hashlib.sha256(raw).hexdigest(), json", "path, json"),
                                    ("sha256=sha,", "sha256=hashlib.sha256(sha.read_bytes()).hexdigest(),")],
}
CHECKS = (find_failures, judge_failures, reviewed_failures, main_failures)


def from_text(text, path, name):
    """A module from source text, its __file__ the real one's."""
    mod = types.ModuleType(name)
    mod.__file__ = path
    exec(compile(text, path, "exec"), mod.__dict__)
    return mod


def scan_failures(src):
    """CHECKS' failures on the scan's source, or the errors the checks raised when none of them fails."""
    mod, failed, raised = from_text(src, PATH, "scan_source"), [], []
    for fn in CHECKS:
        try:
            failed += [f"{fn.__name__}: {x}" for x in fn(mod)]
        except Exception as e:   # an error isn't a check that failed
            raised.append(f"error: {fn.__name__}: {type(e).__name__}: {e}")
    return failed or raised


def guard_failures(src):
    return gate_failures(from_text(src, guard.__file__, "guard_source").dc_committed_problems)


def main():
    bad = []
    for path, mutants, fails in ((guard.__file__, GATE_MUTANTS, guard_failures), (PATH, MUTANTS, scan_failures)):
        src = pathlib.Path(path).read_text()
        found = fails(src)
        bad += found
        if not found:
            survived, raised = mutant_results(src, mutants, fails, "test_instrument_scan")
            bad += [f"mutant survived: {x}" for x in survived] + [f"mutant only raised: {x}" for x in raised]
    if bad:
        print("test_instrument_scan: FAIL")
        print("\n".join("   " + x for x in bad))
        sys.exit(1)
    print(f"test_instrument_scan: PASS ({len(HELD)} lines, {len(WANT)} findings, {len(JUDGE)} judged legs, "
          f"{len(MUTANTS)} scan and {len(GATE_MUTANTS)} gate mutants caught)")


if __name__ == "__main__":
    main()
