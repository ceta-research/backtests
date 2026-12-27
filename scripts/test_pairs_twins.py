#!/usr/bin/env python3
"""Offline check of the pairs topics' twin rule, pairs_universe.py (no network).

drop_twins on made-up candidates and bars: two lines of one price series (a formation-year correlation
of 0.995 or more, or the same return on 90% or more of the days either moves) leave one, picked in the
company step's order; a frozen line is nobody's twin; other sectors, other years and pairs short of common
days are left alone; the year's counts follow the list. Then twin_sql and distinct_sql on their own, the
named companies company_keys joins, and what the live screens use: other_lines and leave_out_sql. Every
mutant of the module's source must trip a check.

Usage:
    python scripts/test_pairs_twins.py [repo root]
"""
import math
import os
import sys
import types
from datetime import date, datetime, timedelta, timezone

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PATH = os.path.join(ROOT, "pairs_universe.py")
with open(PATH) as fh:
    SRC = fh.read()
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))
from bulk_rows import insert_rows  # noqa: E402
from data_utils import utc_epoch  # noqa: E402
from pairs_math import correlated_returns, pearson, span  # noqa: E402

MIN_DAYS, MIN_PX = 200, 1.0
D18, D19, D20 = date(2018, 12, 31), date(2019, 1, 1), date(2020, 1, 1)
Y19 = span(D19, date(2019, 12, 31))
JAN = lambda day: date(2020, 1, day)
# 364 returns of a few percent, 44 of them 0: 320 moving days, 288 of which are 90%
BASE = [0.0 if i < 4 or i % 9 == 4 else 0.05 * math.sin(2.3 * i) for i in range(364)]
MOVING = [i for i, r in enumerate(BASE) if r]


def prices(rets, days=Y19, start=50.0):
    """{day: price} whose returns are `rets`."""
    px, level = {days[0]: start}, start
    for d, r in zip(days[1:], rets):
        level *= 1.0 + r
        px[d] = level
    return px


def off_on(n_days, by=0.04):
    """BASE with another return on its first n_days moving days."""
    changed = set(MOVING[:n_days])
    return [r + (by if i % 2 else -by) if i in changed else r for i, r in enumerate(BASE)]


SLOW = [0.0004 * math.sin(2.3 * i) for i in range(364)]                      # a line that hardly moves
SHIFT = lambda by: [r + (by if i % 2 else -by) for i, r in enumerate(SLOW)]
WIDE = correlated_returns(0.0, BASE)                                         # as wide as BASE, unrelated to it
EDGE = [[r + s * 0.09 * w for r, w in zip(BASE, WIDE)] for s in (1, 0, -1)]  # neighbours at 0.996, ends at 0.984
ENTRY = {JAN(2): 5.0}
L = []


def line(symbol, sector, px, entry=ENTRY, size=1e6, cap=5e9, years=(2020,)):
    L.append((symbol, sector, {**px, **(entry or {})}, size, cap, years))


base = prices(BASE)
line("COA", "Corr", base), line("COB", "Corr", prices(correlated_returns(0.99496, BASE)))           # rounds to 0.9950
line("CUA", "CorrUnder", base), line("CUB", "CorrUnder", prices(correlated_returns(0.99494, BASE)))   # to 0.9949
line("RA", "Same", base), line("RB", "Same", prices(off_on(32)))
line("RUA", "SameUnder", base), line("RUB", "SameUnder", prices(off_on(33)))
line("RZA", "OneStill", base), line("RZB", "OneStill", prices([0.0 if i in MOVING[:33] else r for i, r in enumerate(BASE)]))
line("TIA", "Within", prices(SLOW)), line("TIB", "Within", prices(SHIFT(0.00009)))
line("TOA", "Beyond", prices(SLOW)), line("TOB", "Beyond", prices(SHIFT(0.00011)))
flat = {d: 50.0 for d in Y19}
line("FRA", "Frozen", flat), line("FRB", "Frozen", base), line("FRC", "Frozen", flat)
line("FTA", "FrozenTiny", flat), line("FTB", "FrozenTiny", prices([r / 1000 for r in BASE]))
# 200 common return days and 199, the second with a bar on each side of the year
late = lambda n: {d: p for d, p in base.items() if d >= Y19[-1] - timedelta(days=n)}
line("DA", "Days200", base), line("DB", "Days200", late(200))
line("DUA", "Days199", {D18: 50.0, **base}, {**ENTRY, D20: 5.0})
line("DUB", "Days199", {D18: 50.0, **late(199)}, {**ENTRY, D20: 5.0})
# the line kept: buyable at entry, then the shorter symbol, the larger size, the symbol
line("BU", "Buyable", base, {JAN(2): 0.99, JAN(3): 5.0}), line("BULONG", "Buyable", base)
line("GA", "NoBar", base, {JAN(13): 5.0}), line("GALONG", "NoBar", base, {JAN(12): 5.0})
line("AT", "AtFloor", base, {JAN(2): 1.0}), line("ATLONG", "AtFloor", base)
line("LE", "Shorter", base, size=2e5), line("LELONG", "Shorter", base, size=9e9)
line("SZA", "Larger", base, size=2e5), line("SZB", "Larger", base, size=3e5)
line("EQB", "Symbol", base), line("EQA", "Symbol", base)
line("OFA", "Offset", base, {JAN(1): 5.0}), line("OFB", "Offset", base, {JAN(12): 5.0})
# more than two lines: three twins leave one; the middle of a chain goes, its ends stay
line("THA", "Three", base), line("THB", "Three", base), line("THC", "Three", base)
for name, rets in zip(("CHA", "CHB", "CHC"), EDGE):
    line(name, "Chain", prices(rets))
for name, rets in zip(("ENA", "ENMID", "ENB"), EDGE):   # both ends are kept before their middle
    line(name, "Ends", prices(rets))
line("S1", "SectorOne", base), line("S2", "SectorTwo", base)
# twins in 2019 and not in 2020, candidates of both trading years
line("YA", "Years", {**base, **prices(BASE, span(D20, date(2020, 12, 29)))}, None, years=(2020, 2021))
line("YB", "Years", {**base, **prices(WIDE, span(D20, date(2020, 12, 29)))}, None, years=(2020, 2021))
# a twin that is a candidate of the next year only; a kept line later in the alphabet than its twin
line("LYA", "NextYear", base), line("LYB", "NextYear", base, years=(2021,))
line("ZK", "Order", base), line("AAALONG", "Order", base)
# the smallest candidate of the year and one of the two without a cost cap are dropped
line("MIA", "Smallest", base, size=1.5e5, cap=None), line("MIB", "Smallest", base, size=1e5, cap=None)
DUP_DAY = date(2019, 7, 1)   # DPB prints this day a second time, 50% higher
line("DPA", "TwicePrinted", base), line("DPB", "TwicePrinted", base)

ONE = 1.0
DROPPED = {   # {trading year: {dropped line: (the kept line it is a twin of, their correlation)}} at offset 1
    2020: {"COB": ("COA", 0.995), "RB": ("RA", None), "TIB": ("TIA", None), "DB": ("DA", ONE),
           "BU": ("BULONG", ONE), "GA": ("GALONG", ONE), "ATLONG": ("AT", ONE), "LELONG": ("LE", ONE),
           "SZA": ("SZB", ONE), "EQB": ("EQA", ONE), "OFA": ("OFB", ONE), "THB": ("THA", ONE), "THC": ("THA", ONE),
           "CHB": ("CHA", None), "ENMID": ("ENA", None), "YB": ("YA", ONE), "MIB": ("MIA", ONE),
           "DPB": ("DPA", None), "AAALONG": ("ZK", ONE)},
    2021: {}, 2022: {}}
AT_OFFSET0 = {"OFB": ("OFA", ONE), "GALONG": ("GA", ONE)}   # what replaces OFA's and GA's rows at offset 0


def ep(d):
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp())


def leg(order=1):
    """con with the made-up candidates and bars, inserted in the order given."""
    con = duckdb.connect()
    con.execute("CREATE TABLE candidates(yr INTEGER, symbol VARCHAR, sector VARCHAR, company VARCHAR,"
                " size_usd DOUBLE, cap_usd DOUBLE)")
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_date DATE, trade_epoch BIGINT, adjClose DOUBLE)")
    cands = [(y, s, sec, s, size, cap) for s, sec, _, size, cap, years in L for y in years]
    rows = [(s, d, ep(d), p) for s, _, px, *_ in L for d, p in px.items()]
    rows += [("DPB", DUP_DAY, ep(DUP_DAY), 1.5 * base[DUP_DAY])]
    con.executemany("INSERT INTO candidates VALUES (?, ?, ?, ?, ?, ?)", cands[::order])
    for i in range(0, len(rows), 2000):
        part = rows[::order][i:i + 2000]
        con.execute("INSERT INTO prices_cache VALUES " + ", ".join(["(?, ?, ?, ?)"] * len(part)),
                    [v for r in part for v in r])
    return con


LEGS = {order: leg(order) for order in (1, -1)}


def load(src):
    mod = types.ModuleType("pairs_universe_under_test")
    mod.__file__ = PATH
    exec(compile(src, PATH, "exec"), mod.__dict__)
    mod.print = lambda *a, **k: None
    return mod


def run(mod, order, offset):
    """(per-year counts, {year: symbols}) after drop_twins on a leg, whose tables are put back."""
    con = LEGS[order]
    per_year = {y: {"eligible": 99, "sector_cut_usd": {"Corr": 7.0}, "candidates": -1} for y in DROPPED}
    con.execute("BEGIN")
    try:
        mod.drop_twins(con, per_year, offset, MIN_PX, MIN_DAYS)
        left = {y: [s for (s,) in con.execute("SELECT symbol FROM candidates WHERE yr = ? ORDER BY 1", [y]).fetchall()]
                for y in DROPPED}
    finally:
        con.execute("ROLLBACK")
    return per_year, left


def dup_corr(high_first=True):
    """DPA and DPB's correlation when the day's two prints are taken high first, as the topics take them."""
    prints = lambda p: (1.5 * p, p)[::1 if high_first else -1]
    seq = [(d, p) for d, p in sorted(base.items()) for p in (prints(p) if d == DUP_DAY else (p,))]
    ra = {d: base[d] / base[p] - 1.0 for p, d in zip(Y19, Y19[1:])}
    rb = [(d, p / q - 1.0) for (_, q), (d, p) in zip(seq, seq[1:])]
    return pearson([ra[d] for d, _ in rb], [r for _, r in rb])


def drop_checks(mod):
    """drop_twins at both offsets, on both insertion orders."""
    if len(MOVING) != 320 or round(dup_corr(), 4) == round(dup_corr(False), 4):
        yield f"fixture: {len(MOVING)} moving days, a twice-printed day at {dup_corr()} either way"
    for offset in (1, 0):
        dropped = {y: dict(d) for y, d in DROPPED.items()}
        if offset == 0:
            for sym in ("OFA", "GA"):
                del dropped[2020][sym]
            dropped[2020].update({"OFB": AT_OFFSET0["OFB"], "GALONG": ("GA", ONE)})
        results = {order: run(mod, order, offset) for order in LEGS}
        if repr(results[1]) != repr(results[-1]):
            yield f"offset {offset}: the same rows in another order give different lists or counts"
        per_year, left = results[1]
        for y, gone in dropped.items():
            lines = {s: (sec, size, cap) for s, sec, _, size, cap, years in L if y in years and s not in gone}
            if left[y] != sorted(lines):
                yield (f"{y} at offset {offset}: dropped by mistake {sorted(set(lines) - set(left[y]))},"
                       f" kept by mistake {sorted(set(left[y]) - set(lines))}")
            want = {"eligible": 99, "sector_cut_usd": {"Corr": 7.0}, "same_series": len(gone),
                    "candidates": len(lines), "sectors": len({v[0] for v in lines.values()}),
                    "min_size_usd": min((v[1] for v in lines.values()), default=None),
                    "no_cost_cap": sum(v[2] is None for v in lines.values())}
            got = {k: v for k, v in per_year[y].items() if k != "twins"}
            if got != want:
                yield f"{y} at offset {offset}: counts {got} != {want}"
            twins = per_year[y].get("twins")
            pairs = sorted((kept, sym) for sym, (kept, _) in gone.items())
            if not isinstance(twins, list) or [(t.get("kept"), t.get("dropped")) for t in twins] != pairs:
                yield f"{y} at offset {offset}: twins {twins} != {pairs}"
                continue
            for t in twins:
                corr = gone[t["dropped"]][1]
                if sorted(t) != ["corr", "dropped", "kept"] or (corr is not None and t["corr"] != corr):
                    yield f"{y}: twin {t}, its correlation should be {corr}"
                if t["dropped"] == "DPB" and t["corr"] != round(dup_corr(), 4):
                    yield f"a day printed twice: {t['corr']} != {round(dup_corr(), 4)}"


def sql_checks(mod):
    """twin_sql and distinct_sql on their own: never NULL for a twin test, never true for an undefined pair."""
    tiny = [(0.0, 0.00001 * (i % 3)) for i in range(50)]
    near_one = list(zip(BASE, correlated_returns(0.9, BASE)))
    for what, rows, twin, distinct in (("one day", [(0.01, 0.01)], False, False),
                                       ("two frozen lines", [(0.0, 0.0)] * 50, False, False),
                                       ("a frozen line and tiny moves", tiny, False, False),
                                       ("one series", list(zip(BASE, BASE)), True, False),
                                       ("two companies", near_one, False, True)):
        con = duckdb.connect()
        con.execute("CREATE TABLE r(a DOUBLE, b DOUBLE)")
        con.executemany("INSERT INTO r VALUES (?, ?)", rows)
        got = con.execute(f"SELECT {mod.twin_sql('r.a', 'r.b')} FROM r").fetchone()[0]
        kept = con.execute(f"SELECT 1 FROM r HAVING COUNT(*) > 0 AND {mod.distinct_sql('r.a', 'r.b')}").fetchall()
        if got is not twin or bool(kept) is not distinct:
            yield f"{what}: twin {got}, distinct {bool(kept)}; expected {twin}, {distinct}"


NAMED = [("BBL", "BHP"), ("CCL", "CUK"), ("BEP-UN.TO", "BEPC.TO"), ("QSP-UN.TO", "QSR.TO"),
         ("TATAMTRDVR.NS", "TMPV.NS"), ("BHARTIARTL.NS", "E1AIRTELPP.NS")]


def named_checks(mod):
    """Six pairs of lines are one company although nothing in their profile or prices says so."""
    row = lambda s: {"symbol": s, "isin": f"ZZ{s}", "cik": None, "companyName": f"{s} own name"}
    keys = mod.company_keys([row(s) for pair in NAMED for s in pair])
    for a, b in NAMED:
        if keys[a] != keys[b] or list(keys.values()).count(keys[a]) != 2:
            yield f"{a} and {b} are not one company of two lines: {keys[a]}, {keys[b]}"
        if mod.company_keys([row(a)]) != {a: a} or mod.company_keys([row(b)]) != {b: b}:
            yield f"{a} or {b} alone in a leg is not its own company"


PROFILES = [   # symbol, isin, cik, name, actively trading, fetched at
    ("ISB", "X1", None, "One", True, 9), ("ISAA", "X1", None, "Two", True, 9),       # one ISIN
    ("CKA", "X2", "0042", "Three", True, 9), ("CKB", "X3", "42", "Four", True, 9),   # one cik
    ("NMA", "X4", None, "Same Name (A)", True, 9), ("NMBB", "X5", None, "Same Name", True, 9),
    ("BHP", "X6", None, "Five", True, 9), ("BBL", "X7", None, "Six", True, 9),       # named
    ("O'X", "X8", None, "Seven", True, 9), ("O'XX", "X8", None, "Eight", True, 9),   # a quote
    ("OLD", "X9", None, "Nine", True, 9), ("OLDER", "X10", None, "Ten", True, 9),
    ("OLDER", "X9", None, "Ten", True, 1),                                           # an ISIN it had
    ("DE", "X11", None, "Eleven", False, 9), ("DEAD", "X11", None, "Twelve", True, 9),   # outside `where`
    ("ALONE", "X12", None, "Thirteen", True, 9)]
# One company a row, its lines by one ISIN, the one to keep first; "-" marks a line with too few bars to pair,
# which is neither kept nor left out. {line: (close, adjClose, volume, currency, last bar's days back)}
LINE = (5.0, 5.0, 10, "USD", 0)
CHOICES = [
    {"SHORT": LINE, "SHORTER": LINE, "-SH": LINE, "-SHO": LINE},
    {"PRICED": LINE, "-PR": LINE},                                                  # a bar priced 0.0
    {"EARLY": LINE, "-EA": LINE},                                                   # a bar before the window
    {"RTLIVE": (*LINE[:4], 13), "RT": (*LINE[:4], 14)},                             # no trade in the last 14 days
    {"ZVLIVE": LINE, "ZV": LINE},                                                   # a recent bar without volume
    {"LN": LINE, "LNMORE": (5.0, 5.0, 9e6, "USD", 0)},                              # shorter before more traded
    {"TLB": LINE, "TLA": LINE},                                                     # TLA trades on one day alone
    {"DVB": (101.0, 98.0, 10, "USD", 0), "DVA": (100.0, 100.0, 10, "USD", 0)},      # close, not adjClose
    {"UNB": (5.0, 5.0, 10, "GBP", 0), "UNA": (5.0, 5.0, 200, "GBp", 0)},            # pounds before pence
    {"UPB": (5.0, 5.0, 9000, "GBp", 0), "UPA": LINE},                               # 450 pounds before 50 dollars
    {"FXB": LINE, "FXA": (5.0, 5.0, 9000, "KRW", 0)},                               # 1,300 won a dollar, the larger of a day's rates
    {"NRB": LINE, "NRA": (5.0, 5.0, 9000, "XTS", 0), "NRC": (5.0, 5.0, 9000, None, 0)},   # no rate in 7 days
    {"NSB": (5.0, 5.0, 20, "XTS", 0), "NSA": (5.0, 5.0, 10, "XTS", 0)}]             # neither has one


def days_back(n):
    return datetime.now(timezone.utc).date() - timedelta(days=n)


class Profiles:
    """A client over a made-up profile table, its lines' bars and today's exchange rates."""

    def __init__(self):
        c = self.con = duckdb.connect()
        self.fail_next = 0
        c.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR, sector VARCHAR, country VARCHAR, currency VARCHAR,"
                  " isin VARCHAR, cik VARCHAR, companyName VARCHAR, isActivelyTrading BOOLEAN, isEtf BOOLEAN,"
                  " isFund BOOLEAN, fetchedAtEpoch BIGINT)")
        c.execute("CREATE TABLE stock_eod(symbol VARCHAR, date VARCHAR, close DOUBLE, adjClose DOUBLE, volume DOUBLE)")
        c.execute("CREATE TABLE forex_prices_daily(symbol VARCHAR, dateEpoch BIGINT, close DOUBLE)")
        lines = {p[0]: LINE for p in PROFILES}
        profiles = [(s, "USD", isin, cik, name, live, at) for s, isin, cik, name, live, at in PROFILES]
        for i, company in enumerate(CHOICES):
            for s, spec in company.items():
                s = s.lstrip("-")
                lines[s] = spec
                profiles.append((s, spec[3], f"Y{i}", None, f"{s} own name", True, 9))
        insert_rows(c, "profile", [(s, "NYSE", "Tech", "US", ccy, isin, cik, name, live, False, False, at)
                                   for s, ccy, isin, cik, name, live, at in profiles])
        # three bars from 2 January 2020, and a recent one
        bars = {(s, d): [close, adj, volume] for s, (close, adj, volume, _, last) in lines.items()
                for d in (JAN(2), JAN(3), JAN(4), days_back(last))}
        del bars["SHO", JAN(4)]
        for d in [d for s, d in bars if s == "SH"]:
            del bars["SH", d]
        bars["PR", JAN(4)][1] = 0.0
        bars["EA", JAN(1)] = bars.pop(("EA", JAN(2)))
        bars["ZV", days_back(0)][2] = 0
        for d in (JAN(2), JAN(3)):
            bars["TLA", d][2] = None
        bars["TLA", days_back(0)][2] = 9e9
        insert_rows(c, "stock_eod", [(s, str(d), *bar) for (s, d), bar in bars.items()])
        insert_rows(c, "forex_prices_daily", [
            (pair, utc_epoch(days_back(n)), rate) for pair, n, rate in (
                ("USDGBP", 1, 0.8), ("USDGBP", 3, 10.0), ("USDKRW", 1, 800.0), ("USDKRW", 1, 1300.0), ("USDKRW", 1, 800.0),
                ("USDKRW", 3, 0.001), ("USDXTS", 8, 0.001), ("EURXTS", 1, 0.001))])

    def query(self, sql, format="json", **kw):
        self.strict = kw.get("strict")
        if self.fail_next:
            self.fail_next -= 1
            raise RuntimeError("Rate limited. Retry after 1s")
        cur = self.con.execute(sql)
        return [dict(zip([d[0] for d in cur.description], r)) for r in cur.fetchall()]


CLIENT = Profiles()
OTHERS = sorted(["BHP", "CKB", "ISAA", "NMBB", "O'XX"] + [s for c in CHOICES for s in list(c)[1:] if s[0] != "-"])


def screen_checks(mod):
    """What the live screens leave out: of a company's lines with enough bars to pair, all but the one that still
    trades, then the shortest, the most traded, the first."""
    slept = []
    mod.time = types.SimpleNamespace(sleep=slept.append)
    CLIENT.fail_next = 1
    got = mod.other_lines(CLIENT, "isActivelyTrading = true", "DATE '2020-01-02'", 3)
    if got != OTHERS or len(slept) != 1:
        yield f"other_lines: {got} != {OTHERS}, slept {slept}"
    if CLIENT.strict is not True:
        yield "other_lines would work on a list the plan's row cap cut"
    if mod.leave_out_sql([]) != "":
        yield "leave_out_sql of no line is not empty"
    many = [f"S{i:05d}.XX" for i in range(4500)]
    if len(mod.leave_out_sql(many)) > 45100:
        yield "leave_out_sql spends more than ten characters on a nine-character symbol"
    for term, table in ((mod.leave_out_sql(OTHERS), "profile p"),
                        (mod.leave_out_sql(OTHERS, "p.symbol"), "profile p JOIN profile m ON p.symbol = m.symbol")):
        left = [s for (s,) in CLIENT.con.execute(f"SELECT DISTINCT p.symbol FROM {table} WHERE true {term} ORDER BY 1").fetchall()]
        if left != sorted(({p[0] for p in PROFILES} | {s.lstrip("-") for c in CHOICES for s in c}) - set(OTHERS)):
            yield f"leave_out_sql on {table}: left {left}"


DUP_ORDER = "ORDER BY p.trade_date, p.adjClose DESC NULLS LAST)"
WINDOW = "p.trade_date >= '{year - 1}-01-01' AND p.trade_date < '{year}-01-01'"
KEPT_TEST = "if a not in dropped and b not in dropped:"
BUYABLE = "CASE WHEN px.adjClose > 0 AND px.adjClose >= {float(min_leg_price)} THEN 0 ELSE 1 END,"
VALUE = "MEDIAN(COALESCE(close * volume, 0))"
RATE = "ARG_MAX(close, (dateEpoch, close))"
BARS_TEST = "HAVING COUNT(*) > {int(min_days)}"
MUTANTS = {
    # the test itself
    "correlation of 0.995 is not a twin": ("4) >= {TWIN_CORR}", "4) > {TWIN_CORR}"),
    "correlation of 0.9949 is a twin": ("TWIN_CORR = 0.995 ", "TWIN_CORR = 0.9949 "),
    "correlation not rounded": ("ROUND(CORR({a}, {b}), 4) >=", "CORR({a}, {b}) >="),
    "no same-return test": ("        OR AVG(CASE", "        OR false AND AVG(CASE"),
    "same return on exactly 90% is not a twin": (">= {TWIN_SAME_SHARE}), false)", "> {TWIN_SAME_SHARE}), false)"),
    "same return on 89% is a twin": ("TWIN_SAME_SHARE = 0.9 ", "TWIN_SAME_SHARE = 0.89 "),
    "days on which neither line moves count": ("\n           FILTER (WHERE {a} <> 0 OR {b} <> 0)", ""),
    "only days on which both move count": ("{a} <> 0 OR {b} <> 0", "{a} <> 0 AND {b} <> 0"),
    "returns 0.00011 apart are the same": ("TWIN_SAME_TOL = 1e-4 ", "TWIN_SAME_TOL = 1.2e-4 "),
    "returns 0.00009 apart differ": ("TWIN_SAME_TOL = 1e-4 ", "TWIN_SAME_TOL = 8e-5 "),
    "an undefined correlation can be a twin": ("COALESCE(isfinite(CORR({a}, {b})) AND (", "COALESCE((CORR({a}, {b}) IS NOT NULL) AND ("),
    "twin test NULL without a correlation": ('return f"""COALESCE(isfinite(', 'return f"""NULLIF(isfinite('),
    "a screen pair needs no finite correlation": ('return f"(isfinite(CORR({a}, {b})) AND NOT', 'return f"(true AND NOT'),
    "a screen pair can be a twin": ('AND NOT {twin_sql(a, b)})"', 'AND true)"'),
    # the pairs compared
    "199 common days are enough": ("HAVING COUNT(*) >= {int(min_days)} AND", "HAVING COUNT(*) >= {int(min_days) - 1} AND"),
    "200 common days are not enough": ("HAVING COUNT(*) >= {int(min_days)} AND", "HAVING COUNT(*) > {int(min_days)} AND"),
    "sectors compared": ("ON a.trade_date = b.trade_date AND a.sector = b.sector", "ON a.trade_date = b.trade_date"),
    "the bar before the formation year read": (WINDOW, WINDOW.replace(">= '{year - 1}-01-01'", ">= '{year - 2}-12-31'")),
    "the bar after the formation year read": (WINDOW, WINDOW.replace("< '{year}-01-01'", "<= '{year}-01-01'")),
    "the trading year's bars read": (WINDOW, "p.trade_date >= '{year}-01-01' AND p.trade_date < '{year + 1}-01-01'"),
    "another year's candidates compared": ("WHERE d.yr = {year}", "WHERE d.yr >= {year}"),
    "a day printed twice taken low first": (DUP_ORDER, DUP_ORDER.replace("DESC NULLS LAST", "ASC")),
    # the line kept
    "kept: not the buyable line": (BUYABLE, ""),
    "kept: entry floor exclusive": ("px.adjClose >= {float(min_leg_price)}", "px.adjClose > {float(min_leg_price)}"),
    "kept: always at offset 1": ('_entry_bar_sql(year, offset_days, "prices_cache")', '_entry_bar_sql(year, 1, "prices_cache")'),
    "kept: always at offset 0": ('_entry_bar_sql(year, offset_days, "prices_cache")', '_entry_bar_sql(year, 0, "prices_cache")'),
    "kept: size before symbol length": ("LENGTH(d.symbol), d.size_usd DESC, d.symbol", "d.size_usd DESC, LENGTH(d.symbol), d.symbol"),
    "kept: the smaller line": ("LENGTH(d.symbol), d.size_usd DESC,", "LENGTH(d.symbol), d.size_usd,"),
    "kept: the last symbol": ("d.size_usd DESC, d.symbol\"\"\"", "d.size_usd DESC, d.symbol DESC\"\"\""),
    # more than two lines
    "a twin of a dropped line goes too": (KEPT_TEST, "if b not in dropped:"),
    "a dropped line listed once per twin": (KEPT_TEST, "if a not in dropped:"),
    # the list and the counts
    "twins stay in the list": ("        if dropped:\n            con.execute", "        if False:\n            con.execute"),
    "twins dropped from every year": ('"DELETE FROM candidates WHERE yr = ? AND symbol', '"DELETE FROM candidates WHERE ? > 0 AND symbol'),
    "counts of before the drop": ("twins=twins, **_candidate_counts(con, year))", "twins=twins)"),
    "twins in no order": ('key=lambda t: (t["kept"], t["dropped"])', 'key=lambda t: t["dropped"]'),
    # one company by name, and the screens' terms
    "no named companies": ("        if a in lines and b in lines:\n            union((a, b))", "        pass"),
    "a named line alone fails": ("if a in lines and b in lines:", "if True:"),
    "a named pair missing": ('("CCL", "CUK"), ', ""),
    "a cut profile list accepted": ('    """, strict=True)', '    """)'),
    "other lines: no retry on a rate limit": ("rows = _waiting(client).query(", "rows = client.query("),
    "other lines: every profile row": ("        QUALIFY {_PROFILE_RANK} = 1\n", ""),
    "other lines: the oldest profile row": ("ORDER BY p.fetchedAtEpoch DESC NULLS LAST", "ORDER BY p.fetchedAtEpoch ASC NULLS LAST"),
    "other lines: the screen's filter ignored": ("        WHERE {where}\n        QUALIFY", "        QUALIFY"),
    "other lines: a line with too few bars stands for its company": (BARS_TEST, "HAVING true"),
    "other lines: one bar short is enough": (BARS_TEST, BARS_TEST.replace(">", ">=")),
    "other lines: bars from before the window": ("CAST(date AS DATE) >= {since} AND", "true AND"),
    "other lines: unpriced bars counted": (">= {since} AND adjClose > 0", ">= {since}"),
    "other lines: the first symbol kept, not the shortest": ('len(r["symbol"]), ', ""),
    "other lines: a line that stopped trading kept": ('not r["traded"], ', ""),
    "other lines: a thin line kept": ("per_usd is None, -value,", "per_usd is None,"),
    "other lines: the most traded kept, not the shortest": ('len(r["symbol"]), per_usd is None, -value,',
                                                            'per_usd is None, -value, len(r["symbol"]),'),
    "other lines: pence read as pounds": ('r["traded_value"] * unit /', 'r["traded_value"] /'),
    "other lines: pence without a rate": ("CASE p.currency {majors} ELSE p.currency END", "p.currency"),
    "other lines: value in the quote currency": ("* unit / (per_usd or 1.0)", "* unit"),
    "other lines: a line without a rate first": ("per_usd is None, -value", "per_usd is not None, -value"),
    "other lines: a line without a rate ranked by its quote": ("per_usd is None, -value", "-value"),
    "other lines: the oldest rate": (RATE, "ARG_MIN(close, dateEpoch)"),
    "other lines: the largest rate, not the newest": (RATE, "ARG_MAX(close, (close, dateEpoch))"),
    "other lines: a day's first rate": (RATE, "ARG_MAX(close, dateEpoch)"),
    "other lines: a day's smaller rate": (RATE, "ARG_MAX(close, (dateEpoch, -close))"),
    "other lines: a stale rate used": (" AND dateEpoch >= {fx_from}", ""),
    "other lines: another base currency's rate": ("symbol LIKE 'USD___'", "symbol LIKE '______'"),
    "other lines: one big day decides": (VALUE, VALUE.replace("MEDIAN", "MAX")),
    "other lines: untraded days left out of the traded value": (VALUE, "MEDIAN(close * volume)"),
    "other lines: traded value on dividend-adjusted closes": (VALUE, VALUE.replace("close", "adjClose")),
    "other lines: the kept lines returned": ("sorted(set(keys) - set(kept.values()))", "sorted(kept.values())"),
    "leave-out term on no line": ('    if not symbols:\n        return ""\n    names', '    names'),
    "quote not doubled": ('",".join(symbols).replace("\'", "\'\'")', '",".join(symbols)'),
    "leave-out column ignored": ("AND {column} NOT IN", "AND symbol NOT IN"),
}


def failures(src, first_only=False):
    out = []
    try:
        mod = load(src)
        for check in (named_checks, sql_checks, drop_checks, screen_checks):
            for f in check(mod):
                out.append(f)
                if first_only:
                    return out
    except Exception as e:  # a mutant that breaks the module fails loudly
        out.append(f"error: {type(e).__name__}: {e}")
    finally:
        CLIENT.fail_next = 0
    return out


def main():
    base_failures = failures(SRC)
    if base_failures:
        print("test_pairs_twins: FAIL", *base_failures, sep="\n  ")
        sys.exit(1)
    for name, (old, new) in MUTANTS.items():
        if SRC.count(old) != 1:
            print(f"test_pairs_twins: FAIL (mutant anchor not unique: {name})")
            sys.exit(1)
    survived = [name for name, (old, new) in MUTANTS.items() if not failures(SRC.replace(old, new), first_only=True)]
    if survived:
        print("test_pairs_twins: FAIL (mutants survived:", survived, ")")
        sys.exit(1)
    print(f"test_pairs_twins: PASS ({len(L)} lines, {len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
