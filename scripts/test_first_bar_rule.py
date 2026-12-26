#!/usr/bin/env python3
"""Offline check of first-bar rule fb-1 (data_utils.FirstBarRule): a screen ranks only the lines with a stock_eod row
on or before its date (no network).

On a made-up warehouse with UINTEGER epochs, as the server stores them, screened on T: a line with bars before T stays,
whatever their price or volume and whether or not it still trades, and so does one whose first bar is on T. A line
whose first bar is the day after leaves as no_bar_yet, and one with no dated bar as no_bars. A small screen with the
rule before its dedup, percentile and cut gives the freed slots to the next names and scores listed lines only, and a
company whose preferred line isn't listed yet is held through its listed one. The rest is the record (a line listed
between two dates, a date screened again, a pool with nothing to drop, the whole block), two books on one connection
that keep their own lines, and the refusals: an empty load, one the plan's row cap cut, a screen before any load or
after a failed one. Each mutant of data_utils.py must fail a check on a wrong value.

Usage:
    python scripts/test_first_bar_rule.py [repo root]
"""
import os
import sys
import tempfile
from datetime import date, timedelta

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import data_utils as du   # noqa: E402
import test_data_checks as tdc   # noqa: E402  (its fake clients and topic_from_text)

T0 = date(2019, 7, 1)
T = date(2020, 7, 1)
T2 = date(2021, 7, 1)
ONE = timedelta(days=1)
LEG = "symbol IN (SELECT symbol FROM profile WHERE exchange = 'NYSE')"
OLD = [date(2010, 1, 4), date(2020, 6, 30), date(2020, 7, 2), date(2021, 7, 2)]
# symbol: its bars (None is a row with no date). Every line but ELSEWHERE is on the leg.
BARS = {
    "OLD": OLD,
    "ON_T": [T, T + ONE],
    "NEXT_DAY": [T + ONE, date(2021, 7, 2)],
    "NO_BARS": [],
    "UNPRICED": [date(2015, 3, 2)],          # its only bar has no price and no volume
    "SUSPENDED": [date(2012, 5, 1), date(2019, 1, 2)],
    "UNDATED": [None],
    "PART_DATED": [None, date(2018, 1, 2)],
    "O'QUOTE": [T + ONE],
    "ELSEWHERE": OLD,
}
KEPT = ["OLD", "ON_T", "PART_DATED", "SUSPENDED", "UNPRICED"]
FIRST_BARS = {s: min(du.utc_epoch(d) for d in days if d) for s, days in BARS.items()
              if any(days) and s != "ELSEWHERE"}
LEFT = {"ELSEWHERE": None, "NEXT_DAY": "2020-07-02", "NO_BARS": None, "O'QUOTE": "2020-07-02", "UNDATED": None}


def warehouse(bars, epoch="UINTEGER"):
    src = duckdb.connect()
    src.execute(f"CREATE TABLE stock_eod(symbol VARCHAR, dateEpoch {epoch}, adjClose DOUBLE, close DOUBLE,"
                " volume DOUBLE)")
    src.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR)")
    for s, days in bars.items():
        src.execute("INSERT INTO profile VALUES (?, ?)", [s, "LSE" if s == "ELSEWHERE" else "NYSE"])
        px, vol = (None, 0.0) if s == "UNPRICED" else (10.0, 1e6)
        for d in days:
            src.execute("INSERT INTO stock_eod VALUES (?, ?, ?, ?, ?)", [s, d and du.utc_epoch(d), px, px, vol])
    return src


def pool(con, rows, table="pool"):
    """A ranked pool of (symbol, score) rows: its SQL, which binds one parameter."""
    con.execute(f"CREATE OR REPLACE TABLE {table}(symbol VARCHAR, score DOUBLE)")
    if rows:
        con.executemany(f"INSERT INTO {table} VALUES (?, ?)", rows)
    return f"SELECT symbol, score FROM {table} WHERE score > ?"


def loaded(m, bars=None):
    con, rule = duckdb.connect(), m.FirstBarRule()
    rule.load(tdc.FakeClient(warehouse(BARS if bars is None else bars)), con, LEG)
    return con, rule


def survivors(con, rule, sql, day, limit=100):
    """The pool's symbols after the rule, with an outer parameter bound behind the pool's own."""
    out = con.execute(f"SELECT symbol FROM ({rule.pool_sql(con, sql, [0.0], day)}) ORDER BY symbol LIMIT ?",
                      [0.0, limit]).fetchall()
    return [s for s, in out]


def line_failures(m):
    f = []
    con, rule = loaded(m)
    if rule.first != FIRST_BARS:
        f.append(f"first bars {rule.first}")
    sql = pool(con, [(s, 1.0) for s in BARS] + [("NO_BARS", 2.0), ("OLD", 2.0)])   # a line on two rows
    if survivors(con, rule, sql, T) != sorted(KEPT + ["OLD"]):
        f.append(f"on T: {survivors(con, rule, sql, T)}")
    b = rule.block()
    if {r["symbol"]: r["first_bar"] for r in b["lines"]} != LEFT or b["dropped"] != 5 or \
            b["by_reason"] != {"no_bar_yet": 2, "no_bars": 3}:
        f.append(f"left on T: {b}")
    return f


def screen_failures(m):
    """A made-up screen: dedup by ISIN, then PERCENT_RANK, then the top three."""
    f = []
    con, rule = loaded(m, {**{s: OLD for s in ("A", "B", "C", "D", "SIB_Z")}, "NEW1": [T + ONE], "NEW2": [],
                           "SIB_A": [T + ONE]})
    sql = pool(con, [("NEW1", 9.0), ("NEW2", 8.0), ("SIB_A", 7.0), ("SIB_Z", 7.0), ("A", 6.0), ("B", 5.0),
                     ("C", 4.0), ("D", 3.0)])
    con.execute("CREATE TABLE isin_map(symbol VARCHAR, isin VARCHAR, isActivelyTrading BOOLEAN, home_ccy BOOLEAN)")
    con.execute("INSERT INTO isin_map SELECT symbol, CASE WHEN symbol LIKE 'SIB%' THEN 'US0000000001' END, TRUE, TRUE"
                " FROM pool")
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE)")
    con.execute("INSERT INTO prices_cache SELECT symbol, ?, 10.0 FROM pool WHERE symbol <> 'NEW2'",
                [du.utc_epoch(T + ONE)])

    def book(ranked):
        return con.execute(f"""
            SELECT symbol, PERCENT_RANK() OVER (ORDER BY score) AS pr
            FROM ({du.isin_dedup_sql(ranked, T, 1, 1.0)}) ORDER BY score DESC, symbol LIMIT 3""", [0.0]).fetchall()

    if [s for s, _ in book(sql)] != ["NEW1", "NEW2", "SIB_A"]:
        f.append(f"the book without the rule {book(sql)}")
    if book(rule.pool_sql(con, sql, [0.0], T)) != [("SIB_Z", 1.0), ("A", 0.75), ("B", 0.5)]:
        f.append(f"the book with the rule {book(rule.pool_sql(con, sql, [0.0], T))}")
    return f


def record_failures(m):
    f = []
    for order in (1, -1):   # the block doesn't follow the order of the rows or the dates
        con, rule = loaded(m)
        first = pool(con, [("OLD", 1.0), ("NO_BARS", 1.0)], "first_try")
        rows = [("NEXT_DAY", 1.0), ("NO_BARS", 1.0), ("OLD", 1.0), ("ON_T", 1.0)]
        again = pool(con, rows[::order], "again")
        rule.pool_sql(con, first, [0.0], (T0, T2)[::order][0])
        rule.pool_sql(con, first, [0.0], T)
        books = {d: survivors(con, rule, again, d) for d in (T, T2)[::order]}
        rule.pool_sql(con, first, [0.0], T0)
        if books != {T: ["OLD", "ON_T"], T2: ["NEXT_DAY", "OLD", "ON_T"]}:
            f.append(f"books {books}")
        b = rule.block()
        want = {"version": "fb-1", "rule": m.FirstBarRule.RULE, "dropped": 4,
                "by_reason": {"no_bar_yet": 1, "no_bars": 3},
                "lines": [{"symbol": "NEXT_DAY", "first_bar": "2020-07-02", "periods": 1},
                          {"symbol": "NO_BARS", "first_bar": None, "periods": 3}],
                "by_period": [{"rebalance_date": "2019-07-01", "no_bar_yet": 0, "no_bars": 1},
                              {"rebalance_date": "2020-07-01", "no_bar_yet": 1, "no_bars": 1},
                              {"rebalance_date": "2021-07-01", "no_bar_yet": 0, "no_bars": 1}]}
        if b != want:
            f.append(f"block {b}")
        rule.pool_sql(con, first.replace("score > ?", "score > ? AND symbol = 'OLD'"), [0.0], T)
        if rule.block()["by_period"][1] != {"rebalance_date": "2020-07-01", "no_bar_yet": 0, "no_bars": 0} or \
                rule.block()["lines"] != [{"symbol": "NO_BARS", "first_bar": None, "periods": 2}]:
            f.append(f"a date screened again {rule.block()}")
    if not m.FirstBarRule.RULE.strip():
        f.append("no rule text")
    con, rule = loaded(m)
    for name, rows in (("an empty pool", []), ("a pool of listed lines", [("OLD", 1.0)])):
        sql = pool(con, rows)
        if rule.pool_sql(con, sql, [0.0], T) != sql:
            f.append(f"{name} changed")
        if rule.block()["by_period"] != [{"rebalance_date": "2020-07-01", "no_bar_yet": 0, "no_bars": 0}]:
            f.append(f"{name}: {rule.block()['by_period']}")
    return f


def refused(call):
    """Whether call raises the rule's own RuntimeError; a DuckDB error on a half-made table is no refusal."""
    try:
        call()
    except RuntimeError:
        return True
    except duckdb.Error:
        return False
    return False


def load_failures(m):
    f = []
    sql = "SELECT symbol, score FROM pool WHERE score > ?"
    cut = tdc.FakeClient(warehouse(BARS))
    cut.last_query_cut = True
    bad = {"a load the row cap cut": cut,
           "an empty load": tdc.FakeClient(warehouse({"NO_BARS": []})),
           "an empty load with no bytes": tdc.EmptyBytesClient(warehouse({"NO_BARS": []})),
           "an undated load": tdc.FakeClient(warehouse({"UNDATED": [None]}))}
    for name, client in bad.items():
        con, rule = loaded(m)
        pool(con, [("OLD", 1.0)])
        rule.pool_sql(con, sql, [0.0], T)
        if not refused(lambda: rule.load(client, con, LEG)):
            f.append(f"{name} was taken")
        if not refused(lambda: rule.pool_sql(con, sql, [0.0], T)):
            f.append(f"a screen ran after {name}")
        try:   # a good load after the refused one, on the same connection
            again = rule.load(tdc.FakeClient(warehouse(BARS)), con, LEG), survivors(con, rule, sql, T)
        except duckdb.Error as e:
            again = str(e)[:80]
        if again != (len(FIRST_BARS), ["OLD"]):
            f.append(f"a load after {name}: {again}")
    con = duckdb.connect()
    pool(con, [("OLD", 1.0)])
    if not refused(lambda: m.FirstBarRule().pool_sql(con, sql, [0.0], T)):
        f.append("a screen ran before any load")
    con, rule = loaded(m)
    pool(con, [("NEXT_DAY", 1.0), ("OLD", 1.0)])
    rule.pool_sql(con, sql, [0.0], T)
    done = tdc.FakeClient(warehouse({"NEXT_DAY": OLD, "OLD": OLD}))
    done.last_query_cut = False
    rule.load(done, con, LEG)
    if rule.block()["by_period"] or rule.block()["lines"]:
        f.append("a second load kept the records")
    if survivors(con, rule, sql, T) != ["NEXT_DAY", "OLD"]:
        f.append("a second load kept the old bars")
    con, books = duckdb.connect(), {}   # two books on one connection, each with its own lines
    pool(con, [("A", 1.0), ("B", 1.0)])
    client = tdc.FakeClient(warehouse({"A": OLD, "B": OLD}))
    for s in ("A", "B"):
        books[s] = m.FirstBarRule()
        books[s].load(client, con, f"symbol = '{s}'")
    if not refused(lambda: m.FirstBarRule().load(client, con, "symbol = 'NONE'")):
        f.append("a third book loaded no line")
    if {s: survivors(con, r, sql, T) for s, r in books.items()} != {"A": ["A"], "B": ["B"]}:
        f.append("one book's load changed another's")
    return f


def failures(m):
    out = []
    for check in (line_failures, screen_failures, record_failures, load_failures):
        try:
            out += check(m)
        except Exception as e:   # reported as an error: main() requires a mutant to fail on a value
            out.append(f"error: {check.__name__}: {type(e).__name__}: {str(e)[:200]}")
    return out


FIRST = "SELECT symbol, MIN(dateEpoch) AS first_epoch"
FETCH = "FROM stock_eod WHERE ({sym_filter_sql}) AND dateEpoch IS NOT NULL"
CUT = "cut = utc_epoch(target_date)"
LEAVES = "if s not in self.first or self.first[s] > cut}"
OWN = "self.first, self.left, self.periods = {}, {}, {}"
MUTANTS = {   # text replacements on data_utils.py
    "the last bar, not the first": (FIRST, FIRST.replace("MIN(", "MAX(")),
    "undated rows read": (FETCH, "FROM stock_eod WHERE ({sym_filter_sql})"),
    "only priced bars": (FETCH, FETCH + " AND adjClose > 0"),
    "only traded bars": (FETCH, FETCH + " AND volume > 0"),
    "the leg's filter dropped": (FETCH, "FROM stock_eod WHERE dateEpoch IS NOT NULL"),
    "a first bar on the date is late": (LEAVES, LEAVES.replace(">", ">=")),
    "a first bar the day after counts": (CUT, CUT + " + 86400"),
    "a line with no bar stays": (LEAVES, "if s in self.first and self.first[s] > cut}"),
    "a line not listed yet stays": (LEAVES, "if s not in self.first}"),
    "one store for every book": (
        "self.first = dict(con.execute(",
        "self.first = globals().setdefault('_SHARED', {}); self.first.clear(); self.first.update(con.execute("),
    "nothing leaves the pool": ("return without_lines_sql(pool, dropped)", "return pool"),
    "a date screened again keeps its first record": (
        "self.left[target_date.isoformat()] = dropped", "self.left.setdefault(target_date.isoformat(), dropped)"),
    "a date screened again adds to its record": (
        "self.left[target_date.isoformat()] = dropped",
        "self.left.setdefault(target_date.isoformat(), {}).update(dropped)"),
    "a date with nothing to drop isn't recorded": (
        "self.record([(s, \"no_bars\"", "dropped and self.record([(s, \"no_bars\""),
    "an empty load is taken": ("raise RuntimeError(\"The first-bar query returned no dated bars.\")", "pass"),
    "a cut load is taken": (
        "raise RuntimeError(\"The plan's row cap cut the first-bar result. Missing lines would look like no bars.\")",
        "pass"),
    "a screen before the load runs": ("raise RuntimeError(\"Load first bars before screening.\")", "pass"),
    "a failed load leaves the last one usable": (OWN, "self.left, self.periods = {}, {}"),
    "a refused load blocks the next one": ('con.execute("DROP TABLE IF EXISTS _first_bars")', "pass"),
    "a load gives no count": ("_first_bars\")\n        return n", "_first_bars\")"),
    "a second load keeps the counts": (OWN, "self.first, self.left = {}, {}"),
    "a second load keeps the lines": (OWN, "self.first, self.periods = {}, {}"),
    "the reasons swapped": ('"no_bars" if first is None else "no_bar_yet"',
                            '"no_bar_yet" if first is None else "no_bars"'),
    "a line's periods not counted": ('"periods": 0})["periods"] += 1', '"periods": 0})["periods"] = 1'),
    "the lines in the order they left": ('[lines[s] for s in sorted(lines)]', "list(lines.values())"),
}


def main():
    base = failures(du)
    if base:
        print("test_first_bar_rule: FAIL", *base, sep="\n  ")
        sys.exit(1)
    with open(os.path.join(ROOT, "data_utils.py")) as fh:
        src = fh.read()
    bad = []
    with tempfile.TemporaryDirectory() as tmp:
        for i, (name, (old, new)) in enumerate(MUTANTS.items()):
            if src.count(old) != 1:
                bad.append(f"mutant anchor found {src.count(old)} times: {name}")
                continue
            got = failures(tdc.topic_from_text(src.replace(old, new), tmp, f"first_bar_mutant_{i}"))
            if all(g.startswith("error:") for g in got):
                bad.append(f"mutant {'caught only by an error' if got else 'survived'}: {name}")
    if bad:
        print("test_first_bar_rule: FAIL", *bad, sep="\n  ")
        sys.exit(1)
    print(f"test_first_bar_rule: PASS ({len(BARS)} lines, {len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
