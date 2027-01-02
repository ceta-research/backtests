#!/usr/bin/env python3
"""Offline check of lag rule lr-3-listed's first bar (data_utils.LAG_RULES_V3_LISTED): a fiscal-year row is readable
from the later of its public day and its line's first dated stock_eod bar (no network).

On a made-up warehouse with UINTEGER epochs, as the server stores them, loaded into two caches: a line listed long ago
reads on its public day, whatever its bars' price or volume and whether or not it still trades; so does one listed
after the period end but before the public day. A line whose first bar is on the rebalance date T is read that day, and
one whose first bar is the day after isn't. A line with no dated bar is never read, and isn't taken for a row the rule
can't date (undated_cap_sql); a row on an exchange with no entry stays NULL whatever its bars. public_epoch keeps the
day lr-3 gives, so a three-year-old row of a line listed on T fails a 400-day age limit. The rest: the counts and
late_lines typed by hand; a second load after the bars changed, and one of lr-2 over lr-3-listed; lr-1, lr-2 and lr-3
send no stock_eod query and carry no first-bar field; a load whose first bars come back empty, all undated or cut by the
plan's row cap raises before a row is dated, and the next load on that connection is right. Each mutant of
data_utils.py must fail a check on a wrong value.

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
DU_PATH = os.path.join(ROOT, "data_utils.py")
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import data_utils as du   # noqa: E402
import test_data_checks as tdc   # noqa: E402  (its fake clients and topic_from_text)

ep = du.utc_epoch
ONE = timedelta(days=1)
T = date(2020, 7, 1)          # the rebalance date
P = date(2020, 3, 31)         # most rows' period end
PUB = date(2020, 5, 30)       # its public day on NSE, 60 days on
OLD_P = date(2017, 3, 31)
FILED = date(2020, 5, 10)     # the NYSE lines' filing date
NEVER = 2 ** 63 - 1           # the availability day of a line with no dated bar
LONG_AGO = [date(2010, 1, 4), date(2020, 6, 30), date(2020, 7, 2)]
LEG = "symbol IN (SELECT symbol FROM profile)"
CACHES = ("metrics_cache", "ratios_cache")

# symbol: (exchange, period ends, bars: a date, None for a row with no date)
LINES = {
    "OLD": ("NSE", [P], LONG_AGO),
    "SUSPENDED": ("NSE", [P], [date(2012, 5, 1), date(2019, 1, 2)]),
    "UNPRICED": ("NSE", [P], [date(2015, 3, 2), T + ONE]),     # its 2015 bar has no price and no volume
    "PART_DATED": ("NSE", [P], [None, date(2018, 1, 2)]),
    "BEFORE_PUB": ("NSE", [P], [date(2020, 4, 15)]),
    "ON_T": ("NSE", [P], [T, T + ONE]),
    "NEXT_DAY": ("NSE", [P], [T + ONE]),
    "O'QUOTE": ("NSE", [P], [T + ONE]),
    "STALE": ("NSE", [OLD_P], [T]),
    "TWO_ROWS": ("NSE", [OLD_P, P], [date(2020, 1, 2)]),       # its old row waits for the bar, its new one doesn't
    "NO_BARS": ("NSE", [P], []),
    "UNDATED": ("NSE", [P], [None]),
    "NO_ENTRY": ("SGX", [P], [T + ONE]),
    "NO_ENTRY_NO_BARS": ("SGX", [P], []),
    "US_FILED": ("NYSE", [P], [T + ONE]),
    "US_OLD": ("NYSE", [P], LONG_AGO),
    "LATE": ("NSE", [P], [date(2026, 1, 1)]),
    "LATE_EVE": ("NSE", [P], [date(2025, 12, 31)]),
    "NEW_CO": ("NSE", [date(2025, 12, 31)], [date(2026, 2, 2)]),   # listed before its first row is public
}
# (symbol, period end): the day lr-3 reads the row, None for never
PUBLIC = {(s, p): (None if ex == "SGX" else FILED if ex == "NYSE" else p + timedelta(days=60))
          for s, (ex, ends, _) in LINES.items() for p in ends}
AVAIL = {**{k: d and ep(d) for k, d in PUBLIC.items()},
         ("ON_T", P): ep(T), ("NEXT_DAY", P): ep(T + ONE), ("O'QUOTE", P): ep(T + ONE), ("STALE", OLD_P): ep(T),
         ("TWO_ROWS", OLD_P): ep(date(2020, 1, 2)), ("NO_BARS", P): NEVER, ("UNDATED", P): NEVER,
         ("US_FILED", P): ep(T + ONE), ("LATE", P): ep(date(2026, 1, 1)), ("LATE_EVE", P): ep(date(2025, 12, 31))}
READ_ON_T = ["BEFORE_PUB", "OLD", "ON_T", "PART_DATED", "STALE", "SUSPENDED", "TWO_ROWS", "UNPRICED", "US_OLD"]
FRESH_ON_T = [s for s in READ_ON_T if s != "STALE"]            # a public day in the 400 days before T
COUNTS = {"rows": 20, "us_filing_dated": 2, "unread": {"SGX": 2}, "held_to_first_bar": 8, "no_bars": 2}
LATE_LINES = [{"symbol": "LATE", "first_bar": "2026-01-01"}]
BLOCK_KEYS = ["version", "rule", "us", "markets", "counts", "late_lines"]


def warehouse(lines=None):
    src = duckdb.connect()
    src.execute("CREATE TABLE stock_eod(symbol VARCHAR, dateEpoch UINTEGER, adjClose DOUBLE, close DOUBLE,"
                " volume DOUBLE)")
    src.execute("CREATE TABLE key_metrics(symbol VARCHAR, marketCap DOUBLE, dateEpoch UINTEGER, period VARCHAR)")
    src.execute("CREATE TABLE income_statement(symbol VARCHAR, period VARCHAR, date VARCHAR, dateEpoch UINTEGER,"
                " filingDate VARCHAR)")
    src.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR)")
    for s, (ex, ends, bars) in (LINES if lines is None else lines).items():
        src.execute("INSERT INTO profile VALUES (?, ?), (?, ?)", [s, ex, s, ex])   # a line on two profile rows
        for p in ends:
            src.execute("INSERT INTO key_metrics VALUES (?, 1e10, ?, 'FY')", [s, ep(p)])
            if ex == "NYSE":
                src.execute("INSERT INTO income_statement VALUES (?, 'FY', ?, ?, ?)",
                            [s, p.isoformat(), ep(p), FILED.isoformat()])
        for i, d in enumerate(bars):
            px, vol = (None, 0.0) if s == "UNPRICED" and not i else (10.0, 1e6)
            src.execute("INSERT INTO stock_eod VALUES (?, ?, ?, ?, ?)", [s, d and ep(d), px, px, vol])
    return src


class CutClient(tdc.FakeClient):
    """Its first-bar result arrives flagged as cut by the plan's row cap."""

    def query(self, sql, **kw):
        out = super().query(sql, **kw)
        self.last_query_cut = "stock_eod" in sql
        return out


def cached(client):
    """The two caches a topic's fetch fills, before a load."""
    con = duckdb.connect()
    for t in CACHES:
        du.query_parquet(client, f"SELECT symbol, marketCap, dateEpoch AS filing_epoch FROM key_metrics WHERE {LEG}",
                         con, t)
    return con


def load(m, con, client, cfg):
    rule = m.LagRule(cfg)
    rule.load(client, con, None, list(CACHES), LEG)
    return rule


def days(con, column, table="metrics_cache"):
    return {(s, du.utc_date(p)): e for s, p, e in
            con.execute(f"SELECT symbol, filing_epoch, {column} FROM {table}").fetchall()}


def differ(label, got, want):
    bad = {k: (got.get(k), want.get(k)) for k in got.keys() | want.keys() if got.get(k) != want.get(k)}
    return [f"{label}: (got, want) {dict(sorted(bad.items(), key=str))}"] if bad else []


def symbols(con, where, *params):
    return [s for s, in con.execute(f"SELECT DISTINCT symbol FROM metrics_cache WHERE {where} ORDER BY symbol",
                                    list(params)).fetchall()]


def row_failures(m):
    f, client = [], tdc.FakeClient(warehouse())
    con = cached(client)
    rule = load(m, con, client, m.LAG_RULES_V3_LISTED)
    for t in CACHES:
        f += differ(f"{t} avail_epoch", days(con, "avail_epoch", t), AVAIL)
        f += differ(f"{t} public_epoch", days(con, "public_epoch", t), {k: d and ep(d) for k, d in PUBLIC.items()})
    read = symbols(con, "avail_epoch <= ?", ep(T))
    fresh = symbols(con, "avail_epoch <= ? AND public_epoch > ?", ep(T), ep(T) - 400 * 86400)
    if (read, fresh) != (READ_ON_T, FRESH_ON_T):
        f.append(f"read on T: {read}, of them fresh: {fresh}")
    undated = symbols(con, m.undated_cap_sql("metrics_cache", "metrics_cache.symbol", ep(date(2027, 1, 1))))
    if undated != ["NO_ENTRY", "NO_ENTRY_NO_BARS"]:
        f.append(f"lines with a cap the rule can't date: {undated}")
    b = rule.block()
    if list(b) != BLOCK_KEYS or b["version"] != "lr-3-listed" or list(b["markets"]) != ["NSE", "NYSE"]:
        f.append(f"block {list(b)}, version {b['version']}, markets {list(b['markets'])}")
    if b.get("counts") != COUNTS or b.get("late_lines") != LATE_LINES:
        f.append(f"counts {b.get('counts')}, late lines {b.get('late_lines')}")
    left = [t for t, in con.execute("SELECT table_name FROM information_schema.tables").fetchall() if "first" in t]
    if left:
        f.append(f"the load left {left}")
    return f


def reload_failures(m):
    """A second load dates every row again from the bars it reads, and lr-2 over lr-3-listed drops the first bars."""
    f, src = [], warehouse()
    client = tdc.FakeClient(src)
    con = cached(client)
    load(m, con, client, m.LAG_RULES_V3_LISTED)
    src.execute("INSERT INTO stock_eod VALUES ('NEXT_DAY', ?, 10, 10, 1), ('NO_BARS', ?, 10, 10, 1)",
                [ep(date(2019, 1, 2))] * 2)
    src.execute("DELETE FROM stock_eod WHERE symbol = 'OLD'")
    rule = load(m, con, client, m.LAG_RULES_V3_LISTED)
    f += differ("second load", days(con, "avail_epoch"),
                {**AVAIL, ("NEXT_DAY", P): ep(PUB), ("NO_BARS", P): ep(PUB), ("OLD", P): NEVER})
    counts = {**COUNTS, "held_to_first_bar": 7}
    if rule.block()["counts"] != counts:
        f.append(f"second load's counts {rule.block()['counts']}, want {counts}")
    load(m, con, client, m.LAG_RULES_V2)
    want = {k: d and ep(d) for k, d in PUBLIC.items()}
    return f + differ("lr-2 over it", days(con, "avail_epoch"), want) + differ(
        "its public day", days(con, "public_epoch"), want)


def other_version_failures(m):
    """lr-1, lr-2 and lr-3 read no bars: every row on its public day, whatever its line's bars."""
    f = []
    nse = {s: v for s, v in LINES.items() if v[0] == "NSE"}
    for name, lines in (("LAG_RULES_V1", nse), ("LAG_RULES_V2", LINES), ("LAG_RULES_V3", LINES)):
        client = tdc.FakeClient(warehouse(lines))
        con, rule = cached(client), m.LagRule(getattr(m, name))
        rule.load(client, con, ["NSE"], list(CACHES), LEG)
        want = {k: d and ep(d) for k, d in PUBLIC.items() if k[0] in lines}
        for c in ("avail_epoch", "public_epoch"):
            f += differ(f"{name} {c}", days(con, c), want)
        if any("stock_eod" in q for q in client.sqls):
            f.append(f"{name} reads stock_eod")
        b = rule.block()
        if list(b) != BLOCK_KEYS[:-1] or {"held_to_first_bar", "no_bars"} & b["counts"].keys():
            f.append(f"{name}'s block carries a first-bar field: {list(b)}, {b['counts']}")
    return f


def refusal_failures(m):
    f = []
    empty = {s: (ex, ends, []) for s, (ex, ends, _) in LINES.items()}
    undated = {s: (ex, ends, [None]) for s, (ex, ends, _) in LINES.items()}
    for name, client in (("no bars, an empty result", tdc.FakeClient(warehouse(empty))),
                         ("no bars, no bytes", tdc.EmptyBytesClient(warehouse(empty))),
                         ("all bars undated", tdc.FakeClient(warehouse(undated))),
                         ("a cut result", CutClient(warehouse()))):
        con = cached(client)
        try:
            load(m, con, client, m.LAG_RULES_V3_LISTED)
            f.append(f"{name}: not refused")
        except RuntimeError:
            pass
        cols = {c for c, in con.execute("SELECT column_name FROM information_schema.columns"
                                        " WHERE table_name = 'metrics_cache'").fetchall()}
        if "avail_epoch" in cols:
            f.append(f"{name}: rows dated before the refusal")
        try:   # the next load on that connection, with a good client
            rule = load(m, con, tdc.FakeClient(warehouse()), m.LAG_RULES_V3_LISTED)
        except (RuntimeError, duckdb.Error) as e:
            f.append(f"the load after {name} fails: {str(e)[:80]}")
            continue
        f += differ(f"the load after {name}", days(con, "avail_epoch"), AVAIL)
        if rule.block()["counts"] != COUNTS:
            f.append(f"the load after {name}: counts {rule.block()['counts']}")
    return f


def failures(m):
    out = []
    for check in (row_failures, reload_failures, other_version_failures, refusal_failures):
        try:
            out += check(m)
        except Exception as e:   # reported as an error: main() requires a mutant to fail on a value
            out.append(f"error: {check.__name__}: {type(e).__name__}: {str(e)[:200]}")
    return out


LOAD = "self._first_bars(client, con, sym_filter_sql, verbose)"
DATE_ROWS = "keys = self._date_rows(client, con, exchanges, tables, sym_filter_sql, verbose)"
DATED = "FROM stock_eod WHERE ({sym_filter_sql}) AND dateEpoch IS NOT NULL"
HELD = "WHERE first_epoch > public_epoch"
MUTANTS = {
    "last bar": ("CAST(MIN(dateEpoch) AS BIGINT) AS first_epoch", "CAST(MAX(dateEpoch) AS BIGINT) AS first_epoch"),
    "priced bars only": (DATED, DATED + " AND close IS NOT NULL"),
    "traded bars only": (DATED, DATED + " AND volume > 0"),
    "undated bars admitted": (DATED, "FROM stock_eod WHERE ({sym_filter_sql})"),
    "no bar reads on the public day": ("{2 ** 63 - 1})) END", "public_epoch)) END"),
    "no bar gets NULL": ("CASE WHEN public_epoch IS NOT NULL THEN",
                         "CASE WHEN public_epoch IS NOT NULL AND symbol IN (SELECT symbol FROM _first_bars) THEN"),
    "unknown exchange reads on the first bar": ("CASE WHEN public_epoch IS NOT NULL THEN", "CASE WHEN TRUE THEN"),
    "first bar alone": ("GREATEST(public_epoch, COALESCE(", "GREATEST(0, COALESCE("),
    "public day follows availability": ("self._listed(con, tables, keys)",
                                        "self._listed(con, tables, keys)\n            for t in tables:\n"
                                        '                con.execute(f"UPDATE {t} SET public_epoch = avail_epoch")'),
    "lr-3 waits for a bar": ('"version": "lr-3",', '"version": "lr-3", "first_bar": True, "late_from": "2026-01-01",'),
    "empty result accepted": ('if not n:\n            raise RuntimeError("The first-bar query returned no dated bars.")',
                              'typed_if_empty(con, "_first_bars", n, "symbol VARCHAR, first_epoch BIGINT")'),
    "cut result accepted": ('if getattr(client, "last_query_cut", None):', 'if False:'),
    "bars read after dating": (LOAD + "\n            " + DATE_ROWS, DATE_ROWS + "\n            " + LOAD),
    "held includes missing": ("sum(held for _, _, held, _ in lines)", "sum(h + m for _, _, h, m in lines)"),
    "held includes unread": (HELD, "WHERE first_epoch > COALESCE(public_epoch, 0)"),
    "missing includes unread": ("count(public_epoch) FILTER", "count(*) FILTER"),
    "late from a day later": ('"late_from": "2026-01-01"', '"late_from": "2026-01-02"'),
    "late lines include earlier listings": ("if held and first >= since", "if first is not None and first >= since"),
}


def main():
    base = failures(du)
    if base:
        print("test_first_bar_rule: FAIL", *base, sep="\n  ")
        sys.exit(1)
    with open(DU_PATH) as fh:
        src = fh.read()
    bad = [] if MUTANTS else ["no mutants"]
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
    print(f"test_first_bar_rule: PASS ({len(LINES)} lines, {len(AVAIL)} rows, 4 refusals, {len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
