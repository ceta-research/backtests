#!/usr/bin/env python3
"""Offline check that graham-net-net screens on each company's LATEST FY filing (no network).

The screen must pick the latest filing readable on the rebalance date (avail_epoch, which a stand-in
for the lag rule sets 45 days after each period end here) first and only then require
NCAV > 0 and the size floor; a filing older than MAX_FILING_AGE_DAYS drops the company. Filtering
first let a company whose NCAV turned negative qualify on its last positive filing for years.
Every mutant of the topic's source must trip a check.

Usage:
    python scripts/test_gnn_latest_filing.py
"""
import os
import sys
import types
from datetime import date, datetime, timezone

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PATH = os.path.join(ROOT, "graham-net-net", "backtest.py")
with open(PATH) as fh:
    SRC = fh.read()
sys.path.insert(0, ROOT)
from campaign_fixture import graham_cache  # noqa: E402
from lag_fixture import readable_after  # noqa: E402

D = date(2020, 4, 1)


def ep(d):
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp())


def load(src):
    mod = types.ModuleType("gnn_latest")
    mod.__file__ = PATH
    exec(compile(src, PATH, "exec"), mod.__dict__)
    return mod


# symbol, [(filing date, grahamNetNet, marketCap)], price: every NCAV is 10, price 5 (ratio 0.5)
FILINGS = {
    "OK": [(date(2018, 12, 31), 10.0, 1e9), (date(2019, 12, 31), 10.0, 1e9)],   # latest positive: in
    "TURNED": [(date(2018, 12, 31), 10.0, 1e9), (date(2019, 12, 31), -3.0, 1e9)],  # latest negative: out
    "SHRANK": [(date(2018, 12, 31), 10.0, 1e9), (date(2019, 12, 31), 10.0, 1e5)],  # latest below floor: out
    "OLD": [(date(2018, 6, 30), 10.0, 1e9)],                                       # 641 days old: out
    "LAGGED": [(date(2019, 12, 31), 10.0, 1e9), (date(2020, 3, 1), -3.0, 1e9)],   # newest readable 15 Apr: in
    "BLANK": [(date(2018, 12, 31), 10.0, 1e9), (date(2019, 12, 31), None, 1e9)],   # latest has no NCAV: out
    "DUE": [(date(2019, 12, 31), -3.0, 1e9), (date(2020, 2, 16), 10.0, 1e9)],     # newest readable 1 Apr, the day: in
    "EDGE": [(date(2019, 12, 31), 10.0, 1e9), (date(2020, 2, 17), -3.0, 1e9)],    # newest readable 2 Apr: in
}
EXPECT = {"OK", "LAGGED", "DUE", "EDGE"}


def db():
    con = duckdb.connect()
    con.execute("CREATE TABLE metrics_cache(symbol VARCHAR, grahamNetNet DOUBLE, marketCap DOUBLE,"
                " currentRatio DOUBLE, reportedCurrency VARCHAR, filing_epoch BIGINT)")
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, volume DOUBLE)")
    con.execute("CREATE TABLE ccy_map(symbol VARCHAR, currency VARCHAR, is_adr BOOLEAN)")
    con.execute("CREATE TABLE fx_cache(ccy VARCHAR, fx_epoch BIGINT, per_usd DOUBLE)")
    con.execute("CREATE TABLE isin_map(symbol VARCHAR, isin VARCHAR, isActivelyTrading BOOLEAN, home_ccy BOOLEAN)")
    for s, rows in FILINGS.items():
        for d, g, m in rows:
            con.execute("INSERT INTO metrics_cache VALUES (?, ?, ?, 2.0, 'USD', ?)", [s, g, m, ep(d)])
        con.execute("INSERT INTO prices_cache VALUES (?, ?, 5.0, 1e6)", [s, ep(date(2020, 4, 2))])
        con.execute("INSERT INTO ccy_map VALUES (?, 'USD', FALSE)", [s])
    readable_after(con, ("metrics_cache",), 45)
    graham_cache(con, "grahamNetNet")
    return con


def fetch_filters_ncav(src):
    """True if the key_metrics fetch filters on grahamNetNet: the cache must hold negative and NULL filings too."""
    start = src.index('metrics_sql = f"""')
    sql = src[start:src.index('"""', start + len('metrics_sql = f"""'))]
    return "grahamNetNet" in sql[sql.index("WHERE"):]


def failures(src):
    if fetch_filters_ncav(src):
        return ["key_metrics fetch drops negative or NULL NCAV filings, so the latest-filing pick never sees them"]
    try:
        mod = load(src)
        got = {r[0] for r in mod.screen_stocks(db(), D, 1e6, offset_days=1)}
    except Exception as e:  # a mutant that breaks the module fails loudly
        return [f"error: {type(e).__name__}: {e}"]
    return [] if got == EXPECT else [f"book {sorted(got)} != {sorted(EXPECT)}"]


MUTANTS = {
    # the old bug: NCAV / size tests applied before picking the latest filing
    "NCAV test before latest": ("WHERE avail_epoch <= ? AND filing_epoch >= ?",
                                "WHERE avail_epoch <= ? AND filing_epoch >= ? AND grahamNetNet > 0"),
    "size test before latest": ("WHERE avail_epoch <= ? AND filing_epoch >= ?",
                                "WHERE avail_epoch <= ? AND filing_epoch >= ? AND marketCap > 1000000"),
    "no staleness bound": ("WHERE avail_epoch <= ? AND filing_epoch >= ?", "WHERE avail_epoch <= ? AND ? IS NOT NULL"),
    "FY rows cut on the period end": ("WHERE avail_epoch <= ? AND filing_epoch >= ?", "WHERE filing_epoch <= ? AND filing_epoch >= ?"),
    "no size floor": ("WHERE rn = 1 AND grahamNetNet > 0 AND marketCap > ?", "WHERE rn = 1 AND grahamNetNet > 0 AND ? IS NOT NULL"),
    "every FY read a day early": ("return sql, [target_epoch, earliest_epoch,",
                                  "return sql, [target_epoch + 86400, earliest_epoch,"),
    "every FY read a day late": ("return sql, [target_epoch, earliest_epoch,",
                                 "return sql, [target_epoch - 86400, earliest_epoch,"),
    # the old bug's other half: only positive-NCAV filings loaded into metrics_cache
    "positive-only fetch": ("        WHERE period = 'FY'\n          AND {sym_filter_sql}",
                            "        WHERE period = 'FY'\n          AND grahamNetNet > 0\n          AND {sym_filter_sql}"),
    # NULL-NCAV filings dropped, so an older filing stands in for a latest one with no NCAV
    "non-null fetch": ("        WHERE period = 'FY'\n          AND {sym_filter_sql}",
                       "        WHERE period = 'FY'\n          AND grahamNetNet IS NOT NULL\n          AND {sym_filter_sql}"),
}


def main():
    base = failures(SRC)
    if base:
        print("test_gnn_latest_filing: FAIL", base)
        sys.exit(1)
    survived = []
    for name, (old, new) in MUTANTS.items():
        if SRC.count(old) != 1:
            print(f"test_gnn_latest_filing: FAIL (mutant anchor not unique: {name})")
            sys.exit(1)
        if not failures(SRC.replace(old, new)):
            survived.append(name)
    if survived:
        print("test_gnn_latest_filing: FAIL (mutants survived:", survived, ")")
        sys.exit(1)
    print(f"test_gnn_latest_filing: PASS ({len(FILINGS)} companies, {len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
