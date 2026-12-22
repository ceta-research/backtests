#!/usr/bin/env python3
"""Offline check that the intraday SQL builders date a minute bar by its trading date (no network).

fmp.stock_prices_minute rows written before the true-UTC cutover hold the exchange's wall clock as if
it were UTC and have no trading_date; rows written after it hold true UTC plus trading_date and
exchange_tz. nse_arena's three strategies and gap-up-scalp/backtest.py must give the base code's
trades on legacy rows, on true-UTC rows, on a table holding both, and whatever the DuckDB session
TimeZone. A true-UTC day that straddles UTC midnight checks that the column, not the UTC date,
decides the day. Every mutant must trip a check, and every check must be tripped by a mutant.

Usage:
    python scripts/test_intraday_trading_date.py [repo root]
"""
import calendar
import os
import re
import subprocess
import sys
import types
from datetime import date, timedelta

import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, ROOT)
import nse_arena  # noqa: E402  (registers the package before a helper mutant is put in sys.modules)

BASE = "6418ffa7b6bc8f6f4af3f0a99f8f7eab65fda4ec"
HELPER = "nse_arena/minute_bars.py"
BUILDERS = {
    "gap-up-scalp/backtest.py": None,
    "nse_arena/gap_up_scalp.py": "GapUpScalp",
    "nse_arena/orb.py": "OpeningRangeBreakout",
    "nse_arena/vwap_reversion.py": "VWAPReversion",
}
DATES = {"start_date": "2024-01-01", "end_date": "2024-01-31"}
GAP_CFG = dict(gap_pct=0.03, min_volume=500_000, min_price=10, pullback_pct=0.02,
               entry_window=15, target_pct=0.02, stop_pct=0.02, max_hold_bars=60, **DATES)
OLD_CAST = "to_timestamp(m.dateEpoch)::DATE"
NSE_ONLY = "WHERE m.exchange = 'NSE'"
IST = 19800

PRIOR = date(2024, 1, 1)
DAYS = [date(2024, 1, d) for d in (2, 3, 4, 5, 8, 9)]
NO_BARS_DAY = date(2024, 1, 10)       # an EOD row and no minute bars
SYMBOLS = ["AAA.NS", "BBB.NS"]
OFF_NSE = "OFFNSE.NS"                 # minute bars on another exchange only
NO_EOD = "NOEOD.NS"                   # NSE minute bars and no EOD row
N_BARS = 60
# One path makes every builder trade once a day: a pullback at bar 2 (gap-up), a breakout of the
# 15-bar range at bar 16 (orb), a drop 2% under VWAP at bar 30 (vwap).
PATH = [210.0] + [205.0] * 14 + [212.0] * 14 + [200.0] + [205.0] * (N_BARS - 30)


def read(rel, ref=None):
    if ref is None:
        with open(os.path.join(ROOT, rel)) as fh:
            return fh.read()
    return subprocess.run(["git", "-C", ROOT, "show", f"{ref}:{rel}"], check=True,
                          capture_output=True, text=True).stdout


def module(name, rel, src):
    mod = types.ModuleType(name)
    mod.__file__ = os.path.join(ROOT, rel)
    exec(compile(src, mod.__file__, "exec"), mod.__dict__)
    return mod


def builders(texts, helper):
    """{path: sql builder} from source texts, with `helper` as nse_arena.minute_bars."""
    sys.modules.pop("nse_arena.minute_bars", None)
    if helper is not None:
        sys.modules["nse_arena.minute_bars"] = module("nse_arena.minute_bars", HELPER, helper)
    out = {}
    for rel, cls in BUILDERS.items():
        mod = module("tdchk_" + re.sub(r"\W", "_", rel), rel, texts[rel])
        if cls is None:
            out[rel] = lambda m=mod: m.build_sql(**GAP_CFG)
        else:
            strat = getattr(mod, cls)()
            cfg = dict(GAP_CFG) if cls == "GapUpScalp" else {**strat.default_config(), **DATES}
            out[rel] = lambda s=strat, c=cfg: s.build_sql(c)
    return out


def factor(day_i, sym_i):
    return 1.0 + 0.01 * day_i + 0.1 * sym_i


def legacy_epoch(day, bar):
    return calendar.timegm((day.year, day.month, day.day, 9, 15, 0)) + 60 * bar


def warehouse(era_of_day):
    """Rows for fmp.stock_eod and fmp.stock_prices_minute, and {stored epoch: legacy epoch}.

    era_of_day(i) is 'legacy' (wall clock as if UTC, no trading_date), 'utc' (true UTC), or a
    true-UTC day moved back across UTC midnight, keeping its trading_date: 'straddle' runs 23:45Z
    to 00:44Z (midnight at bar 16), 'straddle1' 23:59Z to 00:58Z (only the first bar before it).
    """
    eod, bars, canon = [], [], {}
    all_days = [PRIOR] + DAYS + [NO_BARS_DAY]
    for s_i, sym in enumerate(SYMBOLS + [OFF_NSE, NO_EOD]):
        for d_i, day in enumerate(all_days):
            open_ = 210.0 * factor(d_i, s_i)
            close = 210.0 * factor(d_i + 1, s_i) / 1.05   # next day opens 5% above it
            if sym != NO_EOD:
                eod.append((sym, day.isoformat(), open_, open_ * 1.05, open_ * 0.95, close,
                            6_000_000))
        for d_i, day in enumerate(DAYS, start=1):
            era = era_of_day(d_i - 1)
            shift = {"legacy": 0, "utc": -IST, "straddle": -IST - 4 * 3600,
                     "straddle1": -IST - (3 * 3600 + 46 * 60)}[era]
            f = factor(d_i, s_i)
            for b, px in enumerate(PATH):
                e = legacy_epoch(day, b) + shift
                canon[e] = legacy_epoch(day, b)
                o = 210.0 * f if b == 0 else px * f
                bars.append((sym, "BSE" if sym == OFF_NSE else "NSE", e, o, px * f + 0.5,
                             px * f - 0.5, px * f, 1000,
                             None if era == "legacy" else day.isoformat(),
                             None if era == "legacy" else "Asia/Kolkata"))
    return eod, bars, canon


def connect(data):
    eod, bars, canon = data
    con = duckdb.connect()
    con.execute("CREATE SCHEMA fmp")
    con.execute("CREATE TABLE fmp.stock_eod (symbol VARCHAR, date VARCHAR, open DOUBLE, "
                "high DOUBLE, low DOUBLE, close DOUBLE, volume BIGINT)")
    con.execute("CREATE TABLE fmp.stock_prices_minute (symbol VARCHAR, exchange VARCHAR, "
                "dateEpoch BIGINT, open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, "
                "volume BIGINT, trading_date VARCHAR, exchange_tz VARCHAR)")
    con.executemany("INSERT INTO fmp.stock_eod VALUES (?, ?, ?, ?, ?, ?, ?)", eod)
    if bars:
        con.executemany("INSERT INTO fmp.stock_prices_minute "
                        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", bars)
    return con, canon


def run(sql, data, tz="UTC"):
    con, canon = data
    con.execute(f"SET TimeZone = '{tz}'")
    cur = con.execute(sql)
    cols = [c[0] for c in cur.description]
    rows = []
    for r in cur.fetchall():
        rec = dict(zip(cols, r))
        rec["trade_date"] = str(rec["trade_date"])
        for k in ("exit_epoch", "entry_epoch"):
            if k in rec:
                rec[k] = canon.get(rec[k], ("not a bar", rec[k]))
        rows.append(tuple(sorted((k, round(v, 9) if isinstance(v, float) else v)
                                 for k, v in rec.items())))
    return sorted(rows, key=repr)


def by_day(rows, days):
    keep = {d.isoformat() for d in days}
    return [r for r in rows if dict(r)["trade_date"] in keep]


LEGACY = connect(warehouse(lambda i: "legacy"))
UTC = connect(warehouse(lambda i: "utc"))
STRADDLE = connect(warehouse(lambda i: "straddle"))
STRADDLE1 = connect(warehouse(lambda i: "straddle1"))
EMPTY = connect(warehouse(lambda i: "legacy")[:1] + ([], {}))
MIXED = connect(warehouse(lambda i: "legacy" if i < 3 else "utc"))
ZONES = ["Asia/Kolkata", "America/Los_Angeles", "Pacific/Honolulu", "Pacific/Kiritimati"]


def checks(texts, helper, want):
    """Names of the failed checks for these sources; want = base trades per builder on LEGACY."""
    failed = set()
    try:
        built = builders(texts, helper)
    except Exception as e:
        return {f"load: {e.__class__.__name__}: {e}"}
    for rel, build in built.items():
        try:
            sql = build()
            if run(sql, LEGACY) != want[rel]:
                failed.add("S1 legacy")
            if run(sql, UTC) != want[rel]:
                failed.add("S2 true utc")
            if run(sql, STRADDLE) != want[rel] or run(sql, STRADDLE1) != want[rel]:
                failed.add("S3 column decides the day")
            for tz in ZONES:
                if run(sql, LEGACY, tz) != want[rel] or run(sql, UTC, tz) != want[rel]:
                    failed.add("S4 session timezone")
            mixed = run(sql, MIXED)
            if mixed != sorted(by_day(want[rel], DAYS[:3]) + by_day(want[rel], DAYS[3:]), key=repr):
                failed.add("S5 both eras")
            syms = {dict(r)["symbol"] for r in mixed}
            dates = {dict(r)["trade_date"] for r in mixed}
            if (syms & {OFF_NSE, NO_EOD} or NO_BARS_DAY.isoformat() in dates
                    or run(sql, EMPTY) != []):
                failed.add("S6 no bars, no trade")
        except Exception as e:
            failed.add(f"error: {e.__class__.__name__}")
    return failed


def sub(src, pattern, repl, count, nth=None):
    """Replace every match of pattern, or only the nth; the anchor must match count times."""
    found = list(re.finditer(pattern, src))
    if len(found) != count:
        raise SystemExit(f"FAIL: mutant anchor {pattern!r} matched {len(found)} times, "
                         f"expected {count}")
    for m in reversed(found if nth is None else [found[nth]]):
        src = src[:m.start()] + m.expand(repl) + src[m.end():]
    return src


def helper_mutant(expr):
    return f'def trading_date_sql(alias="m"):\n    return f"{expr}"\n'


def mutants(texts, helper):
    """{name: (texts, helper)}: each must trip at least one check."""
    out = {
        "helper: trading_date only, no fallback":
            (texts, helper_mutant("{alias}.trading_date")),
        "helper: legacy reading only":
            (texts, helper_mutant("strftime(to_timestamp({alias}.dateEpoch) AT TIME ZONE 'UTC', "
                                  "'%Y-%m-%d')")),
        "helper: fallback read in the session zone":
            (texts, helper_mutant("COALESCE({alias}.trading_date, "
                                  "strftime(to_timestamp({alias}.dateEpoch), '%Y-%m-%d'))")),
        "helper: fallback cast to DATE in the session zone":
            (texts, helper_mutant("COALESCE({alias}.trading_date, "
                                  "to_timestamp({alias}.dateEpoch)::DATE::VARCHAR)")),
    }
    for rel in BUILDERS:
        src = texts[rel]
        variants = {
            "reverted to base": read(rel, BASE),
            "SELECT on the old cast": sub(src, r"\n(\s*)[^\n]*\S AS trade_date,(\s*\n\s*m\.dateEpoch)",
                                          rf"\n\1{OLD_CAST} AS trade_date,\2", 1),
            "JOIN on the old cast": sub(src, r"AND [^\n]+ = ([fg])\.trade_date",
                                        rf"AND {OLD_CAST} = \1.trade_date", 1),
            "exchange filter dropped": sub(src, NSE_ONLY, "WHERE TRUE", 1),
            "true-UTC rows dropped": sub(src, NSE_ONLY, NSE_ONLY + " AND m.trading_date IS NULL", 1),
            "legacy rows dropped once any row has a trading date":
                sub(src, NSE_ONLY, NSE_ONLY + " AND (m.trading_date IS NOT NULL OR NOT EXISTS "
                    "(SELECT 1 FROM fmp.stock_prices_minute z WHERE z.trading_date IS NOT NULL))", 1),
        }
        # gap-up's window has ROW_NUMBER and FIRST_VALUE; each partition reverts on its own
        n_windows = 2 if "gap" in rel else 1
        for i in range(n_windows):
            variants[f"PARTITION BY {i + 1} on the old cast"] = sub(
                src, r"PARTITION BY m\.symbol, [^\n]+", f"PARTITION BY m.symbol, {OLD_CAST}",
                n_windows, nth=i)
        if "gap" not in rel:
            # gap-up's final join to gap_up drops an unmatched bar anyway: no mutant there
            variants["minute join made LEFT"] = sub(src, r"INNER JOIN filtered_eod f",
                                                    "LEFT JOIN filtered_eod f", 1)
        for what, mutated in variants.items():
            out[f"{rel}: {what}"] = ({**texts, rel: mutated}, helper)
    return out


def main():
    base_texts = {rel: read(rel, BASE) for rel in BUILDERS}
    want = {rel: run(build(), LEGACY) for rel, build in builders(base_texts, None).items()}
    for rel, rows in want.items():
        if len(rows) != len(DAYS) * len(SYMBOLS):
            raise SystemExit(f"FAIL: base {rel} gives {len(rows)} trades on the fixture, "
                             f"expected {len(DAYS) * len(SYMBOLS)}")
    if not os.path.exists(os.path.join(ROOT, HELPER)):
        raise SystemExit(f"FAIL: {HELPER} is missing")
    texts = {rel: read(rel) for rel in BUILDERS}
    helper = read(HELPER)
    for rel, src in texts.items():
        if OLD_CAST in src:
            raise SystemExit(f"FAIL: {rel} still dates a bar with {OLD_CAST}")
    failed = checks(texts, helper, want)
    if failed:
        raise SystemExit(f"FAIL: {sorted(failed)}")
    tripped, survivors = set(), []
    muts = mutants(texts, helper)
    for name, (m_texts, m_helper) in muts.items():
        hit = checks(m_texts, m_helper, want)
        if not hit:
            survivors.append(name)
        tripped |= hit
    if survivors:
        raise SystemExit(f"FAIL: mutants not caught: {survivors}")
    named = {"S1 legacy", "S2 true utc", "S3 column decides the day", "S4 session timezone",
             "S5 both eras", "S6 no bars, no trade"}
    if named - tripped:
        raise SystemExit(f"FAIL: checks no mutant trips: {sorted(named - tripped)}")
    print(f"test_intraday_trading_date: PASS ({len(BUILDERS)} builders, {len(muts)} mutants caught)")


if __name__ == "__main__":
    main()
