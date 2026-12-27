#!/usr/bin/env python3
"""Offline check of rising-yield's screen (no network): the topic's real fetch and screen run against made-up
warehouses through test_data_checks' fake client, and every mutant of the topic's source must trip a check.

It covers:
- the current row: the latest FY row readable on the rebalance date under lag rule lr-1 (a US filing date, else
  105 days; LSE's 120), on ratios and metrics alike, at most MAX_FILING_AGE_DAYS old (540 in, 541 out), tested only
  after it is picked: a falling or zero latest row keeps the line out (AJRD ranked in 2024 on its FY1989 yield when
  the test ran first);
- fiscal keying: FY-1 and FY-2 each the latest row 300 to 430 days before the row after it, in its currency; a long
  transition year pairs, Cookpad's short year doesn't (on either hop), 299 and 431 days don't, a currency switch on
  either hop is recorded, NULL currencies pair; the prior_year_guard counts per hop;
- the rising test: three strictly rising yields, the oldest positive, a NULL or zero year breaking the run, and the
  current DPS above FY-1's; ROE, payout and the floor; one line per ISIN; the order by the two-year rise;
- the yield rule on all three rows: above the ceiling, cross-currency and unverifiable rows drop their line, each
  recorded with its row's period end and counted once per line; it reads the raw key_metrics cap, not check M's
  cap_used; reach b's same-currency band; reach c's hand list on its own leg only and on the listed row only, and
  hand_stale; the rule runs before the top-30 cut, so rank 31 refills;
- lr-1's longest lag stays under the hops' 300-day floor;
- the clip cut: a lookback_clip line's FY rows before its first own day leave, the five receipt listings' and a
  plain line start's stay;
- the listing guard (lg-1): data_utils' ListingGuard on a made-up pool (a later listing leaves, with an ipoDate
  carrying a time part too; a line whose history starts 2026-04-01, a relisted line, a priced one, one with no
  ipoDate, one with no bar, one listed on the date, a bar on the window's last day, a bar moved after the load and
  a line with two profile rows stay; the optional bound), and the topic's fetch and screen, where the next name takes
  the freed slot and the yield rule's record doesn't change; the relisted list as written; mutants of both;
- screen.py ranks the backtest's names on one date;
- the committed results: no hand_stale entry, and each leg's hand entries and sha equal the code's (checked on
  made-up files too).

Usage:
    python scripts/test_rising_yield_selection.py [repo root]
"""
import contextlib
import hashlib
import io
import json
import os
import re
import sys
import tempfile
import types
from datetime import date, datetime, timedelta, timezone

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PATH = os.path.join(ROOT, "rising-yield", "backtest.py")
with open(PATH) as fh:
    SRC = fh.read()
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import data_utils as du  # noqa: E402
from window_mutants import fy_source  # noqa: E402
import test_data_checks as tdc  # noqa: E402

D = date(2020, 7, 1)          # the production rebalance date
FLOOR = 5e8
CAP = 2e9                     # over FLOOR and over NYSE's 1B threshold, which screen.py reads
EX, LEG = "NYSE", "NYSE"


def ep(d):
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp())


def load(src):
    mod = types.ModuleType("rising_yield_selection")
    mod.__file__ = PATH
    exec(compile(src, PATH, "exec"), mod.__dict__)
    mod.print = lambda *a, **k: None
    mod.remove_price_oscillations = lambda *a, **k: None
    return mod


def ends(last, n, step=365):
    """n period ends, the last on `last`, `step` days apart, oldest first."""
    return [last - timedelta(days=step * (n - 1 - i)) for i in range(n)]


def co(yields, last=date(2019, 12, 31), dps=None, payout=0.5, ccy="USD", periods=None, km=None, paid=None,
       filed=(), isin=None, ipo=None, bar_days=None):
    """A company: FY ratios rows (period end, yield, DPS, payout, reportedCurrency), oldest first; key_metrics rows
    (period end, ROE, cap), by default one per period end at ROE 20% and CAP; cash-flow rows {period end: (paid,
    currency)}, by default paid = yield x cap in the row's currency; US filing dates [(period end, 'YYYY-MM-DD')];
    its profile ipoDate (a string as the API gives it); its bar days (None: the day after each fetched date)."""
    periods = periods or ends(last, len(yields))
    dps = dps or [1.0 + 0.1 * i for i in range(len(yields))]
    payout = payout if isinstance(payout, list) else [payout] * len(yields)
    ccys = ccy if isinstance(ccy, list) else [ccy] * len(yields)
    rows = list(zip(periods, yields, dps, payout, ccys))
    km = km if km is not None else [(p, 0.20, CAP) for p in periods]
    cfs = {p: (-(y or 0) * CAP, c) for p, y, _, _, c in rows if y}
    cfs.update(paid or {})
    return {"rows": rows, "km": km, "cf": cfs, "filed": list(filed), "isin": isin, "ipo": ipo, "bar_days": bar_days}


RISING = (0.01, 0.02, 0.03, 0.04)
F17, F18, F19 = date(2017, 12, 31), date(2018, 12, 31), date(2019, 12, 31)
C300, C430 = F19 - timedelta(days=300), F19 - timedelta(days=430)
M_ENDS = [date(y, 3, 31) for y in range(2017, 2021)]
MAIN = {
    "OK": co(RISING),
    "OKB": co(RISING, isin="US00000000OK"),                      # OK's second line: collapses into it
    "FLAT": co((0.01, 0.02, 0.02, 0.04)),                          # FY-1 equals FY-2
    "ZERO_YEAR": co((0.02, 0.0, 0.03, 0.04)),                      # FY-2 pays nothing
    "NULL_YEAR": co((0.01, 0.02, None, 0.04)),                     # FY-1 has no yield
    "MISSING_YEAR": co((0.01, 0.03, 0.04), periods=[date(2016, 12, 31), F18, F19]),   # no FY17 row
    "DPS_TURNED": co((0.02, 0.03, 0.042, 0.07), dps=[1.0, 1.1, 1.2, 1.1]),
    "PAYOUT_TURNED": co(RISING, payout=[0.5, 0.5, 0.5, 0.9]),
    "ROE_TURNED": co(RISING, km=[(F18, 0.2, CAP), (F19, -0.05, CAP)]),
    "SHRANK": co(RISING, km=[(F18, 0.2, CAP), (F19, 0.2, 1e5)]),
    # January year ends, so the row before the latest is still inside the 540 days: the AJRD shape (rising, then the
    # latest row falls) and a cut to zero, the latest row and not one to skip
    "STALE": co((0.02, 0.03, 0.06, 0.01), last=date(2020, 1, 31)),
    "CUT": co((0.02, 0.03, 0.055, 0.0), last=date(2020, 1, 31)),
    "OLD_R": co((0.02, 0.03, 0.046), last=D - timedelta(days=541), km=[(F19, 0.2, CAP)]),   # metrics recent
    "EDGE_AGE": co((0.02, 0.03, 0.045), last=D - timedelta(days=540)),
    "OLD_M": co(RISING, km=[(F17, 0.2, CAP)]),
    "LONG": co((0.02, 0.03, 0.05), periods=[F17, F18, date(2020, 2, 29)]),            # a 425-day transition year
    "SHORT1": co((0.02, 0.03, 0.05), periods=[F17, F18, date(2019, 8, 31)]),          # Cookpad: FY-1 243 days back
    "SHORT2": co((0.02, 0.03, 0.05), periods=[F17, date(2018, 8, 31), date(2019, 8, 31)]),   # FY-2 243 days back
    "E300": co((0.02, 0.03, 0.05), periods=[C300 - timedelta(days=365), C300, F19]),
    "E299": co((0.02, 0.03, 0.05), periods=[C300 - timedelta(days=364), C300 + timedelta(days=1), F19]),
    "E430": co((0.02, 0.03, 0.05), periods=[C430 - timedelta(days=365), C430, F19]),
    "E431": co((0.02, 0.03, 0.05), periods=[C430 - timedelta(days=366), C430 - timedelta(days=1), F19]),
    "CCY1": co(RISING, ccy=["USD", "USD", "CAD", "USD"]),          # FY-1 reported in another currency
    "CCY2": co(RISING, ccy=["USD", "CAD", "USD", "USD"]),          # FY-2 reported in another currency
    "NULLCCY": co(RISING, ccy=None),
    "CEIL": co((0.05, 0.10, 0.20, 0.30)),                          # the current row above 25%
    "XCUR1": co(RISING, paid={F18: (-0.09 * CAP, "CAD")}),         # FY-1 in CAD, its yield a third of paid / cap
    "UNVER2": co(RISING, paid={F17: (0.0, "CAD")}),                # FY-2 in CAD with nothing paid
    "TWO": co((0.05, 0.10, 0.20, 0.30), paid={F18: (-0.6 * CAP, "CAD")}),   # current above 25%, FY-1 cross-currency
    "SAME_B": co(RISING, paid={F19: (-0.04 * CAP / 3, "USD")}),    # same currency, vendor three times paid / cap
    "NOPAID_B": {**co(RISING), "cf": {}},
    "HAND": co(RISING),
    "HAND_OTHER": co(RISING),
    "HAND_OLD": co((0.005, 0.01, 0.02, 0.03, 0.04)),              # listed on its 2016 row, which D doesn't read
    # FY19 in CAD, its yield equal to paid over the raw cap; check M halves its cap, and the rule reads the raw one
    "RAWCAP": co(RISING, paid={F19: (-0.04 * CAP, "CAD")}),
    # lr-1: the year to 2020-03-31 filed the day after D (ratios and metrics alike), so the year before is current
    "FILED_LATE": co((0.02, 0.03, 0.05, 0.01), periods=M_ENDS, km=[(M_ENDS[2], 0.2, CAP), (M_ENDS[3], -0.05, CAP)],
                     filed=[(p, f"{p.year}-06-01") for p in M_ENDS[:3]] + [(M_ENDS[3], "2020-07-02")]),
    # lr-1: no filing date, so 105 days: the year to 2020-03-31 is read from 2020-07-14
    "NODATE": co((0.02, 0.03, 0.05, 0.01), last=date(2020, 3, 31)),
}
HAND_ENTRY = ("HAND", F18.isoformat(), LEG, "scale", 0.03, CAP, "made up")
HAND_OTHER_ENTRY = ("HAND_OTHER", F18.isoformat(), "LSE", "scale", 0.03, CAP, "made up")
HAND_OLD_ENTRY = ("HAND_OLD", "2016-12-31", LEG, "class_cap", 0.01, CAP, "made up")
STALE_ENTRIES = (("OK", F18.isoformat(), LEG, "scale", 0.0303, CAP, "1% off"),
                 ("OK", "2010-12-31", LEG, "class_cap", 0.03, CAP, "row gone"),
                 ("NULLCCY", F18.isoformat(), LEG, "scale", 0.03002, CAP, "within 0.5%"),
                 ("OKB", F18.isoformat(), LEG, "scale", 0.03, CAP * 1.01, "raw cap 1% off"))
# keys: the current yield minus FY-2's, in the SQL's floating point
IN_C = {"OK": (0.04, 0.02), "EDGE_AGE": (0.045, 0.02), "LONG": (0.05, 0.02), "E300": (0.05, 0.02),
        "E430": (0.05, 0.02), "NULLCCY": (0.04, 0.02), "SAME_B": (0.04, 0.02), "NOPAID_B": (0.04, 0.02),
        "HAND_OTHER": (0.04, 0.02), "FILED_LATE": (0.05, 0.02), "NODATE": (0.05, 0.02), "HAND_OLD": (0.04, 0.02),
        "RAWCAP": (0.04, 0.02)}
IN_A = {**IN_C, "HAND": (0.04, 0.02)}                     # the hand list reads on reach c only
IN_B = {k: v for k, v in IN_A.items() if k != "SAME_B"}


def book(keys):
    return sorted(keys, key=lambda s: (-(keys[s][0] - keys[s][1]), s))


PRIOR_EXPECT = {"currency_switch_fy1": 1, "no_prior_in_window_fy1": 3, "currency_switch_fy2": 1,
                "no_prior_in_window_fy2": 2}
YIELD_EXPECT_C = {"above_ceiling": 2, "cross_currency": 1, "unverifiable": 1, "same_currency": 0, "scale": 1,
                  "class_cap": 0, "currency": 0, "paid_basis": 0, "predecessor": 0}
DROPS_C = [("CEIL", "above_ceiling", F19), ("HAND", "scale", F18), ("TWO", "cross_currency", F18),
           ("TWO", "above_ceiling", F19), ("UNVER2", "unverifiable", F17), ("XCUR1", "cross_currency", F18)]
# 30 refills under a line the rule drops: the 30th refill is rank 31 on the screen
REFILL = {"BAD": co((0.05, 0.10, 0.20, 0.30)),
          **{f"FILL{i:02d}": co((0.01, 0.02, 0.03, 0.04 + 0.001 * (40 - i))) for i in range(1, 32)}}
# LSE: 120 days, so the year to 2020-03-31 is read from 2020-07-29
LSE = {"MAR": co((0.02, 0.03, 0.05, 0.01), last=date(2020, 3, 31), ccy="GBP"),
       **{f"L{i}": co(RISING, ccy="GBP") for i in range(9)}}
CLIP_T = date(2025, 7, 1)


RECEIPTS = ("AU", "JHX", "TTE", "AZN", "TEVA")   # the receipt direct listings whose earlier FY rows stay


def clip_lines():
    """{line: first own day} for a cut lookback_clip line, a plain line start and the five receipt listings, all from
    ur-6's lists."""
    cfg = du.UNIVERSE_RULES_V6
    starts = {s: d for s, d, _ in cfg["line_starts"]}
    cut = next(s for s in cfg["lookback_clip"] if "." not in s and s not in RECEIPTS)
    plain = next(s for s in starts if "." not in s and s not in cfg["lookback_clip"])
    return {s: date.fromisoformat(starts[s]) for s in (cut, plain, *RECEIPTS)}


CLIPS = clip_lines()
CLIP = {s: co((0.01, 0.02, 0.03, 0.04, 0.05, 0.06), last=date(2024, 12, 31)) for s in CLIPS}


def values(rows):
    lit = lambda v: "NULL" if v is None else (f"'{v}'" if isinstance(v, (str, date)) else repr(v))
    return ", ".join("(" + ", ".join(lit(v) for v in r) + ")" for r in rows)


PROFILE = ("isin VARCHAR, isActivelyTrading BOOLEAN, currency VARCHAR, cik VARCHAR, companyName VARCHAR, "
           "isFund BOOLEAN, isEtf BOOLEAN, isAdr BOOLEAN, industry VARCHAR, ipoDate VARCHAR")


def seed(uni, ex, dates):
    """The made-up warehouse on leg `ex`: profile, financial_ratios, key_metrics, cash_flow_statement,
    income_statement (US filing dates) and a bar the day after each date."""
    src = duckdb.connect()
    src.execute(f"CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR, {PROFILE})")
    src.execute("CREATE TABLE financial_ratios(symbol VARCHAR, period VARCHAR, date DATE, dateEpoch BIGINT, "
                "dividendYield DOUBLE, dividendPerShare DOUBLE, dividendPayoutRatio DOUBLE, reportedCurrency VARCHAR)")
    src.execute("CREATE TABLE key_metrics(symbol VARCHAR, period VARCHAR, dateEpoch BIGINT, returnOnEquity DOUBLE, "
                "marketCap DOUBLE)")
    src.execute("CREATE TABLE cash_flow_statement(symbol VARCHAR, period VARCHAR, dateEpoch BIGINT, "
                "commonDividendsPaid DOUBLE, netDividendsPaid DOUBLE, reportedCurrency VARCHAR)")
    src.execute("CREATE TABLE income_statement(symbol VARCHAR, period VARCHAR, date VARCHAR, dateEpoch BIGINT, "
                "filingDate VARCHAR)")
    src.execute("CREATE TABLE stock_eod(symbol VARCHAR, date DATE, dateEpoch BIGINT, adjClose DOUBLE, close DOUBLE, "
                "volume DOUBLE)")
    ccy = du.leg_quote_currency([ex])
    src.execute("INSERT INTO profile VALUES " + values(
        (s, ex, x["isin"] or f"US{s:0>10}"[:12], True, ccy, None, s, False, False, False, None, x.get("ipo"))
        for s, x in uni.items()))
    src.execute("INSERT INTO financial_ratios VALUES " + values(
        (s, "FY", p, ep(p), y, d, po, c) for s, x in uni.items() for p, y, d, po, c in x["rows"]))
    src.execute("INSERT INTO key_metrics VALUES " + values(
        (s, "FY", ep(p), roe, cap) for s, x in uni.items() for p, roe, cap in x["km"]))
    cfs = [(s, "FY", ep(p), paid, None, c) for s, x in uni.items() for p, (paid, c) in x["cf"].items()]
    if cfs:
        src.execute("INSERT INTO cash_flow_statement VALUES " + values(cfs))
    filed = [(s, "FY", p.isoformat(), ep(p), f) for s, x in uni.items() for p, f in x["filed"]]
    if filed:
        src.execute("INSERT INTO income_statement VALUES " + values(filed))
    days = {s: (x.get("bar_days") if x.get("bar_days") is not None else [d + timedelta(days=1) for d in dates])
            for s, x in uni.items()}
    bars = [(s, b, ep(b), 5.0, 5.0, 1e6) for s in uni for b in days[s]]
    if bars:
        src.execute("INSERT INTO stock_eod VALUES " + values(bars))
    src.execute("CREATE TABLE splits_calendar(symbol VARCHAR, date DATE, dateEpoch BIGINT, numerator DOUBLE, "
                "denominator DOUBLE)")
    return src


SCREEN_PATH = os.path.join(ROOT, "rising-yield", "screen.py")


def screen_book(src, bars_on=D):
    """screen.py's picks on D on the MAIN warehouse whose one bar a line is the day after bars_on: it imports the
    backtest built from src, check M's server query standing in as an empty cap_check, so the cap is the raw one.
    The client returns no bytes for an empty result, as the API does, so a day with no bar yet reads none."""
    mod = load(src)

    def load_cap_check(client, con, sym_filter_sql, mktcap_min, cfg, verbose=False, require_roe=True):
        con.execute(du.CAP_INPUTS_DDL)
        con.execute(du.CAP_CHECK_DDL)
        return {}

    mod.load_cap_check = load_cap_check
    saved = sys.modules.get("backtest")
    sys.modules["backtest"] = mod
    try:
        scr = types.ModuleType("ry_screen")
        scr.__file__ = SCREEN_PATH
        exec(compile(open(SCREEN_PATH).read(), SCREEN_PATH, "exec"), scr.__dict__)
        with contextlib.redirect_stdout(io.StringIO()):
            return [s for s, _, _ in scr.screen(tdc.EmptyBytesClient(seed(MAIN, EX, [bars_on])), [EX], D)]
    finally:
        if saved is None:
            sys.modules.pop("backtest", None)
        else:
            sys.modules["backtest"] = saved


def fetch(mod, uni, ex, dates):
    with contextlib.redirect_stdout(io.StringIO()):
        return mod.fetch_data_via_api(tdc.FakeClient(seed(uni, ex, dates)), [ex], dates)


def screen(mod, con, d, **kw):
    return [s for s, _, _ in mod.screen_stocks(con, d, FLOOR, offset_days=1, **kw)]


def early_rows(con, table):
    """{line: its rows in `table` ending before its first own day}, for the clip fixture's lines."""
    whens = " ".join(f"WHEN '{s}' THEN {ep(d)}" for s, d in CLIPS.items())
    return dict(con.execute(f"SELECT symbol, COUNT(*) FROM {table} WHERE filing_epoch < CASE symbol {whens} END "
                            "GROUP BY symbol").fetchall())


def committed_check_failures(src):
    """committed_failures on made-up leg files, each with its own leg's hand entries: it passes one whose entries
    and sha are the code's, and refuses one that records a hand_stale entry and one whose sha differs."""
    mod = load(src)

    def good(leg):
        code = mod.YieldGuard(leg).block()
        return {"reach": "c", "hand": code["hand"], "hand_sha256": code["hand_sha256"], "hand_stale": []}
    us = good("NYSE_NASDAQ_AMEX")
    if not us["hand"]:
        return ["committed check fixture: the US leg has no hand entries to pass"]
    files = {"returns_NYSE_NASDAQ_AMEX.json": us, "returns_SET.json": {**good("SET"), "hand_sha256": "0" * 64},
             "returns_LSE.json": {**good("LSE"), "hand_stale": [{"symbol": "X", "fy": "2020-12-31"}]}}
    with tempfile.TemporaryDirectory() as tmp:
        for name, block in files.items():
            with open(os.path.join(tmp, name), "w") as fh:
                json.dump({"yield_guard": block}, fh)
        got = sorted(x.split(":")[0] for x in committed_failures(src, tmp))
    return [] if got == ["returns_LSE.json", "returns_SET.json"] else [f"committed check refused {got}"]


D2 = date(2021, 7, 1)
RELISTED = (("RELIST", "OLDR", "2001-01-01 to 2019-12-31", "made up"),)
# (symbol, profile ipoDate rows, bar days) for the guard's unit check on D: the entry window is D+1 to D+11
GUARD_LINES = (
    ("LATER", ["2021-01-15"], [D2 + timedelta(days=1)]),               # listed later: leaves
    ("TIMEPART", ["2020-12-01 00:00:00"], [D2 + timedelta(days=1)]),   # the same, ipoDate with a time part
    ("GAP", ["1999-03-01"], [date(2026, 4, 1)]),                        # price history from 2026-04-01: stays
    ("RELIST", ["2021-01-15"], [D2 + timedelta(days=1)]),              # on the relisted list: stays
    ("PRICED", ["2020-12-01"], [D + timedelta(days=1)]),               # a bar in the window: stays
    ("NOIPO", [None, ""], [D2 + timedelta(days=1)]),                   # no readable ipoDate: stays
    ("NOBARS", ["2021-01-15"], []),                                    # no bar at all (ICA.ST): stays
    ("IPO_T", [D.isoformat()], [D2 + timedelta(days=1)]),              # listed on the date itself: stays
    ("EDGE", ["2020-12-01"], [D + timedelta(days=11)]),                # a bar on the window's last day: stays
    ("MOVED", ["2020-12-01"], [D + timedelta(days=1), D2 + timedelta(days=1)]),   # window bar moved after the load
    ("DROPPED", ["2020-12-01"], [D + timedelta(days=1), D2 + timedelta(days=1)]),   # in prices_dropped at the load
    ("UNDER", ["2020-12-01"], [D + timedelta(days=1), D2 + timedelta(days=1)]),   # window bar under the price floor
    ("DUP", ["1990-01-01", "2021-01-15"], [D2 + timedelta(days=1)]),   # two profile rows: the earliest decides
    ("FAR", ["2027-07-02"], [D2 + timedelta(days=1)]),                 # seven years on: leaves unless bounded
    ("NEAR6", [(D + timedelta(days=2191)).isoformat()], [D2 + timedelta(days=1)]),   # a day under six years
)
GUARD_OUT = ["FAR", "LATER", "NEAR6", "TIMEPART"]
GUARD_OUT_6Y = ["LATER", "NEAR6", "TIMEPART"]


def listing_unit_failures(dm):
    """data_utils dm's ListingGuard on a made-up pool on D: the lines GUARD_LINES says leave, leave, each recorded
    with its ipoDate and first bar; RELIST is kept and recorded; a window bar counts when check T moved it to
    prices_dropped before the load or deleted it after, and when it is under the price floor; max_years=6 keeps FAR
    and leaves NEAR6; _ipo_date reads dates, datetimes, strings with a time part, and nothing else."""
    f = []
    con = duckdb.connect()
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE, "
                "volume DOUBLE)")
    con.executemany("INSERT INTO prices_cache VALUES (?, ?, 5.0, 5.0, 1e6)",
                    [(s, ep(b)) for s, _, bars in GUARD_LINES for b in bars])
    con.execute("UPDATE prices_cache SET adjClose = 0.5, close = 0.5 WHERE symbol = 'UNDER' AND trade_epoch = ?",
                [ep(D + timedelta(days=1))])
    con.execute("CREATE TABLE prices_dropped(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE, "
                "volume DOUBLE, reason VARCHAR, window_start BIGINT)")
    con.execute("INSERT INTO prices_dropped SELECT *, 'stale_repeat', trade_epoch FROM prices_cache "
                "WHERE symbol = 'DROPPED' AND trade_epoch = ?", [ep(D + timedelta(days=1))])
    con.execute("DELETE FROM prices_cache WHERE symbol = 'DROPPED' AND trade_epoch = ?", [ep(D + timedelta(days=1))])
    con.execute("CREATE TABLE cand AS SELECT unnest(?::VARCHAR[]) AS symbol", [[s for s, _, _ in GUARD_LINES]])
    rows = [{"symbol": s, "ipoDate": i} for s, ipos, _ in GUARD_LINES for i in ipos]
    pool, params = "SELECT symbol FROM cand WHERE ? IS NOT NULL", [1]

    def left(guard):
        guard.load(con, rows)
        con.execute("DELETE FROM prices_cache WHERE symbol = 'MOVED' AND trade_epoch = ?",   # check T, after the load
                    [ep(D + timedelta(days=1))])
        kept = {s for s, in con.execute(guard.pool_sql(con, pool, params, D, 1), params).fetchall()}
        con.execute("INSERT INTO prices_cache VALUES ('MOVED', ?, 5.0, 5.0, 1e6)", [ep(D + timedelta(days=1))])
        return sorted({s for s, _, _ in GUARD_LINES} - kept), guard.block()

    out, blk = left(dm.ListingGuard(relisted=RELISTED))
    if out != GUARD_OUT:
        f.append(f"listing guard: {out} left the pool, want {GUARD_OUT}")
    rec = blk["by_period"][0] if blk["by_period"] else {}
    if [(r["symbol"], r["ipo_date"], r["first_bar"]) for r in rec.get("dropped", [])] != \
            [("FAR", "2027-07-02", "2021-07-02"), ("LATER", "2021-01-15", "2021-07-02"),
             ("NEAR6", (D + timedelta(days=2191)).isoformat(), "2021-07-02"), ("TIMEPART", "2020-12-01", "2021-07-02")]:
        f.append(f"listing guard records {rec.get('dropped')}")
    if rec.get("kept_relisted") != ["RELIST"] or blk["kept_relisted"] != 1 or blk["dropped"] != len(GUARD_OUT) or \
            blk["relisted"] != [dict(zip(("symbol", "predecessor", "listed", "source"), RELISTED[0]))] or \
            (blk["version"], blk["max_years"], blk["window_days"]) != ("lg-1", None, 10):
        f.append(f"listing guard block {blk}")
    out6, _ = left(dm.ListingGuard(relisted=RELISTED, max_years=6))
    if out6 != GUARD_OUT_6Y:
        f.append(f"listing guard, six-year bound: {out6} left, want {GUARD_OUT_6Y}")
    reads = [dm._ipo_date(v) for v in (date(2020, 1, 2), datetime(2020, 1, 2, 9, 30), "2020-01-02",
                                       "2020-01-02 09:30:00", "", None, "n/a")]
    if reads != [date(2020, 1, 2)] * 4 + [None] * 3:
        f.append(f"_ipo_date reads {reads}")
    return f


def relisted_list_failures(rows):
    """The relisted list as written: four fields, a symbol once, a predecessor and span given, and a public source
    (a link, no issue number)."""
    f = []
    syms = [r[0] for r in rows]
    if len(set(syms)) != len(syms):
        f.append("a relisted line is listed twice")
    for r in rows:
        if len(r) != 4 or not all(isinstance(v, str) and v for v in r) or "http" not in r[3] or \
                re.search(r"#\d|tracker", r[3]):
            f.append(f"malformed relisted entry {r[:1]}")
    return f


# The screen's listing check on D, a five-line book: three lines rank above the rest (a larger two-year rise), and the
# next names hold the freed slots; LATER2's row is above the yield ceiling, a drop the yield rule still records.
LISTING_UNI = {
    "LATER": co((0.01, 0.02, 0.03, 0.06), ipo="2021-01-15", bar_days=[D2 + timedelta(days=1)]),
    "LATER2": co((0.05, 0.10, 0.20, 0.30), ipo="2021-01-15", bar_days=[D2 + timedelta(days=1)]),
    "GAP": co((0.01, 0.02, 0.03, 0.06), ipo="1999-03-01", bar_days=[D2 + timedelta(days=1)]),
    "RELIST": co((0.01, 0.02, 0.03, 0.06), ipo="2021-01-15", bar_days=[D2 + timedelta(days=1)]),
    "PRICED": co((0.01, 0.02, 0.03, 0.06), ipo="2020-12-01"),
    **{f"FILL{i}": co(RISING) for i in range(1, 4)},
}


def listing_screen_failures(src):
    """The topic's fetch and screen with a ListingGuard on LISTING_UNI (bars on D and D2): LATER leaves the five-line
    book, FILL1 and FILL2 hold the slots, GAP and RELIST stay; the yield rule still records LATER2's drop, and a
    screen without the guard books LATER."""
    mod = load(src)
    mod.MAX_STOCKS = 5
    listing = du.ListingGuard(relisted=RELISTED)
    with contextlib.redirect_stdout(io.StringIO()):
        con = mod.fetch_data_via_api(tdc.FakeClient(seed(LISTING_UNI, EX, [D, D2])), [EX], [D, D2], listing=listing)
    yields = mod.YieldGuard(LEG)
    got = screen(mod, con, D, yields=yields, listing=listing)
    bare = screen(mod, con, D)
    f = []
    if got != ["GAP", "PRICED", "RELIST", "FILL1", "FILL2"]:
        f.append(f"listing screen book {got}")
    if "LATER" not in bare:
        f.append(f"the screen without the guard {bare}")
    if [d["symbol"] for d in yields.block()["drops"]] != ["LATER2"]:
        f.append(f"the yield rule's drops with the guard {yields.block()['drops']}")
    rec = listing.block()["by_period"]
    if [(r["rebalance_date"], [x["symbol"] for x in r["dropped"]], r["kept_relisted"]) for r in rec] != \
            [(D.isoformat(), ["LATER"], ["RELIST"])]:
        f.append(f"listing screen record {rec}")
    return f


def lag_pin_failures(mod):
    """lr-1's longest lag (a US filing date's window, a market's days, an era's) stays under the hops' 300-day floor,
    so FY-1 and FY-2 are readable whenever the current row is."""
    cfg = mod.LAG_RULES
    markets = cfg["markets"].values()
    longest = max([cfg["us"]["window_days"], cfg["us"]["no_date_days"]] + [m["days"] for m in markets]
                  + [e["days"] for m in markets for e in m.get("eras", ())])
    return [] if longest < mod.PRIOR_FY_MIN_DAYS else [f"lr-1's longest lag {longest} days reaches the hop floor"]


def failures(src):
    out = []
    try:
        mod = load(src)
        out += hand_list_failures(mod) + listing_screen_failures(src)
        con = fetch(mod, MAIN, EX, [D])
        con.execute("INSERT INTO cap_check (symbol, filing_epoch, rule, cap_div) VALUES ('RAWCAP', ?, 'checked', 2.0)",
                    [ep(F19)])
        guard = mod.TrajectoryGuard()
        yc = mod.YieldGuard(LEG, reach="c", hand=(HAND_ENTRY, HAND_OLD_ENTRY, HAND_OTHER_ENTRY))
        got_c = screen(mod, con, D, guard=guard, yields=yc)
        got_b = screen(mod, con, D, yields=mod.YieldGuard(LEG, reach="b", hand=(HAND_ENTRY,)))
        got_a = screen(mod, con, D, yields=mod.YieldGuard(LEG, reach="a", hand=(HAND_ENTRY,)))
        stale = mod.YieldGuard(LEG, hand=STALE_ENTRIES)
        stale.check_hand(con)
        unpaid = con.execute("SELECT COUNT(*) FROM ratios_cache WHERE dividendYield IS NULL OR dividendYield <= 0"
                             ).fetchone()[0]
        con.close()
        refill = fetch(mod, REFILL, EX, [D])
        got_refill = screen(mod, refill, D)
        refill.close()
        lse = fetch(mod, LSE, "LSE", [D])
        got_lse = screen(mod, lse, D)
        lse.close()
        clip = fetch(mod, CLIP, EX, [CLIP_T])
        early, early_m = early_rows(clip, "ratios_cache"), early_rows(clip, "metrics_cache")
        clip.close()
        got_screen = screen_book(src)
        got_screen_early = screen_book(src, bars_on=D - timedelta(days=8))   # the day's bar not in yet
        out += committed_check_failures(src) + lag_pin_failures(mod)
    except Exception as e:  # a mutant that breaks the module fails loudly
        return [f"error: {type(e).__name__}: {e}"]
    for name, got, want in (("reach c", got_c, book(IN_C)), ("reach b", got_b, book(IN_B)),
                            ("reach a", got_a, book(IN_A)),
                            ("screen.py, reach c with no hand entry", got_screen, book(IN_A)),
                            ("screen.py before the day's bar", got_screen_early, book(IN_A))):
        if got != want:
            out.append(f"{name} book {got} != {want}")
    g = guard.block()
    if g["by_reason"] != PRIOR_EXPECT or g["dropped"] != sum(PRIOR_EXPECT.values()):
        out.append(f"prior_year_guard {g['by_reason']} != {PRIOR_EXPECT}")
    y = yc.block()
    if y["by_reason"] != YIELD_EXPECT_C or y["dropped"] != sum(YIELD_EXPECT_C.values()):
        out.append(f"yield_guard {y['by_reason']} != {YIELD_EXPECT_C}")
    drops = [(d["symbol"], d["reason"], date.fromisoformat(d["fy"])) for d in y["drops"]]
    if drops != DROPS_C:
        out.append(f"yield drops {drops} != {DROPS_C}")
    hand = [dict(zip(("symbol", "fy", "found_in", "kind", "vendor_yield", "raw_cap", "evidence"), e))
            for e in (HAND_ENTRY, HAND_OLD_ENTRY)]
    if y["hand"] != hand or y["hand_sha256"] != hashlib.sha256(json.dumps(hand, sort_keys=True).encode()).hexdigest():
        out.append(f"the leg's hand entries {y['hand']} or their sha")
    if [(e["symbol"], e["fy"]) for e in stale.stale] != [("OK", "2010-12-31"), ("OK", F18.isoformat()),
                                                          ("OKB", F18.isoformat())]:
        out.append(f"hand_stale {stale.stale}")
    if not unpaid:
        out.append("financial_ratios fetch drops NULL and non-positive dividendYield rows")
    refills = [f"FILL{i:02d}" for i in range(1, 31)]
    if got_refill != refills:
        out.append(f"refill book {got_refill} != {refills}")
    if got_lse != book({**{f"L{i}": (0.04, 0.02) for i in range(9)}, "MAR": (0.05, 0.02)}):
        out.append(f"LSE book {got_lse}")
    cut, *kept = CLIPS
    if early.get(cut) or early_m.get(cut) or not all(early.get(s) and early_m.get(s) for s in kept):
        out.append(f"the clip cut: rows before the first own day {early} (metrics {early_m}): want none for {cut} only")
    return out


def hand_list_failures(mod):
    """YIELD_HAND as written: each entry a symbol, an ISO period end, a leg PRESETS names, a kind on HAND_KINDS, a
    positive vendor yield and raw cap, and one line of evidence that cites no tracker; no entry twice."""
    legs, out, seen = {"_".join(ex) for _, ex in mod.PRESETS}, [], set()
    for e in mod.YIELD_HAND:
        if len(e) != 7:
            out.append(f"hand entry {e[:2]}: {len(e)} fields")
            continue
        s, fy, leg, kind, y, cap, ev = e
        try:
            date.fromisoformat(fy)
        except (TypeError, ValueError):
            out.append(f"hand entry {s}: period end {fy!r}")
        if leg not in legs or kind not in mod.HAND_KINDS:
            out.append(f"hand entry {s} {fy}: leg {leg!r}, kind {kind!r}")
        if not all(isinstance(x, (int, float)) and x > 0 for x in (y, cap)):
            out.append(f"hand entry {s} {fy}: vendor yield {y!r}, raw cap {cap!r}")
        if not isinstance(ev, str) or not ev.strip() or "\n" in ev or re.search(r"#\d|tracker", ev, re.I):
            out.append(f"hand entry {s} {fy}: evidence {ev!r}")
        if (s, fy, leg) in seen:
            out.append(f"hand entry {s} {fy} {leg} twice")
        seen.add((s, fy, leg))
    return out


def committed_failures(src=SRC, res=os.path.join(ROOT, "rising-yield", "results")):
    """Each committed leg file in res with a yield_guard block: no hand_stale entry, and its hand entries and sha
    equal the code's (src's) for that leg."""
    mod = load(src)
    out = []
    for f in sorted(os.listdir(res)) if os.path.isdir(res) else ():
        if not (f.startswith("returns_") and f.endswith(".json")):
            continue
        b = json.load(open(os.path.join(res, f))).get("yield_guard")
        if not b:
            continue
        if b.get("hand_stale"):
            out.append(f"{f}: hand_stale {b['hand_stale']}")
        code = mod.YieldGuard(f[len("returns_"):-len(".json")], reach=b.get("reach", mod.YIELD_REACH)).block()
        if (b.get("hand"), b.get("hand_sha256")) != (code["hand"], code["hand_sha256"]):
            out.append(f"{f}: hand entries or sha differ from the code's")
    return out


C0 = "WHERE avail_epoch <= ? AND filing_epoch >= ?\n"
KM = "WHERE m.avail_epoch <= ? AND m.filing_epoch >= ?\n"
RISE = ("               OR (c0.dividendYield > h1.dividendYield AND h1.dividendYield > h2.dividendYield\n"
        "                   AND h2.dividendYield > 0\n"
        "                   AND c0.dividendPerShare > h1.dividendPerShare))")
FETCH_R = "        FROM financial_ratios\n        WHERE period = 'FY'\n"
CUT = "cut = {s: d for s, d in ur.clip_days().items() if s not in CLIP_ROWS_KEPT}"
MUTANTS = {
    # the current row: picked first, then tested (the old bug tested first)
    "a zero-yield latest row skipped": (C0, C0.replace("?\n", "? AND dividendYield > 0\n")),
    "positive-yield-only fetch": (FETCH_R, FETCH_R + "          AND dividendYield > 0\n"),
    "latest by yield, not date": ("PARTITION BY symbol ORDER BY filing_epoch DESC, {order}) AS rn",
                                  "PARTITION BY symbol ORDER BY dividendYield DESC NULLS LAST, filing_epoch DESC) AS rn"),
    "no lag on ratios": (C0, C0.replace("avail_epoch <= ?", "filing_epoch <= ?")),
    "no lag on metrics": (KM, KM.replace("m.avail_epoch <= ?", "m.filing_epoch <= ?")),
    "no age bound on ratios": (C0, C0.replace("filing_epoch >= ?", "? IS NOT NULL")),
    "no age bound on metrics": (KM, KM.replace("m.filing_epoch >= ?", "? IS NOT NULL")),
    "age a day long": ("MAX_FILING_AGE_DAYS = 540 ", "MAX_FILING_AGE_DAYS = 541 "),
    "age a day short": ("MAX_FILING_AGE_DAYS = 540 ", "MAX_FILING_AGE_DAYS = 539 "),
    # the hops
    "hop floor 240 days (Cookpad pairs)": ("PRIOR_FY_MIN_DAYS = 300 ", "PRIOR_FY_MIN_DAYS = 240 "),
    "hop floor 299 days": ("PRIOR_FY_MIN_DAYS = 300 ", "PRIOR_FY_MIN_DAYS = 299 "),
    "hop ceiling 431 days": ("PRIOR_FY_MAX_DAYS = 430\n", "PRIOR_FY_MAX_DAYS = 431\n"),
    "hop ceiling 800 days (a skipped year pairs)": ("PRIOR_FY_MAX_DAYS = 430\n", "PRIOR_FY_MAX_DAYS = 800\n"),
    "hop 1's failure reads as paired": ("THEN h1.prior_guard || '_fy1'", "THEN NULL"),
    "hop 2's failure reads as paired": ("THEN h2.prior_guard || '_fy2'", "THEN NULL"),
    "guard counts the ranked": ("_paired(candidates, 'IS NOT NULL')", "_paired(candidates)"),
    # the rising test
    "FY-2 not compared": (" AND h1.dividendYield > h2.dividendYield\n", "\n"),
    "a zero FY-2 allowed": ("                   AND h2.dividendYield > 0\n", ""),
    "no DPS test": ("\n                   AND c0.dividendPerShare > h1.dividendPerShare))", "))"),
    "rising not tested": (RISE, "               OR TRUE)"),
    "no payout cap": ("AND c0.dividendPayoutRatio <= ?", "AND ? IS NOT NULL"),
    "no ROE test": ("AND km.returnOnEquity > ?", "AND ? IS NOT NULL"),
    "no size floor": ('sql("km.cap_used > ?")', 'sql("? IS NOT NULL")'),
    # the yield rule
    "the rule not applied": ("pool = _clean(paired)", "pool = paired"),
    "the rule on the current row only": ("for i in range(CONSECUTIVE_YEARS))}) AS yield_guard",
                                         "for i in range(1))}) AS yield_guard"),
    "drops recorded on the current row": ('r[f"why{i}"], r[f"e{i}"]', 'r[f"why{i}"], r["e0"]'),
    "hand on every leg": ("mine = sorted(e for e in hand if e[2] == leg)", "mine = sorted(hand)"),
    "hand on every reach": ('if self.reach == "c" else []', "if True else []"),
    "band on every reach": ('return SAME_CCY_BAND if self.reach == "b" else None', "return SAME_CCY_BAND"),
    "band too wide": ("SAME_CCY_BAND = (0.5, 2.0)", "SAME_CCY_BAND = (0.3, 4.0)"),
    "stale tolerance 5%": ("HAND_TOLERANCE = 0.005 ", "HAND_TOLERANCE = 0.05 "),
    "stale check reads the yield only": (' or off(got[1], e["raw_cap"]):', ":"),
    "hand keyed on the symbol alone": ("AND {epoch} = {utc_epoch(date.fromisoformat(e['fy']))} ",
                                       "AND {epoch} IS NOT NULL "),
    "the rule's cap from cap_used": ("        {YIELD_INPUT_CTES}\n",
                                     "        {YIELD_INPUT_CTES.replace('MAX(marketCap) AS marketCap FROM metrics_cache', "
                                     "'MAX(cap_used) AS marketCap FROM km')}\n"),
    "hop floor 180 days (lr-1's US window)": ("PRIOR_FY_MIN_DAYS = 300 ", "PRIOR_FY_MIN_DAYS = 180 "),
    # the hand list as written
    "a hand entry's leg misnamed": ('("DD", "2006-12-31", "NYSE_NASDAQ_AMEX",', '("DD", "2006-12-31", "NYSE",'),
    "a hand entry's kind off the list": ('"2007-12-31", "NYSE_NASDAQ_AMEX", "predecessor"',
                                         '"2007-12-31", "NYSE_NASDAQ_AMEX", "merger"'),
    "a hand entry's period end not a date": ('("BN.TO", "2008-12-31",', '("BN.TO", "2008-12",'),
    "a hand entry with no vendor yield": ('"scale", 0.07206460011090267,', '"scale", 0,'),
    "a hand entry short a field": ('"scale", 0.07206460011090267, 4745742007.5,', '"scale", 0.07206460011090267,'),
    "a hand entry's evidence citing an issue": ('reads 7.2% on a $4.75bn cap."', 'reads 7.2% on a $4.75bn cap (#12)."'),
    "a hand entry listed twice": ("YIELD_HAND = (\n",
                                  'YIELD_HAND = (\n    ("BN.TO", "2008-12-31", "TSX", "scale", 0.07, 1.0, "again"),\n'),
    # the clip cut
    "no clip cut": ("    if cut:   # a lookback_clip", "    if False:   # a lookback_clip"),
    "receipt listings cut too": (CUT, CUT.replace(" if s not in CLIP_ROWS_KEPT", "")),
    "four receipt listings cut": ('CLIP_ROWS_KEPT = ("AU", "JHX", "TTE", "AZN", "TEVA")', 'CLIP_ROWS_KEPT = ("AU",)'),
    # screen.py before the day's bar
    "no typed empty price table": ("    if not count:   # no bar yet", "    if False:   # no bar yet"),
    "every line start cut": (CUT, CUT.replace("ur.clip_days().items()", "((k, v[0]) for k, v in ur.starts.items())")),
    "clip cut on ratios only": ('for t in ("ratios_cache", "metrics_cache"):', 'for t in ("ratios_cache",):'),
    # the listing guard's wiring
    "the guard leaves nothing": ("pool = listing.pool_sql(con, pool, params, target_date, offset_days)",
                                 "listing.pool_sql(con, pool, params, target_date, offset_days)"),
    "the guard before the yield rule": (
        "    pool = _clean(paired)\n    if listing is not None:\n"
        "        pool = listing.pool_sql(con, pool, params, target_date, offset_days)",
        "    if listing is not None:\n        paired = listing.pool_sql(con, paired, params, target_date, offset_days)\n"
        "    pool = _clean(paired)"),
    "no ipoDate fetched": ('extra_cols=("currency", "ipoDate")', 'extra_cols=("currency",)'),
}
# data_utils' ListingGuard, each checked by listing_unit_failures on the mutant module
DU_PATH = os.path.join(ROOT, "data_utils.py")
DU_MUTANTS = {
    "no first-bar test": ("WHERE f.first_epoch > {hi} AND", "WHERE f.first_epoch IS NOT NULL AND"),
    "the window's last day outside it": ("WHERE f.first_epoch > {hi} AND", "WHERE f.first_epoch >= {hi} AND"),
    "listed on the date counts as later": ("AND d.ipo_epoch > {utc_epoch(target_date)}",
                                           "AND d.ipo_epoch >= {utc_epoch(target_date)}"),
    "relisted lines leave too": ("out = [(s, ipo, first) for s, ipo, first in rows if s not in self.relisted]",
                                 "out = list(rows)"),
    "the latest ipoDate decides": ('if d is not None and (r["symbol"] not in ipo or d < ipo[r["symbol"]]):',
                                   "if d is not None:"),
    "first bars over prices_cache only": ('" UNION ALL SELECT symbol, trade_epoch FROM prices_dropped" if moved',
                                          '"" if moved'),
    "first bars at or over the floor only": (
        'bars = "SELECT symbol, trade_epoch FROM prices_cache" + (',
        'bars = "SELECT symbol, trade_epoch FROM prices_cache WHERE adjClose >= 1" + ('),
    "first bars read at the screen": ("JOIN listing_first f ON f.symbol = p.symbol",
                                      "JOIN (SELECT symbol, MIN(trade_epoch) AS first_epoch FROM prices_cache "
                                      "GROUP BY symbol) f ON f.symbol = p.symbol"),
    "no bound": ('bound = ("" if self.max_years is None else', 'bound = ("" if True else'),
    "a time part unread": ("return date.fromisoformat(str(value)[:10])", "return date.fromisoformat(str(value))"),
    "the drops not recorded": ("for s, ipo, first in out],", "for s, ipo, first in []],"),
}


def du_mutant_failures():
    """Each DU_MUTANTS mutant of data_utils.py, loaded as its own module, fails listing_unit_failures."""
    with open(DU_PATH) as fh:
        text = fh.read()
    survived = []
    with tempfile.TemporaryDirectory() as tmp:
        for i, (name, (old, new)) in enumerate(DU_MUTANTS.items()):
            if text.count(old) != 1:
                return [f"data_utils mutant anchor found {text.count(old)} times: {name}"]
            try:
                got = listing_unit_failures(tdc.topic_from_text(text.replace(old, new), tmp, f"listing_du_{i}"))
            except Exception as e:   # a mutant that breaks the guard outright is caught too
                got = [f"error: {type(e).__name__}: {e}"]
            if not got:
                survived.append(name)
    return [f"data_utils mutants survived: {survived}"] if survived else []


def main():
    base = failures(SRC) + listing_unit_failures(du) + relisted_list_failures(du.RELISTED_V1)
    bad_lists = {"listed twice": du.RELISTED_V1 + du.RELISTED_V1[:1],
                 "no source link": ((*du.RELISTED_V1[0][:3], "a filing"),),
                 "an issue cited": ((*du.RELISTED_V1[0][:3], du.RELISTED_V1[0][3] + " (#12)"),),
                 "short a field": (du.RELISTED_V1[0][:3],)}
    base += [f"relisted list check passes one {k}" for k, rows in bad_lists.items() if not relisted_list_failures(rows)]
    if base:
        print("test_rising_yield_selection: FAIL", base)
        sys.exit(1)
    du_survived = du_mutant_failures()
    if du_survived:
        print("test_rising_yield_selection: FAIL", du_survived)
        sys.exit(1)
    committed = committed_failures()
    if committed:
        print("test_rising_yield_selection: FAIL (committed results)", committed)
        sys.exit(1)
    survived = []
    sql = fy_source(SRC)
    for name, (old, new) in MUTANTS.items():
        if sql.count(old) != 1:
            print(f"test_rising_yield_selection: FAIL (mutant anchor not unique: {name}, {sql.count(old)})")
            sys.exit(1)
        if not failures(sql.replace(old, new)):
            survived.append(name)
    if survived:
        print("test_rising_yield_selection: FAIL (mutants survived:", survived, ")")
        sys.exit(1)
    print(f"test_rising_yield_selection: PASS ({len(MAIN) + len(REFILL) + len(LSE) + len(CLIP)} lines, "
          f"{len(GUARD_LINES) + len(LISTING_UNI)} listing-guard lines, {len(MUTANTS)} mutants and "
          f"{len(DU_MUTANTS)} data_utils mutants caught)")


if __name__ == "__main__":
    main()
