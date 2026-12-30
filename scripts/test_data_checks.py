#!/usr/bin/env python3
"""Offline tests for data checks dc-1 to dc-4 (no network, no backtest leg).

dc-3's hand list for check F (section H): on real rows, a rebuilt holding (KINV-B.ST 2014) books its entry, a
real one (AKSO.OL 2024-10) keeps adjClose, a range (DLAR.L 2008) books its midpoint, a return moved past the
tolerance is hand_stale, and a quarterly span, a filled name, the uncapped mode, record=False and a cash period
add nothing; the list agrees with the committed results, each entry's span a band flag, a check L listing (not an
LTP fill's) or a confirmed or hand-booked candidate of the leg's split_check record, results/split_check/<leg>.json
(on test trees, each basis passes, check_leg's record of test_split_check's leg after its hand entry books among
them, and each near miss fails, each basis on another symbol among them); factor_review finds the 35 flags at
0.1pp or more with their recorded effects and nothing left against the list; gate 15 refuses a dc-3 file with an
unreviewed flag, a stale entry, an entry the file held and didn't book, flagged or not, a row that lists fewer
names than it held, or a CAGR that doesn't reproduce; a found_in and the review read
a diagnostics file (results/diagnostics/<name>.json); each of the six topics books a listed holding end to end in
drop, ltp and both; and source mutants of data_utils, factor_review and three topics each fail. No topic's
committed files lack a data_checks block (NO_BLOCK_FILES).

dc-4 bounds the flags left off that list: dc-1 to dc-3 keep their published configs, dc-4's rule and bars are
pinned, and factor_review refuses a dc-4 file whose unlisted flags, all swapped at once, move the leg by 0.15pp or
more (Sweden's six move it -0.257pp), whose recorded rule isn't the code's, or whose version and hand list disagree.

Each opted-in topic runs end to end on its synthetic leg with its own data checks version (DC_VERSIONS:
fcf-conversion and 52-week-high on dc-3, the other four on dc-1; the quarterly topics, FREQ, on the quarterly
grid's dates), 52-week-high on its own copy of the SET leg with daily bars and no ROE on INFL.BK's FY rows, which
its check M must still read (wh52_source), and asset-growth and
fcf-conversion with their universe rules
(ur-2, ur-3), each against a must-fail mutant on an older version, and fcf-conversion's class twins against one
that never keys them. Gate 15's results check refuses a file holding BCE-PY.TO in a period that exits on or
after 2026-01-01, and a file that states its cost convention (cost_model.turnover) when a row doesn't reproduce
from its holdings_full or the lists are missing: 52-week-high's plain synthetic file is refused and its
full-holdings one passes. Such a file is still read for its hand list: one that reproduces and carries a
hand_stale event is refused. The gate reads from each topic's backtest.py whether it writes that convention
(52-week-high does, the other five don't), and a costed file that states none is refused in a topic that does.
The gate also reads whether a topic's backtest.py writes lag_rule (all eight do): each data-checks file of
such a topic carries its lag rule's block for its leg (version, rule, US settings, each market's days, source and
eras: ASX's era dropped, moved or at other days is refused), rows a whole number and the US dated count at most rows
(every row dated passes), null off the US (lag_probes). The guard's walk over the
committed files runs on a temp root: of five files there it refuses the one whose topic writes a convention the
file doesn't state, and the two whose topics write lag_rule and the files have none.

dc-2's check S (stale repeats): in T's windows a run of 4 identical traded rows loses rows 2-4 while
runs of 3, a new volume or a new close each day, a run split across two windows and the benchmark
stay, PTNM's copies between zero-volume rows go after rule (2), and a run from the window's first
day moves the next-day entry bar; on LTP fills PTNM's shape lands on its last real trade, a 4th copy
after the exit date doesn't count, copies alone after entry take the missing exit, and local=True
raises; dc-1 moves nothing for S and writes no S key; six source mutants of the rule each fail.

T (traded bars), N (NVDR twins), M (market-cap check), F (factor flags, detection only) and L
(large-move list) on crafted rows shaped like the measured cases (EASTW-R.BK, TRUE.BK 2006, the
JNB 2012-01-02 holiday, NSE/SAU/SET day counts, ^FTSE, RAM.BK, the SET twins, SOS, ZEST, HAO,
GRPN, CIM, 3003.SR, TSG.JO, 2603.TW, SALEE.BK), plus an exit lost to a closed day, a name halted
after entry (keeps its LTP fill), large moves on LTP fills, and duplicate stock_eod rows under
check M. Cases from the same-day runs of the legs: M on 7211.T (k first), 4541.T (a delisting
record left out of the split products), 0653.HK FY2011 to FY2013 and 1124.HK (lowered, not
excluded), BBD-A.TO, ERIC-A.ST and 02826K.KS (turnover over the share classes), Bonjour FY2007 to
FY2009 (the consolidations' gate), CETX, TOPS and PIXY (no turnover), with ZEST, HAO and 8038.T
staying out; T on flat no-volume lines (1114.HK, BC88.L, GBGLOBAL.NS, 76ID.L, BR.BK against
TRUE.BK and ADVANC-R.BK), 600694.SS's halted exit and ELUX-A.ST's 2006 entry off ELUX-B's scale.
Share classes need two shared FY caps (1789.HK and 1935.HK share one); M
does not exclude when only the consolidations open the gate or a sibling has no bars, and ERIC-A.ST
and ERIC-B.ST FY1999, 02826K.KS FY2008 and 0760.HK FY2006 keep FMP's cap as 'unchecked'; BC88.L's stale quote that steps once; and
T's sibling step on ELUX's real rows (2007 keeps its rows), on lines that must not move (LG Chem's
pref, Samsung Heavy's pref, BP-B.L, 1935.HK), three classes, the liquid line, the leading run of off
rows and the trigger. Thai NVDR feeds that tick between two prices keep their rows (BH-R.BK,
RATCH-R.BK, MCS-R.BK), and a failing row whose divisor is 1 is 'unchecked', not a silent 'stands'
(HAO FY2025). A date with no close is skipped, not read as a change, and changes are counted within
one window (NUL.L, XW.L, GAP.BK); M's divisor edges (1.25 lowers, unknown turnover with a divisor of
1 is 'unchecked', a k-only divisor lowers, a divisor within 1e-9 of 1 is 'unchecked' as 0760.HK
FY2006's); and an 'unchecked' row on the synthetic leg (A07.BK FY2010) keeps FMP's cap at the
floors. A divisor needs evidence beyond the split records (a measured price factor, or FMP's FY
share count stepping at the record), so WEST3, GOL, 0568.HK, INPEX and DCC shapes keep FMP's cap
while CETX and HAO shapes stay lowered and TOPS FY2004 reads its FY2006 price factor; a split record
repeating the ratio of a record kept within 120 days counts once (AMCR, 071970.KS's 1:8s, DISH, a
chain read against the kept records), while 071970.KS's 1:20s, 129 days apart, count twice; the
server SQL runs on UINTEGER epochs with a split record at epoch 0; and an LTP fill on the other side
of a flipping adjClose basis books the close's move (RAM.BK 2018-01), while 600875.SS 2006-01, a
single step, a step and back (one reversal), a 10% alternation under the flip threshold and a
same-basis fill keep theirs. Then every
opted-in topic runs end to end on a synthetic SET leg through a fake client, in drop, ltp, both and
uncapped modes, and the results pass the LTP gate's stage-a comparison and the results scanners,
with and without --full-holdings; defensive-quality's universe rules and asset growth's (ur-2, which
the topic run on ur-1's rules must fail) and its prior-year guard are checked there too.

Shared code: against the base commit (BASE, the last one before data checks), isin_dedup_sql
(twin_key=False) returns the same SQL, LtpExits(traded_only=False) sends the same SQL and builds
the same temp table, filter_returns' default gives the same output, and legacy generate_rebalance_dates
calls return the same dates or errors. ast_failures checks the remaining definitions and imports.
cap_check_sql's default text is CAP_SQL_BASE's, the
query before its require_roe opt-in, and only require_roe=False reads an FY row with no ROE. Each "must fail"
check is also run on a
mutant and has to fail: clean_price_cache stubbed (KIO books +299.5%), cap_check empty (SOS and
ZEST pass the floor), F's detection stubbed, and gate 15 on mutated topic sources (opted-in
topics with their wiring cut, capped topics with a None cap in any form, an uncapped results file).

Usage: python scripts/test_data_checks.py [--base REF]
"""
import argparse
import ast
import contextlib
import copy
import functools
import glob
import hashlib
import importlib.util
import io
import json
import math
import os
import pathlib
import random
import shutil
import statistics
import subprocess
import sys
import tempfile
from collections import Counter
from datetime import date, timedelta

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import data_utils as du   # noqa: E402
from data_utils import (DATA_CHECKS_V1, DataChecks, clean_price_cache, mark_nvdr_twins,  # noqa: E402
                        isin_dedup_sql, nvdr_twins_sql, apply_cap_rule, cap_check_sql, empty_cap_check,
                        filter_returns, get_prices, get_benchmark_return, remove_price_oscillations,
                        utc_epoch as ep, utc_date, CAP_INPUTS_DDL)
import campaign_fixture   # noqa: E402
from bulk_rows import insert_rows   # noqa: E402
from gate_ltp import check_stage_a, has_ltp_keys, strip_ltp, first_diff   # noqa: E402
import scan_results_invariant as sri   # noqa: E402
from shares import share   # noqa: E402
from verify_floor_guard import (dc_wiring, dc_uses, dc_results_problem, dc_committed_problems,  # noqa: E402
                                writes_turnover, writes_lag_rule, lag_block, DATA_CHECKS_TOPICS)
from test_floor_guard import NO_RETURN_CAP   # noqa: E402

BASE = "e1ecb7c"   # backtests main before data checks
CAP_SQL_BASE = "203203b"   # check M's server query before require_roe: its default text stays this one


def check(cond, what):
    if not cond:
        raise SystemExit(f"FAIL: {what}")


def weekdays(a, b):
    d = a
    while d <= b:
        if d.weekday() < 5:
            yield d
        d += timedelta(days=1)


def cache(rows):
    """prices_cache as the topics build it: (symbol, date, adjClose, close, volume) rows."""
    con = duckdb.connect()
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE,"
                " volume DOUBLE)")
    con.executemany("INSERT INTO prices_cache VALUES (?, ?, ?, ?, ?)", [(s, ep(d), a, c, v) for s, d, a, c, v in rows])
    con.execute("CREATE INDEX idx_prices_sym_epoch ON prices_cache(symbol, trade_epoch)")
    return con


def no_clean(con, *_a, **_k):
    """Mutant: check T removed (the cache stays as fetched)."""
    con.execute("CREATE OR REPLACE TABLE prices_dropped(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE,"
                " close DOUBLE, volume DOUBLE, reason VARCHAR, window_start BIGINT)")
    return {"rows_moved": {"closed_day": 0, "zero_volume": 0, "nonpositive_price": 0},
            "symbol_windows_without_volume": 0, "closed_day_test_skipped": 0, "closed_dates": []}


def book(con, sym, d, x, offset=1):
    """Entry, exit and the return filter_returns books with the cap off (the topics' call)."""
    e = get_prices(con, [sym], d, offset_days=offset).get(sym)
    xp = get_prices(con, [sym], x, offset_days=offset).get(sym)
    clean, _ = filter_returns([(sym, e, xp, 1e10)], min_entry_price=1.0, max_single_return=None)
    return e, xp, (clean[0][1] if clean else None)


def fillers(n, days, traded=lambda i, d: True, px=50.0, prefix="F"):
    return [(f"{prefix}{i:03d}", d, px, px, 1000.0 if traded(i, d) else 0.0) for i in range(n) for d in days]


# ---------------------------------------------------------------- T: traded bars

def eastw_failures(clean=clean_price_cache):
    """EASTW-R.BK, SET 2013 Q1: two zero-volume stale rows open the window (2.74/2.73 against 8.25).
    T moves 01-01 (a closed day: 3 of 40 traded) and 01-02 (zero volume of a line that traded)."""
    d, x, s = date(2013, 1, 1), date(2013, 4, 1), "EASTW-R.BK"
    days_e, days_x = list(weekdays(d, d + timedelta(days=11))), list(weekdays(x, x + timedelta(days=11)))
    rows = fillers(40, days_e + days_x, traded=lambda i, day: day != d or i < 3)
    rows += [(s, date(2013, 1, 1), 2.74, 3.7, 0.0), (s, date(2013, 1, 2), 2.73, 3.7, 0.0)]
    rows += [(s, day, 8.25, 13.0, 413900.0) for day in days_e if day >= date(2013, 1, 3)]
    rows += [(s, day, 9.51 if day == x else 9.58, 15.1, 150000.0) for day in days_x]
    con = cache(rows)
    st = clean(con, {"'^SET.BK'"}, [d, x])
    remove_price_oscillations(con, verbose=False)
    e, xp, r = book(con, s, d, x)
    f = []
    if r is None or abs(r - (9.58 / 8.25 - 1)) > 1e-9:
        f.append(f"EASTW books {r} (entry {e}), want +16.1% on the 01-03 entry")
    if st["closed_dates"] != [{"date": "2013-01-01", "traded": 3, "ref": 41.0}]:
        f.append(f"closed dates {st['closed_dates']}")
    dc = DataChecks("on")
    con.execute("CREATE OR REPLACE TABLE splits(symbol VARCHAR, split_epoch BIGINT, numerator DOUBLE, denominator DOUBLE)")
    dc.prices(con, d, x, [(s, e, xp, 1e10)], 1, 1.0)
    ev = [v for v in dc.events if v["check"] == "entry_bar"]
    want = {"date": "2013-01-02", "adjClose": 2.73, "close": 3.7, "volume": 0.0, "reason": "zero_volume"}
    if not (len(ev) == 1 and ev[0]["first_bar"] == want and ev[0]["used_bar"]["date"] == "2013-01-03"
            and ev[0]["used_bar"]["adjClose"] == 8.25):
        f.append(f"entry_bar event {ev}")
    if dc.row(d)["entry_bars_moved"] != 1:
        f.append(f"period row {dc.row(d)}")
    return f


def feed_failures():
    """TRUE.BK 2006: a line with volume 0 on every row and moving prices keeps every row (counted)."""
    d = date(2006, 1, 1)
    days = list(weekdays(d, d + timedelta(days=11)))
    pxs = [5.98, 6.16, 6.40, 6.28, 6.75, 6.80, 6.70, 6.90, 7.00]
    con = cache(fillers(30, days) + [("TRUE.BK", day, p, p, 0.0) for day, p in zip(days, pxs)])
    st = clean_price_cache(con, set(), [d])
    n = con.execute("SELECT COUNT(*) FROM prices_cache WHERE symbol = 'TRUE.BK'").fetchone()[0]
    f = []
    if n != len(days):
        f.append(f"TRUE.BK keeps {n} of {len(days)} rows")
    if st["symbol_windows_without_volume"] != 1 or sum(st["rows_moved"].values()):
        f.append(f"stats {st}")
    if get_prices(con, ["TRUE.BK"], d, offset_days=1).get("TRUE.BK") != 5.98:
        f.append("TRUE.BK entry is its first row in the window")
    return f


def kio_failures(clean=clean_price_cache):
    """JNB 2011 Q4: on 2012-01-02 8 of 100 lines traded (neighbours 95). KIO.JO's row that day reads
    adjClose 49,422.39 at volume 0 against 14,826.95 the day after. T closes the day; KIO exits on
    01-03 (+19.9%). Without T it books +299.5%. ABG.JO traded that day (one of the 8) and moves too;
    ONLYD.JO has rows only on that day, so its entry is lost."""
    d, x = date(2011, 10, 1), date(2012, 1, 1)
    D = date(2012, 1, 2)
    days_e, days_x = list(weekdays(d, d + timedelta(days=11))), list(weekdays(x, x + timedelta(days=11)))
    rows = fillers(98, days_e + days_x, traded=lambda i, day: (i < 7) if day == D else (i < 93))
    kio_e = [12370.08, 11888.7, 12255.8, 12384.36, 12532.35, 13014.29, 12962.58, 13134.28]
    rows += [("KIO.JO", day, p, p * 3.5, 500000.0) for day, p in zip(days_e, kio_e)]
    rows += [("KIO.JO", D, 49422.39, 50000.0, 0.0)]
    kio_x = [14826.95, 14984.08, 14855.52, 15040.93, 15100.0, 15200.0, 15150.0, 15300.0]
    rows += [("KIO.JO", day, p, p * 3.5, 300000.0) for day, p in zip([v for v in days_x if v > D], kio_x)]
    rows += [("ABG.JO", day, 13300.0, 13400.0, 900000.0) for day in days_e]
    rows += [("ABG.JO", D, 13977.42, 14100.0, 406612.0)]
    rows += [("ABG.JO", day, 14176.65, 14300.0, 666751.0) for day in days_x if day > D]
    rows += [("ONLYD.JO", D, 20.0, 20.0, 0.0), ("ONLYD.JO", D + timedelta(days=-90), 20.0, 20.0, 1.0)]
    con = cache(rows)
    st = clean(con, set(), [d, x])
    remove_price_oscillations(con, verbose=False)
    e, xp, r = book(con, "KIO.JO", d, x)
    f = []
    if r is None or abs(r - (14826.95 / 12370.08 - 1)) > 1e-9:
        f.append(f"KIO books {None if r is None else round(r * 100, 1)}%, want +19.9%")
    if st["closed_dates"] != [{"date": "2012-01-02", "traded": 8, "ref": 95.0}]:
        f.append(f"closed dates {st['closed_dates']}")
    if get_prices(con, ["ABG.JO"], x, offset_days=1).get("ABG.JO") != 14176.65:
        f.append("ABG.JO's traded 2012-01-02 row moves with the closed day")
    dc = DataChecks("on")
    con.execute("CREATE OR REPLACE TABLE splits(symbol VARCHAR, split_epoch BIGINT, numerator DOUBLE, denominator DOUBLE)")
    sd = [("ONLYD.JO", *[get_prices(con, ["ONLYD.JO"], t, offset_days=1).get("ONLYD.JO") for t in (x, date(2012, 4, 1))], 1e10)]
    dc.prices(con, x, date(2012, 4, 1), sd, 1, 1.0, held=False)
    if [v["check"] for v in dc.events] != ["entry_lost"] or dc.row(x)["entries_lost"] != 1:
        f.append(f"ONLYD.JO entry_lost: {dc.events}")
    return f


def exit_lost_failures():
    """GONE's only exit-window row is a traded row on a closed day (4 of 44 lines trade on 2013-07-02).
    T empties its exit window: the event and the counts say the exit was lost, not moved."""
    d, x, D = date(2013, 4, 1), date(2013, 7, 1), date(2013, 7, 2)
    days_e, days_x = list(weekdays(d, d + timedelta(days=11))), list(weekdays(x, x + timedelta(days=11)))
    rows = fillers(43, days_e + days_x, traded=lambda i, day: day != D or i < 3)
    rows += [("GONE", day, 10.0, 10.0, 100.0) for day in days_e] + [("GONE", D, 12.0, 12.0, 100.0)]
    con = cache(rows)
    st = clean_price_cache(con, set(), [d, x])
    con.execute("CREATE TABLE splits(symbol VARCHAR, split_epoch BIGINT, numerator DOUBLE, denominator DOUBLE)")
    e, xp = (get_prices(con, ["GONE"], t, offset_days=1).get("GONE") for t in (d, x))
    f = []
    if [c["date"] for c in st["closed_dates"]] != ["2013-07-02"] or e != 10.0 or xp is not None:
        f.append(f"GONE setup: closed {st['closed_dates']}, entry {e}, exit {xp}")
    dc = DataChecks("on")
    dc.prices(con, d, x, [("GONE", e, xp, 1e10)], 1, 1.0)
    got = [(v["check"], v["side"], v.get("first_bar", {}).get("reason")) for v in dc.events]
    if got != [("exit_lost", "exit", "closed_day")]:
        f.append(f"GONE events {got}, want one exit_lost")
    row, c = dc.row(d), dc.block()["counts"]
    if (row.get("exits_lost"), row["exit_bars_moved"], c.get("exits_lost"), c["exit_bars_moved"]) != (1, 0, 1, 0):
        f.append(f"GONE counts: row {row}, block exits_lost {c.get('exits_lost')} exit_bars_moved {c['exit_bars_moved']}")
    return f


def closed_shape_failures():
    """One statistic for every day shape: closed when traded < 0.5 x the median of the other days."""
    f = []

    def window(n_syms, day_traded, d=date(2019, 10, 1), n_days=None):
        days = list(weekdays(d, d + timedelta(days=11)))[:n_days]
        rows = []
        for day in days:
            k = day_traded.get(day, n_syms)
            rows += [(f"S{i:04d}", day, 10.0, 10.0, 1.0 if i < k else 0.0) for i in range(n_syms)]
        return days, cache(rows)

    # NSE 2019-10-02: a copied-volume holiday set, 25% of the rows, all of them traded
    days, con = window(160, {})
    con.execute("DELETE FROM prices_cache WHERE trade_epoch = ? AND symbol >= 'S0040'", [ep(date(2019, 10, 2))])
    st = clean_price_cache(con, set(), [date(2019, 10, 1)])
    if [c["date"] for c in st["closed_dates"]] != ["2019-10-02"]:
        f.append(f"NSE holiday set: {st['closed_dates']}")
    for share, label in ((0.65, "SAU Sunday"), (0.83, "SET 2013-01-02")):
        days, con = window(186, {date(2019, 10, 2): int(186 * share)})
        st = clean_price_cache(con, set(), [date(2019, 10, 1)])
        if st["closed_dates"] or st["rows_moved"]["closed_day"]:
            f.append(f"{label} ({share} of the reference) must stay open: {st['closed_dates']}")
    days, con = window(15, {date(2019, 10, 2): 1})
    st = clean_price_cache(con, set(), [date(2019, 10, 1)])
    if st["closed_dates"] or st["closed_day_test_skipped"] != 1:
        f.append(f"ref under 20: skipped and counted, got {st}")
    days, con = window(50, {date(2019, 10, 2): 1}, n_days=3)
    st = clean_price_cache(con, set(), [date(2019, 10, 1)])
    if st["closed_dates"] or st["closed_day_test_skipped"] != 1:
        f.append(f"fewer than 3 other dates: skipped and counted, got {st}")
    return f


def bench_failures():
    """^FTSE prints volume 0 on most January 2013 rows: benchmark rows are never touched."""
    d, x = date(2013, 1, 1), date(2013, 4, 1)
    days = list(weekdays(d, d + timedelta(days=11))) + list(weekdays(x, x + timedelta(days=11)))
    rows = fillers(40, days, traded=lambda i, day: day != date(2013, 1, 2) or i < 2)
    rows += [("^FTSE", day, 6000.0 + 10 * k, 6000.0 + 10 * k, 0.0) for k, day in enumerate(days)]
    raw = cache(rows)
    con = cache(rows)
    st = clean_price_cache(con, {"'^FTSE'", "'SPY'"}, [d, x])
    f = []
    n = con.execute("SELECT COUNT(*) FROM prices_cache WHERE symbol = '^FTSE'").fetchone()[0]
    if n != len(days) or con.execute("SELECT COUNT(*) FROM prices_dropped WHERE symbol = '^FTSE'").fetchone()[0]:
        f.append(f"^FTSE keeps {n} of {len(days)} rows")
    if not st["closed_dates"]:
        f.append("the closed day still closes for the other lines")
    if get_benchmark_return(con, "^FTSE", d, x, offset_days=1) != get_benchmark_return(raw, "^FTSE", d, x, offset_days=1):
        f.append("benchmark return changed")
    return f


def ram_failures():
    """RAM.BK, SET 2013 Q3: zero-volume rows at factor 0.1822 between traded rows at 0.8332. With T
    the oscillation filter deletes no traded row and the entry is the first traded row."""
    d = date(2013, 7, 1)
    days = list(weekdays(d, d + timedelta(days=11)))
    traded = {date(2013, 7, 1), date(2013, 7, 4), date(2013, 7, 9), date(2013, 7, 12)}
    rows = fillers(30, days)
    rows += [("RAM.BK", day, 83.32 if day in traded else 18.22, 100.0,
              5000.0 if day in traded else 0.0) for day in days]
    f = []
    con = cache(rows)
    clean_price_cache(con, set(), [d])
    out = remove_price_oscillations(con, verbose=False)
    left = con.execute("SELECT trade_epoch FROM prices_cache WHERE symbol = 'RAM.BK' ORDER BY 1").fetchall()
    if [r[0] for r in left] != sorted(ep(t) for t in traded) or out["rows_removed"]:
        f.append(f"RAM.BK after T: {len(left)} rows, filter removed {out['rows_removed']}")
    if get_prices(con, ["RAM.BK"], d, offset_days=1).get("RAM.BK") != 83.32:
        f.append("RAM.BK entry is its first traded row (07-04)")
    con = cache(rows)
    remove_price_oscillations(con, verbose=False)
    if get_prices(con, ["RAM.BK"], d, offset_days=1).get("RAM.BK") == 83.32:
        f.append("without T the entry should differ: the case would test nothing")
    return f


# ---------------------------------------------------------------- N: NVDR twins

TWIN_MAP = [("KBANK.BK", "TH0016010009"), ("KBANK-R.BK", "TH0016010R14"),     # both traded: ordinary wins
            ("BBL.BK", "TH0001010006"), ("BBL-R.BK", "TH0001010R14"),         # BBL.BK has no bar: stand-in
            ("SF.BK", "TH0123450002"), ("SF-R.BK", "TH0123451X15"),           # character 10 is not R
            ("U-R.BK", "TH9999990R10"), ("RABBIT.BK", "TH9999990009"),        # U.BK not in the leg
            ("XYZ.BK", "TH5555550001"), ("XYZ-R.BK", "TH7777770R12")]         # ISIN prefix differs


def twin_failures():
    con = duckdb.connect()
    con.execute("CREATE TABLE isin_map(symbol VARCHAR, isin VARCHAR, isActivelyTrading BOOLEAN, home_ccy BOOLEAN)")
    con.executemany("INSERT INTO isin_map VALUES (?, ?, TRUE, TRUE)", TWIN_MAP)
    con.execute("INSERT INTO isin_map VALUES ('KBANK.BK', 'TH0016010009', TRUE, TRUE)")   # duplicated row
    ranked = ["KBANK-R.BK", "KBANK.BK", "BBL-R.BK", "BBL.BK", "SF-R.BK", "SF.BK", "U-R.BK", "RABBIT.BK",
              "XYZ.BK", "XYZ-R.BK"] + [f"Z{i:02d}.BK" for i in range(11, 32)]
    con.execute("CREATE TABLE cands(symbol VARCHAR, score DOUBLE)")
    con.executemany("INSERT INTO cands VALUES (?, ?)", [(s, 100.0 - i) for i, s in enumerate(ranked)])
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE, volume DOUBLE)")
    con.executemany("INSERT INTO prices_cache VALUES (?, ?, 50, 50, 100)",
                    [(s, ep(date(2013, 1, 3))) for s in ranked if s != "BBL.BK"])
    f = []
    linked = mark_nvdr_twins(con)
    if linked != 2:
        f.append(f"{linked} NVDR lines linked, want 2 (KBANK-R, BBL-R)")
    d = date(2013, 1, 1)
    top = lambda twin: [r[0] for r in con.execute(
        f"SELECT symbol FROM ({isin_dedup_sql('SELECT symbol, score FROM cands', d, 1, 1.0, twin_key=twin)})"
        " ORDER BY score DESC, symbol LIMIT 30").fetchall()]
    on, off = top(True), top(False)
    if "KBANK-R.BK" in on or "KBANK.BK" not in on:
        f.append("KBANK.BK (ordinary) wins over its NVDR")
    if "BBL-R.BK" not in on or "BBL.BK" in on:
        f.append("BBL-R.BK stands in when BBL.BK has no bar")
    for pair in (("SF.BK", "SF-R.BK"), ("U-R.BK", "RABBIT.BK"), ("XYZ.BK", "XYZ-R.BK")):
        if not set(pair) <= set(on):
            f.append(f"{pair} keep their own keys")
    if "Z31.BK" not in on or "Z31.BK" in off:
        f.append("the collapsed twins free their slots for ranks 31 and 32")
    if not {"KBANK.BK", "KBANK-R.BK", "BBL-R.BK"} <= set(off):
        f.append("twin_key=False keeps both lines (the old key)")
    pairs = sorted(con.execute(nvdr_twins_sql("SELECT symbol, score FROM cands", d, 1, 1.0)).fetchall())
    if pairs != [("BBL-R.BK", "BBL.BK", True), ("KBANK.BK", "KBANK-R.BK", False)]:
        f.append(f"twin pairs {pairs}")
    dc = DataChecks("on")
    dc.twins(con, "SELECT symbol, score FROM cands WHERE score > ?", [0], d, 1, 1.0, on)
    got = sorted((e["symbol"], e["merged"], e["reason"]) for e in dc.events)
    if got != [("BBL-R.BK", "BBL.BK", "stand_in"), ("KBANK.BK", "KBANK-R.BK", "ordinary_first")]:
        f.append(f"twin events {got}")
    return f


# ---------------------------------------------------------------- M: market-cap check

# symbol, pf_raw, pf_splits, n_traded, u, eps, net income, shares -> want rule, divisor
CAP_CASES = [
    ("SOS", 750.0, None, 20, 1.9e-4, 124.0, 1.47e6, 593233.0, "cap_over_k", 50.0),   # k 50 disagrees with pf 750
    ("ZEST", 150.0, None, 20, 2.0e-5, -1.12, -11.407e6, 10.202e6, "cap_over_pf", 150.0),   # lowered, still out
    ("HAO", 25.0, None, 20, 1.6e-5, 10.0, 1e8, 1e8, "ineligible", None),   # k 10 disagrees with pf 25, u fails
    ("GRPN", 20.0, None, 20, 0.015, 1.0, 1e8, 1e8, "stands", None),
    ("CIM", 3.0, None, 20, 0.01, 0.275, 1e8, 1e8, "stands", None),
    ("THIN1", 30.0, None, 9, 1e-6, 1.0, 1e8, 1e8, "cap_over_pf", 30.0),    # under 10 traded bars: u unknown, lowered
    ("THIN8", 30.0, None, 9, 1e-6, 8.0, 1e8, 1e8, "cap_over_pf", 30.0),
    ("SPLIT", None, 40.0, 20, 1e-5, 1.0, 1e8, 1e8, "ineligible", None),    # no raw price: no divisor; strict, u fails
    ("NOPF", None, None, 20, 1e-6, 50.0, 1e8, 1e8, "stands", None),        # no pf: the cap stands
    ("LOWPF", 2.99, None, 20, 1e-6, 50.0, 1e8, 1e8, "stands", None),
    ("SMALLEPS", 30.0, None, 20, 0.01, 0.04, 1e8, 1e10, "stands", None),   # |eps| < 0.05: no k
    ("SMALLNI", 30.0, None, 20, 0.01, 5.0, 9e5, 1e8, "stands", None),      # |net income| < 1M: no k
    ("SIGNS", 30.0, None, 20, 0.01, -5.0, 1e8, 1e8, "stands", None),       # signs disagree: no k
    ("STILL", 10.0, None, 20, 1e-8, 1.0, 1e8, 1e8, "ineligible", None),    # 8038.T shape: fails on cap / 10 too
]


def cap_insert(con, rows, table="cap_inputs"):
    """Insert dict rows by column name; a column the table lacks (an older schema) is left out."""
    cols = {r[0] for r in con.execute(f"DESCRIBE {table}").fetchall()}
    for r in rows:
        keys = [k for k in r if k in cols]
        con.execute(f"INSERT INTO {table} ({', '.join(keys)}) VALUES ({', '.join('?' * len(keys))})",
                    [r[k] for k in keys])


def cap_rows(con):
    """cap_check as {symbol: row dict}."""
    cur = con.execute("SELECT * FROM cap_check")
    names = [c[0] for c in cur.description]
    return {r[0]: dict(zip(names, r)) for r in cur.fetchall()}


def cap_used_of(r):
    """The cap a floor reads for one cap_check row (cap_used_sql)."""
    div = r.get("cap_div", r.get("k_div"))
    return None if r["rule"] == "ineligible" else r["market_cap"] / (div or 1.0)


def cap_rule_failures():
    con = duckdb.connect()
    con.execute(CAP_INPUTS_DDL)
    cap = 2e9
    cap_insert(con, [{"symbol": s, "filing_epoch": 1000 + i, "market_cap": cap, "net_income": ni, "eps": eps,
                      "shares": sh, "n_bars": 20, "n_traded": nt, "turnover": u * cap, "pf_raw": pfr, "pf_splits": pfs,
                      "pf_cons": pfr or pfs, "pf_fwd": 1.0 if (pfr or pfs) else None}
                     for i, (s, pfr, pfs, nt, u, eps, ni, sh, _, _) in enumerate(CAP_CASES)])
    stats = apply_cap_rule(con)
    got = cap_rows(con)
    f = []
    for s, *_, rule, kd in CAP_CASES:
        r = got.get(s)
        div = r and r["cap_div"]
        if r is None or r["rule"] != rule or (kd is None) != (div is None) or (kd and abs(div - kd) > 0.1):
            f.append(f"{s}: {r and (r['rule'], div)}, want {rule} {kd}")
    if got["SPLIT"]["pf_source"] != "splits" or got["SOS"]["pf_source"] != "raw":
        f.append("pf_source")
    if stats != {"cap_rows_checked": len(CAP_CASES), "cap_rows_flagged": 7, "cap_unchecked": []}:
        f.append(f"stats {stats}")
    return f


def cap_source(epoch="BIGINT"):
    """FMP tables shaped like the server's, for SOS's FY2019 inputs as measured on the warehouse. The
    server types every dateEpoch UINTEGER; epoch="UINTEGER" builds them that way."""
    src = duckdb.connect()
    src.execute(f"CREATE TABLE key_metrics(symbol VARCHAR, period VARCHAR, date VARCHAR, dateEpoch {epoch},"
                " returnOnEquity DOUBLE, returnOnAssets DOUBLE, marketCap DOUBLE)")
    src.execute(f"CREATE TABLE income_statement(symbol VARCHAR, period VARCHAR, date VARCHAR, dateEpoch {epoch},"
                " revenue DOUBLE, netIncome DOUBLE, eps DOUBLE, weightedAverageShsOut DOUBLE, filingDate VARCHAR)")
    src.execute(f"CREATE TABLE stock_eod(symbol VARCHAR, date VARCHAR, dateEpoch {epoch}, adjClose DOUBLE, close DOUBLE,"
                " volume DOUBLE)")
    src.execute(f"CREATE TABLE stock_prices_non_split_adjusted_daily(symbol VARCHAR, date VARCHAR, dateEpoch {epoch},"
                " adjClose DOUBLE, volume DOUBLE)")
    src.execute(f"CREATE TABLE splits_calendar(symbol VARCHAR, date VARCHAR, dateEpoch {epoch}, numerator DOUBLE,"
                " denominator DOUBLE)")
    return src


def cap_sql_failures():
    """cap_check_sql on a local copy: SOS FY2019 gives pf 750 and k 50; 20 of 30 bars; median of traded."""
    src = cap_source()
    fy = date(2019, 12, 31)
    src.execute("INSERT INTO key_metrics VALUES ('SOS', 'FY', '2019-12-31', ?, 0.29, 0.1, 1641773434.5)", [ep(fy)])
    src.execute("INSERT INTO key_metrics VALUES ('SOS', 'FY', '2019-12-31', ?, 0.29, 0.1, 1.0e9)", [ep(fy)])  # dup row
    src.execute("INSERT INTO income_statement VALUES ('SOS', 'FY', '2019-12-31', ?, 1, 1470000, 124, 593233,"
                " '2020-06-15')", [ep(fy)])
    days = [fy - timedelta(days=k) for k in range(30)]
    vols = [0.0 if k in (1, 3) else (329.8 if k % 2 else 112.0) for k in range(30)]
    for day, vol in zip(days, vols):
        src.execute("INSERT INTO stock_eod VALUES ('SOS', ?, ?, 2767.5, 2767.5, ?)", [day.isoformat(), ep(day), vol])
        src.execute("INSERT INTO stock_prices_non_split_adjusted_daily VALUES ('SOS', ?, ?, 3.69, 1)",
                    [day.isoformat(), ep(day)])
    src.execute("INSERT INTO splits_calendar VALUES ('SOS', '2020-08-01', ?, 1, 15)", [ep(date(2020, 8, 1))])
    # a period end on a lookback-block boundary still sees the 20 bars before it
    look = DATA_CHECKS_V1["cap"]["lookback_days"] * 86400
    fe2 = (ep(date(2015, 6, 1)) // look) * look
    src.execute("INSERT INTO key_metrics VALUES ('EDGE', 'FY', 'x', ?, 0.2, 0.1, 5e9)", [fe2])
    for k in range(25):
        e2 = fe2 - 86400 * k
        src.execute("INSERT INTO stock_eod VALUES ('EDGE', ?, ?, 10, 10, 1e6)", [du.utc_date(e2).isoformat(), e2])
    rows = src.execute(cap_check_sql("symbol IN ('SOS', 'EDGE')", 1e9, [("2015-02-01", "2015-06-01"),
                                                                          ("2019-11-16", "2019-12-31")])).fetchall()
    got = {r[0]: r for r in rows}
    f = []
    s = got.get("SOS")
    if s is None or s[2] != 1641773434.5 or s[6] != 20 or s[7] != 18 or s[9] != 750.0 or s[10] != 15.0:
        f.append(f"SOS inputs {s}")
    elif abs(s[5] * s[4] / s[3] - 50.04) > 0.01 or \
            abs(s[8] - statistics.median(v * 2767.5 for v in vols[:20] if v > 0)) > 1e-6:
        f.append(f"SOS k or median turnover {s}")
    if got.get("EDGE") is None or got["EDGE"][6] != 20:
        f.append(f"EDGE bars {got.get('EDGE')}")
    # duplicate (symbol, date) rows count once: an exact copy, and an added zero-volume copy
    for s in ("CLEAN", "DUPT", "DUPZ"):
        src.execute("INSERT INTO key_metrics VALUES (?, 'FY', '2019-12-31', ?, 0.2, 0.1, 1e10)", [s, ep(fy)])
    for k, day in enumerate(days):
        vol = 1e4 * (k + 1)   # turnover grows with age, so a window cut short lowers the median
        for s, extra in (("CLEAN", []), ("DUPT", [vol]), ("DUPZ", [0.0])):
            for v in [vol] + extra:
                src.execute("INSERT INTO stock_eod VALUES (?, ?, ?, 10, 10, ?)", [s, day.isoformat(), ep(day), v])
    rows = src.execute(cap_check_sql("symbol IN ('CLEAN', 'DUPT', 'DUPZ')", 1e9,
                                     [("2019-11-16", "2019-12-31")])).fetchall()
    got = {r[0]: (r[6], r[7], r[8]) for r in rows}
    want = (20, 20, statistics.median(1e5 * (k + 1) for k in range(20)))
    for s in ("CLEAN", "DUPT", "DUPZ"):
        if got.get(s) != want:
            f.append(f"{s} (n_bars, n_traded, turnover) {got.get(s)}, want {want}")
    return f


def m_uint_epoch_failures():
    """cap_check_sql on tables typed as the server types them: every dateEpoch UINTEGER, where a
    subtraction below 0 overflows. splits_calendar holds 26 records at dateEpoch 0 (NYSE and NASDAQ,
    1970 to 1973: JNJ, PG, GE, MMM among them), and both US legs failed on them. EPOCH0 (JNJ's shape):
    a 3:1 dated 1970-05-18 at epoch 0, then 2:1s in 2001 and 2006; FY2004 reads the 2006 record alone
    (pf_splits 0.5, pf_fwd 2). EARLY: an FY row 5 days after epoch 0, so its lookback starts before 0;
    the 2001 and 2006 records give pf_fwd 4. The epochs come back BIGINT."""
    src = cap_source("UINTEGER")
    fy = date(2004, 12, 31)
    src.execute("INSERT INTO key_metrics VALUES ('EPOCH0', 'FY', '2004-12-31', ?, 0.2, 0.1, 2e11)", [ep(fy)])
    src.execute("INSERT INTO income_statement VALUES ('EPOCH0', 'FY', '2004-12-31', ?, 1, 8e9, 2.8, 2.97e9,"
                " '2005-02-20')", [ep(fy)])
    src.execute("INSERT INTO key_metrics VALUES ('EARLY', 'FY', '1970-01-06', ?, 0.2, 0.1, 2e9)", [5 * 86400])
    for s in ("EPOCH0", "EARLY"):
        src.execute("INSERT INTO splits_calendar VALUES (?, '1970-05-18', 0, 3, 1)", [s])
        for d in (date(2001, 6, 13), date(2006, 5, 1)):
            src.execute("INSERT INTO splits_calendar VALUES (?, ?, ?, 2, 1)", [s, d.isoformat(), ep(d)])
    try:
        cur = src.execute(cap_check_sql("symbol IN ('EPOCH0', 'EARLY')", 1e9, [("1969-11-01", "2004-12-31")]))
    except duckdb.Error as e:
        return [f"cap_check_sql on UINTEGER epochs: {type(e).__name__}: {str(e)[:160]}"]
    names = [c[0] for c in cur.description]
    got = {r[0]: dict(zip(names, r)) for r in cur.fetchall()}
    f = []
    close = lambda a, b: a is not None and abs(a / b - 1) < 1e-9
    e0, early = got.get("EPOCH0"), got.get("EARLY")
    if e0 is None or not (close(e0["pf_splits"], 0.5) and close(e0["pf_fwd"], 2.0)
                          and e0["next_split"] == ep(date(2006, 5, 1))):
        f.append(f"EPOCH0 FY2004 {e0}, want pf_splits 0.5, pf_fwd 2 and the 2006 record next")
    if early is None or not close(early["pf_fwd"], 4.0) or early["filing_epoch"] != 5 * 86400:
        f.append(f"EARLY {early}, want pf_fwd 4 at its FY 5 days after epoch 0")
    types = {r[0]: r[1] for r in src.execute(
        "DESCRIBE " + cap_check_sql("symbol IN ('EPOCH0')", 1e9, [("2004-11-01", "2004-12-31")])).fetchall()}
    if (types.get("filing_epoch"), types.get("next_split")) != ("BIGINT", "BIGINT"):
        f.append(f"filing_epoch {types.get('filing_epoch')}, next_split {types.get('next_split')}: want BIGINT")
    return f


def cap_sql_roe_failures():
    """cap_check_sql reads only the FY rows with a returnOnEquity by default, as the topics ranking on ROE fetch
    their metrics, and every FY row over the floor with require_roe=False, as 52-week-high's metrics keep them."""
    src = cap_source()
    fy = date(2019, 12, 31)
    for s, roe in (("ROE", 0.29), ("NOROE", None)):
        src.execute("INSERT INTO key_metrics VALUES (?, 'FY', '2019-12-31', ?, ?, 0.1, 5e9)", [s, ep(fy), roe])
    got = {flag: [r[0] for r in src.execute(cap_check_sql("symbol IN ('ROE', 'NOROE')", 1e9, [("2019-11-16", "2019-12-31")],
                                                          require_roe=flag)).fetchall()] for flag in (True, False)}
    want = {True: ["ROE"], False: ["NOROE", "ROE"]}
    return [] if got == want else [f"rows read {got}, want {want}"]


def cap_sql_identity_failures(base_sql, new_sql=cap_check_sql):
    """cap_check_sql's default text is base_sql's (CAP_SQL_BASE's), so a topic that passes no require_roe sends the
    query it sent before: on dc-1's and dc-3's rules, a leg filter and none, a floor of 0 and two ranges or none."""
    f = []
    for cfg in (DATA_CHECKS_V1, du.DATA_CHECKS_V3):
        for args in (("symbol IN ('SOS')", 1e9, [("2019-11-16", "2019-12-31")]),
                     ("1=1", 1e11, [("2004-11-01", "2004-12-31"), ("2010-01-01", "2010-03-31")]),
                     ("symbol IN (SELECT symbol FROM profile WHERE exchange IN ('SET'))", 0, [])):
            if new_sql(*args, cfg) != base_sql(*args, cfg):
                f.append(f"cap_check_sql{args[:2]} on {cfg['version']} differs from {CAP_SQL_BASE}'s")
    return f


def delev_cap_con(with_check=True):
    """deleveraging's screen inputs: 12 clean names, SOS (k branch) and ZEST (turnover branch)."""
    mod = load_topic("deleveraging")
    con = duckdb.connect()
    con.execute("CREATE TABLE ratios_cache(symbol VARCHAR, debtToEquityRatio DOUBLE, filing_epoch BIGINT, period VARCHAR,"
                " reportedCurrency VARCHAR)")
    con.execute("CREATE TABLE metrics_cache(symbol VARCHAR, returnOnEquity DOUBLE, marketCap DOUBLE, filing_epoch BIGINT,"
                " period VARCHAR)")
    con.execute("CREATE TABLE isin_map(symbol VARCHAR, isin VARCHAR, isActivelyTrading BOOLEAN, home_ccy BOOLEAN)")
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE, volume DOUBLE)")
    names = [f"N{i:02d}" for i in range(12)] + ["SOS", "ZEST"]
    for s in names:
        for y, de in ((2018, 0.5), (2019, 0.3)):
            con.execute("INSERT INTO ratios_cache VALUES (?, ?, ?, 'FY', 'USD')", [s, de, ep(date(y, 12, 31))])
            con.execute("INSERT INTO metrics_cache VALUES (?, 0.2, 5e9, ?, 'FY')", [s, ep(date(y, 12, 31))])
        con.execute("INSERT INTO isin_map VALUES (?, ?, TRUE, TRUE)", [s, f"US00000{s:0>5}"])
        con.execute("INSERT INTO prices_cache VALUES (?, ?, 20, 20, 1000)", [s, ep(date(2020, 4, 2))])
    mark_nvdr_twins(con)
    con.execute(CAP_INPUTS_DDL)
    if with_check:   # distinct caps: lines with the same FY cap pool their turnover (share classes)
        cap_insert(con, [{"symbol": s, "filing_epoch": ep(date(2019, 12, 31)), "market_cap": cap, "net_income": ni,
                          "eps": eps, "shares": sh, "n_bars": 20, "n_traded": nt, "turnover": u * cap, "pf_raw": pfr,
                          "pf_cons": pfr, "pf_fwd": 1.0}
                         for s, cap, pfr, nt, u, eps, ni, sh in (
                             ("SOS", 5e9, 750.0, 20, 1.9e-4, 124.0, 1.47e6, 593233.0),
                             ("ZEST", 5.1e9, 150.0, 20, 2.0e-5, -1.12, -11.407e6, 10.202e6))])
    apply_cap_rule(con)
    return mod, con


def cyc_cap_con(with_check=True):
    """cyclical-timing's signal and screen inputs, the same 14 names."""
    mod = load_topic("cyclical-timing")
    _, con = delev_cap_con(with_check)
    con.execute("CREATE TABLE revenue_cache(symbol VARCHAR, revenue DOUBLE, filing_epoch BIGINT, period VARCHAR,"
                " reportedCurrency VARCHAR)")
    con.execute("CREATE TABLE profile_cache(symbol VARCHAR, sector VARCHAR, exchange VARCHAR, market_cap DOUBLE)")
    for s in [r[0] for r in con.execute("SELECT DISTINCT symbol FROM ratios_cache").fetchall()]:
        for y, rev in ((2018, 100.0), (2019, 110.0)):
            con.execute("INSERT INTO revenue_cache VALUES (?, ?, ?, 'FY', 'USD')", [s, rev, ep(date(y, 12, 31))])
        con.execute("INSERT INTO profile_cache VALUES (?, 'Industrials', 'NYSE', 5e9)", [s])
    con.execute("UPDATE prices_cache SET trade_epoch = ?", [ep(date(2020, 7, 2))])
    return mod, con


def def_cap_con(with_check=True):
    """defensive-quality's screen inputs, the same 14 names, each yielding 3% with agreeing dividends paid."""
    mod = load_topic("defensive-quality")
    _, con = delev_cap_con(with_check)
    for col, typ in (("operatingProfitMargin", "DOUBLE"), ("dividendYield", "DOUBLE")):
        con.execute(f"ALTER TABLE ratios_cache ADD COLUMN {col} {typ}")
    con.execute("UPDATE ratios_cache SET operatingProfitMargin = 0.2, dividendYield = 0.03, reportedCurrency = 'USD'")
    con.execute("CREATE TABLE sector_map(symbol VARCHAR, sector VARCHAR, exchange VARCHAR)")
    con.execute("CREATE TABLE line_ccy(symbol VARCHAR, currency VARCHAR)")
    con.execute(du.PAID_CACHE_DDL)
    for s, fe in con.execute("SELECT DISTINCT symbol, filing_epoch FROM ratios_cache").fetchall():
        con.execute("INSERT INTO paid_cache VALUES (?, ?, -1.5e8, 'USD')", [s, fe])
    con.execute("INSERT INTO sector_map SELECT DISTINCT symbol, 'Utilities', 'NYSE' FROM ratios_cache")
    con.execute("INSERT INTO line_ccy SELECT DISTINCT symbol, 'USD' FROM ratios_cache")
    con.execute("UPDATE prices_cache SET trade_epoch = ?", [ep(date(2020, 7, 2))])
    return mod, con


def ag_cap_con(with_check=True):
    """asset growth's screen inputs, the same 14 names in its universe, FY2019's total assets 5% over FY2018's."""
    mod = load_topic("asset-growth")
    _, con = delev_cap_con(with_check)
    con.execute("ALTER TABLE metrics_cache ADD COLUMN returnOnAssets DOUBLE")
    con.execute("UPDATE metrics_cache SET returnOnAssets = 0.1")
    con.execute("ALTER TABLE ratios_cache ADD COLUMN operatingProfitMargin DOUBLE")
    con.execute("UPDATE ratios_cache SET operatingProfitMargin = 0.2")
    con.execute("CREATE TABLE balance_cache(symbol VARCHAR, totalAssets DOUBLE, filing_epoch BIGINT, period VARCHAR,"
                " reportedCurrency VARCHAR)")
    con.execute("INSERT INTO balance_cache SELECT symbol, CASE WHEN filing_epoch = ? THEN 1050.0 ELSE 1000.0 END,"
                " filing_epoch, 'FY', 'USD' FROM ratios_cache", [ep(date(2019, 12, 31))])
    con.execute("CREATE TABLE universe(symbol VARCHAR)")
    con.execute("INSERT INTO universe SELECT DISTINCT symbol FROM ratios_cache")
    con.execute("UPDATE prices_cache SET trade_epoch = ?", [ep(date(2020, 7, 2))])
    return mod, con


def public_after_90_days(con):
    """Dates each FY cache as LagRule.load does (avail_epoch), 90 days after its period end."""
    from lag_fixture import readable_after   # lag_fixture imports this file
    tables = con.execute("SELECT table_name FROM information_schema.tables WHERE table_name IN ('ratios_cache',"
                         " 'metrics_cache', 'revenue_cache', 'balance_cache')").fetchall()
    readable_after(con, [t for (t,) in tables], 90)


def cap_screen_failures(with_check=True):
    """Check M at every floor: SOS (cap / 50 = 100M) and ZEST (ineligible) leave deleveraging's screen,
    cyclical-timing's signal and its screen, defensive-quality's screen and asset growth's. With cap_check
    empty they pass: the mutant. A line with no year before is no event of deleveraging's or cyclical-timing's: SOS
    with its year before in EUR leaves ZEST's alone."""
    f = []
    for con_of, table, d in ((delev_cap_con, "ratios_cache", date(2020, 4, 1)), (cyc_cap_con, "revenue_cache", date(2020, 7, 1))):
        mod, con = con_of(with_check)
        con.execute(f"UPDATE {table} SET reportedCurrency = 'EUR' WHERE symbol = 'SOS' AND filing_epoch = ?", [ep(date(2018, 12, 31))])
        public_after_90_days(con)
        dc = DataChecks("on")
        getattr(mod, "select", mod.screen_stocks)(con, d, 1e9, offset_days=1, dc=dc)
        if {e["symbol"] for e in dc.events if e["check"] in ("cap", "signal_cap")} != {"ZEST"}:
            f.append(f"{table}: cap events with SOS unpaired {[(e['check'], e['symbol']) for e in dc.events]}")
    for label, con_of, d in (("deleveraging", delev_cap_con, date(2020, 4, 1)),
                             ("defensive", def_cap_con, date(2020, 7, 1)),
                             ("asset growth", ag_cap_con, date(2020, 7, 1))):
        mod, con = con_of(with_check)
        public_after_90_days(con)
        dc = DataChecks("on")
        got = {r[0] for r in mod.screen_stocks(con, d, 1e9, offset_days=1, dc=dc)}
        if got & {"SOS", "ZEST"} or len(got) != 12:
            f.append(f"{label} screen holds {sorted(got)}")
        caps = sorted((e["symbol"], e["rule"]) for e in dc.events if e["check"] == "cap")
        if caps != [("SOS", "cap_over_k"), ("ZEST", "cap_over_pf")]:
            f.append(f"{label} cap events {caps}")
    mod, con = cyc_cap_con(with_check)
    public_after_90_days(con)
    dc = DataChecks("on")
    _, _, n_sig = mod.compute_expansion_signal(con, date(2020, 7, 1), 1e9, dc=dc)
    if n_sig != 12:
        f.append(f"cyclical signal counts {n_sig} names, want 12")
    got = {s for s, _, _ in mod.screen_stocks(con, date(2020, 7, 1), 1e9, offset_days=1, dc=dc)}
    if got & {"SOS", "ZEST"} or len(got) != 12:
        f.append(f"cyclical screen holds {sorted(got)}")
    kinds = sorted((e["check"], e["symbol"]) for e in dc.events if e["check"] in ("cap", "signal_cap"))
    if kinds != [("cap", "SOS"), ("cap", "ZEST"), ("signal_cap", "SOS"), ("signal_cap", "ZEST")]:
        f.append(f"cyclical cap events {kinds}")
    return f


# ---------------------------------------------------------------- cases from the same-day runs

def cap_case(rows, by_fy=False):
    """apply_cap_rule on dict rows (period end defaults to 1000, n_bars to 20); {symbol: cap_check row},
    or {(symbol, filing_epoch): row} with by_fy."""
    con = duckdb.connect()
    con.execute(CAP_INPUTS_DDL)
    cap_insert(con, [{"filing_epoch": 1000, "n_bars": 20, **r} for r in rows])
    apply_cap_rule(con)
    if not by_fy:
        return cap_rows(con)
    cur = con.execute("SELECT * FROM cap_check")
    names = [c[0] for c in cur.description]
    return {(r[0], r[1]): dict(zip(names, r)) for r in cur.fetchall()}


def m1_failures():
    """7211.T Mitsubishi Motors FY2003: k 10.03 (the 2013 1:10 consolidation, EPS restated, shares not)
    agrees with pf 10, so the cap lowers to cap / k first and u reads 7.80e-4 on 404.9bn, not 7.77e-5
    on FMP's 4.06T: cap_over_k, over the 100bn floor. HAO FY2024 (k 10 against pf 25) and SOS FY2019
    (k 50 against pf 750) disagree with pf and keep turnover-then-k: both stay out."""
    cap = 4.0623e12
    got = cap_case([
        {"symbol": "7211.T", "market_cap": cap, "shares": 1.488016e9, "eps": 251.85, "net_income": 37.361e9,
         "n_traded": 20, "turnover": 7.77e-5 * cap, "pf_splits": 10.0, "pf_cons": 10.0, "pf_fwd": 1.0},
        {"symbol": "HAO", "market_cap": 2.01e11, "shares": 1e8, "eps": 10.04, "net_income": 1e8, "n_traded": 20,
         "turnover": 1.56e-5 * 2.01e11, "pf_raw": 25.0, "pf_splits": 6.4e4, "pf_cons": 6.4e4, "pf_fwd": 1.0},
        {"symbol": "SOS", "market_cap": 1.64e9, "shares": 593233.0, "eps": 124.0, "net_income": 1.47e6, "n_traded": 20,
         "turnover": 1.08e-4 * 1.64e9, "pf_raw": 750.0, "pf_splits": 50.0, "pf_cons": 50.0, "pf_fwd": 1.0}])
    f = []
    r = got["7211.T"]
    used = cap_used_of(r)
    if r["rule"] != "cap_over_k" or used is None or abs(used / 1e9 - 404.9) > 0.5:
        f.append(f"7211.T FY2003: {r['rule']}, cap_used {used}, want cap_over_k 404.9bn (over the 100bn floor)")
    for s, floor in (("HAO", 1e9), ("SOS", 1e9)):
        u = cap_used_of(got[s])
        if u is not None and u > floor:
            f.append(f"{s} must stay out: {got[s]['rule']} cap_used {u}")
    return f


def k_guard_failures():
    """4541.T Nichi-Iko FY2011 (k 132 from 5.09bn fixed shares against EPS 101.54): its only later split
    is the 1:70,384,700 delisting record, which FMP's prices do not carry. cap_check_sql leaves an event
    past split_max out, so no pf opens the gate, k is never read and FMP's 161bn stands (true about
    104bn, over the 100bn floor). Before, the record gave pf 7.0e7 and u 8.96e-5 made it ineligible.
    The control, 7211.T, keeps its 1:10 (pf 10)."""
    src = cap_source()
    fy, cap = date(2011, 11, 30), 161.064e9
    src.execute("INSERT INTO key_metrics VALUES ('4541.T', 'FY', ?, ?, 0.1, 0.05, ?)", [fy.isoformat(), ep(fy), cap])
    src.execute("INSERT INTO income_statement VALUES ('4541.T', 'FY', ?, ?, 1, 3908009000, 101.54, 5088921000, ?)",
                [fy.isoformat(), ep(fy), (fy + timedelta(days=60)).isoformat()])
    for k in range(25):
        day = fy - timedelta(days=k)
        src.execute("INSERT INTO stock_eod VALUES ('4541.T', ?, ?, 31.65, 31.65, ?)",
                    [day.isoformat(), ep(day), 8.96e-5 * cap / 31.65])
    src.execute("INSERT INTO splits_calendar VALUES ('4541.T', '2023-03-29', ?, 1, 70384700)", [ep(date(2023, 3, 29))])
    fy2 = date(2003, 3, 31)
    src.execute("INSERT INTO key_metrics VALUES ('7211.T', 'FY', ?, ?, 0.1, 0.05, 4.0623e12)", [fy2.isoformat(), ep(fy2)])
    src.execute("INSERT INTO splits_calendar VALUES ('7211.T', '2013-07-29', ?, 1, 10)", [ep(date(2013, 7, 29))])
    cur = src.execute(cap_check_sql("symbol IN ('4541.T', '7211.T')", 1e11, [("2011-10-01", "2011-11-30")]))
    names = [c[0] for c in cur.description]
    rows = [dict(zip(names, r)) for r in cur.fetchall()]
    by = {r["symbol"]: r for r in rows}
    f = []
    if by["4541.T"]["pf_splits"] is not None:
        f.append(f"4541.T pf_splits {by['4541.T']['pf_splits']}: the delisting record must not count")
    if abs((by["7211.T"]["pf_splits"] or 0) - 10.0) > 1e-9:
        f.append(f"7211.T pf_splits {by['7211.T']['pf_splits']}, want 10")
    got = cap_case(rows)
    used = cap_used_of(got["4541.T"])
    if used is None or used < 1e11:
        f.append(f"4541.T FY2011: {got['4541.T']['rule']}, cap_used {used}, want FMP's 161bn to stand")
    return f


def m2_failures():
    """Turnover over the lines that carry one FY cap, and a failing cap lowered instead of excluded.
    0653.HK Bonjour FY2011 to FY2013 (pf_raw 16.5, u 2.9e-5 to 6.9e-5) lower to their as-traded caps
    4.53bn, 3.68bn, 6.58bn, over the HK$2bn floor; 1124.HK FY2008 (pf_raw 9.0) to 3.43bn. BBD-A.TO
    FY2001, ERIC-A.ST FY2006 and 02826K.KS FY2014 are thin classes on a real cap: their sibling's
    turnover clears the test and the cap stands (028260.KS listed in December 2014, 9 traded bars). The
    exclusions stay out: ZEST FY2018 lowers to 12m, HAO FY2024 stays ineligible, and the 8038.T shape
    (u 1e-8, which fails on the lowered cap as well) stays ineligible."""
    rows = []
    for s, fe, cap, raw, u in (("0653.HK", 2011, 74757082700.12, 1.31, 2.93e-5),
                               ("0653.HK", 2012, 60703067050.92, 1.07, 6.87e-5),
                               ("0653.HK", 2013, 108693025442.12, 1.86, 6.02e-5)):
        shares = cap / (raw * 16.5)   # a cap of shares x close, close = 16.5 x raw
        rows.append({"symbol": f"{s}/{fe}", "filing_epoch": fe, "market_cap": cap, "shares": shares,
                     "eps": 0.0685, "net_income": 0.0685 * shares, "n_traded": 20, "turnover": u * cap,
                     "pf_raw": 16.5, "pf_splits": 545.45, "pf_cons": 600.0, "pf_fwd": 1.0})
    cap = 30901836139.2
    rows.append({"symbol": "1124.HK", "filing_epoch": 2008, "market_cap": cap, "shares": 2641182576.0, "eps": 0.0442,
                 "net_income": 364694000.0, "n_traded": 20, "turnover": 4.57e-5 * cap, "pf_raw": 9.0, "pf_splits": 8.985,
                 "pf_cons": 10.0, "pf_fwd": 1.0})
    for a, b, fe, cap, ua, ub, nb, pf in (("BBD-A.TO", "BBD-B.TO", 2001, 22815626902.7175, 4.68e-5, 3.04e-3, 20, 25.0),
                                          ("ERIC-A.ST", "ERIC-B.ST", 2006, 447.562e9, 1.17e-5, 7.62e-3, 18, 5.0),
                                          ("02826K.KS", "028260.KS", 2014, 16552833502000.0, 1.78e-5, 0.0356, 9, 3.17)):
        # each pair shares its FY cap in a later year too: one shared FY alone does not make siblings
        for f, c in ((fe, cap), (fe + 1, cap * 1.1)):
            rows.append({"symbol": a, "filing_epoch": f, "market_cap": c, "n_traded": 20, "turnover": ua * c,
                         "pf_splits": pf, "pf_cons": pf, "pf_fwd": 1.0})
            rows.append({"symbol": b, "filing_epoch": f, "market_cap": c, "n_traded": nb, "turnover": ub * c,
                         "pf_raw": 1.0 if b == "028260.KS" else pf, "pf_splits": pf, "pf_cons": pf, "pf_fwd": 1.0})
    rows.append({"symbol": "ZEST", "filing_epoch": 2018, "market_cap": 1.82e9, "shares": 10.202e6, "eps": -1.12,
                 "net_income": -11.407e6, "n_traded": 20, "turnover": 7.49e-5 * 1.82e9, "pf_raw": 150.0,
                 "pf_splits": 150.0, "pf_cons": 150.0, "pf_fwd": 1.0})
    rows.append({"symbol": "HAO", "filing_epoch": 2024, "market_cap": 2.01e11, "shares": 1e8, "eps": 10.04,
                 "net_income": 1e8, "n_traded": 20, "turnover": 1.56e-5 * 2.01e11, "pf_raw": 25.0, "pf_splits": 6.4e4,
                 "pf_cons": 6.4e4, "pf_fwd": 1.0})
    rows.append({"symbol": "8038.T", "filing_epoch": 2006, "market_cap": 1.8e16, "shares": 1e9, "eps": 1.0,
                 "net_income": 1e9, "n_traded": 19, "turnover": 3.92e-9 * 1.8e16, "pf_raw": 10.0, "pf_splits": 10.0,
                 "pf_cons": 10.0, "pf_fwd": 1.0})
    by = cap_case(rows, by_fy=True)
    got = {s: r for (s, _), r in by.items()}
    f = []
    for s, want, floor in (("0653.HK/2011", 4.53e9, 2e9), ("0653.HK/2012", 3.68e9, 2e9), ("0653.HK/2013", 6.58e9, 2e9),
                           ("1124.HK", 3.43e9, 2e9)):
        used = cap_used_of(got[s])
        if used is None or abs(used / want - 1) > 0.01 or used <= floor:
            f.append(f"{s}: {got[s]['rule']} cap_used {used}, want about {want / 1e9:.2f}bn (over {floor / 1e9:.0f}bn)")
    for s, fe in (("BBD-A.TO", 2001), ("ERIC-A.ST", 2006), ("02826K.KS", 2014)):
        r = by[(s, fe)]
        if r["rule"] != "stands" or r.get("lines") != 2:
            f.append(f"{s}: {r['rule']} over {r.get('lines')} lines, want the cap to stand on its sibling's turnover")
    for s, floor in (("ZEST", 1e9), ("HAO", 1e9), ("8038.T", 1e11)):
        used = cap_used_of(got[s])
        if used is not None and used > floor:
            f.append(f"{s} must stay out: {got[s]['rule']} cap_used {used}")
    if got["8038.T"]["rule"] != "ineligible" or got["HAO"]["rule"] != "ineligible":
        f.append(f"8038.T {got['8038.T']['rule']}, HAO {got['HAO']['rule']}: both stay ineligible")
    return f


def m3_failures():
    """Inflations the pf gate could not see. Bonjour FY2007, FY2008: forward and reverse splits net out
    to pf_raw 1.375 while the later consolidations multiply to 600, so the gate opens, u fails and
    the cap lowers by pf x the forward splits FMP's FY share count was restated for (the 2010 6:1 and
    2:1: 1.375 x 12 = 16.5) to 0.39bn and 0.63bn, under the floor (the 2008 and 2009 holdings leave).
    FY2009 lowers the same way to 2.32bn and stays (the 2010 holding): the divisor is not the 600
    product. CETX FY2016 (3 traded bars) and PIXY FY2018 (none) have no u: with pf >= 3 the cap lowers
    by pf. TOPS FY2004 has bars but no raw close; its FY2006 row has one (pf_raw 4.54e13) with no split
    record between the two period ends, so FY2004 reads that price factor ('raw_fy') and lowers too."""
    rows = []
    for fe, cap, u in ((2007, 6468811877.0, 6.12e-5), (2008, 10321654150.5, 3.68e-5), (2009, 38230217471.74, 6.02e-5)):
        rows.append({"symbol": "0653.HK", "filing_epoch": fe, "market_cap": cap, "shares": 3.1e9, "eps": 0.0424,
                     "net_income": 0.0424 * 3.1e9, "n_traded": 20, "turnover": u * cap, "pf_raw": 1.375,
                     "pf_splits": 45.45, "pf_cons": 600.0, "pf_fwd": 12.0, "sh_restated": 12.0, "sh_step": 1.0})
    for s, fe, cap, nt, pfr, pfs in (("CETX", 2016, 59.4e9, 3, 2.52e5, 2.06e3),
                                     ("TOPS", 2004, 6.49e16, 0, None, 4.54e13),
                                     ("TOPS", 2006, 2.15e16, 0, 4.54e13, 4.54e13),
                                     ("PIXY", 2016, 1.44e9, 0, 3.46e7, 1.44e6)):
        rows.append({"symbol": s, "filing_epoch": fe, "market_cap": cap, "shares": 1e6, "eps": 1.0, "net_income": 1e6,
                     "n_traded": nt, "turnover": 0.0 if nt else None, "pf_raw": pfr, "pf_splits": pfs,
                     "pf_cons": pfs, "pf_fwd": 1.0, "next_split": 3000})
    by = cap_case(rows, by_fy=True)
    got = {f"0653.HK/{fe}": by[("0653.HK", fe)] for fe in (2007, 2008, 2009)}
    got.update({s: by[(s, fe)] for s, fe in (("CETX", 2016), ("TOPS", 2004), ("PIXY", 2016))})
    f = []
    if got["TOPS"]["pf_source"] != "raw_fy" or got["TOPS"]["pf"] != 4.54e13:
        f.append(f"TOPS FY2004 price factor {got['TOPS']['pf']} from {got['TOPS']['pf_source']}, want FY2006's 4.54e13")
    for s, want_in in (("0653.HK/2007", False), ("0653.HK/2008", False), ("0653.HK/2009", True)):
        used = cap_used_of(got[s])
        if (used is not None and used > 2e9) != want_in:
            f.append(f"Bonjour {s[-4:]}: {got[s]['rule']} cap_used {used}, want {'in' if want_in else 'out'} at the 2bn floor")
    if abs(cap_used_of(got["0653.HK/2008"]) - 10321654150.5 / 16.5) > 1e3:
        f.append(f"Bonjour 2008 divisor {got['0653.HK/2008'].get('cap_div')}, want 16.5")
    for s in ("CETX", "TOPS", "PIXY"):
        used = cap_used_of(got[s])
        if used is None or used > 1e9 or got[s]["rule"] != "cap_over_pf":
            f.append(f"{s}: {got[s]['rule']} cap_used {used}, want cap_over_pf under the $1bn floor")
    return f


def m_class_fy_failures():
    """Two unrelated companies can carry one identical FY cap: 1789.HK (AK Medical) and 1935.HK (JH
    Educational) share only FY2016's 2,362,800,000. Lines are share classes only when they share an
    identical cap in min_shared_fy (2) FYs or more, so 1935.HK's turnover is its own (crafted here: pf
    4, u 2e-5 against 1789.HK's 5e-3). Before, the pair pooled and 1935.HK stood on 1789.HK's trading;
    now it is read alone, fails on cap / 4 as well and is ineligible. ELUX-A/B, sharing two FYs, pool."""
    cap = 2362800000.0
    rows = [{"symbol": "1935.HK", "filing_epoch": 2016, "market_cap": cap, "n_traded": 20, "turnover": 2e-5 * cap,
             "pf_raw": 4.0, "pf_splits": 4.0, "pf_cons": 4.0, "pf_fwd": 1.0},
            {"symbol": "1789.HK", "filing_epoch": 2016, "market_cap": cap, "n_traded": 20, "turnover": 5e-3 * cap,
             "pf_raw": 1.0},
            {"symbol": "1789.HK", "filing_epoch": 2017, "market_cap": 5.1e9, "n_traded": 20, "turnover": 5e-3 * 5.1e9,
             "pf_raw": 1.0}]
    for fe, cap2 in ((2005, 27.529e9), (2006, 36.204e9)):
        rows += [{"symbol": "ELUX-A.ST", "filing_epoch": fe, "market_cap": cap2, "n_traded": 20,
                  "turnover": 2e-5 * cap2, "pf_raw": 4.0, "pf_splits": 4.0, "pf_cons": 4.0, "pf_fwd": 1.0},
                 {"symbol": "ELUX-B.ST", "filing_epoch": fe, "market_cap": cap2, "n_traded": 20,
                  "turnover": 5e-3 * cap2, "pf_raw": 4.0, "pf_splits": 4.0, "pf_cons": 4.0, "pf_fwd": 1.0}]
    by = cap_case(rows, by_fy=True)
    f = []
    r = by[("1935.HK", 2016)]
    if r["lines"] != 1 or r["rule"] != "ineligible":
        f.append(f"1935.HK FY2016: {r['rule']} over {r['lines']} lines, want its own turnover (1 line): ineligible")
    r = by[("ELUX-A.ST", 2006)]
    if r["lines"] != 2 or r["rule"] != "stands":
        f.append(f"ELUX-A.ST FY2006: {r['rule']} over {r['lines']} lines, want 2 lines (two shared FYs): stands")
    return f


def m_strict_failures():
    """A row is made ineligible only when pf itself opened the gate and every line of its group has
    bars; otherwise a failing cap lowers by the divisor, and where no evidence gives a divisor it is
    'unchecked' at FMP's cap (the server's inputs, as measured, with FMP's FY share counts).
    ERIC-A.ST FY1999 (SEK 786bn): pf_raw 1.25, so only the 2008 1:5 consolidation (pf_cons 5) opens
    the gate, and ERIC-B.ST has no stock_eod rows before 2000-01-03, so u 1.58e-5 is the thin A class
    alone. The FY share count shows no step at the 2000 4:1 or the 2008 1:5 (sh_restated 0.8), so D =
    1.25 x 0.8 is under 1: unchecked at 786bn for both lines, over the SEK 5bn floor (the previous rule
    lowered them by 1.25 x 4 to 157bn and B to 218bn, with pf_fwd multiplying a price factor near 1).
    02826K.KS FY2008: pf 3.17 from the split records only (no raw close) and its common 028260.KS
    listed in December 2014, so no bars; no record steps the share count, so it is unchecked at 16.67T.
    0760.HK FY2006 (pf_raw 2, u 1.5e-8, records restated in the share count to 0.5000000000000002, as
    the server returns them): D is 1.0000000000000004, a rounding hair over 1, so unchecked at 6.91bn
    with no divisor, not lowered by D. Before any of this, all four were ineligible; none is now. HAO
    and the 8038.T shape (pf >= 3, bars) stay ineligible in m2_failures."""
    rows = []
    for s, pfs in (("ERIC-A.ST", 1.25), ("ERIC-B.ST", 0.9027777777777777)):
        rows.append({"symbol": s, "filing_epoch": 1998, "market_cap": 800437396000.0, "net_income": 13049054360.0,
                     "eps": 8.52, "shares": 1597520000.0, "n_bars": None, "n_traded": None, "turnover": None,
                     "pf_splits": pfs, "pf_cons": 5.0, "pf_fwd": 4.0, "sh_restated": 0.8, "sh_step": 1.0})
    rows.append({"symbol": "ERIC-A.ST", "filing_epoch": 1999, "market_cap": 785954286206.1, "net_income": 12119249870.0,
                 "eps": 7.73, "shares": 1568614482.0, "n_bars": 20, "n_traded": 20, "turnover": 12404403.0,
                 "pf_raw": 1.25, "pf_splits": 1.25, "pf_cons": 5.0, "pf_fwd": 4.0, "sh_restated": 0.8, "sh_step": 1.0})
    rows.append({"symbol": "ERIC-B.ST", "filing_epoch": 1999, "market_cap": 785954286206.1, "net_income": 12119249870.0,
                 "eps": 7.73, "shares": 1568614482.0, "n_bars": None, "n_traded": None, "turnover": None,
                 "pf_splits": 0.9027777777777777, "pf_cons": 5.0, "pf_fwd": 4.0, "sh_restated": 0.8, "sh_step": 1.0})
    for s, fe, cap, ni, eps, sh, nb, to, pfr, pfs, shr in (
            ("02826K.KS", 2008, 16670267781299.49, 345649895000.0, 2378.68, 145311629.0, 20, 325253717.22, None,
             3.1667588816, 0.350089),
            ("028260.KS", 2008, 16670267781299.49, 345649895000.0, 2378.68, 145311629.0, None, None, None, 1.0254832590,
             1.0),
            ("02826K.KS", 2014, 16552833502000.0, 455646975000.0, 4349.24, 104764769.0, 20, 293912633.53, None,
             3.1667588816, 0.350089),
            ("028260.KS", 2014, 16552833502000.0, 455646975000.0, 4349.24, 104764769.0, 9, 589469496000.0, 1.0254832590,
             1.0254832590, 1.0)):
        rows.append({"symbol": s, "filing_epoch": fe, "market_cap": cap, "net_income": ni, "eps": eps, "shares": sh,
                     "n_bars": nb, "n_traded": nb, "turnover": to, "pf_raw": pfr, "pf_splits": pfs, "pf_cons": pfs,
                     "pf_fwd": 1.0, "sh_restated": shr, "sh_step": 1.0})
    rows.append({"symbol": "0760.HK", "filing_epoch": 2006, "market_cap": 6912949072.77, "net_income": -16268814.698129,
                 "eps": -0.0106, "shares": 1533910040.0, "n_bars": 20, "n_traded": 17, "turnover": 104.0, "pf_raw": 2.0,
                 "pf_splits": 1.9999999999999993, "pf_cons": 19.999999999999996, "pf_fwd": 10.000000000000002,
                 "sh_restated": 0.5000000000000002, "sh_step": 1.0})
    by = cap_case(rows, by_fy=True)
    f = []
    for key, want, floor in ((("ERIC-A.ST", 1999), 785954286206.1, 5e9), (("ERIC-B.ST", 1999), 785954286206.1, 5e9),
                             (("02826K.KS", 2008), 16670267781299.49, 5e11), (("0760.HK", 2006), 6912949072.77, 2e9)):
        r = by[key]
        used = cap_used_of(r)
        if r["rule"] != "unchecked" or used is None or abs(used / want - 1) > 1e-9:
            f.append(f"{key[0]} FY{key[1]}: {r['rule']} cap_used {used}, want unchecked at FMP's {want / 1e9:.4g}bn")
        elif used <= floor:
            f.append(f"{key[0]} FY{key[1]}: cap_used {used} under the floor {floor}")
    if by[("0760.HK", 2006)]["cap_div"] is not None:
        f.append(f"0760.HK FY2006: cap_div {by[('0760.HK', 2006)]['cap_div']!r}, want none for a D within 1e-9 of 1")
    r = by[("02826K.KS", 2014)]
    if r["rule"] != "stands" or r["lines"] != 2:
        f.append(f"02826K.KS FY2014: {r['rule']} over {r['lines']} lines, want stands on 028260.KS's 9 bars")
    return f


def m_unchecked_failures():
    """A failing row whose divisor is 1 is not silent. HAO FY2025 (the server's inputs): pf_raw 1.0, the
    later consolidations 2560 open the gate, no forward split, k 0.9995 (no K), u 9.13e-5 under the
    1e-4 test, not strict. Lowering by 1 changes nothing, so the row is 'unchecked' at FMP's 388m (no
    divisor), counted in cap_rows_flagged and listed in the block's cap_unchecked with its own price
    factor, split products, turnover ratio, lines and k; before, it was written 'stands' and counted
    nowhere. GRPN-like CLEAR (gate closed) stands and is not flagged."""
    con = duckdb.connect()
    con.execute(CAP_INPUTS_DDL)
    fe = ep(date(2025, 6, 30))
    cap_insert(con, [{"symbol": "HAO", "filing_epoch": fe, "market_cap": 388400896.0, "net_income": 3876680.0,
                      "eps": 33.2, "shares": 116707.0, "n_bars": 20, "n_traded": 20, "turnover": 35460.94,
                      "pf_raw": 1.0, "pf_splits": 2560.0, "pf_cons": 2560.0, "pf_fwd": 1.0},
                     {"symbol": "CLEAR", "filing_epoch": fe, "market_cap": 2e9, "n_bars": 20, "n_traded": 20,
                      "turnover": 0.01 * 2e9, "pf_raw": 1.0, "pf_splits": 1.0, "pf_cons": 1.0, "pf_fwd": 1.0}])
    stats = apply_cap_rule(con)
    got = cap_rows(con)
    f = []
    r = got["HAO"]
    if r["rule"] != "unchecked" or r["cap_div"] is not None or cap_used_of(r) != 388400896.0:
        f.append(f"HAO FY2025: {r['rule']} cap_div {r['cap_div']} cap_used {cap_used_of(r)}, "
                 "want unchecked at FMP's 388m")
    if got["CLEAR"]["rule"] != "stands":
        f.append(f"CLEAR: {got['CLEAR']['rule']}, want stands")
    if (stats["cap_rows_checked"], stats["cap_rows_flagged"]) != (2, 1):
        f.append(f"stats {stats}, want 2 checked and 1 flagged (HAO)")
    listed = stats.get("cap_unchecked", [])
    want = {"symbol": "HAO", "fy": "2025-06-30", "cap": 388400896.0, "pf": 1.0, "pf_source": "raw", "pf_cons": 2560.0,
            "pf_fwd": 1.0, "sh_restated": None, "sh_step": None, "u": 35460.94 / 388400896.0, "lines": 1,
            "k": 116707.0 * 33.2 / 3876680.0}
    got_u = listed[0] if len(listed) == 1 else {}
    off = [k for k, v in want.items() if not (got_u.get(k) == v if v is None or isinstance(v, (str, int)) else
                                              isinstance(got_u.get(k), float) and abs(got_u[k] / v - 1) < 1e-5)]
    if len(listed) != 1 or set(got_u) != set(want) or off:
        f.append(f"cap_unchecked {listed}, want one HAO FY2025 entry {want} (off: {off})")
    dc = DataChecks("on")
    dc.record_cap(stats)
    blk = dc.block()
    if blk["counts"]["cap_rows_flagged"] != 1 or [u["symbol"] for u in blk.get("cap_unchecked", [])] != ["HAO"]:
        f.append(f"block: cap_rows_flagged {blk['counts']['cap_rows_flagged']}, cap_unchecked {blk.get('cap_unchecked')}")
    return f


def m_divisor_failures():
    """The divisor's edges, on crafted rows whose gate the later consolidations alone open (pf_cons 5), so
    none is strict and a failing cap lowers. LOW_D: price factor 1.25, no forward split, no k, u 1e-6:
    lowered by 1.25 ('cap_over_pf'), since only a divisor of 1 leaves the cap as it is. NO_U: price
    factor 1 and 5 traded bars, so u is unknown and the divisor is 1: 'unchecked' and listed, not a
    silent 'stands'. K_ONLY: price factor 1 with k 10 (disagreeing): the divisor is max(k, D) = 10, so
    the row lowers by 10 and is not 'unchecked', though D alone is 1. SMALL_D: price factor 1.001, a
    real divisor just over 1, still lowers (only a rounding hair within 1e-9 of 1 is 'unchecked')."""
    con = duckdb.connect()
    con.execute(CAP_INPUTS_DDL)
    cap = 2e9
    base = {"filing_epoch": 1000, "market_cap": cap, "n_bars": 20, "n_traded": 20, "turnover": 1e-6 * cap,
            "pf_splits": 5.0, "pf_cons": 5.0, "pf_fwd": 1.0}
    cap_insert(con, [{**base, "symbol": "LOW_D", "pf_raw": 1.25},
                     {**base, "symbol": "NO_U", "pf_raw": 1.0, "n_traded": 5},
                     {**base, "symbol": "K_ONLY", "pf_raw": 1.0, "eps": 10.0, "net_income": 1e8, "shares": 1e8},
                     {**base, "symbol": "SMALL_D", "pf_raw": 1.001}])
    stats = apply_cap_rule(con)
    got = cap_rows(con)
    f = []
    for s, rule, div in (("LOW_D", "cap_over_pf", 1.25), ("NO_U", "unchecked", None), ("K_ONLY", "cap_over_pf", 10.0),
                         ("SMALL_D", "cap_over_pf", 1.001)):
        r = got[s]
        if r["rule"] != rule or (div is None) != (r["cap_div"] is None) or (div and abs(r["cap_div"] - div) > 1e-9):
            f.append(f"{s}: {r['rule']} cap_div {r['cap_div']}, want {rule} {div}")
    listed = [(u["symbol"], u["u"]) for u in stats["cap_unchecked"]]
    if listed != [("NO_U", None)] or (stats["cap_rows_checked"], stats["cap_rows_flagged"]) != (4, 4):
        f.append(f"stats {stats['cap_rows_checked']} checked, {stats['cap_rows_flagged']} flagged, cap_unchecked "
                 f"{listed}, want 4, 4 and NO_U alone (u unknown)")
    return f


def m6_evidence_failures():
    """The divisor needs evidence beyond the split records (rows shaped like the measured ones). WEST3:
    no bars before its FY end (it listed after), pf 10 from a later 1:10 the FY share count was
    restated for: unchecked at FMP's real 1.30bn. GOL: no bars, records netting to 1 (pf_cons 10,
    pf_fwd 10): unchecked at 4.31bn, where pf x pf_fwd gave 10. S0568: pf_raw 1.0 and the 5:1, 1:10
    and 2:1 all restated in the share count: unchecked at 3.64bn. INPEX: pf_raw 1.786, pf_fwd 400 and
    a 7:5000 record on its listing day, all restated: unchecked at 3.6T. DCC: bars but no raw close and
    a 2:137 record the share count never shows: unchecked at 0.86bn. BONJ: pf_raw 1.375 and pf_fwd 12
    with no share evidence: pf_fwd does not multiply a price factor near 1, so it lowers by 1.375 alone.
    PHANT: no bars, pf 25 from the split records, no share step: unchecked. NOBAR (SAGA.L's shape): no
    bars at FY2004, while its FY2006 row has bars and pf_raw 10: a row with no bars never reads another
    FY's price factor (FMP's cap there may sit on a price the feed does not hold), so FY2004 is
    unchecked. XREC: bars but no raw close at FY2004 and a split record before FY2006, whose pf_raw is
    3: a record between the period ends stops the borrowing, so unchecked. Must stay lowered: CETX
    (pf_raw 2.52e5, 3 traded bars, the share count restated for the 35:1) by 2.52e5 x 35; P1124
    (1124.HK FY2008: pf_raw 9, the share count restated for the later 1:10) by 9, price evidence alone;
    HAOS (no bars, the FY share count steps at the 1:25 and the 1:128) by 3200, the steps, not the
    6.4e4 product."""
    base = {"n_bars": 20, "n_traded": 20, "eps": 1.0, "pf_fwd": 1.0, "sh_step": 1.0}
    rows = [
        {**base, "symbol": "WEST3", "market_cap": 1.30e9, "shares": 1.09e7, "net_income": 1.06e7, "n_bars": None,
         "n_traded": None, "pf_splits": 10.0, "pf_cons": 10.0, "sh_restated": 0.1},
        {**base, "symbol": "GOL", "market_cap": 4.31e9, "shares": 1.64e8, "net_income": 1.64e8, "n_bars": None,
         "n_traded": None, "pf_splits": 1.0, "pf_cons": 10.0, "pf_fwd": 10.0, "sh_restated": 0.5},
        {**base, "symbol": "S0568", "market_cap": 3.64e9, "n_traded": 19, "turnover": 1.81e-7 * 3.64e9, "pf_raw": 1.0,
         "pf_splits": 1.0, "pf_cons": 10.0, "pf_fwd": 10.0, "sh_restated": 0.5},
        {**base, "symbol": "INPEX", "market_cap": 3.6e12, "n_traded": 16, "turnover": 7.06e-6 * 3.6e12,
         "pf_raw": 1.785708598437964, "pf_splits": 1.7857142857142858, "pf_cons": 714.2857142857141,
         "pf_fwd": 400.0, "sh_restated": 0.5599999999999999},
        {**base, "symbol": "DCC", "market_cap": 8.57e8, "n_traded": 5, "turnover": 2e6, "pf_splits": 68.5,
         "pf_cons": 68.5, "sh_restated": 0.0146},
        {**base, "symbol": "BONJ", "market_cap": 1.03e10, "turnover": 3.68e-5 * 1.03e10, "pf_raw": 1.375,
         "pf_splits": 45.45, "pf_cons": 600.0, "pf_fwd": 12.0, "sh_restated": None, "sh_step": None},
        {**base, "symbol": "PHANT", "market_cap": 1.64e10, "n_bars": None, "n_traded": None, "pf_splits": 25.0,
         "pf_cons": 25.0, "sh_restated": 1.0},
        {**base, "symbol": "CETX", "market_cap": 4.08e10, "n_traded": 3, "turnover": 0.0, "pf_raw": 2.52e5,
         "pf_splits": 2.06e3, "pf_cons": 7.2e4, "pf_fwd": 35.0, "sh_restated": 35.0},
        {**base, "symbol": "HAOS", "market_cap": 1.87e11, "n_bars": None, "n_traded": None, "pf_splits": 6.4e4,
         "pf_cons": 6.4e4, "sh_restated": 1.0, "sh_step": 3200.0},
        {**base, "symbol": "P1124", "market_cap": 30901836139.2, "turnover": 4.57e-5 * 30901836139.2, "pf_raw": 9.0,
         "pf_splits": 8.985, "pf_cons": 10.0, "sh_restated": 0.1},
        {**base, "symbol": "NOBAR", "market_cap": 2.05e9, "n_bars": None, "n_traded": None, "pf_splits": 13.7,
         "pf_cons": 15.0, "sh_restated": 1.0, "next_split": 3000},
        {**base, "symbol": "NOBAR", "filing_epoch": 2006, "market_cap": 1.84e9, "turnover": 0.02 * 1.84e9,
         "pf_raw": 13.7, "pf_splits": 13.7, "pf_cons": 15.0, "sh_restated": 1.0, "next_split": 3000},
        {**base, "symbol": "XREC", "market_cap": 3e9, "n_traded": 5, "turnover": 1e6, "pf_splits": 50.0,
         "pf_cons": 50.0, "sh_restated": 1.0, "next_split": 1500},
        {**base, "symbol": "XREC", "filing_epoch": 2006, "market_cap": 3e9, "turnover": 1e7, "pf_raw": 3.0,
         "pf_splits": 3.0, "pf_cons": 3.0, "sh_restated": 1.0, "next_split": 2500}]
    con = duckdb.connect()
    con.execute(CAP_INPUTS_DDL)
    cap_insert(con, [{"filing_epoch": 1000, **r} for r in rows])
    stats = apply_cap_rule(con)
    cur = con.execute("SELECT * FROM cap_check WHERE filing_epoch = 1000")
    names = [c[0] for c in cur.description]
    got = {r[0]: dict(zip(names, r)) for r in cur.fetchall()}
    f = []
    for s, rule, div in (("WEST3", "unchecked", None), ("GOL", "unchecked", None), ("S0568", "unchecked", None),
                         ("INPEX", "unchecked", None), ("DCC", "unchecked", None), ("BONJ", "cap_over_pf", 1.375),
                         ("PHANT", "unchecked", None), ("NOBAR", "unchecked", None), ("XREC", "unchecked", None),
                         ("CETX", "cap_over_pf", 2.52e5 * 35.0), ("P1124", "cap_over_pf", 9.0),
                         ("HAOS", "cap_over_pf", 3200.0)):
        r = got[s]
        if r["rule"] != rule or (div is None) != (r["cap_div"] is None) or (div and abs(r["cap_div"] / div - 1) > 1e-9):
            f.append(f"{s}: {r['rule']} cap_div {r['cap_div']}, want {rule} {div}")
    if got["NOBAR"]["pf_source"] != "splits" or got["XREC"]["pf_source"] != "splits":
        f.append(f"pf_source NOBAR {got['NOBAR']['pf_source']}, XREC {got['XREC']['pf_source']}: neither borrows")
    listed = sorted(u["symbol"] for u in stats["cap_unchecked"])
    if listed != ["DCC", "GOL", "INPEX", "NOBAR", "PHANT", "S0568", "WEST3", "XREC"]:
        f.append(f"cap_unchecked {listed}")
    return f


def m6_sql_failures():
    """cap_check_sql on a local copy: split records and FMP's FY share counts. A record repeating the
    ratio of a record kept within 120 days counts once. DUP (AMCR's shape): the same 1:5 twice on one
    day counts once, pf_cons 5. K71 (071970.KS's shape): 1:8 twice 38 days apart (once), 1:20 twice 129
    days apart (twice, as 071970.KS's prices show two 1:20 consolidations), then a third 1:8 400 days
    later and a 1:4 30 days after the first 1:8: pf_cons 8 x 20 x 20 x 8 x 4 = 102,400, where every
    record counted gave 819,200. DISH (its three 2:1s of 1999-07-20, 1999-10-26 and 2000-03-23): the
    second, 98 days after the first, reads as a repeat, so pf_fwd is 4 where the three give 8 (the
    150-day window gave 2). CHAIN: a 1:10 at days 0,
    60 and 130: each record is read against the records kept, so the third, 130 days after the first
    and 70 after the second that was dropped, counts: pf_cons 100. W120 and W121: a 1:4 twice, 120
    days apart (once, 4) and 121 days apart (twice, 16). SHR: FY share counts 1e8 to
    FY2012, then 3.63e6, 4e6, 2.56e6, 2.6e6: a 1:10 in 2012 the count was restated for (no step), a
    1:10 in 2013 at which it falls 27.5x (HAO's shape: the log of the change 1.44 times the record's,
    inside share_step), an 11:10 bonus too small to read, a 1:20 that moves it to 0.64x (neither) and
    a 1:4 after the last FY (untestable); FY2010 reads sh_restated 0.1, sh_step 10 and next_split the
    2012 record, FY2013 reads 1 and 1."""
    src = cap_source()
    rec = []
    for y in range(2010, 2017):
        fy = date(y, 12, 31)
        sh = 1e8 if y <= 2012 else {2013: 3.63e6, 2014: 4e6, 2015: 2.56e6, 2016: 2.6e6}[y]
        src.execute("INSERT INTO key_metrics VALUES ('SHR', 'FY', ?, ?, 0.1, 0.05, 5e10)", [fy.isoformat(), ep(fy)])
        src.execute("INSERT INTO income_statement VALUES ('SHR', 'FY', ?, ?, 1, 1e8, 1.0, ?, ?)",
                    [fy.isoformat(), ep(fy), sh, (fy + timedelta(days=60)).isoformat()])
    rec += [("SHR", date(2012, 6, 1), 1, 10), ("SHR", date(2013, 6, 3), 1, 10), ("SHR", date(2014, 6, 2), 11, 10),
            ("SHR", date(2015, 6, 1), 1, 20), ("SHR", date(2017, 3, 1), 1, 4)]
    fy = date(2020, 12, 31)
    for s in ("DUP", "K71", "CHAIN", "W120", "W121"):
        src.execute("INSERT INTO key_metrics VALUES (?, 'FY', ?, ?, 0.1, 0.05, 1.64e10)", [s, fy.isoformat(), ep(fy)])
    src.execute("INSERT INTO key_metrics VALUES ('DISH', 'FY', '1998-12-31', ?, 0.1, 0.05, 1.64e10)",
                [ep(date(1998, 12, 31))])
    rec += [("DUP", date(2026, 1, 15), 1, 5), ("DUP", date(2026, 1, 15), 1, 5)]
    x, y = date(2021, 3, 30), date(2022, 1, 17)
    rec += [("K71", x, 1, 8), ("K71", x + timedelta(days=38), 1, 8), ("K71", x + timedelta(days=30), 1, 4),
            ("K71", y, 1, 20), ("K71", y + timedelta(days=129), 1, 20), ("K71", y + timedelta(days=400), 1, 8)]
    rec += [("DISH", d, 2, 1) for d in (date(1999, 7, 20), date(1999, 10, 26), date(2000, 3, 23))]
    c0 = date(2021, 2, 1)
    rec += [("CHAIN", c0 + timedelta(days=k), 1, 10) for k in (0, 60, 130)]
    rec += [(s, c0 + timedelta(days=k), 1, 4) for s, g in (("W120", 120), ("W121", 121)) for k in (0, g)]
    for s, d, n, dn in rec:
        src.execute("INSERT INTO splits_calendar VALUES (?, ?, ?, ?, ?)", [s, d.isoformat(), ep(d), n, dn])
    cur = src.execute(cap_check_sql("symbol IN ('SHR', 'DUP', 'K71', 'DISH', 'CHAIN', 'W120', 'W121')", 1e9,
                                    [("2009-11-01", "2020-12-31")]))
    names = [c[0] for c in cur.description]
    rows = {(r[0], du.utc_date(r[1]).year): dict(zip(names, r)) for r in cur.fetchall()}
    f = []
    close = lambda a, b: a is not None and abs(a / b - 1) < 1e-9
    if not close(rows[("DUP", 2020)]["pf_cons"], 5.0):
        f.append(f"DUP pf_cons {rows[('DUP', 2020)]['pf_cons']}, want 5 (one record)")
    for s, col, want in (("K71", "pf_cons", 102400.0), ("CHAIN", "pf_cons", 100.0), ("W120", "pf_cons", 4.0),
                         ("W121", "pf_cons", 16.0)):
        if not close(rows[(s, 2020)][col], want):
            f.append(f"{s} {col} {rows[(s, 2020)][col]}, want {want:g} (a repeat within 120 days of a kept record once)")
    if not close(rows[("DISH", 1998)]["pf_fwd"], 4.0):
        f.append(f"DISH pf_fwd {rows[('DISH', 1998)]['pf_fwd']}, want 4 (the 1999-10-26 2:1 once)")
    want_cols = {"next_split", "sh_restated", "sh_step"}
    if want_cols - set(names):
        return f + [f"cap_check_sql has no {sorted(want_cols - set(names))}"]
    r10, r13 = rows[("SHR", 2010)], rows[("SHR", 2013)]
    if not (close(r10["sh_restated"], 0.1) and close(r10["sh_step"], 10.0)
            and r10["next_split"] == ep(date(2012, 6, 1))):
        f.append(f"SHR FY2010 sh_restated {r10['sh_restated']} sh_step {r10['sh_step']} next {r10['next_split']}, "
                 "want 0.1, 10 and the 2012-06-01 record")
    if not (close(r13["sh_restated"], 1.0) and close(r13["sh_step"], 1.0)):
        f.append(f"SHR FY2013 sh_restated {r13['sh_restated']} sh_step {r13['sh_step']}, want 1 and 1")
    return f


T1_FLAT =(("1114.HK", 7.30, 1.01), ("BC88.L", 95.0, 15.22), ("GBGLOBAL.NS", 930.0, 930.0), ("76ID.L", 165.0, 33.71),
           ("BR.BK", 35.0, 28.88))


def t1_failures():
    """A line with no traded row in the window keeps its rows only when its close changes on two days or
    more there, day over day in date order: 1114.HK at a suspended 7.30, BC88.L, GBGLOBAL.NS, 76ID.L and
    BR.BK at one flat close lose every row and are not bought; so does BC88.L's real 2009-10 window, a
    stale quote that steps once (95 on 10-01 and 10-02, then 70 for six days, volume 0 throughout: one
    change). NUL.L is flat at 95 with one row whose close is NULL (adjClose 18.61): a date with no close
    is skipped, so it has no change and leaves, where reading adjClose there saw two. XW.L is flat at 60
    in 2009-10 and steps once in 2022-07 (70, then 75): changes are counted within a window, so both
    windows leave. TRUE.BK 2006-04 (7 closes) and ADVANC-R.BK 2005-01 (4 changes) keep theirs. The
    two-price NVDR feeds are in t1_feed_failures. Without the flat-line rule, all eleven windows keep
    their rows and the stale lines are bought."""
    d, d2 = date(2022, 7, 1), date(2009, 10, 1)
    days, days2 = list(weekdays(d, d + timedelta(days=11))), list(weekdays(d2, d2 + timedelta(days=11)))
    rows = fillers(30, days + days2)
    for s, c, a in T1_FLAT:
        rows += [(s, day, a, c, 0.0) for day in days]
    true = [6.4, 6.52, 6.22, 6.238918, 6.22, 6.28, 5.92, 5.63, 5.63]
    rows += [("TRUE.BK", day, round(c * 0.9, 4), c, 0.0) for day, c in zip(days, true)]
    adv = [111.0, 107.0, 109.0, 112.0, 111.0, 111.0, 111.0, 111.0, 111.0]
    rows += [("ADVANC-R.BK", day, round(c * 0.29, 4), c, 0.0) for day, c in zip(days, adv)]
    bc88 = [(day, 18.61, 95.0) if day < date(2009, 10, 5) else (day, 13.71, 70.0) for day in days2]
    rows += [("BC88.L", day, a, c, 0.0) for day, a, c in bc88]
    rows += [("NUL.L", day, 18.61, None if i == 3 else 95.0, 0.0) for i, day in enumerate(days2)]
    rows += [("XW.L", day, 60.0, 60.0, 0.0) for day in days2]
    rows += [("XW.L", day, 70.0 if i < 3 else 75.0, 70.0 if i < 3 else 75.0, 0.0) for i, day in enumerate(days)]
    con = cache(rows)
    st = clean_price_cache(con, set(), [d2, d])
    f = []
    for s, _, _ in T1_FLAT:
        if get_prices(con, [s], d, offset_days=1).get(s) is not None:
            f.append(f"{s}: a flat line with no volume is still buyable")
    if get_prices(con, ["BC88.L"], d2, offset_days=1).get("BC88.L") is not None:
        f.append("BC88.L 2009-10: a stale quote that steps once (95, then 70) with no volume is still buyable at 18.61")
    if get_prices(con, ["NUL.L"], d2, offset_days=1).get("NUL.L") is not None:
        f.append("NUL.L 2009-10: a flat line with one NULL close is still buyable at 18.61 (a missing close read as a change)")
    for x in (d2, d):
        if get_prices(con, ["XW.L"], x, offset_days=1).get("XW.L") is not None:
            f.append(f"XW.L {x:%Y-%m}: under two changes in the window, still buyable (changes counted across windows)")
    for s, want in (("TRUE.BK", round(6.52 * 0.9, 4)), ("ADVANC-R.BK", round(107.0 * 0.29, 4))):
        if get_prices(con, [s], d, offset_days=1).get(s) != want:
            f.append(f"{s}: a moving feed with no volume keeps its rows (entry {want})")
    if (st["symbol_windows_without_volume"], st.get("flat_windows_moved")) != (11, 9):
        f.append(f"counts: {st['symbol_windows_without_volume']} windows without volume, "
                 f"{st.get('flat_windows_moved')} flat windows moved, want 11 and 9")
    want_rows = 6 * len(days) + 3 * len(days2)
    if st["rows_moved"]["zero_volume"] != want_rows:
        f.append(f"rows_moved.zero_volume {st['rows_moved']['zero_volume']}, want {want_rows}")
    reasons = {r[0] for r in con.execute("SELECT DISTINCT reason FROM prices_dropped").fetchall()}
    if reasons != {"flat_no_volume"}:
        f.append(f"prices_dropped reasons {reasons}")
    return f


# real stock_eod rows, volume 0 throughout: (date, close, adjClose)
T1_FEEDS = {
    # ticks between 48.0 and 48.5: changes on 5 days (held in deleveraging Thailand, a stand-in for BH.BK)
    "BH-R.BK": (date(2007, 7, 1), [("2007-07-02", 48.0, 32.53), ("2007-07-03", 48.0, 32.53),
                                   ("2007-07-04", 48.5, 32.87), ("2007-07-05", 48.0, 32.53),
                                   ("2007-07-06", 48.5, 32.87), ("2007-07-09", 48.5, 32.87),
                                   ("2007-07-10", 48.5, 32.87), ("2007-07-11", 48.0, 32.53),
                                   ("2007-07-12", 48.5, 32.87)]),
    # 37.75 / 37.98 while RATCH.BK trades 38.68 / 38.91 on 0.6m to 2.3m shares: 4 changes
    "RATCH-R.BK": (date(2005, 7, 1), [("2005-07-04", 37.75, 13.94), ("2005-07-05", 37.98, 14.02),
                                      ("2005-07-06", 37.75, 13.94), ("2005-07-07", 37.98, 14.02),
                                      ("2005-07-08", 37.98, 14.02), ("2005-07-11", 37.98, 14.02),
                                      ("2005-07-12", 37.75, 13.94)]),
    # 3.40 / 3.42: changes on two days, the least a no-volume line needs
    "MCS-R.BK": (date(2007, 4, 1), [("2007-04-02", 3.4, 0.94246), ("2007-04-03", 3.42, 0.948),
                                    ("2007-04-04", 3.42, 0.948), ("2007-04-05", 3.42, 0.948),
                                    ("2007-04-09", 3.4, 0.94246), ("2007-04-10", 3.4, 0.94246),
                                    ("2007-04-11", 3.4, 0.94246), ("2007-04-12", 3.4, 0.94246)]),
    # 1.55 for six rows, then 1.61: one change, out (as under the 3-close rule)
    "BCH-R.BK": (date(2006, 4, 1), [("2006-04-03", 1.55, 0.74744), ("2006-04-04", 1.55, 0.788),
                                    ("2006-04-05", 1.55, 0.78414), ("2006-04-07", 1.55, 0.788),
                                    ("2006-04-10", 1.55, 0.78414), ("2006-04-11", 1.55, 0.78414),
                                    ("2006-04-12", 1.61, 0.81504)]),
}


def t1_feed_failures():
    """Pre-2009 Thai NVDR feeds print real prices with no volume, some ticking between two prices. The
    3-close rule moved them; the rule now counts the days the close changes. BH-R.BK 2007-07 (5
    changes), RATCH-R.BK 2005-07 (4) and MCS-R.BK 2007-04 (2) keep their rows and their entries;
    BCH-R.BK 2006-04 (1.55, then 1.61 once) stays out. DUP.BK is flat at 95 with a duplicate row at 70
    on one date: one close per date (the row get_prices reads, adjClose first), so it has no change and
    stays out, where counting rows in date order would see two. GAP.BK reads 95, 95, a date with no
    close, then 70, 70 and 80: the missing close is skipped, so it changes on two days and keeps its
    rows; a missing close read as a break would lose the 95 to 70 change."""
    rows, dates = [], []
    for s, (d, real) in T1_FEEDS.items():
        dates.append(d)
        rows += fillers(30, list(weekdays(d, d + timedelta(days=11))), prefix=f"F{d.year}{d.month:02d}")
        rows += [(s, date.fromisoformat(day), a, c, 0.0) for day, c, a in real]
    d0 = date(2009, 1, 1)
    dates.append(d0)
    days0 = list(weekdays(d0, d0 + timedelta(days=11)))
    rows += fillers(30, days0, prefix="G")
    rows += [("DUP.BK", day, 18.61, 95.0, 0.0) for day in days0]
    rows.append(("DUP.BK", days0[1], 13.71, 70.0, 0.0))
    gap = [95.0, 95.0, None, 70.0, 70.0, 80.0, 80.0, 80.0]
    rows += [("GAP.BK", day, 0.5 * (c or 95.0), c, 0.0) for day, c in zip(days0, gap)]
    con = cache(rows)
    st = clean_price_cache(con, set(), dates)
    f = []
    for s, want in (("BH-R.BK", 32.53), ("RATCH-R.BK", 13.94), ("MCS-R.BK", 0.94246), ("BCH-R.BK", None)):
        got = get_prices(con, [s], T1_FEEDS[s][0], offset_days=1).get(s)
        if got != want:
            f.append(f"{s}: entry {got}, want {want}" + (" (a feed whose close changes on 2 days or more keeps"
                                                         " its rows)" if want else " (one change: out)"))
    if get_prices(con, ["DUP.BK"], d0, offset_days=1).get("DUP.BK") is not None:
        f.append("DUP.BK: a flat line with a duplicate row on one date is buyable (rows counted, not dates)")
    if get_prices(con, ["GAP.BK"], d0, offset_days=1).get("GAP.BK") != 47.5:
        f.append("GAP.BK: two changes across a date with no close, entry "
                 f"{get_prices(con, ['GAP.BK'], d0, offset_days=1).get('GAP.BK')}, want 47.5 (a missing close skipped)")
    if (st["symbol_windows_without_volume"], st.get("flat_windows_moved")) != (6, 2):
        f.append(f"counts: {st['symbol_windows_without_volume']} windows without volume, "
                 f"{st.get('flat_windows_moved')} flat windows moved, want 6 and 2")
    return f


def t1_exit_failures():
    """600694.SS deleveraging China 2006-04: halted from 07-03, its exit window holds flat zero-volume rows
    (close 27.78, adjClose 17.06 on a halt-row factor step). T moves them, the window exit is gone, and
    the LTP fill (traded_only) reads the last traded bar, adjClose 13.65 on 06-30: +66.7% against the
    entry's 8.19, where the halt rows booked +108.3%."""
    d, x = date(2006, 4, 1), date(2006, 7, 1)
    days_e, days_x = list(weekdays(d, d + timedelta(days=11))), list(weekdays(x, x + timedelta(days=11)))
    rows = fillers(30, days_e + days_x)
    rows += [("600694.SS", day, 8.19, 13.34, 5e5) for day in days_e]
    rows += [("600694.SS", day, 17.06, 27.78, 0.0) for day in days_x if day >= date(2006, 7, 3)]
    con = cache(rows)
    clean_price_cache(con, set(), [d, x])
    e, xp = (get_prices(con, ["600694.SS"], t, offset_days=1).get("600694.SS") for t in (d, x))
    f = []
    if e != 8.19 or xp is not None:
        f.append(f"600694.SS window bars: entry {e}, exit {xp}, want 8.19 and none (the halt rows move)")
    remote = [("600694.SS", day, 8.19 + (13.65 - 8.19) * k / 60, 13.34, 4e5)
              for k, day in enumerate(weekdays(date(2006, 3, 3), date(2006, 6, 30)))]
    remote[-1] = ("600694.SS", date(2006, 6, 30), 13.65, 22.23, 4e5)
    remote += [("600694.SS", day, 17.06, 27.78, 0.0) for day in weekdays(date(2006, 7, 3), date(2006, 7, 31))]
    ltp = du.LtpExits(LtpClient(ltp_src(remote)), con, traded_only=True)
    fill = ltp.fill(["600694.SS"], {"600694.SS": e}, {"600694.SS": xp}, d, x, offset_days=1, min_entry_price=1.0)
    if fill.get("600694.SS") != 13.65:
        f.append(f"600694.SS LTP fill {fill}, want the last traded bar 13.65")
    elif abs(fill["600694.SS"] / e - 1 - 0.6667) > 1e-3:
        f.append(f"600694.SS books {fill['600694.SS'] / e - 1:+.1%}")
    return f


def elux_con(extra=()):
    """ELUX-A.ST and ELUX-B.ST around 2006-07 (cyclical-timing STO, annual windows), with the FY caps they
    share in cap_inputs. A's traded rows from 2006-06-08 sit near 52 while B trades 84 to 100 on millions
    of shares; A's zero-volume rows open the 2006 window (84.18 on 07-03); both meet again by 2007."""
    rows, wins = [], (date(2005, 7, 1), date(2006, 7, 1), date(2007, 7, 1))
    for w in wins:
        rows += fillers(30, list(weekdays(w, w + timedelta(days=11))))
    for day in weekdays(date(2005, 7, 1), date(2005, 7, 12)):
        rows += [("ELUX-A.ST", day, 80.0 * 1.04, 80.0 * 1.04, 3000.0), ("ELUX-B.ST", day, 80.0, 80.0, 2e6)]
    b06 = {date(2006, 7, 3): 92.0, date(2006, 7, 4): 93.0, date(2006, 7, 5): 94.5, date(2006, 7, 6): 95.0,
           date(2006, 7, 7): 95.62, date(2006, 7, 10): 96.0, date(2006, 7, 11): 95.2, date(2006, 7, 12): 94.8}
    for day, b in b06.items():
        rows.append(("ELUX-B.ST", day, b * 0.55, b, 1.48e6))
        if day < date(2006, 7, 7):
            rows.append(("ELUX-A.ST", day, 48.25, 84.18, 0.0))
        else:
            rows.append(("ELUX-A.ST", day, 30.05 if day == date(2006, 7, 7) else 30.2,
                         52.43 if day == date(2006, 7, 7) else 52.7, 950.0 if day == date(2006, 7, 7) else 213.0))
    for day in weekdays(date(2007, 7, 2), date(2007, 7, 12)):
        rows += [("ELUX-A.ST", day, 92.4, 156.37, 4000.0), ("ELUX-B.ST", day, 86.4, 153.72, 3e6)]
    rows += list(extra)
    con = cache(rows)
    con.execute(CAP_INPUTS_DDL)
    for s in ("ELUX-A.ST", "ELUX-B.ST"):
        cap_insert(con, [{"symbol": s, "filing_epoch": ep(date(y, 12, 31)), "market_cap": cap}
                         for y, cap in ((2005, 27.529e9), (2006, 36.204e9))])
    return con, wins


def t2_failures():
    """ELUX-A.ST 2006 (cyclical-timing Sweden): T moved the entry off the zero-volume 07-03 row (84.18,
    0.915 of B, on scale) onto 07-07, 52.43 on 950 shares, while ELUX-B traded 95.62 on 1.48m: A over
    B 0.548 against a reference 1.03 (the median of the 2005 and 2007 window medians). Every traded A
    row of the window sits that far off, so they move (sibling_gap) and the entry is lost, where
    before it booked from 30.05 (+207.5% to 2007). B is untouched, and the 2007 window, where A traded
    on B's scale, too. Controls: a print 24% above B's scale stays; a pair whose daily ratio swings
    60% (V.ST, W.ST) is not tested."""
    con, (w05, w06, w07) = elux_con()
    clean_price_cache(con, set(), [w05, w06, w07])
    f = []
    if get_prices(con, ["ELUX-A.ST"], w06, offset_days=1).get("ELUX-A.ST") != 30.05:
        f.append("without the sibling test the 2006 entry is the 07-07 print (30.05): the case would test nothing")
    con, _ = elux_con()
    try:
        st = clean_price_cache(con, set(), [w05, w06, w07], siblings="cap_inputs")
    except TypeError as e:
        return f + [f"clean_price_cache has no sibling test ({e})"]
    ref = math.sqrt(1.04 * 156.37 / 153.72)   # the median of the 2005 and 2007 window medians
    a = get_prices(con, ["ELUX-A.ST", "ELUX-B.ST"], w06, offset_days=1)
    if "ELUX-A.ST" in a:
        f.append(f"ELUX-A.ST 2006 entry {a['ELUX-A.ST']}, want none (every traded row off B's scale)")
    if abs(a.get("ELUX-B.ST", 0) - 92.0 * 0.55) > 1e-9:
        f.append(f"ELUX-B.ST 2006 entry {a.get('ELUX-B.ST')}")
    if get_prices(con, ["ELUX-A.ST"], w07, offset_days=1).get("ELUX-A.ST") != 92.4:
        f.append("ELUX-A.ST 2007 (on B's scale) keeps its rows")
    if st.get("sibling_gap_rows") != 4 or {g["sibling"] for g in st.get("sibling_gaps", [])} != {"ELUX-B.ST"}:
        f.append(f"sibling gaps: {st.get('sibling_gap_rows')} rows {st.get('sibling_gaps')}")
    elif abs(st["sibling_gaps"][0]["ref"] - ref) > 1e-4 or abs(st["sibling_gaps"][0]["ratio"] - 52.43 / 95.62) > 1e-4:
        f.append(f"gap {st['sibling_gaps'][0]}, want ratio 0.548 against a reference {ref:.4f}")
    # controls: a print 24% above B's scale (ELUX-A 2008 shape) stays; a pair that trades apart is not tested
    d08 = date(2006, 7, 10)
    con, wins = elux_con()
    con.execute("UPDATE prices_cache SET close = ?, adjClose = 50.0 WHERE symbol = 'ELUX-A.ST' AND trade_epoch = ?",
                [96.0 * ref * 1.24, ep(d08)])
    con.execute("DELETE FROM prices_cache WHERE symbol = 'ELUX-A.ST' AND trade_epoch = ?", [ep(date(2006, 7, 7))])
    st = clean_price_cache(con, set(), list(wins), siblings="cap_inputs")
    if get_prices(con, ["ELUX-A.ST"], w06, offset_days=1).get("ELUX-A.ST") != 50.0:
        f.append(f"a print 24% above B's scale is kept: {st.get('sibling_gaps')}")
    # V.ST (thin) beside W.ST, whose close swings 1.0 / 1.6 day to day: the window medians agree, the days
    # do not, so the pair is not tested. V's 2006 window opens on a zero-volume row on W's scale.
    wild = [("W.ST", day, 1.0, 1.0 + 0.6 * (k % 2), 2e5) for w in wins
            for k, day in enumerate(weekdays(w, w + timedelta(days=11)))]
    wild += [("V.ST", day, 1.0, 1.0, 1e5) for w in wins for day in weekdays(w, w + timedelta(days=11))]
    con, _ = elux_con(wild)
    cap_insert(con, [{"symbol": s, "filing_epoch": fe, "market_cap": 1e9} for s in ("V.ST", "W.ST") for fe in (1, 2)])
    con.execute("UPDATE prices_cache SET volume = 0 WHERE symbol = 'V.ST' AND trade_epoch = ?", [ep(date(2006, 7, 3))])
    con.execute("UPDATE prices_cache SET close = 3.0 WHERE symbol = 'V.ST' AND trade_epoch = ?", [ep(date(2006, 7, 4))])
    st = clean_price_cache(con, set(), list(wins), siblings="cap_inputs")
    if any(g["symbol"] == "V.ST" for g in st["sibling_gaps"]):
        f.append(f"a pair that trades apart is not tested: {st['sibling_gaps']}")
    return f


# ELUX-A.ST and ELUX-B.ST in cyclical-timing's July windows, as stock_eod prints them.
# yy-mm-dd: (A close, A adjClose, A volume, B close, B adjClose, B volume)
ELUX_JULY = {
    "05-07-01": (79.59, 42.5, 852, 76.17, 38.75, 3.29216e+06), "05-07-04": (79.59, 42.5, 427, 75.72, 38.52, 2.02548e+06),
    "05-07-05": (78.18, 41.75, 747, 75.72, 38.52, 3.13486e+06), "05-07-06": (120.66, 64.43, 0, 75.94, 38.63, 1.49074e+06),
    "05-07-07": (78.18, 41.75, 1708, 74.8, 38.05, 5.19908e+06), "05-07-08": (79.59, 42.5, 427, 75.94, 38.63, 1.63104e+06),
    "05-07-11": (81.23, 43.38, 854, 77.09, 39.22, 2.64461e+06), "05-07-12": (81.23, 43.38, 1097, 77.55, 39.45, 2.46516e+06),
    "06-07-03": (84.18, 48.25, 0, 96.53, 52.97, 1.65008e+06), "06-07-04": (84.18, 48.25, 0, 96.53, 52.97, 1.51486e+06),
    "06-07-05": (84.18, 48.25, 0, 93.79, 51.47, 2.43748e+06), "06-07-06": (84.18, 48.25, 0, 96.53, 52.97, 2.47574e+06),
    "06-07-07": (52.43, 30.05, 950, 95.62, 52.47, 1.48376e+06), "06-07-10": (52.43, 30.05, 213, 96.99, 53.22, 1.92146e+06),
    "06-07-11": (52.43, 30.05, 213, 94.25, 51.72, 1.58166e+06), "06-07-12": (52.43, 30.05, 213, 91.96, 50.46, 5.40956e+06),
    "07-07-02": (163.86, 96.82, 0, 149.6, 84.09, 2.16132e+06), "07-07-03": (156.37, 92.4, 152, 153.72, 86.4, 2.77659e+06),
    "07-07-04": (156.84, 92.68, 1244, 150.98, 84.86, 1.7064e+06), "07-07-05": (159.18, 94.06, 106, 149.6, 84.09, 2.09242e+06),
    "07-07-06": (165.26, 97.65, 961, 151.43, 85.12, 1.2018e+06), "07-07-09": (165.26, 97.65, 213, 153.26, 86.15, 2.90351e+06),
    "07-07-10": (165.26, 97.65, 106, 149.15, 83.84, 2.28266e+06), "07-07-11": (127.53, 75.36, 0, 146.4, 82.29, 4.37829e+06),
    "07-07-12": (164.79, 97.37, 427, 147.32, 82.81, 3.26446e+06), "08-07-01": (62.14, 38.38, 0, 66.34, 39.07, 4.75955e+06),
    "08-07-02": (62.14, 38.38, 0, 67.25, 39.61, 3.31558e+06), "08-07-03": (62.14, 38.38, 0, 65.88, 38.8, 3.66181e+06),
    "08-07-04": (80.52, 49.73, 352, 64.74, 38.13, 1.31169e+06), "08-07-07": (62.14, 38.38, 0, 64.74, 38.13, 2.08662e+06),
    "08-07-08": (62.14, 38.38, 0, 64.97, 38.26, 2.18244e+06), "08-07-09": (62.14, 38.38, 0, 65.42, 38.53, 2.68216e+06),
    "08-07-10": (62.14, 38.38, 0, 63.82, 37.59, 2.81879e+06), "08-07-11": (62.14, 38.38, 0, 61.53, 36.24, 2.01289e+06),
}


def pair_con(rows, wins, pairs, closed=()):
    """A cache of `rows` plus 30 filler lines trading every weekday of each window but the `closed`
    days, and cap_inputs where each pair of lines shares an identical cap in two FYs."""
    rows = list(rows)
    for w in wins:
        rows += fillers(30, list(weekdays(w, w + timedelta(days=11))), traded=lambda i, d: d not in closed)
    con = cache(rows)
    con.execute(CAP_INPUTS_DDL)
    for i, group in enumerate(pairs):
        cap_insert(con, [{"symbol": s, "filing_epoch": fe, "market_cap": 1e10 * (i + 1) + fe}
                         for s in group for fe in (1, 2)])
    return con


def elux_real_con(years=(2005, 2006, 2007, 2008), keep_one_traded=()):
    """ELUX_JULY's rows for the given July windows; in a window listed in keep_one_traded, A keeps only
    its first traded row's volume."""
    wins = [date(y, 7, 1) for y in years]
    rows, seen = [], set()
    for k, (ac, aa, av, bc, ba, bv) in sorted(ELUX_JULY.items()):
        d = date.fromisoformat("20" + k)
        if d.year not in years:
            continue
        if d.year in keep_one_traded and av > 0:
            av = av if d.year not in seen else 0
            seen.add(d.year)
        rows += [("ELUX-A.ST", d, aa, ac, float(av)), ("ELUX-B.ST", d, ba, bc, float(bv))]
    return pair_con(rows, wins, [("ELUX-A.ST", "ELUX-B.ST")]), wins


def t2_real_failures():
    """ELUX-A/B's real July rows. 2006: the 52.43 prints (0.55 of B) leave and the entry is lost, as in
    t2_failures. 2007: A's 07-02 and 07-11 rows have no volume (163.86 and 127.53), step 2 moves them, so
    T moved the window's first bar; the reference against B is the 2006 window (0.55, the anomaly) and
    one 2008 day (1.24), two windows that disagree, so the pair is not tested and A's 7 traded rows on
    B's scale stay (entry 92.4 on 07-03). Before, the reference pooled those 5 days (median 0.556, 4 of 5
    in the band), all 7 rows moved and the 2007 entry was lost. 2008: one reference window (2007) is
    not enough, so A's 07-04 print stays. A reference needs 2 windows and 5 days: with 2005 beside 2006
    alone, or 2005 and 2007 holding one traded A day each, 2006 is not tested."""
    con, (w05, w06, w07, w08) = elux_real_con()
    st = clean_price_cache(con, set(), [w05, w06, w07, w08], siblings="cap_inputs")
    f = []
    a = {w: get_prices(con, ["ELUX-A.ST"], w, offset_days=1).get("ELUX-A.ST") for w in (w05, w06, w07, w08)}
    if a != {w05: 42.5, w06: None, w07: 92.4, w08: 49.73}:
        f.append(f"ELUX-A.ST entries {a}, want 42.5, none (2006), 92.4 (2007, on B's scale), 49.73")
    kept = con.execute("SELECT COUNT(*) FROM prices_cache WHERE symbol = 'ELUX-A.ST' AND volume > 0 AND trade_epoch"
                       " BETWEEN ? AND ?", [ep(w07), ep(w07 + timedelta(days=11))]).fetchone()[0]
    if kept != 7:
        f.append(f"ELUX-A.ST 2007 keeps {kept} traded rows, want 7")
    if sorted(g["date"] for g in st.get("sibling_gaps", [])) != ["2006-07-07", "2006-07-10", "2006-07-11", "2006-07-12"]:
        f.append(f"sibling gaps {st.get('sibling_gaps')}, want A's four 2006 prints")
    for years, one, why in (((2005, 2006), (), "one reference window"),
                            ((2005, 2006, 2007), (2005, 2007), "two reference days")):
        con, wins = elux_real_con(years, one)
        clean_price_cache(con, set(), wins, siblings="cap_inputs")
        got = get_prices(con, ["ELUX-A.ST"], w06, offset_days=1).get("ELUX-A.ST")
        if got != 30.05:
            f.append(f"ELUX-A.ST 2006 with {why}: entry {got}, want 30.05 (not tested)")
    return f


def t2_pref_failures():
    """Lines that trade apart from their sibling for real must not move.
    (1) LG Chem, deleveraging Korea 2004-04: common 051910.KS (55,000 on 5e5 shares) and pref 051915.KS
    (2.5e4), common over pref 2.24, 2.30, 2.13, 1.70, 1.66, 1.67, 1.44 by window, and a holiday on
    2004-04-05: nothing moves, entries 40,700 and 19,108. Before, 14 rows of both lines moved and both
    entries were lost. (2) Samsung Heavy's pref 010145.KS against 010140.KS (stock_eod rows of 2023-01
    and 2023-07; the other windows at their real median ratios, 32 to 42): in 2023-01 the zero-volume
    01-02 row (24.3 times the common) moves, in 2023-07 the zero-volume rows at 98,600 (14.5 times). The
    bar T moved was already off the reference (about 36), so the pair is not tested: entries 109,500
    and 53,500 on 74,434 shares. Before, the 2023-01 entry moved to 184,500 and the 2023-07 one was
    lost. (3) BP-B.L, a fixed-rate preference, against BP.L, 2016-01 rows: the zero-volume rows at 161
    (0.463 of BP.L, inside the band of the 0.373 reference) move; 01-07's 160.5 (0.475) sits within the
    band of that moved bar, so T's move opened no gap (BP.L fell): entry 160.5. Before, it was lost.
    (4) Lines that share one FY cap are not siblings (1789.HK and 1935.HK, crafted prices): 1935.HK's
    2025-04 entry stays at its print 27% under the pair's usual ratio. Before, it moved."""
    f = []
    # (1)
    wins = [date(y, m, 1) for y, m in ((2003, 10), (2004, 1), (2004, 4), (2004, 7), (2004, 10), (2005, 1), (2005, 4))]
    ratio = dict(zip(wins, (2.24, 2.30, 2.13, 1.70, 1.66, 1.67, 1.44)))
    rows = []
    for w in wins:
        for k, d in enumerate(weekdays(w, w + timedelta(days=11))):
            hol = d == date(2004, 4, 5)
            thin = hol or (w == wins[0] and k > 0) or (w == wins[1] and k > 4)
            rows += [("051910.KS", d, 55000 * 0.74, 55000.0, 0.0 if hol else 5e5),
                     ("051915.KS", d, 55000 / ratio[w] * 0.74, 55000 / ratio[w], 0.0 if thin else 2.5e4)]
    con = pair_con(rows, wins, [("051910.KS", "051915.KS")], closed=(date(2004, 4, 5),))
    st = clean_price_cache(con, set(), wins, siblings="cap_inputs")
    e = get_prices(con, ["051910.KS", "051915.KS"], date(2004, 4, 1), offset_days=1)
    if st.get("sibling_gap_rows") or abs(e.get("051910.KS", 0) - 40700) > 1e-6 or \
            abs(e.get("051915.KS", 0) - 55000 / 2.13 * 0.74) > 1e-6:
        f.append(f"LG Chem: {st.get('sibling_gap_rows')} rows moved, 2004-04 entries {e}, want none and 40,700 / 19,108")
    # (2)
    real = {date(2023, 1, 2): (123500, 0, 5080), date(2023, 1, 3): (109500, 7377, 4965),
            date(2023, 1, 4): (142000, 3750, 5050), date(2023, 1, 5): (184500, 7507, 4935),
            date(2023, 1, 6): (206500, 20863, 5000), date(2023, 1, 9): (190000, 8888, 5110),
            date(2023, 1, 10): (170500, 5944, 5060), date(2023, 1, 11): (211500, 15057, 5120),
            date(2023, 1, 12): (196500, 9613, 5090), date(2023, 7, 3): (98600, 0, 6810),
            date(2023, 7, 4): (98600, 0, 6940), date(2023, 7, 5): (98600, 0, 7060),
            date(2023, 7, 6): (53500, 74434, 7050), date(2023, 7, 7): (77400, 124284, 7100),
            date(2023, 7, 10): (42500, 58020, 7200), date(2023, 7, 11): (36350, 61315, 7540),
            date(2023, 7, 12): (32000, 61841, 8170)}
    med = {date(2022, 1, 1): 35.80, date(2022, 4, 1): 40.81, date(2022, 7, 1): 41.59, date(2022, 10, 1): 36.16,
           date(2023, 4, 1): 31.99}
    wins = sorted(list(med) + [date(2023, 1, 1), date(2023, 7, 1)])
    rows = [r for d, (p, v, c) in real.items() for r in (("010145.KS", d, float(p), float(p), float(v)),
                                                          ("010140.KS", d, float(c), float(c), 5e6))]
    for w, m in med.items():
        rows += [r for d in weekdays(w, w + timedelta(days=11))
                 for r in (("010145.KS", d, 5700 * m, 5700 * m, 500.0), ("010140.KS", d, 5700.0, 5700.0, 3e6))]
    con = pair_con(rows, wins, [("010140.KS", "010145.KS")])
    st = clean_price_cache(con, set(), wins, siblings="cap_inputs")
    e = {w: get_prices(con, ["010145.KS"], w, offset_days=1).get("010145.KS") for w in (date(2023, 1, 1), date(2023, 7, 1))}
    if st.get("sibling_gap_rows") or e != {date(2023, 1, 1): 109500.0, date(2023, 7, 1): 53500.0}:
        f.append(f"010145.KS: {st.get('sibling_gaps')}, entries {e}, want none moved and 109,500 / 53,500")
    # (3)
    real = {date(2016, 1, 4): (161.0, 0, 347.55), date(2016, 1, 5): (161.0, 0, 348.15),
            date(2016, 1, 6): (161.0, 0, 343.45), date(2016, 1, 7): (160.5, 4200, 337.7),
            date(2016, 1, 8): (160.5, 520, 328.7), date(2016, 1, 11): (160.5, 24, 328.05),
            date(2016, 1, 12): (160.5, 0, 323.1)}
    med = {date(2015, 1, 1): 0.4089, date(2015, 4, 1): 0.3586, date(2015, 7, 1): 0.3874, date(2015, 10, 1): 0.4238,
           date(2016, 4, 1): 0.4479, date(2016, 7, 1): 0.3285, date(2016, 10, 1): 0.3419, date(2017, 1, 1): 0.3205}
    wins = sorted(list(med) + [date(2016, 1, 1)])
    rows = [r for d, (p, v, c) in real.items() for r in (("BP-B.L", d, p, p, float(v)), ("BP.L", d, c, c, 3e7))]
    for w, m in med.items():
        rows += [r for d in weekdays(w, w + timedelta(days=11))
                 for r in (("BP-B.L", d, 400 * m, 400 * m, 1000.0), ("BP.L", d, 400.0, 400.0, 4e7))]
    con = pair_con(rows, wins, [("BP.L", "BP-B.L")])
    st = clean_price_cache(con, set(), wins, siblings="cap_inputs")
    e = get_prices(con, ["BP-B.L"], date(2016, 1, 1), offset_days=1).get("BP-B.L")
    if st.get("sibling_gap_rows") or e != 160.5:
        f.append(f"BP-B.L 2016-01: {st.get('sibling_gaps')}, entry {e}, want none moved and 160.5")
    # (4) unrelated companies with one coincidental FY cap (1789.HK and 1935.HK, FY2016 2,362,800,000) are
    # not siblings: 1935.HK's 2025-04 window opens on a zero-volume row and it then trades 27% lower
    wins = [date(y, m, 1) for y, m in ((2024, 1), (2024, 4), (2024, 7), (2024, 10), (2025, 1), (2025, 4), (2025, 7))]
    rows = []
    for w in wins:
        for k, d in enumerate(weekdays(w, w + timedelta(days=11))):
            low = w == date(2025, 4, 1)
            rows += [("1789.HK", d, 7.0, 7.0, 1e7),
                     ("1935.HK", d, 0.58 if low and k else 0.80, 0.58 if low and k else 0.80, 0.0 if low and not k else 1e5)]
    con = pair_con(rows, wins, [])
    cap_insert(con, [{"symbol": s, "filing_epoch": ep(date(y, 12, 31)), "market_cap": cap}
                     for s, y, cap in (("1789.HK", 2016, 2362800000.0), ("1935.HK", 2016, 2362800000.0),
                                       ("1789.HK", 2017, 5.1e9), ("1935.HK", 2017, 2.0e9))])
    st = clean_price_cache(con, set(), wins, siblings="cap_inputs")
    e = get_prices(con, ["1935.HK"], date(2025, 4, 1), offset_days=1).get("1935.HK")
    if st.get("sibling_gap_rows") or e != 0.58:
        f.append(f"1935.HK 2025-04: {st.get('sibling_gaps')}, entry {e}, want none moved and 0.58 (one shared FY)")
    return f


def t2_three_failures():
    """Annual windows 2005 to 2007, every pair at par outside 2006; 2006-07-05 is a market holiday.
    (1) Three classes: A (thin) beside B and C (liquid). A's 2006 window opens on a zero-volume row at
    par, which T moves; on 07-04 B prints 160 while A and C print 100. A's 07-04 row is off B's scale
    and on C's, so it stays: every sibling that can test a row must flag it. (2) The liquid line is
    never moved: L (1e6 shares) beside T (500); L's window opens on a zero-volume row and T prints at
    0.55 of L from 07-04. L keeps its rows (entry 07-04's). Before, L's rows off T's prints moved and
    L's entry was lost. (3) Only the leading run of off rows moves: D's window opens on a zero-volume
    row; D prints 55 on 07-04 (off E's scale), 100 on 07-06, 55 again on 07-07. 07-04 moves, 07-06 is
    the entry and stops the test, 07-07 stays. (4) A window where T moved only a later row is not
    tested: G opens on a real 130 print on 07-03 (H at 100), and only the 07-05 holiday row moves, so
    G's entry stays 07-03's."""
    wins, hol = [date(2005, 7, 1), date(2006, 7, 1), date(2007, 7, 1)], date(2006, 7, 5)
    rows = []
    for w in wins:
        for k, d in enumerate(weekdays(w, w + timedelta(days=11))):
            first, odd, mid = (w == wins[1] and k == 0), (w == wins[1] and k == 1), w == wins[1]
            rows += [("A.ST", d, 100.0 + k, 100.0, 0.0 if first else 500.0),
                     ("B.ST", d, 100.0, 160.0 if odd else 100.0, 1e6), ("C.ST", d, 100.0, 100.0, 2e6),
                     ("L.ST", d, 100.0 + k, 100.0, 0.0 if first else 1e6),
                     ("T.ST", d, 100.0, 55.0 if mid and k > 0 else 100.0, 500.0),
                     ("D.ST", d, 100.0 + k, 55.0 if mid and d in (date(2006, 7, 4), date(2006, 7, 7)) else 100.0,
                      0.0 if first else 500.0), ("E.ST", d, 100.0, 100.0, 1e6),
                     ("G.ST", d, 100.0 + k, 130.0 if first else 100.0, 500.0), ("H.ST", d, 100.0, 100.0, 1e6)]
    con = pair_con(rows, wins, [("A.ST", "B.ST", "C.ST"), ("L.ST", "T.ST"), ("D.ST", "E.ST"), ("G.ST", "H.ST")],
                   closed=(hol,))
    st = clean_price_cache(con, set(), wins, siblings="cap_inputs")
    e = get_prices(con, ["A.ST", "L.ST", "D.ST", "G.ST"], wins[1], offset_days=1)
    f = []
    if st.get("closed_dates", [{}])[0].get("date") != hol.isoformat():
        f.append(f"closed dates {st.get('closed_dates')}, want the 2006-07-05 holiday")
    for s, want, why in (("A.ST", 101.0, "07-04: off B's scale, on C's"), ("L.ST", 101.0, "the liquid line keeps its rows"),
                         ("D.ST", 103.0, "07-04 moves, 07-06 stops the test"), ("G.ST", 100.0, "T moved no first bar")):
        if e.get(s) != want:
            f.append(f"{s} 2006 entry {e.get(s)}, want {want} ({why})")
    if [(g["symbol"], g["date"]) for g in st.get("sibling_gaps", [])] != [("D.ST", "2006-07-04")]:
        f.append(f"sibling gaps {st.get('sibling_gaps')}, want D.ST's 07-04 alone")
    return f


# ---------------------------------------------------------------- F (flags only) and L

F_CASES = {
    # symbol: (entry adj, entry close, exit adj, exit close, calendar splits, want reasons)
    "3003.SR": (9.0, 24.0, 27.477, 32.69, [], ["band", "large_move"]),     # step 2.1x the close does not mirror
    "TSG.JO": (1392.0, 1401.0, 840.8, 1499.1, [], ["band"]),               # adjClose -39.6%, close +7.0%
    "2603.TW": (70.0, 155.0, 115.8, 140.0, [], ["band"]),                  # real dividend, still flagged (no repair)
    "SPLIT2": (100.0, 100.0, 60.0, 60.0, [], []),                          # 2:1 in both columns, no calendar row
    "SALEE.BK": (4.88, 5.92, 1.17, 1.41, [(date(2015, 5, 21), 4, 1)], ["large_move", "split"]),
    "BACKWARD": (10.0, 10.0, 11.0, 11.0, [(date(2015, 6, 1), 1, 5)], ["split"]),   # calendar only, smooth prices
    "DAVE": (10.0, 10.0, 31.74, 31.74, [], ["large_move"]),               # a real +217% move: listed, unchanged
    "PLAIN": (10.0, 10.0, 11.0, 11.0, [(date(2015, 6, 1), 2, 3)], []),     # ratio 1.5: under split_min
}


def f_failures(dc_cls=DataChecks, cfg=DATA_CHECKS_V1):
    d, x = date(2015, 4, 1), date(2015, 7, 1)
    rows, splits = [], []
    for s, (ea, ec, xa, xc, sp, _) in F_CASES.items():
        rows += [(s, date(2015, 4, 2), ea, ec, 1000.0), (s, date(2015, 7, 2), xa, xc, 1000.0)]
        splits += [(s, ep(day), num, den) for day, num, den in sp]
    con = cache(rows)
    con.execute("CREATE TABLE prices_dropped(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE,"
                " volume DOUBLE, reason VARCHAR, window_start BIGINT)")
    con.execute("CREATE TABLE splits(symbol VARCHAR, split_epoch BIGINT, numerator DOUBLE, denominator DOUBLE)")
    con.executemany("INSERT INTO splits VALUES (?, ?, ?, ?)", splits)
    before = con.execute("SELECT * FROM prices_cache ORDER BY ALL").fetchall()
    sd = [(s, *[get_prices(con, [s], t, offset_days=1).get(s) for t in (d, x)], 1e10) for s in F_CASES]
    dc = dc_cls("on", cfg)
    dc.prices(con, d, x, sd, 1, 1.0)
    f = []
    got = {e["symbol"]: e for e in dc.events if e["check"] == "factor_flag"}
    for s, (ea, ec, xa, xc, sp, want) in F_CASES.items():
        e = got.get(s)
        if sorted(e["reasons"] if e else []) != want:
            f.append(f"{s}: reasons {e['reasons'] if e else []}, want {want}")
        elif e and abs(e["r_adj"] - (xa / ea - 1)) > 1e-5:
            f.append(f"{s}: r_adj {e['r_adj']}")
    if con.execute("SELECT * FROM prices_cache ORDER BY ALL").fetchall() != before:
        f.append("F changed a price")
    lm = sorted(m["symbol"] for m in dc.large_moves)
    if lm != ["3003.SR", "DAVE", "SALEE.BK"]:
        f.append(f"large moves {lm}")
    if dc.factor_checked != len(F_CASES) or dc.row(d)["factor_flags"] != 6:
        f.append(f"counts: checked {dc.factor_checked}, flagged {dc.row(d)['factor_flags']}")
    return f


class NoFlags(DataChecks):
    """Mutant: F's detection stubbed (no split lookup, a band that holds everything)."""

    def _splits(self, con, spans):
        return {}


def f_mutant_cfg():
    cfg = copy.deepcopy(DATA_CHECKS_V1)
    cfg["factor"]["band"] = [0.0, float("inf")]
    return cfg


# ---------------------------------------------------------------- shared code against BASE

def merge_base():
    """The merge base of HEAD with origin/main: the run-window tests' default base ref."""
    r = subprocess.run(["git", "merge-base", "HEAD", "origin/main"], cwd=ROOT, capture_output=True, text=True)
    if r.returncode:
        raise SystemExit("FAIL: no merge base with origin/main; fetch it or pass --base REF")
    return r.stdout.strip()


def load_base(tmp, ref, name="data_utils.py"):
    """(module, source) of a root module (data_utils.py by default) at ref, loaded from tmp."""
    try:
        src = subprocess.run(["git", "show", f"{ref}:{name}"], cwd=ROOT, capture_output=True, text=True,
                             check=True).stdout
    except subprocess.CalledProcessError as e:
        raise SystemExit(f"FAIL: cannot read {name} at {ref} ({e.stderr.strip()}); fetch the full history")
    mod_name = f"{name[:-3]}_base_for_identity"
    path = os.path.join(tmp, mod_name + ".py")
    with open(path, "w") as fh:
        fh.write(src)
    spec = importlib.util.spec_from_file_location(mod_name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod, src


CHANGED = {"isin_dedup_sql", "filter_returns", "LtpExits", "get_benchmark_return", "generate_rebalance_dates"}
LTP_CHANGED = {"__init__", "fill", "_last_bars", "provenance", "results_block"}
# query_parquet's new timeout default, the limit it no longer passes on, and their docstring lines: the only
# edits it may carry
QUERY_PARQUET_EDITS = (("limit=1000000, timeout=", "limit=None, timeout="),
                       ("limit=None, timeout=300,", "limit=None, timeout=None,"),
                       ("limit=limit, timeout=timeout,", "timeout=timeout,"),
                       ("limit: int - max rows",
                        "limit: ignored - use LIMIT in the SQL. A result your plan's row cap cut loads as it is,\n"
                        "            with a line on stderr"),
                       ("timeout: int - query timeout in seconds",
                        "timeout: int, float or None - query timeout in seconds (None uses the plan default)"))


def ast_failures(base_src):
    """Every function, class and constant of BASE's data_utils is unchanged, except the names in CHANGED
    that gained optional arguments (and in LtpExits only the methods that carry them). For rebalance dates
    see rebalance_identity_failures and scripts/test_sector_grid.py. get_benchmark_return's
    exit_offset_days and LtpExits' end_date and results_block fractions come from the run window
    (scripts/test_run_window.py checks them off). query_parquet's timeout now defaults to None
    (scripts/test_cr_client_resources.py checks it), its limit is ignored (scripts/test_cr_client_row_limit.py
    checks it), and nothing else in it may differ."""
    for was, now in QUERY_PARQUET_EDITS:
        base_src = base_src.replace(was, now)
    old, new = ast.parse(base_src), ast.parse(open(os.path.join(ROOT, "data_utils.py")).read())

    def names(tree):
        out = {}
        for n in tree.body:
            if isinstance(n, (ast.FunctionDef, ast.ClassDef)):
                out[n.name] = n
            elif isinstance(n, ast.Assign) and len(n.targets) == 1 and isinstance(n.targets[0], ast.Name):
                out[n.targets[0].id] = n
        return out

    a, b = names(old), names(new)
    f = []
    for k, node in a.items():
        if k not in b:
            f.append(f"{k} removed")
        elif k not in CHANGED and ast.dump(node) != ast.dump(b[k]):
            f.append(f"{k} changed")
    ma = {n.name: n for n in a["LtpExits"].body if isinstance(n, ast.FunctionDef)}
    mb = {n.name: n for n in b["LtpExits"].body if isinstance(n, ast.FunctionDef)}
    for k, node in ma.items():
        if k not in LTP_CHANGED and (k not in mb or ast.dump(node) != ast.dump(mb[k])):
            f.append(f"LtpExits.{k} changed")
    imp = lambda t: {ast.dump(n) for n in t.body if isinstance(n, (ast.Import, ast.ImportFrom))}
    if not imp(old) <= imp(new):
        f.append("an import was removed")
    return f


def rebalance_identity_failures(base, generate=du.generate_rebalance_dates):
    """Compare calls without the new default_frequency and end_date keywords to BASE."""
    def outcome(fn, args):
        try:
            return fn(*args)
        except ValueError as exc:
            return ValueError, exc.args

    f = []
    for start, end in ((2000, 2025), (2024, 2024), (2025, 2024)):
        for frequency in ("monthly", "quarterly", "semi-annual", "annual", "custom"):
            for override in ((), (None,), ([],), ([4],), ([7],), ([10, 4],), ([0],)):
                args = (start, end, frequency, *override)
                if outcome(base.generate_rebalance_dates, args) != outcome(generate, args):
                    f.append(f"generate_rebalance_dates{args}")
    return f


def dedup_identity_failures(base):
    f = []
    for d in (date(2013, 1, 1), date(2024, 2, 29)):
        for off in (0, 1):
            for floor in (0.5, 1.0):
                for kw in ({}, {"window_days": 30}, {"isin_table": "m2", "prices_table": "p2"}):
                    args = ("SELECT symbol FROM c WHERE x > ?", d, off, floor)
                    if du.isin_dedup_sql(*args, **kw) != base.isin_dedup_sql(*args, **kw):
                        f.append(f"isin_dedup_sql{args[1:]} {kw}")
                    if du.isin_dedup_sql(*args, twin_key=False, **kw) != base.isin_dedup_sql(*args, **kw):
                        f.append(f"isin_dedup_sql(twin_key=False){args[1:]} {kw}")
    return f


def filter_identity_failures(base):
    rnd = random.Random(20261030)
    pool = [None, 0.0, -1.0, 0.4, 0.99, 1.0, 1.5, 3.0, 10.0, 25.0, 100.0, 1e4]
    f = []
    for i in range(10000):
        rows = [(f"S{j}", rnd.choice(pool) if rnd.random() < 0.3 else rnd.uniform(0.01, 200),
                 rnd.choice(pool) if rnd.random() < 0.3 else rnd.uniform(0.01, 900), rnd.uniform(1e6, 1e12))
                for j in range(rnd.randint(0, 6))]
        kw = rnd.choice([{}, {"min_entry_price": 0.5}, {"max_single_return": 3.0}, {"min_entry_price": 0.0}])
        if filter_returns(rows, **kw) != base.filter_returns(rows, **kw):
            f.append(f"filter_returns {rows} {kw}")
            break
    return f


class LtpClient:
    """Serves delisted_companies and runs the remote stock_eod SQL locally; records every SQL."""

    def __init__(self, src):
        self.src, self.sqls = src, []

    def query(self, sql, **_kw):
        self.sqls.append(sql)
        cur = self.src.execute(sql)
        cols = [c[0] for c in cur.description]
        return [dict(zip(cols, r)) for r in cur.fetchall()]


def ltp_identity_failures(base):
    """LtpExits(traded_only=False) sends BASE's SQL, builds BASE's temp table and returns BASE's fills."""
    src = duckdb.connect()
    src.execute("CREATE TABLE delisted_companies(symbol VARCHAR, delistedDate DATE)")
    src.execute("INSERT INTO delisted_companies VALUES ('DL', '2018-05-20'), ('OLD', '2001-01-01')")
    src.execute("CREATE TABLE stock_eod(symbol VARCHAR, date VARCHAR, dateEpoch BIGINT, adjClose DOUBLE, close DOUBLE,"
                " volume DOUBLE)")
    d, x = date(2018, 4, 1), date(2018, 7, 1)
    for s, last in (("DL", date(2018, 5, 15)), ("OLD", date(2018, 6, 20)), ("GAP", date(2018, 6, 1))):
        for k, day in enumerate(weekdays(date(2018, 3, 1), last)):
            src.execute("INSERT INTO stock_eod VALUES (?, ?, ?, ?, ?, ?)",
                        [s, day.isoformat(), ep(day), 10.0 + 0.1 * k, 11.0, 0.0 if k % 7 == 6 else 100.0])
    out = []
    for mod in (base, du):
        con = duckdb.connect()
        con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE)")
        for s in ("DL", "OLD", "GAP"):
            con.execute("INSERT INTO prices_cache VALUES (?, ?, 10)", [s, ep(date(2018, 4, 2))])
        schemas, orig = [], mod.remove_price_oscillations

        def spy(c, *a, **k):
            schemas.append(c.execute("DESCRIBE prices_cache").fetchall())
            return orig(c, *a, **k)

        mod.remove_price_oscillations = spy
        try:
            client = LtpClient(src)
            ltp = mod.LtpExits(client, con) if mod is base else mod.LtpExits(client, con, traded_only=False)
            fill = ltp.fill(["DL", "OLD", "GAP"], {s: 10.0 for s in ("DL", "OLD", "GAP")}, {}, d, x, offset_days=1)
        finally:
            mod.remove_price_oscillations = orig
        out.append((client.sqls, schemas, fill, ltp.provenance()))
    f = []
    for i, label in enumerate(("SQL sent", "temp table schema", "fills", "provenance")):
        if out[0][i] != out[1][i]:
            f.append(f"LtpExits {label}: {first_diff(out[0][i], out[1][i])}")
    if not out[0][2]:
        f.append("the LTP identity case filled nothing: it would test nothing")
    return f


def ltp_src(rows):
    """The remote side of an LTP fill: no delisting rows, stock_eod (symbol, date, adjClose, close, volume)."""
    src = duckdb.connect()
    src.execute("CREATE TABLE delisted_companies(symbol VARCHAR, delistedDate DATE)")
    src.execute("CREATE TABLE stock_eod(symbol VARCHAR, date VARCHAR, dateEpoch BIGINT, adjClose DOUBLE, close DOUBLE,"
                " volume DOUBLE)")
    src.executemany("INSERT INTO stock_eod VALUES (?, ?, ?, ?, ?, ?)",
                    [(s, day.isoformat(), ep(day), a, c, v) for s, day, a, c, v in rows])
    return src


def ltp_traded_failures():
    """traded_only=True: a line with a traded row in its LTP window (entry bar, exit date] loses its
    zero-volume rows over the fetched span; fills carry ltp_close and ltp_volume. HALT trades only on
    its entry bar and then prints zero-volume repeats: like a T window with no traded row, it keeps
    them, and fills at the last one."""
    rows = [("Z", day, 10.0, 12.0, 100.0) for day in weekdays(date(2018, 3, 1), date(2018, 5, 15))]
    rows += [("Z", date(2018, 3, 17), 10.0, 12.0, 0.0),    # zero-volume context row before the entry bar
             ("Z", date(2018, 5, 16), 15.0, 18.0, 0.0)]
    rows += [("HALT", date(2018, 4, 2), 10.0, 12.0, 900.0)]
    rows += [("HALT", day, 10.0 if day < date(2018, 6, 28) else 9.5, 12.0, 0.0)
             for day in (date(2018, 4, 3), date(2018, 5, 1), date(2018, 6, 28))]
    src = ltp_src(rows)
    con = duckdb.connect()
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE, volume DOUBLE)")
    for s in ("Z", "HALT"):
        con.execute("INSERT INTO prices_cache VALUES (?, ?, 10, 12, 100)", [s, ep(date(2018, 4, 2))])
    f = []
    for traded, want in ((False, {"Z": 15.0, "HALT": 9.5}), (True, {"Z": 10.0, "HALT": 9.5})):
        ltp = du.LtpExits(LtpClient(src), con, traded_only=traded)
        got = ltp.fill(["Z", "HALT"], {"Z": 10.0, "HALT": 10.0}, {}, date(2018, 4, 1), date(2018, 7, 1), offset_days=1)
        if got != want:
            f.append(f"traded_only={traded}: fill {got}, want {want}")
        p = ltp.provenance()
        z = next((x for x in ltp.fills if x["symbol"] == "Z"), {})
        if traded and not (p["traded_only"] and p["zero_volume_rows_moved"] == 2
                           and z.get("ltp_close") == 12.0 and z.get("ltp_volume") == 100.0):
            f.append(f"traded_only provenance {p}")
        if not traded and ("traded_only" in p or "ltp_close" in z):
            f.append("traded_only=False adds nothing")
    return f


def ltp_large_move_failures():
    """L on LTP fills: JUMP fills at +300%, DROP at -70%, FLAT at +10%. The ltp block lists the two
    large moves and flags them on their fills; the window-bar block stays empty (strip_ltp equality)."""
    d, x = date(2013, 4, 1), date(2013, 7, 1)
    path = {"JUMP": (10.0, 20.0, 40.0), "DROP": (10.0, 6.0, 3.0), "FLAT": (10.0, 10.5, 11.0)}
    rows = [(s, day, p, p, 500.0) for s, ps in path.items()
            for day, p in zip((date(2013, 4, 2), date(2013, 5, 2), date(2013, 6, 20)), ps)]
    con = duckdb.connect()
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE, volume DOUBLE)")
    con.execute("CREATE TABLE splits(symbol VARCHAR, split_epoch BIGINT, numerator DOUBLE, denominator DOUBLE)")
    for s in path:
        con.execute("INSERT INTO prices_cache VALUES (?, ?, 10, 10, 1000)", [s, ep(date(2013, 4, 2))])
    ltp = du.LtpExits(LtpClient(ltp_src(rows)), con, traded_only=True)
    fill = ltp.fill(list(path), {s: 10.0 for s in path}, {}, d, x, offset_days=1, min_entry_price=1.0)
    f = []
    if fill != {"JUMP": 40.0, "DROP": 3.0, "FLAT": 11.0}:
        f.append(f"fills {fill}")
    block = ltp.results_block("ltp", [], 4, 0.02)
    dc = DataChecks("on")
    dc.annotate_ltp(con, ltp, block)
    lm = [(m.get("symbol"), m.get("return")) for m in block.get("large_moves", [])]
    if lm != [("DROP", -0.7), ("JUMP", 3.0)] or block.get("large_move_fills") != 2:
        f.append(f"ltp large moves {lm}, count {block.get('large_move_fills')}")
    fc = {x["symbol"]: x.get("factor_check", {}) for x in block["fills"]}
    for s, want in (("JUMP", ["large_move"]), ("DROP", ["large_move"]), ("FLAT", [])):
        if fc[s].get("reasons") != want or fc[s].get("flagged") != bool(want):
            f.append(f"{s} factor_check {fc[s]}, want reasons {want}")
    if block.get("factor_flagged") != 2:
        f.append(f"factor_flagged {block.get('factor_flagged')}")
    if dc.large_moves or dc.events:
        f.append("an LTP fill reached the window-bar block")
    return f


# real stock_eod rows (yymmdd close adjClose volume): RAM.BK around its 2018-01 holding, 600875.SS around 2006-01
RAM_ROWS = (
    "171204 29.4 5.5 0|171206 29.4 5.5 0|171207 29.4 25.12 15000|171208 29.4 5.5 0|171212 29.4 5.5 0|171213 29.4 5.5 0|"
    "171214 29.4 5.5 0|171215 29.4 5.5 0|171218 29.16 24.92 10000|171219 29.16 5.45 0|171220 29.16 5.45 0|"
    "171221 29.16 5.45 0|171222 29.9 25.55 5000|171225 29.9 5.59 0|171226 29.9 5.59 0|171227 29.6 25.29 35000|"
    "171228 29.6 5.53 0|171229 29.7 25.38 5000|180103 29.5 5.51 5000|180104 29.5 25.21 5000|180105 29.5 5.51 0|"
    "180108 29.5 5.51 5000|180109 29.3 25.04 10000|180110 29.3 5.48 0|180111 29.3 5.48 0|180112 29.3 5.48 0|"
    "180115 29.3 5.48 0|180116 29.5 25.21 5000|180117 29.3 25.04 5000|180118 29.22 24.97 15000|"
    "180119 29.22 5.46 15000|180122 29.4 25.12 25000|180123 29.4 5.5 5000|180124 29.5 25.21 30000|"
    "180125 29.32 25.05 65000|180126 29.32 5.48 0|180129 29.38 25.11 10000|180130 29.36 25.09 10000|"
    "180131 29.36 5.49 20000|180201 29.3 25.04 5000|180202 29.3 5.48 0|180205 29.3 5.48 0|180206 28.4 24.27 85000|"
    "180207 28.3 24.18 10000|180208 29.3 25.04 35000|180209 29.5 5.51 5000|180212 29.8 25.46 85000|"
    "180213 29.5 5.51 0|180214 30 25.64 125000|180215 29.92 25.57 45000|180216 29.92 5.59 0|"
    "180219 29.98 25.62 10000|180220 29.96 25.6 10000|180221 30 25.64 20000|180222 29.92 25.57 20000|"
    "180223 30 5.61 0|180226 30 5.61 0|180227 30 5.61 0|180228 30 5.61 0|180302 29.18 24.93 30000|"
    "180305 29 24.78 20000|180306 29 5.42 5000|180307 29 5.42 0|180308 29 24.78 25000|180309 29 5.42 0|"
    "180312 29 5.42 0|180313 28.3 24.18 30000|180314 28.3 5.29 0|180315 28.3 5.29 0|180316 28.5 24.35 20000|"
    "180319 28.5 5.33 0|180320 28.5 5.33 0|180321 28.5 5.33 0|180322 28.5 5.33 0|180323 28.5 5.33 0|"
    "180326 28.5 5.34 0|180327 28.5 5.34 0|180328 28.5 5.34 0|180329 28.5 5.34 0|180330 28.5 5.34 0")
REFORM_ROWS = (
    "051205 4.37 2.79 873626|051206 4.44 2.83 801652|051207 4.37 2.78 631222|051208 4.43 2.82 956682|"
    "051209 5.63 4.49 753292|051212 4.58 2.92 1505918|051213 4.59 2.93 1565842|051214 4.59 2.93 2055338|"
    "051215 4.59 2.93 3208008|051216 5.84 4.65 2525986|051219 4.6 2.93 935072|051220 4.58 2.92 736276|"
    "051221 5.82 4.64 534620|051222 4.81 3.07 3701252|051223 6.11 4.88 2914366|051226 4.82 3.07 1556698|"
    "051227 4.85 3.09 990570|051228 4.94 3.15 4305274|051229 4.89 3.11 3389974|051230 6.2 4.95 1498770|"
    "060103 4.99 3.18 2773030|060104 5.04 3.21 2725854|060105 5.02 3.2 4204850|060106 6.38 5.08 3310900|"
    "060109 5.47 3.49 13752880|060110 5.48 3.49 10829018|060111 6.95 5.55 6909190|060112 5.52 3.51 4387512|"
    "060113 7.01 5.59 3454728|060116 5.09 3.24 7012026|060117 5.25 3.34 5521270|060118 5.47 3.48 6942366|"
    "060119 5.49 3.5 9451630|060120 6.97 5.56 7442214|060123 5.5 3.5 6317626|060124 5.57 3.55 4974500|"
    "060125 7.07 5.64 2201610|060206 5.52 3.51 4805758|060207 5.87 3.74 8739264|060208 5.76 3.67 6881298|"
    "060209 6.15 3.91 10925720|060210 7.8 6.22 8602912|060213 6.3 4.01 5023876|060214 6.16 3.92 6687646|"
    "060215 5.84 3.72 6918236|060216 5.79 3.69 5447420|060217 7.36 5.87 3959128|060220 5.87 3.74 3859898|"
    "060221 5.83 3.71 3390512|060222 5.89 3.75 3419672|060223 6.14 3.91 6563168|060224 7.8 6.22 5167840|"
    "060227 7.8 6.22 0|060228 7.8 6.22 0|060301 7.8 6.22 0|060302 7.8 6.22 0|060303 7.8 6.22 0|060306 7.8 6.22 0|"
    "060307 7.8 6.22 0|060308 7.8 6.22 0|060309 7.8 6.22 0|060310 7.8 6.22 0|060313 7.8 6.22 0|060314 7.8 6.22 0|"
    "060315 7.8 6.22 0|060316 6.05 3.85 6760646|060317 7.68 6.13 5323334|060320 6.07 3.86 3294532|"
    "060321 6.18 3.94 4826392|060322 6.11 3.89 3800302|060323 6.08 3.87 6256488|060324 7.72 6.16 4926360|"
    "060327 7.72 6.16 0|060328 7.72 6.16 0|060329 7.72 6.16 0|060330 7.72 6.16 0|060331 7.72 6.16 0")


def real_rows(symbol, packed):
    """(symbol, day, adjClose, close, volume) from a packed 'yymmdd close adjClose volume|...' string."""
    out = []
    for item in packed.split("|"):
        d, c, a, v = item.split()
        out.append((symbol, date(2000 + int(d[:2]), int(d[2:4]), int(d[4:])), float(a), float(c), float(v)))
    return out


def ltp_basis_failures():
    """An LTP fill on the other side of a feed whose adjClose basis flips row by row books the close's
    move. RAM.BK 2018-01 (its real rows): adjClose alternates between about close / 5.35 and close x
    0.855 on consecutive rows while the close runs 29.5 to 28.5; the entry bar (01-03) sits on the low
    basis and the last traded bar (03-16) on the high one, so the adjClose fill books +341.9%. The fill
    now books 5.51 x 28.5 / 29.5 (-3.4%), keeps 24.35 as ltp_adj, basis 'close', counted once, and F
    still flags its drift. Not repaired: 600875.SS 2006-01 (its real rows: the close alternates with the
    adjClose, two interleaved price series, so the close is no steadier; +93.7% kept), STEP (adjClose /
    close steps once by 1.25 and stays: no reversal), SAME (RAM's rows, entry on the fill's basis:
    drift in the band), LATE (one step before the exit date, the flipping only after it: rows past
    the window end never count), MID (adjClose / close alternates 0.55 and 0.50 row by row, a move
    of 10% where a flip needs more than 15%, with a steady close; entry on 0.55, last bar on 0.50, so
    the drift of 0.909 is out of the band, and the fill keeps its adjClose) and BACK (adjClose / close
    steps from 0.8 to 0.5 before the entry bar and back to 0.8 after it: two flips, one reversal,
    under the two needed, so the fill keeps its adjClose and F flags its drift of 1.6)."""
    rows = real_rows("RAM.BK", RAM_ROWS) + real_rows("600875.SS", REFORM_ROWS)
    rows += [("SAME", d, a, c, v) for _, d, a, c, v in real_rows("RAM.BK", RAM_ROWS)]
    step = {d: ((10 + 0.01 * k) * (0.797 if d >= date(2010, 2, 15) else 0.637), 10 + 0.01 * k)
            for k, d in enumerate(weekdays(date(2009, 12, 1), date(2010, 3, 31)))}
    rows += [("STEP", d, a, c, 1e5) for d, (a, c) in step.items()]
    late = {d: ((20 + 0.01 * k) * (0.2 if d < date(2012, 3, 1) else 0.8 if d < date(2012, 4, 2) or k % 2 else 0.2),
                20 + 0.01 * k) for k, d in enumerate(weekdays(date(2011, 12, 1), date(2012, 5, 15)))}
    rows += [("LATE", d, a, c, 1e5) for d, (a, c) in late.items()]
    mid = {d: ((30 + 0.01 * k) * (0.55 if k % 2 == 0 else 0.50), 30 + 0.01 * k)
           for k, d in enumerate(weekdays(date(2016, 12, 1), date(2017, 3, 16)))}
    mid_entry = next(d for d in mid if d >= date(2017, 1, 3) and abs(mid[d][0] / mid[d][1] - 0.55) < 1e-9)
    mid_last = max(d for d in mid if abs(mid[d][0] / mid[d][1] - 0.50) < 1e-9)
    rows += [("MID", d, a, c, 1e5) for d, (a, c) in mid.items() if d <= mid_last]
    back = {d: ((20 + 0.01 * k) * (0.5 if date(2016, 1, 1) <= d < date(2016, 2, 15) else 0.8), 20 + 0.01 * k)
            for k, d in enumerate(weekdays(date(2015, 12, 1), date(2016, 3, 31)))}
    rows += [("BACK", d, a, c, 1e5) for d, (a, c) in back.items()]
    con = duckdb.connect()
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE, volume DOUBLE)")
    con.execute("CREATE TABLE splits(symbol VARCHAR, split_epoch BIGINT, numerator DOUBLE, denominator DOUBLE)")
    entry = {"RAM.BK": (date(2018, 1, 3), 5.51, 29.5), "600875.SS": (date(2006, 1, 3), 3.18, 4.99),
             "SAME": (date(2018, 1, 4), 25.21, 29.5), "STEP": (date(2010, 1, 4), *step[date(2010, 1, 4)]),
             "LATE": (date(2012, 1, 3), *late[date(2012, 1, 3)]), "MID": (mid_entry, *mid[mid_entry]),
             "BACK": (date(2016, 1, 4), *back[date(2016, 1, 4)])}
    for s, (d, a, c) in entry.items():
        con.execute("INSERT INTO prices_cache VALUES (?, ?, ?, ?, 1000)", [s, ep(d), a, c])
    ltp = du.LtpExits(LtpClient(ltp_src(rows)), con, traded_only=True)
    got = {}
    for s, d, x in (("RAM.BK", date(2018, 1, 1), date(2018, 4, 1)), ("600875.SS", date(2006, 1, 1), date(2006, 4, 1)),
                    ("SAME", date(2018, 1, 3), date(2018, 4, 1)), ("STEP", date(2010, 1, 1), date(2010, 4, 1)),
                    ("LATE", date(2012, 1, 2), date(2012, 4, 1)), ("MID", date(2017, 1, 2), date(2017, 4, 1)),
                    ("BACK", date(2016, 1, 1), date(2016, 4, 1))):
        got.update(ltp.fill([s], {s: entry[s][1]}, {}, d, x, offset_days=1, min_entry_price=1.0))
    f = []
    want = {"RAM.BK": 5.51 * 28.5 / 29.5, "600875.SS": 6.16, "SAME": 24.35, "STEP": step[date(2010, 3, 31)][0],
            "LATE": late[date(2012, 3, 30)][0], "MID": mid[mid_last][0], "BACK": back[date(2016, 3, 31)][0]}
    for s, px in want.items():
        if got.get(s) is None or abs(got[s] / px - 1) > 1e-9:
            f.append(f"{s}: fill {got.get(s)}, want {px:.6g} ({px / entry[s][1] - 1:+.1%})")
    rec = {x["symbol"]: x for x in ltp.fills}
    r = rec.get("RAM.BK", {})
    if r.get("basis") != "close" or r.get("ltp_adj") != 24.35 or r.get("ltp") != got.get("RAM.BK"):
        f.append(f"RAM.BK fill record {r}, want basis close, ltp_adj 24.35 and ltp the booked price")
    if any("basis" in rec.get(s, {}) or "ltp_adj" in rec.get(s, {})
           for s in ("600875.SS", "SAME", "STEP", "LATE", "MID", "BACK")):
        f.append("a fill that keeps its adjClose carries a basis")
    block = ltp.results_block("ltp", [], 4, 0.02)
    if block.get("close_basis_fills") != 1:
        f.append(f"close_basis_fills {block.get('close_basis_fills')}, want 1")
    DataChecks("on").annotate_ltp(con, ltp, block)
    fc = {x["symbol"]: x["factor_check"] for x in block["fills"]}
    if fc["RAM.BK"]["reasons"] != ["band"] or abs(fc["RAM.BK"]["drift"] - 4.5743) > 1e-3:
        f.append(f"RAM.BK factor_check {fc['RAM.BK']}, want the band flag on its adjClose drift 4.574")
    if fc["BACK"]["reasons"] != ["band"] or abs(fc["BACK"]["drift"] - 1.6) > 1e-9:
        f.append(f"BACK factor_check {fc['BACK']}, want the band flag on its drift 1.6")
    if [m["symbol"] for m in block["large_moves"]] != ["LATE"] or fc["SAME"]["flagged"]:
        f.append(f"large moves {[m['symbol'] for m in block['large_moves']]}, want LATE alone (RAM.BK books -3.4%); "
                 f"SAME {fc['SAME']}, want no flag")
    return f


# ---------------------------------------------------------------- S: stale repeats (dc-2)

S_D, S_X = date(2025, 7, 1), date(2026, 7, 1)


def s_window_rows():
    """Window rows for rule S, rebalance dates S_D and S_X (windows S_D to S_D + 11 days):
    RUN4 four identical traded rows from S_D, then trading; RUN3 three; GAPPY (PTNM's shape) a traded bar
    copied three times between zero-volume rows; VOL (the same close, a new volume each day) and CLS (the
    same volume, a new close each day); DUP a run of four dates whose second date holds two identical rows,
    and DUP3 three dates with one doubled; SPLIT two identical rows in each of the two windows; SPY, the
    benchmark, a run of six."""
    days = list(weekdays(S_D, S_D + timedelta(days=11)))   # 07-01 .. 07-11, nine weekdays
    rows = []
    for i, d in enumerate(days):
        rows.append(("RUN4", d, 10.0, 10.0, 500.0) if i < 4 else ("RUN4", d, 10.5 + i, 10.5 + i, 600.0 + i))
        rows.append(("RUN3", d, 20.0, 20.0, 500.0) if i < 3 else ("RUN3", d, 21.0 + i, 21.0 + i, 600.0 + i))
        rows.append(("GAPPY", d, 10.39, 10.39, 1490634.0 if i in (0, 2, 4, 6) else 0.0))
        rows.append(("VOL", d, 30.0, 30.0, 100.0 + i))
        rows.append(("CLS", d, 40.0 + i, 40.0 + i, 100.0))
        rows.append(("SPY", d, 600.0, 600.0, 9e6) if i < 6 else ("SPY", d, 601.0 + i, 601.0 + i, 9e6 + i))
        if i < 4:
            rows += [("DUP", d, 5.0, 5.0, 300.0)] * (2 if i == 1 else 1)
        if i < 3:
            rows += [("DUP3", d, 6.0, 6.0, 300.0)] * (2 if i == 1 else 1)
        if i < 2:
            rows.append(("SPLIT", d, 7.0, 7.0, 400.0))
    for i, d in enumerate(weekdays(S_X, S_X + timedelta(days=11))):
        rows += [(s, d, 11.0 + i, 11.0 + i, 700.0 + i) for s in ("RUN4", "RUN3", "VOL", "CLS")]
        if i < 2:
            rows.append(("SPLIT", d, 7.0, 7.0, 400.0))
    return rows


def s_window_failures(m=du):
    """Rule S in check T's windows. Under dc-2: RUN4 loses its rows 2-4 (reason stale_repeat), so its
    next-day entry bar moves to the first row after the run (an entry_bar event); GAPPY loses its
    zero-volume rows to rule 2 and its copies 2-4 to S; DUP loses both rows of its second date and its
    third and fourth; nothing else moves (RUN3, VOL, CLS, DUP3, SPLIT across two windows, the benchmark).
    Under dc-1 nothing moves for S and the stats carry no stale_repeat key."""
    days = list(weekdays(S_D, S_D + timedelta(days=11)))
    want = {("RUN4", d) for d in days[1:4]} | {("GAPPY", d) for d in (days[2], days[4], days[6])} | \
        {("DUP", d) for d in days[1:4]}
    f = []
    for cfg in (m.DATA_CHECKS_V2, m.DATA_CHECKS_V1):
        con = cache(s_window_rows())
        stats = m.clean_price_cache(con, ["'SPY'"], [S_D, S_X], cfg=cfg)
        got = {(s, utc_date(e)) for s, e in con.execute(
            "SELECT symbol, trade_epoch FROM prices_dropped WHERE reason = 'stale_repeat'").fetchall()}
        n = con.execute("SELECT COUNT(*) FROM prices_dropped WHERE reason = 'stale_repeat'").fetchone()[0]
        if cfg is m.DATA_CHECKS_V1:
            if got or "stale_repeat" in stats["rows_moved"]:
                f.append(f"dc-1 moved {sorted(got)} for S, rows_moved {stats['rows_moved']}")
            continue
        if got != want:
            f.append(f"dc-2 moved {sorted(got - want)} it must keep and kept {sorted(want - got)}")
        if stats["rows_moved"].get("stale_repeat") != n or n != 10:   # DUP's second date is two rows
            f.append(f"rows_moved.stale_repeat {stats['rows_moved'].get('stale_repeat')}, {n} rows dropped, want 10")
        if con.execute("SELECT COUNT(*) FROM prices_dropped WHERE symbol = 'GAPPY' AND reason = 'zero_volume'"
                       ).fetchone()[0] != 5:   # its odd-numbered weekdays
            f.append("GAPPY's zero-volume rows did not go to rule 2 first")
        dc = m.DataChecks("on", cfg)
        e = get_prices(con, ["RUN4"], S_D, offset_days=1).get("RUN4")
        x = get_prices(con, ["RUN4"], S_X, offset_days=1).get("RUN4")
        dc.prices(con, S_D, S_X, [("RUN4", e, x, 1e10)], 1, 1.0, held=False)
        ev = [v for v in dc.events if v["symbol"] == "RUN4"]
        if not (e == 10.5 + 4 and len(ev) == 1 and ev[0]["check"] == "entry_bar"
                and ev[0]["first_bar"]["reason"] == "stale_repeat" and ev[0]["used_bar"]["date"] == days[4].isoformat()):
            f.append(f"RUN4 entry {e}, events {ev}: want the entry on {days[4]} and one entry_bar event")
    return f


def s_ptnm_src():
    """PTNM's shape (stock_eod 2025-06 to 2026-07, NASDAQ): trading to 2025-10-03 (12.12 then 10.39 on
    1,490,634 shares), then 10.39 on zero volume every weekday to 2026-07-07, with the 2025-10-03 bar
    printed again on 2025-11-25, 2025-12-09, 2026-01-30 and 2026-02-10; the last two at epochs just before
    midnight UTC (23:56:40 and 23:50:00 the day before), as stock_eod carries them. Delisted 2026-07-16.
    Plus X (a run of 3 copies to the exit date and a 4th after it) and Y (its entry bar copied three times,
    no other trade)."""
    src = duckdb.connect()
    src.execute("CREATE TABLE delisted_companies(symbol VARCHAR, delistedDate DATE)")
    src.execute("INSERT INTO delisted_companies VALUES ('PTNM', '2026-07-16')")
    src.execute("CREATE TABLE stock_eod(symbol VARCHAR, date VARCHAR, dateEpoch BIGINT, adjClose DOUBLE, close DOUBLE,"
                " volume DOUBLE)")
    copies = {date(2025, 11, 25): 0, date(2025, 12, 9): 0, date(2026, 1, 30): -200, date(2026, 2, 10): -600}
    rows = []
    trading = list(weekdays(date(2025, 6, 2), date(2025, 10, 2)))
    for k, d in enumerate(trading):
        px = 12.12 if d == trading[-1] else round(8.0 + 0.03 * k, 2)
        rows.append(("PTNM", d, ep(d), px, px, 500000.0 + k))
    rows.append(("PTNM", date(2025, 10, 3), ep(date(2025, 10, 3)), 10.39, 10.39, 1490634.0))
    for d in weekdays(date(2025, 10, 6), date(2026, 7, 7)):
        rows.append(("PTNM", d, ep(d) + copies.get(d, 0), 10.39, 10.39, 1490634.0 if d in copies else 0.0))
    for k, d in enumerate(weekdays(date(2025, 6, 2), date(2026, 7, 31))):
        traded = d <= date(2025, 9, 1)
        copy = d in (date(2025, 9, 2), date(2025, 10, 1), date(2026, 6, 1), date(2026, 7, 10))
        rows.append(("X", d, ep(d), round(30.0 + 0.01 * k, 2) if traded else 33.0,
                     round(30.0 + 0.01 * k, 2) if traded else 33.0, 1000.0 + k if traded else 777.0 if copy else 0.0))
        rows.append(("Y", d, ep(d), 15.0, 15.0, 333.0 if d in (date(2025, 7, 2), date(2025, 8, 1), date(2025, 9, 2),
                                                              date(2025, 10, 1)) else 0.0))
    src.executemany("INSERT INTO stock_eod VALUES (?, ?, ?, ?, ?, ?)",
                    [(s, d.isoformat(), e, a, c, v) for s, d, e, a, c, v in rows])
    return src


def s_ltp_failures(m=du):
    """Rule S on LTP fills (traded_only, remote). PTNM bought 2025-07-02 at 8.76 and held to 2026-07-01:
    under dc-1 its fill reads the last copy, 2026-02-09 (by epoch) at 10.39, as asset growth's committed US
    file does; under dc-2 the four copies go and the fill lands on its last real trade, 2025-10-03 at 10.39,
    with stale_rows_moved 4. X's 4th copy falls after the exit date, so its run to the exit date is three
    rows and its fill stays on its last copy. Y's only trades after its entry bar are copies of it: under
    dc-2 they go and Y takes the missing-exit path. dc-2 with local=True raises."""
    con = duckdb.connect()
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE, volume DOUBLE)")
    ent = {"PTNM": 8.03, "X": 30.01, "Y": 15.0}
    for s, px in ent.items():
        con.execute("INSERT INTO prices_cache VALUES (?, ?, ?, ?, 1000)", [s, ep(date(2025, 7, 2)), px, px])
    f = []
    for cfg in (m.DATA_CHECKS_V1, m.DATA_CHECKS_V2):
        ltp = m.LtpExits(LtpClient(s_ptnm_src()), con, traded_only=True, cfg=cfg)
        got = ltp.fill(["PTNM", "X", "Y"], ent, {}, S_D, S_X, offset_days=1, min_entry_price=1.0)
        bars = {x["symbol"]: x["last_bar"] for x in ltp.fills}
        p = ltp.provenance()
        if cfg is m.DATA_CHECKS_V1:
            want, want_bars = {"PTNM": 10.39, "X": 33.0, "Y": 15.0}, {"PTNM": "2026-02-09", "X": "2026-06-01",
                                                                     "Y": "2025-10-01"}
            if "stale_rows_moved" in p:
                f.append("dc-1 provenance carries stale_rows_moved")
        else:
            want, want_bars = {"PTNM": 10.39, "X": 33.0}, {"PTNM": "2025-10-03", "X": "2026-06-01"}
            if p.get("stale_rows_moved") != 7:   # PTNM's 4 copies and Y's 3
                f.append(f"dc-2 stale_rows_moved {p.get('stale_rows_moved')}, want 7")
        if got != want or bars != want_bars:
            f.append(f"{cfg['version']}: fills {got} on {bars}, want {want} on {want_bars}")
    try:
        m.LtpExits(LtpClient(s_ptnm_src()), con, local=True, traded_only=True, cfg=m.DATA_CHECKS_V2)
        f.append("dc-2 with local=True did not raise: the local path doesn't apply rule S")
    except ValueError:
        pass
    return f


def s_block_failures(m=du):
    """dc-2's results block: version dc-2, rule S in its rules, rows_moved.stale_repeat counted (0 before any
    clean, in both modes); a dc-1 block keeps its three rows_moved keys and no rule S."""
    f = []
    for mode in m.DataChecks.MODES:
        b2, b1 = m.DataChecks(mode, m.DATA_CHECKS_V2).block(), m.DataChecks(mode, m.DATA_CHECKS_V1).block()
        if (b2["version"], b2["counts"]["rows_moved"].get("stale_repeat"), "stale_repeat" in b2["rules"]) != \
                ("dc-2", 0, True):
            f.append(f"{mode} dc-2 block: {b2['version']} {b2['counts']['rows_moved']}")
        if set(b1["counts"]["rows_moved"]) != {"closed_day", "zero_volume", "nonpositive_price"} or \
                "stale_repeat" in b1["rules"]:
            f.append(f"{mode} dc-1 block gained rule S: {b1['counts']['rows_moved']}")
    if {k: v for k, v in m.DATA_CHECKS_V2.items() if k not in ("version", "stale_repeat")} != \
            {k: v for k, v in m.DATA_CHECKS_V1.items() if k != "version"}:
        f.append("dc-2 differs from dc-1 outside rule S")
    return f


S_MUTANTS = {
    "min_run >= to >": ("WHERE n >= {int(min_run)}", "WHERE n > {int(min_run)}"),
    "the close term dropped": ("close = LAG(close) OVER w AND ", ""),
    "the volume term dropped": (" AND volume = LAG(volume) OVER w", ""),
    "the last row kept, not the first": ("ORDER BY trade_epoch) AS i", "ORDER BY trade_epoch DESC) AS i"),
    "the window dropped from T's partition": ("ws AS k", "0 AS k"),
    "the exit-window bound dropped from LTP": ("WHERE p.trade_epoch < w.hi", "WHERE TRUE"),
}


def s_mutant_failures(tmp):
    """Each S_MUTANTS edit of data_utils must fail one of rule S's checks."""
    src = open(os.path.join(ROOT, "data_utils.py")).read()
    f = []
    for i, (label, (old, new)) in enumerate(S_MUTANTS.items()):
        if src.count(old) != 1:
            f.append(f"S mutant {label}: anchor found {src.count(old)} times")
            continue
        path = os.path.join(tmp, f"du_s_mutant_{i}.py")
        with open(path, "w") as fh:
            fh.write(src.replace(old, new, 1))
        spec = importlib.util.spec_from_file_location(f"du_s_mutant_{i}", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        if not (s_window_failures(mod) or s_ltp_failures(mod)):
            f.append(f"S mutant {label} passes every check")
    return f


# ---------------------------------------------------------------- every opted-in topic end to end

def load_topic(topic):
    spec = importlib.util.spec_from_file_location("dc_" + topic.replace("-", "_"),
                                                  os.path.join(ROOT, topic, "backtest.py"))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def topic_from_text(text, tmp, name):
    """A topic module run from text (a mutant of its backtest.py), written to tmp as name.py."""
    path = os.path.join(tmp, f"{name}.py")
    with open(path, "w") as fh:
        fh.write(text)
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.path.insert(0, ROOT)
    spec.loader.exec_module(mod)
    return mod


class FakeClient:
    """Stands in for CetaResearch: runs the topic's own SQL on the fixture, parquet like the API."""

    def __init__(self, src):
        self.src, self.sqls = src, []

    def query(self, sql, format="json", **_kw):
        self.sqls.append(sql)
        check(";" not in sql, "no ';' in any SQL sent to the API")
        if format != "parquet":
            cur = self.src.execute(sql)
            cols = [c[0] for c in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "q.parquet")
            self.src.execute(f"COPY ({sql}) TO '{path}' (FORMAT PARQUET)")
            with open(path, "rb") as fh:
                return fh.read()


class EmptyBytesClient(FakeClient):
    """FakeClient, but a parquet query with no rows returns no bytes. The API never does that: it sends a file with
    the columns and no rows, as FakeClient does, and CetaResearch raises on a zero-byte answer. So a crash seen only
    with this client can't happen in a real run."""

    def query(self, sql, format="json", **kw):
        if format == "parquet" and not self.src.execute(f"SELECT COUNT(*) FROM ({sql})").fetchone()[0]:
            self.sqls.append(sql)
            return b""
        return super().query(sql, format=format, **kw)


FILLERS = [f"A{i:02d}.BK" for i in range(20)]
SPECIAL = ["TWN.BK", "TWN-R.BK", "STD.BK", "STD-R.BK", "BAD.BK", "ZV.BK", "INFL.BK", "BIG.BK", "DLST.BK"]
ISIN = {**{s: f"TH1{i:03d}000000" for i, s in enumerate(FILLERS)},
        "TWN.BK": "TH2000010009", "TWN-R.BK": "TH2000010R18", "STD.BK": "TH2000020001", "STD-R.BK": "TH2000020R11",
        "BAD.BK": "TH3000010001", "ZV.BK": "TH3000020001", "INFL.BK": "TH3000030001", "BIG.BK": "TH3000040001",
        "DLST.BK": "TH3000050001"}
# Leg-wide holiday rows (3 lines trade), each the first row of its window like KIO's 2012-01-02, so the
# oscillation filter has no earlier neighbour and keeps BAD.BK's bad print unless T moves it.
CLOSED = (date(2012, 1, 2), date(2012, 7, 2))
STALE = (date(2013, 1, 1), date(2013, 1, 2), date(2016, 7, 4))   # ZV.BK's zero-volume rows at a third
DELISTED = date(2018, 5, 20)


def price(s, d):
    q = (d.year - 2000) * 4 + (d.month - 1) // 3
    p = 50.0 * 1.02 ** q
    if s == "BIG.BK" and d >= date(2016, 7, 1):
        p *= 2.5
    return round(p, 4)


def synthetic_source():
    """A SET leg: 20 clean names, an ordinary/NVDR pair, an NVDR standing in, a KIO-like closed-day
    exit, an EASTW-like stale entry, an SOS-like inflated cap, a real +150% move, a delisting, and a
    clean name whose FY2010 row check M writes 'unchecked' (A07.BK: a later 1:5 consolidation opens the
    gate, and 20 thin December bars whose raw close is the close give a price factor of 1, k 1 and
    turnover 1e-8 of the cap, so the divisor is 1. Its other FY rows have no bars, and its FY share
    count does not step at the 1:5, so no evidence gives a divisor: unchecked at FMP's cap as well)."""
    src = cap_source()
    src.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR, country VARCHAR, isin VARCHAR, sector VARCHAR,"
                " marketCap DOUBLE, isActivelyTrading BOOLEAN, currency VARCHAR)")
    src.execute("CREATE TABLE financial_ratios(symbol VARCHAR, period VARCHAR, date VARCHAR, dateEpoch BIGINT,"
                " debtToEquityRatio DOUBLE)")
    src.execute("CREATE TABLE delisted_companies(symbol VARCHAR, delistedDate DATE)")
    src.execute("INSERT INTO delisted_companies VALUES ('DLST.BK', ?)", [DELISTED])
    names = FILLERS + SPECIAL
    # one FY cap per company: an NVDR shares its ordinary line's, every other line has its own
    cap_of = {s: 5e10 + 1e7 * names.index(s.replace("-R.BK", ".BK")) for s in names}
    profile, ratios, metrics, income, eod, raw = [], [], [], [], [], []
    for s in names:
        profile.append((s, "SET", "TH", ISIN[s], "Industrials", 5e10, True, "THB"))
        for y in range(1998, 2025):
            fy = date(y, 12, 31)
            k = y - 1998
            key = (s, "FY", fy.isoformat(), ep(fy))
            ratios.append((*key, 20.0 * 0.85 ** k))
            metrics.append((*key, 0.2, 0.1, cap_of[s]))
            ni, eps, sh = (1.47e6, 124.0, 593233.0) if s == "INFL.BK" else (2e9, 2.0, 1e9)
            income.append((*key, 1000.0 * 1.05 ** k, ni, eps, sh, (fy + timedelta(days=60)).isoformat()))
            if s == "INFL.BK":   # the 20 bars before each period end: pf 750, u 1.9e-4, k 50
                for day in weekdays(fy - timedelta(days=29), fy):
                    eod.append((s, day.isoformat(), ep(day), 2767.5, 2767.5, 1.9e-4 * 5e10 / 2767.5))
                    raw.append((s, day.isoformat(), ep(day), 3.69, 1.0))
    src.execute("INSERT INTO splits_calendar VALUES ('A05.BK', '2019-03-01', ?, 2, 1)", [ep(date(2019, 3, 1))])
    src.execute("INSERT INTO splits_calendar VALUES ('A07.BK', '2019-06-03', ?, 1, 5)", [ep(date(2019, 6, 3))])
    fy10 = date(2010, 12, 31)
    for day in weekdays(fy10 - timedelta(days=29), fy10):
        eod.append(("A07.BK", day.isoformat(), ep(day), 50.0, 50.0, 10.0))
        raw.append(("A07.BK", day.isoformat(), ep(day), 50.0, 10.0))
    # The ordinary line listed before the grid but has no entry bar. Its NVDR must stand in.
    rows = [("STD.BK", date(1998, 1, 2), 50.0, 1e5)]
    for d in du.generate_rebalance_dates(2000, 2025, "quarterly"):
        for day in weekdays(d, d + timedelta(days=11)):
            rows += [("^SET.BK", day, 1000.0 + day.toordinal() % 97, 0.0), ("SPY", day, 300.0 + day.toordinal() % 89, 1e7)]
            for i, s in enumerate(names):
                if s == "STD.BK" or (s == "DLST.BK" and day > DELISTED):
                    continue
                p, v = price(s, day), 1e5
                if day in CLOSED:
                    v = 1e5 if i < 3 else 0.0
                    if s == "BAD.BK":
                        p, v = p * 3.46, 0.0
                if s == "ZV.BK" and day in STALE:
                    p, v = p / 3, 0.0
                rows.append((s, day, p, v))
    for day in weekdays(date(2018, 4, 13), date(2018, 5, 15)):    # DLST.BK trades until its delisting
        rows.append(("DLST.BK", day, price("DLST.BK", day) * 0.8, 1e5))
    rows.append(("DLST.BK", date(2018, 5, 16), price("DLST.BK", date(2018, 4, 2)) * 1.5, 0.0))   # a stale print
    eod += [(s, day.isoformat(), ep(day), p, p, v) for s, day, p, v in rows]
    for table, new in (("profile", profile), ("financial_ratios", ratios), ("key_metrics", metrics),
                       ("income_statement", income), ("stock_eod", eod),
                       ("stock_prices_non_split_adjusted_daily", raw)):
        insert_rows(src, table, new)
    for table in ("financial_ratios", "income_statement"):
        src.execute(f"ALTER TABLE {table} ADD COLUMN reportedCurrency VARCHAR DEFAULT 'THB'")
    return src


# defensive-quality's universe-rule lines: profile currency, vendor yield, paid yield (None: no cash-flow rows),
# name, then options: fr_ccy (the ratios row's reportedCurrency, else THB), cf_days (cash-flow rows that many days
# before the FY end, not on it), alias (a second profile row under this name)
DEF_RULES = {
    "NOTE.BK": ("THB", 0.07, 0.07, "Filler Utilities PCL 5.75% Notes due 2079", {}),   # name_term: off the map
    "ADR.BK": ("USD", 0.08, 0.016, "Overseas Utilities PCL", {}),                      # 5 times its paid yield
    "HIGH.BK": ("THB", 0.30, 0.30, "High Yield Utilities PCL", {}),                    # over the ceiling
    "UNV.BK": ("USD", 0.07, None, "Unverified Utilities PCL", {}),                     # cross-currency, nothing paid
    "OK.BK": ("USD", 0.065, 0.06, "Agreeing Utilities PCL", {}),                       # agrees: kept
    "CUR.BK": ("USD", 0.075, 0.015, "Dollar Ratios PCL", {"fr_ccy": "USD"}),           # cash flow's THB wins (FMX FY2024)
    "LAG.BK": ("USD", 0.072, 0.065, "Mid-Year Payer PCL", {"cf_days": 184}),           # agrees, but not that FY
    "DUP.BK": ("THB", 0.068, 0.068, "Twin Name PCL", {"alias": "Twin Name PCL Units"}),  # one of two rows: name_term
}


def rule_columns(src, version=1):
    """The SET leg names each line by its symbol, with neither fund flag set."""
    campaign_fixture.rule_columns(src, version)
    src.execute("UPDATE profile SET companyName = symbol, isFund = FALSE, isEtf = FALSE")
    if version >= 3:
        src.execute("UPDATE profile SET isAdr = FALSE")


def window_bars(src, s):
    """A line's bars in every quarterly rebalance window, with no volume on the leg's closed days."""
    insert_rows(src, "stock_eod", [(s, day.isoformat(), ep(day), price(s, day), price(s, day), 0.0 if day in CLOSED else 1e5)
                                   for d in du.generate_rebalance_dates(2000, 2025, "quarterly")
                                   for day in weekdays(d, d + timedelta(days=11))])


def defensive_source():
    """synthetic_source() as a defensive leg: every line in Utilities with D/E 1.0, OPM 20%, a vendor yield
    (fillers 5% down to 4.05%, the special lines 6%) and dividends paid that agree with it, reported in THB.
    Plus DEF_RULES' lines, ranked above the rest so each would be held: all but OK.BK (netDividendsPaid only,
    commonDividendsPaid 0) must leave every book."""
    src = synthetic_source()
    rule_columns(src)
    src.execute("UPDATE profile SET sector = 'Utilities'")
    for col, typ in (("operatingProfitMargin", "DOUBLE"), ("dividendYield", "DOUBLE"), ("reportedCurrency", "VARCHAR")):
        src.execute(f"ALTER TABLE financial_ratios ADD COLUMN IF NOT EXISTS {col} {typ}")
    src.execute("UPDATE financial_ratios SET debtToEquityRatio = 1.0, operatingProfitMargin = 0.2, reportedCurrency = 'THB',"
                " dividendYield = CASE WHEN regexp_full_match(symbol, 'A[0-9]{2}[.]BK')"
                " THEN 0.05 - 0.0005 * CAST(SUBSTR(symbol, 2, 2) AS INTEGER) ELSE 0.06 END")
    src.execute("CREATE TABLE cash_flow_statement(symbol VARCHAR, period VARCHAR, date VARCHAR, dateEpoch UINTEGER,"
                " commonDividendsPaid DOUBLE, netDividendsPaid DOUBLE, reportedCurrency VARCHAR)")
    src.execute("INSERT INTO cash_flow_statement SELECT r.symbol, 'FY', r.date, r.dateEpoch, -r.dividendYield * k.marketCap,"
                " -r.dividendYield * k.marketCap, 'THB' FROM financial_ratios r"
                " JOIN key_metrics k ON k.symbol = r.symbol AND k.dateEpoch = r.dateEpoch")
    for i, (s, (ccy, vy, py, name, opt)) in enumerate(DEF_RULES.items()):
        cap = 6e10 + 1e7 * i
        for n in (name, opt.get("alias")):
            if n:
                src.execute("INSERT INTO profile VALUES (?, 'SET', 'TH', ?, 'Utilities', 6e10, TRUE, ?, ?, NULL, FALSE,"
                            " FALSE)", [s, f"TH4{i:03d}000000", ccy, n])
        for y in range(1998, 2025):
            fy = date(y, 12, 31)
            src.execute("INSERT INTO financial_ratios VALUES (?, 'FY', ?, ?, 1.0, ?, 0.2, ?)",
                        [s, fy.isoformat(), ep(fy), opt.get("fr_ccy", "THB"), vy])
            src.execute("INSERT INTO key_metrics VALUES (?, 'FY', ?, ?, 0.2, 0.1, ?)", [s, fy.isoformat(), ep(fy), cap])
            if py is not None:
                cf = fy - timedelta(days=opt.get("cf_days", 0))
                src.execute("INSERT INTO cash_flow_statement VALUES (?, 'FY', ?, ?, ?, ?, 'THB')",
                            [s, cf.isoformat(), ep(cf), 0.0 if s == "OK.BK" else -py * cap, -py * cap])
        window_bars(src, s)
    return src


def ry_source(src=None):
    """synthetic_source() as a rising-yield leg, or src, a copy of it with more rows (the run window's), its bars
    through vary(): the universe rules' profile columns with isAdr and industry, RY_ADDED's lines; on every FY row a
    yield rising each year at a slope distinct per line (from 0.03 at 1998, so every line, the special names
    included, ranks apart and stays under the 25% ceiling), or RY_ROWS' yields on its lines, DPS rising, payout 50%
    and reportedCurrency THB; and FY dividends paid that agree with the yield, in THB."""
    src = synthetic_source() if src is None else src
    rule_columns(src, version=4)
    for col, typ in (("dividendYield", "DOUBLE"), ("dividendPerShare", "DOUBLE"), ("dividendPayoutRatio", "DOUBLE"),
                     ("reportedCurrency", "VARCHAR")):
        src.execute(f"ALTER TABLE financial_ratios ADD COLUMN IF NOT EXISTS {col} {typ}")
    for s, (name, isin, cap) in RY_ADDED.items():
        src.execute("INSERT INTO profile VALUES (?, 'SET', 'TH', ?, 'Industrials', 5e10, TRUE, 'THB', ?, NULL, FALSE,"
                    " FALSE, FALSE, NULL)", [s, isin, name])
        for y in RY_ROWS.get(s, (None, range(1998, 2025)))[1]:
            fy = date(y, 12, 31)
            src.execute("INSERT INTO financial_ratios (symbol, period, date, dateEpoch) VALUES (?, 'FY', ?, ?)",
                        [s, fy.isoformat(), ep(fy)])
            src.execute("INSERT INTO key_metrics VALUES (?, 'FY', ?, ?, 0.2, 0.1, ?)", [s, fy.isoformat(), ep(fy), cap])
        if s != AG_BR_ORD:
            window_bars(src, s)
    names = sorted(r[0] for r in src.execute("SELECT DISTINCT symbol FROM financial_ratios").fetchall()
                   if r[0] not in RY_ROWS)
    src.execute("CREATE TEMP TABLE _ry_slope(symbol VARCHAR, slope DOUBLE)")
    src.executemany("INSERT INTO _ry_slope VALUES (?, ?)", [(s, 0.001 + 0.00002 * i) for i, s in enumerate(names)])
    src.execute("""UPDATE financial_ratios r SET reportedCurrency = 'THB', dividendPayoutRatio = 0.5,
                   dividendYield = 0.03 + s.slope * (CAST(LEFT(r.date, 4) AS INTEGER) - 1998),
                   dividendPerShare = 1.0 + 0.1 * (CAST(LEFT(r.date, 4) AS INTEGER) - 1998)
                   FROM _ry_slope s WHERE s.symbol = r.symbol""")
    src.execute("DROP TABLE _ry_slope")
    src.executemany("UPDATE financial_ratios SET reportedCurrency = 'THB', dividendPayoutRatio = 0.5, dividendYield = ?,"
                    " dividendPerShare = ? WHERE symbol = ? AND date = ?",
                    [(f(y), 1.0 + 0.1 * (y - 1998), s, date(y, 12, 31).isoformat())
                     for s, (f, years) in RY_ROWS.items() for y in years])
    src.execute("CREATE TABLE cash_flow_statement(symbol VARCHAR, period VARCHAR, date VARCHAR, dateEpoch UINTEGER,"
                " commonDividendsPaid DOUBLE, netDividendsPaid DOUBLE, reportedCurrency VARCHAR)")
    src.execute("INSERT INTO cash_flow_statement SELECT r.symbol, 'FY', r.date, r.dateEpoch, -r.dividendYield * k.marketCap,"
                " -r.dividendYield * k.marketCap, 'THB' FROM financial_ratios r"
                " JOIN key_metrics k ON k.symbol = r.symbol AND k.dateEpoch = r.dateEpoch")
    return vary(src)


# Each data-checks topic's rebalance frequency: the quarterly ones' expectations differ from the annual ones'
FREQ = {"deleveraging": "quarterly", "52-week-high": "quarterly"}


def quarterly(topic):
    return FREQ.get(topic, "annual") == "quarterly"


def run_topic(topic, src, run_mode, data_checks, tmp, full_holdings=False, win=None, tag="", mod=None,
              use_costs=True, **kw):
    """One synthetic run. run_mode is the exit method this test fixes on purpose (drop, ltp, both). win: the
    run window (default the fixture's 2000-2025 grid, --end-year 2025); tag names the output file apart;
    mod: the topic module to run (default a fresh load of the topic's script); use_costs False: a --no-costs
    run; kw: run_single's own options (fcf-conversion's exclude_sector)."""
    mod = mod or load_topic(topic)
    out = os.path.join(tmp, f"{topic}.{run_mode}.{data_checks}{'.full' if full_holdings else ''}{tag}.json")
    client = FakeClient(src)
    freq = FREQ.get(topic, "annual")
    kw = {**kw, "full_holdings": True} if full_holdings else kw
    with contextlib.redirect_stdout(io.StringIO()):
        mod.run_single(client, ["SET"], "SET", freq, use_costs, 0.02, False, out, offset_days=1,
                       exit_method=run_mode, data_checks=data_checks,
                       win=win if win is not None else du.RunWindow.typed(2025), **kw)
    with open(out) as fh:
        return json.load(fh), client.sqls


ITEM_KEYS = {"symbol", "entry_bar", "entry_price", "exit_bar", "exit_price", "exit", "return"}
# each item also records its name's one-way cost tier (cost_rate); these topics charge trades (costs.trade_costs)
COST_RATE_TOPICS = {"52-week-high", "dividend-growth", "rising-yield"}


def holdings_full_failures(topic, src, tmp):
    """--full-holdings: each invested period row lists every booked name (holdings_full) with its entry and
    exit bars, prices, exit source and return; nothing else in the file changes, cash rows carry no list,
    LTP fills show their last bar, and the LTP gate and scanners still pass. Off by default."""
    f = []
    try:
        runs = {m: run_topic(topic, src, m, "on", tmp, full_holdings=True)[0] for m in ("drop", "ltp", "both")}
    except TypeError as e:
        return [f"{topic}: run_single has no full_holdings ({e})"]
    plain = run_topic(topic, src, "ltp", "on", tmp)[0]
    ltp = runs["ltp"]
    strip = lambda res: {**res, "period_data": [{k: v for k, v in r.items() if k != "holdings_full"}
                                                for r in res["period_data"]]}
    if strip(ltp) != plain:
        f.append(f"{topic}: full holdings changed something else: {first_diff(strip(ltp), plain)}")
    if any("holdings_full" in r for r in plain["period_data"]):
        f.append(f"{topic}: holdings_full written without the flag")
    if dc_results_problem(ltp):   # gate 15: a file that states its cost convention reproduces from these lists
        f.append(f"{topic}: the results check refuses the full-holdings file: {dc_results_problem(ltp)}")
    g = {"topic": topic, "pairs": [{"published_cagr_path": "portfolio.cagr", "ltp_block_path": "ltp"}]}
    _, probs = check_stage_a(g, runs["both"], runs["drop"], ltp, with_ltp=True)
    f += [f"{topic} full-holdings stage-a: {p}" for p in probs]
    hits, counts = [], {}
    sri.walk(ltp, "", topic, hits, counts, False)
    sri.funnel_scan(ltp, "", topic, hits, {})
    if hits:
        f.append(f"{topic}: scanners {hits}")
    fills = {(x["entry_date"], x["symbol"]): x for x in ltp["ltp"]["fills"]}
    n_ltp = n_named = 0
    for r in ltp["period_data"]:
        hf = r.get("holdings_full")
        if not r["stocks_held"]:
            if hf is not None:
                f.append(f"{topic} {r['rebalance_date']}: a cash row carries holdings_full")
            continue
        names = [h["symbol"] for h in hf or []]
        shown = r["holdings"].split(",")
        if len(names) != r["stocks_held"] or names[:len(shown)] != shown:
            f.append(f"{topic} {r['rebalance_date']}: holdings_full {names} against {r['stocks_held']} held, {shown}")
            break
        n_named += len(names) - len(shown)
        for h in hf:
            # dc-3: a rebuilt holding books its hand return, its adjClose return beside it as return_adj
            if set(h) - {"return_adj"} != ITEM_KEYS | ({"cost_rate"} if topic in COST_RATE_TOPICS else set()) or \
                    abs(h.get("return_adj", h["return"]) - round(h["exit_price"] / h["entry_price"] - 1, 6)) > 1e-9 or \
                    not h["entry_bar"] < h["exit_bar"] or h["exit"] not in ("window", "last_traded"):
                f.append(f"{topic} {r['rebalance_date']}: bad item {h}")
            if h["exit"] == "last_traded":
                n_ltp += 1
                fill = fills.get((r["rebalance_date"], h["symbol"]))
                if not fill or (fill["last_bar"], fill["ltp"]) != (h["exit_bar"], h["exit_price"]):
                    f.append(f"{topic} {r['rebalance_date']}: {h} does not match its fill {fill}")
    if quarterly(topic) and not n_ltp:
        f.append(f"{topic}: no LTP-filled name listed (DLST.BK)")
    if topic == "cyclical-timing" and not n_named:
        f.append(f"{topic}: the synthetic books never pass the 10-name holdings string: the case tests nothing")
    if any(h["exit"] != "window" for r in runs["drop"]["period_data"] for h in r.get("holdings_full", [])):
        f.append(f"{topic}: a drop run lists an LTP exit")
    return f


AG_SWITCH, AG_GAPPY, AG_SER = "A10.BK", "A11.BK", "A12.BK"   # USD from FY2010; odd FYs missing; a 'Ser' name
# asset growth's universe-rule lines: name, isFund, ISIN. GUD.AX is on ur-2's hand list only, JUP.L on its keep
# list. AG_BR_ORD and AG_BR_PREF are one SAO company; the ordinary line has no bars, so the preferred stands in.
AG_BR_ORD, AG_BR_PREF = "AGBR3.SA", "AGBR4.SA"
AG_RULES = {"GUD.AX": ("GUD Holdings Ltd", False, "TH5000000000"),
            "JUP.L": ("Jupiter Fund Management Plc", True, "TH5001000000"),
            AG_BR_ORD: ("AG Brasil SA", False, "BRAGBRACNOR0"), AG_BR_PREF: ("AG Brasil SA", False, "BRAGBRACNPR7")}


def asset_growth_source():
    """synthetic_source() as an asset-growth leg: OPM 20% and FY balance sheets in THB growing 5% a year, except
    AG_SWITCH (in USD from FY2010: a currency switch at 2011-07-01), AG_GAPPY (odd FYs missing: never paired) and
    AG_RULES' lines (0% growth, so each would rank first). Under ur-2 GUD.AX must leave every book while JUP.L
    (fund-flagged) and AG_SER ('Ser Capital PCL', which ur-1's name terms remove) stay, and AG_BR_PREF holds
    its company's slot as a class twin."""
    src = synthetic_source()
    rule_columns(src, version=2)
    src.execute("UPDATE profile SET companyName = 'Ser Capital PCL' WHERE symbol = ?", [AG_SER])
    src.execute("ALTER TABLE financial_ratios ADD COLUMN operatingProfitMargin DOUBLE")
    src.execute("UPDATE financial_ratios SET operatingProfitMargin = 0.2")
    src.execute("CREATE TABLE balance_sheet(symbol VARCHAR, period VARCHAR, date VARCHAR, dateEpoch BIGINT,"
                " totalAssets DOUBLE, reportedCurrency VARCHAR)")
    for i, (s, (name, fund, isin)) in enumerate(AG_RULES.items()):
        src.execute("INSERT INTO profile (symbol, exchange, country, isin, sector, marketCap, isActivelyTrading,"
                    " currency, companyName, isFund, isEtf) VALUES (?, 'SET', 'TH', ?, 'Industrials', 6e10, TRUE,"
                    " 'THB', ?, ?, FALSE)", [s, isin, name, fund])
        for y in range(1998, 2025):
            fy = date(y, 12, 31)
            src.execute("INSERT INTO financial_ratios VALUES (?, 'FY', ?, ?, 1.0, 'THB', 0.2)", [s, fy.isoformat(), ep(fy)])
            src.execute("INSERT INTO key_metrics VALUES (?, 'FY', ?, ?, 0.2, 0.1, ?)",
                        [s, fy.isoformat(), ep(fy), 6e10 + 1e7 * i])
        if s != AG_BR_ORD:
            window_bars(src, s)
    for (s,) in src.execute("SELECT DISTINCT symbol FROM profile ORDER BY 1").fetchall():
        for y in range(1998, 2025):
            if s == AG_GAPPY and y % 2:
                continue
            fy = date(y, 12, 31)
            src.execute("INSERT INTO balance_sheet VALUES (?, 'FY', ?, ?, ?, ?)",
                        [s, fy.isoformat(), ep(fy), 1000.0 * (1.0 if s in AG_RULES else 1.05 ** (y - 1998)),
                         "USD" if s == AG_SWITCH and y >= 2010 else "THB"])
    return src


def rules_guard_failures(topic, src, tmp, mod, tag, after, cfg, older, removed, guard, want, by_reason):
    """A topic's universe rules (ur-2 or later) and screen guard end to end on its synthetic leg, shared by the
    asset-growth and fcf-conversion checks: `after` (universe_rules, the guard's key, any later key) follows
    data_checks in order; universe_rules is equal across exit methods and in the uncapped arm, cfg's version and
    ordinary rules with no yield rule, and its removals are `removed` (symbol, reason, name); the sent profile
    query carries cfg's CASE, not `older`'s; no screen fills the top 30; the guard block is equal across exit
    methods, want(date) per rebalance and by_reason in total; each priced period lists its unpriced names
    (DLST.BK from its delisting on). Returns (failures, the drop run's results), the results None when the blocks
    are out of order."""
    f = []
    runs = {m: run_topic(topic, src, m, "on", tmp, tag=tag, mod=mod) for m in ("drop", "ltp", "both")}
    (drop, sqls), unc = runs["drop"], run_topic(topic, src, "ltp", "uncapped", tmp, tag=tag, mod=mod)[0]
    keys = list(drop)
    tail = ["data_checks", *after]
    if "data_checks" not in keys or keys[keys.index("data_checks"):keys.index("data_checks") + len(tail)] != tail:
        return [f"{', '.join(after)} sit right after data_checks: {keys}"], None
    ub = drop["universe_rules"]
    if any(r[0]["universe_rules"] != ub for r in runs.values()) or unc["universe_rules"] != ub:
        f.append("universe_rules differs across exit methods or in the uncapped arm")
    if (ub["version"], ub["ordinary_shares"]["rules"]) != (cfg["version"], cfg["ordinary"]) or "dividend_yield" in ub:
        f.append(f"universe_rules header {ub['version']} {list(ub)}")
    rem = [(r["symbol"], r["reason"], r["name"]) for r in ub["ordinary_shares"]["removed"]]
    if rem != removed or ub["ordinary_shares"]["by_reason"] != dict(Counter(r for _, r, _ in removed)):
        f.append(f"removed {rem}")
    if not any(du.non_ordinary_sql("p", cfg=cfg) in s for s in sqls) or \
            any(du.non_ordinary_sql("p", cfg=older) in s for s in sqls):
        f.append(f"the profile query carries {cfg['version']}'s CASE, not {older['version']}'s")
    rows = drop["period_data"]
    dates = [r["rebalance_date"] for r in rows]
    if max(r["screened"] for r in rows) >= 30:
        f.append("a screen fills the top 30: the book checks below could miss a name")
    g = drop[guard]
    if any(r[0][guard] != g for r in runs.values()):
        f.append(f"{guard} differs across exit methods")
    per = [{"rebalance_date": d, **want(d)} for d in dates]
    if list(g) != ["rule", "dropped", "by_reason", "by_period"] or g["by_period"] != per or \
            g["by_reason"] != by_reason or g["dropped"] != sum(by_reason.values()):
        f.append(f"{guard} {g['by_reason']} {[p for p in g['by_period'] if p not in per][:3]}")
    for r in rows:
        if r["stocks_held"] and len(r.get("entry_unpriced") or []) != r["screened"] - r["entry_buyable"]:
            f.append(f"{r['rebalance_date']}: entry_unpriced {r.get('entry_unpriced')}")
            break
    dl = {r["rebalance_date"] for r in rows if "DLST.BK" in (r.get("entry_unpriced") or [])}
    if dl != {d for d in dates if d >= "2018-07-01"}:
        f.append(f"DLST.BK unpriced at {sorted(dl)}, want every rebalance from 2018-07-01")
    return f, drop


def held_dates(rows):
    """(held_at, invested): held_at(symbol) the rebalance dates whose book holds it; invested the dates held."""
    return (lambda s: {r["rebalance_date"] for r in rows if s in r["holdings"].split(",")},
            {r["rebalance_date"] for r in rows if r["stocks_held"]})


def asset_growth_rules_failures(src, tmp, mod=None, tag=""):
    """asset-growth's universe rules ur-2 and prior-year guard end to end on asset_growth_source(): both blocks
    follow data_checks in order, equal across exit methods (universe_rules in the uncapped arm too); the sent
    profile query carries ur-2's CASE, not ur-1's; GUD.AX leaves every book while JUP.L and AG_SER stay; AG_BR_PREF
    stands in for AG_BR_ORD in every invested book and class_stand_ins lists it at each; the guard
    counts AG_SWITCH at 2011-07-01 and AG_GAPPY at every odd-year rebalance, neither held then; each priced period
    lists its unpriced names. mod: the topic module to run (a mutant), tag names its files apart."""
    f, drop = rules_guard_failures(
        "asset-growth", src, tmp, mod, tag, ["universe_rules", "prior_year_guard"], du.UNIVERSE_RULES_V2,
        du.UNIVERSE_RULES_V1, [("GUD.AX", "known", AG_RULES["GUD.AX"][0])], "prior_year_guard",
        lambda d: {"currency_switch": int(d == "2011-07-01"), "no_prior_in_window": int(d[:4]) % 2},
        {"currency_switch": 1, "no_prior_in_window": 12})
    if drop is None:
        return f
    held_at, invested = held_dates(drop["period_data"])
    kept = held_at("JUP.L") & held_at(AG_SER)
    if held_at("GUD.AX") or held_at(AG_GAPPY) or not invested <= kept:
        f.append(f"held: GUD.AX {sorted(held_at('GUD.AX'))}, {AG_GAPPY} {sorted(held_at(AG_GAPPY))}, JUP.L and "
                 f"{AG_SER} missing at {sorted(invested - kept)}")
    if held_at(AG_SWITCH) != invested - {"2011-07-01"}:
        f.append(f"{AG_SWITCH} held at {sorted(held_at(AG_SWITCH))}: out at 2011-07-01 only")
    return f + stand_in_failures(drop)


# run_single's wiring of the guards to the screen, each broken in rising-yield's source: ry_rules_failures must fail
RY_WIRING_MUTANTS = {
    "the screen makes its own yield rule": ("yields=yields, verbose=verbose", "verbose=verbose"),
    "the screen records no prior-year guard": ("partial(screen_stocks, ur=ur, guard=guard,", "partial(screen_stocks, ur=ur,"),
    "the yield rule on no leg's hand list": ('YieldGuard("_".join(exchanges or ()))', "YieldGuard()"),
    "the hand list never checked for stale entries": ("        yields.check_hand(con)\n", ""),
}
# rising-yield's synthetic run, at --end-year 2025: the July rebalances 2000 to 2024; every line's FY rows start in
# 1998, so none has an FY-2 at the first. RY_GAPPY has no current row and AG_BR_ORD has no bars.
RY_FIRST_FY2 = 31


def ry_rules_failures(src, tmp, mod=None, tag=""):
    """rising-yield's universe rules ur-6, prior-year guard and yield rule end to end on ry_source(), the leg's hand
    list RY_HAND: the blocks follow data_checks in order and agree across exit methods; APOS and MFIC are removed under
    ur-6's hand list and never held; AG_BR_PREF holds its SAO company's slot (stand_in_failures); the prior-year guard counts
    every line's missing FY-2 at the first rebalance and RY_GAPPY's missing FY-1 at each odd year's; the yield rule
    drops RY_HIGH above the ceiling at each later rebalance and RY_LISTED at the three that read its listed FY2010 row,
    records the leg's two entries and their sha, and names the entry whose row is gone hand_stale. mod: the topic
    module to run (a mutant; its YIELD_HAND is set to RY_HAND), tag names its files apart."""
    mod = mod or load_topic("rising-yield")
    mod.YIELD_HAND = RY_HAND
    years = range(2000, 2025)
    f, drop = rules_guard_failures(
        "rising-yield", src, tmp, mod, tag, ["universe_rules", "prior_year_guard", "yield_guard", "lag_rule"],
        du.UNIVERSE_RULES_V6,
        du.UNIVERSE_RULES_V5, [(s, "known", RY_ADDED[s][0]) for s in ("APOS", "MFIC")], "prior_year_guard",
        lambda d: {"currency_switch_fy1": 0, "no_prior_in_window_fy1": int(d[:4]) % 2, "currency_switch_fy2": 0,
                   "no_prior_in_window_fy2": RY_FIRST_FY2 * (d == "2000-07-01")},
        {"currency_switch_fy1": 0, "no_prior_in_window_fy1": sum(y % 2 for y in years), "currency_switch_fy2": 0,
         "no_prior_in_window_fy2": RY_FIRST_FY2})
    if drop is None:
        return f
    held_at, _ = held_dates(drop["period_data"])
    for s in ("APOS", "MFIC", RY_HIGH, RY_GAPPY):
        if held_at(s):
            f.append(f"{s} held at {sorted(held_at(s))}")
    y, lag = drop["yield_guard"], drop["lag_rule"]
    for m in ("ltp", "both"):   # rules_guard_failures' runs, read back from the files run_topic wrote
        with open(os.path.join(tmp, f"rising-yield.{m}.on{tag}.json")) as fh:
            res = json.load(fh)
            for key, block in (("yield_guard", y), ("lag_rule", lag)):
                if res[key] != block:
                    f.append(f"{key} differs under {m}")
    if lag["version"] != "lr-3-listed" or lag["counts"]["no_bars"] != 27:
        f.append(f"rising-yield lag_rule {lag['version']}, {lag['counts']}")
    if y["hand_sha256"] != hashlib.sha256(json.dumps(y["hand"], sort_keys=True).encode()).hexdigest():
        f.append("yield_guard hand_sha256 is not the sha of its hand entries")
    listed = ["2011-07-01", "2012-07-01", "2013-07-01"]
    want = {"above_ceiling": len(years) - 1, "cross_currency": 0, "unverifiable": 0, "same_currency": 0,
            "scale": len(listed), "class_cap": 0, "currency": 0, "paid_basis": 0, "predecessor": 0}
    if y["by_reason"] != want:
        f.append(f"yield_guard by_reason {y['by_reason']}, want {want}")
    got = [(d["rebalance_date"], d["fy"]) for d in y["drops"] if d["symbol"] == RY_LISTED]
    if got != [(d, "2010-12-31") for d in listed] or held_at(RY_LISTED) & set(listed):
        f.append(f"{RY_LISTED}'s drops {got}, held at {sorted(held_at(RY_LISTED) & set(listed))}")
    if [e["fy"] for e in y["hand"]] != ["1990-12-31", "2010-12-31"] or \
            [(e["symbol"], e["fy"]) for e in y["hand_stale"]] != [(RY_LISTED, "1990-12-31")]:
        f.append(f"yield_guard hand {y['hand']}, hand_stale {y['hand_stale']}")
    return f + stand_in_failures(drop)


def stand_in_failures(res):
    """AG_BR_PREF holds its SAO company's slot as a class twin in res (a run with data checks on): held in every
    invested book and listed there by class_stand_ins (one line keyed), AG_BR_ORD never held."""
    held_at, invested = held_dates(res["period_data"])
    cs = res["universe_rules"].get("class_stand_ins") or {}
    want = (du.CLASS_TWIN_RULE, 1, len(invested),
            [{"rebalance_date": d, "symbols": [AG_BR_PREF]} for d in sorted(invested)])
    if (cs.get("rule"), cs.get("lines_keyed"), cs.get("picked"), cs.get("by_period")) != want or \
            held_at(AG_BR_PREF) != invested or held_at(AG_BR_ORD):
        return [f"class_stand_ins {cs.get('lines_keyed')} keyed, {cs.get('picked')} picked; {AG_BR_PREF} held at "
                f"{len(held_at(AG_BR_PREF))} of {len(invested)}, {AG_BR_ORD} at {len(held_at(AG_BR_ORD))}"]
    return []


# Dates whose bar volumes appear in the byte-test JSON (closed-day events, ZV.BK, BIG.BK, DLST.BK): at most 2
# rebalance windows per pair (< SAME_BARS_MIN_WINDOWS), so keeping offset 0 preserves byte identity with
# origin/main while per-symbol offsets elsewhere keep every line's bars distinct for DataChecks.same_bars.
_VARY_KEEP = {
    None: ("2012-01-02", "2012-01-03", "2012-07-02", "2012-07-03"),
    "BIG.BK": ("2015-07-02", "2016-04-04", "2016-07-04"),
    "ZV.BK": ("2013-01-03", "2016-07-05"),
    "DLST.BK": ("2018-05-15", "2018-05-18"),
}


def vary(src):
    """Per-day, per-symbol volume on the fixture's flat traded bars: a bar of volume 1e5 gets 1e5 plus 1 to 7 by
    its date and a unique multiple of 10 by its symbol (0 on _VARY_KEEP's serialized event/fill dates), so no two
    neighbouring bars of a line repeat (dc-2 rule S) and no two lines share 3+ identical windows (same_bars).
    Closes, zero volumes and every other volume stay. A second call changes only the bars added since."""
    keep_all = ", ".join(f"'{d}'" for d in _VARY_KEEP[None])
    keep_sym = " OR ".join(
        f"(e.symbol = '{s}' AND SUBSTR(e.date, 1, 10) IN ({', '.join(repr(d) for d in ds)}))"
        for s, ds in _VARY_KEEP.items() if s is not None)
    src.execute(f"""
        UPDATE stock_eod AS e
        SET volume = 1e5 + 1 + (e.dateEpoch // 86400) % 7
                   + CASE WHEN SUBSTR(e.date, 1, 10) IN ({keep_all}) OR {keep_sym} THEN 0 ELSE o.off END
        FROM (SELECT symbol, ROW_NUMBER() OVER (ORDER BY symbol) * 10 AS off
              FROM (SELECT DISTINCT symbol FROM stock_eod)) o
        WHERE e.symbol = o.symbol AND e.volume = 1e5""")
    return src


# fcf-conversion's universe-rule line, a depositary receipt on ur-3's hand list only (symbol, name, ISIN), and a
# filler whose FY2010 income row reports in USD, so its FY2010 cash-flow row has no income row to pair with
FCF_RECEIPT = ("6288.HK", "Fast Retailing Co Ltd", "US0000628800")
FCF_SWITCH = "A10.BK"
# the lines fcf_source adds: symbol -> (name, ISIN, FY market cap, free cash flow over net income)
FCF_ADDED = {FCF_RECEIPT[0]: (*FCF_RECEIPT[1:], 5.03e10, 2.5),
             AG_BR_ORD: (AG_RULES[AG_BR_ORD][0], AG_RULES[AG_BR_ORD][2], 5.04e10, 1.3),
             AG_BR_PREF: (AG_RULES[AG_BR_PREF][0], AG_RULES[AG_BR_PREF][2], 5.05e10, 1.2)}


def fcf_source():
    """synthetic_source() as an fcf-conversion leg, its bars through vary(): ur-3's profile columns, OPM 20%,
    reportedCurrency THB on the income rows and on fcf's own cash-flow rows, whose free cash flow is net income
    times a ratio distinct per line (2.0 down by 0.02 a line), so every line, the special names included, passes
    the screen with an income row that pairs and ranks apart. Plus FCF_ADDED's lines: FCF_RECEIPT at a ratio of
    2.5, so it would rank first: under ur-3 it must leave every book; and asset growth's SAO company at the foot
    of the book, its ordinary line AG_BR_ORD with no bars, so AG_BR_PREF holds the company's slot as a class
    twin. FCF_SWITCH's FY2010 income row is in USD, so the pair guard counts it at 2011-07-01 (currency_mismatch)
    and it isn't ranked then."""
    src = synthetic_source()
    rule_columns(src, version=3)
    src.execute("ALTER TABLE financial_ratios ADD COLUMN operatingProfitMargin DOUBLE")
    src.execute("UPDATE financial_ratios SET operatingProfitMargin = 0.2")
    for s, (name, isin, cap, _) in FCF_ADDED.items():
        src.execute("INSERT INTO profile VALUES (?, 'SET', 'TH', ?, 'Consumer Cyclical', 5e10, TRUE, 'THB', ?, NULL,"
                    " FALSE, FALSE, FALSE)", [s, isin, name])
        for y in range(1998, 2025):
            fy = date(y, 12, 31)
            src.execute("INSERT INTO financial_ratios VALUES (?, 'FY', ?, ?, 1.0, 'THB', 0.2)", [s, fy.isoformat(), ep(fy)])
            src.execute("INSERT INTO key_metrics VALUES (?, 'FY', ?, ?, 0.2, 0.1, ?)", [s, fy.isoformat(), ep(fy), cap])
            src.execute("INSERT INTO income_statement VALUES (?, 'FY', ?, ?, ?, 2e9, 2.0, 1e9, ?, 'THB')",
                        [s, fy.isoformat(), ep(fy), 1000.0 * 1.05 ** (y - 1998), (fy + timedelta(days=60)).isoformat()])
        if s != AG_BR_ORD:
            window_bars(src, s)
    src.execute("CREATE TABLE cash_flow_statement(symbol VARCHAR, period VARCHAR, date VARCHAR, dateEpoch UINTEGER,"
                " freeCashFlow DOUBLE, reportedCurrency VARCHAR)")
    conv = {**{s: 2.0 - 0.02 * i for i, s in enumerate(FILLERS + SPECIAL)}, **{s: v[3] for s, v in FCF_ADDED.items()}}
    src.executemany("INSERT INTO cash_flow_statement VALUES (?, 'FY', ?, ?, ?, 'THB')",
                    [(s, d, e, ni * conv[s]) for s, d, e, ni in
                     src.execute("SELECT symbol, date, dateEpoch, netIncome FROM income_statement").fetchall()])
    src.execute("UPDATE income_statement SET reportedCurrency = 'USD' WHERE symbol = ? AND date = '2010-12-31'",
                [FCF_SWITCH])
    return vary(src)


def fcf_rules_failures(src, tmp, mod=None, tag=""):
    """fcf-conversion's universe rules ur-3 and statement pair guard end to end on fcf_source(): the blocks follow
    data_checks in order (universe_rules, statement_pair_guard, lag_rule, cost_model), equal across exit methods
    (universe_rules in the uncapped arm too); universe_rules is ur-3's with ORDINARY_RULES_V3 and the sent
    profile query carries ur-3's CASE, not ur-2's; FCF_RECEIPT, on ur-3's hand list only, leaves at the fetch and
    every book; AG_BR_PREF stands in for AG_BR_ORD in every invested book and class_stand_ins lists it at each
    (stand_in_failures); the guard counts FCF_SWITCH at 2011-07-01 only, not held then; each priced period lists
    its unpriced names. mod: the topic module to run (a mutant), tag names its files apart."""
    f, drop = rules_guard_failures(
        "fcf-conversion", src, tmp, mod, tag, ["universe_rules", "statement_pair_guard", "lag_rule", "cost_model"],
        du.UNIVERSE_RULES_V3, du.UNIVERSE_RULES_V2, [(FCF_RECEIPT[0], "known", FCF_RECEIPT[1])],
        "statement_pair_guard", lambda d: {"currency_mismatch": int(d == "2011-07-01"), "no_income_in_window": 0},
        {"currency_mismatch": 1, "no_income_in_window": 0})
    if drop is None:
        return f
    held_at, invested = held_dates(drop["period_data"])
    if held_at(FCF_RECEIPT[0]) or len(invested) < 20:
        f.append(f"{FCF_RECEIPT[0]} held at {sorted(held_at(FCF_RECEIPT[0]))}; {len(invested)} periods invested")
    if held_at(FCF_SWITCH) != invested - {"2011-07-01"}:
        f.append(f"{FCF_SWITCH} held at {sorted(held_at(FCF_SWITCH))}: out at 2011-07-01 only")
    return f + stand_in_failures(drop)


def dg_source(src=None):
    """synthetic_source() as a dividend-growth leg (or src, a copy of it with more rows), its bars through vary():
    ur-4's profile columns, a payout ratio of 0.4 on every FY ratios row, free cash flow equal to net income on THB
    cash-flow rows, and a dividend on 15 May of each year from 1990 to 2025 on every line, rising 5% a year, in both
    columns: A05.BK's raw twice its adjDividend before its 2019 2:1 split and A07.BK's a fifth of it before its 2019
    1:5, both splits applied, so every line, the special names included, ranks from the 2000 screen on."""
    src = synthetic_source() if src is None else src
    rule_columns(src, version=4)
    src.execute("ALTER TABLE financial_ratios ADD COLUMN dividendPayoutRatio DOUBLE")
    src.execute("UPDATE financial_ratios SET dividendPayoutRatio = 0.4")
    src.execute("CREATE TABLE cash_flow_statement(symbol VARCHAR, period VARCHAR, date VARCHAR, dateEpoch UINTEGER,"
                " freeCashFlow DOUBLE, reportedCurrency VARCHAR)")
    src.execute("INSERT INTO cash_flow_statement SELECT symbol, 'FY', date, dateEpoch, netIncome, 'THB'"
                " FROM income_statement")
    src.execute("CREATE TABLE dividend_calendar(symbol VARCHAR, date VARCHAR, adjDividend DOUBLE, dividend DOUBLE)")
    raw_of = {"A05.BK": lambda y: 2.0 if y < 2019 else 1.0, "A07.BK": lambda y: 0.2 if y < 2020 else 1.0}
    src.executemany("INSERT INTO dividend_calendar VALUES (?, ?, ?, ?)",
                    [(s, f"{y}-05-15", 1.05 ** (y - 1990), 1.05 ** (y - 1990) * raw_of.get(s, lambda _: 1.0)(y))
                     for s in FILLERS + SPECIAL for y in range(1990, 2026)])
    return vary(src)


# 52-week-high ranks on prices, so DLST.BK, with no bar after its delisting, is never screened then: WH52_UNPRICED
# ranks every quarter and has no bar in any entry window, so each invested period lists it as unpriced
WH52_UNPRICED = "UNP.BK"
# the lines wh52_source adds: symbol -> (name, ISIN, FY market cap); AG_BR_ORD gets no bar, as in fcf_source
WH52_ADDED = {AG_BR_ORD: (AG_RULES[AG_BR_ORD][0], AG_RULES[AG_BR_ORD][2], 5.04e10),
              AG_BR_PREF: (AG_RULES[AG_BR_PREF][0], AG_RULES[AG_BR_PREF][2], 5.05e10),
              WH52_UNPRICED: ("Unpriced Holdings PCL", "TH3000060001", 5.06e10)}
# the lines ry_source adds, in the same form. AG_BR_ORD gets no bar, so AG_BR_PREF holds the SAO company's slot as
# a class twin; MFIC is on ur-5's hand list (a business development company) and not on ur-4's, and APOS on ur-6's
# (Apollo's junior subordinated notes under the issuer's name) and not on ur-5's. RY_HIGH, RY_GAPPY and RY_LISTED
# carry their own FY rows (RY_ROWS).
RY_HIGH, RY_GAPPY, RY_LISTED = "HIGH.BK", "GAPPY.BK", "LISTED.BK"
RY_ADDED = {AG_BR_ORD: WH52_ADDED[AG_BR_ORD], AG_BR_PREF: WH52_ADDED[AG_BR_PREF],
            "MFIC": ("MidCap Financial Investment Corporation", "TH6000010001", 5.07e10),
            "APOS": ("Apollo Global Management, Inc.", "TH6000050001", 5.11e10),
            RY_HIGH: ("High Yield PCL", "TH6000020001", 5.08e10), RY_GAPPY: ("Gappy Dividends PCL", "TH6000030001", 5.09e10),
            RY_LISTED: ("Listed Yield PCL", "TH6000040001", 5.10e10)}
# line: (its yield in year y, the years it files): RY_HIGH's yields rise above the 25% ceiling, so the yield rule drops
# it at every rebalance whose years pair; RY_GAPPY files even years only, so no FY-1 pairs at an odd year's rebalance
# (its even years' rows are too old by then); RY_LISTED's FY2010 row is on the test's hand list (RY_HAND).
RY_ROWS = {RY_HIGH: (lambda y: 0.26 + 0.005 * (y - 1998), range(1998, 2025)),
           RY_GAPPY: (lambda y: 0.03 + 0.001 * (y - 1998), range(1998, 2025, 2)),
           RY_LISTED: (lambda y: 0.03 + 0.0015 * (y - 1998), range(1998, 2025))}
RY_HAND = ((RY_LISTED, "2010-12-31", "SET", "scale", 0.03 + 0.0015 * 12, 5.10e10, "test entry"),
           (RY_LISTED, "1990-12-31", "SET", "scale", 0.05, 5.10e10, "test entry, its row gone"))
WH52_THIN = "A07.BK"   # its added bars trade 10 shares, as its FY2010 December bars do: check M finds no evidence
# no added bars: two fillers that never reach 100 bars in a lookback, so the uncapped arm, which ranks the NVDR lines
# and INFL.BK too, still fits the top 30 (else A07.BK's thin 2010 closes cut it there on 2011-01-01)
WH52_UNRANKED = ("A18.BK", "A19.BK")


def wh52_source(src=None):
    """synthetic_source() as a 52-week-high leg, or src, a copy of it with more rows (the run window's): the universe
    rules' profile columns with isAdr and industry, WH52_ADDED's lines, a bar for every line on each weekday from
    1999-01-04 on which the filler A00.BK has none (so a 252-bar lookback holds daily rows), at the quarter's
    price, except on a day the line already has one, after DLST.BK's delisting, for AG_BR_ORD (whose preferred line
    then stands in) and WH52_UNRANKED, and for BAD.BK in the 20 days before each CLOSED day but the 11th, its
    signal bar there (so, as in synthetic_source, the oscillation filter's neighbours of its bad print span more
    than its 10 and 20 days, and only check T moves the print).
    STD.BK so ranks on these bars and has no entry bar, so STD-R.BK stands in for it. Every bar's high is its
    close, and the bars vary through vary(), so dc-2's rule S moves none. INFL.BK's FY rows carry no
    returnOnEquity: the topic's metrics keep such rows, and check M must read them too."""
    src = synthetic_source() if src is None else src
    src.execute("UPDATE key_metrics SET returnOnEquity = NULL WHERE symbol = 'INFL.BK'")
    rule_columns(src, version=4)
    for s, (name, isin, cap) in WH52_ADDED.items():
        src.execute("INSERT INTO profile VALUES (?, 'SET', 'TH', ?, 'Industrials', 5e10, TRUE, 'THB', ?, NULL, FALSE,"
                    " FALSE, FALSE, NULL)", [s, isin, name])
        for y in range(1998, 2025):
            fy = date(y, 12, 31)
            src.execute("INSERT INTO key_metrics VALUES (?, 'FY', ?, ?, 0.2, 0.1, ?)", [s, fy.isoformat(), ep(fy), cap])
            src.execute("INSERT INTO income_statement VALUES (?, 'FY', ?, ?, ?, 2e9, 2.0, 1e9, ?, 'THB')",
                        [s, fy.isoformat(), ep(fy), 1000.0 * 1.05 ** (y - 1998), (fy + timedelta(days=60)).isoformat()])
    traded = {r[0] for r in src.execute("SELECT date FROM stock_eod WHERE symbol = 'A00.BK'").fetchall()}
    src.executemany("INSERT INTO stock_eod VALUES (?, ?, ?, ?, ?, ?)",   # window_bars' rows on every A00.BK day
                    [(AG_BR_PREF, d.isoformat(), ep(d), price(AG_BR_PREF, d), price(AG_BR_PREF, d),
                      0.0 if d in CLOSED else 1e5) for d in sorted(map(date.fromisoformat, traded))])
    days = [d for d in weekdays(date(1999, 1, 4), date.fromisoformat(max(traded))) if d.isoformat() not in traded]
    lines = [r[0] for r in src.execute("SELECT DISTINCT symbol FROM profile ORDER BY 1").fetchall()
             if r[0] not in (AG_BR_ORD, *WH52_UNRANKED)]
    quiet = [(c - timedelta(days=k)).isoformat() for c in CLOSED for k in range(1, 21) if k != 11]   # BAD.BK's
    src.execute("CREATE TEMP TABLE _wh52_px(symbol VARCHAR, q INTEGER, px DOUBLE)")
    quarters = sorted({(d.year - 2000) * 4 + (d.month - 1) // 3: d for d in days}.items())
    src.executemany("INSERT INTO _wh52_px VALUES (?, ?, ?)", [(s, q, price(s, d)) for s in lines for q, d in quarters])
    src.execute("CREATE TEMP TABLE _wh52_days(day VARCHAR, e BIGINT, q INTEGER)")
    src.executemany("INSERT INTO _wh52_days VALUES (?, ?, ?)",
                    [(d.isoformat(), ep(d), (d.year - 2000) * 4 + (d.month - 1) // 3) for d in days])
    src.execute("""
        INSERT INTO stock_eod SELECT p.symbol, d.day, d.e, p.px, p.px, CASE WHEN p.symbol = ? THEN 10.0 ELSE 1e5 END
        FROM _wh52_px p JOIN _wh52_days d ON d.q = p.q
        WHERE NOT EXISTS (SELECT 1 FROM stock_eod x WHERE x.symbol = p.symbol AND x.date = d.day)
          AND NOT (p.symbol = 'DLST.BK' AND d.day > ?)
          AND NOT (p.symbol = 'BAD.BK' AND list_contains(?, d.day))
        ORDER BY p.symbol, d.e""", [WH52_THIN, DELISTED.isoformat(), quiet])
    src.execute("DROP TABLE _wh52_px")
    src.execute("DROP TABLE _wh52_days")
    src.execute("ALTER TABLE stock_eod ADD COLUMN high DOUBLE")
    src.execute("UPDATE stock_eod SET high = close")
    return vary(src)


# The data checks each opted-in topic runs: its block's version, and its rules the version's config
DC_VERSIONS = {"deleveraging": "dc-1", "cyclical-timing": "dc-1", "defensive-quality": "dc-1", "asset-growth": "dc-1",
               "fcf-conversion": "dc-3", "52-week-high": "dc-3", "dividend-growth": "dc-4", "rising-yield": "dc-3"}
DC_CONFIGS = du.DATA_CHECKS_BY_VERSION


def dc_header_failures(topic, dcb):
    """The block's header: mode on, no cap, the topic's version (DC_VERSIONS) and that version's rules, so a dc-3
    topic carries rule S (stale_repeat) and the code's hand list (factor_hand), and a dc-1 topic neither."""
    ver = DC_VERSIONS.get(topic)
    want = json.loads(json.dumps({k: v for k, v in DC_CONFIGS.get(ver, {}).items() if k != "version"}))
    rules = dcb.get("rules") or {}
    if dcb["mode"] != "on" or dcb["max_single_return"] is not None or dcb["version"] != ver or rules != want:
        return [f"{topic}: header {dcb['mode']} {dcb['max_single_return']} {dcb['version']}, want {ver}; rules "
                f"differ in {sorted(k for k in set(rules) | set(want) if rules.get(k) != want.get(k))}"]
    return []


def topic_failures(topic, src, tmp, mod=None, tag=""):
    """One opted-in topic end to end on its synthetic leg. mod: the topic module to run (a mutant), tag names
    its files apart."""
    f = []
    runs = {m: run_topic(topic, src, m, "on", tmp, tag=tag, mod=mod) for m in ("drop", "ltp", "both")}
    unc, _ = run_topic(topic, src, "ltp", "uncapped", tmp, tag=tag, mod=mod)
    drop, both, ltp = runs["drop"][0], runs["both"][0], runs["ltp"][0]
    g = {"topic": topic, "pairs": [{"published_cagr_path": "portfolio.cagr", "ltp_block_path": "ltp"}]}
    _, probs = check_stage_a(g, both, drop, ltp, with_ltp=True)
    f += [f"{topic} stage-a: {p}" for p in probs]
    dcb = drop.get("data_checks")
    if dcb is None or list(drop).index("data_checks") != list(drop).index("isin_dedup") + 1:
        f.append(f"{topic}: data_checks sits right after isin_dedup")
        return f
    if has_ltp_keys(dcb) or "exit_method" in json.dumps(dcb):
        f.append(f"{topic}: a data_checks key names LTP or exit_method")
    if dcb != both["data_checks"] or dcb != ltp["data_checks"]:
        f.append(f"{topic}: data_checks differs across exit methods")
    hits, counts = [], {}
    sri.walk(drop, "", topic, hits, counts, False)
    if hits or counts.get("nodes") != 1:
        f.append(f"{topic}: accounting nodes {counts} {hits}")
    hits = []
    sri.funnel_scan(drop, "", topic, hits, {})
    if hits:
        f.append(f"{topic}: funnel {hits}")
    ev, c = dcb["events"], dcb["counts"]
    if ev != sorted(ev, key=du._event_key):
        f.append(f"{topic}: events not sorted")
    shuffled = DataChecks("on")
    shuffled.events, shuffled.large_moves = random.Random(7).sample(ev, len(ev)), list(reversed(dcb["large_moves"]))
    blk = shuffled.block()
    if json.dumps(blk["events"]) != json.dumps(ev) or json.dumps(blk["large_moves"]) != json.dumps(dcb["large_moves"]):
        f.append(f"{topic}: shuffled events give different JSON")
    f += dc_header_failures(topic, dcb)
    if not all(isinstance(v, int) for k, v in c.items() if k != "rows_moved") or \
            not all(isinstance(v, int) for v in c["rows_moved"].values()):
        f.append(f"{topic}: counts are ints")
    kinds = {(e["check"], e["symbol"]) for e in ev}
    want_dates = ["2012-01-02", "2012-07-02"] if quarterly(topic) else ["2012-07-02"]
    if [x["date"] for x in dcb["closed_dates"]] != want_dates:
        f.append(f"{topic}: closed dates {dcb['closed_dates']}")
    want = {("exit_bar", "BAD.BK"), ("twin", "TWN.BK"), ("twin", "STD-R.BK"), ("cap", "INFL.BK"),
            ("factor_flag", "BIG.BK"), ("exit_bar", "ZV.BK"), ("entry_bar", "ZV.BK")}
    if quarterly(topic):
        want |= {("entry_bar", "BAD.BK"), ("factor_flag", "A05.BK")}
    elif DATA_CHECKS_TOPICS[topic] == 2:   # a signal with its own floor (cyclical-timing)
        want |= {("signal_cap", "INFL.BK")}
    if want - kinds:
        f.append(f"{topic}: missing events {sorted(want - kinds)}")
    if [m["symbol"] for m in dcb["large_moves"]] != ["BIG.BK"]:
        f.append(f"{topic}: large moves {[(m['rebalance_date'], m['symbol']) for m in dcb['large_moves']]}")
    reasons = {e["reason"] for e in ev if e["check"] == "twin"}
    if reasons != {"ordinary_first", "stand_in"} or c["twins_linked"] != 2:
        f.append(f"{topic}: twins {reasons} linked {c['twins_linked']}")
    # A07.BK FY2010 is 'unchecked' through cap_check_sql and the floors: listed, no cap event, and held
    # in the books that read that row, as in the uncapped arm (FMP's cap clears the floor). Its FY rows
    # before the 1:5 with no bars are unchecked too: the split record alone gives no divisor.
    un = [(u["symbol"], u["fy"], u["cap"]) for u in dcb.get("cap_unchecked", [])]
    if un != [("A07.BK", f"{y}-12-31", 5.007e10) for y in range(1998, 2019)]:
        f.append(f"{topic}: cap_unchecked {un}, want A07.BK FY1998 to FY2018 at 5.007e10")
    if any(e["symbol"] == "A07.BK" and e["check"] in ("cap", "signal_cap") for e in ev):
        f.append(f"{topic}: A07.BK has a cap event, but an unchecked row keeps FMP's cap")
    held = lambda res: {r["rebalance_date"] for r in res["period_data"] if "A07.BK" in r["holdings"].split(",")}
    fy10 = {"2011-04-01", "2011-07-01", "2011-10-01", "2012-01-01"} if quarterly(topic) else {"2011-07-01"}
    if not fy10 <= held(unc) or held(ltp) != held(unc):
        f.append(f"{topic}: A07.BK not held at {sorted(fy10 - held(ltp))} (books on its FY2010 row), or held "
                 f"apart from the uncapped arm: {sorted(held(ltp) ^ held(unc))}")
    keys = ["entry_bars_moved", "exit_bars_moved", "entries_lost", "exits_lost", "twins_collapsed", "cap_excluded",
            "factor_flags"]
    keys += ["signal_cap_excluded"] if DATA_CHECKS_TOPICS[topic] == 2 else []
    for r in drop["period_data"]:
        if [k for k in keys if k not in r] or any(r[k] is not None and not isinstance(r[k], int) for k in keys):
            f.append(f"{topic}: period row {r['rebalance_date']} keys")
            break
        held = [h for h in r["holdings"].split(",") if h and not h.startswith("CASH")]
        if {"INFL.BK", "TWN-R.BK"} & set(held):
            f.append(f"{topic}: {r['rebalance_date']} holds a name the checks remove: {held}")
            break
    n_cap = sum(r["cap_excluded"] or 0 for r in drop["period_data"])
    if n_cap != c["cap_excluded"]:
        f.append(f"{topic}: per-period cap_excluded {n_cap} != counts {c['cap_excluded']}")
    fl = ltp["ltp"]
    if not (fl["traded_only"] and all("ltp_close" in x and "factor_check" in x for x in fl["fills"])
            and "factor_flagged" in fl and fl.get("large_move_fills") == len(fl.get("large_moves", [None]))):
        f.append(f"{topic}: ltp block lacks traded_only provenance")
    refused = dc_results_problem(ltp)
    if topic in COST_RATE_TOPICS:   # it states its cost convention: gate 15 recomputes its rows from holdings_full
        if "holdings_full" not in (refused or ""):
            f.append(f"{topic}: the results check must refuse a file without holdings_full, got {refused}")
    elif refused:
        f.append(f"{topic}: the results check must pass mode on, got {refused}")
    if not dc_results_problem(unc):
        f.append(f"{topic}: the results check must refuse the uncapped arm")
    if quarterly(topic) and not (fl["fills"] and fl["zero_volume_rows_moved"] >= 1):
        f.append(f"{topic}: DLST.BK's LTP fill skips its stale zero-volume print ({fl['fills']})")
    ub = unc["data_checks"]
    if ub["mode"] != "uncapped" or ub["events"] or ub["large_moves"] or ub["closed_dates"] or ub["cap_unchecked"] or \
            any(v for k, v in ub["counts"].items() if k != "rows_moved") or any(ub["counts"]["rows_moved"].values()):
        f.append(f"{topic}: the uncapped arm records nothing, got {ub['counts']}")
    if "traded_only" in unc["ltp"]:
        f.append(f"{topic}: the uncapped arm's LTP is the plain one")
    # what the checks did, visible against the uncapped arm: BAD.BK's closed-day exit
    bad = "2011-10-01" if quarterly(topic) else "2011-07-01"
    pr = lambda res: next(r["portfolio_return"] for r in res["period_data"] if r["rebalance_date"] == bad)
    if not pr(unc) > pr(ltp) + 0.05:
        f.append(f"{topic}: {bad} uncapped {pr(unc)} vs on {pr(ltp)}: BAD.BK's +246% should only be in the uncapped arm")
    return f


def defensive_rules_failures(src, tmp):
    """defensive-quality's universe rules end to end on defensive_source(): NOTE.BK and DUP.BK (one of its two
    profile rows) leave the sector map, the yield rule's lines leave every screen under their reasons (CUR.BK
    by its cash-flow currency, LAG.BK for want of a same-FY cash-flow row), OK.BK stays in every book, the
    block sits after data_checks and is equal across exit methods (the uncapped arm's floor reads the raw
    cap, so only its ordinary_shares part must match), each priced period lists its screened names with no
    entry price (DLST.BK from its delisting on), a dropped line frees its slot, and a leg with no cash-flow
    rows still runs."""
    f = []
    runs = {m: run_topic("defensive-quality", src, m, "on", tmp) for m in ("drop", "ltp", "both")}
    (drop, sqls), unc = runs["drop"], run_topic("defensive-quality", src, "ltp", "uncapped", tmp)[0]
    keys = list(drop)
    if "universe_rules" not in drop or keys.index("universe_rules") != keys.index("data_checks") + 1:
        return ["universe_rules sits right after data_checks"]
    ub = drop["universe_rules"]
    if any(r[0]["universe_rules"] != ub for r in runs.values()) or \
            unc["universe_rules"]["ordinary_shares"] != ub["ordinary_shares"]:
        f.append("universe_rules differs across exit methods, or ordinary_shares in the uncapped arm")
    if (ub["version"], ub["ordinary_shares"]["rules"], ub["dividend_yield"]["rules"]) != \
            ("ur-1", du.ORDINARY_RULES, du.YIELD_RULES):
        f.append("universe_rules header")
    rem = [(r["symbol"], r["reason"], r["name"]) for r in ub["ordinary_shares"]["removed"]]
    if rem != [("DUP.BK", "name_term", "Twin Name PCL Units"), ("NOTE.BK", "name_term", DEF_RULES["NOTE.BK"][3])] or \
            ub["ordinary_shares"]["by_reason"] != {"name_term": 2}:
        f.append(f"removed {rem}")
    if not any(du.non_ordinary_sql("p") in s for s in sqls):
        f.append("no query sent carries non_ordinary_sql")
    drops = ub["dividend_yield"]["drops"]
    by = {}
    for d in drops:
        by.setdefault(d["symbol"], set()).add(d["reason"])
    want = {"ADR.BK": {"cross_currency"}, "HIGH.BK": {"above_ceiling"}, "UNV.BK": {"unverifiable"},
            "CUR.BK": {"cross_currency"}, "LAG.BK": {"unverifiable"}}
    if by != want:
        f.append(f"yield drops {by}")
    dates = {r["rebalance_date"] for r in drop["period_data"]}
    for s in want:
        if {d["rebalance_date"] for d in drops if d["symbol"] == s} != dates:
            f.append(f"{s} is not dropped at every screen")
    adr = next(d for d in drops if d["symbol"] == "ADR.BK")
    if (adr["vendor_yield"], adr["paid_yield"], adr["trade_ccy"], adr["report_ccy"]) != (0.08, 0.016, "USD", "THB") or \
            next(d for d in drops if d["symbol"] == "UNV.BK")["paid_yield"] is not None:
        f.append(f"drop record {adr}")
    for r in drop["period_data"]:
        if not r["stocks_held"]:
            continue
        held = set(r["holdings"].split(","))
        if held & (set(DEF_RULES) - {"OK.BK"}) or "OK.BK" not in held:
            f.append(f"{r['rebalance_date']} holds {sorted(held & set(DEF_RULES))}")
            break
        if len(r.get("entry_unpriced") or []) != r["screened"] - r["entry_buyable"]:
            f.append(f"{r['rebalance_date']}: entry_unpriced {r.get('entry_unpriced')}")
            break
    dl = {r["rebalance_date"] for r in drop["period_data"] if "DLST.BK" in (r.get("entry_unpriced") or [])}
    if dl != {d for d in dates if d >= "2018-07-01"}:
        f.append(f"DLST.BK unpriced at {sorted(dl)}, want every rebalance from 2018-07-01")
    # a dropped line frees its slot: the top 5 are OK.BK and the next four 6% lines, not 5 less the drops
    mod = load_topic("defensive-quality")
    floor = mod.get_mktcap_threshold(["SET"])
    dc, ur = DataChecks("on"), du.UniverseRules()
    with contextlib.redirect_stdout(io.StringIO()):
        con = mod.fetch_data_via_api(FakeClient(src), ["SET"], du.generate_rebalance_dates(2000, 2025, "annual", [7]),
                                     mktcap_min=floor, dc=dc, ur=ur)
    mod.MAX_STOCKS = 5   # a fresh module, used only here
    picked = [s for s, _, _ in mod.screen_stocks(con, date(2015, 7, 1), floor, offset_days=1, dc=dc, ur=ur)]
    if picked != ["OK.BK", "BAD.BK", "BIG.BK", "DLST.BK", "STD-R.BK"]:
        f.append(f"top 5 {picked}")
    # no cash-flow rows at all, answered with no bytes as the API never does (query_parquet's placeholder
    # has no columns): paid_cache is typed and empty, and each cross-currency line is unverifiable
    # (CUR.BK's ratios row says USD, so with no cash-flow row it is not cross-currency)
    bare, ur = defensive_source(), du.UniverseRules()
    bare.execute("DELETE FROM cash_flow_statement")
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            con = mod.fetch_data_via_api(EmptyBytesClient(bare), ["SET"], [date(2015, 7, 1), date(2016, 7, 1)],
                                         mktcap_min=floor, ur=ur)
        mod.screen_stocks(con, date(2015, 7, 1), floor, offset_days=1, ur=ur)
    except Exception as e:   # the empty-result placeholder has no columns
        return f + [f"a leg with no cash-flow rows: {type(e).__name__}: {e}"]
    got = sorted((d["symbol"], d["reason"]) for d in ur.drops)
    if got != [("ADR.BK", "unverifiable"), ("HIGH.BK", "above_ceiling"), ("LAG.BK", "unverifiable"),
               ("OK.BK", "unverifiable"), ("UNV.BK", "unverifiable")]:
        f.append(f"no cash-flow rows: drops {got}")
    return f


# ---------------------------------------------------------------- gate 15 must fail

# ---------------------------------------------------------------- H: F's hand list (dc-3)

# Real rows: (rebalance date, exit date, adjClose at the entry bar, adjClose at the exit bar) from stock_eod
HAND_ROWS = {"KINV-B.ST": (date(2014, 7, 1), date(2015, 7, 1), 3.45, 5.88),      # bars 2014-07-02, 2015-07-02
             "AKSO.OL": (date(2024, 10, 1), date(2025, 1, 1), 21.56, 29.31),     # bars 2024-10-02, 2025-01-02
             "DLAR.L": (date(2008, 7, 1), date(2009, 7, 1), 192.861, 485.433)}   # bars 2008-07-02, 2009-07-02
# Each band flag that moves its leg's excess by 0.1pp or more on a close-basis swap, at the committed results
REVIEW_EFFECTS = {
    ("52-week-high", "JNB", "TKG.JO", "2009-04-01"): -0.1084,
    ("52-week-high", "KSC", "000120.KS", "2009-04-01"): -0.2489,
    ("52-week-high", "LSE", "DLAR.L", "2008-10-01"): -0.1711,
    ("52-week-high", "SHZ_SHH", "000601.SZ", "2005-10-01"): 0.2515,
    ("52-week-high", "STO", "KINV-B.ST", "2018-04-01"): -0.1043,
    ("52-week-high", "TSX", "OVV.TO", "2002-04-01"): -0.1171,
    ("52-week-high", "XETRA", "SDF.DE", "2001-10-01"): 0.1214,
    ("asset-growth", "HKSE", "0127.HK", "2016-07-01"): -0.1375,
    ("asset-growth", "HKSE", "1428.HK", "2024-07-01"): -0.1251,
    ("asset-growth", "LSE", "CRDA.L", "2005-07-01"): -0.1376,
    ("asset-growth", "LSE", "DLAR.L", "2008-07-01"): -0.2798,
    ("asset-growth", "SAO", "LIGT3.SA", "2008-07-01"): -0.1203,
    ("asset-growth", "SAO", "PETR3.SA", "2022-07-01"): -0.1101,
    ("asset-growth", "SAU", "3003.SR", "2020-07-01"): -0.2252,
    ("asset-growth", "STO", "KINV-B.ST", "2014-07-01"): -0.1759,
    ("asset-growth", "STO", "KINV-B.ST", "2020-07-01"): -0.1497,
    ("cyclical-timing", "HKSE", "1171.HK", "2023-07-01"): -0.1033,
    ("cyclical-timing", "HKSE", "1919.HK", "2022-07-01"): -0.1080,
    ("cyclical-timing", "LSE", "CRDA.L", "2006-07-01"): 0.1212,
    ("cyclical-timing", "NYSE_NASDAQ_AMEX", "ETP", "2014-07-01"): 0.1176,
    ("cyclical-timing", "SAU", "3003.SR", "2020-07-01"): -0.2119,
    ("cyclical-timing", "XETRA", "SDF.DE", "2002-07-01"): -0.1119,
    ("defensive-quality", "SHZ_SHH", "000423.SZ", "2006-07-01"): -0.1043,
    ("deleveraging", "JNB", "ABG.JO", "2013-07-01"): 0.2185,
    ("deleveraging", "JNB", "TSG.JO", "2011-10-01"): 0.1568,
    ("deleveraging", "LSE", "ELM.L", "2001-07-01"): -0.1172,
    ("deleveraging", "OSL", "AKSO.OL", "2024-10-01"): -0.3520,
    ("deleveraging", "OSL", "SCHA.OL", "2024-04-01"): -0.1348,
    ("deleveraging", "OSL", "SCHB.OL", "2024-04-01"): -0.1404,
    ("deleveraging", "SET", "RAM.BK", "2017-10-01"): 0.1083,
    ("deleveraging", "SHZ_SHH", "600997.SS", "2006-01-01"): -0.1126,
    ("fcf-conversion", "HKSE", "1428.HK", "2024-07-01"): -0.1193,
    ("fcf-conversion", "LSE", "CRDA.L", "2006-07-01"): 0.1421,
    ("fcf-conversion", "LSE", "EXPN.L", "2011-07-01"): -0.1633,
    ("fcf-conversion", "SHZ_SHH", "600036.SS", "2005-07-01"): -0.1088,
}


def hand_unit_failures(m=du):
    """DataChecks.hand on real rows: KINV-B.ST 2014 (rebuilt: books -0.0499, the hand event carries its adjClose
    return 0.704348), AKSO.OL 2024-10 (real: its return stands, logged), DLAR.L 2008 (a range: books its midpoint);
    a return moved past log_tolerance logs hand_stale and books as given, one within it applies; a quarterly span
    from the same date, a filled name and the uncapped mode match nothing; dc-1 and dc-2 return the list itself;
    record=False logs nothing; a cash period drops its events; the dc-3 block counts each kind, dc-1's has none."""
    f = []
    v3 = m.DATA_CHECKS_V3
    ret = lambda s: HAND_ROWS[s][3] / HAND_ROWS[s][2] - 1

    def run(dc, s, r=None, x=None, filled=(), record=True):
        d, x0, _, _ = HAND_ROWS[s]
        return dc.hand([(s, ret(s) if r is None else r, 1e9), ("OTHER", 0.1, 1e9)], d, x or x0, filled=filled,
                       record=record)

    def logged(dc, s, held=True):
        dc._commit_hand(HAND_ROWS[s][0], held)
        return [e for e in dc.events if e["check"].startswith("hand")]

    dc = m.DataChecks("on", v3)
    out, ev = run(dc, "KINV-B.ST"), logged(dc, "KINV-B.ST")
    if out != [("KINV-B.ST", -0.0499, 1e9), ("OTHER", 0.1, 1e9)] or len(ev) != 1 or \
            (ev[0]["check"], ev[0]["kind"], ev[0]["booked"], ev[0]["return_adj"]) != ("hand", "rebuilt", -0.0499, 0.704348):
        f.append(f"rebuilt KINV-B.ST 2014: {out} {ev}")
    dc = m.DataChecks("on", v3)
    out, ev = run(dc, "AKSO.OL"), logged(dc, "AKSO.OL")
    if out[0][1] != ret("AKSO.OL") or [(e["check"], e["kind"], e["booked"]) for e in ev] != [("hand", "real", 0.359462)]:
        f.append(f"real AKSO.OL 2024-10: {out} {ev}")
    dc = m.DataChecks("on", v3)
    out, ev = run(dc, "DLAR.L"), logged(dc, "DLAR.L")
    if out[0][1] != 0.03475 or [e["range"] for e in ev] != [[0.0157, 0.0538]]:
        f.append(f"range DLAR.L 2008: {out} {ev}")
    for shift, applied in ((0.004, True), (0.01, False)):
        dc = m.DataChecks("on", v3)
        r = (1 + ret("KINV-B.ST")) * math.exp(shift) - 1
        out, ev = run(dc, "KINV-B.ST", r=r), logged(dc, "KINV-B.ST")
        want = ("hand", -0.0499) if applied else ("hand_stale", r)
        if (ev[0]["check"], out[0][1]) != want or dc.block()["counts"]["hand_stale"] != (0 if applied else 1):
            f.append(f"KINV-B.ST with its return moved by {shift} in log: {ev[0]['check']}, booked {out[0][1]}, "
                     f"counts {dc.block()['counts']}")
    kept = (("KINV-B.ST", "2014-07-01", "2015-07-01", "kept", None, None, 0.704348, ("test",),
             "a kept entry for the test: reviewed, can't be rebuilt, adjClose stands"),)
    dc = m.DataChecks("on", {**v3, "factor_hand": m._hand_config(kept)})
    out, ev = run(dc, "KINV-B.ST"), logged(dc, "KINV-B.ST")
    if out[0][1] != ret("KINV-B.ST") or [(e["check"], e["kind"]) for e in ev] != [("hand", "kept")] or \
            dc.block()["counts"]["hand_kept"] != 1:
        f.append(f"kept KINV-B.ST 2014: {out} {ev}")
    for label, dc, kw in (("a quarterly span from the same date", m.DataChecks("on", v3), {"x": date(2014, 10, 1)}),
                          ("a filled name", m.DataChecks("on", v3), {"filled": {"KINV-B.ST"}}),
                          ("the uncapped mode", m.DataChecks("uncapped", v3), {})):
        out, ev = run(dc, "KINV-B.ST", **kw), logged(dc, "KINV-B.ST")
        if out[0][1] != ret("KINV-B.ST") or ev:
            f.append(f"{label} matched: {out} {ev}")
    for cfg in (m.DATA_CHECKS_V1, m.DATA_CHECKS_V2):
        clean = [("KINV-B.ST", ret("KINV-B.ST"), 1e9)]
        dc = m.DataChecks("on", cfg)
        if dc.hand(clean, *HAND_ROWS["KINV-B.ST"][:2]) is not clean or "hand_stale" in dc.block()["counts"]:
            f.append(f"{cfg['version']} does something with the hand list")
    dc = m.DataChecks("on", v3)
    run(dc, "KINV-B.ST")
    run(dc, "KINV-B.ST", filled={"KINV-B.ST"}, record=False)
    if [e["check"] for e in logged(dc, "KINV-B.ST")] != ["hand"]:
        f.append("record=False replaced the period's events")
    dc = m.DataChecks("on", v3)
    run(dc, "KINV-B.ST")
    if logged(dc, "KINV-B.ST", held=False) or dc._hand_booked:
        f.append("a cash period kept its hand events")
    dc = m.DataChecks("on", v3)
    for s in HAND_ROWS:
        run(dc, s)
        logged(dc, s)
    c = dc.block()["counts"]
    if (c["hand_rebuilt"], c["hand_real"], c["hand_kept"], c["hand_stale"]) != (2, 1, 0, 0) or \
            dc.block()["rules"]["factor_hand"]["entries_sha256"] != v3["factor_hand"]["entries_sha256"]:
        f.append(f"dc-3 block counts {c}")
    return f


def results_file(root, where):
    """A leg as found_in and REVIEW_EFFECTS name it, "<topic>/<leg>" (results/returns_<leg>.json) or
    "<topic>/diagnostics/<name>" (results/diagnostics/<name>.json, a diagnostic run such as financials_out)."""
    topic, *leg = where.split("/")
    if len(leg) == 2 and leg[0] == "diagnostics":
        return os.path.join(root, topic, "results", "diagnostics", f"{leg[1]}.json")
    return os.path.join(root, topic, "results", f"returns_{'/'.join(leg)}.json")


def split_check_record(root, where):
    """A leg's committed split_check record (scripts/split_check.py --json's output), as found_in names the leg:
    <topic>/results/split_check/<leg>.json, outside review_files' globs."""
    topic, *leg = where.split("/")
    return os.path.join(root, topic, "results", "split_check", f"{'/'.join(leg)}.json")


def review_files(root, topic):
    """(leg, path) for each committed results file of a topic that factor_review reads, legs named as
    results_file() reads them."""
    d = os.path.join(root, topic, "results")
    return ([(os.path.basename(p)[8:-5], p) for p in sorted(glob.glob(os.path.join(d, "returns_*.json")))]
            + [("diagnostics/" + os.path.basename(p)[:-5], p)
               for p in sorted(glob.glob(os.path.join(d, "diagnostics", "*.json")))])


def hand_basis(root, where, res, e):
    """Whether the found_in leg res gives the entry e a basis on its span: a band factor_flag, or check L's listing
    (data_checks.large_moves), with the entry's adjClose return; or a candidate of the leg's committed split_check
    record (split_check_basis). LTP fills have their own list from dc-4."""
    span, same = (e["symbol"], e["rebalance_date"]), lambda r: abs(r - e["return_adj"]) <= 1e-6
    dcb = res.get("data_checks") or {}
    flags = [x for x in dcb.get("events", []) if x["check"] == "factor_flag" and "band" in x["reasons"]
             and (x["symbol"], x["rebalance_date"]) == span]
    return ((len(flags) == 1 and same(flags[0]["r_adj"]))
            or any((m["symbol"], m["rebalance_date"]) == span and same(m["return"]) for m in dcb.get("large_moves", []))
            or split_check_basis(split_check_record(root, where), res["universe"], e))


def split_check_basis(path, universe, e):
    """Whether the split_check record at path lists e's span (symbol, rebalance, exit) among its universe's
    rebuilds, or under hand_booked as a record taken after the entry books does, with an r_booked (the bars'
    adjClose return) within the hand list's log tolerance of e's adjClose return. The entries price from filings,
    so their booked return isn't compared with the rebuild. A hand_booked listing counts whatever the person's call
    on it: the entry's own review is the call."""
    if not os.path.exists(path):
        return False
    tol = du.DATA_CHECKS_V3["factor_hand"]["log_tolerance"]
    legs = [leg for leg in json.load(open(path))["legs"].values() if leg["universe"] == universe]
    return any((x["symbol"], x["rebalance"], x["exit"]) == (e["symbol"], e["rebalance_date"], e["exit_date"])
               and abs(math.log1p(x["r_booked"]) - math.log1p(e["return_adj"])) <= tol
               for leg in legs for x in leg["rebuilds"] + leg.get("hand_booked", []))


def hand_list_failures(root=ROOT, entries=None):
    """The list against the committed results: each entry's span, in each leg it was found in (a diagnostics
    file too), has the entry's exit date and a basis (hand_basis: a band factor_flag, a check L listing or the
    leg's split_check record); spans are unique; kinds, booked values and ranges are well formed; every entry
    carries evidence. root and entries: a test tree and list in place of the repo's and dc-4's, which holds dc-3's."""
    f = []
    entries = du.DATA_CHECKS_V4["factor_hand"]["entries"] if entries is None else entries
    spans = [(e["symbol"], e["rebalance_date"], e["exit_date"]) for e in entries]
    if len(set(spans)) != len(spans):
        f.append("a span is listed twice")
    for e in entries:
        ok = e["kind"] in ("rebuilt", "real", "kept") and len(e["evidence"]) > 40 and e["found_in"] and \
            ((e["booked"] is not None) == (e["kind"] == "rebuilt")) and \
            (e["range"] is None or e["range"][0] <= e["booked"] <= e["range"][1])
        if not ok:
            f.append(f"malformed entry {e['symbol']} {e['rebalance_date']}")
        for where in e["found_in"]:
            path = results_file(root, where)
            if not os.path.exists(path):
                f.append(f"{e['symbol']} {e['rebalance_date']}: found_in {where} has no results file")
                continue
            res = json.load(open(path))
            exit_ = {r["rebalance_date"]: r["exit_date"] for r in res["period_data"]}.get(e["rebalance_date"])
            basis = hand_basis(root, where, res, e)
            if exit_ != e["exit_date"] or not basis:
                f.append(f"{e['symbol']} {e['rebalance_date']} in {where}: exit {exit_}, basis {basis} (a band flag, "
                         "a check L listing or a split_check rebuild or hand_booked listing with its adjClose return)")
    return f


# The data-checks topics' committed files with no data_checks block, by topic: each ported topic's legs until its rerun.
NO_BLOCK_FILES = {"dividend-growth": 14, "rising-yield": 17}


def review_failures(root=ROOT, effects=None, entries=None, no_block=None):
    """factor_review on the data-checks topics' committed results, diagnostics files included: every leg
    reproduces; the effects of the listed flags match REVIEW_EFFECTS to 1e-4 and no other band flag reaches
    0.1pp; against its version's hand list (dc-3's for dc-1 and dc-2), nothing is left. A file with no
    data_checks block counts only where NO_BLOCK_FILES lists its topic, at that count. root, effects, entries and no_block: a test tree and
    its tables in place of the repo's."""
    import factor_review as fr
    effects = REVIEW_EFFECTS if effects is None else effects
    no_block = NO_BLOCK_FILES if no_block is None else no_block
    f, seen, blockless = [], set(), {}
    for t in DATA_CHECKS_TOPICS:
        for leg, p in review_files(root, t):
            res = json.load(open(p))
            if "data_checks" not in res:
                blockless[t] = blockless.get(t, 0) + 1
                continue
            if not fr.reproduces(res):
                f.append(f"{t}/{leg} doesn't reproduce")
            for (s, r, _), _, eff in fr.effects(res):
                k = (t, leg, s, r)
                if k in effects:
                    seen.add(k)
                    if abs(eff - effects[k]) > 1e-4:
                        f.append(f"{k}: effect {eff:.4f}, recorded {effects[k]}")
                elif abs(eff) >= 0.1:
                    f.append(f"{k}: effect {eff:.4f}, not recorded")
            own = DC_CONFIGS[res["data_checks"]["version"]].get("factor_hand") or du.DATA_CHECKS_V3["factor_hand"]
            left = [(span, eff) for span, _, eff in fr.unlisted(res, own["entries"] if entries is None else entries)
                    if abs(eff) >= 0.1]
            if left:
                f.append(f"{t}/{leg} unreviewed: {left}")
    if blockless != no_block:
        f.append(f"files with no data_checks block {blockless}, want {no_block}")
    if seen != set(effects):
        f.append(f"recorded flags not found: {sorted(set(effects) - seen)}")
    return f


ARM = "fcf-conversion/diagnostics/financials_out_NYSE_NASDAQ_AMEX"


def diagnostics_failures(tmp):
    """found_in and the review read a diagnostics file, on a test tree: asset growth Sweden's committed file
    as fcf-conversion's financials-out arm, beside a copy of fcf's SET file without its data_checks block. Its
    two KINV-B.ST flags, listed with the arm as found_in and in an effects table keyed by the arm, pass;
    unrecorded, a found_in without the diagnostics part, a block-less file of another topic or a count other
    than the pinned one each fail. Returns (name, failures, must_fail) rows."""
    def blockless(path):
        res = json.load(open(os.path.join(ROOT, "fcf-conversion", "results", "returns_SET.json")))
        res.pop("data_checks")
        json.dump(res, open(path, "w"))

    root = os.path.join(tmp, "diagnostics_tree")
    arm = results_file(root, ARM)
    os.makedirs(os.path.dirname(arm))
    shutil.copy(os.path.join(ROOT, "asset-growth", "results", "returns_STO.json"), arm)
    blockless(os.path.join(root, "fcf-conversion", "results", "returns_SET.json"))
    kinv = [e for e in du.DATA_CHECKS_V3["factor_hand"]["entries"]
            if e["symbol"] == "KINV-B.ST" and "asset-growth/STO" in e["found_in"]]
    leg = ARM.split("/", 1)[1]
    effects = {("fcf-conversion", leg, "KINV-B.ST", "2014-07-01"): REVIEW_EFFECTS[("asset-growth", "STO", "KINV-B.ST", "2014-07-01")],
               ("fcf-conversion", leg, "KINV-B.ST", "2020-07-01"): REVIEW_EFFECTS[("asset-growth", "STO", "KINV-B.ST", "2020-07-01")]}
    other = os.path.join(tmp, "diagnostics_other")
    shutil.copytree(root, other)
    os.makedirs(os.path.join(other, "asset-growth", "results"))
    blockless(os.path.join(other, "asset-growth", "results", "returns_SET.json"))
    one = {"fcf-conversion": 1}
    return [("found_in names the arm", hand_list_failures(root, [dict(e, found_in=[ARM]) for e in kinv]), False),
            ("found_in without the diagnostics part",
             hand_list_failures(root, [dict(e, found_in=[ARM.replace("/diagnostics", "")]) for e in kinv]), True),
            ("the review reads the arm", review_failures(root, effects, no_block=one), False),
            ("the arm's flags unrecorded", review_failures(root, {}, no_block=one), True),
            ("a block-less file of another topic", review_failures(other, effects, no_block=one), True),
            ("a block-less count other than the pinned one", review_failures(root, effects, no_block={"fcf-conversion": 2}), True)]


KINV14 = ("KINV-B.ST", "2014-07-01")


def basis_case(tmp, i, res, record=None, e=None):
    """hand_list_failures on the entry e (default KINV-B.ST 2014's) over a test tree holding res as the results file
    of e's found_in leg and record, when given, as that leg's split_check record."""
    e = e or next(e for e in du.DATA_CHECKS_V3["factor_hand"]["entries"]
                  if (e["symbol"], e["rebalance_date"]) == KINV14)
    root = os.path.join(tmp, "basis_tree", str(i))
    for path, doc in ((results_file(root, e["found_in"][0]), res), (split_check_record(root, e["found_in"][0]), record)):
        if doc is not None:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            json.dump(doc, open(path, "w"))
    return hand_list_failures(root, [e])


def fixture_basis():
    """test_split_check's TEST leg with its hand events booked, check L's listing taken off: (an entry on H's
    span, a round-ratio step whose bars return +100%, the results, the split_check record check_leg gives, which
    lists the span under hand_booked)."""
    import split_check
    import test_split_check as tsc   # it reads sys.argv at import
    res, bar_rows, split_rows = tsc.with_hand(tsc.fixture())
    res["data_checks"]["large_moves"] = []
    leg = split_check.check_leg(res, bar_rows, split_rows, tsc.RATIO)
    record = json.loads(json.dumps({"bar": split_check.BAR, "not_artifact": [],
                                    "legs": {"TEST": dict(leg, file="returns_TEST.json")}}, default=str))
    e = {"symbol": "H", "rebalance_date": tsc.P1[0], "exit_date": tsc.P1[1], "kind": "rebuilt", "booked": 0.0,
         "range": None, "return_adj": 1.0, "found_in": ["split-fixture/TEST"],
         "evidence": "test_split_check's H: adjClose and the close both double on one day, with no split row"}
    return e, res, record


def hand_basis_failures(tmp):
    """The hand list's bases beside a band flag, on test trees of asset growth Sweden's file with KINV-B.ST 2014's
    band flag taken out: a split_check record listing the span among the leg's rebuilds or under hand_booked,
    r_booked within the log tolerance, check_leg's record of test_split_check's leg taken after its hand entry
    books, and check L's listing (data_checks.large_moves) with the adjClose return, each pass; no basis, an
    r_booked past the tolerance, test_split_check's record on another return, another exit, a person's "no
    change", another leg's record, an LTP fill's listing (DataChecks.hand leaves a filled name alone), a listing on
    another return or rebalance date, and each basis on another symbol each fail. Returns (name, failures,
    must_fail) rows."""
    sto = json.load(open(os.path.join(ROOT, "asset-growth", "results", "returns_STO.json")))
    bare = copy.deepcopy(sto)
    bare["data_checks"]["events"] = [x for x in sto["data_checks"]["events"] if (x["symbol"], x["rebalance_date"])
                                     != KINV14 or x["check"] != "factor_flag"]
    r_adj, tol, other = 0.704348, du.DATA_CHECKS_V3["factor_hand"]["log_tolerance"], "KINV-A.ST"
    flag = next(x for x in sto["data_checks"]["events"] if (x["symbol"], x["rebalance_date"]) == KINV14
                and x["check"] == "factor_flag")
    other_flag = copy.deepcopy(bare)
    other_flag["data_checks"]["events"].append(dict(flag, symbol=other))

    def record(r_booked=None, exit_="2015-07-01", field="rebuilds", universe="STO", symbol=KINV14[0]):
        item = {"symbol": symbol, "rebalance": KINV14[1], "exit": exit_, "n": 20, "kind": "step",
                "key": f"{symbol}:{KINV14[1]}:2015-05-19", "r_booked": r_booked or r_adj, "r_rebuilt": -0.05,
                "leg_excess_move": 0.4}
        leg = {"universe": universe, "rebuilds": [], "not_artifact": [], "hand_booked": [], field: [item]}
        return {"bar": 0.15, "not_artifact": [], "legs": {universe: dict(leg, file="returns_STO.json")}}

    def listed(where, ret=r_adj, reb=KINV14[1], symbol=KINV14[0]):
        res = copy.deepcopy(bare)
        block = res["data_checks"] if where == "data_checks" else res["ltp"]
        block["large_moves"] = block["large_moves"] + [{"rebalance_date": reb, "symbol": symbol, "return": ret}]
        return res

    near, far = (1 + r_adj) * math.exp(tol * 0.8) - 1, (1 + r_adj) * math.exp(tol * 1.2) - 1
    h, h_res, h_record = fixture_basis()
    h_far = dict(h, return_adj=(1 + h["return_adj"]) * math.exp(tol * 1.2) - 1)
    cases = [("the band flag", sto, None, False), ("no basis", bare, None, True),
             ("a band flag on another symbol", other_flag, None, True),
             ("a split_check rebuild within the log tolerance", bare, record(near), False),
             ("a split_check rebuild past the log tolerance", bare, record(far), True),
             ("a split_check rebuild on another exit", bare, record(exit_="2015-10-01"), True),
             ("a split_check rebuild on another symbol", bare, record(symbol=other), True),
             ("a split_check hand_booked listing within the log tolerance", bare, record(near, field="hand_booked"),
              False),
             ("a split_check hand_booked listing on another symbol", bare, record(field="hand_booked", symbol=other),
              True),
             ("test_split_check's record after its hand entry books", h_res, h_record, False, h),
             ("test_split_check's record after its hand entry books, on another return", h_res, h_record, True, h_far),
             ("a split_check candidate a person called no change", bare, record(field="not_artifact"), True),
             ("another leg's split_check rebuild", bare, record(universe="OSL"), True),
             ("check L's large_moves", listed("data_checks"), None, False),
             ("check L's fills", listed("ltp"), None, True),
             ("check L's listing on another return", listed("data_checks", ret=0.71), None, True),
             ("check L's listing on another rebalance date", listed("data_checks", reb="2015-07-01"), None, True),
             ("check L's listing on another symbol", listed("data_checks", symbol=other), None, True)]
    return [(name, basis_case(tmp, i, res, rec, *e), bad) for i, (name, res, rec, bad, *e) in enumerate(cases)]


def dc3_file(res, drop_listed=(), drop_hand=(), stale=False, cagr_shift=0.0, min_pp=None, cfg=du.DATA_CHECKS_V3):
    """A committed results file as if run on dc-3 (cfg: another version) with the hand list: each listed span it
    holds books its entry, with its hand event; drop_listed leaves spans out of the file's list, drop_hand leaves
    their hand events out, stale adds a hand_stale event, cagr_shift moves the stated CAGR, min_pp sets the file's
    review threshold."""
    import factor_review as fr
    res = copy.deepcopy(res)
    fh = copy.deepcopy(cfg["factor_hand"])
    fh["entries"] = [e for e in fh["entries"] if (e["symbol"], e["rebalance_date"]) not in drop_listed]
    if min_pp is not None:
        fh["review_min_pp"] = min_pp
    dcb = res["data_checks"]
    dcb["version"], dcb["rules"]["factor_hand"] = cfg["version"], fh
    if "fill_hand" in cfg:
        dcb["rules"]["fill_hand"] = copy.deepcopy(cfg["fill_hand"])
    rows = {r["rebalance_date"]: r for r in res["period_data"]}
    for e in cfg["factor_hand"]["entries"]:
        flag = next((x for x in dcb["events"] if x["check"] == "factor_flag" and
                     (x["symbol"], x["rebalance_date"]) == (e["symbol"], e["rebalance_date"])), None)
        if flag is None or rows[e["rebalance_date"]]["exit_date"] != e["exit_date"]:
            continue
        booked = e["booked"] if e["kind"] == "rebuilt" else flag["r_adj"]
        row = rows[e["rebalance_date"]]
        row["portfolio_return"] = round(row["portfolio_return"] + (booked - flag["r_adj"]) / row["stocks_held"], 6)
        if (e["symbol"], e["rebalance_date"]) not in drop_hand:
            dcb["events"].append({"rebalance_date": e["rebalance_date"], "symbol": e["symbol"], "check": "hand",
                                  "side": None, "kind": e["kind"], "booked": du._sig(booked),
                                  "return_adj": flag["r_adj"], "listed_return_adj": e["return_adj"],
                                  "range": e["range"]})
    if stale:
        dcb["events"].append({"rebalance_date": "2010-07-01", "symbol": "X", "check": "hand_stale", "side": None})
    valid = fr._rows(res)
    c, x = fr._cagr_excess(res, valid, [r["portfolio_return"] for r in valid])
    res["portfolio"]["cagr"], res["comparison"]["excess_cagr"] = round(c + cagr_shift, 2), round(x, 2)
    return res


@contextlib.contextmanager
def rules_as(fr, cfg):
    """factor_review reading cfg as the rules of cfg's own version."""
    kept = fr.DATA_CHECKS_BY_VERSION
    fr.DATA_CHECKS_BY_VERSION = {**kept, cfg["version"]: cfg}
    try:
        yield
    finally:
        fr.DATA_CHECKS_BY_VERSION = kept


def gate_dc3_failures(fr=None):
    """factor_review.problems (gate 15) on asset growth Sweden's committed file made dc-3: as booked, none; KINV-B
    2014 off the file's list is unreviewed; a hand_stale event, KINV-B 2020's hand event missing, a CAGR that
    doesn't reproduce, or a recorded threshold that isn't the code's each fail; at a threshold equal to an unlisted
    flag's effect, that flag is unreviewed; a dc-1 or dc-2 file has none."""
    import factor_review
    fr = fr or factor_review
    f = []
    sto = json.load(open(os.path.join(ROOT, "asset-growth", "results", "returns_STO.json")))
    k14, k20 = ("KINV-B.ST", "2014-07-01"), ("KINV-B.ST", "2020-07-01")
    if fr.problems(dc3_file(sto)) or fr.problems(sto):
        f.append(f"as booked: {fr.problems(dc3_file(sto))} {fr.problems(sto)}")
    for label, kw, want in (("KINV-B 2014 off the file's list", {"drop_listed": (k14,)}, "unreviewed band flag KINV-B.ST 2014"),
                            ("a hand_stale event", {"stale": True}, "hand_stale"),
                            ("KINV-B 2020's hand event missing", {"drop_hand": (k20,)}, "KINV-B.ST 2020-07-01 not booked"),
                            ("a CAGR that doesn't reproduce", {"cagr_shift": 0.05}, "don't reproduce"),
                            ("another recorded threshold", {"min_pp": 0.5}, "recorded hand-list terms")):
        probs = fr.problems(dc3_file(sto, **kw))
        if not any(want in p for p in probs):
            f.append(f"{label}: {probs}")
    trimmed = dict(du.DATA_CHECKS_V3["factor_hand"], entries=[e for e in du.DATA_CHECKS_V3["factor_hand"]["entries"]
                                                              if (e["symbol"], e["rebalance_date"]) != k20])
    moved = dict(trimmed, entries=trimmed["entries"] + [dict(e, exit_date="2021-10-01") for e in
                                                        du.DATA_CHECKS_V3["factor_hand"]["entries"]
                                                        if (e["symbol"], e["rebalance_date"]) == k20])
    for label, code in (("taken off the list", trimmed), ("whose exit date moved", moved)):
        with rules_as(fr, {**du.DATA_CHECKS_V3, "factor_hand": code}):
            probs = fr.problems(dc3_file(sto))
        if not any("KINV-B.ST 2020-07-01 has no entry on the list any more" in p for p in probs):
            f.append(f"an entry {label}: {probs}")
    if not any("hand_stale" in p for p in fr.problems(dc3_file(sto, stale=True, cfg=du.DATA_CHECKS_V4))):
        f.append("a dc-4 file's hand events aren't reviewed")
    unlisted = max((t for t in fr.effects(dc3_file(sto)) if t[0][0] != "KINV-B.ST"), key=lambda t: abs(t[2]))
    probs = fr.problems(dc3_file(sto, min_pp=abs(unlisted[2])))
    if not any(f"unreviewed band flag {unlisted[0][0]} {unlisted[0][1]}" in p for p in probs):
        f.append(f"at a threshold of {abs(unlisted[2])}, {unlisted[0]} isn't unreviewed: {probs}")
    return f


# Data checks dc-1 to dc-3 as published: each config's sha256 (dc-3's without its entries, which grow with FACTOR_HAND)
DC_PINS = {"dc-1": "14f3912ad4fc2596be275a2120b56fc64fcbee3b125cde08b3a6a19e104998b8",
           "dc-2": "232c14994286e5168842fc95de090e6c75e25cf226c4214b8eb61089d0b6ed45",
           "dc-3": "216a3b048b470c1225b58134530951237669085ff05db56457b67cb7f5f3ecb3"}
# dc-3's rule opens and ends so; dc-4's keeps what lies between
DC3_RULE_ENDS = ("each band flag whose close-basis swap moves its leg's excess by review_min_pp or more is ",
                 "flags under review_min_pp, and flags on LTP fills, book adjClose")
DC4_RULE_ENDS = ("each band flag on window bars whose close-basis swap moves its leg's excess by review_min_pp or more, "
                 "and enough of the rest that the flags left off the list, all swapped together, move it by less than "
                 "joint_max_pp, is ",
                 "an entry with no band flag rests on a large_moves listing (check L) or on the leg's split_check "
                 "record (scripts/split_check.py); flags left off the list book adjClose; LTP fills sit outside this "
                 "bound: fill_hand books the reviewed ones, the rest book the basis their fill records")
FILL_RULE_ENDS = ("each LTP fill whose holding spans a split or consolidation adjClose missed, once the correction moves "
                  "its leg's excess by review_min_pp or more, is ",
                  "a fill's adjClose return is its ltp over the entry price; a rebuilt fill may book its ltp times "
                  "the missed ratio over the entry price, since adjClose carries the dividends; the fill keeps its "
                  "prices and flags, and its "
                  "hand key holds what it booked; fills left off the list book the basis their fill records")
NO_V4_ROWS = "FACTOR_HAND_V4 = ("   # where a row that only dc-4 books goes in data_utils.py


def dc4_config_failures(m=du):
    """The version constants of m (data_utils, or a mutant of its source): dc-1 to dc-3 match DC_PINS, key order
    included, and dc-3's entries are FACTOR_HAND's; dc-4 is dc-3 with its own hand block, whose rule text, 0.1pp
    threshold, 0.15pp joint bar and log tolerance are pinned; a row put in FACTOR_HAND_V4 in m's source reaches
    dc-4's list, after every shared row, and leaves dc-3's alone; DataChecks on dc-4 books the list and records
    the bar."""
    from factor_review import terms
    f = []
    vs = m.DATA_CHECKS_BY_VERSION
    if list(vs) != ["dc-1", "dc-2", "dc-3", "dc-4", "dc-5"] or any(c["version"] != v for v, c in vs.items()):
        f.append(f"DATA_CHECKS_BY_VERSION holds {[(v, c['version']) for v, c in vs.items()]}")
        return f
    for v, pin in DC_PINS.items():
        cfg = {k: terms(x) if k == "factor_hand" else x for k, x in vs[v].items()}
        if hashlib.sha256(json.dumps(cfg).encode()).hexdigest() != pin:
            f.append(f"{v} is not the published config")
    v3, v4 = vs["dc-3"], vs["dc-4"]
    if v3["factor_hand"]["entries"] != m._hand_entries(m.FACTOR_HAND):
        f.append("dc-3's entries are not FACTOR_HAND's")
    if {**{k: x for k, x in v4.items() if k != "fill_hand"}, "version": "dc-3", "factor_hand": None} != \
            {**v3, "factor_hand": None}:
        f.append("dc-4 differs from dc-3 outside its version, hand block and fill list")
    head, tail = DC3_RULE_ENDS
    middle = v3["factor_hand"]["rule"][len(head):-len(tail)]
    want = {"rule": DC4_RULE_ENDS[0] + middle + DC4_RULE_ENDS[1], "review_min_pp": 0.1, "joint_max_pp": 0.15,
            "log_tolerance": 0.005}
    if json.dumps(terms(v4["factor_hand"])) != json.dumps(want):
        f.append(f"dc-4's hand block is {terms(v4['factor_hand'])}, want {want}")
    want = {"rule": FILL_RULE_ENDS[0] + middle + FILL_RULE_ENDS[1], "review_min_pp": 0.1, "log_tolerance": 0.005}
    if json.dumps(terms(v4.get("fill_hand", {}))) != json.dumps(want):
        f.append(f"dc-4's fill list is on {terms(v4.get('fill_hand', {}))}, want {want}")
    if v4.get("fill_hand", {}).get("entries") != m._hand_entries(m.FILL_HAND):
        f.append("dc-4's fill entries are not FILL_HAND's")

    text = open(m.__file__).read()
    row = '("ONLY4.ST", "2015-07-01", "2016-07-01", "real", None, None, 0.1, ("asset-growth/STO",), "a test row"), '
    if text.count(NO_V4_ROWS) != 1:
        return f + [f"{NO_V4_ROWS!r} found {text.count(NO_V4_ROWS)} times"]
    with tempfile.TemporaryDirectory() as tmp:
        g = topic_from_text(text.replace(NO_V4_ROWS, NO_V4_ROWS + row), tmp, "data_utils_v4_row")
    lists = {v: [e["symbol"] for e in g.DATA_CHECKS_BY_VERSION[v]["factor_hand"]["entries"]] for v in ("dc-3", "dc-4")}
    shared = [r[0] for r in g.FACTOR_HAND]
    if lists["dc-3"] != shared:
        f.append("a dc-4 row changes dc-3's list")
    if lists["dc-4"][:len(shared) + 1] != shared + ["ONLY4.ST"]:
        f.append("dc-4's list is not FACTOR_HAND's rows and then its own")

    dc = m.DataChecks("on", v4)
    d, x, a0, a1 = HAND_ROWS["KINV-B.ST"]
    out = dc.hand([("KINV-B.ST", a1 / a0 - 1, 1e9)], d, x)
    block = dc.block()
    if out != [("KINV-B.ST", -0.0499, 1e9)] or block["version"] != "dc-4" or \
            block["rules"]["factor_hand"].get("joint_max_pp") != v4["factor_hand"].get("joint_max_pp"):
        f.append(f"DataChecks on dc-4 books {out} and records {block['version']}")
    return f


def dc4_config(rows=()):
    """dc-4 with FACTOR_HAND and `rows` on its list, whatever FACTOR_HAND_V4 holds."""
    return {**du.DATA_CHECKS_V4, "factor_hand": du._hand_config(du.FACTOR_HAND + tuple(rows), du.FACTOR_HAND_RULE_V4,
                                                               joint_max_pp=0.15)}


def real_row(span, event, where="asset-growth/STO"):
    """A hand-list row calling a band flag's adjClose return real."""
    return (*span, "real", None, None, event["r_adj"], (where,), "a test row: the adjClose return is taken to stand")


NAMES = [f"N{i}.ST" for i in range(10)]


def flags_file(moves, code):
    """An annual leg of ten 10% periods holding ten names each (NAMES), with one band flag per (period, move) of `moves`,
    whose close-basis swap moves its period by move / 10; the hand block is code's with no entries. A move of
    0.09 is about 0.09pp of excess."""
    import factor_review as fr
    rows = [{"rebalance_date": f"{y}-07-01", "exit_date": f"{y + 1}-07-01", "portfolio_return": 0.1,
             "spy_return": 0.02, "stocks_held": 10, "holdings": ",".join(NAMES)} for y in range(2010, 2020)]
    events = [{"rebalance_date": rows[i]["rebalance_date"], "symbol": f"F{n}", "check": "factor_flag",
               "side": None, "reasons": ["band"], "r_adj": 0.05, "r_close": 0.05 + m}
              for n, (i, m) in enumerate(moves)]
    c, x = fr._cagr_excess({"frequency": "annual"}, rows, [0.1] * 10)
    return {"frequency": "annual", "period_data": rows, "portfolio": {"cagr": round(c, 2)},
            "comparison": {"excess_cagr": round(x, 2)},
            "data_checks": {"mode": "on", "version": "dc-4", "events": events,
                            "rules": {"factor_hand": {**code, "entries": [], "entries_sha256": ""},
                                      "fill_hand": copy.deepcopy(du.DATA_CHECKS_V4["fill_hand"])}}}


def swapped_move(moves):
    """flags_file's joint move in pp, worked out here: the excess moves by what the leg's CAGR does."""
    rets = [0.1] * 10
    for i, m in moves:
        rets[i] += m / 10
    return ((math.prod(1 + r for r in rets)) ** 0.1 - 1.1) * 100


def joint_failures(fr=None):
    """factor_review's joint bound. On asset growth Sweden's file, whose six unlisted band flags each move the leg
    by under 0.1pp and together by -0.257pp: dc-4 refuses it and dc-3 doesn't, and listing the three flags
    next_reviews names clears it, but not on the file's list alone. On typed legs: the joint move is every swap at
    once, two in one period and large ones included; offsetting flags net; a move equal to a bar is refused, a hair
    under it in floats too, and one under it isn't; next_reviews
    takes the largest first, carries on where taking one raises the rest, and names a flag at the threshold that
    offsetting signs hide. A dc-4 file whose recorded terms aren't the code's is refused."""
    import factor_review
    fr = fr or factor_review
    f = []
    joint = lambda probs: [p for p in probs if "joint swap" in p]
    sto = json.load(open(results_file(ROOT, "asset-growth/STO")))
    cfg = dc4_config()
    code = cfg["factor_hand"]
    res = dc3_file(sto, cfg=cfg)
    flags = fr.unlisted(res, code["entries"])
    move, named = fr.joint_move(res, flags), fr.next_reviews(res, flags, 0.1, 0.15)
    if len(flags) != 6 or abs(move + 0.2566) > 1e-4 or max(abs(t[2]) for t in flags) >= 0.1:
        f.append(f"Sweden: {len(flags)} unlisted flags moving {move}")
    if [t[0][:2] for t in named] != [("MTG-A.ST", "2015-07-01"), ("HEXA-B.ST", "2012-07-01"), ("HEXA-B.ST", "2007-07-01")]:
        f.append(f"Sweden's next reviews: {named}")
    with rules_as(fr, cfg):
        probs = fr.problems(res)
        if len(probs) != 1 or not joint(probs):
            f.append(f"Sweden on dc-4: {probs}")
        for k, v in (("joint_max_pp", 1.0), ("review_min_pp", 0.5), ("log_tolerance", 0.5), ("rule", "another")):
            m = copy.deepcopy(res)
            m["data_checks"]["rules"]["factor_hand"][k] = v
            probs = fr.problems(m)
            if not any("recorded" in p for p in probs) or not joint(probs):
                f.append(f"Sweden on dc-4 with its recorded {k} changed: {probs}")
        m = copy.deepcopy(res)
        m["data_checks"]["rules"]["factor_hand"]["entries"] += du._hand_entries([real_row(s, e) for s, e, _ in named])
        probs = fr.problems(m)
        if not joint(probs):
            f.append(f"Sweden on dc-4 with its next reviews on the file's list alone: {probs}")
    probs = fr.problems(dc3_file(sto))
    if probs:
        f.append(f"Sweden on dc-3: {probs}")
    full =dc4_config(real_row(s, e) for s, e, _ in named)
    with rules_as(fr, full):
        probs = fr.problems(dc3_file(sto, cfg=full))
    if probs:
        f.append(f"Sweden with its next reviews listed: {probs}")

    terms = factor_review.terms(code)
    for label, moves in (("no flags", []), ("two in one period", [(3, 0.09), (3, 0.08), (5, 0.05)]),
                         ("large moves", [(1, 6.0), (4, -5.0), (7, 8.0)]), ("offsetting", [(2, 0.09), (6, -0.09)])):
        leg = flags_file(moves, terms)
        got = fr.joint_move(leg, fr.unlisted(leg, []))
        if abs(got - swapped_move(moves)) > 1e-9:
            f.append(f"{label}: joint move {got}, want {swapped_move(moves)}")
    probs = fr.problems(flags_file([(2, 0.09), (6, -0.09)], terms))
    if probs:
        f.append(f"offsetting flags: {probs}")
    moves = [(1, 0.09), (4, 0.08)]
    size = abs(fr.joint_move(flags_file(moves, terms), fr.unlisted(flags_file(moves, terms), [])))
    for label, bar, bad in (("at", size, True), ("just over", size * 1.0001, False)):
        own = dict(terms, entries=[], joint_max_pp=bar)
        with rules_as(fr, {**cfg, "factor_hand": own}):
            probs = fr.problems(flags_file(moves, own))
        if bool(joint(probs)) != bad:
            f.append(f"a bar {label} the joint move: {probs}")
    # moves that are the bars in exact arithmetic and a hair under them in floats
    at_joint, at_single = [(i, 0.015) for i in range(10)], [(3, (1.101 ** 10 / 1.1 ** 9 - 1.1) * 10)]
    with rules_as(fr, cfg):
        for label, moves, want in (("0.15pp joint", at_joint, "joint swap"), ("0.1pp single", at_single, "unreviewed")):
            leg = flags_file(moves, terms)
            probs = fr.problems(leg)
            if not any(want in p for p in probs) or not fr.next_reviews(leg, fr.unlisted(leg, []), 0.1, 0.15):
                f.append(f"a {label} move passes: {probs}")
    for label, moves, want in (
            ("nothing over", [(1, 0.07), (2, 0.07)], []),
            ("one is enough", [(1, 0.05), (2, 0.09), (3, 0.06)], ["F1"]),
            ("taking the largest raises the rest", [(1, 0.095), (2, -0.09), (3, -0.088), (4, -0.08)], ["F0", "F1", "F2"]),
            ("a flag at the threshold hidden by the others", [(1, -0.09), (2, 0.12), (3, -0.088)], ["F1", "F0"]),
            ("the hidden flag alone", [(1, -0.05), (2, 0.12)], ["F1"])):
        leg = flags_file(moves, terms)
        got = [s[0] for s, _, _ in fr.next_reviews(leg, fr.unlisted(leg, []), 0.1, 0.15)]
        if got != want:
            f.append(f"next reviews, {label}: {got}, want {want}")
    return f


def version_failures(fr=None):
    """factor_review.problems by the file's version, on asset growth Sweden's file: a dc-1 or dc-2 file has no hand
    list and a dc-3 or dc-4 file has one, or it is refused; an unknown version, null or not a string included, is
    refused; a file with no version is read as dc-1, so one with a list is refused. A row only dc-4 books faults a dc-4
    file that holds its span unbooked, never a dc-3 file. main prints each file's joint swap with dc-4's bar, and the
    flags to review next."""
    import factor_review
    fr = fr or factor_review
    f = []
    sto = json.load(open(results_file(ROOT, "asset-growth/STO")))
    cfg = dc4_config()
    listed3, joint4 = dc3_file(sto), dc3_file(sto, cfg=cfg)
    flags = fr.unlisted(joint4, cfg["factor_hand"]["entries"])
    full = dc4_config(real_row(s, e) for s, e, _ in flags)
    listed4 = dc3_file(sto, cfg=full)

    def versioned(res, version):
        res = copy.deepcopy(res)
        res["data_checks"].pop("version")
        if version != "none":
            res["data_checks"]["version"] = version
        return res

    with rules_as(fr, full):
        for version, res, want in (("none", sto, None), ("dc-1", sto, None), ("dc-2", sto, None),
                                   ("dc-3", sto, "without its hand list"), ("dc-4", sto, "without its hand list"),
                                   ("dc-99", sto, "unknown"), (None, sto, "unknown"),
                                   ("none", listed3, "with a hand list"),
                                   ([], sto, "unknown"), ({}, listed4, "unknown"),
                                   ("dc-1", listed3, "with a hand list"), ("dc-2", listed3, "with a hand list"),
                                   ("dc-3", listed3, None), ("dc-4", listed4, None),
                                   ("dc-99", listed4, "unknown")):
            probs = fr.problems(versioned(res, version))
            if (probs != []) if want is None else not any(want in p for p in probs):
                f.append(f"version {version}, hand list {'factor_hand' in res['data_checks']['rules']}: {probs}, "
                         f"want {want}")
        s, r, _ = flags[0][0]
        probs = fr.problems(dc3_file(sto, cfg=full, drop_hand=((s, r),)))
        if not any(f"{s} {r} not booked" in p for p in probs):
            f.append(f"a dc-4 row left unbooked on dc-4: {probs}")

    with tempfile.TemporaryDirectory() as tmp:
        paths = []
        for name, res in (("dc1", sto), ("dc3", listed3), ("dc4", joint4)):
            paths.append(os.path.join(tmp, f"{name}.json"))
            with open(paths[-1], "w") as fh:
                json.dump(res, fh)
        out, argv = io.StringIO(), sys.argv
        try:
            sys.argv = ["factor_review.py", *paths]
            with contextlib.redirect_stdout(out):
                fr.main()
        finally:
            sys.argv = argv
    parts = out.getvalue().split(tmp)[1:]
    for part, n in zip(parts, (len(fr.effects(sto)), 6, 6)):
        if f"joint swap of {n} unlisted band flags: excess " not in part or "0.15pp" not in part or \
                "review MTG-A.ST 2015-07-01" not in part:
            f.append(f"main prints {part}")
    if len(parts) != 3 or "-0.257pp" not in parts[2] or "PROBLEM joint swap" not in parts[2] or "PROBLEM" in parts[1]:
        f.append(f"main on three files: {out.getvalue()}")
    return f


def dc4_list_failures():
    """hand_list_failures on rows only dc-4 books: one on a flag Sweden's file holds passes; one with no evidence, one
    on a span with no basis and one that repeats a shared row's span are each named."""
    import factor_review as fr
    f = []
    res = json.load(open(results_file(ROOT, "asset-growth/STO")))
    span, event = next((s, e) for s, e, _ in fr.effects(res) if s[0] == "MTG-A.ST")
    good = du._hand_entries([real_row(span, event)])[0]
    shared = du.DATA_CHECKS_V4["factor_hand"]["entries"]
    for label, rows, want in (("a sound row", [good], None), ("no evidence", [dict(good, evidence="")], "malformed entry"),
                              ("no basis", [dict(good, symbol="NOFLAG.ST")], "basis"),
                              ("a repeated span", shared + shared[:1], "listed twice")):
        probs = hand_list_failures(entries=rows)
        if bool(probs) != bool(want) or (want and not any(want in p for p in probs)):
            f.append(f"dc-4's list with {label}: {probs}")
    return f


# ---------------------------------------------------------------- H: the fill list (dc-4)

# ACO-Y.TO's real rows around its 2005-07-01 holding (stock_eod, read 2026-12-28): a 2:1 split halves both series on
# 2005-08-26; the last traded bar before the 2006-07-01 exit is 2006-06-28
ACO_ROWS = ("050704 35 19.61 0|050705 36.35 20.37 2400|050706 36.6 20.51 400|050707 37.5 21.01 400|050708 37.38 20.94 200|"
            "050816 38 21.29 200|050817 38.5 21.57 1200|050818 38.5 21.57 0|050819 37.99 21.29 1000|050822 37.99 21.29 0|"
            "050823 39.74 22.27 2800|050824 39.74 22.27 0|050825 39.74 22.27 0|050826 19.79 11.09 5200|"
            "050829 20.75 11.63 1200|050830 20.66 11.58 400|050831 21.5 12.05 3000|050901 21.25 11.91 800|"
            "050906 21.52 12.06 400|060620 18.35 10.49 0|060622 17.75 10.15 600|060623 17.75 10.15 0|060626 17.75 10.15 0|"
            "060627 17.75 10.15 0|060628 18.35 10.49 600|060629 18.35 10.49 0|060630 18.35 10.49 0|060704 18.35 10.49 0")
ACO = ("ACO-Y.TO", date(2005, 7, 1), date(2006, 7, 1))
ACO_RAW, ACO_BOOKED = 10.49 / 20.37 - 1, round(2 * 10.49 / 20.37 - 1, 6)   # -0.485027 and 0.029946


def fill_cfg(rows, m=du):
    """dc-4 with `rows` as its fill list."""
    return {**m.DATA_CHECKS_V4, "fill_hand": m._hand_config(tuple(rows), m.FILL_HAND_RULE)}


def fill_row(symbol, d, x, raw, kind="rebuilt", booked=0.01, rng=None):
    return (symbol, d.isoformat(), x.isoformat(), kind, booked if kind == "rebuilt" and rng is None else None, rng,
            round(raw, 6), ("test",), "a test row for a fill reviewed by hand, long enough to pass")


def booked_fill(m, cfg, mode="on", record=True, symbol=ACO[0], packed=ACO_ROWS, d=ACO[1], x=ACO[2], entry=20.37,
                split=date(2005, 8, 25)):
    """(booked return, the fill's record, the ltp block, the DataChecks) of one line filled by LtpExits from its
    rows, booked by hand() and written by annotate_ltp."""
    rows = real_rows(symbol, packed)
    con = duckdb.connect()
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE, volume DOUBLE)")
    con.execute("CREATE TABLE splits(symbol VARCHAR, split_epoch BIGINT, numerator DOUBLE, denominator DOUBLE)")
    con.execute("INSERT INTO prices_cache VALUES (?, ?, ?, ?, ?)",
                next([symbol, ep(day), a, c, v] for _, day, a, c, v in rows if day > d and a == entry))
    if split:
        con.execute("INSERT INTO splits VALUES (?, ?, 2, 1)", [symbol, ep(split)])
    ltp = m.LtpExits(LtpClient(ltp_src(rows)), con, traded_only=True, cfg=cfg)
    got = ltp.fill([symbol], {symbol: entry}, {}, d, x, offset_days=1, min_entry_price=1.0)
    dc = m.DataChecks(mode, cfg)
    out = dc.hand([(symbol, got[symbol] / entry - 1, 1e9)], d, x, filled=got, record=record)
    dc._commit_hand(d, True)
    block = ltp.results_block("ltp", [], 1, 0.02)
    dc.annotate_ltp(con, ltp, block)
    return out[0][1], block["fills"][0], block, dc


FILL_KINDS = ("rebuilt", "real", "kept", "stale")


def fill_counts(block):
    return tuple(block.get(f"fill_hand_{k}") for k in FILL_KINDS)


def fill_unit_failures(m=du):
    """dc-4's fill list on real rows. ACO-Y.TO's 2005 fill, across a 2:1 split adjClose missed, books +2.9946% where
    its prices read -48.5%, on either book (record False too); its record keeps the vendor's prices, drift and split
    flag and carries the hand booking; nothing reaches the window-bar block. A fill never reads the window list, nor a
    window exit the fill list. A return 0.01 off in log is hand_stale and books as given, one 0.004 off books. A range
    books its midpoint; real and kept leave the return; another exit date matches nothing; -100% is stale, not a crash.
    A listed fill with no flag and one whose symbol holds a quote book too, an unlisted one carries no hand key. A
    close-basis fill (RAM.BK) is checked on the return it books, and keeps ltp_adj and its drift. Check L reads the
    fill's own price, not the hand return. The uncapped mode and dc-1 to dc-3 leave every fill alone."""
    f = []
    v4 = m.DATA_CHECKS_V4
    got, fill, block, dc = booked_fill(m, v4)
    want = {"check": "hand", "kind": "rebuilt", "booked": ACO_BOOKED, "return_adj": -0.485027,
            "listed_return_adj": -0.485027, "range": None}
    if got != ACO_BOOKED or fill.get("hand") != want or fill_counts(block) != (1, 0, 0, 0):
        f.append(f"ACO-Y.TO books {got}, hand {fill.get('hand')}, counts {fill_counts(block)}")
    if (fill["ltp"], fill["entry_price"], fill["last_bar"]) != (10.49, 20.37, "2006-06-28") or \
            fill["factor_check"]["reasons"] != ["split"]:
        f.append(f"ACO-Y.TO's record lost the vendor's figures: {fill}")
    if dc.events or any(v for k, v in dc.block()["counts"].items() if k.startswith("hand_")) or \
            any("fill" in k for k in dc.block()["counts"]):
        f.append(f"a fill's booking reached the window-bar block: {dc.events} {dc.block()['counts']}")
    got, fill, block, dc = booked_fill(m, v4, record=False)
    if got != ACO_BOOKED or fill.get("hand") != want or fill_counts(block) != (1, 0, 0, 0):
        f.append(f"the second book: {got}, hand {fill.get('hand')}, counts {fill_counts(block)}")

    aco = lambda **kw: fill_row(*ACO, ACO_RAW, **kw)
    window_only = {**fill_cfg((), m), "factor_hand": m._hand_config((aco(),))}
    got, fill, block, _ = booked_fill(m, window_only)
    if got != 10.49 / 20.37 - 1 or "hand" in fill or fill_counts(block) != (0, 0, 0, 0):
        f.append(f"a fill read the window list: {got} {fill.get('hand')}")
    s, d, x = ACO

    def direct(rows, ret=ACO_RAW, exit_=x, filled=(s,), tol=None):
        cfg = fill_cfg(rows, m)
        if tol is not None:
            cfg["fill_hand"]["log_tolerance"] = tol
        dc = m.DataChecks("on", cfg)
        return dc.hand([(s, ret, 1e9)], d, exit_, filled=filled)[0][1], dc

    got, dc = direct((aco(),), filled=())
    dc._commit_hand(d, True)
    if got != ACO_RAW or dc.events:
        f.append(f"a window exit read the fill list: {got} {dc.events}")
    for label, rows, kw, want_ret in (
            ("0.004 off in log", (aco(),), {"ret": (1 + ACO_RAW) * math.exp(0.004) - 1}, 0.01),
            ("a tighter fill tolerance", (aco(),), {"ret": (1 + ACO_RAW) * math.exp(0.004) - 1, "tol": 0.002}, None),
            ("0.01 off in log", (aco(),), {"ret": (1 + ACO_RAW) * math.exp(0.01) - 1}, None),
            ("-100%", (aco(),), {"ret": -1.0}, None), ("another exit date", (aco(),), {"exit_": date(2006, 10, 1)}, None),
            ("a range", (aco(rng=(0.01, 0.05)),), {}, 0.03), ("a real entry", (aco(kind="real"),), {}, None),
            ("a kept entry", (aco(kind="kept"),), {}, None)):
        got, _ = direct(rows, **kw)
        if got != (kw.get("ret", ACO_RAW) if want_ret is None else want_ret):
            f.append(f"{label}: books {got}")
    for label, rows, counts, check_ in (("stale", (fill_row(*ACO, ACO_RAW * 0.9),), (0, 0, 0, 1), "hand_stale"),
                                        ("real", (aco(kind="real"),), (0, 1, 0, 0), "hand"),
                                        ("kept", (aco(kind="kept"),), (0, 0, 1, 0), "hand")):
        got, fill, block, _ = booked_fill(m, fill_cfg(rows, m))
        hand = fill.get("hand") or {}
        if got != 10.49 / 20.37 - 1 or fill_counts(block) != counts or \
                (hand.get("check"), hand.get("booked")) != (check_, -0.485027):
            f.append(f"a {label} fill books {got}, hand {hand}, counts {fill_counts(block)}")
    got, fill, _, _ = booked_fill(m, fill_cfg((aco(),), m), split=None)
    if got != 0.01 or fill["factor_check"]["flagged"]:
        f.append(f"a listed fill with no flag books {got}, {fill['factor_check']}")
    got, fill, _, _ = booked_fill(m, fill_cfg((fill_row("O'Y.TO", d, x, ACO_RAW),), m), symbol="O'Y.TO")
    if got != 0.01 or "hand" not in fill:
        f.append(f"a quoted symbol books {got}")
    got, fill, block, _ = booked_fill(m, v4, symbol="UNLISTED.TO")
    if got != 10.49 / 20.37 - 1 or "hand" in fill or fill_counts(block) != (0, 0, 0, 0):
        f.append(f"an unlisted fill books {got}, {fill.get('hand')}")
    got, _, block, _ = booked_fill(m, fill_cfg((aco(booked=1.5),), m))
    if got != 1.5 or block["large_moves"]:
        f.append(f"check L read the hand return: books {got}, large moves {block['large_moves']}")
    ram = {"symbol": "RAM.BK", "packed": RAM_ROWS, "d": date(2018, 1, 1), "x": date(2018, 4, 1), "entry": 5.51,
           "split": None}
    raw = 28.5 / 29.5 - 1
    got, fill, _, _ = booked_fill(m, fill_cfg((fill_row("RAM.BK", ram["d"], ram["x"], raw),), m), **ram)
    if got != 0.01 or fill.get("basis") != "close" or fill.get("ltp_adj") != 24.35 or \
            fill["factor_check"]["reasons"] != ["band"] or fill["hand"]["return_adj"] != du._sig(raw):
        f.append(f"a close-basis fill books {got}: {fill}")
    for label, cfg, mode in (("the uncapped mode", v4, "uncapped"), ("dc-1", m.DATA_CHECKS_V1, "on"),
                             ("dc-2", m.DATA_CHECKS_V2, "on"),
                             ("dc-3", {**m.DATA_CHECKS_V3, "factor_hand": m._hand_config((aco(),))}, "on")):
        got, fill, block, _ = booked_fill(m, cfg, mode=mode)
        if got != 10.49 / 20.37 - 1 or "hand" in fill or fill_counts(block) != (None,) * 4:
            f.append(f"{label} books {got}, hand {fill.get('hand')}, counts {fill_counts(block)}")
    return f


def fill_list_failures(m=du):
    """dc-4's fill list: ACO-Y.TO's entry books twice its fill's return factor, checked against the fill's own return;
    every entry is well formed, carries evidence and names a span no other fill entry holds."""
    f = []
    entries = m.DATA_CHECKS_V4["fill_hand"]["entries"]
    aco = [e for e in entries if e["symbol"] == ACO[0]]
    want = (ACO[1].isoformat(), ACO[2].isoformat(), "rebuilt", ACO_BOOKED, round(ACO_RAW, 6), ["dividend-growth/TSX"])
    if [(e["rebalance_date"], e["exit_date"], e["kind"], e["booked"], e["return_adj"], e["found_in"]) for e in aco] != [want]:
        f.append(f"ACO-Y.TO's entry {aco}, want {want}")
    spans = [(e["symbol"], e["rebalance_date"], e["exit_date"]) for e in entries]
    if len(set(spans)) != len(spans):
        f.append("a span is listed twice")
    for e in entries:
        if e["kind"] not in ("rebuilt", "real", "kept") or len(e["evidence"]) <= 40 or not e["found_in"] or \
                (e["booked"] is not None) != (e["kind"] == "rebuilt") or not e["return_adj"] > -1:
            f.append(f"malformed fill entry {e['symbol']} {e['rebalance_date']}")
    return f


GONE = ("GONE.ST", date(2012, 7, 1), date(2013, 7, 1))


def fill_file(cfg, kind="rebuilt", booked=0.01, check_="hand", method="ltp", prices=(100.0, 50.0), held=None):
    """flags_file()'s leg on cfg with one LTP fill, GONE.ST's -50% of 2012 (or from prices), booked by hand (kind None:
    not booked). held: the return holdings_full gives it."""
    res = flags_file((), cfg["factor_hand"])
    res["data_checks"]["rules"]["fill_hand"] = copy.deepcopy(cfg["fill_hand"])
    if method == "drop":
        return res
    entry, last = prices
    ret = (last - entry) / entry
    hand = {"check": check_, "kind": kind, "booked": booked, "return_adj": du._sig(ret),
            "listed_return_adj": round(ret, 6), "range": None}
    res.update(exit_method=method, ltp={"fills": [{
        "symbol": GONE[0], "entry_date": GONE[1].isoformat(), "exit_date": GONE[2].isoformat(), "entry_price": entry,
        "ltp": last, **({"hand": hand} if kind else {})}]})
    if held is not None:
        row = next(r for r in res["period_data"] if r["rebalance_date"] == GONE[1].isoformat())
        row["holdings_full"] = [{"symbol": GONE[0], "return": held}]
    return res


def fill_review_failures(fr=None):
    """factor_review.problems on a dc-4 file's fills: one booked as listed passes, on an ltp or a both file, and so does
    a drop file, which has none. Refused: a dc-4 file with no fill list and a dc-1 or dc-3 file with one; recorded terms
    that aren't the code's; a hand_stale fill; a listed fill left unbooked, booked at another value or kind, checked
    against another reviewed return, booked otherwise in holdings_full, or off the file's own list; a booking whose span
    left the code's list or moved its exit date; a fill booked by hand on a version with no fill list; and a listed
    fill's span that a file holds or flags on a window exit, unless the file books it from the window list."""
    import factor_review
    fr = fr or factor_review
    f = []
    listed = fill_cfg((fill_row(*GONE, -0.5),))
    empty, real = fill_cfg(()), fill_cfg((fill_row(*GONE, -0.5, kind="real"),))
    kept = fill_cfg((fill_row(*GONE, -0.5, kind="kept"),))
    moved = fill_cfg((fill_row(GONE[0], GONE[1], date(2013, 10, 1), -0.5),))
    good = fill_file(listed)

    def edited(change, res=good):
        res = copy.deepcopy(res)
        change(res["data_checks"])
        return res

    def as_version(v, keep_hand, keep_fills=True):
        def change(dcb):
            dcb["version"] = v
            if not keep_fills:
                dcb["rules"].pop("fill_hand")
            if not keep_hand:
                dcb["rules"].pop("factor_hand")
            else:
                dcb["rules"]["factor_hand"] = {**du.DATA_CHECKS_V3["factor_hand"], "entries": []}
        return edited(change)

    unlisted_there = edited(lambda dcb: dcb["rules"]["fill_hand"].update(entries=[]))
    on_bar = {m: fill_file(listed, method=m) for m in ("drop", "ltp")}   # GONE.ST held to a window bar, not filled
    on_bar["ltp"]["ltp"]["fills"] = []
    for res in on_bar.values():
        res["period_data"][2]["holdings_full"] = [{"symbol": GONE[0], "return": -0.5}]
    named = fill_file(listed, method="drop")   # a file with no holdings_full
    filled = fill_file(listed)
    for res in (named, filled):
        res["period_data"][2]["holdings"] = ",".join([GONE[0], *NAMES[1:]])
    flagged = fill_file(listed, method="drop")
    flagged["data_checks"]["events"] = [{"rebalance_date": GONE[1].isoformat(), "symbol": GONE[0], "side": None,
                                         "check": "factor_flag", "reasons": ["split"], "r_adj": -0.5, "r_close": -0.5}]
    both_lists = {**listed, "factor_hand": du._hand_config((fill_row(*GONE, -0.5),), du.FACTOR_HAND_RULE_V4,
                                                           joint_max_pp=0.15)}
    on_window_list = copy.deepcopy(named)
    on_window_list["data_checks"]["events"] = [{"rebalance_date": GONE[1].isoformat(), "symbol": GONE[0], "side": None,
                                                "check": "hand", "kind": "rebuilt", "booked": 0.01, "return_adj": -0.5,
                                                "listed_return_adj": -0.5, "range": None}]
    lost = fill_file(listed, method="drop")   # as a drop run writes a listed fill: not held, its exit bar lost
    lost["data_checks"]["events"] = [{"rebalance_date": GONE[1].isoformat(), "symbol": GONE[0], "side": "exit",
                                      "check": "exit_lost"}]
    prices = (10.24, 11.44)   # (last - entry) / entry and last / entry - 1 round apart at six digits
    gain = (prices[1] - prices[0]) / prices[0]
    edge = fill_cfg((fill_row(*GONE, gain, kind="real"),))
    for label, cfg, res, want in (
            ("booked as listed", listed, good, None), ("a both file", listed, fill_file(listed, method="both"), None),
            ("a drop file", listed, fill_file(listed, method="drop"), None),
            ("a real entry", real, fill_file(real, kind="real", booked=-0.5), None),
            ("a kept entry", kept, fill_file(kept, kind="kept", booked=-0.5), None),
            ("an unlisted fill", empty, fill_file(empty, kind=None), None),
            ("held as booked", listed, fill_file(listed, held=0.01), None),
            ("held at the fill's own return", listed, fill_file(listed, held=-0.5),
             "fill GONE.ST 2012-07-01 not booked as listed"),
            ("a real entry at a rounding edge", edge, fill_file(edge, kind="real", booked=du._sig(gain), prices=prices,
                                                               held=round(gain, 6)), None),
            ("another reviewed return", fill_cfg((fill_row(*GONE, -0.65),)), good,
             "fill GONE.ST 2012-07-01 not booked as listed"),
            ("held to a window bar", listed, on_bar["drop"], "fill list entry GONE.ST 2012-07-01 left on a window bar"),
            ("held to a window bar, ltp", listed, on_bar["ltp"], "fill list entry GONE.ST 2012-07-01 left on a window bar"),
            ("named in holdings alone", listed, named, "fill list entry GONE.ST 2012-07-01 left on a window bar"),
            ("a fill named in holdings", listed, filled, None),
            ("flagged on a window bar", listed, flagged, "fill list entry GONE.ST 2012-07-01 left on a window bar"),
            ("booked from the window list", both_lists, on_window_list, None),
            ("written before its window entry", both_lists, named, "fill list entry GONE.ST 2012-07-01 left on a window bar"),
            ("a drop file that lost the exit", listed, lost, None),
            ("held to another exit date", moved, named, None),
            ("a dc-3 file with a booked fill", listed, as_version("dc-3", True, False), "with a fill booked by hand"),
            ("a dc-1 file with a booked fill", listed, as_version("dc-1", False, False), "with a fill booked by hand"),
            ("no fill list", listed, edited(lambda dcb: dcb["rules"].pop("fill_hand")), "without its fill list"),
            ("a dc-3 file with one", listed, as_version("dc-3", True), "with a fill list"),
            ("a dc-1 file with one", listed, as_version("dc-1", False), "with a fill list"),
            ("other terms", listed, edited(lambda dcb: dcb["rules"]["fill_hand"].update(log_tolerance=0.1)),
             "recorded fill-list terms"),
            ("a stale fill", listed, fill_file(listed, booked=-0.5, check_="hand_stale"), "hand_stale fill GONE.ST 2012-07-01"),
            ("left unbooked", listed, fill_file(listed, kind=None), "fill GONE.ST 2012-07-01 not booked as listed"),
            ("unbooked on both", listed, fill_file(listed, kind=None, method="both"),
             "fill GONE.ST 2012-07-01 not booked as listed"),
            ("another value", listed, fill_file(listed, booked=0.02), "fill GONE.ST 2012-07-01 not booked as listed"),
            ("another kind", listed, fill_file(listed, kind="kept"), "fill GONE.ST 2012-07-01 not booked as listed"),
            ("a real entry booked elsewhere", real, fill_file(real, kind="real", booked=0.01),
             "fill GONE.ST 2012-07-01 not booked as listed"),
            ("a kept entry booked elsewhere", kept, fill_file(kept, kind="kept", booked=0.01),
             "fill GONE.ST 2012-07-01 not booked as listed"),
            ("off the file's list", listed, unlisted_there, "fill GONE.ST 2012-07-01 isn't on the file's own fill list"),
            ("off the code's list", empty, good, "fill GONE.ST 2012-07-01 has no entry on the fill list any more"),
            ("its exit date moved", moved, good, "fill GONE.ST 2012-07-01 has no entry on the fill list any more")):
        with rules_as(fr, cfg):
            probs = fr.problems(res)
        if (probs != []) if want is None else not any(want in p for p in probs):
            f.append(f"{label}: {probs}, want {want}")
    return f


FLAGLESS = (("JNB", "SNT.JO", "2007-04-01"), ("LSE", "REL.L", "2008-01-01"), ("SAO", "JBSS3.SA", "2025-04-01"))


def before_entry(res, symbol, reb):
    """A committed file as its leg stood before the window entry on (symbol, reb): no hand event, the holding and its
    period back on the adjClose return, the CAGR and excess restated. Later trades' costs stay as booked."""
    import factor_review as fr
    res = copy.deepcopy(res)
    dcb = res["data_checks"]
    hand, = [e for e in dcb["events"] if e["check"] == "hand" and (e["symbol"], e["rebalance_date"]) == (symbol, reb)]
    dcb["events"].remove(hand)
    row, = [r for r in res["period_data"] if r["rebalance_date"] == reb]
    row["portfolio_return"] += (hand["return_adj"] - hand["booked"]) / row["stocks_held"]
    for h in row["holdings_full"]:
        if h["symbol"] == symbol:
            h["return"] = h.pop("return_adj", h["return"])
    rows = fr._rows(res)
    c, x = fr._cagr_excess(res, rows, [r["portfolio_return"] for r in rows])
    res["portfolio"]["cagr"], res["comparison"]["excess_cagr"] = round(c, 2), round(x, 2)
    return res


def held_entry_failures(fr=None):
    """factor_review.problems on a window entry whose span has no factor flag. The three committed files that book one
    pass, and each is refused as it stood before its entry. On a typed leg, GONE.ST held through 2012 with no event is
    refused, named in holdings or in holdings_full alone, and so is one booked as another kind or value; booked as
    listed, held to another exit date, held in another period or sold as an LTP fill, it passes. A fill hides no window
    event. A file with a row that lists fewer names than it held is refused on dc-3 and dc-4, whatever it booked; a full
    list and a cash row pass, and so does a dc-1 file, which has no hand list."""
    import factor_review
    fr = fr or factor_review
    f = []
    for leg_, symbol, reb in FLAGLESS:
        res = json.load(open(results_file(ROOT, f"52-week-high/{leg_}")))
        old = before_entry(res, symbol, reb)
        flags = [e for e in old["data_checks"]["events"] if (e["symbol"], e["rebalance_date"]) == (symbol, reb)]
        want = [f"hand list entry {symbol} {reb} not booked as listed: rerun the leg"]
        if fr.problems(res) or fr.problems(old) != want or flags:
            f.append(f"{leg_}: as committed {fr.problems(res)}, before {symbol}'s entry {fr.problems(old)}, {flags}")

    row_ = lambda symbol=GONE[0], d=GONE[1], x=GONE[2], **kw: fill_row(symbol, d, x, -0.5, **kw)
    window = lambda *rows: du._hand_config(rows, du.FACTOR_HAND_RULE_V4, joint_max_pp=0.15)
    lists = lambda rows=(), fills=(): {**fill_cfg(fills), "factor_hand": window(*rows)}
    reb = GONE[1].isoformat()

    def typed(cfg, holdings=None, full=None, own=(), hand=None, fill=False, held=10):
        """fill_file()'s leg on cfg, its 2012 row holding `held` names: holdings and full name them (default NAMES and
        no holdings_full), own is the file's own window list, hand a hand event for GONE.ST."""
        res = fill_file(cfg, kind=None, method="ltp" if fill else "drop")
        res["data_checks"]["rules"]["factor_hand"] = window(*own)
        r = res["period_data"][2]
        r["holdings"], r["stocks_held"] = ",".join(NAMES) if holdings is None else holdings, held
        if full is not None:
            r["holdings_full"] = [{"symbol": s, "return": 0.1} for s in full]
        if hand is not None:
            res["data_checks"]["events"] = [{"rebalance_date": reb, "symbol": GONE[0], "side": None, "check": "hand",
                                             "kind": "rebuilt", "booked": 0.01, "return_adj": -0.5,
                                             "listed_return_adj": -0.5, "range": None, **hand}]
        return res

    listed, both = lists((row_(),)), lists((row_(),), (row_(),))
    with_gone, cut = [GONE[0], *NAMES[1:]], ",".join(NAMES[:3])
    unbooked = f"hand list entry {GONE[0]} {reb} not booked as listed: rerun the leg"
    on_bar = f"fill list entry {GONE[0]} {reb} left on a window bar: put it on the window list and rerun the leg"
    short = lambda n=3, rows=1: (f"rows that list fewer names than they held: {rows}, the first {reb} ({n} of 10): "
                                 "rerun the leg with --full-holdings")
    v3 = {**du.DATA_CHECKS_V3, "factor_hand": du._hand_config((row_(),))}

    def on_dc3(res):
        res["data_checks"].update(version="dc-3", rules={"factor_hand": copy.deepcopy(v3["factor_hand"])})
        return res

    for label, cfg, res, want in (
            ("not held", listed, typed(listed), []),
            ("named in holdings", listed, typed(listed, ",".join(with_gone)), [unbooked]),
            ("named in holdings, on the file's own list", listed, typed(listed, ",".join(with_gone), own=(row_(),)),
             [unbooked]),
            ("named in holdings_full alone", listed, typed(listed, cut, with_gone), [unbooked]),
            ("booked as listed", listed, typed(listed, ",".join(with_gone), hand={}), []),
            ("booked at another value", listed, typed(listed, ",".join(with_gone), hand={"booked": 0.02}), [unbooked]),
            ("booked as another kind", listed, typed(listed, ",".join(with_gone), hand={"kind": "kept"}), [unbooked]),
            ("held to another exit date", lists((row_(x=date(2013, 10, 1)),)),
             typed(lists((row_(x=date(2013, 10, 1)),)), ",".join(with_gone)), []),
            ("held in another period", lists((row_(d=date(2013, 7, 1), x=date(2014, 7, 1)),)),
             typed(lists((row_(d=date(2013, 7, 1), x=date(2014, 7, 1)),)), ",".join(with_gone)), []),
            ("sold as a fill", listed, typed(listed, ",".join(with_gone), fill=True), []),
            ("sold as a fill, with a window event at another value", listed,
             typed(listed, ",".join(with_gone), fill=True, hand={"booked": 0.02}), [unbooked]),
            ("a cut row", listed, typed(listed, cut), [short()]),
            ("a cut row on dc-3", v3, on_dc3(typed(listed, cut)), [short()]),
            ("a full row on dc-3", v3, on_dc3(typed(listed)), []),
            ("held unbooked on dc-3", v3, on_dc3(typed(listed, ",".join(with_gone))), [unbooked]),
            ("a cut row that names it", listed, typed(listed, ",".join(with_gone[:3])), [unbooked, short()]),
            ("a cut row, booked as listed", listed, typed(listed, cut, hand={}), [short()]),
            ("a cut row, nothing listed", lists(), typed(lists(), cut), [short()]),
            ("a cut row, a full list without it", listed, typed(listed, cut, NAMES), []),
            ("a cut row, a short full list", listed, typed(listed, cut, NAMES[:4]), [short(4)]),
            ("no holdings text", listed, typed(listed, ""), [short(0)]),
            ("a blank name", listed, typed(listed, ",".join(NAMES[:9]) + ","), [short(9)]),
            ("a cash row", listed, typed(listed, "CASH (2 buyable at entry of 4 screened)", held=0), []),
            ("named in holdings, on both lists", both, typed(both, ",".join(with_gone)), [on_bar, unbooked])):
        with rules_as(fr, cfg):
            probs = fr.problems(res)
        if probs != want:
            f.append(f"{label}: {probs}, want {want}")
    null, two = typed(listed), typed(listed, cut)
    null["period_data"][2].update(holdings=None, holdings_full=None)
    two["period_data"][5]["holdings"] = cut
    with rules_as(fr, listed):
        for label, res, want in (("null holdings", null, short(0)), ("two cut rows", two, short(rows=2))):
            if fr.problems(res) != [want]:
                f.append(f"{label}: {fr.problems(res)}")
    old = json.load(open(results_file(ROOT, "cyclical-timing/JPX")))
    if not any(map(factor_review.is_cut, old["period_data"])) or fr.problems(old):
        f.append(f"cyclical-timing's dc-1 file: {fr.problems(old)}")
    return f


# A guard block a topic's code gains: the lines it counts were in no book before.
NEW_GUARDS = ("prior_year_guard",)


def without_new_guards(base, head):
    """Both files re-dumped without a NEW_GUARDS block the base's code didn't write yet. Otherwise both as given."""
    b, h = json.loads(base), json.loads(head)
    new = [g for g in NEW_GUARDS if g in h and g not in b]
    if not new:
        return base, head
    for g in new:
        del h[g]
    return json.dumps(b, indent=2).encode(), json.dumps(h, indent=2).encode()


def without_moved_checks(base, head):
    """Both files re-dumped without what a move onto another data checks version rewrites, when the two versions
    differ: the version, its hand lists (rules.factor_hand and rules.fill_hand) and the ltp block's fill_hand counts.
    Every other key, each other rule included, must still match. Otherwise both as given."""
    b, h = json.loads(base), json.loads(head)
    if b.get("data_checks", {}).get("version") == h.get("data_checks", {}).get("version"):
        return base, head
    for d in (b, h):
        dcb = d.get("data_checks", {})
        dcb.pop("version", None)
        for k in ("factor_hand", "fill_hand"):
            dcb.get("rules", {}).pop(k, None)
        for k in [k for k in d.get("ltp", {}) if k.startswith("fill_hand_")]:
            d["ltp"].pop(k)
    return json.dumps(b, indent=2).encode(), json.dumps(h, indent=2).encode()


def fill_topic_failures(topic, src, tmp, mod_src=None):
    """A topic on dc-4 with one of its synthetic leg's LTP fills listed (rebuilt 0.5 higher), in drop, ltp, both and
    ltp with full holdings: the ltp book moves by 0.5 over the names held and later rows only by what the drifted book
    trades; both's LTP series is the ltp run's, row by row; drop doesn't move; the data_checks block is one across the
    three and stage-a passes; the fill's record carries the booking under ltp and both; holdings_full shows it with
    return_adj beside it, every costed row reproduces and factor_review finds nothing. mod_src: a mutant of the shared
    run."""
    import cost_conventions
    import factor_review as fr
    f = []
    before = {m: run_topic(topic, src, m, "on", tmp, full_holdings=m == "ltp", tag=".fill0")[0] for m in ("ltp", "drop")}
    row, h = next((r, x) for r in before["ltp"]["period_data"] if r["stocks_held"] for x in r["holdings_full"]
                  if x["exit"] == "last_traded")
    raw, booked = h["return"], round(h["return"] + 0.5, 6)
    cfg = fill_cfg((fill_row(h["symbol"], date.fromisoformat(row["rebalance_date"]), date.fromisoformat(row["exit_date"]),
                             raw, booked=booked),))
    runs = {}
    for m, full in (("drop", False), ("ltp", False), ("both", False), ("ltp", True)):
        mod = load_topic(topic)
        if mod_src is not None:
            mod.window_backtest = topic_from_text(mod_src, tmp, f"fill_mutant_{topic.replace('-', '_')}")
        mod.DATA_CHECKS = cfg
        runs[(m, full)], _ = run_topic(topic, src, m, "on", tmp, full_holdings=full, tag=f".fill.{m}{full}", mod=mod)
    drop, ltp, both, full = (runs[k] for k in (("drop", False), ("ltp", False), ("both", False), ("ltp", True)))
    at = lambda res: next(x for x in res["period_data"] if x["rebalance_date"] == row["rebalance_date"])
    want = round(row["portfolio_return"] + (booked - raw) / row["stocks_held"], 6)
    for label, res in (("ltp", ltp), ("ltp with full holdings", full)):
        if abs(at(res)["portfolio_return"] - want) > 2e-6:
            f.append(f"{topic} {label}: books {at(res)['portfolio_return']}, want {want}")
    if drop["period_data"] != before["drop"]["period_data"]:
        f.append(f"{topic} drop moved: {first_diff(drop['period_data'], before['drop']['period_data'])}")
    off = [(b["rebalance_date"], b["portfolio_return_ltp"], x["portfolio_return"])
           for b, x in zip(both["period_data"], ltp["period_data"])
           if "portfolio_return_ltp" in b and abs(b["portfolio_return_ltp"] - x["portfolio_return"]) > 2e-6]
    if off or "portfolio_return_ltp" not in at(both):
        f.append(f"{topic} both: LTP series off the ltp run's (date, both, ltp): {off[:3]}")
    if not drop["data_checks"] == both["data_checks"] == ltp["data_checks"]:
        f.append(f"{topic}: data_checks differs across exit methods under a fill list")
    if any(e["check"].startswith("hand") for e in ltp["data_checks"]["events"]):
        f.append(f"{topic}: a fill's booking is a data_checks event")
    g = {"topic": topic, "pairs": [{"published_cagr_path": "portfolio.cagr", "ltp_block_path": "ltp"}]}
    f += [f"{topic} fill list stage-a: {p}" for p in check_stage_a(g, both, drop, ltp, with_ltp=True)[1]]
    for label, res in (("ltp", ltp), ("both", both)):
        hands = [(x["symbol"], x["entry_date"], x["hand"]["booked"]) for x in res["ltp"]["fills"] if "hand" in x]
        if hands != [(h["symbol"], row["rebalance_date"], du._sig(booked))] or fill_counts(res["ltp"]) != (1, 0, 0, 0):
            f.append(f"{topic} {label}: fills booked {hands}, counts {fill_counts(res['ltp'])}")
    item = next(x for x in at(full)["holdings_full"] if x["symbol"] == h["symbol"])
    if (item["exit"], item["return"], item.get("return_adj"), item["exit_price"]) != ("last_traded", booked, raw, h["exit_price"]):
        f.append(f"{topic}: holdings_full item {item}")
    bad = cost_conventions.check(full)["bad"]
    if bad:
        f.append(f"{topic}: rows that don't reproduce from their items (date, stored, recomputed): {bad[:3]}")
    with rules_as(fr, cfg):
        for (m, is_full), res in runs.items():
            if fr.problems(res):
                f.append(f"{topic} {m}{' full' if is_full else ''}: factor_review {fr.problems(res)}")
    return f


def hand_topic_failures(topic, src, tmp, mod_src=None):
    """A topic on a test dc-3 (dc-1 plus a hand list rebuilding one held name of the synthetic leg), in drop,
    ltp, both and ltp with full holdings: that period's portfolio_return (and portfolio_return_ltp under both)
    moves by (booked minus raw) over the names held, costs unchanged; one hand event; the data_checks block is
    the same across exit methods and stage-a passes; holdings_full shows the booked return with return_adj
    beside it; factor_review finds nothing, but refuses cyclical-timing's files without full holdings, whose rows name
    ten. A topic that charges trades (COST_RATE_TOPICS) drifts its book on the booked return, so the row after
    the hand row pays for it: every row of the full-holdings file reproduces from its items
    (scripts/cost_conventions.py), and every row of both's portfolio_return_ltp is the ltp run's portfolio_return.
    mod_src: the shared run source to substitute (a mutant)."""
    import cost_conventions
    import factor_review as fr

    def load():
        if mod_src is None:
            return load_topic(topic)
        mod = load_topic(topic)
        mod.window_backtest = topic_from_text(mod_src, tmp, f"hand_mutant_{topic.replace('-', '_')}")
        return mod

    f = []
    base, _ = run_topic(topic, src, "ltp", "on", tmp, full_holdings=True, tag=".hand0")
    row, h = next((r, x) for r in base["period_data"] if r["stocks_held"] for x in r["holdings_full"]
                  if x["exit"] == "window")
    raw = h["return"]
    rows = ((h["symbol"], row["rebalance_date"], row["exit_date"], "rebuilt", round(raw + 0.5, 6), None, raw, ("test",),
             "a synthetic holding rebuilt 0.5 higher, for the end-to-end test"),)
    cfg = {**du.DATA_CHECKS_V1, "version": "dc-3", "factor_hand": du._hand_config(rows)}
    runs = {}
    for m, full in (("drop", False), ("ltp", False), ("both", False), ("ltp", True)):
        mod = load()
        mod.DATA_CHECKS = cfg
        runs[(m, full)], _ = run_topic(topic, src, m, "on", tmp, full_holdings=full, tag=f".hand.{m}{full}", mod=mod)
    want = round(row["portfolio_return"] + (round(raw + 0.5, 6) - raw) / row["stocks_held"], 6)
    for (m, full), res in runs.items():
        r = next(x for x in res["period_data"] if x["rebalance_date"] == row["rebalance_date"])
        if abs(r["portfolio_return"] - want) > 2e-6:
            f.append(f"{topic} {m}: {row['rebalance_date']} books {r['portfolio_return']}, want {want}")
        hand = [e for e in res["data_checks"]["events"] if e["check"] == "hand"]
        if [(e["symbol"], e["rebalance_date"], e["booked"]) for e in hand] != \
                [(h["symbol"], row["rebalance_date"], du._sig(round(raw + 0.5, 6)))]:
            f.append(f"{topic} {m}: hand events {hand}")
        with rules_as(fr, cfg):
            probs = fr.problems(res)
        cut = topic == "cyclical-timing" and not full   # its holdings text names ten
        if len(probs) != cut or cut and "rerun the leg with --full-holdings" not in probs[0]:
            f.append(f"{topic} {m}{' full' if full else ''}: factor_review {probs}")
    both = runs[("both", False)]
    rb = next(x for x in both["period_data"] if x["rebalance_date"] == row["rebalance_date"])
    rl = next(x for x in runs[("ltp", False)]["period_data"] if x["rebalance_date"] == row["rebalance_date"])
    if abs(rb.get("portfolio_return_ltp", 0) - rl["portfolio_return"]) > 2e-6:
        f.append(f"{topic} both: portfolio_return_ltp {rb.get('portfolio_return_ltp')} against ltp's {rl['portfolio_return']}")
    if not (runs[("drop", False)]["data_checks"] == both["data_checks"] == runs[("ltp", False)]["data_checks"]):
        f.append(f"{topic}: data_checks differs across exit methods under dc-3")
    g = {"topic": topic, "pairs": [{"published_cagr_path": "portfolio.cagr", "ltp_block_path": "ltp"}]}
    _, probs = check_stage_a(g, both, runs[("drop", False)], runs[("ltp", False)], with_ltp=True)
    f += [f"{topic} dc-3 stage-a: {p}" for p in probs]
    item = next(x for x in next(r for r in runs[("ltp", True)]["period_data"]
                                if r["rebalance_date"] == row["rebalance_date"])["holdings_full"]
                if x["symbol"] == h["symbol"])
    if (item.get("return"), item.get("return_adj")) != (round(raw + 0.5, 6), raw):
        f.append(f"{topic}: holdings_full item {item}")
    if topic in COST_RATE_TOPICS:
        bad = cost_conventions.check(runs[("ltp", True)])["bad"]
        if bad:
            f.append(f"{topic}: rows that don't reproduce from their items (date, stored, recomputed): {bad[:3]}")
        # the script reads the main book only, so both's LTP series is held to the ltp run row by row (a cash
        # row has no portfolio_return_ltp)
        off = [(b["rebalance_date"], b["portfolio_return_ltp"], l["portfolio_return"])
               for b, l in zip(both["period_data"], runs[("ltp", False)]["period_data"])
               if "portfolio_return_ltp" in b and abs(b["portfolio_return_ltp"] - l["portfolio_return"]) > 2e-6]
        if off:
            f.append(f"{topic} both: portfolio_return_ltp off the ltp run's rows (date, both, ltp): {off[:3]}")
    return f


def without_exit_date(table):
    return (f"{table}.get(key)", f"next((v for k, v in {table}.items() if k[:2] == key[:2]), None)")


NEAR = 'abs(math.log1p(ret) - math.log1p(e["return_adj"])) <= tol'
HAND_DU_MUTANTS = {
    "the tolerance test removed": (NEAR, "True"),
    "the exit date dropped from the key": without_exit_date("self._hand"),
    "a range's low end booked": ("booked = round((rng[0] + rng[1]) / 2, 6)", "booked = rng[0]"),
    "real treated as rebuilt": ('booked = e["booked"] if near and e["kind"] == "rebuilt" else ret',
                                'booked = e["booked"] if near and e["kind"] != "kept" else ret'),
    "kept treated as rebuilt": ('booked = e["booked"] if near and e["kind"] == "rebuilt" else ret',
                                'booked = e["booked"] if near and e["kind"] != "real" else ret'),
    "the stale count dropped": ('e["kind"] if e["check"] == "hand" else "stale"', 'e["kind"] if e["check"] == "hand" else None'),
    "record=False ignored": ("        if record:\n            self._hand_pending", "        if True:\n            self._hand_pending"),
    "filled names matched": ("is_fill = s in filled", "is_fill = False"),
    "the uncapped mode matched": ("if self._hand is None or not self.on:", "if self._hand is None:"),
    "a cash period's events kept": ("for key, fields, ret in pend if held else []:", "for key, fields, ret in pend:"),
}
FILL_DU_MUTANTS = {
    "the fill lookup dropped": ("self._fill_hand.get(key)", "None"),
    "a fill reads the window list": ("self._fill_hand.get(key)",
                                     '(self._hand.get(key) if "fill_hand" in self.cfg else None)'),
    "a window exit reads the fill list": ("self._hand.get(key)", "self._fill_hand.get(key)"),
    "the second book's fill record skipped": ("if is_fill:", "if is_fill and record:"),
    "a fill sent to the events": ("else:\n                pend.append", "if True:\n                pend.append"),
    "the fill key drops the exit date": without_exit_date("self._fill_hand"),
    "a fill skips the tolerance test": (NEAR, f"(is_fill or {NEAR})"),
    "a fill uses the window tolerance": ('"fill_hand" if is_fill else "factor_hand"', '"factor_hand"'),
}
HAND_FR_MUTANTS = {
    "the threshold > not >=": ('if not _under(eff, fh["review_min_pp"])]', 'if abs(eff) > fh["review_min_pp"]]'),
    "the review reads the code's list": ('unlisted(res, fh["entries"], code["entries"])', 'unlisted(res, code["entries"])'),
    "the recorded terms checked from dc-4 only": ("[] if terms(fh) == terms(code) else",
                                                  '[] if "joint_max_pp" not in code or terms(fh) == terms(code) else'),
    "an entry taken off the list passes": ("sorted(hands.keys() - listed.keys())", "[]"),
    "the removal check ignores the exit date": ("sorted(hands.keys() - listed.keys())",
                                                "sorted(k for k in hands if k[:2] not in {s[:2] for s in listed})"),
}
DC4_DU_MUTANTS = {
    "dc-4 without the fill rows": ("_hand_config(FILL_HAND, FILL_HAND_RULE)", "_hand_config((), FILL_HAND_RULE)"),
    "dc-3 with the fill list": ('"dc-3", "factor_hand": _hand_config(FACTOR_HAND)}',
                                '"dc-3", "factor_hand": _hand_config(FACTOR_HAND), '
                                '"fill_hand": _hand_config(FILL_HAND, FILL_HAND_RULE)}'),
    "dc-3 given the joint bound": ('"version": "dc-3", "factor_hand": _hand_config(FACTOR_HAND)}',
                                   '"version": "dc-3", "factor_hand": _hand_config(FACTOR_HAND, joint_max_pp=0.15)}'),
    "dc-3's rule text edited": ("flags under review_min_pp, and flags on LTP fills, book adjClose",
                                "flags under review_min_pp book adjClose"),
    "dc-4's bar at 0.2": ("joint_max_pp=0.15)", "joint_max_pp=0.2)"),
    "dc-4 without its bar": (", joint_max_pp=0.15)", ")"),
    "dc-4 on dc-3's rule": ("FACTOR_HAND_V4, FACTOR_HAND_RULE_V4,", "FACTOR_HAND_V4, FACTOR_HAND_RULE,"),
    "a dc-4 row on dc-3's list": ('"dc-3", "factor_hand": _hand_config(FACTOR_HAND)}',
                                  '"dc-3", "factor_hand": _hand_config(FACTOR_HAND + FACTOR_HAND_V4)}'),
    "dc-4 without the shared list": ("FACTOR_HAND + FACTOR_HAND_V4,", "FACTOR_HAND_V4,"),
    "dc-4 without its own rows": ("FACTOR_HAND + FACTOR_HAND_V4,", "FACTOR_HAND,"),
}
JOINT_FR_MUTANTS = {
    "the joint check removed": ("if not _under(move, bar):", "if False:"),
    "a joint move at the bar passed": ("if not _under(move, bar):", "if abs(move) > bar:"),
    "no room for a float's error": ("abs(move) < bar - FLOAT_PP", "abs(move) < bar"),
    "an entry only the file lists sets its flag aside": ('unlisted(res, fh["entries"], code["entries"])',
                                                         'unlisted(res, fh["entries"])'),
    "the recorded terms not checked": ("[] if terms(fh) == terms(code) else", "[] if True else"),
    "a period's second flag overwrites its first": ("rets[i] += d", 'rets[i] = rows[i]["portfolio_return"] + d'),
    "single effects summed": ("return _swap_move(res, _rows(res), [e for _, e, _ in flags])",
                              "return sum(eff for _, _, eff in flags)"),
    "single effects summed by size": ("return _swap_move(res, _rows(res), [e for _, e, _ in flags])",
                                      "return sum(abs(eff) for _, _, eff in flags)"),
    "the smallest flag first": ("order = sorted(flags, key=lambda t: -abs(t[2]))",
                                "order = sorted(flags, key=lambda t: abs(t[2]))"),
    "the review list one short": ("return order[:n]", "return order[:max(n - 1, 0)]"),
    "flags at the threshold not taken first": ("n = sum(not _under(t[2], min_pp) for t in order)", "n = 0"),
}
VERSION_FR_MUTANTS = {
    "an unknown version passed": ('return [f"unknown data checks version {version}"]', "return []"),
    "a missing hand list passed": ("if (fh is None) != (code is None):", "if fh is not None and code is None:"),
    "a dc-1 file refused": ("if (fh is None) != (code is None):", "if fh is None or code is None:"),
    "a dc-1 file with a list passed": ("if (fh is None) != (code is None):",
                                       "if code is None:\n        return []\n    if fh is None:"),
    "a null version read as none given": ('dcb.get("version", "dc-1")', 'dcb.get("version") or "dc-1"'),
    "dc-4 read against dc-3's list": ('code = cfg.get("factor_hand")',
                                      'code = DATA_CHECKS_BY_VERSION["dc-3" if version == "dc-4" else version].get("factor_hand")'),
    "dc-3 read against dc-4's list": ('code = cfg.get("factor_hand")',
                                      'code = DATA_CHECKS_BY_VERSION["dc-4" if version == "dc-3" else version].get("factor_hand")'),
    "the joint swap not printed": ('print(f"  joint swap of', 'str(f"  joint swap of'),
}
FILL_FR_MUTANTS = {
    "a missing fill list passes": ("if (listed is None) != (code is None):", "if listed is not None and code is None:"),
    "an unexpected fill list passes": ("if (listed is None) != (code is None):",
                                       "if code is None:\n        return []\n    if listed is None:"),
    "dc-1 skips the fill list check": ("if fh is None:\n        return out", "if fh is None:\n        return []"),
    "the fill-list terms ignored": ("terms(listed) == terms(code)", "True"),
    "a stale fill passes": ('out.append(f"hand_stale {name}")', "pass"),
    "an unbooked fill passes": ('hand = fill.get("hand") or {}', 'hand = fill.get("hand") or {}\n        if not hand: continue'),
    "a fill booked at another value passes": (' or hand.get("booked") != _sig(booked)', ""),
    "a fill booked as another kind passes": (' or hand.get("kind") != entry["kind"]', ""),
    "a real or kept fill can book another return": ("else raw", 'else hand.get("booked")'),
    "a fill's return worked out another way": ('(fill["ltp"] - fill["entry_price"]) / fill["entry_price"]',
                                               'fill["ltp"] / fill["entry_price"] - 1'),
    "a fill checked against another reviewed return passes": (
        ' \\\n                or hand.get("listed_return_adj") != entry["return_adj"]', ""),
    "a fill held at another return passes": (
        " \\\n                or held.get(span, round(booked, 6)) != round(booked, 6)", ""),
    "a listed fill held to a window bar passes": ("events.keys() | (held", "events.keys() | (set()"),
    "a listed fill flagged on a window bar passes": ('"factor_flag", "hand", "hand_stale"', '"hand", "hand_stale"'),
    "a name in holdings alone passes": ('names = set((row.get("holdings") or "").split(","))', "names = set()"),
    "a filled span read as a window exit": (" - {_fill_span(f) for f in fills}", ""),
    "a window booking ignored for a listed fill": (' - _event_spans(res, "hand").keys()', ""),
    "a window entry passes a file written before it": (
        "sorted(entries.keys() & unbooked)",
        'sorted((entries.keys() & unbooked) - _keys(cfg["factor_hand"]["entries"]))'),
    "a lost exit read as a window exit": ('"factor_flag", "hand", "hand_stale"',
                                          '"factor_flag", "hand", "hand_stale", "exit_lost"'),
    "a listed fill matched without its exit date": (
        "sorted(entries.keys() & unbooked)", "sorted(k for k in entries if k[:2] in {w[:2] for w in unbooked})"),
    "an older version's booked fill passes": ('if any(f.get("hand") for f in fills) else []', "if False else []"),
    "a fill missing from the file's list passes": ("if span not in own:", "if False:"),
    "a fill removed from the code's list passes": ("if hand:", "if False:"),
    "a fill whose exit moved passes": ("entries.get(span)",
                                       "next((v for k, v in entries.items() if k[:2] == span[:2]), None)"),
}
HELD_FR_MUTANTS = {
    "events alone read": ('seen = _window_spans(res, (res.get("ltp") or {}).get("fills") or [])',
                          'seen = _event_spans(res, "factor_flag", "hand", "hand_stale")'),
    "holdings_full alone read": ('names = set((row.get("holdings") or "").split(","))', "names = set()"),
    "holdings alone read": ('names.update(h.get("symbol") for h in row.get("holdings_full") or [])', "pass"),
    "every entry read as held": ("if span not in seen:", "if False:"),
    "a span matched without its exit date": ("if span not in seen:", "if span[:2] not in {k[:2] for k in seen}:"),
    "a fill's span not subtracted": (" - {_fill_span(f) for f in fills}", ""),
    "a fill hides its span's window event": ("events.keys() | (held - {_fill_span(f) for f in fills})",
                                             "(events.keys() | held) - {_fill_span(f) for f in fills}"),
    "a wrong kind accepted": (' or h["kind"] != c["kind"]', ""),
    "a wrong rebuilt value accepted": (' or (c["kind"] == "rebuilt" and h["booked"] != _sig(c["booked"]))', ""),
    "cut rows ignored": ("if cut:", "if False:"),
    "cut rows ignored on dc-3": ("if cut:", "if cut and bar is not None:"),
    "a cut row refused only when its file books nothing": ("if cut:", "if cut and not hands:"),
    "a blank name counted": ('names - {"", None}', "names - {None}"),
}
HAND_CALL = "clean = dc.hand(clean, entry_date, exit_date, filled=ltp_fill, record=record)"
SKIP_SECOND_HAND = (HAND_CALL, HAND_CALL + " if record else clean")
RAW_WALK = ('walk.book("portfolio_return", results[-1], clean, rates, port_return)',
            'walk.book("portfolio_return", results[-1], [(s, booked[s] / entry_prices[s] - 1, mc) for s, _, mc in clean],'
            ' rates, port_return)')
RAW_SECOND_WALK = ('walk.book("portfolio_return_ltp", results[-1], c_ltp, rates_ltp, mean_ltp)',
                   'walk.book("portfolio_return_ltp", results[-1], '
                   '[(s, exit_ltp[s] / entry_prices[s] - 1, mc) for s, _, mc in c_ltp], rates_ltp, mean_ltp)')
HAND_TOPIC_MUTANTS = {
    "the hand list applied after costs": (
        "asset-growth", HAND_CALL,
        "clean = dc.hand([(s, apply_costs(rr, tiered_cost(mc)) if use_costs else rr, mc) for s, rr, mc in clean],"
        " entry_date, exit_date, filled=ltp_fill, record=record)\n            return clean, [rr for _, rr, _ in clean], None"),
    "the both-branch's hand list skipped": ("cyclical-timing", *SKIP_SECOND_HAND),
    "52-week-high's cost walk reads the returns from before the hand list": ("52-week-high", *RAW_WALK),
    "52-week-high's LTP series walks the returns from before the hand list": ("52-week-high", *RAW_SECOND_WALK),
    "dividend-growth's cost walk reads the returns from before the hand list": ("dividend-growth", *RAW_WALK),
    "rising-yield's cost walk reads the returns from before the hand list": ("rising-yield", *RAW_WALK),
    "rising-yield's hand list skipped": ("rising-yield", HAND_CALL, "pass"),
}
FILL_TOPIC_MUTANTS = {
    "the second book skips the fill list": SKIP_SECOND_HAND,
    "the ltp cost walk reads returns before the fill list": RAW_WALK,
    "the both cost walk reads returns before the fill list": RAW_SECOND_WALK,
}


def hand_mutant_failures(tmp):
    """Each window or fill list mutant must fail its check without crashing."""
    f = []
    review = os.path.join("scripts", "factor_review.py")
    for g, (name, muts, check) in enumerate((("data_utils.py", HAND_DU_MUTANTS, hand_unit_failures),
                                             ("data_utils.py", FILL_DU_MUTANTS, fill_unit_failures),
                                             (review, HAND_FR_MUTANTS, gate_dc3_failures),
                                             (review, FILL_FR_MUTANTS, fill_review_failures),
                                             (review, HELD_FR_MUTANTS, held_entry_failures),
                                             ("data_utils.py", DC4_DU_MUTANTS, dc4_config_failures),
                                             (review, JOINT_FR_MUTANTS, joint_failures),
                                             (review, VERSION_FR_MUTANTS, version_failures))):
        src = open(os.path.join(ROOT, name)).read()
        for i, (label, (old, new)) in enumerate(muts.items()):
            if src.count(old) != 1:
                f.append(f"hand mutant {label}: anchor found {src.count(old)} times")
                continue
            mod = topic_from_text(src.replace(old, new, 1), tmp, f"hand_mutant_{g}_{i}_{os.path.basename(name)[:-3]}")
            try:
                if not check(mod):
                    f.append(f"hand mutant {label} passes every check")
            except Exception as e:   # a crash proves nothing about the check
                f.append(f"hand mutant {label} crashes the check: {type(e).__name__}: {e}")
    return f


def signal_wiring_failures():
    """Gate 15 on 52-week-high's real source on dc-5: passes when the ranking reads the table, and each way of leaving
    it on the cleaned cache is flagged. A dc-5 results file carries the table's counts."""
    f = []
    src = open(os.path.join(ROOT, "52-week-high", "backtest.py")).read()
    clean = "    if checks:   # check T:"
    build = "    dc.rank_table(con, bench_symbols)\n"
    frame = "FROM signal_prices\n            WHERE symbol IN (SELECT symbol FROM eligible)"
    if "signal_prices" not in src:   # until the topic moves to dc-5, its move
        src = src.replace("DATA_CHECKS_V3", "DATA_CHECKS_V5").replace(clean, build + clean).replace(
            frame.replace("signal_prices", "prices_cache"), frame)
    for old in (build + clean, frame):
        check(src.count(old) == 1, f"gate 15's dc-5 check needs one {old.strip()!r} in 52-week-high")
    n = DATA_CHECKS_TOPICS["52-week-high"]
    if dc_wiring(ast.parse(src), n):
        f.append(f"gate 15 flags 52-week-high wired for dc-5: {dc_wiring(ast.parse(src), n)}")
    counted = src.replace(build, build + '    con.execute("SELECT COUNT(*) FROM prices_cache")\n')   # the fetch may read it
    if counted == src or dc_wiring(ast.parse(counted), n):
        f.append(f"gate 15 flags a fetch that reads its own cache: {dc_wiring(ast.parse(counted), n)}")
    unread = src.replace(frame, frame.replace("signal_prices", "prices_cache"))
    late = "    remove_price_oscillations(con,"
    for label, m in (("only its version moved", unread.replace(build, "")), ("the table never made", src.replace(build, "")),
                     ("another leg's DataChecks", src.replace(build, build.replace("dc.", "other."))),
                     ("built past its DataChecks", src.replace(build, build.replace("dc.rank_table", "build_signal_prices"))),
                     ("made after check T", src.replace(build, "").replace(late, build + late)),
                     ("made after the oscillation filter", src.replace(late, "    print(con,").replace(
                         build, late[:-1] + ")\n" + build)),
                     ("the table read only to count it", unread.replace(build, build + '    con.execute("SELECT COUNT(*) FROM signal_prices")\n')),
                     ("the table counted outside the fetch", unread.replace(
                         "SIGNAL_GUARD_REASONS =", 'COUNT_SQL = "SELECT COUNT(*) FROM signal_prices"\nSIGNAL_GUARD_REASONS =', 1)),
                     ("the version picked from the registry", unread.replace(build, "").replace(
                         "DATA_CHECKS = DATA_CHECKS_V5", 'DATA_CHECKS = DATA_CHECKS_BY_VERSION["dc-5"]').replace(
                             "DATA_CHECKS_V5", "DATA_CHECKS_BY_VERSION")),
                     ("the table never read", unread),
                     ("a table named by a variable", src.replace(frame, frame.replace("signal_prices", "{PRICES}")))):
        check(m != src, f"gate 15's dc-5 mutant {label} changed nothing")
        if not dc_wiring(ast.parse(m), n):
            f.append(f"gate 15 misses dc-5 with {label}")
    sto = json.load(open(results_file(ROOT, "asset-growth/STO")))
    good = {"rows": 9, "kept": 5, "closed_day": 1, "spike": 1, "stale_quote": 1, "nonpositive": 1, "closed_dates": []}
    v5 = du.DATA_CHECKS_V5
    for cfg, block, want in ((v5, good, False), (du.DATA_CHECKS_V4, None, False), (v5, None, True), (v5, {}, True),
                             (v5, {**good, "kept": 6}, True), (v5, {**good, "rows": 9.0}, True),
                             (v5, {**good, "spike": -1, "kept": 7}, True), (v5, {**good, "closed_dates": 1}, True),
                             (v5, {**dict.fromkeys(good, 0), "closed_dates": []}, True)):
        res = dc3_file(sto, cfg=cfg)
        res["data_checks"]["signal_prices"] = block
        if ("without signal_prices counts" in str(dc_results_problem(res))) != want:
            f.append(f"gate 15 on a {cfg['version']} file whose signal_prices is {block}: {dc_results_problem(res)}")
    why = dc_results_problem({"data_checks": {"version": [], "mode": "on"}})
    if "unknown data checks version" not in str(why):
        f.append(f"gate 15 on a version that is no text: {why}")
    return f


def gate15_failures():
    f = []
    for t, n in DATA_CHECKS_TOPICS.items():
        src = open(os.path.join(ROOT, t, "backtest.py")).read()
        if dc_wiring(ast.parse(src), n):
            f.append(f"gate 15 flags the real {t}: {dc_wiring(ast.parse(src), n)}")
        shared = pathlib.Path(ROOT, "window_backtest.py").read_text()
        floor = 'floor = ' if 'floor = "km.cap_used' in src else 'sql('
        mutants = {
            "cap restored": ("max_single_return=None", "max_single_return=2.0"),
            "a floor on the raw cap": (f'{floor}"km.cap_used > ?"', f'{floor}"km.marketCap > ?"'),
            "M not loaded": ("load_cap_check(client", "print(client"),
            "M not joined": ("{checked_metrics_sql(", "{unchecked_metrics_sql("),
            "dc dropped": ("exit_method=exit_method, dc=dc)", "exit_method=exit_method)"),
            "dc dropped at run_leg": ("benchmark_name, t0,\n        dc=dc,", "benchmark_name, t0,\n        dc=None,"),
            "dc dropped at run_periods": ("dc=dc, select=", "dc=None, select="),
            "LtpExits without cfg": ("end_date=win.end_date, cfg=dc.cfg)", "end_date=win.end_date)"),
            "LtpExits on a fixed cfg": ("cfg=dc.cfg)", "cfg=DATA_CHECKS_V1)"),
            "LtpExits on another leg's cfg": ("cfg=dc.cfg)", "cfg=other.cfg)"),
            "the hand list skipped once": ("dc.hand(", "dc.hanx("),
            "the wrong hand list": ("dc.hand(", "other.hand("),
            "the shared callback uses drop": ("win=win, exit_method=exit_method, dc=dc)",
                                              'win=win, exit_method="drop", dc=dc)'),
        }
        for label, (old, new) in mutants.items():
            text = shared if old in shared else src
            m = text.replace(old, new, 1)
            check(m != text, f"gate 15 mutant {label} found nothing to change in {t}")
            if not dc_wiring(ast.parse(src if text is shared else m), n, ast.parse(m if text is shared else shared)):
                f.append(f"gate 15 misses {label} in {t}")
        # the gate reads from the source whether the topic's results state their cost convention
        if writes_turnover(ast.parse(src)) != (t in COST_RATE_TOPICS):
            f.append(f"gate 15 reads {t} as {'writing' if t not in COST_RATE_TOPICS else 'not writing'} a turnover "
                     "convention")
        if t in COST_RATE_TOPICS:
            m = src.replace(', "turnover": "trades"}', "}", 1)
            check(m != src, f"gate 15's turnover mutant found nothing to change in {t}")
            if writes_turnover(ast.parse(m)):
                f.append(f"gate 15 reads {t} without its turnover key as still writing the convention")
        # and whether they carry a lag rule's block: every data-checks topic's do
        if not writes_lag_rule(ast.parse(src)):
            f.append(f"gate 15 reads {t} as not writing lag_rule")
        m = src.replace('"lag_rule": lag.block()', '"other": lag.block()', 1)
        check(m != src, f"gate 15's lag_rule mutant found nothing to change in {t}")
        if writes_lag_rule(ast.parse(m)):
            f.append(f"gate 15 reads {t} without its lag_rule key as still writing it")
        if "factor_hand" in DC_CONFIGS[DC_VERSIONS[t]]:
            own = "DATA_CHECKS_V" + DC_VERSIONS[t][3:]
            names = (own, "DATA_CHECKS_V4", "DATA_CHECKS_BY_VERSION")   # a topic on any later version needs the same wiring
            leg = "benchmark_name, t0,\n        dc=dc, ur=ur,"
            check(src.count(leg) == 1, f"gate 15 needs one run_leg universe argument in {t}")
            without_ur = src.replace(leg, leg.removesuffix(" ur=ur,"))
            for name in names:
                if not dc_wiring(ast.parse(without_ur.replace(own, name)), n):
                    f.append(f"gate 15 misses run_leg dropping ur in {t} naming {name}")
            for name in names[1:]:
                if dc_wiring(ast.parse(src.replace(own, name)), n):
                    f.append(f"gate 15 flags {t} naming {name}: {dc_wiring(ast.parse(src.replace(own, name)), n)}")
            for label, old, new in (
                ("same_bars skipped", "same_bars_block = dc.same_bars", "same_bars_block = other"),
                ("same_bars drops ur", "dc.same_bars(con, results, ur=ur,", "dc.same_bars(con, results,"),
                ("same_bars wrong receiver", "dc.same_bars(con, results, ur=ur,", "other.same_bars(con, results, ur=ur,"),
                ("same_bars wrong universe", "dc.same_bars(con, results, ur=ur,", "dc.same_bars(con, results, ur=None,"),
                ("same_bars key omitted", 'output["same_bars"] = same_bars_block', "pass"),
                ("same_bars written to unused dict", 'output["same_bars"]', 'unused["same_bars"]'),
                ("same_bars value ignored", 'output["same_bars"] = same_bars_block', 'output["same_bars"] = None'),
            ):
                check(shared.count(old) == 1, f"gate 15 dc-3 mutant {label} needs one anchor in the shared run")
                for name in names:
                    if not dc_wiring(ast.parse(src.replace(own, name)), n, ast.parse(shared.replace(old, new))):
                        f.append(f"gate 15 misses {label} in {t} naming {name}")
    f += signal_wiring_failures()
    for stmt in ("import window_backtest", "from window_backtest import run_periods as run"):
        if not dc_uses(ast.parse(stmt)):
            f.append(f"gate 15 misses {stmt} outside the list")
    for name in ("DATA_CHECKS_V4", "DATA_CHECKS_BY_VERSION", "FACTOR_HAND_V4", "FILL_HAND", "DATA_CHECKS_V5",
                 "build_signal_prices"):
        if not dc_uses(ast.parse(f"from data_utils import {name}\n")):
            f.append(f"gate 15 doesn't read {name} outside the list as a use")
    sto = json.load(open(results_file(ROOT, "asset-growth/STO")))
    on3, on4 = (dc_results_problem(dc3_file(sto, cfg=cfg)) for cfg in (du.DATA_CHECKS_V3, dc4_config()))
    if on3 or "joint swap" not in str(on4):
        f.append(f"gate 15 on Sweden: dc-3 {on3}, dc-4 {on4}")
    # a capped topic that drops its cap without opting in: every form of a None cap is a use
    ld = open(os.path.join(ROOT, "low-debt", "backtest.py")).read()
    gn = open(os.path.join(ROOT, "graham-net-net", "backtest.py")).read()
    call = "filter_returns(raw_returns, min_entry_price=0.50,\n                                  max_single_return=3.0,"
    for label, s in (("low-debt as is", ld), ("graham-net-net as is", gn)):
        if dc_uses(ast.parse(s)):
            f.append(f"gate 15 flags {label}: {dc_uses(ast.parse(s))}")
    for label, s, m in (("MAX_SINGLE_RETURN = None", ld, ld.replace("MAX_SINGLE_RETURN = 2.0", "MAX_SINGLE_RETURN = None", 1)),
                        ("MAX_SINGLE_RETURN = float('inf')", ld,
                         ld.replace("MAX_SINGLE_RETURN = 2.0", "MAX_SINGLE_RETURN = float('inf')", 1)),
                        ("positional None", gn, gn.replace(call, "filter_returns(raw_returns, 0.50, None,", 1))):
        check(m != s, f"gate 15 use mutant {label} found nothing to change")
        if not dc_uses(ast.parse(m)):
            f.append(f"gate 15 misses {label} in a capped topic")
    # the floor-guard harness's no-cap exemption is the data-checks list plus the two topics that never had a cap
    if NO_RETURN_CAP - {"qarp", "low-pe"} != set(DATA_CHECKS_TOPICS):
        f.append(f"test_floor_guard NO_RETURN_CAP {sorted(NO_RETURN_CAP)} is not qarp, low-pe and DATA_CHECKS_TOPICS")
    if set(DC_VERSIONS) != set(DATA_CHECKS_TOPICS):
        f.append(f"DC_VERSIONS names {sorted(DC_VERSIONS)}, not DATA_CHECKS_TOPICS {sorted(DATA_CHECKS_TOPICS)}")
    return f + results_check_failures()


def bce_file(entry, exit_):
    """A mode-on results file holding BCE-PY.TO in one period."""
    return {"data_checks": {"mode": "on"},
            "period_data": [{"rebalance_date": entry, "exit_date": exit_, "holdings": "BCE.TO,BCE-PY.TO"}]}


def trades_file(stored=0.095, full=True, turnover="trades", lag=True):
    """A mode-on file whose cost_model states `turnover` (None: no key): one name entered at 0.5% and up 10%,
    which reads 0.095 when trades are charged and 0.09 on a round trip. full: the row lists its holdings. lag: it
    carries a historical lr-1 block for a SET leg."""
    row = {"rebalance_date": "2025-01-01", "exit_date": "2025-04-01", "portfolio_return": stored, "stocks_held": 1,
           "holdings": "A"}
    if full:
        row["holdings_full"] = [{"symbol": "A", "return": 0.1, "cost_rate": 0.005}]
    cm = {"function": "costs.tiered_cost", "fx_per_usd": 1.0, **({"turnover": turnover} if turnover else {})}
    return {"data_checks": {"mode": "on"}, "cost_model": cm, "period_data": [row],
            **({"lag_rule": lag_block(["SET"], 1, None)} if lag else {})}


def trades_dc3_file(stale=False):
    """A mode-on file with a hand list (dc-3) that states the trades convention and reproduces from its lists:
    one name entered at 0.5% and held three quarters, up 10% in each. It reads 0.095, then 0.1 twice, since a name
    held alone has no drift to trade, and its CAGR and excess are its rows'. stale: a hand_stale event, a
    hand-list fault the cost check can't see."""
    import factor_review as fr
    rows = [{"rebalance_date": d, "exit_date": x, "portfolio_return": p, "spy_return": 0.02, "stocks_held": 1,
             "holdings": "A", "holdings_full": [{"symbol": "A", "return": 0.1, "cost_rate": 0.005}]}
            for d, x, p in (("2024-07-01", "2024-10-01", 0.095), ("2024-10-01", "2025-01-01", 0.1),
                            ("2025-01-01", "2025-04-01", 0.1))]
    events = [{"rebalance_date": "2024-10-01", "symbol": "A", "check": "hand_stale", "side": None}] if stale else []
    res = {"frequency": "quarterly", "period_data": rows,
           "cost_model": {"function": "costs.tiered_cost", "fx_per_usd": 1.0, "turnover": "trades"},
           "data_checks": {"mode": "on", "version": "dc-3", "events": events,
                           "rules": {"factor_hand": {**du.DATA_CHECKS_V3["factor_hand"], "entries": []}}}}
    c, x = fr._cagr_excess(res, rows, [r["portfolio_return"] for r in rows])
    res["portfolio"], res["comparison"] = {"cagr": round(c, 2)}, {"excess_cagr": round(x, 2)}
    return res


def committed_scan_failures(scan=dc_committed_problems):
    """Gate 15's walk over the committed files (dc_committed_problems), on a temp root. 52-week-high's own
    backtest.py, which writes its turnover convention and lag rule, sits beside three results files
    with a data_checks block and the lag block: one that states the trades convention and reproduces, and one with
    a two-key cost_model and round-trip rows, as the code before the convention wrote; and a third that reproduces
    and has no lag block. fcf-conversion's backtest.py, which writes the lag block and no convention, sits beside
    that same two-key file with no lag block, and so does a source typed here, under asset-growth's name, that writes
    neither and holds a turnover key outside its cost_model. All five are counted, and three are refused: the two-key
    file for the convention it doesn't state, and 52-week-high's third and fcf-conversion's for the missing lag
    block."""
    old, nolag = "52-week-high/results/returns_OLD.json", "52-week-high/results/returns_NOLAG.json"
    fcf = "fcf-conversion/results/returns_OLD.json"
    files = {"52-week-high/results/returns_GOOD.json": trades_file(), old: trades_file(stored=0.09, turnover=None),
             nolag: trades_file(lag=False),
             fcf: trades_file(stored=0.09, turnover=None, lag=False),
             "asset-growth/results/returns_OLD.json": trades_file(stored=0.09, turnover=None, lag=False)}
    with tempfile.TemporaryDirectory() as tmp:
        for t in ("52-week-high", "fcf-conversion", "asset-growth"):
            os.makedirs(os.path.join(tmp, t, "results"))
        for t in ("52-week-high", "fcf-conversion"):
            shutil.copy(os.path.join(ROOT, t, "backtest.py"), os.path.join(tmp, t))
        with open(os.path.join(tmp, "asset-growth", "backtest.py"), "w") as fh:
            fh.write('OUT = {"cost_model": {"function": "costs.tiered_cost"}, "liquidity": {"turnover": 0.4}}\n')
        for rel, res in files.items():
            with open(os.path.join(tmp, rel), "w") as fh:
                json.dump(res, fh)
        try:
            n, found = scan(pathlib.Path(tmp))
        except Exception as e:   # the guard calls it: a raise stops every gate after it
            return [f"the walk over committed files raises {type(e).__name__}: {e}"]
    why = dict(found)
    if n != len(files) or sorted(why) != sorted([old, nolag, fcf]) or "turnover" not in why[old] or \
            "lag_rule" not in why[nolag] or "lag_rule" not in why[fcf]:
        return [f"the walk over committed files counts {n} with a block and refuses {found}, want {len(files)} and "
                f"{old} for its turnover, {nolag} and {fcf} for their lag_rule"]
    # A flagged or malformed same_bars block inside exchange_comparison.json (no top-level data_checks, no
    # sibling per-leg file) is refused with its exchange key, while a clean comparison passes.
    comp_rel = "fcf-conversion/results/exchange_comparison.json"
    bad_sb = {"min_windows": 3, "pairs": [{"pair": ["A00.BK", "COPY.BK"], "windows": ["2020-07-02"],
                                           "own_windows": ["2020-07-02"]}]}
    comp_cases = (
        ("clean comparison", {"SET": {"data_checks": {"mode": "on"}}}, []),
        ("flagged comparison leg", {"SET": {"data_checks": {"mode": "on"}, "same_bars": bad_sb}},
         [f"{comp_rel}[SET]"]),
        ("malformed same_bars comparison leg", {"SET": {"data_checks": {"mode": "on"}, "same_bars": None}},
         [f"{comp_rel}[SET]"]),
    )
    for label, comp, want_found in comp_cases:
        with tempfile.TemporaryDirectory() as tmp:
            os.makedirs(os.path.join(tmp, "fcf-conversion", "results"))
            shutil.copy(os.path.join(ROOT, "fcf-conversion", "backtest.py"), os.path.join(tmp, "fcf-conversion"))
            with open(os.path.join(tmp, comp_rel), "w") as fh:
                json.dump(comp, fh)
            got = sorted(p for p, _ in scan(pathlib.Path(tmp))[1])
        if got != want_found:
            return [f"the walk over {label} refuses {got}, want {want_found}"]
    return []


def pin_scan_failures(scan=dc_committed_problems):
    """Gate 15's pins (scripts/lag_pins.json) on a temp root: 52-week-high's file with no lag block passes while
    pinned at its bytes and is refused once a byte changes; a pin naming no file is refused, and so is one outside
    the data-checks topics."""
    nolag, gone, other = ("52-week-high/results/returns_NOLAG.json", "52-week-high/results/gone.json",
                          "qarp/results/returns.json")
    body = json.dumps(trades_file(lag=False))
    sha, f = hashlib.sha256(body.encode()).hexdigest(), []
    for label, pins, text, want in (("a pinned file", {nolag: sha}, body, []),
                                    ("a pinned file changed by one byte", {nolag: sha}, body + " ", [nolag]),
                                    ("a pin naming no file", {nolag: sha, gone: sha}, body, [gone]),
                                    ("a pin outside the data-checks topics", {nolag: sha, other: sha}, body, [other])):
        with tempfile.TemporaryDirectory() as tmp:
            os.makedirs(os.path.join(tmp, "52-week-high", "results"))
            os.makedirs(os.path.join(tmp, "scripts"))
            shutil.copy(os.path.join(ROOT, "52-week-high", "backtest.py"), os.path.join(tmp, "52-week-high"))
            with open(os.path.join(tmp, nolag), "w") as fh:
                fh.write(text)
            with open(os.path.join(tmp, "scripts", "lag_pins.json"), "w") as fh:
                json.dump(pins, fh)
            try:
                found = sorted(p for p, _ in scan(pathlib.Path(tmp))[1])
            except Exception as e:
                f.append(f"the walk over {label} raises {type(e).__name__}: {e}")
                continue
        if found != want:
            f.append(f"the walk over {label} refuses {found}, want {want}")
    return f


def results_check_failures(problem=dc_results_problem, scan=dc_committed_problems):
    """Gate 15's results check: only a mode-on block may sit in a committed results file, on dc-3 one with no
    hand-list fault, and none holding BCE-PY.TO in a period that exits on or after 2026-01-01 (from then its
    series is a preferred's price): the 2025 book and the 2026 partial period are refused, the 2024 book isn't.
    A dividend_streak block that lists a stale one-off entry is refused, and one with an empty stale list isn't.
    A file whose cost_model states its turnover convention must reproduce each row from its holdings_full under
    that convention (scripts/cost_conventions.py): a row on the other convention, a file without the lists
    (whatever its row stores: 0.0 reads as a cash row to a check that doesn't ask for the list), an item without
    its return and a convention that isn't built (a reserved, null or empty turnover) are refused, and a file that
    states none is not read for it. Such a file is still read for its hand list: one that reproduces passes, and
    the same file with a hand_stale event is refused.
    In a topic whose backtest.py writes its convention (stated), a costed file must state it: a two-key
    cost_model there is refused, with or without lists, while a no-costs file, a file with no cost_model and one
    with no data_checks block have none to state. In a topic whose backtest.py writes lag_rule, each of lag_probes'
    files is refused or passed as it says. The walk over a root's committed files hands each to this check with its
    topic's reading (committed_scan_failures), and reads a pinned file as one from before the lag rule while its
    bytes hold (pin_scan_failures)."""
    f = []
    sto = json.load(open(os.path.join(ROOT, "asset-growth", "results", "returns_STO.json")))
    no_return, null_turnover, empty_turnover = trades_file(), trades_file(), trades_file()
    del no_return["period_data"][0]["holdings_full"][0]["return"]
    null_turnover["cost_model"]["turnover"], empty_turnover["cost_model"]["turnover"] = None, ""
    probes = [(res, False, bad) for res, bad in (
        ({}, False), ({"data_checks": {"mode": "on"}}, False),
        (trades_file(), False), (trades_file(stored=0.09), True), (trades_file(full=False), True),
        (trades_file(stored=0.0, full=False), True), (no_return, True),
        (trades_file(turnover="traded"), True), (null_turnover, True), (empty_turnover, True),
        (trades_file(stored=0.09, turnover="round_trip"), False),
        (trades_file(turnover="round_trip"), True), (trades_file(stored=0.09, turnover=None), False),
        (trades_file(full=False, turnover=None), False),
        (trades_dc3_file(), False), (trades_dc3_file(stale=True), True),
        ({"data_checks": {"mode": "uncapped"}}, True), ({"data_checks": None}, True),
        (dc3_file(sto), False), (dc3_file(sto, stale=True), True),
        (bce_file("2025-07-01", "2026-07-01"), True), (bce_file("2026-07-01", "2026-11-06"), True),
        (bce_file("2024-07-01", "2025-07-01"), False), (bce_file("2025-10-01", "2026-01-01"), True),
        ({"data_checks": {"mode": "on"}, "period_data": [
            {"rebalance_date": "2025-07-01", "exit_date": "2026-07-01"}]}, False),
        ({"data_checks": {"mode": "on"}, "period_data": [
            {"rebalance_date": "2025-07-01", "exit_date": "2026-07-01", "holdings": "BCE.TO",
             "holdings_full": [{"symbol": "BCE-PY.TO"}]}]}, True),
        ({"data_checks": {"mode": "on"}, "dividend_streak": {"one_off": {"stale": [["SCL.TO", "2009-05-19"]]}}}, True),
        ({"data_checks": {"mode": "on"}, "dividend_streak": {"one_off": {"stale": []}}}, False),
        ({"data_checks": {"mode": "on"}, "same_bars": {"min_windows": 3, "pairs": []}}, False),
        ({"data_checks": {"mode": "on"},
          "same_bars": {"min_windows": 3, "pairs": [{"pair": ["A00.BK", "COPY.BK"],
                                                     "windows": ["2020-07-02", "2021-07-02", "2022-07-04"],
                                                     "own_windows": ["2020-07-02", "2021-07-02", "2022-07-04"]}]}}, True),
        ({**trades_dc3_file(),
          "same_bars": {"min_windows": 3, "pairs": [{"pair": ["A00.BK", "COPY.BK"],
                                                     "windows": ["2020-07-02"], "own_windows": ["2020-07-02"]}]}}, True),
        ({"data_checks": {"mode": "on"}, "same_bars": None}, True),
        ({"data_checks": {"mode": "on"}, "same_bars": {}}, True),
        ({"data_checks": {"mode": "on"}, "same_bars": []}, True),
        ({"data_checks": {"mode": "on"}, "same_bars": {"pairs": "bad"}}, True),
        ({"data_checks": {"mode": "on"}, "same_bars": {"pairs": [123]}}, True))]
    probes += [(res, True, bad) for res, bad in (
        (trades_file(), False), (trades_file(stored=0.09), True),
        (trades_file(stored=0.09, turnover=None), True), (trades_file(full=False, turnover=None), True),
        ({**trades_file(), "cost_model": None}, False), (null_turnover, True),
        ({"data_checks": {"mode": "on"}}, False), ({}, False))]
    for res, stated, bad in probes:
        try:
            why, answered = (problem(res, True) if stated else problem(res)), True
        except Exception as e:   # the gate has to answer: a raise stops the guard with no RESULTS line
            why, answered = f"raises {type(e).__name__}", False
        if not answered or bool(why) != bad:
            label = res if len(json.dumps(res)) < 500 else f"a dc-3 file of {len(res['period_data'])} rows, bad={bad}"
            f.append(f"dc_results_problem({label}{', in a topic that writes its convention' if stated else ''}) {why}")
    for label, res, lagged, bad in lag_probes():
        try:
            why, answered = problem(res, False, lagged), True
        except Exception as e:
            why, answered = f"raises {type(e).__name__}", False
        if not answered or bool(why) != bad:
            f.append(f"dc_results_problem on {label}{', in a topic that writes lag_rule' if lagged else ''}: {why}")
    return f + committed_scan_failures(scan) + pin_scan_failures(scan)


def lag_probes():
    """(label, file, lagged, refused) for gate 15's lag-rule check: in a topic whose backtest.py writes lag_rule
    (lagged), a data-checks file carries its version's block for its leg, its markets' eras included, with a whole
    number of rows and, on a US leg only, a dated count of at most those rows; lr-2's lists its markets by name and
    its unread rows by exchange, whole numbers summing to at most rows. A file of another topic needs none."""
    us, swap = ["NYSE", "NASDAQ", "AMEX"], lambda block: {**trades_file(lag=False), "lag_rule": block}
    nse, asx = lag_block(["NSE"], 3, None), lag_block(["ASX"], 3, None)
    entry, era = asx["markets"]["ASX"], asx["markets"]["ASX"]["eras"][0]
    asx_with = lambda e: swap({**asx, "markets": {"ASX": e}})
    v2 = lambda ex, rows, dated, unread: lag_block(ex, rows, dated, "lr-2", unread)
    mix = v2(["NYSE", "TSX", "TSXV"], 5, 1, {"SGX": 1})
    return (("lr-1's SET block", trades_file(), True, False), ("no block", trades_file(lag=False), True, True),
            ("no block, in a topic that writes none", trades_file(lag=False), False, False),
            ("lr-1's NSE block", swap(nse), True, False), ("lr-1's US block", swap(lag_block(us, 3, 2)), True, False),
            ("lr-1's US block, every row dated", swap(lag_block(us, 3, 3)), True, False),
            ("lr-1's ASX block, its era included", swap(asx), True, False),
            ("ASX without its era", asx_with({k: v for k, v in entry.items() if k != "eras"}), True, True),
            ("ASX's era a day earlier", asx_with({**entry, "eras": [{**era, "period_end_before": "2004-06-29"}]}),
             True, True),
            ("ASX's era at 60 days", asx_with({**entry, "eras": [{**era, "days": 60}]}), True, True),
            ("NSE with ASX's era", swap({**nse, "markets": {"NSE": {**nse["markets"]["NSE"], "eras": [era]}}}),
             True, True),
            ("NSE at 59 days", swap({**nse, "markets": {"NSE": {**nse["markets"]["NSE"], "days": 59}}}), True, True),
            ("NSE's source changed", swap({**nse, "markets": {"NSE": {**nse["markets"]["NSE"], "source": "x"}}}),
             True, True),
            ("another version", swap({**nse, "version": "lr-0"}), True, True),
            ("a TSXV leg", swap({**nse, "markets": {"TSXV": {"days": 90, "source": "x"}}}), True, True),
            ("a US leg with no dated count", swap(lag_block(us, 3, None)), True, True),
            ("a US leg dating more rows than it has", swap(lag_block(us, 3, 4)), True, True),
            ("a SET leg with a dated count", swap(lag_block(["SET"], 3, 0)), True, True),
            ("rows counted as True", swap(lag_block(["SET"], True, None)), True, True),
            ("negative rows", swap(lag_block(["SET"], -1, None)), True, True),
            ("a block that is not a dict", swap("lr-1"), True, True),
            ("a file with no data_checks block", {}, True, False),
            ("lr-2's NYSE, TSX and TSXV block", swap(mix), True, False),
            ("lr-2's pooled block with nothing unread", swap(v2(["LSE", "NSE"], 3, None, {})), True, False),
            ("lr-2's markets out of name order", swap({**mix, "markets": dict(reversed(mix["markets"].items()))}),
             True, True),
            ("lr-2 with no unread counts", swap({**mix, "counts": {"rows": 5, "us_filing_dated": 1}}), True, True),
            ("lr-2's unread over its rows", swap(v2(["NSE"], 1, None, {"SGX": 2})), True, True),
            ("lr-2's unread a fraction", swap(v2(["NSE"], 3, None, {"SGX": 0.5})), True, True),
            ("lr-2's US block with no dated count", swap(v2(["NYSE", "TSX"], 3, None, {})), True, True),
            ("lr-1's NSE block named lr-2", swap({**nse, "version": "lr-2"}), True, True))


STATED = "stated = src.exists() and writes_turnover(ast.parse(src.read_text()))"
LAGGED = "lagged = src.exists() and writes_lag_rule(ast.parse(src.read_text()))"
GATE15_RESULTS_MUTANTS = {
    "a stale one-off entry let through": ("    if stale:   # dividend-growth", "    if False:   # dividend-growth"),
    "BCE-PY.TO tested on the entry date": ('(r.get("exit_date") or "") >= BCE_PY_FROM',
                                           '(r.get("rebalance_date") or "") >= BCE_PY_FROM'),
    "an exit on the day itself let through": ('(r.get("exit_date") or "") >= BCE_PY_FROM',
                                              '(r.get("exit_date") or "") > BCE_PY_FROM'),
    "holdings_full not read": ("held_symbols(r)", 'held_symbols({**r, "holdings_full": []})'),
    "a stated cost convention not checked": ('if isinstance(cm, dict) and "turnover" in cm:', "if False:"),
    "a file that states no convention checked too": ('if isinstance(cm, dict) and "turnover" in cm:',
                                                     "if isinstance(cm, dict):"),
    "a null or empty turnover read as no stated convention": ('if isinstance(cm, dict) and "turnover" in cm:',
                                                              'if isinstance(cm, dict) and cm.get("turnover"):'),
    "the factor review skipped on a file that states a convention": (
        "        why = cost_conventions.problem(res)\n        if why:\n            return why\n",
        "        return cost_conventions.problem(res)\n"),
    "a costed file that states no convention passed in a topic that writes one": (
        '    if stated and cm is not None and not (isinstance(cm, dict) and "turnover" in cm):\n', "    if False:\n"),
    "a no-costs file asked to state a convention": ("if stated and cm is not None and not (", "if stated and not ("),
    "the committed files never handed to the results check": (
        "            why = dc_results_problem(res, stated, lagged and rel not in pins)\n", "            why = None\n"),
    "no topic read as writing its convention": (STATED, "stated = False"),
    "every topic read as writing its convention": (STATED, "stated = True"),
    "a turnover key anywhere in the source read as the convention": (
        'isinstance(k, ast.Constant) and k.value == "cost_model" and any(', "any("),
    "no topic read as writing lag_rule": (LAGGED, "lagged = False"),
    "every topic read as writing lag_rule": (LAGGED, "lagged = True"),
    "a lag-rule topic's block not checked": ("    if lagged:\n", "    if False:\n"),
    "a block other than its version's for its leg passed": (
        '    if b != lag_block(markets, rows, dated, v, unread, held, missing, late):\n', "    if False:\n"),
    "a leg lr-1 gives no count passed": ("            rule.days(markets)\n", "            pass\n"),
    "an lr-2 block read as lr-1's": ("    if rule.per_row:\n", "    if False:\n"),
    "lr-2's markets out of name order passed": ("markets != sorted(markets) or ", ""),
    "lr-2's unread counts not checked": ("        if not (isinstance(unread, dict) and",
                                         "        if False and not (isinstance(unread, dict) and"),
    "lr-2's unread counts over its rows passed": (" and sum(unread.values()) <= rows", ""),
    "a pinned file read under its topic's lag rule": ("lagged and rel not in pins)", "lagged)"),
    "a pinned file changed since its pin passed": ("if rel in pins and hashlib", "if False and hashlib"),
    "a stale pin passed": ('    found += [(rel, f"pinned in {LAG_PINS}', '    found += [] and [(rel, f"pinned in {LAG_PINS}'),
    "a US leg's dated count not checked": ("count(dated) and dated <= rows if us", "True if us"),
    "a US leg with every row dated refused": ("count(dated) and dated <= rows if us", "count(dated) and dated < rows if us"),
    "a dated count off the US passed": ("if us else dated is None", "if us else True"),
    "a same_bars block ignored": ('    if not isinstance(res, dict) or "same_bars" not in res:\n', "    return None\n    if not isinstance(res, dict):\n"),
    "a malformed same_bars block passed": (
        '    if not isinstance(sb, dict) or not isinstance(sb.get("pairs"), list):\n',
        '    if not isinstance(sb, dict):\n'),
    "a non-empty same_bars pair list passed": ('    if sb["pairs"]:\n', "    if False:\n"),
    "a flagged comparison leg passed": (
        '            elif isinstance(res, dict) and "data_checks" not in res:\n', "            elif False:\n"),
    "rows counted as True passed": ("count = lambda x: type(x) is int and x >= 0",
                                    "count = lambda x: isinstance(x, int) and x >= 0"),
}


def same_bars_e2e_failures(tmp):
    """End-to-end dc-3 same_bars gate on fcf-conversion: adding COPY.BK or an unlinked NVDR-named copy A00-R.BK
    (conflicting ISIN) with A00.BK's exact bars causes a mode-on run to emit a non-empty same_bars block that
    gate 15 refuses, while uncapped mode omits it; covering COPY.BK via line_starts, line_ends, or known removes
    same_bars and passes gate 15."""
    def clone_a00(src, sym, isin):
        src.execute("INSERT INTO profile SELECT ?, exchange, country, ?, sector, marketCap, "
                    "isActivelyTrading, currency, 'Copy Corp', cik, isFund, isEtf, isAdr "
                    "FROM profile WHERE symbol = 'A00.BK'", [sym, isin])
        for tbl in ("financial_ratios", "key_metrics", "income_statement", "cash_flow_statement", "stock_eod"):
            cols = [r[0] for r in src.execute(f"DESCRIBE {tbl}").fetchall()]
            sel = ", ".join(["?" if c == "symbol" else c for c in cols])
            src.execute(f"INSERT INTO {tbl} SELECT {sel} FROM {tbl} WHERE symbol = 'A00.BK'", [sym])

    f = []
    # Unlinked NVDR-named copy with conflicting ISIN: check N does not link it, so both are held and must be refused.
    src_nv = fcf_source()
    clone_a00(src_nv, "A00-R.BK", "TH9999000R00")
    res_nv, _ = run_topic("fcf-conversion", src_nv, "ltp", "on", tmp, tag=".sb_nvbad")
    sb_nv = res_nv.get("same_bars")
    if not sb_nv or [tuple(p["pair"]) for p in sb_nv.get("pairs", [])] != [("A00-R.BK", "A00.BK")]:
        f.append(f"unlinked NVDR-named copy not reported in same_bars: {sb_nv}")
    if not dc_results_problem(res_nv):
        f.append("gate 15 did not refuse dc-3 results file with unlinked NVDR-named copy")

    src = fcf_source()
    copy_sym = "COPY.BK"
    clone_a00(src, copy_sym, "TH0099999999")
    res_on, _ = run_topic("fcf-conversion", src, "ltp", "on", tmp, tag=".sb_on")
    sb = res_on.get("same_bars")
    if not sb or [tuple(p["pair"]) for p in sb.get("pairs", [])] != [("A00.BK", copy_sym)]:
        f.append(f"unexplained copy not reported in same_bars: {sb}")
    if not dc_results_problem(res_on):
        f.append("gate 15 did not refuse dc-3 results file with unexplained same_bars pair")
    res_unc, _ = run_topic("fcf-conversion", src, "ltp", "uncapped", tmp, tag=".sb_unc")
    if "same_bars" in res_unc:
        f.append(f"uncapped arm must omit same_bars, got {res_unc['same_bars']}")
    # Each resolution route (line_starts, line_ends, known non-ordinary) clears same_bars and passes gate 15.
    base_ur = du.UNIVERSE_RULES_V3
    variants = (
        ("line_start", {**base_ur, "line_starts": base_ur["line_starts"] + ((copy_sym, "2026-01-01", "test"),)}),
        ("line_end", {**base_ur, "line_ends": base_ur["line_ends"] + ((copy_sym, "2000-01-01", "test"),)}),
        ("known", {**base_ur, "known": base_ur["known"] + ((copy_sym, "copy", "test"),)}),
    )
    for label, ur_cfg in variants:
        mod = load_topic("fcf-conversion")
        mod.UNIVERSE_RULES = ur_cfg
        res, _ = run_topic("fcf-conversion", src, "ltp", "on", tmp, tag=f".sb_{label}", mod=mod)
        if "same_bars" in res:
            f.append(f"copy covered by {label} still wrote same_bars: {res['same_bars']}")
        if dc_results_problem(res):
            f.append(f"gate 15 refused copy covered by {label}: {dc_results_problem(res)}")
    return f


def gate15_results_mutant_failures(tmp):
    """Each GATE15_RESULTS_MUTANTS edit of verify_floor_guard.py must fail results_check_failures."""
    f = []
    src = open(os.path.join(ROOT, "scripts", "verify_floor_guard.py")).read()
    for i, (label, (old, new)) in enumerate(GATE15_RESULTS_MUTANTS.items()):
        if src.count(old) != 1:
            f.append(f"gate 15 results mutant {label}: anchor found {src.count(old)} times")
            continue
        path = os.path.join(tmp, f"vfg_mutant_{i}.py")
        with open(path, "w") as fh:
            fh.write(src.replace(old, new, 1))
        spec = importlib.util.spec_from_file_location(f"vfg_mutant_{i}", path)
        mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        if not results_check_failures(mod.dc_results_problem, mod.dc_committed_problems):
            f.append(f"gate 15 results mutant {label} passes every check")
    return f


def unit_checks(expect, expect_fail):
    """Every check on made-up rows, without a topic's run."""
    # T
    expect("T EASTW-R entry", eastw_failures())
    expect_fail("T stubbed (EASTW-R books +250.9%)", eastw_failures(no_clean))
    expect("T zero-volume feed", feed_failures())
    expect("T JNB closed day", kio_failures())
    stub = kio_failures(no_clean)
    expect_fail("T stubbed (KIO)", stub)
    check(any("299.5%" in s for s in stub), f"the stubbed KIO case fails for the +299.5% booking: {stub}")
    expect("T exit lost on a closed day", exit_lost_failures())
    expect("T closed-day shapes", closed_shape_failures())
    expect("T benchmarks exempt", bench_failures())
    expect("T RAM shape", ram_failures())
    expect("T LTP traded_only (HALT keeps its fill)", ltp_traded_failures())
    expect("L on LTP fills", ltp_large_move_failures())
    expect("LTP fill on a flipping adjClose basis: RAM.BK repaired, 600875.SS kept", ltp_basis_failures())
    # S (dc-2)
    expect("S in T's windows: runs of 4 lose rows 2+, PTNM's shape, an entry bar moved; dc-1 moves none",
           s_window_failures())
    expect("S on LTP fills: PTNM lands on 2025-10-03, the exit-window bound, copies only take the missing exit",
           s_ltp_failures())
    expect("S results block: dc-2 counts rule S, dc-1 unchanged", s_block_failures())
    # H (dc-3)
    expect("H hand list on real rows: rebuilt, real, a range, stale, spans, fills, uncapped, record, cash, block",
           hand_unit_failures())
    expect("H hand list agrees with the committed results", hand_list_failures())
    expect("H review: the 35 effects, nothing else at 0.1pp, nothing left against the list", review_failures())
    expect("H gate 15 on a dc-3 file: unreviewed, stale, unbooked entry, unreproduced, threshold",
           gate_dc3_failures())
    # H (dc-4)
    expect("H dc-1 to dc-3 as published, dc-4's rule, bars and own rows", dc4_config_failures())
    expect("H joint swap of unlisted flags: Sweden over the bar, netting, one period twice, the bar, next reviews",
           joint_failures())
    expect("H review by the file's version, and what it prints", version_failures())
    expect("H a row on dc-4's list needs evidence, a basis and its own span", dc4_list_failures())
    expect("H fill list on real rows: ACO-Y.TO's missed split, kinds, tolerance, spans, both books, versions",
           fill_unit_failures())
    expect("H fill list entries", fill_list_failures())
    expect("H review of a file's fills against the fill list", fill_review_failures())
    expect("H review of a held window entry with no factor flag, and of a row that lists fewer names than it held",
           held_entry_failures())
    with tempfile.TemporaryDirectory() as tmp:
        for name, failures, must_fail in diagnostics_failures(tmp):
            (expect_fail if must_fail else expect)(f"H diagnostics: {name}", failures)
        for name, failures, must_fail in hand_basis_failures(tmp):
            (expect_fail if must_fail else expect)(f"H hand list basis: {name}", failures)
        expect("S mutants each fail a check", s_mutant_failures(tmp))
    # N
    expect("N twins", twin_failures())
    # M
    expect("M rule", cap_rule_failures())
    expect("M server SQL", cap_sql_failures())
    expect("M server SQL on UINTEGER epochs, a split record at epoch 0", m_uint_epoch_failures())
    expect("M server SQL: a row with no ROE read only with require_roe=False", cap_sql_roe_failures())
    with tempfile.TemporaryDirectory() as tmp:
        cap_base = load_base(tmp, CAP_SQL_BASE)[0].cap_check_sql
        expect(f"M server SQL: the default text is {CAP_SQL_BASE}'s", cap_sql_identity_failures(cap_base))
        expect_fail("M server SQL with require_roe=False the default",
                    cap_sql_identity_failures(cap_base, lambda *a: cap_check_sql(*a, require_roe=False)))
    expect("M at every floor", cap_screen_failures())
    expect_fail("M with cap_check empty (SOS, ZEST pass)", cap_screen_failures(with_check=False))
    # cases from the same-day runs
    expect("M1 k first: 7211.T FY2003", m1_failures())
    expect("M k guard: 4541.T delisting record", k_guard_failures())
    expect("M2 sibling turnover, lowered not excluded", m2_failures())
    expect("M3 consolidation gate, unknown turnover", m3_failures())
    expect("M siblings share two FY caps: 1789.HK / 1935.HK", m_class_fy_failures())
    expect("M lowers, not excludes, unless strict: ERIC-A.ST FY1999", m_strict_failures())
    expect("M a divisor of 1 is unchecked, not stands: HAO FY2025", m_unchecked_failures())
    expect("M divisor edges: 1.25 and 1.001 lower, unknown turnover unchecked, k alone lowers", m_divisor_failures())
    expect("M divisor needs evidence: WEST3, GOL, 0568.HK, INPEX, DCC back; CETX, HAO stay", m6_evidence_failures())
    expect("M split records once, FY share steps: AMCR, 071970.KS, DISH, a chain, restated and stepping counts",
           m6_sql_failures())
    expect("T1 flat lines with no volume", t1_failures())
    expect("T1 two-price NVDR feeds: BH-R.BK, RATCH-R.BK, MCS-R.BK", t1_feed_failures())
    expect("T1 halted exit reads the last traded bar", t1_exit_failures())
    expect("T2 sibling gap: ELUX-A.ST 2006", t2_failures())
    expect("T2 real ELUX rows: 2007 keeps its rows", t2_real_failures())
    expect("T2 must not move: LG Chem, Samsung Heavy pref, BP-B.L, 1935.HK", t2_pref_failures())
    expect("T2 three classes, liquid line, leading run, trigger", t2_three_failures())
    # F and L
    expect("F flags, L list", f_failures())
    expect_fail("F detection stubbed", f_failures(NoFlags, f_mutant_cfg()))
    # filter_returns
    clean, _ = filter_returns([("A", 10.0, 35.0, 1e9), ("B", 10.0, 56.2, 1e9)])
    check([s for s, _, _ in clean] == [], "default cap drops +250% and +462%")
    clean, _ = filter_returns([("A", 10.0, 35.0, 1e9), ("B", 10.0, 56.2, 1e9), ("C", 0.5, 9.0, 1e9),
                               ("D", 10.0, None, 1e9)], max_single_return=None)
    check([s for s, _, _ in clean] == ["A", "B"], "None keeps +250% and +462%, entry and exit rules still apply")
    expect("filter_returns None", [])


def base_checks(expect, ref):
    """The shared code against the commit ref."""
    stale = (f"data_utils differs from the base {ref} outside the data-checks surface. If that change "
             "is intended and has had its own review, pass --base <the commit that made it> or move BASE there")
    with tempfile.TemporaryDirectory() as tmp:
        base, base_src = load_base(tmp, ref)
        for name, failures in (("ast identity", ast_failures(base_src)),
                               ("generate_rebalance_dates legacy calls", rebalance_identity_failures(base)),
                               ("isin_dedup_sql(twin_key=False) identity", dedup_identity_failures(base)),
                               ("filter_returns default identity (10,000 random books)", filter_identity_failures(base)),
                               ("LtpExits(traded_only=False) identity", ltp_identity_failures(base))):
            expect(name, failures + ([stale] if failures else []))
        expect_fail("empty months fall back to the frequency calendar", rebalance_identity_failures(
            base, lambda start, end, freq, months=None: du.generate_rebalance_dates(start, end, freq, months or None)))
        retries = ast_failures(base_src.replace("max_retries=3):", "max_retries=1):"))
        check("query_parquet changed" in retries, f"another query_parquet edit fails ast identity: {retries}")


SOURCES = {"defensive-quality": defensive_source, "asset-growth": asset_growth_source, "fcf-conversion": fcf_source,
           "52-week-high": wh52_source, "dividend-growth": dg_source, "rising-yield": ry_source}
built = functools.cache(lambda make: make())


def leg(topic):
    """The topic's made-up leg, built once."""
    return built(SOURCES.get(topic, synthetic_source))


def topic_cases(expect, expect_fail):
    """Every opted-in topic end to end, and gate 15: a list of calls that take a temp folder, which share() splits."""
    cases = []

    def add(run, *args):
        cases.append(lambda tmp: run(tmp, *args))

    def whole(tmp, name, failures, topic):
        expect(name, failures(topic, leg(topic), tmp))

    def rules(tmp, name, failures, topic):
        expect(name, failures(leg(topic), tmp))

    def older_rules(tmp, name, failures, topic, v):
        mod = load_topic(topic)
        mod.UNIVERSE_RULES = getattr(du, f"UNIVERSE_RULES_V{v}")
        expect_fail(name, failures(leg(topic), tmp, mod=mod, tag=f".ur{v}"))

    def mutant_of(tmp, topic, old, new, name):
        text = open(os.path.join(ROOT, topic, "backtest.py")).read()
        check(text.count(old) == 1, f"{topic} mutant's anchor once: {old}")
        return topic_from_text(text.replace(old, new), tmp, name)

    def older_checks(tmp):
        dc1 = load_topic("fcf-conversion")
        dc1.DATA_CHECKS = du.DATA_CHECKS_V1
        header = topic_failures("fcf-conversion", leg("fcf-conversion"), tmp, mod=dc1, tag=".dc1")
        expect_fail("fcf-conversion on dc-1's data checks", header)
        check(any("header" in x for x in header), f"fcf-conversion on dc-1 fails for its header: {header}")

    def wiring(tmp, i, label, old, new):
        m = mutant_of(tmp, "rising-yield", old, new, f"ry_wiring_{i}")
        expect_fail(f"rising-yield, {label}", ry_rules_failures(leg("rising-yield"), tmp, mod=m, tag=f".w{i}"))

    # without the call a run with data checks on still completes (the uncapped arm raises): its book must fail
    def no_twins(tmp):
        call = "ur.mark_twins(con)"
        m = mutant_of(tmp, "fcf-conversion", call, "None", "no_twins_fcf_conversion")
        expect_fail(f"fcf-conversion with {call} removed ({AG_BR_PREF} not standing in)",
                    stand_in_failures(run_topic("fcf-conversion", leg("fcf-conversion"), "drop", "on", tmp,
                                                tag=".notwins", mod=m)[0]))

    def hand_mutant(tmp, failures, label, topic, old, new):
        src = pathlib.Path(ROOT, "window_backtest.py").read_text()
        check(src.count(old) == 1, f"hand mutant {label}: anchor found {src.count(old)} times")
        expect_fail(f"H {label}", failures(topic, leg(topic), tmp, mod_src=src.replace(old, new, 1)))

    for t in DATA_CHECKS_TOPICS:
        add(whole, f"{t} end to end", topic_failures, t)
    for t in DATA_CHECKS_TOPICS:
        add(whole, f"{t} full holdings", holdings_full_failures, t)
    add(older_checks)
    add(rules, "defensive-quality universe rules end to end", defensive_rules_failures, "defensive-quality")
    add(rules, "asset-growth universe rules ur-2 and prior-year guard end to end", asset_growth_rules_failures,
        "asset-growth")
    add(older_rules, "asset-growth on ur-1's rules (GUD.AX held, JUP.L and A12.BK removed)",
        asset_growth_rules_failures, "asset-growth", 1)
    add(rules, "fcf-conversion universe rules ur-3 and statement pair guard end to end", fcf_rules_failures,
        "fcf-conversion")
    add(older_rules, f"fcf-conversion on ur-2's rules ({FCF_RECEIPT[0]} held)", fcf_rules_failures, "fcf-conversion", 2)
    add(rules, "rising-yield universe rules ur-6, its SAO class twin, prior-year guard, yield rule and lag rule "
        "end to end", ry_rules_failures, "rising-yield")
    for v, held in ((5, "APOS"), (4, "APOS and MFIC")):
        add(older_rules, f"rising-yield on ur-{v}'s rules ({held} held)", ry_rules_failures, "rising-yield", v)
    for i, (label, (old, new)) in enumerate(RY_WIRING_MUTANTS.items()):
        add(wiring, i, label, old, new)
    add(no_twins)
    for t in DATA_CHECKS_TOPICS:
        add(whole, f"H {t} on a dc-3 hand list end to end", hand_topic_failures, t)
    for label, (topic, old, new) in HAND_TOPIC_MUTANTS.items():
        add(hand_mutant, hand_topic_failures, label, topic, old, new)
    add(whole, "H dividend-growth on a dc-4 fill list end to end", fill_topic_failures, "dividend-growth")
    for label, (old, new) in FILL_TOPIC_MUTANTS.items():
        add(hand_mutant, fill_topic_failures, label, "dividend-growth", old, new)
    for name, failures in (("H mutants each fail a check", hand_mutant_failures),
                           ("gate 15 results mutants each fail a check", gate15_results_mutant_failures),
                           ("dc-3 same_bars end to end and gate 15 refusal", same_bars_e2e_failures),
                           ("gate 15 on the real topics and mutants", lambda tmp: gate15_failures())):
        cases.append(lambda tmp, name=name, failures=failures: expect(name, failures(tmp)))
    return cases


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--base", default=BASE, help=f"commit the shared code is compared against (default {BASE})")
    args = ap.parse_args()
    ran = []

    def expect(name, failures):
        check(failures == [], f"{name}: {failures}")
        ran.append(name)

    def expect_fail(name, failures):
        check(failures != [], f"must-fail mutant passed: {name}")
        ran.append(f"mutant {name}")

    with tempfile.TemporaryDirectory() as tmp:
        for case in share([lambda tmp: unit_checks(expect, expect_fail), lambda tmp: base_checks(expect, args.base),
                           *topic_cases(expect, expect_fail)]):
            case(tmp)
    print("\n".join(f"ok {r}" for r in ran))
    print(f"test_data_checks: PASS ({len(ran)} checks)")


if __name__ == "__main__":
    main()
