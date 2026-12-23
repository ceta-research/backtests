#!/usr/bin/env python3
"""Offline check of scripts/lookback_split_scan.py on synthetic bars through 52-week-high's own fetch and screen
(no network).

A synthetic two-period NSE leg (P1 full: 2020-04-01..2020-07-01, P2 partial: 2020-07-01..2020-08-15, pinned
end_date 2020-08-15) runs through 52-week-high's own fetch_data_via_api and screen_stocks(..., top_n=None)
using FakeClient (test_data_checks.py) and test_52wh_selection's fixture helpers:
  - K01..K30 form the base top-30 book (K01..K25 at ratio 1.0, K26..K29 at 0.95, K30 at 0.90; K31 at 0.88).
  - CAL_UNABS: unheld line with an unabsorbed 2:1 split inside P1's lookback; rebuilt ratio clears K30 and enters
    top 30 in `calendar_unabsorbed` and `all`, with a +250% return (proving no 200% return cap).
  - CAL_OFF3: unheld line with a 5:2 split row whose step lands 3 bars later (at OFF_DATE_BARS): enters top 30
    in `calendar_unabsorbed` and `all`.
  - CAL_OFF4: same 5:2 split row 4 bars later (past OFF_DATE_BARS): verdict absorbed, stays out.
  - CAL_ABS: absorbed 2:1 split row: stays out.
  - CAL_CLOSE_ONLY: 2:1 split row where close halves and high stays flat: verdict close only, stays out.
  - CAL_NEAR1: 104:100 split row (|ln pf| <= 0.05): verdict untestable, stays out.
  - CAL_AMB: small 11:10 split where close, high and adjClose all step by 10/11: verdict ambiguous, enters top 30
    in `calendar_ambiguous` only (not `all`).
  - CAL_SMALL_CLEAR: small 11:10 split where close and high step by 10/11 while adjClose stays flat: verdict
    unabsorbed, enters top 30 in `calendar_unabsorbed` and `all`.
  - STEP_FLAT: uncalendared 0.5x close/high step with flat adjClose: enters top 30 in `step_adj_flat` and `all`.
  - STEP_TOO: uncalendared 0.5x close/high/adjClose step: enters top 30 in `step_adj_too` and `all`, with a
    partial-period exit in P2 priced on 2020-08-15 (offset 0), not 2020-08-16.
  - STEP_NONROUND: uncalendared 0.40x (2.5x, non-round) step: ignored.
  - STEP_HIGH_FLAT: uncalendared 0.5x close step with flat high: ignored.
  - STEP_NEAR_CAL / STEP_FAR_CAL: uncalendared 0.5x step 3 days vs 4 days from an untestable split row: 3 days
    suppressed (SPLIT_DAYS), 4 days caught.
  - STEP_REV / STEP_REV6: 2x jump undone 5 bars later (at REVERSAL_BARS: both jump and partner net out) vs 6 bars
    later (past REVERSAL_BARS: both stand).
  - STEP_UDU: 2x, 0.5x, 2x three bars apart: first two net out, third stands.
  - CLOSED_SPIKE: bogus 0.5x drop across 6 consecutive closed days (only 3 stocks traded vs 40+ median): closed
    days excluded, zero steps.
  - BEFORE_FRAME / ON_FRAME_START / ON_SIG_BAR: 0.5x steps before frame_start, on frame_start (neither inside
    frame_start < step_epoch <= signal_epoch) and on signal_epoch (inside lookback, caught).
  - PENNY_ENTER: enters top 30 once rebuilt, entry price 0.50 (< MIN_ENTRY_PRICE): priced as None (dropped from
    shrunk book while leaving K30 still leaves).
  - TIE_ENTER: rebuilt ratio ties K30 at 0.90 with a larger market cap -> wins tie-break and bumps K30.

Additional checks:
  - Closed-day unit boundaries: CLOSED_RATIO, CLOSED_MIN_REF (19 vs 20), CLOSED_MIN_OTHER (2 vs 3),
    CLOSED_SPAN_DAYS (15 vs 16), and benchmark symbol exclusion.
  - `lookback_clip` (ur-4 GETY on NYSE): a pre-listing split before GETY's first own day is outside its clipped
    lookback frame.
  - `--not-artifact` exclusion (confirmed `arms` vs `every_candidate`, `not_artifact` recorded, unmatched key
    exits 2), `BAR` boundary (`abs(d_excess) == BAR` is over the bar), `splits_queries` grouping under lowered
    `MAX_SQL` and SQL-injection refusal (`;` and `'`), `gate_bad` detection when a booked name is missing from
    top N, `report_lines`, and `main()` end-to-end via `fake_cr_client`.
  - Every mutant in `MUTANTS` must fail a check without crashing with an unrelated error.

Usage:
    python3 scripts/test_lookback_split_scan.py [repo root]
"""
import contextlib
import datetime as dt
import io
import json
import math
import os
import sys
import tempfile
import types
from datetime import date, timedelta

import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PATH = os.path.join(ROOT, "scripts", "lookback_split_scan.py")
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]

import data_utils as du   # noqa: E402
from factor_review import _cagr_excess, _rows   # noqa: E402
from split_check import BAR, epoch   # noqa: E402
import test_data_checks as tdc   # noqa: E402
from test_split_check import fake_cr_client   # noqa: E402
import test_52wh_selection as t52   # noqa: E402

R1 = date(2020, 4, 1)
R2 = date(2020, 7, 1)
END = date(2020, 8, 15)
EX = "NSE"
FLOOR = 5e8
FY19 = date(2019, 12, 31)
CLOSED_OFFSETS = set(range(-20, -14))   # 6 consecutive closed days before R1: -20..-15


def load_mod(src):
    mod = types.ModuleType("lookback_split_scan_test")
    mod.__file__ = PATH
    exec(compile(src, PATH, "exec"), mod.__dict__)
    return mod


def _span_bars(start_off, end_off, px=100.0, skip=()):
    """Daily traded bars from R1 + start_off to R1 + end_off (inclusive), skipping offsets in `skip`."""
    skip_s = set(skip)
    return {k: [px, px, px, 1e6] for k in range(start_off, end_off + 1) if k not in skip_s}


def _apply_from(bars, start_off, adj_mul=1.0, close_mul=1.0, high_mul=1.0, end_off=None):
    out = {k: list(v) for k, v in bars.items()}
    for k in sorted(out):
        if k >= start_off and (end_off is None or k <= end_off):
            out[k][0] *= adj_mul
            out[k][1] *= close_mul
            out[k][2] *= high_mul
    return out


def build_fixture():
    """Build (src DuckDB, results dict, split_rows, expected_info) for the two-period synthetic NSE leg."""
    end_off = (END - R1).days + 2   # 138 (includes END+1 = 137, END+2 = 138)
    r2_off = (R2 - R1).days         # 91
    p2_end_off = (END - R1).days    # 136 (END itself)
    normal_start = -270             # >252 bars before R1 so every open day has 40+ stocks (only CLOSED_OFFSETS closed)

    def make_line(bars, cap=1e11, isin=None):
        rows = [(k, *v) for k, v in bars.items()]
        return {"bars": rows, "filings": [(FY19, cap)], "isin": isin, "at": R1, "filed": [], "profile": {}}

    uni = {}
    # Base 30 stocks + K31: skip CLOSED_OFFSETS on K03..K31 so only K01, K02 and CLOSED_SPIKE trade on closed days.
    # K01..K20 at ratio 1.0, K21..K30 at ratio 0.90 (caps 59e9..50e9), K31 at 0.88 so multiple entering lines
    # (ratios 0.90..1.0) all bump K21..K30 cleanly, and TIE_ENTER (0.90, cap 60e9 > 59e9) wins the tie-break.
    for i in range(1, 32):
        sym = f"K{i:02d}"
        skip = () if i <= 2 else CLOSED_OFFSETS
        b = _span_bars(normal_start, end_off, px=100.0, skip=skip)
        if 21 <= i <= 30:
            b[0][1] = 90.0
            b[r2_off][1] = 90.0
            if i == 30:
                # P1 return +10% (entry R1+1=100 -> exit R2+1=110), P2 return +5% (entry R2+1=110 -> exit END=115.5)
                b = _apply_from(b, r2_off + 1, adj_mul=1.10)
                b = _apply_from(b, p2_end_off, adj_mul=115.5 / 110.0)
                b[p2_end_off + 1][0] = 140.0
        elif i == 31:
            b[0][1] = 88.0
            b[r2_off][1] = 88.0
        cap = (100 - i) * 1e9 if i <= 20 else (80 - i) * 1e9
        uni[sym] = make_line(b, cap=cap)

    splits = []
    d_at = lambda off: (R1 + timedelta(days=off)).isoformat()

    # 1. CAL_UNABS: on-date 2:1 unabsorbed split at -30; enters P1 top 30; +250% return (no 200% cap)
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -30, 0.5, 0.5, 0.5)
    b = _apply_from(b, r2_off + 1, adj_mul=3.5)   # 50 -> 175 (+250% in P1, persistent so oscillation filter keeps it)
    b[r2_off][1] = 40.0         # raw ratio 40/100=0.40, rebuilt 40/50=0.80 -> stays out in P2
    uni["CAL_UNABS"] = make_line(b, cap=80e9)
    splits.append({"symbol": "CAL_UNABS", "date": d_at(-30), "numerator": 2, "denominator": 1})

    # 2. CAL_OFF3: 5:2 split row (pf=0.4, non-round so uncalendared ignores it) on -50, actual step 3 bars later (-47)
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -47, 0.4, 0.4, 0.4)
    b = _apply_from(b, r2_off + 1, adj_mul=1.2)   # 40 -> 48 (+20% in P1)
    b[r2_off][1] = 30.0         # rebuilt 30/40=0.75 -> out in P2
    uni["CAL_OFF3"] = make_line(b, cap=79e9)
    splits.append({"symbol": "CAL_OFF3", "date": d_at(-50), "numerator": 5, "denominator": 2})

    # 3. CAL_OFF4: same 5:2 split row on -50, step 4 bars later (-46, past OFF_DATE_BARS=3) -> absorbed
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -46, 0.4, 0.4, 0.4)
    b[r2_off][1] = 30.0
    uni["CAL_OFF4"] = make_line(b, cap=78e9)
    splits.append({"symbol": "CAL_OFF4", "date": d_at(-50), "numerator": 5, "denominator": 2})

    # 4. CAL_ABS: absorbed 2:1 split at -40 (prices flat at 80 vs prior high 100 -> ratio 0.80)
    b = _span_bars(normal_start, end_off, px=80.0, skip=CLOSED_OFFSETS)
    b[-60][2] = 100.0
    b[r2_off - 10][2] = 100.0
    uni["CAL_ABS"] = make_line(b, cap=77e9)
    splits.append({"symbol": "CAL_ABS", "date": d_at(-40), "numerator": 2, "denominator": 1})

    # 5. CAL_CLOSE_ONLY: 2:1 split at -40, close halves to 50, high stays 100 -> close only
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -40, 0.5, 0.5, 1.0)
    uni["CAL_CLOSE_ONLY"] = make_line(b, cap=76e9)
    splits.append({"symbol": "CAL_CLOSE_ONLY", "date": d_at(-40), "numerator": 2, "denominator": 1})

    # 6. CAL_NEAR1: 104:100 split (|ln pf| = 0.039 <= 0.05) -> untestable
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -40, 100 / 104, 100 / 104, 100 / 104)
    b[0][1] = 84.0
    b[r2_off][1] = 84.0
    uni["CAL_NEAR1"] = make_line(b, cap=75e9)
    splits.append({"symbol": "CAL_NEAR1", "date": d_at(-40), "numerator": 104, "denominator": 100})

    # 7. CAL_AMB: small 11:10 split (pf=10/11, |ln pf|=0.0953 < 0.18), close/high/adj all step by 10/11 -> ambiguous
    pf_11 = 10.0 / 11.0
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -35, pf_11, pf_11, pf_11)
    b[0][1] = 85.0              # raw 0.85 (< 0.90), rebuilt 85 / (100 * 10/11) = 0.935 (> 0.90!) -> enters in ambiguous
    b = _apply_from(b, r2_off + 1, adj_mul=1.2)   # +20% in P1
    b[r2_off][1] = 70.0         # rebuilt 0.77 -> out in P2
    uni["CAL_AMB"] = make_line(b, cap=74e9)
    splits.append({"symbol": "CAL_AMB", "date": d_at(-35), "numerator": 11, "denominator": 10})

    # 8. CAL_SMALL_CLEAR: small 11:10 split where close/high step by 10/11 and adjClose stays flat -> unabsorbed!
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -35, 1.0, pf_11, pf_11)
    b[0][1] = 85.0              # raw 0.85, rebuilt 0.935 -> enters in calendar_unabsorbed & all
    b = _apply_from(b, r2_off + 1, adj_mul=1.3)   # +30% in P1
    b[r2_off][1] = 70.0
    uni["CAL_SMALL_CLEAR"] = make_line(b, cap=73.5e9)
    splits.append({"symbol": "CAL_SMALL_CLEAR", "date": d_at(-35), "numerator": 11, "denominator": 10})

    # 9. STEP_FLAT: uncalendared 0.5x close/high step at -25 with adjClose flat -> step_adj_flat & all
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -25, 1.0, 0.5, 0.5)
    b = _apply_from(b, r2_off + 1, adj_mul=1.4)   # +40% in P1
    b[r2_off][1] = 35.0         # rebuilt 0.70 -> out in P2
    uni["STEP_FLAT"] = make_line(b, cap=73e9)

    # 10. STEP_TOO: uncalendared 0.5x close/high/adj step at +20 (inside P2 lookback only!); partial exit on END
    b = _span_bars(normal_start, end_off, skip=CLOSED_OFFSETS)
    b[0][1] = 80.0              # out in P1 (no step in P1 lookback)
    b = _apply_from(b, 20, 0.5, 0.5, 0.5)
    b = _apply_from(b, p2_end_off, adj_mul=1.3)   # P2 partial exit on END (offset 0): 50 -> 65 (+30%)
    b = _apply_from(b, p2_end_off + 1, adj_mul=120.0 / 65.0)   # day after END (must NOT be read for partial exit!)
    uni["STEP_TOO"] = make_line(b, cap=72.5e9)

    # 11. STEP_NONROUND: uncalendared 0.40x step (2.5x, non-round) -> ignored
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -25, 0.4, 0.4, 0.4)
    b[r2_off][1] = 30.0
    uni["STEP_NONROUND"] = make_line(b, cap=72e9)

    # 12. STEP_HIGH_FLAT: uncalendared 0.5x close step with flat high -> ignored
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -25, 0.5, 0.5, 1.0)
    b[r2_off][1] = 30.0
    uni["STEP_HIGH_FLAT"] = make_line(b, cap=71.5e9)

    # 13. STEP_NEAR_CAL (3 days from untestable calendar row -> suppressed) vs STEP_FAR_CAL (4 days -> caught)
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -25, 0.5, 0.5, 0.5)
    b[r2_off][1] = 30.0
    uni["STEP_NEAR_CAL"] = make_line(b, cap=71e9)
    splits.append({"symbol": "STEP_NEAR_CAL", "date": d_at(-28), "numerator": 101, "denominator": 100})

    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -25, 0.5, 0.5, 0.5)
    b = _apply_from(b, r2_off + 1, adj_mul=1.1)   # +10% in P1
    b[r2_off][1] = 30.0
    uni["STEP_FAR_CAL"] = make_line(b, cap=70.5e9)
    splits.append({"symbol": "STEP_FAR_CAL", "date": d_at(-29), "numerator": 101, "denominator": 100})

    # 14. STEP_REV (2x jump at -35, undone 5 bars later at -30 -> netted in pair) vs STEP_REV6 (6 bars later -> kept)
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -35, 2.0, 2.0, 2.0, end_off=-31)
    b[0][1] = 80.0
    b[r2_off][1] = 80.0
    uni["STEP_REV"] = make_line(b, cap=70e9)

    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -35, 2.0, 2.0, 2.0, end_off=-30)
    b[0][1] = 80.0
    b[r2_off][1] = 50.0         # stays below top 30 in P2 even when rebuilt
    uni["STEP_REV6"] = make_line(b, cap=69.5e9)

    # 15. STEP_UDU: 2x at -40, 0.5x at -37, 2x at -34 -> first two net out, third stands
    b = _span_bars(normal_start, end_off, skip=CLOSED_OFFSETS)
    b = _apply_from(b, -40, 2.0, 2.0, 2.0, end_off=-38)
    b = _apply_from(b, -34, 2.0, 2.0, 2.0)
    b[0][1] = 170.0             # raw 0.85, rebuilt 0.425 (reverse step lowers ratio)
    b[r2_off][1] = 160.0        # raw 0.80 in P2
    uni["STEP_UDU"] = make_line(b, cap=69e9)

    # 16. CLOSED_SPIKE: prints bogus 0.5x across the 6 closed days (-20..-15), normal 100.0 on open days
    b = _span_bars(normal_start, end_off, px=100.0)
    b = _apply_from(b, -20, 0.5, 0.5, 0.5, end_off=-15)
    b[0][1] = 80.0
    b[r2_off][1] = 80.0
    uni["CLOSED_SPIKE"] = make_line(b, cap=68.5e9)

    # 17. BEFORE_FRAME (step at -260, before 252-bar frame) & ON_FRAME_START (step at -257 == frame_start,
    #     remember 6 closed days are skipped so 252 bars ending on 0 starts at -257!) & ON_SIG_BAR (step at 0)
    b = _apply_from(_span_bars(-270, end_off, skip=CLOSED_OFFSETS), -260, 0.5, 0.5, 0.5)
    b[0][1] = 40.0
    b[r2_off][1] = 40.0
    uni["BEFORE_FRAME"] = make_line(b, cap=68e9)

    b = _apply_from(_span_bars(-270, end_off, skip=CLOSED_OFFSETS), -257, 0.5, 0.5, 0.5)
    b[0][1] = 40.0
    b[r2_off][1] = 40.0
    uni["ON_FRAME_START"] = make_line(b, cap=67.5e9)

    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), 0, 0.5, 0.5, 0.5)
    b = _apply_from(b, r2_off + 1, adj_mul=1.1)
    b[r2_off][1] = 30.0
    uni["ON_SIG_BAR"] = make_line(b, cap=67e9)

    # 18. PENNY_ENTER: uncalendared 0.5x step, enters P1 top 30, entry price at R1+1..R1+15 is 0.50 (< 1.0 floor) -> None
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -25, 0.5, 0.5, 0.5)
    b = _apply_from(b, 1, adj_mul=0.01, end_off=15)   # 50 * 0.01 = 0.50 across entire entry window
    b[r2_off][1] = 30.0
    uni["PENNY_ENTER"] = make_line(b, cap=66.5e9)

    # 19. TIE_ENTER: 2:1 calendar unabsorbed split at -30, raw ratio 0.45 -> rebuilt ratio 0.90 (exact tie with K21..K30!),
    #     larger cap than K21..K30 (60e9 > 59e9) so it wins the tie-break and enters top 30!
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -30, 0.5, 0.5, 0.5)
    b[0][1] = 45.0              # raw 45/100=0.45, rebuilt 45/50=0.90 == K21..K30's 0.90
    b = _apply_from(b, r2_off + 1, adj_mul=1.2)   # +20% in P1
    b[r2_off][1] = 30.0
    uni["TIE_ENTER"] = make_line(b, cap=60e9)
    splits.append({"symbol": "TIE_ENTER", "date": d_at(-30), "numerator": 2, "denominator": 1})

    src = t52.seed(uni, EX)
    # Add splits_calendar and benchmark rows (^NSEI, SPY)
    src.execute("CREATE TABLE splits_calendar(symbol VARCHAR, date DATE, dateEpoch BIGINT, "
                "numerator DOUBLE, denominator DOUBLE)")
    if splits:
        src.executemany(
            "INSERT INTO splits_calendar VALUES (?, ?, ?, ?, ?)",
            [(r["symbol"], date.fromisoformat(r["date"]), epoch(r["date"]), r["numerator"], r["denominator"])
             for r in splits],
        )
    bench_rows = []
    for k in range(normal_start, end_off + 1):
        d_cur = R1 + timedelta(days=k)
        ts = epoch(d_cur.isoformat())
        for bsym in ("^NSEI", "SPY"):
            bench_rows.append((bsym, d_cur, ts, 100.0, 100.0, 100.0, 1e6))
    src.executemany("INSERT INTO stock_eod VALUES (?, ?, ?, ?, ?, ?, ?)", bench_rows)

    # Build matching results dict for the base K01..K30 book
    p1_holdings = [{"symbol": f"K{i:02d}", "return": 0.10 if i == 30 else 0.0} for i in range(1, 31)]
    p2_holdings = [{"symbol": f"K{i:02d}", "return": 0.05 if i == 30 else 0.0} for i in range(1, 31)]
    p1_ret = round(sum(h["return"] for h in p1_holdings) / 30, 6)
    p2_ret = round(sum(h["return"] for h in p2_holdings) / 30, 6)
    # Three leading cash quarters so the leg spans >1 year (compute_metrics needs >=1y for CAGR) and exercises cash rows
    cash_dates = ((date(2019, 7, 1), date(2019, 10, 1)),
                  (date(2019, 10, 1), date(2020, 1, 1)),
                  (date(2020, 1, 1), R1))
    pdata = [
        {"rebalance_date": a.isoformat(), "exit_date": b.isoformat(), "portfolio_return": 0.0,
         "spy_return": 0.01, "stocks_held": 0, "screened": 0, "partial": False,
         "holdings": "CASH (0 passed, need 10)"}
        for a, b in cash_dates
    ] + [
        {"rebalance_date": R1.isoformat(), "exit_date": R2.isoformat(), "portfolio_return": p1_ret,
         "spy_return": 0.01, "stocks_held": 30, "screened": 30, "partial": False,
         "holdings": ",".join(h["symbol"] for h in p1_holdings), "holdings_full": p1_holdings},
        {"rebalance_date": R2.isoformat(), "exit_date": END.isoformat(), "portfolio_return": p2_ret,
         "spy_return": 0.005, "stocks_held": 30, "screened": 30, "partial": True, "fraction": 0.48913,
         "holdings": ",".join(h["symbol"] for h in p2_holdings), "holdings_full": p2_holdings},
    ]
    res_stub = {"universe": EX, "frequency": "quarterly", "end_date": END.isoformat(),
                "data_checks": {"mode": "uncapped"}, "period_data": pdata}
    c0, x0 = _cagr_excess(res_stub, _rows(res_stub), [p["portfolio_return"] for p in pdata])
    res_stub["portfolio"] = {"cagr": round(c0, 2)}
    res_stub["comparison"] = {"excess_cagr": round(x0, 2)}
    return src, res_stub, splits


def check_closed_day_units(mod):
    """Exact boundary checks for closed_days(): ratio, min_ref (19 vs 20), min_other (2 vs 3),
    span (15 vs 16 days), and benchmark exclusion."""
    out = []

    def run_case(day_counts, bench_days=()):
        con = duckdb.connect(":memory:")
        con.execute("SET threads=1")
        con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, "
                    "close DOUBLE, high DOUBLE, volume DOUBLE)")
        rows = []
        base_d = date(2020, 6, 1)
        for off, cnt in day_counts.items():
            ts = epoch((base_d + timedelta(days=off)).isoformat())
            for i in range(cnt):
                rows.append((f"S{i:02d}", ts, 10.0, 10.0, 10.0, 100.0))
            if off in bench_days:
                rows.append(("SPY", ts, 10.0, 10.0, 10.0, 100.0))
        con.executemany("INSERT INTO prices_cache VALUES (?, ?, ?, ?, ?, ?)", rows)
        got = mod.closed_days(con, exclude_symbols={"SPY"})
        con.close()
        return {round((ts - epoch(base_d.isoformat())) / 86400) for ts in got}

    # Exact ratio boundary: ref=20 -> tr=9 is closed (< 10), tr=10 is open (== 10)
    if run_case({0: 9, 1: 20, 2: 20, 3: 20}) != {0}:
        out.append("closed_days: tr=9 with ref=20 not closed")
    if run_case({0: 10, 1: 20, 2: 20, 3: 20}) != set():
        out.append("closed_days: tr=10 with ref=20 wrongly closed")
    # Benchmark exclusion: 9 equities + SPY on day 0 -> still closed when SPY is excluded
    if run_case({0: 9, 1: 20, 2: 20, 3: 20}, bench_days={0}) != {0}:
        out.append("closed_days: benchmark row counted toward equity traded count")
    # min_ref boundary: ref=19 skipped (< 20)
    if run_case({0: 2, 1: 19, 2: 19, 3: 19}) != set():
        out.append("closed_days: ref=19 not skipped")
    # min_other boundary: only 2 other dates skipped (< 3)
    if run_case({0: 2, 1: 25, 2: 25}) != set():
        out.append("closed_days: 2 other dates not skipped")
    # span boundary: other dates at +/-15 included -> closed; 2 dates at +/-15 + 1 at +16 -> skipped at span=15,
    # closed if span widened to 16
    if run_case({0: 2, 15: 25, -15: 25, 14: 25}) != {0}:
        out.append("closed_days: dates at +/-15 days not included")
    if run_case({0: 2, 15: 25, -15: 25, 16: 25}) != set():
        out.append("closed_days: date at +16 days wrongly included")
    return out


def check_lookback_clip(mod, bt):
    """ur-4 lookback_clip (GETY starts 2022-07-23): a split before its first own day is outside its clipped frame."""
    out = []
    reb = date(2023, 1, 1)
    start_d = date(2022, 7, 23)   # GETY's ur-4 lookback_clip start
    # Daily bars from 2022-02-01 through 2023-01-01; 0.5x step on 2022-05-01 (before start_d!)
    con = duckdb.connect(":memory:")
    con.execute("SET threads=1")
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, "
                "close DOUBLE, high DOUBLE, volume DOUBLE)")
    rows = []
    cur = date(2022, 2, 1)
    while cur <= reb:
        px = 100.0 if cur < date(2022, 5, 1) else 50.0
        rows.append(("GETY", epoch(cur.isoformat()), px, px, px, 1e6))
        cur += timedelta(days=1)
    con.executemany("INSERT INTO prices_cache VALUES (?, ?, ?, ?, ?, ?)", rows)
    ur = du.UniverseRules(bt.UNIVERSE_RULES)
    ur.sector_rows([{"symbol": "GETY", "non_ordinary": None, "cik": None}])
    clips = {s: ur.starts[s][0] for s in ur.clips}
    frames = mod.lookback_frames(con, [reb.isoformat()], ["GETY"], bt, clips=clips)
    con.close()
    fr = frames.get((reb.isoformat(), "GETY"))
    if fr is None:
        return ["lookback_clip: GETY frame missing"]
    if fr["frame_start"] < epoch(start_d.isoformat()):
        out.append(f"lookback_clip: GETY frame_start {mod.day_iso(fr['frame_start'])} precedes {start_d}")
    ev = {"step_epoch": epoch("2022-05-01")}
    if mod.in_lookback(ev, fr):
        out.append("lookback_clip: pre-listing split inside clipped frame")
    return out


def check_queries_and_main(mod, src, res, splits, bt, run_cli_checks=True):
    """Check splits_queries grouping under lowered MAX_SQL, SQL-injection refusal, --not-artifact and main()."""
    out = []
    # SQL-injection guard via split_check.sql_list
    for bad in ("BAD'SYM", "BAD;DROP"):
        try:
            mod.splits_queries([bad])
            out.append(f"splits_queries accepted unsafe symbol {bad}")
        except ValueError:
            pass

    syms = sorted(r[0] for r in src.execute(
        "SELECT DISTINCT symbol FROM stock_eod WHERE symbol NOT IN ('^NSEI', 'SPY')"
    ).fetchall())
    one = mod.splits_queries(syms)
    if len(one) != 1:
        out.append(f"splits_queries: default limit gave {len(one)} queries, want 1")
    lone = max(len(mod.splits_queries([s])[0]) for s in syms)
    top = len(one[0])
    if len(mod.splits_queries(syms, top)) != 1:
        out.append("splits_queries: limit equal to query length split it")
    groups = mod.splits_queries(syms, lone)
    if len(groups) < 3 or any(len(q) > lone for q in groups):
        out.append(f"splits_queries: bad grouping at limit {lone}: {len(groups)} groups")
    if any(sum(f"'{s}'" in q for q in groups) != 1 for s in syms):
        out.append("splits_queries: symbol missing or duplicated across groups")
    try:
        mod.splits_queries(syms, lone - 1)
        out.append("splits_queries: symbol over limit accepted")
    except ValueError:
        pass
    if not run_cli_checks:
        return out

    # End-to-end main() via FakeClient (default MAX_SQL, lowered MAX_SQL, --not-artifact, unmatched key)
    def run_cli(flags=(), max_sql=None):
        client = tdc.FakeClient(src)
        keep = mod.MAX_SQL
        if max_sql is not None:
            mod.MAX_SQL = max_sql
        try:
            with fake_cr_client(client), tempfile.TemporaryDirectory() as tmp:
                res_path = os.path.join(tmp, "returns_NSE.json")
                out_path = os.path.join(tmp, "out.json")
                with open(res_path, "w") as fh:
                    json.dump(res, fh)
                buf = io.StringIO()
                try:
                    with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(io.StringIO()):
                        mod.main([res_path, "--topic", "52-week-high", "--json", out_path] + list(flags))
                except SystemExit as e:
                    return None, e.code, buf.getvalue(), client.sqls
                return json.load(open(out_path)), None, buf.getvalue(), client.sqls
        finally:
            mod.MAX_SQL = keep

    base, code, stdout, _ = run_cli()
    if code is not None or base is None:
        return out + [f"main() exited {code} on base fixture"]
    leg_base = base["legs"][EX]
    if "OVER THE BAR:" not in stdout:
        out.append("report_lines: missing OVER THE BAR line")

    # Lowered MAX_SQL must send grouped splits queries and produce the identical leg record
    grouped_rec, gcode, _, gsqls = run_cli(max_sql=lone)
    if gcode is not None or grouped_rec is None:
        out.append(f"main() exited {gcode} with lowered MAX_SQL")
    else:
        split_sqls = [q for q in gsqls if "FROM splits_calendar" in q]
        if len(split_sqls) != len(groups):
            out.append(f"main() sent {len(split_sqls)} splits queries at limit {lone}, want {len(groups)}")
        strip = lambda d: {k: v for k, v in d.items() if k != "file"}
        if strip(grouped_rec["legs"][EX]) != strip(leg_base):
            out.append("main() record changed when splits_calendar queries went in groups")

    # --not-artifact on CAL_UNABS removes it from confirmed calendar_unabsorbed & all, keeps every_candidate
    cal_key = f"CAL_UNABS:{(R1 + timedelta(days=-30)).isoformat()}"
    na_rec, ncode, na_out, _ = run_cli(flags=["--not-artifact", cal_key])
    if ncode is not None or na_rec is None:
        out.append(f"main() --not-artifact exited {ncode}")
    else:
        leg_na = na_rec["legs"][EX]
        if leg_na["not_artifact"] != [cal_key]:
            out.append(f"not_artifact recorded {leg_na['not_artifact']}, want {[cal_key]}")
        if leg_na["every_candidate"] != leg_base["every_candidate"]:
            out.append("every_candidate changed under --not-artifact")
        if leg_na["arms"]["calendar_unabsorbed"]["d_excess"] == leg_base["arms"]["calendar_unabsorbed"]["d_excess"]:
            out.append("--not-artifact did not change confirmed calendar_unabsorbed d_excess")
        if "no change, a person's call:" not in na_out:
            out.append("report_lines: missing no-change line under --not-artifact")

    # Unmatched --not-artifact key refused with exit code 2
    _, ucode, _, _ = run_cli(flags=["--not-artifact", "NO_SUCH:2020-01-01"])
    if ucode != 2:
        out.append(f"unmatched --not-artifact exited {ucode}, want 2")

    return out


def check_bar_boundary(mod, con, res, splits, bt, rules):
    """Exact BAR boundary: abs(d_excess) == BAR must be over the bar."""
    leg = mod.scan_leg(res, con, splits, bt, [EX], rules=rules)
    dx = abs(leg["arms"]["step_adj_flat"]["d_excess"])
    if dx <= 0:
        return ["bar boundary: step_adj_flat d_excess is zero"]
    keep = mod.BAR
    try:
        mod.BAR = dx
        at_bar = mod.scan_leg(res, con, splits, bt, [EX], rules=rules)
        mod.BAR = dx + 1e-4
        under = mod.scan_leg(res, con, splits, bt, [EX], rules=rules)
    finally:
        mod.BAR = keep
    out = []
    if not any(o.startswith("step_adj_flat ") for o in at_bar["over_bar"]):
        out.append(f"d_excess == BAR ({dx}) not marked over the bar")
    if any(o.startswith("step_adj_flat ") for o in under["over_bar"]):
        out.append(f"d_excess < BAR wrongly marked over the bar")
    return out


def check_lookback_and_rebuild_units(mod):
    """Exact boundary checks for in_lookback (strictly after frame_start, inclusive of signal_epoch) and
    rebuilt_ratio (reverse split pf=2.0 scales bars strictly before step_epoch, never step_epoch itself)."""
    out = []
    fr = {"frame_start": 100, "signal_epoch": 200, "close": 100.0}
    if mod.in_lookback({"step_epoch": 100}, fr):
        out.append("in_lookback included step_epoch == frame_start")
    if not mod.in_lookback({"step_epoch": 101}, fr):
        out.append("in_lookback excluded step_epoch > frame_start")
    if not mod.in_lookback({"step_epoch": 200}, fr):
        out.append("in_lookback excluded step_epoch == signal_epoch")
    if mod.in_lookback({"step_epoch": 201}, fr):
        out.append("in_lookback included step_epoch > signal_epoch")
    # Reverse split (pf=2.0) at ts=150: pre-step high 50 -> 100, step bar high 100 must NOT be doubled to 200
    highs = [(100, 50.0), (149, 50.0), (150, 100.0), (200, 100.0)]
    got = mod.rebuilt_ratio(highs, fr, [{"step_epoch": 150, "pf_use": 2.0}])
    if got is None or abs(got - 1.0) > 1e-9:
        out.append(f"rebuilt_ratio on reverse split gave {got}, want 1.0 (must scale only ts < step_epoch)")
    return out


def failures(src, cached_fixture=None, cached_con=None, cached_bt=None, run_cli_checks=True):
    """Run every check on `lookback_split_scan.py` source text `src`. Returns list of failure messages."""
    try:
        mod = load_mod(src)
        bt = cached_bt if cached_bt is not None else mod.load_topic("52-week-high", root=ROOT)
    except Exception as e:
        return [f"error: {type(e).__name__}: {e}"]

    out = []
    try:
        out += check_closed_day_units(mod)
        out += check_lookback_and_rebuild_units(mod)
        out += check_lookback_clip(mod, bt)

        if cached_fixture is None:
            src_db, res, splits = build_fixture()
        else:
            src_db, res, splits = cached_fixture

        rules = bt.leg_rules([EX], data_checks="uncapped", full_holdings=False)
        own_con = cached_con is None
        if own_con:
            client = tdc.FakeClient(src_db)
            win = du.RunWindow(end_date=END, requested=END.isoformat())
            rebal_dates = [date.fromisoformat(p["rebalance_date"]) for p in res["period_data"]] + [END]
            with contextlib.redirect_stdout(io.StringIO()):
                con = bt.fetch_data_via_api(client, [EX], rebal_dates, verbose=False,
                                            mktcap_min=rules["mktcap_min"], dc=rules["dc"], ur=rules["ur"],
                                            win=win, lag=rules["lag"])
        else:
            con = cached_con
        try:
            # 0. Verify topic screen_stocks top_n parameter (default=MAX_STOCKS, int, and None=full ranking)
            if len(bt.screen_stocks(con, R1, rules["mktcap_min"], dc=rules["dc"], ur=rules["ur"])) != bt.MAX_STOCKS:
                out.append("screen_stocks default did not return MAX_STOCKS")
            if len(bt.screen_stocks(con, R1, rules["mktcap_min"], dc=rules["dc"], ur=rules["ur"], top_n=5)) != 5:
                out.append("screen_stocks(top_n=5) did not return 5")
            if len(bt.screen_stocks(con, R1, rules["mktcap_min"], dc=rules["dc"], ur=rules["ur"], top_n=None)) <= bt.MAX_STOCKS:
                out.append("screen_stocks(top_n=None) did not return full ranking past MAX_STOCKS")

            leg = mod.scan_leg(res, con, splits, bt, [EX], rules=rules)

            # 1. Closed days & gate
            if leg["closed_days"] != len(CLOSED_OFFSETS):
                out.append(f"closed_days {leg['closed_days']}, want {len(CLOSED_OFFSETS)}")
            if leg["gate_bad"]:
                out.append(f"gate_bad non-empty: {leg['gate_bad']}")

            # Verify gate_bad detects a missing booked symbol
            bad_res = json.loads(json.dumps(res))
            bad_res["period_data"][3]["holdings_full"].append({"symbol": "MISSING_SYM", "return": 0.0})
            bad_leg = mod.scan_leg(bad_res, con, splits, bt, [EX], rules=rules)
            if not bad_leg["gate_bad"] or "MISSING_SYM" not in bad_leg["gate_bad"][0]["missing"]:
                out.append("gate_bad missed a booked symbol outside top N")

            # 2. Calendar verdicts
            want_v = {"unabsorbed": 3, "unabsorbed, off date": 1, "absorbed": 2,
                      "close only": 1, "untestable": 3, "ambiguous": 1}
            if leg["verdicts"] != want_v:
                out.append(f"verdicts {leg['verdicts']}, want {want_v}")

            # 3. Quarter P1 and P2 entering sets per arm (indices 3 and 4 after 3 leading cash quarters)
            q1, q2 = leg["quarters"][3], leg["quarters"][4]
            want_q1 = {
                "calendar_unabsorbed": ["CAL_OFF3", "CAL_SMALL_CLEAR", "CAL_UNABS", "TIE_ENTER"],
                "calendar_ambiguous": ["CAL_AMB"],
                "step_adj_flat": ["STEP_FLAT"],
                "step_adj_too": ["ON_SIG_BAR", "PENNY_ENTER", "STEP_FAR_CAL"],
                "all": ["CAL_OFF3", "CAL_SMALL_CLEAR", "CAL_UNABS", "ON_SIG_BAR", "PENNY_ENTER",
                        "STEP_FAR_CAL", "STEP_FLAT", "TIE_ENTER"],
            }
            for arm, want_ent in want_q1.items():
                got_ent = (q1.get(arm) or {}).get("enter", [])
                if got_ent != want_ent:
                    out.append(f"P1 {arm} enter {got_ent}, want {want_ent}")

            # Verify STEP_REV6 (2 steps) and STEP_UDU (1 step) were detected while STEP_REV / CLOSED_SPIKE /
            # STEP_NONROUND / STEP_HIGH_FLAT / STEP_NEAR_CAL / BEFORE_FRAME / ON_FRAME_START produced no P1 enter
            # Also check exact event counts per arm:
            #   step_adj_too: STEP_TOO(1) + STEP_FAR_CAL(1) + STEP_REV6(2) + STEP_UDU(1) +
            #                 BEFORE_FRAME(1) + ON_FRAME_START(1) + ON_SIG_BAR(1) + PENNY_ENTER(1) = 9
            if leg["events"]["step_adj_too"] != 9:
                out.append(f"step_adj_too event count {leg['events']['step_adj_too']}, want 9")
            if leg["events"]["step_adj_flat"] != 1:
                out.append(f"step_adj_flat event count {leg['events']['step_adj_flat']}, want 1")

            # Verify no return cap (+250% on CAL_UNABS) and MIN_ENTRY_PRICE drop (PENNY_ENTER priced as None)
            p1_cal = (q1.get("calendar_unabsorbed") or {}).get("priced", {}).get("enter", {})
            if p1_cal.get("CAL_UNABS") != 2.5:
                out.append(f"CAL_UNABS return {p1_cal.get('CAL_UNABS')}, want 2.5 (no 200% cap)")
            p1_too = (q1.get("step_adj_too") or {}).get("priced", {}).get("enter", {})
            if "PENNY_ENTER" not in p1_too or p1_too.get("PENNY_ENTER") is not None:
                out.append(f"PENNY_ENTER priced as {p1_too.get('PENNY_ENTER')}, want None (< MIN_ENTRY_PRICE)")

            # 4. P2 partial-period exit pricing on STEP_TOO (END = 65/50 - 1 = +0.30, NOT END+1 = +1.40)
            if (q2.get("step_adj_too") or {}).get("enter") != ["STEP_TOO"]:
                out.append(f"P2 step_adj_too enter {(q2.get('step_adj_too') or {}).get('enter')}, want ['STEP_TOO']")
            else:
                st_ret = q2["step_adj_too"]["priced"]["enter"].get("STEP_TOO")
                if st_ret != 0.3:
                    out.append(f"P2 STEP_TOO partial exit return {st_ret}, want 0.3 (exit offset 0)")

            # 5. Hand-verified d_excess for step_adj_flat (P1: STEP_FLAT +0.40 replaces K30 +0.10 -> +0.30/30=+0.01)
            base_rets = [p["portfolio_return"] for p in res["period_data"]]
            flat_rets = list(base_rets)
            flat_rets[3] += (0.40 - 0.10) / 30
            _, x0 = _cagr_excess(res, _rows(res), base_rets)
            _, x_flat = _cagr_excess(res, _rows(res), flat_rets)
            want_dx_flat = round(x_flat - x0, 4)
            if leg["arms"]["step_adj_flat"]["d_excess"] != want_dx_flat:
                out.append(f"step_adj_flat d_excess {leg['arms']['step_adj_flat']['d_excess']}, want {want_dx_flat}")
            if leg["verdict"] != "over the bar":
                out.append(f"verdict {leg['verdict']}, want over the bar")

            # Also verify --not-artifact directly on scan_leg (fast, runs for every mutant)
            cal_key = f"CAL_UNABS:{(R1 + timedelta(days=-30)).isoformat()}"
            leg_na = mod.scan_leg(res, con, splits, bt, [EX], rules=rules, not_artifact=[cal_key])
            if leg_na["not_artifact"] != [cal_key]:
                out.append(f"scan_leg not_artifact {leg_na['not_artifact']}, want {[cal_key]}")
            if leg_na["every_candidate"] != leg["every_candidate"]:
                out.append("scan_leg every_candidate changed under not_artifact")
            if leg_na["arms"]["calendar_unabsorbed"]["d_excess"] == leg["arms"]["calendar_unabsorbed"]["d_excess"]:
                out.append("scan_leg not_artifact did not change confirmed calendar_unabsorbed d_excess")

            out += check_bar_boundary(mod, con, res, splits, bt, rules)
        finally:
            if own_con:
                con.close()

        out += check_queries_and_main(mod, src_db, res, splits, bt, run_cli_checks=run_cli_checks)
    except Exception as e:
        return [f"error: {type(e).__name__}: {e}"]
    return out


MUTANTS = {
    "closed_day ratio inclusive (<=)": [("AND a.tr < {CLOSED_RATIO} * median(b.tr)",
                                         "AND a.tr <= {CLOSED_RATIO} * median(b.tr)")],
    "closed_day min_ref lowered": [("AND median(b.tr) >= {CLOSED_MIN_REF}",
                                    "AND median(b.tr) >= {CLOSED_MIN_REF - 1}")],
    "closed_day min_other lowered": [("HAVING COUNT(b.trade_epoch) >= {CLOSED_MIN_OTHER}",
                                      "HAVING COUNT(b.trade_epoch) >= {CLOSED_MIN_OTHER - 1}")],
    "closed_day span widened": [("CLOSED_SPAN_DAYS = 15", "CLOSED_SPAN_DAYS = 16")],
    "closed_day span narrowed": [("CLOSED_SPAN_DAYS = 15", "CLOSED_SPAN_DAYS = 14")],
    "closed_day keeps benchmarks": [("WHERE {keep}", "WHERE TRUE")],
    "closed days ignored in scan_leg": [("closed = closed_days(con, exclude_symbols=bench)", "closed = set()")],
    "min_pf_log lowered": [("MIN_PF_LOG = 0.05", "MIN_PF_LOG = 0.03")],
    "clear_pf_log lowered": [("CLEAR_PF_LOG = 0.18", "CLEAR_PF_LOG = 0.08")],
    "step_tol widened": [("STEP_TOL = 0.1", "STEP_TOL = 0.8")],
    "round_tol widened": [("ROUND_TOL = 0.06", "ROUND_TOL = 0.30")],
    "off_date_bars narrowed": [("OFF_DATE_BARS = 3", "OFF_DATE_BARS = 2")],
    "off_date_bars widened": [("OFF_DATE_BARS = 3", "OFF_DATE_BARS = 4")],
    "close-only split treated as unabsorbed": [
        ('rec["verdict"] = "unabsorbed" if hwc else "close only"', 'rec["verdict"] = "unabsorbed"')],
    "small clear split treated as ambiguous": [
        ("if (lp >= CLEAR_PF_LOG and (step or drift)) or (step and drift):",
         "if lp >= CLEAR_PF_LOG and (step or drift):")],
    "reversal window widened to 6": [("min(i + 1 + REVERSAL_BARS, len(seq))",
                                      "min(i + 1 + REVERSAL_BARS + 1, len(seq))")],
    "reversal window narrowed to 4": [("min(i + 1 + REVERSAL_BARS, len(seq))",
                                       "min(i + 1 + REVERSAL_BARS - 1, len(seq))")],
    "reversal partner not netted": [("if partner is not None:\n                    netted.add(partner)",
                                     "if partner is not None:\n                    pass")],
    "split_days narrowed to 2": [("abs(ts - x) <= SPLIT_DAYS * 86400",
                                  "abs(ts - x) <= (SPLIT_DAYS - 1) * 86400")],
    "split_days widened to 4": [("abs(ts - x) <= SPLIT_DAYS * 86400",
                                 "abs(ts - x) <= (SPLIT_DAYS + 1) * 86400")],
    "step_adj_flat and step_adj_too merged": [
        ('"step_adj_flat": [dict(t, pf_use=t["fix_pf"]) for t in steps if t["adj_flat"]],',
         '"step_adj_flat": [],')],
    "all arm includes calendar_ambiguous": [
        ('ALL_ARMS = ("calendar_unabsorbed", "step_adj_flat", "step_adj_too")',
         'ALL_ARMS = ("calendar_unabsorbed", "calendar_ambiguous", "step_adj_flat", "step_adj_too")')],
    "in_lookback includes frame_start": [('frame["frame_start"] < ev["step_epoch"]',
                                          'frame["frame_start"] <= ev["step_epoch"]')],
    "in_lookback excludes signal_epoch": [('ev["step_epoch"] <= frame["signal_epoch"]',
                                           'ev["step_epoch"] < frame["signal_epoch"]')],
    "lookback_clip ignored": [("AND {clip_sql}", "AND TRUE")],
    "rebuilt_ratio divides step on step_epoch itself": [("if ts < ev[\"step_epoch\"]:",
                                                         "if ts <= ev[\"step_epoch\"]:")],
    "tie-break drops marketCap": [
        ("key=lambda t: (-new.get(t[0], t[2]), -(t[1] if t[1] is not None else -math.inf), t[0]),",
         "key=lambda t: (-new.get(t[0], t[2]), t[0]),")],
    "price_entry applies 200% cap": [
        ("return xp / ep - 1.0", "r = xp / ep - 1.0\n    return None if r > 2.0 else r")],
    "price_entry ignores MIN_ENTRY_PRICE": [
        ("if not entry_usable(ep, min_entry_price) or xp is None or xp <= 0:",
         "if ep is None or ep <= 0 or xp is None or xp <= 0:")],
    "partial period uses next-day exit": [
        ('x_off = 0 if p.get("partial") else win.exit_offset(x_date, offset_days)',
         "x_off = offset_days")],
    "bar check strict (> BAR)": [("if abs(confirmed_arms[arm][\"d_excess\"]) >= BAR]",
                                  "if abs(confirmed_arms[arm][\"d_excess\"]) > BAR]")],
    "not_artifact ignored in _eval_arms": [
        ('if e["key"] not in excl:', "if True:")],
    "every_candidate overwritten with confirmed": [
        ('"every_candidate": every_arms,', '"every_candidate": confirmed_arms,')],
    "unmatched --not-artifact accepted": [("    if unmatched:\n", "    if False:\n")],
    "gate_bad skipped": [("if listed and not listed <= top_set:", "if False:")],
    "splits_queries ignores MAX_SQL": [("return [g[0] for g in grouped([(s,) for s in syms], build, max_len or MAX_SQL)]",
                                        "return [build([(s,) for s in syms])[0]]")],
}


CLI_MUTANTS = {"unmatched --not-artifact accepted"}


def main():
    if not os.path.exists(PATH):
        print(f"test_lookback_split_scan: FAIL ({PATH} does not exist)")
        sys.exit(1)
    with open(PATH) as fh:
        src = fh.read()
    fixture = build_fixture()
    src_db, res, _ = fixture
    mod0 = load_mod(src)
    bt0 = mod0.load_topic("52-week-high", root=ROOT)
    rules0 = bt0.leg_rules([EX], data_checks="uncapped", full_holdings=False)
    win0 = du.RunWindow(end_date=END, requested=END.isoformat())
    rebal_dates = [date.fromisoformat(p["rebalance_date"]) for p in res["period_data"]] + [END]
    with contextlib.redirect_stdout(io.StringIO()):
        con0 = bt0.fetch_data_via_api(tdc.FakeClient(src_db), [EX], rebal_dates, verbose=False,
                                      mktcap_min=rules0["mktcap_min"], dc=rules0["dc"], ur=rules0["ur"],
                                      win=win0, lag=rules0["lag"])
    con0.execute("SET threads=1")
    try:
        base = failures(src, cached_fixture=fixture, cached_con=con0, cached_bt=bt0, run_cli_checks=True)
        if base:
            print("test_lookback_split_scan: FAIL")
            for f in base:
                print("  ", f)
            sys.exit(1)
        survived, broken = [], []
        for name, edits in MUTANTS.items():
            m = src
            for old, new in edits:
                if src.count(old) != 1:
                    print(f"test_lookback_split_scan: FAIL (mutant anchor not unique: {name})")
                    sys.exit(1)
                m = m.replace(old, new)
            got = failures(m, cached_fixture=fixture, cached_con=con0, cached_bt=bt0,
                           run_cli_checks=(name in CLI_MUTANTS))
            if not got:
                survived.append(name)
            elif all(f.startswith("error:") for f in got):
                broken.append((name, got))
    finally:
        con0.close()
    if survived or broken:
        print("test_lookback_split_scan: FAIL (mutants survived:", survived, "; mutants that only raised:", broken, ")")
        sys.exit(1)
    print(f"test_lookback_split_scan: PASS (5-quarter NSE fixture through 52-week-high fetch & screen; "
          f"closed-day boundaries; lookback_clip; main() & grouping; {len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
