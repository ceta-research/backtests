#!/usr/bin/env python3
"""Offline check of scripts/lookback_split_scan.py on synthetic bars through 52-week-high's own fetch and screen
(no network).

Covers:
  - A 5-quarter NSE leg (3 leading cash quarters, P1 full 2020-04-01..2020-07-01, P2 partial
    2020-07-01..2020-08-15) run through 52-week-high's own fetch_data_via_api and screen_stocks(..., top_n=None):
      * calendar_unabsorbed (on-date 2:1 with +250% return proving no 200% cap, off-date 5:2 at 3 bars vs 4 bars,
        small 11:10 with flat adjClose, large 5:4 with marginal on-date drop followed by exact 0.8x off-date step,
        weekend-spanning off-date 2:1 deduplicated across calendar and uncalendared, repeated calendar rows for
        one step deduplicated, exact cap tie-break win and 0.95 float-tie loss);
      * calendar_ambiguous (small 11:10 where close/high/adj all step);
      * absorbed, close-only, and untestable (|ln pf| <= 0.05) calendar rows;
      * step_adj_flat and step_adj_too (including adj_flat boundary at 0.92 vs 0.85, non-round ignored, flat-high
        ignored, SPLIT_DAYS 3 vs 4 days, exact & approximate reversals around REVERSAL_TOL 0.25, 5 vs 6 bars,
        partner netting and UDU triple, closed-day 6-day block excluded);
      * lookback boundaries (before frame_start, on frame_start, on signal_epoch) and partial-period exit offset 0;
      * shrunk-book pricing with an unpriced (< MIN_ENTRY_PRICE) entrant verified by hand.
  - Unit & integration checks for:
      * closed_days exact boundaries (ratio, min_ref 19/20, min_other 2/3, span 15/16, benchmark exclusion);
      * ur-4 lookback_clip (GETY), same-day duplicates and the frame bounds for topics without a daily rule;
      * no-holdings_full fallback reconstructing booked LTP fills and hand-rebuilt returns;
      * baseline mismatch: already-booked entrant with unbooked departure never double-counted;
      * cash <-> invested transitions under MIN_STOCKS entry buyability (both directions);
      * unrounded BAR comparison on positive and negative values just below, equal to, and above BAR;
      * iterative --not-artifact exclusion for competing candidates, unmatched-key exit 2, preset exchange resolution
        (lag_rule.markets and EXCHANGE_PRESETS), splits_queries grouping under MAX_SQL, SQL-injection refusal,
        and main() end-to-end via FakeClient.
  - Must-fail mutants covering every threshold and rule.

Usage:
    python3 scripts/test_lookback_split_scan.py [repo root]
"""
import contextlib
import io
import json
import math
import os
import sys
import tempfile
import types
from datetime import date, timedelta

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PATH = os.path.join(ROOT, "scripts", "lookback_split_scan.py")
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]

import data_utils as du   # noqa: E402
from bulk_rows import insert_rows   # noqa: E402
from factor_review import _cagr_excess, _rows   # noqa: E402
from split_check import BAR, epoch   # noqa: E402
import test_data_checks as tdc   # noqa: E402
from test_split_check import fake_cr_client   # noqa: E402
import test_52wh_selection as t52   # noqa: E402

R1 = date(2020, 4, 1)
R2 = date(2020, 7, 1)
END = date(2020, 8, 15)
EX = "NSE"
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
    """Build (src DuckDB, results dict, split_rows) for the 5-quarter synthetic NSE leg."""
    end_off = (END - R1).days + 2   # 138 (includes END+1 = 137, END+2 = 138)
    r2_off = (R2 - R1).days         # 91
    p2_end_off = (END - R1).days    # 136 (END itself)
    normal_start = -270             # >252 bars before R1 so every open day has 40+ stocks (only CLOSED_OFFSETS closed)

    def make_line(bars, cap=1e11, isin=None):
        rows = [(k, *v) for k, v in bars.items()]
        return {"bars": rows, "filings": [(FY19, cap)], "isin": isin, "at": R1, "filed": [], "profile": {}}

    uni = {}
    # Base 30 stocks + K31: K01..K18 at 1.0, K19..K30 at 0.95 (caps 61e9..50e9), K31 at 0.88.
    for i in range(1, 32):
        sym = f"K{i:02d}"
        skip = () if i <= 2 else CLOSED_OFFSETS
        b = _span_bars(normal_start, end_off, px=100.0, skip=skip)
        if 19 <= i <= 30:
            if i == 30:
                # Give K30 an unabsorbed 2:1 split at -100 followed by a smooth recovery (50 -> 75 -> 100 at -80/-79,
                # each < 1.8x so no uncalendared step) so its post-split high (100) dominates and rebuilding leaves
                # K30's ratio unchanged at 0.95 (tests that unchanged hits on a displaced name are excluded).
                b = _apply_from(b, -100, 0.5, 0.5, 0.5, end_off=-81)
                b = _apply_from(b, -80, 0.75, 0.75, 0.75, end_off=-80)
                b = _apply_from(b, r2_off + 1, adj_mul=1.10)
                b = _apply_from(b, p2_end_off, adj_mul=115.5 / 110.0)
                b[p2_end_off + 1][0] = 140.0
            b[0][1] = 95.0
            b[r2_off][1] = 95.0
        elif i == 31:
            b[0][1] = 88.0
            b[r2_off][1] = 88.0
        cap = (100 - i) * 1e9 if i <= 18 else (80 - i) * 1e9
        uni[sym] = make_line(b, cap=cap)

    splits = [{"symbol": "K30", "date": (R1 + timedelta(days=-100)).isoformat(), "numerator": 2, "denominator": 1}]
    d_at = lambda off: (R1 + timedelta(days=off)).isoformat()

    # 1. CAL_UNABS: on-date 2:1 unabsorbed split at -30; enters P1 top 30; +250% return (no 200% cap)
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -30, 0.5, 0.5, 0.5)
    b = _apply_from(b, r2_off + 1, adj_mul=3.5)   # 50 -> 175 (+250% in P1)
    b[r2_off][1] = 40.0
    uni["CAL_UNABS"] = make_line(b, cap=80e9)
    splits.append({"symbol": "CAL_UNABS", "date": d_at(-30), "numerator": 2, "denominator": 1})

    # 2. CAL_OFF3: 5:2 split row (pf=0.4, non-round) on -50, actual step 3 bars later (-47)
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -47, 0.4, 0.4, 0.4)
    b = _apply_from(b, r2_off + 1, adj_mul=1.2)
    b[r2_off][1] = 30.0
    uni["CAL_OFF3"] = make_line(b, cap=79e9)
    splits.append({"symbol": "CAL_OFF3", "date": d_at(-50), "numerator": 5, "denominator": 2})

    # 3. CAL_OFF4: same 5:2 split row on -50, step 4 bars later (-46, past OFF_DATE_BARS=3) -> absorbed
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -46, 0.4, 0.4, 0.4)
    b[r2_off][1] = 30.0
    uni["CAL_OFF4"] = make_line(b, cap=78e9)
    splits.append({"symbol": "CAL_OFF4", "date": d_at(-50), "numerator": 5, "denominator": 2})

    # 4. CAL_ABS: absorbed 2:1 split at -40
    b = _span_bars(normal_start, end_off, px=80.0, skip=CLOSED_OFFSETS)
    b[-60][2] = 100.0
    b[r2_off - 10][2] = 100.0
    uni["CAL_ABS"] = make_line(b, cap=77e9)
    splits.append({"symbol": "CAL_ABS", "date": d_at(-40), "numerator": 2, "denominator": 1})

    # 5. CAL_CLOSE_ONLY: 2:1 split at -40, close halves, high stays 100 -> close only
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -40, 0.5, 0.5, 1.0)
    uni["CAL_CLOSE_ONLY"] = make_line(b, cap=76e9)
    splits.append({"symbol": "CAL_CLOSE_ONLY", "date": d_at(-40), "numerator": 2, "denominator": 1})

    # 6. CAL_NEAR1: 104:100 split (|ln pf| = 0.039 <= 0.05) -> untestable
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -40, 100 / 104, 100 / 104, 100 / 104)
    b[0][1] = 84.0
    b[r2_off][1] = 84.0
    uni["CAL_NEAR1"] = make_line(b, cap=75e9)
    splits.append({"symbol": "CAL_NEAR1", "date": d_at(-40), "numerator": 104, "denominator": 100})

    # 7. CAL_AMB: small 11:10 split (pf=10/11, |ln pf|=0.0953 < 0.18), close/high/adj all step -> ambiguous
    pf_11 = 10.0 / 11.0
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -35, pf_11, pf_11, pf_11)
    b[0][1] = 88.2              # raw 0.882 (< 0.95), rebuilt 88.2 / (100 * 10/11) = 0.9702 (> 0.95!)
    b = _apply_from(b, r2_off + 1, adj_mul=1.2)
    b[r2_off][1] = 70.0
    uni["CAL_AMB"] = make_line(b, cap=74e9)
    splits.append({"symbol": "CAL_AMB", "date": d_at(-35), "numerator": 11, "denominator": 10})

    # 8. CAL_SMALL_CLEAR: small 11:10 split where close/high step and adjClose stays flat -> unabsorbed
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -35, 1.0, pf_11, pf_11)
    b[0][1] = 88.2              # raw 0.882, rebuilt 0.9702 -> enters in calendar_unabsorbed & all
    b = _apply_from(b, r2_off + 1, adj_mul=1.3)
    b[r2_off][1] = 70.0
    uni["CAL_SMALL_CLEAR"] = make_line(b, cap=73.5e9)
    splits.append({"symbol": "CAL_SMALL_CLEAR", "date": d_at(-35), "numerator": 11, "denominator": 10})

    # 9a. CAL_LARGE_AMB: large 5:4 split (pf=0.8) with marginal -11% drop on calendar day (-42) and NO off-date step:
    #     must classify as absorbed (large splits are never ambiguous).
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -42, 0.89, 0.89, 0.89)
    b[0][1] = 75.0
    b[r2_off][1] = 50.0
    uni["CAL_LARGE_AMB"] = make_line(b, cap=73.3e9)
    splits.append({"symbol": "CAL_LARGE_AMB", "date": d_at(-42), "numerator": 5, "denominator": 4})

    # 9b. CAL_LARGE_OFF: large 5:4 split (pf=0.8) with close-only drop on calendar day (-42, cs=='clear', hwc==False)
    #     followed by exact 0.8x close+high step on next bar (-41): must classify as unabsorbed, off date!
    b = _span_bars(normal_start, end_off, skip=CLOSED_OFFSETS)
    b = _apply_from(b, -42, 1.0, 0.8, 1.0, end_off=-42)     # close-only on -42 -> cs=='clear', hwc==False
    b = _apply_from(b, -41, 0.64, 0.64, 0.8)                 # -42->-41: close 0.8->0.64 (0.8x), high 1.0->0.8 (0.8x)!
    b[0][1] = 64.0 * 0.80       # stays below 0.95 cut
    b[r2_off][1] = 40.0
    uni["CAL_LARGE_OFF"] = make_line(b, cap=73.2e9)
    splits.append({"symbol": "CAL_LARGE_OFF", "date": d_at(-42), "numerator": 5, "denominator": 4})

    # 10a. CAL_WKND_DEDUP: round-ratio 2:1 step at -55 with ONLY ONE calendar row at -50 (5 calendar days = 3 trading
    #      bars away across omitted weekend -53,-52): SPLIT_DAYS (3d) doesn't cover it, so matched_steps MUST suppress
    #      the uncalendared duplicate! Once rebuilt: 41.665/50 = 0.8333 (<0.95); twice rebuilt would exceed 1.0!
    wknd_skip = CLOSED_OFFSETS | {-53, -52}
    b = _apply_from(_span_bars(normal_start, end_off, skip=wknd_skip), -55, 0.5, 0.5, 0.5)
    b[0][1] = 41.665
    b[r2_off][1] = 30.0
    uni["CAL_WKND_DEDUP"] = make_line(b, cap=73.1e9)
    splits.append({"symbol": "CAL_WKND_DEDUP", "date": d_at(-50), "numerator": 2, "denominator": 1})

    # 10b. CAL_DUP_ROW: two repeated calendar rows (-54 and -55) matching the same step at -55 -> deduped to 1 event!
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -55, 0.5, 0.5, 0.5)
    b[0][1] = 41.665
    b[r2_off][1] = 30.0
    uni["CAL_DUP_ROW"] = make_line(b, cap=73.05e9)
    splits.append({"symbol": "CAL_DUP_ROW", "date": d_at(-55), "numerator": 2, "denominator": 1})
    splits.append({"symbol": "CAL_DUP_ROW", "date": d_at(-54), "numerator": 2, "denominator": 1})

    # 11. STEP_FLAT: uncalendared 0.5x close/high step at -25 with adjClose=0.92 (|ln 0.92|=0.083 < 0.1 -> adj_flat)
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -25, 0.92, 0.5, 0.5)
    b = _apply_from(b, r2_off + 1, adj_mul=1.4)   # +40% in P1
    b[r2_off][1] = 35.0
    uni["STEP_FLAT"] = make_line(b, cap=73e9)

    # 12. STEP_TOO: uncalendared 0.5x close/high step at +20 with adjClose=0.85 (|ln 0.85|=0.163 >= 0.1 -> adj_too);
    #     partial exit on END
    b = _span_bars(normal_start, end_off, skip=CLOSED_OFFSETS)
    b[0][1] = 80.0
    b = _apply_from(b, 20, 0.85, 0.5, 0.5)
    b = _apply_from(b, p2_end_off, adj_mul=1.3)   # +30% on END (offset 0)
    b = _apply_from(b, p2_end_off + 1, adj_mul=120.0 / 65.0)   # END+1 must NOT be read
    uni["STEP_TOO"] = make_line(b, cap=72.5e9)

    # 13. STEP_NONROUND: uncalendared 0.40x step (2.5x, non-round) -> ignored
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -25, 0.4, 0.4, 0.4)
    b[r2_off][1] = 30.0
    uni["STEP_NONROUND"] = make_line(b, cap=72e9)

    # 14. STEP_HIGH_FLAT: uncalendared 0.5x close step with flat high -> ignored
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -25, 0.5, 0.5, 1.0)
    b[r2_off][1] = 30.0
    uni["STEP_HIGH_FLAT"] = make_line(b, cap=71.5e9)

    # 15. STEP_NEAR_CAL (3 days from untestable row -> suppressed) vs STEP_FAR_CAL (4 days -> caught)
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -25, 0.5, 0.5, 0.5)
    b[r2_off][1] = 30.0
    uni["STEP_NEAR_CAL"] = make_line(b, cap=71e9)
    splits.append({"symbol": "STEP_NEAR_CAL", "date": d_at(-28), "numerator": 101, "denominator": 100})

    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -25, 0.5, 0.5, 0.5)
    b = _apply_from(b, r2_off + 1, adj_mul=1.1)   # +10% in P1
    b[r2_off][1] = 30.0
    uni["STEP_FAR_CAL"] = make_line(b, cap=70.5e9)
    splits.append({"symbol": "STEP_FAR_CAL", "date": d_at(-29), "numerator": 101, "denominator": 100})

    # 16. Reversals:
    #     - STEP_REV: 2x at -35, undone 5 bars later at -30 by ~0.5743x (|b+lc|=0.20*ln2 < 0.25*ln2 -> reverses;
    #       tests REVERSAL_BARS=5 and REVERSAL_TOL=0.25 lower bound).
    #     - STEP_REV_PAIR: 2x at -35, undone 3 bars later at -32 by 0.5x (BOTH >= STEP, 0.5x stays forever!)
    #       -> partner netting MUST drop the 0.5x partner too!
    #     - STEP_REV_OUT: 2x at -35, partially undone 3 bars later at -32 by 0.6156x (0.30*ln2 > 0.25*ln2)
    #       -> does NOT reverse (tests REVERSAL_TOL=0.25 upper bound).
    #     - STEP_REV6: 2x at -35, undone 6 bars later at -29 -> past REVERSAL_BARS=5, both steps kept.
    #     - STEP_UDU: 2x at -40, 0.5x at -37, 2x at -34 -> first two net out, third stands.
    rev_in = 2.0 ** (-0.80)
    rev_out = 2.0 ** (-0.70)
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -35, 2.0, 2.0, 2.0)
    b = _apply_from(b, -30, rev_in, rev_in, rev_in)
    b[0][1] = 80.0
    b[r2_off][1] = 80.0
    uni["STEP_REV"] = make_line(b, cap=70e9)

    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -35, 2.0, 2.0, 2.0, end_off=-33)
    b[0][1] = 80.0
    b[r2_off][1] = 80.0
    uni["STEP_REV_PAIR"] = make_line(b, cap=69.9e9)

    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -35, 2.0, 2.0, 2.0)
    b = _apply_from(b, -32, rev_out, rev_out, rev_out)
    b[0][1] = 80.0
    b[r2_off][1] = 80.0
    uni["STEP_REV_OUT"] = make_line(b, cap=69.8e9)

    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -35, 2.0, 2.0, 2.0, end_off=-30)
    b[0][1] = 80.0
    b[r2_off][1] = 50.0
    uni["STEP_REV6"] = make_line(b, cap=69.5e9)

    b = _span_bars(normal_start, end_off, skip=CLOSED_OFFSETS)
    b = _apply_from(b, -40, 2.0, 2.0, 2.0, end_off=-38)
    b = _apply_from(b, -34, 2.0, 2.0, 2.0)
    b[0][1] = 170.0
    b[r2_off][1] = 160.0
    uni["STEP_UDU"] = make_line(b, cap=69e9)

    # 17. CLOSED_SPIKE: bogus 0.5x across the 6 closed days (-20..-15), normal 100.0 on open days
    b = _span_bars(normal_start, end_off, px=100.0)
    b = _apply_from(b, -20, 0.5, 0.5, 0.5, end_off=-15)
    b[0][1] = 80.0
    b[r2_off][1] = 80.0
    uni["CLOSED_SPIKE"] = make_line(b, cap=68.5e9)

    # 18. BEFORE_FRAME (-260), ON_FRAME_START (-257 == frame_start), ON_SIG_BAR (0)
    b = _apply_from(_span_bars(-270, end_off, skip=CLOSED_OFFSETS), -260, 0.5, 0.5, 0.5)
    b[0][1] = 40.0
    b[r2_off][1] = 40.0
    uni["BEFORE_FRAME"] = make_line(b, cap=68e9)

    b = _apply_from(_span_bars(-270, end_off, skip=CLOSED_OFFSETS), -257, 0.5, 0.5, 0.5)
    b[0][1] = 40.0
    b[r2_off][1] = 40.0
    uni["ON_FRAME_START"] = make_line(b, cap=67.5e9)

    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), 0, 0.5, 0.5, 0.5)
    b = _apply_from(b, r2_off + 1, adj_mul=1.1)   # +10% in P1
    b[r2_off][1] = 30.0
    uni["ON_SIG_BAR"] = make_line(b, cap=67e9)

    # 19. PENNY_ENTER: enters P1 top 30, entry price R1+1..R1+15 is 0.50 (< MIN_ENTRY_PRICE=1.0) -> None
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -25, 0.5, 0.5, 0.5)
    b = _apply_from(b, 1, adj_mul=0.01, end_off=15)
    b[r2_off][1] = 30.0
    uni["PENNY_ENTER"] = make_line(b, cap=66.5e9)

    # 20. TIE_ENTER: 2:1 calendar split at -30, rebuilt ratio 0.95 (exact tie with K19..K30), larger cap (65e9 > 61e9)
    #     -> wins tie-break and enters top 30!
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -30, 0.5, 0.5, 0.5)
    b[0][1] = 47.5              # raw 47.5/100=0.475, rebuilt 47.5/50=0.95 exact
    b = _apply_from(b, r2_off + 1, adj_mul=1.2)
    b[r2_off][1] = 30.0
    uni["TIE_ENTER"] = make_line(b, cap=65e9)
    splits.append({"symbol": "TIE_ENTER", "date": d_at(-30), "numerator": 2, "denominator": 1})

    # 21. TIE_LOSE: 2:1 calendar split at -30: ratio * reb / base = 0.475 * 0.95 / 0.475 = 0.9500000000000001 in
    #     IEEE 754! With exact reb=0.95 and SMALLER cap than K30 (40e9 < 50e9), it must LOSE the tie-break and stay out!
    b = _apply_from(_span_bars(normal_start, end_off, skip=CLOSED_OFFSETS), -30, 0.5, 0.5, 0.5)
    b[0][1] = 47.5              # raw 0.475, rebuilt 0.95 exact!
    b[r2_off][1] = 20.0
    uni["TIE_LOSE"] = make_line(b, cap=40e9)
    splits.append({"symbol": "TIE_LOSE", "date": d_at(-30), "numerator": 2, "denominator": 1})

    src = t52.seed(uni, EX)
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

    p1_holdings = [{"symbol": f"K{i:02d}", "return": 0.10 if i == 30 else 0.0} for i in range(1, 31)]
    p2_holdings = [{"symbol": f"K{i:02d}", "return": 0.05 if i == 30 else 0.0} for i in range(1, 31)]
    p1_ret = round(sum(h["return"] for h in p1_holdings) / 30, 6)
    p2_ret = round(sum(h["return"] for h in p2_holdings) / 30, 6)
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

    if run_case({0: 9, 1: 20, 2: 20, 3: 20}) != {0}:
        out.append("closed_days: tr=9 with ref=20 not closed")
    if run_case({0: 10, 1: 20, 2: 20, 3: 20}) != set():
        out.append("closed_days: tr=10 with ref=20 wrongly closed")
    if run_case({0: 9, 1: 20, 2: 20, 3: 20}, bench_days={0}) != {0}:
        out.append("closed_days: benchmark row counted toward equity traded count")
    if run_case({0: 2, 1: 19, 2: 19, 3: 19}) != set():
        out.append("closed_days: ref=19 not skipped")
    if run_case({0: 2, 1: 25, 2: 25}) != set():
        out.append("closed_days: 2 other dates not skipped")
    if run_case({0: 2, 15: 25, -15: 25, 14: 25}) != {0}:
        out.append("closed_days: dates at +/-15 days not included")
    if run_case({0: 2, 15: 25, -15: 25, 16: 25}) != set():
        out.append("closed_days: date at +16 days wrongly included")
    return out


def check_exchanges_presets(mod):
    """Preset display names and lag_rule.markets resolution."""
    out = []
    cases = [
        ({"universe": "US_MAJOR"}, ["NYSE", "NASDAQ", "AMEX"]),
        ({"universe": "China"}, ["SHZ", "SHH"]),
        ({"universe": "Taiwan"}, ["TAI", "TWO"]),
        ({"universe": "JSE"}, ["JNB"]),
        ({"universe": "Taiwan", "lag_rule": {"markets": {"TAI": {"days": 90}}}}, ["TAI"]),
        ({"universe": "SHZ_SHH"}, ["SHZ", "SHH"]),
    ]
    for res, want in cases:
        got = mod.exchanges_for(res)
        if got != want:
            out.append(f"exchanges_for({res}) = {got}, want {want}")
    return out


def check_lookback_clip_and_duplicates(mod, bt):
    """ur-4 lookback_clip (GETY), untraded twins and the legacy row bounds at both endpoints."""
    out = []
    reb = date(2023, 1, 1)
    start_d = date(2022, 7, 23)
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

    # DUP_END: 252 daily bars ending on reb (2:1 split at reb-30: 100 -> 50), PLUS:
    #   - a zero-volume twin on reb with higher high=200 (sorts AFTER the traded signal bar -> outside 252-bar frame!)
    #   - an earlier duplicate on frame_start (reb-251) with lower close=99, high=300 (sorts BEFORE the 252nd row!)
    for k in range(-251, 1):
        ts = epoch((reb + timedelta(days=k)).isoformat())
        px = 100.0 if k < -30 else 50.0
        rows.append(("DUP_END", ts, px, px, px, 1e6))
        rows.append(("DAILY", ts, 100.0, 100.0, 200.0 if k == -251 else 100.0, 1e6))
    rows.append(("DUP_END", epoch(reb.isoformat()), 50.0, 50.0, 200.0, 0.0))           # after signal bar (vol=0, hi=200)
    rows.append(("DUP_END", epoch((reb - timedelta(days=251)).isoformat()), 99.0, 99.0, 300.0, 1e6))  # before 252nd row

    # DUP_SPLIT: zero-volume duplicate inserted BEFORE traded bar on split day (reb-30), sharing (adjClose, close)=50
    # with bogus high=100; _open_daily_sql must prefer volume DESC (traded bar, high=50 -> unabsorbed, not close only!)
    split_d = (reb - timedelta(days=30)).isoformat()
    rows.append(("DAILY", epoch(split_d), 99.0, 99.0, 250.0, 0.0))
    rows.append(("DAILY", epoch(reb.isoformat()), 99.0, 99.0, 300.0, None))
    for k in range(-40, -30):
        ts = epoch((reb + timedelta(days=k)).isoformat())
        rows.append(("DUP_SPLIT", ts, 100.0, 100.0, 100.0, 1e6))
    rows.append(("DUP_SPLIT", epoch(split_d), 50.0, 50.0, 100.0, 0.0))   # bogus zero-volume twin inserted first!
    for k in range(-30, 1):
        ts = epoch((reb + timedelta(days=k)).isoformat())
        rows.append(("DUP_SPLIT", ts, 50.0, 50.0, 50.0, 1e6))

    insert_rows(con, "prices_cache", rows)
    ur = du.UniverseRules(bt.UNIVERSE_RULES)
    ur.sector_rows([{"symbol": "GETY", "non_ordinary": None, "cik": None}])
    clips = ur.clip_days()
    frames = mod.lookback_frames(con, [reb.isoformat()], ["GETY", "DUP_END", "DAILY"], bt, clips=clips)
    legacy = types.SimpleNamespace(HIGH_WINDOW_FETCH=bt.HIGH_WINDOW_FETCH,
                                   SIGNAL_TOLERANCE_DAYS=bt.SIGNAL_TOLERANCE_DAYS)
    old_frames = mod.lookback_frames(con, [reb.isoformat()], ["DUP_END"], legacy)
    dup_seqs = mod.daily_sequences(con, ["DUP_SPLIT"], set())
    dup_tested = mod.test_split_rows(dup_seqs, [{"symbol": "DUP_SPLIT", "date": split_d, "numerator": 2, "denominator": 1}])
    con.close()

    if not dup_tested or dup_tested[0]["verdict"] != "unabsorbed":
        out.append(f"DUP_SPLIT zero-volume tie-break gave {dup_tested}, want verdict='unabsorbed'")

    daily = frames.get((reb.isoformat(), "DAILY"))
    got = daily and (len(daily["bars"]), len({ts for ts, _ in daily["bars"]}), mod.day_iso(daily["frame_start"]),
                     daily["close"], mod.rebuilt_ratio(daily, []))
    want = (252, 252, (reb - timedelta(days=251)).isoformat(), 100.0, 0.5)
    if got != want:
        out.append(f"DAILY frame rows, days, start, close and ratio {got}, want {want}")

    fr_g = frames.get((reb.isoformat(), "GETY"))
    if fr_g is None:
        return ["lookback_clip: GETY frame missing"]
    if fr_g["frame_start"] < epoch(start_d.isoformat()):
        out.append(f"lookback_clip: GETY frame_start {mod.day_iso(fr_g['frame_start'])} precedes {start_d}")
    if mod.in_lookback({"step_epoch": epoch("2022-05-01")}, fr_g):
        out.append("lookback_clip: pre-listing split inside clipped frame")

    fr_d = frames.get((reb.isoformat(), "DUP_END"))
    if fr_d is None:
        return out + ["duplicate frame bounds: DUP_END frame missing"]
    if old_frames.get((reb.isoformat(), "DUP_END")) != fr_d:
        out.append("legacy row bounds let a DUP_END twin into the frame")
    if len(fr_d["bars"]) != 252:
        out.append(f"duplicate frame bounds: DUP_END has {len(fr_d['bars'])} frame rows, want 252")
    got_reb = mod.rebuilt_ratio(fr_d, [{"step_epoch": epoch((reb - timedelta(days=30)).isoformat()), "pf_use": 0.5}])
    if got_reb is None or abs(got_reb - 1.0) > 1e-9:
        out.append(f"duplicate frame bounds: DUP_END rebuilt_ratio {got_reb}, want 1.0 (out-of-frame duplicates leaked)")
    return out


def check_lookback_and_rebuild_units(mod):
    """Exact boundary checks for in_lookback, rebuilt_ratio, and _scaled_ratio."""
    out = []
    fr = {"frame_start": 100, "signal_epoch": 200, "close": 100.0,
          "bars": [(100, 50.0), (149, 50.0), (150, 100.0), (200, 100.0)]}
    if mod.in_lookback({"step_epoch": 100}, fr):
        out.append("in_lookback included step_epoch == frame_start")
    if not mod.in_lookback({"step_epoch": 101}, fr):
        out.append("in_lookback excluded step_epoch > frame_start")
    if not mod.in_lookback({"step_epoch": 200}, fr):
        out.append("in_lookback excluded step_epoch == signal_epoch")
    if mod.in_lookback({"step_epoch": 201}, fr):
        out.append("in_lookback included step_epoch > signal_epoch")
    got = mod.rebuilt_ratio(fr, [{"step_epoch": 150, "pf_use": 2.0}])
    if got is None or abs(got - 1.0) > 1e-9:
        out.append(f"rebuilt_ratio on reverse split gave {got}, want 1.0 (must scale only ts < step_epoch)")
    # Exact float-tie check: 0.95 with ratio == base == 0.475 and reb == 0.95 must equal 0.95 (not 0.9500000000000001)
    if mod._scaled_ratio(0.475, 0.475, 0.95) != 0.95:
        out.append(f"_scaled_ratio(0.475, 0.475, 0.95) = {mod._scaled_ratio(0.475, 0.475, 0.95)!r}, want exact 0.95")
    if mod._scaled_ratio(0.95, 0.9, 0.9) != 0.95:
        out.append("_scaled_ratio altered ratio when reb == base")
    return out


def check_no_full_holdings_and_baseline_mismatch(mod, con, res, splits, bt, rules):
    """Findings 1 & 2:
      1. Without holdings_full, departing LTP-filled and hand-rebuilt names reconstruct their true booked returns,
         a fill its hand key rebuilt included.
      2. When saved book already contains an entrant (baseline mismatch), the entrant is never double-counted."""
    out = []
    # 1. Strip holdings_full on P1, make K30 an LTP fill (-40%, window price missing? no, ltp_map overrides window!)
    #    and make K29 a hand-rebuilt entry (-50%)!
    no_hf = json.loads(json.dumps(res))
    for p in no_hf["period_data"]:
        p.pop("holdings_full", None)
    no_hf["exit_method"] = "ltp"
    no_hf["ltp"] = {"fills": [{"symbol": "K30", "entry_date": R1.isoformat(), "entry_price": 100.0, "ltp": 60.0}]}
    no_hf["data_checks"]["events"] = [
        {"check": "hand", "symbol": "K29", "rebalance_date": R1.isoformat(), "kind": "rebuilt", "booked": -0.50}
    ]
    leg_nh = mod.scan_leg(no_hf, con, splits, bt, [EX], rules=rules)
    q1_flat = (leg_nh["quarters"][3].get("step_adj_flat") or {}).get("priced")
    if not q1_flat:
        out.append("no-holdings_full: step_adj_flat swap missing")
    else:
        if q1_flat["leave_booked"].get("K30") != -0.4:
            out.append(f"no-holdings_full LTP leave_booked K30={q1_flat['leave_booked'].get('K30')}, want -0.4")
        if abs(q1_flat["d_return_pp"] - round(100 * (0.40 - (-0.40)) / 30, 3)) > 1e-6:
            out.append(f"no-holdings_full LTP d_return_pp={q1_flat['d_return_pp']}, want {round(100 * 0.8 / 30, 3)}")
    no_hf["ltp"]["fills"][0]["hand"] = {"check": "hand", "kind": "rebuilt", "booked": -0.1}
    fill_leg = mod.scan_leg(no_hf, con, splits, bt, [EX], rules=rules)
    fill_flat = (fill_leg["quarters"][3].get("step_adj_flat") or {}).get("priced") or {}
    if (fill_flat.get("leave_booked") or {}).get("K30") != -0.1:
        out.append(f"no-holdings_full rebuilt fill leave_booked {fill_flat.get('leave_booked')}, want K30 at -0.1")
    q1_cal = (leg_nh["quarters"][3].get("calendar_unabsorbed") or {}).get("priced")
    if not q1_cal or q1_cal["leave_booked"].get("K29") != -0.5:
        out.append(f"no-holdings_full hand leave_booked K29={(q1_cal or {}).get('leave_booked', {}).get('K29')}, want -0.5")

    mm = json.loads(json.dumps(res))
    mm["period_data"][3]["holdings_full"] = [
        {"symbol": "STEP_FLAT", "return": 0.40} if h["symbol"] == "K30" else h
        for h in mm["period_data"][3]["holdings_full"]
    ]
    mm["period_data"][3]["holdings"] = ",".join(h["symbol"] for h in mm["period_data"][3]["holdings_full"])
    leg_mm = mod.scan_leg(mm, con, splits, bt, [EX], rules=rules)
    q1_mm = (leg_mm["quarters"][3].get("step_adj_flat") or {}).get("priced")
    if not q1_mm:
        out.append("baseline_mismatch: step_adj_flat swap missing")
    else:
        if not q1_mm.get("baseline_mismatch"):
            out.append("baseline_mismatch not flagged when saved book diverged from recomputed top N")
        if q1_mm["d_return_pp"] != 0.0:
            out.append(f"already-booked entrant double-counted: d_return_pp={q1_mm['d_return_pp']}, want 0.0")
    return out


def build_cash_cases(bt):
    """Pre-build (con, splits, res, bt10, rules) for cash->invested and invested->cash transitions."""
    r1, r2 = date(2020, 4, 1), date(2020, 7, 1)
    end_off = (r2 - r1).days + 5
    bt10 = types.SimpleNamespace(**{k: getattr(bt, k) for k in dir(bt) if not k.startswith("__")})
    bt10.MAX_STOCKS = 10
    built = {}
    for to_invested in (True, False):
        uni, splits = {}, []
        for i in range(1, 10):
            b = _span_bars(-130, end_off, px=100.0)
            b = _apply_from(b, (r2 - r1).days + 1, adj_mul=1.25)
            uni[f"B{i:02d}"] = {"bars": [(k, *v) for k, v in b.items()], "filings": [(FY19, 80e9)],
                                "isin": None, "at": r1, "filed": [], "profile": {}}
        b_t10 = _span_bars(-130, end_off, px=100.0)
        b_t10[0][1] = 90.0
        if to_invested:
            b_t10 = _apply_from(b_t10, 1, adj_mul=0.005, end_off=15)
        else:
            b_t10 = _apply_from(b_t10, (r2 - r1).days + 1, adj_mul=1.25)
        uni["T10"] = {"bars": [(k, *v) for k, v in b_t10.items()], "filings": [(FY19, 60e9)],
                      "isin": None, "at": r1, "filed": [], "profile": {}}
        b_ent = _apply_from(_span_bars(-130, end_off, px=100.0), -25, 0.5, 0.5, 0.5)
        if to_invested:
            b_ent = _apply_from(b_ent, (r2 - r1).days + 1, adj_mul=1.25)
        else:
            b_ent = _apply_from(b_ent, 1, adj_mul=0.01, end_off=15)
        uni["ENT"] = {"bars": [(k, *v) for k, v in b_ent.items()], "filings": [(FY19, 70e9)],
                      "isin": None, "at": r1, "filed": [], "profile": {}}
        splits.append({"symbol": "ENT", "date": (r1 + timedelta(days=-25)).isoformat(), "numerator": 2, "denominator": 1})
        src = t52.seed(uni, EX)
        src.execute("CREATE TABLE splits_calendar(symbol VARCHAR, date DATE, dateEpoch BIGINT, numerator DOUBLE, denominator DOUBLE)")
        src.execute("INSERT INTO splits_calendar VALUES ('ENT', ?, ?, 2, 1)",
                    [r1 + timedelta(days=-25), epoch((r1 + timedelta(days=-25)).isoformat())])
        rules = bt.leg_rules([EX], data_checks="uncapped", full_holdings=False)
        with contextlib.redirect_stdout(io.StringIO()):
            con = bt.fetch_data_via_api(tdc.FakeClient(src), [EX], [r1, r2], verbose=False,
                                        mktcap_min=rules["mktcap_min"], dc=rules["dc"], ur=rules["ur"],
                                        win=du.RunWindow.typed(), lag=rules["lag"])
        con.execute("SET threads=1")
        if to_invested:
            p_row = {"rebalance_date": r1.isoformat(), "exit_date": r2.isoformat(), "portfolio_return": 0.0,
                     "spy_return": 0.01, "stocks_held": 0, "screened": 10, "partial": False,
                     "holdings": "CASH (9 buyable at entry of 10 screened)"}
        else:
            hf = [{"symbol": f"B{i:02d}", "return": 0.25} for i in range(1, 10)] + [{"symbol": "T10", "return": 0.25}]
            p_row = {"rebalance_date": r1.isoformat(), "exit_date": r2.isoformat(), "portfolio_return": 0.25,
                     "spy_return": 0.01, "stocks_held": 10, "screened": 10, "partial": False,
                     "holdings": ",".join(h["symbol"] for h in hf), "holdings_full": hf}
        res_c = {"universe": EX, "frequency": "quarterly", "data_checks": {"mode": "uncapped"},
                 "portfolio": {"cagr": 0.0}, "comparison": {"excess_cagr": 0.0},
                 "period_data": [
                     {"rebalance_date": "2019-07-01", "exit_date": "2019-10-01", "portfolio_return": 0.0,
                      "spy_return": 0.01, "stocks_held": 0, "holdings": "CASH"},
                     {"rebalance_date": "2019-10-01", "exit_date": "2020-01-01", "portfolio_return": 0.0,
                      "spy_return": 0.01, "stocks_held": 0, "holdings": "CASH"},
                     {"rebalance_date": "2020-01-01", "exit_date": r1.isoformat(), "portfolio_return": 0.0,
                      "spy_return": 0.01, "stocks_held": 0, "holdings": "CASH"},
                     p_row,
                 ]}
        built[to_invested] = (con, splits, res_c, bt10, rules)
    return built


def check_cash_transitions(mod, bt, cached_cash=None):
    """Finding 4: re-ranking transitions between cash and invested when entry buyability crosses MIN_STOCKS (10)."""
    out = []
    own = cached_cash is None
    cases = build_cash_cases(bt) if own else cached_cash
    try:
        con_in, sp_in, res_in, bt10, r_in = cases[True]
        leg_in = mod.scan_leg(res_in, con_in, sp_in, bt10, [EX], rules=r_in)
        p_in = (leg_in["quarters"][3].get("calendar_unabsorbed") or {}).get("priced")
        if not p_in or p_in.get("transition") != "to_invested" or abs(p_in["d_return_pp"] - 25.0) > 1e-3:
            out.append(f"cash -> invested transition wrong: {p_in}")

        con_out, sp_out, res_out, bt10, r_out = cases[False]
        leg_out = mod.scan_leg(res_out, con_out, sp_out, bt10, [EX], rules=r_out)
        p_out = (leg_out["quarters"][3].get("calendar_unabsorbed") or {}).get("priced")
        if not p_out or p_out.get("transition") != "to_cash" or abs(p_out["d_return_pp"] - (-25.0)) > 1e-3:
            out.append(f"invested -> cash transition wrong: {p_out}")

        # Cash baseline mismatch: saved cash quarter whose recomputed top AND ntop BOTH have >= MIN_STOCKS buyable
        # (use con_in with bt9 where MIN_STOCKS=9, so buyable_old=9 >= 9 AND buyable_new=10 >= 9 -> old_invested=True
        # and new_invested=True while res_in says CASH): must appear in gate_bad and must NOT fire to_invested!
        bt9 = types.SimpleNamespace(**{k: getattr(bt10, k) for k in dir(bt10) if not k.startswith("__")})
        bt9.MIN_STOCKS = 9
        leg_cm = mod.scan_leg(res_in, con_in, sp_in, bt9, [EX], rules=r_in)
        if not any(g.get("cash_mismatch") for g in leg_cm["gate_bad"]):
            out.append(f"cash baseline mismatch omitted from gate_bad: {leg_cm['gate_bad']}")
        p_cm = (leg_cm["quarters"][3].get("calendar_unabsorbed") or {}).get("priced")
        if not p_cm or p_cm.get("transition") == "to_invested" or p_cm.get("d_return_pp") != 0.0 or not p_cm.get("baseline_mismatch"):
            out.append(f"cash baseline mismatch wrongly fired to_invested: {p_cm}")

        # Invested baseline mismatch: saved invested quarter where top ALREADY has < MIN_STOCKS (set MIN_STOCKS=11
        # on con_out so buyable_old=10 < 11 and buyable_new=9 < 11): must NOT fire to_cash!
        bt11 = types.SimpleNamespace(**{k: getattr(bt10, k) for k in dir(bt10) if not k.startswith("__")})
        bt11.MIN_STOCKS = 11
        leg_im = mod.scan_leg(res_out, con_out, sp_out, bt11, [EX], rules=r_out)
        p_im = (leg_im["quarters"][3].get("calendar_unabsorbed") or {}).get("priced")
        if not p_im or p_im.get("transition") == "to_cash" or p_im.get("d_return_pp") != 0.0 or not p_im.get("baseline_mismatch"):
            out.append(f"invested baseline mismatch wrongly fired to_cash: {p_im}")
    finally:
        if own:
            for con, *_ in cases.values():
                con.close()
    return out


def check_iterative_not_artifact(mod, con, res, splits, bt, rules):
    """Finding 8: two competing split candidates for 1 slot; excluding the winner reveals the second,
    and passing both keys to --not-artifact excludes both cleanly."""
    out = []
    # Restrict to 1 slot open above K30 by setting bt2.MAX_STOCKS = 30 and testing a leg where CAL_UNABS and
    # CAL_OFF3 compete: actually in our fixture K19..K30 are 12 slots at 0.90, so build a tiny 2-candidate
    # competition by passing a bt copy with MAX_STOCKS = 20 (K01..K18 at 1.0, K19..K20 at 0.90 -> 2 slots;
    # wait: with MAX_STOCKS = 19, K01..K18 at 1.0 + K19 at 0.90 -> ONLY 1 slot below 1.0!).
    # Wait: CAL_UNABS (rebuilt 1.0, cap 80e9) and CAL_OFF3 (rebuilt 1.0, cap 79e9) have cap < K01..K18 (99..82e9),
    # so with MAX_STOCKS = 19, ONLY CAL_UNABS enters first; once CAL_UNABS is excluded, CAL_OFF3 enters!
    bt19 = types.SimpleNamespace(**{k: getattr(bt, k) for k in dir(bt) if not k.startswith("__")})
    bt19.MAX_STOCKS = 19
    res19 = json.loads(json.dumps(res))
    for idx in (3, 4):
        hf = res19["period_data"][idx]["holdings_full"][:19]
        res19["period_data"][idx]["holdings_full"] = hf
        res19["period_data"][idx]["holdings"] = ",".join(h["symbol"] for h in hf)
        res19["period_data"][idx]["stocks_held"] = 19
        res19["period_data"][idx]["screened"] = 19
    k_unabs = f"CAL_UNABS:{(R1 + timedelta(days=-30)).isoformat()}"
    k_off3 = f"CAL_OFF3:{(R1 + timedelta(days=-47)).isoformat()}"
    leg0 = mod.scan_leg(res19, con, splits, bt19, [EX], rules=rules)
    if (leg0["quarters"][3].get("calendar_unabsorbed") or {}).get("enter") != ["CAL_UNABS"]:
        return [f"iterative not_artifact setup: expected only CAL_UNABS to enter, got {leg0['quarters'][3].get('calendar_unabsorbed')}"]
    leg_both = mod.scan_leg(res19, con, splits, bt19, [EX], rules=rules, not_artifact=[k_unabs, k_off3])
    if sorted(leg_both["not_artifact"]) != sorted([k_unabs, k_off3]):
        out.append(f"iterative not_artifact matched {leg_both['not_artifact']}, want {sorted([k_unabs, k_off3])}")
    if (leg_both["quarters"][3].get("calendar_unabsorbed") or {}).get("enter") == ["CAL_OFF3"]:
        out.append("iterative not_artifact left revealed candidate CAL_OFF3 active")
    if leg_both["every_candidate"] != leg0["every_candidate"]:
        out.append("iterative not_artifact altered every_candidate")
    return out


def check_bar_boundary(mod, con, res, splits, bt, rules, full=True):
    """Finding 5: unrounded BAR comparison on both sides of zero, including values that round to BAR at 4dp."""
    base_rets = [p["portfolio_return"] for p in res["period_data"]]
    flat_rets = list(base_rets)
    flat_rets[3] += (0.40 - 0.10) / 30
    _, x0 = _cagr_excess(res, _rows(res), base_rets)
    _, x_flat = _cagr_excess(res, _rows(res), flat_rets)
    dx_pos = x_flat - x0
    if dx_pos <= 0:
        return ["bar boundary: step_adj_flat d_excess is not positive"]

    out, keep = [], mod.BAR
    try:
        pairs = [("pos", res, dx_pos)]
        if full:
            res_neg = json.loads(json.dumps(res))
            res_neg["period_data"][3]["holdings_full"][-1]["return"] = 0.80
            res_neg["period_data"][3]["portfolio_return"] = round(0.80 / 30, 6)
            neg_base = [p["portfolio_return"] for p in res_neg["period_data"]]
            neg_flat = list(neg_base)
            neg_flat[3] += (0.40 - 0.80) / 30
            _, nx0 = _cagr_excess(res_neg, _rows(res_neg), neg_base)
            _, nx_flat = _cagr_excess(res_neg, _rows(res_neg), neg_flat)
            pairs.append(("neg", res_neg, nx_flat - nx0))
        for label, r_use, dx in pairs:
            adx = abs(dx)
            mod.BAR = adx
            at_bar = mod.scan_leg(r_use, con, splits, bt, [EX], rules=rules)
            if not any(o.startswith("step_adj_flat ") for o in at_bar["over_bar"]):
                out.append(f"{label} |d_excess| == BAR ({adx}) not marked over the bar")
            if full:
                mod.BAR = adx + 1e-7
                under = mod.scan_leg(r_use, con, splits, bt, [EX], rules=rules)
                if any(o.startswith("step_adj_flat ") for o in under["over_bar"]):
                    out.append(f"{label} |d_excess| < BAR ({adx} < {mod.BAR}) wrongly marked over the bar")
        res_ru = json.loads(json.dumps(res))
        for k30_r in (0.10, 0.11, 0.12, 0.13, 0.14, 0.15):
            res_ru["period_data"][3]["holdings_full"][-1]["return"] = k30_r
            res_ru["period_data"][3]["portfolio_return"] = round(k30_r / 30, 6)
            rb = [p["portfolio_return"] for p in res_ru["period_data"]]
            rf = list(rb)
            rf[3] += (0.40 - k30_r) / 30
            _, bx0 = _cagr_excess(res_ru, _rows(res_ru), rb)
            _, bxf = _cagr_excess(res_ru, _rows(res_ru), rf)
            bdx = bxf - bx0
            if round(bdx, 4) > bdx + 1e-9:
                mod.BAR = round(bdx, 4)
                got_ru = mod.scan_leg(res_ru, con, splits, bt, [EX], rules=rules)
                if any(o.startswith("step_adj_flat ") for o in got_ru["over_bar"]):
                    out.append(f"rounding before BAR compare: raw {bdx} < BAR {mod.BAR} wrongly over the bar")
                break
    finally:
        mod.BAR = keep
    return out


def check_queries_and_main(mod, src, res, splits, bt, run_cli_checks=True):
    """Check splits_queries grouping under lowered MAX_SQL, SQL-injection refusal, --not-artifact and main()."""
    out = []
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

    def run_cli(flags=(), max_sql=None, res=res):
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

    for version, first_bar in (("lr-1", False), ("lr-3-listed", True)):   # replayed under the file's own lag rule
        _, code, _, sqls = run_cli(res={**res, "lag_rule": {"version": version}})
        if code is not None or any("AS first_epoch" in q for q in sqls) != first_bar:
            out.append(f"a file made under {version} was replayed under another lag rule (exit {code})")
    try:
        run_cli(res={**res, "lag_rule": {"version": "lr-x"}})
        out.append("a file with an unknown lag rule version was replayed")
    except ValueError:
        pass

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

    _, ucode, _, _ = run_cli(flags=["--not-artifact", "NO_SUCH:2020-01-01"])
    if ucode != 2:
        out.append(f"unmatched --not-artifact exited {ucode}, want 2")
    return out


def failures(src, cached_fixture=None, cached_con=None, cached_bt=None, cached_cash=None, run_cli_checks=True):
    """Run every check on `lookback_split_scan.py` source text `src`. Returns list of failure messages."""
    try:
        mod = load_mod(src)
        bt = cached_bt if cached_bt is not None else mod.load_topic("52-week-high", root=ROOT)
    except Exception as e:
        return [f"error: {type(e).__name__}: {e}"]

    out = []
    try:
        out += check_closed_day_units(mod)
        out += check_exchanges_presets(mod)
        out += check_lookback_and_rebuild_units(mod)
        out += check_lookback_clip_and_duplicates(mod, bt)
        out += check_cash_transitions(mod, bt, cached_cash=cached_cash)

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
            con.execute("SET threads=1")
        else:
            con = cached_con
        try:
            # 0. Verify topic screen_stocks top_n parameter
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

            bad_res = json.loads(json.dumps(res))
            bad_res["period_data"][3]["holdings_full"].append({"symbol": "MISSING_SYM", "return": 0.0})
            bad_leg = mod.scan_leg(bad_res, con, splits, bt, [EX], rules=rules)
            if not bad_leg["gate_bad"] or "MISSING_SYM" not in bad_leg["gate_bad"][0]["missing"]:
                out.append("gate_bad missed a booked symbol outside top N")
            cash_row = bad_res["period_data"][3]   # the ticker CASH first in a row with no holdings_full
            cash_row["holdings"] = ",".join(["CASH"] + [h["symbol"] for h in cash_row.pop("holdings_full")[:-1]])
            cash_leg = mod.scan_leg(bad_res, con, splits, bt, [EX], rules=rules)
            if [g["missing"] for g in cash_leg["gate_bad"]] != [["CASH"]]:
                out.append(f"a book that starts with the ticker CASH reads as {cash_leg['gate_bad']}")

            # 2. Calendar verdicts (K30 -> unabsorbed no-op; CAL_LARGE_AMB -> absorbed; CAL_LARGE_OFF -> off date;
            #    CAL_WKND_DEDUP -> off date; CAL_DUP_ROW -> 1 unabsorbed + 1 off date, deduped to 1 event; TIE_LOSE -> unabsorbed)
            want_v = {"unabsorbed": 6, "unabsorbed, off date": 4, "absorbed": 3,
                      "close only": 1, "untestable": 3, "ambiguous": 1}
            if leg["verdicts"] != want_v:
                out.append(f"verdicts {leg['verdicts']}, want {want_v}")
            # Deduplication: 2 repeated CAL_DUP_ROW rows collapse to 1 event -> 9 calendar_unabsorbed events (not 10!)
            if leg["events"]["calendar_unabsorbed"] != 9:
                out.append(f"calendar_unabsorbed event count {leg['events']['calendar_unabsorbed']}, want 9 (deduped)")

            # 3. Quarter P1 and P2 entering sets per arm (TIE_LOSE and CAL_WKND_DEDUP must NOT enter!)
            q1, q2 = leg["quarters"][3], leg["quarters"][4]
            # Verify K30's no-op split (rebuilt == base == 0.95) is NOT in P1 calendar_unabsorbed hits and NOT accepted
            # as a --not-artifact candidate even though K30 is in `leave`!
            k30_key = f"K30:{(R1 + timedelta(days=-100)).isoformat()}"
            if any(h["symbol"] == "K30" for h in (q1.get("calendar_unabsorbed") or {}).get("hits", [])):
                out.append("unchanged split on displaced K30 leaked into calendar_unabsorbed hits")
            leg_k30_na = mod.scan_leg(res, con, splits, bt, [EX], rules=rules, not_artifact=[k30_key])
            if leg_k30_na["not_artifact"]:
                out.append(f"unchanged split on displaced K30 accepted by not_artifact: {leg_k30_na['not_artifact']}")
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

            # Verify off-date event reports the actual step bar's day and close_step (Finding 11)
            off3_hits = [h for h in (q1.get("calendar_unabsorbed") or {}).get("hits", []) if h["symbol"] == "CAL_OFF3"]
            if not off3_hits or not off3_hits[0]["events"]:
                out.append("CAL_OFF3 hit missing from P1 calendar_unabsorbed")
            else:
                ev3 = off3_hits[0]["events"][0]
                want_day = (R1 + timedelta(days=-47)).isoformat()
                want_cal = (R1 + timedelta(days=-50)).isoformat()
                if ev3["day"] != want_day or ev3["close_step"] != 0.4 or ev3.get("calendar_date") != want_cal:
                    out.append(f"CAL_OFF3 exported event {ev3}, want day={want_day}, close_step=0.4, calendar_date={want_cal}")

            # Event counts: step_adj_too has STEP_TOO(1)+STEP_FAR_CAL(1)+STEP_REV_OUT(1)+STEP_REV6(2)+STEP_UDU(1)+
            #               BEFORE_FRAME(1)+ON_FRAME_START(1)+ON_SIG_BAR(1)+PENNY_ENTER(1) = 10
            # (CAL_WKND_DEDUP is suppressed because matched_steps claimed its step!)
            if leg["events"]["step_adj_too"] != 10:
                out.append(f"step_adj_too event count {leg['events']['step_adj_too']}, want 10")
            if leg["events"]["step_adj_flat"] != 1:
                out.append(f"step_adj_flat event count {leg['events']['step_adj_flat']}, want 1")

            # Verify no return cap (+250% on CAL_UNABS), MIN_ENTRY_PRICE drop (PENNY_ENTER -> None),
            # AND hand-calculated shrunk-book return for P1 step_adj_too (Finding 12)!
            # Base P1: 29 stocks at 0.0 + K30 at +0.10 -> mean = 0.10/30.
            # P1 step_adj_too: K28, K29 (0.0), K30 (+0.10) leave; ON_SIG_BAR (+0.10), STEP_FAR_CAL (+0.10) enter;
            # PENNY_ENTER is unpriced (None) -> shrunk 29-stock book: 27*0.0 + 0.10 + 0.10 = 0.20 / 29.
            p1_cal = (q1.get("calendar_unabsorbed") or {}).get("priced", {}).get("enter", {})
            if p1_cal.get("CAL_UNABS") != 2.5:
                out.append(f"CAL_UNABS return {p1_cal.get('CAL_UNABS')}, want 2.5 (no 200% cap)")
            p1_too_pr = (q1.get("step_adj_too") or {}).get("priced") or {}
            p1_too = p1_too_pr.get("enter", {})
            if "PENNY_ENTER" not in p1_too or p1_too.get("PENNY_ENTER") is not None:
                out.append(f"PENNY_ENTER priced as {p1_too.get('PENNY_ENTER')}, want None (< MIN_ENTRY_PRICE)")
            want_shrunk_pp = round(100 * (0.20 / 29 - 0.10 / 30), 3)
            if p1_too_pr.get("d_return_pp") != want_shrunk_pp:
                out.append(f"P1 step_adj_too shrunk-book d_return_pp={p1_too_pr.get('d_return_pp')}, want {want_shrunk_pp}")

            # 4. P2 partial-period exit pricing on STEP_TOO (END = +0.30, NOT END+1 = +1.40)
            if (q2.get("step_adj_too") or {}).get("enter") != ["STEP_TOO"]:
                out.append(f"P2 step_adj_too enter {(q2.get('step_adj_too') or {}).get('enter')}, want ['STEP_TOO']")
            else:
                st_ret = q2["step_adj_too"]["priced"]["enter"].get("STEP_TOO")
                if st_ret != 0.3:
                    out.append(f"P2 STEP_TOO partial exit return {st_ret}, want 0.3 (exit offset 0)")

            # 5. Hand-verified d_excess for step_adj_flat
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

            cal_key = f"CAL_UNABS:{(R1 + timedelta(days=-30)).isoformat()}"
            leg_na = mod.scan_leg(res, con, splits, bt, [EX], rules=rules, not_artifact=[cal_key])
            if leg_na["not_artifact"] != [cal_key]:
                out.append(f"scan_leg not_artifact {leg_na['not_artifact']}, want {[cal_key]}")
            if leg_na["every_candidate"] != leg["every_candidate"]:
                out.append("scan_leg every_candidate changed under not_artifact")
            if leg_na["arms"]["calendar_unabsorbed"]["d_excess"] == leg["arms"]["calendar_unabsorbed"]["d_excess"]:
                out.append("scan_leg not_artifact did not change confirmed calendar_unabsorbed d_excess")

            out += check_no_full_holdings_and_baseline_mismatch(mod, con, res, splits, bt, rules)
            out += check_iterative_not_artifact(mod, con, res, splits, bt, rules)
            out += check_bar_boundary(mod, con, res, splits, bt, rules, full=run_cli_checks)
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
    "exchanges_for ignores lag_rule.markets": [("if isinstance(markets, dict) and markets:", "if False:")],
    "the topic's lag rule for a file made under another": [('lag=saved_lag(res, rules["lag"])', 'lag=rules["lag"]')],
    "exchanges_for ignores EXCHANGE_PRESETS": [("if low in _PRESET_BY_NAME:", "if False:")],
    "min_pf_log lowered": [("MIN_PF_LOG = 0.05", "MIN_PF_LOG = 0.03")],
    "clear_pf_log lowered": [("CLEAR_PF_LOG = 0.18", "CLEAR_PF_LOG = 0.08")],
    "step_tol widened": [("STEP_TOL = 0.1", "STEP_TOL = 0.8")],
    "round_tol widened": [("ROUND_TOL = 0.06", "ROUND_TOL = 0.30")],
    "reversal_tol narrowed": [("REVERSAL_TOL = 0.25", "REVERSAL_TOL = 0.15")],
    "reversal_tol widened": [("REVERSAL_TOL = 0.25", "REVERSAL_TOL = 0.35")],
    "off_date_bars narrowed": [("OFF_DATE_BARS = 3", "OFF_DATE_BARS = 2")],
    "off_date_bars widened": [("OFF_DATE_BARS = 3", "OFF_DATE_BARS = 4")],
    "large split allowed to be ambiguous": [
        ('    if lp >= CLEAR_PF_LOG:\n        return "clear" if (step or drift) else None',
         '    if lp >= CLEAR_PF_LOG and (step or drift):\n        return "clear"')],
    "off-date search skipped when cs not None": [
        ('if lp >= CLEAR_PF_LOG and not (cs == "clear" and hwc):',
         'if cs is None and lp >= CLEAR_PF_LOG:')],
    "close-only split treated as unabsorbed": [
        ('        if cs == "clear" and hwc:\n            rec["verdict"] = "unabsorbed"',
         '        if cs == "clear":\n            rec["verdict"] = "unabsorbed"')],
    "small clear split treated as ambiguous": [
        ('    if step and drift:\n        return "clear"',
         '    if False:\n        return "clear"')],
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
    "calendar matched_steps not suppressed in uncalendared": [
        ("if (s, ts) in claimed:\n                continue", "if False:\n                continue")],
    "duplicate calendar rows not deduped": [
        ("cal_unabs = _dedup_events_by_step([dict(t, pf_use=t[\"fix_pf\"]) for t in tested if t.get(\"fix_pf\")])",
         "cal_unabs = [dict(t, pf_use=t[\"fix_pf\"]) for t in tested if t.get(\"fix_pf\")]")],
    "adj_flat threshold lowered": [
        ('"adj_flat": abs(math.log(a_st)) < STEP_TOL,', '"adj_flat": abs(math.log(a_st)) < 0.05,')],
    "adj_flat threshold raised": [
        ('"adj_flat": abs(math.log(a_st)) < STEP_TOL,', '"adj_flat": abs(math.log(a_st)) < 0.20,')],
    "all arm includes calendar_ambiguous": [
        ('ALL_ARMS = ("calendar_unabsorbed", "step_adj_flat", "step_adj_too")',
         'ALL_ARMS = ("calendar_unabsorbed", "calendar_ambiguous", "step_adj_flat", "step_adj_too")')],
    "in_lookback includes frame_start": [('frame["frame_start"] < ev["step_epoch"]',
                                          'frame["frame_start"] <= ev["step_epoch"]')],
    "in_lookback excludes signal_epoch": [('ev["step_epoch"] <= frame["signal_epoch"]',
                                           'ev["step_epoch"] < frame["signal_epoch"]')],
    "lookback_clip ignored": [("AND {clip_sql}", "AND TRUE")],
    "daily bar selection skipped": [("{daily_rule}", "")],
    "frame rows ignore sig_rn row bounds": [
        ("JOIN ord o ON o.symbol = s.symbol AND o.rn BETWEEN s.sig_rn - 251 AND s.sig_rn",
         "JOIN ord o ON o.symbol = s.symbol AND o.trade_epoch BETWEEN s.frame_start AND s.signal_epoch")],
    "rebuilt_ratio divides step on step_epoch itself": [("if ts < ev[\"step_epoch\"]:",
                                                         "if ts <= ev[\"step_epoch\"]:")],
    "scaled_ratio introduces float drift on exact tie": [
        ("    if reb == base:\n        return ratio\n    if abs(ratio - base) <= 1e-12:\n        return reb\n    return ratio * (reb / base)",
         "    return ratio * reb / base")],
    "off-date export reads calendar bar close_step": [
        ('c_step = e["off_close_step"] if "off_close_step" in e else e.get("close_step")',
         'c_step = e.get("close_step")')],
    "tie-break drops marketCap": [
        ("key=lambda t: (-new.get(t[0], t[2]), -(t[1] if t[1] is not None else -math.inf), t[0]),",
         "key=lambda t: (-new.get(t[0], t[2]), t[0]),")],
    "price_entry applies 200% cap": [
        ("return xp / ep - 1.0", "r = xp / ep - 1.0\n    return None if r > 2.0 else r")],
    "price_entry ignores MIN_ENTRY_PRICE": [
        ("if not entry_usable(ep, min_entry_price) or xp is None or xp <= 0:",
         "if ep is None or ep <= 0 or xp is None or xp <= 0:")],
    "shrunk-book skips pricing when any entrant unpriced": [
        ("for s, v in added.items():\n                        if s not in new_map and v is not None:",
         "if None in added.values():\n                        new_map = dict(booked)\n                    for s, v in added.items():\n                        if s not in new_map and v is not None:")],
    "already-booked entrant double-counted": [
        ("if s not in new_map and v is not None:\n                            new_map[s] = v",
         "if v is not None:\n                            new_map[f'__dup_{s}'] = v")],
    "no-holdings_full ignores ltp fills": [
        ('elif (s, r_str) in ltp_map:', "elif False:")],
    "no-holdings_full ignores hand rebuilt events": [
        ('if (s, r_str) in hand_map:', "if False:")],
    "no-holdings_full ignores hand bookings on fills": [
        ("hand_events(res)", '(res.get("data_checks") or {}).get("events", [])')],
    "open_daily_sql drops volume/high tie-break": [
        ("ORDER BY adjClose DESC, close DESC, volume DESC NULLS LAST, high DESC",
         "ORDER BY adjClose DESC, close DESC")],
    "arm_hits includes unchanged split on displaced name": [
        ('arm_hits = [h for h in hits if h["arm"] == arm and h["new_ratio"] != h["ratio"]',
         'arm_hits = [h for h in hits if h["arm"] == arm')],
    "cash -> invested transition skipped": [
        ("elif not booked:", "elif False:")],
    "cash mismatch fires to_invested": [
        ("                    if not old_invested:", "                    if True:")],
    "invested -> cash transition skipped": [
        ("if not new_invested:", "if False:")],
    "invested mismatch fires to_cash": [
        ("                    if booked and old_invested:", "                    if booked:")],
    "cash mismatch omitted from gate_bad": [
        ('elif not listed and p.get("stocks_held") == 0 and len(top) >= bt.MIN_STOCKS:',
         "elif False:")],
    "partial period uses next-day exit": [
        ('x_off = 0 if p.get("partial") else win.exit_offset(x_date, offset_days)',
         "x_off = offset_days")],
    "bar check strict (> BAR)": [("if abs(cur_raw_dx[arm]) >= BAR]",
                                  "if abs(cur_raw_dx[arm]) > BAR]")],
    "bar check rounds before comparing": [("if abs(cur_raw_dx[arm]) >= BAR]",
                                           "if abs(confirmed_arms[arm]['d_excess']) >= BAR]")],
    "not_artifact ignored in _eval_arms": [
        ('if e["key"] not in excl:', "if True:")],
    "not_artifact not iterative": [
        ("while True:\n        newly = (requested - matched) & cur_moved",
         "for _ in range(1):\n        newly = (requested - matched) & cur_moved")],
    "every_candidate overwritten with confirmed": [
        ('"every_candidate": every_arms,', '"every_candidate": confirmed_arms,')],
    "unmatched --not-artifact accepted": [("    if unmatched:\n", "    if False:\n")],
    "gate_bad skipped": [("if listed and not listed <= top_set:", "if False:")],
    "the ticker CASH read as cash": [
        ("elif invested(p):", 'elif invested(p) and not p["holdings"].startswith("CASH"):')],
    "splits_queries ignores MAX_SQL": [("return [g[0] for g in grouped([(s,) for s in syms], build, max_len or MAX_SQL)]",
                                        "return [build([(s,) for s in syms])[0]]")],
}

CLI_MUTANTS = {"unmatched --not-artifact accepted", "the topic's lag rule for a file made under another"}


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
    cash0 = build_cash_cases(bt0)
    try:
        base = failures(src, cached_fixture=fixture, cached_con=con0, cached_bt=bt0,
                        cached_cash=cash0, run_cli_checks=True)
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
                           cached_cash=cash0, run_cli_checks=(name in CLI_MUTANTS))
            if not got:
                survived.append(name)
            elif all(f.startswith("error:") for f in got):
                broken.append((name, got))
    finally:
        con0.close()
        for con_c, *_ in cash0.values():
            con_c.close()
    if survived or broken:
        print("test_lookback_split_scan: FAIL (mutants survived:", survived, "; mutants that only raised:", broken, ")")
        sys.exit(1)
    print(f"test_lookback_split_scan: PASS (5-quarter NSE fixture through 52-week-high fetch & screen; "
          f"closed-day boundaries; presets; lookback_clip & duplicate frame bounds; LTP/hand fallback; "
          f"cash transitions; iterative --not-artifact; main() & grouping; {len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
