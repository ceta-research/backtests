#!/usr/bin/env python3
"""Lookback split-fault scan: whether an unadjusted split or consolidation inside any ranked line's lookback
window moves a price-level topic's top-N books.

`scripts/split_check.py` reads only held windows. A topic that ranks on price levels (such as 52-week-high's
close over its 252-bar high) can lose or gain a name from an unadjusted split in a line it never held, inside
that line's lookback, which a held-window rebuild can't repair.

Per results file, on the DuckDB populated by the topic's own `fetch_data_via_api` and ranked by its own
`screen_stocks(..., top_n=None)`:
  1. Closed days are identified from `prices_cache` using check T's thresholds (`data_utils.DATA_CHECKS_V1`:
     `closed_day_ratio`, `closed_day_min_ref`, `closed_day_min_other_dates`) over a rolling +/-15-day window
     (excluding benchmark symbols), and excluded when scanning for steps or rebuilding ratios so closed-day scale
     rows are not misread as splits.
  2. Candidate events over every non-benchmark line in `prices_cache` (deduplicated to one bar per day by highest
     adjClose then highest close, on open days):
       - `calendar_unabsorbed`: `splits_calendar` rows whose price factor `pf = den / num` close and high did not
         absorb (on the split bar, or up to 3 trading bars away for large ratios `|ln(pf)| >= 0.18`);
       - `calendar_ambiguous`: small-ratio (`0.05 < |ln(pf)| < 0.18`) `splits_calendar` rows where close/high
         movement is consistent with the split but could also be a normal day's move;
       - `step_adj_flat` / `step_adj_too`: uncalendared one-day close moves of +80% or more or -44% or less
         (`split_check.STEP`) at a round ratio (`split_check.ROUND`, within 6%), with high stepping within 10%
         of close, no `splits_calendar` row within `split_check.SPLIT_DAYS` (3) calendar days and not already
         matched by an off-date calendar split, and not reversed within `split_check.REVERSAL_BARS` (5) trading
         days (reversing steps and their earliest opposite partner net out in pairs, as in `split_check.classify`),
         split by whether adjClose stayed flat (`|ln(adj_step)| < 0.1`);
       - `all`: deduplicated union of `calendar_unabsorbed`, `step_adj_flat` and `step_adj_too` (by symbol and
         actual step epoch, calendar events taking precedence).
  3. At each rebalance date, for every ranked line with an event strictly after its selected 252-row signal frame's
     first bar and on or before its signal bar (`frame_start < step_epoch <= signal_epoch`, clipped by `ur.clips`
     when present), the event's factor is divided out of earlier open-day rows belonging to that exact frame
     (`high * pf`), and the quarter is re-ranked with the topic's tie-break order (preserving exact ratios when
     unchanged or matching the open-day base, so floating-point scaling cannot manufacture tie breaks).
  4. Top-N changes re-evaluate the entry-side `MIN_STOCKS` cash guard (`data_utils.entry_usable`) and price swaps
     symbol-keyed against the leg's period returns: a leaving name removes its booked return (from `holdings_full`,
     or reconstructed from window prices plus `ltp.fills` and rebuilt `hand` events when `holdings_full` is absent),
     an entering name books its raw return from `prices_cache` (`data_utils.get_prices` and `data_utils.entry_usable`,
     with no return cap, using exit offset 0 on a partial period; missing window prices drop the entering name rather
     than running remote LTP fills), and CAGR/excess are recomputed through `factor_review._cagr_excess`.
  5. The bar is `split_check.BAR` (0.15pp), compared at full precision before rounding for output. A confirmed arm
     with `|d_excess| >= 0.15` puts the leg over the bar. A person reviews candidates that move a book and reruns
     with `--not-artifact SYMBOL:DATE` for any called no change (resolved iteratively so newly revealed candidates
     can also be excluded); the record keeps `every_candidate` beside the confirmed `arms`, and refuses a key
     matching no moved-book candidate (exit 2).

Usage:
    python3 scripts/lookback_split_scan.py RESULTS.json [RESULTS.json ...] --json OUT
        [--topic 52-week-high] [--not-artifact SYMBOL:DATE ...] [--no-next-day]
Needs CR_API_KEY: runs the topic's read-only fetch plus grouped `splits_calendar` queries under `MAX_SQL`.
Writes only OUT.
"""
import argparse
import bisect
import collections
import datetime as dt
import importlib.util
import json
import math
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
from cli_utils import EXCHANGE_PRESETS   # noqa: E402
from data_utils import (DATA_CHECKS_V1, LAG_RULES_BY_VERSION, LOCAL_INDEX_BENCHMARKS, LagRule, RunWindow,   # noqa: E402
                        entry_usable, get_prices, utc_epoch)
from factor_review import PPY, _cagr_excess, _rows   # noqa: E402
from split_check import (BAR, MAX_SQL, REVERSAL_BARS, ROUND, SPLIT_DAYS, STEP, epoch,   # noqa: E402
                         grouped, invested, leg_key, plus, sql_list)
from verify_floor_guard import held_symbols   # noqa: E402

CLOSED_RATIO = DATA_CHECKS_V1["closed_day_ratio"]
CLOSED_MIN_REF = DATA_CHECKS_V1["closed_day_min_ref"]
CLOSED_MIN_OTHER = DATA_CHECKS_V1["closed_day_min_other_dates"]
CLOSED_SPAN_DAYS = 15

MIN_PF_LOG = 0.05       # |ln(pf)| at or under this is untestable
CLEAR_PF_LOG = 0.18     # |ln(pf)| from which step or close-vs-adjClose drift alone is clear (~1.2:1)
STEP_TOL = 0.1          # log tolerance for close step, high-with-close, and flat adjClose
ROUND_TOL = 0.06        # tolerance around split_check.ROUND ratios
REVERSAL_TOL = 0.25     # log tolerance for reversal and partner matching
OFF_DATE_BARS = 3       # trading bars either side of a large split row searched for an off-date step

ALL_ARMS = ("calendar_unabsorbed", "step_adj_flat", "step_adj_too")
ARMS = ("calendar_unabsorbed", "calendar_ambiguous", "step_adj_flat", "step_adj_too", "all")
_REQUIRED_TOPIC_ATTRS = ("fetch_data_via_api", "screen_stocks", "leg_rules", "MAX_STOCKS",
                         "MIN_STOCKS", "MIN_ENTRY_PRICE", "HIGH_WINDOW_FETCH", "SIGNAL_TOLERANCE_DAYS")
_PRESET_BY_NAME = {v["name"].lower(): list(v["exchanges"]) for v in EXCHANGE_PRESETS.values()}
_PRESET_BY_KEY = {k.lower(): list(v["exchanges"]) for k, v in EXCHANGE_PRESETS.items()}


def day_iso(ts):
    return dt.datetime.fromtimestamp(int(ts), dt.timezone.utc).date().isoformat()


def exchanges_for(res):
    """Resolve exchange codes for `res`: prefer `lag_rule.markets`, then `cli_utils.EXCHANGE_PRESETS`,
    then underscore-separated exchange codes."""
    markets = (res.get("lag_rule") or {}).get("markets")
    if isinstance(markets, dict) and markets:
        return list(markets.keys())
    uni = res["universe"]
    if uni == "US_MAJOR":
        return ["NYSE", "NASDAQ", "AMEX"]
    low = uni.lower()
    if low in _PRESET_BY_NAME:
        return list(_PRESET_BY_NAME[low])
    if low in _PRESET_BY_KEY:
        return list(_PRESET_BY_KEY[low])
    return uni.split("_")


def saved_lag(res, default):
    """The lag rule the file was made under, by its lag_rule version; `default` for a file with no block."""
    block = res.get("lag_rule")
    if not block:
        return default
    if block.get("version") not in LAG_RULES_BY_VERSION:
        raise ValueError(f"unknown lag rule {block.get('version')!r}")
    return LagRule(LAG_RULES_BY_VERSION[block["version"]])


def bench_symbols(exchanges):
    out = {"SPY"}
    for ex in exchanges or ():
        sym = LOCAL_INDEX_BENCHMARKS.get(ex)
        if sym:
            out.add(sym)
    return out


def infer_topic(paths, topic=None, root=ROOT):
    """Topic folder name: explicit `--topic`, else inferred from `<topic>/results/<file>`."""
    if topic:
        return topic
    for path in paths:
        parts = os.path.normpath(os.path.abspath(path)).split(os.sep)
        for i in range(len(parts) - 2, 0, -1):
            if parts[i] == "results" and os.path.isfile(os.path.join(root, parts[i - 1], "backtest.py")):
                return parts[i - 1]
    raise ValueError("cannot infer --topic from results path; pass --topic <folder>")


def load_topic(topic, root=ROOT):
    path = os.path.join(root, topic, "backtest.py")
    if not os.path.isfile(path):
        raise FileNotFoundError(f"topic backtest not found: {path}")
    spec = importlib.util.spec_from_file_location(f"lookback_topic_{topic.replace('-', '_')}", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    missing = [a for a in _REQUIRED_TOPIC_ATTRS if not hasattr(mod, a)]
    if missing:
        raise AttributeError(f"{topic}/backtest.py missing required attributes: {', '.join(missing)}")
    return mod


def splits_queries(symbols, max_len=None):
    """Read-only `splits_calendar` SQL queries for `symbols`, grouped so every query stays at or under
    `max_len` (default `split_check.MAX_SQL`) characters. None when `symbols` is empty."""
    syms = sorted(set(symbols))
    if not syms:
        return None
    build = lambda grp: (
        f"SELECT symbol, date, numerator, denominator FROM splits_calendar "
        f"WHERE symbol IN ({sql_list([x[0] for x in grp])})",
    )
    return [g[0] for g in grouped([(s,) for s in syms], build, max_len or MAX_SQL)]


def _exclude_clause(exclude_symbols):
    ex = sorted({str(s).strip().strip("'") for s in exclude_symbols if s})
    return f"symbol NOT IN ({sql_list(ex)})" if ex else "TRUE"


def closed_days(con, exclude_symbols=()):
    """Closed `trade_epoch` values in `prices_cache`, using check T's thresholds (`DATA_CHECKS_V1`) over a
    rolling +/-`CLOSED_SPAN_DAYS` window, excluding benchmark rows."""
    keep = _exclude_clause(exclude_symbols)
    rows = con.execute(f"""
        WITH cnt AS (
            SELECT CAST(trade_epoch AS BIGINT) AS trade_epoch,
                   COUNT(DISTINCT symbol) FILTER (WHERE volume > 0) AS tr
            FROM prices_cache
            WHERE {keep}
            GROUP BY trade_epoch
        )
        SELECT a.trade_epoch
        FROM cnt a
        JOIN cnt b
          ON b.trade_epoch <> a.trade_epoch
         AND abs(b.trade_epoch - a.trade_epoch) <= {CLOSED_SPAN_DAYS * 86400}
        GROUP BY a.trade_epoch, a.tr
        HAVING COUNT(b.trade_epoch) >= {CLOSED_MIN_OTHER}
           AND median(b.tr) >= {CLOSED_MIN_REF}
           AND a.tr < {CLOSED_RATIO} * median(b.tr)
    """).fetchall()
    return {int(r[0]) for r in rows}


def _open_daily_sql(where_sql):
    return f"""
        SELECT symbol, CAST(trade_epoch AS BIGINT) AS trade_epoch, close, high, adjClose, volume
        FROM prices_cache
        WHERE {where_sql}
          AND close > 0 AND high > 0 AND adjClose > 0
        QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, trade_epoch
                                   ORDER BY adjClose DESC, close DESC, volume DESC NULLS LAST, high DESC) = 1
    """


def _step_symbols(con, closed, exclude_symbols=()):
    """Symbols in `prices_cache` with at least one open-day adjacent close move of `STEP` or more."""
    conds = [_exclude_clause(exclude_symbols)]
    params = []
    if closed:
        conds.append("CAST(trade_epoch AS BIGINT) NOT IN (SELECT UNNEST(?::BIGINT[]))")
        params.append(sorted(closed))
    rows = con.execute(f"""
        WITH d AS (
            SELECT symbol, close,
                   LAG(close) OVER (PARTITION BY symbol ORDER BY trade_epoch) AS p_close
            FROM ({_open_daily_sql(" AND ".join(conds))})
        )
        SELECT DISTINCT symbol
        FROM d
        WHERE p_close > 0 AND abs(ln(close / p_close)) >= {STEP}
    """, params).fetchall()
    return {r[0] for r in rows}


def daily_sequences(con, symbols, closed):
    """`{symbol: [(trade_epoch, close, high, adjClose, volume)]}` on open days, one bar per day (highest
    adjClose, then highest close), sorted by `trade_epoch`."""
    syms = sorted(set(symbols))
    if not syms:
        return {}
    conds = ["symbol IN (SELECT UNNEST(?::VARCHAR[]))"]
    params = [syms]
    if closed:
        conds.append("CAST(trade_epoch AS BIGINT) NOT IN (SELECT UNNEST(?::BIGINT[]))")
        params.append(sorted(closed))
    rows = con.execute(f"""
        {_open_daily_sql(" AND ".join(conds))}
        ORDER BY symbol, trade_epoch
    """, params).fetchall()
    out = collections.defaultdict(list)
    for s, ts, c, h, a, v in rows:
        out[s].append((int(ts), float(c), float(h), float(a), v))
    return dict(out)


def split_side(c_step, a_step, pf):
    """`'clear'`, `'ambiguous'`, or `None`: whether close's step `c_step` at a split row's bar (with adjClose
    step `a_step`) carries the row's price factor `pf = den / num`. Large ratios (`|ln(pf)| >= CLEAR_PF_LOG`)
    are either `'clear'` or `None`; only small ratios (`MIN_PF_LOG < |ln(pf)| < CLEAR_PF_LOG`) can be
    `'ambiguous'`."""
    lp = abs(math.log(pf))
    if c_step <= 0 or a_step <= 0 or lp <= MIN_PF_LOG:
        return None
    tol = STEP_TOL if lp >= CLEAR_PF_LOG else lp / 2
    step = abs(math.log(c_step / pf)) < tol
    drift = abs(math.log(c_step / a_step / pf)) < lp / 2 and abs(math.log(a_step)) < lp / 2
    if lp >= CLEAR_PF_LOG:
        return "clear" if (step or drift) else None
    if step and drift:
        return "clear"
    if step or drift or abs(math.log(c_step / pf)) < abs(math.log(c_step)):
        return "ambiguous"
    return None


def test_split_rows(seqs, split_rows):
    """Absorption verdict of every calendar split row against `seqs` (open-day daily bars)."""
    out = []
    eps_by = {s: [b[0] for b in seq] for s, seq in seqs.items()}
    for r in split_rows:
        s, d0 = r["symbol"], str(r["date"])[:10]
        num, den = r.get("numerator"), r.get("denominator")
        rec = {"symbol": s, "date": d0, "ratio": f"{num}:{den}"}
        if not num or not den or float(num) <= 0 or float(den) <= 0:
            out.append({**rec, "verdict": "untestable", "why": "no ratio"})
            continue
        pf = float(den) / float(num)
        rec["pf"] = pf
        seq = seqs.get(s) or []
        i = bisect.bisect_left(eps_by.get(s, ()), epoch(d0))
        if i == 0 or i >= len(seq):
            out.append({**rec, "verdict": "untestable", "why": "no bar on both sides in the cache"})
            continue
        lp = abs(math.log(pf))
        if lp <= MIN_PF_LOG:
            out.append({**rec, "verdict": "untestable", "why": "ratio within 5% of 1"})
            continue
        prev, cur = seq[i - 1], seq[i]
        c_st, h_st, a_st = cur[1] / prev[1], cur[2] / prev[2], cur[3] / prev[3]
        cs = split_side(c_st, a_st, pf)
        hwc = abs(math.log(h_st / c_st)) < STEP_TOL
        rec.update({"bar_epoch": cur[0], "prev_epoch": prev[0], "gap_days": round((cur[0] - prev[0]) / 86400),
                    "close_step": c_st, "high_step": h_st, "adj_step": a_st,
                    "close_side": cs, "high_with_close": hwc})
        step_epoch = cur[0]
        if lp >= CLEAR_PF_LOG and not (cs == "clear" and hwc):
            near = [
                j for j in range(max(1, i - OFF_DATE_BARS), min(len(seq), i + OFF_DATE_BARS + 1))
                if j != i
                and split_side(seq[j][1] / seq[j - 1][1], seq[j][3] / seq[j - 1][3], pf) == "clear"
                and abs(math.log((seq[j][2] / seq[j - 1][2]) / (seq[j][1] / seq[j - 1][1]))) < STEP_TOL
            ]
            if near:
                j = near[0]
                rec.update({"off_date_epoch": seq[j][0],
                            "off_close_step": seq[j][1] / seq[j - 1][1],
                            "off_high_step": seq[j][2] / seq[j - 1][2],
                            "off_adj_step": seq[j][3] / seq[j - 1][3]})
                step_epoch = seq[j][0]
        if cs == "clear" and hwc:
            rec["verdict"] = "unabsorbed"
        elif "off_date_epoch" in rec:
            rec["verdict"] = "unabsorbed, off date"
        elif cs == "clear":
            rec["verdict"] = "close only"
        elif cs == "ambiguous":
            rec["verdict"] = "ambiguous" if hwc else "close only"
        else:
            rec["verdict"] = "absorbed"
        rec["fix_pf"] = pf if rec["verdict"] in ("unabsorbed", "unabsorbed, off date") else None
        rec["amb_pf"] = pf if rec["verdict"] == "ambiguous" else None
        rec["step_epoch"] = step_epoch
        rec["day"] = day_iso(step_epoch)
        rec["key"] = f"{s}:{rec['day']}"
        out.append(rec)
    return out


def find_uncalendared_steps(seqs, split_rows, matched_steps=()):
    """One-day close steps of `STEP` or more at a round ratio with high stepping the same, no calendar row
    within `SPLIT_DAYS` days, not in `matched_steps` (`(symbol, step_epoch)` pairs already claimed by a
    calendar split), and not netted by reversal within `REVERSAL_BARS` trading days (reversing steps and
    their earliest opposite partner net out in pairs, as in `split_check.classify`)."""
    cal = collections.defaultdict(list)
    for r in split_rows:
        if r.get("symbol") and r.get("date"):
            cal[r["symbol"]].append(epoch(str(r["date"])[:10]))
    claimed = set(matched_steps)
    out = []
    for s, seq in sorted(seqs.items()):
        raw = []
        for i in range(1, len(seq)):
            c_st = seq[i][1] / seq[i - 1][1]
            lc = math.log(c_st)
            if -STEP < lc < STEP:
                continue
            back = [math.log(seq[j][1] / seq[i][1]) for j in range(i + 1, min(i + 1 + REVERSAL_BARS, len(seq)))]
            k = next((k for k, b in enumerate(back) if abs(b + lc) < REVERSAL_TOL * abs(lc)), None)
            raw.append({
                "i": i, "bar_epoch": seq[i][0], "close_step": c_st,
                "high_step": seq[i][2] / seq[i - 1][2], "adj_step": seq[i][3] / seq[i - 1][3],
                "reverses": k is not None, "undone_by": None if k is None else seq[i + 1 + k][0],
            })
        netted = set()
        for idx, c in enumerate(raw):
            if c["reverses"] and idx not in netted:
                netted.add(idx)
                lc = math.log(c["close_step"])
                partner = next(
                    (j for j in range(idx + 1, len(raw))
                     if abs(math.log(raw[j]["close_step"]) + lc) < REVERSAL_TOL * abs(lc)
                     and raw[j]["bar_epoch"] <= c["undone_by"]),
                    None,
                )
                if partner is not None:
                    netted.add(partner)
        cal_s = cal.get(s, ())
        for idx, c in enumerate(raw):
            if idx in netted:
                continue
            c_st, h_st, a_st, ts = c["close_step"], c["high_step"], c["adj_step"], c["bar_epoch"]
            if (s, ts) in claimed:
                continue
            kk = c_st if c_st >= 1 else 1 / c_st
            if not any(abs(kk / q - 1) < ROUND_TOL for q in ROUND):
                continue
            if abs(math.log(h_st / c_st)) >= STEP_TOL:
                continue
            if any(abs(ts - x) <= SPLIT_DAYS * 86400 for x in cal_s):
                continue
            d_str = day_iso(ts)
            out.append({
                "symbol": s, "bar_epoch": ts, "step_epoch": ts, "day": d_str, "key": f"{s}:{d_str}",
                "close_step": c_st, "high_step": h_st, "adj_step": a_st,
                "adj_flat": abs(math.log(a_st)) < STEP_TOL,
                "fix_pf": c_st, "verdict": "uncalendared step", "pf": c_st,
            })
    return out


def _dedup_events_by_step(events):
    """Keep at most one event per `(symbol, step_epoch)` (first wins, preserving precedence)."""
    seen, out = set(), []
    for e in events:
        k = (e["symbol"], e["step_epoch"])
        if k not in seen:
            seen.add(k)
            out.append(e)
    return out


def in_lookback(ev, frame):
    return frame is not None and frame["frame_start"] < ev["step_epoch"] <= frame["signal_epoch"]


def rebuilt_ratio(frame, events):
    """`close / max(high * factor)` over the open-day rows belonging to `frame`, dividing each event's step
    out of the rows strictly before it (`high * pf_use` for rows with `trade_epoch < step_epoch`)."""
    hi = 0.0
    for ts, h in frame["bars"]:
        f = 1.0
        for ev in events:
            if ts < ev["step_epoch"]:
                f *= ev["pf_use"]
        if h * f > hi:
            hi = h * f
    return frame["close"] / hi if hi > 0 else None


def lookback_frames(con, dates, symbols, bt, closed=(), clips=None):
    """`{(rebalance_iso, symbol): {frame_start, signal_epoch, close, bars}}` matching the topic's exact
    252-bar signal frame. Apply the topic's daily bar rule, if any, before numbering rows. `bars`
    holds only the open-day `(trade_epoch, high)` rows from that frame."""
    syms = sorted(set(symbols))
    if not syms or not dates:
        return {}
    clip_sql = bt._frame_start_sql(clips) if clips and hasattr(bt, "_frame_start_sql") else "TRUE"
    daily_rule = getattr(bt, "DAILY_BAR_QUALIFY", "")
    closed_set = set(closed)
    out = {}
    for r_str in dates:
        r_date = dt.date.fromisoformat(r_str)
        start = utc_epoch(r_date - dt.timedelta(days=bt.HIGH_WINDOW_FETCH))
        target = utc_epoch(r_date)
        floor = utc_epoch(r_date - dt.timedelta(days=bt.SIGNAL_TOLERANCE_DAYS))
        rows = con.execute(f"""
            WITH daily AS (
                SELECT *
                FROM prices_cache
                WHERE symbol IN (SELECT UNNEST(?::VARCHAR[]))
                  AND trade_epoch >= {start}
                  AND trade_epoch <= {target}
                  AND {clip_sql}
                {daily_rule}
            ),
            ord AS (
                SELECT symbol, CAST(trade_epoch AS BIGINT) AS trade_epoch, close, high, volume,
                       ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY trade_epoch, close, high, volume DESC NULLS LAST) AS rn,
                       MAX(high) OVER w AS high_52w,
                       COUNT(*) OVER w AS row_count,
                       CAST(MIN(trade_epoch) OVER w AS BIGINT) AS frame_start
                FROM daily
                WINDOW w AS (PARTITION BY symbol ORDER BY trade_epoch, close, high, volume DESC NULLS LAST
                             ROWS BETWEEN 251 PRECEDING AND CURRENT ROW)
            ),
            sig AS (
                SELECT symbol, trade_epoch AS signal_epoch, close, frame_start, rn AS sig_rn
                FROM ord
                WHERE trade_epoch <= {target} AND trade_epoch >= {floor} AND volume > 0
                QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY trade_epoch DESC, close DESC NULLS LAST,
                                           high_52w DESC NULLS LAST, row_count DESC) = 1
            )
            SELECT s.symbol, s.signal_epoch, s.close, s.frame_start, o.trade_epoch, o.high
            FROM sig s
            JOIN ord o ON o.symbol = s.symbol AND o.rn BETWEEN s.sig_rn - 251 AND s.sig_rn
            WHERE s.close IS NOT NULL AND s.close > 0
            ORDER BY s.symbol, o.rn
        """, [syms]).fetchall()
        for sym, se, cl, fs, b_ts, b_hi in rows:
            key = (r_str, sym)
            rec = out.get(key)
            if rec is None:
                rec = {"signal_epoch": int(se), "close": float(cl), "frame_start": int(fs), "bars": []}
                out[key] = rec
            if int(b_ts) not in closed_set and b_hi is not None and b_hi > 0:
                rec["bars"].append((int(b_ts), float(b_hi)))
    return out


def price_entry(ep, xp, min_entry_price):
    """Raw return of an entering name (`xp / ep - 1`), or None if unpriced or below `min_entry_price`.
    No return cap (ported data-checks topics set `max_single_return=None`)."""
    if not entry_usable(ep, min_entry_price) or xp is None or xp <= 0:
        return None
    return xp / ep - 1.0


def _dedup_splits(split_rows, cache_syms, fetch_lo, fetch_hi):
    seen, out = set(), []
    for r in split_rows:
        s = r.get("symbol")
        if not s or s not in cache_syms or not r.get("date"):
            continue
        d0 = str(r["date"])[:10]
        if not (fetch_lo < d0 <= fetch_hi):
            continue
        num = float(r["numerator"]) if r.get("numerator") is not None else None
        den = float(r["denominator"]) if r.get("denominator") is not None else None
        k = (s, d0, num, den)
        if k not in seen:
            seen.add(k)
            out.append(r)
    return out


def _reconstructed_maps(res):
    """`(hand_rebuilt, ltp_fills)` keyed by `(symbol, rebalance_date_iso)` for reconstructing booked returns
    when a results file omits `holdings_full`."""
    hand = {}
    for e in (res.get("data_checks") or {}).get("events", []):
        if e.get("check") == "hand" and e.get("kind") == "rebuilt" and e.get("booked") is not None:
            hand[(e["symbol"], str(e["rebalance_date"])[:10])] = float(e["booked"])
    fills = {}
    if res.get("exit_method") == "ltp":
        for f in (res.get("ltp") or {}).get("fills", []):
            ep, xp = f.get("entry_price"), f.get("ltp")
            if ep and xp and ep > 0 and xp > 0 and f.get("entry_date"):
                fills[(f["symbol"], str(f["entry_date"])[:10])] = float(xp) / float(ep) - 1.0
    return hand, fills


def _booked_returns(p, con, r_str, r_date, x_date, offset_days, x_off, min_entry_price, hand_map, ltp_map):
    hf = p.get("holdings_full")
    if hf:
        return {h["symbol"]: h["return"] for h in hf if h.get("booked", True)}
    if invested(p):
        syms_b = sorted(held_symbols(p) - {""})
        need = [s for s in syms_b if (s, r_str) not in hand_map and (s, r_str) not in ltp_map]
        ep_b = get_prices(con, need, r_date, offset_days=offset_days) if need else {}
        xp_b = get_prices(con, need, x_date, offset_days=x_off) if need else {}
        out = {}
        for s in syms_b:
            if (s, r_str) in hand_map:
                out[s] = hand_map[(s, r_str)]
            elif (s, r_str) in ltp_map:
                out[s] = ltp_map[(s, r_str)]
            else:
                v = price_entry(ep_b.get(s), xp_b.get(s), min_entry_price)
                if v is not None:
                    out[s] = v
        return out
    return {}


def _scaled_ratio(ratio, base, reb):
    """Apply the open-day rebuild ratio without introducing float drift on exact ties."""
    if reb == base:
        return ratio
    if abs(ratio - base) <= 1e-12:
        return reb
    return ratio * (reb / base)


def _export_event(e):
    c_step = e["off_close_step"] if "off_close_step" in e else e.get("close_step")
    rec = {
        "key": e["key"], "day": e["day"], "pf": round(e["pf_use"], 4),
        "close_step": round(c_step or 0, 4), "verdict": e.get("verdict"), "ratio": e.get("ratio"),
    }
    if "off_close_step" in e and e.get("date"):
        rec["calendar_date"] = e["date"]
    return rec


def _eval_arms(res, con, pdata, ranked_by_r, frames, arms, bt, win, offset_days,
               gate_bad_dates=(), exclude_keys=()):
    """Evaluate every arm over `pdata`: returns `(arms_summary, raw_d_excess, quarters, repro, moved_keys)`."""
    top_n = bt.MAX_STOCKS
    excl = set(exclude_keys)
    bad_dates = set(gate_bad_dates)
    hand_map, ltp_map = _reconstructed_maps(res)

    by_arm = {}
    for arm, evs in arms.items():
        for e in evs:
            if e["key"] not in excl:
                by_arm.setdefault(arm, {}).setdefault(e["symbol"], []).append(e)

    rets = {arm: [] for arm in ARMS}
    quarters, moved_keys = [], set()
    for p in pdata:
        r_str = p["rebalance_date"][:10]
        r_date = dt.date.fromisoformat(r_str)
        x_date = dt.date.fromisoformat(p["exit_date"][:10])
        x_off = 0 if p.get("partial") else win.exit_offset(x_date, offset_days)
        r0 = p["portfolio_return"]
        ranked = ranked_by_r[r_str]
        top = [s for s, _, _ in ranked[:top_n]]

        hits = []
        for s, _mcap, ratio in ranked:
            if not any(s in by_arm.get(a, {}) for a in ARMS):
                continue
            frame = frames.get((r_str, s))
            if frame is None:
                continue
            base = None
            for arm in ARMS:
                use = [e for e in by_arm.get(arm, {}).get(s, ()) if in_lookback(e, frame)]
                if not use:
                    continue
                if base is None:
                    base = rebuilt_ratio(frame, ())
                if not base:
                    continue
                reb = rebuilt_ratio(frame, use)
                if reb is None:
                    continue
                hits.append({
                    "arm": arm, "symbol": s, "ratio": ratio,
                    "new_ratio": _scaled_ratio(ratio, base, reb),
                    "events": [_export_event(e) for e in use],
                })

        booked = _booked_returns(p, con, r_str, r_date, x_date, offset_days, x_off,
                                 bt.MIN_ENTRY_PRICE, hand_map, ltp_map)

        q = {"rebalance": r_str, "ranked": len(ranked), "held": p.get("stocks_held"),
             "hits": len({h["symbol"] for h in hits})}
        for arm in ARMS:
            new = {h["symbol"]: h["new_ratio"] for h in hits if h["arm"] == arm}
            order = sorted(
                ranked,
                key=lambda t: (-new.get(t[0], t[2]), -(t[1] if t[1] is not None else -math.inf), t[0]),
            )
            ntop = [s for s, _, _ in order[:top_n]]
            enter = sorted(set(ntop) - set(top))
            leave = sorted(set(top) - set(ntop))
            r_new, priced = r0, None
            if (enter or leave) and r0 is not None:
                ep_both = get_prices(con, sorted(set(top) | set(ntop)), r_date, offset_days=offset_days) if (top or ntop) else {}
                buyable_old = sum(1 for s in top if entry_usable(ep_both.get(s), bt.MIN_ENTRY_PRICE))
                buyable_new = sum(1 for s in ntop if entry_usable(ep_both.get(s), bt.MIN_ENTRY_PRICE))
                old_invested = len(top) >= bt.MIN_STOCKS and buyable_old >= bt.MIN_STOCKS
                new_invested = len(ntop) >= bt.MIN_STOCKS and buyable_new >= bt.MIN_STOCKS
                if not new_invested:
                    if booked and old_invested:
                        r_new = 0.0
                        priced = {
                            "transition": "to_cash", "buyable_old": buyable_old, "buyable_new": buyable_new,
                            "enter": {s: None for s in enter},
                            "leave_booked": {s: round(booked[s], 4) for s in leave if s in booked},
                            "d_return_pp": round(100 * (r_new - r0), 3),
                        }
                    elif booked:
                        priced = {
                            "baseline_mismatch": True, "buyable_old": buyable_old, "buyable_new": buyable_new,
                            "enter": {s: None for s in enter},
                            "leave_booked": {s: round(booked[s], 4) for s in leave if s in booked},
                            "d_return_pp": 0.0,
                        }
                elif not booked:
                    if not old_invested:
                        xp_ntop = get_prices(con, ntop, x_date, offset_days=x_off)
                        new_map = {s: v for s in ntop
                                   if (v := price_entry(ep_both.get(s), xp_ntop.get(s), bt.MIN_ENTRY_PRICE)) is not None}
                        r_new = sum(new_map.values()) / len(new_map) if new_map else 0.0
                        priced = {
                            "transition": "to_invested", "buyable_old": buyable_old, "buyable_new": buyable_new,
                            "enter": {s: (None if s not in new_map else round(new_map[s], 4)) for s in enter},
                            "leave_booked": {},
                            "d_return_pp": round(100 * (r_new - r0), 3),
                        }
                    else:
                        priced = {
                            "baseline_mismatch": True, "buyable_old": buyable_old, "buyable_new": buyable_new,
                            "enter": {}, "leave_booked": {}, "d_return_pp": 0.0,
                        }
                else:
                    xp_ent = get_prices(con, enter, x_date, offset_days=x_off) if enter else {}
                    added = {s: price_entry(ep_both.get(s), xp_ent.get(s), bt.MIN_ENTRY_PRICE) for s in enter}
                    new_map = {s: v for s, v in booked.items() if s not in leave}
                    for s, v in added.items():
                        if s not in new_map and v is not None:
                            new_map[s] = v
                    if new_map and booked:
                        r_new = r0 + sum(new_map.values()) / len(new_map) - sum(booked.values()) / len(booked)
                    priced = {
                        "enter": {s: (None if v is None else round(v, 4)) for s, v in added.items()},
                        "leave_booked": {s: round(booked[s], 4) for s in leave if s in booked},
                        "d_return_pp": round(100 * (r_new - r0), 3),
                    }
                if priced is not None and r_str in bad_dates:
                    priced["baseline_mismatch"] = True
            if enter or leave:
                arm_hits = [h for h in hits if h["arm"] == arm and h["new_ratio"] != h["ratio"]
                            and (h["symbol"] in enter or h["symbol"] in leave)]
                for h in arm_hits:
                    for ev in h["events"]:
                        moved_keys.add(ev["key"])
                q[arm] = {"enter": enter, "leave": leave, "priced": priced, "hits": arm_hits}
            rets[arm].append(r_new)
        quarters.append(q)

    rows = _rows(res)
    at = {p["rebalance_date"]: i for i, p in enumerate(pdata)}
    if rows:
        c0, x0 = _cagr_excess(res, rows, [p["portfolio_return"] for p in rows])
        arms_out, raw_dx = {}, {}
        for arm in ARMS:
            c, x = _cagr_excess(res, rows, [rets[arm][at[p["rebalance_date"]]] for p in rows])
            dx = x - x0
            raw_dx[arm] = dx
            arms_out[arm] = {
                "cagr": round(c, 4), "excess": round(x, 4), "d_excess": round(dx, 4),
                "quarters_moved": sum(1 for q in quarters if arm in q),
                "names_in": sum(len(q[arm]["enter"]) for q in quarters if arm in q),
            }
        repro = {"cagr": round(c0, 4), "excess": round(x0, 4)}
    else:
        repro = {"cagr": None, "excess": None}
        raw_dx = {arm: 0.0 for arm in ARMS}
        arms_out = {arm: {"cagr": None, "excess": None, "d_excess": 0.0,
                          "quarters_moved": sum(1 for q in quarters if arm in q),
                          "names_in": sum(len(q[arm]["enter"]) for q in quarters if arm in q)} for arm in ARMS}
    return arms_out, raw_dx, quarters, repro, moved_keys


def scan_leg(res, con, split_rows, bt, exchanges, rules=None, offset_days=1, not_artifact=()):
    """Scan one leg offline from its results dict, populated DuckDB `con` and `split_rows`."""
    pdata = res.get("period_data") or []
    dc_mode = (res.get("data_checks") or {}).get("mode", "uncapped")
    if rules is None:
        rules = bt.leg_rules(exchanges, data_checks=dc_mode, full_holdings=False)
        u_syms = [r[0] for r in con.execute("SELECT symbol FROM universe").fetchall()]
        rules["ur"].sector_rows([{"symbol": s, "non_ordinary": None, "cik": None} for s in u_syms])
    floor, dc, ur = rules["mktcap_min"], rules["dc"], rules["ur"]
    end_str = res.get("end_date")
    win = RunWindow(end_date=dt.date.fromisoformat(end_str), requested=end_str) if end_str else RunWindow.typed()
    bench = bench_symbols(exchanges)

    cache_syms = {r[0] for r in con.execute(
        f"SELECT DISTINCT symbol FROM prices_cache WHERE {_exclude_clause(bench)}"
    ).fetchall()}
    closed = closed_days(con, exclude_symbols=bench)
    if pdata:
        fetch_lo = plus(min(p["rebalance_date"][:10] for p in pdata), -bt.HIGH_WINDOW_FETCH)
        fetch_hi = max(p["exit_date"][:10] for p in pdata)
    else:
        fetch_lo, fetch_hi = "0000-01-01", "9999-12-31"
    rows = _dedup_splits(split_rows, cache_syms, fetch_lo, fetch_hi)

    cand_syms = {r["symbol"] for r in rows} | _step_symbols(con, closed, exclude_symbols=bench)
    seqs = daily_sequences(con, cand_syms, closed)
    tested = test_split_rows(seqs, rows)

    cal_unabs = _dedup_events_by_step([dict(t, pf_use=t["fix_pf"]) for t in tested if t.get("fix_pf")])
    cal_unabs_steps = {(e["symbol"], e["step_epoch"]) for e in cal_unabs}
    cal_amb = _dedup_events_by_step([
        dict(t, pf_use=t["amb_pf"]) for t in tested
        if t.get("amb_pf") and (t["symbol"], t["step_epoch"]) not in cal_unabs_steps
    ])
    matched_cal_steps = cal_unabs_steps | {(e["symbol"], e["step_epoch"]) for e in cal_amb}
    steps = find_uncalendared_steps(seqs, rows, matched_steps=matched_cal_steps)

    arms = {
        "calendar_unabsorbed": cal_unabs,
        "calendar_ambiguous": cal_amb,
        "step_adj_flat": [dict(t, pf_use=t["fix_pf"]) for t in steps if t["adj_flat"]],
        "step_adj_too": [dict(t, pf_use=t["fix_pf"]) for t in steps if not t["adj_flat"]],
    }
    arms["all"] = _dedup_events_by_step([e for k in ALL_ARMS for e in arms[k]])

    event_syms = {e["symbol"] for evs in arms.values() for e in evs}
    clips = {s: ur.starts[s][0] for s in ur.clips} if ur is not None else {}
    dates = [p["rebalance_date"][:10] for p in pdata]
    frames = lookback_frames(con, dates, event_syms, bt, closed=closed, clips=clips)

    ranked_by_r, gate_bad = {}, []
    for p in pdata:
        r_str = p["rebalance_date"][:10]
        r_date = dt.date.fromisoformat(r_str)
        ranked = bt.screen_stocks(con, r_date, floor, offset_days=offset_days, dc=dc, ur=ur, top_n=None)
        ranked_by_r[r_str] = ranked
        top = [s for s, _, _ in ranked[:bt.MAX_STOCKS]]
        top_set = set(top)
        hf = p.get("holdings_full")
        if hf:
            listed = {h["symbol"] for h in hf if h.get("booked", True)}
        elif invested(p):
            listed = held_symbols(p) - {""}
        else:
            listed = set()
        if listed and not listed <= top_set:
            gate_bad.append({"rebalance": r_str, "missing": sorted(listed - top_set)})
        elif not listed and p.get("stocks_held") == 0 and len(top) >= bt.MIN_STOCKS:
            ep_top = get_prices(con, top, r_date, offset_days=offset_days)
            buyable_old = sum(1 for s in top if entry_usable(ep_top.get(s), bt.MIN_ENTRY_PRICE))
            if buyable_old >= bt.MIN_STOCKS:
                gate_bad.append({"rebalance": r_str, "missing": [], "cash_mismatch": True,
                                 "buyable_top": buyable_old})
    bad_dates = {g["rebalance"] for g in gate_bad}

    every_arms, cur_raw_dx, quarters, repro, cur_moved = _eval_arms(
        res, con, pdata, ranked_by_r, frames, arms, bt, win, offset_days, gate_bad_dates=bad_dates)
    requested = set(not_artifact)
    matched = set()
    confirmed_arms = every_arms
    while True:
        newly = (requested - matched) & cur_moved
        if not newly:
            break
        matched |= newly
        confirmed_arms, cur_raw_dx, quarters, repro, cur_moved = _eval_arms(
            res, con, pdata, ranked_by_r, frames, arms, bt, win, offset_days,
            gate_bad_dates=bad_dates, exclude_keys=matched)

    over = [f"{arm} moves the leg's excess {cur_raw_dx[arm]:+.3f}pp"
            for arm in ARMS if abs(cur_raw_dx[arm]) >= BAR]
    verdicts = {v: sum(1 for t in tested if t["verdict"] == v) for v in sorted({t["verdict"] for t in tested})}
    return {
        "universe": res["universe"],
        "exchanges": list(exchanges),
        "frequency": res["frequency"],
        "periods_per_year": PPY[res["frequency"]],
        "floor": floor,
        "closed_days": len(closed),
        "split_rows": len(rows),
        "verdicts": verdicts,
        "events": {arm: len(evs) for arm, evs in arms.items()},
        "stored": [(res.get("portfolio") or {}).get("cagr"), (res.get("comparison") or {}).get("excess_cagr")],
        "recompounded": [None if repro["cagr"] is None else round(repro["cagr"], 2),
                         None if repro["excess"] is None else round(repro["excess"], 2)],
        "repro": repro,
        "bar": BAR,
        "verdict": "over the bar" if over else "under the bar",
        "over_bar": over,
        "not_artifact": sorted(matched),
        "arms": confirmed_arms,
        "every_candidate": every_arms,
        "gate_bad": gate_bad,
        "quarters": quarters,
    }


def report_lines(key, leg):
    out = [
        f"{key}: stored {leg['stored']}, recompounded {leg['recompounded']}, "
        f"closed days {leg['closed_days']}, split rows {leg['split_rows']} {leg['verdicts']}, "
        f"gate misses {len(leg['gate_bad'])}: {leg['verdict']}"
    ]
    for arm in ARMS:
        a, ev = leg["arms"][arm], leg["every_candidate"][arm]
        extra = f" (every candidate {ev['d_excess']:+.3f}pp)" if leg["not_artifact"] else ""
        ex_s = "N/A" if a["excess"] is None else f"{a['excess']:+.2f}%"
        out.append(f"  {arm:20s} events {leg['events'][arm]:4d}, quarters moved {a['quarters_moved']:2d}, "
                   f"names in {a['names_in']:2d}, excess {ex_s} ({a['d_excess']:+.3f}pp){extra}")
    for q in leg["quarters"]:
        for arm in ARMS:
            if arm == "all" or arm not in q:
                continue
            m = q[arm]
            dpp = (m.get("priced") or {}).get("d_return_pp")
            keys = sorted({ev["key"] for h in m["hits"] for ev in h["events"]})
            out.append(f"    {q['rebalance']} [{arm}] +{m['enter']} -{m['leave']} "
                       f"d_ret {dpp if dpp is not None else 'N/A'}pp keys={keys}")
    if leg["not_artifact"]:
        out.append(f"  no change, a person's call: {', '.join(leg['not_artifact'])}")
    if leg["gate_bad"]:
        out.append(f"  WARNING: {len(leg['gate_bad'])} quarters had booked names outside the recomputed top N")
    out += [f"  OVER THE BAR: {o}" for o in leg["over_bar"]]
    return out


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("results", nargs="+", help="results files (a leg each)")
    ap.add_argument("--json", required=True, metavar="OUT", help="the record, one entry per leg")
    ap.add_argument("--topic", default=None, help="topic folder (default: inferred from <topic>/results/<file>)")
    ap.add_argument("--not-artifact", action="append", default=[], metavar="SYMBOL:DATE",
                    help="a candidate event a person called no change (repeatable)")
    ap.add_argument("--no-next-day", action="store_true", help="same-day execution (offset_days=0)")
    ap.add_argument("--api-key", default=None, help="API key override (default: CR_API_KEY)")
    ap.add_argument("--base-url", default=None, help="API base URL override")
    ap.add_argument("--verbose", action="store_true", help="verbose fetch output")
    args = ap.parse_args(argv)

    try:
        topic = infer_topic(args.results, args.topic)
        bt = load_topic(topic)
    except (ValueError, FileNotFoundError, AttributeError) as e:
        ap.error(str(e))
    offset_days = 0 if args.no_next_day else 1

    from cr_client import CetaResearch
    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    report = {"topic": topic, "bar": BAR, "not_artifact": args.not_artifact, "legs": {}}

    for path in args.results:
        with open(path) as fh:
            res = json.load(fh)
        exchanges = exchanges_for(res)
        pdata = res.get("period_data") or []
        rebalance_dates = ([dt.date.fromisoformat(p["rebalance_date"][:10]) for p in pdata]
                           + [dt.date.fromisoformat(pdata[-1]["exit_date"][:10])]) if pdata else []
        dc_mode = (res.get("data_checks") or {}).get("mode", "uncapped")
        rules = bt.leg_rules(exchanges, data_checks=dc_mode, full_holdings=False)
        end_str = res.get("end_date")
        win = RunWindow(end_date=dt.date.fromisoformat(end_str), requested=end_str) if end_str else RunWindow.typed()

        con = bt.fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=args.verbose,
                                    mktcap_min=rules["mktcap_min"], dc=rules["dc"], ur=rules["ur"],
                                    win=win, lag=saved_lag(res, rules["lag"]))
        if con is None:
            raise RuntimeError(f"fetch_data_via_api returned no data for {path}")
        try:
            bench = bench_symbols(exchanges)
            syms = [r[0] for r in con.execute(
                f"SELECT DISTINCT symbol FROM prices_cache WHERE {_exclude_clause(bench)}"
            ).fetchall()]
            split_rows = []
            for sql in splits_queries(syms) or ():
                split_rows += cr.query(sql, verbose=False, timeout=600) or []
            leg = scan_leg(res, con, split_rows, bt, exchanges, rules=rules,
                           offset_days=offset_days, not_artifact=args.not_artifact)
        finally:
            con.close()
        key = leg_key(report["legs"], leg["universe"], path)
        report["legs"][key] = {"file": path, **leg}
        print("\n".join(report_lines(key, leg)), flush=True)

    unmatched = set(args.not_artifact) - {k for leg in report["legs"].values() for k in leg["not_artifact"]}
    if unmatched:
        ap.error(f"--not-artifact matches no candidate: {', '.join(sorted(unmatched))}")
    with open(args.json, "w") as fh:
        json.dump(report, fh, indent=1, default=str)


if __name__ == "__main__":
    main()
