#!/usr/bin/env python3
"""The topics on the run window, end to end on test_data_checks.py's synthetic SET leg.

  1 BYTES    each topic already on the run window at the base (defensive-quality, cyclical-timing,
             deleveraging, asset-growth, fcf-conversion, 52-week-high, dividend-growth and rising-yield), at both refs with
             --end-year 2025, writes the same results files, byte for byte: drop, ltp, both and ltp with full
             holdings through run_single, and ltp through main() (--exchange SET, CetaResearch patched to the fake
             client), 40 files. 52-week-high runs on its own copy of the leg with daily bars
             (test_data_checks.wh52_source). fcf-conversion's and 52-week-high's are compared with
             data_checks.rules.factor_hand taken out (HAND_LIST_OUT), since a topic's results PR grows the
             hand list, and a topic whose lag rule is new or of another version at HEAD without that block and its
             guard's rule sentence (without_moved_lag, held to its own cases in lag_strip_failures); a grown hand
             list must compare equal, another data-checks key changed must not, and each wrong removal in
             STRIP_MUTANTS must fail that. A topic whose data checks are of another version at HEAD is compared
             without that version, its hand lists and its fill-list counts (test_data_checks.without_moved_checks, held to its own
             cases in checks_strip_failures). The base
             runs in a subprocess on its own tree (its .py files archived to a temp dir) and its own
             test_data_checks.py, with the shared modules checked to load from there
  2 WINDOW   with FY2025 rows and 2026 bars to 2026-11-10 added, each topic runs pinned to 2026-11-06
             and through RunWindow.latest (run day 2026-11-09), 52-week-high on its own copy of the leg
             with daily bars (quarterly), dividend-growth on its own copy with dividends to 2025, rising-yield
             on its own copy with its yields set on the 2025 rows:
               the leg's keys and values, every row marked and only the last partial
               the partial row's window exits on the end date, and the benchmark's too
               a held name that stops trading before the end date (and trades again after it) fills
               under ltp from its entry bar to its last bar before the end date, and drop drops it
               a zero-volume line on the end date takes the missing-exit path
               annual_returns hold full years, partial_year closes the identity, CAGR uses span_years
               drop, ltp and both pass gate_ltp's stage-a and the results scanners
               latest equals the pin apart from end_date_requested and the data_end keys
               main() takes --end-date; a run held in cash (too few screened, or too few buyable at
               entry) marks its partial row too and rounds each benchmark return to six places.
               The data checks read the end date's bars
  3 SCRIPTS  the moved topics call no generate_rebalance_dates
  4 MUTANTS  each wiring of the run window in defensive-quality, broken in a copy, fails a check

Usage:  python scripts/test_latest_window_topics.py [--base REF]   (REF defaults to the merge base with origin/main)
"""
import argparse
import ast
import contextlib
import io
import json
import math
import os
import subprocess
import sys
import tarfile
import tempfile
from datetime import date, timedelta
from unittest.mock import patch

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import data_utils as du   # noqa: E402
import scan_results_invariant as sri   # noqa: E402
import test_data_checks as tdc   # noqa: E402
from gate_ltp import check_stage_a, first_diff   # noqa: E402
from window_mutants import mutated   # noqa: E402

TOPICS = ("defensive-quality", "cyclical-timing", "deleveraging", "asset-growth", "fcf-conversion", "52-week-high",
          "dividend-growth", "rising-yield")
FREQ = tdc.FREQ   # the quarterly topics: deleveraging and 52-week-high
UNPRICED_TOPICS = ("defensive-quality", "asset-growth", "fcf-conversion", "52-week-high",   # cash rows: None, or the list
                   "dividend-growth", "rising-yield")
# the partial period's unpriced names: DLST.BK (delisted in 2018, no entry price), and on 52-week-high, which ranks on
# prices and never screens DLST.BK then, its leg's line with no entry bar
UNPRICED = {"52-week-high": [tdc.WH52_UNPRICED]}
END, TODAY = date(2026, 11, 6), date(2026, 11, 9)
HALT, ZEROV = "A03.BK", "A04.BK"   # stops trading after 2026-10-30 (back on 11-09); no volume on END
LEGS = {"SET": (["SET"], "^SET.BK")}
PARTIAL = {   # the partial period each topic's grid gives on END
    "annual": {"rebalance_date": "2026-07-01", "entry_day": "2026-07-02", "exit_date": "2026-11-06",
               "days": 127, "period_days": 365, "fraction": 0.347945},
    "quarterly": {"rebalance_date": "2026-10-01", "entry_day": "2026-10-02", "exit_date": "2026-11-06",
                  "days": 35, "period_days": 92, "fraction": 0.380435},
}
PROVENANCE = ("end_date_requested", "data_end", "data_end_by_market", "data_end_checked_at")
FAIL = []


def check(cond, what):
    if not cond:
        FAIL.append(what)
        print(f"  FAIL {what}")
    return cond


# ---------------------------------------------------------------- 1 bytes

RUNNER = r'''
import contextlib, io, os, sys
tree, out = sys.argv[1], sys.argv[2]
sys.path.insert(0, sys.argv[3])
import duckdb_threads
sys.path.pop(0)
sys.path[:0] = [tree, os.path.join(tree, "scripts")]
import data_utils, metrics
if os.path.exists(os.path.join(tree, "window_backtest.py")):
    import window_backtest
    assert os.path.realpath(window_backtest.__file__).startswith(os.path.realpath(tree))
import test_data_checks as tdc
for m in (data_utils, metrics, tdc):
    assert os.path.realpath(m.__file__).startswith(os.path.realpath(tree)), m.__file__
head = hasattr(data_utils, "RunWindow")
synthetic = tdc.synthetic_source()
for topic, src in (("defensive-quality", tdc.defensive_source()), ("cyclical-timing", synthetic),
                   ("deleveraging", synthetic), ("asset-growth", tdc.asset_growth_source()),
                   ("fcf-conversion", tdc.fcf_source()), ("52-week-high", tdc.wh52_source()),
                   ("dividend-growth", tdc.dg_source()), ("rising-yield", tdc.ry_source())):
    for run_mode, full in (("drop", False), ("ltp", False), ("both", False), ("ltp", True)):
        tdc.run_topic(topic, src, run_mode, "on", out, full_holdings=full)
    mod = tdc.load_topic(topic)
    mod.CetaResearch = lambda src=src, **kw: tdc.FakeClient(src)
    sys.argv = ["main", "--exchange", "SET", "--output", os.path.join(out, topic + ".main.json"),
                "--exit-method", "ltp"] + (["--end-year", "2025"] if head else [])
    with contextlib.redirect_stdout(io.StringIO()):
        mod.main()
'''


# A topic's results PR grows the hand list (data_utils.FACTOR_HAND), which every dc-3 file records under
# data_checks.rules.factor_hand, so these topics' files are compared with it taken out.
HAND_LIST_OUT = ("fcf-conversion", "52-week-high")
HAND_LIST = (("data_checks", "rules", "factor_hand"),)
# Wrong removals (the paths taken out), each of which strip_failures must fault.
STRIP_MUTANTS = {"nothing taken out": (), "the whole rules block taken out": (("data_checks", "rules"),),
                 "all of data_checks taken out": (("data_checks",),)}

# Guards whose rule sentence names the window FY rows are read in.
LAG_WORDED = ("prior_year_guard", "statement_pair_guard")


def comparable(name, data, out=HAND_LIST):
    """A results file's bytes as section 1 compares them: a HAND_LIST_OUT topic's re-dumped with each `out` path
    taken out (json.dump's indent=2, as the runs write it), any other file as written."""
    if name.split(".")[0] not in HAND_LIST_OUT:
        return data
    obj = json.loads(data)
    for path in out:
        node = obj
        for k in path[:-1]:
            node = node.get(k, {})
        node.pop(path[-1], None)
    return json.dumps(obj, indent=2).encode()


def without_moved_lag(base, head):
    """Both files re-dumped without what a move onto a lag rule rewrites, when the head's lag_rule block is new or of
    another version: that block, and the sentence each guard states its window in (LAG_WORDED). Every other key must
    still match. Otherwise both as given."""
    b, h = json.loads(base), json.loads(head)
    if "lag_rule" not in h or b.get("lag_rule", {}).get("version") == h["lag_rule"]["version"]:
        return base, head
    for d in (b, h):
        d.pop("lag_rule", None)
    for guard in LAG_WORDED:
        for d in (b, h):
            d.get(guard, {}).pop("rule", None)
    return json.dumps(b, indent=2).encode(), json.dumps(h, indent=2).encode()


def guard_strip_failures():
    """tdc.without_new_guards on small files: a block the head gains compares equal; a changed or lost block, or a changed
    result beside a new one, doesn't."""
    def same(base, head):
        a, b = tdc.without_new_guards(json.dumps(base).encode(), json.dumps(head).encode())
        return a == b
    guard = {"prior_year_guard": {"dropped": 1}}
    cases = [("a new guard", same({"cagr": 1}, {"cagr": 1, **guard}), True),
             ("a new guard and a result changed", same({"cagr": 1}, {"cagr": 2, **guard}), False),
             ("a guard's count changed", same({"cagr": 1, "prior_year_guard": {"dropped": 0}}, {"cagr": 1, **guard}), False),
             ("a guard lost", same({"cagr": 1, **guard}, {"cagr": 1}), False)]
    return [f"{what} compares {'equal' if got else 'unequal'}" for what, got, want in cases if got != want]


def lag_strip_failures():
    """without_moved_lag on small files: a new block or version and a reworded guard compare equal; a changed count or
    result doesn't, nor does a reworded guard or a changed block under one version, nor a block the head lost."""
    def lag(version, rows=1):
        return {"lag_rule": {"version": version, "rows": rows}}

    def same(head, base_lag=None):
        base = {"cagr": 1, "prior_year_guard": {"rule": "old", "total": 2}, **(base_lag or {})}
        a, b = without_moved_lag(json.dumps(base).encode(), json.dumps(head).encode())
        return a == b
    moved = {"cagr": 1, "prior_year_guard": {"rule": "new", "total": 2}, **lag("b")}
    worded = {**moved, "prior_year_guard": {"rule": "old", "total": 2}}
    cases = [("a new lag_rule block and a reworded guard", same(moved), True),
             ("a guard's count changed", same({**moved, "prior_year_guard": {"rule": "new", "total": 3}}), False),
             ("a result changed", same({**moved, "cagr": 2}), False),
             ("a block of another version and a reworded guard", same(moved, lag("a")), True),
             ("another version and a result changed", same({**moved, "cagr": 2}, lag("a")), False),
             ("a guard reworded with the same version on both sides", same(moved, lag("b")), False),
             ("the same version with another row count", same(worded, lag("b", 2)), False),
             ("the same block on both sides", same(worded, lag("b")), True),
             ("a block the head lost", same({k: v for k, v in worded.items() if k != "lag_rule"}, lag("a")), False),
             ("a guard reworded with no block", same({k: v for k, v in moved.items() if k != "lag_rule"}), False)]
    return [f"{what} compares {'equal' if got else 'unequal'}" for what, got, want in cases if got != want]


def checks_strip_failures():
    """tdc.without_moved_checks on small files: another version with its lists and counts compares equal; a changed
    result, another changed rule, a changed fill, or a changed list under one version doesn't."""
    base = {"cagr": 1, "data_checks": {"version": "dc-3", "rules": {"band": 1, "factor_hand": {"rule": "a"}}},
            "ltp": {"fills": [{"ltp": 2.0}]}}

    def same(cagr=1, version="dc-4", band=1, ltp=2.0, rule="b"):
        head = {"cagr": cagr, "data_checks": {"version": version, "rules": {
            "band": band, "factor_hand": {"rule": rule}, **({"fill_hand": {}} if version != "dc-3" else {})}},
            "ltp": {"fills": [{"ltp": ltp}], **({"fill_hand_rebuilt": 0} if version != "dc-3" else {})}}
        a, b = tdc.without_moved_checks(json.dumps(base).encode(), json.dumps(head).encode())
        return a == b
    cases = [("another version", same(), True), ("another version and a result changed", same(cagr=2), False),
             ("another version and another rule changed", same(band=2), False),
             ("another version and a fill changed", same(ltp=3.0), False),
             ("the same version with another list", same(version="dc-3"), False),
             ("the same version and list", same(version="dc-3", rule="a"), True)]
    return [f"data checks, {what} compares {'equal' if got else 'unequal'}" for what, got, want in cases if got != want]


def strip_failures(name, data, out=HAND_LIST):
    """The removal on one fcf-conversion file: a copy with a hand-list entry added compares equal to it, and a copy
    with another data_checks key changed (rules.fetch_window_days, version) doesn't."""
    obj, f = json.loads(data), []
    grown = json.loads(data)
    grown["data_checks"]["rules"]["factor_hand"]["entries"].append({"symbol": "NEW.SA", "kind": "real"})
    if comparable(name, data, out) != comparable(name, json.dumps(grown, indent=2).encode(), out):
        f.append(f"{name}: a grown hand list compares apart")
    for keys, value in ((("rules", "fetch_window_days"), obj["data_checks"]["rules"]["fetch_window_days"] + 1),
                        (("version",), "dc-x")):
        other = json.loads(data)
        node = other["data_checks"]
        for k in keys[:-1]:
            node = node[k]
        node[keys[-1]] = value
        if comparable(name, data, out) == comparable(name, json.dumps(other, indent=2).encode(), out):
            f.append(f"{name}: data_checks.{'.'.join(keys)} changed compares equal")
    return f


def bytes_failures(ref, tmp):
    """Base and HEAD write the same files, byte for byte (comparable's)."""
    f = []
    base = os.path.join(tmp, "base")
    os.makedirs(base)
    tar = subprocess.run(["git", "archive", "--format=tar", ref, "--", "*.py"], cwd=ROOT, capture_output=True,
                         check=True).stdout
    with tarfile.open(fileobj=io.BytesIO(tar)) as t:
        t.extractall(base, filter="data")
    runner = os.path.join(tmp, "runner.py")
    with open(runner, "w") as fh:
        fh.write(RUNNER)
    env = {"PATH": os.environ.get("PATH", ""), "HOME": os.environ.get("HOME", ""), "PYTHONHASHSEED": "0",
           "OPENBLAS_NUM_THREADS": os.environ["OPENBLAS_NUM_THREADS"]}   # duckdb_threads set it, or the user did
    outs, procs = {}, {}
    for side, tree in (("base", base), ("head", ROOT)):
        outs[side] = os.path.join(tmp, f"out_{side}")
        os.makedirs(outs[side])
        procs[side] = subprocess.Popen([sys.executable, runner, tree, outs[side], os.path.join(ROOT, "scripts")],
                                       cwd=tmp, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for side, p in procs.items():
        log, _ = p.communicate(timeout=1800)
        if p.returncode:
            return [f"the {side} runs failed: {log[-2000:]}"]
    names = sorted(os.listdir(outs["base"]))
    if names != sorted(os.listdir(outs["head"])) or len(names) != 5 * len(TOPICS):
        return [f"files differ: base {names}, head {sorted(os.listdir(outs['head']))}"]
    for n in names:
        a, b = tdc.without_moved_checks(*without_moved_lag(*tdc.without_new_guards(
            *(comparable(n, open(os.path.join(outs[s], n), "rb").read()) for s in ("base", "head")))))
        if a != b:
            f.append(f"{n} differs: {first_diff(json.loads(a), json.loads(b))}")
    probe = "fcf-conversion.ltp.on.json"
    with open(os.path.join(outs["head"], probe), "rb") as fh:
        data = fh.read()
    f += strip_failures(probe, data)
    f += [f"strip mutant {k} passes" for k, out in STRIP_MUTANTS.items() if not strip_failures(probe, data, out)]
    return f


# ---------------------------------------------------------------- 2 window

def extend(src):
    """FY2025 rows (copies of FY2024 with revenue up 5% and D/E down 15%, so every signal still fires) and
    2026 bars: the quarterly grid windows, then every weekday from 2026-10-13 to 2026-11-10."""
    e25 = tdc.ep(date(2025, 12, 31))
    tweak = {"income_statement": {"revenue": "revenue * 1.05", "filingDate": "'2026-03-01'"},
             "financial_ratios": {"debtToEquityRatio": "debtToEquityRatio * 0.85"}}
    tables = {r[0] for r in src.execute("SELECT table_name FROM information_schema.tables").fetchall()}
    for t in ("key_metrics", "income_statement", "financial_ratios", "cash_flow_statement", "balance_sheet"):
        if t in tables:
            rep = {"date": "'2025-12-31'", "dateEpoch": str(e25), **tweak.get(t, {})}
            src.execute(f"INSERT INTO {t} SELECT * REPLACE ({', '.join(f'{v} AS {k}' for k, v in rep.items())})"
                        f" FROM {t} WHERE date = '2024-12-31'")
    syms = [r[0] for r in src.execute("SELECT DISTINCT symbol FROM stock_eod WHERE date >= '2025-10-01'"
                                      " ORDER BY 1").fetchall()]
    days = sorted({d for g in du.generate_rebalance_dates(2026, 2026, "quarterly")
                   for d in tdc.weekdays(g, g + timedelta(days=11))}
                  | set(tdc.weekdays(date(2026, 10, 13), date(2026, 11, 10))))
    rows = []
    for day in days:
        for s in syms:
            if s == "^SET.BK":
                p, v = 1000.0 + day.toordinal() % 97, 0.0
            elif s == "SPY":
                p, v = 300.0 + day.toordinal() % 89, 1e7
            elif s == HALT and date(2026, 10, 30) < day <= END:
                continue
            else:
                p, v = tdc.price(s, day), (0.0 if s == ZEROV and day == END else 1e5)
            rows.append((s, day.isoformat(), tdc.ep(day), p, p, v))
    src.executemany("INSERT INTO stock_eod VALUES (?, ?, ?, ?, ?, ?)", rows)
    return src


def sources():
    synthetic = extend(tdc.synthetic_source())
    return {"defensive-quality": extend(tdc.defensive_source()), "cyclical-timing": synthetic, "deleveraging": synthetic,
            "asset-growth": extend(tdc.asset_growth_source()),
            "fcf-conversion": tdc.vary(extend(tdc.fcf_source())),   # dc-3's rule S: the 2026 bars vary too
            "52-week-high": tdc.wh52_source(extend(tdc.synthetic_source())),   # its daily bars added after 2026's
            "dividend-growth": tdc.dg_source(extend(tdc.synthetic_source())),   # dividends to 2025, its bars varied
            "rising-yield": tdc.ry_source(extend(tdc.synthetic_source()))}     # its yields set on the 2025 rows too


_WINDOWS = {}   # one window per fixture and kind: run_single copies it (for_leg) before grid() changes it


def window(src, kind):
    key = (id(src), kind)
    if key not in _WINDOWS:
        client = tdc.FakeClient(src)
        with contextlib.redirect_stderr(io.StringIO()):
            _WINDOWS[key] = (du.RunWindow.pinned(client, LEGS, END, today=TODAY) if kind == "pin"
                             else du.RunWindow.latest(client, LEGS, today=TODAY))
    return _WINDOWS[key]


def run(mod, topic, src, run_mode, win, tmp, name, full=True):
    return tdc.run_topic(topic, src, run_mode, "on", tmp, full_holdings=full, win=win, tag=f".{name}", mod=mod)[0]


def bench_close(src, d):
    return src.execute("SELECT adjClose FROM stock_eod WHERE symbol = '^SET.BK' AND date = ?",
                       [d.isoformat()]).fetchone()[0]


def leg_failures(topic, r, src):
    """The interface's keys and the partial row on a pinned file r (ltp, full holdings)."""
    f = []
    ppy = {"annual": 1, "quarterly": 4}[FREQ.get(topic, "annual")]
    part = PARTIAL[FREQ.get(topic, "annual")]
    n = r["n_periods"]
    want = {"end_date_requested": "2026-11-06", "end_date": "2026-11-06", "priced_to": "2026-11-06", "data_end": None,
            "data_end_by_market": None, "data_end_checked_at": None, "full_periods": n - 1,
            "span_years": round((n - 1 + part["fraction"]) / ppy, 6), "partial_period": part,
            "measured_end": "2026-11-06", "requested_end": "2026-11-06"}
    for k, v in want.items():
        if r.get(k) != v:
            f.append(f"{topic}: {k} {r.get(k)!r}, want {v!r}")
    if r.get("years") != round(want["span_years"], 1):
        f.append(f"{topic}: years {r.get('years')}, want {round(want['span_years'], 1)}")
    rows = r["period_data"]
    if [x.get("partial") for x in rows] != [False] * (len(rows) - 1) + [True]:
        f.append(f"{topic}: partial flags {[x.get('partial') for x in rows][-3:]}, not every row marked")
    last = rows[-1]
    if last.get("fraction") != part["fraction"] or last["rebalance_date"] != part["rebalance_date"]:
        f.append(f"{topic}: last row {last['rebalance_date']} fraction {last.get('fraction')}")
    entry = date.fromisoformat(part["entry_day"])
    want_b = round(bench_close(src, END) / bench_close(src, entry) - 1, 6)
    if last["spy_return"] is None or abs(last["spy_return"] - want_b) > 1e-6:
        f.append(f"{topic}: partial benchmark return {last['spy_return']}, want the close on the end date {want_b}")
    held = {h["symbol"]: h for h in last.get("holdings_full") or []}
    if HALT not in held or ZEROV not in held:
        return f + [f"{topic}: {HALT} or {ZEROV} not held in the partial period: the fixture's premise"]
    for s, h in held.items():
        if s in (HALT, ZEROV):
            continue
        if (h["exit"], h["exit_bar"]) != ("window", "2026-11-06"):
            f.append(f"{topic}: {s} exits {h['exit']} on {h['exit_bar']}, want the window bar on the end date")
    # the data checks read the end date's bar too: ZEROV's no-volume bar there is a lost exit
    if (last.get("exits_lost") or 0) < 1:
        f.append(f"{topic}: the partial row's exits_lost {last.get('exits_lost')}: T's end-date window not read")
    fills = {x["symbol"]: x for x in r["ltp"]["fills"] if x["entry_date"] == part["rebalance_date"]}
    for s, last_bar in ((HALT, "2026-10-30"), (ZEROV, "2026-11-05")):
        x = fills.get(s)
        if not x or (x["entry_bar"], x["last_bar"]) != (part["entry_day"], last_bar):
            f.append(f"{topic}: {s} fill {x and (x['entry_bar'], x['last_bar'])}, want ({part['entry_day']}, {last_bar})")
        if held[s]["exit"] != "last_traded":
            f.append(f"{topic}: {s} exits from the {held[s]['exit']}, want its last traded bar")
    ann, py = r["annual_returns"], r["partial_year"]
    if py is None or py["year"] != 2026 or any(a["year"] >= 2026 for a in ann) or py["end"] != "2026-11-06":
        return f + [f"{topic}: partial_year {py}, annual_returns to {ann[-1]['year'] if ann else None}"]
    for side, key in (("portfolio", "portfolio"), ("spy", "spy")):
        g = math.prod(1 + a[key] / 100 for a in ann) * (1 + py[key] / 100)
        if not math.isclose(g, 1 + r[side]["total_return"] / 100, rel_tol=1e-3):
            f.append(f"{topic}: {side} annual rows x partial_year {(g - 1) * 100:.2f}, total {r[side]['total_return']}")
        cagr = ((1 + r[side]["total_return"] / 100) ** (1 / r["span_years"]) - 1) * 100
        if abs(cagr - r[side]["cagr"]) > 0.011:
            f.append(f"{topic}: {side} CAGR {r[side]['cagr']}, want {cagr:.2f} over span_years")
    return f


def window_failures(topic, mod_of, src, tmp, tag="", full_check=True):
    """mod_of(): a fresh topic module. The pinned runs' checks, and (full_check) latest, main() and cash.
    Without full_check (a mutant) it stops at the ltp run's first failure."""
    f = []
    runs = {"ltp": run(mod_of(), topic, src, "ltp", window(src, "pin"), tmp, f"pin.ltp{tag}")}
    f += leg_failures(topic, runs["ltp"], src)
    if f and not full_check:
        return f
    runs.update({m: run(mod_of(), topic, src, m, window(src, "pin"), tmp, f"pin.{m}{tag}") for m in ("drop", "both")})
    held = {h["symbol"] for h in runs["drop"]["period_data"][-1].get("holdings_full") or []}
    if held & {HALT, ZEROV}:
        f.append(f"{topic}: drop books {sorted(held & {HALT, ZEROV})} in the partial period")
    g = {"topic": topic, "pairs": [{"published_cagr_path": "portfolio.cagr", "ltp_block_path": "ltp"}]}
    _, probs = check_stage_a(g, runs["both"], runs["drop"], runs["ltp"], with_ltp=True)
    f += [f"{topic} stage-a: {p}" for p in probs]
    hits, counts = [], {}
    sri.walk(runs["drop"], "", topic, hits, counts, False)
    sri.funnel_scan(runs["drop"], "", topic, hits, {})
    if hits or counts.get("nodes") != 1:
        f.append(f"{topic}: scanners {counts} {hits}")
    if not full_check:
        return f
    latest = run(mod_of(), topic, src, "ltp", window(src, "latest"), tmp, "latest")
    if (latest["data_end"], latest["data_end_by_market"], latest["end_date_requested"]) != \
            ("2026-11-06", {"SET": "2026-11-06"}, "latest") or not latest["data_end_checked_at"]:
        f.append(f"{topic}: latest provenance {[latest.get(k) for k in PROVENANCE]}")
    strip = lambda x: {k: v for k, v in x.items() if k not in PROVENANCE}
    if strip(latest) != strip(runs["ltp"]):
        f.append(f"{topic}: latest differs from the pin: {first_diff(strip(latest), strip(runs['ltp']))}")
    mod = mod_of()
    out = os.path.join(tmp, f"{topic}.main.json")
    mod.CetaResearch = lambda **kw: tdc.FakeClient(src)
    argv = sys.argv
    sys.argv = ["main", "--exchange", "SET", "--end-date", "2026-11-06", "--output", out, "--exit-method", "ltp"]
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            mod.main()
    finally:
        sys.argv = argv
    m = json.load(open(out))
    if (m.get("end_date"), m.get("end_date_requested"), m.get("partial_period")) != \
            ("2026-11-06", "2026-11-06", PARTIAL[FREQ.get(topic, "annual")]):
        f.append(f"{topic}: main() --end-date: {m.get('end_date')} {m.get('partial_period')}")
    return f + cash_failures(topic, mod_of, src, tmp)


def benchmark_failures(mod):
    """Cover missing and high-precision benchmarks on all three paths before run_leg filters the rows."""
    dates = [END - timedelta(days=i) for i in range(3, -1, -1)]
    picks = [(f"S{i}", 1e9, 0.15) for i in range(mod.MIN_STOCKS)]
    mod.screen_stocks = lambda con, day, *a, **k: [] if day == dates[0] else picks
    mod.get_prices = lambda con, symbols, day, **k: {} if day == dates[1] else dict.fromkeys(symbols, 10.0)
    value = -0.007518998899003764
    f = []
    for win in (du.RunWindow.typed(2025), du.RunWindow(end_date=END)):
        for bench in (None, value):
            mod.get_benchmark_return = lambda *a, **k: bench
            rows = mod.run_backtest(None, dates, 0, use_costs=False, win=win)
            rounded = round(bench, 6) if bench is not None else None
            cash = bench if win.legacy else rounded
            got = [(r["entry_buyable"], r["spy_return"]) for r in rows]
            want = [(None, cash), (0, cash), (mod.MIN_STOCKS, rounded)]
            if got != want:
                f.append(f"benchmark on cash and invested rows: {got}, want {want}")
    return f


def cash_failures(topic, mod_of, src, tmp, tag=""):
    """A run held in cash marks its partial row too, through both cash branches: too few names screened
    (MIN_STOCKS raised), and too few buyable at entry (entry_buyable replaced), whose data checks read the
    end date's bars."""
    f = []
    for name in ("cash.screen", "cash.buyable"):
        mod = mod_of()
        if name == "cash.screen":
            mod.MIN_STOCKS = 10 ** 6
            change = contextlib.nullcontext()
        else:
            change = patch.object(mod.window_backtest, "entry_buyable", return_value=0)
        with change:
            c = run(mod, topic, src, "ltp", window(src, "pin"), tmp, name + tag, full=False)
        last = c["period_data"][-1]
        entry = date.fromisoformat(PARTIAL[FREQ.get(topic, "annual")]["entry_day"])
        expected = round(bench_close(src, END) / bench_close(src, entry) - 1, 6)
        if last["spy_return"] != expected or any(r["stocks_held"] or
                (r["spy_return"] is not None and r["spy_return"] != round(r["spy_return"], 6))
                for r in c["period_data"]):
            f.append(f"{topic} {name}: expected an all-cash run with six-decimal benchmarks, last {expected}")
        if (last.get("partial"), last.get("fraction"), last["stocks_held"], c["full_periods"]) != \
                (True, PARTIAL[FREQ.get(topic, "annual")]["fraction"], 0, c["n_periods"] - 1):
            f.append(f"{topic} {name}: partial row {last.get('partial')} {last.get('fraction')} {last['stocks_held']}")
        if name == "cash.buyable" and (last.get("exits_lost") or 0) < 1:
            f.append(f"{topic} {name}: exits_lost {last.get('exits_lost')}: T's end-date window not read")
        want = None if name == "cash.screen" else UNPRICED.get(topic, ["DLST.BK"])
        if topic in UNPRICED_TOPICS and last.get("entry_unpriced", "missing") != want:
            f.append(f"{topic} {name}: entry_unpriced {last.get('entry_unpriced', 'missing')!r}, want {want!r}")
    return f


# ---------------------------------------------------------------- 3 scripts

def scripts_failures():
    f = []
    for t in TOPICS:
        tree = ast.parse(open(tdc.load_topic(t).__file__).read())
        calls = [n.lineno for n in ast.walk(tree) if isinstance(n, ast.Call)
                 and getattr(n.func, "id", getattr(n.func, "attr", None)) == "generate_rebalance_dates"]
        if calls:
            f.append(f"{t} calls generate_rebalance_dates at lines {calls}")
    return f


# ---------------------------------------------------------------- 4 mutants

MUTANTS = [   # (name, old text, new text) in the shared run or defensive-quality's fetch
    ("benchmark exit priced next day", "offset_days=offset_days, exit_offset_days=x_off)", "offset_days=offset_days)"),
    ("cash benchmark not rounded", "cash_benchmark = bench_return if win.legacy else _six(bench_return)",
     "cash_benchmark = bench_return"),
    ("missing benchmark zero-filled", "round(value, 6) if value is not None else None",
     "round(value, 6) if value is not None else 0.0"),
    ("legacy cash benchmark rounded", "bench_return if win.legacy else _six(bench_return)", "_six(bench_return)"),
    ("stock exits priced next day", "exit_prices = get_prices(con, symbols, exit_date, offset_days=x_off)",
     "exit_prices = get_prices(con, symbols, exit_date, offset_days=offset_days)"),
    ("rows unmarked", "        win.mark(results)\n", "\n"),
    ("fetch past the end date", "end = win.fetch_end(d, 11)", "end = d + timedelta(days=11)"),
    ("data checks read the next day", "held=True,\n                  exit_offset_days=x_off)", "held=True)"),
    ("the cash branch's data checks read the next day", "held=False,\n                      exit_offset_days=x_off)",
     "held=False)"),
    ("CAGR over the period count", "risk_free_rate=risk_free_rate, fractions=fractions)",
     "risk_free_rate=risk_free_rate)"),
    ("keys not written", "**win.fields(con, benchmark_symbol, valid, periods_per_year, partial_year, offset_days),", ""),
]


def mutant_failures(src, tmp):
    f = []
    topic = "defensive-quality"
    src_text = open(tdc.load_topic(topic).__file__).read()
    for i, (name, old, new) in enumerate(MUTANTS):
        def mod_of():
            with mutated(src_text, [(old, new)]) as text:
                return tdc.topic_from_text(text, tmp, f"dq_mut{i}")
        # Resolve the anchors outside the crash handler. A missing anchor must fail the test.
        if benchmark_failures(mod_of()):
            continue
        try:
            caught = (window_failures("defensive-quality", mod_of, src, tmp, tag=f".m{i}", full_check=False)
                      or cash_failures("defensive-quality", mod_of, src, tmp, tag=f".m{i}"))
        except Exception:   # a crash is a caught mutant
            caught = ["crashed"]
        if not caught:
            f.append(f"mutant {name} passes every window check")
    return f


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default=None)
    a = ap.parse_args()
    ref = a.base or tdc.merge_base()
    print(f"base {ref[:12]}")
    with tempfile.TemporaryDirectory() as tmp:
        print("1 BYTES")
        for x in guard_strip_failures() + lag_strip_failures() + checks_strip_failures() + bytes_failures(ref, tmp):
            check(False, x)
        print("2 WINDOW")
        for x in benchmark_failures(tdc.load_topic("defensive-quality")):
            check(False, x)
        srcs = sources()
        for t in TOPICS:
            try:
                for x in window_failures(t, lambda t=t: tdc.load_topic(t), srcs[t], tmp):
                    check(False, x)
            except Exception as e:
                check(False, f"{t}: {type(e).__name__}: {e}")
        print("3 SCRIPTS")
        for x in scripts_failures():
            check(False, x)
        print("4 MUTANTS")
        for x in mutant_failures(srcs["defensive-quality"], tmp):
            check(False, x)
    print("FAIL" if FAIL else "PASS", f"({len(FAIL)} failures)")
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
