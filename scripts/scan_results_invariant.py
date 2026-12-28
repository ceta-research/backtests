#!/usr/bin/env python3
"""Scan the committed results corpus for arithmetically impossible period counts.

Blocker B006, verification LEG 3. Reads only; writes nothing. The results corpus
is gitignored-but-committed data and this task must not modify a byte of it, so an
UNCHANGED scan result is also the regression test for "no results file touched".

TWO REGIMES, because the corpus predates the convention:

  LEGACY (no `total_rebalances` key). Convention-free check ONLY: flag a negative
    invested_periods. Deliberately does NOT relate cash_periods to n_periods.
    That relation is the trap this whole blocker turns on -- see M5 below.

  B006 (`total_rebalances` present). Full invariant:
    cash + invested == total_rebalances,  and each of cash/invested/n_periods
    inside [0, total_rebalances].  n_periods is NEVER compared to cash_periods.

TWO DEFECTS, because the invariant check only sees one of them:

  (a) IMPOSSIBLE ARITHMETIC -- a negative invested_periods. The regimes above.
  (b) SILENT WINDOW TRUNCATION -- a leg measured over a fraction of its
      siblings' window. It leaves NO arithmetic trace whenever
      cash_periods <= n_periods, so (a)'s check is structurally blind to it and
      the topic renders in a ranked comparison under a footer claiming the full
      span. Detected separately by truncated_legs(): inside one
      exchange_comparison.json every leg shares a rebalance grid, so the file's
      maximum n_periods IS total_rebalances. Needs no new fields; works on
      legacy records. The two populations used to OVERLAP without either
      containing the other: 9 and 9 legs at 037ad42, 6 carrying both and 12 only
      (b) on 2026-10-13. Since the wave 3 Norway repairs none carries both and all
      19 truncated legs carry only (b), each labelled by its own record.

SELF-TEST, baked in so the scanner cannot rot into a no-op: the pass condition is
that it flags EXACTLY the known-bad nodes (1 since the wave 3 Norway repairs, 15
before them) and clears every 52-week-low node.
Teeth and false-positive control in one assertion. The truncation detector has
its own pair, against SYNTHETIC in-memory fixtures rather than corpus files, so
that it cannot silently degrade into agreeing with whatever the corpus says.

M5, THE FALSE-POSITIVE CONTROL (reproduced on real data during planning): swap the
legacy branch for the naive `i < 0 or c + i != n or c > n` and the scan flags 27
nodes (measured 2026-10-13) -- the 15 true bads PLUS 12 CORRECT records of
benchmark-truncated Norway legs: both 52-week-low OSL nodes (n=50, cash=84,
invested=11), prior art from commit 3c39bcb, and the rerun records of
deleveraging, fcf-compounders, fcf-yield, graham-number, volume-confirmed-momentum
and yield-gap. After the wave 3 installs (52-week-high and the 13 Norway drop-mode
repairs) it flags 42: the 1 true bad plus 41 correct truncated Norway records.
(At 037ad42 it was 24: the 22 true bads plus the two 52-week-low
nodes; 26 before graham-number's rerun rewrote norway_results.json from a legacy
record, n=11, cash=9, invested=2, into one with n=11, cash=8, invested=17, which
trips `c + i != n` alone.) 84 > 50 fires because cash is a full-window count and
n_periods is a metrics-window count. They are different populations on purpose.

Usage:  python scripts/scan_results_invariant.py [--naive] [--require-cohorts]
        --naive runs mutation M5 and is expected to FAIL the self-test.
        --require-cohorts lists the rerun inventory and rejects missing coverage
        or legacy cohort records. Compare the inventory with the planned legs.
"""
from datetime import date
import json
import math
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
from metrics import period_window_label  # noqa: E402

COHORTS = {
    "altman-z": ("safe", "distress"),
    "asset-light": ("light", "heavy"),
    "income-quality": ("high",),
    "margin-expansion": ("expanding", "contracting", "consecutive"),
    "roe-dupont": ("quality_roe", "margin_driven"),
    "sustained-roic": ("sustained",),
}
AUDITED_COHORTS = {COHORTS[topic] for topic in ("altman-z", "asset-light", "roe-dupont")}

# The known-bad node, as (topic-relative path, json pointer): 1 node, 1 topic.
# qarp's JNB leg is the separate 100%-cash class (no local index, nothing priced).
#
# It was 22 nodes / 13 pairs at 037ad42 and 15 nodes / 9 pairs on 2026-10-13.
# Reruns repaired 21 nodes in 12 topics, and a repaired record must leave this set
# (the self-test fails on a known-bad node that is no longer detected):
#   volume-confirmed-momentum (ddcf265, 2026-09-12): exchange_comparison.json /OSL
#     now passes (cash 40 + invested 9 = total_rebalances 49), and the rerun
#     deleted vcm_osl.json. Both entries were stale on main since then, so the
#     self-test failed there until this edit.
#   deleveraging, fcf-compounders (B005 stage B wave 2, 2026-10):
#     exchange_comparison.json /OSL and returns_OSL.json each.
#   fcf-yield (same wave): value-04-fcf-yield_norway.json.
#   B005 stage B wave 3 (2026-10), the Norway leg rerun with --exit-method drop to
#     match its sibling markets: earnings-consistency, ev-ebitda, ev-ebitda-relative,
#     relative-strength and value-momentum (exchange_comparison.json /OSL and
#     returns_OSL.json each), etf-underowned and garp (returns_OSL.json), and
#     oversold-quality (exchange_comparison.json /OSL and oversold_quality_osl.json).
#     Each record now carries total_rebalances, and cash + invested equals it.
# A regression in any of them still fails, as a node flagged that is not known-bad.
EXPECT_FLAGGED = {
    ("qarp/results/jnb_results.json", ""),
}
# Topic/universe pairs, for the human-readable summary (9 before wave 3).
EXPECT_PAIRS = 1
# Nodes that carry total_rebalances. 20 at 037ad42 (all 52-week-low); 395 after
# the first six wave 2 topics; 575 on 2026-10-13 with the other six (180 nodes: 93
# per-market files and 87 comparison nodes); 762 with B005 stage B wave 3: 160 from
# its six topics (52-week-high 36, defensive-quality 33, pairs-fundamentals 27,
# pairs-zscore 24, pairs-multi-pair 24, dcf-discount 16) and 27 from the 13 Norway
# repairs (two each, three in oversold-quality); 766 with 52-week-high's ASX and SAO
# (two per-market files and two comparison nodes). A mismatch prints a note, not a
# failure: it rises with every rerun.
EXPECT_B006_REGIME = 766


def check(rec, naive=False):
    n = rec.get("n_periods")
    c = rec.get("cash_periods")
    i = rec.get("invested_periods")
    tr = rec.get("total_rebalances")
    if not all(isinstance(v, int) and not isinstance(v, bool) for v in (n, c, i)):
        return None, None
    if naive:
        # MUTATION M5, and it must bypass regime detection to be honest. The
        # realistic mistake is a scanner written WITHOUT knowing that cash and
        # n_periods live in different populations -- it applies one naive rule
        # to every node. Gating the naive rule behind "no total_rebalances"
        # would make the mutation toothless here, because the prior art
        # (52-week-low) is precisely the data that already carries
        # total_rebalances. Verified at 037ad42: regime-gated M5 flagged 22 and
        # passed; this ungated form flagged 24 and correctly failed the self-test
        # (27 on 2026-10-13: 15 true bads plus 12 correct truncated records).
        regime = "b006" if isinstance(tr, int) else "legacy"
        if i < 0 or c + i != n or c > n:
            return regime, f"impossible (naive: n={n} c={c} i={i})"
        return regime, None
    if tr is None or not isinstance(tr, int):
        if i < 0:
            return "legacy", f"negative invested_periods ({i})"
        return "legacy", None
    if c + i != tr:
        return "b006", f"cash({c}) + invested({i}) != total_rebalances({tr})"
    if not 0 <= c <= tr:
        return "b006", f"cash_periods({c}) outside [0,{tr}]"
    if not 0 <= i <= tr:
        return "b006", f"invested_periods({i}) outside [0,{tr}]"
    if not 0 <= n <= tr:
        return "b006", f"n_periods({n}) > total_rebalances({tr})"
    return "b006", None


def _annual_span(record, window, count):
    """Each executed interval lasts one year. Skipped rebalances can leave gaps."""
    start, end = record[f"{window}_start"], record[f"{window}_end"]
    if not count and start is None and end is None:
        return None, None
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    if (not count or first.isoformat() != start or last.isoformat() != end
            or last.year - first.year < count or (count == 1 and last.year != first.year + 1)):
        raise ValueError(f"invalid {window} span")
    return first, last


def _cohort_window_problem(record, n, total):
    if (record.get("window_truncated") is not (n < total)
            or type(record.get("unmeasured_periods")) is not int or record["unmeasured_periods"] != total - n):
        return "missing or inconsistent measured window"
    try:
        start, end = _annual_span(record, "requested", total)
        first, last = _annual_span(record, "measured", n)
    except (KeyError, TypeError, ValueError):
        return "missing or invalid annual window dates"
    if n and not start <= first < last <= end:
        return "measured window outside requested dates"
    if n and (start < first) + (last < end) > total - n:
        return "too few unmeasured periods for the omitted endpoints"
    if record.get("window_label") != period_window_label(record):
        return "label disagrees with the measured window"
    if "error" in record:
        if (record["error"], n) not in (("No valid periods", 0), ("Need at least two valid periods", 1)):
            return f"unexpected error: {record['error']}"
        return None

    annual = record.get("annual_returns")
    if n < 2 or not isinstance(annual, list) or len(annual) != n:
        return "annual returns disagree with the measured count"
    years = []
    for row in annual:
        if not isinstance(row, dict) or type(row.get("year")) is not int:
            return "missing or invalid annual return year"
        spy = row.get("spy")
        if type(spy) is not int and not (type(spy) is float and math.isfinite(spy)):
            return "missing or invalid annual benchmark return"
        years.append(row["year"])
    if (years[0] != first.year or years[-1] + 1 != last.year
            or any(a >= b for a, b in zip(years, years[1:]))):
        return "annual return years disagree with the measured window"

    if "period_ltp_audit" in record:
        rows = record["period_ltp_audit"]
        if not isinstance(rows, list) or len(rows) != total or any(
                not isinstance(r, dict) or type(r.get("year")) is not int for r in rows):
            return "invalid period_ltp_audit for executed rebalances"
        audited = {r["year"] for r in rows}
        if (len(audited) != total or min(audited) != start.year or max(audited) + 1 != end.year
                or not audited.issuperset(years)):
            return "period_ltp_audit years disagree with requested or measured years"


def _survivor_problem(record, cash, suffix):
    """Only years without survivor evidence can add cash beyond the known zeros."""
    annual = record["annual_returns"]
    rows = record.get("period_ltp_audit", annual) if suffix else annual

    for name, reported in cash.items():
        field = name + "_count" + suffix
        counts = {r["year"]: r[field] for r in rows if field in r}
        if any(type(value) is not int or value < 0 for value in counts.values()):
            return f"invalid {field} survivor count"
        if suffix:
            for row in annual:
                counts.setdefault(row["year"], row[name + "_count"])
        elif len(counts) != len(annual):
            return f"missing {field} survivor count"
        low = sum(value == 0 for value in counts.values())
        high = low + (record["total_rebalances"] - len(counts))
        if not low <= reported <= high:
            return f"{name}{suffix}: cash({reported}) outside survivor bounds [{low},{high}]"


def cohort_problem(record, names):
    """Validate a new leg's shared window and each book against the same denominator."""
    n, total = record.get("n_periods"), record.get("total_rebalances")
    if type(n) is not int or type(total) is not int or not 0 <= n <= total:
        return "invalid measured or executed count"
    problem = _cohort_window_problem(record, n, total)
    if problem:
        return problem

    ltp = record.get("ltp", {})
    method = record.get("exit_method", "drop")
    if (not isinstance(ltp, dict) or method not in ("drop", "ltp", "both")
            or (method == "drop" and "ltp" in record)
            or (method != "drop" and ltp.get("exit_method") != method)):
        return "missing or inconsistent exit method"
    if method != "drop" and tuple(names) in AUDITED_COHORTS and "period_ltp_audit" not in record:
        return "missing period_ltp_audit"
    books = [(record, "")]
    if method == "both":
        books.append((ltp, "_ltp"))
    elif "cash_periods_ltp" in ltp or "invested_periods_ltp" in ltp:
        return "unexpected alternate counts"
    for book, suffix in books:
        cash, invested = (book.get(k + suffix) for k in ("cash_periods", "invested_periods"))
        if any(not isinstance(m, dict) or set(m) != set(names) for m in (cash, invested)):
            return f"incomplete cash or invested map{suffix}"
        for key in names:
            if type(cash[key]) is not int or type(invested[key]) is not int:
                return f"invalid {key}{suffix} count"
            _, problem = check(dict(n_periods=n, cash_periods=cash[key], invested_periods=invested[key],
                                    total_rebalances=total))
            if problem:
                return f"{key}{suffix}: {problem}"
        if "error" not in record:
            problem = _survivor_problem(record, cash, suffix)
            if problem:
                return problem


def cohort_scan(root, strict=False):
    """Read both standalone and comparison files. Only a verified success supplies coverage."""
    problems = []
    for topic, names in COHORTS.items():
        checked = legacy = errors = 0
        for path in sorted((root / topic / "results").glob("*.json")):
            rel = path.relative_to(root)
            try:
                data = json.loads(path.read_text())
            except (OSError, ValueError) as exc:
                problems.append(f"{rel}: {exc}")
                continue
            if not isinstance(data, dict) or not data:
                problems.append(f"{rel}: missing leg records")
                continue
            standalone = path.name != "exchange_comparison.json" and isinstance(data.get("universe"), str)
            legs = {data["universe"]: data} if standalone else data
            for market, record in legs.items():
                where = f"{rel} {market}"
                if not market.strip() or not isinstance(record, dict) or record.get("universe") != market:
                    problems.append(f"{where}: malformed leg")
                    continue
                if record == dict(universe=market, error="No data"):
                    status = "no data"
                    errors += 1
                elif not {"total_rebalances", "invested_periods", "n_periods", "window_label",
                          "window_truncated", "unmeasured_periods", "measured_start", "measured_end",
                          "requested_start", "requested_end"}.intersection(record):
                    if record.get("error") == "No valid periods" and "cash_periods" not in record:
                        errors += 1
                    elif ("error" not in record and isinstance(record.get("cash_periods"), dict)
                          and set(record["cash_periods"]) == set(names) and record.get("annual_returns")):
                        legacy += 1
                    else:
                        problems.append(f"{where}: missing accounting or unexpected error {record.get('error')!r}")
                        continue
                    status = "legacy"
                    if strict:
                        problems.append(f"{where}: rerun required")
                else:
                    problem = cohort_problem(record, names)
                    if problem:
                        problems.append(f"{where}: {problem}")
                        continue
                    if "error" in record:
                        status = record["error"]
                        errors += 1
                    else:
                        status = "checked"
                        checked += 1
                if strict:
                    print(f"  {where}: {status}")
        print(f"cohorts {topic}: {checked} checked, {legacy} legacy, {errors} errors")
        if strict and not checked:
            problems.append(f"{topic}: no verified successful legs")
    for problem in problems:
        print(f"  COHORT FAIL {problem}")
    return not problems


def walk(obj, ptr, rel, hits, counts, naive):
    if isinstance(obj, dict):
        if all(k in obj for k in ("n_periods", "cash_periods", "invested_periods")):
            regime, problem = check(obj, naive)
            if regime:
                counts[regime] = counts.get(regime, 0) + 1
                counts["nodes"] = counts.get("nodes", 0) + 1
                if problem:
                    hits.append((rel, ptr, problem, obj.get("n_periods"),
                                 obj.get("cash_periods"), obj.get("invested_periods"),
                                 obj.get("total_rebalances")))
        for k, v in obj.items():
            walk(v, f"{ptr}/{k}", rel, hits, counts, naive)


# ---------------------------------------------------------------------------
# DEFECT (b): silent window truncation.
#
# The invariant check above is structurally BLIND to this. It flags a negative
# invested_periods, which catches defect (a); truncation leaves no arithmetic
# trace at all whenever cash_periods <= n_periods, so a leg measured over half
# its siblings' window passes every check and renders in a ranked comparison
# under a footer claiming the full span.
#
# The detector needs no new fields and works on legacy records: inside one
# exchange_comparison.json every leg shares a rebalance grid, so the file's
# maximum n_periods IS total_rebalances. A leg materially below it was cut.
#
# 0.75, and >= 3 siblings: a two-leg file has no majority to compare against,
# and small differences are ordinary (a market that opened late, a delisting at
# the end). 0.75 is a blunt threshold chosen to surface HALF-window legs, which
# is the shape that actually misleads. A solo returns_*.json cannot express the
# comparison at all -- yield-gap was the live example until its rerun (bf2047d,
# 2026-09-11): its returns_OSL.json said n=25 while its exchange_comparison node
# said n=11, and only the latter (the one the charts read) was truncated.
# graham-number's norway_results.json (n=11 of 25, labelled window_truncated) is
# the current solo case: its comparison file has no OSL node, so it is not in
# EXPECT_TRUNCATED.
TRUNCATION_RATIO = 0.75
MIN_SIBLINGS = 3

# Every materially truncated leg in the corpus, as (path, pointer). All 19 are
# Norway (OSL), whose ^OSEAX benchmark has no price data before 2013. A rerun does
# not remove a leg from this set: the benchmark still starts in 2013, so the leg
# stays truncated and only its record becomes honest about it.
#   Since B005 stage B wave 3 (2026-10) every one is a record that labels itself:
#   total_rebalances, and window_truncated on all but 52-week-low. None carries
#   invested_periods < 0 any more, and none is a legacy record without a label.
#   On 2026-10-13 the set was 18 legs: 6 also in EXPECT_FLAGGED, 5 labelled rerun
#   records and 7 legacy records with no arithmetic trace and no label.
#   etf-underowned joined in wave 3: its published node was an older 20-period run
#   (n=20, not truncated); its rerun node is measured over 12 of 20 rebalances.
EXPECT_TRUNCATED = {
    # --- labelled by a rerun record before wave 3 ---
    ("52-week-low/results/exchange_comparison.json", "/OSL"),   # correct prior art
    ("deleveraging/results/exchange_comparison.json", "/OSL"),               # was (a)+(b)
    ("fcf-compounders/results/exchange_comparison.json", "/OSL"),            # was (a)+(b)
    ("volume-confirmed-momentum/results/exchange_comparison.json", "/OSL"),  # was (a)+(b)
    ("yield-gap/results/exchange_comparison.json", "/OSL"),
    # --- B005 stage B wave 3: the 52-week-high rerun (ltp) ---
    ("52-week-high/results/exchange_comparison.json", "/OSL"),               # was (b), legacy
    # --- B005 stage B wave 3: Norway leg rerun with --exit-method drop ---
    ("earnings-consistency/results/exchange_comparison.json", "/OSL"),       # was (a)+(b)
    ("ev-ebitda-relative/results/exchange_comparison.json", "/OSL"),         # was (a)+(b)
    ("ev-ebitda/results/exchange_comparison.json", "/OSL"),                  # was (a)+(b)
    ("oversold-quality/results/exchange_comparison.json", "/OSL"),           # was (a)+(b)
    ("relative-strength/results/exchange_comparison.json", "/OSL"),          # was (a)+(b)
    ("value-momentum/results/exchange_comparison.json", "/OSL"),             # was (a)+(b)
    ("etf-rebalancing/results/exchange_comparison.json", "/OSL"),            # was (b), legacy
    ("garp/results/exchange_comparison.json", "/OSL"),                       # was (b), legacy
    ("pe-compression/results/exchange_comparison.json", "/OSL"),             # was (b), legacy
    ("peg-ratio/results/exchange_comparison.json", "/OSL"),                  # was (b), legacy
    ("price-momentum/results/exchange_comparison.json", "/OSL"),             # was (b), legacy
    ("price-to-book/results/exchange_comparison.json", "/OSL"),              # was (b), legacy
    ("etf-underowned/results/exchange_comparison.json", "/OSL"),             # new in wave 3
}


def truncated_legs(data):
    """(pointer, n_periods, total) for every materially truncated leg in ONE file."""
    nodes = {k: v for k, v in data.items()
             if isinstance(v, dict) and "n_periods" in v and "error" not in v
             and isinstance(v.get("n_periods"), int)}
    if len(nodes) < MIN_SIBLINGS:
        return []
    mx = max(v["n_periods"] for v in nodes.values())
    if mx <= 0:
        return []
    return sorted((f"/{k}", v["n_periods"], mx) for k, v in nodes.items()
                  if v["n_periods"] < TRUNCATION_RATIO * mx)


# ---------------------------------------------------------------------------
# DEFECT (c): a per-period entry funnel that contradicts itself.
#
# B005's guard is now recorded per period: `screened`, `entry_buyable` and
# `min_stocks` sit beside `stocks_held` in every period record of every floor
# topic, so a committed cash period can finally be attributed to the screen or
# to the guard. See the block above period_state() in data_utils.py.
#
# CONDITIONAL, and that is deliberate. Most of the committed corpus predates the
# fields, so REQUIRING them would fail every results file not yet re-run and say
# nothing about anything. Records that carry the funnel get checked; records that
# do not are counted and skipped. The count is the honest progress meter for the
# re-run: it read 0 when this was written, 19,653 on 2026-10-13 (18 topics) and
# 26,047 after B005 stage B wave 3 (34 topics: 52-week-high, dcf-discount and
# defensive-quality, and the 13 topics whose Norway leg was rerun; the three pairs
# topics write per-year pair records, not this funnel).
#
# The detector was VACUOUS against the corpus until the first re-run landed, and
# is again on any checkout without re-run results. Its self-test is therefore not
# a nicety, it is the only thing separating "no funnel record is broken" from
# "there are no funnel records". Same reason truncation_selftest() exists.
FUNNEL_KEYS = ("screened", "entry_buyable", "min_stocks")


def funnel_problem(rec):
    """The first way one period record's funnel contradicts itself, or None.

    Checks ORDER and NULL MONOTONICITY only. It deliberately does NOT assert
    "a cash record implies entry_buyable < min_stocks": capex-efficiency's
    no-prices branch reaches cash with a fully buyable book when only the EXIT
    leg is missing, and a zero-survivor period is invested with stocks_held 0.
    Both are correct records that a cash-semantics rule would flag.
    """
    if not all(k in rec for k in FUNNEL_KEYS):
        return None                                   # pre-funnel record
    sc, eb, fl = rec["screened"], rec["entry_buyable"], rec["min_stocks"]
    held = rec.get("stocks_held", rec.get("n_stocks"))
    if not isinstance(fl, int) or isinstance(fl, bool) or fl <= 0:
        return f"min_stocks={fl!r} is not a positive int"
    for name, v in (("screened", sc), ("entry_buyable", eb)):
        if v is not None and (not isinstance(v, int) or isinstance(v, bool) or v < 0):
            return f"{name}={v!r} is neither null nor a non-negative int"
    if sc is None and eb is not None:
        return (f"screened is null but entry_buyable={eb}; a period that never "
                "screened cannot know how many names were buyable")
    if sc is not None and eb is not None and eb > sc:
        return f"entry_buyable({eb}) > screened({sc})"
    if eb is not None and isinstance(held, int) and held > eb:
        return f"stocks_held({held}) > entry_buyable({eb})"
    return None


def funnel_scan(obj, ptr, rel, hits, counts):
    """Walk any nested structure, checking every list under a `period_data` key."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k == "period_data" and isinstance(v, list):
                for i, rec in enumerate(v):
                    if not isinstance(rec, dict):
                        continue
                    if all(f in rec for f in FUNNEL_KEYS):
                        counts["funnel"] = counts.get("funnel", 0) + 1
                        problem = funnel_problem(rec)
                        if problem:
                            hits.append((rel, f"{ptr}/period_data/{i}", problem))
                    else:
                        counts["prefunnel"] = counts.get("prefunnel", 0) + 1
            funnel_scan(v, f"{ptr}/{k}", rel, hits, counts)
    elif isinstance(obj, list):
        for i, v in enumerate(obj):
            funnel_scan(v, f"{ptr}/{i}", rel, hits, counts)


def funnel_selftest():
    """Teeth and false-positive control, on SYNTHETIC records.

    Without this the detector reports a clean scan whether it works or not
    (the corpus carried no funnel record at all when it was written).
    """
    bad = []
    ok = {"stocks_held": 12, "screened": 30, "entry_buyable": 12, "min_stocks": 10}
    cases_bad = {
        "entry_buyable above screened":
            {**ok, "entry_buyable": 40},
        "stocks_held above entry_buyable":
            {**ok, "stocks_held": 20, "entry_buyable": 12},
        "screened null while entry_buyable claims a count":
            {**ok, "screened": None},
        "min_stocks not a positive int":
            {**ok, "min_stocks": "10"},
        "entry_buyable a bool rather than a count":
            {**ok, "entry_buyable": True},
    }
    for label, rec in cases_bad.items():
        if not funnel_problem(rec):
            bad.append(f"NOT detected: {label}")
    cases_ok = {
        "the ordinary invested record": ok,
        # The two records a cash-semantics rule would wrongly flag.
        "guard-fired cash (buyable below the floor)":
            {"stocks_held": 0, "screened": 30, "entry_buyable": 4, "min_stocks": 10},
        "entered, zero survivors (buyable above the floor, held 0)":
            {"stocks_held": 0, "screened": 30, "entry_buyable": 30, "min_stocks": 10},
        "pre-screen cash (never priced)":
            {"stocks_held": 0, "screened": 3, "entry_buyable": None, "min_stocks": 10},
        "never screened (signal off)":
            {"stocks_held": 0, "screened": None, "entry_buyable": None, "min_stocks": 10},
        "capex-efficiency's n_stocks spelling":
            {"n_stocks": 12, "screened": 30, "entry_buyable": 12, "min_stocks": 10},
    }
    for label, rec in cases_ok.items():
        problem = funnel_problem(rec)
        if problem:
            bad.append(f"FALSELY flagged {label}: {problem}")
    # A record without the fields must be SKIPPED, never flagged -- that is what
    # keeps the whole legacy corpus out of this check.
    if funnel_problem({"stocks_held": 0, "portfolio_return": 0.0}) is not None:
        bad.append("a pre-funnel record was flagged instead of skipped")
    return bad


def truncation_selftest():
    """Teeth and false-positive control, on SYNTHETIC fixtures.

    In-memory, not corpus files: the one results file this change was permitted
    to add is spent on the invariant check's positive control, and a detector
    whose only test is the corpus it scans cannot tell "nothing is wrong" from
    "I stopped working".
    """
    bad = []
    full = {"n_periods": 100, "cash_periods": 0, "invested_periods": 100}
    cut = {"n_periods": 40, "cash_periods": 0, "invested_periods": 40}
    if not truncated_legs({"A": full, "B": full, "OSL": cut}):
        bad.append("half-window leg among 3 siblings NOT detected")
    if truncated_legs({"A": full, "B": full, "C": full}):
        bad.append("uniform file falsely flagged")
    if truncated_legs({"A": full, "OSL": cut}):
        bad.append("2-leg file flagged despite no majority to compare against")
    if truncated_legs({"A": full, "B": full,
                       "OSL": {"n_periods": 90, "cash_periods": 0,
                               "invested_periods": 90}}):
        bad.append("a leg within the ratio was flagged")
    return bad


def main(argv):
    naive = "--naive" in argv
    hits, counts, truncated, fhits = [], {}, [], []
    files = sorted(ROOT.glob("*/results/*.json"))
    unreadable = []
    for f in files:
        try:
            data = json.loads(f.read_text())
        except Exception as e:
            unreadable.append((str(f.relative_to(ROOT)), str(e)[:60]))
            continue
        walk(data, "", str(f.relative_to(ROOT)), hits, counts, naive)
        funnel_scan(data, "", str(f.relative_to(ROOT)), fhits, counts)
        if f.name == "exchange_comparison.json" and isinstance(data, dict):
            rel = str(f.relative_to(ROOT))
            for ptr, n, mx in truncated_legs(data):
                truncated.append((rel, ptr, n, mx))

    print(f"files scanned        {len(files)}"
          + (f"  ({len(unreadable)} unreadable)" if unreadable else ""))
    print(f"accounting nodes     {counts.get('nodes', 0)}"
          f"   (legacy {counts.get('legacy', 0)}, "
          f"B006-regime {counts.get('b006', 0)})")
    passed = counts.get("nodes", 0) - len(hits)
    print(f"invariant PASS       {passed}")
    print(f"invariant FAIL       {len(hits)}")
    if naive:
        print("MODE                 --naive (mutation M5, expected to false-fire)")
    print()
    for rel, ptr, problem, n, c, i, tr in sorted(hits):
        print(f"  FAIL {rel}{ptr}")
        print(f"       n_periods={n} cash={c} invested={i} total_rebalances={tr}"
              f"  -- {problem}")

    print()
    print(f"truncated legs       {len(truncated)}"
          "   (defect (b): measured over <75% of the file's rebalance grid)")
    inv_flagged = {(rel, ptr) for rel, ptr, *_ in hits}
    for rel, ptr, n, mx in sorted(truncated):
        also = " [also fails the invariant]" if (rel, ptr) in inv_flagged else ""
        print(f"  TRUNC {rel}{ptr}  n_periods={n} of {mx}{also}")

    print()
    flagged = {(rel, ptr) for rel, ptr, *_ in hits}
    ok = True

    # An EXPECT_FLAGGED path that is absent from disk is a CORPUS problem, not a
    # detector problem, and the two must never print the same message. This fired
    # for real, twice, on volume-confirmed-momentum/results/vcm_osl.json. First it
    # was gitignored (.gitignore `*/results/`) and existed only in the author's
    # working tree, so every clean checkout reported "the scanner lost its teeth"
    # while the detector was working perfectly; it was then force-added. Then the
    # topic's rerun (ddcf265) deleted it and its entry stayed in EXPECT_FLAGGED
    # until 2026-10-13. When a rerun deletes or repairs a known-bad file, remove
    # its entry in the same change. Absence below means that was missed, or the
    # checkout is partial.
    absent = sorted(p for p, _ in EXPECT_FLAGGED if not (ROOT / p).exists())
    if absent:
        ok = False
        print(f"CORPUS INCOMPLETE: {len(absent)} EXPECT_FLAGGED file(s) absent "
              "from this checkout. The scan population is not the one the "
              "self-test was calibrated against, so neither a PASS nor a FAIL "
              "above means anything. This is NOT a lost-teeth result.")
        for p in absent:
            print("    ", p)

    missing = {(p, ptr) for p, ptr in (EXPECT_FLAGGED - flagged) if p not in absent}
    extra = flagged - EXPECT_FLAGGED
    if missing:
        ok = False
        print(f"SELF-TEST FAIL: {len(missing)} known-bad node(s) NOT detected "
              "(the scanner lost its teeth):")
        for m in sorted(missing):
            print("    ", m)
    if extra:
        ok = False
        print(f"SELF-TEST FAIL: {len(extra)} node(s) flagged that are not known-bad "
              "(false positives):")
        for m in sorted(extra):
            print("    ", m)

    fw = sorted(r for r, _ in flagged if r.startswith("52-week-low/"))
    if fw:
        ok = False
        print("SELF-TEST FAIL: 52-week-low flagged. Its OSL leg (n=50, "
              "total=95, cash=84, invested=11) is CORRECT prior art from 3c39bcb.")
        for r in fw:
            print("    ", r)
    else:
        print("SELF-TEST ok: no 52-week-low node flagged "
              "(false-positive control holds)")

    b006 = counts.get("b006", 0)
    if b006 != EXPECT_B006_REGIME:
        print(f"SELF-TEST NOTE: {b006} nodes carry total_rebalances, "
              f"expected {EXPECT_B006_REGIME}. That is expected to RISE after a "
              "re-run; update EXPECT_B006_REGIME then.")
    else:
        print(f"SELF-TEST ok: {b006} nodes exercise the B006 regime, all pass")

    pairs = {r.split("/")[0] for r, _ in flagged}
    print(f"SELF-TEST {'ok' if len(pairs) == EXPECT_PAIRS else 'FAIL'}: "
          f"{len(pairs)} distinct topics flagged, expected {EXPECT_PAIRS}")
    if len(pairs) != EXPECT_PAIRS:
        ok = False

    # ---- defect (b) detector: teeth first, then the corpus expectation.
    tbad = truncation_selftest()
    if tbad:
        ok = False
        print(f"SELF-TEST FAIL: the truncation detector is broken ({len(tbad)}):")
        for b in tbad:
            print("    ", b)
    else:
        print("SELF-TEST ok: truncation detector passes 4 synthetic controls")

    tflagged = {(rel, ptr) for rel, ptr, *_ in truncated}
    t_missing = {(p, ptr) for p, ptr in (EXPECT_TRUNCATED - tflagged)
                 if p not in absent and (ROOT / p).exists()}
    t_extra = tflagged - EXPECT_TRUNCATED
    if t_missing:
        ok = False
        print(f"SELF-TEST FAIL: {len(t_missing)} known-truncated leg(s) NOT "
              "detected (the truncation detector lost its teeth):")
        for m in sorted(t_missing):
            print("    ", m)
    if t_extra:
        ok = False
        print(f"SELF-TEST FAIL: {len(t_extra)} newly truncated leg(s). These are "
              "NOT in the documented re-run population -- add them, or explain "
              "why the window shrank:")
        for m in sorted(t_extra):
            print("    ", m)
    if not (t_missing or t_extra):
        only_b = len(EXPECT_TRUNCATED - EXPECT_FLAGGED)
        print(f"SELF-TEST ok: {len(tflagged)} truncated legs, exactly the "
              f"documented set ({only_b} carry defect (b) ONLY and are invisible "
              "to the invariant check)")

    # ---- defect (c) detector: the per-period entry funnel.
    print()
    nf, npf = counts.get("funnel", 0), counts.get("prefunnel", 0)
    print(f"funnel records       {nf} checked, {npf} pre-funnel (skipped)")
    print(f"funnel FAIL          {len(fhits)}")
    for rel, ptr, problem in sorted(fhits)[:20]:
        print(f"  FUNNEL {rel}{ptr}  -- {problem}")
    fbad = funnel_selftest()
    if fbad:
        ok = False
        print(f"SELF-TEST FAIL: the funnel detector is broken ({len(fbad)}):")
        for b in fbad:
            print("    ", b)
    else:
        print("SELF-TEST ok: funnel detector passes 12 synthetic controls "
              "(5 teeth, 6 false-positive, 1 skip-the-legacy-corpus)")
    if fhits:
        ok = False
    if nf == 0:
        # A statement of fact, not a failure. It becomes one the moment a re-run
        # lands and this line does not move.
        print("NOTE: no committed record carries the entry funnel yet, so the "
              "corpus half of this check is vacuous. It stops being vacuous "
              "with the first re-run; the self-test above is what holds until "
              "then.")

    print()
    ok = cohort_scan(ROOT, strict="--require-cohorts" in argv) and ok
    print("SELF-TEST PASS" if ok else "SELF-TEST FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
