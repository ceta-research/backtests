#!/usr/bin/env python3
"""Check F's review (data checks dc-3 and dc-4): which band flags in a results file need a hand-list entry.

A band flag needs one when swapping its holding's return to the close basis moves its leg's excess by
review_min_pp or more. On dc-4 the flags left off the list are bounded together too: swapped all at once they
move it by less than joint_max_pp (data_utils.DATA_CHECKS_V4["factor_hand"]). An entry records the holding as
rebuilt, real or kept, with its evidence: in data_utils.FACTOR_HAND, or in FACTOR_HAND_V4 for one only dc-4
books. At a topic's onboarding and at every rerun, run every leg, run this on the leg files, review each flag it
lists, add all the entries at once, and rerun every leg, so the topic's files carry one list. Gate 15 of
verify_floor_guard.py refuses a committed file with any of problems() below. The list to review and its joint
swap are printed on dc-4's bars whatever the file's version.

Usage: python scripts/factor_review.py RESULTS.json [RESULTS.json ...]
"""
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from data_utils import DATA_CHECKS_BY_VERSION, DATA_CHECKS_V4, _sig   # noqa: E402
from metrics import compute_metrics   # noqa: E402

PPY = {"annual": 1, "semi-annual": 2, "quarterly": 4, "monthly": 12}


def _rows(res):
    return [r for r in res["period_data"] if r["portfolio_return"] is not None and r["spy_return"] is not None]


def _cagr_excess(res, rows, rets):
    """(CAGR, excess CAGR) in percent, as the topic computes them from its period returns."""
    fr = [r["fraction"] if r.get("partial") else 1.0 for r in rows] if any("partial" in r for r in rows) else None
    m = compute_metrics(rets, [r["spy_return"] for r in rows], PPY[res["frequency"]], fractions=fr)
    return m["portfolio"]["cagr"] * 100, m["comparison"]["excess_cagr"] * 100


def reproduces(res):
    """The leg's CAGR and excess come back from its period returns (to the 2 decimals it publishes)."""
    rows = _rows(res)
    c, x = _cagr_excess(res, rows, [r["portfolio_return"] for r in rows])
    return abs(c - res["portfolio"]["cagr"]) < 0.006 and abs(x - res["comparison"]["excess_cagr"]) < 0.006


def _swap_move(res, rows, events):
    """The move in the leg's excess (pp) when every event in `events` books the close basis at once: each moves its
    period by r_close minus r_adj over the names held, and two in one period add up."""
    rets = [r["portfolio_return"] for r in rows]
    x0 = _cagr_excess(res, rows, rets)[1]
    at = {r["rebalance_date"]: i for i, r in enumerate(rows)}
    for e in events:
        i = at[e["rebalance_date"]]
        rets[i] += (e["r_close"] - e["r_adj"]) / rows[i]["stocks_held"]
    return _cagr_excess(res, rows, rets)[1] - x0


def effects(res):
    """[(span, event, effect)]: each band factor_flag event, its holding span (symbol, rebalance date, exit date) and
    the move in the leg's excess (pp) when it alone is swapped to the close basis."""
    rows = _rows(res)
    exits = {r["rebalance_date"]: r["exit_date"] for r in rows}
    return [((e["symbol"], e["rebalance_date"], exits[e["rebalance_date"]]), e, _swap_move(res, rows, [e]))
            for e in res["data_checks"]["events"]
            if e["check"] == "factor_flag" and "band" in e["reasons"] and e["rebalance_date"] in exits]


def _keys(entries):
    return {(e["symbol"], e["rebalance_date"], e["exit_date"]) for e in entries}


def unlisted(res, entries):
    """effects() whose span isn't among `entries`."""
    listed = _keys(entries)
    return [t for t in effects(res) if t[0] not in listed]


def unreviewed(res, entries, min_pp):
    """The band flags at min_pp or more whose span isn't among `entries`: [(span, effect)]."""
    return [(span, eff) for span, _, eff in unlisted(res, entries) if abs(eff) >= min_pp]


def joint_move(res, flags):
    """The move in the leg's excess (pp) with every one of `flags` (effects() rows) swapped at once."""
    return _swap_move(res, _rows(res), [e for _, e, _ in flags])


def next_reviews(res, flags, min_pp, max_pp):
    """The flags to review next, largest first: each at min_pp or more, then as many of the rest as leave the joint
    move of what remains under max_pp. Enough to pass, not always the fewest."""
    order = sorted(flags, key=lambda t: -abs(t[2]))
    n = sum(abs(t[2]) >= min_pp for t in order)
    while n < len(order) and not abs(joint_move(res, order[n:])) < max_pp:
        n += 1
    return order[:n]


def _terms(fh):
    return {k: v for k, v in fh.items() if k not in ("entries", "entries_sha256")}


def problems(res, code=None):
    """Why a committed file can't stand on its hand list, [] when it can. The file's version picks the rules (code:
    another factor_hand block in their place); a file with no version is read as dc-3, or as nothing to review when
    it has no hand list either. Refused: an unknown version, or one whose rules and the file disagree on having a
    list; a leg that doesn't reproduce; a band flag at review_min_pp or more off the file's own list; a hand_stale
    event; an entry of the code's list whose span the file holds with no matching hand event (so adding an entry
    forces the leg's rerun); a hand event whose span the code's list no longer holds (so does removing one); and on
    dc-4, recorded terms that aren't the code's, or a joint move of the unlisted flags at joint_max_pp or more."""
    dcb = res.get("data_checks") or {}
    fh = (dcb.get("rules") or {}).get("factor_hand")
    if code is None:
        version = dcb.get("version")
        if version is None:
            version = "dc-3" if fh is not None else "dc-1"
        if version not in DATA_CHECKS_BY_VERSION:
            return [f"unknown data checks version {version}"]
        code = DATA_CHECKS_BY_VERSION[version].get("factor_hand")
        if (fh is None) != (code is None):
            return [f"data checks {version} {'without its' if fh is None else 'with a'} hand list"]
    if fh is None:
        return []
    if not reproduces(res):
        return ["the leg's CAGR and excess don't reproduce from period_data"]
    out = [f"unreviewed band flag {s} {r} (excess {eff:+.3f}pp)"
           for (s, r, _), eff in unreviewed(res, fh["entries"], fh["review_min_pp"])]
    bar = code.get("joint_max_pp")
    if bar is not None:
        if _terms(fh) != _terms(code):
            out.append("the recorded hand-list terms aren't the code's: rerun the leg")
        flags = unlisted(res, fh["entries"])
        move = joint_move(res, flags)
        if not abs(move) < bar:
            out.append(f"joint swap of {len(flags)} unlisted band flags at or over {bar}pp (excess {move:+.3f}pp)")
    out += [f"hand_stale {e['symbol']} {e['rebalance_date']}" for e in dcb["events"] if e["check"] == "hand_stale"]
    exits = {r["rebalance_date"]: r["exit_date"] for r in res["period_data"]}
    seen = {(e["symbol"], e["rebalance_date"]) for e in dcb["events"]
            if e["check"] in ("factor_flag", "hand", "hand_stale")}
    hands = {(e["symbol"], e["rebalance_date"]): e for e in dcb["events"] if e["check"] == "hand"}
    for c in code["entries"]:
        k = (c["symbol"], c["rebalance_date"])
        if k not in seen or exits.get(c["rebalance_date"]) != c["exit_date"]:
            continue
        h = hands.get(k)
        if h is None or h["kind"] != c["kind"] or (c["kind"] == "rebuilt" and h["booked"] != _sig(c["booked"])):
            out.append(f"hand list entry {c['symbol']} {c['rebalance_date']} not booked as listed: rerun the leg")
    listed = _keys(code["entries"])   # the full span, as the check above
    out += [f"hand event {s} {r} has no entry on the list any more: rerun the leg"
            for s, r in sorted(hands) if (s, r, exits.get(r)) not in listed]
    return out


def main():
    if len(sys.argv) < 2:
        raise SystemExit(__doc__)
    fh = DATA_CHECKS_V4["factor_hand"]
    for path in sys.argv[1:]:
        res = json.load(open(path))
        listed = (res["data_checks"]["rules"].get("factor_hand") or {}).get("entries", [])
        print(f"{path}: data checks {res['data_checks']['version']}")
        flags = unlisted(res, listed)
        print(f"  joint swap of {len(flags)} unlisted band flags: excess {joint_move(res, flags):+.3f}pp "
              f"(dc-4's bar: under {fh['joint_max_pp']}pp)")
        for (s, r, x), _, eff in next_reviews(res, flags, fh["review_min_pp"], fh["joint_max_pp"]):
            print(f"  review {s} {r} to {x}: excess {eff:+.3f}pp on a close-basis swap")
        for p in problems(res):
            print(f"  PROBLEM {p}")


if __name__ == "__main__":
    main()
