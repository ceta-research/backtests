#!/usr/bin/env python3
"""Check F's review (data checks dc-3 on): which band flags in a results file need a hand-list entry.

A band flag needs one when swapping its holding's return to the close basis moves its leg's excess by
review_min_pp or more. From dc-4 the flags left off the list are bounded together too: swapped all at once they
move it by less than joint_max_pp (data_utils.DATA_CHECKS_V4["factor_hand"]). An entry records the holding as
rebuilt, real or kept, with its evidence: in data_utils.FACTOR_HAND, or in FACTOR_HAND_V4 for one only dc-4
books. At a topic's onboarding and at every rerun, run every leg, run this on the leg files, review each flag it
lists, add all the entries at once, and rerun every leg, so the topic's files carry one list. Gate 15 of
verify_floor_guard.py refuses a committed file with any of problems() below. The list to review and its joint
swap are printed on the newest version's bars whatever the file's.

Usage: python scripts/factor_review.py RESULTS.json [RESULTS.json ...]
"""
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from data_utils import DATA_CHECKS_BY_VERSION, _sig  # noqa: E402
from metrics import compute_metrics   # noqa: E402

PPY = {"annual": 1, "semi-annual": 2, "quarterly": 4, "monthly": 12}
FLOAT_PP = 1e-9   # a move this close to a bar is at it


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


def moved(res, rows, deltas):
    """_cagr_excess with each (row index, delta) added to its row's return: two on one row add up."""
    rets = [r["portfolio_return"] for r in rows]
    for i, d in deltas:
        rets[i] += d
    return _cagr_excess(res, rows, rets)


def _swap_move(res, rows, events):
    """The move in the leg's excess (pp) when every event in `events` books the close basis at once: each moves its
    period by r_close minus r_adj over the names held. Costs stay as booked: a swap would resize later trades on a
    leg charged by trade, by under 0.001pp on every committed one."""
    at = {r["rebalance_date"]: i for i, r in enumerate(rows)}
    deltas = [(at[e["rebalance_date"]], (e["r_close"] - e["r_adj"]) / rows[at[e["rebalance_date"]]]["stocks_held"])
              for e in events]
    return moved(res, rows, deltas)[1] - moved(res, rows, [])[1]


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


def unlisted(res, *lists):
    """effects() whose span isn't on every one of `lists`."""
    listed = set.intersection(*map(_keys, lists))
    return [t for t in effects(res) if t[0] not in listed]


def joint_move(res, flags):
    """The move in the leg's excess (pp) with every one of `flags` (effects() rows) swapped at once."""
    return _swap_move(res, _rows(res), [e for _, e, _ in flags])


def _under(move, bar):
    return abs(move) < bar - FLOAT_PP


def next_reviews(res, flags, min_pp, max_pp):
    """The flags to review next, largest first: each at min_pp or more, then as many of the rest as leave the joint
    move of what remains under max_pp. Enough to pass, not always the fewest."""
    order = sorted(flags, key=lambda t: -abs(t[2]))
    n = sum(not _under(t[2], min_pp) for t in order)
    while n < len(order) and not _under(joint_move(res, order[n:]), max_pp):
        n += 1
    return order[:n]


def terms(fh):
    """A factor_hand block without its entries."""
    return {k: v for k, v in fh.items() if k not in ("entries", "entries_sha256")}


def problems(res):
    """Why a committed file can't stand on its hand list, [] when it can. The file's version picks the rules; a file
    with no version is read as dc-3, or as nothing to review when it has no hand list either. Refused: an unknown
    version, or one whose rules and the file disagree on having a list; a leg that doesn't reproduce; recorded terms
    that aren't the code's; a band flag at review_min_pp or more off the file's own list, or on it but off the
    code's; from dc-4, a joint move of such flags at joint_max_pp or more; a hand_stale event; an entry of the code's
    list whose span the file holds with no matching hand event (so adding an entry forces the leg's rerun); and a
    hand event whose span the code's list no longer holds (so does removing one)."""
    dcb = res.get("data_checks") or {}
    fh = (dcb.get("rules") or {}).get("factor_hand")
    version = dcb.get("version", "dc-1" if fh is None else "dc-3")
    if not isinstance(version, str) or version not in DATA_CHECKS_BY_VERSION:
        return [f"unknown data checks version {version}"]
    code = DATA_CHECKS_BY_VERSION[version].get("factor_hand")
    if (fh is None) != (code is None):
        return [f"data checks {version} {'without its' if fh is None else 'with a'} hand list"]
    if fh is None:
        return []
    if not reproduces(res):
        return ["the leg's CAGR and excess don't reproduce from period_data"]
    out = [] if terms(fh) == terms(code) else ["the recorded hand-list terms aren't the code's: rerun the leg"]
    flags = unlisted(res, fh["entries"], code["entries"])
    out += [f"unreviewed band flag {s} {r} (excess {eff:+.3f}pp)"
            for (s, r, _), _, eff in flags if not _under(eff, fh["review_min_pp"])]
    bar = code.get("joint_max_pp")
    if bar is not None:
        move = joint_move(res, flags)
        if not _under(move, bar):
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
    cfg = list(DATA_CHECKS_BY_VERSION.values())[-1]
    fh = cfg["factor_hand"]
    for path in sys.argv[1:]:
        res = json.load(open(path))
        listed = (res["data_checks"]["rules"].get("factor_hand") or {}).get("entries", [])
        print(f"{path}: data checks {res['data_checks']['version']}")
        flags = unlisted(res, listed, fh["entries"])
        print(f"  joint swap of {len(flags)} unlisted band flags: excess {joint_move(res, flags):+.3f}pp "
              f"({cfg['version']}'s bar: under {fh['joint_max_pp']}pp)")
        for (s, r, x), _, eff in next_reviews(res, flags, fh["review_min_pp"], fh["joint_max_pp"]):
            print(f"  review {s} {r} to {x}: excess {eff:+.3f}pp on a close-basis swap")
        for p in problems(res):
            print(f"  PROBLEM {p}")


if __name__ == "__main__":
    main()
