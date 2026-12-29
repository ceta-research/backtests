#!/usr/bin/env python3
"""Check F's review of window exits from dc-3 and last-traded-price fills from dc-4.

A window band flag needs a hand-list entry when swapping its holding to the close basis moves the leg's excess
by review_min_pp or more. From dc-4 the unlisted flags swapped together must move it by less than joint_max_pp.
FACTOR_HAND and the dc-4 additions in FACTOR_HAND_V4 record each decision and its evidence. Fills have a
separate list, FILL_HAND. From dc-4 each ltp or both file records the booking on the fill itself.
A window exit on the list needs its hand booking, flagged or not. A row that lists fewer names than it held is
refused when an entry on its dates could be one of the rest.

At onboarding and every rerun, run every leg and review the band flags listed here and the bars around each
split in a fill's factor_check. Add the entries together and rerun every leg. Gate 15 of verify_floor_guard.py
refuses a committed file with any of problems() below. The printed review list and joint swap use the newest
version's thresholds regardless of the file's version.

Usage: python scripts/factor_review.py RESULTS.json [RESULTS.json ...]
"""
import json
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from data_utils import DATA_CHECKS_BY_VERSION, _fill_span, _hand_by_span, _sig  # noqa: E402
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
    return set(_hand_by_span(entries))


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
    """A hand list's rules without its entries or their hash."""
    return {k: v for k, v in fh.items() if k not in ("entries", "entries_sha256")}


def held_symbols(row):
    """Distinct nonempty symbols in the holdings string and any holdings_full rows."""
    names = set((row.get("holdings") or "").split(","))
    names.update(h.get("symbol") for h in row.get("holdings_full") or [])
    return names - {"", None}


def is_cut(row):
    """Whether the row lists fewer names than it held, as cyclical-timing's do without --full-holdings."""
    return len(held_symbols(row)) < (row.get("stocks_held") or 0)


def _event_spans(res, *checks):
    """The last event of the given checks on each span, keyed by symbol and both dates."""
    exits = {r["rebalance_date"]: r["exit_date"] for r in res["period_data"]}
    return {(e["symbol"], e["rebalance_date"], exits.get(e["rebalance_date"])): e
            for e in res["data_checks"]["events"] if e["check"] in checks}


def _window_spans(res, fills):
    """Spans the file flags, records as hand or hand_stale, or holds and didn't sell as a fill."""
    events = _event_spans(res, "factor_flag", "hand", "hand_stale")
    held = {(s, r["rebalance_date"], r["exit_date"]) for r in res["period_data"] for s in held_symbols(r)}
    return events.keys() | (held - {_fill_span(f) for f in fills})


def _fill_problems(res, listed, cfg):
    """Check both exit methods' fills against the file's list, the current list for its version and, where the file
    lists them, the main book's holdings. A listed fill left on a window bar needs a window hand booking."""
    code, fills = cfg.get("fill_hand"), (res.get("ltp") or {}).get("fills") or []
    if (listed is None) != (code is None):
        return [f"data checks {cfg['version']} {'without its' if listed is None else 'with a'} fill list"]
    if listed is None:
        return [f"data checks {cfg['version']} with a fill booked by hand"] if any(f.get("hand") for f in fills) else []
    out = [] if terms(listed) == terms(code) else ["the recorded fill-list terms aren't the code's: rerun the leg"]
    own, entries = _keys(listed["entries"]), _hand_by_span(code["entries"])
    held = {(h["symbol"], r["rebalance_date"], r["exit_date"]): h["return"]
            for r in res["period_data"] for h in r.get("holdings_full") or []}
    for fill in fills:
        span = _fill_span(fill)
        name = f"fill {span[0]} {span[1]}"
        hand = fill.get("hand") or {}
        if hand.get("check") == "hand_stale":
            out.append(f"hand_stale {name}")
            continue
        entry = entries.get(span)
        if entry is None:
            if hand:
                out.append(f"{name} has no entry on the fill list any more: rerun the leg")
            continue
        if span not in own:
            out.append(f"{name} isn't on the file's own fill list: rerun the leg")
        raw = (fill["ltp"] - fill["entry_price"]) / fill["entry_price"]   # as filter_returns works it out
        booked = entry["booked"] if entry["kind"] == "rebuilt" else raw
        if hand.get("check") != "hand" or hand.get("kind") != entry["kind"] or hand.get("booked") != _sig(booked) \
                or hand.get("listed_return_adj") != entry["return_adj"] \
                or held.get(span, round(booked, 6)) != round(booked, 6):
            out.append(f"{name} not booked as listed: rerun the leg")
    unbooked = _window_spans(res, fills) - _event_spans(res, "hand").keys()
    out += [f"fill list entry {s} {r} left on a window bar: put it on the window list and rerun the leg"
            for s, r, _ in sorted(entries.keys() & unbooked)]
    return out


def _cut_problems(res, cfg):
    """Entries on either list that could be among a row's omitted names. The file's own window list
    settles a span even without an event, since holding it on a window exit would have written one."""
    cut = [r for r in res["period_data"] if is_cut(r)]
    if not cut:
        return []
    fills = (res.get("ltp") or {}).get("fills") or []
    own = _keys(res["data_checks"]["rules"]["factor_hand"]["entries"])
    settled = _window_spans(res, fills) | {_fill_span(f) for f in fills} | own
    entries = _keys(cfg["factor_hand"]["entries"]) | _keys(cfg.get("fill_hand", {}).get("entries", ()))
    out = []
    for row in cut:
        reb, end = row["rebalance_date"], row["exit_date"]
        names = sorted(s for s, r, x in entries - settled if r == reb and x == end)
        if names:
            more = f" (+{len(names) - 3} more)" if len(names) > 3 else ""
            out.append(f"{reb} lists {len(held_symbols(row))} of its {row['stocks_held']} names, so "
                       f"{', '.join(names[:3])}{more} on the hand lists may be among the rest: "
                       "rerun the leg with --full-holdings")
    return out


def problems(res):
    """Why a committed file can't stand on its hand list, [] when it can. The file's version picks the rules; a file
    with no version is read as dc-1. Refused: an unknown version, or one whose rules and the file disagree on having a
    list; a leg that doesn't reproduce; recorded terms that aren't the code's; a band flag at review_min_pp or more off
    the file's own list, or on it but off the code's; from dc-4, a joint move of such flags at joint_max_pp or more; a
    hand_stale event; a listed window exit with no matching hand booking, flagged or not; a hand event whose span
    left the code's list; or a cut row that can't settle an entry on its dates. _fill_problems checks the fill list
    and its bookings separately, including the second book of both."""
    dcb = res.get("data_checks") or {}
    rules = dcb.get("rules") or {}
    fh = rules.get("factor_hand")
    version = dcb.get("version", "dc-1")
    if not isinstance(version, str) or version not in DATA_CHECKS_BY_VERSION:
        return [f"unknown data checks version {version}"]
    cfg = DATA_CHECKS_BY_VERSION[version]
    code = cfg.get("factor_hand")
    if (fh is None) != (code is None):
        return [f"data checks {version} {'without its' if fh is None else 'with a'} hand list"]
    out = _fill_problems(res, rules.get("fill_hand"), cfg)
    if fh is None:
        return out
    if not reproduces(res):
        return out + ["the leg's CAGR and excess don't reproduce from period_data"]
    out += [] if terms(fh) == terms(code) else ["the recorded hand-list terms aren't the code's: rerun the leg"]
    flags = unlisted(res, fh["entries"], code["entries"])
    out += [f"unreviewed band flag {s} {r} (excess {eff:+.3f}pp)"
            for (s, r, _), _, eff in flags if not _under(eff, fh["review_min_pp"])]
    bar = code.get("joint_max_pp")
    if bar is not None:
        move = joint_move(res, flags)
        if not _under(move, bar):
            out.append(f"joint swap of {len(flags)} unlisted band flags at or over {bar}pp (excess {move:+.3f}pp)")
    out += [f"hand_stale {e['symbol']} {e['rebalance_date']}" for e in dcb["events"] if e["check"] == "hand_stale"]
    seen = _window_spans(res, (res.get("ltp") or {}).get("fills") or [])
    hands = _event_spans(res, "hand")
    listed = _hand_by_span(code["entries"])
    for span, c in listed.items():
        if span not in seen:
            continue
        h = hands.get(span)
        if h is None or h["kind"] != c["kind"] or (c["kind"] == "rebuilt" and h["booked"] != _sig(c["booked"])):
            out.append(f"hand list entry {c['symbol']} {c['rebalance_date']} not booked as listed: rerun the leg")
    out += [f"hand event {s} {r} has no entry on the list any more: rerun the leg"
            for s, r, _ in sorted(hands.keys() - listed.keys())]
    return out + _cut_problems(res, cfg)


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
