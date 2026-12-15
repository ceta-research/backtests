#!/usr/bin/env python3
"""Comparison charts colour each market by the tie band and print no win count (chart_utils.own_index_verdict).

A market whose CAGR is within chart_utils.TIE_BAND (0.2 points) of its own index's is a tie, as the posts call
it. Each comparison chart colours its strategy bars ahead, tie or behind through own_index_verdict() and the
shared OWN_INDEX_STYLE, and states no count of the markets that beat their index: the counts live in the posts.
Each generator runs from a copy in a temp dir on its committed results, with savefig recorded
(scripts/chart_record.py), so nothing is written under a topic's folder:

  1 COUNT     no text of a chart in COMPARISONS or COUNT_ONLY (footers, titles, axes texts, legend, tick
              labels) holds a win tally ("8 of 13 beat", "All 11", "all three", "Every market ... leads",
              "9 beat it by"); a match beside cash, invested, years, quarters or periods counts those, and a
              sentence listing too-thin legs lists their cash years
  2 COLOUR    on each chart whose rows print their excess ("(+0.01 vs ...)") or whose bars are the excess,
              every bar outside its PINS' unranked rows has its printed excess's colour: the tie colour under
              TIE_BAND in size, the behind colour at -TIE_BAND or below, the ahead colour or a dividend call's
              at TIE_BAND or above (the dividend tie's grey only in DIVIDEND_TIE_TOPICS); each chart checks at
              least one bar. Then every leg the results
              load is nudged to beat its own index by half the band (nudge), and every ranked bar of every
              chart in COMPARISONS, drawdowns aside, must take the tie colour: a sign test fails here even
              where no committed leg sits near the band
  3 PINS      each chart's hatched rows are UNRANKED's, in the no_index or thin style, and each row in
              ROWS has its verdict's style (deleveraging's Taiwan, +0.01, a tie); a drawdown chart's bars that
              aren't hatched share one colour
  4 STYLE     every strategy bar takes a style from OWN_INDEX_STYLE (a drawdown chart's ranked bars one
              neutral colour); the legend's patches carry OWN_INDEX_STYLE labels in its order, each in its own
              colour and hatch, one for each style drawn and none for a style not drawn; besides those, a
              drawdown chart names its neutral ranked bars and a PAIRED chart its benchmark bars, each in
              their bars' colour, and no other chart has another patch
  5 RUNS      every generator in scope runs to the end and draws its named charts
  6 RULE      chart_utils.tie_verdict() splits at TIE_BAND either way on the excess as its 2dp label prints it
              (0.196 is ahead, 0.194 a tie), own_index_verdict() takes an excess and
              invested counts in place of the file's, and no generate_charts.py keeps a TIE_BAND or TIE_PP
  7 MUTANTS   each check above fails on code that breaks it

Usage:  python scripts/test_own_index_colours.py [--topic TOPIC[,TOPIC...]]
"""
import argparse
import os
import re
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from chart_record import (CHART_UTILS, ROOT, json_hook, mutant_copy, no_layout, run_child,   # noqa: E402
                          run_topics, use_chart_utils)

CAGR, EXCESS, PLAIN, DRAWDOWN = "cagr", "excess", "plain", "drawdown"   # PLAIN: rows print no excess
COMPARISONS = {   # topic -> {comparison chart: what its bars show}
    "deleveraging": {"1_comparison_cagr.png": CAGR, "2_comparison_excess.png": EXCESS},
    "cyclical-timing": {"1_comparison_cagr.png": CAGR},
    "asset-growth": {"comparison_cagr.png": CAGR, "comparison_cagr_excess.png": CAGR},
    "industry-leader": {"1_comparison_cagr.png": CAGR},
    "small-cap": {"1_comparison_cagr.png": CAGR},
    "working-capital": {"comparison_cagr.png": CAGR},
    "fcf-conversion": {"1_comparison_cagr.png": CAGR},
    "graham-timing": {"comparison_cagr.png": CAGR},
    "cash-conversion": {"1_comparison_cagr.png": CAGR, "2_comparison_drawdown.png": DRAWDOWN},
    "dcf-discount": {"1_comparison_cagr.png": CAGR},
    "owner-earnings": {"1_comparison_cagr.png": CAGR},
    "low-debt": {"1_comparison_cagr.png": PLAIN},
    "value-momentum": {"1_comparison_cagr.png": PLAIN},
    "net-debt-ebitda": {"1_comparison_cagr.png": PLAIN},
    "earnings-consistency": {"1_comparison_cagr.png": PLAIN},
    "equity-growth": {"1_comparison_cagr.png": CAGR},
    "price-to-book": {"comparison_cagr.png": CAGR},
    "small-value": {"comparison_cagr.png": CAGR},
    "tangible-book": {"1_comparison_cagr.png": CAGR},
    "yield-gap": {"1_comparison_cagr.png": CAGR},
    "earnings-yield": {"1_comparison_cagr.png": CAGR},
    "magic-formula": {"comparison_cagr.png": CAGR},
    "sector-momentum": {"1_comparison_cagr.png": CAGR},
    "price-momentum": {"1_comparison_cagr.png": CAGR},
}
COUNT_ONLY = {"dividend-coverage": ("1_comparison_cagr.png",), "rising-yield": ("1_comparison_cagr.png",)}
VERTICAL = {"low-debt", "net-debt-ebitda"}   # bars stand on the x axis; rows are x tick labels
PAIRED = {"low-debt"}                        # strategy bars drawn first, then as many benchmark bars
DIVIDEND_TIE_TOPICS = {"earnings-yield", "magic-formula"}
_SA, _NO = "South Africa", "no_index"
UNRANKED = {   # (topic, chart) -> {row label prefix: verdict} for every hatched row, on the committed results
    ("asset-growth", "comparison_cagr.png"): {"SAU": _NO},
    ("asset-growth", "comparison_cagr_excess.png"): {"SAU": _NO},
    ("cash-conversion", "1_comparison_cagr.png"): {_SA: _NO},
    ("cash-conversion", "2_comparison_drawdown.png"): {_SA: _NO},
    ("cyclical-timing", "1_comparison_cagr.png"): {"JNB": _NO, "SAU": _NO},
    ("dcf-discount", "1_comparison_cagr.png"): {"Saudi": _NO},
    ("earnings-consistency", "1_comparison_cagr.png"): {"JNB": _NO, "MIL": _NO, "KLS": _NO},
    ("earnings-yield", "1_comparison_cagr.png"): {_SA: _NO},
    ("equity-growth", "1_comparison_cagr.png"): {_SA: _NO},
    ("fcf-conversion", "1_comparison_cagr.png"): {"SAU": _NO, "KSC": "thin", "SAO": "thin", "STO": "thin"},
    ("graham-timing", "comparison_cagr.png"): {"JKT": _NO},
    ("magic-formula", "comparison_cagr.png"): {_SA: _NO, "Indonesia": _NO, "Saudi Arabia": _NO},
    ("net-debt-ebitda", "1_comparison_cagr.png"): {"MIL": _NO, "SAU": _NO, "TLV": _NO, "AMS": _NO, "BME": _NO},
    ("owner-earnings", "1_comparison_cagr.png"): {_SA: _NO, "Israel": _NO, "Saudi": _NO},
    ("price-momentum", "1_comparison_cagr.png"): {_SA: _NO, "Italy": _NO, "Malaysia": _NO},
    ("price-to-book", "comparison_cagr.png"): {_SA: _NO, "Malaysia": _NO},
    ("small-cap", "1_comparison_cagr.png"): {_SA: _NO},
    ("small-value", "comparison_cagr.png"): {_SA: _NO},
    ("tangible-book", "1_comparison_cagr.png"): {_SA: _NO},
    ("value-momentum", "1_comparison_cagr.png"): {"JNB": _NO, "KLS": _NO, "MIL": _NO},
    ("working-capital", "comparison_cagr.png"): {"SAU": _NO},
    ("yield-gap", "1_comparison_cagr.png"): {"Indonesia": _NO, "Malaysia": _NO, "Saudi Arabia": _NO, "Poland": _NO},
}
ROWS = [   # (topic, chart, row label prefix, verdict): the ties the issue names, and each band edge in the data
    ("deleveraging", "1_comparison_cagr.png", "Taiwan", "tie"),          # +0.01
    ("deleveraging", "2_comparison_excess.png", "Taiwan", "tie"),
    ("small-cap", "1_comparison_cagr.png", "US (", "tie"),               # -0.03
    ("small-cap", "1_comparison_cagr.png", "Taiwan", "tie"),             # -0.14
    ("net-debt-ebitda", "1_comparison_cagr.png", "SET", "tie"),          # +0.14
    ("net-debt-ebitda", "1_comparison_cagr.png", "ASX", "behind"),       # -0.21
    ("low-debt", "1_comparison_cagr.png", "India", "tie"),               # -0.19
    ("low-debt", "1_comparison_cagr.png", "United States", "behind"),    # -0.21
    ("dcf-discount", "1_comparison_cagr.png", "US (", "tie"),            # +0.12
    ("cyclical-timing", "1_comparison_cagr.png", "XETRA", "ahead"),      # +0.21
    ("industry-leader", "1_comparison_cagr.png", "Taiwan", "behind"),    # -0.44
    ("earnings-consistency", "1_comparison_cagr.png", "JPX", "ahead"),   # +3.38, under the S&P 500's 7.85%
    ("earnings-consistency", "1_comparison_cagr.png", "NSE", "behind"),  # -2.02, over the S&P 500's 7.85%
    ("value-momentum", "1_comparison_cagr.png", "KSC", "behind"),
]
NUMBER = r"(\d+|two|three|four|five|six|seven|eight|nine|ten|eleven|twelve)"
TALLY = re.compile(rf"\b{NUMBER} of (the |those )?{NUMBER}\b|\b\d+/\d+\b|\ball {NUMBER}\b|\bevery market\b"
                   rf"|\bnone of {NUMBER}\b|\bof the {NUMBER} markets\b|\b{NUMBER} (markets? )?(beat|beats|lead|"
                   r"leads|clear|clears|keep|keeps|trail|trails|fell|within|behind)\b", re.I)
COUNTED = re.compile(r"\b(cash|invested|years?|yrs|quarters?|qtrs|periods?)\b", re.I)
THIN_LIST = re.compile(r"too thin to test", re.I)
ROW_EXCESS = re.compile(r"\(([+-]\d+\.\d+)%? vs ")
OWN_BAND = re.compile(r"^TIE_(BAND|PP)\s*=", re.M)
MUTANTS = [   # (checks that must fail, file, anchor, replacement, topics)
    ((2, "2n", 3), "chart_utils.py", "abs(round(excess, 2)) < TIE_BAND", "abs(round(excess, 2)) < 0",
     ("deleveraging", "small-cap")),
    ((2,), "graham-timing/generate_charts.py", "own_index_verdict(data, ex, excess=e)",
     "own_index_verdict(data, ex, excess=e / 100)", ("graham-timing",)),
    ((1,), "deleveraging/generate_charts.py", "note = \"Returns in local currency, each against its own market's index\"",
     "note = \"8 of 13 beat their own benchmark. Returns in local currency, each against its own market's index\"",
     ("deleveraging",)),
    (("2n",), "industry-leader/generate_charts.py",
     "verdicts = [own_index_verdict(data, k, excess=e) for k, e in zip(names, excess)]",
     'verdicts = ["ahead" if c > b else "behind" for c, b in zip(cagrs, benches)]', ("industry-leader",)),
    ((3,), "asset-growth/generate_charts.py",
     "verdicts = [own_index_verdict(data, k, excess=e) for k, e in zip(names, excesses)]",
     'verdicts = [{"no_index": "behind"}.get(v, v) for v in '
     '(own_index_verdict(data, k, excess=e) for k, e in zip(names, excesses))]', ("asset-growth",)),
    ((3,), "net-debt-ebitda/generate_charts.py",
     'verdicts = [own_index_verdict(comparison, e["key"]) for e in exchange_data]',
     'verdicts = ["ahead" if own_index_verdict(comparison, e["key"]) == "tie" else '
     'own_index_verdict(comparison, e["key"]) for e in exchange_data]', ("net-debt-ebitda",)),
    ((3,), "cash-conversion/generate_charts.py", "bar.set_facecolor(C_LOW)",
     'bar.set_facecolor("#27ae60" if verdict == "ahead" else "#c0392b")', ("cash-conversion",)),
    ((4,), "deleveraging/generate_charts.py",
     'ax.legend(handles=own_index_handles(verdicts) + [benchmark_tick()], fontsize=9, loc="lower right")',
     'ax.legend(handles=own_index_handles(verdicts)[::-1] + [benchmark_tick()], fontsize=9, loc="lower right")',
     ("deleveraging",)),
]
FAIL = []


def check(cond, what):
    if not cond:
        FAIL.append(what)
        print(f"  FAIL {what}")
    return cond


# ---------------------------------------------------------------- child: run generators, record figures

def snapshot(fig):
    """Per axes: the title; each bar's centre, far end, colour and hatch; each text with its position; the tick
    labels with their positions; the legend's entries (label, patch colour and hatch, or None for a line);
    the figure's footers."""
    from matplotlib.colors import to_hex
    from matplotlib.patches import Patch, Rectangle
    axes = []
    for ax in fig.axes:
        lg = ax.get_legend()
        entries = []
        if lg:
            for text, h in zip(lg.get_texts(), lg.legend_handles):
                patch = isinstance(h, Patch)
                entries.append((text.get_text(), to_hex(h.get_facecolor()) if patch else None,
                                h.get_hatch() if patch else None))
        axes.append({
            "title": ax.get_title(),
            "bars": [{"x": float(p.get_x() + p.get_width() / 2), "y": float(p.get_y() + p.get_height() / 2),
                      "w": float(p.get_x() + p.get_width()), "h": float(p.get_y() + p.get_height()),
                      "colour": to_hex(p.get_facecolor()), "hatch": p.get_hatch()}
                     for p in ax.patches if type(p) is Rectangle],
            "texts": [(t.get_text(), *map(float, t.get_position())) for t in ax.texts],
            "xticks": [(float(x), t.get_text()) for x, t in zip(ax.get_xticks(), ax.get_xticklabels())],
            "yticks": [(float(y), t.get_text()) for y, t in zip(ax.get_yticks(), ax.get_yticklabels())],
            "legend": entries,
        })
    return {"axes": axes, "footers": [t.get_text() for t in fig.texts]}


def nudge(obj):
    """Each leg the loaded file holds (itself, or each value) beats its own index by half the tie band: its
    CAGR its benchmark's plus 0.1, or plus 0.001 where CAGRs are fractions (under 1 in size), and its recorded
    excess that much. cash-conversion's legs keep theirs under portfolios.low_ccc, .sp500 and low_vs_spy."""
    if not isinstance(obj, dict):
        return obj
    for leg in [obj, *obj.values()]:
        if not isinstance(leg, dict):
            continue
        port, bench = leg.get("portfolio"), leg.get("spy")
        if isinstance(leg.get("portfolios"), dict) and {"low_ccc", "sp500"} <= set(leg["portfolios"]):
            port, bench = leg["portfolios"]["low_ccc"], leg["portfolios"]["sp500"]
        if not (isinstance(port, dict) and isinstance(bench, dict)
                and isinstance(port.get("cagr"), (int, float)) and isinstance(bench.get("cagr"), (int, float))):
            continue
        step = 0.1 if abs(bench["cagr"]) >= 1 else 0.001
        port["cagr"] = bench["cagr"] + step
        for holder in (leg, leg.get("comparison")):
            if isinstance(holder, dict) and "excess_cagr" in holder:
                holder["excess_cagr"] = step
        if "low_vs_spy" in leg:
            leg["low_vs_spy"] = step
    return obj


def child(out, chart_utils, nudged, topics):
    import json
    use_chart_utils(chart_utils)
    if nudged:
        json_hook(nudge)
    no_layout()
    with open(out, "w") as fh:
        json.dump(run_topics(topics, snapshot), fh)


# ---------------------------------------------------------------- parent: checks

def run(topics, chart_utils=CHART_UTILS, sources=None, nudged=False):
    """Recorded figures per topic, on the committed results or nudged ones; `sources` maps a topic to a
    generate_charts.py to run in place of its own."""
    return run_child(os.path.abspath(__file__), [chart_utils, "1" if nudged else "0"], topics, sources)


def figure(runs, topic, name):
    return runs.get(topic, {}).get("figures", {}).get(name)


def comparisons(runs, kinds=(CAGR, EXCESS, PLAIN, DRAWDOWN)):
    """(topic, chart, kind, figure) for each drawn chart in COMPARISONS whose bars show one of `kinds`."""
    for topic, charts in COMPARISONS.items():
        for name, kind in charts.items():
            fig = figure(runs, topic, name)
            if fig is not None and kind in kinds:
                yield topic, name, kind, fig


def strategy_bars(topic, fig):
    bars = fig["axes"][0]["bars"]
    return bars[:len(bars) // 2] if topic in PAIRED else bars


def row(topic, bar):
    return bar["x"] if topic in VERTICAL else bar["y"]


def row_label(topic, fig, bar):
    """The tick label nearest the bar's row, within half a row."""
    ticks = fig["axes"][0]["xticks" if topic in VERTICAL else "yticks"]
    near = [(abs(pos - row(topic, bar)), label) for pos, label in ticks if abs(pos - row(topic, bar)) < 0.5]
    return min(near)[1] if near else None


def texts(fig):
    out = list(fig["footers"])
    for ax in fig["axes"]:
        out += [ax["title"], *(t[0] for t in ax["texts"]), *(e[0] for e in ax["legend"]),
                *(label for _, label in ax["xticks"] + ax["yticks"])]
    return out


def tallies(text):
    """The win tallies in a text: each match not beside a count of cash, invested periods or years, outside a
    sentence that lists too-thin legs."""
    out = []
    for sentence in re.split(r"(?<=[.;])\s+", text):   # a wrapped line stays in its sentence
        if THIN_LIST.search(sentence):
            continue
        for m in TALLY.finditer(sentence):
            if not COUNTED.search(sentence[max(0, m.start() - 12):m.end() + 12]):
                out.append(sentence)
                break
    return out


def count_failures(runs):
    """Check 1."""
    out = []
    for topic, charts in {**{t: tuple(c) for t, c in COMPARISONS.items()}, **COUNT_ONLY}.items():
        for name in charts:
            fig = figure(runs, topic, name)
            for text in texts(fig) if fig else ():
                out += [f"{topic}/{name}: a win tally: {s!r}" for s in tallies(text)]
    return out


def bar_excess(topic, fig, bar, kind):
    if kind == EXCESS:
        return bar["w"]
    for text, x, y in fig["axes"][0]["texts"]:
        m = ROW_EXCESS.search(text)
        if m and abs((x if topic in VERTICAL else y) - row(topic, bar)) < 1e-6:
            return float(m.group(1))
    return None


def band_colours(topic, excess, s):
    """The colours a ranked bar whose label prints this excess may take."""
    if abs(round(excess, 2)) < 0.2:
        return {s["tie"][0]}
    if excess < 0:
        return {s["behind"][0]}
    ahead = ("ahead", "not_called", "dividend") + (("div_tie",) if topic in DIVIDEND_TIE_TOPICS else ())
    return {s[v][0] for v in ahead}


def unranked(topic, name, label):
    for prefix, verdict in UNRANKED.get((topic, name), {}).items():
        if label and label.startswith(prefix):
            return verdict
    return None


def colour_failures(runs, s):
    """Check 2."""
    out = []
    for topic, name, kind, fig in comparisons(runs, (CAGR, EXCESS)):
        checked = 0
        for bar in strategy_bars(topic, fig):
            if unranked(topic, name, row_label(topic, fig, bar)):
                continue
            excess = bar_excess(topic, fig, bar, kind)
            if excess is None:
                out.append(f"{topic}/{name}: row {row_label(topic, fig, bar)!r} prints no excess")
                continue
            want = band_colours(topic, excess, s)
            checked += 1
            if bar["colour"] not in want:
                out.append(f"{topic}/{name}: row {row_label(topic, fig, bar)!r} ({excess:+.2f}) is "
                           f"{bar['colour']}, not {' or '.join(sorted(want))}")
        if not checked:
            out.append(f"{topic}/{name}: no bar checked")
    return out


def nudged_failures(runs, s):
    """Check 2 on nudged results: every ranked strategy bar of a chart in COMPARISONS, drawdowns aside, is the
    tie colour."""
    out = []
    for topic, name, _, fig in comparisons(runs, (CAGR, EXCESS, PLAIN)):
        ranked = [b for b in strategy_bars(topic, fig) if not unranked(topic, name, row_label(topic, fig, b))]
        if not ranked:
            out.append(f"{topic}/{name} nudged: no ranked bar")
        for bar in ranked:
            if bar["colour"] != s["tie"][0]:
                out.append(f"{topic}/{name} nudged: row {row_label(topic, fig, bar)!r} is {bar['colour']}, "
                           "not the tie colour")
    return out


def pin_failures(runs, s):
    """Check 3."""
    out = []
    for topic, name, kind, fig in comparisons(runs):
        bars = strategy_bars(topic, fig)
        for bar in bars:
            label = row_label(topic, fig, bar)
            want = unranked(topic, name, label)
            got = (bar["colour"], bar["hatch"])
            if want and got != s[want][:2]:
                out.append(f"{topic}/{name}: row {label!r} draws {got}, not the {want} style")
            elif not want and bar["hatch"]:
                out.append(f"{topic}/{name}: row {label!r} is hatched but not pinned unranked")
        labels = [row_label(topic, fig, bar) or "" for bar in bars]
        for prefix in UNRANKED.get((topic, name), {}):
            hits = sum(label.startswith(prefix) for label in labels)
            if hits != 1:
                out.append(f"{topic}/{name}: {hits} bars on the unranked row {prefix!r}, not one")
        if kind == DRAWDOWN:
            plain = {b["colour"] for b in bars if not b["hatch"]}
            if len(plain) != 1:
                out.append(f"{topic}/{name}: its ranked drawdown bars take {sorted(plain)}, not one colour")
    for topic, name, prefix, verdict in ROWS:
        fig = figure(runs, topic, name)
        if fig is None:
            continue
        hits = [b for b in strategy_bars(topic, fig) if (row_label(topic, fig, b) or "").startswith(prefix)]
        if len(hits) != 1:
            out.append(f"{topic}/{name}: {len(hits)} bars on a row named {prefix!r}, not one")
        elif (hits[0]["colour"], hits[0]["hatch"]) != s[verdict][:2]:
            out.append(f"{topic}/{name}: {prefix!r} draws {hits[0]['colour']} hatch {hits[0]['hatch']!r}, "
                       f"not the {verdict} style")
    return out


def style_failures(runs, s):
    """Check 4."""
    out = []
    by_label = {label: (c, h) for c, h, label in s.values()}
    order = [label for _, _, label in s.values()]
    for topic, name, kind, fig in comparisons(runs):
        drawn = {(b["colour"], b["hatch"]) for b in strategy_bars(topic, fig)
                 if not (kind == DRAWDOWN and not b["hatch"])}
        for c, h in sorted(drawn - set(by_label.values()), key=str):
            out.append(f"{topic}/{name}: a bar in {c} hatch {h!r} is no OWN_INDEX_STYLE style")
        patches = [e for e in fig["axes"][0]["legend"] if e[1] is not None]
        ours = [e for e in patches if e[0] in by_label]
        extra = [e for e in patches if e not in ours]
        bars = fig["axes"][0]["bars"]
        # a drawdown chart names its neutral ranked bars, a PAIRED chart its benchmark bars, each in their colour
        others = ({b["colour"] for b in bars if not b["hatch"]} if kind == DRAWDOWN else
                  {b["colour"] for b in bars[len(bars) // 2:]} if topic in PAIRED else set())
        if [e[1] for e in extra] != sorted(others):
            out.append(f"{topic}/{name}: legend patches {[e[0] for e in extra]} besides OWN_INDEX_STYLE's, "
                       f"not one for the bars in {sorted(others)}")
        labels = [e[0] for e in ours]
        if labels != sorted(labels, key=order.index):
            out.append(f"{topic}/{name}: legend labels {labels} out of OWN_INDEX_STYLE order")
        for label, c, h in ours:
            if (c, h) != by_label[label]:
                out.append(f"{topic}/{name}: legend {label!r} drawn in {c} hatch {h!r}")
        shown = {by_label[e[0]] for e in ours}
        if shown - drawn or drawn - shown:
            out.append(f"{topic}/{name}: legend styles {sorted(shown, key=str)} differ from the bars' "
                       f"{sorted(drawn, key=str)}")
    return out


def run_failures(runs, topics):
    """Check 5."""
    out = []
    for topic in topics:
        r = runs.get(topic)
        if r is None or r["error"]:
            out.append(f"{topic}: {r['error'] if r else 'did not run'}")
            continue
        for name in [*COMPARISONS.get(topic, ()), *COUNT_ONLY.get(topic, ())]:
            if name not in r["figures"]:
                out.append(f"{topic}: drew no {name}")
    return out


def rule_failures(cu):
    """Check 6, on the chart_utils module `cu`."""
    out = []
    tie = getattr(cu, "tie_verdict", None)
    if tie is None:
        return ["chart_utils has no tie_verdict"]
    for excess, want in ((0, "tie"), (0.19, "tie"), (-0.19, "tie"), (0.2, "ahead"), (-0.2, "behind"),
                         (0.194, "tie"), (0.196, "ahead"), (-0.196, "behind"), (3.5, "ahead"), (-3.5, "behind")):
        if tie(excess) != want:
            out.append(f"tie_verdict({excess}) is {tie(excess)!r}, not {want!r}")
    us = "NYSE_NASDAQ_AMEX"
    leg = {us: {"portfolio": {"cagr": 10.0}, "spy": {"cagr": 5.0}, "excess_cagr": 5.0}}   # no counts: not thin
    for kw, want in (({"excess": 0.05}, "tie"), ({"excess": 0.0}, "tie"), ({"excess": -4.0}, "behind"), ({}, "ahead"),
                     ({"invested": (9, 20)}, "thin"), ({"invested": (10, 20)}, "ahead")):
        got = cu.own_index_verdict(leg, us, **kw)
        if got != want:
            out.append(f"own_index_verdict({kw}) is {got!r}, not {want!r}")
    for topic in sorted(os.listdir(ROOT)):
        path = os.path.join(ROOT, topic, "generate_charts.py")
        if os.path.isfile(path) and OWN_BAND.search(open(path).read()):
            out.append(f"{topic}/generate_charts.py keeps a tie band of its own")
    return out


CHECKS = {1: lambda runs, s: count_failures(runs), 2: colour_failures, "2n": nudged_failures, 3: pin_failures,
          4: style_failures}


def mutant_failures(s):
    """Check 7: each mutant makes each check it names fail ("2n": check 2 on nudged results), on a copy of the
    file it breaks."""
    out = []
    for checks, rel, old, new, topics in MUTANTS:
        with mutant_copy(rel, old, new) as copy:
            if not check(copy is not None, f"7 MUTANTS anchor {old!r} in {rel} not found once"):
                continue
            runs = {nudged: run(topics, *copy, nudged) for nudged in {n == "2n" for n in checks}}
        for n in checks:
            if not CHECKS[n](runs[n == "2n"], s):
                out.append(f"check {n} passes on {rel} with {old.strip()!r} -> {new.strip()!r}")
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", help="comma-separated topics (default: every one in COMPARISONS and COUNT_ONLY)")
    only = ap.parse_args().topic
    topics = sorted({*COMPARISONS, *COUNT_ONLY})
    if only:
        unknown = set(only.split(",")) - set(topics)
        if unknown:
            ap.error(f"not in scope: {', '.join(sorted(unknown))}")
        topics = [t for t in topics if t in only.split(",")]
    print(f"{len(topics)} generators")
    cu = use_chart_utils(CHART_UTILS)
    s = cu.OWN_INDEX_STYLE   # the repo's, never a mutant's
    nudged_topics = [t for t in topics if t in COMPARISONS]
    runs, nudged = run(topics), run(nudged_topics, nudged=True)
    for n, label, failures in ((5, "RUNS", run_failures(runs, topics)),
                               (5, "RUNS nudged", run_failures(nudged, nudged_topics)), (1, "COUNT", count_failures(runs)),
                               (2, "COLOUR", colour_failures(runs, s)), (2, "NUDGED", nudged_failures(nudged, s)),
                               (3, "PINS", pin_failures(runs, s)),
                               (4, "STYLE", style_failures(runs, s)), (6, "RULE", rule_failures(cu))):
        for what in failures:
            check(False, f"{n} {label} {what}")
    if not only:
        for what in mutant_failures(s):
            check(False, f"7 MUTANTS {what}")
    if FAIL:
        print(f"FAIL: {len(FAIL)} checks failed")
        sys.exit(1)
    print("PASS")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--child":
        child(sys.argv[2], sys.argv[3], sys.argv[4] == "1", sys.argv[5:])
    else:
        main()
