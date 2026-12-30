#!/usr/bin/env python3
"""Comparison charts colour each market by the tie band and print no win count (chart_utils.own_index_verdict).

A market whose CAGR is within chart_utils.TIE_BAND (0.2 points) of its own index's is a tie, as the posts call
it. Each comparison chart colours its verdict bars ahead, tie or behind through own_index_verdict() and the
shared OWN_INDEX_STYLE, or, on a chart in SP500 (each market against the S&P 500 in USD), through
sp500_comparison_verdict() and SP500_STYLE (non-USD rows are unranked). The posts carry the counts of
markets that beat their index. Each generator runs from a copy in a temp dir on its committed results, with savefig recorded
(scripts/chart_record.py), so nothing is written under a topic's folder:

  1 COUNT     no text of a chart in COMPARISONS or COUNT_ONLY (footers, titles, axes texts, legend, tick
              labels) holds a win tally ("8 of 13 beat", "All 11", "all three", "Every market ... leads",
              "9 beat it by"); a match beside cash, invested, years, quarters or periods counts those, and a
              sentence listing too-thin legs lists their cash years
  2 COLOUR    on each chart whose rows print their excess ("(+0.01 vs ...)") or whose bars are the excess,
              every bar outside its PINS' unranked rows has its printed excess's colour: the tie colour under
              TIE_BAND in size, the behind colour at -TIE_BAND or below, the ahead colour or a dividend call's
              at TIE_BAND or above (the dividend tie's grey only in DIVIDEND_TIE_TOPICS); each chart checks at
              least one bar. Then every leg the results load is nudged to beat its own index by half the band
              (nudge, which must change a leg of every topic), and every ranked verdict bar of every chart in
              COMPARISONS, drawdowns and USD_EST aside, must take the tie colour, and each row in NUDGED_ROWS
              its verdict's style: a sign test fails here even where no committed leg sits near the band
  3 PINS      hatched rows are UNRANKED's and non-USD legs compared directly with SPY, and each row
              in ROWS has its verdict's style (deleveraging's Taiwan, +0.01, a tie); a drawdown chart's bars
              that aren't hatched share one colour
  4 STYLE     every verdict bar takes a style from its chart's style map (a drawdown chart's ranked bars one
              neutral colour); the legend's patches carry that map's labels in its order, each in its own
              colour and hatch, one for each style drawn and none for a style not drawn; besides those, a
              drawdown chart names its neutral ranked bars in their colour, a chart in OTHER_PATCHES exactly
              the patches it lists (a paired chart's benchmark, in the colour it had before the tie band), and
              no other chart has another patch; each chart in ONE_TEXT_COLOUR draws its texts in one colour
  5 SP500     each SP500 chart's footer carries chart_utils.SP500_NOTE, or for a USD_EST chart its own rough
              USD wording; every bar of its SPY series (SPY_SERIES) is the US leg's benchmark CAGR; the USD_EST
              chart's "In USD, ... clear(s) it." sentence names the rows drawn ahead,
              on the committed results and nudged (where the US row is a tie and so not named)
  6 RULE      chart_utils.tie_verdict() splits at TIE_BAND either way on the excess as its 2dp label prints it
              (0.196 is ahead, 0.194 a tie), own_index_verdict() takes an excess and invested counts in place of
              the file's, portfolio_verdict() gives one portfolio of a multi-portfolio entry its verdict on that
              portfolio's recorded excess and cash count, sp500_verdict() splits the same way and calls a leg
              invested under half its periods
              thin, SP500_STYLE keeps OWN_INDEX_STYLE's colours under S&P 500 labels, both style helpers draw a
              palette passed as style=, and no generate_charts.py keeps a TIE_BAND or TIE_PP
  7 WINDOW    rising-yield on a run-window file (window: each leg stamped with an end date) draws its window
              chart against each leg's own index: checks 3 and 4 on WINDOW_CHARTS (Japan, +0.19, a tie)
  8 ROE       roe-dupont's comparison uses its legend colours except for hatched unranked portfolios.
              Its footer explains what the colours mean.
  9 RUNS      every generator in scope runs to the end and draws its named charts
 10 MUTANTS   each check above fails on code that breaks it: each of MUTANTS runs its topics the way its
              checks read them (as committed, nudged, on the window file, truncated or with the US leg failed;
              6 reads chart_utils alone)
 11 SHORT     dcf-threshold with only its US leg full-window (truncate), and with its US leg failed as well
              (fail-us), draws no S&P 500 ranking and still draws each complete leg's strategy and benchmark
              drawdowns, in order, each non-US benchmark a drawdown of its own (bench_dd)
 12 MARKETS   dcf-threshold's two comparison charts draw each complete entry of exchange_comparison.json once, under
              its market name and with its figures, whatever the returns files beside it hold (stale); with no
              exchange_comparison.json, load_results() reads the returns files
 13 TICKS     the MARKET_CAGRS charts draw recorded returns, name excluded and thin markets, and place a tick at
              the measured local CAGR on each ranked row. The footer names the markets with dividend calls.

Usage:  python scripts/test_own_index_colours.py [--topic TOPIC[,TOPIC...]]
"""
import argparse
import os
import re
import sys

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from chart_record import (CHART_UTILS, ROOT, json_hook, mutant_copy, no_layout, run_child,   # noqa: E402
                          run_topics, use_chart_utils)

CAGR, EXCESS, PLAIN, DRAWDOWN = "cagr", "excess", "plain", "drawdown"   # PLAIN: rows print no excess
C1, C2, C3 = "1_comparison_cagr.png", "2_comparison_excess.png", "3_comparison_cagr.png"
MARKET_CAGRS = {  # chart name and markets omitted from the committed comparison
    "52-week-low": ("comparison_cagr.png", {"PAR", "OSL"}),
    "oversold-quality": ("comparison_cagr.png", {"JNB", "OSL"}),
    "pe-compression": ("comparison_cagr.png", {"JNB", "SES", "OSL"}),
    "ev-ebitda-relative": ("comparison_cagr.png", {"OSL"}),
    "etf-underowned": (C1, {"HKSE", "SHZ_SHH", "ASX", "JPX", "STO", "JNB", "OSL"}),
    "earnings-consistency": (C1, {"OSL"}),
    "equity-growth": (C1, set()),
    "price-to-book": ("comparison_cagr.png", {"OSL"}),
    "small-value": ("comparison_cagr.png", set()),
    "tangible-book": (C1, set()),
    "yield-gap": (C1, {"JNB", "OSL"}),
    "earnings-yield": (C1, {"SAU"}),
    "magic-formula": ("comparison_cagr.png", set()),
    "sector-momentum": (C1, set()),
    "price-momentum": (C1, {"OSL"}),
    "revenue-surprise": (C1, set()),
}
COMPARISONS = {   # topic -> {comparison chart: what its bars show}
    **{topic: {name: CAGR} for topic, (name, _) in MARKET_CAGRS.items()},
    "deleveraging": {C1: CAGR, C2: EXCESS},
    "cyclical-timing": {C1: CAGR},
    "asset-growth": {"comparison_cagr.png": CAGR, "comparison_cagr_excess.png": CAGR},
    "industry-leader": {C1: CAGR},
    "small-cap": {C1: CAGR},
    "working-capital": {"comparison_cagr.png": CAGR},
    "fcf-conversion": {C1: CAGR},
    "graham-timing": {"comparison_cagr.png": CAGR},
    "cash-conversion": {C1: CAGR, "2_comparison_drawdown.png": DRAWDOWN},
    "dcf-discount": {C1: CAGR},
    "owner-earnings": {C1: CAGR},
    "low-debt": {C1: PLAIN},
    "value-momentum": {C1: PLAIN},
    "net-debt-ebitda": {C1: PLAIN},
    "high-yield": {C3: PLAIN},
    "etf-rebalancing": {C1: CAGR},
    "etf-concentration": {C1: CAGR},
    "dividend-growth": {C3: PLAIN},
    "graham-number": {C2: EXCESS},
    "relative-strength": {C1: PLAIN},
    "52-week-high": {C1: PLAIN},
    "income-quality": {C1: PLAIN},
    "etf-crowding": {C1: PLAIN},
    "quality-momentum": {C1: PLAIN},
    "dcf-threshold": {C1: EXCESS},
    "dividend-coverage": {C1: PLAIN},
    "rising-yield": {C1: PLAIN},
    "margin-expansion": {C1: PLAIN},
    "sustained-roic": {C1: PLAIN},
    "revenue-accel": {C1: PLAIN},
}
WINDOW_CHARTS = {"rising-yield@window": {C1: PLAIN}}   # rising-yield drawn from a run-window file (check 7)
COUNT_ONLY = {"roe-dupont": (C1,)}
SP500 = {(t, C1) for t in ("etf-crowding", "quality-momentum", "dcf-threshold",
                           "dividend-coverage", "rising-yield", "revenue-accel")}   # against the S&P 500 in USD: SP500_STYLE
USD_EST = {"dividend-coverage", "rising-yield"}   # rough USD CAGRs against the S&P 500: own footer, no SP500_NOTE
VERTICAL = {"low-debt", "net-debt-ebitda", "52-week-high", "dcf-threshold", "revenue-accel"}   # rows are x tick labels
SERIES = {   # (topic, chart) -> (series drawn one after another, the one that carries the verdict); else (1, 0)
    ("low-debt", C1): (2, 0), ("relative-strength", C1): (2, 0), ("52-week-high", C1): (2, 0),
    ("income-quality", C1): (2, 0), ("rising-yield@window", C1): (2, 0), ("dcf-threshold", C1): (3, 2),
    ("sustained-roic", C1): (2, 0), ("revenue-accel", C1): (2, 0),
}
SPY_SERIES = {"revenue-accel": 1, "dcf-threshold": 1}   # topic -> which of its C1 chart's series is SPY
OTHER_PATCHES = {   # (topic, chart) -> the legend's patches besides its style map's: (label, colour)
    ("low-debt", C1): [("Local Benchmark", "#e8711a")],
    ("relative-strength", C1): [("Benchmark (local index unless noted)", "#9e9e9e")],
    ("52-week-high", C1): [("Benchmark (named under each exchange)", "#9e9e9e")],
    ("income-quality", C1): [("Local benchmark", "#6b7280")],
    ("rising-yield@window", C1): [("Its local benchmark", "#aab7b8")],
    ("dcf-threshold", C1): [("DCF Threshold", "#1a6faf"), ("SPY", "#ff7f0e")],
    ("sustained-roic", C1): [("Local benchmark", "#6b7280")],
    ("revenue-accel", C1): [("S&P 500 (SPY, USD)", "#e8711a")],
}
ONE_TEXT_COLOUR = {("relative-strength", C1)}   # its excess annotations: no sign colour beside the bar's verdict
ROE = ("roe-dupont", C1, [("Quality ROE", "#2196f3"), ("Margin-Driven", "#4caf50"), ("Leverage-Driven", "#f44336"),
                          ("Local benchmark", "#9e9e9e")], "Bar colours mark the portfolio, not a verdict")
DIVIDEND_CALLS = {  # post-specific calls on the committed comparisons
    "52-week-low": {"div_tie": {"TSX", "LSE"}},
    "earnings-consistency": {"div_tie": {"STO", "TAI_TWO", "HKSE"}},
    "pe-compression": {"dividend": {"STO", "TAI", "LSE"}},
    "earnings-yield": {"div_tie": {"SET", "SIX"}, "not_called": {"NSE", "TAI", "SHZ_SHH", "TSX", "JPX"}},
    "magic-formula": {"div_tie": {"SHH", "SET", "TSX"}, "not_called": {"TAI", "JPX", "KSC"}},
    "equity-growth": {"dividend": {"TSX"}},
    "price-to-book": {"dividend": {"SES", "LSE", "SHZ_SHH", "SIX", "KSC"}},
    "small-value": {"dividend": {"HKSE"}},
    "tangible-book": {"dividend": {"TAI_TWO", "SES", "SET"}},
    "yield-gap": {"dividend": {"HKSE", "JPX", "SHZ_SHH", "SET", "TAI_TWO"}},
    "sector-momentum": {"dividend": {"SHH_SHZ"}},
    "price-momentum": {"dividend": {"SET", "JPX", "SES"}},
    "revenue-surprise": {"dividend": {"LSE"}},
}
DIVIDEND_TIE_TOPICS = {topic for topic, calls in DIVIDEND_CALLS.items() if "div_tie" in calls}
_SA, _NO, _TH = "South Africa", "no_index", "thin"
UNRANKED = {   # (topic, chart) -> {row label prefix: verdict} for every hatched row, on the committed results
    ("asset-growth", "comparison_cagr.png"): {"SAU": _NO},
    ("asset-growth", "comparison_cagr_excess.png"): {"SAU": _NO},
    ("cash-conversion", C1): {_SA: _NO},
    ("cash-conversion", "2_comparison_drawdown.png"): {_SA: _NO},
    ("cyclical-timing", C1): {"JNB": _NO, "SAU": _NO},
    ("dcf-discount", C1): {"Saudi": _NO},
    ("52-week-low", "comparison_cagr.png"): {"SES": _TH, "STO": _TH, "JNB": _NO},
    ("oversold-quality", "comparison_cagr.png"): {
        "India": _TH, "Sweden": _TH, "Korea": _TH, "Switzerland": _TH, "Taiwan": _TH, "Thailand": _TH,
        "Indonesia": _NO, "Italy": _NO, "Malaysia": _NO},
    ("pe-compression", "comparison_cagr.png"): {"Switzerland": _TH, "Malaysia": _NO, "Poland": _NO,
                                                "Saudi Arabia": _NO, "Indonesia": _NO, "Italy": _NO},
    ("ev-ebitda-relative", "comparison_cagr.png"): {_SA: _NO},
    ("earnings-consistency", C1): {"JNB": _NO, "MIL": _NO, "KLS": _NO},
    ("earnings-yield", C1): {_SA: _NO},
    ("equity-growth", C1): {_SA: _NO},
    ("fcf-conversion", C1): {"SAU": _NO, "KSC": _TH, "SAO": _TH, "STO": _TH},
    ("graham-timing", "comparison_cagr.png"): {"JKT": _NO},
    ("magic-formula", "comparison_cagr.png"): {_SA: _NO, "Indonesia": _NO, "Saudi Arabia": _NO},
    ("net-debt-ebitda", C1): {"MIL": _NO, "SAU": _NO, "TLV": _NO, "AMS": _NO, "BME": _NO},
    ("owner-earnings", C1): {_SA: _NO, "Israel": _NO, "Saudi": _NO},
    ("price-momentum", C1): {_SA: _NO, "Italy": _NO, "Malaysia": _NO},
    ("price-to-book", "comparison_cagr.png"): {_SA: _NO, "Malaysia": _NO},
    ("roe-dupont", C1): {_SA: _NO},
    ("small-cap", C1): {_SA: _NO},
    ("small-value", "comparison_cagr.png"): {_SA: _NO},
    ("tangible-book", C1): {_SA: _NO},
    ("value-momentum", C1): {"JNB": _NO, "KLS": _NO, "MIL": _NO},
    ("working-capital", "comparison_cagr.png"): {"SAU": _NO},
    ("yield-gap", C1): {"Indonesia": _NO, "Malaysia": _NO, "Saudi Arabia": _NO, "Poland": _NO},
    ("high-yield", C3): {"Australia": _NO, _SA: _NO, "Brazil": _NO, "Saudi": _NO,
                         "Japan": _TH, "Korea": _TH, "India": _TH},
    ("etf-rebalancing", C1): {"JNB": _NO},
    ("etf-concentration", C1): {"JNB": _NO},
    ("dividend-growth", C3): {"Germany": _TH, "Switzerland": _TH, "Korea": _TH, "Sweden": _TH, "Taiwan": _TH,
                              "China": _TH},
    ("relative-strength", C1): {_SA: _NO, "Italy": _NO},
    ("52-week-high", C1): {"JNB": _NO, "MIL": _NO, "KLS": _NO},
    ("income-quality", C1): {_SA: _NO},
    ("etf-underowned", C1): dict.fromkeys(("Germany", "Switzerland", "Singapore", "Brazil", "UK", "India (BSE+NSE)",
                                          "Korea", "Thailand", "Canada", "Taiwan"), _NO),
    ("quality-momentum", C1): {"OSL": _TH},
    ("dcf-threshold", C1): {"Singapore": _TH, _SA: _TH},
    ("margin-expansion", C1): {_SA: _NO},
    ("sustained-roic", C1): {_SA: _NO},
    ("revenue-surprise", C1): {"China": _TH, "Japan": _TH, "Taiwan": _TH},
}
DCF_MARKETS = {   # dcf-threshold's comparison file key -> its row label
    "NYSE_NASDAQ_AMEX": "United States", "BSE_NSE": "India", "JPX": "Japan", "LSE": "United Kingdom",
    "SHZ_SHH": "China", "HKSE": "Hong Kong", "TAI_TWO": "Taiwan", "SET": "Thailand", "XETRA": "Germany",
    "KSC": "South Korea", "TSX": "Canada", "STO": "Sweden", "SIX": "Switzerland", "SES": "Singapore", "JNB": _SA}
ROWS = [   # (topic, chart, row label prefix, verdict): the ties the issue names, each band edge in the data, and
    # an ahead and a behind row where a chart has both
    ("deleveraging", C1, "Taiwan", "tie"),                 # +0.01
    ("deleveraging", C2, "Taiwan", "tie"),
    ("small-cap", C1, "US (", "tie"),                      # -0.03
    ("small-cap", C1, "Taiwan", "tie"),                    # -0.14
    ("net-debt-ebitda", C1, "SET", "tie"),                 # +0.14
    ("net-debt-ebitda", C1, "ASX", "behind"),              # -0.21
    ("low-debt", C1, "India", "tie"),                      # -0.19
    ("low-debt", C1, "United States", "behind"),           # -0.21
    ("dcf-discount", C1, "US (", "tie"),                   # +0.12
    ("cyclical-timing", C1, "XETRA", "ahead"),             # +0.21
    ("industry-leader", C1, "Taiwan", "behind"),           # -0.44
    ("earnings-consistency", C1, "JPX", "ahead"),          # +3.38, under the S&P 500's 7.85%
    ("earnings-consistency", C1, "NSE", "behind"),         # -2.02, over the S&P 500's 7.85%
    ("oversold-quality", "comparison_cagr.png", "US (", "tie"),
    ("value-momentum", C1, "KSC", "behind"),
    ("high-yield", C3, "Hong Kong", "ahead"),              # +6.29
    ("high-yield", C3, "Thailand", "ahead"),               # +0.26
    ("etf-rebalancing", C1, "LSE", "ahead"),               # +5.96
    ("etf-rebalancing", C1, "SIX", "ahead"),               # +0.41
    ("etf-rebalancing", C1, "SET", "behind"),              # -0.48
    ("etf-concentration", C1, "TSX", "ahead"),             # +0.28
    ("etf-concentration", C1, "SHZ+SHH", "behind"),        # -0.59
    ("dividend-growth", C3, "US", "ahead"),                # +0.21
    ("dividend-growth", C3, "Japan", "ahead"),             # +0.51
    ("graham-number", C2, "Germany", "ahead"),             # +2.04
    ("graham-number", C2, "India", "behind"),              # -1.48
    ("relative-strength", C1, "Sweden", "ahead"),          # +8.28
    ("relative-strength", C1, "Japan", "behind"),          # -0.48
    ("52-week-high", C1, "HKSE", "ahead"),                 # +5.87
    ("52-week-high", C1, "NYSE", "behind"),                # -2.84
    ("income-quality", C1, "Korea", "ahead"),              # +1.64
    ("income-quality", C1, "India", "behind"),             # -1.18
    ("income-quality", C1, "UK", "ahead"),                 # +6.30, its high-low spread 0.05
    ("income-quality", C1, "Taiwan", "ahead"),             # +2.63, its high-low spread -0.84
    ("etf-underowned", C1, "US (NYSE+NASDAQ)", "behind"),
    ("etf-crowding", C1, "SAO", "cross_currency"),
    ("etf-crowding", C1, "JNB", "cross_currency"),
    ("etf-crowding", C1, "OSL", "cross_currency"),
    ("quality-momentum", C1, "NYSE", "ahead"),             # +0.52
    ("quality-momentum", C1, "XETRA", "cross_currency"),
    ("dcf-threshold", C1, "United States", "ahead"),       # +3.60
    ("dcf-threshold", C1, "Sweden", "cross_currency"),
    ("dcf-threshold", C1, "Japan", "cross_currency"),
    ("dividend-coverage", C1, "Switzerland", "tie"),       # USD -0.19
    ("dividend-coverage", C1, "US", "ahead"),              # USD +3.71
    ("dividend-coverage", C1, "Hong Kong", "behind"),      # USD -0.57
    ("rising-yield", C1, "US", "ahead"),                   # USD +2.21
    ("rising-yield", C1, "Canada", "behind"),              # USD -0.88
    ("rising-yield@window", C1, "Japan", "tie"),           # +0.19 against its own index
    ("rising-yield@window", C1, "US", "ahead"),            # +2.21
    ("rising-yield@window", C1, "India", "behind"),        # -3.80
    ("margin-expansion", C1, "US (", "tie"),               # -0.16
    ("margin-expansion", C1, "Singapore", "behind"),       # -0.30
    ("margin-expansion", C1, "UK", "ahead"),               # +6.66
    ("sustained-roic", C1, "US", "ahead"),                 # +1.96
    ("sustained-roic", C1, "Hong Kong", "behind"),         # -0.38
    ("revenue-accel", C1, "United States", "behind"),      # -3.78
    ("revenue-accel", C1, "India", "cross_currency"),
    ("revenue-surprise", C1, "US (", "ahead"),             # +3.54
    ("revenue-surprise", C1, "UK", "dividend"),            # +2.38
    ("revenue-surprise", C1, "Canada", "tie"),             # 0.00
    ("revenue-surprise", C1, "Germany", "behind"),         # -3.80
]
NUDGED_ROWS = [("dividend-coverage", C1, "US", "tie"), ("rising-yield", C1, "US", "tie")]   # USD +0.1
CLEARS = re.compile(r"In USD, (.+?) clears? it\.", re.S)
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
    (("2n",), "high-yield/generate_charts.py", "verdicts = [own_index_verdict(all_results, k) for k in keys]",
     'verdicts = ["ahead" if all_results[k]["portfolio"]["cagr"] > all_results[k]["spy"]["cagr"] else "behind" '
     'for k in keys]', ("high-yield",)),
    ((3,), "etf-rebalancing/generate_charts.py",
     "verdicts = [own_index_verdict(all_results, k) for k in names]",
     'verdicts = ["tie" for k in names]', ("etf-rebalancing",)),
    ((3,), "income-quality/generate_charts.py", "portfolio_verdict(all_data, key, 'high', 'high_excess_cagr')",
     '{"ahead": "behind", "behind": "ahead"}.get(v := portfolio_verdict(all_data, key, "high", '
     '"high_excess_cagr"), v)', ("income-quality",)),
    ((3,), "income-quality/generate_charts.py", "portfolio_verdict(all_data, key, 'high', 'high_excess_cagr')",
     "portfolio_verdict(all_data, key, 'high', 'high_low_spread')", ("income-quality",)),
    ((3, "2n"), "margin-expansion/generate_charts.py", "style_own_index_bars(bars, verdicts)",
     'style_own_index_bars(bars, ["ahead" if data[u]["portfolios"]["expanding"]["cagr"] > '
     'data[u]["portfolios"]["sp500"]["cagr"] else "behind" for u in keys])', ("margin-expansion",)),
    ((3, "2n"), "sustained-roic/generate_charts.py", "style_own_index_bars(bars, verdicts)",
     'style_own_index_bars(bars, ["ahead"] * len(verdicts))', ("sustained-roic",)),
    (("2n",), "revenue-accel/generate_charts.py", "style_own_index_bars(bars, verdicts, style=SP500_STYLE)",
     'style_own_index_bars(bars, ["ahead" if v == "tie" else v for v in verdicts], style=SP500_STYLE)',
     ("revenue-accel",)),
    ((5,), "revenue-accel/generate_charts.py", 'spy_cagrs.append(spy_series(data)["cagr"])',
     'spy_cagrs.append(data["spy"]["cagr"])', ("revenue-accel",)),
    (("2n",), "quality-momentum/generate_charts.py", "handles = style_sp500_comparison(ax, bars, all_data, keys)",
     'handles = style_sp500_comparison(ax, bars, all_data, keys); [b.set_facecolor("#27ae60" if c >= spy_cagr '
     'else "#c0392b") for b, c in zip(bars, cagrs)]', ("quality-momentum",)),
    ((4,), "dcf-threshold/generate_charts.py", "bars = ax.bar([i + width for i in x], excess, width, alpha=0.85)",
     "bars = ax.bar([i + width for i in x], excess, width, alpha=0.85); bars = ax.containers[0]",
     ("dcf-threshold",)),
    (("5n",), "chart_utils.py", 'usd_clearance_line(usds, names, [v == "ahead" for v in verdicts])',
     "usd_clearance_line(usds, names, [u > spy_cagr for u in usds])", ("dividend-coverage",)),
    ((4,), "low-debt/generate_charts.py",
     'ax.bar([i + width/2 for i in x], spy_cagrs, width, color=COLORS["spy"], alpha=0.5)',
     'ax.bar([i + width/2 for i in x], spy_cagrs, width, color="#27ae60", alpha=0.5)', ("low-debt",)),
    ((4,), "relative-strength/generate_charts.py", 'fontsize=8, color="#333333")',
     'fontsize=8, color="#27ae60" if exc >= 0 else "#c0392b")', ("relative-strength",)),
    ((6,), "chart_utils.py", "colour, hatch, _ = style[verdict]",
     "colour, hatch, _ = OWN_INDEX_STYLE.get(verdict, style[verdict])", ()),
    ((6,), "chart_utils.py", 'return "thin" if leg_is_too_thin(invested) else tie_verdict(excess)',
     "return tie_verdict(excess)", ()),
    ((6,), "chart_utils.py", "invested = None if cash is None else (total - cash, total)", "invested = None", ()),
    ((6,), "chart_utils.py", '"excess_cagr": entry.get(excess_key)}', '"excess_cagr": None}', ()),
    ((6,), "chart_utils.py", "if _on_sp500(data, key, spy):\n        return leg_excess", "if True:\n        return leg_excess",
     ()),
    ((6,), "chart_utils.py", "on_spy = recorded or _series_matches_us(data, key)", "on_spy = _series_matches_us(data, key)", ()),
    ((6,), "chart_utils.py", "on_spy = recorded or _series_matches_us(data, key)", "on_spy = recorded", ()),
    ((6,), "chart_utils.py", "on_spy = recorded is None and entry", "on_spy = entry", ()),
    ((6,), "chart_utils.py", 'on_spy = recorded is None and entry["spy"]["cagr"] == spy', "on_spy = False", ()),
    ((6,), "chart_utils.py", "return leg_excess(data[key])\n    return round",
     'return round(data[key]["portfolio"]["cagr"] - data[key]["spy"]["cagr"], 2)\n    return round', ()),
    ((6,), "chart_utils.py", 'if not data[k].get("window_truncated") and not _spy_mismatch(data, k, spy)]',
     "if not _spy_mismatch(data, k, spy)]", ()),
    ((6,), "chart_utils.py", ' and not _spy_mismatch(data, k, spy)]', "]", ()),
    ((6,), "chart_utils.py", "return _on_sp500(data, key, spy) and round", "return _series_matches_us(data, key) and round",
     ()),
    ((6, "11f"), "chart_utils.py", "    try:\n        spy = sp500_cagr(data)\n    except ValueError:\n        return []\n",
     "    spy = sp500_cagr(data)\n", ("dcf-threshold",)),
    ((6,), "chart_utils.py", '"ranked with these markets."]', '"ranked with these markets, as it was measured over another window."]',
     ()),
    ((6,), "chart_utils.py", "*short_window_lines(data, left_out)", "*[]", ()),
    ((6,), "chart_utils.py", "*spy_mismatch_lines(data, left_out, spy)", "*[]", ()),
    ((11, "11f"), "dcf-threshold/generate_charts.py", "    keys = cagr_keys(all_results)\n", "", ("dcf-threshold",)),
    ((11,), "dcf-threshold/generate_charts.py", "len(keys) >= 2:\n        cagr_comparison_chart",
     "keys:\n        cagr_comparison_chart", ("dcf-threshold",)),
    ((11,), "dcf-threshold/generate_charts.py", 'spy_dd = [all_results[k]["spy"]', 'spy_dd = [all_results[k]["portfolio"]',
     ("dcf-threshold",)),
    ((11,), "dcf-threshold/generate_charts.py", 'spy_dd = [all_results[k]["spy"]["max_drawdown"] for k in keys]',
     'spy_dd = [all_results[keys[0]]["spy"]["max_drawdown"] for k in keys]', ("dcf-threshold",)),
    ((12,), "dcf-threshold/generate_charts.py", "[EXCHANGE_LABELS.get(k, k) for k in keys]",
     "[EXCHANGE_LABELS.get(k, k) for k in sorted(keys)]", ("dcf-threshold",)),
    ((12, "12s"), "dcf-threshold/generate_charts.py", "            return json.load(f)\n",
     "            results.update(json.load(f))\n", ("dcf-threshold",)),
    (("12s",), "dcf-threshold/generate_charts.py", "            return json.load(f)\n",
     "            results = json.load(f)\n        for k in results:\n"
     "            path = os.path.join(results_dir, f\"returns_{k}.json\")\n"
     "            results[k] = json.load(open(path)) if os.path.exists(path) else results[k]\n"
     "        return results\n", ("dcf-threshold",)),
    ((6,), "chart_utils.py", "style_own_index_bars(bars, verdicts, style=SP500_STYLE)\n    fx_rows",
     "[b.set_color(SP500_STYLE[v][0]) for b, v in zip(bars, verdicts)]\n    fx_rows", ()),
    ((6,), "chart_utils.py", "leg_invested(data[k]) if data else None) for k, u", "None) for k, u", ()),
    ((6,), "chart_utils.py", "*(not_ranked_lines(data, keys, verdicts) if data else [])", "*[]", ()),
    ((7,), "rising-yield/generate_charts.py",
     "verdicts = [own_index_verdict(data, k) for k, _ in ranked]",
     'verdicts = [__import__("chart_utils").sp500_verdict(round(usd_cagr(k, v["portfolio"]["cagr"]) '
     '- us_spy("cagr"), 2)) for k, v in ranked]', ("rising-yield",)),
    ((3, 13), "etf-underowned/generate_charts.py", "all_results, [k for k in cagr_keys(all_results)",
     '{k: {**v, "annual_returns": []} for k, v in all_results.items()}, [k for k in cagr_keys(all_results)',
     ("etf-underowned",)),
    ((13,), "chart_utils.py", "include_thin_proxies=True", "include_thin_proxies=False", ("earnings-consistency",)),
    ((13,), "chart_utils.py", 'benches = [data[k]["spy"][metric] for k in keys]', "benches = values", ("52-week-low",)),
    ((13,), "chart_utils.py", "lines.append(f\"Not shown, {reason}: {names}.\")",
     "lines.append(reason)", ("oversold-quality",)),
    ((13,), "chart_utils.py", "ax.barh(i, val, color=colour", "ax.barh(i, val * 2, color=colour", ("small-value",)),
    ((13,), "chart_utils.py", '*own_index_cagr_lines(keys, verdicts, basis="Ticks show comparable local indices.")',
     '"Ticks show comparable local indices."', ("pe-compression",)),
    ((6,), "chart_utils.py", "short_window_lines(data, keys) if cut_note", "short_window_lines(data, data) if cut_note", ()),
]
FAIL = []


def check(cond, what):
    if not cond:
        FAIL.append(what)
        print(f"  FAIL {what}")
    return cond


# ---------------------------------------------------------------- child: run generators, record figures

def snapshot(fig):
    """Per axes: the title; each bar's centre, far end, colour and hatch; each text with its position and
    colour; the tick labels with their positions; the legend's entries (label, patch colour and hatch, or None
    for a line); the figure's footers."""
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
            "ticks": [(float(x), float(y)) for c in ax.collections for x, y in c.get_offsets()],
            "vlines": [float(x[0]) for line in ax.lines if len(x := line.get_xdata()) == 2 and x[0] == x[1]],
            "bars": [{"x": float(p.get_x() + p.get_width() / 2), "y": float(p.get_y() + p.get_height() / 2),
                      "w": float(p.get_x() + p.get_width()), "h": float(p.get_y() + p.get_height()),
                      "colour": to_hex(p.get_facecolor()), "hatch": p.get_hatch()}
                     for p in ax.patches if type(p) is Rectangle],
            "texts": [(t.get_text(), *map(float, t.get_position()), to_hex(t.get_color())) for t in ax.texts],
            "xticks": [(float(x), t.get_text()) for x, t in zip(ax.get_xticks(), ax.get_xticklabels())],
            "yticks": [(float(y), t.get_text()) for y, t in zip(ax.get_yticks(), ax.get_yticklabels())],
            "legend": entries,
        })
    return {"axes": axes, "footers": [t.get_text() for t in fig.texts]}


CHANGED = [0]   # legs the hook changed in the current topic's run


def legs(obj):
    """Each leg the loaded file holds: itself, or each of its values."""
    return [leg for leg in ([obj, *obj.values()] if isinstance(obj, dict) else ()) if isinstance(leg, dict)]


def nudge(obj):
    """Each leg the loaded file holds beats its own index by half the tie band: its CAGR its benchmark's plus
    0.1, or plus 0.001 where CAGRs are fractions (under 1 in size), and its recorded excess that much.
    cash-conversion's legs keep theirs under portfolios.low_ccc, .sp500 and low_vs_spy, income-quality's under
    portfolios.high, .sp500 and high_excess_cagr, margin-expansion's and sustained-roic's likewise."""
    for leg in legs(obj):
        port, bench = leg.get("portfolio"), leg.get("spy")
        for mine in ("low_ccc", "high", "expanding", "sustained"):
            if isinstance(leg.get("portfolios"), dict) and {mine, "sp500"} <= set(leg["portfolios"]):
                port, bench = leg["portfolios"][mine], leg["portfolios"]["sp500"]
        if not (isinstance(port, dict) and isinstance(bench, dict)
                and isinstance(port.get("cagr"), (int, float)) and isinstance(bench.get("cagr"), (int, float))):
            continue
        step = 0.1 if abs(bench["cagr"]) >= 1 else 0.001
        port["cagr"] = bench["cagr"] + step
        CHANGED[0] += 1
        for holder in (leg, leg.get("comparison")):
            if isinstance(holder, dict) and "excess_cagr" in holder:
                holder["excess_cagr"] = step
        for key in ("low_vs_spy", "high_excess_cagr", "expanding_vs_spy", "sustained_excess_cagr"):
            if key in leg:
                leg[key] = step
    return obj


def window(obj):
    """Each leg the loaded file holds is a run-window leg: it gets an end date (chart_utils.window_end)."""
    for leg in legs(obj):
        if isinstance(leg.get("portfolio"), dict) and not leg.get("end_date"):
            leg["end_date"] = "2025-07-01"
            CHANGED[0] += 1
    return obj


US = "NYSE_NASDAQ_AMEX"


def bench_dd(leg):
    """The benchmark drawdown the short hooks give a non-US leg, its own as its strategy's is: half that, less 1."""
    return round(leg["portfolio"]["max_drawdown"] / 2 - 1, 2)


def shorten(obj, fail_us):
    """Every leg the loaded file holds but the US one is measured over a shorter window, against a benchmark
    drawdown of its own (bench_dd); with `fail_us` the US leg failed too (an error row, as a backtest writes one)."""
    for leg in legs(obj):
        if not isinstance(leg.get("portfolio"), dict):
            continue
        if leg.get("universe") != US:
            leg["window_truncated"] = True
            if isinstance(leg.get("spy"), dict) and isinstance(leg["portfolio"].get("max_drawdown"), (int, float)):
                leg["spy"]["max_drawdown"] = bench_dd(leg)
        elif fail_us:
            leg.clear()
            leg["error"] = "no data"
        else:
            continue
        CHANGED[0] += 1
    return obj


def stale(obj):
    """A returns file (one leg at its top level) holds another run's CAGR, 50 points up; exchange_comparison.json is
    left as it is."""
    if isinstance(obj, dict) and isinstance(obj.get("portfolio"), dict) and "cagr" in obj["portfolio"]:
        obj["portfolio"]["cagr"] += 50
    return obj


HOOKS = {"nudge": nudge, "window": window, "stale": stale, "truncate": lambda obj: shorten(obj, False),
         "fail-us": lambda obj: shorten(obj, True)}


def child(out, chart_utils, mode, topics):
    import json
    use_chart_utils(chart_utils)
    if mode in HOOKS:
        json_hook(HOOKS[mode])
    no_layout()
    runs = {}
    for topic in topics:   # one at a time, so each counts the legs its hook changed
        CHANGED[0] = 0
        for name, r in run_topics([topic], snapshot).items():
            runs[name] = {**r, "changed": CHANGED[0]}
    with open(out, "w") as fh:
        json.dump(runs, fh)


# ---------------------------------------------------------------- parent: checks

def run(topics, chart_utils=CHART_UTILS, sources=None, mode=""):
    """Recorded figures per topic, on the committed results or on ones a HOOKS mode rewrote; `sources` maps a
    topic to a generate_charts.py to run in place of its own."""
    return run_child(os.path.abspath(__file__), [chart_utils, mode or "-"], topics, sources)


def figure(runs, topic, name):
    return runs.get(topic, {}).get("figures", {}).get(name)


def comparisons(runs, kinds=(CAGR, EXCESS, PLAIN, DRAWDOWN), registry=None):
    """(topic, chart, kind, figure) for each drawn chart in the registry (COMPARISONS) whose bars show one of
    `kinds`."""
    for topic, charts in (registry or COMPARISONS).items():
        for name, kind in charts.items():
            fig = figure(runs, topic, name)
            if fig is not None and kind in kinds:
                yield topic, name, kind, fig


def style(st, topic, name):
    """The chart's style map: SP500_STYLE on an SP500 chart, else OWN_INDEX_STYLE."""
    return st["sp500" if (topic, name) in SP500 else "own"]


def series(topic, name, fig):
    """(verdict bars, other bars): the series SERIES names, drawn one after another."""
    bars = fig["axes"][0]["bars"]
    groups, at = SERIES.get((topic, name), (1, 0))
    n = len(bars) // groups
    return bars[at * n:(at + 1) * n], bars[:at * n] + bars[(at + 1) * n:]


def strategy_bars(topic, name, fig):
    return series(topic, name, fig)[0]


def vertical(topic):
    return topic.partition("@")[0] in VERTICAL


def row(topic, bar):
    return bar["x"] if vertical(topic) else bar["y"]


def row_label(topic, fig, bar):
    """The tick label nearest the bar's row, within half a row."""
    ticks = fig["axes"][0]["xticks" if vertical(topic) else "yticks"]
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


def comparison_file(topic):
    import json
    with open(os.path.join(ROOT, topic, "results", "exchange_comparison.json")) as fh:
        return json.load(fh)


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
        return bar["h" if vertical(topic) else "w"]
    for text, x, y, _ in fig["axes"][0]["texts"]:
        m = ROW_EXCESS.search(text)
        if m and abs((x if vertical(topic) else y) - row(topic, bar)) < 1e-6:
            return float(m.group(1))
    return None


def band_colours(topic, excess, s):
    """The colours a ranked bar whose label prints this excess may take."""
    if abs(round(excess, 2)) < 0.2:
        return {s["tie"][0]}
    if excess < 0:
        return {s["behind"][0]}
    ahead = ("ahead", "not_called", "dividend") + (("div_tie",) if topic in DIVIDEND_TIE_TOPICS else ())
    return {s[v][0] for v in ahead if v in s}


def unranked(topic, name, label):
    for prefix, verdict in UNRANKED.get((topic, name), {}).items():
        if label and label.startswith(prefix):
            return verdict
    if (topic, name) in SP500 and topic not in USD_EST and label and not label.startswith(("NYSE", "United States")):
        return "cross_currency"
    return None


def colour_failures(runs, st):
    """Check 2."""
    out = []
    for topic, name, kind, fig in comparisons(runs, (CAGR, EXCESS)):
        s, checked = style(st, topic, name), 0
        for bar in strategy_bars(topic, name, fig):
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


def row_failures(runs, st, rows):
    """Each (topic, chart, prefix, verdict) in `rows` whose chart was drawn: one bar on that row, in the
    verdict's style."""
    out = []
    for topic, name, prefix, verdict in rows:
        fig = figure(runs, topic, name)
        if fig is None:
            continue
        s = style(st, topic, name)
        hits = [b for b in strategy_bars(topic, name, fig) if (row_label(topic, fig, b) or "").startswith(prefix)]
        if len(hits) != 1:
            out.append(f"{topic}/{name}: {len(hits)} bars on a row named {prefix!r}, not one")
        elif verdict not in s or (hits[0]["colour"], hits[0]["hatch"]) != s[verdict][:2]:
            out.append(f"{topic}/{name}: {prefix!r} draws {hits[0]['colour']} hatch {hits[0]['hatch']!r}, "
                       f"not the {verdict} style")
    return out


def nudged_failures(runs, st):
    """Check 2 on nudged results: the hook changed a leg of every topic it ran; every ranked verdict bar of a
    chart in COMPARISONS, drawdowns and USD_EST aside, is the tie colour; NUDGED_ROWS hold."""
    out = [f"{t} nudged: no leg changed" for t, r in runs.items() if not r.get("changed")]
    for topic, name, _, fig in comparisons(runs, (CAGR, EXCESS, PLAIN)):
        if topic in USD_EST:
            continue
        tie = style(st, topic, name)["tie"][0]
        ranked = [b for b in strategy_bars(topic, name, fig) if not unranked(topic, name, row_label(topic, fig, b))]
        if not ranked:
            out.append(f"{topic}/{name} nudged: no ranked bar")
        for bar in ranked:
            if bar["colour"] != tie:
                out.append(f"{topic}/{name} nudged: row {row_label(topic, fig, bar)!r} is {bar['colour']}, "
                           "not the tie colour")
    return out + [f"nudged {f}" for f in row_failures(runs, st, NUDGED_ROWS)]


def pin_failures(runs, st, registry=None):
    """Check 3."""
    out = []
    for topic, name, kind, fig in comparisons(runs, registry=registry):
        s, bars = style(st, topic, name), strategy_bars(topic, name, fig)
        for bar in bars:
            label = row_label(topic, fig, bar)
            want = unranked(topic, name, label)
            got = (bar["colour"], bar["hatch"])
            if want and (want not in s or got != s[want][:2]):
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
    return out + row_failures(runs, st, ROWS)


def style_failures(runs, st, registry=None):
    """Check 4."""
    out = []
    for topic, name, kind, fig in comparisons(runs, registry=registry):
        s = style(st, topic, name)
        by_label = {label: (c, h) for c, h, label in s.values()}
        order = [label for _, _, label in s.values()]
        mine, rest = series(topic, name, fig)
        drawn = {(b["colour"], b["hatch"]) for b in mine if not (kind == DRAWDOWN and not b["hatch"])}
        for c, h in sorted(drawn - set(by_label.values()), key=str):
            out.append(f"{topic}/{name}: a bar in {c} hatch {h!r} is no style of its chart's map")
        patches = [e for e in fig["axes"][0]["legend"] if e[1] is not None]
        ours = [e for e in patches if e[0] in by_label]
        extra = [tuple(e[:2]) for e in patches if e not in ours]
        if kind == DRAWDOWN:   # names its neutral ranked bars in their colour
            want = [(label, c) for label, c in extra if c in {b["colour"] for b in mine if not b["hatch"]}]
            if len(extra) != 1 or len(want) != 1:
                out.append(f"{topic}/{name}: legend patches {extra} besides the style map's, not one for its "
                           "neutral bars")
        elif extra != OTHER_PATCHES.get((topic, name), []):
            out.append(f"{topic}/{name}: legend patches {extra} besides the style map's, not "
                       f"{OTHER_PATCHES.get((topic, name), [])}")
        elif {b["colour"] for b in rest} != {c for _, c in extra}:
            out.append(f"{topic}/{name}: its other series take {sorted({b['colour'] for b in rest})}, not their "
                       f"legend patches' {sorted({c for _, c in extra})}")
        labels = [e[0] for e in ours]
        if labels != sorted(labels, key=order.index):
            out.append(f"{topic}/{name}: legend labels {labels} out of the style map's order")
        for label, c, h in ours:
            if (c, h) != by_label[label]:
                out.append(f"{topic}/{name}: legend {label!r} drawn in {c} hatch {h!r}")
        shown = {by_label[e[0]] for e in ours}
        if shown - drawn or drawn - shown:
            out.append(f"{topic}/{name}: legend styles {sorted(shown, key=str)} differ from the bars' "
                       f"{sorted(drawn, key=str)}")
        if (topic, name) in ONE_TEXT_COLOUR and len({t[3] for t in fig["axes"][0]["texts"]}) > 1:
            out.append(f"{topic}/{name}: its texts take {sorted({t[3] for t in fig['axes'][0]['texts']})}, "
                       "not one colour")
    return out


def cleared(fig):
    """The markets the USD_EST chart's "In USD, ... clear(s) it." sentence names, or None without one."""
    m = CLEARS.search(" ".join(fig["footers"]).replace("\n", " "))
    if not m:
        return None
    return [] if m.group(1) == "none" else re.split(r", | and ", m.group(1))


def sp500_failures(runs, st, cu):
    """Check 5."""
    out = []
    note = getattr(cu, "SP500_NOTE", None)
    for topic, name in sorted(SP500):
        fig = figure(runs, topic, name)
        if fig is None:
            continue
        footer = " ".join(fig["footers"]).replace("\n", " ")
        if topic in USD_EST:
            if "rough USD CAGR" not in footer:
                out.append(f"{topic}/{name}: its footer lost its rough USD wording")
            names = cleared(fig)
            s = style(st, topic, name)
            ahead = sorted(re.sub(r" \(.*", "", row_label(topic, fig, b) or "") for b in strategy_bars(topic, name, fig)
                           if (b["colour"], b["hatch"]) == s["ahead"][:2])
            if names is None or sorted(names) != ahead:
                out.append(f"{topic}/{name}: its USD sentence names {names}, not the rows drawn ahead {ahead}")
        elif not note or note.replace("\n", " ") not in footer:
            out.append(f"{topic}/{name}: no footer carries SP500_NOTE")
        if topic in SPY_SERIES:
            n = len(fig["axes"][0]["bars"]) // SERIES[topic, name][0]
            drawn = {round(b["h"], 2) for b in fig["axes"][0]["bars"][SPY_SERIES[topic] * n:][:n]}
            spy = comparison_file(topic)[US]["spy"]["cagr"]
            if drawn != {spy}:
                out.append(f"{topic}/{name}: its SPY bars draw {sorted(drawn)}, not the US leg's {spy}")
    return out


def window_failures(runs, st):
    """Check 7, on rising-yield run with window: its window chart's pins and styles, under WINDOW_CHARTS."""
    runs = {f"{t}@window": r for t, r in runs.items()}
    out = [f"{t}: no leg stamped" for t, r in runs.items() if not r.get("changed")]
    out += [f"{t}: drew no {n}" for t, charts in WINDOW_CHARTS.items() for n in charts if not figure(runs, t, n)]
    return out + pin_failures(runs, st, WINDOW_CHARTS) + style_failures(runs, st, WINDOW_CHARTS)


def roe_failures(runs, st):
    """Check 8."""
    topic, name, legend, note = ROE
    fig = figure(runs, topic, name)
    if fig is None:
        return []
    out = []
    ax = fig["axes"][0]
    got = [tuple(e[:2]) for e in ax["legend"] if e[1] is not None]
    if got != legend:
        out.append(f"{topic}/{name}: legend {got}, not {legend}")
    n = len(ax["yticks"])
    if not n or len(ax["bars"]) != n * len(legend):
        out.append(f"{topic}/{name}: expected {len(legend)} bars per market")
    for i, (label, colour) in enumerate(legend):
        for bar in ax["bars"][i * n:(i + 1) * n]:
            market = row_label(topic, fig, bar)
            verdict = unranked(topic, name, market) if i < len(legend) - 1 else None
            want = style(st, topic, name)[verdict][:2] if verdict else (colour, None)
            got = (bar["colour"], bar["hatch"])
            if got != want:
                out.append(f"{topic}/{name}: {market!r} {label!r} draws {got}, expected {want}")
    if not any(note in f.replace("\n", " ") for f in fig["footers"]):
        out.append(f"{topic}/{name}: no footer says {note!r}")
    return out


def run_failures(runs, topics):
    """Check 9."""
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


def palette_failures(cu):
    """Both style helpers draw a palette passed as style=."""
    import matplotlib
    matplotlib.use("Agg")
    from matplotlib.colors import to_hex
    from matplotlib.patches import Rectangle
    test = {"ahead": ("#010101", None, "A"), "tie": ("#020202", None, "T"), "behind": ("#030303", "xx", "B")}
    out = []
    try:
        handles = cu.own_index_handles(["behind", "ahead"], style=test)
        got = [(h.get_label(), to_hex(h.get_facecolor()), h.get_hatch()) for h in handles]
        if got != [("A", "#010101", None), ("B", "#030303", "xx")]:
            out.append(f"own_index_handles(style=) draws {got}")
        bars = [Rectangle((0, 0), 1, 1), Rectangle((0, 1), 1, 1)]
        cu.style_own_index_bars(bars, ["tie", "behind"], style=test)
        got = [(to_hex(b.get_facecolor()), b.get_hatch()) for b in bars]
        if got != [("#020202", None), ("#030303", "xx")]:
            out.append(f"style_own_index_bars(style=) draws {got}")
    except TypeError as e:
        out.append(f"a style helper takes no style=: {e}")
    return out


def sp500_helper_failures(cu):
    """The S&P 500 comes from the US leg; a leg on it, by name, else series, else equal CAGR, keeps its recorded excess;
    a leg on a local index is measured against it; a truncated leg, or one on another S&P 500 CAGR, is left
    out and named; a thin USD bar is thin and named."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.colors import to_hex
    from metrics import period_accounting

    def leg(cagr, bench, series=None, invested=20, **kw):
        books = [{"portfolio_return": 0.05, "spy_return": 0.03, "stocks_held": 5,
                  "rebalance_date": "2005-07-01", "exit_date": "2025-07-01"}] * 20
        return {"portfolio": {"cagr": cagr}, "spy": {"cagr": bench}, "excess_cagr": round(cagr - bench, 2),
                "annual_returns": [{"year": y, "spy": v} for y, v in (series or {}).items()],
                **period_accounting(books, books, 20 - invested, warn=False), **kw}

    us = {y: 10.0 + y % 3 for y in range(2005, 2025)}
    data = {"XETRA": leg(4.1, 3.0, {y: 3.0 for y in us}),                                   # local index series
            "NYSE_NASDAQ_AMEX": leg(12.0, 10.59, us),
            "SIX": leg(10.79, 10.59, excess_cagr=0.19, benchmark_symbol="SPY"),             # SPY by name only
            "TSX": leg(10.19, 10.0, us, excess_cagr=0.19),                                   # SPY series, other CAGR
            "SES": leg(8.0, 9.0, excess_cagr=-1.0, benchmark_symbol="SPY"),                   # SPY name, other CAGR
            "STO": leg(6.0, 10.59, {y: 3.0 for y in us}, excess_cagr=-4.0),                 # local series, equal CAGR
            "LSE": leg(10.79, 10.59, excess_cagr=0.19),                                      # nothing but equal CAGR
            "MIL": leg(6.0, 10.59, excess_cagr=-4.0, benchmark_symbol="FTSEMIB.MI"),        # local name, equal CAGR
            "HKSE": leg(6.0, 4.0),                                                            # nothing recorded
            "OSL": leg(0.0, 11.2, window_truncated=True, measured_start="2013-07-01", measured_end="2025-07-01"),
            "JNB": leg(15.0, 10.59, us, invested=9)}
    out = []
    spy = cu.sp500_cagr(data)
    if spy != 10.59:
        out.append(f"sp500_cagr reads {spy}, not the US leg's 10.59")
    for key, want in (("XETRA", -6.49), ("SIX", 0.19), ("STO", -4.59), ("LSE", 0.19), ("MIL", -4.59),
                      ("HKSE", -4.59)):
        got = cu.sp500_excess(data, key, 10.59)
        if got != want:
            out.append(f"sp500_excess({key}) is {got}, not {want}")
    ranked = cu.sp500_keys(data)
    if sorted(ranked) != sorted(set(data) - {"OSL", "TSX", "SES"}):
        out.append(f"sp500_keys ranks {ranked}, not every full-window leg on the US leg's S&P 500 CAGR")
    try:
        no_us = cu.sp500_keys({k: v for k, v in data.items() if k != US})
    except ValueError as e:
        no_us = e
    if no_us != []:
        out.append(f"sp500_keys without a US leg is {no_us!r}, not an empty ranking")
    one = {k: v for k, v in data.items() if k != "SES"}
    for legs_in, want in ((data, "Not shown: Canada and Singapore, whose recorded S&P 500 CAGRs differ from the "
                                 "10.59% shown, so they aren't ranked with these markets."),
                          (one, "Not shown: Canada, whose recorded S&P 500 CAGR differs from the 10.59% shown, so it "
                                "isn't ranked with these markets.")):
        shown = cu.sp500_keys(legs_in)
        fig, ax = plt.subplots()
        cu.style_sp500_comparison(ax, ax.barh(range(len(shown)), [1.0] * len(shown)), legs_in, shown)
        lines = [line for t in fig.texts for line in t.get_text().split("\n")]
        plt.close(fig)
        if want not in lines:
            out.append(f"style_sp500_comparison's footer has no line {want!r}: {lines!r}")
        if not any(line.startswith("Not shown: Norway (measured 2013-2025 only)") for line in lines):
            out.append(f"style_sp500_comparison's footer doesn't name Norway's window: {lines!r}")
    keys = ["TSX", "JNB"]
    fig, ax = plt.subplots()
    footer = cu.estimated_usd_bars(ax, keys, ["Canada", "South Africa"], [11.0, 15.0], [11.0, 15.0], 10.59, data)
    got = [(to_hex(b.get_facecolor()), b.get_hatch()) for b in ax.patches[:2]]
    want = [(to_hex(cu.SP500_STYLE[v][0]), cu.SP500_STYLE[v][1]) for v in ("ahead", "thin")]
    if got != want:
        out.append(f"estimated_usd_bars draws {got} for {keys}, not {want}")
    if "South Africa (9 of 20)" not in footer or "South Africa" in footer.split("\n")[1]:
        out.append(f"estimated_usd_bars' footer doesn't name South Africa thin and only thin: {footer!r}")
    plt.close(fig)
    return out


def portfolio_failures(cu):
    """portfolio_verdict(): the recorded excess before the CAGR difference, and thin on that portfolio's own cash."""
    if not hasattr(cu, "portfolio_verdict"):
        return ["chart_utils has no portfolio_verdict"]

    def verdict(cagr, recorded=None, cash=None, key="XETRA", bench="DAX"):
        entry = {"portfolios": {"high": {"cagr": cagr}, "sp500": {"cagr": 5.0}}, "benchmark_name": bench,
                 "annual_returns": [{"year": y, "spy": 1.0} for y in range(2000, 2025)]}
        if recorded is not None:
            entry["high_excess"] = recorded
        if cash is not None:
            entry["cash_periods"] = cash
        return cu.portfolio_verdict({key: entry}, key, "high", "high_excess")

    out = []
    for args, want in (((9.0, 0.1), "tie"), ((9.0, 0.0), "tie"), ((9.0, -4.0), "behind"), ((9.0,), "ahead"),
                       ((5.1,), "tie"), ((9.0, 4.0, {"high": 13}), "thin"), ((9.0, 4.0, {"high": 12}), "ahead"),
                       ((9.0, 4.0, {"low": 25}), "ahead"), ((9.0, 4.0, {"high": 0}), "ahead"),
                       ((9.0, 4.0, None, "JSE", "S&P 500"), "no_index")):
        got = verdict(*args)
        if got != want:
            out.append(f"portfolio_verdict on {args} is {got!r}, not {want!r}")
    return out


def investment_failures(cu):
    """Only India's tick changes as it crosses half the quarters. Omitted Norway isn't in this comparison."""
    from chart_record import recorded

    data = comparison_file("oversold-quality")
    keys, out = ["XETRA", "NSE"], []
    for invested, ranked in ((51, 1), (52, 2)):
        data["NSE"]["invested_periods"] = invested
        with recorded(snapshot) as figs:
            cu.save_market_cagrs(data, keys, "selection.png", "Selected markets")
        fig = figs["selection.png"]
        expected = [(data[k]["spy"]["cagr"], i) for i, k in enumerate(keys[:ranked])]
        if fig["axes"][0]["ticks"] != expected:
            out.append(f"expected only the eligible ticks with India invested {invested} of 103 times")
        if "Norway" in " ".join(fig["footers"]):
            out.append("a caller-excluded market appears in the short-window note")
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
    out += portfolio_failures(cu) + investment_failures(cu)
    sp = getattr(cu, "sp500_verdict", None)
    if sp is None:
        out.append("chart_utils has no sp500_verdict")
    else:
        for args, want in (((0.19,), "tie"), ((-0.19,), "tie"), ((0.2,), "ahead"), ((-0.2,), "behind"),
                           ((0.196,), "ahead"), ((0.05, (9, 20)), "thin"), ((0.05, (10, 20)), "tie"),
                           ((-3.0, None), "behind")):
            if sp(*args) != want:
                out.append(f"sp500_verdict{args} is {sp(*args)!r}, not {want!r}")
    own, sps = cu.OWN_INDEX_STYLE, getattr(cu, "SP500_STYLE", None)
    if sps is None:
        out.append("chart_utils has no SP500_STYLE")
    else:
        if list(sps) != ["ahead", "tie", "behind", "cross_currency", "thin"]:
            out.append(f"SP500_STYLE holds {list(sps)}, not ahead, tie, behind, cross_currency, thin")
        for v, (c, h, label) in sps.items():
            if (c, h) != own.get("no_index" if v == "cross_currency" else v, (None, None))[:2]:
                out.append(f"SP500_STYLE[{v!r}] is {c} hatch {h!r}, not OWN_INDEX_STYLE's")
            if v != "thin" and "S&P 500" not in label:
                out.append(f"SP500_STYLE[{v!r}] label {label!r} names no S&P 500")
        if sps["thin"] != own["thin"]:
            out.append("SP500_STYLE's thin entry is not OWN_INDEX_STYLE's")
    if "cross-currency" not in (getattr(cu, "SP500_NOTE", None) or ""):
        out.append("chart_utils.SP500_NOTE is missing or says nothing of the cross-currency gap")
    out += palette_failures(cu) + sp500_helper_failures(cu)
    for topic in sorted(os.listdir(ROOT)):
        path = os.path.join(ROOT, topic, "generate_charts.py")
        if os.path.isfile(path) and OWN_BAND.search(open(path).read()):
            out.append(f"{topic}/generate_charts.py keeps a tie band of its own")
    return out


def short_failures(runs, fail_us):
    """Check 11 (truncate) and 11f (fail-us): dcf-threshold with only its US leg full-window, or with it failed too,
    draws no S&P 500 ranking but still draws each complete leg's strategy then benchmark drawdowns, in order."""
    data = comparison_file("dcf-threshold")
    keys = [k for k in use_chart_utils(CHART_UTILS).cagr_keys(data) if not (fail_us and data[k].get("universe") == US)]
    want = [round(data[k]["portfolio"]["max_drawdown"], 2) for k in keys]
    want += [round(data[k]["spy"]["max_drawdown"], 2) if data[k].get("universe") == US else bench_dd(data[k])
             for k in keys]
    case = "its US leg failed and the rest truncated" if fail_us else "only its US leg full-window"
    out = []
    if figure(runs, "dcf-threshold", C1) is not None:
        out.append(f"dcf-threshold draws its S&P 500 ranking with {case}")
    fig = figure(runs, "dcf-threshold", "2_comparison_drawdown.png")
    got = [round(b["h"], 2) for b in fig["axes"][0]["bars"]] if fig else []
    if got != want:
        out.append(f"dcf-threshold's drawdown chart draws {got}, not each complete leg's strategy then benchmark "
                   f"drawdowns {want}, with {case}")
    return out


def market_failures(runs):
    """Check 12, on the committed results or the stale ones: one row for each complete entry of the comparison file,
    in descending CAGR, its own label over its own figure."""
    data, out = comparison_file("dcf-threshold"), []
    keys = sorted((k for k, v in data.items() if "error" not in v), key=lambda k: data[k]["portfolio"]["cagr"],
                  reverse=True)
    for name, metric in ((C1, "cagr"), ("2_comparison_drawdown.png", "max_drawdown")):
        fig = figure(runs, "dcf-threshold", name)
        if fig is None:
            out.append(f"dcf-threshold drew no {name}")
            continue
        labels = [label for _, label in fig["axes"][0]["xticks"]]
        want = [(DCF_MARKETS[k], round(data[k]["portfolio"][metric], 2)) for k in keys]
        got = [(label, round(b["h"], 2)) for label, b in zip(labels, fig["axes"][0]["bars"])]
        if got != want:
            out.append(f"dcf-threshold/{name}: draws {got}, not the comparison file's {want}")
    return out


def cagr_file_legs(topic):
    """Two comparisons use per-market files in place of an earlier comparison run."""
    import json
    from pathlib import Path

    folder = Path(ROOT, topic, "results")
    if topic == "small-value":
        return {p.stem.removeprefix("returns_"): json.loads(p.read_bytes()) for p in folder.glob("returns_*.json")}
    if topic == "magic-formula":
        markets = "us nse lse sto hkse six tai xetra jpx ksc set tsx shh jnb jkt sau".split()
        return {("US_MAJOR" if k == "us" else k.upper()): json.loads((folder / f"factor-01_{k}.json").read_bytes())
                for k in markets}
    return comparison_file(topic)


def tick_failures(runs, st, cu):
    """Check 13 against the comparison file, independently of the generator's filtering."""
    out = []
    for topic, (name, omitted) in MARKET_CAGRS.items():
        fig = figure(runs, topic, name)
        if not fig:
            continue
        data, ax = cagr_file_legs(topic), fig["axes"][0]
        keys = sorted((k for k in data if k not in omitted), key=lambda k: data[k]["portfolio"]["cagr"], reverse=True)
        label = str if topic in ("52-week-low", "earnings-consistency") else cu.market_name
        labels = [label(k).replace("_", "+") for k in keys]
        if [label for _, label in ax["yticks"]] != labels:
            out.append(f"{topic}: expected one row per selected market in descending CAGR")
        if [b["w"] for b in ax["bars"]] != [data[k]["portfolio"]["cagr"] for k in keys]:
            out.append(f"{topic}: bar lengths differ from the recorded CAGRs")
        ticks = [(data[k]["spy"]["cagr"], i) for i, k in enumerate(keys) if not unranked(topic, name, labels[i])]
        if [tuple(tick) for tick in ax["ticks"]] != ticks or ax["vlines"] != [0]:
            out.append(f"{topic}: expected only each ranked market's index tick and the zero line")
        footer = " ".join(" ".join(fig["footers"]).split())
        for verdict, markets in DIVIDEND_CALLS.get(topic, {}).items():
            wording = {"dividend": "by less than the dividends", "div_tie": "a tie after dividends",
                       "not_called": "not called either way"}[verdict]
            out += row_failures(runs, st, [(topic, name, label(k).replace("_", "+"), verdict) for k in markets])
            if not any(wording in line and all(cu.market_name(k, short=True) in line for k in markets)
                       for line in re.split(r"(?<=\.)\s+", footer)):
                out.append(f"{topic}: missing {verdict} footer for {sorted(markets)}")
        for key in omitted:
            if cu.market_name(key, short=True) not in footer:
                out.append(f"{topic}: no footer for omitted {key}")
        for key in keys:
            leg = data[key]
            invested, total = leg["invested_periods"], leg.get("total_rebalances") or leg["n_periods"]
            if 2 * invested < total and f"{cu.market_name(key, short=True)} ({invested} of {total})" not in footer:
                out.append(f"{topic}: no investment count for thin {key}")
    return out


def fallback_failures():
    """Check 12: with no exchange_comparison.json, load_results() reads each returns file."""
    import json
    import runpy
    import tempfile
    load = runpy.run_path(os.path.join(ROOT, "dcf-threshold", "generate_charts.py"))["load_results"]
    with tempfile.TemporaryDirectory() as tmp:
        for key in ("TSX", "LSE"):
            with open(os.path.join(tmp, f"returns_{key}.json"), "w") as fh:
                json.dump({"universe": key}, fh)
        got = load(tmp)
    return [] if got == {k: {"universe": k} for k in ("LSE", "TSX")} else [f"load_results without a comparison file: {got}"]


CHECKS = {   # check -> (results mode, failures(runs, st, cu)); 6 reads only the mutant's chart_utils
    1: ("", lambda r, st, cu: count_failures(r)), 2: ("", lambda r, st, cu: colour_failures(r, st)),
    "2n": ("nudge", lambda r, st, cu: nudged_failures(r, st)), 3: ("", lambda r, st, cu: pin_failures(r, st)),
    4: ("", lambda r, st, cu: style_failures(r, st)), 5: ("", sp500_failures), "5n": ("nudge", sp500_failures),
    6: (None, lambda r, st, cu: rule_failures(cu)), 7: ("window", lambda r, st, cu: window_failures(r, st)),
    11: ("truncate", lambda r, st, cu: short_failures(r, False)),
    "11f": ("fail-us", lambda r, st, cu: short_failures(r, True)),
    12: ("", lambda r, st, cu: market_failures(r)), "12s": ("stale", lambda r, st, cu: market_failures(r)),
    13: ("", tick_failures),
}


def mutant_failures(st, cu):
    """Check 10: each mutant makes each check it names fail ("2n", "5n": on nudged results), on a copy of the
    file it breaks."""
    out = []
    for checks, rel, old, new, topics in MUTANTS:
        with mutant_copy(rel, old, new) as copy:
            if not check(copy is not None, f"10 MUTANTS anchor {old!r} in {rel} not found once"):
                continue
            runs = {m: run(topics, *copy, m) for m in {CHECKS[n][0] for n in checks} - {None}}
            swapped = copy[0] != CHART_UTILS
            mutant_cu = use_chart_utils(copy[0]) if swapped else cu
            failed = {n: CHECKS[n][1](runs.get(CHECKS[n][0]), st, mutant_cu) for n in checks}
            if swapped:
                use_chart_utils(CHART_UTILS)
        for n in checks:
            if not failed[n]:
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
    st = {"own": cu.OWN_INDEX_STYLE, "sp500": getattr(cu, "SP500_STYLE", cu.OWN_INDEX_STYLE)}   # the repo's
    nudged_topics = [t for t in topics if t in COMPARISONS]
    window_topics = [t for t in topics if f"{t}@window" in WINDOW_CHARTS]
    runs, nudged = run(topics), run(nudged_topics, mode="nudge")
    windowed = run(window_topics, mode="window") if window_topics else {}
    short = "dcf-threshold" in topics
    truncated = run(["dcf-threshold"], mode="truncate") if short else {}
    failed_us = run(["dcf-threshold"], mode="fail-us") if short else {}
    staled = run(["dcf-threshold"], mode="stale") if short else {}
    for n, label, failures in ((9, "RUNS", run_failures(runs, topics)),
                               (9, "RUNS nudged", run_failures(nudged, nudged_topics)),
                               (9, "RUNS window", run_failures(windowed, window_topics)),
                               (1, "COUNT", count_failures(runs)),
                               (2, "COLOUR", colour_failures(runs, st)), (2, "NUDGED", nudged_failures(nudged, st)),
                               (3, "PINS", pin_failures(runs, st)), (4, "STYLE", style_failures(runs, st)),
                               (5, "SP500", sp500_failures(runs, st, cu)),
                               (5, "SP500 nudged", sp500_failures(nudged, st, cu)),
                               (6, "RULE", rule_failures(cu)),
                               (7, "WINDOW", window_failures(windowed, st) if window_topics else []),
                               (8, "ROE", roe_failures(runs, st)),
                               (11, "SHORT", short_failures(truncated, False) if short else []),
                               (11, "SHORT failed US", short_failures(failed_us, True) if short else []),
                               (12, "MARKETS", market_failures(runs) + fallback_failures() if short else []),
                               (12, "MARKETS stale", market_failures(staled) if short else []),
                               (13, "TICKS", tick_failures(runs, st, cu))):
        for what in failures:
            check(False, f"{n} {label} {what}")
    if not only:
        for what in mutant_failures(st, cu):
            check(False, f"10 MUTANTS {what}")
    if FAIL:
        print(f"FAIL: {len(FAIL)} checks failed")
        sys.exit(1)
    print("PASS")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--child":
        child(sys.argv[2], sys.argv[3], sys.argv[4], sys.argv[5:])
    else:
        main()
