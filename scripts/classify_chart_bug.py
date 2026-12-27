"""Classify chart benchmark bugs in backtest topics with local benchmarks.

A topic qualifies if a successful result names a non-SPY benchmark or a
non-US series differs from the US series in a shared year. The latter
requires equal numbers of annual return rows.

WRONG_SERIES flags a regional chart that draws a hardcoded US series.
MISLABEL flags a local benchmark labelled as the S&P 500. Reviewed event
studies with no regional benchmark line get NO_BENCH_LINE. A US-only
chart can correctly label its benchmark as the S&P 500.
"""
import ast
import glob
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from chart_utils import (  # noqa: E402
    _US_RESULT_KEYS,
    _benchmark_names,
    _benchmark_series,
    _recorded_benchmark_is_spy,
)

US_KEYS = {*_US_RESULT_KEYS, "NASDAQ"}
AWARE = re.compile(
    r"benchmark_name|benchmark_label|benchmark_legend|BENCHMARK_LABELS|bench_label"
    r"|BENCH_NAMES|bench_name|BENCHMARK_NAMES|local_bench|benchmark_from")
HARDCODED_LABEL = re.compile(r'["\']S&P 500|["\']SPY["\']|label\s*=\s*["\']SPY')


# These charts use local benchmarks for single markets and SPY for comparisons.
REVIEW_ALLOWLIST = {"fcf-compounders", "high-yield-quality"}

# These exceptions depend on which charts each generator actually draws.
CAR_BARS = "event study: abnormal returns (CAR), no benchmark line on a regional chart"
NO_BENCH_LINE = {
    "beat-streaks": CAR_BARS + "; its comparison chart's TAI_TWO and SET legs ran against SPY (RESULTS_PROVENANCE.md)",
    "earnings-surprise": CAR_BARS,
    "post-earnings-dip": CAR_BARS,
    "pre-earnings": CAR_BARS,
    "upgrade-cluster": CAR_BARS,
}
US_ONLY = {
    "pairs-zscore": "Only the US has per-market charts, so the S&P 500 label is correct.",
}


def bench_series(entry):
    return {year: round(v, 2) for year, v in _benchmark_series(entry).items()}


def market_entries(d):
    return {k: v for k, v in d.items() if isinstance(v, dict) and "error" not in v}


def us_entry(entries):
    return next((v for k, v in entries.items() if k in US_KEYS and bench_series(v)), None)


def series_differ(a, b):
    shared = a.keys() & b.keys()
    return any(a[year] != b[year] for year in shared) if shared else None


def comparison_is_stale(topic):
    """Return (stale, n_local, n_identical) based on the plotted returns.

    A local name can accompany US returns. Flag the file if at least one
    non-US series matches the US and matches equal or outnumber differences.
    """
    f = f"{ROOT}/{topic}/results/exchange_comparison.json"
    if not os.path.exists(f):
        return False, 0, 0
    try:
        d = json.load(open(f))
    except Exception:
        return False, 0, 0
    if not isinstance(d, dict) or "universe" in d:
        return False, 0, 0
    entries = market_entries(d)
    us = us_entry(entries)
    if us is None:
        return False, 0, 0
    us_series = bench_series(us)
    local = ident = 0
    for k, v in entries.items():
        if k in US_KEYS:
            continue
        differs = series_differ(bench_series(v), us_series)
        if differs:
            local += 1
        elif differs is False:
            ident += 1
    return ident >= max(local, 1), local, ident


def topic_is_affected(topic):
    """Return evidence of local benchmarks and up to four recorded names."""
    names, differs = set(), set()
    for rf in glob.glob(f"{ROOT}/{topic}/results/*.json"):
        try:
            d = json.load(open(rf))
        except Exception:
            continue
        if not isinstance(d, dict):
            continue
        entries = market_entries({topic: d} if "universe" in d else d)
        for v in entries.values():
            recorded = _benchmark_names(v)
            if not recorded:
                continue
            name = recorded[0]
            if not _recorded_benchmark_is_spy({"benchmark_name": name}):
                names.add(name)
        us = us_entry(entries)
        if us is None:
            continue
        us_series = bench_series(us)
        for k, v in entries.items():
            if k in US_KEYS:
                continue
            if (series_differ(bench_series(v), us_series)
                    and len(v["annual_returns"]) == len(us["annual_returns"])):
                differs.add(k)
    return names or differs, sorted(names)[:4]


def chart_functions(tree, src):
    """Yield (name, source) for functions that draw a per-exchange chart."""
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name.startswith("chart_"):
            if "comparison" in node.name:      # comparison charts legitimately show SPY
                continue
            yield node.name, ast.get_source_segment(src, node) or ""


def classify(topic):
    # Stale results need a rerun before the labels can be judged.
    stale, n_local, n_ident = comparison_is_stale(topic)
    if stale:
        return "STALE_RESULTS", [f"{n_ident} of {n_local + n_ident} non-US series are "
                                 f"identical to the US one: rerun --global BEFORE relabelling"]
    path = f"{ROOT}/{topic}/generate_charts.py"
    src = open(path).read()
    try:
        tree = ast.parse(src)
    except SyntaxError:
        return "PARSE_ERROR", []
    # A chart with both lookups may use SPY only for comparisons.
    # A bare data[ex_key] can also fetch the portfolio line.
    VAR = r"(exchanges\s*\[\s*0\s*\]|ex_key|exchange_key|ref_key|bench_key)"
    PER_EX = re.compile(
        r"data\s*\[\s*" + VAR + r"\s*\]\s*\[\s*[\"']spy[\"']\s*\]"
        r"|get_benchmark_cumulative\s*\(\s*\w"
        r"|get_spy_cumulative\s*\(\s*" + VAR
    )
    reasons, mixed = [], []
    for name, fsrc in chart_functions(tree, src):
        hits = []
        for uk in US_KEYS:
            if re.search(r'data\s*\[\s*["\']' + re.escape(uk) + r'["\']\s*\]', fsrc):
                hits.append(f"{name}: data['{uk}'] hardcoded")
        if re.search(r"get_spy_cumulative\(\s*\)", fsrc):
            hits.append(f"{name}: get_spy_cumulative() uses US default")
        if not hits:
            continue
        (mixed if PER_EX.search(fsrc) else reasons).extend(hits)
    if reasons:
        return "WRONG_SERIES", reasons
    if mixed:
        if topic in REVIEW_ALLOWLIST:
            return "OK", []
        return "REVIEW_BRANCHED", mixed
    if HARDCODED_LABEL.search(src) and not AWARE.search(src):
        if topic in US_ONLY:
            return "OK", [US_ONLY[topic]]
        return "MISLABEL", []
    if AWARE.search(src):
        return "OK", []
    if topic in NO_BENCH_LINE:
        return "NO_BENCH_LINE", [NO_BENCH_LINE[topic]]
    return "NO_BENCH_LABEL", []


def main():
    out = {"WRONG_SERIES": [], "STALE_RESULTS": [], "REVIEW_BRANCHED": [], "MISLABEL": [],
           "OK": [], "NO_BENCH_LABEL": [], "NO_BENCH_LINE": [], "PARSE_ERROR": []}
    for cg in sorted(glob.glob(f"{ROOT}/*/generate_charts.py")):
        topic = os.path.basename(os.path.dirname(cg))
        affected, names = topic_is_affected(topic)
        if not affected:
            continue
        verdict, reasons = classify(topic)
        out[verdict].append((topic, names, reasons))

    print(f"{'VERDICT':<16}{'TOPIC':<30}{'BENCHMARKS':<40}REASON")
    print("-" * 120)
    for verdict in ["WRONG_SERIES", "STALE_RESULTS", "REVIEW_BRANCHED", "MISLABEL",
                    "PARSE_ERROR", "NO_BENCH_LABEL", "NO_BENCH_LINE", "OK"]:
        for topic, names, reasons in out[verdict]:
            r = reasons[0] if reasons else ""
            print(f"{verdict:<16}{topic:<30}{str(names)[:38]:<40}{r}")
    print()
    for k in out:
        print(f"{k}: {len(out[k])}")
    print(f"\nTOTAL AFFECTED: {sum(len(v) for v in out.values())}")
    print("\nFIX FIRST (wrong data, not just a label):")
    for topic, _, reasons in out["WRONG_SERIES"]:
        print(f"  {topic}")
        for r in reasons[:3]:
            print(f"      {r}")
    if out["STALE_RESULTS"]:
        print("\nDO NOT RELABEL THESE. Their charts read a pre-local-benchmark file, so")
        print("'S&P 500' is currently TRUE. Rerun --global first; a label edit here lies:")
        for topic, _, reasons in out["STALE_RESULTS"]:
            print(f"  {topic:<24}{reasons[0] if reasons else ''}")


if __name__ == "__main__":
    main()
