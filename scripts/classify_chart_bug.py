"""Classify chart benchmark bugs by severity across all backtest topics.

Two severities:
  WRONG_SERIES - a regional chart plots a benchmark series taken from a
                 hardcoded US exchange key, so the line itself is the wrong
                 data (readers of the India blog see a US index).
  MISLABEL     - the series is the charted exchange's own benchmark, but the
                 legend/title calls it "S&P 500".

NO_BENCH_LINE marks reviewed event studies with no regional benchmark line to label.

Affected = the topic's results prove at least one non-US exchange was measured
against a non-SPY benchmark: its entry records a non-SPY benchmark name, or its
stored benchmark series differs from the US one. A comparison file's entries
are held against its own US entry, and a one-market file against the topic's
one-market US files, since the two kinds can come from different runs. A failed
market's entry proves nothing. An entry is read as the charts read it, through
chart_utils.
"""
import ast
import glob
import json
import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from chart_utils import (_US_RESULT_KEYS, _benchmark_names, _benchmark_series,   # noqa: E402
                         _recorded_benchmark_is_spy)

US_KEYS = {*_US_RESULT_KEYS, "NASDAQ", "AMEX"}
NOT_LOCAL = {*US_KEYS, "Global"}   # Global: --global as one combined universe, run against SPY
# a string that ends in the file's name: a comment can name it to say the charts don't read it
READS_COMPARISON = re.compile(r"""exchange_comparison\.json["']""")
# Benchmark-awareness is spelled at least eight different ways across topics.
# Every spelling missing from this list becomes a FALSE POSITIVE: the topic is
# already correct but gets reported MISLABEL, and "fixing" it wastes a rerun.
# graham-net-net and earnings-consistency were both misreported for exactly
# this reason (BENCHMARK_LABELS / bench_label were absent).
AWARE = re.compile(
    r"benchmark_name|benchmark_label|benchmark_legend|BENCHMARK_LABELS|bench_label"
    r"|BENCH_NAMES|bench_name|BENCHMARK_NAMES|local_bench|benchmark_from")
HARDCODED_LABEL = re.compile(r'["\']S&P 500|["\']SPY["\']|label\s*=\s*["\']SPY')


# Confirmed legitimate by hand: both branch deliberately between a local
# benchmark for single-exchange charts and SPY as a cross-market reference.
# Listed here so the classifier can reach a clean zero instead of a standing
# count that everyone has to remember to ignore.
REVIEW_ALLOWLIST = {"fcf-compounders", "high-yield-quality"}

# Checked by hand: event studies that chart abnormal returns (CAR), with no benchmark line or index
# name on a regional chart, so no label is missing.
CAR_BARS = "event study: abnormal returns (CAR), no benchmark line on a regional chart"
NO_BENCH_LINE = {
    "beat-streaks": CAR_BARS + "; its comparison chart's TAI_TWO and SET legs ran against SPY (RESULTS_PROVENANCE.md)",
    "earnings-surprise": CAR_BARS,
    "post-earnings-dip": CAR_BARS,
    "pre-earnings": CAR_BARS,
    "upgrade-cluster": CAR_BARS,
}
# Checked by hand: the only per-market charts are the US's, so their "S&P 500" is right.
US_ONLY = {"pairs-zscore": "per-market charts for the US alone"}


def bench_series(entry):
    """{year: benchmark return in percent}, without the years that record none."""
    return {year: round(v, 2) for year, v in _benchmark_series(entry).items()}


def market_entries(d):
    """A results file's market entries; a failed market's holds an `error`."""
    return {k: v for k, v in d.items() if isinstance(v, dict) and "error" not in v}


def split_markets(entries):
    """(the first US entry with a benchmark series, or None; the entries of single non-US markets)."""
    us = next((v for k, v in entries.items() if k in US_KEYS and bench_series(v)), None)
    return us, {k: v for k, v in entries.items() if k not in NOT_LOCAL}


def series_differ(a, b):
    """Whether two series differ in a year both have; None when they share none."""
    shared = a.keys() & b.keys()
    return any(a[year] != b[year] for year in shared) if shared else None


def comparison_is_stale(topic):
    """Is the file generate_charts.py reads a pre-local-benchmark run?

    Returns (stale, n_local, n_identical). A topic can carry benchmark_name
    stamps that were backfilled by hand onto results whose series were never
    re-run (commit 9f4303f did exactly that to income-quality and
    sustained-roic; both were re-run on 2026-10-08 and now carry genuine
    local series). On those, "S&P 500" is the TRUTHFUL label and relabelling
    prints a local index over a genuine S&P 500 line, which is worse than
    leaving it alone. So the series decides, never the stamp.

    One identical series is normal and not evidence of staleness: JNB has no
    entry in LOCAL_INDEX_BENCHMARKS and genuinely ran against SPY. The test is
    whether US-identical series OUTNUMBER genuinely local ones.
    """
    f = f"{ROOT}/{topic}/results/exchange_comparison.json"
    if not os.path.exists(f):
        return False, 0, 0
    try:
        d = json.load(open(f))
    except Exception:
        return False, 0, 0
    if not isinstance(d, dict):
        return False, 0, 0
    us, regional = split_markets(market_entries(d))
    if us is None:
        return False, 0, 0
    us_series = bench_series(us)
    local = ident = 0
    for v in regional.values():
        differs = series_differ(bench_series(v), us_series)
        if differs:
            local += 1
        elif differs is False:
            ident += 1
    return ident >= max(local, 1), local, ident


def benchmark_groups(topic):
    """[(US series, [(market, entry)])]: one for each comparison file, and one for all the one-market files."""
    groups, single_us, single_regional = [], [], []
    for rf in sorted(glob.glob(f"{ROOT}/{topic}/results/*.json")):
        try:
            with open(rf) as f:
                d = json.load(f)
        except Exception:
            continue
        if not isinstance(d, dict):
            continue
        us, regional = split_markets(market_entries({str(d["universe"]): d} if "universe" in d else d))
        references = [bench_series(us)] if us else []
        if "universe" in d:
            single_us.extend(references)
            single_regional.extend(regional.items())
        else:
            groups.append((references, regional.items()))
    return [*groups, (single_us, single_regional)]


def topic_is_affected(topic):
    """(true if some non-US exchange was measured against a non-SPY benchmark, up to four recorded names)."""
    names, differs = set(), set()
    for references, regional in benchmark_groups(topic):
        for k, v in regional:
            name = next(iter(_benchmark_names(v)), None)
            if name and not _recorded_benchmark_is_spy({"benchmark_name": name}):
                names.add(name)
            # every one: a topic can keep US files of two runs, and matching either is the S&P 500
            if references and all(series_differ(bench_series(v), us) for us in references):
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
    path = f"{ROOT}/{topic}/generate_charts.py"
    src = open(path).read()
    # Data first. Where the charts read a stale comparison file, the labels are currently
    # honest and the fix is a rerun, not an edit, whatever the code shape says.
    if READS_COMPARISON.search(src):
        stale, n_local, n_ident = comparison_is_stale(topic)
        if stale:
            return "STALE_RESULTS", [f"{n_ident} of {n_local + n_ident} non-US series are "
                                     f"identical to the US one: rerun the comparison file BEFORE relabelling"]
    try:
        tree = ast.parse(src)
    except SyntaxError:
        return "PARSE_ERROR", []
    # A per-charted-exchange benchmark lookup, e.g. data[exchanges[0]]["spy"]
    # or get_benchmark_cumulative(exchange_key). If a function has one of these
    # AND a hardcoded US ref, it is probably branching single vs multi exchange
    # deliberately (legitimate), so it needs eyeballing rather than condemning.
    # Must be a per-exchange BENCHMARK lookup. A bare data[ex_key] does not
    # count: that is how every script fetches the PORTFOLIO line.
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
        print("\nDO NOT RELABEL THESE. Their charts drawn from exchange_comparison.json read a pre-local-benchmark")
        print("run, so 'S&P 500' is currently TRUE there. Rerun that file first; a label edit there lies:")
        for topic, _, reasons in out["STALE_RESULTS"]:
            print(f"  {topic:<24}{reasons[0] if reasons else ''}")


if __name__ == "__main__":
    main()
