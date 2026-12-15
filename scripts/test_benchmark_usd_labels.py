#!/usr/bin/env python3
"""A growth chart labels an S&P 500 stand-in line in USD (chart_utils.benchmark_money and benchmark_legend).

A leg whose benchmark is the S&P 500 in USD (chart_utils.is_usd_benchmark_proxy) shows that line's end value as
"US$66K" and its legend as "S&P 500, USD", never in the market's own currency. Each generator runs from a copy
in a temp dir on its committed results, with savefig recorded (scripts/chart_record.py), so nothing is written
under a topic's folder:

  1 STAND-IN  every leg the results load gets a recorded SPY benchmark, so is_usd_benchmark_proxy answers True
              for every non-USD leg and every caller. On each local-currency growth chart (an end label or a
              "Portfolio Value" or "Growth of" axis in a local currency, or an end label in US$), exactly
              one line's label reads "S&P 500, USD". Where lines carry end labels, only that line's reads
              "US$". An end label is a money figure in thousands or millions ("Rs149K"). EXEMPT names
              dcf-threshold, which labels the S&P 500 in US$ by its own code.
  2 RUNS      every selected generator runs to the end on check 1's results or stops after its growth charts
              with the error and figure count pinned in STOPS
  3 LOCAL     on the plain results, charts whose benchmark is their own local index keep local end labels and
              no "S&P 500, USD" legend (LOCAL), and charts whose unnamed benchmark series is the S&P 500's
              name it "S&P 500, USD", which only the full results can tell (SERIES)
  4 MUTANTS   each check above fails on code that breaks it

Selected: every */generate_charts.py whose source calls annotate( or contains "spy", 'spy' (with the quotes)
or sp500.
Usage:  python scripts/test_benchmark_usd_labels.py [--topic TOPIC[,TOPIC...]]
"""
import argparse
import importlib.util
import json
import os
import re
import runpy
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHART_UTILS = os.path.join(ROOT, "chart_utils.py")
LEG_KEYS = ("portfolio", "portfolios", "spy", "annual_returns")
END_LABEL = re.compile(r"^(\D*?)-?\d[\d,]*(\.\d+)?[KM]\b")
VALUE_AXIS = re.compile(
    r"^Portfolio Value \(([^)\d\s]{1,4}) ?[\d)]"   # "(ZAR)", "(Rs10,000 initial)"
    r"|^Growth of ([^\d\s]{1,4}) ?\d"                # "Growth of Rs1", "Growth of ZAR 1"
)
# Stamping leaves no ranked non-US leg for these comparison charts, after the growth and annual charts.
STOPS = {
    "magic-formula": ("IndexError", 4),
    "earnings-yield": ("IndexError", 12),
    "price-momentum": ("IndexError", 34),
}
EXEMPT = {"dcf-threshold": "labels the S&P 500 in US$ by its own code, in units, and names USD in its footer"}
LOCAL = {"qarp": {"india_cumulative_growth.png": "Rs", "germany_cumulative_growth.png": "EUR"},
         "low-pe": {"india_cumulative_growth.png": "Rs"}}
# plain results whose benchmark series is the S&P 500's with no recorded name: found only from the full results
SERIES = {"high-yield": ("1_brazil_cumulative_growth.png", "1_australia_cumulative_growth.png")}
MUTANTS = [   # (check, file, anchor, replacement, topics)
    (1, "chart_utils.py", '        prefix = "US$"\n', "        pass\n", ("low-pe", "defensive-quality")),
    (1, "cash-conversion/generate_charts.py", "if vals is spy_cum", "if vals is low_cum", ("cash-conversion",)),
    (3, "qarp/generate_charts.py", "benchmark_money(spy_final_k, src,", "benchmark_money(spy_final_k, data,", ("qarp",)),
    (3, "high-yield/generate_charts.py", "benchmark_legend(all_results, key,", "benchmark_legend({key: data}, key,",
     ("high-yield",)),
    (3, "high-yield/generate_charts.py", 'label="High Yield Quality")\n    ax.plot(years + [years[-1] + 1], spy_vals, "r--", '
     'linewidth=1.5, label=bench_label)', 'label=bench_label)\n    ax.plot(years + [years[-1] + 1], spy_vals, "r--", '
     'linewidth=1.5, label="High Yield Quality")', ("high-yield",)),
]
FAIL = []


def check(cond, what):
    if not cond:
        FAIL.append(what)
        print(f"  FAIL {what}")
    return cond


def selected(only=None):
    out = []
    for topic in sorted(os.listdir(ROOT)):
        path = os.path.join(ROOT, topic, "generate_charts.py")
        if os.path.isfile(path):
            with open(path) as fh:
                source = fh.read()
            if "annotate(" in source or any(marker in source for marker in ('"spy"', "'spy'", "sp500")):
                out.append(topic)
    return [t for t in out if t in only] if only else out


# ---------------------------------------------------------------- child: run generators, record figures

def stamp(obj):
    """A recorded SPY benchmark on the loaded file when it is one leg, or on each leg it maps."""
    if isinstance(obj, dict):
        for leg in [obj, *obj.values()]:
            if isinstance(leg, dict) and any(k in leg for k in LEG_KEYS):
                leg["benchmark_symbol"] = "SPY"
    return obj


def snapshot(fig):
    """Per axes: each labelled line's label and last point, and each annotation's text and point."""
    axes = []
    for ax in fig.axes:
        lines = [(ln.get_label(), *map(float, ln.get_xydata()[-1])) for ln in ax.lines
                 if len(ln.get_xydata()) and not ln.get_label().startswith("_")]
        notes = [(t.get_text(), *map(float, t.xy)) for t in ax.texts if hasattr(t, "xy")
                 and all(isinstance(v, (int, float)) for v in t.xy)]
        axes.append({"lines": lines, "notes": notes, "ylabel": ax.get_ylabel()})
    return axes


def topic_copy(tmp, topic, source=None):
    """tmp/<topic>/generate_charts.py, from `source` or the topic's own, beside links to the topic's other
    files, with an empty charts/."""
    src, dst = os.path.join(ROOT, topic), os.path.join(tmp, topic)
    os.makedirs(os.path.join(dst, "charts"))
    for name in os.listdir(src):
        if name not in ("generate_charts.py", "charts"):
            os.symlink(os.path.join(src, name), os.path.join(dst, name))
    with open(source or os.path.join(src, "generate_charts.py")) as fh, \
            open(os.path.join(dst, "generate_charts.py"), "w") as out:
        out.write(fh.read())
    return os.path.join(dst, "generate_charts.py")


def child(stamped, chart_utils, out, topics):
    """Run each topic ("<topic>" or "<topic>=<source path>") and write its recorded figures to `out`."""
    sys.path.insert(0, ROOT)
    sys.path.insert(0, os.path.join(ROOT, "scripts"))
    from chart_record import recorded
    spec = importlib.util.spec_from_file_location("chart_utils", chart_utils)
    sys.modules["chart_utils"] = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sys.modules["chart_utils"])
    if stamped:
        load, loads = json.load, json.loads
        json.load = lambda *a, **k: stamp(load(*a, **k))
        json.loads = lambda *a, **k: stamp(loads(*a, **k))
    import matplotlib.figure
    import matplotlib.pyplot as plt
    # a full draw per call, and no recorded label or line end depends on it
    plt.tight_layout = matplotlib.figure.Figure.tight_layout = lambda *a, **k: None
    result = {}
    with tempfile.TemporaryDirectory() as tmp:
        for arg in topics:
            topic, _, source = arg.partition("=")
            path, argv, cwd = topic_copy(tmp, topic, source), sys.argv, os.getcwd()
            sys.argv = [path]
            os.chdir(os.path.dirname(path))
            error = None
            try:
                with recorded(snapshot) as figs:
                    runpy.run_path(path, run_name="__main__")
            except BaseException as e:   # a script's own sys.exit counts as a failed run
                error = f"{type(e).__name__}: {e}"
            finally:
                sys.argv = argv
                os.chdir(cwd)
            result[topic] = {"figures": figs, "error": error}
    with open(out, "w") as fh:
        json.dump(result, fh)


# ---------------------------------------------------------------- parent: checks

def run(topics, stamped, chart_utils=CHART_UTILS, sources=None):
    """Recorded figures per topic; `sources` maps a topic to a generate_charts.py to run in place of its own."""
    args = [f"{t}={sources[t]}" if t in (sources or {}) else t for t in topics]
    with tempfile.TemporaryDirectory() as tmp:
        out = os.path.join(tmp, "figures.json")
        r = subprocess.run([sys.executable, os.path.abspath(__file__), "--child", "1" if stamped else "0",
                            chart_utils, out, *args], capture_output=True, text=True)
        if r.returncode or not os.path.exists(out):
            raise SystemExit(f"FAIL: the chart run stopped: {r.stderr.strip()[-2000:]}")
        with open(out) as fh:
            return json.load(fh)


def ends(ax):
    """(line label, end label text) for each line with an annotation at its last point."""
    out = []
    for label, x, y in ax["lines"]:
        for text, nx, ny in ax["notes"]:
            if abs(nx - x) <= 1e-9 * max(1, abs(x)) and abs(ny - y) <= 1e-9 * max(1, abs(y)):
                out.append((label, text))
    return out


def prefix(text):
    m = END_LABEL.match(text)
    return m.group(1).strip() if m else None


def is_local(text):
    p = prefix(text)
    return bool(p) and p not in ("$", "US$")


def has_local(fig):
    """Whether a figure has a local end label, a local Portfolio Value or Growth of axis, or a US$ end label."""
    texts = [text for ax in fig for _, text in ends(ax)]
    axis = [m.group(1) or m.group(2) for ax in fig for m in [VALUE_AXIS.match(ax["ylabel"])] if m]
    return (any(is_local(t) for t in texts) or any(p and p not in ("$", "US$") for p in axis)
            or any(prefix(t) == "US$" for t in texts))


def stand_in_failures(runs):
    """Check 1 on each local-currency growth chart."""
    out = []
    for topic, r in runs.items():
        for name, fig in r["figures"].items():
            if topic in EXEMPT or not has_local(fig):
                continue
            pairs = [p for ax in fig for p in ends(ax)]
            bench = [label for ax in fig for label, *_ in ax["lines"] if "S&P 500, USD" in label]
            usd = [label for label, text in pairs if prefix(text) == "US$"]
            if len(bench) != 1:
                out.append(f"{topic}/{name}: {len(bench)} lines labelled 'S&P 500, USD'")
            elif pairs and usd != list(bench):
                out.append(f"{topic}/{name}: US$ end labels on {usd}, benchmark line {sorted(bench)}")
    return out


def run_failures(runs):
    return [f"{topic}: {r['error']}" for topic, r in runs.items()
            if r["error"] and not (topic in STOPS and r["error"].startswith(STOPS[topic][0])
                                   and len(r["figures"]) == STOPS[topic][1])]


def local_failures(runs):
    """Check 3: charts on their own local index end every line, the benchmark's included, in the market's
    prefix, and no legend reads 'S&P 500, USD'."""
    out = []
    for topic in runs:
        usd_ends = set()   # the one S&P 500 series ends at the same value on every pinned chart
        for name in SERIES.get(topic, ()):
            fig = runs[topic]["figures"].get(name)
            usd = [(label, y) for ax in fig or [] for label, _, y in ax["lines"] if "S&P 500, USD" in label]
            if len(usd) != 1:
                out.append(f"{topic}/{name}: {len(usd)} lines labelled 'S&P 500, USD', not one (an S&P 500 series)")
            usd_ends |= {round(y, 9) for _, y in usd}
        if len(usd_ends) > 1:
            out.append(f"{topic}: the 'S&P 500, USD' lines end at {sorted(usd_ends)}, not on one S&P 500 series")
        for name, want in LOCAL.get(topic, {}).items():
            fig = runs[topic]["figures"].get(name)
            if fig is None:
                out.append(f"{topic}/{name}: not drawn")
                continue
            texts = [text for ax in fig for _, text in ends(ax)]
            labels = [label for ax in fig for label, *_ in ax["lines"]]
            if (len(texts) != len(labels) or any(prefix(t) != want for t in texts)
                    or any("S&P 500, USD" in x for x in labels)):
                out.append(f"{topic}/{name}: end labels {texts}, lines {labels}")
    return out


CHECKS = {1: lambda topics, cu, sources: stand_in_failures(run(topics, True, cu, sources)),
          3: lambda topics, cu, sources: local_failures(run(topics or sorted({*LOCAL, *SERIES}), False, cu,
                                                            sources))}


def mutant_failures():
    """Check 4: each mutant makes its check fail, on a copy of the file it breaks."""
    out = []
    for n, rel, old, new, topics in MUTANTS:
        src = open(os.path.join(ROOT, rel)).read()
        if not check(src.count(old) == 1, f"4 MUTANTS anchor for check {n} in {rel} not found once"):
            continue
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, os.path.basename(rel))
            with open(path, "w") as fh:
                fh.write(src.replace(old, new))
            if rel == "chart_utils.py":
                failed = CHECKS[n](topics, path, None)
            else:
                failed = CHECKS[n](topics, CHART_UTILS, {os.path.dirname(rel): path})
        if not failed:
            out.append(f"check {n} passes on {rel} with {old.strip()!r} -> {new.strip()!r}")
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", help="comma-separated topics (default: every generator that reads a benchmark series)")
    only = ap.parse_args().topic
    only = only.split(",") if only else None
    topics = selected(only)
    print(f"{len(topics)} generators")
    runs = run(topics, True)
    for what in run_failures(runs):
        check(False, f"2 RUNS {what}")
    for what in stand_in_failures(runs):
        check(False, f"1 STAND-IN {what}")
    checked = sum(has_local(f) for r in runs.values() for f in r["figures"].values())
    print(f"  {checked} local-currency figures checked")
    if not only:
        check(checked >= 100, f"1 STAND-IN coverage: only {checked} local-currency figures")
    for what in CHECKS[3](None, CHART_UTILS, None):
        check(False, f"3 LOCAL {what}")
    for what in mutant_failures():
        check(False, f"4 MUTANTS {what}")
    if FAIL:
        print(f"FAIL: {len(FAIL)} checks failed")
        sys.exit(1)
    print("PASS")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--child":
        child(sys.argv[2] == "1", sys.argv[3], sys.argv[4], sys.argv[5:])
    else:
        main()
