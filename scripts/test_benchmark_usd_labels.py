#!/usr/bin/env python3
"""A growth chart labels an S&P 500 stand-in line in USD (chart_utils.benchmark_money and benchmark_legend).

A leg whose benchmark is the S&P 500 in USD (chart_utils.is_usd_benchmark_proxy) shows that line's end value as
"US$66K" and its legend as "S&P 500, USD", never in the market's own currency. Each generator runs from a copy
in a temp dir on its committed results, with savefig recorded (scripts/chart_record.py), so nothing is written
under a topic's folder:

  1 STAND-IN  every leg the results load gets a recorded SPY benchmark, so is_usd_benchmark_proxy answers True
              for every non-USD leg and every caller. On each figure with a local-currency end label, one line's
              label, and only one, reads "S&P 500, USD", the end label at that line's last point reads "US$",
              and no other line's does. dcf-threshold's legend reads "S&P 500 (SPY)" and its footer names the
              USD benchmark, so its line is found by that label instead.
  2 RUNS      every selected generator runs to the end in check 1's run, but magic-formula and earnings-yield:
              their comparison charts need a ranked non-US leg, which check 1's results leave none of, so
              they stop there, after their growth charts
  3 LOCAL     on the plain results, charts whose benchmark is their own local index keep local end labels and
              no "S&P 500, USD" legend
  4 MUTANTS   each check above fails on code that breaks it

Selected: every */generate_charts.py that calls annotate(.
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
STAND_IN = {"dcf-threshold": "S&P 500 (SPY)"}
STOPS = {"magic-formula": "IndexError", "earnings-yield": "IndexError"}   # check 2's known stops
LOCAL = {"qarp": ("india_cumulative_growth.png", "germany_cumulative_growth.png"),
         "low-pe": ("india_cumulative_growth.png",)}
MUTANTS = [   # (check, file, anchor, replacement, topics)
    (1, "chart_utils.py", '        prefix = "US$"\n', "        pass\n", ("low-pe", "defensive-quality")),
    (1, "cash-conversion/generate_charts.py", "if vals is spy_cum", "if vals is low_cum", ("cash-conversion",)),
    (3, "qarp/generate_charts.py", "benchmark_money(spy_final_k, src,", "benchmark_money(spy_final_k, data,", ()),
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
        if os.path.isfile(path) and "annotate(" in open(path).read():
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


def stamped_json():
    load, loads = json.load, json.loads
    json.load = lambda *a, **k: stamp(load(*a, **k))
    json.loads = lambda *a, **k: stamp(loads(*a, **k))


def snapshot(fig):
    """Per axes: each labelled line's label and last point, and each annotation's text and point."""
    axes = []
    for ax in fig.axes:
        lines = [(ln.get_label(), *map(float, ln.get_xydata()[-1])) for ln in ax.lines
                 if len(ln.get_xydata()) and not ln.get_label().startswith("_")]
        notes = [(t.get_text(), *map(float, t.xy)) for t in ax.texts if hasattr(t, "xy")
                 and all(isinstance(v, (int, float)) for v in t.xy)]
        axes.append({"lines": lines, "notes": notes})
    return {"axes": axes, "footers": [t.get_text() for t in fig.texts]}


def topic_copy(tmp, topic):
    """tmp/<topic>/generate_charts.py beside links to the topic's other files, with an empty charts/."""
    src, dst = os.path.join(ROOT, topic), os.path.join(tmp, topic)
    os.makedirs(os.path.join(dst, "charts"))
    for name in os.listdir(src):
        if name not in ("generate_charts.py", "charts"):
            os.symlink(os.path.join(src, name), os.path.join(dst, name))
    with open(os.path.join(src, "generate_charts.py")) as fh, open(os.path.join(dst, "generate_charts.py"), "w") as out:
        out.write(fh.read())
    return os.path.join(dst, "generate_charts.py")


def child(stamped, chart_utils, out, topics):
    sys.path.insert(0, ROOT)
    sys.path.insert(0, os.path.join(ROOT, "scripts"))
    from chart_record import recorded
    spec = importlib.util.spec_from_file_location("chart_utils", chart_utils)
    sys.modules["chart_utils"] = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sys.modules["chart_utils"])
    if stamped:
        stamped_json()
    import matplotlib.figure
    import matplotlib.pyplot as plt
    # a full draw per call, and no recorded label or line end depends on it
    plt.tight_layout = matplotlib.figure.Figure.tight_layout = lambda *a, **k: None
    result = {}
    with tempfile.TemporaryDirectory() as tmp:
        for topic in topics:
            path, argv, cwd = topic_copy(tmp, topic), sys.argv, os.getcwd()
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

def run(topics, stamped, chart_utils=CHART_UTILS):
    with tempfile.TemporaryDirectory() as tmp:
        out = os.path.join(tmp, "figures.json")
        r = subprocess.run([sys.executable, os.path.abspath(__file__), "--child", "1" if stamped else "0",
                            chart_utils, out, *topics], capture_output=True, text=True)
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


def stand_in_failures(runs):
    """Check 1 on each figure with a local-currency end label."""
    out = []
    for topic, r in runs.items():
        marker = STAND_IN.get(topic, "S&P 500, USD")
        for name, fig in r["figures"].items():
            pairs = [p for ax in fig["axes"] for p in ends(ax)]
            if not any(is_local(text) for _, text in pairs):
                continue
            bench = {label for ax in fig["axes"] for label, *_ in ax["lines"] if marker in label}
            usd = [(label, text) for label, text in pairs if prefix(text) == "US$"]
            if len(bench) != 1:
                out.append(f"{topic}/{name}: {len(bench)} lines labelled '{marker}'")
            elif [label for label, _ in usd] != list(bench):
                out.append(f"{topic}/{name}: US$ end labels on {[label for label, _ in usd]}, "
                           f"benchmark line {sorted(bench)}")
    return out


def run_failures(runs):
    return [f"{topic}: {r['error']}" for topic, r in runs.items()
            if r["error"] and not (r["figures"] and r["error"].startswith(STOPS.get(topic, "\0")))]


def local_failures(runs):
    """Check 3: charts on their own local index keep local end labels and no 'S&P 500, USD' legend."""
    out = []
    for topic, names in LOCAL.items():
        for name in names:
            fig = runs[topic]["figures"].get(name)
            if fig is None:
                out.append(f"{topic}/{name}: not drawn")
                continue
            texts = [text for ax in fig["axes"] for _, text in ends(ax)]
            labels = [label for ax in fig["axes"] for label, *_ in ax["lines"]]
            if not texts or not all(is_local(t) for t in texts) or any("S&P 500, USD" in x for x in labels):
                out.append(f"{topic}/{name}: end labels {texts}, lines {labels}")
    return out


CHECKS = {1: lambda topics, cu: stand_in_failures(run(topics, True, cu)),
          3: lambda topics, cu: local_failures(run(sorted(LOCAL), False, cu))}


def mutant_failures():
    """Check 4: each mutant makes its check fail, on a copy of the repo file it breaks."""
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
                failed = CHECKS[n](topics, path)
            else:
                failed = mutant_topic_failures(n, rel, src.replace(old, new), topics)
        if not failed:
            out.append(f"check {n} passes on {rel} with {old.strip()!r} -> {new.strip()!r}")
    return out


def mutant_topic_failures(n, rel, text, topics):
    """Check n on a repo copy whose `rel` (a topic's generate_charts.py) holds `text`."""
    with tempfile.TemporaryDirectory() as tmp:
        root = os.path.join(tmp, "repo")
        os.makedirs(os.path.join(root, "scripts"))
        for name in os.listdir(ROOT):
            if name != "scripts" and name != os.path.dirname(rel):
                os.symlink(os.path.join(ROOT, name), os.path.join(root, name))
        os.symlink(os.path.abspath(__file__), os.path.join(root, "scripts", os.path.basename(__file__)))
        os.symlink(os.path.join(ROOT, "scripts", "chart_record.py"), os.path.join(root, "scripts", "chart_record.py"))
        topic = os.path.join(root, os.path.dirname(rel))
        os.makedirs(topic)
        for name in os.listdir(os.path.join(ROOT, os.path.dirname(rel))):
            if name != "generate_charts.py":
                os.symlink(os.path.join(ROOT, os.path.dirname(rel), name), os.path.join(topic, name))
        with open(os.path.join(root, rel), "w") as fh:
            fh.write(text)
        r = subprocess.run([sys.executable, os.path.join(root, "scripts", os.path.basename(__file__)),
                            "--check", str(n), "--topic", ",".join(topics)], capture_output=True, text=True)
        return r.returncode != 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", help="comma-separated topics (default: every generator that annotates)")
    ap.add_argument("--check", type=int, help="run one of checks 1 and 3 only, for a mutant's repo copy")
    args = ap.parse_args()
    only = args.topic.split(",") if args.topic else None
    if args.check:
        failed = CHECKS[args.check](selected(only) if args.check == 1 else None, CHART_UTILS)
        sys.exit(1 if failed else 0)
    topics = selected(only)
    print(f"{len(topics)} generators")
    runs = run(topics, True)
    for what in run_failures(runs):
        check(False, f"2 RUNS {what}")
    for what in stand_in_failures(runs):
        check(False, f"1 STAND-IN {what}")
    checked = sum(any(is_local(t) for ax in f["axes"] for _, t in ends(ax))
                  for r in runs.values() for f in r["figures"].values())
    print(f"  {checked} local-currency figures checked")
    if not only:
        check(checked >= 100, f"1 STAND-IN coverage: only {checked} local-currency figures")
    for what in local_failures(run(sorted(LOCAL), False)):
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
