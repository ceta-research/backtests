"""Chart tooling: dict benchmarks, graham-timing's fractional series, the pairs paths and classify_chart_bug.

  1 LABEL     chart_utils.benchmark_label reads a dict `benchmark`'s name, then its symbol; benchmark_name still
              comes first, and a dict with neither falls back as an empty entry does.
  2 SPY       chart_utils._recorded_benchmark_is_spy reads the same dict.
  3 CASH      cash-conversion's regional charts, each market's own two, name its recorded dict benchmark.
  4 GRAHAM    graham-timing's dashed benchmark line compounds its fractional annual series from 10,000, its
              legend prints the recorded CAGR in percent, and its annual bars show the series in percent.
  5 PAIRS     pairs-screening's and pairs-cointegration's generators run from the repo alone.
  6 PATHS     pairs-cointegration's backtest, screen and charts read and write the repo's tracked files.
  7 CLASSIFY  classify_chart_bug reads the repo it sits in, on a stock Python, and gives each made-up topic in
              FAKE_REPOS its verdict: the hand-checked topics, the US keys, a benchmark series in fractions or
              with years missing, dict names, failed markets, stale files the charts read, and
              files of one market each.
  8 REPO      on this repo, every topic keeps the verdict BASE's classifier gives it, except those in MOVED, and
              each topic in GAINED has a row.
  9 ZSCORE    pairs-cointegration's screen scores a pair at its fitted line as z = 0 and one spread_std above
              it as z = 1, both for the February 2026 file (residual stats, spread_mean 0) and for a fresh run's
              (spread_mean = mean of price_a - beta * price_b, which OLS makes the intercept).

Every mutant must fail a check. Offline; writes only under a temp dir. Run from the repo root:
python3 scripts/test_chart_tooling.py
"""
import ast
import contextlib
import csv
import glob
import importlib.util
import io
import json
import math
import os
import subprocess
import sys
import tempfile

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from chart_record import ROOT, run_stock_python, run_topics, use_chart_utils   # noqa: E402

BASE = "b782251"   # the classifier before NO_BENCH_LINE
MOVED = {   # topic: the verdict BASE's classifier gets wrong
    **dict.fromkeys(["beat-streaks", "earnings-surprise", "post-earnings-dip", "pre-earnings", "upgrade-cluster"],
                    "NO_BENCH_LINE"),
    **dict.fromkeys(["defensive-quality", "dividend-sustainability", "graham-timing", "low-debt", "pairs-zscore"],
                    "OK"),
}
# BASE prints no row for these. Their verdict isn't pinned: a rerun turns STALE_RESULTS into OK.
GAINED = {"dcf-discount", "etf-concentration", "etf-crowding", "etf-underowned", "magic-formula", "piotroski", "qarp"}
SCREENING_CSV = os.path.join(ROOT, "pairs-screening", "results", "candidate_pairs.csv")
COINTEGRATED_CSV = os.path.join(ROOT, "pairs-cointegration", "results", "cointegrated_pairs.csv")


def read(rel):
    with open(os.path.join(ROOT, rel)) as fh:
        return fh.read()


def write(path, text):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as fh:
        fh.write(text)
    return path


def load(path, name):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# 1, 2 -------------------------------------------------------------------------------------------------

LABELS = [   # (entry, results key, benchmark_label)
    ({"benchmark": {"name": "CSI 300 Custom", "symbol": "000300.SS"}}, "China", "CSI 300 Custom"),
    ({"benchmark": {"symbol": "^TWII"}}, "Taiwan", "TAIEX"),
    ({"benchmark": {"name": " ", "symbol": ""}}, "NSE", "Sensex"),
    ({"benchmark": {"cagr": 7.1, "sharpe": 0.4}}, "NSE", "Sensex"),
    ({"benchmark_name": "Nikkei 225", "benchmark": {"name": "S&P 500", "symbol": "SPY"}}, "JPX", "Nikkei 225"),
    ({"benchmark_name": "Nikkei 225", "benchmark": "SPY"}, "JPX", "Nikkei 225"),
    ({"benchmark": "FTSE 100 (^FTSE)"}, "LSE", "FTSE 100"),
    ({"benchmark_symbol": "^TWII"}, "XETRA", "DAX"),
]
SPY_CASES = [   # (entry, _recorded_benchmark_is_spy)
    ({"benchmark": {"name": "S&P 500", "symbol": "SPY"}}, True),
    ({"benchmark": {"name": "DAX", "symbol": "^GDAXI"}}, False),
    ({"benchmark": {"cagr": 7.1}}, None),
    ({"benchmark_symbol": "SPY", "benchmark": {"name": "S&P 500"}}, True),
    ({"benchmark_name": "Hang Seng"}, False),
    ({"benchmark_name": "Hang Seng", "benchmark": {"name": "S&P 500"}}, True),
]
DICT_NAME = ("XETRA", "DAX (dict)")   # every real dict name equals its market's fallback, so CASH renames one


def label_failures(cu):
    out = []
    for entry, key, want in LABELS:
        got = cu.benchmark_label({key: entry}, key)
        if got != want:
            out.append(f"LABEL: benchmark_label({entry}) on {key} is {got!r}, want {want!r}")
    for entry, want in SPY_CASES:
        got = cu._recorded_benchmark_is_spy(entry)
        if got is not want:
            out.append(f"SPY: _recorded_benchmark_is_spy({entry}) is {got!r}, want {want!r}")
    return out


# 3 ----------------------------------------------------------------------------------------------------

def figure_labels(fig):
    """[([(line label, linestyle)], [bar label])] for each axes."""
    return [([(line.get_label(), line.get_linestyle()) for line in ax.get_lines()],
             [c.get_label() for c in ax.containers]) for ax in fig.axes]


def cash_failures(cu_path, source=None):
    """Each market's own cumulative chart's dashed line and annual chart's bars name its recorded benchmark."""
    real = use_chart_utils(os.path.join(ROOT, "chart_utils.py"))
    data = {}
    for path in sorted(glob.glob(os.path.join(ROOT, "cash-conversion", "results", "ccc_metrics_*.json"))):
        with open(path) as fh:
            d = json.load(fh)
        if "error" not in d and "annual_returns" in d:
            data[d["universe"]] = d
    data[DICT_NAME[0]]["benchmark"]["name"] = DICT_NAME[1]
    load_json = json.load

    def renamed(*a, **k):
        d = load_json(*a, **k)
        if isinstance(d, dict) and d.get("universe") == DICT_NAME[0] and isinstance(d.get("benchmark"), dict):
            d["benchmark"]["name"] = DICT_NAME[1]
        return d
    use_chart_utils(cu_path)
    json.load = renamed
    try:
        run = run_topics(["cash-conversion" + (f"={source}" if source else "")], figure_labels)["cash-conversion"]
    finally:
        json.load = load_json
    if run["error"]:
        return [f"CASH: the generator stopped: {run['error']}"]
    figs, out, named = run["figures"], [], 0
    regions = constants(CASH, read(CASH))["REGION_MAP"]
    for universe, d in data.items():
        bench = d.get("benchmark")
        if not isinstance(bench, dict) or not bench.get("name") or universe not in regions:
            continue
        want = "S&P 500, USD" if real.is_usd_benchmark_proxy(data, universe) else bench["name"]
        named += 1
        cum = figs.get(f"1_{regions[universe]}_cumulative_growth.png") or []
        if not any(lab.startswith(f"{want} (") for lines, _ in cum for lab, style in lines if style == "--"):
            out.append(f"CASH: {universe}'s cumulative chart has no dashed line reading '{want} (...)'")
        bars = figs.get(f"2_{regions[universe]}_annual_returns.png") or []
        if not any(bench["name"] in labels for _, labels in bars):
            out.append(f"CASH: {universe}'s annual chart has no bars labelled {bench['name']!r}")
    if named < 10:
        out.append(f"CASH: only {named} markets record a dict benchmark, want 10 or more")
    return out


# 4 ----------------------------------------------------------------------------------------------------

def figure_series(fig):
    """[(lines: [(label, style, x, y)], bars: [(label, heights)])] for each axes."""
    return [([(ln.get_label(), ln.get_linestyle(), list(map(float, ln.get_xdata())), list(map(float, ln.get_ydata())))
              for ln in ax.get_lines()],
             [(c.get_label(), [p.get_height() for p in c.patches]) for c in ax.containers])
            for ax in fig.axes]


def close(a, b, tol=1e-6):
    return len(a) == len(b) and all(math.isclose(x, y, rel_tol=tol, abs_tol=tol) for x, y in zip(a, b))


def graham_failures(source=None):
    cu = use_chart_utils(os.path.join(ROOT, "chart_utils.py"))
    with open(os.path.join(ROOT, "graham-timing", "results", "exchange_comparison.json")) as fh:
        data = {k: v for k, v in json.load(fh).items() if "error" not in v}
    arg = "graham-timing" + (f"={source}" if source else "")
    run = run_topics([arg], figure_series)["graham-timing"]
    if run["error"]:
        return [f"GRAHAM: the generator stopped: {run['error']}"]
    out = []
    for key, ex in data.items():
        rows = ex["annual_returns"]
        want_y = [10000.0]
        for r in rows:
            want_y.append(want_y[-1] * (1 + r["benchmark"]))
        want_x = [float(x) for x in cu.period_end_years([r["year"] for r in rows], ex)]
        cagr = f"({ex['spy']['cagr'] * 100:.2f}% CAGR)"
        cum = run["figures"].get(f"{key.lower()}_cumulative_growth.png")
        dashed = [ln for lines, _ in (cum or []) for ln in lines if ln[1] == "--"]
        if len(dashed) != 1:
            out.append(f"GRAHAM: {key}: {len(dashed)} dashed lines on the cumulative chart, want 1")
        else:
            label, _, x, y = dashed[0]
            if not close(y, want_y):
                out.append(f"GRAHAM: {key}: benchmark line ends at {y[-1]:.0f}, want {want_y[-1]:.0f}")
            if not close(x, want_x):
                out.append(f"GRAHAM: {key}: benchmark line's years {x[:2]}..., want {want_x[:2]}...")
            if not label.endswith(cagr):
                out.append(f"GRAHAM: {key}: legend {label!r} doesn't end {cagr!r}")
        bars = run["figures"].get(f"{key.lower()}_annual_returns.png") or []
        want_h = [r["benchmark"] * 100 for r in rows]
        if not any(close(h, want_h) for _, containers in bars for _, h in containers):
            out.append(f"GRAHAM: {key}: no annual bar series equals the benchmark series in percent")
    return out


# 5, 6 -------------------------------------------------------------------------------------------------

def pairs_failures(topic, charts, source=None):
    """Run the topic's generator from a temp repo holding it and pairs-screening; record its charts."""
    beside = () if topic == "pairs-screening" else ("pairs-screening",)
    run = run_topics([topic + (f"={source}" if source else "")], lambda fig: len(fig.axes), beside)[topic]
    if run["error"]:
        return [f"PAIRS: {topic}: the generator stopped: {run['error']}"]
    missing = sorted(set(charts) - set(run["figures"]))
    return [f"PAIRS: {topic}: no {', '.join(missing)}"] if missing else []


PAIR_CHARTS = {
    "pairs-screening": ("1_sector_distribution.png", "2_correlation_distribution.png"),
    "pairs-cointegration": ("1_cointegration_pass_rates.png", "2_halflife_distribution.png"),
}
PATH_FILES = {   # file: {constant: the repo file it must name}
    "pairs-cointegration/backtest.py": {"DEFAULT_INPUT": SCREENING_CSV, "DEFAULT_OUTPUT": COINTEGRATED_CSV},
    "pairs-cointegration/screen.py": {"DEFAULT_INPUT": COINTEGRATED_CSV},
    "pairs-cointegration/generate_charts.py": {"CANDIDATES_CSV": SCREENING_CSV, "COINTEGRATED_CSV": COINTEGRATED_CSV},
}


def constants(rel, src):
    """The module-level string constants of `src`, evaluated as if it sat at ROOT/rel (nothing imported)."""
    env = {"os": os, "__file__": os.path.join(ROOT, rel)}
    for node in ast.parse(src).body:
        if isinstance(node, ast.Assign) and all(isinstance(t, ast.Name) for t in node.targets):
            try:
                exec(compile(ast.Module([node], []), rel, "exec"), env)
            except Exception:
                pass
    return env


def path_failures(sources=None):
    out = []
    for rel, want in PATH_FILES.items():
        env = constants(rel, (sources or {}).get(rel) or read(rel))
        for name, path in want.items():
            got = env.get(name)
            if not isinstance(got, str) or os.path.normpath(got) != os.path.normpath(path):
                out.append(f"PATHS: {rel} {name} is {got!r}, want {os.path.relpath(path, ROOT)}")
    for path in (SCREENING_CSV, COINTEGRATED_CSV):
        if not os.path.exists(path):
            return out + [f"PATHS: {os.path.relpath(path, ROOT)} is missing"]
    with open(SCREENING_CSV) as fh:
        candidates = {(r["symbol_a"], r["symbol_b"]) for r in csv.DictReader(fh)}
    with open(COINTEGRATED_CSV) as fh:
        pairs = [(r["symbol_a"], r["symbol_b"]) for r in csv.DictReader(fh)]
    if not pairs or not set(pairs) <= candidates:   # test_pairs_cointegration.py checks the READMEs' counts
        out.append(f"PATHS: {len(pairs)} cointegrated pairs from {len(candidates)} candidates, "
                   f"{len(set(pairs) - candidates)} not among them")
    return out


def zscore_failures(src=None):
    """compute_current_zscore from screen.py's source (its imports need the network client, so only the def runs)."""
    import duckdb
    tree = ast.parse(src or read(SC))
    fn = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == "compute_current_zscore")
    env = {}
    exec(compile(ast.Module([fn], []), SC, "exec"), env)
    beta, c, sd = 1.037188, -8.1239, 0.5939
    pair = {"symbol_a": "CNOB", "symbol_b": "UCBI", "hedge_ratio": str(beta), "intercept": str(c),
            "spread_std": str(sd)}   # strings, as csv.DictReader gives them
    out = []
    for name, row in (("February 2026", {**pair, "spread_mean": "0.0"}), ("fresh", {**pair, "spread_mean": str(c)})):
        for off, want in ((0.0, 0.0), (sd, 1.0)):
            con = duckdb.connect()
            con.execute("CREATE TABLE prices (symbol VARCHAR, trade_date DATE, adjClose DOUBLE)")
            for day in range(1, 7):
                b = 30.0 + day
                con.execute("INSERT INTO prices VALUES (?, ?, ?), (?, ?, ?)",
                            [pair["symbol_a"], f"2025-01-0{day}", c + beta * b + off,
                             pair["symbol_b"], f"2025-01-0{day}", b])
            got = env["compute_current_zscore"](con, row)
            if got is None or not math.isclose(got[0], want, abs_tol=1e-6):
                out.append(f"ZSCORE: {name} row, price_a {off:+.4f} off the fitted line: z {got and got[0]}, want {want}")
    return out


# 7, 8 -------------------------------------------------------------------------------------------------

def classifier(src, root):
    """classify_chart_bug from `src`, sitting at root/scripts/, on this repo's chart_utils."""
    use_chart_utils(os.path.join(ROOT, CU))
    return load(write(os.path.join(root, "scripts", "classify_chart_bug.py"), src), "classify_chart_bug_under_test")


VERDICTS = {"WRONG_SERIES", "STALE_RESULTS", "REVIEW_BRANCHED", "MISLABEL", "PARSE_ERROR", "NO_BENCH_LABEL",
            "NO_BENCH_LINE", "OK"}


def verdicts(src, root):
    """{topic: verdict} from the table main() prints, for the classifier in `src` run on `root`."""
    with tempfile.TemporaryDirectory() as tmp:
        module = classifier(src, tmp)
    module.ROOT = root
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        module.main()
    table = {}
    for line in buf.getvalue().splitlines():
        parts = line.split()
        if len(parts) >= 2 and parts[0] in VERDICTS:
            table[parts[1]] = parts[0]
    return table


def market(values=(), start=2000, field="spy", **more):
    """A results entry whose benchmark returned `values` a year from `start`; `...` leaves a year's field out."""
    rows = [{"year": start + i, "portfolio": 1.0, **({} if v is ... else {field: v})} for i, v in enumerate(values)]
    return {"annual_returns": rows, **more}


LOCAL = {"US_MAJOR": {"benchmark_name": "S&P 500"}, "NSE": {"benchmark_name": "Sensex"}}
FRACTIONS = [0.10, 0.11, 0.12, 0.13, 0.14, 0.15]
PLUS = {"AMEX+NASDAQ+NYSE": market(FRACTIONS, field="benchmark"),   # 0.4 points apart: the same to 2 dp unscaled
        "NSE": market([v + 0.004 for v in FRACTIONS], field="benchmark")}
STALE = {"US_MAJOR": market([2, 4, 6]), "NSE": market([4, 6], start=2001, benchmark_name="Sensex")}
FAILED = {"US_MAJOR": market([5, 7], error="no data"), "NYSE": market(), "us": market([2, 4]), "NSE": market([5, 7]),
          "JPX": market([2, 4], error="no data"), "LSE": market([2, 4], error="no data")}


def one_market(universe, values, **more):
    """A results file that holds one market."""
    return {"universe": universe, **market(values, **more)}


US, INDEX = [2, 4, 6], [5, 7, 9]
US_FILE, US_RERUN = one_market("US_MAJOR", US), one_market("US_MAJOR", [2, 4, 6.02])
NSE_ON_US, NSE_ON_INDEX = one_market("NSE", US), one_market("NSE", INDEX)
ALL_SP500 = {"US_MAJOR": market(US), "NSE": market(US)}

PLOTS = "import matplotlib\n"
LABELLED = "from chart_utils import benchmark_label\n"
READS = 'load("exchange_comparison.json")\n'
SP500 = "label = 'S&P 500'\n"
US_LINE = "def chart_cumulative(data):\n    return data['US_MAJOR']['spy']\n"

# {topic: (exchange_comparison.json or {file name: contents}, generate_charts.py, verdict, None for no row)}
FAKE_REPOS = [
    {
        "pre-earnings": (LOCAL, PLOTS, "NO_BENCH_LINE"),
        "other-event": (LOCAL, PLOTS, "NO_BENCH_LABEL"),
        "upgrade-cluster": (LOCAL, US_LINE, "WRONG_SERIES"),
        "pairs-zscore": (LOCAL, SP500, "OK"),
        "other-pairs": (LOCAL, SP500, "MISLABEL"),
        "legend": (LOCAL, "from chart_utils import benchmark_legend\n" + SP500, "OK"),
        "plus-key": (PLUS, LABELLED, "OK"),
        "plus-key-line": (PLUS, US_LINE.replace("US_MAJOR", "AMEX+NASDAQ+NYSE"), "WRONG_SERIES"),
        "null-year": ({"US_MAJOR": market([None, 2, 3]), "NSE": market([1.2, 2, 3])}, LABELLED, None),
        "omitted-year": ({"US_MAJOR": market([..., 2, 3]), "NSE": market([1.2, 2, 3])}, LABELLED, None),
        "null-year-local": ({"US_MAJOR": market([None, 2, 3]), "NSE": market([1.2, 2, 4])}, LABELLED, "OK"),
        "zero-year": ({"US_MAJOR": market([0.0, 2, 3]), "NSE": market([1.2, 2, 3])}, LABELLED, "OK"),
        "no-shared-year": ({"US_MAJOR": market([2, 3]), "NSE": market([4, 5], start=2010)}, LABELLED, None),
        "dict-name": ({"NSE": {"benchmark": {"name": "Sensex"}}}, LABELLED, "OK"),
        "dict-symbol": ({"TAI": {"benchmark": {"symbol": "^TWII"}}}, LABELLED, "OK"),
        "dict-nameless": ({"NSE": {"benchmark": {"cagr": 7.1}}}, LABELLED, None),
        "name-over-dict": ({"XETRA": {"benchmark_name": "DAX", "benchmark": {"name": "S&P 500"}}}, LABELLED, "OK"),
        "spy-with-symbol": ({"PAR": {"benchmark_name": "S&P 500 (SPY)"}}, LABELLED, None),
        "failed-name": ({"PAR": {"benchmark_name": "CAC 40", "error": "no data"}}, LABELLED, None),
        "failed-file": ({"universe": "PAR", "benchmark_name": "CAC 40", "error": "no data"}, LABELLED, None),
        "us-name": ({"US_MAJOR": {"benchmark": {"name": "NASDAQ 100"}}}, LABELLED, None),
        "local-file": ({"universe": "PAR", "benchmark_name": "CAC 40"}, LABELLED, "OK"),
        "us-file": ({"universe": "US_MAJOR", "benchmark_name": "NASDAQ 100"}, LABELLED, None),
        "failed-markets": (FAILED, READS + LABELLED, "OK"),
        "failed-and-stale": ({**FAILED, "US_MAJOR": market([2, 4], error="no data")}, READS + LABELLED,
                             "OK"),
        "unpriced-markets": ({"US_MAJOR": market([2, 4]), "NSE": market([5, 7]), "JPX": market(), "LSE": market()},
                             READS + LABELLED, "OK"),
        "stale": ({**STALE, "JPX": market([4, 6], start=2001)}, READS + SP500, "STALE_RESULTS"),
        "stale-tie": ({**STALE, "JPX": market([9, 9], start=2001)}, READS.replace('"', "'") + SP500,
                      "STALE_RESULTS"),
        "short-local": ({"US_MAJOR": market([2, 4, 6, 8]), "NSE": market([5, 7], start=2002)}, LABELLED, "OK"),
        "unread-stale": ({**STALE, "JPX": market([4, 6], start=2001)}, LABELLED, "OK"),
        "comment-stale": ({**STALE, "JPX": market([4, 6], start=2001)},
                          "# exchange_comparison.json is an old run\n" + LABELLED, "OK"),
        "one-market-stale": ({"exchange_comparison.json": ALL_SP500, "us.json": US_FILE, "nse.json": NSE_ON_INDEX},
                             READS + LABELLED, "STALE_RESULTS"),
        "one-market-local": ({"us.json": US_FILE, "nse.json": NSE_ON_INDEX}, LABELLED, "OK"),
        "one-market-spy": ({"us.json": US_FILE, "nse.json": NSE_ON_US}, LABELLED, None),
        "one-market-short": ({"us.json": US_FILE, "nse.json": one_market("NSE", US[1:], start=2001)}, LABELLED, None),
        "one-market-no-shared-year": ({"us.json": US_FILE, "nse.json": one_market("NSE", INDEX, start=2010)},
                                      LABELLED, None),
        "one-market-first-run": ({"us_a.json": US_FILE, "us_b.json": US_RERUN, "nse.json": NSE_ON_US}, LABELLED, None),
        "one-market-second-run": ({"us_a.json": US_RERUN, "us_b.json": US_FILE, "nse.json": NSE_ON_US}, LABELLED, None),
        "one-market-no-us": ({"nse.json": NSE_ON_INDEX}, LABELLED, None),
        "one-market-us-failed": ({"us.json": {**US_FILE, "error": "no data"}, "nse.json": NSE_ON_INDEX},
                                 LABELLED, None),
        "one-market-us-empty": ({"us.json": US_FILE, "us_empty.json": one_market("US_MAJOR", []),
                                 "nse.json": NSE_ON_INDEX}, LABELLED, "OK"),
        "one-market-amex": ({"amex.json": one_market("AMEX", US), "us.json": US_RERUN}, LABELLED, None),
        "one-market-global": ({"global.json": one_market("Global", US), "us.json": US_RERUN}, LABELLED, None),
        "one-market-beside-comparison": ({"exchange_comparison.json": {"US_MAJOR": market(US)},
                                          "nse.json": NSE_ON_INDEX}, LABELLED, None),
        "comparison-beside-us-file": ({"exchange_comparison.json": ALL_SP500, "us.json": US_RERUN}, LABELLED, None),
    },
    {"pairs-zscore": (LOCAL, SP500 + US_LINE, "WRONG_SERIES")},
]


def classify_failures(src):
    out = []
    for topics in FAKE_REPOS:
        with tempfile.TemporaryDirectory() as tmp:
            root = getattr(classifier(src, tmp), "ROOT", None)
            if os.path.normpath(str(root)) != os.path.normpath(tmp):
                out.append(f"CLASSIFY: ROOT is {root!r}, not the repo the script sits in")
            for topic, (results, charts, _) in topics.items():
                files = results if all(k.endswith(".json") for k in results) else {"exchange_comparison.json": results}
                for name, contents in files.items():
                    write(os.path.join(tmp, topic, "results", name), json.dumps(contents))
                write(os.path.join(tmp, topic, "generate_charts.py"), charts)
            got = verdicts(src, tmp)
        out += [f"CLASSIFY: {topic} reports {got.get(topic)}, want {want}"
                for topic, (_, _, want) in topics.items() if got.get(topic) != want]
    return out


def stock_python_failures(src):
    """The script runs by path on a Python with no site packages."""
    with tempfile.TemporaryDirectory() as tmp:
        for name in (CU, "data_utils.py"):
            os.symlink(os.path.join(ROOT, name), os.path.join(tmp, name))
        script = write(os.path.join(tmp, "scripts", "classify_chart_bug.py"), src)
        run = run_stock_python(script)
    return [f"CLASSIFY: exits {run.returncode} on a stock Python: {run.stderr[-300:]}"] if run.returncode else []


def repo_failures(src):
    base = subprocess.run(["git", "-C", ROOT, "show", f"{BASE}:scripts/classify_chart_bug.py"],
                          capture_output=True, text=True)
    if base.returncode:
        return [f"REPO: can't read the classifier at {BASE}: {base.stderr.strip()}"]
    before, after = verdicts(base.stdout, ROOT), verdicts(src, ROOT)
    want = {**before, **MOVED}
    out = [f"REPO: {t} reports {after.get(t)}, want {want.get(t)} ({BASE}: {before.get(t)})"
           for t in sorted((set(want) | set(after)) - GAINED) if want.get(t) != after.get(t)]
    return out + [f"REPO: {t} reports {after.get(t)}, want OK or STALE_RESULTS"
                  for t in sorted(GAINED) if after.get(t) not in ("OK", "STALE_RESULTS")]


# Mutants ----------------------------------------------------------------------------------------------

def mutant(rel, old, new):
    src = read(rel)
    return src.replace(old, new) if src.count(old) == 1 else None


def cu_mutant_check(check):
    def run(src):
        with tempfile.TemporaryDirectory() as tmp:
            path = write(os.path.join(tmp, "chart_utils.py"), src)
            return check(path)
    return run


def gen_mutant_check(rel, check):
    def run(src):
        with tempfile.TemporaryDirectory() as tmp:
            return check(write(os.path.join(tmp, os.path.basename(rel)), src))
    return run


CU = "chart_utils.py"
GT = "graham-timing/generate_charts.py"
PS = "pairs-screening/generate_charts.py"
PC = "pairs-cointegration/generate_charts.py"
BT = "pairs-cointegration/backtest.py"
SC = "pairs-cointegration/screen.py"
CL = "scripts/classify_chart_bug.py"
CASH = "cash-conversion/generate_charts.py"
ONE_MARKET = 'market_entries({str(d["universe"]): d} if "universe" in d else d)'
SERIES = "_benchmark_series(entry).items()"   # what the classifier's bench_series reads
DIFFERS = "all(series_differ(bench_series(v), us) for us in references)"
OLD_CONTENT = '"..", "ts-content-creator", "content", "_current", '

MUTANTS = [   # (name, file, old, new, check of the mutated source)
    ("label ignores a dict", CU, "if isinstance(bench, dict):", "if False:",
     cu_mutant_check(lambda p: label_failures(load(p, "cu_mutant")))),
    ("label reads symbol before name", CU, '[bench.get("name"), bench.get("symbol")]',
     '[bench.get("symbol"), bench.get("name")]', cu_mutant_check(lambda p: label_failures(load(p, "cu_mutant")))),
    ("label reads benchmark before benchmark_name", CU, '[entry.get("benchmark_name"), *bench]',
     '[*bench, entry.get("benchmark_name")]', cu_mutant_check(lambda p: label_failures(load(p, "cu_mutant")))),
    ("spy check ignores a dict", CU, "*_benchmark_names(entry)]",
     '(entry or {}).get("benchmark_name"), (entry or {}).get("benchmark")]',
     cu_mutant_check(lambda p: label_failures(load(p, "cu_mutant")))),
    ("cash-conversion on a label that ignores a dict", CU, "if isinstance(bench, dict):", "if False:",
     cu_mutant_check(cash_failures)),
    ("cash-conversion swaps Germany's and Japan's line labels", CASH,
     'spy_cagr = d["portfolios"]["sp500"]["cagr"]\n    bench = benchmark_label(data, universe)',
     'spy_cagr = d["portfolios"]["sp500"]["cagr"]\n    bench = benchmark_label(data, {"XETRA": "JPX", "JPX": "XETRA"}'
     '.get(universe, universe))',
     gen_mutant_check(CASH, lambda p: cash_failures(os.path.join(ROOT, CU), p))),
    ("cash-conversion swaps Germany's and Japan's bar labels", CASH,
     'spy_returns = [row["spy"] for row in ar]\n    bench = benchmark_label(data, universe)',
     'spy_returns = [row["spy"] for row in ar]\n    bench = benchmark_label(data, {"XETRA": "JPX", "JPX": "XETRA"}'
     '.get(universe, universe))',
     gen_mutant_check(CASH, lambda p: cash_failures(os.path.join(ROOT, CU), p))),
    ("graham-timing compounds percent", GT, '(1 + ar["benchmark"]))', '(1 + ar["benchmark"] / 100))',
     gen_mutant_check(GT, graham_failures)),
    ("graham-timing compounds the portfolio", GT, '(1 + ar["benchmark"]))', '(1 + ar["portfolio"]))',
     gen_mutant_check(GT, graham_failures)),
    ("graham-timing bars in fractions", GT, '[ar["benchmark"] * 100 for ar', '[ar["benchmark"] for ar',
     gen_mutant_check(GT, graham_failures)),
    ("graham-timing benchmark a year late", GT, '(1 + ar["benchmark"]))\n    return years, values',
     '(1 + ar["benchmark"]))\n    return [y + 1 for y in years], values',
     gen_mutant_check(GT, graham_failures)),
    ("graham-timing legend CAGR as a fraction", GT, "ex['spy']['cagr']*100:.2f", "ex['spy']['cagr']:.2f",
     gen_mutant_check(GT, graham_failures)),
    ("pairs-screening reads content _current", PS, 'results_dir = Path(__file__).parent / "results"',
     'results_dir = Path(__file__).parent.parent.parent / "ts-content-creator" / "content" / "_current" / '
     '"pairs-02-screening" / "results"',
     gen_mutant_check(PS, lambda p: pairs_failures("pairs-screening", PAIR_CHARTS["pairs-screening"], p))),
    ("pairs-cointegration charts read main's candidates", PC,
     'os.path.join(_BACKTESTS_ROOT, "pairs-screening", "results", "candidate_pairs.csv")',
     'os.path.join(_BACKTESTS_ROOT, "..", "ts-content-creator", "content", "_ready", '
     '"pairs-02-screening", "results", "candidate_pairs.csv")',
     gen_mutant_check(PC, lambda p: pairs_failures("pairs-cointegration", PAIR_CHARTS["pairs-cointegration"], p))),
    ("pairs-cointegration charts read content candidates", PC,
     'os.path.join(_BACKTESTS_ROOT, "pairs-screening", "results", "candidate_pairs.csv")',
     'os.path.join(_BACKTESTS_ROOT, ' + OLD_CONTENT + '"pairs-02-screening", "results", "candidate_pairs.csv")',
     gen_mutant_check(PC, lambda p: pairs_failures("pairs-cointegration", PAIR_CHARTS["pairs-cointegration"], p))),
    ("pairs-cointegration charts read content pairs", PC,
     'os.path.join(_ROOT, "results", "cointegrated_pairs.csv")',
     'os.path.join(_BACKTESTS_ROOT, ' + OLD_CONTENT + '"pairs-03-cointegration", "results", "cointegrated_pairs.csv")',
     gen_mutant_check(PC, lambda p: pairs_failures("pairs-cointegration", PAIR_CHARTS["pairs-cointegration"], p))),
    ("backtest input in content", BT, 'os.path.join(_ROOT, "pairs-screening", "results", "candidate_pairs.csv")',
     'os.path.join(_ROOT, ' + OLD_CONTENT + '"pairs-02-screening", "results", "candidate_pairs.csv")',
     lambda s: path_failures({BT: s})),
    ("backtest output in content", BT,
     'os.path.join(_ROOT, "pairs-cointegration", "results", "cointegrated_pairs.csv")',
     'os.path.join(_ROOT, ' + OLD_CONTENT + '"pairs-03-cointegration", "results", "cointegrated_pairs.csv")',
     lambda s: path_failures({BT: s})),
    ("screen input in content", SC,
     'os.path.join(_ROOT, "pairs-cointegration", "results", "cointegrated_pairs.csv")',
     'os.path.join(_ROOT, ' + OLD_CONTENT + '"pairs-03-cointegration", "results", "cointegrated_pairs.csv")',
     lambda s: path_failures({SC: s})),
    ("screen centres the spread on the file's spread_mean", SC, 'float(pair["intercept"])',
     'float(pair["spread_mean"])', zscore_failures),
    ("classifier on a fixed machine path", CL,
     "ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))",
     'ROOT = "/Users/swas/Desktop/Swas/Kite/ATO_SUITE/backtests"', classify_failures),
    ("classifier has no NO_BENCH_LINE topics", CL, "NO_BENCH_LINE = {", "NO_BENCH_LINE = {} and {",
     classify_failures),
    ("classifier checks its allowlist first", CL, "def classify(topic):\n",
     'def classify(topic):\n    if topic in NO_BENCH_LINE:\n        return "NO_BENCH_LINE", []\n', classify_failures),
    ("classifier drops one CAR topic", CL, '    "upgrade-cluster": CAR_BARS,\n', "", repo_failures),
    ("classifier without the repo root on its path", CL, "sys.path.insert(0, ROOT)", "pass", stock_python_failures),
    ("classifier has no US-only topics", CL, "US_ONLY = {", "US_ONLY = {} and {", classify_failures),
    ("classifier reads US-only topics first", CL, "def classify(topic):\n",
     'def classify(topic):\n    if topic in US_ONLY:\n        return "OK", []\n', classify_failures),
    ("classifier calls every topic US-only", CL, 'return "MISLABEL", []', 'return "OK", []', classify_failures),
    ("classifier doesn't know benchmark_legend", CL, "|benchmark_legend", "", classify_failures),
    ("classifier without the shared US keys", CL, "{*_US_RESULT_KEYS, ", '{"US_MAJOR", "NYSE", ', classify_failures),
    ("classifier reads a US key as a pattern", CL, "re.escape(uk)", "uk", classify_failures),
    ("classifier reads spy alone", CL, SERIES,
     '_benchmark_series({"annual_returns": [{k: v for k, v in a.items() if k != "benchmark"}'
     ' for a in entry.get("annual_returns") or []]}).items()', classify_failures),
    ("classifier rounds fractions unscaled", CL, SERIES,
     '((a["year"], a.get("spy", a.get("benchmark"))) for a in entry.get("annual_returns") or []'
     ' if a.get("spy", a.get("benchmark")) is not None)', classify_failures),
    ("classifier reads a null year as 0", CL, SERIES,
     '{**{a["year"]: 0.0 for a in entry.get("annual_returns") or [] if a.get("spy", 0) is None},'
     ' **_benchmark_series(entry)}.items()', classify_failures),
    ("classifier reads an omitted year as 0", CL, SERIES,
     '{**{a["year"]: 0.0 for a in entry.get("annual_returns") or [] if "spy" not in a and "benchmark" not in a},'
     ' **_benchmark_series(entry)}.items()', classify_failures),
    ("classifier drops a zero year", CL, SERIES, SERIES + " if v", classify_failures),
    ("classifier compares by position", CL, SERIES, "enumerate(_benchmark_series(entry).values())", classify_failures),
    ("classifier calls no shared year a difference", CL, "if shared else None", "if shared else True",
     classify_failures),
    ("classifier takes the first US entry, priced or not", CL, "k in US_KEYS and bench_series(v)", "k in US_KEYS",
     classify_failures),
    ("classifier reads failed markets", CL, ' and "error" not in v', "", classify_failures),
    ("classifier reads a failed one-market file", CL, ONE_MARKET,
     '({str(d["universe"]): d} if "universe" in d else market_entries(d))', classify_failures),
    ("classifier reads a one-market file under no market", CL, ONE_MARKET,
     'market_entries({topic: d} if "universe" in d else d)', classify_failures),
    ("classifier takes a US entry's name", CL, "for k, v in entries.items() if k not in NOT_LOCAL}",
     "for k, v in entries.items()}", classify_failures),
    ("classifier reads string names alone", CL, "_benchmark_names(v)",
     '[n for n in (v.get("benchmark_name"), v.get("benchmark")) if isinstance(n, str)]', classify_failures),
    ("classifier ignores a dict's symbol", CL, "_benchmark_names(v)",
     '[n for n in _benchmark_names(v) if not n.startswith("^")]', classify_failures),
    ("classifier takes any recorded S&P 500", CL, '_recorded_benchmark_is_spy({"benchmark_name": name})',
     "_recorded_benchmark_is_spy(v)", classify_failures),
    ("classifier spells the S&P 500 two ways", CL, '_recorded_benchmark_is_spy({"benchmark_name": name})',
     'name in ("S&P 500", "SPY")', classify_failures),
    ("classifier counts failed markets as stale", CL, "split_markets(market_entries(d))",
     "split_markets({k: v for k, v in d.items() if isinstance(v, dict)})", classify_failures),
    ("classifier counts unpriced markets as stale", CL, "elif differs is False:", "else:", classify_failures),
    ("classifier needs a stale majority", CL, "ident >= max(local, 1)", "ident > max(local, 1)", classify_failures),
    ("classifier calls an unread comparison file stale", CL, 'if READS_COMPARISON.search(src):', "if True:",
     classify_failures),
    ("classifier needs as many rows in both entries", CL, DIFFERS,
     DIFFERS.replace("series_differ(", "len(bench_series(v)) == len(us) and series_differ("), classify_failures),
    ("classifier compares whole series", CL, DIFFERS, "all(bench_series(v) != us for us in references)",
     classify_failures),
    ("classifier takes no shared year as local", CL, DIFFERS,
     "all(series_differ(bench_series(v), us) is not False for us in references)", classify_failures),
    ("classifier takes a market that differs from any US file", CL, DIFFERS, DIFFERS.replace("all(", "any("),
     classify_failures),
    ("classifier reads the first US file alone", CL, DIFFERS, DIFFERS.replace("in references", "in references[:1]"),
     classify_failures),
    ("classifier reads the last US file alone", CL, DIFFERS, DIFFERS.replace("in references", "in references[-1:]"),
     classify_failures),
    ("classifier needs no US file", CL, "if references and all(", "if all(", classify_failures),
    ("classifier leaves one-market files out", CL, "[*groups, (single_us, single_regional)]", "groups",
     classify_failures),
    ("classifier keeps each one-market file apart", CL, 'if "universe" in d:\n', "if False:\n", classify_failures),
    ("classifier lets an empty US file veto", CL, "references = [bench_series(us)] if us else []",
     'references = [bench_series(v) for k, v in market_entries({str(d.get("universe")): d}).items() if k in US_KEYS]'
     ' if "universe" in d else [bench_series(us)] if us else []', classify_failures),
    ("classifier misses a double-quoted read", CL, """json["']""", "json[']", classify_failures),
    ("classifier misses a single-quoted read", CL, """json["']""", 'json["]', classify_failures),
    ("classifier skips a one-market file's name without a US file", CL, "(single_us, single_regional)]",
     "(single_us, single_regional if single_us else [])]", classify_failures),
    ("classifier takes a comment for a read", CL, "READS_COMPARISON.search(src)", '"exchange_comparison" in src',
     classify_failures),
    ("classifier reads Global as a local market", CL, '{*US_KEYS, "Global"}', "US_KEYS", classify_failures),
    ("classifier reads AMEX as a local market", CL, '"NASDAQ", "AMEX"}', '"NASDAQ"}', classify_failures),
    ("classifier holds one-market files against a comparison file", CL, "groups.append((references, regional.items()))",
     "groups.append((references, regional.items())); single_us.extend(references)", classify_failures),
    ("classifier holds a comparison file against a one-market US file", CL,
     "groups.append((references, regional.items()))",
     "groups.append((references, regional.items())); single_regional.extend(regional.items())", classify_failures),
]


def caught(check, src):
    try:
        return bool(check(src))
    except Exception as e:   # a mutant that crashes the check is caught too
        print(f"  (mutant raised {type(e).__name__}: {e})")
        return True


def main():
    cu_real = os.path.join(ROOT, "chart_utils.py")
    failures = label_failures(load(cu_real, "cu_head"))
    failures += cash_failures(cu_real)
    failures += graham_failures()
    for topic, charts in PAIR_CHARTS.items():
        failures += pairs_failures(topic, charts)
    failures += path_failures()
    failures += zscore_failures()
    failures += classify_failures(read(CL))
    failures += stock_python_failures(read(CL))
    failures += repo_failures(read(CL))
    for f in failures:
        print(f"FAIL {f}")
    survivors = 0
    for name, rel, old, new, check in MUTANTS:
        src = mutant(rel, old, new)
        if src is None:
            print(f"FAIL mutant {name!r}: its anchor isn't in {rel} once")
            survivors += 1
        elif not caught(check, src):
            print(f"FAIL mutant {name!r} survived")
            survivors += 1
    use_chart_utils(cu_real)
    if failures or survivors:
        print(f"{len(failures)} failures, {survivors} of {len(MUTANTS)} mutants not caught")
        sys.exit(1)
    print(f"OK: every check holds and all {len(MUTANTS)} mutants fail one")


if __name__ == "__main__":
    main()
