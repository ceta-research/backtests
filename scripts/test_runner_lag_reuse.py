#!/usr/bin/env python3
"""Offline check that the multi-market runners keep a saved leg only under the current lag rule (no network).

magic-formula's run_exchange and interest-coverage's --resume, both asked for the drop exit method (not the
default), rerun a leg saved with no lag_rule block (the 45-day results), another rule's, or another exit
method's, and keep, as saved, one written under the backtest's LAG_RULES with drop (named, or no key, which
older drop runs wrote). magic-formula's build_comparison and capex-efficiency's merge_results.py carry each
leg's lag_rule block into its node and add none to a leg without one. No backtest starts: magic-formula's
subprocess.run and interest-coverage's fetch are recorders, and capex-efficiency's merge runs in a temp
folder on made-up returns, through a csv-backed stand-in for pandas.

Usage:
    python scripts/test_runner_lag_reuse.py
"""
import contextlib
import csv
import importlib.util
import io
import json
import pathlib
import shutil
import sys
import tempfile
import types

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

ROOT = pathlib.Path(__file__).resolve().parent.parent
METHOD = "drop"


def load(topic, argv=()):
    """<topic>/run_all_exchanges.py, with its own backtest.py as `backtest`, loaded under argv."""
    folder = ROOT / topic
    sys.path[:0] = [str(ROOT), str(folder)]
    sys.modules.pop("backtest", None)
    saved, sys.argv = sys.argv, [sys.argv[0], *argv]
    try:
        spec = importlib.util.spec_from_file_location(topic.replace("-", "_") + "_runner", folder / "run_all_exchanges.py")
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
    finally:
        sys.argv = saved
        sys.path.remove(str(folder))
        sys.modules.pop("backtest", None)
    return m


def cases(current):
    """(label, the saved leg's lag and exit-method keys, whether a run asked for METHOD reruns it)."""
    return [("no lag_rule block", {"exit_method": METHOD}, True),
            ("lr-1", {"lag_rule": {"version": "lr-1"}, "exit_method": METHOD}, True),
            (f"{current} under ltp", {"lag_rule": {"version": current}, "exit_method": "ltp"}, True),
            (f"{current} with no exit_method key", {"lag_rule": {"version": current}}, False),
            (f"{current} under {METHOD}", {"lag_rule": {"version": current}, "exit_method": METHOD}, False)]


def ruled(runner, label, rerun, calls, kept_as_saved):
    """The failure, if any, of one saved leg: rerun when it should be, else kept as saved."""
    if bool(calls) != rerun:
        return [f"{runner}: a saved leg under {label}: {'rerun' if calls else 'kept'}, want "
                f"{'rerun' if rerun else 'kept'}"]
    if not rerun and not kept_as_saved:
        return [f"{runner}: a saved leg under {label} was not kept as saved"]
    return []


def magic_formula():
    m = load("magic-formula", ["--exit-method", METHOD])
    calls = []
    m.subprocess.run = lambda cmd, **kw: calls.append(cmd) or type("R", (), {"returncode": 1})()
    current = m.LAG_RULES["version"]
    failures = []
    with tempfile.TemporaryDirectory() as tmp:
        m.RESULTS_DIR = pathlib.Path(tmp)
        for label, extra, rerun in cases(current):
            calls.clear()
            saved = {"portfolio": {"cagr": 0.1}, **extra}
            (m.RESULTS_DIR / "magic_formula_X.json").write_text(json.dumps(saved))
            with contextlib.redirect_stdout(io.StringIO()):
                got = m.run_exchange("X", ["--exchange", "X"])
            failures += ruled("magic-formula", label, rerun, calls, got == saved)
        block = {"version": current, "counts": {"rows": 3}}
        for symbol in (None, "SPY", "^TA125.TA"):
            calls.clear()
            saved = {"portfolio": {"cagr": 0.1}, "lag_rule": block, "benchmark_symbol": symbol,
                     "benchmark_name": "TA-125" if symbol == "^TA125.TA" else "S&P 500"}
            (m.RESULTS_DIR / "magic_formula_TLV.json").write_text(json.dumps(saved))
            with contextlib.redirect_stdout(io.StringIO()):
                got = m.run_exchange("TLV", ["--exchange", "TLV"])
            failures += ruled("magic-formula", f"TLV with {symbol}", symbol != "^TA125.TA", calls, got == saved)
        with contextlib.redirect_stdout(io.StringIO()):
            m.build_comparison({"X": {"portfolio": {}, "lag_rule": block}, "Y": {"portfolio": {}}, "TLV": saved})
        nodes = json.loads((m.RESULTS_DIR / "exchange_comparison.json").read_text())["exchanges"]
        if (nodes["TLV"].get("benchmark_symbol"), nodes["TLV"].get("benchmark_name")) != ("^TA125.TA", "TA-125"):
            failures.append("magic-formula: comparison lost the benchmark of TLV")
    if nodes["X"].get("lag_rule") != block or "lag_rule" in nodes["Y"]:
        failures.append(f"magic-formula: comparison lag_rule nodes X {nodes['X'].get('lag_rule')}, "
                        f"Y {nodes['Y'].get('lag_rule')}")
    return failures


def interest_coverage():
    m = load("interest-coverage")
    m.CetaResearch = lambda **kw: None
    m.EXCHANGE_CONFIGS = [{"name": "X", "exchanges": ["NYSE"]}]
    calls = []
    m.fetch_data_via_api = lambda *a, **kw: calls.append(a) or None
    period = {"rebalance_date": "2020-01-01", "exit_date": "2021-01-01"}
    done = {"status": "completed", "portfolio": {"cagr": 1.0, "sharpe_ratio": None, "max_drawdown": -1.0},
            "spy": {"cagr": 1.0}, "excess_cagr": 0.0, "avg_stocks_when_invested": 1,
            **m.period_accounting([period], [period], 0, warn=False)}
    failures = []
    with tempfile.TemporaryDirectory() as tmp:
        out = pathlib.Path(tmp) / "comparison.json"
        for label, extra, rerun in cases(m.LAG_RULES["version"]):
            calls.clear()
            saved = {**done, **extra}
            out.write_text(json.dumps({"X": saved}))
            argv, sys.argv = sys.argv, [sys.argv[0], "--resume", "--exit-method", METHOD, "--output", str(out)]
            try:
                with contextlib.redirect_stdout(io.StringIO()):
                    m.main()
            finally:
                sys.argv = argv
            failures += ruled("interest-coverage", label, rerun, calls,
                              json.loads(out.read_text()).get("X") == saved)
    return failures


def read_csv(path):
    """pandas.read_csv for merge_results.py: each column as an object with tolist(), numbers as floats."""
    with open(path) as f:
        rows = list(csv.DictReader(f))
    return {k: types.SimpleNamespace(tolist=lambda k=k: [r[k] if k == "start_date" else float(r[k]) for r in rows])
            for k in rows[0]}


def capex_merge():
    """Every market's metrics file without a lag_rule block but US_MAJOR's, whose node must carry it."""
    block = {"version": "lr-2", "counts": {"rows": 3}}
    src = ROOT / "capex-efficiency"
    with tempfile.TemporaryDirectory() as tmp:
        folder = pathlib.Path(tmp) / "capex-efficiency"
        (folder / "results").mkdir(parents=True)
        shutil.copy(src / "merge_results.py", folder)
        for metrics in sorted((src / "results").glob("capex-efficiency_metrics_*.json")):
            data = {k: v for k, v in json.loads(metrics.read_text()).items() if k != "lag_rule"}
            stem = metrics.stem.rsplit("_metrics_", 1)[1]
            if stem == "US_MAJOR":
                data["lag_rule"] = block
            (folder / "results" / metrics.name).write_text(json.dumps(data))
            (folder / "results" / f"returns_{stem}.csv").write_text(
                "start_date,return,spy_return\n2020-07-01,0.1,0.05\n2021-07-01,-0.02,0.01\n")
        code = (folder / "merge_results.py").read_text()
        sys.path.insert(0, str(ROOT))
        pandas = sys.modules.get("pandas")
        sys.modules["pandas"] = types.SimpleNamespace(read_csv=read_csv)
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                exec(compile(code, str(folder / "merge_results.py"), "exec"),
                     {"__file__": str(folder / "merge_results.py"), "__name__": "__main__"})
        finally:
            sys.modules.pop("pandas")
            if pandas is not None:
                sys.modules["pandas"] = pandas
        nodes = json.loads((folder / "results" / "exchange_comparison.json").read_text())
    others = [k for k, v in nodes.items() if k != "US_MAJOR" and "lag_rule" in v]
    if "US_MAJOR" not in nodes or nodes["US_MAJOR"].get("lag_rule") != block or others or len(nodes) < 2:
        return [f"capex-efficiency: nodes {sorted(nodes)}, US_MAJOR lag_rule "
                f"{nodes.get('US_MAJOR', {}).get('lag_rule')}, others with one {others}"]
    return []


def main():
    failures = magic_formula() + interest_coverage() + capex_merge()
    for f in failures:
        print(f"FAIL: {f}")
    if failures:
        sys.exit(1)
    print(f"test_runner_lag_reuse: PASS ({len(cases('lr-2'))} saved legs on each runner, both comparisons' "
          f"lag_rule nodes)")


if __name__ == "__main__":
    main()
