#!/usr/bin/env python3
"""Offline check that the multi-market runners keep a saved leg only under the current lag rule (no network).

magic-formula's run_exchange and interest-coverage's --resume rerun a leg saved with no lag_rule block (the
45-day results) or another rule's, and keep one written under the backtest's LAG_RULES with the same exit
method. magic-formula's build_comparison and capex-efficiency's merge_results.py carry each leg's lag_rule
block into its node. No backtest starts: magic-formula's subprocess.run and interest-coverage's fetch are
replaced by recorders, and capex-efficiency's merge runs on a temp copy of its committed results.

Usage:
    python scripts/test_runner_lag_reuse.py
"""
import contextlib
import importlib.util
import io
import json
import pathlib
import shutil
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
TOPIC = ROOT / "magic-formula"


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


SAVED = [("no lag_rule block", {}, True), ("lr-1", {"lag_rule": {"version": "lr-1"}}, True)]


def interest_coverage():
    """--resume reruns a completed leg saved under another lag rule or exit method, and keeps an lr-2 one."""
    m = load("interest-coverage")
    m.CetaResearch = lambda **kw: None
    m.EXCHANGE_CONFIGS = [{"name": "X", "exchanges": ["NYSE"]}]
    calls = []
    m.fetch_data_via_api = lambda *a, **kw: calls.append(a) or None
    current = m.LAG_RULES["version"]
    period = {"rebalance_date": "2020-01-01", "exit_date": "2021-01-01"}
    done = {"status": "completed", "exit_method": "ltp", "portfolio": {"cagr": 1.0, "sharpe_ratio": None,
            "max_drawdown": -1.0}, "spy": {"cagr": 1.0}, "excess_cagr": 0.0, "avg_stocks_when_invested": 1,
            **m.period_accounting([period], [period], 0, warn=False)}
    cases = SAVED + [(current, {"lag_rule": {"version": current}}, False),
                     ("drop", {"lag_rule": {"version": current}, "exit_method": "drop"}, True)]
    failures = []
    with tempfile.TemporaryDirectory() as tmp:
        out = pathlib.Path(tmp) / "comparison.json"
        for label, extra, rerun in cases:
            calls.clear()
            out.write_text(json.dumps({"X": {**done, **extra}}))
            saved, sys.argv = sys.argv, [sys.argv[0], "--resume", "--exit-method", "ltp", "--output", str(out)]
            try:
                with contextlib.redirect_stdout(io.StringIO()):
                    m.main()
            finally:
                sys.argv = saved
            if bool(calls) != rerun:
                failures.append(f"interest-coverage: a saved leg under {label}: {'rerun' if calls else 'kept'}, "
                                f"want {'rerun' if rerun else 'kept'}")
    return failures, len(cases)


def capex_merge():
    """merge_results.py carries a market's lag_rule block into its node, and adds none to a market without one."""
    block = {"version": "lr-2", "counts": {"rows": 3}}
    src = ROOT / "capex-efficiency"
    with tempfile.TemporaryDirectory() as tmp:
        folder = pathlib.Path(tmp) / "capex-efficiency"
        shutil.copytree(src / "results", folder / "results")
        shutil.copy(src / "merge_results.py", folder)
        us = folder / "results" / "capex-efficiency_metrics_US_MAJOR.json"
        us.write_text(json.dumps({**json.loads(us.read_text()), "lag_rule": block}))
        code = (folder / "merge_results.py").read_text()
        sys.path.insert(0, str(ROOT))
        with contextlib.redirect_stdout(io.StringIO()):
            exec(compile(code, str(folder / "merge_results.py"), "exec"), {"__file__": str(folder / "merge_results.py"),
                                                                           "__name__": "__main__"})
        nodes = json.loads((folder / "results" / "exchange_comparison.json").read_text())
    others = [k for k, v in nodes.items() if k != "US_MAJOR" and "lag_rule" in v]
    if nodes["US_MAJOR"].get("lag_rule") != block or others:
        return [f"capex-efficiency: lag_rule nodes US_MAJOR {nodes['US_MAJOR'].get('lag_rule')}, others {others}"]
    return []


def main():
    m = load("magic-formula", ["--exit-method", "ltp"])
    calls = []
    m.subprocess.run = lambda cmd, **kw: calls.append(cmd) or type("R", (), {"returncode": 1})()
    current = m.LAG_RULES["version"]
    cases = SAVED + [(current, {"lag_rule": {"version": current}}, False)]
    failures = []
    with tempfile.TemporaryDirectory() as tmp:
        m.RESULTS_DIR = pathlib.Path(tmp)
        for label, extra, rerun in cases:
            calls.clear()
            (m.RESULTS_DIR / "magic_formula_X.json").write_text(
                json.dumps({"portfolio": {"cagr": 0.1}, "exit_method": "ltp", **extra}))
            with contextlib.redirect_stdout(io.StringIO()):
                m.run_exchange("X", ["--exchange", "X"])
            if bool(calls) != rerun:
                failures.append(f"a saved leg under {label}: {'rerun' if calls else 'kept'}, want "
                                f"{'rerun' if rerun else 'kept'}")
        block = {"version": current, "counts": {"rows": 3}}
        with contextlib.redirect_stdout(io.StringIO()):
            m.build_comparison({"X": {"portfolio": {}, "lag_rule": block}, "Y": {"portfolio": {}}})
        nodes = json.loads((m.RESULTS_DIR / "exchange_comparison.json").read_text())["exchanges"]
        if nodes["X"].get("lag_rule") != block or "lag_rule" in nodes["Y"]:
            failures.append(f"comparison lag_rule nodes X {nodes['X'].get('lag_rule')}, Y {nodes['Y'].get('lag_rule')}")
    ic_failures, ic_cases = interest_coverage()
    failures += ic_failures + capex_merge()
    for f in failures:
        print(f"FAIL: {f}")
    if failures:
        sys.exit(1)
    print(f"test_runner_lag_reuse: PASS (magic-formula {len(cases)} saved legs, interest-coverage {ic_cases}, "
          f"both comparisons' lag_rule nodes)")


if __name__ == "__main__":
    main()
