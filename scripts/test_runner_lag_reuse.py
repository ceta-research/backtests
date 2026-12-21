#!/usr/bin/env python3
"""Offline check that magic-formula's runner keeps a saved leg only under the current lag rule (no network).

run_exchange reruns a leg whose saved file has no lag_rule block (the 45-day results) or another rule's, and
skips one written under its backtest's LAG_RULES with the same exit method; build_comparison carries each
leg's lag_rule block into its node. The backtest is never started: subprocess.run is replaced by a recorder.
interest-coverage's resume test is data_utils.reusable, which scripts/test_lag_rule.py checks.

Usage:
    python scripts/test_runner_lag_reuse.py
"""
import contextlib
import importlib.util
import io
import json
import pathlib
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
TOPIC = ROOT / "magic-formula"


def load():
    """magic-formula/run_all_exchanges.py, with its own backtest.py as `backtest`, and the exit method ltp."""
    sys.path[:0] = [str(ROOT), str(TOPIC)]
    sys.modules.pop("backtest", None)
    argv, sys.argv = sys.argv, [sys.argv[0], "--exit-method", "ltp"]
    try:
        spec = importlib.util.spec_from_file_location("mf_runner", TOPIC / "run_all_exchanges.py")
        m = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(m)
    finally:
        sys.argv = argv
        sys.modules.pop("backtest", None)
    return m


def main():
    m = load()
    calls = []
    m.subprocess.run = lambda cmd, **kw: calls.append(cmd) or type("R", (), {"returncode": 1})()
    current = m.LAG_RULES["version"]
    cases = [("no lag_rule block", {}, True), ("lr-1", {"lag_rule": {"version": "lr-1"}}, True),
             (current, {"lag_rule": {"version": current}}, False)]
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
    for f in failures:
        print(f"FAIL: {f}")
    if failures:
        sys.exit(1)
    print(f"test_runner_lag_reuse: PASS ({len(cases)} saved legs, the comparison's lag_rule nodes)")


if __name__ == "__main__":
    main()
