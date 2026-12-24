#!/usr/bin/env python3
"""Offline tests that the repo's cloud runs ask for a size the free plan allows.

Uses a fake client (no key, no network). Verifies:
- run_backtest_cloud() with no size, and examples/projects_example.py, fit the free plan.
- run_backtest_cloud() passes a caller's cpu_count and ram_mb on.
- The example gives its cloud run the caller's API key.
- Every other call that starts a cloud run with a size fits the free plan too.
- Mutants of each are caught.

Usage:
    python scripts/test_cloud_run_size.py
"""

import ast
import contextlib
import io
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

FREE_PLAN = {"cpu_count": 1, "ram_mb": 5 * 1024, "disk_mb": 10 * 1024, "timeout_seconds": 600}
RUN_CALLS = {"run_project", "execute_code", "execute_from_repo", "run_backtest_cloud", "run_screen_cloud"}
# Every size parameter comes after these, so more positional arguments than this may hide one.
MAX_POSITIONAL = {"run_project": 2, "execute_code": 3, "execute_from_repo": 1,
                  "run_backtest_cloud": 4, "run_screen_cloud": 4}
PASSES_SIZES_ON = "cloud_runner.py"
RUNNER = "cloud_runner.py"
EXAMPLE = "examples/projects_example.py"

FAILS = []
CHECKS = 0


def check(ok, msg):
    global CHECKS
    CHECKS += 1
    if not ok:
        FAILS.append(msg)


class FakeClient:
    """Takes any project call and records the uploads and the size of each run."""

    runs = []
    files = {}

    def __init__(self, *args, **kwargs):
        self.api_key = "test-key"

    def list_projects(self, **kwargs):
        return {"projects": [], "totalCount": 0}

    def create_project(self, name, **kwargs):
        return {"id": "p-1", "name": name}

    def upsert_file(self, project_id, path, content):
        FakeClient.files[path] = content
        return {}

    def get_run_files(self, *args):
        return []

    def run_project(self, project_id, **kwargs):
        FakeClient.runs.append(kwargs)
        return {"id": 1, "status": "completed"}


def load(path, swap=None):
    """The module at path, with one text swap applied and the client replaced."""
    text = (ROOT / path).read_text(encoding="utf-8")
    if swap:
        assert text.count(swap[0]) == 1, f"{path}: mutant anchor {swap[0]!r} found {text.count(swap[0])} times"
        text = text.replace(*swap)
    module = {"__name__": "under_test", "__file__": str(ROOT / path)}
    exec(compile(text, path, "exec"), module)
    module["CetaResearch"] = FakeClient
    return module


def size_sent(path, call, swap=None):
    FakeClient.runs, FakeClient.files = [], {}
    module = load(path, swap)
    with contextlib.redirect_stdout(io.StringIO()):
        call(module)
    assert len(FakeClient.runs) == 1, f"{path}: {len(FakeClient.runs)} runs"
    return FakeClient.runs[0]


def over_free(sizes):
    return [k for k, cap in FREE_PLAN.items() if sizes.get(k) is not None and sizes[k] > cap]


def default_run(module):
    module["run_backtest_cloud"]("qarp")


def bigger_run(module):
    module["run_backtest_cloud"]("qarp", cpu_count=4, ram_mb=8192)


def example_run(module):
    module["main"]()


def key_uploaded():
    """Whether the last run's entry script gives the backtest the caller's key."""
    script = FakeClient.files[FakeClient.runs[0]["entry_path"]]
    return "os.environ[\"CR_API_KEY\"] = 'test-key'" in script


def passed_on(sizes):
    return sizes.get("cpu_count") == 4 and sizes.get("ram_mb") == 8192


def scan(path, text):
    """Problems with the sizes the source's cloud run calls send."""
    problems = []
    for call in ast.walk(ast.parse(text)):
        if not isinstance(call, ast.Call):
            continue
        name = getattr(call.func, "attr", getattr(call.func, "id", None))
        if name not in RUN_CALLS:
            continue
        where = f"{path}:{call.lineno} {name}"
        if len(call.args) > MAX_POSITIONAL[name] or any(isinstance(a, ast.Starred) for a in call.args):
            problems.append(f"{where}: name the size arguments")
        for kw in call.keywords:
            if kw.arg is None:
                problems.append(f"{where}: ** may hide a size")
            elif kw.arg in FREE_PLAN:
                if not isinstance(kw.value, ast.Constant):
                    if path != PASSES_SIZES_ON:
                        problems.append(f"{where}: {kw.arg} isn't a plain number")
                elif over_free({kw.arg: kw.value.value}):
                    problems.append(f"{where}: {kw.arg}={kw.value.value} is over the free plan")
    return problems


def check_repo():
    check(not over_free(size_sent(RUNNER, default_run)), "run_backtest_cloud's default is over the free plan")
    check(passed_on(size_sent(RUNNER, bigger_run)), "run_backtest_cloud drops the caller's size")
    check(not over_free(size_sent(EXAMPLE, example_run)), f"{EXAMPLE} is over the free plan")
    check(key_uploaded(), f"{EXAMPLE} gives its cloud run no API key")

    files = subprocess.run(["git", "ls-files", "*.py"], cwd=ROOT, check=True,
                           capture_output=True, text=True).stdout.split("\n")
    for path in filter(None, files):
        for problem in scan(path, (ROOT / path).read_text(encoding="utf-8")):
            check(False, problem)
    check(len(files) > 100, "the scan read too few files")


def check_mutants():
    check(over_free(size_sent(RUNNER, default_run, ("cpu_count=1, ram_mb=4096", "cpu_count=2, ram_mb=4096"))),
          "mutant lived: default of 2 CPUs")
    check(not passed_on(size_sent(RUNNER, bigger_run, ("cpu_count=cpu_count", "cpu_count=1"))),
          "mutant lived: caller's cpu_count dropped")
    check(not passed_on(size_sent(RUNNER, bigger_run, ("ram_mb=ram_mb", "ram_mb=4096"))),
          "mutant lived: caller's ram_mb dropped")
    check(over_free(size_sent(EXAMPLE, example_run, ("cpu_count=1", "cpu_count=2"))),
          "mutant lived: example on 2 CPUs")
    size_sent(EXAMPLE, example_run, ("cr.api_key", "None"))
    check(not key_uploaded(), "mutant lived: example without a key")
    for bad in ("cr.run_project(p, ram_mb=8192)", "cr.execute_code(c, cpu_count=n)",
                "cr.execute_code(c, **size)", "cr.run_project(p, 'run.py', 2)"):
        check(scan("made_up.py", bad), f"mutant lived: {bad}")
    check(not scan("made_up.py", "cr.run_project(p, cpu_count=1, ram_mb=512)"), "the scan refuses a size that fits")


def main():
    check_repo()
    if not FAILS:  # a mutant's anchor is the fixed text
        check_mutants()
    for f in FAILS:
        print("FAIL", f)
    print(f"{CHECKS - len(FAILS)}/{CHECKS} checks passed")
    return 1 if FAILS else 0


if __name__ == "__main__":
    sys.exit(main())
