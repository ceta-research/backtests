#!/usr/bin/env python3
"""Offline tests that the repo's cloud runs ask for a size the free plan allows.

Uses a fake client (no key, no network). Verifies:
- run_backtest_cloud() with no size, and examples/projects_example.py, fit the free plan.
- run_backtest_cloud() sends its time limit, and passes a caller's cpu_count and ram_mb on.
- The example's entry script gives the backtest the caller's API key, and is deleted after the run.
- Every other call that starts a cloud run with a size fits the free plan too.
- Mutants of each are caught.

Usage:
    python scripts/test_cloud_run_size.py
"""

import ast
import contextlib
import io
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

FREE_PLAN = {"cpu_count": 1, "ram_mb": 5 * 1024, "disk_mb": 10 * 1024, "timeout_seconds": 600}
# Each call that starts a run, and how many positional arguments it takes before its first size.
RUN_CALLS = {"run_project": 2, "execute_code": 3, "execute_from_repo": 4,
             "run_backtest_cloud": 4, "run_screen_cloud": 4}
RUNNER = "cloud_runner.py"
EXAMPLE = "examples/projects_example.py"
STUB_BACKTEST = "import json, os, sys\nprint(json.dumps([os.environ.get('CR_API_KEY'), sys.argv]))\n"

FAILS = []
CHECKS = 0


def check(ok, msg):
    global CHECKS
    CHECKS += 1
    if not ok:
        FAILS.append(msg)


class FakeClient:
    """Takes any project call and records the uploads, the deletes and the size of each run."""

    runs = []
    files = {}
    deleted = []
    run_error = None

    def __init__(self, *args, **kwargs):
        self.api_key = "test-key"

    def list_projects(self, **kwargs):
        return {"projects": [], "totalCount": 0}

    def create_project(self, name, **kwargs):
        return {"id": "p-1", "name": name}

    def upsert_file(self, project_id, path, content):
        FakeClient.files[path] = content
        return {}

    def delete_file(self, project_id, path):
        assert FakeClient.runs, f"{path} deleted before the run"
        FakeClient.deleted.append(path)
        return {}

    def get_run_files(self, *args):
        return []

    def run_project(self, project_id, **kwargs):
        FakeClient.runs.append(kwargs)
        if FakeClient.run_error:
            raise FakeClient.run_error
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
    FakeClient.runs, FakeClient.files, FakeClient.deleted = [], {}, []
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


def failing_example_run(module):
    FakeClient.run_error = RuntimeError("the run failed")
    try:
        module["main"]()
    except RuntimeError:
        pass
    finally:
        FakeClient.run_error = None


def key_reaches_backtest():
    """Run the example's uploaded entry script on a stub backtest, which prints what it was given."""
    script = FakeClient.files[FakeClient.runs[0]["entry_path"]]
    env = {k: v for k, v in os.environ.items() if k not in ("CR_API_KEY", "TS_API_KEY")}
    with tempfile.TemporaryDirectory() as folder:
        (Path(folder) / "qarp").mkdir()
        (Path(folder) / "qarp/backtest.py").write_text(STUB_BACKTEST, encoding="utf-8")
        (Path(folder) / "run.py").write_text(script, encoding="utf-8")
        run = subprocess.run([sys.executable, "run.py"], cwd=folder, env=env, capture_output=True, text=True)
    return run.returncode == 0 and json.loads(run.stdout) == ["test-key", ["backtest.py", "--preset", "us"]]


def key_removed():
    return FakeClient.deleted == [FakeClient.runs[0]["entry_path"]]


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
        if len(call.args) > RUN_CALLS[name] or any(isinstance(a, ast.Starred) for a in call.args):
            problems.append(f"{where}: name the size arguments")
        for kw in call.keywords:
            if kw.arg is None:
                problems.append(f"{where}: ** may hide a size")
            elif kw.arg not in FREE_PLAN:
                continue
            elif isinstance(kw.value, ast.Constant):
                if over_free({kw.arg: kw.value.value}):
                    problems.append(f"{where}: {kw.arg}={kw.value.value} is over the free plan")
            elif not (path == RUNNER and isinstance(kw.value, ast.Name) and kw.value.id == kw.arg):
                problems.append(f"{where}: {kw.arg} isn't a plain number")
    return problems


def check_repo():
    sizes = size_sent(RUNNER, default_run)
    check(not over_free(sizes), "run_backtest_cloud's default is over the free plan")
    check(sizes.get("timeout_seconds") == 600, "run_backtest_cloud's default run doesn't send its time limit")
    check(passed_on(size_sent(RUNNER, bigger_run)), "run_backtest_cloud drops the caller's size")
    check(not over_free(size_sent(EXAMPLE, example_run)), f"{EXAMPLE} is over the free plan")
    check(key_reaches_backtest(), f"{EXAMPLE} gives its cloud run no API key")
    check(key_removed(), f"{EXAMPLE} leaves the API key in the project")
    size_sent(EXAMPLE, failing_example_run)
    check(key_removed(), f"{EXAMPLE} leaves the API key in the project when the run fails")

    files = subprocess.run(["git", "ls-files", "*.py"], cwd=ROOT, check=True,
                           capture_output=True, text=True).stdout.split("\n")
    for path in filter(None, files):
        for problem in scan(path, (ROOT / path).read_text(encoding="utf-8")):
            check(False, problem)
    check(len(files) > 100, "the scan read too few files")


def check_mutants():
    check(over_free(size_sent(RUNNER, default_run, ("cpu_count=1, ram_mb=4096", "cpu_count=2, ram_mb=4096"))),
          "mutant lived: default of 2 CPUs")
    no_limit = ("ram_mb=ram_mb,\n        timeout_seconds=timeout_seconds,", "ram_mb=ram_mb,")
    check(size_sent(RUNNER, default_run, no_limit).get("timeout_seconds") != 600, "mutant lived: no time limit sent")
    check(not passed_on(size_sent(RUNNER, bigger_run, ("cpu_count=cpu_count", "cpu_count=1"))),
          "mutant lived: caller's cpu_count dropped")
    check(not passed_on(size_sent(RUNNER, bigger_run, ("ram_mb=ram_mb", "ram_mb=4096"))),
          "mutant lived: caller's ram_mb dropped")
    check(over_free(size_sent(EXAMPLE, example_run, ("cpu_count=1", "cpu_count=2"))),
          "mutant lived: example on 2 CPUs")
    size_sent(EXAMPLE, example_run, ("cr.api_key", "None"))
    check(not key_reaches_backtest(), "mutant lived: example without a key")
    size_sent(EXAMPLE, example_run, ('cr.delete_file(project_id, "run.py")', "pass"))
    check(not key_removed(), "mutant lived: example keeps the key in the project")

    for bad in ("cr.run_project(p, ram_mb=8192)", "cr.run_project(p, disk_mb=20480)",
                "cr.execute_from_repo(u, cpu_count=2)", "cr.execute_code(c, cpu_count=n)",
                "cr.execute_code(c, **size)", "cr.run_project(p, 'run.py', 2)"):
        check(scan("made_up.py", bad), f"mutant lived: {bad}")
    check(scan(RUNNER, "cr.run_project(p, cpu_count=n)"), "mutant lived: another variable in the runner")
    check(not scan(RUNNER, "cr.run_project(p, cpu_count=cpu_count)"), "the scan refuses the runner's pass-through")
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
