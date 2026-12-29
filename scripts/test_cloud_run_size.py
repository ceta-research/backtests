#!/usr/bin/env python3
"""Offline tests that the repo's cloud runs ask for a size the free plan allows.

Uses a fake client (no key, no network). Verifies:
- run_backtest_cloud() and run_screen_cloud() with no size, and examples/projects_example.py, fit the free plan.
- run_backtest_cloud() sends its time limit, and passes a caller's cpu_count and ram_mb on.
- run_backtest_cloud()'s and the example's entry scripts give the backtest the client's API key and base URL, and its
  arguments.
- The example deletes its project after the run or a failed upload. A delete that fails keeps the run's outcome and
  exits non-zero.
- The example lists the run's output files before the delete.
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

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

FREE_PLAN = {"cpu_count": 1, "ram_mb": 5 * 1024, "disk_mb": 10 * 1024, "timeout_seconds": 600}
# Each call that starts a run, and how many positional arguments it takes before its first size.
RUN_CALLS = {"run_project": 2, "execute_code": 3, "execute_from_repo": 4,
             "run_backtest_cloud": 4, "run_screen_cloud": 4}
RUNNER = "cloud_runner.py"
EXAMPLE = "examples/projects_example.py"
STUB_BACKTEST = "import json, os, sys\nprint(json.dumps([os.environ.get('CR_API_KEY'), os.environ.get('CR_BASE_URL'), sys.argv]))\n"

FAILS = []
CHECKS = 0


def check(ok, msg):
    global CHECKS
    CHECKS += 1
    if not ok:
        FAILS.append(msg)


class ClosedAt(io.StringIO):
    """Output that closes at the print holding text."""

    def __init__(self, text):
        super().__init__()
        self.text = text

    def write(self, s):
        if self.text in s:
            raise BrokenPipeError("output closed")
        return super().write(s)


class FakeClient:
    """Takes any project call and records the uploads, the deletes and the size of each run."""

    runs = []
    files = {}
    deleted = []
    outputs = []
    run_error = upload_error = delete_error = None

    def __init__(self, *args, **kwargs):
        self.api_key, self.base_url = "test-key", "test-url"

    def list_projects(self, **kwargs):
        return {"projects": [], "totalCount": 0}

    def create_project(self, name, **kwargs):
        return {"id": "p-1", "name": name}

    def upsert_file(self, project_id, path, content):
        FakeClient.files[path] = content
        if FakeClient.upload_error and path == "run.py":
            raise FakeClient.upload_error
        return {}

    def delete_project(self, project_id):
        FakeClient.deleted.append(project_id)
        if FakeClient.delete_error:
            raise FakeClient.delete_error

    def get_run_files(self, project_id, run_id):
        assert project_id not in FakeClient.deleted, "output files read after the project's delete"
        return {"files": FakeClient.outputs}

    def run_project(self, project_id, **kwargs):
        assert project_id not in FakeClient.deleted, "project deleted before the run"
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
    module["run_backtest_cloud"]("qarp", "--preset us")


def bigger_run(module):
    module["run_backtest_cloud"]("qarp", cpu_count=4, ram_mb=8192)


def example_run(module):
    module["main"]()


def screen_run(module):
    module["run_screen_cloud"]("qarp")


def example_with(swap=None, out=None, **errors):
    """What the example raised, printed and warned, with the client failing as errors says."""
    FakeClient.runs, FakeClient.files, FakeClient.deleted = [], {}, []
    module = load(EXAMPLE, swap)
    out, err, raised = out or io.StringIO(), io.StringIO(), None
    for name, text in errors.items():
        setattr(FakeClient, name, RuntimeError(text))
    try:
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            module["main"]()
    except (Exception, SystemExit) as e:
        raised = e
    finally:
        FakeClient.run_error = FakeClient.upload_error = FakeClient.delete_error = None
    return raised, out.getvalue(), err.getvalue()


def upload_cleaned_up(swap=None):
    raised, _, _ = example_with(swap, upload_error="no reply to the upload")
    return str(raised) == "no reply to the upload" and key_removed()


def outputs_listed(swap=None):
    FakeClient.outputs = [{"name": "book.csv", "sizeBytes": 9}, {"name": "legs.csv", "sizeBytes": 9}]
    _, some, _ = example_with(swap)
    FakeClient.outputs = []
    raised, none, _ = example_with(swap)
    return "Output files: 2\n  book.csv\n  legs.csv" in some and raised is None and "Output files" not in none


def closed_output_cleaned_up(text, swap=None):
    """Output that closes at the print holding text still ends in one delete, with no word of a failed one."""
    raised, _, err = example_with(swap, out=ClosedAt(text))
    return isinstance(raised, BrokenPipeError) and key_removed() and not err


def run_error_kept(swap=None):
    """A run that fails while the output closes still raises the run's own error, after one delete."""
    raised, _, err = example_with(swap, out=ClosedAt("Deleted project"), run_error="the run failed")
    return str(raised) == "the run failed" and key_removed() and not err


def failed_delete_told(swap=None):
    """A delete that fails keeps the run's result or error, names the project and exits non-zero."""
    raised, out, err = example_with(swap, delete_error="no reply to the delete")
    kept_result = isinstance(raised, SystemExit) and raised.code == 1 and "Status: completed" in out and "p-1" in err
    raised, _, err = example_with(swap, delete_error="no reply to the delete", run_error="the run failed")
    return kept_result and str(raised) == "the run failed" and "p-1" in err


def key_reaches_backtest():
    """Run the uploaded entry script on a stub backtest, which prints what it was given."""
    script = FakeClient.files[FakeClient.runs[0]["entry_path"]]
    env = {k: v for k, v in os.environ.items() if not k.startswith(("CR_", "TS_"))}
    with tempfile.TemporaryDirectory() as folder:
        (Path(folder) / "qarp").mkdir()
        (Path(folder) / "qarp/backtest.py").write_text(STUB_BACKTEST, encoding="utf-8")
        (Path(folder) / "run.py").write_text(script, encoding="utf-8")
        run = subprocess.run([sys.executable, "run.py"], cwd=folder, env=env, capture_output=True, text=True)
    return run.returncode == 0 and json.loads(run.stdout) == ["test-key", "test-url", ["backtest.py", "--preset", "us"]]


def key_removed():
    return FakeClient.deleted == ["p-1"]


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
    check(key_reaches_backtest(), "run_backtest_cloud's entry script lacks the client's key or base URL, or the arguments")
    check(passed_on(size_sent(RUNNER, bigger_run)), "run_backtest_cloud drops the caller's size")
    check(not over_free(size_sent(EXAMPLE, example_run)), f"{EXAMPLE} is over the free plan")
    check(key_reaches_backtest(), f"{EXAMPLE} gives its cloud run no API key")
    missing = set(load(RUNNER)["_with_imports"]("qarp/backtest.py")) - set(FakeClient.files)
    check(not missing, f"{EXAMPLE} uploads no {sorted(missing)}, which its backtest imports")
    check(key_removed(), f"{EXAMPLE} leaves the API key in the project")
    example_with(run_error="the run failed")
    check(key_removed(), f"{EXAMPLE} leaves the API key in the project when the run fails")
    check(upload_cleaned_up(), f"{EXAMPLE} leaves the API key in the project when the upload gets no reply")
    check(closed_output_cleaned_up("Project created"), f"{EXAMPLE} leaves its project when the first print fails")
    check(closed_output_cleaned_up("Deleted project"), f"{EXAMPLE} calls a delete that worked a failed one")
    check(run_error_kept(), f"{EXAMPLE} hides the run's error behind a failed print")
    check(outputs_listed(), f"{EXAMPLE} miscounts the run's output files")
    check(failed_delete_told(), f"{EXAMPLE} hides the run's outcome or the key left behind when the delete fails")
    sizes = size_sent(RUNNER, screen_run)
    check(sizes.get("timeout_seconds") and not over_free(sizes), "run_screen_cloud's default is over the free plan")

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
    unset = "_make_wrapper(entry_script, args_list, cr.api_key, cr.base_url)"
    for lost in ("api_key", "base_url"):
        size_sent(RUNNER, default_run, (unset, unset.replace(f"cr.{lost}", lost)))
        check(not key_reaches_backtest(), f"mutant lived: the caller's {lost} option in place of the client's")
    size_sent(RUNNER, default_run, ("args_list = args_str.split() if args_str else []", "args_list = []"))
    check(not key_reaches_backtest(), "mutant lived: the backtest's arguments dropped")
    check(over_free(size_sent(EXAMPLE, example_run, ("cpu_count=1", "cpu_count=2"))),
          "mutant lived: example on 2 CPUs")
    size_sent(EXAMPLE, example_run, ("cr.api_key", "None"))
    check(not key_reaches_backtest(), "mutant lived: example without a key")
    size_sent(EXAMPLE, example_run, ("cr.delete_project(project_id)", "pass"))
    check(not key_removed(), "mutant lived: example keeps the key in the project")
    late = ("    finally:\n", "    except ValueError:\n        pass\n    else:\n")
    check(not upload_cleaned_up(late), "mutant lived: example keeps the key after a failed upload")
    created = '        print(f"  Project created: {project[\'name\']} ({project_id})")\n'
    check(not closed_output_cleaned_up("Project created", ("    try:\n" + created, created[4:] + "    try:\n")),
          "mutant lived: example prints before its cleanup starts")
    delete, told = "            cr.delete_project(project_id)\n", '            print(f"\\nDeleted project {project_id}")\n'
    check(not closed_output_cleaned_up("Deleted project", (delete, delete + told)),
          "mutant lived: example takes a failed print for a failed delete")
    warned = "                  file=sys.stderr)\n"
    check(not run_error_kept((warned, warned + "        else:\n" + told)), "mutant lived: a failed print hides the run's error")
    check(not outputs_listed(('(project_id, run_id)["files"]', "(project_id, run_id)")),
          "mutant lived: example counts the reply, not its files")
    check(not failed_delete_told(("            key_left = True", "            raise")),
          "mutant lived: a failed delete hides the run's outcome")
    check(not failed_delete_told(("        sys.exit(1)", "        pass")), "mutant lived: a key left behind exits 0")
    check(over_free(size_sent(RUNNER, screen_run, ("timeout_seconds=120", "timeout_seconds=601"))),
          "mutant lived: a screen's default over the time limit")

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
