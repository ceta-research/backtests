#!/usr/bin/env python3
"""Offline tests that every screen offering --cloud runs in the cloud, through cloud_runner's one route.

Uses a fake client (no key, no network). The screens are every <topic>/screen.py whose text names --cloud.
Verifies:
- Each one, run with --cloud, starts one project run on one CPU and 512 MB, for 600 s through run_this_screen and
  120 s through run_screen_cloud, with its other arguments passed on in order, prints what the run printed and
  queries nothing here. Through run_this_screen an argument with a space in it arrives whole.
- Each one starts from its uploaded files alone: they are written to an empty folder, and the run's entry script
  prints the screen's --help there in a child process, with no key.
- The upload follows plain and from imports, through other modules and inside functions, on a made-up repo too
  (MADE_UP), and never holds cloud_runner.py, so a cloud run can't start another.
- run_this_screen exits 1 and shows the run's stderr and the platform's reason when the run failed or its script
  exited non-zero.
- The caller's --api-key and --base-url reach the client, and the entry script sets the client's own, from an option or
  the environment, for the run.
- --cloud cut short, as argparse allows, isn't passed on.
- Mutants of each are caught.

Usage:
    python scripts/test_cloud_screens.py
"""

import contextlib
import io
import os
import subprocess
import sys
import tempfile
import types
from pathlib import Path

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import cr_client

RUNNER = "cloud_runner.py"
ENTRY = "_run_screen.py"
OFFERED = 51                                 # the screens that name --cloud: lower it when one moves to screens.py
STDOUT = "what the cloud run printed"
STDERR = "what the cloud run warned"
REASON = "why the run died outside the script"
DONE = {"status": "completed", "exitCode": 0, "stdout": STDOUT, "stderr": ""}
TICKERS = {"etf-overlap": ["SPY", "QQQ"]}     # the arguments a screen can't start without
VIA_UTILS = "post-earnings-dip"               # imports data_utils, which alone imports metrics, inside functions
ROUTE = "run_this_screen("
# A repo whose topic/screen.py uploads itself, a to f and nothing else
MADE_UP = {
    "topic/screen.py": "import os, a\nimport b as g, c.d\nfrom . import h\nfrom .h import x\n"
                       "def f():\n    from d import h\n",
    "a.py": "", "b.py": "try:\n    import e\nexcept ImportError:\n    import missing\n", "c.py": "",
    "d.py": "import a\n", "e.py": "from f import a, h\n", "f.py": "import b, cloud_runner\n", "g.py": "", "h.py": "",
    "cloud_runner.py": "import g\n",
}


def read(path):
    return (ROOT / path).read_text(encoding="utf-8")


def cloud_topics():
    return sorted(p.parent.name for p in ROOT.glob("*/screen.py") if "--cloud" in p.read_text(encoding="utf-8"))


class FakeClient:
    """Takes the project calls and records them; any other call on it is a failure."""

    made, runs, files, result = [], [], {}, DONE

    def __init__(self, api_key=None, base_url=None):
        FakeClient.made.append((api_key, base_url))
        self.api_key, self.base_url = api_key or "test-key", base_url or "test-url"

    def __getattr__(self, name):
        raise AssertionError(f"called {name}()")

    def list_projects(self, **_kw):
        return {"projects": []}

    def create_project(self, name, **_kw):
        return {"id": "p-1", "name": name}

    def upsert_file(self, _project_id, path, content):
        FakeClient.files[path] = content

    def run_project(self, _project_id, **kwargs):
        FakeClient.runs.append(kwargs)
        return FakeClient.result


@contextlib.contextmanager
def fake_cloud(runner_src, result=DONE):
    """cloud_runner built from runner_src, on the fake client, importable by the screens."""
    FakeClient.made, FakeClient.runs, FakeClient.files, FakeClient.result = [], [], {}, result
    real, path = cr_client.CetaResearch, list(sys.path)
    runner = types.ModuleType("cloud_runner")
    runner.__file__ = str(ROOT / RUNNER)
    cr_client.CetaResearch = FakeClient
    try:
        exec(compile(runner_src, RUNNER, "exec"), runner.__dict__)
        sys.modules["cloud_runner"] = runner
        yield runner
    finally:
        cr_client.CetaResearch = real
        sys.modules.pop("cloud_runner", None)
        sys.path[:] = path


def run_screen(topic, args, runner_src, screen_src=None, result=DONE):
    """topic's screen.py run with args: (its exit code or what it raised, stdout, stderr)."""
    path = f"{topic}/screen.py"
    module, argv = {"__name__": "under_test", "__file__": str(ROOT / path)}, sys.argv
    out, err, code = io.StringIO(), io.StringIO(), 0
    with fake_cloud(runner_src, result), contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        sys.argv = ["screen.py", *args]
        try:
            exec(compile(screen_src or read(path), path, "exec"), module)
            module["main"]()
        except SystemExit as e:
            code = e.code or 0
        except Exception as e:
            code = f"{type(e).__name__}: {e}"
        finally:
            sys.argv = argv
    return code, out.getvalue(), err.getvalue()


def sent_argv():
    """The sys.argv the uploaded entry script gives the screen."""
    lines = [ln for ln in FakeClient.files.get(ENTRY, "").splitlines() if ln.startswith("sys.argv = ")]
    argv = types.SimpleNamespace(argv=None)
    if lines:
        exec(lines[0], {"sys": argv})
    return argv.argv


def route_failures(topic, runner_src, screen_src=None):
    routed = ROUTE in (screen_src or read(f"{topic}/screen.py"))
    args = TICKERS.get(topic, []) + ["--api-key=k"] + (["--base-url=a b"] if routed else [])
    size = {"cpu_count": 1, "ram_mb": 512, "timeout_seconds": 600 if routed else 120}
    code, out, _ = run_screen(topic, ["--cloud", *args], runner_src, screen_src)
    f = []
    if code:
        f.append(f"{topic} --cloud ended {code!r}")
    if [{k: v for k, v in run.items() if k != "verbose"} for run in FakeClient.runs] != [{"entry_path": ENTRY, **size}]:
        f.append(f"{topic} --cloud started {FakeClient.runs}")
    if sent_argv() != ["screen.py", *args]:
        f.append(f"{topic} --cloud passed on {sent_argv()}, want {args}")
    if f"{topic}/screen.py" not in FakeClient.files:
        f.append(f"{topic} --cloud uploaded another screen: {sorted(FakeClient.files)}")
    if STDOUT not in out:
        f.append(f"{topic} --cloud didn't print the run's stdout")
    return f


def start_failures(topic, runner_src):
    """The uploaded files alone, in an empty folder, print the screen's --help."""
    with fake_cloud(runner_src) as runner:
        runner.run_screen_cloud(topic, "--help")
    if RUNNER in FakeClient.files:
        return [f"{topic}: {RUNNER} uploaded, so the cloud run can start another"]
    env = {k: v for k, v in os.environ.items() if not k.startswith(("PYTHON", "CR_", "TS_"))}
    with tempfile.TemporaryDirectory() as folder:
        for path, content in FakeClient.files.items():
            target = Path(folder) / path
            target.parent.mkdir(exist_ok=True)
            target.write_text(content, encoding="utf-8")
        run = subprocess.run([sys.executable, ENTRY], cwd=folder, env=env, capture_output=True, text=True)
    if run.returncode or "usage: screen.py" not in run.stdout:
        return [f"{topic}: its uploaded files exit {run.returncode}: {run.stderr.strip().splitlines()[-1:]}"]
    return []


def import_failures(runner_src):
    """VIA_UTILS' upload holds data_utils.py and the modules only data_utils.py and its own imports name."""
    with fake_cloud(runner_src) as runner:
        runner.run_screen_cloud(VIA_UTILS)
    want = {f"{VIA_UTILS}/screen.py", "cr_client.py", "cli_utils.py", "data_utils.py", "metrics.py",
            "known_defects.py", "known_defect_ranges.py", ENTRY}
    f = [] if set(FakeClient.files) == want else [f"{VIA_UTILS} uploaded {sorted(FakeClient.files)}"]
    with tempfile.TemporaryDirectory() as folder, fake_cloud(runner_src) as runner:
        (Path(folder) / "topic").mkdir()
        for path, content in MADE_UP.items():
            (Path(folder) / path).write_text(content, encoding="utf-8")
        runner.REPO_ROOT = folder
        got = runner._with_imports("topic/screen.py")
    return f + ([] if got == [*(f"{m}.py" for m in "abcdef"), "topic/screen.py"] else [f"the made-up repo gave {got}"])


def outcome_failures(runner_src):
    """run_this_screen's exit code and output for each way a run can end."""
    f = []
    for result, want in (({**DONE, "stderr": STDERR}, 0),
                         ({k: v for k, v in DONE.items() if k != "exitCode"}, 0),
                         ({**DONE, "exitCode": None}, 0),
                         ({**DONE, "status": "failed", "stderr": STDERR}, 1),
                         ({**DONE, "exitCode": 1, "stderr": STDERR}, 1),
                         ({**DONE, "status": "failed", "stdout": None, "errorMessage": REASON}, 1),
                         ({"status": "wait_timed_out", "stdout": None, "stderr": None, "errorMessage": None}, 1)):
        code, out, err = run_screen("garp", ["--cloud"], runner_src, result=result)
        if code != want:
            f.append(f"a run that ended {result} exited {code!r}, want {want}")
        if (result["stdout"] or "") not in out or "None" in out:
            f.append(f"a run that ended {result} printed {out!r}")
        if (result.get("stderr") or "") not in err or "None" in err:
            f.append(f"a run that ended {result} warned {err!r}")
        if want and result["status"] not in err:
            f.append(f"a run that ended {result} doesn't name its status")
        if (result.get("errorMessage") or "") not in err:
            f.append(f"a run that ended {result} doesn't say why")
    return f


def client_failures(runner_src):
    run_screen("garp", ["--cloud", "--api-key", "k", "--base-url", "u"], runner_src)
    f = [] if FakeClient.made == [("k", "u")] else [f"the client was made with {FakeClient.made}"]
    for args, want in ((["--api-key", "k", "--base-url", "u"], ("k", "u")), ([], ("test-key", "test-url"))):
        run_screen("garp", ["--cloud", *args], runner_src)
        got = types.SimpleNamespace(environ={})
        setup = FakeClient.files[ENTRY].replace("import sys, os\n", "").split("sys.path")[0]
        exec(setup, {"os": got})
        if (got.environ.get("CR_API_KEY"), got.environ.get("CR_BASE_URL")) != want:
            f.append(f"the entry script sets {got.environ}, want {want}")
    return f


def short_flag_failures(runner_src):
    """--cloud cut short, which argparse takes too, isn't passed on; an argument that only starts like it is."""
    f = []
    for flag in ("--c", "--clo", "--clou"):
        code, _, _ = run_screen("garp", [flag, "--output=--clo"], runner_src)
        if code or sent_argv() != ["screen.py", "--output=--clo"]:
            f.append(f"{flag} ended {code!r} and passed on {sent_argv()}")
    return f


# A wrong way to run in the cloud: (the line in place of garp's call, the text its failure has to hold)
SCREEN_MUTANTS = {
    "run_backtest_cloud": ('from cloud_runner import run_backtest_cloud as run; run("garp/screen")', "'_run.py'"),
    "a shell line sent to execute_code": ('CetaResearch().execute_code("python3 garp/screen.py")',
                                          "called execute_code"),
    "another topic's screen": ('run_this_screen("qarp", args)', "uploaded another screen"),
}


def screen_mutant_survivors(runner_src):
    """The SCREEN_MUTANTS that garp's screen passes with, or fails with for another reason."""
    src = read("garp/screen.py")
    lines = [ln for ln in src.splitlines() if ROUTE in ln]
    assert len(lines) == 1, f"garp calls {ROUTE} {len(lines)} times"
    indent = lines[0][:-len(lines[0].lstrip())]
    mutants = {name: (src.replace(lines[0], indent + wrong), why) for name, (wrong, why) in SCREEN_MUTANTS.items()}
    mutants["the flag ignored"] = (src.replace("if args.cloud:", "if False:"), "called query")
    return [f"garp: {name}" for name, (text, why) in mutants.items()
            if why not in str(route_failures("garp", runner_src, text))]


# A fault in cloud_runner.py: (its text, what replaces it, the text the failure has to hold)
RUNNER_MUTANTS = {
    "only the screen uploaded": ("files = _with_imports(screen_path)", "files = [screen_path]", "its uploaded files"),
    "a fixed list uploaded": ("files = _with_imports(screen_path)",
                              'files = ["cr_client.py", "cli_utils.py", "data_utils.py", screen_path]', "uploaded ["),
    "from imports not followed": ("modules = [node.module]", "continue", "its uploaded files"),
    "plain imports not followed": ("modules = [alias.name for alias in node.names]", "continue", "the made-up repo"),
    "a plain import's first name alone": ("for alias in node.names]", "for alias in node.names[:1]]",
                                          "the made-up repo"),
    "an alias read for the module": ("[alias.name for", "[alias.asname or alias.name for", "the made-up repo"),
    "relative imports followed": ("isinstance(node, ast.ImportFrom) and not node.level",
                                  "isinstance(node, ast.ImportFrom) and node.module", "the made-up repo"),
    "imports followed one level only": ("pending.append(filename)", "files.add(filename)", f"{VIA_UTILS} uploaded"),
    "imports inside functions not followed": ("ast.walk(ast.parse(_read_file(current), filename=current))",
                                              "ast.parse(_read_file(current)).body", f"{VIA_UTILS} uploaded"),
    "cloud_runner.py uploaded": (' or current == "cloud_runner.py"', "", "can start another"),
    "a list of arguments split on spaces": ("args_list = args_str.split() if isinstance(args_str, str) else",
                                            'args_list = " ".join(args_str).split() if args_str else', "passed on"),
    "--cloud passed on": (" if arg not in cloud_flags]", "]", "passed on"),
    "--cloud cut short passed on": ("if arg not in cloud_flags]", 'if arg != "--cloud"]', "--clo ended"),
    "the run's base URL not set": ('os.environ["CR_BASE_URL"] = {base_url!r}\n', "", "the entry script sets"),
    "the run's key not set": ('os.environ["CR_API_KEY"] = {api_key!r}\n', "", "the entry script sets"),
    "the run given 120 seconds": ("timeout_seconds=600,\n        verbose=True", "verbose=True", "started"),
    "the stdout dropped": ('print(result.get("stdout") or "", end="")', "pass", "didn't print"),
    "a missing stdout printed": ('result.get("stdout") or ""', 'result.get("stdout")', "'errorMessage': None} printed"),
    "the stderr dropped": ('print(result["stderr"], file=sys.stderr)', "pass", "warned ''"),
    "a failed status passed": ('status != "completed" or ', "", "ended {'status': 'failed'"),
    "a failed exit code passed": (" or exit_code not in (None, 0)", "", "'exitCode': 1"),
    "no exit code failed": ("not in (None, 0)", "!= 0", "'exitCode': None"),
    "the failure's status not named": ("Cloud run failed: {status}", "Cloud run failed", "doesn't name its status"),
    "the failure's reason dropped": ("{status}{detail}{reason}", "{status}{detail}", "doesn't say why"),
    "a missing reason printed": (' if result.get("errorMessage") else ""', "", "'errorMessage': None} warned"),
    "the caller's key dropped": ("api_key=args.api_key", "api_key=None", "client was made with"),
    "the caller's base URL dropped": ("base_url=args.base_url", "base_url=None", "client was made with"),
}


def runner_failures(runner_src, topics):
    return [x for t in topics for x in route_failures(t, runner_src) + start_failures(t, runner_src)] + (
        import_failures(runner_src) + outcome_failures(runner_src) + client_failures(runner_src)
        + short_flag_failures(runner_src))


def runner_mutant_survivors(runner_src):
    """The RUNNER_MUTANTS that VIA_UTILS' screen and the other checks pass with, or fail with for another reason."""
    f = []
    for name, (right, wrong, why) in RUNNER_MUTANTS.items():
        assert runner_src.count(right) == 1, f"{name}: its anchor is in {RUNNER} {runner_src.count(right)} times"
        if not any(why in x for x in runner_failures(runner_src.replace(right, wrong), [VIA_UTILS])):
            f.append(f"{RUNNER}: {name}")
    return f


def main():
    topics, runner = cloud_topics(), read(RUNNER)
    fails = [] if len(topics) >= OFFERED else [f"{len(topics)} screens name --cloud, {OFFERED} did"]
    fails += runner_failures(runner, topics)
    if not fails:
        fails = [f"mutant survived: {m}" for m in screen_mutant_survivors(runner) + runner_mutant_survivors(runner)]
    if fails:
        print(f"test_cloud_screens: FAIL ({len(fails)})", *fails, sep="\n  ")
        sys.exit(1)
    print(f"test_cloud_screens: PASS ({len(topics)} screens, {len(SCREEN_MUTANTS) + 1 + len(RUNNER_MUTANTS)} "
          "mutants caught)")


if __name__ == "__main__":
    main()
