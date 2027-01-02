#!/usr/bin/env python3
"""Offline check that a fresh install runs every script's --help (no network, no key).

requirements.txt names each third-party module a tracked .py imports, and nothing else (the package test's setuptools
stays out: a cloud project refuses a requirements.txt that lists it), and pairs-cointegration's statistics, which turn
any error into "no pair", work on the installed ones. --help on every backtest.py, screen.py
and run_all_exchanges.py, and on every other script that uses argparse, exits 0, prints its usage first and makes no
file or folder, with no API key set. The scripts run from a temp copy of the tracked .py files, so one that runs in
place of helping can't touch the committed results. A script with no parser isn't covered: most generate_charts.py,
which take no option, and the tools in scripts/ that read sys.argv themselves.

The four runners that pass unknown arguments by (RUNNERS) run with their backtest.py swapped for a stand-in that
records its command line: --help starts none, and a run hands every market its --exit-method.

Every mutant must trip a check.

Usage:
    python scripts/test_fresh_install.py
"""
import ast
import importlib.util
import os
import pathlib
import re
import shutil
import signal
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

ROOT = pathlib.Path(__file__).resolve().parent.parent
ENTRY = {"backtest.py", "screen.py", "run_all_exchanges.py"}
RUNNERS = ["low-pe", "magic-formula", "piotroski", "qarp"]
STARTED = "started.txt"
STAND_IN = f"""import pathlib, sys
LAG_RULES = None
if __name__ == "__main__":
    with open(pathlib.Path(__file__).resolve().parent.parent / "{STARTED}", "a") as f:
        print(*sys.argv[1:], file=f)
"""
TIMEOUT = 120
TEST_ONLY = ("scripts/test_cr_client_package.py", "setuptools")
TRACKED = subprocess.run(["git", "ls-files", "*.py"], cwd=ROOT, capture_output=True, text=True, check=True).stdout.split()
SOURCES = {p: (ROOT / p).read_text(encoding="utf-8") for p in TRACKED}
REQUIREMENTS = (ROOT / "requirements.txt").read_text(encoding="utf-8")


def check(ok, msg):
    if not ok:
        print("FAIL:", msg)
        sys.exit(1)


# ---------------------------------------------------------------- requirements.txt

def third_party(sources):
    """{module: a file importing it}, for each import not the standard library's, the repo's own or TEST_ONLY."""
    own = {part for p in sources for part in (pathlib.Path(p).stem, p.split("/")[0])}
    found = {}
    for path, src in sources.items():
        for node in ast.walk(ast.parse(src)):
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and not node.level:
                names = [node.module]
            else:
                continue
            for top in (n.split(".")[0] for n in names):
                if top not in sys.stdlib_module_names and top not in own and (path, top) != TEST_ONLY:
                    found.setdefault(top, path)
    return found


USED = third_party(SOURCES)


def requirement(line):
    m = re.match(r"\s*([A-Za-z0-9._-]+)", line)
    return m and m.group(1).lower()


def requirement_failures(text):
    listed = {requirement(line) for line in text.splitlines()} - {None}
    return ([f"{USED[m]} imports {m}, which requirements.txt lacks" for m in sorted(USED.keys() - listed)]
            + [f"requirements.txt lists {m}, which nothing imports" for m in sorted(listed - USED.keys())])


def cointegration_failures(break_coint=False):
    """pairs-cointegration's own statistics on a pair whose spread reverts: it turns any error into None."""
    spec = importlib.util.spec_from_file_location("pairs_cointegration", ROOT / "pairs-cointegration" / "backtest.py")
    topic = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(topic)
    if break_coint:
        topic.coint = None
    rng = topic.np.random.default_rng(1)
    other = 100 + topic.np.cumsum(rng.normal(size=600))
    spread = topic.np.zeros(600)
    for i in range(1, 600):
        spread[i] = 0.9 * spread[i - 1] + rng.normal()
    stats = topic.test_cointegration(1.5 * other + spread, other)
    return [] if topic.passes_filters(stats) else [f"a cointegrated pair fails pairs-cointegration's filters: {stats}"]


# ---------------------------------------------------------------- --help

def is_script(path):
    name, src = pathlib.Path(path).name, SOURCES[path]
    if name.startswith("test_"):
        return False
    return ("__main__" in src and (name in ENTRY or "argparse" in src)
            or re.search(r"^\S.*\.parse_args\(", src, re.M) is not None)


def copy_tree(folder):
    for path in TRACKED:
        (folder / path).parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(ROOT / path, folder / path)


def files(folder):
    """{path: modified time}, a folder's as None: writing inside one moves its time."""
    return {p.relative_to(folder).as_posix(): None if p.is_dir() else p.stat().st_mtime_ns for p in folder.rglob("*")}


def run_script(folder, path, *args):
    """(exit code, stdout, stderr) of one script with no API key; on a timeout everything it started is killed."""
    env = {k: v for k, v in os.environ.items() if not k.startswith(("CR_", "TS_"))}
    env |= {"NO_COLOR": "1", "PYTHONDONTWRITEBYTECODE": "1"}
    with subprocess.Popen([sys.executable, path, *args], cwd=folder, env=env, stdin=subprocess.DEVNULL, text=True,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, start_new_session=True) as proc:
        try:
            out, err = proc.communicate(timeout=TIMEOUT)
        except subprocess.TimeoutExpired:
            os.killpg(proc.pid, signal.SIGKILL)
            return None, "", f"still ran after {TIMEOUT} s"
    return proc.returncode, out, err


def help_failure(folder, path):
    code, out, err = run_script(folder, path, "--help")
    if code != 0:
        return f"{path} --help exits {code}: {err.strip()[-600:]}"
    if not out.startswith("usage: "):
        return f"{path} --help prints no usage first: {out[:80]!r}"
    return None


def help_failures(folder, paths):
    before = files(folder)
    with ThreadPoolExecutor(min(8, os.cpu_count() or 1)) as pool:
        fails = [f for f in pool.map(lambda p: help_failure(folder, p), paths) if f]
    after = files(folder)
    return fails + [f"--help wrote or removed {p}" for p in sorted(before.keys() | after.keys())
                    if after.get(p, "gone") != before.get(p, "gone")]


def runner_failures(folder, topic):
    """--help starts no market; a run hands each its exit method, ignores an unknown argument and keeps --verbose."""
    log, path = folder / STARTED, f"{topic}/run_all_exchanges.py"
    fails = help_failures(folder, [path])
    log.unlink(missing_ok=True)
    code, _, err = run_script(folder, path, "--exit-method", "drop", "--no-such-flag", "-v")
    started = log.read_text().splitlines() if log.exists() else []
    log.unlink(missing_ok=True)
    if code != 0 or len(started) < 10:
        fails.append(f"{path} exits {code} after {len(started)} markets: {err.strip()[-300:]}")
    return fails + [f"{path} starts a market with {line!r}" for line in started
                    if "--exit-method drop" not in line or "--verbose" not in line]


CLIENT = "    client = CetaResearch()\n"
HELP_MUTANTS = {
    "gap-up-scalp asks for its key before it parses": (
        "gap-up-scalp/backtest.py", '\nif __name__ == "__main__":\n', '\nif __name__ == "__main__":\n' + CLIENT,
        "No API key provided"),
    "low-pe's runner makes its results folder before it parses": (
        "low-pe/run_all_exchanges.py", '"results"\n', '"results"\nRESULTS_DIR.mkdir(exist_ok=True)\n',
        "--help wrote or removed low-pe/results"),
    "a bare % in a help string": (
        "graham-timing/screen.py", 'help="Max stocks to return', 'help="Top 5% of stocks to return',
        "graham-timing/screen.py --help exits 1"),
}
NO_HELP = ("argparse.ArgumentParser(", "argparse.ArgumentParser(add_help=False, ")
RUNNER_MUTANTS = {
    **{f"{t}'s runner has no --help": (t, *NO_HELP, f"--help wrote or removed {STARTED}") for t in RUNNERS},
    "qarp's runner refuses an unknown argument": (
        "qarp", ".parse_known_args()[0]", ".parse_args()", "exits 2 after 0 markets"),
    "qarp's runner keeps the exit method to itself": (
        "qarp", '"--exit-method", EXIT_METHOD,', "", "qarp/run_all_exchanges.py starts a market with"),
}


def mutant_caught(folder, name, path, old, new, expect, run):
    check(SOURCES[path].count(old) == 1, f"mutant '{name}': its anchor is in {path} {SOURCES[path].count(old)} times")
    (folder / path).write_text(SOURCES[path].replace(old, new), encoding="utf-8")
    fails = run()
    shutil.copy(ROOT / path, folder / path)
    check(any(expect in f for f in fails), f"mutant '{name}' not caught: {fails}")


def main():
    fails = requirement_failures(REQUIREMENTS)
    check(not fails, "; ".join(fails))
    for module in ("statsmodels", "numpy"):
        text = "\n".join(line for line in REQUIREMENTS.splitlines() if requirement(line) != module)
        check(any(f"imports {module}," in f for f in requirement_failures(text)), f"a missing {module} is not caught")
    check(requirement_failures(REQUIREMENTS + "\n# a note\n\nunused[extra]>=1  # why\n")
          == ["requirements.txt lists unused, which nothing imports"], "an unused requirement is not caught alone")
    test, module = TEST_ONLY
    check("unlisted" in third_party({test: f"import {module}, unlisted"}), "the package test's other imports go unread")
    check(module in third_party({"qarp/screen.py": f"import {module}"}), f"{module} passes outside the package test")

    fails = cointegration_failures()
    check(not fails, "; ".join(fails))
    check(cointegration_failures(break_coint=True) != [], "a broken coint is not caught")

    scripts = [p for p in TRACKED if is_script(p)]
    check(ENTRY <= {pathlib.Path(p).name for p in scripts}, "a kind of entry script is missing from the list")
    with tempfile.TemporaryDirectory() as tmp:
        copy = pathlib.Path(tmp).resolve()
        copy_tree(copy)
        fails = help_failures(copy, scripts)
        check(not fails, "\n  ".join(["--help:", *fails]))
        for name, (path, old, new, expect) in HELP_MUTANTS.items():
            mutant_caught(copy, name, path, old, new, expect, lambda: help_failures(copy, [path]))

    # A fresh copy: a results folder a mutant left would hide a runner that no longer makes its own.
    with tempfile.TemporaryDirectory() as tmp:
        copy = pathlib.Path(tmp).resolve()
        copy_tree(copy)
        for topic in RUNNERS:
            (copy / topic / "backtest.py").write_text(STAND_IN, encoding="utf-8")
        fails = [f for topic in RUNNERS for f in runner_failures(copy, topic)]
        check(not fails, "\n  ".join(["runners:", *fails]))
        for name, (topic, old, new, expect) in RUNNER_MUTANTS.items():
            mutant_caught(copy, name, f"{topic}/run_all_exchanges.py", old, new, expect,
                          lambda: runner_failures(copy, topic))
    print(f"test_fresh_install: PASS ({len(USED)} requirements, --help on {len(scripts)} scripts, "
          f"{len(HELP_MUTANTS) + len(RUNNER_MUTANTS) + 6} mutants caught)")


if __name__ == "__main__":
    main()
