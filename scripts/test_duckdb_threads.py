#!/usr/bin/env python3
"""Offline check of scripts/duckdb_threads.py, the cap on the threads the offline tests start (no network).

Without it a DuckDB 2.x connection starts five threads per core (319 on 64 cores), DuckDB 1.x one, and
numpy's OpenBLAS one more, so the suite's thread count grows with the machine.

The helper runs in fresh child processes. On the installed DuckDB the OS counts a handful of threads after the
import and at most 8 more for each open connection, and the settings read back as capped. On a stand-in DuckDB,
which starts no threads, the config of each open is read: 2.x gets both caps, 1.x, which refuses async_threads,
gets threads alone and has its default connection shrunk, a caller's own config wins, and the database and
read_only go through by position and by keyword. OPENBLAS_NUM_THREADS is set only when the user hasn't.
pandas is marked absent only where it isn't installed.

Every scripts/test_*.py imports the helper before anything outside the standard library, and so does the
child test_latest_window_topics.py starts.

Every mutant of the helper (on the stand-in) and of those imports must trip a check.

Usage:
    python scripts/test_duckdb_threads.py
"""
import ast
import importlib.util
import json
import os
import pathlib
import subprocess
import sys
import tempfile

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

import duckdb  # noqa: E402

SCRIPTS = pathlib.Path(__file__).resolve().parent
HELPER = "duckdb_threads"
HELPER_SRC = (SCRIPTS / f"{HELPER}.py").read_text(encoding="utf-8")
OLD = int(duckdb.__version__.split(".")[0]) < 2   # DuckDB 1.x has no async_threads

# ---------------------------------------------------------------- the helper, in a child process

COUNT = r'''
import json, os, subprocess, sys

def threads():
    """This process's threads, as the OS counts them, or None where neither way works (a sandbox, no ps)."""
    if os.path.exists("/proc/self/status"):
        with open("/proc/self/status") as fh:
            return int(next(line for line in fh if line.startswith("Threads:")).split()[1])
    try:
        rows = subprocess.run(["ps", "-M", "-p", str(os.getpid())], capture_output=True, text=True, check=True)
    except (OSError, subprocess.CalledProcessError):
        return None
    return len(rows.stdout.splitlines()) - 1
'''

INSTALLED = COUNT + r'''
import duckdb_threads, duckdb
counts, cons = [threads()], []
for _ in range(3):
    cons.append(duckdb.connect())
    cons[-1].execute("SELECT count(DISTINCT i) FROM range(300000) t(i)").fetchall()
    counts.append(threads())
settings = "SELECT name, value FROM duckdb_settings() WHERE name IN ('threads', 'async_threads') ORDER BY name"
got = {"counts": counts, "settings": cons[0].execute(settings).fetchall()}
with duckdb.connect("t.duckdb") as con:
    con.execute("CREATE TABLE t AS SELECT 7 AS x")
with duckdb.connect("t.duckdb", read_only=True) as con:
    got["read"] = con.execute("SELECT x FROM t").fetchone()[0]
print(json.dumps(got))
'''

# A DuckDB of the version in argv, which starts no threads and records each open.
STAND_IN = r'''
import json, os, sys, types

opened, ran = [], []

def connect(database=":memory:", read_only=False, config=None):
    opened.append([database, read_only, config])

fake = types.SimpleNamespace(connect=connect, execute=ran.append, __version__=sys.argv[1])
sys.modules["duckdb"] = fake
if "pandas" in sys.argv:    # a pandas to find, beside this script
    with open("pandas.py", "w") as fh:
        fh.write("here = True\n")
import duckdb_threads
at_import = len(opened)
fake.connect()
fake.connect("a.duckdb", True)
fake.connect(database="b.duckdb", read_only=True, config={})
fake.connect(":memory:", False, {"threads": 2, "memory_limit": "1GB"})
print(json.dumps({"at_import": at_import, "opened": opened, "ran": ran,
                  "blas": os.environ.get("OPENBLAS_NUM_THREADS"),
                  "pandas_absent": sys.modules.get("pandas", "not marked") is None}))
'''


def child(helper, code, *args, blas=None):
    """What `code` prints as JSON, run with `helper` as duckdb_threads.py."""
    env = {k: v for k, v in os.environ.items() if k != "OPENBLAS_NUM_THREADS"}
    if blas is not None:
        env["OPENBLAS_NUM_THREADS"] = blas
    with tempfile.TemporaryDirectory() as tmp:
        folder = pathlib.Path(tmp)
        (folder / f"{HELPER}.py").write_text(helper, encoding="utf-8")
        (folder / "run.py").write_text(code, encoding="utf-8")
        r = subprocess.run([sys.executable, "run.py", *args], cwd=tmp, env=env, capture_output=True, text=True,
                           timeout=120)
    if r.returncode:
        raise SystemExit(f"FAIL: the child stopped: {r.stderr.strip()[-600:]}")
    return json.loads(r.stdout)


def installed_problems():
    """The helper as committed, on the installed DuckDB: threads as the OS counts them, and the settings."""
    got = child(HELPER_SRC, INSTALLED)
    f = []
    if None in got["counts"]:
        print("  not counted: this process's threads (no /proc, and ps -M didn't run); the settings are checked")
    elif got["counts"][0] > 16:
        f.append(f"{got['counts'][0]} threads after the import, not 16 or fewer")
    elif any(b - a > 8 for a, b in zip(got["counts"], got["counts"][1:])):
        f.append(f"an open connection added more than 8 threads: {got['counts']}")
    if [v for _, v in got["settings"]] != ["4"] * (1 if OLD else 2):
        f.append(f"settings of a connection: {got['settings']}")
    if got["read"] != 7:
        f.append(f"a database file read back {got['read']}, not 7")
    return f


def stand_in_problems(helper):
    f = []
    for version, cap, ran in (("1.4.2", {"threads": 4}, ["SET threads = 4"]),
                              ("2.0.1", {"threads": 4, "async_threads": 4}, []),
                              ("10.0.0", {"threads": 4, "async_threads": 4}, [])):
        got = child(helper, STAND_IN, version)
        want = {"at_import": 0, "ran": ran, "blas": "4", "opened": [
            [":memory:", False, cap], ["a.duckdb", True, cap], ["b.duckdb", True, cap],
            [":memory:", False, {**cap, "threads": 2, "memory_limit": "1GB"}]]}
        f += [f"DuckDB {version}, {k}: {got[k]}, not {want[k]}" for k in want if got[k] != want[k]]
    blas = child(helper, STAND_IN, "2.0.1", blas="2")["blas"]
    if blas != "2":
        f.append(f"the user's OPENBLAS_NUM_THREADS=2 became {blas}")
    for args, want in ((), importlib.util.find_spec("pandas") is None), (("pandas",), False):
        if child(helper, STAND_IN, "2.0.1", *args)["pandas_absent"] != want:
            f.append(f"pandas marked absent is {not want} with {args or 'nothing'} added, not {want}")
    return f


# (what, text in the helper, its replacement)
HELPER_MUTANTS = [
    ("the wrapper isn't installed", "duckdb.connect = connect", "pass"),
    ("the caller's config is dropped", ", **(config or {})", ""),
    ("the cap wins over the caller's config", "{**CAP, **(config or {})}", "{**(config or {}), **CAP}"),
    ("read_only isn't passed on", "database, read_only,", "database, False,"),
    ("the user's OpenBLAS setting is overwritten", 'os.environ.setdefault("OPENBLAS_NUM_THREADS", str(THREADS))',
     'os.environ["OPENBLAS_NUM_THREADS"] = str(THREADS)'),
    ("OpenBLAS isn't capped", 'os.environ.setdefault("OPENBLAS_NUM_THREADS", str(THREADS))', "pass"),
    ("async_threads isn't capped on 2.x", 'CAP["async_threads"] = THREADS', "pass"),
    ("the version is compared as text", 'int(duckdb.__version__.split(".")[0]) < 2', 'duckdb.__version__ < "2"'),
    ("1.x's default connection isn't shrunk", 'duckdb.execute(f"SET threads = {THREADS}")', "pass"),
    ("an installed pandas is marked absent", 'if importlib.util.find_spec("pandas") is None:', "if True:"),
]
if importlib.util.find_spec("pandas") is None:
    HELPER_MUTANTS.append(("a missing pandas isn't marked absent", 'sys.modules["pandas"] = None', "pass"))

# ---------------------------------------------------------------- who imports it


def imported(node):
    """The modules `node` imports when it runs, in order, function bodies left out."""
    if isinstance(node, ast.Import):
        return [a.name for a in node.names]
    if isinstance(node, ast.ImportFrom):
        return [node.module]
    if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
        return []
    return [name for child in ast.iter_child_nodes(node) for name in imported(child)]


def import_problem(source):
    """Why `source` can start uncapped threads, or None: it must import the helper at the top level, under no
    condition, before it imports any other module from outside the standard library."""
    for node in ast.parse(source).body:
        for name in imported(node):
            if name == HELPER and isinstance(node, ast.Import):
                return None
            if name != HELPER and name.split(".")[0] not in sys.stdlib_module_names:
                return f"imports {name} before {HELPER}"
    return f"doesn't import {HELPER} at its top level"


def runner_source():
    """The program test_latest_window_topics.py hands its child processes."""
    tree = ast.parse((SCRIPTS / "test_latest_window_topics.py").read_text(encoding="utf-8"))
    return next(ast.literal_eval(n.value) for n in tree.body
                if isinstance(n, ast.Assign) and ast.unparse(n.targets[0]) == "RUNNER")


BAD_IMPORTS = {
    "no import of the helper": "import os\n",
    "duckdb first": f"import os\nimport duckdb\nimport {HELPER}\n",
    "a repo module first": f"from data_utils import get_prices\nimport {HELPER}\n",
    "numpy on the same line, first": f"import numpy, {HELPER}\n",
    "duckdb in a try block, first": f"try:\n    import duckdb\nexcept ImportError:\n    pass\nimport {HELPER}\n",
    "duckdb in a class body, first": f"class A:\n    import duckdb\nimport {HELPER}\n",
    "the helper under a condition": f"import typing\nif typing.TYPE_CHECKING:\n    import {HELPER}\nimport duckdb\n",
    "the helper inside a function": f"def f():\n    import {HELPER}\n",
}


def main():
    failed = installed_problems() + stand_in_problems(HELPER_SRC)
    print(f"{'FAIL' if failed else 'ok'}: the helper on DuckDB {duckdb.__version__}, {os.cpu_count()} cores")
    for what, old, new in HELPER_MUTANTS:
        if HELPER_SRC.count(old) != 1:
            failed.append(f"mutant '{what}': its text isn't in the helper once")
        elif not stand_in_problems(HELPER_SRC.replace(old, new)):
            failed.append(f"mutant '{what}' passed every check")

    programs = {f"scripts/{p.name}": p.read_text(encoding="utf-8") for p in sorted(SCRIPTS.glob("test_*.py"))}
    programs["test_latest_window_topics.py's child"] = runner_source()
    for name, source in programs.items():
        problem = import_problem(source)
        if problem:
            failed.append(f"{name} {problem}")
    for what, source in BAD_IMPORTS.items():
        if import_problem(source) is None:
            failed.append(f"a test with {what} passed")
    print(f"{len(programs)} programs read, {len(HELPER_MUTANTS) + len(BAD_IMPORTS)} mutants run")

    for f in failed:
        print(f"  FAIL {f}")
    print("FAILED" if failed else "all checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
