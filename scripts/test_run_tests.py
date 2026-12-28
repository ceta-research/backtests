#!/usr/bin/env python3
"""Offline check of scripts/run_tests.py, which runs every offline test at once, scripts/shares.py, which splits the
longest ones over several processes, and scripts/bulk_rows.py, which fills the fixtures' tables (no network).

The runner runs in a temp folder on made-up tests, never on the real ones: it runs every test_*.py it finds and the
static gates, prints each one's seconds, fails when any fails, dies or runs over its time, starts nothing when a name
is unknown, keeps to --jobs, and leaves no process behind when it ends or is stopped. A split test's shares give each
item once, and so do the runner's own parts (--part). On the real folder: every test shares.SHARES splits exists.

Every mutant of the three files must trip a check.

Usage:
    python scripts/test_run_tests.py
"""
import contextlib
import io
import json
import os
import pathlib
import re
import signal
import subprocess
import sys
import tempfile
import time
import types
from datetime import date

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

SCRIPTS = pathlib.Path(__file__).resolve().parent
SOURCES = {name: (SCRIPTS / f"{name}.py").read_text(encoding="utf-8") for name in ("run_tests", "shares", "bulk_rows")}

# ---------------------------------------------------------------- made-up tests

MARK = '''import json, os, pathlib, signal, subprocess, sys, time
MARKS, LEADER = pathlib.Path(os.environ["MARKS"]), os.getpid()
def mark(what=None):
    (MARKS / f"{pathlib.Path(__file__).stem}.{os.getpid()}").write_text(json.dumps(what))
def child():
    """A process of this test's own that ignores SIGTERM; its pid, once it does."""
    p = subprocess.Popen([sys.executable, "-c", "import signal, time; signal.signal(signal.SIGTERM, signal.SIG_IGN);"
                          " print(1, flush=True); time.sleep(120)"], stdout=subprocess.PIPE)
    p.stdout.readline()
    return p.pid
'''
PASS = MARK + "mark(os.environ.get('TEST_SHARE'))\n"
FAIL = MARK + "mark()\nprint('what went wrong')\nsys.exit(1)\n"
DIES = MARK + "mark()\nprint('last words')\nos.kill(os.getpid(), signal.SIGKILL)\n"
SPLIT = MARK + "from shares import share\nmark([os.environ['TEST_SHARE'], share(range(7))])\n"
SPLIT_FAILS = SPLIT + "sys.exit(os.environ['TEST_SHARE'] == '1/3')\n"
HANGS = MARK + ("signal.signal(signal.SIGTERM, signal.SIG_IGN)\nprint('got here')\nmark([os.getpid(), child()])\n"
                "time.sleep(120)\n")
LEAVES = MARK + "mark([LEADER, child()])\n"
# starts a process in a session of its own, which only its SIGTERM handler ends
TIDIES = MARK + '''p = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"], start_new_session=True)
def stop(*_):
    time.sleep(0.3)
    p.kill()
    sys.exit(1)
signal.signal(signal.SIGTERM, stop)
mark(list({p.pid, os.getpid(), LEADER}))
time.sleep(120)
'''
# the same in a child of the test, which itself dies at once on SIGTERM: this file's own test of the runner
NESTS = TIDIES.replace(MARK, MARK + "if os.fork():\n    time.sleep(120)\n")
# waits to see two tests at once, then records the most it sees in 0.4 s
CROWD = MARK + '''live = MARKS / f"live.{os.getpid()}"
live.touch()
seen, start = 0, time.time()
def look():
    global seen
    seen = max(seen, len(list(MARKS.glob("live.*"))))
while seen < 2 and time.time() - start < 5:
    look()
    time.sleep(0.01)
end = time.time() + 0.4
while time.time() < end:
    look()
    time.sleep(0.01)
live.unlink()
mark(seen)
'''


@contextlib.contextmanager
def folder(sources, tests, shares=None):
    """(the runner's path, the folder its tests leave marks in): `sources` beside made-up `tests` ({name: source}) and
    a gate that passes, with `shares` as SHARES. The runner's GRACE is cut, so it ends before that of one running
    this file does."""
    sources = {**sources, "run_tests": sources["run_tests"].replace("GRACE = 5", "GRACE = 1")}
    with tempfile.TemporaryDirectory() as tmp:
        scripts, marks = pathlib.Path(tmp, "scripts"), pathlib.Path(tmp, "marks")
        scripts.mkdir()
        marks.mkdir()
        for name, text in {**sources, "verify_floor_guard": PASS, **tests}.items():
            (scripts / f"{name}.py").write_text(text, encoding="utf-8")
        with open(scripts / "shares.py", "a", encoding="utf-8") as fh:
            fh.write(f"\nSHARES = {shares or {}!r}\n")
        yield scripts / "run_tests.py", marks


def start(runner, marks, args, env, hangup=signal.SIG_DFL):
    """The runner, started with `hangup` as what SIGHUP does: SIG_IGN is what nohup gives it. It doesn't inherit the
    PYTHONUNBUFFERED a runner running this file sets."""
    env = {**{k: v for k, v in os.environ.items() if k != "PYTHONUNBUFFERED"}, "MARKS": str(marks), **env}
    return subprocess.Popen([sys.executable, str(runner), *args], env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, cwd=marks,
                            preexec_fn=lambda: signal.signal(signal.SIGHUP, hangup))


def marks_of(marks):
    """{test: what each of its processes marked}."""
    out = {}
    for p in sorted(marks.glob("*.*")):
        out.setdefault(p.stem, []).append(json.loads(p.read_text()))
    return out


def run(sources, tests, *args, shares=None, env=None):
    """(exit code, output, marks) of the runner on made-up tests."""
    with folder(sources, tests, shares) as (runner, marks):
        p = start(runner, marks, args, env or {})
        out, _ = p.communicate(timeout=60)
        return p.returncode, out, marks_of(marks)


def alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    stat = pathlib.Path(f"/proc/{pid}/stat")   # dead but not yet collected counts as gone
    return not (stat.exists() and stat.read_text().rsplit(")", 1)[1].split()[0] == "Z")


def left_alive(pids):
    """The pids still alive after 3 s, killed here."""
    end = time.time() + 3
    while (left := [p for p in pids if alive(p)]) and time.time() < end:
        time.sleep(0.05)
    for p in left:
        os.kill(p, signal.SIGKILL)
    return left


def line(out, word, name):
    return re.search(rf"^{word} +\d+(\.\d+)?s +{re.escape(name)}\b", out, re.M)

# ---------------------------------------------------------------- checks of the runner


def passing(sources):
    """Every test and the gates run once, each line with its seconds; the run passes."""
    code, out, marks = run(sources, {"test_a": PASS, "test_b": PASS, "helper": FAIL})
    f = [] if code == 0 else [f"passing tests exit {code}: {out}"]
    if marks != {"test_a": [None], "test_b": [None], "verify_floor_guard": [None]}:
        f.append(f"the default run ran {marks}")
    return f + [f"no line with {n}'s seconds: {out}" for n in ("test_a", "test_b", "verify_floor_guard")
                if not line(out, "ok", n)]


def failing(sources):
    """One test that fails, or dies by a signal, or can't print text: the run fails, names it, prints what it printed
    and still runs the rest."""
    f = []
    for name, src, said in (("exit 1", FAIL, "what went wrong"), ("a signal", DIES, "last words"),
                            ("bad bytes", MARK + "mark()\nsys.stdout.buffer.write(b'\\xff no text')\nsys.exit(3)\n", "no text")):
        code, out, marks = run(sources, {"test_a": src, "test_z": PASS}, "--jobs", "1", env={"PYTHONIOENCODING": "ascii"})
        if code != 1 or not line(out, "FAIL", "test_a") or said not in out:
            f.append(f"{name}: exit {code}, output {out}")
        if "test_z" not in marks or "verify_floor_guard" not in marks:
            f.append(f"{name}: the rest didn't run ({sorted(marks)})")
    return f


def names(sources):
    """Named tests run alone, once each; a bad name or --jobs starts nothing."""
    tests, f = {"test_a": PASS, "test_b": PASS}, []
    for args in (["test_a"], ["test_a.py"], ["scripts/test_a.py"], ["test_a", "test_a"]):
        code, out, marks = run(sources, tests, *args)
        if code != 0 or marks != {"test_a": [None]}:
            f.append(f"{args}: exit {code}, ran {marks}")
    for args in (["test_a", "test_nope"], ["other/test_a.py"], [""], ["--jobs", "0"], ["--jobs", "-1"], ["--jobs", "x"],
                 ["--timeout", "0"], ["--timeout", "nan"]):
        code, out, marks = run(sources, tests, *args)
        if code != 2 or marks:
            f.append(f"{args}: exit {code}, ran {marks}")
    code, _, marks = run(sources, tests, shares={"test_gone": 2})
    if code != 2 or marks:
        f.append(f"a split test that isn't there: exit {code}, ran {marks}")
    return f


def split(sources):
    """A split test runs as its shares, each item in one; one failing share fails the run; no other test gets one.
    The tests in SHARES start first, in its order."""
    code, out, marks = run(sources, {"test_a": PASS, "test_s": SPLIT, "test_z": PASS}, "--jobs", "1",
                           shares={"test_z": 1, "test_s": 3}, env={"TEST_SHARE": "1/3"})
    f = [] if code == 0 else [f"a split test exits {code}: {out}"]
    if sorted(marks.get("test_s", [])) != [["1/3", [0, 3, 6]], ["2/3", [1, 4]], ["3/3", [2, 5]]]:
        f.append(f"the shares ran {marks.get('test_s')}")
    if marks.get("test_a") != [None] or marks.get("test_z") != [None]:
        f.append(f"a test that isn't split got the share {marks.get('test_a')}, {marks.get('test_z')}")
    order = re.findall(r"^ok +[\d.]+s +(.+)$", out, re.M)
    if order != ["test_z", "test_s 1/3", "test_s 2/3", "test_s 3/3", "test_a", "verify_floor_guard"]:
        f.append(f"started in the order {order}")
    code, out, marks = run(sources, {"test_s": SPLIT_FAILS}, "--jobs", "1", shares={"test_s": 3})
    if code != 1 or len(marks.get("test_s", [])) != 3 or not line(out, "FAIL", "test_s 1/3"):
        f.append(f"a failing first share: exit {code}, {out}")
    return f


def parts(sources):
    """--part i/n runs every n-th process of the queue from the i-th, in its order, and says how many: a split test's
    shares count one by one, and named tests are split alone. A failure fails the part that holds it, no other."""
    tests, f = {"test_a": PASS, "test_s": SPLIT, "test_z": PASS}, []
    queue = ["test_s 1/3", "test_s 2/3", "test_s 3/3", "test_a", "test_z", "verify_floor_guard"]

    def check(want, bad, tests, *args):
        code, out, _ = run(sources, tests, "--jobs", "1", *args, shares={"test_s": 3})
        ran = re.findall(r"^(?:ok|FAIL) +[\d.]+s +(.+)$", out, re.M)
        if code != int(bad in want) or ran != want:
            f.append(f"{args}: exit {code}, ran {ran}")
        return out

    for n in (1, 4, 7):
        for i in range(n):
            out = check(queue[i::n], None, tests, "--part", f"{i + 1}/{n}")
            if f"Part: {len(queue[i::n])} of 6 processes\n" not in out:
                f.append(f"part {i + 1}/{n} doesn't say its size: {out}")
    for i in range(2):
        check(queue[i::2], "test_a", {**tests, "test_a": FAIL}, "--part", f"{i + 1}/2")
        check([("test_a", "test_z")[i]], None, tests, "--part", f"{i + 1}/2", "test_z", "test_a")
    return f


def bad_parts(sources):
    """A --part that isn't i/n starts nothing, also before a good one."""
    f = []
    for args in (*([f"--part={bad}"] for bad in BAD_PARTS), ["--part=x", "--part=1/3"]):
        code, _, marks = run(sources, {"test_a": PASS}, *args)
        if code != 2 or marks:
            f.append(f"{args}: exit {code}, ran {marks}")
    return f


def crowded(sources):
    """--jobs 2: two tests at once, never three."""
    code, out, marks = run(sources, {f"test_{c}": CROWD for c in "abcd"}, "--jobs", "2", *(f"test_{c}" for c in "abcd"))
    seen = [marks.get(f"test_{c}") for c in "abcd"]
    return [] if code == 0 and seen == [[2]] * 4 else [f"--jobs 2: exit {code}, tests at once {seen}"]


def leftovers(sources):
    """A test over its time is stopped with its own children and fails; a passing test's children are stopped too."""
    f = []
    code, out, marks = run(sources, {"test_h": HANGS}, "--timeout", "2", "test_h")
    left = left_alive(marks["test_h"][0])
    if code != 1 or not line(out, "FAIL", "test_h") or "got here" not in out or left:
        f.append(f"a test over its time: exit {code}, {len(left)} processes left, {out}")
    for what, src in (("that ends its own session's process", TIDIES), ("whose child ends its own", NESTS),
                      ("whose child ignores SIGTERM", LEAVES + "time.sleep(120)\n")):
        code, out, marks = run(sources, {"test_t": src}, "--timeout", "2", "test_t")
        left = left_alive(marks["test_t"][0])
        if code != 1 or left:
            f.append(f"a test over its time {what}: exit {code}, {len(left)} left, {out}")
    # one group's second to clean up must not give the test beside it more time
    code, out, marks = run(sources, {"test_t": LEAVES + "time.sleep(120)\n", "test_u": MARK + "time.sleep(2.5)\nmark()\n"},
                           "--jobs", "2", "--timeout", "2", "test_t", "test_u")
    left_alive(marks["test_t"][0])
    if not line(out, "FAIL", "test_u") or "test_u" in marks:
        f.append(f"a test over its time beside one that is being stopped: exit {code}, {out}")
    code, out, marks = run(sources, {"test_l": LEAVES}, "test_l")
    left = left_alive(marks["test_l"][0])
    if code != 0 or left:
        f.append(f"a test that leaves a child: exit {code}, {len(left)} processes left, {out}")
    return f


def stopped(sources):
    """SIGTERM, Ctrl-C or a closed terminal stops the test, its children and the queue; under nohup a closed terminal
    stops nothing."""
    f = []
    with folder(sources, {"test_h": MARK + "mark([1])\ntime.sleep(1)\n", "test_z": PASS}) as (runner, marks):
        p = start(runner, marks, ["--jobs", "1", "test_h", "test_z"], {}, hangup=signal.SIG_IGN)
        ready(marks, "test_h")
        p.send_signal(signal.SIGHUP)
        out, _ = p.communicate(timeout=20)
        if p.returncode != 0 or "test_z" not in marks_of(marks):
            f.append(f"SIGHUP under nohup: exit {p.returncode}, {out}")
    for sig, src in ((signal.SIGTERM, HANGS), (signal.SIGINT, NESTS), (signal.SIGHUP, HANGS)):
        with folder(sources, {"test_g": src, "test_h": src, "test_z": PASS}) as (runner, marks):
            p = start(runner, marks, ["--jobs", "2", "test_g", "test_h", "test_z"], {})
            both = ready(marks, "test_g", "test_h")
            p.send_signal(sig)
            try:
                out, _ = p.communicate(timeout=20)
            except subprocess.TimeoutExpired:
                p.kill()
                out, _ = p.communicate()
                f.append(f"{sig.name}: the runner didn't stop")
            if "Stopped before the end" not in out:
                f.append(f"{sig.name}: the runner doesn't say it was stopped: {out}")
            marked = marks_of(marks)
            pids = [pid for t in ("test_g", "test_h") for pid in marked.get(t, [[]])[0]]
            left = left_alive(pids)
            if not both or left or p.returncode == 0 or "test_z" in marked:
                f.append(f"{sig.name}: exit {p.returncode}, {len(left)} of {pids} left, ran {sorted(marked)}")
    return f


# put before the runner's last lines: the system refuses to start test_a
REFUSE = '''
start_one = launch
def launch(name, share, output):
    if name == "test_a":
        raise OSError("no more processes")
    return start_one(name, share, output)

if __name__ == "__main__":'''


def summary(sources):
    """The run ends with its wall time, its ten slowest processes, slowest first, and every failure's name. A test
    that can't be started is a failure, and the rest still runs."""
    slow = {f"test_{i:02d}": MARK + f"time.sleep({0.1 * i})\nmark()\n" for i in range(11)}
    code, out, _ = run(sources, {**slow, "test_a": FAIL, "test_b": FAIL}, "--jobs", "4")
    f, end = [], out[out.find("Wall time: "):]
    times = {name: s for s, name in re.findall(r"^(?:ok|FAIL) +([\d.]+)s  (\S+)$", out, re.M)}
    rows = re.findall(r"^ +([\d.]+)s  (\S+)$", end, re.M)
    shown, rest = [float(s) for s, _ in rows], [float(times[n]) for n in times.keys() - {n for _, n in rows}]
    if not re.match(r"Wall time: \d+\.\ds\nSlowest:\n", end) or len({n for _, n in rows}) != 10 or len(rows) != 10 \
            or any(times.get(n) != s for s, n in rows) or shown != sorted(shown, reverse=True) or max(rest) > shown[-1]:
        f.append(f"the summary's slowest: {out}")
    if code != 1 or sorted(re.findall(r"test_\w+", end[end.find("Failed:"):])) != ["test_a", "test_b"]:
        f.append(f"the summary's failures: {end}")
    refuses = {**sources, "run_tests": sources["run_tests"].replace('\nif __name__ == "__main__":', REFUSE)}
    code, out, _ = run(refuses, {"test_a": PASS, "test_z": PASS}, "--jobs", "1")
    if code != 1 or not line(out, "FAIL", "test_a") or "no more processes" not in out or not line(out, "ok", "test_z") \
            or not out.endswith("\nFailed: test_a\n"):
        f.append(f"a test that can't start: exit {code}, {out}")
    return f


def ready(marks, *tests):
    """Whether each of the tests has marked, waiting up to 20 s."""
    end = time.time() + 20
    while time.time() < end:
        with contextlib.suppress(ValueError):   # half written
            if marks_of(marks).keys() >= set(tests):
                return True
        time.sleep(0.05)
    return False

# ---------------------------------------------------------------- checks of shares.py and bulk_rows.py


def load(text, name):
    mod = types.ModuleType(name)
    exec(compile(text, name, "exec"), mod.__dict__)
    return mod


BAD_PARTS = ("", "x", "1", "0/3", "4/3", "1/0", "+1/3", " 1/3", "1/3 ", "1/3\n", "1_0/20", "1/3/3", "-1/3", "١/٣",
             "01/3", "1/03", "1/" + "9" * 5000)


def share_values(sources):
    """share() by TEST_SHARE: unset gives all, i/n every n-th from the i-th as a list, which it prints, anything else
    raises."""
    inner, f, keep = load(sources["shares"], "shares").share, [], os.environ.pop("TEST_SHARE", None)
    said = io.StringIO()

    def share(items):
        with contextlib.redirect_stdout(said):
            return inner(items)

    try:
        if (got := share(iter("abc"))) != ["a", "b", "c"] or said.getvalue():
            f.append(f"with no share: {got}, printed {said.getvalue()!r}")
        for n in (1, 2, 3, 5, 12):
            got = []
            for i in range(1, n + 1):
                os.environ["TEST_SHARE"] = f"{i}/{n}"
                got.append(share(iter("abcde")))
            if got != [list("abcde"[i::n]) for i in range(n)]:
                f.append(f"{n} shares: {got}")
        if "share 2/3: 2 of 5\n" not in said.getvalue():
            f.append(f"a part isn't printed as one: {said.getvalue()!r}")
        for bad in BAD_PARTS:
            os.environ["TEST_SHARE"] = bad
            try:
                f.append(f"TEST_SHARE={bad!r} gives {share('abc')}")
            except ValueError:
                pass
    finally:
        os.environ.pop("TEST_SHARE", None)
        if keep is not None:
            os.environ["TEST_SHARE"] = keep
    return f


def bulk(sources):
    """insert_rows against one INSERT per row: the same values, types and order; no rows; a ragged row raises."""
    insert_rows = load(sources["bulk_rows"], "bulk_rows").insert_rows
    con, f = duckdb.connect(), []
    con.execute("CREATE SCHEMA nse")
    rows = [("b", 2**62 + 1, 4294967295, 1, True, date(2020, 1, 31), "2020-02-29", None),
            (None, None, 0, 0.1, None, None, None, None),
            ("a'b", -5, 7, 1e300, False, date(1999, 12, 31), "1999-12-31", None)]
    for table in ("one", "nse.bulk"):
        con.execute(f"CREATE TABLE {table}(s VARCHAR, b BIGINT, u UINTEGER, d DOUBLE, f BOOLEAN, day DATE, text_day DATE,"
                    " none DOUBLE)")
    con.executemany("INSERT INTO one VALUES (?, ?, ?, ?, ?, ?, ?, ?)", rows)
    insert_rows(con, "nse.bulk", rows)
    insert_rows(con, "nse.bulk", [])
    want, got = (con.execute(f"SELECT * FROM {t}").fetchall() for t in ("one", "nse.bulk"))
    if repr(got) != repr(want):
        f.append(f"insert_rows gives {got}, want {want}")
    con.execute("CREATE TABLE narrow(a INTEGER, b INTEGER)")
    for ragged in ([(1, 2), (3, 4, 5)], [(1, 2), (3,)]):
        try:
            insert_rows(con, "narrow", ragged)
            f.append(f"insert_rows took {ragged}")
        except Exception:   # noqa: BLE001  (its kind is Python's or DuckDB's)
            pass
    if con.execute("SELECT count(*) FROM narrow").fetchone()[0]:
        f.append("a refused insert left rows")
    return f


def real_shares():
    """Each test in shares.SHARES is in this folder, in one or more shares."""
    return [f"shares.SHARES has {name}: {n}" for name, n in load(SOURCES["shares"], "shares").SHARES.items()
            if not (SCRIPTS / f"{name}.py").exists() or n < 1]


CHECKS = [passing, failing, names, split, parts, bad_parts, crowded, leftovers, stopped, summary, share_values, bulk]
# what: (the file, text in it, its replacement, the check that must fail)
MUTANTS = {
    "seconds omitted": ("run_tests", "{seconds:6.1f}s  ", "", passing),
    "gates omitted": ("run_tests", 'names.add("verify_floor_guard")', "pass", passing),
    "all exits pass": ("run_tests", "failure(kill_group(proc))", "failure(kill_group(proc) * 0)", failing),
    "only positive exits fail": ("run_tests", "failure(kill_group(proc))", "failure(max(0, kill_group(proc)))", failing),
    "stop on first failure": ("run_tests", "while (pending or running)",
                              "while not any(r[2] for r in results) and (pending or running)", failing),
    "unknown names skipped": ("run_tests", 'parser.error(f"unknown test: {test!r}")', "continue", names),
    "started by name": ("run_tests", "in SHARES.items()", "in sorted(SHARES.items())", split),
    "one process called a share": ("run_tests", "if n > 1 else None", "if n else None", split),
    "a limit that never ends": ("run_tests", "if not args.timeout > 0:", "if args.timeout <= 0:", names),
    "last share omitted": ("run_tests", "range(1, n + 1)", "range(1, n)", split),
    "caller share inherited": ("run_tests", 'env.pop("TEST_SHARE", None)', "pass", split),
    "--part ignored": ("run_tests", "every[args.part]", "every", parts),
    "a part of another queue": ("run_tests", "every = list(pending)", "every = sorted(pending, key=str)", parts),
    "a part's size not said": ("run_tests", 'print(f"Part: ', 'str(f"Part: ', parts),
    "a failing part passes": ("run_tests", "bool(failed))", "bool(failed and not args.part))", parts),
    "a part of every test": ("run_tests", "plan(parser, args.tests)", "plan(parser, [] if args.part else args.tests)", parts),
    "a bad part means everything": ("run_tests", "type=part_slice", "type=lambda value: None", bad_parts),
    "no job limit": ("run_tests", "len(running) < jobs", "True", crowded),
    "one job at a time": ("run_tests", "run(pending, args.jobs,", "run(pending, 1,", crowded),
    "only the leader killed": ("run_tests", "os.killpg(", "os.kill(", leftovers),
    "a stop not named": ("run_tests", "    if stopped:\n        print(", "    if False:\n        print(", stopped),
    "tests left running": ("run_tests", "stop_groups(running)", "pass", stopped),
    "a stop ends one test only": ("run_tests", "stop_groups(running)", "stop_groups(list(running)[:1])", stopped),
    "no session of its own": ("run_tests", ", start_new_session=True", "", leftovers),
    "a stop waits for the leaders only": ("run_tests", "(left := list(filter(group_left, left)))",
                                          "not all(map(exited, left))", stopped),
    "a stop gives no time": ("run_tests", "end, left = time.monotonic() + GRACE", "end, left = time.monotonic()", stopped),
    "a stop only kills": ("run_tests", "for proc in procs:\n        signal_group(proc, signal.SIGTERM)",
                          "for proc in procs:\n        pass", stopped),
    "no time to clean up": ("run_tests", "GRACE = 5", "GRACE = 0", leftovers),
    "only the leader waited for": ("run_tests", "return signal_group(proc, 0)", "return proc.returncode is None", leftovers),
    "a killed test's output lost": ("run_tests", ', PYTHONUNBUFFERED="1"', "", failing),
    "the fastest named": ("run_tests", "sorted(results, reverse=True)", "sorted(results)", summary),
    "one stop holds up the rest": ("run_tests", "ending[proc] = now + GRACE", "stop_groups([proc]); ending[proc] = now",
                                   leftovers),
    "every process named": ("run_tests", "[:10]", "", summary),
    "the slowest left out": ("run_tests", "[:10]", "[1:11]", summary),
    "failures not named": ("run_tests", '", ".join(failed)', "len(failed)", summary),
    "a test that can't start passes": ("run_tests", 'results.append(report(label, start, f"couldn\'t start: {exc}"))',
                                       "pass", summary),
    "a closed terminal leaves the tests running": ("run_tests", "signal.SIGTERM, signal.SIGHUP)", "signal.SIGTERM)", stopped),
    "nohup ignored": ("run_tests", "if sig != signal.SIGHUP or signal.getsignal(sig) != signal.SIG_IGN:", "if True:", stopped),
    "a character the terminal can't show": ("run_tests", 'sys.stdout.reconfigure(errors="replace")', "pass", failing),
    "bad share gives all": ("shares", 'raise ValueError(f"not a part i/n: {value!r}")', "return slice(None)", share_values),
    "a leading zero taken": ("shares", 'r"([1-9][0-9]*)/', 'r"0?([1-9][0-9]*)/', share_values),
    "one item late": ("shares", "int(match[1]) - 1,", "int(match[1]),", share_values),
    "a part not named": ("shares", 'print(f"  share {value}: {len(part)} of {len(items)}")', "pass", share_values),
    "rows reversed": ("bulk_rows", "zip(*rows,", "zip(*reversed(rows),", bulk),
    "ragged rows truncated": ("bulk_rows", ", strict=True", "", bulk),
}


def main():
    failed = real_shares()
    for check in CHECKS:
        failed += [f"{check.__name__}: {x}" for x in check(SOURCES)]
    # a runner that is broken already can hang under a mutant, which would hide what failed
    for what, (name, old, new, check) in ({} if failed else MUTANTS).items():
        if SOURCES[name].count(old) != 1:
            failed.append(f"mutant '{what}': its text isn't in {name}.py once")
        elif not check({**SOURCES, name: SOURCES[name].replace(old, new)}):
            failed.append(f"mutant '{what}' passed {check.__name__}")
    for x in failed:
        print(f"  FAIL {x}")
    print("test_run_tests: FAIL" if failed else f"test_run_tests: PASS ({len(CHECKS)} checks, {len(MUTANTS)} mutants caught)")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
