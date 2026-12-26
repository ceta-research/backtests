#!/usr/bin/env python3
"""Offline loopback tests for what cr_client says when a plan's row cap cut a result.

Uses a local 127.0.0.1 server (no external network). Verifies, for query() and query_saved():
- A completed task with rowLimitApplied true prints one line on stderr with the row count before the
  download, on every such call, and strict=True raises RowLimitError instead.
- A whole result says nothing, strict or not.
- client.last_query_cut is True after a cut result, False after a whole one, and None before any call and
  after one that didn't complete.
- No request holds a limit; a limit argument warns, at the caller's own line, that it does nothing.
- data_utils.query_parquet() keeps its limit argument to itself, and no call in the repo passes one on.

Usage:
    python scripts/test_cr_client_row_limit.py [repo root]
"""

import ast
import contextlib
import io
import sys
import warnings
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_cr_client_resources import ACCEPTED, ROUTES, ROWS, Api, over_plan  # noqa: E402  (puts the root on sys.path)

import cr_client  # noqa: E402
import data_utils  # noqa: E402
from cr_client import CetaResearchError, QueryFailedError, QueryTimeoutError  # noqa: E402

FAILS = []
CHECKS = 0
QUERY = ROUTES[0][1]
DONE = {"status": "completed", "artifactId": "art-1"}
CUT = {**DONE, "rowLimitApplied": True, "rowCount": 100000}
REFUSED = (400, {}, {"error": "BAD_REQUEST", "message": "no"})
PARQUET = b"PAR1" + b"\0" * 8 + b"PAR1"
CLIENT_CALLS = {"query": 2, "_submit": 2, "query_saved": 3, "_query": None}   # limit's place among the positionals


def check(ok, msg):
    global CHECKS
    CHECKS += 1
    if not ok:
        FAILS.append(msg)


def run(task, call, answers=(ACCEPTED,), files=None, **kw):
    """One call: its result or exception, last_query_cut, bodies, download paths, stdout, stderr and FutureWarnings."""
    out, err = io.StringIO(), io.StringIO()
    with Api(answers, task=task, files=files) as api, warnings.catch_warnings(record=True) as warned, \
            mock.patch("time.sleep"), contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        warnings.simplefilter("always")
        try:
            result = call(api.client, **kw)
        except Exception as e:  # noqa: BLE001
            result = e
        paths = [r["path"] for r in api.server.requests]
        cut = getattr(api.client, "last_query_cut", "no flag")
        return SimpleNamespace(result=result, cut=cut, bodies=api.bodies, out=out.getvalue(), err=err.getvalue(),
                               lines=err.getvalue().splitlines(),
                               downloads=[p for p in paths if "/artifacts/" in p or p == "/result.json"],
                               warned=[w for w in warned if issubclass(w.category, FutureWarning)])


def names_the_cut(text, rows):
    return f"to {rows};" in text and "row cap" in text and "missing" in text


def test_a_cut_result_prints_one_line():
    for name, call in ROUTES:
        for count, rows in ((100000, "100,000 rows"), (250, "250 rows")):
            r = run({**CUT, "rowCount": count}, call)
            check(r.result == ROWS, f"{name}, cut at {count}: gave {r.result!r}")
            check(len(r.lines) == 1 and names_the_cut(r.err, rows), f"{name}, cut at {count}: stderr {r.err!r}")
            check(r.out == "" and not r.warned, f"{name}, cut at {count}: stdout {r.out!r}, warnings {r.warned!r}")


def test_strict_raises_before_the_download():
    check(issubclass(cr_client.RowLimitError, CetaResearchError), "RowLimitError isn't a CetaResearchError")
    for name, call in ROUTES:
        r = run(CUT, call, strict=True)
        check(isinstance(r.result, cr_client.RowLimitError) and names_the_cut(str(r.result), "100,000 rows"),
              f"{name}, strict: gave {r.result!r}")
        check(not r.downloads and r.err == "", f"{name}, strict: downloaded {r.downloads!r}, stderr {r.err!r}")


def test_a_whole_result_says_nothing():
    for name, call in ROUTES:
        for flag in ({}, {"rowLimitApplied": False}, {"rowLimitApplied": None}, {"rowLimitApplied": "true"},
                     {"rowLimitApplied": 1}):
            for strict in (False, True):
                r = run({**DONE, "rowCount": 100000, **flag}, call, strict=strict)
                check(r.result == ROWS and r.err == "", f"{name}, {flag}, strict={strict}: {r.result!r}, {r.err!r}")


def test_row_counts():
    unknown = "an unknown number of rows"
    cases = [({"rowCount": 0}, "0 rows"), ({"rowCount": 1}, "1 row"), ({}, unknown)]
    cases += [({"rowCount": v}, unknown) for v in (None, "100000", True, False, -1, 2.5)]
    for name, call in ROUTES:
        for count, rows in cases:
            task = {**DONE, "rowLimitApplied": True, **count}
            r = run(task, call)
            check(r.result == ROWS and len(r.lines) == 1 and names_the_cut(r.err, rows) and r.cut is True,
                  f"{name}, {count}: {r.result!r}, {r.err!r}, flag {r.cut!r}")
            r = run(task, call, strict=True)
            check(isinstance(r.result, cr_client.RowLimitError) and names_the_cut(str(r.result), rows)
                  and r.cut is True, f"{name}, {count}, strict: gave {r.result!r}, flag {r.cut!r}")


def test_a_failed_task_keeps_its_own_error():
    for name, call in ROUTES:
        for status in ("failed", "cancelled"):
            for strict in (False, True):
                r = run({**CUT, "status": status, "error": "boom"}, call, strict=strict)
                check(isinstance(r.result, QueryFailedError) and "boom" in str(r.result) and r.err == "",
                      f"{name}, {status}, strict={strict}: {r.result!r}, {r.err!r}")


def test_a_failed_download_comes_after_the_line():
    for name, call in ROUTES:
        r = run({k: v for k, v in CUT.items() if k != "artifactId"}, call)
        check("No artifact ID" in str(r.result) and len(r.lines) == 1 and names_the_cut(r.err, "100,000 rows"),
              f"{name}, download failed: {r.result!r}, {r.err!r}")


def test_a_task_that_runs_first():
    for name, call in ROUTES:
        r = run([{"status": "running"}, CUT], call)
        check(r.result == ROWS and len(r.lines) == 1, f"{name}, running then cut: {r.result!r}, {r.err!r}")


def test_corrupt_downloads():
    r = run(CUT, QUERY, files=[b"bad", PARQUET], format="parquet")
    check(r.result == PARQUET and len(r.lines) == 1, f"a corrupt file, then a good one: {r.result!r}, {r.err!r}")
    con = SimpleNamespace(execute=lambda sql: SimpleNamespace(fetchone=lambda: (1,)))
    r = run(CUT, lambda c: data_utils.query_parquet(c, "SELECT 1", con, "t"), answers=[ACCEPTED, ACCEPTED],
            files=[b"bad"] * 3 + [PARQUET])
    check(r.result == 1 and len(r.bodies) == 2 and len(r.lines) == 2,
          f"query_parquet, a second query: {r.result!r}, {len(r.bodies)} submits, {r.err!r}")


def test_every_cut_result_is_named():
    def twice(call, client):
        return [call(client) for _ in range(2)]

    for name, call in ROUTES:
        r = run(CUT, lambda c: twice(call, c), answers=[ACCEPTED, ACCEPTED])
        check(r.result == [ROWS, ROWS] and len(r.lines) == 2, f"{name}, twice: {r.result!r}, {r.err!r}")


def test_other_formats():
    for fmt, payload, want in (("csv", "symbol\nAAPL\n", "symbol\nAAPL\n"), ("parquet", PARQUET, PARQUET)):
        r = run(CUT, QUERY, files=[payload], format=fmt)
        check(r.result == want and len(r.lines) == 1, f"{fmt}: {r.result!r}, {r.err!r}")
        r = run(CUT, QUERY, files=[payload], format=fmt, strict=True)
        check(isinstance(r.result, cr_client.RowLimitError) and not r.downloads, f"{fmt}, strict: {r.result!r}")


def test_beside_the_plan_timeout_line():
    for name, call in ROUTES:
        r = run(CUT, call, answers=[(400, {}, over_plan(600, 120)), ACCEPTED], timeout=600)
        check(r.result == ROWS and len(r.lines) == 2 and "120" in r.lines[0]
              and names_the_cut(r.lines[-1], "100,000 rows"), f"{name}, over the plan and cut: {r.result!r}, {r.err!r}")


def test_the_flag_after_one_call():
    check(getattr(cr_client.CetaResearch(api_key="k"), "last_query_cut", "no flag") is None,
          "a new client's flag isn't None")
    whole = [{**DONE, **flag} for flag in ({}, {"rowLimitApplied": False}, {"rowLimitApplied": None},
                                           {"rowLimitApplied": "true"}, {"rowLimitApplied": 1})]
    for name, call in ROUTES:
        for strict in (False, True):
            check(run(CUT, call, strict=strict).cut is True, f"{name}, cut, strict={strict}: flag isn't True")
            for task in whole:
                r = run(task, call, strict=strict)
                check(r.cut is False, f"{name}, {task}, strict={strict}: flag {r.cut!r}")
        for task, want in ((CUT, True), (DONE, False)):
            r = run({k: v for k, v in task.items() if k != "artifactId"}, call)
            check("No artifact ID" in str(r.result) and r.cut is want,
                  f"{name}, {task}, download failed: {r.result!r}, {r.cut!r}")
    for fmt, payload in (("csv", "symbol\nAAPL\n"), ("parquet", PARQUET)):
        check(run(CUT, QUERY, files=[payload], format=fmt).cut is True, f"{fmt}, cut: flag isn't True")
    con = SimpleNamespace(execute=lambda sql: SimpleNamespace(fetchone=lambda: (1,)))
    for tasks, answers, files, want in (([CUT], [ACCEPTED], [PARQUET], True),
                                        ([CUT, DONE], [ACCEPTED] * 2, [b"bad"] * 3 + [PARQUET], False),
                                        ([CUT], [ACCEPTED, REFUSED], [b"bad"] * 3, None)):
        r = run(tasks, lambda c: data_utils.query_parquet(c, "SELECT 1", con, "t"), answers=answers, files=files)
        check(len(r.bodies) == len(answers) and r.cut is want,
              f"query_parquet, {len(answers)} submits: {r.result!r}, {len(r.bodies)} sent, flag {r.cut!r}, not {want}")


def test_the_flag_forgets_the_last_call():
    ended = [({**CUT, "status": status, "error": "boom"}, [ACCEPTED] * 2, {}, QueryFailedError)
             for status in ("failed", "cancelled", "execution_timed_out", "wait_timed_out")]
    cases = ended + [(None, [ACCEPTED, REFUSED], {}, CetaResearchError),
                     (None, [ACCEPTED], {"timeout": -1}, ValueError),
                     (None, [ACCEPTED], {"limit": 5}, FutureWarning)]
    for name, call in ROUTES:
        for first, was in ((CUT, True), (DONE, False)):
            seen = []

            def twice(client, **kw):
                call(client)
                seen.append(getattr(client, "last_query_cut", "no flag"))
                if "limit" in kw:
                    warnings.simplefilter("error")
                return call(client, **kw)

            r = run([first, DONE if was else CUT], twice, answers=[ACCEPTED] * 2)
            check(r.result == ROWS and r.cut is (not was), f"{name}, {was} then {not was}: {r.result!r}, {r.cut!r}")
            for task, answers, kw, error in cases:
                r = run([first] + ([task] if task else []), twice, answers=answers, **kw)
                check(isinstance(r.result, error) and r.cut is None,
                      f"{name}, {was}, then {task or kw or 'refused'}: {r.result!r}, flag {r.cut!r}")
            with mock.patch.object(cr_client.CetaResearch, "_poll",
                                   side_effect=[first, {**CUT, "status": "poll_timeout"}]):
                r = run(first, twice, answers=[ACCEPTED] * 2)
            check(isinstance(r.result, QueryTimeoutError if name == "query" else QueryFailedError) and r.cut is None,
                  f"{name}, {was}, then the poll ran out: {r.result!r}, flag {r.cut!r}")
            check(seen == [was] * len(seen) and len(seen) == len(cases) + 2, f"{name}: first flags {seen!r}, not {was}")


def test_no_limit_is_sent():
    for name, call in ROUTES:
        for kw in ({}, {"limit": None}):
            r = run(DONE, call, **kw)
            check(r.bodies and "limit" not in r.bodies[0]["options"], f"{name}({kw}): sent {r.bodies!r}")
            check(not r.warned and r.err == "", f"{name}({kw}): warned {r.warned!r}, stderr {r.err!r}")


def test_a_limit_argument_warns_the_caller():
    # Each call sits on its lambda's one line, so the lambda's first line is where the warning must point.
    calls = [("query", lambda c, n: c.query("SELECT 1", limit=n)),
             ("query positional", lambda c, n: c.query("SELECT 1", 45, n, "csv")),
             ("_submit", lambda c, n: c._submit("SELECT 1", limit=n)),
             ("_submit positional", lambda c, n: c._submit("SELECT 1", 45, n, "csv", 4096, 2)),
             ("query_saved", lambda c, n: c.query_saved(7, limit=n)),
             ("query_saved positional", lambda c, n: c.query_saved(7, {"a": 1}, 45, n, 4096, 2))]
    for name, call in calls:
        for n in (5, 0):
            r = run(DONE, lambda c: call(c, n))
            label = f"{name}, limit={n}"
            check(len(r.warned) == 1 and "limit does nothing" in str(r.warned[0].message)
                  and "LIMIT" in str(r.warned[0].message), f"{label}: warned {[str(w.message) for w in r.warned]!r}")
            check(all(Path(w.filename).resolve() == Path(__file__).resolve() and w.lineno == call.__code__.co_firstlineno
                      for w in r.warned), f"{label}: warned at {[(w.filename, w.lineno) for w in r.warned]!r}")
            check(len(r.bodies) == 1 and "limit" not in r.bodies[0]["options"], f"{label}: sent {r.bodies!r}")
            if "positional" in name and r.bodies:
                body = r.bodies[0]
                check(body["options"]["timeout"] == 45, f"{label}: options {body!r}")
                check(name.startswith("query_saved") or body["options"].get("format") == "csv", f"{label}: {body!r}")
                want = {"executionTimeoutSeconds": 45}
                if name != "query positional":
                    want.update(memoryMb=4096, threads=2)
                check(body["resources"] == want, f"{label}: resources {body!r}")


def test_query_parquet_keeps_its_limit():
    calls = []
    client = SimpleNamespace(query=lambda sql, **kw: calls.append(kw) or b"")
    con = SimpleNamespace(execute=lambda sql: None)
    with warnings.catch_warnings(record=True) as warned:
        warnings.simplefilter("always")
        data_utils.query_parquet(client, "SELECT 1", con, "t", limit=5)
        data_utils.query_parquet(client, "SELECT 1", con, "t", False, 5, 60)
    check(len(calls) == 2 and not any("limit" in kw for kw in calls), f"query_parquet: passed {calls!r}")
    check(calls[-1].get("timeout") == 60 and not warned, f"query_parquet: {calls!r}, {warned!r}")


def limit_calls(src):
    """Lines of src that pass limit to a client call or put one in a request's options, code in strings included."""
    found = []
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, ast.Call) and getattr(node.func, "attr", None) in CLIENT_CALLS:
            place = CLIENT_CALLS[node.func.attr]
            if any(k.arg == "limit" for k in node.keywords) or (place is not None and len(node.args) > place):
                found.append(node.lineno)
        elif isinstance(node, ast.Dict):
            for key, value in zip(node.keys, node.values):
                if getattr(key, "value", None) == "options" and isinstance(value, ast.Dict) \
                        and any(getattr(k, "value", None) == "limit" for k in value.keys):
                    found.append(node.lineno)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str) and "import requests" in node.value:
            with contextlib.suppress(SyntaxError):   # prose, not code
                found += [node.lineno + n - 1 for n in limit_calls(node.value)]
    return found


def test_no_call_in_the_repo_passes_a_limit():
    sample = ('c.query(q, limit=5)\nx = {"options": {"limit": 5}}\ny = """import requests\nc._submit(q, limit=5)"""\n'
              'c.query(q, 45, 5)\nc._submit(q, 45, 5)\nc.query_saved(7, {}, 45, 5)\n'
              'c.query(q, 45)\nc._submit(q, 45)\nc.query_saved(7, {}, 45)\n')
    check(sorted(limit_calls(sample)) == [1, 2, 4, 5, 6, 7], f"the scan of its sample found {limit_calls(sample)}")
    root = Path(cr_client.__file__).resolve().parent
    files = [p for p in sorted(root.rglob("*.py"))
             if not p.name.startswith("test_") and not any(part.startswith(".") for part in p.relative_to(root).parts)]
    check(len(files) > 100, f"the scan read {len(files)} files")
    for path in files:
        for line in limit_calls(path.read_text(encoding="utf-8")):
            check(False, f"{path.relative_to(root)}:{line} passes a limit that does nothing")


def main():
    for test in (
        test_a_cut_result_prints_one_line,
        test_strict_raises_before_the_download,
        test_a_whole_result_says_nothing,
        test_row_counts,
        test_a_failed_task_keeps_its_own_error,
        test_a_failed_download_comes_after_the_line,
        test_a_task_that_runs_first,
        test_corrupt_downloads,
        test_every_cut_result_is_named,
        test_other_formats,
        test_beside_the_plan_timeout_line,
        test_the_flag_after_one_call,
        test_the_flag_forgets_the_last_call,
        test_no_limit_is_sent,
        test_a_limit_argument_warns_the_caller,
        test_query_parquet_keeps_its_limit,
        test_no_call_in_the_repo_passes_a_limit,
    ):
        try:
            test()
        except Exception as e:  # noqa: BLE001
            FAILS.append(f"{test.__name__}: crashed with {type(e).__name__}: {e}")
    if FAILS:
        print(f"test_cr_client_row_limit: FAIL ({len(FAILS)} failures)")
        for f in FAILS:
            print("  ", f)
        sys.exit(1)
    print(f"test_cr_client_row_limit: OK ({CHECKS} checks)")


if __name__ == "__main__":
    main()
