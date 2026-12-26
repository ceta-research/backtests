#!/usr/bin/env python3
"""Offline loopback tests for the timeout, memory and threads cr_client sends with a query.

Uses a local 127.0.0.1 server (no external network). Verifies, for query() and query_saved():
- No timeout sends no executionTimeoutSeconds, so the plan's default applies.
- An explicit timeout is sent in whole seconds, rounded up, beside memory and threads.
- A bad timeout raises ValueError before any request.
- A timeout over the plan's limit is resubmitted once at that limit, with one line on stderr,
  and no other refusal is resubmitted.
- Polling follows the caller's timeout, and a saved query with no task ID raises.
- data_utils.query_parquet() passes a timeout on only when it was given one.

Usage:
    python scripts/test_cr_client_resources.py [repo root]
"""

import contextlib
import io
import json
import sys
import warnings
from pathlib import Path
from types import SimpleNamespace

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_cr_client_session import LocalServer, make_client  # noqa: E402  (puts the root on sys.path)

import cr_client  # noqa: E402
import data_utils  # noqa: E402
from cr_client import CetaResearchError, QueryFailedError, QueryTimeoutError  # noqa: E402

FAILS = []
CHECKS = 0
ROWS = [{"symbol": "AAPL"}]
ADHOC = "/api/v1/data-explorer/execute"
SAVED = "/api/v1/data-explorer/queries/7/execute"
ACCEPTED = (202, {}, {"taskId": "task-12345678"})
BAD_TIMEOUTS = [True, False, "10", float("nan"), float("inf"), float("-inf"), 0, -1, -0.5,
                (5, 5), 10 ** 400, 2147483648]


def check(ok, msg):
    global CHECKS
    CHECKS += 1
    if not ok:
        FAILS.append(msg)


def over_plan(sent, limit, code="BAD_REQUEST", tail=""):
    message = (f"Resource limit validation failed: execution timeout {sent} seconds "
               f"exceeds tier limit of {limit} seconds for free tier{tail}")
    return {"error": code, "message": message, "details": {"statusCode": 400}}


class Api:
    """A loopback API that answers each submit from a list, then completes the task.

    task is the polled task, or a list of them, and files the downloads' bodies. Each list is served in
    order, its last entry from then on.
    """

    def __init__(self, answers, task=None, files=None):
        self.answers = list(answers)
        self.tasks = list(task) if isinstance(task, list) else [task or {"status": "completed", "artifactId": "art-1"}]
        self.files = list(files or [ROWS])
        self.server = LocalServer(self._answer)

    def _answer(self, rec):
        path = rec["path"]
        if path in (ADHOC, SAVED):
            # A submit past the list is one too many: 599 fails the call at once.
            return self.answers.pop(0) if self.answers else (599, {}, {"error": "extra submit"})
        if path.startswith("/api/v1/data-explorer/tasks/"):
            return 200, {}, self._next(self.tasks)
        if path.startswith("/api/v1/data-explorer/artifacts/"):
            return 200, {}, {"available": True, "url": f"{self.server.url}/result.json"}
        if path == "/result.json":
            return 200, {}, self._next(self.files)
        return 404, {}, {"error": f"unexpected {path}"}

    @staticmethod
    def _next(items):
        return items.pop(0) if len(items) > 1 else items[0]

    def __enter__(self):
        self.server.__enter__()
        self.client = make_client(f"{self.server.url}/api/v1")
        return self

    def __exit__(self, *exc):
        self.server.__exit__(*exc)

    @property
    def bodies(self):
        return [json.loads(r["body"]) for r in self.server.requests if r["path"] in (ADHOC, SAVED)]

    @property
    def polls(self):
        return [r["path"] for r in self.server.requests if "/tasks/" in r["path"]]


def adhoc(client, **kw):
    return client.query("SELECT 1", **kw)


def saved(client, **kw):
    return client.query_saved(7, **kw)


ROUTES = (("query", adhoc), ("query_saved", saved))


def run(answers, call, **kw):
    """(result or exception, bodies, polls, stderr) of one call against the given answers."""
    err = io.StringIO()
    with Api(answers) as api, contextlib.redirect_stderr(err):
        try:
            out = call(api.client, **kw)
        except Exception as e:  # noqa: BLE001
            out = e
        return out, api.bodies, api.polls, err.getvalue()


def test_no_timeout_sends_none():
    for name, call in ROUTES:
        for kw in ({}, {"timeout": None}):
            out, bodies, _, err = run([ACCEPTED], call, **kw)
            check(out == ROWS, f"{name}({kw}): returned {out!r}")
            check(len(bodies) == 1 and "resources" not in bodies[0], f"{name}({kw}): sent {bodies!r}")
            check(bodies and bodies[0]["options"]["timeout"] == 300, f"{name}({kw}): options {bodies!r}")
            check(err == "", f"{name}({kw}): stderr {err!r}")


def test_explicit_settings_are_sent():
    cases = [
        ({"timeout": 600}, {"executionTimeoutSeconds": 600}),
        ({"timeout": 300}, {"executionTimeoutSeconds": 300}),
        ({"timeout": 0.5}, {"executionTimeoutSeconds": 1}),
        ({"timeout": 90.2}, {"executionTimeoutSeconds": 91}),
        ({"timeout": 2147483647}, {"executionTimeoutSeconds": 2147483647}),
        ({"timeout": 60, "memory_mb": 8192, "threads": 3},
         {"executionTimeoutSeconds": 60, "memoryMb": 8192, "threads": 3}),
        ({"memory_mb": 8192}, {"memoryMb": 8192}),
        ({"threads": 3}, {"threads": 3}),
    ]
    for name, call in ROUTES:
        for kw, want in cases:
            out, bodies, _, _ = run([ACCEPTED], call, **kw)
            check(out == ROWS, f"{name}({kw}): returned {out!r}")
            got = bodies[0].get("resources") if bodies else None
            check(got == want, f"{name}({kw}): resources {got!r}")
            sent = (got or {}).get("executionTimeoutSeconds", 300)
            check(type(sent) is int, f"{name}({kw}): sent a {type(sent).__name__}")
            check(bodies and bodies[0]["options"]["timeout"] == sent, f"{name}({kw}): options {bodies!r}")


def test_submit_and_positional_calls():
    # The positional limit warns that it does nothing: test_cr_client_row_limit.py checks that warning.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", FutureWarning)
        submit_and_positional_calls()


def submit_and_positional_calls():
    with Api([ACCEPTED, ACCEPTED]) as api:
        check(api.client._submit("SELECT 1", timeout=180) == "task-12345678", "_submit: task ID")
        api.client._submit("SELECT 1", 45, 10, "parquet", 4096, 2)
        first, second = api.bodies
        check(first["resources"] == {"executionTimeoutSeconds": 180}, f"_submit: {first!r}")
        check(second["options"] == {"timeout": 45, "format": "parquet"}, f"_submit positional: {second!r}")
        check(second["resources"] == {"executionTimeoutSeconds": 45, "memoryMb": 4096, "threads": 2},
              f"_submit positional: {second!r}")
    with Api([ACCEPTED]) as api:
        api.client._submit("SELECT 1")
        body = api.bodies[0]
        check("resources" not in body and body["options"]["timeout"] == 300, f"_submit with no timeout: {body!r}")
    with Api([ACCEPTED]) as api:
        api.client.query_saved(7, {"a": 1}, 60, 10)
        body = api.bodies[0]
        check(body["parameters"] == {"a": 1}, f"query_saved positional: {body!r}")
        check(body["options"] == {"timeout": 60}, f"query_saved positional: {body!r}")
        check(body["resources"] == {"executionTimeoutSeconds": 60}, f"query_saved positional: {body!r}")


def test_bad_timeouts_send_nothing():
    for name, call in ROUTES:
        for bad in BAD_TIMEOUTS:
            out, bodies, _, _ = run([ACCEPTED], call, timeout=bad)
            label = f"{name}(timeout={str(bad)[:20]})"
            check(isinstance(out, ValueError), f"{label}: gave {type(out).__name__}")
            check(bodies == [], f"{label}: sent {len(bodies)} submits")


def test_over_plan_resubmits_once():
    for name, call in ROUTES:
        kw = {"timeout": 600, "memory_mb": 2048, "threads": 1}
        out, bodies, _, err = run([(400, {}, over_plan(600, 120)), ACCEPTED], call, **kw)
        check(out == ROWS, f"{name} over the plan: gave {out!r}")
        check(len(bodies) == 2, f"{name} over the plan: {len(bodies)} submits")
        if len(bodies) == 2:
            want = json.loads(json.dumps(bodies[0]))
            want["options"]["timeout"] = 120
            want["resources"]["executionTimeoutSeconds"] = 120
            check(bodies[0]["resources"]["executionTimeoutSeconds"] == 600, f"{name}: first {bodies[0]!r}")
            check(bodies[1] == want, f"{name} over the plan: second {bodies[1]!r}")
        lines = err.strip().splitlines()
        check(len(lines) == 1 and "600" in err and "120" in err, f"{name} over the plan: stderr {err!r}")

        # The second answer is final, even when it is the same refusal with a lower limit.
        answers = [(400, {}, over_plan(600, 120)), (400, {}, over_plan(120, 60)), ACCEPTED]
        out, bodies, polls, _ = run(answers, call, timeout=600)
        check(isinstance(out, CetaResearchError) and "limit of 60 seconds" in str(out), f"{name} refused twice: {out!r}")
        check(len(bodies) == 2 and not polls, f"{name} refused twice: {len(bodies)} submits, {len(polls)} polls")


def test_other_refusals_are_final():
    memory = {"error": "BAD_REQUEST", "message": "Resource limit validation failed: memory limit 16384 MB "
                                                 "exceeds tier limit of 3072 MB for free tier"}
    threads = {"error": "BAD_REQUEST", "message": "Resource limit validation failed: thread count 6 "
                                                  "exceeds tier limit of 1 for free tier"}
    refusals = [
        ("memory", 400, memory),
        ("threads", 400, threads),
        ("another code", 400, over_plan(600, 120, code="VALIDATION_ERROR")),
        ("another status", 422, over_plan(600, 120)),
        ("malformed JSON", 400, json.dumps(over_plan(600, 120))[:-1]),
        ("a JSON list", 400, [over_plan(600, 120)]),
        ("a message that isn't text", 400, {"error": "BAD_REQUEST", "message": 7}),
        ("another first number", 400, over_plan(900, 120)),
        ("a limit of 0", 400, over_plan(600, 0)),
        ("the same limit", 400, over_plan(600, 600)),
        ("a higher limit", 400, over_plan(600, 900)),
        ("non-ASCII digits", 400, over_plan(600, "١٢٠")),
        ("text after the sentence", 400, over_plan(600, 120, tail=" and memory limit exceeded")),
        ("no credits", 402, {"error": "INSUFFICIENT_CREDITS", "message": "no credits"}),
        ("a server error", 500, {"error": "INTERNAL_ERROR", "message": "failed"}),
    ]
    for name, call in ROUTES:
        for label, status, payload in refusals:
            out, bodies, polls, err = run([(status, {}, payload), ACCEPTED], call, timeout=600)
            check(isinstance(out, CetaResearchError) and f"Submit failed ({status})" in str(out),
                  f"{name}, {label}: gave {out!r}")
            check(len(bodies) == 1 and not polls, f"{name}, {label}: {len(bodies)} submits, {len(polls)} polls")
            check(err == "", f"{name}, {label}: stderr {err!r}")

        # A refusal of a call that sent no timeout has nothing to lower.
        out, bodies, _, _ = run([(400, {}, over_plan(300, 120)), ACCEPTED], call)
        check(isinstance(out, CetaResearchError) and len(bodies) == 1, f"{name}, no timeout sent: {out!r}")


def test_failures_on_either_submit():
    limited = (429, {"Retry-After": "17"}, {"error": "RATE_LIMITED"})
    for name, call in ROUTES:
        for first in ([], [(400, {}, over_plan(600, 120))]):
            where = f"{name}, submit {len(first) + 1}"
            out, bodies, polls, _ = run(first + [limited, ACCEPTED], call, timeout=600)
            check(isinstance(out, CetaResearchError) and "Retry after 17s" in str(out), f"{where}, 429: {out!r}")
            check(len(bodies) == len(first) + 1 and not polls, f"{where}, 429: {len(bodies)} submits")
            for status in (402, 500):
                out, bodies, polls, _ = run(first + [(status, {}, {"error": "X"}), ACCEPTED], call, timeout=600)
                check(isinstance(out, CetaResearchError) and f"({status})" in str(out), f"{where}, {status}: {out!r}")
                check(len(bodies) == len(first) + 1 and not polls, f"{where}, {status}: {len(bodies)} submits")


def test_saved_task_id():
    for payload in ({}, {"taskId": ""}, {"taskId": None}):
        out, bodies, polls, _ = run([(202, {}, payload)], saved)
        check(isinstance(out, CetaResearchError) and "task" in str(out).lower(), f"saved answer {payload!r}: {out!r}")
        check(len(bodies) == 1 and not polls, f"saved answer {payload!r}: polled {polls!r}")
    out, _, polls, _ = run([(202, {"X-Task-ID": "task-header"}, {"taskId": ""})], saved)
    check(out == ROWS and polls == ["/api/v1/data-explorer/tasks/task-header"], f"header task ID: {out!r}, {polls!r}")


def test_poll_deadline_follows_the_caller():
    refused = (400, {}, over_plan(600, 120))
    cases = [([ACCEPTED], {}, 330), ([ACCEPTED], {"timeout": 60}, 90), ([refused, ACCEPTED], {"timeout": 600}, 630)]
    real_time, real_interval = cr_client.time, cr_client.DEFAULT_POLL_INTERVAL
    cr_client.DEFAULT_POLL_INTERVAL = 10
    try:
        for name, call in ROUTES:
            for answers, kw, want in cases:
                clock = {"now": 1000.0}

                def sleep(seconds, clock=clock):
                    clock["now"] += seconds

                cr_client.time = SimpleNamespace(time=lambda clock=clock: clock["now"], sleep=sleep)
                with Api(answers, task={"status": "running"}) as api, contextlib.redirect_stderr(io.StringIO()):
                    try:
                        call(api.client, **kw)
                        check(False, f"{name}({kw}): a task that never ends returned")
                    except (QueryTimeoutError, QueryFailedError) as e:
                        check("None" not in str(e), f"{name}({kw}): error {e}")
                waited = clock["now"] - 1000.0
                check(waited == want, f"{name}({kw}): polled for {waited} s, not {want}")
    finally:
        cr_client.time, cr_client.DEFAULT_POLL_INTERVAL = real_time, real_interval


def test_query_parquet_passes_the_timeout_on():
    class Client:
        def __init__(self):
            self.calls = []

        def query(self, sql, **kw):
            self.calls.append(kw)
            return b""

    con = SimpleNamespace(execute=lambda sql: None)
    for kw, want in (({}, None), ({"timeout": 600}, 600)):
        client = Client()
        data_utils.query_parquet(client, "SELECT 1", con, "t", **kw)
        check(len(client.calls) == 1 and client.calls[0].get("timeout") == want, f"query_parquet({kw}): {client.calls!r}")


def main():
    for test in (
        test_no_timeout_sends_none,
        test_explicit_settings_are_sent,
        test_submit_and_positional_calls,
        test_bad_timeouts_send_nothing,
        test_over_plan_resubmits_once,
        test_other_refusals_are_final,
        test_failures_on_either_submit,
        test_saved_task_id,
        test_poll_deadline_follows_the_caller,
        test_query_parquet_passes_the_timeout_on,
    ):
        try:
            test()
        except Exception as e:  # noqa: BLE001
            FAILS.append(f"{test.__name__}: crashed with {type(e).__name__}: {e}")
    if FAILS:
        print(f"test_cr_client_resources: FAIL ({len(FAILS)} failures)")
        for f in FAILS:
            print("  ", f)
        sys.exit(1)
    print(f"test_cr_client_resources: OK ({CHECKS} checks)")


if __name__ == "__main__":
    main()
