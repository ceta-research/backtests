#!/usr/bin/env python3
"""Offline loopback tests for the timeout, memory and threads cr_client sends with a query.

Uses a local 127.0.0.1 server (no external network). Verifies, for query() and query_saved():
- No timeout sends no executionTimeoutSeconds, so the plan's default applies.
- An explicit timeout is sent in whole seconds, rounded up, beside memory and threads.
- A bad timeout raises ValueError before any request.
- A timeout, memory or thread request over the plan's limit is resubmitted at that limit, with one line
  on stderr a setting, and no other refusal is resubmitted. Later calls on the client start at the limit.
- Every size the repo's scripts ask for runs on every plan.
- A lowered query that times out or runs out of memory says what it asked for and what the client lowered it to.
- Polling follows the caller's timeout, and a saved query with no task ID raises.
- data_utils.query_parquet() passes a timeout on only when it was given one.

Usage:
    python scripts/test_cr_client_resources.py [repo root]
"""

import ast
import contextlib
import io
import itertools
import json
import re
import sys
import warnings
from pathlib import Path
from types import SimpleNamespace

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_cr_client_session import LocalServer, make_client  # noqa: E402  (puts the root on sys.path)

import requests  # noqa: E402

import cr_client  # noqa: E402
import data_utils  # noqa: E402
from cr_client import CetaResearchError, QueryFailedError, QueryTimeoutError  # noqa: E402

FAILS = []
CHECKS = 0
ROWS = [{"symbol": "AAPL"}]
ADHOC = "/api/v1/data-explorer/execute"
SAVED = "/api/v1/data-explorer/queries/7/execute"
ACCEPTED = (202, {}, {"taskId": "task-12345678"})
ROOT = Path(cr_client.__file__).resolve().parent
SECONDS, MEMORY, THREADS = "executionTimeoutSeconds", "memoryMb", "threads"
ARGS = {SECONDS: "timeout", MEMORY: "memory_mb", THREADS: "threads"}
# The API's sentence for each setting, in the order it checks them.
SENTENCES = {
    SECONDS: "execution timeout {} seconds exceeds tier limit of {} seconds",
    MEMORY: "memory limit {} MB exceeds tier limit of {} MB",
    THREADS: "thread limit {} exceeds tier limit of {} threads",
}
PLANS = {  # GET /resource-limits, 26 Dec 2026
    "free": {SECONDS: 120, MEMORY: 3072, THREADS: 1},
    "basic": {SECONDS: 120, MEMORY: 4096, THREADS: 2},
    "standard": {SECONDS: 300, MEMORY: 8192, THREADS: 3},
    "premium": {SECONDS: 600, MEMORY: 16384, THREADS: 6},
    "enterprise": {SECONDS: 900, MEMORY: 16384, THREADS: 6},
}
OUT_OF_MEMORY = ("[MEMORY_LIMIT_EXCEEDED] Query exceeded resource limits. Increase memory and/or disk allocation "
                 "in query settings, or add filters to reduce data processed")
BAD_TIMEOUTS = [True, False, "10", float("nan"), float("inf"), float("-inf"), 0, -1, -0.5,
                (5, 5), 10 ** 400, 2147483648]


def check(ok, msg):
    global CHECKS
    CHECKS += 1
    if not ok:
        FAILS.append(msg)


def over_plan(sent, limit, code="BAD_REQUEST", tail="", setting=SECONDS):
    sentence = SENTENCES[setting].format(sent, limit)
    message = f"Resource limit validation failed: {sentence} for free tier{tail}"
    return {"error": code, "message": message, "details": {"statusCode": 400}}


def plan_answer(caps):
    """The API's answer to a submit on a plan with these caps: its first refusal, or a task."""
    def answer(body):
        for setting in SENTENCES:
            sent = body.get("resources", {}).get(setting)
            if sent is not None and sent > caps[setting]:
                return 400, {}, over_plan(sent, caps[setting], setting=setting)
        return ACCEPTED
    return answer


class Api:
    """A loopback API that answers each submit from a list, or with a function of its body, then completes the task.

    task is the polled task, or a list of them, and files the downloads' bodies. Each list is served in
    order, its last entry from then on.
    """

    def __init__(self, answers, task=None, files=None):
        self.answers = answers if callable(answers) else list(answers)
        self.tasks = list(task) if isinstance(task, list) else [task or {"status": "completed", "artifactId": "art-1"}]
        self.files = list(files or [ROWS])
        self.server = LocalServer(self._answer)

    def _answer(self, rec):
        path = rec["path"]
        if path in (ADHOC, SAVED):
            if callable(self.answers):
                return self.answers(json.loads(rec["body"]))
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
    disk = {"error": "BAD_REQUEST", "message": "Resource limit validation failed: disk limit 600 MB "
                                               "exceeds tier limit of 120 MB for free tier"}
    refusals = [
        ("disk", 400, disk),
        ("memory not sent", 400, over_plan(600, 120, setting=MEMORY)),
        ("threads not sent", 400, over_plan(600, 120, setting=THREADS)),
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
        ("11 digits", 400, over_plan(600, "00000000120")),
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

        for setting in (MEMORY, THREADS):
            for label, status, payload in (
                ("another number", 400, over_plan(9, 2, setting=setting)),
                ("another code", 400, over_plan(8, 2, code="VALIDATION_ERROR", setting=setting)),
                ("another status", 422, over_plan(8, 2, setting=setting)),
                ("a limit of 0", 400, over_plan(8, 0, setting=setting)),
                ("the same limit", 400, over_plan(8, 8, setting=setting)),
                ("a higher limit", 400, over_plan(8, 9, setting=setting)),
                ("text after the sentence", 400, over_plan(8, 2, tail=" too", setting=setting)),
            ):
                out, bodies, polls, err = run([(status, {}, payload), ACCEPTED], call, **{ARGS[setting]: 8})
                check(isinstance(out, CetaResearchError) and f"Submit failed ({status})" in str(out)
                      and len(bodies) == 1 and not polls and err == "", f"{name}, {setting}, {label}: {out!r}, {err!r}")

        # A refusal of a call that sent no timeout has nothing to lower.
        out, bodies, _, _ = run([(400, {}, over_plan(300, 120)), ACCEPTED], call)
        check(isinstance(out, CetaResearchError) and len(bodies) == 1, f"{name}, no timeout sent: {out!r}")


def test_memory_and_threads_over_plan():
    for name, call in ROUTES:
        for setting, sent, limit in ((MEMORY, 16384, 3072), (THREADS, 6, 1)):
            kw = {"timeout": 60, "memory_mb": 16384, "threads": 6}
            refusal = (400, {}, over_plan(sent, limit, setting=setting))
            out, bodies, _, err = run([refusal, ACCEPTED], call, **kw)
            first = {SECONDS: 60, MEMORY: 16384, THREADS: 6}
            check(out == ROWS and [b["resources"] for b in bodies] == [first, {**first, setting: limit}],
                  f"{name}, {setting} over the plan: {out!r}, {bodies!r}")
            check(len(bodies) == 2 and bodies[1]["options"] == bodies[0]["options"], f"{name}, {setting}: {bodies!r}")
            check(len(err.splitlines()) == 1 and str(sent) in err and str(limit) in err, f"{name}, {setting}: {err!r}")

            # The second refusal of one setting is final, even with a lower limit.
            again = (400, {}, over_plan(limit, limit - 1, setting=setting))
            if limit > 1:
                out, bodies, polls, _ = run([refusal, again, ACCEPTED], call, **kw)
                check(isinstance(out, CetaResearchError) and f"of {limit - 1} MB" in str(out) and len(bodies) == 2
                      and not polls, f"{name}, {setting} refused twice: {out!r}, {len(bodies)} submits")


QUERY_CALLS = ("query", "query_saved", "query_parquet", "_query", "_submit")


def sizes_in_repo():
    """Each memory, thread and timeout number a script passes by name, or holds in a constant or dict for it."""
    found = {setting: set() for setting in ARGS}
    names = {MEMORY: r"(.*_)?memory_?mb", THREADS: r"(.*_)?threads", SECONDS: "timeout"}
    for path in [*ROOT.glob("*.py"), *ROOT.glob("*/*.py")]:
        if path.name.startswith("test_") or path.name in ("cr_client.py", "generate_charts.py"):
            continue
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            pairs = []
            if isinstance(node, ast.Call) and (getattr(node.func, "attr", getattr(node.func, "id", None)) in QUERY_CALLS
                                               or any(k.arg in ("memory_mb", "threads") for k in node.keywords)):
                pairs = [(k.arg or "", k.value) for k in node.keywords]
            elif isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name):
                pairs = [(node.targets[0].id, node.value)]
            elif isinstance(node, ast.Dict):
                pairs = [(k.value, v) for k, v in zip(node.keys, node.values)
                         if isinstance(k, ast.Constant) and isinstance(k.value, str)]
            for key, value in pairs:
                for setting, pattern in names.items():
                    if (re.fullmatch(pattern, key, re.IGNORECASE) and isinstance(value, ast.Constant)
                            and type(value.value) is int):
                        found[setting].add(value.value)
    return found


def test_every_size_runs_on_every_plan():
    sizes = sizes_in_repo()
    check({4096, 16384} <= sizes[MEMORY] and {2, 6} <= sizes[THREADS] and {60, 600, 900} <= sizes[SECONDS],
          f"the scan missed sizes: {sizes!r}")
    requests = [{s: n for s, n in zip(SENTENCES, asked) if n is not None}
                for asked in itertools.product(*(sorted(sizes[s]) + [None] for s in SENTENCES))]
    for plan, caps in PLANS.items():
        with Api(plan_answer(caps)) as api:
            for (name, call), want in itertools.product(ROUTES, requests):
                client, err = make_client(api.client.base_url), io.StringIO()
                with contextlib.redirect_stderr(err):
                    try:
                        out = call(client, **{ARGS[s]: n for s, n in want.items()})
                    except CetaResearchError as e:
                        out = e
                bodies = api.bodies
                used = {s: min(n, caps[s]) for s, n in want.items()}
                lowered = sum(used[s] != want[s] for s in want)
                label = f"{plan}, {name}, {want}"
                check(out == ROWS and len(bodies) == 1 + lowered, f"{label}: {out!r} after {len(bodies)} submits")
                check(bodies[-1].get("resources", {}) == used, f"{label}: ran with {bodies[-1]!r}")
                check(bodies[-1]["options"]["timeout"] == used.get(SECONDS, 300), f"{label}: {bodies[-1]!r}")
                check(len(err.getvalue().splitlines()) == lowered, f"{label}: stderr {err.getvalue()!r}")
                api.server.requests.clear()


def on_one_client(answers, calls, **api):
    """[(result or exception, its submits' bodies, stderr)] of each call on one client."""
    seen = []
    with Api(answers, **api) as server:
        for call, kw in calls:
            before, err = len(server.bodies), io.StringIO()
            with contextlib.redirect_stderr(err):
                try:
                    out = call(server.client, **kw)
                except Exception as e:  # noqa: BLE001
                    out = e
            seen.append((out, server.bodies[before:], err.getvalue()))
    return seen


def test_the_client_remembers_the_plan():
    big = {"timeout": 600, "memory_mb": 16384, "threads": 6}
    for (first_name, first), (name, call) in itertools.product(ROUTES, ROUTES):
        label = f"{first_name} then {name}"
        cold, warm, small, bare, one = on_one_client(plan_answer(PLANS["basic"]), [
            (first, big), (call, big), (call, {"timeout": 60, "memory_mb": 2048, "threads": 1}),
            (call, {}), (call, {"memory_mb": 16384})])
        check(cold[0] == ROWS and len(cold[1]) == 4 and len(cold[2].splitlines()) == 3, f"{label}, first: {cold!r}")
        check(warm[0] == ROWS and [b["resources"] for b in warm[1]] == [PLANS["basic"]], f"{label}: {warm!r}")
        check(warm[1][0]["options"]["timeout"] == 120 and warm[2] == "", f"{label}: {warm!r}")
        check([b["resources"] for b in small[1]] == [{SECONDS: 60, MEMORY: 2048, THREADS: 1}], f"{label}: {small!r}")
        check(len(bare[1]) == 1 and "resources" not in bare[1][0] and bare[1][0]["options"]["timeout"] == 300,
              f"{label}, no sizes: {bare!r}")
        check([b["resources"] for b in one[1]] == [{MEMORY: 4096}], f"{label}, memory alone: {one!r}")
    first, second = (on_one_client(plan_answer(PLANS["free"]), [(adhoc, big)])[0] for _ in range(2))
    check(len(first[1]) == len(second[1]) == 4, f"a new client doesn't learn for itself: {second!r}")


def test_a_plan_that_goes_down():
    big = {"timeout": 600, "memory_mb": 16384, "threads": 6}
    caps = dict(PLANS["standard"])
    with Api(plan_answer(caps)) as api, contextlib.redirect_stderr(io.StringIO()) as err:
        api.client.query("SELECT 1", **big)
        caps.update(PLANS["free"])
        lines, before = len(err.getvalue().splitlines()), len(api.bodies)
        check(api.client.query("SELECT 1", **big) == ROWS, "the plan went down: no result")
        bodies = api.bodies[before:]
        check(len(bodies) == 4 and bodies[0]["resources"] == PLANS["standard"]
              and bodies[-1]["resources"] == PLANS["free"], f"the plan went down: {bodies!r}")
        check(len(err.getvalue().splitlines()) == lines + 3, f"the plan went down: {err.getvalue()!r}")
        api.client.query("SELECT 1", **big)
        check([b["resources"] for b in api.bodies[before + 4:]] == [PLANS["free"]], "the lower plan isn't remembered")


def test_odd_types_go_as_they_are():
    refused = (400, {}, {"error": "BAD_REQUEST", "message": "Invalid request body"})
    for (name, call), setting in itertools.product(ROUTES, (MEMORY, THREADS)):
        for odd in (True, 6.5, "6", "6.*", 0, -1):
            learn = (400, {}, over_plan(16384, 1, setting=setting))
            # 16384 is over both settings' limit here, so the client holds a limit of 1 for the second call.
            (_, bodies, _), warm = on_one_client([learn, ACCEPTED, refused], [
                (call, {ARGS[setting]: 16384}), (call, {ARGS[setting]: odd})])
            cold = on_one_client([refused], [(call, {ARGS[setting]: odd})])[0]
            check(len(bodies) == 2, f"{name}, {setting}: nothing learned")
            for state, (out, sent, err) in (("warm", warm), ("cold", cold)):
                check(isinstance(out, CetaResearchError) and "Submit failed (400)" in str(out) and len(sent) == 1
                      and sent[0]["resources"] == {setting: odd} and type(sent[0]["resources"][setting]) is type(odd)
                      and err == "", f"{name}, {setting}={odd!r}, {state}: {out!r}, {sent!r}")


FAILED = {"status": "failed", "error": OUT_OF_MEMORY}
TIMED_OUT = {"status": "execution_timed_out", "error": "Query execution timed out. Consider optimizing your query"}


def polled(client, **kw):
    """The error of the task, as the share-link scripts read it."""
    task = client._poll(client._submit("SELECT 1", **kw), timeout=60)
    raise QueryFailedError(task.get("error", task["status"]))


def test_a_lowered_query_that_fails_says_so():
    big = {"timeout": 600, "memory_mb": 16384, "threads": 6}
    free = plan_answer(PLANS["free"])
    for name, call in (*ROUTES, ("_submit and _poll", polled)):
        for task in (FAILED, TIMED_OUT, {"status": "execution_timed_out"}):
            for state, (out, _, _) in zip(("cold", "warm"), on_one_client(free, [(call, big)] * 2, task=task)):
                text = str(out)
                check(isinstance(out, QueryFailedError) and task.get("error", task["status"]) in text
                      and all(n in text for n in ("16384", "3072", "600", "120", "plan")),
                      f"{name}, {task['status']}, {state}: {text!r}")
        quiet = [
            ("nothing lowered", {"timeout": 60, "memory_mb": 2048, "threads": 1}, FAILED),
            ("nothing lowered", {"timeout": 60}, TIMED_OUT),
            ("another error", big, {"status": "failed", "error": "[SYNTAX_ERROR] near memory limit"}),
            ("a full disk", big, {"status": "failed", "error": "[DISK_LIMIT_EXCEEDED] Increase disk and/or memory"}),
            ("cancelled", big, {"status": "cancelled"}),
            ("never started", big, {"status": "wait_timed_out"}),
            ("memory not lowered", {"timeout": 600, "memory_mb": 2048, "threads": 6}, FAILED),
        ]
        for label, kw, task in quiet:
            out = on_one_client(free, [(call, kw)], task=task)[0][0]
            want = task.get("error", task["status"])
            check(isinstance(out, QueryFailedError) and str(out).endswith(want), f"{name}, {label}: {out!r}")
        outs = on_one_client(free, [(call, big), (call, {"memory_mb": 3072})], task=FAILED)
        check(str(outs[1][0]).endswith(OUT_OF_MEMORY), f"{name}, at the remembered limit: {outs[1][0]!r}")
        # A lowered query leaves nothing behind for the next one.
        outs = on_one_client(free, [(call, big), (call, {})], task=[TIMED_OUT, TIMED_OUT])
        check(str(outs[1][0]).endswith(TIMED_OUT["error"]), f"{name}, the next query: {outs[1][0]!r}")


def test_each_task_keeps_its_own_note():
    ids = iter(("task-a", "task-b", "task-c"))
    free = plan_answer(PLANS["free"])

    def answer(body):
        status, headers, payload = free(body)
        return (status, headers, {"taskId": next(ids)}) if status == 202 else (status, headers, payload)

    with Api(answer, task=FAILED) as api, contextlib.redirect_stderr(io.StringIO()):
        a = api.client._submit("SELECT 1", memory_mb=16384)
        b = api.client._submit("SELECT 1", memory_mb=8192)
        c = api.client._submit("SELECT 1", memory_mb=2048)
        errors = {t: api.client._poll(t)["error"] for t in (c, b, a)}
        check("16384" in errors[a] and "8192" not in errors[a], f"task a: {errors[a]!r}")
        check("8192" in errors[b] and "16384" not in errors[b], f"task b: {errors[b]!r}")
        check(errors[c] == OUT_OF_MEMORY, f"task c: {errors[c]!r}")
        check(api.client._poll(a)["error"] == OUT_OF_MEMORY, "a finished task's note is kept")
    with Api(free, task={"status": "running"}) as api, contextlib.redirect_stderr(io.StringIO()):
        api.client._poll(api.client._submit("SELECT 1", memory_mb=16384), timeout=-31)
        check(not api.client._lowered_by_task, "polling that gave up keeps the task's note")


def test_a_dropped_connection_after_a_lowering():
    for name, call in ROUTES:
        submits = []

        def refuse_then_drop(body, submits=submits):
            submits.append(body)
            if len(submits) == 1:
                return 400, {}, over_plan(600, 120)
            raise ConnectionAbortedError("dropped")

        out, bodies, polls, _ = run(refuse_then_drop, call, timeout=600)
        check(isinstance(out, requests.ConnectionError) and len(bodies) == 2 and not polls,
              f"{name}, a dropped connection: {out!r} after {len(bodies)} submits, {len(polls)} polls")


def test_failures_on_either_submit():
    limited = (429, {"Retry-After": "17"}, {"error": "RATE_LIMITED"})
    lowered = [(400, {}, over_plan(600, 120))]
    for name, call in ROUTES:
        out, bodies, polls, _ = run(lowered + [(202, {}, {}), ACCEPTED], call, timeout=600)
        check(isinstance(out, CetaResearchError) and "No task ID" in str(out) and len(bodies) == 2 and not polls,
              f"{name}, no task ID after a lowering: {out!r}, {len(bodies)} submits")
        for first in ([], lowered):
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
    free = plan_answer(PLANS["free"])
    cases = [([ACCEPTED], {}, 330), ([ACCEPTED], {"timeout": 60}, 90), ([refused, ACCEPTED], {"timeout": 600}, 630),
             (free, {"timeout": 600, "memory_mb": 16384}, 630)]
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
                    for state in ("cold", "warm") if callable(answers) else ("cold",):
                        clock["now"] = 1000.0
                        try:
                            call(api.client, **kw)
                            check(False, f"{name}({kw}): a task that never ends returned")
                        except (QueryTimeoutError, QueryFailedError) as e:
                            check("None" not in str(e), f"{name}({kw}): error {e}")
                        waited = clock["now"] - 1000.0
                        check(waited == want, f"{name}({kw}), {state}: polled for {waited} s, not {want}")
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
        test_memory_and_threads_over_plan,
        test_every_size_runs_on_every_plan,
        test_the_client_remembers_the_plan,
        test_a_plan_that_goes_down,
        test_odd_types_go_as_they_are,
        test_a_lowered_query_that_fails_says_so,
        test_each_task_keeps_its_own_note,
        test_a_dropped_connection_after_a_lowering,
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
