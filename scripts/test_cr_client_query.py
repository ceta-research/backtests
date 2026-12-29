#!/usr/bin/env python3
"""Offline SQL task tests, including a restart with only the task ID saved.

Run with python scripts/test_cr_client_query.py [repo root]. The fake HTTP transport
records prepared requests for both the API and storage without opening sockets.
"""

import contextlib
import io
import json
import multiprocessing
import os
import runpy
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs, urlsplit

import duckdb_threads  # noqa: F401

import duckdb
import requests

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from cr_client import (CetaResearch, CetaResearchError, QueryFailedError, QueryTimeoutError,
                       RowLimitError)

BASE = "https://api.example.test/api/v1"
API = BASE + "/data-explorer"
SUBMIT = API + "/execute"
TASK = "task-1"
STATUS = API + "/tasks/" + TASK
STORAGE = "https://storage.example.test/result"
DONE = {"taskId": TASK, "status": "completed", "artifactId": "art-1"}
LINK = {"available": True, "url": STORAGE}
ACCEPTED = {"taskId": TASK}
KEY = "test-key"


def response(body, code=200, headers=None):
    resp = requests.Response()
    resp.status_code = code
    resp.headers.update(headers or {})
    resp._content = body if isinstance(body, bytes) else json.dumps(body).encode()
    resp._content_consumed = True
    return resp


def example(action, path):
    script = str(ROOT / "examples/resume_query.py")
    output = io.StringIO()
    with mock.patch.dict(os.environ, CR_API_KEY=KEY, CR_BASE_URL=BASE), \
            mock.patch.object(sys, "argv", [script, action, str(path)]), \
            mock.patch.object(sys, "path", sys.path.copy()), contextlib.redirect_stdout(output):
        runpy.run_path(script, run_name="__main__")
    return output.getvalue()


def submit_in_child(path, recorded):
    """Leave a record of what reached the fake server, separate from the example's file."""
    with mock.patch("requests.adapters.HTTPAdapter.send", side_effect=[response(ACCEPTED, 202)]) as send:
        example("submit", path)
        send.assert_called_once()
        request = send.call_args.args[0]
        recorded.write_text(json.dumps([request.method, request.url, json.loads(request.body)]))


class QueryTests(unittest.TestCase):
    def setUp(self):
        self.replies = []
        self.requests = []
        patch = mock.patch("requests.adapters.HTTPAdapter.send", side_effect=self.send)
        patch.start()
        self.addCleanup(patch.stop)
        self.client = self.new_client()

    def new_client(self):
        client = CetaResearch(api_key=KEY, base_url=BASE, request_timeout=7)
        self.addCleanup(client.session.close)
        return client

    def send(self, request, **kwargs):
        self.requests.append((request.method, request.url))
        if request.url == STORAGE:
            self.assertNotIn("X-API-Key", request.headers)
        else:
            self.assertEqual(request.headers["X-API-Key"], KEY)
        if request.method == "POST":
            self.body = json.loads(request.body)
        if request.method == "DELETE":
            self.assertEqual(request.headers["X-CSRF-Token"], "token")
        self.assertTrue(self.replies, f"Unexpected request: {self.requests[-1]}")
        return self.replies.pop(0)

    def test_submit_returns_id_without_waiting(self):
        self.client.last_query_cut = True
        self.replies = [response(ACCEPTED, 202)]
        task_id = self.client.submit_query("SELECT 1", timeout=1.5, memory_mb=1024, threads=2, format="csv")
        self.assertEqual(task_id, TASK)
        self.assertEqual(self.requests, [("POST", SUBMIT)])
        self.assertEqual(self.body, {
            "query": "SELECT 1", "options": {"timeout": 2, "format": "csv"},
            "resources": {"executionTimeoutSeconds": 2, "memoryMb": 1024, "threads": 2},
        })
        self.assertIsNone(self.client.last_query_cut)

    def test_header_fallback_and_bad_submission_never_replay_sql(self):
        self.replies = [response(b"", 202, {"X-Task-ID": TASK})]
        self.assertEqual(self.client.submit_query("SELECT 1"), TASK)
        self.assertEqual(self.body, {"query": "SELECT 1", "options": {"timeout": 300, "format": "json"}})
        for reply in (response({}, 202), response({"taskId": 42}), response({"taskId": ".."}),
                      response({}, 429), response({}, 503)):
            with self.subTest(reply=reply):
                self.requests.clear()
                self.replies = [reply]
                with self.assertRaises(CetaResearchError):
                    self.client.submit_query("SELECT 1")
                self.assertEqual(self.requests, [("POST", SUBMIT)])

    def test_status_is_one_get_even_when_queued_failed_or_rate_limited(self):
        for task in ({"status": "queued", "queuePosition": 9}, {"status": "failed", "error": "syntax"}, DONE):
            self.replies = [response(task)]
            self.assertEqual(self.client.get_query_status(TASK), task)
        self.replies = [response({}, 429, {"Retry-After": "9"})]
        with mock.patch("time.sleep") as sleep, self.assertRaisesRegex(CetaResearchError, "Retry after 9s"):
            self.client.get_query_status(TASK)
        sleep.assert_not_called()
        self.assertEqual(self.requests, [("GET", STATUS)] * 4)

    def test_get_result_in_each_format_after_restart(self):
        self.replies = [response(ACCEPTED, 202)]
        task_id = self.client.submit_query("SELECT 1")
        self.client.session.close()
        for fmt, data in (("json", [{"a": 1}]), ("csv", "a\n1\n"), ("parquet", b"PAR1dataPAR1")):
            with self.subTest(fmt=fmt):
                client = self.new_client()
                self.replies = [response({"status": "executing"}), response(DONE), response(LINK),
                                response(data.encode() if fmt == "csv" else data)]
                with mock.patch("time.sleep"):
                    self.assertEqual(client.get_query_result(task_id, format=fmt), data)
                self.assertIs(client.last_query_cut, False)
                link = API + f"/artifacts/art-1/download/result.{fmt}?response_type=url"
                self.assertEqual(self.requests[-4:], [("GET", STATUS), ("GET", STATUS),
                                                      ("GET", link), ("GET", STORAGE)])
        self.assertEqual([m for m, _ in self.requests], ["POST"] + ["GET"] * 12)

    def test_poll_timeout_then_retry_preserves_task(self):
        self.replies = [response({"status": "queued"}) for _ in range(100)]
        now = [0]
        with mock.patch("cr_client.time") as clock:
            clock.time.side_effect = lambda: now[0]
            clock.sleep.side_effect = lambda seconds: now.append(now.pop() + seconds)
            with self.assertRaises(QueryTimeoutError):
                self.client.get_query_result(TASK, timeout=1)
        self.assertTrue(31 <= now[0] <= 36, now)
        self.replies = [response({}, 429, {"Retry-After": "2"}), response(DONE), response(LINK), response([{"a": 1}])]
        with mock.patch("time.sleep") as sleep:
            self.assertEqual(self.new_client().get_query_result(TASK), [{"a": 1}])
        sleep.assert_called_once_with(2)
        self.assertEqual(self.requests[:-2], [("GET", STATUS)] * (len(self.requests) - 2))
        self.assertTrue(all(method == "GET" for method, _ in self.requests))

    def test_retry_after_expired_download_link_uses_only_gets(self):
        cut = {**DONE, "rowLimitApplied": True, "rowCount": 1}
        self.replies = [response(cut), response(LINK), response(b"expired", 403),
                        response(cut), response({"available": False, "retryAfter": 2}),
                        response(LINK), response([{"a": 1}])]
        with contextlib.redirect_stderr(io.StringIO()) as warnings, mock.patch("time.sleep") as sleep:
            with self.assertRaisesRegex(CetaResearchError, "403"):
                self.client.get_query_result(TASK)
            self.assertEqual(self.new_client().get_query_result(TASK), [{"a": 1}])
        self.assertEqual(warnings.getvalue().count("row cap"), 2)
        sleep.assert_called_once()
        self.assertLessEqual(sleep.call_args.args[0], 0.5)
        self.assertEqual(self.requests.count(("GET", STATUS)), 2)
        self.assertTrue(all(method == "GET" for method, _ in self.requests))

    def test_strict_row_cap_and_terminal_errors_stop_before_download(self):
        self.replies = [response({**DONE, "rowLimitApplied": True, "rowCount": 1})]
        with self.assertRaisesRegex(RowLimitError, "1 row"):
            self.client.get_query_result(TASK, strict=True)
        self.assertIs(self.client.last_query_cut, True)
        for state in ("failed", "execution_timed_out", "wait_timed_out", "cancelled"):
            self.replies = [response({"status": state, "error": "server " + state})]
            with self.assertRaisesRegex(QueryFailedError, "server " + state):
                self.client.get_query_result(TASK)
            self.assertIsNone(self.client.last_query_cut)
        self.assertEqual(self.requests, [("GET", STATUS)] * 5)

    def test_invalid_or_expired_task_cannot_trigger_another_execution(self):
        replies = [response(b"bad"), response({}), response({"status": " "}), response([]),
                   response({**DONE, "taskId": "other"}), response({}, 404)]
        for method in (self.client.get_query_status, self.client.get_query_result):
            for reply in replies:
                with self.subTest(method=method, reply=reply):
                    self.replies = [reply]
                    with self.assertRaises(CetaResearchError):
                        method(TASK)
        self.replies = [response({"status": "completed"})]
        with self.assertRaisesRegex(CetaResearchError, "No artifact ID"):
            self.client.get_query_result(TASK)
        self.assertEqual(self.requests, [("GET", STATUS)] * (2 * len(replies) + 1))

    def test_cancel_uses_the_query_route_and_handles_an_empty_response(self):
        task_id = "a/b ?#"
        segment = "a%2Fb%20%3F%23"
        self.replies = [response({"status": "assigned"}), response({"token": "token"}),
                        response(b"", 204), response(b"already executing", 400)]
        self.client.get_query_status(task_id)
        self.assertIsNone(self.client.cancel_query(task_id))
        with self.assertRaisesRegex(CetaResearchError, "400.*already executing"):
            self.client.cancel_query(task_id)
        self.assertEqual(self.requests, [("GET", API + "/tasks/" + segment),
                                         ("GET", BASE + "/auth/csrf-token"),
                                         ("DELETE", BASE + "/tasks/data-query/" + segment),
                                         ("DELETE", BASE + "/tasks/data-query/" + segment)])

    def test_invalid_arguments_never_send_a_request(self):
        for method in (self.client.get_query_status, self.client.get_query_result, self.client.cancel_query):
            for bad in (None, 42, [], "", " ", ".", ".."):
                with self.subTest(method=method, bad=bad), self.assertRaises(ValueError):
                    method(bad)
        for bad in (0, -1, True, float("inf"), float("nan")):
            with self.subTest(timeout=bad), self.assertRaises(ValueError):
                self.client.get_query_result(TASK, timeout=bad)
        self.assertEqual(self.requests, [])

    def test_example_doesnt_repeat_a_submission_without_a_receipt(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "query.task"
            self.replies = [response({}, 202)]
            with self.assertRaisesRegex(CetaResearchError, "No task ID"):
                example("submit", path)
            self.assertEqual(path.read_text(), "")
            for action, message in (("submit", "already exists"), ("resume", "Check query history")):
                with contextlib.redirect_stderr(io.StringIO()) as err, self.assertRaises(SystemExit):
                    example(action, path)
                self.assertIn(message, err.getvalue())
            self.assertEqual(self.requests, [("POST", SUBMIT)])

    def history_replies(self, sql, executions=1, charges=1):
        today = "2026-01-02T03:04:05Z"
        task = {"taskId": TASK, "status": "queued", "submittedAt": today}
        query = {"taskId": TASK, "query": sql, "createdAt": today}
        charge = {"type": "query_execution", "referenceId": TASK, "createdAt": today, "amount": -1}
        pages = {"totalPages": 2}
        with duckdb.connect() as con:
            result = con.execute(sql)
            columns = [col[0] for col in result.description]
            rows = [dict(zip(columns, row)) for row in result.fetchall()]
        self.replies = [
            response(task), response(DONE), response(LINK), response(rows),
            response({"items": [{**query, "query": "SELECT 2", "taskId": "different"}], "pagination": pages}),
            response({"items": [query, {**query, "taskId": "repeated"}][:executions], "pagination": pages}),
            response({"transactions": [{**charge, "type": "download"}, {**charge, "referenceId": "other"},
                                       {**charge, "amount": 0}], "pagination": pages}),
            response({"transactions": [{**charge, "transactionId": str(i)} for i in range(charges)],
                      "pagination": pages}),
        ]

    def test_example_starts_in_another_process_and_checks_both_histories(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "query.task"
            recorded = Path(folder) / "request.json"
            process = multiprocessing.get_context("spawn").Process(target=submit_in_child, args=(path, recorded))
            process.start()
            process.join(20)
            self.assertEqual(process.exitcode, 0)
            method, url, body = json.loads(recorded.read_text())
            self.assertEqual((method, url), ("POST", SUBMIT))
            self.assertEqual(path.read_text().strip(), TASK)
            with contextlib.redirect_stderr(io.StringIO()) as err, self.assertRaises(SystemExit):
                example("submit", path)
            self.assertIn("already exists", err.getvalue())
            self.history_replies(body["query"])
            output = example("resume", path)
            self.assertIn("Executions: 1, compute charges: 1", output)
            self.assertEqual(path.read_text().strip(), TASK)
            self.assertFalse(self.replies)
            self.assertTrue(all(method == "GET" for method, _ in self.requests))
            self.assertEqual(self.requests[:2], [("GET", STATUS)] * 2)
            for (_, url), route, page in zip(self.requests[4:], ["tasks/data-query"] * 2 + ["users/me/credits"] * 2,
                                             [1, 2, 1, 2], strict=True):
                self.assertEqual(url.split("?")[0], BASE + "/" + route)
                params = parse_qs(urlsplit(url).query)
                self.assertEqual(params["page"], [str(page)])
                self.assertEqual(params["startDate"], ["2026-01-02"])

    def test_example_rejects_missing_or_duplicate_history_records(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "query.task"
            path.write_text(TASK)
            for executions, charges in ((0, 1), (2, 1), (1, 0), (1, 2)):
                with self.subTest(executions=executions, charges=charges):
                    self.history_replies("SELECT 'marker' AS run_id", executions, charges)
                    with self.assertRaisesRegex(SystemExit, "one execution and one compute charge"):
                        example("resume", path)
            self.assertTrue(all(method == "GET" for method, _ in self.requests))


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
