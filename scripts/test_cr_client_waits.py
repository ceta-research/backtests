#!/usr/bin/env python3
"""Offline tests of how soon cr_client collects a query and its file, and how often it asks.

Run with python scripts/test_cr_client_waits.py [repo root]. A fake session answers by a fake
clock that moves only with a sleep or a call's latency, so no test waits or opens a socket.
"""
import io
import itertools
import math
import sys
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import duckdb_threads  # noqa: F401

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import cr_client  # noqa: E402
from cr_client import CetaResearch, CetaResearchError, QueryTimeoutError  # noqa: E402
from test_cr_client_query import response as reply  # noqa: E402

PLENTY = {"X-RateLimit-Remaining": "4999"}
QUICK = [0, 0.5, 1, 2, 3, 4, 5, 7.5, 10]
LINK_URL = "https://api.example.test/artifacts/art-1/download/result.json?response_type=url"
PARQUET = b"PAR1data\x04\x00\x00\x00PAR1"
CAPPED = {"code": "DAILY_DOWNLOAD_LIMIT", "message": "50 results a day"}


def limited(retry_after=None):
    return reply(CAPPED, 429, {} if retry_after is None else {"Retry-After": retry_after})


RUNNING = reply({"status": "executing"}, headers=PLENTY)
DONE = reply({"status": "completed", "artifactId": "art-1"}, headers=PLENTY)
PREPARING = reply({"available": False, "retryAfter": 5}, headers=PLENTY)
LINK = reply({"available": True, "url": "https://storage.example.test/file"}, headers=PLENTY)
ANSWERS = {"poll": (RUNNING, DONE), "download": (PREPARING, LINK)}


class WaitTests(unittest.TestCase):
    def setUp(self):
        self.now = 1000.0
        self.slept = []
        self.limit = 5000  # a key's calls to one route in a clock minute
        self.used = Counter()
        self.file = reply([{"a": 1}])
        for patch in (mock.patch.object(cr_client, "time", SimpleNamespace(time=lambda: self.now, sleep=self.sleep)),
                      mock.patch("requests.get", side_effect=lambda *args, **kwargs: self.file),
                      mock.patch("sys.stderr", new_callable=io.StringIO)):
            patch.start()
            self.addCleanup(patch.stop)
        self.client = CetaResearch(api_key="test-key", base_url="https://api.example.test")
        self.addCleanup(self.client.session.close)

    def sleep(self, seconds):
        self.assertGreaterEqual(seconds, 0)
        self.slept.append(seconds)
        self.now += seconds

    def run_route(self, route):
        if route == "poll":
            self.assertEqual(self.client._poll("task-1", timeout=900)["status"], "completed")
        else:
            self.assertIs(self.client._fetch_with_retry(LINK_URL), self.file)

    def collect(self, route, ready_at, latency=0, loops=1):
        """The seconds after the start at which each check was sent, for an answer ready at ready_at.

        Each call counts once for each of `loops` clients in step on one key, and must stay within its limit.
        """
        start, sent = self.now, []

        def get(url, **kwargs):
            sent.append(self.now - start)
            self.assertLess(len(sent), 1000)
            self.now += latency
            minute = (route, self.now // 60)
            self.used[minute] += loops
            self.assertLessEqual(self.used[minute], self.limit)
            body = ANSWERS[route][self.now - start >= ready_at].content
            return reply(body, headers={"X-RateLimit-Remaining": str(self.limit - self.used[minute])})
        self.client.session.get = get
        self.run_route(route)
        self.assertAlmostEqual(self.now - start, sent[-1] + latency)
        return sent

    def serve(self, *replies):
        """Answer with each reply in turn, then with the last again; return the list of calls' times."""
        left, sent = list(replies), []

        def get(url, **kwargs):
            sent.append(self.now)
            self.assertLess(len(sent), 1000)
            return left.pop(0) if left else replies[-1]
        self.client.session.get = get
        return sent

    # ---- collected soon

    def test_collected_within_a_second_of_being_ready(self):
        for route in ANSWERS:
            for ready_at in (0, 0.3, 0.9, 1.9, 2.5, 3.1, 4.4, 4.9):
                for latency in (0, 0.1, 0.4):
                    with self.subTest(route=route, ready_at=ready_at, latency=latency):
                        sent = self.collect(route, ready_at, latency)
                        self.assertLessEqual(sent[-1] + latency, ready_at + 1 + latency)

    def test_never_later_than_a_check_every_5_seconds(self):
        for route in ANSWERS:
            for ready_at in (0.3, 1.9, 4.4, 5.5, 8, 15, 95):
                with self.subTest(route=route, ready_at=ready_at):
                    self.assertLessEqual(self.collect(route, ready_at)[-1], math.ceil(ready_at / 5) * 5)

    def test_public_calls_use_the_quick_checks(self):
        def saved(client, path):
            self.assertEqual(client.query_saved("q-1"), [{"a": 1}])

        def result(client, path):
            self.assertEqual(client.get_query_result("task-1"), [{"a": 1}])

        def parquet(client, path):
            self.file = reply(PARQUET)
            client.download_parquet("task-1", path)
            self.assertEqual(path.read_bytes(), PARQUET)

        with tempfile.TemporaryDirectory() as folder:
            for call in (saved, result, parquet):
                with self.subTest(call=call.__name__):
                    client, start, self.slept = self.client, self.now, []
                    client.session.post = lambda url, **kwargs: reply({"taskId": "task-1"}, 202)
                    ready = {"tasks": start + 0.4, "artifacts": start + 0.9}
                    client.session.get = lambda url, **kwargs: (
                        ANSWERS["poll"][self.now >= ready["tasks"]] if "/tasks/" in url
                        else ANSWERS["download"][self.now >= ready["artifacts"]])
                    call(client, Path(folder) / "result.parquet")
                    self.assertEqual(self.slept, [0.5, 0.5])

    # ---- the rate limit

    def test_a_long_query_goes_back_to_a_check_every_5_seconds(self):
        self.assertEqual(self.collect("poll", 600), QUICK + list(range(15, 601, 5)))

    def test_three_long_queries_side_by_side_stay_under_the_limit(self):
        self.limit = 60
        for _ in range(5):
            self.assertLessEqual(self.collect("poll", 600, loops=3)[-1], 600)

    def test_loops_of_short_queries_on_one_key_stay_under_the_limit(self):
        self.limit = 60
        cases = ((0.3, 0), (0.9, 1.9), (1.9, 0.5), (4.4, 0), (4.4, 1.9), (0, 1.9))
        for loops, (done_at, stored_after), latency, between in itertools.product((1, 2), cases, (0.05, 0.1), (0.2, 0.5)):
            with self.subTest(loops=loops, done_at=done_at, stored_after=stored_after, latency=latency, between=between):
                self.now = 60 * math.ceil(self.now / 60 + 1)
                for _ in range(100):
                    for route, ready_at in (("poll", done_at), ("download", stored_after)):
                        sent = self.collect(route, ready_at, latency, loops)
                        old_pace = math.ceil(ready_at / 5) * (5 + latency)
                        self.assertLess(sent[-1], old_pace + 0.01)
                    self.now += between  # the submit and the file itself

    def test_quick_checks_need_calls_to_spare(self):
        for route, (waiting, ready) in ANSWERS.items():
            for left, expected in (("45", [0.5]), ("44", [5]), ("0", [5]), (None, [5]), ("many", [5])):
                with self.subTest(route=route, left=left):
                    self.slept = []
                    self.serve(reply(waiting.content, headers=left and {"X-RateLimit-Remaining": left}), ready)
                    self.run_route(route)
                    self.assertEqual(self.slept, expected)

    def test_quick_checks_that_run_short_of_calls_keep_to_every_5_seconds(self):
        for route, (waiting, ready) in ANSWERS.items():
            with self.subTest(route=route):
                start = self.now
                short = reply(waiting.content, headers={"X-RateLimit-Remaining": "44"})
                sent = self.serve(waiting, waiting, short, short, short, ready)
                self.run_route(route)
                self.assertEqual([t - start for t in sent], [0, 0.5, 1, 5, 10, 15])

    def test_a_rate_limited_poll_slows_down_as_before(self):
        self.serve(RUNNING, limited("1"), RUNNING, limited("2"), RUNNING, limited("0"), RUNNING, DONE)
        self.run_route("poll")
        self.assertEqual(self.slept, [0.5, 1, 10, 2, 20, 1, 30])  # a wait of 0 s would ask again at once

    # ---- the clock

    def test_slow_calls_skip_the_checks_already_past(self):
        self.assertEqual(self.collect("poll", 4.6, latency=0.7), [0, 1, 2, 3, 4])
        sent = self.collect("poll", 60, latency=12)
        self.assertEqual(sent, [0, 17, 34, 51])

    def test_a_clock_set_back_never_makes_a_long_sleep(self):
        for route, (waiting, ready) in ANSWERS.items():
            with self.subTest(route=route):
                self.slept, calls = [], []

                def get(url, waiting=waiting, ready=ready, calls=calls, **kwargs):
                    calls.append(url)
                    if len(calls) == 2:
                        self.now -= 3600
                    return waiting if len(calls) < 4 else ready
                self.client.session.get = get
                self.run_route(route)
                self.assertLessEqual(max(self.slept), 10)

    # ---- what stays as it was

    def test_a_poll_past_its_deadline_sends_nothing(self):
        sent = self.serve(DONE)
        self.assertEqual(self.client._poll("task-1", timeout=-31), {"status": "poll_timeout"})
        self.assertEqual((sent, self.slept), ([], []))

    def test_a_query_that_never_ends_times_out(self):
        sent, start = self.serve(RUNNING), self.now
        with self.assertRaises(QueryTimeoutError):
            self.client.get_query_result("task-1", timeout=60)
        self.assertEqual(self.now - start, 90)
        self.assertEqual([t - start for t in sent], QUICK + list(range(15, 90, 5)))

    def test_first_answers_that_end_a_poll(self):
        for status in ("completed", "failed", "execution_timed_out", "wait_timed_out", "cancelled"):
            sent = self.serve(reply({"status": status}))
            self.assertEqual(self.client._poll("task-1")["status"], status)
            self.assertEqual(len(sent), 1)
        for bad, message in ((reply({}, 404), r"Poll failed \(404\)"), (reply({}, 503), r"Poll failed \(503\)"),
                             (reply(b"bad"), "Invalid query status"), (reply({}), "Missing query status")):
            with self.subTest(message=message):
                sent = self.serve(bad)
                with self.assertRaisesRegex(CetaResearchError, message):
                    self.client._poll("task-1")
                self.assertEqual(len(sent), 1)
        self.assertEqual(self.slept, [])

    def test_a_longer_wait_the_server_asks_for_is_kept(self):
        self.serve(reply({"available": False, "retryAfter": 30}, headers=PLENTY), LINK)
        self.run_route("download")
        self.assertEqual(self.slept, [30])

    def test_a_file_answer_with_no_wait_keeps_the_growing_one(self):
        self.serve(*[reply({"available": False}, headers=PLENTY)] * 12, LINK)
        self.run_route("download")
        self.assertEqual(self.slept, [0.5, 0.5, 1, 1, 1, 1, 2.5, 2.5, 2, 3, 4.5, 6.75])

    def test_a_shorter_wait_the_server_asks_for_is_kept_without_quick_checks(self):
        self.serve(reply({"available": False, "retryAfter": 2}), LINK)
        self.run_route("download")
        self.assertEqual(self.slept, [2])

    def test_a_file_that_is_never_stored_ends_the_download(self):
        sent = self.serve(PREPARING)
        with self.assertRaisesRegex(CetaResearchError, "still preparing after 20 retries"):
            self.client._fetch_with_retry(LINK_URL)
        self.assertEqual(len(sent), 28)
        self.assertEqual(self.now - 1000, 110)

    def test_other_errors_on_the_link_still_raise_at_once(self):
        for code, body in ((403, {}), (404, {}), (410, {}), (500, {}), (502, b"<html>Bad Gateway</html>")):
            with self.subTest(code=code):
                sent = self.serve(reply(body, code, {**PLENTY, "Retry-After": "7"}), LINK)
                with self.assertRaisesRegex(CetaResearchError, rf"Download failed \({code}\)"):
                    self.client._fetch_with_retry(LINK_URL)
                self.assertEqual((len(sent), self.slept), (1, []))

    # ---- a rate-limited link

    def test_a_short_limit_on_the_link_is_waited_out(self):
        for header, wait in (("7", 7), ("2", 5), ("0", 5), ("-3", 5), ("120", 120), (None, 60), ("nan", 60),
                             ("Wed, 30 Dec 2026 00:00:00 GMT", 60)):
            with self.subTest(header=header):
                self.slept = []
                self.serve(limited(header), LINK)
                self.run_route("download")
                self.assertEqual(self.slept, [wait])
                self.assertTrue(sys.stderr.getvalue().endswith(f" waiting {wait}s...\n"))

    def test_a_limit_after_a_quick_check_leaves_a_slow_file_its_time(self):
        start = self.now
        self.client.session.get = mock.Mock(side_effect=lambda url, **kwargs: (
            LINK if self.now - start >= 95 else limited("2") if self.now - start == 0.5 else PREPARING))
        self.run_route("download")
        self.assertLessEqual(self.now - start, 100)

    def test_a_long_limit_raises_what_the_server_said(self):
        for header in ("121", "36000", "inf"):
            with self.subTest(header=header):
                sent = self.serve(limited(header), LINK)
                with self.assertRaisesRegex(CetaResearchError, r"Download failed \(429\).*DAILY_DOWNLOAD_LIMIT"):
                    self.client._fetch_with_retry(LINK_URL)
                self.assertEqual((len(sent), self.slept), (1, []))

    def test_a_link_that_stays_limited_raises_what_the_server_said(self):
        for header, waits in (("7", [7] * 19), (None, [60] * 9), ("120", [120] * 4)):
            with self.subTest(header=header):
                self.slept = []
                sent = self.serve(limited(header))
                with self.assertRaisesRegex(CetaResearchError, r"Download failed \(429\).*DAILY_DOWNLOAD_LIMIT"):
                    self.client._fetch_with_retry(LINK_URL)
                self.assertEqual(self.slept, waits)
                self.assertEqual(len(sent), len(waits) + 1)

    def test_a_clock_set_back_never_lengthens_the_wait_for_a_limited_link(self):
        def get(url, **kwargs):
            self.now -= 3600
            return limited("120")
        self.client.session.get = get
        with self.assertRaisesRegex(CetaResearchError, r"Download failed \(429\)"):
            self.client._fetch_with_retry(LINK_URL)
        self.assertEqual(self.slept, [120] * 4)


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
