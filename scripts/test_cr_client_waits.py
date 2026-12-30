#!/usr/bin/env python3
"""Offline tests of how soon cr_client collects a query and its file, and how often it asks.

Run with python scripts/test_cr_client_waits.py [repo root]. A fake session answers by a fake
clock that moves only with a sleep or a call's latency, so no test waits or opens a socket.
"""
import io
import itertools
import math
import random
import sys
import tempfile
import unittest
from collections import Counter
from email.utils import formatdate
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import duckdb_threads  # noqa: F401

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import cr_client  # noqa: E402
from cr_client import CetaResearch, CetaResearchError, QueryTimeoutError  # noqa: E402
from test_cr_client_query import response as reply  # noqa: E402

HOUR_LIMIT = 5000  # a key's calls to one route in a clock hour
QUICK = [0, 0.5, 1, 2, 3, 4, 5, 7.5, 10]
LINK_URL = "https://api.example.test/artifacts/art-1/download/result.json?response_type=url"
PARQUET = b"PAR1data\x04\x00\x00\x00PAR1"
CAPPED = {"code": "DAILY_DOWNLOAD_LIMIT", "message": "50 results a day"}


def counts(left, limit=3600, reset_in=30):
    """The headers of an answer: the calls left, the limit as calls an hour, and the seconds to a new count."""
    return {"X-RateLimit-Remaining": str(left), "X-RateLimit-Limit": str(limit),
            "X-RateLimit-Reset": str(int(1e9 + reset_in)), "Date": formatdate(1e9, usegmt=True)}


PLENTY = counts(60)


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
        self.minute_limit = 100  # a key's calls to one route in a clock minute
        self.used = Counter()
        self.file = reply([{"a": 1}])
        for patch in (mock.patch.object(cr_client, "time", SimpleNamespace(time=lambda: self.now, sleep=self.sleep)),
                      mock.patch("requests.get", side_effect=lambda *args, **kwargs: self.file),
                      mock.patch("sys.stderr", new_callable=io.StringIO)):
            patch.start()
            self.addCleanup(patch.stop)
        CetaResearch._most_left.clear()
        self.client = CetaResearch(api_key="test-key", base_url="https://api.example.test")
        self.addCleanup(self.client.session.close)

    def sleep(self, seconds):
        self.assertGreaterEqual(seconds, 0)
        self.slept.append(seconds)
        self.now += seconds

    def next_hour(self):
        self.now = 3600 * (self.now // 3600 + 1)
        CetaResearch._most_left.clear()

    def count(self, route, calls):
        """Count the calls in the minute and the hour, and return the headers: the lower count's, as the API does."""
        minute, hour = self.now // 60, self.now // 3600
        self.used.update({(route, "minute", minute): calls, (route, "hour", hour): calls})
        minute_left = self.minute_limit - self.used[route, "minute", minute]
        hour_left = HOUR_LIMIT - self.used[route, "hour", hour]
        self.assertGreaterEqual(min(minute_left, hour_left), 0, "over the key's limit")
        limit = min(HOUR_LIMIT, self.minute_limit * 60)
        if minute_left < hour_left:
            return counts(minute_left, limit, 60 - self.now % 60)
        return counts(hour_left, limit, 3600 - self.now % 3600)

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
            return reply(ANSWERS[route][self.now - start >= ready_at].content, headers=self.count(route, loops))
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
                        self.next_hour()
                        sent = self.collect(route, ready_at, latency)
                        self.assertLessEqual(sent[-1] + latency, ready_at + 1 + latency)

    def test_never_later_than_a_check_every_5_seconds(self):
        for route in ANSWERS:
            for ready_at in (0.3, 1.9, 4.4, 5.5, 8, 15, 95):
                with self.subTest(route=route, ready_at=ready_at):
                    self.next_hour()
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
        self.next_hour()
        self.assertEqual(self.collect("poll", 600), QUICK + list(range(15, 601, 5)))

    def test_three_long_queries_side_by_side_stay_under_the_limit(self):
        self.minute_limit = 60
        for _ in range(5):
            self.assertLessEqual(self.collect("poll", 600, loops=3)[-1], 600)

    def test_loops_of_short_queries_on_one_key_stay_under_the_limit(self):
        ready = ((0.3, 0), (0.9, 1.9), (1.9, 0.5), (4.4, 0), (4.4, 1.9), (0, 1.9))
        for case in itertools.product(((30, 1), (60, 1), (60, 2), (100, 2)), ready, (0.05, 0.1), (0.2, 0.5)):
            (self.minute_limit, loops), (done_at, stored_after), latency, between = case
            with self.subTest(case=case):
                self.next_hour()
                for _ in range(100):
                    for route, ready_at in (("poll", done_at), ("download", stored_after)):
                        sent = self.collect(route, ready_at, latency, loops)
                        old_pace = math.ceil(ready_at / 5) * (5 + latency)
                        self.assertLess(sent[-1], old_pace + 0.01)
                    self.now += between  # the submit and the file itself

    def test_queries_of_mixed_lengths_stay_under_the_limit(self):
        rng = random.Random(5)
        for case in range(150):
            self.minute_limit, loops = rng.choice(((30, 1), (60, 1), (60, 2), (100, 3)))
            lengths = rng.sample((0.3, 0.9, 1.9, 4.4, 5.3), 2)
            latency, between = rng.choice((0.02, 0.1)), rng.choice((0.1, 0.5))
            with self.subTest(case=case, limit=self.minute_limit, loops=loops, lengths=lengths):
                self.next_hour()
                for _ in range(100):
                    self.collect("poll", rng.choice(lengths), latency, loops)
                    self.now += between

    def test_loops_of_short_queries_never_use_up_the_hour(self):
        self.minute_limit = 450
        for loops in (1, 2):
            with self.subTest(loops=loops):
                self.next_hour()
                end = self.now + 3600
                while self.now < end:
                    self.collect("poll", 0.3, 0.05, loops)
                    self.now += 0.2

    def test_quick_checks_need_calls_to_spare(self):
        spare = (counts(48), counts(24, 1800), counts(67, 5000), counts(1280, 4800, 1200), counts(4999, 5000, 3600))
        short = ({}, counts(47), counts(23, 1800), counts(66, 5000), counts(1279, 4800, 1200), counts("many"),
                 {**counts(60), "X-RateLimit-Limit": ""}, {**counts(60), "Date": "today"},
                 {"X-RateLimit-Remaining": "60"})
        for (route, (waiting, ready)), (headers, expected) in itertools.product(
                ANSWERS.items(), [(h, 0.5) for h in spare] + [(h, 5) for h in short]):
            with self.subTest(route=route, headers=headers):
                self.slept = []
                CetaResearch._most_left.clear()
                self.serve(reply(waiting.content, headers=headers), ready)
                self.run_route(route)
                self.assertEqual(self.slept, [expected])

    def test_quick_checks_stop_at_a_fifth_of_an_average_minute(self):
        def client(key):
            self.client, self.slept = CetaResearch(api_key=key, base_url="https://api.example.test"), []

        for first, route, (left, key, expected) in itertools.product(
                ANSWERS, ANSWERS, ((434, "a", 0.5), (433, "a", 5), (433, "b", 0.5))):
            with self.subTest(first=first, route=route, left=left, key=key):
                CetaResearch._most_left.clear()
                client("a")
                self.serve(reply(ANSWERS[first][1].content, headers=counts(450, 4800, 60)))
                self.run_route(first)
                client(key)
                waiting, ready = ANSWERS[route]
                self.serve(reply(waiting.content, headers=counts(left, 4800, 60)), ready)
                self.run_route(route)
                self.assertEqual(self.slept, [expected])

    def test_a_new_process_learns_the_minutes_limit_from_its_submit(self):
        self.client.session.post = lambda url, **kwargs: reply({"taskId": "task-1"}, 202, counts(449, 5000))
        self.client.submit_query("SELECT 1")
        self.serve(reply({"status": "executing"}, headers=counts(430, 5000)), DONE)
        self.run_route("poll")
        self.assertEqual(self.slept, [5])

    def test_every_answer_counts_towards_the_most_calls_left(self):
        for route, (waiting, ready) in ANSWERS.items():
            for left in ((420, 449), (60, 449)):  # the last on a quick check, then on a regular one
                with self.subTest(route=route, left=left):
                    CetaResearch._most_left.clear()
                    *first, last = (counts(n, 5000) for n in left)
                    self.serve(*(reply(waiting.content, headers=h) for h in first), reply(ready.content, headers=last))
                    self.run_route(route)
                    self.slept = []
                    self.serve(reply(waiting.content, headers=counts(430, 5000)), ready)
                    self.run_route(route)
                    self.assertEqual(self.slept, [5])

    def test_a_status_call_counts_towards_the_most_calls_left(self):
        self.serve(reply({"status": "completed"}, headers=counts(449, 5000)))
        self.client.get_query_status("task-1")
        self.serve(reply({"status": "executing"}, headers=counts(430, 5000)), DONE)
        self.run_route("poll")
        self.assertEqual(self.slept, [5])

    def test_quick_checks_that_run_short_of_calls_keep_to_every_5_seconds(self):
        for route, (waiting, ready) in ANSWERS.items():
            with self.subTest(route=route):
                start = self.now
                short = reply(waiting.content, headers=counts(44))
                sent = self.serve(waiting, waiting, short, short, short, ready)
                self.run_route(route)
                self.assertEqual([t - start for t in sent], [0, 0.5, 1, 5, 10, 15])

    def test_a_rate_limited_poll_slows_down_as_before(self):
        self.serve(RUNNING, limited("1"), RUNNING, limited("2"), RUNNING, limited("0"), RUNNING, DONE)
        self.run_route("poll")
        self.assertEqual(self.slept, [0.5, 1, 10, 2, 20, 1, 30])  # a wait of 0 s would ask again at once

    def test_a_limit_with_no_wait_is_waited_out_until_its_reset(self):
        for route, waits in (("poll", {25: 25, 0: 1, -9: 1, 60: 60, 1800: 60}),
                             ("download", {25: 25, 0: 5, -9: 5, 60: 60, 120: 120})):
            for reset_in, wait in waits.items():
                with self.subTest(route=route, reset_in=reset_in):
                    self.slept = []
                    self.serve(reply(CAPPED, 429, counts(0, reset_in=reset_in)), ANSWERS[route][1])
                    self.run_route(route)
                    self.assertEqual(self.slept, [wait])

    # ---- the clock

    def test_slow_calls_skip_the_checks_already_past(self):
        self.next_hour()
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
        for headers in ({"Retry-After": "121"}, {"Retry-After": "inf"}, counts(0, 5000, 121),
                        {**counts(0, reset_in=20), "Retry-After": "36000"}):  # the last as a daily cap sends it
            with self.subTest(headers=headers):
                sent = self.serve(reply(CAPPED, 429, headers), LINK)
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
