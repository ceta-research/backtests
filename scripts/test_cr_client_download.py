#!/usr/bin/env python3
"""Offline tests for streaming a Parquet result, atomic publication and GET-only retries.

Run with python scripts/test_cr_client_download.py [repo root]. The transport sees the
prepared requests for both hosts and can break a response between any two chunks.
"""
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import duckdb_threads  # noqa: F401

import duckdb
import requests

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from cr_client import CetaResearch, CetaResearchError, QueryFailedError, RowLimitError  # noqa: E402

BASE = "https://api.example.test"
API = BASE + "/data-explorer"
ARTIFACT = API + "/artifacts/art-1/download/result.parquet?response_type=url"
STORAGE = "https://storage.example.test/file"
TASK = "task-1"
DONE = {"status": "completed", "artifactId": "art-1"}
PARQUET = b"PAR1data\x04\x00\x00\x00PAR1"
SHORTER = b"PAR1abc\x03\x00\x00\x00PAR1"
ETAG = '"version-1"'
HEADERS = {"Content-Length": str(len(PARQUET)), "ETag": ETAG}
RANGE = {"Content-Range": "bytes 6-15/16", "Content-Length": "10", "ETag": ETAG}


class File(requests.Response):
    """Fail if requests or the client tries to buffer the storage response."""

    def __init__(self, chunks, headers=None, status=200):
        super().__init__()
        self.status_code = status
        self.headers.update(headers or {})
        self.chunks = chunks
        self.closed = False

    @property
    def content(self):
        raise AssertionError("read the whole file")

    def iter_content(self, chunk_size):
        if not 0 < chunk_size <= 1024 * 1024:
            raise AssertionError(f"unbounded read of {chunk_size} bytes")
        for chunk in self.chunks:
            if isinstance(chunk, Exception):
                raise chunk
            for i in range(0, len(chunk), chunk_size):
                yield chunk[i:i + chunk_size]

    def close(self):
        self.closed = True


class DownloadTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "result.parquet"
        self.task = DONE
        self.files = []
        self.requests = []
        self.links = 0
        self.client = self.new_client()
        patch = mock.patch("requests.adapters.HTTPAdapter.send", side_effect=self.send)
        patch.start()
        self.addCleanup(patch.stop)

    def new_client(self):
        client = CetaResearch(api_key="test-key", base_url=BASE)
        self.addCleanup(client.session.close)
        return client

    def send(self, request, **kwargs):
        self.requests.append(request)
        if request.url.startswith(STORAGE):
            self.assertEqual(request.method, "GET")
            self.assertEqual(request.url, f"{STORAGE}?link={self.links}")
            self.assertNotIn("X-API-Key", request.headers)
            self.assertEqual(request.headers["Accept-Encoding"], "identity")
            self.assertTrue(kwargs["stream"])
            self.assertGreater(kwargs["timeout"], 0)
            return self.files.pop(0)
        self.assertEqual(request.headers["X-API-Key"], "test-key")
        if request.method == "POST":
            self.assertEqual(request.url, API + "/execute")
            body = {"taskId": TASK}
        else:
            self.assertEqual(request.method, "GET")
            if request.url == ARTIFACT:
                self.links += 1
                body = {"available": True, "url": f"{STORAGE}?link={self.links}"}
            else:
                self.assertEqual(request.url, API + "/tasks/" + TASK)
                body = self.task
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps(body).encode()
        return response

    def test_large_result_replaces_only_after_the_last_chunk(self):
        with duckdb.connect() as con:
            con.execute("COPY (SELECT i FROM range(300000) t(i)) TO ? (FORMAT PARQUET, COMPRESSION UNCOMPRESSED)",
                        [str(self.path)])
        data = self.path.read_bytes()
        self.path.write_bytes(b"old")

        def chunks():
            yield data[:2]
            yield data[2:1024 * 1024]
            part, = self.path.parent.glob("*.part")
            self.assertGreater(part.stat().st_size, 0)
            yield data[1024 * 1024:-2]
            yield data[-2:]
            self.assertEqual(self.path.read_bytes(), b"old")

        file = File(chunks(), {"Content-Length": str(len(data))})
        self.files = [file]
        with mock.patch("os.replace", wraps=os.replace) as replace:
            result = self.client.download_parquet(TASK, str(self.path))
        replace.assert_called_once()
        self.assertEqual(result, self.path)
        self.assertTrue(file.closed)
        self.assertEqual(result.read_bytes(), data)
        self.assertEqual(list(self.path.parent.iterdir()), [self.path])

    def test_interruption_then_retry_on_a_new_client(self):
        task_id = self.client.submit_parquet("SELECT 1", timeout=4.5, threads=2, memory_mb=1024)
        self.assertEqual(task_id, TASK)
        self.assertEqual(json.loads(self.requests[0].body), {
            "query": "SELECT 1", "options": {"format": "parquet", "timeout": 5},
            "resources": {"threads": 2, "memoryMb": 1024, "executionTimeoutSeconds": 5},
        })
        broken = File([PARQUET[:6], requests.ConnectionError("lost connection")])
        self.files = [broken, File([PARQUET])]
        with self.assertRaises(requests.ConnectionError):
            self.client.download_parquet(task_id, self.path)
        self.assertTrue(broken.closed)
        self.assertEqual(list(self.path.parent.iterdir()), [])
        self.new_client().download_parquet(task_id, self.path)
        self.assertEqual(self.path.read_bytes(), PARQUET)
        self.assertEqual([r.method for r in self.requests].count("POST"), 1)
        self.assertEqual(self.links, 2)

    def interrupted(self):
        return File([PARQUET[:6], requests.exceptions.ChunkedEncodingError("dropped")], HEADERS)

    def test_range_requires_both_size_and_strong_etag(self):
        self.path.write_bytes(b"old")
        for headers in ({"ETag": ETAG}, {"Content-Length": "16"}, {**HEADERS, "ETag": "W/" + ETAG}):
            with self.subTest(headers=headers):
                self.files = [File([PARQUET[:6], requests.ConnectionError()], headers)]
                with self.assertRaises(requests.ConnectionError):
                    self.client.download_parquet(TASK, self.path)
                self.assertEqual(self.path.read_bytes(), b"old")
                self.assertEqual(list(self.path.parent.iterdir()), [self.path])

    def test_range_continues_at_the_last_written_byte(self):
        self.task = {**DONE, "rowLimitApplied": True, "rowCount": 100}
        self.files = [self.interrupted(), File([PARQUET[6:]], RANGE, 206)]
        with mock.patch("sys.stderr", new_callable=io.StringIO) as warnings:
            self.client.download_parquet(TASK, self.path)
        self.assertIs(self.client.last_query_cut, True)
        self.assertEqual(warnings.getvalue().count("100 rows"), 1)
        self.assertEqual(self.path.read_bytes(), PARQUET)
        self.assertEqual(self.requests[-1].headers["Range"], "bytes=6-")
        self.assertEqual(self.requests[-1].headers["If-Range"], ETAG)
        self.assertEqual(self.links, 2)
        self.assertTrue(all(r.method == "GET" for r in self.requests))

    def test_ignored_range_starts_over(self):
        self.files = [self.interrupted(), File([PARQUET], HEADERS)]
        self.client.download_parquet(TASK, self.path)
        self.assertEqual(self.path.read_bytes(), PARQUET)

    def test_full_retry_must_match_the_original_result(self):
        for retry in (File([SHORTER], {**HEADERS, "Content-Length": "15"}),
                      File([PARQUET], {**HEADERS, "ETag": '"other"'})):
            with self.subTest(headers=retry.headers):
                self.files = [self.interrupted(), retry]
                with self.assertRaises(CetaResearchError):
                    self.client.download_parquet(TASK, self.path)
                self.assertEqual(list(self.path.parent.iterdir()), [])

    def test_bad_range_never_replaces_an_existing_file(self):
        self.path.write_bytes(b"old")
        for change in ({"ETag": '"other"'}, {"Content-Range": "bytes 5-15/16"}, {"Content-Length": "9"}):
            with self.subTest(change=change):
                self.files = [self.interrupted(), File([PARQUET[6:]], {**RANGE, **change}, 206)]
                with self.assertRaises(CetaResearchError):
                    self.client.download_parquet(TASK, self.path)
                self.assertEqual(self.path.read_bytes(), b"old")
                self.assertEqual(list(self.path.parent.iterdir()), [self.path])

    def test_retry_without_a_length_still_checks_the_original_size(self):
        headers = {"Content-Range": RANGE["Content-Range"], "ETag": ETAG}
        for retry in (File([SHORTER[6:]], headers, 206), File([SHORTER])):
            with self.subTest(status=retry.status_code):
                self.files = [self.interrupted(), retry]
                with self.assertRaisesRegex(CetaResearchError, "Expected 16 Parquet bytes, received 15"):
                    self.client.download_parquet(TASK, self.path)
                self.assertEqual(list(self.path.parent.iterdir()), [])

    def test_second_interruption_is_final(self):
        self.files = [self.interrupted(), File([b"x", requests.Timeout()], RANGE, 206)]
        with self.assertRaises(requests.Timeout):
            self.client.download_parquet(TASK, self.path)
        self.assertEqual(self.links, 2)
        self.assertEqual(list(self.path.parent.iterdir()), [])

    def test_interruption_after_expected_bytes_still_requires_a_clean_end(self):
        self.files = [File([PARQUET, requests.ConnectionError()], HEADERS)]
        with self.assertRaises(requests.ConnectionError):
            self.client.download_parquet(TASK, self.path)
        self.assertEqual(self.links, 1)
        self.assertEqual(list(self.path.parent.iterdir()), [])

    def test_rejects_incomplete_or_invalid_downloads(self):
        for file in (
            File([b"PAR1PAR1"]), File([b"bad!" + PARQUET[4:]]), File([PARQUET[:-4] + b"bad!"]),
            File([b"PAR1" + bytes(4) + b"PAR1"]), File([PARQUET[:4] + PARQUET[5:]]),
            File([PARQUET], {"Content-Length": "17"}), File([PARQUET], {"Content-Length": "15"}),
            File([PARQUET], {"Content-Length": "bad"}), File([PARQUET], {"Content-Encoding": "gzip"}),
            File([PARQUET], {"Content-Range": "bytes 0-15/32"}), File([PARQUET], status=206),
            File([], status=403),
        ):
            with self.subTest(status=file.status_code, headers=file.headers, chunks=file.chunks):
                self.files = [file]
                with self.assertRaises(CetaResearchError):
                    self.client.download_parquet(TASK, self.path)
                self.assertTrue(file.closed)
                self.assertEqual(list(self.path.parent.iterdir()), [])

    def test_replace_error_preserves_previous_file(self):
        self.path.write_bytes(b"old")
        self.files = [File([PARQUET])]
        with mock.patch("os.replace", side_effect=PermissionError), self.assertRaises(PermissionError):
            self.client.download_parquet(TASK, self.path)
        self.assertEqual(self.path.read_bytes(), b"old")
        self.assertEqual(list(self.path.parent.iterdir()), [self.path])

    def test_invalid_task_or_poll_timeout_sends_nothing(self):
        for task_id, timeout in (("", None), ("..", None), (None, None), (TASK, -1), (TASK, float("inf"))):
            with self.subTest(task_id=task_id, timeout=timeout), self.assertRaises(ValueError):
                self.client.download_parquet(task_id, self.path, timeout=timeout)
        self.assertFalse(self.requests)

    def test_strict_row_cap_and_failed_tasks_stop_before_download(self):
        self.task = {**DONE, "rowLimitApplied": True}
        with self.assertRaises(RowLimitError):
            self.client.download_parquet(TASK, self.path, strict=True)
        self.assertIs(self.client.last_query_cut, True)
        self.task = {"status": "failed", "error": "query failed"}
        with self.assertRaises(QueryFailedError):
            self.client.download_parquet(TASK, self.path)
        self.assertIsNone(self.client.last_query_cut)
        self.assertEqual(self.links, 0)
        self.assertEqual(list(self.path.parent.iterdir()), [])


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
