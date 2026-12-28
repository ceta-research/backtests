#!/usr/bin/env python3
"""Offline tests for storing, reading, listing and deleting named files.

Run with python scripts/test_cr_client_objects.py [repo root]. A fake transport plays
the API and its storage, and records each prepared request without opening sockets.
"""
import json
import os
import re
import sys
import tempfile
import traceback
import unittest
from pathlib import Path
from unittest import mock
from urllib.parse import parse_qs, quote, unquote, urlsplit

import duckdb_threads  # noqa: F401

import requests

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from cr_client import CetaResearch, CetaResearchError, ObjectNotFoundError  # noqa: E402

from test_cr_client_download import File  # noqa: E402
from test_cr_client_query import response  # noqa: E402

BASE = "https://api.example.test/api/v1"
STORAGE = "https://storage.example.test/"
SIGNATURE = "signature-1"
KEY = "test-key"
STORED_AT = "2027-01-02T03:04:05Z"
TYPE = "application/x-test"
NOT_FOUND = {"error": "NOT_FOUND", "message": "File not found"}
BAD_NAME = {"error": "BAD_REQUEST", "message": "name must be 1 to 255 ASCII letters"}


def link(name):
    return f"{STORAGE}{quote(name, safe='')}?sig={SIGNATURE}"


class Store:
    """The API and its storage. replies[(method, step)] overrides one step's answer, or raises it."""

    def __init__(self, page=1000):
        self.files = {}      # confirmed: name to bytes
        self.landed = {}     # in storage, confirmed or not
        self.sent = []       # (method, step), in order
        self.requests = []
        self.options = []
        self.bodies = []     # what each storage PUT was given, before it is read
        self.replies = {}
        self.page = page
        self.queries = []    # each list call's query
        self.during_upload = None
        self.key = KEY
        self.base = BASE

    def send(self, request, **options):
        resp = self.answer(request, options)
        resp.request, resp.url = request, request.url
        return resp

    def answer(self, request, options):
        self.requests.append(request)
        self.options.append(options)
        storage = request.url.startswith(STORAGE)
        path = urlsplit(request.url).path
        if storage:
            step, name = "storage", unquote(path[1:])
        else:
            assert request.url.startswith(self.base + "/"), request.url
            assert request.headers["X-API-Key"] == self.key
            path = path[len(urlsplit(self.base).path):]
            if path == "/auth/csrf-token":
                return response({"token": "csrf-1"})
            parts = path.split("/")
            assert parts[1] == "objects" and len(parts) <= 4, path
            step = {2: "list", 3: "object"}.get(len(parts)) or parts[3]
            name = unquote(parts[2]) if len(parts) > 2 else None
            assert request.method == "GET" or request.headers["X-CSRF-Token"] == "csrf-1"
        self.sent.append((request.method, step))
        reply = self.replies.get((request.method, step))
        if storage and request.method == "PUT":
            self.bodies.append(request.body)
            assert "Transfer-Encoding" not in request.headers
            data = request.body.read()    # never plain bytes, which one timeout would cover as a whole
            if reply is None:
                assert request.headers["Content-Length"] == str(len(data)), "wrong length"
                assert self.signed == (name, len(data)), "not the size the link was signed for"
                self.landed[name] = data
            if self.during_upload:
                self.during_upload()
        if isinstance(reply, Exception):
            raise reply
        if reply is not None:
            return reply
        if name is not None and not re.fullmatch(r"[A-Za-z0-9._-]([A-Za-z0-9 ._-]*[A-Za-z0-9._-])?", name):
            return response(BAD_NAME, 400)
        return getattr(self, f"{request.method.lower()}_{step}")(request, name)

    def put_object(self, request, name):
        body = json.loads(request.body)
        assert list(body) == ["size"], body
        self.signed = (name, body["size"])
        return response({"url": link(name), "method": "PUT", "expiresAt": STORED_AT,
                         "headers": {"Content-Type": TYPE, "Content-Length": str(body["size"])}})

    def put_storage(self, request, name):
        assert request.headers["Content-Type"] == TYPE
        return response()

    def post_confirm(self, request, name):
        if name not in self.landed:
            return response(NOT_FOUND, 404)
        self.files[name] = self.landed[name]
        return response(self.row(name))

    def row(self, name):
        return {"name": name, "size": len(self.files[name]), "storedAt": STORED_AT}

    def get_object(self, request, name):
        if name not in self.files:
            return response(NOT_FOUND, 404)
        return response({"url": link(name), "expiresAt": STORED_AT})

    def get_storage(self, request, name):
        data = self.files[name]
        return response(data, headers={"Content-Length": str(len(data))})

    def delete_object(self, request, name):
        if self.files.pop(name, None) is None:
            return response(NOT_FOUND, 404)
        return response(code=204)

    def get_list(self, request, name):
        query = parse_qs(urlsplit(request.url).query)
        self.queries.append(query)
        after = query.get("after", [""])[0]
        names = [n for n in sorted(self.files) if n > after]
        size = min(self.page, int(query.get("limit", ["100"])[0]))
        body = {"objects": [self.row(n) for n in names[:size]], "limitBytes": 1000,
                "usedBytes": sum(map(len, self.files.values())) + 100 * len(self.queries)}
        if len(names) > size:
            body["nextAfter"] = names[size - 1]
        return response(body)


class ObjectTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.store = Store()
        patch = mock.patch("requests.adapters.HTTPAdapter.send", side_effect=self.store.send)
        patch.start()
        self.addCleanup(patch.stop)
        self.client = CetaResearch(api_key=KEY, base_url=BASE)
        self.addCleanup(self.client.session.close)

    def storage_requests(self):
        return [(r, o) for r, o in zip(self.store.requests, self.store.options) if r.url.startswith(STORAGE)]

    def local(self, data, name="local.bin"):
        path = self.folder / name
        path.write_bytes(data)
        return path

    def test_put_asks_uploads_and_confirms_in_order(self):
        result = self.client.put_object("monthly returns.csv", b"a,b\n")
        self.assertEqual(result, {"name": "monthly returns.csv", "size": 4, "storedAt": STORED_AT})
        self.assertEqual(self.store.sent, [("PUT", "object"), ("PUT", "storage"), ("POST", "confirm")])
        self.assertEqual(self.store.files, {"monthly returns.csv": b"a,b\n"})

    def test_put_takes_text_and_any_bytes(self):
        text = "café ₹ 100"
        path = str(self.local(b"not this"))
        for data, stored in ((text, text.encode("utf-8")), (path, path.encode()),
                             (bytearray(b"\x00\xff"), b"\x00\xff"),
                             (memoryview(b"12345678").cast("I"), b"12345678")):
            with self.subTest(type=type(data).__name__):
                self.assertEqual(self.client.put_object("a", data)["size"], len(stored))
                self.assertEqual(self.store.files["a"], stored)

    def test_put_streams_a_local_file_and_closes_it(self):
        path = self.local(b"from disk")
        with mock.patch.object(Path, "read_bytes", side_effect=AssertionError("read the whole file")):
            self.client.put_object("a", path)
        self.store.replies[("PUT", "storage")] = response(code=500)
        with self.assertRaises(CetaResearchError):
            self.client.put_object("b", path)
        self.assertEqual(self.store.files, {"a": b"from disk"})
        self.assertEqual(len(self.store.bodies), 2)
        for body in self.store.bodies:
            self.assertEqual(Path(body.name), path)
            self.assertTrue(body.closed)

    def test_put_refuses_empty_or_unknown_data_before_any_request(self):
        for data in (b"", "", bytearray(), self.local(b"")):
            with self.subTest(data=data), self.assertRaises(ValueError):
                self.client.put_object("a", data)
        for data in (None, 5, ["a"], {"a": 1}):
            with self.subTest(data=data), self.assertRaises(TypeError):
                self.client.put_object("a", data)
        with self.assertRaises(FileNotFoundError):
            self.client.put_object("a", self.folder / "missing")
        self.assertEqual(self.store.requests, [])

    def test_storage_never_sees_the_api_credentials(self):
        netrc = self.local(b"default login someone password private")
        with mock.patch.dict(os.environ, NETRC=str(netrc)):
            self.client.put_object("a", b"1")
            self.client.get_object("a")
            self.client.get_object("a", self.folder / "a")
        sent = self.storage_requests()
        self.assertEqual([r.method for r, _ in sent], ["PUT", "GET", "GET"])
        for request, options in sent:
            for header in ("X-API-Key", "X-CSRF-Token", "Cookie", "Authorization"):
                self.assertNotIn(header, request.headers)
            self.assertGreater(options["timeout"], 0)

    def test_a_failed_upload_is_never_confirmed(self):
        self.client.put_object("a", b"old")
        moved = response(code=307, headers={"Location": STORAGE + "elsewhere"})
        refused = response(b"<StringToSign>private</StringToSign>", 403)
        for reply in (refused, moved, response(code=500)):
            with self.subTest(status=reply.status_code):
                self.store.sent.clear()
                self.store.replies[("PUT", "storage")] = reply
                with self.assertRaisesRegex(CetaResearchError, str(reply.status_code)) as raised:
                    self.client.put_object("a", b"new")
                self.assertEqual(self.store.sent, [("PUT", "object"), ("PUT", "storage")])
                self.assertNotIn("private", str(raised.exception))
                self.assertNotIn(SIGNATURE, str(raised.exception))

    def assert_no_link(self, call, lost):
        with self.assertRaisesRegex(CetaResearchError, type(lost).__name__) as raised:
            call()
        self.assertNotIn(SIGNATURE, "".join(traceback.format_exception(
            type(raised.exception), raised.exception, raised.exception.__traceback__)))

    def test_a_lost_storage_connection_hides_the_link(self):
        self.client.put_object("a", b"old")
        path = self.folder / "a"
        for kind in (requests.ConnectionError, requests.ReadTimeout, requests.exceptions.ChunkedEncodingError):
            with self.subTest(kind=kind.__name__):
                lost = kind(f"lost {link('a')}")
                self.store.sent.clear()
                self.store.replies = {("PUT", "storage"): lost}
                self.assert_no_link(lambda: self.client.put_object("a", b"new"), lost)
                self.assertEqual(self.store.sent, [("PUT", "object"), ("PUT", "storage")])
                for reply in (lost, File([b"o", lost], {"Content-Length": "3"})):
                    self.store.replies = {("GET", "storage"): reply}
                    self.assert_no_link(lambda: self.client.get_object("a", path), lost)
                    self.assertEqual(list(self.folder.iterdir()), [])

    def test_a_local_file_that_changes_is_never_confirmed(self):
        path = self.local(b"12345678")
        os.utime(path, (1, 1))

        def grow():
            with path.open("ab") as file:
                file.write(b"9")

        for change in (grow, lambda: path.write_bytes(b"abcdefgh")):
            with self.subTest(change=change):
                path.write_bytes(b"12345678")
                os.utime(path, (1, 1))
                self.store.sent.clear()
                self.store.during_upload = change
                with self.assertRaisesRegex(CetaResearchError, "changed"):
                    self.client.put_object("a", path)
                self.assertNotIn(("POST", "confirm"), self.store.sent)

    def test_put_checks_what_the_confirm_says(self):
        other = {"name": "a", "size": 99, "storedAt": STORED_AT}
        for reply in (response(other), response(b"null"), response(b"<html>"), response({}),
                      response({"size": 1}),
                      requests.ConnectionError("lost")):
            with self.subTest(reply=reply):
                self.store.replies = {("POST", "confirm"): reply}
                with self.assertRaises((CetaResearchError, requests.ConnectionError)):
                    self.client.put_object("a", b"1")
        for body in (b"null", b"<html>", {}, {"url": link("a")}):
            with self.subTest(body=body):
                self.store.replies = {("PUT", "object"): response(body)}
                self.store.sent.clear()
                with self.assertRaises(CetaResearchError):
                    self.client.put_object("a", b"1")
                self.assertEqual(self.store.sent, [("PUT", "object")])

    def test_get_and_list_refuse_a_malformed_answer(self):
        self.client.put_object("a", b"1")
        page = {"objects": [], "usedBytes": 0, "limitBytes": 0}
        answers = [(("GET", "object"), lambda: self.client.get_object("a"), body)
                   for body in (b"null", b"<html>", {}, {"url": 5})]
        answers += [(("GET", "list"), self.client.list_objects, body)
                    for body in (b"[]", *({k: v for k, v in page.items() if k != gone} for gone in page))]
        for step, call, body in answers:
            with self.subTest(step=step, body=body):
                self.store.replies = {step: response(body)}
                with self.assertRaisesRegex(CetaResearchError, "unexpected response"):
                    call()

    def test_api_refusals_carry_the_servers_message(self):
        self.client.put_object("a", b"1")
        full = {"error": "STORAGE_QUOTA_EXCEEDED", "message": "This file needs 9 more bytes"}
        down = {"error": "STORAGE_UNAVAILABLE", "message": "Storage didn't answer"}
        put, get = (lambda: self.client.put_object("a", b"2")), (lambda: self.client.get_object("a"))
        for step, call, code, body in (
            (("PUT", "object"), put, 409, full), (("POST", "confirm"), put, 409, full),
            (("POST", "confirm"), put, 502, down), (("GET", "object"), get, 503, down),
            (("GET", "list"), self.client.list_objects, 503, down),
            (("DELETE", "object"), lambda: self.client.delete_object("a"), 502, down),
        ):
            with self.subTest(step=step, code=code):
                self.store.replies = {step: response(body, code)}
                with self.assertRaisesRegex(CetaResearchError, body["message"]) as raised:
                    call()
                self.assertIn(str(code), str(raised.exception))
                for shapeless in (b"null", b"<html>gateway</html>", b"[]"):
                    self.store.replies = {step: response(shapeless, 502)}
                    with self.assertRaisesRegex(CetaResearchError, "502"):
                        call()
                self.store.replies = {step: response(b"", 429, {"Retry-After": "17"})}
                with self.assertRaisesRegex(CetaResearchError, "17"):
                    call()

    def test_get_returns_the_stored_bytes(self):
        data = bytes(range(256))
        self.client.put_object("a.bin", data)
        self.assertEqual(self.client.get_object("a.bin"), data)
        self.assertEqual(self.storage_requests()[-1][0].headers["Accept-Encoding"], "identity")

    def test_get_saves_to_a_path_only_when_complete(self):
        self.client.put_object("a", b"new data")
        path = self.local(b"old")

        def chunks():
            yield b"new "
            self.assertEqual(path.read_bytes(), b"old")
            yield b"data"

        length = {"Content-Length": "8"}
        file = File(chunks(), length)
        self.store.replies[("GET", "storage")] = file
        self.assertEqual(self.client.get_object("a", str(path)), path)
        self.assertEqual(path.read_bytes(), b"new data")
        self.assertTrue(file.closed)
        for bad in (File([b"new"], length), File([b"new"]),
                    File([b"new data"], length, status=206),
                    File([b"new data"], {**length, "Content-Encoding": "gzip"}),
                    File([b"new", requests.ConnectionError()], length),
                    File([], status=403)):
            with self.subTest(status=bad.status_code, chunks=bad.chunks):
                self.store.replies[("GET", "storage")] = bad
                with self.assertRaises(CetaResearchError):
                    self.client.get_object("a", path)
                self.assertTrue(bad.closed)
                self.assertEqual(path.read_bytes(), b"new data")
                self.assertEqual(list(self.folder.iterdir()), [path])

    def test_get_follows_no_redirect(self):
        self.client.put_object("a", b"1")
        self.store.sent.clear()
        self.store.replies[("GET", "storage")] = response(b"1", 307, {"Location": STORAGE + "elsewhere"})
        with self.assertRaisesRegex(CetaResearchError, "307"):
            self.client.get_object("a")
        self.assertEqual(self.store.sent, [("GET", "object"), ("GET", "storage")])

    def test_get_into_memory_refuses_a_short_body(self):
        self.client.put_object("a", b"12345678")
        self.store.replies[("GET", "storage")] = response(b"123", headers={"Content-Length": "8"})
        with self.assertRaisesRegex(CetaResearchError, "Expected 8 bytes, received 3"):
            self.client.get_object("a")

    def test_only_a_missing_file_is_not_found(self):
        for call, step in ((self.client.get_object, ("GET", "object")),
                           (self.client.delete_object, ("DELETE", "object"))):
            with self.subTest(step=step):
                self.store.replies = {}
                with self.assertRaisesRegex(ObjectNotFoundError, "missing"):
                    call("missing")
                for body in (b"404 page not found", {"error": "OTHER"}, ["NOT_FOUND"]):
                    self.store.replies = {step: response(body, 404)}
                    with self.assertRaises(CetaResearchError) as raised:
                        call("missing")
                    self.assertNotIsInstance(raised.exception, ObjectNotFoundError)
        for step in (("PUT", "object"), ("POST", "confirm")):
            self.store.replies = {step: response(NOT_FOUND, 404)}
            with self.subTest(step=step), self.assertRaises(CetaResearchError) as raised:
                self.client.put_object("a", b"1")
            self.assertNotIsInstance(raised.exception, ObjectNotFoundError)

    def test_list_gathers_every_page(self):
        self.assertEqual(self.client.list_objects(), {"objects": [], "usedBytes": 100, "limitBytes": 1000})
        names = ["a", "b c.csv", "d", "e", "f"]
        for name in names:
            self.client.put_object(name, b"12")
        self.store.page = 2
        self.store.queries.clear()
        listed = self.client.list_objects()
        self.assertEqual([o["name"] for o in listed["objects"]], names)
        self.assertEqual({k: v for k, v in listed.items() if k != "objects"}, {"usedBytes": 310, "limitBytes": 1000})
        self.assertEqual(self.store.queries, [{"limit": ["1000"]}, {"limit": ["1000"], "after": ["b c.csv"]},
                                              {"limit": ["1000"], "after": ["e"]}])

    def test_list_stops_on_a_cursor_that_does_not_advance(self):
        page = {"objects": [], "usedBytes": 0, "limitBytes": 0}
        for cursors in (["b", "b"], ["b", "a"], [5]):
            answers = [response({**page, "nextAfter": c}) for c in cursors]
            with self.subTest(cursors=cursors), mock.patch.object(self.store, "get_list", side_effect=answers), \
                    self.assertRaises(CetaResearchError):
                self.client.list_objects()

    def test_delete_removes_the_file(self):
        self.client.put_object("a", b"1")
        self.assertIsNone(self.client.delete_object("a"))
        self.assertEqual(self.store.files, {})

    def test_a_name_is_always_one_path_segment(self):
        calls = (lambda n: self.client.put_object(n, b"1"), self.client.get_object, self.client.delete_object)
        for name in ("a/confirm", "a?b", "a#b", "a%2Fb", "../a", " a", "caf\u00e9"):
            for call in calls:
                with self.subTest(name=name), self.assertRaisesRegex(CetaResearchError, BAD_NAME["message"]):
                    call(name)
                self.assertEqual(self.store.requests[-1].url, f"{BASE}/objects/{quote(name, safe='')}")
        self.store.requests.clear()
        for name, error in (("", ValueError), (".", ValueError), ("..", ValueError), (None, TypeError), (5, TypeError)):
            for call in calls:
                with self.subTest(name=name), self.assertRaises(error):
                    call(name)
        self.assertEqual(self.store.requests, [])

    def test_a_run_uses_its_own_key_and_host(self):
        self.store.key, self.store.base = "run-key", "https://run.example.test/api/v1"
        with mock.patch.dict(os.environ, {"CR_API_KEY": "run-key", "CR_BASE_URL": self.store.base}, clear=True):
            client = CetaResearch()
        self.addCleanup(client.session.close)
        client.put_object("a", "text")
        self.assertEqual(client.get_object("a"), b"text")
        self.assertEqual([o["name"] for o in client.list_objects()["objects"]], ["a"])
        client.delete_object("a")
        self.assertEqual(client.list_objects()["objects"], [])


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
