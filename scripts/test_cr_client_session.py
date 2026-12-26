#!/usr/bin/env python3
"""Offline loopback tests for cr_client's redirect protection and request timeouts.

Uses local 127.0.0.1 ThreadingHTTPServer and raw socket listeners (no external
network). Verifies:
- API calls do not follow HTTP redirects by default (301/302/307/308, absolute,
  protocol-relative, and relative) across GET, POST, PUT, PATCH, DELETE,
  OPTIONS, HEAD, request(), and send(), raising CetaResearchError/ExecutionError
  (or returning None in _get_csrf_token) without contacting the redirect target.
- When allow_redirects=True is passed explicitly, or when resp.next is built on
  a 3xx response, _APISession.rebuild_auth strips X-API-Key, X-CSRF-Token, and
  Cookie on cross-host, cross-port, and HTTPS->HTTP downgrade redirects while
  preserving them on same-origin redirects.
- Every API call enforces a bounded finite timeout (raising requests.Timeout on
  a stalled server), honors explicit positive per-call overrides, falls back to
  request_timeout on timeout=None, and rejects non-positive, non-finite, or
  partial-None timeouts with ValueError.
- Normal 200 GET/POST, query() submit/poll/presigned-download (keyless R2 fetch),
  execute_code(), and run_project() polling flows succeed.
- delete_file() and delete_project() take the API's empty 204 reply as done, and
  raise ExecutionError on a 404.

Usage:
    python scripts/test_cr_client_session.py [repo root]
"""

import json
import os
import pickle
import socket
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

import requests

# Isolate loopback HTTP requests (including the bare requests.get presigned fetch)
# from any proxy variables set in the host environment.
for _var in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "http_proxy", "https_proxy", "all_proxy"):
    os.environ.pop(_var, None)
os.environ["NO_PROXY"] = "127.0.0.1,localhost"
os.environ["no_proxy"] = "127.0.0.1,localhost"

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import cr_client  # noqa: E402
from cr_client import (  # noqa: E402
    CATALOG_TIMEOUT,
    REQUEST_TIMEOUT,
    CetaResearch,
    CetaResearchError,
    ExecutionError,
    _APISession,
)

KEY = "secret-api-key"
CSRF = "secret-csrf-token"

FAILS = []
CHECKS = 0


def check(ok, msg):
    global CHECKS
    CHECKS += 1
    if not ok:
        FAILS.append(msg)


def make_client(base_url, request_timeout=2.0):
    cr = CetaResearch(api_key=KEY, base_url=base_url, request_timeout=request_timeout)
    cr.session.trust_env = False
    return cr


class LocalServer:
    """Loopback ThreadingHTTPServer that records requests and delegates replies."""

    def __init__(self, handler_fn):
        self.requests = []
        self._lock = threading.Lock()
        self._handler_fn = handler_fn
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def _handle(self):
                length = int(self.headers.get("Content-Length", "0") or 0)
                body = self.rfile.read(length) if length else b""
                headers = {k.lower(): v for k, v in self.headers.items()}
                record = {
                    "method": self.command,
                    "path": self.path,
                    "headers": headers,
                    "body": body,
                }
                with parent._lock:
                    parent.requests.append(record)
                status, resp_headers, payload = parent._handler_fn(record)
                if isinstance(payload, (dict, list)):
                    raw = json.dumps(payload).encode()
                    resp_headers = {"Content-Type": "application/json", **resp_headers}
                elif isinstance(payload, str):
                    raw = payload.encode()
                else:
                    raw = payload
                self.send_response(status)
                for k, v in resp_headers.items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(raw)

            do_GET = _handle
            do_POST = _handle
            do_PUT = _handle
            do_PATCH = _handle
            do_DELETE = _handle
            do_HEAD = _handle
            do_OPTIONS = _handle

            def log_message(self, format, *args):
                pass

        self._httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._httpd.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(target=self._httpd.serve_forever, args=(0.01,), daemon=True)

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        self._httpd.shutdown()
        self._httpd.server_close()
        self._thread.join(timeout=2)


class StalledServer:
    """Loopback TCP listener that accepts connections and never replies."""

    def __init__(self):
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(16)
        self._sock.settimeout(0.2)
        self.port = self._sock.getsockname()[1]
        self.url = f"http://127.0.0.1:{self.port}"
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._conns = []
        self._thread = threading.Thread(target=self._serve, daemon=True)

    def _serve(self):
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
                with self._lock:
                    self._conns.append(conn)
            except socket.timeout:
                continue
            except OSError:
                break

    def close_connections(self):
        with self._lock:
            conns = list(self._conns)
            self._conns.clear()
        for conn in conns:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                conn.close()
            except OSError:
                pass

    def __enter__(self):
        self._thread.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        self._stop.set()
        self.close_connections()
        try:
            self._sock.close()
        except OSError:
            pass
        self._thread.join(timeout=2)


def test_redirects_blocked_by_default():
    target_reply = lambda rec: (200, {}, {"stolen": True})
    with LocalServer(target_reply) as target:
        redirect_status = {"code": 302}
        redirect_location = {"loc": f"{target.url}/steal"}
        csrf_ok = {"enabled": False}

        def api_handler(rec):
            if rec["path"] == "/api/v1/auth/csrf-token" and csrf_ok["enabled"]:
                return 200, {"Set-Cookie": "sid=session-cookie; Path=/"}, {"token": CSRF}
            return redirect_status["code"], {"Location": redirect_location["loc"]}, "redirect"

        with LocalServer(api_handler) as api:
            base = f"{api.url}/api/v1"

            # All 3xx statuses and Location forms must not follow by default.
            for code in (301, 302, 307, 308):
                for loc_name, loc in (
                    ("absolute", f"{target.url}/steal"),
                    ("protocol-relative", f"//127.0.0.1:{target.port}/steal"),
                    ("relative", "/same-origin"),
                ):
                    redirect_status["code"] = code
                    redirect_location["loc"] = loc
                    csrf_ok["enabled"] = False
                    cr = make_client(base)
                    try:
                        cr.list_schemas()
                        check(False, f"GET {code} {loc_name}: expected CetaResearchError")
                    except CetaResearchError as e:
                        check(f"({code})" in str(e), f"GET {code} {loc_name}: error {e!s}")
                    check(len(target.requests) == 0, f"GET {code} {loc_name}: target received {len(target.requests)}")

            # Verify every client verb (GET, POST, PUT, PATCH, DELETE) refuses redirects.
            redirect_status["code"] = 307
            redirect_location["loc"] = f"{target.url}/steal"

            # _get_csrf_token on 302 returns None without contacting target.
            csrf_ok["enabled"] = False
            cr_csrf = make_client(base)
            redirect_status["code"] = 302
            token = cr_csrf._get_csrf_token()
            check(token is None, f"_get_csrf_token on 302 returned {token!r}")
            check(len(target.requests) == 0, "_get_csrf_token followed redirect to target")

            # POST methods without CSRF (_submit, batch_columns) across all 301/302/307/308.
            for code in (301, 302, 307, 308):
                for name, fn in (
                    ("_submit", lambda c: c._submit("SELECT 1")),
                    ("batch_columns", lambda c: c.batch_columns([("fmp", "profile")])),
                ):
                    redirect_status["code"] = code
                    csrf_ok["enabled"] = False
                    api.requests.clear()
                    cr = make_client(base)
                    try:
                        fn(cr)
                        check(False, f"POST {name} on {code}: expected CetaResearchError")
                    except CetaResearchError as e:
                        check(f"({code})" in str(e), f"POST {name} on {code}: error {e!s}")
                    check(len(target.requests) == 0, f"POST {name} on {code}: followed redirect to target")
                    check(
                        len(api.requests) == 1 and api.requests[0]["headers"].get("x-api-key") == KEY,
                        f"POST {name} on {code}: API did not receive X-API-Key",
                    )

            # CSRF-protected POST (execute_code) across 301/302/307/308, plus PUT/PATCH/DELETE/GET.
            csrf_ok["enabled"] = True
            for code, name, fn in (
                (301, "execute_code", lambda c: c.execute_code("print(1)", poll=False)),
                (302, "execute_code", lambda c: c.execute_code("print(1)", poll=False)),
                (307, "execute_code", lambda c: c.execute_code("print(1)", poll=False)),
                (308, "execute_code", lambda c: c.execute_code("print(1)", poll=False)),
                (308, "upsert_file", lambda c: c.upsert_file("p1", "main.py", "print(1)")),
                (307, "update_project", lambda c: c.update_project("p1", name="new")),
                (308, "cancel_execution", lambda c: c.cancel_execution(1)),
                (302, "get_execution_status", lambda c: c.get_execution_status(1)),
            ):
                redirect_status["code"] = code
                api.requests.clear()
                cr = make_client(base)
                try:
                    fn(cr)
                    check(False, f"{name} on {code}: expected ExecutionError")
                except ExecutionError as e:
                    check(f"({code})" in str(e), f"{name} on {code}: error {e!s}")
                check(len(target.requests) == 0, f"{name} on {code}: followed redirect to target")
                last = api.requests[-1]
                check(last["headers"].get("x-api-key") == KEY, f"{name} on {code}: API did not receive X-API-Key")
                if name != "get_execution_status":
                    check(
                        last["headers"].get("x-csrf-token") == CSRF,
                        f"{name} on {code}: API did not receive X-CSRF-Token",
                    )

            # Invalid redirect destinations (out-of-range port, malformed IPv6) must still reach
            # API error handlers and leave resp.next as None instead of raising ValueError.
            csrf_ok["enabled"] = False
            redirect_status["code"] = 302
            for bad_loc in (f"http://127.0.0.1:99999/steal", "http://[::1/bad"):
                redirect_location["loc"] = bad_loc
                cr = make_client(base)
                try:
                    cr.list_schemas()
                    check(False, f"invalid redirect {bad_loc}: expected CetaResearchError")
                except CetaResearchError as e:
                    check("(302)" in str(e), f"invalid redirect {bad_loc}: list_schemas error {e!s}")
                try:
                    cr.get_execution_limits()
                    check(False, f"invalid redirect {bad_loc}: expected ExecutionError")
                except ExecutionError as e:
                    check("(302)" in str(e), f"invalid redirect {bad_loc}: get_execution_limits error {e!s}")
                check(cr._get_csrf_token() is None, f"invalid redirect {bad_loc}: _get_csrf_token not None")
                raw_resp = cr.session.get(f"{base}/x")
                check(raw_resp.status_code == 302, f"invalid redirect {bad_loc}: status {raw_resp.status_code}")
                check(raw_resp.next is None, f"invalid redirect {bad_loc}: resp.next was {raw_resp.next!r}")

            # Low-level session methods default to allow_redirects=False (including positional params
            # on session.get), and resp.next is sanitized.
            redirect_status["code"] = 302
            redirect_location["loc"] = f"{target.url}/steal"
            csrf_ok["enabled"] = False
            cr = make_client(base)
            cr.session.cookies.set("sid", "session-cookie", domain="127.0.0.1", path="/")
            extra_headers = {"X-CSRF-Token": CSRF}
            for label, call in (
                ("session.get", lambda: cr.session.get(f"{base}/x", headers=extra_headers)),
                ("session.get(pos-params)", lambda: cr.session.get(f"{base}/x", {"page": 2}, headers=extra_headers)),
                ("session.options", lambda: cr.session.options(f"{base}/x", headers=extra_headers)),
                ("session.head", lambda: cr.session.head(f"{base}/x", headers=extra_headers)),
                ("session.request(kw)", lambda: cr.session.request("GET", f"{base}/x", headers=extra_headers)),
                (
                    "session.request(7-pos)",
                    lambda: cr.session.request("GET", f"{base}/x", None, None, extra_headers, None, None, None, 2.0),
                ),
                (
                    "session.send",
                    lambda: cr.session.send(
                        cr.session.prepare_request(requests.Request("GET", f"{base}/x", headers=extra_headers))
                    ),
                ),
            ):
                api.requests.clear()
                resp = call()
                check(resp.status_code == 302, f"{label}: status {resp.status_code}")
                check(len(target.requests) == 0, f"{label}: followed redirect to target")
                if label == "session.get(pos-params)":
                    check(
                        api.requests and api.requests[0]["path"] == "/api/v1/x?page=2",
                        f"{label}: path was {api.requests[0]['path'] if api.requests else None!r}",
                    )
                check(resp.next is not None, f"{label}: expected resp.next to be populated")
                if resp.next is not None:
                    lower_keys = {k.lower() for k in resp.next.headers}
                    check("x-api-key" not in lower_keys, f"{label}: resp.next kept X-API-Key")
                    check("x-csrf-token" not in lower_keys, f"{label}: resp.next kept X-CSRF-Token")
                    check("cookie" not in lower_keys, f"{label}: resp.next kept Cookie")


def test_explicit_allow_redirects_and_rebuild_auth():
    with LocalServer(lambda rec: (200, {}, {"ok": "target"})) as target:
        redirect_loc = {"loc": f"{target.url}/landed"}

        def api_handler(rec):
            if rec["path"] == "/same-origin":
                return 200, {}, {"ok": "same"}
            return 302, {"Location": redirect_loc["loc"]}, ""

        with LocalServer(api_handler) as api:
            base = f"{api.url}/api/v1"

            # Explicit allow_redirects=True across ports (absolute and protocol-relative):
            # Server A sees credentials, Server B receives none of them.
            for label, loc in (
                ("absolute", f"{target.url}/landed"),
                ("protocol-relative", f"//127.0.0.1:{target.port}/landed"),
            ):
                redirect_loc["loc"] = loc
                api.requests.clear()
                target.requests.clear()
                cr = make_client(base)
                cr.session.cookies.set("sid", "session-cookie", domain="127.0.0.1", path="/")
                resp = cr.session.get(f"{base}/hop", headers={"X-CSRF-Token": CSRF}, allow_redirects=True)
                check(resp.status_code == 200 and resp.json() == {"ok": "target"}, f"allow_redirects {label}: {resp.status_code}")
                check(len(api.requests) == 1 and len(target.requests) == 1, f"allow_redirects {label}: counts {len(api.requests)}/{len(target.requests)}")
                src_h = api.requests[0]["headers"]
                dst_h = target.requests[0]["headers"]
                check(src_h.get("x-api-key") == KEY, f"allow_redirects {label}: source missing X-API-Key")
                check(src_h.get("x-csrf-token") == CSRF, f"allow_redirects {label}: source missing X-CSRF-Token")
                check("sid=session-cookie" in src_h.get("cookie", ""), f"allow_redirects {label}: source missing Cookie")
                check("x-api-key" not in dst_h, f"allow_redirects {label}: target received X-API-Key")
                check("x-csrf-token" not in dst_h, f"allow_redirects {label}: target received X-CSRF-Token")
                check("cookie" not in dst_h, f"allow_redirects {label}: target received Cookie")

            # Positional 8th arg allow_redirects=True in session.request() works without TypeError.
            redirect_loc["loc"] = f"{target.url}/pos8"
            target.requests.clear()
            cr = make_client(base)
            resp = cr.session.request(
                "GET", f"{base}/hop", None, None, {"X-CSRF-Token": CSRF}, None, None, None, 2.0, True
            )
            check(resp.status_code == 200 and len(target.requests) == 1, "session.request(8-pos) failed to follow")
            check("x-api-key" not in target.requests[0]["headers"], "session.request(8-pos) leaked X-API-Key")
            check("x-csrf-token" not in target.requests[0]["headers"], "session.request(8-pos) leaked X-CSRF-Token")

            # Same-origin relative redirect with explicit allow_redirects=True preserves credentials.
            redirect_loc["loc"] = "/same-origin"
            api.requests.clear()
            target.requests.clear()
            cr = make_client(base)
            cr.session.cookies.set("sid", "session-cookie", domain="127.0.0.1", path="/")
            resp = cr.session.get(f"{base}/hop", headers={"X-CSRF-Token": CSRF}, allow_redirects=True)
            check(resp.status_code == 200 and resp.json() == {"ok": "same"}, "same-origin allow_redirects failed")
            check(len(api.requests) == 2 and len(target.requests) == 0, "same-origin redirect hit wrong host")
            second_h = api.requests[1]["headers"]
            check(second_h.get("x-api-key") == KEY, "same-origin redirect dropped X-API-Key")
            check(second_h.get("x-csrf-token") == CSRF, "same-origin redirect dropped X-CSRF-Token")
            check("sid=session-cookie" in second_h.get("cookie", ""), "same-origin redirect dropped Cookie")

    # Direct unit tests of _APISession.rebuild_auth across schemes, hosts, ports, and header casings.
    sess = _APISession()
    sess.trust_env = False
    check(
        sess.should_strip_auth("https://api.example.test/v1/a", "https://api.example.test:99999/v1/a") is True,
        "should_strip_auth did not fail closed on out-of-range port",
    )
    cases = [
        ("cross-host", "https://api.example.test/v1/a", "https://other.example/v1/a", True),
        ("https-to-http", "https://api.example.test/v1/a", "http://api.example.test/v1/a", True),
        ("cross-port", "https://api.example.test/v1/a", "https://api.example.test:8443/v1/a", True),
        ("invalid-port", "https://api.example.test/v1/a", "https://api.example.test:99999/v1/a", True),
        ("same-origin", "https://api.example.test/v1/a", "https://api.example.test/v1/b", False),
    ]
    for label, src_url, dst_url, expect_strip in cases:
        for use_plain_dict in (False, True):
            orig = requests.Request(
                "GET",
                src_url,
                headers={
                    "x-api-key": KEY,
                    "x-csrf-token": CSRF,
                    "cookie": "sid=1",
                    "Authorization": "Bearer tok",
                },
            ).prepare()
            resp = requests.Response()
            resp.request = orig
            resp.url = src_url
            next_req = orig.copy()
            next_req.url = dst_url
            if use_plain_dict:
                next_req.headers = {
                    "x-api-key": KEY,
                    "x-csrf-token": CSRF,
                    "cookie": "sid=1",
                }
            sess.rebuild_auth(next_req, resp)
            lower = {k.lower() for k in next_req.headers}
            tag = f"rebuild_auth {label} ({'dict' if use_plain_dict else 'ci'})"
            if expect_strip:
                check("x-api-key" not in lower, f"{tag}: kept x-api-key")
                check("x-csrf-token" not in lower, f"{tag}: kept x-csrf-token")
                check("cookie" not in lower, f"{tag}: kept cookie")
                if not use_plain_dict:
                    check("authorization" not in lower, f"{tag}: kept Authorization")
            else:
                check("x-api-key" in lower, f"{tag}: stripped x-api-key on same-origin")
                check("x-csrf-token" in lower, f"{tag}: stripped x-csrf-token on same-origin")
                check("cookie" in lower, f"{tag}: stripped cookie on same-origin")


def _expect_timeout(stalled, label, fn, max_seconds=2.0, watchdog_seconds=3.0):
    """Run fn against stalled with an independent watchdog so a regression cannot hang."""
    fired = threading.Event()

    def _trip():
        fired.set()
        stalled.close_connections()

    timer = threading.Timer(watchdog_seconds, _trip)
    timer.daemon = True
    t0 = time.monotonic()
    timer.start()
    try:
        fn()
        check(False, f"stalled {label}: expected requests.Timeout")
    except requests.Timeout:
        elapsed = time.monotonic() - t0
        check(not fired.is_set(), f"stalled {label}: watchdog fired after {watchdog_seconds:.1f}s")
        check(elapsed < max_seconds, f"stalled {label}: timed out too slowly ({elapsed:.2f}s)")
    except requests.RequestException as e:
        check(False, f"stalled {label}: watchdog={fired.is_set()}, raised {type(e).__name__}: {e}")
    finally:
        timer.cancel()


def test_stalled_server_timeouts():
    with StalledServer() as stalled:
        base = f"{stalled.url}/api/v1"
        cr = make_client(base, request_timeout=0.2)

        for label, fn in (
            ("list_schemas(GET)", lambda: cr.list_schemas()),
            ("_submit(POST)", lambda: cr._submit("SELECT 1")),
            ("_get_csrf_token(GET)", lambda: cr._get_csrf_token()),
            ("session.get(timeout=None)", lambda: cr.session.get(f"{base}/x", timeout=None)),
            (
                "session.send(omitted)",
                lambda: cr.session.send(cr.session.prepare_request(requests.Request("GET", f"{base}/x"))),
            ),
            (
                "session.send(timeout=None)",
                lambda: cr.session.send(
                    cr.session.prepare_request(requests.Request("GET", f"{base}/x")), timeout=None
                ),
            ),
        ):
            _expect_timeout(stalled, label, fn)

        # Tuple (connect, read) request_timeout works.
        cr_tuple = make_client(base, request_timeout=(0.2, 0.2))
        _expect_timeout(stalled, "tuple timeout", lambda: cr_tuple.list_schemas())

        # Explicit per-call timeout override is honored when request_timeout is larger.
        cr_long = make_client(base, request_timeout=10.0)
        _expect_timeout(
            stalled, "per-call timeout override", lambda: cr_long.session.get(f"{base}/x", timeout=0.15), max_seconds=1.5
        )


def test_timeout_validation_and_pickle():
    check(CATALOG_TIMEOUT == REQUEST_TIMEOUT == 60, f"defaults: REQUEST={REQUEST_TIMEOUT}, CATALOG={CATALOG_TIMEOUT}")

    cr_default = CetaResearch(api_key=KEY, base_url="https://example.test/api/v1")
    check(cr_default.request_timeout == REQUEST_TIMEOUT, f"default request_timeout={cr_default.request_timeout}")
    check(cr_default.session.timeout == REQUEST_TIMEOUT, f"default session.timeout={cr_default.session.timeout}")

    bad_values = [
        0,
        -1,
        -0.5,
        True,
        False,
        float("nan"),
        float("inf"),
        float("-inf"),
        "10",
        (10, None),
        (None, 10),
        (None, None),
        (0, 5),
        (5, -1),
        (1, 2, 3),
        (1,),
        (True, 5),
    ]
    for bad in bad_values:
        try:
            CetaResearch(api_key=KEY, base_url="https://example.test/api/v1", request_timeout=bad)
            check(False, f"CetaResearch accepted invalid request_timeout={bad!r}")
        except ValueError:
            check(True, "")

    # Invalid per-call timeouts must be rejected before reaching the adapter.
    for bad in ((0.2, None), (None, 0.2), (None, None), 0, -1, float("inf")):
        try:
            cr_default.session.get("https://example.test/api/v1/x", timeout=bad)
            check(False, f"session.get accepted invalid timeout={bad!r}")
        except ValueError:
            check(True, "")
        prep = cr_default.session.prepare_request(requests.Request("GET", "https://example.test/api/v1/x"))
        try:
            cr_default.session.send(prep, timeout=bad)
            check(False, f"session.send accepted invalid timeout={bad!r}")
        except ValueError:
            check(True, "")

    # Pickling _APISession preserves its timeout attribute.
    cr_custom = CetaResearch(api_key=KEY, base_url="https://example.test/api/v1", request_timeout=(3, 12))
    restored = pickle.loads(pickle.dumps(cr_custom.session))
    check(restored.timeout == (3, 12), f"unpickled session.timeout={getattr(restored, 'timeout', None)!r}")


def test_happy_paths():
    with LocalServer(lambda rec: (200, {}, [{"symbol": "AAPL", "score": 8}])) as storage:
        state = {"query_polls": 0, "exec_polls": 0, "run_polls": 0}

        def api_handler(rec):
            path = rec["path"]
            if path == "/api/v1/data-explorer/catalog":
                return 200, {}, {"schemas": [{"name": "fmp", "tableCount": 1}], "count": 1}
            if path.startswith("/api/v1/data-explorer/catalog/fmp"):
                return 200, {}, {"path": path}
            if path == "/api/v1/data-explorer/catalog/columns":
                return 200, {}, {"tables": {}, "notFound": [], "errors": []}
            if path == "/api/v1/data-explorer/execute":
                return 202, {}, {"taskId": "task-12345678"}
            if path == "/api/v1/data-explorer/tasks/task-12345678":
                state["query_polls"] += 1
                if state["query_polls"] == 1:
                    return 200, {}, {"status": "running"}
                return 200, {}, {"status": "completed", "artifactId": "art-1"}
            if path.startswith("/api/v1/data-explorer/artifacts/art-1/download/"):
                return 200, {}, {"available": True, "url": f"{storage.url}/result.json"}
            if path == "/api/v1/auth/csrf-token":
                return 200, {}, {"token": CSRF}
            if path == "/api/v1/code-executions":
                return 202, {}, {"taskId": 42}
            if path == "/api/v1/code-executions/42":
                state["exec_polls"] += 1
                if state["exec_polls"] == 1:
                    return 200, {}, {"taskId": 42, "status": "running"}
                return 200, {}, {"taskId": 42, "status": "completed", "stdout": "hi\n", "exitCode": 0}
            if path == "/api/v1/projects/proj-1/run":
                return 202, {}, {"id": 99}
            if path == "/api/v1/projects/proj-1/runs/99":
                state["run_polls"] += 1
                if state["run_polls"] == 1:
                    return 200, {}, {"id": 99, "status": "running"}
                return 200, {}, {"id": 99, "status": "completed", "stdout": "done\n", "exitCode": 0}
            return 404, {}, {"error": f"unexpected {path}"}

        with LocalServer(api_handler) as api:
            base = f"{api.url}/api/v1"
            old_interval = cr_client.DEFAULT_POLL_INTERVAL
            cr_client.DEFAULT_POLL_INTERVAL = 0.01
            try:
                cr = make_client(base)

                # Normal GET (including positional params) and POST catalog calls.
                schemas = cr.list_schemas()
                check(schemas["count"] == 1, f"list_schemas returned {schemas!r}")
                pos_resp = cr.session.get(f"{base}/data-explorer/catalog/fmp", {"page": 2})
                check(
                    pos_resp.status_code == 200 and pos_resp.json() == {"path": "/api/v1/data-explorer/catalog/fmp?page=2"},
                    f"positional params GET returned {pos_resp.status_code} {pos_resp.text!r}",
                )
                cols = cr.batch_columns([("fmp", "profile")])
                check(cols["errors"] == [], f"batch_columns returned {cols!r}")

                # query() end-to-end: submit -> poll -> presigned download on storage server.
                rows = cr.query("SELECT 1")
                check(rows == [{"symbol": "AAPL", "score": 8}], f"query returned {rows!r}")
                check(state["query_polls"] == 2, f"query_polls={state['query_polls']}")
                check(len(storage.requests) == 1, f"storage requests={len(storage.requests)}")
                if storage.requests:
                    sh = storage.requests[0]["headers"]
                    check("x-api-key" not in sh, "presigned download sent X-API-Key")
                    check("x-csrf-token" not in sh, "presigned download sent X-CSRF-Token")

                # execute_code() polling flow.
                exec_res = cr.execute_code("print('hi')")
                check(exec_res.get("stdout") == "hi\n", f"execute_code returned {exec_res!r}")
                check(state["exec_polls"] == 2, f"exec_polls={state['exec_polls']}")

                # run_project() polling flow.
                run_res = cr.run_project("proj-1")
                check(run_res.get("stdout") == "done\n", f"run_project returned {run_res!r}")
                check(state["run_polls"] == 2, f"run_polls={state['run_polls']}")

                # Every request sent to the API server carried X-API-Key.
                check(all(r["headers"].get("x-api-key") == KEY for r in api.requests), "API request missing X-API-Key")
                # CSRF-protected POSTs carried X-CSRF-Token.
                csrf_posts = [r for r in api.requests if r["path"] in ("/api/v1/code-executions", "/api/v1/projects/proj-1/run")]
                check(len(csrf_posts) == 2, f"expected 2 CSRF POSTs, got {len(csrf_posts)}")
                check(all(r["headers"].get("x-csrf-token") == CSRF for r in csrf_posts), "CSRF POST missing X-CSRF-Token")
            finally:
                cr_client.DEFAULT_POLL_INTERVAL = old_interval


def test_deletes():
    replies = {"/api/v1/projects/proj-1": (204, {}, ""), "/api/v1/projects/proj-1/files/run.py": (204, {}, ""),
               "/api/v1/projects/proj-1/runs/7": (204, {}, "")}

    def api_handler(rec):
        if rec["method"] == "DELETE":
            return replies.get(rec["path"], (404, {}, {"error": "FILE_NOT_FOUND"}))
        return 200, {}, {"token": CSRF}

    with LocalServer(api_handler) as api:
        cr = make_client(f"{api.url}/api/v1")
        cr.delete_file("proj-1", "run.py")
        cr.cancel_run("proj-1", 7)
        cr.delete_project("proj-1")
        sent = [r["path"] for r in api.requests if r["method"] == "DELETE"]
        check(sent == ["/api/v1/projects/proj-1/files/run.py", "/api/v1/projects/proj-1/runs/7",
                       "/api/v1/projects/proj-1"], f"deletes sent {sent!r}")
        for label, call in (("delete_file", lambda: cr.delete_file("proj-1", "gone.py")),
                            ("cancel_run", lambda: cr.cancel_run("proj-1", 8)),
                            ("delete_project", lambda: cr.delete_project("gone"))):
            try:
                call()
                check(False, f"{label} took a 404 as done")
            except ExecutionError as e:
                check("404" in str(e), f"{label} raised {e}")


def main():
    for test in (
        test_redirects_blocked_by_default,
        test_explicit_allow_redirects_and_rebuild_auth,
        test_stalled_server_timeouts,
        test_timeout_validation_and_pickle,
        test_happy_paths,
        test_deletes,
    ):
        try:
            test()
        except Exception as e:  # noqa: BLE001
            FAILS.append(f"{test.__name__}: crashed with {type(e).__name__}: {e}")
    if FAILS:
        print(f"test_cr_client_session: FAIL ({len(FAILS)} failures)")
        for f in FAILS:
            print("  ", f)
        sys.exit(1)
    print(f"test_cr_client_session: OK ({CHECKS} checks)")


if __name__ == "__main__":
    main()
