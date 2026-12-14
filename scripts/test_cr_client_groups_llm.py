"""Offline test of cr_client's catalog groups and LLM-context wrappers.

`list_groups` wraps GET /data-explorer/catalog/{schema}/groups and
`get_llm_context` wraps GET /data-explorer/catalog/llm-context. A recording
transport adapter is mounted on the client's requests session, so each check
sees the request requests would send (method, URL, headers) and answers it with
a canned response. Sockets are blocked, so a request that bypasses the adapter
fails instead of reaching a network.

    python3 scripts/test_cr_client_groups_llm.py [REPO_ROOT]
"""

import json
import os
import socket
import sys
from urllib.parse import parse_qs, urlsplit

import requests
from requests.adapters import BaseAdapter

ROOT = sys.argv[1] if len(sys.argv) > 1 else os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from cr_client import CetaResearch, CetaResearchError  # noqa: E402


def _no_network(*args, **kwargs):
    raise OSError("network blocked in this offline test")


socket.socket.connect = _no_network
socket.create_connection = _no_network

BASE = "https://example.invalid/api/v1"
KEY = "offline-test-key"
GROUPS = {
    "groups": [
        {"value": "market_data", "tableCount": 12, "hasChildren": True},
        {"value": "fundamentals", "tableCount": 30, "hasChildren": False},
    ],
    "totalCount": 2, "page": 1, "pageSize": 200, "totalPages": 1,
}
LLM = {
    "type_legend": {"s": "string", "d": "double"},
    "tables": {
        "fmp.profile": {"columns": {"symbol": "s", "price": "d"}, "pk": ["symbol"]},
        "fmp.stock_eod": {"columns": {"symbol": "s", "date": "s", "close": "d"}},
    },
    "tableCount": 2, "columnCount": 5, "charCount": 180,
    "truncated": False, "droppedTables": ["fmp.no_such_table"], "errors": ["fmp.flaky_table"],
}

failures = []


def check(name, ok, detail=""):
    print(("PASS " if ok else "FAIL ") + name + ("" if ok else f": {detail}"))
    if not ok:
        failures.append(name)


class Recorder(BaseAdapter):
    """Records each prepared request and answers with the next canned reply."""

    def __init__(self):
        super().__init__()
        self.sent = []
        self.replies = []

    def send(self, request, **kwargs):
        self.sent.append(request)
        status, body = self.replies.pop(0)
        resp = requests.Response()
        resp.status_code = status
        resp._content = (body if isinstance(body, str) else json.dumps(body)).encode()
        resp.headers["Content-Type"] = "application/json"
        resp.encoding = "utf-8"
        resp.url = request.url
        resp.request = request
        return resp

    def close(self):
        pass


def client(*replies):
    cr = CetaResearch(api_key=KEY, base_url=BASE)
    rec = Recorder()
    rec.replies = list(replies)
    cr.session.mount("https://", rec)
    cr.session.mount("http://", rec)
    return cr, rec


def query(request):
    return parse_qs(urlsplit(request.url).query, keep_blank_values=True)


def raised(fn):
    try:
        fn()
    except CetaResearchError as e:
        return str(e)
    return None


SCENARIOS = []


def scenario(fn):
    SCENARIOS.append(fn)
    return fn


@scenario
def s1_bare_groups():
    """S1: no arguments beyond the schema: bare URL, JSON back unchanged."""
    cr, rec = client((200, GROUPS))
    out = cr.list_groups("fmp")
    req = rec.sent[0]
    check("S1 list_groups URL", req.url == f"{BASE}/data-explorer/catalog/fmp/groups", req.url)
    check("S1 list_groups returns the JSON", out == GROUPS, out)


@scenario
def s2_query_keys():
    """S2: every query key, spelled as the route spells it."""
    cr, rec = client((200, GROUPS))
    cr.list_groups("fmp", category="market_data", page=2, page_size=50)
    got = query(rec.sent[0])
    want = {"category": ["market_data"], "page": ["2"], "pageSize": ["50"]}
    check("S2 list_groups query keys", got == want, got)


@scenario
def s3_empty_category():
    """S3: an empty category is sent present and empty; unset page keys stay off."""
    cr, rec = client((200, GROUPS))
    cr.list_groups("fmp", category="")
    got = query(rec.sent[0])
    check("S3 empty category sent", got == {"category": [""]}, got)


@scenario
def s4_schema_quoted():
    """S4: the schema is one quoted path segment."""
    cr, rec = client((200, GROUPS))
    cr.list_groups("a/b c?")
    path = urlsplit(rec.sent[0].url).path
    check("S4 schema quoted into one segment",
          path == "/api/v1/data-explorer/catalog/a%2Fb%20c%3F/groups", path)


@scenario
def s5_groups_404():
    """S5: a 404 raises with the status and the server's message."""
    cr, rec = client((404, {"error": "Catalog resource not found"}))
    msg = raised(lambda: cr.list_groups("no_such_schema"))
    check("S5 404 raises CetaResearchError", msg is not None, "no error raised")
    check("S5 message names the operation and status, then the body",
          bool(msg) and msg.startswith("List catalog groups failed (404): ")
          and "Catalog resource not found" in msg, msg)


@scenario
def s6_llm_list():
    """S6: a list of tables is comma-joined into one tables value."""
    cr, rec = client((200, LLM))
    out = cr.get_llm_context(["fmp.profile", "fmp.stock_eod"])
    req = rec.sent[0]
    check("S6 llm-context path",
          urlsplit(req.url).path == "/api/v1/data-explorer/catalog/llm-context", req.url)
    check("S6 one tables value, comma-joined", query(req) == {"tables": ["fmp.profile,fmp.stock_eod"]},
          query(req))
    check("S6 llm-context returns the JSON whole, dropped and errored names included", out == LLM, out)


@scenario
def s7_llm_string_tuple():
    """S7: a comma string and a tuple send the same tables value."""
    for label, arg in (("string", "fmp.profile,fmp.stock_eod"),
                       ("tuple", ("fmp.profile", "fmp.stock_eod"))):
        cr, rec = client((200, LLM))
        cr.get_llm_context(arg)
        got = query(rec.sent[0])
        check(f"S7 tables from a {label}", got == {"tables": ["fmp.profile,fmp.stock_eod"]}, got)


@scenario
def s8_llm_400():
    """S8: a 400 raises with the status and the body cut to 500 characters."""
    cr, rec = client((400, "E" * 500 + "TAIL"))
    msg = raised(lambda: cr.get_llm_context(["t%d" % i for i in range(201)]))
    check("S8 400 raises CetaResearchError", msg is not None, "no error raised")
    check("S8 message is the operation, status and the body's first 500 characters",
          msg == "Get LLM context failed (400): " + "E" * 500, msg)


@scenario
def s9_one_get_with_key():
    """S9: each call is one GET carrying the API key, nothing else on the wire."""
    cr, rec = client((200, GROUPS), (200, LLM))
    cr.list_groups("fmp")
    cr.get_llm_context(["fmp.profile"])
    check("S9 one request per call", len(rec.sent) == 2, len(rec.sent))
    check("S9 every request a GET", all(r.method == "GET" for r in rec.sent),
          [r.method for r in rec.sent])
    check("S9 every request carries the API key",
          all(r.headers.get("X-API-Key") == KEY for r in rec.sent),
          [r.headers.get("X-API-Key") for r in rec.sent])


@scenario
def s10_tables_untouched():
    """S10: tables reach the wire as given; the trimming, dedup and cap are the server's."""
    for label, arg, want in (
            ("order, duplicate and space kept", [" b.t", "a.t", "a.t"], " b.t,a.t,a.t"),
            ("an empty list", [], ""),
            ("200 names", ["s.t%d" % i for i in range(200)], ",".join("s.t%d" % i for i in range(200))),
            ("201 names", ["s.t%d" % i for i in range(201)], ",".join("s.t%d" % i for i in range(201)))):
        cr, rec = client((200, LLM))
        cr.get_llm_context(arg)
        got = query(rec.sent[0])
        check(f"S10 tables sent untouched: {label}", got == {"tables": [want]}, got)


@scenario
def s11_paging_passed_through():
    """S11: out-of-range paging reaches the wire as given, and the 400 raises."""
    cr, rec = client((400, {"error": "page must be >= 1"}))
    msg = raised(lambda: cr.list_groups("fmp", page=0, page_size=501))
    got = query(rec.sent[0])
    check("S11 page and pageSize sent as given", got == {"page": ["0"], "pageSize": ["501"]}, got)
    check("S11 the 400 raises CetaResearchError", bool(msg) and "(400)" in msg, msg)


@scenario
def s12_dot_segments_refused():
    """S12: an empty, "." or ".." schema raises ValueError and sends nothing."""
    for schema in ("..", ".", ""):
        cr, rec = client((200, GROUPS))
        try:
            cr.list_groups(schema)
            err = None
        except ValueError as e:
            err = e
        check(f"S12 list_groups({schema!r}) raises ValueError", err is not None, "no error raised")
        check(f"S12 list_groups({schema!r}) sends nothing", rec.sent == [], [r.url for r in rec.sent])


for fn in SCENARIOS:
    try:
        fn()
    except Exception as e:  # a scenario that crashes fails alone; the rest still run
        check(fn.__doc__.split(":")[0], False, f"{type(e).__name__}: {e}")

print(f"\n{len(failures)} failed" if failures else "\nall passed")
sys.exit(1 if failures else 0)
