#!/usr/bin/env python3
"""Offline check of cr_client's data catalog methods (no network).

list_schemas, list_tables, get_table, batch_columns, search_tables, list_groups, get_llm_context,
list_joins and list_changes each send one request to their catalog route and return its JSON unchanged.
A fake transport adapter on the client's requests session
records each prepared request and answers from FIXTURES, hand-made in the routes' shapes; sockets are
blocked, so a request sent any other way fails its check. Covered: each method's host (the configured
base URL's), HTTP method, path, query string, body, X-API-Key header and timeout (CATALOG_TIMEOUT);
one request per call, so a page of tables is one GET and 51 pairs from a one-shot iterator are one
POST, in order; subcategory's three states (left out, empty, a value); list_groups' category, page and
page_size sent as given, out-of-range values and an empty category included; get_llm_context's tables
from a list, a tuple or a string, sent comma-joined as given (order, duplicates and spaces kept, an empty
list, 200 and 201 names: the server trims and caps them); a "/" or a space in a schema or
table name stays inside its own path segment in the prepared URL; a non-200 answer raises
CetaResearchError holding the operation, the status and the body's first 500 characters; a base URL with a trailing
slash; and a name that is empty, "." or ".." raises ValueError before any request, since requests
removes dot segments and the request would reach another route.

list_joins and list_changes preserve supplied filters, including empty strings. A nested call
checks that overlapping reads keep their filters separate.

The client is built with a dummy key and base URL, so the CR_* and TS_* variables change nothing.

Usage:
    python scripts/test_cr_client_catalog.py [repo root]
"""

import json
import socket
import sys
from datetime import date
from pathlib import Path
from urllib.parse import parse_qsl, urlsplit

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

import requests
from requests.adapters import BaseAdapter

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from cr_client import CATALOG_TIMEOUT, CetaResearch, CetaResearchError  # noqa: E402

BASE = "https://example.test/api/v1"
KEY = "test-key"
CATALOG = "/api/v1/data-explorer/catalog"
PAIRS = [("fmp", "stock_prices_daily"), ("fmp", "profile")]
TWO = ["fmp.profile", "fmp.stock_eod"]
NAMES = [f"s.t{i}" for i in range(201)]
RESERVED = " demo.pr/ices+&%20?# "
JOIN_METADATA = {"verified_at": "2025-01-01", "cardinality_reads": "left to right"}
VERSION_READS = "pipeline release date (YYYY-MM-DD), newest first"


def change_event(release, kind, *, before, after, note, replacement=None):
    version = release.isoformat()
    return {
        "table": "demo.prices", "version": version, "kind": kind,
        "before": before, "after": after, "replacement": replacement,
        "note": note, "source": f"pipeline release {version}",
    }


FIXTURES = {
    "index": {"schemas": [{"name": "fmp", "tableCount": 148}, {"name": "nse", "tableCount": 7}], "count": 2},
    "tables": {
        "tables": [{"catalogId": 1, "schemaName": "fmp", "tableName": "crypto_prices_daily",
                    "displayName": "Crypto Prices (Daily)", "category": "market_data", "subcategory": "daily",
                    "description": "Crypto Prices (Daily)", "columnCount": 9, "minTier": "free"}],
        "totalCount": 8, "page": 1, "pageSize": 2, "totalPages": 4,
    },
    "table": {
        "catalogId": 2, "schemaName": "fmp", "tableName": "stock_prices_daily", "category": "market_data",
        "columns": [{"columnId": 10, "catalogId": 2, "columnName": "date", "dataType": "VARCHAR",
                     "ordinalPosition": 1}],
        "columnCount": 1,
    },
    "columns": {
        "tables": {"fmp.stock_prices_daily": {"columns": [{"columnId": 10, "columnName": "date",
                                                           "dataType": "VARCHAR", "ordinalPosition": 1}],
                                              "count": 1}},
        "notFound": ["fmp.profile"], "errors": [],
    },
    "search": {"query": "stock_prices", "count": 1, "limit": 2,
               "results": [{"catalog_id": 2, "schema_name": "fmp", "table_name": "stock_prices_daily",
                            "category": "market_data"}]},
    "groups": {"groups": [{"value": "market_data", "tableCount": 12, "hasChildren": True},
                          {"value": "", "tableCount": 3, "hasChildren": False}],
               "totalCount": 6, "page": 1, "pageSize": 2, "totalPages": 3},
    "llm": {"type_legend": {"s": "string", "d": "double"},
            "tables": {"fmp.profile": {"columns": {"symbol": "s", "price": "d"}, "pk": ["symbol"]},
                       "fmp.stock_eod": {"columns": {"symbol": "s", "date": "s", "close": "d"}}},
            "tableCount": 2, "columnCount": 5, "charCount": 180, "truncated": False,
            "droppedTables": ["fmp.no_such_table"], "errors": ["fmp.flaky_table"]},
    "joins": {
        **JOIN_METADATA, "count": 2,
        "joins": [
            {
                "id": "demo.prices~demo.profiles", "kind": "Daily prices to company profiles",
                "left": {"table": "demo.prices", "grain": "one row per symbol and day"},
                "right": {"table": "demo.profiles", "grain": "one row per symbol"},
                "key_pairs": [{
                    "left": {"column": "symbol", "type": "VARCHAR"},
                    "right": {"column": "symbol", "type": "VARCHAR"},
                }],
                "cardinality": "many-to-one",
                "caveats": ["Some symbols have no profile."],
                "warnings": ["An inner join drops prices for symbols missing from demo.profiles."],
                "extra": None,
            },
            {
                "id": "demo.profiles~demo.exchanges", "kind": "Company profiles to primary exchanges",
                "left": {"table": "demo.profiles", "grain": "one row per symbol"},
                "right": {"table": "demo.exchanges", "grain": "one row per exchange"},
                "key_pairs": [{
                    "left": {"column": "exchange_id", "type": "BIGINT"},
                    "right": {"column": "id", "type": "BIGINT"},
                }],
                "cardinality": "many-to-one",
                "caveats": ["Secondary listings are excluded."],
                "warnings": [],
            },
        ],
    },
    "no_joins": {**JOIN_METADATA, "count": 0, "joins": []},
    "changes": {
        "version_reads": VERSION_READS, "count": 4,
        "events": [
            change_event(date(2026, 10, 14), "added", before=None,
                         after={"column": "volume", "type": "BIGINT"}, note="Daily volume in shares."),
            change_event(date(2026, 10, 13), "removed", before={"column": "flag", "type": "BOOLEAN"},
                         after=None, note="Retired the unused flag."),
            change_event(date(2026, 10, 12), "renamed", before={"column": "last", "type": "DOUBLE"},
                         after={"column": "close", "type": "DOUBLE"}, replacement="close",
                         note="Use close for the daily closing price."),
            change_event(date(2026, 10, 11), "retyped", before={"column": "last", "type": "FLOAT"},
                         after={"column": "last", "type": "DOUBLE"}, note="Increased price precision."),
        ],
        "warnings": ["Change history for demo.prices starts on 2026-10-11."], "extra": {"revision": 2},
    },
    "no_changes": {"version_reads": VERSION_READS, "count": 0, "events": []},
}

# (name, fixture, call, method, path, query[, base URL]). The tables and groups fixtures say more pages follow:
# still one GET.
CASES = [
    ("list_schemas", "index", lambda cr: cr.list_schemas(), "GET", CATALOG, {}),
    ("list_tables", "tables", lambda cr: cr.list_tables("fmp"), "GET", f"{CATALOG}/fmp", {}),
    ("list_tables(options)", "tables",
     lambda cr: cr.list_tables("fmp", page=1, page_size=2, category="market_data", subcategory="daily"),
     "GET", f"{CATALOG}/fmp", {"page": "1", "pageSize": "2", "category": "market_data", "subcategory": "daily"}),
    ("list_tables(subcategory='')", "tables", lambda cr: cr.list_tables("fmp", subcategory=""),
     "GET", f"{CATALOG}/fmp", {"subcategory": ""}),
    ("list_tables(subcategory=None)", "tables", lambda cr: cr.list_tables("fmp", subcategory=None),
     "GET", f"{CATALOG}/fmp", {}),
    ("get_table", "table", lambda cr: cr.get_table("fmp", "stock_prices_daily"),
     "GET", f"{CATALOG}/fmp/stock_prices_daily", {}),
    ("get_table('a/b c')", "table", lambda cr: cr.get_table("fmp", "a/b c"), "GET", f"{CATALOG}/fmp/a%2Fb%20c", {}),
    ("list_tables('x/y')", "tables", lambda cr: cr.list_tables("x/y"), "GET", f"{CATALOG}/x%2Fy", {}),
    ("batch_columns", "columns", lambda cr: cr.batch_columns(PAIRS), "POST", f"{CATALOG}/columns", {}),
    ("batch_columns(iterator)", "columns", lambda cr: cr.batch_columns(iter(PAIRS)),
     "POST", f"{CATALOG}/columns", {}),
    ("search_tables", "search", lambda cr: cr.search_tables("stock_prices", schema="fmp", limit=2),
     "GET", f"{CATALOG}/search", {"q": "stock_prices", "schema": "fmp", "limit": "2"}),
    ("search_tables(q only)", "search", lambda cr: cr.search_tables("stock prices"),
     "GET", f"{CATALOG}/search", {"q": "stock prices"}),
    ("trailing slash", "index", lambda cr: cr.list_schemas(), "GET", CATALOG, {}, BASE + "/"),
    ("list_groups", "groups", lambda cr: cr.list_groups("fmp"), "GET", f"{CATALOG}/fmp/groups", {}),
    ("list_groups(options)", "groups", lambda cr: cr.list_groups("fmp", category="market_data", page=2, page_size=50),
     "GET", f"{CATALOG}/fmp/groups", {"category": "market_data", "page": "2", "pageSize": "50"}),
    ("list_groups(category='')", "groups", lambda cr: cr.list_groups("fmp", category=""),
     "GET", f"{CATALOG}/fmp/groups", {"category": ""}),
    ("list_groups(page=0, page_size=501)", "groups", lambda cr: cr.list_groups("fmp", page=0, page_size=501),
     "GET", f"{CATALOG}/fmp/groups", {"page": "0", "pageSize": "501"}),
    ("list_groups('a/b c?')", "groups", lambda cr: cr.list_groups("a/b c?"), "GET", f"{CATALOG}/a%2Fb%20c%3F/groups", {}),
    ("get_llm_context", "llm", lambda cr: cr.get_llm_context(TWO), "GET", f"{CATALOG}/llm-context",
     {"tables": "fmp.profile,fmp.stock_eod"}),
    ("get_llm_context(str)", "llm", lambda cr: cr.get_llm_context("fmp.profile,fmp.stock_eod"),
     "GET", f"{CATALOG}/llm-context", {"tables": "fmp.profile,fmp.stock_eod"}),
    ("get_llm_context(tuple)", "llm", lambda cr: cr.get_llm_context(tuple(TWO)),
     "GET", f"{CATALOG}/llm-context", {"tables": "fmp.profile,fmp.stock_eod"}),
    ("get_llm_context(as given)", "llm", lambda cr: cr.get_llm_context([" b.t", "a.t", "a.t"]),
     "GET", f"{CATALOG}/llm-context", {"tables": " b.t,a.t,a.t"}),
    ("get_llm_context([])", "llm", lambda cr: cr.get_llm_context([]), "GET", f"{CATALOG}/llm-context", {"tables": ""}),
    ("get_llm_context(200)", "llm", lambda cr: cr.get_llm_context(NAMES[:200]),
     "GET", f"{CATALOG}/llm-context", {"tables": ",".join(NAMES[:200])}),
    ("get_llm_context(201)", "llm", lambda cr: cr.get_llm_context(NAMES),
     "GET", f"{CATALOG}/llm-context", {"tables": ",".join(NAMES)}),
    ("list_joins", "joins", lambda cr: cr.list_joins(), "GET", f"{CATALOG}/joins", {}),
    ("list_joins(None)", "joins", lambda cr: cr.list_joins(table=None), "GET", f"{CATALOG}/joins", {}),
    ("list_joins(table)", "joins", lambda cr: cr.list_joins("demo.profiles"),
     "GET", f"{CATALOG}/joins", {"table": "demo.profiles"}),
    ("list_joins(empty)", "no_joins", lambda cr: cr.list_joins(table=""), "GET", f"{CATALOG}/joins", {"table": ""}),
    ("list_joins(spaces)", "no_joins", lambda cr: cr.list_joins("  "), "GET", f"{CATALOG}/joins", {"table": "  "}),
    ("list_joins(reserved)", "no_joins", lambda cr: cr.list_joins(RESERVED),
     "GET", f"{CATALOG}/joins", {"table": RESERVED}),
    ("list_changes", "changes", lambda cr: cr.list_changes(), "GET", f"{CATALOG}/changes", {}),
    ("list_changes(None)", "changes", lambda cr: cr.list_changes(table=None, since=None),
     "GET", f"{CATALOG}/changes", {}),
    ("list_changes(table)", "changes", lambda cr: cr.list_changes(table="demo.prices"),
     "GET", f"{CATALOG}/changes", {"table": "demo.prices"}),
    ("list_changes(since)", "no_changes", lambda cr: cr.list_changes(since="2026-10-15"),
     "GET", f"{CATALOG}/changes", {"since": "2026-10-15"}),
    ("list_changes(both)", "changes", lambda cr: cr.list_changes("demo.prices", "2026-10-11"),
     "GET", f"{CATALOG}/changes", {"table": "demo.prices", "since": "2026-10-11"}),
    ("list_changes(empty)", "no_changes", lambda cr: cr.list_changes(table="", since=""),
     "GET", f"{CATALOG}/changes", {"table": "", "since": ""}),
    ("list_changes(empty since)", "no_changes", lambda cr: cr.list_changes(since=""),
     "GET", f"{CATALOG}/changes", {"since": ""}),
    ("list_changes(reserved)", "no_changes", lambda cr: cr.list_changes(table=RESERVED, since=" 2025-01-01 "),
     "GET", f"{CATALOG}/changes", {"table": RESERVED, "since": " 2025-01-01 "}),
]
CALLS = {case[0]: case[2] for case in CASES}

FAILS = []
CHECKS = 0


def check(ok, msg):
    global CHECKS
    CHECKS += 1
    if not ok:
        FAILS.append(msg)


def refuse_network(*args, **kwargs):
    raise OSError("test_cr_client_catalog: the network is blocked")


socket.socket.connect = socket.socket.connect_ex = refuse_network
socket.create_connection = refuse_network
socket.getaddrinfo = refuse_network


class FakeAdapter(BaseAdapter):
    """Records each prepared request and answers with one status and body."""

    def __init__(self, body=None, status=200, text=None):
        super().__init__()
        self.sent = []
        self.status = status
        self.content = (json.dumps(body) if text is None else text).encode()

    def send(self, request, **kwargs):
        request.timeout_given = kwargs.get("timeout")
        self.sent.append(request)
        resp = requests.Response()
        resp.status_code = self.status
        resp._content = self.content
        resp.headers["Content-Type"] = "application/json"
        resp.url = request.url
        resp.request = request
        return resp

    def close(self):
        pass


def run(name, fn, adapter, expect=None, base=BASE):
    """fn on a client over adapter: its result, or the error when it is an `expect`; anything else is a failure."""
    want = f", expected {expect.__name__}" if expect else ""
    try:
        out = fn(client(adapter, base))
    except Exception as e:  # noqa: BLE001
        if expect and isinstance(e, expect):
            return e
        FAILS.append(f"{name}: raised {type(e).__name__}: {e!s:.200}{want}")
        return None
    if expect:
        FAILS.append(f"{name}: raised nothing{want}")
        return None
    return out


def client(adapter, base):
    cr = CetaResearch(api_key=KEY, base_url=base)
    cr.session.trust_env = False
    cr.session.mount("https://", adapter)
    cr.session.mount("http://", adapter)
    return cr


def only_request(name, adapter):
    check(len(adapter.sent) == 1, f"{name}: sent {len(adapter.sent)} requests, expected 1")
    return adapter.sent[0] if adapter.sent else None


def check_body(name, req, pairs):
    check("application/json" in req.headers.get("Content-Type", ""),
          f"{name}: Content-Type {req.headers.get('Content-Type')!r}")
    body = json.loads(req.body) if req.body else None
    check(body == {"tables": [{"schema": s, "table": t} for s, t in pairs]}, f"{name}: body {body!r:.200}")


def test_requests():
    for name, key, fn, method, path, query, *base in CASES:
        a = FakeAdapter(FIXTURES[key])
        out = run(name, fn, a, base=base[0] if base else BASE)
        check(out == FIXTURES[key], f"{name}: returned {out!r:.200}")
        req = only_request(name, a)
        if req is None:
            continue
        url = urlsplit(req.url)
        sent = (url.scheme, url.netloc, req.method, url.path, sorted(parse_qsl(url.query, keep_blank_values=True)))
        want = (*urlsplit(BASE)[:2], method, path, sorted(query.items()))
        check(sent == want, f"{name}: sent {sent}")
        check(req.headers.get("X-API-Key") == KEY, f"{name}: X-API-Key is not the client's key")
        check(req.timeout_given == CATALOG_TIMEOUT, f"{name}: timeout {req.timeout_given!r}")
        if method == "POST":
            check_body(name, req, PAIRS)
        else:
            check(req.body is None, f"{name}: unexpected GET body {req.body!r:.200}")


def expect_error(name, fn, status, text, held=None):
    """fn on a `status` answer raises CetaResearchError holding the status and `held` (default: the body)."""
    a = FakeAdapter(status=status, text=text)
    e = run(f"{name} on {status}", fn, a, expect=CetaResearchError)
    if e is not None:
        check(str(status) in str(e) and (held or text) in str(e), f"{name} on {status}: message {e!s:.200}")
    return a, e


def test_errors():
    for name in ("list_schemas", "list_tables", "get_table", "batch_columns", "search_tables"):
        expect_error(name, CALLS[name], 500, "engine unavailable")
    expect_error("get_table", CALLS["get_table"], 404, '{"error": "table not found"}')
    expect_error("batch_columns", CALLS["batch_columns"], 403, '{"error": "API key lacks the write scope"}')
    expect_error("search_tables", CALLS["search_tables"], 400, '{"error": "q is required"}')
    expect_error("list_groups(page=0, page_size=501)", CALLS["list_groups(page=0, page_size=501)"], 400,
                 '{"error": "page must be >= 1"}')
    long_body = "y" * 500
    for name, label, status, text, held in (
            ("list_groups", "List catalog groups", 404, '{"error": "Catalog resource not found"}', None),
            ("list_groups", "List catalog groups", 500, "engine unavailable", None),
            ("get_llm_context(201)", "Get LLM context", 400, long_body + "TAIL", long_body),
            ("get_llm_context", "Get LLM context", 500, "engine unavailable", None)):
        _, e = expect_error(name, CALLS[name], status, text, held=held)
        want = f"{label} failed ({status}): {held or text}"
        check(e is None or str(e) == want, f"{name} on {status}: message {e!s:.200}")

    long_body = "x" * 500
    _, e = expect_error("list_schemas", CALLS["list_schemas"], 502, long_body + "TAIL", held=long_body)
    check(e is None or "TAIL" not in str(e), "list_schemas on 502: body not cut at 500 characters")

    pairs = [("fmp", f"t{i}") for i in range(51)]
    a, _ = expect_error("batch_columns(51)", lambda cr: cr.batch_columns(iter(pairs)), 400,
                        '{"error": "at most 50 tables"}')
    req = only_request("batch_columns(51)", a)
    if req is not None:
        check_body("batch_columns(51)", req, pairs)


def test_collection_errors():
    held = "x" * 500
    for route, fn, query in (
            ("joins", lambda cr: cr.list_joins(table="prices"), "table=prices"),
            ("changes", lambda cr: cr.list_changes(since="2025-02-30"), "since=2025-02-30")):
        name = f"list_{route}"
        for status in (400, 403, 429, 500, 503):
            a, e = expect_error(name, fn, status, held + "TAIL", held=held)
            want = f"List catalog {route} failed ({status}): {held}"
            check(e is None or str(e) == want, f"{name} on {status}: message {e!s:.200}")
            req = only_request(name, a)
            if req is not None:
                check(req.path_url == f"{CATALOG}/{route}?{query}", f"{name} on {status}: sent {req.path_url}")

        a = FakeAdapter(text="{")
        run(name, CALLS[name], a, expect=requests.exceptions.JSONDecodeError)
        only_request(name, a)


def test_independent_filters():
    """Start a second read before requests has encoded the first one's filters."""
    a = FakeAdapter(FIXTURES["changes"])
    cr = client(a, BASE)
    get = cr.session.get

    def nested_get(*args, **kwargs):
        cr.session.get = get
        cr.list_changes(since="2025-01-01")
        return get(*args, **kwargs)

    cr.session.get = nested_get
    cr.list_changes(table="demo.prices")
    cr.list_changes()
    path = f"{CATALOG}/changes"
    sent = [req.path_url for req in a.sent]
    check(sent == [f"{path}?since=2025-01-01", f"{path}?table=demo.prices", path],
          f"list_changes: overlapping reads sent {sent}")


def test_dot_segments_refused():
    for bad in ("", ".", ".."):
        for name, fn in ((f"list_tables({bad!r})", lambda cr: cr.list_tables(bad)),
                         (f"get_table('fmp', {bad!r})", lambda cr: cr.get_table("fmp", bad)),
                         (f"get_table({bad!r}, 'profile')", lambda cr: cr.get_table(bad, "profile")),
                         (f"list_groups({bad!r})", lambda cr: cr.list_groups(bad))):
            a = FakeAdapter(FIXTURES["table"])
            run(name, fn, a, expect=ValueError)
            check(not a.sent, f"{name}: sent {len(a.sent)} requests, expected none")


def main():
    for test in (test_requests, test_errors, test_collection_errors, test_independent_filters,
                 test_dot_segments_refused):
        try:
            test()
        except Exception as e:  # noqa: BLE001
            FAILS.append(f"{test.__name__}: crashed with {type(e).__name__}: {e}")
    if FAILS:
        print(f"test_cr_client_catalog: FAIL ({len(FAILS)} failures)")
        for f in FAILS:
            print("  ", f)
        sys.exit(1)
    print(f"test_cr_client_catalog: OK ({CHECKS} checks)")


if __name__ == "__main__":
    main()
