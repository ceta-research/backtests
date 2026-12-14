#!/usr/bin/env python3
"""Offline check of cr_client's data catalog methods (no network).

list_schemas, list_tables, get_table, batch_columns and search_tables each send one request to their
catalog route and return its JSON unchanged. A fake transport adapter on the client's requests session
records each prepared request and answers from FIXTURES, hand-made in the routes' shapes; sockets are
blocked, so a request sent any other way fails its check. Covered: each method's HTTP method, path,
query string, body and X-API-Key header; one request per call, so a page of tables is one GET and 51
pairs from a one-shot iterator are one POST, in order; subcategory's three states (left out, empty, a
value); a "/" or a space in a schema or table name stays inside its own path segment in the prepared
URL; a non-200 answer raises CetaResearchError holding the status and the body's first 500 characters;
a base URL with a trailing slash; and a name that is
empty, "." or ".." raises ValueError before any request, since requests removes dot segments and the
request would reach another route.

The client is built with a dummy key and base URL, so the CR_* and TS_* variables change nothing.

Usage:
    python scripts/test_cr_client_catalog.py [repo root]
"""

import json
import socket
import sys
from pathlib import Path
from urllib.parse import parse_qsl, urlsplit

import requests
from requests.adapters import BaseAdapter

ROOT = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from cr_client import CetaResearch, CetaResearchError  # noqa: E402

BASE = "https://example.test/api/v1"
KEY = "test-key"
CATALOG = "/api/v1/data-explorer/catalog"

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
}

FAILS = []
CHECKS = 0


def check(ok, msg):
    global CHECKS
    CHECKS += 1
    if not ok:
        FAILS.append(msg)


def refuse_network(*args, **kwargs):
    raise OSError("test_cr_client_catalog: the network is blocked")


socket.socket.connect = refuse_network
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


def client(adapter, base=BASE):
    cr = CetaResearch(api_key=KEY, base_url=base)
    cr.session.mount("https://", adapter)
    cr.session.mount("http://", adapter)
    return cr


def parts(req):
    url = urlsplit(req.url)
    return req.method, url.path, sorted(parse_qsl(url.query, keep_blank_values=True))


def call(name, fn, adapter):
    """Run fn on a client over adapter; a raised error is a failure with the call's name."""
    try:
        return fn(client(adapter))
    except Exception as e:  # noqa: BLE001
        FAILS.append(f"{name}: raised {type(e).__name__}: {e}")
        return None


def one_request(name, adapter):
    check(len(adapter.sent) == 1, f"{name}: sent {len(adapter.sent)} requests, expected 1")
    return parts(adapter.sent[0]) if adapter.sent else (None, None, None)


def test_list_schemas():
    a = FakeAdapter(FIXTURES["index"])
    out = call("list_schemas", lambda cr: cr.list_schemas(), a)
    check(out == FIXTURES["index"], f"list_schemas: returned {out!r}")
    method, path, query = one_request("list_schemas", a)
    check((method, path, query) == ("GET", CATALOG, []), f"list_schemas: sent {method} {path} {query}")
    if a.sent:
        check(a.sent[0].headers.get("X-API-Key") == KEY, "list_schemas: X-API-Key is not the client's key")


def test_list_tables():
    a = FakeAdapter(FIXTURES["tables"])
    out = call("list_tables", lambda cr: cr.list_tables("fmp"), a)
    check(out == FIXTURES["tables"], f"list_tables: returned {out!r}")
    sent = one_request("list_tables", a)
    check(sent == ("GET", f"{CATALOG}/fmp", []), f"list_tables: sent {sent}")

    a = FakeAdapter(FIXTURES["tables"])
    out = call("list_tables(options)", lambda cr: cr.list_tables(
        "fmp", page=1, page_size=2, category="market_data", subcategory="daily"), a)
    check(out == FIXTURES["tables"], f"list_tables(options): returned {out!r}")
    want = sorted([("page", "1"), ("pageSize", "2"), ("category", "market_data"), ("subcategory", "daily")])
    sent = one_request("list_tables(options)", a)
    check(sent == ("GET", f"{CATALOG}/fmp", want), f"list_tables(options): sent {sent}")


def test_list_tables_subcategory_tristate():
    a = FakeAdapter(FIXTURES["tables"])
    call("list_tables(subcategory='')", lambda cr: cr.list_tables("fmp", subcategory=""), a)
    sent = one_request("list_tables(subcategory='')", a)
    check(sent[2] == [("subcategory", "")], f"list_tables(subcategory=''): query {sent[2]}")
    if a.sent:
        check(urlsplit(a.sent[0].url).query == "subcategory=",
              f"list_tables(subcategory=''): query string {urlsplit(a.sent[0].url).query!r}")

    a = FakeAdapter(FIXTURES["tables"])
    call("list_tables(subcategory=None)", lambda cr: cr.list_tables("fmp", subcategory=None), a)
    sent = one_request("list_tables(subcategory=None)", a)
    check(sent[2] == [], f"list_tables(subcategory=None): query {sent[2]}")


def test_get_table():
    a = FakeAdapter(FIXTURES["table"])
    out = call("get_table", lambda cr: cr.get_table("fmp", "stock_prices_daily"), a)
    check(out == FIXTURES["table"], f"get_table: returned {out!r}")
    sent = one_request("get_table", a)
    check(sent == ("GET", f"{CATALOG}/fmp/stock_prices_daily", []), f"get_table: sent {sent}")


def test_path_segments_quoted():
    a = FakeAdapter(FIXTURES["table"])
    call("get_table('a/b c')", lambda cr: cr.get_table("fmp", "a/b c"), a)
    sent = one_request("get_table('a/b c')", a)
    check(sent[1] == f"{CATALOG}/fmp/a%2Fb%20c", f"get_table('a/b c'): path {sent[1]}")

    a = FakeAdapter(FIXTURES["tables"])
    call("list_tables('x/y')", lambda cr: cr.list_tables("x/y"), a)
    sent = one_request("list_tables('x/y')", a)
    check(sent[1] == f"{CATALOG}/x%2Fy", f"list_tables('x/y'): path {sent[1]}")


def test_batch_columns():
    pairs = [("fmp", "stock_prices_daily"), ("fmp", "profile")]
    want = {"tables": [{"schema": "fmp", "table": "stock_prices_daily"}, {"schema": "fmp", "table": "profile"}]}
    for label, arg in (("list", pairs), ("iterator", iter(pairs))):
        name = f"batch_columns({label})"
        a = FakeAdapter(FIXTURES["columns"])
        out = call(name, lambda cr: cr.batch_columns(arg), a)
        check(out == FIXTURES["columns"], f"{name}: returned {out!r}")
        sent = one_request(name, a)
        check(sent == ("POST", f"{CATALOG}/columns", []), f"{name}: sent {sent}")
        if a.sent:
            req = a.sent[0]
            check(req.headers.get("X-API-Key") == KEY, f"{name}: X-API-Key is not the client's key")
            check("application/json" in req.headers.get("Content-Type", ""),
                  f"{name}: Content-Type {req.headers.get('Content-Type')!r}")
            try:
                body = json.loads(req.body)
            except (TypeError, ValueError):
                body = req.body
            check(body == want, f"{name}: body {body!r}")


def test_batch_columns_one_request():
    """51 pairs from a one-shot iterator go out in one POST, in order; the server's 400 is raised."""
    pairs = [("fmp", f"t{i}") for i in range(51)]
    a = FakeAdapter(status=400, text='{"error": "at most 50 tables"}')
    try:
        client(a).batch_columns(iter(pairs))
    except CetaResearchError as e:
        check("400" in str(e), f"batch_columns(51): message {e!s:.200}")
    except Exception as e:  # noqa: BLE001
        FAILS.append(f"batch_columns(51): raised {type(e).__name__}, expected CetaResearchError")
    else:
        FAILS.append("batch_columns(51): raised nothing on a 400")
    one_request("batch_columns(51)", a)
    if a.sent:
        body = json.loads(a.sent[0].body)
        check(body == {"tables": [{"schema": s, "table": t} for s, t in pairs]},
              f"batch_columns(51): body held {len(body.get('tables', []))} pairs")


def test_search_tables():
    a = FakeAdapter(FIXTURES["search"])
    out = call("search_tables", lambda cr: cr.search_tables("stock_prices", schema="fmp", limit=2), a)
    check(out == FIXTURES["search"], f"search_tables: returned {out!r}")
    want = sorted([("q", "stock_prices"), ("schema", "fmp"), ("limit", "2")])
    sent = one_request("search_tables", a)
    check(sent == ("GET", f"{CATALOG}/search", want), f"search_tables: sent {sent}")

    a = FakeAdapter(FIXTURES["search"])
    call("search_tables(q only)", lambda cr: cr.search_tables("stock prices"), a)
    sent = one_request("search_tables(q only)", a)
    check(sent[2] == [("q", "stock prices")], f"search_tables(q only): query {sent[2]}")


CALLS = {
    "list_schemas": lambda cr: cr.list_schemas(),
    "list_tables": lambda cr: cr.list_tables("fmp"),
    "get_table": lambda cr: cr.get_table("fmp", "stock_prices_daily"),
    "batch_columns": lambda cr: cr.batch_columns([("fmp", "profile")]),
    "search_tables": lambda cr: cr.search_tables("stock_prices"),
}


def expect_error(name, fn, status, text):
    a = FakeAdapter(status=status, text=text)
    try:
        fn(client(a))
    except CetaResearchError as e:
        check(str(status) in str(e) and text in str(e), f"{name} on {status}: message {e!s:.200}")
    except Exception as e:  # noqa: BLE001
        FAILS.append(f"{name} on {status}: raised {type(e).__name__}, expected CetaResearchError")
    else:
        FAILS.append(f"{name} on {status}: raised nothing")


def test_errors():
    for name, fn in CALLS.items():
        expect_error(name, fn, 500, "engine unavailable")
    expect_error("get_table", CALLS["get_table"], 404, '{"error": "table not found"}')
    expect_error("batch_columns", CALLS["batch_columns"], 403, '{"error": "API key lacks the write scope"}')
    expect_error("search_tables", CALLS["search_tables"], 400, '{"error": "q is required"}')

    long_body = "x" * 500
    a = FakeAdapter(status=502, text=long_body + "TAIL")
    try:
        client(a).list_schemas()
    except CetaResearchError as e:
        check(long_body in str(e) and "TAIL" not in str(e), "list_schemas on 502: body not cut at 500 characters")
    except Exception as e:  # noqa: BLE001
        FAILS.append(f"list_schemas on 502: raised {type(e).__name__}, expected CetaResearchError")
    else:
        FAILS.append("list_schemas on 502: raised nothing")


def test_base_url_trailing_slash():
    a = FakeAdapter(FIXTURES["index"])
    try:
        client(a, base=BASE + "/").list_schemas()
    except Exception as e:  # noqa: BLE001
        FAILS.append(f"trailing slash: raised {type(e).__name__}: {e}")
    sent = one_request("trailing slash", a)
    check(sent[1] == CATALOG, f"trailing slash: path {sent[1]}")


def test_dot_segments_refused():
    cases = []
    for bad in ("", ".", ".."):
        cases += [(f"list_tables({bad!r})", lambda cr, b=bad: cr.list_tables(b)),
                  (f"get_table('fmp', {bad!r})", lambda cr, b=bad: cr.get_table("fmp", b)),
                  (f"get_table({bad!r}, 'profile')", lambda cr, b=bad: cr.get_table(b, "profile"))]
    for name, fn in cases:
        a = FakeAdapter(FIXTURES["table"])
        try:
            fn(client(a))
        except ValueError:
            pass
        except Exception as e:  # noqa: BLE001
            FAILS.append(f"{name}: raised {type(e).__name__}, expected ValueError")
        else:
            FAILS.append(f"{name}: raised nothing, expected ValueError")
        check(not a.sent, f"{name}: sent {len(a.sent)} requests, expected none")


TESTS = [test_list_schemas, test_list_tables, test_list_tables_subcategory_tristate, test_get_table,
         test_path_segments_quoted, test_batch_columns, test_batch_columns_one_request, test_search_tables,
         test_errors,
         test_base_url_trailing_slash, test_dot_segments_refused]


def main():
    for test in TESTS:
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
