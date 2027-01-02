"""Ceta Research data provider and platform API client.

Primary client for the Ceta Research platform. Used by default in backtest
scripts. Provides access to:
  - SQL execution API (data queries, backtests)
  - Data catalog API (schemas, tables, columns, groups, joins, changes and compact schemas for LLM prompts)
  - Code Execution API (run code on cloud compute)
  - Projects API (manage multi-file projects, run on cloud)

Usage:

    from cr_client import CetaResearch

    cr = CetaResearch(api_key="your_api_key")

    # SQL queries (JSON or Parquet)
    results = cr.query("SELECT symbol, piotroskiScore FROM scores WHERE piotroskiScore >= 7")

    # Parquet format for bulk data
    parquet_bytes = cr.query("SELECT * FROM stock_eod WHERE symbol = 'AAPL'", format="parquet")

    # Data catalog
    schemas = cr.list_schemas()
    matches = cr.search_tables("stock_prices", schema="fmp")
    table = cr.get_table("fmp", "profile")
    groups = cr.list_groups("fmp")
    context = cr.get_llm_context(["fmp.profile", "fmp.stock_eod"])
    joins = cr.list_joins()
    changes = cr.list_changes(since="2025-01-01")

    # Code Execution API
    result = cr.execute_code("import pandas as pd; print(pd.__version__)", dependencies=["pandas"])
    print(result["stdout"])

    # Projects API
    project = cr.create_project("my-analysis", language="python")
    cr.upsert_file(project["id"], "main.py", "print('hello')")
    run = cr.run_project(project["id"])
    print(run["stdout"])
"""

import math
import os
import re
import sys
import tempfile
import time
import json
import base64
import warnings
from email.utils import parsedate_to_datetime
from pathlib import Path
from urllib.parse import quote, urlparse

import requests

DEFAULT_BASE_URL = "https://api.cetaresearch.com/api/v1"
DEFAULT_POLL_INTERVAL = 5.0  # seconds between regular checks
# A query, and then its file, is checked this many seconds after its first check, then every 5 s.
# A key's calls to one route share a limit a minute and one an hour. X-RateLimit-Limit / 60 is what both
# allow in any minute: quick checks stop once the key has used QUICK_SHARE of it, and the rest is for
# checks every 5 s. At 1/4, one client at 30 calls a minute can pass its limit.
QUICK_CHECKS = (0.5, 1, 2, 3, 4, 5, 7.5, 10)
QUICK_SHARE = 0.2
MAX_LINK_WAIT = 120  # the longest 429 on a file's link to wait out; a daily cap's lasts hours
LINK_WAIT_BUDGET = 600  # seconds to wait out 429s in all, each time a link is fetched
_TERMINAL_STATUSES = ("completed", "failed", "execution_timed_out", "wait_timed_out", "cancelled")
DEFAULT_TIMEOUT = 300  # seconds
REQUEST_TIMEOUT = 60  # seconds per HTTP API request
CATALOG_TIMEOUT = REQUEST_TIMEOUT  # alias kept for callers importing CATALOG_TIMEOUT
_DOWNLOAD_CHUNK_SIZE = 1024 * 1024


def _validate_timeout(timeout):
    """Validate that a request timeout is positive and finite."""
    if isinstance(timeout, tuple):
        if len(timeout) != 2:
            raise ValueError(f"request_timeout tuple must have 2 items, got {len(timeout)}")
        parts = timeout
    else:
        parts = (timeout,)
    for part in parts:
        if isinstance(part, bool) or not isinstance(part, (int, float)) or not math.isfinite(part) or part <= 0:
            raise ValueError(f"request_timeout must be positive and finite, got {timeout!r}")
    return timeout


def _warn_limit(limit):
    if limit is not None:
        warnings.warn(
            "limit does nothing and will be removed: the server never applied it. Use LIMIT in the SQL.",
            FutureWarning, stacklevel=3,
        )


def _validate_query_timeout(timeout):
    if (isinstance(timeout, bool) or not isinstance(timeout, (int, float))
            or not 0 < timeout <= 2147483647):
        raise ValueError("timeout must be a positive number of seconds up to 2147483647")


def _valid_query_task_id(task_id):
    return isinstance(task_id, str) and task_id.strip() not in ("", ".", "..")


def _query_task_segment(task_id):
    if not _valid_query_task_id(task_id):
        raise ValueError("Expected a query task ID")
    return quote(task_id, safe="")


def _query_body(timeout, memory_mb, threads, format=None):
    """Build query options and include only explicitly requested resources."""
    options = {"timeout": DEFAULT_TIMEOUT}
    if format is not None:
        options["format"] = format
    resources = {}
    if timeout is not None:
        _validate_query_timeout(timeout)
        options["timeout"] = resources["executionTimeoutSeconds"] = math.ceil(timeout)
    if memory_mb is not None:
        resources["memoryMb"] = memory_mb
    if threads is not None:
        resources["threads"] = threads
    body = {"options": options}
    if resources:
        body["resources"] = resources
    return body


# Each setting's sentence in the API's refusal, and its name and unit in our messages.
_RESOURCE_LIMITS = {
    "executionTimeoutSeconds": ("execution timeout {} seconds exceeds tier limit of {} seconds", "timeout", "s"),
    "memoryMb": ("memory limit {} MB exceeds tier limit of {} MB", "memory", " MB"),
    "threads": ("thread limit {} exceeds tier limit of {} threads", "thread count", ""),
}


def _resource_limit(resp, resources):
    """Return the setting a refusal names and the plan's lower limit for it, or None."""
    if resp.status_code != 400:
        return None
    try:
        data = resp.json()
    except ValueError:
        return None
    if not isinstance(data, dict) or data.get("error") != "BAD_REQUEST":
        return None
    message = data.get("message")
    if not isinstance(message, str):
        return None
    for key, (sentence, _, _) in _RESOURCE_LIMITS.items():
        sent = resources.get(key)
        if type(sent) is not int:
            continue
        pattern = sentence.format(sent, r"([0-9]{1,10})")
        match = re.fullmatch(rf"Resource limit validation failed: {pattern} for [a-z]+ tier", message)
        if match and 0 < (limit := int(match[1])) < sent:
            return key, limit
    return None


class _APISession(requests.Session):
    """Session with bounded per-request timeouts and redirect credential protection."""

    __attrs__ = requests.Session.__attrs__ + ["timeout"]
    _SENSITIVE_HEADERS = frozenset({"x-api-key", "x-csrf-token", "cookie"})

    def __init__(self, timeout=REQUEST_TIMEOUT):
        super().__init__()
        self.timeout = _validate_timeout(timeout)

    def get(self, url, params=None, **kwargs):
        kwargs.setdefault("allow_redirects", False)
        return super().get(url, params=params, **kwargs)

    def options(self, url, **kwargs):
        kwargs.setdefault("allow_redirects", False)
        return super().options(url, **kwargs)

    def request(self, method, url, *args, **kwargs):
        if len(args) < 8:
            kwargs.setdefault("allow_redirects", False)
        return super().request(method, url, *args, **kwargs)

    def send(self, request, **kwargs):
        kwargs.setdefault("allow_redirects", False)
        timeout = kwargs.get("timeout")
        kwargs["timeout"] = self.timeout if timeout is None else _validate_timeout(timeout)
        return super().send(request, **kwargs)

    def should_strip_auth(self, old_url, new_url):
        try:
            return super().should_strip_auth(old_url, new_url)
        except ValueError:
            return True

    def rebuild_auth(self, prepared_request, response):
        super().rebuild_auth(prepared_request, response)
        if self.should_strip_auth(response.request.url, prepared_request.url):
            for key in [k for k in prepared_request.headers if k.lower() in self._SENSITIVE_HEADERS]:
                del prepared_request.headers[key]

    def resolve_redirects(self, resp, req, *args, **kwargs):
        yield_requests = args[5] if len(args) >= 6 else kwargs.get("yield_requests", False)
        if not yield_requests:
            yield from super().resolve_redirects(resp, req, *args, **kwargs)
            return
        try:
            for next_req in super().resolve_redirects(resp, req, *args, **kwargs):
                urlparse(next_req.url).port
                yield next_req
        except ValueError:
            return


class CetaResearchError(Exception):
    """Base exception for Ceta Research API errors."""
    pass


class QueryTimeoutError(CetaResearchError):
    pass


class QueryFailedError(CetaResearchError):
    pass


class RowLimitError(CetaResearchError):
    """The plan's row cap cut the query result."""


class ExecutionError(CetaResearchError):
    """Error from Code Execution or Projects API."""
    pass


def _until_reset(resp):
    """Seconds until the rate limit's count starts again, by the server's own clock."""
    return int(resp.headers["X-RateLimit-Reset"]) - parsedate_to_datetime(resp.headers["Date"]).timestamp()


def _limit_wait(resp, longest_reset=math.inf):
    """Seconds a 429 asks for. One without a Retry-After, such as a key's own limit, waits for the reset."""
    try:
        if "Retry-After" in resp.headers:
            wait = float(resp.headers["Retry-After"])
        else:
            wait = min(longest_reset, _until_reset(resp))
    except (KeyError, TypeError, ValueError):
        return 60
    return 60 if math.isnan(wait) else max(1, wait)


def _check_parquet(size, start, end):
    """Check the Parquet envelope without loading the data pages."""
    if size < 12:
        raise CetaResearchError(f"Corrupted parquet file: too small ({size} bytes, minimum 12 bytes required)")
    for label, magic in (("start", start), ("end", end)):
        if magic != b"PAR1":
            raise CetaResearchError(
                f"Corrupted parquet file: invalid {label} magic bytes (got {magic!r}, expected b'PAR1')"
            )


def _download_length(resp):
    """Use storage byte offsets only for an unencoded response."""
    if resp.status_code == 200 and "Content-Range" in resp.headers:
        raise CetaResearchError("Unexpected Content-Range on a full Parquet download")
    if resp.headers.get("Content-Encoding", "identity").lower() != "identity":
        raise CetaResearchError("Expected an unencoded Parquet download")
    length = resp.headers.get("Content-Length")
    if length is None:
        return None
    if not re.fullmatch(r"[0-9]+", length):
        raise CetaResearchError("Invalid Content-Length for Parquet download")
    return int(length)


def _write_parquet(resp, tmp, size):
    for chunk in resp.iter_content(chunk_size=_DOWNLOAD_CHUNK_SIZE):
        tmp.write(chunk)

    written = tmp.tell()
    if size is not None and written != size:
        raise CetaResearchError(f"Expected {size} Parquet bytes, received {written}")
    tmp.seek(0)
    start = tmp.read(4)
    tmp.seek(max(0, written - 8))
    footer = tmp.read(8)
    _check_parquet(written, start, footer[-4:])
    # The four bytes before the final PAR1 give the length of the file metadata.
    if not 0 < int.from_bytes(footer[:4], "little") <= written - 12:
        raise CetaResearchError("Corrupted parquet file: invalid footer length")


class CetaResearch:
    """Client for the Ceta Research platform APIs.

    Args:
        api_key: Your API key (from cetaresearch.com).
                 Falls back to CR_API_KEY, then TS_API_KEY environment variable.
        base_url: API base URL. Defaults to production.
        request_timeout: Per-request HTTP timeout in seconds, or a
                         (connect, read) tuple. Defaults to REQUEST_TIMEOUT.

    Attributes:
        last_query_cut: True if the plan's row cap cut the last result.
            False if the query completed without a cut. None before the first
            query or if the latest query did not complete. This flag is per
            client. Read it after query(), query_saved(), get_query_result()
            or download_parquet(). Use one client per thread.
    """

    _most_left = {}  # by key, the most calls a minute's count had left on any route: scripts make many clients

    def __init__(self, api_key=None, base_url=None, request_timeout=None):
        self.api_key = (
            api_key
            or os.environ.get("CR_API_KEY")
            or os.environ.get("TS_API_KEY")
        )
        if not self.api_key:
            raise CetaResearchError(
                "No API key provided. Pass api_key= or set CR_API_KEY environment variable.\n"
                "Get your key at: https://cetaresearch.com"
            )
        self.base_url = (
            base_url
            or os.environ.get("CR_BASE_URL")
            or os.environ.get("TS_BASE_URL")
            or DEFAULT_BASE_URL
        ).rstrip("/")
        self.request_timeout = (
            REQUEST_TIMEOUT if request_timeout is None else _validate_timeout(request_timeout)
        )
        self.verbose = False
        self.last_query_cut = None
        self._plan_limits = {}
        self._lowered_by_task = {}
        self.session = _APISession(timeout=self.request_timeout)
        self.session.headers.update({
            "X-API-Key": self.api_key,
            "Content-Type": "application/json",
        })

    # ------------------------------------------------------------------ #
    # SQL / Data Explorer API
    # ------------------------------------------------------------------ #

    def query(self, sql, timeout=None, limit=None, format="json",
              verbose=False, memory_mb=None, threads=None, strict=False):
        """Execute SQL and return results.

        A timeout, memory or thread request over the plan's limit runs at that
        limit, with a line on stderr. The client remembers the limit for later
        queries, so make a new client after a plan upgrade.

        Args:
            sql: SQL query string.
            timeout: Positive seconds, rounded up for execution. None uses the
                     plan default and polls with DEFAULT_TIMEOUT. The plan limit
                     caps execution without shortening polling.
            limit: Ignored. Use LIMIT in the SQL to bound the number of rows.
            format: Output format (json, csv, parquet).
            verbose: Print progress messages.
            memory_mb: Memory in MB, capped at the plan limit. None uses the plan default.
            threads: Thread count, capped at the plan limit. None uses the plan default.
            strict: If the plan's row cap cuts the result, raise RowLimitError
                    instead of warning on stderr and returning the partial result.

        Returns:
            List of dicts (one per row) for JSON format.
            Raw text for CSV format.
            Raw bytes for parquet format. For large files, use submit_parquet()
            and download_parquet() to stream the result to disk.
        """
        self.last_query_cut = None
        _warn_limit(limit)
        task_id = self.submit_query(sql, timeout=timeout, format=format,
                                    memory_mb=memory_mb, threads=threads)
        if verbose:
            print(f"  Query submitted (task: {task_id[:8]}...)")

        return self.get_query_result(task_id, timeout=timeout, format=format, verbose=verbose, strict=strict)

    def submit_query(self, sql, *, timeout=None, format="json", memory_mb=None, threads=None):
        """Submit SQL with query()'s execution options and return the task ID without polling.

        Save this string to resume with get_query_result() on any client for the same account.
        """
        self.last_query_cut = None
        return self._submit(sql, timeout=timeout, format=format, memory_mb=memory_mb, threads=threads)

    def get_query_status(self, task_id):
        """Return the task dict from one GET, including status and any error or artifactId.

        This doesn't wait, download results or retry a rate-limited request.
        """
        resp = self._check(self._query_status_url(task_id))[0]
        if resp.status_code == 429:
            raise CetaResearchError(f"Rate limited (429). Retry after {resp.headers.get('Retry-After', '60')}s")
        return self._query_status_json(resp, task_id)

    def get_query_result(self, task_id, *, format="json", timeout=None, verbose=False, strict=False):
        """Wait for an existing task and return JSON rows, CSV text or Parquet bytes as in query().

        timeout controls polling only. A QueryTimeoutError doesn't cancel the task.
        Retry with the same ID after a polling timeout or interrupted download.
        strict=True raises RowLimitError before downloading a truncated result.
        """
        self.last_query_cut = None
        task = self._completed_query(task_id, timeout, verbose, strict)
        return self._download(task, format=format)

    def cancel_query(self, task_id):
        """Cancel a queued or assigned query. Return None on success, or raise CetaResearchError."""
        url = f"{self.base_url}/tasks/data-query/{_query_task_segment(task_id)}"
        resp = self._delete_with_csrf(url)
        if resp.status_code != 204:
            raise CetaResearchError(f"Cancel query failed ({resp.status_code}): {resp.text[:500]}")
        self._lowered_by_task.pop(task_id, None)

    def submit_parquet(self, sql, *, timeout=None, memory_mb=None, threads=None):
        """Submit SQL with query()'s resource options. Save the returned task ID for download_parquet()."""
        return self.submit_query(sql, timeout=timeout, format="parquet", memory_mb=memory_mb, threads=threads)

    def download_parquet(self, task_id, path, *, timeout=None, verbose=False, strict=False):
        """Wait for an existing task and save its Parquet result. Return the destination Path.

        timeout sets the polling budget independently of the execution timeout.
        strict=True rejects a result cut by the plan's row cap before downloading.
        If the transfer fails, the destination stays unchanged. Retry this GET-only
        operation with the same task ID to start a fresh download.
        """
        self.last_query_cut = None
        path = Path(path)
        task = self._completed_query(task_id, timeout, verbose, strict)
        url = self._artifact_url(task, "parquet")
        tmp = tempfile.NamedTemporaryFile(dir=path.parent, suffix=".part", delete=False)
        try:
            with tmp:
                self._stream_parquet(url, tmp)
            os.replace(tmp.name, path)
        except BaseException:
            Path(tmp.name).unlink(missing_ok=True)
            raise
        return path

    def _completed_query(self, task_id, timeout, verbose, strict):
        if timeout is not None:
            _validate_query_timeout(timeout)
        timeout = DEFAULT_TIMEOUT if timeout is None else timeout
        task = self._poll(task_id, timeout=timeout, verbose=verbose)

        if task["status"] == "completed":
            self._check_row_limit(task, strict)
            return task
        elif task["status"] in ("failed", "execution_timed_out", "wait_timed_out", "cancelled"):
            error_msg = task.get("error", task["status"])
            raise QueryFailedError(f"Query failed: {error_msg}")
        else:
            raise QueryTimeoutError(f"Query timed out after {timeout}s (status: {task['status']})")

    def _submit(self, sql, timeout=None, limit=None, format="json",
                memory_mb=None, threads=None):
        """Submit SQL with optional resource requests and return the task ID.

        The limit argument does nothing. Use LIMIT in the SQL to bound the number of rows.
        """
        _warn_limit(limit)
        body = _query_body(timeout, memory_mb, threads, format)
        body["query"] = sql
        return self._post_query("execute", body)

    def _post_query(self, path, body):
        """Return the task ID, lowering each setting the plan refuses to its limit, once."""
        url = f"{self.base_url}/data-explorer/{path}"
        resources = body.get("resources", {})
        asked = resources.copy()
        lowered = {}
        retried = set()
        while True:
            for key, limit in self._plan_limits.items():
                if type(asked.get(key)) is int and asked[key] > limit:
                    lowered[key] = (asked[key], limit)
                    resources[key] = limit
                    if key == "executionTimeoutSeconds":
                        body["options"]["timeout"] = limit
            resp = self.session.post(url, json=body)
            self._calls_to_spare(resp)  # a new process learns from it what a whole minute allows
            refusal = _resource_limit(resp, resources)
            if refusal is None or refusal[0] in retried:
                break
            key, limit = refusal
            retried.add(key)
            self._plan_limits[key] = limit
            _, label, unit = _RESOURCE_LIMITS[key]
            print(f"Query {label} of {resources[key]}{unit} exceeds the plan limit. "
                  f"Retrying at {limit}{unit}.", file=sys.stderr)

        if resp.status_code == 429:
            raise CetaResearchError(f"Rate limited. Retry after {resp.headers.get('Retry-After', '60')}s")
        if resp.status_code not in (200, 201, 202):
            raise CetaResearchError(f"Submit failed ({resp.status_code}): {resp.text[:500]}")
        try:
            data = resp.json()
        except ValueError:
            data = {}
        task_id = data.get("taskId") if isinstance(data, dict) else None
        task_id = task_id or resp.headers.get("X-Task-ID")
        if not _valid_query_task_id(task_id):
            raise CetaResearchError("No task ID in query submission response")
        if lowered:
            self._lowered_by_task[task_id] = lowered
        return task_id

    def _query_status_url(self, task_id):
        return f"{self.base_url}/data-explorer/tasks/{_query_task_segment(task_id)}"

    @staticmethod
    def _query_status_json(resp, task_id):
        if resp.status_code != 200:
            raise CetaResearchError(f"Poll failed ({resp.status_code}): {resp.text[:500]}")
        try:
            task = resp.json()
        except ValueError as exc:
            raise CetaResearchError("Invalid query status response") from exc
        status = task.get("status") if isinstance(task, dict) else None
        if not isinstance(status, str) or not status.strip():
            raise CetaResearchError("Missing query status in task response")
        if task.get("taskId", task_id) != task_id:
            raise CetaResearchError("Query status returned a different task ID")
        return task

    def _calls_to_spare(self, resp):
        """Whether the key can afford quick checks. An answer that doesn't say counts as no.

        The API gives the limit as calls an hour, and what's left of the minute or the hour, whichever is less.
        It counts each route apart, against the same limits.
        """
        try:
            left, limit = (int(resp.headers[f"X-RateLimit-{name}"]) for name in ("Remaining", "Limit"))
            minutes_left = _until_reset(resp) / 60
        except (KeyError, TypeError, ValueError):
            return False
        quick = QUICK_SHARE * limit / 60
        reserve = limit / 60 - quick
        if minutes_left > 1:  # the hour's count
            return left >= reserve * minutes_left
        most = self._most_left[self.api_key] = max(left, self._most_left.get(self.api_key, 0))
        return left >= reserve and most - left <= quick

    def _check(self, url):
        """One check's answer, and whether the key can afford a quick check after it."""
        resp = self.session.get(url)
        return resp, self._calls_to_spare(resp)

    def _answers(self, url, unfinished):
        """Yield the answer the quick checks end on, then one new check's answer each time.

        The quick checks stay out of the caller's retry loop, where they would use up its attempts.
        """
        start = time.time()
        resp, spare = self._check(url)
        for offset in QUICK_CHECKS if spare else ():
            if not unfinished(resp):
                break
            if offset % DEFAULT_POLL_INTERVAL and not spare:
                continue
            delay = start + offset - time.time()
            if delay < 0:
                continue
            time.sleep(min(delay, offset))
            resp, spare = self._check(url)
        yield resp
        while True:
            yield self._check(url)[0]

    def _poll(self, task_id, timeout=300, verbose=False):
        """Poll task status until completion or timeout."""
        def unfinished(resp):
            return (resp.status_code != 429
                    and self._query_status_json(resp, task_id)["status"] not in _TERMINAL_STATUSES)

        url = self._query_status_url(task_id)
        lowered = self._lowered_by_task.pop(task_id, {})
        deadline = time.time() + timeout + 30  # extra buffer for poll overhead
        backoff = DEFAULT_POLL_INTERVAL
        answers = self._answers(url, unfinished)
        while time.time() < deadline:
            resp = next(answers)
            if resp.status_code == 429:
                wait = int(_limit_wait(resp, longest_reset=60))
                if verbose:
                    print(f"  Rate limited on poll, waiting {wait}s...")
                time.sleep(wait)
                backoff = min(backoff * 2, 30)  # increase poll interval after rate limit
                continue
            task = self._query_status_json(resp, task_id)
            status = task["status"]

            if status in _TERMINAL_STATUSES:
                error = task.get("error") or status
                out_of_memory = "memoryMb" in lowered and "[MEMORY_LIMIT_EXCEEDED]" in str(error)
                if lowered and (status == "execution_timed_out" or out_of_memory):
                    changes = []
                    for key, (asked, limit) in lowered.items():
                        _, label, unit = _RESOURCE_LIMITS[key]
                        changes.append(f"{label} from {asked}{unit} to {limit}{unit}")
                    task["error"] = (f"{error}\nThe request was lowered to your plan's limits: {', '.join(changes)}. "
                                     "It may need a plan with higher limits.")
                return task

            if verbose:
                print(f"  Status: {status}...")
            time.sleep(backoff)

        return {"status": "poll_timeout"}

    def _check_row_limit(self, task, strict):
        cut = task.get("rowLimitApplied") is True
        self.last_query_cut = cut
        if not cut:
            return
        count = task.get("rowCount")
        if type(count) is int and count >= 0:
            rows = f"{count:,} {'row' if count == 1 else 'rows'}"
        else:
            rows = "an unknown number of rows"
        message = (
            f"Your plan's row cap cut this result to {rows}; the rest are missing. "
            "Add LIMIT or a filter to the SQL, or use a plan with a higher cap."
        )
        if strict:
            raise RowLimitError(message)
        print(message, file=sys.stderr)

    def _artifact_url(self, task, format):
        artifact_id = task.get("artifactId")
        if not artifact_id:
            raise CetaResearchError("No artifact ID in completed task")

        ext_map = {"json": "result.json", "csv": "result.csv", "parquet": "result.parquet"}
        filename = ext_map.get(format, "result.json")
        return f"{self.base_url}/data-explorer/artifacts/{artifact_id}/download/{filename}?response_type=url"

    def _download(self, task, format="json"):
        """Download a completed result into memory, converting to JSON or CSV on demand."""
        url = self._artifact_url(task, format)
        # Retry on corrupted parquet downloads (transient errors)
        max_corruption_retries = 3
        for attempt in range(max_corruption_retries):
            try:
                with self._fetch_with_retry(url) as resp:
                    return self._parse_response(resp, format)
            except CetaResearchError as e:
                if format == "parquet" and "Corrupted parquet" in str(e) and attempt < max_corruption_retries - 1:
                    wait_time = 2 * (attempt + 1)
                    if self.verbose:
                        print(f"  ⚠ Corrupted parquet download (attempt {attempt + 1}/{max_corruption_retries}), retrying in {wait_time}s...")
                    time.sleep(wait_time)
                    continue
                raise

    def _fetch_with_retry(self, url, headers=None, max_retries=20, initial_wait=2):
        """Get presigned URL from server, then download the file from R2.

        The server returns JSON with either:
          - {"available": true, "url": "https://..."} - follow the presigned URL
          - {"available": false, "retryAfter": 5}     - file being prepared, retry
        """
        def unfinished(resp):
            if resp.status_code != 200:
                return False
            body = resp.json()
            return body.get("available") is False and body.get("retryAfter", 0) <= DEFAULT_POLL_INTERVAL

        answers = self._answers(url, unfinished)
        wait_time = initial_wait
        limited_for = 0
        for attempt in range(max_retries):
            resp = next(answers)
            if resp.status_code == 429:
                wait = max(DEFAULT_POLL_INTERVAL, _limit_wait(resp))  # a try is worth 5 s to a slow file
                if (attempt + 1 < max_retries and wait <= MAX_LINK_WAIT
                        and limited_for + wait < LINK_WAIT_BUDGET):
                    limited_for += wait
                    print(f"Rate limited on the download link, waiting {wait:g}s...", file=sys.stderr)
                    time.sleep(wait)
                    continue

            if resp.status_code != 200:
                raise CetaResearchError(f"Download failed ({resp.status_code}): {resp.text[:500]}")

            body = resp.json()

            if body.get("available") and body.get("url"):
                # Keep the API session's credentials off the storage request.
                file_resp = requests.get(body["url"], timeout=300, stream=True, headers=headers)
                partial = headers and "Range" in headers and file_resp.status_code == 206
                if file_resp.status_code != 200 and not partial:
                    file_resp.close()
                    raise CetaResearchError(
                        f"Presigned URL fetch failed ({file_resp.status_code})"
                    )
                return file_resp

            if body.get("available") is False:
                # File is being prepared (JSON/CSV conversion from parquet)
                wait = body.get("retryAfter", wait_time)
                if self.verbose and attempt == 0:
                    print(f"  File preparing (format conversion), waiting...")
                time.sleep(wait)
                wait_time = min(wait_time * 1.5, 10)
                continue

            # Unexpected response shape
            raise CetaResearchError(f"Unexpected download response: {body}")

        raise CetaResearchError(f"File still preparing after {max_retries} retries (~{max_retries * initial_wait}s)")

    def _stream_parquet(self, url, tmp):
        """Resume once at the last written byte if storage can identify the same object."""
        headers = {"Accept-Encoding": "identity"}
        with self._fetch_with_retry(url, headers) as resp:
            size = _download_length(resp)
            try:
                return _write_parquet(resp, tmp, size)
            except (requests.ConnectionError, requests.Timeout, requests.exceptions.ChunkedEncodingError):
                offset = tmp.tell()
                etag = resp.headers.get("ETag", "")
                if size is None or not 0 < offset < size or not re.fullmatch(r'"[^"]*"', etag):
                    raise

        headers.update({"Range": f"bytes={offset}-", "If-Range": etag})
        with self._fetch_with_retry(url, headers) as resp:
            length = _download_length(resp)
            if resp.status_code == 206:
                expected = f"bytes {offset}-{size - 1}/{size}"
                if (resp.headers.get("Content-Range") != expected or resp.headers.get("ETag") != etag
                        or (length is not None and length != size - offset)):
                    raise CetaResearchError("Parquet download doesn't match the requested range")
            else:
                # Storage may ignore Range. Restart only for the same result.
                if resp.headers.get("ETag", etag) != etag or (length is not None and length != size):
                    raise CetaResearchError("Parquet result changed during download")
                tmp.seek(0)
                tmp.truncate()
            _write_parquet(resp, tmp, size)

    def _parse_response(self, resp, format):
        """Parse the final response based on requested format."""
        if format == "json":
            return resp.json()
        elif format == "csv":
            return resp.text
        elif format == "parquet":
            content = resp.content
            _check_parquet(len(content), content[:4], content[-4:])
            return content
        else:
            return resp.content

    def query_saved(self, query_id, parameters=None, timeout=None, limit=None,
                    memory_mb=None, threads=None, strict=False):
        """Execute a saved query by ID.

        A request over the plan's limit is lowered as in query().

        Args:
            query_id: The saved query ID (e.g., from a shared URL).
            parameters: Optional dict of parameter overrides.
            timeout: Requested seconds, rounded up for submission. Polling uses
                     the original value or DEFAULT_TIMEOUT if None.
            limit: Ignored. Use LIMIT in the SQL to bound the number of rows.
            memory_mb: Optional memory request in MB.
            threads: Optional thread count.
            strict: If the plan's row cap cuts the result, raise RowLimitError
                    instead of warning on stderr and returning the partial result.

        Returns:
            List of dicts.
        """
        self.last_query_cut = None
        _warn_limit(limit)
        body = _query_body(timeout, memory_mb, threads)
        if parameters:
            body["parameters"] = parameters
        task_id = self._post_query(f"queries/{query_id}/execute", body)
        task = self._poll(task_id, timeout=DEFAULT_TIMEOUT if timeout is None else timeout)
        if task["status"] == "completed":
            self._check_row_limit(task, strict)
            return self._download(task)
        raise QueryFailedError(f"Saved query failed: {task.get('error', task['status'])}")

    # ------------------------------------------------------------------ #
    # Data Catalog API
    # ------------------------------------------------------------------ #

    def list_schemas(self):
        """List schemas with GET /data-explorer/catalog.

        Returns:
            A dict with schemas (each with name and tableCount) and count.

        Raises:
            CetaResearchError: If the response status is other than 200.
        """
        return self._catalog_get("List schemas")

    def list_tables(self, schema, page=None, page_size=None, category=None, subcategory=None):
        """Get one page of tables with GET /data-explorer/catalog/{schema}.

        Args:
            schema: Schema name.
            page: Page number to retrieve.
            page_size: Tables per page, from 1 to 500 (server default 200).
            category: Optional category filter.
            subcategory: Use None for no filter, "" for tables with no
                subcategory, or a subcategory name to match.

        Returns:
            A dict with tables, totalCount, page, pageSize and totalPages.

        Raises:
            ValueError: If the schema name is empty, "." or "..".
            CetaResearchError: If the response status is other than 200.
        """
        params = {
            "page": page,
            "pageSize": page_size,
            "category": category,
            "subcategory": subcategory,
        }
        return self._catalog_get("List tables", schema, params=params)

    def get_table(self, schema, table):
        """Get table metadata with GET /data-explorer/catalog/{schema}/{table}.

        Args:
            schema: Schema name.
            table: Table name.

        Returns:
            A dict containing the table's metadata, including its columns.

        Raises:
            ValueError: If either name is empty, "." or "..".
            CetaResearchError: If the response status is other than 200.
        """
        return self._catalog_get("Get table", schema, table)

    def batch_columns(self, tables):
        """Fetch columns for multiple tables with POST /data-explorer/catalog/columns.

        Requires an API key with the write scope.

        Args:
            tables: Iterable of (schema, table) pairs. The route accepts at most
                50 pairs per request.

        Returns:
            A dict with tables keyed by "schema.table" (each with columns and
            count), notFound and errors. Retry the entries in errors.

        Raises:
            CetaResearchError: If the response status is other than 200.
        """
        body = {"tables": [{"schema": schema, "table": table} for schema, table in tables]}
        resp = self.session.post(self._catalog_url("columns"), json=body)
        return self._catalog_json(resp, "Batch columns")

    def search_tables(self, q, schema=None, limit=None):
        """Search for tables with GET /data-explorer/catalog/search.

        Args:
            q: Search query, up to 200 bytes.
            schema: Optional schema name to search within.
            limit: Maximum results, from 1 to 200 (server default 50).

        Returns:
            A dict with results (rows with snake_case keys), count, query and limit.

        Raises:
            CetaResearchError: If the response status is other than 200.
        """
        params = {"q": q, "schema": schema, "limit": limit}
        return self._catalog_get("Search tables", "search", params=params)

    def list_groups(self, schema, category=None, page=None, page_size=None):
        """List one page of table groups with GET /data-explorer/catalog/{schema}/groups.

        Args:
            schema: Catalog schema name.
            category: Parent category whose subcategories to list. Omit for level 0.
            page: Page number, from 1 (server default 1).
            page_size: Groups per page, 1 to 500 (server default 200).

        Returns:
            The page as returned by the server. Each group has value, tableCount
            and hasChildren; hasChildren means the group has another level, which
            list_groups(schema, category=value) lists.

        Raises:
            ValueError: If the schema is empty, "." or "..".
            CetaResearchError: If the server returns a status other than 200.
        """
        return self._catalog_get(
            "List catalog groups", schema, "groups",
            params={"category": category, "page": page, "pageSize": page_size},
        )

    def get_llm_context(self, tables):
        """Get compact schema JSON for LLM prompts with GET /data-explorer/catalog/llm-context.

        Args:
            tables: Fully qualified table names as a comma-separated string or
                an iterable such as ["fmp.profile", "fmp.stock_eod"].

        Returns:
            The server's compact schema JSON. A successful response lists tables
            that don't exist or didn't fit its size budget under droppedTables
            (truncated is true when any were cut for size), and tables the server
            failed to fetch under errors. Retry the tables listed under errors.

        Raises:
            CetaResearchError: If the server returns a status other than 200.
                The server returns 400 if no names remain after trimming or
                more than 200 tables are requested in one call.
        """
        joined = tables if isinstance(tables, str) else ",".join(tables)
        return self._catalog_get("Get LLM context", "llm-context", params={"tables": joined})

    def list_joins(self, table=None):
        """List documented joins with GET /data-explorer/catalog/joins.

        Args:
            table: Optional "schema.table" string. Only None omits the filter.

        Returns:
            The full response, including joins, count and any warnings.

        Raises:
            CetaResearchError: If the response status is other than 200.
        """
        return self._catalog_get("List catalog joins", "joins", params={"table": table})

    def list_changes(self, table=None, since=None):
        """List catalog changes with GET /data-explorer/catalog/changes.

        Filters are sent as supplied, including empty strings. None omits a filter.

        Args:
            table: Optional "schema.table" string.
            since: Optional inclusive start date as a YYYY-MM-DD string.

        Returns:
            The full response, including events in server order, count and any warnings.

        Raises:
            CetaResearchError: If the response status is other than 200.
        """
        return self._catalog_get(
            "List catalog changes", "changes", params={"table": table, "since": since},
        )

    def _catalog_url(self, *segments):
        url = f"{self.base_url}/data-explorer/catalog"
        for segment in segments:
            segment = str(segment)
            if segment in ("", ".", ".."):
                raise ValueError(f"Invalid catalog path segment: {segment!r}")
            url += "/" + quote(segment, safe="")
        return url

    def _catalog_get(self, what, *segments, params=None):
        resp = self.session.get(self._catalog_url(*segments), params=params)
        return self._catalog_json(resp, what)

    @staticmethod
    def _catalog_json(resp, what):
        if resp.status_code != 200:
            raise CetaResearchError(f"{what} failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    # ------------------------------------------------------------------ #
    # Code Execution API
    # ------------------------------------------------------------------ #

    def execute_code(self, code, language="python", dependencies=None,
                     cpu_count=None, ram_mb=None, disk_mb=None,
                     timeout_seconds=None, install_timeout_seconds=None,
                     wait_timeout_seconds=None, poll=True, verbose=False):
        """Submit code for cloud execution.

        Args:
            code: Source code string.
            language: Programming language (default: "python").
            dependencies: List of pip packages to install.
            cpu_count: CPU cores (default: server decides).
            ram_mb: RAM in MB (default: server decides).
            disk_mb: Disk in MB (default: server decides).
            timeout_seconds: Execution timeout.
            install_timeout_seconds: Dependency install timeout.
            wait_timeout_seconds: Queue wait timeout.
            poll: If True, poll until completion and return full result.
                  If False, return immediately with {"taskId": ...}.
            verbose: Print progress.

        Returns:
            dict with taskId, status, stdout, stderr, exitCode, generatedFiles, etc.
        """
        body = {"code": code, "language": language}
        if dependencies:
            body["dependencies"] = dependencies
        if cpu_count is not None:
            body["cpuCount"] = cpu_count
        if ram_mb is not None:
            body["ramMb"] = ram_mb
        if disk_mb is not None:
            body["diskMb"] = disk_mb
        if timeout_seconds is not None:
            body["timeoutSeconds"] = timeout_seconds
        if install_timeout_seconds is not None:
            body["installTimeoutSeconds"] = install_timeout_seconds
        if wait_timeout_seconds is not None:
            body["waitTimeoutSeconds"] = wait_timeout_seconds

        resp = self._post_with_csrf(f"{self.base_url}/code-executions", json=body)
        if resp.status_code not in (200, 201, 202):
            raise ExecutionError(f"Execute failed ({resp.status_code}): {resp.text[:500]}")

        result = resp.json()
        task_id = result.get("taskId")

        if not poll:
            return result

        return self._poll_execution(task_id, timeout=timeout_seconds or 300, verbose=verbose)

    def get_execution_status(self, task_id):
        """Get status of a code execution task.

        Args:
            task_id: Integer task ID.

        Returns:
            dict with taskId, status, stdout, stderr, exitCode, generatedFiles, etc.
        """
        resp = self.session.get(f"{self.base_url}/code-executions/{task_id}")
        if resp.status_code != 200:
            raise ExecutionError(f"Get execution failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def get_execution_files(self, task_id, path=None):
        """Download output file(s) from a completed code execution.

        Args:
            task_id: Integer task ID.
            path: File path to download. If None, returns file list from status.

        Returns:
            bytes (file content) if path specified.
            list of file dicts if path is None.
        """
        if path is None:
            status = self.get_execution_status(task_id)
            return status.get("generatedFiles", [])

        resp = self.session.get(
            f"{self.base_url}/code-executions/{task_id}/files",
            params={"path": path},
        )
        if resp.status_code != 200:
            raise ExecutionError(f"File download failed ({resp.status_code}): {resp.text[:500]}")
        return resp.content

    def cancel_execution(self, task_id):
        """Cancel a running or queued code execution.

        Args:
            task_id: Integer task ID.

        Returns:
            dict with taskId, status, message.
        """
        resp = self._delete_with_csrf(f"{self.base_url}/code-executions/{task_id}")
        if resp.status_code != 200:
            raise ExecutionError(f"Cancel failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def execute_from_repo(self, repo_url, ref=None, entry_path=None,
                          dependencies=None, cpu_count=None, ram_mb=None,
                          disk_mb=None, timeout_seconds=None,
                          install_timeout_seconds=None, wait_timeout_seconds=None,
                          poll=True, verbose=False):
        """Run code from a GitHub repository.

        Args:
            repo_url: GitHub repository URL (e.g. "https://github.com/owner/repo").
            ref: Branch, tag, or commit hash. Defaults to repo's default branch.
            entry_path: Path to entry Python file. Auto-detected if omitted.
            dependencies: Additional pip packages (merged with auto-detected).
            cpu_count, ram_mb, disk_mb, timeout_seconds: Compute resources.
            poll: If True, poll until completion.
            verbose: Print progress.

        Returns:
            dict with taskId, status, stdout, stderr, etc.
        """
        body = {"repoUrl": repo_url}
        if ref:
            body["ref"] = ref
        if entry_path:
            body["entryPath"] = entry_path
        if dependencies:
            body["dependencies"] = dependencies

        compute = {}
        if cpu_count is not None:
            compute["cpuCount"] = cpu_count
        if ram_mb is not None:
            compute["ramMb"] = ram_mb
        if disk_mb is not None:
            compute["diskMb"] = disk_mb
        if timeout_seconds is not None:
            compute["timeoutSeconds"] = timeout_seconds
        if install_timeout_seconds is not None:
            compute["installTimeoutSeconds"] = install_timeout_seconds
        if wait_timeout_seconds is not None:
            compute["waitTimeoutSeconds"] = wait_timeout_seconds
        if compute:
            body["compute"] = compute

        resp = self._post_with_csrf(f"{self.base_url}/code-executions/run-from-repo", json=body)
        if resp.status_code not in (200, 201, 202):
            raise ExecutionError(f"Run from repo failed ({resp.status_code}): {resp.text[:500]}")

        result = resp.json()
        task_id = result.get("taskId")

        if not poll:
            return result

        return self._poll_execution(task_id, timeout=timeout_seconds or 300, verbose=verbose)

    def get_execution_limits(self):
        """Get resource limits for the current user's tier.

        Returns:
            dict with tier, maxCpuCores, maxMemoryGb, maxDiskGb, etc.
        """
        resp = self.session.get(f"{self.base_url}/code-executions/limits")
        if resp.status_code != 200:
            raise ExecutionError(f"Get limits failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def list_executions(self, limit=20, offset=0):
        """List code executions.

        Args:
            limit: Max results (1-100).
            offset: Pagination offset.

        Returns:
            dict with executions list and totalCount.
        """
        resp = self.session.get(
            f"{self.base_url}/code-executions",
            params={"limit": limit, "offset": offset},
        )
        if resp.status_code != 200:
            raise ExecutionError(f"List executions failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def _poll_execution(self, task_id, timeout=300, verbose=False):
        """Poll a code execution task until completion."""
        deadline = time.time() + timeout + 60  # generous buffer for queue + install
        while time.time() < deadline:
            result = self.get_execution_status(task_id)
            status = result.get("status", "unknown")

            if status in ("completed", "failed", "execution_timed_out",
                          "wait_timed_out", "cancelled"):
                return result

            if verbose:
                pos = result.get("queuePosition")
                extra = f" (queue position: {pos})" if pos is not None else ""
                print(f"  Execution status: {status}{extra}")

            time.sleep(DEFAULT_POLL_INTERVAL)

        raise ExecutionError(f"Execution polling timed out after {timeout}s")

    # ------------------------------------------------------------------ #
    # Projects API
    # ------------------------------------------------------------------ #

    def create_project(self, name, language="python", entrypoint=None,
                       dependencies=None, description=None):
        """Create a new project.

        Args:
            name: Project name.
            language: Programming language (default: "python").
            entrypoint: Entry file path (e.g. "main.py").
            dependencies: List of pip packages.
            description: Project description.

        Returns:
            dict with id, name, language, entrypoint, dependencies, etc.
        """
        body = {"name": name, "language": language}
        if entrypoint:
            body["entrypoint"] = entrypoint
        if dependencies:
            body["dependencies"] = dependencies
        if description:
            body["description"] = description

        resp = self._post_with_csrf(f"{self.base_url}/projects", json=body)
        if resp.status_code not in (200, 201):
            raise ExecutionError(f"Create project failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def list_projects(self, limit=20, offset=0):
        """List projects.

        Returns:
            dict with projects list and totalCount.
        """
        resp = self.session.get(
            f"{self.base_url}/projects",
            params={"limit": limit, "offset": offset},
        )
        if resp.status_code != 200:
            raise ExecutionError(f"List projects failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def get_project(self, project_id):
        """Get project details.

        Args:
            project_id: UUID string.

        Returns:
            dict with project details.
        """
        resp = self.session.get(f"{self.base_url}/projects/{project_id}")
        if resp.status_code != 200:
            raise ExecutionError(f"Get project failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def update_project(self, project_id, name=None, entrypoint=None,
                       dependencies=None, description=None, visibility=None):
        """Update project settings.

        Args:
            project_id: UUID string.
            name, entrypoint, dependencies, description, visibility: Fields to update.

        Returns:
            dict with updated project.
        """
        body = {}
        if name is not None:
            body["name"] = name
        if entrypoint is not None:
            body["entrypoint"] = entrypoint
        if dependencies is not None:
            body["dependencies"] = dependencies
        if description is not None:
            body["description"] = description
        if visibility is not None:
            body["visibility"] = visibility

        resp = self._patch_with_csrf(f"{self.base_url}/projects/{project_id}", json=body)
        if resp.status_code != 200:
            raise ExecutionError(f"Update project failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def delete_project(self, project_id):
        """Delete a project.

        Args:
            project_id: UUID string.
        """
        resp = self._delete_with_csrf(f"{self.base_url}/projects/{project_id}")
        if resp.status_code != 204:
            raise ExecutionError(f"Delete project failed ({resp.status_code}): {resp.text[:500]}")

    def upsert_file(self, project_id, path, content, content_encoding=None):
        """Create or update a file in a project.

        Args:
            project_id: UUID string.
            path: File path within the project (e.g. "main.py", "utils/helpers.py").
            content: File content (string for text, base64 string for binary).
            content_encoding: Set to "base64" if content is base64-encoded.

        Returns:
            dict with id, path, sizeBytes, contentHash, updatedAt.
        """
        body = {"path": path, "content": content}
        if content_encoding:
            body["contentEncoding"] = content_encoding

        resp = self._put_with_csrf(f"{self.base_url}/projects/{project_id}/files", json=body)
        if resp.status_code not in (200, 201):
            raise ExecutionError(f"Upsert file failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def get_file(self, project_id, file_path):
        """Get a file from a project.

        Args:
            project_id: UUID string.
            file_path: File path within the project.

        Returns:
            dict with path, content (base64), contentEncoding, sizeBytes, contentHash.
        """
        resp = self.session.get(f"{self.base_url}/projects/{project_id}/files/{file_path}")
        if resp.status_code != 200:
            raise ExecutionError(f"Get file failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def delete_file(self, project_id, file_path):
        """Delete a file from a project.

        Args:
            project_id: UUID string.
            file_path: File path within the project.
        """
        resp = self._delete_with_csrf(f"{self.base_url}/projects/{project_id}/files/{file_path}")
        if resp.status_code != 204:
            raise ExecutionError(f"Delete file failed ({resp.status_code}): {resp.text[:500]}")

    def run_project(self, project_id, entry_path=None, cpu_count=None,
                    ram_mb=None, disk_mb=None, timeout_seconds=None,
                    install_timeout_seconds=None, wait_timeout_seconds=None,
                    poll=True, verbose=False):
        """Run a project on cloud compute.

        Args:
            project_id: UUID string.
            entry_path: Override entry file (defaults to project's entrypoint).
            cpu_count, ram_mb, disk_mb, timeout_seconds: Compute resources.
            poll: If True, poll until completion.
            verbose: Print progress.

        Returns:
            dict with run details (id/taskId, status, stdout, stderr, etc.)
        """
        body = {}
        if entry_path:
            body["entryPath"] = entry_path
        if cpu_count is not None:
            body["cpuCount"] = cpu_count
        if ram_mb is not None:
            body["ramMb"] = ram_mb
        if disk_mb is not None:
            body["diskMb"] = disk_mb
        if timeout_seconds is not None:
            body["timeoutSeconds"] = timeout_seconds
        if install_timeout_seconds is not None:
            body["installTimeoutSeconds"] = install_timeout_seconds
        if wait_timeout_seconds is not None:
            body["waitTimeoutSeconds"] = wait_timeout_seconds

        resp = self._post_with_csrf(f"{self.base_url}/projects/{project_id}/run", json=body)
        if resp.status_code not in (200, 201, 202):
            raise ExecutionError(f"Run project failed ({resp.status_code}): {resp.text[:500]}")

        result = resp.json()

        if not poll:
            return result

        # The run response may use "id" or "taskId" for the run identifier
        run_id = result.get("id") or result.get("taskId")
        return self._poll_project_run(project_id, run_id, timeout=timeout_seconds or 300,
                                      verbose=verbose)

    def list_runs(self, project_id, limit=20, offset=0):
        """List runs for a project.

        Returns:
            dict with runs list and totalCount.
        """
        resp = self.session.get(
            f"{self.base_url}/projects/{project_id}/runs",
            params={"limit": limit, "offset": offset},
        )
        if resp.status_code != 200:
            raise ExecutionError(f"List runs failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def get_run(self, project_id, run_id):
        """Get run details.

        Args:
            project_id: UUID string.
            run_id: Integer run ID.

        Returns:
            dict with run details.
        """
        resp = self.session.get(f"{self.base_url}/projects/{project_id}/runs/{run_id}")
        if resp.status_code != 200:
            raise ExecutionError(f"Get run failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def cancel_run(self, project_id, run_id):
        """Cancel a running or queued project run.

        Args:
            project_id: UUID string.
            run_id: Integer run ID.
        """
        resp = self._delete_with_csrf(f"{self.base_url}/projects/{project_id}/runs/{run_id}")
        if resp.status_code != 204:
            raise ExecutionError(f"Cancel run failed ({resp.status_code}): {resp.text[:500]}")

    def get_run_files(self, project_id, run_id):
        """Get output files from a completed project run.

        Args:
            project_id: UUID string.
            run_id: Integer run ID.

        Returns:
            dict with a files list, each file with its name and sizeBytes.
        """
        resp = self.session.get(f"{self.base_url}/projects/{project_id}/runs/{run_id}/files")
        if resp.status_code != 200:
            raise ExecutionError(f"Get run files failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def import_project_from_git(self, repo_url, ref=None):
        """Import a project from a GitHub repository.

        Args:
            repo_url: GitHub repository URL.
            ref: Branch, tag, or commit hash.

        Returns:
            dict with imported project details.
        """
        body = {"repoUrl": repo_url}
        if ref:
            body["ref"] = ref

        resp = self._post_with_csrf(f"{self.base_url}/projects/import-git", json=body)
        if resp.status_code not in (200, 201):
            raise ExecutionError(f"Import from git failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def pull_project_from_git(self, project_id):
        """Pull latest changes from linked git repository.

        Args:
            project_id: UUID string.

        Returns:
            dict with pull status.
        """
        resp = self._post_with_csrf(f"{self.base_url}/projects/{project_id}/git-link/pull", json={})
        if resp.status_code != 200:
            raise ExecutionError(f"Git pull failed ({resp.status_code}): {resp.text[:500]}")
        return resp.json()

    def _poll_project_run(self, project_id, run_id, timeout=300, verbose=False):
        """Poll a project run until completion."""
        deadline = time.time() + timeout + 60
        while time.time() < deadline:
            result = self.get_run(project_id, run_id)
            status = result.get("status", "unknown")

            if status in ("completed", "failed", "execution_timed_out",
                          "wait_timed_out", "cancelled"):
                return result

            if verbose:
                print(f"  Run status: {status}")

            time.sleep(DEFAULT_POLL_INTERVAL)

        raise ExecutionError(f"Project run polling timed out after {timeout}s")

    # ------------------------------------------------------------------ #
    # CSRF helpers (required for POST/PUT/PATCH/DELETE with API key auth)
    # ------------------------------------------------------------------ #

    def _get_csrf_token(self):
        """Fetch a CSRF token from the auth endpoint."""
        if hasattr(self, "_csrf_token") and self._csrf_token:
            return self._csrf_token
        resp = self.session.get(f"{self.base_url}/auth/csrf-token")
        if resp.status_code == 200:
            data = resp.json()
            self._csrf_token = data.get("token") or data.get("csrfToken")
            return self._csrf_token
        # CSRF may not be required for API key auth on some endpoints
        return None

    def _csrf_headers(self):
        """Get headers with CSRF token if available."""
        token = self._get_csrf_token()
        if token:
            return {"X-CSRF-Token": token}
        return {}

    def _post_with_csrf(self, url, **kwargs):
        """POST with CSRF token."""
        headers = kwargs.pop("headers", {})
        headers.update(self._csrf_headers())
        return self.session.post(url, headers=headers, **kwargs)

    def _put_with_csrf(self, url, **kwargs):
        """PUT with CSRF token."""
        headers = kwargs.pop("headers", {})
        headers.update(self._csrf_headers())
        return self.session.put(url, headers=headers, **kwargs)

    def _patch_with_csrf(self, url, **kwargs):
        """PATCH with CSRF token."""
        headers = kwargs.pop("headers", {})
        headers.update(self._csrf_headers())
        return self.session.patch(url, headers=headers, **kwargs)

    def _delete_with_csrf(self, url, **kwargs):
        """DELETE with CSRF token."""
        headers = kwargs.pop("headers", {})
        headers.update(self._csrf_headers())
        return self.session.delete(url, headers=headers, **kwargs)
