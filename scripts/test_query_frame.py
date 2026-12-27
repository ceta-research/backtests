"""Run the README's R query offline, using DuckDB for the API's Parquet result.

Python checks the real client's requests, downloads and diagnostics. With R and
Arrow installed, also run the README in a clean R session against those files.
"""

import contextlib
import datetime
import io
import json
import os
import re
import runpy
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import duckdb_threads  # noqa: F401

import duckdb
from test_cr_client_query import ACCEPTED, DONE, KEY, LINK, ROOT, STORAGE, response
from cr_client import DEFAULT_BASE_URL

BRIDGE = ROOT / "examples/query_frame.py"
ROWS = [(datetime.date(2024, 2, 29), "9007199254740993", None),
        (datetime.date(2024, 3, 1), "9007199254740992", 0.0),
        (None, None, 12.5)]


class QueryFrameTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.db = duckdb.connect()
        self.addCleanup(self.db.close)
        readme = (ROOT / "README.md").read_text(encoding="utf-8")
        example = re.search(r'```r\n(source\("examples/query_frame\.R"\).*?)```', readme, re.S)
        self.assertIsNotNone(example, "README lacks the R example")
        self.example = example[1]
        self.sql = re.search(r'query_frame\("(.*?)"\)', self.example, re.S)[1]

    def download(self, brand, sql, task, expected):
        env = {f"{brand}_API_KEY": KEY}
        base = DEFAULT_BASE_URL
        if brand == "TS":
            base = "https://ts.example.test/api/v1"
            env["TS_BASE_URL"] = base + "/"
        path = self.root / "download with spaces.parquet"
        replies = [response(ACCEPTED, 202), response(task)]
        if expected is not None:
            artifact = self.root / "source.parquet"
            rows = self.db.sql(sql)
            if task.get("rowLimitApplied"):
                rows = rows.limit(task["rowCount"])
            rows.write_parquet(str(artifact))
            replies.extend([response(LINK), response(artifact.read_bytes())])

        with mock.patch.dict(os.environ, env, clear=True), \
                mock.patch.object(sys, "argv", [str(BRIDGE), str(path)]), \
                mock.patch.object(sys, "path", sys.path.copy()), \
                mock.patch.object(sys, "stdin", io.StringIO(sql)), \
                mock.patch("requests.adapters.HTTPAdapter.send", side_effect=replies) as send, \
                contextlib.redirect_stdout(io.StringIO()) as out, \
                contextlib.redirect_stderr(io.StringIO()) as err:
            runpy.run_path(str(BRIDGE), run_name="__main__")

        self.assertEqual(out.getvalue(), "")
        requests = [call.args[0] for call in send.call_args_list]
        self.assertEqual(len(requests), 4)
        self.assertEqual(requests[0].url, base + "/data-explorer/execute")
        body = json.loads(requests[0].body)
        self.assertEqual(body["query"], sql)
        self.assertEqual(body["options"]["format"], "parquet")
        for request in requests[:-1]:
            self.assertEqual(request.headers["X-API-Key"], KEY)
        self.assertEqual(requests[-1].url, STORAGE)
        self.assertNotIn("X-API-Key", requests[-1].headers)
        result = self.db.read_parquet(str(path))
        self.assertEqual(result.columns, ["trade_date", "trade_id", "quantity"])
        self.assertEqual(list(map(str, result.types)), ["DATE", "VARCHAR", "DOUBLE"])
        self.assertEqual(result.fetchall(), expected)
        return path, err.getvalue()

    def test_complete_result_on_both_brands(self):
        for brand in ("CR", "TS"):
            with self.subTest(brand=brand):
                _, err = self.download(brand, self.sql, dict(DONE, rowLimitApplied=False, rowCount=3), ROWS)
                self.assertEqual(err, "")

    def test_empty_and_all_null_columns_keep_schema(self):
        for count in (0, 1):  # The first row has no quantity.
            with self.subTest(count=count):
                _, err = self.download("CR", self.sql + f" LIMIT {count}", DONE, ROWS[:count])
                self.assertEqual(err, "")

    def test_cap_warns_once_and_returns_partial_rows(self):
        _, err = self.download("TS", self.sql, dict(DONE, rowLimitApplied=True, rowCount=2), ROWS[:2])
        self.assertEqual(err.count("row cap"), 1)
        self.assertIn("2 rows", err)
        self.assertIn("missing", err)

    def test_failed_query_stops_without_a_file(self):
        with self.assertRaisesRegex(SystemExit, "bad SQL"):
            self.download("CR", self.sql, {"status": "failed", "error": "bad SQL"}, None)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_missing_key_exits_with_setup_instructions(self):
        output = self.root / "missing-key.parquet"
        result = subprocess.run([sys.executable, BRIDGE, output], input=self.sql, env={},
                                capture_output=True, text=True, timeout=15)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("CR_API_KEY", result.stderr)
        self.assertNotIn("Traceback", result.stderr)
        self.assertFalse(output.exists())

    def test_clean_r_session(self):
        examples = self.root / "examples"
        examples.mkdir()
        shutil.copy(BRIDGE.with_suffix(".R"), examples)
        if not shutil.which("Rscript"):
            self.skipTest("Rscript isn't installed")

        # Replay the bridge output without giving the child process any API credentials.
        path, _ = self.download("CR", self.sql, DONE, ROWS)
        path.rename(self.root / "full.parquet")
        path, _ = self.download("CR", self.sql + " LIMIT 0", DONE, [])
        path.rename(self.root / "empty.parquet")
        path, err = self.download("TS", self.sql, dict(DONE, rowLimitApplied=True, rowCount=2), ROWS[:2])
        path.rename(self.root / "cut.parquet")
        (examples / BRIDGE.name).write_text(f"""
import shutil, sys
from pathlib import Path
sql = sys.stdin.read().strip()
Path("destination").write_text(sys.argv[1])
if sql in ("fail", "silent"):
    Path(sys.argv[1]).touch()
    sys.exit("bad SQL" if sql == "fail" else 1)
if sql == "empty":
    shutil.copy("empty.parquet", sys.argv[1])
elif sql == "cut":
    print({err!r}, file=sys.stderr, end="")
    shutil.copy("cut.parquet", sys.argv[1])
else:
    assert sql == {self.sql.strip()!r}
    shutil.copy("full.parquet", sys.argv[1])
""")
        code = """
if (!requireNamespace("arrow", quietly = TRUE)) quit(status = 77)
options(warn = 2)
""" + self.example + """
clean <- function() !file.exists(readLines("destination", warn = FALSE))
stopifnot(is.data.frame(trades), clean(),
          inherits(trades$trade_date, "Date"),
          identical(as.character(trades$trade_date), c("2024-02-29", "2024-03-01", NA_character_)),
          identical(trades$trade_id, c("9007199254740993", "9007199254740992", NA_character_)),
          identical(trades$quantity, c(NA_real_, 0, 12.5)))
empty <- query_frame("empty")
stopifnot(clean(), nrow(empty) == 0L, inherits(empty$trade_date, "Date"),
          is.character(empty$trade_id), is.double(empty$quantity))
notices <- character()
partial <- withCallingHandlers(query_frame("cut"), warning = function(w) {
  notices <<- c(notices, conditionMessage(w))
  invokeRestart("muffleWarning")
})
expected <- trades[1:2, ]
rownames(expected) <- NULL
stopifnot(clean(), identical(partial, expected), length(notices) == 1L,
          grepl("row cap.*2 rows.*missing", notices))
failure <- tryCatch(query_frame("fail"), error = conditionMessage)
stopifnot(clean(), identical(failure, "Couldn't retrieve the query result. bad SQL"))
silent <- tryCatch(query_frame("silent"), error = conditionMessage)
stopifnot(clean(), identical(silent, "Couldn't retrieve the query result."))
"""
        env = {k: v for k, v in os.environ.items() if not k.startswith(("CR_", "TS_"))}
        result = subprocess.run(["Rscript", "--vanilla", "-"], input=code, cwd=self.root, env=env,
                                text=True, capture_output=True, timeout=60)
        if result.returncode == 77:
            self.skipTest("R package 'arrow' isn't installed")
        self.assertEqual(result.returncode, 0, result.stderr)


if __name__ == "__main__":
    unittest.main(argv=[sys.argv[0]])
