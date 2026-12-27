"""Cap DuckDB and OpenBLAS threads so offline tests don't scale with the machine's core count.

Every scripts/test_*.py imports this module before anything outside the standard library.
OpenBLAS reads its limit when NumPy loads, and DuckDB starts threads when a connection opens.

DuckDB also tries to import pandas for every value bound to a query, and Python searches all of sys.path again
each time it isn't installed. Marking it absent stops the search: 1.9 ms to 0.2 ms for a four-value insert.
"""
import functools
import importlib.util
import os
import sys

THREADS = 4
os.environ.setdefault("OPENBLAS_NUM_THREADS", str(THREADS))
if importlib.util.find_spec("pandas") is None:
    sys.modules["pandas"] = None

import duckdb  # noqa: E402

CAP = {"threads": THREADS}
if int(duckdb.__version__.split(".")[0]) < 2:
    # DuckDB 1.x already opened its default connection at import.
    duckdb.execute(f"SET threads = {THREADS}")
else:
    CAP["async_threads"] = THREADS

_connect = duckdb.connect


@functools.wraps(_connect)
def connect(database=":memory:", read_only=False, config=None):
    return _connect(database, read_only, {**CAP, **(config or {})})


duckdb.connect = connect
