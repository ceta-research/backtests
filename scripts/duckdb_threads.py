"""Cap DuckDB and OpenBLAS threads so offline tests don't scale with the machine's core count.

Every scripts/test_*.py imports this module before anything outside the standard library.
OpenBLAS reads its limit when NumPy loads, and DuckDB starts threads when a connection opens.
"""
import functools
import os

THREADS = 4
os.environ.setdefault("OPENBLAS_NUM_THREADS", str(THREADS))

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
