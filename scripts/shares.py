"""Divide a test's items among the processes run_tests.py starts for it."""
import os
import re

SHARES = {}   # {test name: n}, the tests run_tests.py splits, longest first


def share(items):
    value = os.environ.get("TEST_SHARE")
    if value is None:
        return list(items)
    match = re.fullmatch(r"([1-9][0-9]*)/([1-9][0-9]*)", value)
    if match:
        i, n = map(int, match.groups())
        if i <= n:
            return [item for j, item in enumerate(items) if j % n == i - 1]
    raise ValueError(f"invalid TEST_SHARE={value!r}")
