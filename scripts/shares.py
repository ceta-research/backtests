"""Divide a test's items among the processes run_tests.py starts for it."""
import os
import re

# {test name: n}: the tests run_tests.py splits, longest first. Each passes its mutants, topics or cases through share().
SHARES = {"test_data_checks": 6, "test_lag_topics": 6, "test_52wh_selection": 6}


def share(items):
    """This process's part of items, as a list: with TEST_SHARE=i/n every n-th from the i-th, printed so a part never
    reads as the whole; without it, all."""
    items, value = list(items), os.environ.get("TEST_SHARE")
    if value is None:
        return items
    match = re.fullmatch(r"([1-9][0-9]*)/([1-9][0-9]*)", value)
    if not match or int(match[1]) > int(match[2]):
        raise ValueError(f"invalid TEST_SHARE={value!r}")
    part = items[int(match[1]) - 1::int(match[2])]
    print(f"  share {value}: {len(part)} of {len(items)}")
    return part
