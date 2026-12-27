"""Divide a test's items among the processes run_tests.py starts for it."""
import os
import re

# {test name: n}: the tests run_tests.py starts first, longest process first, so none is left running alone at the end.
# It runs each as n processes; a test over 1 passes its mutants, topics or cases through share().
SHARES = {"test_latest_window_topics": 1, "test_fcf_conversion_selection": 1, "test_pairs_fundamentals": 1,
          "test_52wh_selection": 4, "test_pairs_multi_pair": 1, "test_data_checks": 4, "test_lag_topics": 4}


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
