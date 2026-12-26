"""Offline checks for short benchmark windows in the seven market comparisons."""
import json
import sys
from unittest.mock import patch

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

from chart_record import ROOT, no_layout, run_topics
from test_period_accounting import rec
from test_unranked_benchmarks import snapshot

sys.path.insert(0, ROOT)
import chart_utils as charts
from metrics import period_accounting


def check_spans():
    dates = dict(measured_start="2013-04-01", measured_end="2026-03-31", window_label="custom")
    assert charts.measured_span(dates) is None
    short = dict(dates, window_truncated=True)
    assert charts.measured_span(short) == "2013-2026"
    assert charts.measured_span(dict(short, measured_start=None)) == "custom"
    assert charts.measured_span(dict(short, measured_end="")) == "custom"
    bare = {"window_truncated": True}
    assert charts.measured_span(bare) is None
    for missing in ({}, {"annual_returns": []}, {"annual_returns": None}):
        assert charts.measured_span({**short, **missing}, bar_years=True, default="n/a") == "custom"
        assert charts.measured_span({**bare, **missing}, bar_years=True, default="n/a") == "n/a"
    assert charts.measured_span(bare, bar_years=True) is None
    bars = dict(short, annual_returns=[{"year": 2025}, {"year": 2013}])
    assert charts.measured_span(bars, bar_years=True) == "2013-2025"
    for row, span in ((bare, ""), (dict(bare, window_label=None), "None"), (short, "2013-2026")):
        assert f"Norway (measured {span} only)" in charts.short_window_lines({"OSL": row}, ["OSL"])[0]


def check_ranking():
    assert charts.ranked_legs({}, {}) == ({}, "")
    cash = [rec(held=0)]
    full = {"portfolio": {"cagr": 0}, **period_accounting(cash, cash, 1)}
    short = dict(full, window_truncated=True, measured_end=None, window_label="partial")
    rows = {"Z": full, "OSL": short, "failed": dict(short, error="no data"),
            "empty": dict(short, portfolio={}), "NEW": short, "A": full}
    legs, note = charts.ranked_legs(rows, {"OSL": ("oslo", "Norway")})
    assert list(legs) == ["Z", "A"] and legs["Z"] == full
    assert note == ("Not ranked, benchmark covers only part of the window: "
                    "Norway, measured partial; NEW, measured partial.")


def check_comparisons():
    topics = ("52-week-high", "52-week-low", "earnings-consistency", "etf-rebalancing",
              "price-momentum", "relative-strength", "value-momentum")
    load = json.load

    def with_short_leg(file, *args, **kwargs):
        data = load(file, *args, **kwargs)
        if "OSL" not in data:
            return data
        oslo = data["OSL"]
        oslo.update(window_truncated=True, measured_start="2014-04-01", measured_end="2024-07-01")
        if "52-week-low" in str(file.name):
            del oslo["window_truncated"]  # This legacy file identifies Norway by key.
            oslo["annual_returns"] = [{"year": 2023}, {"year": 2013}]
            data["PAR"] = dict(oslo, window_truncated=True)
            data["FLAGGED"] = dict(oslo, window_truncated=True)
            data["NSE"]["invested_periods"] = 0
            data["TSX"]["portfolio"]["sharpe_ratio"] = None
        if "52-week-high" in str(file.name):
            oslo["invested_periods"] = 0  # The short-window note takes precedence.
            data["NSE"]["invested_periods"] = 0
            data["MISSING"] = dict(data["XETRA"], spy={})
            data["NEW"] = dict(oslo, portfolio={"cagr": None})
        return data

    no_layout()
    with patch.object(json, "load", with_short_leg):
        runs = run_topics(topics, snapshot)
    for topic, run in runs.items():
        assert not run["error"], (topic, run["error"])
        comparisons = {name: fig for name, fig in run["figures"].items() if "comparison" in name}
        assert len(comparisons) == 2, (topic, list(comparisons))
        for name, (labels, bars, note) in comparisons.items():
            assert bars and not any("OSL" in label or "Norway" in label for label in labels), (topic, name, labels)
            if topic == "52-week-low":
                assert "Norway (OSL), measured 2013-2023; FLAGGED, measured 2013-2023." in note, note
                assert "FLAGGED" not in labels and "PAR, measured" not in note
                assert "NSE" not in labels and "PAR" not in labels and ("TSX" in labels) == ("cagr" in name)
            elif topic == "price-momentum" and "cagr" in name:
                assert "Norway (measured 2014-2024 only)" in note, note
            else:
                assert "Norway (OSL), measured 2014-2024." in note, (topic, name, note)
            if topic == "52-week-high":
                assert note.endswith(" Not ranked, never invested or no benchmark CAGR: India (NSE); MISSING."), note
                assert "NEW" not in note and not any(k in label for k in ("NEW", "NSE", "MISSING") for label in labels)


if __name__ == "__main__":
    check_spans()
    check_ranking()
    check_comparisons()
    print("PASS: measured spans and short-window exclusions on 14 comparison charts")
