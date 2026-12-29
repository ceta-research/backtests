#!/usr/bin/env python3
"""Which changes event-index-recon reads as additions and removals, and that its committed results follow the rule.

A company that leaves an index with nobody named in its place has its own ticker in both `symbol` and
`removedTicker`. That row is a removal and nothing else.

Usage:  python scripts/test_index_events.py
"""
import csv
import json
import pathlib
import sys
import tempfile
from datetime import date

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

ROOT = pathlib.Path(__file__).resolve().parent.parent
TOPIC = ROOT / "event-index-recon"
sys.path[:0] = [str(TOPIC), str(ROOT)]

import backtest  # noqa: E402
import screen  # noqa: E402

FAILED = []


def check(name, fn):
    try:
        fn()
        print(f"  PASS  {name}")
    except Exception as e:
        FAILED.append(name)
        print(f"  FAIL  {name}: {e.__class__.__name__}: {e}")


def same(got, want):
    assert got == want, f"got {got}, want {want}"


def row(symbol, removed, day="2020-06-19", reason="Market capitalization change.", **names):
    return {"symbol": symbol, "removedTicker": removed, "event_date": f"{day}T00:00:00", "reason": reason, **names}


def kinds(rows):
    return [(e["symbol"], e["event_date"].isoformat(), e["category"]) for e in backtest.log_events(rows)]


def an_exit_is_a_removal_only():
    for ticker, day, names in (("LEHMQ", "2008-09-16", {"addedSecurity": ""}),       # S&P 500 log
                               ("SOLS", "2025-11-06", {"addedSecurity": None}),      # NASDAQ-100 log
                               ("AIG", "2008-09-22", {"addedSecurity": ""})):        # Dow log
        same(kinds([row(ticker, ticker, day, **names)]), [(ticker, day, "removal")])


def a_padded_ticker_is_still_an_exit():
    same(kinds([row(" LEHMQ", "LEHMQ ")]), [("LEHMQ", "2020-06-19", "removal")])


def a_swap_gives_both():
    # the log leaves the added name blank on some real swaps, so a blank name is no sign of an exit
    same(kinds([row("MTD", "TYC", addedSecurity="")]),
         [("MTD", "2020-06-19", "addition"), ("TYC", "2020-06-19", "removal")])


def one_sided_rows():
    for blank in (None, "", "  "):
        same(kinds([row("TMUS", blank)]), [("TMUS", "2020-06-19", "addition")])
        same(kinds([row(blank, "TYC")]), [("TYC", "2020-06-19", "removal")])
        same(kinds([row(blank, blank)]), [])
    same(kinds([]), [])


def two_rows_can_add_and_remove_one_ticker():
    # May 1991: USX left as X while U.S. Steel joined as X
    same(sorted(kinds([row("X", "TKA"), row("MRO", "X")])),
         [("MRO", "2020-06-19", "addition"), ("TKA", "2020-06-19", "removal"),
          ("X", "2020-06-19", "addition"), ("X", "2020-06-19", "removal")])


def repeated_rows_count_once_in_date_order():
    rows = [row("B", "A", "2021-01-04"), row("G", "G", "2005-09-30"), row("G", "G", "2005-09-30", "again"),
            row("B", "A", "2021-01-04", "again")]
    same(kinds(rows), [("G", "2005-09-30", "removal"), ("B", "2021-01-04", "addition"), ("A", "2021-01-04", "removal")])


class Client:
    def __init__(self, rows):
        self.rows = rows

    def query(self, sql, **_):
        return self.rows


def the_study_and_the_screen_read_one_rule():
    rows = [row("G", "G", "2005-09-30"), row("MTD", "TYC", "2016-09-06")]
    study = backtest.fetch_events(Client(rows), "log")
    shown = screen.fetch_recent_events(Client(rows), "log", "2005-01-01")
    same([(e["symbol"], e["category"]) for e in study], [("G", "removal"), ("MTD", "addition"), ("TYC", "removal")])
    same([e["event_date"] for e in shown], [date(2016, 9, 6), date(2016, 9, 6), date(2005, 9, 30)])
    same(sorted(e["symbol"] for e in shown if e["category"] == "removal"), ["G", "TYC"])


def decades_split_on_the_event_date():
    events = [{"event_date": day, "category": "addition", "car_T1": car}
              for day, car in ((date(2009, 12, 31), 1.0), ("2009-12-30", 3.0), ("2010-01-01", 5.0), (date(2010, 1, 4), 7.0))]
    split = backtest.car_by_decade(events, [1])
    same({d: s["addition"]["windows"]["T+1"]["mean_car_pct"] for d, s in split.items()}, {"2000s": 2.0, "2010s": 6.0})


def the_event_file_reads_back():
    events = [{"symbol": "AN", "reason": 'BHF replaced AN,\nsaid "S&P"', "car_T1": 1.5},
              {"symbol": "SOLS", "reason": None, "car_T1": None}]
    with tempfile.TemporaryDirectory() as folder:
        path = pathlib.Path(folder) / "events.csv"
        backtest.write_event_csv(path, events)
        with open(path, newline="") as f:
            back = list(csv.DictReader(f))
    same(back, [{"symbol": "AN", "reason": 'BHF replaced AN,\nsaid "S&P"', "car_T1": "1.5"},
                {"symbol": "SOLS", "reason": "None", "car_T1": "None"}])


def committed(slug):
    with open(TOPIC / "results" / f"event_returns_{slug}.csv", newline="") as f:
        rows = list(csv.DictReader(f))
    for r in rows:
        for key in r:
            if key.startswith("car_"):
                r[key] = None if r[key] == "None" else float(r[key])
    return rows, json.loads((TOPIC / "results" / f"results_{slug}.json").read_text())


def committed_results_hold_no_exit_as_an_addition():
    for slug in ("SP500", "NDX"):
        rows, _ = committed(slug)
        same({r["category"] for r in rows}, {"addition", "removal"})   # a shifted column would show here
        days = {c: {(r["symbol"], r["event_date"]) for r in rows if r["category"] == c} for c in ("addition", "removal")}
        same(sorted(days["addition"] & days["removal"]), [])


def committed_summaries_match_their_events():
    for slug in ("SP500", "NDX"):
        rows, result = committed(slug)
        same(result["car_summary"], backtest.compute_car_summary(rows, backtest.WINDOWS))
        same(result["car_by_decade"], backtest.car_by_decade(rows, backtest.WINDOWS))
        same(sum(d["all"]["n_events"] for d in result["car_by_decade"].values()), len(rows))
        count = {c: sum(r["category"] == c for r in rows) for c in ("addition", "removal")}
        same((result["n_events"], result["n_additions"], result["n_removals"]),
             (len(rows), count["addition"], count["removal"]))


def main():
    print("test_index_events")
    for fn in (an_exit_is_a_removal_only, a_padded_ticker_is_still_an_exit, a_swap_gives_both, one_sided_rows,
               two_rows_can_add_and_remove_one_ticker, repeated_rows_count_once_in_date_order,
               the_study_and_the_screen_read_one_rule, decades_split_on_the_event_date, the_event_file_reads_back,
               committed_results_hold_no_exit_as_an_addition, committed_summaries_match_their_events):
        check(fn.__name__.replace("_", " "), fn)
    print(f"{len(FAILED)} failed" if FAILED else "all passed")
    return 1 if FAILED else 0


if __name__ == "__main__":
    sys.exit(main())
