#!/usr/bin/env python3
"""Which events event-index-recon leaves out because their prices are wrong, and that its committed results do.

Usage:  python scripts/test_index_price_faults.py
"""
import csv
import io
import json
import pathlib
import sys
from contextlib import redirect_stdout
from datetime import date, timedelta

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb  # noqa: E402
from bulk_rows import insert_rows  # noqa: E402

ROOT = pathlib.Path(__file__).resolve().parent.parent
TOPIC = ROOT / "event-index-recon"
sys.path[:0] = [str(TOPIC), str(ROOT)]

import backtest  # noqa: E402
import price_faults  # noqa: E402
from test_index_events import FAILED, check, same  # noqa: E402

DAY = date(2020, 1, 1)


def days(n, first=DAY):
    return [first + timedelta(days=i) for i in range(n)]


def jumps(*bars):
    """The jump days, as offsets, of one ticker's (close, adjClose) bars on consecutive days."""
    dates = days(len(bars))
    found = price_faults.adjustment_jumps({"X": {d: b[1] for d, b in zip(dates, bars)}},
                                          {"X": {d: b[0] for d, b in zip(dates, bars)}}, dates)
    assert all(found.values()), "a symbol with no jump is listed"
    return [dates.index(d) for d in found.get("X", {})]


def a_jump_in_adjclose_alone_is_found():
    same(jumps((24.0, 11.43), (24.90, 11.86), (23.93, 23.93), (24.1, 24.1)), [2])   # NCR, 1 October 2007
    same(jumps((26.93, 26.90), (27.67, 24.61)), [1])                                # TRIP, 21 December 2011


def ordinary_moves_are_no_jump():
    same(jumps((100.0, 50.0), (50.0, 50.0)), [])          # a 2-for-1 split
    same(jumps((22.58, 67.75), (69.91, 69.91)), [])       # EVHC, 2 December 2016: a merger's new share count
    same(jumps((23.47, 16.12), (23.44, 16.63)), [])       # MAC, 20 February 2020: a dividend of 3%
    same(jumps((31.5, 9.0), (28.4, 9.0)), [])             # a special dividend of 10%, paid out of the price
    same(jumps((10.0, 10.0), (4.0, 4.0), (8.0, 8.0)), [])   # real moves show in both
    same(jumps((10.0, 10.0)), [])
    same(jumps((10.0, 10.0), (0.0, 30.0), (None, 30.0), (10.0, 10.0)), [])   # no close, no comparison
    same(jumps((10.0, 5.0), (None, 10.0), (10.0, 10.0)), [])   # and the change isn't dated to a later day


def a_step_of_a_tenth_is_the_limit():
    same(jumps((100.0, 100.0), (100.0, 109.0)), [])
    same(jumps((100.0, 100.0), (100.0, 111.0)), [1])


def only_the_cleaned_bars_of_trading_days_are_read():
    a, b, c = calendar = days(3)
    closes = {"X": {a: 10.0, b: 10.0, c: 10.0}, "Y": {a: 1.0}}
    same(price_faults.adjustment_jumps({"X": {a: 10.0, c: 10.0}}, closes, calendar), {})        # b was cleaned away
    same(price_faults.adjustment_jumps({"X": {a: 10.0, c: 20.0}}, closes, calendar)["X"].keys(), {c})
    same(price_faults.adjustment_jumps({"Z": {a: 10.0, c: 20.0}}, closes, calendar), {})        # no close at all
    same(price_faults.adjustment_jumps({"X": {a: 10.0, b: 11.5, c: 10.0}}, closes, [a, c]), {})   # b: market closed


def row(symbol, event_date, category="removal", t0=None):
    return {"symbol": symbol, "event_date": event_date, "t0_date": t0 or event_date, "category": category, "car_T1": 1.0}


def a_jump_counts_only_inside_the_window():
    calendar = days(100)
    event = row("X", "2020-01-11", t0="2020-01-13")   # T+0 is calendar[12]
    for offset, dropped in ((-1, False), (0, False), (1, True), (63, True), (64, False)):
        kept, excluded = price_faults.split_faults([event], {"X": {calendar[12 + offset]: "x"}}, calendar, 63)
        same((offset, len(kept), len(excluded)), (offset, 0 if dropped else 1, 1 if dropped else 0))
    short = calendar[:20]   # the run ends before T+63
    same(price_faults.split_faults([event], {"X": {calendar[19]: "x"}}, short, 63)[0], [])


def a_known_fault_holds_for_its_days_alone():
    for symbol, first, last, why in price_faults.KNOWN_FAULTS:
        assert first <= last and why, f"{symbol} {first} {last}"
        for day in (first, last):
            same((symbol, day, price_faults.known_fault(symbol, day)), (symbol, day, why))
        before = (date.fromisoformat(first) - timedelta(days=1)).isoformat()
        after = (date.fromisoformat(last) + timedelta(days=1)).isoformat()
        same([price_faults.known_fault(symbol, day) for day in (before, after)], [None, None])
    # the same tickers, once the prices are the right company's
    for symbol, day in (("GEN", "2003-03-28"), ("TT", "2009-06-30"), ("TWX", "2018-06-19"), ("AZN", "2022-02-22")):
        same((symbol, price_faults.known_fault(symbol, day)), (symbol, None))


COMMITTED = {   # the events left out of the committed run; NCR and TRIP by the rule, the others by name
    "SP500": {("CVG", "2000-06-12"), ("CSR", "2000-06-15"), ("GAP", "2000-08-29"), ("TWX", "2001-01-12"),
              ("GEN", "2001-04-02"), ("TT", "2002-05-10"), ("PLD", "2003-07-07"), ("T", "2005-11-18"),
              ("PAR", "2006-12-29"), ("NCR", "2007-09-28"), ("TT", "2008-06-06"), ("WEN", "2008-09-29"),
              ("CVG", "2009-12-18"), ("SII", "2010-08-26"), ("TRIP", "2011-12-20"), ("SUN", "2012-10-04"),
              ("TMUS", "2013-04-30"), ("LSI", "2014-05-07"), ("BBBY", "2017-07-25"), ("DD", "2017-08-31"),
              ("SW", "2024-07-05")},
    "NDX": {("GOLD", "2011-12-19"), ("GOLD", "2013-11-18"), ("LILAK", "2015-07-01"), ("BBBY", "2016-12-09"),
            ("AZN", "2026-01-20")},
}
BY_RULE = {("NCR", "2007-09-28"), ("TRIP", "2011-12-20")}
LIVE_ONLY = {("BBBY", "2016-12-19"), ("KMG", "2006-08-10"), ("XOXO", "2001-12-17"), ("CPWR", "2011-12-30"),
             ("SOV", "2009-01-29")}   # a run after April 2026 prices these
GONE = {"SP500": {("ATVI", "2023-10-17"), ("WBA", "2025-08-28")},
        "NDX": {("SGEN", "2023-12-18"), ("SPLK", "2024-03-18")}}   # the last trade came before T+0
LAST_WINDOW = {"SP500": {("HOT", "2016-09-22"): 0, ("ABMD", "2022-12-21"): 0},
               "NDX": {("ATVI", "2023-07-17"): 21}}   # the last window a trade reaches


def the_faults_found_are_all_named():
    for symbol, day in (COMMITTED["SP500"] | COMMITTED["NDX"] | LIVE_ONLY) - BY_RULE:
        assert price_faults.known_fault(symbol, day), f"{symbol} {day}"
    for symbol, day in BY_RULE:
        same(price_faults.known_fault(symbol, day), None)


def the_rest_keep_their_rows_and_order():
    calendar = days(100)
    rows = [row("B", "2020-01-05"), row("NCR", "2020-01-03"), row("A", "2020-01-02", "addition")]
    kept, excluded = price_faults.split_faults(rows, {"NCR": {calendar[3]: "adjClose x2.02, close x0.96"}}, calendar, 63)
    assert kept == [rows[0], rows[2]] and kept[0] is rows[0], kept
    same([(e["symbol"], e["event_date"], e["category"]) for e in excluded], [("NCR", "2020-01-03", "removal")])
    assert "2020-01-04" in excluded[0]["fault"] and "x2.02" in excluded[0]["fault"], excluded
    bars = days(100, date(2017, 7, 1))
    [gone] = price_faults.split_faults([row("BBBY", "2017-07-25")], {"BBBY": {bars[30]: "x"}}, bars, 63)[1]
    same(gone["fault"], price_faults.known_fault("BBBY", "2017-07-25"))   # the known one is named when both apply
    same(price_faults.split_faults([], {}, calendar, 63), ([], []))


class Client:
    """Serves a change log and the bars of its tickers."""
    def __init__(self, log, bars):
        self.log, self.bars, self.sql = log, bars, []

    def query(self, sql, strict=False, **_):
        assert strict, "a result cut by the row cap must raise"
        self.sql.append(sql)
        return self.bars if "stock_eod" in sql else self.log


def bar(symbol, day, close, adj):
    return {"symbol": symbol, "trade_date": day.isoformat(), "close": close, "adjClose": adj}


def both_prices_come_from_one_bar():
    a, b = days(2)
    client = Client([], [bar("X", a, 20.0, 10.0), bar("X", b, 21.0, None), bar("SPY", a, 5.0, 4.0)])
    same(backtest.fetch_prices(client, ["X"], "SPY"),
         ({"X": {a: 10.0}, "SPY": {a: 4.0}}, {"X": {a: 20.0}, "SPY": {a: 5.0}}))
    assert "close" in client.sql[0].split("FROM")[0].replace("adjClose", ""), client.sql[0]
    same(backtest.fetch_prices(Client([], []), ["X"], "SPY"), ({}, {}))


class Warehouse:
    """Runs the price query on a made-up stock_eod."""
    def __init__(self, bars):
        self.con = duckdb.connect()
        self.con.execute("CREATE TABLE stock_eod (symbol TEXT, date DATE, adjClose DOUBLE, close DOUBLE, volume DOUBLE)")
        insert_rows(self.con, "stock_eod", bars)

    def query(self, sql, **_):
        found = self.con.execute(sql)
        return [dict(zip([c[0] for c in found.description], r)) for r in found.fetchall()]


def a_days_twin_bars_give_the_same_one_each_time():
    a = DAY.isoformat()
    for twins in ([(50.0, 100.0), (50.0, None)], [(50.0, 90.0), (50.0, 100.0)]):
        for order in (twins, twins[::-1]):
            same(backtest.fetch_prices(Warehouse([("X", a, *t, 9.0) for t in order]), ["X"], "SPY"),
                 ({"X": {DAY: 50.0}}, {"X": {DAY: 100.0}}))


def bars_after_the_last_trade_are_no_price():
    traded, *after = days(3)   # ABMD, 21 December 2022: bought out, then the last price again
    bars = [("X", d.isoformat(), 381.02, 381.02, volume) for d, volume in zip((traded, *after), (20612257.0, 0.0, None))]
    bars += [("SPY", d.isoformat(), 380.0, 380.0, 5.0) for d in days(3)]   # still trading
    same(backtest.fetch_prices(Warehouse(bars), ["X"], "SPY")[0],
         {"X": {traded: 381.02}, "SPY": dict.fromkeys(days(3), 380.0)})
    halt = [("X", d.isoformat(), p, p, v) for d, p, v in zip(days(3), (3.91, 3.91, 0.11), (5.0, 0.0, 7.0))]
    same(backtest.fetch_prices(Warehouse(halt), ["X"], "SPY")[0], {"X": dict(zip(days(3), (3.91, 3.91, 0.11)))})


def a_faulty_benchmark_stops_the_run():
    span = days(120, date(2010, 1, 1))
    log = [{"symbol": None, "removedTicker": "GOOD", "event_date": span[5].isoformat(), "reason": ""}]
    bars = [bar(s, d, 10.0, 5.0 if s == "SPY" and d <= span[12] else 10.0) for s in ("SPY", "GOOD") for d in span]
    try:
        with redirect_stdout(io.StringIO()):
            backtest.run_index(Client(log, bars), "sp500")
    except ValueError as e:
        assert "SPY" in str(e) and span[13].isoformat() in str(e), e
    else:
        raise AssertionError("a run on a faulty SPY gave results")


def a_run_leaves_a_faulty_event_out_of_every_figure():
    span = days(420, date(2010, 1, 1))
    events = [("GOOD", span[5 + 30 * i]) for i in range(12)] + [("JUMP", span[10]), ("BBBY", span[20])]
    log = [{"symbol": None, "removedTicker": s, "event_date": d.isoformat(), "reason": ""} for s, d in events]
    bars = [bar(s, d, 10.0, 5.0 if s == "JUMP" and d <= span[72] else 10.0)   # it jumps on T+63
            for s in ("SPY", "GOOD", "JUMP", "BBBY") for d in span]
    known = price_faults.KNOWN_FAULTS
    price_faults.KNOWN_FAULTS = (("BBBY", "2010-01-01", "2010-12-31", "another company's"),)
    try:
        with redirect_stdout(io.StringIO()) as said:
            result = backtest.run_index(Client(log, bars), "sp500")
    finally:
        price_faults.KNOWN_FAULTS = known
    same([(e["symbol"], e["category"]) for e in result["excluded_events"]], [("JUMP", "removal"), ("BBBY", "removal")])
    same((result["n_events"], result["n_removals"], result["car_summary"]["removal"]["n_events"]), (12, 12, 12))
    same(result["car_summary"]["removal"]["windows"]["T+5"]["mean_car_pct"], 0.0)
    same(result["car_by_decade"]["2010s"]["removal"]["n_events"], 12)
    sim = result["portfolio_simulation"]
    same(round(sim["n_months"] * sim["avg_events_per_month"]), 12)
    assert "JUMP" in said.getvalue() and "BBBY" in said.getvalue(), "the run doesn't name what it left out"


def committed_results_leave_the_faults_out():
    for slug, want in COMMITTED.items():
        with open(TOPIC / "results" / f"event_returns_{slug}.csv", newline="") as f:
            rows = {(r["symbol"], r["event_date"]): r for r in csv.DictReader(f)}
        excluded = json.loads((TOPIC / "results" / f"results_{slug}.json").read_text())["excluded_events"]
        same(sorted((e["symbol"], e["event_date"]) for e in excluded), sorted(want))
        same((rows.keys() & (want | GONE[slug]), [r for r in rows if price_faults.known_fault(*r)]), (set(), []))
        for event, last in LAST_WINDOW[slug].items():
            for w in backtest.WINDOWS:
                same([rows[event][f"{kind}_T{w}"] == "None" for kind in ("ret", "bench", "car")], [w > last] * 3)
        for e in excluded:
            known = price_faults.known_fault(e["symbol"], e["event_date"])
            same(e["fault"], known or e["fault"])
            assert known or "adjClose" in e["fault"], e


def main():
    print("test_index_price_faults")
    for fn in (a_jump_in_adjclose_alone_is_found, ordinary_moves_are_no_jump, a_step_of_a_tenth_is_the_limit,
               only_the_cleaned_bars_of_trading_days_are_read, a_jump_counts_only_inside_the_window,
               a_known_fault_holds_for_its_days_alone, the_faults_found_are_all_named,
               the_rest_keep_their_rows_and_order, both_prices_come_from_one_bar,
               a_days_twin_bars_give_the_same_one_each_time, bars_after_the_last_trade_are_no_price,
               a_faulty_benchmark_stops_the_run,
               a_run_leaves_a_faulty_event_out_of_every_figure, committed_results_leave_the_faults_out):
        check(fn.__name__.replace("_", " "), fn)
    print(f"{len(FAILED)} failed" if FAILED else "all passed")
    return 1 if FAILED else 0


if __name__ == "__main__":
    sys.exit(main())
