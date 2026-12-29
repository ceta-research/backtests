#!/usr/bin/env python3
"""Which changes event-index-recon reads as additions and removals, and that its committed results follow the rule.

A company that leaves an index with nobody named in its place has its own ticker in both `symbol` and
`removedTicker`. That row is a removal and nothing else.

Usage:  python scripts/test_index_events.py
"""
import csv
import io
import json
import pathlib
import sys
import tempfile
from contextlib import redirect_stdout
from datetime import date, timedelta

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

ROOT = pathlib.Path(__file__).resolve().parent.parent
TOPIC = ROOT / "event-index-recon"
sys.path[:0] = [str(TOPIC), str(ROOT)]

import backtest  # noqa: E402
import generate_charts  # noqa: E402
import screen  # noqa: E402
from chart_record import recorded  # noqa: E402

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
    def __init__(self, rows, prices=()):
        self.rows, self.prices = rows, prices

    def query(self, sql, **_):
        return self.prices if "FROM stock_eod" in sql else self.rows


def a_run_writes_both_files():
    days = [date(2019, 12, 2) + timedelta(days=n) for n in range(130)]
    prices = [{"symbol": s, "trade_date": d.isoformat(), "adjClose": 50 + step * n, "close": 50 + step * n}
              for s, step in (("SPY", 0), ("G", 0.1), ("MTD", 0.2), ("TYC", -0.1)) for n, d in enumerate(days)]
    client = Client([row("G", "G", "2019-12-10"), row("MTD", "TYC", "2020-01-10")], prices)
    with tempfile.TemporaryDirectory() as folder, redirect_stdout(io.StringIO()):
        backtest.run_index(client, "sp500", output_dir=folder)
        result = json.loads((pathlib.Path(folder) / "results_SP500.json").read_text())
        with open(pathlib.Path(folder) / "event_returns_SP500.csv", newline="") as f:
            events = [(r["symbol"], r["category"]) for r in csv.DictReader(f)]
    same(events, [("G", "removal"), ("MTD", "addition"), ("TYC", "removal")])
    same([result[k] for k in ("n_events", "n_additions", "n_removals")], [3, 1, 2])
    same({d: {c: s["n_events"] for c, s in by.items()} for d, by in result["car_by_decade"].items()},
         {"2010s": {"removal": 1, "all": 1}, "2020s": {"addition": 1, "removal": 1, "all": 2}})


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


def an_even_count_takes_the_middle_pair():
    events = [{"category": "removal", "car_T1": car} for car in (9.0, -1.0, 2.0, 1.0)]
    same(backtest.compute_car_summary(events, [1])["removal"]["windows"]["T+1"]["median_car_pct"], 1.5)


INDICES = {"SP500": "S&P 500", "NDX": "NASDAQ-100"}
WINDOWS = ("T+1", "T+5", "T+21", "T+63")


def seen(fig):
    """Each panel's title, x labels, note, and bars: {legend name: [(height, stars, stars outside the bar, other text)]}."""
    fig.canvas.draw()
    panels = []
    for ax in fig.axes:
        placed = {}
        for text in ax.texts:
            at = getattr(text, "xy", None) or text.get_position()
            placed.setdefault(round(at[0], 3), []).append((text, at[1]))
        bars = {}
        for name, group in zip([t.get_text() for t in ax.get_legend().get_texts()], ax.get_legend().legend_handles):
            colour = group.get_facecolor()
            drawn = []
            for bar in (b for b in ax.patches if b.get_facecolor() == colour):
                height = bar.get_height()
                near = placed.get(round(bar.get_x() + bar.get_width() / 2, 3), [])
                stars = [t for t, y in near if hasattr(t, "xy")]
                assert len(stars) == 1 and stars[0].xy[1] == height, f"stars off the bar {name} {height}"
                outside = (stars[0].get_position()[1] > 0) == (height >= 0) == (stars[0].get_va() == "bottom")
                drawn.append((height, stars[0].get_text(), outside, [t.get_text() for t, _ in near if t is not stars[0]]))
            bars[name] = drawn
        note = [t.get_text() for t in ax.texts if "median" in t.get_text()]
        panels.append((ax.get_title(), [t.get_text() for t in ax.get_xticklabels()], note, bars))
    return panels


def the_charts_draw_the_committed_figures():
    summary = {name: committed(slug)[1] for slug, name in INDICES.items()}

    def bars(category, counts):
        out = {}
        for name in INDICES.values():
            cells = [summary[name]["car_summary"][category]["windows"][w] for w in WINDOWS]
            out[name] = [(c["mean_car_pct"], star(c), True, [f"N={c['n']}"] if counts else []) for c in cells]
        return out

    def star(cell):
        return "**" if cell["sig_1pct"] else "*" if cell["sig_5pct"] else ""

    results, events = generate_charts.load_results(TOPIC / "results"), generate_charts.load_event_returns(TOPIC / "results")
    with recorded(seen) as charts:
        generate_charts.chart_car_by_window(results, events, "")
        for category in ("addition", "removal"):
            generate_charts.chart_car_comparison(results, events, "", category)
        generate_charts.chart_addition_decades(results, events, "")
    labels = list(WINDOWS)
    same(charts["car_by_window.png"], [("Additions", labels, [], bars("addition", False)),
                                       ("Removals", labels, [], bars("removal", False))])
    same(charts["addition_car_comparison.png"], [("", labels, [], bars("addition", True))])
    note = []
    for name, short in (("S&P 500", "S&P 500"), ("NASDAQ-100", "NDX")):
        c = summary[name]["car_summary"]["removal"]["windows"]["T+21"]
        note.append(f"{short} T+21: {c['mean_car_pct']:+.2f}%{star(c)} mean ({c['median_car_pct']:+.2f}% median)")
    same(charts["removal_car_comparison.png"], [("", labels, ["\n".join(note)], bars("removal", True))])
    decades = {d: s["addition"] for d, s in summary["S&P 500"]["car_by_decade"].items()}
    same(charts["addition_car_by_decade.png"],
         [("", [f"{d}\n({s['n_events']} events)" for d, s in decades.items()], [],
           {f"{w} mean CAR": [(c["mean_car_pct"], star(c), True, [f"{c['mean_car_pct']:.2f}%"])
                              for c in (s["windows"][w] for s in decades.values())] for w in ("T+5", "T+21")})])


def footnotes(draw, *args):
    """The text a chart function writes under its chart, and the files it saves."""
    said, written = [], generate_charts.plt.figtext
    generate_charts.plt.figtext = lambda x, y, text, **_: said.append(text)
    try:
        with tempfile.TemporaryDirectory() as folder, redirect_stdout(io.StringIO()):
            draw(*(folder if a is FOLDER else a for a in args))
            return said, sorted(p.name for p in pathlib.Path(folder).iterdir())
    finally:
        generate_charts.plt.figtext = written


FOLDER = object()


def a_footnote_dates_only_what_is_drawn():
    def event(day, category, car):
        return {"event_date": day, "category": category, "car_T21": car}
    rows = {"sp500": [event("2001-02-03", "addition", "1"), event("2004-05-06", "removal", "2"),
                      event("2005-06-07", "removal", "None"), event("2.97", "None", "x")]}   # an old, unquoted file's row
    results = {"sp500": {}, "ndx": {}}
    [note], _ = footnotes(generate_charts.chart_car_by_window, results, rows, FOLDER)
    same(note, "* |t-stat| above 1.96   ** above 2.576. Events from 2001 to June 2005. Data: Ceta Research / FMP.")
    [note], _ = footnotes(generate_charts.chart_car_comparison, results, rows, FOLDER, "removal")
    assert "Events from 2004 to June 2005." in note, note
    [note], _ = footnotes(generate_charts.chart_removal_distribution, rows, FOLDER)
    assert "Events from 2004 to May 2004." in note, note


def a_thin_decade_is_left_off_the_chart():
    def cell(car):
        return {"mean_car_pct": car, "t_stat": 1.0, "n": 2, "sig_5pct": False, "sig_1pct": False}
    whole = {"addition": {"n_events": 2, "windows": {"T+5": cell(-1.0), "T+21": cell(-2.0)}}}
    thin = {"addition": {"n_events": 1, "windows": {"T+5": cell(-1.0)}}}
    for decades, files in (({"2000s": whole, "2010s": thin, "2020s": {"removal": {}}}, ["addition_car_by_decade.png"]),
                           ({"2010s": thin}, []), ({}, [])):
        same(footnotes(generate_charts.chart_addition_decades, {"sp500": {"car_by_decade": decades}}, {}, FOLDER)[1], files)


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
               the_study_and_the_screen_read_one_rule, a_run_writes_both_files, decades_split_on_the_event_date,
               an_even_count_takes_the_middle_pair, the_charts_draw_the_committed_figures, a_footnote_dates_only_what_is_drawn,
               a_thin_decade_is_left_off_the_chart, the_event_file_reads_back,
               committed_results_hold_no_exit_as_an_addition, committed_summaries_match_their_events):
        check(fn.__name__.replace("_", " "), fn)
    print(f"{len(FAILED)} failed" if FAILED else "all passed")
    return 1 if FAILED else 0


if __name__ == "__main__":
    sys.exit(main())
