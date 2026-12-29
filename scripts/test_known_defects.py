#!/usr/bin/env python3
"""Price rows known_defect_ranges.py marks as wrong stay out of a backtest and are listed in its results (no network).

known_defects.leave_out takes them out of a price table right after query_parquet loads it, before check T, the spike
filter or an entry price sees one; LtpExits, event-index-recon, pairs-cointegration and low-vol-quality, which read
rows another way, call it themselves. Nothing is filled in, and a run that holds no such row writes what it wrote before.
"""
import importlib.util
import json
import os
import sys
import tempfile
from contextlib import redirect_stdout
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
import io

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import data_utils as du  # noqa: E402
import known_defect_ranges  # noqa: E402
import known_defects as kd  # noqa: E402
from bulk_rows import insert_rows  # noqa: E402


def check(cond, what):
    if not cond:
        raise SystemExit(f"FAIL: {what}")


def same(got, want, what):
    check(got == want, f"{what}: got {got}, want {want}")


def ep(d, hour=0):
    return int(datetime(d.year, d.month, d.day, hour, tzinfo=timezone.utc).timestamp())


def rng(first, last, symbols=("BAD",), rows="all", id="one"):
    return {"id": id, "table": "fmp.stock_eod", "first": first, "last": last, "rows": rows, "symbols": list(symbols)}


class ranges:
    """known_defects with these ranges in place of the committed ones."""

    def __init__(self, *items):
        self.items = list(items)

    def __enter__(self):
        self.saved, kd.RANGES = kd.RANGES, self.items

    def __exit__(self, *_):
        kd.RANGES = self.saved


class Client:
    """Runs SQL on a local stock_eod of (symbol, day, adjClose, close, volume), parquet like the API."""

    def __init__(self, bars=(), fail=None):
        self.src, self.sqls, self.fail, self.strict = duckdb.connect(), [], fail, None
        self.src.execute("CREATE TABLE stock_eod(symbol VARCHAR, date VARCHAR, dateEpoch BIGINT, adjClose DOUBLE,"
                         " close DOUBLE, volume DOUBLE)")
        self.src.execute("CREATE TABLE delisted_companies(symbol VARCHAR, delistedDate DATE)")
        insert_rows(self.src, "stock_eod", [(s, d.isoformat(), ep(d), *rest) for s, d, *rest in bars])

    def query(self, sql, format="json", strict=False, **_):
        self.sqls.append(sql)
        self.strict = strict
        if self.fail:
            raise self.fail
        if format != "parquet":
            cur = self.src.execute(sql)
            cols = [c[0] for c in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "q.parquet")
            self.src.execute(f"COPY ({sql}) TO '{path}' (FORMAT PARQUET)")
            with open(path, "rb") as fh:
                return fh.read()


def table(rows, columns="symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, volume DOUBLE", name="px", con=None):
    con = con or duckdb.connect()
    con.execute(f"CREATE TABLE {name}({columns})")
    insert_rows(con, name, rows)
    return con


def left(con, name="px", col="trade_epoch"):
    return [r[0] for r in con.execute(f"SELECT {col} FROM {name} ORDER BY symbol, {col}").fetchall()]


def tables(con):
    return {r[0] for r in con.execute("SELECT table_name FROM duckdb_tables()").fetchall()}


def block(rows, symbols, first="2012-03-01", last="2012-03-05", id="one"):
    return {"id": id, "first": first, "last": last, "rows": rows, "symbols": symbols}


D = [date(2012, 2, 29) + timedelta(days=n) for n in range(7)]   # 29 Feb to 6 Mar; the range below is 1 to 5 Mar
SPAN = rng("2012-03-01", "2012-03-05")


def a_covered_row_goes_and_is_listed():
    """T1, T2, T5: both ends are in, a bar late on the last UTC day too; the days either side and other lines stay."""
    con = table([("BAD", ep(d, h), 10.0, 5.0) for d, h in zip(D, (23, 0, 0, 0, 0, 23, 0))]
                + [("GOOD", ep(d), 10.0, 5.0) for d in D])
    with ranges(SPAN):
        same(kd.results_block(con), {}, "the block before anything is left out")
        kd.leave_out(con, "px", Client())
    same(left(con), [ep(D[0], 23), ep(D[6])] + [ep(d) for d in D], "rows left")
    same(kd.results_block(con), {"known_defects": [block("all", {"BAD": 5})]}, "the block")
    json.dumps(kd.results_block(con))


def days_are_utc_in_any_zone():
    """T3: an epoch, dateEpoch, DATE or TIMESTAMP column (with a zone or without) gives the same rows whatever DuckDB's session zone is."""
    cases = {"trade_epoch BIGINT": [ep(d) for d in D], "dateEpoch BIGINT": [ep(d) for d in D], "trade_date DATE": D,
             "trade_date TIMESTAMP": [datetime(d.year, d.month, d.day, 21) for d in D],
             "trade_date TIMESTAMPTZ": [datetime(d.year, d.month, d.day, 21, tzinfo=timezone.utc) for d in D]}
    for zone in ("UTC", "Pacific/Auckland", "America/Los_Angeles"):
        for column, days in cases.items():
            con = duckdb.connect()
            con.execute(f"SET TimeZone = '{zone}'")
            table([("BAD", d, 10.0) for d in days], f"symbol VARCHAR, {column}, adjClose DOUBLE", con=con)
            with ranges(SPAN):
                kd.leave_out(con, "px", Client())
            same(left(con, col=column.split()[0]), [days[0], days[6]], f"{column} at {zone}")
            same(kd.results_block(con), {"known_defects": [block("all", {"BAD": 5})]}, f"the block, {column} at {zone}")


VOLUMES = [0.0, 0.0, None, 7.0, 0.0, 7.0, None]     # covered days: 2 and 4 March traded


def untraded_rows_go_traded_rows_stay():
    """T4: zero or no volume, read from the table, or from the source when the table has no volume column."""
    bars = [("BAD", d, 10.0, 11.0, v) for d, v in zip(D, VOLUMES)] + [("GOOD", d, 10.0, 11.0, 0.0) for d in D]
    want = [ep(d) for d, v in zip(D, VOLUMES) if v or d in (D[0], D[6])] + [ep(d) for d in D]
    with ranges(rng("2012-03-01", "2012-03-05", rows="untraded")):
        client = Client(bars)
        con = table([(s, ep(d), a, v) for s, d, a, _, v in bars])
        kd.leave_out(con, "px", client)
        same((left(con), client.sqls), (want, []), "a table with volume")
        same(kd.results_block(con), {"known_defects": [block("untraded", {"BAD": 3})]}, "the block")

        bare = "symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE"
        con = table([(s, ep(d), a) for s, d, a, _, _ in bars], bare)
        kd.leave_out(con, "px", client)
        same((left(con), len(client.sqls)), (want, 1), "a table without volume, one question to the source")
        check("'BAD'" in client.sqls[0] and "GOOD" not in client.sqls[0], "it asks about the covered lines only")
        check(client.strict, "a lookup the plan's row cap cut must raise")
        same(kd.results_block(con), {"known_defects": [block("untraded", {"BAD": 3})]}, "the block, from the source")

        twice = Client([*bars, ("BAD", D[1], 12.0, 13.0, 9.0)])     # 1 March: one bar without volume, one that traded
        con = table([(s, ep(d), a) for s, d, a, _, _ in bars], bare)
        kd.leave_out(con, "px", twice)
        check(ep(D[1]) in left(con)[:5], "a day with a traded bar isn't untraded")

        con = table([(s, ep(d), a) for s, d, a, _, _ in bars], bare)
        try:
            kd.leave_out(con, "px", Client(bars, fail=RuntimeError("no answer")))
        except RuntimeError as e:
            same(str(e), "no answer", "the lookup's error")
        else:
            check(False, "a failed lookup must stop the run")
        same((len(left(con)), kd.results_block(con)), (14, {}), "nothing changes when the lookup fails")


def a_day_counts_once():
    """T6: two loads of the same rows, or two bars on one day, count one day; the record and the delete go together."""
    rows = [("BAD", ep(d), 10.0, 5.0) for d in D] + [("BAD", ep(D[2], 14), 10.0, 5.0)]
    con = table(rows)
    table(rows, name="py", con=con)
    with ranges(SPAN):
        kd.leave_out(con, "px", Client())
        kd.leave_out(con, "py", Client())
        kd.leave_out(con, "py", Client())
    same((len(left(con)), len(left(con, "py"))), (2, 2), "rows left in both tables")
    same(kd.results_block(con), {"known_defects": [block("all", {"BAD": 5})]}, "days, not rows")

    class NoDelete:
        """The connection, but a DELETE from px fails."""

        def __init__(self, con):
            self.con = con

        def __getattr__(self, name):
            return getattr(self.con, name)

        def execute(self, sql, *args):
            if sql.split()[:3] == ["DELETE", "FROM", "px"]:
                raise RuntimeError("disk full")
            return self.con.execute(sql, *args)

    con = table(rows)
    with ranges(SPAN):
        try:
            kd.leave_out(NoDelete(con), "px", Client())
        except RuntimeError as e:
            same(str(e), "disk full", "the delete's error")
        else:
            check(False, "the rows go through DELETE FROM px, and its failure must stop the run")
        same((len(left(con)), kd.results_block(con)), (8, {}), "a failed delete leaves no record")
        kd.leave_out(con, "px", Client())
    same((len(left(con)), kd.results_block(con)), (2, {"known_defects": [block("all", {"BAD": 5})]}), "the second try")


def nothing_covered_changes_nothing():
    """T7, T8: no write, no table, no lookup and an empty block; a table that isn't prices passes untouched."""
    with ranges(SPAN, rng("2012-03-01", "2012-03-05", rows="untraded")):
        client = Client()
        for rows, columns in (([("GOOD", ep(D[2]), 10.0)], "symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE"),
                              ([("BAD", ep(D[0]), 10.0)], "symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE"),
                              ([], "symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE"),
                              ([], "dummy INTEGER"),
                              ([("BAD", ep(D[2]))], "symbol VARCHAR, trade_epoch BIGINT"),
                              ([("BAD", 10.0)], "symbol VARCHAR, adjClose DOUBLE"),
                              ([(ep(D[2]), 10.0)], "trade_epoch BIGINT, adjClose DOUBLE")):
            con = table(rows, columns)
            kd.leave_out(con, "px", client)
            same((len(con.execute("SELECT * FROM px").fetchall()), tables(con), kd.results_block(con)),
                 (len(rows), {"px"}, {}), f"untouched: {columns}")
        same(client.sqls, [], "nothing asked of the source")


def the_first_range_takes_a_shared_row():
    """T8: a row two ranges cover is listed once, under the first; a quote in a symbol is only a character."""
    con = table([(s, ep(d), 10.0, 0.0) for s in ("BAD", "O'NE") for d in D])
    with ranges(rng("2012-03-03", "2012-03-04", rows="untraded", id="narrow"),
                rng("2012-03-01", "2012-03-05", symbols=("BAD", "O'NE"))):
        kd.leave_out(con, "px", Client())
    same(kd.results_block(con), {"known_defects": [block("untraded", {"BAD": 2}, "2012-03-03", "2012-03-04", "narrow"),
                                                   block("all", {"BAD": 3, "O'NE": 5})]}, "each row once")
    same(len(left(con)), 4, "rows left")


def rows_as_dicts():
    """leave_out_rows: the same rule for rows a topic reads as JSON; the record is optional."""
    days = [D[0].isoformat(), D[1].isoformat() + "T00:00:00", D[5], D[6]]
    rows = [{"symbol": s, "trade_date": d, "adjClose": 10.0, "n": n}
            for s in ("BAD", "GOOD") for n, d in enumerate(days)]
    with ranges(SPAN):
        con = duckdb.connect()
        kept = kd.leave_out_rows(rows, Client(), con)
        same([(r["symbol"], r["n"]) for r in kept], [("BAD", 0), ("BAD", 3)] + [("GOOD", n) for n in range(4)], "kept")
        same(kd.results_block(con), {"known_defects": [block("all", {"BAD": 2})]}, "the block")
        same(kd.leave_out_rows(rows, Client(), None), kept, "without a record")
        same([kd.leave_out_rows(some, Client(), con) for some in ([], rows[4:])], [[], rows[4:]], "as is")


def the_load_filters_first():
    """T9: query_parquet returns the rows left and its table holds no covered one; other tables are left alone."""
    bars = [(s, d, 10.0, 11.0, 5.0) for s in ("BAD", "GOOD") for d in D]
    sql = "SELECT symbol, dateEpoch AS trade_epoch, adjClose, close, volume FROM stock_eod"
    with ranges(SPAN):
        con = duckdb.connect()
        same(du.query_parquet(Client(bars), sql, con, "entry_px"), 9, "the count returned")
        same(left(con, "entry_px"), [ep(D[0]), ep(D[6])] + [ep(d) for d in D], "the table")
        same(kd.results_block(con), {"known_defects": [block("all", {"BAD": 5})]}, "the block")
        client = Client(bars)
        client.src.execute("ALTER TABLE stock_eod RENAME TO other_prices")
        con = duckdb.connect()
        same(du.query_parquet(client, sql.replace("stock_eod", "other_prices"), con, "px"), 14, "another source")
        same(kd.results_block(con), {}, "another source's block")

        class Broken(Client):
            def query(self, sql, format="json", **kw):
                if format == "parquet":
                    return super().query(sql, format, **kw)
                self.sqls.append(sql)
                raise RuntimeError("Corrupted parquet file: Invalid Input Error")

        client = Broken(bars)
        with ranges(rng("2012-03-01", "2012-03-05", rows="untraded")):
            try:
                du.query_parquet(client, sql.replace(", volume", ""), duckdb.connect(), "px")
            except RuntimeError:
                same(len(client.sqls), 2, "a failed lookup isn't a corrupted download: no second load")
            else:
                check(False, "a failed lookup must stop the load")


def a_last_price_is_never_a_covered_one():
    """T10: LtpExits takes the last bar before the range, and the days it left out are listed apart from the topic's."""
    e, x = date(2012, 1, 1), date(2012, 4, 1)
    days = [d for d in (date(2011, 12, 1) + timedelta(days=n) for n in range(95)) if d.weekday() < 5]   # to 4 March
    bars = [("BAD", d, 10.0 if d < D[1] else 80.0, 10.0, 100.0) for d in days]
    con = table([("BAD", ep(date(2012, 1, 2)), 10.0)], "symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE",
                "prices_cache")
    with ranges():
        got = du.LtpExits(Client(bars), con).fill(["BAD"], {"BAD": 10.0}, {}, e, x, offset_days=1)
        same(got, {"BAD": 80.0}, "without a range (else this test shows nothing)")
    with ranges(SPAN):
        got = du.LtpExits(Client(bars), con).fill(["BAD"], {"BAD": 10.0}, {}, e, x, offset_days=1)
        same(got, {"BAD": 10.0}, "with the range")
        same(kd.results_block(con), {"known_defects_ltp": [block("all", {"BAD": 2})]}, "the fill's list")
        kd.leave_out(table([("BAD", ep(D[1]), 80.0, 1.0)], name="own", con=con), "own", None)
        same(kd.results_block(con), {"known_defects": [block("all", {"BAD": 1})],
                                     "known_defects_ltp": [block("all", {"BAD": 1})]}, "a day both met is the topic's")

    # Every other day of the last week is wrong: the spike filter, run first, would take the good days between them.
    wrong = days[-5::2]
    bars = [("BAD", d, 80.0 if d in wrong else 10.0 + i / 100, 10.0, 0.0 if d in wrong else 100.0)
            for i, d in enumerate(days)]
    last = max(i for i, d in enumerate(days) if d not in wrong)
    with ranges(rng("2012-02-01", "2012-03-31", rows="untraded")):
        got = du.LtpExits(Client(bars), con).fill(["BAD"], {"BAD": 10.0}, {}, e, x, offset_days=1)
    same(got, {"BAD": 10.0 + last / 100}, "the last good bar, with wrong ones around it")

    # A data-checks topic's fill (traded_only) on a halted line: the window's one traded bar is the wrong one of 1 March.
    # Left in, it would be the fill, or would take the good bars without volume with it.
    halted = [("BAD", d, 80.0 if d == D[1] else 10.0, 10.0, 100.0 if d in (date(2012, 1, 2), D[1]) else 0.0)
              for d in days]
    with ranges(SPAN):
        got = du.LtpExits(Client(halted), con, traded_only=True).fill(["BAD"], {"BAD": 10.0}, {}, e, x, offset_days=1)
    same(got, {"BAD": 10.0}, "a traded-only fill")


def the_exit_mode_leaves_the_topics_list_alone():
    """graham-number holds HOME, whose exit bars are all covered: its drop run equals its both run without the ltp
    keys, as gate_ltp.py's stage-a asks, and only the both run lists the days its fill met."""
    import gate_ltp
    import test_screen_parity as sp
    mod = sp.load(sp.GN, modname="graham_exit_modes")
    src = sp.priced_source(sp.GN, mod)
    sp.add_bars(src, ["HOME"], [(date(2014, 9, 1) + timedelta(days=7 * n), 50.0) for n in range(40)])
    src.execute("CREATE TABLE IF NOT EXISTS delisted_companies(symbol VARCHAR, delistedDate DATE)")

    def run(mode, tmp):
        path = os.path.join(tmp, f"{mode}.json")
        sp.run_main(mod, sp.tdc.FakeClient(src), ["--exchange", "NYSE", "--exit-method", mode, "--output", path])
        with open(path) as f:
            return json.load(f)

    with ranges(rng("2014-11-01", "2015-08-31", symbols=("HOME",))), tempfile.TemporaryDirectory() as tmp:
        drop, both = run("drop", tmp), run("both", tmp)
    check([f["symbol"] for f in both["ltp"]["fills"]] == ["HOME"], "HOME's exit is filled (else this test shows nothing)")
    leg = {"topic": sp.GN, "pairs": [{"published_cagr_path": "portfolio.cagr", "ltp_block_path": "ltp"}]}
    same(gate_ltp.check_stage_a(leg, both, drop)[1], [], "stage-a's problems")
    check(drop["known_defects"] and "known_defects_ltp" not in drop, "the drop run lists its own days alone")
    check(both["known_defects_ltp"][0]["symbols"]["HOME"] > 0, "the both run lists the fill's days")


def low_vol_quality_leaves_the_rows_out_first():
    """Its prices, loaded without query_parquet, reach the spike filter with no covered row in them."""
    mod = load("low-vol-quality")

    class Prices(Client):
        def query(self, sql, **kw):
            return [{"symbol": "BAD", "exchange": "NYSE"}] if "FROM profile" in sql else super().query(sql, **kw)

    class Reached(Exception):
        pass

    def spike_filter(con, **_):
        raise Reached(left(con, "prices_cache"), kd.results_block(con))

    mod.query_parquet = mod.typed_if_empty = lambda *a, **k: 0     # its fundamentals play no part here
    mod.remove_price_oscillations = spike_filter
    client = Prices([(s, d, 10.0, 10.0, 5.0) for s in ("BAD", "GOOD") for d in D])
    with ranges(SPAN), redirect_stdout(io.StringIO()):
        try:
            mod.fetch_data_via_api(client, [], [date(2012, 2, 1), date(2012, 4, 1)],
                                   lag=SimpleNamespace(load=lambda *a, **k: None))
        except Reached as e:
            rows, listed = e.args
    same(rows, [ep(D[0]), ep(D[6])] + [ep(d) for d in D], "the prices the spike filter reads")
    same(listed, {"known_defects": [block("all", {"BAD": 5})]}, "the block")


def written_and_copied_lists_stay():
    """spinoff's summary and event-index-recon's comparison hold the lists they are given, and no key without one."""
    lists = {"known_defects": [block("all", {"BAD": 2})], "known_defects_ltp": [block("all", {"BAD": 1})]}
    spinoff, recon = load("spinoff"), load("event-index-recon")
    legs = iter(({"index": "A", "n_removals": 1, **lists}, {"index": "B", "n_removals": 1}))
    recon.run_index, recon.CetaResearch = lambda *a, **k: next(legs), lambda **k: None
    argv = sys.argv
    with tempfile.TemporaryDirectory() as tmp, redirect_stdout(io.StringIO()):
        for given in (lists, {}):
            spinoff.save_results([], {}, tmp, defects=given)
            with open(os.path.join(tmp, "summary_metrics.json")) as f:
                same(kd.copied(json.load(f)), given, "spinoff's summary")
        sys.argv = ["backtest.py", "--global", "--output", tmp]
        try:
            recon.main()
        finally:
            sys.argv = argv
        with open(os.path.join(tmp, "index_comparison.json")) as f:
            nodes = json.load(f)
    same({k: kd.copied(v) for k, v in nodes.items()}, {"A": lists, "B": {}}, "event-index-recon's comparison")


def graham_number_leaves_the_line_out():
    """T7, T11: a line whose early years are covered isn't bought in them, is bought after them, and the results file
    lists it; with no covered row the file is the same bytes as with no range at all."""
    import test_screen_parity as sp
    mod = sp.load(sp.GN, modname="graham_known_defects")
    src = sp.priced_source(sp.GN, mod)

    def run(*items):
        with ranges(*items), tempfile.TemporaryDirectory() as tmp:
            text = sp.results_json(mod, src, "NYSE", tmp)
        return text, json.loads(text)

    def names(period):   # the last of the ten names shown carries the dots of a cut list
        return period["holdings"].rstrip(".").split(",")

    def held(results):
        return {p["rebalance_date"][:4] for p in results["period_data"] if "HOME" in names(p)}

    none, before = run()
    same(held(before), {"2013", "2014", "2015", "2016"}, "years HOME is held with no range")
    check("known_defects" not in before, "no block with nothing left out")
    same(run(rng("2000-01-01", "2030-12-31", symbols=("NOT-HERE",)))[0], none, "the file with no covered row")
    _, after = run(rng("1970-01-01", "2014-06-30", symbols=("HOME",)))
    same(held(after), {"2015", "2016"}, "years HOME is held with its first two covered")
    same([(b["id"], b["last"], list(b["symbols"])) for b in after["known_defects"]], [("one", "2014-06-30", ["HOME"])],
         "the results file's block")
    check(all("COG" in names(p) for r in (before, after) for p in r["period_data"] if p["stocks_held"]),
          "the control line is held every year")


def run_window_topics_list_the_line():
    """The eight topics on window_backtest.run_leg share one report: deleveraging's file lists the line's days."""
    import test_screen_parity as sp
    mod = sp.load(sp.DELEV, modname="deleveraging_known_defects")
    src = sp.priced_source(sp.DELEV, mod)
    blocks = []
    for item in (rng("1970-01-01", "2014-06-30", symbols=("HOME",)), rng("1970-01-01", "2014-06-30")):
        with ranges(item), tempfile.TemporaryDirectory() as tmp:
            results = json.loads(sp.results_json(mod, src, "NYSE", tmp, ["--end-year", "2017"]))
            blocks.append(results.get("known_defects"))
    same([list(b["symbols"]) for b in blocks[0]], [["HOME"]], "deleveraging's block")
    same(blocks[1], None, "deleveraging's file with no covered row")


def load(topic):
    path = os.path.join(ROOT, topic, "backtest.py")
    spec = importlib.util.spec_from_file_location("kd_" + topic.replace("-", "_"), path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def event_index_recon_leaves_the_rows_out():
    """T12: neither of its price dictionaries holds a covered row, spike or not, and its results list the days."""
    mod = load("event-index-recon")
    days = [date(2019, 12, 2) + timedelta(days=n) for n in range(130)]
    prices = [{"symbol": s, "trade_date": d.isoformat(), "adjClose": 50.0, "close": 50.0, "volume": 5.0}
              for s in ("SPY", "BAD") for d in days]

    class Rows:
        def query(self, sql, **_):
            if "FROM stock_eod" in sql:
                return prices
            return [{"symbol": "BAD", "removedTicker": "BAD", "event_date": "2020-02-10", "reason": "Out"}]

    seen, jumps = [], mod.adjustment_jumps
    mod.adjustment_jumps = lambda adj, close, *a: (seen.append((adj, close)), jumps(adj, close, *a))[1]
    with ranges(rng("2020-01-10", "2020-01-12")), redirect_stdout(io.StringIO()):
        result = mod.run_index(Rows(), "sp500")
    for name, got in zip(("adjusted", "raw"), seen[0]):
        same(set(days) - set(got["BAD"]), {date(2020, 1, n) for n in (10, 11, 12)}, f"days out of the {name} prices")
        same(len(got["SPY"]), 130, f"the benchmark's {name} prices")
    same(result["known_defects"], [block("all", {"BAD": 3}, "2020-01-10", "2020-01-12")], "the results' block")
    with ranges(), redirect_stdout(io.StringIO()):
        check("known_defects" not in mod.run_index(Rows(), "sp500"), "no block with nothing left out")


def pairs_cointegration_leaves_the_rows_out():
    """T12: its price table, loaded without query_parquet, holds no covered row."""
    mod = load("pairs-cointegration")
    with ranges(SPAN), redirect_stdout(io.StringIO()):
        con = mod.fetch_all_prices(Client([(s, d, 10.0, 10.0, 5.0) for s in ("BAD", "GOOD") for d in D]),
                                   ["BAD", "GOOD"], "2012-01-01")
    same(left(con, "prices", "trade_date"), [D[0], D[6], *D], "its price table")
    same(kd.results_block(con), {"known_defects": [block("all", {"BAD": 5})]}, "the block")


def the_committed_ranges_load():
    """The generated file holds what known_defects reads, for stock_eod only."""
    check(kd.RANGES is known_defect_ranges.RANGES and kd.RANGES, "known_defects reads the generated file")
    for r in kd.RANGES:
        same(set(r), {"id", "table", "first", "last", "rows", "symbols"}, "a range's keys")
        first, last = date.fromisoformat(r["first"]), date.fromisoformat(r["last"])
        same((r["table"], first <= last, r["rows"] in ("all", "untraded")), ("fmp.stock_eod", True, True),
             f"{r['id']} {first}")
    con = table([(s, ep(d), 10.0, 100.0) for s in ("NX", "KO") for d in (date(2008, 4, 23), date(2008, 4, 24))])
    kd.leave_out(con, "px", Client())
    same(left(con), [ep(date(2008, 4, 23)), ep(date(2008, 4, 24)), ep(date(2008, 4, 24))], "NX starts on 24 April 2008")


TESTS = [a_covered_row_goes_and_is_listed, days_are_utc_in_any_zone, untraded_rows_go_traded_rows_stay,
         a_day_counts_once, nothing_covered_changes_nothing, the_first_range_takes_a_shared_row, rows_as_dicts,
         the_load_filters_first, a_last_price_is_never_a_covered_one,
         the_exit_mode_leaves_the_topics_list_alone, low_vol_quality_leaves_the_rows_out_first,
         written_and_copied_lists_stay, graham_number_leaves_the_line_out,
         run_window_topics_list_the_line, event_index_recon_leaves_the_rows_out,
         pairs_cointegration_leaves_the_rows_out, the_committed_ranges_load]


def main():
    for test in TESTS:
        test()
    print(f"test_known_defects: PASS ({len(TESTS)} scenarios)")


if __name__ == "__main__":
    main()
