#!/usr/bin/env python3
"""Offline check of scripts/same_bars_scan.py on synthetic legs (no network).

Ten annual rebalance windows. Every line's first window bar (the day after the rebalance date) has its own close
and volume, and every line carries the same bar on each rebalance date, which is outside the window. Leg one
(ur-3's blocks: class_stand_ins, four line starts, two line ends) holds these copies:
  AAA, BBB            the same first bar in 3 windows, no rule covers them: listed. BBB has a second bar on its
                      first window bar's date, with a lower adjClose and close: the higher one is kept;
  NEAR1, NEAR2        the same in 2 windows: under the 3, not listed;
  XYZ.BK, XYZ-R.BK    check N's NVDR twins, 4 windows: exempt;
  PPP.BK, QQQ-R.BK    an NVDR line beside another issuer's line, 3 windows: listed;
  PETR3.SA, PETR4.SA  class twins (one issuer), 3 windows: exempt on a leg that keys class twins;
  ABCE3.SA, ABCF3.SA  two SAO lines sharing three characters, not four, 3 windows: listed;
  ABCD, ABCDE         two lines off SAO sharing four characters, 3 windows: listed;
  ARZZ3.SA, AZZA3.SA  9 windows, all before AZZA3.SA's first own day: exempt;
  OLDL, NEWL          2 windows before NEWL's first own day and 3 after: listed;
  PRE1, PRE2          2 windows before PRE2's first own day and 2 after: exempt;
  STA0, STA1          3 windows, the first on STA1's first own day: listed;
  COG, CTRA           3 windows, all after COG's last own day: exempt;
  END0, END1          3 windows, the last on END1's last own day: listed;
  VOL1, VOL2          the same close in 3 windows on different volumes: not a match;
  DIME1, DIME2        the same volume in 3 windows, closes 12.31 and 12.32 (one at the dime): not a match;
  GAP1, GAP2          the same bar in 3 windows, 12 days after each rebalance date: outside the window, no match;
  DEAD1, DEAD2        the same close in 4 windows with no volume: not a match;
  SAME1, SAME2        one profile ISIN, 3 windows: exempt on a leg whose results say isin_dedup;
  DIF1, DIF2          two different ISINs, 3 windows: listed;
  NUL1, NUL2          no ISIN (NULL), 3 windows: listed;
  EMP1, EMP2          empty ISINs, 3 windows: listed.
Leg two (no universe_rules block, no isin_dedup) holds PETR3.SA and PETR4.SA's 3 windows and SAME1 and SAME2's,
both listed there, and LEG2A, which copies leg one's AAA: lines of two legs are never paired. Leg three holds only
the NVDR twins. A bars file whose rows carry no ISIN exempts nothing by ISIN and lists SAME1 and SAME2 on leg one.
main() exits 1 on legs one and two and 0 on leg three, and --fetch builds a bars file that gives the same records
from one stock_eod query on an in-memory warehouse (test_split_check's, with a profile table whose ISINs come
padded, in lower case, empty or twice for one line, as the vendor's can, and SAME2 with a second, higher ISIN, so
the fetch keys the lowest as the dedup does). Under a lowered limit the fetch goes in groups: every query at or
under it, each line in one, the groups' rows the one query's, and main's record the same. Every mutant of
same_bars_scan.py (each exemption and its scope, the one bar a day, the zero-volume rule, the volume match, the
cent, the 3, the window's first and last day, the ISIN's reading, the fetch's groups, the exit code) must trip a
check.

Usage:
    python scripts/test_same_bars_scan.py [repo root]
"""
import contextlib
import duckdb
import io
import json
import os
import sys
import tempfile
import types

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PATH = os.path.join(ROOT, "scripts", "same_bars_scan.py")
DU_PATH = os.path.join(ROOT, "data_utils.py")
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
from split_check import epoch, plus   # noqa: E402
from test_split_check import Warehouse, fake_cr_client   # noqa: E402

DATES = [f"{y}-07-01" for y in range(2015, 2025)]
LEG1 = ["AAA", "BBB", "NEAR1", "NEAR2", "XYZ.BK", "XYZ-R.BK", "PPP.BK", "QQQ-R.BK", "PETR3.SA", "PETR4.SA",
        "ABCE3.SA", "ABCF3.SA", "ABCD", "ABCDE", "ARZZ3.SA", "AZZA3.SA", "OLDL", "NEWL", "PRE1", "PRE2", "STA0",
        "STA1", "COG", "CTRA", "END0", "END1", "VOL1", "VOL2", "DIME1", "DIME2", "GAP1", "GAP2", "DEAD1", "DEAD2",
        "SAME1", "SAME2", "DIF1", "DIF2", "NUL1", "NUL2", "EMP1", "EMP2"]
LEG2 = ["PETR3.SA", "PETR4.SA", "SAME1", "SAME2", "LEG2A"]
LEG3 = ["XYZ.BK", "XYZ-R.BK"]
# line: (the line it copies, the windows it copies, as indexes into DATES)
COPIES = {"BBB": ("AAA", (0, 1, 2)), "NEAR2": ("NEAR1", (3, 4)), "XYZ-R.BK": ("XYZ.BK", (0, 1, 2, 3)),
          "QQQ-R.BK": ("PPP.BK", (0, 1, 2)), "PETR4.SA": ("PETR3.SA", (5, 6, 7)),
          "ABCF3.SA": ("ABCE3.SA", (6, 7, 8)), "ABCDE": ("ABCD", (3, 4, 5)),
          "AZZA3.SA": ("ARZZ3.SA", tuple(range(9))), "NEWL": ("OLDL", (1, 2, 5, 6, 7)),
          "PRE2": ("PRE1", (3, 4, 5, 6)), "STA1": ("STA0", (4, 5, 6)), "CTRA": ("COG", (7, 8, 9)),
          "END1": ("END0", (4, 5, 6)), "VOL2": ("VOL1", (0, 1, 2)), "DIME2": ("DIME1", (0, 1, 2)),
          "GAP2": ("GAP1", (0, 1, 2)), "DEAD2": ("DEAD1", (0, 1, 2, 3)), "LEG2A": ("AAA", (0, 1, 2)),
          "SAME2": ("SAME1", (2, 3, 4)), "DIF2": ("DIF1", (2, 3, 4)), "NUL2": ("NUL1", (5, 6, 7)),
          "EMP2": ("EMP1", (5, 6, 7))}
# each bars row's ISIN (None elsewhere), and the profile rows the fetch reads them from (normalised as the dedup does)
ISINS = {"SAME1": "ZZ0000000001", "SAME2": "ZZ0000000001", "DIF1": "ZZ0000000002", "DIF2": "ZZ0000000003",
         "EMP1": "", "EMP2": ""}
PROFILE = [("SAME1", "ZZ0000000001"), ("SAME1", None), ("SAME2", " zz0000000001 "), ("DIF1", "ZZ0000000002"),
           ("DIF2", "ZZ0000000003"), ("NUL1", None), ("EMP1", ""), ("EMP2", "   "), ("AAA", None),   # no NUL2 row
           ("SAME2", "ZZ0000000009")]   # a second ISIN above the shared one: the dedup keys a line's lowest
CLOSE_ONLY = {"VOL2"}   # copies its source's close on its own volume
CENT_APART = {"DIME1": 12.31, "DIME2": 12.32}   # their closes in DIME2's copied windows, on one volume
LATE_BARS = {"GAP1", "GAP2"}   # every bar after a rebalance date is 12 days or more after it
QUIET = {("DEAD1", w) for w in range(4)}   # no volume on DEAD1's first bar in windows 0 to 3, so DEAD2's either
DUPLICATES = [("BBB", ["2015-07-02", 0.5, 77, 0.4])]   # a second bar on BBB's first window bar's date
UR1 = {"version": "ur-3",
       "class_stand_ins": {"by_period": [{"rebalance_date": "2020-07-01", "symbols": ["PETR4.SA"]}]},
       "line_starts": {"lines": [{"symbol": "AZZA3.SA", "first_day": "2024-08-27"},
                                 {"symbol": "NEWL", "first_day": "2020-01-01"},
                                 {"symbol": "PRE2", "first_day": "2020-01-01"},
                                 {"symbol": "STA1", "first_day": "2019-07-02"}]},   # window 4's first bar
       "line_ends": {"lines": [{"symbol": "COG", "last_day": "2021-10-01"},
                               {"symbol": "END1", "last_day": "2021-07-02"}]}}   # window 6's first bar
LISTED1 = [("AAA", "BBB"), ("NEWL", "OLDL"), ("PPP.BK", "QQQ-R.BK"), ("ABCE3.SA", "ABCF3.SA"), ("ABCD", "ABCDE"),
           ("STA0", "STA1"), ("END0", "END1"), ("DIF1", "DIF2"), ("NUL1", "NUL2"), ("EMP1", "EMP2")]
EXEMPT1 = {("XYZ-R.BK", "XYZ.BK"): "check N twin", ("PETR3.SA", "PETR4.SA"): "class twin",
           ("ARZZ3.SA", "AZZA3.SA"): "line start or end", ("PRE1", "PRE2"): "line start or end",
           ("COG", "CTRA"): "line start or end"}
WANT = {   # leg: (pairs listed, {exempt pair: reason prefix})
    "LEG1": (sorted(LISTED1), {**EXEMPT1, ("SAME1", "SAME2"): "same ISIN"}),
    "LEG2": ([("PETR3.SA", "PETR4.SA"), ("SAME1", "SAME2")], {}),
    "LEG3": ([], {("XYZ-R.BK", "XYZ.BK"): "check N twin"}),
}
WANT_NO_ISIN = {**WANT, "LEG1": (sorted(LISTED1 + [("SAME1", "SAME2")]), EXEMPT1)}   # bars rows without an ISIN


def own_bar(line, w):
    i = (LEG1 + ["LEG2A"]).index(line)
    return round(1 + i * 1.13 + w * 0.07, 2), 1000 + 7 * i + w


def bars():
    """{symbol: [[date, close, volume, adjClose, isin], ...]} by row: per window the shared bar on the rebalance
    date, the first bar (a copy's equals its source's) and a later one, adjClose equal to the close, and the
    duplicates."""
    out = {}
    for line in LEG1 + ["LEG2A"]:
        src, wins = COPIES.get(line, (line, ()))
        first = 12 if line in LATE_BARS else 1
        rows = []
        for w, d in enumerate(DATES):
            c, v = own_bar(src if w in wins else line, w)
            if line in CLOSE_ONLY:
                v = own_bar(line, w)[1]
            if line in CENT_APART and w in COPIES["DIME2"][1]:
                c = CENT_APART[line]
            if (line, w) in QUIET or (src, w) in QUIET and w in wins:
                v = 0
            rows += [[d, 99.0, 5, 99.0], [plus(d, first), c, v, c], [plus(d, first + 2), c + 0.5, v + 1, c + 0.5]]
        out[line] = sorted(r + [ISINS.get(line)] for r in rows + [list(r) for s, r in DUPLICATES if s == line])
    return out


def leg(universe, lines, ur=None, isin_dedup=False):
    rows = [{"rebalance_date": d, "exit_date": plus(d, 365), "portfolio_return": 0.0, "spy_return": 0.0,
             "stocks_held": len(lines), "holdings": ",".join(lines)} for d in DATES]
    res = {"universe": universe, "frequency": "annual", "period_data": rows}
    if ur is not None:
        res["universe_rules"] = ur
    if isin_dedup:
        res["isin_dedup"] = True
    return res


LEGS = {"LEG1": leg("LEG1", LEG1, UR1, isin_dedup=True), "LEG2": leg("LEG2", LEG2), "LEG3": leg("LEG3", LEG3)}


class ProfileWarehouse(Warehouse):
    """test_split_check's warehouse with the vendor's profile table (symbol, isin) beside stock_eod."""

    def __init__(self, bar_file, profile=PROFILE):
        super().__init__([{"symbol": s, "date": d, "close": c, "adjClose": a, "volume": v}
                          for s, rows in bar_file.items() for d, c, v, a, *_ in rows])
        self.load("profile", (("symbol", "VARCHAR"), ("isin", "VARCHAR")), list(profile))


def pair_failures(mod, bar_file, want=WANT):
    out = []
    for name, res in LEGS.items():
        flagged, exempt = mod.pairs(res, bar_file)
        got = sorted(tuple(p["pair"]) for p in flagged)
        want_flag, want_ex = want[name]
        if got != want_flag:
            out.append(f"{name}: pairs listed {got}, want {want_flag}")
        got_ex = {tuple(p["pair"]): p["reason"] for p in exempt}
        if sorted(got_ex) != sorted(want_ex) or any(not got_ex[k].startswith(r) for k, r in want_ex.items()
                                                    if k in got_ex):
            out.append(f"{name}: exempt {got_ex}, want {want_ex}")
    return out


def run_main(mod, names, bar_path, fetch=None):
    """main() on the named legs' files, with --fetch through the fetch warehouse when one is given: (exit code, its
    JSON record)."""
    with fake_cr_client(fetch), tempfile.TemporaryDirectory() as tmp:
        files = []
        for n in names:
            files.append(os.path.join(tmp, f"{n}.json"))
            with open(files[-1], "w") as fh:
                json.dump(LEGS[n], fh)
        out = os.path.join(tmp, "out.json")
        args = files + ["--bars", bar_path, "--json", out] + (["--fetch"] if fetch is not None else [])
        with contextlib.redirect_stdout(io.StringIO()):
            code = mod.main(args)
        with open(out) as fh:
            return code, json.load(fh)


def unfiled(rec):
    """A main() record's legs without their file paths."""
    return {k: {f: v for f, v in x.items() if f != "file"} for k, x in rec.get("legs", {}).items()}


def main_failures(mod, bar_file):
    out = []
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "bars.json")
        with open(path, "w") as fh:
            json.dump(bar_file, fh)
        code, rec = run_main(mod, ["LEG1", "LEG2"], path)
        if code != 1 or sorted(rec.get("legs", {})) != ["LEG1", "LEG2"]:
            out.append(f"main on legs one and two: exit {code}, legs {sorted(rec.get('legs', {}))}; want 1")
        code, _ = run_main(mod, ["LEG3"], path)
        if code != 0:
            out.append(f"main on leg three: exit {code}, want 0")
        wh = ProfileWarehouse(bar_file)
        fetched_path = os.path.join(tmp, "fetched.json")
        code, rec2 = run_main(mod, ["LEG1", "LEG2"], fetched_path, fetch=wh)
        if len(wh.sqls) != 1:
            out.append(f"--fetch sent {len(wh.sqls)} queries, want 1")
        if code != 1 or not unfiled(rec) or unfiled(rec2) != unfiled(rec):
            out.append("--fetch's bars file gives another result than the bars it was built from")
        with open(fetched_path) as fh:
            fetched = json.load(fh)
        if any(d in DATES for rows in fetched.values() for d, *_ in rows):
            out.append("--fetch read bars on a rebalance date, outside the window")
        on = lambda rows: sorted(r for r in rows if r[0] == DUPLICATES[0][1][0])
        if on(fetched.get("BBB", [])) != on(bar_file["BBB"]):
            out.append("--fetch's bars file holds other BBB rows, or other adjClose, on its duplicated date")
        got = {s: sorted({r[4] for r in rows if r[4:] and r[4]}) for s, rows in fetched.items()}
        got = {s: i for s, i in got.items() if i}
        if got != {s: [i] for s, i in ISINS.items() if i}:
            out.append(f"--fetch's bars rows carry the ISINs {got}, want {ISINS} with empty ones as null")
        if any(len({tuple(r[:4]) for r in rows}) != len(rows) for rows in fetched.values()):
            out.append("--fetch's bars file holds a bar twice (a line's two profile rows fanned it out)")
    try:
        mod.fetch_sql([leg("BAD", ["BAD;X"])])
        out.append("a symbol holding a semicolon reached the SQL")
    except ValueError:
        pass
    if mod.fetch_sql([leg("CASH", [])]):
        out.append("a leg holding no line (all cash) sent a fetch query")
    return out


def no_isin_failures(mod, bar_file):
    """A bars file written before rows carried an ISIN: it loads, and exempts nothing by ISIN."""
    old = {s: [r[:4] for r in rows] for s, rows in bar_file.items()}
    return [f"a bars file without ISINs: {x}" for x in pair_failures(mod, old, WANT_NO_ISIN)]


def chunk_failures(mod, bar_file):
    """--fetch's queries under a limit, from the longest one-line query to the one query's length: every query at
    or under it, each line in one, the queries' rows the one query's; a limit under one line's query refused; and
    main, its MAX_SQL lowered, sending one query a group and writing the same record."""
    out, names = [], ["LEG1", "LEG2"]
    legs, wh = [LEGS[n] for n in names], ProfileWarehouse(bar_file)
    lines = sorted({s for res in legs for s in mod.held_lines(res)})
    canon = lambda qs: sorted(json.dumps(r, sort_keys=True, default=str) for q in qs for r in wh.query(q))
    one = mod.fetch_sql(legs)
    lone, top = max(len(mod.fetch_sql([leg("ONE", [s])])[0]) for s in lines), len(one[0])
    mid, n = (lone + top) // 2, len(lines)
    for limit, least, most in ((lone, 3, n), (mid, 2, n), (top - 1, 2, n), (top, 1, 1)):
        qs = mod.fetch_sql(legs, limit)
        if not least <= len(qs) <= most:
            out.append(f"{len(qs)} fetch queries under a {limit}-character limit (one query: {top})")
        if any(len(q) > limit for q in qs) or any(sum(f"'{s}'" in q for q in qs) != 1 for s in lines):
            out.append(f"a fetch query over the {limit}-character limit, or a line in two queries or none")
        if canon(qs) != canon(one):
            out.append(f"the fetch queries' rows under a {limit}-character limit aren't the one query's")
    try:
        mod.fetch_sql(legs, lone - 1)
        out.append("a line whose query alone passes the limit reached a fetch query")
    except ValueError:
        pass
    keep = mod.MAX_SQL
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "bars.json")
        with open(path, "w") as fh:
            json.dump(bar_file, fh)
        try:
            mod.MAX_SQL = mid
            small = ProfileWarehouse(bar_file)
            code, rec = run_main(mod, names, os.path.join(tmp, "fetched.json"), fetch=small)
        finally:
            mod.MAX_SQL = keep
        if len(small.sqls) != len(mod.fetch_sql(legs, mid)) or unfiled(rec) != unfiled(run_main(mod, names, path)[1]):
            out.append(f"main with MAX_SQL at {mid}: {len(small.sqls)} queries, or another record than the bars'")
    return out


def dc_same_bars_failures(du_mod, bar_file):
    """DataChecks.same_bars on an in-memory DuckDB prices_cache and isin_map: catches the exact unexplained pairs
    of LEG1 and LEG2, returns None on LEG3 (exempt only), uncapped mode, and an all-cash leg; respects ur's
    starts/ends/class_twins, isin_dedup, duplicate same-date bars, zero/NULL/NaN bars, offset_days=0 vs 1,
    holdings_full, and real tickers named CASH."""
    out = []
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE, "
                "volume DOUBLE)")
    con.execute("CREATE TABLE isin_map(symbol VARCHAR, isin VARCHAR)")
    rows = [(s, epoch(d), a, c, v) for s, rs in bar_file.items() for d, c, v, a, *_ in rs]
    rows += [
        ("CASH", epoch(plus(DATES[0], 1)), 21.0, 21.0, 5000.0),
        ("CASH", epoch(plus(DATES[1], 1)), 22.0, 22.0, 5100.0),
        ("CASH", epoch(plus(DATES[2], 1)), 23.0, 23.0, 5200.0),
        ("CASH2", epoch(plus(DATES[0], 1)), 21.0, 21.0, 5000.0),
        ("CASH2", epoch(plus(DATES[1], 1)), 22.0, 22.0, 5100.0),
        ("CASH2", epoch(plus(DATES[2], 1)), 23.0, 23.0, 5200.0),
        ("NAN1", epoch(plus(DATES[0], 1)), 10.0, float("nan"), 100.0),
        ("NAN2", epoch(plus(DATES[0], 1)), 10.0, None, None),
        ("NAN1", epoch(plus(DATES[1], 1)), 10.0, 10.0, float("nan")),
        ("NAN2", epoch(plus(DATES[1], 1)), 10.0, 10.0, float("inf")),
    ]
    con.executemany("INSERT INTO prices_cache VALUES (?, ?, ?, ?, ?)", rows)
    con.executemany("INSERT INTO isin_map VALUES (?, ?)", PROFILE)
    ur = du_mod.UniverseRules({
        **du_mod.UNIVERSE_RULES_V3,
        "line_starts": tuple((x["symbol"], x["first_day"], "t") for x in UR1["line_starts"]["lines"]),
        "line_ends": tuple((x["symbol"], x["last_day"], "t") for x in UR1["line_ends"]["lines"]),
    })
    ur.starts = {x["symbol"]: (x["first_day"], "t") for x in UR1["line_starts"]["lines"]}
    ur.ends = {x["symbol"]: (x["last_day"], "t") for x in UR1["line_ends"]["lines"]}
    dc = du_mod.DataChecks("on", du_mod.DATA_CHECKS_V3)
    got1 = dc.same_bars(con, LEGS["LEG1"]["period_data"], ur=ur, offset_days=1, isin_dedup=True)
    pairs1 = sorted(tuple(p["pair"]) for p in (got1 or {}).get("pairs", []))
    if (got1 or {}).get("min_windows") != 3 or pairs1 != sorted(LISTED1):
        out.append(f"dc.same_bars LEG1: {pairs1}, want {sorted(LISTED1)}")
    got1_no_isin = dc.same_bars(con, LEGS["LEG1"]["period_data"], ur=ur, offset_days=1, isin_dedup=False)
    pairs1_no_isin = sorted(tuple(p["pair"]) for p in (got1_no_isin or {}).get("pairs", []))
    if pairs1_no_isin != sorted(LISTED1 + [("SAME1", "SAME2")]):
        out.append(f"dc.same_bars LEG1 without isin_dedup: {pairs1_no_isin}")
    got2 = dc.same_bars(con, LEGS["LEG2"]["period_data"], ur=None, offset_days=1, isin_dedup=False)
    pairs2 = sorted(tuple(p["pair"]) for p in (got2 or {}).get("pairs", []))
    if pairs2 != [("PETR3.SA", "PETR4.SA"), ("SAME1", "SAME2")]:
        out.append(f"dc.same_bars LEG2: {pairs2}")
    if dc.same_bars(con, LEGS["LEG3"]["period_data"], ur=ur, offset_days=1, isin_dedup=True) is not None:
        out.append("dc.same_bars LEG3 (exempt only) must return None")
    unc = du_mod.DataChecks("uncapped", du_mod.DATA_CHECKS_V3)
    if unc.same_bars(con, LEGS["LEG1"]["period_data"], ur=ur, offset_days=1, isin_dedup=True) is not None:
        out.append("dc.same_bars uncapped must return None")
    cash_only = [{"rebalance_date": d, "exit_date": plus(d, 365), "stocks_held": 0, "holdings": "CASH (0 passed)"}
                 for d in DATES]
    if dc.same_bars(con, cash_only, ur=ur, offset_days=1, isin_dedup=True) is not None:
        out.append("dc.same_bars on an all-cash leg must return None")
    # real ticker CASH paired with CASH2, plus NAN1/NAN2 skipped cleanly
    cash_ticker = [{"rebalance_date": d, "exit_date": plus(d, 365), "stocks_held": 4,
                    "holdings": "CASH,CASH2,NAN1,NAN2"} for d in DATES]
    got_cash = dc.same_bars(con, cash_ticker, ur=None, offset_days=1, isin_dedup=True)
    if sorted(tuple(p["pair"]) for p in (got_cash or {}).get("pairs", [])) != [("CASH", "CASH2")]:
        out.append(f"dc.same_bars real ticker CASH: {got_cash}")
    # holdings_full-only line beside holdings string
    hf_rows = [{"rebalance_date": d, "exit_date": plus(d, 365), "stocks_held": 2, "holdings": "AAA",
                "holdings_full": [{"symbol": "AAA"}, {"symbol": "BBB"}]} for d in DATES]
    got_hf = dc.same_bars(con, hf_rows, ur=None, offset_days=1, isin_dedup=True)
    if sorted(tuple(p["pair"]) for p in (got_hf or {}).get("pairs", [])) != [("AAA", "BBB")]:
        out.append(f"dc.same_bars holdings_full: {got_hf}")
    # offset_days=0 reads the rebalance date itself, where every line shares the synthetic bar (99.0, 5)
    got_off0 = dc.same_bars(con, leg("OFF0", ["NEAR1", "NEAR2"])["period_data"], ur=None, offset_days=0,
                            isin_dedup=False)
    if sorted(tuple(p["pair"]) for p in (got_off0 or {}).get("pairs", [])) != [("NEAR1", "NEAR2")]:
        out.append(f"dc.same_bars offset_days=0: {got_off0}")
    if dc.same_bars(con, leg("OFF1", ["NEAR1", "NEAR2"])["period_data"], ur=None, offset_days=1,
                    isin_dedup=False) is not None:
        out.append("dc.same_bars offset_days=1 must not read the rebalance date's bar")
    # Live sec_key table (after mark_nvdr_twins / mark_class_twins): unlinked NVDR or SAO lines with conflicting
    # ISINs must NOT be exempted by ticker name, while genuinely linked twins and same-ISIN pairs are exempted.
    con2 = duckdb.connect(":memory:")
    con2.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE, "
                 "volume DOUBLE)")
    con2.execute("CREATE TABLE isin_map(symbol VARCHAR, isin VARCHAR, isActivelyTrading BOOLEAN, home_ccy BOOLEAN)")
    sec_rows = []
    for w, d in enumerate(DATES[:4]):
        ep_d = epoch(plus(d, 1))
        for pair, base_px, base_vol in (
                (("NVOK.BK", "NVOK-R.BK"), 20.0, 2000.0),         # valid NVDR twin: linked by mark_nvdr_twins
                (("NVBAD.BK", "NVBAD-R.BK"), 30.0, 3000.0),       # conflicting ISIN: NOT linked by check N
                (("BRAA3.SA", "BRAA4.SA"), 40.0, 4000.0),         # valid SAO class twin (NULL ISIN -> sec_key=BRAA3.SA)
                (("BADD3.SA", "BADD4.SA"), 50.0, 5000.0)):        # conflicting SAO ISIN issuers: NOT linked
            for s in pair:
                sec_rows.append((s, ep_d, base_px + w, base_px + w, base_vol + w))
    con2.executemany("INSERT INTO prices_cache VALUES (?, ?, ?, ?, ?)", sec_rows)
    con2.executemany("INSERT INTO isin_map VALUES (?, ?, TRUE, TRUE)", [
        ("NVOK.BK", "TH0001010000"), ("NVOK-R.BK", "TH0001010R00"),
        ("NVBAD.BK", "TH0002010000"), ("NVBAD-R.BK", "TH9999010R00"),
        ("BRAA3.SA", None), ("BRAA4.SA", None),
        ("BADD3.SA", "BRAAAAACNOR1"), ("BADD4.SA", "BRBBBBACNPR2"),
    ])
    du_mod.mark_nvdr_twins(con2)
    du_mod.mark_class_twins(con2)
    sec_leg = leg("SEC", ["NVOK.BK", "NVOK-R.BK", "NVBAD.BK", "NVBAD-R.BK",
                          "BRAA3.SA", "BRAA4.SA", "BADD3.SA", "BADD4.SA"])["period_data"]
    got_sec = dc.same_bars(con2, sec_leg, ur=ur, offset_days=1, isin_dedup=True)
    pairs_sec = sorted(tuple(p["pair"]) for p in (got_sec or {}).get("pairs", []))
    want_sec = [("BADD3.SA", "BADD4.SA"), ("NVBAD-R.BK", "NVBAD.BK")]
    if pairs_sec != want_sec:
        out.append(f"dc.same_bars with live sec_key: {pairs_sec}, want {want_sec}")
    con2.close()
    con.close()
    return out


def _load_du(du_src):
    du_mod = types.ModuleType("data_utils")
    du_mod.__file__ = DU_PATH
    exec(compile(du_src, DU_PATH, "exec"), du_mod.__dict__)
    return du_mod


def failures(src, du_src):
    try:
        du_mod = _load_du(du_src)
        keep = sys.modules.get("data_utils")
        sys.modules["data_utils"] = du_mod
        try:
            mod = types.ModuleType("same_bars_scan_under_test")
            mod.__file__ = PATH
            exec(compile(src, PATH, "exec"), mod.__dict__)
        finally:
            if keep is None:
                sys.modules.pop("data_utils", None)
            else:
                sys.modules["data_utils"] = keep
    except Exception as e:
        return [f"error: {type(e).__name__}: {e}"]
    out, bar_file = [], bars()
    for check in (pair_failures, main_failures, no_isin_failures, chunk_failures):
        try:
            out += check(mod, bar_file)
        except Exception as e:   # reported as an error: main() does not count it as a caught mutant
            out.append(f"error: {check.__name__}: {type(e).__name__}: {e}")
    try:
        out += dc_same_bars_failures(du_mod, bar_file)
    except Exception as e:
        out.append(f"error: dc_same_bars_failures: {type(e).__name__}: {e}")
    return out


# name: (target, [(old, new), ...]); target is "du" (data_utils.py) or "scan" (same_bars_scan.py);
# every `old` occurs once and only once in its target source
MUTANTS = {
    "no check N exemption": ("du", [('return "check N twin"', "return None")]),
    "an NVDR line exempt beside any .BK line": ("du", [('y == x[:-len("-R.BK")] + ".BK"', 'y.endswith(".BK")')]),
    "no class-twin exemption": ("du", [("if class_twins and", "if False and")]),
    "class twins exempt on a leg that doesn't key them": ("du", [("if class_twins and", "if True and")]),
    "class twins on any exchange": ("du", [('return symbol[:4] if symbol.endswith(".SA") else None',
                                            "return symbol[:4]")]),
    "a three-character issuer key": ("du", [('return symbol[:4] if symbol.endswith(".SA") else None',
                                             'return symbol[:3] if symbol.endswith(".SA") else None')]),
    "line starts ignored": ("du", [('starts.get(x, "") <= dx', '"" <= dx')]),
    "a line start exempts every window": ("du", [('starts.get(x, "") <= dx', 'x not in starts and "" <= dx')]),
    "a match on a line start's first own day not counted": ("du", [('starts.get(x, "") <= dx',
                                                                    'starts.get(x, "") < dx')]),
    "line ends ignored": ("du", [('dx <= ends.get(x, "9999-12-31")', 'dx <= "9999-12-31"')]),
    "a match on a line end's last own day not counted": ("du", [('dx <= ends.get(x, "9999-12-31")',
                                                                 'dx < ends.get(x, "9999-12-31")')]),
    "one own window lists a pair": ("du", [("elif len(own) < min_windows:", "elif not own:")]),
    "every bar row kept": ("scan", [("in one_per_day(", "in list(")]),
    "zero-volume windows compared": ("scan", [("if b is not None and b[2]:", "if b is not None:")]),
    "volume not compared": ("du", [("same[(cents, vol)].append(s)", "same[cents].append(s)")]),
    "closes compared to the dime": ("scan", [("round(float(b[1]) * 100)", "round(float(b[1]) * 10)")]),
    "two windows list a pair": ("du", [("SAME_BARS_MIN_WINDOWS = 3", "SAME_BARS_MIN_WINDOWS = 2")]),
    "four windows needed": ("du", [("SAME_BARS_MIN_WINDOWS = 3", "SAME_BARS_MIN_WINDOWS = 4")]),
    "the rebalance date's bar read as the window's first": ("scan", [("d < b[0] <= hi", "d <= b[0] <= hi")]),
    "the first window bar with no 11-day bound": ("scan", [("if d < b[0] <= hi), None)", "if d < b[0]), None)")]),
    "exit 0 with a pair left": ("scan", [("return 1 if left else 0", "return 0")]),
    "no same-ISIN exemption": ("du", [("if isin.get(a) and isin.get(a) == isin.get(b):", "if False:")]),
    "same-ISIN pairs exempt on a leg without the dedup": ("scan", [('res.get("isin_dedup") is True', "True")]),
    "lines with no ISIN pair": ("du", [("isin.get(a) and isin.get(a) == isin.get(b)",
                                        "isin.get(a) == isin.get(b)")]),
    "two ISINs exempt a pair": ("du", [("isin.get(a) and isin.get(a) == isin.get(b)",
                                        "isin.get(a) and isin.get(b)")]),
    "the ISIN read raw": ("scan", [("MIN(NULLIF(UPPER(TRIM(isin)), ''))", "MIN(isin)")]),
    "a line's highest ISIN read, not its lowest as the dedup": ("scan", [("MIN(NULLIF(UPPER(TRIM(isin)), ''))",
                                                                         "MAX(NULLIF(UPPER(TRIM(isin)), ''))")]),
    "the last fetch group dropped": ("scan", [("build, max_len or MAX_SQL)]", "build, max_len or MAX_SQL)[:-1]]")]),
    "the fetch's limit not passed": ("scan", [("max_len or MAX_SQL)", "MAX_SQL)")]),
    "main sends the first fetch query only": ("scan", [("for sql in fetch_sql([res for _, res in legs]):",
                                                        "for sql in fetch_sql([res for _, res in legs])[:1]:")]),
    "dc.same_bars runs in uncapped mode": ("du", [("if not self.on or not results:", "if not results:")]),
    "dc.same_bars ignores isin_dedup": ("du", [("if isin_dedup:", "if False:")]),
    "dc.same_bars compares zero-volume bars": ("du", [("math.isfinite(vf) and vf > 0:", "math.isfinite(vf):")]),
    "dc.same_bars drops holdings_full": ("du", [('held |= {h.get("symbol") for h in p.get("holdings_full") or [] if h.get("symbol")}',
                                                 "pass")]),
    "dc.same_bars strips real CASH ticker": ("du", [('.startswith("CASH (")', '.startswith("CASH")')]),
    "dc.same_bars ignores live sec_key": ("du", [('if "sec_key" in cols:', "if False:")]),
}


def main():
    if not os.path.exists(PATH):
        print(f"test_same_bars_scan: FAIL ({PATH} does not exist)")
        sys.exit(1)
    with open(PATH) as fh:
        src = fh.read()
    with open(DU_PATH) as fh:
        du_src = fh.read()
    base = failures(src, du_src)
    if base:
        print("test_same_bars_scan: FAIL")
        for f in base:
            print("  ", f)
        sys.exit(1)
    survived, broken = [], []
    for name, (target, edits) in MUTANTS.items():
        m_scan, m_du = src, du_src
        for old, new in edits:
            base_text = du_src if target == "du" else src
            if base_text.count(old) != 1:
                print(f"test_same_bars_scan: FAIL (mutant anchor not unique in {target}: {name})")
                sys.exit(1)
            if target == "du":
                m_du = m_du.replace(old, new)
            else:
                m_scan = m_scan.replace(old, new)
        got = failures(m_scan, m_du)
        if not got:
            survived.append(name)
        elif all(f.startswith("error:") for f in got):
            broken.append((name, got))
    if survived or broken:
        print("test_same_bars_scan: FAIL (mutants survived:", survived, "; mutants that only raised:", broken, ")")
        sys.exit(1)
    print(f"test_same_bars_scan: PASS ({len(LEGS)} legs, {len(COPIES)} copied lines, {len(DATES)} windows; "
          f"main's exit codes, --fetch and its groups, a bars file without ISINs, DataChecks.same_bars; "
          f"{len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
