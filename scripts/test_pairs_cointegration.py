#!/usr/bin/env python3
"""pairs-screening's line rules and pairs-cointegration's Engle-Granger test.

  1 LINES     the screen pairs operating companies' shares only: a fund, an ETF, a note, a shell and a business
              development company leave, a line whose profile has no description stays, a fund never stands for the
              company it shares a CIK with, a bank that advises such companies stays, and --universe counts the lines
              left. A line whose adjusted close moves by a factor of 1.8 or more in one day, up or down, is in the
              count and in no pair.
  2 SUMMARY   a --global run with --output writes the pairs and screening_summary.json beside them, and one that
              finds no pair or whose query fails writes neither. Every query refuses a cut result.
  3 TEST      a pair passes on the Engle-Granger 5% critical value (two series, a constant), not the plain ADF one,
              with a half-life of 5 to 120 days, on the regression of A on B, and two lines with one price series, or
              nearly one, have no result. A failed price query stops the run with the old file untouched, and a run
              with no passing pair writes a file with no rows.
  4 FILES     the committed pairs hold no fund-pattern ticker, each committed cointegrated pair is a candidate that
              beats its critical value, and the READMEs give the files' counts.

Every mutant must fail a check. Offline. Run from the repo root: python3 scripts/test_pairs_cointegration.py
"""
import contextlib
import csv
import io
import json
import os
import re
import sys
import tempfile
import types
import warnings
from collections import Counter
from datetime import date, timedelta
from unittest.mock import patch

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb
import numpy as np

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
from bulk_rows import insert_rows  # noqa: E402

SCREEN = os.path.join(ROOT, "pairs-screening", "screen.py")
BACKTEST = os.path.join(ROOT, "pairs-cointegration", "backtest.py")
SECTOR = "Financial Services"
DAYS = 300
FIRST = date(2024, 1, 2)

# symbol: (industry, company name, description, isFund, isEtf, cik, sector)
BANK = "Banks - Regional"
PROFILES = {
    "ORDA": (BANK, "Ordinary A Bancorp", "A bank holding company.", False, False, "1", SECTOR),
    "ORDB": (BANK, "Ordinary B Bancorp", None, None, None, "2", SECTOR),
    "FNDAX": ("Asset Management", "Balanced A", "Invests in stocks.", True, False, "3", SECTOR),
    "FNDB": ("Asset Management", "Balanced B", "Invests in stocks.", False, True, "4", SECTOR),
    "NOTE": (BANK, "Ordinary C 6.5% Notes due 2031", "A bank.", False, False, "5", SECTOR),
    "SHEL": ("Shell Companies", "Blank Check One", "Intends to merge.", False, False, "6", SECTOR),
    "BDCO": ("Asset Management", "Lending Partners", "It is a Business Development Company that lends.", False,
             False, "7", SECTOR),
    # ORDCC's fund line has the shorter symbol, so it would stand for the company if funds counted
    "ORDCC": (BANK, "Ordinary D Bancorp", "A bank that advises business development companies.", False, False, "8",
              SECTOR),
    "ORD": ("Asset Management", "Ordinary D Fund", "Invests.", True, False, "8", SECTOR),
    # alone in another sector: counted in the universe, in no pair
    "UTIL": ("Regulated Electric", "Ordinary Power", "A utility.", False, False, "9", "Utilities"),
    # unadjusted reverse splits (1:10 and 1:2) on one day on two lines, a 2:1 split on another two, and a real 1.5x
    # day on a last two
    **{s: (BANK, f"{s} Bancorp", "A bank.", False, False, f"1{i}", SECTOR)
       for i, s in enumerate(("REVA", "REVB", "FWDA", "FWDB", "RLA", "RLB"))},
}
JUMPS = {"REVA": 10.0, "REVB": 2.0, "FWDA": 0.5, "FWDB": 0.5, "RLA": 1.5, "RLB": 1.5}
PLAIN = ["ORDA", "ORDB", "ORDCC"]
PAIRS = [("ORDA", "ORDB"), ("ORDA", "ORDCC"), ("ORDB", "ORDCC"), ("RLA", "RLB")]
IN_SECTOR = len(PLAIN) + len(JUMPS)


class Client:
    """The warehouse tables the screen reads, over made-up lines whose returns share one factor."""

    def __init__(self, profiles=PROFILES, fail_on=None):
        self.fail_on, self.kwargs = fail_on, []
        c = self.con = duckdb.connect()
        c.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR, sector VARCHAR, industry VARCHAR,"
                  " country VARCHAR, currency VARCHAR, isin VARCHAR, cik VARCHAR, companyName VARCHAR, description VARCHAR,"
                  " isActivelyTrading BOOLEAN, isEtf BOOLEAN, isFund BOOLEAN, isAdr BOOLEAN, fetchedAtEpoch BIGINT)")
        c.execute("CREATE TABLE key_metrics(symbol VARCHAR, marketCap DOUBLE, date VARCHAR, period VARCHAR)")
        c.execute("CREATE TABLE stock_eod(symbol VARCHAR, date VARCHAR, close DOUBLE, adjClose DOUBLE, volume DOUBLE)")
        c.execute("CREATE TABLE forex_prices_daily(symbol VARCHAR, dateEpoch BIGINT, close DOUBLE)")
        insert_rows(c, "profile", [(s, "NYSE", sec, ind, "US", "USD", f"US{s}", cik, name, text, True, etf, fund, False, 9)
                                   for s, (ind, name, text, fund, etf, cik, sec) in profiles.items()])
        insert_rows(c, "key_metrics", [(s, 2e9, "2025-12-31", "FY") for s in profiles])
        rng = np.random.RandomState(7)
        factor = rng.normal(0, 0.02, DAYS)
        rows = []
        for s in profiles:
            prices = 50 * np.cumprod(1 + factor + rng.normal(0, 0.004, DAYS))
            prices[150:] *= JUMPS.get(s, 1.0)
            rows += [(s, str(FIRST + timedelta(days=i)), float(p), float(p), 1e6) for i, p in enumerate(prices)]
        insert_rows(c, "stock_eod", rows)

    def query(self, sql, **kw):
        self.kwargs.append(kw)
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError("out of memory")
        cur = self.con.execute(sql)
        return [dict(zip([d[0] for d in cur.description], r)) for r in cur.fetchall()]


def load(path, src=None):
    mod = types.ModuleType(os.path.basename(path)[:-3] + "_under_test")
    mod.__file__ = path
    if src is None:
        with open(path) as fh:
            src = fh.read()
    exec(compile(src, path, "exec"), mod.__dict__)
    return mod


def run(mod, client, *argv):
    """The screen's own main over client: (stdout, the error it raised or None)."""
    out, error = io.StringIO(), None
    with patch.object(mod, "CetaResearch", lambda **kw: client), patch.object(sys, "argv", ["screen.py", *argv]), \
            contextlib.redirect_stdout(out):
        try:
            mod.main()
        except (Exception, SystemExit) as e:  # noqa: BLE001
            error = e
    return out.getvalue(), error


def rows_of(path):
    with open(path, newline="") as fh:
        return list(csv.DictReader(fh))


# 1, 2 -------------------------------------------------------------------------------------------------

def screen_failures(src=None):
    mod = load(SCREEN, src)
    with tempfile.TemporaryDirectory() as tmp:
        out = os.path.join(tmp, "candidate_pairs.csv")
        summary_path = os.path.join(tmp, "screening_summary.json")
        client = Client()
        text, error = run(mod, client, "--global", "--output", out)
        if error is not None:
            yield f"SUMMARY: the --global run stopped: {type(error).__name__}: {error}"
            return
        got = sorted((r["symbol_a"], r["symbol_b"]) for r in rows_of(out))
        if got != PAIRS:
            yield f"LINES: pairs {got}, want {PAIRS}"
        if not all(kw.get("strict") is True and kw.get("memory_mb") == 16384 for kw in client.kwargs):
            yield "SUMMARY: a pair query runs on the plan's default memory or takes a cut result"
        if not os.path.exists(summary_path):
            yield "SUMMARY: no screening_summary.json beside the pairs"
            return
        with open(summary_path) as fh:
            s = json.load(fh)
        want = {"total_pairs": 4, "same_industry_pairs": 4, "cross_industry_pairs": 0, "universe_size": IN_SECTOR + 1,
                "same_sector_pairs": IN_SECTOR * (IN_SECTOR - 1) // 2, "min_correlation_threshold": 0.8,
                "max_mktcap_ratio": 5.0, "min_common_days": 252, "screen_rules": "ur-7", "prices_from": str(FIRST),
                "prices_to": str(FIRST + timedelta(days=DAYS - 1))}
        wrong = {k: s.get(k) for k, v in want.items() if s.get(k) != v}
        if wrong:
            yield f"SUMMARY: {wrong}, want {({k: want[k] for k in wrong})}"
        sectors = [(r["sector"], r["pair_count"], r["same_industry_count"]) for r in s.get("sector_breakdown", [])]
        if sectors != [(SECTOR, 4, 4)]:
            yield f"SUMMARY: sectors {sectors}"
        if not re.fullmatch(r"\d{4}-\d\d-\d\d", str(s.get("run_date"))):
            yield f"SUMMARY: run_date {s.get('run_date')!r}"

    text, error = run(mod, Client(), "--universe")
    if error is not None or not re.search(rf"{SECTOR}\s+{IN_SECTOR}\b", text) \
            or not re.search(rf"TOTAL\s+{IN_SECTOR + 1}\b", text):
        yield f"LINES: --universe doesn't count the {IN_SECTOR} bank lines and the utility: {error} {text[:300]!r}"
    lone = {s: PROFILES[s] for s in ("ORDA", "UTIL")}
    for what, client, stops in (("no pair", Client(lone), False),
                                ("a failed sector", Client(fail_on="p.sector = 'Utilities'"), True)):
        with tempfile.TemporaryDirectory() as tmp:
            text, error = run(mod, client, "--global", "--output", os.path.join(tmp, "candidate_pairs.csv"))
            if os.listdir(tmp):
                yield f"SUMMARY: {what} still wrote {sorted(os.listdir(tmp))}"
            if stops != (error is not None):
                yield f"SUMMARY: {what}: {type(error).__name__}: {error}"


# 3 ----------------------------------------------------------------------------------------------------

def walks(seed, n=518):
    """Two independent random walks: no cointegration by construction."""
    rng = np.random.RandomState(seed)
    return 100 + np.cumsum(rng.normal(size=n)), 100 + np.cumsum(rng.normal(size=n))


def tied(n=518):
    """b a random walk, a on it with an AR(1) gap that halves in about 7 days."""
    rng = np.random.RandomState(1)
    b, gap = 100 + np.cumsum(rng.normal(size=n)), [0.0]
    for e in rng.normal(size=n - 1):
        gap.append(0.9 * gap[-1] + e)
    return 1.5 * b + 10 + np.array(gap), b


LENIENT_SEEDS = (5, 23, 48)   # walks() whose residuals clear the plain ADF cutoff, -2.87, and not -3.35


def cointegration_failures(src=None):
    from statsmodels.tsa.adfvalues import mackinnoncrit
    from statsmodels.tsa.stattools import coint
    mod = load(BACKTEST, src)
    a, b = tied()
    stats = mod.test_cointegration(a, b)
    crit = mackinnoncrit(N=2, regression="c", nobs=len(a) - 1)[1]
    if stats is None or not mod.passes_filters(stats):
        yield f"TEST: a pair tied by an AR(1) gap fails: {stats}"
        return
    if abs(stats.get("eg_crit_5pct", 0) - crit) > 1e-3 or abs(stats["hedge_ratio"] - 1.5) > 0.1:
        yield f"TEST: critical value {stats.get('eg_crit_5pct')} (want {crit:.4f}), hedge ratio {stats['hedge_ratio']}"
        return
    for seed in LENIENT_SEEDS:
        s = mod.test_cointegration(*walks(seed))
        if not -3.35 < s["adf_stat"] < -2.87 or not 5 <= s["half_life_days"] <= 120:
            yield f"TEST: walks({seed}) no longer sit between the two cutoffs: {s}"
        if mod.passes_filters(s):
            yield f"TEST: two independent walks pass at {s['adf_stat']}, the plain ADF test's cutoff"
        if s["adf_pvalue"] < 0.05:
            yield f"TEST: walks({seed}) carry the plain ADF p-value {s['adf_pvalue']}"
    want = coint(a, b, trend="c", maxlag=20, autolag="aic")
    other = coint(b, a, trend="c", maxlag=20, autolag="aic")
    if abs(stats["adf_stat"] - want[0]) > 1e-5 or abs(want[0] - other[0]) < 1e-3:
        yield f"TEST: statistic {stats['adf_stat']}, want {want[0]:.6f} (B on A gives {other[0]:.6f})"
    wobble = 1e-6 * np.random.RandomState(3).normal(size=len(b))
    for what, line in (("one price series", 2 * b + 1), ("nearly one price series", 2 * b + 1 + wobble)):
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            got = mod.test_cointegration(line, b)
        if got is not None:
            yield f"TEST: two lines with {what} have a result: {got}"
    base = dict(stats, adf_stat=-4.0, eg_crit_5pct=-3.35, half_life_days=20.0)
    for change, want in (({}, True), ({"adf_stat": -3.35}, False), ({"adf_stat": -3.3501}, True),
                         ({"adf_stat": -3.3}, False), ({"half_life_days": 5}, True), ({"half_life_days": 120}, True),
                         ({"half_life_days": 4.99}, False), ({"half_life_days": 120.01}, False),
                         ({"half_life_days": None}, False)):
        if mod.passes_filters({**base, **change}) is not want:
            yield f"TEST: {change or 'the base row'} should {'pass' if want else 'fail'}"
    if mod.passes_filters(None):
        yield "TEST: a pair with no result passes"
    with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()):
        path = os.path.join(tmp, "out.csv")
        mod.save_results([{"symbol_a": "A", "symbol_b": "B", "sector": SECTOR, "date_start": "2024-01-02",
                           "date_end": "2026-01-02", "stats": stats}], path)
        row = rows_of(path)[0]
    if float(row["eg_crit_5pct"]) != stats["eg_crit_5pct"] or float(row["adf_stat"]) != stats["adf_stat"]:
        yield f"TEST: the file's row reads {row}"
    yield from run_failures(mod)


def run_failures(mod):
    """backtest.py's main over a client whose price query fails, and over a pair that can't pass."""
    a, b = walks(0)
    days = [str(FIRST + timedelta(days=i)) for i in range(len(a))]
    con = duckdb.connect()
    con.execute("CREATE TABLE stock_eod(symbol VARCHAR, date VARCHAR, adjClose DOUBLE)")
    insert_rows(con, "stock_eod", [(s, d, float(p)) for s, line in (("A", a), ("B", b)) for d, p in zip(days, line)])

    class Prices:
        fail = False

        def query(self, sql, **kw):
            if self.fail or kw.get("strict") is not True:
                raise RuntimeError("out of memory")
            with tempfile.TemporaryDirectory() as tmp:
                con.execute(f"COPY ({sql}) TO '{tmp}/p.parquet' (FORMAT parquet)")
                with open(f"{tmp}/p.parquet", "rb") as fh:
                    return fh.read()

    client = Prices()
    with tempfile.TemporaryDirectory() as tmp, patch.object(mod, "CetaResearch", lambda **kw: client), \
            patch.object(mod.time, "sleep", lambda s: None):
        pairs, out = os.path.join(tmp, "in.csv"), os.path.join(tmp, "out.csv")
        with open(pairs, "w") as fh:
            fh.write("symbol_a,symbol_b,sector\nA,B,Energy\n")
        for client.fail, want in ((True, "the old file"), (False, "a header and no rows")):
            with open(out, "w") as fh:
                fh.write("old\n")
            error = None
            with patch.object(sys, "argv", ["backtest.py", "--input", pairs, "--output", out]), \
                    contextlib.redirect_stdout(io.StringIO()):
                try:
                    mod.main()
                except (Exception, SystemExit) as e:  # noqa: BLE001
                    error = e
            with open(out) as fh:
                text = fh.read()
            if (error is not None) != client.fail or (text == "old\n") != client.fail \
                    or (not client.fail and not re.fullmatch(r"symbol_a,.*eg_crit_5pct.*\n", text.replace("\r", ""))):
                yield f"TEST: want {want}, got {text[:80]!r} and {type(error).__name__}: {error}"


# 4 ----------------------------------------------------------------------------------------------------

def count_after(text, label):
    """The first number in the README table row that starts with label."""
    m = re.search(rf"^\| {re.escape(label)} \| \**([\d,]+)", text, re.M)
    return int(m[1].replace(",", "")) if m else None


def file_failures():
    from statsmodels.tsa.adfvalues import mackinnoncrit
    candidates = rows_of(os.path.join(ROOT, "pairs-screening", "results", "candidate_pairs.csv"))
    passed = rows_of(os.path.join(ROOT, "pairs-cointegration", "results", "cointegrated_pairs.csv"))
    with open(os.path.join(ROOT, "pairs-screening", "results", "screening_summary.json")) as fh:
        summary = json.load(fh)
    key = lambda r: (r["symbol_a"], r["symbol_b"])
    funds = sorted({s for r in candidates for s in key(r) if re.fullmatch(r"[A-Z]{4}X", s)})
    if funds:
        yield f"FILES: fund-pattern tickers among the candidates: {funds[:10]}"
    if not {key(r) for r in passed} <= {key(r) for r in candidates}:
        yield "FILES: a cointegrated pair isn't a candidate"
    if len({key(r) for r in candidates}) != len(candidates) or any(None in r or None in r.values() for r in candidates):
        yield "FILES: a candidate row is there twice or has the wrong number of fields"
    sectors = {r["sector"]: r["pair_count"] for r in summary["sector_breakdown"]}
    if sectors != Counter(r["sector"] for r in candidates):
        yield f"FILES: the summary's sectors {sectors} aren't the file's"
    loose = [key(r) for r in passed if r.get("eg_crit_5pct") is None
             or not float(r["adf_stat"]) < float(r["eg_crit_5pct"])
             or abs(float(r["eg_crit_5pct"]) - mackinnoncrit(N=2, regression="c", nobs=int(r["n_observations"]) - 1)[1]) > 1e-4
             or not 5 <= float(r["half_life_days"]) <= 120]
    if loose:
        yield f"FILES: {len(loose)} pairs miss the Engle-Granger critical value or the half-life range: {loose[:3]}"
    if summary["total_pairs"] != len(candidates):
        yield f"FILES: the summary counts {summary['total_pairs']} pairs, the file {len(candidates)}"
    for topic, wants in (("pairs-screening", {"Candidate pairs (corr ≥ 0.80)": len(candidates),
                                              "Universe": summary.get("universe_size")}),
                         ("pairs-cointegration", {"Candidates tested": len(candidates),
                                                  "Passed cointegration": len(passed)})):
        with open(os.path.join(ROOT, topic, "README.md")) as fh:
            text = fh.read()
        for label, n in wants.items():
            if count_after(text, label) != n:
                yield f"FILES: {topic}/README.md gives {count_after(text, label)} for {label!r}, the files {n}"


CHECKS = ((SCREEN, screen_failures), (BACKTEST, cointegration_failures))
FILTER = """      AND ({non_ordinary_sql("p", cfg=LINE_RULES)}) IS NULL\n"""
UP, DOWN = "adjClose >= {max_day_factor} * prev_close", "adjClose <= (1.0 / {max_day_factor}) * prev_close"
COINT = "prices_a, prices_b, trend="
MUTANTS = (   # (name, file, old, new)
    ("funds and notes stay", SCREEN, FILTER, ""),
    ("shells stay", SCREEN, """      AND {screen_not_shell_sql("p.symbol")}\n""", ""),
    ("BDCs stay", SCREEN, "NOT ILIKE '%business development company%'", "IS NOT NULL"),
    ("a bank that advises BDCs leaves", SCREEN, "development company%'", "development compan%'"),
    ("a line with no description leaves", SCREEN, "COALESCE(p.description, '')", "p.description"),
    ("a fund stands for its company", SCREEN, 'where = f"{US_LINES} AND', 'where = f"p.country = \'US\' AND'),
    ("a jump up stays", SCREEN, UP, "false"),
    ("a jump down stays", SCREEN, DOWN, "false"),
    ("a real 1.5x day leaves", SCREEN, "MAX_DAY_FACTOR = 1.8", "MAX_DAY_FACTOR = 1.4"),
    ("a 2:1 split stays", SCREEN, "MAX_DAY_FACTOR = 1.8", "MAX_DAY_FACTOR = 2.2"),
    ("a cut result accepted", SCREEN, "timeout=600, strict=True)", "timeout=600, strict=False)"),
    ("the plan's default memory", SCREEN, "    cr.query = functools.partial(cr.query, **QUERY_OPTIONS)\n", ""),
    ("a line paired with itself in the count", SCREEN, "n * (n - 1) // 2", "n * n // 2"),
    ("a file for no pairs", SCREEN, """        print("No candidate pairs found.")\n        return""",
     """        print("No candidate pairs found.")\n        open(args.output, "w").close()\n        return"""),
    ("the plain ADF critical value", BACKTEST, "float(critical_values[1])", "-2.867"),
    ("the 10% critical value", BACKTEST, "float(critical_values[1])", "float(critical_values[2])"),
    ("B regressed on A", BACKTEST, COINT, "prices_b, prices_a, trend="),
    ("a statistic at the critical value passes", BACKTEST, 'stats["adf_stat"] < stats', 'stats["adf_stat"] <= stats'),
    ("the p-value decides", BACKTEST, 'stats["adf_stat"] < stats["eg_crit_5pct"]', 'stats["adf_pvalue"] < 0.05'),
    ("no half-life filter", BACKTEST, " and passes_half_life(stats)", ""),
    ("a half-life of 5 or 120 fails", BACKTEST, "MIN_HALF_LIFE_DAYS <= days <= MAX_HALF_LIFE_DAYS",
     "MIN_HALF_LIFE_DAYS < days < MAX_HALF_LIFE_DAYS"),
    ("nearly one series has a result", BACKTEST, "if not math.isfinite(adf_stat):", "if False:"),
    ("a cut price list accepted", BACKTEST, "                strict=True,\n", ""),
    ("no file for no passing pair", BACKTEST, "    save_results(results, args.output)\n    if not results:",
     "    if results:\n        save_results(results, args.output)\n    else:"),
)


def main():
    failures = [f for _, check in CHECKS for f in check()] + list(file_failures())
    if failures:
        print("test_pairs_cointegration: FAIL", *failures, sep="\n  ")
        sys.exit(1)
    checks, survived = dict(CHECKS), []
    for name, path, old, new in MUTANTS:
        with open(path) as fh:
            src = fh.read()
        if src.count(old) != 1:
            sys.exit(f"test_pairs_cointegration: FAIL (mutant anchor not unique: {name})")
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore")
                caught = next(iter(checks[path](src.replace(old, new))), None)
        except Exception as e:  # noqa: BLE001  (a mutant that breaks the module is caught)
            caught = f"{type(e).__name__}: {e}"
        if caught is None:
            survived.append(name)
    if survived:
        print("test_pairs_cointegration: FAIL, mutants that pass:", *survived, sep="\n  ")
        sys.exit(1)
    print(f"test_pairs_cointegration: OK ({len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
