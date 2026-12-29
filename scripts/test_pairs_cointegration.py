#!/usr/bin/env python3
"""pairs-screening's line rules and pairs-cointegration's Engle-Granger test.

  1 LINES     the screen pairs operating companies' shares only: a fund, an ETF, a note, a shell and a business
              development company leave, a line whose profile has no description stays, a fund never stands for the
              company it shares a CIK with, a bank that advises such companies stays, and --universe counts the lines
              left. A line whose adjusted close moves by a factor of 1.8 or more in one day, up or down, or that has
              60 days or more between two bars, is in the count and in no pair, and gives way to its company's other
              line.
  2 SUMMARY   a --global run with --output writes the pairs and screening_summary.json beside them, and one that
              finds no pair or whose query fails writes neither. Every query refuses a cut result. Both topics'
              charts count the files' pairs and name their threshold, figures and dates.
  3 TEST      a pair passes on the Engle-Granger 5% critical value (two series, a constant), not the plain ADF one,
              with a half-life of 5 to 120 days, on the regression of A on B with up to 20 lags picked by AIC, and two
              lines with one price series, or nearly one, have no result. A failed price query stops the run with the
              old file untouched, and a run with no candidate or no passing pair writes a file with no rows.
  4 FILES     the committed pairs hold no fund-pattern ticker, each committed cointegrated pair is a candidate that
              beats its critical value, and the READMEs give the files' counts.

Every mutant must fail a check. Offline. Run from the repo root: python3 scripts/test_pairs_cointegration.py
"""
import contextlib
import csv
import functools
import io
import itertools
import json
import os
import re
import sys
import tempfile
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
from chart_record import recorded  # noqa: E402
from source_text import from_text  # noqa: E402
from test_52wh_selection import screen_main  # noqa: E402
from test_data_checks import FakeClient  # noqa: E402
from test_low_debt_selection import mutant_results  # noqa: E402
from test_screens import typed_warehouse  # noqa: E402

SCREEN = os.path.join(ROOT, "pairs-screening", "screen.py")
CHARTS = os.path.join(ROOT, "pairs-screening", "generate_charts.py")
BACKTEST = os.path.join(ROOT, "pairs-cointegration", "backtest.py")
TEST_CHARTS = os.path.join(ROOT, "pairs-cointegration", "generate_charts.py")
SECTOR, LAST = "Financial Services", "Consumer Defensive"
DAYS = 300
FIRST = date(2024, 1, 2)

# symbol: the factor its price moves by on one day. Unadjusted reverse splits (1:10 and 1:2) on two lines, a 2:1 split
# on another two, and a real 1.5x day on the last two
JUMPS = {"REVA": 10.0, "REVB": 2.0, "FWDA": 0.5, "FWDB": 0.5, "RLA": 1.5, "RLB": 1.5}
# symbol: its closes before and on one day, a move of 1.8x to the cent
EDGES = {"UPA": (10.5, 18.9), "UPB": (10.5, 18.9), "DOWNA": (18.9, 10.5), "DOWNB": (18.9, 10.5)}
# symbol: the days its later bars move on by, so two bars stand 60 days apart (a ticker that changed hands) or 59
GAPS = {"GAPA": 59, "GAPB": 59, "HLTA": 58, "HLTB": 58, "NEWT": 59}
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
    "PFBC": (BANK, "Preferred Bank", "A bank.", False, False, "21", SECTOR),   # common stock, on ur-7's keep list
    # a renamed company: the new ticker is the shorter one, and its bars hold another company's before a long gap
    "OLDCO": (BANK, "Renamed Bancorp", "A bank.", False, False, "22", SECTOR),
    "NEWT": (BANK, "Renamed Bancorp", "A bank.", False, False, "22", SECTOR),
    # Paramount's ticker, which passed to another company inside the price window (ur-7's line ends)
    "PARA": (BANK, "Paramount Bancorp", "A bank.", False, False, "20", SECTOR),
    # in the last sector: a hand-listed ADR, a partnership and a trust stay, a preferred leaves
    "WIMI": ("Packaged Foods", "Depositary Foods", "Food.", False, False, "31", LAST),
    "LPCO": ("Packaged Foods", "Ordinary Partners LP", "Food.", False, False, "32", LAST),
    "TRST": ("Packaged Foods", "Ordinary Royalty Trust", "Food.", False, False, "33", LAST),
    "PREF": ("Packaged Foods", "Ordinary Foods Preferred Stock", "Food.", False, False, "34", LAST),
    # alone in another sector: counted in the universe, in no pair
    "UTIL": ("Regulated Electric", "Ordinary Power", "A utility.", False, False, "9", "Utilities"),
    **{s: (BANK, f"{s} Bancorp", "A bank.", False, False, f"10{i}", SECTOR)
       for i, s in enumerate((*JUMPS, *EDGES, "GAPA", "GAPB", "HLTA", "HLTB"))},
}
PROFILES["RLB"] = (None, *PROFILES["RLB"][1:])   # no industry: its pair is neither same-industry nor cross-industry
SECOND_ROWS = ("ORDA", "BDCO")   # lines with a second, older profile row, which has no description
PAIRS = [*itertools.combinations(("OLDCO", "ORDA", "ORDB", "ORDCC", "PFBC"), 2), ("RLA", "RLB"), ("HLTA", "HLTB"),
         *itertools.combinations(("LPCO", "TRST", "WIMI"), 2)]
IN_SECTOR = 5 + len(JUMPS) + len(EDGES) + 4   # OLDCO, ORDA, ORDB, ORDCC, PFBC, the jump lines, the gap lines but NEWT
UNIVERSE = IN_SECTOR + 3 + 1   # and the last sector's three and UTIL


class Client(FakeClient):
    """The warehouse tables the screen reads, over made-up lines whose returns share one factor."""

    def __init__(self, profiles=PROFILES, fail_on=None):
        self.fail_on, self.kwargs = fail_on, []
        rows = [("profile", dict(symbol=s, exchange="NYSE", sector=sec, industry=ind, country="US", currency="USD",
                                 isin=f"US{s}", cik=cik, companyName=name, description=text, isActivelyTrading=True,
                                 isEtf=etf, isFund=fund, isAdr=s == "WIMI", fetchedAtEpoch=9))
                for s, (ind, name, text, fund, etf, cik, sec) in profiles.items()]
        rows += [(t, {**r, "description": None, "fetchedAtEpoch": 8}) for t, r in rows if r["symbol"] in SECOND_ROWS]
        rows += [("key_metrics", dict(symbol=s, marketCap=2e9, date="2025-12-31", period="FY")) for s in profiles]
        rng = np.random.RandomState(7)
        factor = rng.normal(0, 0.02, DAYS)
        for s in profiles:
            prices = 50 * np.cumprod(1 + factor + rng.normal(0, 0.004, DAYS))
            raw = prices.copy()   # the raw close jumps on an adjusted split (ORDA's), the adjusted one on JUMPS
            raw[150:] *= 10.0 if s == "ORDA" else 1.0
            prices[150:] *= JUMPS.get(s, 1.0)
            if s in EDGES:
                before, on = EDGES[s]
                prices[:150] *= before / prices[149]
                prices[150:] *= on / prices[150]
                prices[149:151] = before, on
            days = [FIRST + timedelta(days=i + (GAPS.get(s, 0) if i >= 150 else 0)) for i in range(DAYS)]
            rows += [("stock_eod", dict(symbol=s, date=str(d), close=float(c), adjClose=float(p), volume=1e6))
                     for d, c, p in zip(days, raw, prices)]
        super().__init__(typed_warehouse(rows))

    def query(self, sql, **kw):
        self.kwargs.append(kw)
        if self.fail_on and self.fail_on in sql:
            raise RuntimeError("out of memory")
        return super().query(sql, **kw)


def load(path, src=None):
    if src is None:
        with open(path) as fh:
            src = fh.read()
    return from_text(src, path, "under_test")


def run(mod, client, *argv):
    try:
        return screen_main(mod, client, argv), None
    except (Exception, SystemExit) as e:  # noqa: BLE001
        return "", e


def rows_of(path):
    with open(path, newline="") as fh:
        return list(csv.DictReader(fh))


# 1, 2 -------------------------------------------------------------------------------------------------

def correlation_figures(pairs):
    values = [float(r["correlation"]) for r in pairs]
    return {"avg_correlation": round(sum(values) / len(values), 4), "max_correlation": max(values)}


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
        pairs = rows_of(out)
        got = sorted((r["symbol_a"], r["symbol_b"]) for r in pairs)
        if got != sorted(PAIRS):
            yield f"LINES: pairs {got}, want {sorted(PAIRS)}"
        if not all(kw.get("strict") is True and kw.get("memory_mb") == 16384 for kw in client.kwargs):
            yield "SUMMARY: a pair query runs on the plan's default memory or takes a cut result"
        if not os.path.exists(summary_path):
            yield "SUMMARY: no screening_summary.json beside the pairs"
            return
        with open(summary_path) as fh:
            s = json.load(fh)
        want = {"total_pairs": 15, "same_industry_pairs": 14, "cross_industry_pairs": 0, "universe_size": UNIVERSE,
                "same_sector_pairs": IN_SECTOR * (IN_SECTOR - 1) // 2 + 3, "min_correlation_threshold": 0.8,
                "max_mktcap_ratio": 5.0, "min_common_days": 252,
                "screen_rules": "ur-7 without its index rule", "prices_from": str(FIRST),
                "prices_to": str(FIRST + timedelta(days=DAYS - 1 + max(GAPS.values()))), **correlation_figures(pairs)}
        wrong = {k: s.get(k) for k, v in want.items() if s.get(k) != v}
        if wrong:
            yield f"SUMMARY: {wrong}, want {({k: want[k] for k in wrong})}"
        sectors = []
        for name, count, same in ((LAST, 3, 3), (SECTOR, 12, 11)):
            mine = [r for r in pairs if r["sector"] == name]
            sectors.append({"sector": name, "pair_count": count, "same_industry_count": same,
                            **correlation_figures(mine),
                            "min_correlation": min(float(r["correlation"]) for r in mine)})
        if s.get("sector_breakdown") != sectors:
            yield f"SUMMARY: sectors {s.get('sector_breakdown')}, want {sectors}"
        if not re.fullmatch(r"\d{4}-\d\d-\d\d", str(s.get("run_date"))):
            yield f"SUMMARY: run_date {s.get('run_date')!r}"
        run(mod, client, "--global", "--min-corr", "0.5", "--output", out)
        with open(summary_path) as fh:
            threshold = json.load(fh)["min_correlation_threshold"]
        if threshold != 0.5:
            yield f"SUMMARY: a --min-corr 0.5 run's summary gives the threshold {threshold}"

    text, error = run(mod, Client(), "--universe")
    if error is not None or not re.search(rf"{SECTOR}\s+{IN_SECTOR}\b", text) \
            or not re.search(rf"TOTAL\s+{UNIVERSE}\b", text):
        yield f"LINES: --universe doesn't count {IN_SECTOR} bank lines of {UNIVERSE}: {error} {text[:300]!r}"
    lone = {s: PROFILES[s] for s in ("ORDA", "UTIL")}
    for what, client, stops, *flags in (("no pair", Client(lone), False),
                                        ("no pair over --min-corr", Client(), False, "--min-corr", "0.9999"),
                                        ("a failed sector", Client(fail_on=f"WHERE sector = '{LAST}'"), True)):
        with tempfile.TemporaryDirectory() as tmp:
            text, error = run(mod, client, "--global", *flags, "--output", os.path.join(tmp, "candidate_pairs.csv"))
            if os.listdir(tmp):
                yield f"SUMMARY: {what} still wrote {sorted(os.listdir(tmp))}"
            if stops != (error is not None):
                yield f"SUMMARY: {what}: {type(error).__name__}: {error}"


# 3 ----------------------------------------------------------------------------------------------------

def walks(seed, n=518):
    """Two independent random walks: no cointegration by construction."""
    rng = np.random.RandomState(seed)
    return 100 + np.cumsum(rng.normal(size=n)), 100 + np.cumsum(rng.normal(size=n))


def tied(n=518, echo=0.0):
    """b a random walk, a on it with an AR(1) gap that halves in about 7 days. With an echo, that share of each move
    of the gap comes back 20 days later."""
    rng = np.random.RandomState(1)
    b, gap = 100 + np.cumsum(rng.normal(size=n)), [0.0]
    for e in rng.normal(size=n - 1):
        gap.append(0.9 * gap[-1] + e + (echo * (gap[-20] - gap[-21]) if len(gap) > 20 else 0.0))
    return 1.5 * b + 10 + np.array(gap), b


LENIENT_SEEDS = (5, 23, 48)   # walks() whose residuals clear the plain ADF cutoff, -2.87, and not -3.35


def crit_5pct(days):
    from statsmodels.tsa.adfvalues import mackinnoncrit
    return mackinnoncrit(N=2, regression="c", nobs=days - 1)[1]


def cointegration_failures(src=None):
    from statsmodels.tsa.stattools import coint
    mod = load(BACKTEST, src)
    a, b = tied()
    stats = mod.test_cointegration(a, b)
    if stats is None or not mod.passes_filters(stats):
        yield f"TEST: a pair tied by an AR(1) gap fails: {stats}"
        return
    if abs(stats["hedge_ratio"] - 1.5) > 0.1:
        yield f"TEST: hedge ratio {stats['hedge_ratio']}"
        return
    for n in (300, 518, 750):
        got, crit = mod.test_cointegration(*tied(n)).get("eg_crit_5pct", 0), crit_5pct(n)
        if abs(got - crit) > 1e-9:
            yield f"TEST: critical value {got} on {n} days, want {crit}"
    for seed in LENIENT_SEEDS:
        s = mod.test_cointegration(*walks(seed))
        if not -3.35 < s["adf_stat"] < -2.87 or not 5 <= s["half_life_days"] <= 120:
            yield f"TEST: walks({seed}) no longer sit between the two cutoffs: {s}"
        if mod.passes_filters(s):
            yield f"TEST: two independent walks pass at {s['adf_stat']}, the plain ADF test's cutoff"
        if s["adf_pvalue"] < 0.05:
            yield f"TEST: walks({seed}) carry the plain ADF p-value {s['adf_pvalue']}"
    rule = dict(trend="c", maxlag=20, autolag="aic")
    lagged = tied(echo=0.3)   # AIC takes all 20 lags here and none for a and b
    for what, pair, others in (
            ("the tied pair", (a, b), {"B on A": coint(b, a, **rule), "20 fixed lags": coint(
                a, b, **{**rule, "autolag": None})}),
            ("the pair with an echo", lagged, {name: coint(*lagged, **{**rule, **change}) for name, change in (
                ("no lag", {"maxlag": 0}), ("the default lags", {"maxlag": None}), ("BIC", {"autolag": "bic"}))})):
        got, want = mod.test_cointegration(*pair)["adf_stat"], coint(*pair, **rule)[0]
        if abs(got - want) > 1e-9:
            yield f"TEST: {what} has the statistic {got}, want {want}"
        same = [name for name, other in others.items() if abs(other[0] - want) < 1e-3]
        if same:
            yield f"TEST: {what} no longer tells the rule from {same}"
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
    for stat, days, want in ((-3.3500001, 20, True), (-4, 4.999, False), (-4, 120.004, False), (-4, 5, True)):
        with patch.object(mod, "coint", lambda *a, **kw: (stat, 0.01, [-3.9, -3.35, -3.05])), \
                patch.object(mod, "compute_half_life", lambda spread: (days, 0.9)):
            if mod.passes_filters(mod.test_cointegration(a, b)) is not want:
                yield f"TEST: a statistic of {stat} and a half-life of {days} should {'pass' if want else 'fail'}"
    if mod.passes_filters(None):
        yield "TEST: a pair with no result passes"
    with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()):
        path = os.path.join(tmp, "out.csv")
        mod.save_results([{"symbol_a": "A", "symbol_b": "B", "sector": SECTOR, "date_start": "2024-01-02",
                           "date_end": "2026-01-02", "stats": stats}], path)
        row = rows_of(path)[0]
    if any(abs(float(row[k]) - stats[k]) > 1e-6 for k in ("eg_crit_5pct", "adf_stat")):
        yield f"TEST: the file's row reads {row}"
    yield from run_failures(mod)


def run_failures(mod):
    """backtest.py's main over a client whose price query fails, a pair that can't pass, an empty list, and a pair
    that passes beside one that can't."""
    lines = dict(zip("ABCD", (*walks(0), *tied())))
    days = [str(FIRST + timedelta(days=i)) for i in range(len(lines["A"]))]
    con = duckdb.connect()
    con.execute("CREATE TABLE stock_eod(symbol VARCHAR, date VARCHAR, adjClose DOUBLE)")
    insert_rows(con, "stock_eod", [(s, d, float(p)) for s, line in lines.items() for d, p in zip(days, line)])

    class Prices(FakeClient):
        fail = False

        def query(self, sql, **kw):
            if self.fail or kw.get("strict") is not True:
                raise RuntimeError("out of memory")
            return super().query(sql, **kw)

    client = Prices(con)
    with tempfile.TemporaryDirectory() as tmp, patch.object(mod.time, "sleep", lambda s: None):
        pairs, out = os.path.join(tmp, "in.csv"), os.path.join(tmp, "out.csv")
        for client.fail, row, want in ((True, "A,B,Energy\n", "the old file"),
                                       (False, "A,B,Energy\n", "a header and no rows"),
                                       (False, "", "a header and no rows for no candidate")):
            with open(pairs, "w") as fh:
                fh.write("symbol_a,symbol_b,sector\n" + row)
            with open(out, "w") as fh:
                fh.write("old\n")
            _, error = run(mod, client, "--input", pairs, "--output", out)
            with open(out) as fh:
                text = fh.read()
            if (error is not None) != client.fail or (text == "old\n") != client.fail \
                    or (not client.fail and not re.fullmatch(r"symbol_a,.*eg_crit_5pct.*\n", text.replace("\r", ""))):
                yield f"TEST: want {want}, got {text[:80]!r} and {type(error).__name__}: {error}"
        with open(pairs, "w") as fh:
            fh.write("symbol_a,symbol_b,sector\nA,B,Energy\nC,D,Utilities\n")
        run(mod, client, "--input", pairs, "--output", out)
        got = [(r["symbol_a"], r["symbol_b"], r["sector"], r["date_start"], r["date_end"],
                round(float(r["adf_stat"]), 4), round(float(r["eg_crit_5pct"]), 4)) for r in rows_of(out)]
        stats = mod.test_cointegration(lines["C"], lines["D"])
        want = [("C", "D", "Utilities", days[0], days[-1], round(stats["adf_stat"], 4), round(crit_5pct(len(days)), 4))]
        if got != want:
            yield f"TEST: a run over one pair that passes and one that can't writes {got}, want {want}"


CHART_FILES = {
    "pairs-screening/results/candidate_pairs.csv":
        "sector,correlation\nEnergy,0.75\nEnergy,0.81\nUtilities,0.88\nUtilities,1.0\n",
    "pairs-screening/results/screening_summary.json": json.dumps({
        "prices_from": "2024-01-02", "prices_to": "2024-10-27", "universe_size": 5, "total_pairs": 4,
        "min_correlation_threshold": 0.75001,   # 0.75002 passes the screen and the file gives it as 0.75
        "sector_breakdown": [{"sector": "Energy", "pair_count": 2}, {"sector": "Utilities", "pair_count": 2}]}),
    "pairs-cointegration/results/cointegrated_pairs.csv":
        "sector,half_life_days,date_start,date_end\nEnergy,10,2024-01-02,2024-10-27\n"
        "Energy,11,2024-01-03,2024-10-25\nUtilities,21,2024-01-04,2024-10-26\n",
}
SOURCE = "Data: Ceta Research (FMP warehouse) | US stocks > $1B"
# file: (bar heights, title, footer)
SCREEN_CHARTS = {
    "1_sector_distribution.png": (
        [2, 2], "Pairs Trading Candidates by Sector (US, corr ≥ 0.75)\nTotal: 4 pairs | Universe: 5 stocks",
        SOURCE + " market cap | 2024-01-02 to 2024-10-27"),
    "2_correlation_distribution.png": (
        [2, 1, 0, 1],
        "Correlation Distribution of 4 Candidate Pairs (US)\nMinimum threshold: 0.75 | Average: 0.860",
        SOURCE + " market cap | 2024-01-02 to 2024-10-27")}
COINTEGRATION_CHARTS = {
    "1_cointegration_pass_rates.png": (
        [2, 2, 2, 1], "Cointegration Pass Rates by Sector (US)\nEngle-Granger 5%, Half-life 5-120 days | "
        "4 candidates → 3 passed (75.0%)", SOURCE + " | 2024-01-02 to 2024-10-27"),
    "2_halflife_distribution.png": (
        [0, 2, 0, 1] + [0] * 7, "Half-Life Distribution of Cointegrated Pairs\n3 pairs | Mean: 14.0 days, "
        "Median: 11.0 days, Range: 10.0–21.0 days", SOURCE + " | 2024-01-02 to 2024-10-27")}


def chart_failures(path, want, src=None):
    """A topic's charts over made-up files: a screen run at a lower --min-corr, and three pairs that passed."""
    read = lambda fig: ([p.get_height() for p in fig.axes[0].patches], fig.axes[0].get_title(), fig.texts[0].get_text())
    with tempfile.TemporaryDirectory() as tmp, recorded(read) as figs:
        for name, text in CHART_FILES.items():
            os.makedirs(os.path.dirname(os.path.join(tmp, name)), exist_ok=True)
            with open(os.path.join(tmp, name), "w") as fh:
                fh.write(text)
        if src is None:
            with open(path) as fh:
                src = fh.read()
        mod = from_text(src, os.path.join(tmp, os.path.relpath(path, ROOT)), "under_test")
        if hasattr(mod, "main"):   # pairs-screening's draws on import
            mod.main()
        for name, chart in want.items():
            if figs.get(name) != chart:
                yield f"SUMMARY: {name} shows {figs.get(name)}, want {chart}"


# 4 ----------------------------------------------------------------------------------------------------

def count_after(text, label):
    """The first number in the README table row that starts with label."""
    m = re.search(rf"^\| {re.escape(label)} \| \**([\d,]+)", text, re.M)
    return int(m[1].replace(",", "")) if m else None


def file_failures():
    candidates = rows_of(os.path.join(ROOT, "pairs-screening", "results", "candidate_pairs.csv"))
    passed = rows_of(os.path.join(ROOT, "pairs-cointegration", "results", "cointegrated_pairs.csv"))
    with open(os.path.join(ROOT, "pairs-screening", "results", "screening_summary.json")) as fh:
        summary = json.load(fh)
    key = lambda r: (r["symbol_a"], r["symbol_b"])
    funds = sorted({s for r in candidates for s in key(r) if re.fullmatch(r"[A-Z]{4}X", s)})
    if funds:
        yield f"FILES: fund-pattern tickers among the candidates: {funds[:10]}"
    if not {(*key(r), r["sector"]) for r in passed} <= {(*key(r), r["sector"]) for r in candidates}:
        yield "FILES: a cointegrated pair isn't a candidate"
    if len({key(r) for r in passed}) != len(passed):
        yield "FILES: a cointegrated pair is there twice"
    if len({key(r) for r in candidates}) != len(candidates) or any(None in r or None in r.values() for r in candidates):
        yield "FILES: a candidate row is there twice or has the wrong number of fields"
    sectors = {r["sector"]: r["pair_count"] for r in summary["sector_breakdown"]}
    if sectors != Counter(r["sector"] for r in candidates):
        yield f"FILES: the summary's sectors {sectors} aren't the file's"
    loose = [key(r) for r in passed if r.get("eg_crit_5pct") is None
             or not float(r["adf_stat"]) < float(r["eg_crit_5pct"])
             or abs(float(r["eg_crit_5pct"]) - crit_5pct(int(r["n_observations"]))) > 1e-6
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


CHECKS = ((SCREEN, screen_failures), (CHARTS, functools.partial(chart_failures, CHARTS, SCREEN_CHARTS)),
          (BACKTEST, cointegration_failures),
          (TEST_CHARTS, functools.partial(chart_failures, TEST_CHARTS, COINTEGRATION_CHARTS)))
FILTER = """      AND {screen_ordinary_sql("p.symbol", cfg=LINE_RULES)}\n"""
UP, DOWN = "adjClose >= {MAX_DAY_FACTOR} * prev_close", "prev_close >= {MAX_DAY_FACTOR} * adjClose"
COINT = "prices_a, prices_b, trend="
MUTANTS = (   # (name, file, old, new)
    ("funds and notes stay", SCREEN, FILTER, ""),
    ("the older screen rules, sr-1", SCREEN, '"p.symbol", cfg=LINE_RULES', '"p.symbol"'),
    ("shells stay", SCREEN, """      AND {screen_not_shell_sql("p.symbol")}\n""", ""),
    ("BDCs stay", SCREEN, "AND _b.description ILIKE", "AND false AND _b.description ILIKE"),
    ("a BDC's other profile row keeps it", SCREEN, "WHERE _b.symbol = p.symbol\n", "WHERE _b.symbol = p.symbol"
     " AND _b.description IS NOT DISTINCT FROM p.description\n"),
    ("every profile row counts", SCREEN, "    QUALIFY {profile_rank} = 1\n", ""),
    ("ADRs, trusts and partnerships leave", SCREEN, '"index_rule": False', '"index_rule": True'),
    ("hand-listed ADRs leave", SCREEN, ' if e[1] != "ADR"', ""),
    ("the first sectors only", SCREEN, "for sector in SECTORS:", "for sector in SECTORS[:5]:"),
    ("--min-corr ignored", SCREEN, "min_corr=min_corr,", "min_corr=MIN_CORRELATION,"),
    ("an unknown industry is another one", SCREEN,
     'sum(r.get("same_industry") is False for r in pairs)', "len(pairs) - same"),
    ("jumps read from raw closes", SCREEN, "LAG(adjClose)", "LAG(close)"),
    ("pairs under 0.80 left off the chart", CHARTS, "edges = [round(MIN_CORR, 4)]", "edges = [0.80]"),
    ("a bank that advises BDCs leaves", SCREEN, "development company%'", "development compan%'"),
    ("a line with no description leaves", SCREEN, "AND _b.description ILIKE '%business development company%'",
     "AND COALESCE(_b.description, 'business development company') ILIKE '%business development company%'"),
    ("a fund stands for its company", SCREEN, 'where = f"{US_LINES} AND', 'where = f"p.country = \'US\' AND'),
    ("a jump up stays", SCREEN, UP, "false"),
    ("a jump down stays", SCREEN, DOWN, "false"),
    ("a real 1.5x day leaves", SCREEN, "MAX_DAY_FACTOR = 1.799999999", "MAX_DAY_FACTOR = 1.4"),
    ("a 2:1 split stays", SCREEN, "MAX_DAY_FACTOR = 1.799999999", "MAX_DAY_FACTOR = 2.2"),
    ("a day of 1.8x to the cent stays", SCREEN, "MAX_DAY_FACTOR = 1.799999999", "MAX_DAY_FACTOR = 1.8"),
    ("a ticker that changed hands pairs", SCREEN, "trade_date - prev_date >= {MAX_GAP_DAYS}", "false"),
    ("a faulty line stands for its company", SCREEN, "MIN_COMMON_DAYS, sound)", "MIN_COMMON_DAYS)"),
    ("a passing pair left out of the file", BACKTEST, "        results.append({", "        [].append({"),
    ("pairs that round to the threshold left off the chart", CHARTS, "round(MIN_CORR, 4)", "MIN_CORR"),
    ("a 60-day gap stays", SCREEN, "MAX_GAP_DAYS = 60", "MAX_GAP_DAYS = 61"),
    ("a 59-day gap leaves", SCREEN, "MAX_GAP_DAYS = 60", "MAX_GAP_DAYS = 59"),
    ("Preferred Bank leaves", SCREEN, "{**UNIVERSE_RULES_V7,", '{**UNIVERSE_RULES_V7, "keep": (),'),
    ("the lowest correlation as the highest", SCREEN, '"max_correlation": max(', '"max_correlation": min('),
    ("a wrong average", SCREEN, "sum(correlations) / len(correlations)", "sum(correlations) / len(rows[1:])"),
    ("the highest correlation as the lowest", SCREEN, '"min_correlation": min(', '"min_correlation": max('),
    ("the summary's threshold fixed", SCREEN, '"min_correlation_threshold": args.min_corr',
     '"min_correlation_threshold": MIN_CORRELATION'),
    ("the caption's threshold fixed", CHARTS, "Minimum threshold: {MIN_CORR:.2f}", "Minimum threshold: 0.80"),
    ("the sector chart's threshold fixed", CHARTS, "corr ≥ {MIN_CORR:.2f}", "corr ≥ 0.80"),
    ("the footer's last day wrong", CHARTS, "{summary['prices_to']}", "{summary['prices_from']}"),
    ("the mean as the median", TEST_CHARTS, "np.median(half_lives)", "np.mean(half_lives)"),
    ("the footer starts late", TEST_CHARTS, 'min(r["date_start"]', 'max(r["date_start"]'),
    ("the pass rate of the other base", TEST_CHARTS, "100.0 * total_coint / total_cand",
     "100.0 * total_cand / total_coint"),
    ("no lags", BACKTEST, "maxlag=ADF_MAXLAG", "maxlag=0"),
    ("the library's own most lags", BACKTEST, "maxlag=ADF_MAXLAG, ", ""),
    ("lags picked by BIC", BACKTEST, 'autolag="aic"', 'autolag="bic"'),
    ("every lag taken", BACKTEST, 'autolag="aic"', "autolag=None"),
    ("no file for no candidate", BACKTEST, "        save_results([], args.output)\n        return", "        return"),
    ("a cut result accepted", SCREEN, "timeout=600, strict=True)", "timeout=600, strict=False)"),
    ("the plan's default memory", SCREEN, "    cr.query = functools.partial(cr.query, **QUERY_OPTIONS)\n", ""),
    ("a line paired with itself in the count", SCREEN, "n * (n - 1) // 2", "n * n // 2"),
    ("a file for no pairs", SCREEN, """        print("No candidate pairs found.")\n        return""",
     """        print("No candidate pairs found.")\n        open(args.output, "w").close()\n        return"""),
    ("the plain ADF critical value", BACKTEST, "float(critical_values[1])", "-2.867"),
    ("the 10% critical value", BACKTEST, "float(critical_values[1])", "float(critical_values[2])"),
    ("one critical value for every length", BACKTEST, "float(critical_values[1])", "-3.348371"),
    ("a half-life rounded before the filter", BACKTEST,
     '"half_life_days": half_life,', '"half_life_days": round(half_life, 2),'),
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
    survived = []
    for path, check in CHECKS:
        def first(src, check=check):
            try:
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore")
                    return list(itertools.islice(check(src), 1))
            except Exception as e:  # noqa: BLE001
                return [f"error: {type(e).__name__}: {e}"]
        with open(path) as fh:
            src = fh.read()
        mine = {name: [(old, new)] for name, p, old, new in MUTANTS if p == path}
        missed, raised = mutant_results(src, mine, first, "test_pairs_cointegration")
        survived += missed + raised
    if survived:
        print("test_pairs_cointegration: FAIL, mutants that pass:", *survived, sep="\n  ")
        sys.exit(1)
    print(f"test_pairs_cointegration: OK ({len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
