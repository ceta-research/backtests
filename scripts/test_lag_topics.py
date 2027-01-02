#!/usr/bin/env python3
"""Offline check that each topic on the lag rule reads no fiscal-year row before its availability day (no network).

For each topic folder in gate 16's LAG_TOPICS (or those named with --topic), the topic's own fetch and selection
(SELECT names it where it isn't `select` or `screen_stocks`) run on lag_fixture's made-up warehouse, a leg of eight
lines with four years of FY rows each and daily bars, on a rebalance day (D unless the scenario names another),
plus the rows (EXTRA) and FY columns (SHAPE) a topic's book needs that lag_fixture's seeded numbers can't give it.
A topic of NO_FY_NONE must also return None from its fetch on a leg with no FY rows, and one of STALE must read a row
made public inside its window of years and none older; one of SPLIT_YEAR must count a year once its rows of both
tables it pairs are public; revenue-surprise must read a quarter 45 days after its end.
A leg of two markets takes their lines in turn. One line's latest FY rows are the probe. Each scenario builds the
probe twice, once readable on the day and once a day later, and compares the book with the book without the
probe's rows: the late probe must leave every row of the book as it was, and the readable probe must change the
book on at least one of the seeds and probe lines tried (else the scenario can't see the rows and fails). A probe
on a US line has the income_statement filing date of its year ending the year before: the day (readable) or the
day after (late). A probe on any other line has a filing date equal to its period end, as the vendor's rows
outside the US do, and a period end its market's days before the day (readable) or one day fewer (late). The
scenarios, on every topic:
  US: NYSE.
  NSE: NSE, 60 days (SEBI's).
and on a per-row rule (lr-2 or later):
  TSX+TSXV: one leg of TSX lines (90 days) and TSXV lines (120).
  pooled: the --global book (exchanges None) over NYSE and NSE lines.
  HKSE 2009: HKSE on 15 Apr 2010, a period end before 2010-12-31, so lr-2's HKSE era of 120 days (not 90);
    a topic whose START_YEAR is later skips it.
An event topic (EVENTS) has no selection on a day: its book is its fetch's table of the events that pass its cap
filter, on lines with an event every two weeks up to the day. Each must also size out a line whose FY caps lr-2 can't
date (undated).
A topic on lr-3-listed runs `listed` too, on a NYSE leg: a line whose first bar is the day after D, with rows that
would be picked, scored or averaged, leaves the book as it is without those rows, in its order and with every figure,
even with a listed twin. No cache holds a row of the line readable on D. Listed on D, its rows change the book,
except for LONG_HISTORY topics that need an earlier price. Listing on D cannot refresh an expired row.
For low-vol-quality, two different prices at one epoch must give the same volatility and rank in either input order.
LAG_TOPICS' pairs_universe.py is no topic folder: test_pairs_universe.py checks its reads, on the day and a day late.
Each mutant must fail its scenario, including age limits moved from publication to availability in `listed`.
--no-mutants skips them. --verbose prints each book.

Usage:
    python scripts/test_lag_topics.py [--topic a,b] [--no-mutants] [--verbose]
"""
import argparse
import contextlib
import io
import itertools
import json
import math
import os
import sys
import tempfile
from datetime import date, datetime, timedelta

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import data_utils as du   # noqa: E402
import screens   # noqa: E402
from cli_utils import get_mktcap_threshold, get_risk_free_rate   # noqa: E402
from data_utils import utc_epoch as ep   # noqa: E402
from lag_fixture import FY_TABLES, Warehouse, fy_rows, unit_floor, universe   # noqa: E402
from window_mutants import (ANY_CURRENCY, EARLIEST, FLIP_TIE, FLIPPED, NULLS_APART, PRIOR_WINDOW, TIE, SeenGuard,  # noqa: E402
                            chain_edit, fy_source, prior_edit)
from shares import share   # noqa: E402
from test_data_checks import EmptyBytesClient, FakeClient, check, load_topic, topic_from_text, weekdays   # noqa: E402
from verify_floor_guard import LAG_TOPICS   # noqa: E402

D = date(2020, 4, 15)
LINES = [f"L{i}" for i in range(8)]
SEEDS = range(4)
MIN_TRIES = 4
DAY = "target_epoch = utc_epoch(target_date)"
DOW_YIELD = "WHERE avail_epoch <= ? AND filing_epoch >= ?\n            ),\n            latest_metrics"
# Mutants of a topic on the rule, each of which must fail a scenario, or no_fy's check: (topic, scenario or "no_fy",
# label, anchor, replacement).
ETF_TOPICS = ("etf-concentration", "etf-crowding", "etf-rebalancing", "etf-underowned")
MOMENTUM_READS = {"price-momentum": ("metrics_cache",), "relative-strength": ("metrics_cache",),
                  "value-momentum": ("metrics_cache", "ratios_cache"),
                  "volume-confirmed-momentum": ("income_cache", "cashflow_cache", "metrics_cache"),
                  "quality-momentum": ("metrics_cache", "ratios_cache", "income_cache", "cashflow_cache")}
STALE_READS = ("income_cache", "ratios_cache")
# The FY reads of a topic that ranks or averages a line's last few years: {cache: what stands before its cut}.
YEAR_WINDOWS = {"fcf-compounders": dict.fromkeys(("cashflow_cache", "metrics_cache", "ratios_cache"), "\n            "),
                "margin-expansion": dict.fromkeys(("income_cache", "metrics_cache"), "\n            "),
                "pe-compression": {"ratios_cache": "\n                ", "metrics_cache": "\n            "},
                "sustained-roic": dict.fromkeys(("income_cache", "balance_cache", "metrics_cache"), " ")}
# A topic that pairs a year's rows of two tables: its two reads, each of which can become public first. The tables are
# the income statement and the balance sheet, or SPLIT_TABLES'.
SPLIT_YEAR = {"sustained-roic": ("income_cache", "balance_cache"), "working-capital": ("inc_cache", "bs_cache"),
              "ocf-growth": ("ocf_growth_cache", "income_cache"), "sector-pe-compression": ()}
SPLIT_TABLES = {"ocf-growth": ("income_statement", "cash_flow_statement_growth"),
                "sector-pe-compression": ("financial_ratios", "key_metrics")}
# The FY reads of the topics that take each line's newest readable row of each table: as YEAR_WINDOWS.
NEWEST_ROWS = {"high-yield-quality": dict.fromkeys(("ratios_cache", "metrics_cache", "fcf_cache"), " "),
               "equity-growth": dict.fromkeys(("balance_cache", "metrics_cache", "ratios_cache"), "\n            "),
               "ocf-growth": dict.fromkeys(("ocf_growth_cache", "income_cache", "metrics_cache", "ratios_cache"), " "),
               "revenue-surprise": dict.fromkeys(("metrics_cache", "ratios_cache"), "\n            ")}
# The topics that compare a line's newest readable year with its own year before: the FY caches each reads.
YEAR_PAIRS = {"fcf-growth": ("fcf_cache", "metrics_cache", "ratios_cache"),
              "industry-leader": ("income_cache", "metrics_cache"),
              "market-share": ("income_cache", "metrics_cache", "ratios_cache"),
              "working-capital": ("bs_cache", "inc_cache", "metrics_cache", "ratios_cache"),
              "deleveraging": ("ratios_cache",), "cyclical-timing": ("revenue_cache",)}
# The topics that read a line's newest year and the ones before it from data_utils.year_chain_sql: how many before it.
YEAR_CHAINS = {"garp": 1, "small-cap": 1, "cash-conversion": 1, "revenue-accel": 2, "earnings-consistency": 3,
               "margin-expansion": 3, "fcf-compounders": 5}
# Every topic with a year before but the F-Scores: ocf-growth's is its net income's.
PAIRED = (*YEAR_PAIRS, *YEAR_CHAINS, "ocf-growth")
# The lines of a NYSE leg on D that pass every test on their own newest year (fy_rows' figures, read off by hand):
# fcf-growth's D/E under 1.5, market-share's margin over 5%, working-capital's ratio under 0.5 and margin over 10%,
# cyclical-timing's cap floor, the D/E or margin of the chains' screens, ocf-growth's growth and margin, qarp's years that
# don't fail, and piotroski's cheapest fifth by P/B.
COUNTED = {"fcf-growth": "02356", "industry-leader": "01234567", "market-share": "013467", "working-capital": "036",
           "deleveraging": "01234567", "cyclical-timing": "12457", "52-week-low": "01234567", "oversold-quality": "01234567",
           "piotroski": "01", "qarp": "2367", **dict.fromkeys(("garp", "small-cap", "revenue-accel"), "02356"),
           **dict.fromkeys(("earnings-consistency", "fcf-compounders"), "12457"), "ocf-growth": "24",
           **dict.fromkeys(("cash-conversion", "margin-expansion"), "01234567")}
# The topics that need a group of three before they compare a line with it, and the test that keeps unpaired lines out.
GROUPS = {"industry-leader": "p.prior_revenue > 0", "market-share": "rp.prior_revenue > 0"}
# The tests besides the cap floor that a line fails with one figure of its newest year: (table, column, failing value).
DEBT = (("financial_ratios", "debtToEquityRatio", 3.0), ("financial_ratios", "debtToEquityRatio", -0.5))
FLOORS = {"garp": DEBT,     # its fetch leaves out the years that fail its other tests
          "small-cap": (*DEBT, ("income_statement", "netIncome", -1e9), ("key_metrics", "marketCap", 1e13)),
          "revenue-accel": (*DEBT, ("key_metrics", "returnOnEquity", 0.0)),
          "earnings-consistency": (*DEBT, ("key_metrics", "returnOnEquity", 0.0), ("income_statement", "netIncome", -1e9)),
          "fcf-compounders": (("cash_flow_statement", "freeCashFlow", -1e9), ("key_metrics", "returnOnInvestedCapital", 0.0),
                              ("financial_ratios", "operatingProfitMargin", 0.0)),
          "ocf-growth": (("cash_flow_statement_growth", "growthOperatingCashFlow", 0.02),
                         ("cash_flow_statement_growth", "growthOperatingCashFlow", 9.0),
                         ("key_metrics", "returnOnEquity", 0.0), ("financial_ratios", "operatingProfitMargin", 0.0)),
          "deleveraging": (("financial_ratios", "debtToEquityRatio", 0.001), ("key_metrics", "returnOnEquity", 0.0)),
          "fcf-growth": (("cash_flow_statement", "freeCashFlow", -1e9), ("key_metrics", "returnOnEquity", 0.0),
                         ("financial_ratios", "debtToEquityRatio", 3.0)),
          "market-share": (("key_metrics", "returnOnEquity", 0.0), ("financial_ratios", "operatingProfitMargin", 0.0),
                           ("profile", "sector", None), ("profile", "sector", "")),
          "working-capital": (("balance_sheet", "totalCurrentLiabilities", 1e15), ("balance_sheet", "totalCurrentAssets", 1e15),
                              ("key_metrics", "returnOnEquity", 0.0), ("financial_ratios", "operatingProfitMargin", 0.0)),
          "piotroski": (("financial_ratios", "priceToBookRatio", 1000.0), ("financial_ratios", "priceToBookRatio", -1.0)),
          "qarp": (("key_metrics", "returnOnEquity", 0.02), ("financial_ratios", "debtToEquityRatio", 3.0),
                   ("financial_ratios", "debtToEquityRatio", -0.5), ("balance_sheet", "totalCurrentAssets", 1.0),
                   ("cash_flow_statement", "operatingCashFlow", 1.0), ("financial_ratios", "priceToEarningsRatio", 60.0),
                   ("financial_ratios", "priceToEarningsRatio", 2.0)),
          "52-week-low": (("key_metrics", "marketCap", math.nan),)}     # DuckDB sorts a NaN above every floor
# Each test in the text the picks and the guard share, by topic: mutants drop them one at a time.
QUALITY = ("met.returnOnEquity > ?", "rat.debtToEquityRatio >= 0", "rat.debtToEquityRatio < ?", "met.marketCap > ?")
FLOOR_TESTS = {"garp": ("r.debtToEquityRatio >= 0", "r.debtToEquityRatio < ?", "m.marketCap > ?"),
               "small-cap": ("c.netIncome_0 > 0", "km.marketCap > ?", "km.marketCap < ?", "fr.debtToEquityRatio >= 0",
                             "fr.debtToEquityRatio < ?"),
               "revenue-accel": (*QUALITY[:-1], "met.marketCap > ? * floor_fx(met.reportedCurrency, {target_epoch})"),
               "earnings-consistency": ("c.netIncome_0 > 0", *QUALITY),
               "fcf-compounders": ("c.freeCashFlow_0 > 0", "km.returnOnInvestedCapital > ?", "fr.operatingProfitMargin > ?",
                                   "km.marketCap > ? * floor_fx(km.reportedCurrency, {target_epoch})"),
               "cash-conversion": ("c.marketCap_0 > ? * floor_fx(c.cap_ccy_0, {target_epoch})",), "margin-expansion": ("km.marketCap > ?",),
               "ocf-growth": ("y.growthOCF > ?", "y.growthOCF < ?", "m.returnOnEquity > ?", "r.operatingProfitMargin > ?",
                              "m.marketCap > ?"),
               "deleveraging": ("cf.de_current >= ?", "km.returnOnEquity > ?"),
               "fcf-growth": ("cc.freeCashFlow > 0", "km.returnOnEquity > ?", "fr.debtToEquityRatio < ?"),
               "market-share": ("km.returnOnEquity > ?", "fr.operatingProfitMargin > ?", "pc.sector != ''"),
               "working-capital": ("y.workingCapital > 0", "y.workingCapital / y.revenue < ?", "km.returnOnEquity > ?",
                                   "fr.operatingProfitMargin > ?"),
               "piotroski": ("rat.priceToBookRatio > 0", "met.marketCap > ?", "pb_pctile <= ?"),
               "qarp": ("m.returnOnEquity > ?", "r.debtToEquityRatio >= 0", "r.debtToEquityRatio < ?", "current_ratio > ?",
                        "income_quality > ?", "r.priceToEarningsRatio > ?", "r.priceToEarningsRatio < ?", "m.marketCap > ?"),
               "oversold-quality": ("met.marketCap > ?",), "52-week-low": ("m.marketCap >= ?", "NOT isnan(m.marketCap)")}
# The FY reads of a topic that reads the rows made public in the 400 days to the rebalance: {cache: its cut's text}.
AGE_READS = {
    "asset-growth": {"balance_cache": "FROM balance_cache\n            WHERE avail_epoch <= ? AND public_epoch > ?",
                     "metrics_cache": "WHERE m.avail_epoch <= ? AND m.public_epoch > ?",
                     "ratios_cache": "FROM ratios_cache\n            WHERE avail_epoch <= ? AND public_epoch > ?"},
    "fcf-conversion": {"cashflow_cache": "FROM cashflow_cache\n            WHERE avail_epoch <= ? AND public_epoch > ?",
                       "income_cache": "WHERE i.avail_epoch <= ? AND i.public_epoch > ?",
                       "metrics_cache": "WHERE m.avail_epoch <= ? AND m.public_epoch > ?",
                       "ratios_cache": "FROM ratios_cache\n            WHERE avail_epoch <= ? AND public_epoch > ?"}}
# The topics that score an F-Score on data_utils.fiscal_year_pair_sql's two years, as piotroski does: the FY caches each
# reads beside it, and what stands between the table's name and its WHERE.
F_SCORES = {"52-week-low": {"metrics_cache": "\n            "}, "oversold-quality": {"metrics_cache": " "},
            "qarp": {"metrics_cache": " ", "ratios_cache": " "}}
F_SCORE_YEARS = "fiscal_year_pair_sql(target_epoch)"
# oversold-quality's old price filter: the lines with a year of profit, and with one of positive operating cash flow
EARNED, CASH = (f"SELECT DISTINCT symbol FROM {t} WHERE period = 'FY' AND {c} > 0 AND {{sym_filter_sql}}"
                for t, c in (("income_statement", "netIncome"), ("cash_flow_statement", "operatingCashFlow")))
# How many days after its period end a US line's year is filed, where it isn't 50: late enough that the year before the us
# scenario's probe is still in the topic's 400 days on D, so a late probe leaves its line in the book.
FILED_AFTER = {**dict.fromkeys((*YEAR_PAIRS, *AGE_READS), 80), **dict.fromkeys(F_SCORES, 90)}
# Each year-pair topic's read of its current year, bounded by age: the table's name.
CURRENT_YEAR = {"fcf-growth": "fcf_cache", "industry-leader": "income_cache", "market-share": "income_cache",
                "working-capital": "inc_cache", "deleveraging": "ratios_cache", "cyclical-timing": "revenue_cache"}
# The read of the years before, the one call of data_utils' in each source, and what edits it.
PRIOR_CALL = "prior_fy_sql("
YEARS_READ = {t: ("year_chain_sql(", chain_edit) if t in YEAR_CHAINS else (PRIOR_CALL, prior_edit) for t in PAIRED}
# The topics whose results record the lines with no year before.
GUARDED = (*PAIRED, "low-debt", "dividend-sustainability", "piotroski", *F_SCORES)
INC, UP, NO_GROWTH_TEST = "income_statement", (6.0, 5.0, 4.0, 3.0, 2.0, 1.0), "? IS NOT NULL"


def flat(*pairs):
    """Six years of a figure from the newest back, each up on the year before but in the pairs named (0 the newest)."""
    years = [10.0]
    for k in range(5):
        years.append(years[-1] - (k not in pairs))
    return tuple(years)


# What the tests that read an earlier year keep. topic: (table, column, [(a line's figures from the newest year back, is it
# in the book)]), its other figures passing.
PICKS = {
    "garp": (INC, "revenue", [((1160, 1000), True), ((1140, 1000), False), ((900, 1000), False)]),
    "small-cap": (INC, "revenue", [((1160, 1000), True), ((1140, 1000), False), ((5900, 1000), True), ((6100, 1000), False)]),
    "earnings-consistency": (INC, "netIncome", [(UP, True), ((5, 5, 4, 3), False), ((6, 4, 4, 3), False), ((6, 5, 3, 3), False),
                                                ((6, 5, 4, 0), False)]),
    "fcf-compounders": ("cash_flow_statement", "freeCashFlow", [
        (UP, True), *((flat(k), True) for k in range(5)), *((flat(*two), False) for two in itertools.combinations(range(5), 2)),
        ((6, 5, 4, 3, 2, 0), False)]),
    "ocf-growth": (INC, "netIncome", [((1.29, 1), True), ((1.31, 1), False), ((0.5, 1), True)])}     # its cash flow is up 30%
# A figure, from the newest year back, that puts any line of the book first.
FIRST = {"garp": ("financial_ratios", "priceToEarningsGrowthRatio", (0.5,)), "small-cap": (INC, "revenue", (3000, 1000)),
         "earnings-consistency": ("key_metrics", "returnOnEquity", (0.9,)), "ocf-growth": (INC, "netIncome", (0.1, 1))}
# margin-expansion's first rows: symbol, expansion, newest margin, the three before it averaged, bucket, up on the year
# before. margins gives L0 31, 24, 17 and 10% from the newest year back, L1 11, 32, 25 and 18%, and L2 19, 12, 33 and 26%.
MARGIN_ROWS = [("L0", 0.14, 0.31, 0.17, "expanding", True), ("L1", -0.14, 0.11, 0.25, "contracting", False),
               ("L2", -0.046666667, 0.19, 0.236666667, "contracting", True)]
AVERAGE = "(c.opm_1 + c.opm_2 + c.opm_3) / 3.0"
# A fault in each line PICKS, FIRST and MARGIN_ROWS hold. topic: [(what, its text, the fault's)]
PICK_FAULTS = {
    "garp": [("no growth test", "growth_rate > ?", NO_GROWTH_TEST), ("the highest PEG first", "Ratio ASC", "Ratio DESC"),
             ("growth over the newest year", "/ ABS(c.revenue_1)", "/ ABS(c.revenue_0)")],
    "small-cap": [("no growth test", "rev_growth > ?", NO_GROWTH_TEST), ("no growth cap", "rev_growth < ?", NO_GROWTH_TEST),
                  ("growth over the newest year", "/ ABS(c.revenue_1)", "/ ABS(c.revenue_0)"),
                  ("the lowest growth first", "ORDER BY rev_growth DESC", "ORDER BY rev_growth ASC")],
    "earnings-consistency": [
        *((f"no test of year {k} on year {k + 1}", f"netIncome_{k} > netIncome_{k + 1}", "TRUE") for k in range(3)),
        ("no profit test on the oldest year", "netIncome_3 > 0", "TRUE"),
        ("the lowest ROE first", "ORDER BY returnOnEquity DESC", "ORDER BY returnOnEquity ASC")],
    "fcf-compounders": [
        *((f"year {k} always counted", f"CASE WHEN c.freeCashFlow_{k} > c.freeCashFlow_{k + 1} AND c.freeCashFlow_{k + 1} > 0"
           " THEN 1 ELSE 0 END", "1") for k in range(5)),
        ("no growth-years test", "growth_years >= ?", NO_GROWTH_TEST),
        ("a zero oldest year kept", "freeCashFlow_5 > 0\n", "TRUE\n")],
    "ocf-growth": [("no test on net income growth", "growthOCF > growthNI", "growthNI IS NOT NULL"),
                   ("net income growth over the newest year", "NULLIF(p.netIncome, 0)", "NULLIF(y.netIncome, 0)"),
                   ("net income growth's sign", "(y.netIncome - p.netIncome)", "(p.netIncome - y.netIncome)"),
                   ("the lowest divergence first", "ORDER BY divergence DESC", "ORDER BY divergence ASC")],
    "margin-expansion": [("the average of other years", f"{AVERAGE} AS avg", "(c.opm_1 + c.opm_1 + c.opm_3) / 3.0 AS avg"),
                         ("the expansion's sign", f"c.opm_0 - {AVERAGE}", f"{AVERAGE} - c.opm_0"),
                         ("the newest margin against two years before", "c.opm_0 > c.opm_1", "c.opm_0 > c.opm_2")]}
# The event topics, which keep an event by its line's newest FY cap public by then: the table of the events kept.
EVENTS = {"analyst-revision": "events_filtered", "beat-streaks": "unique_events", "earnings-surprise": "unique_events",
          "ma-arbitrage": "events", "pead": "unique_events", "post-earnings-dip": "beats_mcap",
          "pre-earnings": "filtered_events", "stock-split": "events", "upgrade-cluster": "unique_events"}
# Number of age limits in the topic's own SQL. The shared F-Score limit is changed at its call.
AGE_LIMITS = {**dict.fromkeys(CURRENT_YEAR, 1), **{t: len(reads) for t, reads in AGE_READS.items()},
              "graham-timing": 3, "dividend-sustainability": 3, "revenue-accel": 2, "earnings-consistency": 2}
SHARED_AGE = ("piotroski", *F_SCORES)
# How those read their candidates: the lines with both years, and the lines the guard counts.
PAIRED_LINES, COUNTED_LINES = 'guarded_sql("prior_guard", candidates)', "record_unpaired(guard, con, candidates,"
MUTANTS = [
    *[(topic, "listed", "age measured from availability", "public_epoch >", "avail_epoch >") for topic in AGE_LIMITS],
    *[(topic, "listed", "income age measured from availability", F_SCORE_YEARS,
       F_SCORE_YEARS + '.replace("public_epoch >", "avail_epoch >")') for topic in SHARED_AGE],
    *[(topic, "undated", label, anchor, new) for topic in EVENTS for label, anchor, new in (
        ("a line lr-2 can't date kept", "AND NOT {undated_cap_sql(", "AND NOT {'FALSE' or undated_cap_sql("),
        ("a cap from after the event counted", '"EPOCH(', '"1e10 + EPOCH('),
        ("an empty cap table left with no columns", "typed_if_empty(con, ", "print(con, "))],
    ("analyst-revision", "undated", "the caps of a line with no profile row dropped", "LEFT JOIN profile p ON k.",
     "JOIN profile p ON k."),
    *[(topic, name, f"the cap read {label}", "m.avail_epoch <= EPOCH(", new) for topic in EVENTS
      for name, label, new in (("us", "cut on the period end", "m.filing_epoch <= EPOCH("),
                               ("nse", "a day late", "m.avail_epoch - 86400 <= EPOCH("))],
    ("52-week-high", "us", "the cap read cut on the period end", "WHERE m.avail_epoch <= ?", "WHERE m.filing_epoch <= ?"),
    ("52-week-high", "nse", "the cap read a day late", "WHERE m.avail_epoch <= ?", "WHERE m.avail_epoch <= ? + 86400"),
    ("dividend-growth", "us", "the cap read cut on the period end", "            WHERE m.avail_epoch <= ?\n",
     "            WHERE m.filing_epoch <= ?\n"),
    ("dividend-growth", "us", "the cash-flow read cut on the period end", "FROM cashflow_cache\n            WHERE avail_epoch <= ?",
     "FROM cashflow_cache\n            WHERE filing_epoch <= ?"),
    ("rising-yield", "nse", "the current yield row read a day late", "WHERE avail_epoch <= ? AND filing_epoch >= ?",
     "WHERE avail_epoch <= ? + 86400 AND filing_epoch >= ?"),
    ("rising-yield", "us", "the cap read cut on the period end", "WHERE m.avail_epoch <= ? AND m.filing_epoch >= ?",
     "WHERE m.filing_epoch <= ? AND m.filing_epoch >= ?"),
    ("low-pe", "us", "the cap read cut on the period end", "FROM metrics_cache WHERE avail_epoch <= ?",
     "FROM metrics_cache WHERE filing_epoch <= ?"),
    ("low-pe", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("piotroski", "us", "every read a day after the filing date", DAY, DAY + " + 86400"),
    ("piotroski", "us", "the P/B read cut on the period end", "FROM ratios_cache WHERE avail_epoch <= ?",
     "FROM ratios_cache WHERE filing_epoch <= ?"),
    ("piotroski", "hkse_2009", "every read a day late", DAY, DAY + " + 86400"),
    *[(topic, "hkse_2009", "the current year anchored on the rebalance date", F_SCORE_YEARS,
       F_SCORE_YEARS + '.replace("AND public_epoch > ", "AND filing_epoch + 45 * 86400 > ")')
      for topic in SHARED_AGE],
    *[(topic, "us", "the current income read cut on the period end", F_SCORE_YEARS,
       F_SCORE_YEARS + '.replace("WHERE avail_epoch <= ", "WHERE filing_epoch <= ", 1)') for topic in F_SCORES],
    *[(topic, "us", f"the {table.split('_')[0]} read cut on the period end", f"FROM {table}{gap}WHERE avail_epoch <= ?",
       f"FROM {table}{gap}WHERE filing_epoch <= ?")
      for topic, reads in F_SCORES.items() for table, gap in reads.items()],
    *[(topic, "nse", "every read a day late", DAY, DAY + " + 86400") for topic in F_SCORES],
    *[("oversold-quality", "later_profit", f"prices for the lines with a year of {label} in the data alone",
       "SELECT DISTINCT symbol FROM income_statement WHERE period = 'FY' AND {sym_filter_sql})", f"{sql})")
      for label, sql in (("profit", EARNED), ("cash", CASH), ("profit and one of cash", f"{EARNED} INTERSECT {CASH}"))],
    ("52-week-low", "age_bound", "the current year without the age bound", F_SCORE_YEARS,
     F_SCORE_YEARS + '.replace("AND public_epoch > ", "AND 0 < ")'),
    ("52-week-low", "age_bound", "a 401-day age bound", F_SCORE_YEARS,
     F_SCORE_YEARS + '.replace("AND public_epoch > ", "AND public_epoch + 86400 > ")'),
    ("dogs-of-dow", "us", "the Dow yield read cut on the period end", DOW_YIELD,
     DOW_YIELD.replace("avail_epoch", "filing_epoch")),
    ("dogs-of-dow", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("ev-ebitda", "us", "the metrics read cut on the period end", "FROM metrics_cache WHERE avail_epoch <= ?",
     "FROM metrics_cache WHERE filing_epoch <= ?"),
    ("ev-ebitda", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("net-debt-ebitda", "us", "the metrics read cut on the period end", "FROM metrics_cache WHERE avail_epoch <= ?",
     "FROM metrics_cache WHERE filing_epoch <= ?"),
    ("net-debt-ebitda", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("earnings-yield", "us", "the metrics read cut on the period end", "FROM metrics_cache WHERE avail_epoch <= ?",
     "FROM metrics_cache WHERE filing_epoch <= ?"),
    ("earnings-yield", "us", "the ratios read cut on the period end", "FROM ratios_cache WHERE avail_epoch <= ?",
     "FROM ratios_cache WHERE filing_epoch <= ?"),
    ("earnings-yield", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("peg-ratio", "us", "the metrics read cut on the period end", "FROM metrics_cache WHERE avail_epoch <= ?",
     "FROM metrics_cache WHERE filing_epoch <= ?"),
    ("peg-ratio", "us", "the ratios read cut on the period end", "FROM ratios_cache WHERE avail_epoch <= ?",
     "FROM ratios_cache WHERE filing_epoch <= ?"),
    ("peg-ratio", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("rd-efficiency", "us", "the income read cut on the period end", "FROM income_cache\n            WHERE avail_epoch <= ?",
     "FROM income_cache\n            WHERE filing_epoch <= ?"),
    ("rd-efficiency", "us", "the metrics read cut on the period end", "FROM metrics_cache\n            WHERE avail_epoch <= ?",
     "FROM metrics_cache\n            WHERE filing_epoch <= ?"),
    ("rd-efficiency", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("yield-gap", "us", "the metrics read cut on the period end", "FROM metrics_cache\n            WHERE avail_epoch <= ?",
     "FROM metrics_cache\n            WHERE filing_epoch <= ?"),
    ("yield-gap", "us", "the ratios read cut on the period end", "FROM ratios_cache\n            WHERE avail_epoch <= ?",
     "FROM ratios_cache\n            WHERE filing_epoch <= ?"),
    ("yield-gap", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("fcf-yield", "us", "the metrics read cut on the period end", "FROM metrics_cache WHERE avail_epoch <= ?",
     "FROM metrics_cache WHERE filing_epoch <= ?"),
    ("fcf-yield", "us", "the ratios read cut on the period end", "FROM ratios_cache WHERE avail_epoch <= ?",
     "FROM ratios_cache WHERE filing_epoch <= ?"),
    ("fcf-yield", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("high-yield", "us", "the ratios read cut on the period end", "FROM ratios_cache\n            WHERE avail_epoch <= ?",
     "FROM ratios_cache\n            WHERE filing_epoch <= ?"),
    ("high-yield", "us", "the metrics read cut on the period end", "FROM metrics_cache\n            WHERE avail_epoch <= ?",
     "FROM metrics_cache\n            WHERE filing_epoch <= ?"),
    ("high-yield", "us", "the cashflow read cut on the period end", "FROM cashflow_cache\n            WHERE avail_epoch <= ?",
     "FROM cashflow_cache\n            WHERE filing_epoch <= ?"),
    ("high-yield", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("dividend-coverage", "us", "the cashflow read cut on the period end", "FROM cashflow_cache WHERE avail_epoch <= ?",
     "FROM cashflow_cache WHERE filing_epoch <= ?"),
    ("dividend-coverage", "us", "the ratios read cut on the period end", "FROM ratios_cache WHERE avail_epoch <= ?",
     "FROM ratios_cache WHERE filing_epoch <= ?"),
    ("dividend-coverage", "us", "the metrics read cut on the period end", "FROM metrics_cache WHERE avail_epoch <= ?",
     "FROM metrics_cache WHERE filing_epoch <= ?"),
    ("dividend-coverage", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("interest-coverage", "us", "the metrics read cut on the period end", "FROM metrics_cache WHERE avail_epoch <= ?",
     "FROM metrics_cache WHERE filing_epoch <= ?"),
    ("interest-coverage", "us", "the ratios read cut on the period end", "FROM ratios_cache WHERE avail_epoch <= ?",
     "FROM ratios_cache WHERE filing_epoch <= ?"),
    ("interest-coverage", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("income-quality", "us", "the metrics read cut on the period end", "FROM metrics_cache WHERE avail_epoch <= ?",
     "FROM metrics_cache WHERE filing_epoch <= ?"),
    ("income-quality", "us", "the income read cut on the period end", "FROM income_cache WHERE avail_epoch <= ?",
     "FROM income_cache WHERE filing_epoch <= ?"),
    ("income-quality", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("magic-formula", "us", "the metrics read cut on the period end", "FROM metrics_cache\n            WHERE avail_epoch <= ?",
     "FROM metrics_cache\n            WHERE filing_epoch <= ?"),
    ("magic-formula", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("capex-efficiency", "us", "the metrics read cut on the period end", "FROM metrics_cache WHERE avail_epoch <= ?",
     "FROM metrics_cache WHERE filing_epoch <= ?"),
    ("capex-efficiency", "us", "the ratios read cut on the period end", "FROM ratios_cache WHERE avail_epoch <= ?",
     "FROM ratios_cache WHERE filing_epoch <= ?"),
    ("capex-efficiency", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("price-to-book", "us", "the ratios read cut on the period end", "FROM ratios_cache WHERE avail_epoch <= ?",
     "FROM ratios_cache WHERE filing_epoch <= ?"),
    ("price-to-book", "us", "the metrics read cut on the period end", "FROM metrics_cache WHERE avail_epoch <= ?",
     "FROM metrics_cache WHERE filing_epoch <= ?"),
    ("price-to-book", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("tangible-book", "us", "the balance read cut on the period end", "FROM balance_cache\n            WHERE avail_epoch <= ?",
     "FROM balance_cache\n            WHERE filing_epoch <= ?"),
    ("tangible-book", "us", "the metrics read cut on the period end", "FROM metrics_cache\n            WHERE avail_epoch <= ?",
     "FROM metrics_cache\n            WHERE filing_epoch <= ?"),
    ("tangible-book", "us", "the ratios read cut on the period end", "FROM ratios_cache\n            WHERE avail_epoch <= ?",
     "FROM ratios_cache\n            WHERE filing_epoch <= ?"),
    ("tangible-book", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("small-value", "us", "the ratios read cut on the period end", "FROM ratios_cache WHERE avail_epoch <= ?",
     "FROM ratios_cache WHERE filing_epoch <= ?"),
    ("small-value", "us", "the metrics read cut on the period end", "FROM metrics_cache WHERE avail_epoch <= ?",
     "FROM metrics_cache WHERE filing_epoch <= ?"),
    ("small-value", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("ev-ebitda-relative", "us", "the metrics read cut on the period end", "WHERE m.avail_epoch <= ?",
     "WHERE m.filing_epoch <= ?"),
    ("ev-ebitda-relative", "us", "the ratios read cut on the period end", "FROM ratios_cache\n            WHERE avail_epoch <= ?",
     "FROM ratios_cache\n            WHERE filing_epoch <= ?"),
    ("ev-ebitda-relative", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("low-vol-quality", "us", "the metrics read cut on the period end", "FROM metrics_cache\n            WHERE avail_epoch <= ?",
     "FROM metrics_cache\n            WHERE filing_epoch <= ?"),
    ("low-vol-quality", "us", "the ratios read cut on the period end", "FROM ratios_cache\n            WHERE avail_epoch <= ?",
     "FROM ratios_cache\n            WHERE filing_epoch <= ?"),
    ("low-vol-quality", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("owner-earnings", "us", "the income read cut on the period end", "FROM income_cache WHERE avail_epoch <= ?",
     "FROM income_cache WHERE filing_epoch <= ?"),
    ("owner-earnings", "us", "the cash-flow read cut on the period end", "FROM cashflow_cache WHERE avail_epoch <= ?",
     "FROM cashflow_cache WHERE filing_epoch <= ?"),
    ("owner-earnings", "us", "the metrics read cut on the period end", "FROM metrics_cache WHERE avail_epoch <= ?",
     "FROM metrics_cache WHERE filing_epoch <= ?"),
    ("owner-earnings", "us", "the ratios read cut on the period end", "FROM ratios_cache WHERE avail_epoch <= ?",
     "FROM ratios_cache WHERE filing_epoch <= ?"),
    ("owner-earnings", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("ev-ebitda-relative", "no_fy", "an empty FY cache left untyped",
     "typed_if_empty(con, table_name, count, FY_COLUMNS[table_name])", "None"),
    ("low-vol-quality", "no_fy", "an empty metrics cache left untyped",
     'typed_if_empty(con, "metrics_cache", count,', 'print(con, "metrics_cache", count,'),
    ("altman-z", "us", "the balance read cut on the period end", 'FROM balance_cache WHERE avail_epoch <= ?',
     'FROM balance_cache WHERE filing_epoch <= ?'),
    ("altman-z", "us", "the income read cut on the period end", 'FROM income_cache WHERE avail_epoch <= ?',
     'FROM income_cache WHERE filing_epoch <= ?'),
    ("altman-z", "us", "the metrics read cut on the period end", 'FROM metrics_cache WHERE avail_epoch <= ?',
     'FROM metrics_cache WHERE filing_epoch <= ?'),
    ("altman-z", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("asset-light", "us", "the income read cut on the period end", 'FROM income_cache WHERE avail_epoch <= ?',
     'FROM income_cache WHERE filing_epoch <= ?'),
    ("asset-light", "us", "the balance read cut on the period end", 'FROM balance_cache WHERE avail_epoch <= ?',
     'FROM balance_cache WHERE filing_epoch <= ?'),
    ("asset-light", "us", "the cash-flow read cut on the period end", 'FROM cashflow_cache WHERE avail_epoch <= ?',
     'FROM cashflow_cache WHERE filing_epoch <= ?'),
    ("asset-light", "us", "the metrics read cut on the period end", 'FROM metrics_cache WHERE avail_epoch <= ?',
     'FROM metrics_cache WHERE filing_epoch <= ?'),
    ("asset-light", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("roe-dupont", "us", "the income read cut on the period end", 'FROM income_cache WHERE avail_epoch <= ?',
     'FROM income_cache WHERE filing_epoch <= ?'),
    ("roe-dupont", "us", "the balance read cut on the period end", 'FROM balance_cache WHERE avail_epoch <= ?',
     'FROM balance_cache WHERE filing_epoch <= ?'),
    ("roe-dupont", "us", "the metrics read cut on the period end", 'FROM metrics_cache WHERE avail_epoch <= ?',
     'FROM metrics_cache WHERE filing_epoch <= ?'),
    ("roe-dupont", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("graham-timing", "nse", "the income read cut on the period end",
     'FROM income_cache\n            WHERE avail_epoch <= ?',
     'FROM income_cache\n            WHERE filing_epoch <= ?'),
    ("graham-timing", "nse", "the balance read cut on the period end",
     'FROM balance_cache\n            WHERE avail_epoch <= ?',
     'FROM balance_cache\n            WHERE filing_epoch <= ?'),
    ("graham-timing", "nse", "the metrics read cut on the period end",
     'FROM metrics_cache\n            WHERE avail_epoch <= ?',
     'FROM metrics_cache\n            WHERE filing_epoch <= ?'),
    ("graham-timing", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("graham-timing", "age_bound", "the income read without the age bound",
     "FROM income_cache\n            WHERE avail_epoch <= ? AND public_epoch > ?",
     "FROM income_cache\n            WHERE avail_epoch <= ? AND ? IS NOT NULL"),
    ("graham-timing", "age_bound", "the balance read without the age bound",
     "FROM balance_cache\n            WHERE avail_epoch <= ? AND public_epoch > ?",
     "FROM balance_cache\n            WHERE avail_epoch <= ? AND ? IS NOT NULL"),
    ("graham-timing", "age_bound", "the metrics read without the age bound",
     "FROM metrics_cache\n            WHERE avail_epoch <= ? AND public_epoch > ?",
     "FROM metrics_cache\n            WHERE avail_epoch <= ? AND ? IS NOT NULL"),
    ("graham-timing", "age_bound", "a 365-day age bound", "MAX_PUBLIC_AGE_DAYS = 400", "MAX_PUBLIC_AGE_DAYS = 365"),
    ("graham-timing", "age_bound", "a 401-day age bound", "MAX_PUBLIC_AGE_DAYS = 400", "MAX_PUBLIC_AGE_DAYS = 401"),
    ("graham-timing", "age_bound", "the age bound counted 445 days from a 120-day market's period end",
     "timedelta(days=MAX_PUBLIC_AGE_DAYS))", "timedelta(days=445)) + 120 * 86400"),
    ("pe-mean-revert", "us", "the ratios read cut on the period end", 'WHERE r.avail_epoch <= ?',
     'WHERE r.filing_epoch <= ?'),
    ("pe-mean-revert", "us", "the metrics read cut on the period end",
     'FROM metrics_cache\n            WHERE avail_epoch <= ?',
     'FROM metrics_cache\n            WHERE filing_epoch <= ?'),
    ("pe-mean-revert", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("price-to-sales", "us", "the metrics read cut on the period end", "FROM metrics_cache WHERE avail_epoch <= ?",
     "FROM metrics_cache WHERE filing_epoch <= ?"),
    ("price-to-sales", "us", "the ratios read cut on the period end", "FROM ratios_cache WHERE avail_epoch <= ?",
     "FROM ratios_cache WHERE filing_epoch <= ?"),
    ("price-to-sales", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("dcf-discount", "us", "the cash-flow read cut on the period end",
     "FROM fcf_cache\n            WHERE avail_epoch <= ?", "FROM fcf_cache\n            WHERE filing_epoch <= ?"),
    ("dcf-discount", "us", "the metrics read cut on the period end",
     "FROM metrics_cache\n            WHERE avail_epoch <= ?", "FROM metrics_cache\n            WHERE filing_epoch <= ?"),
    ("dcf-discount", "nse", "every read a day late", DAY, DAY + " + 86400"),
    ("graham-number", "us", "the metrics read cut on the period end",
     "FROM metrics_cache\n            WHERE avail_epoch <= ?", "FROM metrics_cache\n            WHERE filing_epoch <= ?"),
    ("graham-number", "nse", "every FY read a day late", "return sql, [target_epoch,", "return sql, [target_epoch + 86400,"),
    ("graham-net-net", "us", "the metrics read cut on the period end",
     "FROM metrics_cache\n            WHERE avail_epoch <= ?", "FROM metrics_cache\n            WHERE filing_epoch <= ?"),
    ("graham-net-net", "nse", "every FY read a day late", "return sql, [target_epoch,", "return sql, [target_epoch + 86400,"),
    # The F-Score's current year needs all three statements made public in the 400 days: a US line's year before
    # D is 421 days old, so a cut on one current read alone moves no US book, and those cuts run on NSE.
    *[("dividend-sustainability", leg, f"the {name} read cut on the period end", f"FROM {table} WHERE avail_epoch <= ?{tail}",
       f"FROM {table} WHERE filing_epoch <= ?{tail}")
      for leg, name, table, tail in (("us", "ratios", "ratios_cache", ""), ("us", "cash-flow", "cashflow_cache", "\n"),
                                     ("us", "metrics", "metrics_cache", ""),
                                     ("nse", "current cash-flow", "cashflow_cache", " AND public_epoch > ?"),
                                     ("nse", "current income", "income_cache", " AND public_epoch > ?"),
                                     ("nse", "current balance", "balance_cache", " AND public_epoch > ?"))],
    ("dividend-sustainability", "nse", "every read a day late", DAY, DAY + " + 86400"),
    *[("low-debt", "us", f"the {name} read cut on the period end", f"FROM {table}\n            WHERE avail_epoch <= ?",
       f"FROM {table}\n            WHERE filing_epoch <= ?")
      for name, table in (("income", "income_cache"), ("balance", "balance_cache"), ("cash-flow", "cashflow_cache"),
                          ("ratios", "ratios_cache"), ("metrics", "metrics_cache"))],
    ("low-debt", "nse", "every read a day late", DAY, DAY + " + 86400"),
    *[(topic, "us", f"the {table.split('_')[0]} read cut on the period end", f"FROM {table}\n            WHERE avail_epoch <= ?",
       f"FROM {table}\n            WHERE filing_epoch <= ?")
      for topic in ETF_TOPICS for table in ("metrics_cache", "ratios_cache")],
    *[(topic, "nse", "every read a day late", DAY, DAY + " + 86400") for topic in ETF_TOPICS],
    *[("dcf-threshold", "us", f"the {table.split('_')[0]} read cut on the period end",
       f"FROM {table}\n            WHERE avail_epoch <= ?", f"FROM {table}\n            WHERE filing_epoch <= ?")
      for table in ("cashflow_cache", "metrics_cache", "ratios_cache")],
    ("dcf-threshold", "nse", "every read a day late", DAY, DAY + " + 86400"),
    *[("trending-value", "us", f"the {table.split('_')[0]} read cut on the period end",
       f"FROM {table} WHERE avail_epoch <= ?", f"FROM {table} WHERE filing_epoch <= ?")
      for table in ("ratios_cache", "metrics_cache", "cf_cache")],
    ("trending-value", "nse", "every read a day late", DAY, DAY + " + 86400"),
    *[(topic, "us", f"the {table.split('_')[0]} read cut on the period end",
       f"FROM {table}\n            WHERE avail_epoch <= ?", f"FROM {table}\n            WHERE filing_epoch <= ?")
      for topic, tables in MOMENTUM_READS.items() for table in tables],
    *[(topic, "nse", "every read a day late", DAY, DAY + " + 86400")
      for topic in (*MOMENTUM_READS, "garp", "small-cap", *YEAR_WINDOWS, *YEAR_PAIRS, *NEWEST_ROWS, *AGE_READS, "revenue-accel",
                    "earnings-consistency", "cash-conversion", "defensive-quality") if topic != "cyclical-timing"],
    *[(topic, "split_year" if table in SPLIT_YEAR.get(topic, ()) else "us",
       f"the {table.split('_')[0]} read cut on the period end", f"FROM {table}{gap}WHERE avail_epoch <= ?",
       f"FROM {table}{gap}WHERE filing_epoch <= ?") for topic, reads in {**YEAR_WINDOWS, **NEWEST_ROWS}.items()
      for table, gap in reads.items()],
    *[(topic, "split_year", "an income year paired with another year's balance sheet",
       f"\n{gap}AND ABS(bs.filing_epoch - inc.filing_epoch) < 180 * 86400", "")
      for topic, gap in (("sustained-roic", " " * 20), ("working-capital", " " * 16))],
    *[(topic, "split_year", f"the {which} balance sheet within 180 days taken",
       f"{before}ABS(bs.filing_epoch - inc.filing_epoch), bs", f"{before}{order}, bs")
      for topic, before in (("sustained-roic", "ORDER BY "), ("working-capital", " " * 20))
      for which, order in (("farthest", "-ABS(bs.filing_epoch - inc.filing_epoch)"), ("newest", "bs.filing_epoch DESC"),
                           ("oldest", "bs.filing_epoch"))],
    ("sustained-roic", "split_year", "every balance sheet within 180 days taken", "WHERE near = 1", "WHERE near >= 1"),
    *[(topic, "us", f"the {table.split('_')[0]} read cut on the period end", f"FROM {table} WHERE avail_epoch <= ?",
       f"FROM {table} WHERE filing_epoch <= ?") for topic in ("garp", "small-cap")
      for table in ("income_cache", "metrics_cache", "ratios_cache")],
    *[(topic, "us", f"the {table.split('_')[0]} read cut on the period end",
       f"FROM {table}\n            WHERE avail_epoch <= ?", f"FROM {table}\n            WHERE filing_epoch <= ?")
      for topic, tables in (("revenue-accel", ("metrics_cache", *STALE_READS)), ("cash-conversion", ("metrics_cache",)),
                            ("earnings-consistency", ("metrics_cache", *STALE_READS))) for table in tables],
    *[(topic, "stale", f"the {table.split('_')[0]} read's window counted from the period end",
       f"FROM {table}\n            WHERE avail_epoch <= ? AND public_epoch > ?",
       f"FROM {table}\n            WHERE avail_epoch <= ? AND filing_epoch > ?")
      for topic in ("revenue-accel", "earnings-consistency") for table in STALE_READS],
    *[(topic, "split_year" if table in SPLIT_YEAR.get(topic, ()) else "us",
       f"the {table.split('_')[0]} read cut on the period end",
       f"FROM {table}\n            WHERE avail_epoch <= ?", f"FROM {table}\n            WHERE filing_epoch <= ?")
      for topic, tables in YEAR_PAIRS.items() for table in tables],
    *[(topic, "hkse_2009", "the year before anchored on the rebalance date", PRIOR_CALL, prior_edit(
        f'.replace("{PRIOR_WINDOW}", "t.filing_epoch <= {ep(date(2010, 4, 15) - timedelta(days=410))}")')) for topic in YEAR_PAIRS],
    *[(topic, "prior_year", f"the year-before window's {end} at {days} days", call, edited(**{end: days}))
      for topic, (call, edited) in YEARS_READ.items()
      for end, days in (("min_days", 1), ("min_days", 301), ("max_days", 429), ("max_days", 800))],
    *[(topic, "prior_year", label, call, edited(edit)) for topic, (call, edited) in YEARS_READ.items() for label, edit in (
        ("the oldest row in the window taken as the year before", EARLIEST),
        ("a year before in any currency taken", ANY_CURRENCY), ("a year before in no currency never taken", NULLS_APART))],
    *[(topic, "prior_year", "the newest year's currency tie-break flipped", prefix + TIE, prefix + FLIPPED)
      for topic in (*YEAR_PAIRS, "ocf-growth")
      for prefix in [", " if topic in ("deleveraging", "cyclical-timing") else ""]],
    *[(topic, "prior_year", "the newest year's currency tie-break flipped", "year_chain_sql(", chain_edit(FLIP_TIE))
      for topic in YEAR_CHAINS],
    *[(topic, "prior_year", "a missing last year let through", "year_chain_sql(",
       chain_edit(f""".replace("fy{years}.prior_guard || '_fy{years}'", "NULL")""")) for topic, years in YEAR_CHAINS.items() if years > 1],
    *[(topic, "prior_year", f"the test {test} dropped", test, "? IS NOT NULL" if "?" in test else "TRUE")
      for topic, tests in FLOOR_TESTS.items() for test in tests],
    *[(topic, "picks", label, text, fault) for topic, faults in PICK_FAULTS.items() for label, text, fault in faults],
    *[(topic, "prior_year", "the guard not told", "record_unpaired(guard,", "record_unpaired(None,")
      for topic in (*PAIRED, *SHARED_AGE)],
    ("piotroski", "prior_year", "the P/B ranking over paired lines alone", "rat.priceToBookRatio > 0",
     "rat.priceToBookRatio > 0 AND rat.symbol IN (SELECT symbol FROM year_guard WHERE prior_guard IS NULL)"),
    *[(topic, "prior_year", "a line with no year before scored", PAIRED_LINES, PAIRED_LINES[:-1] + ', "IS NOT NULL OR TRUE")')
      for topic in SHARED_AGE],
    *[(topic, "prior_year", "the guard told after the F-Score cut", COUNTED_LINES,
       COUNTED_LINES.replace("candidates", 'f"SELECT * FROM ({candidates}) WHERE f_score >= 7"')) for topic in ("qarp", "oversold-quality")],
    *[(topic, "prior_year", f"the F-Score cut {what}", cut, new) for topics, cut, news in (
        (("qarp", "oversold-quality"), "AND f_score >= ?", ("AND ? IS NOT NULL", "AND f_score > ?")),
        (("52-week-low",), "if score >= PIOTROSKI_MIN", ("if True", "if score > PIOTROSKI_MIN")))
      for topic in topics for what, new in zip(("dropped", "over 7"), news)],
    *[(topic, "prior_year", "a line with no year before counted in its group", f"AND {test}",
       f"AND ({test} OR {test.split('.')[0]}.prior_guard IS NOT NULL)") for topic, test in GROUPS.items()],
    *[(topic, "guard_block", "the guard not told", "record_unpaired(guard,", "record_unpaired(None,")
      for topic in ("low-debt", "dividend-sustainability")],
    *[(topic, "guard_block", "the block left out of the results", '"prior_year_guard": guard.block()', '"no_guard": guard.block()')
      for topic in GUARDED],
    *[(topic, "age_bound", "the current year read without the age bound",
       f"FROM {table}\n            WHERE avail_epoch <= ? AND public_epoch > ?",
       f"FROM {table}\n            WHERE avail_epoch <= ? AND ? IS NOT NULL") for topic, table in CURRENT_YEAR.items()],
    *[(topic, "age_bound", f"a {days}-day age bound", "MAX_PUBLIC_AGE_DAYS = 400", f"MAX_PUBLIC_AGE_DAYS = {days}")
      for topic in CURRENT_YEAR for days in (365, 401)],
    ("working-capital", "negative_wc", "years of negative working capital not loaded",
     "              AND totalCurrentLiabilities IS NOT NULL\n",
     "              AND totalCurrentLiabilities IS NOT NULL\n              AND totalCurrentAssets > totalCurrentLiabilities\n"),
    # fcf-conversion's late income row pairs with no cash-flow row: test_fcf_conversion_selection.py cuts it alone.
    *[(topic, "us", f"the {table.split('_')[0]} read cut on the period end", cut, cut.replace("avail_epoch <=", "filing_epoch <="))
      for topic, reads in AGE_READS.items() for table, cut in reads.items() if (topic, table) != ("fcf-conversion", "income_cache")],
    # fcf-conversion's cash-flow and income rows leave together: test_fcf_conversion_selection.py bounds each alone.
    *[(topic, "age_bound", f"the {table.split('_')[0]} read without the age bound", cut, cut.rsplit(" AND ", 1)[0] + " AND ? IS NOT NULL")
      for topic, reads in AGE_READS.items() for table, cut in reads.items()
      if (topic, table) not in (("fcf-conversion", "cashflow_cache"), ("fcf-conversion", "income_cache"))],
    *[(topic, "age_bound", f"a {days}-day age bound", "MAX_PUBLIC_AGE_DAYS = 400", f"MAX_PUBLIC_AGE_DAYS = {days}")
      for topic in AGE_READS for days in (365, 401)],
    ("defensive-quality", "us", "the metrics read cut on the period end", "WHERE m.avail_epoch <= ?", "WHERE m.filing_epoch <= ?"),
    ("defensive-quality", "us", "the ratios read cut on the period end", "FROM ratios_cache\n            WHERE avail_epoch <= ?",
     "FROM ratios_cache\n            WHERE filing_epoch <= ?"),
    ("deleveraging", "us", "the metrics read cut on the period end", "WHERE m.avail_epoch <= ?", "WHERE m.filing_epoch <= ?"),
    *[("cyclical-timing", "us", f"the {name}'s cap read cut on the period end", f"WHERE m.avail_epoch <= ?{tail}",
       f"WHERE m.filing_epoch <= ?{tail}") for name, tail in (("signal", "\n        )\n        SELECT\n            {cols}"),
                                                             ("screen", "\n        )\n        SELECT rc.symbol, km.cap_used"))],
    *[("cyclical-timing", "nse", f"every read of the {name} a day late",
       f"params = [target_epoch, oldest_epoch, target_epoch, mktcap_min{tail}]",
       f"params = [target_epoch + 86400, oldest_epoch, target_epoch + 86400, mktcap_min{tail}]")
      for name, tail in (("signal", ""), ("screen", ", ROE_MIN"))],
    ("ocf-growth", "split_year", "a cash-flow year paired with another year's net income",
     "\n                AND ABS(ni.filing_epoch - ocf.filing_epoch) < 180 * 86400", ""),
    ("ocf-growth", "split_year", "the farthest net income within 180 days taken",
     "ABS(ni.filing_epoch - ocf.filing_epoch), ni.filing_epoch DESC,",
     "ABS(ni.filing_epoch - ocf.filing_epoch) DESC, ni.filing_epoch DESC,"),
    ("revenue-surprise", "quarter_lag", "the quarterly read a day early", "timedelta(days=45)", "timedelta(days=44)"),
    ("revenue-surprise", "quarter_lag", "the quarterly read a day late", "timedelta(days=45)", "timedelta(days=46)"),
    ("sector-pe-compression", "nse", "every read a day late", "[as_of_epoch, window_start, as_of_epoch]",
     "[as_of_epoch + 86400, window_start, as_of_epoch + 86400]"),
    ("sp500-survivorship", "nse", "every read a day late", "[target_epoch, target_epoch]).fetchall()\n\n    con.execute",
     "[target_epoch + 86400] * 2).fetchall()\n\n    con.execute"),
    *[("sp500-survivorship", "us", f"the {name} read cut on the period end", f"WHERE {t}.avail_epoch <= ?",
       f"WHERE {t}.filing_epoch <= ?") for name, t in (("P/E", "r"), ("cap", "m"))],
    ("sector-pe-compression", "us", "the newest year's read cut on the period end", "WHERE avail_epoch <= ?",
     "WHERE filing_epoch <= ?"),
    ("sector-pe-compression", "us", "the yearly read cut on the period end", "WHERE avail_epoch > ? AND avail_epoch < ?",
     "WHERE avail_epoch > ? AND filing_epoch < ?"),
    ("sector-pe-compression", "stale", "the yearly read's window counted from the period end",
     "WHERE avail_epoch > ? AND avail_epoch < ?", "WHERE filing_epoch > ? AND avail_epoch < ?"),
    *[("sector-pe-compression", "split_year", f"the joined row dated by its {name} alone",
       "GREATEST(r.avail_epoch, m.avail_epoch)", f"{alias}.avail_epoch") for name, alias in (("P/E", "r"), ("cap", "m"))],
]


def fetch_events(mod, topic, client, exchanges, rules):
    """An event topic's fetch: its connection, or None when it holds too few events."""
    if topic not in ("ma-arbitrage", "stock-split"):
        # Any fall is a dip: post-earnings-dip needs thirty after its cap filter.
        return mod.fetch_data(client, exchanges, **screens._accepted_kwargs(mod.fetch_data, {**rules, "min_dip": 0}))
    args = argparse.Namespace(exchanges=exchanges, min_mktcap=rules["mktcap_min"], start_year=mod.DEFAULT_START_YEAR,
                              end_year=mod.DEFAULT_END_YEAR, min_ratio=1.5, max_ratio=25.0, include_funds=False)
    if topic == "ma-arbitrage":
        return mod.fetch_data(client, args)
    con = duckdb.connect()
    mod.fetch_splits_and_prices(client, con, args, False)
    return con


def book(mod, topic, rows, exchanges, seed, day=D, verbose=False, whole=False, every=False, cached=None, guard=None):
    """The topic's selection on day from a warehouse of rows: its rows as tuples, figures rounded to 9 places. An
    event topic's: the events its cap filter keeps. whole runs the topic's screen_stocks where SELECT names a part
    of it. every keeps the rows in their order, a topic's signal first; cached is called with the filled caches;
    guard goes to a selector that takes one."""
    rules = {"mktcap_min": get_mktcap_threshold(exchanges), "guard": guard}
    if topic in EVENTS:
        with contextlib.redirect_stdout(io.StringIO()):
            con = fetch_events(mod, topic, EmptyBytesClient(Warehouse(rows, seed)), exchanges, rules)
        got = sorted(con.execute(f"SELECT * FROM {EVENTS[topic]}").fetchall()) if con else []
        if verbose:
            print(f"      seed {seed}: {len(got)} events, on the day {[r for r in got if r[1] == day]}")
        return got
    if hasattr(mod, "leg_rules"):
        rules.update(mod.leg_rules(exchanges, **screens._accepted_kwargs(mod.leg_rules,{"data_checks": "uncapped"})))
    selector, extra = SELECT[topic](mod, exchanges) if topic in SELECT and not whole else (
        getattr(mod, "select", None) or mod.screen_stocks, {})
    try:
        dates = screens.window_dates(mod, day, day + timedelta(days=60))
    except AttributeError:
        dates = [day]
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        client = FakeClient(Warehouse(rows, seed))
        if topic == "sector-pe-compression":   # one universe, the S&P 500
            con = mod.fetch_data_via_api(client, dates, day.year)
        elif topic == "sp500-survivorship":
            con = mod.fetch_data(client, dates)
        else:
            con = mod.fetch_data_via_api(client, exchanges, dates, **screens._accepted_kwargs(mod.fetch_data_via_api, rules))
        if con is None:
            return []
        if cached:
            cached(con)
        result = selector(con, day, **screens._accepted_kwargs(selector, {**rules, "offset_days": 1, **extra}))
    if hasattr(mod, "select"):
        result = [("signal", *result[0].values()), *(result[1] or [])] if every else result[1]
    if isinstance(result, dict):   # {symbol: (figures) or {name: figure}}
        result = [(k, *(v.values() if isinstance(v, dict) else v)) for k, v in result.items()]
    rows = [(r,) if isinstance(r, str) else r for r in result or []]    # qarp's book is a list of symbols
    got = [tuple(round(v, 9) if isinstance(v, float) else v for v in r) for r in rows]
    got = got if every else sorted(got)
    if verbose:
        print(f"      seed {seed}: {got}")
    return got


def rising_dividends(lines, day):
    """A quarterly dividend per line from ten years before day's year, each year's 8% above the year before's."""
    return {"dividend_calendar": [
        {"symbol": s, "date": date(y, m, 15).isoformat(), "adjDividend": round(0.05 * 1.08 ** (y - day.year), 6),
         "dividend": round(0.05 * 1.08 ** (y - day.year), 6)}
        for s in lines for y in range(day.year - 10, day.year + 1) for m in (2, 5, 8, 11) if date(y, m, 15) < day]}


def rising_yield(table, symbol, period_end):
    """FY columns whose vendor yield agrees with dividends paid over the cap and rises each year, faster each year, from
    a cap of the line's own, as does the dividend per share, with a payout and ROE that pass rising-yield's
    screen."""
    # The two grids are ten years apart. Use the same rising series on both.
    k, i = (period_end.year - D.year + 5) % 10, int(symbol[1:])
    cap, y = 1e10 * (1 + i) * (1 + 0.1 * k), 0.02 + (0.003 + 0.001 * i) * k * k
    return {"key_metrics": {"marketCap": cap, "returnOnEquity": 0.15},
            "financial_ratios": {"dividendYield": y, "dividendPerShare": 0.2 * 1.1 ** k, "dividendPayoutRatio": 0.4},
            "cash_flow_statement": {"commonDividendsPaid": -y * cap}}.get(table, {})


def cash_turning(table, symbol, period_end):
    """Free cash flow that is negative in the year before D's alone: the US leg's book is then the probe line on its
    year before (the others fail the FCF screen), which a read of the probe's latest year before it is readable
    changes, by its cap or its FCF."""
    return {"freeCashFlow": -1e9 if period_end.year == D.year - 1 else 1e9} if table == "cash_flow_statement" else {}


def dow_and_fx(lines, day):
    """dogs-of-dow's US universe (dowjones_constituent: the leg's lines) and a flat USDxxx close each weekday for
    every currency a scenario's lines are in, so a pooled book can restate their caps in USD."""
    days = weekdays(date(day.year - 4, 1, 1), day + timedelta(days=60))
    return {"dowjones_constituent": [{"symbol": s} for s in lines],
            "forex_prices_daily": [{"symbol": f"USD{c}", "date": d.isoformat(), "dateEpoch": ep(d), "close": px}
                                   for c, px in (("INR", 80.0), ("CAD", 1.3), ("HKD", 7.8)) for d in days]}


def events(lines, day):
    """An event on each line every two weeks over the four years to day, in the table each event topic reads: an
    earnings beat, an upgrade, two more bullish ratings, a 2-for-1 split and a deal to buy the next line."""
    days = [(k, day - timedelta(days=14 * k)) for k in range(104)]
    on = [(i, s, {"symbol": s, "date": d.isoformat(), "dateEpoch": ep(d)}, k)
          for i, s in enumerate(lines) for k, d in days]
    return {"earnings_surprises": [{**r, "epsActual": 1.1 + 0.1 * i, "epsEstimated": 1.0} for i, _, r, _ in on],
            "stock_grade": [{**r, "gradingCompany": "G", "previousGrade": "Hold", "newGrade": "Buy",
                             "action": "upgrade"} for _, _, r, _ in on],
            "grades_historical": [{**r, "analystRatingsStrongBuy": 2 * (104 - k), "analystRatingsBuy": 0,
                                   "analystRatingsSell": 0, "analystRatingsStrongSell": 0} for _, _, r, k in on],
            "splits_calendar": [{**r, "numerator": 2, "denominator": 1} for _, _, r, _ in on],
            "mergers_acquisitions_latest": [{"symbol": s, "targetedSymbol": lines[(i + 1) % len(lines)],
                                             "transactionDate": r["date"]} for i, s, r, _ in on]}


def quarters(lines, day):
    """Eight quarters of revenue per line (income_statement), each above its estimate (analyst_estimates), the newest
    ended 50 days before day: revenue-surprise reads a quarter 45 days after its end."""
    on = [(i, {"symbol": s, "date": d.isoformat(), "dateEpoch": ep(d)}) for i, s in enumerate(lines)
          for d in (day - timedelta(days=50 + 91 * k) for k in range(8))]
    return {"income_statement": [{**r, "period": "Q1", "revenue": 1.1e9 + 1e7 * i} for i, r in on],
            "analyst_estimates": [{**r, "period": "quarter", "revenueAvg": 1e9} for _, r in on]}


def sp500(lines, day):
    """The leg's lines as the S&P 500, four to a sector, since a sector's P/E needs three, and one past change."""
    return {"sp500_constituent": [{"symbol": s, "sector": ("Industrials", "Utilities")[i // 4]}
                                  for i, s in enumerate(lines)],
            "historical_sp500_constituent": [{"symbol": lines[0], "removedTicker": "GONE", "dateAddedEpoch": ep(day),
                                              "addedSecurity": lines[0], "removedSecurity": "Gone"}]}


def etf_holders(lines, day):
    """Each line held by five to eight ETFs (etf_holder, a weight and a value per ETF that differ by line) and a TTM
    cap (key_metrics_ttm) that keeps each line's ETF ownership under one."""
    return {"etf_holder": [{"symbol": f"E{j}", "asset": s, "weightPercentage": 1 + 0.3 * i + 0.1 * j,
                            "marketValue": 1e6 * (i + 1) * (j + 1)}
                           for i, s in enumerate(lines) for j in range(5 + i % 4)],
            "key_metrics_ttm": [{"symbol": s, "marketCap": 1e12} for s in lines]}


def big_cap(table, symbol, period_end):
    """A cap over every market's floor that moves with the period end, so a probe's new year moves its line's cap."""
    return {"marketCap": 5e10 * (1 + period_end.toordinal() % 97 / 97)} if table == "key_metrics" else {}


def trending(table, symbol, period_end):
    """FY columns that pass trending-value's screen on every line, which its eight-stock floor needs: a cap inside
    each market's small/mid band that moves with the period end, a P/E that rises by the line and jumps in odd
    years, so a probe's year moves its value rank, and a negative operating cash flow on L0's year two before D's,
    so L0's book is empty until its year before D's is read."""
    k = int(symbol[1:])
    return {"key_metrics": {"marketCap": 1.1e9 * (1 + 0.3 * (period_end.toordinal() % 97) / 97),
                            "evToEBITDA": 8.0, "returnOnEquity": 0.15},
            "financial_ratios": {"priceToEarningsRatio": 4.0 + 2 * k + 6 * (period_end.year % 2),
                                 "priceToBookRatio": 1.5, "debtToEquityRatio": 0.5},
            "cash_flow_statement": {"operatingCashFlow": -1e9 if k == 0 and period_end.year == D.year - 2 else 1e9},
            }.get(table, {})


def cheap_by_line(table, symbol, period_end):
    """improving, with a P/B that rises by the line, lowest on L0, and by 1 a year with the row's age: piotroski's value
    fifth is then the lines with the newest readable year, so a probe's year read early moves its line into it."""
    age = (date(D.year + 1, 1, 1) - period_end).days / 365
    pb = {"priceToBookRatio": 0.5 + 0.1 * int(symbol[1:]) + age} if table == "financial_ratios" else {}
    return {**improving(table, symbol, period_end), **pb}


def held(steady):
    """A shape: big_cap's cap and steady's {table: columns}."""
    return lambda table, symbol, period_end: {**big_cap(table, symbol, period_end), **steady.get(table, {})}


def alternating(flip_table, on, off, steady):
    """A shape: big_cap's cap, steady's {table: columns} that pass the topic's screen, and flip_table's columns `on`
    (passing) in alternate years, offset by the line, else `off`: a line's newest year read early or late then
    moves it in or out of the book, and on half the lines its year before is in it, so another table's row read
    early moves its cap there."""
    def shape(table, symbol, period_end):
        cols = held(steady)(table, symbol, period_end)
        if table == flip_table:
            cols.update(on if (period_end.year + int(symbol[1:])) % 2 else off)
        return cols
    return shape


def every_third(shape, table, on, off, phase=0):
    """shape, with table's columns `off` (failing) every third year, offset by the line and by phase, else `on`: a
    row of that table read early or late then moves its line in or out of the book too, apart from shape's own
    flip."""
    def thirds(t, symbol, period_end):
        cols = shape(t, symbol, period_end)
        if t == table:
            cols.update(off if (period_end.year + int(symbol[1:])) % 3 == phase else on)
        return cols
    return thirds


def small_cap(shape):
    """shape, with a cap that rises by the line from 2e8 (L0) and moves with the period end as big_cap's does: some
    lines sit inside each market's small-cap band."""
    def small(table, symbol, period_end):
        cols = shape(table, symbol, period_end)
        if table == "key_metrics":
            cols["marketCap"] = 2e8 * (1 + int(symbol[1:])) * (1 + period_end.toordinal() % 97 / 97)
        return cols
    return small


def yearly(shape, table, column, step):
    """shape, with table's column starting at 1e9 before 2001 and multiplied each year by step(year + the line)."""
    def grown(t, symbol, period_end):
        cols = shape(t, symbol, period_end)
        if t == table:
            cols[column] = 1e9 * math.prod(step(y + int(symbol[1:])) for y in range(2001, period_end.year + 1))
        return cols
    return grown


def cycling(table, symbol, period_end):
    """big_cap's cap and a cash conversion cycle of 10 days on L0 to 80 on L7, up 3 days a year and down 6 every third,
    offset by the line."""
    i = int(symbol[1:])
    cycle = {"cashConversionCycle": 10.0 * (i + 1) + 3 * ((period_end.year + i) % 3)} if table == "key_metrics" else {}
    return {**big_cap(table, symbol, period_end), **cycle}


def margins(table, symbol, period_end):
    """big_cap's cap and an operating margin of 10% to 38% by the line and the year: revenue is an integer, so a row whose
    floats prior_year multiplies has another margin."""
    i = int(symbol[1:])
    income = {"revenue": 10 ** 10, "operatingIncome": 1e9 * (1 + 0.1 * i + 0.7 * ((period_end.year + i) % 4))}
    return {**big_cap(table, symbol, period_end), **(income if table == "income_statement" else {})}


def growth_screen(ratios):
    """A shape for a revenue-growth screen: big_cap's cap, a passing ROE and net income, ratios, revenue up 30% in
    alternate years, offset by the line, and 2% in the others, and a D/E that fails every third year: of L0 to L3,
    L1 and L3 are in the us scenario's book without their own probe, and L1's D/E fails in the probe's year."""
    steady = held({"key_metrics": {"returnOnEquity": 0.2}, "income_statement": {"netIncome": 1e9},
                   "financial_ratios": ratios})
    return every_third(yearly(steady, "income_statement", "revenue", lambda k: 1.3 if k % 2 else 1.02),
                       "financial_ratios", {"debtToEquityRatio": 0.5}, {"debtToEquityRatio": 3.0}, phase=1)


def by_line(table, column):
    """A shape: table's column rising by the line, 2 on L0 to 16 on L7, a passing ROE and big_cap's cap: the lines
    under a share of their sector's median are then in the book whatever year each reads, so a probe's year read
    early moves its cap there."""
    def shape(t, symbol, period_end):
        cols = big_cap(t, symbol, period_end)
        if t == "key_metrics":
            cols["returnOnEquity"] = 0.2
        if t == table:
            cols[column] = 2.0 + 2 * int(symbol[1:])
        return cols
    return shape


def cheap_one_year_in_four(table, symbol, period_end):
    """A P/B inside price-to-book's band one year in four, offset by the line, else above it, a passing ROE and
    big_cap's cap. Its fetch keeps only the rows inside the band, so a line falls back to its last cheap year: an
    alternating P/B never moves its book, and a line's one cheap year read early does."""
    cols = big_cap(table, symbol, period_end)
    if table == "key_metrics":
        cols["returnOnEquity"] = 0.2
    if table == "financial_ratios":
        cols["priceToBookRatio"] = 1.0 if (period_end.year + int(symbol[1:])) % 4 == 0 else 3.0
    return cols


def two_tiers(table, symbol, period_end):
    """A P/E of 4 to 7 on L0 to L3, under 60% of their sector's median, and 20 to 23 on L4 to L7, a passing ROE and
    big_cap's cap, and on L0 to L3 a D/E that fails in alternate years, offset by the line: those lines move in and
    out of the book by the year each reads, each with its year's cap, while at least six lines stay in the median."""
    i = int(symbol[1:])
    cols = held({"key_metrics": {"returnOnEquity": 0.2}})(table, symbol, period_end)
    if table == "financial_ratios":
        cols["priceToEarningsRatio"] = 4.0 + i if i < 4 else 16.0 + i
        cols["debtToEquityRatio"] = 3.0 if i < 4 and (period_end.year + i) % 2 == 0 else 0.5
    return cols


def improving(table, symbol, period_end):
    """big_cap's cap, a D/E of 0.3, a 30% payout, a 5% yield, a 20% ROE, a covered dividend and statements that
    improve each year on every F-Score test but asset turnover: a line with its year before scores F 8."""
    g = 1 + (period_end - date(1990, 1, 1)).days / 3650
    return {**big_cap(table, symbol, period_end), **{
        "financial_ratios": {"debtToEquityRatio": 0.3, "dividendPayoutRatio": 0.3, "dividendYield": 0.05},
        "key_metrics": {"returnOnEquity": 0.2},
        "cash_flow_statement": {"freeCashFlow": 5e9, "commonDividendsPaid": -1e9, "operatingCashFlow": 2e9 * g},
        "income_statement": {"netIncome": 1e9 * g, "revenue": 1e10, "grossProfit": 2e9 * g},
        "balance_sheet": {"totalAssets": 2e10, "longTermDebt": 1e9 / g, "totalCurrentAssets": 5e9 * g,
                          "totalCurrentLiabilities": 2e9, "totalStockholdersEquity": 1e10 * g},
    }.get(table, {})}


def cheap_and_improving(table, symbol, period_end):
    """improving, with a P/E of 15."""
    pe = {"priceToEarningsRatio": 15.0} if table == "financial_ratios" else {}
    return {**improving(table, symbol, period_end), **pe}


def failing_years(shape, offs):
    """shape, with every table's columns in offs failing in alternate years, offset by pairs of lines, so a leg of two
    markets that read different years holds lines of both kinds. L0 passes in 2018 and fails in 2019, the us
    scenario's first probe's current year without it and with it, so that probe's row of any one table read early
    moves its line out of the book (key_metrics' moves its cap)."""
    def years(table, symbol, period_end):
        cols = shape(table, symbol, period_end)
        if (period_end.year + int(symbol[1:]) // 2) % 2:
            cols.update(offs.get(table, {}))
        return cols
    return years


F_SCORE_OFFS = {"income_statement": {"netIncome": -1e9},
                "balance_sheet": {"longTermDebt": 1e10, "totalCurrentLiabilities": 2e10},
                "cash_flow_statement": {"operatingCashFlow": -1e9, "commonDividendsPaid": 0.0},
                "financial_ratios": {"debtToEquityRatio": 3.0}}


# The rows a topic's book needs beyond the leg's profile, FY rows and bars, the columns its FY rows need, and the
# columns its profile lines need.
EXTRA = {**dict.fromkeys(EVENTS, events),
         "dividend-growth": rising_dividends, "dogs-of-dow": dow_and_fx, **{t: etf_holders for t in ETF_TOPICS},
         "revenue-surprise": quarters, "sector-pe-compression": sp500, "sp500-survivorship": sp500}
PROFILE = {t: {"sector": "Industrials"} for t in ("ev-ebitda-relative", "pe-mean-revert", "relative-strength",
                                                  "market-share", "cyclical-timing")}
PROFILE["defensive-quality"] = {"sector": "Utilities"}
GRAHAM = held({"balance_sheet": {"totalCurrentAssets": 1e12, "totalAssets": 1e12, "totalStockholdersEquity": 1e12,
                                 "cashAndShortTermInvestments": 1e12, "netReceivables": 0.0, "inventory": 0.0, "totalLiabilities": 0.0},
               "income_statement": {"weightedAverageShsOut": 1e10, "netIncome": 1e11}})
SHAPE = {"graham-net-net": GRAHAM, "graham-number": GRAHAM, "piotroski": cheap_by_line,
         "trending-value": trending, "rising-yield": rising_yield, "dividend-growth": cash_turning,
         "earnings-yield": alternating("financial_ratios", {"debtToEquityRatio": 0.5}, {"debtToEquityRatio": 3.0},
                                       {"key_metrics": {"earningsYield": 0.08, "returnOnEquity": 0.2},
                                        "financial_ratios": {"interestCoverageRatio": 10.0}}),
         "peg-ratio": alternating("financial_ratios", {"debtToEquityRatio": 0.5}, {"debtToEquityRatio": 3.0},
                                  {"key_metrics": {"returnOnEquity": 0.2},
                                   "financial_ratios": {"priceToEarningsGrowthRatio": 0.5,
                                                        "priceToEarningsRatio": 15.0}}),
         "rd-efficiency": alternating("income_statement", {"researchAndDevelopmentExpenses": 1e9},
                                      {"researchAndDevelopmentExpenses": 5e9},
                                      {"key_metrics": {"returnOnEquity": 0.2},
                                       "income_statement": {"revenue": 1e10, "grossProfit": 6e9}}),
         "price-to-book": cheap_one_year_in_four,
         "small-value": small_cap(alternating("financial_ratios", {"priceToBookRatio": 1.0},
                                              {"priceToBookRatio": 3.0},
                                              {"key_metrics": {"returnOnEquity": 0.2},
                                               "financial_ratios": {"debtToEquityRatio": 0.5}})),
         "tangible-book": every_third(alternating("balance_sheet", {"goodwill": 1e9, "intangibleAssets": 1e9},
                                                  {"goodwill": 1.5e10, "intangibleAssets": 1e10},
                                                  {"key_metrics": {"returnOnEquity": 0.2, "returnOnAssets": 0.1},
                                                   "balance_sheet": {"totalStockholdersEquity": 2e10}}),
                                      "financial_ratios", {"operatingProfitMargin": 0.2},
                                      {"operatingProfitMargin": 0.02}),
         "ev-ebitda-relative": every_third(by_line("key_metrics", "evToEBITDA"), "financial_ratios",
                                           {"debtToEquityRatio": 0.5}, {"debtToEquityRatio": 3.0}),
         "owner-earnings": every_third(every_third(alternating("income_statement", {"netIncome": 2e9},
                                                               {"netIncome": -8e9},
                                                               {"key_metrics": {"returnOnEquity": 0.2},
                                                                "income_statement": {
                                                                    "depreciationAndAmortization": 1e10}}),
                                                   "cash_flow_statement", {"capitalExpenditure": -1e9},
                                                   {"capitalExpenditure": -2e10}),
                                       "financial_ratios", {"operatingProfitMargin": 0.2},
                                       {"operatingProfitMargin": 0.02}),
         "pe-mean-revert": two_tiers,
         "price-to-sales": alternating("financial_ratios", {"priceToSalesRatio": 0.5}, {"priceToSalesRatio": 3.0},
                                       {"key_metrics": {"returnOnEquity": 0.2},
                                        "financial_ratios": {"grossProfitMargin": 0.4, "operatingProfitMargin": 0.2}}),
         "graham-timing": every_third(every_third(held({"key_metrics": {"returnOnEquity": 0.2}}), "income_statement",
                                                  {"netIncome": 1e10}, {"netIncome": -1e9}),
                                      "balance_sheet", {"totalStockholdersEquity": 1e11},
                                      {"totalStockholdersEquity": -1e9}, phase=1),
         "asset-light": alternating("balance_sheet", {"totalAssets": 1e9}, {"totalAssets": 1e12}, {}),
         **dict.fromkeys(("high-yield", "high-yield-quality"), every_third(
             alternating("financial_ratios", {"dividendYield": 0.06}, {"dividendYield": 0.02},
                         {"key_metrics": {"returnOnEquity": 0.2},
                          "financial_ratios": {"dividendPayoutRatio": 0.5, "debtToEquityRatio": 0.5}}),
             "cash_flow_statement", {"freeCashFlow": 1e9}, {"freeCashFlow": -1e9})),
         # Equity up 40% a year and down 30% every third, offset by the line: five years in a row hold one fall (22% a
         # year, the line passes) or two (6%, it fails).
         "equity-growth": every_third(
             yearly(held({"key_metrics": {"returnOnEquity": 0.2}}), "balance_sheet", "totalStockholdersEquity",
                    lambda k: 1.4 if k % 3 else 0.7),
             "financial_ratios", {"operatingProfitMargin": 0.2}, {"operatingProfitMargin": 0.02}),
         "ocf-growth": every_third(
             yearly(alternating("cash_flow_statement_growth", {"growthOperatingCashFlow": 0.3},
                                {"growthOperatingCashFlow": 0.02}, {"key_metrics": {"returnOnEquity": 0.2}}),
                    "income_statement", "netIncome", lambda k: 1.1 if k % 3 else 0.8),
             "financial_ratios", {"operatingProfitMargin": 0.2}, {"operatingProfitMargin": 0.02}),
         "revenue-surprise": alternating("financial_ratios", {"debtToEquityRatio": 0.5}, {"debtToEquityRatio": 3.0},
                                         {"key_metrics": {"returnOnEquity": 0.2}}),
         "fcf-yield": every_third(alternating("key_metrics", {"freeCashFlowYield": 0.2}, {"freeCashFlowYield": 0.02},
                                              {"key_metrics": {"returnOnEquity": 0.2},
                                               "financial_ratios": {"interestCoverageRatio": 10.0}}),
                                  "financial_ratios", {"operatingProfitMargin": 0.25}, {"operatingProfitMargin": 0.05}),
         "interest-coverage": every_third(alternating("financial_ratios", {"interestCoverageRatio": 10.0},
                                                      {"interestCoverageRatio": 2.0},
                                                      {"financial_ratios": {"debtToEquityRatio": 0.5}}),
                                          "key_metrics", {"returnOnEquity": 0.2}, {"returnOnEquity": 0.02}),
         "income-quality": every_third(alternating("key_metrics", {"incomeQuality": 1.5}, {"incomeQuality": 0.8}, {}),
                                       "income_statement", {"netIncome": 1e9}, {"netIncome": -1e9}),
         "dividend-coverage": alternating("cash_flow_statement", {"freeCashFlow": 5e9, "commonDividendsPaid": -1e9},
                                          {"freeCashFlow": 5e9, "commonDividendsPaid": -5e9}, {}),
         "capex-efficiency": alternating("financial_ratios", {"operatingProfitMargin": 0.25},
                                         {"operatingProfitMargin": 0.05},
                                         {"key_metrics": {"capexToRevenue": 0.04, "capexToOperatingCashFlow": 0.2,
                                                          "returnOnInvestedCapital": 0.2}}),
         "dividend-sustainability": failing_years(improving, F_SCORE_OFFS),
         "low-debt": failing_years(improving, F_SCORE_OFFS),
         **{t: failing_years(improving, F_SCORE_OFFS) for t in ("52-week-low", "oversold-quality")},
         # The book is a list of lines: a cap that moves shows nothing, so the ROE fails too.
         "qarp": failing_years(cheap_and_improving, {**F_SCORE_OFFS, "key_metrics": {"returnOnEquity": 0.02}}),
         **{t: alternating("financial_ratios", {"priceToEarningsRatio": 15.0}, {"priceToEarningsRatio": 60.0},
                           {"key_metrics": {"returnOnEquity": 0.2},
                            "financial_ratios": {"debtToEquityRatio": 0.5, "currentRatio": 2.0,
                                                 "netProfitMargin": 0.1}}) for t in ETF_TOPICS},
         "dcf-threshold": every_third(alternating("cash_flow_statement",
                                                  {"freeCashFlow": 1.5e10, "operatingCashFlow": 2e10},
                                                  {"freeCashFlow": 1e9, "operatingCashFlow": 2e10},
                                                  {"key_metrics": {"returnOnEquity": 0.2}}),
                                      "financial_ratios", {"debtToEquityRatio": 0.5}, {"debtToEquityRatio": 3.0}),
         **dict.fromkeys(EVENTS, alternating("key_metrics", {"marketCap": 5e10}, {"marketCap": 1e6}, {})),
         "price-momentum": big_cap, "relative-strength": big_cap,
         "value-momentum": alternating("financial_ratios", {"priceToEarningsRatio": 10.0},
                                       {"priceToEarningsRatio": 60.0},
                                       {"key_metrics": {"returnOnEquity": 0.2},
                                        "financial_ratios": {"debtToEquityRatio": 0.5}}),
         "volume-confirmed-momentum": every_third(alternating("income_statement", {"netIncome": 1e9},
                                                              {"netIncome": -1e9}, {}),
                                                  "cash_flow_statement", {"operatingCashFlow": 1e9},
                                                  {"operatingCashFlow": -1e9}),
         "quality-momentum": every_third(every_third(alternating("financial_ratios", {"debtToEquityRatio": 0.5},
                                                                 {"debtToEquityRatio": 3.0},
                                                                 {"key_metrics": {"returnOnEquity": 0.2},
                                                                  "income_statement": {"grossProfit": 5e9,
                                                                                       "revenue": 1e10}}),
                                                     "income_statement", {"netIncome": 1e9}, {"netIncome": -1e9}),
                                         "cash_flow_statement", {"operatingCashFlow": 1e9},
                                         {"operatingCashFlow": -1e9}),
         "garp": growth_screen({"priceToEarningsGrowthRatio": 1.0, "priceToEarningsRatio": 20.0}),
         "small-cap": small_cap(growth_screen({})), "revenue-accel": growth_screen({}), "cash-conversion": cycling,
         # Net income up 20% a year and halved every fifth, offset by the line: of L0 to L3, L0 alone has the
         # streak without the us scenario's probe, and L3 alone with its own.
         "earnings-consistency": every_third(
             yearly(held({"key_metrics": {"returnOnEquity": 0.2}}), "income_statement", "netIncome",
                    lambda k: 0.5 if k % 5 == 4 else 1.2),
             "financial_ratios", {"debtToEquityRatio": 0.5}, {"debtToEquityRatio": 3.0}),
         # Free cash flow up 30% a year and halved every third, offset by the line: five years in a row hold one fall
         # (the line passes) or two (it fails).
         "fcf-compounders": every_third(
             yearly(held({"key_metrics": {"returnOnInvestedCapital": 0.2}}), "cash_flow_statement", "freeCashFlow",
                    lambda k: 1.3 if k % 3 else 0.5),
             "financial_ratios", {"operatingProfitMargin": 0.3}, {"operatingProfitMargin": 0.05}),
         "margin-expansion": margins,
         "pe-compression": alternating("financial_ratios", {"priceToEarningsRatio": 10.0}, {"priceToEarningsRatio": 20.0},
                                       {"key_metrics": {"returnOnEquity": 0.2},
                                        "financial_ratios": {"debtToEquityRatio": 0.5}}),
         "sustained-roic": yearly(held({"balance_sheet": {"totalCurrentLiabilities": 1e8,
                                                          "cashAndCashEquivalents": 1e8}}),
                                  "balance_sheet", "totalAssets", lambda k: 1.1),
         "fcf-growth": every_third(
             yearly(yearly(held({"key_metrics": {"returnOnEquity": 0.2}}), "cash_flow_statement", "freeCashFlow",
                           lambda k: 1.3 if k % 2 else 1.02), "cash_flow_statement", "operatingCashFlow", lambda k: 1.1),
             "financial_ratios", {"debtToEquityRatio": 0.5}, {"debtToEquityRatio": 3.0}, phase=1),
         # Revenue up by half every third year, offset by the line, and flat in the others: a line's rank in its
         # industry moves by the year it reads.
         "industry-leader": yearly(big_cap, "income_statement", "revenue", lambda k: 1.0 if k % 3 else 1.5),
         # Revenue up by half every fourth year, offset by the line, and 2% in the others: the sector's median is
         # 2% whichever year each line reads.
         "market-share": every_third(
             yearly(held({"key_metrics": {"returnOnEquity": 0.2}}), "income_statement", "revenue",
                    lambda k: 1.02 if k % 4 else 1.5),
             "financial_ratios", {"operatingProfitMargin": 0.2}, {"operatingProfitMargin": 0.02}, phase=2),
         "working-capital": every_third(every_third(
             yearly(held({"key_metrics": {"returnOnEquity": 0.2}, "balance_sheet": {"totalCurrentLiabilities": 1e8}}),
                    "income_statement", "revenue", lambda k: 1.3 if k % 2 else 0.9),
             "financial_ratios", {"operatingProfitMargin": 0.2}, {"operatingProfitMargin": 0.02}, phase=1),
             "balance_sheet", {"totalCurrentAssets": 2e8}, {"totalCurrentAssets": 1e11}, phase=2),
         "asset-growth": every_third(
             yearly(held({"key_metrics": {"returnOnEquity": 0.2, "returnOnAssets": 0.1}}), "balance_sheet", "totalAssets",
                    lambda k: 1.05 if k % 2 else 1.3),
             "financial_ratios", {"operatingProfitMargin": 0.2}, {"operatingProfitMargin": 0.02}, phase=1),
         "fcf-conversion": every_third(every_third(
             alternating("cash_flow_statement", {"freeCashFlow": 2e9}, {"freeCashFlow": 5e8},
                         {"key_metrics": {"returnOnEquity": 0.2}, "income_statement": {"revenue": 1e10}}),
             "income_statement", {"netIncome": 1e9}, {"netIncome": -1e9}, phase=2),
             "financial_ratios", {"operatingProfitMargin": 0.2}, {"operatingProfitMargin": 0.02}, phase=1),
         "defensive-quality": alternating("financial_ratios", {"dividendYield": 0.04}, {"dividendYield": 0.002},
                                          {"key_metrics": {"returnOnEquity": 0.2},
                                           "financial_ratios": {"operatingProfitMargin": 0.2, "debtToEquityRatio": 0.5}}),
         "deleveraging": alternating("financial_ratios", {"debtToEquityRatio": 0.5}, {"debtToEquityRatio": 1.0},
                                     {"key_metrics": {"returnOnEquity": 0.2}}),
         # Revenue up 30% four years in five and down 10% the fifth, offset by the line, and a cap under every floor one
         # year in three: the signal's share and the picks both move by the year a line reads.
         "cyclical-timing": every_third(
             yearly(held({"key_metrics": {"returnOnEquity": 0.2}}), "income_statement", "revenue",
                    lambda k: 1.3 if k % 5 else 0.9),
             "key_metrics", {}, {"marketCap": 1e6})}
# A topic's selection where it isn't `select` or `screen_stocks`: (function, its other arguments) for a leg.
# Topics whose book on the leg's own rows must hold a line: on HKSE in April 2010 the newest readable year is 470 days old,
# past piotroski's 445 days and the 410 days that dated the YEAR_PAIRS topics' year before under the 45-day lag.
# market-share's book holds a line only when the probe's row is read, on some seeds, so hkse_2009 asks for one such book in all.
NOT_EMPTY = {"piotroski", *EVENTS, *F_SCORES, *YEAR_PAIRS} - {"market-share"}
# The topics whose fetch returns None on a leg with no FY rows.
NO_FY_NONE = {"ev-ebitda-relative", "low-vol-quality"}
# Topics that read only FY rows made public in the 400 days to the rebalance, and the tables each bounds: an F-Score
# bounds its income row, and reads the other statements for that row's year.
AGE_BOUND = {"graham-timing": ("income_statement", "balance_sheet", "key_metrics"), "52-week-low": ("income_statement",),
             "fcf-growth": ("cash_flow_statement",), "industry-leader": ("income_statement",),
             "market-share": ("income_statement",), "working-capital": ("income_statement", "balance_sheet"),
             "deleveraging": ("financial_ratios",), "cyclical-timing": ("income_statement",),
             "asset-growth": ("balance_sheet", "key_metrics", "financial_ratios"),
             "fcf-conversion": ("cash_flow_statement", "key_metrics", "financial_ratios")}
# Topics that read the rows made public in the five years to the rebalance: the age in days of the oldest row read, and
# the years each table (or tables, joined by year) needs.
STALE = {"revenue-accel": (5 * 365 - 1, {("income_statement",): 3, ("financial_ratios",): 1}),
         "earnings-consistency": (5 * 365 - 1, {("income_statement",): 4, ("financial_ratios",): 1}),
         "sector-pe-compression": (int(5 * 365.25), {("financial_ratios", "key_metrics"): 3})}
# The leg's years of FY rows, where a topic needs more than four: a book without the probe's year too.
YEARS = {"earnings-consistency": 5, "margin-expansion": 6, "pe-compression": 5, "fcf-compounders": 7,
         "equity-growth": 7}
SELECT = {"piotroski": lambda mod, exchanges: (mod.screen_and_score, {}),
          # The prices pick from these scores: no FY row is read after them.
          "52-week-low": lambda mod, exchanges: (mod.compute_piotroski_scores, {}),
          "oversold-quality": lambda mod, exchanges: (mod.compute_piotroski, {}),
          "yield-gap": lambda mod, exchanges: (mod.screen_stocks, {
              "ey_threshold": mod.get_effective_ey_threshold(get_risk_free_rate(exchanges))}),
          "income-quality": lambda mod, exchanges: (mod.classify_stocks, {}),
          "altman-z": lambda mod, exchanges: (mod.compute_z_scores, {}),
          "asset-light": lambda mod, exchanges: (mod.compute_asset_light_scores, {}),
          "roe-dupont": lambda mod, exchanges: (mod.compute_dupont, {}),
          "trending-value": lambda mod, exchanges: (mod.screen_stocks, dict(zip(
              ("cap_min", "cap_max"), mod.get_cap_bounds(exchanges)))),
          "small-value": lambda mod, exchanges: (mod.screen_stocks, dict(zip(
              ("small_cap_min", "small_cap_max"), mod.get_small_cap_bounds(exchanges))))}
SELECT["small-cap"] = SELECT["small-value"]
SELECT["sector-pe-compression"] = lambda mod, exchanges: (lambda con, day: mod.compute_sector_pe(con, ep(day)), {})
SELECT["sp500-survivorship"] = lambda mod, exchanges: (lambda con, day: mod.screen_low_pe(con, day, set(LINES)), {})
SELECT["sustained-roic"] = SELECT["income-quality"]


def picks_and_signal(mod):
    """cyclical-timing's select, its signal one more row where there are picks: the share of lines whose revenue grew,
    and their count."""
    def selector(con, day, mktcap_min, guard=None):
        signal, picks = mod.select(con, day, mktcap_min, guard=guard)
        return signal, picks and [*picks, ("signal", signal["expansion_ratio"], signal["n_signal_stocks"])]
    return selector


# Topics whose picks need a price from long before the day: a line listed that day can't enter the book.
LONG_HISTORY = {"52-week-high", "low-vol-quality", "price-momentum", "quality-momentum", "relative-strength",
                "value-momentum", "volume-confirmed-momentum"}


SELECT["cyclical-timing"] = lambda mod, exchanges: (picks_and_signal(mod), {})


def market(markets, symbol):
    """(exchange, currency, days) of the line: the leg's markets take its lines in turn; days None on a US one."""
    return markets[LINES.index(symbol) % len(markets)]


def fy_end(exchange, year):
    """The year's FY period end of a line on exchange: 31 March in India, else 31 December."""
    return date(year, 3, 31) if exchange in ("NSE", "BSE") else date(year, 12, 31)


def probe_rows(markets, day, probe, readable):
    """The probe line's (period end, filing date): on a US line its year ending the year before, filed on the day or
    the day after; else a period end its market's days before the day, or one day fewer, filed on it."""
    exchange, _, days = market(markets, probe)
    if days is None:
        return fy_end(exchange, day.year - 1), day if readable else day + timedelta(days=1)
    end = day - timedelta(days=days if readable else days - 1)
    return end, end


def leg(topic, markets, day):
    """The leg's rows: LINES on their markets with FY rows at the four year ends (YEARS) before day's year (a US line's filed
    50 days after, or FILED_AFTER's, any other's on its period end), bars from four years before day to 60 days on, the topic's
    PROFILE columns and its EXTRA rows."""
    rows = {}
    for exchange, currency, days in markets:
        lines = [s for s in LINES if market(markets, s)[0] == exchange]
        filed = (lambda s, pe: pe + timedelta(days=FILED_AFTER.get(topic, 50))) if days is None else (lambda s, pe: pe)
        ends = [fy_end(exchange, y) for y in range(day.year - YEARS.get(topic, 4), day.year)]
        for t, rs in universe(lines, exchange, ends, filed, date(day.year - 4, 1, 1), day + timedelta(days=60),
                              currency, SHAPE.get(topic)).items():
            rows.setdefault(t, []).extend(rs)
    for r in rows["profile"]:
        r.update(PROFILE.get(topic, {}))
    if topic in EXTRA:
        for t, rs in EXTRA[topic](LINES, day).items():
            rows.setdefault(t, []).extend(rs)
    if len(markets) > 1 and "forex_prices_daily" not in rows:
        # A pooled book has a USD floor. Keep the synthetic caps on their original scale.
        prior = day - timedelta(days=1)
        rows["forex_prices_daily"] = [{"symbol": "USD" + c, "date": prior.isoformat(), "dateEpoch": ep(prior),
                                        "close": 1.0} for c in sorted({m[1] for m in markets} - {"USD"})]
    if topic in EVENTS:   # the benchmark's bars, which date an event study's trading days
        index = {"SPY", du.get_local_benchmark([m[0] for m in markets])[0]}
        rows["stock_eod"] += [{**r, "symbol": b} for r in rows["stock_eod"] if r["symbol"] == LINES[0] for b in index]
    return rows


def with_probe(topic, rows, probe, period_end, filed, currency):
    """rows plus the probe line's FY rows at period_end."""
    out = {t: list(rs) for t, rs in rows.items()}
    for t, rs in fy_rows(probe, period_end, filed, currency, SHAPE.get(topic)).items():
        out[t] = out[t] + rs
    return out


def scenario(mod, topic, name, exchanges, markets, day=D, verbose=False):
    """Check one scenario: a leg of markets ((exchange, currency, days) each) run as exchanges (None: pooled) on day.
    Tries (seed, probe line) pairs in order, a late probe on each, until a readable probe on each of the leg's
    exchanges has changed the book and MIN_TRIES pairs are done. Returns {exchange: that pair}."""
    seen, tried, held_one, full = {}, 0, False, leg(topic, markets, day)
    for seed, probe in ((s, p) for s in SEEDS for p in LINES):
        if len(seen) == len(markets) and tried >= MIN_TRIES:
            break
        tried += 1
        currency = market(markets, probe)[1]
        readable_rows = probe_rows(markets, day, probe, True)
        end = readable_rows[0].isoformat()
        base = dict(full)
        for t in FY_TABLES:   # the probe's own rows at that period end come from probe_rows
            base[t] = [r for r in full[t] if (r["symbol"], r["date"]) != (probe, end)]
        without = book(mod, topic, base, exchanges, seed, day, verbose)
        check(without or topic not in NOT_EMPTY, f"{name}: the leg's own rows give an empty book (seed {seed})")
        held_one = held_one or bool(without)
        late = book(mod, topic, with_probe(topic, base, probe, *probe_rows(markets, day, probe, False), currency),
                    exchanges, seed, day, verbose)
        check(late == without, f"{name}: {probe}'s FY rows, readable only the day after {day}, change the book on "
                               f"{day} (seed {seed}):\n  without {without}\n  with    {late}")
        exchange = market(markets, probe)[0]
        if exchange not in seen:
            readable = book(mod, topic, with_probe(topic, base, probe, *readable_rows, currency), exchanges, seed, day,
                            verbose)
            if readable != without:
                seen[exchange] = (seed, probe)
    check(held_one or name != "hkse_2009" or topic not in YEAR_PAIRS,
          f"{name}: no seed or probe line gives a book with a line in it before the probe's year is added")
    missing = [m[0] for m in markets if m[0] not in seen]
    check(not missing, f"{name}: no seed or probe line's readable FY rows on {', '.join(missing)} changed the book, "
                       "so the scenario can't see a late read there: give the topic rows it selects from")
    return seen


def no_fy(mod, topic):
    """A topic of NO_FY_NONE: its fetch on a NYSE leg with no FY rows, each empty query answered with no bytes
    (EmptyBytesClient), returns None (the lag rule dates typed empty caches) rather than raising."""
    rows = {t: rs for t, rs in leg(topic, [("NYSE", "USD", None)], D).items() if t not in FY_TABLES}
    rules = {"mktcap_min": get_mktcap_threshold(["NYSE"])}
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            con = mod.fetch_data_via_api(EmptyBytesClient(Warehouse(rows)), ["NYSE"], [D],
                                         **screens._accepted_kwargs(mod.fetch_data_via_api, rules))
    except duckdb.Error as e:
        check(False, f"{topic}: a leg with no FY rows raises {type(e).__name__}: {e}")
    check(con is None, f"{topic}: a leg with no FY rows gives a connection, not None")
    print(f"  {topic}: a leg with no FY rows gives None")


def age_bound(mod, topic):
    """A topic of AGE_BOUND. On a NYSE leg whose year two before D was filed 80 days after it ended, with one FY
    table's rows of the year before D dropped, that table's newest row is the older year's: a day 399 days after its
    filing reads it, so the book is not empty, and a day 400 days after leaves the book empty, for each of its
    tables in turn. Both days fall after the 105 days that date the year before's rows with no income row. On an
    XETRA leg (120 days) D can't read the year before yet, so it reads the year before that, made public 351 days
    before, and the book is not empty."""
    rows = leg(topic, [("NYSE", "USD", None)], D)
    last, older = fy_end("NYSE", D.year - 1).isoformat(), fy_end("NYSE", D.year - 2)
    public = older + timedelta(days=80)
    for r in rows["income_statement"]:
        if r["date"] == older.isoformat():
            r.update(filingDate=public.isoformat(), acceptedDate=public.isoformat())
    for table in AGE_BOUND[topic]:
        stale = {**rows, table: [r for r in rows[table] if r["date"] != last]}
        for days, kept in ((399, True), (400, False)):
            day = public + timedelta(days=days)
            got = book(mod, topic, stale, ["NYSE"], 0, day)
            check(bool(got) == kept, f"{topic}: with {table}'s newest row made public {days} days before {day}, "
                  f"the book is {got or 'empty'}")
    xetra = leg(topic, [("XETRA", "EUR", 120)], D)
    for r in xetra["profile"]:   # a campaign topic's XETRA leg lists German companies alone
        r["country"] = "DE"
    check(book(mod, topic, xetra, ["XETRA"], 0),
          f"{topic}: an XETRA leg gives an empty book on {D}, though its rows made public 351 days before are in age")
    print(f"  {topic}: each FY read takes a row made public 399 days before the rebalance, not 400; a 120-day "
          "market's are read")


def stale(mod, topic):
    """A topic of STALE. On a NYSE leg whose oldest needed row of a table was made public the topic's age in days before
    D (105 days after its period end, with no filing date) the book is not empty; made public a day earlier, that row
    is out of the window and the book is empty. A YEAR_CHAINS topic's income years move together, 365 days apart, since
    each is read from the year after it."""
    full, (age, needs) = leg(topic, [("NYSE", "USD", None)], D), STALE[topic]
    for tables, need in needs.items():
        oldest = fy_end("NYSE", D.year - need).isoformat()
        for days, kept in ((age, True), (age + 1, False)):
            end = D - timedelta(days=days + 105)
            chain = topic in YEAR_CHAINS and "income_statement" in tables
            old = {}
            for k in range(need if chain else 1):
                on = end + timedelta(days=365 * k)
                old[fy_end("NYSE", D.year - need + k).isoformat()] = {"date": on.isoformat(), "dateEpoch": ep(on), **(
                    {"filingDate": None, "acceptedDate": None} if "income_statement" in tables else {})}
            rows = {**full, **{t: [{**r, **old.get(r["date"], {})} for r in full[t] if r["date"] >= oldest] for t in tables}}
            got = book(mod, topic, rows, ["NYSE"], 0)
            check(bool(got) == kept, f"{topic}: with the oldest needed row of {' and '.join(tables)} made public {days} "
                  f"days before {D}, the book is {got or 'empty'}")
    print(f"  {topic}: each windowed read takes a row made public {age} days before the rebalance, not {age + 1}")


def quarter_lag(mod, topic):
    """revenue-surprise's quarterly read keeps 45 days from the quarter's end: with one quarter a line, ended 45 days
    before D, the book is not empty, and with one ended 44 days before it is."""
    full = leg(topic, [("NYSE", "USD", None)], D)
    for days, kept in ((45, True), (44, False)):
        end = D - timedelta(days=days)
        on = {"date": end.isoformat(), "dateEpoch": ep(end)}
        quarter = {t: list({r["symbol"]: {**r, **on} for r in full[t] if r["period"] != "FY"}.values())
                   for t in ("income_statement", "analyst_estimates")}
        quarter["income_statement"] += [r for r in full["income_statement"] if r["period"] == "FY"]
        got = book(mod, topic, {**full, **quarter}, ["NYSE"], 0)
        check(bool(got) == kept, f"{topic}: with one quarter a line, ended {days} days before {D}, the book is {got or 'empty'}")
    print(f"  {topic}: a quarter is read 45 days after its end, not 44")


def undated(mod, topic):
    """An event topic on lines with no entry for their exchange (OTC), in a pooled leg and in one that names it, or with
    no profile row, whose caps lr-2 can't date: such a line is out from 180 days after the period end of its first cap
    (lr-2's longest wait), to the day and whatever its cap; before that, and with no caps, it passes as unknown. A
    line whose first cap ends after its last event keeps them all, a dated line's row with no period end changes
    nothing, and a fetch with no cap row at all keeps every event."""
    rows, (big, near, bare, late, holed) = leg(topic, [("NYSE", "USD", None)], D), LINES[:5]
    ends, edge = sorted({r["date"] for r in rows["key_metrics"]}), D - timedelta(days=14 * 28)   # an event's day
    # each line's first cap's period end
    first = {big: edge - timedelta(days=180), near: edge - timedelta(days=179), late: D + timedelta(days=1)}
    caps = []
    for r in rows["key_metrics"]:
        s = r["symbol"]
        if s == bare or (s == late and r["date"] != ends[1]) or (s in first and r["date"] == ends[0]):
            continue
        if s in first and r["date"] == ends[1]:
            r = {**r, "date": first[s].isoformat(), "dateEpoch": ep(first[s])}
        caps.append({**r, "marketCap": 5e10})
    kept = lambda rs, exchanges=None: {(s, d.date() if isinstance(d, datetime) else d)
                                       for s, d, *_ in book(mod, topic, rs, exchanges, 0)}
    before = kept({**rows, "key_metrics": caps})
    check({(s, edge) for s in LINES[:5]} <= before, f"{topic}: a line of {LINES[:5]} has no event on {edge}")
    otc = [{**r, "exchange": "OTC"} if r["symbol"] in (big, near, bare, late) else r for r in rows["profile"]]
    hole = {**next(r for r in caps if r["symbol"] == holed), "date": None, "dateEpoch": None}
    want = {(s, d) for s, d in before if s not in first or d < first[s] + timedelta(days=180)}
    unlisted = [r for r in rows["profile"] if r["symbol"] not in (big, near, bare, late)]
    for what, profile, exchanges in (("on OTC", otc, None), ("with no profile row", unlisted, None),
                                     ("in a leg that names OTC", otc, ["NYSE", "OTC"])):
        got = kept({**rows, "profile": profile, "key_metrics": [*caps, hole]}, exchanges)
        check(got == want, f"{topic}: undated lines {what}: {sorted(got ^ want)[:6]} differ")
    try:
        none = kept({t: rs for t, rs in rows.items() if t != "key_metrics"})
    except duckdb.Error as e:
        check(False, f"{topic}: the fetch fails with no cap row at all: {e}")
    check(before <= none, f"{topic}: with no cap row at all, {len(before - none)} events are gone")
    print(f"  {topic}: a line lr-2 can't date is out from 180 days after its first cap's period end")


def split_year(mod, topic):
    """A topic of SPLIT_YEAR, which pairs a year's rows of two tables (income and balance, or SPLIT_TABLES'), on a NYSE
    leg whose newest rows of the second end a day or two off the income rows, so no filing date matches and the 105
    days date them. While only one of the two is public on D the book is the one without that year's rows of both,
    never one table's year beside another year of the other; once both are, it is the one with them. A second row of
    the second table 60 days before each year's then leaves the book as it is, and so does a balance sheet a day after.
    ocf-growth reads the net income row nearest its cash-flow year: one filed on D that ends a day nearer than the year's own
    changes the book, and one filed the day after D, or farther off than the year's own, leaves it as it is."""
    full, last = leg(topic, [("NYSE", "USD", None)], D), fy_end("NYSE", D.year - 1)
    pair = first, other = SPLIT_TABLES.get(topic, ("income_statement", "balance_sheet"))
    for t in {"key_metrics", "financial_ratios"} - set(pair):   # the cap and the ratios stay the year before's
        full[t] = [r for r in full[t] if r["date"] != last.isoformat()]
    without = {**full, **{t: [r for r in full[t] if r["date"] != last.isoformat()] for t in pair}}
    late, early = D - timedelta(days=104), last - timedelta(days=2)
    for what, end, filed, both in ((f"only the {first} rows", late, last + timedelta(days=50), False),
                                   (f"only the {other} rows", early, D + timedelta(days=1), False),
                                   ("both", early, last + timedelta(days=50), True)):
        moved = {"income_statement": {"filingDate": filed.isoformat(), "acceptedDate": filed.isoformat()},
                 other: {"date": end.isoformat(), "dateEpoch": ep(end)}}
        rows = {**full, **{t: [{**r, **moved[t]} if r["date"] == last.isoformat() else r for r in full[t]] for t in moved}}
        got, old = (book(mod, topic, r, ["NYSE"], 0) for r in (rows, without))
        check((got != old) == both, f"{topic}: with {what} of {last.year} public on {D}, the book is {got}, "
              f"and without that year's rows {old}")
    # rows and got are the full year's now: a second row 60 days before each year's, as a changed year end leaves, of the
    # table matched to the other's years.
    matched, days = "income_statement" if topic == "ocf-growth" else other, (-60,)
    if topic not in SPLIT_TABLES:   # each sheet on its year's end, so one a day later is newer
        rows, days = {**rows, other: full[other]}, (-60, 1)
        got = book(mod, topic, rows, ["NYSE"], 0)
    nearer = last - timedelta(days=1)
    second = [{**r, **{k: 1000 * v for k, v in r.items() if isinstance(v, float)}, "date": e.isoformat(), "dateEpoch": ep(e)}
              for r in rows[matched] for d in days for e in [date.fromisoformat(r["date"]) + timedelta(days=d)]]
    two = book(mod, topic, {**rows, matched: rows[matched] + second}, ["NYSE"], 0)
    check(got and two == got, f"{topic}: with other {matched} rows {days} days from each year's, the book is {two}, and without {got}")
    for end, wait, read in ((nearer, 0, True), (nearer, 1, False), (last + timedelta(days=1), 0, False)) if topic == "ocf-growth" else ():
        filed = (D + timedelta(days=wait)).isoformat()
        extra = [{**r, "date": end.isoformat(), "dateEpoch": ep(end), "netIncome": 1000 * r["netIncome"], "filingDate": filed,
                  "acceptedDate": filed} for r in rows[matched] if r["date"] == last.isoformat()]
        at = book(mod, topic, {**rows, matched: rows[matched] + extra}, ["NYSE"], 0)
        check((at != got) == read, f"{topic}: with a second income row that ends on {end}, filed {wait} days after {D}, "
              f"the book is {at}, and without {got}")
    print(f"  {topic}: a year counts once its {first} and {other} rows are both public, each on its own year's")


def negative_wc(mod, topic):
    """working-capital, on a NYSE leg: with every line's newest balance sheet at negative working capital the book is
    empty, and with that year's income and balance rows gone it isn't, so the newest year rejects a line and the screen
    doesn't fall back on the year before."""
    rows, last = leg(topic, [("NYSE", "USD", None)], D), fy_end("NYSE", D.year - 1).isoformat()
    negative = {**rows, "balance_sheet": [{**r, "totalCurrentAssets": 5e7} if r["date"] == last else r
                                          for r in rows["balance_sheet"]]}
    gone = {**rows, **{t: [r for r in rows[t] if r["date"] != last] for t in ("income_statement", "balance_sheet")}}
    got, older = (book(mod, topic, r, ["NYSE"], 0) for r in (negative, gone))
    check(not got and older, f"{topic}: with the newest year's working capital negative the book is {got or 'empty'}, "
          f"and without that year {older or 'empty'}")
    print(f"  {topic}: a newest year of negative working capital takes the line out")


def prior_year(mod, topic):
    """A PAIRED topic or one that scores an F-Score, on a NYSE leg. A second row of every line's newest year, dated a day before it, changes
    nothing. The year before is read when it ends 300 or 430 days before the newest, and at 299 or 431 no line has a
    growth, since the year before that is too old. Of two rows in the window the later one in the newest year's
    currency is read, and no currency matches no currency alone. Of two rows of the newest day the USD one is read before
    the EUR one. The guard counts each line that passes the tests on
    its own newest year, whatever stops its pair, and a line with no pair moves no figure of the others'. An F-Score's
    reason names the statement, the income statement's first, and the topics with an F-Score cut hold a line at 7
    points and not at 6. A topic of YEAR_CHAINS that reads more than one year before needs each: with any of them in EUR or
    gone the book is empty, and the reason names that year. cash-conversion keeps a line with no year before in its bucket,
    with no change and no direction."""
    years = YEAR_CHAINS.get(topic, 1)
    statement = "_income" if topic in SHARED_AGE else "_fy1" if years > 1 else ""
    rows, newest = leg(topic, [("NYSE", "USD", None)], D), fy_end("NYSE", D.year - 1)
    before = fy_end("NYSE", D.year - 2)

    def edited(change):
        """The leg's rows with change(row) in place of each FY row, or without it when that is None."""
        return {**rows, **{t: [n for r in rows[t] if (n := change(r)) is not None] for t in FY_TABLES}}

    def screened(leg_rows, **kw):
        """(book, {line: reason} the guard recorded)."""
        guard = SeenGuard()
        got = book(mod, topic, leg_rows, ["NYSE"], 0, guard=guard, **kw)
        check(len(guard.rows) == len(dict(guard.rows)), f"{topic}: the guard counts a line twice: {guard.rows}")
        return got, dict(guard.rows)

    def with_rows(year, days, keep=False, times=1, **cols):
        """screened with each line's rows of year ending `days` before its newest, beside the leg's own when keep."""
        end = newest - timedelta(days=days)
        moved = {t: [{**{k: v * times if isinstance(v, float) else v for k, v in r.items()}, "date": end.isoformat(),
                      "dateEpoch": ep(end), **cols} for r in rows[t] if r["date"] == year.isoformat()] for t in FY_TABLES}
        return screened({**rows, **{t: [r for r in rows[t] if keep or r["date"] != year.isoformat()] + moved[t]
                                    for t in FY_TABLES}})

    def in_currency(ccy, lines=LINES, year=before):
        """The leg's rows with the lines' year before, or another, in ccy."""
        return edited(lambda r: {**r, "reportedCurrency": ccy} if r["symbol"] in lines and r["date"] == year.isoformat() else r)

    def unpaired(book_rows):
        """What the book keeps of lines with no year before: (symbol, ccc, prior, change, bucket, direction, cap) or nothing."""
        return [(r[0], r[1], None, None, r[4], "unknown", r[6]) for r in book_rows] if topic == "cash-conversion" else []

    (got, none), two, older = screened(rows), with_rows(newest, 1, True)[0], with_rows(before, 420, True, 1000)[0]
    check(got and not none, f"{topic}: the leg's own rows give the book {got}, and the guard records {none}")
    check(two == got, f"{topic}: with a second row a day before each newest year's the book is {two}, not {got}")
    check(older == got, f"{topic}: with an older row in the window too the book is {older}, not {got}")
    counted, held = [f"L{n}" for n in COUNTED[topic]], {r[0] for r in got} - {"signal"}
    for days, paired in ((299, False), (300, True), (430, True), (431, False)):
        at, seen = with_rows(before, days)
        want = (got, {}) if paired else (unpaired(got), dict.fromkeys(counted, "no_prior_in_window" + statement))
        check((at, seen) == want, f"{topic}: with the year before ending {days} days before the newest the book is {at} and "
                                  f"the guard {seen}, not {want}")
    for ccy in ("EUR", None):
        at, seen = screened(in_currency(ccy))
        check((at, seen) == (unpaired(got), dict.fromkeys(counted, "currency_switch" + statement)),
              f"{topic}: with the year before in {ccy} the book is {at} and the guard {seen}")
    for hop in range(2, years + 1):
        year = fy_end("NYSE", D.year - 1 - hop)
        for why, leg_rows in (("currency_switch", in_currency("EUR", year=year)),
                              ("no_prior_in_window", edited(lambda r: None if r["date"] == year.isoformat() else r))):
            at, seen = screened(leg_rows)
            check((at, seen) == ([], dict.fromkeys(counted, f"{why}_fy{hop}")),
                  f"{topic}: with {why} at the year {hop} before the newest the book is {at} and the guard {seen}")
    missing = edited(lambda r: {**r, "reportedCurrency": None})
    if hasattr(mod, "load_floor_fx"):
        check(screened(missing) == ([], {}), f"{topic}: a cap with no currency cleared the floor")
        # Isolate prior-year pairing from the size rule, including when both read key_metrics.
        bare = screened(missing, cached=unit_floor)
    else:
        bare = screened(missing)
    check(bare == (got, {}), f"{topic}: with no currency on either year the book and guard are {bare}, not {got}")
    later = with_rows(before, 330, True, 1000, reportedCurrency="EUR")
    check(later == (got, {}), f"{topic}: with a later row in the window in EUR the book and guard are {later}, not {got}")
    euro = {t: [{**r, "reportedCurrency": "EUR"} for r in rows[t] if r["date"] == newest.isoformat()] for t in FY_TABLES}
    both = screened({**rows, **{t: euro[t] + rows[t] for t in FY_TABLES}})
    check(both == (got, {}), f"{topic}: with each newest row in EUR too the book and guard are {both}, not {got}")
    whole = screened(rows, every=True)[0] if topic in SHARED_AGE else None
    for line in sorted(held):
        switched, seen = screened(in_currency("EUR", (line,)), every=True)     # with cyclical-timing's signal
        # an F-Score line keeps its place in piotroski's P/B ranking, so there the others are the whole book's
        without = ([r for r in whole if r[0] != line] if topic in SHARED_AGE else
                   [n for r in got for n in (unpaired([r]) if r[0] == line else [r])] if topic == "cash-conversion" else
                   screened(edited(lambda r: None if r["symbol"] == line else r), every=True)[0])
        check(switched == without and seen == {line: "currency_switch" + statement},
              f"{topic}: with {line}'s year before in EUR the book is {switched} and the guard {seen}; without {line} it is {without}")
    if topic in GROUPS:   # a group of three with a book has none once one of the three has no pair
        three = next((g for g in itertools.combinations(counted, 3)
                      if screened(edited(lambda r: r if r["symbol"] in g else None))[0]), ())
        check(three, f"{topic}: no three lines give a book")
        for line in three:
            two = in_currency("EUR", (line,))
            at = screened({**two, **{t: [r for r in two[t] if r["symbol"] in three] for t in FY_TABLES}})
            check(at == ([], {line: "currency_switch"}), f"{topic}: {line} of {three} in EUR gives the book and guard {at}")
    for line in sorted(held) if topic in ("revenue-accel", "fcf-compounders") else ():    # which dedup one security's lines
        twin = next(s for s in sorted(held) if s != line)
        isin = next(r["isin"] for r in rows["profile"] if r["symbol"] == twin)
        for lines, kept in (((line,), twin), ((twin,), line), ((line, twin), None)):
            shared = in_currency("EUR", lines)
            shared["profile"] = [{**r, "isin": isin} if r["symbol"] == line else r for r in rows["profile"]]
            at, seen = screened(shared)
            check(at == [r for r in got if r[0] not in (line, twin) or r[0] == kept] and set(seen) == set(lines),
                  f"{topic}: with {line} and {twin} one security and {lines} in EUR the book is {at} and the guard {seen}")
    failing = counted[0]
    for table, column, value in (("key_metrics", "marketCap", 1.0), *FLOORS.get(topic, ())):
        low = in_currency("EUR")
        low[table] = [{**r, column: value} if r["symbol"] == failing and r.get("date", newest.isoformat()) == newest.isoformat()
                      else r for r in low[table]]
        seen = screened(low)[1]
        want = {*counted[1:], *(["L2"] if topic == "piotroski" else [])}    # the next cheapest line takes its place
        check(set(seen) == want, f"{topic}: with {failing}'s {column} at {value} the guard counts {sorted(seen)}, not {sorted(want)}")
    if topic in F_SCORES:    # each line scores 8, and the cut is 7
        whole = {"whole": topic == "52-week-low"}    # its cut is in screen_stocks
        full = {r[0] for r in screened(rows, **whole)[0]}
        line = min(full)

        def lowered(**figures):
            return edited(lambda r: {**r, **{k: v for k, v in figures.items() if k in r}}
                          if r["symbol"] == line and r["date"] == newest.isoformat() else r)
        for score, figures in ((7, {"longTermDebt": 9e11}), (6, {"longTermDebt": 9e11, "grossProfit": 1.0})):
            at = {r[0] for r in screened(lowered(**figures), **whole)[0]}
            want = full - ({line} if score < 7 else set())
            check(at == want, f"{topic}: with {line} at {score} points the book is {sorted(at)}, not {sorted(want)}")
    print(f"  {topic}: the year before ends 300 to 430 days before the newest in its currency, never the same year a day off; "
          f"the guard counts {len(counted)} of {len(LINES)} lines")


def picks(mod, topic):
    """A PICK_FAULTS topic on a NYSE leg: a line just inside or outside each test that reads an earlier year is in the
    book or not, any line of the book leads it once its ranking figure is the best, and margin-expansion's rows are
    MARGIN_ROWS."""
    def put(leg_rows, line, table, column, figures):
        at = {fy_end("NYSE", D.year - 1 - k).isoformat(): v for k, v in enumerate(figures)}
        return {**leg_rows, table: [{**r, column: float(at[r["date"]])} if r["symbol"] == line and r["date"] in at else r
                                    for r in leg_rows[table]]}

    def lines(leg_rows):
        return [r[0] for r in book(mod, topic, leg_rows, ["NYSE"], 0, every=True)]

    rows = leg(topic, [("NYSE", "USD", None)], D)
    if topic == "margin-expansion":
        got = [r[:6] for r in book(mod, topic, rows, ["NYSE"], 0, every=True)][:3]
        check(got == MARGIN_ROWS, f"{topic}: the first rows are {got}, not {MARGIN_ROWS}")
    if topic == "earnings-consistency":     # one line alone has the streak: give it to all that pass the other tests
        for n in COUNTED[topic]:
            rows = put(rows, f"L{n}", INC, "netIncome", UP)
    if topic in PICKS:
        table, column, cases = PICKS[topic]
        line = lines(rows)[-1]
        for figures, kept in cases:
            got = lines(put(rows, line, table, column, figures))
            check((line in got) == kept, f"{topic}: with {line}'s {column} at {figures} the book is {got}")
    if topic in FIRST:
        held = lines(rows)
        check(len(held) > 1, f"{topic}: the book {held} has no order")
        for line in held:
            got = lines(put(rows, line, *FIRST[topic]))
            check(got[0] == line, f"{topic}: with {line}'s {FIRST[topic][1]} at {FIRST[topic][2]} the book is {got}")
    print(f"  {topic}: the earlier years' figures decide the picks and their order")


def main_run(mod, client, mode):
    """The file main writes for a NYSE run of a topic that has no run_single, or whose run_single main feeds."""
    mod.CetaResearch = lambda **kw: client
    with tempfile.TemporaryDirectory() as tmp:
        out, argv = os.path.join(tmp, "out.json"), sys.argv
        sys.argv = ["backtest.py", "--exchange", "NYSE", "--exit-method", mode, "--output", out]
        try:
            mod.main()
        finally:
            sys.argv = argv
        with open(out) as fh:
            return json.load(fh)


def guard_block(mod, topic):
    """A GUARDED topic's whole run on a NYSE leg, one line's year before D in EUR: the results hold prior_year_guard just
    before lag_rule, equal in drop, ltp and both, a count at each rebalance: no pair at the first rebalance that reads
    the leg's oldest years, those public before its bars start included, and the switched line's at the last."""
    rows = leg(topic, [("NYSE", "USD", None)], D)
    rows["stock_eod"] += [{**r, "symbol": "SPY"} for r in rows["stock_eod"] if r["symbol"] == LINES[0]]
    guard, before = SeenGuard(), fy_end("NYSE", D.year - 2).isoformat()     # the newest year at the last rebalance
    book(mod, topic, {**rows, **{t: [r for r in rows[t] if r["date"] == before] for t in FY_TABLES}}, ["NYSE"], 0,
         date(D.year - 1, 7, 1), guard=guard)
    check(guard.rows, f"{topic}: no line passes the tests on its newest year")
    line = guard.rows[0][0]
    if hasattr(mod, "load_floor_fx"):
        # Let the EUR filing reach the prior-year guard when it's the newest row.
        rows["forex_prices_daily"] = [{"symbol": "USDEUR", "date": r["date"], "dateEpoch": r["dateEpoch"],
                                        "close": 1.0} for r in rows["stock_eod"] if r["symbol"] == "SPY"]
    for t in FY_TABLES:
        rows[t] = [{**r, "reportedCurrency": "EUR"} if (r["symbol"], r["date"]) == (line, before) else r for r in rows[t]]
    blocks, mod.MIN_STOCKS, by_main = [], 1, topic in SHARED_AGE or not hasattr(mod, "run_single")
    days = []
    if topic in ("cash-conversion", "margin-expansion"):    # their files list no rebalance dates
        screen = mod.screen_stocks
        mod.screen_stocks = lambda con, day, *a, **k: days.append(day.isoformat()) or screen(con, day, *a, **k)
    kwargs = {} if by_main else screens._accepted_kwargs(mod.run_single, {
        "win": du.RunWindow.typed(2020), "data_checks": "uncapped", "mktcap_min": get_mktcap_threshold(["NYSE"]),
        "mktcap_threshold": get_mktcap_threshold(["NYSE"])})
    for mode in ("drop", "ltp", "both"):
        client = FakeClient(Warehouse(rows))
        days.clear()
        with contextlib.redirect_stdout(io.StringIO()):
            out = main_run(mod, client, mode) if by_main else mod.run_single(
                client, ["NYSE"], "NYSE", mod.DEFAULT_FREQUENCY, True, risk_free_rate=0.02, verbose=False, exit_method=mode,
                **kwargs)
        check(out is not None, f"{topic}: the {mode} run gives no results")
        keys = list(out)
        check("prior_year_guard" in keys and keys[keys.index("prior_year_guard") + 1] == "lag_rule",
              f"{topic}: prior_year_guard isn't just before lag_rule in {keys}")
        blocks.append(out["prior_year_guard"])
        # piotroski's file lists the years with a scored line alone: its count has every April from 1985
        dates = ([f"{y}-04-01" for y in range(1985, 2025)] if topic == "piotroski" else
                 days or [r["rebalance_date"] for r in out["period_data"]])
        check([p["rebalance_date"] for p in blocks[-1]["by_period"]] == dates,
              f"{topic}: the guard's dates aren't the run's")
    block, first = blocks[0], max(D.year - 4, D.year - YEARS.get(topic, 4) + 1)
    check(blocks == [block] * 3, f"{topic}: the guard differs between the exit methods")
    switches = [p["rebalance_date"] for p in block["by_period"] if any(n for k, n in p.items() if k.startswith("currency_switch"))]
    unpaired = [p["rebalance_date"] for p in block["by_period"] if any(n for k, n in p.items() if k.startswith("no_prior"))]
    check(switches and unpaired and unpaired[0] < switches[0] and unpaired[0][:4] == str(first),
          f"{topic}: switches counted at {switches}, missing years at {unpaired}")
    print(f"  {topic}: the results record {block['dropped']} unpaired lines, the same in drop, ltp and both")


def later_profit(mod, topic):
    """oversold-quality's whole screen, on a NYSE leg whose lines all lose money, burn cash and score F 7 on the other
    tests: it picks them whatever their RSI, and a year after D with a profit and cash coming in changes nothing."""
    mod.RSI_MAX = 101
    rows, end = leg(topic, [("NYSE", "USD", None)], D), fy_end("NYSE", D.year)

    def losing(table, r):
        cols = improving(table, r["symbol"], date.fromisoformat(r["date"]))
        if table == "income_statement":
            g = cols["netIncome"] / 1e9
            cols.update(netIncome=-1e9 / g, revenue=1e10 * g, grossProfit=2e9 * g * g)
        return {**r, **cols, **({"operatingCashFlow": -1e8} if table == "cash_flow_statement" else {})}
    rows.update({t: [losing(t, r) for r in rows[t]] for t in FY_TABLES})
    later = {**rows, **{t: list(rows[t]) for t in FY_TABLES}}
    for s in LINES:
        for t, rs in fy_rows(s, end, end + timedelta(days=50), "USD", improving).items():
            later[t] += rs
    got, after = (book(mod, topic, r, ["NYSE"], 0, whole=True) for r in (rows, later))
    check(got, f"{topic}: a leg of lines that lose money, burn cash and score F 7 gives an empty book")
    check(after == got, f"{topic}: with a profitable year after {D} the book is {after}, not {got}")
    print(f"  {topic}: a line that has never made a profit or cash is priced and picked, and a later year of both changes nothing")


def volatility_ties(mod):
    """L0 and L1 fall from 100 to 95 and recover to 115. Give L1 both bars on the last day.
    The lower price and its negative return come first, so L1 should still tie L0 down to the last bit."""
    shape = held({"key_metrics": {"returnOnEquity": 0.2}, "financial_ratios": {"operatingProfitMargin": 0.2}})
    rows = universe(LINES[:3], "NYSE", [date(2019, 12, 31)], lambda s, end: D, date(2019, 4, 15), D, shape=shape)
    with Warehouse(rows).con as src:
        src.execute("""UPDATE stock_eod SET adjClose = CASE
            WHEN dateEpoch = ? THEN IF(symbol = 'L2', 101, 115)
            WHEN dateEpoch = ? AND symbol <> 'L2' THEN 95 ELSE 100 END""", [ep(D), ep(D) - 86400])
        client = FakeClient(src)
        with contextlib.redirect_stdout(io.StringIO()), mod.fetch_data_via_api(client, ["NYSE"], [D]) as con:
            baseline = mod.screen_stocks(con, D, 0)
        check([r[0] for r in baseline] == ["L2", "L0", "L1"] and baseline[1][2] == baseline[2][2],
              f"unexpected untied price series ranking: {baseline}")

        src.execute("UPDATE stock_eod SET date = ?, dateEpoch = ? WHERE symbol = 'L1' AND dateEpoch = ?",
                    [D.isoformat(), ep(D), ep(D) - 86400])
        for prices in ("ASC", "DESC"):
            src.execute(f"CREATE OR REPLACE TABLE stock_eod AS FROM stock_eod ORDER BY symbol, dateEpoch, adjClose {prices}")
            with contextlib.redirect_stdout(io.StringIO()), mod.fetch_data_via_api(client, ["NYSE"], [D]) as con:
                check(con.execute("SELECT current_setting('threads')").fetchone()[0] > 1, "expected several DuckDB threads")
                for returns in ("ASC", "DESC"):
                    con.execute(f"""CREATE OR REPLACE TABLE daily_returns AS FROM daily_returns
                                    ORDER BY symbol, trade_epoch, log_return {returns}""")
                    got = mod.screen_stocks(con, D, 0)
                    check(got == baseline, f"prices {prices}, returns {returns}: got {got}, expected {baseline}")
    print("  low-vol-quality: volatility and rank match for both orders of the tied prices and returns")


def readable_rows(con, symbol, day):
    """{cache: symbol's rows readable on day} of the caches the lag rule dated."""
    dated = [t for t, in con.execute("SELECT table_name FROM information_schema.columns"
                                     " WHERE column_name = 'avail_epoch'").fetchall()]
    check(dated, "no cache carries avail_epoch")
    counts = {t: con.execute(f"SELECT COUNT(*) FROM {t} WHERE symbol = ? AND (? IS NULL OR avail_epoch <= ?)",
                             [symbol, *[day and ep(day)] * 2]).fetchone()[0] for t in dated}
    return {t: n for t, n in counts.items() if n}


def listed(mod, topic):
    """A topic on lr-3-listed, on a NYSE leg (see the module's docstring)."""
    full, saw = leg(topic, [("NYSE", "USD", None)], D), None
    if topic == "dividend-growth":   # cash_turning blocks every line in the latest year
        for row in full["cash_flow_statement"]:
            row["freeCashFlow"] = 1e9
    out_of_age = topic in AGE_LIMITS or topic in SHARED_AGE or topic in STALE
    for seed, probe in ((s, p) for s in SEEDS for p in LINES):
        if saw and seed:
            break
        twin = LINES[(LINES.index(probe) + 1) % len(LINES)]

        def run_on(first_bar, fy="own", shared=False, day=D):
            """The book and the probe's rows readable on day (None: every cached row), the probe listed on first_bar,
            with its own, absent or stale rows and optionally its twin's ISIN."""
            rows = {t: list(rs) for t, rs in full.items()}
            rows["stock_eod"] = [r for r in rows["stock_eod"]
                                 if r["symbol"] != probe or r["date"] >= first_bar.isoformat()]
            for t in FY_TABLES:
                mine = [r for r in rows[t] if r["symbol"] == probe and r.get("period") == "FY"]
                rows[t] = [r for r in rows[t] if r["symbol"] != probe or r.get("period") != "FY"]
                if fy and not (fy == "old_no_income" and t == "income_statement"):
                    rows[t] += [r if fy == "own" else years_older(r, 6) for r in mine]
            if shared:
                isin = next(r["isin"] for r in rows["profile"] if r["symbol"] == twin)
                rows["profile"] = [{**r, "isin": isin} if r["symbol"] == probe else r for r in rows["profile"]]
            left = {}
            got = book(mod, topic, rows, ["NYSE"], seed, every=True,
                       cached=lambda con: left.update(readable_rows(con, probe, day)))
            return got, left
        for shared in (False, True):
            (got, left), (want, _) = (run_on(D + timedelta(days=1), fy, shared) for fy in ("own", None))
            check(not left, f"{topic}: {probe}, first bar the day after {D}, has rows readable on {D}: {left}")
            check(got == want, f"{topic}: {probe}, first bar the day after {D}{', with a listed twin' * shared}, "
                               f"changes the book (seed {seed}):\n  without its rows {want}\n  with them        {got}")
        without, _ = run_on(D, None)
        on_the_day, left = run_on(D)
        if not left:     # the topic's fetch leaves the line out, for its sector say, so no cache holds a row of it
            check(not run_on(D, day=None)[1], f"{topic}: {probe}, first bar on {D}, has no row readable that day")
            continue
        if on_the_day != without:
            saw = saw or (seed, probe)
        if out_of_age:
            old, _ = run_on(D, "old")
            # An old P/B still sets the value ranks, and a dividend can qualify without an F-Score.
            if topic in ("piotroski", "dividend-sustainability"):
                without, _ = run_on(D, "old_no_income")
            check(old == without, f"{topic}: {probe}, listed on {D} with rows six years old, changes the book (seed "
                                  f"{seed}):\n  baseline {without}\n  with old rows {old}")
    check(saw or topic in LONG_HISTORY, f"{topic}: no line listed on {D} changes the book, so an unlisted one can't "
                                        "be seen there: give the topic rows it selects from")
    check(not (saw and topic in LONG_HISTORY), f"{topic}: a line listed on {D} changes the book, so it isn't one of "
                                               "LONG_HISTORY")
    print(f"  {topic}: a line not listed on the day leaves the book alone"
          + (f"; listed that day it changes it (seed {saw[0]}, {saw[1]})" if saw else ", and holds no readable row"))


def years_older(row, years):
    """An FY row with its period end and filing dates `years` earlier."""
    back = lambda d: (date.fromisoformat(d) - timedelta(days=365 * years)).isoformat()
    out = {**row, "date": back(row["date"])}
    out["dateEpoch"] = ep(date.fromisoformat(out["date"]))
    out.update({c: back(row[c]) for c in ("filingDate", "acceptedDate") if row.get(c)})
    return out


# name: (exchanges, None for the pooled --global book; markets; day; True for a per-row scenario)
SCENARIOS = {
    "us": (["NYSE"], [("NYSE", "USD", None)], D, False),
    "nse": (["NSE"], [("NSE", "INR", 60)], D, False),
    "tsx_tsxv": (["TSX", "TSXV"], [("TSX", "CAD", 90), ("TSXV", "CAD", 120)], D, True),
    "pooled": (None, [("NYSE", "USD", None), ("NSE", "INR", 60)], D, True),
    "hkse_2009": (["HKSE"], [("HKSE", "HKD", 120)], date(2010, 4, 15), True),
}


def run(mod, topic, name, verbose=False):
    """Check the named scenario on the topic."""
    exchanges, markets, day, _ = SCENARIOS[name]
    return scenario(mod, topic, name, exchanges, markets, day, verbose)


def scenarios_of(mod):
    """The scenarios a topic runs: all applicable scenarios from its START_YEAR."""
    per_row = bool(getattr(mod, "LAG_RULES", du.LAG_RULES_V2).get("per_row"))
    return [n for n, (_, _, day, lr2) in SCENARIOS.items()
            if (per_row or not lr2) and day.year >= getattr(mod, "START_YEAR", 0)]


def mutants(topics):
    """Each mutant of the topics must fail its scenario."""
    with tempfile.TemporaryDirectory() as tmp:
        for i, (topic, name, label, anchor, new) in enumerate(MUTANTS):
            if topic not in topics:
                continue
            with open(os.path.join(ROOT, topic, "backtest.py")) as fh:
                src = fy_source(fh.read())
            expected = AGE_LIMITS[topic] if anchor == "public_epoch >" else 1
            check(src.count(anchor) == expected, f"expected {expected} of {anchor!r} in {topic}/backtest.py")
            mod = topic_from_text(src.replace(anchor, new), tmp, f"lag_mutant_{i}")
            try:
                {"no_fy": no_fy, "undated": undated, "age_bound": age_bound, "stale": stale, "split_year": split_year,
                 "negative_wc": negative_wc, "prior_year": prior_year, "picks": picks, "guard_block": guard_block,
                 "later_profit": later_profit, "quarter_lag": quarter_lag,
                 "listed": listed}.get(name, lambda m, t: run(m, t, name))(mod, topic)
            except SystemExit:
                print(f"  mutant caught: {topic} {name}, {label}")
                continue
            check(False, f"mutant missed: {topic} {name}, {label}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", help="comma-separated topics (default: gate 16's LAG_TOPICS)")
    ap.add_argument("--no-mutants", action="store_true")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()
    topics = share(args.topic.split(",") if args.topic
                   else sorted(t for t in LAG_TOPICS if os.path.isdir(os.path.join(ROOT, t))))
    for topic in topics:
        mod = load_topic(topic)
        for name in scenarios_of(mod):
            seen = run(mod, topic, name, args.verbose)
            saw = "; ".join(f"seed {s}, {p} on {ex}" for ex, (s, p) in seen.items())
            print(f"  {topic} {name}: a late probe left the book alone; a readable one changed it ({saw})")
        if getattr(mod, "LAG_RULES", {}).get("first_bar"):
            listed(mod, topic)
        if topic in NO_FY_NONE:
            no_fy(mod, topic)
        if topic in AGE_BOUND:
            age_bound(mod, topic)
        if topic in STALE:
            stale(mod, topic)
        if topic in SPLIT_YEAR:
            split_year(mod, topic)
        if topic in (*PAIRED, *SHARED_AGE):
            prior_year(mod, topic)
        if topic in PICK_FAULTS:
            picks(mod, topic)
        if topic in GUARDED:
            guard_block(load_topic(topic), topic)
        if topic == "working-capital":
            negative_wc(mod, topic)
        if topic == "oversold-quality":
            later_profit(load_topic(topic), topic)
        if topic == "low-vol-quality":
            volatility_ties(mod)
        if topic in EVENTS:
            undated(mod, topic)
        if topic == "revenue-surprise":
            quarter_lag(mod, topic)
    if not args.no_mutants:
        mutants(topics)
    print("PASS")


if __name__ == "__main__":
    main()
