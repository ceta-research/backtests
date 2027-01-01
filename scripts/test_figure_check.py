#!/usr/bin/env python3
"""Offline check that graham-net-net and graham-number put a per-share figure on the price's share basis after a split,
and leave out a line whose figure its own statements rule out (data_utils.load_figure_basis, figure_lines_sql; no network).

The rules are in METHODOLOGY.md (Filing and Selection Rules). Each case is one line of a made-up warehouse that the
topic's own fetch and screen read. Every mutant of data_utils.py or of a topic must trip a check, and not by
an error.

Usage:
    python scripts/test_figure_check.py
"""
import contextlib
import io
import json
import os
import sys
import tempfile
from datetime import date, datetime, timedelta, timezone

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from bulk_rows import insert_rows  # noqa: E402
from lag_fixture import PeriodEndLag  # noqa: E402
from source_text import from_text  # noqa: E402
from test_data_checks import FakeClient  # noqa: E402
from window_mutants import mutated  # noqa: E402

NET, GN = "graham-net-net", "graham-number"
DAY = {NET: date(2020, 4, 1), GN: date(2020, 1, 1)}     # a rebalance of each topic
FINAL = {NET: date(2025, 4, 1), GN: date(2025, 1, 1)}   # its last date, an exit only
FY, OLD_FY, FINAL_FY = date(2019, 6, 30), date(2018, 12, 31), date(2024, 6, 30)
FLOOR = 1e6
NAN, INF = float("nan"), float("inf")
IN, OUT, UNCHECKED = "in", "out", "unchecked"


def ep(d):
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp())


def days(n):
    return FY + timedelta(days=n)


# ---- one line per case. A sound line: figure 10 a share, price 5, 100M shares, cap 500M, year-end close 5, bound 1bn,
# so either share count gives 1.0x the bound. `bars`: (day, close, adjClose) around the year end. `later`: statements
# after it, (day, shares, period). A third item is what the figure is divided by, 1 without one.
SOUND = {"fig": 10.0, "price": 5.0, "shares": 100e6, "cap": 500e6, "bound": 1e9, "bars": [(FY, 5.0, 5.0)],
         "quote": "USD", "ccy": "USD"}
NO_BARS = {"bars": []}
PRESPLIT = {"fig": 40.0, "shares": 25e6, "bars": [(FY, 20.0, 20.0)]}     # SOUND before a 4:1 split
SPLIT4 = {**PRESPLIT, "splits": [("entry", 0, 4, 1)]}
AFTER_CLOSES = {**PRESPLIT, "cap": 125e6, "bars": [(FY, 5.0, 5.0)]}      # the closes restated, and the cap with them
CASES = {
    "SOUND": ({}, IN),
    # one count over at a time: the statement's can be on another split basis than the price, so the cap's decides
    "SHARES": ({"shares": 400e6}, IN),
    "SPLIT": ({"cap": 2e9}, OUT),
    # a split since the year end: the figure is divided by what the share count rose by since it was worked out. Its day
    # in the calendar can be up to a year after the entry, and counts then only once the price has fallen with it. With
    # no statement since, a fall from the year-end close says the count rose
    "SPLITON": ({**SPLIT4}, IN, 4),
    "SPLITYEAR": ({**PRESPLIT, "moves": [("entry", -2, 20.0)], "splits": [("entry", 365, 4, 1)]}, IN, 4),
    "SPLITOVER": ({**PRESPLIT, "moves": [("entry", -2, 20.0)], "splits": [("entry", 366, 4, 1)]}, IN),
    "SPLITLATE": ({**PRESPLIT, "price": 20.0, "splits": [("entry", 1, 4, 1)]}, IN),
    # 9104.T a year before its split: the statement already counts the new shares, the price doesn't
    "SPLITSTILL": ({**PRESPLIT, "price": 20.0, "shares": 100e6, "splits": [("entry", 1, 4, 1)],
                    "later": [("entry", 30, 100e6)]}, IN),
    # a stray bar on the old basis between the two days
    "SPLITSTRAY": ({"moves": [("entry", -3, 20.0)], "splits": [("entry", 0, 4, 1)]}, IN),
    "SPLITFY": ({**PRESPLIT, "shares": 100e6, "splits": [("fy", 0, 4, 1)]}, IN),
    # the fall is at least the square root of the ratio, on adjClose: here a dividend of 7 a share took the close down
    "SPLITROOT": ({**PRESPLIT, "price": 10.0, "splits": [("entry", 0, 4, 1)]}, IN, 4),
    "SPLITLESS": ({**PRESPLIT, "price": 10.01, "splits": [("entry", 0, 4, 1)]}, IN),
    "SPLITDIV": ({"cap": 1.2e9, "bars": [(FY, 12.0, 5.0)], "splits": [("entry", 0, 4, 1)]}, IN),
    **{f"SPLIT{k}": ({**PRESPLIT, "bars": [(FY, 20.0, v)], "splits": [("entry", 0, 4, 1)]}, IN)
       for k, v in (("NAN", NAN), ("INF", INF), ("ZERO", 0.0), ("NEG", -20.0))},
    **{f"AHEAD{k}": ({**PRESPLIT, "bars": [(FY, 20.0, v)], "splits": [("entry", 9, 4, 1)], "later": [("entry", 30, 100e6)]}, IN)
       for k, v in (("NAN", NAN), ("INF", INF), ("ZERO", 0.0), ("NULL", None))},
    # one bar gives both prices: of two on the day the higher adjClose, and none when the newest has none
    "SPLITBARS": ({**PRESPLIT, "bars": [(FY, 20.0, 5.0), (FY, 20.0, 20.0)], "splits": [("entry", 0, 4, 1)]}, IN, 4),
    "SPLITNULL": ({**PRESPLIT, "bars": [(days(-1), 20.0, 20.0), (FY, 20.0, None)], "splits": [("entry", 0, 4, 1)]}, IN),
    **{f"SPLITBAR{k}": ({**PRESPLIT, "bars": [(FY, 20.0, v), (FY, 20.0, 20.0)], "splits": [("entry", 0, 4, 1)]}, IN, 4)
       for k, v in (("INF", INF), ("NAN", NAN))},
    # a calendar row that is no ratio, before a split that is
    **{f"SPLITBAD{k}": ({**PRESPLIT, "splits": [("fy", 9, new, old), ("entry", 0, 4, 1)]}, IN, 4)
       for k, new, old in (("0", 1, 0), ("INF", INF, 1), ("NAN", NAN, 1))},
    # the smallest split read, one just under it, and a reverse split
    "SPLITHALF": ({"price": 3.0, "splits": [("fy", 9, 3, 2)], "later": [("fy", 92, 150e6)]}, IN, 1.5),
    "SPLITUNDER": ({"price": 3.0, "splits": [("fy", 9, 149, 100)], "later": [("fy", 92, 149e6)]}, IN),
    "REVERSE": ({"cap": 2e9, "splits": [("fy", 9, 1, 4)]}, OUT),
    "SPLITREV": ({**PRESPLIT, "splits": [("fy", 9, 1, 4), ("entry", 0, 4, 1)]}, IN, 4),
    # a split and then the consolidation that undoes it, both passed: nothing is left to divide by, whatever the market did
    "UNDONE": ({**PRESPLIT, "splits": [("fy", 9, 4, 1), ("fy", 99, 1, 4)]}, IN),
    "REVAHEAD": ({**PRESPLIT, "price": 10.5, "splits": [("fy", 9, 1, 4), ("entry", 9, 4, 1)], "later": [("entry", 30, 100e6)]}, IN),
    # two splits of 2:1, one listed on two days, and a second one the price hasn't followed yet
    "SPLITTWO": ({**PRESPLIT, "splits": [("fy", 9, 2, 1), ("entry", 0, 2, 1)]}, IN, 4),
    "SPLITTWICE": ({"fig": 20.0, "shares": 50e6, "bars": [(FY, 10.0, 10.0)],
                    "splits": [("entry", 0, 2, 1), ("entry", 1, 2, 1)]}, IN, 2),
    # the same ratio again within 30 days is the same split, a day later a second one. The price fell by half as much again
    "REPEAT30": ({"fig": 20.0, "price": 10 / 3, "shares": 50e6, "bars": [(FY, 10.0, 10.0)], "splits": [("fy", 9, 2, 1), ("fy", 39, 2, 1)]}, IN, 2),
    "MIXED": ({"fig": 60.0, "shares": 100e6 / 6, "bars": [(FY, 30.0, 30.0)], "splits": [("fy", 9, 2, 1), ("fy", 19, 3, 1)]}, IN, 6),
    "REPEAT31": ({**PRESPLIT, "splits": [("fy", 9, 2, 1), ("fy", 40, 2, 1)]}, IN, 4),
    "SPLITNEXT": ({**PRESPLIT, "splits": [("fy", 9, 4, 1), ("entry", 99, 10, 1)]}, IN, 4),
    # 7846.T: one split of 3:1 listed on two days, and the count rose 2.85 times
    "SPLITLISTED": ({"fig": 30.0, "shares": 100e6 / 3, "bars": [(FY, 15.0, 15.0)],
                     "splits": [("fy", 9, 3, 1), ("fy", 10, 3, 1)], "later": [("fy", 92, 95e6)]}, IN, 3),
    # the figure already counts the first of two splits: only the second is left
    "SPLITLEFT": ({"fig": 20.0, "shares": 50e6, "bars": [(FY, 10.0, 10.0)],
                   "splits": [("fy", 9, 2, 1), ("fy", 99, 3, 1)], "later": [("fy", 184, 150e6)]}, IN, 3),
    # ZYDUSWELL.NS: the vendor restated the closes, so nothing fell; the next quarter counts the new shares
    "CLOSES": ({**AFTER_CLOSES, "splits": [("fy", 60, 4, 1)], "later": [("fy", 92, 100e6)]}, IN, 4),
    # the same with no statement since: the year's own statement shows it, or nothing does
    "CLOSESST": ({**AFTER_CLOSES, "shares": 100e6, "splits": [("fy", 60, 4, 1)]}, IN, 4),
    "CLOSESDAY": ({**AFTER_CLOSES, "splits": [("entry", 0, 4, 1)], "later": [("entry", 9, 100e6)]}, IN, 4),
    "CLOSESNO": ({**AFTER_CLOSES, "splits": [("fy", 60, 4, 1)]}, IN),
    # both counts restated and only the figure not
    "FIGONLY": ({"fig": 40.0, "splits": [("fy", 60, 4, 1)], "later": [("fy", 92, 100e6)]}, IN, 4),
    # 8078.T: the cap / close count alone is off, and the figure is on the new shares already
    "CAPOFF": ({"cap": 300e6, "bars": [(FY, 20.0, 20.0)], "splits": [("entry", 60, 4, 1)], "later": [("entry", 80, 100e6)]}, IN),
    # only the cap / close count is near the figure's own, 25M: the statement counts six times as many
    "CAPOWN": ({**PRESPLIT, "cap": 600e6, "shares": 150e6, "splits": [("fy", 9, 2, 1)], "later": [("fy", 92, 40e6)]}, IN, 2),
    # SBSP3.SA: the vendor's cap is four times too small, and the statement counts the new shares
    "SPLITCAP": ({**PRESPLIT, "cap": 125e6, "shares": 100e6, "splits": [("entry", 0, 4, 1)]}, IN, 4),
    # all restated but the statement, which counts four times more: without a later one it is believed
    "SPLITDONE": ({"shares": 400e6, "splits": [("entry", 0, 4, 1)]}, IN, 4),
    "SPLITDONEQ": ({"shares": 400e6, "splits": [("entry", 0, 4, 1)], "later": [("entry", 30, 100e6)]}, IN),
    # the first later statement of any period, whatever the price did: the same count, just under twice, just over
    **{f"LATER{k}": ({**SPLIT4, "later": [("entry", 30, n)]}, IN, want)
       for k, n, want in (("1", 25e6, 1), ("UNDER", 49.9e6, 1), ("OVER", 50.1e6, 4), ("4", 100e6, 4))},
    "LATERFIRST": ({**SPLIT4, "later": [("entry", 30, 25e6), ("entry", 60, 100e6)]}, IN),
    "LATERFY": ({**SPLIT4, "later": [("entry", 30, 25e6, "FY")]}, IN),
    # two periods end on one day: the larger count, since a year's average can hold both share counts
    "LATERTWO": ({**SPLIT4,
                  "later": [("entry", 30, 40e6, "FY"), ("entry", 30, 100e6, "Q4")]}, IN, 4),
    # on the split's day at the earliest, 400 days on at the latest, and before the next split
    "LATERDAY": ({**SPLIT4, "later": [("entry", 0, 25e6)]}, IN),
    "LATEREARLY": ({**SPLIT4, "later": [("entry", -1, 25e6)]}, IN, 4),
    "LATER400": ({**SPLIT4, "later": [("entry", 400, 25e6)]}, IN),
    "LATER401": ({**SPLIT4, "later": [("entry", 401, 25e6)]}, IN, 4),
    **{f"LATERPAST{k}": ({"fig": 20.0, "shares": 50e6, "price": 10.0, "bars": [(FY, 10.0, 10.0)],
                          "splits": [("fy", 9, 2, 1), ("entry", 20, 4, 1)], "later": [("entry", after, 100e6)]}, IN, want)
       for k, after, want in (("", 20, 1), ("BEFORE", 19, 2))},
    # shares that are no number: the next statement counts
    **{f"LATER{k}": ({**AFTER_CLOSES, "splits": [("fy", 60, 4, 1)], "later": [("fy", 92, v), ("fy", 184, 100e6)]}, IN, 4)
       for k, v in (("NULL", None), ("ZERO", 0.0), ("NEG", -100e6), ("NAN", NAN), ("INF", INF))},
    # the figure's own count is the amount over the figure, within 25% of a count beside it, else that count
    **{f"OWN{k}": ({"bound": b, "splits": [("fy", 9, 2, 1)], "later": [("fy", 92, n)]}, IN, want)
       for k, b, n, want in (("125", 1.25e9, 160e6, 1), ("126", 1.26e9, 160e6, 2), ("80", 0.8e9, 114e6, 2),
                             ("79", 0.79e9, 114e6, 1))},
    "OWNNONE": ({**PRESPLIT, **NO_BARS, "shares": None, "splits": [("fy", 9, 4, 1)], "later": [("fy", 92, 100e6)]}, UNCHECKED),
    # the figure already counts a split that neither count beside it does: one split, then the second of two
    "FIGDONE": ({"shares": 25e6, "bars": [(FY, 20.0, 20.0)], "splits": [("entry", 0, 4, 1)], "later": [("entry", 30, 100e6)]}, IN),
    "FIGPART": ({"fig": 1e9 / 150e6, "price": 10 / 3, "shares": 50e6, "bars": [(FY, 10.0, 10.0)],
                 "splits": [("fy", 9, 2, 1), ("fy", 99, 3, 1)], "later": [("fy", 184, 150e6)]}, IN),
    # a split 800 days after the entry explains nothing: a figure four times too high stays over the limit
    "FIGFAR": ({"fig": 40.0, "splits": [("fy", 9, 2, 1), ("entry", 800, 2, 1)], "later": [("fy", 92, 100e6)]}, OUT),
    # all but the second split restated, and no statement since: the close fell by 3, not by 6
    "FELLPART": ({"fig": 20.0, "price": 4.0, "shares": 50e6, "cap": 600e6, "bars": [(FY, 12.0, 12.0)],
                  "splits": [("fy", 9, 2, 1), ("entry", 0, 3, 1)]}, IN, 3),
    # a consolidation after the entry takes the count back: the statement past it says nothing of the split
    "THENBACK": ({**SPLIT4, "splits": [("entry", 0, 4, 1), ("entry", 20, 1, 4)], "later": [("entry", 30, 25e6)]}, IN, 4),
    "BACKHALF": ({**SPLIT4, "splits": [("entry", 0, 4, 1), ("entry", 20, 2, 3)], "later": [("entry", 30, 49e6)]}, IN, 4),
    # the vendor restates that statement for changes of a later year too: FGR.PA's figure counts the split, DD's doesn't
    "LATERUP": ({"splits": [("fy", 9, 3, 1), ("fy", 640, 2, 1)], "later": [("fy", 92, 200e6)]}, IN),
    "LATERDOWN": ({"fig": 20.0, "shares": 50e6, "bars": [(FY, 10.0, 10.0)], "splits": [("fy", 9, 2, 1), ("fy", 640, 1, 10)],
                   "later": [("fy", 92, 10e6)]}, IN, 2),
    # the limit reads the count without them: ten times it would be over
    "LATERTEN": ({"fig": 20.0, "shares": 50e6, "bars": [(FY, 10.0, 10.0)], "splits": [("fy", 9, 2, 1), ("fy", 640, 10, 1)],
                  "later": [("fy", 92, 1e9)]}, IN, 2),
    # a later change explains a count only when it fits: 2.6 is as near to 1 x 2 as to 2, and the split stands
    "LATERSAME": ({"fig": 20.0, "shares": 50e6, "bars": [(FY, 10.0, 10.0)], "splits": [("fy", 9, 2, 1), ("fy", 640, 2, 1)],
                   "later": [("fy", 92, 130e6)]}, IN, 2),
    # 4 is 1 x 4 as well as 2 x 2: the smaller division
    "LATERTIE": ({"splits": [("fy", 9, 2, 1), ("fy", 640, 2, 1), ("fy", 800, 2, 1)], "later": [("fy", 92, 400e6)]}, IN),
    # a figure that counts a consolidation still to come isn't divided: it is too high for the price, and the limit says so
    "CONSOLAHEAD": ({"splits": [("entry", 9, 1, 10)], "cap": 1e10}, OUT),
    # a count that fits as it is isn't explained by them: 1.2 is nearer to 2 x 2/3 than to 1
    "LATERFITS": ({"splits": [("fy", 9, 2, 1), ("fy", 640, 2, 3)], "later": [("fy", 92, 120e6)]}, IN),
    # a coming split counts once adjClose moves by its ratio in one step: not in a slow fall, and not when it moves back
    "SLOWFALL": ({"fig": 20.0, "shares": 50e6, "bars": [(FY, 10.0, 10.0)], "moves": [("entry", -9, 7.0), ("entry", -5, 5.6)],
                  "splits": [("entry", 200, 2, 1)]}, IN),
    "STEPBACK": ({"fig": 20.0, "price": 10.0, "shares": 50e6, "bars": [(FY, 10.0, 10.0)], "moves": [("entry", -12, 10.0), ("entry", -9, 5.0), ("entry", -5, 10.0)],
                  "splits": [("entry", 200, 2, 1)], "later": [("entry", 210, 100e6)]}, IN),
    "STEPLATE": ({"fig": 20.0, "price": 10.0, "shares": 50e6, "bars": [(FY, 10.0, 10.0)], "moves": [("entry", 1, 5.0)],
                  "splits": [("entry", 200, 2, 1)], "later": [("entry", 210, 100e6)]}, IN),
    **{f"STEP{k}": ({"fig": 20.0, "shares": 50e6, "cap": c * 50e6, "bars": [(FY, c, c)], "splits": [("entry", 9, 2, 1)]}, IN, want)
       for k, c, want in (("110", 11.0, 2), ("111", 11.1, 1), ("91", 5 * 2 / 1.1, 2), ("90", 9.0, 1))},
    # the fall can be anywhere from the year end on, however far off the split's day is. One on the year end's bar is older
    "STEPFAR": ({**PRESPLIT, "moves": [("fy", 20, 20.0), ("fy", 21, 5.0)], "splits": [("entry", 365, 4, 1)]}, IN, 4),
    "STEPOLD": ({"fig": 20.0, "shares": 50e6, "cap": 250e6, "bars": [(days(-3), 10.0, 10.0), (FY, 5.0, 5.0)], "splits": [("entry", 9, 2, 1)],
                 "later": [("entry", 30, 100e6)], "older": {}}, IN),
    # the last such move decides: a doubling earlier in the year doesn't undo a later halving
    "STEPAGAIN": ({"fig": 20.0, "shares": 50e6, "bars": [(FY, 10.0, 10.0)],
                   "moves": [("fy", 20, 20.0), ("fy", 30, 15.0), ("fy", 40, 12.0), ("fy", 50, 10.0)], "splits": [("entry", 9, 2, 1)],
                   "later": [("entry", 30, 100e6)]}, IN, 2),
    # 027410.KS: a stray bar at 1.85 times less, back up by 1.6. A rise undoes the fall from the root of the ratio on, up to
    # the ratio times that root: 1.4 is the market's, and 8 another stray bar
    "STEPSTRAY": ({"fig": 20.0, "price": 10.0, "shares": 50e6, "bars": [(FY, 10.0, 10.0)],
                   "moves": [("entry", -12, 10.0), ("entry", -9, 5.4), ("entry", -5, 8.7)], "splits": [("entry", 200, 2, 1)],
                   "later": [("entry", 210, 100e6)]}, IN),
    **{f"STEPRISE{k}": ({"fig": 20.0, "shares": 50e6, "bars": [(FY, 10.0, 10.0)], "moves": [("fy", 20, 10.0), ("fy", 21, 5.0), ("fy", 22, top)],
                         "splits": [("entry", 200, 2, 1)], "later": [("entry", 210, 100e6)]}, IN, 2) for k, top in (("14", 7.0), ("80", 40.0))},
    # a stray bar at twice the price: nearly always one the vendor left on the old basis, so the return is the split's fall
    "STEPHIGH": ({"fig": 20.0, "price": 9.5, "shares": 50e6, "bars": [(FY, 10.0, 10.0)],
                  "moves": [("entry", -12, 10.0), ("entry", -9, 20.0), ("entry", -5, 10.0)], "splits": [("entry", 200, 2, 1)],
                  "later": [("entry", 210, 100e6)]}, IN, 2),
    # one fall is one split's, the nearest in time and the earlier on a tie, when two ratios are within 10% of it
    "STEPSHARED": ({"fig": 40.0, "price": 10.0, "shares": 25e6, "bars": [(FY, 20.0, 20.0)], "moves": [("fy", 8, 20.0), ("fy", 9, 10.0)],
                    "splits": [("fy", 9, 2, 1), ("entry", 9, 21, 10)], "later": [("fy", 92, 50e6), ("entry", 30, 105e6)]}, IN, 2),
    "STEPTIE": ({"fig": 40.0, "price": 10.0, "shares": 25e6, "bars": [(FY, 20.0, 20.0)], "moves": [("entry", -2, 20.0)],
                 "splits": [("entry", -10, 2, 1), ("entry", 10, 21, 10)], "later": [("entry", 5, 50e6), ("entry", 30, 105e6)]}, IN, 2),
    "STEPLATER": ({"fig": 40.0, "price": 10.0, "shares": 25e6, "bars": [(FY, 20.0, 20.0)], "moves": [("entry", -2, 20.0)],
                   "splits": [("entry", -20, 2, 1), ("entry", 10, 21, 10)], "later": [("entry", -15, 50e6), ("entry", 30, 105e6)]}, IN, 4.2),
    # a coming split counts only after each change listed before it has shown too: here a 3:1 that fell, behind a 2:1 or a 1:2
    **{f"STEPSKIP{k}": ({"fig": 60.0, "price": 10.0, "shares": 5e8 / 30, "bars": [(FY, 30.0, 30.0)],
                         "splits": [("entry", 9, new, old), ("entry", 20, 3, 1)], "later": [("entry", 30, n)]}, IN)
       for k, new, old, n in (("UP", 2, 1, 100e6), ("DOWN", 1, 2, 25e6))},
    # the vendor lists the year in a second currency too: the fall is each row's own, and counts once
    "STEPTWIN": ({**PRESPLIT, "twin": "AAA", "splits": [("entry", 9, 4, 1)], "later": [("entry", 30, 100e6)]}, IN, 4),
    # and one that has shown counts, whatever is listed behind it
    "STEPFIRST": ({"fig": 40.0, "price": 10.0, "shares": 25e6, "bars": [(FY, 20.0, 20.0)], "splits": [("entry", 9, 2, 1), ("entry", 20, 3, 1)],
                   "later": [("entry", 15, 50e6)]}, IN, 2),
    # a split before the year end is no candidate, however near the fall, nor through an older fiscal year of the line
    "STEPBEFORE": ({"fig": 20.0, "shares": 50e6, "bars": [(FY, 10.0, 10.0)], "moves": [("fy", 20, 10.0), ("fy", 21, 5.0)],
                    "splits": [("fy", -60, 21, 10), ("entry", 9, 2, 1)], "later": [("entry", 30, 100e6)], "older": {}}, IN, 2),
    # a rise undoes any split's fall, also when it fits a nearer split that has none
    "STEPTRIP": ({"fig": 40.0, "price": 10.0, "shares": 25e6, "cap": 250e6, "bars": [(FY, 10.0, 10.0)], "moves": [("entry", -9, 10.0), ("entry", -5, 5.0)],
                  "splits": [("entry", -3, 5, 2), ("entry", 30, 2, 1)], "later": [("entry", 5, 62.5e6), ("entry", 40, 125e6)]}, IN, 2.5),
    # the smallest rise that undoes a 3:2 split
    "STEPRISE15": ({"fig": 15.0, "price": 7.5, "shares": 100e6 / 1.5, "bars": [(FY, 7.5, 7.5)],
                    "moves": [("entry", -12, 7.5), ("entry", -9, 5.0), ("entry", -5, 6.15)], "splits": [("entry", 9, 3, 2)],
                    "later": [("entry", 30, 100e6)]}, IN),
    # the price before the fall is at most as old as a year-end close can be
    "STEPSTALE": ({**PRESPLIT, "bars": [(days(-500), 20.0, 20.0), (FY, 20.0, None)], "splits": [("entry", 9, 4, 1)],
                   "later": [("entry", 30, 100e6)]}, IN),
    **{f"STEPDAY{n}": ({"fig": 20.0, "shares": 50e6, "bars": [(days(-n), 10.0, 10.0)], "splits": [("entry", 9, 2, 1)],
                        "later": [("entry", 30, 100e6)]}, IN, want) for n, want in ((12, 2), (13, 1))},
    # a coming split after a passed one: the fall is the split's own ratio, and the figure is divided by both
    "STEPOWN": ({"fig": 80.0, "shares": 12.5e6, "bars": [(FY, 40.0, 40.0)], "moves": [("fy", 9, 20.0), ("entry", -2, 20.0)],
                 "splits": [("fy", 9, 2, 1), ("entry", 1, 4, 1)], "later": [("fy", 92, 25e6), ("entry", 30, 100e6)]}, IN, 8),
    # of two bars on a day the higher adjClose that is a number, and a bar without one is no step
    **{f"STEPBAR{k}": ({**PRESPLIT, "bars": [(FY, 20.0, v), (FY, 20.0, 20.0)], "splits": [("entry", 9, 4, 1)]}, IN, 4)
       for k, v in (("LOW", 5.0), ("INF", INF), ("NAN", NAN))},
    "STEPZERO": ({**PRESPLIT, "moves": [("entry", -2, 0.0)], "splits": [("entry", 9, 4, 1)]}, IN, 4),
    # a calendar row that is no split doesn't come between
    **{f"JUNK{k}": ({**SPLIT4, "splits": [("entry", 0, 4, 1), ("entry", 20, new, old)], "later": [("entry", 30, 25e6)]}, IN)
       for k, new, old in (("ZERO", 0, 1), ("INF", 1, INF), ("NAN", 1, NAN), ("TOPNAN", NAN, 1))},
    # at the figure before the split, so it wasn't cheap: 12.06 / 3 * 3 is over 12.06 in floats
    "EVEN": ({"fig": 12.06, "price": 12.06, "shares": 100e6 / 3, "cap": 1.206e9, "bound": 402e6, "bars": [(FY, 36.18, 36.18)],
              "splits": [("fy", 9, 3, 1)], "later": [("fy", 92, 100e6)]}, IN, 3),
    # a figure four times too high for another reason, then a split: the limit reads the divided figure and today's count
    "BADSPLIT": ({"fig": 40.0, "splits": [("fy", 9, 2, 1)], "later": [("fy", 92, 200e6)]}, OUT, 2),
    # the limit: 3.0 on each count, a decimal product DuckDB rounds up, then just over
    "AT3S": ({"shares": 300e6, **NO_BARS}, IN),
    "AT3C": ({"cap": 1.5e9}, IN),
    "DECI": ({"fig": 1.12, "price": 0.9, "shares": 300e6, "cap": 90e6, "bound": 112e6, **NO_BARS}, IN),
    "OVERS": ({"shares": 301e6, **NO_BARS}, OUT),
    "OVERC": ({"cap": 1.505e9}, OUT),
    # nothing to test with
    "NOBAL": ({"no_balance": True}, UNCHECKED),
    "NOARMS": ({"shares": None, **NO_BARS}, UNCHECKED),
    # one count missing: the other decides
    "CAPIN": ({"shares": None}, IN),
    "CAPOUT": ({"shares": None, "cap": 2e9}, OUT),
    "SHSIN": (NO_BARS, IN),
    "SHSOUT": ({"shares": 400e6, **NO_BARS}, OUT),
    # units: the cap / close count needs the figure in the price's unit
    "PENCE": ({"quote": "GBp", "ccy": "GBP", "price": 500.0, "bars": [(FY, 500.0, 500.0)]}, IN),
    "PENCEX": ({"quote": "GBp", "ccy": "GBP", "price": 500.0, "bars": [(FY, 500.0, 500.0)], "cap": 2e9}, OUT),
    "RUPEE": ({"ccy": "INR", "fig": 750.0, "cap": 500e6 * 75, "bound": 75e9}, IN),
    "RUPEEX": ({"ccy": "INR", "fig": 750.0, "cap": 2e9 * 75, "bound": 75e9}, OUT),
    # the lira goes from 5 to 20 a dollar between the year end and the rebalance: the year end's rate gives the count
    "DRIFT": ({"quote": "TRY", "price": 40.0, "bars": [(FY, 25.0, 25.0)]}, IN),
    "DRIFTX": ({"ccy": "TRY", "fig": 200.0, "cap": 1e10, "bound": 2e10}, OUT),
    # a rate 7 days old still serves, one 8 days old doesn't, on either side of the pair
    "RATE7": ({"ccy": "PLN", "fig": 40.0, "cap": 8e9, "bound": 4e9}, OUT),
    "RATE8": ({"ccy": "CZK", "fig": 40.0, "cap": 8e9, "bound": 4e9}, IN),
    "QUOTE7": ({"quote": "PLN", "price": 20.0, "cap": 2e9, "bars": [(FY, 20.0, 20.0)]}, OUT),
    "QUOTE8": ({"quote": "CZK", "price": 20.0, "cap": 2e9, "bars": [(FY, 20.0, 20.0)]}, IN),
    # the year-end close: close and not adjClose, the newest in the 12 days to the period end
    "ADJ": ({"bars": [(FY, 5.0, 1.0)]}, IN),
    "DAY12": ({"bars": [(days(-12), 1.0, 1.0)]}, OUT),
    "DAY13": ({"bars": [(days(-13), 1.0, 1.0)]}, IN),
    "AFTER": ({"bars": [(days(1), 1.0, 1.0)]}, IN),
    "NEWEST": ({"bars": [(days(-10), 1.0, 1.0), (days(-1), 5.0, 5.0)]}, IN),
    "ZEROCL": ({"shares": None, "bars": [(days(-1), 5.0, 5.0), (FY, 0.0, 0.0)]}, IN),
    # a statement in another currency than the figure is no bound
    "CCYBAL": ({"balance_ccy": "EUR", "bound": 1e6}, UNCHECKED),
    # and one beside it in the figure's own currency still is
    "TWOBAL": ({"bound": 1e6, "second": {"balance_ccy": "EUR", "income_ccy": "EUR", "bound": 1e12}}, OUT),
    "TWOINC": ({"second": {"income_ccy": "EUR", "shares": 900e6}, **NO_BARS}, IN),
    # unusable numbers switch off their own count or bound
    **{f"SH{k}": ({"shares": v, **NO_BARS}, UNCHECKED) for k, v in (("NAN", NAN), ("INF", INF), ("ZERO", 0.0), ("NEG", -400e6))},
    **{f"SX{k}": ({"shares": v, "cap": 2e9}, OUT) for k, v in (("NAN", NAN), ("INF", INF), ("ZERO", 0.0), ("NEG", -1.0))},
    **{f"CL{k}": ({"bars": [(FY, v, v)]}, IN) for k, v in (("NAN", NAN), ("INF", INF), ("NEG", -5.0))},
    **{f"CAP{k}": ({"cap": v}, IN) for k, v in (("NAN", NAN), ("INF", INF))},
    # the latest filing decides, and only its own statements test it
    "LASTBAD": ({"cap": 2e9, "older": {}}, OUT),
    "LASTOK": ({"older": {"cap": 2e9, "shares": 900e6, "bound": 1e6}}, IN),
    # a quarter that ends on the same day isn't the year's statement
    "QUARTER": ({"quarter": {"shares": 900e6}, **NO_BARS}, IN),
    "QUARTERX": ({"bound": 1e6, "quarter": {"bound": 1e12}}, OUT),
    # priced above its figure: ruled out, but no candidate, so not counted
    "ABOVE": ({"price": 20.0, "cap": 2e9}, OUT),
}
ONLY = {
    NET: {
        # LOAN on 2025-12-31: receivables of 60bn inside current assets of 1.87M, and the figure follows them
        "LOANLIKE": ({"fig": 3964.8, "price": 3.5, "shares": 11438024.0, "cap": 53186811.6, "bound": 1871064.0,
                      "bars": [(FY, 4.65, 4.65)], "parts": (204889000.0, 60218841000.0, 0.0, 19251187.0)}, OUT),
        "INCCCY": ({"income_ccy": "EUR"}, IN),              # the NCAV bound reads no income, and shares have no currency
        "CANEG": ({"bound": -1e9}, UNCHECKED),
        # an insurer or broker reports no current assets and the vendor writes 0: total assets are the limit
        "ZEROCA": ({"bound": 0.0, "ta": 1e9}, IN),
        "ZEROCAX": ({"bound": 0.0, "ta": 1e8}, OUT),
        "ZEROTA": ({"bound": 0.0, "ta": 0.0}, UNCHECKED),
        "INFTA": ({"bound": 0.0, "ta": INF}, UNCHECKED),
        "CANAN": ({"bound": NAN}, UNCHECKED),
        "CAINF": ({"bound": INF}, UNCHECKED),
        "LATER2": ({**SPLIT4, "later": [("entry", 30, 50e6)]}, IN),     # a tie: undivided
        # a balance sheet whose own total is no count: the cap / close count is the figure's
        **{f"AMT{k}": ({**PRESPLIT, "parts": (v, 0.0, 0.0, debt), "splits": [("fy", 9, 4, 1)], "later": [("fy", 92, 100e6)]}, IN, 4)
           for k, v, debt in (("NEG", 0.0, 1e9), ("ZERO", 1e9, 1e9), ("NAN", NAN, 0.0), ("INF", INF, 0.0), ("NULL", 1e9, None))},
        # cash in full, 0.75 of receivables and half the inventory, less what it owes: 25M shares, and not 20 or 50
        "AMTSUM": ({**PRESPLIT, "cap": 2e9, "shares": 30e6, "parts": (600e6, 800e6, 400e6, 400e6), "splits": [("fy", 9, 4, 1)],
                    "later": [("fy", 92, 52e6)]}, IN, 4),
    },
    GN: {
        "LOSS": ({"ni": -1e8, "eq": 1e9}, OUT),
        "LOSSNA": ({"ni": -1e8, "eq": 1e9, "shares": None, **NO_BARS}, UNCHECKED),
        "NEGEQ": ({"ni": 1e8, "eq": -1e9}, OUT),
        "BOTHNEG": ({"ni": -1e9, "eq": -1e10}, OUT),        # their product alone would allow the figure
        "ZERONI": ({"ni": 0.0, "eq": 1e9}, UNCHECKED),
        "ZEROEQ": ({"ni": 1e8, "eq": 0.0}, UNCHECKED),
        "NONI": ({"ni": None, "eq": 1e9}, UNCHECKED),
        "NOEQ": ({"ni": 1e8, "eq": None}, UNCHECKED),
        "NANNI": ({"ni": NAN, "eq": 1e9}, UNCHECKED),
        "INFEQ": ({"ni": 1e8, "eq": INF}, UNCHECKED),
        "INCCCY": ({"income_ccy": "EUR", "ni": 1.0, "eq": 1e9}, UNCHECKED),
    },
}
# Twins on one ISIN: the first sorts first, so it takes the slot unless it leaves before the dedup: TWA is ruled out, and
# TWC's price is below its figure only until that is divided
TWINS = {"TWA": ({"cap": 2e9}, OUT), "TWB": ({}, IN),
         "TWC": ({**PRESPLIT, "price": 12.0, "splits": [("fy", 9, 4, 1)], "later": [("fy", 92, 100e6)]}, IN, 4), "TWD": ({}, IN)}
ISIN = {"TWA": "US00000TWIN1", "TWB": "US00000TWIN1", "TWC": "US00000TWIN2", "TWD": "US00000TWIN2"}
RECEIPT = "ADRX"        # a receipt across currencies: dropped by the currency rule, in neither figure count


def cases(topic):
    """symbol -> (spec, flag, what its figure is divided by)."""
    return {s: (*c, 1)[:3] for s, c in {**CASES, **ONLY[topic], **TWINS}.items()}


def below(spec, ratio=1):
    """Is the line priced below its figure over `ratio`? RUPEE, DRIFT and the like keep the price at half of it."""
    s = {**SOUND, **spec}
    return s["quote"] != s["ccy"] or s["price"] < s["fig"] / ratio


def statements(topic, spec):
    """(balance values, income values) that give the topic's bound: totalCurrentAssets, equity, the NCAV parts; net
    income, shares."""
    b = spec["bound"]
    ni, eq = spec.get("ni", None if b is None else b / 22.5), spec.get("eq", b)     # sqrt(22.5 x b / 22.5 x b) = b
    parts = spec.get("parts", (b, 0.0, 0.0, 0.0))       # cash alone makes up the NCAV
    return (b, eq, spec.get("ta", 1e12), *parts), (ni, spec["shares"])


TABLES = {
    "profile": "symbol VARCHAR, exchange VARCHAR, country VARCHAR, isin VARCHAR, isActivelyTrading BOOLEAN,"
               " currency VARCHAR, isAdr BOOLEAN",
    "key_metrics": "symbol VARCHAR, period VARCHAR, date DATE, dateEpoch UINTEGER, grahamNetNet DOUBLE,"
                   " grahamNumber DOUBLE, marketCap DOUBLE, currentRatio DOUBLE, reportedCurrency VARCHAR",
    "balance_sheet": "symbol VARCHAR, period VARCHAR, date DATE, dateEpoch UINTEGER, reportedCurrency VARCHAR,"
                     " totalCurrentAssets DOUBLE, totalStockholdersEquity DOUBLE, totalAssets DOUBLE, cashAndShortTermInvestments DOUBLE,"
                     " netReceivables DOUBLE, inventory DOUBLE, totalLiabilities DOUBLE",
    "income_statement": "symbol VARCHAR, period VARCHAR, date DATE, dateEpoch UINTEGER, reportedCurrency VARCHAR,"
                        " netIncome DOUBLE, weightedAverageShsOut DOUBLE",
    "stock_eod": "symbol VARCHAR, date DATE, dateEpoch UINTEGER, close DOUBLE, adjClose DOUBLE, volume DOUBLE",
    "forex_prices_daily": "symbol VARCHAR, date DATE, dateEpoch UINTEGER, close DOUBLE",
    "splits_calendar": "symbol VARCHAR, date DATE, dateEpoch UINTEGER, numerator DOUBLE, denominator DOUBLE",
}


class Source:
    """The made-up warehouse: rows gathered per table, then loaded in the order given (or reversed)."""

    def __init__(self, topic):
        self.topic, self.rows = topic, {t: [] for t in TABLES}

    def fy(self, sym, spec, fy, period="FY"):
        s = {**SOUND, **spec}
        bal, inc = statements(self.topic, s)
        if period == "FY":
            self.rows["key_metrics"].append((sym, period, fy, ep(fy), s["fig"], s["fig"], s["cap"], 2.0, s["ccy"]))
        if not s.get("no_balance"):
            self.rows["balance_sheet"].append((sym, period, fy, ep(fy), s.get("balance_ccy", s["ccy"]), *bal))
        self.rows["income_statement"].append((sym, period, fy, ep(fy), s.get("income_ccy", s["ccy"]), *inc))

    def bar(self, sym, day, close, adj="close"):
        self.rows["stock_eod"].append((sym, day, ep(day), close, close if adj == "close" else adj, 1e6))

    def line(self, sym, spec, fy=FY, day=None, isin=None, adr=False):
        s = {**SOUND, **spec}
        self.rows["profile"].append((sym, "NYSE", "US", isin or f"US{sym:_<10}", True, s["quote"], adr))
        self.fy(sym, spec, fy)
        if "older" in s:
            self.fy(sym, s["older"], OLD_FY)
        entry = (day or DAY[self.topic]) + timedelta(days=1)
        if "twin" in s:
            self.rows["key_metrics"].append((sym, "FY", fy, ep(fy), s["fig"], s["fig"], s["cap"], 2.0, s["twin"]))
        if "second" in s:
            self.fy(sym, s["second"], fy)
            self.rows["key_metrics"].pop()
        if "quarter" in s:
            self.fy(sym, s["quarter"], fy, period="Q4")
        for d, close, adj in s["bars"]:
            self.bar(sym, d + (fy - FY), close, adj)
        self.bar(sym, entry, s["price"])
        base = {"entry": entry, "fy": fy}
        for start, after, shares, *period in s.get("later", ()):
            d = base[start] + timedelta(days=after)
            self.rows["income_statement"].append((sym, *(period or ["Q2"]), d, ep(d), s["ccy"], 1.0, shares))
        for start, after, close in s.get("moves", ()):
            self.bar(sym, base[start] + timedelta(days=after), close)
        for start, after, new, old in s.get("splits", ()):
            d = base[start] + timedelta(days=after)
            self.rows["splits_calendar"].append((sym, d, ep(d), new, old))

    def fx(self, day):
        # Size reads the previous close. The figure's own rate still comes from the entry bar.
        for ccy, rate in (("GBP", 0.8), ("INR", 75.0), ("TWD", 30.0), ("TRY", 20.0), ("PLN", 4.0), ("CZK", 4.0)):
            before = day - timedelta(days=2)
            self.rows["forex_prices_daily"].append((f"USD{ccy}", before, ep(before), rate))
        for ccy, rate, year_end, age in (("INR", 75.0, 75.0, 0), ("TWD", 30.0, 30.0, 0), ("EUR", 0.9, 0.9, 0),
                                         ("TRY", 20.0, 5.0, 0), ("PLN", 4.0, 4.0, 7), ("CZK", 4.0, 4.0, 8)):
            for d, x in ((day, rate), (days(-age), year_end)):
                self.rows["forex_prices_daily"].append((f"USD{ccy}", d, ep(d), x))

    def db(self, backwards=False):
        con = duckdb.connect()
        for table, cols in TABLES.items():
            con.execute(f"CREATE TABLE {table}({cols})")
            insert_rows(con, table, self.rows[table][::-1] if backwards else self.rows[table])
        return con


def case_source(topic):
    src = Source(topic)
    for sym, (spec, *_) in cases(topic).items():
        src.line(sym, spec, isin=ISIN.get(sym))
    src.line(RECEIPT, {"ccy": "TWD", "fig": 300.0, "cap": 2e9, "splits": [("fy", 9, 4, 1)], "later": [("fy", 92, 4e8)]}, adr=True)
    src.fx(DAY[topic] + timedelta(days=1))
    return src


def basis_query(sql):
    return "totalCurrentAssets" in sql or "totalStockholdersEquity" in sql


class Client(FakeClient):
    """CetaResearch on a source database. `basis` changes what the statement query returns: "cut" flags it as cut by
    the row cap, "empty" sends a typed file with no rows, "bytes" nothing at all, "fail" raises."""

    def __init__(self, src, basis=None):
        super().__init__(src)
        self.basis, self.last_query_cut = basis, None

    def query(self, sql, format="json", **kw):
        mode = self.basis if basis_query(sql) else None
        self.last_query_cut = mode == "cut"
        if mode == "fail":
            raise ConnectionError("the statement query failed")
        if mode == "bytes":
            return b""
        return super().query(f"SELECT * FROM ({sql}) LIMIT 0" if mode == "empty" else sql, format=format, **kw)


def load(topic, edits=()):
    """The topic's module, with `edits` applied to whichever of its source and data_utils.py holds each anchor."""
    path = os.path.join(ROOT, topic, "backtest.py")
    with open(path) as fh, mutated(fh.read(), edits, "data_utils") as src:
        return from_text(src, path, topic.replace("-", "_"))


def fetch(mod, client, topic):
    with contextlib.redirect_stdout(io.StringIO()):
        return mod.fetch_data_via_api(client, ["NYSE"], [DAY[topic]], lag=PeriodEndLag(45))


def conv(mod, con, topic):
    ctes, params = (mod.ncav_lines_sql if topic == NET else mod.gn_lines_sql)(DAY[topic], FLOOR)
    return con.execute(ctes + " SELECT symbol, ruled_out, unchecked, round(split_ratio, 9) FROM conv", params).fetchall()


def book(mod, con, topic):
    """The screen's rows in its order: (symbol, price over figure)."""
    mod.MAX_STOCKS = 1000
    return [(r[0], r[-1]) for r in mod.screen_stocks(con, DAY[topic], FLOOR, figures=True)]


def screen_failures(mod, topic):
    out, want = [], cases(topic)
    con = fetch(mod, Client(case_source(topic).db()), topic)
    rows = conv(mod, con, topic)
    if (RECEIPT, True, False) not in [r[:3] for r in rows]:
        out.append("the receipt isn't over its limit, so its absence from the counts shows nothing")
    rows = [r for r in rows if r[0] != RECEIPT]
    out += [f"{s}: a flag is NULL ({r}, {u})" for s, r, u, _ in rows if r is None or u is None]
    if sorted(r[0] for r in rows) != sorted(want):
        out.append(f"conv holds {len(rows)} rows for {len(want)} lines")
    got = {s: (OUT if r else UNCHECKED if u else IN, n) for s, r, u, n in rows}
    for s, (_, flag, ratio) in want.items():
        found, n = got.get(s, (None, None))
        out += [f"{s}: {found}, want {flag}"] * (found != flag) + [f"{s}: divided by {n}, want {ratio}"] * (n != ratio)
    held = {s for s, (spec, flag, ratio) in want.items() if flag != OUT and below(spec, ratio)}
    rows = book(mod, con, topic)
    if {s for s, _ in rows} != held or len(rows) != len(held):
        out.append(f"book differs by {sorted({s for s, _ in rows} ^ held)}")
    if rows != sorted(rows, key=lambda r: (r[1], r[0])):
        out.append("the book isn't in the order of price over figure")
    for s, x in rows:
        spec, _, ratio = want[s]
        spec = {**SOUND, **spec}
        if spec["quote"] == spec["ccy"] and abs(x / (spec["price"] * ratio / spec["fig"]) - 1) > 1e-9:
            out.append(f"{s}: price over figure {x}")
    counts = tuple(mod.figure_counts(con, DAY[topic], FLOOR))
    hand = tuple(sum(flag == f and below(spec, ratio) for spec, flag, ratio in want.values()) for f in (OUT, UNCHECKED))
    hand += (sum(ratio > 1 and below(spec) for spec, _, ratio in want.values()),)
    if counts != hand:
        out.append(f"counts {counts}, want {hand}")
    if mod.ccy_excluded(con, DAY[topic], FLOOR) != 1:
        out.append("the currency count changed")
    return out


def order_failures(mod, topic):
    """Two statements, two bars or two metric rows on one date: one conv row, and the same answer whichever came first."""
    src = Source(topic)
    for sym, spec in (("DUPB", {"bound": 1e6}), ("DUPI", {"shares": 900e6})):
        src.line(sym, NO_BARS)
        src.fy(sym, spec, FY)
        src.rows["key_metrics"].pop()
    src.line("DUPC", {})
    src.bar("DUPC", FY, 1.0)
    src.line("DUPQ", {**SPLIT4, "later": [("entry", 30, 40e6, "FY"), ("entry", 30, 100e6, "Q4")]})
    src.line("DUPM", {})
    src.rows["key_metrics"].append(src.rows["key_metrics"][-1][:-1] + ("EUR",))
    got = [sorted(conv(mod, fetch(mod, Client(src.db(back)), topic), topic)) for back in (False, True)]
    out = [] if got[0] == got[1] else [f"the answer follows the row order: {got}"]
    there, back = (dict((r[0], r[1:]) for r in conv(mod, fetch(mod, Client(case_source(topic).db(b)), topic), topic))
                   for b in (False, True))
    out += [f"{s}: the row order changes it" for s in there if there[s] != back.get(s)]
    if [r[0] for r in got[0]] != ["DUPB", "DUPC", "DUPI", "DUPM", "DUPQ"]:
        out.append(f"duplicate rows give {len(got[0])} conv rows for 5 lines")
    return out


def fetch_failures(mod, topic):
    out, src = [], case_source(topic)
    for basis, what in (("cut", "a cut result"), ("empty", "an empty file"), ("bytes", "no file")):
        try:
            fetch(mod, Client(src.db(), basis), topic)
            out.append(f"{what} from the statement query passes")
        except RuntimeError:
            pass
    try:
        fetch(mod, Client(src.db(), "fail"), topic)
        out.append("a failed statement query passes")
    except ConnectionError:
        pass
    return out


def results_failures(mod, topic):
    """main()'s results block. One line of each kind on one rebalance, too few to invest, so a cash period counts;
    and a ruled-out line with a split on the last date, which is only an exit. BIG: over each topic's own size floor."""
    big = {"cap": 5e9, "shares": 1e9, "bound": 1e10}
    src = Source(topic)
    src.line("GOOD", big)
    src.line("BAD", {**big, "cap": 2e10}, isin="US00000TWIN1")
    src.line("BADTWIN", {**big, "cap": 2e10}, isin="US00000TWIN1")
    src.line("NOTEST", {**big, "no_balance": True})
    src.line("DEAR", {**big, "price": 20.0, "cap": 2e10})
    split = {"splits": [("fy", 9, 2, 1)], "later": [("fy", 92, 2e9)]}
    src.line(RECEIPT, {**big, "ccy": "TWD", "fig": 300.0, "cap": 2e10, **split}, adr=True)
    src.line("LATE", {**big, "fig": 40.0, **split}, fy=FINAL_FY, day=FINAL[topic])
    src.line("SPLIT1", {**big, "price": 4.0, **split})
    src.line("SPLIT2", {**big, **split})             # its price is the divided figure: out of the book, still counted
    src.line("SPLIT3", {**big, "price": 20.0, **split})
    grid = [date(y, DAY[topic].month, 1) for y in range(2000, 2026)]
    for k, d in enumerate(grid):
        src.fx(d + timedelta(days=1))
        for n in (0, 1, 2):
            src.bar("SPY", d + timedelta(days=n), 100.0 + k + (k % 3))
    con = src.db()
    argv, saved = sys.argv, (mod.CetaResearch, mod.LagRule)
    lag = PeriodEndLag(45)
    lag.block = lambda: {}
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "r.json")
        sys.argv = ["backtest.py", "--exchange", "NYSE", "--exit-method", "drop", "--output", path]
        mod.CetaResearch, mod.LagRule = (lambda *a, **k: Client(con)), (lambda *a, **k: lag)
        try:
            with contextlib.redirect_stdout(io.StringIO()):
                mod.main()
            with open(path) as fh:
                block = json.load(fh).get("figure_check")
        finally:
            sys.argv, (mod.CetaResearch, mod.LagRule) = argv, saved
    first = 2001 if topic == NET else 2000
    want = {k: {"total": n, "by_period": {d.isoformat(): n * (d == DAY[topic]) for d in grid
                                          if first <= d.year < 2025}} for k, n in (("ruled_out", 2), ("unchecked", 1), ("restated", 2))}
    want["max_multiple"] = 3.0
    return [] if block == want else [f"results block {block}"]


CHECKS = (screen_failures, order_failures, fetch_failures, results_failures)


def failures(topic, edits=(), wanted=None):
    """What the checks say; with `wanted`, only up to the first check that fails with it."""
    out = []
    mod = load(topic, edits)
    for check in CHECKS:
        try:
            out += check(mod, topic)
        except Exception as e:
            out.append(f"error: {check.__name__}: {type(e).__name__}: {str(e).splitlines()[0][:160]}")
        if wanted and caught(out, wanted):
            break
    return out


def caught(found, wanted):
    return any(wanted in x and not x.startswith("error:") for x in found)


# ---- every rule can fail: name -> (topics, [(anchor, its replacement)], what a failure must say)
FIG = {NET: "ncav", GN: "gn"}
BOTH = (NET, GN)
QUARTER = " AND s.period = 'FY'"
MUTANTS = {
    "no statement-share count": (BOTH, [("isfinite(b.shares) THEN b.shares END", "isfinite(b.shares) THEN NULL::DOUBLE END")], "SHSOUT: unchecked"),
    "no cap / close count": (BOTH, [("p.marketCap / b.year_close", "NULL::DOUBLE")], "SPLIT: in"),
    "bound from the parts": ((NET,), [('_fy_statement_sql("balance_sheet", [amount, *others])', '_fy_statement_sql("balance_sheet",'
                                       ' [amount, *others]).replace("s.totalCurrentAssets::DOUBLE", "(s.cashAndShortTermInvestments'
                                       ' + s.netReceivables + s.inventory)")')], "LOANLIKE: in"),
    "limit 2": (BOTH, [("FIGURE_MAX_MULTIPLE = 3.0", "FIGURE_MAX_MULTIPLE = 2.0")], "AT3S: out"),
    "limit 10": (BOTH, [("FIGURE_MAX_MULTIPLE = 3.0", "FIGURE_MAX_MULTIPLE = 10.0")], "OVERC: in"),
    "no room for rounding": ((NET,), [(" * bound * (1 + 1e-9)", " * bound")], "DECI: out"),
    "nothing to test with means out": (BOTH, [("(1 + 1e-9), FALSE)", "(1 + 1e-9), TRUE)")], "NOBAL: out"),
    "either count over": (BOTH, [("COALESCE(by_cap, by_statement)", "GREATEST(by_cap, by_statement)")], "SHARES: out"),
    "the statement's count first": (BOTH, [("COALESCE(by_cap, by_statement)", "COALESCE(by_statement, by_cap)")],
                                    "SPLIT: in"),
    "both counts needed": (BOTH, [("COALESCE(by_cap, by_statement)", "by_cap + 0 * by_statement")], "CAPOUT: unchecked"),
    "no split": (BOTH, [("[2] AS split_ratio,", "[2] * 0 + 1 AS split_ratio,")], "SPLITON: divided by 1.0"),
    "the cap / close count alone after a split": (BOTH, [("split.count, GREATEST(by_statement, by_cap *", "split.count, GREATEST(NULL, by_cap *")],
                                                  "CLOSESST: divided by 1.0"),
    "no fall read": (BOTH, [('"COALESCE(fell, 1)"', '"1"')], "SPLITON: divided by 1.0"),
    "a past split without a fall": (BOTH, [('"COALESCE(fell, 1)"', '"COALESCE(0 * fell + 1e9, 1)"')], "CLOSESNO: divided by 4.0"),
    "an unknown fall": (BOTH, [('"COALESCE(fell, 1)"', '"fell"')], "SPLITNAN: divided by 4.0"),
    "the whole fall or none": (BOTH, [("FOR r IN factors])[3]", "FOR r IN [1::DOUBLE, split.ratio]])[3]")], "FELLPART: divided by 6.0"),
    "a fall over the root only": (BOTH, [("-r, r) FOR r IN factors])[3]", "r, r) FOR r IN factors])[3]")], "SPLITROOT: divided by 1.0"),
    "a fall just under the root": (BOTH, [('"COALESCE(fell, 1)"', '"COALESCE(1.002 * fell, 1)"')], "SPLITLESS: divided by 4.0"),
    "the close's fall": (BOTH, [("'adj': e.adjClose", "'adj': e.close")], "SPLITDIV: divided by 4.0"),
    "an infinite adjClose": (BOTH, [("c.year_adj > 0 AND isfinite(c.year_adj)", "c.year_adj > 0 AND NOT isnan(c.year_adj)"),
                                    ("CASE WHEN {a} > 0 AND isfinite({a}) AND", "CASE WHEN {a} > 0 AND")], "SPLITINF: divided by 4.0"),
    "no later statement read": (BOTH, [("COALESCE(split.count, GREATEST(", "COALESCE(NULL, GREATEST(")], "LATER1: divided by 4.0"),
    "a later statement needed": (BOTH, [("COALESCE(split.count, GREATEST(by_statement,", "COALESCE(split.count, 0 * GREATEST(by_statement,")],
                                 "SPLITON: divided by 1.0"),
    "a year's statement only": (BOTH, [("AND weightedAverageShsOut > 0", "AND period = 'FY' AND weightedAverageShsOut > 0")], "LATER1: divided by 4.0"),
    "a quarter's statement only": (BOTH, [("AND weightedAverageShsOut > 0", "AND period <> 'FY' AND weightedAverageShsOut > 0")], "LATERFY: divided by 4.0"),
    "the smaller count of a day": (BOTH, [("MAX(weightedAverageShsOut)", "MIN(weightedAverageShsOut)")], "LATERTWO: divided by 1.0"),
    "a zero or negative later count": (BOTH, [("AND weightedAverageShsOut > 0 AND isfinite", "AND isfinite")], "LATERZERO: divided by"),
    "an infinite later count": (BOTH, [("AND weightedAverageShsOut > 0 AND isfinite(weightedAverageShsOut)", "AND weightedAverageShsOut > 0")],
                                "LATERINF: divided by"),
    "no statement on the split's day": (BOTH, [("AND p.day <= n.day", "AND p.day < n.day")], "LATERDAY: divided by 4.0"),
    "the last statement before the split": (BOTH, [("AND p.day <= n.day", "AND p.day >= n.day"), ("WHEN n.day <= p.day +", "WHEN n.day > p.day -")],
                                           "LATEREARLY: divided by 1.0"),
    "a statement 399 days on": (BOTH, [("FIGURE_LATER_DAYS = 400", "FIGURE_LATER_DAYS = 399")], "LATER400: divided by 4.0"),
    "a statement 401 days on": (BOTH, [("FIGURE_LATER_DAYS = 400", "FIGURE_LATER_DAYS = 401")], "LATER401: divided by 1.0"),
    "a statement past the next split": (BOTH, [("AND (p.next_day IS NULL OR n.day < p.next_day)", "")], "LATERPAST: divided by 2.0"),
    "a statement on the next split's day": (BOTH, [("n.day < p.next_day", "n.day <= p.next_day")], "LATERPAST: divided by 2.0"),
    "no statement in the day before the next split": (BOTH, [("n.day < p.next_day", "n.day < p.next_day - 86400")], "LATERPASTBEFORE: divided by 1.0"),
    "the split lost without a statement": (BOTH, [("FROM products p ASOF LEFT JOIN", "FROM products p ASOF JOIN")], "SPLITON: divided by 1.0"),
    "a coming split behind one that hasn't shown": (BOTH, [("waiting IS NULL OR s.day < waiting", "waiting IS NULL OR s.day <> waiting")],
                                                    "STEPSKIPUP: divided by 6.0"),
    "a shown split lost to one that hasn't": (BOTH, [("waiting IS NULL OR s.day < waiting", "waiting IS NULL OR s.day <= p.trade_epoch")], "STEPFIRST: divided by 1.0"),
    "a coming split behind a consolidation": (BOTH, [("waiting IS NULL OR s.day < waiting", "waiting IS NULL OR s.day <> waiting")],
                                              "STEPSKIPDOWN: divided by 1.5"),
    "a coming split without a step": (BOTH, [("waiting IS NULL OR s.day < waiting", "TRUE")], "SPLITSTILL: divided by 4.0"),
    "a step after the entry": (BOTH, [("FOR m IN s.moves IF m.bar <= p.trade_epoch]", "FOR m IN s.moves]")], "STEPLATE: divided by 2.0"),
    "a step back unread": (BOTH, [("f.fall > 1 AS down", "TRUE AS down")], "STEPBACK: divided by 2.0"),
    "a rise read as closely as a fall": (BOTH, [("ELSE sqrt(s.ratio) END", "ELSE {FIGURE_STEP_ROOM} END")], "STEPSTRAY: divided by 2.0"),
    "a smaller rise": (BOTH, [("ELSE sqrt(s.ratio) END", "ELSE 1.45 END")], "STEPRISE14: divided by 1.0"),
    "any larger rise": (BOTH, [("ELSE sqrt(s.ratio) END", "ELSE CASE WHEN f.fall < 0.7 THEN 1e9 ELSE 1 END END")], "STEPRISE80: divided by 1.0"),
    "a return from a stray bar unread": (BOTH, [("* (1 - 1e-9)\n        ), stepped", "* (1 - 1e-9)\n                AND NOT COALESCE(fall > 1 AND LAG(adj, 2) OVER history BETWEEN 0.9 * adj AND 1.1 * adj, FALSE)\n        ), stepped")],
                                         "STEPHIGH: divided by 1.0"),
    "the first step decides": (BOTH, [("list_max([m FOR m", "list_min([m FOR m")], "STEPAGAIN: divided by 1.0"),
    "a step given to every split": (BOTH, [("ORDER BY abs(s.day - f.bar), s.day) = 1", "ORDER BY abs(s.day - f.bar), s.day) > 0")], "STEPSHARED: divided by 4.2"),
    "a step given to the later split": (BOTH, [("abs(s.day - f.bar), s.day)", "s.day DESC)")], "STEPSHARED: divided by 4.2"),
    "a step given to the earlier split": (BOTH, [("abs(s.day - f.bar), s.day)", "s.day)")], "STEPLATER: divided by 2.0"),
    "a tied step to the later split": (BOTH, [("abs(s.day - f.bar), s.day)", "abs(s.day - f.bar), s.day DESC)")], "STEPTIE: divided by 4.2"),
    "a step by the running ratio": (BOTH, [("FROM fy k JOIN changes s ON", "FROM fy k JOIN running s ON"), ('1 / f.fall)", "s.ratio")', '1 / f.fall)", "s.reached")')],
                                    "STEPOWN: divided by 2.0"),
    "a step within 1.09": (BOTH, [("FIGURE_STEP_ROOM = 1.1", "FIGURE_STEP_ROOM = 1.09")], "STEP110: divided by 1.0"),
    "a step within 1.12": (BOTH, [("FIGURE_STEP_ROOM = 1.1", "FIGURE_STEP_ROOM = 1.12")], "STEP111: divided by 2.0"),
    "a step before the year end": (BOTH, [("AND f.bar > k.filing_epoch\n", "\n")], "STEPOLD: divided by 2.0"),
    "a short history": (BOTH, [("FOR m IN s.moves IF m.bar <= p.trade_epoch]", "FOR m IN s.moves IF m.bar > p.trade_epoch - 12 * 86400 AND m.bar <= p.trade_epoch]")],
                        "STEPFAR: divided by 1.0"),
    "a stale price before the fall": (BOTH, [("f.before >= k.filing_epoch - {FIGURE_CLOSE_DAYS * 86400}", "TRUE")], "STEPSTALE: divided by 4.0"),
    "a price from the year end on only": (BOTH, [("f.before >= k.filing_epoch - {FIGURE_CLOSE_DAYS * 86400}", "f.before >= k.filing_epoch")],
                                          "STEPDAY12: divided by 1.0"),
    "a price a day older": (BOTH, [("f.before >= k.filing_epoch - {FIGURE_CLOSE_DAYS * 86400}", "f.before >= k.filing_epoch - {(FIGURE_CLOSE_DAYS + 1) * 86400}")],
                            "STEPDAY13: divided by 2.0"),
    "a split before the year end takes the fall": (BOTH, [("AND s.day > k.filing_epoch AND s.ratio > 1\n", "AND s.ratio > 1\n")], "STEPBEFORE: divided by 1.0"),
    "a fall given to one fiscal year": (BOTH, [("PARTITION BY k.symbol, k.filing_epoch, k.reported_ccy, f.bar", "PARTITION BY k.symbol, k.reported_ccy, f.bar")],
                                        "STEPBEFORE: divided by 1.0"),
    "moves of another fiscal year": (BOTH, [("m.filing_epoch = k.filing_epoch\n", "TRUE\n")], "STEPOLD: divided by 2.0"),
    "moves of another currency's row": (BOTH, [("m.reported_ccy IS NOT DISTINCT FROM k.reported_ccy AND m.day", "TRUE AND m.day")], "STEPTWIN: divided by 1.0"),
    "a rise given to one split": (BOTH, [("QUALIFY f.fall < 1 OR ROW_NUMBER()", "QUALIFY ROW_NUMBER()")], "STEPTRIP: divided by 5.0"),
    "rises under 1.5 unread": (BOTH, [(">= sqrt({FIGURE_SPLIT_RATIO}) * (1 - 1e-9)", ">= {FIGURE_SPLIT_RATIO}")], "STEPRISE15: divided by 1.5"),
    "a step from the lower adjClose": (BOTH, [("MAX(adjClose) AS adj", "MIN(adjClose) AS adj")], "STEPBARLOW: divided by 1.0"),
    "a step from an infinite adjClose": (BOTH, [(" AND adjClose > 0 AND isfinite(adjClose)", " AND adjClose > 0")], "STEPBARINF: divided by 1.0"),
    "a step from a zero adjClose": (BOTH, [(" AND adjClose > 0 AND isfinite(adjClose)", " AND isfinite(adjClose)")], "STEPZERO: divided by 1.0"),
    "no coming split": (BOTH, [("waiting IS NULL OR s.day < waiting", "s.day <= p.trade_epoch")], "SPLITYEAR: divided by 1.0"),
    "the first split passed": (BOTH, [("list_max([s FOR s", "list_min([s FOR s")], "SPLITTWO: divided by 1.0"),
    "a split on the entry day to come": (BOTH, [("s.day > p.trade_epoch AND NOT", "s.day >= p.trade_epoch AND NOT")], "CLOSESDAY: divided by 1.0"),
    "a split the day after passed": (BOTH, [("s.day > p.trade_epoch AND NOT", "s.day > p.trade_epoch + 86400 AND NOT")], "SPLITSTILL: divided by 4.0"),
    "the figure's count from the cap": (BOTH, [("THEN inferred ELSE base_count END AS own_count", "THEN base_count ELSE base_count END AS own_count")],
                                        "CAPOFF: divided by 4.0"),
    "the figure's count at any distance": (BOTH, [("THEN inferred ELSE base_count END AS own_count", "THEN inferred ELSE inferred END AS own_count")],
                                           "OWN126: divided by 1.0"),
    "the figure's count beside one of the counts": (BOTH, [("FOR q IN shifts])", "FOR q IN [1::DOUBLE]])")], "FIGONLY: divided by 1.0"),
    "the figure's count beside the cap's only": (BOTH, [('{_figure_distance_sql("(inferred * q)", "by_statement")}', "NULL")], "CAPOFF: divided by 4.0"),
    "the figure's count beside the statement's only": (BOTH, [('LEAST({_figure_distance_sql("(inferred * q)", "by_cap")},', "LEAST(NULL,")],
                                                       "CAPOWN: divided by 1.0"),
    "room of 1.24": (BOTH, [("FIGURE_COUNT_ROOM = 1.25", "FIGURE_COUNT_ROOM = 1.24")], "OWN125: divided by 2.0"),
    "room of 1.27": (BOTH, [("FIGURE_COUNT_ROOM = 1.25", "FIGURE_COUNT_ROOM = 1.27")], "OWN126: divided by 1.0"),
    "receivables in full": ((NET,), [("0.75 * COALESCE(b.netReceivables", "1.0 * COALESCE(b.netReceivables")], "AMTSUM: divided by 1.0"),
    "inventory in full": ((NET,), [("0.5 * COALESCE(b.inventory", "1.0 * COALESCE(b.inventory")], "AMTSUM: divided by 1.0"),
    "debts left in": ((NET,), [(" - b.totalLiabilities END", " - 0 * b.totalLiabilities END")], "AMTSUM: divided by 1.0"),
    "every split applied": (BOTH, [("[split.ratio / s.ratio FOR s IN steps IF s.day <= split.day AND s.ratio <= split.ratio]", "[split.ratio]")],
                            "LATER1: divided by 4.0"),
    "products instead of the splits left": (BOTH, [("[split.ratio / s.ratio FOR s IN steps IF s.day <= split.day AND s.ratio <= split.ratio]", "[s.ratio FOR s IN steps IF s.day <= split.day AND s.ratio <= split.ratio]")],
                                            "SPLITLEFT: divided by 2.0"),
    "a tie to the larger ratio": ((NET,), [('"r")}, r, 1::DOUBLE)', '"r")}, -r, 1::DOUBLE)'), ("chosen[2] AS split_ratio", "abs(chosen[2]) AS split_ratio")],
                                  "LATER2: divided by 4.0"),
    "a tie with later changes to the larger ratio": (BOTH, [('"(r * a)")}, r, a)', '"(r * a)")}, -r, a)'), ("chosen[2] AS split_ratio", "abs(chosen[2]) AS split_ratio")],
                                                     "LATERTIE: divided by 2.0"),
    "later changes unread": (BOTH, [("FOR a IN split.after]", "FOR a IN [1::DOUBLE]]")], "LATERUP: divided by 3.0"),
    "later changes that don't fit": (BOTH, [(" AND further[1] <= {FIGURE_COUNT_ROOM} * (1 + 1e-9)", "")], "LATERSAME: divided by 1.0"),
    "a change after the split in use": (BOTH, [("IF s.day <= split.day AND s.ratio", "IF s.ratio")], "CONSOLAHEAD: in"),
    "later changes counted from the start": (BOTH, [("[r / s.reached FOR r IN s.later]", "s.later")], "LATERUP: divided by 3.0"),
    "later changes in a count that fits": (BOTH, [("WHEN nearest[1] > {FIGURE_COUNT_ROOM} * (1 + 1e-9)", "WHEN nearest[1] > 1")], "LATERFITS: divided by 2.0"),
    "the limit on the count with later changes": (BOTH, [("THEN today / chosen[3] ELSE", "THEN today ELSE")], "LATERTEN: out"),
    "the limit before the division": (BOTH, [("restated * CASE WHEN split_ratio > 1", "line.{figure} * CASE WHEN split_ratio > 1")], "SPLITON: out"),
    "the old count after the division": (BOTH, [("THEN today / chosen[3] ELSE base_count END AS implied", "THEN base_count ELSE base_count END AS implied")],
                                         "BADSPLIT: in"),
    "the price-unit figure undivided": (BOTH, [("line.{px} / split_ratio AS {px}", "line.{px} AS {px}")], "SPLITON: price over figure"),
    "the divided price test after the dedup": (BOTH, [("AS price_to_{f}\n        FROM conv", "AS price_to_{f}\n        FROM conv -- "),
                                                     ("WHERE adjClose < {f}_px AND", "\n        WHERE adjClose < {f}_px * split_ratio AND"),
                                                     ("ORDER BY price_to_{f} ASC", "WHERE price_to_{f} < 1 ORDER BY price_to_{f} ASC")], "book differs by ['TWD']"),
    "restated lines counted at the new figure": (BOTH, [("split_ratio > 1 AND was_cheap", "split_ratio > 1 AND adjClose < {figure_px}")], "counts ("),
    "restated lines counted at the figure multiplied back": (BOTH, [("split_ratio > 1 AND was_cheap", "split_ratio > 1 AND adjClose < {figure_px} * split_ratio")],
                                                            "counts ("),
    "undivided lines counted": (BOTH, [("WHERE split_ratio > 1 AND was_cheap", "WHERE was_cheap")], "counts ("),
    "a zero denominator": (BOTH, [("AND denominator > 0 AND", "AND")], "SPLITBAD0: divided by"),
    "an infinite numerator": (BOTH, [(" AND isfinite(numerator)", "")], "SPLITBADINF: divided by"),
    "each split alone": (BOTH, [("product(s.ratio) OVER (PARTITION BY k.symbol, k.filing_epoch, k.reported_ccy ORDER BY s.day)", "s.ratio")], "SPLITTWO: divided by 2.0"),
    "a split passed at the entry only": (BOTH, [("FIGURE_SPLIT_AHEAD_DAYS = 365", "FIGURE_SPLIT_AHEAD_DAYS = 364")], "SPLITYEAR: divided by 1.0"),
    "a split over a year ahead": (BOTH, [("FIGURE_SPLIT_AHEAD_DAYS = 365", "FIGURE_SPLIT_AHEAD_DAYS = 366")], "SPLITOVER: divided by 4.0"),
    "a split on the year end": (BOTH, [("JOIN dated s ON s.symbol = k.symbol AND s.day > k.filing_epoch", "JOIN dated s ON s.symbol = k.symbol AND s.day >= k.filing_epoch")], "SPLITFY: divided by 4.0"),
    "splits over 1.5 only": (BOTH, [("numerator >= {FIGURE_SPLIT_RATIO}", "numerator > {FIGURE_SPLIT_RATIO}")], "SPLITHALF: divided by 1.0"),
    "splits from 1.49": (BOTH, [("FIGURE_SPLIT_RATIO = 1.5", "FIGURE_SPLIT_RATIO = 1.49")], "SPLITUNDER: divided by"),
    "no consolidation in the running ratio": (BOTH, [(" AND s.day > k.filing_epoch\n", " AND s.day > k.filing_epoch AND s.ratio > 1\n")],
                                              "UNDONE: divided by 4.0"),
    "a statement past a consolidation": (BOTH, [(" OR denominator >= {FIGURE_SPLIT_RATIO} * numerator", "")], "THENBACK: divided by 1.0"),
    "a statement past one of 1.5": (BOTH, [("OR denominator >= {", "OR denominator > {")], "BACKHALF: divided by 1.0"),
    "a zero numerator": (BOTH, [("AND numerator > 0 AND isfinite(numerator)", "AND isfinite(numerator)")], "JUNKZERO: divided by 4.0"),
    "a denominator that is no number": (BOTH, [(" AND isfinite(denominator)", "")], "JUNKNAN: divided by 4.0"),
    "restated counts one way only": (BOTH, [("flatten([[a / b FOR b IN ratios] FOR a IN ratios]) AS shifts", "ratios AS shifts")], "FIGDONE: divided by 4.0"),
    "restated counts from the year end only": (BOTH, [("flatten([[a / b FOR b IN ratios] FOR a IN ratios]) AS shifts",
                                                       "flatten([ratios, [1 / r FOR r IN ratios]]) AS shifts")], "FIGPART: divided by 3.0"),
    "every later split": (BOTH, [(" IF s.day <= p.trade_epoch + {FIGURE_SPLIT_AHEAD_DAYS * 86400}]", "]")], "FIGFAR: in"),
    "the lower adjClose of the day": (BOTH, [("THEN e.adjClose ELSE 0 END)) AS bar", "THEN -e.adjClose ELSE 0 END)) AS bar")], "SPLITBARS: divided by 1.0"),
    "an infinite adjClose first": (BOTH, [("CASE WHEN isfinite(e.adjClose) THEN e.adjClose ELSE 0 END", "e.adjClose")], "SPLITBARINF: divided by 1.0"),
    "an older adjClose": (BOTH, [("WHERE e.close > 0 AND isfinite(e.close)", "WHERE e.close > 0 AND isfinite(e.close)"
                                  " AND e.adjClose IS NOT NULL")], "SPLITNULL: divided by 4.0"),
    "a bar between the two days": (BOTH, [("CASE WHEN c.year_adj > 0 AND isfinite(c.year_adj) THEN c.year_adj END AS year_adj",
                                           "(SELECT MAX(e.adjClose) FROM stock_eod e WHERE e.symbol = k.symbol"
                                           " AND e.dateEpoch >= k.filing_epoch) AS year_adj")], "SPLITSTRAY: divided by 4.0"),
    "every listing of a split": (BOTH, [("FIGURE_SPLIT_REPEAT_DAYS = 30", "FIGURE_SPLIT_REPEAT_DAYS = 0")], "REPEAT30: divided by 4.0"),
    "a repeat 29 days on": (BOTH, [("FIGURE_SPLIT_REPEAT_DAYS = 30", "FIGURE_SPLIT_REPEAT_DAYS = 29")], "REPEAT30: divided by 4.0"),
    "a repeat 31 days on": (BOTH, [("FIGURE_SPLIT_REPEAT_DAYS = 30", "FIGURE_SPLIT_REPEAT_DAYS = 31")], "REPEAT31: divided by 2.0"),
    "a repeat of any ratio": (BOTH, [("PARTITION BY symbol, ratio ORDER BY day", "PARTITION BY symbol ORDER BY day")], "MIXED: divided by 2.0"),
    "a zero bound is out without a count": ((GN,), [("COALESCE(implied >", "COALESCE(bound = 0 OR implied >")],
                                            "LOSSNA: out"),
    "receipts counted": (BOTH, [("FROM conv WHERE adjClose < {figure_px}", "FROM conv WHERE adjClose < {figure_px} OR dr")],
                         "counts ("),
    "a loss read as income": ((GN,), [("GREATEST(i.netIncome, 0)", "abs(i.netIncome)")], "LOSS: in"),
    "negative equity read as equity": ((GN,), [("GREATEST(b.amount, 0)", "abs(b.amount)")], "NEGEQ: in"),
    "a NaN income as a bound": ((GN,), [(" AND isfinite(i.netIncome)", "")], "NANNI: in"),
    "an infinite equity as a bound": ((GN,), [("AND isfinite(b.amount)", "")], "INFEQ: in"),
    "a NaN bound": ((NET,), [("AND isfinite(b.amount)", "")], "CANAN: in"),
    "negative assets as a bound": ((NET,), [("CASE WHEN b.amount > 0 THEN", "CASE WHEN b.amount <> 0 THEN")], "CANEG: out"),
    "zero assets as a bound": ((NET,), [("CASE WHEN b.amount > 0 THEN", "CASE WHEN b.amount >= 0 THEN")], "ZEROCA: out"),
    "zero total assets as a bound": ((NET,), [(" AND b.totalAssets > 0", "")], "ZEROTA: out"),
    "infinite total assets as a bound": ((NET,), [(" AND isfinite(b.totalAssets)", "")], "INFTA: in"),
    "zero income as a bound": ((GN,), [(" AND i.netIncome <> 0", "")], "ZERONI: out"),
    "zero equity as a bound": ((GN,), [(" AND b.amount <> 0", "")], "ZEROEQ: out"),
    "pence read as pounds": (BOTH, [("THEN 100\" for c in", "THEN 1\" for c in")], "PENCEX: in"),
    "no exchange rate": (BOTH, [("CASE WHEN c.quote = c.reported_ccy THEN 1", "CASE WHEN TRUE THEN 1")], "RUPEE: out"),
    "a rate of any age for the reporting currency": (BOTH, [(
        "WHEN c.filing_epoch - f.fx_epoch <= {FIGURE_FX_DAYS * 86400} THEN f.per_usd END AS r_usd",
        "WHEN TRUE THEN f.per_usd END AS r_usd")], "RATE8: out"),
    "a rate of any age for the quote": (BOTH, [(
        "WHEN c.filing_epoch - f.fx_epoch <= {FIGURE_FX_DAYS * 86400} THEN f.per_usd END\n",
        "WHEN TRUE THEN f.per_usd END\n")], "QUOTE8: out"),
    "a rate 6 days old at most": (BOTH, [("FIGURE_FX_DAYS = 7", "FIGURE_FX_DAYS = 6")], "RATE7: in"),
    "a NaN or infinite cap": (BOTH, [("CASE WHEN isfinite(p.marketCap) THEN", "CASE WHEN p.marketCap IS NOT NULL THEN")], "CAPNAN: out"),
    "any currency's statement first": (BOTH, [("same_ccy DESC NULLS LAST, ", "")], "TWOBAL: unchecked"),
    "adjClose at the year end": (BOTH, [("{'close': e.close,", "{'close': e.adjClose,")], "ADJ: out"),
    "an 11-day window": (BOTH, [("FIGURE_CLOSE_DAYS = 12", "FIGURE_CLOSE_DAYS = 11")], "DAY12: in"),
    "a 13-day window": (BOTH, [("FIGURE_CLOSE_DAYS = 12", "FIGURE_CLOSE_DAYS = 13")], "DAY13: out"),
    "a close after the year end": (BOTH, [("AND k.filing_epoch\n            WHERE", "AND k.filing_epoch + 86400\n"
                                          "            WHERE")], "AFTER: out"),
    "the oldest close": (BOTH, [("arg_max({{'close'", "arg_min({{'close'")], "NEWEST: out"),
    "a zero close": (BOTH, [("WHERE e.close > 0 AND isfinite(e.close)\n            GROUP BY k", "WHERE e.close >= 0 AND"
                             " isfinite(e.close)\n            GROUP BY k")], "ZEROCL"),
    "a NaN close": (BOTH, [("WHERE e.close > 0 AND isfinite(e.close)\n            GROUP BY k", "WHERE e.close > 0\n"
                            "            GROUP BY k")], "CLNAN: out"),
    "the check after the dedup": (BOTH, [("AS price_to_{f}\n        FROM conv", "AS price_to_{f}, ruled_out\n        FROM conv"),
                                         ("< {f}_px AND NOT ruled_out", "< {f}_px"),
                                         ("ORDER BY price_to_{f} ASC", "WHERE NOT ruled_out ORDER BY price_to_{f} ASC")],
                                  "book differs by ['TWB']"),
    "no check in the screen": (BOTH, [(" AND NOT ruled_out", "")], "book differs"),
    "any year's statement": (BOTH, [(" AND b.filing_epoch = p.filing_epoch", "")], "conv holds"),
    "any currency's basis row": (BOTH, [("AND b.reported_ccy IS NOT DISTINCT FROM p.rccy", "")], "conv rows"),
    **{f"no last tie-break on the currency, {topic}": (
        (topic,), [(f"{last} DESC NULLS LAST,\n                    reportedCurrency DESC NULLS LAST) AS rn",
                    f"{last} DESC NULLS LAST) AS rn")], "follows the row order")
       for topic, last in ((NET, "marketCap"), (GN, "grahamNumber"))},
    "a quarter's balance sheet": (BOTH, [(QUARTER, "")], "QUARTERX: in"),
    "a quarter's income": (BOTH, [(QUARTER, "")], "QUARTER: out"),
    "every statement row": (BOTH, [("for c in figures])}) = 1", "for c in figures])}) >= 1")], "conv rows"),
    "a cut result passes": (BOTH, [('if getattr(client, "last_query_cut", None):', "if False:")], "a cut result"),
    "an empty result passes": (BOTH, [('    if not n:\n        raise RuntimeError("The figure', '    if False:\n        raise'
                                       ' RuntimeError("The figure')], "an empty file"),
    "a balance sheet in another currency": (BOTH, [("b.same_ccy AND", "")], "CCYBAL: out"),
    "income in another currency": ((GN,), [("i.same_ccy AND", "")], "INCCCY: out"),
    "a negative share count": (BOTH, [("b.shares > 0 AND isfinite(b.shares)", "isfinite(b.shares)")], "SHNEG: in"),
    "an infinite share count": (BOTH, [("b.shares > 0 AND isfinite(b.shares)", "b.shares > 0")], "SHINF: out"),
    "lines above their figure counted": (BOTH, [("FROM conv WHERE adjClose < {figure_px}", "FROM conv")], "counts ("),
    "the last date counted": (BOTH, [("figure_counts(con, d, mktcap_min) for d in rebalance_dates[:-1]",
                                      "figure_counts(con, d, mktcap_min) for d in rebalance_dates")], "results block"),
    "no results block": (BOTH, [('            "figure_check": figure_check,\n', "")], "results block None"),
}


def mutant_failures():
    """What is wrong with each mutant: it survived, or no failure of its own check named it."""
    out = []
    for name, (topics, edits, expect) in MUTANTS.items():
        for topic in topics:
            here = [tuple(x.replace("{f}", FIG[topic]) for x in e) for e in edits]
            got = failures(topic, here, expect)
            if not caught(got, expect):
                out.append(f"mutant '{name}' on {topic}: want '{expect}', got {got[:3]}")
    return out


def main():
    bad = [f"{t}: {x}" for t in BOTH for x in failures(t)] or mutant_failures()
    if bad:
        print("test_figure_check: FAIL\n  " + "\n  ".join(bad))
        sys.exit(1)
    print(f"test_figure_check: PASS ({sum(len(cases(t)) for t in BOTH)} lines on 2 topics,"
          f" {sum(len(m[0]) for m in MUTANTS.values())} mutants caught)")


if __name__ == "__main__":
    main()
