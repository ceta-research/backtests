#!/usr/bin/env python3
"""Offline check of costs.trade_costs, the walk of the "trades" cost convention (no network).

The convention charges only real trades, each sized to the trade. A series' position is its last invested
period's book at its end weights, (1 + r) over the book's sum of (1 + r), each name with the rate it carried
there. A rebalance into n names is charged to the period that starts at it: a name in the book trades the gap
between 1/n and its weight in the position (0 for an entry) at the new period's rate, and a name that leaves
sells its weight at the rate it last carried. A cash period (None, or an empty book) sells the position, and
that sale is charged to the last invested period. The run's last book is not sold.

RUN is one series over thirteen periods, each expected cost typed here with its sum beside it: a first period, a
carried book with drift where one tier falls and one rises, an exit at the rate the name last carried (a rate
no name of the new book has) beside an entry, an unchanged book with equal returns (nothing to pay), a book that
doubles in size, a cash sale at drifted weights, two cash periods in a row, re-entry, a name at -100% that leaves
at no weight beside a survivor that keeps the whole position, a period that books nothing, a book all at -100%,
which leaves no position, and a book that shrinks with a position held, its leaver on a higher rate than a name
that stays. SHORT holds a run that starts in cash, a one-period run, a run that ends in cash (its sale lands on
the last invested period though no book follows), a name booked again straight after it ended at -100% (it has
no weight in the position, so it trades its whole target), a name on a rate of 0.0 and an empty run. ORDER is one
book typed in two insertion orders, on values whose left-to-right sums differ: the costs must be bit-equal.
OFF_RANGE holds the values no book can hold (a return under -100% or not finite, a rate that is negative or not
finite): each must raise ValueError, as the book's first name and as its second. A return of -100% itself and a
rate of 0.0 are values a book can hold, so a ValueError on RUN or SHORT is a failure with its own message. The
run's books given as an iterator cost what the list costs.

costs.TradeWalk keeps each booked series' periods while a topic's loop makes its rows, and apply() takes each
series' trade_costs off its own rows after the loop. WALK_STEPS is two series over eight periods, each row typed:
a first book whose mean has a seventh decimal (a row is rounded once, from its mean before costs), a cash period
in both series (each sells its own book, charged to its last invested row, and the cash row gains no key), a
series that books no name (its book is sold, and its row is not rewritten), a row whose mean is 0.0 and whose only
cost is the drift back to equal weight (under 0.0001, still charged), a flat row less float noise stored 0.0, not
-0.0, and a last book that is not sold, whose 0.0 mean pays its drift, the last two in each series. TAIL_STEPS ends
in cash. WALK_REFUSED: a value the walk refuses raises ValueError naming its row's rebalance date and its series'
key. A walk with no series charges nothing, and a book noted for a series the walk doesn't keep is left alone.
TradeWalk.for_run walks the main series, and the LTP series too under exit method both; none with costs off.

Every mutant of costs.py must fail a check, and by a wrong answer, not an error.

Usage:
    python scripts/test_costs.py [repo root]
"""
import os
import sys
import types

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PATH = os.path.join(ROOT, "costs.py")
with open(PATH) as fh:
    SRC = fh.read()

HI, MID, LO = 0.005, 0.003, 0.001   # the three one-way tiers
TOL = 1e-12


def load(src):
    mod = types.ModuleType("costs_under_test")
    mod.__file__ = PATH
    exec(compile(src, PATH, "exec"), mod.__dict__)
    return mod


# (book or None, expected cost). A book is {symbol: (return before costs, one-way rate)}.
RUN = [
    # 0  the first period, every name an entry: 1/2 x 0.005 + 1/2 x 0.003 = 0.004.
    #    End weights: A 1.2/2.2 = 6/11, B 1.0/2.2 = 5/11.
    ({"A": (0.20, HI), "B": (0.00, MID)}, 0.004),
    # 1  both carried, each trading |1/2 - 6/11| = |1/2 - 5/11| = 1/22 at its new rate: A's tier fell to 0.1% and
    #    B's rose to 0.5%, (0.001 + 0.005)/22 = 3/11000. (Their old rates would give 4/11000, the lower of old
    #    and new 2/11000, the higher 5/11000.) End weights: A 1.5/2.5 = 0.6, B 1.0/2.5 = 0.4.
    ({"A": (0.50, LO), "B": (0.00, HI)}, 3 / 11000),
    # 2  A leaves beside C's entry, B carried: A sells 0.6 at the 0.1% it last carried, a rate no name of the new
    #    book has (0.0006, where its entry rate would give 0.003 and B's new one 0.0018), B trades |1/2 - 0.4| x
    #    0.003 = 0.0003, C enters at 1/2 x 0.005 = 0.0025: 0.0034. End weights: 1/2 each, on equal returns.
    ({"B": (0.10, MID), "C": (0.10, HI)}, 0.0034),
    # 3  the same book after equal returns: no gap, nothing to pay.
    #    End weights: B 1.25/1.75 = 5/7, C 0.5/1.75 = 2/7.
    ({"B": (0.25, MID), "C": (-0.50, HI)}, 0.0),
    # 4  the book grows to four: B trades 5/7 - 1/4 = 13/28 and C 2/7 - 1/4 = 1/28 at its new 0.1%, (13 x 0.003 +
    #    0.001)/28 = 1/700; D and E enter at 1/4 x 0.005 each, 0.0025. D doubles, so the end weights are B, C and
    #    E 1/5 and D 2/5. The next period is cash, so this row also takes the sale of its book at those weights:
    #    (0.003 + 0.001 + 2 x 0.005 + 0.005)/5 = 0.0038 (at 1/4 each it would read 0.0035). 1/700 + 0.0063.
    ({"B": (0.0, MID), "C": (0.0, LO), "D": (1.0, HI), "E": (0.0, HI)}, 1 / 700 + 0.0063),
    # 5, 6  cash twice: the sale is on period 4, and the second cash period has nothing to sell.
    (None, 0.0),
    (None, 0.0),
    # 7  re-entry from an empty position: 1/2 x 0.003 + 1/2 x 0.005 = 0.004. (Against period 4's book it would
    #    read 0.0026.) D ends at -100%: end weights B 1, D 0.
    ({"B": (0.0, MID), "D": (-1.0, HI)}, 0.004),
    # 8  D leaves at no weight and pays nothing; B, the survivor, holds the whole position and trades |1/3 - 1| x
    #    0.003 = 0.002 (an entry would pay 0.001); C enters at 1/3 x 0.001 and E at 1/3 x 0.005, 0.002: 0.004.
    #    End weights: B 1/3.5 = 2/7, C 1.5/3.5 = 3/7, E 2/7. The next period books nothing, so this row takes the
    #    sale too, (2 x 0.003 + 3 x 0.001 + 2 x 0.005)/7 = 0.019/7 (at 1/3 each it would read 0.003).
    ({"B": (0.0, MID), "C": (0.5, LO), "E": (0.0, HI)}, 0.004 + 0.019 / 7),
    # 9  a period that books no name: a cash period.
    ({}, 0.0),
    # 10 entries from an empty position, 1/2 x 0.003 + 1/2 x 0.001 = 0.002. Both names end at -100%, so the sum
    #    of (1 + r) is zero and no position is left.
    ({"B": (-1.0, MID), "C": (-1.0, LO)}, 0.002),
    # 11 entries from an empty position, (0.001 + 0.003 + 0.005)/3 = 0.003.
    #    End weights: A 1.5/3.5 = 3/7, B 2/7, C 2/7.
    ({"A": (0.5, LO), "B": (0.0, MID), "C": (0.0, HI)}, 0.003),
    # 12 the book shrinks to two with a position held: A trades |1/2 - 3/7| = 1/14 at 0.003 and B |1/2 - 2/7| =
    #    3/14 at 0.005, 0.018/14; C sells 2/7 at its 0.005, the highest rate in the position, 0.020/14: 0.038/14 =
    #    19/7000. (At a flat 0.1%, or at A's 0.1%, the lowest rate held, C's sale would read 0.004/14 and the row
    #    11/7000. A target of 1/3, one over the larger book, would give 0.041/21.) The run ends invested and pays
    #    no sale.
    ({"A": (0.0, MID), "B": (0.0, HI)}, 19 / 7000),
]
SHORT = {
    "a run that starts in cash": ([None, None, {"A": (0.10, HI)}], [0.0, 0.0, 0.005]),
    # entries only, 1/2 x 0.005 + 1/2 x 0.001, and no sale at the end
    "a one-period run": ([{"A": (0.10, HI), "B": (0.20, LO)}], [0.003]),
    # A enters whole at 0.005 and is sold whole at 0.005 when the cash period comes: 0.010 on the invested period.
    # No book follows the cash period, and the sale is still charged.
    "a run that ends in cash": ([{"A": (0.10, HI)}, None], [0.010, 0.0]),
    # A ends at -100%, so the position is B alone, and the next book holds both again. A has no weight in the
    # position: it trades its whole target, 1/2 x 0.005, as an entry does, and B trades |1/2 - 1| x 0.003: 0.004.
    # (With A charged nothing it would read 0.0015.) The first period is two entries, 0.0025 + 0.0015.
    "a name booked again straight after it ended at -100%": (
        [{"A": (-1.0, HI), "B": (0.0, MID)}, {"A": (0.0, HI), "B": (0.0, MID)}], [0.004, 0.004]),
    # a rate of 0.0 is a rate: A trades for nothing, and B enters at 1/2 x 0.001
    "a name on a rate of 0.0": ([{"A": (0.10, 0.0), "B": (0.20, LO)}], [0.0005]),
    "no period": ([], []),
}
# One book in two insertion orders, then the same names carried. 1.1 + 1.2 + 1.3 + 1.7 and the second period's
# four trades each add to a different value left to right from either end, so a walk that adds in book order
# gives two answers (the last two mutants).
ORDER_FIRST = [("A", (0.1, HI)), ("B", (0.2, MID)), ("C", (0.3, LO)), ("D", (0.7, HI))]
ORDER_SECOND = {"A": (0.0, HI), "B": (0.0, MID), "C": (0.0, LO), "D": (0.0, HI)}
# Values no book can hold, as A's (return, rate). Under -100% the name's end weight is negative and its sale a
# negative cost; the name beside each keeps the sum of (1 + r) positive, so nothing else stops the walk. A negative
# rate is a negative cost too.
OFF_RANGE = {"a return under -100%": (-1.5, HI), "a return that is not a number": (float("nan"), HI),
             "an infinite return": (float("inf"), HI), "a negative rate": (0.10, -HI),
             "a rate that is not a number": (0.10, float("nan")), "an infinite rate": (0.10, float("inf"))}


def in_order(items):
    return [dict(items), {s: ORDER_SECOND[s] for s, _ in items}]


def off_range(walk, bad):
    """'' when the walk raises ValueError on a book where A holds `bad`, as its first name and as its second;
    else what it did."""
    out = []
    for names in ("AB", "BA"):
        book = {s: (bad if s == "A" else (1.0, LO)) for s in names}
        try:
            out.append(f"no ValueError with it {'first' if names == 'AB' else 'second'}, "
                       f"costs {walk([book, {'B': (0.0, LO)}])}")
        except ValueError:
            pass
    return "; ".join(out)


MAIN, LTP = "portfolio_return", "portfolio_return_ltp"


def ten(ret):
    """Ten names on the lowest tier, name i returning ret(i)."""
    return {f"C{i:02d}": (ret(i), LO) for i in range(10)}


# (rebalance date, main book, LTP book): a book is {symbol: (return before costs, rate)}, None a cash period, and
# {} a period the series books no name in.
WALK_STEPS = [
    ("2020-01-01", {"A": (0.2000009, HI), "B": (0.0, MID)}, {"A": (0.2, HI), "B": (-0.5, MID)}),
    ("2020-04-01", None, None),
    ("2020-07-01", ten(lambda i: 0.2 if i < 5 else 0.0), {"C00": (0.1, LO)}),
    ("2020-10-01", ten(lambda i: 0.0), {}),
    ("2021-01-01", ten(lambda i: 0.2), ten(lambda i: 0.2)),
    ("2021-04-01", ten(lambda i: 0.0), ten(lambda i: 0.0)),
    ("2021-07-01", ten(lambda i: 0.2 if i < 5 else 0.0), ten(lambda i: 0.2 if i < 5 else 0.0)),
    ("2021-10-01", ten(lambda i: 0.0), ten(lambda i: 0.0)),
]
# Each row after apply(), typed: 0 pays its entries and its book's sale in the cash period after it (main
# 0.10000045 - 0.0080909095 = 0.09191; the rounded mean 0.1 would give 0.091909); 1 is cash; 2 the main series'
# entries, the LTP series' entry and its sale when it books no name in 3 (0.1 - 0.002); 3 the main series' drift
# only (1/11 at 0.1%), the LTP row not rewritten; 4 carried with no trade (main) and the LTP series' re-entry; 5 a
# flat row whose drift is float noise, 0.0, in each series; 6 carried; 7 each series' drift only, on a mean of 0.0.
WALK_ROWS = [{MAIN: 0.09191, LTP: -0.158412}, {MAIN: 0.0}, {MAIN: 0.099, LTP: 0.098}, {MAIN: -9.1e-05, LTP: 0.0},
             {MAIN: 0.2, LTP: 0.199}, {MAIN: 0.0, LTP: 0.0}, {MAIN: 0.1, LTP: 0.1}, {MAIN: -9.1e-05, LTP: -9.1e-05}]
# The rows as the loop makes them, before any cost: each series' mean rounded, a cash row 0.0 alone.
WALK_GROSS = [{MAIN: 0.1, LTP: -0.15}, {MAIN: 0.0}, {MAIN: 0.1, LTP: 0.1}, {MAIN: 0.0, LTP: 0.0}, {MAIN: 0.2, LTP: 0.2},
              {MAIN: 0.0, LTP: 0.0}, {MAIN: 0.1, LTP: 0.1}, {MAIN: 0.0, LTP: 0.0}]
TAIL_STEPS = [("2020-01-01", {"A": (0.2, HI), "B": (0.0, MID)}, None), ("2020-04-01", None, None)]
TAIL_ROWS = [{MAIN: 0.091909}, {MAIN: 0.0}]
# costs.TradeWalk.for_run's series: (exit method, costs on) -> the keys it walks
FOR_RUN = {("drop", True): (MAIN,), ("ltp", True): (MAIN,), ("both", True): (MAIN, LTP),
           ("drop", False): (), ("both", False): ()}
WALK_REFUSAL = "a booked return under -100% or not finite"
WALK_REFUSED = [
    ([("2020-01-01", {"A": (float("nan"), HI)}, {"A": (0.1, HI)})], f"2020-01-01, {MAIN}: {WALK_REFUSAL}"),
    # an invested period after the refused one: counted over the invested periods only, place 2 would read 2020-10-01
    (WALK_STEPS[:2] + [("2020-07-01", {"A": (0.1, HI)}, {"A": (float("nan"), HI)}),
                       ("2020-10-01", {"A": (0.1, HI)}, {"A": (0.1, HI)})],
     f"2020-07-01, {LTP}: {WALK_REFUSAL}"),
]


def walk_rows(mod, steps, keys=(MAIN, LTP)):
    """The rows a topic's loop would make over steps, each series noted on a TradeWalk of keys, after apply()."""
    walk, rows = mod.TradeWalk(keys), []
    for i, (day, main, ltp) in enumerate(steps):
        row = {"rebalance_date": day, "exit_date": steps[i + 1][0] if i + 1 < len(steps) else "end", MAIN: 0.0}
        rows.append(row)
        if main is None:
            walk.cash()
            continue
        for key, book in ((MAIN, main), (LTP, ltp)):
            if book is None:   # a series the run doesn't book (an LTP series outside exit method both)
                continue
            mean = sum(r for r, _ in book.values()) / len(book) if book else 0.0
            row[key] = round(mean, 6)
            walk.book(key, row, [(s, r, None) for s, (r, _) in book.items()], {s: x for s, (_, x) in book.items()},
                      mean)
    walk.apply()
    return [{k: v for k, v in r.items() if k not in ("rebalance_date", "exit_date")} for r in rows]


def typed(rows):
    """Rows by repr, so -0.0 isn't 0.0."""
    return [{k: repr(v) for k, v in r.items()} for r in rows]


def walk_failures(src):
    out = []
    try:
        mod = load(src)
        got = walk_rows(mod, WALK_STEPS)
        tail = walk_rows(mod, TAIL_STEPS)
        main_only = walk_rows(mod, WALK_STEPS, keys=(MAIN,))
        free = walk_rows(mod, WALK_STEPS, keys=())
        runs = {k: tuple(mod.TradeWalk.for_run(*k).series) for k in FOR_RUN}
        refused = []
        for steps, want in WALK_REFUSED:
            try:
                walk_rows(mod, steps)
                refused.append(("no raise", want))
            except ValueError as e:   # any other raise is an error, not a wrong answer
                refused.append((f"ValueError: {e}", f"ValueError: {want}"))
    except Exception as e:
        return [f"error: {type(e).__name__}: {e}"]
    if typed(got) != typed(WALK_ROWS):
        out.append(f"the walk's rows {typed(got)}, want {typed(WALK_ROWS)}")
    if typed(tail) != typed(TAIL_ROWS):
        out.append(f"the run that ends in cash: {typed(tail)}, want {typed(TAIL_ROWS)}")
    want_main = [{**r, **({LTP: g[LTP]} if LTP in g else {})} for r, g in zip(WALK_ROWS, WALK_GROSS)]
    if typed(main_only) != typed(want_main):
        out.append(f"a walk of the main series only: {typed(main_only)}, want {typed(want_main)}")
    if free != WALK_GROSS:
        out.append(f"a walk with no series: {free}, want the rows as the loop made them, {WALK_GROSS}")
    out += [f"for_run{k} walks {runs[k]}, want {want}" for k, want in FOR_RUN.items() if runs[k] != want]
    out += [f"a refused value: {g}, want {w}" for g, w in refused if g != w]
    return out


def failures(src):
    try:
        walk = load(src).trade_costs
        try:
            got = walk([b for b, _ in RUN])
            short = {name: walk(books) for name, (books, _) in SHORT.items()}
        except ValueError as e:   # RUN and SHORT type only values a book can hold: -100% itself, a rate of 0.0
            return [f"a book of RUN or SHORT was refused: {e}"]
        lazy = walk(iter([b for b, _ in RUN]))
        fwd, back = walk(in_order(ORDER_FIRST)), walk(in_order(ORDER_FIRST[::-1]))
        refused = {name: off_range(walk, bad) for name, bad in OFF_RANGE.items()}
    except Exception as e:
        return [f"error: {type(e).__name__}: {e}"]
    out = [f"period {i}: cost {g!r}, want {want!r}" for i, (g, (_, want)) in enumerate(zip(got, RUN))
           if abs(g - want) > TOL]
    out += [f"{name}: {why}" for name, why in refused.items() if why]
    if len(got) != len(RUN):
        out.append(f"{len(got)} costs for {len(RUN)} periods")
    if lazy != got:
        out.append(f"the run's books as an iterator: costs {lazy}, want the list's")
    for name, (_, want) in SHORT.items():
        if len(short[name]) != len(want) or any(abs(g - w) > TOL for g, w in zip(short[name], want)):
            out.append(f"{name}: costs {short[name]}, want {want}")
    if fwd != back:
        out.append(f"one book in two orders: {[x.hex() for x in fwd]} against {[x.hex() for x in back]}")
    return out


SALE ="[w * rate for w, rate in held.values()]"
EXIT = "terms[i] += [w * rate for s, (w, rate) in held.items() if s not in book]"
CARRIED = "* rate for s, (_, rate) in book.items()]"
TARGET = "target = 1.0 / len(book)"
RANGE = "math.isfinite(r) and r >= -1.0"
RATE = "math.isfinite(rate) and rate >= 0.0"
END ="    return [math.fsum(t) for t in terms]"
WALKED = "trade_costs([b for _, b, _ in periods])"
WALK_ROW = "row[key] = round(mean - cost, 6)"
COSTED = "                if b:\n"
FOR_RUN_SERIES = 'SERIES[:1 + (exit_method == "both")] if use_costs else ()'
REFUSAL_DAY = 'day = periods[int(place.split()[1])][0]["rebalance_date"]'
REFUSAL_SAYS = 'raise ValueError(f"{day}, {key}: {why}") from None'
MUTANTS = {
    "an entry charged nothing": ("held.get(s, (0.0, 0.0))[0]", "held.get(s, (target, 0.0))[0]"),
    "end weights not drifted": ("{s: ((1.0 + r) / total, rate) for", "{s: (target, rate) for"),
    "a carried name at its old rate": (CARRIED, "* held.get(s, (0.0, rate))[1] for s, (_, rate) in book.items()]"),
    "a carried name at the lower of its old and new rates": (
        CARRIED, "* min(rate, held.get(s, (0.0, rate))[1]) for s, (_, rate) in book.items()]"),
    "the target weight over the larger of the old and new books": (TARGET, "target = 1.0 / max(len(book), len(held))"),
    "an exit at the rate the name entered on": ("((1.0 + r) / total, rate)",
                                                "((1.0 + r) / total, held.get(s, (0.0, rate))[1])"),
    "an exit at the new book's first name's rate": (EXIT, EXIT.replace("w * rate", "w * next(iter(book.values()))[1]")),
    "an exit at a flat 0.1%": (EXIT, EXIT.replace("w * rate", "w * 0.001")),
    "an exit at the lowest rate in the position": (EXIT, EXIT.replace("w * rate", "w * min(x for _, x in held.values())")),
    "an exit charged nothing": (f"        {EXIT}\n", ""),
    "no sale in a cash period": (f"                terms[last] += {SALE}\n", "                pass\n"),
    "no sale when no book follows the cash period": ("            if held:\n",
                                                     "            if held and any(books[i + 1:]):\n"),
    "the cash sale on the cash period": (f"terms[last] += {SALE}", f"terms[i] += {SALE}"),
    "the cash sale at equal weights": (f"terms[last] += {SALE}",
                                       "terms[last] += [rate / len(held) for w, rate in held.values()]"),
    "no reset after cash": ("            held = {}\n            continue", "            continue"),
    # two edits: the empty book flows on as a rebalance into no name, without dividing by zero
    "an empty book read as a rebalance": [("if not book:", "if book is None:"),
                                          (TARGET, f"{TARGET} if book else 0.0")],
    "a name booked again after it ended at -100% charged nothing": (
        "abs(target - held.get(s, (0.0, 0.0))[0])",
        "(0.0 if s in held and held[s][0] == 0.0 else abs(target - held.get(s, (0.0, 0.0))[0]))"),
    "a return under -100% taken": (RANGE, "math.isfinite(r)"),
    "a return that is not finite taken": (RANGE, "r >= -1.0 or r != r"),
    "a return of -100% itself refused": (RANGE, "math.isfinite(r) and r > -1.0"),
    "the returns' guard on a book's first name only": (f"{RANGE} for r, _ in book.values()",
                                                       f"{RANGE} for r, _ in list(book.values())[:1]"),
    "a negative rate taken": (RATE, "math.isfinite(rate)"),
    "a rate that is not finite taken": (RATE, "rate >= 0.0 or rate != rate"),
    "a rate of 0.0 refused": (RATE, "math.isfinite(rate) and rate > 0.0"),
    "the rates' guard on a book's first name only": (f"{RATE} for _, rate in book.values()",
                                                     f"{RATE} for _, rate in list(book.values())[:1]"),
    "the books read without a list made of them": ("    books = list(books)", "    pass"),
    "a book all at -100% keeps a position": ("if total > 0 else {}",
                                             "if total > 0 else {s: (target, rate) for s, (_, rate) in book.items()}"),
    "a name at -100% empties the whole position": (
        "        last = i\n",
        "        if any(r <= -1.0 for r, _ in book.values()):\n            held = {}\n        last = i\n"),
    "a sale at the run's end": (END, f"    if held:\n        terms[last] += {SALE}\n{END}"),
    "the trades added in book order": (
        "[math.fsum(t) for t in terms]", "[__import__('functools').reduce(float.__add__, t, 0.0) for t in terms]"),
    "the end values added in book order": (
        "math.fsum(1.0 + r for r, _ in book.values())",
        "__import__('functools').reduce(float.__add__, [1.0 + r for r, _ in book.values()], 0.0)"),
    # TradeWalk
    "a cash period in the first series' walk only": (
        "        for periods in self.series.values():\n            periods.append(",
        "        for periods in list(self.series.values())[:1]:\n            periods.append("),
    "a period that books no name left out of its series' walk": (
        "        if key in self.series:\n", "        if key in self.series and clean:\n"),
    "a book noted for a series the walk doesn't keep": (
        "        if key in self.series:\n", "        if self.series.setdefault(key, []) is not None:\n"),
    "the costs taken off the rounded row": (WALK_ROW, "row[key] = round(row[key] - cost, 6)"),
    "a flat row less float noise stored -0.0": (f"{WALK_ROW} + 0.0", WALK_ROW),
    "a sale charged at the run's end": (WALKED, "trade_costs([b for _, b, _ in periods] + [None])"),
    "the cash periods that end a run left out of the walk": (
        WALKED, "trade_costs([b for j, (_, b, _) in enumerate(periods) if any(x for _, x, _ in periods[j:])])"),
    "the main series charged on the last series' books whenever its own holds a name": (
        WALKED, "trade_costs([(l if b else b) for (_, b, _), (_, l, _) in zip(periods, list(self.series.values())[-1])])"),
    "a row whose mean before costs is 0.0 pays nothing": (COSTED, "                if b and mean:\n"),
    "a row of the LTP series whose mean before costs is 0.0 pays nothing": (
        COSTED, "                if b and (mean or key == next(iter(self.series))):\n"),
    "a flat row of the LTP series less float noise stored -0.0": (
        f"{WALK_ROW} + 0.0", f"{WALK_ROW} + (0.0 if key == next(iter(self.series)) else -0.0)"),
    "for_run walks a series on a no-costs run": (FOR_RUN_SERIES, 'SERIES[:1 + (exit_method == "both")]'),
    "for_run leaves the LTP series out under both": (FOR_RUN_SERIES, "SERIES[:1] if use_costs else ()"),
    "for_run walks the LTP series under ltp": (FOR_RUN_SERIES, 'SERIES[:1 + (exit_method != "drop")] if use_costs else ()'),
    "a row whose cost is under 0.0001 pays nothing": (COSTED, "                if b and cost >= 1e-4:\n"),
    "a cost key added to each costed row": (COSTED, COSTED + '                    row["cost" + key[16:]] = cost\n'),
    "a refused value left named by its place in the series": (REFUSAL_SAYS, "raise"),
    "a refused value named for the first series, whichever series held it": (
        REFUSAL_SAYS, REFUSAL_SAYS.replace("{key}", "{next(iter(self.series))}")),
    "a refused value dated by its row's exit": (REFUSAL_DAY, REFUSAL_DAY.replace("rebalance_date", "exit_date")),
    "a refused value dated by its place among the invested periods": (
        REFUSAL_DAY, REFUSAL_DAY.replace("periods[", "[p for p in periods if p[1]][")),
}


def checks(src):
    return failures(src) + walk_failures(src)


def main():
    base = checks(SRC)
    if base:
        print("test_costs: FAIL", base)
        sys.exit(1)
    survived, errored = [], []
    for name, edits in MUTANTS.items():
        src = SRC
        for old, new in edits if isinstance(edits, list) else [edits]:
            if SRC.count(old) != 1:
                print(f"test_costs: FAIL (mutant anchor not unique: {name})")
                sys.exit(1)
            src = src.replace(old, new)
        got = checks(src)
        if not got:
            survived.append(name)
        elif all(f.startswith("error:") for f in got):
            errored.append(name)
    if survived or errored:
        print("test_costs: FAIL (mutants survived:", survived, "; caught only by an error:", errored, ")")
        sys.exit(1)
    print(f"test_costs: PASS ({len(RUN)} periods, {len(SHORT)} short runs, one book in two orders and "
          f"{len(OFF_RANGE)} values refused; the walk of two series over {len(WALK_STEPS)} periods, a run that "
          f"ends in cash and {len(WALK_REFUSED)} refused runs; {len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
