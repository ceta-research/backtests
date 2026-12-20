#!/usr/bin/env python3
"""Offline check that each topic on the lag rule reads no fiscal-year row before its availability day (no network).

For each topic in gate 16's LAG_TOPICS (or those named with --topic), the topic's own fetch and selection
(`select` where it has one, else `screen_stocks`) run on lag_fixture's made-up warehouse, a leg of eight lines with
four years of FY rows each and daily bars, on rebalance day D, plus the rows (EXTRA) and FY columns (SHAPE) a
topic's book needs that lag_fixture's seeded numbers can't give it. One line's latest FY rows are the probe. Each
scenario builds the probe twice, once readable on D and once a day later, and compares the book with the book
without the probe's rows: the late probe must leave every row of the book as it was, and the readable probe must
change the book on at least one of the seeds and probe lines tried (else the scenario can't see the rows and
fails). The scenarios:
  US: on NYSE the probe's income_statement filing date is D (readable) or D + 1 (late).
  NSE: the probe's filing date equals its period end, as the vendor's Indian rows do, and its period end is
       D - 60 days (readable, SEBI's 60 days) or D - 59 (late).
A pending topic (gate 16's LAG_PENDING) can be named with --topic to see it fail. Each of MUTANTS (a topic's read
moved off its availability day) must fail its scenario; --no-mutants skips them. --verbose prints each book.

Usage:
    python scripts/test_lag_topics.py [--topic a,b] [--no-mutants] [--verbose]
"""
import argparse
import contextlib
import io
import os
import sys
import tempfile
from datetime import date, timedelta

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import data_utils as du   # noqa: E402
import screens   # noqa: E402
from cli_utils import get_mktcap_threshold   # noqa: E402
from lag_fixture import FY_TABLES, Warehouse, fy_rows, universe   # noqa: E402
from test_data_checks import FakeClient, check, load_topic, topic_from_text   # noqa: E402
from verify_floor_guard import LAG_TOPICS   # noqa: E402

D = date(2020, 4, 15)
LINES = [f"L{i}" for i in range(8)]
SEEDS = range(4)
MIN_TRIES = 4
# Mutants of a topic on the rule, each of which must fail a scenario: (topic, scenario, label, anchor, replacement).
MUTANTS = [
    ("52-week-high", "us", "the cap read cut on the period end", "WHERE m.avail_epoch <= ?", "WHERE m.filing_epoch <= ?"),
    ("52-week-high", "nse", "the cap read a day late", "WHERE m.avail_epoch <= ?", "WHERE m.avail_epoch <= ? + 86400"),
    ("dividend-growth", "us", "the cap read cut on the period end", "            WHERE m.avail_epoch <= ?\n",
     "            WHERE m.filing_epoch <= ?\n"),
    ("dividend-growth", "us", "the cash-flow read cut on the period end", "FROM cashflow_cache WHERE avail_epoch <= ?",
     "FROM cashflow_cache WHERE filing_epoch <= ?"),
    ("rising-yield", "nse", "the current yield row read a day late", "WHERE avail_epoch <= ? AND filing_epoch >= ?",
     "WHERE avail_epoch <= ? + 86400 AND filing_epoch >= ?"),
    ("rising-yield", "us", "the cap read cut on the period end", "WHERE m.avail_epoch <= ? AND m.filing_epoch >= ?",
     "WHERE m.filing_epoch <= ? AND m.filing_epoch >= ?"),
]


def book(mod, rows, exchanges, seed, verbose=False):
    """The topic's selection on D from a warehouse of rows: its rows as tuples, figures rounded to 9 places."""
    rules = {"mktcap_min": get_mktcap_threshold(exchanges)}
    if hasattr(mod, "leg_rules"):
        rules.update(mod.leg_rules(exchanges, **screens._accepted_kwargs(mod.leg_rules,{"data_checks": "uncapped"})))
    selector = getattr(mod, "select", None) or mod.screen_stocks
    try:
        dates = screens.window_dates(mod, D, D + timedelta(days=60))
    except AttributeError:
        dates = [D]
    out = io.StringIO()
    with contextlib.redirect_stdout(out):
        con = mod.fetch_data_via_api(FakeClient(Warehouse(rows, seed)), exchanges, dates,
                                     **screens._accepted_kwargs(mod.fetch_data_via_api, rules))
        if con is None:
            return []
        result = selector(con, D, **screens._accepted_kwargs(selector, {**rules, "offset_days": 1}))
    if hasattr(mod, "select"):
        result = result[1]
    got = sorted(tuple(round(v, 9) if isinstance(v, float) else v for v in r) for r in result)
    if verbose:
        print(f"      seed {seed}: {got}")
    return got


def rising_dividends(lines):
    """A quarterly dividend per line from ten years before D's year, each year's 8% above the year before's."""
    return {"dividend_calendar": [
        {"symbol": s, "date": date(y, m, 15).isoformat(), "adjDividend": round(0.05 * 1.08 ** (y - D.year), 6),
         "dividend": round(0.05 * 1.08 ** (y - D.year), 6)}
        for s in lines for y in range(D.year - 10, D.year + 1) for m in (2, 5, 8, 11) if date(y, m, 15) < D]}


def rising_yield(table, symbol, period_end):
    """FY columns whose vendor yield agrees with dividends paid over the cap and rises each year, faster each year, from
    a cap of the line's own, as does the dividend per share, with a payout and ROE that pass rising-yield's
    screen."""
    k, i = period_end.year - D.year + 5, int(symbol[1:])
    cap, y = 1e10 * (1 + i) * (1 + 0.1 * k), 0.02 + (0.003 + 0.001 * i) * k * k
    return {"key_metrics": {"marketCap": cap, "returnOnEquity": 0.15},
            "financial_ratios": {"dividendYield": y, "dividendPerShare": 0.2 * 1.1 ** k, "dividendPayoutRatio": 0.4},
            "cash_flow_statement": {"commonDividendsPaid": -y * cap}}.get(table, {})


def cash_turning(table, symbol, period_end):
    """Free cash flow that is negative in the year before D's alone: the US leg's book is then the probe line on its
    year before (the others fail the FCF screen), which a read of the probe's latest year before it is readable
    changes, by its cap or its FCF."""
    return {"freeCashFlow": -1e9 if period_end.year == D.year - 1 else 1e9} if table == "cash_flow_statement" else {}


# The rows a topic's book needs beyond the leg's profile, FY rows and bars, and the columns its FY rows need.
EXTRA = {"dividend-growth": rising_dividends}
SHAPE = {"rising-yield": rising_yield, "dividend-growth": cash_turning}


def leg(topic, exchange, currency, period_ends, filed):
    """The leg's rows: LINES on exchange with FY rows at period_ends, bars from four years before D to 60 days on,
    and the topic's EXTRA rows."""
    rows = universe(LINES, exchange, period_ends, filed, date(D.year - 4, 1, 1), D + timedelta(days=60), currency,
                    SHAPE.get(topic))
    if topic in EXTRA:
        rows.update(EXTRA[topic](LINES))
    return rows


def with_probe(topic, rows, probe, period_end, filed, currency):
    """rows plus the probe line's FY rows at period_end."""
    out = {t: list(rs) for t, rs in rows.items()}
    for t, rs in fy_rows(probe, period_end, filed, currency, SHAPE.get(topic)).items():
        out[t] = out[t] + rs
    return out


def scenario(mod, topic, name, exchange, currency, ends, filed, probe_rows, verbose=False):
    """Check one scenario: ends are the leg's period ends, filed its filing dates, probe_rows(probe, readable) the
    probe's (period end, filing date). Tries (seed, probe line) pairs in order, a late probe on each, until a
    readable probe has changed the book and MIN_TRIES pairs are done. Returns that pair."""
    seen, tried, full = None, 0, leg(topic, exchange, currency, ends, filed)
    for seed, probe in ((s, p) for s in SEEDS for p in LINES):
        if seen is not None and tried >= MIN_TRIES:
            break
        tried += 1
        readable_rows = probe_rows(probe, True)
        end = readable_rows[0].isoformat()
        base = dict(full)
        for t in FY_TABLES:   # the probe's own rows at that period end come from probe_rows
            base[t] = [r for r in full[t] if (r["symbol"], r["date"]) != (probe, end)]
        without = book(mod, base, [exchange], seed, verbose)
        late = book(mod, with_probe(topic, base, probe, *probe_rows(probe, False), currency), [exchange], seed, verbose)
        check(late == without, f"{name}: {probe}'s FY rows, readable only the day after D, change the book on D "
                               f"(seed {seed}):\n  without {without}\n  with    {late}")
        if seen is None:
            readable = book(mod, with_probe(topic, base, probe, *readable_rows, currency), [exchange], seed, verbose)
            if readable != without:
                seen = (seed, probe)
    check(seen is not None, f"{name}: no seed or probe line's readable FY rows changed the book, so the scenario "
                            "can't see a late read: give the topic rows it selects from")
    return seen


def us(mod, topic, verbose=False):
    """NYSE: the probe's year is filed on D (readable) or D + 1 (late); the others' 50 days after their year end."""
    ends = [date(y, 12, 31) for y in range(D.year - 4, D.year)]
    last = ends[-1]
    return scenario(mod, topic, "US", "NYSE", "USD", ends, lambda s, pe: pe + timedelta(days=50),
                    lambda s, ok: (last, D if ok else D + timedelta(days=1)), verbose)


def nse(mod, topic, verbose=False):
    """NSE: every filing date is its period end; the probe's year ends 60 days before D (readable) or 59 (late)."""
    ends = [date(y, 3, 31) for y in range(D.year - 4, D.year)]
    return scenario(mod, topic, "NSE", "NSE", "INR", ends, lambda s, pe: pe,
                    lambda s, ok: ((D - timedelta(days=60 if ok else 59)),) * 2, verbose)


def mutants():
    """Each mutant must fail its scenario."""
    runs = {"us": us, "nse": nse}
    with tempfile.TemporaryDirectory() as tmp:
        for i, (topic, run, label, anchor, new) in enumerate(MUTANTS):
            with open(os.path.join(ROOT, topic, "backtest.py")) as fh:
                src = fh.read()
            check(src.count(anchor) == 1, f"mutant anchor {anchor!r} is not once in {topic}/backtest.py")
            mod = topic_from_text(src.replace(anchor, new), tmp, f"lag_mutant_{i}")
            try:
                runs[run](mod, topic)
            except SystemExit:
                print(f"  mutant caught: {topic} {run}, {label}")
                continue
            check(False, f"mutant missed: {topic} {run}, {label}")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", help="comma-separated topics (default: gate 16's LAG_TOPICS)")
    ap.add_argument("--no-mutants", action="store_true")
    ap.add_argument("--verbose", action="store_true")
    args = ap.parse_args()
    topics = args.topic.split(",") if args.topic else sorted(LAG_TOPICS)
    for topic in topics:
        mod = load_topic(topic)
        for run in (us, nse):
            seen = run(mod, topic, args.verbose)
            print(f"  {topic} {run.__name__}: a late probe left the book alone; seed {seen[0]}, {seen[1]} saw a "
                  "readable one")
    if not args.no_mutants:
        mutants()
    print("PASS")


if __name__ == "__main__":
    main()
