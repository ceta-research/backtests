"""Screen the pairs formed by a backtest for a single trading year, in formation order."""

import contextlib
import math
import sys
from datetime import date, timedelta

import screens
from data_utils import RunWindow, SCREEN_TRADED_DAYS
from pairs_universe import PairLtp, last_common_bar, load_delist_bounds

BASE_COLUMNS = ("rank", "symbol_a", "symbol_b", "sector", "correlation", "beta", "z", "z_date", "side", "last_bar")


def side(z, entry):
    if z is None:
        return None
    if z >= entry:
        return "short A, long B"
    if z <= -entry:
        return "long A, short B"
    return ""


def last_bar(con, a, b, day, bounds):
    """Last recent common bar, with delistings judged from the start of the trading year."""
    start = date(day.year, 1, 1)
    hi = PairLtp(con, bounds).bound(a, b, start, day)
    after = max(start - timedelta(days=1), day - timedelta(days=SCREEN_TRADED_DAYS))
    row = last_common_bar(con, a, b, after, hi, {})
    return row[0] if row else None


def rolling_z(mod, con, pair, bar):
    """Return a full-window z only for the requested bar."""
    if bar is None:
        return None
    rows = mod.daily_z(con, pair[0], pair[1], pair[4], date(bar.year, 1, 1), bar)
    if not rows or rows[-1][0] != bar:
        return None
    z = rows[-1][3]
    return float(z) if z is not None and math.isfinite(z) else None


def rolling_figures(mod, con, pair, bar):
    return {"beta": pair[4], "z": rolling_z(mod, con, pair, bar), "z_date": bar, "half_life": pair[7]}


def run_day(mod, figures, client, exchanges, day, verbose=False, offset_days=1, today=None):
    """Return all formed pairs and the candidate count after twins for this leg and year."""
    end = screens.price_end(day, today or screens.utc_today())
    fetched = mod.fetch_data_via_api(client, exchanges, verbose=verbose, offset_days=offset_days,
                                     years=[day.year], win=RunWindow(end_date=end))
    if fetched is None:
        return [], 0
    con, per_year = fetched
    with contextlib.closing(con):
        selected, _, _ = mod.form_pairs(con, day.year)
        bounds = load_delist_bounds(client) if selected else {}
        rows = []
        for pair in selected:
            a, b, sector, correlation = pair[:4]
            bar = last_bar(con, a, b, day, bounds)
            values = figures(con, pair, day, bar)
            z, z_date = values.pop("z"), values.pop("z_date")
            rows.append({
                "symbol_a": a, "symbol_b": b, "sector": sector, "correlation": correlation,
                "beta": values.pop("beta"), "z": z,
                "z_date": z_date.isoformat() if z is not None and z_date is not None else None,
                "side": side(z, mod.Z_ENTRY), "last_bar": bar.isoformat() if bar else None,
                **values,
            })
        return rows, per_year[day.year]["candidates"]


def formation_rule(mod, limit):
    return (f"Up to {limit} same-sector pairs by return correlation in the previous calendar year, "
            f"at least {mod.MIN_CORR} over at least {mod.MIN_CORR_DAYS} common days.")


def rolling_rules(mod, limit):
    return [
        formation_rule(mod, limit),
        f"Spread half-life must be between {mod.HALF_LIFE_MIN} and {mod.HALF_LIFE_MAX} days inclusive.",
        f"z uses {mod.Z_LOOKBACK} common bars ending on last_bar.",
    ]


def _print_table(doc, title, columns, rules_text, minimum):
    print(f"{title} Screen: {doc['leg']} on {doc['day']}")
    if doc["provisional"]:
        print("The pairs are provisional: later prints and filings can still change them.")
    count = doc["candidates"]
    line = f"Candidates: {count}"
    if 0 < count < minimum:
        line += f", under {minimum}: the backtest skips a leg that never reaches it in any year."
    print(line)
    for line in rules_text:
        print(line)
    if doc["pairs"]:
        table = [columns] + [[screens._figure(pair[key]) for key in columns] for pair in doc["pairs"]]
        widths = [max(map(len, cells)) for cells in zip(*table)]
        for row in table:
            print("  ".join(cell.ljust(width) for cell, width in zip(row, widths)).rstrip())
    else:
        print("No pairs formed." if count else "No line qualifies as a candidate.")
    print(screens.DATA_LINE)


def main(mod, title, figures, columns, rules_text):
    """Finish every leg before writing a table, CSV or JSON."""
    args, client, legs, day, offset_days, today = screens.setup(
        title, mod.GLOBAL_LEGS, first_day=date(mod.START_YEAR, 1, 1))
    late = args.date is None or screens.provisional(date(day.year, 1, 1), today, offset_days)
    documents = []
    with contextlib.redirect_stdout(sys.stderr):
        for name, exchanges in legs:
            rows, count = run_day(mod, figures, client, exchanges, day, args.verbose, offset_days, today)
            documents.append({
                "leg": name, "day": day.isoformat(), "provisional": late, "candidates": count,
                "pairs": [{"rank": rank, **row} for rank, row in enumerate(rows, 1)],
            })
    screens.emit_json(documents, args)
    if args.json:
        return
    fields = (*BASE_COLUMNS, *columns)
    rules = [
        "These are the pairs the backtest forms for the screen day's year, before its entry test and cash rule.",
        *rules_text,
        f"last_bar is the last common bar this year within the {SCREEN_TRADED_DAYS} days ending on the screen day.",
        f"side shows the direction given by the entry threshold |z| >= {mod.Z_ENTRY} on z_date.",
        "It does not show an open position. The January entry test may have excluded the pair, "
        "and an earlier trade may still be open, have stopped out or have closed.",
    ]
    if args.csv:
        print(f"{title} screen on {day}{', provisional' if late else ''}.", *rules, sep="\n", file=sys.stderr)
        screens.print_csv(documents, fields, args.global_bt, "pairs")
    else:
        for index, doc in enumerate(documents):
            if index:
                print()
            _print_table(doc, title, fields, rules, mod.MIN_CANDIDATES)
