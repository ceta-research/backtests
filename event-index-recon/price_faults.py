"""Identify index events whose prices would distort their returns."""

from bisect import bisect_left
from datetime import date
from itertools import pairwise
from math import log

MAX_ADJUSTMENT_STEP = 0.10

_STALE_PRICE = "bars after the takeover repeat the last price with no volume"

# Symbol, first and last event dates (inclusive), reason.
KNOWN_FAULTS = (
    ("BBBY", "2000-01-01", "2017-07-25", "prices belong to Overstock, which took the ticker years later"),
    ("CPWR", "2000-01-01", "2011-12-30", "Ocean Thermal Energy prices for a Compuware event"),
    ("CSR", "2000-01-01", "2000-06-15", "Centerspace prices for a Central & South West event"),
    ("CVG", "2000-01-01", "2009-12-18", "Clairvest prices from Toronto for a Convergys event"),
    ("DD", "2000-01-01", "2017-08-31", "Dow Chemical prices for the original DuPont"),
    ("GAP", "2000-01-01", "2000-08-29", "Gap Inc. prices for Great Atlantic & Pacific Tea"),
    ("GEN", "2000-01-01", "2001-04-02", "Symantec prices for the power company later called GenOn"),
    ("GOLD", "2000-01-01", "2013-11-18", "Barrick prices for a Randgold event"),
    ("KMG", "2000-01-01", "2006-08-10", "KMG Chemicals prices for a Kerr-McGee event"),
    ("LSI", "2000-01-01", "2014-05-07", "Life Storage prices for an LSI Corp. event"),
    ("PAR", "2000-01-01", "2006-12-29", "at $128 million, PAR Technology was too small to be the member"),
    ("PLD", "2000-01-01", "2003-07-07", "AMB Property took the ProLogis ticker in their 2011 merger"),
    ("SII", "2000-01-01", "2010-08-26", "Sprott prices for a Smith International event"),
    ("SUN", "2000-01-01", "2012-10-04", "Sunoco LP prices for a Sunoco Inc. event"),
    ("T", "2000-01-01", "2005-11-18", "prices belong to SBC, which bought AT&T Corp. that day"),
    ("TT", "2000-01-01", "2008-06-06", "Ingersoll-Rand prices for the original Trane (American Standard)"),
    ("TWX", "2000-01-01", "2001-01-12", "prices belong to AOL, which bought Time Warner the day before"),
    ("WEN", "2000-01-01", "2008-09-29", "prices belong to Triarc, which bought Wendy's that day"),
    ("XOXO", "2000-01-01", "2001-12-17", "XO Group (The Knot) prices for XO Communications"),
    ("SOV", "2009-01-29", "2009-01-29", "prices switch to another security the day after Santander's takeover"),
    ("TMUS", "2013-04-30", "2013-04-30",
     "MetroPCS's $4.05 payout per pre-split share is applied per share after the 1-for-2 reverse split"),
    ("AZN", "2026-01-20", "2026-01-20",
     "prices switch on 22 January from an ADS worth half a share to a full ordinary share"),
    ("LILAK", "2015-07-01", "2015-07-01",
     "65.81 on 212 shares on 1 July, then 48.10 on 2 July when regular trading began"),
    ("HOT", "2016-09-22", "2016-09-22", _STALE_PRICE),
    ("ATVI", "2023-10-17", "2023-10-17", _STALE_PRICE),
    ("SGEN", "2023-12-14", "2023-12-18", _STALE_PRICE),
)


def known_fault(symbol, event_date):
    for ticker, first, last, why in KNOWN_FAULTS:
        if ticker == symbol and first <= event_date <= last:
            return why
    return None


def adjustment_jumps(prices, closes):
    """Report large adjustment changes that amplify the absolute log move."""
    jumps = {}
    for symbol, adjusted in prices.items():
        raw = closes.get(symbol, {})
        days = (day for day in sorted(adjusted) if (raw.get(day) or 0) > 0)
        for previous, day in pairwise(days):
            adj_move = adjusted[day] / adjusted[previous]
            close_move = raw[day] / raw[previous]
            step = adj_move / close_move
            if 1 - MAX_ADJUSTMENT_STEP <= step <= 1 + MAX_ADJUSTMENT_STEP:
                continue
            if abs(log(adj_move)) > abs(log(close_move)):
                jumps.setdefault(symbol, {})[day] = f"adjClose x{adj_move:.2f}, close x{close_move:.2f}"
    return jumps


def _window_fault(t0, jumps, calendar, last_window):
    start = bisect_left(calendar, t0)
    end = calendar[min(start + last_window, len(calendar) - 1)]
    for day in sorted(jumps):
        if t0 < day <= end:
            return f"{day}: {jumps[day]}"
    return None


def split_faults(rows, jumps, calendar, last_window):
    """Keep original rows in order and record one reason per excluded event."""
    kept, excluded = [], []
    for row in rows:
        symbol = row["symbol"]
        fault = known_fault(symbol, row["event_date"])
        if fault is None and symbol in jumps:
            fault = _window_fault(date.fromisoformat(row["t0_date"]), jumps[symbol], calendar, last_window)
        if fault is None:
            kept.append(row)
        else:
            excluded.append({
                "symbol": symbol,
                "event_date": row["event_date"],
                "category": row["category"],
                "fault": fault,
            })
    return kept, excluded
