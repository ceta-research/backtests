"""Index events whose prices are wrong, so the study leaves them out: a list checked by hand, and a rule."""

from bisect import bisect_left
from datetime import date
from itertools import pairwise
from math import log

MAX_ADJUSTMENT_STEP = 0.10

BOUGHT = "bought out, and the bars after repeat the last price with no volume"

# (symbol, first event day, last event day, what is wrong). A ticker whose history is another company's starts at
# 2000, the study's first year.
KNOWN_FAULTS = (
    ("BBBY", "2000-01-01", "2017-07-25", "prices are Overstock's, which took the ticker years later"),
    ("CPWR", "2000-01-01", "2011-12-30", "prices are Ocean Thermal Energy's, not Compuware's"),
    ("CSR", "2000-01-01", "2000-06-15", "prices are Centerspace's, not Central & South West's"),
    ("CVG", "2000-01-01", "2009-12-18", "prices are those of Clairvest (Toronto), not Convergys"),
    ("DD", "2000-01-01", "2017-08-31", "prices are Dow Chemical's, which merged with the old DuPont that day"),
    ("GAP", "2000-01-01", "2000-08-29", "prices are Gap Inc.'s, not Great Atlantic & Pacific Tea's"),
    ("GEN", "2000-01-01", "2001-04-02", "prices are Symantec's (now Gen Digital), not GenOn's"),
    ("GOLD", "2000-01-01", "2013-11-18", "prices are Barrick's, not Randgold's"),
    ("KMG", "2000-01-01", "2006-08-10", "prices are KMG Chemicals', not Kerr-McGee's"),
    ("LSI", "2000-01-01", "2014-05-07", "prices are Life Storage's, not LSI Corp's"),
    ("PAR", "2000-01-01", "2006-12-29", "prices are PAR Technology's, at $128 million too small to be the member"),
    ("PLD", "2000-01-01", "2003-07-07", "prices are AMB Property's, which merged with the old ProLogis in 2011"),
    ("SII", "2000-01-01", "2010-08-26", "prices are Sprott's, not Smith International's"),
    ("SUN", "2000-01-01", "2012-10-04", "prices are Sunoco LP's, not Sunoco Inc's"),
    ("T", "2000-01-01", "2005-11-18", "prices are SBC's, which bought the old AT&T that day"),
    ("TT", "2000-01-01", "2008-06-06", "prices are Ingersoll-Rand's, not the old Trane's (American Standard)"),
    ("TWX", "2000-01-01", "2001-01-12", "prices are AOL's, which bought Time Warner the day before"),
    ("WEN", "2000-01-01", "2008-09-29", "prices are Triarc's, which bought Wendy's that day"),
    ("XOXO", "2000-01-01", "2001-12-17", "prices are XO Group's (The Knot), not XO Communications'"),
    ("SOV", "2009-01-29", "2009-01-29", "bought by Santander the next day, when the bars become another security's"),
    ("TMUS", "2013-04-30", "2013-04-30",
     "MetroPCS's cash payout, set per share before a 1-for-2 reverse split, is adjusted at half its size"),
    ("AZN", "2026-01-20", "2026-01-20",
     "bars go from half a share to a whole one on 22 January, not on the split date"),
    ("LILAK", "2015-07-01", "2015-07-01", "T+0 is 65.81 on 212 shares, the day before regular trading opened near 48"),
    ("HOT", "2016-09-22", "2016-09-22", BOUGHT),
    ("ATVI", "2023-10-17", "2023-10-17", BOUGHT),
    ("SGEN", "2023-12-14", "2023-12-18", BOUGHT),
)


def known_fault(symbol, event_date):
    """What is wrong with this event's prices, or None."""
    for ticker, first, last, why in KNOWN_FAULTS:
        if ticker == symbol and first <= event_date <= last:
            return why
    return None


def adjustment_jumps(prices, closes, calendar):
    """Trading days adjClose jumps without close: {symbol: {day: both moves}}.

    A split or a dividend moves close and leaves adjClose alone, so an adjustment that moves adjClose further than
    close is a fault. A large payout on a day the stock rose can look the same: read each one the run names.
    """
    jumps, trading = {}, set(calendar)
    for symbol, adjusted in prices.items():
        raw = closes.get(symbol, {})
        for previous, day in pairwise(sorted(adjusted.keys() & trading)):
            if min(raw.get(previous) or 0, raw.get(day) or 0) <= 0:
                continue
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
    """(rows kept, events left out with the fault): known ones, and those a jump follows by T+last_window."""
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
