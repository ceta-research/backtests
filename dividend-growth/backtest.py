#!/usr/bin/env python3
"""
Dividend Growth (Aristocrats) Backtest

Annual rebalancing (July), equal weight, top 30 by longest run of yearly dividend rises, with quality filters.
Fetches data via API, caches in DuckDB, runs locally.

Signal: a run of MIN_STREAK or more calendar years whose dividends rose, ending the year before the rebalance,
        read from the vendor's adjDividend under the streak rules (STREAK_RULE; METHODOLOGY.md, "dividend-growth:
        the streak rules"). Payout 0 to 80%, FCF > 0, MCap > the exchange threshold, each from the line's latest FY
        row readable on the rebalance date (lag rule lr-1; the floor and the tie-break read check M's cap_used).
Universe: ordinary shares only (data_utils universe rules ur-5, METHODOLOGY.md, "Universe Rules").
Portfolio: Top 30 by streak, then cap_used, then symbol; equal weight. Cash if < 10 qualify.
Rebalancing: Annual (July), from 2000 to the latest close (METHODOLOGY.md, "Run Window").
Costs: costs.tiered_cost on each booked name's cap_used, its USD tiers converted at the leg's costs.get_fx_per_usd,
        charged on the trades each rebalance makes (costs.TradeWalk). cost_model in the results records it.

Academic reference: Lintner, J. (1956) "Distribution of Incomes of Corporations
Among Dividends, Retained Earnings, and Taxes", American Economic Review 46(2).

Usage:
    python3 dividend-growth/backtest.py                           # US default, to the latest close
    python3 dividend-growth/backtest.py --preset india --end-date YYYY-MM-DD --full-holdings --output dividend-growth/results/returns_NSE.json
    python3 dividend-growth/backtest.py --preset us --no-costs --verbose

    # --end-year YYYY ends the grid in that year with no partial period. A results file needs --full-holdings:
    # gate 15 of scripts/verify_floor_guard.py recomputes its rows from the lists.
    # Other flags: --data-checks on|uncapped (default on), --exit-method drop|ltp|both
"""

import argparse
import duckdb
import hashlib
import json
import math
import os
import statistics
import sys
import time
from collections import Counter, defaultdict
from bisect import bisect_left, bisect_right
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cr_client import CetaResearch
from data_utils import (query_parquet, get_prices, RunWindow, with_partial_year, filter_returns,
                        entry_buyable, entry_usable, LtpExits, add_exit_method_arg,
                        get_local_benchmark, get_benchmark_return, LOCAL_INDEX_BENCHMARKS,
                        remove_price_oscillations, utc_epoch, utc_date, load_line_ccy, SUBUNIT_CURRENCY,
                        campaign_listing_condition, campaign_listing_label, isin_dedup_sql, load_isin_map,
                        DATA_CHECKS_V3, DataChecks, clean_price_cache, mark_nvdr_twins, load_cap_check,
                        load_splits, empty_cap_check, cap_used_sql, CAP_FAIL_TEST,
                        UniverseRules, load_universe, LagRule, LAG_RULES_V1, UNIVERSE_RULES_V5, without_lines_sql)
from metrics import compute_metrics, format_metrics, period_accounting
from costs import tiered_cost, TradeWalk, get_fx_per_usd
from cli_utils import (add_common_args, add_end_date_arg, resolve_exchanges, print_header,
                       get_risk_free_rate, get_mktcap_threshold)

# --- Signal parameters ---
MIN_STREAK = 5             # Minimum consecutive years of dividend increases
PAYOUT_MAX = 0.80          # Payout ratio cap
PAYOUT_MIN = 0.0           # Exclude negative payout (negative earnings)
FCF_MIN = 0                # Free cash flow must be positive
MAX_STOCKS = 30
MIN_STOCKS = 10
DEFAULT_FREQUENCY = "annual"
DEFAULT_REBALANCE_MONTHS = [7]  # July (full prior year dividends + financials available)
MIN_ENTRY_PRICE = 1.0      # Skip penny stocks
# No return cap: data checks dc-3 (traded bars, NVDR twins, market-cap check at the floor, the reviewed hand list)
# clean the inputs, and every kept move over +100% or under -50% is listed in the results.
DATA_CHECKS = DATA_CHECKS_V3
UNIVERSE_RULES = UNIVERSE_RULES_V5
LAG_RULES = LAG_RULES_V1
FETCH_MEMORY_MB = 4096
FETCH_THREADS = 2
# --- The streak rules (streak_years) ---
RISE_TOLERANCE = 1e-4      # a yearly sum must beat the year before by this share to count as a rise
ONE_OFF_TOLERANCE = 0.005  # a listed payment matches its vendor row's raw amount within this share
DIV_FLAG_SHARE = 0.20      # an adjDividend row over this share of the close is flagged, never dropped
SPIKE_RATIO = 3.0          # a row this many times the line's largest other row within SPIKE_DAYS is flagged
SPIKE_DAYS = 730
REBASE_MIN_RATIO = 1.5     # a split record under this ratio either way is left alone
REBASE_WINDOW_DAYS = 400   # the rows each side of a split that tell whether the vendor applied it
SPLIT_DUP_DAYS = 120       # the same ratio again within this many days is the same split
SPLIT_RATIO_MAX = 1e4      # a record past this ratio either way is not a split (a cash-out or a bad row)
ODD_TERM = 20              # a ratio with a term over this is recorded as not a plain split or bonus
REPAIR_SHARE = 0.05        # a raw row this far off both neighbours' adj/raw ratio, which agree within it, is repaired
MINOR_UNITS = {**SUBUNIT_CURRENCY, "GBX": "GBP"}   # a minor-unit quote's currency; GBX is another vendor spelling
# Hand-listed dividend rows, each with a public source: (symbol, ex-date, the vendor row's raw dividend, the raw amount
# kept, kind, source). A spin-off or special is a one-off payment the vendor books as a dividend, kept to its ordinary
# part; a scale row is a paid dividend the vendor holds at a multiple of itself, kept to the amount paid. The tuple
# stays a pure literal (no names inside), so contentkit reads it from the code as a method constant.
ONE_OFF_PAYMENTS = (
    ("MMM", "1996-07-16", 2.0067, 0.0, "spin-off",
     "Imation shares, one for every ten (record 28 Jun 1996, distributed 1 Jul). 3M, Form 8-K, 24 Jul 1996, "
     "https://www.sec.gov/Archives/edgar/data/0000066740/000089710196000526/0000897101-96-000526.txt"),
    ("PEP", "1997-10-07", 3.2, 0.0, "spin-off",
     "TRICON Global Restaurants shares, one for every ten (held 19 Sep 1997, distributed 6 Oct). PepsiCo, Form 10-K "
     "for 1997, https://www.sec.gov/Archives/edgar/data/0000077476/000007747698000014/0000077476-98-000014.txt"),
    ("HPQ", "2000-06-05", 31.179, 0.0, "spin-off",
     "Agilent Technologies shares, 0.3814 a share. HP, 'HP sets final stock distribution ratio for Agilent "
     "Technologies', 10 May 2000, https://hp.com/hpinfo/investor/resources/faq/pr050900.htm"),
    ("PBI", "2001-12-03", 0.972, 0.0, "spin-off",
     "Imagistics International shares, 0.08 a share. Pitney Bowes, Form 8-K, 3 Dec 2001, "
     "https://www.sec.gov/Archives/edgar/data/0000078814/000007881401500021/ed120301.txt"),
    ("C", "2002-08-21", 2.415, 0.0, "spin-off",
     "Travelers Property Casualty shares, about 4.32 class A and 8.88 class B for each 100 Citigroup shares "
     "(distributed 20 Aug 2002). Travelers Property Casualty, Form 10-K for 2002, "
     "https://www.sec.gov/Archives/edgar/data/0000919482/000095012303002429/y82392e10vk.htm"),
    ("MRK", "2003-08-20", 2.876, 0.0, "spin-off",
     "Medco Health Solutions shares, 0.1206 a share. Merck, Form 8-K, 3 Sep 2003, "
     "https://www.sec.gov/Archives/edgar/data/0000064978/000095012303010057/y89660e8vk.txt"),
    ("MSFT", "2004-11-15", 3.08, 0.08, "special",
     "A one-time special dividend of $3.00 a share beside the quarterly $0.08, both of record 17 Nov 2004, booked on "
     "one row. Microsoft, Form 10-Q for the quarter to 30 Sep 2004, "
     "https://www.sec.gov/Archives/edgar/data/789019/000119312504189841/d10q.htm"),
    ("MO", "2007-04-02", 21.909, 0.0, "spin-off",
     "Kraft Foods shares, 0.692024 a share (record 16 Mar 2007, distributed 30 Mar). Altria, Form 8-K Ex. 99.1, "
     "20 Mar 2007, https://www.sec.gov/Archives/edgar/data/0000764180/000119312507058775/dex991.htm"),
    ("SCHW", "2007-07-20", 1.05, 0.05, "special",
     "A special cash dividend of $1.00 a share, of record 24 Jul 2007, beside the quarter's regular $0.05 (dividends "
     "declared of $1.050 a share that quarter), booked on one row. Schwab, Form 10-Q for the quarter to 30 Sep 2007, "
     "https://www.sec.gov/Archives/edgar/data/0000316709/000119312507238225/d10q.htm"),
    ("ABC", "2007-08-01", 1.397, 0.0, "spin-off",
     "PharMerica shares, 0.0833752 a share (record 20 Jul 2007, completed 31 Jul). AmerisourceBergen, Form 8-K "
     "Ex. 99.1, 30 Jul 2007, https://www.sec.gov/Archives/edgar/data/1140859/000119312507165252/dex991.htm"),
    ("COR", "2007-08-01", 1.397, 0.0, "spin-off",
     "The ABC entry's PharMerica distribution, on the same company's later ticker. AmerisourceBergen, Form 8-K "
     "Ex. 99.1, 30 Jul 2007, https://www.sec.gov/Archives/edgar/data/1140859/000119312507165252/dex991.htm"),
    ("SJM", "2008-09-26", 5.0, 0.0, "special",
     "A special dividend of $5 a share to holders before the Folgers merger, record 30 Sep 2008, paid 31 Oct. "
     "Smucker, Form 8-K Ex. 99.1, 15 Sep 2008, "
     "https://www.sec.gov/Archives/edgar/data/0000091419/000119312508196682/dex991.htm"),
    ("SCL.TO", "2009-05-19", 0.26, 0.07, "special",
     "A special dividend of C$0.26 a Class A share, beside regular dividends of C$0.275 for 2009; the row holds the "
     "special alone and that quarter's regular C$0.07 has no row, so the entry keeps 0.07. ShawCor, 2009 Annual "
     "Report, https://s205.q4cdn.com/856650248/files/doc_financials/2009/ar/Shawcor-Annual-Report-2009.pdf"),
    ("MATR.TO", "2009-05-19", 0.33, 0.07, "special",
     "ShawCor's C$0.26 special beside its C$0.07 quarterly dividend, booked on one row. ShawCor, 2009 Annual "
     "Report, https://s205.q4cdn.com/856650248/files/doc_financials/2009/ar/Shawcor-Annual-Report-2009.pdf"),
    ("CAH", "2009-09-01", 9.75, 0.0, "spin-off",
     "CareFusion shares, 0.5 a share. Cardinal Health, 'Cardinal Health completes spinoff of CareFusion Corp.', "
     "Form 8-K Ex. 99.1, 1 Sep 2009, "
     "https://www.sec.gov/Archives/edgar/data/0000721371/000119312509185512/dex991.htm"),
    ("OVV.TO", "2009-12-02", 27.5, 0.0, "spin-off",
     "Cenovus Energy shares, one a share. EnCana, 'EnCana closes transaction to split into two distinct and "
     "independent companies', Form 6-K Ex. 99.1, 30 Nov 2009, "
     "https://www.sec.gov/Archives/edgar/data/0001157806/000095012309066692/c93203exv99w1.htm"),
    ("OVV", "2009-12-09", 23.75, 0.0, "spin-off",
     "The OVV.TO entry's Cenovus distribution on the NYSE line, where Cenovus traded regular-way from 9 Dec 2009. "
     "EnCana, Form 6-K Ex. 99.1, 30 Nov 2009, "
     "https://www.sec.gov/Archives/edgar/data/0001157806/000095012309066692/c93203exv99w1.htm"),
    ("CCEP", "2010-10-04", 10.0, 0.0, "special",
     "A one-time $10 a share to Coca-Cola Enterprises' public holders, beside a share of the new CCE for each share, "
     "at its merger with The Coca-Cola Company. Coca-Cola Enterprises, Form 425, 1 Mar 2010, "
     "https://www.sec.gov/Archives/edgar/data/804055/000095016210000079/coca425_030110.htm"),
    ("TIH.TO", "2011-06-03", 12.0, 0.0, "spin-off",
     "Enerflex shares, one a share. Canadian Rental Service, 'Toromont completes spin-off of Enerflex', 3 Jun 2011, "
     "https://www.canadianrentalservice.com/toromont-completes-spin-off-of-enerflex-2169/"),
    ("DRREDDY.NS", "2011-06-30", 971.7976, 11.25, "scale",
     "86.38 times the Rs 11.25 a share paid in the year to March 2012 (cash dividend per equity share). Dr. "
     "Reddy's, Form 20-F for the year to 31 Mar 2014, "
     "https://www.sec.gov/Archives/edgar/data/1135951/000119312514251335/d748399d20f.htm"),
    ("DRREDDY.NS", "2012-06-28", 1187.7525, 13.75, "scale",
     "86.38 times the Rs 13.75 a share paid in the year to March 2013 (cash dividend per equity share). Dr. "
     "Reddy's, Form 20-F for the year to 31 Mar 2014, "
     "https://www.sec.gov/Archives/edgar/data/1135951/000119312514251335/d748399d20f.htm"),
    ("DRREDDY.NS", "2013-07-12", 1295.73, 15.0, "scale",
     "86.38 times the Rs 15 a share paid in the year to March 2014 (cash dividend per equity share). Dr. "
     "Reddy's, Form 20-F for the year to 31 Mar 2014, "
     "https://www.sec.gov/Archives/edgar/data/1135951/000119312514251335/d748399d20f.htm"),
    ("KDP", "2018-07-10", 103.75, 0.0, "special",
     "The special cash dividend of $103.75 a share at the Keurig merger, of record 6 Jul 2018, paid 10 Jul. Keurig "
     "Dr Pepper, Form 8-K, 9 Jul 2018, "
     "https://www.sec.gov/Archives/edgar/data/0001418135/000110465918044357/a18-16509_38k.htm"),
    ("DKS", "2021-09-09", 5.938, 0.4375, "special",
     "A special dividend of $5.50 a share beside the quarterly $0.4375, both of record 10 Sep 2021, booked on one "
     "row. Dick's Sporting Goods, Form 8-K, 19 Aug 2021, "
     "https://www.sec.gov/Archives/edgar/data/1089063/000108906321000099/dks-20210819.htm"),
)
STREAK_RULE = (
    f"a line's streak is its run of calendar years ending the year before the rebalance whose adjDividend sum (by "
    f"ex-date) beat the year before's by more than {RISE_TOLERANCE:g} of it. Before the sums: exact duplicate rows "
    f"count once; a row on the hand list keeps only its listed amount in both columns (a one-off payment its "
    f"ordinary part, a dividend the vendor holds at a multiple of itself the amount paid); a split record "
    f"of {REBASE_MIN_RATIO:g} or more either way that the vendor's adjDividend missed (its adj/raw ratio flat across "
    f"the date while the raw dividend steps by the split) divides the rows before it; a lookback_clip line (universe "
    f"rules) reads its rows from its first own day; a raw dividend whose adj/raw ratio differs by more than "
    f"{REPAIR_SHARE:g} from both its neighbours' (the rows before and after it with a raw dividend), which agree "
    f"within {REPAIR_SHARE:g}, takes adjDividend over their mean ratio (each repair listed). A year whose adjDividend "
    f"rose while its raw dividend did not counts only where a splits_calendar record that year or the year before "
    f"explains it (a year with no nonzero raw row lets adjDividend decide); a line whose FY figures report in another "
    f"currency than it lists is not re-based. Flags only, never applied: an adjDividend row over {DIV_FLAG_SHARE:g} of the close at the entry bar "
    f"of the first screen that reads its year, a row {SPIKE_RATIO:g} times the line's largest other row within "
    f"{SPIKE_DAYS} days, and a year whose raw dividend rose when adjDividend didn't"
)


def _day(s):
    return date.fromisoformat(str(s)[:10])


def _dedup_splits(splits):
    """[(date, ratio, numerator, denominator)] from splits_calendar's (epoch, numerator, denominator), in date
    order: the same ratio again within SPLIT_DUP_DAYS of the record before it counts once, on the later calendar
    date. A variant of check M's dedup (data_utils.cap_check_sql), not the same rule: M groups by ratio and keeps the
    first record, while this keeps the later date, the vendor's second copy of a split sitting on the UTC day its
    dividend rows use (1414.T's 4:1, 400 s apart), and drops a record past SPLIT_RATIO_MAX after the dedup."""
    out = []
    for day, n, d in sorted((utc_date(e), n, d) for e, n, d in splits
                            if n is not None and d):
        if out and abs(out[-1][1] - n / d) < 1e-9 and (day - out[-1][0]).days <= SPLIT_DUP_DAYS:
            out[-1] = (day, n / d, n, d)
        else:
            out.append((day, n / d, n, d))
    return out


def _is_split(r):
    return 1 / SPLIT_RATIO_MAX <= r <= SPLIT_RATIO_MAX and r != 1


def _nearest(x, lr):
    """'down' for x near -lr, 'up' near +lr, 'flat' near 0, or None when none is within half of |lr|."""
    dist, name = min((abs(x + lr), "down"), (abs(x - lr), "up"), (abs(x), "flat"))
    return name if dist <= abs(lr) / 2 else None


def _rebase_outcome(rows, day, r, lo, hi):
    """Whether the vendor applied a split of ratio r on day to a line's rows (date, adj, raw), read from the
    median adj/raw and raw over the rows within REBASE_WINDOW_DAYS each side, strictly between the neighbouring
    records lo and hi, the split-day row left out: (outcome, the divisor for the rows before day when missed)."""
    if not _is_split(r):
        return "skipped", None
    lr = math.log(r)
    if abs(lr) < math.log(REBASE_MIN_RATIO):
        return "small", None
    w = timedelta(days=REBASE_WINDOW_DAYS)
    lo, hi = max(day - w, lo or day - w), min(day + w, hi or day + w)
    before = [(a, x) for d, a, x in rows if lo < d < day and x > 0]
    after = [(a, x) for d, a, x in rows if day < d < hi and x > 0]
    if not before or not after:
        return "one_side", None
    step = _nearest(math.log(statistics.median(a / x for a, x in before)
                             / statistics.median(a / x for a, x in after)), lr)
    if step != "flat":
        return {"down": "applied", "up": "applied_inverted", None: "other"}[step], None
    raw = _nearest(math.log(statistics.median(x for _, x in after) / statistics.median(x for _, x in before)), lr)
    return {"down": ("missed", r), "up": ("missed_inverted", 1 / r)}.get(raw, ("flat", None))


def _day_basis(rows, day, f):
    """A split-day row's basis, its raw against the last raw before it: 'new' nearer the split f, else 'old'."""
    prev = [x for d, _, x in rows if d < day and x > 0]
    today = [x for d, _, x in rows if d == day and x > 0]
    if not prev or not today:
        return None
    m = math.log(today[0] / prev[-1])
    return "new" if abs(m + math.log(f)) < abs(m) else "old"


def _explaining(splits_by_year, y):
    """The splits (ratio, split or other) that explain a factor-only rise in year y: y's, else the year before's."""
    return splits_by_year.get(y) or splits_by_year.get(y - 1) or []


def _rises(rows, splits_by_year, tol, rule2):
    """({year: (rose, why)}, adj sums) for each paid year after the line's first. why: 'rise'; 'gap', the year
    before paid nothing (a break); 'adj', the adj sum didn't rise. Under rule2 the raw sums are read too where both
    years have a nonzero raw row (else adj decides): a rise of adj with no raw rise is 'explained' by a split
    (_explaining), else 'factor_only'; a year whose adj didn't rise while its raw did, with no split to explain it,
    is 'reverse'."""
    adj, raw, nraw = defaultdict(float), defaultdict(float), defaultdict(int)
    for d, a, x in sorted(rows):
        adj[d.year] += a
        if x > 0:
            raw[d.year] += x
            nraw[d.year] += 1
    out = {}
    for y in sorted(adj)[1:]:
        raw_read = rule2 and nraw[y] and nraw[y - 1]
        raw_rose = raw[y] > raw[y - 1] * (1 + tol)
        if y - 1 not in adj:
            out[y] = (False, "gap")
        elif not adj[y] > adj[y - 1] * (1 + tol):
            out[y] = (False, "reverse" if raw_read and raw_rose and not _explaining(splits_by_year, y) else "adj")
        elif raw_read and not raw_rose:
            out[y] = (True, "explained") if _explaining(splits_by_year, y) else (False, "factor_only")
        else:
            out[y] = (True, "rise")
    return out, adj


def streak_years(rows, splits, one_off=(), first_day=None, cross=False):
    """One line's yearly verdicts under the streak rules, and what each rule did.

    rows: (ex-date, adjDividend, dividend); splits: splits_calendar's (epoch, numerator, denominator); one_off: the
    line's ONE_OFF_PAYMENTS entries (ex-date, raw amount, raw kept, kind, source); first_day: a lookback_clip line's
    first own day, its rows before it cut; cross: the line reports in another currency than it lists, so its splits
    are left alone. The rules (STREAK_RULE) apply in the order of the stages below.
    Returns years {year: (rose, rose on the vendor's adjDividend, reason)}, rose None for a year the clip cut and
    reason the last rule that changed the vendor's verdict (rounding, one_off, rebased, clipped, factor_only,
    repaired) or else rise or adj; sums (the adj sums the verdicts read); rebased (each record's outcome); stale
    (entries with no matching row); repaired (date, raw, repaired raw); explained (year, ratio, split or other);
    factor_only; spikes (rows off the list at SPIKE_RATIO); reverse (years whose raw rose when adj didn't and no split
    explains it)."""
    rows = sorted({(_day(d), float(a), float(x or 0.0)) for d, a, x in rows if a and a > 0})
    sp = _dedup_splits(splits)
    by_year = defaultdict(list)
    for d, r, n, m in sp:
        if _is_split(r):
            by_year[d.year].append((round(r, 6), "split" if max(n, m) <= ODD_TERM else "other"))
    one, stale = _one_off(rows, one_off)
    reb, rebased = _rebase(one, sp, cross)
    clip = [t for t in reb if first_day is None or str(t[0]) >= first_day]
    fixed, repaired = _repair(clip)
    vendor = _rises(rows, by_year, 0.0, False)[0]
    final, sums = _rises(fixed, by_year, RISE_TOLERANCE, True)
    stages = [("rounding", _rises(rows, by_year, RISE_TOLERANCE, False)[0]),
              ("one_off", _rises(one, by_year, RISE_TOLERANCE, False)[0]),
              ("rebased", _rises(reb, by_year, RISE_TOLERANCE, False)[0]),
              ("clipped", _rises(clip, by_year, RISE_TOLERANCE, False)[0]),
              ("factor_only", _rises(clip, by_year, RISE_TOLERANCE, True)[0]), ("repaired", final)]
    listed = {e[0] for e in one_off}
    return {
        "years": _reasons(vendor, stages), "sums": dict(sums), "rebased": rebased, "stale": stale, "repaired": repaired,
        "explained": [(y, *_explaining(by_year, y)[0]) for y, (_, w) in final.items() if w == "explained"],
        "factor_only": [y for y, (_, w) in final.items() if w == "factor_only"],
        "spikes": [(str(d), a) for d, a in _spikes(rows) if str(d) not in listed],
        "reverse": [y for y, (_, w) in final.items() if w == "reverse"],
    }


def _one_off(rows, one_off):
    """rows with each listed payment matched on its ex-date and raw amount (within ONE_OFF_TOLERANCE) cut to its
    kept amount in both columns, the adj one at the row's own adjustment; and the entries that matched no row."""
    out, stale = list(rows), []
    for day, amount, kept, *_ in one_off:
        i = next((i for i, (d, _, x) in enumerate(out)
                  if str(d) == day and abs(x - amount) <= ONE_OFF_TOLERANCE * amount), None)
        if i is None:
            stale.append(day)
            continue
        d, a, x = out[i]
        out[i] = (d, a * kept / x, kept)
    return [t for t in out if t[1] > 0], stale


def _rebase(rows, splits, cross):
    """rows on one basis: each split the vendor missed (_rebase_outcome, every record read on the rows as given)
    divides the adj of the rows before it, and of its split-day row when that row is on the old basis; and each
    record's (date, ratio, outcome, split-day basis). A line in another currency is left as it is."""
    out, outcomes, days = list(rows), [], [d for d, *_ in splits]
    for i, (day, r, _, _) in enumerate(splits):
        lo, hi = days[i - 1] if i else None, days[i + 1] if i + 1 < len(days) else None
        kind, f = ("cross_currency", None) if cross else _rebase_outcome(rows, day, r, lo, hi)
        basis = _day_basis(rows, day, f) if f else None
        outcomes.append((str(day), round(r, 6), kind, basis))
        if f:
            out = [(d, a / f if d < day or (d == day and basis == "old") else a, x) for d, a, x in out]
    return out, outcomes


def _repair(rows):
    """rows with each isolated raw dividend repaired: a row whose adj/raw ratio differs by more than REPAIR_SHARE from
    both its neighbours' (the rows before and after it with a raw dividend), which agree within REPAIR_SHARE, takes
    adj over their mean ratio as its raw, each ratio read on the rows as given; and each repair (date, raw, repaired
    raw)."""
    idx = [i for i, (_, _, x) in enumerate(rows) if x > 0]
    out, repaired = list(rows), []
    for i0, i, i1 in zip(idx, idx[1:], idx[2:]):
        q0, q, q1 = (rows[j][1] / rows[j][2] for j in (i0, i, i1))
        if abs(q0 / q1 - 1) <= REPAIR_SHARE and abs(q / q0 - 1) > REPAIR_SHARE and abs(q / q1 - 1) > REPAIR_SHARE:
            d, a, x = rows[i]
            out[i] = (d, a, a / ((q0 + q1) / 2))
            repaired.append((str(d), x, out[i][2]))
    return out, repaired


def _reasons(vendor, stages):
    """{year: (rose, rose on the vendor's rows, reason)}: the last stage that changed the verdict, where the final
    verdict differs from the vendor's."""
    final = stages[-1][1]
    years = {}
    for y in sorted(set(vendor) | set(final)):
        was = prev = vendor.get(y, (None,))[0]
        why = None
        for name, verdicts in stages:
            now = verdicts.get(y, (None,))[0]
            why, prev = (name if now != prev else why), now
        years[y] = (prev, was, why if prev != was else ("rise" if prev else "adj"))
    return years


def _spikes(rows):
    """The rows (in date order) SPIKE_RATIO times or more the line's largest row on another day within SPIKE_DAYS."""
    days, w, out = [d for d, _, _ in rows], timedelta(days=SPIKE_DAYS), []
    for d, a, _ in rows:
        near = [b for e, b, _ in rows[bisect_left(days, d - w):bisect_right(days, d + w)] if e != d]
        if a >= SPIKE_RATIO * max(near, default=math.inf):
            out.append((d, a))
    return out


FLAG_KEYS = ("explained", "repaired", "reverse", "flags")   # one of these records a line with a streak to rank


def _run(years, max_year, at):
    """The run of rises ending at max_year, reading years[y][at] (0: the rules' verdict, 1: the vendor's)."""
    n = 0
    while max_year - n in years and years[max_year - n][at]:
        n += 1
    return n


class StreakRecord:
    """One leg's streak rules. build() runs streak_years on every dividend line and writes div_yoy(symbol, yr,
    increased) from the rules' verdicts; record() keeps, per rebalance, each candidate past the universe, payout,
    cash-flow and floor tests whose streak window holds a spike, or whose streak (a run of MIN_STREAK or more under
    either the rules or the vendor's rows) the rules changed or whose window holds one of FLAG_KEYS; block() is the
    results file's dividend_streak block, with every repair on the leg's lines and every split record the vendor
    didn't plainly apply. Screen inputs only: equal in drop, ltp and both."""

    def __init__(self):
        self.lines, self.cross, self.periods = {}, set(), []
        self.flagged, self.read_to = defaultdict(list), {}   # each line's flagged rows; its last year tested

    def build(self, con, ur):
        clips = {s: ur.starts[s][0] for s in ur.clips}
        divs, splits = defaultdict(list), defaultdict(list)
        for s, d, a, x in con.execute("SELECT symbol, date, adjDividend, dividend FROM div_calendar"
                                      " WHERE symbol IN (SELECT symbol FROM universe)").fetchall():
            divs[s].append((d, a, x))
        for s, e, n, m in con.execute("SELECT symbol, split_epoch, numerator, denominator FROM splits").fetchall():
            splits[s].append((e, n, m))
        self.cross = {s for s, fy, cur in con.execute("""
            SELECT c.symbol, c.reportedCurrency, l.currency FROM cashflow_cache c JOIN line_ccy l USING (symbol)
            QUALIFY ROW_NUMBER() OVER (PARTITION BY c.symbol ORDER BY c.filing_epoch DESC, c.reportedCurrency) = 1
            """).fetchall()
                      if fy and cur and MINOR_UNITS.get(fy, fy) != MINOR_UNITS.get(cur, cur)}
        listed = defaultdict(list)
        for e in ONE_OFF_PAYMENTS:
            listed[e[0]].append(e[1:])
        rows = []
        for s in sorted(divs):
            self.lines[s] = streak_years(divs[s], splits.get(s, []), listed.get(s, ()), clips.get(s), s in self.cross)
            rows += [(s, y, int(v[0])) for y, v in self.lines[s]["years"].items() if v[0] is not None]
        con.execute("CREATE OR REPLACE TABLE div_yoy AS SELECT unnest(?::VARCHAR[]) AS symbol, "
                    "unnest(?::INTEGER[]) AS yr, unnest(?::INTEGER[]) AS increased",
                    [list(c) for c in zip(*rows)] if rows else [[], [], []])

    def record(self, con, target_date, symbols, offset_days):
        """Each line among symbols (the candidates past every test but the streak) whose streak window holds a
        spike, or whose streak of MIN_STREAK or more the rules changed or whose window holds one of FLAG_KEYS, with
        each changed year's reason."""
        max_year, out = target_date.year - 1, []
        self._note_flags(con, target_date, offset_days, max_year)
        for s in sorted(set(symbols) & set(self.lines)):
            line = self.lines[s]
            run, vendor = _run(line["years"], max_year, 0), _run(line["years"], max_year, 1)
            lo = max_year - max(run, vendor)
            in_run = lambda y: lo <= y <= max_year   # a verdict the streak window reads
            read = lambda x: lo - 1 <= int(x[0][:4]) <= max_year   # a row those verdicts read (the year before too)
            entry = {
                "changed": [[y, v[2]] for y, v in sorted(line["years"].items()) if in_run(y) and v[0] != v[1]],
                "explained": [list(x) for x in line["explained"] if in_run(x[0])],
                "spikes": [list(x) for x in line["spikes"] if read(x)],
                "repaired": [list(x) for x in line["repaired"] if read(x)],
                "reverse": [y for y in line["reverse"] if in_run(y)],
                "flags": [list(x) for x in self.flagged.get(s, []) if read(x)],
            }
            # a spike is listed whatever the streak: one that breaks a run keeps the line out of the book
            if entry["spikes"] or (max(run, vendor) >= MIN_STREAK and (run != vendor or any(entry[k] for k in FLAG_KEYS))):
                out.append({"symbol": s, "streak": run, "vendor_streak": vendor,
                            **({"cross_currency": True} if s in self.cross else {}), **entry})
        self.periods.append({"rebalance_date": target_date.isoformat(), "lines": out})

    def _note_flags(self, con, target_date, offset_days, max_year):
        """Tests each universe line priced at this screen's entry bar (get_prices' window) on every row of a year up
        to max_year that no earlier screen tested on it, and notes a row whose adjDividend is over DIV_FLAG_SHARE of
        that close."""
        start = utc_epoch(target_date + timedelta(days=offset_days))
        rows = con.execute("""
            WITH p AS (SELECT symbol, close FROM prices_cache
                       WHERE trade_epoch >= ? AND trade_epoch <= ? AND close > 0
                         AND symbol IN (SELECT symbol FROM universe)
                       QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY trade_epoch) = 1)
            SELECT p.symbol, d.date, d.adjDividend, p.close
            FROM p LEFT JOIN div_calendar d ON d.symbol = p.symbol AND d.adjDividend > ? * p.close
                AND EXTRACT(YEAR FROM CAST(d.date AS DATE)) <= ?
            ORDER BY p.symbol, d.date""", [start, start + 10 * 86400, DIV_FLAG_SHARE, max_year]).fetchall()
        for s, d, a, c in rows:
            if d is not None and int(str(d)[:4]) > self.read_to.get(s, 0):
                self.flagged[s].append((str(d)[:10], a, c))
        self.read_to.update((s, max_year) for s, *_ in rows)

    def block(self):
        lines = [x for p in self.periods for x in p["lines"]]
        changed = defaultdict(int)
        for x in lines:
            for _, why in x["changed"]:
                changed[why] += 1
        entries = [list(e) for e in ONE_OFF_PAYMENTS if e[0] in self.lines]   # the leg's lines' entries
        return {
            "rule": STREAK_RULE,
            "constants": {"min_streak": MIN_STREAK, "rise_tolerance": RISE_TOLERANCE, "flag_share": DIV_FLAG_SHARE,
                          "spike_ratio": SPIKE_RATIO, "spike_days": SPIKE_DAYS, "rebase_min_ratio": REBASE_MIN_RATIO,
                          "rebase_window_days": REBASE_WINDOW_DAYS, "split_dup_days": SPLIT_DUP_DAYS,
                          "repair_share": REPAIR_SHARE},
            "one_off": {"entries": entries,
                        "entries_sha256": hashlib.sha256(json.dumps(entries).encode()).hexdigest(),
                        "stale": sorted([s, d] for s, x in self.lines.items() for d in x["stale"])},
            "counts": {"lines": len(self.lines), "cross_currency_lines": len(self.cross),
                       "changed_line_years": dict(sorted(changed.items())),
                       "flagged_rows": sum(len(x["flags"]) for x in lines),
                       "spike_rows": sum(len(x["spikes"]) for x in lines),
                       "reverse_years": sum(len(x["reverse"]) for x in lines),
                       "repaired_rows": sum(len(x["repaired"]) for x in self.lines.values()),
                       "split_outcomes": dict(sorted(Counter(o[2] for x in self.lines.values()
                                                             for o in x["rebased"]).items()))},
            "repaired": sorted([s, *r] for s, x in self.lines.items() for r in x["repaired"]),
            "splits": sorted([s, *o] for s, x in self.lines.items() for o in x["rebased"] if o[2] != "applied"),
            "periods": self.periods,
        }


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False, mktcap_min=None, dc=None, ur=None,
                       win=None, lag=None, streak=None):
    """Fetch the dividend calendar, the FY rows and prices; load them into DuckDB.

    Populates tables:
        universe(symbol VARCHAR): ordinary lines only; line_ccy(symbol, currency)
        div_calendar(symbol, date, adjDividend, dividend), splits(symbol, split_epoch, numerator, denominator)
        ratios_cache, metrics_cache, cashflow_cache (FY rows, each with avail_epoch under the lag rule)
        prices_cache(symbol, trade_epoch, adjClose, close, volume): [d, d + 11] per rebalance date
        cap_check (empty unless dc is on), and with dc on: prices_dropped
        div_yoy(symbol, yr, increased): the streak rules' yearly verdicts (streak.build)

    dc: a data_utils.DataChecks; when on, the fetch runs checks T, N and M (mktcap_min is the floor).
    ur: a data_utils.UniverseRules (UNIVERSE_RULES). win: the leg's data_utils.RunWindow; its fetch_end cuts the
    price windows at the run's end date. lag: a data_utils.LagRule (LAG_RULES). streak: the leg's StreakRecord.
    Returns DuckDB connection or None.
    """
    checks = dc is not None and dc.on
    ur = ur if ur is not None else UniverseRules(UNIVERSE_RULES)
    lag = lag if lag is not None else LagRule(LAG_RULES)
    lag.days(exchanges)   # refuses, before any query, a leg lr-1 gives no one count
    win = win if win is not None else RunWindow.typed()
    streak = streak if streak is not None else StreakRecord()
    # Campaign listing rule; exchange_where, sym_filter_sql and the price fetch carry it.
    listing_cond = campaign_listing_condition(exchanges)
    listing_and = f" AND {listing_cond}" if listing_cond else ""
    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        exchange_where = f"WHERE exchange IN ({ex_filter}){listing_and}"
        sym_filter_sql = f"symbol IN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({ex_filter}){listing_and})"
    else:
        exchange_where, sym_filter_sql = "", "1=1"
    if listing_cond:
        print(f"  Listing filter: {listing_cond}")

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='8GB'")

    # 1. Universe: ordinary shares only (the CASE names why a line is not one; those lines stay out)
    kept = load_universe(client, con, exchange_where, ur, UNIVERSE_RULES, extra_cols=("currency",), verbose=verbose)
    if kept is None:
        return None
    load_line_ccy(con, kept)   # the listing currency, for the streak's cross-currency test
    # symbol -> ISIN (+ live, home-currency flags) for screen_stocks' same-security dedup, every leg.
    load_isin_map(client, con, exchanges, sym_filter_sql, verbose=verbose)
    if checks:   # check N: SET NVDR lines share their ordinary line's security key
        dc.record_twins_linked(mark_nvdr_twins(con))
    ur.mark_twins(con)   # ur-5: an SAO preferred or unit line stands in for an unpriced ordinary line

    # 2. The dividend calendar, the streak's input: both columns (the raw dividend tests a factor-only rise)
    print("  Fetching dividend calendar...")
    count = query_parquet(client, f"""
        SELECT symbol, date, adjDividend, dividend
        FROM dividend_calendar
        WHERE adjDividend > 0
          AND {sym_filter_sql}
    """, con, "div_calendar", verbose=verbose, limit=3000000, timeout=600)
    print(f"    -> {count} dividend records")
    if count == 0:
        print("  No dividend data. Skipping.")
        con.close()
        return None

    # 3. FY rows for the quality filters, each read from its availability day (lag rule lr-1)
    for table_name, sql, label in (
        ("ratios_cache", f"SELECT symbol, dividendPayoutRatio, dateEpoch as filing_epoch, period FROM financial_ratios"
                         f" WHERE period = 'FY' AND {sym_filter_sql}", "financial ratios (payout)"),
        ("metrics_cache", f"SELECT symbol, marketCap, dateEpoch as filing_epoch, period FROM key_metrics"
                          f" WHERE period = 'FY' AND marketCap IS NOT NULL AND {sym_filter_sql}", "key metrics (cap)"),
        ("cashflow_cache", f"SELECT symbol, freeCashFlow, reportedCurrency, dateEpoch as filing_epoch, period"
                           f" FROM cash_flow_statement WHERE period = 'FY' AND freeCashFlow IS NOT NULL"
                           f" AND {sym_filter_sql}", "cash flow (FCF)"),
    ):
        print(f"  Fetching {label}...")
        count = query_parquet(client, sql, con, table_name, verbose=verbose)
        print(f"    -> {count} rows")
    lag.load(client, con, exchanges, ["ratios_cache", "metrics_cache", "cashflow_cache"], sym_filter_sql,
             verbose=verbose)

    # Check M (the floor reads cap_used) when on; the splits in every mode, since the streak reads them.
    if checks:
        print("  Fetching market-cap check inputs...")
        dc.record_cap(load_cap_check(client, con, sym_filter_sql, mktcap_min, dc.cfg, verbose=verbose,
                                     require_roe=False))
    else:
        empty_cap_check(con)
    load_splits(client, con, sym_filter_sql, verbose=verbose)

    # 4. Prices at the rebalance dates: [d, d + 11] covers get_prices' [d + 1, d + 11] with offset_days=1
    print("  Fetching prices...")
    date_filter = " OR ".join(f"(date >= '{d.isoformat()}' AND date <= '{win.fetch_end(d, 11).isoformat()}')"
                              for d in rebalance_dates)
    bench_symbols = {"'SPY'"} | {f"'{LOCAL_INDEX_BENCHMARKS[e]}'" for e in exchanges or () if e in LOCAL_INDEX_BENCHMARKS}
    count = query_parquet(client, f"""
        SELECT symbol, dateEpoch as trade_epoch, adjClose, close, volume
        FROM stock_eod
        WHERE ({date_filter})
          AND (symbol IN ({", ".join(sorted(bench_symbols))})
               OR symbol IN (SELECT DISTINCT symbol FROM dividend_calendar WHERE adjDividend > 0 AND {sym_filter_sql}))
    """, con, "prices_cache", verbose=verbose, limit=5000000, timeout=600,
                          memory_mb=FETCH_MEMORY_MB, threads=FETCH_THREADS)
    con.execute("CREATE INDEX idx_prices_sym_epoch ON prices_cache(symbol, trade_epoch)")
    if checks:   # check T: closed days, zero-volume and flat lines, non-positive prices, sibling-class gaps
        dc.record_clean(clean_price_cache(con, bench_symbols, rebalance_dates, dc.cfg, siblings="cap_inputs"))
    remove_price_oscillations(con, verbose=verbose)
    print(f"    -> {count} price rows")

    streak.build(con, ur)
    print(f"  Streak rules: {len(streak.lines)} dividend lines, {len(streak.cross)} in another currency")
    return con


def _passing_sql(cap_test, events=False):
    """The lines in `universe` whose latest FY rows readable on the rebalance date (avail_epoch <= the first three
    `?`: lag rule lr-1) pass the payout, cash-flow and floor tests, each with its cap_used as marketCap. The floor
    reads cap_used (check M); cap_test is the floor clause ("km.cap_used > ?", or CAP_FAIL_TEST for M's events,
    which also read km_epoch and raw_cap)."""
    extra = ", km.filing_epoch AS km_epoch, km.marketCap AS raw_cap" if events else ""
    return f"""
        WITH fr AS (
            SELECT symbol, dividendPayoutRatio,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, dividendPayoutRatio DESC NULLS LAST) AS rn
            FROM ratios_cache WHERE avail_epoch <= ?
        ),
        km AS (
            SELECT m.symbol, m.marketCap, m.filing_epoch, {cap_used_sql()} AS cap_used,
                ROW_NUMBER() OVER (PARTITION BY m.symbol ORDER BY m.filing_epoch DESC, m.marketCap DESC NULLS LAST) AS rn
            FROM metrics_cache m
            LEFT JOIN cap_check cc ON cc.symbol = m.symbol AND cc.filing_epoch = m.filing_epoch
            WHERE m.avail_epoch <= ?
        ),
        cf AS (
            SELECT symbol, freeCashFlow,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, freeCashFlow DESC NULLS LAST) AS rn
            FROM cashflow_cache WHERE avail_epoch <= ?
        )
        SELECT fr.symbol, km.cap_used AS marketCap{extra}
        FROM fr
        JOIN km ON fr.symbol = km.symbol AND km.rn = 1
        JOIN cf ON fr.symbol = cf.symbol AND cf.rn = 1
        WHERE fr.rn = 1
          AND fr.symbol IN (SELECT symbol FROM universe)
          AND fr.dividendPayoutRatio >= ? AND fr.dividendPayoutRatio <= ?
          AND cf.freeCashFlow > ?
          AND {cap_test}
    """


def _candidates_sql(passing_sql):
    """The screen's candidates: the lines of passing_sql (_passing_sql's, with its columns) whose streak (div_yoy, the
    streak rules' verdicts) is a run of MIN_STREAK or more rises ending at the last complete year (the first four
    `?`)."""
    return f"""
        WITH last_break AS (
            SELECT symbol, MAX(yr) AS break_yr FROM div_yoy WHERE increased = 0 AND yr <= ? GROUP BY symbol
        ),
        streak AS (
            SELECT d.symbol, COUNT(*) AS consecutive_years
            FROM div_yoy d LEFT JOIN last_break lb ON d.symbol = lb.symbol
            WHERE d.increased = 1 AND d.yr <= ? AND (lb.break_yr IS NULL OR d.yr > lb.break_yr)
            GROUP BY d.symbol
            HAVING COUNT(*) >= ? AND MAX(d.yr) = ?
        )
        SELECT s.symbol, s.consecutive_years, p.* EXCLUDE (symbol)
        FROM streak s JOIN ({passing_sql}) p ON p.symbol = s.symbol
    """


def screen_stocks(con, target_date, mktcap_min, offset_days=1, dc=None, ur=None, streak=None):
    """Screen for dividend growth stocks at target_date (_candidates_sql), the top MAX_STOCKS by streak after the
    security dedup. Ties rank by larger cap_used, then symbol.

    dc (data_utils.DataChecks): when on, NVDR twins share a security (check N); it also records the screen's twin
    and market-cap events. ur-5's class twins share a security in every mode, so an SAO company holds one line.
    ur: the leg's data_utils.UniverseRules (its removals act at the fetch, its line_starts and line_ends here; it
    records the class twins each screen picks). streak (StreakRecord) records the lines the streak rules moved.
    Returns list of (symbol, market_cap, streak), the market cap being cap_used.
    """
    max_year = target_date.year - 1
    avail = utc_epoch(target_date)
    left_out = (ur.not_started(target_date) + ur.ended(target_date)) if ur is not None else []
    passing = without_lines_sql(_passing_sql("km.cap_used > ?"), left_out)
    candidates = _candidates_sql(passing)
    streak_params = [max_year, max_year, MIN_STREAK, max_year]
    params = [avail, avail, avail, PAYOUT_MIN, PAYOUT_MAX, FCF_MIN, mktcap_min]
    # One row per security BEFORE the top-N cut, so a collapsed twin frees its slot.
    picked = con.execute(f"""
        SELECT symbol, marketCap, consecutive_years
        FROM ({isin_dedup_sql(candidates, target_date, offset_days, MIN_ENTRY_PRICE,
                              twin_key=(dc is not None and dc.on) or bool(UNIVERSE_RULES.get("class_twins")))})
        ORDER BY consecutive_years DESC, marketCap DESC NULLS LAST, symbol
        LIMIT ?
    """, streak_params + params + [MAX_STOCKS]).fetchall()
    if ur is not None:
        ur.stand_ins([s for s, _, _ in picked], target_date)
    if streak is not None:
        streak.record(con, target_date, [r[0] for r in con.execute(passing, params).fetchall()], offset_days)
    if dc is not None:
        dc.twins(con, candidates, streak_params + params, target_date, offset_days, MIN_ENTRY_PRICE,
                 [s for s, _, _ in picked])
        dc.caps(con, _candidates_sql(without_lines_sql(_passing_sql(CAP_FAIL_TEST, events=True), left_out)),
                streak_params + params + [mktcap_min], target_date, mktcap_min)
    return picked


def _six(x):
    """A period row's return at the file's 6 decimals (None stays None), on cash rows as on invested ones."""
    return None if x is None else round(x, 6)


def run_backtest(con, rebalance_dates, mktcap_min, use_costs=True, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", ltp=None, ur=None, win=None, fx=1.0, exit_method="drop",
                 dc=None, streak=None):
    """Run the Dividend Growth backtest. Returns list of period result dicts.

    dc: the leg's data_utils.DataChecks. Without one, no check runs (the "uncapped" mode); either way there is no
    return cap. ur, streak: the leg's data_utils.UniverseRules and StreakRecord, passed to the screen. win: the leg's
    data_utils.RunWindow (its grid made rebalance_dates): the partial exit is priced at the close on the end date
    (the caller marks the rows: RunWindow.mark). fx: the leg's costs.get_fx_per_usd, which converts the USD cost
    tiers; each booked name's tier is its cap_used's, recorded as cost_rate in holdings_full.

    Costs follow the "trades" convention: the loop notes each series' book and mean return per row on a
    costs.TradeWalk, which takes each series' costs off its rows after the loop."""
    results = []
    dc = dc if dc is not None else DataChecks("uncapped", DATA_CHECKS)
    win = win if win is not None else RunWindow.typed()
    walk = TradeWalk.for_run(exit_method, use_costs)

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]
        x_off = win.exit_offset(exit_date, offset_days)

        portfolio = screen_stocks(con, entry_date, mktcap_min, offset_days=offset_days, dc=dc, ur=ur, streak=streak)
        bench_return = get_benchmark_return(
            con, benchmark_symbol, entry_date, exit_date, offset_days=offset_days, exit_offset_days=x_off)

        if len(portfolio) < MIN_STOCKS:
            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": _six(bench_return),
                "stocks_held": 0,
                "screened": len(portfolio),
                "entry_buyable": None,
                "entry_unpriced": None,
                "min_stocks": MIN_STOCKS,
                **dc.row(entry_date, screened=True, priced=False),
                "holdings": f"CASH ({len(portfolio)} passed, need {MIN_STOCKS})",
            })
            walk.cash()
            if verbose:
                print(f"    {entry_date}: {len(portfolio)} passed (< {MIN_STOCKS}), CASH")
            continue

        symbols = [s for s, _, _ in portfolio]
        mcaps = {s: mc for s, mc, _ in portfolio}

        entry_prices = get_prices(con, symbols, entry_date, offset_days=offset_days)
        exit_prices = get_prices(con, symbols, exit_date, offset_days=x_off)

        symbol_data = [(sym, entry_prices.get(sym), exit_prices.get(sym), mcaps.get(sym)) for sym in symbols]
        # screened names the strategy can't buy at entry (no bar, or under the floor): the book is the rest
        unpriced = sorted(s for s in symbols if not entry_usable(entry_prices.get(s), MIN_ENTRY_PRICE))
        # LTP fills only for periods that clear the entry-side cash guard below.
        ltp_fill = (ltp.fill(symbols, entry_prices, exit_prices, entry_date, exit_date,
                             offset_days=offset_days, min_entry_price=MIN_ENTRY_PRICE)
                    if ltp and entry_buyable(symbol_data, min_entry_price=MIN_ENTRY_PRICE) >= MIN_STOCKS else {})
        exit_ltp = {**exit_prices, **ltp_fill}

        def book(xmap, verbose=verbose, record=True):
            # symbol_data with the exit slot taken from xmap: the booked names, their returns before costs, and
            # each name's one-way rate (None on a no-costs run)
            clean, skipped = filter_returns([(sym, ep, xmap.get(sym), mcap) for sym, ep, _, mcap in symbol_data],
                                            min_entry_price=MIN_ENTRY_PRICE,
                                            max_single_return=None,   # no return cap (data checks dc-3)
                                            verbose=verbose)
            clean = dc.hand(clean, entry_date, exit_date, filled=ltp_fill, record=record)   # dc-3's hand list
            rates = {s: tiered_cost(mc, fx_per_usd=fx) if use_costs else None for s, _, mc in clean}
            return clean, [rr for _, rr, _ in clean], rates

        booked = exit_ltp if exit_method == "ltp" else exit_prices
        clean, returns, rates = book(booked)

        # The cash rule is re-checked on the names buyable at ENTRY, not on len(clean): filter_returns also drops a
        # name for a missing EXIT price, which is not knowable on the rebalance date, and deciding cash from that is
        # look-ahead (a period the strategy held and lost would read as a flat 0.0%).
        buyable = entry_buyable(symbol_data, min_entry_price=MIN_ENTRY_PRICE)
        if buyable < MIN_STOCKS:
            # window bars only: T's bar events, no book to flag
            dc.prices(con, entry_date, exit_date, symbol_data, offset_days, MIN_ENTRY_PRICE, held=False,
                      exit_offset_days=x_off)
            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": _six(bench_return),
                "stocks_held": 0,
                "screened": len(portfolio),
                "entry_buyable": buyable,
                "entry_unpriced": unpriced,
                "min_stocks": MIN_STOCKS,
                **dc.row(entry_date, screened=True, priced=True),
                "holdings": f"CASH ({buyable} buyable at entry of {len(portfolio)} screened)",
            })
            walk.cash()
            if verbose:
                print(f"    {entry_date}: only {buyable} of {len(portfolio)} screened "
                      f"names were buyable at entry (< {MIN_STOCKS}), CASH")
            continue

        port_return = sum(returns) / len(returns) if returns else 0.0   # before costs
        avg_streak = sum(n for _, _, n in portfolio) / len(portfolio)
        # window bars only (never the LTP fills): T's bar events, L and F's flags
        dc.prices(con, entry_date, exit_date, symbol_data, offset_days, MIN_ENTRY_PRICE, held=True,
                  exit_offset_days=x_off)

        results.append({
            "rebalance_date": entry_date.isoformat(),
            "exit_date": exit_date.isoformat(),
            "portfolio_return": round(port_return, 6),
            "spy_return": _six(bench_return),
            "stocks_held": len(returns),
            "screened": len(portfolio),
            "entry_buyable": buyable,
            "entry_unpriced": unpriced,
            "min_stocks": MIN_STOCKS,
            **dc.row(entry_date, screened=True, priced=True),
            "avg_streak": round(avg_streak, 2),
            "holdings": ",".join(sym for sym, _, _ in clean),
            **dc.holdings_full(con, clean, entry_prices, booked, ltp_fill if exit_method == "ltp" else {},
                               entry_date, exit_date, offset_days, ltp, exit_offset_days=x_off, cost_rates=rates),
        })
        walk.book("portfolio_return", results[-1], clean, rates, port_return)
        if exit_method == "both":
            c_ltp, r_ltp, rates_ltp = book(exit_ltp, verbose=False, record=False)
            mean_ltp = sum(r_ltp) / len(r_ltp) if r_ltp else 0.0
            results[-1].update({"portfolio_return_ltp": round(mean_ltp, 6),
                                "stocks_held_ltp": len(r_ltp), "ltp_filled": sum(1 for s, _, _ in c_ltp if s in ltp_fill)})
            walk.book("portfolio_return_ltp", results[-1], c_ltp, rates_ltp, mean_ltp)

        if verbose:
            note = " before costs" if use_costs else ""   # a row's costs are known only after the loop
            excess = f"  ex={((port_return - bench_return) * 100):+.1f}%{note}" if bench_return is not None else ""
            print(f"    {entry_date}: {len(returns)} stocks (avg streak={avg_streak:.1f}), "
                  f"port={port_return * 100:.1f}%{note}, "
                  f"bench={bench_return * 100 if bench_return else 0:.1f}%{excess}")

    walk.apply()
    return results


def build_output(metrics, annual, valid, results, universe_name, frequency,
                 periods_per_year, cash_periods, avg_stocks):
    """Build JSON output in standard format."""
    p = metrics["portfolio"]
    b = metrics["benchmark"]
    c = metrics["comparison"]

    def pct(v):
        return round(v * 100, 2) if v is not None else None

    def rnd(v, d=3):
        return round(v, d) if v is not None else None

    def format_series(s):
        return {
            "total_return": pct(s.get("total_return")),
            "cagr": pct(s.get("cagr")),
            "max_drawdown": pct(s.get("max_drawdown")),
            "annualized_volatility": pct(s.get("annualized_volatility")),
            "sharpe_ratio": rnd(s.get("sharpe_ratio")),
            "sortino_ratio": rnd(s.get("sortino_ratio")),
            "calmar_ratio": rnd(s.get("calmar_ratio")),
            "var_95": pct(s.get("var_95")),
            "max_consecutive_losses": s.get("max_consecutive_losses"),
            "pct_negative_periods": pct(s.get("pct_negative_periods")),
        }

    return {
        "universe": universe_name,
        # B006: n_periods, total_rebalances, cash_periods, invested_periods and
        # the window-provenance block. `executed` is every rebalance the
        # strategy ran; `valid` is the benchmark-priced subset metrics use. No
        # key below may re-declare one of these -- gate 8 enforces that.
        **period_accounting(
            [r for r in results if r["portfolio_return"] is not None],
            valid, cash_periods, universe_name=universe_name),
        "years": round(len(valid) / periods_per_year, 1),
        "frequency": frequency,
        "avg_stocks_when_invested": round(avg_stocks, 1),
        "period_data": results,
        "portfolio": format_series(p),
        "spy": format_series(b),
        "comparison": {
            "excess_cagr": pct(c.get("excess_cagr")),
            "win_rate": pct(c.get("win_rate")),
            "information_ratio": rnd(c.get("information_ratio")),
            "tracking_error": pct(c.get("tracking_error")),
            "up_capture": pct(c.get("up_capture")),
            "down_capture": pct(c.get("down_capture")),
            "beta": rnd(c.get("beta")),
            "alpha": pct(c.get("alpha")),
        },
        "excess_cagr": pct(c.get("excess_cagr")),
        "win_rate_vs_spy": pct(c.get("win_rate")),
        "annual_returns": [
            {"year": ar["year"],
             "portfolio": round(ar["portfolio"] * 100, 2),
             "spy": round(ar["benchmark"] * 100, 2),
             "excess": round(ar["excess"] * 100, 2)}
            for ar in annual
        ],
    }


def run_single(cr, exchanges, universe_name, frequency, use_costs,
               risk_free_rate, verbose, output_path=None, offset_days=1, exit_method="drop",
               data_checks="on", full_holdings=False, *, win):
    """Run backtest for a single exchange set. Returns output dict or None.

    data_checks: "on" (data checks dc-3), or "uncapped" (no check and no cap: attribution only).
    full_holdings: every invested period row also lists each booked name (holdings_full) with its one-way cost
    tier at that rebalance (cost_rate). win: the run's data_utils.RunWindow (main builds it from --end-date or
    --end-year)."""
    win = win.for_leg(universe_name)
    periods_per_year = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}[frequency]
    dc = DataChecks(data_checks, DATA_CHECKS, full_holdings=full_holdings)
    ur = UniverseRules(UNIVERSE_RULES)
    lag = LagRule(LAG_RULES)
    streak = StreakRecord()
    fx = get_fx_per_usd(exchanges)   # local currency per USD: the cost tiers' breakpoints in the leg's currency
    mktcap_threshold = get_mktcap_threshold(exchanges)
    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)

    exec_model = "next-day close (MOC)" if offset_days == 1 else "same-day close (legacy)"
    mktcap_label = f"{mktcap_threshold/1e9:.0f}B" if mktcap_threshold >= 1e9 else f"{mktcap_threshold/1e6:.0f}M"
    signal_desc = (f"DivGrowth streak >= {MIN_STREAK}yr, Payout < {PAYOUT_MAX*100:.0f}%, FCF > 0, "
                   f"MCap > {mktcap_label} local, top {MAX_STOCKS}")
    print_header("DIVIDEND GROWTH (ARISTOCRATS) BACKTEST", universe_name, exchanges, signal_desc)
    print(f"  Frequency: {frequency}, Costs: {f'size-tiered (tiers x{fx:g} local/USD)' if use_costs else 'none'}")
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    print("=" * 65)

    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = win.grid(2000, frequency, months=DEFAULT_REBALANCE_MONTHS, offset_days=offset_days)
    t0 = time.time()
    con = fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=verbose, mktcap_min=mktcap_threshold, dc=dc,
                             ur=ur, win=win, lag=lag, streak=streak)
    if con is None:
        print("No data available. Skipping.")
        return None
    fetch_time = time.time() - t0
    print(f"\nData fetched in {fetch_time:.0f}s")

    print(f"\nPhase 2: Running {frequency} backtest ({rebalance_dates[0]} to {rebalance_dates[-1]})...")
    t1 = time.time()
    # LTP reads remote stock_eod: check T's rules (dc-3's rule S among them) clean a fill on the remote path only.
    ltp = (LtpExits(cr, con, verbose=verbose, traded_only=dc.on, end_date=win.end_date, cfg=dc.cfg)
           if exit_method != "drop" else None)
    results = run_backtest(con, rebalance_dates, mktcap_threshold, use_costs=use_costs, verbose=verbose,
                           offset_days=offset_days, benchmark_symbol=benchmark_symbol,
                           ltp=ltp, ur=ur, streak=streak, win=win, fx=fx, exit_method=exit_method, dc=dc)
    win.mark(results)
    bt_time = time.time() - t1
    print(f"Backtest completed in {bt_time:.0f}s")
    print(f"  {dc.summary()}")
    ub, sb = ur.block(), streak.block()
    print(f"  Universe rules: {ub['ordinary_shares']['removed_count']} lines not ordinary shares "
          f"{ub['ordinary_shares']['by_reason']}; streak rules: {sb['counts']['changed_line_years']}")

    valid = [r for r in results if r["portfolio_return"] is not None and r["spy_return"] is not None]
    if not valid:
        print("No valid periods. Skipping.")
        con.close()
        return None

    port_returns = [r["portfolio_return"] for r in valid]
    spy_returns = [r["spy_return"] for r in valid]
    fractions = win.fractions(valid)
    metrics = compute_metrics(port_returns, spy_returns, periods_per_year,
                              risk_free_rate=risk_free_rate, fractions=fractions)
    print(format_metrics(metrics, "DivGrowth", benchmark_name))
    ltp_block = (ltp.results_block(exit_method, valid, periods_per_year, risk_free_rate, fractions=fractions)
                 if ltp else None)
    if ltp_block:
        dc.annotate_ltp(con, ltp, ltp_block)   # F's flags on the fills, inside the ltp block

    # B006: count over `executed` (every rebalance the strategy actually ran), not `valid` (only those the
    # benchmark can also price). invested_periods is derived in period_accounting.
    executed = [r for r in results if r["portfolio_return"] is not None]
    cash_periods = sum(1 for r in executed if r["stocks_held"] == 0)
    invested = [r["stocks_held"] for r in executed if r["stocks_held"] > 0]
    avg_stocks = sum(invested) / len(invested) if invested else 0
    print(f"\n  Cash periods: {cash_periods} / {len(executed)}")
    print(f"  Avg stocks (invested): {avg_stocks:.1f}")

    annual, partial_year = win.annual(valid, periods_per_year)
    if annual:
        bench_label = benchmark_name[:10]
        print(f"\n  {'Year':<8} {'DivGrowth':>12} {bench_label:>10} {'Excess':>10}")
        print("  " + "-" * 42)
        for ar in with_partial_year(annual, partial_year):
            print(f"  {ar['year']:<8} {ar['portfolio']*100:>11.1f}% {ar['benchmark']*100:>9.1f}% "
                  f"{ar['excess']*100:>+9.1f}%")

    total_time = time.time() - t0
    print(f"\n  Total time: {total_time:.0f}s (fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

    same_bars_block = dc.same_bars(con, results, ur=ur, offset_days=offset_days, isin_dedup=True)
    output = build_output(metrics, annual, valid, results, universe_name,
                          frequency, periods_per_year, cash_periods, avg_stocks)
    output.update({**win.fields(con, benchmark_symbol, valid, periods_per_year, partial_year, offset_days),
                   "listing_filter": campaign_listing_label(exchanges), "isin_dedup": True})
    output["data_checks"] = dc.block()   # window bars and the screen only: equal in drop, ltp and both
    output.update({
        "universe_rules": ub,            # the fetch's removals and the screen's stand-ins: equal in drop, ltp and both
        "dividend_streak": sb,           # the screen only: equal in drop, ltp and both
        "lag_rule": lag.block(),         # the screen's FY reads: equal in drop, ltp and both
        "cost_model": {"function": "costs.tiered_cost", "fx_per_usd": fx, "turnover": "trades"} if use_costs else None,
        **({"same_bars": same_bars_block} if same_bars_block else {}),
    })
    if ltp_block:
        output.update({"exit_method": exit_method, "ltp": ltp_block})

    if output_path:
        os.makedirs(os.path.dirname(output_path) if os.path.dirname(output_path) else ".", exist_ok=True)
        with open(output_path, "w") as f:
            json.dump(output, f, indent=2)
        print(f"\n  Results saved to {output_path}")

    con.close()
    return output


def main():
    parser = argparse.ArgumentParser(description="Dividend Growth (Aristocrats) backtest")
    add_common_args(parser)
    add_end_date_arg(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--data-checks", choices=DataChecks.MODES, default="on",
                        help="Data checks dc-3 (default on). 'uncapped' turns every check off and sets no "
                             "return cap: the same-day attribution arm only, never published")
    parser.add_argument("--full-holdings", action="store_true",
                        help="Also list every booked name per invested period (holdings_full: entry and exit "
                             "bars and prices, return before costs, its one-way cost tier at that rebalance), "
                             "for review and for scripts/cost_conventions.py")
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute (Projects API)")
    args = parser.parse_args()

    if args.cloud:
        from cloud_runner import run_backtest_cloud
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = run_backtest_cloud("dividend-growth", args_str=" ".join(cloud_args),
                                    api_key=args.api_key, base_url=args.base_url,
                                    verbose=True)
        print(result.get("stdout", ""))
        if result.get("stderr"):
            print(result["stderr"], file=sys.stderr)
        return

    exchanges, universe_name = resolve_exchanges(args)
    frequency = args.frequency or DEFAULT_FREQUENCY
    use_costs = not args.no_costs
    offset_days = 0 if args.no_next_day else 1

    # --global mode: loop all presets
    if exchanges is None and universe_name in ("Global", "GLOBAL"):
        print("=" * 65)
        print("  GLOBAL MODE: Running all exchange presets")
        print("=" * 65)

        all_results = {}
        presets_to_run = [
            ("us", ["NYSE", "NASDAQ", "AMEX"]),
            ("uk", ["LSE"]),
            ("japan", ["JPX"]),
            ("germany", ["XETRA"]),
            ("canada", ["TSX"]),
            ("india", ["NSE"]),
            ("sweden", ["STO"]),
            ("china", ["SHZ", "SHH"]),
            ("hongkong", ["HKSE"]),
            ("switzerland", ["SIX"]),
            ("australia", ["ASX"]),
            ("taiwan", ["TAI"]),
            ("korea", ["KSC"]),
            ("southafrica", ["JNB"]),
        ]

        cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
        # one end date for every leg: the latest day every leg traded, or the pin
        win = RunWindow.from_args(args, cr, {"_".join(ex): ex for _, ex in presets_to_run})

        for preset_name, preset_exchanges in presets_to_run:
            uni_name = "_".join(preset_exchanges)
            rfr = get_risk_free_rate(preset_exchanges, args.risk_free_rate)
            output_path = None
            if args.output:
                out_dir = os.path.dirname(args.output) or "."
                output_path = os.path.join(out_dir, f"returns_{uni_name}.json")

            print(f"\n{'#' * 65}")
            print(f"# {preset_name.upper()} ({uni_name})")
            print(f"{'#' * 65}")

            try:
                result = run_single(cr, preset_exchanges, uni_name, frequency,
                                    use_costs, rfr, args.verbose, output_path,
                                    offset_days=offset_days, exit_method=args.exit_method,
                                    data_checks=args.data_checks, full_holdings=args.full_holdings, win=win)
                if result:
                    all_results[uni_name] = result
            except Exception as e:
                print(f"\n  ERROR on {uni_name}: {e}")
                all_results[uni_name] = {"error": str(e)}

        # Save comparison
        if args.output:
            with open(args.output, "w") as f:
                json.dump(all_results, f, indent=2)
            print(f"\n\nExchange comparison saved to {args.output}")

        # Print summary
        print(f"\n\n{'=' * 80}")
        print("EXCHANGE COMPARISON SUMMARY")
        print(f"{'=' * 80}")
        print(f"{'Exchange':<20} {'CAGR':>8} {'Excess':>8} {'Sharpe':>8} {'MaxDD':>8} {'Cash%':>8} {'AvgStk':>8}")
        print("-" * 80)
        for uni, r in sorted(all_results.items(), key=lambda x: (x[1].get("portfolio") or {}).get("cagr") or -999, reverse=True):
            if "error" in r or not r.get("portfolio"):
                print(f"{uni:<20} {'ERROR / NO DATA':>8}")
                continue
            p = r.get("portfolio", {})
            c = r.get("comparison", {})
            n = r.get("n_periods", 0)
            # B006: divide by total_rebalances, not n_periods. Cash is counted
            # over every rebalance the strategy ran; n_periods counts only the
            # benchmark-priced ones. Fallback keeps pre-B006 JSONs renderable.
            tr = r.get("total_rebalances", n)
            cp = r.get("cash_periods", 0)
            cash_pct = round(cp * 100 / tr, 0) if tr > 0 else 0
            # B006: this table prints to STDOUT; period_accounting's truncation
            # warning goes to STDERR, so the note is printed here too, naming the exchange.
            if r.get("window_truncated"):
                print(f"  {uni}: MEASURED {r.get('window_label')}")
            cagr = p.get("cagr")
            excess = c.get("excess_cagr")
            sharpe = p.get("sharpe_ratio")
            maxdd = p.get("max_drawdown")
            avg = r.get("avg_stocks_when_invested")
            print(f"{uni:<20} {cagr if cagr is not None else 'N/A':>7}% "
                  f"{f'{excess:+.2f}' if excess is not None else 'N/A':>7}% "
                  f"{sharpe if sharpe is not None else 'N/A':>8} "
                  f"{maxdd if maxdd is not None else 'N/A':>7}% "
                  f"{cash_pct:>7.0f}% {avg if avg is not None else 'N/A':>8}")
        print("=" * 80)
        return

    # Single exchange mode
    LagRule(LAG_RULES).days(exchanges)   # refuses a leg lr-1 gives no one count, before the run window's query
    risk_free_rate = get_risk_free_rate(exchanges, args.risk_free_rate)
    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    win = RunWindow.from_args(args, cr, {universe_name: exchanges})
    run_single(cr, exchanges, universe_name, frequency, use_costs,
               risk_free_rate, args.verbose, args.output, offset_days=offset_days,
               exit_method=args.exit_method, data_checks=args.data_checks, full_holdings=args.full_holdings,
               win=win)


if __name__ == "__main__":
    main()
