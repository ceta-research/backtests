#!/usr/bin/env python3
"""
S&P 500 Survivorship Bias Analysis

Measures how much survivorship bias inflates backtest returns by comparing:
1. Biased: Screen current S&P 500 members across all historical dates
2. Unbiased: Screen point-in-time S&P 500 members at each rebalance date

Strategy: Low P/E screen (0 < P/E < 15), top 100 by lowest P/E, equal weight.
Rebalancing: Quarterly (Jan/Apr/Jul/Oct), 2000-2025.
Transaction costs: Size-tiered (0.1-0.5% per trade).

Usage:
    python3 sp500-survivorship/backtest.py
    python3 sp500-survivorship/backtest.py --verbose
    python3 sp500-survivorship/backtest.py --output results/summary.json
"""

import argparse
import duckdb
import json
import os
import sys
import tempfile
import time
from collections import defaultdict
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cr_client import CetaResearch
from data_utils import (query_parquet, generate_rebalance_dates, filter_returns, remove_price_oscillations,
                        entry_usable, LtpExits, add_exit_method_arg, utc_epoch, utc_date,
                        LagRule, LAG_RULES_V3_LISTED, _sql_list)
from metrics import compute_metrics as _compute_metrics
from costs import tiered_cost, apply_costs

# --- Config ---
PE_MAX = 15.0
PE_MIN = 0.0
TOP_N = 100
LAG_RULES = LAG_RULES_V3_LISTED
START_YEAR = 2000
END_YEAR = 2025
RISK_FREE_RATE = 0.02  # US 10-year average


# The feed assigns these departures to a ticker another member already held.
# The date and former issuer are essential. A later exit must still count.
OTHER_ISSUER_EXITS = {
    ("CVX", date(1976, 7, 1), "Cleveland Electric Illuminating Co"),
    ("C", date(1998, 11, 12), "Chrysler Corp."),
    ("T", date(2005, 11, 18), "AT&T Corp."),
}


def _cik(value):
    cik = str(value or "").strip().lstrip("0")
    return cik if cik.isascii() and cik.isdigit() and len(cik) <= 10 else None


def _source_day(row, field, symbol):
    # Unsigned epochs can wrap before 1970. Some first-add epochs also lost
    # their last three digits. Both raw fields carry calendar dates.
    raw = (row[field] or "").strip()
    try:
        return (datetime.strptime(raw, "%B %d, %Y").date() if field == "dateAdded"
                else date.fromisoformat(raw))
    except ValueError as exc:
        raise ValueError(f"{symbol}: invalid {field} {raw!r}") from exc


def _snapshot_batches(rows):
    acquired_at = int(time.time())
    batches = defaultdict(dict)
    mismatches = 0
    for row in rows:
        stamp = row["fetchedAtEpoch"]
        if type(stamp) is not int or not 0 < stamp <= acquired_at:
            raise ValueError(f"Invalid snapshot fetchedAtEpoch {stamp!r}, expected an integer from 1 to {acquired_at}")
        symbol = (row["symbol"] or "").strip()
        if not symbol:
            raise ValueError(f"Missing symbol in snapshot {stamp}")
        day = _source_day(row, "dateFirstAdded", symbol)
        if day > utc_date(stamp):
            raise ValueError(f"{symbol}: first addition after snapshot {stamp}")
        mismatches += utc_epoch(day) != row["dateFirstAddedEpoch"]
        facts = (_cik(row["cik"]), day)
        if batches[stamp].setdefault(symbol, facts) != facts:
            raise ValueError(f"{symbol}: conflicting snapshot rows at {stamp}")
    if not batches:
        raise ValueError("No dated constituent snapshot")
    return batches, mismatches


def _derived_change(log, symbol, day, added):
    """A ticker transition cannot overwrite a dated membership decision."""
    if log[symbol].setdefault(day, added) != added:
        raise ValueError(f"{symbol}: transition contradicts change on {day}")


def _change_log(rows):
    log = defaultdict(dict)
    mismatches = 0
    fiserv = False
    paramount = False
    for row in rows:
        added = (row["symbol"] or "").strip()
        removed = (row["removedTicker"] or "").strip()
        if not (added or removed):
            continue
        day = _source_day(row, "dateAdded", added or removed)
        mismatches += utc_epoch(day) != row["dateAddedEpoch"]
        admission = (added, day, row["addedSecurity"])
        if admission == ("FI", date(2001, 3, 30), "Fiserv Inc"):
            added, fiserv = "FISV", True
        if admission == ("PARA", date(1994, 9, 29), "Paramount Global"):
            paramount = True
        if added and added != removed:
            log[added][day] = True
        if removed and (removed, day, row["removedSecurity"]) not in OTHER_ISSUER_EXITS:
            # A true same-day add wins, including when a duplicate exit follows.
            log[removed].setdefault(day, False)
    if not log:
        raise ValueError("No dated membership changes")
    # Fiserv's listing transfers changed the ticker of an existing member.
    # A ticker change on its own cannot establish index membership.
    if fiserv:
        for day, old, new in [(date(2023, 6, 7), "FISV", "FI"), (date(2025, 11, 11), "FI", "FISV")]:
            last = max((d for d in log[old] if d < day), default=None)
            if last and log[old][last]:
                _derived_change(log, old, day, False)
                _derived_change(log, new, day, True)
    return log, mismatches, paramount


def _last_change(log, symbol, day):
    """True for an admission, False for a removal, None for no change through day."""
    history = log.get(symbol, {})
    last = max((d for d in history if d <= day), default=None)
    return history.get(last)


def _snapshot_transitions(log, batches):
    """Resolve initial spells and bound ticker switches by adjacent observations.

    Never merge concurrent classes. If there's no dated change, a query in
    the gap between observations can't tell which ticker was in the index.
    """
    times = sorted(batches)
    gaps = []
    switches = []
    for before, after in zip(times, times[1:]):
        old, new = batches[before], batches[after]
        lost = old.keys() - new.keys()
        if not lost:
            continue
        lo, hi = utc_date(before), utc_date(after)
        for symbol in sorted(lost):
            departed = _last_change(log, symbol, hi) is False
            cik = old[symbol][0]
            old_lines = [s for s in old if old[s][0] == cik]
            new_lines = [s for s in new if new[s][0] == cik]
            if cik and len(old_lines) == len(new_lines) == 1 and new_lines[0] not in old:
                replacement = new_lines[0]
                switches.append((before, symbol, replacement))
                if not departed:
                    _derived_change(log, symbol, hi, False)
                    _derived_change(log, replacement, hi, True)
                    gaps.append((symbol, lo, hi))
            elif not departed and after == times[-1]:
                raise ValueError(f"{symbol}: unexplained loss in latest snapshot {after}")

    _initial_spells(log, batches, times[-1])
    for before, symbol, replacement in switches:
        day = utc_date(before)
        if not _last_change(log, symbol, day):
            raise ValueError(f"{symbol}: missing from reconstructed membership at snapshot {before}")
        if _last_change(log, replacement, day):
            raise ValueError(f"{replacement}: admission contradicts snapshot {before}")
    return gaps


def _paramount_transition(log, batches, gaps):
    # Paramount Global stopped trading after August 6. The new parent's
    # snapshot inherits a 1994 date, which can't establish its admission.
    last = date(2025, 8, 6)
    _derived_change(log, "PARA", last + timedelta(days=1), False)
    observed = min((ts for ts, batch in batches.items() if "PSKY" in batch), default=None)
    history = log.get("PSKY", {})
    first_seen = utc_date(observed) if observed is not None else None
    known = sorted(d for d in history if first_seen is None or d <= first_seen)
    if known and (known[0] <= last or not history[known[0]]):
        raise ValueError("PSKY: missing or invalid admission for the new parent")
    if observed is None:
        return
    if first_seen <= last:
        raise ValueError("PSKY: observation predates the new parent")
    if known:
        if not history[known[-1]]:
            raise ValueError(f"PSKY: inconsistent admission before snapshot {first_seen}")
        return
    # Later removals and re-entries say nothing about this start.
    if batches[observed]["PSKY"][0] != "2041610":
        raise ValueError(f"PSKY: cannot verify issuer in snapshot {first_seen}")
    _derived_change(log, "PSKY", first_seen, True)
    gaps.append(("PARA", last, first_seen))


def _initial_spells(log, batches, stamp):
    """A first-add date can establish a starting point, never a re-entry."""
    previous = None
    for ts in sorted(batches):
        for symbol, (_, first) in batches[ts].items():
            history = log[symbol]
            if not history or (first < min(history) and not history[min(history)]):
                if previous is not None and first <= utc_date(previous) and symbol not in batches[previous]:
                    raise ValueError(f"{symbol}: first addition {first} contradicts snapshot {previous}")
                history[first] = True
        previous = ts
    # A later re-entry can hide an inferred start that an older batch rules out.
    for symbol, history in log.items():
        first = min(history)
        if not history[first] and any(ts < stamp and utc_date(ts) < first and symbol not in batch
                                      for ts, batch in batches.items()):
            raise ValueError(f"{symbol}: inferred membership contradicts an earlier snapshot")


def _load_observed_companies(con, batches):
    observed = {}
    for stamp, batch in batches.items():
        day = utc_date(stamp)
        for symbol, (cik, _) in batch.items():
            if cik and observed.setdefault((symbol, day), cik) != cik:
                raise ValueError(f"{symbol}: conflicting snapshot CIKs on {day}")
    con.execute("CREATE TABLE observed_companies(symbol VARCHAR, seen DATE, company VARCHAR)")
    if observed:
        symbols, days = zip(*observed)
        con.execute("INSERT INTO observed_companies SELECT UNNEST(?), UNNEST(?), UNNEST(?)",
                    [symbols, days, [f"cik:{cik}" for cik in observed.values()]])


def load_membership(con, changes, snapshots):
    """Freeze the survivor set and construct one dated history per symbol."""
    batches, snapshot_errors = _snapshot_batches(snapshots)
    log, event_errors, paramount = _change_log(changes)
    stamp = max(batches)
    current = batches[stamp]
    gaps = []
    if paramount:
        _paramount_transition(log, batches, gaps)
    gaps.extend(_snapshot_transitions(log, batches))
    con.execute("CREATE TABLE current_sp500 AS SELECT UNNEST(?) AS symbol", [sorted(current)])
    con.execute("CREATE TABLE membership_source AS SELECT ? AS fetched_at, ? AS members,"
                " ? AS first_add_epoch_mismatches, ? AS event_epoch_mismatches",
                [stamp, len(current), snapshot_errors, event_errors])
    con.execute("CREATE TABLE changes(symbol VARCHAR, changed DATE, added BOOLEAN)")
    con.executemany("INSERT INTO changes VALUES (?, ?, ?)",
                    [(s, d, a) for s, history in log.items() for d, a in history.items()])
    _load_observed_companies(con, batches)
    con.execute("CREATE TABLE uncertain_switches(symbol VARCHAR, last_seen DATE, next_seen DATE)")
    if gaps:
        con.executemany("INSERT INTO uncertain_switches VALUES (?, ?, ?)", gaps)
    reconstructed, _ = _members_at(con, utc_date(stamp))
    mismatch = reconstructed ^ current.keys()
    if mismatch:
        raise ValueError(f"{sorted(mismatch)}: change log contradicts latest snapshot")
    return sorted(log), paramount


class StrictReads:
    """Keep row limits from silently cutting off a membership or pricing read."""

    def __init__(self, client):
        self.client = client

    def query(self, sql, **kwargs):
        return self.client.query(sql, **{**kwargs, "strict": True, "memory_mb": 16384, "threads": 6})


def fetch_data(client, rebalance_dates, verbose=False, lag=None):
    """Fetch S&P 500 constituent + financial data into DuckDB."""
    lag = lag if lag is not None else LagRule(LAG_RULES)
    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='4GB'")

    client = StrictReads(client)
    changes = client.query("""
        SELECT symbol, removedTicker, addedSecurity, removedSecurity, dateAdded, dateAddedEpoch
        FROM historical_sp500_constituent
    """, verbose=verbose)
    snapshots = client.query("""
        SELECT symbol, cik, dateFirstAdded, dateFirstAddedEpoch, fetchedAtEpoch
        FROM sp500_constituent_history
    """, verbose=verbose)
    symbols, paramount = load_membership(con, changes, snapshots)
    sp500_sym_filter = f"symbol IN ({_sql_list(symbols)})"
    profiles = client.query(f"SELECT DISTINCT symbol, cik FROM profile WHERE {sp500_sym_filter}",
                            verbose=verbose)
    if not profiles:
        raise ValueError("No company profiles")
    identities = {}
    for row in profiles:
        symbol, cik = row["symbol"], _cik(row["cik"])
        if cik and identities.setdefault(symbol, cik) != cik:
            raise ValueError(f"{symbol}: conflicting profile CIKs")
    # Parabolic reused PARA in August 2026. Its CIK cannot describe
    # the Paramount Global security in this study's historical window.
    if paramount and identities.get("PARA") == "1826011":
        del identities["PARA"]
    con.execute("CREATE TABLE companies(symbol VARCHAR PRIMARY KEY, company VARCHAR)")
    con.executemany("INSERT INTO companies VALUES (?, ?)",
                    [(s, f"cik:{identities[s]}" if s in identities else f"symbol:{s}") for s in symbols])
    print(f"    -> {len(symbols)} historical and current symbols")

    # 4. Financial ratios (P/E)
    print("  Fetching financial ratios (P/E)...")
    ratios_sql = f"""
        SELECT symbol, "priceToEarningsRatio", "dateEpoch" as filing_epoch
        FROM financial_ratios
        WHERE period = 'FY'
          AND {sp500_sym_filter}
    """
    count = query_parquet(client, ratios_sql, con, "ratios_cache", verbose=verbose, timeout=600)
    if not count:
        raise ValueError("No FY ratios")
    print(f"    -> {count:,} P/E rows")

    # 5. Key metrics (market cap)
    print("  Fetching key metrics (market cap)...")
    metrics_sql = f"""
        SELECT symbol, "marketCap", "dateEpoch" as filing_epoch
        FROM key_metrics
        WHERE period = 'FY'
          AND "marketCap" IS NOT NULL
          AND {sp500_sym_filter}
    """
    count = query_parquet(client, metrics_sql, con, "metrics_cache", verbose=verbose, timeout=600)
    if not count:
        raise ValueError("No FY market caps")
    print(f"    -> {count:,} market cap rows")
    lag.load(client, con, None, ["ratios_cache", "metrics_cache"], sp500_sym_filter, verbose=verbose)
    profile_symbols = {row["symbol"] for row in profiles}
    exchange_symbols = {s for s, in con.execute("SELECT symbol FROM lag_line").fetchall()}
    if profile_symbols != exchange_symbols:
        raise ValueError(f"Inconsistent profile and exchange coverage for {sorted(profile_symbols ^ exchange_symbols)}")

    # The vendor sometimes uses its first later quote to price earlier earnings.
    # This guard requires coverage by the fiscal year end, not just at a rebalance.
    first_sql = f"""
        SELECT symbol, MIN(EPOCH(CAST(date AS DATE))) AS first_epoch
        FROM stock_eod
        WHERE {sp500_sym_filter} AND isfinite(adjClose) AND adjClose > 0
        GROUP BY symbol
    """
    if not query_parquet(client, first_sql, con, "first_price", verbose=verbose):
        raise ValueError("No price history")

    print("  Fetching prices...")
    date_conditions = []
    for d in rebalance_dates:
        end = d + timedelta(days=11)  # +1 for offset_days=1 (MOC execution)
        date_conditions.append(
            f"(date >= '{d.isoformat()}' AND date <= '{end.isoformat()}')"
        )
    date_filter = " OR ".join(date_conditions)

    price_sql = f"""
        SELECT symbol, "dateEpoch" as trade_epoch, "adjClose"
        FROM stock_eod
        WHERE ({date_filter})
          AND (
            symbol = 'SPY'
            OR {sp500_sym_filter}
          )
    """
    count = query_parquet(client, price_sql, con, "prices_cache", verbose=verbose, timeout=600)
    if not count:
        raise ValueError("No rebalance prices")
    con.execute("CREATE INDEX IF NOT EXISTS idx_prices ON prices_cache(symbol, trade_epoch)")
    remove_price_oscillations(con, verbose=verbose)
    print(f"    -> {count:,} price rows")

    return con


def _members_at(con, target_date):
    unknown = con.execute("SELECT symbol FROM uncertain_switches WHERE last_seen < ? AND ? < next_seen",
                          [target_date, target_date]).fetchall()
    if unknown:
        raise ValueError(f"Unresolved ticker switch on {target_date}: {unknown}")
    # Before the first known event, only a first removal implies membership.
    rows = con.execute("""
        SELECT symbol, changed > $1 AS inferred
        FROM changes
        QUALIFY ROW_NUMBER() OVER (
            PARTITION BY symbol ORDER BY (changed <= $1) DESC, ABS(changed - $1) ASC
        ) = 1 AND added = (changed <= $1)
    """, [target_date]).fetchall()
    return {s for s, _ in rows}, sum(inferred for _, inferred in rows)


def reconstruct_sp500_at_date(con, target_date):
    """Return historical member symbols on the selection date."""
    return _members_at(con, target_date)[0]


def _companies_at(con, target_date):
    """Prefer the most recent identifier observed in this membership spell.

    A current profile is only a fallback. It can't identify a prior spell
    before a re-entry or contradict a known issuer in the same spell.
    """
    return dict(con.execute("""
        WITH spells AS (
            SELECT symbol, MIN(changed) AS first_event,
                   MAX(changed) FILTER (WHERE added) AS last_start,
                   MAX(changed) FILTER (WHERE changed <= $1) AS boundary,
                   ARG_MAX(added, changed) FILTER (WHERE changed <= $1) AS active
            FROM changes GROUP BY symbol
        )
        SELECT c.symbol, COALESCE(
            ARG_MAX(o.company, o.seen) FILTER (WHERE s.active AND o.seen <= $1),
            CASE WHEN (s.last_start > s.first_event AND s.last_start > $1)
                       OR BOOL_OR(o.company <> c.company)
                 THEN 'symbol:' || c.symbol ELSE c.company END)
        FROM companies c
        LEFT JOIN spells s USING (symbol)
        LEFT JOIN observed_companies o ON o.symbol = c.symbol AND o.seen >= COALESCE(s.boundary, s.first_event)
        GROUP BY c.symbol, c.company, s.last_start, s.first_event
    """, [target_date]).fetchall())


def screen_low_pe(con, target_date, universe_symbols, companies=None):
    """Screen for low P/E stocks within a given universe.

    Reads each FY row from the day lag rule lr-3-listed makes it readable.
    Returns list of (symbol, pe_ratio, market_cap) sorted by P/E ascending.
    """
    if not universe_symbols:
        return []

    target_epoch = utc_epoch(target_date)

    if companies is None:
        companies = _companies_at(con, target_date)
    symbols = sorted(companies.keys() & universe_symbols)
    con.execute("CREATE OR REPLACE TEMP TABLE _screen_universe AS "
                "SELECT UNNEST(?) AS symbol, UNNEST(?) AS company",
                [symbols, [companies[s] for s in symbols]])

    rows = con.execute(f"""
        WITH latest_pe AS (
            SELECT r.symbol, u.company, r.priceToEarningsRatio AS pe,
                   r.filing_epoch,
                   ROW_NUMBER() OVER (
                       PARTITION BY r.symbol ORDER BY r.filing_epoch DESC, r.priceToEarningsRatio DESC NULLS LAST
                   ) AS rn
            FROM ratios_cache r
            JOIN _screen_universe u ON r.symbol = u.symbol
            WHERE r.avail_epoch <= ?
        ),
        latest_mcap AS (
            SELECT m.symbol, m.marketCap,
                   ROW_NUMBER() OVER (
                       PARTITION BY m.symbol ORDER BY m.filing_epoch DESC, m.marketCap DESC NULLS LAST
                   ) AS rn
            FROM metrics_cache m
            JOIN _screen_universe u ON m.symbol = u.symbol
            WHERE m.avail_epoch <= ?
        )
        SELECT p.symbol, p.pe, COALESCE(c.marketCap, 1e9) AS mcap
        FROM latest_pe p
        JOIN first_price d ON d.symbol = p.symbol AND d.first_epoch <= p.filing_epoch
        LEFT JOIN latest_mcap c ON p.symbol = c.symbol AND c.rn = 1
        WHERE p.rn = 1
          AND p.pe > {PE_MIN}
          AND p.pe < {PE_MAX}
        QUALIFY ROW_NUMBER() OVER (PARTITION BY p.company ORDER BY p.pe ASC, p.symbol ASC) = 1
        ORDER BY p.pe ASC, p.symbol ASC
        LIMIT {TOP_N}
    """, [target_epoch, target_epoch]).fetchall()

    con.execute("DROP TABLE IF EXISTS _screen_universe")
    return [(r[0], r[1], r[2]) for r in rows]


def get_price(con, symbol, target_date, offset_days=1):
    """Get adjusted close offset_days after target_date.

    offset_days=1: next-day close (MOC execution, default)
    offset_days=0: same-day close (legacy)
    """
    start = target_date + timedelta(days=offset_days)
    target_epoch = utc_epoch(start)
    end_epoch = utc_epoch(start + timedelta(days=10))
    row = con.execute("""
        SELECT adjClose FROM prices_cache
        WHERE symbol = ? AND trade_epoch >= ? AND trade_epoch <= ?
        ORDER BY trade_epoch ASC, adjClose DESC NULLS LAST LIMIT 1
    """, [symbol, target_epoch, end_epoch]).fetchone()
    return row[0] if row else None


def _portfolio(stocks, entry_prices, exit_prices, companies, use_costs):
    """Keep the exact ordered rows that contribute to the equal-weight return."""
    rows = [(s, entry_prices.get(s), exit_prices.get(s), cap or 1e9) for s, _, cap in stocks]
    clean, _ = filter_returns(rows)
    holdings = []
    for symbol, gross, cap in clean:
        net = apply_costs(gross, tiered_cost(cap)) if use_costs else gross
        holdings.append({"symbol": symbol, "company": companies[symbol], "net_return": net})

    included = {r["symbol"] for r in holdings}
    unusable, missing, rejected = [], [], []
    for symbol, entry, exit_price, _ in rows:
        if not entry_usable(entry, 1.0):
            unusable.append(symbol)
        elif exit_price is None:
            missing.append(symbol)
        elif symbol not in included:
            rejected.append(symbol)

    book = {"screened": len(rows), "entered": len(rows) - len(unusable),
            "unusable_entry": unusable, "missing_exit": missing,
            "rejected_return": rejected, "holdings": holdings}
    mean = sum(r["net_return"] for r in holdings) / len(holdings) if holdings else 0.0
    return mean, book


def run_backtest(con, rebalance_dates, use_costs=True, verbose=False, offset_days=1,
                 ltp=None, exit_method="drop"):
    """Run the biased vs unbiased backtest."""
    print(f"Phase 2: Running backtest "
          f"({rebalance_dates[0].year}-{rebalance_dates[-1].year})...")

    # Get current S&P 500 members (biased universe - same for all dates)
    current_members = set(
        r[0] for r in con.execute("SELECT symbol FROM current_sp500").fetchall()
    )
    print(f"  Current S&P 500: {len(current_members)} members (biased universe)")

    periods = []

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]

        # Reconstruct point-in-time S&P 500 (unbiased)
        pit_members, inferred = _members_at(con, entry_date)

        # Screen both universes
        companies = _companies_at(con, entry_date)
        biased_stocks = screen_low_pe(con, entry_date, current_members, companies)
        unbiased_stocks = screen_low_pe(con, entry_date, pit_members, companies)

        # Price the union once: ONE LTP fill per period serves both tracks (this topic has no cash guard).
        syms = list(dict.fromkeys(s[0] for s in biased_stocks + unbiased_stocks))
        eps = {s: get_price(con, s, entry_date, offset_days=offset_days) for s in syms}
        xps = {s: get_price(con, s, exit_date, offset_days=offset_days) for s in syms}
        # min_entry_price=1.0 is filter_returns' default floor, which the book below uses.
        ltp_fill = (ltp.fill(syms, eps, xps, entry_date, exit_date, offset_days=offset_days,
                             min_entry_price=1.0) if ltp else {})
        xps_ltp = {**xps, **ltp_fill}
        xmap = xps_ltp if exit_method == "ltp" else xps

        # SPY benchmark
        spy_ep = get_price(con, "SPY", entry_date, offset_days=offset_days)
        spy_xp = get_price(con, "SPY", exit_date, offset_days=offset_days)
        spy_ret = ((spy_xp - spy_ep) / spy_ep
                   if spy_ep and spy_xp and spy_ep > 0 else None)

        # The legacy field counts screen differences, including unpriced
        # selections. It doesn't establish a loss or even a holding.
        only_historical = ({companies[s] for s, _, _ in unbiased_stocks}
                           - {companies[s] for s, _, _ in biased_stocks})
        period = {
            "year": entry_date.year,
            "quarter": (entry_date.month - 1) // 3 + 1,
            "entry": entry_date.isoformat(),
            "exit": exit_date.isoformat(),
            "spy_return": spy_ret,
            "pit_member_count": len(pit_members),
            "pit_inferred": inferred,
            "survivorship_victims": len(only_historical),
        }
        methods = [("", xmap)]
        if exit_method == "both":
            methods.append(("_ltp", xps_ltp))
        for name, stocks in (("biased", biased_stocks), ("unbiased", unbiased_stocks)):
            for suffix, prices in methods:
                mean, book = _portfolio(stocks, eps, prices, companies, use_costs)
                period[f"{name}_book{suffix}"] = book
                period[f"{name}_return{suffix}"] = mean
                period[f"{name}_count{suffix}"] = len(book["holdings"])
        periods.append(period)
        if ltp:
            # The union fill counts a name once: attribute missing/filled to each track.
            audit = {}
            for name, stocks in (("biased", biased_stocks), ("unbiased", unbiased_stocks)):
                miss = [s[0] for s in stocks if xps[s[0]] is None and entry_usable(eps[s[0]], 1.0)]
                audit[name] = {"missing": len(miss), "filled": [s for s in miss if s in ltp_fill]}
            periods[-1]["ltp_audit"] = audit

        if verbose:
            spy_pct = spy_ret * 100 if spy_ret else 0
            print(f"  {entry_date}: "
                  f"B={period['biased_return']*100:+.1f}% ({period['biased_count']}), "
                  f"U={period['unbiased_return']*100:+.1f}% ({period['unbiased_count']}), "
                  f"SPY={spy_pct:+.1f}%, "
                  f"PIT={len(pit_members)}, historical screen only={len(only_historical)}")

    print(f"Phase 2 complete: {len(periods)} periods.\n")
    return periods


def build_output(periods):
    """Build output dict with metrics and analysis."""
    valid = [p for p in periods if p["spy_return"] is not None]
    n = len(valid)
    if n < 2:
        return {"error": "Need at least two priced benchmark periods"}

    periods_per_year = 4  # quarterly

    biased_rets = [p["biased_return"] for p in valid]
    unbiased_rets = [p["unbiased_return"] for p in valid]
    spy_rets = [p["spy_return"] for p in valid]

    def rnd(v, d=3):
        return round(v, d) if v is not None else None

    results = {}
    for name, rets in [("biased", biased_rets),
                        ("unbiased", unbiased_rets),
                        ("spy", spy_rets)]:
        m = _compute_metrics(rets, spy_rets, periods_per_year,
                              risk_free_rate=RISK_FREE_RATE)
        pm = m["portfolio"]

        results[name] = {
            "cagr": round(pm["cagr"] * 100, 2),
            "total_return": round(pm["total_return"] * 100, 2),
            "volatility": round(pm["annualized_volatility"] * 100, 2),
            "sharpe": rnd(pm["sharpe_ratio"]),
            "sortino": rnd(pm["sortino_ratio"]),
            "calmar": rnd(pm["calmar_ratio"]),
            "max_drawdown": round(pm["max_drawdown"] * 100, 1),
            "var_95": round(pm["var_95"] * 100, 1) if pm["var_95"] is not None else None,
        }

        if name in ("biased", "unbiased"):
            c = m["comparison"]
            results[f"{name}_vs_spy"] = {
                "excess_cagr": round(c["excess_cagr"] * 100, 2),
                "information_ratio": rnd(c["information_ratio"]),
                "up_capture": (round(c["up_capture"] * 100, 1)
                               if c["up_capture"] is not None else None),
                "down_capture": (round(c["down_capture"] * 100, 1)
                                 if c["down_capture"] is not None else None),
                "beta": rnd(c["beta"]),
                "alpha": (round(c["alpha"] * 100, 2)
                          if c["alpha"] is not None else None),
            }

    # Survivorship bias gap
    bias_gap = {
        "cagr_gap": round(
            results["biased"]["cagr"] - results["unbiased"]["cagr"], 2
        ),
        "sharpe_gap": rnd(
            (results["biased"]["sharpe"] or 0)
            - (results["unbiased"]["sharpe"] or 0)
        ),
        "drawdown_gap": round(
            results["biased"]["max_drawdown"]
            - results["unbiased"]["max_drawdown"], 1
        ),
        "volatility_gap": round(
            results["biased"]["volatility"]
            - results["unbiased"]["volatility"], 2
        ),
    }

    # Decade breakdown
    decades = {}
    for p in valid:
        yr = p["year"]
        if yr < 2005:
            d = "2000-04"
        elif yr < 2010:
            d = "2005-09"
        elif yr < 2015:
            d = "2010-14"
        elif yr < 2020:
            d = "2015-19"
        else:
            d = "2020-25"

        if d not in decades:
            decades[d] = {"biased": [], "unbiased": [], "spy": []}
        decades[d]["biased"].append(p["biased_return"])
        decades[d]["unbiased"].append(p["unbiased_return"])
        decades[d]["spy"].append(p["spy_return"])

    decade_results = []
    for d in ["2000-04", "2005-09", "2010-14", "2015-19", "2020-25"]:
        if d in decades:
            b_avg = sum(decades[d]["biased"]) / len(decades[d]["biased"]) * 100
            u_avg = sum(decades[d]["unbiased"]) / len(decades[d]["unbiased"]) * 100
            spy_avg = sum(decades[d]["spy"]) / len(decades[d]["spy"]) * 100
            decade_results.append({
                "period": d,
                "biased": round(b_avg, 1),
                "unbiased": round(u_avg, 1),
                "gap": round(b_avg - u_avg, 1),
                "spy": round(spy_avg, 1),
            })

    # Stock count stats
    avg_biased = sum(p["biased_count"] for p in valid) / n
    avg_unbiased = sum(p["unbiased_count"] for p in valid) / n
    avg_pit = sum(p["pit_member_count"] for p in valid) / n
    avg_victims = sum(p["survivorship_victims"] for p in valid) / n

    output = {
        "strategy": "S&P 500 Survivorship Bias Analysis",
        "signal": f"Low P/E screen (0 < P/E < {PE_MAX}), top {TOP_N} by lowest P/E",
        "period": f"{valid[0]['entry']} to {valid[-1]['exit']} ({n} quarters)",
        "rebalancing": "quarterly (Jan/Apr/Jul/Oct)",
        "weighting": "equal weight",
        "transaction_costs": "0.1-0.5% per trade (size-tiered)",
        "portfolios": {
            "biased": results["biased"],
            "unbiased": results["unbiased"],
            "spy": results["spy"],
        },
        "survivorship_bias": bias_gap,
        "biased_vs_spy": results.get("biased_vs_spy"),
        "unbiased_vs_spy": results.get("unbiased_vs_spy"),
        "avg_counts": {
            "biased_portfolio": round(avg_biased, 0),
            "unbiased_portfolio": round(avg_unbiased, 0),
            "pit_sp500_members": round(avg_pit, 0),
            "survivorship_victims_per_period": round(avg_victims, 1),
        },
        "decade_breakdown": decade_results,
        "quarterly_returns": [
            {
                "year": p["year"],
                "quarter": p["quarter"],
                "entry": p["entry"],
                "exit": p["exit"],
                "biased": round(p["biased_return"] * 100, 2),
                "unbiased": round(p["unbiased_return"] * 100, 2),
                "spy": round(p["spy_return"] * 100, 2),
                "biased_count": p["biased_count"],
                "unbiased_count": p["unbiased_count"],
                "pit_members": p["pit_member_count"],
                "pit_inferred": p["pit_inferred"],
                "historical_screen_only": p["survivorship_victims"],
                "biased_book": p["biased_book"],
                "unbiased_book": p["unbiased_book"],
                **{k: v for k, v in p.items() if k.endswith("_book_ltp")},
            }
            for p in valid
        ],
    }

    return output


def print_summary(m):
    """Print formatted results."""
    if "error" in m:
        print(f"\nERROR: {m['error']}")
        return

    p = m["portfolios"]
    bias = m["survivorship_bias"]

    print("\n" + "=" * 85)
    print("S&P 500 SURVIVORSHIP BIAS ANALYSIS")
    print("=" * 85)
    print(f"Period: {m['period']}")
    print(f"Signal: {m['signal']}")
    print(f"Rebalancing: {m['rebalancing']}")
    print(f"Costs: {m['transaction_costs']}")

    counts = m["avg_counts"]
    print(f"Avg portfolio: Biased={counts['biased_portfolio']:.0f}, "
          f"Unbiased={counts['unbiased_portfolio']:.0f}")
    print(f"Avg PIT S&P 500 members: {counts['pit_sp500_members']:.0f}")
    print(f"Avg companies only in the historical screen per period: "
          f"{counts['survivorship_victims_per_period']:.1f}")
    print("-" * 85)

    header = (f"{'Portfolio':<20} {'CAGR':>8} {'Vol':>8} {'Sharpe':>8} "
              f"{'Sortino':>8} {'Calmar':>8} {'MaxDD':>8}")
    print(header)
    print("-" * 85)

    for name, label in [("biased", "Biased (current)"),
                        ("unbiased", "Unbiased (PIT)"),
                        ("spy", "S&P 500 (SPY)")]:
        d = p[name]
        sh = f"{d['sharpe']:.3f}" if d['sharpe'] is not None else "N/A"
        so = f"{d['sortino']:.3f}" if d['sortino'] is not None else "N/A"
        ca = f"{d['calmar']:.3f}" if d['calmar'] is not None else "N/A"
        print(f"{label:<20} {d['cagr']:>7.1f}% {d['volatility']:>7.1f}% "
              f"{sh:>8} {so:>8} {ca:>8} {d['max_drawdown']:>7.1f}%")

    print(f"\nSURVIVORSHIP BIAS GAP:")
    print(f"  CAGR gap:       {bias['cagr_gap']:+.2f}%")
    print(f"  Sharpe gap:     {bias['sharpe_gap']:+.3f}")
    print(f"  MaxDD gap:      {bias['drawdown_gap']:+.1f}%")
    print(f"  Volatility gap: {bias['volatility_gap']:+.2f}%")

    for label, key in [("Biased vs SPY", "biased_vs_spy"),
                       ("Unbiased vs SPY", "unbiased_vs_spy")]:
        vs = m.get(key)
        if vs:
            print(f"\n{label}:")
            print(f"  Excess CAGR: {vs['excess_cagr']:+.2f}%")
            if vs.get('beta') is not None:
                print(f"  Beta: {vs['beta']:.3f}  |  "
                      f"Alpha: {vs['alpha']:+.2f}%")
            for direction in ("Up", "Down"):
                capture = vs.get(direction.lower() + "_capture")
                value = f"{capture:.1f}%" if capture is not None else "N/A"
                print(f"  {direction} Capture: {value}")

    if m.get("decade_breakdown"):
        print(f"\n{'Period':<12} {'Biased':>10} {'Unbiased':>10} "
              f"{'Gap':>10} {'SPY':>10}")
        print("-" * 55)
        for d in m["decade_breakdown"]:
            print(f"{d['period']:<12} {d['biased']:>9.1f}% "
                  f"{d['unbiased']:>9.1f}% "
                  f"{d['gap']:>+9.1f}% {d['spy']:>9.1f}%")

    print("=" * 85)


def save_output(path, output, expected_periods):
    """Replace the old file only after a complete run serializes successfully."""
    if "error" in output or len(output["quarterly_returns"]) != expected_periods:
        raise ValueError("Incomplete study, preserving previous results")
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=directory, delete=False) as staged:
        try:
            json.dump(output, staged, indent=2, allow_nan=False)
            staged.close()
            os.replace(staged.name, path)
        finally:
            if os.path.exists(staged.name):
                os.remove(staged.name)


def main():
    parser = argparse.ArgumentParser(
        description="S&P 500 Survivorship Bias Backtest"
    )
    parser.add_argument("--output", help="Save JSON results to file")
    parser.add_argument("--verbose", "-v", action="store_true")
    parser.add_argument("--no-costs", action="store_true",
                        help="Disable transaction costs")
    parser.add_argument("--no-next-day", action="store_true",
                        help="Use same-day close instead of next-day (legacy mode)")
    parser.add_argument("--api-key", help="CR API key")
    parser.add_argument("--base-url", help="Override API base URL")
    add_exit_method_arg(parser)
    args = parser.parse_args()

    offset_days = 0 if args.no_next_day else 1
    exec_model = "next-day close (MOC)" if offset_days == 1 else "same-day close (legacy)"

    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)

    print("\n" + "=" * 75)
    print("S&P 500 SURVIVORSHIP BIAS BACKTEST")
    print("=" * 75)
    print(f"  Signal: Low P/E (0 < P/E < {PE_MAX}), top {TOP_N}")
    print(f"  Rebalancing: Quarterly, {START_YEAR}-{END_YEAR}")
    print(f"  Costs: {'size-tiered' if not args.no_costs else 'none'}")
    print(f"  Filing lag: rule {LAG_RULES['version']}")
    print(f"  Execution: {exec_model}")
    print("=" * 75)

    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = generate_rebalance_dates(
        START_YEAR, END_YEAR, "quarterly"
    )
    t0 = time.time()
    lag = LagRule(LAG_RULES)
    con = fetch_data(cr, rebalance_dates, verbose=args.verbose, lag=lag)
    fetch_time = time.time() - t0
    print(f"\nData fetched in {fetch_time:.0f}s")

    t1 = time.time()
    use_costs = not args.no_costs
    ltp = LtpExits(StrictReads(cr), con, verbose=args.verbose) if args.exit_method != "drop" else None
    periods = run_backtest(con, rebalance_dates, use_costs=use_costs,
                            verbose=args.verbose, offset_days=offset_days,
                            ltp=ltp, exit_method=args.exit_method)
    bt_time = time.time() - t1

    output = build_output(periods)
    source = con.execute("SELECT * FROM membership_source")
    output["membership"] = dict(zip([c[0] for c in source.description], source.fetchone()))
    output.update({"lag_rule": lag.block()})
    if args.no_costs:
        output["transaction_costs"] = "none"
    print_summary(output)
    if ltp and "error" not in output:
        # Top-level block = point-in-time (unbiased) book; the biased book rides under biased_track.
        valid = [p for p in periods if p["spy_return"] is not None]  # same list build_output uses
        if args.exit_method == "both":
            print("\nExit methods: unbiased (point-in-time) track first, then biased")
        block = ltp.results_block(args.exit_method, valid, 4, RISK_FREE_RATE, key="unbiased_return")
        if args.exit_method == "both":
            sub = ltp.results_block("both", valid, 4, RISK_FREE_RATE, key="biased_return")
            block["biased_track"] = {"drop_portfolio": sub["drop_portfolio"], "ltp_portfolio": sub["ltp_portfolio"]}
            block["cagr_gap"] = {m: round(sub[f"{m}_portfolio"]["cagr"] - block[f"{m}_portfolio"]["cagr"], 2)
                                 for m in ("drop", "ltp")}
        for t in ("biased", "unbiased"):
            block[f"{t}_track_missing"] = sum(p["ltp_audit"][t]["missing"] for p in periods)
            block[f"{t}_track_filled"] = sum(len(p["ltp_audit"][t]["filled"]) for p in periods)
        output.update({"exit_method": args.exit_method, "ltp": block, "period_ltp_audit": [
            {"year": p["year"], "quarter": p["quarter"], **p["ltp_audit"],
             **{k: v for k, v in p.items() if k.endswith(("_count_ltp", "_return_ltp"))}} for p in periods]})

    total_time = time.time() - t0
    print(f"\nTotal time: {total_time:.0f}s "
          f"(fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

    if args.output:
        save_output(args.output, output, len(rebalance_dates) - 1)
        print(f"Results saved to {args.output}")

    con.close()


if __name__ == "__main__":
    main()
