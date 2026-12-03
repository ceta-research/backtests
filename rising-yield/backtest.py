#!/usr/bin/env python3
"""
Rising Dividend Yield Backtest

Annual rebalancing (July), equal weight, companies whose dividend yield rose over three fiscal years, driven by
dividend growth (not price decline).

Signal: each company's latest FY financial_ratios row readable on the rebalance date (lag rule lr-1) and at most
        MAX_FILING_AGE_DAYS old, and the two fiscal years before it, each the latest row 300 to 430 days before the
        one after it in the same reportedCurrency (data_utils.prior_fy_sql). A line with no such row is not ranked
        (prior_year_guard in the results counts it, per hop).
        The three dividendYield values rise strictly and the oldest is positive; the current dividendPerShare is
        above the year before's.
        Quality: ROE > 10% (the latest FY key_metrics row, same lag and age), payout 0 to 75% on the current row.
        Yield rule (yield_guard in the results): each of the three rows passes data_utils.yield_rule_sql (a yield
        over 25%, or a cross-currency row whose yield disagrees with dividends paid over cap, drops the line); under
        YIELD_REACH "b" a same-currency row outside SAME_CCY_BAND drops it too, and under "c" a row on YIELD_HAND does.
        Rank: the two-year yield rise (current minus FY-2), then symbol; one line per security, top 30.
Universe: ordinary shares only (data_utils universe rules ur-5, METHODOLOGY.md): preferreds, notes, units, funds,
        US ADRs, US trusts and LPs, JPX REITs and the hand list's lines are out before the screen; on SAO a company
        holds one line; a line whose earlier history copies another line's enters on its first own day (line_starts),
        and a lookback_clip line's FY rows before that day leave too, except CLIP_ROWS_KEPT's direct listings, whose
        receipts paid the same dividend per share; a line whose later rows are not its listing's leaves after its last
        own day (line_ends). MCap > exchange threshold (check M's cap_used on the latest readable FY key_metrics row).
        Price > $1.
Portfolio: Equal weight top 30. Cash if < 10 qualify.
Rebalancing: Annual (July), from 2000 to the latest close (METHODOLOGY.md, "Run Window").
Costs: costs.tiered_cost on each booked name's cap_used, its USD tiers converted at the leg's costs.get_fx_per_usd,
        charged on the trades each rebalance makes (costs.TradeWalk). cost_model in the results records it.
Data checks dc-3 (traded bars, NVDR twins, market-cap check at the floor, the reviewed hand list); no return cap.

Academic reference:
  Campbell, J.Y. & Shiller, R.J. (1988) "The Dividend-Price Ratio and
  Expectations of Future Dividends and Discount Factors", RFS 1(3): 195-228.
  Cochrane, J.H. (2008) "The Dog That Did Not Bark: A Defense of Return
  Predictability", RFS 21(4): 1533-1575.

Usage:
    python3 rising-yield/backtest.py                           # US default, to the latest close
    python3 rising-yield/backtest.py --preset india --end-date YYYY-MM-DD --full-holdings --output rising-yield/results/returns_NSE.json
    python3 rising-yield/backtest.py --global --end-date YYYY-MM-DD --full-holdings --output results/ry_global.json
    python3 rising-yield/backtest.py --preset us --no-costs --verbose

    # --end-year YYYY ends the grid in that year with no partial period. A results file needs --full-holdings:
    # gate 15 of scripts/verify_floor_guard.py recomputes its rows from the lists.
    # Other flags: --data-checks on|uncapped (default on), --exit-method drop|ltp|both
"""

import argparse
import duckdb
import hashlib
import json
import os
import sys
import time
from datetime import date, timedelta
from functools import partial

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cr_client import CetaResearch
from data_utils import (query_parquet, get_prices, RunWindow, with_partial_year, filter_returns,
                        entry_buyable, entry_usable, LtpExits, add_exit_method_arg,
                        get_local_benchmark, get_benchmark_return, LOCAL_INDEX_BENCHMARKS,
                        remove_price_oscillations, utc_epoch,
                        campaign_listing_condition, campaign_listing_label, isin_dedup_sql, load_isin_map,
                        DATA_CHECKS_V3, DataChecks, clean_price_cache, mark_nvdr_twins, load_cap_check,
                        load_splits, empty_cap_check, cap_used_sql, CAP_FAIL_TEST,
                        UniverseRules, load_universe, LagRule, LAG_RULES_V1, UNIVERSE_RULES_V5, without_lines_sql,
                        RowGuard, guarded_sql, prior_fy_sql, PRIOR_GUARD_REASONS, load_paid_cache, load_line_ccy,
                        YIELD_INPUT_CTES, yield_row_sql, yield_drop, YIELD_RULES)
from metrics import (compute_metrics, format_metrics,
                     period_accounting)
from costs import tiered_cost, TradeWalk, get_fx_per_usd
from cli_utils import (add_common_args, add_end_date_arg, resolve_exchanges, print_header,
                       get_risk_free_rate, get_mktcap_threshold)

# --- Signal parameters ---
CONSECUTIVE_YEARS = 3      # the current FY row and the two before it, each yield above the one before
ROE_MIN = 0.10             # Return on equity minimum
PAYOUT_MAX = 0.75          # Payout ratio cap
PAYOUT_MIN = 0.0           # Exclude negative payout
MAX_STOCKS = 30
MIN_STOCKS = 10
DEFAULT_FREQUENCY = "annual"
DEFAULT_REBALANCE_MONTHS = [7]  # July
MIN_ENTRY_PRICE = 1.0      # Skip penny stocks
MAX_FILING_AGE_DAYS = 540  # a company whose latest readable FY row ends earlier drops out
PRIOR_FY_MIN_DAYS = 300    # FY-1 ends 300 to 430 days before the current row, FY-2 as far before FY-1
PRIOR_FY_MAX_DAYS = 430
# The yield rule's reach: "a" (data_utils.yield_rule_sql on all three rows), "b" (a, plus same-currency rows outside
# SAME_CCY_BAND), "c" (a, plus the rows on YIELD_HAND).
YIELD_REACH = "c"
SAME_CCY_BAND = (0.5, 2.0)
HAND_KINDS = ("scale", "class_cap")
# Reviewed rows the 25% ceiling can't see: (symbol, FY period end, found_in leg, kind, the vendor dividendYield and
# raw key_metrics marketCap it was sourced on, evidence). A listed row drops its line at every rebalance that reads it
# as one of its three rows, on its own leg only.
YIELD_HAND = ()
HAND_TOLERANCE = 0.005     # an entry whose row is gone or moved more than 0.5% is hand_stale
# lookback_clip lines whose earlier bars were the same company's depositary receipts, before its direct listing: their
# FY rows are the company's own and stay (AU, AZN and TTE kept one dividend-per-share basis; JHX and TEVA paid none)
CLIP_ROWS_KEPT = ("AU", "JHX", "TTE", "AZN", "TEVA")
DATA_CHECKS = DATA_CHECKS_V3
UNIVERSE_RULES = UNIVERSE_RULES_V5
LAG_RULES = LAG_RULES_V1


def _before_start_sql(starts):
    """starts: {symbol: first own day}. A condition on an FY row (symbol, filing_epoch): it ends before its line's
    first own day."""
    whens = " ".join("WHEN '{}' THEN {}".format(s.replace("'", "''"), utc_epoch(date.fromisoformat(d)))
                     for s, d in sorted(starts.items()))
    return f"filing_epoch < CASE symbol {whens} END"


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False, mktcap_min=None, dc=None, ur=None,
                       win=None, lag=None):
    """Fetch the FY rows, dividends paid and prices into DuckDB.

    Populates tables:
        universe(symbol VARCHAR): ordinary lines only; line_ccy (each line's trading currency)
        ratios_cache(symbol, dividendYield, dividendPerShare, dividendPayoutRatio, reportedCurrency, filing_epoch,
            period, avail_epoch): every FY row, paying or not (a NULL or zero-yield year breaks a rising run)
        metrics_cache(symbol, returnOnEquity, marketCap, filing_epoch, period, avail_epoch)
        paid_cache (data_utils.load_paid_cache: each FY row's dividends paid, for the yield rule)
        prices_cache(symbol, trade_epoch, adjClose, close, volume)
        cap_check (empty unless dc is on), and with dc on: splits, prices_dropped

    dc: a data_utils.DataChecks; when on, the fetch runs checks T, N and M (mktcap_min is the floor).
    ur: a data_utils.UniverseRules (UNIVERSE_RULES), which records the lines the ordinary-shares rule removes.
    win: the leg's data_utils.RunWindow; its fetch_end cuts the price windows at the run's end date.
    lag: a data_utils.LagRule (LAG_RULES), which dates each FY row's availability day (avail_epoch).
    Returns DuckDB connection or None.
    """
    checks = dc is not None and dc.on
    ur = ur if ur is not None else UniverseRules(UNIVERSE_RULES)
    lag = lag if lag is not None else LagRule(LAG_RULES)
    lag.days(exchanges)   # refuses, before any query, a leg lr-1 gives no one count
    win = win if win is not None else RunWindow.typed()
    # Campaign listing rule; sym_filter_sql carries it into every fetch.
    listing_cond = campaign_listing_condition(exchanges)
    listing_and = f" AND {listing_cond}" if listing_cond else ""
    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        exchange_where = f"WHERE exchange IN ({ex_filter}){listing_and}"
    else:
        exchange_where = ""
    if listing_cond:
        print(f"  Listing filter: {listing_cond}")

    con = duckdb.connect(":memory:")
    con.execute("SET memory_limit='4GB'")

    # 1. Universe: ordinary shares only (the CASE names why a line is not one; those lines stay out)
    kept = load_universe(client, con, exchange_where, ur, UNIVERSE_RULES, extra_cols=("currency",), verbose=verbose)
    if kept is None:
        return None
    load_line_ccy(con, kept)   # the yield rule's trading currency

    if exchanges:
        sym_filter_sql = f"symbol IN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({ex_filter}){listing_and})"
    else:
        sym_filter_sql = "1=1"
    # symbol -> ISIN (+ live, home-currency flags) for screen_stocks' same-security dedup, every leg.
    load_isin_map(client, con, exchanges, sym_filter_sql, verbose=verbose)
    if checks:   # check N: SET NVDR lines share their ordinary line's security key
        dc.record_twins_linked(mark_nvdr_twins(con))
    ur.mark_twins(con)   # an SAO preferred or unit line stands in for an unpriced ordinary line

    # 2. Financial ratios: every FY row, paying or not
    print("  Fetching financial ratios (dividend yield, DPS, payout)...")
    count = query_parquet(client, f"""
        SELECT symbol, dividendYield, dividendPerShare, dividendPayoutRatio, reportedCurrency,
               dateEpoch AS filing_epoch, period
        FROM financial_ratios
        WHERE period = 'FY'
          AND {sym_filter_sql}
    """, con, "ratios_cache", verbose=verbose, limit=2000000, timeout=600)
    print(f"    -> {count} rows")
    if count == 0 or not con.execute("SELECT COUNT(*) FROM ratios_cache WHERE dividendYield > 0").fetchone()[0]:
        print("  No dividend yield data. Skipping.")
        con.close()
        return None

    # 3. Key metrics (ROE, market cap)
    print("  Fetching key metrics (ROE, market cap)...")
    count = query_parquet(client, f"""
        SELECT symbol, returnOnEquity, marketCap, dateEpoch AS filing_epoch, period
        FROM key_metrics
        WHERE period = 'FY'
          AND marketCap IS NOT NULL
          AND {sym_filter_sql}
    """, con, "metrics_cache", verbose=verbose)
    print(f"    -> {count} rows")
    cut = {s: ur.starts[s][0] for s in ur.clips if s not in CLIP_ROWS_KEPT}
    if cut:   # a lookback_clip line's FY rows before its first own day are another instrument's
        for t in ("ratios_cache", "metrics_cache"):
            con.execute(f"DELETE FROM {t} WHERE {_before_start_sql(cut)}")
    lag.load(client, con, exchanges, ["ratios_cache", "metrics_cache"], sym_filter_sql, verbose=verbose)

    # 4. FY dividends paid, for the yield rule
    print("  Fetching dividends paid (cash flow statement)...")
    print(f"    -> {load_paid_cache(client, con, sym_filter_sql, verbose=verbose)} rows")

    # Check M (the floor reads cap_used) and the splits check F flags; cap_check stays empty when off.
    if checks:
        print("  Fetching market-cap check inputs and splits...")
        dc.record_cap(load_cap_check(client, con, sym_filter_sql, mktcap_min, dc.cfg, verbose=verbose))
        load_splits(client, con, sym_filter_sql, verbose=verbose)
    else:
        empty_cap_check(con)

    # 5. Prices (at rebalance dates)
    print("  Fetching prices...")
    date_conditions = []
    for d in rebalance_dates:
        end = win.fetch_end(d, 11)  # covers get_prices' [d+1, d+11] with offset_days=1
        date_conditions.append(f"(date >= '{d.isoformat()}' AND date <= '{end.isoformat()}')")
    date_filter = " OR ".join(date_conditions)

    bench_symbols = {"'SPY'"}
    if exchanges:
        for ex in exchanges:
            sym = LOCAL_INDEX_BENCHMARKS.get(ex)
            if sym:
                bench_symbols.add(f"'{sym}'")
    bench_list = ", ".join(bench_symbols)

    count = query_parquet(client, f"""
        SELECT symbol, dateEpoch as trade_epoch, adjClose, close, volume
        FROM stock_eod
        WHERE ({date_filter})
          AND (
            symbol IN ({bench_list})
            OR symbol IN (
                SELECT DISTINCT symbol FROM financial_ratios
                WHERE period = 'FY' AND dividendYield > 0
                {f"AND {sym_filter_sql}" if sym_filter_sql != "1=1" else ""}
            )
          )
    """, con, "prices_cache", verbose=verbose, limit=5000000, timeout=600, memory_mb=4096, threads=2)
    if not count:   # no bar yet (screen.py before the day's bars): query_parquet's placeholder has none of the columns
        con.execute("DROP TABLE prices_cache")
        con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE,"
                    " volume DOUBLE)")
    con.execute("CREATE INDEX idx_prices_sym_epoch ON prices_cache(symbol, trade_epoch)")
    if checks:   # check T: closed days, zero-volume and flat lines, non-positive prices, sibling-class gaps
        dc.record_clean(clean_price_cache(con, bench_symbols, rebalance_dates, dc.cfg, siblings="cap_inputs"))
    remove_price_oscillations(con, verbose=verbose)
    print(f"    -> {count} price rows")

    return con


HOP_REASONS = tuple(f"{r}_fy{h}" for h in (1, 2) for r in PRIOR_GUARD_REASONS)


class TrajectoryGuard(RowGuard):
    """One leg's prior-year record: per rebalance date, the screen's candidates left unranked because FY-1 or FY-2
    has no row that pairs (screen inputs only: equal in drop, ltp and both)."""

    RULE = (f"the current row is the latest FY financial_ratios row readable on the rebalance date (lag rule lr-1) "
            f"and ending at most {MAX_FILING_AGE_DAYS} days before it; FY-1 is the latest row ending "
            f"{PRIOR_FY_MIN_DAYS} to {PRIOR_FY_MAX_DAYS} days before the current row, and FY-2 the latest ending as "
            "far before FY-1, each in the current row's reportedCurrency (NULL matches NULL); a line with no FY-1 or "
            "no FY-2 is not ranked: currency_switch when the window holds rows only in another currency, "
            "no_prior_in_window when it holds none, suffixed _fy1 or _fy2 for the hop (FY-2 is read only when FY-1 "
            "pairs); counted per line before the security dedup, over the lines in the universe that pass the ROE, "
            "payout and market-cap tests")

    def __init__(self):
        super().__init__(self.RULE, HOP_REASONS)


YIELD_GUARD_REASONS = ("above_ceiling", "cross_currency", "unverifiable", "same_currency") + HAND_KINDS


class YieldGuard(RowGuard):
    """One leg's yield rule (YIELD_REACH and its YIELD_HAND entries) and its record: per rebalance date, the lines
    the rule leaves unranked, each counted once under the first failing row's reason (current, FY-1, FY-2), and every
    failing row (screen inputs only: equal in drop, ltp and both). leg: the leg's universe name (an entry's found_in)."""

    RULE = (f"each of the current, FY-1 and FY-2 rows: {YIELD_RULES['rule']}; under reach b, also a row whose "
            "trading and reporting currencies match, with dividends paid and a positive cap, whose vendor yield over "
            "|paid| / marketCap falls outside same_currency_band (same_currency); under reach c, also a row on the "
            "leg's hand list (its kind); counted per line under its first failing row's reason, over the ranked "
            "candidates before the security dedup and the top-N cut")

    def __init__(self, leg=None, reach=None, hand=None):
        reach = YIELD_REACH if reach is None else reach
        hand = YIELD_HAND if hand is None else hand
        if reach not in ("a", "b", "c"):
            raise ValueError(f"YIELD_REACH must be a, b or c, not {reach!r}")
        super().__init__(self.RULE, YIELD_GUARD_REASONS)
        self.leg, self.reach, self.drops, self.stale = leg, reach, [], []
        mine = sorted(e for e in hand if e[2] == leg)
        self.hand = [{"symbol": s, "fy": fy, "found_in": leg_, "kind": k, "vendor_yield": v, "raw_cap": c,
                      "evidence": ev} for s, fy, leg_, k, v, c, ev in mine]
        bad = [e for e in self.hand if e["kind"] not in HAND_KINDS]
        if bad:
            raise ValueError(f"YIELD_HAND kinds must be in {HAND_KINDS}: {bad}")

    def band(self):
        return SAME_CCY_BAND if self.reach == "b" else None

    def hand_sql(self, symbol, epoch):
        """A CASE naming the kind of a listed row (symbol and epoch as SQL), else NULL; NULL off reach c."""
        whens = [f"WHEN {symbol} = '{e['symbol']}' AND {epoch} = {utc_epoch(date.fromisoformat(e['fy']))} "
                 f"THEN '{e['kind']}'" for e in self.hand] if self.reach == "c" else []
        return f"(CASE {' '.join(whens)} END)" if whens else "CAST(NULL AS VARCHAR)"

    def check_hand(self, con):
        """hand_stale: each entry whose FY row is gone, or whose vendor yield or raw cap moved more than
        HAND_TOLERANCE from what it was sourced on."""
        self.stale = []
        for e in self.hand:
            fe = utc_epoch(date.fromisoformat(e["fy"]))
            got = con.execute("SELECT MAX(r.dividendYield), (SELECT MAX(marketCap) FROM metrics_cache m WHERE "
                              "m.symbol = ? AND m.filing_epoch = ?) FROM ratios_cache r WHERE r.symbol = ? AND "
                              "r.filing_epoch = ?", [e["symbol"], fe, e["symbol"], fe]).fetchone()
            off = lambda x, want: x is None or abs(x / want - 1) > HAND_TOLERANCE
            if off(got[0], e["vendor_yield"]) or off(got[1], e["raw_cap"]):
                self.stale.append({"symbol": e["symbol"], "fy": e["fy"], "vendor_yield": got[0],
                                   "raw_cap": got[1]})

    def record(self, con, sql, params, target_date):
        """sql: the candidates the rule leaves unranked (guarded_sql's "IS NOT NULL" over yield_guard)."""
        rows = con.execute(f"SELECT * FROM ({sql}) _y ORDER BY symbol", params).fetchall()
        cols = [c[0] for c in con.description]
        rows = [dict(zip(cols, r)) for r in rows]
        super().record([(r["symbol"], r["yield_guard"]) for r in rows], target_date)
        day = target_date.isoformat()
        self.drops = [d for d in self.drops if d["rebalance_date"] != day]
        for r in rows:
            for i in range(CONSECUTIVE_YEARS):
                if r[f"why{i}"] is not None:
                    self.drops.append(yield_drop(target_date, r["symbol"], r[f"why{i}"], r[f"e{i}"], r[f"y{i}"],
                                                 r[f"paid{i}"], r[f"cap{i}"], r["trade_ccy"], r[f"rc{i}"]))

    def block(self):
        hand_json = json.dumps(self.hand, sort_keys=True)
        return {**super().block(), "reach": self.reach, "ceiling": YIELD_RULES["ceiling"],
                "agree": YIELD_RULES["agree"], "subunits": YIELD_RULES["subunits"],
                "same_currency_band": list(SAME_CCY_BAND) if self.reach == "b" else None,
                "hand": self.hand, "hand_sha256": hashlib.sha256(hand_json.encode()).hexdigest(),
                "hand_stale": self.stale,
                "drops": sorted(self.drops, key=lambda d: (d["rebalance_date"], d["symbol"], d["fy"]))}


# The candidates both hops pair ("IS NULL") or leave unranked ("IS NOT NULL"), and those the yield rule keeps or drops.
_paired = partial(guarded_sql, "prior_guard")
_clean = partial(guarded_sql, "yield_guard")


def _candidates_sql(cap_test, events=False, yields=None):
    """The screen's candidates in `universe`: each line's current FY row and the two before it, with prior_guard
    (TrajectoryGuard.RULE's reason; NULL when both hops pair), the rising and DPS tests on the paired ones, and
    yield_guard (YieldGuard.RULE's first failing reason; NULL when kept).

    The current ratios row and the key_metrics row are the latest readable on the rebalance date (avail_epoch <= the
    first and third `?`, data_utils.LagRule) and ending on or after the second and fourth (MAX_FILING_AGE_DAYS).
    The floor reads cap_used (check M); cap_test is the floor clause ("km.cap_used > ?", or CAP_FAIL_TEST for M's
    events, which also read km_epoch and raw_cap). The candidates carry cap_used as marketCap, so the cost tier reads
    it. The yield rule reads each row's own dividends paid and raw key_metrics cap (YIELD_INPUT_CTES)."""
    yields = yields if yields is not None else YieldGuard()
    extra = ", km.filing_epoch AS km_epoch, km.marketCap AS raw_cap" if events else ""
    order = "dividendYield DESC NULLS LAST, dividendPerShare DESC NULLS LAST, dividendPayoutRatio DESC NULLS LAST"
    hop = partial(prior_fy_sql, "ratios_cache", cols=("dividendYield", "dividendPerShare", "reportedCurrency"),
                  order=order, min_days=PRIOR_FY_MIN_DAYS, max_days=PRIOR_FY_MAX_DAYS)
    rows = [("c0", "c0.filing_epoch"), ("h1", "h1.prior_epoch"), ("h2", "h2.prior_epoch")]
    parts = [yield_row_sql(str(i), "c0.symbol", e, f"{t}.dividendYield", f"{t}.reportedCurrency",
                           same_band=yields.band()) for i, (t, e) in enumerate(rows)]
    whys = [f"COALESCE({rule}, {yields.hand_sql('c0.symbol', e)})" for (_, _, rule), (_, e) in zip(parts, rows)]
    cols = ",\n            ".join(
        f"{e} AS e{i}, {t}.dividendYield AS y{i}, cf{i}.paid AS paid{i}, mc{i}.marketCap AS cap{i}, {rc} AS rc{i}, "
        f"{why} AS why{i}" for i, ((t, e), (_, rc, _), why) in enumerate(zip(rows, parts, whys)))
    joins = "\n        ".join(j for j, _, _ in parts)
    return f"""
        WITH c0 AS (
            SELECT symbol, dividendYield, dividendPerShare, dividendPayoutRatio, reportedCurrency, filing_epoch
            FROM ratios_cache
            WHERE avail_epoch <= ? AND filing_epoch >= ?
            QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, {order}) = 1
        ),
        h1 AS ({hop("SELECT symbol, filing_epoch AS curr_epoch, reportedCurrency AS curr_ccy FROM c0")}),
        h2 AS ({hop("SELECT symbol, prior_epoch AS curr_epoch, reportedCurrency AS curr_ccy FROM h1 "
                    "WHERE prior_guard IS NULL")}),
        km AS (
            SELECT m.symbol, m.returnOnEquity, m.marketCap, m.filing_epoch,
                {cap_used_sql()} AS cap_used,
                ROW_NUMBER() OVER (PARTITION BY m.symbol ORDER BY m.filing_epoch DESC, m.marketCap DESC NULLS LAST,
                    m.returnOnEquity DESC NULLS LAST) AS rn
            FROM metrics_cache m
            LEFT JOIN cap_check cc ON cc.symbol = m.symbol AND cc.filing_epoch = m.filing_epoch
            WHERE m.avail_epoch <= ? AND m.filing_epoch >= ?
        ),
        {YIELD_INPUT_CTES}
        SELECT c0.symbol, km.cap_used AS marketCap, c0.dividendYield - h2.dividendYield AS yield_change_2yr,
            CASE WHEN h1.prior_guard IS NOT NULL THEN h1.prior_guard || '_fy1'
                 WHEN h2.prior_guard IS NOT NULL THEN h2.prior_guard || '_fy2' END AS prior_guard,
            lc.currency AS trade_ccy,
            {cols},
            COALESCE({", ".join(f"why{i}" for i in range(CONSECUTIVE_YEARS))}) AS yield_guard{extra}
        FROM c0
        JOIN km ON km.symbol = c0.symbol AND km.rn = 1
        JOIN h1 ON h1.symbol = c0.symbol
        LEFT JOIN h2 ON h2.symbol = c0.symbol
        {joins}
        LEFT JOIN line_ccy lc ON lc.symbol = c0.symbol
        WHERE c0.symbol IN (SELECT symbol FROM universe)
          AND km.returnOnEquity > ?
          AND c0.dividendPayoutRatio >= ? AND c0.dividendPayoutRatio <= ?
          AND {cap_test}
          AND (h1.prior_guard IS NOT NULL OR h2.prior_guard IS NOT NULL
               OR (c0.dividendYield > h1.dividendYield AND h1.dividendYield > h2.dividendYield
                   AND h2.dividendYield > 0
                   AND c0.dividendPerShare > h1.dividendPerShare))
    """


def screen_stocks(con, target_date, mktcap_min, offset_days=1, dc=None, ur=None, guard=None, yields=None,
                  verbose=False):
    """Screen for rising dividend yield stocks (_candidates_sql), the top MAX_STOCKS by the two-year yield rise after
    both hops pair, the yield rule and the security dedup.

    dc (data_utils.DataChecks): when on, NVDR twins share a security (check N); it also records the screen's twin
    and market-cap events. The universe rules' class twins share a security in every mode, so an SAO company holds
    one line. ur: the leg's data_utils.UniverseRules (its removals act at the fetch, its line_starts and line_ends
    here; it records the class twins each screen picks). guard (TrajectoryGuard) records the unpaired candidates;
    yields (YieldGuard, the leg's reach and hand list: a fresh one when None) runs the yield rule and records it.
    Returns list of (symbol, market_cap, yield_change_2yr), the market cap being cap_used.
    """
    yields = yields if yields is not None else YieldGuard()
    cutoff_epoch = utc_epoch(target_date)
    earliest_epoch = utc_epoch(target_date - timedelta(days=MAX_FILING_AGE_DAYS))
    late = ur.not_started(target_date) if ur is not None else []
    gone = ur.ended(target_date) if ur is not None else []
    left_out = late + gone
    sql = partial(_candidates_sql, yields=yields)
    candidates = without_lines_sql(sql("km.cap_used > ?"), left_out)
    paired = _paired(candidates)
    pool = _clean(paired)
    params = [cutoff_epoch, earliest_epoch,   # c0
              cutoff_epoch, earliest_epoch,   # km
              ROE_MIN, PAYOUT_MIN, PAYOUT_MAX, mktcap_min]
    # One row per security BEFORE the top-N cut, so a collapsed twin, an unpaired line or a dropped one frees its slot.
    rows = con.execute(f"""
        SELECT symbol, marketCap, yield_change_2yr
        FROM ({isin_dedup_sql(pool, target_date, offset_days, MIN_ENTRY_PRICE,
                              twin_key=(dc is not None and dc.on) or bool(UNIVERSE_RULES.get("class_twins")))})
        ORDER BY yield_change_2yr DESC, symbol
        LIMIT ?
    """, params + [MAX_STOCKS]).fetchall()

    picked = [(r[0], r[1], r[2]) for r in rows]
    if ur is not None:
        ur.stand_ins([s for s, _, _ in picked], target_date)
    if guard is not None:
        guard.record(con.execute(f"SELECT DISTINCT symbol, prior_guard FROM ({_paired(candidates, 'IS NOT NULL')})",
                                 params).fetchall(), target_date)
    yields.record(con, _clean(paired, "IS NOT NULL"), params, target_date)
    if dc is not None:
        dc.twins(con, pool, params, target_date, offset_days, MIN_ENTRY_PRICE, [s for s, _, _ in picked])
        dc.caps(con, _clean(_paired(without_lines_sql(sql(CAP_FAIL_TEST, events=True), left_out))),
                params + [mktcap_min], target_date, mktcap_min)
    if verbose and picked:
        print(f"    Selected: {len(picked)} (2y yield rise {picked[-1][2]:.4f} to {picked[0][2]:.4f})")
    return picked


def run_backtest(con, rebalance_dates, mktcap_min, use_costs=True, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", ltp=None, ur=None, guard=None, yields=None, win=None,
                 fx=1.0, exit_method="drop", dc=None):
    """Run Rising Yield backtest. Returns list of period result dicts.

    dc: the leg's data_utils.DataChecks. Without one, no check runs (the "uncapped" mode); either way there is no
    return cap. ur, guard, yields: the leg's data_utils.UniverseRules, TrajectoryGuard and YieldGuard, passed to the
    screen. win: the leg's data_utils.RunWindow (its grid made rebalance_dates): the partial exit is priced at the
    close on the end date (the caller marks the rows: RunWindow.mark). fx: the leg's costs.get_fx_per_usd, which
    converts the USD cost tiers; each booked name's tier is its cap_used's, recorded as cost_rate in holdings_full.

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

        portfolio = screen_stocks(con, entry_date, mktcap_min, offset_days=offset_days, dc=dc, ur=ur, guard=guard,
                                  yields=yields, verbose=verbose)

        bench_return = get_benchmark_return(
            con, benchmark_symbol, entry_date, exit_date, offset_days=offset_days, exit_offset_days=x_off)

        if len(portfolio) < MIN_STOCKS:
            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": bench_return,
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

        symbol_data = [(sym, entry_prices.get(sym), exit_prices.get(sym), mcaps.get(sym))
                       for sym in symbols]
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

        # The cash rule is re-checked on the names buyable at entry, not on len(clean): filter_returns also drops a
        # name for a missing EXIT price, which is not knowable on the rebalance date.
        buyable = entry_buyable(symbol_data, min_entry_price=MIN_ENTRY_PRICE)
        if buyable < MIN_STOCKS:
            # window bars only: T's bar events, no book to flag
            dc.prices(con, entry_date, exit_date, symbol_data, offset_days, MIN_ENTRY_PRICE, held=False,
                      exit_offset_days=x_off)
            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": bench_return,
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
        # window bars only (never the LTP fills): T's bar events, L and F's flags
        dc.prices(con, entry_date, exit_date, symbol_data, offset_days, MIN_ENTRY_PRICE, held=True,
                  exit_offset_days=x_off)

        results.append({
            "rebalance_date": entry_date.isoformat(),
            "exit_date": exit_date.isoformat(),
            "portfolio_return": round(port_return, 6),
            "spy_return": round(bench_return, 6) if bench_return is not None else None,
            "stocks_held": len(returns),
            "screened": len(portfolio),
            "entry_buyable": buyable,
            "entry_unpriced": unpriced,
            "min_stocks": MIN_STOCKS,
            **dc.row(entry_date, screened=True, priced=True),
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
            excess = ""
            if bench_return is not None:
                excess = f"  ex={((port_return - bench_return) * 100):+.1f}%{note}"
            print(f"    {entry_date}: {len(returns)} stocks, port={port_return * 100:.1f}%{note}, "
                  f"bench={bench_return * 100 if bench_return else 0:.1f}%{excess}")

    walk.apply()
    return results


def build_output(metrics, annual, valid, results, universe_name, frequency, periods_per_year,
                 cash_periods, avg_stocks):
    """Build JSON output in standard format."""
    p = metrics["portfolio"]
    b = metrics["benchmark"]
    c = metrics["comparison"]

    def pct(v):
        return round(v * 100, 2) if v is not None else None

    def rnd(v, d=3):
        return round(v, d) if v is not None else None

    def fmt(s):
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
        # B006: n_periods, total_rebalances, cash_periods, invested_periods and the window-provenance block.
        # `executed` is every rebalance the strategy ran; `valid` is the benchmark-priced subset metrics use.
        # No key below may re-declare one of these -- gate 8 enforces that.
        **period_accounting(
            [r for r in results if r["portfolio_return"] is not None],
            valid, cash_periods, universe_name=universe_name),
        "years": round(len(valid) / periods_per_year, 1),
        "frequency": frequency,
        "avg_stocks_when_invested": round(avg_stocks, 1),
        "period_data": results,
        "portfolio": fmt(p),
        "spy": fmt(b),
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
    guard, yields = TrajectoryGuard(), YieldGuard(universe_name)
    lag = LagRule(LAG_RULES)
    fx = get_fx_per_usd(exchanges)   # local currency per USD: the cost tiers' breakpoints in the leg's currency
    mktcap_threshold = get_mktcap_threshold(exchanges)

    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)
    exec_model = "next-day close (MOC)" if offset_days == 1 else "same-day close"

    signal_desc = (f"Rising yield {CONSECUTIVE_YEARS}y + DPS growth, ROE>{ROE_MIN*100:.0f}%, "
                   f"Payout<{PAYOUT_MAX*100:.0f}%, yield rule reach {YIELD_REACH}, "
                   f"MCap>{mktcap_threshold/1e9:.0f}B local")
    print_header("RISING DIVIDEND YIELD BACKTEST", universe_name, exchanges, signal_desc)
    print(f"  Frequency: {frequency}, Costs: {f'size-tiered (tiers x{fx:g} local/USD)' if use_costs else 'none'}")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    print("=" * 65)

    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = win.grid(2000, frequency, months=DEFAULT_REBALANCE_MONTHS, offset_days=offset_days)
    t0 = time.time()
    con = fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=verbose,
                             mktcap_min=mktcap_threshold, dc=dc, ur=ur, win=win, lag=lag)
    if con is None:
        print("No data available. Skipping.")
        return None
    yields.check_hand(con)
    fetch_time = time.time() - t0
    print(f"\nData fetched in {fetch_time:.0f}s")

    print(f"\nPhase 2: Running {frequency} backtest ({rebalance_dates[0]} to {rebalance_dates[-1]})...")
    t1 = time.time()
    # LTP reads remote stock_eod: check T's rules clean a fill on the remote path only.
    ltp = (LtpExits(cr, con, verbose=verbose, traded_only=dc.on, end_date=win.end_date, cfg=dc.cfg)
           if exit_method != "drop" else None)
    results = run_backtest(con, rebalance_dates, mktcap_threshold,
                           use_costs=use_costs, verbose=verbose,
                           offset_days=offset_days, benchmark_symbol=benchmark_symbol,
                           ltp=ltp, ur=ur, guard=guard, yields=yields, win=win, fx=fx, exit_method=exit_method, dc=dc)
    win.mark(results)
    bt_time = time.time() - t1
    print(f"Backtest completed in {bt_time:.0f}s")
    print(f"  {dc.summary()}")
    ub, gb, yb = ur.block(), guard.block(), yields.block()
    print(f"  Universe rules: {ub['ordinary_shares']['removed_count']} lines not ordinary shares "
          f"{ub['ordinary_shares']['by_reason']}; prior-year guard: {gb['dropped']} unranked {gb['by_reason']}; "
          f"yield rule ({yb['reach']}): {yb['dropped']} dropped {yb['by_reason']}")
    if yb["hand_stale"]:
        print(f"  WARNING: hand_stale yield entries {yb['hand_stale']}")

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
    print(format_metrics(metrics, "Rising Yield", benchmark_name))
    ltp_block = (ltp.results_block(exit_method, valid, periods_per_year, risk_free_rate, fractions=fractions)
                 if ltp else None)
    if ltp_block:
        dc.annotate_ltp(con, ltp, ltp_block)   # F's flags on the fills, inside the ltp block

    # B006: count over `executed` (every rebalance the strategy actually ran), not `valid`.
    executed = [r for r in results if r["portfolio_return"] is not None]
    cash_periods = sum(1 for r in executed if r["stocks_held"] == 0)
    invested = [r["stocks_held"] for r in executed if r["stocks_held"] > 0]
    avg_stocks = sum(invested) / len(invested) if invested else 0
    print(f"\n  Cash periods: {cash_periods} / {len(executed)}")
    print(f"  Avg stocks (invested): {avg_stocks:.1f}")

    annual, partial_year = win.annual(valid, periods_per_year)
    if annual:
        bench_label = benchmark_name[:10]
        print(f"\n  {'Year':<8} {'RisingYld':>10} {bench_label:>10} {'Excess':>10}")
        print("  " + "-" * 40)
        for ar in with_partial_year(annual, partial_year):
            print(f"  {ar['year']:<8} {ar['portfolio']*100:>9.1f}% {ar['benchmark']*100:>9.1f}% "
                  f"{ar['excess']*100:>+9.1f}%")

    total_time = time.time() - t0
    print(f"\n  Total time: {total_time:.0f}s (fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

    output = build_output(metrics, annual, valid, results, universe_name,
                          frequency, periods_per_year, cash_periods, avg_stocks)
    output.update({**win.fields(con, benchmark_symbol, valid, periods_per_year, partial_year, offset_days),
                   "listing_filter": campaign_listing_label(exchanges), "isin_dedup": True})
    output["data_checks"] = dc.block()   # window bars and the screen only: equal in drop, ltp and both
    output.update({
        "universe_rules": ub,            # the fetch's removals and the screen's stand-ins: equal in drop, ltp and both
        "prior_year_guard": gb,          # the screen only: equal in drop, ltp and both
        "yield_guard": yb,               # the screen only: equal in drop, ltp and both
        "lag_rule": lag.block(),         # the screen's FY reads: equal in drop, ltp and both
        "cost_model": {"function": "costs.tiered_cost", "fx_per_usd": fx, "turnover": "trades"} if use_costs else None,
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


PRESETS = [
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
    ("singapore", ["SES"]),
    ("brazil", ["SAO"]),
    ("thailand", ["SET"]),
]


def main():
    parser = argparse.ArgumentParser(description="Rising Dividend Yield multi-exchange backtest")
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
        result = run_backtest_cloud("rising-yield", args_str=" ".join(cloud_args),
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

    if exchanges is None and universe_name in ("Global", "GLOBAL"):
        print("=" * 65)
        print("  GLOBAL MODE: Running all exchange presets")
        print("=" * 65)

        all_results = {}
        cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
        # one end date for every leg: the latest day every leg traded, or the pin
        win = RunWindow.from_args(args, cr, {"_".join(ex): ex for _, ex in PRESETS})

        for preset_name, preset_exchanges in PRESETS:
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

        if args.output:
            with open(args.output, "w") as f:
                json.dump(all_results, f, indent=2)
            print(f"\n\nExchange comparison saved to {args.output}")

        print(f"\n\n{'=' * 80}")
        print("EXCHANGE COMPARISON SUMMARY")
        print(f"{'=' * 80}")
        print(f"{'Exchange':<20} {'CAGR':>8} {'Excess':>8} {'Sharpe':>8} "
              f"{'MaxDD':>8} {'Cash%':>8} {'AvgStk':>8}")
        print("-" * 80)
        for uni, r in sorted(all_results.items(),
                              key=lambda x: (x[1].get("portfolio") or {}).get("cagr") or -999,
                              reverse=True):
            if "error" in r or not r.get("portfolio"):
                print(f"{uni:<20} {'ERROR / NO DATA':>40}")
                continue
            p = r.get("portfolio", {})
            c = r.get("comparison", {})
            # B006: cash over every rebalance the strategy ran (total_rebalances), not n_periods.
            tr = r.get("total_rebalances", r.get("n_periods", 0))
            cp = r.get("cash_periods", 0)
            cash_pct = round(cp * 100 / tr, 0) if tr > 0 else 0
            if r.get("window_truncated"):
                print(f"  {uni}: MEASURED {r.get('window_label')}")
            cagr, excess = p.get("cagr"), c.get("excess_cagr")
            sharpe, maxdd, avg = p.get("sharpe_ratio"), p.get("max_drawdown"), r.get("avg_stocks_when_invested")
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
