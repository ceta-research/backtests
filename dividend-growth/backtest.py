#!/usr/bin/env python3
"""
Dividend Growth (Aristocrats) Backtest

Annual rebalancing (July), equal weight, top 30 by longest consecutive dividend
increase streak with quality filters.
Fetches data via API, caches in DuckDB, runs locally.

Signal: 5+ consecutive years of annual dividend increases, Payout < 80%, FCF > 0,
        MCap > threshold
Portfolio: Top 30 by streak length DESC, equal weight. Cash if < 10 qualify.
Rebalancing: Annual (July), 2000-2025.

Academic reference: Lintner, J. (1956) "Distribution of Incomes of Corporations
Among Dividends, Retained Earnings, and Taxes", American Economic Review 46(2).

Usage:
    python3 dividend-growth/backtest.py
    python3 dividend-growth/backtest.py --preset india
    python3 dividend-growth/backtest.py --global --output results/exchange_comparison.json --verbose
    python3 dividend-growth/backtest.py --no-costs
"""

import argparse
import duckdb
import json
import math
import os
import statistics
import sys
import time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cr_client import CetaResearch
from data_utils import (query_parquet, get_prices, generate_rebalance_dates, filter_returns,
                        entry_buyable, LtpExits, add_exit_method_arg,
                        get_local_benchmark, get_benchmark_return, LOCAL_INDEX_BENCHMARKS,
                         remove_price_oscillations, utc_epoch,
                        campaign_listing_condition, campaign_listing_label, isin_dedup_sql, load_isin_map)
from metrics import (compute_metrics, compute_annual_returns, format_metrics,
                     period_accounting)
from costs import tiered_cost, apply_costs
from cli_utils import (add_common_args, resolve_exchanges, print_header,
                       get_risk_free_rate, get_mktcap_threshold, EXCHANGE_PRESETS)

# --- Signal parameters ---
MIN_STREAK = 5             # Minimum consecutive years of dividend increases
PAYOUT_MAX = 0.80          # Payout ratio cap
PAYOUT_MIN = 0.0           # Exclude negative payout (negative earnings)
FCF_MIN = 0                # Free cash flow must be positive
MAX_STOCKS = 30
MIN_STOCKS = 10
DEFAULT_FREQUENCY = "annual"
DEFAULT_REBALANCE_MONTHS = [7]  # July (full prior year dividends + financials available)
MAX_SINGLE_RETURN = 2.0    # Cap individual stock returns at 200%
MIN_ENTRY_PRICE = 1.0      # Skip penny stocks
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


def _day(s):
    return date.fromisoformat(str(s)[:10])


def _dedup_splits(splits):
    """[(date, ratio, numerator, denominator)] from splits_calendar's (epoch, numerator, denominator), in date
    order: the same ratio again within SPLIT_DUP_DAYS counts once, on the later calendar date."""
    out = []
    for day, n, d in sorted((datetime.fromtimestamp(e, timezone.utc).date(), n, d) for e, n, d in splits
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
    """({year: (rose, why)}, adj sums, raw sums, raw row counts) for each year whose prior calendar year has a
    row. why: 'rise'; 'adj', the adj sum didn't rise; under rule2, a rise of adj with no raw rise is 'explained'
    by a split (_explaining), else 'factor_only' (a year with no nonzero raw row lets adj decide)."""
    adj, raw, nraw = defaultdict(float), defaultdict(float), defaultdict(int)
    for d, a, x in sorted(rows):
        adj[d.year] += a
        if x > 0:
            raw[d.year] += x
            nraw[d.year] += 1
    out = {}
    for y in sorted(adj):
        if y - 1 not in adj:
            continue
        if not adj[y] > adj[y - 1] * (1 + tol):
            out[y] = (False, "adj")
        elif rule2 and nraw[y] and nraw[y - 1] and not raw[y] > raw[y - 1] * (1 + tol):
            out[y] = (True, "explained") if _explaining(splits_by_year, y) else (False, "factor_only")
        else:
            out[y] = (True, "rise")
    return out, adj, raw, nraw


def streak_years(rows, splits, one_off=(), first_day=None, cross=False):
    """One line's yearly verdicts under the streak rules, and what each rule did.

    rows: (ex-date, adjDividend, dividend); splits: splits_calendar's (epoch, numerator, denominator); one_off: the
    line's ONE_OFF_PAYMENTS entries (ex-date, raw amount, raw kept, kind, source); first_day: a lookback_clip line's
    first own day, its rows before it cut; cross: the line reports in another currency than it lists, so its splits
    are left alone. The rules, in order: exact duplicate rows count once; a rise must beat RISE_TOLERANCE; a listed
    payment keeps only its kept amount in both columns; a split the vendor missed re-bases the rows before it; the
    clip; a factor-only rise counts only where a split that year or the year before explains it.
    Returns years {year: (rose, rose on the vendor's adjDividend, reason)}, rose None for a year the clip cut and
    reason the last rule that changed the vendor's verdict (rounding, one_off, rebased, clipped, factor_only) or
    else rise or adj; sums (the adj sums the verdicts read); rebased (each record's outcome); stale (entries with no
    matching row); explained (year, ratio, split or other); factor_only; spikes (rows off the list at SPIKE_RATIO);
    reverse (years whose raw rose when adj didn't and no split explains it)."""
    rows = sorted({(_day(d), float(a), float(x or 0.0)) for d, a, x in rows if a and a > 0})
    sp = _dedup_splits(splits)
    by_year = defaultdict(list)
    for d, r, n, m in sp:
        if _is_split(r):
            by_year[d.year].append((round(r, 6), "split" if max(n, m) <= ODD_TERM else "other"))
    one, stale = _one_off(rows, one_off)
    reb, rebased = _rebase(one, sp, cross)
    clip = [t for t in reb if first_day is None or str(t[0]) >= first_day]
    vendor = _rises(rows, by_year, 0.0, False)[0]
    final, sums, raw, nraw = _rises(clip, by_year, RISE_TOLERANCE, True)
    stages = [("rounding", _rises(rows, by_year, RISE_TOLERANCE, False)[0]),
              ("one_off", _rises(one, by_year, RISE_TOLERANCE, False)[0]),
              ("rebased", _rises(reb, by_year, RISE_TOLERANCE, False)[0]),
              ("clipped", _rises(clip, by_year, RISE_TOLERANCE, False)[0]), ("factor_only", final)]
    listed = {e[0] for e in one_off}
    return {
        "years": _reasons(vendor, stages), "sums": dict(sums), "rebased": rebased, "stale": stale,
        "explained": [(y, *_explaining(by_year, y)[0]) for y, (_, w) in final.items() if w == "explained"],
        "factor_only": [y for y, (_, w) in final.items() if w == "factor_only"],
        "spikes": [(str(d), a) for d, a in _spikes(rows) if str(d) not in listed],
        "reverse": [y for y, (_, w) in final.items() if w == "adj" and nraw[y] and nraw[y - 1]
                    and raw[y] > raw[y - 1] * (1 + RISE_TOLERANCE) and not _explaining(by_year, y)],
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
    """The rows SPIKE_RATIO times or more the line's largest other row within SPIKE_DAYS."""
    return [(d, a) for d, a, _ in rows
            if a >= SPIKE_RATIO * max([b for e, b, _ in rows if e != d and abs((e - d).days) <= SPIKE_DAYS],
                                      default=math.inf)]


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False):
    """Fetch financial data and dividend calendar, load into DuckDB."""
    # Campaign listing rule; exchange_where, sym_filter_sql and the price fetch carry it.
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

    # 1. Universe
    print("  Fetching exchange membership...")
    profile_sql = f"SELECT DISTINCT symbol, exchange FROM profile {exchange_where}"
    profiles = client.query(profile_sql, verbose=verbose)
    if not profiles:
        print("  No symbols found for these exchanges.")
        return None
    print(f"  Universe: {len(profiles)} symbols")

    sym_values = ",".join(f"('{r['symbol']}')" for r in profiles)
    con.execute(f"CREATE TABLE universe(symbol VARCHAR); INSERT INTO universe VALUES {sym_values}")

    if exchanges:
        sym_filter_sql = f"symbol IN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({ex_filter}){listing_and})"
    else:
        sym_filter_sql = "1=1"
    # symbol -> ISIN (+ live, home-currency flags) for screen_stocks' same-security dedup, every leg.
    load_isin_map(client, con, exchanges, sym_filter_sql, verbose=verbose)

    # 2. Dividend calendar - the core data for this strategy
    print("  Fetching dividend calendar...")
    div_sql = f"""
        SELECT d.symbol, d.date, d.adjDividend
        FROM dividend_calendar d
        WHERE d.adjDividend > 0
          AND d.symbol IN (SELECT DISTINCT symbol FROM profile {exchange_where})
    """
    count = query_parquet(client, div_sql, con, "div_calendar",
                          verbose=verbose, limit=2000000, timeout=600)
    print(f"    -> {count} dividend records")

    if count == 0:
        print("  No dividend data. Skipping.")
        con.close()
        return None

    # Precompute annual dividends
    # Ordered SUM: an unordered double SUM differs in the last bit run to run, and div_yoy compares with a strict >.
    con.execute("""
        CREATE TABLE div_annual AS
        SELECT symbol,
            EXTRACT(YEAR FROM CAST(date AS DATE))::INTEGER AS yr,
            SUM(adjDividend ORDER BY adjDividend) AS total_div
        FROM div_calendar
        GROUP BY symbol, EXTRACT(YEAR FROM CAST(date AS DATE))::INTEGER
    """)

    # Precompute year-over-year changes
    # An increase needs the prior calendar year's row: the first paid year after a no-dividend year is a break.
    con.execute("""
        CREATE TABLE div_yoy AS
        SELECT symbol, yr, total_div,
            LAG(total_div) OVER (PARTITION BY symbol ORDER BY yr) AS prev_div,
            CASE WHEN total_div > LAG(total_div) OVER (PARTITION BY symbol ORDER BY yr)
                  AND LAG(yr) OVER (PARTITION BY symbol ORDER BY yr) = yr - 1
                 THEN 1 ELSE 0 END AS increased
        FROM div_annual
    """)
    # Remove rows without a prior year for comparison
    con.execute("DELETE FROM div_yoy WHERE prev_div IS NULL")

    yoy_count = con.execute("SELECT COUNT(*) FROM div_yoy").fetchone()[0]
    print(f"    -> {yoy_count} year-over-year comparisons")

    # 3. Financial data (for quality filters)
    queries = [
        ("ratios_cache", f"""
            SELECT symbol, dividendPayoutRatio,
                   dateEpoch as filing_epoch, period
            FROM financial_ratios
            WHERE period = 'FY'
              AND {sym_filter_sql}
        """, "financial ratios (payout)"),
        ("metrics_cache", f"""
            SELECT symbol, marketCap,
                   dateEpoch as filing_epoch, period
            FROM key_metrics
            WHERE period = 'FY'
              AND marketCap IS NOT NULL
              AND {sym_filter_sql}
        """, "key metrics (market cap)"),
        ("cashflow_cache", f"""
            SELECT symbol, freeCashFlow,
                   dateEpoch as filing_epoch, period
            FROM cash_flow_statement
            WHERE period = 'FY'
              AND freeCashFlow IS NOT NULL
              AND {sym_filter_sql}
        """, "cash flow (FCF)"),
    ]

    for table_name, sql, label in queries:
        print(f"  Fetching {label}...")
        count = query_parquet(client, sql, con, table_name, verbose=verbose)
        print(f"    -> {count} rows")

    # 4. Prices (at rebalance dates)
    print("  Fetching prices...")
    date_conditions = []
    for d in rebalance_dates:
        end = d + timedelta(days=11)  # covers get_prices' [d+1, d+11] with offset_days=1
        date_conditions.append(f"(date >= '{d.isoformat()}' AND date <= '{end.isoformat()}')")
    date_filter = " OR ".join(date_conditions)

    # Include local benchmark symbols alongside SPY
    bench_symbols = {"'SPY'"}
    if exchanges:
        for ex in exchanges:
            sym = LOCAL_INDEX_BENCHMARKS.get(ex)
            if sym:
                bench_symbols.add(f"'{sym}'")
    bench_list = ", ".join(bench_symbols)

    price_sql = f"""
        SELECT symbol, dateEpoch as trade_epoch, adjClose, volume
        FROM stock_eod
        WHERE ({date_filter})
          AND (
            symbol IN ({bench_list})
            OR symbol IN (
                SELECT DISTINCT symbol FROM dividend_calendar
                WHERE adjDividend > 0
                {f"AND symbol IN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({ex_filter}){listing_and})" if exchanges else ""}
            )
          )
    """
    count = query_parquet(client, price_sql, con, "prices_cache",
                          verbose=verbose, limit=5000000, timeout=600,
                          memory_mb=4096, threads=2)
    con.execute("CREATE INDEX idx_prices_sym_epoch ON prices_cache(symbol, trade_epoch)")
    remove_price_oscillations(con, verbose=verbose)
    print(f"    -> {count} price rows")

    return con


def screen_stocks(con, target_date, mktcap_min, offset_days=1):
    """Screen for dividend growth stocks with quality filters.

    Computes current consecutive dividend increase streak for each symbol
    as of the year before target_date, then applies quality filters.

    Returns list of (symbol, market_cap) tuples sorted by streak length DESC.
    """
    max_year = target_date.year - 1  # Last complete year before rebalance
    cutoff_epoch = utc_epoch(target_date - timedelta(days=45))

    # The run of increase-years must END at max_year (MAX(d.yr) = ?): no dividend or no increase there, no streak.
    candidates = """
        WITH last_break AS (
            SELECT symbol, MAX(yr) AS break_yr
            FROM div_yoy
            WHERE increased = 0 AND yr <= ?
            GROUP BY symbol
        ),
        streak AS (
            SELECT d.symbol, COUNT(*) AS consecutive_years
            FROM div_yoy d
            LEFT JOIN last_break lb ON d.symbol = lb.symbol
            WHERE d.increased = 1
              AND d.yr <= ?
              AND (lb.break_yr IS NULL OR d.yr > lb.break_yr)
            GROUP BY d.symbol
            HAVING COUNT(*) >= ? AND MAX(d.yr) = ?
        ),
        fr AS (
            SELECT symbol, dividendPayoutRatio, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, dividendPayoutRatio DESC NULLS LAST) AS rn
            FROM ratios_cache
            WHERE filing_epoch <= ?
        ),
        km AS (
            SELECT symbol, marketCap, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, marketCap DESC NULLS LAST) AS rn
            FROM metrics_cache
            WHERE filing_epoch <= ?
        ),
        cf AS (
            SELECT symbol, freeCashFlow, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, freeCashFlow DESC NULLS LAST) AS rn
            FROM cashflow_cache
            WHERE filing_epoch <= ?
        )
        SELECT s.symbol, km.marketCap, s.consecutive_years
        FROM streak s
        JOIN fr ON s.symbol = fr.symbol AND fr.rn = 1
        JOIN km ON s.symbol = km.symbol AND km.rn = 1
        JOIN cf ON s.symbol = cf.symbol AND cf.rn = 1
        WHERE (fr.dividendPayoutRatio >= ? AND fr.dividendPayoutRatio <= ?)
          AND cf.freeCashFlow > ?
          AND km.marketCap > ?
    """
    # One row per ISIN BEFORE the top-N cut, so a collapsed twin frees its slot.
    rows = con.execute(f"""
        SELECT symbol, marketCap, consecutive_years
        FROM ({isin_dedup_sql(candidates, target_date, offset_days, MIN_ENTRY_PRICE)})
        ORDER BY consecutive_years DESC, marketCap DESC, symbol
        LIMIT ?
    """, [max_year, max_year, MIN_STREAK, max_year,
          cutoff_epoch, cutoff_epoch, cutoff_epoch,
          PAYOUT_MIN, PAYOUT_MAX, FCF_MIN, mktcap_min, MAX_STOCKS]).fetchall()

    return [(r[0], r[1]) for r in rows]


def run_backtest(con, rebalance_dates, mktcap_min, use_costs=True, verbose=False,
                 offset_days=1, benchmark_symbol="SPY", ltp=None, exit_method="drop"):
    """Run Dividend Growth backtest. Returns list of period result dicts."""
    results = []

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]

        portfolio = screen_stocks(con, entry_date, mktcap_min, offset_days=offset_days)

        if len(portfolio) < MIN_STOCKS:
            bench_return = get_benchmark_return(
                con, benchmark_symbol, entry_date, exit_date, offset_days=offset_days)

            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": bench_return,
                "stocks_held": 0,
                "screened": len(portfolio),
                "entry_buyable": None,
                "min_stocks": MIN_STOCKS,
                "holdings": f"CASH ({len(portfolio)} passed)",
            })
            if verbose:
                print(f"    {entry_date}: {len(portfolio)} passed (< {MIN_STOCKS}), CASH")
            continue

        symbols = [s for s, _ in portfolio]
        mcaps = {s: mc for s, mc in portfolio}

        entry_prices = get_prices(con, symbols, entry_date, offset_days=offset_days)
        exit_prices = get_prices(con, symbols, exit_date, offset_days=offset_days)

        symbol_data = [(sym, entry_prices.get(sym), exit_prices.get(sym), mcaps.get(sym))
                       for sym in symbols]
        # LTP fills only for periods that clear the entry-side cash guard below.
        ltp_fill = (ltp.fill(symbols, entry_prices, exit_prices, entry_date, exit_date,
                             offset_days=offset_days, min_entry_price=MIN_ENTRY_PRICE)
                    if ltp and entry_buyable(symbol_data, min_entry_price=MIN_ENTRY_PRICE) >= MIN_STOCKS else {})
        exit_ltp = {**exit_prices, **ltp_fill}

        def book(xmap, verbose=verbose):
            # symbol_data with the exit slot taken from xmap
            clean, skipped = filter_returns([(sym, ep, xmap.get(sym), mcap) for sym, ep, _, mcap in symbol_data],
                                             min_entry_price=MIN_ENTRY_PRICE,
                                             max_single_return=MAX_SINGLE_RETURN,
                                             verbose=verbose)
            returns = []
            for sym, raw_ret, mcap in clean:
                if use_costs:
                    cost = tiered_cost(mcap)
                    net_ret = apply_costs(raw_ret, cost)
                else:
                    net_ret = raw_ret
                returns.append(net_ret)
            return clean, returns

        clean, returns = book(exit_ltp if exit_method == "ltp" else exit_prices)

        # The cash rule has to be re-checked HERE, not just on the screen count.
        # Screening can pass 30 names while only a handful of them have a usable
        # ENTRY price, and averaging 1-4 survivors reports a single stock's year
        # as a diversified portfolio return.
        #
        # Checked on `buyable`, NOT on len(clean). filter_returns also drops a
        # name for a missing EXIT price and for a realised return over
        # MAX_SINGLE_RETURN, neither of which is knowable on the rebalance date.
        # Deciding cash from those is look-ahead and it flatters: a period the
        # strategy really held and really lost gets rewritten as a flat 0.0%. If
        # the book cleared the floor at entry the strategy ENTERED, so the
        # exit-side survivors are averaged below exactly as they were before this
        # guard existed. That survivor-averaging has its own known weakness; it
        # is pre-existing, logged in DATA_QUALITY_ISSUES.md, and deliberately
        # not changed here.
        buyable = entry_buyable(symbol_data, min_entry_price=MIN_ENTRY_PRICE)
        if buyable < MIN_STOCKS:
            bench_return = get_benchmark_return(
                con, benchmark_symbol, entry_date, exit_date, offset_days=offset_days)

            results.append({
                "rebalance_date": entry_date.isoformat(),
                "exit_date": exit_date.isoformat(),
                "portfolio_return": 0.0,
                "spy_return": bench_return,
                "stocks_held": 0,
                "screened": len(portfolio),
                "entry_buyable": buyable,
                "min_stocks": MIN_STOCKS,
                "holdings": f"CASH ({buyable} buyable at entry of {len(portfolio)} screened)",
            })
            if verbose:
                print(f"    {entry_date}: only {buyable} of {len(portfolio)} screened "
                      f"names were buyable at entry (< {MIN_STOCKS}), CASH")
            continue

        port_return = sum(returns) / len(returns) if returns else 0.0

        bench_return = get_benchmark_return(
            con, benchmark_symbol, entry_date, exit_date, offset_days=offset_days)

        results.append({
            "rebalance_date": entry_date.isoformat(),
            "exit_date": exit_date.isoformat(),
            "portfolio_return": round(port_return, 6),
            "spy_return": round(bench_return, 6) if bench_return is not None else None,
            "stocks_held": len(returns),
            "screened": len(portfolio),
            "entry_buyable": buyable,
            "min_stocks": MIN_STOCKS,
            "holdings": ",".join(sym for sym, _, _ in clean),
        })
        if exit_method == "both":
            c_ltp, r_ltp = book(exit_ltp, verbose=False)
            results[-1].update({"portfolio_return_ltp": round(sum(r_ltp) / len(r_ltp), 6) if r_ltp else 0.0,
                                "stocks_held_ltp": len(r_ltp), "ltp_filled": sum(1 for s, _, _ in c_ltp if s in ltp_fill)})

        if verbose:
            excess = ""
            if bench_return is not None:
                excess = f"  ex={((port_return - bench_return) * 100):+.1f}%"
            print(f"    {entry_date}: {len(returns)} stocks, "
                  f"port={port_return * 100:.1f}%, bench={bench_return * 100 if bench_return else 0:.1f}%{excess}")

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
               risk_free_rate, verbose, output_path=None, offset_days=1,
               benchmark_symbol="SPY", benchmark_name="S&P 500", exit_method="drop"):
    """Run backtest for a single exchange set. Returns output dict or None."""
    periods_per_year = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}[frequency]

    exec_model = "next-day close (MOC)" if offset_days == 1 else "same-day close (legacy)"
    mktcap_threshold = get_mktcap_threshold(exchanges)
    mktcap_label = f"{mktcap_threshold/1e9:.0f}B" if mktcap_threshold >= 1e9 else f"{mktcap_threshold/1e6:.0f}M"
    signal_desc = (f"DivGrowth streak >= {MIN_STREAK}yr, "
                   f"Payout < {PAYOUT_MAX*100:.0f}%, FCF > 0, "
                   f"MCap > {mktcap_label} local, top {MAX_STOCKS}")
    print_header("DIVIDEND GROWTH (ARISTOCRATS) BACKTEST", universe_name, exchanges, signal_desc)
    print(f"  Frequency: {frequency}, Costs: {'size-tiered' if use_costs else 'none'}")
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    print("=" * 65)

    # Phase 1: Fetch data
    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = generate_rebalance_dates(2000, 2025, frequency,
                                                months=DEFAULT_REBALANCE_MONTHS)
    t0 = time.time()
    con = fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=verbose)
    if con is None:
        print("No data available. Skipping.")
        return None
    fetch_time = time.time() - t0
    print(f"\nData fetched in {fetch_time:.0f}s")

    # Phase 2: Run backtest
    print(f"\nPhase 2: Running {frequency} backtest (2000-2025)...")
    t1 = time.time()
    # prices_cache holds only [d, d+11] per rebalance date, so LTP reads remote stock_eod.
    ltp = LtpExits(cr, con, verbose=verbose) if exit_method != "drop" else None
    results = run_backtest(con, rebalance_dates, mktcap_threshold, use_costs=use_costs, verbose=verbose,
                           offset_days=offset_days, benchmark_symbol=benchmark_symbol,
                           ltp=ltp, exit_method=exit_method)
    bt_time = time.time() - t1
    print(f"Backtest completed in {bt_time:.0f}s")

    # Phase 3: Compute metrics
    valid = [r for r in results if r["portfolio_return"] is not None and r["spy_return"] is not None]
    if not valid:
        print("No valid periods. Skipping.")
        con.close()
        return None

    port_returns = [r["portfolio_return"] for r in valid]
    spy_returns = [r["spy_return"] for r in valid]

    metrics = compute_metrics(port_returns, spy_returns, periods_per_year,
                              risk_free_rate=risk_free_rate)
    print(format_metrics(metrics, "DivGrowth", benchmark_name))
    ltp_block = ltp.results_block(exit_method, valid, periods_per_year, risk_free_rate) if ltp else None

    # B006: count over `executed` (every rebalance the strategy actually ran),
    # not `valid` (only those the benchmark can also price). Keeps the honest
    # full-window cash rate: an OSL leg that sat in cash before ^OSEAX starts
    # still sat in cash. invested_periods is derived in period_accounting.
    executed = [r for r in results if r["portfolio_return"] is not None]
    cash_periods = sum(1 for r in executed if r["stocks_held"] == 0)
    invested = [r["stocks_held"] for r in executed if r["stocks_held"] > 0]
    avg_stocks = sum(invested) / len(invested) if invested else 0
    print(f"\n  Cash periods: {cash_periods} / {len(executed)}")
    print(f"  Avg stocks (invested): {avg_stocks:.1f}")

    period_dates = [r["rebalance_date"] for r in valid]
    annual = compute_annual_returns(port_returns, spy_returns, period_dates, periods_per_year)
    if annual:
        bench_label = benchmark_name[:10]
        print(f"\n  {'Year':<8} {'DivGrowth':>12} {bench_label:>10} {'Excess':>10}")
        print("  " + "-" * 42)
        for ar in annual:
            print(f"  {ar['year']:<8} {ar['portfolio']*100:>11.1f}% {ar['benchmark']*100:>9.1f}% "
                  f"{ar['excess']*100:>+9.1f}%")

    total_time = time.time() - t0
    print(f"\n  Total time: {total_time:.0f}s (fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

    output = build_output(metrics, annual, valid, results, universe_name,
                          frequency, periods_per_year, cash_periods, avg_stocks)
    output.update({"listing_filter": campaign_listing_label(exchanges), "isin_dedup": True})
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
    add_exit_method_arg(parser)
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

        for preset_name, preset_exchanges in presets_to_run:
            uni_name = "_".join(preset_exchanges)
            rfr = get_risk_free_rate(preset_exchanges, args.risk_free_rate)
            bench_sym, bench_name = get_local_benchmark(preset_exchanges)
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
                                    offset_days=offset_days,
                                    benchmark_symbol=bench_sym,
                                    benchmark_name=bench_name,
                                    exit_method=args.exit_method)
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
            # warning goes to STDERR. A `> log.txt` re-run therefore kept the
            # numbers and lost the caveat, which is the shape defect (b) takes
            # downstream. Names the exchange so the note stands alone, and
            # prints nothing at all on an untruncated leg.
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
    risk_free_rate = get_risk_free_rate(exchanges, args.risk_free_rate)
    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)
    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    run_single(cr, exchanges, universe_name, frequency, use_costs,
               risk_free_rate, args.verbose, args.output,
               offset_days=offset_days,
               benchmark_symbol=benchmark_symbol,
               benchmark_name=benchmark_name,
               exit_method=args.exit_method)


if __name__ == "__main__":
    main()
