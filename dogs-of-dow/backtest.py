#!/usr/bin/env python3
"""
Dogs of the Dow Backtest

Annual rebalancing, equal weight, top 10 by highest dividend yield.
US: Dow 30 membership (dowjones_constituent table).
Other exchanges: Top 30 by market cap as "blue chip" universe, pick top 10 by yield.
  Size is the smaller of the latest FY market cap and entry close x shares, both in the
  leg's currency (point-in-time USDxxx FX); a line with no entry price takes no slot,
  nor does one sized over 15,000x the leg's floor (a data error).

Signal: Highest dividend yield within blue-chip universe
Portfolio: 10 stocks, equal weight. Cash if < 5 qualify.
Rebalancing: Annual (January), 2000-2025.

Usage:
    # Backtest US (true Dogs of the Dow)
    python3 dogs-of-dow/backtest.py

    # Backtest Indian stocks (high yield blue chips)
    python3 dogs-of-dow/backtest.py --preset india

    # Backtest all exchanges
    python3 dogs-of-dow/backtest.py --global --output results/exchange_comparison.json --verbose

See README.md for strategy details.
"""

import argparse
import duckdb
import json
import os
import sys
import time
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cr_client import CetaResearch
from data_utils import query_parquet, get_prices, generate_rebalance_dates, filter_returns, entry_buyable, get_local_benchmark, get_benchmark_return, LOCAL_INDEX_BENCHMARKS, remove_price_oscillations, entry_buyable_prices, LtpExits, add_exit_method_arg, utc_epoch
from data_utils import campaign_listing_condition, campaign_listing_label, isin_dedup_sql, load_isin_map, get_local_currency
from data_utils import LagRule, LAG_RULES_V2
from data_utils import RunWindow, typed_if_empty, PRICES_CACHE_COLUMNS, SCREEN_TRADED_DAYS
from metrics import (compute_metrics, compute_annual_returns, format_metrics,
                     period_accounting)
from costs import tiered_cost, apply_costs
from cli_utils import add_common_args, resolve_exchanges, print_header, get_mktcap_threshold

# --- Signal parameters ---
DOGS_COUNT = 10          # Top 10 by yield
BLUECHIP_COUNT = 30      # Blue-chip universe size (non-US)
MIN_STOCKS = 5           # Hold cash if fewer qualify
MAX_FILING_AGE_DAYS = 540  # a company whose latest FY filing is older drops out (as in graham-net-net)
BACKTEST_START = 2000
DEFAULT_FREQUENCY = "annual"
LAG_RULES = LAG_RULES_V2
# MKTCAP_MIN removed - now computed per-exchange via get_mktcap_threshold()

# Blue-chip size units (non-US): marketCap is in key_metrics.reportedCurrency, close in profile.currency.
SUBUNIT_CCY = {"GBp": "GBP", "ZAc": "ZAR", "ILA": "ILS"}  # quoted in 1/100 of the unit (data_utils.QUOTE_CURRENCY)
FX_MAX_STALE_DAYS = 7  # newest USDxxx close on/before the entry bar, at most this old
SIZE_CEILING_MULT = 15000  # x the leg's floor: a larger size is a data error, no slot (largest real ~7,100x, smallest corrupt ~27,000x)

# The markets run_all_exchanges.py runs, ordered by expected data quality
# Excluded exchanges (see DATA_QUALITY_ISSUES.md):
#   ASX, SAO — broken adjClose (unadjusted stock splits, >1000x price ratios)
GLOBAL_LEGS = [
    ("US_MAJOR", ["NYSE", "NASDAQ", "AMEX"]),
    ("BSE", ["BSE"]),
    ("NSE", ["NSE"]),
    ("XETRA", ["XETRA"]),
    ("HKSE", ["HKSE"]),
    ("SHZ", ["SHZ"]),
    ("SHH", ["SHH"]),
    ("KSC", ["KSC"]),
    ("TSX", ["TSX", "TSXV"]),
    ("SET", ["SET"]),
    ("TAI", ["TAI"]),
    ("STO", ["STO"]),
    ("SIX", ["SIX"]),
    ("JPX", ["JPX"]),
    ("LSE", ["LSE"]),
    ("JNB", ["JNB"]),
    ("SAU", ["SAU"]),
]


US_EXCHANGES = {"NYSE", "NASDAQ", "AMEX"}


def is_us_exchange(exchanges):
    """Check if running on US exchanges (use true Dow 30)."""
    if exchanges is None:
        return False
    return set(exchanges).issubset(US_EXCHANGES) and len(set(exchanges) & US_EXCHANGES) > 0


def traded_exchanges(exchanges):
    """Where a screen's traded test looks: a US leg ranks the whole Dow, whichever exchange it names."""
    return sorted(US_EXCHANGES) if is_us_exchange(exchanges) else exchanges


def leg_rules(exchanges):
    return {"mktcap_min": get_mktcap_threshold(exchanges), "use_dow": is_us_exchange(exchanges)}


def major_ccy_sql(col):
    """SQL: `col` with sub-unit quotes mapped to their unit (GBp -> GBP)."""
    return f"CASE {col} " + " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in SUBUNIT_CCY.items()) + f" ELSE {col} END"


def fetch_fx(client, con, price_windows, verbose=False):
    """fx_cache(ccy, fx_epoch, per_usd): USDxxx closes for the leg's currency and every other one a cap or quote is in."""
    ccys = [r[0] for r in con.execute(f"""
        SELECT DISTINCT c FROM (
            SELECT UNNEST([l.ccy, s.c]) AS c FROM leg_ccy l, (
                SELECT reportedCurrency AS c FROM metrics_cache
                UNION SELECT {major_ccy_sql('currency')} FROM ccy_map) s
            WHERE s.c <> l.ccy)
        WHERE c <> 'USD' AND regexp_full_match(c, '[A-Z]{{3}}') ORDER BY c""").fetchall()]
    n = 0
    if ccys:
        wins = " OR ".join(f"(dateEpoch >= {utc_epoch(d - timedelta(days=FX_MAX_STALE_DAYS))}"
                           f" AND dateEpoch <= {utc_epoch(end)})" for d, end in price_windows)
        # USDxxx (units per USD), not xxxUSD: EURUSD stops in 2026-02 while USDEUR runs on.
        # One row per currency and day, so the screen's ASOF pick is the same every run.
        n = query_parquet(client, f"""
            SELECT SUBSTR(symbol, 4, 3) AS ccy, dateEpoch AS fx_epoch, MAX(close) AS per_usd
            FROM forex_prices_daily
            WHERE symbol IN ({", ".join(f"'USD{c}'" for c in ccys)}) AND close > 0 AND ({wins})
            GROUP BY 1, 2
        """, con, "fx_cache", verbose=verbose)
    if not n:  # no foreign currency on the leg, or query_parquet's column-less empty placeholder
        con.execute("DROP TABLE IF EXISTS fx_cache")
        con.execute("CREATE TABLE fx_cache(ccy VARCHAR, fx_epoch BIGINT, per_usd DOUBLE)")
    print(f"    -> FX for {len(ccys)} currencies: {n} rows")
    return n


def fetch_data_via_api(client, exchanges, rebalance_dates, verbose=False, lag=None, win=None, provisional=False):
    """Fetch financial data and load into DuckDB.

    For US: also fetches Dow 30 membership.
    For non-US: fetches market cap data for blue-chip selection.

    Returns DuckDB connection or None.

    A screen passes win to cut price windows at the last completed day.
    A provisional non-US screen also fetches recent trades and their FX for stand-in bars.
    """
    lag = lag if lag is not None else LagRule(LAG_RULES)
    win = win if win is not None else RunWindow.typed()
    # Campaign listing rule: XETRA/SIX home country, LSE pence lines.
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

    use_dow = is_us_exchange(exchanges)
    # end covers get_prices' [d+1, d+11] with offset_days=1
    lookback = timedelta(days=SCREEN_TRADED_DAYS - 1 if provisional and not use_dow else 0)
    price_windows = [(d - lookback, win.fetch_end(d, 11)) for d in rebalance_dates]

    # 1. Universe
    if use_dow:
        print("  Fetching Dow 30 membership...")
        dow_sql = "SELECT DISTINCT symbol FROM dowjones_constituent WHERE symbol IS NOT NULL"
        dow_rows = client.query(dow_sql, verbose=verbose)
        if not dow_rows:
            print("  No Dow 30 data found.")
            return None
        sym_values = ",".join(f"('{r['symbol']}')" for r in dow_rows)
        con.execute(f"CREATE TABLE universe(symbol VARCHAR); INSERT INTO universe VALUES {sym_values}")
        print(f"  Universe: Dow 30 ({len(dow_rows)} members)")
    else:
        print("  Fetching exchange membership...")
        profile_sql = f"SELECT DISTINCT symbol, exchange, currency FROM profile {exchange_where}"
        profiles = client.query(profile_sql, verbose=verbose)
        if not profiles:
            print("  No symbols found for these exchanges.")
            return None
        print(f"  Universe: {len(profiles)} symbols")
        sym_values = ",".join(f"('{r['symbol']}')" for r in profiles)
        con.execute(f"CREATE TABLE universe(symbol VARCHAR); INSERT INTO universe VALUES {sym_values}")
        # Quote currency per line (the close's unit) and the leg's own, which blue chips are sized in (USD if mixed/unknown).
        con.execute("CREATE TABLE ccy_map AS SELECT UNNEST(?::VARCHAR[]) AS symbol, UNNEST(?::VARCHAR[]) AS currency",
                    [[r["symbol"] for r in profiles], [r.get("currency") for r in profiles]])
        con.execute("CREATE TABLE leg_ccy AS SELECT ?::VARCHAR AS ccy", [get_local_currency(exchanges) or "USD"])

    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        sym_filter_sql = f"symbol IN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({ex_filter}){listing_and})"
    else:
        sym_filter_sql = "1=1"

    if use_dow:
        sym_filter_sql = "symbol IN (SELECT symbol FROM dowjones_constituent)"
    # symbol -> ISIN (+ live, home-currency flags) for screen_stocks' same-security dedup, every leg.
    load_isin_map(client, con, exchanges, sym_filter_sql, verbose=verbose)

    # 2. Market cap data (for blue-chip selection on non-US, and for cost tiers)
    print("  Fetching key metrics (market cap)...")
    metrics_sql = f"""
        SELECT symbol, marketCap, reportedCurrency, dateEpoch as filing_epoch, period
        FROM key_metrics
        WHERE period = 'FY' AND marketCap IS NOT NULL AND {sym_filter_sql}
    """
    count = query_parquet(client, metrics_sql, con, "metrics_cache", verbose=verbose)
    typed_if_empty(con, "metrics_cache", count, "symbol VARCHAR, marketCap DOUBLE, reportedCurrency VARCHAR,"
                                                " filing_epoch BIGINT, period VARCHAR")
    print(f"    -> {count} rows")

    if not use_dow:
        # Share counts and FX for the blue-chip size: entry close x shares, and both figures in the leg's currency.
        print("  Fetching share counts...")
        shares_sql = f"""
            SELECT symbol, weightedAverageShsOut, dateEpoch as filing_epoch
            FROM income_statement
            WHERE period = 'FY' AND weightedAverageShsOut > 0 AND {sym_filter_sql}
        """
        count = query_parquet(client, shares_sql, con, "shares_cache", verbose=verbose, limit=5000000)
        typed_if_empty(con, "shares_cache", count, "symbol VARCHAR, weightedAverageShsOut DOUBLE, filing_epoch BIGINT")
        print(f"    -> {count} rows")
        fetch_fx(client, con, price_windows, verbose=verbose)

    # 3. Dividend yield data (FY for historical screening)
    print("  Fetching financial ratios (dividend yield)...")
    ratios_sql = f"""
        SELECT symbol, dividendYield, dividendPerShare, dateEpoch as filing_epoch, period
        FROM financial_ratios
        WHERE period = 'FY' AND {sym_filter_sql}
    """
    count = query_parquet(client, ratios_sql, con, "ratios_cache", verbose=verbose)
    typed_if_empty(con, "ratios_cache", count, "symbol VARCHAR, dividendYield DOUBLE, dividendPerShare DOUBLE,"
                                               " filing_epoch BIGINT, period VARCHAR")
    print(f"    -> {count} rows")
    fy_caches = ["metrics_cache", "ratios_cache"]
    if not use_dow:
        fy_caches.append("shares_cache")
    lag.load(client, con, exchanges, fy_caches, sym_filter_sql, verbose=verbose)

    # 4. Prices (at rebalance dates)
    print("  Fetching prices...")
    date_conditions = []
    for d, end in price_windows:
        date_conditions.append(f"(date >= '{d.isoformat()}' AND date <= '{end.isoformat()}')")
    date_filter = " OR ".join(date_conditions)

    if use_dow:
        symbol_source = "symbol IN (SELECT DISTINCT symbol FROM dowjones_constituent WHERE symbol IS NOT NULL)"
    elif exchanges:
        symbol_source = f"symbol IN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({ex_filter}){listing_and})"
    else:
        symbol_source = "symbol IN (SELECT DISTINCT symbol FROM key_metrics WHERE period = 'FY')"

    # Build benchmark symbol list (SPY + local index if applicable)
    bench_symbols = {"'SPY'"}
    if exchanges:
        for ex in exchanges:
            sym = LOCAL_INDEX_BENCHMARKS.get(ex)
            if sym:
                bench_symbols.add(f"'{sym}'")
    bench_list = ", ".join(bench_symbols)

    price_sql = f"""
        SELECT symbol, dateEpoch as trade_epoch, adjClose, close, volume
        FROM stock_eod
        WHERE ({date_filter})
          AND (
            symbol IN ({bench_list})
            OR {symbol_source}
          )
    """
    count = query_parquet(client, price_sql, con, "prices_cache",
                          verbose=verbose, limit=5000000, timeout=600)
    typed_if_empty(con, "prices_cache", count, PRICES_CACHE_COLUMNS + ", close DOUBLE")
    if lookback:
        # Kept apart, so prices_cache holds the entry windows a run fetches and the cleaning below reads no other bar.
        con.execute("CREATE TABLE recent_bars AS SELECT * FROM prices_cache")
        con.execute("DELETE FROM prices_cache WHERE NOT (" + " OR ".join(
            f"trade_epoch BETWEEN {utc_epoch(d + lookback)} AND {utc_epoch(end)}" for d, end in price_windows) + ")")
    con.execute("CREATE INDEX idx_prices_sym_epoch ON prices_cache(symbol, trade_epoch)")
    remove_price_oscillations(con, verbose=verbose)
    print(f"    -> {count} price rows")

    return con


def entry_bars(con, target_date, offset_days, provisional):
    """(first, lo, hi, table): the bars the size and the dedup read, in table from lo, first days after target_date,
    to hi, the end of the entry window.

    On a provisional day the table holds one bar a line, its entry bar, buyable or not, else its last traded bar up
    to target_date, and the window opens SCREEN_TRADED_DAYS - 1 days before target_date to take both.
    """
    shifted = target_date + timedelta(days=offset_days)
    lo, hi = utc_epoch(shifted), utc_epoch(shifted + timedelta(days=10))
    if not provisional:
        return offset_days, lo, hi, "prices_cache"

    first = 1 - SCREEN_TRADED_DAYS
    since = utc_epoch(target_date + timedelta(days=first))
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE provisional_prices AS
        SELECT symbol, trade_epoch, adjClose, close FROM (
            SELECT symbol, trade_epoch, adjClose, close, trade_epoch AS entry_epoch
            FROM prices_cache
            WHERE trade_epoch BETWEEN {lo} AND {hi}
            UNION ALL
            SELECT symbol, trade_epoch, adjClose, close, NULL
            FROM recent_bars
            WHERE trade_epoch BETWEEN {since} AND {utc_epoch(target_date)} AND volume > 0 AND adjClose > 0)
        QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY entry_epoch ASC NULLS LAST,
            trade_epoch DESC, adjClose DESC NULLS LAST, close DESC NULLS LAST) = 1
    """)
    return first, since, hi, "provisional_prices"


def size_lines_sql(lo, hi, target_epoch, earliest_epoch, prices_table):
    """The non-US size CTEs, ending in `sized`: one row per line with an FY market cap or share count.

    size is the smaller of the cap restated from its reportedCurrency and entry close x shares
    (x0.01 on sub-unit quotes, restated from the line's quote currency), both in leg_ccy at the
    newest USDxxx close on/before the entry bar, at most FX_MAX_STALE_DAYS old; whichever exists
    when the other is missing, NULL with neither. priced: get_prices' bar for the window passes
    entry_usable(1.0). Binds the key_metrics bounds in order (rebalance epoch, earliest period end).
    Each FY row used must be readable on the rebalance date under lr-2.
    """
    stale = FX_MAX_STALE_DAYS * 86400
    subunits = ", ".join(f"'{k}'" for k in SUBUNIT_CCY)

    def to_leg(ccy, fx):  # factor restating a figure in `ccy` in the leg's currency; NULL without a currency or fresh rate
        return (f"CASE WHEN {ccy} = lccy THEN 1.0 ELSE"
                f" CASE WHEN lccy = 'USD' THEN 1.0 WHEN trade_epoch - l_ep <= {stale} THEN l_usd END"
                f" / CASE WHEN {ccy} = 'USD' THEN 1.0 WHEN trade_epoch - {fx}_ep <= {stale} THEN {fx}_usd END END")

    return f"""
            WITH latest_metrics AS (
                SELECT symbol, marketCap, reportedCurrency,
                    ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, marketCap DESC NULLS LAST,
                        reportedCurrency DESC NULLS LAST) AS rn
                FROM metrics_cache
                WHERE avail_epoch <= ? AND filing_epoch >= ? AND marketCap IS NOT NULL
            ),
            latest_shares AS (
                SELECT symbol, weightedAverageShsOut AS shares,
                    ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                        weightedAverageShsOut DESC NULLS LAST) AS rn
                FROM shares_cache
                WHERE avail_epoch <= {target_epoch} AND filing_epoch >= {earliest_epoch} AND weightedAverageShsOut > 0
            ),
            entry AS (
                SELECT symbol, trade_epoch, adjClose, close,
                    ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY trade_epoch ASC, adjClose DESC NULLS LAST,
                        close DESC NULLS LAST) AS rn
                FROM {prices_table}
                WHERE trade_epoch >= {lo} AND trade_epoch <= {hi}
            ),
            base AS (
                SELECT u.symbol, m.marketCap, m.reportedCurrency AS rccy, s.shares, e.trade_epoch, e.adjClose, e.close,
                       c.currency AS tccy, {major_ccy_sql('c.currency')} AS tmaj, l.ccy AS lccy
                FROM (SELECT DISTINCT symbol FROM universe) u
                CROSS JOIN leg_ccy l
                LEFT JOIN latest_metrics m ON m.symbol = u.symbol AND m.rn = 1
                LEFT JOIN latest_shares s ON s.symbol = u.symbol AND s.rn = 1
                LEFT JOIN entry e ON e.symbol = u.symbol AND e.rn = 1
                LEFT JOIN (SELECT symbol, MAX(currency) AS currency FROM ccy_map GROUP BY symbol) c ON c.symbol = u.symbol
                WHERE m.symbol IS NOT NULL OR s.symbol IS NOT NULL
            ),
            fl AS (SELECT b.*, f.per_usd AS l_usd, f.fx_epoch AS l_ep FROM base b
                   ASOF LEFT JOIN fx_cache f ON f.ccy = b.lccy AND b.trade_epoch >= f.fx_epoch),
            fr AS (SELECT b.*, f.per_usd AS r_usd, f.fx_epoch AS r_ep FROM fl b
                   ASOF LEFT JOIN fx_cache f ON f.ccy = b.rccy AND b.trade_epoch >= f.fx_epoch),
            ft AS (SELECT b.*, f.per_usd AS t_usd, f.fx_epoch AS t_ep FROM fr b
                   ASOF LEFT JOIN fx_cache f ON f.ccy = b.tmaj AND b.trade_epoch >= f.fx_epoch),
            ab AS (
                SELECT symbol, marketCap, COALESCE(adjClose > 0 AND adjClose >= 1.0, FALSE) AS priced,
                       CASE WHEN marketCap > 0 THEN marketCap END * {to_leg('rccy', 'r')} AS a,
                       CASE WHEN close > 0 THEN close END * shares
                           * CASE WHEN tccy IN ({subunits}) THEN 0.01 ELSE 1.0 END * {to_leg('tmaj', 't')} AS b
                FROM ft
            ),
            sized AS (
                SELECT symbol, marketCap, priced, LEAST(COALESCE(a, b), COALESCE(b, a)) AS size
                FROM ab
            )
    """


def screen_stocks(con, target_date, use_dow=True, mktcap_min=1_000_000_000, offset_days=1, excluded=False,
                  figures=False, provisional=False):
    """Screen for Dogs (top yielders in blue-chip universe).

    For US (use_dow=True): Rank all Dow 30 members by yield, pick top 10.
    For non-US (use_dow=False): Take top 30 by size (size_lines_sql), rank by yield, pick top 10.

    A non-US size over SIZE_CEILING_MULT x the floor (mktcap_min) is a data error and takes no slot.

    Returns list of (symbol, market_cap) tuples; the non-US cap is the size. excluded=True (non-US)
    returns instead how many lines with a reported cap at or above the floor the size rule drops:
    (no entry price, no size, priced with a size over the ceiling).
    With figures=True each tuple also includes the dividend yield it is ranked on, and a Dow member with no
    readable cap has None where the backtest's cost tiers take 100 billion.
    With provisional=True a non-US line with no entry bar stands on its last recent traded bar.
    """
    target_epoch = utc_epoch(target_date)
    earliest_epoch = utc_epoch(target_date - timedelta(days=MAX_FILING_AGE_DAYS))

    # Latest FY filing first, THEN yield > 0: testing first kept a dividend cutter on its last paying filing.
    if use_dow:
        # Dogs of the Dow: rank Dow 30 by yield, pick top 10
        candidates = """
            WITH latest_ratios AS (
                SELECT symbol, dividendYield, filing_epoch,
                    ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, dividendYield DESC NULLS LAST) AS rn
                FROM ratios_cache
                WHERE avail_epoch <= ? AND filing_epoch >= ?
            ),
            latest_metrics AS (
                SELECT symbol, marketCap,
                    ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, marketCap DESC NULLS LAST) AS rn
                FROM metrics_cache WHERE avail_epoch <= ? AND filing_epoch >= ?
            )
            SELECT r.symbol, COALESCE(m.marketCap, 100000000000) as marketCap, r.dividendYield, m.marketCap AS filed_cap
            FROM latest_ratios r
            JOIN universe u ON r.symbol = u.symbol
            LEFT JOIN latest_metrics m ON r.symbol = m.symbol AND m.rn = 1
            WHERE r.rn = 1 AND r.dividendYield > 0
        """
        # One row per ISIN BEFORE the top-10 cut; 1.0 is the filter_returns floor this topic prices with.
        rows = con.execute(f"""
            SELECT symbol, {"filed_cap" if figures else "marketCap"}, dividendYield
            FROM ({isin_dedup_sql(candidates, target_date, offset_days, 1.0)})
            ORDER BY dividendYield DESC, symbol
            LIMIT ?
        """, [target_epoch, earliest_epoch, target_epoch, earliest_epoch, DOGS_COUNT]).fetchall()
    else:
        # High Yield Blue Chips: top 30 by size, then top 10 by yield
        first, lo, hi, prices_table = entry_bars(con, target_date, offset_days, provisional)
        window = offset_days + 10 - first  # days from lo to hi
        lines = size_lines_sql(lo, hi, target_epoch, earliest_epoch, prices_table)
        ceiling = mktcap_min * SIZE_CEILING_MULT  # inclusive, tested with the floor before the dedup
        if excluded:
            return con.execute(lines + """
            SELECT COUNT(*) FILTER (WHERE NOT priced), COUNT(*) FILTER (WHERE priced AND size IS NULL),
                   COUNT(*) FILTER (WHERE priced AND size > ?)
            FROM sized
            WHERE marketCap >= ?
            """, [target_epoch, earliest_epoch, ceiling, mktcap_min]).fetchone()
        candidates = lines + """
            SELECT symbol, size AS marketCap, priced
            FROM sized
            WHERE size >= ? AND size <= ?
        """
        # One row per ISIN BEFORE the top-30 cut, so a collapsed twin frees its blue-chip slot.
        # The dedup keeps a security's buyable line (same bar, same 1.0), so `priced` on its pick drops only a security with none.
        rows = con.execute(f"""
            WITH bluechips AS (
                SELECT symbol, marketCap
                FROM ({isin_dedup_sql(candidates, target_date, first, 1.0, window_days=window, prices_table=prices_table)})
                WHERE priced
                ORDER BY marketCap DESC, symbol
                LIMIT ?
            ),
            latest_ratios AS (
                SELECT symbol, dividendYield,
                    ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, dividendYield DESC NULLS LAST) AS rn
                FROM ratios_cache
                WHERE avail_epoch <= ? AND filing_epoch >= ?
            )
            SELECT b.symbol, b.marketCap, r.dividendYield
            FROM bluechips b
            JOIN latest_ratios r ON b.symbol = r.symbol AND r.rn = 1
            WHERE r.dividendYield > 0
            ORDER BY r.dividendYield DESC, b.symbol
            LIMIT ?
        """, [target_epoch, earliest_epoch, mktcap_min, ceiling, BLUECHIP_COUNT,
              target_epoch, earliest_epoch, DOGS_COUNT]).fetchall()

    return rows if figures else [row[:2] for row in rows]


def size_excluded(con, rebalance_dates, mktcap_min, offset_days=1):
    """Results block: lines per rebalance the blue-chip size rule drops (screen_stocks excluded=True)."""
    keys = ("no_entry_price", "no_size", "over_ceiling")
    by = {d.isoformat(): dict(zip(keys, screen_stocks(con, d, use_dow=False, mktcap_min=mktcap_min,
                                                       offset_days=offset_days, excluded=True)))
          for d in rebalance_dates[:-1]}
    tot = {k: sum(p[k] for p in by.values()) for k in keys}
    return {"total": sum(tot.values()), **tot, "by_period": by}


def run_backtest(con, rebalance_dates, use_dow=True, use_costs=True, verbose=False,
                 mktcap_min=1_000_000_000, offset_days=1, benchmark_symbol="SPY",
                 ltp=None, exit_method="drop"):
    """Run Dogs backtest. Returns list of period result dicts."""
    results = []

    for i in range(len(rebalance_dates) - 1):
        entry_date = rebalance_dates[i]
        exit_date = rebalance_dates[i + 1]

        portfolio = screen_stocks(con, entry_date, use_dow=use_dow, mktcap_min=mktcap_min,
                                  offset_days=offset_days)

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
        # LTP fills only for periods that clear the entry-side cash guard below (1.0 = filter_returns' default floor).
        ltp_fill = (ltp.fill(symbols, entry_prices, exit_prices, entry_date, exit_date,
                             offset_days=offset_days, min_entry_price=1.0)
                    if ltp and entry_buyable_prices(symbols, entry_prices, 1.0) >= MIN_STOCKS else {})
        exit_ltp = {**exit_prices, **ltp_fill}

        # Compute returns with data quality filtering
        def book(xmap):
            return [(sym, entry_prices.get(sym), xmap.get(sym), mcaps.get(sym)) for sym in symbols]

        # symbol_returns keeps the DROP exits so the entry-only cash guard below reads it unchanged.
        symbol_returns = book(exit_prices)
        clean_returns, skipped = filter_returns(book(exit_ltp) if exit_method == "ltp" else symbol_returns,
                                                verbose=verbose)

        # The cash rule has to be re-checked HERE, not just on the screen count.
        # Screening can pass 30 names while only a handful of them have a usable
        # ENTRY price, and averaging 1-4 survivors reports a single stock's year
        # as a diversified portfolio return.
        #
        # Checked on `buyable`, NOT on len(clean_returns). filter_returns also
        # drops a name for a missing EXIT price and for a realised return over
        # its max_single_return, neither of which is knowable on the rebalance
        # date. Deciding cash from those is look-ahead and it flatters: a period
        # the strategy really held and really lost gets rewritten as a flat 0.0%.
        # If the book cleared the floor at entry the strategy ENTERED, so the
        # exit-side survivors are averaged below exactly as they were before this
        # guard existed. That survivor-averaging has its own known weakness; it
        # is pre-existing, logged in DATA_QUALITY_ISSUES.md, and deliberately
        # not changed here.
        #
        # No min_entry_price here, matching this topic's own filter_returns call,
        # which takes the $1.00 default.
        buyable = entry_buyable(symbol_returns)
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

        returns = []
        for sym, raw_ret, mcap in clean_returns:
            if use_costs:
                cost = tiered_cost(mcap)
                net_ret = apply_costs(raw_ret, cost)
            else:
                net_ret = raw_ret
            returns.append(net_ret)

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
            "holdings": ",".join(sym for sym, _, _ in clean_returns),
        })
        if exit_method == "both":
            c_ltp, _ = filter_returns(book(exit_ltp))
            r_ltp = [apply_costs(rr, tiered_cost(mc)) if use_costs else rr for _, rr, mc in c_ltp]
            results[-1].update({"portfolio_return_ltp": round(sum(r_ltp) / len(r_ltp), 6) if r_ltp else 0.0,
                                "stocks_held_ltp": len(r_ltp), "ltp_filled": sum(1 for s, _, _ in c_ltp if s in ltp_fill)})

        if verbose:
            excess = ""
            if bench_return is not None:
                excess = f"  ex={((port_return - bench_return) * 100):+.1f}%"
            print(f"    {entry_date}: {len(returns)} stocks, "
                  f"port={port_return * 100:.1f}%, bench={bench_return * 100 if bench_return else 0:.1f}%{excess}")

    return results


def main():
    parser = argparse.ArgumentParser(description="Dogs of the Dow backtest")
    add_common_args(parser)
    add_exit_method_arg(parser)
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute (Projects API)")
    args = parser.parse_args()

    if args.cloud:
        from cloud_runner import run_backtest_cloud
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = run_backtest_cloud("dogs-of-dow", args_str=" ".join(cloud_args),
                                    api_key=args.api_key, base_url=args.base_url,
                                    verbose=True)
        print(result.get("stdout", ""))
        if result.get("stderr"):
            print(result["stderr"], file=sys.stderr)
        return

    exchanges, universe_name = resolve_exchanges(args)
    frequency = args.frequency or DEFAULT_FREQUENCY
    use_costs = not args.no_costs
    rules = leg_rules(exchanges)
    use_dow = rules["use_dow"]
    mktcap_threshold = rules["mktcap_min"]

    from cli_utils import get_risk_free_rate
    risk_free_rate = get_risk_free_rate(exchanges, args.risk_free_rate)

    offset_days = 0 if args.no_next_day else 1
    benchmark_symbol, benchmark_name = get_local_benchmark(exchanges)
    exec_model = "Same-day close (legacy)" if offset_days == 0 else "Next-day close (MOC)"

    freq_map = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}
    periods_per_year = freq_map[frequency]

    if use_dow:
        signal_desc = f"Dow 30, top {DOGS_COUNT} by dividend yield"
    else:
        signal_desc = f"Top {BLUECHIP_COUNT} by MCap > {mktcap_threshold/1e9:.0f}B local, top {DOGS_COUNT} by dividend yield"
    print_header("DOGS OF THE DOW BACKTEST", universe_name, exchanges, signal_desc)
    print(f"  Frequency: {frequency}, Costs: {'size-tiered' if use_costs else 'none'}")
    print(f"  Execution: {exec_model}, Benchmark: {benchmark_name} ({benchmark_symbol})")
    print(f"  Risk-free rate: {risk_free_rate*100:.1f}%")
    print("=" * 65)

    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)

    # Phase 1: Fetch data
    print("\nPhase 1: Fetching data via API...")
    rebalance_dates = generate_rebalance_dates(BACKTEST_START, 2025, frequency)
    t0 = time.time()
    lag = LagRule(LAG_RULES)
    con = fetch_data_via_api(cr, exchanges, rebalance_dates, verbose=args.verbose, lag=lag)
    if con is None:
        print("No data available. Exiting.")
        sys.exit(1)
    fetch_time = time.time() - t0
    print(f"\nData fetched in {fetch_time:.0f}s")
    # Non-US: lines per rebalance with a reported cap at or above the floor, dropped for no entry price,
    # no size or a size over the ceiling.
    size_excl = None if use_dow else size_excluded(con, rebalance_dates, mktcap_threshold, offset_days)

    # Phase 2: Run backtest
    print(f"\nPhase 2: Running {frequency} backtest (2000-2025)...")
    t1 = time.time()
    # prices_cache holds only [d, d+11] per rebalance date, so LTP reads remote stock_eod.
    ltp = LtpExits(cr, con, verbose=args.verbose) if args.exit_method != "drop" else None
    results = run_backtest(con, rebalance_dates, use_dow=use_dow,
                           use_costs=use_costs, verbose=args.verbose,
                           mktcap_min=mktcap_threshold,
                           offset_days=offset_days,
                           benchmark_symbol=benchmark_symbol,
                           ltp=ltp, exit_method=args.exit_method)
    bt_time = time.time() - t1
    print(f"Backtest completed in {bt_time:.0f}s")
    if size_excl:
        print(f"  Blue-chip size: {size_excl['total']} lines excluded"
              f" ({size_excl['no_entry_price']} no entry price, {size_excl['no_size']} no size,"
              f" {size_excl['over_ceiling']} over the ceiling)")

    # Phase 3: Compute metrics
    valid = [r for r in results if r["portfolio_return"] is not None and r["spy_return"] is not None]
    port_returns = [r["portfolio_return"] for r in valid]
    spy_returns = [r["spy_return"] for r in valid]

    metrics = compute_metrics(port_returns, spy_returns, periods_per_year,
                              risk_free_rate=risk_free_rate)

    label = "Dogs" if use_dow else "HY BluChp"
    print(format_metrics(metrics, label, benchmark_name))
    ltp_block = ltp.results_block(args.exit_method, valid, periods_per_year, risk_free_rate) if ltp else None

    # Portfolio metadata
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

    # Annual returns
    period_dates = [r["rebalance_date"] for r in valid]
    annual = compute_annual_returns(port_returns, spy_returns, period_dates, periods_per_year)
    if annual:
        bench_col = benchmark_name[:10]
        print(f"\n  {'Year':<8} {label:>10} {bench_col:>10} {'Excess':>10}")
        print("  " + "-" * 40)
        for ar in annual:
            print(f"  {ar['year']:<8} {ar['portfolio']*100:>9.1f}% {ar['benchmark']*100:>9.1f}% "
                  f"{ar['excess']*100:>+9.1f}%")

    total_time = time.time() - t0
    print(f"\n  Total time: {total_time:.0f}s (fetch: {fetch_time:.0f}s, backtest: {bt_time:.0f}s)")

    # Save results
    if args.output:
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

        output = {
            "universe": universe_name,
            "strategy": "Dogs of the Dow" if use_dow else "High Yield Blue Chips",
            "benchmark_symbol": benchmark_symbol,
            "benchmark_name": benchmark_name,
            "execution": exec_model,
            # B006: n_periods, total_rebalances, cash_periods, invested_periods
            # and the window-provenance block. `executed` is every rebalance the
            # strategy ran; `valid` is the benchmark-priced subset metrics use.
            # No key below may re-declare one of these -- gate 8 enforces that.
            **period_accounting(
                [r for r in results if r["portfolio_return"] is not None],
                valid, cash_periods, universe_name=universe_name,
                benchmark_symbol=benchmark_symbol),
            "years": round(len(valid) / periods_per_year, 1),
            "frequency": frequency,
            "listing_filter": campaign_listing_label(exchanges),
            "isin_dedup": True,
            "lag_rule": lag.block(),
            **({"size_excluded": size_excl} if size_excl else {}),
            "avg_stocks_when_invested": round(avg_stocks, 1),
            "period_data": results,
            **({"exit_method": args.exit_method, "ltp": ltp_block} if ltp_block else {}),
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
        os.makedirs(os.path.dirname(args.output), exist_ok=True) if os.path.dirname(args.output) else None
        with open(args.output, "w") as f:
            json.dump(output, f, indent=2)
        print(f"\n  Results saved to {args.output}")

    con.close()


if __name__ == "__main__":
    main()
