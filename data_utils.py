"""Shared data loading utilities for backtesting.

Extracted from qarp/backtest.py and piotroski/backtest.py to avoid duplication.
Handles API queries, DuckDB loading, price lookups, and rebalance date generation.

Usage:
    from data_utils import query_parquet, get_prices, generate_rebalance_dates

    # Load API data into DuckDB
    count = query_parquet(client, sql, con, "prices_cache")

    # Get prices at a rebalance date
    prices = get_prices(con, ["AAPL", "MSFT"], date(2024, 1, 1))

    # Generate rebalance dates
    dates = generate_rebalance_dates(2000, 2025, "semi-annual")
"""

import contextlib
import contextvars
import copy
import itertools
import json
import math
import os
import tempfile
from collections import Counter, defaultdict
from datetime import date, timedelta


# Regional benchmark ETFs - iShares country ETFs (trade on US exchanges)
# Used for cross-border performance comparison. Silently skipped if no price data.
REGIONAL_BENCHMARKS = {
    "BSE": "INDA", "NSE": "INDA",         # India
    "XETRA": "EWG", "FSX": "EWG",         # Germany
    "SHZ": "FXI", "SHH": "FXI",           # China
    "HKSE": "EWH",                         # Hong Kong
    "JPX": "EWJ",                          # Japan
    "KSC": "EWY", "KOE": "EWY",           # South Korea
    "ASX": "EWA",                          # Australia
    "LSE": "EWU",                          # UK
    "TSX": "EWC", "TSXV": "EWC",          # Canada
    "SAO": "EWZ",                          # Brazil
    "SGX": "EWS",                          # Singapore
    "MEX": "EWW", "BMV": "EWW",           # Mexico (FMP profile code is MEX; BMV matches no rows, B039)
    "JSE": "EZA",                          # South Africa
    "SAU": "KSA",                          # Saudi Arabia
    # European exchanges -> Vanguard FTSE Europe
    "PAR": "VGK", "AMS": "VGK", "BRU": "VGK", "MIL": "VGK",
    "STO": "VGK", "OSL": "VGK", "CPH": "VGK", "HEL": "VGK",
    "SIX": "EWL",                          # Switzerland
}

# Factor benchmark ETFs
FACTOR_BENCHMARKS = {
    "value": "IWD",      # Russell 1000 Value
    "quality": "QUAL",   # iShares MSCI USA Quality Factor
    "small_cap": "IWM",  # Russell 2000
    "momentum": "MTUM",  # iShares MSCI USA Momentum Factor
}


# These markets used SPY before the switch. New runs name the series they
# priced, so a chart can still identify an older, unlabelled USD comparison.
PREVIOUSLY_SPY = {
    "MIL": "FTSEMIB.MI",  # FTSE MIB (EUR), stock_eod from 1997-12-31
    "TLV": "^TA125.TA",   # TA-125 (ILS), stock_eod from 1992-10-08
}

# Local currency index benchmarks (same currency as portfolio stocks)
# These are the correct benchmarks for measuring alpha. SPY is kept as secondary.
LOCAL_INDEX_BENCHMARKS = {
    **PREVIOUSLY_SPY,
    "BSE": "^BSESN", "NSE": "^BSESN",              # Sensex (INR, 1979+)
    "JPX": "^N225",                                   # Nikkei 225 (JPY, 1970+)
    "LSE": "^FTSE",                                   # FTSE 100 (GBP, 1984+)
    "XETRA": "^GDAXI", "FSX": "^GDAXI",             # DAX (EUR, 1987+)
    "HKSE": "^HSI",                                   # Hang Seng (HKD, 1986+)
    "KSC": "^KS11", "KOE": "^KS11",                  # KOSPI (KRW, 1980+)
    "TAI": "^TWII", "TWO": "^TWII",                  # Taiwan Weighted (TWD, 1997+)
    "SGX": "^STI", "SES": "^STI",                     # Straits Times (SGD, 1987+)
    "ASX": "^AXJO",                                   # ASX 200 (AUD, 1992+)
    "NYSE": "SPY", "NASDAQ": "SPY", "AMEX": "SPY",         # SPY ETF (USD, dividend-adjusted)
    "SAO": "^BVSP",                                   # Bovespa (BRL)
    "TSX": "^GSPTSE", "TSXV": "^GSPTSE",             # TSX Composite (CAD)
    # "JNB": "^J203.JO" — no price data in FMP stock_eod. Falls back to SPY.
    "SHH": "000001.SS",                                # Shanghai Composite (CNY)
    # SHZ: 399001.SZ has no price data in FMP stock_eod. Falls back to SPY.
    "STO": "^OMXS30",                                   # OMX Stockholm 30 (SEK, 1986+)
    "SIX": "^SSMI",                                     # Swiss Market Index (CHF, 1990+)
    "OSL": "^OSEAX",                                    # Oslo All-share GR, dividends reinvested (NOK, 2013+)
    "SET": "^SET.BK",                                   # SET Index (THB, 1982+)
}

# Human-readable names for local benchmarks
LOCAL_INDEX_NAMES = {
    "^BSESN": "Sensex", "^NSEI": "Nifty 50",
    "^N225": "Nikkei 225", "^FTSE": "FTSE 100",
    "^GDAXI": "DAX", "^HSI": "Hang Seng",
    "^KS11": "KOSPI", "^TWII": "TAIEX",
    "^STI": "STI", "^AXJO": "ASX 200",
    "SPY": "S&P 500", "^GSPC": "S&P 500", "^BVSP": "Bovespa",
    "^GSPTSE": "TSX Composite", "^J203.JO": "JSE All Share",
    "000001.SS": "SSE Composite", "399001.SZ": "SZSE Component",
    "^OMXS30": "OMX Stockholm 30", "^SSMI": "SMI",
    "^OSEAX": "Oslo All Share", "^SET.BK": "SET Index",
    "FTSEMIB.MI": "FTSE MIB", "^TA125.TA": "TA-125",
}


# Local reporting currency by exchange (matches cash_flow_statement.reportedCurrency)
# Used to filter out foreign-listed ADRs whose parent filings are in a different currency
# than the local listing's market cap, which produces unit-mismatched FCF yields.
LOCAL_CURRENCY = {
    "NYSE": "USD", "NASDAQ": "USD", "AMEX": "USD",
    "TSX": "CAD", "TSXV": "CAD",
    "XETRA": "EUR", "FSX": "EUR",
    "STO": "SEK",
    "LSE": "GBP",
    "JPX": "JPY",
    "HKSE": "HKD",
    "KSC": "KRW", "KOE": "KRW",
    "TAI": "TWD", "TWO": "TWD",
    "SHH": "CNY", "SHZ": "CNY",
    "NSE": "INR", "BSE": "INR",
    "SIX": "CHF",
    "SET": "THB",
    "OSL": "NOK",
    "SAU": "SAR",
    "ASX": "AUD",
    "SAO": "BRL",
    "SGX": "SGD", "SES": "SGD",
    "JNB": "ZAR", "JSE": "ZAR",
    "AMS": "EUR", "PAR": "EUR", "MIL": "EUR", "BME": "EUR",
    "KLS": "MYR",
    "JKT": "IDR",
    "TLV": "ILS",
    "WSE": "PLN",
}

# Home country per exchange, for the opt-in domicile filter.
#
# WHY THIS EXISTS. The default universe is every company LISTED on an exchange,
# which outside the US and Hong Kong is mostly foreign companies' secondary
# lines. Measured on the 2015 XETRA screen: 32 of 36 names were US-domiciled,
# 3 German. The 2020 LSE screen was 46 US / 20 UK. Those listings are also
# barely tradeable: 18.6% of XETRA and 20.8% of LSE daily rows have zero volume
# versus 1.1% on NYSE, with prices frozen for days and then jumping.
#
# Restricting to domicile can invert a published conclusion, so it is OPT-IN
# and every result must say which universe it used. Measured on fcf-yield:
# XETRA +4.01% -> -3.60% and SIX +2.56% -> -1.00%, both flipping sign, while
# JPX, NSE and Canada were unchanged. The effect concentrates in thin European
# markets that cannot fill a 30-stock screen domestically.
EXCHANGE_COUNTRY = {
    "NYSE": ("US",), "NASDAQ": ("US",), "AMEX": ("US",),
    "XETRA": ("DE",), "FSX": ("DE",),
    "LSE": ("GB",),
    "NSE": ("IN",), "BSE": ("IN",),
    "JPX": ("JP",),
    "HKSE": ("HK", "CN"),          # mainland issuers are local to the HK market
    "TSX": ("CA",), "TSXV": ("CA",),
    "SIX": ("CH",),
    "STO": ("SE",),
    "OSL": ("NO",),
    "SET": ("TH",),
    "ASX": ("AU",),
    "SAO": ("BR",),
    "SGX": ("SG",), "SES": ("SG",),
    "JNB": ("ZA",),
    "KSC": ("KR",), "KOE": ("KR",),
    "TAI": ("TW",), "TWO": ("TW",),
    "SHH": ("CN",), "SHZ": ("CN",),
    "MIL": ("IT",),
    "PAR": ("FR",),
    "AMS": ("NL",),
    "BME": ("ES",),
    "WSE": ("PL",),
    "TLV": ("IL",),
    "SAU": ("SA",),
    "KLS": ("MY",),
    "JKT": ("ID",),
}


def domicile_countries(exchanges):
    """ISO country codes for a set of exchanges, or () if any is unknown.

    Returns a tuple suitable for a `country IN (...)` SQL filter. Returns an
    empty tuple when no exchange maps, so callers can skip the filter rather
    than silently screening everything out.
    """
    if not exchanges:
        return ()
    return tuple(sorted({c for e in exchanges for c in EXCHANGE_COUNTRY.get(e, ())}))


def domicile_sql_condition(exchanges):
    """`country IN ('DE')`-style condition, or "" when the filter cannot apply."""
    countries = domicile_countries(exchanges)
    if not countries:
        return ""
    return "country IN (" + ", ".join(f"'{c}'" for c in countries) + ")"


# Topics rerun with LTP exits: the listing rules are ON, not opt-in. XETRA "Germany" books held
# 74-78% foreign lines on average, SIX 22-34%: home country only. STO is deliberately absent:
# profile.country would drop ABB, AstraZeneca, Nokia.
FILTERED_DOMICILE_EXCHANGES = frozenset({"XETRA", "SIX"})

# profile.currency of a market's own lines where it quotes in a sub-unit, not LOCAL_CURRENCY's
# reporting code (profile 2026-10-12; every other campaign exchange matches LOCAL_CURRENCY).
QUOTE_CURRENCY = {"LSE": "GBp", "JNB": "ZAc", "TLV": "ILA"}


def campaign_listing_condition(exchanges):
    """Rerun-campaign listing rule for a leg, or "" when none applies.

    XETRA/SIX legs: domicile_sql_condition(). LSE legs: pence (GBp) lines only, which drops
    the 0XXX.L foreign lines (quoted in their home currency) and USD/EUR receipts but keeps
    LSE-primary foreign-registered names (Experian, Coca-Cola HBC, Wizz Air). 'GBP' is not
    pence: 569 lines, 8 of them non-fund and 7 of those dead (profile 2026-10-12).
    """
    if exchanges and set(exchanges) <= FILTERED_DOMICILE_EXCHANGES:
        return domicile_sql_condition(exchanges)
    if exchanges and set(exchanges) == {"LSE"}:
        return f"currency IN ('{QUOTE_CURRENCY['LSE']}')"
    return ""


def campaign_listing_label(exchanges):
    """campaign_listing_condition() as results record it: "country DE", "currency GBp", or None."""
    return campaign_listing_condition(exchanges).replace(" IN (", " ").replace("'", "").rstrip(")") or None


def leg_quote_currency(exchanges):
    """profile.currency of a leg's home lines (QUOTE_CURRENCY, else LOCAL_CURRENCY); None if mixed/unknown."""
    ccys = {QUOTE_CURRENCY.get(e, LOCAL_CURRENCY.get(e)) for e in exchanges or ()}
    return ccys.pop() if len(ccys) == 1 else None


def load_isin_map(client, con, exchanges, sym_filter_sql, verbose=False):
    """Create isin_dedup_sql()'s `isin_map` for a leg: rerun-campaign topics de-duplicate every leg.

    home_ccy flags lines quoted in leg_quote_currency(); it is NULL on a mixed/unknown leg,
    which drops that tie-break term.
    """
    ccy = leg_quote_currency(exchanges)
    home = f"currency = '{ccy}'" if ccy else "CAST(NULL AS BOOLEAN)"
    n = query_parquet(client, f"SELECT symbol, isin, isActivelyTrading, {home} AS home_ccy FROM profile"
                              f" WHERE {sym_filter_sql}", con, "isin_map", verbose=verbose)
    if not n:  # query_parquet's empty-result placeholder has none of the columns
        con.execute("DROP TABLE isin_map")
        con.execute("CREATE TABLE isin_map(symbol VARCHAR, isin VARCHAR, isActivelyTrading BOOLEAN,"
                    " home_ccy BOOLEAN)")
    return n


_DEDUP_TRADED_TABLE = contextvars.ContextVar("_dedup_traded_table", default=None)


@contextlib.contextmanager
def dedup_prefer_traded(table):
    """Have isin_dedup_sql and its twin_key variant prefer lines present in `table` (a `symbol` table
    in the DuckDB connection) right after the entry-bar term, for live-day screens with no entry bar."""
    token = _DEDUP_TRADED_TABLE.set(table)
    try:
        yield
    finally:
        _DEDUP_TRADED_TABLE.reset(token)


def _dedup_traded_clauses(traded_table):
    traded = _DEDUP_TRADED_TABLE.get() if traded_table is None else traded_table
    if not traded:
        return "", ""
    return ("CASE WHEN _tr.symbol IS NOT NULL THEN 0 ELSE 1 END,\n                         ",
            f"\n            LEFT JOIN (SELECT DISTINCT symbol FROM {traded}) _tr"
            f"\n                ON _tr.symbol = _c.symbol")


def isin_dedup_sql(candidates_sql, target_date, offset_days, min_entry_price,
                   window_days=10, isin_table="isin_map", prices_table="prices_cache", twin_key=False,
                   traded_table=None):
    """Wrap a screen's candidate SELECT so one security keeps one row.

    A security is its normalised ISIN, else its symbol: a symbol fanned out by a join keeps
    one row, and lines of different symbols with no ISIN never merge; share classes have
    their own ISINs and stay. Rule per security: the line buyable at entry wins (get_prices'
    bar for the same window passes entry_usable), then (when `traded_table` or
    dedup_prefer_traded() is set) a line in that table of recently traded symbols, then a line
    profile still marks isActivelyTrading (a retired ticker's bars stop at the rename), then
    the line quoted in the leg's home currency (TSX HOM-UN.TO over HOM-U.TO, HKSE 9988.HK over
    89988.HK), then the alphabetically first symbol. `candidates_sql` exposes `symbol` and has
    no ORDER BY/LIMIT: rank and LIMIT go outside, so a collapsed twin frees its slot for the
    next name. `isin_table` is load_isin_map()'s (symbol, isin, isActivelyTrading, home_ccy).

    twin_key=True (data check N, after mark_nvdr_twins): a security is COALESCE(sec_key, ISIN,
    symbol), so a SET NVDR line shares its ordinary line's key, and the ordinary line ranks
    before the NVDR right after the buyable (and optional traded) term. False returns the SQL
    this function always did when no traded preference is set.
    """
    if twin_key:
        return (f"\n        SELECT * EXCLUDE (_isin_rn, _tw_key, _tw_nvdr) FROM ("
                f"{_twin_ranked_sql(candidates_sql, target_date, offset_days, min_entry_price, window_days, isin_table, prices_table, traded_table=traded_table)}"
                f"\n        ) _d WHERE _isin_rn = 1")
    shifted = target_date + timedelta(days=offset_days)
    lo, hi = utc_epoch(shifted), utc_epoch(shifted + timedelta(days=window_days))
    traded_order, traded_join = _dedup_traded_clauses(traded_table)
    return f"""
        SELECT * EXCLUDE (_isin_rn) FROM (
            SELECT _c.*, ROW_NUMBER() OVER (
                PARTITION BY COALESCE(_i.isin, _c.symbol)
                ORDER BY CASE WHEN _px.adjClose > 0 AND _px.adjClose >= {float(min_entry_price)}
                              THEN 0 ELSE 1 END,
                         {traded_order}CASE WHEN _i.live THEN 0 ELSE 1 END, CASE WHEN _i.home THEN 0 ELSE 1 END,
                         _c.symbol) AS _isin_rn
            FROM ({candidates_sql}) _c
            LEFT JOIN (SELECT symbol, MIN(NULLIF(UPPER(TRIM(isin)), '')) AS isin,
                              BOOL_OR(isActivelyTrading) AS live, BOOL_OR(home_ccy) AS home
                       FROM {isin_table} GROUP BY symbol) _i ON _i.symbol = _c.symbol
            LEFT JOIN (SELECT symbol, adjClose FROM {prices_table}
                       WHERE trade_epoch >= {lo} AND trade_epoch <= {hi}
                       QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol
                           ORDER BY trade_epoch ASC, adjClose DESC NULLS LAST) = 1) _px
                ON _px.symbol = _c.symbol{traded_join}
        ) _d WHERE _isin_rn = 1"""


def get_local_currency(exchanges):
    """Get the reportedCurrency for a set of exchanges.

    Returns the local currency string for filtering cash_flow_statement
    by reportedCurrency. Single-currency presets only; mixed-currency
    exchange sets return None (caller should not apply the filter).

    Args:
        exchanges: list[str] or None - exchange codes

    Returns:
        str or None - currency code, or None if mixed/unknown
    """
    if not exchanges:
        return None
    currencies = {LOCAL_CURRENCY.get(ex) for ex in exchanges if LOCAL_CURRENCY.get(ex)}
    if len(currencies) == 1:
        return currencies.pop()
    return None


def floor_currency(exchanges, thresholds=None, default=1_000_000_000):
    """Currency of the minimum threshold, breaking ties by exchange code. The fallback floor is in USD."""
    if thresholds is None:
        from cli_utils import MKTCAP_THRESHOLD_MAP
        thresholds = MKTCAP_THRESHOLD_MAP
    if not exchanges:
        return "USD"
    exchange = min(exchanges, key=lambda e: (thresholds.get(e, default), e))
    if exchange not in thresholds:
        return "USD"
    return {**LOCAL_CURRENCY, "HEL": "EUR", "BRU": "EUR", "MEX": "MXN", "BMV": "MXN"}[exchange]


def load_floor_fx(client, con, exchanges, dates, verbose=False, *, thresholds=None, default=1_000_000_000):
    """For each screen day, price one unit of the size floor in each FY reporting currency.

    An exchange floor is in major units even on pence lines. Cross through USD at the last
    close in the seven days before the screen. A missing side leaves no usable threshold.
    Keep the cap itself in reporting units for ratios, ranking, cost inputs and check M.
    """
    local = floor_currency(exchanges, thresholds, default)
    con.execute("SET VARIABLE floor_ccy = ?", [local])
    foreign = [c for c, in con.execute("""
        SELECT DISTINCT reportedCurrency FROM metrics_cache
        WHERE reportedCurrency <> ? AND regexp_full_match(reportedCurrency, '[A-Z]{3}')
        ORDER BY 1""", [local]).fetchall()]
    con.execute("SET VARIABLE floor_reporters = ?", [foreign])
    # No foreign rows means no FX query, even when the exchange doesn't use USD.
    days = sorted({utc_epoch(d) for d in dates})
    con.execute("CREATE OR REPLACE TEMP TABLE floor_rates(day_epoch BIGINT, rates MAP(VARCHAR, DOUBLE))")
    if foreign and days:
        pairs = _sql_list("USD" + c for c in sorted({local, *foreign} - {"USD"}))
        week = 7 * 86400
        windows = " OR ".join(f"(dateEpoch >= {d - week} AND dateEpoch < {d})" for d in days)
        con.execute("DROP TABLE IF EXISTS _floor_quotes")
        n = query_parquet(client, f"""
            SELECT substr(symbol, 4) AS ccy, dateEpoch::BIGINT AS fx_epoch, max(close)::DOUBLE AS per_usd
            FROM forex_prices_daily
            WHERE symbol IN ({pairs}) AND close > 0 AND isfinite(close)
              AND ({windows})
            GROUP BY symbol, dateEpoch""", con, "_floor_quotes", verbose=verbose)
        refuse_cut(client, "The plan's row cap cut the size floor's FX rates.")
        if n:
            con.execute(f"""
                INSERT INTO floor_rates
                WITH days AS (SELECT unnest(?::BIGINT[]) AS day_epoch),
                rates AS (
                    SELECT day_epoch, ccy, arg_max(per_usd, fx_epoch) AS rate
                    FROM days JOIN _floor_quotes ON fx_epoch >= day_epoch - {week} AND fx_epoch < day_epoch
                    GROUP BY day_epoch, ccy
                    UNION ALL SELECT day_epoch, 'USD', 1.0 FROM days
                )
                SELECT r.day_epoch, map(list(r.ccy), list(r.rate / l.rate))
                FROM rates r JOIN rates l ON l.day_epoch = r.day_epoch AND l.ccy = ?
                WHERE isfinite(r.rate / l.rate) AND r.rate / l.rate > 0
                GROUP BY r.day_epoch""", [days, local])
        con.execute("DROP TABLE _floor_quotes")
    con.execute("""
        CREATE OR REPLACE TEMP MACRO floor_fx(src_ccy, decision_epoch) AS
            CASE WHEN src_ccy = getvariable('floor_ccy') THEN 1.0
                 ELSE (SELECT rates FROM floor_rates WHERE day_epoch = decision_epoch)[src_ccy] END""")


def checked_floor_sql(day, clause):
    """Every parameter in the checked cap's pass or failure clause is the same local floor."""
    threshold = f"(? * floor_fx(km.reportedCurrency, {utc_epoch(day)}))"
    return "isfinite(km.marketCap) AND " + clause.replace("?", threshold)


def get_local_benchmark(exchanges):
    """Get the local currency index symbol for a set of exchanges.

    For single-region exchanges, returns the local index.
    For mixed regions or unknown exchanges, falls back to SPY.

    Args:
        exchanges: list[str] or None - exchange codes

    Returns:
        tuple(str, str) - (benchmark_symbol, benchmark_name)
    """
    if not exchanges:
        return "SPY", "S&P 500"

    # Neither new index covers another exchange in a combined leg. Keep
    # established groups such as SHH + SHZ on their shared lookup below.
    markets = set(exchanges)
    if len(markets) > 1 and not markets.isdisjoint(PREVIOUSLY_SPY):
        return "SPY", "S&P 500"

    # Collect unique benchmark symbols for all exchanges
    symbols = set()
    for ex in markets:
        sym = LOCAL_INDEX_BENCHMARKS.get(ex)
        if sym:
            symbols.add(sym)

    if len(symbols) == 1:
        sym = symbols.pop()
        return sym, LOCAL_INDEX_NAMES.get(sym, sym)

    # Mixed regions or unknown: fall back to SPY
    return "SPY", "S&P 500"


def record_benchmark(output, exchanges, symbol, name):
    """Keep the selected benchmark on reruns, leaving other markets' output unchanged."""
    if any(ex in PREVIOUSLY_SPY for ex in exchanges or ()):
        output.update(benchmark_symbol=symbol, benchmark_name=name)


def get_benchmark_return(con, benchmark_symbol, entry_date, exit_date,
                         offset_days=0, window_days=10, exit_offset_days=None):
    """Get benchmark return for a period.

    Convenience wrapper around get_prices() for the common 8-line benchmark
    lookup pattern repeated in every strategy.

    Args:
        con: duckdb.Connection with prices_cache table
        benchmark_symbol: str - e.g. "SPY", "^BSESN"
        entry_date: date - period start
        exit_date: date - period end
        offset_days: int - days to shift for MOC execution
        window_days: int - price lookup window
        exit_offset_days: int or None - the exit's offset when it differs from the entry's
            (RunWindow.exit_offset: 0 for a partial exit). None uses offset_days.

    Returns:
        float or None - benchmark return for the period
    """
    entry = get_prices(con, [benchmark_symbol], entry_date,
                       window_days=window_days, offset_days=offset_days)
    exit_ = get_prices(con, [benchmark_symbol], exit_date, window_days=window_days,
                       offset_days=offset_days if exit_offset_days is None else exit_offset_days)
    ep = entry.get(benchmark_symbol)
    xp = exit_.get(benchmark_symbol)
    if ep and xp and ep > 0:
        return (xp - ep) / ep
    return None


def utc_epoch(d):
    """UTC-midnight epoch of a date. Bar epochs (stock_eod.dateEpoch) are UTC midnight, so every
    epoch bound must be built with this, never with a naive datetime (which moves with the
    machine's timezone and daylight saving)."""
    from datetime import datetime, timezone
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp())


def utc_date(epoch):
    """Date of a UTC epoch."""
    from datetime import datetime, timezone
    return datetime.fromtimestamp(int(epoch), tz=timezone.utc).date()


def filter_by_liquidity(con, symbols, target_date, lookback_days=90,
                        min_avg_turnover=0):
    """Filter symbols by average daily turnover.

    Requires prices_cache to have 'volume' column. If volume is missing or
    min_avg_turnover is 0, returns all symbols unchanged (graceful degradation).

    Args:
        con: duckdb.Connection with prices_cache table
        symbols: list[str] - candidate symbols
        target_date: date - compute turnover up to this date
        lookback_days: int - days of history to average (default 90)
        min_avg_turnover: float - minimum avg(volume * adjClose) to pass.
            0 = no filter (default). Reasonable values:
            US: 10_000_000, India: 5_000_000, Japan: 500_000_000

    Returns:
        tuple(list[str], list[str]) - (passed, filtered_out)
    """
    if not symbols or min_avg_turnover <= 0:
        return list(symbols), []

    # Check if volume column exists
    try:
        con.execute("SELECT volume FROM prices_cache LIMIT 0")
    except Exception:
        return list(symbols), []

    target_epoch = utc_epoch(target_date)
    start_epoch = utc_epoch(target_date - timedelta(days=lookback_days))
    sym_list = ",".join("'{}'".format(s.replace("'", "''")) for s in symbols)

    try:
        rows = con.execute(f"""
            SELECT symbol, AVG(volume * adjClose) as avg_turnover
            FROM prices_cache
            WHERE symbol IN ({sym_list})
              AND trade_epoch >= {start_epoch}
              AND trade_epoch <= {target_epoch}
              AND volume > 0 AND adjClose > 0
            GROUP BY symbol
        """).fetchall()
    except Exception:
        return list(symbols), []

    turnover_map = {r[0]: r[1] for r in rows}
    passed = []
    filtered = []
    for s in symbols:
        t = turnover_map.get(s, 0)
        if t >= min_avg_turnover:
            passed.append(s)
        else:
            filtered.append(s)

    return passed, filtered


def query_parquet(client, sql, con, table_name, verbose=False, limit=None, timeout=None,
                  memory_mb=None, threads=None, max_retries=3):
    """Query API as parquet, load directly into DuckDB. Returns row count.

    Args:
        client: CetaResearch client instance
        sql: str - SQL query to execute
        con: duckdb.Connection
        table_name: str - DuckDB table name to create
        verbose: bool - print debug info
        limit: ignored - use LIMIT in the SQL. A result your plan's row cap cut loads as it is,
            with a line on stderr
        timeout: int, float or None - query timeout in seconds (None uses the plan default)
        memory_mb: int or None - server-side memory (e.g. 16384 for backtests)
        threads: int or None - server-side threads (e.g. 6 for backtests)
        max_retries: int - max retries on corrupted parquet (default 3)

    Returns:
        int - number of rows loaded
    """
    # Retry loop for handling corrupted parquet downloads (transient FMP download errors)
    for attempt in range(max_retries):
        try:
            parquet_bytes = client.query(sql, format="parquet", timeout=timeout,
                                         verbose=verbose, memory_mb=memory_mb, threads=threads)
        except Exception as e:
            # cr_client rejects a truncated download ("Corrupted parquet file: ...") before DuckDB sees it
            if "Corrupted parquet file" in str(e) and attempt < max_retries - 1:
                import time
                time.sleep(2 * (attempt + 1))
                continue
            raise
        if not parquet_bytes:
            con.execute(f"CREATE TABLE {table_name}(dummy INTEGER)")
            con.execute(f"DELETE FROM {table_name}")
            return 0

        with tempfile.NamedTemporaryFile(suffix=".parquet", delete=False) as f:
            f.write(parquet_bytes)
            tmp_path = f.name

        try:
            con.execute(f"CREATE TABLE {table_name} AS SELECT * FROM read_parquet('{tmp_path}')")
            row_count = con.execute(f"SELECT count(*) FROM {table_name}").fetchone()[0]
            os.unlink(tmp_path)
            return row_count
        except Exception as e:
            # Clean up tempfile before potentially retrying
            try:
                os.unlink(tmp_path)
            except:
                pass

            # Check if this is a corrupted parquet error
            error_str = str(e)
            is_corrupted = "No magic bytes" in error_str or "Invalid Input Error" in error_str

            if is_corrupted and attempt < max_retries - 1:
                wait_time = 2 * (attempt + 1)  # 2s, 4s, 6s
                if verbose:
                    print(f"  ⚠ Corrupted parquet download (attempt {attempt + 1}/{max_retries}), retrying in {wait_time}s...")
                import time
                time.sleep(wait_time)
                continue

            # Not a retryable error, or max retries reached
            raise


PRICES_CACHE_COLUMNS = "symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, volume DOUBLE"


def typed_if_empty(con, table_name, count, columns):
    """Give an empty query_parquet result its columns: the placeholder it writes has none of them."""
    if not count:
        con.execute(f"DROP TABLE {table_name}")
        con.execute(f"CREATE TABLE {table_name}({columns})")


def entry_usable(entry_price, min_entry_price=1.0):
    """True when a name could be BOUGHT on the ENTRY leg of the period.

    This is exactly filter_returns' entry-side test and nothing else: an entry
    price that exists, is positive, and clears the floor. The floor is compared
    to LOCAL-currency adjClose (GBp, ZAc, agorot included) and is a bad-price
    guard, not a size rule; see METHODOLOGY.md. It says nothing about
    the exit price or the realised return, because neither is knowable on the
    entry date. That is the whole point -- a cash decision may only read this.

    "Entry leg", not "true on the rebalance date": the entry-price map this
    reads is not STRICTLY rebalance-dated, and the distinction is worth keeping
    honest in a repo whose results are published.
      - get_prices searches FORWARD up to window_days=10, so a name whose first
        trade is nine days after the rebalance still counts as buyable.
      - remove_price_oscillations deletes rows using LEAD(adjClose, 1) and
        LEAD(adjClose, 2), so whether a given day's price survives into the map
        depends on the two bars that follow it.
    Both are PRE-EXISTING and byte-identical on main -- filter_returns read the
    same map -- so neither is a regression here, and the forward window pushes
    periods from cash to INVESTED, which is the conservative direction for this
    particular guard. They are bounded and logged in DATA_QUALITY_ISSUES.md. The
    claim this docstring makes is the one that literally holds: the cash rule
    reads the entry leg only, never the exit leg.
    """
    return (entry_price is not None
            and entry_price > 0
            and entry_price >= min_entry_price)


def entry_buyable(symbol_returns, min_entry_price=1.0):
    """How many names were buyable at entry, over filter_returns' own input.

    Pass the SAME min_entry_price the matching filter_returns call uses, or a
    topic's cash rule and its price filter disagree. The 1.0 default matches
    filter_returns' default, so the topics that call filter_returns with only
    `verbose=` inherit the same floor here.
    """
    return sum(1 for _sym, ep, _xp, _mcap in symbol_returns
               if entry_usable(ep, min_entry_price))


def entry_buyable_prices(symbols, entry_prices, min_entry_price=1.0):
    """The same count, from the screened symbols and the entry-price map.

    For callers that never build the 4-tuple list (qarp, low-pe), and for the
    nine topics that build it with the EXIT price already filtered out
    (capex-efficiency, fcf-yield, graham-net-net, graham-timing,
    interest-coverage, ocf-growth, owner-earnings, sector-momentum,
    sector-rotation). Counting those pre-filtered lists would still be
    exit-conditioned, which is the defect this whole change is about.
    """
    return sum(1 for s in symbols
               if entry_usable(entry_prices.get(s), min_entry_price))


# ---------------------------------------------------------------------------
# THE ENTRY FUNNEL, the per-period audit trail for the cash rule.
#
# B005 corrected WHICH count the stock floor is compared against. It did not
# make the decision auditable: a committed cash period records
# `stocks_held: 0` and nothing else, so PRE-SCREEN cash (the screen returned
# too few names) and POST-PRICE cash (the screen was fine, the guard fired) are
# indistinguishable in an artifact. Five of the six topics where the guard
# actually fires serialize only the AGGREGATE cash_periods, which lumps the two
# together, so the class could not be measured from published output at all --
# only by git forensics or a re-run.
#
# Every period record of every floor topic therefore carries three more keys,
# written immediately after `stocks_held`:
#
#   "screened"      int|None  names the SCREEN returned on the rebalance date.
#                             None = the screen never ran (a market-timing
#                             signal was off, so there was nothing to screen).
#   "entry_buyable" int|None  how many of those had a usable ENTRY price, i.e.
#                             entry_buyable()/entry_buyable_prices() over the
#                             screened names. None = prices were never fetched.
#   "min_stocks"    int       the floor this topic's cash rule compares against
#                             (MIN_STOCKS, or MIN_PORTFOLIO_STOCKS for the
#                             sector twins). Written as the CONSTANT, never a
#                             literal, so it cannot drift from the rule.
#
# All three are ENTRY-KNOWABLE. None of them may be computed from `clean` /
# `returns` / `held`, which are the post-filter books and are exit-conditioned;
# that is the B005 defect, and putting it inside the audit field would be worse
# than not having the field. Gate 13 in scripts/verify_floor_guard.py enforces
# it statically.
#
# `min_stocks` is what makes the record decodable, and it is not redundant.
# Correcting the guard made a ZERO-SURVIVOR invested period reachable (every
# name buyable at entry, none surviving to the exit side -- see S6 in
# scripts/test_floor_guard.py), and that period also records `stocks_held: 0`.
# Without the floor in the record, it is indistinguishable from guard-fired
# cash. The floor also VARIES across the 66 topics -- 5, 8 and 10 -- so no
# scanner can supply one itself.
#
# Ordering invariant, true by construction because each stage is a subset of
# the one above it:  stocks_held <= entry_buyable <= screened.
# Null monotonicity: `screened is None` implies `entry_buyable is None`.
# ---------------------------------------------------------------------------

CASH_NEVER_SCREENED = "cash-never-screened"
CASH_PRE_SCREEN = "cash-pre-screen"
CASH_POST_PRICE = "cash-post-price"
INVESTED = "invested"


def period_state(record):
    """Decode one period record into its funnel state. The canonical reader.

    Returns one of the four constants above, or None when the record predates
    the funnel fields (the committed corpus does -- nothing here was re-run, so
    every scanner over it must treat the fields as OPTIONAL).

    `INVESTED` covers a zero-survivor period: the strategy entered, and every
    name it bought lost its exit price or tripped max_single_return. That is a
    realised 0.0%, NOT a cash period, and telling the two apart is the reason
    `min_stocks` is in the record.
    """
    if "entry_buyable" not in record or "min_stocks" not in record:
        return None
    buyable, floor = record["entry_buyable"], record["min_stocks"]
    if buyable is None:
        return (CASH_NEVER_SCREENED if record.get("screened") is None
                else CASH_PRE_SCREEN)
    return CASH_POST_PRICE if buyable < floor else INVESTED


def filter_returns(symbol_returns, min_entry_price=1.0, max_single_return=2.0, verbose=False):
    """Filter individual stock returns for data quality.

    Drops a name for five reasons in two classes. The class matters: only the
    ENTRY-KNOWABLE ones may decide whether the strategy holds cash.

    ENTRY-KNOWABLE (true on the rebalance date -- see entry_usable()):
    - entry price missing
    - entry price <= 0
    - entry price below min_entry_price (artifact guard on LOCAL-currency
      adjClose, sub-units included: GBp, ZAc, agorot; not a size or US$ rule)

    EXIT-CONDITIONED (not knowable until the period ends):
    - exit price missing (delisting, acquisition, coverage gap)
    - realised return above max_single_return (price artifacts, symbol
      reassignments). UPSIDE ONLY: a -99% return is kept.

    NOTE: `skipped` is not a complete drop log. The three conditions on the
    first `continue` report nothing, so len(clean) + len(skipped) is strictly
    less than len(symbol_returns) whenever a name lacks an entry or exit price.
    Do not reconstruct the input population from the two return values.

    Args:
        symbol_returns: list of (symbol, entry_price, exit_price, market_cap) tuples
        min_entry_price: float - minimum entry price to include, in the
            exchange's own price units (default 1.0)
        max_single_return: float - maximum return to include (default 2.0 = 200%);
            None keeps every return (no upper test; the data-checks topics pass it)
        verbose: bool - print skipped stocks

    Returns:
        tuple(clean_returns, skipped) where:
        - clean_returns: list of (symbol, raw_return, market_cap) tuples
        - skipped: list of skip reason strings (see NOTE -- not every drop)
    """
    clean = []
    skipped = []
    for sym, ep, xp, mcap in symbol_returns:
        if ep is None or xp is None or ep <= 0:
            continue
        if ep < min_entry_price:
            skipped.append(f"{sym}(price=${ep:.2f})")
            continue
        raw_ret = (xp - ep) / ep
        if max_single_return is not None and raw_ret > max_single_return:
            skipped.append(f"{sym}(ret={raw_ret*100:.0f}%)")
            continue
        clean.append((sym, raw_ret, mcap))

    if skipped and verbose:
        print(f"      Skipped (data quality): {', '.join(skipped)}")

    return clean, skipped


def load_into_duckdb(con, table_name, rows, schema):
    """Load list of dicts into a DuckDB table.

    Args:
        con: duckdb.Connection
        table_name: str
        rows: list[dict] - data rows
        schema: dict[str, str] - column_name -> DuckDB type (e.g. {"symbol": "VARCHAR", "price": "DOUBLE"})
    """
    if not rows:
        col_defs = ", ".join(f"{col} {dtype}" for col, dtype in schema.items())
        con.execute(f"CREATE TABLE {table_name}({col_defs})")
        return

    cols = list(schema.keys())
    col_defs = ", ".join(f"{col} {schema[col]}" for col in cols)
    con.execute(f"CREATE TABLE {table_name}({col_defs})")

    placeholders = ", ".join(["?"] * len(cols))
    insert_sql = f"INSERT INTO {table_name} VALUES ({placeholders})"

    for row in rows:
        values = [row.get(col) for col in cols]
        con.execute(insert_sql, values)


def get_prices(con, symbols, target_date, window_days=10, offset_days=0, with_epochs=False):
    """Get adjusted close prices for symbols at/near a target date.

    Uses the first available price in [target_date + offset_days,
    target_date + offset_days + window_days].
    Handles both epoch-based (trade_epoch) and date-based (trade_date) schemas.

    Args:
        con: duckdb.Connection with prices_cache table
        symbols: list[str] - stock symbols
        target_date: date - target rebalance date
        window_days: int - number of days to search forward
        offset_days: int - days to shift forward (1 = next-day / MOC execution)
        with_epochs: bool - return {symbol: (price, trade_epoch)} instead (UTC-midnight epoch of
            trade_date on the date schema)

    Returns:
        dict[str, float] - {symbol: price}
    """
    if not symbols:
        return {}

    shifted_date = target_date + timedelta(days=offset_days)
    target_epoch = utc_epoch(shifted_date)
    end_epoch = utc_epoch(shifted_date + timedelta(days=window_days))
    sym_list = ",".join("'{}'".format(s.replace("'", "''")) for s in symbols)

    # Try epoch-based schema first (used by most backtests)
    try:
        rows = con.execute(f"""
            SELECT symbol, trade_epoch, adjClose
            FROM prices_cache
            WHERE symbol IN ({sym_list})
              AND trade_epoch >= {target_epoch}
              AND trade_epoch <= {end_epoch}
            QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY trade_epoch ASC, adjClose DESC NULLS LAST) = 1
        """).fetchall()
        return {r[0]: ((r[2], r[1]) if with_epochs else r[2]) for r in rows}
    except Exception:
        pass

    # Fallback: date-based schema
    try:
        target_str = shifted_date.isoformat()
        end_str = (shifted_date + timedelta(days=window_days)).isoformat()
        rows = con.execute(f"""
            SELECT symbol, trade_date, adjClose
            FROM prices_cache
            WHERE symbol IN ({sym_list})
              AND trade_date >= '{target_str}'
              AND trade_date <= '{end_str}'
            QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY trade_date ASC, adjClose DESC NULLS LAST) = 1
        """).fetchall()
        if with_epochs:
            return {r[0]: (r[2], utc_epoch(date.fromisoformat(str(r[1])[:10]))) for r in rows}
        return {r[0]: r[2] for r in rows}
    except Exception:
        return {}


EXIT_METHODS = ("drop", "ltp", "both")
# The one place the default lives: CLIs and runners read it. run_backtest signature defaults stay "drop";
# verify_floor_guard gate 14 requires every caller to pass the resolved method.
DEFAULT_EXIT_METHOD = "ltp"
# US delistings 2001+: 3,498/4,969 last bars fall on/before delistedDate + 7d; most later bars to day 30 are zero-volume repeats, past day 30 they mostly trade (OTC / ticker reuse).
LTP_DELIST_GRACE_DAYS = 7
# A delisting more than this many days before the entry bar belongs to an earlier holder of the
# ticker; a closer one still bounds the window (zero-volume repeats run to about day 30).
LTP_EARLIER_HOLDER_DAYS = 30



def add_exit_method_arg(parser):
    """--exit-method drop|ltp|both (default DEFAULT_EXIT_METHOD)."""
    parser.add_argument("--exit-method", choices=EXIT_METHODS, default=DEFAULT_EXIT_METHOD,
                        help=f"Missing exit price: drop the name, exit at last traded price, or compute both (default {DEFAULT_EXIT_METHOD})")


class LtpExits:
    """Last-traded-price exits for names that have an entry price but no exit price.

    LTP = last adjClose with entry_bar_date < trade_date <= min(exit_date, delistedDate + grace).
    The delisted bound is ignored only when delistedDate is more than LTP_EARLIER_HOLDER_DAYS
    before the entry bar (an earlier holder of the ticker). No bar in the window -> the name stays
    dropped. Fills feed filter_returns unchanged. From dc-4, DataChecks.hand can then rebuild a
    reviewed fill's return before costs without changing its price.
    Every fill passes remove_price_oscillations, like the topic's own exit prices.
    local=True reads the topic's own prices_cache, which must use the trade_epoch schema.
    traded_only=True (data check T, rule 2): the remote query also reads close and volume; a symbol
    with a traded row in its LTP window (entry bar, hi] loses its zero-volume rows over the fetched
    span before the filter, and a symbol with none keeps them all (as T keeps a window with no
    traded row). Each fill records ltp_close and ltp_volume. With local=True the topic's prices_cache
    must then carry close and volume. False sends the SQL and builds the temp table this class always did.
    traded_only=True also repairs a fill that lands on the other side of a feed whose adjClose basis
    flips row by row while its close runs smoothly (RAM.BK 2018-01: adjClose alternates between about
    close / 5.35 and close x 0.855): cfg["fill_basis"] decides it, the fill books entry price x
    fill close / entry close, and keeps its adjClose as ltp_adj with basis "close" (close_basis_fills).
    cfg (DATA_CHECKS_V1 when None) carries fill_basis and factor; with rule S (DATA_CHECKS_V2) a traded_only
    fill also loses each stale repeat over its rows to the window end (stale_rows_moved), remote only.
    """

    # Remote cleaning context each side of the window; the filter's widest neighbour span is 20 days.
    CONTEXT_DAYS = 30

    def __init__(self, client, con, local=False, verbose=False, traded_only=False, end_date=None, cfg=None):
        """end_date: the run window's end (RunWindow.end_date). No bar after it is fetched, not even as
        cleaning context, so no later price reaches a fill. None: no cut."""
        self.client, self.con, self.local, self.verbose = client, con, local, verbose
        self.end_date = end_date
        self.cfg = DATA_CHECKS_V1 if cfg is None else cfg
        self.stale = traded_only and "stale_repeat" in self.cfg
        if self.stale and local:
            raise ValueError("LtpExits: rule S runs on the remote path only; pass local=False")
        self.traded_only, self.zero_volume_moved, self._bar_extra = traded_only, 0, {}
        self.close_basis, self._flips, self.stale_moved = 0, {}, 0
        # One row per symbol (9,900 rows / 9,900 symbols, checked 2026-10-09).
        # Ordered so a symbol with two rows always keeps its latest delisting (the dict keeps the last row).
        rows = self._query("SELECT symbol, delistedDate FROM delisted_companies WHERE delistedDate IS NOT NULL"
                           " ORDER BY symbol, delistedDate")
        self.delisted = {r["symbol"]: date.fromisoformat(str(r["delistedDate"])[:10]) for r in rows or []}
        self.missing = self.filled = self.closed = 0
        self.fills = []

    def _query(self, sql, **kw):
        """client.query with retries: one transient failure must not kill a 25-year run."""
        import re
        import time
        for attempt in range(4):
            try:
                return self.client.query(sql, **kw)
            except Exception as e:
                # A bad query fails the same way every time: don't sleep on it.
                if attempt == 3 or any(k in str(e) for k in ("[SYNTAX_ERROR]", "Binder Error", "Parser Error", "Catalog Error")):
                    raise
                # cr_client raises a 429 as "Rate limited. Retry after Ns" and never retries it itself.
                m = re.search(r"Retry after (\d+)s", str(e))
                time.sleep(max(int(m.group(1)) if m else 0, 5 * (attempt + 1)))

    def fill(self, symbols, entry_prices, exit_prices, entry_date, exit_date, offset_days=0,
             min_entry_price=0.0):
        """Return {symbol: ltp} for names filter_returns would drop only for a missing exit price."""
        want = [s for s in symbols if exit_prices.get(s) is None
                and entry_usable(entry_prices.get(s), min_entry_price)]
        self.missing += len(want)
        if not want:
            return {}
        # The window starts the day AFTER the entry bar, so no print from the entry day can come back as the "exit".
        bars = get_prices(self.con, want, entry_date, offset_days=offset_days, with_epochs=True)
        bounds = {}
        for s in want:
            e = bars.get(s, (None, None))[1]
            if e is None:
                continue
            lo = utc_date(e)
            hi, dd = exit_date, self.delisted.get(s)
            ctx = hi + timedelta(days=self.CONTEXT_DAYS)   # remote cleaning context end
            if self.end_date is not None:
                ctx = min(ctx, self.end_date)
            if dd is None:
                kind = "none"
            elif dd + timedelta(days=LTP_EARLIER_HOLDER_DAYS) >= lo:
                bound = dd + timedelta(days=LTP_DELIST_GRACE_DAYS)
                kind = "applied" if bound < hi else "not_binding"   # applied = the bound cut the window short
                hi, ctx = min(hi, bound), min(ctx, bound)   # no bar past the bound, not even as context
            else:
                kind = "ignored_predates_entry"
            if hi > lo:
                bounds[s] = (lo, hi, kind, ctx)
            else:
                self.closed += 1   # the delisting bound closes the window before it opens: stays dropped
        got = self._last_bars(bounds) if bounds else {}
        out = {}
        for s in bounds:   # caller's order, not the query's: the fills list is reproducible
            if s not in got:
                continue
            bar_epoch, px, src = got[s]
            lo, hi, kind, _ = bounds[s]
            bar = utc_date(bar_epoch)
            if not lo < bar <= hi <= exit_date:
                raise AssertionError(f"LTP bar outside its window: {s} {lo} {bar} {hi}")
            out[s] = px
            self.fills.append({"symbol": s, "entry_date": entry_date.isoformat(),
                               "entry_bar": lo.isoformat(), "entry_price": entry_prices.get(s),
                               "last_bar": bar.isoformat(), "ltp": px,
                               "delisted_date": self.delisted[s].isoformat() if s in self.delisted else None,
                               "delisting_bound": kind, "source": src,
                               "exit_date": exit_date.isoformat()})
            if self.traded_only:
                self.fills[-1]["ltp_close"], self.fills[-1]["ltp_volume"] = self._bar_extra[s]
                alt = self._close_basis(s, bars[s][1], entry_prices.get(s), px, self._bar_extra[s][0])
                if alt is not None:   # the fill sits on the other adjClose basis: book the close's move
                    self.fills[-1].update(ltp=alt, ltp_adj=px, basis="close")
                    out[s] = alt
                    self.close_basis += 1
        self.filled += len(out)
        if self.verbose and want:
            print(f"      LTP: {len(out)}/{len(want)} missing exits filled")
        return out

    def _last_bars(self, bounds):
        """{symbol: (last_bar_epoch, adjClose, "local"|"remote")} with entry_bar_date < bar date <= hi.

        Local: the topic's prices_cache (already through remove_price_oscillations, must span the
        holding period), except names whose delisting bound caps the cleaning context. The topic's
        filter ran over its whole cache, where a reused ticker trading after the delisting can delete
        a genuine final crash, so those names go remote.
        Remote: ONE stock_eod query for each name's bars from CONTEXT_DAYS before the window to its
        context end, the same filter over them, then the same last-bar pick. Bars after hi are
        cleaning context only. A name here has no bar in the exit window, but trading that resumes
        soon after it gives the last bar a later neighbour, so the filter CAN change the fill.
        Tier 1 sees the same neighbours as a whole-series pass; tier 2 counts over the rows fetched.
        """
        # Local only when no delisting bound capped the context: the cache's filter saw bars past it.
        local = {s: b for s, b in bounds.items() if self.local and b[3] >= b[1] + timedelta(days=self.CONTEXT_DAYS)}
        remote = {s: b for s, b in bounds.items() if s not in local}
        pick = self._pick_traded if self.traded_only else self._pick
        if self.traded_only and local:
            self._flips.update(self._basis_flips(self.con, local))
        out = {s: (e, px, "local") for s, (e, px) in pick(self.con, local).items()} if local else {}
        if remote:
            start = lambda lo: lo + timedelta(days=1 - self.CONTEXT_DAYS)
            vals = ",".join("('{}', {}, {})".format(s.replace("'", "''"), utc_epoch(start(lo)),
                                                    utc_epoch(ctx + timedelta(days=1)))
                            for s, (lo, _, _, ctx) in remote.items())
            first = min(start(lo) for lo, _, _, _ in remote.values()).isoformat()
            after = (max(ctx for _, _, _, ctx in remote.values()) + timedelta(days=1)).isoformat()
            cols = "e.symbol, e.dateEpoch, e.adjClose" + (", e.close, e.volume" if self.traded_only else "")
            rows = self._query(f"""
                WITH m(symbol, a, b) AS (VALUES {vals})
                SELECT {cols} FROM stock_eod e JOIN m ON e.symbol = m.symbol
                WHERE e.date >= '{first}' AND e.date < '{after}'
                  AND e.dateEpoch >= m.a AND e.dateEpoch < m.b AND e.adjClose > 0
            """, timeout=600, memory_mb=16384, threads=6) or []
            if rows:
                import duckdb
                tmp = duckdb.connect()   # never the topic's con: its prices_cache stays as it was
                if self.traded_only:
                    tmp.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE,"
                                " close DOUBLE, volume DOUBLE)")
                    tmp.executemany("INSERT INTO prices_cache VALUES (?, ?, ?, ?, ?)",
                                    [(r["symbol"], int(r["dateEpoch"]), r["adjClose"], r.get("close"),
                                      r.get("volume")) for r in rows])
                    # T rule 2: a line that traded inside its LTP window loses its zero-volume rows
                    day_end = lambda d: utc_epoch(d + timedelta(days=1))
                    tmp.execute("CREATE TABLE ltp_win(symbol VARCHAR, lo BIGINT, hi BIGINT)")
                    tmp.executemany("INSERT INTO ltp_win VALUES (?, ?, ?)",
                                    [(s, day_end(lo), day_end(hi)) for s, (lo, hi, _, _) in remote.items()])
                    self.zero_volume_moved += tmp.execute(
                        "DELETE FROM prices_cache WHERE (volume IS NULL OR volume <= 0) AND symbol IN ("
                        "SELECT p.symbol FROM prices_cache p JOIN ltp_win w ON p.symbol = w.symbol"
                        " WHERE p.volume > 0 AND p.trade_epoch >= w.lo AND p.trade_epoch < w.hi)").fetchone()[0]
                    self._flips.update(self._basis_flips(tmp, remote))   # before the filter drops either basis
                    if self.stale:   # rule S over each fill's rows to its window end, after the flips are counted
                        tmp.execute("CREATE TABLE _stale AS " + stale_repeat_sql(
                            "SELECT p.symbol, 0 AS k, p.trade_epoch, p.adjClose, p.close, p.volume FROM prices_cache p"
                            " JOIN ltp_win w ON p.symbol = w.symbol WHERE p.trade_epoch < w.hi",
                            self.cfg["stale_repeat"]["min_run"]))
                        self.stale_moved += tmp.execute("DELETE FROM prices_cache WHERE (symbol, trade_epoch) IN"
                                                        " (SELECT symbol, trade_epoch FROM _stale)").fetchone()[0]
                else:
                    tmp.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE)")
                    tmp.executemany("INSERT INTO prices_cache VALUES (?, ?, ?)",
                                    [(r["symbol"], int(r["dateEpoch"]), r["adjClose"]) for r in rows])
                remove_price_oscillations(tmp, verbose=False)
                out.update({s: (e, px, "remote") for s, (e, px) in pick(tmp, remote).items()})
                tmp.close()
        return out

    def _basis_flips(self, con, bounds):
        """{symbol: reversals}: one row per date of con's prices_cache from the fetched context start to the
        LTP window end; a flip is a day whose ln(adjClose / close) moves more than ln(factor.band upper)
        while ln(close) moves less; a reversal is a flip opposite in sign to the flip before it."""
        if not bounds:
            return {}
        day_end = lambda d: utc_epoch(d + timedelta(days=1))
        lb = math.log(self.cfg["factor"]["band"][1])
        start = lambda lo: utc_epoch(lo + timedelta(days=1 - self.CONTEXT_DAYS))   # the fetched context start
        vals = ",".join("('{}', {}, {})".format(s.replace("'", "''"), start(lo), day_end(hi))
                        for s, (lo, hi, _, _) in bounds.items())
        return dict(con.execute(f"""
            WITH m(symbol, lo, hi) AS (VALUES {vals}),
            d AS (SELECT p.symbol, p.trade_epoch, p.adjClose, p.close FROM prices_cache p JOIN m ON p.symbol = m.symbol
                  WHERE p.trade_epoch >= m.lo AND p.trade_epoch < m.hi AND p.adjClose > 0 AND p.close > 0
                  QUALIFY ROW_NUMBER() OVER (PARTITION BY p.symbol, p.trade_epoch
                                             ORDER BY p.adjClose DESC, p.close DESC) = 1),
            s AS (SELECT symbol, trade_epoch,
                         LN(adjClose / close) - LAG(LN(adjClose / close)) OVER w AS dr,
                         LN(close) - LAG(LN(close)) OVER w AS dc
                  FROM d WINDOW w AS (PARTITION BY symbol ORDER BY trade_epoch)),
            f AS (SELECT symbol, SIGN(dr) AS sg,
                         LAG(SIGN(dr)) OVER (PARTITION BY symbol ORDER BY trade_epoch) AS prev
                  FROM s WHERE ABS(dr) > {lb} AND ABS(dc) <= {lb})
            SELECT symbol, COUNT(*) FILTER (WHERE sg <> prev) FROM f GROUP BY symbol""").fetchall())

    def _close_basis(self, s, entry_epoch, entry_price, px, close):
        """The close-based exit price for a fill that fill_basis repairs, else None."""
        if self._flips.get(s, 0) < self.cfg["fill_basis"]["min_reversals"]:
            return None
        if not (entry_price and entry_price > 0 and px and px > 0 and close and close > 0):
            return None
        if "close" not in {c[0] for c in self.con.execute("DESCRIBE prices_cache").fetchall()}:
            return None
        row = self.con.execute("SELECT close FROM prices_cache WHERE symbol = ? AND trade_epoch = ? AND adjClose = ?"
                               " ORDER BY close DESC NULLS LAST LIMIT 1", [s, entry_epoch, entry_price]).fetchone()
        if not (row and row[0] and row[0] > 0):
            return None
        lo, hi = self.cfg["factor"]["band"]
        if lo <= (px / close) / (entry_price / row[0]) <= hi:
            return None
        return entry_price * close / row[0]

    def _pick_traded(self, con, bounds):
        """_pick for traded_only: the same bar, its close and volume kept in self._bar_extra."""
        day_end = lambda d: utc_epoch(d + timedelta(days=1))
        vals = ",".join("('{}', {}, {})".format(s.replace("'", "''"), day_end(lo), day_end(hi))
                        for s, (lo, hi, _, _) in bounds.items())
        rows = con.execute(f"""
            WITH m(symbol, lo, hi) AS (VALUES {vals})
            SELECT p.symbol, p.trade_epoch, p.adjClose, p.close, p.volume FROM prices_cache p JOIN m ON p.symbol = m.symbol
            WHERE p.trade_epoch >= m.lo AND p.trade_epoch < m.hi AND p.adjClose > 0
            QUALIFY ROW_NUMBER() OVER (PARTITION BY p.symbol ORDER BY p.trade_epoch DESC, p.adjClose DESC,
                                       p.close DESC NULLS LAST, p.volume DESC NULLS LAST) = 1
        """).fetchall()
        self._bar_extra.update({r[0]: (r[3], r[4]) for r in rows})
        return {r[0]: (int(r[1]), r[2]) for r in rows}

    @staticmethod
    def _pick(con, bounds):
        """{symbol: (epoch, adjClose)}: the last bar in con's prices_cache with entry_bar_date < bar date <= hi."""
        day_end = lambda d: utc_epoch(d + timedelta(days=1))   # exclusive end of a day
        vals = ",".join("('{}', {}, {})".format(s.replace("'", "''"), day_end(lo), day_end(hi))
                        for s, (lo, hi, _, _) in bounds.items())
        rows = con.execute(f"""
            WITH m(symbol, lo, hi) AS (VALUES {vals})
            SELECT p.symbol, p.trade_epoch, p.adjClose FROM prices_cache p JOIN m ON p.symbol = m.symbol
            WHERE p.trade_epoch >= m.lo AND p.trade_epoch < m.hi AND p.adjClose > 0
            QUALIFY ROW_NUMBER() OVER (PARTITION BY p.symbol ORDER BY p.trade_epoch DESC, p.adjClose DESC) = 1
        """).fetchall()
        return {r[0]: (int(r[1]), r[2]) for r in rows}

    def results_block(self, exit_method, valid, periods_per_year, risk_free_rate,
                      key="portfolio_return", spy_key="spy_return", fractions=None):
        """Results-JSON block. In both mode, also the LTP series' metrics over the SAME periods/benchmark.
        fractions: as compute_metrics takes them (RunWindow.fractions)."""
        out = {"exit_method": exit_method, **self.provenance()}
        if exit_method == "both":
            from metrics import compute_metrics
            pct = lambda v: round(v * 100, 2) if v is not None else None
            # Cash periods carry no _ltp key: identical under both methods.
            for m, rets in (("drop", [r[key] for r in valid]),
                            ("ltp", [r.get(f"{key}_ltp", r[key]) for r in valid])):
                p = compute_metrics(rets, [r[spy_key] for r in valid], periods_per_year,
                                    risk_free_rate=risk_free_rate, fractions=fractions)["portfolio"]
                out[f"{m}_portfolio"] = {"cagr": pct(p.get("cagr")), "max_drawdown": pct(p.get("max_drawdown")),
                                         "sharpe_ratio": round(p["sharpe_ratio"], 3) if p.get("sharpe_ratio") is not None else None,
                                         "total_return": pct(p.get("total_return")),
                                         "annualized_volatility": pct(p.get("annualized_volatility"))}
                print(f"  {m.upper()} exits: CAGR {out[f'{m}_portfolio']['cagr']}%, "
                      f"MaxDD {out[f'{m}_portfolio']['max_drawdown']}%, Sharpe {out[f'{m}_portfolio']['sharpe_ratio']}")
            print(f"  missing exits {self.missing}, LTP filled {self.filled}")
        return out

    def provenance(self):
        """Counts + every fill, for the results JSON."""
        return {"source": ("local prices_cache, remote stock_eod for delisting-bounded names" if self.local
                           else "remote stock_eod"),
                "delist_grace_days": LTP_DELIST_GRACE_DAYS, "missing_exits": self.missing,
                "ltp_filled": self.filled, "still_missing": self.missing - self.filled,
                "filled_local": sum(1 for f in self.fills if f["source"] == "local"),
                "filled_remote": sum(1 for f in self.fills if f["source"] == "remote"),
                "closed_by_delisting": self.closed,
                "filled_without_delisting_row": sum(1 for f in self.fills if f["delisted_date"] is None),
                "filled_ignoring_delisting_row": sum(1 for f in self.fills
                                                     if f["delisting_bound"] == "ignored_predates_entry"),
                "filled_delisting_not_binding": sum(1 for f in self.fills if f["delisting_bound"] == "not_binding"),
                **({"traded_only": True, "zero_volume_rows_moved": self.zero_volume_moved,
                    "close_basis_fills": self.close_basis} if self.traded_only else {}),
                **({"stale_rows_moved": self.stale_moved} if self.stale else {}),
                "fills": self.fills}


def generate_rebalance_dates(start_year, end_year, frequency, months=None):
    """Generate rebalance dates for any frequency.

    Args:
        start_year: int - first year
        end_year: int - last year (inclusive)
        frequency: str - 'monthly', 'quarterly', 'semi-annual', 'annual'
        months: list[int] or None - override specific months
                e.g. [4] for April-only annual, [1,7] for Jan/Jul semi-annual

    Returns:
        list[date] - sorted rebalance dates (first day of month)
    """
    if months is None:
        if frequency == "monthly":
            months = list(range(1, 13))
        elif frequency == "quarterly":
            months = [1, 4, 7, 10]
        elif frequency == "semi-annual":
            months = [1, 7]
        elif frequency == "annual":
            months = [1]
        else:
            raise ValueError(f"Unknown frequency: {frequency}. "
                             f"Use: monthly, quarterly, semi-annual, annual")

    dates = []
    for year in range(start_year, end_year + 1):
        for month in months:
            d = date(year, month, 1)
            dates.append(d)

    return sorted(dates)


# The run window (METHODOLOGY.md, "Run Window"): a run ends on the latest close every market in it has.
END_DATE_MIN_STUB_DAYS = 7    # a shorter final stub isn't held: the last grid date is a full period's exit
END_DATE_LAG_WARN_DAYS = 5    # a leg whose latest close is further behind the latest leg's warns
DATA_END_LOOKBACK_DAYS = 21
# A good day: each exchange traded at least this share of its median line count (the ratio of data
# check T's closed-day rule, DATA_CHECKS_V1, kept apart so the run window doesn't move with dc versions).
DATA_END_MIN_COVERAGE = 0.5


def window_legs(exchanges_by_leg):
    """{universe: (exchanges, benchmark symbol)}: a run's legs as RunWindow takes them."""
    return {u: (exs, get_local_benchmark(exs)[0]) for u, exs in exchanges_by_leg.items()}


def good_days(client, legs, until, lookback=DATA_END_LOOKBACK_DAYS, ratios=None):
    """{leg: {"YYYY-MM-DD", ...}}: each leg's good days in the lookback days to `until`.

    legs is {name: (exchanges, benchmark_symbol)}. A good day has a bar of the leg's benchmark, and on it
    every exchange of the leg (one with rows in the lookback) traded at least DATA_END_MIN_COVERAGE of its
    median daily count of traded lines (stock_eod rows with volume > 0, as data check T counts them): FMP
    writes holiday rows with copied prices and no volume, and a day still loading has too few lines.
    ratios: traded_ratios' value for the same days, when the caller has it; else one query."""
    ratios, bench_days = ratios or traded_ratios(client, legs, until, lookback)
    return {name: {d for d in bench_days[name]
                   if ratios[name] and all(r.get(d, 0.0) >= DATA_END_MIN_COVERAGE for r in ratios[name].values())}
            for name in legs}


def traded_ratios(client, legs, until, lookback=DATA_END_LOOKBACK_DAYS):
    """({leg: {exchange: {"YYYY-MM-DD": traded lines / median}}}, {leg: benchmark bar days}) over the
    lookback days to `until`, for good_days and scripts/data_end.py, in one query. An exchange with no rows
    is left out."""
    import statistics
    since, until = (until - timedelta(days=lookback)).isoformat(), until.isoformat()
    exchanges = sorted({e for exs, _ in legs.values() for e in exs})
    rows = client.query(f"""
        SELECT 'lines' AS kind, p.exchange AS name, e.date AS d,
               COUNT(DISTINCT e.symbol) FILTER (WHERE e.volume > 0) AS n
        FROM stock_eod e
        JOIN (SELECT DISTINCT symbol, exchange FROM profile WHERE exchange IN ({_sql_list(exchanges)})) p
          ON p.symbol = e.symbol
        WHERE e.date >= '{since}' AND e.date <= '{until}'
        GROUP BY 1, 2, 3
        UNION ALL
        SELECT DISTINCT 'benchmark', symbol, date, NULL FROM stock_eod
        WHERE symbol IN ({_sql_list(sorted({b for _, b in legs.values()}))})
          AND date >= '{since}' AND date <= '{until}' AND adjClose > 0
    """, timeout=300) or []
    per_ex, bench_days = {}, {}
    for r in rows:
        if r["kind"] == "lines":
            per_ex.setdefault(r["name"], {})[str(r["d"])[:10]] = int(r["n"] or 0)
        else:
            bench_days.setdefault(r["name"], set()).add(str(r["d"])[:10])
    ratios = {}
    for name, (exs, _) in legs.items():
        ratios[name] = {}
        for e in exs:
            days = per_ex.get(e)
            med = statistics.median(days.values()) if days else 0
            if med > 0:
                ratios[name][e] = {d: n / med for d, n in days.items()}
    return ratios, {name: bench_days.get(bench, set()) for name, (_, bench) in legs.items()}


class RunWindow:
    """A run's end date and the rebalance grid it implies (METHODOLOGY.md, "Run Window").

    latest(): end_date is the latest day every leg traded (good_days). pinned(): a given date that every
    leg traded (--end-date). typed(): a typed end year (--end-year), as before the run window existed:
    today's grid, today's exits and no new results key. A topic builds one window per run (every leg of a
    --global run shares it) and per leg: for_leg(), grid() before the loop, exit_offset() at each exit,
    mark() on the rows after it, then fractions(), annual() and fields() for the results."""

    def __init__(self, end_date=None, requested=None, data_end_by_market=None, checked_at=None, end_year=None):
        self.end_date, self.requested, self.end_year = end_date, requested, end_year
        self.data_end_by_market, self.checked_at = data_end_by_market, checked_at
        self.data_end = self.partial_exit = self.last_rebalance = None
        self.offset_days = self.period_days = None
        self._grid_done = False

    @property
    def legacy(self):
        """A typed end year, as before the run window: no end date."""
        return self.end_date is None

    @classmethod
    def latest(cls, client, legs, today=None, stream=None, ratios=None):
        """end_date: the latest day before the run (UTC) that is a good day (good_days) for every leg: a
        market still trading already has a bar for the run day, before its close. Each leg's data_end is
        its own latest good day; a leg more than END_DATE_LAG_WARN_DAYS behind the latest one warns.
        ratios: traded_ratios' value up to the day before the run, when the caller has it."""
        import sys
        from datetime import datetime, timezone
        good = good_days(client, legs, (today or datetime.now(timezone.utc).date()) - timedelta(days=1),
                         ratios=ratios)
        empty = sorted(n for n, g in good.items() if not g)
        if empty:
            raise ValueError(f"no good day in the last {DATA_END_LOOKBACK_DAYS} days for {', '.join(empty)}")
        by = {n: max(g) for n, g in good.items()}
        common = set.intersection(*good.values())
        if not common:
            raise ValueError(f"no day in the last {DATA_END_LOOKBACK_DAYS} days is a good day for every leg")
        end, newest = max(common), max(by.values())
        late = sorted(n for n, d in by.items()
                      if (date.fromisoformat(newest) - date.fromisoformat(d)).days > END_DATE_LAG_WARN_DAYS)
        if late:
            print(f"WARNING run window: {', '.join(f'{n} ({by[n]})' for n in late)} more than "
                  f"{END_DATE_LAG_WARN_DAYS} days behind the latest leg ({newest}); every leg ends on {end}",
                  file=stream or sys.stderr)
        if end < min(by.values()):
            print(f"  run window: {end}, the latest day every leg traded "
                  f"(some leg was closed on {min(by.values())})", file=stream or sys.stderr)
        return cls(end_date=date.fromisoformat(end), requested="latest", data_end_by_market=by,
                   checked_at=datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"))

    @classmethod
    def pinned(cls, client, legs, end_date, today=None):
        """end_date as given; it must be before the run day (UTC) and a good day (good_days) for every leg."""
        from datetime import datetime, timezone
        if end_date >= (today or datetime.now(timezone.utc).date()):
            raise ValueError(f"--end-date {end_date}: not before the run day, and a market still trading "
                             "has a bar for it before its close")
        good = good_days(client, legs, end_date)
        bad = sorted(n for n, g in good.items() if end_date.isoformat() not in g)
        if bad:
            raise ValueError(f"--end-date {end_date}: not a good day (a benchmark bar and enough lines traded) "
                             f"for {', '.join(bad)}")
        return cls(end_date=end_date, requested=end_date.isoformat())

    @classmethod
    def typed(cls, end_year=None):
        """A legacy window: grid() ends in end_year as generate_rebalance_dates does. Without end_year it
        only prices exits and writes rows as before (a topic loop's default)."""
        return cls(end_year=end_year)

    @classmethod
    def from_args(cls, args, client, exchanges_by_leg):
        """From add_end_date_arg's flags (--end-year, else --end-date: a date, or latest), for the run's legs
        as {universe: exchanges}."""
        if getattr(args, "end_year", None) is not None:
            return cls.typed(args.end_year)
        legs = window_legs(exchanges_by_leg)
        if args.end_date != "latest":
            return cls.pinned(client, legs, args.end_date)
        return cls.latest(client, legs)

    def for_leg(self, name):
        """This window for one leg: its own data_end, and a grid of its own."""
        w = copy.copy(self)
        w.data_end = (self.data_end_by_market or {}).get(name)
        w.partial_exit = w.last_rebalance = w.offset_days = w.period_days = None
        w._grid_done = False
        return w

    def grid(self, start_year, frequency, months=None, offset_days=1):
        """Rebalance dates, the final exit last, so `for i in range(len(dates) - 1)` loops run as before.

        The grid stops at the last grid date whose execution day (the date plus offset_days) is on or
        before end_date. That date is the last rebalance, held to end_date, when end_date is at least
        END_DATE_MIN_STUB_DAYS after it: end_date is then the final exit (partial_exit). Otherwise it's
        the final exit of a full period."""
        if self.legacy:
            return generate_rebalance_dates(start_year, self.end_year, frequency, months)
        end = self.end_date
        every = generate_rebalance_dates(start_year, end.year + 1, frequency, months)
        dates = [d for d in every if d + timedelta(days=offset_days) <= end]
        if not dates:
            raise ValueError(f"no rebalance date from {start_year} executes by {end}")
        last = dates[-1]
        self._grid_done = True
        if (end - last).days < END_DATE_MIN_STUB_DAYS:
            self.partial_exit = None
            return dates
        self.partial_exit, self.last_rebalance, self.offset_days = end, last, offset_days
        self.period_days = (every[len(dates)] - last).days
        return dates + [end]

    def exit_offset(self, exit_date, offset_days):
        """The offset to price an exit with: 0 (the close on end_date) at end_date, else offset_days. Only
        the partial exit falls on end_date: a full period's exit executes on or before it."""
        return 0 if self.end_date is not None and exit_date == self.end_date else offset_days

    def fetch_end(self, d, days):
        """End of the fetch window [d, d + days], cut at end_date so no later bar reaches the cache."""
        e = d + timedelta(days=days)
        return e if self.end_date is None else min(e, self.end_date)

    def held_days(self):
        """The partial period's calendar days, from its execution day to end_date."""
        return (self.partial_exit - self.last_rebalance - timedelta(days=self.offset_days)).days

    def fraction(self):
        """The partial period's share of a full period: held_days over the full period's grid days, 6 dp
        (the metrics use this rounded value)."""
        return round(self.held_days() / self.period_days, 6)

    def _gridded(self):
        if not self._grid_done:
            raise RuntimeError("RunWindow: call grid() on this leg's window first")

    def mark(self, results):
        """Set each period_data row's partial flag (and the partial row's fraction) in place, by its
        exit_date: one call after the loop, so no append site can miss it. A legacy window adds nothing."""
        if self.legacy:
            return results
        self._gridded()
        end = self.partial_exit.isoformat() if self.partial_exit is not None else None
        for r in results:
            r["partial"] = r["exit_date"] == end
            if r["partial"]:
                r["fraction"] = self.fraction()
        return results

    def fractions(self, rows):
        """compute_metrics' fractions for rows (None on a legacy window, so today's path runs). Raises when
        a row wasn't marked."""
        if self.legacy:
            return None
        if any("partial" not in r for r in rows):
            raise ValueError("RunWindow.fractions: a row without its partial flag (call mark() on the results)")
        return [r["fraction"] if r["partial"] else 1.0 for r in rows]

    def annual(self, valid, periods_per_year, key="portfolio_return", bench_key="spy_return"):
        """(annual_returns, partial_year) over the measured rows: metrics.annual_with_partial, or on a legacy
        window compute_annual_returns as before and None."""
        from metrics import annual_with_partial, compute_annual_returns
        args = ([r[key] for r in valid], [r[bench_key] for r in valid], [r["rebalance_date"] for r in valid])
        if self.legacy:
            return compute_annual_returns(*args, periods_per_year), None
        return annual_with_partial(*args, [r["exit_date"] for r in valid], self.fractions(valid), periods_per_year)

    def priced_to(self, con, benchmark_symbol, valid, offset_days):
        """The date of the close the last measured exit uses: the benchmark's exit bar of the last measured
        row. That's end_date when the partial period is measured, and the bar after the last grid date
        when the stub was under END_DATE_MIN_STUB_DAYS. None on a legacy window."""
        if self.legacy or not valid:
            return None
        x = date.fromisoformat(valid[-1]["exit_date"])
        bar = get_prices(con, [benchmark_symbol], x, offset_days=self.exit_offset(x, offset_days), with_epochs=True)
        return utc_date(bar[benchmark_symbol][1]).isoformat() if benchmark_symbol in bar else None

    def fields(self, con, benchmark_symbol, valid, periods_per_year, partial_year, offset_days):
        """The run window's results keys for a leg (METHODOLOGY.md, "Run Window"), `years` (1 dp: the span)
        among them; {} on a legacy window, whose `years` build_output already wrote. valid: the measured
        rows; partial_year: annual()'s second value; con, benchmark_symbol and offset_days for priced_to."""
        if self.legacy:
            return {}
        self._gridded()
        from metrics import span_years
        fr = self.fractions(valid)
        span = span_years(fr, periods_per_year)
        pct = lambda v: round(v * 100, 2)
        part = None
        if any(r["partial"] for r in valid):   # the partial period, when it's measured
            part = {"rebalance_date": self.last_rebalance.isoformat(),
                    "entry_day": (self.last_rebalance + timedelta(days=self.offset_days)).isoformat(),
                    "exit_date": self.partial_exit.isoformat(),
                    "days": self.held_days(), "period_days": self.period_days, "fraction": self.fraction()}
        py = None
        if partial_year is not None:
            py = {k: partial_year[k] for k in ("year", "start", "end", "periods", "year_fraction")}
            py.update({"portfolio": pct(partial_year["portfolio"]), "spy": pct(partial_year["benchmark"]),
                       "excess": pct(partial_year["excess"])})
        return {"years": round(span, 1), "end_date_requested": self.requested, "end_date": self.end_date.isoformat(),
                "priced_to": self.priced_to(con, benchmark_symbol, valid, offset_days),
                "data_end": self.data_end, "data_end_by_market": self.data_end_by_market,
                "data_end_checked_at": self.checked_at,
                "full_periods": sum(1 for f in fr if f == 1), "span_years": round(span, 6),
                "partial_period": part, "partial_year": py}


def with_partial_year(annual, partial_year):
    """annual (compute_annual_returns' rows) plus partial_year labelled '<year>p', for a printed table."""
    return annual + ([{**partial_year, "year": f"{partial_year['year']}p"}] if partial_year else [])


def get_benchmark_tickers(exchanges, factor_type=None):
    """Get benchmark ticker symbols for a set of exchanges.

    Args:
        exchanges: list[str] or None - exchange codes (e.g. ["BSE", "NSE"])
        factor_type: str or None - "value", "quality", "small_cap", "momentum"

    Returns:
        dict[str, str] - {"SPY": "S&P 500", "INDA": "India", "IWD": "Value Factor"}
    """
    benchmarks = {"SPY": "S&P 500"}

    # Add factor benchmark
    if factor_type and factor_type in FACTOR_BENCHMARKS:
        ticker = FACTOR_BENCHMARKS[factor_type]
        benchmarks[ticker] = f"{factor_type.replace('_', ' ').title()} Factor"

    # Add regional benchmarks
    if exchanges:
        seen = set()
        for ex in exchanges:
            ticker = REGIONAL_BENCHMARKS.get(ex)
            if ticker and ticker not in benchmarks and ticker not in seen:
                seen.add(ticker)
                benchmarks[ticker] = f"Regional ({ex})"

    return benchmarks


def remove_price_oscillations(con, table_name="prices_cache", verbose=True,
                              spike_threshold=2.0, mild_threshold=1.3,
                              min_mild_count=5, max_neighbor_gap_days=10):
    """Remove rows with oscillating adjClose from a DuckDB price table.

    FMP's EOD data contains bad rows where adjClose spikes for 1-2 days then
    reverts. These are phantom holiday rows or broken split adjustments.
    Legitimate stock splits don't revert — the adjustment factor changes permanently.

    Two-tier detection (single pass, no iteration):
      Tier 1 (spike_threshold, default 2.0x): Any spike+revert is flagged.
        A 100%+ move that fully reverts in 1-2 days is always bad data.
      Tier 2 (mild_threshold, default 1.3x): Only flagged if the symbol has
        >= min_mild_count such oscillations. Catches BSAC-style persistent
        oscillation (30-40% flips, 70+ times) without flagging legitimate
        earnings-day volatility.

    Detection uses ±1 and ±2 neighbor windows:
      ±1: adjClose[N]/adjClose[N-1] spikes AND adjClose[N-1] ≈ adjClose[N+1]
      ±2: adjClose[N] far from both adjClose[N-2] and adjClose[N+2], which agree

    Neighbours must be TEMPORALLY adjacent (max_neighbor_gap_days), because a
    spike+revert is by definition a 1-2 day event. Many backtests fetch prices
    only in short windows around each rebalance date, so LAG/LEAD rows straddle
    year-long gaps. Without this guard, tier 2 fires at every window boundary
    where a stock moved 30-100% over the intervening year, and any symbol with
    >= min_mild_count such years has its window-boundary rows deleted. That
    silently removed legitimate rows for steady compounders (verified on
    BMW.DE, MUV2.DE and RWE.DE, none of which oscillate) and could empty a
    symbol's entire window, dropping it from that rebalance. On continuously
    fetched series every neighbour is already adjacent, so the guard is a no-op.

    Args:
        con: duckdb.Connection with price table loaded
        table_name: str - DuckDB table name (default "prices_cache")
        verbose: bool - print summary
        spike_threshold: float - tier 1 threshold (default 2.0 = 100% move)
        mild_threshold: float - tier 2 threshold (default 1.3 = 30% move)
        min_mild_count: int - minimum mild oscillations per symbol (default 5)
        max_neighbor_gap_days: int - maximum calendar-day span between the two
            outer neighbours for a comparison to count (default 10, which
            absorbs weekends and holiday closures)

    Returns:
        dict with keys: rows_removed, symbols_affected, rows_before, rows_after
    """
    try:
        rows_before = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
    except Exception:
        return {"rows_removed": 0, "symbols_affected": 0, "rows_before": 0, "rows_after": 0}

    # Determine date column name
    date_col = None
    for col in ["trade_epoch", "trade_date", "dateEpoch"]:
        try:
            con.execute(f"SELECT {col} FROM {table_name} LIMIT 0")
            date_col = col
            break
        except Exception:
            continue
    if not date_col:
        return {"rows_removed": 0, "symbols_affected": 0,
                "rows_before": rows_before, "rows_after": rows_before}

    st = spike_threshold
    inv_st = 1.0 / st
    mt = mild_threshold
    inv_mt = 1.0 / mt

    # Seconds-since-epoch form of the date column, so neighbour gaps are
    # measurable whether the caller stored an epoch int or a real DATE.
    try:
        col_type = (con.execute(
            f"SELECT typeof({date_col}) FROM {table_name} LIMIT 1"
        ).fetchone() or [""])[0].upper()
    except Exception:
        col_type = ""
    if col_type.startswith("DATE") or col_type.startswith("TIMESTAMP"):
        dt_secs = f"epoch(CAST({date_col} AS TIMESTAMP))"
    else:
        dt_secs = f"CAST({date_col} AS BIGINT)"

    gap1 = int(max_neighbor_gap_days) * 86400          # span across p1..n1
    gap2 = int(max_neighbor_gap_days) * 2 * 86400      # span across p2..n2

    # Build neighbor table once (prices AND their timestamps). adjClose breaks ties between
    # duplicate bars, so the neighbours (and the rows removed) are the same every run.
    w = f"PARTITION BY symbol ORDER BY {date_col}, adjClose"
    for t in ["_nb", "_tier1", "_mild_all", "_tier2", "_bad_rows"]:   # leftovers of a call that raised
        con.execute(f"DROP TABLE IF EXISTS {t}")
    con.execute(f"""
        CREATE TEMPORARY TABLE _nb AS
        SELECT symbol, {date_col} AS dt, adjClose,
            LAG(adjClose, 1) OVER ({w}) AS p1,
            LEAD(adjClose, 1) OVER ({w}) AS n1,
            LAG(adjClose, 2) OVER ({w}) AS p2,
            LEAD(adjClose, 2) OVER ({w}) AS n2,
            LAG({dt_secs}, 1) OVER ({w}) AS pt1,
            LEAD({dt_secs}, 1) OVER ({w}) AS nt1,
            LAG({dt_secs}, 2) OVER ({w}) AS pt2,
            LEAD({dt_secs}, 2) OVER ({w}) AS nt2
        FROM {table_name}
        WHERE adjClose > 0
    """)

    # Tier 1: definite spikes (>= spike_threshold, always flagged)
    con.execute(f"""
        CREATE TEMPORARY TABLE _tier1 AS
        SELECT symbol, dt FROM _nb
        WHERE
            (p1 > 0 AND n1 > 0
             AND nt1 - pt1 <= {gap1}
             AND (adjClose / p1 > {st} OR adjClose / p1 < {inv_st})
             AND n1 / p1 BETWEEN 0.5 AND 2.0)
            OR
            (p2 > 0 AND n2 > 0
             AND nt2 - pt2 <= {gap2}
             AND (adjClose / p2 > {st} OR adjClose / p2 < {inv_st})
             AND (adjClose / n2 > {st} OR adjClose / n2 < {inv_st})
             AND n2 / p2 BETWEEN 0.5 AND 2.0)
    """)

    # Tier 2: mild oscillations (>= mild_threshold, only if symbol has enough)
    con.execute(f"""
        CREATE TEMPORARY TABLE _mild_all AS
        SELECT symbol, dt FROM _nb
        WHERE (
            (p1 > 0 AND n1 > 0
             AND nt1 - pt1 <= {gap1}
             AND (adjClose / p1 > {mt} OR adjClose / p1 < {inv_mt})
             AND n1 / p1 BETWEEN 0.5 AND 2.0)
            OR
            (p2 > 0 AND n2 > 0
             AND nt2 - pt2 <= {gap2}
             AND (adjClose / p2 > {mt} OR adjClose / p2 < {inv_mt})
             AND (adjClose / n2 > {mt} OR adjClose / n2 < {inv_mt})
             AND n2 / p2 BETWEEN 0.5 AND 2.0)
        )
        AND (symbol, dt) NOT IN (SELECT symbol, dt FROM _tier1)
    """)

    # Keep only mild rows from symbols with >= min_mild_count oscillations
    con.execute(f"""
        CREATE TEMPORARY TABLE _tier2 AS
        SELECT m.symbol, m.dt
        FROM _mild_all m
        JOIN (
            SELECT symbol FROM _mild_all GROUP BY symbol HAVING COUNT(*) >= {min_mild_count}
        ) freq ON m.symbol = freq.symbol
    """)

    # Combine and delete
    con.execute(f"""
        CREATE TEMPORARY TABLE _bad_rows AS
        SELECT symbol, dt FROM _tier1
        UNION
        SELECT symbol, dt FROM _tier2
    """)

    bad_count = con.execute("SELECT COUNT(*) FROM _bad_rows").fetchone()[0]
    bad_symbols = con.execute("SELECT COUNT(DISTINCT symbol) FROM _bad_rows").fetchone()[0]

    if bad_count > 0:
        tier1_count = con.execute("SELECT COUNT(*) FROM _tier1").fetchone()[0]
        tier2_count = con.execute("SELECT COUNT(*) FROM _tier2").fetchone()[0]

        con.execute(f"""
            DELETE FROM {table_name}
            WHERE (symbol, {date_col}) IN (SELECT symbol, dt FROM _bad_rows)
        """)

        if verbose:
            print(f"  Price oscillation filter: removed {bad_count} bad rows "
                  f"across {bad_symbols} symbols "
                  f"(tier1: {tier1_count} rows >{spike_threshold}x, "
                  f"tier2: {tier2_count} rows >{mild_threshold}x with >={min_mild_count}/sym) "
                  f"({rows_before} → {rows_before - bad_count} rows)")

    # Cleanup temp tables
    for t in ["_nb", "_tier1", "_mild_all", "_tier2", "_bad_rows"]:
        con.execute(f"DROP TABLE IF EXISTS {t}")

    rows_after = rows_before - bad_count

    return {
        "rows_removed": bad_count,
        "symbols_affected": bad_symbols,
        "rows_before": rows_before,
        "rows_after": rows_after,
    }


def validate_price_data(con, max_price_ratio=1000, verbose=True):
    """Check prices_cache for data quality issues. Returns list of flagged symbols.

    Flags stocks where max(adjClose)/min(adjClose) > max_price_ratio, which
    indicates broken split adjustments (e.g. unadjusted stock splits on ASX/SAO).

    Non-blocking: prints warnings and returns flags for caller to handle.

    Args:
        con: duckdb.Connection with prices_cache table loaded
        max_price_ratio: float - flag symbols exceeding this max/min ratio (default 1000)
        verbose: bool - print warnings for flagged symbols

    Returns:
        list[dict] - flagged symbols with keys: symbol, min_price, max_price, ratio
    """
    try:
        rows = con.execute(f"""
            SELECT symbol,
                   MIN(adjClose) AS min_price,
                   MAX(adjClose) AS max_price,
                   MAX(adjClose) / NULLIF(MIN(adjClose), 0) AS price_ratio
            FROM prices_cache
            WHERE adjClose > 0
            GROUP BY symbol
            HAVING MAX(adjClose) / NULLIF(MIN(adjClose), 0) > {max_price_ratio}
            ORDER BY price_ratio DESC
        """).fetchall()
    except Exception:
        return []

    flagged = []
    for sym, min_p, max_p, ratio in rows:
        flagged.append({
            "symbol": sym,
            "min_price": round(min_p, 4),
            "max_price": round(max_p, 4),
            "ratio": round(ratio, 1),
        })

    if flagged and verbose:
        print(f"\n  WARNING: {len(flagged)} symbols with suspicious price ratios (>{max_price_ratio}x):")
        for f in flagged[:10]:
            print(f"    {f['symbol']}: ${f['min_price']} -> ${f['max_price']} ({f['ratio']}x)")
        if len(flagged) > 10:
            print(f"    ... and {len(flagged) - 10} more")

    return flagged


# ---------------------------------------------------------------------------
# DATA CHECKS dc-1: data checks in place of the 200% single-return cap, for the topics that opt
# in (gate 15's DATA_CHECKS_TOPICS in scripts/verify_floor_guard.py holds the list).
# Every other topic calls none of this and keeps filter_returns' max_single_return=2.0.
#
#   T traded bars   clean_price_cache(): closed-day rows, zero-volume rows of lines that traded in
#                   the same window, flat lines with no volume and non-positive prices leave the cache
#                   before remove_price_oscillations; then a thin class's replacement bar off its liquid
#                   sibling's scale.
#                   LtpExits(traded_only=True) applies rule 2 to fills.
#   N NVDR twins    mark_nvdr_twins() and isin_dedup_sql(twin_key=True).
#   M market cap    load_cap_check() and cap_used_sql() at every market-cap floor.
#   F factor flags  DataChecks records drift and splits. dc-3 books reviewed window exits from FACTOR_HAND.
#                   dc-4 bounds unlisted window flags together and adds FACTOR_HAND_V4 and FILL_HAND.
#   L large moves   DataChecks lists every kept window-bar holding with |ln(1+r)| >= ln 2.
#   S stale repeats dc-2 on (DATA_CHECKS_V2): a run of identical traded rows keeps its first row, in
#                   clean_price_cache() and in LtpExits(traded_only=True, cfg=...) fills.
#   Signal prices   dc-5: build_signal_prices() checks ranking bars against earlier dates, leaving the
#                   price cache for entry, exit and dedup.
# All thresholds live in DATA_CHECKS_V1 to DATA_CHECKS_V5 (dc-1 to dc-5, DATA_CHECKS_BY_VERSION); every results
# file carries its own version's.
# ---------------------------------------------------------------------------

DATA_CHECKS_V1 = {
    "version": "dc-1",
    "fetch_window_days": 11,
    "closed_day_ratio": 0.5,
    "closed_day_min_ref": 20,
    "closed_day_min_other_dates": 3,
    "closed_day_skip": ("a date is not tested when its window has fewer than 3 other dates or their median "
                        "traded count is under 20; closed_day_test_skipped counts windows with such a date"),
    "zero_volume": ("moved when the same line has a traded row in the same window, or when the line has none "
                    "and its close changes on fewer than no_volume_min_changes days there, day over day in date "
                    "order (a flat line, or a stale quote that steps once, with no volume is not buyable); a line "
                    "with no traded row whose close changes on that many days or more keeps every row"),
    "no_volume_min_changes": 2,
    "nonpositive_price": "rows with adjClose NULL or <= 0 moved",
    "sibling": {"min_shared_fy": 2, "gap": 1.25, "ref_days": 400, "ref_min_days": 5, "ref_min_windows": 2,
                "stable_share": 0.8,
                "rule": ("siblings are lines that carry an identical FY key_metrics cap in min_shared_fy FYs or "
                         "more; a line is tested in a window only when T moved a row before its first remaining "
                         "row there (the anchor: the earliest moved row), and only against a thicker sibling "
                         "(median close x volume over the reference days); ref = the median of the per-window "
                         "median close ratios over the cache's other windows within ref_days (one window each "
                         "side on an annual leg), with ref_min_windows windows, ref_min_days traded days of both, "
                         "stable_share of those days within gap of ref, and the anchor's ratio within gap of ref; "
                         "from the first remaining row, a row more than gap from both ref and the anchor's ratio, "
                         "for every sibling that can test it, moves; the first row on scale or untestable stops "
                         "it")},
    "benchmarks_exempt": True,
    "twins": ("SET X-R.BK takes X.BK's ISIN as its security key when X.BK is in the leg, the ISINs share "
              "characters 1 to 6 and character 10 of the NVDR's is R; within a key: buyable at entry, then "
              "the ordinary line, then isActivelyTrading, home currency, symbol"),
    "cap": {"pf_min": 3.0, "turnover_max": 1e-4, "bars": 20, "lookback_days": 45, "min_traded_bars": 10,
            "k_min": 3.0, "eps_min": 0.05, "net_income_min": 1e6, "k_tol": 1.5, "split_max": 1e4,
            "split_min": 2.0, "split_dup_days": 120, "share_tol": 1.5, "share_step": [0.5, 2.0], "lower_only": True,
            "order": ("gate on pf or the later consolidations; turnover over every line with the same FY cap "
                      "(lines that share an identical FY cap in sibling.min_shared_fy FYs or more); k within "
                      "k_tol of pf lowers first and turnover is tested on the lowered cap; a failing cap is "
                      "lowered by the divisor (and k) when turnover clears on the lowered cap, else "
                      "ineligible; a k that disagrees with pf keeps turnover-then-k; unknown turnover lowers; "
                      "the divisor needs evidence beyond the split records: a measured price factor P (raw "
                      "close against stock_eod at the period end, or the same line's nearest FY with no split "
                      "record between) of pf_min or more gives P times the later forward splits, a P under "
                      "pf_min gives P times the records FMP's FY share count was restated for, no P gives the "
                      "records at which that count steps; a record repeating the ratio of a record kept within "
                      "split_dup_days before it counts once; a row is only made ineligible when pf opened the "
                      "gate and every line of its group has bars in the lookback, else a failing cap lowers; a "
                      "failing row whose divisor is within 1e-9 of 1 keeps FMP's cap as unchecked, counted in "
                      "cap_rows_flagged")},
    "factor": {"band": [1 / 1.05, 1.15], "split_min": 2.0, "mode": "flag only: no price or return is changed"},
    "fill_basis": {"min_reversals": 2,
                   "rule": ("an LTP fill books its close over the entry close (basis 'close') when the line's "
                            "adjClose / close flips by more than factor.band's upper bound on consecutive rows "
                            "while the close moves less than that bound, the flips reverse direction "
                            "min_reversals times or more from the fetched context to the window end, and the "
                            "fill's drift against the entry bar leaves factor.band")},
    "large_move_log": math.log(2),
}

# dc-2: dc-1 plus rule S. A topic opts in at its rerun, so a topic published on dc-1 keeps its files.
DATA_CHECKS_V2 = {**DATA_CHECKS_V1, "version": "dc-2", "stale_repeat": {
    "min_run": 4,
    "rule": ("in date order over one line's traded rows (volume > 0 and adjClose > 0, one row per date, zero-volume "
             "rows skipped), a run is consecutive rows with the same close and the same volume; in a run of min_run "
             "rows or more every row after the first is untraded (a feed printing its last real bar again, as "
             "PTNM's halt from 2025-10-03 or a market's holiday): T moves those rows from each window after "
             "nonpositive_price, and an LTP fill (traded_only) loses them over its rows to the exit window's end, "
             "so it lands on the run's first row, the last real trade")}}


def stale_repeat_sql(rows, min_run):
    """Rule S (DATA_CHECKS_V2["stale_repeat"]) as SQL: (symbol, k, trade_epoch) of every traded row after the
    first in a run of min_run or more. `rows` is SQL with symbol, k (the partition: T's window, or one per
    fill), trade_epoch, adjClose, close and volume."""
    return f"""
        WITH one AS (
            SELECT symbol, k, trade_epoch, close, volume FROM (
                SELECT symbol, k, trade_epoch, close, volume,
                       ROW_NUMBER() OVER (PARTITION BY symbol, k, trade_epoch
                                          ORDER BY adjClose DESC, close DESC NULLS LAST, volume DESC) AS rn
                FROM ({rows}) x WHERE volume > 0 AND adjClose > 0) y WHERE rn = 1),
        brk AS (
            SELECT *, CASE WHEN close = LAG(close) OVER w AND volume = LAG(volume) OVER w THEN 0 ELSE 1 END AS b
            FROM one WINDOW w AS (PARTITION BY symbol, k ORDER BY trade_epoch)),
        run AS (
            SELECT *, SUM(b) OVER (PARTITION BY symbol, k ORDER BY trade_epoch ROWS UNBOUNDED PRECEDING) AS r
            FROM brk),
        pos AS (
            SELECT *, COUNT(*) OVER (PARTITION BY symbol, k, r) AS n,
                   ROW_NUMBER() OVER (PARTITION BY symbol, k, r ORDER BY trade_epoch) AS i FROM run)
        SELECT symbol, k, trade_epoch FROM pos WHERE n >= {int(min_run)} AND i > 1"""


# dc-3: dc-2 plus check F's hand list. Every band flag whose close-basis swap moves its leg's excess by
# review_min_pp or more has an entry: (symbol, rebalance date, exit date, kind, booked return, range, the adjClose
# return it was checked against, the topic/legs it was found in, evidence). Kinds: "rebuilt" books the rebuilt
# return (traded close plus the cash paid, on the close's basis, reinvested at the ex-date close; a range books
# its midpoint), "real" leaves the adjClose return, "kept" was reviewed and can't be rebuilt (adjClose stands).
FACTOR_HAND = (
    ("AKSO.OL", "2024-10-01", "2025-01-01", "real", None, None, 0.359462, ("deleveraging/OSL",),
     "NOK 21 extraordinary dividend ex 2024-11-25 (41.7% of the close), the close falling 40.8% that day"),
    ("DLAR.L", "2008-07-01", "2009-07-01", "rebuilt", None, (0.0157, 0.0538), 1.51701, ("asset-growth/LSE",),
     "De La Rue's 2008 return of cash, 305p a share with a 25-for-39 consolidation that keeps the price level: "
     "the close steps up when the new shares deal and adjClose books the cash on top; priced from the new "
     "shares' first open and close with the cash and the ordinary dividends (asset-growth README, PR #35)"),
    ("3003.SR", "2020-07-01", "2021-07-01", "rebuilt", 0.5891, None, 2.05322,
     ("asset-growth/SAU", "cyclical-timing/SAU"),
     "City Cement's 2020 capital cut cancelled one share in 3.85 at SAR 10 each; adjClose books SAR 10 on every "
     "share and the close treats the cut as a reverse split; with the cash per share held and the ordinary "
     "dividends (asset-growth README, PR #35)"),
    ("ABG.JO", "2013-07-01", "2013-10-01", "rebuilt", 0.0100, None, -0.56947, ("deleveraging/JNB",),
     "adjClose / close alternates between two bases (five steps of 0.85 in log, the up-steps on zero-volume rows); "
     "close plus the 350c dividend ex 2013-09-09, the close falling 2.8% that day"),
    ("KINV-B.ST", "2014-07-01", "2015-07-01", "rebuilt", -0.0499, None, 0.704348, ("asset-growth/STO",),
     "the 2015-05-19 dividend row is about 20 times Kinnevik's real SEK 7 redemption on the same basis, the close "
     "flat that day; the A line's return, whose factor moves by the real payout (asset-growth README, PR #35)"),
    ("TSG.JO", "2011-10-01", "2012-01-01", "rebuilt", 0.0829, None, -0.395584, ("deleveraging/JNB",),
     "two adjClose bases (five steps of 0.58 in log, up-steps on zero-volume rows); close plus the 20c dividend"),
    ("KINV-B.ST", "2020-07-01", "2021-07-01", "rebuilt", 1.3151, None, 2.50489, ("asset-growth/STO",),
     "the 2020-08-25 dividend row copies the 2014 one (the real event was a SEK 7 redemption); the A line's "
     "return with the 2021 Zalando distribution in kind reinvested at its ex-date close (asset-growth README, "
     "PR #35)"),
    ("SCHB.OL", "2024-04-01", "2024-07-01", "real", None, None, 0.192835, ("deleveraging/OSL",),
     "Schibsted's NOK 77.10 extraordinary dividend ex 2024-05-30, the close falling 19.7%"),
    ("CRDA.L", "2005-07-01", "2006-07-01", "rebuilt", 0.2314, None, 1.03534, ("asset-growth/LSE",),
     "two adjClose bases (five steps of about 0.52 in log, two of the up-steps on zero-volume rows); close plus "
     "the 4.6p and 9.5p dividends"),
    ("0127.HK", "2016-07-01", "2017-07-01", "real", None, None, 0.243047, ("asset-growth/HKSE",),
     "four special dividends (HK$2.10, 3.23, 2.00, 2.91), the close falling by each on its ex-date"),
    ("SCHA.OL", "2024-04-01", "2024-07-01", "real", None, None, 0.179918, ("deleveraging/OSL",),
     "Schibsted's NOK 77.10 extraordinary dividend ex 2024-05-30, the close falling 16.8%"),
    ("1428.HK", "2024-07-01", "2025-07-01", "real", None, None, 4.80272, ("asset-growth/HKSE",),
     "HK$0.33 dividend ex 2024-08-21 (18.0% of the close), the close falling 19.1%"),
    ("CRDA.L", "2006-07-01", "2007-07-01", "rebuilt", 0.4581, None, -0.120111, ("cyclical-timing/LSE",),
     "the 2005 holding's two adjClose bases switching back (0.50 in log); close plus the 4.9p and 10.2p dividends"),
    ("LIGT3.SA", "2008-07-01", "2009-07-01", "rebuilt", 0.8803, None, 1.10997, ("asset-growth/SAO",),
     "the 2009-03-19 factor step implies a 17.8% payout against a R$1.945 (7.6%) dividend, the close falling "
     "9.5% that day; close plus the dividend"),
    ("ETP", "2014-07-01", "2015-07-01", "rebuilt", -0.0191, None, -0.749416, ("cyclical-timing/NYSE_NASDAQ_AMEX",),
     "two adjClose bases (flips of about 1.4 in log) and dividend rows of another security (monthly 0.07); close "
     "plus Energy Transfer Partners' own quarterly distributions from its 8-Ks: $0.955 ex 2014-07-31, $0.975 ex "
     "2014-10-30, $0.995 ex 2015-02-04, $1.015 ex 2015-05-06"),
    ("ELM.L", "2001-07-01", "2001-10-01", "rebuilt", -0.4316, None, -0.0123491, ("deleveraging/LSE",),
     "two adjClose bases (0.553 in log, 25 times in three months); the close falls from 63.6 to 51.7 and to 36 "
     "after September 11, with no cash paid"),
    ("600997.SS", "2006-01-01", "2006-04-01", "rebuilt", 0.1111, None, 0.548673, ("deleveraging/SHZ_SHH",),
     "halted 2005-12-19 to 2006-01-11 for the share-structure reform; 2006-01-12, the entry bar, already trades "
     "after the bonus (close 2.99 to 2.61) but its adjClose sits on the pre-reform basis, so adjClose credits "
     "the bonus to a holder who bought after it; close return, no cash paid"),
    ("SDF.DE", "2002-07-01", "2003-07-01", "rebuilt", -0.0937, None, 0.0858896, ("cyclical-timing/XETRA",),
     "two adjClose bases (0.565 in log); close plus the EUR 1 dividend of 2003-05-08 on the close's basis (0.237)"),
    ("PETR3.SA", "2022-07-01", "2023-07-01", "real", None, None, 0.684798, ("asset-growth/SAO",),
     "four Petrobras dividends (17.3%, 11.1%, 10.0%, 5.2% of the close), the close falling by each"),
    ("RAM.BK", "2017-10-01", "2018-01-01", "rebuilt", 0.0130, None, -0.778537, ("deleveraging/SET",),
     "two adjClose bases (1.52 in log, about 30 steps on zero- or thin-volume rows); close plus the THB 8 "
     "dividend on the close's basis (0.08)"),
    ("1919.HK", "2022-07-01", "2023-07-01", "real", None, None, 0.0597015, ("cyclical-timing/HKSE",),
     "COSCO Shipping special dividends (22.5%, 17.6% of the close), the close falling by each"),
    ("000423.SZ", "2006-07-01", "2007-07-01", "real", None, None, 3.87437, ("defensive-quality/SHZ_SHH",),
     "halted 2007-05-15 to 06-01 for the share-structure reform, which gave holders 4 bonus shares per 10; the "
     "close is unadjusted across it: 1.4 x 28.20 against 12.47 is +217%, as adjClose's +220%"),
    ("1171.HK", "2023-07-01", "2024-07-01", "rebuilt", 0.3732, None, 0.470845, ("cyclical-timing/HKSE",),
     "HK$4.6734 per H share with 5 bonus shares per 10 (ex 2023-07-05) and HK$1.6352 with 3 per 10 (ex "
     "2024-06-26), per the HKEX notices; the close is adjusted for both bonuses, but the factor over-applies "
     "both payouts; close plus HK$2.3966 and 1.2579 on the close's basis"),
    ("600036.SS", "2005-07-01", "2006-07-01", "real", None, None, 1.14388, ("fcf-conversion/SHZ_SHH",),
     "China Merchants Bank's share-structure reform gave tradable holders 2.5963 shares per 10 (0.8589 from the "
     "capital reserve and 1.7374 paid by the non-tradable holders), ex 2006-02-24, with 6 put warrants per 10; "
     "adjClose steps by 1.256 on 2006-02-27, the first bar after, as the shares' 1.2596 (the warrants aren't booked)"),
    ("EXPN.L", "2011-07-01", "2012-07-01", "rebuilt", 0.1606, None, 0.933156, ("fcf-conversion/LSE",),
     "two adjClose bases: adjClose / close sits near 0.50 before 2011-12-28 and near 0.84 from it (0.52 in log) on "
     "a 5.291p dividend, 0.6% of the close, the close up 0.9% that day; close plus the 5.291p and 13.929p dividends"),
    ("LT.NS", "2004-04-01", "2004-07-01", "rebuilt", None, (-0.202547, -0.146545), -0.384654, ("52-week-high/NSE",),
     "Larsen & Toubro's cement demerger, effective 2004-05-14 (L&T's press release of 2004-07-06): per 10 old shares "
     "holders got 5 new L&T shares and 4 UltraTech CemCo shares (L&T's investor FAQ, undated), the new L&T shares "
     "listing 2004-06-23 and CemCo 2004-08-24 (NSE press releases of 2004-06-22 and 2004-08-20); NSE's daily price "
     "files show the old shares trading to 2004-05-21, so the vendor's 1:2 factor on 2004-05-19 is three trading days "
     "early and cancels inside the holding, and adjClose books the L&T shares alone; close per original share plus 0.4 "
     "CemCo share, which had no price at the exit, valued from its first close of 260.20 to Grasim's open offer of Rs "
     "342.60 (Business Standard, 2004-05-28)"),
    ("ANANDRATHI.NS", "2026-04-01", "2026-07-01", "rebuilt", 0.242807, None, -0.379808, ("52-week-high/NSE",),
     "Anand Rathi Wealth's 1-for-1 bonus issue, record date 2026-06-03 (NSE circular NSE/CML/74407 of 2026-05-26), the "
     "shares trading ex-bonus that day in NSE's daily price file: adjClose and the close both step x0.504 and the "
     "vendor's row calls it a 2:1 split; close per original share plus the Rs 7 final dividend of record date "
     "2026-05-15 (the company's letter of 2026-04-20), reinvested at that day's close of 3,583.10"),
    ("MBAPL.NS", "2026-07-01", "2026-10-01", "rebuilt", 0.354129, None, -0.729174, ("52-week-high/NSE",),
     "Madhya Bharat Agro Products' sub-division of 1 share into 5, record and ex date 2026-07-03 (NSE Clearing "
     "circular NCL/CMPT/74989 of 2026-07-02 and the company's letter of 2026-06-24): adjClose and the close both step "
     "x0.207 that day, the vendor not yet applying its 5:1 row; close per original share, 5 x 163.66 against 604.30, "
     "no cash paid in the holding"),
    ("PGIL.NS", "2026-07-01", "2026-10-01", "rebuilt", 0.220664, None, -0.389668, ("52-week-high/NSE",),
     "Pearl Global Industries' 1-for-1 bonus issue, record date 2026-09-11 (NSE circular NSE/CML/76251 of 2026-09-09), "
     "the shares trading ex-bonus that day in NSE's daily price file: adjClose and the close both step x0.499 and the "
     "vendor's row calls it a 2:1 split; close per original share, 2 x 1,266.50 against 2,075.10, no cash paid in the "
     "holding"),
    ("REL.L", "2008-01-01", "2008-04-01", "rebuilt", -0.018287, None, 0.129081, ("52-week-high/LSE",),
     "Reed Elsevier PLC's 82.0p special distribution with 58 new shares for every 67 (press release of 2007-12-13), ex "
     "and effective 2008-01-07: the close carries no consolidation (it falls 2.1% that day) and adjClose books the "
     "82.0p on every old share, missing the 58 for 67; 58/67 of a share at 666.0p against 671.5p, with the 82.0p "
     "reinvested at 660.5p, the ex-date close"),
    ("DLAR.L", "2008-10-01", "2009-01-01", "rebuilt", None, (0.0234, 0.0841), 1.44724, ("52-week-high/LSE",),
     "De La Rue's 2008 return of cash, 305p a share with 25 new shares for every 39 (RNS of 2008-10-21), the new "
     "shares dealing from 2008-11-17, when the close steps x1.23 and adjClose x2.29; the terms keep the price level, "
     "so the old share's last price is taken as the new shares' first open (865.35p) or close (816.86p) in the "
     "vendor's non-split series, which matches the company's 882.50p price in its RNS of 2009-01-15; the 305p and the "
     "13.7p interim (ex 2008-12-10) reinvested at their ex-date closes"),
    ("DB1.DE", "2001-07-01", "2001-10-01", "rebuilt", -0.057072, None, -0.552972, ("52-week-high/XETRA",),
     "Deutsche Börse's close changes scale on 2001-07-24 with no corporate action: against the quarter closes in its "
     "2001 annual report, on the basis of its 1:10 split, it is half the price before (20.85 x 2 = 41.70 on "
     "2001-06-29) and a quarter of it after (9.68 x 4 = 38.72 on 2001-09-28), and its Q2 2001 report's daily-close "
     "chart shows no fall that day; close on one scale, 20.15 x 2 = 40.30 to 9.50 x 4 = 38.00, no cash paid"),
    ("DB1.DE", "2001-10-01", "2002-01-01", "rebuilt", 0.152632, None, 3.61272, ("52-week-high/XETRA",),
     "Deutsche Börse's close changes scale on days with no corporate action: against the quarter closes in its 2001 "
     "annual report, on the basis of its 1:10 split of 2001-06-01 (38.72 on 2001-09-28, 43.21 on 2001-12-28), and the "
     "daily-close charts of its Q2 2001 and Q1 2002 reports, the close is a quarter of the price on trading days from "
     "2001-07-24 to 2001-12-28 and the price itself from 2002-01-02; close on that scale, 9.50 x 4 = 38.00 to 43.80, "
     "no cash paid"),
    ("SDF.DE", "2001-10-01", "2002-01-01", "rebuilt", None, (0.21975, 0.223225), -0.364444, ("52-week-high/XETRA",),
     "K+S's close runs on two bases: its 2003 annual report's 2001 Xetra high and low (22.30, 15.69), divided by 4 as "
     "its 2010 report restates 2001's 21.90 close as 5.48, are 1.054 times the vendor's highest and lowest 2001 close "
     "(5.29, 3.72), while 5.48 is the vendor's close of 2001-12-28, its first bar on the second basis; entry bar on "
     "the first, exit bar on the second; close on one basis, 5.50 against 4.27 x 1.053 to 1.056, no cash ex in the "
     "window (one dividend a year after the May AGM, per the 2001-03-15 ad hoc release and the 2002 annual report)"),
    ("4062.T", "2025-10-01", "2026-01-01", "rebuilt", 0.563906, None, -0.218047, ("52-week-high/JPX",),
     "Ibiden split each share into 2, record date 2025-12-31 and ex-rights 2025-12-29 (the company's notice of "
     "2025-10-30, the Tokyo Stock Exchange's ex-rights table for December 2025; one split, which the vendor lists "
     "twice); adjClose and the close carry it unadjusted (both x0.500 on 2025-12-29). Per original share: 2 x the "
     "7,158 exit close over the 9,154 entry close, with no dividend going ex in the holding"),
    ("6592.T", "2025-10-01", "2026-01-01", "rebuilt", 0.173457, None, -0.426354, ("52-week-high/JPX",),
     "Mabuchi Motor split each share into 2, record date 2025-12-31 and ex-rights 2025-12-29 (the company's notice of "
     "2025-08-14, the Tokyo Stock Exchange's ex-rights table for December 2025; one split, which the vendor lists "
     "twice); adjClose and the close carry it unadjusted (both x0.501 on 2025-12-29). Per original share: 2 x the "
     "1,441 exit close over the 2,512 entry close, with the 67 yen year-end dividend per pre-split share (record date "
     "2025-12-31, the company's notice of 2026-02-13) reinvested at the 1,469 close of 2025-12-29"),
    ("6454.T", "2026-01-01", "2026-04-01", "rebuilt", -0.006081, None, -0.757019, ("52-week-high/JPX",),
     "Max Co., Ltd. split each share into 4, record date 2026-03-31 and ex-rights 2026-03-30 (the company's notice of "
     "2026-01-30, the Tokyo Stock Exchange's ex-rights table for March 2026); adjClose and the close carry it "
     "unadjusted (adjClose x0.245, the close x0.250 on 2026-03-27, the bar before the ex-rights date). Per original "
     "share: 4 x the 1,679 exit close over the 6,910 entry close, with the 148 yen year-end dividend (record date "
     "2026-03-31, the company's notice of 2026-04-30), which the split notice said would be paid on the pre-split "
     "count, reinvested at the 1,635 close of 2026-03-30"),
    ("7380.T", "2026-01-01", "2026-04-01", "rebuilt", 0.301345, None, -0.743664, ("52-week-high/JPX",),
     "Juroku Financial Group split each share into 5, record date 2026-03-31 and ex-rights 2026-03-30 (the company's "
     "notice of 2026-01-29, the Tokyo Stock Exchange's ex-rights table for March 2026); adjClose and the close carry "
     "it unadjusted (adjClose x0.203, the close x0.205 on 2026-03-27, the bar before the ex-rights date). Per original "
     "share: 5 x the 1,861 exit close over the 7,260 entry close, with the 140 yen year-end dividend per pre-split "
     "share (record date 2026-03-31, the results summary of 2026-05-14) reinvested at the 1,825 close of 2026-03-30"),
    ("2264.T", "2026-04-01", "2026-07-01", "rebuilt", 0.057642, None, -0.735589, ("52-week-high/JPX",),
     "Morinaga Milk Industry split each share into 4, record date 2026-06-30 and ex-rights 2026-06-29 (the company's "
     "notice of 2026-05-13, the Tokyo Stock Exchange's ex-rights table for June 2026); adjClose and the close carry it "
     "unadjusted (both x0.254 on 2026-06-29). Per original share: 4 x the 1,316.5 exit close over the 4,979 entry "
     "close, with no dividend going ex in the holding"),
    ("8309.T", "2026-07-01", "2026-10-01", "rebuilt", 0.128853, None, -0.721565, ("52-week-high/JPX",),
     "Sumitomo Mitsui Trust Group split each common share into 4, record date 2026-07-31 and ex-rights 2026-07-30 (the "
     "company's notice of 2026-05-14, the Tokyo Stock Exchange's ex-rights table for July 2026); adjClose and the "
     "close carry it unadjusted (both x0.253 on 2026-07-29, the bar before the ex-rights date). Per original share: 4 "
     "x the 1,743 exit close over the 6,260 entry close, with the 23.75 yen second-quarter-end dividend per post-split "
     "share (the half-year results of 2026-11-12; record date 30 September under the articles, per the annual "
     "securities report of 2026-06-17) reinvested at the 1,750 close of 2026-09-29, the vendor's ex-date"),
    ("8377.T", "2026-07-01", "2026-10-01", "rebuilt", 0.258319, None, -0.875578, ("52-week-high/JPX",),
     "Hokuhoku Financial Group split each share into 10, record date 2026-09-30 and ex-rights 2026-09-29 (the "
     "company's notice of 2026-07-24, the Tokyo Stock Exchange's ex-rights table for September 2026); the vendor's "
     "split row is inverted, a 10-into-1 consolidation, and adjClose and the close carry the split unadjusted "
     "(adjClose x0.0989, the close x0.0998 on 2026-09-28, the bar before the ex-rights date). Per original share: 10 x "
     "the 877.3 exit close over the 7,051 entry close, with the 95 yen interim dividend per pre-split share (record "
     "date 2026-09-30, the half-year results of 2026-11-09) reinvested at the 838.4 close of 2026-09-29"),
    ("8388.T", "2026-07-01", "2026-10-01", "rebuilt", 0.471626, None, -0.708344, ("52-week-high/JPX",),
     "The Awa Bank split each share into 5, record date 2026-09-30 and ex-rights 2026-09-29 (the bank's notice of "
     "2026-08-25, the Tokyo Stock Exchange's ex-rights table for September 2026); adjClose and the close carry it "
     "unadjusted (adjClose x0.200, the close x0.202 on 2026-09-28, the bar before the ex-rights date). Per original "
     "share: 5 x the 2,202 exit close over the 7,550 entry close, with the 100 yen interim dividend per pre-split "
     "share (record date 2026-09-30, the bank's notice of 2026-11-13) reinvested at the 2,185 close of 2026-09-29"),
    ("000601.SZ", "2005-10-01", "2006-01-01", "rebuilt", 0.021008, None, -0.740574, ("52-week-high/SHZ_SHH",),
     "ShaoNeng's vendor bars run on two price levels and carry volume on closed days: the entry bar, 2005-10-03, falls "
     "in the National Day closure and the exit bar, 2006-01-09, holds the next session's close, so adjClose / close "
     "drifts to 0.129; no cash or distribution went ex from 2005-10-03 to 2006-01-09 (the company's notices on CNINFO "
     "of 2005-08-12, 2005-12-23, 2006-01-06 and 2006-02-21: the 2004 dividend ex 2005-08-19, the reform halt from "
     "2005-12-23 to 2006-01-06, the reform shares of 2006-02-23); close return on the exchange's closes of the first "
     "sessions after the rebalance and exit dates, 4.76 on 2005-10-10 to 4.86 on 2006-01-09 (Eastmoney and Tencent "
     "daily bars), no cash paid"),
    ("600879.SS", "2005-10-01", "2006-01-01", "real", None, None, -0.0289855, ("52-week-high/SHZ_SHH",),
     "Long March Rocket Technology's (now China Aerospace Times Electronics) entry bar (2005-10-03) and exit bar "
     "(2006-01-03) fall on market closures, where the vendor's bars sit on two divisors (adjClose / close drifts to "
     "0.595); no cash or distribution went ex in the holding (the company's notices on CNINFO of 2005-06-03, "
     "2005-12-19, 2005-12-30 and 2006-02-08: the 2004 dividend ex 2005-06-09, the reform halt from 2005-12-19 to "
     "2006-01-03, the reform shares ex 2006-02-10); adjClose stands as a no-change call, the reading turning on which "
     "session stands for each closed day: -2.4% at the prices in force (11.21 to 10.94) and +7.0% at the next sessions "
     "(11.22 on 2005-10-10 to 12.01 on 2006-01-04; Eastmoney's and Tencent's daily bars)"),
    ("0004.HK", "2002-04-01", "2002-07-01", "rebuilt", 0.005688, None, 2.36644, ("52-week-high/HKSE",),
     "Wharf's vendor bars sit on two price levels, the traded close over 3.40 and over 1.07, the entry on the lower "
     "and the exit on the upper, and adjClose books the HK$0.50 final dividend on the lower level, a step of 8.2% for "
     "a payout of 2.5%; on those divisors the vendor's highs match, to HK$0.03, the monthly highs in the company's "
     "circulars of 2002-04-30 and 2003-04-29 (18.70, 20.90, 19.60, 18.80 for March, April, June, July), and its "
     "filings from March to July 2002 hold no corporate action; close plus the HK$0.50 dividend (results announcement "
     "of 2002-03-18), ex 2002-05-29 by the vendor's and Tencent's dividend records and reinvested at that day's close "
     "of 19.85, from Tencent's daily closes of 18.40 on 2002-04-02 and 18.05 on 2002-07-02"),
    ("000120.KS", "2009-04-01", "2009-07-01", "rebuilt", 0.147024, None, 1.69823, ("52-week-high/KSC",),
     "Korea Express's paid capital reduction, 43.22% of its shares cancelled at KRW 171,000 each, record date "
     "2009-04-21 (the company's DART filings of 2009-02-03 and 2009-03-20, which expected trading to halt from "
     "2009-04-20 to 2009-05-14, and the bars carry no trade on those days): adjClose books the cash as a dividend and "
     "keeps the full share count, and the close rebases by the 2839:5000 ratio on the first halt bar; per original "
     "share 0.5678 of a share at the 81,200 exit close plus KRW 73,906 reinvested at 82,000, the first close after the "
     "halt"),
    ("POW.TO", "2000-10-01", "2001-01-01", "rebuilt", 0.152354, None, 1.30238, ("52-week-high/TSX",),
     "Power Corporation's closes double on 2000-11-24 (16.90 to 33.85) and stay there, with no split, consolidation or "
     "first listing found for 2000 (a decision of the Ontario, Alberta and British Columbia securities commissions of "
     "2000-12-21 gives the shares as listed on the Toronto Stock Exchange, 196,516,872 outstanding at 1999-12-31) and "
     "no step in another vendor's monthly series; the line has one-day half bars on US holidays and its 2004 "
     "two-for-one split unadjusted, and adjClose takes the C$0.15 dividend of 2000-12-06 on the later level, so the "
     "earlier closes read as the post-2004 basis; priced on one basis, the entry close doubled, plus that dividend at "
     "the ex-date close"),
    ("OVV.TO", "2002-04-01", "2002-07-01", "rebuilt", -0.047476, None, 0.80508, ("52-week-high/TSX",),
     "EnCana (now Ovintiv): adjClose over close steps x1.895 on 2002-04-08, the first bar after the merger with "
     "Alberta Energy closed on 2002-04-05, a share exchange in which AEC holders got 1.472 shares each and no payment "
     "to this line was found (EnCana's 6-K of 2002-11-05), while the close moves 1.0%; close plus the regular 10 cent "
     "quarterly dividend (the rate in the same 6-K), ex 2002-06-12 by the vendor's dividend row, 0.25 on the close's "
     "basis"),
    ("NEWA-B.ST", "2002-07-01", "2002-10-01", "rebuilt", -0.092308, None, -0.546092, ("52-week-high/STO",),
     "New Wave Group's 2:1 split, the first day after it 2002-07-30 (Skatteverket's share history; the 2003 annual "
     "report's share capital table), which the close and adjClose both carry unadjusted (x0.496 that day); priced per "
     "original share, 14.75 x 2 against 32.50, with no payout found in the holding (the SEK 3.00 dividend was put to "
     "the AGM of 2002-05-28, and adjClose over close holds from the entry bar to the exit)"),
    ("KINV-B.ST", "2018-04-01", "2018-07-01", "rebuilt", 0.053835, None, 0.844208, ("52-week-high/STO",),
     "the 2018-05-24 dividend row reads SEK 159.22, about 19 times Kinnevik's real SEK 8.25 cash dividend that day "
     "(its AGM release of 2018-05-21), and adjClose over close steps x1.797 against the x1.027 the real dividend "
     "gives; close plus the SEK 8.25 on the close's basis (4.6655, the close being 0.5655 of Nasdaq Stockholm's)"),
    ("SNT.JO", "2007-04-01", "2007-07-01", "rebuilt", None, (0.093452, 0.0949), 0.213951, ("52-week-high/JNB",),
     "Santam's empowerment scheme made holders sell 10% of the shares held as at 2007-05-21 to a BEE company at R82 "
     "(Santam's annual report for 2007); the 9:10 split row of 2007-05-25 reads it as a consolidation, and adjClose "
     "steps x3.26 and back twice with the close flat; per original share 0.9 share plus 820c, the cash reinvested at "
     "the ex-date close, which is not on record, so a range over the sessions 2007-05-14 to 2007-05-25: 10,113c on "
     "2007-04-02 to 11,370c on 2007-07-02; the 2006 final dividend's step in adjClose is on 2007-03-16, before the "
     "entry"),
    ("TKG.JO", "2009-04-01", "2009-07-01", "rebuilt", 0.114956, None, 0.683719, ("52-week-high/JNB",),
     "Telkom unbundled Vodacom one for one, ex 2009-05-18, and paid a R19.00 special dividend ex 2009-05-25 (Telkom's "
     "circular of 2009-03-02, its revised salient dates of 2009-04-17 and its note on the unbundling of May 2009, on "
     "Form 6-K); the close already carries both at a factor of 3.003, and adjClose adds the dividend again (x1.48 on "
     "2009-05-25 against the close's x0.9965); per original share from 10,609c on 2009-04-02 (VOD.JO's bar: before "
     "Vodacom listed it carries Telkom's closes, equal to the circular's daily table of 21 January to 20 February 2009 "
     "on 21 of its 23 days) to the vendor's whole-cent 4,000c on 2009-07-02, with the Vodacom share reinvested at the "
     "2009-05-18 closes (5,880c against 6,000c) and the R19.00 at the 2009-05-25 close (3,850c)"),
    ("GSF.OL", "2026-04-01", "2026-07-01", "rebuilt", -0.262484, None, -0.6384, ("52-week-high/OSL",),
     "Grieg Seafood's NOK 35.63715 extraordinary dividend (NOK 2.04670 of it a repayment of paid-in capital), ex "
     "2026-04-20 (its notices of 2026-04-16 and 2026-04-20): adjClose takes the payout a day early (35.96 on "
     "2026-04-17, the close less the dividend) and is not carried back, so the booked return counts the cash as a "
     "loss; close plus the dividend reinvested at the ex-date close of 34.28"),
    ("4863.KL", "2008-04-01", "2008-07-01", "rebuilt", -0.043043, None, -0.693798, ("52-week-high/KLS",),
     "Telekom Malaysia's demerger of TM International, 1 TMI share for each TM share, ex 2008-04-23 (TM's book-closure "
     "announcement of 2008-04-11 and its Annual Report 2008): adjClose and the close fall x0.325 that day with nothing "
     "for the distribution; close plus the 22.0 sen gross final dividend reinvested at its ex-date close of 10.90, and "
     "the TMI share at its first traded close, 2008-04-28, reinvested at TM's 3.56 close that day: the vendor's 5.14 "
     "for TMI (6888.KL) that day is RM7.54 on 2008's basis, since the annual report gives TMI RM5.00 and TM RM3.32 at "
     "the 2008-10-16 grant date, when the vendor closes TMI at 3.41 and TM at 3.32"),
    ("CSAN3.SA", "2006-07-01", "2006-10-01", "rebuilt", -0.267134, None, 1.19583, ("52-week-high/SAO",),
     "Cosan split each share into 3 from 2006-09-01 (Fato Relevante 2006-08-31); the vendor's split-adjusted close and "
     "adjClose step up x3.03 that day where they should run flat, its history before the split divided by 3 once too "
     "often, while its non-split series runs on one basis across the day (161.76 to 163.36) and turnover holds (BRL "
     "52m and 27m); per original share 205.44 on 2006-07-03 to 150.56 on 2006-10-02, with no dividend in the window (a "
     "loss year: AGO/E minutes 2006-08-31)"),
    ("ELET6.SA", "2007-10-01", "2008-01-01", "rebuilt", -0.123574, None, 1.27887, ("52-week-high/SAO",),
     "no event at the exit: B3 printed Eletrobras's class B preferred at 26.30 on 2007-10-02 and 23.05 on 2008-01-02, "
     "one ISIN and no ex mark between, while the vendor's closes from 2007-08-20 to 2007-12-28 sit at 1/2.60 of B3's "
     "and step x2.61 back to its scale on 2008-01-02 (B3's daily quote files for 2007 and 2008); B3's closes, no cash "
     "going ex in the window"),
    ("JBSS3.SA", "2025-04-01", "2025-07-01", "rebuilt", 0.012414, None, 0.886816, ("52-week-high/SAO",),
     "JBS S.A.'s shares last traded on B3 on 2025-06-06; from 2025-06-09 holders had one JBS N.V. BDR for every two "
     "shares (Fato Relevante 2025-05-23 and 2025-05-30), and the vendor carries the BDR's price on under JBSS3.SA "
     "(close 39.03 to 76.30, x1.955, volume 94.5m to 2.3m); 39.67 on 2025-04-02 to 74.85 / 2 on 2025-07-02, with "
     "R$2.00 ex 2025-04-30 (Aviso aos Acionistas 2025-04-29) and R$1.00 ex 2025-05-26 (Fato Relevante 2025-05-23) "
     "reinvested at those closes; the vendor's dividend_calendar lists both, its adjClose carries neither"),
    ("SBSP3.SA", "2026-04-01", "2026-07-01", "rebuilt", -0.051079, None, -0.810216, ("52-week-high/SAO",),
     "Sabesp split each share into 5, ex 2026-04-29 on holdings of the 2026-04-28 record date (its Material Facts of "
     "2026-04-27 and 2026-04-28, on Form 6-K); the close and adjClose both fall x0.1975 that day (167.00 to 32.99, as "
     "B3 printed them), the split not applied; per original share 157.60 on 2026-04-02 to 5 x 29.91 on 2026-07-02, no "
     "cash going ex in the window by B3's marks"),
    ("ORVR3.SA", "2026-07-01", "2026-10-01", "rebuilt", -0.097345, None, -0.774336, ("52-week-high/SAO",),
     "Orizon split each share into 4, ex 2026-08-11 on holdings of 2026-08-10 (its Fato Relevante of 2026-07-10 and "
     "Comunicado ao Mercado of 2026-08-10); the close and adjClose both fall x0.2426 that day (67.60 to 16.40, as B3 "
     "printed them), the split not applied; per original share 79.10 on 2026-07-02 to 4 x 17.85 on 2026-10-02, no cash "
     "going ex in the window by B3's marks"),
)
# Window entries only dc-4 books: in FACTOR_HAND they would fault each committed dc-3 file that holds their span.
FACTOR_HAND_V4 = ()
FILL_HAND = (
    ("ACO-Y.TO", "2005-07-01", "2006-07-01", "rebuilt", 0.029946, None, -0.485027, ("dividend-growth/TSX",),
     "ATCO split each share in two effective 2005-08-29 (its investor page, Stock Split History). The vendor's "
     "split calendar shows 2:1 on 2005-08-25. ACO-Y.TO's close and adjClose both halve on 2005-08-26 (39.74 to "
     "19.79 and 22.27 to 11.09), the split unapplied. The vendor applied it to sister class ACO-X.TO, whose "
     "close on 2005-07-05 was 18.16, about half ACO-Y.TO's 36.35, and ran flat across the split. Per original "
     "share, 20.37 on 2005-07-05 to 2 x 10.49 on 2006-06-28, the last traded bar, with dividends in adjClose"),
)
_HAND_BOOKING = ("reviewed by hand and listed by holding span (symbol, rebalance date, exit date): rebuilt (book "
                 "the traded close plus the cash paid, on the close's basis, reinvested at the ex-date close; a "
                 "range books its midpoint), real (the adjClose return stands) or kept (reviewed, can't be "
                 "rebuilt: adjClose stands); an entry applies only while its holding's adjClose return is within "
                 "log_tolerance of the one it was checked against (ln(1 + r)), else the holding books adjClose "
                 "and is listed as hand_stale; ")
FACTOR_HAND_RULE = ("each band flag whose close-basis swap moves its leg's excess by review_min_pp or more is "
                    + _HAND_BOOKING +
                    "flags under review_min_pp, and flags on LTP fills, book adjClose")
FACTOR_HAND_RULE_V4 = ("each band flag on window bars whose close-basis swap moves its leg's excess by review_min_pp "
                       "or more, and enough of the rest that the flags left off the list, all swapped together, move "
                       "it by less than joint_max_pp, is " + _HAND_BOOKING +
                       "an entry with no band flag rests on a large_moves listing (check L) or on the leg's "
                       "split_check record (scripts/split_check.py); flags left off the list book adjClose; LTP "
                       "fills sit outside this bound: fill_hand books the reviewed ones, the rest book the basis "
                       "their fill records")
FILL_HAND_RULE = ("each LTP fill whose holding spans a split or consolidation adjClose missed, once the correction "
                  "moves its leg's excess by review_min_pp or more, is " + _HAND_BOOKING +
                  "a fill's adjClose return is its ltp over the entry price; a rebuilt fill may book its ltp "
                  "times the missed ratio over the entry price, since adjClose carries the dividends; the fill keeps "
                  "its prices and flags, and its hand key holds what it booked; fills left off the list book the basis "
                  "their fill records")


def _hand_entries(rows):
    out = []
    for s, reb, ex, kind, booked, rng, radj, found, ev in rows:
        if kind == "rebuilt" and booked is None:
            booked = round((rng[0] + rng[1]) / 2, 6)
        out.append({"symbol": s, "rebalance_date": reb, "exit_date": ex, "kind": kind, "booked": booked,
                    "range": list(rng) if rng else None, "return_adj": radj, "found_in": list(found), "evidence": ev})
    return out


def _hand_config(rows, rule=FACTOR_HAND_RULE, **bounds):
    import hashlib
    entries = _hand_entries(rows)
    return {"rule": rule, "review_min_pp": 0.1, **bounds, "log_tolerance": 0.005, "entries": entries,
            "entries_sha256": hashlib.sha256(json.dumps(entries, sort_keys=True).encode()).hexdigest()}


DATA_CHECKS_V3 = {**DATA_CHECKS_V2, "version": "dc-3", "factor_hand": _hand_config(FACTOR_HAND)}
# dc-4 bounds unlisted window flags together and reviews LTP fills separately.
DATA_CHECKS_V4 = {**DATA_CHECKS_V3, "version": "dc-4",
                  "factor_hand": _hand_config(FACTOR_HAND + FACTOR_HAND_V4, FACTOR_HAND_RULE_V4, joint_max_pp=0.15),
                  "fill_hand": _hand_config(FILL_HAND, FILL_HAND_RULE)}
DATA_CHECKS_V5 = {**DATA_CHECKS_V4, "version": "dc-5", "signal_prices": {
    "closed_day_ratio": 0.5, "closed_day_dates": 10, "closed_day_days": 20, "closed_day_min_dates": 3,
    "closed_day_min_ref": 20, "spike_ratio": 2.0, "spike_dates": 5, "spike_days": 20, "quote_ratio": 1.3,
    "quote_days": 400,
    "rule": ("Copy benchmarks unchanged and exclude them from all tests. Count distinct symbols with volume > 0 "
             "per date. Take the median count on the last closed_day_dates open dates within closed_day_days "
             "before it. With at least closed_day_min_dates dates and a median of at least closed_day_min_ref, "
             "drop the whole date when its count is below closed_day_ratio times the median. Never use a closed "
             "date as a reference. Drop null, nonfinite and nonpositive prices. For a traded row take the highest traded "
             "price on each of the line's last spike_dates traded dates within spike_days before it, including "
             "rejected spikes. Keep the row if at least half the prices are within a factor of spike_ratio of it "
             "in either direction, including the bounds, or there are none. Before any earlier trade, apply the "
             "same test to an untraded row using all earlier bars on the line. Otherwise keep a quote within a "
             "factor of quote_ratio of the highest kept trade on the last earlier kept traded date, bounds "
             "included, or if that date is more than quote_days old.")}}
DATA_CHECKS_BY_VERSION = {c["version"]: c for c in (DATA_CHECKS_V1, DATA_CHECKS_V2, DATA_CHECKS_V3,
                                                   DATA_CHECKS_V4, DATA_CHECKS_V5)}


def _sig(x, digits=6):
    """x to `digits` significant digits, None passing through (keeps results files readable)."""
    return None if x is None else float(f"{x:.{digits}g}")


def clean_price_cache(con, bench_symbols, rebalance_dates, cfg=DATA_CHECKS_V1, table="prices_cache",
                      siblings=None):
    """Check T on a topic's windowed price cache. Call it before remove_price_oscillations.

    Per fetch window W = [d, d + fetch_window_days] of each rebalance date d (overlapping windows
    merged), over non-benchmark rows, in this order:
      1 closed_day         traded(D) = rows on date D with volume > 0, ref(D) = the median of traded
                           over W's other dates. D is closed when traded(D) < closed_day_ratio x
                           ref(D), and every non-benchmark row on D moves. D is not tested when W
                           has fewer than closed_day_min_other_dates other dates or ref(D) is under
                           closed_day_min_ref.
      2 zero_volume        a (symbol, W) with a row of volume > 0 loses its rows with volume <= 0 or
                           NULL. A (symbol, W) with no traded row is counted; it keeps every row when
                           its close changes on no_volume_min_changes (2) days or more there, day over
                           day in date order (one close per date, a date with no close skipped; a feed
                           that prints prices with no volume, even one ticking between two prices like
                           BH-R.BK's 48.0 and 48.5), and loses them all otherwise (reason
                           flat_no_volume: a suspended quote, or a stale one that steps once like
                           BC88.L's 95 then 70, is not buyable).
      3 nonpositive_price  rows with adjClose NULL or <= 0.
     3b stale_repeat       only when cfg has rule S (dc-2): a (symbol, W)'s traded rows after the first in a run
                           of stale_repeat.min_run or more with the same close and volume (stale_repeat_sql).
      4 sibling_gap        only with `siblings`, a table of (symbol, filing_epoch, market_cap) such
                           as cap_inputs: lines that share an identical FY cap in two FYs or more are
                           share classes of one company. Where steps 1 to 3 moved the bar a line's
                           window opened on, the replacement bar (and the ones after it, while they
                           stay off) moves when it sits off a thicker sibling's scale and off the
                           moved bar's own ratio to it (see _sibling_gaps, DATA_CHECKS_V1["sibling"]).
    Moved rows land in prices_dropped(symbol, trade_epoch, adjClose, close, volume, reason,
    window_start). The cache needs symbol, trade_epoch (UTC midnight), adjClose, close and volume.
    bench_symbols may carry SQL quotes ("'SPY'"). Benchmark rows are never touched.
    Returns {rows_moved, symbol_windows_without_volume, flat_windows_moved, closed_day_test_skipped,
    closed_dates, sibling_gap_rows, sibling_gaps}. rows_moved.zero_volume counts the rows of both
    rule-2 cases, and rows_moved.stale_repeat (dc-2 only) step 3b's; sibling_gap rows are counted apart
    (sibling_gap_rows) and listed in sibling_gaps.
    """
    bench = sorted({str(s).strip().strip("'") for s in bench_symbols})
    keep = ("p.symbol NOT IN (" + ", ".join("'" + s.replace("'", "''") + "'" for s in bench) + ")"
            if bench else "TRUE")
    span = timedelta(days=int(cfg["fetch_window_days"]))
    wins = []
    for d in sorted(set(rebalance_dates)):
        lo, hi = utc_epoch(d), utc_epoch(d + span)
        if wins and lo <= wins[-1][1]:
            wins[-1][1] = max(wins[-1][1], hi)
        else:
            wins.append([lo, hi])
    con.execute("CREATE OR REPLACE TABLE prices_dropped(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE,"
                " close DOUBLE, volume DOUBLE, reason VARCHAR, window_start BIGINT)")
    con.execute("CREATE OR REPLACE TEMP TABLE _dc_win(ws BIGINT, we BIGINT)")
    if wins:
        con.executemany("INSERT INTO _dc_win VALUES (?, ?)", wins)

    def tag():   # current non-benchmark rows with their window and day
        con.execute(f"""CREATE OR REPLACE TEMP TABLE _dc_rows AS
            SELECT p.rowid AS rid, p.symbol, p.trade_epoch, p.adjClose, p.close, p.volume, w.ws,
                   p.trade_epoch // 86400 AS day
            FROM {table} p JOIN _dc_win w ON p.trade_epoch BETWEEN w.ws AND w.we
            WHERE {keep}""")

    def move(where, reason):   # rows of _dc_rows matching `where` go to prices_dropped
        con.execute(f"INSERT INTO prices_dropped SELECT symbol, trade_epoch, adjClose, close, volume, '{reason}', ws"
                    f" FROM _dc_rows r WHERE {where}")
        n = con.execute(f"DELETE FROM {table} WHERE rowid IN (SELECT rid FROM _dc_rows r WHERE {where})").fetchone()[0]
        return int(n)

    tag()
    rows = con.execute("""
        WITH d AS (SELECT ws, day, SUM(CASE WHEN volume > 0 THEN 1 ELSE 0 END) AS traded
                   FROM _dc_rows GROUP BY ws, day)
        SELECT a.ws, a.day, a.traded, COUNT(b.day) AS n_other, MEDIAN(b.traded) AS ref
        FROM d a LEFT JOIN d b ON b.ws = a.ws AND b.day <> a.day
        GROUP BY a.ws, a.day, a.traded ORDER BY a.ws, a.day""").fetchall()
    closed, skipped = [], set()
    for ws, day, traded, n_other, ref in rows:
        if n_other < cfg["closed_day_min_other_dates"] or ref is None or ref < cfg["closed_day_min_ref"]:
            skipped.add(ws)
        elif traded < cfg["closed_day_ratio"] * ref:
            closed.append((ws, day, int(traded), float(ref)))
    con.execute("CREATE OR REPLACE TEMP TABLE _dc_closed(ws BIGINT, day BIGINT)")
    if closed:
        con.executemany("INSERT INTO _dc_closed VALUES (?, ?)", [(ws, day) for ws, day, _, _ in closed])
    moved = {"closed_day": move("(r.ws, r.day) IN (SELECT ws, day FROM _dc_closed)", "closed_day")}
    tag()
    # n_change: days the close differs from the previous date's, one close per date (get_prices' row order),
    # a date whose row has no close skipped
    con.execute("""CREATE OR REPLACE TEMP TABLE _dc_sw AS
        WITH one AS (
            SELECT symbol, ws, day, close AS px FROM _dc_rows
            QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, ws, day
                                       ORDER BY adjClose DESC NULLS LAST, close DESC NULLS LAST,
                                                volume DESC NULLS LAST) = 1),
        ch AS (
            SELECT symbol, ws, CASE WHEN px <> LAG(px) OVER (PARTITION BY symbol, ws ORDER BY day)
                                    THEN 1 ELSE 0 END AS c
            FROM one WHERE px IS NOT NULL)
        SELECT t.symbol, t.ws, t.traded, COALESCE(n.n_change, 0) AS n_change
        FROM (SELECT symbol, ws, COALESCE(BOOL_OR(volume > 0), FALSE) AS traded FROM _dc_rows
              GROUP BY symbol, ws) t
        LEFT JOIN (SELECT symbol, ws, SUM(c) AS n_change FROM ch GROUP BY symbol, ws) n
          ON n.symbol = t.symbol AND n.ws = t.ws""")
    nc = int(cfg["no_volume_min_changes"])
    no_volume, flat = con.execute("SELECT COUNT(*) FILTER (WHERE NOT traded),"
                                  f" COUNT(*) FILTER (WHERE NOT traded AND n_change < {nc}) FROM _dc_sw").fetchone()
    moved["zero_volume"] = move("(r.volume IS NULL OR r.volume <= 0) AND (r.symbol, r.ws) IN"
                                " (SELECT symbol, ws FROM _dc_sw WHERE traded)", "zero_volume")
    moved["zero_volume"] += move(f"(r.symbol, r.ws) IN (SELECT symbol, ws FROM _dc_sw WHERE NOT traded AND n_change < {nc})",
                                 "flat_no_volume")
    tag()
    moved["nonpositive_price"] = move("r.adjClose IS NULL OR r.adjClose <= 0", "nonpositive_price")
    if "stale_repeat" in cfg:   # dc-2's rule S, per window
        tag()
        con.execute("CREATE OR REPLACE TEMP TABLE _dc_stale AS " + stale_repeat_sql(
            "SELECT symbol, ws AS k, trade_epoch, adjClose, close, volume FROM _dc_rows", cfg["stale_repeat"]["min_run"]))
        moved["stale_repeat"] = move("(r.symbol, r.ws, r.trade_epoch) IN (SELECT symbol, k, trade_epoch FROM _dc_stale)",
                                     "stale_repeat")
    gaps = []
    if siblings is not None:
        tag()
        gaps = _sibling_gaps(con, siblings, cfg["sibling"])
        if gaps:
            con.executemany("INSERT INTO _dc_gap VALUES (?, ?)", [(g["symbol"], g["epoch"]) for g in gaps])
            move("(r.symbol, r.trade_epoch) IN (SELECT symbol, trade_epoch FROM _dc_gap)", "sibling_gap")
    for t in ("_dc_win", "_dc_rows", "_dc_closed", "_dc_sw", "_dc_stale", "_dc_gap"):
        con.execute(f"DROP TABLE IF EXISTS {t}")
    return {"rows_moved": moved, "symbol_windows_without_volume": int(no_volume), "flat_windows_moved": int(flat),
            "closed_day_test_skipped": len(skipped),
            "closed_dates": [{"date": utc_date(day * 86400).isoformat(), "traded": traded, "ref": round(ref, 1)}
                             for _, day, traded, ref in sorted(closed, key=lambda c: c[1])],
            "sibling_gap_rows": len(gaps), "sibling_gaps": [{k: v for k, v in g.items() if k != "epoch"} for g in gaps]}


def _sibling_gaps(con, siblings, c):
    """Check T step 4 on the tagged rows (_dc_rows): a thin line's moved first bar is not replaced by
    a bar off its liquid sibling's scale.

    Siblings: lines that share an identical FY cap in `siblings` in min_shared_fy FYs or more. A
    (symbol, window) is tested only when T moved a row before the line's first remaining row there
    (the bar get_prices reads changed); the earliest moved row is the anchor. The reference against
    a sibling: per other cached window within ref_days (the cache holds only the windows, so on an
    annual leg that is one window each side), the median log close ratio over the days both traded;
    ref = the median of those window medians. The pair tests the line only when: the line is the
    thinner one (lower median close x volume over the reference days); the reference holds
    ref_min_windows windows and ref_min_days days; stable_share of its days sit within gap of ref;
    and the anchor's ratio to the sibling's close that day sits within gap of ref
    (the bar T moved was on scale). From the first remaining row on, a row is off when every sibling
    that can test it puts it more than gap from ref and more than gap from the anchor's ratio (T's
    move opened the gap); the leading run of off rows moves, and the first row on scale or untestable
    stops it. The liquid line is never moved. Returns one dict per row to move: symbol, date, epoch,
    close, sibling, sibling_close, ratio and ref, sorted. Creates _dc_gap(symbol, trade_epoch)."""
    con.execute("CREATE OR REPLACE TEMP TABLE _dc_gap(symbol VARCHAR, trade_epoch BIGINT)")
    gap, ref_s = math.log(float(c["gap"])), int(c["ref_days"]) * 86400
    rows = con.execute(f"""
        WITH sib AS (
            SELECT x.symbol AS a, y.symbol AS b FROM {siblings} x JOIN {siblings} y
              ON x.filing_epoch = y.filing_epoch AND x.market_cap = y.market_cap AND x.symbol <> y.symbol
            GROUP BY x.symbol, y.symbol HAVING COUNT(DISTINCT x.filing_epoch) >= {int(c["min_shared_fy"])}),
        tr AS (SELECT symbol, ws, day, MAX(close) AS close, MAX(close * volume) AS tv FROM _dc_rows
               WHERE volume > 0 AND close > 0 AND symbol IN (SELECT a FROM sib)
               GROUP BY symbol, ws, day),
        first_left AS (SELECT symbol, ws, MIN(trade_epoch) AS e FROM _dc_rows
                       WHERE symbol IN (SELECT a FROM sib) GROUP BY symbol, ws),
        trig AS (SELECT f.symbol, f.ws, MIN(d.trade_epoch) AS e0 FROM first_left f
                 JOIN prices_dropped d ON d.symbol = f.symbol AND d.window_start = f.ws
                 GROUP BY f.symbol, f.ws, f.e HAVING MIN(d.trade_epoch) < f.e),
        anc AS (SELECT t.symbol, t.ws, t.e0 // 86400 AS day, MAX(d.close) AS close FROM trig t
                JOIN prices_dropped d ON d.symbol = t.symbol AND d.trade_epoch = t.e0 WHERE d.close > 0
                GROUP BY t.symbol, t.ws, t.e0),
        allpx AS (SELECT symbol, trade_epoch // 86400 AS day, MAX(close) AS close
                  FROM (SELECT symbol, trade_epoch, close FROM _dc_rows
                        UNION ALL SELECT symbol, trade_epoch, close FROM prices_dropped) u
                  WHERE close > 0 AND symbol IN (SELECT a FROM sib) GROUP BY symbol, trade_epoch // 86400),
        pd AS (SELECT s.a, s.b, ta.ws, ta.day, LN(ta.close / tb.close) AS lr, ta.tv AS tva, tb.tv AS tvb
               FROM sib s JOIN tr ta ON ta.symbol = s.a JOIN tr tb ON tb.symbol = s.b AND tb.day = ta.day),
        pw AS (SELECT a, b, ws, MEDIAN(lr) AS m, COUNT(*) AS n FROM pd GROUP BY a, b, ws),
        ref AS (SELECT t.symbol AS a, w.b, t.ws, MEDIAN(w.m) AS med, COUNT(*) AS nw, SUM(w.n) AS nd
                FROM trig t JOIN pw w ON w.a = t.symbol AND w.ws <> t.ws AND ABS(w.ws - t.ws) <= {ref_s}
                GROUP BY t.symbol, w.b, t.ws),
        liq AS (SELECT r.a, r.b, r.ws, MEDIAN(p.tva) AS la, MEDIAN(p.tvb) AS lb,
                       AVG(CASE WHEN ABS(p.lr - r.med) <= {gap} THEN 1.0 ELSE 0.0 END) AS day_share
                FROM ref r JOIN pd p ON p.a = r.a AND p.b = r.b AND p.ws <> r.ws AND ABS(p.ws - r.ws) <= {ref_s}
                GROUP BY r.a, r.b, r.ws),
        stable AS (SELECT r.a, r.b, r.ws, r.med, LN(n.close / bx.close) AS lra FROM ref r
                   JOIN liq l ON l.a = r.a AND l.b = r.b AND l.ws = r.ws
                   JOIN anc n ON n.symbol = r.a AND n.ws = r.ws
                   JOIN allpx bx ON bx.symbol = r.b AND bx.day = n.day
                   WHERE r.nw >= {int(c["ref_min_windows"])} AND r.nd >= {int(c["ref_min_days"])} AND l.la < l.lb
                     AND l.day_share >= {float(c["stable_share"])}
                     AND ABS(LN(n.close / bx.close) - r.med) <= {gap}),
        cand AS (SELECT r.symbol, r.ws, r.trade_epoch, r.day, MAX(r.close) AS close FROM _dc_rows r
                 JOIN trig t ON t.symbol = r.symbol AND t.ws = r.ws WHERE r.close > 0
                 GROUP BY r.symbol, r.ws, r.trade_epoch, r.day),
        test AS (SELECT c.symbol, c.trade_epoch, st.b, tb.close AS b_close, EXP(st.med) AS ref,
                        ABS(LN(c.close / tb.close) - st.med) > {gap} AND ABS(LN(c.close / tb.close) - st.lra) > {gap} AS off
                 FROM cand c JOIN stable st ON st.a = c.symbol AND st.ws = c.ws
                 JOIN tr tb ON tb.symbol = st.b AND tb.day = c.day),
        verdict AS (SELECT c.symbol, c.ws, c.trade_epoch, c.close, COALESCE(BOOL_AND(t.off), FALSE) AS off,
                           arg_min(t.b, t.b) AS b, arg_min(t.b_close, t.b) AS b_close, arg_min(t.ref, t.b) AS ref
                    FROM cand c LEFT JOIN test t ON t.symbol = c.symbol AND t.trade_epoch = c.trade_epoch
                    GROUP BY c.symbol, c.ws, c.trade_epoch, c.close),
        stop AS (SELECT symbol, ws, MIN(trade_epoch) AS e FROM verdict WHERE NOT off GROUP BY symbol, ws)
        SELECT v.symbol, v.trade_epoch, v.close, v.b, v.b_close, v.ref FROM verdict v
        LEFT JOIN stop s ON s.symbol = v.symbol AND s.ws = v.ws
        WHERE v.off AND (s.e IS NULL OR v.trade_epoch < s.e)
        ORDER BY v.symbol, v.trade_epoch""").fetchall()
    return [{"symbol": s, "date": utc_date(e).isoformat(), "epoch": int(e), "close": cl, "sibling": b,
             "sibling_close": bc, "ratio": _sig(cl / bc), "ref": _sig(ref)} for s, e, cl, b, bc, ref in rows]


def _within(a, b, ratio):
    """SQL: a and b, both positive, are within a factor of ratio, the bound included whatever the division rounds to."""
    return f"GREATEST({a}, {b}) / LEAST({a}, {b}) <= {ratio * (1 + 1e-9)!r}"


def _signal_config(cfg):
    """Check all the inputs to the lookbacks before creating any working tables."""
    version = cfg.get("version", "unknown") if isinstance(cfg, dict) else "unknown"
    c = cfg.get("signal_prices") if isinstance(cfg, dict) else None
    if not isinstance(c, dict):
        raise ValueError(f"{version} has no signal_prices config")
    for key in ("closed_day_dates", "closed_day_days", "closed_day_min_dates", "closed_day_min_ref",
                "spike_dates", "spike_days", "quote_days"):
        if type(c.get(key)) is not int or c[key] <= 0:
            raise ValueError(f"{version}: invalid signal_prices {key}")
    for key in ("closed_day_ratio", "spike_ratio", "quote_ratio"):
        value = c.get(key)
        if type(value) not in (int, float) or not math.isfinite(value) or value < 0:
            raise ValueError(f"{version}: invalid signal_prices {key}")
    return c


def _signal_closed_dates(con, source, nonbench, c):
    """Only this pass is sequential. A closure leaves the next date's reference unchanged."""
    from collections import deque
    from statistics import median

    counts = con.execute(f"""
        SELECT trade_epoch, COUNT(DISTINCT symbol) FILTER (WHERE volume > 0) AS traded
        FROM {source} WHERE {nonbench}
        GROUP BY trade_epoch ORDER BY trade_epoch ASC""").fetchall()
    history = deque(maxlen=c["closed_day_dates"])
    closed = {}
    for epoch, traded in counts:
        while history and epoch - history[0][0] > c["closed_day_days"] * LAG_DAY:
            history.popleft()
        if len(history) >= c["closed_day_min_dates"]:
            ref = median(n for _, n in history)
            if ref >= c["closed_day_min_ref"] and traded < c["closed_day_ratio"] * ref:
                closed[epoch] = {"date": utc_date(epoch).isoformat(), "traded": traded, "ref": float(ref)}
                continue
        history.append((epoch, traded))
    return closed


def _signal_history(rows, c):
    """Each ASOF match supplies the date's highest selected price and the preceding dates on that line."""
    lags = "".join(f", LAG({col}, {i}) OVER w AS {col}{i}"
                   for i in range(1, c["spike_dates"]) for col in ("trade_epoch", "px"))
    daily = f"SELECT symbol, trade_epoch, MAX(px) AS px FROM {rows} GROUP BY symbol, trade_epoch"
    return f"(SELECT *{lags} FROM ({daily}) WINDOW w AS (PARTITION BY symbol ORDER BY trade_epoch))"


def _signal_spike(c):
    """SQL for row r against history f. Each in-range date votes for or against, and a tie stays."""
    def vote(px):
        return f"IF({_within('r.px', px, c['spike_ratio'])}, 1, -1)"

    span = c["spike_days"] * LAG_DAY
    votes = [vote("f.px")]
    for i in range(1, c["spike_dates"]):
        votes.append(f"IF(r.trade_epoch - f.trade_epoch{i} <= {span}, {vote(f'f.px{i}')}, 0)")
    return f"""r.trade_epoch - f.trade_epoch BETWEEN {LAG_DAY} AND {span}
               AND ({" + ".join(votes)}) < 0"""


def _signal_rejections(con, source, price, nonbench, c):
    """Populate _sp_drop with one reason per rejected source row, even for duplicate prints."""
    closed = _signal_closed_dates(con, source, nonbench, c)
    con.execute(f"""CREATE TEMP TABLE _sp_rows AS
        SELECT p.rowid AS rid, symbol, trade_epoch, {price} AS px, COALESCE(volume > 0, FALSE) AS traded,
               CASE WHEN trade_epoch IN (SELECT unnest(?::BIGINT[])) THEN 'closed_day'
                    WHEN {price} IS NULL OR {price} <= 0 OR NOT isfinite({price}::DOUBLE)
                        THEN 'nonpositive' END AS reason
        FROM {source} p WHERE {nonbench}""", [list(closed)])

    # A rejected trade still votes on later trades, but cannot vouch for a quote.
    spike = _signal_spike(c)
    con.execute(f"""CREATE TEMP TABLE _sp_trades AS
        WITH trades AS (SELECT rid, symbol, trade_epoch, px FROM _sp_rows WHERE traded AND reason IS NULL)
        SELECT r.*, COALESCE({spike}, FALSE) AS spike
        FROM trades r ASOF LEFT JOIN {_signal_history("trades", c)} f
          ON r.symbol = f.symbol AND r.trade_epoch > f.trade_epoch""")

    # The first valid trade always stays. No earlier kept trade means every earlier row was a quote.
    con.execute(f"""CREATE TEMP TABLE _sp_drop AS
        WITH kept AS (SELECT symbol, trade_epoch, MAX(px) AS px FROM _sp_trades
                      WHERE NOT spike GROUP BY symbol, trade_epoch),
        quotes AS (
            SELECT r.rid, r.symbol, r.trade_epoch, r.px, t.px AS last_px,
                   t.trade_epoch IS NULL AS before_trade, r.trade_epoch - t.trade_epoch AS age
            FROM (SELECT * FROM _sp_rows WHERE NOT traded AND reason IS NULL) r
            ASOF LEFT JOIN kept t ON r.symbol = t.symbol AND r.trade_epoch > t.trade_epoch),
        early AS (SELECT * FROM quotes WHERE before_trade)
        SELECT rid, reason FROM _sp_rows WHERE reason IS NOT NULL
        UNION ALL SELECT rid, 'spike' FROM _sp_trades WHERE spike
        UNION ALL
        SELECT rid, 'stale_quote' FROM quotes
        WHERE NOT before_trade AND age <= {c["quote_days"] * LAG_DAY}
          AND NOT {_within("px", "last_px", c["quote_ratio"])}
        UNION ALL
        SELECT r.rid, 'spike' FROM early r ASOF JOIN {_signal_history("early", c)} f
          ON r.symbol = f.symbol AND r.trade_epoch > f.trade_epoch
        WHERE {spike}""")

    rows = con.execute(f"SELECT COUNT(*) FROM {source}").fetchone()[0]
    reasons = dict.fromkeys(("closed_day", "spike", "stale_quote", "nonpositive"), 0)
    reasons.update(con.execute("SELECT reason, COUNT(*) FROM _sp_drop GROUP BY reason").fetchall())
    return {"rows": rows, "kept": rows - sum(reasons.values()), **reasons, "closed_dates": list(closed.values())}


def build_signal_prices(con, bench_symbols, cfg, price="close", source="prices_cache", table="signal_prices"):
    """Build dc-5's ranking table from source, which it never changes: the rows of the raw fetch each kept or left out
    on bars dated on or before them (METHODOLOGY.md, "Signal prices"). source must hold each line's days without gaps
    over the lookback: a window a quarter leaves nothing to test a bar against. The counts returned include the exempt
    benchmarks' rows."""
    def identifier(name):
        return '"' + name.replace('"', '""') + '"'

    c = _signal_config(cfg)
    temps = ("_sp_rows", "_sp_trades", "_sp_drop")
    if source.lower() == table.lower() or source.lower() in temps or table.lower() in temps:
        raise ValueError(f"signal_prices needs distinct source and output tables: {source}, {table}")
    source, table = identifier(source), identifier(table)
    columns = {row[0].lower() for row in con.execute(f"DESCRIBE {source}").fetchall()}
    for name in ("trade_epoch", "symbol", "volume", price):
        if name.lower() not in columns:
            raise ValueError(f"{source} is missing {name}")
    if "rowid" in columns:   # it would hide DuckDB's own, which names each row here
        raise ValueError(f"{source} has a rowid column")

    price = identifier(price)
    bench = _sql_list(str(s).strip().strip("'") for s in bench_symbols)
    nonbench = f"symbol NOT IN ({bench})" if bench else "TRUE"
    # One transaction: an error at any statement rolls back the working tables and keeps an earlier output.
    txn = con.execute("BEGIN TRANSACTION")
    try:
        stats = _signal_rejections(con, source, price, nonbench, c)
        con.execute(f"""CREATE OR REPLACE TABLE {table} AS
            SELECT p.* FROM {source} p ANTI JOIN _sp_drop d ON p.rowid = d.rid""")
        con.execute("; ".join(f"DROP TABLE temp.{name}" for name in temps))
        con.execute("COMMIT")
    except BaseException:
        txn.rollback()
        raise
    return stats


def mark_nvdr_twins(con, table="isin_map"):
    """Check N: key each SET NVDR line (X-R.BK) to its ordinary line's security.

    Adds sec_key VARCHAR and nvdr BOOLEAN to load_isin_map()'s table. X-R.BK gets sec_key = X.BK's
    normalised ISIN and nvdr = TRUE when X.BK is in the map, both ISINs share characters 1 to 6 and
    character 10 of the NVDR's ISIN is R. Every other row keeps NULLs, so isin_dedup_sql(twin_key=True)
    keys it on its own ISIN. Returns the number of NVDR symbols linked.
    """
    con.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS sec_key VARCHAR")
    con.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS nvdr BOOLEAN")
    con.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS class_twin BOOLEAN")   # ur-2's twins (mark_class_twins)
    con.execute(f"""
        UPDATE {table} AS t SET sec_key = o.isin, nvdr = TRUE
        FROM (SELECT symbol, MIN(NULLIF(UPPER(TRIM(isin)), '')) AS isin FROM {table} GROUP BY symbol) o
        WHERE t.symbol LIKE '%-R.BK'
          AND o.symbol = LEFT(t.symbol, LENGTH(t.symbol) - 5) || '.BK'
          AND o.isin IS NOT NULL
          AND SUBSTR(UPPER(TRIM(t.isin)), 1, 6) = SUBSTR(o.isin, 1, 6)
          AND SUBSTR(UPPER(TRIM(t.isin)), 10, 1) = 'R'""")
    return con.execute(f"SELECT COUNT(DISTINCT symbol) FROM {table} WHERE nvdr").fetchone()[0]


def _twin_ranked_sql(candidates_sql, target_date, offset_days, min_entry_price, window_days=10,
                     isin_table="isin_map", prices_table="prices_cache", traded_table=None):
    """isin_dedup_sql's ranking under the twin key, every row kept, with _tw_key, _tw_nvdr, _isin_rn."""
    shifted = target_date + timedelta(days=offset_days)
    lo, hi = utc_epoch(shifted), utc_epoch(shifted + timedelta(days=window_days))
    traded_order, traded_join = _dedup_traded_clauses(traded_table)
    return f"""
            SELECT _c.*, COALESCE(_i.sec_key, _i.isin, _c.symbol) AS _tw_key,
                   COALESCE(_i.nvdr, FALSE) AS _tw_nvdr,
                   ROW_NUMBER() OVER (
                PARTITION BY COALESCE(_i.sec_key, _i.isin, _c.symbol)
                ORDER BY CASE WHEN _px.adjClose > 0 AND _px.adjClose >= {float(min_entry_price)}
                              THEN 0 ELSE 1 END,
                         {traded_order}CASE WHEN COALESCE(_i.nvdr, FALSE) OR COALESCE(_i.class_twin, FALSE) THEN 1 ELSE 0 END,
                         CASE WHEN _i.live THEN 0 ELSE 1 END, CASE WHEN _i.home THEN 0 ELSE 1 END,
                         _c.symbol) AS _isin_rn
            FROM ({candidates_sql}) _c
            LEFT JOIN (SELECT symbol, MIN(NULLIF(UPPER(TRIM(isin)), '')) AS isin,
                              BOOL_OR(isActivelyTrading) AS live, BOOL_OR(home_ccy) AS home,
                              MIN(sec_key) AS sec_key, BOOL_OR(nvdr) AS nvdr, BOOL_OR(class_twin) AS class_twin
                       FROM {isin_table} GROUP BY symbol) _i ON _i.symbol = _c.symbol
            LEFT JOIN (SELECT symbol, adjClose FROM {prices_table}
                       WHERE trade_epoch >= {lo} AND trade_epoch <= {hi}
                       QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol
                           ORDER BY trade_epoch ASC, adjClose DESC NULLS LAST) = 1) _px
                ON _px.symbol = _c.symbol{traded_join}"""


def nvdr_twins_sql(candidates_sql, target_date, offset_days, min_entry_price, window_days=10,
                   isin_table="isin_map", prices_table="prices_cache", traded_table=None):
    """(kept, merged, kept_nvdr) for every pair isin_dedup_sql(twin_key=True) collapses across an NVDR
    link. Binds the same `?` parameters as candidates_sql, once."""
    r = _twin_ranked_sql(candidates_sql, target_date, offset_days, min_entry_price, window_days,
                         isin_table, prices_table, traded_table=traded_table)
    return f"""
        WITH _r AS ({r})
        SELECT DISTINCT k.symbol AS kept, m.symbol AS merged, k._tw_nvdr AS kept_nvdr
        FROM _r k JOIN _r m ON m._tw_key = k._tw_key AND m._isin_rn > 1 AND m.symbol <> k.symbol
        WHERE k._isin_rn = 1 AND (k._tw_nvdr OR m._tw_nvdr)"""


CAP_CHECK_DDL = ("CREATE OR REPLACE TABLE cap_check(symbol VARCHAR, filing_epoch BIGINT, market_cap DOUBLE,"
                 " pf DOUBLE, pf_source VARCHAR, pf_cons DOUBLE, pf_fwd DOUBLE, u DOUBLE, n_traded BIGINT,"
                 " lines BIGINT, k DOUBLE, rule VARCHAR, cap_div DOUBLE, sh_restated DOUBLE, sh_step DOUBLE)")
CAP_INPUTS_DDL = ("CREATE OR REPLACE TABLE cap_inputs(symbol VARCHAR, filing_epoch BIGINT, market_cap DOUBLE,"
                  " net_income DOUBLE, eps DOUBLE, shares DOUBLE, n_bars BIGINT, n_traded BIGINT,"
                  " turnover DOUBLE, pf_raw DOUBLE, pf_splits DOUBLE, pf_cons DOUBLE, pf_fwd DOUBLE,"
                  " next_split BIGINT, sh_restated DOUBLE, sh_step DOUBLE)")
# A floor's failing side, for check M's events: over the floor on the raw cap, not on cap_used.
CAP_FAIL_TEST = "km.marketCap > ? AND (km.cap_used IS NULL OR km.cap_used <= ?)"


def cap_used_sql(m="m", cc="cc"):
    """The cap a floor reads under check M: NULL for an ineligible FY row, else marketCap / cap_div."""
    return (f"CASE WHEN {cc}.rule = 'ineligible' THEN NULL WHEN {cc}.cap_div IS NOT NULL"
            f" THEN {m}.marketCap / {cc}.cap_div ELSE {m}.marketCap END")


def empty_cap_check(con):
    """A typed, empty cap_check: the floors LEFT JOIN it, so cap_used is marketCap everywhere."""
    con.execute(CAP_CHECK_DDL)


def cap_check_sql(sym_filter_sql, mktcap_min, date_ranges, cfg=DATA_CHECKS_V1, require_roe=True, *, extra_floors=""):
    """Build check M's query for FY key_metrics rows above the unconverted floor.

    With floor FX enabled, extra_floors also admits every positive cap reported in a different
    currency from the floor. Both groups require returnOnEquity unless require_roe is False.

    Per (symbol, FY period end): marketCap, the same FY's net income, EPS and weighted shares, the
    last `bars` stock_eod dates up to the period end, one row per date with the traded row kept
    first (count, traded count, median close x volume of
    the traded ones), stock_eod close over the raw close on the latest day both exist, and over the
    splits_calendar events after the period end: the product of denominator / numerator (pf_splits),
    of the consolidations alone (pf_cons) and of the forward splits of split_min or more (pf_fwd).
    An event whose ratio passes split_max either way (4541.T's 1:70,384,700 is a delisting cash-out,
    and FMP's prices do not carry it) is left out of all three. A record repeating the ratio of a record
    kept within split_dup_days before it is a duplicate and counts once (AMCR's two 2026-01-15 1:5
    rows); records are read in date order against the ones kept, so a chain of repeats cannot drop a
    record further than that from every kept one. next_split is the first later record's date. FMP's
    FY share counts (weightedAverageShsOut) tell how the row's shares sit against each later record:
    the count of the last FY before it against the first FY on or after it (records between the same
    two FYs taken together, ratio q = numerator / denominator). Within share_tol of 1 the count was
    restated for the record (no step); when the log of its change is share_step times the log of q
    (the same direction, at least half as large and at most twice) it steps there (the count is as
    traded); records under share_tol squared either way, or with no FY on one side, tell nothing.
    sh_restated is the product of q over the restated records, sh_step that of 1 / q over the stepping
    ones.
    date_ranges [(first, last)] bound the bar scans to the days before each period end. The server's
    dateEpoch columns are UINTEGER and some split records sit at 0, so epochs are cast to BIGINT first.
    """
    c = cfg["cap"]
    look = int(c["lookback_days"]) * 86400
    smax, smin = math.log(float(c["split_max"])), math.log(float(c["split_min"]))
    dup, lt = int(c["split_dup_days"]) * 86400, math.log(float(c["share_tol"]))
    st_lo, st_hi = (float(v) for v in c["share_step"])
    days = lambda col: " OR ".join(f"({col} >= '{a}' AND {col} <= '{b}')" for a, b in date_ranges) or "FALSE"
    roe = " AND returnOnEquity IS NOT NULL" if require_roe else ""
    size = f"marketCap > {float(mktcap_min)}"
    if extra_floors:
        size = f"({size} OR {extra_floors})"
    return f"""
        WITH RECURSIVE km AS (
            SELECT symbol, CAST(dateEpoch AS BIGINT) AS fe, marketCap FROM key_metrics
            WHERE period = 'FY'{roe} AND {size}
              AND {sym_filter_sql}
            QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, dateEpoch ORDER BY marketCap DESC) = 1),
        inc AS (
            SELECT symbol, dateEpoch AS fe, netIncome, eps, weightedAverageShsOut FROM income_statement
            WHERE period = 'FY' AND symbol IN (SELECT symbol FROM km)
            QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, dateEpoch
                                       ORDER BY filingDate DESC NULLS LAST, netIncome DESC NULLS LAST) = 1),
        kb AS (
            SELECT symbol, fe, fe // {look} AS blk FROM km
            UNION ALL SELECT symbol, fe, fe // {look} - 1 FROM km),
        bars AS (
            SELECT symbol, fe, e, close, volume, ROW_NUMBER() OVER (PARTITION BY symbol, fe ORDER BY e DESC) AS rn
            FROM (
                SELECT kb.symbol, kb.fe, e.dateEpoch AS e, e.close, e.volume
                FROM stock_eod e JOIN kb ON e.symbol = kb.symbol AND e.dateEpoch // {look} = kb.blk
                WHERE ({days("e.date")}) AND e.dateEpoch <= kb.fe AND e.dateEpoch > kb.fe - {look}
                QUALIFY ROW_NUMBER() OVER (PARTITION BY kb.symbol, kb.fe, e.dateEpoch
                                           ORDER BY e.volume DESC NULLS LAST, e.close DESC NULLS LAST) = 1) one_per_day),
        lb AS (SELECT * FROM bars WHERE rn <= {int(c["bars"])}),
        raw AS (
            SELECT symbol, dateEpoch AS e, MAX(adjClose) AS raw_close FROM stock_prices_non_split_adjusted_daily
            WHERE ({days("date")}) AND adjClose > 0 AND symbol IN (SELECT symbol FROM km)
            GROUP BY symbol, dateEpoch),
        pfr AS (
            SELECT lb.symbol, lb.fe, arg_max(lb.close / raw.raw_close, lb.e) AS pf_raw
            FROM lb JOIN raw ON raw.symbol = lb.symbol AND raw.e = lb.e
            WHERE lb.close > 0 GROUP BY lb.symbol, lb.fe),
        agg AS (
            SELECT symbol, fe, COUNT(*) AS n_bars,
                   SUM(CASE WHEN volume > 0 AND close > 0 THEN 1 ELSE 0 END) AS n_traded,
                   MEDIAN(CASE WHEN volume > 0 AND close > 0 THEN close * volume END) AS turnover
            FROM lb GROUP BY symbol, fe),
        spr AS (
            SELECT DISTINCT symbol, CAST(dateEpoch AS BIGINT) AS se, numerator AS num, denominator AS den
            FROM splits_calendar
            WHERE symbol IN (SELECT symbol FROM km) AND numerator > 0 AND denominator > 0
              AND ABS(LN(denominator / numerator)) <= {smax}),
        spo AS (
            SELECT symbol, se, num, den, DENSE_RANK() OVER (ORDER BY symbol, num / den) AS gid,
                   ROW_NUMBER() OVER (PARTITION BY symbol, num / den ORDER BY se, num) AS rn
            FROM spr),
        spk AS (
            SELECT gid, rn, symbol, se, num, den, se AS kept_se, TRUE AS keep FROM spo WHERE rn = 1
            UNION ALL
            SELECT o.gid, o.rn, o.symbol, o.se, o.num, o.den,
                   CASE WHEN o.se > k.kept_se + {dup} THEN o.se ELSE k.kept_se END, o.se > k.kept_se + {dup}
            FROM spk k JOIN spo o ON o.gid = k.gid AND o.rn = k.rn + 1),
        sp AS (SELECT symbol, se, LN(num / den) AS lq FROM spk WHERE keep),
        spl AS (
            SELECT km.symbol, km.fe, EXP(SUM(-s.lq)) AS pf_splits, EXP(SUM(GREATEST(-s.lq, 0))) AS pf_cons,
                   EXP(SUM(CASE WHEN s.lq >= {smin} THEN s.lq ELSE 0 END)) AS pf_fwd, MIN(s.se) AS next_split
            FROM km JOIN sp s ON s.symbol = km.symbol AND s.se > km.fe
            GROUP BY km.symbol, km.fe),
        sh AS (SELECT symbol, fe AS sfe, weightedAverageShsOut AS s FROM inc WHERE weightedAverageShsOut > 0),
        sb AS (
            SELECT p.symbol, p.se, p.lq, MAX(CASE WHEN h.sfe < p.se THEN h.sfe END) AS bfe,
                   MIN(CASE WHEN h.sfe >= p.se THEN h.sfe END) AS afe
            FROM sp p JOIN sh h ON h.symbol = p.symbol GROUP BY p.symbol, p.se, p.lq),
        iv AS (
            SELECT b.symbol, MIN(b.se) AS first_se, SUM(b.lq) AS lq, LN(ha.s / hb.s) AS lr
            FROM sb b JOIN sh hb ON hb.symbol = b.symbol AND hb.sfe = b.bfe
            JOIN sh ha ON ha.symbol = b.symbol AND ha.sfe = b.afe
            GROUP BY b.symbol, b.bfe, b.afe, ha.s, hb.s),
        shv AS (
            SELECT km.symbol, km.fe,
                   EXP(SUM(CASE WHEN ABS(v.lq) > {2 * lt} AND ABS(v.lr) <= {lt} THEN v.lq ELSE 0 END)) AS sh_restated,
                   EXP(SUM(CASE WHEN ABS(v.lq) > {2 * lt} AND v.lr / v.lq BETWEEN {st_lo} AND {st_hi}
                                THEN -v.lq ELSE 0 END)) AS sh_step
            FROM km JOIN iv v ON v.symbol = km.symbol AND v.first_se > km.fe
            GROUP BY km.symbol, km.fe)
        SELECT km.symbol, km.fe AS filing_epoch, km.marketCap AS market_cap, inc.netIncome AS net_income,
               inc.eps, inc.weightedAverageShsOut AS shares, agg.n_bars, agg.n_traded, agg.turnover,
               pfr.pf_raw, spl.pf_splits, spl.pf_cons, spl.pf_fwd, spl.next_split, shv.sh_restated, shv.sh_step
        FROM km
        LEFT JOIN inc ON inc.symbol = km.symbol AND inc.fe = km.fe
        LEFT JOIN agg ON agg.symbol = km.symbol AND agg.fe = km.fe
        LEFT JOIN pfr ON pfr.symbol = km.symbol AND pfr.fe = km.fe
        LEFT JOIN spl ON spl.symbol = km.symbol AND spl.fe = km.fe
        LEFT JOIN shv ON shv.symbol = km.symbol AND shv.fe = km.fe
        ORDER BY km.symbol, km.fe"""


def apply_cap_rule(con, cfg=DATA_CHECKS_V1, inputs="cap_inputs"):
    """Check M's rule, from cap_inputs into cap_check (one row per symbol and FY period end).

    Inputs: pf_raw = close / raw close at the period end; pf_splits, pf_cons and pf_fwd = the later
    split records', consolidations' and forward splits' products; sh_restated, sh_step and next_split
    from FMP's FY share counts and the records (cap_check_sql);
    k = shares x EPS / net income, when |EPS| >= eps_min, |net income| >= net_income_min and the
    signs agree; u = the turnover of every line that carries the same FY cap as this row and shares
    an identical FY cap with it in at least sibling.min_shared_fy FYs (share classes of one company,
    so a traded sibling clears a thin class; one shared FY can be a coincidence between unrelated
    companies): the sum of each line's median close x volume of its traded bars, over marketCap,
    unknown when the lines hold under min_traded_bars traded bars between them. A line with no bars
    in the lookback (not listed yet, or gone) adds nothing to u, and the row is then not strict.

    D, the divisor, needs evidence beyond the split records that FMP's cap sits on as-traded shares
    times a restated price. P, the measured price factor, is pf_raw, or for a row with bars but no raw
    close the pf_raw of the same line's nearest FY row that has one with no split record between the
    two period ends (pf_source 'raw_fy'; TOPS FY2004 from FY2006). Then
      P >= pf_min       price evidence: D = P x pf_fwd (the share count carries the forward splits).
      P under pf_min    D = P x sh_restated: only records FMP's FY share count was seen restated for
                        move it, so pf_fwd never multiplies a price factor near 1 (0568.HK FY2006:
                        5:1, 1:10 and 2:1 restated, D 1; Bonjour FY2008: the 2010 forward splits
                        restated, D = 1.375 x 12).
      no P              share evidence: D = sh_step, the records at which the FY share count steps
                        (a line with no bars, or no raw close: the split products alone never lower).
    D = max(1, D). pf (gate, k agreement, the events) is P, else pf_splits.

    The row is checked when pf >= pf_min or pf_cons >= pf_min (forward and reverse splits can net
    out in pf). It is strict when pf >= pf_min and every line of its group has bars. Then, with
    K = k when k > k_min:
      K within k_tol of pf  the cap lowers to cap / K first, and u is read on that cap: it clears ->
                            'cap_over_k'; it fails -> as below, with divisor max(K, D).
      K disagreeing with pf turnover then k, as before: u clears -> 'cap_over_k' (cap / K); u fails ->
                            'ineligible' when strict (EPS, shares and prices sit on different bases,
                            HAO), else lowered as below, by max(K, D).
      no K                  u clears -> 'stands'.
    A failing u lowers the cap to cap / divisor ('cap_over_pf') when u on the lowered cap clears
    turnover_max or the row is not strict, else the row is 'ineligible' (cap_used NULL). An unknown
    u lowers it the same way. So a gate opened by the consolidations alone (pf under pf_min), or a
    group whose liquid line has no bars yet (ERIC-B.ST before 2000), lowers the cap and never
    excludes the row. Where that divisor is 1 (no evidence and no K: HAO FY2025, pf 1.0,
    consolidations 2560; a line with no bars whose share count never steps), or within 1e-9 of it
    (0760.HK FY2006: 2 x 0.5000000000000002), nothing can lower the cap: the row is 'unchecked', keeps
    FMP's cap and is counted in cap_rows_flagged. It never raises a cap. pf, the split products and
    the later FY share counts come from after the period end but only gate and size the lowering (they
    say how FMP restated the row): the decision reads k (same filing) and u (trading before the period
    end).
    Returns {cap_rows_checked, cap_rows_flagged, cap_unchecked}: every row, those whose rule is not
    'stands', and the 'unchecked' rows ({symbol, fy, cap, pf, pf_source, pf_cons, pf_fwd, sh_restated,
    sh_step, u, lines, k}).
    """
    c = cfg["cap"]
    pf_min, u_max, k_min = float(c["pf_min"]), float(c["turnover_max"]), float(c["k_min"])
    min_fy = int(cfg["sibling"]["min_shared_fy"])
    con.execute(CAP_CHECK_DDL)
    con.execute(f"""
        INSERT INTO cap_check
        WITH x0 AS (
            SELECT symbol, CAST(filing_epoch AS BIGINT) AS filing_epoch, CAST(market_cap AS DOUBLE) AS market_cap,
                   CAST(pf_raw AS DOUBLE) AS pf_raw, CAST(pf_splits AS DOUBLE) AS pf_splits,
                   CAST(pf_cons AS DOUBLE) AS pf_cons, CAST(pf_fwd AS DOUBLE) AS pf_fwd,
                   CAST(next_split AS BIGINT) AS next_split, CAST(sh_restated AS DOUBLE) AS sh_restated,
                   CAST(sh_step AS DOUBLE) AS sh_step,
                   CAST(n_bars AS BIGINT) AS n_bars, CAST(n_traded AS BIGINT) AS n_traded,
                   CAST(turnover AS DOUBLE) AS turnover,
                   CASE WHEN ABS(eps) >= {float(c["eps_min"])} AND ABS(net_income) >= {float(c["net_income_min"])}
                             AND SIGN(eps) = SIGN(net_income) AND shares > 0
                        THEN CAST(shares AS DOUBLE) * eps / net_income END AS k
            FROM {inputs}),
        bw AS (
            SELECT a.symbol, a.filing_epoch,
                   arg_min(b.pf_raw, ABS(b.filing_epoch - a.filing_epoch) * 2
                                     + CASE WHEN b.filing_epoch > a.filing_epoch THEN 0 ELSE 1 END) AS pf_line
            FROM x0 a JOIN x0 b ON b.symbol = a.symbol AND b.pf_raw IS NOT NULL
             AND ((b.filing_epoch > a.filing_epoch AND COALESCE(a.next_split > b.filing_epoch, TRUE))
               OR (b.filing_epoch < a.filing_epoch AND COALESCE(b.next_split > a.filing_epoch, TRUE)))
            WHERE a.pf_raw IS NULL AND COALESCE(a.n_bars, 0) > 0
            GROUP BY a.symbol, a.filing_epoch),
        x AS (
            SELECT x0.*, COALESCE(x0.pf_raw, bw.pf_line) AS pp, COALESCE(x0.pf_raw, bw.pf_line, x0.pf_splits) AS pf,
                   CASE WHEN x0.pf_raw IS NOT NULL THEN 'raw' WHEN bw.pf_line IS NOT NULL THEN 'raw_fy'
                        WHEN x0.pf_splits IS NOT NULL THEN 'splits' END AS pf_source
            FROM x0 LEFT JOIN bw ON bw.symbol = x0.symbol AND bw.filing_epoch = x0.filing_epoch),
        cls AS (
            SELECT a.symbol AS a, b.symbol AS b FROM x a JOIN x b
              ON a.filing_epoch = b.filing_epoch AND a.market_cap = b.market_cap AND a.symbol <> b.symbol
            GROUP BY a.symbol, b.symbol HAVING COUNT(DISTINCT a.filing_epoch) >= {min_fy}),
        mem AS (
            SELECT symbol AS a, filing_epoch, n_bars, n_traded, turnover FROM x
            UNION ALL
            SELECT s.a, m.filing_epoch, m.n_bars, m.n_traded, m.turnover
            FROM cls s JOIN x o ON o.symbol = s.a
            JOIN x m ON m.symbol = s.b AND m.filing_epoch = o.filing_epoch AND m.market_cap = o.market_cap),
        g AS (
            SELECT a AS symbol, filing_epoch, COUNT(*) AS lines, SUM(COALESCE(n_traded, 0)) AS g_traded,
                   SUM(CASE WHEN n_traded > 0 THEN turnover END) AS g_turnover,
                   BOOL_OR(COALESCE(n_bars, 0) = 0) AS missing
            FROM mem GROUP BY a, filing_epoch),
        y AS (
            SELECT x.*, g.lines, g.g_traded,
                   CASE WHEN g.g_traded >= {int(c["min_traded_bars"])} AND x.market_cap > 0
                        THEN g.g_turnover / x.market_cap END AS u,
                   COALESCE(x.pf >= {pf_min} OR x.pf_cons >= {pf_min}, FALSE) AS gate,
                   COALESCE(x.pf >= {pf_min}, FALSE) AND NOT g.missing AS strict,
                   GREATEST(1.0, CASE WHEN x.pp >= {pf_min} THEN x.pp * COALESCE(x.pf_fwd, 1.0)
                                      WHEN x.pp IS NOT NULL THEN x.pp * COALESCE(x.sh_restated, 1.0)
                                      ELSE COALESCE(x.sh_step, 1.0) END) AS d,
                   CASE WHEN x.k > {k_min} THEN x.k END AS kk,
                   COALESCE(x.k > {k_min} AND x.pf > 0 AND ABS(LN(x.k / x.pf)) <= LN({float(c["k_tol"])}), FALSE) AS agree
            FROM x JOIN g ON g.symbol = x.symbol AND g.filing_epoch = x.filing_epoch),
        z AS (
            SELECT *, GREATEST(d, COALESCE(kk, 1.0)) AS dk,
                   CASE WHEN NOT gate THEN 'stands'
                        WHEN agree AND u * kk >= {u_max} THEN 'cap_over_k'
                        WHEN kk IS NOT NULL AND NOT agree AND u >= {u_max} THEN 'cap_over_k'
                        WHEN kk IS NULL AND u >= {u_max} THEN 'stands'
                        WHEN kk IS NOT NULL AND NOT agree AND u < {u_max} AND strict THEN 'ineligible'
                        WHEN u IS NULL THEN 'lower'
                        WHEN u * GREATEST(d, COALESCE(kk, 1.0)) >= {u_max} THEN 'lower'
                        WHEN NOT strict THEN 'lower'
                        ELSE 'ineligible' END AS r
            FROM y)
        SELECT symbol, filing_epoch, market_cap, pf, pf_source, pf_cons, pf_fwd, u, g_traded, lines, k,
               CASE WHEN r = 'lower' AND dk > 1 + 1e-9 THEN 'cap_over_pf' WHEN r = 'lower' THEN 'unchecked' ELSE r END,
               CASE WHEN r = 'cap_over_k' THEN kk WHEN r = 'lower' AND dk > 1 + 1e-9 THEN dk END, sh_restated, sh_step
        FROM z""")
    dup = con.execute("SELECT COUNT(*) FROM (SELECT symbol, filing_epoch FROM cap_check"
                      " GROUP BY symbol, filing_epoch HAVING COUNT(*) > 1)").fetchone()[0]
    if dup:
        raise AssertionError(f"cap_check has {dup} duplicate (symbol, filing_epoch) keys: the floors would fan out")
    return _cap_counts(con)


def _cap_counts(con):
    n, flagged = con.execute("SELECT COUNT(*), COUNT(*) FILTER (WHERE rule <> 'stands') FROM cap_check").fetchone()
    # an unchecked row keeps FMP's cap, so it never fails a floor and leaves no cap event: listed here
    unchecked = [{"symbol": s, "fy": utc_date(fe).isoformat(), "cap": cap, "pf": _sig(pf), "pf_source": src,
                  "pf_cons": _sig(pfc), "pf_fwd": _sig(pff), "sh_restated": _sig(shr), "sh_step": _sig(shs),
                  "u": _sig(u), "lines": lines, "k": _sig(k)}
                 for s, fe, cap, pf, src, pfc, pff, shr, shs, u, lines, k in con.execute(
                     "SELECT symbol, filing_epoch, market_cap, pf, pf_source, pf_cons, pf_fwd, sh_restated, sh_step,"
                     " u, lines, k FROM cap_check WHERE rule = 'unchecked' ORDER BY symbol, filing_epoch").fetchall()]
    return {"cap_rows_checked": int(n), "cap_rows_flagged": int(flagged), "cap_unchecked": unchecked}


def load_cap_check(client, con, sym_filter_sql, mktcap_min, cfg=DATA_CHECKS_V1, verbose=False,
                   metrics_table="metrics_cache", require_roe=True):
    """Check M for a leg: one server query (cap_check_sql), then apply_cap_rule() into cap_check.

    The bar scans look back from each known FY period end in metrics_table where the cap
    exceeds the unconverted floor. With floor FX enabled, the scans also cover all positive
    foreign-currency caps, even below that cutoff. The returned cap_rows_checked counts both
    groups once per symbol and period end. Pass require_roe=False to keep rows without ROE.
    """
    # M can borrow a factor from another year. Keep all positive foreign filings
    # in its evidence so that adding a later FX rate can't change an earlier check.
    # Without a floor FX cache, historical callers keep the original check.
    foreign = con.execute("SELECT getvariable('floor_reporters')").fetchone()[0]
    extra = f"(marketCap > 0 AND reportedCurrency IN ({_sql_list(foreign)}))" if foreign else ""
    look = timedelta(days=int(cfg["cap"]["lookback_days"]))
    ranges = []
    size = "marketCap > ?" + (f" OR {extra}" if extra else "")
    for (fe,) in con.execute(f"SELECT DISTINCT filing_epoch FROM {metrics_table}"
                             f" WHERE filing_epoch IS NOT NULL AND ({size}) ORDER BY 1", [float(mktcap_min)]).fetchall():
        hi = utc_date(fe)
        if ranges and hi - look <= ranges[-1][1] + timedelta(days=1):
            ranges[-1][1] = max(ranges[-1][1], hi)
        else:
            ranges.append([hi - look, hi])
    con.execute(CAP_INPUTS_DDL)
    if ranges:
        con.execute("DROP TABLE cap_inputs")
        dated = f"dateEpoch IS NOT NULL AND ({sym_filter_sql})"
        sql = cap_check_sql(dated, mktcap_min, [(a.isoformat(), b.isoformat()) for a, b in ranges], cfg,
                            require_roe=require_roe, extra_floors=extra)
        if not query_parquet(client, sql, con, "cap_inputs", verbose=verbose, limit=5000000, timeout=600,
                             memory_mb=16384, threads=6):
            con.execute("DROP TABLE cap_inputs")   # query_parquet's empty placeholder has no columns
            con.execute(CAP_INPUTS_DDL)
        refuse_cut(client, "The plan's row cap cut the market-cap checks.")
    if extra and con.execute("SELECT 1 FROM cap_inputs WHERE market_cap <= ? LIMIT 1", [mktcap_min]).fetchone():
        # M borrows evidence across years and siblings. Keep the extra rows' own checks,
        # then restore the historical input set for the other checks and T's sibling test.
        apply_cap_rule(con, cfg)
        con.execute("CREATE TEMP TABLE extra_checks AS SELECT * FROM cap_check WHERE market_cap <= ?", [mktcap_min])
        con.execute("DELETE FROM cap_inputs WHERE market_cap <= ?", [mktcap_min])
        apply_cap_rule(con, cfg)
        con.execute("INSERT INTO cap_check FROM extra_checks")
        con.execute("DROP TABLE extra_checks")
        return _cap_counts(con)
    return apply_cap_rule(con, cfg)


def load_splits(client, con, sym_filter_sql, verbose=False):
    """splits(symbol, split_epoch, numerator, denominator): the leg's splits_calendar, for check F."""
    n = query_parquet(client, "SELECT symbol, dateEpoch AS split_epoch, numerator, denominator"
                              f" FROM splits_calendar WHERE {sym_filter_sql}", con, "_splits_raw", verbose=verbose)
    con.execute("CREATE OR REPLACE TABLE splits(symbol VARCHAR, split_epoch BIGINT, numerator DOUBLE,"
                " denominator DOUBLE)")
    if n:
        con.execute("INSERT INTO splits SELECT symbol, split_epoch, numerator, denominator FROM _splits_raw")
    con.execute("DROP TABLE _splits_raw")
    return n


SAME_BARS_MIN_WINDOWS = 3


def _sao_issuer(symbol):
    return symbol[:4] if symbol.endswith(".SA") else None


def same_bars_twin(a, b, class_twins, isin, sec_keys=None):
    """Why two held lines are one security the rules key already, or None. When `sec_keys` is provided (each
    line's live security key from isin_map, COALESCE(sec_key, isin, symbol), as _twin_ranked_sql partitions by),
    a pair is exempt if and only if both lines share one security key: conflicting ISINs that check N or
    mark_class_twins left unlinked are never exempted by ticker name. Without `sec_keys` (an offline bars scan),
    exempts check N NVDR names, SAO class-twin prefixes when `class_twins` is True, and equal non-empty ISINs."""
    if sec_keys is not None:
        return "same security key" if sec_keys.get(a) and sec_keys.get(a) == sec_keys.get(b) else None
    if any(x.endswith("-R.BK") and y == x[:-len("-R.BK")] + ".BK" for x, y in ((a, b), (b, a))):
        return "check N twin"
    if class_twins and _sao_issuer(a) is not None and _sao_issuer(a) == _sao_issuer(b):
        return "class twin"
    if isin.get(a) and isin.get(a) == isin.get(b):
        return "same ISIN: the leg's ISIN dedup books one of the two a period"
    return None


def same_bars_pairs(first_bars_by_date, starts=None, ends=None, class_twins=False, isin=None,
                    min_windows=SAME_BARS_MIN_WINDOWS, sec_keys=None):
    """(listed, exempt): pairs of held lines whose first window bars match (close to the cent, volume) in
    min_windows or more rebalance windows. first_bars_by_date maps rebalance date to {symbol: (bar date, close in
    cents, volume)} for traded first bars. Each record holds {"pair", "windows"}; a listed pair adds "own_windows",
    and an exempt pair adds "reason"."""
    starts, ends, isin = starts or {}, ends or {}, isin or {}
    hits = defaultdict(list)
    for rd in sorted(first_bars_by_date):
        got = first_bars_by_date[rd]
        same = defaultdict(list)
        for s, (_, cents, vol) in got.items():
            same[(cents, vol)].append(s)
        for group in same.values():
            for a, b in itertools.combinations(sorted(group), 2):
                hits[(a, b)].append((got[a][0], got[b][0]))
    listed, exempt = [], []
    for (a, b), days in sorted(hits.items()):
        if len(days) < min_windows:
            continue
        rec = {"pair": [a, b], "windows": [da for da, _ in days]}
        why = same_bars_twin(a, b, class_twins, isin, sec_keys=sec_keys)
        own = [da for da, db in days
               if all(starts.get(x, "") <= dx <= ends.get(x, "9999-12-31") for x, dx in ((a, da), (b, db)))]
        if why:
            exempt.append({**rec, "reason": why})
        elif len(own) < min_windows:
            exempt.append({**rec, "reason": f"line start or end: {len(own)} of {len(days)} windows inside both "
                                            "lines' own days"})
        else:
            listed.append({**rec, "own_windows": own})
    return listed, exempt


def _event_key(e):
    return (e["rebalance_date"], e["symbol"], e["check"], e.get("side") or "",
            json.dumps(e, sort_keys=True, default=str))


def _hand_by_span(entries):
    return {(e["symbol"], e["rebalance_date"], e["exit_date"]): e for e in entries}


def _fill_span(fill):
    return fill["symbol"], fill["entry_date"], fill["exit_date"]


def _hand_counts(events, prefix):
    kinds = Counter(e["kind"] if e["check"] == "hand" else "stale"
                    for e in events if e["check"] in ("hand", "hand_stale"))
    return {f"{prefix}_{k}": kinds[k] for k in ("rebuilt", "real", "kept", "stale")}


def hand_events(res):
    """The main book's hand and hand_stale records. In a both run the fills belong to the second book."""
    events = (res.get("data_checks") or {}).get("events") or []
    out = [e for e in events if e.get("check") in ("hand", "hand_stale")]
    if res.get("exit_method") == "ltp":
        fills = (res.get("ltp") or {}).get("fills") or []
        out.extend({"symbol": f["symbol"], "rebalance_date": f["entry_date"], **f["hand"]}
                   for f in fills if f.get("hand"))
    return out


class DataChecks:
    """One leg's data checks (dc-1 to dc-5 by cfg): records the checks and signal price counts for the results file.

    mode "on" runs every check. mode "uncapped" runs none: it exists for the same-day attribution
    arm, issues no query and leaves every count at 0. Both modes book with max_single_return=None.
    A topic's run_backtest builds an "uncapped" instance when it is called without one.
    The data_checks events cover window bars only. dc-5 records ranking bars separately in signal_prices.
    annotate_ltp writes F and L for fills, including dc-4's hand bookings, into the ltp block.
    full_holdings=True (opt-in, either mode): holdings_full() gives each invested period row every
    booked name with its bars, prices and return (the holdings string may list only the first names).
    """

    MODES = ("on", "uncapped")
    PRICE_KEYS = ("entry_bars_moved", "exit_bars_moved", "entries_lost", "exits_lost")
    LOST = {"entry": "entries_lost", "exit": "exits_lost"}

    def __init__(self, mode="on", cfg=DATA_CHECKS_V1, full_holdings=False):
        if mode not in self.MODES:
            raise ValueError(f"data checks mode {mode!r} not in {self.MODES}")
        self.mode, self.cfg, self.on, self.full_holdings = mode, cfg, mode == "on", bool(full_holdings)
        self.clean = {"rows_moved": {"closed_day": 0, "zero_volume": 0, "nonpositive_price": 0,
                                     **({"stale_repeat": 0} if "stale_repeat" in cfg else {})},
                      "symbol_windows_without_volume": 0, "flat_windows_moved": 0, "closed_day_test_skipped": 0,
                      "closed_dates": [], "sibling_gap_rows": 0, "sibling_gaps": []}
        self.cap = {"cap_rows_checked": 0, "cap_rows_flagged": 0, "cap_unchecked": []}
        self.signal_prices = None
        hand = cfg.get("factor_hand")
        self._hand = _hand_by_span(hand["entries"]) if hand else None
        self._fill_hand = _hand_by_span(cfg.get("fill_hand", {}).get("entries", ()))
        self._fill_booked = {}
        self._hand_pending, self._hand_booked = {}, {}
        self.twins_linked = self.factor_checked = 0
        self.events, self.large_moves, self.periods = [], [], {}

    # ---- leg-wide steps, recorded by the topic's fetch
    def record_clean(self, stats):
        self.clean = stats

    def rank_table(self, con, bench_symbols, price="close"):
        """Make signal_prices, the table a dc-5 topic ranks on. Call it in either mode before check T: "uncapped" runs
        no check, so its table is a view of prices_cache as the run leaves it."""
        if self.on:
            self.signal_prices = build_signal_prices(con, bench_symbols, self.cfg, price=price)
        else:
            con.execute("CREATE OR REPLACE VIEW signal_prices AS SELECT * FROM prices_cache")

    def record_cap(self, stats):
        self.cap = stats

    def record_twins_linked(self, n):
        self.twins_linked = int(n)

    def _period(self, d):
        return self.periods.setdefault(d.isoformat(), {})

    def _event(self, d, symbol, check, side=None, **fields):
        self.events.append({"rebalance_date": d.isoformat(), "symbol": symbol, "check": check, "side": side,
                            **fields})

    # ---- per screen
    def twins(self, con, candidates_sql, params, target_date, offset_days, min_entry_price, kept):
        """Check N's events: each kept (screened) line that absorbed a twin across an NVDR link."""
        n = 0
        if self.on:
            keep = set(kept)
            rows = con.execute(nvdr_twins_sql(candidates_sql, target_date, offset_days, min_entry_price),
                               list(params)).fetchall()
            for k, m, k_nvdr in sorted(rows):
                if k in keep:
                    n += 1
                    self._event(target_date, k, "twin", merged=m, reason="stand_in" if k_nvdr else "ordinary_first")
        self._period(target_date)["twins_collapsed"] = n
        return n

    def caps(self, con, sql, params, target_date, floor, check="cap"):
        """Check M's events: candidates over `floor` on the raw cap that fail it on cap_used.

        `sql` is the screen's candidate SELECT with CAP_FAIL_TEST as its floor and km_epoch, raw_cap
        among its columns."""
        n = 0
        if self.on:
            rows = con.execute(f"""
                SELECT DISTINCT c.symbol, c.km_epoch, c.raw_cap, cc.pf, cc.pf_source, cc.pf_cons, cc.pf_fwd,
                       cc.sh_restated, cc.sh_step, cc.u, cc.lines, cc.k, cc.rule, cc.cap_div
                FROM ({sql}) c LEFT JOIN cap_check cc ON cc.symbol = c.symbol AND cc.filing_epoch = c.km_epoch
                ORDER BY c.symbol, c.km_epoch""", list(params)).fetchall()
            for sym, fe, cap, pf, src, pfc, pff, shr, shs, u, lines, k, rule, div in rows:
                n += 1
                used = None if rule == "ineligible" else (cap / div if div else cap)
                self._event(target_date, sym, check, fy=utc_date(fe).isoformat(), cap=cap, k=_sig(k), pf=_sig(pf),
                            pf_source=src, pf_cons=_sig(pfc), pf_fwd=_sig(pff), sh_restated=_sig(shr),
                            sh_step=_sig(shs), u=_sig(u), lines=lines, rule=rule, cap_div=_sig(div),
                            cap_used=_sig(used, 10), floor=floor)
        self._period(target_date)[f"{check}_excluded"] = n
        return n

    # ---- per priced period
    @staticmethod
    def _window(target_date, offset_days, window_days=10):
        shifted = target_date + timedelta(days=offset_days)
        return utc_epoch(shifted), utc_epoch(shifted + timedelta(days=window_days))

    @classmethod
    def _bars(cls, con, symbols, target_date, offset_days):
        """get_prices' bar per symbol (same window and order), with its date, close and volume."""
        if not symbols:
            return {}
        lo, hi = cls._window(target_date, offset_days)
        syms = ",".join("'{}'".format(s.replace("'", "''")) for s in symbols)
        rows = con.execute(f"""
            SELECT symbol, trade_epoch, adjClose, close, volume FROM prices_cache
            WHERE symbol IN ({syms}) AND trade_epoch >= {lo} AND trade_epoch <= {hi}
            QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY trade_epoch ASC, adjClose DESC NULLS LAST,
                                       close DESC NULLS LAST, volume DESC NULLS LAST) = 1""").fetchall()
        return {r[0]: {"date": utc_date(r[1]).isoformat(), "epoch": int(r[1]), "adjClose": r[2], "close": r[3],
                       "volume": r[4]} for r in rows}

    @classmethod
    def _first_moved(cls, con, symbols, target_date, offset_days):
        """{symbol: row} where the window's first row over the cache and prices_dropped is one T moved."""
        if not symbols:
            return {}
        lo, hi = cls._window(target_date, offset_days)
        syms = ",".join("'{}'".format(s.replace("'", "''")) for s in symbols)
        w = f"symbol IN ({syms}) AND trade_epoch >= {lo} AND trade_epoch <= {hi}"
        rows = con.execute(f"""
            SELECT symbol, trade_epoch, adjClose, close, volume, reason FROM (
                SELECT symbol, trade_epoch, adjClose, close, volume, NULL AS reason FROM prices_cache WHERE {w}
                UNION ALL
                SELECT symbol, trade_epoch, adjClose, close, volume, reason FROM prices_dropped WHERE {w})
            QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY trade_epoch ASC, adjClose DESC NULLS LAST,
                                       CASE WHEN reason IS NULL THEN 0 ELSE 1 END, reason) = 1""").fetchall()
        return {r[0]: {"date": utc_date(r[1]).isoformat(), "adjClose": r[2], "close": r[3], "volume": r[4],
                       "reason": r[5]} for r in rows if r[5] is not None}

    def _splits(self, con, spans):
        """{symbol: [split events with |ln(denominator / numerator)| >= ln split_min in (lo, hi]]}."""
        if not spans:
            return {}
        vals = ",".join("('{}', {}, {})".format(s.replace("'", "''"), lo, hi) for s, (lo, hi) in spans.items())
        rows = con.execute(f"""
            WITH m(symbol, lo, hi) AS (VALUES {vals})
            SELECT s.symbol, s.split_epoch, s.numerator, s.denominator FROM splits s JOIN m ON m.symbol = s.symbol
            WHERE s.split_epoch > m.lo AND s.split_epoch <= m.hi AND s.numerator > 0 AND s.denominator > 0
              AND ABS(LN(s.denominator / s.numerator)) >= LN({float(self.cfg['factor']['split_min'])})
            ORDER BY s.symbol, s.split_epoch, s.numerator, s.denominator""").fetchall()
        out = {}
        for s, e, num, den in rows:
            out.setdefault(s, []).append({"date": utc_date(e).isoformat(), "numerator": num, "denominator": den})
        return out

    def hand(self, clean, entry_date, exit_date, filled=(), record=True):
        """Apply check F to filter_returns' (symbol, raw return, mcap) rows before costs. Window exits
        use factor_hand from dc-3 and names in filled use fill_hand from dc-4. Only a rebuilt match within
        its list's log_tolerance changes the return. A stale match books as given and records hand_stale.
        Window events wait for prices() to confirm a held period. A fill records its match immediately,
        even on the second book of --exit-method both (record=False)."""
        if self._hand is None or not self.on:
            return clean
        span = (entry_date.isoformat(), exit_date.isoformat())
        out, pend = [], []
        for s, ret, mc in clean:
            key = (s, *span)
            is_fill = s in filled
            e = self._fill_hand.get(key) if is_fill else self._hand.get(key)
            if e is None:
                out.append((s, ret, mc))
                continue
            tol = self.cfg["fill_hand" if is_fill else "factor_hand"]["log_tolerance"]
            near = ret > -1 and e["return_adj"] > -1 and abs(math.log1p(ret) - math.log1p(e["return_adj"])) <= tol
            booked = e["booked"] if near and e["kind"] == "rebuilt" else ret
            fields = {"check": "hand" if near else "hand_stale", "kind": e["kind"], "booked": _sig(booked),
                      "return_adj": _sig(ret), "listed_return_adj": e["return_adj"], "range": e["range"]}
            if is_fill:
                self._fill_booked[key] = fields
                self._remember_rebuilt(key, fields, ret)
            else:
                pend.append((key, fields, ret))
            out.append((s, booked, mc))
        if record:
            self._hand_pending[span[0]] = pend
        return out

    def _remember_rebuilt(self, key, fields, ret):
        if fields["check"] == "hand" and fields["kind"] == "rebuilt":
            self._hand_booked[key] = round(ret, 6)   # holdings_full's rounding

    def _commit_hand(self, entry_date, held):
        """Commit the period's window hand events only when it is held."""
        pend = self._hand_pending.pop(entry_date.isoformat(), [])
        for key, fields, ret in pend if held else []:
            self._event(entry_date, key[0], **fields)
            self._remember_rebuilt(key, fields, ret)

    def prices(self, con, entry_date, exit_date, symbol_data, offset_days, min_entry_price, held=True,
               exit_offset_days=None):
        """Checks on one priced period's window bars: T's bar events, then for a held book L and F.
        exit_offset_days: the exit's offset when it differs (RunWindow.exit_offset); None uses offset_days.

        symbol_data is the topic's (symbol, entry, exit, mcap) list from get_prices. The bars are read
        again with their dates and closes, and must carry the same adjClose (an assert). F only
        records: a holding is flagged when its stage-1 drift (adjClose / close at the exit bar over the
        same at the entry bar) leaves the band, a split of ratio split_min or more falls in (entry bar,
        exit bar], or it is on L."""
        self._commit_hand(entry_date, held)
        p = self._period(entry_date)
        p.update(entry_bars_moved=0, exit_bars_moved=0, entries_lost=0, exits_lost=0, factor_flags=0)
        if not self.on:
            return
        syms = [s for s, *_ in symbol_data]
        x_off = offset_days if exit_offset_days is None else exit_offset_days
        bars = {"entry": self._bars(con, syms, entry_date, offset_days),
                "exit": self._bars(con, syms, exit_date, x_off)}
        for s, ep, xp, _ in symbol_data:
            for side, px in (("entry", ep), ("exit", xp)):
                got = bars[side].get(s, {}).get("adjClose")
                if got != px:
                    raise AssertionError(f"data checks: {side} bar of {s} on {entry_date} reads {got}, get_prices {px}")
        out = lambda b: None if b is None else {k: b[k] for k in ("date", "adjClose", "close", "volume")}
        for side, d, off in (("entry", entry_date, offset_days), ("exit", exit_date, x_off)):
            for s, row in sorted(self._first_moved(con, syms, d, off).items()):
                used = bars[side].get(s)
                if used is None:   # T moved every row of the window
                    p[self.LOST[side]] += 1
                    self._event(entry_date, s, f"{side}_lost", side=side, first_bar=row)
                else:
                    p[f"{side}_bars_moved"] += 1
                    self._event(entry_date, s, f"{side}_bar", side=side, first_bar=row, used_bar=out(used))
        if not held:
            return
        held_syms = [(s, ep, xp) for s, ep, xp, _ in symbol_data
                     if entry_usable(ep, min_entry_price) and xp is not None and xp > 0]
        spans = {s: (bars["entry"][s]["epoch"], bars["exit"][s]["epoch"]) for s, _, _ in held_syms}
        splits = self._splits(con, spans)
        lo, hi = self.cfg["factor"]["band"]
        for s, ep, xp in held_syms:
            e, x = bars["entry"][s], bars["exit"][s]
            self.factor_checked += 1
            reasons = []
            if abs(math.log(xp / ep)) >= self.cfg["large_move_log"]:
                reasons.append("large_move")
                self.large_moves.append({"rebalance_date": entry_date.isoformat(), "symbol": s,
                                         "return": _sig(xp / ep - 1), "entry_bar": out(e), "exit_bar": out(x)})
            closes = bool(e["close"] and x["close"] and e["close"] > 0 and x["close"] > 0)
            drift = (x["adjClose"] / x["close"]) / (e["adjClose"] / e["close"]) if closes else None
            if drift is not None and not lo <= drift <= hi:
                reasons.append("band")
            if s in splits:
                reasons.append("split")
            if reasons:
                p["factor_flags"] += 1
                self._event(entry_date, s, "factor_flag", entry_bar_date=e["date"], exit_bar_date=x["date"],
                            drift=_sig(drift), r_adj=_sig(xp / ep - 1),
                            r_close=_sig(x["close"] / e["close"] - 1) if closes else None,
                            splits=splits.get(s, []), reasons=sorted(reasons))

    def annotate_ltp(self, con, ltp, block):
        """Write F and L into the ltp block. Drift reads the fill's original adjClose and large_moves
        reads its ltp. From dc-4 the fill also carries its hand booking, which changes neither test."""
        if not (self.on and getattr(ltp, "traded_only", False)):
            return
        lo, hi = self.cfg["factor"]["band"]
        n, moves = 0, []
        for f in ltp.fills:
            e0 = utc_epoch(date.fromisoformat(f["entry_bar"]))
            e = con.execute("SELECT adjClose, close FROM prices_cache WHERE symbol = ? AND trade_epoch = ?"
                            " ORDER BY adjClose DESC NULLS LAST, close DESC NULLS LAST LIMIT 1",
                            [f["symbol"], e0]).fetchone()
            drift = None   # on the fill's own adjClose: a close-basis fill keeps the flag that repaired it
            if e and e[0] and e[1] and e[1] > 0 and f.get("ltp_close") and f["ltp_close"] > 0:
                drift = (f.get("ltp_adj", f["ltp"]) / f["ltp_close"]) / (e[0] / e[1])
            sp = self._splits(con, {f["symbol"]: (e0, utc_epoch(date.fromisoformat(f["last_bar"])))}).get(f["symbol"], [])
            reasons, ep, px = [], f.get("entry_price"), f["ltp"]
            if ep and ep > 0 and px and px > 0 and abs(math.log(px / ep)) >= self.cfg["large_move_log"]:
                reasons.append("large_move")
                moves.append({"rebalance_date": f["entry_date"], "symbol": f["symbol"], "return": _sig(px / ep - 1),
                              "entry_bar": f["entry_bar"], "entry_price": ep, "last_bar": f["last_bar"], "ltp": px})
            if drift is not None and not lo <= drift <= hi:
                reasons.append("band")
            if sp:
                reasons.append("split")
            f["factor_check"] = {"drift": _sig(drift), "splits": sp, "reasons": sorted(reasons),
                                 "flagged": bool(reasons)}
            n += bool(reasons)
            if self._fill_booked and (hand := self._fill_booked.get(_fill_span(f))):
                f["hand"] = hand
        if "fill_hand" in self.cfg:
            block.update(_hand_counts((f["hand"] for f in ltp.fills if "hand" in f), "fill_hand"))
        block["factor_flagged"] = n
        block["large_move_fills"] = len(moves)
        block["large_moves"] = sorted(moves, key=lambda m: (m["rebalance_date"], m["symbol"]))

    def holdings_full(self, con, clean, entry_prices, exit_prices, filled, entry_date, exit_date, offset_days,
                      ltp=None, exit_offset_days=None, cost_rates=None):
        """{} unless full_holdings, else {"holdings_full": [...]}: one item per booked name of `clean`
        (filter_returns' (symbol, return, mcap), in its order) with the entry bar and price, the exit
        bar and price ("window": the exit window's bar; "last_traded": an LTP fill, with its last bar)
        and the booked return before costs. A rebuilt exit also carries its original return_adj.
        `exit_prices` is the map the book read. `filled` names the LTP exits (ltp holds the fills).
        exit_offset_days as in prices().
        cost_rates: {symbol: its one-way cost tier at this rebalance, None on a no-costs run}, written as each
        item's cost_rate; None (the default) writes no cost_rate. What the name pays at that rate is the
        topic's cost convention (METHODOLOGY.md, "Transaction Costs"): under "trades", what it trades at
        this rebalance, and its sale at the next one if it leaves."""
        if not self.full_holdings:
            return {}
        syms = [s for s, _, _ in clean]
        ebar = self._bars(con, syms, entry_date, offset_days)
        xbar = self._bars(con, [s for s in syms if s not in filled], exit_date,
                          offset_days if exit_offset_days is None else exit_offset_days)
        fills = {f["symbol"]: f for f in (ltp.fills if ltp is not None else [])
                 if f["entry_date"] == entry_date.isoformat()}
        out = []
        for s, ret, _ in clean:
            e, ep, xp = ebar.get(s), entry_prices.get(s), exit_prices.get(s)
            if s in filled:
                bar, src = fills[s]["last_bar"], "last_traded"
            else:
                bar, src = xbar[s]["date"], "window"
                if xbar[s]["adjClose"] != xp:
                    raise AssertionError(f"holdings_full: exit bar of {s} on {entry_date} reads {xbar[s]['adjClose']}, book {xp}")
            if e is None or e["adjClose"] != ep:
                raise AssertionError(f"holdings_full: entry bar of {s} on {entry_date} reads {e}, book {ep}")
            out.append({"symbol": s, "entry_bar": e["date"], "entry_price": ep, "exit_bar": bar, "exit_price": xp,
                        "exit": src, "return": round(ret, 6)})
            if cost_rates is not None:
                out[-1]["cost_rate"] = cost_rates.get(s)
            adj = self._hand_booked.get((s, entry_date.isoformat(), exit_date.isoformat()))
            if adj is not None:   # a rebuilt holding: the booked return, its adjClose return beside it
                out[-1]["return_adj"] = adj
        return {"holdings_full": out}

    def row(self, d, screened=True, priced=True, signal=False):
        """A period record's data-check counts: an int where the step ran, None where it did not."""
        p = self.periods.get(d.isoformat(), {})
        out = {k: (p.get(k, 0) if priced else None) for k in self.PRICE_KEYS}
        out.update({k: (p.get(k, 0) if screened else None) for k in ("twins_collapsed", "cap_excluded")})
        out["factor_flags"] = p.get("factor_flags", 0) if priced else None
        if signal:
            out["signal_cap_excluded"] = p.get("signal_cap_excluded", 0)
        return out

    def block(self):
        """The results file's data_checks block, with both lists in the rules and only window events."""
        ev = sorted(self.events, key=_event_key)
        n = lambda check: sum(1 for e in ev if e["check"] == check)
        counts = {
            "rows_moved": dict(self.clean["rows_moved"]),
            "symbol_windows_without_volume": self.clean["symbol_windows_without_volume"],
            "flat_windows_moved": self.clean.get("flat_windows_moved", 0),
            "sibling_gap_rows": self.clean.get("sibling_gap_rows", 0),
            "closed_day_test_skipped": self.clean["closed_day_test_skipped"],
            "entry_bars_moved": n("entry_bar"), "exit_bars_moved": n("exit_bar"), "entries_lost": n("entry_lost"),
            "exits_lost": n("exit_lost"),
            "twins_linked": self.twins_linked, "twins_collapsed": n("twin"),
            "nvdr_stand_ins": sum(1 for e in ev if e["check"] == "twin" and e["reason"] == "stand_in"),
            "cap_rows_checked": self.cap["cap_rows_checked"], "cap_rows_flagged": self.cap["cap_rows_flagged"],
            "cap_excluded": n("cap"), "signal_cap_excluded": n("signal_cap"),
            "factor_checked": self.factor_checked, "factor_flags": n("factor_flag"),
            "large_moves": len(self.large_moves),
        }
        if self._hand is not None:   # dc-3 on, so a dc-1 or dc-2 block stays as it was
            counts.update(_hand_counts(ev, "hand"))
        return {"version": self.cfg["version"], "mode": self.mode, "max_single_return": None,
                "rules": {k: v for k, v in self.cfg.items() if k != "version"}, "counts": counts,
                **({"signal_prices": self.signal_prices} if "signal_prices" in self.cfg else {}),
                "closed_dates": list(self.clean["closed_dates"]), "events": ev,
                "large_moves": sorted(self.large_moves, key=lambda m: (m["rebalance_date"], m["symbol"])),
                "sibling_gaps": list(self.clean.get("sibling_gaps", [])),
                "cap_unchecked": list(self.cap.get("cap_unchecked", []))}

    def same_bars(self, con, results, ur=None, offset_days=1, isin_dedup=True,
                  prices_table="prices_cache", isin_table="isin_map"):
        """Unexplained pairs of held lines whose first window bars match (close to the cent, volume) in
        SAME_BARS_MIN_WINDOWS or more rebalance windows, read from `prices_table` (cleaned bars after check T) and
        `isin_table`, minus check N NVDR twins, SAO class twins, same-ISIN pairs, line starts and line ends.
        Returns None when mode is uncapped or no pair is left (so the caller omits the block and clean legs stay
        byte-identical), else {"min_windows": SAME_BARS_MIN_WINDOWS, "pairs": listed}."""
        if not self.on or not results:
            return None
        held = set()
        for p in results:
            if (p.get("stocks_held") or 0) > 0 and not str(p.get("holdings") or "").startswith("CASH ("):
                held |= {s for s in (p.get("holdings") or "").split(",") if s}
                held |= {h.get("symbol") for h in p.get("holdings_full") or [] if h.get("symbol")}
        dates = sorted({str(r["rebalance_date"])[:10] for r in results if r.get("rebalance_date")})
        if len(held) < 2 or len(dates) < SAME_BARS_MIN_WINDOWS:
            return None
        lines = sorted(held)
        syms = _sql_list(lines)
        wins = ", ".join(f"('{d}', {lo}, {hi})"
                         for d in dates for lo, hi in (self._window(date.fromisoformat(d), offset_days),))
        rows = con.execute(f"""
            WITH wins(rd, lo, hi) AS (VALUES {wins})
            SELECT w.rd, p.symbol, p.trade_epoch, p.close, p.volume
            FROM wins w
            JOIN {prices_table} p
              ON p.symbol IN ({syms}) AND p.trade_epoch >= w.lo AND p.trade_epoch <= w.hi
            QUALIFY ROW_NUMBER() OVER (
                PARTITION BY w.rd, p.symbol
                ORDER BY p.trade_epoch ASC, p.adjClose DESC NULLS LAST,
                         p.close DESC NULLS LAST, p.volume DESC NULLS LAST) = 1""").fetchall()
        first = defaultdict(dict)
        for rd, s, ep, c, v in rows:
            if c is not None and v is not None:
                cf, vf = float(c), float(v)
                if math.isfinite(cf) and math.isfinite(vf) and vf > 0:
                    first[rd][s] = (utc_date(ep).isoformat(), round(cf * 100), round(vf))
        isin, sec_keys = {}, None
        if isin_dedup:
            cols = {r[0] for r in con.execute(f"DESCRIBE {isin_table}").fetchall()}
            if "sec_key" in cols:
                sec_keys = {s: k for s, k in con.execute(
                    f"SELECT symbol, COALESCE(MIN(sec_key), MIN(NULLIF(UPPER(TRIM(isin)), '')), symbol) "
                    f"FROM {isin_table} WHERE symbol IN ({syms}) GROUP BY symbol").fetchall()}
                for s in lines:
                    sec_keys.setdefault(s, s)
            else:
                isin = {s: i for s, i in con.execute(
                    f"SELECT symbol, MIN(NULLIF(UPPER(TRIM(isin)), '')) FROM {isin_table} "
                    f"WHERE symbol IN ({syms}) GROUP BY symbol").fetchall() if i}
        starts = {s: d for s, (d, _) in ur.starts.items()} if ur is not None else {}
        ends = {s: d for s, (d, _) in ur.ends.items()} if ur is not None else {}
        class_twins = bool(ur.cfg.get("class_twins")) if ur is not None else False
        listed, _ = same_bars_pairs(first, starts=starts, ends=ends, class_twins=class_twins, isin=isin,
                                    sec_keys=sec_keys)
        return {"min_windows": SAME_BARS_MIN_WINDOWS, "pairs": listed} if listed else None

    def summary(self):
        c = self.block()["counts"]
        return (f"Data checks ({self.mode}): rows moved {c['rows_moved']} (flat windows {c['flat_windows_moved']}, "
                f"sibling-gap rows {c['sibling_gap_rows']}), entry/exit bars moved "
                f"{c['entry_bars_moved']}/{c['exit_bars_moved']}, entries/exits lost {c['entries_lost']}/"
                f"{c['exits_lost']}, twins "
                f"{c['twins_collapsed']} ({c['nvdr_stand_ins']} stand-ins), cap rows flagged {c['cap_rows_flagged']}, "
                f"cap excluded {c['cap_excluded']} + signal {c['signal_cap_excluded']}, factor flags "
                f"{c['factor_flags']}, large moves {c['large_moves']}"
                + (f", hand list rebuilt {c['hand_rebuilt']} real {c['hand_real']} kept {c['hand_kept']} "
                   f"stale {c['hand_stale']}" if "hand_stale" in c else ""))


# ---------------------------------------------------------------------------
# Universe rules ur-1: ordinary shares only, and the dividend-yield rule (METHODOLOGY.md, Universe Rules).
# Opt-in per topic like the data checks; defensive-quality uses them.

US_EXCHANGES = ("NYSE", "NASDAQ", "AMEX")
# Plain-named lines no pattern separates, each checked against its closes and its issuer's common:
# (symbol, kind, evidence).
NON_ORDINARY_KNOWN = (
    ("AESC", "units", "AES corporate units 2021-2024, $100 stated amount, AES is the common"),
    ("AQNU", "units", "Algonquin equity units 2021-2024, $50, AQN is the common"),
    ("BKDT", "units", "Brookdale tangible equity units 2022-2025, $100, BKD is the common"),
    ("DCUE", "units", "Dominion Energy corporate units 2019-2022, $100, D is the common"),
    ("DTP", "units", "DTE Energy corporate units 2019-2022, $50, DTE is the common"),
    ("NIMC", "units", "NiSource equity units 2021-2023, $100, NI is the common"),
    ("PCGU", "units", "PG&E equity units 2020-2023, $100, PCG is the common"),
    ("PPLC", "units", "a second PPL line whose closes (26 to 49) don't track PPL's, on about 1/1000 of its volume"),
    ("SJIV", "units", "South Jersey Industries equity units 2021-2023, $50, SJI is the common"),
    ("SOMN", "units", "Southern Company equity units from 2025-11, $50, SO is the common"),
    ("TSNU", "units", "Tyson Foods tangible equity units 2014-2017, $50, TSN is the common"),
    ("UGIC", "units", "UGI equity units 2021-2024, $100, UGI is the common"),
    ("WTRU", "units", "Aqua America tangible equity units 2019-2022, $50, WTRG is the common"),
    ("AQNA", "notes", "Algonquin subordinated notes, $25 par (closes 23 to 28)"),
    ("AQNB", "notes", "Algonquin subordinated notes, $25 par (closes 23 to 28)"),
    ("BEPI", "notes", "Brookfield BRP Holdings perpetual subordinated notes, $25 par (closes 15 to 22)"),
    ("SJIJ", "notes", "South Jersey Industries junior subordinated notes, $25 par (closes 17 to 27)"),
    ("SREA", "notes", "Sempra junior subordinated notes, $25 par (closes 21 to 28)"),
    ("ENJ", "bonds", "Entergy New Orleans bonds, $25 par, the issuer has no listed common"),
    ("ENO", "bonds", "Entergy New Orleans bonds, $25 par, the issuer has no listed common"),
    ("EZT", "bonds", "Entergy Texas bonds, $25 par, the issuer has no listed common"),
    ("TVC", "bonds", "Tennessee Valley Authority bonds, $25 par, a federal corporation with no shares"),
    ("TVE", "bonds", "Tennessee Valley Authority bonds, $25 par, a federal corporation with no shares"),
    ("BDXB", "preferred", "Becton Dickinson mandatory convertible preferred depositary shares 2020-2023, $50"),
    ("ETI", "preferred", "Entergy Texas preferred, ETI-P's ISIN, no bars, the issuer has no listed common"),
    ("CHSCL", "preferred", "CHS Inc. preferred, $25 par, a cooperative with no listed common"),
    ("CIG", "preferred ADR", "CEMIG preferred-share ADR, CIG-C is the common ADR"),
    ("ELP", "preferred ADR", "COPEL class B preferred ADR, ELPC is the common ADR"),
    ("EBR-B", "preferred ADR", "Eletrobras class B preferred ADR, EBR is the common ADR"),
    ("ROG.SW", "certificate", "Roche non-voting Genussschein at its own price on Roche's financials, RO.SW is the share"),
    ("ROP.SW", "certificate", "Roche's second line from 2026-04-22 (ROG.SW's bars end 2026-04-13), at its own price, RO.SW is the share"),
    ("LISP.SW", "certificate", "Lindt participation certificate (Partizipationsschein), LISN.SW is the share"),
    ("RE-B.L", "preferred", "R.E.A. Holdings cumulative preference shares, closes at a median of 100p (their par), RE.L is the common"),
)
NAME_TERMS = (r"%|\bnotes?\b|debenture|\bbonds?\b|\bbd\b|subordinated|\bjr\b|junior|collateral|preferred|"
              r"\bpfd\b|\bpref\b|\bunits?\b|\bser\b|\bseries\b")
ORDINARY_RULES = {
    "rule": ("a line is removed when it is a different instrument from the company's ordinary share (preferred, "
             "note, bond, unit, warrant, right, fund) or a second line at its own price on the same financials "
             "that no security key collapses; the first reason in `order` is recorded"),
    "order": {
        "fund_flag": "profile isFund or isEtf",
        "known": "NON_ORDINARY_KNOWN, the hand list below",
        "korean_preferred": "KSC six-character code whose sixth character is not 0",
        "german_preference": ("XETRA ticker ending in 3, beside another XETRA line whose ISIN shares its first "
                              "9 characters (PNE3.DE, PNE's only line, stays)"),
        "canadian_preferred": "TSX ticker ending -P plus letters",
        "us_suffix": "NYSE, NASDAQ or AMEX ticker ending -P plus letters, -WT, -WTA, -WS, -W, -U, -UN, -R or -RI",
        "nasdaq_fifth_letter": "five-letter NASDAQ ticker whose fifth letter is P, O, N, M (preferred), W, R, U, Z or V",
        "name_term": f"companyName matches, ignoring case: {NAME_TERMS}",
    },
    "kept": ("Thai NVDRs (check N keys X-R.BK to X.BK, DECISIONS #064), ADRs and TDRs of ordinary shares, share "
             "classes (BF-B, MKC-V, CENTA), Canadian trust units"),
    "known": [{"symbol": s, "kind": k, "evidence": e} for s, k, e in NON_ORDINARY_KNOWN],
}
YIELD_CEILING = 0.25
YIELD_AGREE = (0.8, 1.25)
# Sub-unit quotes read as their currency (LSE pence lines report in pounds).
SUBUNIT_CURRENCY = {QUOTE_CURRENCY[e]: LOCAL_CURRENCY[e] for e in QUOTE_CURRENCY}
YIELD_RULES = {
    "ceiling": YIELD_CEILING, "agree": list(YIELD_AGREE), "subunits": dict(SUBUNIT_CURRENCY),
    "rule": ("on the screen's FY financial_ratios row: no vendor dividendYield, kept; above the ceiling, dropped "
             "(above_ceiling); trading currency (profile) and reporting currency (the same FY cash_flow_statement "
             "row, else the ratios row) both known and different: dropped when that FY has no dividends paid "
             "(commonDividendsPaid, else netDividendsPaid) or no positive key_metrics marketCap (unverifiable), "
             "or when the vendor yield over |paid| / marketCap falls outside `agree` (cross_currency); applied "
             "before the security dedup and the top-N cut"),
}


def _sql_list(values):
    return ", ".join("'" + str(v).replace("'", "''") + "'" for v in values)


def non_ordinary_sql(p="p", profile="profile", known=None, cfg=None):
    """A CASE over a profile row aliased `p`: the first reason in cfg's rules (UNIVERSE_RULES_V1 when None)
    the line is not a company's ordinary share, else NULL; a cfg whose `index_rule` is False has no us_adr,
    us_trust_lp or jpx_reit reason (SCREEN_RULES_V1), and one with `us_note_terms` ends with us_note_name.
    `profile` is the table the German and Brazil sibling tests read; `known` replaces cfg's hand list (tests).
    Paste as `AND (<this>) IS NULL` to keep ordinary lines only (the share-link SQL)."""
    cfg = UNIVERSE_RULES_V1 if cfg is None else cfg
    known = cfg["known"] if known is None else known
    whens = [f"WHEN {p}.symbol IN ({_sql_list(s for s, _ in cfg['keep'])}) THEN NULL"] if cfg["keep"] else []
    whens.append(f"WHEN COALESCE({p}.isFund, FALSE) OR COALESCE({p}.isEtf, FALSE) THEN 'fund_flag'")
    if known:
        whens.append(f"WHEN {p}.symbol IN ({_sql_list(s for s, _, _ in known)}) THEN 'known'")
    ksc = f"{p}.exchange = 'KSC' AND regexp_full_match({p}.symbol, '[0-9A-Z]{{6}}[.]KS')"
    whens.append(f"WHEN {ksc} AND SUBSTR({p}.symbol, 6, 1) <> '0' THEN 'korean_preferred'")
    if cfg.get("kosdaq_line"):
        whens.append(
            f"WHEN {ksc} AND {p}.isActivelyTrading IS FALSE"
            f" AND EXISTS (SELECT 1 FROM {profile} _k WHERE _k.exchange = 'KOE'"
            f" AND _k.symbol = SUBSTR({p}.symbol, 1, 6) || '.KQ') THEN 'kosdaq_line'")
    whens += [
        f"WHEN {p}.exchange = 'XETRA' AND regexp_full_match({p}.symbol, '[A-Z0-9]+3[.]DE')"
        f" AND EXISTS (SELECT 1 FROM {profile} _o WHERE _o.exchange = 'XETRA' AND _o.symbol <> {p}.symbol"
        f" AND _o.isin <> {p}.isin AND SUBSTR(_o.isin, 1, 9) = SUBSTR({p}.isin, 1, 9)) THEN 'german_preference'",
        f"WHEN {p}.exchange = 'TSX' AND regexp_matches({p}.symbol, '-P[A-Z]*[.]TO$') THEN 'canadian_preferred'",
        f"WHEN {p}.exchange IN ({_sql_list(US_EXCHANGES)})"
        f" AND regexp_matches({p}.symbol, '-(P[A-Z]*|WTA?|WS|W|U|UN|R|RI)$') THEN 'us_suffix'",
        f"WHEN {p}.exchange = 'NASDAQ' AND regexp_full_match({p}.symbol, '[A-Z]{{4}}[PONMWRUZV]')"
        f" THEN 'nasdaq_fifth_letter'",
    ]
    if cfg["v2"]:
        whens.append(
            f"WHEN {p}.exchange = 'SAO' AND NOT {_sao_ordinary_sql(p)}"
            f" AND (COALESCE(SUBSTR(NULLIF(UPPER(TRIM({p}.isin)), ''), 9, 2) IN ('R0', 'F0'), FALSE)"
            f" OR NOT EXISTS (SELECT 1 FROM {profile} _b WHERE _b.exchange = 'SAO'"
            f" AND {_sao_issuer_sql('_b')} = {_sao_issuer_sql(p)} AND {_sao_ordinary_sql('_b')}))"
            f" THEN 'brazil_class'")
    index = cfg.get("index_rule", True)
    if index and cfg["v2"]:
        us = _sql_list(US_EXCHANGES)
        whens += [
            f"WHEN {p}.exchange IN ({us}) AND COALESCE({p}.isAdr, FALSE) THEN 'us_adr'",
            f"WHEN {p}.exchange IN ({us}) AND regexp_matches(COALESCE({p}.companyName, ''),"
            f" '{US_TRUST_LP_TERMS}', 'i') THEN 'us_trust_lp'",
        ]
    if index and cfg.get("jpx_reit"):
        whens.append(f"WHEN {p}.exchange = 'JPX' AND COALESCE({p}.industry, '') LIKE 'REIT%' THEN 'jpx_reit'")
    whens.append(f"WHEN regexp_matches(COALESCE({p}.companyName, ''), '{cfg['name_terms']}', 'i') THEN 'name_term'")
    if cfg.get("us_note_terms"):
        terms, coupon = cfg["us_note_terms"]
        name = f"TRIM(COALESCE({p}.companyName, ''))"
        whens.append(
            f"WHEN {p}.exchange IN ({_sql_list(US_EXCHANGES)}) AND (regexp_matches({name}, '{terms}', 'i')"
            f" OR (COALESCE({p}.industry, '') <> 'Shell Companies' AND regexp_matches({name}, '{coupon}')))"
            f" THEN 'us_note_name'")
    return "CASE " + " ".join(whens) + " END"


def _ccy_sql(x):
    subs = " ".join(f"WHEN '{k}' THEN '{v}'" for k, v in SUBUNIT_CURRENCY.items())
    return f"(CASE {x} {subs} ELSE UPPER({x}) END)"


def yield_rule_sql(vendor, paid, cap, trade_ccy, report_ccy, same_band=None):
    """A CASE over SQL expressions for one screened FY row: the YIELD_RULES reason it drops, else NULL.
    paid is the FY's dividends paid (any sign), cap its key_metrics marketCap. same_band (lo, hi): a row whose two
    currencies match, with dividends paid and a positive cap, also drops when the vendor yield over |paid| / cap
    falls outside it (same_currency)."""
    t, r = _ccy_sql(trade_ccy), _ccy_sql(report_ccy)
    lo, hi = YIELD_AGREE
    ratio = f"{vendor} / (ABS({paid}) / {cap})"
    same = (f" WHEN {t} = {r} AND {paid} <> 0 AND {cap} > 0 AND {ratio} NOT BETWEEN {same_band[0]} AND {same_band[1]}"
            f" THEN 'same_currency'") if same_band else ""
    return (f"CASE WHEN {vendor} IS NULL THEN NULL"
            f" WHEN {vendor} > {YIELD_CEILING} THEN 'above_ceiling'{same}"
            f" WHEN {t} IS NULL OR {r} IS NULL OR {t} = {r} THEN NULL"
            f" WHEN {paid} IS NULL OR {paid} = 0 OR {cap} IS NULL OR {cap} <= 0 THEN 'unverifiable'"
            f" WHEN {ratio} NOT BETWEEN {lo} AND {hi} THEN 'cross_currency' END")


def paid_yield(paid, cap):
    """|paid| / cap, or None (yield_rule_sql's paid yield, for the drop records)."""
    return abs(paid) / cap if paid and cap and cap > 0 else None


def yield_drop(target_date, symbol, reason, fy_epoch, vendor, paid, cap, trade_ccy, report_ccy):
    """One yield-rule drop as a results file records it: the FY row's period end, both yields, both currencies."""
    return {"rebalance_date": target_date.isoformat(), "symbol": symbol, "reason": reason,
            "fy": utc_date(fy_epoch).isoformat(), "vendor_yield": _sig(vendor),
            "paid_yield": _sig(paid_yield(paid, cap)), "trade_ccy": trade_ccy, "report_ccy": report_ccy}


PAID_CACHE_DDL = "CREATE TABLE paid_cache(symbol VARCHAR, filing_epoch BIGINT, paid DOUBLE, reportedCurrency VARCHAR)"


def load_paid_cache(client, con, sym_sql, verbose=False):
    """paid_cache, the yield rule's dividends paid: each FY cash_flow_statement row of sym_sql's lines, its
    commonDividendsPaid (else netDividendsPaid) and reportedCurrency; typed and empty when none. Returns the row
    count."""
    count = query_parquet(client, f"""
        SELECT symbol, dateEpoch AS filing_epoch,
               COALESCE(NULLIF(commonDividendsPaid, 0), netDividendsPaid) AS paid, reportedCurrency
        FROM cash_flow_statement
        WHERE period = 'FY'
          AND {sym_sql}
    """, con, "paid_cache", verbose=verbose)
    if not count:   # query_parquet's empty-result placeholder has none of the columns
        con.execute("DROP TABLE paid_cache")
        con.execute(PAID_CACHE_DDL)
    return count


def load_line_ccy(con, rows):
    """line_ccy, the yield rule's trading currency: one per line of rows (profile dicts), its first non-null one."""
    ccy = {}
    for r in sorted(rows, key=lambda r: (r["symbol"], r["currency"] is None, str(r["currency"]))):
        ccy.setdefault(r["symbol"], r["currency"])
    con.execute("CREATE TABLE line_ccy(symbol VARCHAR, currency VARCHAR)")
    con.executemany("INSERT INTO line_ccy VALUES (?, ?)", sorted(ccy.items()))


# A screen's WITH entries for yield_row_sql: each FY row's dividends paid (the largest |paid| on its symbol and period
# end) and raw key_metrics cap (the largest), the inputs of yield_rule_sql's paid yield.
YIELD_INPUT_CTES = """cf AS (
            SELECT symbol, filing_epoch, paid, reportedCurrency,
                ROW_NUMBER() OVER (PARTITION BY symbol, filing_epoch ORDER BY ABS(paid) DESC NULLS LAST,
                    reportedCurrency) AS rn
            FROM paid_cache
        ),
        mc AS (SELECT symbol, filing_epoch, MAX(marketCap) AS marketCap FROM metrics_cache GROUP BY ALL)"""


def yield_row_sql(alias, symbol, epoch, vendor, report_ccy, trade_ccy="lc.currency", same_band=None):
    """The yield rule on one FY row (symbol and epoch, its period end, as SQL): (the LEFT JOINs of its dividends paid
    and cap as cf<alias> and mc<alias>, its reporting currency (that cash-flow row's, else report_ccy), and
    yield_rule_sql's CASE, with same_band if given). The screen's WITH holds YIELD_INPUT_CTES; the default trade_ccy
    reads line_ccy, which the screen joins as lc."""
    cf, mc = f"cf{alias}", f"mc{alias}"
    joins = (f"LEFT JOIN cf {cf} ON {cf}.symbol = {symbol} AND {cf}.filing_epoch = {epoch} AND {cf}.rn = 1\n"
             f"        LEFT JOIN mc {mc} ON {mc}.symbol = {symbol} AND {mc}.filing_epoch = {epoch}")
    rc = f"COALESCE({cf}.reportedCurrency, {report_ccy})"
    return joins, rc, yield_rule_sql(vendor, f"{cf}.paid", f"{mc}.marketCap", trade_ccy, rc, same_band)


def cik_shared(rows):
    """Report only: kept US lines (non_ordinary None) that share a CIK, as [{"cik", "symbols"}]. A rerun
    reads them for plain-named notes or units the rule missed (share classes like BF-A/BF-B recur)."""
    groups = {}
    for r in rows:
        if r.get("non_ordinary") is None and r.get("exchange") in US_EXCHANGES and r.get("cik"):
            groups.setdefault(r["cik"], set()).add(r["symbol"])
    return [{"cik": c, "symbols": sorted(s)} for c, s in sorted(groups.items()) if len(s) > 1]


class UniverseRules:
    """One leg's universe rules (cfg: UNIVERSE_RULES_V1 when None, or UNIVERSE_RULES_V2 to V7): the
    ordinary-shares removals and, when cfg has the yield rule, the yield drops, for the results file's universe_rules
    block (screen inputs only: equal in drop, ltp and both). clips: the leg's lookback_clip lines (ur-4), whose price
    lookback starts on their first own day (starts)."""

    def __init__(self, cfg=None):
        self.cfg = UNIVERSE_RULES_V1 if cfg is None else cfg
        self.lines, self.removed, self.cik, self.drops = 0, [], [], []
        self.class_twins, self.class_held, self.starts, self.ends, self.clips = set(), {}, {}, {}, []

    def clip_days(self):
        """First own day of each line whose lookback must omit an earlier instrument."""
        return {s: self.starts[s][0] for s in self.clips}

    def not_started(self, target_date):
        """The leg's line_starts lines a screen on target_date leaves out: before its first own day."""
        return sorted(s for s, (d, _) in self.starts.items() if target_date.isoformat() < d)

    def ended(self, target_date):
        """The leg's line_ends lines a screen on target_date leaves out: after its last own day. A screen on the
        last own day keeps the line, and its entry, on a later bar, then finds no price (entry_unpriced) when the
        line's bars end that day."""
        return sorted(s for s, (d, _) in self.ends.items() if d < target_date.isoformat())

    def mark_twins(self, con, universe="universe"):
        """Key the cfg's class twins (mark_class_twins) among the `universe` table's lines; nothing when cfg has no
        class_twins (ur-1)."""
        if self.cfg.get("class_twins"):
            mark_class_twins(con, universe=universe)
            self.class_twins = class_twin_symbols(con)

    def stand_ins(self, picked, target_date):
        """picked: one screen's book; the class twins in it each hold their company's slot."""
        held = sorted(s for s in picked if s in self.class_twins)
        if held:
            self.class_held[target_date.isoformat()] = held

    def sector_rows(self, rows):
        """rows: the sector query's dicts (symbol, exchange, cik, companyName, non_ordinary). Returns the
        kept rows; a symbol any of whose rows has a reason is removed under its first such row."""
        why = {}
        for r in sorted(rows, key=lambda r: (r["symbol"], str(r.get("non_ordinary")), str(r.get("companyName")))):
            if r.get("non_ordinary") and r["symbol"] not in why:
                why[r["symbol"]] = (r["non_ordinary"], r.get("companyName"))
        self.lines = len({r["symbol"] for r in rows})
        self.removed = [{"symbol": s, "reason": w, "name": n} for s, (w, n) in sorted(why.items())]
        kept = [r for r in rows if r["symbol"] not in why]
        self.cik = cik_shared(kept)
        kept_symbols = {r["symbol"] for r in kept}
        listed = lambda key: {s: (d, e) for s, d, e in self.cfg.get(key, ()) if s in kept_symbols}
        self.starts, self.ends = listed("line_starts"), listed("line_ends")
        self.clips = sorted(s for s in self.cfg.get("lookback_clip", ()) if s in self.starts)
        return kept

    def yield_drops(self, rows, target_date):
        """rows: (symbol, reason, fy_epoch, vendor, paid, cap, trade_ccy, report_ccy) of one screen's drops."""
        self.drops.extend(yield_drop(target_date, *r) for r in rows)

    def block(self):
        count = lambda items: dict(sorted(Counter(i["reason"] for i in items).items()))
        drops = sorted(self.drops, key=lambda d: (d["rebalance_date"], d["symbol"], d["fy"], d["reason"]))
        out = {"version": self.cfg["version"],
               "ordinary_shares": {"rules": self.cfg["ordinary"], "lines": self.lines,
                                   "removed_count": len(self.removed), "by_reason": count(self.removed),
                                   "removed": list(self.removed), "cik_shared": list(self.cik)}}
        if self.cfg["dividend_yield"]:
            out["dividend_yield"] = {"rules": YIELD_RULES, "dropped": len(drops), "by_reason": count(drops),
                                     "drops": drops}
        if self.cfg.get("class_twins"):
            by_period = [{"rebalance_date": d, "symbols": s} for d, s in sorted(self.class_held.items())]
            out["class_stand_ins"] = {"rule": CLASS_TWIN_RULE, "lines_keyed": len(self.class_twins),
                                      "picked": sum(len(p["symbols"]) for p in by_period), "by_period": by_period}
        texts = {"line_starts": self.cfg.get("line_start_rule", LINE_START_RULE),
                 "line_ends": self.cfg.get("line_end_rule", LINE_END_RULE)}
        for key, day, lines in (("line_starts", "first_day", self.starts), ("line_ends", "last_day", self.ends)):
            if lines:   # only a leg that holds a listed line, so every other leg's block is unchanged
                out[key] = {"rule": texts[key], "lines": [
                    {"symbol": s, day: d, "evidence": e} for s, (d, e) in sorted(lines.items())]}
        if self.clips:
            out["lookback_clip"] = {"lines": [{"symbol": s, "first_day": d} for s, d in self.clip_days().items()]}
        return out


# Universe rules ur-2, opt-in through cfg: ur-1 plus a keep list, Brazil, US ADRs, trusts and LPs, no yield rule.
# Ordinary shares a pattern or flag misreads: (symbol, evidence).
ORDINARY_KNOWN_V2 = (
    ("JUP.L", "Jupiter Fund Management plc's ordinary share, an asset manager the profile flags isFund"),
    ("1414.T", "SHO-BOND Holdings' ordinary share, the word bond is part of the company name"),
    ("4764.TW", "Double Bond Chemical Industry's ordinary share, the word bond is part of the company name"),
    ("ABE.AX", "Australian Bond Exchange Holdings' ordinary share, the word bond is part of the company name"),
    ("5243.T", "Note Inc.'s ordinary share, the word note is the company name"),
    ("NOTE.ST", "NOTE AB's ordinary share, the word note is the company name"),
    ("SALE", "RetailMeNot's common stock, its profile name ends Series 1"),
    ("PTRN", "Pattern Group's common stock, its profile name reads Series A Common Stock"),
    ("MINDSPACE.NS", "Mindspace Business Parks REIT's listed units (REITs and their units stay)"),
    ("348950.KS", "JR Global REIT's listed shares, JR is part of the name, not junior"),
    ("BCE-PY.TO", "BCE's common price series to 2025 (July closes C$6.97 in 1996 to C$63.37 in 2022, 0.4 to 11 "
                  "million shares a day), BCE.TO has bars only from 2026, when this line prints a preferred's price"),
)
NON_ORDINARY_KNOWN_V2 = NON_ORDINARY_KNOWN + (
    ("AFGB", "notes", "American Financial Group notes from 2019-03, $25 par (median close 24.68, high 28.92), "
                      "AFG is the common"),
    ("AFGC", "notes", "American Financial Group notes from 2019-12, $25 par (median close 21.70, high 29.30), "
                      "AFG is the common"),
    ("AFGD", "notes", "American Financial Group notes from 2020-06, $25 par (median close 23.22, high 29.56), "
                      "AFG is the common"),
    ("AFGE", "notes", "American Financial Group notes from 2020-09, $25 par (median close 19.10, high 28.07), "
                      "AFG is the common"),
    ("MGR", "notes", "Affiliated Managers Group notes from 2019-03, $25 par (median close 23.86, high 28.49), "
                     "AMG is the common"),
    ("MGRB", "notes", "Affiliated Managers Group notes from 2020-09, $25 par (median close 18.84, high 26.98), "
                      "AMG is the common"),
    ("MGRD", "notes", "Affiliated Managers Group notes from 2021-07, $25 par (median close 16.51, high 25.21), "
                      "AMG is the common"),
    ("SCHP.SW", "certificate", "Schindler participation certificate (Partizipationsschein) on Schindler's "
                               "financials, SCHN.SW is the registered share (bars only from 2026-04)"),
    ("PBR-A", "preferred ADR", "Petrobras preferred-share ADR, PBR is the common ADR"),
    ("AZN", "ADR", "AstraZeneca's US line, an ADR until its 2026 direct listing; the profile now carries the GB "
                   "ordinary share's ISIN and doesn't flag isAdr"),
    ("RDS-B", "ADR", "Royal Dutch Shell's class B ADR (ISIN US7802591070) to 2022, which the profile doesn't flag "
                     "isAdr; SHEL, the flagged ADR, sits beside it"),
    ("WIMI", "ADR", "WiMi Hologram Cloud's American depositary shares of a Cayman company, which the profile doesn't "
                    "flag isAdr"),
    ("JHX", "ADR", "James Hardie's US line, an ADR until its 2025 move to an NYSE primary listing; the profile now "
                   "carries the Irish ordinary share's ISIN and doesn't flag isAdr"),
    ("MAN3.DE", "preferred", "MAN SE preference shares 1998-07 to 2021-08 with no ISIN in the profile, so the German "
                             "sibling test cannot see them, MAN.DE is the common"),
    ("BASA.DE", "second line", "a second BASF line 2010-08 to 2021-03 at a quarter to a third of BAS.DE's price, no "
                               "ISIN, median volume 864 against BAS.DE's 2.5 million"),
    ("4332.HK", "pilot line", "Amgen's HKEX pilot-programme line from 2000-05-31 (US ISIN, not trading), AMGN is "
                              "the share"),
    ("4333.HK", "pilot line", "Cisco's HKEX pilot-programme line from 2000-05-31 (US ISIN): HKD closes 6.8 to 8.0 "
                              "times CSCO's to 2009 (the peg is near 7.8), then 1.64 to 8.98, and +354% from July "
                              "2016 against CSCO's +13%"),
    ("4335.HK", "pilot line", "Intel's HKEX pilot-programme line from 2000-05-31 (US ISIN): HKD closes 3.7 to 24.3 "
                              "times INTC's, and +220% from July 2017 against INTC's +54%"),
    ("4336.HK", "pilot line", "Applied Materials' HKEX pilot-programme line from 2000-05-31 (US ISIN, not trading), "
                              "AMAT is the share"),
    ("4337.HK", "pilot line", "Starbucks' HKEX pilot-programme line from 2000-05-31 (US ISIN, not trading), SBUX is "
                              "the share"),
    ("4338.HK", "pilot line", "Microsoft's HKEX pilot-programme line from 2000-05-31 (US ISIN): HKD closes 5.2 to 5.5 "
                              "times MSFT's in 2003-2009, then 1.05 to 7.21, and +731% from July 2017 against "
                              "MSFT's +50%"),
    ("029960.KS", "kosdaq duplicate", "Korea Environment Technology's KSC line, the same close as its KOSDAQ series "
                                      "029960.KQ on 4,948 of 4,977 shared days, ends 2024-08-14"),
    ("049070.KS", "kosdaq duplicate", "Intops' KSC line, the same close as its KOSDAQ series 049070.KQ on 5,576 of "
                                      "5,646 shared days, ends 2024-08-16"),
    ("064760.KS", "kosdaq duplicate", "Tokai Carbon Korea's KSC line, the same close as its KOSDAQ series 064760.KQ "
                                      "on 5,190 of 5,208 shared days, ends 2024-08-16"),
    ("069080.KS", "kosdaq duplicate", "Webzen's KSC line, the same close as its KOSDAQ series 069080.KQ on 5,049 of "
                                      "5,065 shared days"),
    ("265520.KS", "kosdaq duplicate", "Advanced Process Systems' KSC line, the same close as its KOSDAQ series "
                                      "265520.KQ on 1,797 of 1,807 shared days, ends 2024-08-14"),
    ("GUD.AX", "renamed line", "GUD Holdings' line, renamed Amotiv in 2024-06: AOV.AX carries the same July closes "
                               "1990 to 2024 under its own ISIN, GUD.AX delisted 2024-06-27"),
)
NAME_TERMS_V2 = NAME_TERMS.replace(r"\bser\b", r"\bser$")
US_TRUST_LP_TERMS = (r"\bL\.\s?P\.|\bLP\b|\blimited partnership\b|\b(royalty|oil|gas|energy|minerals?|petroleum) "
                     r"trust\b|^mesabi trust$")
ORDINARY_RULES_V2 = {
    "rule": ("a line is removed when it is a different instrument from the company's ordinary share (preferred, "
             "note, bond, unit, warrant, right, fund) or a second line at its own price on the same financials "
             "that no security key collapses, and a book holds what its market's main index can hold: the S&P 500 "
             "holds no ADRs, royalty trusts or LPs, the Ibovespa no BDRs; a `keep` line stays whatever a pattern "
             "or flag says, and otherwise the first reason in `order` is recorded"),
    # ur-1's reasons with the longer hand list, then the new ones ahead of name_term
    "order": {**{k: v for k, v in ORDINARY_RULES["order"].items() if k != "name_term"},
              "known": "NON_ORDINARY_KNOWN_V2, the hand list below",
              "brazil_class": ("SAO line that isn't the ordinary share (ISIN class, characters 9-10, NO; with "
                               "no ISIN, ticker class digit 3) and is a BDR (R0) or fund (F0), or a line of a "
                               "company with no ordinary line (issuer: ISIN characters 3-6, else the ticker's "
                               "first four)"),
              "us_adr": "NYSE, NASDAQ or AMEX line the profile flags isAdr",
              "us_trust_lp": f"NYSE, NASDAQ or AMEX line whose companyName matches, ignoring case: {US_TRUST_LP_TERMS}",
              "name_term": f"companyName matches, ignoring case: {NAME_TERMS_V2}"},
    "kept": ("Thai NVDRs (check N keys X-R.BK to X.BK), depositary receipts of ordinary shares outside NYSE, "
             "NASDAQ, AMEX and SAO (TDRs, isAdr lines), share classes (BF-B, MKC-V, CENTA, the Swedish ser. B "
             "lines), REITs and their units, trust units and LPs outside the US, SAO preferred and unit lines of "
             "a company with an ordinary line (class twins: one slot, see class_stand_ins), and the `keep` lines "
             "below"),
    "known": [{"symbol": s, "kind": k, "evidence": e} for s, k, e in NON_ORDINARY_KNOWN_V2],
    "keep": [{"symbol": s, "evidence": e} for s, e in ORDINARY_KNOWN_V2],
}
UNIVERSE_RULES_V1 = {"version": "ur-1", "ordinary": ORDINARY_RULES, "known": NON_ORDINARY_KNOWN,
                     "name_terms": NAME_TERMS, "keep": (), "v2": False, "dividend_yield": True}
# (symbol, first own day, evidence): a line whose earlier bars and rows copy another line's history
LINE_STARTS_V2 = (
    ("AZZA3.SA", "2024-08-27", "Azzas 2154, from Arezzo's merger with Soma: its bars to 2024-08-26 repeat ARZZ3.SA's "
                               "closes and volumes, and ARZZ3.SA's last bar is 2024-08-26"),
)
LINE_START_RULE = ("a listed line enters the universe on its first own day: before it, its bars and financial rows "
                   "copy another line's history, so a screen before that day leaves it out and its slot goes to the "
                   "next name")
UNIVERSE_RULES_V2 = {"version": "ur-2", "ordinary": ORDINARY_RULES_V2, "known": NON_ORDINARY_KNOWN_V2,
                     "name_terms": NAME_TERMS_V2, "keep": ORDINARY_KNOWN_V2, "v2": True, "dividend_yield": False,
                     "class_twins": True, "line_starts": LINE_STARTS_V2}
CLASS_TWIN_RULE = ("an SAO preferred or unit line of a company with an ordinary line shares that line's security "
                   "key, so the company holds one slot: the ordinary line when it has an entry price, else the "
                   "first priced sibling, which stands in; by_period lists the stand-ins each screen picked, as "
                   "check N's counts do, so a period the cash rule then holds in cash still lists its picks")

# Universe rules ur-3, opt-in through cfg: ur-2 with more hand-list lines (receipts listed abroad among them), more
# line starts, and line ends. ur-2 stays as its results files ran it.
NON_ORDINARY_KNOWN_V3 = NON_ORDINARY_KNOWN_V2 + (
    ("FITBP", "preferred", "Fifth Third Bancorp's preferred depositary shares on NYSE beside FITB, sharing FITB's "
                           "issuer code (316773) in its ISIN"),
    ("76ID.L", "preferred", "Rotork's cumulative preference line beside ROR.L, with its own ISIN and price path"),
    ("SANB.L", "preferred", "Santander UK's preference line, with no listed ordinary share"),
    ("SDIP-PREF.ST", "preferred", "Sdiptech's preference line beside SDIP-B.ST, the B share"),
    *((s, "notes", "ANZ capital notes, prices near a 100 face value beside ANZ.AX, the share")
      for s in ("AN3PH.AX", "AN3PI.AX", "AN3PJ.AX")),
    ("CBAPK.AX", "notes", "CommBank PERLS, prices near a 100 face value beside CBA.AX, the share"),
    ("6288.HK", "depositary receipt", "Fast Retailing's Hong Kong depositary receipts on the Tokyo share, a US ISIN "
                                      "on a Japanese company"),
    ("ARION-SDB.ST", "depositary receipt", "Arion banki's Swedish depository receipts on the Icelandic share"),
    ("SAMPO-SDB.ST", "depositary receipt", "Sampo's Swedish depository receipts on the Finnish share"),
    ("NTCO3.SA", "renamed line", "Natura &Co Holding's line: it copies NATU3.SA's history (the same close on "
                                 "5,225 of 5,238 shared days) and ends 2025-07-24 while NATU3.SA trades on"),
    ("9512.SR", "second line", "Riyadh Cement's second line beside 3092.SR, the same close on 574 of 577 shared "
                               "days, ends 2023-11-29"),
    ("JP", "ADR", "Jupai Holdings, a Cayman company whose NYSE line was American depositary shares, six ordinary "
                  "shares each, per its Form 20-F; the profile doesn't flag isAdr"),
)
LINE_STARTS_V3 = LINE_STARTS_V2 + (
    ("L1G.AX", "2025-10-04", "L1 Group: its bars to 2025-10-03 repeat PTM.AX's (Platinum Investment Management) "
                             "closes and volumes, and PTM.AX's last bar is 2025-10-03"),
    ("MATR.TO", "2023-06-07", "Mattr, Shawcor renamed: its bars to 2023-06-06 carry SCL.TO's volumes, and SCL.TO's "
                              "last bar is 2023-06-06"),
    ("TKO", "2023-09-12", "TKO Group Holdings, from WWE's merger with UFC: its bars to 2023-09-11 repeat WWE's "
                          "closes, and WWE's last bar is 2023-09-11"),
    ("AXIA6.SA", "2025-12-05", "AXIA Energia, Eletrobras renamed: its bars to 2025-12-04 repeat ELET6.SA's closes "
                               "and volumes, and ELET6.SA's last bar is 2025-12-04"),
    ("AXIA3.SA", "2025-12-05", "AXIA Energia's ordinary line from the same rename: its FY rows copy Eletrobras's "
                               "from 2006, while its bars start in 2026"),
    ("BRSL", "2025-07-01", "Brightstar Lottery, International Game Technology renamed (the same ISIN and CIK): its "
                           "bars to 2025-07-01 repeat IGT's closes, and IGT's last bar is 2025-07-01, the rename's "
                           "day, so that day's screen enters on BRSL's first own bar"),
    ("DOC", "2024-03-29", "Healthpeak Properties, PEAK renamed (the same ISIN and CIK): its bars to 2024-03-28 repeat "
                          "PEAK's volumes, and PEAK's last bar is 2024-03-28"),
    ("MAGN", "2024-12-04", "Magnera, Glatfelter renamed (the same CIK): its bars to 2024-12-03 repeat GLT's closes, "
                           "and GLT's last bar is 2024-12-03"),
)
# (symbol, last own day, evidence): a line whose later financial rows are not its listing's
LINE_ENDS_V3 = (
    ("COG", "2021-10-01", "Cabot Oil & Gas: its bars end 2021-10-01, when it became Coterra (CTRA, the same ISIN "
                          "and CIK); its FY rows dated after that are a garbled part-copy of Coterra's filings (its "
                          "net income equals CTRA's and its free cash flow equals CTRA's operating cash flow)"),
    ("CLR", "2022-11-22", "Continental Resources: its bars end 2022-11-22, when it went private; its later FY rows "
                          "fill free cash flow with operating cash flow and hold the market cap at one value"),
    ("PEAK", "2024-03-28", "Healthpeak's old ticker: its bars end 2024-03-28, when DOC took the listing (the same ISIN "
                           "and CIK); its FY rows dated after that are a part-copy of DOC's (FY2025 revenue equal, net "
                           "income 293.6m against 71.3m)"),
    ("GLT", "2024-12-03", "Glatfelter: its bars end 2024-12-03, when it became Magnera (MAGN, the same CIK); its "
                          "FY2025 row, dated after that, reports Magnera's year (revenue 3,262m against MAGN's "
                          "3,204m; Glatfelter's FY2023 was 1,386m)"),
)
LINE_END_RULE = ("a listed line leaves the universe after its last own day: its bars end that day, and its later "
                 "financial rows copy another line's filings or carry filled-in values, so a screen after that day "
                 "leaves it out and its slot goes to the next name")
ORDINARY_RULES_V3 = {
    "rule": ORDINARY_RULES_V2["rule"],
    "order": {**ORDINARY_RULES_V2["order"], "known": "NON_ORDINARY_KNOWN_V3, the hand list below"},
    "kept": ("Thai NVDRs (check N keys X-R.BK to X.BK), depositary receipts of ordinary shares outside NYSE, "
             "NASDAQ, AMEX and SAO (TDRs, isAdr lines) until a book holds one (the receipts on the `known` list "
             "below leave), ordinary shares listed first elsewhere (disclosed), share classes (BF-B, MKC-V, CENTA, "
             "the Swedish ser. B lines), REITs and their units, trust units and LPs outside the US, SAO preferred "
             "and unit lines of a company with an ordinary line (class twins: one slot, see class_stand_ins), and "
             "the `keep` lines below"),
    "known": [{"symbol": s, "kind": k, "evidence": e} for s, k, e in NON_ORDINARY_KNOWN_V3],
    "keep": ORDINARY_RULES_V2["keep"],
}
UNIVERSE_RULES_V3 = {**UNIVERSE_RULES_V2, "version": "ur-3", "ordinary": ORDINARY_RULES_V3,
                     "known": NON_ORDINARY_KNOWN_V3, "line_starts": LINE_STARTS_V3, "line_ends": LINE_ENDS_V3}

# Universe rules ur-4, opt-in through cfg: ur-3 with more hand-list lines (blank-check shells, funds, preference and
# D shares, receipts among them), J-REITs out of JPX books, more line starts (de-SPAC lines among them), a line end
# on a keep-list line, and lookback_clip. ur-3 stays as its results files ran it.
# ur-3's ADR lines that later listed their ordinary shares directly: ur-4 starts them at the switch instead
DIRECT_LISTINGS_V4 = ("AZN", "JHX")
NON_ORDINARY_KNOWN_V4 = tuple(e for e in NON_ORDINARY_KNOWN_V3 if e[0] not in DIRECT_LISTINGS_V4) + (
    # blank-check shells: the profile's industry is Shell Companies
    ("AAC", "blank check", "a blank-check shell, industry Shell Companies: its bars from 2021-03 to 2023-11 close at "
                           "9.74 to 10.72 (median 9.87); the profile now names Ares Acquisition Corp. III, ipoDate "
                           "2026-06-30, on the same ticker"),
    ("JWSM", "blank check", "Jaws Mustang Acquisition, a blank-check shell, industry Shell Companies (closes 9.75 to "
                            "11.24, median 10.03)"),
    ("CVII", "blank check", "Churchill Capital Corp VII, a blank-check shell, industry Shell Companies (closes 9.72 to "
                            "10.76, median 9.97)"),
    ("WWAC", "blank check", "Worldwide Webb Acquisition, a blank-check shell, industry Shell Companies (closes 9.74 to "
                            "10.59, median 10.08)"),
    ("CRHC", "blank check", "Cohn Robbins Holdings, a blank-check shell, industry Shell Companies (closes 9.71 to "
                            "10.65, median 9.92)"),
    ("KAHC", "blank check", "KKR Acquisition Holdings I, a blank-check shell, industry Shell Companies (closes 9.72 to "
                            "10.02, median 9.79)"),
    ("PRPB", "blank check", "CC Neuberger Principal Holdings II, a blank-check shell, industry Shell Companies (closes "
                            "9.78 to 10.63, median 9.91); GETY carries its bars to 2022-07-22"),
    ("ASZ", "blank check", "Austerlitz Acquisition Corporation II, a blank-check shell, industry Shell Companies "
                           "(closes 9.70 to 9.94, median 9.78)"),
    ("BIOS", "blank check", "BioPlus Acquisition, a blank-check shell, industry Shell Companies (closes 9.87 to 10.79, "
                            "median 10.19)"),
    ("GIG", "blank check", "GigCapital7, a blank-check shell, industry Shell Companies (closes 9.93 to 10.41, median "
                           "10.13)"),
    ("AAM", "blank check", "AA Mission Acquisition, a blank-check shell, industry Shell Companies (closes 10.01 to "
                           "10.70, median 10.30, on the first trading days of each quarter from 2024-10 to 2026-01); "
                           "its release of 2026-01-29 (8-K exhibit 99.1) said it would redeem all public shares, "
                           "deemed cancelled as of the close of 2026-02-02"),
    ("APXT", "blank check", "Apex Treasury Corporation, a blank-check shell, industry Shell Companies, which its "
                            "profile says was incorporated in 2025: it closes at 9.89 to 10.16 (median 10.03) on the "
                            "first trading days of each quarter from 2026-01 to 2026-10; the same ticker's bars from "
                            "2020-01 to 2021-04, before it, close at 9.75 to 16.68 on those days, and the profile's "
                            "ipoDate is 2019-09-17"),
    ("BSGA", "blank check", "Blue Safari Group Acquisition, a blank-check shell, industry Shell Companies (closes "
                            "8.35 to 11.75, median 10.12): it closed its business combination with Bitdeer on "
                            "2023-04-13 (Bitdeer's closing release of that day, filed on a 6-K 2023-04-14), its last "
                            "bar, and BTDR carries its bars from 2021-07-28 to that day (its closes within half a "
                            "cent on all 431 days)"),
    ("LACQ", "blank check", "Leisure Acquisition, a blank-check shell, industry Shell Companies (closes 9.55 to "
                            "23.99, median 10.41): its bars run from 2018-02-26 to 2021-06-02, and ENSC carries them "
                            "at 3,600 times their closes (ENSC's close over 3,600 within half a cent of LACQ's on "
                            "all 482 shared days); the merger with Ensysce closed 2021-06-30 (Ensysce's 8-K filed "
                            "2021-07-07), and ENSC's bars before its first day, 2021-07-02, run on to 2021-07-01 (21 "
                            "after 2021-06-02, the last three on no volume)"),
    ("ENCP", "blank check", "Energem, a blank-check shell, industry Shell Companies (closes 3.50 to 12.49, median "
                            "10.45): it completed its business combination with Graphjet on 2024-03-14 (Graphjet "
                            "Technology's 8-K filed 2024-03-20), its last bar, and GTI carries its bars from "
                            "2022-01-10 at 60 times their closes (GTI's close over 60 within half a cent of ENCP's "
                            "on 537 of 538 days, all within 0.5%)"),
    ("MUDS", "blank check", "two blank-check shells on one ticker, industry Shell Companies: Mudrick Capital "
                            "Acquisition's bars from 2018-03-12 to 2020-05-29 close at 9.55 to 12.65 (median 10.10), "
                            "and HYMC carries them at 10 times (HYMC's close over 10 within half a cent of MUDS's on "
                            "all 359 days) to that day, when the business combination with Hycroft completed "
                            "(Hycroft's 8-K12B filed 2020-06-04); the profile now names Mudrick Capital Acquisition "
                            "Corporation II, a blank check company by its 10-K for 2021 (filed 2022-03-29), whose "
                            "bars from 2021-01-29 to 2022-09-12 close at 9.71 to 17.68 (median 10.05), and whose "
                            "release of 2022-09-02 said its public shares would cease trading before the open on "
                            "2022-09-13"),
    ("TPBA", "blank check", "TPB Acquisition Corporation I, a blank-check shell, industry Shell Companies (closes "
                            "9.57 to 10.90, median 9.86): it closed its business combination with Lavoro on "
                            "2023-02-28 (Lavoro's closing release, filed on a 6-K 2023-03-01), its last bar, and "
                            "LVRO carries its bars from 2021-11-01 to that day (its closes within half a cent on all "
                            "194 days)"),
    ("AHPA", "blank check", "Avista Public Acquisition Corp. II, a blank-check shell, industry Shell Companies "
                            "(closes 6.125 to 10.31, median 10.07): it closed its business combination with OmniAb "
                            "on 2022-11-01 (OmniAb's 8-K filed 2022-11-07), its last bar, and OABI carries its bars "
                            "from 2021-09-30 to that day (its closes within half a cent on all 182 days)"),
    ("ZNTE", "blank check", "Zanite Acquisition, a blank-check shell, industry Shell Companies (closes 9.90 to "
                            "14.39, median 10.15): it closed its business combination with Eve on 2022-05-09 (Eve's "
                            "8-K filed 2022-05-13), its last bar, and EVEX carries its bars from 2021-01-07 to that "
                            "day (the same close on 336 of 337 days)"),
    # UK preference lines named only as their company
    ("AV-A.L", "preferred", "Aviva cumulative preference shares (GB0002124963), named only as the company, closes at a "
                            "median of 133.5p; AV.L is the ordinary"),
    ("AV-B.L", "preferred", "Aviva cumulative preference shares (GB0002114154), named only as the company, closes at a "
                            "median of 128.25p; AV.L is the ordinary"),
    ("GACA.L", "preferred", "General Accident cumulative preference shares (GB0003692737), named only as the company, "
                            "which its profile calls a subsidiary of Aviva plc; closes at a median of 131.5p"),
    ("GACB.L", "preferred", "General Accident cumulative preference shares (GB0003692513), named only as the company, "
                            "which its profile calls a fully-owned division of Aviva Plc; closes at a median of 118.25p"),
    ("BP-A.L", "preferred", "BP cumulative first preference shares (GB0001385250), named only as the company, closes "
                            "at a median of 148.5p; BP.L is the ordinary"),
    ("BC88.L", "preferred", "Chemring Group's 7% cumulative preference shares of 1 pound each beside CHG.L, the "
                            "ordinary share (Chemring Group, Annual Report and Accounts 2016, note 23), under its own "
                            "ISIN (GB0001904845), closes near 101p"),
    ("BP-B.L", "preferred", "BP cumulative second preference shares (GB0001385474), named only as the company, closes "
                            "at a median of 163.5p; BP.L is the ordinary"),
    # Stockholm preference and D shares: the ticker says PREF or D, the name doesn't
    ("VOLO-PREF.ST", "preferred", "Volati's preference line (SE0009143670), closes at a median of SEK 628; VOLO.ST is "
                                  "the ordinary"),
    ("SAGA-D.ST", "D share", "Sagax's class D shares (SE0009161052), closes at a median of SEK 31.50; SAGA-B.ST is the "
                             "B share"),
    ("AKEL-D.ST", "D share", "Akelius Residential Property's class D shares (SE0013110186), quoted in EUR (the "
                             "profile's currency), closes at a median of EUR 1.68"),
    ("HEIM-PREF.ST", "preferred", "Heimstaden's preference line (SE0015949037), closes at a median of SEK 29.19"),
    ("NP3-PREF.ST", "preferred", "NP3 Fastigheter's preference line (SE0010820514), closes at a median of SEK 31.30; "
                                 "NP3.ST is the ordinary"),
    ("FPAR-D.ST", "D share", "FastPartner's class D shares (SE0013512514), closes at a median of SEK 74.32; FPAR-A.ST "
                             "is the A share"),
    ("NYTTO-PREF.ST", "preferred", "Svenska Nyttobostäder's preference line (SE0014808861), closes at a median of "
                                   "SEK 85.75"),
    ("ENRO-PREF-B.ST", "preferred", "Eniro's class B preference line, no ISIN in the profile, closes at a median of "
                                    "SEK 148; ENRO.ST is the ordinary"),
    ("SBB-D.ST", "D share", "Samhällsbyggnadsbolaget i Norden's class D shares (SE0011844091), closes at a median of "
                            "SEK 23.15"),
    ("CORE-PREF.ST", "preferred", "Corem Property Group's preference line (SE0010714311), closes at a median of "
                                  "SEK 294.50"),
    ("CORE-D.ST", "D share", "Corem Property Group's class D shares (SE0015961594), closes at a median of SEK 233.50"),
    ("K2A-PREF.ST", "preferred", "K2A Knaust & Andersson Fastigheter's preference line (SE0006852075), closes at a "
                                 "median of SEK 274"),
    # closed-end funds, investment companies and BDCs the profile doesn't flag isFund, each in its profile's words
    ("CLDN.L", "fund", "Caledonia Investments, which its profile calls an autonomously managed investment trust, and "
                       "doesn't flag isFund"),
    ("BBGI.L", "fund", "BBGI Global Infrastructure, which its profile calls an investment company acquiring "
                       "infrastructure assets, and doesn't flag isFund"),
    ("BGHS.L", "fund", "Boussard & Gavaudan Holding, which its profile calls a closed-ended fund-of-funds, and doesn't "
                       "flag isFund"),
    ("TFGS.L", "fund", "Tetragon Financial Group, which its profile calls a closed-ended feeder fund, and doesn't flag "
                       "isFund"),
    ("APAX.L", "fund", "Apax Global Alpha, whose profile describes a fund-of-funds investment strategy, and doesn't "
                       "flag isFund"),
    ("TPOS.L", "fund", "Third Point Investors, which its profile calls a closed-ended feeder fund investing all its "
                       "capital in Third Point Offshore Fund, and doesn't flag isFund"),
    ("155900.KS", "fund", "Badaro No. 19 Ship Investment Company, a ship investment company by its name, with no ISIN "
                          "in the profile, which doesn't flag isFund"),
    ("SPCE.SW", "fund", "Spice Private Equity, which its profile calls a private equity and venture capital firm, "
                        "quoted in USD, and doesn't flag isFund"),
    ("MAIN", "fund", "Main Street Capital, which its profile calls a business development company, and doesn't flag "
                     "isFund"),
    ("ARCC", "fund", "Ares Capital, which its profile calls a business development company, and doesn't flag isFund"),
    ("GBDC", "fund", "Golub Capital BDC, which its profile calls an externally managed closed-end investment company "
                     "and business development company, and doesn't flag isFund"),
    ("HTGC", "fund", "Hercules Capital, which its profile calls a business development company, and doesn't flag "
                     "isFund"),
    ("FSK", "fund", "FS KKR Capital, which its profile calls a business development company (BDC), and doesn't flag "
                    "isFund"),
    # Italian savings shares
    ("DANR.MI", "savings share", "Danieli's risparmio (savings) share line (IT0000076486), under the same company "
                                 "name as DAN.MI (IT0000076502), the ordinary share"),
    ("TITR.MI", "savings share", "Telecom Italia's savings share line (IT0003497176, which TIM's notice soliciting "
                                 "proxies for the savings shareholders' special meeting, dated 2025-12-30 and updated "
                                 "2026-01-20, gives as its savings shares' ISIN), under the same company name as "
                                 "TIT.MI (IT0005712671 in its profile), the ordinary share"),
    # depositary receipts
    ("ALIV-SDB.ST", "depositary receipt", "Autoliv, Inc.'s Swedish depository receipts (SDB in the ticker, a Swedish "
                                          "ISIN, SE0021309614)"),
    ("TIGO-SDB.ST", "depositary receipt", "Millicom's Swedish depository receipts (SDB in the ticker, SE0001174970) on "
                                          "a Luxembourg company (the profile's country)"),
    ("910322.TW", "depositary receipt", "Tingyi's Taiwan depositary receipt (a 91-coded TDR) on the Cayman company "
                                        "the profile names"),
    ("CEO", "ADR", "CNOOC's NYSE line under a US ISIN (US1261321095) on a Hong Kong company (the profile's country), "
                   "which the profile doesn't flag isAdr"),
    ("GEEC.L", "depositary receipt", "Great Eastern Energy Corporation's global depositary receipts, each 0.5 of an "
                                     "equity share of the Indian company, under the line's ISIN (US39032T1060), per "
                                     "its prospectus of 2010-05-25, which expected them to deal on the London main "
                                     "market from 2010-05-28"),
    ("AGG.AX", "depositary receipt", "AngloGold Ashanti Limited's CHESS Depositary Interests, five to each share of "
                                     "the South African company (ISIN ZAE000043485), whose Form 6-K of 2023-05-12 said "
                                     "they would last trade on the ASX on 2023-06-23, the line's last bar; the profile "
                                     "names the later English holding company, AngloGold Ashanti Plc, with no ISIN"),
    # other instruments named as their company
    ("E1AIRTELPP.NS", "partly paid", "Bharti Airtel's partly paid line (the profile name says Partly Paid Rs.1.25) "
                                     "under its own IN9 ISIN (IN9397D01014), beside BHARTIARTL.NS (INE397D01024)"),
    ("HGH", "debentures", "Hartford's fixed-to-floating debentures (the profile name ends DEB FIX/FLT 42), no ISIN, "
                          "closes 25.91 to 31.59 (median 29.24); HIG is the common"),
    ("ATCOL", "notes", "Atlas Corp.'s 7.125% Notes due 2027 (its Form 20-F for 2024 lists them under ATCOL, and its "
                       "6-K of 2025-07-11 reports them redeemed on 2025-07-07), named only as the company under their "
                       "own ISIN (US04926V2034), whose closes hold near 25 (23.40 to 26.59, median 25.01)"),
    ("EXEEL", "warrant", "Expand Energy's Class C warrants to purchase common stock (its Form 10-K covers for 2024 and "
                         "2025 list them under EXEEL, and the Class C Warrant Agreement of 2021-02-09 sets their "
                         "expiry at 2026-02-09), under their own ISIN (US1651671802) on "
                         "EXE's CIK; its sibling EXEEZ falls to nasdaq_fifth_letter, but L isn't a fifth letter that "
                         "rule reads"),
    ("HYMCL", "warrant", "Hycroft Mining Holding's warrants to purchase common stock (its Form 10-K for 2024, filed "
                         "2025-03-05, lists them under HYMCL on its cover and says 9,583,334 warrants at $10.50 "
                         "expire on 2025-10-06, and its release of 2021-01-19 says the HYMCL warrants came with its "
                         "unit offering of 9,583,334 units completed 2020-10-06), named only as the company under "
                         "their own ISIN (US44862P1333) on HYMC's CIK, closing at 0.002 to 2.95 (median 0.0495) to "
                         "their last bar, 2025-10-03; L isn't a fifth letter the NASDAQ rule reads"),
    ("ASBA", "notes", "Associated Banc-Corp's 6.625% Fixed-Rate Reset Subordinated Notes due 2033 (its Form 10-K for "
                      "2025, filed 2026-02-12, lists them under ASBA on its cover, and its prospectus supplement dated "
                      "2023-02-06 sets denominations of $25), named only as the company on ASB's CIK, under the "
                      "profile's ISIN US0454876006; the first closes of its quarterly windows run 19.97 to 25.11 "
                      "(median 24.03); ASB is the common"),
    ("BSA", "notes", "BrightSphere's 5.125% Notes due 2031 (its Form 10-K cover for 2020 lists them as BSA beside "
                     "BSIG, the common, and NYSE's Form 25 filed 2022-01-20 reports them called for redemption and "
                     "suspended from trading on 2022-01-18), named only as the company under their own ISIN "
                     "(US10948W2026), whose closes on the first trading days of each quarter from 2018-04 to 2022-01 "
                     "sit near 25 (median 24.52, 16.01 to 25.83)"),
    ("HCXY", "notes", "Hercules Capital's 6.25% Notes due 2033 (its pricing term sheet of 2018-09-19 gives "
                      "denominations of $25, the symbol HCXY and ISIN US4270968476, and its 8-K of 2026-11-24 still "
                      "lists them on its cover), named only as the company on HTGC's CIK; the first closes of its "
                      "quarterly windows run 21.68 to 27.00 (median 25.25); HTGC, the common, is on this list as a "
                      "fund"),
    ("HCXZ", "notes", "Hercules Capital's 5.25% Notes due 2025 (its Form 8-A of 2018-04-26 expected them to trade on "
                      "the NYSE as HCXZ, and its release of 2021-05-28 set their redemption at par, $25.00 a note, on "
                      "2021-07-01), named only as the company under their own ISIN (US4270968542) on the CIK of HTGC, "
                      "which the known list removes as a fund, whose closes on the first trading days of each quarter "
                      "from 2018-07 to 2021-04 sit near 25 (median 25.00, 22.30 to 26.07)"),
    ("OXLCI", "notes", "Oxford Lane Capital's 8.75% Notes due 2030 (its prospectus supplement dated 2024-06-27 offers "
                       "them in denominations of $25 to list on Nasdaq as OXLCI, and its free-writing prospectus of "
                       "that date gives ISIN US6915438625), named only as the company, which the profile doesn't flag "
                       "isFund; the first closes of its quarterly windows hold near 25 (25.33 to 25.86, median 25.61); "
                       "OXLC leaves by the fund flag, and I isn't a fifth letter the NASDAQ rule reads"),
    ("PRS", "notes", "Prudential Financial's 5.625% Junior Subordinated Notes due 2058 (its prospectus supplement "
                     "dated 2018-08-06 offers them in denominations of $25 and states an intent to apply to list them "
                     "on the NYSE as PRS, and its Form 10-K cover for 2025 lists them under PRS beside PRU, the "
                     "common), named only as the company (the profile name reads Prudential Financial, Inc. 5.62) "
                     "under their own ISIN (US7443208050), whose closes on the first trading days of each quarter from "
                     "2018-10 to 2026-10 sit near 25 (median 25.00, 19.54 to 28.19)"),
    ("RZA", "debentures", "Reinsurance Group of America's 6.20% Fixed-To-Floating Rate Subordinated Debentures due "
                          "2042 (its Form 10-K for 2021, filed 2022-02-25, lists them under RZA on its cover, its "
                          "prospectus supplement filed 2012-08-16 sets denominations of $25, and its 8-K filed "
                          "2022-11-10 said they would be redeemed in full on 2022-12-15), named only as the company, "
                          "under the profile's ISIN US7593517037; its closes run 16.01 to 31.05 (median 27.18) to its "
                          "last bar, 2022-12-14; RGA is the common"),
    ("RZB", "debentures", "Reinsurance Group of America's 5.75% Fixed-To-Floating Rate Subordinated Debentures due "
                          "2056 (its Form 10-K for 2021, filed 2022-02-25, lists them under RZB on its cover, its "
                          "prospectus supplement dated 2016-06-01 sets denominations of $25, and its 8-K of "
                          "2026-05-01 said they would be redeemed in full on 2026-06-15), named only as the company, "
                          "under the profile's ISIN US7593518027; its closes run 15.35 to 30.27 (median 25.84) to "
                          "its last bar, 2026-06-12; RGA is the common"),
    ("RZC", "debentures", "Reinsurance Group of America's 7.125% Fixed-Rate Reset Subordinated Debentures due 2052 "
                          "(its 8-K of 2026-05-01 lists them under RZC on its cover, and its prospectus supplement "
                          "dated 2022-09-15 sets denominations of $25 and says it will apply to list them on the "
                          "NYSE as RZC), named only as the company, under the profile's ISIN US7593518852; its "
                          "closes run 24.84 to 27.25 (median 25.81) from its first bar, 2022-10-07; RGA is the "
                          "common"),
    ("STRC", "preferred", "Strategy's Variable Rate Series A Perpetual Stretch Preferred Stock (its Form 10-K cover "
                          "for 2025 lists it on Nasdaq as STRC, and the pricing release of 2025-07-25, an 8-K exhibit, "
                          "gives a stated amount of $100 a share), named only as the company on MSTR's CIK under its "
                          "own ISIN (US5949728530), whose closes on the first trading days of each quarter from "
                          "2025-10 to 2026-10 sit near 100 (median 99.47, 85.71 to 100.07)"),
    # lines that print another line's bars
    ("STM.MI", "second line", "a second MIL line of STMicroelectronics with no ISIN, last bar 2023-05-12: its closes "
                              "sit within 0.5% of STMMI.MI's (NL0000226223) on 6,034 of 6,193 shared days, and no "
                              "security key collapses the two"),
    ("9086.T", "vendor copy", "Hitachi Transport System's line prints Hitachi's bars: the same close as 6501.T on "
                              "every shared day from 2005 to its last bar, 2024-08-21 (5,876 of 6,039 from 2000)"),
    ("FFB.JO", "vendor copy", "Fortress REIT's B line prints the A line's (FFA.JO) close and volume in 26 of the "
                              "same-bars scan's quarterly windows from 2013 to 2021; one line start or end can't "
                              "cover the windows, so the line goes whole"),
    # same-ISIN lines a line start would cut while the other line trades on
    ("SIME.KL", "second line", "a second Sime Darby line on 4197.KL's ISIN (MYL4197OO009), last bar 2023-05-23: its "
                               "closes run at 3.64 times 4197.KL's from 2003 to 2016 and equal them from 2018-01-25, "
                               "while 4197.KL trades on"),
    ("REDD.L", "renamed line", "Redde Northgate's line on ZIG.L's (Zigup) ISIN, GB00B41H7391: its bars from 2013-01-21 "
                               "to its last, 2024-07-18, repeat ZIG.L's closes (2,899 of 2,903 shared days), and ZIG.L "
                               "carries the line's bars from 1998"),
    # old tickers whose new line holds bars no other line holds, so the new line keeps its whole history
    ("SNC.TO", "renamed line", "SNC-Lavalin's line: ATRL.TO (AtkinsRéalis) carries the same closes (5,319 of 5,339 "
                               "shared days) from 2002-07 and bars of its own from 1998-12, and SNC.TO's last bar is "
                               "2023-10-10"),
    ("CLI", "renamed line", "Mack-Cali Realty's line, on VRE's (Veris Residential) CIK: VRE carries the same closes "
                            "(4,593 of 4,596 shared days) from 2003-09 and bars of its own from 1998-12, and CLI's "
                            "last bar is 2021-12-09"),
)
LINE_STARTS_V4 = LINE_STARTS_V3 + (
    ("MER.TO", "2025-06-13", "Meren Energy (a new ISIN): its bars to 2025-06-12 repeat AOI.TO's (Africa Oil) closes "
                             "(6,656 of 6,661 shared days), and AOI.TO's last bar is 2025-06-12"),
    ("VRN.TO", "2024-06-11", "Veren (a new ISIN): its bars to 2024-06-10 repeat CPG.TO's (Crescent Point Energy) "
                             "closes (all 5,448 shared days), and CPG.TO's last bar is 2024-06-10"),
    ("SHA0.DE", "2024-10-29", "Schaeffler's ordinary line (a new ISIN): its bars to 2024-10-28 repeat SHA.DE's, the "
                              "preference line's (DE000SHA0159; the same close on 1,917 of 2,304 shared days, within "
                              "0.5% on 2,284), and SHA.DE's last bar is 2024-10-28"),
    ("9A4U.SI", "2025-06-03", "ESR REIT (a new ISIN): its bars to 2025-06-02 repeat J91U.SI's (ESR-Logos REIT) closes "
                              "and volumes (all 4,848 shared days), and J91U.SI's last bar is 2025-06-02"),
    ("SET.SI", "2025-07-11", "Stoneweg European REIT (a new ISIN): its bars to 2025-07-10 repeat CWBU.SI's (Cromwell "
                             "European Real Estate Investment Trust) closes (1,956 of 1,957 shared days), and "
                             "CWBU.SI's last bar is 2025-07-10"),
    ("SWR.L", "2025-03-15", "Smurfit Westrock (a new ISIN): its bars to 2025-03-14 carry SKG.L's (Smurfit Kappa) "
                            "volumes (3,604 of 3,620 shared days) and, from 2016, its closes (at 0.8 of them before), "
                            "and SKG.L's last bar is 2025-03-14"),
    ("SW", "2024-07-06", "Smurfit Westrock (a new ISIN): its bars from 2015-06-24 carry WRK's (WestRock) closes, at "
                         "0.902 of them with its volumes at 1.11 times on 224 of the 225 shared days to 2016-05-13 and "
                         "the same close on all 2,048 from 2016-05-16 (2,047 with the same volume), with thin quotes "
                         "before (991 of 1,767 days on no volume), and WRK's last bar is 2024-07-05; the combination "
                         "completed 2024-07-05, each WestRock share becoming one Smurfit Westrock share and $5.00 "
                         "(Smurfit Westrock's 8-K filed 2024-07-08), its release of 2024-07-08 said SW's NYSE trading "
                         "would commence that morning, and the volume rose from 11.9m to 67.5m that day"),
    ("BGC", "2023-07-01", "BGC Group (a new ISIN on BGCP's CIK): its bars to 2023-06-30 carry BGCP's (BGC Partners) "
                          "closes from 2008 (at 1.555 times them before), and BGCP's last bar is 2023-06-30"),
    ("FLG", "2024-11-23", "Flagstar Financial (a new ISIN on NYCB's CIK): its bars to 2024-11-22 repeat NYCB's (New "
                          "York Community Bancorp) closes (6,287 of 6,534 shared days, within 0.5% on 6,527), and "
                          "NYCB's last bar is 2024-11-22"),
    ("GETY", "2022-07-23", "Getty Images: its bars to 2022-07-22 repeat the closes of PRPB (CC Neuberger Principal "
                           "Holdings II, a blank-check shell on the known list) on all 462 shared days, and PRPB's "
                           "last bar is 2022-07-22"),
    ("NVRI", "2023-06-17", "Enviri (a new ISIN): its bars to 2023-06-16 repeat HSC's (Harsco) closes (4,883 of 6,172 "
                           "shared days, within 0.5% on 6,171), and HSC's last bar is 2023-06-16"),
    ("PSKY", "2025-08-09", "Paramount Skydance: its bars to 2025-08-08 repeat PARA's closes (4,418 of 4,950 shared "
                           "days), and PARA's last bar is 2025-08-08 (the profile now names another company on that "
                           "ticker)"),
    ("PRMB", "2024-11-20", "Primo Brands: its bars to 2024-11-19 repeat PRMW's (Primo Water) closes (all 6,531 shared "
                           "days), and PRMW's last bar is 2024-11-19"),
    ("ALOS3.SA", "2023-11-22", "Allos (a new ISIN): its bars to 2023-11-21 repeat ALSO3.SA's (Aliansce Sonae Shopping "
                               "Centers, the company's name before it became ALLOS) closes (3,098 of 3,168 shared days "
                               "to the cent), and ALSO3.SA's last bar is 2023-11-21; ALLOS's notice to the market of "
                               "2023-10-17 said its shares would trade as ALOS3 in place of ALSO3 from 2023-10-25, and "
                               "B3's daily file prints ALSO3 last on 2023-10-24"),
    ("MBRF3.SA", "2025-10-22", "MBRF Global Foods Company (a new ISIN): its bars to 2025-10-21 repeat MRFG3.SA's "
                               "(Marfrig Global Foods) closes and volumes (4,533 of 4,538 shared days to the cent, "
                               "every volume), and MRFG3.SA's last bar is 2025-10-21; the joint Material Fact of "
                               "Marfrig and BRF of 2025-09-22, the day Marfrig's merger of BRF's shares closed, said "
                               "Marfrig's shares would trade as MBRF3 from 2025-09-23, and B3's daily file prints "
                               "MRFG3 last on 2025-09-22; the line has no bar after 2025-10-21 until 2026-05-20, at "
                               "17.67 on 8.9 million shares"),
    ("ABG.AX", "2023-09-02", "Abacus Group (a new ISIN; the profile still names it Abacus Property Group): Abacus "
                             "Property Group's ASX releases of 2023-06-19 and 2023-07-31 said each ABP security would "
                             "become one Abacus Group and one Abacus Storage King security as the storage business was "
                             "de-stapled, Abacus Group trading from 2023-08-01, when both lines' closes step from 2.66 "
                             "to 1.37; its bars to 2023-09-01 repeat ABP.AX's (Abacus Property Group) closes and "
                             "volumes (all 5,225 shared days), and ABP.AX's last bar is 2023-09-01"),
    ("FPR.AX", "2023-05-24", "FleetPartners Group (a new ISIN): its bars to 2023-05-23 repeat ECX.AX's (Eclipx Group, "
                             "the company's name before its rename) closes (1,958 of 2,045 shared days to the cent, "
                             "the rest within half a cent), and ECX.AX's last bar is 2023-05-23; the ASX code changed "
                             "from ECX to FPR with effect from 2023-03-31 (FleetPartners' ASX release of that day)"),
    ("SEGG", "2025-08-05", "Sports Entertainment Gaming Global (a new ISIN on LTRY's CIK): its bars from 2023-06-15, "
                           "its first, to 2025-08-04 repeat LTRY's (Lottery.com) closes (528 of 535 shared days to "
                           "the cent), and LTRY's last bar is 2025-08-04; Lottery.com's 8-K of 2025-07-07 said its "
                           "shares would trade as SEGG from 2025-07-08, and the bars don't pin that day (both lines "
                           "close 13.70 on 2025-07-07 and 13.10 on 2025-07-08)"),
    ("CTC-A.TO", "2006-05-05", "Canadian Tire's Class A Non-Voting Shares (CA1366812024; the company's release of "
                               "2007-02-08 gives its TSX symbols as CTC and CTC.a): the line's closes to 2006-05-04 "
                               "are those of CTC.TO (CA1366811034, under the same company name) to within 0.5% on "
                               "1,590 of 1,866 shared days from 1998-12-07, and on 2 of 4,878 from 2006-05-05, while "
                               "CTC.TO trades on; the company bought Class A Non-Voting Shares back in 2006 at an "
                               "average C$68.49 (the same release), and the line closes 129.70 on 488,500 shares on "
                               "2006-05-04 and 62.89 on 181,600 on 2006-05-05, when CTC.TO closes 129.70 both days"),
    # earlier bars that are another company's or a fund's, which trades on under its own ticker
    ("1972.HK", "2012-01-18", "Swire Properties: its bars to 2012-01-17 carry 0019.HK's (Swire Pacific) volumes on "
                              "3,002 of 3,046 shared days, with closes within 0.5% on 2,962, and its own price starts "
                              "2012-01-18, the profile's ipoDate, at 17.26 on 51.7 million shares"),
    ("145990.KS", "2011-12-05", "Samyang Corporation, spun off from 000070.KS's company (Samyang Holdings Corporation) "
                                "with a split date of 2011-11-01 in a DART filing of 2011-08-10 that expected the "
                                "listing on 2011-12-05: its bars to 2011-10-25 repeat 000070.KS's closes on 954 of 964 "
                                "shared days from 2007-12-27 and sit near 1.20 times them before that, it has no trade "
                                "from 2011-10-26 to 2011-12-02, and its own price starts 2011-12-05, the listing day "
                                "on the Korea Exchange's list of listed companies (the profile's "
                                "ipoDate is 2011-12-04, a Sunday), at 68,000 on 70,535 shares"),
    ("HUSQ-B.ST", "2006-06-13", "Husqvarna, spun off from Electrolux one share for one by series (Skatteverket's share "
                                "history): its trading started on the O-list on 2006-06-13 (Husqvarna's releases of "
                                "2006-05-22, which expected that day, and 2006-06-13); its bars to 2006-06-12 carry "
                                "ELUX-B.ST's (Electrolux B) daily moves, within 0.2 point on 1,377 of 1,676 days to "
                                "2006-06-06 with its closes at a steady 1.84 times Electrolux B's, and its own price "
                                "starts 2006-06-13 at 66.66 on 10.9 million shares, up 8.1% while Electrolux B fell "
                                "3.2%"),
    ("HUSQ-A.ST", "2006-06-13", "Husqvarna's A shares, spun off from Electrolux one share for one by series "
                                "(Skatteverket's share history): Husqvarna's trading started on the O-list on "
                                "2006-06-13 (Husqvarna's releases of 2006-05-22, which expected that day, and "
                                "2006-06-13); the line's bars to 2006-06-12 carry ELUX-A.ST's (Electrolux A) daily "
                                "moves, within 0.2 point on 351 of the 371 day pairs to 2006-06-06 on which both thin "
                                "lines traded, at a steady 1.41 times Electrolux A's closes (within 1% on 704 of the "
                                "719 days both traded), and the same moves on 2006-06-08, 2006-06-09 and 2006-06-12, "
                                "and its own price starts 2006-06-13 at 59.95 on 10,321 shares, down 13.3% while "
                                "Electrolux A was unchanged"),
    ("HLM.JO", "2007-06-25", "Hulamin: Tongaat-Hulett unbundled it one for one, and Tongaat-Hulett's announcement of "
                             "2007-06-11 said it would list on the JSE from the start of business on 2007-06-25, the "
                             "profile's ipoDate; its bars before carry Tongaat-Hulett's closes at 0.883736 of them "
                             "(all 33 days of the daily table in Tongaat-Hulett's circular posted 2007-05-18), and its "
                             "own price starts 2007-06-25 at 2,828 on 199,999 shares, against 12,372 on 857,843 on "
                             "2007-06-22"),
    ("AIP.JO", "2008-08-25", "Adcock Ingram: Tiger Brands unbundled it and it listed on the JSE on 2008-08-25 (Adcock "
                             "Ingram's annual report for the year to 2008-09-30); its bars before carry Tiger Brands' "
                             "prices (the report's seven Tiger Brands prices from 2005-11-01 to 2008-07-31 equal its "
                             "closes), Tiger Brands trading on as TBS.JO, and its own price starts 2008-08-25 at "
                             "3,405 on 4.6 million shares, against 15,850 on 981,300 on 2008-08-22"),
    ("6888.KL", "2008-04-28", "Axiata Group (the profile's ISIN, MYL6888OO001, is the one Bursa Malaysia's listing "
                              "circular of 2008-04-25 gives TM International, which it said would be quoted from "
                              "2008-04-28): Telekom Malaysia distributed its TM International shares one for one, ex "
                              "2008-04-23 (its announcement of 2008-04-11), and its Annual Report 2008 says they were "
                              "listed on 2008-04-28; the line's bars to 2008-04-22 carry 4863.KL's (Telekom Malaysia) "
                              "daily moves, within 0.2 point on 1,890 of 2,134 days, at 2.12 times 4863.KL's closes "
                              "(within 0.5%) on all 734 days to 2002-10-24 and at 0.681 of them (within 1%) on 1,309 "
                              "of the 1,401 days after, then repeat 7.42 from 2008-04-23 to 2008-04-25 while 4863.KL "
                              "closes 3.54 to 3.62, and its own price starts 2008-04-28 at 5.14 on 40.5 million "
                              "shares"),
    ("VOD.JO", "2009-05-18", "Vodacom Group: Telkom unbundled it one Vodacom share for every Telkom share, and "
                             "Telkom's note on the unbundling of 2009-05-20 says Vodacom's shares commenced trade on "
                             "the JSE from the opening of business on 2009-05-18, the listing day its revised salient "
                             "dates announcement of 2009-04-17 gave for the share code VOD and ISIN ZAE000132577, the "
                             "profile's (both on Form 6-K); the line's bars before carry Telkom's closes, equal to the "
                             "printed closes in the daily table of Telkom's circular of 2009-03-02 on 21 of its 23 "
                             "days, with TKG.JO's (Telkom) closes at 0.333 of them on 1,108 of 1,592 shared days and "
                             "within 5% on 1,545, and its own price starts 2009-05-18 at 5,880 on 9.45 million shares, "
                             "against 11,300 on 9.50 million on 2009-05-15"),
    ("CALY", "2026-01-16", "Callaway Golf: the ticker carried BlackRock Short-Term California Muni Bond ETF's bars "
                           "from 2023-07-11 (the fund's 497 of 2024-08-06 said its ticker would change to CALI on "
                           "2024-10-10), with bars on file to 2024-11-04, and Callaway's 8-K of 2026-01-16 expected "
                           "its common stock to trade on the NYSE as CALY from on or about 2026-01-16, the first bar "
                           "after the gap, at 15.14 on 2.84m shares"),
    # first listings: the earlier bars predate the shares' first trade, and no source says whose they are
    ("BNS", "2002-06-07", "Scotiabank: its common shares began trading on the NYSE on 2002-06-07 (the bank's Third "
                          "Quarter Report 2002, filed on a 6-K of 2002-08-27), the profile's ipoDate, so the line's "
                          "bars from 1999-09-13 can't be its NYSE shares: the line closes 6.00 on 4,000 shares on "
                          "2002-06-06 and 17.41 on 256,000 on 2002-06-07, 2.90 times, while BNS.TO closes 26.63 and "
                          "26.65, and the bank's 2002 annual report (filed on a 6-K of 2003-02-25) lists its splits as "
                          "1976, 1984 and 1998"),
    ("BILL.ST", "2001-11-20", "Billerud: AssiDoman distributed its Billerud shares and Billerud was listed for the "
                              "first time on the Stockholm Stock Exchange's O-list on 2001-11-20 (Billerud's release "
                              "of 2001-10-31, which named that day in advance, and its financial statement of "
                              "2002-02-07); its bars before that day predate any trading in the shares, and that day "
                              "the close fell from 145.45 to 29.17 on 9,909,750 shares against 145,576 the day before"),
    # same-ISIN pairs: the ISIN dedup already books one line a quarter, so these clear the same-bars scan
    ("BRNK.DE", "2024-04-24", "Branicks (DIC.DE's ISIN): its bars to 2024-04-23 are DIC.DE's (DIC Asset), at 0.98 of "
                              "its closes to 2022 and the same close from 2023-03-31, and DIC.DE's last bar is "
                              "2024-04-23"),
    ("UNITDSPR.NS", "2025-03-14", "United Spirits (MCDOWELL-N.NS's ISIN): its bars to 2025-03-13 repeat "
                                  "MCDOWELL-N.NS's closes (4,162 of 4,408 shared days, within 0.5% on 4,363), and "
                                  "MCDOWELL-N.NS's last bar is 2025-03-13"),
    ("NORION.ST", "2023-10-04", "Norion Bank (COLL.ST's ISIN, Collector Bank): its bars from 2022-08-15 to 2023-10-03 "
                                "sit within 0.5% of COLL.ST's closes on all 289 shared days, and COLL.ST's last bar "
                                "is 2023-10-03"),
    ("SHC.L", "2023-03-07", "Shaftesbury Capital (CAPC.L's ISIN, Capital & Counties Properties): its bars to "
                            "2023-03-06 sit within 0.5% of CAPC.L's closes on 3,231 of 3,235 shared days, and CAPC.L's "
                            "last bar is 2023-03-06"),
    ("AD", "2025-09-09", "Array Digital Infrastructure (USM's ISIN and CIK, United States Cellular): its bars to "
                         "2025-09-08 repeat USM's closes (6,679 of 6,729 shared days), and USM's last bar is "
                         "2025-09-08"),
    ("TXNM", "2024-08-28", "TXNM Energy (PNM's ISIN and CIK, PNM Resources): its bars to 2024-08-27 repeat PNM's "
                           "closes (all 6,472 shared days), and PNM's last bar is 2024-08-27"),
    ("LUMI.ST", "2017-06-08", "Lundin Mining: the Stockholm line traded Swedish depository receipts (ISIN "
                              "SE0001134529) on the TSX-listed common shares through 2017-06-07 and the shares "
                              "themselves from 2017-06-08 (Lundin Mining's release of 2017-05-02 on its direct listing "
                              "on Nasdaq Stockholm); the profile carries the Canadian share's ISIN and an ipoDate of "
                              "2017-06-08"),
    ("AU", "2023-09-25", "AngloGold Ashanti: the NYSE line traded AngloGold Ashanti Limited's American depositary "
                         "shares through 2023-09-22 and AngloGold Ashanti plc's ordinary shares, under the same "
                         "ticker, from 2023-09-25 (the plc's 6-K of 2023-09-25, \"AngloGold Ashanti plc completes the "
                         "primary listing of its ordinary shares on the NYSE and commences trading\"); the bars don't "
                         "pin the day (closes 18.15 and 18.38 either side); the profile carries the plc's UK ISIN "
                         "(GB00BRXH2664) and doesn't flag isAdr"),
    ("TTE", "2025-12-08", "TotalEnergies: the NYSE line traded American depositary receipts until the program ended "
                          "and the ordinary shares from 2025-12-08 (its 6-K exhibit 99.1 of 2025-12-08, "
                          "\"TotalEnergies announces the commencement of trading of its ordinary shares on the "
                          "NYSE\"); the bars don't pin the day (closes 64.82 and 65.68 either side); the profile "
                          "carries the French ordinary share's ISIN (FR0000120271) and doesn't flag isAdr"),
    ("TEVA", "2026-09-14", "Teva: the NYSE line traded American depositary shares until the program ended and the "
                           "ordinary shares from 2026-09-14 (its 8-K of 2026-09-14, which reports each ADS exchanged "
                           "for one ordinary share that day); the bars don't pin the day (closes 37.09 and 38.72 "
                           "either side); the profile carries the Israeli ordinary share's ISIN (IL0006290147) and "
                           "doesn't flag isAdr"),
    ("JHX", "2025-07-01", "James Hardie: the NYSE line traded American depositary shares, one ordinary share each, "
                          "and the ordinary shares from 2025-07-01 (its release of 2025-07-01, \"James Hardie "
                          "Completes Acquisition of AZEK\", filed as 6-K exhibit 99.1 on 2025-07-02, says the ADS "
                          "program's termination took effect on July 1, 2025); the bars don't pin the day (closes "
                          "26.89 and 28.08 either side); the profile carries "
                          "the Irish ordinary share's ISIN (IE000R94NGM2) and doesn't flag isAdr"),
    ("AZN", "2026-02-02", "AstraZeneca: the US line traded American depositary shares (two to an ordinary share from "
                          "2015-07-27) and the ordinary shares on the NYSE from 2026-02-02 (its release of 2026-02-02, "
                          "\"AstraZeneca begins trading on the New York Stock Exchange\", filed on a 6-K that day); "
                          "the bars sit near the receipts' price through 2025-10-10 (84.53 that day) and near the "
                          "share's before the switch (187.10 on 1,738 shares on 2026-01-30), and the volume marks "
                          "the day (3.23m shares at 188.41); the profile carries the UK ordinary share's ISIN "
                          "(GB0009895292) and doesn't flag isAdr"),
    # de-SPAC lines: the first day the combined company traded under its new ticker, from its filings
    ("CTOS", "2019-08-01", "Custom Truck One Source, then Nesco Holdings (the filer's CIK, 0001709682, is CTOS's in "
                           "the profile): Capitol Investment Corp. IV (NYSE: CIC), a blank-check shell, closed its "
                           "merger 2019-07-31, and the 8-K filed 2019-08-01 said the common stock would begin trading "
                           "on the NYSE as NSCO at that day's open; the bars don't pin the day (closes 8.66 to 9.05 "
                           "around it)"),
    ("GB", "2020-08-31", "Global Blue: Far Point Acquisition (NYSE: FPAC), a blank-check shell, closed the business "
                         "combination 2020-08-28, and Global Blue's closing release of 2020-08-28 expected GB to trade "
                         "on the NYSE from 2020-08-31 (20-F filed 2020-09-03), when the volume rose from 54k to 152k"),
    ("FSR", "2020-10-30", "Fisker: Spartan Energy Acquisition (NYSE: SPAQ), a blank-check shell, closed the merger "
                          "2020-10-29, and Fisker's closing release of 2020-10-29 expected FSR to begin trading on the "
                          "NYSE on 2020-10-30 (8-K filed 2020-11-04), when the volume rose from 4.3m to 21.2m"),
    ("SDA", "2023-05-18", "SunCar Technology: Goldenbridge Acquisition (Nasdaq: GBRG), a blank-check shell, closed the "
                          "business combination 2023-05-17, and SunCar's closing release of 2023-05-17 said SDA would "
                          "trade on Nasdaq from 2023-05-18 (20FR12B filed 2023-06-30)"),
    ("MVST", "2021-07-26", "Microvast: Tuscan Holdings (Nasdaq: THCB), a blank-check shell, closed the acquisition "
                           "2021-07-23 (8-K filed 2021-07-28), and the release filed as exhibit 99.1 to an 8-K on "
                           "2021-07-26 expected MVST to commence trading on Nasdaq that day, when the close fell from "
                           "10.00 to 8.74 and the volume rose from 1.8m to 3.9m"),
    ("ECX", "2022-12-21", "ECARX: COVA Acquisition (Nasdaq: COVA), a blank-check shell, closed the business "
                          "combination 2022-12-20 and ECX began trading on Nasdaq on 2022-12-21 (COVA's 8-K filed "
                          "2022-12-21)"),
    ("GRND", "2022-11-18", "Grindr: Tiga Acquisition (NYSE: TINV), a blank-check shell, closed the mergers and GRND "
                           "began trading on the NYSE the same day, 2022-11-18 (8-K filed 2022-11-23), the volume up "
                           "from 0.13m to 2.7m that day"),
    ("CNCK", "2024-12-11", "Coincheck Group: Thunder Bridge Capital Partners IV (Nasdaq: THCP), a blank-check shell, "
                           "closed the business combination 2024-12-10 and CNCK began trading on Nasdaq on 2024-12-11 "
                           "(20-F filed 2024-12-16)"),
    ("ARKO", "2020-12-23", "Arko Corp.: Haymaker Acquisition Corp. II (Nasdaq: HYAC), a blank-check shell, closed the "
                           "business combination 2020-12-22, and ARKO began trading on Nasdaq on 2020-12-23 (ARKO's "
                           "8-K filed 2020-12-31); the bars don't pin the day (closes 9.52 and 9.35 either side)"),
    ("BTDR", "2023-04-14", "Bitdeer Technologies Group: Blue Safari Group Acquisition (Nasdaq: BSGA), a blank-check "
                           "shell, closed the business combination 2023-04-13, and the closing release of 2023-04-13 "
                           "(6-K filed 2023-04-14) said BTDR would commence trading on Nasdaq on 2023-04-14 (20-F "
                           "filed 2023-04-19), when the close fell from 10.00 to 7.03 and the volume rose from 0.35m "
                           "to 0.55m"),
    ("BWMX", "2020-03-13", "Betterware de México: DD3 Acquisition Corp. (Nasdaq: DDMX), a blank-check shell, completed "
                           "the business combination and BWMX began trading on Nasdaq the same day, 2020-03-13 "
                           "(Betterware's 6-K of 2020-03-13); the bars don't pin the day (closes 9.10 and 9.10 either "
                           "side, no volume on the day)"),
    ("DM", "2020-12-10", "Desktop Metal: Trine Acquisition (NYSE: TRNE), a blank-check shell, closed the business "
                         "combination 2020-12-09 and DM began trading on the NYSE on 2020-12-10 (8-K filed "
                         "2020-12-14); the bars, which carry the 1-for-10 reverse split of 2024 back (8-K filed "
                         "2024-06-10), close 247.70 on 0.88m shares and 188.80 on 0.99m either side, so they don't pin "
                         "the day"),
    ("ENSC", "2021-07-02", "Ensysce Biosciences: Leisure Acquisition (Nasdaq: LACQ), a blank-check shell, closed the "
                           "merger 2021-06-30 and ENSC began trading on the Nasdaq Capital Market on 2021-07-02 (8-K "
                           "filed 2021-07-07); the bars, which carry three reverse splits back (3,600 to one in all, "
                           "8-Ks filed 2022-10-27, 2023-03-30 and 2024-12-03), close 52,164 on no shares on 2021-07-01 "
                           "and 52,200 on one share on 2021-07-02, so they don't pin the day"),
    ("EVEX", "2022-05-10", "Eve Holding: Zanite Acquisition (Nasdaq: ZNTE), a blank-check shell, closed the business "
                           "combination 2022-05-09, and EVEX began trading on the NYSE on 2022-05-10 (Eve's 8-K filed "
                           "2022-05-13), when the close fell from 11.32 to 8.66"),
    ("GRNT", "2022-10-25", "Granite Ridge Resources: Executive Network Partnering Corporation (NYSE: ENPC), a "
                           "blank-check shell, closed the business combination 2022-10-24, and GRNT began trading on "
                           "the NYSE on 2022-10-25 (its 10-K filed 2023-03-27; the closing release of 2022-10-24 "
                           "expected that day), when the volume rose from 0.11m to 0.17m shares, and to 0.61m the next "
                           "day"),
    ("GTI", "2024-03-15", "Graphjet Technology: Energem (Nasdaq: ENCP), a blank-check shell, completed the business "
                          "combination 2024-03-14, and GTI began trading on the Nasdaq Global Market effective "
                          "2024-03-15 (8-K filed 2024-03-20); the bars, which carry the 60-to-1 consolidation of "
                          "2025-08-25 back (8-K filed 2025-08-15), close 735.00 on 365 shares and 708.00 on 1,920 "
                          "either side"),
    ("HHRS", "2023-02-27", "Hammerhead Energy: Decarbonization Plus Acquisition Corporation IV (Nasdaq: DCRD), a "
                           "blank-check shell, closed the business combination 2023-02-23, asked Nasdaq to suspend its "
                           "securities as of the close of trading on 2023-02-24, and HHRS began trading on Nasdaq on "
                           "2023-02-27 (DCRD's 8-K filed 2023-02-27), when the volume rose from 0.18m to 0.51m shares"),
    ("IGIC", "2020-03-18", "International General Insurance Holdings: Tiberius Acquisition (Nasdaq: TIBR), a "
                           "blank-check shell, closed the business combination 2020-03-17, and IGIC began trading on "
                           "Nasdaq on 2020-03-18 (IGI's release of that day, filed on a 6-K); the bars don't pin the "
                           "day (closes 8.32 and 8.32 either side, no volume on the day)"),
    ("INDI", "2021-06-11", "indie Semiconductor: Thunder Bridge Acquisition II (Nasdaq: THBR), a blank-check shell, "
                           "completed the business combination 2021-06-10, and INDI began trading on the Nasdaq "
                           "Capital Market on 2021-06-11 in lieu of the shell's securities (the closing release, filed "
                           "on an 8-K 2021-06-11, and the 8-K filed 2021-06-16)"),
    ("LTRY", "2021-11-01", "Lottery.com: Trident Acquisitions (Nasdaq: TDAC), a blank-check shell, closed the business "
                           "combination 2021-10-29, and LTRY began trading on Nasdaq on 2021-11-01 (Lottery.com's 8-K "
                           "filed 2021-11-04); the bars don't pin the day (closes 3,028 and 3,056 either side)"),
    ("LVRO", "2023-03-01", "Lavoro: TPB Acquisition Corporation I (Nasdaq: TPBA), a blank-check shell, closed the "
                           "business combination 2023-02-28, and the closing release (6-K filed 2023-03-01) expected "
                           "LVRO to begin trading on Nasdaq on 2023-03-01 (20-F filed 2023-03-06), when the close fell "
                           "from 10.75 to 9.50 and the volume rose from 51,200 to 126,974"),
    ("NKLA", "2020-06-04", "Nikola: VectoIQ Acquisition (Nasdaq: VTIQ), a blank-check shell, completed the business "
                           "combination 2020-06-03, and NKLA began trading on Nasdaq on 2020-06-04 (Nikola's 8-K filed "
                           "2020-06-08); the bars don't pin the day (closes 1,019.10 and 1,012.50 either side)"),
    ("OABI", "2022-11-02", "OmniAb: Avista Public Acquisition Corp. II (Nasdaq: AHPA), a blank-check shell, closed the "
                           "business combination 2022-11-01 and OABI began trading on the Nasdaq Global Market on "
                           "2022-11-02 (8-K filed 2022-11-07), when the close fell from 6.125 to 2.41 and the volume "
                           "rose from 65,800 to 21.0m"),
    ("PERF", "2022-10-31", "Perfect Corp.: Provident Acquisition (Nasdaq: PAQC), a blank-check shell, completed the "
                           "business combination 2022-10-28, and Perfect's release of 2022-10-31 (filed on a 6-K) "
                           "marks that day as its shares' first trading day on the NYSE, when the volume rose from 36k "
                           "on 2022-10-27, the last bar before it, to 760k"),
    ("SPCE", "2019-10-28", "Virgin Galactic: Social Capital Hedosophia Holdings (NYSE: IPOA), a blank-check shell, "
                           "closed the business combination 2019-10-25, and its 8-K for that day (filed 2019-10-29) "
                           "expected SPCE to begin trading on the NYSE on 2019-10-28, which the 10-K for 2019 (filed "
                           "2020-02-28) gives as the day the common stock began trading there; the bars, which carry "
                           "the 1-for-20 reverse split of 2024 back (8-K filed 2024-06-14), close 235.80 and 235.00 "
                           "either side, and the volume rose from 0.32m to 0.64m that day"),
    ("THCH", "2022-09-29", "TH International: Silver Crest Acquisition (Nasdaq: SLCR), a blank-check shell, closed the "
                           "merger 2022-09-28, and THCH began trading on Nasdaq on 2022-09-29 (TH International's F-1 "
                           "filed 2022-10-13), when the volume rose from 55k to 175k shares (closes 39.95 and 36.45 "
                           "either side)"),
    ("CO", "2009-11-19", "Global Cord Blood (China Cord Blood Corporation in its 20-F filed 2010-07-16): Pantheon "
                         "China Acquisition Corp., a blank-check shell quoted on the OTC Bulletin Board as PCQC, "
                         "closed the business combination 2009-06-30 (the shell company report filed 2009-07-07), the "
                         "ordinary shares were quoted there from 2009-07-01 (as CNDZF by its prospectus supplement "
                         "dated 2010-11-04), and CO was listed on the NYSE on 2009-11-19 (the 20-F of 2010-07-16), "
                         "when the volume rose from 1,400 to 1,442,151 shares (closes 12.72 and 5.93 either side, "
                         "after an offering at US$6.05 in the prospectus dated 2009-11-18)"),
    ("DMS", "2020-07-16", "Digital Media Solutions: Leo Holdings Corp. (NYSE: LHC), a blank-check shell, closed the "
                          "business combination 2020-07-15 (Digital Media Solutions' 8-K12B/A filed 2020-07-20), its "
                          "8-K12B filed 2020-07-16 said Digital Media Solutions' stock would be listed on the NYSE as "
                          "DMS, and NYSE's Form 25 filed 2020-07-17 says Leo's units were suspended from trading on "
                          "2020-07-16; the bars don't pin the day (closes 146.40 and 139.58 either side)"),
    ("HYMC", "2020-06-01", "Hycroft Mining Holding: Mudrick Capital Acquisition (Nasdaq: MUDS), a blank-check shell, "
                           "completed the business combination 2020-05-29 (8-K12B filed 2020-06-04), and the 10-K for "
                           "2021 (filed 2022-03-31) says HYMC began trading on the Nasdaq Capital Market on "
                           "2020-06-01 (the 10-K for 2020 gives 2020-05-30, a Saturday); the bars, which carry the "
                           "1-for-10 reverse split of 2023 back (8-K filed 2023-11-09), close 126.50 on 4,400 shares "
                           "and 115.00 on 2,290 either side, so they don't pin the day"),
)
# the line starts whose price lookback starts on the first own day (LINE_START_RULE_V4)
LOOKBACK_CLIP_V4 = ("1972.HK", "145990.KS", "HUSQ-B.ST", "HUSQ-A.ST", "HLM.JO", "AIP.JO", "6888.KL", "VOD.JO", "CALY",
                    "GETY", "CTOS", "GB", "FSR", "SDA", "MVST", "ECX", "GRND", "CNCK", "ARKO", "BTDR", "BWMX", "DM",
                    "ENSC", "EVEX", "GRNT", "GTI", "HHRS", "IGIC", "INDI", "LTRY", "LVRO", "NKLA", "OABI", "PERF",
                    "SPCE", "THCH", "CO", "DMS", "HYMC", "LUMI.ST", "AU", "TTE", "TEVA", "JHX", "AZN")
LINE_ENDS_V4 = LINE_ENDS_V3 + (
    ("BCE-PY.TO", "2025-09-30", "BCE's common price series through 2025, on the keep list: in 2026 its bars print a "
                                "preferred's price (21.09 on 800 shares on 2026-07-03, when BCE.TO closed 30.37), and "
                                "BCE.TO has bars only in 2026, so a screen on 2025-10-01, whose quarter exits in 2026, "
                                "leaves it out"),
)
LINE_START_RULE_V4 = LINE_START_RULE + (
    "; its earlier bars may also be another instrument's (receipts before a direct listing) or a blank-check shell's, "
    "and a merged company's first own day is then its first trading day under its new ticker; a line in "
    "lookback_clip, whose earlier bars are a blank-check shell's, another company's or a fund's still trading under "
    "its own ticker, or depositary receipts', also has a price lookback cut at its first own day")
LINE_END_RULE_V4 = LINE_END_RULE + (
    "; a line also ends when its later bars are another instrument's (BCE-PY.TO): its last own day is then the day "
    "before the last quarter ahead of those bars begins, so no quarterly book exits on them")
ORDINARY_RULES_V4 = {
    "rule": ORDINARY_RULES_V3["rule"].replace("the Ibovespa no BDRs;", (
        "the Ibovespa no BDRs, the Nikkei 225 no REITs (the Nikkei Stock Average Index Guidebook, 2026-10-01, section "
        "2(1), excludes non-ordinary shares such as ETFs and REITs);")),
    # ur-3's reasons with the longer hand list, then jpx_reit ahead of name_term
    "order": {**{k: v for k, v in ORDINARY_RULES_V3["order"].items() if k != "name_term"},
              "known": "NON_ORDINARY_KNOWN_V4, the hand list below",
              "jpx_reit": "JPX line whose profile industry starts with REIT",
              "name_term": ORDINARY_RULES_V3["order"]["name_term"]},
    "kept": ORDINARY_RULES_V3["kept"].replace(
        "REITs and their units, ", "REITs and their units outside Japan, ").replace(
        "the Swedish ser. B lines)", "the Swedish ser. B lines; not the Swedish fixed-dividend D shares or preference "
                                     "lines, which the known list removes)"),
    "known": [{"symbol": s, "kind": k, "evidence": e} for s, k, e in NON_ORDINARY_KNOWN_V4],
    "keep": ORDINARY_RULES_V2["keep"],
}
UNIVERSE_RULES_V4 = {**UNIVERSE_RULES_V3, "version": "ur-4", "ordinary": ORDINARY_RULES_V4,
                     "known": NON_ORDINARY_KNOWN_V4, "line_starts": LINE_STARTS_V4, "line_ends": LINE_ENDS_V4,
                     "jpx_reit": True, "lookback_clip": LOOKBACK_CLIP_V4, "line_start_rule": LINE_START_RULE_V4,
                     "line_end_rule": LINE_END_RULE_V4}

# Universe rules ur-5, opt-in through cfg: ur-4 with more hand-list lines. ur-4 stays as its results files ran it.
NON_ORDINARY_KNOWN_V5 = NON_ORDINARY_KNOWN_V4 + (
    # old tickers whose new line holds bars no other line holds, so the new line keeps its whole history
    ("HFC", "renamed line", "HollyFrontier's line, on its ISIN US4361061082: DINO (HF Sinclair) carries the same closes "
                            "(2,686 of 2,693 shared days) from 2011-07 and bars of its own from 1970-12, and HFC's "
                            "last bar is 2022-03-14"),
    ("MLHR", "renamed line", "Herman Miller's line, with no ISIN: MLKN (MillerKnoll) carries the same closes (4,499 of "
                             "4,568 shared days) from 2003-09 and bars of its own from 1972-04, and MLHR's last bar is "
                             "2021-10-29"),
    # business development companies the profile doesn't flag isFund, as MAIN and GBDC
    ("OBDE", "fund", "Blue Owl Capital Corporation III, which elected to be regulated as a business development "
                     "company under the Investment Company Act of 1940 (its Form 10-K for 2023, filed 2024-02-21), "
                     "whose profile has no description, reads Asset Management and doesn't flag isFund"),
    ("MFIC", "fund", "MidCap Financial Investment Corporation, which its profile calls a business development company, "
                     "and doesn't flag isFund"),
    # a preference line whose profile carries the company's name, no ISIN and the ordinary line's fiscal-year rows
    ("BD15.L", "preferred", "Tate & Lyle's 6.5% cumulative preference shares of 1 pound (2,394,000 in issue, the listing "
                            "cancelled on 2022-10-04): the profile reads 'Tate & Lyle plc' with no ISIN, not actively "
                            "trading; its FY dividend yield, dividend per share, payout, currency, cap, ROE and "
                            "dividends paid equal TATE.L's on all 41 ratios and metrics rows (FY1985 to FY2026) and "
                            "30 cash-flow rows, and it has no bar in any July 1 to 12 window from 2000 to 2026"),
    # notes lines whose profile name writes notes as NT or SNT, misspells debentures, gives a coupon alone or has no
    # debt term at all, which NAME_TERMS doesn't match
    ("AJXA", "notes", "Great Ajax notes: the profile name 'Great Ajax Corp. 7.25 CV SR NT 24' (a 7.25 coupon, convertible "
                      "senior notes, 2024), ISIN US38983D4097, on the common AJX's CIK; closes 23.05 to 26.33 in its "
                      "July windows from 2017 to 2023"),
    ("CTBB", "notes", "Qwest notes: the profile name 'Qwest Corp. NT', ISIN US74913G8814, on a CIK whose other lines are "
                      "Qwest notes (CTDD 'Qwest Corp. 6.75% NT 57', CTU 'Qwest Corp. NT 7% 25', CTGG and CTHH "
                      "'Senior Notes due 2051' and '2052') and no common; closes 9.72 to 25.50 in its July windows "
                      "from 2017 to 2025"),
    ("GBLIL", "notes", "Global Indemnity notes: the profile name 'Global Indemnity Limited SUB NT 47' (subordinated "
                       "notes, 2047), ISIN KYG3933F1393, on the common GBLI's CIK; no bar in any July window"),
    ("GMTA", "notes", "GATX notes: the profile name 'GATX Corporation SR NT 2066' (senior notes, 2066), ISIN "
                      "US3614486088, on the common GATX's CIK; no bar in any July window"),
    ("INBKL", "notes", "First Internet Bancorp notes: the profile name 'First Internet Bancorp SB NT FXD FLG MA' "
                       "(subordinated fixed-to-floating notes), ISIN US3205572007, on the common INBK's CIK; no bar in "
                       "any July window"),
    ("MHLA", "notes", "Maiden Holdings notes: the profile name 'Maiden Holdings, Ltd. 6.625 NT 2046' (a 6.625 coupon, "
                      "notes, 2046), ISIN US5602923022, on the CIK of the common MHLD, its preferred lines MH-PA, "
                      "MH-PC and MH-PD and the notes line MHNC; closes 10.69 to 26.80 in its July windows from 2012 "
                      "to 2026"),
    ("PRH", "notes", "Prudential notes: the profile name 'Prudential Financial, Inc. 5.95' (a coupon alone), ISIN "
                     "US7443208704, on the CIK of the common PRU and its notes lines PFH ('4.125% Junior Subordinated "
                     "Notes due 2060') and PRS; closes 22.32 to 26.23 in its July windows from 2023 to 2026"),
    ("UZA", "notes", "United States Cellular notes: the profile name 'United States Cellular Corporation CALL SR NT 60' "
                     "(senior notes, 2060), ISIN US9116844054, on the CIK of the common USM and its notes lines UZB to "
                     "UZF; closes 24.71 to 25.94 in its July windows from 2017 to 2021"),
    ("UZC", "notes", "United States Cellular notes: the profile name 'United States Cellular Corporation SR NT 64' "
                     "(senior notes, 2064), ISIN US9116846034, on the common USM's CIK; no bar in any July window"),
    ("AOMN", "notes", "Angel Oak Mortgage REIT's 9.500% senior notes due 2029 (its pricing release of 2024-07-18): "
                      "the profile name 'Angel Oak Mortgage REIT, Inc. 9' (a coupon alone), ISIN US03464Y2072, on the "
                      "common AOMR's CIK; closes 25.41 to 25.48 in its July 2026 window"),
    ("TCPA", "notes", "TransCanada PipeLines' 6.250% junior subordinated notes due 2085 (TC Energy's announcement of "
                      "2025-10-09): the profile name 'TransCanada PipeLines Limited 6' (a coupon alone), ISIN "
                      "US8935266812; closes 23.04 to 23.24 in its July 2026 window"),
    ("ENBA", "notes", "Enbridge's 6.375% subordinated notes, Series 2018-B, due 2078 (its 2018 Form 8-A): the "
                      "profile name 'Enbridge Inc. 6.375 SNT18 B 78' (SNT, not NT), with no ISIN, on the common ENB's "
                      "CIK; closes 24.22 to 27.16 in its July windows from 2018 to 2022"),
    ("WALA", "notes", "Western Alliance's subordinated debentures due 2056: the profile name 'Western Alliance "
                      "Bancorporation SUB DEBENTURS 56' misspells debentures, ISIN US9576382082, on the common WAL's "
                      "CIK, and its 25 FY yield and dividend-per-share rows equal WAL's; closes 25.08 to 26.29 in its "
                      "July windows from 2016 to 2021"),
    ("MHNC", "notes", "Maiden Holdings North America's 7.75% senior notes due 2043, which Maiden Holdings guarantees "
                      "(its Form 8-K of 2013-11): the profile name 'Maiden Holdings North America, Ltd.' has no debt "
                      "term, ISIN US56029Q4082, on the CIK of the common MHLD; closes 11.63 to 27.15 in its July "
                      "windows from 2014 to 2026"),
    ("PFLA", "notes", "PennantPark Floating Rate Capital's 7.375% notes due 2031, priced 2026-05-27 to list as PFLA: "
                      "the profile name 'PennantPark Floating Rate Capital Ltd.' has no debt term, ISIN US70806A2050, "
                      "the second on the common PFLT's CIK; closes 25.23 to 25.73 in its July 2026 window"),
    # bank capital notes under the bank's name, as ur-4 lists AN3PH.AX and AN3PJ.AX
    ("AN3PG.AX", "notes", "ANZ Capital Notes 4, redeemed at the 100 face value in March 2024 (ANZ's release of "
                          "2024-03-20): the profile names it 'Australia and New Zealand Banking Group Ltd', not "
                          "actively trading, with the share's ISIN AU000000ANZ3; closes 101.95 to 108.94 in its July "
                          "windows from 2017 to 2023"),
    ("AN3PL.AX", "notes", "ANZ Capital Notes 9, issued at a 100 face value in March 2024 (ANZ's release of "
                          "2024-03-20): the profile names it 'Australia and New Zealand Banking Group Ltd', ISIN "
                          "AU0000321788"),
    ("WBCPL.AX", "notes", "Westpac Capital Notes 9, issued at a 100 face value on 2022-07-20 (Westpac's offer of June "
                          "2022): the profile names it 'Westpac Banking Corporation', ISIN AU0000229452, and its 38 FY "
                          "rows equal WBC.AX's; closes 102.10 to 105.68 in its July windows from 2023 to 2026"),
    # preference shares under the issuer's plain name or a ZDP label, which the name terms don't match
    ("PDPA", "preferred", "Pearl Diver Credit Company's 8.00% Series A term preferred stock due 2029 (its Form 8-K "
                          "cover page): the profile name 'Pearl Diver Credit Company Inc.' has no preferred term, ISIN "
                          "US70476Q2093, on the CIK of PDCC, which the profile flags as a fund, and its 3 FY yield "
                          "rows equal PDCC's; closes 25.05 to 25.25 in its July windows of 2025 and 2026"),
    ("ASIZ.L", "preferred", "Aberforth Split Level Income Trust's zero dividend preference shares due 2024: the profile "
                            "name 'Aberforth Split Level Income ZDP 2024', ISIN GB00BYPBD519, beside the trust's own "
                            "line ASIT.L, which the profile flags as a fund; closes 101.5 to 119.5 in its July windows "
                            "from 2017 to 2023"),
)
LINE_STARTS_V5 = LINE_STARTS_V4
LINE_ENDS_V5 = LINE_ENDS_V4
ORDINARY_RULES_V5 = {**ORDINARY_RULES_V4,
                     "order": {**ORDINARY_RULES_V4["order"], "known": "NON_ORDINARY_KNOWN_V5, the hand list below"},
                     "known": [{"symbol": s, "kind": k, "evidence": e} for s, k, e in NON_ORDINARY_KNOWN_V5]}
UNIVERSE_RULES_V5 = {**UNIVERSE_RULES_V4, "version": "ur-5", "ordinary": ORDINARY_RULES_V5,
                     "known": NON_ORDINARY_KNOWN_V5, "line_starts": LINE_STARTS_V5, "line_ends": LINE_ENDS_V5}

# Universe rules ur-6, opt-in through cfg: ur-5 with every kept US line found by the par scan or the CIK scan that
# carries a positive fiscal-year yield and isn't the ordinary share. ur-5 stays as its results files ran it. Each ISIN
# below is the profile's, and the CUSIP inside it is the one the line's filings print unless the entry says otherwise.
NON_ORDINARY_KNOWN_V6 = NON_ORDINARY_KNOWN_V5 + (
    # the par scan: every July close between 15 and 30 and within 1.3 times of the others, on a CIK another line
    # shares; each under its issuer's plain name, so no name term matches
    ("AAIN", "notes", "Arlington Asset Investment's 6.000% senior notes due 2026 (its pricing term sheet of "
                      "2021-07-08): the profile name 'Arlington Asset Investment Corp', ISIN US0413568090, on the "
                      "common AAIC's CIK; closes 23.61 to 24.54 in its July windows of 2022 and 2023"),
    ("APOS", "notes", "Apollo Global Management's 7.625% fixed-rate resettable junior subordinated notes due 2053 "
                      "(its pricing term sheet of 2023-08-16): the profile name 'Apollo Global Management, Inc.', "
                      "ISIN US03769M2052, on the common APO's CIK; closes 25.49 to 26.86 in its July windows from "
                      "2024 to 2026"),
    ("CIMN", "notes", "Chimera Investment's 9.000% senior notes due 2029 (its pricing term sheet of 2024-05-15): the "
                      "profile name 'Chimera Investment Corporation', ISIN US16934Q8859, on the common CIM's CIK; "
                      "closes 25.26 to 25.50 in its July 2026 window"),
    ("DCBG", "notes", "Dime's 9.000% fixed-to-floating subordinated notes due 2034, on the NYSE from April 2026 (its "
                      "Form 8-A of 2026-03-17), the same notes and ISIN US25432X3008 as DCOMG: the profile name "
                      "'Dime Commercial Bancshares, Inc.', on the common DCOM's CIK; closes 26.06 to 26.67 in its "
                      "July 2026 window"),
    ("DCOMG", "notes", "Dime Community Bancshares' 9.000% fixed-to-floating subordinated notes due 2034, on Nasdaq "
                       "until 2026-04-06 (its term sheet of 2024-06-26): the profile name 'Dime Community "
                       "Bancshares, Inc.', ISIN US25432X3008, on the common DCOM's CIK; closes 25.30 to 26.95 in its "
                       "July windows of 2024 and 2025"),
    ("ECCB", "preferred", "Eagle Point Credit's 7.75% Series B term preferred stock due 2026, redeemed on "
                          "2022-02-28 (its pricing release of 2016-10-06): the profile name 'Eagle Point Credit "
                          "Company Inc.', ISIN US2698093075, on the common ECC's CIK; closes 23.96 to 26.98 in its "
                          "July windows from 2017 to 2021"),
    ("ECCF", "preferred", "Eagle Point Credit's 8.00% Series F term preferred stock due 2029, redeemed on "
                          "2026-01-30 (its pricing term sheet of 2024-01-12): the profile name 'Eagle Point Credit "
                          "Company Inc.', ISIN US2698098777, on the common ECC's CIK; closes 24.75 to 25.10 in its "
                          "July windows of 2024 and 2025"),
    ("ECCW", "notes", "Eagle Point Credit's 6.75% notes due 2031, redeemed on 2026-05-08 (its pricing term sheet of "
                      "2021-03-19): the profile name 'Eagle Point Credit Company Inc.', ISIN US2698096045, on the "
                      "common ECC's CIK; closes 22.96 to 26.05 in its July windows from 2021 to 2025"),
    ("EICB", "preferred", "Eagle Point Income's 7.75% Series B term preferred stock due 2028, redeemed on "
                          "2025-12-29 (its pricing term sheet of 2023-07-21): the profile name 'Eagle Point Income "
                          "Company Inc.', ISIN US2698173000, on the common EIC's CIK; closes 24.74 to 25.14 in its "
                          "July windows of 2024 and 2025"),
    ("EICC", "preferred", "Eagle Point Income's 8.00% Series C term preferred stock due 2029, redeemed on "
                          "2026-04-06 (its pricing term sheet of 2024-03-28): the profile name 'Eagle Point Income "
                          "Company Inc.', ISIN US2698174099, on the common EIC's CIK; closes 24.93 to 25.22 in its "
                          "July windows of 2024 and 2025"),
    ("FCRW", "notes", "First Eagle Alternative Capital BDC's 6.125% notes due 2023, listed as TCRW in 2018, FCRW "
                      "from 2020-08-03 and redeemed on 2021-12-22 (its name-change release, filed 2020-07-24): the "
                      "profile name 'First Eagle Alternative Capital', with no ISIN (its filings give CUSIPs "
                      "26943BAA8 and 26943B209), on the common FCRD's CIK; closes 25.70 to 26.54 in its July 2021 "
                      "window"),
    ("FCRX", "notes", "First Eagle Alternative Capital BDC's 5.00% notes due 2026, which Crescent Capital BDC "
                      "assumed in its 2023 merger and repaid on 2026-05-22 (its pricing term sheet of 2021-05-18): "
                      "the profile name 'Crescent Capital BDC, Inc.', ISIN US2256552082 (the term sheet's CUSIP is "
                      "26943B407), on the common FCRD's CIK; closes 22.90 to 25.58 in its July windows from 2021 to "
                      "2025"),
    ("FGN", "notes", "F&G Annuities & Life's 7.950% senior notes due 2053 (its prospectus of 2023-11-30): the profile "
                     "name 'F&G Annuities & Life, Inc.', ISIN US30190A2033, on the common FG's CIK; closes 24.42 to "
                     "26.35 in its July windows from 2024 to 2026"),
    ("GAINI", "notes", "Gladstone Investment's 7.875% notes due 2030 (its pricing term sheet of 2024-12-11): the "
                       "profile name 'Gladstone Investment Corporation', ISIN US3765468679, on the common GAIN's "
                       "CIK; closes 25.39 to 25.65 in its July windows of 2025 and 2026"),
    ("GLADL", "notes", "Gladstone Capital's 5.375% notes due 2024, redeemed on 2021-11-01 (its pricing term sheet of "
                       "2019-10-08): the profile name 'Gladstone Capital Corporation', ISIN US3765357047, on the "
                       "common GLAD's CIK; closes 23.75 to 25.71 in its July windows of 2020 and 2021"),
    ("HTFB", "notes", "Horizon Technology Finance's 4.875% notes due 2026, redeemed on 2026-01-28 (its pricing "
                      "release of 2021-03-23): the profile name 'Horizon Technology Finance Corporation', ISIN "
                      "US44045A4094, on the common HRZN's CIK; closes 23.35 to 26.00 in its July windows from 2021 "
                      "to 2025"),
    ("HTFC", "notes", "Horizon Technology Finance's 6.25% notes due 2027 (its pricing term sheet of 2022-06-08): the "
                      "profile name 'Horizon Technology Finance Corp', ISIN US44045A5083, on the common HRZN's CIK; "
                      "closes 23.76 to 25.15 in its July windows from 2022 to 2026"),
    ("MBINL", "preferred", "Merchants Bancorp's depositary shares, each 1/40th of a 7.625% Series E non-cumulative "
                           "perpetual preferred share (its term sheet of 2024-11-18): the profile name 'Merchants "
                           "Bancorp', ISIN US58844R8503, on the common MBIN's CIK; closes 23.07 to 24.92 in its July "
                           "windows of 2025 and 2026"),
    ("MGRE", "notes", "Affiliated Managers Group's 6.750% junior subordinated notes due 2064 (its Form 8-K of "
                      "2024-05-06): the profile name 'Affiliated Managers Group, Inc.', ISIN US0082528276, on the CIK "
                      "of the common AMG and the notes lines MGR, MGRB and MGRD; closes 22.76 to 25.79 in its July "
                      "windows from 2024 to 2026"),
    ("NEWTH", "notes", "NewtekOne's 8.625% fixed rate senior notes due 2029 (its pricing term sheet of 2024-09-09): "
                       "the profile name 'NewtekOne, Inc.', ISIN US6525268727, on the common NEWT's CIK; closes 24.90 "
                       "to 25.49 in its July windows of 2025 and 2026"),
    ("NYMTG", "notes", "New York Mortgage Trust's 9.125% senior notes due 2030, ADAMG since the company became "
                       "Adamas Trust on 2025-09-03 (its pricing term sheet of 2025-01-08): the profile name 'New York "
                       "Mortgage Trust, Inc.', ISIN US6496048249, on the common NYMT's CIK; closes 23.99 to 24.27 in "
                       "its July 2025 window"),
    ("NYMTI", "notes", "New York Mortgage Trust's 9.125% senior notes due 2029, ADAMI since the company became "
                       "Adamas Trust on 2025-09-03 (its pricing term sheet of 2024-06-25): the profile name 'New York "
                       "Mortgage Trust, Inc.', ISIN US6496048322, on the common NYMT's CIK; closes 24.27 to 25.09 in "
                       "its July windows of 2024 and 2025"),
    ("PMTU", "notes", "PennyMac Mortgage Investment Trust's 8.50% senior notes due 2028 (its pricing term sheet of "
                      "2023-09-18): the profile name 'PennyMac Mortgage Investment Trust', ISIN US70931T6082, on the "
                      "common PMT's CIK; closes 25.20 to 25.74 in its July windows from 2024 to 2026"),
    ("PNNTG", "notes", "PennantPark Investment's 5.50% notes due 2024, redeemed on 2021-11-13 (its pricing term "
                       "sheet of 2019-09-25): the profile name 'PennantPark Investment Corporat', on the common "
                       "PNNT's CIK, with ISIN US708062AC82, which belongs to PennantPark's unlisted 4.50% notes due "
                       "2026 (the term sheet gives US7080624015); closes 21.59 to 25.61 in its July windows of 2020 "
                       "and 2021"),
    ("RWTQ", "notes", "Redwood Trust's 9.500% senior notes due 2030 (its pricing term sheet of 2025-11-17): the "
                      "profile name 'Redwood Trust, Inc.', ISIN US7580758578, on the common RWT's CIK; closes 24.45 "
                      "to 24.75 in its July 2026 window"),
    ("SAY", "notes", "Saratoga Investment's 8.125% notes due 2027 (its pricing term sheet of 2022-12-05): the "
                     "profile name 'Saratoga Investment Corp.', ISIN US80349A8779, on the common SAR's CIK; closes "
                     "24.97 to 25.47 in its July windows from 2023 to 2026"),
    # the CIK scan: a kept line with a positive-yield FY row on a CIK another kept line with one shares, under
    # another ISIN, read by its name and source
    ("AIW", "notes", "Arlington Asset Investment's 6.625% senior notes due 2023, redeemed on 2021-08-06 (its "
                     "prospectus supplement of 2013-04-24): the profile name 'Arlington Asset Investment Corp.', ISIN "
                     "US0413563042, on the common AAIC's CIK; no bar in any July window"),
    ("PMTW", "notes", "PennyMac Mortgage Investment Trust's 9.00% senior notes due 2030 (its pricing term sheet of "
                      "2025-06-03): the profile name 'PennyMac Mortgage Investment Trust', ISIN US70931T8062, on the "
                      "common PMT's CIK; no bar in any July window"),
    ("BWNB", "notes", "Babcock & Wilcox's 6.50% senior notes due 2026, redeemed on 2026-08-13 (its term sheet of "
                      "2021-12-09): the profile name 'Babcock & Wilcox Enterprises, I', ISIN US05614L5066, on the "
                      "common BW's CIK; closes 15.95 to 25.02 in its July windows from 2022 to 2026"),
    ("BWSN", "notes", "Babcock & Wilcox's 8.125% senior notes due 2026, redeemed on 2025-12-05 (its term sheet of "
                      "2021-02-10): the profile name 'Babcock & Wilcox Enterprises, I', ISIN US05614L3087, on the "
                      "common BW's CIK; closes 19.76 to 25.89 in its July windows from 2021 to 2025"),
    ("CCZ", "notes", "Comcast Holdings' 2.0% exchangeable subordinated debentures due 2029, the ZONES issued in 1999 "
                     "(Comcast's Form 10-K for 2025, its securities table): the profile name 'Comcast Holdings "
                     "Corp.', ISIN US2003005079 (a holder's 13F prints its CUSIP; Comcast's filings don't), on the "
                     "common CMCSA's CIK; closes 19.25 to 117.00 in its July windows from 2000 to 2026"),
    ("FITBM", "preferred", "Fifth Third's depositary shares, each 1/40th of a 6.875% Series M non-cumulative "
                           "perpetual preferred share, issued for Comerica's at the merger on 2026-02-01 (its Form "
                           "8-K of 2026-02-10, its securities table): the profile name 'Fifth Third Bancorp', ISIN "
                           "US3167738372, which FITB-PM shares, on the common FITB's CIK; no bar in any July window"),
    ("RBCP", "preferred", "RBC Bearings' 5.00% Series A mandatory convertible preferred stock, ROLLP until 2022 and "
                          "converted on 2024-10-15 (its Form 8-K of 2022-09-14): the profile name 'RBC Bearings "
                          "Incorporated', ISIN US75524B2034, on the common RBC's CIK; closes 94.75 to 130.45 in its "
                          "July windows from 2022 to 2024"),
    ("RCB", "notes", "Ready Capital's 6.20% senior notes due 2026, redeemed on 2026-04-22 (its reopening term sheet "
                     "of 2019-11-25): the profile name 'Ready Capital Corporation', ISIN US75574U4085, on the common "
                     "RC's CIK; closes 18.64 to 26.75 in its July windows from 2020 to 2025"),
    ("STRK", "preferred", "Strategy's 8.00% Series A perpetual strike preferred stock (its pricing term sheet of "
                          "2025-01-31): the profile name 'Strategy Inc', ISIN US5949728878, on the common MSTR's CIK; "
                          "closes 60.39 to 125.75 in its July windows of 2025 and 2026"),
    ("STRD", "preferred", "Strategy's 10.00% Series A perpetual stride preferred stock (its pricing term sheet of "
                          "2025-06-06): the profile name 'Strategy Inc', ISIN US5949728613, on the common MSTR's CIK; "
                          "closes 60.27 to 95.25 in its July windows of 2025 and 2026"),
    ("CHKEL", "warrant", "Chesapeake Energy's class C warrants, issued on its emergence on 2021-02-09, EXEEL from "
                         "2024-10-01 and expired on 2026-02-09 (its Form 8-K of 2021-02-12, its securities table): "
                         "the profile name 'Chesapeake Energy Corporation', ISIN US1651671802, on the CIK of the "
                         "common CHK, now EXE; closes 21.90 to 67.05 in its July windows from 2021 to 2024"),
    ("KKRS", "notes", "KKR Group Finance Co. IX's 4.625% subordinated notes due 2061, which KKR & Co. guarantees (its "
                      "Form 8-K of 2021-05-04, its securities table): the profile name 'KKR Group Finance Co. IX LLC "
                      "4.' (a coupon cut short), ISIN US48253M1045, on the common KKR's CIK; closes 16.20 to 26.01 in "
                      "its July windows from 2021 to 2026"),
    ("IFFT", "units", "International Flavors & Fragrances' 6.00% tangible equity units, ended on 2021-09-15 (its "
                      "pricing term sheet of 2018-09-13, CUSIP 459506309): the profile name 'International Flavors & "
                      "Fragrances Inc.', with no ISIN, on the common IFF's CIK; closes 44.48 to 54.01 in its July "
                      "windows from 2019 to 2021"),
    ("SWT", "units", "Stanley Black & Decker's equity units, settled into common on 2022-11-15 (its term sheet of "
                     "2019-11-08): the profile name 'Stanley Black & Decker Inc', ISIN US8545028461, on the common "
                     "SWK's CIK; closes 69.24 to 123.11 in its July windows from 2020 to 2022"),
    ("APE", "preferred", "AMC's preferred equity units, depositary shares each 1/100th of a Series A convertible "
                         "participating preferred share, paid as a dividend in August 2022 and converted into common "
                         "on 2023-08-24 (its Form 10-K for 2022, its securities table): the profile name 'AMC "
                         "Entertainment Holdings, Inc.', with no ISIN (a holder's Schedule 13G of 2022-09-01 prints "
                         "CUSIP 00165C203), on the common AMC's CIK; closes 1.73 to 1.97 in its July 2023 window"),
    ("TDA", "notes", "Telephone and Data Systems' 5.875% senior notes due 2061, redeemed in October 2021 (its pricing "
                     "term sheet of 2012-11-26; the ticker was its 7.60% notes due 2041 until 2011): the profile "
                     "name 'Telephone and Data Systems, Inc.', ISIN US8794337951, on the common TDS's CIK; no bar in "
                     "any July window"),
    ("HTIA", "preferred", "Healthcare Trust's 7.375% Series A cumulative redeemable perpetual preferred stock (its "
                          "pricing term sheet of 2019-12-06), NHPAP since the company became National Healthcare "
                          "Properties: the profile name 'Healthcare Trust, Inc.', ISIN US42226B2043, which NHPAP "
                          "shares, on the common NHP's CIK; closes 14.26 to 25.70 in its July windows from 2020 to "
                          "2024"),
)
LINE_STARTS_V6 = LINE_STARTS_V5
LINE_ENDS_V6 = LINE_ENDS_V5
ORDINARY_RULES_V6 = {**ORDINARY_RULES_V5,
                     "order": {**ORDINARY_RULES_V5["order"], "known": "NON_ORDINARY_KNOWN_V6, the hand list below"},
                     "known": [{"symbol": s, "kind": k, "evidence": e} for s, k, e in NON_ORDINARY_KNOWN_V6]}
UNIVERSE_RULES_V6 = {**UNIVERSE_RULES_V5, "version": "ur-6", "ordinary": ORDINARY_RULES_V6,
                     "known": NON_ORDINARY_KNOWN_V6, "line_starts": LINE_STARTS_V6, "line_ends": LINE_ENDS_V6}

# Screen rules sr-1, the live screens' rule: METHODOLOGY.md, Universe Rules. Its own hand-list lines: seven the
# live lists held (closes from 2026-10-15 to 2026-12-11), then fifteen METHODOLOGY.md and DATA_QUALITY_ISSUES.md
# document (closes from 2026-10-12 to 2026-12-18, or over the 60 days to the line's last bar), then WHLRD, found
# beside WHLRL (closes from 2026-10-12 to 2026-12-18):
SCREEN_FINDS_SR1 = (
    ("AGNCL", "preferred", "AGNC Investment's preferred under the issuer's plain name, its own ISIN on AGNC's CIK, "
                           "listed 2022-09-09: closes 22.79 to 25.07 against AGNC's 7.63 to 8.95"),
    ("HBANL", "preferred", "Huntington Bancshares' preferred under the issuer's plain name, its own ISIN on HBAN's CIK, "
                           "listed 2023-02-28: closes 24.25 to 24.93 against HBAN's 12.64 to 16.06"),
    ("BHFAL", "debentures", "Brighthouse Financial's junior subordinated debentures under the issuer's plain name, its "
                            "own ISIN on BHF's CIK: closes 13.92 to 15.58 on a median 29,200 shares a day against "
                            "BHF's 26.84 to 48.70 on 777,044"),
    ("ZIONL", "notes", "Zions Bancorporation's 6.95% notes (the profile name ends '- 6.9'), its own ISIN on ZION's CIK: "
                       "no bar in the window, while ZION closes 55.67 to 66.63"),
    ("FGSN", "notes", "F&G Annuities & Life's 7.30% notes (the profile name ends '7.30'), its own ISIN on FG's CIK, "
                      "listed 2025-01-21: a median 40,623 shares a day against FG's 600,700"),
    ("BNH", "notes", "Brookfield Finance's notes under the finance company's name, its own ISIN on BN's CIK, listed "
                     "2020-10-21: closes 13.25 to 14.54 on a median 27,051 shares a day against BN's 36.46 to 43.99 "
                     "on 4,613,855"),
    ("SWH", "second line", "a line on SWK's CIK and financials with no ISIN, flagged isAdr, at its own market cap: "
                           "no bar in the window, while SWK closes 91.19 to 118.33"),
    ("ADAMH", "notes", "Adamas Trust's 9.875% senior notes due 2030 under the issuer's plain name, its own ISIN on "
                       "ADAM's CIK (NYMTH's ISIN, under New York Mortgage Trust's old name): closes 23.30 to 24.97 on "
                       "a median 23,800 shares a day against ADAM's 4.64 to 7.86 on 1,467,559"),
    ("CIMO", "notes", "Chimera Investment's 9.250% senior notes due 2029 under the issuer's plain name, its own ISIN "
                      "on CIM's CIK, listed 2024-08-22: closes 23.73 to 25.15 on a median 12,000 shares a day against "
                      "CIM's 6.33 to 8.76 on 1,655,095"),
    ("CIMP", "notes", "Chimera Investment's 8.875% senior notes due 2030 under the issuer's plain name, its own ISIN "
                      "on CIM's CIK, listed 2025-09-18: closes 22.63 to 24.96 on a median 15,906 shares a day"),
    ("FCRZ", "notes", "First Eagle Alternative Capital BDC's 6.75% notes due 2022, redeemed in June 2021, on FCRD's "
                      "CIK with no ISIN: last bar 2021-06-18, closes 25.22 to 25.59 on a median 2,280 shares a day "
                      "against FCRD's 4.23 to 4.77 on 45,116"),
    ("FITBI", "preferred", "Fifth Third Bancorp's Series I preferred under the issuer's plain name, on FITB's CIK, the "
                           "ISIN FITB-PI trades on: last bar 2026-07-10, closes 25.33 to 25.73 on a median 23,306 "
                           "shares a day against FITB's 47.17 to 57.92 on 6,622,361"),
    ("GAINL", "notes", "Gladstone Investment's notes listed in 2023 (its Series E term preferred held the ticker "
                       "before), its own ISIN on GAIN's CIK: last bar 2025-12-15, closes 25.10 to 26.34 on a median "
                       "4,550 shares a day against GAIN's 13.55 to 14.10 on 119,927"),
    ("NEWTL", "notes", "Newtek Business Services' notes, its own ISIN on NEWT's CIK: last bar 2024-08-01, closes 24.93 "
                       "to 25.27 on a median 3,662 shares a day against NEWT's 12.12 to 14.92 on 156,831"),
    ("NYMTL", "preferred", "New York Mortgage Trust's Series F preferred under the issuer's plain name, on ADAM's CIK, "
                           "the ISIN ADAML trades on: last bar 2025-09-30, closes 21.82 to 22.85 (ADAML's too) on a "
                           "median 4,651 shares a day against NYMT's 6.57 to 7.41 on 602,200"),
    ("PMTV", "notes", "PennyMac Mortgage Investment Trust's 9.00% senior notes due 2030 under the issuer's name, its "
                      "own ISIN on PMT's CIK: closes 23.58 to 24.67 on a median 24,600 shares a day from 2026-11-03 "
                      "against PMT's 6.75 to 8.28 on 2,707,500"),
    ("KTH", "certificate", "CORTS trust certificates on PECO Energy Capital Trust III, on a CIK no other line shares: "
                           "closes 27.65 to 29.00 on a median 617 shares a day"),
    ("NSS", "notes", "NuStar Logistics' subordinated notes due 2043 (the profile name ends 'SB NT FX/FL 43'), its own "
                     "ISIN on NS's CIK: last bar 2024-05-31, closes 25.17 to 25.44 on a median 28,500 shares a day "
                     "against NS's 20.36 to 23.39 on 704,125 to its last bar on 2024-05-02"),
    ("TANNL", "notes", "TravelCenters of America's senior notes (the profile name ends 'SR NT'), on TA's CIK with no "
                       "ISIN: last bar 2023-05-26, closes 24.86 to 25.57 on a median 6,876 shares a day against TA's "
                       "86.00 to 88.36 on 292,635 to its last bar on 2023-05-15"),
    ("DHCNL", "notes", "Diversified Healthcare Trust's notes under the issuer's plain name, its own ISIN on DHC's CIK, "
                       "listed 2020-01-02: closes 17.16 to 20.21 on a median 16,892 shares a day against DHC's 7.02 to "
                       "8.06 on 1,448,540"),
    ("OPINL", "notes", "Office Properties Income Trust's notes under the issuer's plain name, its own ISIN on OPI's "
                       "CIK: last bar 2025-11-03, closes 1.86 to 7.35 on a median 25,700 shares a day against OPI's "
                       "0.037 to 0.88 on 3,201,440"),
    ("WHLRL", "notes", "Wheeler Real Estate Investment Trust's notes under the issuer's plain name, its own ISIN on "
                       "WHLR's CIK: last bar 2026-08-19, closes 78.17 to 80.07 on 8 days, a median 50 shares a day, "
                       "against WHLR's 0.2328 to 3.80 on 786,470"),
    ("WHLRD", "preferred", "Wheeler Real Estate Investment Trust's Series D preferred under the issuer's plain name, "
                           "its own ISIN on WHLR's CIK, listed 2017-07-21: closes 32.00 to 36.23 on a median 4 shares "
                           "a day against WHLR's 0.2359 to 1.54 on 855,266"),
)

# Universe rules ur-7. BCE.TO now has BCE's bars from 1996-04-09. BCE-PY.TO switches between the common's
# price and the preferred's from 2025-11-28. The six Korean lines would read kosdaq_line once they stop trading.
# us_note_name's terms: NT, SNT or DEB after the name's first word, or a name the vendor cut off at " - Senior".
US_NOTE_TERMS_V7 = r"\ss?nts?\d*\b|\sdeb(s|ent\w*)?\b|\s-\ssenior$"
# A coupon ending a name, whole (5.95) or cut short (6. or a lone 6). Blank-check companies number their names too.
US_COUPON_END_V7 = r"\s([4-9]|\d{1,2}[.]\d*)$"
ORDINARY_KNOWN_V7 = tuple(e for e in ORDINARY_KNOWN_V2 if e[0] != "BCE-PY.TO") + tuple(
    (code + ".KS", f"{name} moved from KOSDAQ to KOSPI. On 2026-12-25 {code}.KS trades and {code}.KQ's last bar is "
                   f"{day}")
    for code, name, day in (("022100", "Posco DX", "2024-01-25"), ("030190", "NICE Information Service", "2023-09-01"),
                            ("034230", "Paradise", "2025-03-14"), ("066970", "L&F", "2026-05-27"),
                            ("090460", "BH", "2023-06-19"), ("108320", "LX Semicon", "2025-03-14"))) + (
    ("PFBC", "Preferred Bank's common stock: the bank's own name reads like a preferred's"),)
NON_ORDINARY_KNOWN_V7 = NON_ORDINARY_KNOWN_V6 + (
    # twenty-one lines under the issuer's plain name, a guarantor's for TPGXL and GFZ, on the CIK of the company's main
    # line (closes over the 60 days to 2026-12-28, or to the line's last bar)
    ("METCI", "notes", "Ramaco Resources' 8.250% senior notes due 2030 (its prospectus supplement of July 2025), its "
                       "own ISIN on METC's CIK: closes 24.38 to 24.99 against METC's 5.35 to 7.43"),
    ("NSLRL", "notes", "Neostellar Capital's 6.00% notes due 2026 (its 10-Q for September 2026), on NSLR's CIK, the "
                       "ISIN SSSSL traded on under SuRo Capital's name: closes 24.92 to 25.30 against NSLR's 4.75 to "
                       "6.15"),
    ("OXSQG", "notes", "Oxford Square Capital's 5.50% notes due 2028 (its 10-K for 2022), its own ISIN on OXSQ's "
                       "CIK: closes 23.95 to 24.44 against OXSQ's 0.53 to 0.94"),
    ("OXSQH", "notes", "Oxford Square Capital's 7.75% notes due 2030 (its pricing term sheet of 2025-07-31), its own "
                       "ISIN on OXSQ's CIK: closes 24.26 to 24.90 against OXSQ's 0.53 to 0.94"),
    ("TPGXL", "notes", "TPG Operating Group II's 6.950% junior subordinated notes due 2064 under its guarantor's "
                       "name (the prospectus supplement of February 2024), its own ISIN on TPG's CIK: closes 19.27 "
                       "to 21.24 against TPG's 42.65 to 50.16"),
    ("TRNI", "notes", "Trinity Capital's 7.875% notes due 2029, TRINI on Nasdaq until its move to the NYSE on "
                      "2026-07-27 (its release of that day), on TRIN's CIK, the ISIN TRINI traded on: closes 24.79 "
                      "to 25.28 against TRIN's 15.84 to 18.03"),
    ("BOKFL", "notes", "BOK Financial's 5.375% subordinated notes due 2056, redeemed on 2021-08-23 (its 8-K of "
                       "2021-07-23), its own ISIN on BOKF's CIK: its only bars are the vendor's, dated 2022-01-31 to "
                       "2022-02-09, after the redemption, at 25.19 against BOKF's 98.77 to 116.31"),
    ("CPTAG", "notes", "Capitala Finance's 5.75% convertible notes due 2022 (its 10-K for 2019), on LRFC's CIK with "
                       "no ISIN: last bar 2022-05-27, closes 24.95 to 25.31 against LRFC's 17.72 to 23.05"),
    ("CPTAL", "notes", "Capitala Finance's 6.00% notes due 2022 (its 10-K for 2019), on LRFC's CIK with no ISIN: "
                       "last bar 2022-05-27, closes 24.96 to 25.27 against LRFC's 17.72 to 23.05"),
    ("ELAT", "units", "Elanco Animal Health's 5.00% tangible equity units, a prepaid stock purchase contract and an "
                      "amortizing note each, settled in February 2023 (its prospectus supplement of January 2020), "
                      "its own ISIN on ELAN's CIK: last bar 2023-02-08, closes 18.43 to 21.82 against ELAN's 11.49 "
                      "to 14.58"),
    ("GFZ", "debentures", "AAG Holding's 7.25% senior debentures due 2034, guaranteed by American Financial Group "
                          "(AFG's 10-K for 2008) and redeemed in July 2012 (AFG's prospectus supplement of June 2012); "
                          "QuantumOnline's directory gives the ticker; on AFG's CIK with no ISIN: bars from 2004-01-30 "
                          "to 2012-06-28, closes 25.14 to 25.39 against AFG's 37.77 to 40.25"),
    ("NMFCL", "notes", "New Mountain Finance's 5.75% notes due 2023, NMFX on the NYSE until September 2020 and "
                       "redeemed on 2021-03-08 (its 10-Q for March 2021), its own ISIN on NMFC's CIK: last bar "
                       "2021-03-08, closes 25.21 to 25.75 against NMFC's 11.45 to 12.86"),
    ("RILYH", "notes", "B. Riley Financial's 7.375% senior notes due 2023, redeemed on 2021-09-04 (its 10-K/A for "
                       "2021), its own ISIN on RILY's CIK: last bar 2021-09-03, closes 25.46 to 25.94 against RILY's "
                       "60.40 to 76.59"),
    ("TCBIL", "notes", "Texas Capital Bancshares' 6.50% subordinated notes due 2042, redeemed on 2021-06-21 (its "
                       "prospectus supplement of September 2012), its own ISIN on TCBI's CIK: last bar 2021-06-21, "
                       "closes 24.97 to 25.66 against TCBI's 62.35 to 70.59"),
    ("TPVY", "notes", "TriplePoint Venture Growth's 5.75% notes due 2022, redeemed on 2021-04-05 (its 8-K of "
                      "2021-03-05), its own ISIN on TPVG's CIK: last bar 2021-04-01, closes 25.24 to 25.49 against "
                      "TPVG's 13.69 to 15.13"),
    ("PFXNL", "notes", "PhenixFIN's 6.125% notes due 2023, redeemed on 2023-01-17 (its 10-K for 2023), on PFX's CIK "
                       "with no ISIN: last bar 2023-01-13, closes 24.94 to 25.35 against PFX's 31.05 to 35.46"),
    ("AEFC", "notes", "Aegon Funding Company's 5.10% subordinated notes due 2049, guaranteed by Aegon (its prospectus "
                      "supplement of October 2019), its own ISIN on AEG's CIK: closes 17.00 to 18.14 against AEG's "
                      "7.84 to 8.74"),
    ("BEPJ", "notes", "Brookfield BRP Holdings (Canada)'s 7.250% perpetual subordinated notes, guaranteed by "
                      "Brookfield Renewable Partners (its Form 8-A of March 2024), its own ISIN on BEP's CIK: closes "
                      "20.25 to 22.34 against BEP's 28.65 to 36.46"),
    ("BIPI", "notes", "BIP Bermuda Holdings I's 5.125% perpetual subordinated notes, guaranteed by Brookfield "
                      "Infrastructure Partners (the prospectus supplement of January 2022), its own ISIN on BIP's CIK: "
                      "closes 14.52 to 15.65 against BIP's 37.32 to 51.24"),
    ("BIPJ", "notes", "Brookfield Infrastructure Finance's 7.250% subordinated notes due 2084, guaranteed by "
                      "Brookfield Infrastructure Partners (the prospectus supplement of May 2024), its own ISIN on "
                      "BIP's CIK: closes 19.42 to 22.93 against BIP's 37.32 to 51.24"),
    ("SPME", "preferred", "Sound Point Meridian Capital's 7.875% Series B preferred due 2030 (its pricing release of "
                          "July 2025), its own ISIN on SPMC's CIK: closes 24.06 to 24.75 against SPMC's 5.50 to 7.08"),
    ("BNY", "reused ticker", "A BlackRock New York municipal fund's bars near $10 run to 2026-02-09 and its rows "
                             "to July 2025. Bank of New York Mellon's first row is FY2025's and its first bar "
                             "2026-05-21. BK holds the bank to 2026-06-25."),
) + SCREEN_FINDS_SR1
LINE_STARTS_V7 = LINE_STARTS_V6 + (
    ("1186.HK", "2008-03-13", "China Railway Construction listed on 2008-03-13. The bars to 2007-03-20 are another "
                              "line's, at 19.60 on about 10 shares a day."),
    ("3636.HK", "2026-01-09", "Jinxun Resource listed on 2026-01-09. The bars to 2023-11-06 are another company's."),
    ("MIND.L", "2018-06-28", "Mind Gym listed on 2018-06-28. Another line's bars to 2017-06-08 have no volume."),
    ("B", "2024-03-15", "The bars are Barrick's throughout. The rows to FY2020 are Barnes Group's, and those to "
                        "FY2023 carry its filing dates. Barrick filed FY2023, its third year of its own and the most "
                        "a topic reads, on 2024-03-15."),
    ("TEN", "2024-07-01", "Tsakos changed its NYSE ticker from TNP to TEN on 2024-07-01, and TNP holds it before, with "
                          "its own rows. TEN has the same bars, but its rows to FY2015 are Tenneco's and those of "
                          "FY2016, FY2017 and FY2020 carry Tenneco's share counts."),
    ("GOLD", "2025-12-08", "Gold.com's first bar is 2025-12-08. The bars to 2025-07-10 and their dividends "
                           "are Barrick's."),
)
LINE_ENDS_V7 = tuple(e for e in LINE_ENDS_V6 if e[0] != "BCE-PY.TO") + (
    ("PARA", "2025-08-08", "Paramount's last bar is 2025-08-08. Parabolic Technologies' bars start 2026-08-11."),
    ("SUPN", "2026-02-25", "2026-02-25 was the day before Indivior's FY2025 row was filed. Supernus "
                           "Pharmaceuticals' bars run to 2026-10-30."),
)
LOOKBACK_CLIP_V7 = UNIVERSE_RULES_V6["lookback_clip"] + ("1186.HK", "3636.HK", "MIND.L", "GOLD")
LINE_END_RULE_V7 = LINE_END_RULE + (
    ". A line also ends at its last bar before another company uses the ticker, or on the day before another "
    "company's fiscal-year row is filed under it.")
ORDINARY_RULES_V7 = {**ORDINARY_RULES_V6,
                     "order": {**{k: ORDINARY_RULES_V6["order"][k] for k in ("fund_flag", "known", "korean_preferred")},
                               "kosdaq_line": "Inactive KSC line with a six-character code and .KS suffix whose code "
                                              "has a KOE line with the .KQ suffix, trading or not",
                               **ORDINARY_RULES_V6["order"], "known": "NON_ORDINARY_KNOWN_V7, the hand list below",
                               "us_note_name": "On NYSE, NASDAQ or AMEX, companyName, trimmed, matches a note term "
                                               f"({US_NOTE_TERMS_V7}, ignoring case) or ends in a coupon "
                                               f"({US_COUPON_END_V7}) when industry is not Shell Companies"},
                     "known": [{"symbol": s, "kind": k, "evidence": e} for s, k, e in NON_ORDINARY_KNOWN_V7],
                     "keep": [{"symbol": s, "evidence": e} for s, e in ORDINARY_KNOWN_V7]}
UNIVERSE_RULES_V7 = {**UNIVERSE_RULES_V6, "version": "ur-7", "ordinary": ORDINARY_RULES_V7,
                     "known": NON_ORDINARY_KNOWN_V7, "keep": ORDINARY_KNOWN_V7, "kosdaq_line": True,
                     "us_note_terms": (US_NOTE_TERMS_V7, US_COUPON_END_V7),
                     "line_starts": LINE_STARTS_V7, "line_ends": LINE_ENDS_V7, "line_end_rule": LINE_END_RULE_V7,
                     "lookback_clip": LOOKBACK_CLIP_V7}

# sr-1's config: ur-6's hand list without its ADR lines, then the finds above.
NON_ORDINARY_KNOWN_SR1 = tuple(e for e in NON_ORDINARY_KNOWN_V6 if e[1] != "ADR") + SCREEN_FINDS_SR1
ORDINARY_RULES_SR1 = {
    "rule": ORDINARY_RULES["rule"].replace("the first reason", "a `keep` line stays whatever a pattern or flag says, "
                                                               "and otherwise the first reason"),
    "order": {**{k: v for k, v in ORDINARY_RULES_V6["order"].items() if k not in ("us_adr", "us_trust_lp", "jpx_reit")},
              "known": "NON_ORDINARY_KNOWN_SR1, the hand list below"},
    "kept": ("US ADRs (isAdr lines and ur-6's four hand-list ADR lines), depositary receipts of ordinary shares "
             "outside NYSE, NASDAQ, AMEX and SAO that the hand list doesn't name, US trusts and LPs, REITs including "
             "J-REITs, Thai NVDRs, share classes, SAO preferred and unit lines of a company with an ordinary line, "
             "and the `keep` lines below"),
    "known": [{"symbol": s, "kind": k, "evidence": e} for s, k, e in NON_ORDINARY_KNOWN_SR1],
    "keep": ORDINARY_RULES_V6["keep"],
}
SCREEN_RULES_V1 = {**UNIVERSE_RULES_V6, "version": "sr-1", "index_rule": False, "ordinary": ORDINARY_RULES_SR1,
                   "known": NON_ORDINARY_KNOWN_SR1}


def screen_ordinary_sql(symbol, day=None, cfg=SCREEN_RULES_V1):
    """A live screen's WHERE term on symbol (a SQL expression): no profile row of the line reads a reason of cfg (sr-1
    by default), and no line end of cfg falls before day (UTC today by default). A line with no profile row stays.
    symbol must name its table (k.symbol): a bare name would bind to the profile row inside the anti-join."""
    if "." not in symbol:
        raise ValueError(f"screen_ordinary_sql needs a table-qualified symbol, not {symbol!r}")
    from datetime import datetime, timezone
    screen_day = (day or datetime.now(timezone.utc).date()).isoformat()
    ended = [s for s, last_day, _ in cfg["line_ends"] if last_day < screen_day]
    sql = (f"NOT EXISTS (SELECT 1 FROM profile _sr WHERE _sr.symbol = {symbol}"
           f" AND ({non_ordinary_sql('_sr', cfg=cfg)}) IS NOT NULL)")
    if ended:
        sql += f" AND {symbol} NOT IN ({_sql_list(ended)})"
    return sql


SCREEN_TRADED_DAYS = 14


def traded_bar_sql(e, day):
    """A WHERE term for a traded bar in stock_eod (alias e) on one of the SCREEN_TRADED_DAYS days ending on day."""
    since = day - timedelta(days=SCREEN_TRADED_DAYS - 1)
    return f"{e}.date >= '{since}' AND {e}.date <= '{day}' AND {e}.volume > 0 AND {e}.adjClose > 0"


def screen_traded_sql(symbol, day=None):
    """A live screen's WHERE term for a line with a traded bar in the window ending on day (UTC today by default).
    symbol must name its outer table (k.symbol). A bare name or _td.symbol would bind inside the subquery."""
    if "." not in symbol or symbol.lower().startswith("_td."):
        raise ValueError(f"screen_traded_sql needs a symbol qualified by an outer table, not {symbol!r}")
    from datetime import datetime, timezone
    day = day or datetime.now(timezone.utc).date()
    return (f"EXISTS (SELECT 1 FROM stock_eod _td WHERE _td.symbol = {symbol}"
            f" AND {traded_bar_sql('_td', day)})")


SCREEN_SHELL_INDUSTRY = "Shell Companies"
SCREEN_PB_BAND = 10.0
SCREEN_PB_SLACK = 1e-9              # keeps a ratio on an edge in decimals that floating point puts a hair outside


def _outer_column(helper, name, own):
    """Keep only column names qualified by an outer table alias."""
    if isinstance(name, str):
        alias, _, column = name.partition(".")
        if alias.isidentifier() and column.isidentifier() and alias.lower() not in own:
            return name
    raise ValueError(f"{helper} needs a column qualified by an outer table, not {name!r}")


def screen_not_shell_sql(symbol):
    """Keep symbols that no profile row identifies as a shell company."""
    symbol = _outer_column("screen_not_shell_sql", symbol, ("_sh",))
    return (f"NOT EXISTS (SELECT 1 FROM profile _sh WHERE _sh.symbol = {symbol}"
            f" AND _sh.industry = '{SCREEN_SHELL_INDUSTRY}')")


def screen_pb_band_sql(symbol, pb, mktcap):
    """Keep stocks whose P/B agrees within a factor of ten with the latest balance sheet.
    Keep them too when the figures cannot be compared."""
    own = ("_pb", "_pc")
    symbol = _outer_column("screen_pb_band_sql", symbol, own)
    pb = _outer_column("screen_pb_band_sql", pb, own)
    mktcap = _outer_column("screen_pb_band_sql", mktcap, own)
    latest = ("SELECT symbol, totalStockholdersEquity AS equity, reportedCurrency AS currency,"
              " ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY dateEpoch DESC NULLS LAST,"
              " CASE WHEN period = 'FY' THEN 0 ELSE 1 END, period, totalStockholdersEquity DESC NULLS LAST,"
              " reportedCurrency) AS rn FROM balance_sheet")
    return (f"NOT EXISTS (SELECT 1 FROM ({latest}) _pb WHERE _pb.symbol = {symbol}"
            f" AND _pb.rn = 1 AND _pb.equity > 0 AND {mktcap} > 0"
            f" AND isfinite(_pb.equity) AND isfinite({mktcap}) AND isfinite({pb}) AND TRIM(_pb.currency) <> ''"
            f" AND EXISTS (SELECT 1 FROM profile _pc WHERE _pc.symbol = {symbol} AND _pc.currency = _pb.currency)"
            f" AND ({pb} * _pb.equity * (1 + {SCREEN_PB_SLACK}) < {mktcap} / {SCREEN_PB_BAND}"
            f" OR {pb} * _pb.equity > {mktcap} * {SCREEN_PB_BAND} * (1 + {SCREEN_PB_SLACK})))")


def _sao_issuer_sql(t):
    """An SAO line's company: ISIN characters 3-6, else the ticker's first four."""
    return (f"(CASE WHEN NULLIF(TRIM({t}.isin), '') IS NOT NULL THEN SUBSTR(UPPER(TRIM({t}.isin)), 3, 4)"
            f" ELSE SUBSTR({t}.symbol, 1, 4) END)")


def _sao_ordinary_sql(t):
    """An SAO line is the ordinary share: ISIN class (characters 9-10) NO, else a ticker class digit 3."""
    return (f"(CASE WHEN NULLIF(TRIM({t}.isin), '') IS NOT NULL THEN SUBSTR(UPPER(TRIM({t}.isin)), 9, 2) = 'NO'"
            f" ELSE regexp_full_match({t}.symbol, '[A-Z0-9]{{4}}3[A-Z]?[.]SA') END)")


def mark_class_twins(con, table="isin_map", universe=None):
    """ur-2's Brazil stand-in: key each SAO line that isn't its company's ordinary share to the ordinary line's
    security (sec_key, flagged class_twin), as check N keys an NVDR, so isin_dedup_sql(twin_key=True) holds one
    line per company: the ordinary line when it has an entry price, else the first priced sibling. `universe`
    (a table of symbols) limits the keyed lines to the leg's kept ones. Adds the twin columns when check N
    hasn't. Returns the number of lines keyed."""
    for col, typ in (("sec_key", "VARCHAR"), ("nvdr", "BOOLEAN"), ("class_twin", "BOOLEAN")):
        con.execute(f"ALTER TABLE {table} ADD COLUMN IF NOT EXISTS {col} {typ}")
    kept = f" AND t.symbol IN (SELECT symbol FROM {universe})" if universe else ""
    con.execute(f"""
        UPDATE {table} AS t SET sec_key = o.key, class_twin = TRUE
        FROM (SELECT {_sao_issuer_sql('m')} AS issuer, MIN(COALESCE(NULLIF(UPPER(TRIM(m.isin)), ''), m.symbol)) AS key
              FROM {table} m WHERE m.symbol LIKE '%.SA' AND {_sao_ordinary_sql('m')} GROUP BY 1) o
        WHERE t.symbol LIKE '%.SA' AND NOT {_sao_ordinary_sql('t')} AND {_sao_issuer_sql('t')} = o.issuer{kept}""")
    return len(class_twin_symbols(con, table))


def class_twin_symbols(con, table="isin_map"):
    """The symbols mark_class_twins keyed."""
    return {r[0] for r in con.execute(f"SELECT symbol FROM {table} WHERE class_twin").fetchall()}


# ---------------------------------------------------------------------------
# Fetch and screen helpers shared by the topics' fetch_data_via_api and screen_stocks.

def load_universe(client, con, exchange_where, ur, cfg, extra_cols=(), verbose=False):
    """The `universe` table: the profile lines exchange_where selects, less those non_ordinary_sql (cfg's CASE)
    names, as ur (the leg's UniverseRules) reads them. Returns the kept profile rows, or None, the reason
    printed, when the query finds no line or keeps none. extra_cols: more profile columns on each row."""
    print("  Fetching exchange membership...")
    cols = "".join(f" {c}," for c in extra_cols)
    profiles = client.query(f"""
        SELECT DISTINCT symbol, exchange, cik, companyName,{cols}
               {non_ordinary_sql("p", cfg=cfg)} AS non_ordinary
        FROM profile p
        {exchange_where}
    """, verbose=verbose)
    if not profiles:
        print("  No symbols found for these exchanges.")
        return None
    kept = ur.sector_rows(profiles)
    print(f"  Universe: {ur.lines} symbols, {len(ur.removed)} not ordinary shares")
    if not kept:
        print("  No ordinary shares in this universe.")
        return None
    con.execute("CREATE TABLE universe AS SELECT DISTINCT unnest(?::VARCHAR[]) AS symbol",
                [sorted({r["symbol"] for r in kept})])
    return kept


def without_lines_sql(candidates_sql, lines):
    """candidates_sql without the lines a screen leaves out on its date (UniverseRules.not_started, and
    UniverseRules.ended where a topic applies line ends); unchanged when there are none."""
    if not lines:
        return candidates_sql
    return f"SELECT * FROM ({candidates_sql}) _s WHERE _s.symbol NOT IN ({_sql_list(lines)})"


PRIOR_GUARD_REASONS = ("currency_switch", "no_prior_in_window")
# A growth screen's year before: the latest row ending this many days before the company's current one. 52/53-week years
# and a moved year end fit; a skipped year, or a second row of the same year a few days off, doesn't. No lr-2 lag passes
# 180 days, so such a row is public whenever the current one is.
PRIOR_FY_MIN_DAYS = 300
PRIOR_FY_MAX_DAYS = 430
# The figures an F-Score reads from an income statement and from a balance sheet, in the order that breaks a same-day tie.
INCOME_FIGURES = ("netIncome", "grossProfit", "revenue")
BALANCE_FIGURES = ("totalAssets", "totalCurrentAssets", "totalCurrentLiabilities", "longTermDebt", "totalStockholdersEquity")


def latest_fy_sql(table, columns, order, age=None, *, alias="", join=""):
    """Rank each symbol's readable FY rows, newest first (rn = 1), breaking ties by order.
    Bind the rebalance epoch, then the optional lower bound. A first bar can delay
    availability without resetting public age. Filing age includes the period-end cutoff.
    """
    prefix = f"{alias}." if alias else ""
    lower = {None: "", "public": f" AND {prefix}public_epoch > ?", "filing": f" AND {prefix}filing_epoch >= ?"}[age]
    source = f"{table} {alias}" if alias else table
    return f"""
            SELECT {prefix}symbol, {columns},
                ROW_NUMBER() OVER (PARTITION BY {prefix}symbol ORDER BY {prefix}filing_epoch DESC, {order}) AS rn
            FROM {source}{join}
            WHERE {prefix}avail_epoch <= ?{lower}
        """


def checked_metrics_sql(*figures, age=None):
    """The km SELECT. Rank by raw cap then the requested figures before testing check M's cap_used."""
    cols = "".join(f"m.{name}, " for name in figures)
    order = ", ".join(f"m.{name} DESC NULLS LAST" for name in ("marketCap", *figures, "reportedCurrency"))
    return latest_fy_sql("metrics_cache", f"{cols}m.marketCap, m.reportedCurrency, m.filing_epoch, {cap_used_sql()} AS cap_used",
                         order, age, alias="m",
                         join=" LEFT JOIN cap_check cc ON cc.symbol = m.symbol AND cc.filing_epoch = m.filing_epoch")


def refuse_cut(client, message):
    """Raise when the plan's row cap cut the client's last query."""
    if getattr(client, "last_query_cut", None):
        raise RuntimeError(message)


def largest_first(figures):
    """The ORDER BY text that takes the largest of each figure in turn, a missing one last."""
    return ", ".join(f"{c} DESC NULLS LAST" for c in figures)


FIGURE_MAX_MULTIPLE = 3.0
FIGURE_CLOSE_DAYS = 12
FIGURE_FX_DAYS = 7
FIGURE_SPLIT_AHEAD_DAYS = 365
FIGURE_LATER_DAYS = 400
FIGURE_SPLIT_RATIO = 1.5
FIGURE_SPLIT_REPEAT_DAYS = 30
FIGURE_STEP_ROOM = 1.1
FIGURE_COUNT_ROOM = 1.25


def _fy_statement_sql(table, figures):
    """A CTE body: each `fy` key's one statement row, its own currency's first, with same_ccy when it is."""
    return f"""
            SELECT k.*, s.reportedCurrency = k.reported_ccy AS same_ccy,
                   {", ".join(f"s.{c}::DOUBLE AS {c}" for c in figures)}
            FROM fy k JOIN {table} s ON s.symbol = k.symbol AND s.dateEpoch = k.filing_epoch AND s.period = 'FY'
            QUALIFY ROW_NUMBER() OVER (PARTITION BY k.symbol, k.filing_epoch, k.reported_ccy
                ORDER BY same_ccy DESC NULLS LAST, {largest_first([f"s.{c}" for c in figures])}) = 1"""


def load_figure_basis(client, con, figure, sym_filter_sql, verbose=False):
    """Load each FY figure's bound, total, shares and year-end prices, even when some are missing.

    total is the amount the figure is per share of. Each forward split, a repeat of one within 30 days left out, carries
    the cumulative ratio, the first usable statement count within 400 days, stopping before the next split either way, the
    running ratios of the changes after it, and the bars since the year end on which adjClose fell by its own ratio, each fall given to the nearest split, or rose back.
    """
    if figure == "grahamNetNet":
        amount = "totalCurrentAssets"
        others = ["totalAssets", "cashAndShortTermInvestments", "netReceivables", "inventory", "totalLiabilities"]
        value = """CASE WHEN b.amount > 0 THEN b.amount
                        WHEN b.amount = 0 AND b.totalAssets > 0 AND isfinite(b.totalAssets) THEN b.totalAssets END"""
        total = """CASE WHEN b.same_ccy THEN COALESCE(b.cashAndShortTermInvestments, 0)
                        + 0.75 * COALESCE(b.netReceivables, 0) + 0.5 * COALESCE(b.inventory, 0) - b.totalLiabilities END"""
    elif figure == "grahamNumber":
        amount, others = "totalStockholdersEquity", []
        value = """CASE WHEN i.same_ccy AND isfinite(i.netIncome) AND i.netIncome <> 0 AND b.amount <> 0
                        THEN sqrt(22.5 * GREATEST(i.netIncome, 0) * GREATEST(b.amount, 0)) END"""
        total = "bound"
    else:
        raise ValueError(f"No statement bound for {figure}")

    units = " ".join(f"WHEN '{c}' THEN 100" for c in SUBUNIT_CURRENCY)
    sql = f"""
        WITH fy AS (
            SELECT DISTINCT symbol, dateEpoch::BIGINT AS filing_epoch, reportedCurrency AS reported_ccy
            FROM key_metrics WHERE ({sym_filter_sql}) AND period = 'FY'
        ), balances AS (
            SELECT * RENAME ({amount} AS amount) FROM ({_fy_statement_sql("balance_sheet", [amount, *others])})
        ), incomes AS ({_fy_statement_sql("income_statement", ["weightedAverageShsOut", "netIncome"])}
        ), quotes AS (
            SELECT symbol, {_ccy_sql("MAX(currency)")} AS quote, CASE MAX(currency) {units} ELSE 1 END AS units
            FROM profile WHERE symbol IN (SELECT symbol FROM fy) GROUP BY symbol
        ), closes AS (
            SELECT k.*, any_value(q.quote) AS quote,
                   arg_max({{'close': e.close, 'adj': e.adjClose}},
                           (e.dateEpoch, e.close, CASE WHEN isfinite(e.adjClose) THEN e.adjClose ELSE 0 END)) AS bar,
                   (bar).close::DOUBLE / any_value(q.units) AS close, (bar).adj::DOUBLE AS year_adj
            FROM fy k JOIN quotes q ON q.symbol = k.symbol
            JOIN stock_eod e ON e.symbol = k.symbol
                AND e.dateEpoch BETWEEN k.filing_epoch - {FIGURE_CLOSE_DAYS * 86400} AND k.filing_epoch
            WHERE e.close > 0 AND isfinite(e.close)
            GROUP BY k.symbol, k.filing_epoch, k.reported_ccy
        ), rates AS (
            SELECT SUBSTR(symbol, 4) AS ccy, dateEpoch::BIGINT AS fx_epoch, MAX(close)::DOUBLE AS per_usd
            FROM forex_prices_daily WHERE symbol LIKE 'USD___' AND close > 0 AND isfinite(close)
            GROUP BY symbol, dateEpoch
        ), reported AS (
            SELECT c.*, CASE WHEN c.reported_ccy = 'USD' THEN 1
                             WHEN c.filing_epoch - f.fx_epoch <= {FIGURE_FX_DAYS * 86400} THEN f.per_usd END AS r_usd
            FROM closes c ASOF LEFT JOIN rates f ON f.ccy = c.reported_ccy AND c.filing_epoch >= f.fx_epoch
        ), year_closes AS (
            SELECT c.symbol, c.filing_epoch, c.reported_ccy, c.year_adj, c.close * CASE WHEN c.quote = c.reported_ccy THEN 1
                   ELSE c.r_usd / CASE WHEN c.quote = 'USD' THEN 1
                                       WHEN c.filing_epoch - f.fx_epoch <= {FIGURE_FX_DAYS * 86400} THEN f.per_usd END
                   END AS year_close
            FROM reported c ASOF LEFT JOIN rates f ON f.ccy = c.quote AND c.filing_epoch >= f.fx_epoch
        ), statements AS (
            SELECT symbol, dateEpoch::BIGINT AS day, MAX(weightedAverageShsOut)::DOUBLE AS shares
            FROM income_statement WHERE symbol IN (SELECT symbol FROM fy)
                AND weightedAverageShsOut > 0 AND isfinite(weightedAverageShsOut)
            GROUP BY symbol, dateEpoch
        ), changes AS (
            SELECT symbol, dateEpoch::BIGINT AS day, MAX(numerator / denominator)::DOUBLE AS ratio
            FROM splits_calendar WHERE symbol IN (SELECT symbol FROM fy)
                AND (numerator >= {FIGURE_SPLIT_RATIO} * denominator OR denominator >= {FIGURE_SPLIT_RATIO} * numerator)
                AND numerator > 0 AND isfinite(numerator) AND denominator > 0 AND isfinite(denominator)
            GROUP BY symbol, dateEpoch
            QUALIFY COALESCE(day - LAG(day) OVER (PARTITION BY symbol, ratio ORDER BY day) > {FIGURE_SPLIT_REPEAT_DAYS * 86400}, TRUE)
        ), running AS (
            SELECT *, product(ratio) OVER (PARTITION BY symbol ORDER BY day) AS reached FROM changes
        ), dated AS (
            SELECT *, LEAD(day) OVER history AS next_day, list(reached) OVER (history ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING) AS later
            FROM running WINDOW history AS (PARTITION BY symbol ORDER BY day)
        ), bars AS (
            SELECT symbol, dateEpoch::BIGINT AS bar, MAX(adjClose) AS adj FROM stock_eod
            WHERE symbol IN (SELECT symbol FROM changes WHERE ratio > 1) AND adjClose > 0 AND isfinite(adjClose)
            GROUP BY symbol, dateEpoch
        ), falls AS (
            SELECT symbol, bar, LAG(bar) OVER history AS before, LAG(adj) OVER history / adj AS fall
            FROM bars WINDOW history AS (PARTITION BY symbol ORDER BY bar)
            QUALIFY GREATEST(fall, 1 / fall) >= sqrt({FIGURE_SPLIT_RATIO}) * (1 - 1e-9)
        ), stepped AS (
            SELECT k.symbol, k.filing_epoch, k.reported_ccy, s.day, f.bar, f.fall > 1 AS down
            FROM fy k JOIN changes s ON s.symbol = k.symbol AND s.day > k.filing_epoch AND s.ratio > 1
                JOIN falls f ON f.symbol = k.symbol AND f.bar > k.filing_epoch
                    AND f.before >= k.filing_epoch - {FIGURE_CLOSE_DAYS * 86400}
            WHERE {_figure_distance_sql("GREATEST(f.fall, 1 / f.fall)", "s.ratio")}
                <= CASE WHEN f.fall > 1 THEN {FIGURE_STEP_ROOM} ELSE sqrt(s.ratio) END * (1 + 1e-9)
            QUALIFY f.fall < 1 OR ROW_NUMBER() OVER (PARTITION BY k.symbol, k.filing_epoch, k.reported_ccy, f.bar
                                                     ORDER BY abs(s.day - f.bar), s.day) = 1
        ), moved AS (
            SELECT symbol, filing_epoch, reported_ccy, day, list({{'bar': bar, 'down': down}}) AS moves
            FROM stepped GROUP BY symbol, filing_epoch, reported_ccy, day
        ), products AS (
            SELECT k.*, s.day, s.next_day, [r / s.reached FOR r IN s.later] AS after, m.moves,
                   product(s.ratio) OVER (PARTITION BY k.symbol, k.filing_epoch, k.reported_ccy ORDER BY s.day) AS ratio
            FROM fy k JOIN dated s ON s.symbol = k.symbol AND s.day > k.filing_epoch
                LEFT JOIN moved m ON m.symbol = k.symbol AND m.filing_epoch = k.filing_epoch
                    AND m.reported_ccy IS NOT DISTINCT FROM k.reported_ccy AND m.day = s.day
        ), later AS (
            SELECT p.symbol, p.filing_epoch, p.reported_ccy,
                   list({{'day': p.day, 'ratio': p.ratio, 'after': p.after, 'moves': p.moves, 'count':
                         CASE WHEN n.day <= p.day + {FIGURE_LATER_DAYS * 86400}
                                   AND (p.next_day IS NULL OR n.day < p.next_day) THEN n.shares END}} ORDER BY p.day) AS splits
            FROM products p ASOF LEFT JOIN statements n ON n.symbol = p.symbol AND p.day <= n.day
            GROUP BY p.symbol, p.filing_epoch, p.reported_ccy
        )
        SELECT k.*, i.weightedAverageShsOut AS shares,
               CASE WHEN b.same_ccy AND isfinite(b.amount) THEN {value} END AS bound, {total} AS total, c.year_close,
               CASE WHEN c.year_adj > 0 AND isfinite(c.year_adj) THEN c.year_adj END AS year_adj, x.splits
        FROM fy k
        LEFT JOIN balances b USING (symbol, filing_epoch, reported_ccy)
        LEFT JOIN incomes i USING (symbol, filing_epoch, reported_ccy)
        LEFT JOIN year_closes c USING (symbol, filing_epoch, reported_ccy)
        LEFT JOIN later x USING (symbol, filing_epoch, reported_ccy)
    """
    n = query_parquet(client, sql, con, "figure_basis", verbose=verbose)
    refuse_cut(client, "The plan's row cap cut the figure basis result.")
    if not n:
        raise RuntimeError("The figure basis query returned no rows despite a nonempty metrics cache.")
    return n


def _figure_distance_sql(a, b):
    """Compare two positive, finite values by the larger of their reciprocal ratios."""
    return f"""CASE WHEN {a} > 0 AND isfinite({a}) AND {b} > 0 AND isfinite({b})
                     THEN GREATEST({a} / {b}, {b} / {a}) END"""


def figure_lines_sql(figure, px):
    """Restate the figure in both currencies for splits it still omits, then test the statement bound (METHODOLOGY.md,
    the figure on the price's share basis)."""
    # On a tie the tuple minima pick the larger fall and the smaller division.
    return f"""
        WITH basis AS (
            SELECT p AS line, b.bound,
                   CASE WHEN isfinite(p.marketCap) THEN p.marketCap / b.year_close END AS by_cap,
                   CASE WHEN b.shares > 0 AND isfinite(b.shares) THEN b.shares END AS by_statement,
                   CASE WHEN p.adjClose > 0 AND isfinite(p.adjClose) THEN b.year_adj / p.adjClose END AS fell,
                   CASE WHEN b.total > 0 AND isfinite(b.total) THEN b.total / p.{figure} END AS inferred,
                   list_prepend({{'day': p.filing_epoch, 'ratio': 1::DOUBLE, 'after': NULL, 'moves': NULL, 'count': NULL}},
                                [s FOR s IN b.splits IF s.day <= p.trade_epoch + {FIGURE_SPLIT_AHEAD_DAYS * 86400}]) AS steps,
                   [s.ratio FOR s IN steps] AS ratios,
                   flatten([[a / b FOR b IN ratios] FOR a IN ratios]) AS shifts,
                   list_min([s.day FOR s IN steps IF s.day > p.trade_epoch AND NOT COALESCE(
                       list_max([m FOR m IN s.moves IF m.bar <= p.trade_epoch]).down, FALSE)]) AS waiting,
                   list_max([s FOR s IN steps IF waiting IS NULL OR s.day < waiting]) AS split,
                   p.adjClose < p.{px} AS was_cheap
            FROM priced p LEFT JOIN figure_basis b ON b.symbol = p.symbol AND b.filing_epoch = p.filing_epoch
                AND b.reported_ccy IS NOT DISTINCT FROM p.rccy
        ), matched AS (
            SELECT *, COALESCE(by_cap, by_statement) AS base_count,
                   CASE WHEN list_min([LEAST({_figure_distance_sql("(inferred * q)", "by_cap")},
                                             {_figure_distance_sql("(inferred * q)", "by_statement")})
                                       FOR q IN shifts]) <= {FIGURE_COUNT_ROOM} * (1 + 1e-9)
                        THEN inferred ELSE base_count END AS own_count
            FROM basis
        ), current_counts AS (
            SELECT *, [split.ratio / s.ratio FOR s IN steps IF s.day <= split.day AND s.ratio <= split.ratio] AS factors,
                   COALESCE(split.count, GREATEST(by_statement, by_cap *
                       list_min([({_figure_distance_sql("COALESCE(fell, 1)", "r")}, -r, r) FOR r IN factors])[3])) AS today
            FROM matched
        ), adjusted AS (
            SELECT *, CASE WHEN today > 0 AND own_count > 0 THEN today / own_count END AS growth,
                   list_min([({_figure_distance_sql("growth", "r")}, r, 1::DOUBLE) FOR r IN factors]) AS nearest,
                   list_min(flatten([[({_figure_distance_sql("growth", "(r * a)")}, r, a) FOR a IN split.after] FOR r IN factors])) AS further,
                   CASE WHEN nearest[1] > {FIGURE_COUNT_ROOM} * (1 + 1e-9) AND further[1] <= {FIGURE_COUNT_ROOM} * (1 + 1e-9)
                        THEN further ELSE nearest END AS chosen,
                   chosen[2] AS split_ratio, line.{figure} / split_ratio AS restated,
                   restated * CASE WHEN split_ratio > 1 THEN today / chosen[3] ELSE base_count END AS implied
            FROM current_counts
        )
        SELECT line.* REPLACE (restated AS {figure}, line.{px} / split_ratio AS {px}), split_ratio, was_cheap,
               COALESCE(implied > {FIGURE_MAX_MULTIPLE} * bound * (1 + 1e-9), FALSE) AS ruled_out,
               bound IS NULL OR implied IS NULL AS unchecked
        FROM adjusted"""


def count_figures(con, lines, figure_px):
    """Count discounts before deduplication; a restated line counts when its price was below the figure as it came."""
    ctes, params = lines
    return con.execute(ctes + f"""
        SELECT COUNT(*) FILTER (WHERE ruled_out), COUNT(*) FILTER (WHERE unchecked),
               (SELECT COUNT(*) FROM conv WHERE split_ratio > 1 AND was_cheap)
        FROM conv WHERE adjClose < {figure_px}
    """, params).fetchone()


def figure_check_block(con, rebalance_dates, mktcap_min, figure_counts):
    """Report each entry date, including cash periods and dates with no candidates."""
    counts = {d.isoformat(): figure_counts(con, d, mktcap_min) for d in rebalance_dates[:-1]}
    block = {"max_multiple": FIGURE_MAX_MULTIPLE}
    for i, flag in enumerate(("ruled_out", "unchecked", "restated")):
        by_period = {d: values[i] for d, values in counts.items()}
        block[flag] = {"total": sum(by_period.values()), "by_period": by_period}
    print(f"  Figure check: {block['ruled_out']['total']} lines ruled out, {block['unchecked']['total']} unchecked, "
          f"{block['restated']['total']} restated")
    return block


def newest_year_sql(ranked):
    """prior_fy_sql's `current` from a CTE that ranks each symbol's FY rows newest first in rn."""
    return f"SELECT symbol, filing_epoch AS curr_epoch, reportedCurrency AS curr_ccy FROM {ranked} WHERE rn = 1"


def prior_fy_sql(table, current, cols, order, min_days=PRIOR_FY_MIN_DAYS, max_days=PRIOR_FY_MAX_DAYS):
    """One prior-year hop as a SELECT: each row of `current` (symbol, curr_epoch, curr_ccy; one a symbol) with its
    latest `table` row min_days to max_days before curr_epoch in the same reportedCurrency (NULL matches NULL), a tie
    on one day broken by `order`. Columns: symbol, prior_epoch, cols, and prior_guard: NULL when a row pairs, else a
    PRIOR_GUARD_REASONS reason: currency_switch when the window holds rows only in another currency,
    no_prior_in_window when it holds none."""
    lo, hi = int(min_days) * 86400, int(max_days) * 86400
    switch, none = PRIOR_GUARD_REASONS
    return f"""
        WITH cur AS ({current}),
        win AS (
            SELECT t.*, cur.curr_ccy
            FROM {table} t JOIN cur ON cur.symbol = t.symbol
            WHERE t.filing_epoch <= cur.curr_epoch - {lo} AND t.filing_epoch >= cur.curr_epoch - {hi}
        ),
        pick AS (
            SELECT w.*, ROW_NUMBER() OVER (PARTITION BY w.symbol ORDER BY w.filing_epoch DESC, {order}) AS rn
            FROM win w
            WHERE w.reportedCurrency IS NOT DISTINCT FROM w.curr_ccy
        )
        SELECT cur.symbol, p.filing_epoch AS prior_epoch{"".join(f", p.{c}" for c in cols)},
            CASE WHEN p.symbol IS NOT NULL THEN NULL
                 WHEN cur.symbol IN (SELECT symbol FROM win) THEN '{switch}'
                 ELSE '{none}' END AS prior_guard
        FROM cur LEFT JOIN pick p ON p.symbol = cur.symbol AND p.rn = 1"""


def year_chain_sql(source, cols, order, years=1):
    """CTEs that read each line's newest FY row and the `years` before it from the CTE `source` (unranked rows: symbol,
    filing_epoch, reportedCurrency and cols, no rn or curr_ccy), to paste after it. Each earlier year is prior_fy_sql's
    for the year after it. The last, year_chain, has one row a line: symbol, each column as <col>_0 (the newest year) to <col>_<years>, and
    prior_guard: NULL when every year pairs, else the PRIOR_GUARD_REASONS reason of the first that doesn't, with _fy1 (the
    year before the newest) to _fy<years> after it when years is over 1. Two rows of one newest day: `order`, then the
    currency, decide."""
    hops = range(1, years + 1)
    current = [newest_year_sql("fy0"), *(f"SELECT symbol, prior_epoch AS curr_epoch, reportedCurrency AS curr_ccy "
                                         f"FROM fy{h} WHERE prior_guard IS NULL" for h in hops)]
    # MATERIALIZED: a hop reads the one before it several times
    chain = "".join(f"""
        fy{h} AS MATERIALIZED ({prior_fy_sql(source, current[h - 1], (*cols, "reportedCurrency"), order)}),""" for h in hops)
    figures = ", ".join(f"fy{h}.{c} AS {c}_{h}" for h in (0, *hops) for c in cols)
    reasons = ", ".join(f"fy{h}.prior_guard" + (f" || '_fy{h}'" if years > 1 else "") for h in hops)
    joins = " ".join(f"LEFT JOIN fy{h} ON fy{h}.symbol = fy0.symbol" for h in hops)
    return f"""fy0 AS MATERIALIZED (
            SELECT * FROM (
                SELECT *, ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC, {order},
                    reportedCurrency DESC NULLS LAST) AS rn
                FROM {source}) WHERE rn = 1
        ),{chain}
        year_chain AS (SELECT fy0.symbol, {figures}, COALESCE({reasons}) AS prior_guard FROM fy0 {joins})"""


def guarded_sql(column, candidates_sql, rule="IS NULL"):
    """candidates_sql's rows a screen guard pairs (rule "IS NULL") or leaves unranked ("IS NOT NULL"): column is the
    guard's reason column, NULL when paired. A topic binds its column once (functools.partial)."""
    return f"SELECT * FROM ({candidates_sql}) _g WHERE _g.{column} {rule}"


class RowGuard:
    """One leg's record of a screen guard: per rebalance date, how many candidates each reason left unranked
    (screen inputs only, so equal in drop, ltp and both). rule: the guard's text for the block; reasons: its
    reason names in block order (a row with another reason isn't counted). A date screened again replaces its
    count."""

    def __init__(self, rule, reasons):
        self.rule, self.reasons, self.periods = rule, tuple(reasons), {}

    def record(self, rows, target_date):
        """rows: (symbol, reason) of one screen's unranked candidates."""
        self.periods[target_date.isoformat()] = {k: sum(1 for _, why in rows if why == k) for k in self.reasons}

    def block(self):
        by_period = [{"rebalance_date": d, **n} for d, n in sorted(self.periods.items())]
        by_reason = {k: sum(p[k] for p in by_period) for k in self.reasons}
        return {"rule": self.rule, "dropped": sum(by_reason.values()), "by_reason": by_reason,
                "by_period": by_period}


def prior_year_guard(counted, statements=(), years=1):
    """Count unpaired lines by reason, optionally split by statement or by the years of a year_chain_sql over one."""
    rule = (f"The prior FY is the latest row {PRIOR_FY_MIN_DAYS} to {PRIOR_FY_MAX_DAYS} days before the current one "
            "in the same reportedCurrency (NULL matches NULL). "
            f"Among {counted}, currency_switch means the window holds only rows in another currency "
            "and no_prior_in_window means it holds no rows.")
    reasons = PRIOR_GUARD_REASONS
    if statements:
        reasons = [f"{reason}_{statement}" for statement in statements for reason in PRIOR_GUARD_REASONS]
        rule += f" A line with no pair in either statement counts once, for its {statements[0]} statement."
    if years > 1:
        reasons = [f"{reason}_fy{hop}" for hop in range(1, years + 1) for reason in PRIOR_GUARD_REASONS]
        rule += (f" A line needs {years} earlier years, each paired so with the year after it: it counts once, for the "
                 "first year with no pair, _fy1 being the year before the current one.")
    return RowGuard(rule, reasons)


def record_unpaired(guard, con, unpaired_sql, params, target_date):
    """Record each unpaired line once, including a zero count on dates with none."""
    if guard is None:
        return
    rows = con.execute(f"""
        SELECT DISTINCT symbol, prior_guard FROM ({unpaired_sql}) WHERE prior_guard IS NOT NULL
    """, params).fetchall()
    guard.record(rows, target_date)


# ---------------------------------------------------------------------------
# Lag rules (METHODOLOGY.md, Filing Lag): the day a fiscal-year row becomes readable. Each version is frozen once a
# topic's committed results store it: lr-1 dates a leg's rows with one count, lr-2 each row by its line's exchange.

LAG_DAY = 86400
_FOUR_MONTHS = "the annual financial report within four months of the year end"   # no national rule read
_THREE_MONTHS = "full-year results within three months of the year end"            # no rule text read
_INDIA = ("SEBI LODR Regulation 33(3)(d): audited annual results within sixty days from the end of the financial "
          "year")
_CHINA = ("CSRC Information Disclosure Measures (Order No. 226) Art. 13: the annual report within four months of the "
          "year end")
_KOREA = "FSCMA Art. 159(1): the business report within 90 days after the end of each business year"
_TAIWAN = ("Securities and Exchange Act art. 36(1)(1): the audited annual financial report within three months of "
           "the year end")
_KLS = ("Bursa Malaysia Main Market Listing Requirements 9.22(1): each quarterly report, the fourth with the full "
        "year's figures, not later than 2 months after the quarter end")
_ASX = "ASX Listing Rule 4.3B: the preliminary final report (Appendix 4E) within two months of the year end"
_JNB = "JSE Listings Requirements 6.43: the results announcement within three months of the financial year end"
_SES = "SGX Mainboard Rule 705(1): the full-year financial statements not later than 60 days after the year end"
LAG_MARKETS_V1 = {   # exchange: (days after the period end, the rule they come from)
    "LSE": (120, "FCA DTR 4.1.3: the annual financial report at the latest four months after the year end"),
    "XETRA": (120, "WpHG § 114(1) and HGB § 325(4): the annual financial report within four months of the year end"),
    "STO": (120, "Lag (2007:528) 16 kap. 4 §: the annual report within four months of the year end"),
    "OSL": (120, "Oslo Rule Book II 4.3.1: the annual report no later than four months after the year end"),
    "MIL": (120, "TUF art. 154-ter(1): the annual financial report within four months of the year end"),
    "WSE": (120, "Regulation of the Minister of Finance of 29 March 2018 § 79(7): the annual report no later than "
                 "four months after the year end"),
    "CPH": (120, "Nasdaq Copenhagen Supplement A rule 15: the annual financial report no later than four months "
                 "after the year end"),
    "HEL": (120, "Nasdaq Helsinki Supplement B rule 20(i): the annual financial statement no later than four months "
                 "after the year end"),
    "SIX": (120, "SIX Directive on Financial Reporting Art. 10(1): the annual report within four months of the "
                 "balance sheet date"),
    "SHZ": (120, _CHINA), "SHH": (120, _CHINA),
    **{e: (120, _FOUR_MONTHS) for e in ("PAR", "BME", "AMS", "BRU", "LIS", "VIE")},
    "HKSE": (90, "HKEX Main Board Listing Rule 13.49(1): the preliminary results not later than three months after "
                 "the year end"),
    "KSC": (90, _KOREA), "KOE": (90, _KOREA),
    "TAI": (90, _TAIWAN + "; from 2024 the first release is the board-approved annual statements due within 75 days "
                          "under the TWSE's Information Filing Rules art. 3"),
    "TWO": (90, _TAIWAN),
    "TSX": (90, "NI 51-102 s. 4.2(a): the audited annual financial statements by the 90th day after the year end "
                "for a non-venture issuer"),
    "SAO": (90, "CVM Resolution 80 Art. 27 § 2: the financial statements within three months of the year end for "
                "a domestic issuer"),
    "JPX": (90, "FIEA Art. 24(1): the securities report within three months after the end of the business year"),
    **{e: (90, _THREE_MONTHS) for e in ("SET", "SAU", "JKT")},
    "NSE": (60, _INDIA), "BSE": (60, _INDIA),
    "KLS": (60, _KLS), "ASX": (60, _ASX), "JNB": (90, _JNB), "SES": (60, _SES),
}
LAG_ERAS_V1 = {   # exchange: its earlier deadlines, each for a row whose period end is before its date
    "HKSE": [{"period_end_before": "2010-12-31", "days": 120}],   # Rule 13.49(1)'s four months
    "SES": [{"period_end_before": "2003-12-31", "days": 90}],     # three months, a 12-month year begun before 2003
    "ASX": [{"period_end_before": "2004-06-30", "days": 75}],     # the preliminary final report's 75 days
}


def _lag_markets(markets, eras):
    """A rule's markets block: {exchange: {days, source, eras where it has some}}."""
    return {e: {"days": d, "source": s, **({"eras": eras[e]} if e in eras else {})} for e, (d, s) in markets.items()}


LAG_RULES_V1 = {
    "version": "lr-1",
    "rule": ("a fiscal-year row is read from its availability day: on NYSE, NASDAQ and AMEX the earliest filing date "
             "the vendor holds for it, after its period end and within window_days of it, else no_date_days after "
             "the period end; on any other exchange its market's days after the period end, the deadline its source "
             "names, or for a period end before an era's period_end_before date the days of the earliest such era"),
    "us": {"exchanges": list(US_EXCHANGES), "filing_date": "income_statement.filingDate", "window_days": 180,
           "no_date_days": 105,
           "source": ("Form 10-K General Instruction A.(2)(c): 90 days after the year end for a filer neither large "
                      "accelerated nor accelerated, plus the 15 days of Rule 12b-25(b)(2)(ii)")},
    "markets": _lag_markets(LAG_MARKETS_V1, LAG_ERAS_V1),
}
LAG_MARKETS_V2 = {
    **LAG_MARKETS_V1,
    "TSXV": (120, "NI 51-102 s. 4.2(b): the audited annual financial statements by the 120th day after the year end "
                  "for a venture issuer"),
    "MEX": (120, "CNBV Disposiciones de carácter general aplicables a las emisoras, Art. 33 fr. I(b): the annual "
                 "report by 30 April; the audited annual statements follow the shareholders' meeting held within four "
                 "months of the year end (fr. I(a))"),
    "TLV": (90, "Securities Regulations (Periodic and Immediate Reports) 5730-1970, reg. 7(a): the periodic report, "
                "with the audited annual statements, within three months of the end of the reporting year"),
}
_CANADA_PRE_2004 = [{"period_end_before": "2004-12-31", "days": 140}]   # NI 51-102 applies from years begun 2004
LAG_ERAS_V2 = {**LAG_ERAS_V1, "TSX": _CANADA_PRE_2004, "TSXV": _CANADA_PRE_2004}
LAG_RULES_V2 = {
    "version": "lr-2",
    "rule": ("a fiscal-year row is read from its availability day, set by its line's exchange in profile: on NYSE, "
             "NASDAQ and AMEX the earliest filing date the vendor holds for it, after its period end and within "
             "window_days of it, else no_date_days after the period end; on any other exchange with an entry its "
             "market's days after the period end, the deadline its source names, or for a period end before an era's "
             "period_end_before date the days of the earliest such era; a row whose line's exchange has no entry is "
             "never read, and counts.unread holds those rows per exchange"),
    "per_row": "profile.exchange",
    "us": LAG_RULES_V1["us"],
    "markets": _lag_markets(LAG_MARKETS_V2, LAG_ERAS_V2),
}
LAG_RULES_V3 = {
    **LAG_RULES_V2,
    "version": "lr-3",
    "rule": LAG_RULES_V2["rule"].replace("after its period end and within",
                                       "at least min_days after its period end and within"),
    "us": {**LAG_RULES_V2["us"], "min_days": 7},
}
LAG_RULES_V3_LISTED = {
    **LAG_RULES_V3,
    "version": "lr-3-listed",
    "rule": ("a fiscal-year row is read from the later of its public day and its line's first dated stock_eod bar. "
             "A line with no dated bar is never read. " +
             LAG_RULES_V3["rule"].replace("a fiscal-year row is read from its availability day, set",
                                          "The public day is set")),
    "first_bar": True,
    "late_from": "2026-01-01",
}
LAG_RULES_BY_VERSION = {r["version"]: r for r in (LAG_RULES_V1, LAG_RULES_V2, LAG_RULES_V3, LAG_RULES_V3_LISTED)}


def us_filed_sql(sym_filter_sql, window_days, min_days=1):
    """Each US FY row's earliest filing within the inclusive window after its period end."""
    return f"""
        SELECT symbol, dateEpoch AS period_epoch, MIN(TRY_CAST(filingDate AS DATE)) AS filed
        FROM income_statement
        WHERE period = 'FY' AND ({sym_filter_sql})
          AND TRY_CAST(filingDate AS DATE) >= TRY_CAST(date AS DATE) + {int(min_days)}
          AND TRY_CAST(filingDate AS DATE) <= TRY_CAST(date AS DATE) + {int(window_days)}
        GROUP BY symbol, dateEpoch"""


def lag_days_sql(days, eras):
    """A row's days after its period end (filing_epoch) as SQL: the earliest-dated era whose period_end_before date
    the period end is before, else days."""
    whens = "".join(f" WHEN CAST(filing_epoch AS BIGINT) < {utc_epoch(date.fromisoformat(x['period_end_before']))}"
                    f" THEN {int(x['days'])}" for x in sorted(eras, key=lambda x: x["period_end_before"]))
    return f"(CASE{whens} ELSE {int(days)} END)" if eras else str(int(days))


class LagRule:
    """Date a leg's FY rows and report its lag_rule block, also buildable from saved counts."""

    def __init__(self, cfg=LAG_RULES_V1, exchanges=(), rows=0, us_dated=None, unread=None,
                 held_to_first_bar=0, no_bars=0, late_lines=None):
        self.cfg, self.per_row = cfg, bool(cfg.get("per_row"))
        self.exchanges, self.rows, self.us_dated = tuple(exchanges), rows, us_dated
        self.unread = dict(unread or {})
        self.held_to_first_bar, self.no_bars = held_to_first_bar, no_bars
        self.late_lines = list(late_lines or [])

    def us_leg(self, exchanges):
        """True for a leg of one or more exchanges, every one of them a US exchange."""
        return bool(exchanges) and all(e in self.cfg["us"]["exchanges"] for e in exchanges)

    def has_us(self, exchanges):
        """True when any of these exchanges is a US one: its rows may carry a filing date."""
        return any(e in self.cfg["us"]["exchanges"] for e in exchanges)

    def known(self):
        """The exchanges the rule has an entry for: its markets and the US exchanges."""
        return set(self.cfg["markets"]) | set(self.cfg["us"]["exchanges"])

    def schedule(self, exchanges):
        """(days, eras): the leg's days after the period end for a row with no filing date, and its markets' eras.
        A leg has one: ValueError for a leg with none, one that mixes markets of different days or eras (US and
        others among them), or one with no entry. lr-1 only: lr-2 dates each row by its own exchange."""
        if self.per_row:
            raise ValueError(f"lag rule {self.cfg['version']} dates each row by its line's exchange: no leg schedule")
        us, markets = self.cfg["us"], self.cfg["markets"]
        if self.us_leg(exchanges):
            return us["no_date_days"], []
        days = [(markets.get(e) or {}).get("days") for e in exchanges or ()]
        eras = [(markets.get(e) or {}).get("eras", []) for e in exchanges or ()]
        if None in days or len(set(days)) != 1 or any(x != eras[0] for x in eras):
            raise ValueError(f"lag rule {self.cfg['version']}: no one lag for the leg {list(exchanges or ())}")
        return days[0], eras[0]

    def days(self, exchanges):
        """The leg's days for a row with no filing date and no era (schedule)."""
        return self.schedule(exchanges)[0]

    def load(self, client, con, exchanges, tables, sym_filter_sql, verbose=False):
        """Recompute public_epoch from filings and deadlines, then avail_epoch from any listing constraint."""
        if not self.cfg.get("first_bar"):
            self._date_rows(client, con, exchanges, tables, sym_filter_sql, verbose)
            return
        con.execute("DROP TABLE IF EXISTS _first_bars")
        try:
            self._first_bars(client, con, sym_filter_sql, verbose)
            keys = self._date_rows(client, con, exchanges, tables, sym_filter_sql, verbose)
            self._listed(con, tables, keys)
        finally:
            con.execute("DROP TABLE IF EXISTS _first_bars")

    def _first_bars(self, client, con, sym_filter_sql, verbose):
        n = query_parquet(client, f"""
            SELECT symbol, CAST(MIN(dateEpoch) AS BIGINT) AS first_epoch
            FROM stock_eod WHERE ({sym_filter_sql}) AND dateEpoch IS NOT NULL
            GROUP BY symbol""", con, "_first_bars", verbose=verbose)
        refuse_cut(client, "The plan's row cap cut the first-bar result. Missing lines would look like no bars.")
        if not n:
            raise RuntimeError("The first-bar query returned no dated bars.")

    def _listed(self, con, tables, keys):
        for t in tables:
            con.execute(f"""
                UPDATE {t} SET avail_epoch = CASE WHEN public_epoch IS NOT NULL THEN
                    GREATEST(public_epoch, COALESCE((SELECT first_epoch FROM _first_bars b
                                                     WHERE b.symbol = {t}.symbol), {2 ** 63 - 1})) END""")
        lines = con.execute(f"""
            SELECT symbol, first_epoch,
                   count(*) FILTER (WHERE first_epoch > public_epoch) AS held,
                   count(public_epoch) FILTER (WHERE first_epoch IS NULL) AS missing
            FROM ({keys}) LEFT JOIN _first_bars USING (symbol)
            GROUP BY symbol, first_epoch ORDER BY symbol""").fetchall()
        self.held_to_first_bar = sum(held for _, _, held, _ in lines)
        self.no_bars = sum(missing for _, _, _, missing in lines)
        since = utc_epoch(date.fromisoformat(self.cfg["late_from"]))
        self.late_lines = [{"symbol": s, "first_bar": utc_date(first).isoformat()}
                           for s, first, held, _ in lines if held and first >= since]

    def _date_rows(self, client, con, exchanges, tables, sym_filter_sql, verbose):
        """Date the caches and return the distinct FY rows used for all counts."""
        us = self.cfg["us"]
        if self.per_row:
            days, us_sql = self._lines(client, con, sym_filter_sql, verbose)
        else:
            d, eras = self.schedule(exchanges)
            self.exchanges, self.us = tuple(exchanges), self.us_leg(exchanges)
            days, us_sql = lag_days_sql(d, eras), sym_filter_sql if self.us else None
        con.execute("CREATE OR REPLACE TABLE lag_filed(symbol VARCHAR, period_epoch BIGINT, filed_epoch BIGINT)")
        if us_sql:
            sql = us_filed_sql(us_sql, us["window_days"], us.get("min_days", 1))
            n = query_parquet(client, sql, con, "_lag_filed_raw", verbose=verbose)
            if n:
                con.execute("INSERT INTO lag_filed SELECT symbol, period_epoch, date_diff('second', TIMESTAMP"
                            " '1970-01-01', CAST(filed AS TIMESTAMP)) FROM _lag_filed_raw")
            con.execute("DROP TABLE _lag_filed_raw")
        if self.per_row:   # a line also listed in the US but dated by another exchange
            con.execute("DELETE FROM lag_filed WHERE NOT EXISTS (SELECT 1 FROM lag_line l WHERE l.symbol ="
                        f" lag_filed.symbol AND l.exchange IN ({_sql_list(us['exchanges'])}))")
        for t in tables:
            row_days = f"(SELECT {days} FROM lag_line l WHERE l.symbol = {t}.symbol)" if self.per_row else days
            # the server's epochs are UINTEGER, where one less a later one is an error: a screen compares them freely
            con.execute(f"ALTER TABLE {t} ALTER filing_epoch TYPE BIGINT")
            con.execute(f"ALTER TABLE {t} ADD COLUMN IF NOT EXISTS avail_epoch BIGINT")
            con.execute(f"ALTER TABLE {t} ADD COLUMN IF NOT EXISTS public_epoch BIGINT")
            con.execute(f"UPDATE {t} SET public_epoch = filing_epoch + {row_days} * {LAG_DAY}")
            con.execute(f"UPDATE {t} SET public_epoch = f.filed_epoch FROM lag_filed f"
                        f" WHERE f.symbol = {t}.symbol AND f.period_epoch = {t}.filing_epoch")
            if not self.cfg.get("first_bar"):
                con.execute(f"UPDATE {t} SET avail_epoch = public_epoch")
        rows = " UNION ALL ".join(f"SELECT symbol, filing_epoch, public_epoch FROM {t}" for t in tables)
        keys = f"SELECT DISTINCT symbol, filing_epoch, public_epoch FROM ({rows})"
        by_ex = con.execute(f"SELECT {'l.exchange' if self.per_row else 'NULL'}, count(*), count(f.filed_epoch)"
                            f" FROM ({keys}) k"
                            + (" LEFT JOIN lag_line l ON l.symbol = k.symbol" if self.per_row else "") +
                            " LEFT JOIN lag_filed f ON f.symbol = k.symbol AND f.period_epoch = k.filing_epoch"
                            " GROUP BY ALL").fetchall()
        self.rows = sum(n for _, n, _ in by_ex)
        if self.per_row:
            known = self.known()
            self.exchanges = tuple(sorted(e for e, _, _ in by_ex if e in known))
            self.us = self.has_us(self.exchanges)
            self.unread = {}
            for e, n, _ in by_ex:   # no line (NULL) and an empty exchange both count as "none"
                if e not in known:
                    self.unread[e or "none"] = self.unread.get(e or "none", 0) + n
        self.us_dated = sum(d for _, _, d in by_ex) if self.us else None
        return keys

    def _lines(self, client, con, sym_filter_sql, verbose=False):
        """lag_line(symbol, exchange), each line's exchange in profile (the first by name where it has two),
        and (each row's days as SQL on l.exchange, NULL for an exchange with no entry; the US filing query's line
        filter, None when no line is on a US exchange)."""
        us = self.cfg["us"]
        n = query_parquet(client, f"SELECT symbol, exchange FROM profile WHERE {sym_filter_sql}", con,
                          "_lag_line_raw", verbose=verbose)
        con.execute("CREATE OR REPLACE TABLE lag_line(symbol VARCHAR, exchange VARCHAR)")
        if n:
            con.execute("INSERT INTO lag_line SELECT symbol, MIN(exchange) FROM _lag_line_raw GROUP BY symbol")
        con.execute("DROP TABLE _lag_line_raw")
        whens = "".join(f" WHEN '{e}' THEN {us['no_date_days']}" for e in us["exchanges"])
        whens += "".join(f" WHEN '{e}' THEN {lag_days_sql(m['days'], m.get('eras', []))}"
                         for e, m in self.cfg["markets"].items())
        us_in = _sql_list(us["exchanges"])
        has_us = con.execute(f"SELECT count(*) FROM lag_line WHERE exchange IN ({us_in})").fetchone()[0]
        return (f"(CASE l.exchange{whens} END)",
                f"({sym_filter_sql}) AND symbol IN (SELECT symbol FROM profile WHERE exchange IN ({us_in}))"
                if has_us else None)

    def block(self):
        us = self.cfg["us"]
        markets = {e: {"days": us["no_date_days"], "source": us["source"]} if e in us["exchanges"]
                   else copy.deepcopy(self.cfg["markets"][e]) for e in self.exchanges}
        counts = {"rows": self.rows, "us_filing_dated": self.us_dated}
        if self.per_row:
            counts["unread"] = dict(sorted(self.unread.items()))
        if self.cfg.get("first_bar"):
            counts.update(held_to_first_bar=self.held_to_first_bar, no_bars=self.no_bars)
        fields = ("exchanges", "filing_date", "window_days", "no_date_days", "min_days")
        block = {"version": self.cfg["version"], "rule": self.cfg["rule"],
                 "us": {k: us[k] for k in fields if k in us}, "markets": markets, "counts": counts}
        if self.cfg.get("first_bar"):
            block["late_lines"] = self.late_lines
        return block


EVENT_CAP_COLUMNS = "symbol VARCHAR, filing_epoch BIGINT, marketCap DOUBLE"   # an event study's cap cache


def undated_cap_sql(caps, symbol, day_epoch):
    """SQL, true when an event can't be sized: its line has a cap in `caps` that lr-2 can't date (no entry for the
    line's exchange, or no profile row) and that ended at least lr-2's longest wait, a US filing's window, before the
    event. A later cap says nothing about the event, and a row with no period end is no cap."""
    return (f"EXISTS (SELECT 1 FROM {caps} u WHERE u.symbol = {symbol} AND u.avail_epoch IS NULL"
            f" AND u.filing_epoch + {LAG_RULES_V2['us']['window_days']} * {LAG_DAY} <= {day_epoch})")


def fiscal_year_pair_sql(target_epoch):
    """Return the CTEs that select two fiscal years for the Piotroski F-Score, year_guard last.

    The current income row (inc_curr, rn = 1) is the latest readable one made public in the 400 days up to the rebalance.
    The prior row (inc_prev, one a line, NULL figures without a pair) is prior_fy_sql's: the latest ending 300 to 430 days
    before the current one in its reportedCurrency. For each year, take the nearest readable balance sheet within 180 days
    of its end (bal_curr and bal_prev, rn = 1), the prior one ending 300 to 430 days before the current one and in its
    currency, so one sheet never stands for both years. Match current cash flow (cf_curr, rn = 1) as the current balance
    sheet: the F-Score reads no prior cash flow. year_guard has a row for each line with a current income row: prior_guard
    is NULL when both statements pair, else the PRIOR_GUARD_REASONS reason and its statement, the income statement's first.
    target_epoch None reads every row the caches hold, however old: a live screen's rows are all public.
    """
    readable, recent = "TRUE", "TRUE"
    if target_epoch is not None:
        target_epoch = int(target_epoch)
        readable, recent = f"avail_epoch <= {target_epoch}", f"public_epoch > {target_epoch - 400 * 86400}"
    income, balance = largest_first(INCOME_FIGURES), largest_first(BALANCE_FIGURES)
    return f"""inc_curr AS (
            SELECT symbol, {", ".join(INCOME_FIGURES)}, filing_epoch, reportedCurrency,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY filing_epoch DESC,
                    {income}, reportedCurrency DESC NULLS LAST) AS rn
            FROM income_cache WHERE {readable} AND {recent}
        ),
        inc_prev AS ({prior_fy_sql("income_cache", newest_year_sql("inc_curr"), INCOME_FIGURES, income)}
        ),
        years AS (
            SELECT c.symbol, c.filing_epoch AS curr_epoch, p.prior_epoch AS prev_epoch, p.prior_guard
            FROM inc_curr c JOIN inc_prev p ON p.symbol = c.symbol
            WHERE c.rn = 1
        ),
        bal_curr AS (
            SELECT symbol, {", ".join(BALANCE_FIGURES)}, filing_epoch, reportedCurrency,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ABS(filing_epoch - y.curr_epoch),
                    {balance}, filing_epoch DESC, reportedCurrency DESC NULLS LAST) AS rn
            FROM balance_cache JOIN years y USING (symbol)
            WHERE {readable} AND ABS(filing_epoch - y.curr_epoch) < 180 * 86400
        ),
        bal_window AS (
            SELECT symbol, {", ".join(BALANCE_FIGURES)}, filing_epoch, reportedCurrency, y.prev_epoch, b.bal_ccy
            FROM balance_cache JOIN years y USING (symbol)
            JOIN (SELECT symbol, filing_epoch AS bal_epoch, reportedCurrency AS bal_ccy
                  FROM bal_curr WHERE rn = 1) b USING (symbol)
            WHERE {readable} AND ABS(filing_epoch - y.prev_epoch) < 180 * 86400
              AND filing_epoch BETWEEN b.bal_epoch - {PRIOR_FY_MAX_DAYS * 86400} AND b.bal_epoch - {PRIOR_FY_MIN_DAYS * 86400}
        ),
        bal_prev AS (
            SELECT *, ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ABS(filing_epoch - prev_epoch), {balance}) AS rn
            FROM bal_window WHERE reportedCurrency IS NOT DISTINCT FROM bal_ccy
        ),
        cf_curr AS (
            SELECT symbol, operatingCashFlow, filing_epoch,
                ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ABS(filing_epoch - y.curr_epoch), operatingCashFlow DESC NULLS LAST) AS rn
            FROM cashflow_cache JOIN years y USING (symbol)
            WHERE {readable} AND ABS(filing_epoch - y.curr_epoch) < 180 * 86400
        ),
        year_guard AS (
            SELECT y.symbol,
                CASE WHEN y.prior_guard IS NOT NULL THEN y.prior_guard || '_income'
                     WHEN p.symbol IS NOT NULL THEN NULL
                     WHEN y.symbol IN (SELECT symbol FROM bal_window) THEN '{PRIOR_GUARD_REASONS[0]}_balance'
                     ELSE '{PRIOR_GUARD_REASONS[1]}_balance' END AS prior_guard
            FROM years y LEFT JOIN bal_prev p ON p.symbol = y.symbol AND p.rn = 1
        )"""


# fiscal_year_pair_sql's rows joined: one a line WHERE ic.rn = 1, paired where g.prior_guard is NULL
FISCAL_YEAR_ROWS = """inc_curr ic
            JOIN bal_curr bc ON ic.symbol = bc.symbol AND bc.rn = 1
            JOIN cf_curr cf ON ic.symbol = cf.symbol AND cf.rn = 1
            JOIN year_guard g ON ic.symbol = g.symbol
            LEFT JOIN inc_prev ip ON ic.symbol = ip.symbol
            LEFT JOIN bal_prev bp ON ic.symbol = bp.symbol AND bp.rn = 1"""


def fiscal_year_pair_guard(counted):
    """The prior_year_guard of a topic on fiscal_year_pair_sql."""
    guard = prior_year_guard(counted, ("income", "balance"))
    guard.rule += (" The latest-row rule is the income statement's: the prior balance sheet is the one nearest the prior income "
                   f"row, under 180 days from it and {PRIOR_FY_MIN_DAYS} to {PRIOR_FY_MAX_DAYS} days before the current sheet, "
                   "in the current sheet's currency.")
    return guard


def reusable(result, exit_method, lag_rules):
    """A saved leg result a resumed run may keep: written with this exit method (none recorded is a drop run)
    under lag rules' version, so one comparison never mixes a 45-day leg with an lr-2 one."""
    return (result.get("exit_method", "drop") == exit_method
            and (result.get("lag_rule") or {}).get("version") == lag_rules["version"])
