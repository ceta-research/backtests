#!/usr/bin/env python3
"""The campaign topics' shared fixture warehouse (no network): the FMP tables their fetches read, as made-up rows.

source_db() holds, on XETRA, SIX, STO, LSE and NYSE legs, a home line, three same-ISIN twin pairs (one priced under
the 1.00 entry floor, one retired in profile, one quoted in another currency), two lines with no ISIN, a foreign
line and LSE's 0-lines, each passing every topic's screen on its latest filing at D; plus a sixth leg (OSL) of 31
ranked securities and a twin. The rows_* functions add what one topic's fetch reads beyond it. Imported by
test_domicile_dedup.py, test_screen_parity.py and (odd_kinds) test_screens.py; builds nothing on import.
"""
import functools
import os
import sys
import tempfile
from datetime import date, datetime, timedelta, timezone

import duckdb

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from bulk_rows import insert_rows  # noqa: E402
from data_utils import SUBUNIT_CURRENCY, _sql_list, get_local_currency  # noqa: E402


def ep(d):
    return int(datetime(d.year, d.month, d.day, tzinfo=timezone.utc).timestamp())


D = date(2015, 7, 1)          # rebalance; offset_days=1 -> entry window [07-02, 07-12]
BAR = date(2015, 7, 2)

# A sixth leg (no listing rule) for top-N cuts that are not `FROM (dedup) ORDER BY .. LIMIT`, and for 52-week-high,
# whose lines all tie on the signal here: 31 securities ranked S00 (largest, deepest value, lowest yield) to S30,
# and S00's twin ranked second.
SLOT_LEG, SLOT_NAMES = "OSL", [f"S{i:02d}.OL" for i in range(31)]
SLOT_LINES = [(s, i) for i, s in enumerate(SLOT_NAMES)] + [("S00B.OL", 0.5)]
LEGS = {"XETRA": ".DE", "SIX": ".SW", "STO": ".ST", "LSE": ".L", "NYSE": ""}
HOME = {"XETRA": "DE", "SIX": "CH", "STO": "SE", "LSE": "GB", "NYSE": "US"}
FOREIGN = {"XETRA": "US", "SIX": "US", "STO": "CH", "LSE": "IE", "NYSE": "IE"}  # STO/LSE/NYSE's must stay
QUOTE = {"XETRA": "EUR", "SIX": "CHF", "STO": "SEK", "LSE": "GBp", "NYSE": "USD"}
OTHER_CCY = {"XETRA": "USD", "SIX": "USD", "STO": "EUR", "LSE": "USD", "NYSE": "EUR"}


def topic_lines():
    rows = []
    for ex, sfx in LEGS.items():
        h, fo, q = HOME[ex], FOREIGN[ex], QUOTE[ex]
        rows += [(f"HOME{sfx}", ex, h, f"{h}00HOME{ex}", 50.0, True, q),
                 (f"AAA{sfx}", ex, h, f"{h}00TWIN{ex}", 0.75, True, q),     # twin priced in [0.50, 1.0)
                 (f"BBB{sfx}", ex, h, f"{h}00TWIN{ex}", 50.0, True, q),
                 (f"CCC{sfx}", ex, h, f"{h}00LIVE{ex}", 50.0, False, q),    # twin retired in profile, sorts first
                 (f"DDD{sfx}", ex, h, f"{h}00LIVE{ex}", 50.0, True, q),
                 (f"EEE{sfx}", ex, h, f"{h}00CCY{ex}", 50.0, True, OTHER_CCY[ex]),  # twin in another currency
                 (f"FFF{sfx}", ex, h, f"{h}00CCY{ex}", 50.0, True, q),
                 (f"NOI1{sfx}", ex, h, None, 50.0, True, q),                # no ISIN, two profile rows
                 (f"NOI2{sfx}", ex, h, None, 50.0, True, q),                # no ISIN: never merges with NOI1
                 (f"FRGN{sfx}", ex, fo, f"{fo}00FRGN{ex}", 50.0, True, q)]
    return rows + [("0R2V.L", "LSE", "US", "US0378331005", 50.0, True, "USD"),   # 0-lines in their home currency
                   ("0QQ6.L", "LSE", "CH", "CH00000000Q6", 50.0, True, "CHF"),
                   ("0A28.L", "LSE", "FR", "FR00000000A8", 50.0, True, "EUR"),
                   ("SMSN.L", "LSE", "KR", "US7960508882", 50.0, True, "USD"),   # USD GDR, plain ticker
                   ("NBS.L", "LSE", "GB", "GB00BBQ33664", 50.0, True, "GBP"),    # pounds, not pence
                   ("0Y4Q.L", "LSE", "GB", "IE00BDB6Q211", 50.0, True, "USD")]   # USD line profile calls GB


# Six consecutive FY filings, the newest 182 days before D: inside the 45-day lag and any filing-age cap.
FYS = [date(y, 12, 31) for y in range(2009, 2015)]


def then(prior, latest):
    return (prior,) * (len(FYS) - 1) + (latest,)       # `prior` on every earlier filing, `latest` on the newest


def rising(latest, step):
    return tuple(latest - step * k for k in reversed(range(len(FYS))))    # up by `step` a year, ending at `latest`


# FMP statement tables: column -> its value on every FY filing, or one value per filing (oldest first).
# Every line passes every topic's screen on its LATEST filing; year-on-year tests hold on every pair.
FY_TABLES = {
    "key_metrics": {
        "returnOnEquity": 0.2, "returnOnAssets": 0.1, "marketCap": 5e9, "grahamNetNet": 100.0, "currentRatio": 2.0,
        "cashConversionCycle": 40.0, "daysOfSalesOutstanding": 10.0, "daysOfInventoryOutstanding": 10.0,
        "daysOfPayablesOutstanding": 10.0, "returnOnInvestedCapital": 0.2, "freeCashFlowYield": 0.1,
        "grahamNumber": 100.0,                          # above every line's price (50.0, 0.75)
        "reportedCurrency": ""},                        # per line, see source_db
    "balance_sheet": {                                  # with income and cash flow: Piotroski 9 of 9
        "totalAssets": then(1000.0, 1050.0), "totalCurrentAssets": then(400.0, 500.0),
        "totalCurrentLiabilities": 200.0, "longTermDebt": then(100.0, 50.0),
        "totalStockholdersEquity": then(500.0, 600.0), "reportedCurrency": ""},
    "income_statement": {
        "revenue": (790.0, 800.0, 820.0, 850.0, 900.0, 1000.0),         # growth 5.9% -> 11.1%: accelerating
        "netIncome": then(80.0, 100.0), "grossProfit": then(300.0, 400.0),
        "weightedAverageShsOut": 1e12,                  # price x shares above every marketCap: dogs-of-dow sizes on the cap
        "reportedCurrency": "",
        "filingDate": ""},                              # no date: 52-week-high's NYSE leg reads each row at 105 days
    "cash_flow_statement": {
        "freeCashFlow": rising(150.0, 10.0), "operatingCashFlow": 200.0,
        "commonDividendsPaid": -50.0, "reportedCurrency": ""},          # covered 3x by free cash flow
    "financial_ratios": {
        "operatingProfitMargin": 0.2, "grossProfitMargin": 0.4, "interestCoverageRatio": 10.0,
        "priceToSalesRatio": 0.5, "priceToEarningsRatio": 5.0,          # a sixth of the dear names' 30.0
        "debtToEquityRatio": then(0.4, 0.2),            # halved in the latest year, and under every cap
        "dividendYield": rising(0.04, 0.002), "dividendPerShare": rising(1.5, 0.1), "dividendPayoutRatio": 0.3,
        "reportedCurrency": ""},
}
N_DEAR = {"Industrials": 20, "Energy": 5}     # dear names per leg: each sector's median P/E stays 30.0 under every mutant


def fy_values(sym, table, **over):
    """One row of `table` per FYS filing: FY_TABLES' values, `over` replacing columns by name."""
    return [(sym, "FY", fy, ep(fy), *(over.get(c, v[k] if isinstance(v, tuple) else v)
                                      for c, v in FY_TABLES[table].items())) for k, fy in enumerate(FYS)]


def fy_rows(src, sym, tables, **over):
    """fy_values' rows inserted in each table."""
    for table in tables:
        insert_rows(src, table, fy_values(sym, table, **over))


# pe-mean-revert: dear home lines set each sector's median P/E. Only the three columns its median reads are filled, so
# they pass no screen and rank below every line in dogs-of-dow's size cut.
DEAR = {**{c: None for t in ("key_metrics", "financial_ratios") for c in FY_TABLES[t]},
        "returnOnEquity": 0.2, "marketCap": 1e9, "priceToEarningsRatio": 30.0}


def dear_lines(src, ex, sfx, country, ccy, sector, ids, cap=DEAR["marketCap"]):
    """DEAR<sector's letter><id><sfx> on ex for each of ids: a line at P/E 30 and FY cap `cap`, with one bar, on
    FYS[0], and no price."""
    syms = [f"DEAR{sector[0]}{i:02d}{sfx}" for i in ids]
    src.execute("INSERT INTO profile (symbol, exchange, country, sector, marketCap, isActivelyTrading, currency, isAdr)"
                " SELECT unnest(?::VARCHAR[]), ?, ?, ?, ?, TRUE, ?, FALSE", [syms, ex, country, sector, cap, ccy])
    for table in ("key_metrics", "financial_ratios"):
        values = {**DEAR, "marketCap": cap, "reportedCurrency": get_local_currency([ex])}
        insert_rows(src, table, [r for sym in syms for r in fy_values(sym, table, **values)])
    src.execute("INSERT INTO stock_eod (symbol, date, dateEpoch) SELECT unnest(?::VARCHAR[]), ?, ?",
                [syms, FYS[0], ep(FYS[0])])


def clone(src):
    """A new in-memory warehouse with src's tables and rows."""
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, "src.db")
        src.execute(f"ATTACH '{path}' AS snap")
        src.execute("COPY FROM DATABASE memory TO snap")
        src.execute("DETACH snap")
        new = duckdb.connect()
        new.execute(f"ATTACH '{path}' AS snap (READ_ONLY)")
        new.execute("COPY FROM DATABASE snap TO memory")
        new.execute("DETACH snap")
    return new


def source_db():
    """The FMP tables the topics' fetches read, with every line passing every topic's screen: a copy a caller may
    change, since building the rows takes seconds and copying them doesn't."""
    return clone(_base())


@functools.lru_cache(maxsize=None)
def _base():
    src = duckdb.connect()
    src.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR, country VARCHAR, isin VARCHAR,"
                " sector VARCHAR, marketCap DOUBLE, isActivelyTrading BOOLEAN, currency VARCHAR, isAdr BOOLEAN)")
    for table, cols in FY_TABLES.items():
        src.execute(f"CREATE TABLE {table}(symbol VARCHAR, period VARCHAR, date DATE, dateEpoch BIGINT, " + ", ".join(
            f"{c} {'VARCHAR' if isinstance(v, str) else 'DOUBLE'}" for c, v in cols.items()) + ")")
    src.execute("CREATE TABLE dividend_calendar(symbol VARCHAR, date DATE, adjDividend DOUBLE)")
    src.execute("CREATE TABLE dowjones_constituent(symbol VARCHAR)")
    src.execute("CREATE TABLE stock_eod(symbol VARCHAR, date DATE, dateEpoch BIGINT, adjClose DOUBLE, volume DOUBLE,"
                " close DOUBLE)")
    # dogs-of-dow sizes a line reporting or quoted in another currency (the EEE twins) through USDxxx
    src.execute("CREATE TABLE forex_prices_daily(symbol VARCHAR, date DATE, dateEpoch BIGINT, close DOUBLE)")
    for pair, rate in (("USDEUR", 0.9), ("USDCHF", 0.95), ("USDSEK", 8.5), ("USDGBP", 0.65)):
        for day in (D - timedelta(days=1), BAR):
            src.execute("INSERT INTO forex_prices_daily VALUES (?, ?, ?, ?)", [pair, day, ep(day), rate])
    lines = [(*r, {}) for r in topic_lines()] + [
        (sym, SLOT_LEG, "NO", f"NO00SLOT{int(k):02d}", 50.0, True, "NOK",
         {"marketCap": 1e12 * (40 - k), "grahamNumber": 1000.0 - 10 * k, "dividendYield": 0.01 * (k + 1)})
        for sym, k in SLOT_LINES]
    insert_rows(src, "profile", [(sym, ex, country, isin, "Industrials", 5e9, live, ccy, False)
                                 for sym, ex, country, isin, _, live, ccy, _ in lines])
    fy = {table: [] for table in FY_TABLES}
    for sym, _, _, _, _, _, ccy, over in lines:
        # reports in its quote currency (pence -> pounds): no FX fetch, graham-net-net's x100 only
        for table in FY_TABLES:
            fy[table] += fy_values(sym, table, reportedCurrency="GBP" if ccy == "GBp" else ccy, **over)
    insert_rows(src, "dividend_calendar", [(line[0], date(y, 5, 15), 1.0 + 0.1 * (y - 2000)) for line in lines
                                           for y in range(FYS[0].year - 1, FYS[-1].year + 1)])   # raised every year
    insert_rows(src, "dowjones_constituent", [(line[0],) for line in lines if line[1] == "NYSE"])   # dogs-of-dow's US
    insert_rows(src, "stock_eod", [(line[0], day, ep(day), line[4], 1e6, line[4]) for line in lines
                                   for day in (FYS[0], BAR, date(2016, 7, 5))])   # listed before the first screen
    # A second profile row in another (cyclical) sector: cyclical-timing's and pe-mean-revert's profile_cache
    # joins fan NOI1 out.
    src.execute("INSERT INTO profile SELECT symbol, exchange, country, isin, 'Energy', marketCap,"
                " isActivelyTrading, currency, isAdr FROM profile WHERE symbol LIKE 'NOI1%'")
    for table, rows in fy.items():
        insert_rows(src, table, rows)
    for ex, sfx in LEGS.items():
        for sector, n in N_DEAR.items():
            dear_lines(src, ex, sfx, HOME[ex], QUOTE[ex], sector, range(n))
    return src


HISTORY_BARS = 100      # 52-week-high's MIN_HISTORY_ROWS: exactly enough bars
YIELD_CAP = 0.50        # dcf-discount's FCF_YIELD_MAX: a yield of exactly this is still held


def rows_graham(src, figure):
    """Match both statements to the final figure, filling missing year-end bars at 50 in major units."""
    src.execute("ALTER TABLE stock_eod ADD COLUMN IF NOT EXISTS close DOUBLE")
    src.execute(f"""
        CREATE TEMP TABLE graham_fy AS
        SELECT k.symbol, k.period, k.dateEpoch, epoch_ms(k.dateEpoch::BIGINT * 1000)::DATE AS date,
               k.reportedCurrency, CASE WHEN p.currency IN ({_sql_list(SUBUNIT_CURRENCY)}) THEN 100 ELSE 1 END AS scale,
               coalesce(e.close, 50.0 * scale) AS px, k.marketCap * scale / px AS shares,
               greatest(k.{figure}, 0) * shares AS amount
        FROM key_metrics k LEFT JOIN (SELECT DISTINCT symbol, currency FROM profile) p USING (symbol)
        LEFT JOIN stock_eod e USING (symbol, dateEpoch)
    """)
    src.execute("""CREATE OR REPLACE TABLE balance_sheet AS
        SELECT symbol, period, date, dateEpoch, reportedCurrency, amount AS totalCurrentAssets, amount AS totalAssets,
               amount AS totalStockholdersEquity, amount AS cashAndShortTermInvestments, 0::DOUBLE AS netReceivables,
               0::DOUBLE AS inventory, 0::DOUBLE AS totalLiabilities FROM graham_fy""")
    src.execute("""CREATE OR REPLACE TABLE income_statement AS
        SELECT symbol, period, date, dateEpoch, reportedCurrency, NULL::DATE AS filingDate,
               shares AS weightedAverageShsOut, amount / 22.5 AS netIncome FROM graham_fy""")
    src.execute("""INSERT INTO stock_eod (symbol, date, dateEpoch, close)
        SELECT symbol, date, dateEpoch, px FROM graham_fy ANTI JOIN stock_eod USING (symbol, dateEpoch)""")
    src.execute("DROP TABLE graham_fy")
    src.execute("""CREATE TABLE IF NOT EXISTS splits_calendar(symbol VARCHAR, dateEpoch BIGINT, numerator DOUBLE,
                   denominator DOUBLE)""")
    return src


def graham_cache(con, figure):
    """figure_basis for a test that builds the screen's caches directly: every figure within its bound."""
    con.execute(f"""CREATE TABLE figure_basis AS
        SELECT symbol, filing_epoch, reportedCurrency AS reported_ccy, 1::DOUBLE AS shares,
               greatest(max({figure}), 0)::DOUBLE AS bound, NULL::DOUBLE AS total, NULL::DOUBLE AS year_close,
               NULL::DOUBLE AS year_adj, NULL::STRUCT(day BIGINT, ratio DOUBLE, count DOUBLE)[] AS splits
        FROM metrics_cache GROUP BY 1, 2, 3""")


def rows_52wh(src, bars=HISTORY_BARS):
    """`bars` daily bars ending at D-1 with close = high: every line is at its 52-week high and ranks by the
    tie-break (larger market cap, then symbol). adjClose runs lower, by more on S29, where it also stood twice
    as high early on: a signal read from adjClose ranks S29 last. Plus the
    columns its universe rules (ur-4) read, industry among them, none of which removes a line here."""
    rule_columns(src, version=4)
    src.execute("INSERT INTO stock_eod (symbol, date, dateEpoch, adjClose, volume)"
                " SELECT symbol, date - CAST(i AS INTEGER), dateEpoch - 86400 * i, adjClose, volume"
                f" FROM stock_eod, range(2, {bars + 2}) t(i) WHERE date = ?", [BAR])
    for col in ("close", "high"):
        src.execute(f"ALTER TABLE stock_eod ADD COLUMN IF NOT EXISTS {col} DOUBLE")
    src.execute("UPDATE stock_eod SET close = adjClose * CASE WHEN symbol = ? THEN 2 ELSE 1.25 END", [SLOT_NAMES[29]])
    src.execute("UPDATE stock_eod SET high = close")
    src.execute("UPDATE stock_eod SET adjClose = adjClose * 2 WHERE symbol = ? AND date < ?",
                [SLOT_NAMES[29], D - timedelta(days=bars // 2)])


def leg_currency(src, table):
    """Every line of `table` reports in its leg's currency."""
    for ex in (*LEGS, SLOT_LEG):
        src.execute(f"UPDATE {table} SET reportedCurrency = ? WHERE symbol IN"
                    " (SELECT symbol FROM profile WHERE exchange = ?)", [get_local_currency([ex]), ex])


def rule_columns(src, version=1):
    """Add the columns read by this universe rules version, keeping any existing ADR flags."""
    for col, typ in (("companyName", "VARCHAR"), ("cik", "VARCHAR"), ("isFund", "BOOLEAN"), ("isEtf", "BOOLEAN")):
        src.execute(f"ALTER TABLE profile ADD COLUMN {col} {typ}")
    if version >= 2:
        src.execute("ALTER TABLE profile ADD COLUMN IF NOT EXISTS isAdr BOOLEAN")
    if version >= 4:
        src.execute("ALTER TABLE profile ADD COLUMN industry VARCHAR")


def odd_kinds(stem):
    """The lines a screen must not list, from a four-letter stem (symbol, profile columns): a warrant, a preferred, a
    SPAC unit and a SPAC right (each read by its ticker), a fund (read by its profile flag) and CHKEL, a warrant only
    the screens' hand list names."""
    return [(f"{stem}-WT", {}), (f"{stem}-PA", {}), (f"{stem}U", {"exchange": "NASDAQ"}),
            (f"{stem}R", {"exchange": "NASDAQ"}), (f"{stem}F", {"isFund": True}),
            ("CHKEL", {"exchange": "NASDAQ", "companyName": "Chesapeake Energy Corporation"})]


def rows_dcf(src, latest=YIELD_CAP):
    """Free cash flow yield `latest` on the newest filing and 60%, over the cap, on every earlier one. Every line
    reports in its leg's currency: the currency rule keeps the twin quoted in another one."""
    for col in ("isFund", "isEtf"):
        src.execute(f"ALTER TABLE profile ADD COLUMN {col} BOOLEAN DEFAULT FALSE")
    leg_currency(src, "cash_flow_statement")
    src.execute("UPDATE cash_flow_statement AS c SET freeCashFlow = k.marketCap * CASE WHEN c.date = ? THEN ?"
                " ELSE 0.60 END FROM key_metrics AS k WHERE k.symbol = c.symbol AND k.date = c.date",
                [FYS[-1], latest])


def rows_defensive(src, first="Utilities"):
    """Every line in a defensive sector (`first`), NOI1's second profile row in another: sector_map fans NOI1 out.
    Plus the columns the universe rules read (defensive-quality), none of which removes or drops a line here."""
    src.execute("UPDATE profile SET sector = CASE sector WHEN 'Energy' THEN 'Healthcare' ELSE ? END", [first])
    rule_columns(src)
    src.execute("ALTER TABLE cash_flow_statement ADD COLUMN netDividendsPaid DOUBLE")


def rows_asset_growth(src, latest_ccy=None):
    """The columns asset-growth's universe rules read, and balance sheets in the leg's currency, so each line's
    newest filing pairs with the one before. latest_ccy: the newest filing reports in it instead (a switch)."""
    rule_columns(src)
    leg_currency(src, "balance_sheet")
    if latest_ccy:
        src.execute("UPDATE balance_sheet SET reportedCurrency = ? WHERE date = ?", [latest_ccy, FYS[-1]])


def rows_fcf(src, latest_ccy=None):
    """The columns fcf-conversion's universe rules read, and cash-flow and income rows in the leg's currency, so
    each line's cash-flow row pairs with its income row. latest_ccy: the newest cash-flow row reports in it
    instead, so it pairs with no income row."""
    rule_columns(src)
    leg_currency(src, "cash_flow_statement")
    leg_currency(src, "income_statement")
    if latest_ccy:
        src.execute("UPDATE cash_flow_statement SET reportedCurrency = ? WHERE date = ?", [latest_ccy, FYS[-1]])


def rows_dg(src, flat=False):
    """The columns dividend-growth's fetch reads that the shared fixture lacks: ur-4's profile columns, the raw
    dividend beside adjDividend (equal), an empty splits_calendar and the cash-flow rows' reportedCurrency. flat:
    the last complete year's dividend down to the year before's, so no line's streak reaches the rebalance."""
    rule_columns(src, version=4)
    leg_currency(src, "cash_flow_statement")
    src.execute("ALTER TABLE dividend_calendar ADD COLUMN dividend DOUBLE")
    if flat:
        src.execute("UPDATE dividend_calendar SET adjDividend = adjDividend - 0.1 WHERE year(date) = ?", [D.year - 1])
    src.execute("UPDATE dividend_calendar SET dividend = adjDividend")
    src.execute("CREATE TABLE splits_calendar(symbol VARCHAR, date DATE, dateEpoch BIGINT, numerator DOUBLE,"
                " denominator DOUBLE)")


def rows_ry(src, latest_ccy=None):
    """The columns rising-yield's universe rules (ur-6) read, ratios and cash-flow rows in the leg's currency, and
    each FY's dividends paid at its yield times its cap, so a line quoted in another currency agrees with the yield
    rule. latest_ccy: the newest ratios row reports in it instead, so its first hop pairs with no row."""
    rule_columns(src, version=4)
    leg_currency(src, "financial_ratios")
    leg_currency(src, "cash_flow_statement")
    src.execute("ALTER TABLE cash_flow_statement ADD COLUMN netDividendsPaid DOUBLE")
    src.execute("UPDATE cash_flow_statement c SET commonDividendsPaid = -r.dividendYield * k.marketCap"
                " FROM financial_ratios r, key_metrics k WHERE r.symbol = c.symbol AND r.dateEpoch = c.dateEpoch"
                " AND k.symbol = c.symbol AND k.dateEpoch = c.dateEpoch")
    if latest_ccy:
        src.execute("UPDATE financial_ratios SET reportedCurrency = ? WHERE date = ?", [latest_ccy, FYS[-1]])


def rows_checks(src):
    """The tables data check M reads beside the fixture's own: EPS on the income rows, and no unadjusted bars or
    splits, so check M finds no evidence against any FY cap and the floors read marketCap."""
    src.execute("ALTER TABLE income_statement ADD COLUMN IF NOT EXISTS eps DOUBLE")
    src.execute("UPDATE income_statement SET eps = netIncome / weightedAverageShsOut")
    src.execute("CREATE TABLE IF NOT EXISTS stock_prices_non_split_adjusted_daily(symbol VARCHAR, date DATE,"
                " dateEpoch BIGINT, adjClose DOUBLE, volume DOUBLE)")
    src.execute("CREATE TABLE IF NOT EXISTS splits_calendar(symbol VARCHAR, date DATE, dateEpoch BIGINT,"
                " numerator DOUBLE, denominator DOUBLE)")


# What a screen needs that the shared fixture lacks. Each topic runs on its own source_db() plus these rows.
WAVE3_ROWS = {"52-week-high": rows_52wh, "dcf-discount": rows_dcf, "defensive-quality": rows_defensive,
              "asset-growth": rows_asset_growth, "fcf-conversion": rows_fcf, "dividend-growth": rows_dg,
              "rising-yield": rows_ry, "graham-net-net": functools.partial(rows_graham, figure="grahamNetNet"),
              "graham-number": functools.partial(rows_graham, figure="grahamNumber")}


def wave3_source(topic, rows=None):
    src = source_db()
    (rows or WAVE3_ROWS[topic])(src)
    return src
