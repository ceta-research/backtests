#!/usr/bin/env python3
"""Offline check of data_utils' shared screen inputs (no network): FY rows and the yield rule's inputs.

The latest readable FY row wins even when its checked cap fails. Test each age boundary,
the raw cap and figure tie-breaks, and check M's join on both symbol and fiscal year.

prior_fy_sql pairs each company's current FY row with its latest row min_days to max_days before it, in the same
reportedCurrency (NULL matches NULL). On typed rows, with UINTEGER and BIGINT epochs: a row 300 days back pairs and one
299 days back doesn't; 430 pairs and 431 doesn't; of two rows in the window the later wins; a later row in another
currency doesn't stop an earlier one in the current row's currency from pairing; a window holding rows only in another
currency is currency_switch, an empty one no_prior_in_window; a NULL currency pairs with NULL and not with USD; a tie on
one day goes to the `order` argument; each current line gives one row, carrying the asked columns; and a second hop
from the first hop's prior row reaches the year before it. Without min_days and max_days the window is 300 to 430.
year_chain_sql takes one such hop a year from each line's newest row: every hop is measured from the row the one before
it paired, the first year that doesn't pair gives the reason, with its hop when there is more than one, and a line keeps its
row and the years before the break. Two rows of one newest day go to `order`, then to USD before EUR.
prior_year_guard names each reason per statement, in order, and states its count's population, and
fiscal_year_pair_guard is that of an F-Score's two statements, with the balance sheet's own rule; record_unpaired writes
the lines whose prior_guard holds a reason, once each, and does nothing without a guard.

load_paid_cache reads each FY row's dividends paid (commonDividendsPaid, else netDividendsPaid when that is zero or
null) with its reportedCurrency, and leaves a typed empty table when the query returns no bytes. load_line_ccy keeps
each line's first non-null profile currency. yield_row_sql joins one FY row to its own dividends paid (the largest
|paid| on that symbol and period end) and raw cap (the largest), takes the cash-flow row's currency before the
fallback, and drops the row by yield_rule_sql's reasons. yield_drop writes the record UniverseRules.yield_drops keeps.

Each mutant of data_utils.py must fail a check on a wrong value.

Usage:
    python scripts/test_screen_inputs.py [repo root]
"""
import os
import sys
import tempfile
from datetime import date, timedelta

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
DU_PATH = os.path.join(ROOT, "data_utils.py")
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import data_utils as du   # noqa: E402
import test_data_checks as tdc   # noqa: E402  (its fake clients and topic_from_text)
from bulk_rows import insert_rows   # noqa: E402

C = date(2020, 3, 31)          # the current rows' period end
DAY = 86400


def ep(d):
    return int(du.utc_epoch(d))


def back(days):
    return C - timedelta(days=days)


# symbol: (current row's currency, [(days back, value, currency), ...]), the prior pair wanted (days back, value) or
# the reason wanted
PAIRS = {
    "AT300": ("USD", [(300, 1.0, "USD")], (300, 1.0)),
    "AT299": ("USD", [(299, 1.0, "USD")], "no_prior_in_window"),
    "AT430": ("USD", [(430, 1.0, "USD")], (430, 1.0)),
    "AT431": ("USD", [(431, 1.0, "USD")], "no_prior_in_window"),
    "LATEST": ("USD", [(400, 1.0, "USD"), (330, 2.0, "USD")], (330, 2.0)),
    "OTHERLATER": ("USD", [(400, 1.0, "USD"), (330, 2.0, "EUR")], (400, 1.0)),
    "SWITCH": ("CNY", [(365, 1.0, "HKD")], "currency_switch"),
    "EMPTY": ("USD", [(100, 1.0, "USD"), (700, 1.0, "USD")], "no_prior_in_window"),
    "NULLNULL": (None, [(365, 3.0, None)], (365, 3.0)),
    "NULLUSD": (None, [(365, 3.0, "USD")], "currency_switch"),
    "TIE": ("USD", [(365, 1.0, "USD"), (365, 5.0, "USD")], (365, 5.0)),
}


def pair_con(epoch_type):
    con = duckdb.connect()
    con.execute(f"CREATE TABLE fy(symbol VARCHAR, filing_epoch {epoch_type}, v DOUBLE, reportedCurrency VARCHAR)")
    for s, (ccy, rows, _) in PAIRS.items():
        con.execute("INSERT INTO fy VALUES (?, ?, 9.0, ?)", [s, ep(C), ccy])
        for d, v, c in rows:
            con.execute("INSERT INTO fy VALUES (?, ?, ?, ?)", [s, ep(back(d)), v, c])
    return con


CURRENT = (f"SELECT symbol, filing_epoch AS curr_epoch, reportedCurrency AS curr_ccy FROM fy "
           f"WHERE filing_epoch = {ep(C)}")


def pair_failures(mod, epoch_type):
    con = pair_con(epoch_type)
    f = []
    sql = mod.prior_fy_sql("fy", CURRENT, ("v", "reportedCurrency"), "v DESC NULLS LAST", 300, 430)
    if ";" in sql:
        f.append("prior_fy_sql carries a ';'")
    rows = con.execute(f"SELECT symbol, prior_epoch, v, prior_guard FROM ({sql}) ORDER BY symbol").fetchall()
    got = {r[0]: r[1:] for r in rows}
    if len(rows) != len(PAIRS) or set(got) != set(PAIRS):
        f.append(f"{epoch_type}: one row per current line wanted, got {[r[0] for r in rows]}")
    for s, (_, _, want) in PAIRS.items():
        if s not in got:
            continue
        pe, v, why = got[s]
        if isinstance(want, tuple):
            if (pe, v, why) != (ep(back(want[0])), want[1], None):
                f.append(f"{epoch_type} {s}: paired {pe} {v} {why}, want {want}")
        elif (pe, v, why) != (None, None, want):
            f.append(f"{epoch_type} {s}: {pe} {v} {why}, want {want}")
    # a second hop, from the first hop's prior row, in the current row's currency
    hop1 = mod.prior_fy_sql("fy", CURRENT, ("reportedCurrency",), "v DESC NULLS LAST", 300, 430)
    con.execute("INSERT INTO fy VALUES ('AT300', ?, 7.0, 'USD'), ('AT300', ?, 8.0, 'EUR')",
                [ep(back(300 + 365)), ep(back(300 + 330))])
    hop2 = mod.prior_fy_sql("fy", f"SELECT symbol, prior_epoch AS curr_epoch, reportedCurrency AS curr_ccy "
                                  f"FROM ({hop1}) WHERE prior_guard IS NULL", ("v",), "v DESC NULLS LAST", 300, 430)
    two = con.execute(f"SELECT symbol, prior_epoch, v, prior_guard FROM ({hop2}) WHERE symbol = 'AT300'").fetchall()
    if two != [("AT300", ep(back(665)), 7.0, None)]:
        f.append(f"{epoch_type}: second hop {two}")
    if mod.prior_fy_sql("fy", CURRENT, ("v",), "v DESC") != mod.prior_fy_sql("fy", CURRENT, ("v",), "v DESC", 300, 430):
        f.append("the default window isn't 300 to 430 days")
    return f


# year_chain_sql over three years. symbol: ([(days back, value, currency), ...] from the newest on, the values wanted, the
# reason wanted). One line a hop's edge, a break at each hop, and newest rows that tie.
CHAINS = {
    "WHOLE": ([(0, 9.0, "USD"), (365, 8.0, "USD"), (730, 7.0, "USD"), (1095, 6.0, "USD")], (9.0, 8.0, 7.0, 6.0), None),
    "LONGEST": ([(0, 9.0, "USD"), (430, 8.0, "USD"), (860, 7.0, "USD"), (1290, 6.0, "USD")], (9.0, 8.0, 7.0, 6.0), None),
    "SHORTEST": ([(0, 9.0, "USD"), (300, 8.0, "USD"), (600, 7.0, "USD"), (900, 6.0, "USD")], (9.0, 8.0, 7.0, 6.0), None),
    "NULLS": ([(0, 9.0, None), (365, 8.0, None), (730, 7.0, None), (1095, 6.0, None)], (9.0, 8.0, 7.0, 6.0), None),
    "LATER": ([(0, 9.0, "USD"), (365, 8.0, "USD"), (670, 5.0, "USD"), (730, 7.0, "USD"), (1035, 6.0, "USD")],
              (9.0, 8.0, 5.0, 6.0), None),
    "BEHIND": ([(0, 9.0, "USD"), (365, 8.0, "USD"), (700, 5.0, "EUR"), (730, 7.0, "USD"), (1095, 6.0, "USD")],
               (9.0, 8.0, 7.0, 6.0), None),
    "ALONE": ([(0, 9.0, "USD")], (9.0, None, None, None), "no_prior_in_window_fy1"),
    "HOP2_299": ([(0, 9.0, "USD"), (365, 8.0, "USD"), (664, 7.0, "USD")], (9.0, 8.0, None, None), "no_prior_in_window_fy2"),
    "HOP2_431": ([(0, 9.0, "USD"), (365, 8.0, "USD"), (796, 7.0, "USD")], (9.0, 8.0, None, None), "no_prior_in_window_fy2"),
    "HOP3_NONE": ([(0, 9.0, "USD"), (365, 8.0, "USD"), (730, 7.0, "USD"), (1161, 6.0, "USD")], (9.0, 8.0, 7.0, None),
                  "no_prior_in_window_fy3"),
    "HOP1_EUR": ([(0, 9.0, "USD"), (365, 8.0, "EUR"), (730, 7.0, "USD"), (1095, 6.0, "USD")], (9.0, None, None, None),
                 "currency_switch_fy1"),
    "HOP2_EUR": ([(0, 9.0, "USD"), (365, 8.0, "USD"), (730, 7.0, "EUR"), (1095, 6.0, "USD")], (9.0, 8.0, None, None),
                 "currency_switch_fy2"),
    "HOP3_NULL": ([(0, 9.0, "USD"), (365, 8.0, "USD"), (730, 7.0, "USD"), (1095, 6.0, None)], (9.0, 8.0, 7.0, None),
                  "currency_switch_fy3"),
    "TIE_CCY": ([(0, 9.0, "EUR"), (0, 9.0, "USD"), (365, 8.0, "USD"), (730, 7.0, "USD"), (1095, 6.0, "USD")],
                (9.0, 8.0, 7.0, 6.0), None),
    "TIE_CCY_TOO": ([(0, 9.0, "USD"), (0, 9.0, "EUR"), (365, 8.0, "USD"), (730, 7.0, "USD"), (1095, 6.0, "USD")],
                    (9.0, 8.0, 7.0, 6.0), None),
    "TIE_VALUE": ([(0, 9.0, "USD"), (0, 9.5, "EUR"), (365, 8.0, "EUR"), (730, 7.0, "EUR"), (1095, 6.0, "EUR")],
                  (9.5, 8.0, 7.0, 6.0), None),
}


def chain_failures(mod, epoch_type):
    con, f = duckdb.connect(), []
    con.execute(f"CREATE TABLE fy(symbol VARCHAR, filing_epoch {epoch_type}, v DOUBLE, reportedCurrency VARCHAR)")
    insert_rows(con, "fy", [(s, ep(back(d)), v, c) for s, (rows, _, _) in CHAINS.items() for d, v, c in rows])
    for years in (3, 1):
        ctes = mod.year_chain_sql("src", ("v",), "v DESC NULLS LAST", years)
        cols = ", ".join(f"v_{i}" for i in range(years + 1))
        rows = con.execute(f"WITH src AS (SELECT * FROM fy), {ctes} SELECT symbol, {cols}, prior_guard FROM year_chain"
                           " ORDER BY symbol").fetchall()
        want = []
        for s, (_, values, why) in sorted(CHAINS.items()):
            one = why[:-4] if why and why.endswith("_fy1") else None    # one year has no hop to name
            want.append((s, *values[:years + 1], why if years > 1 else one))
        f += [f"{epoch_type}, {years} years: {g}, want {w}" for g, w in zip(rows, want) if g != w]
        if len(rows) != len(want):
            f.append(f"{epoch_type}, {years} years: {len(rows)} rows for {len(want)} lines")
    if mod.year_chain_sql("src", ("v",), "v DESC") != mod.year_chain_sql("src", ("v",), "v DESC", 1):
        f.append("a chain's default isn't one year")
    return f


def guard_failures(mod):
    f, day = [], date(2020, 7, 1)
    plain, both = mod.prior_year_guard("the lines POP"), mod.prior_year_guard("the lines POP", ("income", "balance"))
    want = {"currency_switch": 0, "no_prior_in_window": 0}
    if plain.block()["by_reason"] != want or list(both.reasons) != [f"{w}_{s}" for s in ("income", "balance") for w in want]:
        f.append(f"guard reasons {plain.reasons} {both.reasons}")
    for g in (plain, both):
        rule = g.block()["rule"]
        if any(t not in rule for t in ("the lines POP", "300", "430", "reportedCurrency", *want)):
            f.append(f"guard rule {rule!r}")
    one, three = mod.prior_year_guard("the lines POP", years=1), mod.prior_year_guard("the lines POP", years=3)
    if one.block() != plain.block() or list(three.reasons) != [f"{w}_fy{h}" for h in (1, 2, 3) for w in want]:
        f.append(f"guard reasons by year {one.reasons} {three.reasons}")
    if any(t not in three.block()["rule"] for t in ("the lines POP", "3 earlier years", "_fy1", *want)):
        f.append(f"guard rule {three.block()['rule']!r}")
    pair = mod.fiscal_year_pair_guard("the lines POP")
    if pair.reasons != both.reasons or any(t not in pair.block()["rule"] for t in ("the lines POP", "nearest", "180", *want)):
        f.append(f"F-Score guard {pair.reasons} {pair.block()['rule']!r}")
    con = duckdb.connect()
    rows = "SELECT * FROM (VALUES ('A', NULL), ('B', 'currency_switch'), ('B', 'currency_switch'), " \
           "('C', 'no_prior_in_window'), ('D', 'currency_switch')) t(symbol, prior_guard) WHERE symbol <> ?"
    for other in ("A", "D"):   # a date screened again replaces its count: 2 switches, then 1
        mod.record_unpaired(plain, con, rows, [other], day)
    if plain.block()["by_period"] != [{"rebalance_date": "2020-07-01", "currency_switch": 1, "no_prior_in_window": 1}]:
        f.append(f"record_unpaired {plain.block()['by_period']}")
    mod.record_unpaired(plain, con, rows + " AND symbol = 'A'", ["D"], day)   # none left: a count of 0, not the old one
    if plain.block()["by_period"] != [{"rebalance_date": "2020-07-01", "currency_switch": 0, "no_prior_in_window": 0}]:
        f.append(f"record_unpaired with no line {plain.block()['by_period']}")
    mod.record_unpaired(None, None, "not SQL", [], day)
    return f


class _Rows(tdc.FakeClient):
    """A fake client whose cash_flow_statement holds the given rows."""

    def __init__(self, rows):
        src = duckdb.connect()
        src.execute("CREATE TABLE cash_flow_statement(symbol VARCHAR, dateEpoch BIGINT, period VARCHAR, "
                    "commonDividendsPaid DOUBLE, netDividendsPaid DOUBLE, reportedCurrency VARCHAR)")
        src.executemany("INSERT INTO cash_flow_statement VALUES (?, ?, ?, ?, ?, ?)", rows)
        super().__init__(src)


PAID_ROWS = [("A", 100, "FY", -5.0, -6.0, "USD"), ("B", 100, "FY", 0.0, -7.0, "EUR"),
             ("C", 100, "FY", None, -8.0, "JPY"), ("D", 100, "Q1", -9.0, -9.0, "USD"),
             ("E", 100, "FY", -1.0, -1.0, "USD")]


def paid_failures(mod):
    f = []
    con = duckdb.connect()
    n = mod.load_paid_cache(_Rows(PAID_ROWS), con, "symbol IN ('A', 'B', 'C', 'D')")
    got = con.execute("SELECT symbol, filing_epoch, paid, reportedCurrency FROM paid_cache ORDER BY symbol").fetchall()
    if (n, got) != (3, [("A", 100, -5.0, "USD"), ("B", 100, -7.0, "EUR"), ("C", 100, -8.0, "JPY")]):
        f.append(f"paid_cache {n} {got}")
    empty = duckdb.connect()
    src = duckdb.connect()
    src.execute("CREATE TABLE cash_flow_statement(symbol VARCHAR, dateEpoch BIGINT, period VARCHAR, "
                "commonDividendsPaid DOUBLE, netDividendsPaid DOUBLE, reportedCurrency VARCHAR)")
    n = mod.load_paid_cache(tdc.EmptyBytesClient(src), empty, "1=1")
    cols = [(r[0], r[1]) for r in empty.execute("DESCRIBE paid_cache").fetchall()]
    if (n, cols) != (0, [("symbol", "VARCHAR"), ("filing_epoch", "BIGINT"), ("paid", "DOUBLE"),
                         ("reportedCurrency", "VARCHAR")]):
        f.append(f"empty paid_cache {n} {cols}")
    con = duckdb.connect()
    mod.load_line_ccy(con, [{"symbol": "A", "currency": None}, {"symbol": "A", "currency": "USD"},
                            {"symbol": "B", "currency": None}, {"symbol": "C", "currency": "SEK"},
                            {"symbol": "C", "currency": "EUR"}])
    got = con.execute("SELECT symbol, currency FROM line_ccy ORDER BY symbol").fetchall()
    if got != [("A", "USD"), ("B", None), ("C", "EUR")]:
        f.append(f"line_ccy {got}")
    return f


# symbol: (vendor yield, line currency, ratios currency, [(paid, its currency)], [caps]), the reason wanted, the
# reporting currency wanted, the paid and cap the row reads
ROWS = {
    "SAME": (0.03, "USD", "USD", [(-3e7, "USD")], [1e9], None, "USD", -3e7, 1e9),
    "CROSSOK": (0.03, "HKD", "CNY", [(-3e7, "CNY")], [1e9], None, "CNY", -3e7, 1e9),
    "CROSSOUT": (0.03, "HKD", "CNY", [(-1e7, "CNY")], [1e9], "cross_currency", "CNY", -1e7, 1e9),
    "BIGGEST": (0.03, "HKD", "CNY", [(-1e6, "CNY"), (-3e7, "CNY")], [1e9], None, "CNY", -3e7, 1e9),
    "MAXCAP": (0.03, "HKD", "CNY", [(-3e7, "CNY")], [2e8, 1e9], None, "CNY", -3e7, 1e9),
    "CFCCY": (0.03, "USD", "USD", [(-1e7, "CAD")], [1e9], "cross_currency", "CAD", -1e7, 1e9),
    "NOPAID": (0.03, "HKD", "CNY", [], [1e9], "unverifiable", "CNY", None, 1e9),
    "CEILING": (0.30, "USD", "USD", [(-3e8, "USD")], [1e9], "above_ceiling", "USD", -3e8, 1e9),
    "BANDOUT": (0.03, "USD", "USD", [(-1e7, "USD")], [1e9], None, "USD", -1e7, 1e9),          # 3x paid / cap
    "BANDNOPAID": (0.03, "USD", "USD", [], [1e9], None, "USD", None, 1e9),
    "SUBUNIT": (0.03, "GBp", "GBP", [(-1e7, "GBP")], [1e9], None, "GBP", -1e7, 1e9),         # pence: the same currency
}
# with same_band (0.5, 2): the reasons that change (a same-currency row outside it); cross-currency rows keep theirs
SAME_BAND = (0.5, 2.0)
BAND_WANT = {"BANDOUT": "same_currency", "SUBUNIT": "same_currency"}


def row_failures(mod):
    con = duckdb.connect()
    con.execute(mod.PAID_CACHE_DDL)
    con.execute("CREATE TABLE metrics_cache(symbol VARCHAR, filing_epoch BIGINT, marketCap DOUBLE)")
    con.execute("CREATE TABLE fr(symbol VARCHAR, filing_epoch BIGINT, dividendYield DOUBLE, reportedCurrency VARCHAR)")
    con.execute("CREATE TABLE line_ccy(symbol VARCHAR, currency VARCHAR)")
    for s, (v, lc, rc, paid, caps, *_r) in ROWS.items():
        con.execute("INSERT INTO fr VALUES (?, 100, ?, ?)", [s, v, rc])
        con.execute("INSERT INTO line_ccy VALUES (?, ?)", [s, lc])
        for p, c in paid:
            con.execute("INSERT INTO paid_cache VALUES (?, 100, ?, ?)", [s, p, c])
        con.execute("INSERT INTO paid_cache VALUES (?, 200, -9e9, 'USD')", [s])   # another year's row
        for cap in caps:
            con.execute("INSERT INTO metrics_cache VALUES (?, 100, ?)", [s, cap])
        con.execute("INSERT INTO metrics_cache VALUES (?, 200, 5.0)", [s])
    f = []
    for band in (None, SAME_BAND):
        joins, report_ccy, rule = mod.yield_row_sql("0", "fr.symbol", "fr.filing_epoch", "fr.dividendYield",
                                                    "fr.reportedCurrency", **({"same_band": band} if band else {}))
        got = con.execute(f"""
            WITH {mod.YIELD_INPUT_CTES}
            SELECT fr.symbol, {rule}, {report_ccy}, cf0.paid, mc0.marketCap
            FROM fr {joins}
            LEFT JOIN line_ccy lc ON lc.symbol = fr.symbol
        """).fetchall()
        if len(got) != len(ROWS):
            f.append(f"yield rows {len(got)}, want {len(ROWS)} (a join fans out)")
        for s, why, rc, p, cap in got:
            want = (BAND_WANT.get(s, ROWS[s][5]) if band else ROWS[s][5], *ROWS[s][6:])
            if (why, rc, p, cap) != want:
                f.append(f"yield row {s} (band {band}): {why} {rc} {p} {cap}, want {want}")
    return f


def drop_failures(mod):
    d = date(2025, 7, 1)
    row = ("AAA", "cross_currency", ep(date(2024, 12, 31)), 0.08123456, -3.33333333e7, 1.0e9, "HKD", "CNY")
    want = {"rebalance_date": "2025-07-01", "symbol": "AAA", "reason": "cross_currency", "fy": "2024-12-31",
            "vendor_yield": 0.0812346, "paid_yield": 0.0333333, "trade_ccy": "HKD", "report_ccy": "CNY"}
    f = []
    if mod.yield_drop(d, *row) != want:
        f.append(f"yield_drop {mod.yield_drop(d, *row)}")
    ur = mod.UniverseRules()
    ur.yield_drops([row], d)
    if ur.drops != [want]:
        f.append(f"UniverseRules.yield_drops {ur.drops}")
    return f


def latest_failures(mod):
    with duckdb.connect() as con:
        # OLD became available after the age cutoff but was already public before it.
        # TIE's newest filing is public by the rebalance and still awaits its first bar.
        con.execute("""CREATE TABLE metrics_cache AS SELECT * FROM (VALUES
            ('TIE', 50,  60,  60, 2000, 9), ('TIE', 95,  99, 101, 800, 8),
            ('TIE', 70, 100, 100,  300, 6), ('TIE', 70, 100, 100, 400, NULL),
            ('TIE', 70, 100, 100,  400, 2), ('TIE', 70, 100, 100, 400, 3),
            ('RAW', 70,  80,  80,  500, 7), ('OLD', 69,  79,  99, 600, 4),
            ('OUT', 65,  90,  90,  900, 5), ('OUT', 85,  97,  97, 700, 1)
        ) AS m(symbol, filing_epoch, public_epoch, avail_epoch, marketCap, roe)""")
        con.execute("ALTER TABLE metrics_cache ADD COLUMN reportedCurrency VARCHAR DEFAULT 'USD'")
        mod.empty_cap_check(con)
        con.execute("""INSERT INTO cap_check(symbol, filing_epoch, rule, cap_div) VALUES
            ('TIE', 70, 'divide', 4), ('RAW', 60, 'divide', 2), ('OUT', 85, 'ineligible', NULL)""")
        sql = mod.checked_metrics_sql("roe")
        got = con.execute(f"""SELECT symbol, filing_epoch, marketCap, cap_used, roe
                              FROM ({sql}) WHERE rn = 1 ORDER BY symbol""", [100]).fetchall()
        f = []
        if got != [("OLD", 69, 600, 600, 4), ("OUT", 85, 700, None, 1),
                   ("RAW", 70, 500, 500, 7), ("TIE", 70, 400, 100, 3)]:
            f.append(f"latest checked rows: {got}")
        for sql, lower, want in (
                (mod.latest_fy_sql("metrics_cache", "roe", "roe DESC", "public"), 80, ["OUT", "TIE"]),
                (mod.checked_metrics_sql(age="public"), 80, ["OUT", "TIE"]),
                (mod.checked_metrics_sql(age="filing"), 70, ["OUT", "RAW", "TIE"])):
            got = con.execute(f"SELECT symbol FROM ({sql}) WHERE rn = 1 ORDER BY symbol", [100, lower]).fetchall()
            if [s for s, in got] != want:
                f.append(f"FY lower bound {lower}: {got}, want {want}")
        return f


def unit_failures(mod):
    f = []
    for t in ("UINTEGER", "BIGINT"):
        f += pair_failures(mod, t) + chain_failures(mod, t)
    return f + guard_failures(mod) + latest_failures(mod) + paid_failures(mod) + row_failures(mod) + drop_failures(mod)


# name: (old, new); every `old` must occur once in data_utils.py
MUTANTS = {
    "the cutoff day excluded": ("WHERE {prefix}avail_epoch <= ?{lower}", "WHERE {prefix}avail_epoch < ?{lower}"),
    "a day of lookahead": ("WHERE {prefix}avail_epoch <= ?{lower}", "WHERE {prefix}avail_epoch <= ? + 1{lower}"),
    "public age inclusive": ("{prefix}public_epoch > ?", "{prefix}public_epoch >= ?"),
    "age measured from availability": ("{prefix}public_epoch > ?", "{prefix}avail_epoch > ?"),
    "read before the first bar": ("WHERE {prefix}avail_epoch <= ?{lower}", "WHERE {prefix}public_epoch <= ?{lower}"),
    "filing age exclusive": ("{prefix}filing_epoch >= ?", "{prefix}filing_epoch > ?"),
    "oldest FY first": ("{prefix}filing_epoch DESC, {order}", "{prefix}filing_epoch ASC, {order}"),
    "figure before cap": ('("marketCap", *figures, "reportedCurrency")', '(*figures, "marketCap", "reportedCurrency")'),
    "lowest figure first": ('m.{name} DESC NULLS LAST', 'm.{name} ASC NULLS LAST'),
    "another FY's adjustment": ("cc.symbol = m.symbol AND cc.filing_epoch = m.filing_epoch", "cc.symbol = m.symbol"),
    "unchecked rows lost": ("LEFT JOIN cap_check cc ON cc.symbol = m.symbol", "JOIN cap_check cc ON cc.symbol = m.symbol"),
    "lower bound 301 days": ("t.filing_epoch <= cur.curr_epoch - {lo}", "t.filing_epoch < cur.curr_epoch - {lo} - 86400"),
    "lower bound exclusive": ("t.filing_epoch <= cur.curr_epoch - {lo}", "t.filing_epoch < cur.curr_epoch - {lo}"),
    "upper bound exclusive": ("t.filing_epoch >= cur.curr_epoch - {hi}", "t.filing_epoch > cur.curr_epoch - {hi}"),
    "no upper bound": ("AND t.filing_epoch >= cur.curr_epoch - {hi}", ""),
    "days swapped": ("lo, hi = int(min_days) * 86400, int(max_days) * 86400",
                     "hi, lo = int(min_days) * 86400, int(max_days) * 86400"),
    "the earliest row in the window": ("ORDER BY w.filing_epoch DESC, {order}", "ORDER BY w.filing_epoch ASC, {order}"),
    "the order argument ignored": ("ORDER BY w.filing_epoch DESC, {order}", "ORDER BY w.filing_epoch DESC"),
    "no currency test": ("WHERE w.reportedCurrency IS NOT DISTINCT FROM w.curr_ccy", "WHERE TRUE"),
    "currency test with =": ("WHERE w.reportedCurrency IS NOT DISTINCT FROM w.curr_ccy",
                             "WHERE w.reportedCurrency = w.curr_ccy"),
    "a switch recorded as no prior": ("WHEN cur.symbol IN (SELECT symbol FROM win) THEN '{switch}'",
                                      "WHEN FALSE THEN '{switch}'"),
    "the reasons swapped": ("switch, none = PRIOR_GUARD_REASONS", "none, switch = PRIOR_GUARD_REASONS"),
    "every row in the window kept": ("FROM cur LEFT JOIN pick p ON p.symbol = cur.symbol AND p.rn = 1",
                                     "FROM cur LEFT JOIN pick p ON p.symbol = cur.symbol"),
    "a later year measured from the newest": ('f"SELECT symbol, prior_epoch AS curr_epoch, ',
                                             'f"SELECT symbol, (SELECT MAX(filing_epoch) FROM fy0) AS curr_epoch, '),
    "the newest year's currency tie flipped": ("reportedCurrency DESC NULLS LAST) AS rn\n                FROM {source})",
                                               "reportedCurrency ASC NULLS LAST) AS rn\n                FROM {source})"),
    "the newest year's order ignored": ("ORDER BY filing_epoch DESC, {order},\n                    reportedCurrency DESC",
                                        "ORDER BY filing_epoch DESC,\n                    reportedCurrency DESC"),
    "a line with a break dropped": ('f"LEFT JOIN fy{h} ON', 'f"JOIN fy{h} ON'),
    "the hop never named": ("if years > 1 else", "if years > 9 else"),
    "the hop named for one year": ("if years > 1 else", "if years > 0 else"),
    "the guard's hops unnamed": ('reasons = [f"{reason}_fy{hop}" for hop', 'reasons = [f"{reason}" for hop'),
    "common paid only": ("COALESCE(NULLIF(commonDividendsPaid, 0), netDividendsPaid) AS paid",
                         "commonDividendsPaid AS paid"),
    "zero common paid kept": ("COALESCE(NULLIF(commonDividendsPaid, 0), netDividendsPaid) AS paid",
                              "COALESCE(commonDividendsPaid, netDividendsPaid) AS paid"),
    "quarterly rows read": ("        WHERE period = 'FY'\n          AND {sym_sql}", "        WHERE {sym_sql}"),
    "the empty result left untyped": ("    if not count:   # query_parquet's empty-result placeholder has none of the columns\n"
                                      "        con.execute(\"DROP TABLE paid_cache\")\n",
                                      "    if False:\n        con.execute(\"DROP TABLE paid_cache\")\n"),
    "the last currency kept": ('key=lambda r: (r["symbol"], r["currency"] is None, str(r["currency"]))',
                               'key=lambda r: (r["symbol"], r["currency"] is not None, str(r["currency"]))'),
    "the smallest paid read": ("PARTITION BY symbol, filing_epoch ORDER BY ABS(paid) DESC NULLS LAST",
                               "PARTITION BY symbol, filing_epoch ORDER BY ABS(paid) ASC NULLS LAST"),
    "the smallest cap read": ("MAX(marketCap) AS marketCap FROM metrics_cache", "MIN(marketCap) AS marketCap FROM metrics_cache"),
    "paid joined on symbol alone": ("{cf}.symbol = {symbol} AND {cf}.filing_epoch = {epoch}", "{cf}.symbol = {symbol}"),
    "cap joined on symbol alone": ("{mc}.symbol = {symbol} AND {mc}.filing_epoch = {epoch}", "{mc}.symbol = {symbol}"),
    "the fallback currency first": ('rc = f"COALESCE({cf}.reportedCurrency, {report_ccy})"',
                                    'rc = f"COALESCE({report_ccy}, {cf}.reportedCurrency)"'),
    "the drop's year from the rebalance": ('"fy": utc_date(fy_epoch).isoformat()', '"fy": target_date.isoformat()'),
    "the drop's paid yield unrounded": ('"paid_yield": _sig(paid_yield(paid, cap))', '"paid_yield": paid_yield(paid, cap)'),
    "the band on cross-currency rows too": (" WHEN {t} = {r} AND {paid} <> 0 AND {cap} > 0", " WHEN {paid} <> 0 AND {cap} > 0"),
    "the band's bounds swapped": ("NOT BETWEEN {same_band[0]} AND {same_band[1]}",
                                  "NOT BETWEEN {same_band[1]} AND {same_band[0]}"),
    "the band left off the row": ("trade_ccy, rc, same_band)", "trade_ccy, rc)"),
    "the band on by default": ('trade_ccy="lc.currency", same_band=None):', 'trade_ccy="lc.currency", same_band=(0.5, 2)):'),
}


def main():
    with open(DU_PATH) as fh:
        src = fh.read()
    base = unit_failures(du)
    if base:
        print("test_screen_inputs: FAIL", base)
        sys.exit(1)
    survived, errored = [], []
    with tempfile.TemporaryDirectory() as tmp:
        for i, (name, (old, new)) in enumerate(MUTANTS.items()):
            if src.count(old) != 1:
                print(f"test_screen_inputs: FAIL (mutant anchor found {src.count(old)} times: {name})")
                sys.exit(1)
            try:
                got = unit_failures(tdc.topic_from_text(src.replace(old, new), tmp, f"screen_mutant_{i}"))
            except Exception as e:   # a mutant that breaks the module's import or its SQL
                got = [f"error: {type(e).__name__}: {e}"]
            if not got:
                survived.append(name)
            elif all(f.startswith("error:") for f in got):
                errored.append(name)
    if survived or errored:
        print("test_screen_inputs: FAIL (mutants survived:", survived, "; caught only by an error:", errored, ")")
        sys.exit(1)
    print(f"test_screen_inputs: PASS ({len(PAIRS)} pairing lines on two epoch types and a second hop, "
          f"{len(CHAINS)} chains, {len(PAID_ROWS)} cash-flow rows, {len(ROWS)} yield rows; {len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
