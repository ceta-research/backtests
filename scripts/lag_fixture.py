"""The made-up warehouse the lag-rule topic test runs a topic's own fetch on (scripts/test_lag_topics.py).

A test names the rows its scenario needs (`universe` builds a leg's profile, FY rows and daily bars). `Warehouse`
builds each table from them, then lets the topic's SQL tell it the rest: a table or column the SQL reads and the
rows didn't name is added, and the query runs again. An added number column is filled from a hash of its row's
symbol, date, name and the warehouse's seed, scaled by its name (`fill_sql`), so one fixture serves every topic's
fetch without a schema per topic, and the same rows and seed give the same warehouse. test_data_checks.FakeClient
runs the topic's SQL on it (`execute`). Builds nothing on import.
"""
import copy
import re

import duckdb
from data_utils import LAG_RULES_V2, LagRule, utc_epoch as ep
from test_data_checks import weekdays

TEXT = ("symbol", "exchange", "period", "date", "filingDate", "acceptedDate", "reportedCurrency", "currency", "isin",
        "cik", "companyName", "sector", "industry", "country", "calendarYear", "fiscalYear", "exchangeShortName",
        "asset", "targetedSymbol", "transactionDate", "gradingCompany", "previousGrade", "newGrade", "action", "removedTicker",
        "addedSecurity", "removedSecurity", "dateAdded", "dateFirstAdded")
FLAGS = ("isActivelyTrading", "isFund", "isEtf", "isAdr")
FY_TABLES = ("key_metrics", "financial_ratios", "income_statement", "balance_sheet", "cash_flow_statement",
             "cash_flow_statement_growth")
NO_TABLE = re.compile(r"Table with name (\w+) does not exist")
NO_ALIASED = re.compile(r'Table "(\w+)" does not have a column named "(\w+)"')
NO_COLUMN = re.compile(r'(?:Referenced column|Column) "(\w+)" (?:not found|referenced that exists in the SELECT clause)')
SOURCE = re.compile(r"\b(?:FROM|JOIN)\s+(\w+)(?:\s+(?:AS\s+)?(\w+))?", re.I)
KEYWORDS = {"where", "on", "join", "left", "right", "inner", "outer", "cross", "group", "order", "qualify", "limit",
            "using", "union", "window", "having", "full", "natural", "semi", "anti", "positional", "asof", "to"}
MONEY = re.compile(r"(?i)cap|revenue|income|assets|liabilit|equity|debt|cash|value|ebit|profit|expense|sales|"
                   r"shares|Shs|capex|expenditure|dividendsPaid|inventor|receivable|payable|stock|flow|earnings|interest|"
                   r"goodwill|intangible|tax|depreciation|amortization|investment|cost")
RATE = re.compile(r"(?i)yield|margin|growth|return|roe|roa|roic|roce|percent|payout")
MULTIPLE = re.compile(r"(?i)ratio|To[A-Z]|PerShare|multiple|days")


def col_type(name):
    """A column's type by its name: VARCHAR or BOOLEAN for the names above, UINTEGER for an epoch as the server
    stores it (one epoch less a later one is an error, not a negative number), else DOUBLE."""
    if name in TEXT:
        return "VARCHAR"
    if name in FLAGS:
        return "BOOLEAN"
    return "UINTEGER" if name.lower().endswith("epoch") else "DOUBLE"


def fill_sql(name, keys, seed):
    """The SQL that fills number column `name` on a row, from a hash of the row's keys, the name and seed: a yield,
    margin, return or growth rate in [-0.1, 0.4), a multiple (a ratio, a per-share figure) in [0.2, 20), money in
    [1e8, 1e11), a volume in [1e5, 1e7), anything else in [0.2, 20)."""
    u = f"(hash({', '.join(keys)}, '{name}', {seed}) % 1000003) / 1000003.0"
    if RATE.search(name):
        return f"(-0.1 + 0.5 * {u})"
    if MULTIPLE.search(name):
        return f"(0.2 * pow(100, {u}))"
    if MONEY.search(name):
        return f"(1e8 * pow(1000, {u}))"
    if name.lower() == "volume":
        return f"(1e5 * pow(100, {u}))"
    return f"(0.2 * pow(100, {u}))"


def sql_value(v):
    """A Python value as a DuckDB literal."""
    if v is None:
        return "NULL"
    if isinstance(v, bool):
        return "TRUE" if v else "FALSE"
    if isinstance(v, (int, float)):
        return repr(v)
    return "'" + str(v).replace("'", "''") + "'"


def fy_rows(symbol, period_end, filed=None, currency="USD", shape=None):
    """{table: [row]} of one FY row per FY table for symbol at period_end, income_statement's with its filing date;
    shape(table, symbol, period_end), if given, returns more columns for a table's row."""
    row = {"symbol": symbol, "period": "FY", "date": period_end.isoformat(), "dateEpoch": ep(period_end),
           "reportedCurrency": currency, "calendarYear": str(period_end.year), "fiscalYear": str(period_end.year)}
    out = {t: [dict(row)] for t in FY_TABLES}
    out["income_statement"][0].update(filingDate=filed and filed.isoformat(), acceptedDate=filed and filed.isoformat())
    if shape:
        for t, rs in out.items():
            rs[0].update(shape(t, symbol, period_end))
    return out


def universe(symbols, exchange, period_ends, filed, start, end, currency="USD", shape=None):
    """{table: rows} for one leg: a profile line per symbol, FY rows at each of period_ends (filed: (symbol,
    period end) -> its filing date, or None; shape: as fy_rows), and a bar each weekday from start to end, its close
    a walk from 10."""
    rows = {"profile": [{"symbol": s, "exchange": exchange, "exchangeShortName": exchange, "currency": currency,
                         "isActivelyTrading": True, "isFund": False, "isEtf": False, "isAdr": False,
                         "isin": "XX" + s.rjust(10, "0"), "companyName": f"Company {s}", "country": "US",
                         "sector": ("Industrials", "Technology", "Utilities")[i % 3], "industry": "Machinery"}
                        for i, s in enumerate(symbols)]}
    for s in symbols:
        for pe in period_ends:
            for t, rs in fy_rows(s, pe, filed(s, pe), currency, shape).items():
                rows.setdefault(t, []).extend(rs)
    rows["stock_eod"] = [{"symbol": s, "date": d.isoformat(), "dateEpoch": ep(d)} for s in symbols
                         for d in weekdays(start, end)]
    return rows


def fixture_lag(exchanges, days=45):
    """lr-2 with an entry of `days` for each of `exchanges` it doesn't know: a fixture's made-up legs keep the lag
    their rows were written for, and every real exchange keeps lr-2's own entry."""
    cfg = copy.deepcopy(LAG_RULES_V2)
    known = set(cfg["markets"]) | set(cfg["us"]["exchanges"])
    cfg["markets"].update({e: {"days": days, "source": "made-up test exchange"} for e in sorted(set(exchanges) - known)})
    return cfg


def readable_after(con, tables, days):
    """Each FY row of `tables` readable `days` after its period end: the avail_epoch a hand-built cache needs."""
    for t in tables:
        con.execute(f"ALTER TABLE {t} ADD COLUMN avail_epoch BIGINT")
        con.execute(f"UPDATE {t} SET avail_epoch = filing_epoch::BIGINT + {days * 86400}")


class PeriodEndLag:
    """Stands in for the lag rule in a topic's fetch (lag=): each FY row readable `days` after its period end, so a
    selection test's rows keep the meaning they had under a fixed lag."""

    def __init__(self, days):
        self.days = days

    def load(self, client, con, exchanges, tables, sym_filter_sql, verbose=False):
        readable_after(con, tables, self.days)


def leg_block(con, exchanges, table="metrics_cache"):
    """The lag_rule block lr-2 writes for a leg with no US line and no unread row, its rows counted from table."""
    rows = con.execute(f"SELECT COUNT(*) FROM (SELECT DISTINCT symbol, filing_epoch FROM {table})").fetchone()[0]
    return LagRule(LAG_RULES_V2, exchanges=tuple(sorted(exchanges)), rows=rows, unread={}).block()


class Warehouse:
    """An in-memory warehouse of `rows` ({table: [row dict, ...]}) that grows to fit the SQL it is asked, its added
    number columns filled from `seed`. stock_eod's prices are a walk per symbol from the seed."""

    def __init__(self, rows, seed=0):
        self.con, self.seed = duckdb.connect(), seed
        for table, rs in rows.items():
            cols = list(dict.fromkeys(c for r in rs for c in r))
            self.con.execute(f"CREATE TABLE {table}(" + ", ".join(f'"{c}" {col_type(c)}' for c in cols) + ")")
            if rs:
                self.con.execute(f"INSERT INTO {table} VALUES " + ", ".join(
                    "(" + ", ".join(sql_value(r.get(c)) for c in cols) + ")" for r in rs))
        if "stock_eod" in rows:
            self._walk()

    def _walk(self):
        """stock_eod's close, adjClose, open, high and low: a walk from 10 per symbol, each day's step in
        [-2.5%, +2.5%) from the seed; volume from fill_sql."""
        for c in ("close", "adjClose", "open", "high", "low", "volume"):
            if c not in self._columns("stock_eod"):
                self.con.execute(f'ALTER TABLE stock_eod ADD COLUMN "{c}" DOUBLE')
        step = f"(hash(symbol, date, 'step', {self.seed}) % 1000003) / 1000003.0 * 0.05 - 0.025"
        self.con.execute(f"""CREATE OR REPLACE TEMP TABLE _walk AS SELECT symbol, date,
            10 * exp(SUM(ln(1 + {step})) OVER (PARTITION BY symbol ORDER BY date)) AS px FROM stock_eod""")
        self.con.execute("""UPDATE stock_eod SET close = w.px, adjClose = w.px, open = w.px, high = w.px * 1.01,
            low = w.px * 0.99 FROM _walk w WHERE w.symbol = stock_eod.symbol AND w.date = stock_eod.date""")
        self._fill("stock_eod", "volume")

    def _fill(self, table, col):
        """Fill col's NULLs in table: an epoch from the row's date, a number from fill_sql; text stays NULL."""
        kind, have = col_type(col), self._columns(table)
        if kind == "UINTEGER" and "date" in have:
            expr = "epoch(CAST(date AS DATE))"
        elif kind == "DOUBLE":
            expr = fill_sql(col, [k for k in ("symbol", "date", "period") if k in have], self.seed)
        else:
            return
        self.con.execute(f'UPDATE {table} SET "{col}" = {expr} WHERE "{col}" IS NULL')

    def _sources(self, sql):
        """{alias or name: table} for each table the SQL reads."""
        out = {}
        for table, alias in SOURCE.findall(sql):
            out[table] = table
            if alias and alias.lower() not in KEYWORDS:
                out[alias] = table
        return out

    def _grow(self, sql, err):
        """Add the table or column the error names; False when it names neither. A column named without an alias
        goes to the first table in the SQL's order that lacks it, so a column a subquery needs belongs in the test's
        rows."""
        if m := NO_TABLE.search(err):
            self.con.execute(f"CREATE TABLE {m.group(1)}(symbol VARCHAR)")
            return True
        if m := NO_ALIASED.search(err):
            table, col = self._sources(sql).get(m.group(1), m.group(1)), m.group(2)
        elif m := NO_COLUMN.search(err):
            col = m.group(1)
            tables = [t for t in dict.fromkeys(self._sources(sql).values())
                      if t in self._tables() and col not in self._columns(t)]
            if not tables:
                return False
            table = tables[0]
        else:
            return False
        self.con.execute(f'ALTER TABLE {table} ADD COLUMN "{col}" {col_type(col)}')
        self._fill(table, col)
        return True

    def _tables(self):
        return {r[0] for r in self.con.execute("SELECT table_name FROM information_schema.tables").fetchall()}

    def _columns(self, table):
        return {r[0] for r in self.con.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_name = ?", [table]).fetchall()}

    def execute(self, sql):
        """The SQL's cursor, after growing the warehouse to fit it."""
        for _ in range(500):
            try:
                return self.con.execute(sql)
            except (duckdb.CatalogException, duckdb.BinderException) as e:
                if not self._grow(sql, str(e)):
                    raise
        raise RuntimeError("the warehouse kept growing past 500 tables and columns")
