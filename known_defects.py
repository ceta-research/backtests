"""Leave known bad price rows out of a backtest and report the affected days."""

from collections import defaultdict
from contextlib import contextmanager, nullcontext
from datetime import date, datetime, timedelta

from known_defect_ranges import RANGES


_EPOCH = date(1970, 1, 1)
_UNTRADED = "(volume IS NULL OR volume <= 0)"


def _price_day(columns):
    if "symbol" in columns and ("adjclose" in columns or "close" in columns):
        return next((c for c in ("trade_epoch", "trade_date", "dateepoch") if c in columns), None)


def _day(value):
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if isinstance(value, str):
        return date.fromisoformat(value[:10])
    return _EPOCH + timedelta(days=int(value // 86400))


def _day_sql(column, dtype):
    if dtype == "TIMESTAMP WITH TIME ZONE":
        return f"timezone('UTC', {column})::DATE"
    if dtype == "DATE" or dtype.startswith("TIMESTAMP") or dtype == "VARCHAR":
        return f"{column}::DATE"
    # DuckDB's integer division truncates toward zero, including before 1970.
    epoch = f"floor({column})::BIGINT" if dtype in ("FLOAT", "DOUBLE") or dtype.startswith("DECIMAL") else column
    days = f"{epoch} // 86400 - ({epoch} % 86400 < 0)::INT"
    return f"DATE '1970-01-01' + ({days})::INT"


def _by_symbol():
    rules = defaultdict(list)
    for i, item in enumerate(RANGES):
        span = i, _day(item["first"]), _day(item["last"]), item["rows"] == "all"
        for symbol in item["symbols"]:
            rules[symbol].append(span)
    return rules


def _quote(symbol):
    return "'" + symbol.replace("'", "''") + "'"


def _untraded_days(client, pending):
    spans = {}
    for (symbol, day), index in pending.items():
        key = symbol, index
        first, last = spans.get(key, (day, day))
        spans[key] = min(first, day), max(last, day)
    clauses = []
    for (symbol, _), (first, last) in spans.items():
        lo = (first - _EPOCH).days * 86400
        hi = ((last - _EPOCH).days + 1) * 86400
        clauses.append(f"(symbol = {_quote(symbol)} AND dateEpoch >= {lo} AND dateEpoch < {hi})")
    sql = f"""
        SELECT DISTINCT symbol, {_day_sql("dateEpoch", "BIGINT")} AS trade_date
        FROM stock_eod WHERE {_UNTRADED} AND ({" OR ".join(clauses)})
    """
    return {(r["symbol"], _day(r["trade_date"])) for r in client.query(sql, strict=True)}


def _matches(bars, rules, client):
    """Match keys of (symbol, day) with an optional flag for a bar that did not trade."""
    matches, pending = {}, {}
    for key in bars:
        symbol, day = key[:2]
        if day is None:
            continue
        untraded = key[2] if len(key) == 3 else None
        for i, first, last, take_all in rules[symbol]:
            if not first <= day <= last:
                continue
            if take_all or untraded:
                matches[key] = i
                break
            if untraded is None:
                # Keep the first untraded range and any later unconditional match as a fallback.
                pending.setdefault(key, i)
    if pending:
        for key in _untraded_days(client, pending) & pending.keys():
            matches[key] = pending[key]
    return matches


@contextmanager
def _transaction(con):
    con.execute("BEGIN TRANSACTION")
    try:
        yield
        con.execute("COMMIT")
    except BaseException:
        con.execute("ROLLBACK")
        raise


def _record(con, matches):
    con.execute("""
        CREATE TABLE IF NOT EXISTS known_defects_left_out (
            range_no INTEGER, id VARCHAR, first_day VARCHAR, last_day VARCHAR, row_rule VARCHAR,
            symbol VARCHAR, trade_day DATE, PRIMARY KEY (range_no, symbol, trade_day)
        )
    """)
    days = defaultdict(set)
    for key, i in matches.items():
        days[i].add(key[:2])
    for i, pairs in days.items():
        item = RANGES[i]
        symbols, dates = zip(*pairs)
        con.execute("INSERT OR IGNORE INTO known_defects_left_out SELECT ?, ?, ?, ?, ?, unnest(?), unnest(?)",
                    [i, item["id"], item["first"], item["last"], item["rows"], symbols, dates])


def leave_out(con, table, client, record=None):
    """Remove covered price rows and record each excluded day once on the leg's connection."""
    columns = {name.lower(): dtype for name, dtype, *_ in con.execute(f"DESCRIBE {table}").fetchall()}
    column = _price_day(columns)
    if not column or not RANGES:
        return
    rules = _by_symbol()
    symbols = ", ".join(map(_quote, rules))
    if not symbols or not con.execute(f"SELECT 1 FROM {table} WHERE symbol IN ({symbols}) LIMIT 1").fetchone():
        return

    fields = f"symbol, {_day_sql(column, columns[column])}"
    if "volume" in columns:
        fields += f", {_UNTRADED}"
    bars = con.execute(f"SELECT DISTINCT {fields} FROM {table} WHERE symbol IN ({symbols})").fetchall()
    matches = _matches(bars, rules, client)
    if not matches:
        return

    record = record or con
    values = list(zip(*matches))
    params = ", ".join("unnest(?)" for _ in values)
    with _transaction(record), _transaction(con) if con is not record else nullcontext():
        _record(record, matches)
        con.execute(f"DELETE FROM {table} WHERE ({fields}) IN (SELECT {params})", values)


def leave_out_rows(rows, client, record=None):
    """Return the original price dictionaries in order, skipping covered rows."""
    if not rows or not RANGES:
        return rows
    rules = _by_symbol()
    bars = {}
    for i, row in enumerate(rows):
        if row.get("symbol") not in rules:
            continue
        columns = {name.lower(): name for name in row}
        column = _price_day(columns)
        if not column or row[columns[column]] is None:
            continue
        key = row["symbol"], _day(row[columns[column]])
        if "volume" in columns:
            volume = row[columns["volume"]]
            key += (volume is None or volume <= 0,)
        bars[i] = key
    matches = _matches(bars.values(), rules, client)
    if not matches:
        return rows
    if record is not None:
        with _transaction(record):
            _record(record, matches)
    return [row for i, row in enumerate(rows) if bars.get(i) not in matches]


def results_block(con):
    """Summarize distinct days by range and symbol in the order the ranges were applied."""
    if not hasattr(con, "execute"):
        return {}
    if not con.execute("SELECT 1 FROM duckdb_tables() WHERE table_name = 'known_defects_left_out'").fetchone():
        return {}
    counts = con.execute("""
        SELECT range_no, id, first_day, last_day, row_rule, symbol, count(*)
        FROM known_defects_left_out GROUP BY ALL ORDER BY range_no, symbol
    """).fetchall()
    blocks = {}
    for i, name, first, last, rows, symbol, count in counts:
        if i not in blocks:
            blocks[i] = {"id": name, "first": first, "last": last, "rows": rows, "symbols": {}}
        blocks[i]["symbols"][symbol] = count
    return {"known_defects": list(blocks.values())} if blocks else {}
