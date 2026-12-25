#!/usr/bin/env python3
"""Scan held lines for ticker reuse, changes of fiscal-year CIK and diverging prices on namesake lines.

Usage: python scripts/instrument_scan.py RESULTS.json [RESULTS.json ...] [--json OUT]
Each run queries the warehouse with CR_API_KEY. A finding left for review gives exit code 1.
"""
import argparse
import hashlib
import json
import os
import sys
import tempfile
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from same_bars_scan import held_lines, rules   # noqa: E402
from split_check import MAX_SQL, grouped, spans, sql_list   # noqa: E402


def _same_cik(symbol, day, company, detail=""):
    """Record a filing where the company continues under a different CIK."""
    evidence = f"The fiscal-year CIK changes at the {day} filing. The bars and company name continue for {company}."
    return symbol, "cik", day, "same", evidence + detail


REVIEWED = (
    _same_cik("AU", "2026-03-26", "AngloGold Ashanti plc"),
    _same_cik("B", "2025-12-31", "Barrick", " Earlier rows carry Barnes Group's CIK."),
    _same_cik("BBU-UN.TO", "2026-03-31", "Brookfield Business"),
    _same_cik("CLB", "2026-03-23", "Core Laboratories"),
    _same_cik("CLMT", "2026-02-27", "Calumet"),
    _same_cik("CODI", "2026-02-27", "Compass Diversified"),
    _same_cik("CUK", "2026-01-27", "Carnival plc and Carnival Corporation, one group"),
    _same_cik("HHH", "2026-02-19", "Howard Hughes"),
    _same_cik("LGF", "2026-05-07", "Lionsgate", " The bars go back to 2016-12-08."),
    _same_cik("NVRI", "2026-02-24", "Enviri"),
    _same_cik("TEN", "2025-12-31", "Tsakos", " Earlier rows carry Tenneco's CIK."),
    *((s, "reuse", day, "same", f"After a gap, the same company's bars resume on {day}.")
      for s, day in (("GATEWAY.NS", "2022-03-22"), ("INS.DE", "2023-06-06"), ("MINT-R.BK", "2007-12-28"))),
    *((s, "reuse", day, "reused", f"Two companies used {s}, each with its own bars and rows. The new bars start {day}.")
      for s, day in (("2698.HK", "2026-07-07"), ("3308.HK", "2026-07-30"), ("ALU.AX", "2026-08-05"),
                     ("SMDS.L", "2026-12-07"), ("PMZ-UN.TO", "2022-01-05"))),
    ("ECHO", "cik", "2026-03-02", "reused", "Echo Global Logistics used ECHO to 2021-11-22 and EchoStar from "
                                           "2026-06-22. Each has its own bars and rows."),
)


def holds(res):
    """List each held symbol, rebalance day and actual exit bar or last possible pricing day."""
    out = []
    for row in res["period_data"]:
        exits = {h["symbol"]: h["exit_bar"][:10] for h in row.get("holdings_full") or [] if h.get("exit_bar")}
        for symbol, reb, _, _, end in spans({"period_data": [row]}):
            out.append((symbol, reb, exits.get(symbol, end)))
    return sorted(out)


COLUMNS = ("signal", "symbol", "last_old", "first_new", "note")
QUERY = """
WITH held AS (
    SELECT UNNEST([{symbols}]) AS symbol
), profiles AS (
    SELECT symbol, exchange, UPPER(TRIM(companyName)) AS company, TRY_CAST(ipoDate AS DATE) AS ipo
    FROM profile
), pairs AS (
    SELECT a.symbol, b.symbol AS twin
    FROM profiles a JOIN held USING (symbol)
    JOIN profiles b ON a.exchange = b.exchange AND a.company = b.company AND a.symbol <> b.symbol
    WHERE a.company <> ''
), bars AS (
    SELECT symbol, CAST(date AS DATE) AS d, MAX(close) AS price, MAX(volume) AS volume
    FROM stock_eod
    WHERE close > 0 AND symbol IN (SELECT symbol FROM held UNION ALL SELECT twin FROM pairs)
    GROUP BY symbol, d
), traded AS (
    SELECT symbol, d, LAG(d) OVER (PARTITION BY symbol ORDER BY d) AS prev
    FROM bars JOIN held USING (symbol)
    WHERE volume > 0
), fiscal AS (
    SELECT symbol, CAST(date AS DATE) AS d, TRY_CAST(filingDate AS DATE) AS filed, TRY_CAST(cik AS BIGINT) AS issuer
    FROM income_statement JOIN held USING (symbol)
    WHERE period = 'FY'
), annual AS (
    SELECT * FROM fiscal WHERE issuer > 0
    QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, d ORDER BY filed DESC NULLS LAST, issuer DESC) = 1
), changes AS (
    SELECT *, LAG(d) OVER years AS prev, LAG(issuer) OVER years AS old_issuer
    FROM annual
    WINDOW years AS (PARTITION BY symbol ORDER BY d)
), shared AS (
    SELECT p.symbol, p.twin, a.d, LAG(a.d) OVER days AS prev,
           a.price / b.price BETWEEN 0.998 AND 1.002 AS agrees,
           ABS(LN(a.price / LAG(a.price) OVER days)) AS own_move,
           ABS(LN(b.price / LAG(b.price) OVER days)) AS twin_move
    FROM pairs p JOIN bars a ON a.symbol = p.symbol
    JOIN bars b ON b.symbol = p.twin AND b.d = a.d
    WINDOW days AS (PARTITION BY p.symbol, p.twin ORDER BY a.d)
), matches AS (
    SELECT *, COUNT(*) OVER prior_days AS n_before, AVG(agrees::INT) OVER prior_days AS rate_before,
              COUNT(*) OVER next_days AS n_after, AVG(agrees::INT) OVER next_days AS rate_after
    FROM shared
    WINDOW prior_days AS (PARTITION BY symbol, twin ORDER BY d ROWS BETWEEN 250 PRECEDING AND 1 PRECEDING),
           next_days AS (PARTITION BY symbol, twin ORDER BY d ROWS BETWEEN CURRENT ROW AND 119 FOLLOWING)
), signals AS (
    SELECT 'reuse' AS signal, symbol, prev AS last_old, d AS first_new, 'IPO date ' || ipo AS note
    FROM traded JOIN profiles USING (symbol)
    WHERE d - prev >= 60 AND ipo > prev AND ipo <= d + 10
    UNION ALL
    SELECT 'cik', symbol, prev, GREATEST(d, filed), 'CIK ' || old_issuer || ' to ' || issuer
    FROM changes WHERE issuer <> old_issuer
    UNION ALL
    SELECT 'twin', symbol, prev, d, 'Closes diverge from ' || twin
    FROM matches
    WHERE NOT agrees AND own_move >= 0.15 AND own_move > twin_move
      AND n_before >= 60 AND rate_before >= 0.90
      AND n_after >= 20 AND rate_after <= 0.50
    QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol, twin ORDER BY d) = 1
)
SELECT signal, symbol, last_old::VARCHAR AS last_old, first_new::VARCHAR AS first_new, note FROM signals
"""


def _query(group):
    """Build one query for the group's held lines and their possible twins."""
    return (QUERY.format(symbols=sql_list([s for s, in group])),)


def fetch_sql(symbols, max_len=None):
    """Give each held symbol one query group within the character limit."""
    items = {(s,) for s in symbols}
    limit = MAX_SQL if max_len is None else max_len
    return [sql for sql, in grouped(items, _query, limit)] if items else []


def findings(client, symbols):
    """Fetch and validate all groups, then return distinct findings in column order."""
    rows = set()
    for sql in fetch_sql(symbols):
        try:
            answer = client.query(sql, verbose=False, timeout=900, memory_mb=16384, threads=6, strict=True)
        except Exception as exc:
            raise ValueError(f"Instrument query failed: {exc}") from exc
        if not isinstance(answer, list):
            raise ValueError("Expected a list of instrument findings")
        for row in answer:
            if not isinstance(row, dict) or set(row) != set(COLUMNS):
                raise ValueError(f"Expected an instrument finding with columns {COLUMNS}")
            if not all(isinstance(v, str) for v in row.values()):
                raise ValueError("Expected text in every instrument finding column")
            rows.add(tuple(row[k] for k in COLUMNS))
    return [dict(zip(COLUMNS, row)) for row in sorted(rows)]


def _line_checks(positions, starts, ends):
    """Flag each rebalance outside the line's recorded days."""
    left = []
    for symbol, reb, _ in positions:
        if symbol in starts and reb < starts[symbol]:
            left.append(dict(symbol=symbol, signal="line_start", last_old=reb, first_new=starts[symbol],
                             note=f"Rebalanced on {reb}", why="Held before the first own day"))
        if symbol in ends and reb > ends[symbol]:
            left.append(dict(symbol=symbol, signal="line_end", last_old=ends[symbol], first_new=reb,
                             note=f"Rebalanced on {reb}", why="Held after the last own day"))
    return left


def judge(res, rows):
    """Separate findings left for review from those covered by a line end or a dated review."""
    starts, ends, _, _ = rules(res)
    positions = holds(res)
    left, covered = _line_checks(positions, starts, ends), []
    by_symbol = defaultdict(list)
    for symbol, reb, exit_day in positions:
        by_symbol[symbol].append((reb, exit_day))
    reviews = {(s, k, d): (v, e) for s, k, d, v, e in REVIEWED}
    for row in rows:
        symbol, signal, day = row["symbol"], row["signal"], row["first_new"]
        exits = [end for reb, end in by_symbol[symbol] if reb < day]
        if not exits:
            continue
        verdict, evidence = reviews.get((symbol, signal, day), (None, None))
        ended = symbol in ends and ends[symbol] < day
        if verdict == "same":
            covered.append(dict(row, why=evidence))
        elif max(exits) >= day and not (signal == "cik" and ended):
            left.append(dict(row, why=f"A hold reaches {max(exits)} across the switch"))
        elif ended:
            covered.append(dict(row, why=f"The line ends on {ends[symbol]} before the switch"))
        elif verdict == "reused":
            covered.append(dict(row, why=evidence))
        else:
            left.append(dict(row, why="No earlier line end or review covers the switch"))
    return left, covered


def _scan(path, client):
    """Judge one file and hash the same bytes used to read its holdings and rules."""
    raw = path.read_bytes()
    res = json.loads(raw)
    symbols = held_lines(res)
    try:
        rows = findings(client, symbols)
    except ValueError as exc:
        raise RuntimeError(f"Could not scan {path.name}: {exc}") from exc
    left, covered = judge(res, rows)
    return dict(file=path.name, universe=res["universe"], sha256=hashlib.sha256(raw).hexdigest(),
                held_lines=len(symbols), left=left, covered=covered)


def _report(leg):
    """Print a leg summary and the reason for each decision."""
    print(f"{leg['file']} ({leg['universe']}): {leg['held_lines']} held lines, "
          f"{len(leg['left'])} left, {len(leg['covered'])} covered")
    for status in ("left", "covered"):
        for row in leg[status]:
            print(f"  {status} {row['symbol']} {row['signal']} {row['last_old']} to {row['first_new']} "
                  f"({row['note']}): {row['why']}")


def _write_record(path, legs):
    """Replace the record atomically once all legs have been judged."""
    tmp = tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False)
    try:
        with tmp:
            json.dump({"legs": legs}, tmp, indent=1)
        os.replace(tmp.name, path)
    finally:
        Path(tmp.name).unlink(missing_ok=True)


def main(argv=None, client=None):
    """Scan every results file and return 1 if any finding is left."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("results", nargs="+", type=Path)
    parser.add_argument("--json", metavar="OUT", type=Path)
    args = parser.parse_args(argv)
    if client is None:
        from cr_client import CetaResearch
        client = CetaResearch()
    legs = []
    for path in args.results:
        leg = _scan(path, client)
        legs.append(leg)
        _report(leg)
    if args.json:
        _write_record(args.json, legs)
    return int(any(leg["left"] for leg in legs))


if __name__ == "__main__":
    sys.exit(main())
