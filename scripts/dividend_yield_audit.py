#!/usr/bin/env python3
"""Audit positive fiscal-year dividend yields and count the causes by exchange.

The vendor yield agrees if either dividend window supports it, or reads calendar_only when it does and there are no
dividends paid or no cap to test it on. Missing prices give no_price.
The cap_currency and price_basis checks look for a currency or price correction that improves
the match. A yield without calendar evidence is unchecked. Other yields can be reads_low,
paid_basis, class_cap, share_basis or unexplained.

Usage:
  python scripts/dividend_yield_audit.py [--min-yield X] [--json OUT]
  python scripts/dividend_yield_audit.py --symbols A,B [--json OUT]
  python scripts/dividend_yield_audit.py --nse [--json OUT]
  python scripts/dividend_yield_audit.py --reviewed [--json OUT]
"""
import argparse
import json
import os
import runpy
import sys
from collections import Counter, defaultdict

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for path in (ROOT, os.path.join(ROOT, "scripts")):
    if path not in sys.path:
        sys.path.insert(0, path)
import dividend_yield   # noqa: E402
from data_utils import DATA_CHECKS_V1   # noqa: E402
from dividend_yield import _base, _once, _ratio   # noqa: E402
from split_check import MAX_SQL, sql_list   # noqa: E402

NSE_OFFSET = 19800
NSE_TOL = 0.03
SPLIT_REPEAT_DAYS = DATA_CHECKS_V1["cap"]["split_dup_days"]


def fy_sql(symbols=None):
    where = ""
    if symbols is not None:
        if not symbols or any(not s.strip() for s in symbols):
            raise ValueError("Empty symbol")
        where = f"symbol IN ({sql_list(symbols)})"
    sql = dividend_yield.fy_sql(where)
    if len(sql) >= MAX_SQL:
        raise ValueError("Too many symbols for one query")
    return sql


def counts_sql(min_yield=0.0):
    return f"""SELECT exchange, cause, count(*) AS n FROM ({fy_sql()}) audited
        WHERE vendor_yield >= {float(min_yield)} GROUP BY ALL ORDER BY exchange, cause"""


def nse_sql():
    return f"""{_base(nse=True)}, matched AS (
        SELECT b.*, r.close AS raw_close FROM bars b JOIN nse.nse_bhavcopy_historical r
          ON r.symbol = regexp_replace(b.symbol, '[.]NS$', '') AND r.date_epoch::BIGINT + {NSE_OFFSET} = b.session_day
        WHERE r.series IN ('EQ', 'BE') AND r.close > 0
        QUALIFY row_number() OVER (PARTITION BY b.symbol, epoch ORDER BY session_day DESC, adjClose DESC,
                                   b.close DESC, r.series DESC, r.close DESC) = 1
    ), adjusted AS (
        SELECT m.symbol, m.epoch, m.close, m.raw_close,
               coalesce(product(s.denominator::DOUBLE / s.numerator::DOUBLE), 1) AS factor
        FROM matched m LEFT JOIN {_once("splits_calendar", "numerator, denominator", SPLIT_REPEAT_DAYS)} s
          ON s.symbol = m.symbol AND s.epoch > m.session_day GROUP BY ALL
    ), comparison AS (
        SELECT symbol, epoch, {_ratio('close / (raw_close * factor)', 'close raw_close factor')} AS k FROM adjusted
    )
    SELECT symbol, fy, CASE WHEN k IS NULL THEN 'no_match'
                           WHEN k BETWEEN 1 - {NSE_TOL} AND 1 + {NSE_TOL} THEN 'same'
                           ELSE 'restated' END AS status, k
    FROM years LEFT JOIN comparison USING (symbol, epoch) ORDER BY symbol, epoch"""


def _rising_yield(name):
    return runpy.run_path(os.path.join(ROOT, "rising-yield", "backtest.py"))[name]


def hand_rows():
    return _rising_yield("YIELD_HAND")


def _near(value, sourced, tolerance):
    return value is not None and abs(value / sourced - 1) <= tolerance


def _reviewed(hand, rows, tolerance):
    current = {(r["symbol"], r["fy"]): r for r in rows}
    kinds, missing, changed = defaultdict(Counter), [], []
    for symbol, fy, _, kind, vendor, cap, _ in hand:
        row = current.get((symbol, fy))
        if row is None:
            missing.append([symbol, fy])
        elif not (_near(row["vendor_yield"], vendor, tolerance) and _near(row["cap"], cap, tolerance)):
            changed.append([symbol, fy])
        else:
            kinds[kind][row["cause"]] += 1
    _table("kind cause n", ((kind, cause, n) for kind, counts in kinds.items() for cause, n in counts.items()))
    for label, keys in (("missing", missing), ("changed", changed)):
        for symbol, fy in keys:
            print(label, symbol, fy)
    return {"by_kind": kinds, "missing": missing, "changed": changed}


def _table(header, rows):
    print(*header.split(), sep="\t")
    for row in rows:
        print(*("-" if x is None else f"{x:.6g}" if isinstance(x, float) else x for x in row), sep="\t")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--min-yield", type=float, default=0.0)
    modes = ap.add_mutually_exclusive_group()
    modes.add_argument("--symbols", metavar="A,B")
    modes.add_argument("--nse", action="store_true")
    modes.add_argument("--reviewed", action="store_true")
    ap.add_argument("--json", metavar="OUT")
    args = ap.parse_args(argv)
    if args.symbols is not None:
        sql = fy_sql([s.strip() for s in args.symbols.split(",")])
    elif args.reviewed:
        hand = hand_rows()
        sql = fy_sql(sorted({r[0] for r in hand}))
    else:
        sql = nse_sql() if args.nse else counts_sql(args.min_yield)
    from cr_client import CetaResearch
    rows = CetaResearch().query(sql, strict=True, memory_mb=16384, threads=6, timeout=900)
    if args.reviewed:
        record = {"reviewed": _reviewed(hand, rows, _rising_yield("HAND_TOLERANCE"))}
    elif args.nse:
        counts = Counter(r["status"] for r in rows)
        rows = [r for r in rows if r["status"] == "restated"]
        record = {"nse": {"by_status": counts, "rows": rows}}
        _table("status n", counts.items())
        _table("symbol fy k", ((r["symbol"], r["fy"], r["k"]) for r in rows))
    else:
        record = {"rows" if args.symbols else "counts": rows}
        fields = "symbol fy vendor_yield cause x_year x_lag" if args.symbols else "exchange cause n"
        _table(fields, ([r[k] for k in fields.split()] for r in rows))
    if args.json:
        with open(args.json, "w") as fh:
            json.dump(record, fh, indent=1)
    return 0


if __name__ == "__main__":
    sys.exit(main())
