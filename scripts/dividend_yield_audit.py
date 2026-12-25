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
from data_utils import DATA_CHECKS_V1, SUBUNIT_CURRENCY, YIELD_AGREE, _ccy_sql   # noqa: E402
from split_check import MAX_SQL, sql_list   # noqa: E402

BAND = YIELD_AGREE
BAR_DAYS = 12
YEAR_DAYS = 365
LAG_DAYS = 120
PRICE_TOL = 0.05
FX_GAP = 0.10
NCI_MIN = 0.2
NSE_OFFSET = 19800
NSE_TOL = 0.03
DIV_REPEAT_DAYS = 3   # one payment booked on two dates
SPLIT_REPEAT_DAYS = DATA_CHECKS_V1["cap"]["split_dup_days"]


def _base(symbols=None, nse=False):
    where = ""
    if symbols is not None:
        if not symbols or any(not s.strip() for s in symbols):
            raise ValueError("Empty symbol")
        where = f"AND symbol IN ({sql_list(symbols)})"
    return f"""WITH yields AS (
        SELECT symbol, dateEpoch::BIGINT AS epoch, max(dividendYield) AS y,
               first(reportedCurrency ORDER BY dividendYield DESC, reportedCurrency) AS ratio_ccy
        FROM financial_ratios WHERE period = 'FY' AND dividendYield > 0 {where} GROUP BY ALL
    ), profiles AS (
        SELECT symbol, min(exchange) AS exchange, min(currency) AS currency FROM profile GROUP BY symbol
    ), years AS (
        SELECT yields.*, (DATE '1970-01-01' + (epoch // 86400)::INT)::VARCHAR AS fy,
               coalesce(exchange, '(none)') AS exchange, {_ccy_sql('currency')} AS trade,
               CASE WHEN currency IN ({sql_list(SUBUNIT_CURRENCY)}) THEN 100 ELSE 1 END AS units
        FROM yields LEFT JOIN profiles USING (symbol) {"WHERE exchange = 'NSE'" if nse else ""}
    ), bars AS (
        SELECT f.symbol, f.epoch, b.dateEpoch::BIGINT AS session_day, b.close, b.adjClose
        FROM stock_eod b JOIN years f ON b.symbol = f.symbol
          AND b.dateEpoch::BIGINT BETWEEN f.epoch - {BAR_DAYS * 86400} AND f.epoch
        WHERE b.close > 0
    )"""


def _once(table, values, days):
    """table's rows with positive values, less each that repeats its line's row of the same values within days."""
    positive = " AND ".join(f"{v} > 0" for v in values.split(", "))
    return f"""(SELECT symbol, dateEpoch::BIGINT AS epoch, {values} FROM {table} WHERE {positive}
        QUALIFY coalesce(dateEpoch::BIGINT - lag(dateEpoch::BIGINT) OVER (
            PARTITION BY symbol, {values} ORDER BY dateEpoch) > {days * 86400}, TRUE))"""


def _ratio(expr, inputs):
    valid = " AND ".join(f"{v} > 0 AND isfinite({v})" for v in inputs.split())
    return f"CASE WHEN {valid} AND ({expr}) > 0 AND isfinite({expr}) THEN {expr} END"


def _inputs():
    year, lag = YEAR_DAYS * 86400, LAG_DAYS * 86400
    return f"""caps AS (
        SELECT symbol, dateEpoch AS epoch, max(marketCap) AS cap FROM key_metrics WHERE period = 'FY' GROUP BY ALL
    ), cash AS (
        SELECT symbol, dateEpoch AS epoch, reportedCurrency,
               abs(coalesce(nullif(netDividendsPaid, 0), commonDividendsPaid)) AS paid,
               abs(netDividendsPaid) AS net, abs(commonDividendsPaid) AS common
        FROM cash_flow_statement WHERE period = 'FY'
        QUALIFY row_number() OVER (PARTITION BY symbol, dateEpoch ORDER BY paid DESC NULLS LAST, reportedCurrency,
                                   common DESC NULLS LAST, net DESC NULLS LAST) = 1
    ), equity AS (
        SELECT symbol, dateEpoch AS epoch,
               max({_ratio('minorityInterest / totalEquity', 'minorityInterest totalEquity')}) AS nci
        FROM balance_sheet WHERE period = 'FY' GROUP BY ALL
    ), annual AS (
        SELECT symbol, dateEpoch AS epoch, max(stockPrice) AS px,
               first(numberOfShares ORDER BY stockPrice DESC NULLS LAST, numberOfShares) AS n
        FROM enterprise_values WHERE period = 'annual' GROUP BY ALL
    ), prices AS (
        SELECT *, px = lag(px) OVER w OR px = lead(px) OVER w AS repeated
        FROM annual WINDOW w AS (PARTITION BY symbol ORDER BY epoch)
    ), closes AS (
        SELECT symbol, epoch, first(close ORDER BY session_day DESC, adjClose DESC, close DESC) AS bar
        FROM bars GROUP BY ALL
    ), dividends AS (
        SELECT f.symbol, f.epoch,
               sum(adjDividend) FILTER (WHERE d.epoch > f.epoch - {year}) AS current_div,
               sum(adjDividend) FILTER (WHERE d.epoch <= f.epoch - {lag}) AS lag_div
        FROM {_once("dividend_calendar", "adjDividend", DIV_REPEAT_DAYS)} d JOIN years f ON d.symbol = f.symbol
          AND d.epoch > f.epoch - {year + lag} AND d.epoch <= f.epoch GROUP BY ALL
    ), inputs AS (
        SELECT f.*, {_ccy_sql('coalesce(reportedCurrency, ratio_ccy)')} AS report, cap, paid, net, common, nci, px, n,
               bar IS NULL AND coalesce(repeated, false) AS frozen,
               bar / units AS close, current_div / units AS dps, lag_div / units AS dps_lag
        FROM years f LEFT JOIN caps USING (symbol, epoch) LEFT JOIN cash USING (symbol, epoch)
        LEFT JOIN equity USING (symbol, epoch) LEFT JOIN prices USING (symbol, epoch)
        LEFT JOIN closes USING (symbol, epoch) LEFT JOIN dividends USING (symbol, epoch)
    )"""


def _ratios():
    return f"""needed AS (
        SELECT epoch, trade AS ccy FROM inputs WHERE trade <> report
        UNION SELECT epoch, report FROM inputs WHERE trade <> report
    ), rates AS (
        SELECT d.epoch, d.ccy, first(p.close ORDER BY p.dateEpoch DESC, p.close DESC) AS rate
        FROM forex_prices_daily p JOIN needed d ON p.symbol = 'USD' || d.ccy
          AND p.dateEpoch::BIGINT BETWEEN d.epoch - 864000 AND d.epoch
        WHERE length(p.symbol) = 6 AND p.close > 0 GROUP BY ALL
    ), converted AS (
        SELECT i.*, CASE WHEN report = 'USD' THEN 1 ELSE r.rate END AS rep_rate,
               CASE WHEN trade = 'USD' THEN 1 ELSE t.rate END AS trade_rate
        FROM inputs i LEFT JOIN rates r ON r.epoch = i.epoch AND r.ccy = i.report
        LEFT JOIN rates t ON t.epoch = i.epoch AND t.ccy = i.trade
    ), ratios AS (
        SELECT *, CASE WHEN report = trade THEN 1
                       ELSE {_ratio('rep_rate / trade_rate', 'rep_rate trade_rate')} END AS fx,
               {_ratio('y * close / dps', 'y close dps')} AS x_year,
               {_ratio('y * close / dps_lag', 'y close dps_lag')} AS x_lag,
               {_ratio('y / (paid / cap)', 'y paid cap')} AS paid_ratio,
               {_ratio('net / common', 'net common')} AS paid_excess,
               {_ratio('cap / (px * n)', 'cap px n')} AS cap_ratio,
               {_ratio('px / close', 'px close')} AS raw_ratio
        FROM converted
    ), evidence AS (
        SELECT *, least(abs(ln(x_year)), abs(ln(x_lag))) AS miss,
               {_ratio('px / (close * fx)', 'px close fx')} AS px_ratio,
               report <> trade AND abs(ln(raw_ratio)) < {PRICE_TOL} AS unconverted
        FROM ratios
    )"""


def fy_sql(symbols=None):
    lo, hi = BAND
    band = f"BETWEEN {lo} AND {hi}"
    sql = f"""{_base(symbols)}, {_inputs()}, {_ratios()}
    SELECT symbol, exchange, fy, y AS vendor_yield,
        CASE WHEN x_year {band} OR x_lag {band} THEN if(paid_ratio IS NULL, 'calendar_only', 'agrees')
             WHEN close IS NULL THEN 'no_price'
             WHEN unconverted AND abs(ln(fx)) > {FX_GAP} AND cap_ratio {band}
                  AND (miss IS NULL OR least(abs(ln(x_year / fx)), abs(ln(x_lag / fx))) < miss) THEN 'cap_currency'
             WHEN px_ratio NOT {band} AND NOT unconverted AND NOT coalesce(cap_ratio * px_ratio {band}, FALSE)
                  AND (miss IS NULL OR least(abs(ln(x_year * px_ratio)), abs(ln(x_lag * px_ratio))) < miss)
             THEN 'price_basis'
             WHEN miss IS NULL THEN 'unchecked'
             WHEN greatest(x_year, x_lag) < {lo} THEN 'reads_low'
             WHEN least(x_year, x_lag) < {lo} OR paid_ratio IS NULL THEN 'unexplained'
             WHEN paid_ratio NOT {band} THEN 'class_cap'
             WHEN report = 'CNY' OR paid_excess > {hi} AND (x_year / paid_excess {band} OR x_lag / paid_excess {band})
             THEN 'paid_basis'
             WHEN nci > {NCI_MIN} THEN 'class_cap'
             ELSE 'share_basis' END AS cause,
        frozen, x_year, x_lag, px_ratio, fx, paid_ratio, paid_excess, cap, close, dps, dps_lag
    FROM evidence ORDER BY symbol, epoch"""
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
