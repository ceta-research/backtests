"""Why a vendor's fiscal-year dividend yield is wrong (fy_sql), and what a screen reads in its place (YieldHandling).

DATA_QUALITY_ISSUES.md has the causes, METHODOLOGY.md ("Dividend Yield Handling") the rule and how a topic opts in.
"""
from data_utils import (SUBUNIT_CURRENCY, YIELD_AGREE, YIELD_CEILING, _ccy_sql, _sig, _sql_list, query_parquet,
                        typed_if_empty, utc_date)

BAND = YIELD_AGREE
BAR_DAYS = 12
YEAR_DAYS = 365
LAG_DAYS = 120
PRICE_TOL = 0.05
FX_GAP = 0.10
NCI_MIN = 0.2
DIV_REPEAT_DAYS = 3   # one payment booked on two dates


def _base(where="", nse=False):
    where = f"AND ({where})" if where else ""
    return f"""WITH yields AS (
        SELECT symbol, dateEpoch::BIGINT AS epoch, max(dividendYield) AS y,
               first(reportedCurrency ORDER BY dividendYield DESC, reportedCurrency) AS ratio_ccy
        FROM financial_ratios WHERE period = 'FY' AND dividendYield > 0 {where} GROUP BY ALL
    ), profiles AS (
        SELECT symbol, min(exchange) AS exchange, min(currency) AS currency FROM profile GROUP BY symbol
    ), years AS (
        SELECT yields.*, (DATE '1970-01-01' + (epoch // 86400)::INT)::VARCHAR AS fy,
               coalesce(exchange, '(none)') AS exchange, {_ccy_sql('currency')} AS trade,
               CASE WHEN currency IN ({_sql_list(SUBUNIT_CURRENCY)}) THEN 100 ELSE 1 END AS units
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
        SELECT symbol, dateEpoch::BIGINT AS epoch, max(marketCap) AS cap
        FROM key_metrics WHERE period = 'FY' GROUP BY ALL
    ), cash AS (
        SELECT symbol, dateEpoch::BIGINT AS epoch, reportedCurrency,
               abs(coalesce(nullif(netDividendsPaid, 0), commonDividendsPaid)) AS paid,
               abs(netDividendsPaid) AS net, abs(commonDividendsPaid) AS common
        FROM cash_flow_statement WHERE period = 'FY'
        QUALIFY row_number() OVER (PARTITION BY symbol, dateEpoch ORDER BY paid DESC NULLS LAST, reportedCurrency,
                                   common DESC NULLS LAST, net DESC NULLS LAST) = 1
    ), equity AS (
        SELECT symbol, dateEpoch::BIGINT AS epoch,
               max({_ratio('minorityInterest / totalEquity', 'minorityInterest totalEquity')}) AS nci
        FROM balance_sheet WHERE period = 'FY' GROUP BY ALL
    ), annual AS (
        SELECT symbol, dateEpoch::BIGINT AS epoch, max(stockPrice) AS px,
               first(numberOfShares ORDER BY stockPrice DESC NULLS LAST, numberOfShares) AS n
        FROM enterprise_values WHERE period = 'annual' GROUP BY ALL
    ), prices AS (
        SELECT *, px = lag(px) OVER w OR px = lead(px) OVER w AS repeated
        FROM annual WINDOW w AS (PARTITION BY symbol ORDER BY epoch)
    ), closes AS (
        SELECT symbol, epoch, first(close ORDER BY session_day DESC, adjClose DESC, close DESC) AS bar
        FROM bars GROUP BY ALL
    ), payments AS (
        SELECT f.symbol, f.epoch, d.adjDividend, (d.epoch > f.epoch - {year}) AS in_year,
               d.epoch <= f.epoch - {lag} AS in_lag
        FROM {_once("dividend_calendar", "adjDividend", DIV_REPEAT_DAYS)} d JOIN years f ON d.symbol = f.symbol
          AND d.epoch > f.epoch - {year + lag} AND d.epoch <= f.epoch
    ), dividends AS (
        SELECT symbol, epoch, sum(adjDividend) FILTER (WHERE in_year) AS current_div,
               count(*) FILTER (WHERE in_year) AS pays, sum(adjDividend) FILTER (WHERE in_lag) AS lag_div
        FROM payments GROUP BY ALL
    ), inputs AS (
        SELECT f.*, {_ccy_sql('coalesce(reportedCurrency, ratio_ccy)')} AS report, cap, paid, net, common, nci, px, n,
               bar IS NULL AND coalesce(repeated, false) AS frozen,
               coalesce(pays, 0) AS pays, bar / units AS close, current_div / units AS dps, lag_div / units AS dps_lag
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


def fy_sql(where=""):
    lo, hi = BAND
    band = f"BETWEEN {lo} AND {hi}"
    return f"""{_base(where)}, {_inputs()}, {_ratios()}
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
        frozen, x_year, x_lag, px_ratio, fx, paid_ratio, paid_excess, cap, close, dps, dps_lag, epoch, pays
    FROM evidence ORDER BY symbol, epoch"""


HANDLING = {
    "agrees": "keep", "calendar_only": "keep", "unchecked": "keep", "reads_low": "keep", "unexplained": "keep",
    "no_price": "drop", "cap_currency": "drop",
    "price_basis": "replace", "paid_basis": "replace", "class_cap": "replace", "share_basis": "replace",
}
CALENDAR_MAX = YIELD_CEILING
USUAL_MIN_ROWS = 3
LIMIT_TOL = 1e-6   # a payment at the limit stays, whatever the last digits of the division
VERSION = "yh-1"
RULE = (
    "each positive FY dividendYield is handled by its cause: keep reads the vendor's; drop leaves the row with no "
    "yield; replace reads the calendar's, the fiscal year's dividends over the close at its end, unless that year has "
    "no dividend, holds fewer payments than the line's median over its agrees years (all of them, at least "
    "usual_min_rows), or comes to over calendar_max, where the vendor's stays (guarded); a paid_basis row has no "
    f"payout ratio, and no common dividends paid where they are over {YIELD_AGREE[1]} times cap times the larger of "
    "the year's calendar yield, scaled up to the usual number of payments where it holds fewer, and the one ending "
    "120 days earlier"
)
HANDLING_COLUMNS = ("symbol VARCHAR, filing_epoch BIGINT, cause VARCHAR, action VARCHAR, guard VARCHAR, "
                    "vendor_yield DOUBLE, used_yield DOUBLE, payout_ok BOOLEAN, common_max DOUBLE")


def handling_sql(where=""):
    """One decision per line and fiscal year. Only the calendar completeness check looks across years."""
    actions = " ".join(f"WHEN '{cause}' THEN '{action}'" for cause, action in HANDLING.items())
    finite = "isfinite(dividendYield)" + (f" AND ({where})" if where else "")
    return f"""WITH audited AS ({fy_sql(finite)}), windows AS (
        SELECT symbol, epoch, cause, vendor_yield, cap, pays, CASE cause {actions} END AS policy,
               if(cause = 'agrees', pays, NULL) AS agreed_pays,
               round({_ratio('dps / close', 'dps close')}, 12) AS year_yield,
               round({_ratio('dps_lag / close', 'dps_lag close')}, 12) AS lag_yield
        FROM audited
    ), usual AS (
        SELECT *, CASE WHEN count(agreed_pays) OVER w >= {USUAL_MIN_ROWS}
                       THEN median(agreed_pays) OVER w END AS usual_pays
        FROM windows WINDOW w AS (PARTITION BY symbol)
    ), checked AS (
        SELECT *, CASE WHEN policy = 'replace' THEN
            CASE WHEN year_yield IS NULL THEN 'no_calendar'
                 WHEN pays < usual_pays THEN 'few_payments'
                 WHEN year_yield > {CALENDAR_MAX} THEN 'above_ceiling' END
        END AS guard
        FROM usual
    ), decisions AS (
        SELECT *, if(guard IS NULL, policy, 'guarded') AS action FROM checked
    )
    SELECT symbol, epoch AS filing_epoch, cause, action, guard, vendor_yield,
           CASE WHEN action = 'replace' THEN year_yield
                WHEN action <> 'drop' THEN vendor_yield END AS used_yield,
           cause <> 'paid_basis' AS payout_ok,
           CASE WHEN cause = 'paid_basis'
                THEN {YIELD_AGREE[1]} * cap * greatest(
                    year_yield * if(guard = 'few_payments', usual_pays / pays, 1), lag_yield) END AS common_max
    FROM decisions"""


def rule_vendor_sql(t):
    """The vendor yield still subject to the screen's yield rule."""
    return f"CASE WHEN {t}.yield_action IN ('keep', 'guarded') THEN {t}.vendor_yield END"


def _counts(groups):
    out = {}
    for cause, action, n in groups:
        counts = out.setdefault(cause, dict(rows=0, keep=0, replace=0, guarded=0, drop=0))
        counts["rows"] += n
        if action:
            counts[action] += n
    return dict(sorted(out.items()))


def _check_ratios(con, ratios):
    columns = {c[0].lower() for c in con.execute(f"DESCRIBE {ratios}").fetchall()}
    if "yield_action" in columns:
        raise ValueError(f"{ratios} already has yield_action")
    stale = con.execute(f"""
        SELECT r.symbol, r.filing_epoch FROM {ratios} r
        LEFT JOIN yield_handling h ON r.symbol = h.symbol AND r.filing_epoch::BIGINT = h.filing_epoch
        WHERE (r.dividendYield > 0 OR h.symbol IS NOT NULL) AND r.dividendYield IS DISTINCT FROM h.vendor_yield LIMIT 1
    """).fetchone()
    if stale:
        raise ValueError(f"Missing or stale dividend yield handling for {stale}")
    return "dividendpayoutratio" in columns


def _apply_ratios(con, ratios, payout):
    payout_sql = ", if(h.payout_ok = false, NULL, r.dividendPayoutRatio) AS dividendPayoutRatio" if payout else ""
    con.execute(f"""
        CREATE OR REPLACE TABLE {ratios} AS
        SELECT r.* REPLACE (if(h.action IS NULL, r.dividendYield, h.used_yield) AS dividendYield{payout_sql}),
               r.dividendYield AS vendor_yield, h.action AS yield_action
        FROM {ratios} r LEFT JOIN yield_handling h
          ON r.symbol = h.symbol AND r.filing_epoch::BIGINT = h.filing_epoch AND r.dividendYield > 0
    """)
    return _counts(con.execute(f"""
        SELECT h.cause, r.yield_action, count(*) FROM {ratios} r
        JOIN yield_handling h ON r.symbol = h.symbol AND r.filing_epoch::BIGINT = h.filing_epoch
        WHERE r.yield_action IS NOT NULL GROUP BY ALL
    """).fetchall())


def _apply_cash(con, cash):
    con.execute(f"""
        UPDATE {cash} AS c SET commonDividendsPaid = NULL FROM yield_handling h
        WHERE c.symbol = h.symbol AND c.filing_epoch::BIGINT = h.filing_epoch
          AND abs(c.commonDividendsPaid) > h.common_max * {1 + LIMIT_TOL}
    """)


class YieldHandling:
    """A leg's FY decisions, the picks that used them and the subset for review."""

    def __init__(self):
        self.rows = {}
        self.periods = {}

    def fetch(self, client, con, where, verbose=False):
        """The decisions on the lines of `where`, a condition on symbol, into con's yield_handling."""
        con.execute("DROP TABLE IF EXISTS yield_handling")
        count = query_parquet(client, handling_sql(where), con, "yield_handling", verbose=verbose,
                              memory_mb=16384, threads=6, timeout=900)
        if client.last_query_cut:
            raise ValueError("The plan's row cap cut the dividend yield query")
        typed_if_empty(con, "yield_handling", count, HANDLING_COLUMNS)

    def apply(self, con, ratios="ratios_cache", cash=None):
        """Put the used yields in `ratios`, beside vendor_yield and yield_action, and clear the payout ratios and, in
        `cash`, the common dividends paid that can't be used. Both tables change or neither does."""
        con.execute("BEGIN TRANSACTION")
        try:
            payout = _check_ratios(con, ratios)
            rows = _apply_ratios(con, ratios, payout)
            if cash is not None:
                _apply_cash(con, cash)
            con.execute("COMMIT")
        except Exception:
            con.execute("ROLLBACK")
            raise
        self.rows = rows

    def record(self, con, rows, target_date):
        """Replace one screen's picks, including any earlier fiscal years it read."""
        day = target_date.isoformat()
        rows = list(rows)
        symbols, epochs, years = zip(*rows) if rows else ([], [], [])
        picks = con.execute("""
            WITH picks AS (
                SELECT unnest(?::VARCHAR[]) AS symbol, unnest(?::BIGINT[]) AS filing_epoch,
                       unnest(?::INTEGER[]) AS years_back
            )
            SELECT symbol, filing_epoch, years_back, coalesce(cause, 'no_yield'), action, guard,
                   vendor_yield, used_yield
            FROM picks LEFT JOIN yield_handling USING (symbol, filing_epoch)
            ORDER BY symbol, filing_epoch, years_back
        """, [symbols, epochs, years]).fetchall()
        review = [{"rebalance_date": day, "symbol": s, "fy": utc_date(epoch).isoformat(), "years_back": back,
                   "cause": cause, "action": action, "guard": guard, "vendor_yield": _sig(vendor),
                   "used_yield": _sig(used)}
                  for s, epoch, back, cause, action, guard, vendor, used in picks
                  if cause == "share_basis" or action == "guarded" or (cause == "reads_low" and back > 0)]
        self.periods[day] = ([(p[3], p[4], 1) for p in picks], review)

    def block(self):
        periods = [self.periods[d] for d in sorted(self.periods)]
        return {"version": VERSION, "rule": RULE, "handling": dict(HANDLING), "calendar_max": CALENDAR_MAX,
                "usual_min_rows": USUAL_MIN_ROWS, "rows": self.rows,
                "picks": _counts(p for picks, _ in periods for p in picks),
                "review": [r for _, review in periods for r in review]}
