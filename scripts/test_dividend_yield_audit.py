#!/usr/bin/env python3
"""Offline check of scripts/dividend_yield_audit.py, and the cause SQL it takes from dividend_yield.py, on a made-up
warehouse (no network).

One line per case, each on one 2020 fiscal-year row unless it says otherwise. The plain line has a price of 10 on
100 shares, a cap of 1,000, dividends paid of 50 and a calendar dividend of 0.5, so its 5% yield agrees with its
calendar. LINES holds each other line's changes from that and the cause it must get; the comments say what each one
is there to catch. The NSE lines carry raw exchange closes beside stock_eod's. main() runs on the same warehouse:
the counts, --min-yield, --symbols, --reviewed on a made-up hand list, --nse, and --json, which must not be written
when a query fails. Every changed constant in CONSTANTS and every text replacement in MUTANTS must trip a check, in
whichever of the two files holds it.

Usage:
    python scripts/test_dividend_yield_audit.py [repo root]
"""
import contextlib
import importlib.util
import io
import json
import math
import os
import sys
import tempfile
from datetime import date, timedelta

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PATHS = {"dividend_yield": os.path.join(ROOT, "dividend_yield.py"),
         "dividend_yield_audit": os.path.join(ROOT, "scripts", "dividend_yield_audit.py")}
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
from data_utils import utc_epoch   # noqa: E402
from test_split_check import EOD_COLUMNS, Warehouse, fake_cr_client   # noqa: E402

FY = date(2020, 12, 31)
PLAIN = {"symbol": None, "end": FY, "y": 0.05, "cap": 1000.0, "paid": -50.0, "net_paid": -50.0, "shares": 100.0, "px": 10.0, "nci": 0.0,
         "ccy": "USD", "quote": "USD", "exchange": "NYSE", "bars": [(0, 10.0)], "divs": [(100, 0.5)], "splits": [],
         "px_next": None, "px_prev": None}
# line: (its changes from PLAIN, the cause it must get). bars and divs are (days before the period end, value).
LINES = {
    "PLAIN": ({}, "agrees"),
    "EDGEHI": ({"y": 0.0624}, "agrees"),                      # x 1.248, inside the band
    "FIFTH": ({"y": 0.25, "cap": 200.0, "shares": 20.0}, "share_basis"),   # a fifth of the shares
    "OVER": ({"y": 0.064, "cap": 781.25, "shares": 78.125}, "share_basis"),   # x 1.28, just outside
    "LAGGED": ({"y": 0.20, "cap": 250.0, "divs": [(455, 2.0), (100, 0.5)]}, "agrees"),   # paid from last year's
    "PENCE": ({"quote": "GBp", "ccy": "GBP", "exchange": "LSE", "bars": [(0, 1000.0)], "divs": [(100, 50.0)]},
              "agrees"),
    "PENCEFIFTH": ({"quote": "GBp", "ccy": "GBP", "exchange": "LSE", "bars": [(0, 1000.0)], "divs": [(100, 50.0)],
                    "y": 0.25, "cap": 200.0, "shares": 20.0}, "share_basis"),   # px in pounds, bar in pence
    "POUNDCAP": ({"quote": "GBp", "ccy": "GEL", "exchange": "LSE", "bars": [(0, 1000.0)], "divs": [(100, 50.0)],
                  "y": 0.20, "paid": -200.0, "net_paid": -200.0}, "cap_currency"),   # a pound cap filed as GEL
    "POUNDCAPNODIV": ({"quote": "GBp", "ccy": "GEL", "exchange": "LSE", "bars": [(0, 1000.0)], "divs": [],
                       "y": 0.20, "paid": -200.0, "net_paid": -200.0}, "cap_currency"),
    "POUNDCAPLOW": ({"quote": "HKD", "ccy": "CNY", "exchange": "HKSE", "y": 0.0375, "paid": -37.5,
                     "net_paid": -37.5}, "cap_currency"),    # reads low: 0.75, and 0.94 over the rate of 0.8
    "RATEWRONGWAY": ({"quote": "HKD", "ccy": "CNY", "exchange": "HKSE", "y": 0.075, "paid": -75.0,
                      "net_paid": -75.0}, "paid_basis"),   # 1.5, and 1.9 over the rate: not the currency
    "CONVERTED": ({"quote": "HKD", "ccy": "CNY", "exchange": "HKSE", "px": 8.0, "cap": 800.0, "paid": -40.0,
                   "net_paid": -40.0}, "agrees"),
    "CONVERTEDPAID": ({"quote": "HKD", "ccy": "CNY", "exchange": "HKSE", "px": 8.0, "cap": 800.0, "y": 0.15,
                       "paid": -120.0, "net_paid": -120.0}, "paid_basis"),   # interest in dividends paid
    "GELPRICEONLY": ({"quote": "GBp", "ccy": "GEL", "exchange": "LSE", "bars": [(0, 1000.0)],
                      "divs": [(100, 50.0)], "y": 0.20, "cap": 4000.0, "paid": -800.0, "net_paid": -800.0},
                     "share_basis"),   # the price is still in pounds, but the cap isn't built on it
    "PRICELOW": ({"px": 4.0, "cap": 400.0, "y": 0.125}, "price_basis"),
    "PRICELOWNODIV": ({"px": 4.0, "cap": 400.0, "y": 0.125, "divs": []}, "price_basis"),
    "PRICEHIGH": ({"px": 25.0, "cap": 2500.0, "y": 0.02}, "price_basis"),   # it reads low for the same reason
    "PRICEWRONGWAY": ({"px": 25.0, "cap": 2500.0, "y": 0.15, "paid": -375.0, "net_paid": -375.0},
                      "share_basis"),   # a high price can't lift a yield
    "POUNDCAPLAG": ({"quote": "GBp", "ccy": "GEL", "exchange": "LSE", "bars": [(0, 1000.0)],
                     "divs": [(400, 50.0), (100, 130.0)], "y": 0.20, "paid": -200.0, "net_paid": -200.0},
                    "cap_currency"),   # 1.54 on the year, and 4, the rate, on the lag
    "PRICELOWLAG": ({"px": 4.0, "cap": 400.0, "y": 0.125, "divs": [(400, 0.5), (100, 0.9)]}, "price_basis"),
    "POUNDPRICE": ({"quote": "GBp", "ccy": "GEL", "exchange": "LSE", "bars": [(0, 1000.0)], "divs": [(100, 50.0)],
                    "y": 0.20, "cap": 2000.0, "paid": -400.0, "net_paid": -400.0}, "share_basis"),   # px unconverted
    "OTHERPRICE": ({"px": 4.0, "y": 0.125, "paid": -125.0, "net_paid": -125.0},
                   "share_basis"),   # the cap is on the close, not on this price
    "SPLITPRICE": ({"px": 2.0, "cap": 200.0, "shares": 500.0, "y": 0.24}, "price_basis"),   # the count split since
    "PRICENOCAP": ({"px": 4.0, "cap": 0.0, "y": 0.125}, "price_basis"),
    "REPEATDIV": ({"divs": [(100, 0.5), (97, 0.5)]}, "agrees"),        # one payment on two dates
    "SPECIAL": ({"divs": [(100, 0.5), (99, 0.3)], "y": 0.08, "cap": 625.0, "shares": 62.5}, "agrees"),
    "TWODIVS": ({"divs": [(100, 0.5), (96, 0.5)]}, "reads_low"),
    "LATERSPLIT": ({"px": 2.5, "shares": 400.0}, "agrees"),   # both sides on the later split's basis
    "FROZEN": ({"bars": [(20, 10.0)], "px_next": 10.0}, "no_price"),
    "FROZENBEFORE": ({"bars": [(20, 10.0)], "px_prev": 10.0}, "no_price"),
    "GONE": ({"bars": [(13, 10.0)], "px_next": 11.0}, "no_price"),
    "DAY12": ({"bars": [(12, 10.0), (30, 99.0)]}, "agrees"),
    "FUTUREBAR": ({"bars": [(-1, 10.0)]}, "no_price"),        # the day after the period end
    "TWOBARS": ({"bars": [(1, 99.0), (0, 10.0)]}, "agrees"),  # the last one is the close
    "CNYPAID": ({"ccy": "CNY", "quote": "CNY", "exchange": "SHH", "y": 0.15, "paid": -150.0, "net_paid": -150.0},
                "paid_basis"),
    "PREFERRED": ({"y": 0.15, "net_paid": -150.0}, "paid_basis"),   # the yield counts more than the common 50
    "PREFERREDPART": ({"y": 0.24, "paid": -185.0, "net_paid": -240.0}, "share_basis"),   # 1.3 of the 4.8
    "PREFERREDLAG": ({"y": 0.15, "net_paid": -150.0, "divs": [(400, 0.5), (100, 0.2)]}, "paid_basis"),   # 7.5 and 3
    "EXCESSEDGE": ({"y": 0.075, "paid": -60.0, "net_paid": -75.0}, "share_basis"),   # net 1.25 times common, not over
    "TIEDLOW": ({"y": 0.15, "net_paid": -150.0}, "share_basis"),   # a second row ties on net, its common 150
    "TIEDHIGH": ({"y": 0.15, "paid": -150.0, "net_paid": -150.0}, "share_basis"),   # and one with a common of 50
    "PREFERREDOVER": ({"y": 0.075, "paid": -30.0, "net_paid": -75.0}, "share_basis"),   # 1.5, and 0.6 over the excess
    "PREFERREDMINORITY": ({"y": 0.15, "net_paid": -150.0, "nci": 0.3}, "paid_basis"),
    "CNYMINORITY": ({"ccy": "CNY", "quote": "CNY", "exchange": "SHH", "y": 0.15, "paid": -150.0, "net_paid": -150.0,
                     "nci": 0.3}, "paid_basis"),
    "PREFERREDAGREES": ({"net_paid": -50.0, "paid": -30.0}, "agrees"),
    "CNYTWOCAPS": ({"ccy": "CNY", "quote": "CNY", "exchange": "SHH", "y": 0.15}, "class_cap"),
    "TWOCAPS": ({"y": 0.125, "cap": 1000.0}, "class_cap"),    # the yield's own cap is 400
    "MINORITY": ({"y": 0.15, "paid": -150.0, "net_paid": -150.0, "nci": 0.3}, "class_cap"),
    "SMALLMINORITY": ({"y": 0.15, "paid": -150.0, "net_paid": -150.0, "nci": 0.1}, "share_basis"),
    "NETONLY": ({"y": 0.15, "paid": 0.0, "net_paid": -150.0}, "share_basis"),   # common 0: the net field stands in
    "COMMONONLY": ({"y": 0.15, "paid": -150.0, "net_paid": 0.0}, "share_basis"),   # and the other way round
    "COMMONNULL": ({"y": 0.15, "paid": -150.0, "net_paid": None}, "share_basis"),
    "NOPAID": ({"y": 0.15, "paid": 0.0, "net_paid": 0.0}, "unexplained"),
    "NOCAP": ({"y": 0.15, "cap": 0.0}, "unexplained"),
    "NODIV": ({"divs": []}, "unchecked"),
    "ZERODIV": ({"divs": [(100, 0.0)]}, "unchecked"),
    "HALF": ({"y": 0.025, "cap": 2000.0, "shares": 200.0}, "reads_low"),
    "STRADDLE": ({"divs": [(400, 0.7), (100, 0.17)], "y": 0.05}, "unexplained"),   # 0.71 and 2.9
    "NOPROFILE": ({"exchange": None}, "agrees"),
    "NOSTATEMENTS": ({"cap": None}, "calendar_only"),         # only the ratios row, a bar and a dividend
    "NOCAPAGREES": ({"cap": 0.0}, "calendar_only"),
    "NOPAIDAGREES": ({"paid": 0.0, "net_paid": 0.0}, "calendar_only"),
    "NOFX": ({"quote": "XXX", "ccy": "YYY", "exchange": "OTC", "y": 0.15, "paid": -150.0, "net_paid": -150.0},
             "share_basis"),                                  # no rate: no currency or price cause
    "NEGPX": ({"px": -4.0, "y": 0.15, "paid": -150.0, "net_paid": -150.0}, "share_basis"),
    "O.QUIET": ({"y": 0.0}, None), "NEGYIELD": ({"y": -0.05}, None), "NULLYIELD": ({"y": None}, None),
}
# A dividend this many days before the period end: the year's and the lag window's sums. (365, 0] days back is the
# year, (485, 120] the lag.
WINDOWS = {0: (1.0, None), 119: (1.0, None), 120: (1.0, 1.0), 364: (1.0, 1.0), 365: (None, 1.0), 484: (None, 1.0),
           485: (None, None)}
LINES.update({f"DIV{d}": ({"y": 0.1, "cap": 500.0, "shares": 50.0, "divs": [(d, 1.0)]},
                          "agrees" if any(w) else "unchecked") for d, w in WINDOWS.items()})
FX = {"GBP": 0.8, "GEL": 3.2, "HKD": 8.0, "CNY": 6.4}   # currency units per dollar: GEL/GBP 4, CNY/HKD 0.8
TYPES = {"symbol": "VARCHAR", "dateEpoch": "UINTEGER", "period": "VARCHAR", "reportedCurrency": "VARCHAR",
         "exchange": "VARCHAR", "currency": "VARCHAR"}
# NSE: line: (period end, stock_eod close, raw close, days before the period end of both bars, later splits
# (days after the bar, numerator, denominator)), and the status and factor it must get.
NSE = {
    "SAME.NS": ((FY, 100.0, 100.0, 0, []), ("same", 1.0)),
    "DEMERGED.NS": ((date(2012, 3, 31), 76.9, 100.0, 1, []), ("restated", 0.769)),
    "SPLIT.NS": ((FY, 10.0, 100.0, 0, [(40, 10.0, 1.0)]), ("same", 1.0)),
    "BOTH.NS": ((FY, 7.0, 100.0, 0, [(40, 10.0, 1.0)]), ("restated", 0.7)),
    "SPLITBEFORE.NS": ((FY, 100.0, 100.0, 2, [(0, 10.0, 1.0)]), ("same", 1.0)),   # in force on the bar's day
    "SPLITBETWEEN.NS": ((FY, 10.0, 100.0, 2, [(1, 10.0, 1.0)]), ("same", 1.0)),   # after the bar, before the FY end
    "HUGESPLIT.NS": ((FY, 100.0, 100.0, 0, [(40, 3.125e21, 0.0)]), ("same", 1.0)),   # no denominator: no split
    "REPEATSPLIT.NS": ((FY, 10.0, 100.0, 0, [(40, 10.0, 1.0), (45, 10.0, 1.0)]), ("same", 1.0)),
    "TWOSPLITS.NS": ((FY, 1.0, 100.0, 0, [(40, 10.0, 1.0), (240, 10.0, 1.0)]), ("same", 1.0)),
    "NORAW.NS": ((FY, 100.0, None, 0, []), ("no_match", None)),
}
HAND = (("FIFTH", "2020-12-31", "X", "scale", 0.25, 200.0, "e"),
        ("CNYPAID", "2020-12-31", "X", "paid_basis", 0.10, 1000.0, "e"),   # the vendor has changed this yield
        ("OVER", "2020-12-31", "X", "scale", 0.064, 790.0, "e"),           # its cap, by 1.1%
        ("HALF", "2020-12-31", "X", "scale", 0.0252, 2000.0, "e"),         # its yield, by 0.8%
        ("NOCAP", "2020-12-31", "X", "scale", 0.15, 900.0, "e"),           # no cap any more
        ("GHOST", "2020-12-31", "X", "scale", 0.10, 1000.0, "e"))
CONSTANTS = [("BAND", (0.8, 9.0)), ("BAND", (0.1, 1.25)), ("BAND", (0.8, 1.2)), ("BAR_DAYS", 400), ("BAR_DAYS", 11),
             ("BAR_DAYS", 13), ("YEAR_DAYS", 460), ("LAG_DAYS", 0), ("LAG_DAYS", 100), ("PRICE_TOL", 0.0),
             ("FX_GAP", 2.0), ("NCI_MIN", 0.5), ("NCI_MIN", 0.05), ("NSE_OFFSET", 0), ("NSE_TOL", 0.5),
             ("DIV_REPEAT_DAYS", 2), ("DIV_REPEAT_DAYS", 4), ("SPLIT_REPEAT_DAYS", 4), ("SPLIT_REPEAT_DAYS", 210)]
MUTANTS = [   # (label, text in one of PATHS' files, its replacement)
    ("pence closes read as pounds", "bar / units AS close", "bar AS close"),
    ("pence dividends read as pounds", "current_div / units AS dps", "current_div AS dps"),
    ("a day's lowest bar", "adjClose DESC, close DESC) AS bar", "adjClose, close) AS bar"),
    ("frozen on the year before only", " OR px = lead(px) OVER w", ""),
    ("frozen on the year after only", "px = lag(px) OVER w OR ", ""),
    ("a second amount within days dropped", "PARTITION BY symbol, {values} ORDER", "PARTITION BY symbol ORDER"),
    ("quarterly caps", "FROM key_metrics WHERE period = 'FY'", "FROM key_metrics"),
    ("quarterly dividends paid", "FROM cash_flow_statement WHERE period = 'FY'", "FROM cash_flow_statement"),
    ("quarterly equity", "FROM balance_sheet WHERE period = 'FY'", "FROM balance_sheet"),
    ("a yield with no dividends paid agrees", "if(paid_ratio IS NULL, 'calendar_only', 'agrees')", "'agrees'"),
    ("the yield tested on common dividends", "nullif(netDividendsPaid, 0), commonDividendsPaid",
     "nullif(commonDividendsPaid, 0), netDividendsPaid"),
    ("preferred dividends unseen",
     " OR paid_excess > {hi} AND (x_year / paid_excess {band} OR x_lag / paid_excess {band})", ""),
    ("any preferred dividends blamed", " AND (x_year / paid_excess {band} OR x_lag / paid_excess {band})", ""),
    ("preferred dividends at the edge", "paid_excess > {hi}", "paid_excess >= {hi}"),
    ("preferred dividends that overshoot", "x_year / paid_excess {band}", "x_year / paid_excess <= {hi}"),
    ("minority holders before dividends paid", "WHEN paid_ratio NOT {band} THEN",
     "WHEN paid_ratio NOT {band} OR nci > {NCI_MIN} THEN"),
    ("preferred dividends on the year alone", " OR x_lag / paid_excess {band}", ""),
    ("the lower common of two tied rows", "common DESC NULLS LAST", "common"),
    ("an excess with no net dividends", "'net / common', 'net common'", "'paid / common', 'paid common'"),
    ("a yield with no cap agrees", "if(paid_ratio IS NULL,", "if(paid IS NULL OR paid = 0,"),
    ("a currency cause without the cap's own price", " AND cap_ratio {band}\n", "\n"),
    ("a currency cause that moves the yield away", "least(abs(ln(x_year / fx)), abs(ln(x_lag / fx))) < miss", "TRUE"),
    ("a price cause that moves the yield away",
     "least(abs(ln(x_year * px_ratio)), abs(ln(x_lag * px_ratio))) < miss", "TRUE"),
    ("the currency weighed on one window", "least(abs(ln(x_year / fx)), abs(ln(x_lag / fx)))",
     "abs(ln(coalesce(x_year, x_lag) / fx))"),
    ("the price weighed on one window", "least(abs(ln(x_year * px_ratio)), abs(ln(x_lag * px_ratio)))",
     "abs(ln(coalesce(x_year, x_lag) * px_ratio))"),
    ("a price beside a cap on the close", " AND NOT coalesce(cap_ratio * px_ratio {band}, FALSE)", ""),
    ("a price cause that needs a cap", "coalesce(cap_ratio * px_ratio {band}, FALSE)", "(cap_ratio * px_ratio {band})"),
    ("a price cause that needs today's share count", "NOT coalesce(cap_ratio * px_ratio {band}, FALSE)",
     "coalesce(cap_ratio {band}, TRUE)"),
    ("a price cause on a pound price", " AND NOT unconverted", ""),
    ("a hand entry's cap unread", ' and _near(row["cap"], cap, tolerance)', ""),
    ("a cause with no dividends paid", " OR paid_ratio IS NULL", ""),
    ("interest in dividends paid, another reporter", "report = 'CNY'", "report = 'USD'"),
    ("no class cap from two caps", "WHEN paid_ratio NOT {band} THEN 'class_cap'", ""),
    ("net dividends of 0 kept", "nullif(netDividendsPaid, 0)", "netDividendsPaid"),
    ("lines without a profile dropped", "LEFT JOIN profiles", "JOIN profiles"),
    ("the year window's far edge", "> f.epoch - {year})", ">= f.epoch - {year})"),
    ("the lag window's far edge", "> f.epoch - {year + lag}", ">= f.epoch - {year + lag}"),
    ("quarterly ratios", "period = 'FY' AND dividendYield > 0", "dividendYield > 0"),
    ("quarterly prices", "period = 'annual'", "period <> 'x'"),
    ("the smallest of two dividends paid", "ORDER BY paid DESC", "ORDER BY paid"),
    ("the rate upside down", "'rep_rate / trade_rate'", "'trade_rate / rep_rate'"),
    ("a split on the bar's own day", "> m.session_day", ">= m.session_day"),
    ("a split with no denominator", "for v in values.split(\", \"))", "for v in values.split(\", \")[:1])"),
    ("bond series", "r.series IN ('EQ', 'BE') AND ", ""),
    ("the yield floor left out", "vendor_yield >= ", "vendor_yield > "),
    ("a cut result taken", "strict=True", "strict=False"),
]


def back(days, end=FY):
    return utc_epoch(end - timedelta(days=days))


class YieldWarehouse(Warehouse):
    """The tables the audit reads, filled from lines (LINES, and with it a second, lower copy of PLAIN's rows) and nse
    (NSE). A line's own `symbol` and `end` put several years on one symbol. Built once (WAREHOUSE): the checks only
    read it."""

    def __init__(self, lines=LINES, nse=NSE):
        super().__init__([])
        fr, km, cf, bs, ev, pr, dv, eod, sp, raw = ([] for _ in range(10))
        for name, (change, _) in lines.items():
            x = {**PLAIN, **change}
            s, end = x["symbol"] or name, x["end"]
            fy = utc_epoch(end)
            fr.append((s, fy, "FY", x["y"], x["ccy"]))
            if s != "NOSTATEMENTS":
                km.append((s, fy, "FY", x["cap"]))
                cf.append((s, fy, "FY", x["paid"], x["net_paid"], x["ccy"]))
                bs.append((s, fy, "FY", x["nci"] * 100, 100.0))
                ev.append((s, fy, "annual", x["px"], x["shares"]))
                ev.append((s, fy, "quarter", 77.0, 1.0))
            ev += [(s, utc_epoch(date(y, 12, 31)), "annual", x[k], x["shares"])
                   for y, k in ((2019, "px_prev"), (2021, "px_next")) if x[k] is not None]
            if x["exchange"]:
                pr.append((s, x["exchange"], x["quote"]))
            eod += [(s, back(d, end), c) for d, c in x["bars"]]
            dv += [(s, back(d, end), a) for d, a in x["divs"]]
        fy = utc_epoch(FY)
        if lines is LINES:
            self.extras(fy, fr, km, cf, bs, pr, eod)
        for s, ((end, close, printed, days, splits), _) in nse.items():
            fr.append((s, utc_epoch(end), "FY", 0.05, "INR"))
            pr.append((s, "NSE", "INR"))
            eod.append((s, back(days, end), close))
            sp += [(s, back(days - after, end), n, d) for after, n, d in splits]
            if printed is not None:
                raw.append((s[:-3], "EQ", printed, back(days, end) - 19800))
                raw.append((s[:-3], "N1", 1.0, back(days, end) - 19800))   # a bond series on the same symbol
        self.con.execute("DROP TABLE splits_calendar")
        self.table("splits_calendar", "symbol dateEpoch numerator denominator", sp)
        self.table("financial_ratios", "symbol dateEpoch period dividendYield reportedCurrency", fr)
        self.table("key_metrics", "symbol dateEpoch period marketCap", km)
        self.table("cash_flow_statement", "symbol dateEpoch period commonDividendsPaid netDividendsPaid "
                   "reportedCurrency", cf)
        self.table("balance_sheet", "symbol dateEpoch period minorityInterest totalEquity", bs)
        self.table("enterprise_values", "symbol dateEpoch period stockPrice numberOfShares", ev)
        self.table("profile", "symbol exchange currency", pr)
        self.table("dividend_calendar", "symbol dateEpoch adjDividend", dv)
        self.table("forex_prices_daily", "symbol dateEpoch close",
                   [(f"USD{c}", back(3), v) for c, v in FX.items()] + [(f"USD{c}", back(40), 1.0) for c in FX])
        self.con.execute("CREATE SCHEMA nse")
        self.load("nse.nse_bhavcopy_historical", (("SYMBOL", "VARCHAR"), ("SERIES", "VARCHAR"), ("CLOSE", "DOUBLE"),
                                                  ("date_epoch", "UINTEGER")), raw)
        self.con.execute("DROP TABLE stock_eod")
        self.load("stock_eod", EOD_COLUMNS, [(s, date(1970, 1, 1) + timedelta(seconds=e), e, c, c, 1.0)
                                             for s, e, c in eod])

    def extras(self, fy, fr, km, cf, bs, pr, eod):
        """Second rows the audit must not read, or must rank below the first."""
        fr += [("PLAIN", fy, "FY", 0.01, "USD"), ("PLAIN", fy, "Q4", 0.9, "USD")]
        km += [("PLAIN", fy, "FY", 1.0), ("PLAIN", fy, "Q4", 9999.0)]
        cf += [("PLAIN", fy, "FY", -1.0, -1.0, "EUR"), ("PLAIN", fy, "Q4", -900.0, -900.0, "USD"),
               ("TIEDLOW", fy, "FY", -150.0, -150.0, "USD"), ("TIEDHIGH", fy, "FY", -50.0, -150.0, "USD")]
        bs.append(("SMALLMINORITY", fy, "Q4", 90.0, 100.0))
        pr.append(("PLAIN", "ZZZ", "ZZZ"))
        eod.append(("PLAIN", back(0), 3.0))   # a second bar on the day, its adjClose and close lower

    def table(self, name, columns, rows):
        self.load(name, [(c, TYPES.get(c, "DOUBLE")) for c in columns.split()], rows)


class Client:
    """What CetaResearch() hands main(): WAREHOUSE's rows, the options each query came with, or a failure."""

    def __init__(self, fail=False):
        self.fail, self.kwargs = fail, []

    def query(self, sql, **kw):
        self.kwargs.append(kw)
        if self.fail:
            raise RuntimeError("the query failed")
        return WAREHOUSE.query(sql)


WAREHOUSE = YieldWarehouse()


def load(**texts):
    """dividend_yield_audit on a dividend_yield of its own (its `causes`), each from its file or from a mutant's text."""
    mods = {}
    with tempfile.TemporaryDirectory() as tmp:
        for name, path in PATHS.items():
            if name in texts:
                path = os.path.join(tmp, f"{name}.py")
                with open(path, "w") as fh:
                    fh.write(texts[name])
            spec = importlib.util.spec_from_file_location(name, path)
            mods[name] = sys.modules[name] = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(mods[name])
    mod = mods["dividend_yield_audit"]
    mod.ROOT = ROOT   # a mutant's own path is the temp folder's
    mod.causes = mods["dividend_yield"]
    return mod


def close_to(got, want):
    return got is not None and math.isclose(got, want, rel_tol=1e-6)


def row_failures(mod):
    """fy_sql(): one row per positive yield, its cause, and the ratios on the lines that pin a unit."""
    rows = WAREHOUSE.query(mod.fy_sql())
    got = {r["symbol"]: r for r in rows}
    out = [f"{s}: {got[s]['cause'] if s in got else None}, want {want}" for s, (_, want) in LINES.items()
           if (got[s]["cause"] if s in got else None) != want]
    if len(got) != len(rows):
        out.append("a line-year has two rows")
    if out:
        return out
    if [s for s in got if got[s]["frozen"]] != ["FROZEN", "FROZENBEFORE"]:
        out.append("frozen isn't FROZEN and FROZENBEFORE alone")
    for s, field, want in (("PLAIN", "vendor_yield", 0.05), ("PLAIN", "x_year", 1.0), ("PLAIN", "paid_ratio", 1.0),
                           ("LAGGED", "x_lag", 1.0), ("LAGGED", "x_year", 4.0), ("PENCE", "close", 10.0),
                           ("PENCE", "dps", 0.5), ("POUNDCAP", "fx", 4.0), ("POUNDCAP", "px_ratio", 0.25),
                           ("CONVERTED", "fx", 0.8), ("CONVERTED", "px_ratio", 1.0), ("PRICELOW", "px_ratio", 0.4),
                           ("TWOCAPS", "paid_ratio", 2.5), ("PREFERRED", "paid_excess", 3.0),
                           ("STRADDLE", "x_year", 0.05 * 10 / 0.17)):
        if not close_to(got[s][field], want):
            out.append(f"{s}: {field} {got[s][field]}, want {want}")
    if got["COMMONONLY"]["paid_excess"] is not None or got["COMMONNULL"]["paid_excess"] is not None:
        out.append("paid_excess without net dividends isn't NULL")
    if got["PLAIN"]["fy"] != "2020-12-31" or got["PLAIN"]["exchange"] != "NYSE":
        out.append(f"PLAIN: fy {got['PLAIN']['fy']!r}, exchange {got['PLAIN']['exchange']!r}")
    if got["NOPROFILE"]["exchange"] != "(none)":
        out.append(f"NOPROFILE: exchange {got['NOPROFILE']['exchange']!r}")
    if got["LAGGED"]["dps"] != 0.5 or got["LAGGED"]["dps_lag"] != 2.0:
        out.append("LAGGED: the two dividend windows aren't 0.5 and 2.0")
    for d, want in WINDOWS.items():
        r = got[f"DIV{d}"]
        if (r["dps"], r["dps_lag"]) != want:
            out.append(f"a dividend {d} days back: windows {(r['dps'], r['dps_lag'])}, want {want}")
    return out


def nse_failures(mod):
    got = {r["symbol"]: r for r in WAREHOUSE.query(mod.nse_sql())}
    out = []
    if sorted(got) != sorted(NSE):
        out.append(f"nse lines {sorted(got)}")
    for s, (_, (status, k)) in NSE.items():
        r = got.get(s, {})
        if r.get("status") != status or not (r.get("k") is None if k is None else close_to(r.get("k"), k)):
            out.append(f"{s}: {r.get('status')} {r.get('k')}, want {status} {k}")
    return out


def run_main(mod, *args, fail=False):
    """main(args + --json): (the client, the record or None when no file was written, the error or None)."""
    wh = Client(fail)
    with fake_cr_client(wh), tempfile.TemporaryDirectory() as tmp:
        out, err = os.path.join(tmp, "out.json"), None
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            try:
                mod.main(list(args) + ["--json", out])
            except (Exception, SystemExit) as e:
                err = e
        if not os.path.exists(out):
            return wh, None, err
        with open(out) as fh:
            return wh, json.load(fh), err


def main_failures(mod):
    """The modes' records, strict on every query, and no file after a failed one."""
    out = []
    want = {}
    for s, (change, cause) in LINES.items():
        if cause:
            key = ({**PLAIN, **change}["exchange"] or "(none)", cause)
            want[key] = want.get(key, 0) + 1
    want[("NSE", "unchecked")] = len(NSE)
    wh, rec, err = run_main(mod)
    got = {(r["exchange"], r["cause"]): r["n"] for r in (rec or {}).get("counts", [])}
    if err or got != want:
        out.append(f"main's counts {got}, want {want} ({err!r})")
    if not wh.kwargs or not all(k.get("strict") is True for k in wh.kwargs):
        out.append("a query went out without strict=True")
    _, rec, _ = run_main(mod, "--min-yield", "0.25")
    if sum(r["n"] for r in (rec or {}).get("counts", [])) != 2:
        out.append("--min-yield 0.25 doesn't keep the two rows at exactly 25%")
    _, rec, _ = run_main(mod, "--symbols", "FIFTH,PLAIN")
    if sorted(r["symbol"] for r in (rec or {}).get("rows", [])) != ["FIFTH", "PLAIN"]:
        out.append("--symbols doesn't list its two lines")
    for bad in ("", "A;B", "A'B"):
        wh, rec, err = run_main(mod, "--symbols", bad)
        if err is None or rec is not None or wh.kwargs:
            out.append(f"--symbols {bad!r} wasn't refused before a query")
    _, rec, _ = run_main(mod, "--nse")
    if (rec or {}).get("nse", {}).get("by_status") != {"same": 7, "restated": 2, "no_match": 1}:
        out.append(f"--nse's counts: {(rec or {}).get('nse')}")
    mod.hand_rows = lambda: HAND
    _, rec, err = run_main(mod, "--reviewed")
    rev = (rec or {}).get("reviewed", {})
    if rev.get("by_kind") != {"scale": {"share_basis": 1}}:
        out.append(f"--reviewed by kind: {rev.get('by_kind')} ({err!r})")
    if rev.get("missing") != [["GHOST", "2020-12-31"]] or \
            rev.get("changed") != [[s, "2020-12-31"] for s in ("CNYPAID", "OVER", "HALF", "NOCAP")]:
        out.append(f"--reviewed missing {rev.get('missing')}, changed {rev.get('changed')}")
    _, rec, err = run_main(mod, "--nse", fail=True)
    if err is None or rec is not None:
        out.append("a failed query left a --json file, or raised nothing")
    return out


CHECKS = (row_failures, nse_failures, main_failures)


def failures(mod):
    """Every check's failures; an exception in one is a failure of it."""
    out = []
    for check in CHECKS:
        try:
            out += check(mod)
        except Exception as e:   # noqa: BLE001 - a mutant may break the SQL itself
            out.append(f"{check.__name__}: {type(e).__name__}: {str(e)[:120]}")
    return out


def hand_list_failures(mod):
    """hand_rows() reads rising-yield's own list."""
    rows = mod.hand_rows()
    ok = len(rows) > 50 and all(len(r) == 7 for r in rows) and ("TATE.L", "2005-03-31") in {r[:2] for r in rows}
    return [] if ok else ["hand_rows() isn't rising-yield's YIELD_HAND"]


def main():
    bad = hand_list_failures(load()) + failures(load())
    texts = {}
    for name, path in PATHS.items():
        with open(path) as fh:
            texts[name] = fh.read()
    bad += [f"the unchanged text: {f}" for f in failures(load(**texts))]
    for name, value in CONSTANTS:
        mod = load()
        owners = [m for m in (mod, mod.causes) if hasattr(m, name)]
        if not owners:
            bad.append(f"no constant {name}")
            continue
        for m in owners:
            setattr(m, name, value)
        if not failures(mod):
            bad.append(f"mutant survived: {name} = {value}")
    for label, old, new in MUTANTS:
        found = {name: text.count(old) for name, text in texts.items() if old in text}
        if sum(found.values()) != 1:
            bad.append(f"mutant {label}: its anchor occurs {sum(found.values())} times")
        elif not failures(load(**{name: texts[name].replace(old, new) for name in found})):
            bad.append(f"mutant survived: {label}")
    for b in bad:
        print("FAIL", b)
    print(f"{len(LINES)} lines, {len(NSE)} NSE lines, {len(CONSTANTS) + len(MUTANTS)} mutants: "
          f"{'FAILED' if bad else 'ok'}")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
