#!/usr/bin/env python3
"""Offline check of lag rule lr-1 (data_utils.LagRule): the day each fiscal-year row becomes readable (no network).

On NYSE, NASDAQ and AMEX a row is read from the earliest filing date the vendor holds for it (income_statement's
filingDate, matched on symbol and period end), after its period end and within 180 days of it, and a row with no such
date 105 days after its period end. On a US leg's typed rows, with UINTEGER epochs as the server stores them and the
cache in two tables: a filing on the rebalance date is read that day and one the day after is not; an early filing is
read before day 45 and a late one waits for itself past day 105; a row filed nowhere, with a null date or on its
period end waits 105 days, on either side of the rebalance date; a filing 180 days on is read and one 181 days on is
not; of two filings the earlier wins; a quarterly filing dated before the FY one dates nothing; a date with a time of
day reads as its date; and another year's filing dates nothing. Both tables carry the same days, the counts are the
distinct rows over them and the rows a filing dated, the leg's markets each show 105 with the US rule's source, and
every query stays under 45,000 characters. Any other exchange waits its market's days whatever filing date it holds:
NSE's 60, with no filing query sent and a null dated count, and in one table holding a row twice that row counts once. A US leg whose filing query returns no bytes dates every row at 105. Each era's
boundary, on its own leg: the last period end before its date reads at the era's days and the first on it at the
market's (HKSE 120 then 90 at 31 Dec 2010, SES 90 then 60 at 31 Dec 2003, ASX 75 then 60 at 30 June 2004), and the
leg's block carries the era. Of two eras the earliest-dated one a period end is before wins, whatever their order. A
leg that mixes markets of different days or eras, a US exchange beside another, an exchange with no entry (TSXV among
them) or no exchange is refused; China's two exchanges share 120 days, every exchange lr-1 lists has the days and
eras typed here (KLS, ASX and SES 60, JNB 90), and each source read against its rule's text names its rule number.
lr-1 dates a leg again on a second load. Every load leaves the period ends signed, so a screen can take one from another.

Lag rule lr-2 (LAG_RULES_V2) dates each row by its line's exchange in profile. A NYSE+TSX+TSXV leg reads its US rows
by their filing dates or at 105 days, its TSX row at 90 whatever filing date it holds, and its TSXV row at 120; a
leg with no US line sends no filing query. A pooled book (no exchange filter) dates an NSE, an LSE, a MEX, a TLV, a
NASDAQ and a 2009 HKSE row (its era's 120 days) each by its own market, never reads a row on an exchange with no
entry (SGX) or of a line with no profile row, and counts those per exchange; a line with two profile rows takes the
first exchange by name, and a US filing of a line dated elsewhere dates nothing. A second load over a first one with
another entry dates every row again. Canada's era (140 days for a period end before 2004-12-31) holds on TSX and TSXV
at its boundary. Its block lists the markets that dated a row, by name; lr-2's markets are lr-1's plus TSXV (120), MEX
(120) and TLV (90), its eras lr-1's plus Canada's, its US rule lr-1's, and it has no leg schedule; lr-1's TSX keeps
no era.

Lag rule lr-3 (LAG_RULES_V3) is lr-2 but for a US filing date under 7 days after the period end, which counts as none:
rows filed 1 and 6 days on wait 105 days, one filed 7 days on is read that day, one filed 3 and 60 days on is read at
60, and one 180 days on keeps its filing date. lr-2 reads the same rows at 1, 6, 7, 3 and 180, and a TSX row is at 90
under both. lr-3-listed (LAG_RULES_V3_LISTED) has lr-3's filing and market days; test_first_bar_rule.py covers its
first bar.
Each mutant of data_utils.py must fail a check on a wrong value; the empty-result read and the column added twice
alone fail by an error.

Usage:
    python scripts/test_lag_rule.py [repo root]
"""
import copy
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
from split_check import MAX_SQL   # noqa: E402

R = date(2020, 4, 1)                 # the rebalance date
P = R - timedelta(days=70)           # most rows' period end
DAY = 86400
US = ["NYSE", "NASDAQ", "AMEX"]
NO_LINE = ""   # a row's exchange for a line with no profile row
ep = du.utc_epoch


def on(n):
    return (P + timedelta(days=n)).isoformat()


# (symbol, period end) of the US leg's FY rows, their filings (symbol, period end, filingDate), and each row's days
# from its period end to its availability day
US_ROWS = [("U_ON", P), ("U_NEXT", P), ("U_EARLY", P), ("U_LATE", P), ("U_ND104", R - timedelta(days=104)),
           ("U_ND105", R - timedelta(days=105)), ("U_NULL", P), ("U_END", P), ("U_180", P), ("U_181", P),
           ("U_TWO", P), ("U_TIME", P), ("U_Q4", P), ("U_OTHER", P)]
US_FILED = [("U_ON", P, R.isoformat()), ("U_NEXT", P, (R + timedelta(days=1)).isoformat()), ("U_EARLY", P, on(30)),
            ("U_LATE", P, on(120)), ("U_NULL", P, None), ("U_END", P, on(0)), ("U_180", P, on(180)),
            ("U_181", P, on(181)), ("U_TWO", P, on(80)), ("U_TWO", P, on(50)), ("U_TIME", P, on(50) + " 16:30:00"),
            ("U_Q4", P, on(60)), ("U_Q4", P, on(40), "Q4"), ("U_OTHER", P - timedelta(days=365), on(-300))]
WANT_US = {"U_ON": 70, "U_NEXT": 71, "U_EARLY": 30, "U_LATE": 120, "U_ND104": 105, "U_ND105": 105, "U_NULL": 105,
           "U_END": 105, "U_180": 180, "U_181": 105, "U_TWO": 50, "U_TIME": 50, "U_Q4": 60, "U_OTHER": 105}
# U_ON, U_NEXT, U_EARLY, U_LATE, U_180, U_TWO, U_TIME, U_Q4
US_COUNTS = {"rows": len(US_ROWS), "us_filing_dated": 8}
US_BLOCK = {"exchanges": US, "filing_date": "income_statement.filingDate", "window_days": 180, "no_date_days": 105}
NSE_ROWS = [("N_FILED", R - timedelta(days=50)), ("N59", R - timedelta(days=59)), ("N60", R - timedelta(days=60))]
NSE_FILED = [("N_FILED", R - timedelta(days=50), (R - timedelta(days=30)).isoformat())]
WANT_NSE = {"N_FILED": 60, "N59": 60, "N60": 60}
REFUSED = (["NYSE", "LSE"], ["OTC"], ["TSXV"], ["NSE", "LSE"], ["HKSE", "KSC"], ["ASX", "SES"], [])
# lr-1's days and eras per exchange outside the US
WANT_DAYS = {**{e: 120 for e in ("LSE", "XETRA", "STO", "OSL", "PAR", "MIL", "BME", "AMS", "WSE", "CPH", "HEL", "BRU",
                                 "LIS", "VIE", "SIX", "SHZ", "SHH")},
             **{e: 90 for e in ("HKSE", "KSC", "KOE", "TAI", "TWO", "TSX", "SAO", "SET", "SAU", "JKT", "JPX")},
             "NSE": 60, "BSE": 60, "KLS": 60, "ASX": 60, "JNB": 90, "SES": 60}
WANT_ERAS = {"HKSE": [{"period_end_before": "2010-12-31", "days": 120}],
             "SES": [{"period_end_before": "2003-12-31", "days": 90}],
             "ASX": [{"period_end_before": "2004-06-30", "days": 75}]}
# each era's boundary on its own leg: (exchange, its FY rows, each row's days)
ERA_LEGS = (("HKSE", [("H_IN", date(2010, 12, 30)), ("H_OUT", date(2010, 12, 31))], {"H_IN": 120, "H_OUT": 90}),
            ("SES", [("S_IN", date(2003, 12, 30)), ("S_OUT", date(2003, 12, 31))], {"S_IN": 90, "S_OUT": 60}),
            ("ASX", [("A_IN", date(2004, 6, 29)), ("A_OUT", date(2004, 6, 30))], {"A_IN": 75, "A_OUT": 60}))
# two eras on HKSE, the later-dated listed first: the earliest-dated one a period end is before wins
TWO_ERAS = [{"period_end_before": "2010-12-31", "days": 120}, {"period_end_before": "2005-01-01", "days": 150}]
TWO_ERA_ROWS = [("H_OLD", date(2004, 12, 31)), ("H_MID", date(2005, 1, 1)), ("H_NEW", date(2010, 12, 31))]
WANT_TWO_ERAS = {"H_OLD": 150, "H_MID": 120, "H_NEW": 90}
# the rule number each source read against its rule's text names
RULE_NUMBERS = {"LSE": "DTR 4.1.3", "XETRA": "§ 114(1)", "STO": "16 kap. 4 §", "OSL": "4.3.1", "MIL": "154-ter(1)",
                "WSE": "§ 79(7)", "CPH": "rule 15", "HEL": "rule 20(i)", "SIX": "Art. 10(1)", "SHZ": "Art. 13",
                "SHH": "Art. 13", "HKSE": "13.49(1)", "KSC": "159(1)", "KOE": "159(1)", "TAI": "Rules art. 3",
                "TWO": "art. 36(1)(1)", "TSX": "4.2(a)", "SAO": "Art. 27 § 2", "JPX": "Art. 24(1)", "NSE": "33(3)(d)",
                "BSE": "33(3)(d)", "KLS": "9.22(1)", "ASX": "4.3B", "JNB": "6.43", "SES": "705(1)"}
US_RULE_NUMBERS = ("A.(2)(c)", "12b-25(b)(2)(ii)")

# lr-2: each row dated by its line's own exchange, (symbol, period end, exchange)
V2_ADDED = {"TSXV": 120, "MEX": 120, "TLV": 90}
V2_RULE_NUMBERS = {"TSXV": "4.2(b)", "MEX": "Art. 33 fr. I(b)", "TLV": "reg. 7(a)"}
CANADA_ERA = [{"period_end_before": "2004-12-31", "days": 140}]
WANT_ERAS_V2 = {**WANT_ERAS, "TSX": CANADA_ERA, "TSXV": CANADA_ERA}
# Canada's era on a TSX+TSXV leg: the last period end before 2004-12-31 and the first on it
CANADA_ROWS = [("C_IN", date(2004, 12, 30), "TSX"), ("C_OUT", date(2004, 12, 31), "TSX"),
               ("C_VIN", date(2004, 12, 30), "TSXV"), ("C_VOUT", date(2004, 12, 31), "TSXV")]
WANT_CANADA = {"C_IN": 140, "C_OUT": 90, "C_VIN": 140, "C_VOUT": 120}
MIXED = ["NYSE", "TSX", "TSXV"]
MIXED_ROWS = [("V_NY", P, "NYSE"), ("V_NYND", P, "NYSE"), ("V_TSX", P, "TSX"), ("V_TSXV", P, "TSXV")]
MIXED_FILED = [("V_NY", P, on(30)), ("V_TSX", P, on(10))]   # a TSX line's filing dates nothing
WANT_MIXED = {"V_NY": 30, "V_NYND": 105, "V_TSX": 90, "V_TSXV": 120}
# a pooled book (no exchange filter): P_TWO is listed on LSE and NYSE and dated as LSE, the first by name, its NYSE
# filing ignored, also beside a profile row on NYSE with no symbol; P_TWO2 on AMEX and TSX is dated as AMEX, by its
# filing; P_EMPTY's one line has an empty exchange, counted with P_NONE's missing line as "none"
POOL_ROWS = [("P_NSE", P, "NSE"), ("P_LSE", P, "LSE"), ("P_MEX", P, "MEX"), ("P_TLV", P, "TLV"),
             ("P_NQ", P, "NASDAQ"), ("P_HK", date(2009, 12, 31), "HKSE"), ("P_SGX", P, "SGX"), ("P_NONE", P, NO_LINE),
             ("P_TWO", P, "LSE"), ("P_TWO2", P, "TSX"), ("P_EMPTY", P, NO_LINE)]
POOL_PROFILE = [("P_TWO", "NYSE"), ("P_TWO2", "AMEX"), ("P_EMPTY", ""), (None, "NYSE")]
POOL_FILED = [("P_NQ", P, on(40)), ("P_TWO", P, on(20)), ("P_TWO2", P, on(25))]
WANT_POOL = {"P_NSE": 60, "P_LSE": 120, "P_MEX": 120, "P_TLV": 90, "P_NQ": 40, "P_HK": 120, "P_SGX": None,
             "P_NONE": None, "P_TWO": 120, "P_TWO2": 25, "P_EMPTY": None}
POOL_MARKETS = {"AMEX": 105, "HKSE": 90, "LSE": 120, "MEX": 120, "NASDAQ": 105, "NSE": 60, "TLV": 90}
POOL_COUNTS = {"rows": len(POOL_ROWS), "us_filing_dated": 2, "unread": {"SGX": 1, "none": 2}}

# lr-3: a US filing date under 7 days after the period end is none
V3_ROWS = [("W_1", P, "NYSE"), ("W_6", P, "NASDAQ"), ("W_7", P, "AMEX"), ("W_TWO", P, "NYSE"), ("W_180", P, "NYSE"),
           ("W_TSX", P, "TSX")]
V3_FILED = [("W_1", P, on(1)), ("W_6", P, on(6) + " 19:00:00"), ("W_7", P, on(7)), ("W_TWO", P, on(3)),
            ("W_TWO", P, on(60)), ("W_180", P, on(180)), ("W_TSX", P, on(30))]
# version: each row's days, and how many rows a filing dated
WANT_V3 = {"LAG_RULES_V2": ({"W_1": 1, "W_6": 6, "W_7": 7, "W_TWO": 3, "W_180": 180, "W_TSX": 90}, 5),
           "LAG_RULES_V3": ({"W_1": 105, "W_6": 105, "W_7": 7, "W_TWO": 60, "W_180": 180, "W_TSX": 90}, 3)}
V3_MARKETS = {"AMEX": 105, "NASDAQ": 105, "NYSE": 105, "TSX": 90}


def warehouse(rows, filings, ex, extra_profile=()):
    """key_metrics FY rows and a profile for each (symbol, period end[, its own exchange, NO_LINE for none]) on
    exchange ex, extra_profile's (symbol, exchange) rows, and the income_statement filings (symbol, period end,
    filingDate[, period: FY when absent]), its date and filingDate VARCHAR as the warehouse holds them."""
    src = duckdb.connect()
    src.execute("CREATE TABLE key_metrics(symbol VARCHAR, marketCap DOUBLE, dateEpoch UINTEGER, period VARCHAR)")
    src.execute("CREATE TABLE income_statement(symbol VARCHAR, period VARCHAR, date VARCHAR, dateEpoch UINTEGER,"
                " filingDate VARCHAR)")
    src.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR)")
    for sym, p, *own in rows:
        src.execute("INSERT INTO key_metrics VALUES (?, 1e10, ?, 'FY')", [sym, ep(p)])
        line = own[0] if own else ex
        if line != NO_LINE:
            src.execute("INSERT INTO profile VALUES (?, ?)", [sym, line])
    for sym, e in extra_profile:
        src.execute("INSERT INTO profile VALUES (?, ?)", [sym, e])
    for sym, p, filed, *period in filings:
        src.execute("INSERT INTO income_statement VALUES (?, ?, ?, ?, ?)",
                    [sym, period[0] if period else "FY", p.isoformat(), ep(p), filed])
    return src


def dated(m, rows, filings, ex, client=tdc.FakeClient, cfg=None, tables=("metrics_cache", "ratios_cache"),
          first=None, extra_profile=()):
    """Module m's LagRule (on cfg, default its LAG_RULES_V1) on a leg (ex: its exchanges, None for a pooled book
    with no filter), its FY rows cached in `tables` (two by default) as a topic's fetch caches them, after a load on
    the rule `first` when given: ({table: {symbol: days from the period end to the availability day, None for a row
    never read}}, the block, the queries sent)."""
    c = client(warehouse(rows, filings, ex[0] if ex else None, extra_profile))
    con = duckdb.connect()
    flt = (f"symbol IN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({', '.join(repr(e) for e in ex)}))"
           if ex else "1=1")
    for t in tables:
        du.query_parquet(c, f"SELECT symbol, marketCap, dateEpoch AS filing_epoch FROM key_metrics WHERE {flt}", con, t)
    if first:
        m.LagRule(first).load(c, con, ex, list(tables), flt)
    lag = m.LagRule(cfg) if cfg else m.LagRule()
    lag.load(c, con, ex, list(tables), flt)
    got = {t: {s: None if a is None else (a - f) // DAY
               for s, a, f in con.execute(f"SELECT symbol, avail_epoch, filing_epoch FROM {t}").fetchall()}
           for t in tables}
    for t in tables:   # a screen takes one epoch from another, which UINTEGER refuses below 0
        kinds = [k for k, in con.execute(f"SELECT DISTINCT typeof(filing_epoch) FROM {t}").fetchall()]
        if kinds != ["BIGINT"]:
            got[t]["filing_epoch's type"] = kinds
    return got, lag.block(), c.sqls


def leg_failures(label, got, block, want, counts, markets, eras=None):
    """The leg's days per row in each table, its counts, and its block's markets: the days `markets` in leg order,
    each with its eras (default WANT_ERAS; none where absent)."""
    eras = WANT_ERAS if eras is None else eras
    out = [f"{label}: {t} days {d}, want {want}" for t, d in got.items() if d != want]
    if block["counts"] != counts:
        out.append(f"{label}: counts {block['counts']}, want {counts}")
    if {e: v["days"] for e, v in block["markets"].items()} != markets or list(block["markets"]) != list(markets):
        out.append(f"{label}: markets {block['markets']}, want the days {markets} in leg order")
    if {e: v.get("eras") for e, v in block["markets"].items()} != {e: eras.get(e) for e in markets}:
        out.append(f"{label}: eras {[v.get('eras') for v in block['markets'].values()]}, want {eras}")
    return out


def v2_failures(m):
    """lr-2's checks on module m."""
    v2, out = m.LAG_RULES_V2, []
    got, b, sqls = dated(m, MIXED_ROWS, MIXED_FILED, MIXED, cfg=v2)
    out += leg_failures("lr-2 NYSE+TSX+TSXV", got, b, WANT_MIXED, {"rows": 4, "us_filing_dated": 1, "unread": {}},
                        {"NYSE": 105, "TSX": 90, "TSXV": 120}, eras=WANT_ERAS_V2)
    if b["version"] != "lr-2" or b["us"] != US_BLOCK or list(b) != ["version", "rule", "us", "markets", "counts"]:
        out.append(f"lr-2 block {list(b)}, version {b['version']}, us {b['us']}")
    if max(map(len, sqls)) >= MAX_SQL:
        out.append(f"an lr-2 query of {max(map(len, sqls))} characters")
    got, b, sqls = dated(m, CANADA_ROWS, [], ["TSX", "TSXV"], cfg=v2)
    out += leg_failures("lr-2 Canada's era", got, b, WANT_CANADA, {"rows": 4, "us_filing_dated": None, "unread": {}},
                        {"TSX": 90, "TSXV": 120}, eras=WANT_ERAS_V2)
    if any("income_statement" in q for q in sqls):
        out.append("an lr-2 leg with no US line reads filing dates")
    got, b, _ = dated(m, POOL_ROWS, POOL_FILED, None, cfg=v2, extra_profile=POOL_PROFILE)
    out += leg_failures("lr-2 pooled", got, b, WANT_POOL, POOL_COUNTS, POOL_MARKETS, eras=WANT_ERAS_V2)
    first = copy.deepcopy(v2)
    first["markets"]["SGX"] = {"days": 10, "source": "x"}
    first["markets"]["NSE"]["days"] = 10
    got, b, _ = dated(m, POOL_ROWS, POOL_FILED, None, cfg=v2, extra_profile=POOL_PROFILE, first=first)
    out += leg_failures("lr-2 pooled, loaded over another entry", got, b, WANT_POOL, POOL_COUNTS, POOL_MARKETS,
                        eras=WANT_ERAS_V2)
    markets = v2["markets"]
    want = {**{e: v["days"] for e, v in m.LAG_RULES_V1["markets"].items()}, **V2_ADDED}
    if {e: v["days"] for e, v in markets.items()} != want:
        out.append(f"lr-2's days {sorted((e, v['days']) for e, v in markets.items())}, want {sorted(want.items())}")
    if {e: v["eras"] for e, v in markets.items() if "eras" in v} != WANT_ERAS_V2:
        out.append(f"lr-2's eras {[(e, v['eras']) for e, v in markets.items() if 'eras' in v]}, want {WANT_ERAS_V2}")
    if m.LAG_RULES_V1["markets"]["TSX"].get("eras"):
        out.append("lr-1's TSX entry changed: it has an era")
    out += [f"lr-2's {e} source {markets[e]['source']!r} names no {n}" for e, n in V2_RULE_NUMBERS.items()
            if n not in markets[e]["source"]]
    if v2["us"] != m.LAG_RULES_V1["us"]:
        out.append("lr-2's US rule differs from lr-1's")
    try:
        out.append(f"lr-2 gives a leg schedule: {m.LagRule(v2).days(['NSE'])} days")
    except ValueError:
        pass
    return out


def v3_failures(m):
    """lr-3's checks on module m."""
    out = []
    for name, (want, filed) in WANT_V3.items():
        got, b, _ = dated(m, V3_ROWS, V3_FILED, [*US, "TSX"], cfg=getattr(m, name))
        out += leg_failures(f"{name} on early filings", got, b, want,
                            {"rows": len(V3_ROWS), "us_filing_dated": filed, "unread": {}}, V3_MARKETS,
                            eras=WANT_ERAS_V2)
    if b["version"] != "lr-3" or b["us"] != {**US_BLOCK, "min_days": 7} or \
            list(b) != ["version", "rule", "us", "markets", "counts"]:
        out.append(f"lr-3 block {list(b)}, version {b['version']}, us {b['us']}")
    for cfg in (m.LAG_RULES_V3, m.LAG_RULES_V3_LISTED):
        if cfg["markets"] != m.LAG_RULES_V2["markets"] or cfg["us"] != {**m.LAG_RULES_V2["us"], "min_days": 7}:
            out.append(f"{cfg['version']} differs from lr-2 in more than its filing rule")
        if m.LAG_RULES_BY_VERSION.get(cfg["version"]) != cfg:
            out.append(f"{cfg['version']} isn't in LAG_RULES_BY_VERSION")
    texts = [c["rule"] for c in m.LAG_RULES_BY_VERSION.values()]
    if len(set(texts)) != 4:
        out.append("two lag rule versions share a rule text")
    return out


def unit_failures(m):
    """Every check above on module m (data_utils or a mutant of it)."""
    out = []
    try:
        got, b, sqls = dated(m, US_ROWS, US_FILED, US)
        out += leg_failures("US", got, b, WANT_US, US_COUNTS, {e: 105 for e in US})
        if list(b) != ["version", "rule", "us", "markets", "counts"] or b["version"] != "lr-1" or b["us"] != US_BLOCK:
            out.append(f"US block {list(b)}, version {b['version']}, us {b['us']}")
        if any(v["source"] != m.LAG_RULES_V1["us"]["source"] for v in b["markets"].values()):
            out.append(f"US block sources {[v['source'] for v in b['markets'].values()]}, want the US rule's")
        if max(map(len, sqls)) >= MAX_SQL:
            out.append(f"a query of {max(map(len, sqls))} characters")
        got, b, sqls = dated(m, NSE_ROWS, NSE_FILED, ["NSE"])
        out += leg_failures("NSE", got, b, WANT_NSE, {"rows": len(NSE_ROWS), "us_filing_dated": None}, {"NSE": 60})
        if any("income_statement" in q for q in sqls):
            out.append("a non-US leg reads filing dates")
        got, b, _ = dated(m, NSE_ROWS + NSE_ROWS[:1], NSE_FILED, ["NSE"], tables=("metrics_cache",))
        out += leg_failures("NSE, one table with a row twice", got, b, WANT_NSE,
                            {"rows": len(NSE_ROWS), "us_filing_dated": None}, {"NSE": 60})
        got, b, _ = dated(m, [("U_ND", P)], [], US, client=tdc.EmptyBytesClient)
        out += leg_failures("US, no filing", got, b, {"U_ND": 105}, {"rows": 1, "us_filing_dated": 0},
                            {e: 105 for e in US})
        for ex, rows, want in ERA_LEGS:
            got, b, _ = dated(m, rows, [], [ex])
            out += leg_failures(f"{ex}'s era", got, b, want, {"rows": len(rows), "us_filing_dated": None},
                                {ex: WANT_DAYS[ex]})
        cfg = copy.deepcopy(m.LAG_RULES_V1)
        cfg["markets"]["HKSE"]["eras"] = TWO_ERAS
        got, b, _ = dated(m, TWO_ERA_ROWS, [], ["HKSE"], cfg=cfg)
        out += leg_failures("two eras", got, b, WANT_TWO_ERAS, {"rows": len(TWO_ERA_ROWS), "us_filing_dated": None},
                            {"HKSE": 90}, eras={"HKSE": TWO_ERAS})
        for ex in REFUSED:
            try:
                out.append(f"{ex} not refused: {m.LagRule().days(ex)} days")
            except ValueError:
                pass
        if m.LagRule().days(["SHZ", "SHH"]) != 120:
            out.append(f"China {m.LagRule().days(['SHZ', 'SHH'])} days, want 120")
        markets = m.LAG_RULES_V1["markets"]
        if {e: v["days"] for e, v in markets.items()} != WANT_DAYS:
            out.append(f"lr-1's days {sorted((e, v['days']) for e, v in markets.items())}, want {sorted(WANT_DAYS.items())}")
        if {e: v["eras"] for e, v in markets.items() if "eras" in v} != WANT_ERAS:
            out.append(f"lr-1's eras {[(e, v['eras']) for e, v in markets.items() if 'eras' in v]}, want {WANT_ERAS}")
        out += [f"{e}'s source {markets[e]['source']!r} names no {n}" for e, n in RULE_NUMBERS.items()
                if n not in markets[e]["source"]]
        out += [f"the US source names no {n}" for n in US_RULE_NUMBERS if n not in m.LAG_RULES_V1["us"]["source"]]
        got, b, _ = dated(m, NSE_ROWS, NSE_FILED, ["NSE"], first=m.LAG_RULES_V1)
        out += leg_failures("NSE, loaded twice", got, b, WANT_NSE, {"rows": len(NSE_ROWS), "us_filing_dated": None},
                            {"NSE": 60})
        out += v2_failures(m) + v3_failures(m)
        out += [f"reusable({r}, {x!r}, {v}) is {not want}" for r, x, v, want in REUSE
                if m.reusable(r, x, getattr(m, v)) != want]
    except Exception as e:   # reported as an error: main() requires most mutants to fail on a value
        out.append(f"error: {type(e).__name__}: {e}")
    return out


# (saved result, exit method, lag rules' name, may a resumed run keep it)
REUSE = [({"exit_method": "ltp", "lag_rule": {"version": "lr-2"}}, "ltp", "LAG_RULES_V2", True),
         ({"lag_rule": {"version": "lr-2"}}, "drop", "LAG_RULES_V2", True),
         ({"exit_method": "ltp", "lag_rule": {"version": "lr-2"}}, "drop", "LAG_RULES_V2", False),
         ({"exit_method": "ltp", "lag_rule": {"version": "lr-1"}}, "ltp", "LAG_RULES_V2", False),
         ({"exit_method": "ltp"}, "ltp", "LAG_RULES_V2", False),
         ({"lag_rule": {"version": "lr-1"}}, "drop", "LAG_RULES_V1", True),
         ({"lag_rule": {"version": "lr-2"}}, "drop", "LAG_RULES_V3", False),
         ({"lag_rule": {"version": "lr-3"}}, "drop", "LAG_RULES_V3_LISTED", False),
         ({"lag_rule": {"version": "lr-3-listed"}}, "drop", "LAG_RULES_V3_LISTED", True)]


MUTANTS = {   # text replacements on data_utils.py
    "a saved leg kept under any lag rule": ('.get("version") == lag_rules["version"])', '.get("version") or True)'),
    "a saved leg kept under any exit method": ('result.get("exit_method", "drop") == exit_method', 'True'),
    "undated US rows at 104 days": ('"no_date_days": 105', '"no_date_days": 104'),
    "undated US rows at 106 days": ('"no_date_days": 105', '"no_date_days": 106'),
    "undated US rows at 45 days": ('"no_date_days": 105', '"no_date_days": 45'),
    "filing window 179 days": ('"window_days": 180', '"window_days": 179'),
    "filing window 181 days": ('"window_days": 180', '"window_days": 181'),
    "a filing on the period end counts": ('us.get("min_days", 1)', 'us.get("min_days", 0)'),
    "filing floor at six days": ('"min_days": 7', '"min_days": 6'),
    "filing floor at eight days": ('"min_days": 7', '"min_days": 8'),
    "lr-2 gets the floor": ('us.get("min_days", 1)', 'us.get("min_days", 7 if self.per_row else 1)'),
    "filing floor after MIN": (
        ">= TRY_CAST(date AS DATE) + {int(min_days)}\n"
        "          AND TRY_CAST(filingDate AS DATE) <= TRY_CAST(date AS DATE) + {int(window_days)}\n"
        "        GROUP BY symbol, dateEpoch",
        "> TRY_CAST(date AS DATE) AND TRY_CAST(filingDate AS DATE) <= TRY_CAST(date AS DATE) + {int(window_days)}"
        " GROUP BY symbol, dateEpoch HAVING filed >= MIN(TRY_CAST(date AS DATE)) + {int(min_days)}"),
    "the latest filing date": ("MIN(TRY_CAST(filingDate AS DATE))", "MAX(TRY_CAST(filingDate AS DATE))"),
    "read the day after the filing": ("CAST(filed AS TIMESTAMP)) FROM", "CAST(filed AS TIMESTAMP)) + 86400 FROM"),
    "dated by another year's filing": (' AND f.period_epoch = {t}.filing_epoch")', '")'),
    "a late filing capped at 105 days": ("SET public_epoch = f.filed_epoch FROM",
                                         "SET public_epoch = LEAST(f.filed_epoch, public_epoch) FROM"),
    "an early filing held to 45 days": ("SET public_epoch = f.filed_epoch FROM",
                                        "SET public_epoch = GREATEST(f.filed_epoch, CAST(filing_epoch AS BIGINT)"
                                        " + 45 * 86400) FROM"),
    "filing dates on every leg": ("sym_filter_sql if self.us else None", "sym_filter_sql"),
    "a quarterly filing dates a FY row": ("WHERE period = 'FY' AND ({sym_filter_sql})", "WHERE {sym_filter_sql}"),
    "India at 59 days": ('"NSE": (60, _INDIA)', '"NSE": (59, _INDIA)'),
    "India at 61 days": ('"NSE": (60, _INDIA)', '"NSE": (61, _INDIA)'),
    "Malaysia at 59 days": ('"KLS": (60, _KLS)', '"KLS": (59, _KLS)'),
    "Australia at 62 days": ('"ASX": (60, _ASX)', '"ASX": (62, _ASX)'),
    "South Africa at 120 days": ('"JNB": (90, _JNB)', '"JNB": (120, _JNB)'),
    "Singapore at 90 days": ('"SES": (60, _SES)', '"SES": (90, _SES)'),
    "TSXV at three months": ('"TWO": (90, _TAIWAN),', '"TWO": (90, _TAIWAN), "TSXV": (90, _THREE_MONTHS),'),
    "Hong Kong's era dropped": ('"HKSE": [{"period_end_before": "2010-12-31", "days": 120}],', ""),
    "Hong Kong's era a day later": ('"2010-12-31", "days": 120', '"2011-01-01", "days": 120'),
    "Hong Kong's era a day earlier": ('"2010-12-31", "days": 120', '"2010-12-30", "days": 120'),
    "Hong Kong's era at 119 days": ('"2010-12-31", "days": 120', '"2010-12-31", "days": 119'),
    "Singapore's era dropped": ('"SES": [{"period_end_before": "2003-12-31", "days": 90}],', ""),
    "Singapore's era a day later": ('"2003-12-31", "days": 90', '"2004-01-01", "days": 90'),
    "Singapore's era a day earlier": ('"2003-12-31", "days": 90', '"2003-12-30", "days": 90'),
    "Singapore's era at 89 days": ('"2003-12-31", "days": 90', '"2003-12-31", "days": 89'),
    "Australia's era dropped": ('"ASX": [{"period_end_before": "2004-06-30", "days": 75}],', ""),
    "Australia's era a day later": ('"2004-06-30", "days": 75', '"2004-07-01", "days": 75'),
    "Australia's era a day earlier": ('"2004-06-30", "days": 75', '"2004-06-29", "days": 75'),
    "Australia's era at 74 days": ('"2004-06-30", "days": 75', '"2004-06-30", "days": 74'),
    "eras not read": ("if eras else str(int(days))", "if False else str(int(days))"),
    "an era's date read inclusively": ("AS BIGINT) < {utc_epoch(", "AS BIGINT) <= {utc_epoch("),
    "the latest-dated era wins": ('key=lambda x: x["period_end_before"])',
                                  'key=lambda x: x["period_end_before"], reverse=True)'),
    "the block drops the eras": ('copy.deepcopy(self.cfg["markets"][e])',
                                 '{k: v for k, v in self.cfg["markets"][e].items() if k != "eras"}'),
    "two eras in one leg pass": ("any(x != eras[0] for x in eras)", "False"),
    "ASX's deadline cited as 4.3A": ("ASX Listing Rule 4.3B:", "ASX Listing Rule 4.3A:"),
    "Taiwan's first release left out": ('"TAI": (90, _TAIWAN + ', '"TAI": (90, _TAIWAN or '),
    "an unknown exchange passes": ("if None in days or len(set(days))", "if len(set(days))"),
    "two lags in one leg pass": ("len(set(days)) != 1", "len(set(days)) < 1"),
    "every row counted as dated": ("count(f.filed_epoch)", "count(*)"),
    "a non-US leg's count is 0": ("in by_ex) if self.us else None", "in by_ex)"),
    "rows counted with repeats": ('keys = f"SELECT DISTINCT symbol,', 'keys = f"SELECT symbol,'),
    "the US source not the rule's": ('"source": us["source"]', '"source": "x"'),
    "the empty result read": ("            if n:\n", "            if True:\n"),
    "the epochs left unsigned": ("ALTER filing_epoch TYPE BIGINT", "ALTER filing_epoch TYPE UINTEGER"),
    "the column added twice": ("ADD COLUMN IF NOT EXISTS avail_epoch", "ADD COLUMN avail_epoch"),
    "lr-2 reads a row with no profile line": ("WHERE l.symbol = {t}.symbol)\" if self.per_row else days",
                                              "WHERE l.symbol = {t}.symbol)\" if self.per_row else days\n"
                                              "            row_days = f\"COALESCE({row_days}, 60)\" if self.per_row"
                                              " else row_days"),
    "lr-2 TSXV at 90 days": ('"TSXV": (120, "NI', '"TSXV": (90, "NI'),
    "lr-2 MEX at 90 days": ('"MEX": (120,', '"MEX": (90,'),
    "lr-2 TLV at 120 days": ('"TLV": (90,', '"TLV": (120,'),
    "lr-2's eras not read": ("lag_days_sql(m['days'], m.get('eras', []))", "lag_days_sql(m['days'], [])"),
    "lr-2 reads a row with no entry at 105 days": ("(CASE l.exchange{whens} END)", "(CASE l.exchange{whens} ELSE 105 END)"),
    "lr-2 takes a line's last exchange by name": ("SELECT symbol, MIN(exchange) FROM", "SELECT symbol, MAX(exchange) FROM"),
    "lr-2 reads a US filing of a line it dates elsewhere": ("        if self.per_row:   # a line also", "        if False:   # a line also"),
    "lr-2 sends the filing query with no US line": ("\n                if has_us else None)", "\n                if True else None)"),
    "lr-2 dates every row by one market": ("THEN {lag_days_sql(m['days'], m.get('eras', []))}\"", "THEN 120\""),
    "lr-2 counts no unread rows": ('self.unread[e or "none"] = self.unread.get(e or "none", 0) + n', "pass"),
    "lr-2 keeps one group of a line with no exchange": ('self.unread.get(e or "none", 0) + n', "n"),
    "lr-2 drops US filings by NOT IN, which a NULL symbol voids": (
        "WHERE NOT EXISTS (SELECT 1 FROM lag_line l WHERE l.symbol =\"\n                        f\" lag_filed.symbol AND l.exchange IN",
        "WHERE symbol NOT IN (SELECT symbol FROM lag_line\"\n                        f\" WHERE exchange IN"),
    "lr-2 gives a leg schedule": ("        if self.per_row:\n            raise ValueError", "        if False:\n            raise ValueError"),
    "lr-2's Canadian era dropped": ('"TSX": _CANADA_PRE_2004, "TSXV": _CANADA_PRE_2004', '"TSXV": _CANADA_PRE_2004'),
    "lr-2's Canadian era a day later": ('"2004-12-31", "days": 140', '"2005-01-01", "days": 140'),
    "lr-2's Canadian era at 120 days": ('"2004-12-31", "days": 140', '"2004-12-31", "days": 120'),
    "lr-2's MEX source cites fr. I(a)": ("Art. 33 fr. I(b)", "Art. 33 fr. I(a)"),
    "lr-2's US rule its own": ('    "us": LAG_RULES_V1["us"],', '    "us": {**LAG_RULES_V1["us"], "window_days": 179},'),
}
# an empty result has no columns, and a column added twice: either raises
BY_ERROR = {"the empty result read", "the column added twice"}


def main():
    with open(DU_PATH) as fh:
        src = fh.read()
    base = unit_failures(du)
    if base:
        print("test_lag_rule: FAIL", base)
        sys.exit(1)
    survived, errored = [], []
    with tempfile.TemporaryDirectory() as tmp:
        for i, (name, (old, new)) in enumerate(MUTANTS.items()):
            if src.count(old) != 1:
                print(f"test_lag_rule: FAIL (mutant anchor found {src.count(old)} times: {name})")
                sys.exit(1)
            try:
                got = unit_failures(tdc.topic_from_text(src.replace(old, new), tmp, f"lag_mutant_{i}"))
            except Exception as e:   # a mutant that breaks the module's import
                got = [f"error: {type(e).__name__}: {e}"]
            if not got:
                survived.append(name)
            elif name not in BY_ERROR and all(f.startswith("error:") for f in got):
                errored.append(name)
    if survived or errored:
        print("test_lag_rule: FAIL (mutants survived:", survived, "; caught only by an error:", errored, ")")
        sys.exit(1)
    print(f"test_lag_rule: PASS ({len(US_ROWS)} US rows, {len(NSE_ROWS)} NSE rows, an empty filing result,"
          f" {sum(len(rows) for _, rows, _ in ERA_LEGS)} era boundary rows on {len(ERA_LEGS)} legs,"
          f" {len(TWO_ERA_ROWS)} rows under two eras, {len(REFUSED)} refused legs, {len(WANT_DAYS)} markets' days,"
          f" {len(RULE_NUMBERS)} sources' rule numbers; lr-2: {len(MIXED_ROWS)} rows on a mixed leg,"
          f" {len(CANADA_ROWS)} on Canada's era, {len(POOL_ROWS)} in a pooled book; lr-3: {len(V3_ROWS)} rows filed early or"
          f" late; {len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
