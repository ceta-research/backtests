#!/usr/bin/env python3
"""Offline check that asset-growth pairs each company's current FY balance row with ITS OWN prior year (no network).

screen_stocks takes the latest FY balance-sheet, key-metrics and ratios rows made public in the 400 days to
the rebalance date (avail_epoch, which a stand-in for the lag rule sets 45 days after each period end here),
then the latest balance row 300-430 days before the current one in the same reportedCurrency (NULL matches
NULL), among the lines in `universe`. An earlier screen paired the current row with any row at least 410 days
old, so a skipped year, a stub or a currency switch still ranked. A line
left without a prior row is unranked, and the screen's prior_year_guard record counts it
(currency_switch, no_prior_in_window). Every mutant of the topic's source must trip a check, by changing
the book or the record and not by raising. test_fcf_conversion_selection.py runs diff, screen and
brazil_failures from here on its own caches.

Usage:
    python scripts/test_asset_growth_selection.py [repo root]
"""
import calendar
import itertools
import os
import sys
import types
from datetime import date, timedelta

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = (os.path.abspath(sys.argv[1]) if len(sys.argv) > 1
        else os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
PATH = os.path.join(ROOT, "asset-growth", "backtest.py")
with open(PATH) as fh:
    SRC = fh.read()
sys.path.insert(0, ROOT)
from data_utils import (DataChecks, UniverseRules, UNIVERSE_RULES_V2, empty_cap_check,   # noqa: E402
                        mark_nvdr_twins, utc_epoch as ep)
from window_mutants import fy_source  # noqa: E402
from lag_fixture import readable_after   # noqa: E402

D = date(2020, 7, 1)
D2 = date(2019, 7, 1)                   # a second screen, for the record's order
FLOOR = 1e9
PUBLIC_AFTER = 45                       # days from a period end to the day its row is public, in these fixtures
CUTOFF = D - timedelta(days=PUBLIC_AFTER)          # 2020-05-17: public on D
STALE = D - timedelta(days=400 + PUBLIC_AFTER)     # 2019-04-13: public 400 days before D, too long ago
FY17, FY18, FY19 = date(2017, 12, 31), date(2018, 12, 31), date(2019, 12, 31)
STUB = date(2019, 6, 30)                # 184 days before FY19
IN_LAG = date(2020, 6, 15)
PRIOR_TA = 1000.0
DECOY_TA = 2000.0                       # paired with any current row: growth under -45%, out of the band
_curr = itertools.count(1)


def back(d, days):
    return d - timedelta(days=days)


def load(src):
    mod = types.ModuleType("asset_growth_selection")
    mod.__file__ = PATH
    exec(compile(src, PATH, "exec"), mod.__dict__)
    return mod


def co(*days, curr=None, ta=None, ccy="USD", ccys=None, extra=(), km=None, fr=None, bad=(), roe=0.2,
       roa=0.1, opm=0.2, mcap=5e9, px=5.0, isin=None, universe=True, ineligible=False):
    """One FY row per day in each cache: the last day carries `curr` (default a distinct 1000 + n, so every
    book ranks on growth alone), earlier days PRIOR_TA, all in `ccy`.

    ta/ccys override a day's totalAssets (None drops the balance row) or reportedCurrency; extra adds balance
    rows (day, totalAssets, currency); km/fr give the days of the key-metrics and ratios rows (default every
    day); a `bad` day's key-metrics and ratios rows fail ROE, ROA and margin; ineligible writes check M's
    'ineligible' rule on the last key-metrics row.
    """
    curr = PRIOR_TA + next(_curr) if curr is None else curr
    t = {d: (curr if d == days[-1] else PRIOR_TA) for d in days}
    t.update(ta or {})
    c = {d: ccy for d in days}
    c.update(ccys or {})
    return {"bal": [(d, t[d], c[d]) for d in days if t[d] is not None] + list(extra),
            "km": tuple(days if km is None else km), "fr": tuple(days if fr is None else fr), "bad": set(bad),
            "roe": roe, "roa": roa, "opm": opm, "mcap": mcap, "px": px, "isin": isin, "universe": universe,
            "ineligible": ineligible, "growth": (curr - PRIOR_TA) / PRIOR_TA}


def year(curr_day, gap=365, **kw):
    return co(back(curr_day, gap), curr_day, **kw)


ON_FY19 = {"km": (FY19,), "fr": (FY19,)}    # key metrics and ratios inside the window, whatever the balance rows
COMPANIES = {
    # fiscal calendars
    "DEC": year(FY19),
    "MAR": co(date(2019, 3, 31), date(2020, 3, 31)),
    "JUN": year(date(2019, 6, 30)),
    "SEP": year(date(2019, 9, 30)),
    "WK53": co(date(2018, 12, 29), date(2020, 1, 4)),            # 53-week year, 371 days
    "WK52": co(date(2018, 9, 29), date(2019, 9, 28)),            # 52-week year, 364 days
    # a skipped year: no prior row in the window, out
    "GAP": co(FY17, FY19),
    "GAP_JUN": co(date(2017, 6, 30), date(2019, 6, 30)),
    # a stub 184 days before the current row is not the prior year: skipped past, or out when it is alone
    "STUB": co(FY18, STUB, FY19, ta={STUB: DECOY_TA}),
    "STUB_ONLY": co(STUB, FY19),
    # two rows inside the window (396 and 334 days back): the later one is the prior year
    "TWO": co(date(2018, 11, 30), date(2019, 1, 31), FY19, ta={date(2018, 11, 30): DECOY_TA}),
    # the gap bounds are inclusive
    "EDGE_MIN": year(FY19, gap=300),
    "EDGE_MAX": year(FY19, gap=430),
    "UNDER_MIN": year(FY19, gap=299),
    "OVER_MAX": year(FY19, gap=431),
    # the current balance row: public less than 400 days before D, and by D
    "CUR_444": year(STALE + timedelta(days=1), **ON_FY19),
    "CUR_445": year(STALE, **ON_FY19),
    "CUR_446": year(STALE - timedelta(days=1), **ON_FY19),
    "CUR_45": year(CUTOFF),
    "CUR_44": year(CUTOFF + timedelta(days=1)),                  # its T-409 row is current, with no prior
    "LAGGED": co(FY18, FY19, IN_LAG, ta={FY19: PRIOR_TA + next(_curr), IN_LAG: DECOY_TA}, bad=(IN_LAG,)),
    # key metrics and ratios: the same window
    "KM_444": year(FY19, km=(FY18, STALE + timedelta(days=1))),
    "KM_445": year(FY19, km=(FY18, STALE)),
    "KM_OLD": year(FY19, km=(FY18,)),
    "FR_444": year(FY19, fr=(FY18, STALE + timedelta(days=1))),
    "FR_445": year(FY19, fr=(FY18, STALE)),
    "FR_OLD": year(FY19, fr=(FY18,)),
    # the reporting currency: prior then current
    "CCY_SWITCH": year(FY19, ccys={FY18: "AUD"}),
    "CCY_SAME": year(FY19, ccy="AUD"),
    "NULL_NULL": year(FY19, ccy=None),
    "NULL_AUD": year(FY19, ccy="AUD", ccys={FY18: None}),
    "AUD_NULL": year(FY19, ccy=None, ccys={FY18: "AUD"}),
    # the prior date also holds a larger USD row, first on the tie-break: AUD still pairs with AUD
    "TWO_CCY": year(FY19, ccy="AUD", extra=[(FY18, DECOY_TA, "USD")]),
    # the growth band (-20%, +10%) is open at both ends
    "G_MAX": year(FY19, curr=1100.0),
    "G_MAX_IN": year(FY19, curr=1099.9),
    "G_MIN": year(FY19, curr=800.0),
    "G_MIN_IN": year(FY19, curr=800.1),
    # the other tests: out, and a line they fail is not counted by the guard either
    "LOW_ROE": year(FY19, roe=0.05),
    "LOW_ROA": year(FY19, roa=0.04),
    "LOW_OPM": year(FY19, opm=0.09),
    "LOW_ROE_GAP": co(FY17, FY19, roe=0.05),
    "SMALL": year(FY19, mcap=1e6),
    "SMALL_GAP": co(FY17, FY19, mcap=1e6),
    "INELIG": year(FY19, ineligible=True),                       # check M: no cap_used, under the floor
    # the universe rules removed these lines: never ranked, never counted
    "OUTSIDE": year(FY19, universe=False),
    "OUTSIDE_GAP": co(FY17, FY19, universe=False),
    # same ISIN: the line with an entry price is kept
    "TWIN_A": year(FY19, px=None, isin="US0000000001"),
    "TWIN_B": year(FY19, isin="US0000000001"),
}
NO_PRIOR = {"GAP", "GAP_JUN", "STUB_ONLY", "UNDER_MIN", "OVER_MAX", "CUR_44"}
SWITCHED = {"CCY_SWITCH", "NULL_AUD", "AUD_NULL"}
OUT = NO_PRIOR | SWITCHED | {
    "CUR_445", "CUR_446", "KM_445", "KM_OLD", "FR_445", "FR_OLD", "G_MAX", "G_MIN", "LOW_ROE", "LOW_ROA",
    "LOW_OPM", "LOW_ROE_GAP", "SMALL", "SMALL_GAP", "INELIG", "OUTSIDE", "OUTSIDE_GAP", "TWIN_A"}


def ranked(companies, out, n=30):
    """The expected book: (symbol, marketCap) by growth ascending, then symbol, top n."""
    keep = sorted((s for s in companies if s not in out), key=lambda s: (companies[s]["growth"], s))
    return [(s, companies[s]["mcap"]) for s in keep[:n]]


EXPECT = ranked(COMPANIES, OUT)
GUARD_D = {"rebalance_date": D.isoformat(), "currency_switch": len(SWITCHED), "no_prior_in_window": len(NO_PRIOR)}

# More than 30 qualify: the switched line would rank first if paired, so its slot goes to the 31st filler.
CROWD = {f"F{i:02d}": year(FY19, curr=900.0 + 5 * i) for i in range(31)}
CROWD["SWITCH"] = year(FY19, curr=850.0, ccys={FY18: "AUD"})
CROWD_EXPECT = ranked(CROWD, {"SWITCH"})

# ur-2's Brazil class twins: one slot per company, the ordinary line when priced, else a priced sibling.
BRAZIL = {
    "BRAA3.SA": year(FY19, isin="BRBRAAACNOR1"), "BRAA4.SA": year(FY19, isin="BRBRAAACNPR2"),  # ordinary priced
    "BRBB3.SA": year(FY19, px=None), "BRBB4.SA": year(FY19),                                    # a stand-in
    "BRCC3.SA": year(FY19, px=None), "BRCC4.SA": year(FY19), "BRCC11.SA": year(FY19),          # two siblings
    "BREE3.SA": year(FY19, px=None), "BREE4.SA": year(FY19, px=None),                           # neither priced
    "BRFF3.SA": year(FY19), "BRFF11.SA": year(FY19),   # a priced unit sorts before its priced ordinary line
}
BRAZIL_BOOK = {"BRAA3.SA", "BRBB4.SA", "BRCC11.SA", "BREE3.SA", "BRFF3.SA"}
BRAZIL_STAND_INS = [{"rebalance_date": D.isoformat(), "symbols": ["BRBB4.SA", "BRCC11.SA"]}]

# ur-2's line_starts: AZZA3.SA's rows and bars before 2024-08-27 copy Arezzo's ARZZ3.SA, so a screen before that
# day holds Arezzo once; from it AZZA3.SA ranks. Their ISINs differ, so without the cut both are held.
D_POST, FY24 = date(2025, 7, 1), date(2024, 12, 31)
AREZZO = {"ARZZ3.SA": year(FY19, curr=1000.5, isin="BRARZZACNOR3"),
          "AZZA3.SA": year(FY19, curr=1000.5, isin="BRAZZAACNOR9")}
AREZZO_POST = {"AZZA3.SA": year(FY24, curr=1000.5, isin="BRAZZAACNOR9")}
AZZA3_INELIG = {"AZZA3.SA": year(FY19, curr=1000.5, ineligible=True, isin="BRAZZAACNOR9")}   # check M's case
# 30 qualify besides AZZA3.SA, which would rank first: left out, its slot goes to the 30th filler
AREZZO_CROWD = {**{f"F{i:02d}": year(FY19, curr=900.0 + 5 * i) for i in range(30)},
                "AZZA3.SA": year(FY19, curr=850.0, isin="BRAZZAACNOR9")}


def db(companies, epoch_type="UINTEGER", on=D):
    """The caches screen_stocks reads. The warehouse's dateEpoch is unsigned 32-bit."""
    con = duckdb.connect()
    e = f"filing_epoch {epoch_type}, period VARCHAR"
    con.execute(f"CREATE TABLE balance_cache(symbol VARCHAR, totalAssets DOUBLE, {e}, reportedCurrency VARCHAR)")
    con.execute(f"CREATE TABLE metrics_cache(symbol VARCHAR, returnOnEquity DOUBLE, returnOnAssets DOUBLE,"
                f" marketCap DOUBLE, {e})")
    con.execute(f"CREATE TABLE ratios_cache(symbol VARCHAR, operatingProfitMargin DOUBLE, {e})")
    con.execute("CREATE TABLE universe(symbol VARCHAR)")
    con.execute("CREATE TABLE prices_cache(symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, close DOUBLE,"
                " volume DOUBLE)")
    con.execute("CREATE TABLE isin_map(symbol VARCHAR, isin VARCHAR, isActivelyTrading BOOLEAN, home_ccy BOOLEAN)")
    empty_cap_check(con)
    for s, c in companies.items():
        for d, ta, ccy in c["bal"]:
            con.execute("INSERT INTO balance_cache VALUES (?, ?, ?, 'FY', ?)", [s, ta, ep(d), ccy])
        for d in c["km"]:
            q = (-1.0, -1.0) if d in c["bad"] else (c["roe"], c["roa"])
            con.execute("INSERT INTO metrics_cache VALUES (?, ?, ?, ?, ?, 'FY')", [s, *q, c["mcap"], ep(d)])
        for d in c["fr"]:
            con.execute("INSERT INTO ratios_cache VALUES (?, ?, ?, 'FY')", [s, -1.0 if d in c["bad"] else c["opm"], ep(d)])
        if c["ineligible"]:
            con.execute("INSERT INTO cap_check (symbol, filing_epoch, rule) VALUES (?, ?, 'ineligible')",
                        [s, ep(c["km"][-1])])
        if c["universe"]:
            con.execute("INSERT INTO universe VALUES (?)", [s])
        if c["px"]:
            con.execute("INSERT INTO prices_cache VALUES (?, ?, ?, ?, 1e6)", [s, ep(on + timedelta(days=1)), c["px"], c["px"]])
        con.execute("INSERT INTO isin_map VALUES (?, ?, TRUE, TRUE)", [s, c["isin"]])
    readable_after(con, ("balance_cache", "metrics_cache", "ratios_cache"), PUBLIC_AFTER)
    mark_nvdr_twins(con)     # the twin key's columns, as a data-checks run has them
    return con


def diff(label, got, want):
    if got == want:
        return []
    names, wnames = [r[0] for r in got], [r[0] for r in want]
    if set(names) != set(wnames):
        return [f"{label}: missing {sorted(set(wnames) - set(names))}, extra {sorted(set(names) - set(wnames))}"]
    return [f"{label}: {got} != {want}"]


def screen(mod, con, d, **kw):
    return [(r[0], r[1]) for r in mod.screen_stocks(con, d, FLOOR, offset_days=1, **kw)]


def checked_failures(mod):
    """The screen with data checks on and the guard recording: the same book, check M's event, and the
    record's counts at D, sorted by date and equal whichever date is screened first."""
    out = []
    con, g, dc = db(COMPANIES), mod.PriorYearGuard(), DataChecks("on")
    out += diff("book (data checks on)", screen(mod, con, D, dc=dc, guard=g), EXPECT)
    caps = sorted((e["symbol"], e["rule"]) for e in dc.events if e["check"] == "cap")
    if caps != [("INELIG", "ineligible")]:
        out.append(f"check M events {caps}")
    screen(mod, con, D2, guard=g)
    b = g.block()
    if list(b) != ["rule", "dropped", "by_reason", "by_period"]:
        out.append(f"prior_year_guard keys {list(b)}")
    per = b.get("by_period", [])
    if [p.get("rebalance_date") for p in per] != [D2.isoformat(), D.isoformat()] or per[-1:] != [GUARD_D]:
        out.append(f"prior_year_guard by_period {per}, want ... {GUARD_D}")
    sums = {k: sum(p[k] for p in per) for k in ("currency_switch", "no_prior_in_window")}
    if b.get("by_reason") != sums or b.get("dropped") != sum(sums.values()):
        out.append(f"prior_year_guard totals {b.get('dropped')} {b.get('by_reason')}, by_period sums {sums}")
    g2 = mod.PriorYearGuard()
    for d in (D, D2):
        screen(mod, con, d, guard=g2)
    if g2.block() != b:
        out.append("prior_year_guard depends on the order the dates are screened")
    con, g = db(CROWD), mod.PriorYearGuard()
    out += diff("crowd book", screen(mod, con, D, guard=g), CROWD_EXPECT)
    if g.block()["by_period"] != [{"rebalance_date": D.isoformat(), "currency_switch": 1, "no_prior_in_window": 0}]:
        out.append(f"crowd prior_year_guard {g.block()['by_period']}")
    return out


def brazil_failures(mod, db, companies):
    """Each SAO company of companies (BRAZIL's lines, as db(companies) caches them) holds one line, with the
    topic's data checks on and off and its universe rules: the ordinary line when it has an entry price; else its
    first priced sibling, which the leg's UniverseRules records as a stand-in; the ordinary line again when no
    line is priced."""
    out = []
    for label, dc in (("data checks off", None), ("data checks on", DataChecks("on", mod.DATA_CHECKS))):
        con, ur = db(companies), UniverseRules(mod.UNIVERSE_RULES)
        ur.mark_twins(con)
        got = {s for s, _ in screen(mod, con, D, dc=dc, ur=ur)}
        if got != BRAZIL_BOOK:
            out.append(f"Brazil book ({label}): {sorted(got)}, want {sorted(BRAZIL_BOOK)}")
        stand = ur.block()["class_stand_ins"]["by_period"]
        if stand != BRAZIL_STAND_INS:
            out.append(f"Brazil stand-ins ({label}): {stand}, want {BRAZIL_STAND_INS}")
    return out


def sao_rules(companies):
    """A leg's ur-2 rules after its profile rows: every fixture line kept, so line_starts reads them."""
    ur = UniverseRules(UNIVERSE_RULES_V2)
    ur.sector_rows([{"symbol": s, "exchange": "SAO", "cik": None, "companyName": s, "non_ordinary": None}
                    for s in companies])
    return ur


def arezzo_failures(mod):
    """Before AZZA3.SA's first own day a screen holds Arezzo once, as ARZZ3.SA, with data checks on and off,
    and check M reads no event for the cut line; from that day AZZA3.SA ranks. The block lists the line."""
    out = []
    for label, dc in (("data checks off", None), ("data checks on", DataChecks("on"))):
        ur = sao_rules(AREZZO)
        got = {s for s, _ in screen(mod, db(AREZZO), D, dc=dc, ur=ur)}
        if got != {"ARZZ3.SA"}:
            out.append(f"Arezzo before 2024-08-27 ({label}): {sorted(got)}, want ['ARZZ3.SA']")
        got = {s for s, _ in screen(mod, db(AREZZO_POST, on=D_POST), D_POST, dc=dc, ur=sao_rules(AREZZO_POST))}
        if got != {"AZZA3.SA"}:
            out.append(f"Arezzo after 2024-08-27 ({label}): {sorted(got)}, want ['AZZA3.SA']")
    lines = [(r["symbol"], r["first_day"]) for r in ur.block().get("line_starts", {}).get("lines", [])]
    if lines != [("AZZA3.SA", "2024-08-27")]:
        out.append(f"line_starts block {lines}")
    dc = DataChecks("on")
    screen(mod, db(AZZA3_INELIG), D, dc=dc, ur=sao_rules(AZZA3_INELIG))
    caps = [e["symbol"] for e in dc.events if e["check"] == "cap"]
    if caps:
        out.append(f"check M events for a line before its first own day: {caps}")
    got, want = {s for s, _ in screen(mod, db(AREZZO_CROWD), D, ur=sao_rules(AREZZO_CROWD))}, set(AREZZO_CROWD) - {"AZZA3.SA"}
    if got != want:
        out.append(f"the left-out line's slot: missing {sorted(want - got)}, extra {sorted(got - want)}")
    if mod._started("SELECT 1", []) != "SELECT 1":
        out.append("the candidates SQL changes when no line is left out")
    return out


TWIN_TERM = "OR COALESCE(_i.class_twin, FALSE) "


def ranking_mutant_failures():
    """data_utils' shared twin ranking with its class_twin term dropped must fail brazil_failures: a priced unit
    would take its priced ordinary line's slot."""
    import data_utils
    orig = data_utils._twin_ranked_sql
    if TWIN_TERM not in orig("SELECT 'X' AS symbol", D, 1, 1.0):
        print("test_asset_growth_selection: FAIL (shared ranking mutant anchor not found)")
        sys.exit(1)
    try:
        data_utils._twin_ranked_sql = lambda *a, **k: orig(*a, **k).replace(TWIN_TERM, "")
        return brazil_failures(load(SRC), db, BRAZIL)
    finally:
        data_utils._twin_ranked_sql = orig


# Sweep: one company per month-end fiscal calendar, FY2009-FY2021 rows growing 5% a year, screened at every
# July rebalance 2012-2021. GAPPY_* never have two consecutive years; SWITCH15 reports in AUD to FY2014 and
# in USD from FY2015, so only the 2016 screen leaves it unranked.
SWEEP_YEARS = range(2012, 2022)
CALENDARS = {calendar.month_abbr[m].upper(): (m, calendar.monthrange(2021, m)[1]) for m in range(1, 13)}


def sweep_companies():
    rows = {name: {date(y, m, dd): (PRIOR_TA * 1.05 ** (y - 2009), "USD") for y in range(2009, 2022)}
            for name, (m, dd) in CALENDARS.items()}
    rows["GAPPY_DEC"] = {d: v for d, v in rows["DEC"].items() if d.year % 2 == 0}
    rows["GAPPY_JUN"] = {d: v for d, v in rows["JUN"].items() if d.year % 2 == 0}
    rows["SWITCH15"] = {d: (ta, "AUD" if d.year < 2015 else "USD") for d, (ta, _) in rows["DEC"].items()}
    out = {}
    for s, r in rows.items():
        days = tuple(sorted(r))
        out[s] = {**co(*days, px=None), "bal": [(d, *r[d]) for d in days]}
    return out


def sweep(mod):
    con, g, out = db(sweep_companies()), mod.PriorYearGuard(), []
    for y in SWEEP_YEARS:
        want = set(CALENDARS) | ({"SWITCH15"} if y != 2016 else set())
        got = {s for s, _ in screen(mod, con, date(y, 7, 1), guard=g)}
        if got != want:
            out.append(f"sweep {y}: missing {sorted(want - got)}, extra {sorted(got - want)}")
    want = [{"rebalance_date": date(y, 7, 1).isoformat(), "currency_switch": int(y == 2016),
             "no_prior_in_window": 2 * (y % 2)} for y in SWEEP_YEARS]
    if g.block()["by_period"] != want:
        out.append(f"sweep prior_year_guard {g.block()['by_period']}")
    return out


def failures(src, epoch_types=("UINTEGER",)):
    out = []
    try:
        mod = load(src)
        for t in epoch_types:   # the book first: it reads only what any version of the screen takes
            out += diff(f"book ({t})", screen(mod, db(COMPANIES, t), D), EXPECT)
        return out + checked_failures(mod) + brazil_failures(mod, db, BRAZIL) + arezzo_failures(mod) + sweep(mod)
    except Exception as e:  # reported as an error: main() does not count it as a caught mutant
        return out + [f"error: {type(e).__name__}: {e}"]


CUR_WHERE = "FROM balance_cache\n            WHERE avail_epoch <= ? AND public_epoch > ?\n"
KM_WHERE = "WHERE m.avail_epoch <= ? AND m.public_epoch > ?\n"
FR_WHERE = "FROM ratios_cache\n            WHERE avail_epoch <= ? AND public_epoch > ?\n"
SEMI = "          AND bc.symbol IN (SELECT symbol FROM universe)\n"
BAND = "{growth} < ? AND {growth} > ?)"
DAY = "target_epoch = utc_epoch(target_date)"
DEDUP = ("FROM ({isin_dedup_sql(paired, target_date, offset_days, MIN_ENTRY_PRICE,\n"
         "                              twin_key=(dc is not None and dc.on) or bool(UNIVERSE_RULES.get(\"class_twins\")))})")
# name: [(old, new), ...]; every `old` must occur exactly once in the source
MUTANTS = {
    # Brazil's class twins
    "class twins not keyed in the screen": [("twin_key=(dc is not None and dc.on) or bool(UNIVERSE_RULES.get(\"class_twins\")))",
                                            "twin_key=dc is not None and dc.on)")],
    "stand-ins not recorded": [("ur.stand_ins([s for s, _ in picked], target_date)", "pass")],
    # ur-2's line_starts
    "no line starts": [("late = ur.not_started(target_date) if ur is not None else []", "late = []")],
    "a line left out after the top-30 cut": [
        ('candidates = _started(_candidates_sql(checked_floor_sql(target_date, "km.cap_used > ?")), late)', 'candidates = _candidates_sql(checked_floor_sql(target_date, "km.cap_used > ?"))'),
        ("picked = [(r[0], r[1]) for r in rows]", "picked = [(r[0], r[1]) for r in rows if r[0] not in late]")],
    "check M reads a line before its first own day": [
        ("_paired(_started(_candidates_sql(checked_floor_sql(target_date, CAP_FAIL_TEST), events=True), late))",
         "_paired(_candidates_sql(checked_floor_sql(target_date, CAP_FAIL_TEST), events=True))")],
    # the prior row: data_utils.prior_fy_sql pairs it (test_screen_inputs.py), on asset growth's own days
    "lower gap bound 301 days": [("PRIOR_FY_MIN_DAYS = 300 ", "PRIOR_FY_MIN_DAYS = 301 ")],
    "upper gap bound 429 days": [("PRIOR_FY_MAX_DAYS = 430 ", "PRIOR_FY_MAX_DAYS = 429 ")],
    "upper gap bound admits a skipped year": [("PRIOR_FY_MAX_DAYS = 430 ", "PRIOR_FY_MAX_DAYS = 800 ")],
    "gap bounds swapped": [("PRIOR_FY_MIN_DAYS, PRIOR_FY_MAX_DAYS)}", "PRIOR_FY_MAX_DAYS, PRIOR_FY_MIN_DAYS)}")],
    "the guard's reason dropped": [("bp.prior_guard{extra}", "CAST(NULL AS VARCHAR) AS prior_guard{extra}")],
    "an unpaired line left out of the count": [("AND (bp.prior_guard IS NOT NULL OR (", "AND ((")],
    # the current rows
    "every read a day early": [(DAY, DAY + " + 86400")],
    "every read a day late": [(DAY, DAY + " - 86400")],
    "current rows public for 401 days": [("MAX_PUBLIC_AGE_DAYS = 400 ", "MAX_PUBLIC_AGE_DAYS = 401 ")],
    "current rows public for 399 days": [("MAX_PUBLIC_AGE_DAYS = 400 ", "MAX_PUBLIC_AGE_DAYS = 399 ")],
    "current balance row read by its period end": [(CUR_WHERE, CUR_WHERE.replace("avail_epoch <=", "filing_epoch <="))],
    "current balance row's age counted from its period end": [
        (CUR_WHERE, CUR_WHERE.replace("public_epoch >", "filing_epoch >"))],
    "balance bound inclusive": [(CUR_WHERE, CUR_WHERE.replace("public_epoch > ?", "public_epoch >= ?"))],
    "no age bound on the balance row": [(CUR_WHERE, CUR_WHERE.replace("AND public_epoch > ?", "AND ? IS NOT NULL"))],
    "key-metrics bound inclusive": [(KM_WHERE, KM_WHERE.replace("m.public_epoch > ?", "m.public_epoch >= ?"))],
    "no age bound on key metrics": [(KM_WHERE, "WHERE m.avail_epoch <= ? AND ? IS NOT NULL\n")],
    "key metrics read before they are public": [(KM_WHERE, "WHERE ? IS NOT NULL AND m.public_epoch > ?\n")],
    "ratios bound inclusive": [(FR_WHERE, FR_WHERE.replace("public_epoch > ?", "public_epoch >= ?"))],
    "no age bound on ratios": [(FR_WHERE, FR_WHERE.replace("AND public_epoch > ?", "AND ? IS NOT NULL"))],
    "ratios read before they are public": [(FR_WHERE, FR_WHERE.replace("avail_epoch <= ? AND", "? IS NOT NULL AND"))],
    # the universe and the tests
    "no universe semi-join": [(SEMI, "")],
    "growth band closed": [(BAND, "{growth} <= ? AND {growth} >= ?)")],
    "no size floor": [('sql(checked_floor_sql(target_date, "km.cap_used > ?"))', 'sql("? IS NOT NULL")')],
    "the floor on the raw cap": [('sql(checked_floor_sql(target_date, "km.cap_used > ?"))', 'sql("km.marketCap > ?")')],
    "same-ISIN dedup removed": [(DEDUP, "FROM ({paired})")],
    "ranking reversed": [("ORDER BY asset_growth ASC, symbol", "ORDER BY asset_growth DESC, symbol")],
}


def main():
    base = failures(SRC, epoch_types=("UINTEGER", "BIGINT"))
    if base:
        print("test_asset_growth_selection: FAIL")
        for f in base:
            print("  ", f)
        sys.exit(1)
    if not ranking_mutant_failures():
        print("test_asset_growth_selection: FAIL (the shared ranking's class_twin term can go unnoticed)")
        sys.exit(1)
    survived, broken = [], []
    sql = fy_source(SRC)
    for name, edits in MUTANTS.items():
        src = sql
        for old, new in edits:
            if sql.count(old) != 1:
                print(f"test_asset_growth_selection: FAIL (mutant anchor not unique: {name})")
                sys.exit(1)
            src = src.replace(old, new)
        got = failures(src)
        if not got:
            survived.append(name)
        elif any(f.startswith("error:") for f in got):
            broken.append((name, got))
    if survived or broken:
        print("test_asset_growth_selection: FAIL (mutants survived:", survived, "; mutants that raised:", broken, ")")
        sys.exit(1)
    print(f"test_asset_growth_selection: PASS ({len(COMPANIES)} companies, {len(CROWD)} in the crowd,"
          f" {len(CALENDARS)} fiscal calendars x {len(SWEEP_YEARS)} rebalances, {len(MUTANTS)} mutants caught)")


if __name__ == "__main__":
    main()
