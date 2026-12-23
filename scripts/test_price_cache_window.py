#!/usr/bin/env python3
"""Offline tests for the d+11 price-cache window across the 34 next-day backtests.

Verifies:
1. Static audit across every */backtest.py: `end = d + timedelta(days=10)` and
   `entry_end = d + timedelta(days=10)` appear only in the two offset-0 topics
   (`dcf-threshold` and `quality-momentum`), while all 34 next-day topics cache
   to `d + timedelta(days=11)`.
2. End-to-end synthetic warehouse checks (`fetch_data_via_api` + `run_backtest`
   with `offset_days=1`) on three topics covering every code pattern:
   - `ev-ebitda` (`end = d + timedelta(days=11)`, `data_utils.get_prices`)
   - `price-momentum` (`entry_end = d + timedelta(days=11)`, extended lookback,
     `data_utils.get_prices`)
   - `asset-light` (`end = d + timedelta(days=11)`, local `get_price`)
   Each proves a stock whose only bar in `[d, d+15]` lands on `d + 11` gets an
   entry (and exit on `exit_d + 11`) price, a bar on `d + 12` stays out, and a
   source mutant reverting `days=11` to `days=10` drops the day-11 stock.
"""

import glob
import os
import re
import sys
import tempfile
from datetime import date, timedelta

import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from data_utils import get_prices, utc_epoch
from test_data_checks import FakeClient, load_topic, topic_from_text

END_TOPICS = {
    "asset-light", "capex-efficiency", "earnings-consistency", "equity-growth",
    "etf-crowding", "etf-rebalancing", "etf-underowned", "ev-ebitda",
    "fcf-growth", "garp", "graham-timing", "high-yield", "high-yield-quality",
    "interest-coverage", "low-pe", "magic-formula", "market-share",
    "net-debt-ebitda", "ocf-growth", "owner-earnings", "peg-ratio", "qarp",
    "rd-efficiency", "revenue-surprise", "small-cap", "small-value",
    "tangible-book", "trending-value", "working-capital", "yield-gap",
}
ENTRY_END_TOPICS = {
    "oversold-quality", "price-momentum", "value-momentum",
    "volume-confirmed-momentum",
}
OFFSET_ZERO_TOPICS = {"dcf-threshold", "quality-momentum"}

CACHE_10_RE = re.compile(r"^\s*(end|entry_end)\s*=\s*d\s*\+\s*timedelta\(days=10\)", re.M)
CACHE_11_END_RE = re.compile(r"^\s*end\s*=\s*d\s*\+\s*timedelta\(days=11\)", re.M)
CACHE_11_ENTRY_RE = re.compile(r"^\s*entry_end\s*=\s*d\s*\+\s*timedelta\(days=11\)", re.M)


def check(cond, msg):
    if not cond:
        raise AssertionError(msg)


def _bar(sym, d, px, vol=100000.0):
    return (sym, d.isoformat(), utc_epoch(d), px, vol)


def test_static_audit():
    found_10 = set()
    for path in sorted(glob.glob(os.path.join(ROOT, "*", "backtest.py"))):
        topic = os.path.basename(os.path.dirname(path))
        text = open(path).read()
        if CACHE_10_RE.search(text):
            found_10.add(topic)
        if topic in END_TOPICS:
            check(CACHE_11_END_RE.search(text), f"{topic}: missing `end = d + timedelta(days=11)`")
        if topic in ENTRY_END_TOPICS:
            check(CACHE_11_ENTRY_RE.search(text), f"{topic}: missing `entry_end = d + timedelta(days=11)`")
        if topic in OFFSET_ZERO_TOPICS:
            check("offset_days" not in text, f"{topic}: expected offset-0 topic without offset_days")

    check(found_10 == OFFSET_ZERO_TOPICS,
          f"expected d+10 cache only in {sorted(OFFSET_ZERO_TOPICS)}, got {sorted(found_10)}")


def _ev_ebitda_warehouse(d0, d1):
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR)")
    con.execute("CREATE TABLE key_metrics(symbol VARCHAR, evToEBITDA DOUBLE, returnOnEquity DOUBLE,"
                " marketCap DOUBLE, dateEpoch BIGINT, period VARCHAR)")
    con.execute("CREATE TABLE stock_eod(symbol VARCHAR, date VARCHAR, dateEpoch BIGINT,"
                " adjClose DOUBLE, volume DOUBLE)")

    fillers = [f"F{i:02d}.DE" for i in range(12)]
    all_syms = fillers + ["DAY11_IN.DE", "DAY11_OUT.DE", "DAY12.DE"]
    filing = utc_epoch(date(2020, 12, 31))

    con.executemany("INSERT INTO profile VALUES (?, ?)", [(s, "XETRA") for s in all_syms])
    con.executemany(
        "INSERT INTO key_metrics VALUES (?, ?, ?, ?, ?, ?)",
        [(s, 5.0, 0.20, 5e9, filing, "FY") for s in all_syms],
    )

    bars = [
        _bar("SPY", d0 + timedelta(days=1), 100.0),
        _bar("SPY", d1 + timedelta(days=1), 110.0),
        _bar("^GDAXI", d0 + timedelta(days=1), 100.0),
        _bar("^GDAXI", d1 + timedelta(days=1), 110.0),
    ]
    for s in fillers:
        bars.append(_bar(s, d0 + timedelta(days=1), 100.0))
        bars.append(_bar(s, d1 + timedelta(days=1), 100.0))
    # Only bar near entry is on d0+11; normal exit on d1+1 -> +26%
    bars.append(_bar("DAY11_IN.DE", d0 + timedelta(days=11), 100.0))
    bars.append(_bar("DAY11_IN.DE", d1 + timedelta(days=1), 126.0))
    # Normal entry on d0+1; only bar near exit is on d1+11 -> +26%
    bars.append(_bar("DAY11_OUT.DE", d0 + timedelta(days=1), 100.0))
    bars.append(_bar("DAY11_OUT.DE", d1 + timedelta(days=11), 126.0))
    # Outside [d0+1, d0+11]: must not enter
    bars.append(_bar("DAY12.DE", d0 + timedelta(days=12), 100.0))
    bars.append(_bar("DAY12.DE", d1 + timedelta(days=1), 200.0))

    con.executemany("INSERT INTO stock_eod VALUES (?, ?, ?, ?, ?)", bars)
    return con


def _run_ev_ebitda(mod, d0, d1):
    src = _ev_ebitda_warehouse(d0, d1)
    con = mod.fetch_data_via_api(FakeClient(src), ["XETRA"], [d0, d1], verbose=False)
    try:
        ep = get_prices(con, ["DAY11_IN.DE", "DAY12.DE"], d0, offset_days=1)
        xp = get_prices(con, ["DAY11_OUT.DE"], d1, offset_days=1)
        res = mod.run_backtest(con, [d0, d1], mktcap_min=1e8, use_costs=False, verbose=False,
                               offset_days=1, benchmark_symbol="SPY", exit_method="drop")
        return ep, xp, res[0]
    finally:
        con.close()
        src.close()


def test_ev_ebitda():
    d0, d1 = date(2022, 1, 3), date(2023, 1, 2)
    mod = load_topic("ev-ebitda")
    ep, xp, row = _run_ev_ebitda(mod, d0, d1)
    check(ep.get("DAY11_IN.DE") == 100.0, f"ev-ebitda: DAY11_IN entry={ep.get('DAY11_IN.DE')}")
    check("DAY12.DE" not in ep, f"ev-ebitda: DAY12 unexpectedly priced: {ep}")
    check(xp.get("DAY11_OUT.DE") == 126.0, f"ev-ebitda: DAY11_OUT exit={xp.get('DAY11_OUT.DE')}")
    check(row["stocks_held"] == 14, f"ev-ebitda: expected 14 held, got {row['stocks_held']}")
    want_ret = (0.26 + 0.26) / 14
    check(abs(row["portfolio_return"] - want_ret) < 1e-6,
          f"ev-ebitda: return {row['portfolio_return']} != {want_ret}")

    # Mutant: revert cache end to d+10 and confirm both day-11 names drop
    raw = open(os.path.join(ROOT, "ev-ebitda", "backtest.py")).read()
    old = "end = d + timedelta(days=11)"
    check(old in raw, "ev-ebitda mutant anchor missing")
    with tempfile.TemporaryDirectory() as tmp:
        mut = topic_from_text(raw.replace(old, "end = d + timedelta(days=10)", 1), tmp, "mut_ev_ebitda")
        m_ep, m_xp, m_row = _run_ev_ebitda(mut, d0, d1)
    check("DAY11_IN.DE" not in m_ep, f"ev-ebitda mutant still cached DAY11_IN: {m_ep}")
    check("DAY11_OUT.DE" not in m_xp, f"ev-ebitda mutant still cached DAY11_OUT: {m_xp}")
    check(m_row["stocks_held"] == 12 and abs(m_row["portfolio_return"]) < 1e-6,
          f"ev-ebitda mutant unexpectedly held day-11 stocks: {m_row}")


def _price_momentum_warehouse(d0, d1):
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR)")
    con.execute("CREATE TABLE key_metrics(symbol VARCHAR, marketCap DOUBLE, dateEpoch BIGINT, period VARCHAR)")
    con.execute("CREATE TABLE stock_eod(symbol VARCHAR, date VARCHAR, dateEpoch BIGINT,"
                " adjClose DOUBLE, volume DOUBLE)")

    fillers = [f"F{i:02d}.DE" for i in range(12)]
    all_syms = fillers + ["DAY11_IN.DE", "DAY11_OUT.DE", "DAY12.DE"]
    filing = utc_epoch(date(2020, 12, 31))

    con.executemany("INSERT INTO profile VALUES (?, ?)", [(s, "XETRA") for s in all_syms])
    con.executemany("INSERT INTO key_metrics VALUES (?, ?, ?, ?)", [(s, 5e9, filing, "FY") for s in all_syms])

    bars = [
        _bar("SPY", d0 + timedelta(days=1), 100.0),
        _bar("SPY", d1 + timedelta(days=1), 110.0),
        _bar("^GDAXI", d0 + timedelta(days=1), 100.0),
        _bar("^GDAXI", d1 + timedelta(days=1), 110.0),
    ]
    mom_start = d0 - timedelta(days=365)
    mom_end = d0 - timedelta(days=30)
    for s in all_syms:
        bars.append(_bar(s, mom_start, 100.0))
        bars.append(_bar(s, mom_end, 130.0))
    for s in fillers:
        bars.append(_bar(s, d0 + timedelta(days=1), 100.0))
        bars.append(_bar(s, d1 + timedelta(days=1), 100.0))
    bars.append(_bar("DAY11_IN.DE", d0 + timedelta(days=11), 100.0))
    bars.append(_bar("DAY11_IN.DE", d1 + timedelta(days=1), 128.0))
    bars.append(_bar("DAY11_OUT.DE", d0 + timedelta(days=1), 100.0))
    bars.append(_bar("DAY11_OUT.DE", d1 + timedelta(days=11), 128.0))
    bars.append(_bar("DAY12.DE", d0 + timedelta(days=12), 100.0))
    bars.append(_bar("DAY12.DE", d1 + timedelta(days=1), 200.0))

    con.executemany("INSERT INTO stock_eod VALUES (?, ?, ?, ?, ?)", bars)
    return con


def _run_price_momentum(mod, d0, d1):
    src = _price_momentum_warehouse(d0, d1)
    con = mod.fetch_data_via_api(FakeClient(src), ["XETRA"], [d0, d1], verbose=False)
    try:
        ep = get_prices(con, ["DAY11_IN.DE", "DAY12.DE"], d0, offset_days=1)
        xp = get_prices(con, ["DAY11_OUT.DE"], d1, offset_days=1)
        res = mod.run_backtest(con, [d0, d1], mktcap_min=1e8, use_costs=False, verbose=False,
                               offset_days=1, benchmark_symbol="SPY", exit_method="drop")
        return ep, xp, res[0]
    finally:
        con.close()
        src.close()


def test_price_momentum():
    d0, d1 = date(2022, 1, 3), date(2023, 1, 2)
    mod = load_topic("price-momentum")
    ep, xp, row = _run_price_momentum(mod, d0, d1)
    check(ep.get("DAY11_IN.DE") == 100.0, f"price-momentum: DAY11_IN entry={ep.get('DAY11_IN.DE')}")
    check("DAY12.DE" not in ep, f"price-momentum: DAY12 unexpectedly priced: {ep}")
    check(xp.get("DAY11_OUT.DE") == 128.0, f"price-momentum: DAY11_OUT exit={xp.get('DAY11_OUT.DE')}")
    check(row["stocks_held"] == 14, f"price-momentum: expected 14 held, got {row['stocks_held']}")
    want_ret = (0.28 + 0.28) / 14
    check(abs(row["portfolio_return"] - want_ret) < 1e-6,
          f"price-momentum: return {row['portfolio_return']} != {want_ret}")

    # Single-rebalance fetch proves d0+11 entry is covered without a later lookback window overlapping it
    src_single = _price_momentum_warehouse(d0, d1)
    con_single = mod.fetch_data_via_api(FakeClient(src_single), ["XETRA"], [d0], verbose=False)
    try:
        ep_single = get_prices(con_single, ["DAY11_IN.DE", "DAY12.DE"], d0, offset_days=1)
    finally:
        con_single.close()
        src_single.close()
    check(ep_single.get("DAY11_IN.DE") == 100.0 and "DAY12.DE" not in ep_single,
          f"price-momentum single-date entry={ep_single}")

    # Mutant: revert entry_end to d+10. On [d0, d1], d1's 410-day lookback still overlaps d0+11,
    # so the final rebalance exit (d1+11) drops; on [d0] alone, d0+11 entry drops.
    raw = open(os.path.join(ROOT, "price-momentum", "backtest.py")).read()
    old = "entry_end = d + timedelta(days=11)"
    check(old in raw, "price-momentum mutant anchor missing")
    with tempfile.TemporaryDirectory() as tmp:
        mut = topic_from_text(raw.replace(old, "entry_end = d + timedelta(days=10)", 1), tmp, "mut_pm")
        _, m_xp, m_row = _run_price_momentum(mut, d0, d1)
        src_m = _price_momentum_warehouse(d0, d1)
        con_m = mut.fetch_data_via_api(FakeClient(src_m), ["XETRA"], [d0], verbose=False)
        try:
            m_ep_single = get_prices(con_m, ["DAY11_IN.DE"], d0, offset_days=1)
        finally:
            con_m.close()
            src_m.close()
    check("DAY11_OUT.DE" not in m_xp, f"price-momentum mutant still cached DAY11_OUT: {m_xp}")
    check("DAY11_IN.DE" not in m_ep_single, f"price-momentum mutant still cached single-date DAY11_IN: {m_ep_single}")
    check(m_row["stocks_held"] == 13 and abs(m_row["portfolio_return"] - 0.28 / 13) < 1e-6,
          f"price-momentum mutant unexpectedly held DAY11_OUT: {m_row}")


def _asset_light_warehouse(d0, d1):
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR, sector VARCHAR)")
    con.execute("CREATE TABLE income_statement(symbol VARCHAR, revenue DOUBLE, grossProfit DOUBLE,"
                " dateEpoch BIGINT, period VARCHAR)")
    con.execute("CREATE TABLE balance_sheet(symbol VARCHAR, totalAssets DOUBLE, dateEpoch BIGINT, period VARCHAR)")
    con.execute("CREATE TABLE cash_flow_statement(symbol VARCHAR, capitalExpenditure DOUBLE,"
                " dateEpoch BIGINT, period VARCHAR)")
    con.execute("CREATE TABLE key_metrics(symbol VARCHAR, marketCap DOUBLE, dateEpoch BIGINT, period VARCHAR)")
    con.execute("CREATE TABLE stock_eod(symbol VARCHAR, date VARCHAR, dateEpoch BIGINT,"
                " adjClose DOUBLE, volume DOUBLE)")

    # 25 heavy peers ensure all 5 light names sit in the top quintile (PERCENT_RANK >= 25/29 > 0.80)
    heavy = [f"H{i:02d}.DE" for i in range(25)]
    light = ["L00.DE", "L01.DE", "DAY11_IN.DE", "DAY11_OUT.DE", "DAY12.DE"]
    filing = utc_epoch(date(2020, 12, 31))

    for s in heavy:
        con.execute("INSERT INTO profile VALUES (?, 'XETRA', 'Industrials')", [s])
        con.execute("INSERT INTO income_statement VALUES (?, 1e8, 2e7, ?, 'FY')", [s, filing])
        con.execute("INSERT INTO balance_sheet VALUES (?, 1e9, ?, 'FY')", [s, filing])
        con.execute("INSERT INTO cash_flow_statement VALUES (?, -5e7, ?, 'FY')", [s, filing])
        con.execute("INSERT INTO key_metrics VALUES (?, 5e9, ?, 'FY')", [s, filing])

    for i, s in enumerate(light):
        con.execute("INSERT INTO profile VALUES (?, 'XETRA', 'Technology')", [s])
        con.execute("INSERT INTO income_statement VALUES (?, ?, ?, ?, 'FY')",
                    [s, 1e9 + i * 1e6, 8e8 + i * 1e6, filing])
        con.execute("INSERT INTO balance_sheet VALUES (?, 1e8, ?, 'FY')", [s, filing])
        con.execute("INSERT INTO cash_flow_statement VALUES (?, -1e6, ?, 'FY')", [s, filing])
        con.execute("INSERT INTO key_metrics VALUES (?, 5e9, ?, 'FY')", [s, filing])

    bars = [
        _bar("SPY", d0 + timedelta(days=1), 100.0),
        _bar("SPY", d1 + timedelta(days=1), 110.0),
        _bar("^GDAXI", d0 + timedelta(days=1), 100.0),
        _bar("^GDAXI", d1 + timedelta(days=1), 110.0),
    ]
    for s in heavy + ["L00.DE", "L01.DE"]:
        bars.append(_bar(s, d0 + timedelta(days=1), 100.0))
        bars.append(_bar(s, d1 + timedelta(days=1), 100.0))
    bars.append(_bar("DAY11_IN.DE", d0 + timedelta(days=11), 100.0))
    bars.append(_bar("DAY11_IN.DE", d1 + timedelta(days=1), 120.0))
    bars.append(_bar("DAY11_OUT.DE", d0 + timedelta(days=1), 100.0))
    bars.append(_bar("DAY11_OUT.DE", d1 + timedelta(days=11), 120.0))
    bars.append(_bar("DAY12.DE", d0 + timedelta(days=12), 100.0))
    bars.append(_bar("DAY12.DE", d1 + timedelta(days=1), 200.0))

    con.executemany("INSERT INTO stock_eod VALUES (?, ?, ?, ?, ?)", bars)
    return con


def _run_asset_light(mod, d0, d1):
    src = _asset_light_warehouse(d0, d1)
    con = mod.fetch_data_via_api(FakeClient(src), ["XETRA"], [d0, d1], verbose=False)
    try:
        ep_11 = mod.get_price(con, "DAY11_IN.DE", d0, offset_days=1)
        ep_12 = mod.get_price(con, "DAY12.DE", d0, offset_days=1)
        xp_11 = mod.get_price(con, "DAY11_OUT.DE", d1, offset_days=1)
        res = mod.run_backtest(con, [d0, d1], mktcap_min=1e8, use_costs=False, verbose=False,
                               offset_days=1, benchmark_symbol="SPY", exit_method="drop")
        return ep_11, ep_12, xp_11, res[0]
    finally:
        con.close()
        src.close()


def test_asset_light():
    d0, d1 = date(2022, 1, 3), date(2023, 1, 2)
    mod = load_topic("asset-light")
    ep_11, ep_12, xp_11, row = _run_asset_light(mod, d0, d1)
    check(ep_11 == 100.0, f"asset-light: DAY11_IN entry={ep_11}")
    check(ep_12 is None, f"asset-light: DAY12 unexpectedly priced={ep_12}")
    check(xp_11 == 120.0, f"asset-light: DAY11_OUT exit={xp_11}")
    check(row["light_count"] == 4, f"asset-light: expected 4 priced light stocks, got {row}")
    want_ret = (0.20 + 0.20) / 4
    check(abs(row["light_return"] - want_ret) < 1e-6, f"asset-light: return {row['light_return']} != {want_ret}")

    raw = open(os.path.join(ROOT, "asset-light", "backtest.py")).read()
    old = "end = d + timedelta(days=11)"
    check(old in raw, "asset-light mutant anchor missing")
    with tempfile.TemporaryDirectory() as tmp:
        mut = topic_from_text(raw.replace(old, "end = d + timedelta(days=10)", 1), tmp, "mut_al")
        m_ep11, _, m_xp11, m_row = _run_asset_light(mut, d0, d1)
    check(m_ep11 is None and m_xp11 is None, f"asset-light mutant cached day-11: {m_ep11}, {m_xp11}")
    check(m_row["light_count"] == 2 and abs(m_row["light_return"]) < 1e-6,
          f"asset-light mutant unexpectedly held day-11 stocks: {m_row}")


def main():
    test_static_audit()
    test_ev_ebitda()
    test_price_momentum()
    test_asset_light()
    print("ALL PASS: 34 topics cache to d+11 (static audit + ev-ebitda, price-momentum, asset-light end-to-end & mutants)")


if __name__ == "__main__":
    main()
