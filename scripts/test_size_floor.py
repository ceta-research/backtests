#!/usr/bin/env python3
"""Offline tests for the reporting currency of the latest FY cap in all 19 size screens."""
import contextlib
import io
from datetime import timedelta

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

import campaign_fixture as cf
import data_utils as du
from cli_utils import MKTCAP_THRESHOLD_MAP
from test_data_checks import FakeClient, EmptyBytesClient, cap_source, load_topic


DAY = cf.D
TOPICS = """
    cyclical-timing asset-growth fcf-conversion cash-conversion graham-net-net
    deleveraging fcf-compounders fcf-yield revenue-accel dividend-sustainability price-to-sales
    low-debt dividend-growth pe-mean-revert rising-yield graham-number
    52-week-high dcf-discount defensive-quality
""".split()


def quote(src, code, age, rate, on=DAY):
    day = on - timedelta(days=age)
    src.execute("INSERT INTO forex_prices_daily VALUES (?, ?, ?, ?)", ["USD" + code, day, cf.ep(day), rate])


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def picks(mod, con, floor):
    rows = mod.screen_stocks(con, DAY, floor)
    return ({s: v["mcap"] for s, v in rows.items()} if isinstance(rows, dict)
            else {s: cap for s, cap, *_ in rows})


def campaign(topic):
    """Same FY cap and price for two issuers, one reporting in MXN. Only its size test changes."""
    mod = load_topic(topic)
    with cf.source_db() as src:
        src.execute("UPDATE key_metrics SET reportedCurrency = 'MXN' WHERE symbol = 'HOME.DE'")
        quote(src, "MXN", 1, 20.0)   # 5bn MXN at 0.9 EUR/USD is EUR 225m
        quote(src, "MXN", -1, 0.9)   # the Graham figure uses the entry bar's own rate
        if topic in cf.WAVE3_ROWS:
            cf.WAVE3_ROWS[topic](src)
        with contextlib.redirect_stdout(io.StringIO()):
            con = mod.fetch_data_via_api(FakeClient(src), ["XETRA"], [DAY])
        with con:
            low, high = picks(mod, con, 200e6), picks(mod, con, 250e6)
            check(low.get("HOME.DE") == 5e9 and "HOME.DE" not in high, f"{topic} foreign: {low}, {high}")
            check(low.get("NOI2.DE") == high.get("NOI2.DE") == 5e9, f"{topic} local: {low}, {high}")
            if topic == "dcf-discount":
                check("HOME.DE" in picks(mod, con, 225e6), "DCF includes a cap exactly at the converted floor")
            if topic == "cyclical-timing":
                counts = [mod.compute_expansion_signal(con, DAY, f)[2] for f in (200e6, 250e6)]
                check(counts[0] == counts[1] + 1, f"signal: {counts}")


def revenue():
    """A cap can cross either way. The same exchange floor still applies to every slot."""
    mod = load_topic("revenue-accel")
    with cf.source_db() as src:
        src.execute("DELETE FROM forex_prices_daily")
        for code, age, rate in [("GBP", 7, 0.5), ("GBP", 7, 0.4), ("GBP", 8, 1.0), ("MXN", 8, 1.0),
                                ("CNY", 1, 8.0), ("CNY", 0, 0.1), ("CHF", 1, 0), ("CHF", 2, float("inf"))]:
            quote(src, code, age, rate)
        for sym, code, raw in [("HOME", "GBP", 600e6), ("NOI1", "CNY", 5e9), ("NOI2", "USD", 1e9),
                               ("DDD", "MXN", 5e9), ("EEE", None, 5e9), ("FFF", "CHF", 5e9)]:
            src.execute("UPDATE key_metrics SET reportedCurrency = ?, marketCap = ? WHERE symbol = ? AND date = ?",
                        [code, raw, sym, cf.FYS[-1]])
        # A tie on date, cap and ROE takes the same row whichever the insertion order.
        src.execute("INSERT INTO key_metrics SELECT * REPLACE ('CNY' AS reportedCurrency) FROM key_metrics"
                    " WHERE symbol = 'HOME' AND date = ?", [cf.FYS[-1]])
        for order in ("ASC", "DESC"):
            src.execute(f"CREATE OR REPLACE TABLE key_metrics AS FROM key_metrics ORDER BY reportedCurrency {order}")
            with contextlib.redirect_stdout(io.StringIO()):
                con = mod.fetch_data_via_api(FakeClient(src), ["NYSE"], [DAY, DAY + timedelta(days=1)])
            with con:
                got = picks(mod, con, 1e9)
                check(got.get("HOME") == 600e6 and "NOI1" not in got, f"two-way conversion: {got}")
                check(not got.keys() & {"NOI2", "DDD", "EEE", "FFF"}, f"strict, stale or missing: {got}")
                check(got.get("BBB") == 5e9, f"same currency: {got}")
                check(con.execute("SELECT floor_fx('GBP', ?)", [cf.ep(DAY)]).fetchone() == (0.5,),
                      "largest valid close wins a tie on the last eligible day")
                check(con.execute("SELECT floor_fx('GBP', ?), floor_fx('CNY', ?)",
                                  [cf.ep(DAY) + 86400] * 2).fetchone() == (None, 0.1), "rate as of next day")


def cap_fx_source():
    src = cap_source()
    src.execute("ALTER TABLE key_metrics ADD COLUMN reportedCurrency VARCHAR")
    src.execute("CREATE TABLE forex_prices_daily(symbol VARCHAR, date DATE, dateEpoch BIGINT, close DOUBLE)")
    return src


def check_m():
    """A USD filer over HKD 2bn must reach check M even though its raw cap is below 2bn."""
    with cap_fx_source() as src, duckdb.connect() as con:
        quote(src, "HKD", 1, 8.0)
        for name, cap, ccy in [("LOCAL", 3e9, "HKD"), ("SMALL", 5e8, "HKD"), ("FOREIGN", 5e8, "USD")]:
            src.execute("INSERT INTO key_metrics VALUES (?, 'FY', ?, ?, 0.2, 0.1, ?, ?)",
                        [name, cf.FYS[-1], cf.ep(cf.FYS[-1]), cap, ccy])
        con.execute("CREATE TABLE metrics_cache AS SELECT * FROM (VALUES "
                    "('LOCAL', 3e9, 'HKD', ?), ('SMALL', 5e8, 'HKD', ?), ('FOREIGN', 5e8, 'USD', ?))"
                    " m(symbol, marketCap, reportedCurrency, filing_epoch)", [cf.ep(cf.FYS[-1])] * 3)
        client = FakeClient(src)
        du.load_floor_fx(client, con, ["HKSE"], [DAY])
        du.load_cap_check(client, con, "1=1", 2e9)
        check(con.execute("SELECT symbol FROM cap_check ORDER BY 1").fetchall() == [("FOREIGN",), ("LOCAL",)],
              "M checks newly eligible USD row and leaves the small local row out")
        check(con.execute("SELECT symbol FROM cap_inputs").fetchall() == [("LOCAL",)], "unchanged sibling inputs")
        con.execute("UPDATE cap_check SET cap_div = 2 WHERE symbol = 'FOREIGN'")
        con.execute("ALTER TABLE metrics_cache ADD COLUMN avail_epoch BIGINT DEFAULT 0")
        sql = f"SELECT symbol FROM ({du.checked_metrics_sql()}) km WHERE {du.checked_floor_sql(DAY, du.CAP_FAIL_TEST)}"
        check(con.execute(sql, [cf.ep(DAY), 2e9, 2e9]).fetchall() == [("FOREIGN",)], "checked floor event")


def check_m_horizon():
    """A later FX quote can't add evidence to an earlier market-cap check."""
    with cap_fx_source() as src:
        later = DAY.replace(year=DAY.year + 1)
        quote(src, "HKD", 1, 8.0)
        quote(src, "HKD", 1, 8.2, on=later)
        for fy, cap in zip(cf.FYS[-2:], (248e6, 500e6)):
            src.execute("INSERT INTO key_metrics VALUES ('FOREIGN', 'FY', ?, ?, 0.2, 0.1, ?, 'USD')",
                        [fy, cf.ep(fy), cap])
            src.execute("INSERT INTO stock_eod VALUES ('FOREIGN', ?, ?, 10.0, 10.0, 1000)", [fy, cf.ep(fy)])
        # Only the older row has a raw close. It supplies a factor of 10 even though
        # USD 248m falls short at HKD 8 per dollar and clears the floor at 8.2.
        fy = cf.FYS[-2]
        src.execute("INSERT INTO stock_prices_non_split_adjusted_daily VALUES ('FOREIGN', ?, ?, 1.0, 1000)",
                    [fy, cf.ep(fy)])
        for dates in ([DAY], [DAY, later]):
            with duckdb.connect() as con:
                client = FakeClient(src)
                du.query_parquet(client, "SELECT symbol, marketCap, reportedCurrency, dateEpoch AS filing_epoch,"
                                 " dateEpoch AS avail_epoch FROM key_metrics", con, "metrics_cache")
                du.load_floor_fx(client, con, ["HKSE"], dates)
                du.load_cap_check(client, con, "1=1", 2e9)
                sql = f"SELECT symbol FROM ({du.checked_metrics_sql()}) km WHERE km.rn = 1 AND "
                picks = con.execute(sql + du.checked_floor_sql(DAY, "km.cap_used > ?"), [cf.ep(DAY), 2e9]).fetchall()
                drops = con.execute(sql + du.checked_floor_sql(DAY, du.CAP_FAIL_TEST), [cf.ep(DAY), 2e9, 2e9]).fetchall()
                check((picks, drops) == ([], [("FOREIGN",)]), f"check M for {dates}: {picks}, {drops}")


def missing_rates():
    with cf.source_db() as src, duckdb.connect() as con:
        con.execute("CREATE TABLE metrics_cache AS SELECT 'EUR' AS reportedCurrency")
        src.execute("DELETE FROM forex_prices_daily")
        client = EmptyBytesClient(src)
        du.load_floor_fx(client, con, ["XETRA"], [DAY])
        check(not client.sqls, "a local leg needs no rates")
        du.load_floor_fx(client, con, ["NYSE"], [DAY])
        check(con.execute("SELECT floor_fx('EUR', ?)", [cf.ep(DAY)]).fetchone() == (None,), "missing rate")
        client.last_query_cut = True
        try:
            du.load_floor_fx(client, con, ["NYSE"], [DAY])
        except RuntimeError as err:
            check("row cap" in str(err), str(err))
        else:
            raise AssertionError("truncated rates accepted")
        client.last_query_cut = False
        quote(src, "EUR", 1, 0.9)
        du.load_floor_fx(client, con, ["NYSE"], [DAY])
        check(con.execute("SELECT floor_fx('EUR', ?)", [cf.ep(DAY)]).fetchone() == (0.9,), "retry after cut")


if __name__ == "__main__":
    for ex in MKTCAP_THRESHOLD_MAP:
        check(du.floor_currency([ex]) is not None, f"unmapped {ex}")
    net = load_topic("graham-net-net")
    check(du.floor_currency(["ASX"], net.NETNET_MKTCAP_THRESHOLDS, net.DEFAULT_MKTCAP) == "USD", "net-net default")
    check(du.floor_currency(["TSX", "LSE"]) == du.floor_currency(["LSE", "TSX"]) == "GBP", "tied minimum")
    check(du.floor_currency(["MEX"]) == "MXN" and du.floor_currency(["BRU"]) == "EUR", "market codes")
    missing_rates()
    check_m()
    check_m_horizon()
    revenue()
    for name in TOPICS:
        campaign(name)
    print(f"test_size_floor: passed all {len(TOPICS)} screens and FX checks")
