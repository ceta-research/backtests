#!/usr/bin/env python3
"""Offline checks that both Graham topics test and rank on the close, and book returns on adjClose (no network).

The figure per share (NCAV or the Graham Number) is adjusted for splits and never for dividends, as
stock_eod.close is. adjClose is lowered by every dividend paid since, so on it an old price looks cheaper than it was.

Each topic's own fetch, screen and run_backtest run on a made-up warehouse, and each mutant of its source must fail
the check it names.

Usage:
    python scripts/test_graham_price_basis.py
"""
import contextlib
import io
import os
import sys
from datetime import date

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
from lag_fixture import PeriodEndLag  # noqa: E402
from source_text import from_text  # noqa: E402
from test_gn_selection import FakeClient, ep  # noqa: E402

D, BAR, FY = date(2020, 4, 1), date(2020, 4, 2), date(2019, 12, 31)
EXIT, EXIT_BAR = date(2021, 4, 1), date(2021, 4, 2)
FIGURE = 10.0
# topic: (figure column, the figure's name in conv, an adjClose under the topic's own floor on it, that floor)
TOPICS = {"graham-net-net": ("grahamNetNet", "ncav_px", 0.4, "0.50"),
          "graham-number": ("grahamNumber", "gn_px", 0.0, "0")}
# symbol: its bars on BAR, each (close, adjClose)
LINES = {
    "PAID": [(12.0, 3.0)],                   # above its figure, under it on adjClose alone: out
    "DEEP": [(9.0, 2.0)],                    # first on adjClose, last on the close
    "PLAIN": [(5.0, 5.0)],
    "ADJUP": [(8.0, 12.0)],                  # adjClose above the figure, the close under it: in
    "NOCLOSE": [(None, 5.0)],
    "ZERO": [(0.0, 5.0)],
    "TWICE": [(5.0, 4.0), (12.0, 4.0)],      # two bars that tie on adjClose: the larger close decides
    "TWICER": [(12.0, 4.0), (5.0, 4.0)],
    "LOW": [(5.0, None)],                    # adjClose under the topic's floor (filled per topic): out
}
BOOK = [("PLAIN", 0.5), ("ADJUP", 0.8), ("DEEP", 0.9)]


def warehouse(topic, bars=True):
    column, _, low, _ = TOPICS[topic]
    src = duckdb.connect()
    src.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR, country VARCHAR, isin VARCHAR,"
                " isActivelyTrading BOOLEAN, currency VARCHAR, isAdr BOOLEAN)")
    src.execute(f"CREATE TABLE key_metrics(symbol VARCHAR, period VARCHAR, dateEpoch BIGINT, {column} DOUBLE,"
                " marketCap DOUBLE, currentRatio DOUBLE, reportedCurrency VARCHAR)")
    src.execute("CREATE TABLE stock_eod(symbol VARCHAR, date DATE, dateEpoch BIGINT, adjClose DOUBLE, volume DOUBLE,"
                " close DOUBLE)")
    for i, (sym, prices) in enumerate(LINES.items()):
        src.execute("INSERT INTO profile VALUES (?, 'NYSE', 'US', ?, TRUE, 'USD', FALSE)", [sym, f"US{i:010d}"])
        src.execute("INSERT INTO key_metrics VALUES (?, 'FY', ?, ?, 1e12, 2.0, 'USD')", [sym, ep(FY), FIGURE])
        if bars:
            for close, adj in prices:
                src.execute("INSERT INTO stock_eod VALUES (?, ?, ?, ?, 1e6, ?)",
                            [sym, BAR, ep(BAR), low if sym == "LOW" else adj, close])
    if bars:   # a year on: PLAIN's close as it was, one dividend in adjClose
        src.execute("INSERT INTO stock_eod VALUES ('PLAIN', ?, ?, 6.25, 1e6, 5.0)", [EXIT_BAR, ep(EXIT_BAR)])
    return src


def fetched(mod, topic, bars=True):
    with contextlib.redirect_stdout(io.StringIO()):
        return mod.fetch_data_via_api(FakeClient(warehouse(topic, bars)), ["NYSE"], [D, EXIT], lag=PeriodEndLag(45))


def failures(mod, topic):
    out = []
    try:
        con = fetched(mod, topic)
        got = [(sym, round(ratio, 9)) for sym, _, ratio in mod.screen_stocks(con, D, 1e6, figures=True)]
        if got != BOOK:
            out.append(f"book {got} != {BOOK}")
        mod.MIN_STOCKS = 1
        [period] = mod.run_backtest(con, [D, EXIT], 1e6, use_costs=False)
        if period["stocks_held"] != 1 or period["portfolio_return"] != 0.25:
            out.append(f"return {period['portfolio_return']} on {period['stocks_held']} names, want PLAIN's 0.25")
    except Exception as e:
        out.append(f"error: {type(e).__name__}: {str(e).splitlines()[0][:120]}")
    try:
        con = fetched(mod, topic, bars=False)
        got = mod.screen_stocks(con, D, 1e6)
        if got:
            out.append(f"empty prices: book {got}")
    except Exception as e:
        out.append(f"empty prices: {type(e).__name__}: {str(e).splitlines()[0][:120]}")
    return out


def mutants(topic):
    """{what breaks: (the source text, its replacement, the check that must fail)}"""
    _, px, _, floor = TOPICS[topic]
    adj = "(SELECT MAX(p.adjClose) FROM prices_cache p WHERE p.symbol = conv.symbol AND p.trade_epoch < 1600000000)"
    return {
        "the test on adjClose": (f"WHERE close < {px}", f"WHERE {adj} < {px}", "book"),
        "the rank on adjClose": (f"close / {px} AS", f"{adj} / {px} AS", "book"),
        "no positive-close test": (" AND prices.close > 0", "", "book"),
        "the smaller close of a tie": (", close DESC NULLS LAST", ", close ASC NULLS LAST", "book"),
        "the adjClose floor read on the close": (f"prices.adjClose > {floor} ", f"prices.close > {floor} ", "book"),
        "returns on the close": ("adjClose, close, volume", "close AS adjClose, close, volume", "return"),
        "an empty cache without a close": ('PRICES_CACHE_COLUMNS + ", close DOUBLE"', "PRICES_CACHE_COLUMNS",
                                           "empty prices"),
    }


def main():
    count = 0
    for topic in TOPICS:
        path = os.path.join(ROOT, topic, "backtest.py")
        with open(path) as fh:
            src = fh.read()
        got = failures(from_text(src, path, "graham_basis"), topic)
        if got:
            sys.exit(f"test_graham_price_basis: FAIL {topic}\n  " + "\n  ".join(got))
        for name, (old, new, check) in mutants(topic).items():
            if src.count(old) != 1:
                sys.exit(f"test_graham_price_basis: FAIL {topic}: {src.count(old)} places for mutant '{name}': {old!r}")
            got = failures(from_text(src.replace(old, new), path, "graham_basis"), topic)
            if not any(line.startswith(check) for line in got):
                sys.exit(f"test_graham_price_basis: FAIL {topic}: '{name}' not caught by '{check}': {got}")
            count += 1
    print(f"test_graham_price_basis: PASS ({len(TOPICS)} topics, {len(LINES)} lines, {count} mutants caught)")


if __name__ == "__main__":
    main()
