#!/usr/bin/env python3
"""Offline tests for unpriced benchmark handling in graham-timing and capex-efficiency.

Verifies on synthetic in-memory DuckDB data (no network, no API key):
  G1  graham-timing with a late-starting benchmark (^OSEAX-shaped): unpriced
      periods stay out of valid/metrics/annual_returns/ltp, total_rebalances >
      n_periods, window_truncated is True, cash_periods counts over all executed
      periods, and WARNING is emitted to stderr.
  G2  graham-timing with every period priced (US-shaped): window_truncated is
      False, unmeasured_periods == 0, no stderr warning, metrics match direct
      compute_metrics.
  G3  graham-timing with zero benchmark-priced periods: n_periods == 0,
      window_truncated is True, NO MEASURED PERIODS label, null metrics.
  C1  capex-efficiency run_backtest across all 4 period-record branches
      (< MIN_STOCKS cash, no-prices cash, buyable < MIN_STOCKS cash, invested)
      when the benchmark is unpriced: every branch writes spy_return=None (never
      0.0), and summarize_periods drops those 4 from metrics/annual/ltp while
      reporting total_rebalances, n_periods, unmeasured_periods, cash_periods,
      and window_truncated=True.
  C2  capex-efficiency with every period priced (US-shaped): window_truncated
      is False, metrics match direct compute_metrics.
  C3  capex-efficiency with zero benchmark-priced periods: n_periods == 0,
      window_truncated is True, null metrics, empty annual_returns.
  M1  Mutants re-introducing `else 0.0` in graham-timing and each of the 4
      capex-efficiency branches are caught by BOTH verify_floor_guard gate 17
      (`bench_zero_hits`) and the runtime assertions.

Usage:  python scripts/test_benchmark_unpriced.py
"""
import ast
import contextlib
import csv
import importlib.util
import io
import pathlib
import sys
import tempfile
from datetime import date, timedelta

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from data_utils import LtpExits, utc_epoch  # noqa: E402
from metrics import compute_annual_returns, compute_metrics, period_accounting  # noqa: E402
import verify_floor_guard as vfg  # noqa: E402

PASS, FAIL = [], []


def check(name, fn):
    try:
        fn()
        PASS.append(name)
        print(f"  PASS  {name}")
    except Exception as e:
        FAIL.append((name, f"{e.__class__.__name__}: {e}"))
        print(f"  FAIL  {name}: {e.__class__.__name__}: {e}")


def load_module_from_text(name, src, origin):
    spec = importlib.util.spec_from_loader(name, loader=None, origin=str(origin))
    mod = importlib.util.module_from_spec(spec)
    mod.__file__ = str(origin)
    exec(compile(src, str(origin), "exec"), mod.__dict__)
    return mod


def load_topic(topic):
    path = ROOT / topic / "backtest.py"
    return load_module_from_text(f"bt_{topic.replace('-', '_')}", path.read_text(), path)


class FakeLtpClient:
    """Fake CetaResearch client returning deterministic remote LTP bars when configured."""
    def __init__(self, remote_bars=()):
        self.remote_bars = list(remote_bars)

    def query(self, sql, *a, **k):
        if "stock_eod" in sql:
            return list(self.remote_bars)
        return []


# ---------------------------------------------------------------------------
# Synthetic DuckDB builders
# ---------------------------------------------------------------------------

def build_graham_db(rebalance_dates, bench_symbol, bench_prices_by_idx,
                    cash_indices=(), buyable_cash_indices=(),
                    missing_exit=()):
    """Build an in-memory DuckDB matching graham-timing's schema.

    Stocks S00..S11 qualify under Graham Number (price=10, mcap=2e9,
    equity=2e9, netIncome=3e8 -> ROE=0.15 > 0.10, shares=2e8, EPS=1.5, BVPS=10,
    Graham Number = sqrt(22.5 * 1.5 * 10) = 18.37 > price=10).
    missing_exit: iterable of (exit_date_idx, symbol) pairs omitted from prices_cache
    so LtpExits must supply a remote fill.
    """
    missing_exit = set(missing_exit)
    con = duckdb.connect(":memory:")
    symbols = [f"S{i:02d}" for i in range(12)]
    con.execute("CREATE TABLE universe(symbol VARCHAR)")
    con.executemany("INSERT INTO universe VALUES (?)", [(s,) for s in symbols])
    con.execute("""
        CREATE TABLE metrics_cache(
            symbol VARCHAR, returnOnEquity DOUBLE, marketCap DOUBLE,
            filing_epoch BIGINT, period VARCHAR, avail_epoch BIGINT, public_epoch BIGINT)
    """)
    con.execute("""
        CREATE TABLE income_cache(
            symbol VARCHAR, netIncome DOUBLE, revenue DOUBLE,
            filing_epoch BIGINT, period VARCHAR, avail_epoch BIGINT, public_epoch BIGINT)
    """)
    con.execute("""
        CREATE TABLE balance_cache(
            symbol VARCHAR, totalStockholdersEquity DOUBLE,
            filing_epoch BIGINT, period VARCHAR, avail_epoch BIGINT, public_epoch BIGINT)
    """)
    con.execute("""
        CREATE TABLE prices_cache(
            symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, volume BIGINT)
    """)

    # Insert one FY row per rebalance date so each period's 400-day public-age
    # window can be controlled cleanly.
    for idx, d in enumerate(rebalance_dates[:-1]):
        if idx in cash_indices:
            continue  # no qualifying fundamentals in this period -> pre-screen CASH
        avail = utc_epoch(d - timedelta(days=30))
        filing = utc_epoch(d - timedelta(days=120))
        for s in symbols:
            con.execute("INSERT INTO metrics_cache VALUES (?, 0.15, 2e9, ?, 'FY', ?, ?)",
                        [s, filing, avail, avail])
            con.execute("INSERT INTO income_cache VALUES (?, 3e8, 2e9, ?, 'FY', ?, ?)",
                        [s, filing, avail, avail])
            con.execute("INSERT INTO balance_cache VALUES (?, 2e9, ?, 'FY', ?, ?)",
                        [s, filing, avail, avail])

    # Prices: entry price on rebalance date (offset_days=0) or +1 day (offset_days=1).
    # Give each invested period a distinct return (+4%, +6%, +8%, ...) so metrics
    # depend cleanly on which periods enter `valid`.
    for idx, d in enumerate(rebalance_dates):
        ep = utc_epoch(d + timedelta(days=1))
        # Benchmark price if present at this rebalance index
        if idx in bench_prices_by_idx:
            con.execute("INSERT INTO prices_cache VALUES (?, ?, ?, 1000000)",
                        [bench_symbol, ep, bench_prices_by_idx[idx]])
        # Stock prices:
        # At entry date of a buyable_cash period, price only 3 stocks above $1 (rest at $0.50 -> unbuyable)
        # so screen_stocks sees 12 prices > 0, while entry_buyable_prices counts only 3 < MIN_STOCKS(10).
        if idx in buyable_cash_indices:
            for j, s in enumerate(symbols):
                px = 10.0 if j < 3 else 0.50
                con.execute("INSERT INTO prices_cache VALUES (?, ?, ?, 100000)", [s, ep, px])
        else:
            # Cumulative price factor so period idx has deterministic positive return
            px = 10.0 * (1.05 ** idx)
            for s in symbols:
                if (idx, s) in missing_exit:
                    continue
                con.execute("INSERT INTO prices_cache VALUES (?, ?, ?, 100000)", [s, ep, px])

    return con


def run_graham(mod, dates, bench_symbol, bench_prices_by_idx,
               exchanges, cash_indices=(), buyable_cash_indices=(),
               mode="drop", missing_exit=(), remote_bars=()):
    con = build_graham_db(dates, bench_symbol, bench_prices_by_idx,
                          cash_indices=cash_indices,
                          buyable_cash_indices=buyable_cash_indices,
                          missing_exit=missing_exit)
    mod.CetaResearch = lambda *a, **k: FakeLtpClient(remote_bars)
    mod.fetch_data_via_api = lambda *a, **k: con
    mod.generate_rebalance_dates = lambda *a, **k: dates
    mod.get_mktcap_threshold = lambda *a, **k: 1_000_000_000
    out_buf, err_buf = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out_buf), contextlib.redirect_stderr(err_buf):
        res = mod.run_backtest(
            exchanges, start_year=dates[0].year, end_year=dates[-1].year,
            frequency="quarterly", apply_costs=False, risk_free_rate=0.02,
            verbose=False, offset_days=1, benchmark_symbol=bench_symbol,
            benchmark_name="Bench", exit_method=mode)
    return res, out_buf.getvalue(), err_buf.getvalue()


def build_capex_db(rebalance_dates, bench_symbol, bench_prices_by_idx,
                   mode_by_idx, missing_exit=()):
    """Build an in-memory DuckDB exercising all 4 capex-efficiency branches.

    mode_by_idx[i] in:
      "screen_cash"  -> 0 qualifying stocks (< MIN_STOCKS)
      "noprice_cash" -> 12 qualifying stocks, no stock prices on entry date
      "buyable_cash" -> 12 qualifying stocks, only 3 priced >= $1 at entry
      "invested"     -> 12 qualifying stocks, all priced at entry and exit
    missing_exit: iterable of (exit_date_idx, symbol) pairs omitted from prices_cache.
    """
    missing_exit = set(missing_exit)
    con = duckdb.connect(":memory:")
    symbols = [f"C{i:02d}" for i in range(12)]
    con.execute("CREATE TABLE universe(symbol VARCHAR)")
    con.executemany("INSERT INTO universe VALUES (?)", [(s,) for s in symbols])
    con.execute("""
        CREATE TABLE metrics_cache(
            symbol VARCHAR, capexToRevenue DOUBLE, capexToOperatingCashFlow DOUBLE,
            capexToDepreciation DOUBLE, returnOnInvestedCapital DOUBLE,
            marketCap DOUBLE, filing_epoch BIGINT, period VARCHAR, avail_epoch BIGINT)
    """)
    con.execute("""
        CREATE TABLE ratios_cache(
            symbol VARCHAR, operatingProfitMargin DOUBLE,
            filing_epoch BIGINT, period VARCHAR, avail_epoch BIGINT)
    """)
    con.execute("""
        CREATE TABLE prices_cache(
            symbol VARCHAR, trade_epoch BIGINT, adjClose DOUBLE, volume BIGINT)
    """)

    # Insert per-date rows: to make screen_cash produce 0 stocks even though
    # capex-efficiency queries `avail_epoch <= ?` without a lower bound, give
    # each period its own symbol cohort `P{idx}_C{j}` that only becomes available
    # on that period and fails the filter on the next period (ROIC set to 0.01).
    for idx, d in enumerate(rebalance_dates[:-1]):
        mode = mode_by_idx[idx]
        avail = utc_epoch(d - timedelta(days=5))
        filing = utc_epoch(d - timedelta(days=60))
        roic = 0.01 if mode == "screen_cash" else 0.25
        for s in symbols:
            con.execute(
                "INSERT INTO metrics_cache VALUES (?, 0.04, 0.20, 0.80, ?, 2e9, ?, 'FY', ?)",
                [s, roic, filing, avail])
            con.execute(
                "INSERT INTO ratios_cache VALUES (?, 0.25, ?, 'FY', ?)",
                [s, filing, avail])

    # Prices at rebalance_dates[idx] + 1 day (MOC).
    # For each period idx, entry is at idx, exit is at idx + 1.
    # Use distinct price levels per date; for noprice_cash, omit stock prices on
    # entry date idx; for buyable_cash, price 3 at $10 and 9 at $0.50.
    for idx, d in enumerate(rebalance_dates):
        ep = utc_epoch(d + timedelta(days=1))
        if idx in bench_prices_by_idx:
            con.execute("INSERT INTO prices_cache VALUES (?, ?, ?, 1000000)",
                        [bench_symbol, ep, bench_prices_by_idx[idx]])
        mode = mode_by_idx.get(idx)
        if mode == "noprice_cash":
            continue
        elif mode == "buyable_cash":
            for j, s in enumerate(symbols):
                px = 10.0 if j < 3 else 0.50
                con.execute("INSERT INTO prices_cache VALUES (?, ?, ?, 100000)", [s, ep, px])
        else:
            px = 10.0 * (1.08 ** idx)
            for s in symbols:
                if (idx, s) in missing_exit:
                    continue
                con.execute("INSERT INTO prices_cache VALUES (?, ?, ?, 100000)", [s, ep, px])

    return con


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

def t_graham_late_benchmark():
    """G1: late-starting benchmark (^OSEAX-shaped) drops unpriced quarters cleanly."""
    mod = load_topic("graham-timing")
    # 6 quarterly periods: 2012-01..2013-07
    dates = [
        date(2012, 1, 1), date(2012, 4, 1), date(2012, 7, 1),
        date(2012, 10, 1), date(2013, 1, 1), date(2013, 4, 1), date(2013, 7, 1),
    ]
    # Benchmark priced only from index 3 (2012-10-01) onward -> periods 0,1,2 unpriced;
    # periods 3,4,5 priced (+10%, -5%, +12%).
    bench_px = {3: 100.0, 4: 110.0, 5: 104.5, 6: 117.04}
    # In priced invested period 4 (2013-01-01 -> 2013-04-01), omit S00's exit price
    # at index 5 and return a remote LTP bar at half its entry price (-50% return),
    # so drop_portfolio and ltp_portfolio differ deterministically and index alignment
    # across the unpriced prefix is tested directly.
    p4_entry_px = 10.0 * (1.05 ** 4)
    ltp_bar = {"symbol": "S00", "dateEpoch": utc_epoch(date(2013, 3, 15)), "adjClose": p4_entry_px * 0.5}
    # Period 0 = pre-screen cash (unpriced bench), Period 3 = buyable cash (priced bench).
    res, _, err = run_graham(
        mod, dates, "^OSEAX", bench_px, ["OSL"],
        cash_indices=(0,), buyable_cash_indices=(3,), mode="both",
        missing_exit={(5, "S00")}, remote_bars=[ltp_bar])

    assert res["total_rebalances"] == 6, res["total_rebalances"]
    assert res["n_periods"] == 3, res["n_periods"]
    assert res["unmeasured_periods"] == 3, res["unmeasured_periods"]
    assert res["window_truncated"] is True
    assert res["cash_periods"] == 2, f"cash must count all 6 executed periods, got {res['cash_periods']}"
    assert res["invested_periods"] == 4
    assert res["measured_start"] == "2012-10-01", res["measured_start"]
    assert res["requested_start"] == "2012-01-01", res["requested_start"]
    assert res["benchmark_symbol"] == "^OSEAX"
    assert "3 of 6 rebalances unmeasured" in res["window_label"], res["window_label"]
    assert res["years"] == round(3 / 4, 1), res["years"]
    assert len(res["period_data"]) == 6
    assert "WARNING OSL:" in err, err

    # Exact metrics check: only periods 3, 4, 5 enter compute_metrics.
    # Period 3 is buyable cash -> 0.0; Period 4 drop = +5% (11 survivors), LTP = (11*0.05 + (-0.50))/12;
    # Period 5 = +5% (all 11 priced at entry & exit; S00 had no entry bar at index 5).
    expected_port = [0.0, 0.05, 0.05]
    p4_ltp_ret = (11 * 0.05 + (-0.50)) / 12.0
    expected_ltp_port = [0.0, p4_ltp_ret, 0.05]
    expected_bench = [(110.0 - 100.0) / 100.0, (104.5 - 110.0) / 110.0, (117.04 - 104.5) / 104.5]
    ref = compute_metrics(expected_port, expected_bench, periods_per_year=4, risk_free_rate=0.02)
    ref_ltp = compute_metrics(expected_ltp_port, expected_bench, periods_per_year=4, risk_free_rate=0.02)
    assert abs(res["portfolio"]["cagr"] - ref["portfolio"]["cagr"]) < 1e-12
    assert abs(res["spy"]["cagr"] - ref["benchmark"]["cagr"]) < 1e-12
    assert abs(res["comparison"]["excess_cagr"] - ref["comparison"]["excess_cagr"]) < 1e-12

    # Prove it differs materially from zero-filling the 3 unpriced periods.
    zero_filled = compute_metrics(
        [0.0, 0.05, 0.05] + expected_port, [0.0, 0.0, 0.0] + expected_bench,
        periods_per_year=4, risk_free_rate=0.02)
    assert abs(res["spy"]["cagr"] - zero_filled["benchmark"]["cagr"]) > 0.05

    # Annual returns: only 2013 has >= 2 quarters (2012 has only 1 priced quarter -> excluded).
    expected_ann = compute_annual_returns(
        expected_port, expected_bench,
        ["2012-10-01", "2013-01-01", "2013-04-01"], periods_per_year=4)
    assert res["annual_returns"] == expected_ann
    assert all(a["year"] != 2012 for a in res["annual_returns"])

    # LTP both mode ran cleanly on the 3 valid periods and aligns ltp_returns[j]
    # with the post-prefix period index (distinct from drop_portfolio).
    assert res["exit_method"] == "both"
    assert res["ltp"]["ltp_filled"] == 1
    assert res["ltp"]["drop_portfolio"]["cagr"] == round(ref["portfolio"]["cagr"] * 100, 2)
    assert res["ltp"]["ltp_portfolio"]["cagr"] == round(ref_ltp["portfolio"]["cagr"] * 100, 2)
    assert res["ltp"]["ltp_portfolio"]["cagr"] != res["ltp"]["drop_portfolio"]["cagr"]


def t_graham_all_priced():
    """G2: US-shaped fully priced run is untruncated and emits no warning."""
    mod = load_topic("graham-timing")
    dates = [date(2020, 1, 1), date(2020, 4, 1), date(2020, 7, 1), date(2020, 10, 1), date(2021, 1, 1)]
    bench_px = {0: 100.0, 1: 103.0, 2: 108.0, 3: 112.0, 4: 120.0}
    res, _, err = run_graham(mod, dates, "SPY", bench_px, ["NYSE", "NASDAQ", "AMEX"])
    assert res["total_rebalances"] == 4
    assert res["n_periods"] == 4
    assert res["unmeasured_periods"] == 0
    assert res["window_truncated"] is False
    assert err == "", f"unexpected stderr warning: {err!r}"


def t_graham_none_priced():
    """G3: zero benchmark-priced periods stay legible with null metrics."""
    mod = load_topic("graham-timing")
    dates = [date(2005, 1, 1), date(2005, 4, 1), date(2005, 7, 1), date(2005, 10, 1), date(2006, 1, 1)]
    res, _, err = run_graham(mod, dates, "^OSEAX", {}, ["OSL"])
    assert res["total_rebalances"] == 4
    assert res["n_periods"] == 0
    assert res["unmeasured_periods"] == 4
    assert res["window_truncated"] is True
    assert res["window_label"].startswith("NO MEASURED PERIODS")
    assert res["portfolio"]["cagr"] is None
    assert res["spy"]["cagr"] is None
    assert res["annual_returns"] == []
    assert "NOTHING was measured" in err


def t_graham_cli_short_windows():
    """G4: graham-timing CLI distinguishes n_periods=0 vs n_periods=1 and prints N/A for nulls."""
    import tempfile
    mod = load_topic("graham-timing")
    empty_metrics = compute_metrics([], [], 1)

    def fake_result(n_measured):
        executed = [
            {"rebalance_date": "2023-01-01", "exit_date": "2024-01-01"},
            {"rebalance_date": "2024-01-01", "exit_date": "2025-01-01"},
        ]
        acct = period_accounting(
            executed, executed[2 - n_measured:], 0,
            benchmark_symbol="^OSEAX", universe_name="OSL", warn=False)
        return {
            "universe": "OSL",
            **acct,
            "avg_stocks_when_invested": 12.0,
            "portfolio": empty_metrics["portfolio"],
            "spy": empty_metrics["benchmark"],
            "comparison": empty_metrics["comparison"],
        }

    # Global mode: n_periods=1 must NOT say "no measured periods"; n_periods=0 must.
    mod.PRESETS_TO_RUN = [("one", ["OSL"]), ("zero", ["OSL"])]
    seq = iter([fake_result(1), fake_result(0)])
    mod.run_backtest = lambda *a, **k: next(seq)
    buf = io.StringIO()
    saved_argv = sys.argv
    try:
        sys.argv = ["backtest.py", "--global"]
        with contextlib.redirect_stdout(buf):
            mod.main()
    finally:
        sys.argv = saved_argv
    out = buf.getvalue()
    assert "Completed one: N/A CAGR (1 measured period)" in out, out
    assert "Completed zero: no measured periods" in out, out

    # Single-exchange mode with n_periods=1 (null Sharpe & Down Cap must print N/A, not 0.000/0.0%).
    mod.run_backtest = lambda *a, **k: fake_result(1)
    with tempfile.TemporaryDirectory() as tmp:
        out_path = str(pathlib.Path(tmp) / "osl.json")
        buf2 = io.StringIO()
        try:
            sys.argv = ["backtest.py", "--exchange", "OSL", "--output", out_path]
            with contextlib.redirect_stdout(buf2):
                mod.main()
        finally:
            sys.argv = saved_argv
    s_out = buf2.getvalue()
    assert "Sharpe:        N/A" in s_out, s_out
    assert "Down Cap:       N/A" in s_out, s_out
    assert "Window:    2024-2025 (benchmark ^OSEAX; 1 of 2 rebalances unmeasured; requested 2023-2025)" in s_out, s_out


def t_capex_all_four_branches_and_truncation():
    """C1: all 4 capex-efficiency record branches write spy_return=None when unpriced."""
    mod = load_topic("capex-efficiency")
    dates = [date(y, 7, 1) for y in range(2008, 2016)]  # 7 annual periods: 2008..2014
    mode_by_idx = {
        0: "screen_cash",   # unpriced bench -> branch 1
        1: "noprice_cash",  # unpriced bench -> branch 2
        2: "buyable_cash",  # unpriced bench -> branch 3
        3: "invested",      # unpriced bench -> branch 4
        4: "screen_cash",   # priced bench (+6%) -> cash compounds at 0%
        5: "invested",      # priced bench (+10%)
        6: "invested",      # priced bench (-4%)
    }
    # Benchmark priced only from index 4 onward.
    bench_px = {4: 100.0, 5: 106.0, 6: 116.6, 7: 111.936}
    # In priced invested period 5 (2013-07-01 -> 2014-07-01), omit C00's exit price
    # at index 6 and return a remote LTP bar at half its entry price (-50% return).
    p5_entry_px = 10.0 * (1.08 ** 5)
    ltp_bar = {"symbol": "C00", "dateEpoch": utc_epoch(date(2014, 4, 15)), "adjClose": p5_entry_px * 0.5}
    con = build_capex_db(dates, "^OSEAX", bench_px, mode_by_idx, missing_exit={(6, "C00")})
    ltp = LtpExits(FakeLtpClient([ltp_bar]), con, verbose=False)

    out_buf, err_buf = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out_buf), contextlib.redirect_stderr(err_buf):
        period_results = mod.run_backtest(
            con, dates, 1_000_000_000, use_costs=False, verbose=False,
            offset_days=1, benchmark_symbol="^OSEAX", ltp=ltp, exit_method="both")
        metrics, annual, acct, ltp_block = mod.summarize_periods(
            period_results, "^OSEAX", 0.03, "OSL", ltp=ltp, exit_method="both")
    con.close()

    assert len(period_results) == 7
    # Confirm we genuinely hit all 4 branches on the unpriced periods.
    assert period_results[0]["msg"].startswith("cash (< ")
    assert period_results[1]["msg"] == "cash (no prices for the period)"
    assert "buyable at entry" in period_results[2]["msg"]
    assert period_results[3]["msg"] == "invested"
    for i in range(4):
        assert period_results[i]["spy_return"] is None, f"branch {i} wrote {period_results[i]['spy_return']!r}"
    for i in range(4, 7):
        assert period_results[i]["spy_return"] is not None

    # Only invested periods carry the extra columns in --exit-method both.
    with tempfile.TemporaryDirectory() as output_dir:
        mod.save_results(metrics, period_results, output_dir, "OSL", strategy_name="capex-efficiency")
        with (pathlib.Path(output_dir) / "returns_OSL.csv").open(newline="") as f:
            header, *rows = csv.reader(f)
    ltp_columns = ["return_ltp", "stocks_held_ltp", "ltp_filled"]
    assert header == [*period_results[0], *ltp_columns], header
    for row, period in zip(rows, period_results, strict=True):
        expected = [str(period[k]) for k in ltp_columns] if period["msg"] == "invested" else ["", "", ""]
        assert row[-3:] == expected, row

    assert acct["total_rebalances"] == 7
    assert acct["n_periods"] == 3
    assert acct["unmeasured_periods"] == 4
    assert acct["window_truncated"] is True
    assert acct["cash_periods"] == 4, f"expected 4 cash periods over all 7 executed, got {acct['cash_periods']}"
    assert acct["invested_periods"] == 3
    assert acct["measured_start"] == "2012-07-01"
    assert acct["requested_start"] == "2008-07-01"
    assert acct["benchmark_symbol"] == "^OSEAX"
    assert "WARNING OSL:" in err_buf.getvalue()

    # Metrics computed strictly over the 3 priced periods (with period 4 cash at 0%).
    valid = period_results[4:]
    ref = compute_metrics(
        [r["return"] for r in valid], [r["spy_return"] for r in valid],
        periods_per_year=1, risk_free_rate=0.03)
    p5_ltp_ret = (11 * 0.08 + (-0.50)) / 12.0
    ref_ltp = compute_metrics(
        [0.0, p5_ltp_ret, 0.08], [r["spy_return"] for r in valid],
        periods_per_year=1, risk_free_rate=0.03)
    assert metrics == ref
    assert len(annual) == 3 and [a["year"] for a in annual] == [2012, 2013, 2014]
    assert annual[0]["portfolio"] == 0.0  # cash year compounded at 0%
    assert ltp_block["ltp_filled"] == 1
    assert ltp_block["drop_portfolio"]["cagr"] == round(ref["portfolio"]["cagr"] * 100, 2)
    assert ltp_block["ltp_portfolio"]["cagr"] == round(ref_ltp["portfolio"]["cagr"] * 100, 2)
    assert ltp_block["ltp_portfolio"]["cagr"] != ltp_block["drop_portfolio"]["cagr"]


def t_capex_all_priced_and_none_priced():
    """C2 & C3: capex-efficiency untruncated (US-shaped) and all-unpriced degenerate runs."""
    mod = load_topic("capex-efficiency")
    rows = [
        {"start_date": f"{y}-07-01", "end_date": f"{y+1}-07-01",
         "n_stocks": 15, "stocks_held": 15, "return": 0.10, "spy_return": 0.06, "msg": "invested"}
        for y in range(2020, 2024)
    ]
    err_ok = io.StringIO()
    with contextlib.redirect_stderr(err_ok):
        m_ok, ann_ok, acct_ok, _ = mod.summarize_periods(rows, "SPY", 0.02, "US_MAJOR", exit_method="drop")
    assert acct_ok["window_truncated"] is False
    assert acct_ok["n_periods"] == 4 and acct_ok["total_rebalances"] == 4
    assert acct_ok["unmeasured_periods"] == 0
    assert err_ok.getvalue() == ""
    assert m_ok == compute_metrics([0.10] * 4, [0.06] * 4, periods_per_year=1, risk_free_rate=0.02)
    assert len(ann_ok) == 4

    none_rows = [{**r, "spy_return": None} for r in rows]
    err_zero = io.StringIO()
    with contextlib.redirect_stderr(err_zero):
        m_zero, ann_zero, acct_zero, _ = mod.summarize_periods(none_rows, "^OSEAX", 0.03, "OSL", exit_method="drop")
    assert acct_zero["n_periods"] == 0
    assert acct_zero["total_rebalances"] == 4
    assert acct_zero["unmeasured_periods"] == 4
    assert acct_zero["window_truncated"] is True
    assert acct_zero["window_label"].startswith("NO MEASURED PERIODS")
    assert m_zero["portfolio"]["cagr"] is None
    assert ann_zero == []
    assert "NOTHING was measured" in err_zero.getvalue()


def t_mutants():
    """M1: re-injecting `else 0.0` fails both gate 17 and the runtime assertions."""
    # Mutant 1: graham-timing
    gt_path = ROOT / "graham-timing" / "backtest.py"
    gt_src = gt_path.read_text()
    gt_needle = "spy_returns.append(bench_return)"
    assert gt_src.count(gt_needle) == 1
    gt_mut = gt_src.replace(gt_needle, "spy_returns.append(bench_return if bench_return is not None else 0.0)")
    assert vfg.bench_zero_hits(ast.parse(gt_mut)), "gate 17 missed graham-timing mutant"
    mod_mut = load_module_from_text("gt_mut", gt_mut, gt_path)
    dates = [date(2012, 1, 1), date(2012, 4, 1), date(2012, 7, 1), date(2012, 10, 1)]
    res, _, _ = run_graham(mod_mut, dates, "^OSEAX", {2: 100.0, 3: 110.0}, ["OSL"])
    assert res["window_truncated"] is False, "mutant should hide truncation"

    # Mutants 2..5: each of the 4 capex-efficiency period-record writes
    ce_path = ROOT / "capex-efficiency" / "backtest.py"
    ce_src = ce_path.read_text()
    ce_needle = '"spy_return": bench_return,'
    parts = ce_src.split(ce_needle)
    assert len(parts) == 5, f"expected 4 spy_return writes, found {len(parts) - 1}"
    dates_c = [date(y, 7, 1) for y in range(2008, 2013)]
    modes = {0: "screen_cash", 1: "noprice_cash", 2: "buyable_cash", 3: "invested"}
    for idx in range(4):
        mut_src = (
            ce_needle.join(parts[:idx + 1])
            + '"spy_return": bench_return if bench_return is not None else 0.0,'
            + ce_needle.join(parts[idx + 1:])
        )
        assert vfg.bench_zero_hits(ast.parse(mut_src)), f"gate 17 missed capex-efficiency mutant {idx}"
        ce_mut = load_module_from_text(f"ce_mut_{idx}", mut_src, ce_path)
        con = build_capex_db(dates_c, "^OSEAX", {}, modes)
        with contextlib.redirect_stdout(io.StringIO()):
            recs = ce_mut.run_backtest(
                con, dates_c, 1_000_000_000, use_costs=False, verbose=False,
                offset_days=1, benchmark_symbol="^OSEAX", exit_method="drop")
        con.close()
        assert recs[idx]["spy_return"] == 0.0, f"capex mutant {idx} did not zero-fill branch {idx}"

    # Mutants 6 & 7: spy_ret alias in pairs-fundamentals and sp500-survivorship
    for topic, needle, bad in (
        ("pairs-fundamentals",
         "if bench_start and bench_end else None)",
         "if bench_start and bench_end else 0.0)"),
        ("sp500-survivorship",
         "if spy_ep and spy_xp and spy_ep > 0 else None)",
         "if spy_ep and spy_xp and spy_ep > 0 else 0.0)"),
    ):
        src = (ROOT / topic / "backtest.py").read_text()
        assert src.count(needle) == 1, f"{topic}: anchor changed"
        assert vfg.bench_zero_hits(ast.parse(src.replace(needle, bad))), \
            f"gate 17 missed spy_ret mutant in {topic}"


def main():
    print("test_benchmark_unpriced")
    check("G1  graham-timing late benchmark drops unpriced quarters & sets window_truncated",
          t_graham_late_benchmark)
    check("G2  graham-timing fully priced run is untruncated and silent",
          t_graham_all_priced)
    check("G3  graham-timing zero priced periods stays legible with null metrics",
          t_graham_none_priced)
    check("G4  graham-timing CLI distinguishes n_periods=0 vs n_periods=1 and prints N/A",
          t_graham_cli_short_windows)
    check("C1  capex-efficiency all 4 branches record None and summarize_periods truncates",
          t_capex_all_four_branches_and_truncation)
    check("C2/C3 capex-efficiency fully priced and all-unpriced runs",
          t_capex_all_priced_and_none_priced)
    check("M1  mutants re-introducing 0.0 fallback fail gate 17 and runtime checks",
          t_mutants)
    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    return 0 if not FAIL else 1


if __name__ == "__main__":
    sys.exit(main())
