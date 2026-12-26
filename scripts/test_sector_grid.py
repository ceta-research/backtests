#!/usr/bin/env python3
"""Offline tests for sector-momentum and sector-rotation rebalance grid capping.

Verifies that both topics derive their price-fetch upper bound and rebalance grid
cap from PRICE_END_DATE / PRICE_WINDOW_DAYS, preventing unrunnable trailing 2026
periods from inflating cash_periods / total_rebalances or falsely marking full-length
legs truncated, while preserving genuine cash periods and late-benchmark warnings.

Usage:  python scripts/test_sector_grid.py
"""

import contextlib
import importlib.util
import io
import json
import pathlib
import sys
import tempfile
from datetime import date

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

TOPICS = ("sector-momentum", "sector-rotation")
SECTORS = ("Tech", "Health", "Finance", "Energy", "Utilities", "Industrials")
PASS, FAIL = [], []


def load_topic(topic):
    path = ROOT / topic / "backtest.py"
    name = topic.replace("-", "_") + "_backtest_grid_test"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def build_db(price_end=date(2026, 3, 1), bench_symbol="^HSI",
             bench_start=date(1999, 1, 1), skip_stock_years=()):
    """Build an in-memory DuckDB matching fetch_data's schema and price cap."""
    con = duckdb.connect(":memory:")
    con.execute("CREATE TABLE sector_map (symbol VARCHAR, sector VARCHAR, market_cap DOUBLE)")
    con.execute("CREATE TABLE prices_cache (symbol VARCHAR, trade_date DATE, adjClose DOUBLE)")

    sector_rows = []
    symbols = []
    for si, sec in enumerate(SECTORS):
        for j in range(6):
            sym = f"S{si}_{j}"
            symbols.append((sym, si))
            sector_rows.append((sym, sec, 1e10))
    sec_vals = ", ".join(f"('{s}', '{sec}', {mc})" for s, sec, mc in sector_rows)
    con.execute(f"INSERT INTO sector_map VALUES {sec_vals}")

    price_vals = []
    for year in range(1999, 2027):
        for month in (1, 4, 7, 10):
            # Quarter-start trading bars on day 2 and day 3 (within days 1..15)
            for day in (2, 3):
                d = date(year, month, day)
                if d > price_end:
                    continue
                ds = d.isoformat()
                q_idx = (year - 1999) * 4 + (month - 1) // 3
                if d >= bench_start:
                    bench_px = 100.0 * (1.01 ** q_idx) + (day - 2) * 0.1
                    price_vals.append(f"('{bench_symbol}', DATE '{ds}', {bench_px:.6f})")
                if year in skip_stock_years:
                    continue
                for sym, si in symbols:
                    growth = 1.0 + 0.005 * (si + 1)
                    px = 10.0 * (growth ** q_idx) + (day - 2) * 0.05
                    price_vals.append(f"('{sym}', DATE '{ds}', {px:.6f})")
    con.execute("INSERT INTO prices_cache VALUES " + ", ".join(price_vals))
    con.execute("CREATE INDEX idx_pc_sym_date ON prices_cache(symbol, trade_date)")
    return con


def run_with_db(mod, con, output_path=None):
    orig_fetch = mod.fetch_data
    mod.fetch_data = lambda *a, **k: con
    out_buf, err_buf = io.StringIO(), io.StringIO()
    try:
        with contextlib.redirect_stdout(out_buf), contextlib.redirect_stderr(err_buf):
            res = mod.run_single(
                cr=None,
                exchanges=["HKSE"],
                universe_name="HKSE",
                frequency="quarterly",
                use_costs=False,
                risk_free_rate=0.02,
                verbose=False,
                output_path=output_path,
                offset_days=1,
            )
    finally:
        mod.fetch_data = orig_fetch
    return res, out_buf.getvalue(), err_buf.getvalue()


def check(name, fn):
    try:
        fn()
        PASS.append(name)
        print(f"  PASS  {name}")
    except Exception as e:
        FAIL.append((name, f"{e.__class__.__name__}: {e}"))
        print(f"  FAIL  {name}: {e.__class__.__name__}: {e}")


def t1_sql_and_grid_share_price_end(topic):
    mod = load_topic(topic)
    captured = []

    def fake_query_parquet(client, sql, con, table, **kwargs):
        captured.append((table, sql))
        if table == "sector_map":
            con.execute("CREATE TABLE sector_map (symbol VARCHAR, sector VARCHAR, market_cap DOUBLE)")
            con.execute("INSERT INTO sector_map VALUES ('A', 'Tech', 1e10)")
            return 1
        con.execute("CREATE TABLE prices_cache (symbol VARCHAR, trade_date DATE, adjClose DOUBLE)")
        con.execute("INSERT INTO prices_cache VALUES ('A', DATE '2026-01-02', 10.0)")
        return 1

    orig_qp = mod.query_parquet
    orig_rm = mod.remove_price_oscillations
    orig_end = mod.PRICE_END_DATE
    orig_win = mod.PRICE_WINDOW_DAYS
    mod.query_parquet = fake_query_parquet
    mod.remove_price_oscillations = lambda *a, **k: None
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            con = mod.fetch_data(None, ["HKSE"], 1e9, benchmark_symbol="^HSI")
        con.close()
        price_sql = dict(captured)["prices_cache"]
        assert f"<= '{mod.PRICE_END_DATE.isoformat()}'" in price_sql, price_sql
        assert f"<= {mod.PRICE_WINDOW_DAYS}" in price_sql, price_sql

        # Mutating PRICE_END_DATE and PRICE_WINDOW_DAYS updates the SQL bounds directly.
        captured.clear()
        mod.PRICE_END_DATE = date(2025, 10, 15)
        mod.PRICE_WINDOW_DAYS = 7
        with contextlib.redirect_stdout(io.StringIO()):
            con = mod.fetch_data(None, ["HKSE"], 1e9, benchmark_symbol="^HSI")
        con.close()
        price_sql2 = dict(captured)["prices_cache"]
        assert "<= '2025-10-15'" in price_sql2, price_sql2
        assert "<= 7" in price_sql2, price_sql2
    finally:
        mod.query_parquet = orig_qp
        mod.remove_price_oscillations = orig_rm
        mod.PRICE_END_DATE = orig_end
        mod.PRICE_WINDOW_DAYS = orig_win

    # Backward-compatible generate_rebalance_dates without end_date vs with end_date.
    uncapped = mod.generate_rebalance_dates(2000, 2026, [1, 4, 7, 10])
    assert len(uncapped) == 108 and uncapped[-1] == date(2026, 10, 1), uncapped[-2:]
    capped = mod.generate_rebalance_dates(2000, 2026, [1, 4, 7, 10], end_date=date(2026, 1, 1))
    assert len(capped) == 105 and capped[-1] == date(2026, 1, 1), capped[-2:]


def t2_full_length_index_no_phantom_cash(topic):
    mod = load_topic(topic)
    con = build_db(price_end=mod.PRICE_END_DATE, bench_symbol="^HSI",
                   bench_start=date(1999, 1, 1))
    with tempfile.TemporaryDirectory() as td:
        out_path = str(pathlib.Path(td) / "out.json")
        res, _, err = run_with_db(mod, con, output_path=out_path)
        saved = json.loads(pathlib.Path(out_path).read_text())

    assert res["total_rebalances"] == 104, res["total_rebalances"]
    assert res["n_periods"] == 104, res["n_periods"]
    assert res["total_rebalances"] == res["n_periods"]
    assert res["cash_periods"] == 0, res["cash_periods"]
    assert res["invested_periods"] == 104, res["invested_periods"]
    assert res["window_truncated"] is False, res["window_truncated"]
    assert res["unmeasured_periods"] == 0, res["unmeasured_periods"]
    assert res["period_data"][0]["rebalance_date"] == "2000-01-01"
    assert res["period_data"][-1]["rebalance_date"] == "2025-10-01"
    assert res["period_data"][-1]["exit_date"] == "2026-01-01"
    assert not any(r["rebalance_date"].startswith("2026-") for r in res["period_data"])
    assert saved["total_rebalances"] == saved["n_periods"] == 104
    assert saved["window_truncated"] is False
    assert "WARNING" not in err, err


def t3_genuine_cash_preserved_without_2026_stubs(topic):
    mod = load_topic(topic)
    con = build_db(price_end=mod.PRICE_END_DATE, bench_symbol="^HSI",
                   bench_start=date(1999, 1, 1), skip_stock_years=(1999,))
    res, _, err = run_with_db(mod, con)
    assert res["total_rebalances"] == 104, res["total_rebalances"]
    assert res["n_periods"] == 104, res["n_periods"]
    assert res["cash_periods"] == 4, res["cash_periods"]
    assert res["invested_periods"] == 100, res["invested_periods"]
    assert res["window_truncated"] is False, res["window_truncated"]
    cash_dates = [r["rebalance_date"] for r in res["period_data"] if r["stocks_held"] == 0]
    assert cash_dates == ["2000-01-01", "2000-04-01", "2000-07-01", "2000-10-01"], cash_dates
    assert "WARNING" not in err, err


def t4_late_benchmark_still_marks_truncated_and_warns(topic):
    mod = load_topic(topic)
    con = build_db(price_end=mod.PRICE_END_DATE, bench_symbol="^HSI",
                   bench_start=date(2013, 4, 1))
    res, _, err = run_with_db(mod, con)
    assert res["total_rebalances"] == 104, res["total_rebalances"]
    assert res["n_periods"] == 51, res["n_periods"]
    assert res["unmeasured_periods"] == 53, res["unmeasured_periods"]
    assert res["window_truncated"] is True, res["window_truncated"]
    assert "WARNING HKSE:" in err, err
    assert "53 of 104 rebalances unmeasured" in err, err


def t5_price_end_date_boundaries(topic):
    mod = load_topic(topic)
    orig_end = mod.PRICE_END_DATE
    orig_win = mod.PRICE_WINDOW_DAYS
    try:
        # Day before inclusive 15-day window end (Jan 14): drops 2026-01-01 exit -> 103 periods.
        mod.PRICE_END_DATE = date(2026, 1, 14)
        con = build_db(price_end=mod.PRICE_END_DATE)
        res, _, err = run_with_db(mod, con)
        assert res["total_rebalances"] == 103, res["total_rebalances"]
        assert res["n_periods"] == 103, res["n_periods"]
        assert res["period_data"][-1]["exit_date"] == "2025-10-01"
        assert res["window_truncated"] is False
        assert "WARNING" not in err, err

        # Exact 15-day window end (Jan 15): keeps 2026-01-01 exit -> 104 periods.
        mod.PRICE_END_DATE = date(2026, 1, 15)
        con = build_db(price_end=mod.PRICE_END_DATE)
        res, _, err = run_with_db(mod, con)
        assert res["total_rebalances"] == 104, res["total_rebalances"]
        assert res["n_periods"] == 104, res["n_periods"]
        assert res["period_data"][-1]["exit_date"] == "2026-01-01"
        assert res["window_truncated"] is False
        assert "WARNING" not in err, err

        # Varying PRICE_WINDOW_DAYS (7 days): Jan 6 drops 2026-01-01, Jan 7 keeps it.
        mod.PRICE_WINDOW_DAYS = 7
        mod.PRICE_END_DATE = date(2026, 1, 6)
        con = build_db(price_end=mod.PRICE_END_DATE)
        res, _, err = run_with_db(mod, con)
        assert res["total_rebalances"] == 103, res["total_rebalances"]
        assert res["period_data"][-1]["exit_date"] == "2025-10-01"
        assert "WARNING" not in err, err

        mod.PRICE_END_DATE = date(2026, 1, 7)
        con = build_db(price_end=mod.PRICE_END_DATE)
        res, _, err = run_with_db(mod, con)
        assert res["total_rebalances"] == 104, res["total_rebalances"]
        assert res["period_data"][-1]["exit_date"] == "2026-01-01"
        assert "WARNING" not in err, err
        mod.PRICE_WINDOW_DAYS = orig_win

        # Looser PRICE_END_DATE (2027-03-01) with BACKTEST_END=2025: still caps at 2026-01-01.
        mod.PRICE_END_DATE = date(2027, 3, 1)
        con = build_db(price_end=mod.PRICE_END_DATE)
        res, _, err = run_with_db(mod, con)
        assert res["total_rebalances"] == 104, res["total_rebalances"]
        assert res["n_periods"] == 104, res["n_periods"]
        assert res["period_data"][-1]["exit_date"] == "2026-01-01"
        assert res["window_truncated"] is False
        assert "WARNING" not in err, err
    finally:
        mod.PRICE_END_DATE = orig_end
        mod.PRICE_WINDOW_DAYS = orig_win


def main():
    print("test_sector_grid")
    for topic in TOPICS:
        check(f"{topic}: T1 SQL and grid share PRICE_END_DATE / PRICE_WINDOW_DAYS",
              lambda t=topic: t1_sql_and_grid_share_price_end(t))
        check(f"{topic}: T2 full-length index has 104/104 periods, 0 phantom cash, no warning",
              lambda t=topic: t2_full_length_index_no_phantom_cash(t))
        check(f"{topic}: T3 genuine cash periods preserved without 2026 stubs",
              lambda t=topic: t3_genuine_cash_preserved_without_2026_stubs(t))
        check(f"{topic}: T4 late-starting benchmark still truncates and warns",
              lambda t=topic: t4_late_benchmark_still_marks_truncated_and_warns(t))
        check(f"{topic}: T5 PRICE_END_DATE mid-window, exact, and loose boundaries",
              lambda t=topic: t5_price_end_date_boundaries(t))
    print(f"\n{len(PASS)} passed, {len(FAIL)} failed")
    return 0 if not FAIL else 1


if __name__ == "__main__":
    sys.exit(main())
