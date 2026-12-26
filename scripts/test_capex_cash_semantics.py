#!/usr/bin/env python3
"""Prove capex-efficiency compounds cash at 0% and drops unpriced benchmark periods.

Drives capex-efficiency's real `summarize_periods` on synthetic 25-period records
(no DB, no API, no network) and checks both:
  1. Cash periods with a priced benchmark stay in the measured series at 0%
     (no `msg == "invested"` filter remains).
  2. Periods with `spy_return is None` are excluded from the measured series and
     reported as unmeasured via `period_accounting`, while cash still counts over
     all executed periods.
  3. All four `"spy_return":` writes pass `bench_return` directly with no 0.0
     fallback.
"""
import ast
import contextlib
import importlib.util
import io
import pathlib
import sys

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

REPO = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO))
from metrics import compute_metrics, compute_annual_returns  # noqa: E402


def load_capex():
    spec = importlib.util.spec_from_file_location(
        "capex_efficiency_bt", REPO / "capex-efficiency" / "backtest.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


# 25 annual periods. 20 good years at +10%, 5 years where the priced book is
# thin (the guard fires) and the surviving handful was down 40%.
records = []
for y in range(2000, 2025):
    thin = y in (2003, 2008, 2011, 2015, 2020)
    records.append({
        "start_date": f"{y}-07-01",
        "end_date": f"{y+1}-07-01",
        "n_stocks": 0 if thin else 20,
        "stocks_held": 0 if thin else 20,
        "return": 0.0 if thin else 0.10,
        "spy_return": 0.05,
        "avg_roic": None,
        "msg": "cash (3 buyable at entry of 30 screened)" if thin else "invested",
    })

# What the pre-fix branch computed: cash rows filtered OUT of the series.
old_ret = [r["return"] for r in records if r.get("msg") == "invested"]
old_bench = [r["spy_return"] for r in records if r.get("msg") == "invested"]

# What HEAD before the floor guard computed: thin periods counted at -40%.
main_ret = [0.10 if r["msg"] == "invested" else -0.40 for r in records]
main_bench = [r["spy_return"] for r in records]

capex = load_capex()
src = (REPO / "capex-efficiency" / "backtest.py").read_text()
tree = ast.parse(src)
found = [n for n in ast.walk(tree) if isinstance(n, ast.ListComp)]
exprs = {ast.unparse(n) for n in found}

print("=== source gate ===")
# ast.unparse normalises string quotes to single quotes.
must_have = {
    "[r['return'] for r in valid]",
    "[r['spy_return'] for r in valid]",
    "[r['start_date'] for r in valid]",
}
missing = must_have - exprs
leftover = {e for e in exprs if "invested" in e}
print("required valid comprehensions present:", not missing, "" if not missing else missing)
print("residual msg==invested filters:", len(leftover), leftover or "(none)")
assert not missing, missing
assert not leftover, leftover
assert src.count("summarize_periods(") >= 3, "both global and single paths must use summarize_periods"

print("\n=== metric effect (periods_per_year=1) ===")
metrics_now, ann_now, acct_now, _ = capex.summarize_periods(
    records, "SPY", 0.02, "US_MAJOR", exit_method="drop")
new_ret = [r["return"] for r in records]
new_bench = [r["spy_return"] for r in records]
for label, rets, bench in (
    ("main   (thin book counted at its real -40%)", main_ret, main_bench),
    ("branch before cash fix (thin period DELETED)", old_ret, old_bench),
    ("branch now  (thin period = cash at 0%)      ", new_ret, new_bench),
):
    p = compute_metrics(rets, bench, periods_per_year=1, risk_free_rate=0.02)["portfolio"]
    print(f"{label}  n={len(rets):>2}  cagr={p['cagr']*100:>7.2f}%  "
          f"max_dd={p['max_drawdown']*100:>7.2f}%")

ref_metrics = compute_metrics(new_ret, new_bench, periods_per_year=1, risk_free_rate=0.02)
assert metrics_now == ref_metrics, "summarize_periods must match direct compute_metrics when all priced"
assert acct_now["n_periods"] == 25
assert acct_now["total_rebalances"] == 25
assert acct_now["cash_periods"] == 5
assert acct_now["invested_periods"] == 20
assert acct_now["unmeasured_periods"] == 0
assert acct_now["window_truncated"] is False

print("\n=== alignment gate ===")
years = [a["year"] for a in ann_now]
print("annual rows:", len(ann_now), "first/last year:", years[0], years[-1])
assert len(ann_now) == 25, "a cash year must still appear in the annual table"
cash_years = [a for a in ann_now if a["portfolio"] == 0.0]
print("cash years present in annual table:", [a["year"] for a in cash_years])
assert len(cash_years) == 5

print("\n=== unpriced benchmark gate ===")
# First 10 years (2000-2009) have no benchmark price (includes 2 thin cash years: 2003, 2008).
trunc_records = [
    ({**r, "spy_return": None} if i < 10 else dict(r))
    for i, r in enumerate(records)
]
err = io.StringIO()
with contextlib.redirect_stderr(err):
    t_metrics, t_ann, t_acct, _ = capex.summarize_periods(
        trunc_records, "^OSEAX", 0.03, "OSL", exit_method="drop")
assert t_acct["total_rebalances"] == 25
assert t_acct["n_periods"] == 15
assert t_acct["unmeasured_periods"] == 10
assert t_acct["cash_periods"] == 5, "cash_periods must still count over all 25 executed periods"
assert t_acct["invested_periods"] == 20
assert t_acct["window_truncated"] is True
assert t_acct["measured_start"] == "2010-07-01"
assert t_acct["requested_start"] == "2000-07-01"
assert "WARNING OSL:" in err.getvalue()
assert len(t_ann) == 15 and t_ann[0]["year"] == 2010
ref_trunc = compute_metrics(
    [r["return"] for r in trunc_records[10:]],
    [r["spy_return"] for r in trunc_records[10:]],
    periods_per_year=1, risk_free_rate=0.03)
assert t_metrics == ref_trunc
print(f"truncated run: n={t_acct['n_periods']}/{t_acct['total_rebalances']}, "
      f"unmeasured={t_acct['unmeasured_periods']}, cash={t_acct['cash_periods']}, "
      f"label={t_acct['window_label']}")

print("\n=== benchmark honesty gate ===")
bench_lines = [ln.strip() for ln in src.splitlines() if '"spy_return":' in ln]
no_zero_fill = all(
    ln == '"spy_return": bench_return,' for ln in bench_lines
)
print(f"{len(bench_lines)} spy_return writes, all raw bench_return (no 0.0 fallback):", no_zero_fill)
assert len(bench_lines) == 4 and no_zero_fill, bench_lines

print("\nALL CAPEX SEMANTICS GATES PASS")
