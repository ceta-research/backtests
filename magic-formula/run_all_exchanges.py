#!/usr/bin/env python3
"""Run Magic Formula backtest across all exchanges and merge into exchange_comparison.json.

Usage:
    source .venv/bin/activate
    python3 magic-formula/run_all_exchanges.py
"""

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from data_utils import PREVIOUSLY_SPY, add_exit_method_arg, reusable
from backtest import LAG_RULES

RESULTS_DIR = Path(__file__).parent / "results"

# Each entry: (universe_name, backtest_args)
# universe_name matches the key in exchange_comparison.json["exchanges"]
EXCHANGES = [
    ("US_MAJOR",  ["--preset", "us"]),
    ("India",     ["--preset", "india"]),
    ("JKT",       ["--exchange", "JKT"]),
    ("SAO",       ["--preset", "brazil"]),
    ("KSC",       ["--preset", "korea"]),
    ("XETRA",     ["--preset", "germany"]),
    ("STO",       ["--preset", "sweden"]),
    ("China",     ["--preset", "china"]),
    ("HKSE",      ["--preset", "hongkong"]),
    ("TAI",       ["--preset", "taiwan"]),
    ("SET",       ["--exchange", "SET"]),
    ("ASX",       ["--preset", "australia"]),
    ("Canada",    ["--preset", "canada"]),
    ("TLV",       ["--exchange", "TLV"]),
    ("SAU",       ["--exchange", "SAU"]),
    ("PAR",       ["--exchange", "PAR"]),
]

SCRIPT = str(Path(__file__).parent / "backtest.py")
PYTHON = sys.executable
_ap = argparse.ArgumentParser(description="Run the Magic Formula backtest across all exchanges.")
add_exit_method_arg(_ap)
EXIT_METHOD = _ap.parse_known_args()[0].exit_method


def run_exchange(name, args, skip_existing=True):
    output_file = RESULTS_DIR / f"magic_formula_{name}.json"

    # Skip if already complete (useful for resume after rate limit), and run with the same exit method and lag rule
    if skip_existing and output_file.exists():
        try:
            with open(output_file) as f:
                data = json.load(f)
            current_index = name not in PREVIOUSLY_SPY or data.get("benchmark_symbol") == PREVIOUSLY_SPY[name]
            if current_index and data.get("portfolio", {}).get("cagr") is not None and reusable(data, EXIT_METHOD, LAG_RULES):
                print(f"\n  Skipping {name} (result exists)")
                return data
        except Exception:
            pass  # Corrupt file, re-run

    cmd = [PYTHON, SCRIPT] + args + [
        "--output", str(output_file),
        "--verbose",
        "--exit-method", EXIT_METHOD,   # always forwarded: the child's own default must not decide
    ]

    print(f"\n{'='*65}")
    print(f"  Running: {name}")
    print(f"  Command: {' '.join(cmd)}")
    print(f"{'='*65}")

    t0 = time.time()
    result = subprocess.run(cmd, capture_output=False)
    elapsed = time.time() - t0

    if result.returncode != 0:
        print(f"  FAILED: {name} (exit code {result.returncode})")
        return None

    print(f"  Completed: {name} in {elapsed:.0f}s")

    if output_file.exists():
        with open(output_file) as f:
            return json.load(f)
    return None


def build_comparison(all_results):
    """Build exchange_comparison.json with summary stats per exchange."""
    exchanges = {}
    for name, data in all_results.items():
        p = data.get("portfolio", {})
        c = data.get("comparison", {})
        exchanges[name] = {
            "cagr": p.get("cagr"),
            "total_return": p.get("total_return"),
            "max_drawdown": p.get("max_drawdown"),
            "sharpe_ratio": p.get("sharpe_ratio"),
            "sortino_ratio": p.get("sortino_ratio"),
            "excess_cagr": c.get("excess_cagr"),
            "win_rate": c.get("win_rate"),
            "beta": c.get("beta"),
            "alpha": c.get("alpha"),
            "cash_periods": data.get("cash_periods"),
            # B006: `total_periods` is n_periods under an old name, so this node
            # paired a FULL-RUN cash count with the TRUNCATED metrics window and
            # dropped everything needed to tell them apart. Two consequences,
            # both silent: generate_charts.py's `cash_periods < total_periods`
            # gate reads a truncated leg (84 cash, 50 priced) as 100%-cash and
            # drops it from the chart with no trace, and the renamed schema made
            # all 16 exchange nodes invisible to scripts/scan_results_invariant.py,
            # which the re-run population scan depends on.
            #
            # The alias stays so pre-B006 charts still render; the real fields
            # are carried alongside it.
            "total_periods": data.get("n_periods"),
            "n_periods": data.get("n_periods"),
            "total_rebalances": data.get("total_rebalances"),
            "invested_periods": data.get("invested_periods"),
            "window_truncated": data.get("window_truncated"),
            "window_label": data.get("window_label"),
            "avg_stocks": data.get("avg_stocks_when_invested"),
            "years": data.get("years"),
            # Carry the per-period array through. avg_stocks hides the minimum book
            # size, which is what a re-run population scan needs to see.
            "period_data": data.get("period_data"),
            **{k: data[k] for k in ("benchmark_symbol", "benchmark_name") if k in data and name in PREVIOUSLY_SPY},
            **({"lag_rule": data["lag_rule"]} if "lag_rule" in data else {}),
        }

    output = {
        "strategy": "magic-formula",
        "description": "Greenblatt Magic Formula: Rank(EY) + Rank(ROCE), top 30, ex. Financials/Utilities",
        "parameters": {
            "max_stocks": 30,
            "min_stocks": 10,
            "frequency": "quarterly",
            "costs": "size-tiered",
            "sector_exclusion": ["Financial Services", "Utilities"],
            "note": "min_market_cap per-exchange in local currency (see cli_utils.MKTCAP_THRESHOLD_MAP)",
        },
        "exchanges": exchanges,
    }

    out_file = RESULTS_DIR / "exchange_comparison.json"
    with open(out_file, "w") as f:
        json.dump(output, f, indent=2)
    print(f"\nMerged results saved to {out_file}")


def main():
    RESULTS_DIR.mkdir(exist_ok=True)
    print("Magic Formula: Running backtests across all exchanges")
    print(f"Exchanges: {', '.join(name for name, _ in EXCHANGES)}")
    print(f"Results dir: {RESULTS_DIR}")

    all_results = {}
    total_t0 = time.time()

    for name, args in EXCHANGES:
        result = run_exchange(name, args, skip_existing=True)
        if result is not None:
            all_results[name] = result
        else:
            print(f"  Skipping {name} (no results)")

    build_comparison(all_results)

    total_elapsed = time.time() - total_t0
    print(f"\nAll done. {len(all_results)}/{len(EXCHANGES)} exchanges completed in {total_elapsed:.0f}s")
    print(f"Results: {RESULTS_DIR / 'exchange_comparison.json'}")


if __name__ == "__main__":
    main()
