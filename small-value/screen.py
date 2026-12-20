#!/usr/bin/env python3
"""
Small-Cap Value - Current Stock Screen

Screens for small-cap stocks with low P/B ratios using TTM data:
Small-cap bounds (5%-200% of exchange standard threshold),
P/B 0-1.5, ROE > 5%, D/E < 2.5.
Stocks must have traded in the last 14 days. Shell companies are excluded.
Where comparable, P/B must agree with the latest balance sheet within a factor of ten.

Usage:
    python3 small-value/screen.py
    python3 small-value/screen.py --preset india
    python3 small-value/screen.py --exchange XETRA
    python3 small-value/screen.py --cloud
"""

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from cr_client import CetaResearch
from cli_utils import add_common_args, resolve_exchanges, MKTCAP_THRESHOLD_MAP
from data_utils import screen_ordinary_sql, screen_traded_sql, screen_not_shell_sql, screen_pb_band_sql

# Signal parameters (match backtest.py)
PB_MIN = 0.0
PB_MAX = 1.5
ROE_MIN = 0.05
DE_MAX = 2.5
MAX_STOCKS = 30
SMALL_CAP_MIN_FACTOR = 0.05
SMALL_CAP_MAX_FACTOR = 2.0


def get_small_cap_bounds(exchanges):
    default = 1_000_000_000
    if not exchanges:
        standard = default
    else:
        thresholds = [MKTCAP_THRESHOLD_MAP.get(ex, default) for ex in exchanges]
        standard = min(thresholds)
    return int(standard * SMALL_CAP_MIN_FACTOR), int(standard * SMALL_CAP_MAX_FACTOR)


def run_screen(client, exchanges, small_cap_min, small_cap_max, verbose=False):
    """Run live screen using TTM data. Returns list of dicts."""
    if exchanges:
        ex_filter = ", ".join(f"'{e}'" for e in exchanges)
        exchange_filter = f"AND p.exchange IN ({ex_filter})"
    else:
        exchange_filter = ""

    sql = f"""
        SELECT
            k.symbol,
            p.companyName,
            p.exchange,
            p.sector,
            ROUND(r.priceToBookRatioTTM, 3) AS pb_ratio,
            ROUND(k.returnOnEquityTTM * 100, 1) AS roe_pct,
            ROUND(COALESCE(r.debtToEquityRatioTTM, 0), 2) AS de_ratio,
            ROUND(k.marketCap / 1e9, 3) AS mktcap_b
        FROM key_metrics_ttm k
        JOIN financial_ratios_ttm r ON k.symbol = r.symbol
        JOIN profile p ON k.symbol = p.symbol
        WHERE r.priceToBookRatioTTM > {PB_MIN}
          AND r.priceToBookRatioTTM < {PB_MAX}
          AND k.returnOnEquityTTM > {ROE_MIN}
          AND (r.debtToEquityRatioTTM IS NULL OR (r.debtToEquityRatioTTM >= 0 AND r.debtToEquityRatioTTM < {DE_MAX}))
          AND k.marketCap >= {small_cap_min}
          AND k.marketCap <= {small_cap_max}
          AND {screen_ordinary_sql("k.symbol")}
          AND {screen_traded_sql("k.symbol")}
          AND {screen_not_shell_sql("k.symbol")}
          AND {screen_pb_band_sql("k.symbol", "r.priceToBookRatioTTM", "k.marketCap")}
          {exchange_filter}
        QUALIFY ROW_NUMBER() OVER (PARTITION BY k.symbol ORDER BY r.priceToBookRatioTTM ASC) = 1
        ORDER BY r.priceToBookRatioTTM ASC
        LIMIT {MAX_STOCKS}
    """

    results = client.query(sql, verbose=verbose)
    return results or []


def main():
    parser = argparse.ArgumentParser(description="Small-Cap Value live screen")
    add_common_args(parser)
    parser.add_argument("--cloud", action="store_true",
                        help="Run on Ceta Research cloud compute")
    parser.add_argument("--json", dest="output_json", action="store_true",
                        help="Output as JSON")
    args = parser.parse_args()

    if args.cloud:
        cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)
        cloud_args = [a for a in sys.argv[1:] if a != "--cloud"]
        result = cr.execute_code(
            f"python3 small-value/screen.py {' '.join(cloud_args)}",
            verbose=True
        )
        print(result)
        return

    exchanges, universe_name = resolve_exchanges(args)
    small_cap_min, small_cap_max = get_small_cap_bounds(exchanges)
    cr = CetaResearch(api_key=args.api_key, base_url=args.base_url)

    min_label = f"{small_cap_min/1e9:.0f}B" if small_cap_min >= 1e9 else f"{small_cap_min/1e6:.0f}M"
    max_label = f"{small_cap_max/1e9:.0f}B" if small_cap_max >= 1e9 else f"{small_cap_max/1e6:.0f}M"

    print(f"Small-Cap Value Screen | Universe: {universe_name}")
    print(f"Filters: MCap {min_label}–{max_label} local, P/B {PB_MIN}–{PB_MAX}, "
          f"ROE>{ROE_MIN*100:.0f}%, D/E<{DE_MAX}, traded in the last 14 days, no shell companies, "
          "P/B agrees with the latest balance sheet within a factor of ten where comparable")
    print("=" * 95)

    results = run_screen(cr, exchanges, small_cap_min, small_cap_max, verbose=args.verbose)

    if not results:
        print("No qualifying stocks found.")
        return

    if args.output_json:
        print(json.dumps(results, indent=2))
        return

    print(f"\n{'#':<5} {'Symbol':<12} {'Company':<30} {'P/B':>6} {'ROE%':>7} "
          f"{'D/E':>6} {'MCap(B)':>9}")
    print("-" * 82)
    for i, r in enumerate(results, 1):
        company = (r.get("companyName") or "")[:28]
        print(f"{i:<5} {r.get('symbol', ''):<12} {company:<30} "
              f"{r.get('pb_ratio', 'N/A'):>6} "
              f"{r.get('roe_pct', 'N/A'):>7} "
              f"{r.get('de_ratio', 'N/A'):>6} "
              f"{r.get('mktcap_b', 'N/A'):>9}")

    print(f"\n{len(results)} stocks qualify. Data: Ceta Research (FMP), TTM metrics.")


if __name__ == "__main__":
    main()
