# Earnings Growth Consistency

Screen for companies that grew net income every year for 3 consecutive years. Consistent earners attract stable institutional ownership, command lower risk premiums, and tend to sustain their earnings trajectory.

## Strategy

**Signal:** Net income grew year-over-year in each of the last 3 fiscal years, positive in all 4 periods, ROE > 8%, D/E < 2.0, market cap above exchange threshold.

**Selection:** Top 30 by ROE, equal weight.

**Rebalancing:** Annual (July). Annual frequency matches the fiscal year data cadence. By July most December and March year-ends are public.

**Universe:** Full exchange universe (not index-constrained). Backtested 2000–2025 across 17 exchanges.

## Signal Logic

```sql
-- 3-year earnings growth streak
WHERE y1.netIncome > y2.netIncome   -- Year 0 > Year 1
  AND y2.netIncome > y3.netIncome   -- Year 1 > Year 2
  AND y3.netIncome > y4.netIncome   -- Year 2 > Year 3
  AND y4.netIncome > 0              -- All periods profitable
```

## Usage

```bash
# Run US backtest
python3 earnings-consistency/backtest.py --verbose

# Run on India
python3 earnings-consistency/backtest.py --preset india --verbose

# Run all exchanges (saves exchange_comparison.json)
python3 earnings-consistency/backtest.py --global --output results/exchange_comparison.json --verbose

# Current stock screen (live data)
python3 earnings-consistency/screen.py
python3 earnings-consistency/screen.py --preset india

# Generate charts (after running --global)
python3 earnings-consistency/generate_charts.py
```

## Files

| File | Purpose |
|------|---------|
| `backtest.py` | Full historical backtest (2000–2025) |
| `screen.py` | Current qualifying stocks using TTM + FY data |
| `generate_charts.py` | Chart generation from results |
| `results/exchange_comparison.json` | Multi-exchange backtest results |
| `charts/` | Generated PNGs (gitignored) |

## Academic Basis

- **Dichev & Tang (2009)** — "Earnings Volatility and Earnings Predictability." *Journal of Accounting and Economics.* Documents that earnings consistency (low volatility, steady growth) predicts future earnings and is associated with lower cost of capital.
- **Sloan (1996)** — "Do Stock Prices Fully Reflect Information in Accruals and Cash Flows About Future Earnings?" *The Accounting Review.* Higher earnings quality (persistent, cash-backed earnings) predicts positive future returns.
- **Chan, Karceski & Lakonishok (2003)** — "The Level and Persistence of Growth Rates." *Journal of Finance.* Finds that past earnings growth has limited ability to predict future growth — making *consistently* growing companies a rare and valuable subset.

## Parameters

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| Streak length | 3 years | 4 data points needed; shorter is noisy, longer = too few stocks |
| ROE minimum | 8% | Quality floor; screens out low-margin pass-throughs |
| D/E maximum | 2.0 | Manageable leverage; growth companies may carry moderate debt |
| Max stocks | 30 | Concentrated enough for factor signal, diversified enough for stability |
| Rebalance | Annual (July) | Matches FY filing cadence |
| Costs | Size-tiered | Per `costs.py` model |

## Data Notes

- **Point-in-time:** each fiscal-year row is read from the day lag rule lr-3-listed makes it readable: its US filing date, or its market's deadline elsewhere, and never before the line's first bar (METHODOLOGY.md, Filing Lag). The committed results predate the rule and read each row 45 days after its fiscal year end, which can be before it was public. Each earlier year is the company's own latest row ending 300 to 430 days before the year after it, in the same reporting currency. A company missing one isn't picked, and the results count it in `prior_year_guard` (METHODOLOGY.md, The year before, in one currency); the committed results predate that test. `screen.py` pairs its four years the same way.
- **Stale cutoff:** Income and ratios rows made public five years or more before the rebalance are ignored (avoids zombie symbols with no recent filings).
- **Survivorship:** The price data holds almost no company that stopped trading before 2015 (US) or 2020 (other markets), so the earlier years are measured on companies that survived at least that long. The committed results use drop exits, so a holding that stopped trading during a period is left out of that period's return in any year. See METHODOLOGY.md (Limitations: Survivorship Bias).
- **ASX/SAO excluded:** Adjusted close price artifacts per `DATA_QUALITY_ISSUES.md`.
