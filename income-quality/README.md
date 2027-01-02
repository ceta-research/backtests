# Income Quality (OCF / Net Income)

Backtest the income quality signal: Operating Cash Flow divided by Net Income. Based on Sloan (1996), which showed that stocks with high accruals (earnings not backed by cash) underperform by ~10% annually.

## Signal

- **Income Quality** = Operating Cash Flow / Net Income (FMP `incomeQuality`)
- **High quality**: IQ > 1.2 (cash-backed earnings)
- **Medium quality**: 0.5 to 1.2
- **Low quality**: IQ < 0.5 (accrual-heavy)
- **Filter**: Net Income > 0 (excludes negative earners to avoid misleading ratios)

## Setup

```bash
# From backtests/ directory
python3 income-quality/backtest.py                          # US default
python3 income-quality/backtest.py --preset india --verbose  # India
python3 income-quality/backtest.py --global --output income-quality/results/exchange_comparison.json

# Current screen
python3 income-quality/screen.py
python3 income-quality/screen.py --preset india

# Generate charts (after global run)
python3 income-quality/generate_charts.py
```

## Methodology

- **Rebalancing**: Annual (April 1)
- **Filing lag:** a fiscal-year row is read from the day lag rule lr-3-listed makes it readable: its US filing date, or its market's deadline elsewhere, and never before the line's first bar (METHODOLOGY.md, Filing Lag). The committed results predate the rule and read each row 45 days after its period end.
- **Universe**: Full exchange (not index-constrained), market cap thresholds per exchange
- **Costs**: Size-tiered (0.1% large-cap, 0.3% mid, 0.5% small)
- **Benchmark**: each market's local index (S&P 500 for the US; South Africa has no local index in the data, so the S&P 500 in USD)
- **Period**: 2000-2025

## Files

| File | Purpose |
|------|---------|
| `backtest.py` | Full historical backtest |
| `screen.py` | Current stock screen |
| `generate_charts.py` | Chart generation from results |
| `results/` | `exchange_comparison.json`: every market in one file |
| `charts/` | Generated PNG charts |
