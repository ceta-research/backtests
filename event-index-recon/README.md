# Index Reconstitution Event Study

**Type:** Event study (not a portfolio screener)
**Metric:** Cumulative Abnormal Return (CAR) vs benchmark
**Indices:** S&P 500 (SPY benchmark), NASDAQ-100 (QQQ benchmark)
**Period:** 2000 to January 2026 (the last S&P 500 event is in December 2025)
**Events:** 632 S&P 500 events (434 additions, 198 removals) + 384 NDX events (221 additions, 163 removals)

---

## What This Measures

When stocks enter or exit a major index, passive funds must buy or sell regardless of price. That forced trading creates predictable price pressure.

- **Additions:** Funds buy the new member. Speculators front-run the announcement, so prices often peak at or before inclusion and drift lower after.
- **Removals:** Funds sell the removed stock. Prices drop on forced selling, then partially recover as selling pressure abates.

This study measures cumulative abnormal return (CAR) at T+1, T+5, T+21, and T+63 trading days after the event date.

---

## Results Summary

### S&P 500 Additions (N=427–434): Significant

| Window | Mean CAR | Median CAR | t-stat | Sig? |
|--------|----------|------------|--------|------|
| T+1    | -0.15%   | -0.15%     | -0.96  |      |
| T+5    | **-0.84%**   | **-0.60%** | **-3.52**  | **  |
| T+21   | **-1.51%**   | **-1.23%** | **-3.21**  | **  |
| T+63   | -1.27%   | -1.14%     | -1.56  |      |

### S&P 500 Removals (N=173–180): Noisy (outlier-driven)

| Window | Mean CAR | Median CAR | t-stat | Sig? |
|--------|----------|------------|--------|------|
| T+1    | +0.08%   | -0.10%     | 0.13   |      |
| T+5    | +0.80%   | -0.20%     | 0.73   |      |
| T+21   | +4.01%   | +0.56%     | 1.96   | *    |
| T+63   | +5.97%   | -0.51%     | 2.27   | *    |

Four events above +100% at T+21 pull the mean up: CCK +197%, PCG +173%, NCR +115%, OI +110%. NCR's is a fault in the price data. The median (+0.56%) is closer to what a typical removal did.

### NASDAQ-100 Additions (N=213–221): Weak

| Window | Mean CAR | Median CAR | t-stat | Sig? |
|--------|----------|------------|--------|------|
| T+1    | -0.29%   | -0.10%     | -1.27  |      |
| T+5    | -0.85%   | -0.74%     | -2.10  | *    |
| T+21   | -0.10%   | -1.00%     | -0.13  |      |
| T+63   | -1.64%   | -3.00%     | -1.21  |      |

### NASDAQ-100 Removals (N=149–161): Cleanest finding

| Window | Mean CAR | Median CAR | t-stat | Sig? |
|--------|----------|------------|--------|------|
| T+1    | -0.21%   | -0.16%     | -0.70  |      |
| T+5    | +0.99%   | +0.06%     | 1.23   |      |
| T+21   | **+4.90%**   | **+2.50%**     | **3.11**   | **   |
| T+63   | **+6.22%**   | **+6.04%**     | **3.05**   | **   |

Only one event is above +100% at T+21 (UAL, 2008). AZN's +105% at T+5 (January 2026) is a fault in the price data; without it the T+5 mean is +0.33%. The NASDAQ-100 removal effect is the strongest, cleanest result in this dataset.

---

## Data Note: Reading the Change Log

The three constituent tables (`historical_sp500_constituent`, `historical_nasdaq_constituent`, `historical_dowjones_constituent`) are change logs, one row a change.

**Event date.** For **both additions and removals** it is:
```sql
TRY_STRPTIME(dateAdded, '%B %d, %Y')
```

A removed stock leaves on the day its replacement joins, so removals use the same `dateAdded`. The `date` column holds the change date too, since April 2026. On some rows it falls a day or more off `dateAdded`, so the study doesn't use it. Before April 2026 it held the day the row was fetched.

**Exits with no replacement.** When a company leaves and nobody is named in its place, the row has its ticker in both `symbol` and `removedTicker`. Such a row is a removal, never an addition. `log_events` in `backtest.py` holds the rule, and `screen.py` uses it too. It also drops blank tickers. In SQL, over rows that name an added ticker:
```sql
TRIM(symbol) IS DISTINCT FROM TRIM(removedTicker)   -- the additions
```

---

## Files

| File | Description |
|------|-------------|
| `backtest.py` | Full event study: CAR + portfolio simulation for S&P 500 and/or NASDAQ-100 |
| `screen.py` | Live screen: recent additions/removals with current return vs benchmark |
| `generate_charts.py` | Generate PNG charts from backtest results |
| `results/` | Output from backtest.py, restated once: read `RESULTS_PROVENANCE.md` before you quote or rerun it |
| `results/results_SP500.json` | S&P 500 CAR summary + portfolio metrics |
| `results/results_NDX.json` | NASDAQ-100 CAR summary + portfolio metrics |
| `results/index_comparison.json` | Cross-index comparison from an earlier run: use the two files above |
| `results/event_returns_SP500.csv` | Event-level returns (632 rows) |
| `results/event_returns_NDX.csv` | Event-level returns (384 rows) |

---

## Run the Backtest

```bash
cd backtests

# S&P 500
python3 event-index-recon/backtest.py

# NASDAQ-100
python3 event-index-recon/backtest.py --index nasdaq100

# Both (saves to results/)
python3 event-index-recon/backtest.py --global --verbose
```

## Run the Screen

```bash
cd backtests

# Recent S&P 500 changes (last 90 days)
python3 event-index-recon/screen.py

# Both indices, last 180 days
python3 event-index-recon/screen.py --global --days 180
```

## Generate Charts

```bash
cd backtests
python3 event-index-recon/generate_charts.py
# Charts saved to event-index-recon/charts/
```

Requires: `pip install matplotlib numpy`

---

## Academic Background

- **Chen, Noronha & Singal (2004)** — "The Price Response to S&P 500 Index Additions and Deletions: Evidence of Asymmetry and a New Explanation." *Journal of Finance.*
- **Shleifer (1986)** — downward-sloping demand curves for stocks; index addition creates permanent price pressure.
- **Harris & Gurel (1986)** — temporary price pressure hypothesis.

The negative addition effect is consistent with Shleifer's downward-sloping demand: index funds must buy, pushing prices up, which then partially revert. The removal recovery is consistent with overshooting: forced selling pushes prices below fundamental value.

---

## Data Source

All data via [Ceta Research](https://cetaresearch.com) data warehouse (FMP financial data).

Tables used:
- `historical_sp500_constituent` — S&P 500 constituent history
- `historical_nasdaq_constituent` — NASDAQ-100 constituent history
- `stock_eod` — daily adjusted close prices
