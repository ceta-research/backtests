# Index Reconstitution Event Study

**Type:** Event study (not a portfolio screener)
**Metric:** Cumulative Abnormal Return (CAR) vs benchmark
**Indices:** S&P 500 (SPY benchmark), NASDAQ-100 (QQQ benchmark)
**Period:** 2000 to January 2026 (the last S&P 500 event is in December 2025)
**Events:** 609 S&P 500 events (428 additions, 181 removals) + 377 NDX events (219 additions, 158 removals)

---

## What This Measures

When stocks enter or exit a major index, passive funds must buy or sell regardless of price. That forced trading creates predictable price pressure.

- **Additions:** Funds buy the new member. Speculators front-run the announcement, so prices often peak at or before inclusion and drift lower after.
- **Removals:** Funds sell the removed stock. Prices drop on forced selling, then partially recover as selling pressure abates.

This study measures cumulative abnormal return (CAR) at T+1, T+5, T+21, and T+63 trading days after the event date.

---

## Results Summary

### S&P 500 Additions (N=421–428): Significant

| Window | Mean CAR | Median CAR | t-stat | Sig? |
|--------|----------|------------|--------|------|
| T+1    | -0.09% | -0.14% | -0.58 |  |
| T+5    | **-0.81%** | **-0.54%** | **-3.41** | ** |
| T+21   | **-1.60%** | **-1.23%** | **-3.48** | ** |
| T+63   | -1.22% | -0.85% | -1.47 |  |

### S&P 500 Removals (N=157–162): Not significant

| Window | Mean CAR | Median CAR | t-stat | Sig? |
|--------|----------|------------|--------|------|
| T+1    | -0.33% | -0.10% | -1.25 |  |
| T+5    | +0.41% | -0.13% | 0.44 |  |
| T+21   | +3.62% | +0.51% | 1.71 |  |
| T+63   | +4.33% | -1.36% | 1.61 |  |

Three events above +100% at T+21 pull the mean up: CCK +197%, PCG +173%, OI +110%. The median (+0.51%) is closer to what a typical removal did.

### NASDAQ-100 Additions (N=211–219): Not significant

| Window | Mean CAR | Median CAR | t-stat | Sig? |
|--------|----------|------------|--------|------|
| T+1    | -0.15% | -0.10% | -0.83 |  |
| T+5    | -0.67% | -0.73% | -1.82 |  |
| T+21   | +0.12% | -0.94% | 0.16 |  |
| T+63   | -1.31% | -2.86% | -0.98 |  |

### NASDAQ-100 Removals (N=146–158): Cleanest finding

| Window | Mean CAR | Median CAR | t-stat | Sig? |
|--------|----------|------------|--------|------|
| T+1    | -0.21% | -0.15% | -0.68 |  |
| T+5    | +0.36% | +0.06% | 0.76 |  |
| T+21   | **+5.02%** | **+2.71%** | **3.15** | ** |
| T+63   | **+6.29%** | **+5.94%** | **3.02** | ** |

Only one event is above +100% at T+21 (UAL, 2008). The NASDAQ-100 removal effect is the strongest, cleanest result in this dataset.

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

## Data Note: Events Left Out for Wrong Prices

`stock_eod` names a stock by its ticker alone, and a ticker can pass to another company. All 1,016 events of the committed run were checked, and 30 are left out: 23 in the S&P 500 and 7 in the NASDAQ-100.

| Fault | S&P 500 | NASDAQ-100 |
|---|---|---|
| The prices are another company's | 17: BBBY, CSR, CVG (twice), DD, GAP, GEN, LSI, PAR, PLD, SII, SUN, T, TT (twice), TWX, WEN | 3: BBBY, GOLD (twice) |
| T+0 alone is another company's | 1: SW | 0 |
| adjClose jumps on a day close doesn't | 2: NCR, TRIP | 0 |
| A payout or a share basis is wrongly adjusted | 1: TMUS | 1: AZN |
| T+0 is a stray print | 0 | 1: LILAK |
| Bought out before T+0, whose bar repeats the last price | 2: ATVI, WBA | 2: SGEN, SPLK |

- **By name.** `KNOWN_FAULTS` in `price_faults.py` lists each ticker, the event days it covers and what is wrong. An event was put there after comparing the change log's company with the ticker's, looking for the same prices and volume under another ticker, and reading its volume and one-day moves.
- **By rule.** An event is left out when adjClose's one-day move differs from close's by over 10% and is the larger of the two, on any day from T+1 to T+63. A split or a dividend moves close and leaves adjClose alone. A large payout on a day the stock rose can look the same, so read each one the run names.
- **By last trade.** The study reads no bar after a ticker's last trade. An event whose last trade came before T+0 is dropped, and one whose stock stops trading later has no return from then on: HOT, ABMD, and ATVI's NASDAQ-100 removal at T+63. A halted stock trades again, so its bars and its loss stay in.
- An event left out counts in no window, no decade and not in the portfolio. `excluded_events` in each `results_*.json` lists those left out by name or by rule, with the reason.

Spin-offs stay in when T+0 is their last when-issued day, since those are real trades: LILAK's was one price on 212 shares. The S&P 500 has 22 such additions: FLR, ZBH, AMP, WU, TEL (2007), DFS, PM, MPC, XYL, PSX, NWSA, ALLE, PYPL, DOW, CTVA, CARR, OTIS, VNT, OGN, GEHC, VLTO and GEV. Without them the T+5 mean is -0.65% (t -2.80) and the T+21 mean -1.68% (t -3.57), and the same windows are significant.

The list also covers four events that today's prices would add: KMG (2006), XOXO (2001), CPWR (2011) and SOV (2009). A new event, or one whose date the change log moves past its listed days, needs the same check.

---

## Files

| File | Description |
|------|-------------|
| `backtest.py` | Full event study: CAR + portfolio simulation for S&P 500 and/or NASDAQ-100 |
| `price_faults.py` | The events left out for wrong prices: the list and the rule |
| `screen.py` | Live screen: recent additions/removals with current return vs benchmark |
| `generate_charts.py` | Generate PNG charts from backtest results |
| `results/` | Output from backtest.py, restated twice: read `RESULTS_PROVENANCE.md` before you quote or rerun it |
| `results/results_SP500.json` | S&P 500 CAR summary + portfolio metrics |
| `results/results_NDX.json` | NASDAQ-100 CAR summary + portfolio metrics |
| `results/index_comparison.json` | Cross-index comparison from an earlier run: use the two files above |
| `results/event_returns_SP500.csv` | Event-level returns (609 rows) |
| `results/event_returns_NDX.csv` | Event-level returns (377 rows) |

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
- `stock_eod` — daily close and adjusted close prices
