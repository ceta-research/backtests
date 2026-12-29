# Pairs Trading Candidate Screen

**Part of the [Pairs Trading Masterclass](https://blog.tradingstudio.finance/pairs-trading-fundamentals) series.**

## What It Does

Screens US large-cap stocks for pairs trading candidates using pairwise return correlation. Reduces about 5.9 million possible pairs to a focused set worth testing for cointegration.

**Strategy:**
- Universe: US operating companies with a fiscal-year market cap above $1B (3,400+ stocks)
- Method: Pairwise Pearson correlation of daily returns since January 2024
- One line per company, and no pair of one price series (correlation of 0.995 or more, or the same return on 90% of the days either stock moves)
- Filters: Same sector, correlation ≥ 0.80, market cap ratio < 5x, ≥ 252 overlapping trading days
- Output: Candidate pairs CSV with correlation, sector, industry, market cap metadata

## Key Results (run of 29 December 2026)

| Metric | Value |
|--------|-------|
| Universe | 3,428 US stocks > $1B |
| Possible same-sector pairs | 748,750 |
| Candidate pairs (corr ≥ 0.80) | 2,232 |
| Same-industry pairs | 2,227 (99.8%) |
| Top sector | Financial Services (2,024 pairs, 90.7%) |
| Average correlation | 0.829 |
| Prices | 2 January 2024 to 28 December 2026 |

The universe and the possible pairs count every stock above $1B, and 1,060 of the 3,428 can't reach a pair: 616 have fewer than 252 daily returns since January 2024, and 444 have a price fault (below). The other 2,368 make 327,575 same-sector pairs.

Almost all the Financial Services pairs, 2,005 of 2,024, are two regional banks. Healthcare and Consumer Defensive have no pair.

This run replaces one of February 2026 (2,579 pairs), whose list held mutual funds, one company under two tickers and share classes. That file is in the git history.

## Usage

```bash
# Show current universe by sector (fast, no correlation computation)
python3 pairs-screening/screen.py --universe

# Screen a single sector (1-2 min)
python3 pairs-screening/screen.py --sector Energy

# Screen all sectors and save the pairs, with screening_summary.json beside them (about 3 min)
python3 pairs-screening/screen.py --global --output pairs-screening/results/candidate_pairs.csv

# Generate charts from existing results
python3 pairs-screening/generate_charts.py
```

## Files

```
pairs-screening/
  screen.py           # Runs the pairwise correlation screening
  generate_charts.py  # Creates sector distribution and correlation charts
  results/            # candidate_pairs.csv and screening_summary.json
  charts/             # Chart output (gitignored)
  README.md           # This file
```

## Methodology

**Which lines are left out?** The screen keeps operating companies' shares only. It leaves out:
- Funds and ETFs, by the profile's `isFund` and `isEtf` flags, and notes, preferreds, units, warrants and tickers that passed to another company, by the repo's ordinary-share rules ([ur-7 without its index rule](../METHODOLOGY.md#universe-rules), so ADRs, trusts and partnerships stay).
- Shell companies, by the profile's industry.
- Business development companies, which are closed-end funds: any line whose profile description says "business development company", and the ones on the rules' hand list. A missing description alone doesn't remove a line.

**What about price faults?** A line whose adjusted close moves by a factor of 1.8 or more in one day, up or down, reaches no pair. The price table can keep the days before a split on the old scale, and two lines with such a jump on one day look almost perfectly correlated. The rule also drops a stock that really moved that far, since one such day decides its correlations. A line with 60 days or more between two bars reaches no pair either: it stopped trading, or its ticker passed to another company (GOLD's bars to July 2025 are Barrick's, and OSG's to July 2024 are Overseas Shipholding's). The universe count keeps all these lines. When a company has another line without a fault, such as its old ticker (AMBC for OSG), that one stands for it.

**Why same-sector only?** Cross-sector pairs with high correlation typically lack an economic anchor. XOM/CVX move together because they share commodity exposure. Cross-sector correlations are usually coincidental.

**Why 0.80 threshold?** Academic standard (Gatev et al. 2006). Lower thresholds (0.60) produce too many weak candidates. Higher (0.90) misses many valid pairs.

**Why market cap ratio < 5x?** Asymmetric market caps create asymmetric risk. A $200B stock paired with a $2B stock has very different liquidity profiles, making execution and position sizing difficult.

**Share-class pairs:** Pairs with correlation ≈ 1.000 are often share-class variants (e.g., GOOG/GOOGL) or corporate restructuring artifacts. The screen leaves them out ([rule](../METHODOLOGY.md#pairs-universe-rerun-topics)).

## Data Source

Data: Ceta Research (FMP financial data warehouse)
- `profile` table: sector, industry, country, fund flags and description
- `key_metrics` table: market cap (FY historical)
- `stock_eod` table: adjusted close prices, and closes and volumes to pick one line per company
- `forex_prices_daily` table: US dollar rates, to compare those lines' traded values

## Academic References

- Gatev, E., Goetzmann, W. & Rouwenhorst, K. (2006). "Pairs Trading: Performance of a Relative-Value Arbitrage Rule." *Review of Financial Studies*, 19(3), 797–827.
- Krauss, C. (2017). "Statistical Arbitrage Pairs Trading Strategies: Review and Outlook." *Journal of Economic Surveys*, 31(2), 513–545.
- Vidyamurthy, G. (2004). *Pairs Trading: Quantitative Methods and Analysis*. Wiley.

## Part of the Series

1. [Pairs Trading Fundamentals](../pairs-fundamentals/) — Theory and academic background
2. **Candidate Screening** ← You are here
3. [Cointegration Testing](../pairs-cointegration/) — Statistical validation
4. [Z-Score Signals](../pairs-zscore/) — Entry/exit logic
5. [Backtest Results](../pairs-backtest/) — Does it work? (Spoiler: barely)
6. [Multi-Pair Portfolio](../pairs-multi-pair/) — Diversification across pairs
