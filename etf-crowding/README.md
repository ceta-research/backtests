# ETF Anti-Crowding Strategy

Buy quality stocks with the **lowest ETF ownership**. Tests whether under-owned stocks outperform crowded names, based on academic research showing ETF ownership amplifies volatility and reduces price informativeness.

## Signal

1. **ETF crowding score**: Count distinct ETFs holding each stock (from `etf_holder`)
2. **Quality filters** (FY data under lag rule lr-3-listed, see Data Caveat):
   - ROE > 10%
   - P/E between 0 and 40
   - Market cap > exchange-specific threshold
3. **Selection**: Bottom 30 stocks by ETF count among qualifying stocks (equal weight)
4. **Minimum**: Hold cash if fewer than 10 stocks qualify

## Parameters

| Parameter | Value |
|-----------|-------|
| Rebalancing | Annual (July) |
| Period | 2005-2025 |
| Min ETF count | 5 (filter invisible stocks) |
| Max portfolio size | 30 |
| Min portfolio size | 10 (cash otherwise) |
| Transaction costs | Size-tiered (0.1-0.5% one-way) |
| Benchmark | SPY (S&P 500) |

## Data Caveat

The `etf_holder` table contains **current snapshot data only** (no historical holdings). Crowding classifications are applied retrospectively across all backtest periods. This introduces look-ahead bias in the crowding signal. The quality filters (ROE, P/E, market cap) read each fiscal-year row from the day lag rule lr-3-listed makes it readable: its US filing date, or its market's deadline elsewhere, and never before the line's first bar (METHODOLOGY.md, Filing Lag). The committed results predate the rule: they read each row 45 days after its fiscal year end, which can be before it was public.

Results should be interpreted as: "How would a portfolio of currently under-owned quality stocks have performed historically?" This is an empirical study, not a fully point-in-time tradeable strategy.

## Academic References

- Ben-David, Franzoni & Moussawi (2018). "Do ETFs Increase Volatility?" *Journal of Finance*, 73(6), 2471-2535. (+16% volatility per SD of ETF ownership)
- Israeli, Lee & Sridharan (2017). "Is There a Dark Side to Exchange Traded Funds?" *Review of Accounting Studies*, 22(3). (Reduced price informativeness)
- Da & Shive (2018). "Exchange Traded Funds and Asset Return Correlations." *European Financial Review*, 22(6). (Increased pairwise correlations)

## Usage

```bash
# US stocks (NYSE + NASDAQ)
python3 etf-crowding/backtest.py

# India
python3 etf-crowding/backtest.py --preset india

# All exchanges
python3 etf-crowding/backtest.py --global --output results/exchange_comparison.json --verbose

# Without transaction costs
python3 etf-crowding/backtest.py --no-costs
```

## Exchange Coverage

AMEX excluded due to only 2.8% of ETF-held stocks having FY financial data. All other major exchanges included (NYSE, NASDAQ, BSE, NSE, JPX, LSE, XETRA, HKSE, KSC, TAI, TSX, ASX, STO, SIX, SAO, SET, SES, JNB, OSL, SHZ, SHH).

## Files

```
etf-crowding/
├── backtest.py          # Main backtest script
├── README.md            # This file
└── results/             # Generated results (JSON/CSV)
```
