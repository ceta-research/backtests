# High Yield + Quality

Dividend yield screen with quality filters. Combines a high yield (4% to 15%) with checks on profitability, free cash flow, leverage and payout sustainability to avoid yield traps.

## Strategy

**Signal:** Stocks with a dividend yield from 4% to 15% that pass these filters:
- Return on Equity > 8% (profitability)
- Free cash flow > 0 (cash generation)
- Debt/Equity from 0 to under 2.0 (leverage)
- Dividend Payout Ratio above 0 and under 80% (sustainability)
- Market cap above the exchange's floor (`cli_utils.get_mktcap_threshold`)

**Selection:** Top 30 by dividend yield (descending), equal weight.

**Rebalancing:** Annual, each January.

**Filing lag:** each fiscal-year row is read from the day lag rule lr-3-listed makes it readable: its US filing date, or its market's deadline elsewhere, and never before the line's first bar (METHODOLOGY.md, Filing Lag). The committed results predate the rule and read each row 45 days after its fiscal year end, which can be before it was public.

**Min stocks:** 10 (holds cash if fewer qualify).

## Academic basis

- Arnott, Hsu & Moore (2005): Dividend-weighted portfolios outperform cap-weighted by ~2-3% annually
- Piotroski (2000): Financial health metrics separate winners from losers among cheap stocks
- Fama & French (2001): Dividend payers are increasingly a select group; quality varies widely within payers

## Usage

```bash
# Backtest US stocks
python3 high-yield-quality/backtest.py

# Backtest with specific exchange
python3 high-yield-quality/backtest.py --preset india
python3 high-yield-quality/backtest.py --exchange XETRA

# Save results
python3 high-yield-quality/backtest.py --output results/us.json --verbose

# Today's picks: the backtest's own fetch and screen on today's date
python3 high-yield-quality/screen.py
python3 high-yield-quality/screen.py --preset india
```

## Data sources

- `financial_ratios` (FY): dividendYield, dividendPayoutRatio, debtToEquityRatio
- `key_metrics` (FY): marketCap, returnOnEquity
- `cash_flow_statement` (FY): freeCashFlow
- `stock_eod`: adjClose prices at rebalance dates
- `profile`: exchange membership

## Known limits

- The universe is every `profile` line on the exchange, with no listing rules and no dedup. A line that no longer trades, a preferred share or a note can pass the screen, and one company can pass on two lines.
- The size floor compares the FY row's market cap, in the company's reporting currency, with a threshold in the listing currency.
- `screen.py` has both limits, since it runs the backtest's own fetch and screen. Its `MCap (B)` column is that reporting-currency cap.

## Files

| File | Purpose |
|------|---------|
| `backtest.py` | Full historical backtest (2000-2025) |
| `screen.py` | The 30 names a rebalance today would pick, from the backtest's own fetch and screen, before its entry test and cash rule |
| `results/` | Computed backtest results (JSON per exchange) |
