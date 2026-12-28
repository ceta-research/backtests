# Volume-Confirmed Momentum

A momentum strategy that filters for stocks with strong 12-month price performance *and* rising trading volume. The practitioner idea is that rising volume confirms a trend; see Academic Basis for what the cited paper actually found.

## Strategy

**Signal:** Stocks with positive 11-month price return (skip last month) AND 3-month average daily volume above their 12-month average.

- **Skip-last-month momentum**: Return from T-12 months to T-1 month (avoids short-term reversal)
- **Volume confirmation**: 3M avg volume > 12M avg volume (vol_ratio > 1.0)
- **Quality gate**: Positive net income AND operating cash flow (FY), market cap above exchange threshold

**Portfolio:** Top 30 stocks by momentum score, equal weight. Cash if fewer than 10 qualify.

**Rebalancing:** Semi-annual (January 1, July 1), 2001–2025.

## Academic Basis

Lee, C.M.C. & Swaminathan, B. (2000). *Price Momentum and Trading Volume.* Journal of Finance, 55(5), 2017–2069.

The paper is usually cited in support of volume confirmation, but on the long leg it points the other way: "high (low) volume winners (losers) experience faster reversals," and "among winners, low volume stocks show greater persistence in price momentum." It classes high-volume winners as late-stage momentum. The winners-minus-losers spread is wider among high-volume stocks at intermediate horizons, but that is a long-short result driven partly by the loser leg, and the authors say it "is not because volume 'fuels' price momentum."

This backtest doesn't test the paper. L&S ranked NYSE/AMEX stocks on turnover; this strategy uses a raw 3M/12M volume ratio across NYSE, NASDAQ and AMEX, long-only, held six months. It tests the practitioner rule that grew out of the paper.

## Running the Backtest

```bash
# US stocks (default)
python3 volume-confirmed-momentum/backtest.py

# Single exchange
python3 volume-confirmed-momentum/backtest.py --preset india --verbose

# All exchanges
python3 volume-confirmed-momentum/backtest.py --global --output results/exchange_comparison.json --verbose

# Without transaction costs
python3 volume-confirmed-momentum/backtest.py --no-costs
```

## Live Screen

```bash
# Current qualifying stocks (US)
python3 volume-confirmed-momentum/screen.py

# India
python3 volume-confirmed-momentum/screen.py --preset india

# CSV output
python3 volume-confirmed-momentum/screen.py --preset us --csv
```

## Generate Charts

```bash
cd backtests
python3 volume-confirmed-momentum/generate_charts.py
# Charts saved to: backtests/volume-confirmed-momentum/charts/
# Move to: ts-content-creator/content/_current/momentum-08-volume-confirmed/blogs/{region}/
```

## Signal Parameters

| Parameter | Value | Notes |
|-----------|-------|-------|
| Momentum lookback | 365 days | 12 months |
| Skip period | 30 days | Avoid short-term reversal |
| Volume lookback (3M) | 95 calendar days | ~63 trading days |
| Volume lookback (12M) | 400 calendar days | Full window fetch |
| Min volume days | 60 | Exclude thin-data symbols |
| Volume ratio threshold | > 1.0 | 3M avg must exceed 12M avg |
| Max portfolio size | 30 | Equal weight |
| Min portfolio size | 10 | Hold cash if below |
| Rebalancing | Semi-annual | Jan 1, Jul 1 |
| Transaction costs | Yes | Size-tiered model (costs.py) |
| Filing lag | Lag rule lr-3-listed | Each fiscal-year row is read from the day lag rule lr-3-listed makes it readable: its US filing date, or its market's deadline elsewhere, and never before the line's first bar (METHODOLOGY.md, Filing Lag). The committed results predate the rule and read each row 45 days after its fiscal year end, which can be before it was public. |

## Files

| File | Description |
|------|-------------|
| `backtest.py` | Full historical backtest (2001–2025) |
| `screen.py` | Live stock screen using current TTM data |
| `generate_charts.py` | Chart generation from exchange_comparison.json |
| `results/exchange_comparison.json` | Backtest results (all exchanges) |
| `results/returns_{exchange}.json` | Per-exchange results (generated with --global) |

## Data Source

Financial data: FMP via Ceta Research warehouse.
Price and volume: `stock_eod` table (daily adjClose + volume).
Quality filter: `income_statement` and `cash_flow_statement` FY data.
Market cap: `key_metrics` FY data.

*Full methodology: [backtests/METHODOLOGY.md](../METHODOLOGY.md)*
