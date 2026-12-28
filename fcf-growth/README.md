# Free Cash Flow Growth Strategy

Annual rebalancing backtest using YoY FCF growth as the primary signal.

## Strategy

**Signal:** Companies with:
- FCF growth YoY > 15% (free cash flow = operating cash flow - capital expenditures)
- OCF growth YoY > 0% (operating cash flow also growing — guards against capex-cut manipulation)
- ROE > 10%
- Debt-to-equity < 1.5
- Market cap > local threshold (per-exchange, ~$200-500M USD-equivalent)

**Selection:** Top 30 by FCF growth, equal weight. Cash if fewer than 10 qualify.

**Rebalancing:** Annual (July), when most December year ends are public.

**Costs:** Size-tiered transaction cost model (costs.py).

## Academic Basis

Sloan (1996) documented the accrual anomaly: companies with earnings backed by cash flow outperform those with earnings driven by accruals. The market systematically overprices accrual-heavy earnings and underprices cash-backed earnings.

FCF growth is a quality signal — companies growing real cash generation tend to compound value. The OCF confirmation filter separates genuine operational improvement from capex-cut engineering.

## Usage

```bash
# US stocks (NYSE + NASDAQ + AMEX)
python3 fcf-growth/backtest.py

# India
python3 fcf-growth/backtest.py --preset india --verbose

# All exchanges
python3 fcf-growth/backtest.py --global --output results/exchange_comparison.json --verbose

# Current screen (live data)
python3 fcf-growth/screen.py --preset us

# Without transaction costs
python3 fcf-growth/backtest.py --no-costs
```

## Files

| File | Description |
|------|-------------|
| `backtest.py` | Full historical backtest (2000-2025) |
| `screen.py` | Current stock screen using latest data |
| `generate_charts.py` | Generate charts from results |
| `results/exchange_comparison.json` | Multi-exchange backtest results |

## Key Parameters

| Parameter | Value |
|-----------|-------|
| FCF growth threshold | > 15% YoY |
| OCF growth threshold | > 0% YoY |
| ROE minimum | > 10% |
| D/E maximum | < 1.5 |
| Portfolio size | Top 30, equal weight |
| Min to invest | 10 stocks |
| Rebalance | Annual (July) |
| Data lag | Each fiscal-year row is read from the day lag rule lr-3-listed makes it readable: its US filing date, or its market's deadline elsewhere, and never before the line's first bar (METHODOLOGY.md, Filing Lag). The committed results predate the rule and read each row 45 days after its fiscal year end, which can be before it was public. The year before is the company's own latest row ending 300 to 430 days before the current one, in the same reporting currency. A company with none isn't used, and the results count it in `prior_year_guard` (METHODOLOGY.md, The year before, in one currency); the committed results predate that test. `screen.py` pairs its two years the same way. A current year made public 400 or more days before the rebalance isn't used, so a company that stopped filing drops out |

## Excluded Exchanges

- **ASX** (Australia): adjClose split data artifacts
- **SAO** (Brazil): adjClose data artifacts

## References

- Sloan, R. (1996). "Do Stock Prices Fully Reflect Information in Accruals and Cash Flows About Future Earnings?" *The Accounting Review*, 71(3), 289-315.
- Gray, W. & Vogel, J. (2016). *Quantitative Value.* Wiley.
