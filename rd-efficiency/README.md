# R&D efficiency

Each July, the [backtest](backtest.py) ranks companies by **gross profit divided by R&D expense**, highest first. A high score can reflect a small research budget as well as a large gross profit. The ratio compares figures from the same fiscal year and can't tell us how much profit that year's research generated.

## Selection and weighting

The screen takes the latest eligible fiscal-year record for each stock from each table. Revenue, gross profit and R&D expense must all be positive.

| Filter | Requirement | Source |
|---|---|---|
| R&D expense / revenue | Above 2% and below 30% | `income_statement` |
| Gross profit / revenue | Above 40% | `income_statement` |
| Return on equity | Above 10% | `key_metrics` |
| Market cap | Above the market's local threshold in [`MKTCAP_THRESHOLD_MAP`](../cli_utils.py) | `key_metrics` |

When several listings share a company name, the screen keeps the qualifying listing with the largest market cap. It then selects up to 30 of the highest-scoring stocks and weights them equally. If fewer than 10 qualify, the portfolio holds cash for the year and earns 0%.

## Published run

The posts use the [results](results/) committed on [September 1, 2026](https://github.com/ceta-research/backtests/commit/8eb92d94448ade48d499c7de690a51e351c21d08). The 25 annual periods run from July 2000 to July 2025. Each row's year marks the start of the holding period.

The screen ran on July 1 using fiscal years that ended at least 45 days earlier. Trades used the first available adjusted close starting the next day. The backtest excluded positions with missing entry or exit prices, entry prices below one local quote unit, or gains above 200% before costs. It averaged the remaining returns after size-based trading costs. The 10-stock minimum applied before pricing, so fewer stocks could contribute to the return.

The headline results cover companies listed on each market, including foreign listings. The comparison post also reports seven runs with `--domicile-filter`. The `returns_*_dom.json` files restrict companies by home country. For example, compare [all London listings](results/returns_LSE.json) with [UK companies only](results/returns_LSE_dom.json). Hong Kong counts mainland Chinese companies as local.

Compare returns with the benchmark named in each file. Returns use local prices without currency conversion, so comparing markets in a common currency requires an exchange-rate adjustment. The cost model also applied US dollar thresholds to unconverted market caps. Price indices such as the FTSE 100 exclude dividends, which makes the dividend-adjusted portfolio look better by comparison.

## Running the code today

The current CLI uses [market-specific filing rules](../METHODOLOGY.md#filing-lag) and waits for each listing's first price record. It holds cash if fewer than 10 selected stocks have usable entry prices. It also tries the last traded price when an exit price is missing (`--exit-method ltp`). Passing `--exit-method drop` restores the published exit rule but leaves the newer entry and filing rules in place.
