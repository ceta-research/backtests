# Ceta Research Backtests

Reproducible quantitative strategy backtests. Three ways to run: local (DuckDB), cloud Code Execution, or cloud Projects.

Browse [all 95 topics](#topic-index) or start with one of these examples.

## Example strategies

| Strategy | Backtest | Screen | Description |
|----------|----------|--------|-------------|
| [QARP](qarp/) | `qarp/backtest.py` | `qarp/screen.py` | Quality at a Reasonable Price. 7-factor signal combining Piotroski F-Score, ROE, D/E, P/E, current ratio, income quality, and market cap. Semi-annual rebalance, 2000-2025. |
| [Piotroski](piotroski/) | `piotroski/backtest.py` | `piotroski/screen.py` | Piotroski F-Score applied to value stocks. Bottom 20% by P/B, 9-signal scoring, annual April rebalance. Three portfolio tracks: Score 8-9, Score 0-2, All Value. 1985-2025. |
| [Low P/E](low-pe/) | `low-pe/backtest.py` | `low-pe/screen.py` | Classic value investing. P/E < 15, ROE > 10%, D/E < 1.0, top 30 by lowest P/E. Quarterly rebalance, 2000-2025. |

## Quick start

Use Python 3.12 or later. [requirements.txt](requirements.txt) includes requests for API calls,
DuckDB for local queries and matplotlib for charts. The pairs-cointegration backtest also
uses pandas, SciPy and statsmodels. The capex-efficiency results merger uses pandas.

```bash
# 1. Clone
git clone https://github.com/ceta-research/backtests.git
cd backtests

# 2. Install dependencies
pip install -r requirements.txt

# 3. Set your API key
export CR_API_KEY="your_key_here"

# 4. Run locally (fetches data, caches in DuckDB, runs on your machine)
python3 qarp/backtest.py
python3 low-pe/screen.py
python3 piotroski/backtest.py --verbose

# 5. Or run on cloud compute
python3 qarp/screen.py --cloud --preset us
python3 qarp/backtest.py --cloud --preset us
```

The screens of the three strategies above run on every plan. The backtests, and other
screens that load years of history, read more rows than the Free plan returns, so they need
the Basic plan or higher.

## Three ways to run

### 1. Local mode (default)

Scripts fetch data via the Ceta Research SQL API, cache in a local DuckDB instance, and run the backtest on your machine. Requires the packages in `requirements.txt`.

```bash
export CR_API_KEY="your_key_here"
python3 qarp/backtest.py
```

### 2. Cloud: Code Execution API

Submit self-contained scripts to run on managed cloud compute. Good for screens and quick analyses.

```bash
python3 qarp/screen.py --cloud --preset us
```

Or use the client directly:

```python
from cr_client import CetaResearch

cr = CetaResearch()
result = cr.execute_code("print('hello from the cloud')")
print(result["stdout"])
```

### 3. Cloud: Projects API

Upload multi-file projects and run on cloud compute. Good for full backtests with shared modules.

```bash
python3 qarp/backtest.py --cloud --preset us
```

Or use the Projects API directly:

```python
from cr_client import CetaResearch

cr = CetaResearch()
project = cr.create_project("my-analysis", dependencies=["duckdb", "requests"])
cr.upsert_file(project["id"], "main.py", "print('hello')")
result = cr.run_project(project["id"])
print(result["stdout"])
```

See `examples/` for complete working examples.

## API surface

The `cr_client.py` client provides four API groups:

| API | Methods | Use case |
|-----|---------|----------|
| **Data Explorer** | `query()`, `query_saved()` | SQL queries against financial data warehouse |
| **Data Catalog** | `list_schemas()`, `list_tables()`, `get_table()`, `batch_columns()`, `search_tables()`, `list_groups()`, `get_llm_context()` | Find schemas, tables, columns and table groups without downloading the whole catalog; compact table schemas for LLM prompts |
| **Code Execution** | `execute_code()`, `execute_from_repo()`, `get_execution_status()`, `get_execution_files()`, `cancel_execution()`, `get_execution_limits()` | Run single scripts on cloud compute |
| **Projects** | `create_project()`, `upsert_file()`, `run_project()`, `list_projects()`, `get_run()`, `import_project_from_git()` | Multi-file project management and execution |

`query()` uses your plan's defaults when you omit `timeout`, `memory_mb` and `threads`.
The server stops the query when it reaches the timeout in seconds, rounded up. If you
ask for more time, memory (in MB) or threads than your plan allows, the client prints
a line to stderr and runs the query at your plan's limit. It remembers the limit for
later queries, so make a new client after a plan upgrade. If a query then times out or
runs out of memory, the error names what the client lowered.

`query_saved()` accepts and sends the same three arguments, but the API doesn't apply
them to saved queries yet: those run at your plan's defaults.

When your plan's row cap cuts a result, both print a warning with the row count to
stderr. With `strict=True`, they raise `RowLimitError` instead. Read
`client.last_query_cut` right after the call to see whether the cap cut the result:
`True`, `False`, or `None` when no query has run or the last one didn't complete.
Use one client per thread. The `limit` argument does nothing and will be removed. Use
`LIMIT` in the SQL.

## Data sources

### Ceta Research (default)

Set `CR_API_KEY` and run. Scripts use the [Ceta Research](https://cetaresearch.com) SQL API out of the box. Backward-compatible with `TS_API_KEY`.

The client's `query()` returns a list of dictionaries for JSON (the default), text for CSV
and raw bytes for Parquet. DuckDB can load Parquet directly.

### Swapping providers

In studies such as [QARP](qarp/backtest.py), `fetch_data_via_api()` builds the DuckDB tables
the strategy reads. To switch providers, populate those tables from your own source.

### CSV / Parquet (bring your own data)

```python
import duckdb
con = duckdb.connect(":memory:")
con.execute("CREATE TABLE prices_cache AS SELECT * FROM read_csv('my_prices.csv')")
# ... populate remaining tables, then pass `con` to run_backtest()
```

## Common CLI flags

Many backtests use the options in [cli_utils.py](cli_utils.py). These examples use
QARP and Low P/E. Other scripts can define their own flags.

```bash
# Exchange selection
python3 qarp/backtest.py --exchange BSE,NSE          # Specific exchanges
python3 qarp/backtest.py --preset india               # Exchange preset
python3 qarp/backtest.py --global                     # All exchanges

# Parameters
python3 qarp/backtest.py --frequency quarterly         # Rebalancing frequency
python3 qarp/backtest.py --risk-free-rate 0.0          # Risk-free rate (default: 2%)
python3 low-pe/backtest.py --no-costs                  # Disable transaction costs

# Cloud execution
python3 qarp/backtest.py --cloud                       # Run on cloud compute

# Output
python3 qarp/backtest.py --output results.json --verbose
```

Available presets: `us`, `india`, `china`, `japan`, `korea`, `uk`, `germany`, `france`, `australia`, `canada`, `brazil`, `hongkong`, `taiwan`, `thailand`, `singapore`, and more. See `cli_utils.py` for the full list.

## How it works

1. **Fetch**: Scripts query the Ceta Research SQL API for historical financial data
2. **Cache**: Data is loaded into a local in-memory DuckDB database
3. **Backtest**: Screening and return calculations run entirely on your machine (or cloud with `--cloud`)
4. **Results**: Summary statistics printed to console, optionally saved to JSON

See [METHODOLOGY.md](METHODOLOGY.md) for complete backtesting methodology, metrics definitions, and exchange coverage.

## Project structure

Files vary by topic. The tree shows the shared modules and a typical study.
For example, [ETF overlap](etf-overlap/) has a screen without a backtest,
and [trending value](trending-value/) contains only a backtest.

```
backtests/
  cr_client.py            # Data queries, catalog, code execution and projects
  cloud_runner.py         # Runs supported studies on cloud projects
  data_utils.py           # Prices, rebalance dates, universe rules and data checks
  metrics.py              # Performance and risk calculations
  costs.py                # Transaction costs
  cli_utils.py            # Common flags and exchange presets
  chart_utils.py          # Chart labels, benchmarks and growth axes
  dividend_yield.py       # Dividend yield checks and adjustments
  pairs_universe.py       # Pair selection and exits
  screens.py              # Shared runner for supported screens
  requirements.txt        # Python dependencies
  METHODOLOGY.md          # Backtest assumptions and formulas
  DATA_QUALITY_ISSUES.md  # Known data issues
  examples/               # Code Execution and Projects API examples
  scripts/                # Offline tests and maintenance tools
  nse_arena/              # Intraday NSE strategies
  <topic>/
    README.md             # Study notes, where available
    backtest.py           # Historical simulation
    screen.py             # Screen for qualifying securities
    generate_charts.py    # Draw charts from saved results
    run_all_exchanges.py  # Optional multi-market runner
    results/              # Saved results
    charts/               # Published charts, where tracked
```

## Topic index

The 95 topics include 93 folders with a backtest and 91 with a screen.
Each link opens the folder so you can see which scripts and results it contains.

| Initial | Topic folders |
|---------|---------------|
| 5 | [52-week-high](52-week-high/) · [52-week-low](52-week-low/) |
| A | [altman-z](altman-z/) · [analyst-revision](analyst-revision/) · [asset-growth](asset-growth/) · [asset-light](asset-light/) |
| B | [beat-streaks](beat-streaks/) |
| C | [capex-efficiency](capex-efficiency/) · [cash-conversion](cash-conversion/) · [cyclical-timing](cyclical-timing/) |
| D | [dcf-discount](dcf-discount/) · [dcf-threshold](dcf-threshold/) · [defensive-quality](defensive-quality/) · [deleveraging](deleveraging/) · [dividend-coverage](dividend-coverage/) · [dividend-growth](dividend-growth/) · [dividend-sustainability](dividend-sustainability/) · [dogs-of-dow](dogs-of-dow/) |
| E | [earnings-consistency](earnings-consistency/) · [earnings-surprise](earnings-surprise/) · [earnings-yield](earnings-yield/) · [equity-growth](equity-growth/) · [etf-concentration](etf-concentration/) · [etf-crowding](etf-crowding/) · [etf-overlap](etf-overlap/) · [etf-rebalancing](etf-rebalancing/) · [etf-underowned](etf-underowned/) · [ev-ebitda](ev-ebitda/) · [ev-ebitda-relative](ev-ebitda-relative/) · [event-index-recon](event-index-recon/) |
| F | [fcf-compounders](fcf-compounders/) · [fcf-conversion](fcf-conversion/) · [fcf-growth](fcf-growth/) · [fcf-yield](fcf-yield/) |
| G | [gap-up-scalp](gap-up-scalp/) · [garp](garp/) · [graham-net-net](graham-net-net/) · [graham-number](graham-number/) · [graham-timing](graham-timing/) |
| H | [high-yield](high-yield/) · [high-yield-quality](high-yield-quality/) |
| I | [income-quality](income-quality/) · [industry-leader](industry-leader/) · [interest-coverage](interest-coverage/) |
| L | [low-debt](low-debt/) · [low-pe](low-pe/) · [low-vol-quality](low-vol-quality/) |
| M | [ma-arbitrage](ma-arbitrage/) · [magic-formula](magic-formula/) · [margin-expansion](margin-expansion/) · [market-share](market-share/) |
| N | [net-debt-ebitda](net-debt-ebitda/) |
| O | [ocf-growth](ocf-growth/) · [oversold-quality](oversold-quality/) · [owner-earnings](owner-earnings/) |
| P | [pairs-cointegration](pairs-cointegration/) · [pairs-fundamentals](pairs-fundamentals/) · [pairs-multi-pair](pairs-multi-pair/) · [pairs-screening](pairs-screening/) · [pairs-zscore](pairs-zscore/) · [pe-compression](pe-compression/) · [pe-mean-revert](pe-mean-revert/) · [pead](pead/) · [peg-ratio](peg-ratio/) · [piotroski](piotroski/) · [post-earnings-dip](post-earnings-dip/) · [pre-earnings](pre-earnings/) · [price-momentum](price-momentum/) · [price-to-book](price-to-book/) · [price-to-sales](price-to-sales/) |
| Q | [qarp](qarp/) · [quality-momentum](quality-momentum/) |
| R | [rd-efficiency](rd-efficiency/) · [relative-strength](relative-strength/) · [revenue-accel](revenue-accel/) · [revenue-surprise](revenue-surprise/) · [rising-yield](rising-yield/) · [roe-dupont](roe-dupont/) |
| S | [sector-correlation](sector-correlation/) · [sector-momentum](sector-momentum/) · [sector-pe-compression](sector-pe-compression/) · [sector-rotation](sector-rotation/) · [small-cap](small-cap/) · [small-value](small-value/) · [sp500-survivorship](sp500-survivorship/) · [spinoff](spinoff/) · [stock-split](stock-split/) · [sustained-roic](sustained-roic/) |
| T | [tangible-book](tangible-book/) · [trending-value](trending-value/) |
| U | [upgrade-cluster](upgrade-cluster/) |
| V | [value-momentum](value-momentum/) · [volume-confirmed-momentum](volume-confirmed-momentum/) |
| W | [working-capital](working-capital/) |
| Y | [yield-gap](yield-gap/) |

## Metrics

The shared [metrics.py](metrics.py) module computes the following measures.
Each study chooses which ones to report.

**Risk-adjusted:** Sharpe Ratio, Sortino Ratio, Calmar Ratio
**Risk:** Max Drawdown, VaR 95%, CVaR 95%, Annualized Volatility
**Relative:** Information Ratio, Tracking Error, Up/Down Capture, Alpha, Beta
**Return:** CAGR, Total Return, Win Rate

See [METHODOLOGY.md](METHODOLOGY.md#metrics-suite) for all 17 Tier 1 + Tier 2 metrics with formulas.

## License

MIT
