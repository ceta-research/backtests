# Ceta Research Backtests

Reproducible quantitative strategy backtests. Three ways to run: local (DuckDB), cloud Code Execution, or cloud Projects.

## Strategies

| Strategy | Backtest | Screen | Description |
|----------|----------|--------|-------------|
| [QARP](qarp/) | `qarp/backtest.py` | `qarp/screen.py` | Quality at a Reasonable Price. 7-factor signal combining Piotroski F-Score, ROE, D/E, P/E, current ratio, income quality, and market cap. Semi-annual rebalance, 2000-2025. |
| [Piotroski](piotroski/) | `piotroski/backtest.py` | `piotroski/screen.py` | Piotroski F-Score applied to value stocks. Bottom 20% by P/B, 9-signal scoring, annual April rebalance. Three portfolio tracks: Score 8-9, Score 0-2, All Value. 1985-2025. |
| [Low P/E](low-pe/) | `low-pe/backtest.py` | `low-pe/screen.py` | Classic value investing. P/E < 15, ROE > 10%, D/E < 1.0, top 30 by lowest P/E. Quarterly rebalance, 2000-2025. |

## Quick start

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

# 5. Or run on cloud compute (no local dependencies needed)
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

Submit self-contained scripts to run on managed cloud compute. Good for quick analyses.

```python
from cr_client import CetaResearch

cr = CetaResearch()
result = cr.execute_code("print('hello from the cloud')")
print(result["stdout"])
```

### 3. Cloud: Projects API

Upload multi-file projects and run on cloud compute. Good for screens and full backtests with shared modules.

```bash
python3 qarp/screen.py --cloud --preset us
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

The `cr_client.py` client provides five API groups:

| API | Methods | Use case |
|-----|---------|----------|
| **Data Explorer** | `query()`, `query_saved()`, `submit_query()`, `get_query_status()`, `get_query_result()`, `cancel_query()`, `submit_parquet()`, `download_parquet()` | SQL queries against financial data warehouse |
| **Data Catalog** | `list_schemas()`, `list_tables()`, `get_table()`, `batch_columns()`, `search_tables()`, `list_groups()`, `get_llm_context()` | Find schemas, tables, columns and table groups without downloading the whole catalog; compact table schemas for LLM prompts |
| **File store** | `put_object()`, `get_object()`, `list_objects()`, `delete_object()` | Keep named files in your account and share them between runs |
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

### Keep files between runs

Store a file under a name from your laptop or from code that runs on the platform, and
read it anywhere else you use the same account:

```python
from pathlib import Path
from cr_client import CetaResearch, ObjectNotFoundError

cr = CetaResearch()
cr.put_object("signals.csv", "symbol,score\nAAPL,8\n")       # text or bytes
cr.put_object("prices.parquet", Path("prices.parquet"))      # a local file, streamed

try:
    data = cr.get_object("signals.csv")                      # bytes
except ObjectNotFoundError:
    data = None
cr.get_object("prices.parquet", "copy.parquet")              # saved to a local path

store = cr.list_objects()
print([f["name"] for f in store["objects"]], store["usedBytes"], store["limitBytes"])
cr.delete_object("signals.csv")
```

A string is always stored as text. To upload a local file, pass a `Path`. Storing under a
name you already use replaces the file. Names take ASCII letters, digits, spaces, `.`, `-`
and `_`, so there are no folders.

On your laptop the client reads your key from `CR_API_KEY`. In a run that has `CR_API_KEY`
and `CR_BASE_URL` set, `CetaResearch()` needs no arguments. The key must be allowed to write.

### Read a query into an R data frame

The [R helper](examples/query_frame.R) uses the [Python client](cr_client.py)
to download a temporary Parquet file. From the repository root, use a shell
where `python3` has `requests` installed (see [Quick start](#quick-start)).
Export the variables for your account before starting `R --vanilla`.

| Brand | API key | Base URL |
|---|---|---|
| Ceta Research | `CR_API_KEY` | Leave `CR_BASE_URL` unset for the default |
| Trading Studio | `TS_API_KEY` | Set `TS_BASE_URL=https://tradingstudio.finance/api/v1` |

Unset the other brand's variables first. The client prefers each `CR_*` value
over its `TS_*` counterpart. In R, install Arrow once with
`install.packages("arrow", repos = "https://cloud.r-project.org")`.
The query below uses three sample rows so you can check the types and values.

```r
source("examples/query_frame.R")
trades <- query_frame("
  SELECT trade_date, CAST(trade_id AS VARCHAR) AS trade_id, quantity
  FROM (VALUES
    (DATE '2024-02-29', 9007199254740993::BIGINT, NULL::DOUBLE),
    (DATE '2024-03-01', 9007199254740992, 0),
    (NULL, NULL, 12.5)
  ) AS trades(trade_date, trade_id, quantity)
  ORDER BY trade_date NULLS LAST
")
str(trades)
```

`trade_date` is a `Date`, `trade_id` is character and `quantity` is numeric.
SQL `NULL` becomes `NA` of the column's type. Keep the `VARCHAR` cast for large
IDs in your own queries. R doubles would round the first ID to the second one.

If your plan's row cap cuts the result, R returns a partial data frame and
warns that rows are missing. The warning includes the number of rows you
received when the API reports it. Filter the SQL to fit the cap before using
the result for totals. A complete result gives no cap warning.

### Resume a SQL query after a restart

`task_id = client.submit_query(sql)` returns a string as soon as the server accepts
the query. Save it before waiting. Use the same account and API base URL after a
restart. A saved query ID identifies SQL to run with `query_saved()`, while a task
ID identifies a run that's already been submitted.

- `task = client.get_query_status(task_id)` makes one request. Check `task["status"]`
  for progress or `task.get("error")` for a failure.
- `client.get_query_result(task_id)` waits and downloads the result using only GET
  requests. Both submit and result accept `format="json"`, `"csv"` or `"parquet"`.
  The result is a list of row dictionaries for JSON, text for CSV, or bytes for
  Parquet. As with `query()`, pass `strict=True` to reject a truncated result.
- `client.cancel_query(task_id)` returns `None` if the server cancels a queued or
  assigned task. A refusal, including a task that's already executing, raises
  `CetaResearchError`.

`submit_query()` accepts the same execution settings as `query()`. On
`get_query_result()`, `timeout` controls polling, with 30 extra seconds for overhead.
If polling raises `QueryTimeoutError` or the transfer breaks, retry with the same ID while the
result is available. If the task fails, times out on the server or gets cancelled,
the client raises `QueryFailedError`. Calling `submit_query()` again starts a new run.

With `CR_API_KEY` set, run [the example](examples/resume_query.py) in two processes
from the repository root. Choose a new filename for each new query.

```bash
python3 examples/resume_query.py submit query.task
python3 examples/resume_query.py resume query.task
```

The first command saves only the task ID and refuses to overwrite an existing
file. If a submission stops before it writes the ID, check query history for the
task before you submit again.

The second command checks query history for the unique value in the SQL and
credit history for that task's compute charge. It expects
`Executions: 1, compute charges: 1`. The key needs access to both histories for
this check. Downloads can incur separate charges, which the example excludes.

### Save a large Parquet result

Submit once and keep the task ID so you can retry the download in a later session.

```python
from cr_client import CetaResearch

cr = CetaResearch()
task_id = cr.submit_parquet("SELECT * FROM stock_eod WHERE symbol = 'AAPL'")
path = cr.download_parquet(task_id, "aapl.parquet", strict=True)
```

`download_parquet()` waits for the task and writes up to 1 MiB at a time to a temporary
file in the destination directory. Before replacing the destination, it checks the
Parquet markers and footer length against the file size. It also checks the byte
count when storage provides a length. As with `query()`, `strict=True` rejects a
result that hit your plan's row cap.

If the connection drops, the client tries once to continue from the last written byte
when storage supplies a length and a strong ETag. If storage ignores the range
request, the client restarts from byte zero. It rejects a conflicting size or ETag.
If the download fails, the client removes the temporary file and leaves any previous
file in place. Call `download_parquet()` again with the saved task ID to restart the
transfer without running the SQL again.

## Data sources

### Ceta Research (default)

Set `CR_API_KEY` and run. Scripts use the [Ceta Research](https://cetaresearch.com) SQL API out of the box. Backward-compatible with `TS_API_KEY`.

Choose a format with the `format` argument to `query()`.

- **JSON** (default) returns a list of dictionaries, one per row.
- **CSV** returns text.
- **Parquet** returns raw bytes. Use [the file download](#save-a-large-parquet-result) for results that won't fit in memory.

### Swapping providers

Each backtest has a `fetch_data_via_api()` function that loads data into DuckDB tables. Replace that function to use a different source.

### CSV / Parquet (bring your own data)

```python
import duckdb
con = duckdb.connect(":memory:")
con.execute("CREATE TABLE prices_cache AS SELECT * FROM read_csv('my_prices.csv')")
# ... populate remaining tables, then pass `con` to run_backtest()
```

## Common CLI flags

All backtests share these flags (via `cli_utils.py`):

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

```
backtests/
  cr_client.py            # Ceta Research API client (data + code exec + projects)
  ts_client.py            # Backward-compat shim (re-exports CetaResearch as TradingStudio)
  cloud_runner.py         # Cloud execution helper (Projects API wrapper)
  data_utils.py           # Data loading, price lookups, rebalance dates
  metrics.py              # Shared metrics computation (Sharpe, Sortino, Calmar, etc.)
  costs.py                # Transaction cost models (size-tiered, flat)
  cli_utils.py            # Shared CLI args, exchange presets
  requirements.txt        # Every package the scripts import
  METHODOLOGY.md          # Complete backtesting methodology
  qarp/
    backtest.py           # Full QARP backtest (2000-2025)
    screen.py             # Current QARP screen
    generate_charts.py    # Regenerate charts from results
    README.md             # Strategy details
    results/              # Pre-computed results
    charts/               # Generated charts
  piotroski/
    backtest.py           # Full Piotroski backtest (1985-2025)
    screen.py             # Current Piotroski screen
    README.md             # Strategy details
  low-pe/
    backtest.py           # Full Low P/E backtest (2000-2025)
    screen.py             # Current Low P/E screen
    generate_charts.py    # Regenerate charts from results
    README.md             # Strategy details
    results/              # Pre-computed results
    charts/               # Generated charts
  examples/
    code_execution_example.py  # Code Execution API example
    projects_example.py        # Projects API example
```

## Metrics

All backtests compute a comprehensive metrics suite via the shared `metrics.py` module:

**Risk-adjusted:** Sharpe Ratio, Sortino Ratio, Calmar Ratio
**Risk:** Max Drawdown, VaR 95%, CVaR 95%, Annualized Volatility
**Relative:** Information Ratio, Tracking Error, Up/Down Capture, Alpha, Beta
**Return:** CAGR, Total Return, Win Rate

See [METHODOLOGY.md](METHODOLOGY.md#metrics-suite) for all 17 Tier 1 + Tier 2 metrics with formulas.

## License

MIT
