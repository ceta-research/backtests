# backtests (ceta-research/backtests)

## Before you change anything

- `results/` and `charts/` are in `.gitignore` but tracked (force-added), and published numbers depend on them. Superseded files are kept on purpose (see a `RESULTS_PROVENANCE.md`). Never `git add -A`, `git clean`, or `git rm --cached` there. Add a results file by path with `git add -f`.
- `cloud_runner` writes the caller's API key into the uploaded `_run.py` or `_run_screen.py` wrapper. `examples/projects_example.py` does the same in its `run.py`, and deletes its project at the end: each run snapshots the project's files, so deleting the file alone leaves the key.

<!-- shared:public-rules v3. Every public repo of ours carries this block word for word; change it in all of them at once, never in one repo alone. -->
## Rules for every change

- Never commit a server address, or anything else that isn't meant to be public.
- Treat the default branch as released code: it can reach users without a further step.
- One copy of everything. Never copy a block of code: reuse it, or move it into a shared helper. Instructions follow the same rule: each rule lives in one file and other files point to it, so nothing can drift apart. Keep files and functions small, and write a code comment only where the code needs one.
<!-- /shared:public-rules -->

## What this is

Ceta Research's reproducible quantitative strategy backtests (MIT). Each topic folder is one strategy study: its `README.md` describes the study, and its tracked `results/` and `charts/` hold the study's numbers and charts. Data comes from the Ceta Research API through `cr_client.py`.

## Layout

- `cr_client.py`: the API client `CetaResearch`, with Data Explorer SQL (`query()`, formats json, csv, parquet), the data catalog (`list_schemas()`, `get_table()`, `search_tables()`, `list_groups()`, `get_llm_context()`), Code Execution (`execute_code()`) and Projects (`create_project()`, `upsert_file()`, `run_project()`). The README's "API surface" table lists the main methods; `cr_client.py` holds the rest and the endpoint paths.
- `pyproject.toml` and `CLIENT.md`: the installable client, `ceta-research-client` (import name `cr_client`), built from the root `cr_client.py` and nothing else. It isn't on PyPI. The version is in `pyproject.toml`, and the changelog and install steps are in `CLIENT.md`: a change to `cr_client.py` that a caller can see adds a changelog line there. `scripts/test_cr_client_package.py` checks the built package.
- `data_utils.py` (300 KB, search it): data loading, prices, rebalance dates and the run window (`RunWindow`), benchmarks, `DEFAULT_EXIT_METHOD`, `LtpExits`, the data checks (`DataChecks`, and `DataChecks.rank_table`, dc-5's point-in-time price table for a topic that ranks on price levels) and the universe rules (`UniverseRules`: ur-1 for defensive-quality, ur-2 for asset-growth, ur-3 for fcf-conversion, ur-4 for 52-week-high, ur-5 for dividend-growth, ur-6 for rising-yield, ur-7 for the next reruns and the pairs-screening screen; each is frozen once its topic's committed results store it, so a new list entry goes in a new version: METHODOLOGY.md, "Universe Rules"), and screen rules sr-1 (`SCREEN_RULES_V1`, pasted through `screen_ordinary_sql`), which seven live screens apply where their backtests have no ordinary-share rule, the shell and P/B-band terms price-to-book's and small-value's screens paste (`screen_not_shell_sql`, `screen_pb_band_sql`; METHODOLOGY.md, "sr-1"), and the lag rules (`LagRule`: lr-1 dates a leg's FY rows with one count, lr-2 each row by its line's exchange, lr-3 takes no US filing date under 7 days after the period end, and lr-3-listed reads no row before its line's first bar; a screen cuts on `avail_epoch` and limits age on `public_epoch`; METHODOLOGY.md, "Filing Lag" and "Listing Date").
- `metrics.py` (`compute_metrics`, stdlib only), `costs.py` (transaction costs), `cli_utils.py` (shared flags, `EXCHANGE_PRESETS`, `save_results`), `cloud_runner.py` (`--cloud` through the Projects API), `chart_utils.py` (chart benchmark helpers, the growth axis, which `period_end_years` and `growth_x` end at a short final year's last period when given the entry, and the partial-year helpers that read a run-window topic's window from its results).
- `dividend_yield.py`: why a fiscal-year vendor `dividendYield` is wrong (`fy_sql`), and the handling of each cause that a yield topic opts into at its rerun (`YieldHandling`; METHODOLOGY.md, "Dividend Yield Handling").
- `pairs_universe.py`: the per-year universe and pair exits of pairs-fundamentals, pairs-zscore and pairs-multi-pair.
- `pairs_screens.py`: those three topics' live screens: a leg's pairs from the backtest's own fetch and `form_pairs` for the screen day's year (`run_day`), with the flags and the day from `screens.setup`. `scripts/test_pairs_screens.py` checks them.
- `screens.py`: the live screens' shared runner: a topic backtest's own fetch and `screen_stocks` on one day before today (`run_day`, over the backtest's rebalance dates whose windows its data checks and lookback compare, or the day alone for a backtest with neither, `window_dates`, and no bar from today, preferring a line traded on the 14 days to the day in the same-security dedup and dropping any pick with no such bar, `traded`, the stand-in for the backtest's entry test, whose bar term is `data_utils.traded_bar_sql` on `SCREEN_TRADED_DAYS`; industry-leader's, price-to-book's, small-value's, 52-week-low's, pead's and etf-concentration's own screens paste the same term through `screen_traded_sql`), the default day (`screen_day`, the latest good day of every leg with a line in profile; a leg with none is left out of the choice, named on stderr, and prints an empty book) and the output (`main`: table, `--csv`, `--json`, `--output`, `--date`, `--global`, `--no-next-day`); `ordinary=True` drops the picks sr-1 calls non-ordinary on the day, without replacing them. Twenty screens run on it: 52-week-high's, deleveraging's, fcf-conversion's, asset-growth's, defensive-quality's, dividend-growth's, rising-yield's, cyclical-timing's, dividend-sustainability's, low-debt's, price-to-sales', dcf-discount's, fcf-yield's, fcf-compounders', revenue-accel's, pe-mean-revert's, cash-conversion's, dogs-of-dow's, graham-number's and graham-net-net's (the one with `ordinary=True`); such a backtest gives `leg_rules(exchanges)`, `GLOBAL_LEGS` and `BACKTEST_START`, which its own run uses too, and a backtest with a signal also gives `select`, which returns the signal and the picks (the `screens.py` docstring lists the rest). high-yield-quality's fetch reads no price, so its screen runs on `live_screen` and `live_main` there, on UTC today, and `scripts/test_screens.py` checks it. `scripts/test_screen_parity.py` checks the twenty against their backtests' own runs.
- `window_backtest.py`: the period loop (`run_periods`) and the leg's run and report (`run_leg`) that the eight run-window topics share; each topic passes its own selector and rules.
- `<topic>/` (95 folders): `backtest.py`, `screen.py`, `generate_charts.py`, `README.md` and `results/`. Only 43 track a `charts/` and 8 have a `run_all_exchanges.py`. Gaps: gap-up-scalp and trending-value hold only `backtest.py`; etf-overlap and pairs-screening have no `backtest.py`; etf-crowding and etf-underowned have no `screen.py`; etf-overlap has no `generate_charts.py`.
- `scripts/`: offline tests, the LTP gate, results scanners, one-off fixers. See `scripts/CLAUDE.md`.
- `nse_arena/`: the intraday NSE strategy package. See `nse_arena/CLAUDE.md`.
- `examples/`: `code_execution_example.py`, `projects_example.py`, `query_frame.py`, `query_frame.R` and `resume_query.py`.
- `METHODOLOGY.md` (190 KB, the canonical methodology) and `DATA_QUALITY_ISSUES.md` (200 KB): grep for the heading and read that section only.
- `DATA_QUALITY_ISSUES.md`'s "Known defects in FMP's data" section, between its `fmp-known-defects` markers, is generated from a register kept outside this repo: don't edit it by hand.
- `RESULTS_PROVENANCE.md` in beat-streaks, event-index-recon, stock-split and upgrade-cluster: read it before quoting a number from that topic's `results/`.

Topic `backtest.py` and `screen.py` add the repo root to `sys.path` themselves. Run them from the root:

```bash
python3 qarp/backtest.py --preset us --verbose    # not run here: needs CR_API_KEY
python3 qarp/screen.py --preset india             # not run here: needs CR_API_KEY
python3 qarp/generate_charts.py                   # offline: reads qarp/results/, writes qarp/charts/ (untracked for qarp)
```

- Local mode is the default: fetch through the API, load into an in-memory DuckDB, compute on this machine.
- 84 of the 93 `backtest.py` and 68 of the 91 `screen.py` take the shared flags from `cli_utils.add_common_args`: `--exchange BSE,NSE`, `--preset <EXCHANGE_PRESETS key>`, `--global`, `--api-key`, `--base-url`, `--output`, `--verbose`, `--risk-free-rate`, `--frequency`, `--no-costs`, `--no-next-day`. The rest define their own flags.
- defensive-quality, cyclical-timing, deleveraging, asset-growth, fcf-conversion, 52-week-high, dividend-growth and rising-yield run on the run window (METHODOLOGY.md, "Run Window"): `cli_utils.add_end_date_arg` adds `--end-date latest|YYYY-MM-DD` (default `latest`) and `--end-year YYYY`. Every other topic ends its grid in a typed year until its code moves to the run window.
- `--exit-method drop|ltp|both` comes from `data_utils.add_exit_method_arg` (78 topics). The CLI default lives only in `data_utils.DEFAULT_EXIT_METHOD` (`ltp`). `run_backtest` signatures still default to `drop`, so a caller passes the resolved method.

## Setup from a fresh clone

```bash
git clone https://github.com/ceta-research/backtests.git
cd backtests
python3.12 -m venv .venv
echo .venv/ >> .git/info/exclude    # local only: scripts/CLAUDE.md, Scanners (gate 6)
.venv/bin/pip install -r requirements.txt 'setuptools>=77.0.3'    # setuptools: the client's package test alone
source .venv/bin/activate    # python3 in these files means the venv's Python; where activation doesn't persist, call .venv/bin/python
export CR_API_KEY=...    # every backtest, screen and nse_arena run needs it; the offline tests don't
```

- No Python version is pinned. Use 3.12 or later: `volume-confirmed-momentum/generate_charts.py` uses 3.12 f-string syntax, and `scripts/verify_floor_guard.py` parses it.
- `requirements.txt` names every package a tracked `.py` imports, except the package test's `setuptools` (`scripts/test_fresh_install.py` checks it). A cloud project that carries the file installs it, and the platform refuses a package off its allowed list, `setuptools` among them.
- Key lookup: `--api-key`, then `CR_API_KEY`, then `TS_API_KEY`. `--base-url`, `CR_BASE_URL` or `TS_BASE_URL` override `cr_client.DEFAULT_BASE_URL`.
- The checkout is about 380 MB: `*/results/` hold 299 MB and `*/charts/` 75 MB.

## Tests and CI gates

`.github/workflows/tests.yml` runs every offline test and the static gates on each pull request, in four parts on GitHub's machines, about 22 minutes, and installs the client on Python 3.10, the oldest it promises. Its check `tests` is green only when all four parts and that install pass. A commit message with a CI skip directive or a merge conflict leaves the check missing: push a new commit. There is no Makefile or pre-commit hook. The same run from the root, with no key and no network:

```bash
.venv/bin/python scripts/run_tests.py                    # every offline test and the static gates, 8 at a time, about 25 minutes
.venv/bin/python scripts/run_tests.py test_costs         # one test, or several, while you work
.venv/bin/python scripts/run_tests.py verify_floor_guard # the static gates over every topic alone
```

One known failure: `scripts/CLAUDE.md`, Scanners (gate 6).

## How changes ship

- A merge to `main` builds and deploys nothing.
- The published posts quote the tracked `results/` and show the tracked `charts/`. Nothing copies them into the posts on merge: `scripts/copy_charts_to_content.py` does it by hand (see `scripts/CLAUDE.md`).

## Gotchas

- A run overwrites the tracked results or chart files it writes. Check `git status` after every run. A script with no parser, such as most `generate_charts.py` and `capex-efficiency/merge_results.py`, runs even when given `--help`.
- A run-window topic's default run (`--end-date latest`), written over its `results/`, replaces the published window. `--end-year 2025` is the window of the committed files of defensive-quality, cyclical-timing and deleveraging, and their READMEs' results-writing commands carry it; the figures come out new, since those files predate lag rule lr-2. asset-growth's, fcf-conversion's and 52-week-high's READMEs say which run their committed files come from. For a rerun with new figures, see the topic's README and `scripts/CLAUDE.md` (`data_end.py`).
- `--output` resolves against the current directory. Topic docstrings show `python3 <topic>/backtest.py ... --output results/<file>`, which from the root writes to an untracked root `results/`, while `generate_charts.py` reads `<topic>/results/`. Pass `--output <topic>/results/<file>`.
- `README.md` is stale in places: its strategy table and tree list 3 of the 95 topics, and the tree lists `ts_client.py` (gone).
- `--cloud` is not on every script. A screen that has it runs through `cloud_runner.run_screen_cloud`, which uploads the screen and every root module it imports. A new screen calls `cloud_runner.run_this_screen`, which also shows a failed run and exits 1. `run_backtest_cloud` uploads topic files only for the four topics in `cloud_runner.STRATEGY_FILES` (qarp, piotroski, low-pe, asset-growth). No other `backtest.py --cloud` can run.
- Gate 1 of `scripts/verify_floor_guard.py` compiles every `.py` at the root and one folder down, which catches a syntax error and nothing else.
- `cr_client` sends its Code Execution and Projects writes through the `_*_with_csrf` helpers, which fetch a token from `GET /auth/csrf-token`. A new write call to those APIs uses the same helpers. The API checks CSRF only for browser sessions, never for an API key, so a call without those helpers works too.
- `cr_client` checks a query, then its file, often in the first 10 seconds (`QUICK_CHECKS`), then every 5 s. It goes back to every 5 s once the key has used `QUICK_SHARE` of its average minute (`X-RateLimit-Limit` / 60), or is on the way to using up its hour, by the API's `X-RateLimit-*` headers, which count every client on the key. Keep the quick checks in `_answers`: in the callers' retry loops they use up the attempts a slow file needs. `scripts/test_cr_client_waits.py` holds the pace and the rate limit.
- Ceta Research (`CR_*`, `CetaResearch`) is the primary name. `TS_*` names and the `ts-backtests-<topic>` cloud project names are Trading Studio backward-compat leftovers.
- Data checks (`data_utils.DataChecks`) are on only in the topics `DATA_CHECKS_TOPICS` lists in gate 15 of `scripts/verify_floor_guard.py`, which fails a use anywhere else. Each topic's `DATA_CHECKS` constant names its version.
