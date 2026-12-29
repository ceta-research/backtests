# Graham figure check

Both Graham screens now leave out a line before ISIN deduplication if either implied total exceeds 3.0 times the statement bound, allowing for rounding. A line with no usable comparison stays. The results count both outcomes among lines priced below their figure on each entry date, including cash periods and zero counts.

## Files changed

- `data_utils.py` loads one basis row per FY key, rejects cut or empty results, and shares the SQL, counts and results block.
- `graham-net-net/backtest.py` checks NCAV against current assets, breaks filing ties by currency and reports both counts.
- `graham-number/backtest.py` checks the Graham Number against net income and equity and reports both counts.
- `graham-net-net/screen.py` describes and prints the rule for NCAV per share.
- `graham-number/screen.py` describes and prints the rule for the Graham Number.
- `screens.py` explains when the two screens exclude a line and when they keep it unchecked.
- `scripts/campaign_fixture.py` supplies matching statements and year-end closes for Graham tests and runs the real loader for tests that build local caches.
- `scripts/test_gnn_currency.py` uses that basis in the local currency cases and both full fetches.
- `scripts/test_gn_selection.py` uses it in the filing, currency and full-fetch cases.
- `scripts/test_gnn_latest_filing.py` supplies the basis for every filing so the same age, lag and size cases decide the book.
- `scripts/test_domicile_dedup.py` gives each Graham topic its own warehouse copy so the listing, twin and top-30 cases keep their original rankings.
- `scripts/test_screen_parity.py` builds the statements after adding lines, raising figures and shifting FY dates, then validates the new JSON block before the historical comparison.
- `scripts/test_lag_topics.py` gives both topics statement amounts and shares consistent with the seeded figures and prices, using the fixture’s existing `held` helper to vary market caps by period so readable probes still change the book.
- `answer.md` records the changes and verification.

## Fixtures and mutants

The shared fixture derives shares from market cap and the year-end close, accounting for sub-unit quotes. It preserves existing closes and fills missing bars at 50 major units. The shared 1e12 shares still apply outside the Graham copies. The parity comparison requires a 3.0 multiple and zero totals and counts on every entry date of its clean fixture before removing `figure_check`. All previous book, ratio and currency expectations remain in place.

Only the “screen filter after the dedup” anchors in `test_gnn_currency.py` and `test_gn_selection.py` changed. Each now matches the combined condition and leaves `NOT ruled_out` before deduplication. Only the price test moves after it, so the wrong twin still takes the slot and the same book assertion catches the mutant.

## Scope

I followed the later instruction to leave the standalone methodology, data-quality document and READMEs for separate work. The rule descriptions are in the code and screen output. The committed specification, lag fixture generator, floor guard, results, charts and exchange runners are unchanged.

## Tests

Using the supplied virtual environment, all ten requested tests passed in 280.2 seconds on the final run. All four parts of `test_lag_topics` passed in 517.2 seconds. Both commands exited 0. I also reran the two Graham lag cases and their four mutants after the final SQL edits. They passed. No requested test was skipped. I used offline fixtures only and ran no live backtest.

```sh
python scripts/run_tests.py test_figure_check test_gnn_currency test_gn_selection test_gnn_latest_filing test_domicile_dedup test_screen_parity test_first_bar_rule test_lag_rule test_floor_guard test_duckdb_threads
python scripts/run_tests.py test_lag_topics
```
