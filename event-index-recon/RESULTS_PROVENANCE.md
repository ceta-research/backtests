# Results provenance: event-index-recon

Read this before quoting a number from `results/`, or running the study over it.

## What the files hold

The run of 15 April 2026 (e86c7a4), restated on 29 December 2026. That run counted some companies as additions on the day they left the index: a row with the same ticker in `symbol` and `removedTicker`. The restatement takes those events out, 14 of 448 S&P 500 additions and 9 of 230 NASDAQ-100 ones, and recomputes the summaries.

| Mean CAR of additions | S&P 500 before | S&P 500 now | NASDAQ-100 before | NASDAQ-100 now |
|---|---|---|---|---|
| T+1 | -0.17% | -0.15% | -0.25% | -0.29% |
| T+5 | -0.82% (t -3.49) | -0.84% (t -3.52) | -0.78% (t -2.00) | -0.85% (t -2.10) |
| T+21 | -1.49% (t -3.22) | -1.51% (t -3.21) | +0.04% | -0.10% |
| T+63 | -1.37% | -1.27% | -1.40% | -1.64% |

- `event_returns_*.csv`: those rows are gone, and reasons with a comma or a line break are now quoted. Every other value is as the run wrote it.
- Medians: the run took the upper of the two middle values when a count was even. They're now the average of the two. The largest move in a summary by category is the NASDAQ-100 removals' at T+21, from +2.61% to +2.50%.
- `results_*.json`: `n_events`, `n_additions` and the `addition` and `all` parts of `car_summary` are recomputed from the event files. `car_by_decade` is new: the same summary for each decade. Medians aside, the removals, the portfolio and the annual returns are as the run wrote them.
- `index_comparison.json` is superseded. It dates from an earlier run (1e4ae00, 5 April 2026), so its counts and returns differ from the `results_*.json` files: use those.

`scripts/test_index_events.py` recomputes each summary from its event file.

## Don't replace them with a fresh run yet

A run on 29 December 2026 brought in removals with faulty prices. Sovereign Bancorp (SOV, 29 January 2009) gains 735% in one day, which puts the S&P 500 removals' T+1 mean at +3.91% instead of +0.08%. Write a new run elsewhere with `--output` and check its largest events first.

The NASDAQ-100 log has also changed. It now lists NetEase (NTES) as added on 19 December 2022, the day it left, with no removed ticker. `log_events` can't tell that row from a real addition, so a new run counts it as one and loses the removal.

The files already hold four faulty prices, all removals: NCR (28 September 2007) and BBBY (25 July 2017) in the S&P 500, BBBY (9 December 2016) and AZN (20 January 2026, T+5 alone) in the NASDAQ-100.
