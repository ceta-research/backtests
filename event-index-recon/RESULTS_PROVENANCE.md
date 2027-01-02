# Results provenance: event-index-recon

Read this before quoting a number from `results/`, or running the study over it.

## What the files hold

The run of 15 April 2026 (e86c7a4), restated twice on 29 December 2026:

1. **Exits counted as additions.** That run counted some companies as additions on the day they left the index: a row with the same ticker in `symbol` and `removedTicker`. 14 of 448 S&P 500 additions and 9 of 230 NASDAQ-100 ones are gone.
2. **Events with wrong prices.** 30 more events are gone, 23 of 632 in the S&P 500 and 7 of 384 in the NASDAQ-100. Most carried another company's prices. The README ("Events Left Out for Wrong Prices") names them and has the rules, and `excluded_events` in each `results_*.json` gives the reasons.

| Mean CAR | Run of 15 April | After 1 | Now |
|---|---|---|---|
| S&P 500 additions, T+5 | -0.82% (t -3.49) | -0.84% (t -3.52) | -0.81% (t -3.41) |
| S&P 500 additions, T+21 | -1.49% (t -3.22) | -1.51% (t -3.21) | -1.60% (t -3.48) |
| S&P 500 removals, T+21 | +4.01% (t 1.96) | the same | +3.62% (t 1.71) |
| S&P 500 removals, T+63 | +5.97% (t 2.27) | the same | +4.33% (t 1.61) |
| NASDAQ-100 additions, T+5 | -0.78% (t -2.00) | -0.85% (t -2.10) | -0.67% (t -1.82) |
| NASDAQ-100 removals, T+21 | +4.90% (t 3.11) | the same | +5.02% (t 3.15) |
| NASDAQ-100 removals, T+63 | +6.22% (t 3.05) | the same | +6.29% (t 3.02) |

So the S&P 500 removals and the NASDAQ-100 additions no longer pass the 5% test at any window.

- `event_returns_*.csv`: those rows are gone, and reasons with a comma or a line break are now quoted. Three removals lost the returns they had after their stock stopped trading: HOT, ABMD, and ATVI in the NASDAQ-100. Every other value is as the run wrote it.
- Medians: the run took the upper of the two middle values when a count was even. They're now the average of the two.
- `results_*.json`: the counts, `car_summary` and `car_by_decade` (new) are recomputed from the event files. The portfolio and the annual returns are recomputed from the prices of 29 December 2026, which reproduce the run's own figures to the last digit when no event is left out.
- `index_comparison.json` is superseded. It dates from an earlier run (1e4ae00, 5 April 2026), so its counts and returns differ from the `results_*.json` files: use those.

`scripts/test_index_events.py` recomputes each summary from its event file, and `scripts/test_index_price_faults.py` checks which events are left out.

## Before you replace them with a fresh run

Write the run elsewhere with `--output` first. Read the events it names as left out, then the largest moves among those it kept: a price fault the list doesn't know, or an event whose date the change log has moved, still gets in.

The NASDAQ-100 log has also changed. It now lists NetEase (NTES) as added on 19 December 2022, the day it left, with no removed ticker. `log_events` can't tell that row from a real addition, so a new run counts it as one and loses the removal.
