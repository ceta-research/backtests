# S&P 500 survivorship bias

This study applies the same quarterly low P/E screen to two universes. One holds membership fixed at the latest available snapshot. The other reconstructs membership at each selection date, so companies that left the index can still qualify during earlier quarters.

**The saved results and charts are superseded.** The earlier code included current members before their recorded admission and missed some former members. It also read financial statements 45 days after year end, sometimes before filing. The files in `results/` and `charts/` come from that earlier method. A new performance estimate awaits a verified rerun. The gap for a particular portfolio depends on the screen, dates and coverage.

## Membership

The backtest freezes the newest dated batch in `sp500_constituent_history` and checks it against its predecessor and the change log. The output's `membership` block records the fetch time in UTC epoch seconds, the symbol count and how often the raw calendar dates disagreed with the date epochs. A snapshot can lag the market.

The historical universe uses the vendor's `dateAdded` in `historical_sp500_constituent`. A removal takes effect on that date. A genuine same-day add wins, while a row that repeats its removed ticker in the add field records only a removal. The code uses raw date text because epochs can wrap before 1970 or lose digits. A vendor change date can differ from the index's effective date.

A snapshot's first-add date can establish an initial spell. A later revision can't reopen a closed spell. When the first known event is a removal and there's no earlier start, the study infers membership before the removal. Each quarter reports how many such symbols it includes under `pit_inferred`. The start dates of those spells remain uncertain.

Symbols are vendor labels. The history preserves concurrent share classes, including [Alphabet's two lines](https://press.spglobal.com/2014-03-11-S-P-Dow-Jones-Indices-Announces-Changes-in-Treatment-of-Multiple-Share-Classes-in-U-S-Indices-and-Revises-Previously-Announced-Treatment-of-Google-Stock-Split). It labels the earlier Class A history GOOGL even though that class [traded as GOOG until April 2014](https://www.sec.gov/Archives/edgar/data/1652044/000130817925000513/goog012714-ars.pdf#page=32).

For Fiserv the code follows the company's [2023](https://investors.fiserv.com/news-releases/news-release-details/fiserv-completes-listing-transfer-new-york-stock-exchange) and [2025](https://investors.fiserv.com/static-files/8398ca9a-e313-4fc2-8590-a98da642999e#page=40) ticker changes. [Paramount Global's merger](https://www.sec.gov/Archives/edgar/data/813828/000119312525175027/d52142d8k.htm) created a different parent. The code waits for an observed PSKY index membership record and rejects selections in the intervening gap. For a one-for-one ticker switch bounded only by successive snapshots with the same company identifier, the code likewise stops if a selection falls between those observations.

## Selection and returns

1. Select on January 1, April 1, July 1 and October 1. The grid runs from January 2000 to October 2025, so the final year contributes three holding periods.
2. Use the latest readable fiscal year in `financial_ratios` and require `0 < P/E < 15`. Market cap for cost tiers comes separately from `key_metrics`. [Filing lag rule lr-3-listed](../METHODOLOGY.md#filing-lag) dates both inputs by US filing dates or local reporting deadlines and waits until the line's first dated bar in `stock_eod`. Both screens skip rows from unsupported exchanges and count them under `lag_rule.counts.unread`.
3. Require a finite positive adjusted close in `stock_eod` by that fiscal year end. This guards against a later first price being applied to earlier earnings. A price under the same ticker can't establish that the issuer owned both the earnings and the traded security.
4. Sort by unrounded P/E, then ticker. Keep the first eligible line per company before taking up to 100. Both screens use the latest nonzero numeric CIK observed by selection during that membership spell. A profile CIK can fill a gap unless a later admission or a conflicting observation makes it unreliable. Any remaining unknowns stay separate by symbol. A profile alone can't establish historical ownership.
5. Equal-weight the contributors, net of size-tiered costs, and compare with SPY. Execution looks for the first available close from the next calendar day through ten days later. The same selection date applies even when the first trade comes later.

The JSON retains `biased` for the fixed snapshot and `unbiased` for the historical estimate. Each quarterly book records the screen size, usable entries, unusable entries, missing exits, rejected returns and ordered holdings. Only the holdings contribute to the mean. Their net returns are fractions. The quarterly summary gives percentages. The legacy `survivorship_victims_per_period` field counts companies selected only by the historical screen. A selection alone establishes neither a trade nor a loss.

The default `ltp` exit method tries the last traded price when an exit is missing. A fill can still fail the return filter. `drop` excludes missing exits and `both` keeps the drop results as primary with separate last-price books and audits.

## Usage

Run the offline checks from the repository root with `python3 scripts/test_sp500_survivorship.py`.

The backtest needs a [Ceta Research](https://cetaresearch.com) API key in `CR_API_KEY`. Save an independent comparison with the following command.

```bash
python3 sp500-survivorship/backtest.py --exit-method both --output /tmp/sp500-comparison.json
```

Use `--verbose` for period details or `--no-costs` for gross returns. `screen.py` is a separate live screen using trailing data. `generate_charts.py` reads the saved `results/summary.json` in this folder.
