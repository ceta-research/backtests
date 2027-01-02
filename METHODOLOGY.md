# Backtesting Methodology

This document describes the complete methodology used for all strategy backtests in this repository. Every backtest follows the same framework to ensure consistency, reproducibility, and comparability across strategies.

## Table of Contents

1. [Overview](#overview)
2. [Universe Construction](#universe-construction)
3. [Rebalancing Frequencies](#rebalancing-frequencies)
4. [Portfolio Construction](#portfolio-construction)
5. [Transaction Costs](#transaction-costs)
6. [Benchmarks](#benchmarks)
7. [Metrics Suite](#metrics-suite)
8. [Exchange Data Coverage](#exchange-data-coverage)
9. [Output Artifacts](#output-artifacts)
10. [Risk-Free Rate](#risk-free-rate)
11. [Limitations](#limitations)
12. [Reproducibility](#reproducibility)
13. [References](#references)

---

## Overview

All backtests in this repo share a common structure:

1. **Fetch** historical financial data via the [Ceta Research](https://cetaresearch.com) SQL API
2. **Cache** data locally in an in-memory DuckDB database
3. **Screen** stocks at each rebalance date using the strategy's signal
4. **Rebalance** the portfolio (buy/sell to target weights)
5. **Calculate** returns accounting for transaction costs
6. **Aggregate** to annual/cumulative metrics
7. **Compare** to benchmark(s)

**Determinism:** Same data + same parameters = same results. That has held since 2026-10-10, not before; see [Reproducibility](#reproducibility). All code is open source. Any user with a Ceta Research API key can reproduce our findings.

**Data source:** Financial Modeling Prep (FMP) data warehouse, accessed via Ceta Research's SQL API:
- Income statements, balance sheets, cash flow statements (1985-present, varies by exchange)
- Financial ratios (P/E, P/B, ROE, D/E, current ratio, etc.)
- Daily EOD prices (adjusted for splits and dividends)
- Company profiles (sector, industry, exchange, market cap)
- Piotroski F-Scores (pre-computed 9-signal quality scores)

---

## Universe Construction

### Security Selection

Securities are sourced from the `profile` table, which contains approximately 71,000 publicly traded stocks across 72 global exchanges.

**Exchange filtering:**
- Each strategy specifies target exchanges (e.g., NYSE+NASDAQ+AMEX for US-focused strategies)
- See [Exchange Data Coverage](#exchange-data-coverage) below for complete exchange list and data quality

**Listing rules (topics rerun with last-traded-price exits):**
- XETRA legs hold Germany-domiciled companies only, and SIX legs Switzerland-domiciled companies only.
- LSE legs hold lines quoted in pence (GBp) only. That drops the `0XXX.L` lines of foreign companies (carried in their home currency) and USD or EUR depositary receipts, and keeps LSE-primary companies registered abroad that quote in pence, such as Experian, Coca-Cola HBC and Wizz Air.
- On every leg, a security listed under more than one ticker (same ISIN) is held once: the line buyable at entry wins, then a line still marked as actively trading, then the line quoted in the market's own currency (CAD over USD on TSX, HKD over CNY on HKSE), then the alphabetically first symbol. This happens before the top-N cut, so the freed slot goes to the next-ranked name. Share classes, preference shares, Thai `-R` lines and mutual-fund share classes have their own ISINs and stay (defensive-quality, asset-growth, fcf-conversion and 52-week-high remove preference shares and funds first, and asset-growth, fcf-conversion and 52-week-high hold one line per company on SAO: [Universe Rules](#universe-rules)), so one company can still hold two or more slots (in the data-checks topics, check N keys a Thai `-R` line to its ordinary line, so the two hold one slot; see [Data Checks](#data-checks)). The three pairs topics go further and keep one line per company as well (see [Pairs Universe](#pairs-universe-rerun-topics)).
- Why: foreign companies' secondary listings, mostly US large caps, made up 74-78% of XETRA "Germany" holdings on average, and at least half in every invested year. SIX books were 22-34% foreign on average, and LSE books 51-81% foreign lines on average from 2018. Those returns belonged to the listing venue, not to German, Swiss or UK companies. Stockholm is left as listed: its books are almost entirely domestic, and a country filter would drop ABB, AstraZeneca and Nokia.
- Three rerun waves apply these rules. The first is cyclical-timing, asset-growth, fcf-conversion, cash-conversion and graham-net-net. The second is deleveraging, fcf-compounders, fcf-yield, revenue-accel, dividend-sustainability, price-to-sales, dogs-of-dow, low-debt, dividend-growth, pe-mean-revert, rising-yield and graham-number. The third is 52-week-high, dcf-discount, defensive-quality, pairs-fundamentals, pairs-zscore and pairs-multi-pair. Those twenty-three topics' results carry `listing_filter` and `isin_dedup` keys (the pairs topics also `company_dedup`), except pairs-multi-pair's `diversification_analysis.json`, a summary table of its US run that carries none of these keys or `exit_method`. Any other results file without them predates the rules, or is one of the 13 Norway legs rerun on their topics' own code in October 2026 (see [Survivorship Bias](#survivorship-bias), Which results use it). Topics outside the three waves haven't been changed: their XETRA, SIX and LSE legs still hold every listed line. Caveats in DATA_QUALITY_ISSUES.md (Exchange-listed universes are not domicile universes).

**Market capitalization filter:**
- Strategy-specific minimum, typically $100M - $1B
- Prevents micro-cap illiquidity and data quality issues
- At each rebalance, 19 of the 23 rerun topics test the market cap on the latest eligible fiscal-year `key_metrics` row. The three pairs topics have separate universe rules. See [Filing and Selection Rules](#filing-and-selection-rules-rerun-topics) for dogs-of-dow.
- The floor uses the exchange's major currency (GBP on the LSE). Asset-growth uses half the standard amount in `cli_utils.get_mktcap_threshold`. Graham-net-net has its own table. When a leg spans exchanges, the smallest threshold supplies both the amount and the currency, with ties settled by exchange code. The fallback floor is in USD.
- New runs convert that floor to the row's `reportedCurrency` before comparing. For example, with 8 HKD per USD, a USD filer on HKSE must clear USD 250 million to clear HKD 2 billion. For each currency, use the latest positive, finite `USDxxx` close in the seven calendar days **before** the rebalance, with USD at 1. Matching currencies need no rate. A missing currency or missing rate leaves the line out.
- Only the size comparison changes. Ranking and ratios still use the filing amount. In check M's event record, the original and checked caps stay in reporting units and the floor stays in exchange units. The committed books predate this change. [Data quality issues](DATA_QUALITY_ISSUES.md) gives the measured effect of comparing the raw amounts.

### Data Quality Requirements

To be included in a backtest at a given rebalance date, a stock must have:

1. **Financial statements** for the screening period (varies by strategy):
   - **Income statement** (period=FY) - required for profitability metrics (ROE, net income, revenue, gross profit)
   - **Balance sheet** (period=FY) - required for leverage/liquidity metrics (D/E, current ratio, total assets)
   - **Cash flow statement** (period=FY) - required if strategy uses Piotroski scoring or income quality (OCF/NI) metrics
   - **Minimum:** 2 consecutive years of fiscal year statements (current year + prior year for year-over-year comparisons)

2. **Price data** for return calculation:
   - Daily closing prices from `stock_eod`
   - FMP supplies `adjClose` adjusted for splits and dividends.
   - Must have a price in a 10-day forward window from each rebalance date (15 days for exits in pairs-fundamentals), taking the first available price. Under the default next-day execution the window starts the day after the rebalance date. The exit price at the end of the period uses the same window. A held name with no price in it exits at its last traded price under the default `--exit-method ltp`, and is dropped from the period under `--exit-method drop`, the rule results produced before a topic's rerun used, and the 13 Norway legs rerun in drop mode (see [Survivorship Bias](#survivorship-bias)).

3. **Price sanity filters** (applied per holding, per period, in the periodic-rebalance portfolio topics; pairs topics and event studies use their own rules):
   - **Minimum entry price** (`min_entry_price`, 1.0 in most topics, 0.50 in a few; qarp, low-pe and the topics that don't use `filter_returns` apply none). It's compared to `adjClose` in the exchange's own price units, sub-units included: most LSE lines quote in pence (GBp), JNB in cents (ZAc), TLV in agorot. It's meant as a guard against zero, near-zero and broken prices, not a US$1 rule. Company size is handled by the market-cap filter above, and price spikes by the oscillation filter ([Price Data Quality](#price-data-quality-fmp-eod-anomalies)) and the return cap below (in the data-checks topics, by the [data checks](#data-checks)). A US$1-equivalent floor was rejected because it would remove large caps in years when their shares traded below US$1, which ICBC, PetroChina and Lloyds all have. One side effect in early years: `adjClose` is back-adjusted for later splits and dividends. On 2003-01-02 the dividend part alone puts the median NYSE and NASDAQ name at 0.52-0.56x its split-adjusted close, and names that split heavily afterwards sit far lower (AAPL 0.22, NVDA 0.09, AMZN 0.98), so a 1.0 floor drops them from early rebalances. Whether a name clears the floor then depends on splits after the rebalance date, which is a look-ahead element.

     The 1.0 floor rarely excludes shares quoted in pence, yen or won. In [revenue-accel's screen before the rerun](https://github.com/ceta-research/backtests/blob/fa729b76feb806c9ed9c23a1d22df84d47fc5679/DATA_QUALITY_ISSUES.md#L1276-L1283), entry `adjClose` was below 1.0 for 118 of 331 screened slots in Singapore (SES, 35.6%) and 58 of 694 in Hong Kong (HKSE, 8.4%). We didn't measure how many traded below 1.0 at the time and how many fell below it only after later adjustments.

     The floor also affects the [cash rule](#position-limits). In the [Singapore rerun](revenue-accel/results/returns_SES.json), revenue-accel held cash in 19 of 25 years. In six years fewer than ten stocks passed the screen. In the other 13, fewer than ten had a usable entry price. Missing prices also count against that minimum, so the results don't tell us how many years the floor alone kept the portfolio in cash.

   - **Maximum single return** (`max_single_return`, 200% per rebalance period in most topics, 300% in small-cap, small-value and trending-value; qarp, low-pe and sector-correlation apply none). A holding whose period return exceeds it is dropped as a likely price artifact. It's upside-only: large losses are kept. The data-checks topics apply no cap: they check the prices and market caps a return is built from and keep every return ([Data Checks](#data-checks)). The other topics keep the cap until their own rerun.

**Survivorship bias:** Not removed. The data holds almost no company that stopped trading before 2015 (US) or 2020 (other markets), so every result for 2000-2014 in the US, and for 2000-2019 elsewhere, is measured on companies that survived at least to 2015 or 2020. The counts are under [Limitations: Survivorship Bias](#survivorship-bias). Companies that were acquired or went bankrupt after those dates are in the data (how completely isn't established), and in most topics such a company can be *selected* at any rebalance date before it stopped trading. dcf-discount, defensive-quality and the three pairs topics (pairs-zscore, pairs-multi-pair, pairs-fundamentals) used to build their universe from currently active listings (`isActivelyTrading = true`), so delisted names couldn't be selected in any year. Their October 2026 reruns don't use that filter. The pairs topics now rebuild their candidates each year from the lines listed and traded in the formation year, which removes the size look-ahead of ranking on today's market cap; survivorship is reduced, not fixed. On the exit side, a holding with no price in the 10-day window after the exit date exits at its last traded price on or before the exit date (`--exit-method ltp`, the default), so a company that traded down before delisting counts its loss and an acquired one counts its last price. Because of the gap in the data, that rule can only capture a company that stopped trading from about 2015 in the US and 2020 elsewhere. Under the older rule (`--exit-method drop`) such a holding was dropped from the period, so the period return averaged the names that still traded. A holding with no bar between its entry and the exit date is dropped either way. The three pairs topics instead close a pair at the last bar both legs traded, so a pair whose leg stopped trading closes there; the same gap in the data limits that to companies that stopped trading from about 2015 in the US and 2020 elsewhere. Committed results produced before a topic's rerun used the drop rule, and so do the 13 Norway legs rerun in drop mode in October 2026. Details, and how to tell which rule a results file used, under [Limitations: Survivorship Bias](#survivorship-bias).

**Look-ahead bias:** Partly mitigated, by a lag rule. The code reads a fiscal-year row from its US filing date, or from its market's deadline for full-year results elsewhere, and in the topics on lr-3-listed never before its line's first bar ([Filing Lag](#filing-lag)). A company outside the US that reports after its deadline can still be read before its figures were public. A committed results file with no `lag_rule` block predates the rule: it read each row 45 days after its fiscal period ended, so a company whose year ended 45 to 90 days before a rebalance could be screened on figures that weren't public yet. Details under [Limitations: Look-Ahead Bias](#look-ahead-bias).

### Filing and Selection Rules (Rerun Topics)

The audits run before each rerun found screens that picked a company on an old filing, in the wrong currency unit, or on a broken streak, and one that ranked on a ratio that mixed two price bases. The rules below replace them. The seven second-wave topics named here (price-to-sales, graham-number, rising-yield, pe-mean-revert, dogs-of-dow, low-debt and dividend-growth) and the third wave's 52-week-high and dcf-discount have been rerun on their rules, and their committed results carry them. All of them but 52-week-high keep the 45-day lag from the fiscal period end; 52-week-high's November 2026 results were made under lag rule lr-1 ([Filing Lag](#filing-lag)). Every topic's code now runs a lag rule, and dividend-growth's and rising-yield's code run the other shared rules this file names them under (ur-5 and dc-4 for dividend-growth, ur-6 and dc-3 for rising-yield, the trades convention, the run window, dividend-growth's streak rules, rising-yield's yield rule), since their ports in December 2026. Their committed results are the October 2026 runs', on the earlier rules (the 45-day lag, the 200% cap), until their reruns; elsewhere in this file, dividend-growth and rising-yield mean their code. dogs-of-dow's, pe-mean-revert's, price-to-sales', graham-number's, dcf-discount's, dividend-sustainability's and low-debt's committed results keep the 45-day lag until their reruns. What each defect did to the old books, and what each rerun showed, is in DATA_QUALITY_ISSUES.md (Rerun topics apply listing rules on XETRA, SIX and LSE). The three pairs topics' new universe has its own section below.

- **Latest filing first, then the tests** (price-to-sales, graham-number, rising-yield, pe-mean-revert, dcf-discount and the yield side of dogs-of-dow; graham-net-net since the first wave). The screen takes each company's latest fiscal-year row that lag rule lr-3-listed makes readable (the committed results read a period end on or before the 45-day cutoff) with a period end at most 540 days before the rebalance date, and only then applies its tests. A company whose latest row fails is out, and so is one with no row in that window. Before, the screens loaded only passing rows, or tested before picking the latest row, so a company kept qualifying on its last passing year, however old. One limit: price-to-sales and pe-mean-revert load only rows that carry the ratio (P/S or P/E), ROE and market cap, so there "latest" means the latest row with those figures, still within the 540 days.
  - price-to-sales: the six tests (P/S above 0 and below 1.0, gross margin above 20%, operating margin above 5%, ROE above 10%, the size floor) run on the latest `financial_ratios` and `key_metrics` rows.
  - graham-number: the latest row must carry a positive Graham number. A year with a loss or negative book value has none, and the company is out.
  - rising-yield: the latest row's dividend yield must be above the previous fiscal year's, and that one above the year before it, with the latest dividend per share above the previous year's. A zero or missing yield breaks the run, and so does a missing year. The October 2026 results key the years by calendar year; the code keys them by fiscal period: the previous year is the latest row ending 300 to 430 days before the one after it, in the same reporting currency (`data_utils.prior_fy_sql`), and a line with none is counted in `prior_year_guard`. The code reads the latest row under lr-3-listed, keeps the 540 days, and runs the yield rule on all three rows, with a hand list of rows whose vendor yield the company's filings contradict (rising-yield's README).
  - pe-mean-revert: the P/E band (3 to 50) is tested on the latest row instead of choosing it. The sector median is still taken over the companies whose latest row passes the band and the quality and size tests, and before the same-ISIN dedup, so a twin line counts twice in its sector's median.
  - dogs-of-dow: the latest ratios row must show a dividend yield above zero, on the Dow 30 leg and on the non-US legs. The market-cap row has the same 540-day limit.
  - dcf-discount: the latest fiscal-year cash-flow row and the latest market-cap row in that window are each taken. Free cash flow must then be above zero and filed in the market's reporting currency, the market cap must clear the size floor, and the FCF yield (free cash flow over market cap) must be at least 8.78% (DCF value at least 1.20 times market cap, a 16.7% discount), and at most 50% (next item). Before, the fetch loaded only rows with positive free cash flow in that currency, so a company kept qualifying on its last positive year.
- **graham-number: the Graham number in the price's unit.** `grahamNumber` is per share in the filing's reporting currency, and `adjClose` is in the listing's quote currency. Before the price test and the ranking, the Graham number is restated in the price's unit: times 100 on lines quoted in a sub-unit (pence, South African cents, Israeli agorot), and converted at the newest USDxxx close on or before the price bar, at most 7 days old, when the two currencies differ. A line with no currency on either side or no fresh rate is dropped, and so is a depositary receipt quoted in a different currency from the one it reports in. Dropped lines are counted in the results under `gn_ccy_excluded`. This is graham-net-net's rule from the first wave. Before, a pence-quoted UK line was tested against a pound figure, and won and yen Graham numbers were compared with dollar prices.
- **graham-net-net and graham-number: the per-share figure must fit its own statements.** FMP's per-share figure times a share count can't be more than the company's statements hold: total current assets for net current asset value (total assets where the vendor writes 0 for them), and sqrt(22.5 x net income x equity) for the Graham number, with a loss or negative equity as zero. The count is the fiscal-year market cap over the line's own close at the year end (the newest in the 12 days to it, in the reporting currency at a USDxxx rate at most 7 days older than the year end), so it counts shares as the price stood then; the income statement's weighted average, which can be on another split basis, serves only where there is no such close. A figure divided for a split (next item) is tested as divided, with the share count that split left. A line over 3 times the limit is out, before the same-ISIN dedup, so it takes no slot. That takes out wrong figures, and also a right figure that isn't per share of this line: a preference line or a second share class with its own price, or a price since restated for a spin-off. Only the same fiscal year's statements in the figure's own currency count. A line with no limit or no count stays in, and so does one whose income or equity is 0 in the statements, which can't give a positive Graham number. The results count both kinds under `figure_check`, on each entry date, among the lines priced below their figure. The committed results predate this check. The defects it finds are in DATA_QUALITY_ISSUES.md (Rerun topics).
- **graham-net-net and graham-number: the figure on the price's share basis after a split.** After a forward split the vendor restates the closes, the share counts and the per-share figure each on its own, or not at all, so a figure can still be per old share while the price is per new one. The figure is divided by the splits it doesn't count yet, before the limit above, the price test and the ranking.
  - Splits read: those of 1.5 for 1 or more in `splits_calendar` after the fiscal year end. The calendar lists some splits twice, so a split of the same ratio within 30 days of the one before counts once. Consolidations of that size are in the running product. The price is on the last one up to the entry day. The vendor can also move a price before the calendar's day, so a split up to a year after the entry day counts once `adjClose` has fallen by its ratio (within 10%) from one bar to the next between the year end and the entry day, and not risen back (a one-bar rise of at least the square root of the ratio, and at most the ratio times that root). A fall that fits two splits is the one's nearer in time, a fall spread over several days is the market's, and a change listed before the split that hasn't shown yet holds it back.
  - The shares the figure counts: the amount it is per share of, over the figure. That amount is sqrt(22.5 x net income x equity) for the Graham number, and cash and short-term investments plus 0.75 of receivables and half of inventory, less total liabilities, for net current asset value. The result must lie within 25% of the cap / close count or the statement's count, as it is or moved either way by one or more of the splits read; otherwise the cap / close count stands in, or the statement's without one.
  - The shares today: the weighted average in the first statement, quarterly or annual, that ends on or after the split, within 400 days and before the next listed split or consolidation of that size. It can be published after the entry day: it is read only to learn which share basis the vendor's numbers are on. The vendor restates it for later changes too: when its rise isn't within 25% of any split, each split is tried with the changes listed after it too. When one of those fits within 25%, the figure is divided by its split alone. With no such statement, as on a live screen soon after a split: the larger of the statement's count and the cap / close count, the latter times whichever of the splits still to count, or none, is nearest to the fall in `adjClose` (the larger on a tie).
  - The figure is divided by the split, or the product of splits, nearest to shares today over shares in the figure, and by nothing when 1 is nearest. The lines divided are counted under `figure_check.restated`, among those priced below the figure before it was divided.
  - Limits: a split the calendar doesn't list stays (a price fall with more shares is nearly always a share issue); so does a split after the entry day whose closes the vendor already restated throughout, a split under 1.5 for 1, a reverse split, a fresh split that only the closes show, a split hidden by a later change of the same ratio (6592.T in January 2024), and one whose first statement is still in old shares (086280.KS in January 2025). A figure already restated for a coming split the price doesn't count reads too dear and isn't moved back: 203 of the 215,253 line-years read over both topics' markets, none of which ranks. 29 of them would otherwise be priced below their figure (7181.T in January 2026). Without a later statement, a line that the vendor restated in full and that also fell by the ratio in the market is divided by mistake until its next statement. A one-day market fall of a coming split's size is taken for it, and so is the return from a stray bar above the price. On 18 of 20 such lines the price was already on the split's basis, but ZYDUSLIFE.NS in January 2006 is divided by 2 by mistake. The calendar lists some spin-offs as splits, and those are divided too.
- **low-debt: the prior year is the company's own previous fiscal year.** The Piotroski score compares two fiscal years. The current row is the latest readable under the topic's lag rule ([Filing Lag](#filing-lag)) with a period end less than 595 days before the rebalance date (the committed results read a period end on or before the 45-day cutoff). The prior row is the latest one whose period end is 300 to 430 days before the current row's, in the same reporting currency. That fits 52-week and 53-week years and a moved year-end, and leaves a company with a skipped year unscored. Before, the prior row had to fall in a window fixed to the rebalance date, which no company with a year-end between May 18 and November 13 could meet.
- **dividend-growth: the streak ends at the last complete year.** Dividends (`adjDividend`) are summed per calendar year of the ex-date. A year counts as an increase only if its total beats the total of the calendar year immediately before it by more than 1e-4 of it, since rounding in the vendor's adjustment factors otherwise reads as a rise. The run of increases must be at least 5 years long and must end in the last complete calendar year before the rebalance. A year with no dividend, a cut, a flat year or a missing year breaks it. Before, the streak counted increases since the last recorded cut and skipped missing years, so a company that had stopped paying kept its streak.
- **dividend-growth: the streak rules (`streak_years`).** Before the yearly sums: an exact duplicate row counts once; a payment on the topic's one-off list (`ONE_OFF_PAYMENTS`, spin-off shares and specials the vendor books as dividends, each with a public source) keeps only its ordinary part; a split of 1.5:1 or more either way that `adjDividend` missed (its ratio to the raw dividend flat across the date while the raw dividend steps by the split) divides the rows before it; and a `lookback_clip` line reads its rows from its first own day ([Universe Rules](#universe-rules)). A year whose `adjDividend` rose while its raw dividend didn't counts only where a splits_calendar record that year or the year before explains it, and each such year is listed, a record with a ratio term over 20 as not a plain split or bonus; a year with no nonzero raw row lets `adjDividend` decide. That test reads the raw column with its isolated errors repaired: a raw row whose ratio to `adjDividend` differs by more than 5% from both its neighbours' (the rows before and after it with a raw dividend), which agree within 5%, takes `adjDividend` over their mean ratio, and every repair is listed in the results (SHO-BOND's 2022 row reads 60.5 where its filings give 68). A line whose fiscal-year figures report in another currency than it lists isn't re-based. Three things are flagged and never applied: a row over 20% of the close at the entry bar of the first screen that reads its year, a row three times the line's largest other row within two years, and a year whose raw dividend rose when `adjDividend` didn't. Results record the rule, its constants, the one-off list with its hash, every repair, every split record the vendor didn't plainly apply with its outcome and, per rebalance, each candidate whose window holds a spike, whatever its streak, and each with a streak to rank that the rules changed or whose window holds a flag, a repair or an explained year, under `dividend_streak`.
- **dogs-of-dow: size on the non-US legs.** Outside the US the topic takes the 30 largest lines on an exchange as its blue chips and holds the 10 highest yielders among them. Size is now the smaller of two figures, both in the leg's currency: the latest fiscal-year market cap restated from its reporting currency, and the entry bar's close times the latest fiscal-year weighted average share count (times 0.01 on pence and cent quotes). The rate is the newest USDxxx close on or before the entry bar, at most 7 days old. One figure alone is used when the other is missing. A line takes a blue-chip slot only if its entry bar passes the entry-price test (adjusted close of at least 1.0) and its size is at or above the leg's floor and at most 15,000 times the floor. The ceiling is a data-error limit: the largest real size on any leg is about 7,100 times its floor (Saudi Aramco), and the smallest corrupt one about 27,000 times. Then come the same-ISIN dedup, the 30 largest and the 10 highest positive yields. Results record what the size rule dropped under `size_excluded`. Before, the cut ranked raw reported market caps, in mixed currencies and with corrupt values included. The US leg is unchanged: it ranks the Dow 30 by yield, using today's index members for every year.
- **dcf-discount: the FCF yield is capped at 50%.** A yield above 50% takes no slot, the band every SQL screen printed in the topic's posts uses. `dcf-discount/screen.py` runs the backtest's own screen, so it applies the cap too. Before, the backtest had no upper bound: in a replica of the US screen made before the rerun, 529 of the 1,250 held slot-years had a yield above 50%. The reporting-currency test keeps the universe to companies that file in the market's currency. `key_metrics.marketCap` is in the reporting currency too, so it doesn't fix a unit mismatch; it restricts who can be picked.
- **52-week-high: one price basis, the last traded bar, ties by size.** The proximity ratio is the close on the signal bar over the highest high of the 252 bars ending there. Both are split-adjusted and neither is adjusted for dividends; `adjClose` prices the returns only. The signal bar is the latest bar from 10 days before the rebalance date up to that date with volume above zero, and a line with no such bar isn't ranked. For each symbol and date, the screen keeps the traded bar with the highest close. Ties go to the highest high, then the largest volume. If no bar traded, it keeps the highest high, breaking ties by close and then volume, both highest first. That day counts toward the high and the 100-day minimum but can't supply the signal close. The November 2026 results predate this one-bar-per-day rule. The ratio has no cap. The cache the window reads is cleaned by `remove_price_oscillations`, which flags a row using up to two bars after it and, in its tier 2, counts a line's mild oscillations over the whole run, so the frame at a rebalance date is cleaned with hindsight, and the run can remove frame rows that a filter cut at that date would keep. A plain cut at each date would rank on phantom holiday prints, so the filter stays; its effect on the committed books isn't measured. Results count, per rebalance date, the lines over the size floor left unranked, under `signal_guard`: `no_traded_bar` (no traded bar in the 10 days) or `short_history` (fewer than 100 of the 252 bars, a `lookback_clip` line's counted from its first own day), per line before the same-ISIN dedup. The same-ISIN dedup runs before the top-30 cut, and exact ties at the cut go to the larger market cap, then the symbol. Before, the ratio divided `adjClose`, which is back-adjusted for every later dividend, by an unadjusted high, so a company scored lower the more it paid out after the rebalance date. The published June 2026 run also took its signal bar from bars up to 5 days after the rebalance date while entry was the next day, a look-ahead, with no test of how old the bar was, and cut ties in no fixed order. The size floor reads the latest fiscal-year row readable on the rebalance date under the topic's lag rule ([Filing Lag](#filing-lag)).
- **defensive-quality: the campaign rules only.** No selection rule of its own changed in the third wave. Since earlier in October 2026 it doesn't filter on `isActivelyTrading` and reads only filings at most 540 days old; its rerun results are the first to carry both.
- **asset-growth: the prior year is the company's own previous fiscal year, in the same currency.** Growth compares two fiscal-year balance sheets. The current row is the latest that became public under the topic's lag rule ([Filing Lag](#filing-lag)) in the 400 days up to the rebalance date, and the key-metrics and ratios rows that the ROE, ROA, margin and size tests read must fall in the same window (the committed results use a period end on or before the 45-day cutoff and less than 410 days before the rebalance). The prior row is the latest one whose period end is 300 to 430 days before the current row's and whose `reportedCurrency` is the current row's (two missing currencies count as equal). A company with no such row isn't ranked that year: a gap of more than 430 days (a skipped year or a moved year-end) or a switch of reporting currency leaves it out. Results count them per rebalance date under `prior_year_guard`, as `currency_switch` (rows in the window, none in the current row's currency) or `no_prior_in_window` (none at all), per line before the same-security dedup, over the lines that pass the other tests; the block reads the screen only, so drop, ltp and both runs write the same one. Before, the prior row was the latest at least 410 days before the rebalance date, with no lower bound and no currency test, so a company that skipped a year ranked on two years of growth and one that switched its reporting currency ranked on a ratio of two currencies. On the October 2026 books 21 of 7,064 held line-years sat on such a pair (DATA_QUALITY_ISSUES.md, The prior-year pair). The topic's November 2026 results apply the rule.
- **The year before, in one currency.** cyclical-timing, deleveraging, dividend-sustainability, fcf-growth, industry-leader, low-debt, market-share and working-capital pair a company's newest fiscal-year row with its year before through `data_utils.prior_fy_sql`: the latest row ending 300 to 430 days before it whose `reportedCurrency` is the same (two missing currencies count as equal). low-debt and dividend-sustainability pair the income statement and the balance sheet each. garp, small-cap, cash-conversion and ocf-growth's net income read one year before the same way. revenue-accel (two years before), earnings-consistency and margin-expansion (three) and fcf-compounders (five) take each from the year after it, through `data_utils.year_chain_sql`, and need them all. piotroski, 52-week-low, oversold-quality and qarp pair the income statement so, and keep their own match for the balance sheet, in the current sheet's currency ([The F-Score's two years](#filing-lag)). A company with no such row has no year-over-year figure: it isn't picked, and it counts in no industry average, sector median or expansion signal. dividend-sustainability still ranks it, with no F-Score points, and cash-conversion keeps it in its bucket with no change in days. Each results file records in `prior_year_guard`, per rebalance and before any test that reads the year before, how many companies that pass the other tests had only rows in another currency (`currency_switch`) or none at all (`no_prior_in_window`); the six F-Score topics count them by statement, the income statement's first, and the topics that need more than one year before by the first year missing (`_fy1` is the one before the newest). piotroski counts only the companies in its cheapest fifth by P/B, and 52-week-low and oversold-quality count before their price tests. The committed results predate the currency test and the block. The live screens of fcf-growth, industry-leader, market-share, working-capital, garp, small-cap, earnings-consistency and 52-week-low pair the same way.
- **fcf-conversion: the four statement rows in one window, and the income row paired with the cash-flow row.** The key is a fiscal year's free cash flow over its net income. The cash-flow, income, key-metrics and ratios rows each became public under lag rule lr-3-listed ([Filing Lag](#filing-lag)) in the 400 days up to the rebalance date (`MAX_PUBLIC_AGE_DAYS`); the committed results use a period end on or before the 45-day cutoff and less than 410 days before the rebalance. The cash-flow row is the latest in that window. The income row is the latest in the window whose period end is within 31 days of the cash-flow row's, either way (`PAIR_MAX_GAP_DAYS`), and whose `reportedCurrency` is the cash-flow row's (two missing currencies count as equal); the ratio, margin and band tests read that pair. A company with no such income row isn't ranked that year. Results count them per rebalance date under `statement_pair_guard`, as `currency_mismatch` (income rows that fit the window and the 31 days, none in the cash-flow row's currency) or `no_income_in_window` (none at all), per line before the same-security dedup, over the lines with positive free cash flow that pass the ROE, operating-margin and size tests; the block reads the screen only, so drop, ltp and both runs write the same one. Before, each row was its table's latest on or before the cutoff, with no lower bound, and the cash-flow and income rows were picked apart. On the October 2026 books the window drops five line-years with a row 427 to 823 days old (0511.HK 2009, 6861.T 2015, AGI.NS 2024, and WLY and WLYB 2013), and the pair test drops BXB.AX 2011, whose cash flow was in US dollars and its income in Australian dollars (DATA_QUALITY_ISSUES.md, FCF conversion's statement window and pair test). The topic's committed results use the rule since its November 2026 rerun.
- **The data-checks topics: NVDR twins and the checked market cap.** Check N keys a Thai NVDR line to its ordinary line for the same-security dedup, so the two are held once. Check M's checked cap is what the market-cap floors and the cost tier read. Both are described under [Data Checks](#data-checks); their committed results use them since each topic's rerun with the data checks (deleveraging and cyclical-timing in October 2026, defensive-quality in November). asset-growth's, fcf-conversion's and 52-week-high's results use them since their November 2026 reruns, 52-week-high's on data checks dc-3 with its market cap and its tie-break reading the checked cap. dividend-growth runs dc-4 with its floor, tie-break and cost tier on the checked cap. rising-yield runs dc-3 with its floor and cost tier on the checked cap.

### Pairs Universe (Rerun Topics)

pairs-fundamentals, pairs-zscore and pairs-multi-pair take their candidates from `pairs_universe.py`, rebuilt for every trading year from the calendar year before it (the formation year). A line is a candidate for a trading year when all of these hold:
- It is in the leg's `profile` rows with a sector, isn't flagged as a fund or ETF, and passes the leg's listing rule (XETRA Germany-domiciled, SIX Switzerland-domiciled, LSE pence-quoted).
- It has at least one fiscal-year `key_metrics` row with a market cap, the operating-company test. That row may be dated at any time, so a line whose first filing comes years after the formation year still counts in it. The test isn't point-in-time: a point-in-time version would empty the early Korean and Taiwanese years. Every results file says so under `universe_rule`.
- It has at least 200 bars with a positive adjusted close during the formation year and a positive median daily close times volume. At least one of those bars from December 21 through 31 must have positive volume. Zero-volume bars still count toward the 200 bars and the median.
- Its median daily traded value (close times volume) over the formation year, converted to US dollars at the year-end rate, is at least 100,000. Thinner lines are out before one line is picked per company, so a thin line never stands for its company.
- It is the one line kept for its security (same ISIN, the campaign rule) and for its company. Share classes, preference lines and Thai NVDR lines of one company are collapsed to one line, matched on ISIN, CIK, normalised company name, ticker root or a short list of companies nothing else links (`SAME_COMPANY`: BHP's two US listings, Carnival's, and four more).
- It is among the 30 largest lines of its sector by that traded value. A sector with fewer than 30 lines over the floor admits them all.
- It isn't a second line of one price series. Two lines of a sector are one series when their daily returns over the formation year correlate at 0.995 or more, or when they print the same return (within 0.0001) on at least 90% of the days either one moves. One line stays, picked as for a company: buyable at entry, then the shorter ticker, then the larger traded value. This runs after the top-30 cut and the freed slot stays empty. It catches one company carried under an old and a new ticker, which no profile field links. In the 12 published markets no two companies came above 0.9927 in a formation year, apart from Hitachi (6501.T) and Hitachi Transport System (9086.T), whose code carries Hitachi's prices in the data, and two Korean pairs that share a bad price jump; the Korean pairs lose a line in 3 pair-years.

Pairs are formed within a sector from those candidates. A pair whose correlation isn't a number can't rank, and no pair joins two lines of one company. The cost tier comes from the latest fiscal-year market cap readable on the trading year's first day under lag rule lr-3 ([Filing Lag](#filing-lag)), its fiscal year ended at most 540 days before that day, in US dollars at the formation year-end rate; a candidate with none pays the smallest-cap tier. The committed results predate the rule and read a fiscal year that ended 45 to 540 days before the trading year. Each pair is charged one tiered cost per leg per round trip, on the pair's return basis. A year is in cash when fewer than 3 pairs are entered in the 10-day entry window, decided before the year trades. A pair is one position: when a leg stops trading, both legs close at the last bar both traded, bounded by a recorded delisting the same way as single-stock exits. pairs-fundamentals takes `--exit-method drop|ltp|both` through a pair-level helper; pairs-zscore and pairs-multi-pair accept only `ltp`, so they have no drop book.

For entry, both legs' first bars in the window must fall on or before the pair's delisting cutoff. Each leg allows seven days after its latest recorded delisting. The earlier cutoff applies to both legs. A delisting more than 30 days before January 1 belongs to an earlier holder of the ticker and doesn't count. The committed runs allowed zero-volume bars to satisfy the December listing test, and pairs-fundamentals didn't apply the delisting cutoff at entry. They also had no size floor, no `SAME_COMPANY` list and no price-series rule.

Their live screens run the same code (`pairs_screens.py`): for a day of year Y, the fetch for Y alone and the backtest's own pair selection, so the list is the one a run of that year forms on the same data. It comes before the entry test and the cash rule, and it changes during the year only when the data does. The fetch reads no bar from the run day (UTC), which can be unfinished. pairs-fundamentals shows the z-score its backtest enters on. The other two show the 40-bar z-score of the pair's last common bar, when that bar is of year Y and on one of the 14 days ending on the screen day. `side` is the direction the entry threshold gives on the z-score's date, not an open position: the January entry test may have left the pair out, and an earlier trade may still be open or have closed. The list is provisional until the January entry window is over, and on the default day, the latest good day of every leg. A backtest skips a leg that never has 20 candidates in a year; the screen lists its pairs and gives the count.

Before the rerun each topic built one list from today's actively trading names, the 30 largest of each sector by today's market cap, and used it for every year from 2005. A name had to be among today's 30 largest to be picked in 2005, a look-ahead on size, and a name delisted since couldn't be picked at all. The old code also let pairs with an undefined correlation rank first, charged each round trip's cost twice, set the cost tier from today's market cap in the reporting currency, let pairs-multi-pair exit on the bar that gave the signal, and decided cash from outcomes known only at the year end. The per-year list removes the size look-ahead. Survivorship is reduced, not fixed: the price history holds almost no company that stopped trading before 2015 (US) or 2020 (elsewhere), so in earlier years the candidates are still companies that survived (see [Survivorship Bias](#survivorship-bias)). The committed results still hold pairs of one company under different names and ISINs (DATA_QUALITY_ISSUES.md).

### Data Checks

The data-checks topics, deleveraging, cyclical-timing, defensive-quality, asset-growth, fcf-conversion, 52-week-high, dividend-growth and rising-yield, have no return cap. They check the bars, security keys and market caps a return is built from, and they keep every return, gains above 200% included. The other topics keep their existing cap (200%, 300% in three; qarp, low-pe and sector-correlation have none) until their own rerun, so for now these eight topics and the rest are not produced under the same rule. The thresholds are `DATA_CHECKS_V1` in `data_utils.py` (version `dc-1`), and every results file carries them under `data_checks.rules`. Version `dc-2` (`DATA_CHECKS_V2`) adds check S. Version `dc-3` (`DATA_CHECKS_V3`) adds check F's hand list for window exits. Version `dc-4` (`DATA_CHECKS_V4`) bounds the unlisted window flags together and adds a separate hand list for last-traded-price (LTP) fills. Version `dc-5` (`DATA_CHECKS_V5`) adds signal prices, a table for topics that rank on price levels. A topic moves to a new version at its own rerun, so a file published on dc-1 keeps its numbers. The first four topics run dc-1. fcf-conversion, 52-week-high and rising-yield run dc-3. dividend-growth runs dc-4, as will new data-checks topics that don't rank on prices; one that does takes dc-5. No topic runs dc-5 yet. The cap was removed only where check M reads every market-cap floor: without it, an inflated market cap lets a name into the book whose return only the cap used to drop. The checks were written against errors found in the published books, listed in DATA_QUALITY_ISSUES.md (Data checks in place of the return cap).

What each check changes, before the detail below:
- T moves rows a holding could not have traded on out of each price window (closed days, zero-volume rows, flat lines with no volume, non-positive prices, a thin class's bar off its sibling's scale), and an LTP fill on a flipping adjClose basis books the close's move.
- N holds a Thai NVDR line and its ordinary line once.
- M tests a fiscal-year market cap that later reverse splits may have inflated against the line's turnover, and lowers it, keeps it as `unchecked`, or makes the row ineligible before any floor reads it.
- F flags adjustment-factor steps and splits during a holding, and changes no price. It books reviewed window exits by hand from dc-3 and reviewed LTP fills from dc-4.
- L lists every return above +100% or below -50%, and changes nothing.
- S (dc-2 on) treats a feed's copies of a line's last real bar as untraded, in the windows and in LTP fills.
- Signal prices (dc-5) give the ranking its own table, each bar kept or left out on bars dated on or before it. Entries, exits and fills don't read it.

- **T, traded bars.** The price cache holds a 12-day window from each rebalance date. Before the oscillation filter runs, rows leave it in this order. (1) A closed day: a date on which the number of lines that traded (volume above zero) is under half the median of the window's other dates. Every row on it goes, because the data carries holiday rows with copied or stale prices. JNB on 2012-01-02 had 8 of 100 lines traded, against 92 to 97 on the dates around it. The test is skipped, and counted, where the window has fewer than three other dates or their median is under 20 lines. (2) A zero-volume row of a line that has a traded row in the same window. A line with no traded row in the window keeps its rows when its close changes on two days or more there (day over day in date order, one close per date, a date with no close skipped), because some feeds publish real prices with no volume, and some of them tick between two prices: BH-R.BK's 2007-07 window alternates 48.0 and 48.5. Of the 532 Thai NVDR windows from 2000 to 2009 with no traded row (the first 12 days of each quarter), 481 show four closes or more, 40 show three, 5 show two and 6 show one (all in 2009). Four of the five with two closes change on two days or more and stay; BCH-R.BK's 2006-04 (1.55, then 1.61 once) leaves, as do the six flat ones. TRUE.BK through 2006 moves daily. Otherwise a line loses them all: a stale quote on a suspended or dead line could not be bought (1114.HK sat at 7.30 through 18 months of suspension; BC88.L and 76ID.L are dead lines, and BC88.L's 2009-10 window steps once, 95 then 70, at volume 0). The rule takes out a liquid line's window as well when FMP's feed freezes on zero volume: Tullow (TLW.L) sat at 73.67 with no volume from 2004-03-26 after trading millions of shares a day, HVPE.L at 517.5 from 2010-11-18 to 2011-01-18, and SWEC-A.ST at 19.09 from 2008-06-25 to 07-11, so a holding there moves to its first traded bar or is lost, as on a dead line. (3) A row with no positive adjusted close. (4) A replacement bar off its sibling class's scale. Lines that carry an identical fiscal-year market cap in two years or more are share classes of one company (one shared cap can be a coincidence between two companies). The test asks one thing: did the bar T moved a line's entry or exit onto sit on another scale than the bar it replaced? It runs only where (1) to (3) moved the bar a line's window opened on (the moved bar). That window opens on the rebalance date itself, a day before the first bar an entry or exit price can come from, so a row moved on the rebalance date also triggers the test. It runs only for the thinner line of a pair (lower median close times volume), never the liquid one, and only when the pair's reference is sound: per other window the cache holds within 400 days (one each side on an annual leg), the median close ratio over the days both traded; the reference is the median of those, from 2 windows and 5 days or more, with 80% of the days within 25% of it; and the moved bar's own ratio to the sibling that day sits within 25% of it. From the line's first remaining row, a row moves when it sits more than 25% from the reference and more than 25% from the moved bar's ratio, for every sibling that can test it; the first row that does not stops the test. ELUX-A.ST printed traded rows near 52 from June 2006 while ELUX-B traded near 95 on millions of shares; T moved its 2006 entry off a stale row at 0.87 of B onto 52.43 (0.55), against a reference of 1.06, so the window's four traded rows move and the entry is lost. A preference line whose premium drifts (LG Chem's 1.44 to 2.30), a meme preference that collapses (Samsung Heavy's 2023: the bar T moved already sat at 14.5 times the common, against 36), and a fixed-rate preference beside a falling common (BP-B.L 2016-01: 160.5 against 161, while BP.L fell) are not moved. Benchmark rows are never touched. A holding's entry or exit then falls on its first traded bar in the window, which is when it could have been bought or sold, or is lost when the window has none left. With the 10-name minimum, one lost entry can turn a period to cash: deleveraging China 2006-04 loses 600362.SS (halted at a print of 6.25 from 03-27 to 04-18) and cyclical-timing China 2015-07 loses 603898.SS (flat at 45.83 on zero volume through the 2015 halts), each leaving 9 of 30 names buyable. Held with its 9 real names, the 2006-04 quarter returns 28.4% against the index's 28.6%, and the deleveraging China leg's excess return reads -1.23 points a year, against -2.23 with the cash quarter; held with its 9 buyable names, cyclical-timing China's 2015-07 year would return about -7.1%, so the cash year adds about 0.30 points a year to that leg's excess. A last-traded-price fill applies the first rule of (2) to the window it is read from, after the entry bar and up to the exit date or the delisting bound: a line that traded there loses its zero-volume rows over the span the fill reads, and a line that did not keeps them, so a name halted after its entry still exits at its last print. An exit window that held only flat halt rows sends the holding to that fill, which reads the last traded bar (600694.SS in 2006: 13.65 against the halt rows' 17.06). A fill also checks the adjustment basis it lands on. Where a line's adjClose over close moves by more than 15% from one row to the next while its close moves less than that, and those flips reverse direction twice or more between the start of the fill's fetched context (29 days before the entry bar) and the window's end, a fill whose drift against the entry bar leaves F's band books the close's move: the entry price times the fill's close over the entry bar's close. The fill keeps its adjClose as `ltp_adj` with `basis: "close"`, and the `ltp` block counts these in `close_basis_fills`. RAM.BK's adjClose alternates row by row between about close / 5.35 and close times 0.855 from December 2017 to March 2018 while its close runs 29.5 to 28.5; once T removed its flat 2018-04 exit window, the fill read the high basis against a low-basis entry and booked +341.9%, and it now books -3.4%. Check T does not repair window exits or fills whose close jumps with adjClose.
- **S, stale repeats (dc-2 on).** A feed can print a line's last real bar again after trading stops. PTNM's last trade was on 2025-10-03, 10.39 on 1,490,634 shares, and the same bar reappears on four later dates to 2026-02-10, between rows at 10.39 with no volume. Rule (2) removes those rows because the line has a traded row, so under dc-1 an LTP fill reads the last copy as a trade. Over one line's traded rows in date order (volume above zero, a positive adjClose, one row per date), a run is consecutive rows with the same close and the same volume. In a run of 4 rows or more, every row after the first is untraded, and the first stays as the last real trade.
  - **Where it applies.** T moves the copies from each window after step (3), with reason `stale_repeat`, counted in `rows_moved.stale_repeat`. An LTP fill loses them over the rows it reads up to the end of its window, never after it, and the `ltp` block counts them in `stale_rows_moved`.
  - **What it changes.** The copies carry the first row's close, so a fill moves to the last real trade, usually at the same price: PTNM's lands on 2025-10-03 at 10.39. In a window, a moved row sends an entry or exit to the window's next traded bar, which can carry another price, or loses it when none is left. A line whose only trades after its entry are copies takes the missing-exit path.
  - **The threshold.** It comes from asset-growth's held lines on its 16 markets, about 2.3 million traded rows. There are 26 runs of 4 rows or more:
    - 17 stale: PTNM, 047810.KS's halt of 2017-10, and holiday sessions whose rows carry the last session's bar and volume (Lunar New Year 2022 on TAI and SHZ, Songkran 2022 on SET);
    - 9 that may be real prints in thin lines (100 shares at one price for days, GCG.TO, QBR-A.TO).

    At 3 rows there are 91 runs, 35 of them possible real prints. At 6 rows PTNM is missed.
- **N, NVDR twins.** On SET, a non-voting depositary receipt line (X-R.BK) takes its ordinary line's (X.BK) security key when both are in the leg, their ISINs share the first six characters and the receipt's tenth character is R. The same-security dedup then keeps one line: the one buyable at entry, the ordinary line before the receipt, then the usual tie-breaks. A receipt stands in only when the ordinary line has no usable price in the entry window. The dedup runs before the top-30 cut, so a merged receipt frees its slot.
- **M, market-cap check.** Every market-cap floor reads a checked cap: one floor in deleveraging, defensive-quality, asset-growth, fcf-conversion, 52-week-high, dividend-growth and rising-yield, two in cyclical-timing (the expansion signal and the screen, both read by its live `screen.py` too). A fiscal-year row is checked when its price was later scaled up 3 times or more: the split-adjusted close over the raw close at the period end (the price factor), or, for a row with bars but no raw close, the price factor of the same line's nearest fiscal year that has one (`raw_fy`, below), or the product of the later split ratios where neither exists, or the product of the later reverse splits alone. The last one is there because forward and reverse splits can net out in the first two: Bonjour's 2010 forward splits and 2024 consolidation leave a close 1.375 times the raw one, while its later consolidations multiply to 600. A split record over 1:10,000 either way is left out (4541.T's 1:70,384,700 is a delisting cash-out that the prices do not carry), and a record that repeats the ratio of a record kept within 120 days before it counts once (AMCR's 2026-01-15 1:5 appears twice on the day, and 071970.KS's two 1:8s each appear twice, 38 days apart). Records are read in date order against the ones kept, so a chain of repeats cannot drop a record more than 120 days from every kept one. Turnover is the median daily close times volume over the last 20 bars up to the period end, summed over the lines that carry the same cap that year and an identical cap in two years or more, so a thin share class (BBD-A.TO, ERIC-A.ST, a Korean preference line) clears on its sibling's trading; it is known when those lines hold 10 traded bars between them. Write k for shares times EPS over net income in the same year. When k is over 3 and within 1.5 times the price factor, the cap is divided by k first and turnover is read against that lower cap (7211.T FY2003: FMP's 4.06T yen, k 10.03 from a later 1:10, turnover 7.8e-4 of the 405bn cap). When turnover is under 0.01% of the cap it is read against, the cap is divided by the divisor below, or by k where that is larger, and the row stays eligible on that lower cap when turnover clears 0.01% of it, and is ineligible otherwise. The divisor needs evidence beyond the split records that FMP's cap sits on as-traded shares times a restated price. A measured price factor of 3 or more is price evidence: the row's own, or, for a row with bars but no raw close at the period end, that of the same line's nearest fiscal year that has one with no split record between the two period ends (TOPS FY2004 reads FY2006's). It divides by the price factor times the later forward splits of 2:1 or more, which FMP's share count carries. A measured price factor under 3 divides by itself times the later records FMP's fiscal-year share count was restated for, so a forward split multiplies it only when the count shows it: Bonjour FY2006 to FY2009 divide by 1.375 times 12, as the count shows no step at the 2010 6:1 and 2:1, while 0568.HK FY2006 (price factor 1.0; a 5:1, a 1:10 and a 2:1, all restated in the count) is not lowered. With no measured price factor (a line with no bars before its period end, or no raw close and no other fiscal year to read one from), share evidence is the records at which FMP's fiscal-year share count steps: the count of the last fiscal year before a record against the first one on or after it, a step when the log of that change is half to twice the log of the record's ratio, restated when the change is under 1.5 times either way; records between the same two fiscal years are read together, and one smaller than 2.25:1 either way, or with no fiscal year on one side, tells nothing. HAO FY2021 to FY2023 divide by the 1:25 and 1:128 at which the count steps (3,200), not by the 64,000 product of the records. With neither, the divisor is 1. A k over 3 that disagrees with the price factor keeps the earlier order, turnover on the reported cap and then k: EPS, shares and prices then sit on three different bases, and no one factor can be trusted to lower the cap (HAO FY2024: k 10 against a price factor of 25). Where turnover is unknown, the cap is divided the same way. A row is made ineligible only when the price factor (the split records' product where none is measured) is 3 or more and every line of its group has bars in the lookback. When only the later consolidations open the check, or a line of the group has no bars yet, a failing cap is lowered (by the larger of k and the divisor, a disagreeing k included) and the row stays eligible on it, because missing turnover is not thin turnover: ERIC-B.ST has no rows before 2000-01-03, so Ericsson's FY1999 (SEK 786bn, price factor 1.25, consolidations 5) reads the thin A class alone; its share count shows no step at the 2000 4:1 or the 2008 1:5, so the divisor is 1.25 times 0.8 and the row keeps FMP's cap. Where the divisor is 1 (no evidence, or evidence that nets to 1 or less or to within 1e-9 of 1, as 0760.HK FY2006's 2 x 0.5000000000000002 does, and no k over 3), lowering cannot change the cap: the row is written `unchecked`, keeps the reported cap, and is counted and listed. HAO FY2025: price factor 1.0, later consolidations 2,560, turnover 9.1e-5 of its 388m cap. WEST3.SA FY2020: R$1.3bn before its 2021 listing, so no bars, and a later 1:10 its share count was restated for. GOL FY2003: no bars, and a 2:1, a 1:10, a 2:1 and a 5:2 that net to 1. INPEX 1605.T FY2006: a 7:5000 record dated its listing day and a 400:1, both restated in the count. DCC.L FY2000: a 2:137 record that neither its prices nor its share count show. The check never raises a cap, and the cost tier uses the checked cap. The split records and the later fiscal-year share counts only decide which rows are checked and how far a cap is lowered: they show how FMP restated the row. The decision reads the same filing and trading before the period end, both known at the screen date. A cap inflated on a line that never reverse-split later is not caught.
- **F, factor flags.** For each held name, the drift of adjClose over close from the entry bar to the exit bar is recorded when it falls outside 1/1.05 to 1.15, and so is any split of ratio 2 or more in the split calendar between the two bars, and every holding on the large-move list. Under dc-1 and dc-2, flags change no price and no return. They are there to be read.
  - **dc-3: a hand list.** Version `dc-3` (`DATA_CHECKS_V3`) is dc-2 plus a reviewed hand list (`FACTOR_HAND` in `data_utils.py`). The dc-3 list excludes LTP fills. Every window band flag whose holding, swapped to its close-basis return, moves its leg's excess by 0.1pp or more gets an entry for its span (symbol, rebalance date, exit date):
    - **rebuilt:** books the holder's return from the traded close plus the cash the company really paid, on the close's basis, each payment reinvested at its ex-date close. A range books its midpoint.
    - **real:** the adjClose return stands.
    - **kept:** reviewed but can't be rebuilt; adjClose stands, with the reason.

    Each entry records the adjClose return it was checked against and one line of evidence. The list books before costs. A holding whose adjClose return has moved more than 0.005 in log from the listed one books adjClose and is listed as `hand_stale`. The results carry each match as a `hand` event, the booked return with the adjClose return beside it (`return_adj`, also in `holdings_full`), and the list itself under `data_checks.rules.factor_hand` with its `entries_sha256`.
  - **dc-4 adds a joint bound and a fill list.** Under dc-3, flags that each move a leg by less than 0.1pp can add up to more than the 0.15pp a topic's review allows. Under dc-4, swapping all unlisted window band flags to the close basis together must move the leg's excess by less than 0.15pp (`joint_max_pp`). Reviewers list the largest flags until the rest come in under that bound. Opposite signs can cancel, so the 0.1pp test on each flag stays. Both tests leave costs as booked. On the legs charged by trade, resizing the later trades would change the sum by under 0.001pp. The window list adds `FACTOR_HAND_V4` to dc-3's entries. An entry without a band flag needs a large-move listing (check L) or the leg's `scripts/split_check.py` record.

    LTP fills have a separate list, `FILL_HAND`, outside the joint bound. A split or consolidation that adjClose missed goes on the list when correcting it moves the leg's excess by at least 0.1pp. Each entry names the symbol, rebalance date and exit date. The backtest compares the fill's own return (`ltp / entry_price - 1`) with the return recorded at review. If they differ by more than 0.005 in `ln(1 + return)`, the fill keeps its own return and records `hand_stale`. Otherwise a rebuilt fill books the reviewed return before costs. Real, kept and unlisted fills keep their own return.

    For example, dividend-growth held ACO-Y.TO from 2005-07-01 to 2006-07-01. Both close and adjClose halved across ATCO's 2:1 split. The entry adjClose was 20.37 on 2005-07-05 and the last traded adjClose was 10.49 on 2006-06-28. One original share became two, so the fill books `2 × 10.49 / 20.37 - 1` (+3.0%) in place of the apparent 48.5% loss. The adjClose prices already include dividends.

    Results store the list under `data_checks.rules.fill_hand`. In `ltp` and `both` runs, each matching fill in `ltp.fills` carries a `hand` record with the decision, kind, booked return, original and listed returns, and range. The `ltp` block counts rebuilt, real, kept and stale matches under `fill_hand_rebuilt`, `fill_hand_real`, `fill_hand_kept` and `fill_hand_stale`. A stale match counts only as stale. A rebuilt holding in `holdings_full` carries the original return as `return_adj`. The fill keeps its prices, drift, flags and check L results.
  - **Why by hand.** On the four topics' 245 band flags, about a quarter of the small ones and 16 of the 24 that move a leg are feed errors (two adjustment bases, a dividend row copied or over-applied, a capital return booked as a dividend). The rest are real payouts: large specials, and the share-structure reform's bonus shares. The best automatic repair tested matched the hand rebuilds on the cases it was built from, but on seven fresh cases it did no better than leaving the flags alone and cut both high-confidence real payouts among them: a special paid beside adjustment noise in the same holding, and a special that went ex on a rising day.
  - **Onboarding and reruns.** Run every leg. For each leg, `scripts/factor_review.py` prints the joint swap and lists the unreviewed band flags at 0.1pp or more, then the largest of the rest until the joint swap falls below dc-4's bound. Read the bars around every split in each fill's `factor_check`. The vendor split-adjusts close too, so drift near 1 cannot tell whether adjClose applied the split. Add all the reviewed entries together and rerun every leg so the files carry the same lists.

    Gate 15 of `scripts/verify_floor_guard.py` refuses a file in any of these cases.
    - The version is unknown, a required hand list is missing, or the file carries a list its version lacks. Only dc-4 and later carry a fill list, or a fill booked by hand.
    - The recorded rules or thresholds for either list differ from the code's.
    - An unreviewed window band flag moves excess by at least 0.1pp, or the joint swap on dc-4 moves it by at least 0.15pp.
    - A window event or fill records `hand_stale`.
    - The file held a window span that has a list entry, flagged or not, and fails to book it as listed. A new window entry forces the rerun of every committed leg that held its span under a version with that entry on its list.
    - From dc-3 on, a row lists fewer names than it held, as cyclical-timing's do without `--full-holdings`: the rest could hold an entry's span.
    - A listed fill in an `ltp` or `both` file is missing from the file's own fill list, lacks a booking, books the wrong kind or return, was checked against a return the code's entry no longer holds, or has another return in `holdings_full`.
    - A holding on the fill list left on a window bar instead, and the file doesn't book it from the window list. A bar the vendor adds later can cause this.
    - A window or fill booking has lost its entry in the code's list for that version. A change of exit date also breaks the match.
    - The period returns fail to reproduce the leg's CAGR or excess.
- **L, large moves.** Every held name whose return on the window bars is above +100% or below -50% is listed with both bars. Nothing is changed. The losses are listed too, because a bad bar at a window start is the exit of one period and the entry of the next. An exit filled at the last traded price gets the same test: these topics book a fill of any size, and the `ltp` block lists each fill above +100% or below -50% (`ltp.large_moves`) and flags it on the fill.
- **Signal prices (dc-5).** `remove_price_oscillations` and check T judge a bar partly on later bars. That suits booking, but a ranking on a rebalance date shouldn't depend on what came after it. `build_signal_prices` makes a second table, `signal_prices`, from the raw fetch before either of them runs. A topic on dc-5 ranks on it and books from `prices_cache` as before.
  - Closed days. A date is left out when the lines that traded on it are under half the median of the last 10 open dates before it (within 20 days, at least 3 of them, median at least 20). This takes out holiday rows such as Brazil's of 2009-12-24, when 2 of 335 lines traded against a median of 201.
  - Traded bars. A bar is compared with the line's last 5 traded dates in the 20 days before it, rejected spikes included but no closed day's prints. It stays when at least half of them are within a factor of 2, or when there are none. NATU3.SA's two prints of 36.86 in 2025, beside bars near 10.5, are left out. After a lasting move of more than 2x, the first three bars are left out too, since nothing dated by then tells it from a bad print.
  - Untraded quotes. A quote stays when it's within a factor of 1.3 of the line's last kept trade, or when that trade is over 400 days old. Before a line's first trade, its quotes get the traded bars' test against each other.
  - Prices that aren't positive, finite numbers are left out (counted as `nonpositive`), and benchmark lines are copied untested.

  - Limits. Only the ranked price is tested: a bar's high isn't, so a bad high beside a good close stays. A line that alternates between two prices for weeks keeps the side most of its last dates sit on. The fetch must hold each line's days without gaps over the lookback, since a bar with no trade in the 20 days before it is kept untested. Entries, exits and the same-security dedup still read `prices_cache`, and a fill reads its own `stock_eod` query. Checks T and S and the oscillation filter clean both.

  A topic's fetch makes the table with `dc.rank_table`, before check T, and its ranking SQL reads it. Under `--data-checks uncapped` the table is `prices_cache` itself. The results carry the counts and the closed dates under `data_checks.signal_prices`. Gate 15 refuses a dc-5 topic that skips either step or reads `prices_cache` in its own SQL outside the fetch, and a dc-5 file whose counts are missing or don't add up. The table's measured effect on 52-week-high's books is in that topic's README, under Known limits.

The results carry a `data_checks` block (version, mode, rules, counts, the closed dates, every event, the large-move list, the rows check T moved off a sibling's scale, `sibling_gaps`, and the fiscal-year rows check M could not lower, `cap_unchecked`) and per-period counts (`entry_bars_moved`, `exit_bars_moved`, `entries_lost`, `exits_lost`, `twins_collapsed`, `cap_excluded`, `factor_flags`, and in cyclical-timing `signal_cap_excluded`). Events cover the screen's candidates: moved entry and exit bars of the screened names with the row that moved and the bar used; lost entries and exits, where T moved every row of the window; twin merges among the names kept; cap exclusions, which list every candidate over the floor on the raw cap that fails it on the checked cap (in cyclical-timing also in the signal's universe), so names outside the top 30 appear; and factor flags on held names. A lost exit leaves the holding to the exit method: dropped under `drop`, sent to a last-traded-price fill under `ltp`. The block's events and counts cover only the screen and window bars, so drop, ltp and both runs write the same block. The `ltp` block holds the fills' flags, large moves and, from dc-4, hand bookings. `counts.rows_moved.zero_volume` holds the rows of both cases of T's rule (2), `flat_windows_moved` the line windows whose flat close took them out, and `sibling_gap_rows` the rows of rule (4), which `rows_moved` leaves out. A cap event carries the rule (`cap_over_k`, `cap_over_pf` or `ineligible`), the divisor, the price factor and where it came from (`pf_source`: `raw`, `raw_fy` for another fiscal year's, or `splits`), the split products, the share factors (`sh_restated`, `sh_step`), the turnover ratio and the number of lines it was summed over. `cap_rows_flagged` counts the fiscal-year rows whose rule is not `stands`, `unchecked` included. An `unchecked` row keeps its reported cap, so it never fails a floor and has no cap event; `cap_unchecked` lists each one with its cap, price factor, split products, share factors, turnover ratio, lines and k. `--data-checks uncapped` turns every check off and applies no cap. It exists to measure, on the same day's data, what the checks changed and what the cap used to cut, and its results are not published. `--full-holdings` adds `holdings_full` to each invested period row: every booked name with its entry and exit bars and prices, whether the exit came from the window or a last-traded fill, and its return before costs (cyclical-timing's `holdings` string lists the first 10 names). In 52-week-high each item also carries `cost_rate`, the name's one-way cost tier at that rebalance as a fraction, after the leg's fx conversion (`null` on a `--no-costs` run). It is charged on what the name trades there, and on its sale at the next rebalance if it leaves ([Transaction Costs](#transaction-costs)). The flag is off by default: it is for review runs, for the legs of a topic that states its cost convention, whose rows `scripts/cost_conventions.py` recomputes from these lists, and for cyclical-timing's legs from dc-3 on (check F).

Known limits. The closed-day test sees only the topic's own universe; Saudi Sunday sessions run at about 0.65 of the reference and stay open, but a market whose open days fall under half its reference would lose them, so each leg's closed dates are read before results are installed. A holiday row set as large as a normal day's, with copied volume, is not caught, and LTP fills get no per-date test. Under dc-2, S catches such a holiday when it copies 4 rows or more; shorter ones stay (Eid 2019 on SAU and Qingming 2022 on TAI and SHZ are 3 rows). S also misses a copy that lands alone in a window: a window holds a run only when the copies fall close together, so an entry can still be bought on one copy of a halted line's bar. S sees only the rows it is given:
- a window, or a fill's fetched span (from 29 days before the entry bar), can start inside a run, and then the first copy it holds stays;
- in a window it judges the bar after the rebalance date with the window's later rows, up to 11 days after the rebalance date, as T's other rules do, while a fill reads nothing after its window's end.

Under dc-3, flags that move a leg by less than 0.1pp book adjClose. In a random sample of 25 of them, 7 were feed errors, leaving about 0.04pp of error a leg when scaled. Together they can weigh more: swapping all 12 of asset growth Brazil's to the close basis moves that leg -0.60pp, though most are real payouts the close basis would wrongly remove. dc-4 bounds that sum at 0.15pp, net of flags that offset each other. The dc-3 review skips LTP fills. The dc-4 fill list covers missed splits and consolidations separately from the joint bound. A rebuild is fixed to its span and rests on the terms its evidence cites.

Removing copies widens the gaps between the bars left, so a spike just after a long halt can sit beyond the oscillation filter's neighbour span and stay. Rows S moves drop out of the days the sibling test pairs. Fills have no return cap. Reviewers read the `ltp` block's large moves and, from dc-4, the splits on each fill. Rule (2) keeps any line with no trades whose close blips once or alternates between two prices in a window, a dead quote included (76ID.L's 2000-10 window sits at 160 and prints 165 once; BIIB.SW's 2021-07 window alternates 230 and 220): across the 21 exchanges both topics run, from 2000 to 2025, 58 such windows sit on a line whose fiscal-year cap cleared its floor in the two years before, and the checked runs made before this rule held two of them, both live feeds (BH-R.BK 2007-07, CRDA.L 2006-07), and none of the dead quotes among the names they list. F flags factor steps the close doesn't mirror. Outside T's close-basis rule and F's hand lists, a holding with such a step books adjClose. The flag and the large-move list prompt review. 3003.SR in cyclical-timing Saudi 2020-07 books +205.3% where its close gained 36.2%; the cap used to drop it. An unlisted window exit on another adjClose basis is booked as it stands (RAM.BK 2017-10; CRDA.L 2006-07, whose zero-volume window sits at 0.996 of the close against 0.60 on the traded days, books -12.0% where the traded basis gives about +45.6%), and so is an unlisted fill whose close jumps with its adjClose, two interleaved price series (600875.SS from December 2005 to March 2006). M's reach is limited to rows later scaled by reverse splits, and the raw close covers about half of US rows and less on SET and JNB. With a measured price factor of 3 or more, lowering a cap that fails turnover assumes FMP's share count carries the later forward splits and not the later consolidations. Where FMP restated the shares for a consolidation as well (Fullshare, and Titan FY2003, in Hong Kong), the cap was right, and a thin line on it is lowered too far; a thin single line on a correct cap is lowered by its price factor (VHI in the US). KFS FY2005 in the US, whose price factor of 4 comes from the split records alone, is made ineligible instead. FMP's fiscal-year share counts are restated for most records, as traded for some and erratic for others (Bonjour's runs 3.70bn, 2.38bn and 1.15bn across its 2024 1:20), so a record the count cannot place gives no evidence either way. A split record that repeats a ratio counts once within 120 days of a kept record and twice further apart, and FMP's table holds real repeats and duplicates on both sides of that line: at 121 to 150 days apart, 25 of the 36 same-ratio pairs of 2:1 or more either way with raw prices on both dates show two real events (071970.KS's two 1:20s of 2017, DISH, STA.AX, CRL.AX, IBG and six Japanese 2:1s) and 7 show one. So a real repeat within 120 days counts once (DISH's 1999-10-26 2:1, 98 days after its July one), and a duplicate further apart counts twice (0727.HK's 20:1 of 2007, 137 days apart; LRL.AX's 1:130 of 2017-12 and 2018-05). A fiscal-year row with no bars before its period end and no step in its share count keeps FMP's cap as unchecked, whether that cap is right (WEST3.SA FY2020, SAGA.L before its 2014 listing, CPI.L and CNE.L, whose lines start in 2026) or inflated (DBGI FY2015 to FY2020, GWAV FY2014, REDD.L FY2011 and FY2012, MBTN.SW, B8F.DE FY2021, OAR.AX, BALLARPUR.NS, 0261.HK, CAMB3.SA, SNSY3.SA, SNSY5.SA, TEKA3.SA): FMP's cap for a year the feed holds no price for can sit on a price the feed does not hold, so no test here can tell the two apart. Most of these lines have no bars at the rebalances that read the row either; DBGI, GWAV and REDD.L list within the year, so a later rebalance can buy them on that cap. GWAV FY2014 is one such inflated cap the evidence rule keeps: FMP's cap is about 100 times its as-traded size, it stays unchecked because the line lists after its period end, and cyclical-timing US reads it at 2015-07. A row with bars but no raw close and no other year to read a price factor from keeps FMP's cap the same way when its group is not strict, even where turnover fails badly (TEKA4.SA FY2005 to FY2008, whose FMP caps are 650 to 1,400 times its close times FMP's own share count, unchecked because the bar-less TEKA3.SA leaves the group not strict, and read by cyclical-timing Brazil; VICEROY.NS FY2008 to FY2018, ENRO.ST FY2022, 0760.HK FY2006 at 1.5e-8 of its 6.9bn cap). The screen ranks its top 30 before it tests whether a name can be bought, as every topic does, so a line with no entry bar keeps its slot and the book holds fewer names: an unchecked line with no bars holds a slot that the earlier lowering gave to the name ranked 31. A turnover test cannot see an inflation the turnover still clears: Bonjour FY2003 reads 4.6e-4 on a cap about 16.5 times its as-traded size, so it stands. Siblings are found by an identical fiscal-year cap in two years or more, which also joins a renamed ticker to its old one, a warrant or trust preferred to its common, and now and then two unrelated companies (a single coincidental shared cap turns up about a dozen times among the 1,896 same-market pairs with an equal cap; 1859.HK and 6111.HK share two). The turnover test sums them. A group with a line that has no bars in the lookback lowers a failing cap instead of excluding the row, whether that line was not listed yet or its feed starts late. 02826K.KS FY2007 to FY2013 keep FMP's cap of about 16.6T won as unchecked and stay eligible, though turnover fails on it (4e-6 to 9e-5 where measured), because 028260.KS has no rows before 2014-12-17 and the price factor of 3.17 comes from the split records alone. A test on a line's first stock_eod row cannot tell the two cases apart: ERIC-B.ST's rows also start after its FY1999 period end, on 2000-01-03. The sibling test reads only windows where rules (1) to (3) moved the bar the window opened on, so a line on the wrong scale whose window opens on a traded row is not caught. ELUX-A.ST's 2006-10 and 2007-01 windows in deleveraging are two: the 2007-01 entry stays at 39.91, 0.58 of B and on the wrong scale, against 107.33 on scale at 2007-04, so a holding entered there would book about +169% against B's +31% (no current run holds ELUX-A then). The sibling test cannot tell a wrong scale from a real repricing when a stale moved bar on scale is followed by a trade 25% away (a thin class that resumes after a halt), and ELUX-A's moved bar sits close to the band (0.198 in log against 0.223). Caps stay in each company's reporting currency.

In the committed books, BWMX cleared the US $1 billion floor because every arm compared its peso cap directly with the dollar amount. Its FY2019 cap was MXN 6.65 billion, about US $350 million. New runs [convert the floor](#security-selection) to pesos before comparing.

The checks still leave these errors in every arm.
- BON's FY2021 price is restated 250 times (2,117.5 against a raw 8.47) while the split calendar holds one 1:10, so its $1.43bn cap stands about 20 times too high; k is about 1 and turnover clears.
- 0852.HK's 4:1 split of 2009-08-19 is applied to neither price series, so a -63.3% booking is about +46.7%.
- ETP in cyclical-timing US 2014-07 books -74.9% on adjClose where its close fell 8.2%, and ABG.JO in deleveraging South Africa 2013-07 books -56.9% where its close fell 1.5%.
- 1821.T's fiscal-year caps sit about 5e7 times its true cap; its 2025 1:50,000,000 record is over split_max and left out, its price factor is 1e-7, and the rows stay unchecked.
- PNR.AX's FY2018 cap of A$26bn rests on a share count copied flat from 1996 to 2023 and a raw price that already carries the 2025 1:17, so it stays unchecked at about 100 times its traded size.
- 4298.T's and 7386.T's prices are scaled by about 1e7 and 1e6, and their caps are inflated with no later split to catch.
- 4541.T's FY2007 and FY2010 caps (175bn and 184bn yen) stand, while its true caps then (about 89bn and 97bn) sit under the floor.
- 105560.KS's 2006-10 entry window holds Kookmin Bank prices copied onto the KB Financial line before its 2008 listing, changing on two days, so rule (2) keeps it and the quarter stays invested.
- Renamed tickers can be held twice (MATR and SCL outside fcf-conversion, 52-week-high, dividend-growth and rising-yield, MLHR and MLKN outside dividend-growth and rising-yield, BHIA3 and VIIA3, and ARZZ3 and AZZA3 outside asset-growth, fcf-conversion, 52-week-high, dividend-growth and rising-yield: [Universe Rules](#universe-rules), line starts).
- Fund lines (TGABX, CNAL.L) and preference lines (RSAB.L, Canadian prefs) sit in equity books.
- CTC-A.TO's daily rows alternate between two scales in mid-2001 (its 2001-07-03 bar sits at 0.574 of CTC.TO against a usual 0.863).
- The screen takes its top N before testing whether a name can be bought, so a slot held by a name with no entry bar stays empty in every topic.

### Universe Rules

Six topics keep their universe to ordinary shares, through opt-in helpers in `data_utils.py`: defensive-quality on universe rules version `ur-1` (`UNIVERSE_RULES_V1`, the default), asset-growth on `ur-2` (`UNIVERSE_RULES_V2`), fcf-conversion on `ur-3` (`UNIVERSE_RULES_V3`), 52-week-high on `ur-4` (`UNIVERSE_RULES_V4`), dividend-growth on `ur-5` (`UNIVERSE_RULES_V5`) and rising-yield on `ur-6` (`UNIVERSE_RULES_V6`). Seven other topics use `sr-1` in their live screens only. The remaining topics use none yet. A version doesn't change once a topic's results store its rules: ur-1 stays as defensive-quality's results ran it, ur-2 as asset-growth's did, ur-3 as fcf-conversion's did and ur-4 as 52-week-high's did, and a different rule is a new version.

**ur-1 (defensive-quality).** defensive-quality ranks by dividend yield, so a line whose yield isn't an ordinary share's, or isn't the company's real yield, goes straight to the top of its book. Its universe is ordinary shares only, and its screen drops yields it can't trust.

- **Ordinary shares** (`non_ordinary_sql()`, a CASE over the `profile` row, so a share-link query can paste it as `AND (...) IS NULL`). A line leaves the sector map under the first reason that applies: a fund or ETF flag; the hand list `NON_ORDINARY_KNOWN` (plain-named units, notes, bonds of issuers with no listed common, preferreds, preferred ADRs, and second lines at their own price on a company's financials such as Roche's ROG.SW and ROP.SW beside RO.SW and Lindt's LISP.SW beside LISN.SW), each checked against its closes and its issuer's common and recorded with its evidence; a KSC code whose sixth character isn't 0; an XETRA ticker ending in 3 beside another XETRA line whose ISIN shares its first nine characters (preference shares; PNE3.DE, PNE's only line, stays); a TSX ticker ending `-P` plus letters; a NYSE, NASDAQ or AMEX ticker ending `-P` plus letters, `-WT`, `-WTA`, `-WS`, `-W`, `-U`, `-UN`, `-R` or `-RI`; a five-letter NASDAQ ticker whose fifth letter marks a preferred (P, O, N, M), a warrant (W), a right (R), a unit (U), a miscellaneous issue (Z) or a when-issued line (V); and debt or unit terms in the company name (a `%`, note, bond, bd, debenture, subordinated, jr, junior, collateral, preferred, pfd, pref, unit, ser, series, as whole words where short). Thai NVDRs stay: check N keys each to its ordinary line, so the two hold one slot. ADRs of ordinary shares, share classes and Canadian trust units stay.
- **Dividend yield** (`yield_rule_sql()`, on the FY `financial_ratios` row the screen reads). A vendor `dividendYield` above 25% drops the line. When the trading currency (`profile.currency`) and the reporting currency (that FY's `cash_flow_statement` row, else the ratios row) are both known and differ, the line drops unless the vendor yield is within 0.8 to 1.25 times that FY's dividends paid (`commonDividendsPaid`, else `netDividendsPaid`) over its `key_metrics` market cap; with no dividends paid or no cap that FY, it drops as unverifiable. GBp, ZAc and ILA read as GBP, ZAR and ILS. The rule runs before the security dedup and the top-30 cut, so a dropped line frees its slot. FMX shows why: an ADR whose dividends are reported in pesos and whose yield was computed against a dollar line, it ranked in 24 of 25 US years on yields of 10% to 64%.

**ur-2 (asset-growth).** asset-growth ranks by asset growth, lowest first. A royalty trust's assets shrink as its reserves deplete, so it ranks as a low-growth company, and a second line on a company's financials takes a second slot. ur-2 is ur-1's ordinary-shares rule with a keep list, a longer hand list, three more reasons and a narrower `ser` name term, and no yield rule.

- **A book holds what its market's main index can hold.** The S&P 500 holds no ADRs, royalty trusts or LPs, and the Ibovespa no BDRs. A market whose index rule isn't cited keeps those lines, so trust units and LPs outside the US stay (Canada's royalty income funds and the TSX lines of Brookfield's partnerships among them).
- **Order** (`non_ordinary_sql(cfg=UNIVERSE_RULES_V2)`, first match wins; asset-growth's fetch keeps the lines it returns NULL for in its `universe` table):
  1. The keep list `ORDINARY_KNOWN_V2`: ordinary shares that a pattern or a profile flag misreads, each recorded with its evidence. JUP.L (Jupiter Fund Management, which the profile flags as a fund), 1414.T, 4764.TW and ABE.AX (bond in the company name), 5243.T and NOTE.ST (note), SALE and PTRN (series in a common stock's name), the REIT units MINDSPACE.NS and 348950.KS (JR Global REIT), and BCE-PY.TO, BCE's common price series to 2025 (DATA_QUALITY_ISSUES.md, BCE's three TSX lines).
  2. ur-1's reasons in ur-1's order, with the hand list `NON_ORDINARY_KNOWN_V2`: ur-1's 33 lines plus American Financial Group's and Affiliated Managers Group's $25 notes (AFGB, AFGC, AFGD, AFGE, MGR, MGRB, MGRD), Schindler's participation certificate SCHP.SW, Petrobras's preferred ADR PBR-A, four US ADRs the profile doesn't flag `isAdr` (AZN, RDS-B, WIMI, JHX), MAN's preference line MAN3.DE (it has no ISIN, so `german_preference` can't see it), BASA.DE (a second BASF line at its own price), six HKEX pilot-programme lines of US companies whose prices aren't the company's (4332, 4333, 4335, 4336, 4337 and 4338.HK), five KSC lines that duplicate the company's KOSDAQ series (029960, 049070, 064760, 069080 and 265520.KS), and GUD.AX, whose closes AOV.AX carries since GUD Holdings was renamed Amotiv in 2024. MAN leaves the German books with MAN3.DE, since MAN.DE has no bars. Schindler leaves the Swiss books with SCHP.SW until SCHN.SW's bars start in April 2026: earlier screens rank SCHN.SW with no entry price, and the 2026 partial books of asset-growth and fcf-conversion hold it.
  3. `brazil_class`: a SAO line that isn't the ordinary share (ISIN class NO, characters 9 and 10; a line with no ISIN is read by its ticker, ordinary when the class digit after the four-character issuer code is 3) goes when it is a BDR (R0) or a fund (F0), or when its company has no ordinary line (the company is ISIN characters 3 to 6, else the ticker's first four). A preferred or unit line of a company with an ordinary line stays as a class twin: `mark_class_twins()` keys it to the ordinary line's security, as check N keys an NVDR, so the company holds one slot, the ordinary line when it has an entry price, else the first priced sibling, which stands in. The Ibovespa holds preferred classes and units, so the index principle doesn't bar them; the ordinary line comes first because many Brazilian ordinary lines have no warehouse prices before 2026. `universe_rules.class_stand_ins` lists the stand-ins by rebalance date; check N's counts in `data_checks` stay NVDRs only.
  4. `us_adr`: a NYSE, NASDAQ or AMEX line the profile flags `isAdr`.
  5. `us_trust_lp`: a NYSE, NASDAQ or AMEX line whose company name holds, ignoring case, L.P., LP or limited partnership, names a royalty, oil, gas, energy, mineral or petroleum trust, or is Mesabi Trust. Royalty corporations (Royalty Pharma), "Partners ... Acquisition Corp" shells, REITs named Trust, Northern Trust, and LLCs whose name holds no LP stay.
  6. `name_term`: ur-1's name terms, with `ser` matched only at the end of the name, so Ser Educacional (SEER3.SA) and the Swedish "ser. B" share-class lines stay.
- **Against ur-1.** ur-1 keeps ADRs of ordinary shares in US books and BDRs in Brazil's, and ur-2 removes both. Both keep Thai NVDRs (check N holds each with its ordinary line once), share classes and depositary receipts listed outside the US and Brazil. ur-2 also keeps REITs and their units, which ur-1's name terms can remove, and trust units and LPs outside the US. ur-1 lets every Brazilian line rank on its own; ur-2 holds one line per company.
- **Line starts** (`LINE_STARTS_V2`). A line whose earlier bars and financial rows copy another line's history enters the universe on its first own day: a screen before that day leaves it out, and its slot goes to the next name. AZZA3.SA (Azzas 2154, from Arezzo's 2024 merger with Soma) repeats ARZZ3.SA's closes and volumes up to 2024-08-26, ARZZ3.SA's last bar, so it enters on 2024-08-27.

**ur-3 (fcf-conversion).** fcf-conversion ranks by free cash flow over net income, and every line of a company carries the company's statements, so a preferred, a note, a receipt or a second line ranks on its company's ratio and takes a second slot. ur-3 is ur-2 (its keep list, reasons, name terms, class twins and line starts, and no yield rule) with a longer hand list, more line starts and line ends. fcf-conversion's fetch keeps the lines `non_ordinary_sql(cfg=UNIVERSE_RULES_V3)` returns NULL for in its `universe` table.

- **The hand list `NON_ORDINARY_KNOWN_V3`:** ur-2's 60 lines plus 14, each recorded with its evidence:
  - preferreds: FITBP (Fifth Third's preferred depositary shares beside FITB), 76ID.L (Rotork's cumulative preference line beside ROR.L), SANB.L (Santander UK's preference line, with no listed ordinary share) and SDIP-PREF.ST (Sdiptech's preference line beside its B share);
  - notes: three ANZ capital notes (AN3PH.AX, AN3PI.AX, AN3PJ.AX) and CommBank PERLS (CBAPK.AX), priced near their 100 face value;
  - depositary receipts listed abroad: 6288.HK (Fast Retailing's Hong Kong receipts on its Tokyo share, with a US ISIN), ARION-SDB.ST (Arion banki's Swedish receipts on its Icelandic share) and SAMPO-SDB.ST (Sampo's Swedish receipts on its Finnish share);
  - NTCO3.SA, a renamed copy: it repeats NATU3.SA's close on 5,225 of 5,238 shared days and ends on 2025-07-24 while NATU3.SA trades on, so NATU3.SA keeps Natura's years;
  - 9512.SR, Riyadh Cement's second line beside 3092.SR: the same close on 574 of 577 shared days, ending 2023-11-29;
  - JP, Jupai Holdings, whose NYSE line was American depositary shares of six ordinary shares each (its Form 20-F), which the profile doesn't flag `isAdr`.

  The receipts are hand entries, not a rule: Yum China's 9987.HK is an ordinary share on HKSE with a US ISIN, as 6288.HK has, and the profile flags neither as an ADR.
- **Kept** (the rules' `kept` text): Thai NVDRs (check N keys each to its ordinary line); depositary receipts of ordinary shares outside NYSE, NASDAQ, AMEX and SAO (TDRs, lines flagged `isAdr`) until a book holds one, while the receipts on the hand list leave; ordinary shares listed first elsewhere, disclosed (Manulife's 0945.HK and Yancoal Australia's 3668.HK on HKSE, Canadian banks' and insurers' NYSE lines, Deutsche Bank's NYSE line DB); share classes; REITs and their units; trust units and LPs outside the US; SAO preferred and unit lines of a company with an ordinary line, as class twins with one slot; and the keep list.
- **Line starts** (`LINE_STARTS_V3`): ur-2's AZZA3.SA and eight more, each on the old line's last bar plus one day except BRSL's:
  - L1G.AX on 2025-10-04: L1 Group's bars to 2025-10-03 repeat the closes and volumes of PTM.AX (Platinum), whose last bar is that day;
  - MATR.TO on 2023-06-07: Mattr's bars to 2023-06-06 carry the volumes of SCL.TO (Shawcor, the company's old name);
  - TKO on 2023-09-12: TKO Group Holdings' bars to 2023-09-11 repeat WWE's closes;
  - AXIA6.SA on 2025-12-05: AXIA Energia's bars to 2025-12-04 repeat ELET6.SA's (Eletrobras) closes and volumes;
  - AXIA3.SA on 2025-12-05: AXIA Energia's ordinary line from the same rename, whose fiscal-year rows copy Eletrobras's from 2006 while its bars start in 2026, so without the start it would take a slot no one could buy;
  - BRSL on 2025-07-01: Brightstar Lottery's bars to that day repeat International Game Technology's (IGT, the same ISIN and CIK) closes. IGT's last bar is 2025-07-01, the rename's day and a rebalance date, so the start is that day: the July 1 screen enters on 2025-07-02, BRSL's first own bar. A start on 2025-07-02 would leave the July 1 screen with IGT alone, which has no bar to buy;
  - DOC on 2024-03-29: Healthpeak's bars to 2024-03-28 repeat the volumes of PEAK, its old ticker (the same ISIN and CIK);
  - MAGN on 2024-12-04: Magnera's bars to 2024-12-03 repeat the closes of GLT (Glatfelter, the same CIK).
- **Line ends** (`LINE_ENDS_V3`, `UniverseRules.ended()`), the mirror of a line start: a line whose later financial rows aren't its listing's leaves the universe after its last own day. A screen on the last own day keeps the line. A screen after it leaves the line out, and the slot goes to the next name. A book dated before the last own day still holds the line.
  - COG (Cabot Oil & Gas) after 2021-10-01: its bars end that day, when it became Coterra (CTRA, the same ISIN and CIK), and its fiscal-year rows dated later are a garbled part-copy of Coterra's filings (its net income equals CTRA's, and its free cash flow equals CTRA's operating cash flow).
  - CLR (Continental Resources) after 2022-11-22: its bars end that day, when it went private, and its later rows fill free cash flow with operating cash flow and hold the market cap at one value.
  - PEAK (Healthpeak's old ticker) after 2024-03-28: its bars end that day, when DOC took the listing, and its fiscal-year rows dated later are a part-copy of DOC's (equal FY2025 revenue, another net income).
  - GLT (Glatfelter) after 2024-12-03: its bars end that day, when it became Magnera, and its FY2025 row, dated after that day, reports Magnera's year (revenue 3,262m against Glatfelter's 1,386m for FY2023).

  None of the four days is one of fcf-conversion's July rebalance dates. A screen dated on a last own day would keep the line and then find no entry price for it (`entry_unpriced`). COG's, 2021-10-01, is one of 52-week-high's quarterly rebalance dates: that screen keeps COG, and a pick of it has no entry price, so its slot stays empty.

**ur-4 (52-week-high).** 52-week-high ranks a line by its price against its own trailing high, so the line's earlier bars count as much as its instrument: a line whose ticker carried another company's bars ranks on them. ur-4 is ur-3 (its keep list, reasons, name terms, class twins, line starts and line ends) with a longer hand list, one more reason, more line starts, a line end on a keep-list line, and `lookback_clip`. `non_ordinary_sql(cfg=UNIVERSE_RULES_V4)` gives its CASE.

- **A book holds what its market's main index can hold**, now in Japan too: the Nikkei 225 holds no REITs (the Nikkei Stock Average Index Guidebook, 2026-10-01, section 2(1), excludes non-ordinary shares such as ETFs and REITs). `jpx_reit`, after ur-3's reasons and ahead of `name_term`, removes a JPX line whose profile industry starts with REIT. In the November 2026 JPX profile that is 60 lines, all J-REITs; the one REIT-named line outside them is an ETF, which the fund flag removes. Real estate operating companies (Tokyu Fudosan, Mitsui Fudosan) stay, and so do REITs on other exchanges.
- **The hand list `NON_ORDINARY_KNOWN_V4`:** ur-3's 74 lines less AZN and JHX (`DIRECT_LISTINGS_V4`, depositary lines that later listed their ordinary shares directly, which ur-4 starts at the switch), plus 81, each recorded with its evidence:
  - nineteen blank-check shells, whose profile industry is Shell Companies (AAC, JWSM, CVII, WWAC, CRHC, KAHC, PRPB, ASZ, BIOS, GIG, AAM, APXT, BSGA, LACQ, ENCP, MUDS, TPBA, AHPA, ZNTE);
  - preference lines named only as their company: Aviva's AV-A.L and AV-B.L, General Accident's GACA.L and GACB.L, BP's BP-A.L and BP-B.L, and Chemring's BC88.L (7% cumulative preference shares of 1 pound each, its Annual Report and Accounts 2016, note 23);
  - Stockholm preference and D shares, whose ticker says PREF or D and whose name doesn't: VOLO-PREF, HEIM-PREF, NP3-PREF, NYTTO-PREF, ENRO-PREF-B, CORE-PREF and K2A-PREF, and SAGA-D, AKEL-D, FPAR-D, SBB-D and CORE-D (all `.ST`);
  - closed-end funds, investment companies and business development companies the profile doesn't flag `isFund`, each recorded in its profile's words: CLDN.L, BBGI.L, BGHS.L, TFGS.L, APAX.L, TPOS.L, 155900.KS, SPCE.SW, MAIN, ARCC, GBDC, HTGC and FSK;
  - DANR.MI, Danieli's savings share beside DAN.MI, and TITR.MI, Telecom Italia's beside TIT.MI;
  - depositary receipts: ALIV-SDB.ST and TIGO-SDB.ST (Swedish receipts), 910322.TW (a Taiwan receipt on Tingyi), CEO, a US ISIN on a Hong Kong company the profile doesn't flag `isAdr`, and two receipts the books held: GEEC.L (Great Eastern Energy's global depositary receipts, each 0.5 of an Indian equity share, under the line's ISIN) and AGG.AX (AngloGold Ashanti Limited's CHESS Depositary Interests on the ASX, five to a South African share);
  - other instruments named as their company: E1AIRTELPP.NS (Bharti Airtel's partly paid line), HGH (Hartford's debentures), ATCOL (Atlas Corp.'s 7.125% Notes due 2027), EXEEL (Expand Energy's Class C warrants, which the fifth-letter rule doesn't read, beside EXEEZ, which it does), HYMCL (Hycroft Mining Holding's warrants on HYMC's CIK, whose fifth letter the rule doesn't read either), and US notes, debentures and a preferred, each under its own ISIN: ASBA (Associated Banc-Corp's notes), BSA (BrightSphere's), HCXY and HCXZ (Hercules Capital's), OXLCI (Oxford Lane Capital's), PRS (Prudential Financial's), RZA, RZB and RZC (Reinsurance Group of America's debentures) and STRC (Strategy's Stretch preferred stock, stated at $100 a share);
  - lines that print another line's bars: STM.MI beside STMMI.MI, 9086.T (Hitachi's closes), FFB.JO (the A line's bars in 26 quarterly windows, too many for a line start or end) and SIME.KL, a second Sime Darby line on 4197.KL's ISIN;
  - old tickers whose new line carries their closes and earlier bars of its own, so the new line keeps the whole history: REDD.L (ZIG.L), SNC.TO (ATRL.TO) and CLI (VRE).
- **Kept** changes two of ur-3's clauses: REITs and their units stay outside Japan only, and share classes stay without the Swedish fixed-dividend D shares and preference lines, which the hand list removes.
- **Line starts** (`LINE_STARTS_V4`): ur-3's nine and 71 more.
  - Eighteen lines whose bars before the start carry an old line's, each on the old line's last bar plus one day: MER.TO (AOI.TO), VRN.TO (CPG.TO), SHA0.DE (SHA.DE, the preference line), 9A4U.SI (J91U.SI), SET.SI (CWBU.SI), SWR.L (SKG.L), SW (WRK, WestRock), BGC (BGCP), FLG (NYCB), GETY (PRPB, its blank-check shell), NVRI (HSC), PSKY (PARA), PRMB (PRMW), ALOS3.SA (ALSO3.SA, Aliansce Sonae Shopping Centers), MBRF3.SA (MRFG3.SA, Marfrig Global Foods), ABG.AX (ABP.AX, Abacus Property Group before it de-stapled its storage business), FPR.AX (ECX.AX, Eclipx Group) and SEGG (LTRY, Lottery.com).
  - One line whose closes before the start are another share class's while that line trades on: CTC-A.TO on 2006-05-05 (Canadian Tire's Class A Non-Voting Shares, on CTC.TO's closes), the first day every bar is its own.
  - Nine lines whose bars before the start are another company's or a fund's that trades on, each starting on the first day of its own price: 1972.HK on 2012-01-18 (Swire Properties, on Swire Pacific's 0019.HK, from the profile's ipoDate), 145990.KS on 2011-12-05 (Samyang Corporation, spun off from Samyang Holdings, on 000070.KS's closes), HUSQ-B.ST and HUSQ-A.ST on 2006-06-13 (Husqvarna's B and A shares, spun off from Electrolux, on ELUX-B.ST's and ELUX-A.ST's daily moves), HLM.JO on 2007-06-25 (Hulamin, unbundled by Tongaat-Hulett, on Tongaat-Hulett's closes), AIP.JO on 2008-08-25 (Adcock Ingram, unbundled by Tiger Brands, on Tiger Brands' prices), 6888.KL on 2008-04-28 (TM International, the profile's Axiata Group, whose shares Telekom Malaysia distributed, on 4863.KL's daily moves), VOD.JO on 2009-05-18 (Vodacom, unbundled by Telkom, on Telkom's closes) and CALY on 2026-01-16 (Callaway Golf, whose ticker carried BlackRock Short-Term California Muni Bond ETF's bars from 2023-07-11, a fund whose filing said its ticker would change to CALI).
  - Two first listings whose bars before the start predate the shares' first trade, and no source says whose they are: BNS on 2002-06-07 (Scotiabank's first NYSE day, by its Third Quarter Report 2002) and BILL.ST on 2001-11-20 (Billerud's first day on the Stockholm O-list, by its release of 2001-10-31).
  - Six pairs on one ISIN, which the ISIN dedup already holds to one line a quarter, so these starts only clear the same-bars scan: BRNK.DE (DIC.DE), UNITDSPR.NS (MCDOWELL-N.NS), NORION.ST (COLL.ST), SHC.L (CAPC.L), AD (USM) and TXNM (PNM).
  - LUMI.ST on 2017-06-08: Lundin Mining's Stockholm line traded Swedish depository receipts through 2017-06-07 and the shares themselves from 2017-06-08 (Lundin Mining's release of 2017-05-02).
  - Five US lines that traded American depositary receipts and then the ordinary shares, listed directly on the NYSE under the same ticker, each from the switch: AU on 2023-09-25 (AngloGold Ashanti plc's ordinary shares in place of AngloGold Ashanti Limited's receipts, the plc's 6-K of that day), JHX on 2025-07-01 (James Hardie's release of that day, filed on a 6-K the next), TTE on 2025-12-08 (TotalEnergies' 6-K of that day), AZN on 2026-02-02 (AstraZeneca's release of that day; its receipts were two to a share from 2015-07-27) and TEVA on 2026-09-14 (Teva's 8-K of that day). The profile doesn't flag them `isAdr`. Only AZN's volume marks its day in the bars.
  - 29 de-SPAC lines, each on the first day the combined company traded under its new ticker, from its filings or releases; before that day the ticker carries its blank-check shell's bars: CTOS on 2019-08-01 (as NSCO), GB on 2020-08-31, FSR on 2020-10-30, SDA on 2023-05-18, MVST on 2021-07-26, ECX on 2022-12-21, GRND on 2022-11-18 (its closing day), CNCK on 2024-12-11, ARKO on 2020-12-23, BTDR on 2023-04-14, BWMX on 2020-03-13 (its closing day), DM on 2020-12-10, ENSC on 2021-07-02, EVEX on 2022-05-10, GRNT on 2022-10-25, GTI on 2024-03-15, HHRS on 2023-02-27, IGIC on 2020-03-18, INDI on 2021-06-11, LTRY on 2021-11-01, LVRO on 2023-03-01, NKLA on 2020-06-04, OABI on 2022-11-02, PERF on 2022-10-31, SPCE on 2019-10-28, THCH on 2022-09-29, CO on 2009-11-19 (its NYSE listing day, by its 20-F; its bars from 2009-07-01 are the ordinary shares' quotes on the OTC Bulletin Board), DMS on 2020-07-16 and HYMC on 2020-06-01.
- **Lookback clip** (`LOOKBACK_CLIP_V4`): 45 lines, the line starts whose earlier bars are a blank-check shell's, another company's or a fund's still trading under its own ticker, or depositary receipts': the nine above on another company's or a fund's bars, GETY, LUMI.ST, the five US receipt lines and the 29 de-SPAC lines. A topic that ranks on a price lookback cuts the lookback at the first own day as well, so a 52-week high doesn't reach into those bars. Renames, a merger's surviving line (SWR.L, SW, PRMB, PSKY) and a share-class change (SHA0.DE, whose earlier bars are the preference line's, and CTC-A.TO, whose earlier closes are CTC.TO's) aren't on it: their earlier bars price the business the line continues. Nor are BNS and BILL.ST, since no source says whose their earlier bars are.
- **Line ends** (`LINE_ENDS_V4`): ur-3's four and BCE-PY.TO after 2025-09-30. BCE-PY.TO is on the keep list as BCE's common price series through 2025, and in 2026 its bars print a preferred's price (DATA_QUALITY_ISSUES.md, BCE's three TSX lines). A line also ends when its later bars are another instrument's, on the day before the last quarter ahead of those bars begins: a screen on 2025-07-01 keeps BCE-PY.TO, and one on 2025-10-01, whose quarter would exit in 2026, leaves it out. The keep list decides only whether a line is an ordinary share, so the end applies to a keep-list line as to any other. An annual book entered on 2025-07-01 still exits in 2026, which gate 15 refuses on a data-checks topic.

**ur-5.** ur-5 is ur-4 (its keep list, reasons, name terms, class twins, line starts, line ends and lookback clip) with twenty-five more lines on its hand list, `NON_ORDINARY_KNOWN_V5`, each recorded with its evidence: HFC and MLHR, old tickers whose renamed lines carry their whole history (DINO, HF Sinclair, holds HollyFrontier's bars from 1970 and matches HFC's closes on 2,686 of 2,693 shared days to HFC's last bar on 2022-03-14; MLKN, MillerKnoll, holds Herman Miller's from 1972 and matches MLHR's on 4,499 of 4,568 days to 2021-10-29), so the old ticker leaves and the new one keeps every year; OBDE and MFIC, business development companies the profile doesn't flag as funds, as ur-4 lists MAIN and GBDC; BD15.L, Tate & Lyle's 6.5% cumulative preference shares (listing cancelled in October 2022), which the profile files under the company's name with no ISIN and TATE.L's fiscal-year rows, and which has no bar in any July rebalance window from 2000 to 2026; fifteen US notes lines whose profile name the name terms don't match: it writes notes as NT, as in AJXA ("Great Ajax Corp. 7.25 CV SR NT 24"), CTBB ("Qwest Corp. NT"), GBLIL ("... SUB NT 47"), GMTA ("... SR NT 2066"), INBKL ("... SB NT FXD FLG MA"), MHLA ("... 6.625 NT 2046"), UZA ("... CALL SR NT 60") and UZC ("... SR NT 64"), or as SNT (ENBA, "Enbridge Inc. 6.375 SNT18 B 78"); misspells debentures (WALA, "... SUB DEBENTURS 56"); gives a coupon alone (PRH, "Prudential Financial, Inc. 5.95"; AOMN, "Angel Oak Mortgage REIT, Inc. 9"; TCPA, "TransCanada PipeLines Limited 6"); or carries the issuer's plain name (MHNC, Maiden Holdings North America's notes; PFLA, PennantPark Floating Rate Capital's); AN3PG.AX, AN3PL.AX and WBCPL.AX, ANZ's and Westpac's capital notes under the bank's name, as ur-4 lists AN3PH.AX and AN3PJ.AX; PDPA, Pearl Diver Credit Company's term preferred stock under the issuer's plain name; and ASIZ.L, Aberforth Split Level Income Trust's zero dividend preference shares ("... ZDP 2024"). `non_ordinary_sql(cfg=UNIVERSE_RULES_V5)` gives its CASE. dividend-growth runs it, and its streak reads a `lookback_clip` line's dividends from its first own day. The first results file to store ur-5 freezes it.

**ur-6.** ur-6 is ur-5 (its keep list, reasons, name terms, class twins, line starts, line ends and lookback clip) with forty-three more lines on its hand list, `NON_ORDINARY_KNOWN_V6`, each recorded with its filing: every US line ur-5 keeps that carries a positive fiscal-year dividend yield and isn't the ordinary share, as two scans of rising-yield's December 2026 data found them. The par scan takes a kept line with a positive yield whose July closes all sit between 15 and 30, within 1.3 times of each other, on a CIK another profile line shares. It found twenty-six: twenty-one notes lines and five preferred lines under their issuer's plain name, such as APOS (Apollo Global Management's junior subordinated notes), the Eagle Point term preferreds ECCB, ECCF, EICB and EICC, and MBINL (Merchants Bancorp's depositary preferred). DCBG and DCOMG are one note, Dime's subordinated notes, which moved from Nasdaq to the NYSE in April 2026, and both are listed. The par scan also found PLGO, Fidelis Insurance's ordinary share under its new name, Pelagos Insurance Capital, which stays, and thirteen more ordinary shares, renamed tickers or commons whose CIK siblings are a preferred, units or a second class: ACR, AMTB, DMC, HAPN, JBIO, MCHB, ONB, ONT, RICE, RJET, RYZ, SAFE and WT. The CIK scan takes each kept line with a positive yield on a CIK another such line shares under another ISIN, and a reader sorts the pairs by name and filing: most are share classes, tracking stocks or one company under an old and a new ticker. It found seventeen more: notes (AIW, PMTW, BWNB, BWSN, RCB, KKRS, TDA, and CCZ, Comcast's ZONES exchangeable debentures), preferreds (FITBM, RBCP, STRK, STRD, HTIA, Healthcare Trust's preferred, and APE, AMC's preferred equity units, preferred in form and built to match a common share), units (IFFT, SWT) and a warrant (CHKEL). Ten lines on those CIKs that aren't ordinary shares stay, since none of their yield rows is positive and no yield screen ranks them: ADAMH, CIMO, CIMP, FCRZ, FGSN, FITBI, GAINL, NEWTL, NYMTL and PMTV. Neither scan reaches a line outside the US, which has no CIK. `non_ordinary_sql(cfg=UNIVERSE_RULES_V6)` gives its CASE. rising-yield runs it, and reads a `lookback_clip` line's fiscal-year rows from its first own day (`CLIP_ROWS_KEPT` names the lines kept whole). The first results file to store ur-6 freezes it.

**ur-7 (the next reruns).** ur-7 (`UNIVERSE_RULES_V7`) is ur-6 with these changes. No backtest runs it yet: a topic takes it at its next rerun. The pairs-screening live screen applies its ordinary-share rules and line ends without the index rule and the hand-listed ADRs (`screen_ordinary_sql` with `cfg`), and its `screening_summary.json` names the version (`screen_rules`) beside its run date. That names the lists of that day and doesn't freeze ur-7.

- **KOSDAQ companies leave Korea's leg** (`kosdaq_line`). The KSC preset is the KOSPI market. A KSC line the profile no longer marks as actively trading leaves when the same six-character code has a KOSDAQ (KOE) line, trading or not, so a KOSDAQ company that delists later stays out. On 2026-12-25 that and the hand list took out 76 of the 82 lines with such a code. The other six moved to KOSPI and are on the keep list, so they stay after they stop trading too: 022100, 030190, 034230, 066970, 090460 and 108320.KS.
- **BCE is held through BCE.TO.** The vendor has since filled BCE.TO's bars back to 1996. BCE-PY.TO leaves the keep list and the line ends, so `canadian_preferred` removes it in every year.
- **Preferred Bank stays.** PFBC is a bank's common stock, and the word Preferred in its name reads as a preferred share. It joins the keep list. On the profile of 29 December 2026 it was the only operating company among the 59 US lines above $1 billion that the name terms removed.
- **Tickers that changed hands.** 1186.HK, 3636.HK, MIND.L and GOLD start on their own first day, and their price lookback is cut there. B starts on 2024-03-15, when Barrick filed the third fiscal year of its own on the line; the rows to FY2020 are Barnes Group's. TEN starts on 2024-07-01, when Tsakos's NYSE ticker changed from TNP, which holds the company until then: TEN's older rows are Tenneco's or carry its share counts. PARA ends on 2025-08-08 and SUPN on 2026-02-25. BNY, a municipal fund's ticker until Bank of New York Mellon took it in May 2026, is on the hand list.
- **US notes leave by their names** (`us_note_name`, the last reason). On NYSE, NASDAQ and AMEX a line leaves when its name, with any blanks around it trimmed, says NT, NTS, SNT, DEB, DEBS or a word starting debent after the first word, or when the vendor cut the name off at " - Senior". It also leaves when the name ends in a coupon: a decimal such as 5.95, one cut at its point such as "6.", or a lone digit from 4 to 9. The coupon test skips the Shell Companies industry, since blank-check companies number their names. On the profile of 28 December 2026 it removes nine lines no list held (CNFRL, CRBD, GECCH, PBB, PBC, RILYI, RWAYL, SAB and ZBK), all notes. It also reads lines the hand list already names, such as AJXA, CTBB, GBLIL, GMTA, INBKL, MHLA, PRH, UZA and UZC. Those entries stay on the list and read `known`, so a line the vendor renames doesn't come back.
- **sr-1's finds join the hand list.** The lines in `SCREEN_FINDS_SR1` (below) carry the issuer's plain name or a name the rule above reads.
- **Twenty-one lines under the issuer's plain name join the hand list.** No name rule can tell them from the company's main line. Nineteen are notes or debentures: AEFC, BEPJ, BIPI, BIPJ, BOKFL, CPTAG, CPTAL, GFZ, METCI, NMFCL, NSLRL, OXSQG, OXSQH, PFXNL, RILYH, TCBIL, TPGXL, TPVY and TRNI. ELAT is Elanco's tangible equity units and SPME a preferred. They come from a scan of the profile of 28 December 2026 for US lines ur-7 kept that share a CIK with a more traded line, kept or not, have another ISIN or none, and were last priced between $13 and $28. A reader sorted its finds by name and filing. A line last priced outside that range, such as a unit or preferred with a $50 or $100 par, can still get in, and so can one that carries its common's ISIN or trades more than its common. Each issuer's common reads as it did.

**The instrument scan.** `scripts/instrument_scan.py` reads every line a results file held and looks for a ticker that carried two instruments. It has three signals: a gap of 60 days or more in the traded bars with the listing date at its end, two CIKs in consecutive fiscal years, and a line that stops printing the closes of a line with the same name on its exchange, each time it does (days 60 or fewer apart count as one switch). A finding counts when the line was held before the switch. It passes when the version's line end falls before the switch, or when the script's reviewed list names it: `same` for one company through the switch, `reused` for two companies with their own bars and rows. A hold that runs across a reused ticker's switch never passes, except that a line end covers one across a new CIK, since the bars don't change there. From ur-7 on, gate 15 refuses a data-checks topic's results file whose bytes the scan hasn't cleared.

**sr-1 (the live screens).** The live screens for small-value, price-to-book, industry-leader, graham-net-net, 52-week-low, pead and etf-concentration keep ordinary shares only through `screen_ordinary_sql` under screen rules sr-1 (`SCREEN_RULES_V1`) because their backtests have no ordinary-share rule yet. sr-1 omits ur-6's `us_adr`, `us_trust_lp` and `jpx_reit` reasons and its four hand-list ADRs (RDS-B, WIMI, JP and CEO), so ADRs, US trusts and LPs and J-REITs stay listed. Its hand list adds seven lines the screens' December 2026 lists held under tickers no pattern reads (`SCREEN_FINDS_SR1`): the preferreds AGNCL and HBANL, BHFAL's debentures and the notes ZIONL, FGSN and BNH, each under its own ISIN on its common's CIK, and SWH, a second line on SWK's financials with no ISIN, which the profile flags `isAdr`. It also lists the fifteen lines ur-6's paragraph and DATA_QUALITY_ISSUES.md name that sr-1 keeps otherwise: the notes ADAMH, CIMO, CIMP, DHCNL, FCRZ, GAINL, NEWTL, NSS, OPINL, PMTV, TANNL and WHLRL, the preferreds FITBI and NYMTL, and KTH, trust certificates on a CIK of their own. Nine of them no longer trade. The industry-leader, price-to-book, small-value, 52-week-low, pead and etf-concentration screens use `screen_traded_sql` to keep only lines with a traded bar on at least one of the 14 calendar days ending on the screen day. A traded bar has volume and adjusted close above zero. A renamed company's old ticker or a line that stopped trading is no longer a candidate once it has no such bar. The next line takes its place. The price-to-book and small-value screens also drop two kinds of line. The first is a shell, where any of the line's profile rows, on any exchange, is in the Shell Companies industry (`screen_not_shell_sql`). The second is a line whose P/B their balance sheet can't support (`screen_pb_band_sql`): the vendor P/B times the equity on the line's latest balance sheet is under a tenth, or over ten times, its market cap. A ratio on either edge stays, with a slack of one part in a billion so that floating point can't push it out. The band reads only a latest sheet with finite equity above zero, a finite market cap above zero, a finite P/B, and a non-blank currency that one of the line's profile rows has, and the latest sheet is picked before it is tested, an FY row first on a tie. A line with no such sheet stays, so a line whose sheet is in another currency than its quote keeps an unchecked P/B. Ten times is set from a read of 20 December 2026: of 9,134 candidate lines with a comparable sheet, 87% sit within 0.9 to 1.1 times and the median is 1.000, while below a tenth the lines spread about evenly per decade down to a millionth, an error tail. A narrower band would drop real values whose comparator is off, such as PBR at 0.19 times. A broken book value a share breaks the vendor P/B with it, so the band compares with the balance sheet's equity, not price over book value a share. On that day, 19 of the US small-value screen's 30 picks were shells or untraded lines. ur-6 removes NSS as a trust or LP line, a reason sr-1 omits. Last, it lists WHLRD, Wheeler's Series D preferred, which a profile read on 2026-12-19 found beside WHLRL. A NASDAQ fifth letter L also marks share classes such as GOOGL, so such lines go on the hand list one by one, as a live list or the repo's records show them. A line leaves if any of its profile rows gives a reason. A line with no profile row stays. Line ends apply on the screen's day, so BCE-PY.TO drops after 2025-09-30. graham-net-net's screen runs its backtest's own screen through `screens.py` (`ordinary=True`), so sr-1 drops picks from the backtest's book on the screen's day and nothing replaces them. sr-1 says nothing about whether the backtests' books keep ADRs.

The results carry a `universe_rules` block with its version: the rules' texts, the lines removed with their reasons, counts, and the kept US lines that share a CIK with another kept line, a report for plain-named notes or units the rule missed. ur-1's block also holds the yield rule and each yield drop (rebalance date, symbol, reason, both yields, both currencies); ur-2's has no `dividend_yield`, and on a leg that holds a line-starts line it lists that line under `line_starts`. ur-3's block has ur-2's shape with version `ur-3`, and lists a leg's line ends under `line_ends` the same way. ur-4's block has ur-3's shape with version `ur-4` and its own line-start and line-end texts, and on a leg that holds a lookback-clip line it lists that line and its first own day under `lookback_clip`. ur-5's block has ur-4's shape with version `ur-5`, and ur-6's has it with version `ur-6`. Each priced period also lists `entry_unpriced`, its screened names with no usable entry price. The live screens (`screen.py`) of 52-week-high, deleveraging, fcf-conversion, asset-growth, defensive-quality, dividend-growth and rising-yield run the backtest's own fetch and screen through `screens.py`, on the market's latest good day or a day before today `--date` names, over the backtest's rebalance dates whose windows check T and the 52-week lookback compare (within 400 days of the day's window or of one in the lookback), reading no bar from today, and drop, without a replacement, a pick with no traded bar on the 14 days to the day, the stand-in for the entry test a live day has no bar for, so they rank as the backtest does: for 52-week-high, ur-4 with its line starts, line ends and lookback clip, data checks dc-3 with check M at the size floor, and the backtest's tie order; for defensive-quality, ur-1 with its yield rule's cross-currency check; for dividend-growth, ur-5 with its streak rules; for rising-yield, ur-6 with its yield rule and hand list. Each lists the backtest's selection before its entry test and cash rule, less the picks the traded test drops. The five July topics (fcf-conversion, asset-growth, defensive-quality, dividend-growth, rising-yield) rebalance once a year, so a screen on another day shows what a rebalance on that day's filings would pick, not the book held since July. The live screens of dividend-sustainability, low-debt, price-to-sales, dcf-discount, fcf-yield, fcf-compounders, revenue-accel, pe-mean-revert, cash-conversion, dogs-of-dow, graham-number and graham-net-net run the same way, on backtests with no data checks and no price lookback, so they fetch the day's window alone. dividend-sustainability, low-debt, fcf-yield and fcf-compounders rebalance each July, dcf-discount, graham-net-net, revenue-accel and cash-conversion each April, graham-number, pe-mean-revert and dogs-of-dow each January and price-to-sales each quarter, so on another day each shows what a rebalance on that day's filings would pick. Outside the US, dogs-of-dow sizes a line on its entry bar, which a live day doesn't have yet. While the day's entry window is open, a line with no entry bar stands on its last traded bar of the 14 days to the day, for its size, its price test, its exchange rate and the dedup, so such a day's book can change once the entry bars exist. A backtest run never does this. Under `--global`, a leg with no line in profile on its exchanges is left out of the choice of day, with one line on stderr naming it, and prints its empty book; a leg with lines but no good day still stops the screen. `scripts/test_screen_parity.py` checks them against the backtests' own runs. On a live day no later bar exists, so check T's closed-day test can't flag that day and the dedup's preference for the line buyable at entry has no entry bar to read; it prefers a line that traded on the 14 days to the day before its other tie-breakers (an ordinary line over its linked NVDR or class twin, then the line profile marks active, the home-currency line, the first symbol), so a security with a traded twin stays listed and only one with no traded line leaves the list. The oscillation filter's tier 2 counts over the fetched windows, not a whole run. Check T's sibling test compares a line's window with the backtest's other windows up to 400 days either side, and on an annual leg it needs the next year's window as well, so for about 400 days after its day a screen can clean that window, and keep a different twin, than a later run will: its picks can change in that span even when they aren't marked provisional, a mark that reads only the day's entry window.

Known limits. The instrument scan reads held lines only, and only findings after a hold began: a line bought just after a switch on the old company's rows isn't found, and neither is a reused ticker with a short gap, an old listing date and one CIK (GOLD was found by hand). A line that leaves its namesake's closes within its last 19 shared days isn't reported yet, and one that leaves them again is reported only when the closes matched on 90% of the shared days before it, up to 250 of them and at least 60. Under ur-7, a company that moves from KOSDAQ to KOSPI later needs a keep-list entry before its KSC line stops. rising-yield drops a clipped line's fiscal-year rows before its first own day, and those of 1186.HK, 3636.HK, MIND.L and GOLD are their own, so its move to ur-7 has to keep them. SUPN's merged company stays out after 2026-02-25, BNY and SATS stay out in every year, and 022100.KS and 034230.KS keep the years before their moves to KOSPI. The hand list holds what a probe of the November 2026 universe found; a later plain-named note or second line gets in until it's added, and outside the US nothing reports it. The cross-currency check compares a yield with the same fiscal year's dividends paid, so a line whose dividend is declared and paid in different years can disagree and drop (Hong Kong H-shares mostly), and a cash-flow row with zero dividends paid drops a cross-currency line whose yield may be right. A wrong yield that agrees with its own dividends and sits under 25% stays. ur-2's to ur-6's rules and their keep list read today's profile, ur-4's to ur-6's `jpx_reit` among them: a JPX line tagged REIT today is removed in every year. A trust or LP that later converted carries its corporate name back (Texas Pacific Land Trust, held in 2010 and 2011, a corporation since 2021). A reused ticker carries its new name back: SATS, EchoStar's line, is removed by the name of the Strive preferred that took the ticker in 2026, and CAM, Cameron International's line in fcf-conversion's 2015 US book, by the fund flag of the municipal ETF that holds the ticker now. Under ur-2 and ur-3, BCE-PY.TO stays kept in 2026, when it prints a preferred's price; ur-4 to ur-6 end it after 2025-09-30. Gate 15 of `scripts/verify_floor_guard.py` refuses a committed results file of a data-checks topic that holds BCE-PY.TO in a period exiting on or after 2026-01-01 (it reads `holdings` and `holdings_full`), so such a book can't be published as it stands. No ur-2 to ur-5 rule sees KTH (a trust certificate) or plain-ticker notes such as TANNL, KKRS, DHCNL, OPINL, NYMTL, WHLRL and ADAMH, and NSS (notes) goes only as a trust or LP line. ur-6 lists KKRS and leaves the rest, which carry no positive yield; sr-1 and ur-7 list them all. Under ur-7, notes and preferreds under the issuer's plain name still need a hand-list line, and so would a US company whose name ends in a decimal or a lone digit from 4 to 9 outside Shell Companies, or says NT after its first word, on the keep list. Under ur-2, renamed and legacy second lines other than GUD.AX and AZZA3.SA stay; under ur-3 to ur-6, those outside the version's hand list and line starts stay, among them 9511.SR (and under ur-3 BC88.L, CORE-PREF.ST, SHA.DE and ABG.AX: ur-4 to ur-6 remove the first two, start SHA0.DE after SHA.DE's last bar and ABG.AX after ABP.AX's), and the renamed pairs MLHR and MLKN (ur-5 and ur-6 remove MLHR) and BHIA3 and VIIA3. KOSDAQ companies whose only history before 2026 is a KSC line stay under all five (DATA_QUALITY_ISSUES.md, Asset growth's data fixes).

### Filing Lag

Every topic that reads fiscal-year rows reads each one from the day its figures were due to be public, under a lag rule (`LagRule` in `data_utils.py`), and so does the pairs universe (`pairs_universe.py`) on the market caps that set the pairs topics' cost tiers. The `LAG_RULES` constant in a topic's `backtest.py` names its version, and gates 16 and 20 of `scripts/verify_floor_guard.py` check it. A results file names the version it was made under, which can be an earlier one. The versions build on each other: lr-1, then lr-2, lr-3 and lr-3-listed below. The days and limits in this section are those of the filing rule; under lr-3-listed a row also waits for its line's first bar. No topic's code reads a fiscal-year row at a fixed 45 days from its period end any more; a committed results file with no `lag_rule` block comes from the code that did. A version doesn't change once a committed results file stores it, so a new day count, era or market goes in a new version.

- **On NYSE, NASDAQ and AMEX** a row is readable from the earliest filing date the data holds for it (`income_statement.filingDate` on a fiscal-year row, matched on the symbol and the period end), when that date falls after the period end and no more than 180 days after it. A row with no such date is readable 105 days after its period end: the 90 days Form 10-K General Instruction A.(2)(c) gives a filer that is neither large accelerated nor accelerated, plus the 15 days of Rule 12b-25(b)(2)(ii).
- **On every other exchange** a row is readable its market's days after the period end, the deadline its source names (the table below). No filing date is read there.
- **Eras.** Where a market's deadline was longer earlier in the backtest's years, its entry carries eras, each a `period_end_before` date and its days. A row whose period end is before that date waits the era's days, and where a market has several eras the earliest-dated one that applies wins. HKSE, SES and ASX carry one each.
- **The screen** reads each line's latest row whose availability day (`avail_epoch`) is on or before the rebalance date. Under lr-1 a leg is refused when its exchanges carry different day counts or eras (a US exchange beside another among them) or one of them has no entry.

| Exchanges | Days after the period end | Eras | Source |
|---|---|---|---|
| NYSE, NASDAQ, AMEX | the earliest filing date within 180 days, else 105 | | Form 10-K General Instruction A.(2)(c): 90 days after the year end for a filer neither large accelerated nor accelerated, plus the 15 days of Rule 12b-25(b)(2)(ii) |
| LSE | 120 | | FCA DTR 4.1.3: the annual financial report at the latest four months after the year end |
| XETRA | 120 | | WpHG § 114(1) and HGB § 325(4): the annual financial report within four months of the year end |
| STO | 120 | | Lag (2007:528) 16 kap. 4 §: the annual report within four months of the year end |
| OSL | 120 | | Oslo Rule Book II 4.3.1: the annual report no later than four months after the year end |
| MIL | 120 | | TUF art. 154-ter(1): the annual financial report within four months of the year end |
| WSE | 120 | | Regulation of the Minister of Finance of 29 March 2018 § 79(7): the annual report no later than four months after the year end |
| CPH | 120 | | Nasdaq Copenhagen Supplement A rule 15: the annual financial report no later than four months after the year end |
| HEL | 120 | | Nasdaq Helsinki Supplement B rule 20(i): the annual financial statement no later than four months after the year end |
| SIX | 120 | | SIX Directive on Financial Reporting Art. 10(1): the annual report within four months of the balance sheet date |
| SHZ, SHH | 120 | | CSRC Information Disclosure Measures (Order No. 226) Art. 13: the annual report within four months of the year end |
| PAR, BME, AMS, BRU, LIS, VIE | 120 | | the annual financial report within four months of the year end |
| HKSE | 90 | 120 for a period end before 2010-12-31 | HKEX Main Board Listing Rule 13.49(1): the preliminary results not later than three months after the year end |
| KSC, KOE | 90 | | FSCMA Art. 159(1): the business report within 90 days after the end of each business year |
| TAI | 90 | | Securities and Exchange Act art. 36(1)(1): the audited annual financial report within three months of the year end; from 2024 the first release is the board-approved annual statements due within 75 days under the TWSE's Information Filing Rules art. 3 |
| TWO | 90 | | Securities and Exchange Act art. 36(1)(1): the audited annual financial report within three months of the year end |
| TSX | 90 | | NI 51-102 s. 4.2(a): the audited annual financial statements by the 90th day after the year end for a non-venture issuer |
| SAO | 90 | | CVM Resolution 80 Art. 27 § 2: the financial statements within three months of the year end for a domestic issuer |
| JPX | 90 | | FIEA Art. 24(1): the securities report within three months after the end of the business year |
| SET, SAU, JKT | 90 | | full-year results within three months of the year end |
| NSE, BSE | 60 | | SEBI LODR Regulation 33(3)(d): audited annual results within sixty days from the end of the financial year |
| KLS | 60 | | Bursa Malaysia Main Market Listing Requirements 9.22(1): each quarterly report, the fourth with the full year's figures, not later than 2 months after the quarter end |
| ASX | 60 | 75 for a period end before 2004-06-30 | ASX Listing Rule 4.3B: the preliminary final report (Appendix 4E) within two months of the year end |
| JNB | 90 | | JSE Listings Requirements 6.43: the results announcement within three months of the financial year end |
| SES | 60 | 90 for a period end before 2003-12-31 | SGX Mainboard Rule 705(1): the full-year financial statements not later than 60 days after the year end |

The source column is the text each results file records. Each entry but nine was checked against its rule's own text:

- **Checked:** the US (Form 10-K General Instruction A.(2) and Rule 12b-25(b)(2)(ii)); LSE (the FCA Handbook's DTR sourcebook of April 2026); XETRA (WpHG § 114(1) and HGB § 325(4), in their current consolidation); STO (Lag (2007:528) om värdepappersmarknaden, 16 kap. 4 §); OSL (Euronext Oslo Rule Book II of 1 August 2025); MIL (TUF art. 154-ter); WSE (§ 79 of the regulation of 29 March 2018); CPH and HEL (the Nasdaq Nordic Main Market Rulebook's supplements of 2026); SIX (the Directive on Financial Reporting in force from 1 September 2024); SHZ and SHH (CSRC Order No. 226, in force from 1 July 2025, and Order No. 182 of 2021 before it, with the same four months); HKSE (Main Board Listing Rule 13.49); KSC and KOE (FSCMA Art. 159, as in force from 13 November 2026); TAI and TWO (the Securities and Exchange Act, art. 36, and for TAI the TWSE's Rules Governing Information Filing, art. 3); TSX (NI 51-102 s. 4.2, in the consolidation effective 22 September 2026); SAO (CVM Resolution 80 as consolidated through Resolution 231/25); JPX (FIEA Art. 24); NSE and BSE (the LODR as amended to 15 October 2026); and KLS, ASX, JNB and SES, quoted below.
- **Not checked:** PAR, BME, AMS, BRU, LIS and VIE rest on the four months of the EU Transparency Directive (Directive 2004/109/EC, Article 4(1), which was read); no national law or exchange rule of theirs was. SET's two tracks (audited annual statements within two months, or three where reviewed fourth-quarter statements are filed within 45 days) were read only in the exchange's own summary, not in the regulator's notification. SAU and JKT weren't read. These nine keep a sentence that names no rule.

- **KLS**, Bursa Malaysia Main Market Listing Requirements 9.22(1), Chapter 9 as at 9 July 2026: "A listed issuer must announce to the Exchange, an interim financial report that is prepared on a quarterly basis ("quarterly report"), as soon as the figures have been approved by the board of directors of the listed issuer, and in any event not later than 2 months after the end of each quarter of a financial year." The fourth quarter's report is the first release of the year's figures, and the audited annual report follows within 4 months (9.23(1)).
- **ASX**, Listing Rule 4.3B, Chapter 4 as dated 1 December 2019. Rule 4.3A requires the preliminary final report (Appendix 4E), and 4.3B sets its deadline: "The entity must give the information and documents required by Listing Rule 4.3A to ASX immediately they are ready to be given to ASX, and no later than the time that it lodges any accounts with ASIC or the regulatory authorities in the jurisdiction in which it is established. It must do so in any event no later than two months after the end of the accounting period."
- **JNB**, JSE Listings Requirements 6.43, Service Issue 1 (3rd edition, June 2026): "Every issuer must within three months after the end of each financial year end, release a results announcement dealing with either: (a) condensed financial statements; or (b) annual financial statements/summary financial statements."
- **SES**, SGX Mainboard Rule 705(1): "An issuer must announce the financial statements for the full financial year (as set out in Appendix 7.2) immediately after the figures are available, but in any event not later than 60 days after the relevant financial period."

The three eras come from these texts:

- **HKSE**, 120 days for a period end before 31 December 2010. HKEX's consultation conclusions of July 2008 set Rule 13.49(1)'s deadline at four months for annual accounting periods ending before 31 December 2010, and three months for those ending on or after it.
- **SES**, 90 days for a period end before 31 December 2003. Rule 705(1) gave three months for financial years that began before 1 January 2003, as SGX's amendment sheet for 3 January 2003 (issued 19 December 2002) prints it; the text before that sheet wasn't read. lr-1 dates its eras by period end: a 12-month year begun before 1 January 2003 ends before 31 December 2003, so the era's date is 2003-12-31. Years of other lengths are a limit below.
- **ASX**, 75 days for a period end before 30 June 2004. ASX's release of 24 November 2002 kept the 75 days for preliminary final reports of periods ending before 30 June 2004 and cut the deadline to two months from then. It was read on a third party's copy, and the transitional text ASX adopted isn't in the current rulebook.

lr-1 doesn't list TSXV, so it refuses a TSXV leg: Canada's 90 days are the deadline for non-venture issuers (NI 51-102 s. 4.2(a)), and a venture issuer has 120 (4.2(b)). 52-week-high, dividend-growth and rising-yield run TSX alone. lr-1 doesn't list MEX or TLV either, so it refuses their legs too; lr-2, below, lists all three. On JPX, 90 days is the deadline of the annual securities report under FIEA Art. 24(1). The exchange's earlier results release (tanshin) has no fixed day count in a rule: the TSE calls 45 days appropriate and asks for a reason past 50, so lr-1 waits for the report's deadline. On TAI the first release is the board-approved annual statements of the TWSE's Information Filing Rules art. 3, due within 75 days, which the TWSE's monthly magazine describes as phased in by paid-in capital from 2022 and required of every listed company from 2024. The count stays the 90 days of art. 36. TPEx's rule for TWO wasn't read, so TWO's source names art. 36 alone.

Lag rule `lr-2` (`LAG_RULES_V2`) is lr-1 with each row dated by its own line's exchange. What it says of a topic holds under the later versions too:

- **Each row by its line's exchange.** A line's exchange is its exchange in today's profile (the first by name where profile lists it twice), so a leg or a pooled book that mixes markets needs no refusal: a TSX row waits 90 days and a TSXV row 120 in the same leg, and a NYSE row its filing date. A line that moved exchange is dated by where it lists today. The US filing date is read only for lines whose exchange is a US one, in one query sent only when the book has such a line.
- **No entry, no read.** A row whose line's exchange has no entry, or whose line has no profile row, gets no availability day and is never read. The results' `counts.unread` holds those rows per exchange (`none` for no profile row).
- **The F-Score's two years.** piotroski, 52-week-low, oversold-quality and qarp share one rule. The current income row is the latest readable row made public in the 400 days to the rebalance date, and the prior row is the latest one ending 300 to 430 days before it in the same reporting currency, so a second vendor row of the same year, dated a few days off, isn't read as the year before. The balance sheet is read for those same two years and the cash flow for the current one, the only one the F-Score uses (the readable row whose period end is nearest the income row's, within 180 days), and a stock missing one isn't scored. The prior year's balance sheet must also end 300 to 430 days before the current year's and be in its currency, so one sheet never stands for both years. The results count the stocks with no prior row or sheet in `prior_year_guard` ([The year before, in one currency](#filing-and-selection-rules-rerun-topics)). 52-week-low's live screen pairs its rows the same way, over every row in the data and with no age limit. The 45-day lag gave the same 400 days (period ends 45 to 445 days back). On a 120-day market an April 1 rebalance can't yet read a December year just ended, so it scores the year before it against the one before that. 52-week-low, oversold-quality and qarp used to take each statement's prior year as its latest row that ended 445 or more days before the rebalance date, so the statements could come from different years.
- **dividend-sustainability's two years.** The F-Score's current income, balance sheet and cash flow rows are each the latest readable row made public in the 400 days to the rebalance date, and the year before is the company's own latest row of that table ending 300 to 430 days before it in the same reporting currency. The 45-day lag took the year before as the latest row that ended 445 or more days before the rebalance date, whatever the current row's year.
- **sustained-roic's years.** Each income year is paired with its own balance sheet (the readable row whose period end is nearest the income row's, within 180 days), and a year counts once both are readable. The 45-day lag paired the two tables' rows by their order, newest first.
- **A growth screen's year before.** fcf-growth, industry-leader, market-share and working-capital compare a company's latest readable row with its own latest row ending 300 to 430 days before it in the same reporting currency (`data_utils.prior_fy_sql`), so a company with a skipped year is left out, and a second vendor row of the same year, dated a few days off, isn't read as the year before. The 45-day lag took the year before as the latest row that ended 410 or more days before the rebalance date, whatever the current row's year. Under lr-2 a US company with an April year end hasn't filed by a July 1 rebalance, so both would be the same year. The old rule also gave a company that had stopped filing its last year twice, a growth of zero. Under lr-2 the current year must have been made public in the 400 days before the rebalance (`MAX_PUBLIC_AGE_DAYS`), or the company is left out. A year the topic doesn't load, such as one with zero or missing revenue, isn't seen: the year before it stays current while those 400 days last.
- **An event's size filter.** analyst-revision, beat-streaks, earnings-surprise, ma-arbitrage, pead, post-earnings-dip, pre-earnings, stock-split and upgrade-cluster keep an event when its line's latest fiscal-year cap readable on the event date is over the floor. They used to read the cap from its fiscal year end. A line with no readable cap still passes as unknown. An event is out when its line has no entry ("No entry, no read" above) and a cap of the line ended at least 180 days before it, lr-2's longest wait: the line has a size by then, but lr-2 can't date it. ma-arbitrage and stock-split read every exchange, so they meet such lines (`data_utils.undated_cap_sql`).
- **revenue-surprise's quarters.** Its revenue surprise reads quarterly rows, which lr-2 doesn't date: they keep 45 days from the quarter's end. Its ROE, market cap and D/E are fiscal-year rows under lr-2.
- **ocf-growth's two growth rates.** OCF growth and net income growth come from two tables whose rows can become public on different days, so each OCF year is paired with the nearest net income year within 180 days. Net income growth is worked out from the income rows this rule makes readable by the rebalance date, against the year before that year's row ([The year before, in one currency](#filing-and-selection-rules-rerun-topics)).
- **sp500-survivorship's undated members.** A member, past or current, whose line trades on an exchange lr-2 has no entry for can't be dated, so neither book buys it. Leaving a past member out trims the unbiased book, so it can understate the bias.
- **asset-growth's and fcf-conversion's window.** Both read a row for 400 days from the day it became public. Their earlier window ran to 410 days after the period end, 365 days past the 45-day lag. Under lr-2 it would drop a company in a year it files later than the year before.
- **deleveraging's and cyclical-timing's two years.** The current row is the latest made public in the 400 days to the rebalance date, and the year before is the latest row ending 300 to 430 days before it in the same reporting currency, as in a growth screen.
- **low-debt's age bound.** A current row is readable under lr-2 and has a period end less than 595 days before the rebalance date, as before. The prior year needs no lag term of its own: it ends 300 to 430 days before a readable row, so it is readable on every lr-2 market.
- **dogs-of-dow's age bound.** A row it reads is readable under lr-2 and has a period end at most 540 days before the rebalance date, as before.
- **dcf-threshold's age bound.** A row it reads is readable under lr-2 and has a period end at most 540 days before the rebalance date, as before.
- **The pairs cost cap.** A candidate's cost tier reads its latest fiscal-year market cap readable under lr-2 on 1 January of the trading year, with a period end at most 540 days before that day. The 45-day lag read a period end 45 to 540 days back.
- **Entries.** lr-1's table above, the same US rule, and three more markets and one era:

| Exchanges | Days after the period end | Eras | Source |
|---|---|---|---|
| TSXV | 120 | 140 for a period end before 2004-12-31 | NI 51-102 s. 4.2(b): the audited annual financial statements by the 120th day after the year end for a venture issuer |
| TSX | 90 | 140 for a period end before 2004-12-31 | as lr-1 |
| MEX | 120 | | CNBV Disposiciones de carácter general aplicables a las emisoras, Art. 33 fr. I(b): the annual report by 30 April; the audited annual statements follow the shareholders' meeting held within four months of the year end (fr. I(a)) |
| TLV | 90 | | Securities Regulations (Periodic and Immediate Reports) 5730-1970, reg. 7(a): the periodic report, with the audited annual statements, within three months of the end of the reporting year |

- **Canada before 2004.** NI 51-102 applies to financial years beginning on or after 1 January 2004 (the CSA's adoption notices). Before it, Alberta, British Columbia, Ontario, Québec and Saskatchewan gave 140 days for the annual statements: the BCSC's appendix to BCN 2001-44 states it for Alberta and British Columbia, and the Saskatchewan Financial Services Commission's 2004 continuous-disclosure notice for all five. A 12-month year begun before 1 January 2004 ends before 31 December 2004, hence the era's date. No provincial statute's own text was read.
- **Mexico.** The fourth-quarter report (Art. 33 fr. II, 40 business days, preliminary) carries the year's cumulative figures earlier, but the rule's text doesn't say so outright, so lr-2 takes the annual report's 30 April, 120 days for a December year end. The rule was read in the CNBV's consolidation amended to 2 July 2026; no text before the 2003 Circular was read.
- **Israel.** Read in the ISA's English translation of January 2007, which has no legal standing. The regulation's proviso can bring the deadline earlier (14 days before the general meeting, or 3 days after the auditor signs), never later. Amendments of 1996 and 2003 to regulation 7 weren't read, so an earlier deadline isn't known. A company dual-listed in the US may report under US rules instead; its TLV line still waits 90 days.

Lag rule `lr-3` (`LAG_RULES_V3`) is lr-2 with one change: a US filing date fewer than 7 days after the period end counts as no filing date. Many such dates are the vendor's placeholder, a day after the period end with an accepted time of midnight, and no company files its annual figures that fast. Of two filing dates the earliest from day 7 on is read, and a row left with none waits 105 days. The event studies that date a market cap, sector-pe-compression and the pairs universe run lr-3. An event study keeps an event whose line has no readable market cap, so a rule that hid a small company's cap until its first bar would let the event in.

Lag rule `lr-3-listed` (`LAG_RULES_V3_LISTED`) is lr-3 and one more condition: a row isn't readable before its line's first `stock_eod` bar ([Listing Date](#listing-date)). A stock screen takes this version, so a line that isn't listed yet reaches no step of it. Each row then carries two days. `public_epoch` is the day the filing rule gives, and `avail_epoch` the later of that day and the first bar. A screen reads rows where `avail_epoch` is on or before the rebalance date, and an age limit reads `public_epoch`, so a line that has only listed can't bring years-old figures in as new ones.

Results record the rule under `lag_rule`, after `signal_guard` (after `dividend_streak` in dividend-growth, `yield_guard` in rising-yield, `frequency` in low-pe, `rebalancing` in piotroski, `isin_dedup` in dogs-of-dow and `universe_rule` in the three pairs topics): `version`, `rule` (the rule in one sentence), `us` (`exchanges`, `filing_date`, `window_days` 180 and `no_date_days` 105), `markets` (one entry per exchange of the leg, in leg order, with its `days`, its `source` and, on a market that has any, its `eras`, each a `period_end_before` date and its `days`; a US exchange shows 105, the days of a row with no filing date; under lr-2, one entry per listed exchange that dated a row, by name) and `counts`. `counts.rows` is the number of distinct fiscal-year rows (symbol and period end) the rule dated in the run's caches, every fetched year and line included, and `counts.us_filing_dated` how many of them a US filing date dated (`null` on a leg outside the US). The counts cover the fetched rows, not the rows a screen read. The yield rule's dividends-paid rows (`paid_cache`) are neither dated nor counted: a screen reads one only at the period end of a row the rule dated. The block reads the screen's inputs only, so drop, ltp and both runs write the same one. From lr-3 on, `us` also holds `min_days` (7). Under lr-3-listed, `counts.held_to_first_bar` holds the rows whose line's first bar came after their public day, `counts.no_bars` the rows of lines with no dated bar, and `late_lines` each line held to a first bar on or after 2026-01-01, with that day. Under lr-2, `counts.unread` holds the rows no entry dated, per exchange, and `counts.rows` includes them. Gate 15 of `scripts/verify_floor_guard.py` refuses a committed data-checks file of a topic that writes the block when the file lacks its version's block for the exchanges it names, unless `scripts/lag_pins.json` pins that file by its sha256.

Known limits:

- **Deadlines, not filing dates.** Outside the US a row is read on its market's deadline, whatever day the company published. A company that reports early is read later than its figures were public, and one that reports late is read before they were. An extension a company is granted is read the same way: SIX's one month on application, and the 120 days LODR Regulation 33(3)(d) gives an entity whose resolution plan was approved in the year's last quarter.
- **US rows with no filing date** wait 105 days, the deadline of a filer neither large accelerated nor accelerated plus the extension. A larger filer's 10-K is due sooner, so its undated row is read later than its figures were public. A foreign private issuer's Form 20-F is due within four months (General Instruction A.(b)), about 135 days with Rule 12b-25, so its undated row is read up to about 30 days early. A filing date more than 180 days after the period end isn't read: that row is read at 105 days, before its filing.
- **A filing on the rebalance date** is read that day. The published runs enter at the next close, after the filing. Under `--no-next-day` the entry is that day's close, and a filing made after the close comes later than the entry.
- **Month rules as days.** A deadline set in months is stored as days counted from a 31 December year end: 60 for two months, 90 for three and 120 for four. Other year ends, and a 31 December one in a leap year, can fall due later, by up to 2 days for two or three months and 3 days for four (123 days after 30 June). On a grid that rebalances on the 1st of a month, a row whose year ends on a month end is still never read before its deadline day. A 52- or 53-week year end, or `52-week-high/screen.py` run on another day, can be read up to 3 days early.
- **ASX at 60 days.** ASX's two months are counted as 60 days from a 31 December year end. Most ASX entities have a 30 June year end, whose preliminary final report is due 62 days later, on 31 August, so on the ASX leg such a row is readable 2 days before its deadline day. No 1st-of-month grid reads it early, but `screen.py` run on 29 or 30 August does.
- **Segments the exchange codes don't name.** The vendor's exchange code says where a line trades, not which segment it sits in, so lr-1 reads every line of a leg at its main market's count. Four segments have a longer deadline, and how many lines each puts in its leg isn't measured:
  - **LSE (the UK leg): AIM.** An AIM company publishes its audited annual accounts within six months (AIM Rules for Companies, Rule 19). AIM lines trade in pence, so the leg's GBp rule keeps them, and an AIM row is read at 120 days, up to about two months before its deadline.
  - **XETRA (the Germany leg): the Open Market.** Its lines aren't on a regulated market, so the WpHG's four months don't bind them. Deutsche Börse's pages give a Scale company six months for its audited annual accounts (the rule text wasn't read), and the rest of the Open Market sets no deadline at all, so no day count is safe for them. The leg's domicile rule keeps a German company's Open Market line.
  - **SAO (the Brazil leg): foreign issuers.** CVM Resolution 80 Art. 27 § 2 gives a foreign issuer four months, so its row is read at 90 days, up to a month early.
  - **JNB (the South Africa leg): the general segment.** From 23 September 2024 an issuer in the JSE's general segment (outside the FTSE/JSE All Share Index) needn't release results within three months (2.63(a)), and its first required release is the annual report, within four months (6.44). Its row is read at 90 days, about a month before that deadline, and on 52-week-high's quarterly grid that moves a year end in March, June, September or December to an earlier rebalance.
- **The eras as written.** Each era holds what its text says, and no other change of deadline is read. SES's era is set by the day a year began, and lr-1 dates it by period end, so a year longer than twelve months (a 53-week year among them) that began before 2003 and ended on or after 31 December 2003 is read at 60 days, up to 30 days before its deadline, and a year shorter than twelve months that began in 2003 and ended before 31 December 2003 is read at 90, later than needed. ASX's transitional Rule 4.3BA (deleted in 2010) covered financial years ending on or after 30 June 2005 and before 1 December 2006, and an ASX release of June 2006 describes a temporary 15-day extension, to 75 days, for some entities with a 30 June 2006 balance date. lr-1 reads those rows at 60 days. Temporary relief, such as SGX's in 2020, isn't read either.
- **Older rule texts.** Some rules were read only in their current form or from a date: the Securities and Exchange Act's art. 36 from 2012 (TAI and TWO rows due before then aren't established), SIX's Art. 10 for financial years from 2011, CVM Resolution 80 from 2022, the CSRC's orders from 2021, the Polish regulation from 2018, the LODR from December 2015, FSCMA from 2009, NI 51-102 from 2004, the ASX Listing Rules from 2003, Bursa Malaysia's Listing Requirements from 2006, the JSE Listings Requirements from 2010, and no European rule before the Transparency Directive's 2007. A longer deadline before those dates reads its rows early.
- **Earlier releases read late.** Some markets require a first release before the count lr-1 reads: HEL's financial statement release within three months (Supplement B rule 17(i)), STO's annual financial statement release within two months for an issuer incorporated in Sweden or listed only in Stockholm (Supplement D rules 23(ii) and 24(i); First North gives three months, and an issuer also listed elsewhere is taken to follow its home rule, though no rule quoted here says so), a STAR Market company's results flash within two months when its annual report comes later (rule 6.2.2), and TAI's 75-day statements. Those rows are read later than their figures were due.
- **Issuers on another exchange's rules.** A line whose issuer has its primary listing elsewhere follows that exchange's deadline: JSE 3.1 and 3.28, SGX Mainboard Rule 751 and ASX Foreign Exempt Listings (Rule 1.15). lr-1 reads the line's own market's count, which can come before that deadline.
- **ASX exploration entities.** Mining and oil and gas exploration entities give no preliminary final report (Rule 4.3A), so their first full-year figures come with the accounts, within three months (Rule 4.5.1). lr-1 reads them at 60 days.

---

### Listing Date

A company's fiscal-year rows can start years before its shares trade on the leg's exchange: from a prospectus, from a parent, or from its line on another market. A China A-share line of a company listed only in Hong Kong is one example, and so is Tokyo Metro, which listed in 2024. A screen that reads those rows picks a line nobody could buy, and its slot stays empty. The stock screens on lag rule `lr-3-listed` ([Filing Lag](#filing-lag)) read no row of such a line. Gate 20 of `scripts/verify_floor_guard.py` lists them, and the topics the rule doesn't apply to, each with its reason; a backtest in neither list fails.

- **The rule.** A fiscal-year row is readable from the later of its public day and the line's first `stock_eod` row. Whether a line passes is known on the rebalance date itself. Any dated row counts, whatever its price or volume. A line that has stopped trading stays, and the entry test decides on it as before.
- **Why on the rows.** A screen's steps all start from the rows it can read. With none, an unlisted line takes no part in the same-security dedup, a rank or percentile, a sector median, a signal, the minimum-name count or the top-N cut, and the next names hold their slots. A company whose preferred line isn't listed yet is held through its listed one.
- **The first row** comes from its own query over the full price history, since a topic's price cache holds only the rebalance windows. An empty result, or one the plan's row cap cut, stops the leg: a missing line would read as one with no bars.
- **What still sees every line.** The rule decides which lines are compared. It doesn't touch the steps that say what a line is or whether its data can be trusted: check M (which reads a company's other lines to repair a market cap), check T (which finds closed days from every line's bars), and the share-class rules on `profile`. sp500-survivorship's member count is index membership, listed or not.
- **Limits.** A hole in the vendor's history reads like a late listing: 159 TSX, 84 NASDAQ, 64 JNB, 57 JPX, 51 IST and 21 NYSE lines with fiscal-year rows and an ipoDate before 2026 had a first bar on or after 2026-04-01 when counted on 2026-12-26. Only the record shows it, so read the block's `late_lines` at a rerun. A reused ticker's older bars count as the line's own unless the universe rules start it later.

The committed results of these topics predate the rule, so they can hold a line before it listed until each topic's rerun.

### Dividend Yield Handling

The vendor's fiscal-year `dividendYield` is wrong on many rows, for causes DATA_QUALITY_ISSUES.md lists ("Why a vendor dividend yield is wrong, row by row"). Handling `yh-1` (`dividend_yield.py`) says what a screen does with each cause. A topic opts in at its own rerun; none has yet, and until then a topic's screen and results stay as they are. Gate 19 of `scripts/verify_floor_guard.py` lists which topics have opted in and which haven't.

| Cause | What the screen reads |
|---|---|
| `agrees`, `calendar_only`, `unchecked`, `reads_low`, `unexplained` | the vendor's yield, its count disclosed |
| `price_basis`, `share_basis`, `class_cap` | the calendar yield: the fiscal year's dividends over the close at the period end |
| `paid_basis` | the calendar yield and no payout ratio; no common dividends paid either where they are over 1.25 times the calendar's, scaled up to the usual number of payments when the year holds fewer |
| `no_price`, `cap_currency` | no yield: the row is dropped |

- **When the vendor's yield stays anyway.** The calendar has errors too, so it doesn't replace the vendor's yield when the year holds no dividend (`no_calendar`), when it holds fewer payments than the line usually makes (`few_payments`), or when it comes to over 25% (`above_ceiling`). Such a row is counted as `guarded`, and its yield is still suspect.
- **The usual number of payments** is the median count over the line's `agrees` years, for a line with 3 or more of them; any other line has no such test. It reads later years too. It judges whether the calendar is complete, so a past screen's yield can change when the line gains a year.
- **A dropped row stays the line's latest row, with no yield.** The screen doesn't fall back to an older year. A screen that keeps a line with no yield must also test `yield_action`.
- **Record.** The results file's `yield_handling` block holds the rule, the counts per cause for the leg's rows and for the picks, and a `review` list of picks to check by hand: every `share_basis` and guarded row, and a `reads_low` row read as an earlier year, since it can fake a rise.
- **What it can't fix.** A price restated for a demerger still reads `agrees`, and an `unchecked` yield has nothing to test it.

To opt in, a topic's fetch takes one `YieldHandling`, with no default so that a caller without one stops, and calls `fetch` and `apply` on it, its screen passes each pick's fiscal-year rows to `record`, and its results carry `block()`. A topic that runs the yield rule hands it `rule_vendor_sql`, since a calendar yield disagrees with the vendor's dividends paid by design. `apply` stops the run when a yield has changed since `fetch`. What each topic needs besides:

| Topic | At its opt-in |
|---|---|
| defensive-quality | its screen keeps a line with no yield, so it also leaves out `yield_action = 'drop'`; the yield rule |
| dividend-coverage | `cash="cashflow_cache"`; its live screen has SQL of its own |
| dividend-sustainability | `cash="cashflow_cache"`; a line with no payout ratio or no common dividends paid leaves the screen before scoring |
| dogs-of-dow | nothing: its live screen runs the backtest's own fetch and screen |
| high-yield, high-yield-quality | a line with no payout ratio leaves the screen; high-yield's live screen has SQL of its own |
| rising-yield | a line with no payout ratio leaves the screen; both earlier years carry `vendor_yield` and `yield_action`; the hand list is compared with `vendor_yield`; the yield rule |

## Rebalancing Frequencies

All backtests support four rebalancing frequencies via the `--frequency` CLI flag. Each strategy documents its canonical frequency (the one used in blog posts).

| Frequency | Periods/Year | Typical Use Case | Turnover | Transaction Cost Impact | Data Requirement |
|-----------|------------:|------------------|----------|------------------------|------------------|
| **Monthly** | 12 | Momentum, technical signals, mean reversion | Very high (12× annual) | Significant drag on returns | Needs monthly or daily price updates |
| **Quarterly** | 4 | Earnings-driven signals, moderate turnover | Moderate-high (4× annual) | Moderate drag | Works well with quarterly filers (US stocks) |
| **Semi-annual** | 2 | Quality/value hybrids (QARP default) | Moderate (2× annual) | Low-moderate drag | Annual statements sufficient |
| **Annual** | 1 | Deep value, fundamental (Piotroski default) | Low (1× annual) | Minimal drag | Aligns with annual filing schedule |

**Trade-offs:**
- **Higher frequency:** Fresher signals (captures trends faster), but higher transaction costs and turnover often reduce after-cost returns
- **Lower frequency:** Lower costs and tax-efficient, but slower to adapt to changing fundamentals

**Academic evidence:** Vanguard research (2025) found annual rebalancing delivers +51 basis points risk-adjusted benefit vs daily rebalancing for typical factor strategies, primarily due to lower transaction costs outweighing signal staleness.

**Sensitivity testing:** Each strategy reports results at all supported frequencies to demonstrate the impact of rebalancing choice. Turnover and transaction cost drag are reported separately for transparency.

### Run Window

A topic on the run window runs to the latest data: defensive-quality, cyclical-timing, deleveraging, asset-growth, fcf-conversion, 52-week-high, dividend-growth and rising-yield so far. Every other topic still ends its grid in a typed year. The code is `data_utils.RunWindow`, and the CLI flags come from `cli_utils.add_end_date_arg`.

- **End date.** A run ends on the latest day before the run (UTC) that every market in it traded. A market traded on a day when its benchmark has a bar and each of its exchanges traded at least half its usual count of lines: the lines with volume above zero, against their median over the previous 21 days. FMP writes holiday rows with copied prices and no volume, and a day still loading has too few lines.
  - The run day never counts. A market still trading already has a bar for that day before its close.
  - Every market of a multi-market run ends on the same date. A single-market run can end on a special session, such as NSE's Diwali Muhurat trading on a Sunday.
  - `--end-date YYYY-MM-DD` pins the date, and the run fails when that isn't such a day for every market. `scripts/data_end.py` prints each market's latest such day and the common one.
- **Grid.** Rebalance dates run from the start year through the last date whose execution day (the date plus the next-day offset) is on or before the end date. That date is a rebalance held to the end date when the end date is at least 7 days after it. Otherwise it's the exit of an ordinary full period, so a run never ends on a stub of a few days.
- **The partial period.** Its exit is the close on the end date, for the stocks and the benchmark, with no next-day offset and no later bar. A holding with no bar that day takes the usual missing-exit path, its last traded price under `ltp`. Costs are the full round trip, as if the book were sold at that close. A topic on the `trades` cost convention ([Transaction Costs](#transaction-costs)) charges its last rebalance's trades and no sale at the end date. The period's fraction is its calendar days from the execution day to the end date over the full period's days, rounded to 6 decimals, and the metrics use that rounded value.
- **Metrics.** Some figures include the partial period:
  - Total return, CAGR, maximum drawdown and its duration, Calmar and excess CAGR. CAGR's years are the full periods plus the fraction, over the periods per year.
  - Volatility, Sortino, VaR, CVaR, the best and worst period, the share of negative periods, the longest losing streak, skewness and kurtosis use full periods only. So do win rate, tracking error, information ratio, the capture ratios and beta. Returns over spans of different lengths don't share one standard deviation.
  - Sharpe is the CAGR less the risk-free rate, over the full-period volatility. Alpha uses the CAGRs and the full-period beta.
  - A run with no partial period gives the same figures as before.
- **Year by year.** `annual_returns` holds full years only. The final year, when it's short of a full year, is `partial_year`, with its dates and its share of a year. Counts of years use full years.
- **Results keys.** A run on the run window adds these to each market's results:
  - `end_date`, `end_date_requested` (`latest` or the pinned date), and `priced_to`, the close the last measured exit uses.
  - `data_end` and `data_end_by_market`, the markets' latest days, with `data_end_checked_at`. All three are null on a pinned run.
  - `full_periods`, `span_years` (the CAGR's years), `partial_period` and `partial_year`.
  - On every `period_data` row, `partial`, and on the partial row its `fraction`.
- **Published windows.** `--end-year YYYY` rebuilds a window the old way: a grid that ends in that year, no partial period and none of the keys above. defensive-quality's, cyclical-timing's and deleveraging's published window is `--end-year 2025`. asset-growth's published results run to 2026-11-09 (`--end-date 2026-11-09`) and fcf-conversion's to 2026-11-12 (`--end-date 2026-11-12`), each with a partial final year. Those five topics' published results predate lag rule lr-2, so today's code runs the same window with new figures; the code that made the published ones is at the commit that last changed the topic's results (`git log -1 -- <topic>/results`). 52-week-high's published results run to 2026-11-19, with a partial final year; they were made under lr-1, so `--end-date 2026-11-19` runs the same window with new figures. dividend-growth's published results come from its code before the port, so no flag of the ported code rebuilds them; its rerun replaces them. rising-yield's October 2026 results come from its code before the port too, so no flag rebuilds them; `--end-year 2025` runs the port on that window.
- **Known edges.**
  - The end date's price window holds one bar. Data check T's closed-day test can't run there, and a line that prints with no volume on the end date takes the missing-exit path.
  - A market shut for the whole stub books a zero return, less costs, for it.
  - A pinned rerun reproduces a run on the same data snapshot only. The vendor's later restatements (new splits, delistings, filings) can still change it, so a gate's runs are made the same day.

---

## Portfolio Construction

### Weighting Schemes

| Scheme | Calculation | Use Case | Trade-off |
|--------|-------------|----------|-----------|
| **Equal weight** | 1/N per stock | Default for all strategies | Simple, prevents concentration, standard in academic factor literature |
| Market-cap weight | weight_i = mcap_i / Σ(mcap) | Large-cap tilt | Mimics index construction, lower turnover, concentrates in mega-caps |

**Default:** Equal weight. This is the standard approach in academic factor research because it isolates the factor effect without allowing mega-caps to dominate.

### Position Limits

| Parameter | Typical Range | Strategy Examples | Rationale |
|-----------|--------------|-------------------|-----------|
| **Min stocks** | 10-30 | QARP: 10, Low P/E: 10 | Diversification floor. Below this, portfolio is under-diversified. |
| **Max stocks** | Unlimited or fixed cap | QARP: unlimited, Low P/E: 30 | Concentration vs diversification trade-off. Unlimited allows signal to breathe. |

**Cash rule:** If fewer than `min_stocks` qualify at a rebalance date, the portfolio holds cash (0% return) for that period. This prevents under-diversified concentrated bets that violate the strategy's risk profile. Since September 2026 the rule is checked twice in the topics with a minimum book size: on the number of names that pass the screen, and on the number of those with a usable entry price. A period where enough names pass but too few can be bought is cash as well. That second check, the entry-side cash guard, reads entry prices only, never exit prices. Results produced before it averaged whatever names were priced, however few. Rerun results record `screened`, `entry_buyable` and `min_stocks` for every period, so each cash period can be traced to the screen or to the guard.

**Reading a market's result:**
- A market invested in fewer than half of its rebalance periods is too thin to test. The count is `invested_periods` against `total_rebalances`, over the whole requested window. Its CAGR mostly measures which periods cleared the floor, so it must not be read or ranked as a normal result. The second-wave topics' charts label such a market "too thin to test".
- A leg whose benchmark covers only part of the requested window (`window_truncated`: Norway, where the Oslo All-share index starts in March 2013) is counted over its measured periods instead, the rebalances on or after `measured_start`, since its CAGR covers only those. It is never ranked with full-window legs, testable or not.
- A local-currency return can't earn a ranking against SPY in US dollars. When an exchange has no local index in the data, the run uses SPY as a reference. A results file can still contain a numeric `excess_cagr` for that market. Use `chart_utils.unranked_benchmark` before interpreting the gap. Comparison charts name these markets as unranked and hatch or omit their bars.
- An excess return of less than about 0.2 percentage points a year against a benchmark, in either direction, is a tie.
- Most local benchmarks are price indices and the portfolios include dividends, so an excess against one is overstated by roughly the index's dividend yield (see [Benchmark Limitations](#benchmark-limitations)).

**Alternatives (not currently implemented):**
- Hold previous portfolio until `min_stocks` threshold met again
- Fall back to broader universe (e.g., relax one filter criterion)
- Hold benchmark proxy (e.g., SPY) instead of cash

### Turnover Calculation

**Definition:** Percentage of portfolio value replaced at each rebalance.

**Formula:**
```
turnover = Σ |new_weight_i - old_weight_i| / 2
```

Where:
- `new_weight_i` = target weight of stock i after rebalance (0 if not in new portfolio)
- `old_weight_i` = weight of stock i before rebalance (0 if not in old portfolio)
- Division by 2 avoids double-counting (a stock sold and bought back counts as 100% turnover, not 200%)

**Example:** If 40% of stocks are replaced (20% sold, 20% bought), turnover = 40%.

**Reported:** Average turnover per rebalance. Varies by frequency even with same signal (higher frequency → more turnover).

---

## Transaction Costs

All backtests include transaction costs by default (disable via `--no-costs` flag for theoretical comparison).

### Cost Model: Size-Tiered

Based on empirical trading costs in liquid markets:

| Market Capitalization | One-Way Cost | Round-Trip Cost | Rationale |
|----------------------|-------------|----------------|-----------|
| **$10 billion or more** | 0.10% | 0.20% | Mega-cap stocks: tight bid-ask spreads, high liquidity, minimal market impact |
| **$2 billion to under $10 billion** | 0.30% | 0.60% | Large-cap: moderate spreads, good liquidity |
| **< $2 billion** | 0.50% | 1.00% | Mid/small-cap: wider spreads, lower liquidity, higher impact cost |

**Application:**
- **Entry cost:** Charged on every booked name at each rebalance, whether the book already held it or not
- **Exit cost:** Charged on every booked name at the end of each period, whether the next book keeps it or not
- **Round-trip:** Entry + exit, so a name pays twice its one-way rate in every period it is booked (e.g., 0.10% + 0.10% = 0.20% a period for a mega-cap)

**Net return calculation:**
```python
raw_return = (exit_price - entry_price) / entry_price
cost_rate = tiered_cost(market_cap, fx_per_usd=get_fx_per_usd(exchanges))
net_return = apply_costs(raw_return, cost_rate)
```

**Example:** A $5B stock with +15% raw return:
- Cost tier: $2-10B → 0.30% one-way
- Round-trip cost: 0.60%
- Net return: 15.00% - 0.60% = 14.40%

**Currency.** The $2 billion and $10 billion thresholds are in USD. A fiscal-year `key_metrics` cap stays in the company's reporting currency, even when the [size floor](#security-selection) needs conversion. A call to `tiered_cost` without `fx_per_usd` compares the cap directly with the dollar thresholds. The default of 1.0 preserves the old calculation for those callers.

| Currency of the cap | Effect of skipping conversion when the tier changes |
|---|---|
| More than one unit per dollar, including JPY, KRW, INR, CNY, HKD, TWD, THB, SEK, NOK and CAD | Costs are too low and net returns too high. A ¥1 trillion holding pays 0.1% each way. At ¥150 per dollar it should pay 0.3%. |
| Less than one unit per dollar, including GBP, EUR and CHF | Costs are too high and net returns too low. An £8 billion holding pays 0.3% each way. At £0.79 per dollar it should pay 0.1%. |
| USD | No change. |

**Which runs convert the thresholds.** These topics pass `fx_per_usd` to `tiered_cost` for each exchange leg, directly or through the shared period loop.

- sector-momentum, fcf-conversion and 52-week-high already use the conversion.
- dividend-growth and rising-yield have converted the thresholds since December 2026. Their committed October 2026 results still compare local caps with dollar thresholds.
- New exchange runs of these 21 topics also convert the thresholds. Their committed results still use the old calculation.
  - 52-week-low, dividend-coverage, earnings-consistency, etf-concentration, etf-crowding, etf-rebalancing, etf-underowned
  - ev-ebitda, ev-ebitda-relative, garp, magic-formula, net-debt-ebitda, oversold-quality, owner-earnings
  - pe-compression, peg-ratio, price-momentum, price-to-book, quality-momentum, relative-strength, value-momentum

`tiered_cost` multiplies both thresholds by the rate from `costs.get_fx_per_usd`. The table in `costs.FX_PER_USD` gives a fixed, approximate number of local units per dollar. For a group of exchanges the lookup uses the highest known rate. An empty list or a list with no known exchange gets 1.0. A single rate can still misclassify holdings in a mixed book or when a company reports in a different currency from its listing. For example, a Hong Kong listing reporting in CNY gets the HKD rate of 7.8 instead of 7.25.

`magic-formula/backtest.py --global` builds one world portfolio without an exchange list. It keeps the 1.0 fallback, so the ¥1 trillion holding above still pays 0.1% each way. New per-market runs through `magic-formula/run_all_exchanges.py`, `--preset` or `--exchange` use the market's rate.

pairs-fundamentals, pairs-multi-pair and pairs-zscore already convert market caps to USD at the formation year-end rate ([Pairs Universe](#pairs-universe-rerun-topics)). They leave the thresholds in dollars. Other size-tiered topics that pass local caps without a rate still compare them with dollar thresholds.

**Cost records.** fcf-conversion, 52-week-high, dividend-growth and rising-yield record the model as `{"function": "costs.tiered_cost", "fx_per_usd": <the leg's rate>}` in `cost_model`. A `--no-costs` run writes `"cost_model": null`. The last three use each booked name's checked cap, add `"turnover": "trades"` to the model and record the one-way tier as `cost_rate` in their `--full-holdings` lists ([Data Checks](#data-checks)).

**Turnover convention (52-week-high, dividend-growth, rising-yield).** The round trip above is the house rule of the topics that charge through `costs.apply_costs`: a name the book keeps still pays an exit and an entry it never traded. 52-week-high, dividend-growth and rising-yield charge only real trades, each sized to the trade (`costs.trade_costs`, walked over each series by `costs.TradeWalk`), and record `"turnover": "trades"` in `cost_model`. Each booked series keeps its own book: the main series, and under `--exit-method both` the LTP one. A book drifts over its period, so a name ends at (1 + its return) over the book's sum of (1 + return). At the next rebalance into n names, a name in the new book trades the gap between 1/n and its drifted weight, at the new period's rate, and an entry trades the whole 1/n. A name that leaves sells its drifted weight at the rate it last carried. That rate is one period old: the new book carries no rate for a name it leaves out, whether the screen didn't pick the name or the series couldn't book it, such as a picked name with no exit price under `drop`. So the trades are those of the names a series booked: a bought name it can't book pays no entry, a held name it can't book is charged as leaving, and the `drop` series' costs read the exit side as its returns do. The cost is a fraction of the portfolio and comes off the mean return of the period that starts at the rebalance. A period in cash sells the whole book, and so does a period whose series books no name. Either way the series has no book for that period, so its row stores 0.0 and the sale is charged to the series' last invested period, whose book it sells. A cash row could not carry the sale in any case: it stores one return for both series, and the two series' sales differ. A row's stored return therefore depends on whether the next period is cash or books no name, and the second of those reads the next period's exit prices. The window's end charges no sale: the book is still held, marked at the end date. A leg whose benchmark starts after its first invested period has its first buy-in on a row the metrics don't read, since they keep only the rows with a benchmark return, so its measured figures start with the book already held. The values of `turnover` are `round_trip` (the house rule, and the meaning of a `cost_model` without the key), `trades`, and `traded` (entries and exits only), which is reserved and not built. `scripts/cost_conventions.py` recomputes a leg's rows under its own convention from its `--full-holdings` file and prints its CAGR and excess under both. A topic on the house rule stays on it until its own rerun.

**Reporting:** All published results include transaction costs (realistic). Some strategies additionally report no-cost results for academic comparison.

**Alternative models (via CLI flags):**
- `--flat-cost 0.001` - Flat 0.10% for all stocks (simplicity)
- `--no-costs` - Zero costs (academic baseline)

---

## Benchmarks

Every backtest compares the strategy portfolio to up to three benchmarks to provide context on performance.

### 1. US and Local Benchmarks

Strategies that call `get_local_benchmark` use FTSE MIB (`FTSEMIB.MI`) for Milan and TA-125 (`^TA125.TA`) for Tel Aviv. The annual return field is still called `spy`. Check the recorded benchmark before comparing runs. Older files for these markets used SPY in USD, as does Quality Momentum. Run `python3 scripts/benchmark_yield_audit.py --flags` to list the remaining USD comparisons, including standalone files.

**S&P 500 (SPY)**
- US benchmark and fallback for markets without a local index
- Available 1993-01-29 to present (33+ years of data)
- USD-denominated

**Limitation:** For non-US exchanges, SPY is USD-denominated while local strategy returns are in local currency (INR, EUR, CNY, etc.). This introduces currency effects into the comparison. See [Limitations: Currency Effects](#currency-effects).

### 2. Factor Benchmarks (Strategy-Appropriate)

Match the strategy to a factor ETF for apples-to-apples comparison:

| Strategy Type | Benchmark ETF | Ticker | History | Why This Benchmark |
|--------------|--------------|--------|---------|-------------------|
| **Value** (Low P/E, Low P/B, High Dividend Yield) | Russell 1000 Value | IWD | 2000-05-26 to present (26 years) | US large-cap value stocks. Tracks companies with low P/B and P/E. |
| **Quality** (High ROE, Piotroski, QARP) | iShares MSCI USA Quality Factor | QUAL | 2013-07-18 to present (13 years) | Stocks with high ROE, stable earnings, low debt. |
| **Small-cap** | Russell 2000 | IWM | 2000-05-26 to present (26 years) | US small-cap broad market. |
| **Momentum** | iShares MSCI USA Momentum Factor | MTUM | 2013-04-18 to present (13 years) | Stocks with strong price momentum. |

**Usage:** Included in metrics comparison if the strategy's backtest start date ≥ ETF inception date.

### 3. Regional Benchmarks (Exchange-Specific)

When testing non-US exchanges, we include the corresponding regional ETF as a third benchmark:

| Exchange(s) | Regional Benchmark | Ticker | History | Notes |
|------------|-------------------|--------|---------|-------|
| **BSE, NSE** (India) | iShares MSCI India | INDA | 2012-02-03 to present (14yr) | India large/mid-cap |
| **XETRA, FSX** (Germany) | iShares MSCI Germany | EWG | 1996-03-18 to present (30yr) | German equities |
| **SHZ, SHH** (China) | iShares China Large-Cap | FXI | 2004-10-08 to present (21yr) | China H-shares + red chips |
| **HKSE** (Hong Kong) | iShares MSCI Hong Kong | EWH | 1996-03-18 to present (30yr) | Hong Kong equities |
| **JPX** (Japan) | iShares MSCI Japan | EWJ | 1996-03-18 to present (30yr) | Japanese equities |
| **KSC, KOE** (South Korea) | iShares MSCI South Korea | EWY | 2000-05-12 to present (26yr) | South Korean equities |
| **ASX** (Australia) | iShares MSCI Australia | EWA | 1996-03-18 to present (30yr) | Australian equities |
| **LSE** (UK) | iShares MSCI United Kingdom | EWU | 1996-03-18 to present (30yr) | UK equities |
| **TSX, TSXV** (Canada) | iShares MSCI Canada | EWC | 1996-03-18 to present (30yr) | Canadian equities |
| **PAR, AMS, BRU, MIL, STO, OSL, CPH, HEL** (Europe) | Vanguard FTSE Europe | VGK | 2005-03-10 to present (21yr) | Broad European exposure |
| **Global Emerging** (fallback) | iShares MSCI Emerging Markets | EEM | 2003-04-11 to present (23yr) | Emerging markets broad |

On 2026-12-30 we checked all 16 ETFs listed above in `stock_eod`. Each had a positive `adjClose` on its listed start date and on 2026-12-29. We didn't check for gaps between those dates.

**Additional regional ETFs (to be verified):** EWT (Taiwan), THD (Thailand), EIDO (Indonesia), EWZ (Brazil), EWS (Singapore), EWW (Mexico), EZA (South Africa), KSA (Saudi Arabia). These will be added as we expand to additional regions.

**Multi-benchmark reporting:** Each backtest computes all metrics against:
1. SPY (primary, always)
2. Factor ETF (strategy-appropriate, if backtest period overlaps)
3. Regional ETF (exchange-specific, if available)

---

## Metrics Suite

Every backtest computes a comprehensive set of performance, risk, and comparative metrics. Results are organized into two tiers. A run with a partial final period splits them between all periods and full periods: see [Run Window](#run-window).

### Tier 1: Core Metrics (Always Computed)

These 17 metrics are computed for every strategy on every exchange:

#### Return Metrics

| Metric | Formula | Unit | Interpretation |
|--------|---------|------|----------------|
| **CAGR** (Compound Annual Growth Rate) | (cumulative_return)^(1/years) - 1 | % | Annualized growth rate. Primary performance metric. |
| **Total Return** | cumulative_return - 1 | % | Total growth over entire backtest period (not annualized). |

#### Risk Metrics

| Metric | Formula | Unit | Interpretation |
|--------|---------|------|----------------|
| **Max Drawdown** | min(cumulative_value / peak_value - 1) | % (negative) | Worst peak-to-trough loss. Maximum pain an investor would have experienced. |
| **Drawdown Recovery** | Periods from trough to new peak | count | How long capital was underwater. `None` if never recovered by end of backtest. |
| **Annualized Volatility** | std(returns) × √(periods_per_year) | % | Annual standard deviation of returns. Measures variability. Sample std (n-1 denominator). |
| **VaR 95%** | 5th percentile of period returns | % | Historical Value-at-Risk. "95% confidence of not losing more than X% in a period." |
| **Max Consecutive Losses** | Longest streak of negative-return periods | count | Psychological/operational risk. Longest losing run. |
| **Pct Negative Periods** | count(returns < 0) / total_periods | % | Hit rate. Fraction of periods with losses. |

#### Risk-Adjusted Metrics

| Metric | Formula | Benchmark | Interpretation |
|--------|---------|-----------|----------------|
| **Sharpe Ratio** | (CAGR - Rf) / annualized_vol | >1.0 good, >2.0 excellent | Return per unit of total risk. Standard metric for risk-adjusted performance. |
| **Sortino Ratio** | (CAGR - Rf) / downside_dev | >2.0 good | Return per unit of downside risk. Only penalizes downside volatility, ignores upside. Preferred for asymmetric strategies. |
| **Calmar Ratio** | CAGR / abs(max_drawdown) | >2.0 good | Return per unit of maximum drawdown. Focuses on worst-case scenario. |

**Formulas (detailed):**

**Sharpe:**
```
annualized_vol = std(period_returns) × √(periods_per_year)
sharpe = (CAGR - Rf) / annualized_vol
```

**Sortino:**
```
downside_deviations = [min(r - Rf/ppy, 0) for r in period_returns]
downside_variance = mean(downside_deviations²)
downside_dev = √(downside_variance) × √(periods_per_year)
sortino = (CAGR - Rf) / downside_dev
```

**Calmar:**
```
calmar = CAGR / abs(max_drawdown)
```
Returns `None` if max_drawdown == 0 (all positive returns).

#### Relative Metrics (vs Benchmark)

These compare the portfolio to the primary benchmark (SPY) and optionally to factor/regional benchmarks.

| Metric | Formula | Benchmark | Interpretation |
|--------|---------|-----------|----------------|
| **Information Ratio** | mean(excess) × ppy / tracking_error | >0.5 good, >1.0 excellent | Risk-adjusted outperformance vs benchmark. Measures consistency of alpha. |
| **Tracking Error** | std(excess_returns) × √(ppy) | Lower = tracks benchmark closely | Annualized volatility of excess returns. Measures deviation from benchmark. |
| **Up Capture** | mean(port\|bench>0) / mean(bench\|bench>0) | >100% desired | Upside participation. Captures X% of benchmark's up moves. 120% = captures 1.2× upside. |
| **Down Capture** | mean(port\|bench<0) / mean(bench\|bench<0) | <100% desired | Downside protection. Captures X% of benchmark's down moves. 80% = only 0.8× downside. |
| **Win Rate** | count(portfolio > benchmark) / total_periods | >50% = more wins than losses | Percentage of periods where portfolio outperformed benchmark. |

**Formulas (detailed):**

**Information Ratio:**
```
excess_returns = [port_r - bench_r for each period]
tracking_error = std(excess_returns) × √(periods_per_year)
information_ratio = mean(excess_returns) × periods_per_year / tracking_error
```

**Up/Down Capture:**
```
up_periods = [(port_r, bench_r) where bench_r > 0]
up_capture = mean(port_r in up_periods) / mean(bench_r in up_periods)

down_periods = [(port_r, bench_r) where bench_r < 0]
down_capture = mean(port_r in down_periods) / mean(bench_r in down_periods)
```

Returns 0 if no up/down periods exist.

#### Portfolio Metrics

| Metric | Calculation | Unit | Interpretation |
|--------|-------------|------|----------------|
| **Avg Positions** | mean(stocks_held \| stocks_held > 0) | count | Average number of stocks in portfolio when invested (excludes cash periods). |
| **Cash Periods** | count(stocks_held < min_stocks) | count | Number of periods where portfolio held cash due to insufficient qualifying stocks. |
| **Invested Periods** | total_periods - cash_periods | count | Number of periods with actual stock positions. |

---

### Tier 2: Advanced Metrics (Strategy-Specific)

These metrics are computed when relevant or requested via CLI flags.

| Metric | Formula | When Computed | Interpretation |
|--------|---------|---------------|----------------|
| **Alpha (CAPM)** | α from regression: R_p - Rf = α + β(R_m - Rf) + ε | Always if benchmark available | Excess return not explained by market exposure (beta). Intercept of regression. |
| **Beta (CAPM)** | β from same regression. Also: cov(R_p, R_m) / var(R_m) | Always if benchmark available | Systematic risk vs market. β=1.0 is market-like, <1.0 defensive, >1.0 aggressive. |
| **CVaR 95%** | mean(returns \| returns ≤ VaR_95) | Always | Conditional VaR. Expected loss given we're in worst 5% of outcomes. Tail risk measure. |
| **Rolling 3-Year CAGR** | CAGR over rolling 3-year windows | If backtest ≥ 5 years | Time series showing stability over time. Helps identify regime changes. |
| **Annual Turnover** | mean(Σ\|new_wt - old_wt\| / 2) | Always | Average % of portfolio replaced per rebalance. Transaction cost driver. |
| **Decade Breakdown** | Avg annual returns per decade | If backtest ≥ 20 years | Performance across market regimes (2000s crisis, 2010s bull, 2020s, etc.). |
| **Pre/Post Publication** | Avg returns before/after strategy published | For academic strategies only | Tests if publication reduces alpha due to crowding. Example: Piotroski (2000). |
| **Skewness** | Third standardized moment | Optional | Return distribution asymmetry. Positive = more extreme gains than losses. |
| **Kurtosis** | Fourth standardized moment | Optional | Tail thickness. High kurtosis = fat tails (extreme outcomes more common). |

**Formulas (detailed):**

**Alpha & Beta (CAPM):**
```
Regression: R_portfolio,t - Rf,t = α + β × (R_benchmark,t - Rf,t) + ε_t
```
- α (alpha): annualized excess return after adjusting for systematic risk
- β (beta): slope = cov(R_p, R_m) / var(R_m)

Solved via ordinary least squares on period returns.

**CVaR 95%:**
```
VaR_95 = 5th percentile of returns
CVaR_95 = mean(returns where returns ≤ VaR_95)
```

**Rolling CAGR (3-year window):**
```
For each period t where t ≥ 3 years from start:
  rolling_cagr_t = (cumulative_t / cumulative_{t-36months})^(1/3) - 1
```

**Decade Breakdown:** (for backtests spanning 1985-2025)
- Buckets: 1985-1989, 1990s, 2000s, 2010s, 2020-2025
- For each bucket: average annual return for portfolio and benchmark, spread (portfolio - benchmark)

---

## Exchange Data Coverage

As of 2026-02-13, FMP data via Ceta Research covers **72 exchanges** globally. Data quality varies significantly.

### Classification

Exchanges are classified into three tiers based on the number of symbols with complete financial data (income + balance + prices):

- **Tier 1** (1,000+): Backtesting-ready for most strategies. Deep liquidity, good data quality.
- **Tier 2** (250-1,000): Suitable for strategies with looser filters or regional focus. Moderate depth.
- **Tier 3** (<250): Limited. Viable for niche regional strategies but low diversification.

### Tier 1: Backtesting-Ready (1,000+ Symbols)

15 exchanges with rich financial data:

| Exchange | Code | Country/Region | Symbols with Financials† | Regional Benchmark | Notes |
|----------|------|----------------|------------------------|-------------------|-------|
| **OTC** | OTC | US Over-the-Counter | 12,518 | SPY | Richest dataset but includes illiquid penny stocks. Advanced use only. |
| **NASDAQ** | NASDAQ | US Technology | 7,712 | SPY | Tech-heavy, high quality |
| **NYSE** | NYSE | US Main | 4,173 | SPY | Blue-chip focus |
| **JPX** | JPX | Japan (Tokyo) | 3,972 | EWJ | 2nd largest non-US |
| **BSE** | BSE | India (Bombay) | 3,913 | INDA | Largest Indian exchange |
| **LSE** | LSE | UK (London) | 3,410 | EWU | European financial center |
| **HKSE** | HKSE | Hong Kong | 2,703 | EWH | Asia financial hub |
| **SHZ** | SHZ | China (Shenzhen) | 2,447 | FXI | Tech/growth focus |
| **NSE** | NSE | India (National) | 2,201 | INDA | Modern Indian exchange |
| **ASX** | ASX | Australia | 2,148 | EWA | Pacific exposure |
| **SHH** | SHH | China (Shanghai) | 2,008 | FXI | Established Chinese exchange |
| **TWO** | TWO | Taiwan OTC | 1,149 | EWT (TBD) | Taiwan secondary |
| **TAI** | TAI | Taiwan (Main) | 1,033 | EWT (TBD) | Taiwan primary |
| **SET** | SET | Thailand | 1,011 | THD (TBD) | Southeast Asia |
| **KSC** | KSC | South Korea (KOSPI) | 1,009 | EWY | Korea large-cap |

† Symbols with income statement + balance sheet + price data.

### Tier 2: Solid Coverage (250-1,000 Symbols)

19 exchanges with moderate depth. Suitable for strategies with looser filters.

| Exchange | Country | Symbols with Financials | Regional Benchmark |
|----------|---------|------------------------|-------------------|
| TSX | Canada | 998 | EWC |
| TSXV | Canada Venture | 969 | EWC |
| XETRA | Germany | 958 | EWG |
| JKT | Indonesia | 887 | EIDO (TBD) |
| STO | Sweden (Stockholm) | 882 | VGK |
| PAR | France (Euronext Paris) | 809 | VGK |
| CNQ | Canada (NEO) | 702 | EWC |
| TLV | Israel | 537 | - |
| SAO | Brazil (B3) | 459 | EWZ (TBD) |
| WSE | Poland (Warsaw) | 429 | - |
| AMEX | US (mostly ETFs) | 400 | SPY |
| SIX | Switzerland | 387 | EWL (TBD) |
| SAU | Saudi Arabia (Tadawul) | 372 | KSA (TBD) |
| KOE | South Korea (KOSDAQ) | 366 | EWY |
| SES | Singapore | 315 | EWS (TBD) |
| KLS | Malaysia | 313 | - |
| OSL | Norway | 292 | VGK |
| MIL | Italy (Milan/Borsa) | 276 | VGK |
| FSX | Germany (Frankfurt) | 257 | EWG |

### Tier 3: Limited Coverage (50-250 Symbols)

39 additional exchanges with 50-250 symbols. Suitable for niche regional strategies but limited diversification.

Examples: MCX (Mexico, 239), JNB (South Africa, 225), CPH (Denmark, 186), HEL (Finland, 173), BME (Spain, 171), BRU (Belgium, 148), IST (Turkey, 143), NZE (New Zealand, 140), MEX (Mexico, 139), AMS (Netherlands, 132), VIE (Austria, 102), ATH (Greece, 94), NEO (Canada, 77), plus 26 smaller exchanges (<50 symbols).

### Exchange Selection Criteria (Per Strategy)

Not all strategies run on all 72 exchanges. Each strategy documents eligible exchanges based on:

1. **Minimum universe size:** Must have N symbols with complete financial data (typically 50-100, varies by strategy strictness)
2. **Minimum qualifying stocks:** The strategy's signal must find stocks on average across backtest periods (typically 5-10+)
3. **Data coverage period:** Must have 10+ years of historical data for statistical robustness

**Example: QARP (strict 7-factor filter)**
- Eligible: 12 exchanges (US_MAJOR, BSE, NSE, XETRA, SHZ, SHH, HKSE, KSC, ASX, plus NYSE/NASDAQ/AMEX individually)
- Excluded: TSXV (0 stocks qualify), TSX (0 stocks qualify), JPX/LSE (not yet tested)
- Reason: Stringent filters (Piotroski ≥7, ROE >15%, low D/E, moderate P/E, etc.) eliminate most stocks

**Example: Low P/E (projected, looser filter)**
- Eligible: Likely all 15 tier-1 + most tier-2 exchanges (needs verification run)
- Reason: Looser filter (just P/E <15, ROE >10%, D/E <1.0) should find stocks on most exchanges

**OTC Exchange Note:** OTC has the richest dataset (12,518 symbols) but includes many illiquid penny stocks, pink sheet stocks, and ADRs. Recommend flagging as "advanced users only" or excluding from default comparison reports. Results will be noisy and likely not investable at scale.

---

## Output Artifacts

Each strategy produces standardized result files and charts.

### Result Files

Located in `{strategy}/results/` (e.g., `qarp/results/`, `piotroski/results/`):

| File | Format | Contents | Purpose |
|------|--------|----------|---------|
| **exchange_comparison.json** | JSON | All metrics for all tested exchanges | Master metrics file. Used by chart generation scripts. Contains full metrics dict per exchange. |
| **returns_{EXCHANGE}.csv** | CSV | Period-level returns for one exchange | Columns: `rebalance_date`, `exit_date`, `portfolio_return`, `spy_return`, `stocks_held`, `holdings` (comma-separated symbols or "CASH"). Audit trail for deep-dive analysis and verification. |
| **sensitivity_{FREQUENCY}.json** | JSON | Metrics at each rebalancing frequency | Shows impact of monthly vs quarterly vs semi-annual vs annual. Used for frequency sensitivity analysis. |
| **summary_metrics.json** | JSON | Primary configuration metrics only | Quick reference. Subset of exchange_comparison.json for the canonical configuration (usually US_MAJOR at default frequency). |

**exchange_comparison.json structure example:**
```json
{
  "US_MAJOR": {
    "universe": "US_MAJOR",
    "n_periods": 50,
    "years": 25.0,
    "cash_periods": 0,
    "invested_periods": 50,
    "avg_stocks_when_invested": 44.2,
    "portfolio": {
      "total_return": 425.67,
      "cagr": 9.96,
      "max_drawdown": -28.54,
      "max_drawdown_recovery": 8,
      "annualized_volatility": 15.23,
      "sharpe_ratio": 0.523,
      "sortino_ratio": 0.745,
      "calmar_ratio": 0.349,
      "var_95": -12.34,
      "max_consecutive_losses": 3,
      "pct_negative_periods": 28.0
    },
    "spy": { ... same fields ... },
    "comparison": {
      "excess_cagr": 2.32,
      "win_rate": 56.0,
      "information_ratio": 0.421,
      "tracking_error": 8.34,
      "up_capture": 98.5,
      "down_capture": 87.2,
      "beta": 0.92,
      "alpha": 1.45
    },
    "annual_returns": [
      {"year": 2000, "portfolio": 12.34, "spy": -10.50, "excess": 22.84},
      {"year": 2001, "portfolio": -5.23, "spy": -11.89, "excess": 6.66},
      ...
    ]
  },
  "BSE": { ... same structure ... },
  ...
}
```

### Charts

Located in `{strategy}/charts/`:

**Per-exchange charts:**
- `{exchange}_cumulative_growth.png` - Line chart showing growth of $10,000 invested over time (portfolio vs SPY benchmark)
- `{exchange}_annual_returns.png` - Grouped bar chart of year-by-year returns (portfolio vs SPY)

**Cross-exchange comparison charts:**
- `comparison_cagr.png` - Horizontal bar chart of CAGR by exchange, sorted descending, with SPY reference line
- `comparison_drawdown.png` - Horizontal bar chart of max drawdown by exchange
- `comparison_sortino.png` - Sortino ratio by exchange (NEW with Tier 2 metrics)
- `comparison_capture.png` - Scatter plot: up_capture (x-axis) vs down_capture (y-axis), exchanges as labeled points. Ideal zone = upper-left quadrant (high up capture, low down capture). (NEW with Tier 2 metrics)

**Chart specifications:**
- DPI: 200 (high-res for blog embedding)
- Format: PNG with white background
- Dimensions: 12×6 for line charts, 10×7 for bar charts, 10×10 for scatter
- Footer attribution: "Data: Ceta Research | {strategy}, {rebalance frequency}, equal weight, {date range}"

---

## Risk-Free Rate

**Default:** Fixed 2.0% annual (configurable via `--risk-free-rate` CLI flag)

**Usage:** Used in:
- Sharpe ratio denominator
- Sortino ratio denominator
- CAPM alpha calculation (R_p - Rf = α + β(R_m - Rf))

**Rationale for 2% default:**
- Approximate long-term average of 3-month US Treasury bills (1990-2020)
- Conservative for modern low-rate environment (2010-2021 had 0-0.5% T-bill rates)
- Avoids external API dependency for simplicity

**Period adjustment:** For sub-annual rebalancing, the annual rate is divided by `periods_per_year`:
- Annual: use 2.0% directly
- Semi-annual: use 2.0% / 2 = 1.0% per period
- Quarterly: use 2.0% / 4 = 0.5% per period
- Monthly: use 2.0% / 12 = 0.167% per period

**Future enhancement:** Integrate historical 3-month Treasury bill rates from FRED API (series: TB3MS, available 1934-present). This would use the actual risk-free rate for each backtest period, improving Sharpe/Sortino precision. When implemented, both fixed (2%) and historical Sharpe ratios will be reported.

**CLI examples:**
```bash
# Conservative: assume 0% risk-free rate (all returns are "excess")
python3 qarp/backtest.py --risk-free-rate 0.0

# Historical average
python3 qarp/backtest.py --risk-free-rate 0.02

# Higher-rate environment (2022-2024)
python3 qarp/backtest.py --risk-free-rate 0.04
```

---

## Limitations

### Survivorship Bias

**Status:** Not removed. The data holds almost no company that stopped trading before 2015 (US) or 2020 (other markets), so earlier years are measured on survivors whatever the exit rule. After those dates it's partly mitigated: for selection in most topics, and for exits in results produced with last-traded-price exits.

**What the data holds (measured 2026-10-13).** We counted the symbols in the daily price table (`stock_eod`) that have a full year of price bars in 2004, by the year of their last bar:

| Market | Still trading | Last bar 2020-2025 | Last bar 2015-2019 | Last bar before 2015 |
|---|---:|---:|---:|---:|
| US | 3,707 | 470 | 174 | 10 |
| Japan (JPX) | 1,916 | 109 | 0 | 0 |
| UK (LSE) | 416 | 121 | 0 | 0 |
| India (NSE) | 465 | 47 | 0 | 0 |
| Hong Kong (HKSE) | 545 | 31 | 0 | 0 |
| Canada (TSX) | 300 | 53 | 0 | 0 |
| Germany (XETRA) | 284 | 45 | 0 | 0 |

Of the 4,361 US symbols that traded through 2004, 10 (0.2%) have a last bar before 2015. In the six other markets none ends before 2020. The vendor's delisted-company list, as we hold it, has 10,012 symbols, and only 25 US and 11 non-US ones were delisted before 2015. Companies are acquired, go bankrupt or delist every year, so a complete record would hold many such symbols for 2005-2014. Ten in the US and none in six other markets means the record of them is missing.

What follows from that:
- Every result for 2000-2014 in the US, and for 2000-2019 in the other markets, is measured on companies that survived at least to 2015 or 2020. A screen run for 2003 can only pick companies that were still trading more than a decade later. Survivor-only data usually overstates returns. The size of the effect here isn't measured.
- Last-traded-price exits can only capture a company that stopped trading from about 2015 in the US and 2020 elsewhere. Before that there is almost no such company in the data to exit.
- The US count for 2015-2019 (174) is well under the one for 2020-2025 (470), so the record for those years may be partial too. Not established.
- The price-table count covers the US and six other markets. The other markets weren't counted one by one; for them the delisted-company list (11 non-US symbols delisted before 2015) is the evidence.
- Whether older delistings can be loaded is being investigated. We haven't established whether they're missing at the vendor or only from our copy.

**Selection:** Companies that were acquired, went bankrupt or otherwise stopped trading from about 2015 (US) or 2020 (other markets) on are in the data, though the US record for 2015-2019 may be partial (above). In most topics such a company can be picked at any rebalance date before it stopped trading. A company that stopped trading earlier is almost never in the data and can't be picked in any year. dcf-discount, defensive-quality, pairs-zscore, pairs-multi-pair and pairs-fundamentals used to go further, filtering the universe to currently active listings (`isActivelyTrading = true`), which excluded every delisted name in every year. Their October 2026 reruns removed that filter; in these five backtests the field is now read only to break ties in the same-ISIN dedup (the current-day screens of the three pairs topics still filter on it; defensive-quality's runs the backtest's own screen). The three pairs topics rebuild the universe each year from what was listed and traded in the formation year (see [Pairs Universe](#pairs-universe-rerun-topics)), so a name that later stopped trading is a candidate in the years it was listed. That removes the size look-ahead. Survivorship is reduced, not fixed: in the years the data doesn't cover, these topics are still measured on companies that survived. The US leg of dogs-of-dow still ranks today's Dow 30 members in every year, a survivorship bias of the kind the removed filter carried.

**Exits:** The exit price is the first price in the 10-day forward window after the exit date. Under `--exit-method ltp`, a holding with no price in that window (delisted, acquired, or a coverage gap) exits at its last traded price: the last `adjClose`, cleaned by the same oscillation filter as the topic's other prices, after its entry bar and on or before the exit date, or on or before its delisting date plus 7 days if that's earlier. A delisting more than 30 days before the entry bar belongs to an earlier holder of the ticker and is ignored. A holding with no bar in that window is still dropped, and the period return is the average of the rest. A filled exit goes through the same entry floor, return cap (where a topic has one) and costs as any other. The data-checks topics apply no cap to fills and list each fill above +100% or below -50% in the `ltp` block ([Data Checks](#data-checks)). Because the data holds almost no company that stopped trading before 2015 (US) or 2020 (other markets), a fill in an earlier year is seldom a recorded delisting. It can be a suspension, a gap in the price rows or a delisting the list doesn't hold. LTP is wired into the periodic-rebalance portfolio backtests (75 topics). The three pairs topics are different: a pair is one position, and when one leg stops trading both legs close at the last bar both traded, with the same delisting bound. pairs-fundamentals takes all three methods through a pair-level helper, where `drop` drops the pair from the year. pairs-zscore and pairs-multi-pair accept only `ltp`, so there is no drop book. Their universe is rebuilt each year (see [Pairs Universe](#pairs-universe-rerun-topics)), so a pair can hold a company that later stopped trading, within the same data gap. Event studies use their own return windows and aren't covered here.

`--exit-method drop|ltp|both` picks the rule, and `ltp` is the default. Rerun topics carry `"exit_method": "ltp"` in their results. A committed results file with no `exit_method` key used drop exits: it predates the change, until its topic is rerun, or it is one of the 13 Norway legs rerun with `--exit-method drop` in October 2026 (below). `drop` is the old rule, which drops every holding without an exit price. It doesn't reproduce old numbers, because selection changed at the same time (see [Reproducibility](#reproducibility) and the listing rules under [Universe Construction](#universe-construction)). `both` publishes the drop numbers and reports the LTP numbers beside them.

**Which results use it:** a topic rerun with last-traded-price exits writes `"exit_method": "ltp"` in its results JSON and lists every fill (symbol, entry bar, last bar, price, delisting date) under the `ltp` key. The first wave is cyclical-timing, asset-growth, fcf-conversion, cash-conversion and graham-net-net. The second wave is deleveraging, fcf-compounders, fcf-yield, revenue-accel, dividend-sustainability, price-to-sales, dogs-of-dow, low-debt, dividend-growth, pe-mean-revert, rising-yield and graham-number. The third is 52-week-high, dcf-discount, defensive-quality, pairs-fundamentals, pairs-zscore and pairs-multi-pair (the pairs topics list each pair closed at its last common bar). Those twenty-three topics' results carry `"exit_method": "ltp"` (all but pairs-multi-pair's `diversification_analysis.json`, a summary table of its US `ltp` run). A results file with no `exit_method` key used drop exits, and that's every other topic's committed results until it's rerun.

The third wave also reran the Norway (OSL) leg of 13 other topics: earnings-consistency, etf-rebalancing, etf-underowned, ev-ebitda, ev-ebitda-relative, garp, oversold-quality, pe-compression, peg-ratio, price-momentum, price-to-book, relative-strength and value-momentum. Their other markets weren't rerun and use drop exits, so the Norway leg was run with `--exit-method drop` to stay comparable with them. It ran on each topic's own code, which has no listing rule keys and, in these 13 topics, no same-ISIN dedup, so the records carry neither `exit_method` nor the listing keys. What it repaired is the period accounting: see "The Norway repairs" below.

Rules that still apply:
- Holdings with a period return above `max_single_return` are dropped (200% in most topics, 300% in small-cap, small-value and trending-value; qarp, low-pe and sector-correlation apply no cap), while losses of any size are kept. This can remove genuine acquisition premiums, filled exits included. The data-checks topics apply no cap and keep every return; their fills drop a line's zero-volume rows first when it traded after the entry bar, and fills above +100% or below -50% are listed for review ([Data Checks](#data-checks)).
- Under `ltp`, a holding whose trading stopped before its price reached zero exits at its last trade, not at -100%, so a total loss is understated wherever trading stopped first.
- The delisting bound needs a delisting record. Most LSE fills have none, so there the window runs to the exit date.
- If every holding in a period ends up without an exit price or trips the return cap (where a topic has one), the period records 0% and is counted as a cash period. Under `ltp` a period whose names all lost their exit prices can count as invested, not cash, because fills give it holdings and the cash and invested counts read `stocks_held`.

**Direction:** Strategy-specific. Measured 2026-10-09 on eight legs with both methods in one run, on the books before the listing rules, ISIN dedup and graham-net-net's NCAV currency fix (so the graham-net-net figures describe books that no longer exist), the largest moves were -0.99pp CAGR (graham-net-net, LSE), +0.72pp (52-week-high, US) and -0.59pp (graham-net-net, US). Distress and net-net books lose, because their dead names were real losses. US momentum gains, because acquired names that sat flat through bad quarters count under LTP. History in DATA_QUALITY_ISSUES.md (Exit-side survivorship).

Measured again 2026-10-13 on the 96 market legs of the first six second-wave topics (deleveraging, fcf-compounders, fcf-yield, revenue-accel, dividend-sustainability and price-to-sales), with both methods on identical selection in one run per leg: the exit rule moved CAGR by 0.14 points or less on 93 legs. The three larger moves were revenue-accel Germany +0.45 points (7 exits filled), price-to-sales China +0.26 (6) and revenue-accel Singapore -0.21 (1, in a market too thin to test). By topic the range was -0.13 to +0.08 points for deleveraging, -0.12 to +0.14 for fcf-compounders, -0.14 to +0.09 for fcf-yield, -0.09 to +0.08 for dividend-sustainability, -0.10 to +0.26 for price-to-sales and -0.21 to +0.45 for revenue-accel. 142 exits were filled at a last traded price and 1 stayed unpriced. All 27 US fills were priced at a last bar in 2017 or later. Of the 115 outside the US, 89 were priced at one in 2021 or later. The other 26 (17 of them on China legs) have no delisting recorded at the time of the fill. They may be suspensions, gaps in the price rows or delistings the list doesn't hold; that wasn't checked symbol by symbol.

The other six second-wave topics (low-debt, dividend-growth, graham-number, pe-mean-revert, rising-yield and dogs-of-dow, 93 market legs) were measured the same way: the exit rule moved CAGR by 0.14 points or less on 86 legs. The seven larger moves were dogs-of-dow Shenzhen +0.46 points (2 exits filled, both of 000002.SZ), graham-number Singapore -0.29 and low-debt Singapore -0.27 (1 each, the same stock, HKB.SI, bought in 2024; the low-debt leg is too thin to test), dividend-growth China +0.21 (1, in a market too thin to test), pe-mean-revert Canada +0.19 (6), pe-mean-revert Hong Kong +0.19 (2) and pe-mean-revert India -0.19 (4). By topic the range was -0.27 to +0.07 points for low-debt, -0.14 to +0.21 for dividend-growth, -0.29 to +0.12 for graham-number, -0.19 to +0.19 for pe-mean-revert, -0.10 to +0.12 for rising-yield and -0.12 to +0.46 for dogs-of-dow. 230 exits were filled at a last traded price and none stayed unpriced. Of the 60 US fills, 59 were priced at a last bar in 2017 or later and one at a bar in May 2016. Of the 170 outside the US, 134 were priced at one in 2021 or later. The other 36 (26 of them on China legs) have no delisting recorded at the time of the fill, with the same possible causes, and weren't checked symbol by symbol either.

The third wave was measured the same way where a drop book exists: 52-week-high (18 legs), dcf-discount (16), defensive-quality (17) and pairs-fundamentals (15), 66 legs. The exit rule moved CAGR by 0.14 points or less on 63 of them. The three larger moves were pairs-fundamentals China +0.28 points (one pair, closed at its last common bar on 2015-12-18, when trading in one leg, China Vanke, was suspended; it wasn't a delisting, and the pair couldn't have been closed at that price), 52-week-high Japan -0.21 (15 exits filled) and dcf-discount US +0.17 (7). By topic the range was -0.21 to +0.05 points for 52-week-high, -0.10 to +0.17 for dcf-discount, -0.07 to +0.08 for defensive-quality and -0.10 to +0.28 for pairs-fundamentals. 245 exits were filled at a last traded price (176 holdings in 52-week-high, 50 in dcf-discount, 15 in defensive-quality and 4 pairs in pairs-fundamentals) and 8 stayed unpriced, all in 52-week-high. Of the 74 US fills, 68 were priced at a last bar in 2017 or later. The other six are four 2016 bars (three in 52-week-high, one in dcf-discount) and two older ones in 52-week-high: UB in November 2008, with a delisting record dated 2021, and BNI in February 2010, delisted that day, one of the 25 US delistings before 2015 that the list holds. Of the 171 fills outside the US, 149 were priced at a last bar in 2021 or later. The other 22 (17 of them on China legs) carry no delisting record, with the same possible causes. pairs-zscore and pairs-multi-pair have no drop book, so there is no exit-rule effect to measure: a pair closes at the last bar both legs traded either way.

**What moved the second wave's numbers.** The published files of its twelve topics were written between March and August 2026. They predate the entry-side cash guard (September 2026, see [Position Limits](#position-limits)), the fix to the price oscillation filter (August 2026), the deterministic tie-breaks, the listing rules and the same-ISIN dedup, and seven of the twelve also predate a selection rule of their own ([Filing and Selection Rules](#filing-and-selection-rules-rerun-topics)). The exit rule is the one change measured alone, and it moved no leg by more than 0.46 points (ranges above), so the larger moves come from the others. The files show two of those directly:
- The cash guard. In the first six topics' new files 348 of 2,041 cash periods are periods where 10 or more names passed the screen and fewer than 10 could be bought. In the other six topics' files it's 128 of 755. The published code stayed invested through periods like those, on whatever was priced. dogs-of-dow's floor is 5 names, not 10, and none of its 30 cash years is a guard year.
- The listing rules. German and Swiss legs go to cash for years. deleveraging's Germany leg is in cash for 26 of 103 quarters and its Switzerland leg for 33, from none in the published files; in 25 and 21 of those quarters fewer than 10 home-country names passed the screen. In dividend-growth the years with fewer than 10 names passing went from 7 to 16 of 25 in Germany and from 7 to 13 in Switzerland, while in its other 12 markets they're exactly the published cash years.

The selection rules are a third cause in the seven topics that have one. The result files can't isolate them, because every leg ran on the fixed code only. Where a figure below is credited to a fix, it comes from a replay of the screen with and without the fix, made on the warehouse before the rerun. A replay isn't a backtest. For the six topics rerun last (price-to-sales' rule is sized in DATA_QUALITY_ISSUES.md):
- rising-yield: the fix is the main driver. Cash years went from 65 to 227 of 425 market-years, CAGR fell in 15 of 17 markets, and nine of the 17 became too thin to test. By the replay about 123 of the 162 added cash years come from the fix and about 36 would have appeared without it. The replay modelled a draft of the fix that kept the published screen's bound on the fiscal year, so for a company with a March year-end, common in India and Japan, it tested an older fiscal year than the rerun did. Its cash years differ from the rerun's in 9 of 17 markets and its counts by up to 2 a market, and it says least about India and Japan.
- graham-number: its two rules replaced books that had been ranked on mixed units and old filings. The US leg went from 7.01% to 11.80% a year with no cash year in either file; by the fix's screen check, 71 of the 750 top-30 slots the old screen picked survive the fix, and the new file counts 2,762 cross-currency depositary-receipt line-dates dropped over the 25 rebalances. The UK leg went from 5 cash years to none now that pence-quoted lines can pass, and South Africa from 25 cash years to 7. The US figure can't be read as a stock result yet: tickers in the mutual-fund format are among the ten cheapest names its file records in every year from 2014, and no run has left funds out (DATA_QUALITY_ISSUES.md).
- pe-mean-revert: cash years went from 76 to 136 of 325 market-years. By the replay the fix replaces 760 of 5,501 top-30 slots (13.8%) and accounts for 5 of the 60 added cash years (China 2, Germany 1, Sweden 2). In the replay without the fix, 17 of the other 55 are cash-guard years and 34 fail the screen count on the German, Swiss and UK legs, where the listing rule is the evident cause. The last 4 (Taiwan 2012; Sweden 2007, 2012 and 2014) fail the screen count on legs with no listing rule and no twin removed, so they come from data revised since August or another code change, not determined which. The dedup decides none of the 60.
- low-debt: the fix mostly widens books. The US leg holds 232.4 names on average against 196.0, and its CAGR went from 7.57% to 7.64%. By the replay the fix changes the cash-year count in 3 of 15 markets (Germany 8 to 6, Canada 3 to 2, South Africa 25 to 22). The moves above 2 points (Germany -2.55, Sweden -2.68, Switzerland -5.85) come mostly from elsewhere: 40 market-years went from invested to cash across the topic, 31 on the cash guard and 9 on the screen count, all 9 on the German and Swiss legs, and Germany's book is about half its published size (22.1 names against 41.9).
- dividend-growth: by the replay the fix alone sends three market-years to cash (Germany 2024, Sweden 2023, Switzerland 2021) and none out. The moves above 2 points come mostly from the other changes: Germany's (-5.01) from the listing rule, Switzerland's (-2.38) from the listing rule and the cash guard together, Sweden's (-2.32) from the cash guard in three years and the fix in one. All three legs are now too thin to test, so those figures mostly measure years going to cash, not the screen.
- dogs-of-dow: books that were short are full. Average lines held when invested rose on all 16 non-US legs (3.6 to 9.8 in the published files, 9.3 to 10.0 now). A line now needs an entry price to take a blue-chip slot, and the new files count 29,990 line-years that took none for want of one and 73 above the size ceiling, 71 of them in Japan. Five legs moved by more than 2 points (UK +5.61, South Africa -3.77, Germany +2.94, Canada +2.73, India on BSE -2.10). On the German, Swiss and UK legs the files can't split the size rule from the listing rule and the dedup. Two of the fuller books aren't ordinary blue chips: the UK's, the largest move, holds four preference-share lines in 52 of its 250 slots, and Canada's holds preferred-share lines in 96 of 249. Four of the topic's published per-market files (Germany, Switzerland, South Africa and Saudi Arabia) were never committed to this repository; their published figures come from the same April 2026 run as the 13 that were.

Inside fully invested periods the files can't separate the dedup, the price-filter fix, the tie-breaks, a topic's selection rule and data revised since the published run, so that part of each move isn't attributed. 61 of the second wave's 189 legs are invested in fewer than half their periods (for a Norway leg, its measured periods) and are too thin to test: 37 of the first six topics' 96, 17 of them in fcf-compounders, and 24 of the other 93 (rising-yield 9, dividend-growth 7, pe-mean-revert 5, low-debt 2, graham-number 1, dogs-of-dow none). 16 of those 24 were invested in at least half their periods in the published files and became too thin in the rerun: Germany, Sweden, Switzerland, Australia, Korea, South Africa, Singapore, Brazil and Thailand in rising-yield; Germany, Sweden and Switzerland in pe-mean-revert and again in dividend-growth; Singapore in low-debt. Four of the 24 have no invested period at all (South Africa in dividend-growth and in rising-yield, Singapore in rising-yield, France in graham-number). Each topic's README has its own numbers under "Rerun October 2026".

**What moved the third wave's numbers.** Its published files were written between March and June 2026: 52-week-high in June, dcf-discount in May (Australia and Brazil in March), defensive-quality in April (its China SHZ+SHH file in March) and the three pairs topics in March. All of them predate the entry-side cash guard, the fix to the price oscillation filter, the deterministic tie-breaks, the listing rules and the same-ISIN dedup, and each also predates its topic's own changes ([Filing and Selection Rules](#filing-and-selection-rules-rerun-topics), [Pairs Universe](#pairs-universe-rerun-topics)). Every leg ran on the fixed code only, so where a figure below is credited to one change, it comes from a replay of the screen made on the warehouse before the rerun, not from a backtest.
- 52-week-high: CAGR fell in 10 of 18 markets and rose in 8, and moved by more than 2 points in 10. The US went from 12.52% to 4.57% a year (from 4.51 points ahead of SPY to 3.45 behind), Japan from 8.43% to 2.56% (now behind the Nikkei 225), and Germany's lead over the DAX became a tie (-0.11 points). The US had no cash quarter in either file, so its move is the book. By the replay the price basis alone changes 45.4% of the invested slots across the 18 legs (76.8% in the US), and the traded-bar rule changes 4.2% of holdings, mostly fund lines and suspended shares that sat on their high. The end of the 5-day look-ahead acts on the same quarters and isn't measured. The entry-side cash guard decides 14 of the 184 cash quarters. No market is too thin to test.
- dcf-discount: of the 14 markets its comparison post covers, 10 beat their index, the US ties (+0.12 points, published +0.58), India trails, Saudi Arabia is measured against the S&P 500 in USD, and Switzerland is too thin to test, in cash in 17 of 25 years against 3 in the published file. By the replay the latest-filing rule alone takes Switzerland from 5 cash years to 12 and the cap to 17, both through the cash guard on a universe of Swiss companies only. Across the 16 legs 35 years went from invested to cash, 26 of them on the guard. CAGR moved by more than 2 points in 4 legs (Switzerland -3.84, Hong Kong -2.07, Saudi Arabia +2.44, Brazil -7.80).
- defensive-quality: 42 market-years went from invested to cash, 31 on the cash guard and 11 on the screen count, all 11 on the UK and German legs under the listing rule. The UK fell from 11.19% to 5.73% with 7 new cash years. Five of its 17 files are too thin to test: Switzerland and Malaysia newly, Taiwan, Sweden and South Africa already.
- The pairs topics: every market trails its benchmark in both vintages, except South Africa in pairs-zscore, which went from 27.94% to -0.55% against the S&P 500 in USD. Its published file held four years above +100% for a market-neutral book; the new one forms 0 to 2 pairs in 9 years and is in cash in them. CAGR moved by more than 2 points in 4 of the 15 pairs-fundamentals markets, 3 of the 12 pairs-zscore markets and 4 of the 12 pairs-multi-pair markets, and changed sign in 10 of the 15 pairs-fundamentals markets (China's change rests on the one suspension fill above). The result files can't split a move between the universe, the halved cost charge, the dollar cost tier and the other fixes, because the old files record no pairs.

10 of the third wave's 90 legs are invested in fewer than half their periods and are too thin to test: dcf-discount Switzerland; defensive-quality Taiwan, Switzerland, Sweden, Malaysia and South Africa; pairs-fundamentals South Africa, Thailand, Switzerland and Singapore. Four of them became too thin in the rerun (dcf-discount Switzerland, defensive-quality Switzerland and Malaysia, pairs-fundamentals South Africa), and three pairs-fundamentals markets that were too thin in the published files are testable now (UK, Taiwan and Germany). defensive-quality's November 2026 rerun under its universe rules made Germany and Korea too thin as well. Each topic's README has its own numbers.

**The Norway repairs.** Norway's benchmark, the Oslo All-share index (`^OSEAX`), starts in 2013. The published Norway records of the 13 topics named above measured returns only from 2013 or 2014, while their cash counts often covered rebalances back to the topic's start (2000, or 2005 in the two ETF topics). They carried no `total_rebalances`, so the two populations couldn't be told apart, and 8 of them had a negative `invested_periods`. The new records count cash and invested periods over all rebalances, carry `total_rebalances`, and state in `window_label` and `window_truncated` that their metrics cover 2013 or 2014 to 2025. Returns are unchanged in 7 of the 13 (earnings-consistency, etf-underowned, ev-ebitda-relative, oversold-quality, pe-compression, price-momentum, value-momentum) and changed in 6, from the entry-side cash guard, the price-filter fix, the tie-breaks and data revised since the published run, not separated: garp fell from 9.24% to 3.56% a year (12 measured quarters are now guard cash), ev-ebitda rose from 11.15% to 12.83%, etf-rebalancing from 15.78% to 16.29%, price-to-book from 13.61% to 13.79% and relative-strength from 9.23% to 9.39%, and peg-ratio fell from 13.78% to 13.53%. Counted over their measured periods, 6 of the 13 legs are invested in fewer than half of them and are too thin to test: earnings-consistency, etf-underowned and ev-ebitda-relative never invest, oversold-quality invests in 2 of 50 measured quarters, pe-compression in 2 of 11 years and garp in 14 of 50 quarters. The other 7 are testable on their truncated windows (2013 or 2014 to 2025) and aren't ranked with full-window legs: etf-rebalancing, peg-ratio, price-momentum and price-to-book are invested in every measured period, ev-ebitda in 7 of 11 years, relative-strength in 38 of 50 quarters and value-momentum in 18 of 24 half-years. `^OSEAX` includes dividends, so Norway's excess needs no dividend allowance.

**Limitation:** Companies that stopped trading before 2015 (US) or 2020 (other markets) are almost entirely missing from the data, so those years are measured on survivors under either exit rule. The numbers are under "What the data holds" above.

### Look-Ahead Bias

**Status:** Partly mitigated: the code dates fiscal-year rows by a lag rule, and results not yet rerun read them 45 days after the period end

At a rebalance date a topic reads only the fiscal-year rows its lag rule makes readable by then ([Filing Lag](#filing-lag)): each topic's `backtest.py` names its version. revenue-surprise's quarterly rows aren't dated by the rule and keep 45 days from the quarter's end.

**Implementation:** Each cached row holds its period end (`dateEpoch`, named `filing_epoch` in the code), the day the rule makes it public (`public_epoch`) and the first day a screen may read it (`avail_epoch`: the public day or, under lr-3-listed, the line's first bar when that is later). The screening queries filter on `avail_epoch <= rebalance_date`, and a limit on a row's public age counts from `public_epoch`. A results file written under a rule carries its `lag_rule` block. One without it comes from the earlier code, which filtered on `filing_epoch <= rebalance_date - 45 days` and read no filing date, whatever earlier versions of this document said.

**Limitation:** The rule has its own limits, listed under [Filing Lag](#filing-lag). In the results without a `lag_rule` block the lag counts from the fiscal period end, not from the filing. US annual reports are filed 60 to 90 days after the fiscal year end, and deadlines can be longer in other markets, so those results can use figures that weren't public on the rebalance date. The rerun topics' published runs rebalance on the first day of January, April, July or October. A year that ended on December 31 is first used on April 1, 91 or 92 days later, in the quarterly and April topics, and later than that in the July and January topics. A year that ended 45 to 90 days before a rebalance is the exposed case in the US. How many holdings that affects, and what it does to a result, isn't measured. Each topic's next rerun replaces them.

**Sectors:** A topic that groups, ranks or filters by sector reads each company's sector once, when it runs, from the current `profile` row (sector-pe-compression from `sp500_constituent`, also a current list), and applies it to every year. relative-strength's sector averages work this way. The warehouse's dated profile snapshots (`profile_history`) start in December 2025 and no topic reads them, so a company that changed sector sits in its run-day sector throughout. The effect on results is not measured.

### Currency Effects

**Status:** Not adjusted

Returns are denominated in the local currency of the exchange:
- US exchanges (NYSE, NASDAQ, AMEX, OTC): USD
- Indian exchanges (BSE, NSE): INR
- German exchanges (XETRA, FSX): EUR
- Chinese exchanges (SHZ, SHH): CNY
- Hong Kong (HKSE): HKD (pegged to USD 1983-present, minimal currency effect)
- Japanese exchange (JPX): JPY
- UK exchange (LSE): GBP
- Canadian exchanges (TSX, TSXV): CAD
- Australian exchange (ASX): AUD
- European exchanges: EUR or local (SEK, NOK, CHF, etc.)

**Benchmark comparison:** SPY is USD-denominated. When comparing a non-US strategy to SPY, the "excess return" includes currency appreciation/depreciation effects.

**Example (India):**
- QARP BSE returned 24% CAGR in INR (local currency)
- SPY returned 7.64% CAGR in USD
- Reported "excess" = 16.36%
- But: INR depreciated ~60% vs USD over 2000-2025
- Currency-adjusted alpha is lower (but still substantial)

**Disclosure:** All blog posts for non-USD strategies explicitly mention currency effects and provide context on currency moves over the backtest period.

**Future enhancement:** Adjust all returns to a common currency (USD) using daily FX rates (available from FRED or similar sources). This would make cross-border comparisons cleaner.

### Data Coverage Variability

**By exchange:**
- **US exchanges:** Best coverage. Comprehensive quarterly + annual filings since 1990s. SEC EDGAR data.
- **Developed markets** (Japan, UK, Germany, Australia, Canada): Good coverage. Mostly annual filings, some quarterly. Standards vary.
- **Emerging markets** (India, China, Brazil, Southeast Asia): Improving coverage. Gaps exist pre-2010. Cash flow statements sometimes missing.
- **Frontier markets:** Sparse. Often missing cash flow, incomplete balance sheets, or annual-only data.

**By financial statement type:**
- Income statements: ~90% coverage for market cap > $100M
- Balance sheets: ~90% coverage
- Cash flow statements: ~75% coverage (especially lower for non-US)

**Impact:** Strategies requiring cash flow statements (Piotroski F-Score, QARP's income quality metric) may have smaller universes on emerging/frontier exchanges.

### Rebalancing Execution Assumptions

**Price:** Assumes fills at closing price on rebalance date. No slippage beyond modeled transaction costs.

**Liquidity.** The tiers don't model the extra market impact a $100 million portfolio could face buying 30 small-cap stocks. Even a small portfolio can pay more than the model allows when a backtest applies dollar thresholds directly to local market caps. See [Transaction Costs](#transaction-costs).

**Dividends:** Returns use the `adjClose` field that FMP supplies in `stock_eod`. We treat the dividend adjustment as reinvestment at the closing price on the ex-dividend date.

**Corporate actions:** Splits, reverse splits, spinoffs handled via `adjClose` price adjustments, assuming continuity of ownership. A holding that's acquired or delisted mid-period isn't carried through: by default (`--exit-method ltp`) it exits at its last traded price, or is dropped if it has no bar to exit at; results produced before a topic's rerun, and the 13 Norway legs rerun in drop mode, dropped it from that period (see [Survivorship Bias](#survivorship-bias)).

### Financial Statement Timing

**Fiscal year heterogeneity:** Companies use different fiscal year ends (calendar year, fiscal year ending March/June/Sept, etc.). The backtest uses each FY statement from the day its lag rule makes it readable (see [Look-Ahead Bias](#look-ahead-bias)), so how fresh a company's figures are at a rebalance depends on its year-end.

**Restatements:** If a company restates historical financials (corrections, accounting changes), FMP updates the historical data in the warehouse. Backtests use the current (restated) data, which may differ from what investors saw in real-time. This is a limitation shared by all retrospective backtests and generally improves data quality (corrects errors).

**Quarterly vs annual:** Most strategies use annual fiscal year (FY) statements only. This ensures global consistency (most non-US companies don't file quarterly) but means the figures a screen reads are old: a year's row is read from the day its lag rule makes it readable until the next year's row is, so its period end can be a year plus that wait back. In the topics with the latest-filing rule the limit is 540 days.

### Price Data Quality (FMP EOD Anomalies)

**Status:** Known issue, mitigation in progress

FMP's EOD price data contains phantom rows on non-trading days (exchange holidays, ex-dividend dates) for some symbols. These rows have identical OHLC values (open = high = low = close, indicating no real trading occurred) and incorrect split/dividend adjustment factors. The pattern: a stock's normal split factor (e.g., 3.37x) flips to ~1.0x on the phantom day, then reverts the next trading day. This creates false price spikes of 50-400%+ followed by equivalent reversals.

**Scope (as of April 2026):** ~2,500 symbols across all 19 exchanges. Most severe on LSE (252 symbols, 30,268 affected days, concentrated around UK bank holidays in 2004-2005), NASDAQ (821 symbols), and JNB/Johannesburg (46 symbols). US large-cap occurrences are mostly isolated to 1-2 days in 1970s-1980s data. Affected symbols include blue chips (ExxonMobil, Barclays, Rio Tinto, Wipro).

**Root cause:** FMP inserts rows for dates when the exchange was closed (holidays, special closures). These rows carry unadjusted prices rather than the correctly adjusted values used on actual trading days. Confirmed by querying FMP's `/stable/eod-bulk` API directly.

**Impact on backtests:**
- US (2000+): Minimal. Most US flips are outside typical backtest windows. The 200% per-period return cap provides additional protection in the topics that keep it. The data-checks topics move holiday rows and zero-volume rows out of their price windows instead ([Data Checks](#data-checks)).
- LSE/UK: Moderate. ~100 FTSE constituents have affected days in 2004-2005.
- JNB/South Africa: Severe. Thin universe + widespread errors. SA excluded from published content.

**Mitigation (backtest layer):** Backtests should exclude symbols with any day where `open = high = low = close` AND the day-over-day price ratio exceeds 5x, within the backtest period. This removes phantom holiday rows while preserving legitimate low-volatility days (which have non-zero intraday ranges).

**Mitigation (warehouse layer):** The data pipeline cleanup worker detects and removes rows with extreme day-over-day ratios (>5x threshold).

### Benchmark Limitations

**SPY for non-US:** Using the S&P 500 (SPY) for a non-US exchange introduces two issues:
1. **Currency mismatch** (documented above)
2. **Apples-to-oranges comparison:** SPY represents large-cap US growth, which may not be comparable to, say, Chinese value stocks or Indian mid-caps

**Mitigation:** Use the local index when the strategy reports one. Regional ETFs such as EWJ and INDA also trade in USD.

**Dividends in local index benchmarks:** Topics that compare a market with its own index use `data_utils.LOCAL_INDEX_BENCHMARKS`. The audit treats SPY, the DAX (`^GDAXI`), the Ibovespa (`^BVSP`) and the Oslo All-share GR (`^OSEAX`) as total return, like the portfolio's dividend-adjusted `adjClose`. Price indices (Sensex, FTSE 100, Nikkei 225, Hang Seng, KOSPI, TAIEX, SSE Composite, OMX Stockholm 30, SMI, SET, TSX Composite, STI, ASX 200) leave dividends out, so excess return against them is overstated by roughly the index's dividend yield. The audit has no dividend assumption for FTSE MIB or TA-125. It flags their comparisons for review and leaves adjusted excess blank.

---

## Reproducibility

To reproduce any result in this repository:

### Steps

1. **Get API key:** Sign up at [cetaresearch.com](https://cetaresearch.com) and create an API key at Settings > API Keys
2. **Clone repo:** `git clone https://github.com/ceta-research/backtests.git && cd backtests`
3. **Install dependencies:** `pip install -r requirements.txt` (requires Python 3.8+)
4. **Set API key:** `export CR_API_KEY="your_key_here"`
5. **Run backtest:** `python3 qarp/backtest.py` (or any other strategy)

**Determinism:** Since 2026-10-10, two runs on the same data select the same holdings and produce the same results:
- Every ordering in the selection path is a total order. Top-N cuts end on the symbol (ascending), and latest-row picks break ties on the values they go on to read.
- Date bounds are built at UTC midnight, the same as the price bars.

Before that, neither held. The SQL engine runs in parallel and broke ties differently from run to run: twin listings with identical fundamentals tied at the top-N cut, and duplicate filings tied in latest-row picks. Date bounds were built from the machine's local time, so which bars fell inside a window moved with its timezone and daylight saving. On 28 legs run twice on identical data, 4 differed, by up to 0.58pp CAGR, and one flipped a whole year between cash and invested. Committed results produced before 2026-10-10 can carry that noise until rerun.

**Data versioning:** Financial data in Ceta Research updates nightly as companies file new reports or restate historical data. To guarantee exact reproduction:
- Note the date you ran the backtest
- Results may vary slightly if run on a different date and companies have restated financials in the interim
- For academic research, snapshot the data or document the date

**Code versioning:** Each blog post references a specific git commit SHA. Check out that commit for exact code match.

### Expected Variations

Runs on different dates can differ because of:
- Financial restatements by companies
- Exchange membership changes (stocks moving between NASDAQ/NYSE)
- Price data corrections

These are unavoidable in live data and do not indicate methodology issues. They grow with the time between runs. A difference between two runs on the same day and the same code means the data changed between the fetches.

---

## References

**Academic papers:**
- Piotroski, J. (2000). "Value Investing: The Use of Historical Financial Statement Information to Separate Winners from Losers." *Journal of Accounting Research*, 38 (Supplement), 1-41.
- Basu, S. (1977). "Investment Performance of Common Stocks in Relation to Their Price-Earnings Ratios: A Test of the Efficient Market Hypothesis." *Journal of Financial Economics*, 12(3), 129-156.
- Fama, E. F., & French, K. R. (1992). "The Cross-Section of Expected Stock Returns." *Journal of Finance*, 47(2), 427-465.
- Lakonishok, J., Shleifer, A., & Vishny, R. W. (1994). "Contrarian Investment, Extrapolation, and Risk." *Journal of Finance*, 49(5), 1541-1578.

**Industry research:**
- Vanguard (2025). "Best Practices for Portfolio Rebalancing: Frequency and Threshold Analysis."
- BlackRock (2024). "Factor Investing: Performance Attribution and Risk Management."

**Metrics methodology:**
- LuxAlgo (2024). "Top 7 Metrics for Backtesting Results." https://www.luxalgo.com/blog/top-7-metrics-for-backtesting-results/
- QuantStart (2023). "Sharpe Ratio for Algorithmic Trading Performance Measurement." https://www.quantstart.com/articles/Sharpe-Ratio-for-Algorithmic-Trading-Performance-Measurement/
- TrendSpider (2024). "Advanced Backtesting Metrics: Sortino, Calmar, and Information Ratio." https://trendspider.com/learning-center/advanced-backtesting-metrics/

**Data sources:**
- Financial Modeling Prep (FMP) financial data: https://financialmodelingprep.com/
- Ceta Research SQL API: https://cetaresearch.com/docs/api
- FRED (Federal Reserve Economic Data): https://fred.stlouisfed.org/ (for future T-bill integration)
