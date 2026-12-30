# Rising Dividend Yield

Stocks whose dividend yield has risen for three fiscal years in a row because the dividend grew, not because the price fell. The strategy buys the 30 with the largest two-year rise in yield in each market once a year, after quality and size filters.

## Academic Basis

- Campbell, J.Y. & Shiller, R.J. (1988), "The Dividend-Price Ratio and Expectations of Future Dividends and Discount Factors", *Review of Financial Studies* 1(3): 195-228.
- Cochrane, J.H. (2008), "The Dog That Did Not Bark: A Defense of Return Predictability", *Review of Financial Studies* 21(4): 1533-1575.

Rising yield is not the same as dividend growth. A company can raise its dividend 10% a year and still see its yield fall if the price rises 15%. This screen follows the yield itself and then requires that the dividend per share went up too.

## Signal

This section describes `backtest.py` as it stands. The committed results below come from the code before its port to the shared rules (October 2026); "Results" says what differs.

On each rebalance date, for every ordinary-share line on the market's exchanges (universe rules ur-6, METHODOLOGY.md "Universe Rules"):

1. **The current row.** The company's latest fiscal-year row in `financial_ratios` readable on the rebalance date under lag rule lr-3-listed (METHODOLOGY.md "Filing Lag": on US exchanges the filing date, else 105 days after the period end; on other markets their deadline; never before the line's first bar), with a period end at most 540 days before the rebalance date. A company with no such row is out for the year.
2. **The two years before it.** FY-1 is the latest row ending 300 to 430 days before the current row, in the same reporting currency; FY-2 is the latest ending as far before FY-1. A company with no FY-1 or FY-2 is not ranked, and `prior_year_guard` in the results counts it, per year (`currency_switch` when the window holds rows only in another currency, `no_prior_in_window` when it holds none).
3. **Rising yield.** The current yield must be above FY-1's, and FY-1's above FY-2's, and FY-2's above zero, so a zero or missing yield breaks the run.
4. **Driver.** The current dividend per share must be above FY-1's.
5. **Payout.** The current row's payout ratio must be between 0% and 75%.
6. **Quality and size.** On the latest `key_metrics` row readable the same way and within the same 540 days, return on equity must be above 10% and the checked market cap (data checks dc-3's check M) above the market's floor in `MKTCAP_THRESHOLD_MAP` (`cli_utils.py`): $1B in the US, ₹20B on NSE, ¥100B on JPX, £500M on LSE, C$500M on TSX, €500M on XETRA.
7. **Yield rule.** Each of the three rows passes `data_utils.yield_rule_sql`: a yield above 25% drops the line, and so does a row whose trading and reporting currencies differ when its yield disagrees with dividends paid over the raw market cap (outside 0.8 to 1.25) or has none to check against. `YIELD_REACH` "c", the default, also drops a row on the leg's reviewed hand list (`YIELD_HAND`); "b" instead drops a same-currency row outside 0.5 to 2. `yield_guard` in the results records every drop. The list holds 68 rows of 34 lines on 11 legs, each checked against the company's own filings, whose source it quotes: 35 `scale` (a cap whose price or share count is on another basis), 17 `paid_basis` (dividends paid that count interest, minority holders' dividends or another year's), 7 `predecessor` (another company's figures), 6 `currency` (a sterling cap filed as lari) and 3 `class_cap` (one class of an Up-C company). The comment above `YIELD_HAND` in `backtest.py` says which rows are listed. KDP's rows match its filings and take no entry.
8. **Listing date.** A line with no `stock_eod` bar on or before the rebalance date isn't listed yet: the lag rule reads none of its rows, so it takes no slot and moves no rank (METHODOLOGY.md "Listing Date").
9. Keep one line per security (ISIN, and on SAO a company's share classes as one).
10. Rank by the two-year change in dividend yield (the current yield minus FY-2's), largest first, then symbol, and buy the top 30 at equal weight.

## Parameters

- **Rebalancing:** Annual, on July 1, executed at the next available close, from July 2000 to the latest close (METHODOLOGY.md "Run Window"): a partial final period is priced at the run's end date. The committed files hold 25 periods, July 2000 to July 2025.
- **Min stocks:** 10. The portfolio holds cash for the year if fewer than 10 names pass the screen, or if fewer than 10 of those have a usable entry price (a close of at least 1.00 in local units in the 10-day entry window). A cash year earns 0%. The floor is checked at entry only.
- **Max stocks:** 30
- **Weighting:** Equal weight
- **Return cap:** None. Data checks dc-3 check the bars, security keys and market caps a return is built from, and the results list every kept move over +100% or under -50%. The committed files left out a holding's yearly return above 200%.
- **Transaction costs:** Size-tiered, one-way: 0.1% above $10B market cap, 0.3% for $2-10B, 0.5% below $2B, on each booked name's checked cap, the tiers converted to the leg's currency (`costs.get_fx_per_usd`). Only real trades pay: an entry, an exit, a kept name's drift back to equal weight and a cash year's sale (`costs.TradeWalk`, `cost_model.turnover = "trades"`). The committed files charged entry and exit on every booked name, at tiers in dollars.
- **Data lag:** lag rule lr-3-listed (above). The committed files used 45 days after the fiscal year end.
- **Exits:** A holding with no price in the 10-day window after the exit date exits at its last traded price (`--exit-method ltp`, the default).
- **Listing rules:** XETRA holds Germany-domiciled companies only, SIX Switzerland-domiciled companies only, and LSE pence-quoted (GBp) lines only. On every market, a security listed under more than one ticker (same ISIN) is held once. Share classes have their own ISINs, so a company's ordinary and preference shares can both be held.
- **Benchmark:** Each market's own index, in local currency. The US is measured against SPY. China (SHZ + SHH) is measured against the SSE Composite. South Africa has no local index configured and is measured against the S&P 500 (SPY) in USD.
- **Risk-free rate (Sharpe):** Fixed per market, from `REGIONAL_RISK_FREE_RATES` in `cli_utils.py` (2.0% US, 6.5% India, 0.1% Japan, 3.5% UK, 2.5% Canada).

## Results (July 2000 to July 2025)

These are the October 2026 files, from the code before the port: the 45-day lag, the three years keyed by calendar year, a 200% return cap, round-trip costs at dollar tiers, no universe rules and no yield rule. The port's rerun replaces them.

Of 17 markets, 8 were invested in at least half of the 25 years. In those 8 the strategy beat its own market's index in 5 (the US, Canada, China, the UK and Hong Kong), tied it in 1 (Japan, +0.19pp, under the 0.2pp that counts as a difference) and trailed it in 2 (India and Taiwan). The other 9 markets are too thin to test and are reported separately below.

| Market | Benchmark | CAGR | Benchmark CAGR | Excess (pp) | Sharpe | Max DD | Cash years | Avg stocks |
|--------|-----------|------|----------------|-------------|--------|--------|------------|------------|
| US (NYSE + NASDAQ + AMEX) | S&P 500 (SPY) | 10.06% | 7.85% | +2.21 | 0.397 | -34.46% | 0 | 25.0 |
| India (NSE) | Sensex | 8.26% | 12.06% | -3.80 | 0.071 | -20.23% | 9 (2000-2006, 2011, 2022) | 22.5 |
| Canada (TSX) | TSX Composite | 6.62% | 3.95% | +2.67 | 0.318 | -22.70% | 7 (2001-2002, 2004-2006, 2011, 2014) | 17.6 |
| China (SHZ + SHH) | SSE Composite | 5.57% | 2.43% | +3.14 | 0.084 | -54.70% | 1 (2000) | 21.7 |
| UK (LSE) | FTSE 100 | 4.01% | 1.23% | +2.78 | 0.031 | -41.09% | 8 (2000-2002, 2004-2006, 2011, 2021) | 17.9 |
| Japan (JPX) | Nikkei 225 | 3.50% | 3.31% | +0.19 | 0.173 | -41.44% | 9 (2000-2006, 2010-2011) | 25.8 |
| Taiwan (TAI) | TAIEX | 3.46% | 4.09% | -0.63 | 0.218 | -17.93% | 12 (2000-2008, 2010-2011, 2014) | 19.9 |
| Hong Kong (HKSE) | Hang Seng | 3.06% | 1.64% | +1.42 | 0.003 | -42.69% | 6 (2000-2005) | 22.6 |

Returns are in local currency, after costs. Excess is computed from unrounded CAGRs, so it can differ by 0.01 from the difference of the two rounded columns. Cash years are labelled by their July rebalance. Avg stocks is the average number of lines held in invested years; two share lines of one company count as two (see Known limits).

- **US:** 10.06% a year against 7.85% for SPY, with a Sharpe of 0.397 against 0.352, a max drawdown of -34.46% against -38.01%, and no cash years. It is the only one of the 8 measured against a benchmark that includes dividends.
- **Dividends in benchmarks:** the portfolio's returns include dividends (`adjClose`). The other seven markets are measured against price indices, so their excess is overstated by roughly the index's dividend yield. None of the four non-US leads (China +3.14pp, the UK +2.78pp, Canada +2.67pp, Hong Kong +1.42pp) has been checked against a total-return index. India and Taiwan trail a price index even with that advantage. See METHODOLOGY.md (Benchmark Limitations).
- **Japan is a tie:** 3.50% against 3.31% for the Nikkei 225, a price index, after 9 cash years.
- **Taiwan is at the boundary:** it was invested in 13 of 25 years, the fewest that still counts as half.
- **Cash years:** the 8 markets hold 52 cash years between them. 38 are cash because fewer than 10 names passed the screen. 14 are cash because 10 or more passed but fewer than 10 had a usable entry price: all 8 of the UK's (2 to 9 priced names out of 10 to 24 screened), India 2011 (7 of 15) and 2022 (5 of 11), Canada 2004 (9 of 15) and 2005 (8 of 11), and Hong Kong 2003 (7 of 11) and 2005 (8 of 14). The cash years aren't confined to the early part of the window: the UK was in cash in 2021 and India in 2022. The US was invested in all 25 years.
- **Books at the floor:** Canada 2021, the UK 2014 and Japan 2014 were invested with exactly 10 buyable names. No invested year averages fewer than 10 lines. Canada 2021's 10 lines sit on 7 ticker roots (QBR-A.TO with QBR-B.TO, RCI-A.TO with RCI-B.TO, CCL-A.TO with CCL-B.TO), and its return rounds to 0.00%; it is an invested year, not a cash year.
- **Names left out at exit:** a holding whose yearly return is above the 200% cap is left out of that year's average and not replaced. China 2006 averaged 17 of its 24 buyable names, India 2023 averaged 25 of 28.
- **Sharpe:** compare it with the index's Sharpe in the same market, not across markets, because the risk-free rate differs (6.5% in India, 0.1% in Japan).

### Too thin to test

A market invested in fewer than half of the 25 years isn't a test of the strategy. Its figures are listed so the files can be checked, not as results.

| Market | Years in cash | Years invested | Avg stocks when invested | CAGR incl. cash years |
|--------|---------------|----------------|--------------------------|-----------------------|
| Korea (KSC) | 14 of 25 | 2012-2013, 2015-2020, 2022-2024 | 18.3 | 2.29% |
| Germany (XETRA) | 15 of 25 | 2008-2009, 2013, 2016-2020, 2023-2024 | 14.5 | 0.66% |
| Sweden (STO) | 17 of 25 | 2008-2009, 2012-2013, 2018-2019, 2023-2024 | 14.9 | 4.73% |
| Australia (ASX) | 19 of 25 | 2013, 2016, 2019, 2022-2024 | 16.5 | 2.77% |
| Thailand (SET) | 19 of 25 | 2017-2020, 2022, 2024 | 17.2 | -0.51% |
| Brazil (SAO) | 20 of 25 | 2012, 2019, 2022-2024 | 13.0 | 3.05% |
| Switzerland (SIX) | 21 of 25 | 2008-2009, 2016, 2024 | 13.8 | 1.72% |
| South Africa (JNB) | 25 of 25 | none | 0 | 0.00% |
| Singapore (SES) | 25 of 25 | none | 0 | 0.00% |

- **Germany:** in 14 of the 15 cash years, 0 to 8 Germany-domiciled companies passed the screen. In 2010 exactly 10 passed and 9 had a usable entry price.
- **Switzerland:** in 19 of the 21 cash years, 0 to 9 Switzerland-domiciled companies passed. In 2019 and 2023 exactly 10 passed and 9 and 8 had a usable entry price.
- **Australia:** 8 cash years on the screen count (4 to 9 names passed) and 11 where 11 to 16 passed but only 6 to 9 had a usable entry price. All six invested years had a positive return, so the file's max drawdown is 0.00%. That says nothing about the strategy's risk.
- **Sweden, Korea, Brazil and Thailand:** most cash years are on the screen count (15 of 17, 13 of 14, 14 of 20 and 14 of 19). The rest passed the count and had fewer than 10 priced names.
- **South Africa and Singapore** were never invested. South Africa's screen passed 0 to 9 names in 22 years and 10 to 15 in three (2013, 2018, 2019), when 5 to 8 had a usable entry price. Singapore's passed 0 to 8 in 24 years and 10 in 2008, when 8 did.
- Thailand's books hold the ordinary line and the non-voting depositary receipt (`-R`) of the same company as two holdings, so its 17.2 average lines are fewer companies (see Known limits).

## Rerun October 2026

These results were rerun with the campaign's three changes, described in METHODOLOGY.md (Universe Construction, and Limitations: Survivorship Bias), and one fix to this topic's screen.

- **Last-traded-price exits.** A holding with no price after the exit date now exits at its last traded price instead of being dropped from the period. 29 holdings in 10 markets exited this way, and none stayed unpriced; each results file lists them under its `ltp` key. On identical selection the exit rule moves CAGR by -0.10pp to +0.12pp.
- **Listing rules.** XETRA holds Germany-domiciled companies only, SIX Switzerland-domiciled companies only, and LSE pence-quoted lines only.
- **Same-ISIN dedup.** A security listed under more than one ticker is held once, on every market.
- **Latest filing first (this topic's fix).** The screen used to take each company's newest row that passed the three-year rising test, with no age limit, and it dropped non-paying years before counting "consecutive" years. A company kept qualifying on its last rising year, however old: an audit before the fix found 59% to 77% of top-30 slots on a row older than the last complete fiscal year (DATA_QUALITY_ISSUES.md). The test must now hold on the latest fiscal-year row, at most 540 days old, over three consecutive fiscal years, and a zero or missing yield breaks the run. The earlier screen also read only fiscal years ending in the calendar year before the rebalance or earlier. The rerun reads the latest year end at least 45 days old, so a company with a March year end, as most in India and Japan have, is screened in July on the year that ended three months earlier, not fifteen.

The earlier files also predated the entry-price half of the cash rule: they decided cash on the screen count alone and averaged whatever names had prices.

The fix removes most of what the earlier results reported. Cash years across the 17 markets rose from 65 to 227 of 425. Before, 12 of 17 markets beat their index and none was too thin to test; now 5 of 8 do and 9 are too thin. CAGR fell in 15 of 17 markets. The earlier results files record no holdings, so the split between the fix, the listing rules, the dedup and the cash rule can't be read from the files. A replay of the old and the fixed screen made before the rerun put most of the added cash years on the fix.

- **Germany** fell from 8.94% to 0.66% and went from 0 cash years to 15. It led the DAX by 3.90pp and is now too thin to test.
- **Switzerland** went from 0 cash years to 21, **Australia** from 0 to 19, **Sweden** from 5 to 17, **Brazil** from 6 to 20, **Thailand** from 6 to 19 and **Korea** from 10 to 14. All six are now too thin to test. **South Africa** and **Singapore** (8 cash years each before) are never invested.
- **India** fell from 13.44% to 8.26%, which turns a 1.38pp lead over the Sensex into a 3.80pp shortfall. Two more years are cash (2011 and 2022), and the books in the years invested both times hold different names.
- **Japan** fell from 8.94% to 3.50%, and its lead over the Nikkei 225 from 5.63pp to 0.19pp, a tie. Cash years rose from 4 (2000-2003) to 9: 5 to 9 names passed the screen in 2004-2006, 2010 and 2011.
- **Taiwan** fell from 7.02% to 3.46% and now trails the TAIEX by 0.63pp, after leading it by 2.93pp. Cash years rose from 8 to 12.
- **Hong Kong** fell from 5.89% to 3.06% (cash years 3 to 6) and the **UK** from 6.56% to 4.01%. The UK's cash years rose from 0 to 8, all of them years where the screen passed 10 or more pence-quoted names and fewer than 10 had a usable entry price. Its average book in invested years rose from 14.5 names to 17.9.
- **Canada** fell from 8.48% to 6.62% and went from 0 cash years to 7.
- **The US** rose from 9.54% to 10.06% with no cash years before or after, and its max drawdown deepened from -28.42% to -34.46%. **China** moved from 5.53% to 5.57%.
- Benchmark CAGRs are unchanged in all 17 markets.

## Usage

Run from the repository root. `--exit-method` defaults to `ltp`. The listing rules need no flag: they apply whenever XETRA, SIX or LSE is run as its own market, as in the table below.

A run goes to the latest close unless pinned: `--end-date YYYY-MM-DD` pins the run window's end, as a rerun does (`scripts/data_end.py` prints the date), and `--end-year 2025` runs the old window with no partial period. A results file needs `--full-holdings`: gate 15 of `scripts/verify_floor_guard.py` recomputes its rows from the lists. The committed files come from the code before the port, so no command here rebuilds them.

The rerun makes its files one market at a time, each with `--exchange` and an explicit `--output`:

```bash
# One market, written to its results file
python3 rising-yield/backtest.py --end-date YYYY-MM-DD --exchange XETRA --full-holdings --output rising-yield/results/returns_XETRA.json

# After all 17: rebuild the comparison file the charts read, then check it against the per-market files
python3 scripts/rebuild_comparison.py rising-yield
python3 scripts/rebuild_comparison.py rising-yield --check

# Charts from results/exchange_comparison.json
python3 rising-yield/generate_charts.py

# The old exit rule on the old window (doesn't reproduce old results: every rule above still applies)
python3 rising-yield/backtest.py --end-year 2025 --exchange LSE --exit-method drop

# Live screen (see Known limits)
python3 rising-yield/screen.py --preset india
python3 rising-yield/screen.py --exchange XETRA --date 2026-07-01 --csv    # a given day; --json, --output FILE
python3 rising-yield/screen.py --global                                     # every market of --global, one table each
```

| Market | `--exchange` | Output file | Listing rule |
|--------|--------------|-------------|--------------|
| US | `NYSE,NASDAQ,AMEX` | `returns_NYSE_NASDAQ_AMEX.json` | |
| India | `NSE` | `returns_NSE.json` | |
| Canada | `TSX` | `returns_TSX.json` | |
| China | `SHZ,SHH` | `returns_SHZ_SHH.json` | |
| UK | `LSE` | `returns_LSE.json` | GBp lines only |
| Japan | `JPX` | `returns_JPX.json` | |
| Taiwan | `TAI` | `returns_TAI.json` | |
| Hong Kong | `HKSE` | `returns_HKSE.json` | |
| Korea | `KSC` | `returns_KSC.json` | |
| Germany | `XETRA` | `returns_XETRA.json` | Germany-domiciled only |
| Sweden | `STO` | `returns_STO.json` | |
| Australia | `ASX` | `returns_ASX.json` | |
| Thailand | `SET` | `returns_SET.json` | |
| Brazil | `SAO` | `returns_SAO.json` | |
| Switzerland | `SIX` | `returns_SIX.json` | Switzerland-domiciled only |
| South Africa | `JNB` | `returns_JNB.json` | |
| Singapore | `SES` | `returns_SES.json` | |

Use `--exchange` as shown. `--preset canada` adds TSXV and `--preset taiwan` adds TWO, so neither reproduces the TSX or TAI file, and `--preset us`, `--preset china` and `--preset southafrica` write a different `universe` name into the file than the charts expect. The yield rule's hand list keys each entry to a leg by its `--exchange` name (`found_in`, the output file's name in the table). `backtest.py` and `screen.py` key a leg by its exchanges whatever flag names it, so a preset applies its leg's entries, with three exceptions. `canada`'s leg is `TSX_TSXV`, and the one Canadian entry is keyed `TSX`. `nyse` and `nasdaq` are legs of their own, and the US entries are keyed `NYSE_NASDAQ_AMEX`.

`--global` isn't how these files are made. It loops over the same 17 exchange sets and writes the per-market files next to whatever path `--output` gives, so from the repository root it needs `--output rising-yield/results/exchange_comparison.json`. A market that raises an error in the loop is recorded in the combined file and its earlier per-market file stays on disk.

The committed charts were drawn with matplotlib's default backend on macOS. Under `MPLBACKEND=Agg` the same charts come out 1 to 2 pixels narrower.

## Known limits

The first points describe the code; the rest describe the committed October 2026 files, until the rerun.

- `screen.py` lists up to 30 names the backtest's own fetch and screen pick on one day (through the shared `screens.py`), before the entry test and the cash rule, which need an entry bar the day doesn't have yet. In the entry test's place it drops a pick with no traded bar on the 14 days to the day, without a replacement. The backtest rebalances in July, so on another day the list is what a rebalance on that day's filings would pick, not the book held since July. Its day is the market's latest good day unless `--date` names one before today, and its picks are marked provisional when it chose the day or the day's entry window isn't over. It reads no bar from today. Each pick carries `yield_change_2yr`, the two-year rise in dividend yield as a fraction (0.01 is one percentage point); the old screen's CSV gave it in points. `scripts/test_screen_parity.py` checks its picks against the backtest's own run. What can still differ from a run on a live day: METHODOLOGY.md, [Universe Rules](../METHODOLOGY.md#universe-rules).
- Lag rule lr-3-listed dates a US row from its filing date when the vendor holds one; a US row with none waits 105 days, which can be later or earlier than it was really public. Other markets' rows wait their deadline, not their real publication day.
- The committed books from October 2026 compared the filing's raw market cap directly with the exchange floor even when the currencies differed. New runs [convert the floor](../METHODOLOGY.md#security-selection) to the filing's reporting currency and test the cap from check M.
- The ranking key is the absolute two-year change in yield with no cap. The yield rule catches a yield over 25% and a cross-currency row that disagrees with dividends paid; a wrong yield under 25% in a row whose currencies match, and which the hand list doesn't name, can still take a top slot. Reach "c" relies on that list being reviewed at each rerun. A random sample of the screens' top-30 rows with a vendor yield under 15% (two per leg, its method and seed fixed before the draw) found the yield wrong against the filings in 9 of 33 rows: 27%, with a 95% interval of 15% to 44%, or 33% with each leg weighted by its share of the rows. One of the nine is AN3PG.AX, a capital notes line that ur-5 now removes. Both of China's sampled rows were wrong, from histories rebuilt after mergers. For several mainland banks and builders, the data's dividends paid adds the interest paid on their bonds or borrowings (an A-share cash flow statement reports the two on one line); 3698.HK and 6881.HK are mainland companies listed in Hong Kong with the same defect.
- The universe rules read today's profile: a line's exchange, name and flags as they are now, carried back to every year.
- Some lines stay that the universe rules don't name: ordinary shares listed first elsewhere (0945.HK, 0005.HK, OVV.TO, NGT.TO, CIA.TO, DEC.L), IPC.L, PAH3.DE, a preference line with no listed ordinary share, and two lines of one group: BBU-UN.TO with BBUC.TO, and INVR.L with INVP.L. IPC.L's bars from 2010 to 2021 hold one flat close a year on zero volume, so check T leaves its window with no traded row and the line unpriced in those years; it trades from 2023.
- The screen has no fund filter in the committed files (ur-6 now removes funds). A fund whose ticker carries company fundamentals in the data can pass and be held. The US file holds mutual-fund-style tickers (five letters ending in X) in 6 of the 25 years: FMIHX, ICMAX and FTEMX in 2016, TGABX and FTEMX in 2017, TGABX and DHLYX in 2018, FLCSX in 2019, FLATX in 2022, and JTSSX, SMTAX, FNILX and ICMAX in 2023. These were picked out by ticker, not by a fund flag in the data. The backtest has no option to leave funds out, so their effect on the results isn't measured.
- One line per ISIN isn't one line per company. Preference shares, second share classes and Thai non-voting depositary receipts have their own ISINs, so they are held beside the ordinary share and each takes one of the 30 slots. Grouped by ticker root, two or more lines of one issuer appear in all 18 of Canada's invested years, all 8 of Sweden's, all 6 of Thailand's, 10 of Korea's 11, 8 of Germany's 10, 4 of Brazil's 5, 4 of the US's 25 and 2 of the UK's 17. Canada 2019 held 20 lines on 11 roots: GWO.TO with GWO-PI.TO, GWO-PM.TO and GWO-PN.TO, MFC.TO with MFC-PB.TO, MFC-PC.TO and MFC-PM.TO, NA.TO with NA-PC.TO and NA-PE.TO, and CCL-A.TO with CCL-B.TO. Korea 2024 held 25 lines on 18 roots, four of them one issuer's (005380.KS with its preference lines 005385.KS, 005387.KS and 005389.KS). Germany 2019 held BMW.DE with BMW3.DE, HEN.DE with HEN3.DE and VOW.DE with VOW3.DE. The US 2024 book holds three preference lines of one issuer (AHL-PC, AHL-PD, AHL-PE). Avg stocks counts lines, not companies.
- Lines are grouped by ticker root, so the counts in the point above are lower bounds, and a shared root isn't proof of one issuer.
- South Africa has no local index in the data, so its file compares a rand portfolio with the S&P 500 in USD. It was never invested, so nothing rests on that comparison here.
- `generate_charts.py` leaves Australia and Brazil off a typed-year file's two comparison charts by name, and leaves every too-thin market out of the ranking with a note under the chart. Germany's two charts are stamped "TOO THIN TO TEST". On a run-window file it ranks every market fit to rank, Australia and Brazil included, and its CAGR chart draws each market beside its own benchmark, without the rough USD estimates, whose currency moves cover July 2000 to July 2025 only.

## Data Requirements

- `financial_ratios` (FY): dividendYield, dividendPerShare, dividendPayoutRatio, reportedCurrency (every fiscal-year row, paying or not)
- `key_metrics` (FY): returnOnEquity, marketCap (the floor, check M and the yield rule's raw cap)
- `cash_flow_statement` (FY): commonDividendsPaid, else netDividendsPaid, and reportedCurrency (the yield rule)
- `income_statement` (FY, US legs): filingDate (the lag rule)
- `stock_eod`: adjClose and close after each rebalance date, and the last traded price for exits
- `profile`: exchange, country (XETRA and SIX rule), currency (LSE rule, dedup tie-break, the yield rule's trading currency), isin and isActivelyTrading (dedup), and the universe rules' columns (companyName, cik, isFund, isEtf, isAdr, industry)
- check M's and check F's inputs (data checks dc-3, METHODOLOGY.md)

## Files

| File | Purpose |
|------|---------|
| `backtest.py` | Historical backtest, July 2000 to the latest close |
| `screen.py` | Up to 30 names a rebalance on a day would pick, on the backtest's own fetch and screen (through the shared `screens.py`), before its entry test and cash rule |
| `generate_charts.py` | Charts from `results/exchange_comparison.json` |
| `README.md` | This file |
| `results/` | `returns_<market>.json` per market and `exchange_comparison.json` |
| `charts/` | Output of `generate_charts.py`: growth and yearly returns for 6 markets (US, India, Germany, Canada, Japan, UK), plus CAGR and max drawdown by market |

## Data Source

Ceta Research (FMP financial data warehouse). Full methodology: [METHODOLOGY.md](../METHODOLOGY.md)
