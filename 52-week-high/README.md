# 52-Week High Proximity

Buys the 30 stocks trading closest to their 52-week high, every quarter, at equal weight. George & Hwang (2004) found that nearness to the 52-week high predicts returns and explains much of what is called price momentum. The proposed reason is anchoring: investors treat the old high as a ceiling and are slow to price good news as a stock approaches it.

## Academic Basis

- George, T. & Hwang, C. (2004). "The 52-Week High and Momentum Investing." *Journal of Finance*, 59(5), 2145-2176.
- Li, J. & Yu, J. (2012). "Investor Attention, Psychological Anchors, and Stock Return Predictability." *Journal of Financial Economics*, 104(2), 401-419.
- Jegadeesh, N. & Titman, S. (1993). "Returns to Buying Winners and Selling Losers." *Journal of Finance*, 48(1), 65-91.

## Signal

```
proximity_ratio = close / MAX(high over the 252 bars ending at the signal bar)
```

- **Signal bar:** the latest bar on or up to 10 days before the rebalance date with volume above 0. A line with no traded bar in those 10 days is not ranked. The 52-week high is the highest `high` over the 252 bars ending at the signal bar, untraded (zero or NULL volume) bars included, and a line needs at least 100 of them. A line on ur-4's lookback-clip list counts its bars from its first own day (Universe, below).
- **Price basis:** `close` and `high` are both split-adjusted and neither is dividend-adjusted, so the ratio compares like with like. A ratio of 1.0 means the stock closed at its 52-week high; 0.95 means 5% below it. The ratio has no cap.
- **Ranking:** highest ratio first. Exact ties at the cut (names sitting on their high, such as Chinese limit-up closes) go to the larger checked market cap, then to the symbol.

On each rebalance date, for every ordinary share on the market's exchanges:

1. Keep it if its checked market cap is above the market's floor: the cap on its latest `key_metrics` fiscal-year row readable on the rebalance date under lag rule `lr-1` (Filing lag, under Parameters), as data checks dc-3's check M reads it (divided where a later price scaling shows the vendor's cap sits on another basis, and failing where the row is ineligible). Check M reads every fiscal-year row over the floor, one with no return on equity included.
2. Compute the ratio as above.
3. Keep one line per security: one per ISIN, a Thai NVDR line keyed to its ordinary line (check N), and on SAO one line per company.
4. Take the 30 highest ratios and hold them at equal weight for the quarter.

Each results file counts the lines over the floor that step 2 leaves unranked, per rebalance date and by reason, under `signal_guard`: `no_traded_bar` (no traded bar in the 10 days) or `short_history` (fewer than 100 of the 252 bars), per line before step 3 ([METHODOLOGY.md](../METHODOLOGY.md#filing-and-selection-rules-rerun-topics), Filing and Selection Rules).

**Universe: ordinary shares only** (universe rules `ur-4`, [METHODOLOGY.md](../METHODOLOGY.md#universe-rules)). Preferred and preference shares, notes, units, warrants, rights, funds and second lines at their own price never enter the universe, and neither do ADRs, trusts and LPs on NYSE, NASDAQ and AMEX, BDRs on SAO, or J-REITs on JPX (the Nikkei 225 holds no REITs). The hand list adds lines no pattern reads: blank-check shells, Stockholm preference and D shares, funds the profile doesn't flag, receipts, and lines that print another line's bars. On SAO a company holds one line, its ordinary share, with its priced preferred or unit line standing in when the ordinary line has no entry price (`universe_rules.class_stand_ins`). A line whose earlier bars aren't its own listing's enters on its first own day (`universe_rules.line_starts`, 80 lines). For 45 of them the earlier bars are another company's, fund's or instrument's (1972.HK's are Swire Pacific's, 145990.KS's Samyang Holdings', HUSQ-B.ST's and HUSQ-A.ST's Electrolux's, HLM.JO's Tongaat-Hulett's, AIP.JO's Tiger Brands', 6888.KL's Telekom Malaysia's, VOD.JO's Telkom's and CALY's a fund's, GETY's and 29 de-SPAC lines' their blank-check shells' (CO's from 2009-07-01 its own OTC quotes), LUMI.ST's and five US lines' depositary receipts'), and the 252-bar window starts on the first own day too (`universe_rules.lookback_clip`). A renamed line keeps its old ticker's bars in its window, and CTC-A.TO keeps CTC.TO's to 2007-05-04. A line whose later rows aren't its listing's leaves after its last own day (`universe_rules.line_ends`): COG, CLR, PEAK and GLT, and BCE-PY.TO after 2025-09-30, when its bars turn into a preferred's. COG's last own day, 2021-10-01, is a rebalance date: that quarter's screen keeps COG, which has no bar after that day, so a pick of it has no entry price and its slot stays empty. Every results file records the rules and what they removed under `universe_rules`.

## Parameters

- **Rebalancing:** quarterly, on 1 January, April, July and October, executed at the next available close, from January 2000 to the latest close every market in the run traded, the last quarter partial and priced at that close (METHODOLOGY.md, "Run Window"). The committed files end on 2026-11-19: 108 quarters, January 2000 to October 2026, the last one partial. `--end-year 2025` stops at the 1 October 2025 exit: 103 quarters, January 2000 to July 2025.
- **Min stocks:** 10. The quarter is held in cash if fewer than 10 names pass the screen, or if fewer than 10 of them pass the entry test: a price of at least 1.00 in local units in the 10-day entry window. The entry test reads `adjClose`, which is back-adjusted for every later dividend, not the `close` the ratio uses. In an invested quarter, a name that fails the entry test is dropped from the book and its slot isn't refilled from lower ranks, so a book can hold fewer than 30 names. A cash quarter earns 0%. The floor is checked at entry only.
- **Max stocks:** 30, equal weight.
- **Size floor:** the market's entry in `MKTCAP_THRESHOLD_MAP` (`cli_utils.py`), in local currency: $1B in the US, ₹20B on NSE, ¥100B on JPX, ₩500B on KSC, NT$10B on TAI, ฿10B on SET, €500M on XETRA and MIL, £500M on the LSE, A$500M on ASX, R$1B on SAO. It's read against the checked cap (check M, step 1).
- **Filing lag:** lag rule `lr-1`. On the US exchanges a fiscal-year row is read from its earliest filing date within 180 days of its period end, and a row with no such date 105 days after it. Elsewhere a row waits its market's deadline for full-year results, counted from the period end: 60 days on NSE, KLS, ASX and SES; 90 on JPX, HKSE, KSC, TAI, TSX, SET, SAO and JNB; 120 on LSE, XETRA, STO, OSL, MIL, SIX, SHZ and SHH. Three markets carry an era with an earlier, longer deadline: HKSE 120 days for a period end before 31 December 2010, SES 90 before 31 December 2003 (a 12-month year begun before 2003) and ASX 75 before 30 June 2004. Each results file records the rule, its eras and its counts under `lag_rule`; the sources are in [METHODOLOGY.md](../METHODOLOGY.md#filing-lag) (Filing Lag). Against the 45-day lag, lr-1 moves the books: 688 line-quarters held under 45 days leave (629 fail the floor, 48 are displaced, 11 on the tie-break) and 600 enter (477 refills, 123 newly passing), and 5,311 of the 54,360 line-quarters held read another fiscal-year row. Outside those counts are 49 exits and 19 entries the comparison ties to none of those causes, and 23 names that leave and 6 that enter unpriced.
- **Data checks:** no return cap. Data checks `dc-3` ([METHODOLOGY.md](../METHODOLOGY.md#data-checks)) clean each rebalance date's 12-day price window before the oscillation filter (check T: closed days, untraded and stale rows, the rebalance date's own bar included), hold a Thai NVDR and its ordinary line once (N), test the size floor and the tie-break on a checked cap (M), book reviewed rebuilds from the hand list (F), and list every return above +100% or below -50% (L). Each results file carries them under `data_checks`.
- **Transaction costs:** size-tiered, one-way: 0.1% above $10B market cap, 0.3% for $2-10B, 0.5% below $2B, on each booked name's checked cap. Only real trades are charged, each sized to the trade (the `trades` convention, METHODOLOGY.md, "Transaction Costs"): a name that enters pays on its whole weight, a name that leaves on the weight it drifted to, at the rate it last carried, and a name that stays on the gap between its drifted weight and the new equal weight. The trades are those of the names the run booked: a bought name it can't book pays no entry, a held one it can't book is charged as leaving, and under `--exit-method drop` the costs read the exit side as the returns do. There is no sale at the window's end; a quarter that goes to cash sells the book, and that sale is charged to the quarter before it. A market whose benchmark starts after its first invested quarter has its first buy-in on a quarter the metrics don't read, so its measured figures start with the book already held. A name with no cap pays the highest rate, 0.5%, as in fcf-conversion; the size floor leaves no booked name without one. The dollar breakpoints are converted to the leg's currency at a fixed rate per exchange (`costs.get_fx_per_usd`), recorded under `cost_model` with `"turnover": "trades"` (`null` on a `--no-costs` run). With `--full-holdings`, each booked name in `holdings_full` carries `cost_rate`, its one-way tier at that rebalance as a fraction: the rate charged on what it trades there, and on its sale at the next rebalance if it leaves.
- **Cost convention sensitivity:** the topics that charge through `costs.apply_costs` charge each booked name a full round trip every period, kept or not. `scripts/cost_conventions.py` reads a market's `--full-holdings` results file, recomputes each quarter from the listed names under the file's own convention (each must match the stored return to 0.000002), and prints the market's CAGR and excess under both conventions and the difference. Under a round trip on every booked name each quarter, Brazil is the one ranked market whose class changes: from +1.20 a year (ahead) under trades to -0.43 (behind). With the dividend bound (+0.51, under Known limits, "Brazil's dividends") its round trip reads about +0.09, a tie.
- **Exits:** a holding with no price in the 10-day window after the exit date exits at its last traded price (`--exit-method ltp`, the default), read from the warehouse with check T's rules (a stale copy of the last trade doesn't count as one), and check F's flags on those fills sit in the `ltp` block.
- **Listing rules:** XETRA holds Germany-domiciled companies only, SIX Switzerland-domiciled companies only, and LSE pence-quoted (GBp) lines only. On every market, a security listed under more than one ticker (same ISIN) is held once. Share classes have their own ISINs, so two classes of one company can both be held (see Known limits).
- **Benchmark:** each market's own index, in local currency. The US is measured against SPY. South Africa, Italy and Malaysia have no local index in the data and are measured against the S&P 500 (SPY) in USD. China (SHZ + SHH) is measured against the SSE Composite, Norway against the Oslo All Share (`^OSEAX`), Australia against the ASX 200 (`^AXJO`) and Brazil against the Bovespa (`^BVSP`).
- **Risk-free rate (Sharpe):** fixed per market, from `REGIONAL_RISK_FREE_RATES` in `cli_utils.py` (2.0% US, 6.5% India, 0.1% Japan, 0.5% Switzerland, 3.5% UK).

## Results (January 2000 to 19 November 2026)

Every market runs to 2026-11-19 (`--end-date 2026-11-19`): 107 full quarters from the January 2000 rebalance and a partial one from 2026-10-01, 48 of its 92 days. CAGR, max drawdown and excess count the partial quarter. Sharpe divides by the full quarters' volatility (METHODOLOGY.md, "Run Window").

Of the 16 markets measured against their own index over the full window, the screen beats it in 13: Taiwan (+6.41pp a year), Switzerland (+6.15), Hong Kong (+5.87), the UK (+5.12), Sweden (+4.81), Canada (+3.57), Thailand (+3.30), Singapore (+2.94), Germany (+2.52), Korea (+2.16), Australia (+2.06), India (+1.55) and Brazil (+1.20). China (-4.91), the US (-2.84 against SPY) and Japan (-2.76) trail. None ties (within the 0.2pp line). Norway beat the Oslo All Share by 1.25pp a year, measured from April 2013 only, so it isn't ranked with them. Every market was invested in at least half of its quarters (Norway in all 55 of its measured quarters), so none is too thin to test.

Four benchmarks include dividends, as the portfolio's returns do: SPY (US), the DAX (Germany), the Bovespa (Brazil) and the Oslo All Share GR (Norway). So Germany's and Brazil's margins, the US shortfall and Norway's +1.25pp are like for like. The other thirteen local indices are price indices, so those margins are overstated by roughly the index's dividend yield. Singapore's +2.94, Korea's +2.16, Australia's +2.06 and India's +1.55 are small enough that they may not survive a total-return comparison, and Japan and China would trail by more.

| Market | Benchmark | CAGR | Benchmark CAGR | Excess (pp) | Round trip excess (pp) | Sharpe | Benchmark Sharpe | Max DD | Benchmark max DD | Cash quarters | Avg names |
|---|---|---|---|---|---|---|---|---|---|---|---|
| India (NSE) | Sensex | 12.27% | 10.72% | +1.55 | +0.83 | 0.255 | 0.178 | -58.21% | -51.34% | 17 (2000-01 to 2004-01) | 29.8 |
| Taiwan (TAI) | TAIEX | 12.07% | 5.66% | +6.41 | +5.35 | 0.641 | 0.183 | -48.07% | -65.25% | 21 (2000-01 to 2005-01) | 30.0 |
| South Africa (JNB), not ranked | S&P 500 in USD | 10.83% | 7.94% | +2.90 | +0.45 | 0.121 | -0.064 | -37.38% | -43.86% | 18 (2000-01 to 2004-04) | 26.4 |
| Brazil (SAO) | Bovespa | 10.34% | 9.14% | +1.20 | -0.43 | -0.008 | -0.049 | -39.87% | -47.10% | 21 (2000-01 to 2005-01) | 28.8 |
| Canada (TSX) | TSX Composite | 8.91% | 5.34% | +3.57 | +2.58 | 0.474 | 0.185 | -37.01% | -41.58% | 0 | 29.9 |
| Switzerland (SIX) | SMI | 8.81% | 2.66% | +6.15 | +4.52 | 0.493 | 0.151 | -45.15% | -47.38% | 6 (2000-01 to 2001-04) | 28.6 |
| Sweden (STO) | OMX Stockholm 30 | 8.56% | 3.75% | +4.81 | +3.14 | 0.310 | 0.091 | -48.67% | -66.13% | 2 (2000-01, 2000-04) | 28.1 |
| Korea (KSC) | KOSPI | 8.21% | 6.05% | +2.16 | +1.15 | 0.282 | 0.121 | -49.84% | -52.73% | 21 (2000-01 to 2005-01) | 28.1 |
| Italy (MIL), not ranked | S&P 500 in USD | 8.21% | 7.94% | +0.28 | -1.31 | 0.295 | 0.298 | -56.26% | -43.86% | 18 (2000-01 to 2004-04) | 27.9 |
| Malaysia (KLS), not ranked | S&P 500 in USD | 7.72% | 7.94% | -0.22 | -1.77 | 0.473 | 0.359 | -30.91% | -43.86% | 25 (2000-01 to 2006-01) | 26.3 |
| Germany (XETRA) | DAX | 7.55% | 5.03% | +2.52 | +1.18 | 0.279 | 0.137 | -44.61% | -65.15% | 2 (2000-01, 2000-04) | 28.6 |
| Thailand (SET) | SET Index | 7.41% | 4.11% | +3.30 | +1.54 | 0.278 | 0.070 | -50.06% | -48.10% | 17 (2000-01 to 2004-01) | 29.3 |
| Hong Kong (HKSE) | Hang Seng | 6.90% | 1.02% | +5.87 | +5.02 | 0.186 | -0.094 | -52.26% | -50.50% | 2 (2000-01, 2000-04) | 27.5 |
| UK (LSE) | FTSE 100 | 6.81% | 1.69% | +5.12 | +4.15 | 0.210 | -0.129 | -41.14% | -43.69% | 0 | 29.9 |
| Australia (ASX) | ASX 200 | 5.99% | 3.93% | +2.06 | +0.88 | 0.164 | 0.031 | -47.65% | -44.74% | 0 | 28.1 |
| Singapore (SES) | STI | 5.56% | 2.63% | +2.94 | +1.47 | 0.204 | 0.007 | -51.87% | -51.50% | 17 (2000-01 to 2004-01) | 17.8 |
| US (NYSE + NASDAQ + AMEX) | S&P 500 (SPY) | 5.10% | 7.94% | -2.84 | -3.02 | 0.200 | 0.359 | -54.99% | -43.86% | 0 | 29.7 |
| Japan (JPX) | Nikkei 225 | 1.57% | 4.33% | -2.76 | -3.36 | 0.094 | 0.196 | -62.00% | -61.06% | 2 (2000-01, 2000-04) | 30.0 |
| China (SHZ + SHH) | SSE Composite | -1.27% | 3.65% | -4.91 | -5.40 | -0.123 | 0.041 | -87.13% | -66.96% | 1 (2015-10) | 29.0 |
| Norway (OSL), 2013-04 to 2026-11-19, short window, not ranked | Oslo All Share (`^OSEAX`) | 13.31% | 12.06% | +1.25 | -1.86 | 0.770 | 0.582 | -21.94% | -26.62% | 0 of 55 measured | 27.9 |

Returns are in local currency, after costs. Round trip excess is the excess when each booked name pays a full round trip every quarter (Cost convention sensitivity, under Parameters). Cash quarters are counted over the 108 rebalances and labelled by their rebalance month. Avg names is the average number of lines held in invested quarters; two lines of one company count as two. A figure below 30 means fewer than 30 names passed the screen, or the entry test (see Parameters) dropped some of them. The entry test dropped 40.4% of screened names in Singapore (17.8 held of 29.8 screened), 12.3% in Malaysia, 8.4% in Hong Kong, 6.2% in Australia, 5.9% in Italy, 3.3% in Brazil and 3.2% in China. Norway's 27.9 is over its 55 measured quarters; the file's `avg_stocks_when_invested`, 24.5, averages all 78 invested rebalances of the run, including the 23 before its window.

- **US:** 5.10% a year against 7.94% for SPY, with a Sharpe of 0.200 against 0.359 and a maximum drawdown of -54.99% (2008-01-01 to 2009-07-01) against -43.86%. It was invested in all 108 quarters and beat SPY in 46.73% of the 107 full ones.
- **Norway** is measured from April 2013, when `^OSEAX` starts: 55 quarters, all invested. Its 30 cash quarters (2000-01 to 2006-04 and 2009-07 to 2010-04) fall before that and aren't in its figures. Its CAGR covers 13.6 years, not 26.9, so it doesn't rank against the other rows.
- **South Africa, Italy, Malaysia** set a local-currency return against a USD index, so their excess mixes in the currency move and isn't a verdict either way. They publish no class (beats, ties or trails) and aren't in the counts above.
- **Cash quarters:** 220, in 16 of the 20 markets (the US, the UK, Canada and Australia have none). In 193 fewer than 10 names passed the screen. In the other 27, 10 or more passed but fewer than 10 passed the entry test (see Parameters): Singapore 12 (2001-04 to 2004-01, 5 to 9 buyable of 10 to 21), Brazil 9 (2003-01 to 2005-01, 5 to 9 of 10 to 12), Italy 3 (2003-10 to 2004-04, 8 of 10), Malaysia 2 (2005-10, 7 of 12, and 2006-01, 9 of 14) and China 1 (2015-10, 6 of 30). China's 2015-10 is the latest of all; outside it and Norway's, which fall before its measured window, the last is Malaysia's 2006-01.
- **Thin books:** 41 invested quarters hold fewer than 15 names, in 8 markets: South Africa 9, Singapore 7, Switzerland 6, Sweden 5, Norway 5 (all before its measured window), Germany 4, Korea 4 and India 1.
- **Singapore** holds 17.8 names on average in its 91 invested quarters, though 29.8 pass the screen. The entry test drops 1,095 of its 2,713 screened names (40.4%): 50.0% of the 76 screened before 2005, 35.5% in 2005 to 2009, 41.8% in 2010 to 2014, 46.2% in 2015 to 2019, 39.5% in 2020 to 2024 and 33.3% since 2025. The dropped slots aren't refilled (2024-10: 30 screened, 16 held). The test reads the dividend-adjusted price, so how many of those names had a printed close under S$1 isn't determined from these files.
- **China's drawdown**, -87.13%, runs from October 2007 to the window's end on 2026-11-19, and the book is still at its low there. The SSE Composite's own maximum is -66.96%.
- **Unranked lines:** the signal guard leaves 22,912 line-rebalances over the floor unranked, 11,450 with no traded bar in the 10 days and 11,462 with too short a history.
- **Exits:** 372 holdings had no price in the window after the exit date. 367 exited at their last traded price (91 in the US, none in Taiwan), and the other 5 had no bar to exit at and aren't in the book.
- **Sharpe:** compare it with the index's Sharpe in the same market, not across markets, because the risk-free rate differs (6.5% in India, 0.1% in Japan).

## Rerun November 2026

These results replace the October 2026 run's, which had a 200% cap on a single stock's return and a 1.1 cap on the ratio, no data checks and no universe rules, the market cap's floor and tie-break on the unchecked cap of a fiscal-year row read 45 days after its period end, cost tiers in unconverted dollars, a full round trip charged on every booked name every quarter, a grid typed to end in 2025, and no Australia or Brazil leg. What changed, all described in [METHODOLOGY.md](../METHODOLOGY.md):

- **Data checks dc-3 replace the 200% cap.** Every return is kept, check L lists those above +100% or below -50%, and check F's hand list books reviewed returns (Known limits, "The hand list"). The size floor and the tie-break read the checked cap. See [Data Checks](../METHODOLOGY.md#data-checks).
- **Universe rules ur-4.** Ordinary shares only, with the hand list, line starts, lookback clip and line ends above. See [Universe Rules](../METHODOLOGY.md#universe-rules).
- **Lag rule lr-1** (Filing lag, under Parameters). See [Filing Lag](../METHODOLOGY.md#filing-lag).
- **The ratio has no cap** (Signal).
- **Costs.** The tiers are converted at each leg's rate, and only real trades are charged (Transaction costs, under Parameters).
- **The run window**, pinned to 2026-11-19.
- **Australia and Brazil** are run and ranked.

## Rerun October 2026

The October 2026 files, which the November rerun replaced, themselves replaced a run from June 2026. They came from the campaign's changes, described in METHODOLOGY.md (Universe Construction, and Limitations: Survivorship Bias), and four changes to this screen:

- **Last-traded-price exits.** A holding with no price after the exit date exits at its last traded price instead of being dropped from the quarter. Each results file lists them under its `ltp` key.
- **Listing rules and same-ISIN dedup**, as under Parameters. The dedup runs before the top-30 cut, so a removed twin frees its slot.
- **Entry-side cash rule.** A quarter is cash when fewer than 10 screened names pass the entry test (an entry `adjClose` of at least 1.00, see Parameters). The June run decided cash on the screen count alone.
- **Price basis of the ratio.** The June run divided `adjClose` by the 52-week high. `adjClose` is back-adjusted for every later dividend, so a company scored lower the more it paid out after the rebalance date: the ranking used future dividends and shut dividend payers out. The ratio is now `close` over the high, both on the same basis.
- **Signal bar.** The June run took the latest bar up to 5 days after the rebalance date, while entry is the first close after it, so the first days of a rise counted towards both the ranking and the return. The signal bar is now the last traded bar in the 10 days up to the rebalance date. Lines that didn't trade (fund share classes, suspended stocks) had sat on their high and won ties.
- **Ties** at the cut go to the larger market cap, then the symbol.

METHODOLOGY.md ("What moved the third wave's numbers") says what that rerun moved, and none of its figures describes the books above.

## Usage

Run from the repository root. `--exit-method` defaults to `ltp`. The listing rules need no flag: they apply whenever XETRA, SIX or LSE is run as its own market.

A run goes to the latest close every market in it traded, with the last quarter partial (METHODOLOGY.md, "Run Window"). The committed files are the runs pinned to `--end-date 2026-11-19`, and the same pin rebuilds their window; it fixes the prices, not the vendor's later restatements. `--end-year 2025` stops at the October 2025 exit. A rerun for new figures gives every market one `--end-date` (`scripts/data_end.py --legs-file scripts/gate_legs/wave3.json --topic 52-week-high` prints the common date), so the comparison file holds one window: `rebuild_comparison.py` refuses markets that end on different dates.

The 20 files were produced at commit 2a92930 with 61 hand-list entries. Two of them, CAL.L 2001-04-01 and AEP.L 2026-04-01, book nothing on these books and were dropped from the code afterwards, so each file's rules block (`data_checks.rules.factor_hand`) carries the 61's hash (`entries_sha256`, starting `7f058356857c`) and the code's 59 have another. Rerun all 20 markets together: a single market rerun on the 59 would sit beside 19 files on the 61.

```bash
# US (NYSE + NASDAQ + AMEX), to the latest close
python3 52-week-high/backtest.py --preset us --verbose

# One market on the published window, to a file in the untracked root results/
python3 52-week-high/backtest.py --end-date 2026-11-19 --exchange XETRA --full-holdings --output results/52wh_XETRA.json

# What a market returns under each cost convention, from a --full-holdings file (it lists every booked name and its cost rate)
python3 scripts/cost_conventions.py 52-week-high/results/returns_SAO.json

# All 20 markets on the published window, into their results files. --full-holdings: gate 15 of scripts/verify_floor_guard.py recomputes each row from the lists, and refuses a results file without them
python3 52-week-high/backtest.py --end-date 2026-11-19 --preset us --full-holdings --output 52-week-high/results/returns_NYSE_NASDAQ_AMEX.json
for ex in NSE LSE XETRA JPX SHZ,SHH HKSE KSC TAI TSX SIX STO SET JNB OSL MIL KLS SES ASX SAO; do
  python3 52-week-high/backtest.py --end-date 2026-11-19 --exchange "$ex" --full-holdings --output "52-week-high/results/returns_${ex//,/_}.json"
done

# After all 20: rebuild the comparison file the charts read, then check it against the per-market files
python3 scripts/rebuild_comparison.py 52-week-high
python3 scripts/rebuild_comparison.py 52-week-high --check

# Charts from results/exchange_comparison.json, written to 52-week-high/charts/
python3 52-week-high/generate_charts.py

# The old exit rule
python3 52-week-high/backtest.py --exchange LSE --exit-method drop

# The 30 names a rebalance today would pick, before the entry test and cash rule; run it after the market's close
python3 52-week-high/screen.py --preset us
```

| Market | Arguments | Output file | Listing rule |
|--------|-----------|-------------|--------------|
| US | `--preset us` | `returns_NYSE_NASDAQ_AMEX.json` | |
| India | `--exchange NSE` | `returns_NSE.json` | |
| UK | `--exchange LSE` | `returns_LSE.json` | GBp lines only |
| Germany | `--exchange XETRA` | `returns_XETRA.json` | Germany-domiciled only |
| Japan | `--exchange JPX` | `returns_JPX.json` | |
| China | `--exchange SHZ,SHH` | `returns_SHZ_SHH.json` | |
| Hong Kong | `--exchange HKSE` | `returns_HKSE.json` | |
| Korea | `--exchange KSC` | `returns_KSC.json` | |
| Taiwan | `--exchange TAI` | `returns_TAI.json` | |
| Canada | `--exchange TSX` | `returns_TSX.json` | |
| Switzerland | `--exchange SIX` | `returns_SIX.json` | Switzerland-domiciled only |
| Sweden | `--exchange STO` | `returns_STO.json` | |
| Thailand | `--exchange SET` | `returns_SET.json` | |
| South Africa | `--exchange JNB` | `returns_JNB.json` | |
| Norway | `--exchange OSL` | `returns_OSL.json` | |
| Italy | `--exchange MIL` | `returns_MIL.json` | |
| Malaysia | `--exchange KLS` | `returns_KLS.json` | |
| Singapore | `--exchange SES` | `returns_SES.json` | |
| Australia | `--exchange ASX` | `returns_ASX.json` | |
| Brazil | `--exchange SAO` | `returns_SAO.json` | |

The arguments set the universe name written into the file: `--preset us` writes `US_MAJOR`, as the committed US file has. `--preset taiwan` adds TWO, so it doesn't reproduce the TAI file. `--preset canada` adds TSXV, and `--preset mexico` and `--preset israel` run exchanges lag rule `lr-1` doesn't list, so the current code refuses all three.

`--global` loops over the same 20 exchange sets, on one end date for all of them, and writes `returns_<exchanges>.json` next to the `--output` path, plus a comparison file. It isn't how these files were made: its US file carries the universe name `NYSE_NASDAQ_AMEX`, and a market that fails inside the loop is recorded as an error entry while its old file stays on disk. With `--full-holdings` its comparison file also holds every `holdings_full` list, which `rebuild_comparison.py` leaves to the per-market files, so rebuild it. Run the `--check` above after any rerun.

## Known limits

- **Survivorship.** The price data holds almost no company that stopped trading before 2015 (US) or 2020 (other markets), so the earlier years are measured on companies that survived at least that long. Last-traded-price exits can only capture companies that stopped trading after those dates. See METHODOLOGY.md (Limitations: Survivorship Bias).
- **REITs and their units stay.** Income lines sit near their 52-week high much of the time. ur-4 removes the preferred, preference, fund, note and warrant lines it names, and check N holds an NVDR with its ordinary line once; REITs and their units outside Japan stay (ur-4's keep list). Each results file lists every booked name (`holdings_full`).
- **Two lines of one company.** One line per ISIN isn't one line per company. Share classes have their own ISINs and stay: in Sweden at least one company has two share classes in the book in all 106 invested quarters (Investor in 67, Volvo in 44), in Canada at least one has two classes in at least 61 (ATCO in 19), and Swatch's UHR.SW and UHRN.SW sit together in 41 quarters in Switzerland. Roche's ROG.SW and Henkel's HEN3.DE are in no book. Avg names counts lines.
- **Size floor.** The floor compares the checked `key_metrics` market cap, in the company's reporting currency, with a floor set in the listing currency, unconverted, and takes the latest row readable under `lr-1` with no upper age limit.
- **Filing lag.** Month deadlines are stored as days from a 31 December year end, so `screen.py` run on a day other than the 1st of a month can read a row up to 3 days early. ASX's two months are 60 days, and its usual 30 June year end is due at 62, so `screen.py` run on 29 or 30 August reads such a row before its deadline. The full list is in METHODOLOGY.md (Filing Lag). On four legs some companies have a longer deadline than their market's count, and the vendor's exchange codes don't say which segment a line sits in, so their rows are read before that deadline:
  - AIM companies on the UK leg (six months);
  - Open Market companies on the Germany leg (six months on Scale, none for the rest);
  - foreign issuers on the Brazil leg (four months);
  - since September 2024, JSE general-segment companies on the South Africa leg (four months for the first required release). Read at 90 days, a year end in March, June, September or December moves to an earlier rebalance on this quarterly grid.
- **Splits inside the lookback.** The ratio reads the vendor's split-adjusted close and high. A split the vendor left unadjusted inside a line's 252 bars puts the window's high on another price scale until the split leaves the window, so the line ranks on a ratio that is too low or too high for up to a year. No check cleans a lookback: the data checks and `scripts/split_check.py` read the held windows, and a hand-list entry rebuilds a held return, not a ranking. Sabesp (SBSP3.SA) split 5-for-1 on 2026-04-29 and the vendor left it unadjusted; the 2026-04 holding is on the hand list, and the 2026-07 ranking of the lookback is not rebuilt (it changes one quarter's selection by -0.25 points). A scan of ASX's and SAO's books for splits in the lookback moves Australia -0.01 and Brazil +0.06 a year, under the 0.15 bar.
- **The hand list (check F).** Check F's hand list books 38 holdings of this topic: 35 rebuilt and 3 real, four of them (ABG.JO, TSG.JO, SCHA.OL and SCHB.OL) entries made for deleveraging that fall on this topic's grid. The rule names band flags whose close-basis swap moves a leg by 0.1 point or more, and 7 of the 38 carry one. The other 27 made for this topic sit outside the rule's wording: 18 rest on check L's listing of the return, 8 on the leg's committed split_check record, which lists the span with its adjClose return, and one, 600879.SS, a real entry, on a band flag of +0.0968, under 0.1. The four made for deleveraging carry band flags here that move their legs by under 0.1 point.
  - Larsen & Toubro, 2004-04-01 to 2004-07-01: in the 2004 cement demerger each old share became 0.5 new L&T share and 0.4 UltraTech CemCo share, and CemCo first traded on 2004-08-24, seven weeks after the exit, so the hand list books a range, -20.25% to -14.65% (CemCo at its first close, 260.20, to Grasim's open offer, Rs 342.60), at its midpoint, -17.45%, against adjClose's -38.47% for the L&T shares alone. Across the range India's excess moves +0.078 to +0.101 a year, +0.089 at the midpoint.
  - Deutsche Börse (DB1.DE), 2001-07-01 to 2001-10-01, is rebuilt (-5.7% against adjClose's -55.3%) though its band flag moves Germany's excess by under 0.1 point on a close-basis swap, where the rule's last clause books adjClose: the close changes scale on 2001-07-24 with no corporate action, and the entry rests on check L's listing of the fall. Two entries made for deleveraging, ABG.JO 2013-07-01 and TSG.JO 2011-10-01, also book rebuilt returns here though their band flags move South Africa's excess by under 0.1 point (+0.071 and +0.065).
  - Long March Rocket Technology (600879.SS), 2005-10-01 to 2006-01-01, stands on adjClose (-2.90%) as a no-change call: both its bars fall on market closures, and priced at the next sessions' closes, 11.22 to 12.01, it would book +7.04% and add +0.015 a year to China's excess.
  - 000629.SZ 2005-10-01 books -3.9% on a holiday exit bar (2006-01-03) whose adjClose is unscaled: the shares alone returned -10.4% to 2006-01-04 (the reform's 15 for 10 by the company's notice on CNINFO of 2005-11-02, on Eastmoney and Tencent daily bars) and about 0.0% with the put warrants at their listing reference price of RMB 1.526 (its notice of 2005-12-03), so -0.010 to +0.006 a year on China's excess; the flag is under the 0.1 review bar and adjClose stands.
  - Pennon's 2021 special dividend of 355p a share came with 2 new shares for every 3 (circular RNS of 2021-06-03, ex 2021-07-05). adjClose books the 355p on every old share and misses the 2 for 3, so PNN.L's 2021-07-01 holding books +48.0% where a holder got -1.6% (2/3 of a share at 1129.79p against 1132.28p, with the 355p and the 22.46p final reinvested at their ex-date closes). dc-3 books adjClose for its band flag, which is under 0.1 point; booked at -1.6% the UK would read 0.063 a year lower. Reed Elsevier's 2008 special distribution with a share consolidation (REL.L, 2008-01-01) is the same kind of event and is rebuilt on the hand list, since it carries no band flag and the rule's last clause doesn't reach it.
- **Band flags under the bar, swapped together.** Swapping every band flag under 0.1 that no entry books to the close basis at once moves a market's excess, under trades, by: Brazil -0.451, Hong Kong -0.301, Sweden -0.244, the UK -0.167, Norway -0.165, Germany -0.163, Canada -0.148, China -0.140, Italy -0.123, Taiwan -0.104, the US -0.069, South Africa -0.059, India -0.030, Switzerland -0.010, Singapore -0.009, Japan -0.005 and Thailand +0.009. Korea, Malaysia and Australia hold no such flag. No ranked market changes sides. Italy, which publishes no class, goes from ahead (+0.28) to a tie (+0.15).
- **Flagged last-traded-price fills.** Check F flags six of the 367 fills. An LTP fill takes no hand-list entry, so each stands as booked:
  - Itec (9964.T), held from 2023-01-01, is booked at the vendor's last bar, 1,345.98 yen on 2023-01-25 against the 2,691 entry close, a return of -50.0%. The Tokyo Stock Exchange delisted the shares that day after a management buyout (its notice of 2022-12-26). The offeror's tender offer at 2,700 yen a share succeeded (its report of 2022-10-25), and the company's notices of 2022-09-07 and 2022-12-26 said holders who had not tendered would receive 2,700 yen a share, the second for the fractions left by a 501,060-into-1 consolidation. The vendor's last two bars are not whole yen (2,691.96 on no volume on 2023-01-24, then half of that on 250,530,000 shares) and no notice explains a halving. Booked at 2,700 yen it would add about 0.061 points a year to Japan's excess.
  - 600269.SS 2006-01-01 is an LTP fill at the last trade before a halt from 2006-03-03 to 2006-05-05 (an asset purchase tied to the share-structure reform, the company's notices on CNINFO of 2006-03-03 and 2006-04-28); the fill's +3.2% is the exchange's +3.1% (8.93 to 9.21 on Eastmoney and Tencent daily bars), -0.0001 a year; marked to the first trade after the halt (10.13 on 2006-05-08) it would read +13.4%, +0.013 a year on China's excess.
  - 600299.SS 2006-01-01 is an LTP fill on two vendor price levels, the entry on the lower and the fill on the upper, so it books +108.3% where the exchange's closes give +23.5% (13.99 to 17.28, the last trade before the reform halt of 2006-03-23 to 2006-08-02, by the company's notices on CNINFO of 2006-03-06 and 2006-07-31) to +34.8% (from 12.82, the 2006-01-05 close; Eastmoney and Tencent daily bars): -0.098 to -0.113 a year on China's excess, which stays behind.
  - Ami Organics, renamed Acutaas Chemicals (NSE symbol ACUTAAS from 2025-06-02, NSE circular NSE/CML/68201 of 2025-05-27): the vendor's AMIORG.NS line ends 2025-06-24, so its 2025-04-01 holding exits on an LTP fill at 1,093.20, NSE's own close for ACUTAAS that day; to the window's exit bar, ACUTAAS's 1,095.80 on 2025-07-02, it would read -11.37% against -11.58%, +0.0003 points a year on India's excess. The fill's flagged 2:1 split of 2025-04-25, inside the holding, is already in both prices: the 1,236.33 entry close is half NSE's 2,472.65.
  - Einhell Germany's preference shares (EIN3.DE) took a new ISIN with a 1:3 split on 2024-08-06 (Frankfurt Stock Exchange notice of 2024-08-05), and the vendor dates the line delisted on 2024-08-05, so the 2024-07-01 holding is booked at its last bar in the LTP window, 57.90 on 2024-08-09 (-3.0%, both prices already on the post-split basis), though the shares traded on. To the line's last bar on file, 59.80 on 2024-09-03, it reads +0.2%: +0.004 a year on Germany.
  - EQPA5.SA 2026-01-01 exits on an LTP fill at 7.95 on 2026-03-02, B3's last round-lot trade before a gap with no round-lot trade from 2026-03-03 to 2026-04-12 (B3's daily quote files; odd lots traded in between), and books -53.2% against an entry of 17.00. Priced at the next round-lot trade, 10.06 on 2026-04-13, it would read -40.8%, which would move Brazil's excess +0.016 a year.
- **Held returns the hand list can't take.**
  - SLM.JO 2005-10-01 to 2006-01-01 books +32.6%: adjClose applies the 9:10 split row of 2005-10-19 as a consolidation (it steps x1.110 over the close that day), but the event was Sanlam's compulsory repurchase of one share in ten at R12.00 by a scheme whose timetable set the ex day for 2005-10-17 (Sanlam's announcement of 2005-07-11 and its annual report for 2005). Per original share, 0.9 share plus 120c with the cash reinvested at the ex-date close, the holding returns +19.4% (1,264c to 1,510c on the close), which would move South Africa's excess -0.040 a year. No entry can be listed: the span has no band flag and no check L listing, and split_check's record prices +228.6% where the file books +32.6%.
  - ACO-Y.TO, 2005-07-01 to 2005-10-01 (Canada): ATCO's 2005 two-for-one split (its split history: effected 2005-08-29) is unadjusted in both the close and adjClose, which halve on 2005-08-26, so the booked -42.2% would be about +15.5% per original share with the C$0.19 dividend of 2005-09-12 (the Class I line, ACO-X.TO, gains 14.5% over the same bars); about +0.07 on Canada's excess a year, left as booked because the run's bars and split_check's price the holding differently.
- **The split check's records** (`results/split_check/`, 11 markets). Two net over the 0.15 bar:
  - China: split check nets China's record at +0.2764 a year over 11 rebuilds, over the 0.15 bar, so a rebuilt China would read -4.64 against the stated -4.91 (trades) and stays behind. Six of the 11, worth +0.1321 together, can't be told apart from a price the vendor adjusted: 600037.SS (2006-03-02), 600509.SS (2007-12-13), 000759.SZ (2010-02-03), 000060.SZ (2007-05-22), 000969.SZ (2008-05-30) and 600325.SS (2008-05-20). So about half of the net rests on rows nobody can call.
  - South Africa: split check nets South Africa's record at -0.2145 a year over three rebuilds (SLM.JO -0.1921, SBK.JO -0.0225, FSR.JO 0.0000), over the 0.15 bar; South Africa publishes no class. SLM.JO's -0.1921 is on the record's +228.6%, so it isn't the -0.040 above, which is on the file's +32.6%.
  - Twelve rows were read as not an artifact and aren't rebuilt: 000629.SZ:2005-10-01:2005-11-07, 000039.SZ:2006-07-01:2006-07-20, 300088.SZ:2013-04-01:2013-06-13, 002567.SZ:2017-04-01:2017-06-06, 000016.SZ:2000-07-01:2000-07-26, 300009.SZ:2013-04-01:2013-06-13, 600000.SS:2016-04-01:2016-06-23 and 002030.SZ:2013-04-01:2013-06-19 in China, 0412.HK:2025-07-01:2025-09-19 in Hong Kong, POW.TO:2000-07-01:2000-07-05 in Canada, ELUX-A.ST:2001-01-01:2001-03-30 in Sweden and AD.MI:2016-07-01:2016-07-18 in Italy (each record's `not_artifact`).
  - CIMC (000039.SZ), 2006-07-01 to 2006-10-01: its 2005 distribution of RMB 3.80 cash and 1 new share from the capital reserve per 10, record date 2006-07-19, went ex 2006-07-20 (the distribution records in Tencent's and Sina Finance's data, Sina's giving 2006-07-13 as its announcement); that day the exchange's close went from 15.55 to 13.58, -1.5% for a holder with the new share and the cash, and the vendor's close already carries the 11:10 (its divisor to the exchange's close moves x1.101) and its adjClose the cash too (x1.025 over the close, -1.4% that day), so split_check's rebuild divides out a bonus both prices hold and the booked -19.4% stands (`--not-artifact 000039.SZ:2006-07-01:2006-07-20`).
- **Brazil's dividends.** Across the whole window, booking the vendor's dividend calendar moves Brazil's excess by a net -0.02 a year (the hand list's spans left out). The flagged shortfalls alone, holdings whose adjClose return sits 0.5 points or more under close plus the calendar's dividends, would move it +0.52 (+0.51 under a round trip), a bound a reader can't net away. Under trades Brazil stays ahead either way; what the bound does to the round trip is under Parameters (Cost convention sensitivity).
- **Malaysia's 2006-01 quarter** is held in cash: 14 names passed the screen and 9 had a usable entry price, one under the floor of 10, with SIME.KL removed by ur-4's hand list and the kept Sime Darby line, 4197.KL, failing the entry test. Booked at the benchmark's +2.8% for the quarter, Malaysia's excess would read 0.11 a year higher.
- **Closed-day rows outside the windows.** Check T cleans the 12-day window from each rebalance date, so a closed-day copy on the rebalance date moves and the signal falls back to the last traded bar. A closed-day row anywhere else in the 252 bars stays and can set the high: rows on another price scale (CM.TO's and TIH.TO's on 2003-12-26, DB1.DE's on 2002-12-24) set those lines' highs for the year after. In the books, 152 of 54,360 booked line-quarters rank on a 52-week high from a closed-day row that moves the ratio by 1% or more, 2 of them on a weekend: Sweden 42, Taiwan 21, Brazil 19, Italy 14, Korea 13, the UK 12, Germany 10 (DB1.DE's first three quarters of 2003 among them), Switzerland 7, China 6, Australia 6, Hong Kong 1 and Thailand 1, and none in the other 8 markets. That count rebuilds each line's window, and its ratios match the files' `avg_proximity_ratio` in every quarter whose screened names are all booked; Singapore has no such quarter, so its 0 isn't checked that way. Apart from that, 218 of the 20 markets' 2,160 rebalance dates carry vendor rows check T reads as a closed day's and moves (`data_checks.closed_dates`). The signal bar sits in a cleaned window only when the market traded on the rebalance date. When it didn't, as on 1 January in most markets, the signal bar comes from the 10 days before, which check T doesn't clean, so a traded copy on a closed day there can be it.
- **The oscillation filter reads later bars.** `remove_price_oscillations` cleans the price cache before the screen. It flags a row using up to two bars after it, and its tier 2 counts a line's mild oscillations over the whole run, so the 252-bar frame at a rebalance date is cleaned with hindsight, and the run can remove frame rows that a filter cut at that date would keep. A plain cut at each date would rank on phantom holiday prints, so the filter stays. Its effect on these books isn't measured.
- **Bars with no high.** The price fetch keeps only bars with a high above 0, and the same cache prices entries and exits, so a bar with no high is dropped: the signal then reads the traded bar before it, and an entry or an exit the next bar in its window. The results files don't count these bars.
- **China's B shares.** They are ordinary shares and stay, priced in US dollars (Shanghai) or Hong Kong dollars (Shenzhen) inside a leg measured in yuan against the SSE Composite, so their returns carry the currency move.
- **Lines listed first elsewhere.** A company's ordinary share listed on this market as well as its home one stays, at its local price: AZN.ST, ABB.ST, NDA-SE.ST, 0945.HK, AD.MI and FERG.L are among the books' holdings.
- **Clipped starts.** A line on ur-4's lookback-clip list ranks on its own bars only, so it can't rank until it has 100 of them, about five months after its first own day. A renamed line keeps its old ticker's bars in its window, as do the two first listings off the list (BNS, BILL.ST), and a shell, copy or receipt line the list doesn't name ranks on its predecessor's bars.
- **CTC-A.TO's start.** Canadian Tire's Class A Non-Voting line (CTC-A.TO) starts on 2006-05-05: before it the line's closes are mostly CTC.TO's, the company's other TSX line (129.70 on both on 2006-05-04, then 62.89 on CTC-A.TO's own first day). For 252 bars after the start the line's window still holds CTC.TO's highs, about twice its own price, so it can't rank near its 52-week high before 2007-05-04. The Canada book first holds it in 2007-07.
- **Entry floor.** The 1.00 entry test reads `adjClose`, which is back-adjusted for every dividend paid after the rebalance date, so it sits below the printed close, by more the earlier the quarter and the higher the payout. A name whose printed close was above 1.00 fails the test when later dividends push its adjusted price under 1.00. That is the same dependence on later dividends the October 2026 rerun removed from the ratio. Here it decides which screened names are held and, in 27 quarters (Singapore 12, Brazil 9, Italy 3, Malaysia 2, China 1), whether the book is invested at all. In invested quarters the test drops 40.4% of screened names in Singapore, 12.3% in Malaysia, 8.4% in Hong Kong, 6.2% in Australia, 5.9% in Italy, 3.3% in Brazil, 3.2% in China, 1.4% in Thailand and 0.9% or less in the other 12 markets, each of which drops at least one. These counts include names with no entry bar in the window. How many dropped names had a printed close above 1.00, and what that does to the results, isn't measured.
- **Charts.** The CAGR and drawdown comparison charts leave out a leg measured over a shorter window (Norway's CAGR and drawdown cover 2013 to 2026-11-19 only), one never invested and one with no benchmark CAGR, and name each in a footnote. The CAGR chart does draw South Africa, Italy and Malaysia beside the S&P 500, with an asterisk and a note that the gap mixes currencies, and the drawdown chart draws them too. Norway's own growth chart is titled "Norway (OSL), 2013 to 2026-11-19", and its "Cash" footer counts the 55 measured quarters (0%). On a run-window file the partial final year is the last point and the last, hatched bar, and the titles carry the file's window.
- **`screen.py`** runs one market at a time: it fetches the market's last 390 days of bars and its rules' inputs, as one rebalance of the backtest does. It lists the 30 names the screen picks, before the entry test and the cash rule (Parameters), which need an entry bar the day doesn't have yet, so a rebalance may hold fewer of them or cash. Run it after the market's close: it ranks on the day's own bar when the vendor has one, and before the close that bar can be unfinished. On the day itself no later bar exists, so check T's closed-day test is skipped (a vendor row on a market holiday that day can be the signal bar), and the dedup's preference for the line buyable at entry has no entry bar to read.

## Data Requirements

- `stock_eod`: close, high and volume for the signal; adjClose for the 1.00 entry test, for entry and exit returns, and for the last traded price at exit
- `key_metrics` (FY): marketCap
- `income_statement`, `stock_prices_non_split_adjusted_daily`, `splits_calendar`: the market-cap check and the split flags (data checks M and F)
- `income_statement` (FY `filingDate`, on US legs only): lag rule `lr-1`'s filing dates
- `profile`: exchange, country (XETRA and SIX rule), currency (LSE rule, dedup tie-break), isin and isActivelyTrading (dedup tie-break), companyName, isFund, isEtf, isAdr, cik and industry (universe rules `ur-4`)

## Files

| File | Purpose |
|------|---------|
| `backtest.py` | Historical backtest (January 2000 to the latest close) |
| `screen.py` | The 30 names a rebalance today would pick, on the backtest's own fetch and screen, before its entry test and cash rule |
| `generate_charts.py` | Charts from `results/exchange_comparison.json` |
| `README.md` | This file |
| `results/` | `returns_<market>.json` per market, `exchange_comparison.json`, and `split_check/` with the split check's records for 11 markets |
| `charts/` | Output of `generate_charts.py`: growth and yearly returns for each market, plus CAGR and maximum drawdown across markets. 14 are committed: the two comparison charts, and both charts of the US, India, Japan, Korea, Taiwan and Thailand. Run it locally for the rest |

## Data Source

Ceta Research (FMP financial data warehouse). Full methodology: [METHODOLOGY.md](../METHODOLOGY.md)
