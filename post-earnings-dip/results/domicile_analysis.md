# Post-earnings dip returns by company domicile

The published **+1.51%** is the 21-day mean for the full London sample.
For UK-domiciled companies the mean is **+1.40%**. It falls short of
the two-sided 5% significance threshold (t = 1.616, p = 0.1090). Only 108
of the 563 measured London returns come from UK-domiciled companies.
The two means are close. The significance tests below compare each mean with
zero and don't test whether home and foreign means differ.

## Results

Each event contributes to a window only when its return is available.
`n` counts those returns. CAR is the cumulative abnormal return
relative to the FTSE 100 for London and the DAX for Frankfurt.

| Exchange | Domicile | Events | 21-day n | Mean CAR | t | p | 63-day n | Mean CAR | t | p |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| LSE | All | 610 | 563 | +1.5140% | 3.505 | 0.0005 | 590 | -0.9518% | -1.221 | 0.2224 |
| LSE | Home | 109 | 108 | +1.4013% | 1.616 | 0.1090 | 108 | -0.7849% | -0.526 | 0.6003 |
| LSE | Foreign | 501 | 455 | +1.5143% | 3.055 | 0.0024 | 482 | -0.9850% | -1.100 | 0.2720 |
| XETRA | All | 295 | 295 | -0.0474% | -0.085 | 0.9321 | 292 | -1.8965% | -1.728 | 0.0851 |
| XETRA | Home | 134 | 134 | +0.3404% | 0.423 | 0.6731 | 132 | -3.3249% | -2.108 | 0.0370 |
| XETRA | Foreign | 161 | 161 | -0.3865% | -0.513 | 0.6088 | 160 | -0.7313% | -0.486 | 0.6279 |

## Classification and limits

Home means `fmp.profile.country` was `GB` on LSE or `DE` on XETRA in the
27 December 2026 snapshot. All 403 LSE and 189 XETRA symbols matched one
profile each with a known country, leaving zero unclassified events.
The one exception is `SSA.L`, the London line of Sistema, a Moscow company.
Its profile says `GB`, but those of the company's three other lines say `RU`
(read on 2 January 2027), so its one event counts as foreign.
The snapshot can differ from the country at the event date. It doesn't
establish where a company had its primary listing.

Quote currency gives a different split. Of 130 LSE events on lines quoted
in pence (`profile.currency = 'GBp'`), 24 were foreign. Three UK events had
other quote currencies. The study compares each line's return with the
local index without converting currencies, even when the currencies differ.

## Reproducing the figures

Use the frozen [London](post_dip_LSE_events.csv) and
[Frankfurt](post_dip_XETRA_events.csv) events. For each exchange, use the
home symbols below and assign every other symbol to the foreign group.
Keep repeated events. Within each group and the full exchange, pass the
non-missing values of `abnormal_ret_21d` and `abnormal_ret_63d` separately
to [`compute_car_stats`](../backtest.py). Skip `None` and blank fields.

The study winsorizes each sample at the 1st and 99th percentiles, using
zero-based sorted positions `floor(0.01 × n)` and `floor(0.99 × n)`.
The cutoffs vary by group, so the subgroup means needn't average back to
the full mean. Both full rows reproduce the original [LSE](post_dip_LSE.json)
and [XETRA](post_dip_XETRA.json) results.

The t-statistic divides the winsorized mean by its sample standard error.
Two-sided p-values use the unrounded statistic and a Student's t distribution
with `n−1` degrees of freedom. All 5% decisions agree with the study's
`abs(t) > 1.96` rule. These tests treat events as independent. Repeated
companies and overlapping windows can make the standard errors too small.
The p-values have no adjustment for multiple comparisons.

<details>
<summary>Home symbols in the frozen events</summary>

**LSE (68 symbols)**

```text
0OHK.L 0Z1Q.L ABDN.L ABF.L AJB.L ASC.L AUTO.L BARC.L BBOX.L BEZ.L BGEO.L BKG.L
BOO.L BP.L BRBY.L BT-A.L BYG.L BYIT.L CCL.L CHG.L CNA.L CWR.L DARK.L DGE.L
DLN.L DOTD.L ENOG.L FDEV.L GRG.L GSK.L HIK.L HL.L HMSO.L HOC.L IAG.L IDS.L
IHP.L ITV.L JD.L JDW.L KGF.L LLOY.L LSEG.L MGAM.L MRO.L MTRO.L NWG.L OCDO.L
ONT.L OSB.L PHLL.L PHNX.L PRSR.L PZC.L QLT.L RTO.L RWI.L SAFE.L SDR.L SGRO.L
SHEL.L SMWH.L SPT.L UTG.L VOD.L WISE.L WKP.L WTB.L
```

**XETRA (82 symbols)**

```text
1COV.DE 1U1.DE 8TRA.DE AAD.DE ADS.DE AFX.DE AG1.DE AIXA.DE BAYN.DE BMW3.DE
BOSS.DE CBK.DE CON.DE DB1.DE DBK.DE DEZ.DE DHER.DE DHL.DE DOU.DE DTE.DE
ELG.DE ENR.DE EVK.DE EVT.DE FME.DE FPE3.DE FRA.DE G1A.DE GFT.DE GLJ.DE HBM.DE
HEI.DE HFG.DE HLAG.DE HYQ.DE IFX.DE JEN.DE JUN3.DE KBX.DE KCO.DE KGX.DE
KRN.DE LHA.DE LXS.DE MBG.DE MRK.DE MTX.DE MUM.DE MUV2.DE NDA.DE NDX1.DE
NEM.DE P911.DE PFV.DE PUM.DE S92.DE SDF.DE SFQ.DE SGL.DE SHL.DE SIE.DE
SIX2.DE SMHN.DE SRT.DE SRT3.DE STM.DE SZG.DE SZU.DE TKA.DE TMV.DE TUI1.DE
UN0.DE UTDI.DE VOS.DE VOW.DE VOW3.DE VTSC.DE WAC.DE WAF.DE WCH.DE YOU.DE
ZAL.DE
```

</details>
