"""Price rows the backtests leave out, from our register of known defects in FMP's data.

Generated: the register is kept outside this repo; edit it, not this file. known_defects.py reads it.
"""

RANGES = [
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2000-04-17", "last": "2025-02-20", "rows": "untraded",
     "symbols": [
         "ABG.JO", "ADH.JO", "AFE.JO", "AFH.JO", "AHL.JO", "AIP.JO", "AMS.JO", "ARA.JO", "ARI.JO", "BAT.JO",
         "BAW.JO", "BEL.JO", "BVT.JO", "CAT.JO", "CLS.JO", "CSB.JO", "DRD.JO", "ENX.JO", "GND.JO", "GRT.JO",
         "HDC.JO", "IMP.JO", "INL.JO", "ITE.JO", "JSE.JO", "KIO.JO", "LHC.JO", "MTN.JO", "NED.JO", "NTC.JO",
         "OCE.JO", "OMN.JO", "PPC.JO", "PPR.JO", "RES.JO", "RHB.JO", "RLO.JO", "SBK.JO", "SEB.JO", "SHP.JO",
         "SLM.JO", "SNT.JO", "SUI.JO", "SUR.JO", "SYG.JO", "TBS.JO", "TKG.JO", "TRE.JO", "TRU.JO", "TSG.JO",
         "VKE.JO", "VUN.JO", "WHL.JO", "ZED.JO"
     ]},
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2002-12-27", "last": "2002-12-27", "rows": "all",
     "symbols": [
         "ADH.JO", "AFE.JO", "CAT.JO", "CSB.JO", "OCE.JO", "OMN.JO", "PPC.JO"
     ]},
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2003-06-13", "last": "2003-06-13", "rows": "all",
     "symbols": [
         "ADH.JO", "BAT.JO", "CAT.JO", "HDC.JO", "ITE.JO", "SUR.JO"
     ]},
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2006-05-17", "last": "2006-05-17", "rows": "all",
     "symbols": [
         "BAW.JO", "INL.JO", "OCE.JO", "SBK.JO", "SHP.JO", "SLM.JO", "SNT.JO", "TRU.JO"
     ]},
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2006-06-16", "last": "2006-06-16", "rows": "all",
     "symbols": [
         "BAW.JO", "INL.JO", "SBK.JO", "SHP.JO", "SLM.JO", "SNT.JO", "TRU.JO"
     ]},
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2006-08-09", "last": "2006-08-09", "rows": "all",
     "symbols": [
         "BAW.JO", "CSB.JO", "INL.JO", "ITE.JO", "SBK.JO", "SHP.JO", "SLM.JO", "SNT.JO", "TRU.JO"
     ]},
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2006-09-25", "last": "2006-09-25", "rows": "all",
     "symbols": [
         "BAW.JO", "CSB.JO", "INL.JO", "SBK.JO", "SHP.JO", "SLM.JO", "SNT.JO", "TRU.JO"
     ]},
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2007-04-04", "last": "2007-04-04", "rows": "all",
     "symbols": [
         "ADH.JO", "AFE.JO", "AMS.JO", "ARI.JO", "BAW.JO", "BVT.JO", "CLS.JO", "CSB.JO", "DRD.JO", "GND.JO",
         "HDC.JO", "IMP.JO", "INL.JO", "JSE.JO", "KIO.JO", "MTN.JO", "NED.JO", "NTC.JO", "OCE.JO", "OMN.JO",
         "PPC.JO", "RLO.JO", "SBK.JO", "SHP.JO", "SLM.JO", "SNT.JO", "SUI.JO", "SUR.JO", "TBS.JO", "TKG.JO",
         "TRU.JO", "WHL.JO", "ZED.JO"
     ]},
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2008-04-28", "last": "2008-04-28", "rows": "all",
     "symbols": [
         "ADH.JO", "AFE.JO", "AMS.JO", "ARI.JO", "BAW.JO", "BVT.JO", "CLS.JO", "DRD.JO", "GND.JO", "HDC.JO",
         "IMP.JO", "INL.JO", "JSE.JO", "KIO.JO", "MTN.JO", "NED.JO", "NTC.JO", "PPC.JO", "RLO.JO", "SBK.JO",
         "SHP.JO", "SLM.JO", "SNT.JO", "SUI.JO", "TBS.JO", "TKG.JO", "TRU.JO", "WHL.JO", "ZED.JO"
     ]},
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2008-05-02", "last": "2008-05-02", "rows": "all",
     "symbols": [
         "ADH.JO", "AFE.JO", "AMS.JO", "ARI.JO", "BAW.JO", "BVT.JO", "CLS.JO", "DRD.JO", "GND.JO", "HDC.JO",
         "IMP.JO", "INL.JO", "JSE.JO", "KIO.JO", "MTN.JO", "NED.JO", "NTC.JO", "PPC.JO", "RLO.JO", "SBK.JO",
         "SHP.JO", "SLM.JO", "SNT.JO", "SUI.JO", "TBS.JO", "TKG.JO", "TRU.JO", "WHL.JO", "ZED.JO"
     ]},
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2009-04-22", "last": "2009-04-22", "rows": "all",
     "symbols": [
         "ADH.JO", "AFE.JO", "AIP.JO", "AMS.JO", "ARI.JO", "BAW.JO", "BVT.JO", "CSB.JO", "DRD.JO", "GND.JO",
         "INL.JO", "JSE.JO", "KIO.JO", "MTN.JO", "NED.JO", "NTC.JO", "PPC.JO", "RLO.JO", "SBK.JO", "SHP.JO",
         "SLM.JO", "SUI.JO", "TBS.JO", "TKG.JO", "TRU.JO", "VKE.JO", "WHL.JO"
     ]},
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2010-01-01", "last": "2010-01-01", "rows": "all",
     "symbols": [
         "ADH.JO", "AFE.JO", "AIP.JO", "AMS.JO", "ARI.JO", "BAW.JO", "BVT.JO", "CSB.JO", "DRD.JO", "GND.JO",
         "INL.JO", "JSE.JO", "KIO.JO", "MTN.JO", "NED.JO", "NTC.JO", "OCE.JO", "PPC.JO", "RES.JO", "RLO.JO",
         "SBK.JO", "SLM.JO", "SUI.JO", "SUR.JO", "TBS.JO", "TKG.JO", "TRU.JO", "VKE.JO", "WHL.JO"
     ]},
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2010-03-22", "last": "2010-03-22", "rows": "all",
     "symbols": [
         "ADH.JO", "AFE.JO", "AIP.JO", "AMS.JO", "ARI.JO", "BAW.JO", "BVT.JO", "CSB.JO", "DRD.JO", "GND.JO",
         "INL.JO", "ITE.JO", "JSE.JO", "KIO.JO", "MTN.JO", "NED.JO", "NTC.JO", "OCE.JO", "PPC.JO", "RES.JO",
         "RLO.JO", "SBK.JO", "SLM.JO", "SUI.JO", "SUR.JO", "TBS.JO", "TKG.JO", "TRU.JO", "VKE.JO", "WHL.JO"
     ]},
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2010-03-23", "last": "2010-03-23", "rows": "all",
     "symbols": [
         "ADH.JO", "AFE.JO", "AIP.JO", "AMS.JO", "ARI.JO", "BAW.JO", "BVT.JO", "CSB.JO", "DRD.JO", "GND.JO",
         "GRT.JO", "HDC.JO", "INL.JO", "ITE.JO", "JSE.JO", "KIO.JO", "MTN.JO", "NED.JO", "NTC.JO", "OCE.JO",
         "OMN.JO", "PPC.JO", "RES.JO", "RLO.JO", "SBK.JO", "SLM.JO", "SNT.JO", "SUI.JO", "SUR.JO", "TBS.JO",
         "TKG.JO", "TRU.JO", "VKE.JO", "VUN.JO", "WHL.JO"
     ]},
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2013-01-02", "last": "2013-01-02", "rows": "all",
     "symbols": [
         "AFE.JO", "AMS.JO", "ARI.JO", "BAW.JO", "CAT.JO", "CSB.JO", "DRD.JO", "GRT.JO", "HDC.JO", "INL.JO",
         "ITE.JO", "JSE.JO", "KIO.JO", "LHC.JO", "MTN.JO", "NED.JO", "NTC.JO", "OCE.JO", "OMN.JO", "RES.JO",
         "RLO.JO", "SBK.JO", "SLM.JO", "SNT.JO", "SUI.JO", "SUR.JO", "TBS.JO", "TRU.JO", "TSG.JO", "VKE.JO",
         "WHL.JO", "ZED.JO"
     ]},
    {"id": "jnb-adjclose-split-oscillation",
     "table": "fmp.stock_eod", "first": "2018-04-17", "last": "2018-04-17", "rows": "all",
     "symbols": [
         "ABG.JO", "AFH.JO", "AMS.JO", "ARI.JO", "BAW.JO", "ENX.JO", "GRT.JO", "INL.JO", "ITE.JO", "JSE.JO",
         "KIO.JO", "LHC.JO", "NED.JO", "OCE.JO", "OMN.JO", "RES.JO", "RLO.JO", "SBK.JO", "SEB.JO", "SUR.JO",
         "SYG.JO", "TRU.JO", "VKE.JO", "ZED.JO"
     ]},
    {"id": "daily-prices-flip-between-two-scales",
     "table": "fmp.stock_eod", "first": "1970-01-01", "last": "1990-12-31", "rows": "untraded",
     "symbols": [
         "HUBB", "RLI", "UVV", "HBAN", "TM", "LEN", "EFX"
     ]},
    {"id": "daily-prices-flip-between-two-scales",
     "table": "fmp.stock_eod", "first": "2014-09-22", "last": "2021-09-21", "rows": "all",
     "symbols": [
         "HWM-P"
     ]},
    {"id": "daily-prices-flip-between-two-scales",
     "table": "fmp.stock_eod", "first": "2005-09-28", "last": "2024-05-24", "rows": "all",
     "symbols": [
         "NGLOY"
     ]},
    {"id": "daily-prices-miss-old-corporate-actions",
     "table": "fmp.stock_eod", "first": "1970-01-01", "last": "2008-04-23", "rows": "all",
     "symbols": [
         "NX"
     ]},
    {"id": "early-1970-prices-on-another-scale",
     "table": "fmp.stock_eod", "first": "1970-01-01", "last": "1995-06-08", "rows": "all",
     "symbols": [
         "BGCG.L"
     ]},
]
