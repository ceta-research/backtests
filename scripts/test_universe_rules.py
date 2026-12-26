#!/usr/bin/env python3
"""Offline tests for the universe rules ur-1 (ordinary shares only, the dividend-yield rule), defensive-quality.

non_ordinary_sql() on profile rows shaped like the measured cases: a fund flag, the hand list
(SREA, ROG.SW beside RO.SW, CIG beside CIG-C, CHSCL), Korean preferred codes with digits and
letters against Samsung Epis's 0126Z0, German preference lines with an ISIN-stem sibling against
PNE3.DE (PNE's only line), Canadian preferreds against trust units, US hyphen suffixes against
share classes (BF-B, MKC-V, CIG-C), NASDAQ fifth letters against CENTA and GOOGL, name terms
against "China NT Pharma", depositary-share ADRs, "United" and "Service", and a Thai NVDR, which
stays for check N. yield_rule_sql() on FMX-like cross-currency lines, a
same-currency disagreement, the 25% ceiling, the sub-unit currencies, the bounds and the
missing-data policy. cik_shared() groups kept US lines by CIK. Each check also runs on a mutant
and has to fail.

ur-1 is frozen: with its defaults non_ordinary_sql() gives FROZEN's text, ORDINARY_RULES equals the
rules block of every committed defensive-quality results file, and UniverseRules().block() writes
FROZEN's JSON on an exercised run. ur-2 (cfg=UNIVERSE_RULES_V2) on PROFILE_V2: the keep list ahead of
every rule (JUP.L's fund flag, bond, note and REIT names, SALE and PTRN's series, BCE-PY.TO), the
longer hand list, Brazil's ISIN class with the ticker digit when there is no ISIN, ADRs and trusts and
LPs on US exchanges only, and ser only at a name's end. Every row also carries its ur-1 reason, so
ur-2 is opt-in. Each new reason has a mutant.

ur-2 is frozen at FROZEN_V2, ur-3 at FROZEN_V3 and ur-4 at FROZEN_V4, as ur-1 is at FROZEN: each version's config
JSON, its SQL, an exercised block, and the rules, line_starts, line_ends and lookback_clip blocks of every committed
results file of its topic (asset-growth, fcf-conversion, 52-week-high), with a file for each leg of the topic's
comparison and the same block in both. Tampered copies of the files must fail. ur-3 (cfg=UNIVERSE_RULES_V3) is ur-2 plus the
lines PROFILE_V3 holds (real profile rows: each new line reads known under ur-3 and None under ur-1 and
ur-2, the lines beside them stay), the new line starts, each out of a screen before its first own day, and
the line ends (COG, CLR, PEAK, GLT), each out of a screen after its last own day; ur-2 and ur-1 have no line ends.
without_lines_sql (the line-start and line-end filter), RowGuard (a screen guard's record) and guarded_sql (a
guard's paired or unranked candidates) are checked here too, with asset growth and fcf-conversion running data_utils'
copies, as they run its load_universe (the universe fetch).

ur-4 (cfg=UNIVERSE_RULES_V4) is ur-3 plus the lines
PROFILE_V4 holds (real profile rows: each added line reads known under ur-4 and None under ur-3), jpx_reit (a JPX
line whose profile industry starts with REIT; JPX's other lines and REITs on other exchanges stay), its own rule,
kept, line-start and line-end texts, the new line starts (de-SPAC lines, spin-offs, LUMI.ST, US receipt switches and
two unclipped first listings among them),
lookback_clip (the starts whose earlier bars are a shell's, another company's or a fund's, or depositary receipts',
listed in the block on a leg holding one) and
BCE-PY.TO's line end, which acts on a keep-list line. Each has must-fail mutants.

ur-5 (cfg=UNIVERSE_RULES_V5) is ur-4 plus the lines PROFILE_V5 holds (real profile rows: HFC and MLHR, old tickers
whose renamed lines DINO and MLKN carry their history and stay, the business development companies OBDE and MFIC,
BD15.L, Tate & Lyle's preference line, whose ordinary line TATE.L stays, NOTES_V5, fifteen US notes lines whose name
the name terms miss, whose issuers' commons (PRU, WAL) stay, AN3PG.AX, AN3PL.AX and WBCPL.AX, bank capital notes
under the bank's name, whose share WBC.AX stays, PDPA, a term preferred under its issuer's plain name, and ASIZ.L, a
zero dividend preference line; each reads known under ur-5 and as under ur-4 otherwise), with ur-4's texts, order,
line starts, line ends and lookback clip. No topic stores it yet, so it has no freeze. Its rows and shape have
must-fail mutants.

ur-6 (cfg=UNIVERSE_RULES_V6) is ur-5 plus NEW_KNOWN_V6: the par scan's 26 US lines (PAR_V6) and the CIK scan's 17
(CIK_V6), notes, preferreds, units and a warrant under their issuers' names. PROFILE_V6 holds a real row for each,
reading known under ur-6 and kept under ur-5, and one for every line on their CIKs that ur-5 keeps with a positive
yield, and for PLGO, which stay under both. ur-5's shape and mutant checks run on it through added_shape_failures
and added_mutants. No topic stores it yet, so it has no freeze.

sr-1 (cfg=SCREEN_RULES_V1) is the rule a live screen applies where its backtest applies none: ur-6 with the index rule
off (no us_adr, us_trust_lp or jpx_reit) and ur-6's hand list less its four ADR lines. On SCREEN_KINDS (a warrant, a
preferred, a SPAC unit, a SPAC right and a fund, shaped like the live screens' lists) and every ur-6 case, it reads
as ur-6 does except the lines in SR1_KEPT, which it keeps; screen_ordinary_sql pastes it as a filter. ur-6 keeps its
index reasons. Its config, texts and the flag have must-fail mutants.

screen_traded_sql is the traded test a standalone live screen pastes beside sr-1: a line stays only with a stock_eod
bar of volume and adjClose above zero on the SCREEN_TRADED_DAYS days to the day, both ends in. TRADED_CASES hold
each edge on a fixed day, and its mutants (the window, either bound, either test, the symbol link, the guard and the
default day) must fail.

Usage: python scripts/test_universe_rules.py
"""
import copy
import glob
import json
import os
import re
import sys
import tempfile
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)
sys.path.insert(0, os.path.join(ROOT, "scripts"))
import data_utils as du   # noqa: E402
from test_data_checks import load_base, load_topic   # noqa: E402

FROZEN = "9b72870"   # the commit defensive-quality's published ur-1 results ran on
FROZEN_V2 = "2a741b7"   # ur-2 as asset-growth's committed results ran it
FROZEN_V3 = "3f10fd6"   # ur-3 as fcf-conversion's committed results ran it (their merge)
FROZEN_V4 = "dca4c66"   # ur-4 as 52-week-high's committed results ran it (their merge)


def check(cond, what):
    if not cond:
        raise SystemExit(f"FAIL: {what}")


F = False
# symbol, exchange, companyName, isin, isFund, isEtf, reason wanted (None = an ordinary line, kept)
PROFILE = [
    ("TRIG.L", "LSE", "The Renewables Infrastructure Group Limited", "GG00BBHX2H91", True, F, "fund_flag"),
    ("PGINVIT-IV.NS", "NSE", "POWERGRID Infrastructure Investment Trust", "INE0GGX23010", F, True, "fund_flag"),
    ("SREA", "NYSE", "Sempra", "US8168516040", F, F, "known"),
    ("SRE", "NYSE", "Sempra", "US8168511090", F, F, None),
    ("ROG.SW", "SIX", "Roche Holding AG", "CH0012032048", F, F, "known"),
    ("RO.SW", "SIX", "Roche Holding AG", "CH0012032113", F, F, None),
    ("CIG", "NYSE", "Companhia Energética de Minas Gerais", "US2044096012", F, F, "known"),
    ("CIG-C", "NYSE", "Companhia Energética de Minas Gerais", "US2044098828", F, F, None),
    ("CHSCL", "NASDAQ", "CHS Inc.", "US12542R8034", F, F, "known"),
    ("005935.KS", "KSC", "Samsung Electronics Co., Ltd.", "KR7005931001", F, F, "korean_preferred"),
    ("005930.KS", "KSC", "Samsung Electronics Co., Ltd.", "KR7005930003", F, F, None),
    ("00279K.KS", "KSC", "AMOREPACIFIC Group", "KR700279K010", F, F, "korean_preferred"),
    ("0126Z0.KS", "KSC", "Samsung Epis Holdings", "KR70126Z0002", F, F, None),
    ("HEN3.DE", "XETRA", "Henkel AG & Co. KGaA", "DE0006048432", F, F, "german_preference"),
    ("HEN.DE", "XETRA", "Henkel AG & Co. KGaA", "DE0006048408", F, F, None),
    ("DRW3.DE", "XETRA", "Drägerwerk AG & Co. KGaA", "DE0005550636", F, F, "german_preference"),
    ("DRW8.DE", "XETRA", "Drägerwerk AG & Co. KGaA", "DE0005550602", F, F, None),
    ("PNE3.DE", "XETRA", "PNE AG", "DE000A0JBPG2", F, F, None),
    ("BEP-PM.TO", "TSX", "Brookfield Renewable Partners L.P.", "CA11258F4067", F, F, "canadian_preferred"),
    ("BEI-UN.TO", "TSX", "Boardwalk Real Estate Investment Trust", "CA0966311064", F, F, None),
    ("PCG-PA", "NYSE", "Pacific Gas and Electric Company", "US6943082064", F, F, "us_suffix"),
    ("NUVB-WT", "NYSE", "Nuvation Bio Inc.", "US67080N1191", F, F, "us_suffix"),
    ("PHGE-UN", "AMEX", "BiomX Inc.", "US09090D1037", F, F, "us_suffix"),
    ("CELG-RI", "NYSE", "Bristol-Myers Squibb Company Ce", "US1101221406", F, F, "us_suffix"),
    ("BF-B", "NYSE", "Brown-Forman Corporation", "US1156372096", F, F, None),
    ("MKC-V", "NYSE", "McCormick & Company, Incorporated", "US5797801074", F, F, None),
    ("CHSCP", "NASDAQ", "CHS Inc.", "US12542R2094", F, F, "nasdaq_fifth_letter"),
    ("ACONW", "NASDAQ", "Aclarion, Inc.", "US6551871105", F, F, "nasdaq_fifth_letter"),
    ("ILMNV", "NASDAQ", "Illumina, Inc. Common Stock Ex-distribution When-Issued", None, F, F, "nasdaq_fifth_letter"),
    ("AEPPZ", "NASDAQ", "American Electric Power Company, Inc.", "US02557T3077", F, F, "nasdaq_fifth_letter"),
    ("CENTA", "NASDAQ", "Central Garden & Pet Company", "US1535272058", F, F, None),
    ("GOOGL", "NASDAQ", "Alphabet Inc.", "US02079K3059", F, F, None),
    ("ABCDW", "NYSE", "A Five Letter Line Off NASDAQ", "US0000000001", F, F, None),
    ("CMSD", "NYSE", "CMS Energy Corporation 5.875% Junior Subordinated Notes due 2079", "US125896BX79", F, F, "name_term"),
    ("DUKU", "NYSE", "Duke Energy Corporation Units 1.08.29", "US26441C7091", F, F, "name_term"),
    ("EAI", "NYSE", "Entergy Arkansas, Inc. 1M BD 4.875%66", "US29364D7958", F, F, "name_term"),
    ("SOLN", "NYSE", "Southern Company (The) 2019 Ser", "US8425878266", F, F, "name_term"),
    ("25935.T", "JPX", "Ito En Ltd. Pfd.", "JP3143000010", F, F, "name_term"),
    ("1011.HK", "HKSE", "China NT Pharma Group Company Limited", "KYG2114H1062", F, F, None),
    ("FOCL", "NASDAQ", "EDAP TMS S.A. American Depositary Shares", "US2683111098", F, F, None),
    ("UU.L", "LSE", "United Utilities Group PLC", "GB00B39J2M42", F, F, None),
    ("SCI", "NYSE", "Service Corporation International", "US8175651046", F, F, None),
    ("GSK", "NYSE", "GSK plc", "US37733W2044", F, F, None),
    ("KBANK-R.BK", "SET", "Kasikornbank Public Company Limited", "TH0016010R14", F, F, None),
    ("NUL", "NYSE", None, None, None, None, None),
]


def profile_con():
    con = duckdb.connect()
    con.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR, companyName VARCHAR, isin VARCHAR,"
                " isFund BOOLEAN, isEtf BOOLEAN, isAdr BOOLEAN, industry VARCHAR)")
    con.executemany("INSERT INTO profile VALUES (?, ?, ?, ?, ?, ?, NULL, NULL)", [r[:6] for r in PROFILE])
    return con


def ordinary_failures(sql_fn=du.non_ordinary_sql):
    con = profile_con()
    sql = sql_fn("p")
    f = []
    if ";" in sql or "\x08" in sql:
        f.append("non_ordinary_sql carries a ';' or a backspace (a non-raw '\\b')")
    got = dict(con.execute(f"SELECT p.symbol, {sql} FROM profile p").fetchall())
    for s, *_, want in PROFILE:
        if got.get(s) != want:
            f.append(f"{s}: {got.get(s)!r}, want {want!r}")
    # the share-link form: the same CASE pasted as a filter, beside the leg's own unqualified conditions
    kept = [r[0] for r in con.execute(f"SELECT symbol FROM profile p WHERE exchange IN ('XETRA', 'SIX')"
                                      f" AND ({sql}) IS NULL ORDER BY symbol").fetchall()]
    if kept != ["DRW8.DE", "HEN.DE", "PNE3.DE", "RO.SW"]:
        f.append(f"pasted as a filter keeps {kept}")
    return f


def ordinary_mutants():
    base = du.non_ordinary_sql
    return {
        "rule off": lambda p="p", profile="profile": "CAST(NULL AS VARCHAR)",
        "German without the sibling": lambda p="p", profile="profile": base(p, profile).replace(
            "AND EXISTS", "OR EXISTS", 1),
        "hand list empty": lambda p="p", profile="profile": base(p, profile, known=()),
        "Korean digits only": lambda p="p", profile="profile": base(p, profile).replace("[0-9A-Z]{6}", "[0-9]{6}", 1),
    }


# vendor yield, dividends paid, FY market cap, trading currency, reporting currency, reason wanted
YIELD_CASES = [
    (0.30, -3.0e9, 1.0e10, "USD", "USD", "above_ceiling"),
    (0.30, -3.0e9, 1.0e10, "USD", "MXN", "above_ceiling"),
    (0.25, -2.5e9, 1.0e10, "USD", "USD", None),                 # the ceiling is strict
    (0.13, -2.55e8, 1.0e10, "USD", "MXN", "cross_currency"),    # FMX's low end: 5.1 times its own paid yield
    (0.05, -1.0e8, 1.0e10, "USD", "USD", None),                 # same currency: disagreement kept
    (0.05, -1.0e8, 1.0e10, "GBp", "GBP", None),                 # pence quote, pound report
    (0.05, -1.0e8, 1.0e10, "ZAc", "ZAR", None),
    (0.05, -1.0e8, 1.0e10, "ILA", "ILS", None),
    (0.05, -4.4e8, 1.0e10, "HKD", "CNY", None),                 # cross, ratio 1.136: agrees
    (0.0625, -7.8125e8, 1.0e10, "HKD", "CNY", None),            # ratio 0.8 (exact in binary): the bound keeps
    (0.078125, -6.25e8, 1.0e10, "HKD", "CNY", None),            # ratio 1.25 (exact): the bound keeps
    (0.0624, -7.8125e8, 1.0e10, "HKD", "CNY", "cross_currency"),  # just under 0.8
    (0.0782, -6.25e8, 1.0e10, "HKD", "CNY", "cross_currency"),    # just over 1.25
    (0.05, 4.4e8, 1.0e10, "HKD", "CNY", None),                  # a positive paid figure reads as its size
    (0.05, None, 1.0e10, "USD", "MXN", "unverifiable"),         # no same-FY cash-flow row
    (0.05, 0.0, 1.0e10, "USD", "MXN", "unverifiable"),          # zero paid
    (0.05, -5.0e8, None, "USD", "MXN", "unverifiable"),         # no FY cap
    (0.05, -5.0e8, 0.0, "USD", "MXN", "unverifiable"),
    (None, -5.0e8, 1.0e10, "USD", "MXN", None),                 # no vendor yield: nothing to check
    (0.05, None, 1.0e10, None, "MXN", None),                    # trading currency unknown
    (0.05, None, 1.0e10, "USD", None, None),                    # reporting currency unknown
    (0.05, None, 1.0e10, "usd", "USD", None),                   # case
]


def yield_failures(sql_fn=du.yield_rule_sql):
    con = duckdb.connect()
    con.execute("CREATE TABLE t(i INTEGER, vendor DOUBLE, paid DOUBLE, cap DOUBLE, trade VARCHAR, report VARCHAR)")
    con.executemany("INSERT INTO t VALUES (?, ?, ?, ?, ?, ?)", [(i, *c[:5]) for i, c in enumerate(YIELD_CASES)])
    sql = sql_fn("vendor", "paid", "cap", "trade", "report")
    f = [] if ";" not in sql else ["yield_rule_sql carries a ';'"]
    got = dict(con.execute(f"SELECT i, {sql} FROM t").fetchall())
    for i, c in enumerate(YIELD_CASES):
        if got[i] != c[5]:
            f.append(f"{c[:5]}: {got[i]!r}, want {c[5]!r}")
    if du.paid_yield(-5.2e8, 1.0e10) != 0.052 or du.paid_yield(None, 1e10) is not None or \
            du.paid_yield(-5.2e8, 0.0) is not None:
        f.append("paid_yield")
    return f


def yield_mutants():
    base = du.yield_rule_sql
    return {
        "same-currency lines checked too": lambda *a: base(*a).replace(" = ", " = 'never' AND 'x' = ", 1),
        "sub-units not mapped": lambda *a: base(*a).replace("'ZAc'", "'ZAx'"),
        "missing data kept": lambda *a: base(*a).replace("'unverifiable'", "NULL", 1),
        "ceiling off": lambda *a: base(*a).replace("> 0.25", "> 25.0", 1),
    }


def cik_failures(fn=du.cik_shared):
    rows = [{"symbol": "BF-B", "exchange": "NYSE", "cik": "0000014693", "non_ordinary": None},
            {"symbol": "BF-A", "exchange": "NYSE", "cik": "0000014693", "non_ordinary": None},
            {"symbol": "SRE", "exchange": "NYSE", "cik": "0001032208", "non_ordinary": None},
            {"symbol": "SREA", "exchange": "NYSE", "cik": "0001032208", "non_ordinary": "known"},
            {"symbol": "X.TO", "exchange": "TSX", "cik": "0000000001", "non_ordinary": None},
            {"symbol": "Y.TO", "exchange": "TSX", "cik": "0000000001", "non_ordinary": None},
            {"symbol": "NOC1", "exchange": "NASDAQ", "cik": None, "non_ordinary": None},
            {"symbol": "NOC2", "exchange": "NASDAQ", "cik": None, "non_ordinary": None},
            {"symbol": "BF-B", "exchange": "NYSE", "cik": "0000014693", "non_ordinary": None}]
    got = fn(rows)
    want = [{"cik": "0000014693", "symbols": ["BF-A", "BF-B"]}]
    return [] if got == want else [f"cik_shared {got}, want {want}"]


# ---------------------------------------------------------------- ur-1 frozen

def ur_run(mod):
    """mod.UniverseRules() after one sector query (PROFILE, BF-A beside BF-B) and one screen's yield drops,
    as the JSON text a results file would hold."""
    ur = mod.UniverseRules()
    lines = PROFILE + [("BF-A", "NYSE", "Brown-Forman Corporation", None, F, F, None)]
    ur.sector_rows([{"symbol": s, "exchange": ex, "cik": "0000014693" if s.startswith("BF-") else None,
                     "companyName": n, "non_ordinary": want} for s, ex, n, *_, want in lines])
    ur.yield_drops([("FMX", "cross_currency", 1719792000, 0.13, -2.55e8, 1.0e10, "USD", "MXN"),
                    ("AAA", "above_ceiling", 1719792000, 0.30, -3.0e9, 1.0e10, "USD", "USD")], date(2025, 7, 1))
    return json.dumps(ur.block())


def freeze_failures(frozen, mod=du):
    """mod's ur-1 against FROZEN's data_utils and defensive-quality's committed results."""
    f = []
    for a, kw in (((), {}), (("q",), {}), (("p", "prof"), {}), ((), {"known": ()})):
        if mod.non_ordinary_sql(*a, **kw) != frozen.non_ordinary_sql(*a, **kw):
            f.append(f"non_ordinary_sql{a} {kw} differs from {FROZEN}'s")
    files = sorted(glob.glob(os.path.join(ROOT, "defensive-quality", "results", "returns_*.json")))
    rules = json.loads(json.dumps(mod.ORDINARY_RULES))
    for path in files:
        with open(path) as fh:
            stored = json.load(fh)["universe_rules"]
        if stored["version"] != "ur-1" or stored["ordinary_shares"]["rules"] != rules:
            f.append(f"ORDINARY_RULES differs from {os.path.basename(path)}'s rules block")
    if not files:
        f.append("no committed defensive-quality results file")
    empty = mod.UniverseRules().block()
    if list(empty) != ["version", "ordinary_shares", "dividend_yield"] or empty["version"] != "ur-1":
        f.append(f"UniverseRules().block() keys {list(empty)}, version {empty.get('version')}")
    if ur_run(mod) != ur_run(frozen):
        f.append(f"UniverseRules().block() JSON differs from {FROZEN}'s")
    v1 = mod.UNIVERSE_RULES_V1
    if not (v1["ordinary"] is mod.ORDINARY_RULES and v1["known"] is mod.NON_ORDINARY_KNOWN
            and v1["name_terms"] is mod.NAME_TERMS and v1["keep"] == () and v1["v2"] is False
            and v1["dividend_yield"] is True and v1["version"] == "ur-1"):
        f.append("UNIVERSE_RULES_V1 is not ur-1's objects")
    return f


def freeze_mutant():
    """du with one line appended to ur-1's hand list (its SQL, its rules text and its block)."""
    extra = ("XMUT", "notes", "a line the frozen hand list never held")
    known = du.NON_ORDINARY_KNOWN + (extra,)
    entry = dict(zip(("symbol", "kind", "evidence"), extra))
    rules = dict(du.ORDINARY_RULES, known=du.ORDINARY_RULES["known"] + [entry])
    cfg = dict(du.UNIVERSE_RULES_V1, ordinary=rules, known=known)
    return SimpleNamespace(
        non_ordinary_sql=lambda p="p", profile="profile", known=None: du.non_ordinary_sql(p, profile, known, cfg=cfg),
        ORDINARY_RULES=rules, NON_ORDINARY_KNOWN=known, NAME_TERMS=du.NAME_TERMS, UNIVERSE_RULES_V1=cfg,
        UniverseRules=lambda: du.UniverseRules(cfg))


# ---------------------------------------------------------------- ur-2

T = True
# symbol, exchange, companyName, isin, cik, isFund, isEtf, isAdr, ur-2 reason wanted, ur-1 reason wanted
PROFILE_V2 = [
    ("SJT", "NYSE", "San Juan Basin Royalty Trust", "US7982411057", "0000319655", F, F, F, "us_trust_lp", None),
    ("DMLP", "NASDAQ", "Dorchester Minerals, L.P.", "US25820R1059", "0001172358", F, F, F, "us_trust_lp", None),
    ("EPD", "NYSE", "Enterprise Products Partners L.P.", "US2937921078", "0001061219", F, F, F, "us_trust_lp", None),
    ("MPLX", "NYSE", "MPLX Lp", "US55336V1008", "0001552000", F, F, F, "us_trust_lp", None),
    ("MARPS", "NASDAQ", "Marine Petroleum Trust", "US5684231070", "0000062362", F, F, F, "us_trust_lp", None),
    ("APLP", "NASDAQ", "Archrock Partners, L.P. repres", None, "0001367064", F, F, F, "us_trust_lp", None),
    ("NEN", "AMEX", "New England Realty Associates Limited Partnership", "US6442061049", "0000746514", F, F, F,
     "us_trust_lp", None),
    ("MSB", "NYSE", "Mesabi Trust", "US5906721015", "0000065172", F, F, F, "us_trust_lp", None),
    ("FISK", "AMEX", "Empire State Realty OP, L.P.", "US2921023089", "0001553079", F, F, F, "us_trust_lp", None),
    ("RPRX", "NASDAQ", "Royalty Pharma plc", "GB00BMVP7Y09", "0001802768", F, F, F, None, None),
    ("GROY", "AMEX", "Gold Royalty Corp.", "CA38071H1064", "0001834026", F, F, F, None, None),
    ("NTRS", "NASDAQ", "Northern Trust Corporation", "US6658591044", "0000073124", F, F, F, None, None),
    ("FRT", "NYSE", "Federal Realty Investment Trust", "US3137451015", "0000034903", F, F, F, None, None),
    ("XYZP", "NASDAQ", "XYZ Partners Acquisition Corp", "US0000000002", None, F, F, F, None, None),
    ("CORR", "NYSE", "CorEnergy Infrastructure Trust, Inc.", "US21870U5020", "0001347652", F, F, F, None, None),
    ("BEP-UN.TO", "TSX", "Brookfield Renewable Partners L.P.", "BMG162581083", None, F, F, F, None, None),
    ("BEI-UN.TO", "TSX", "Boardwalk Real Estate Investment Trust", "CA0966311064", None, F, F, F, None, None),
    ("NVS", "NYSE", "Novartis AG", "US66987V1098", None, F, F, T, "us_adr", None),
    ("PBR", "NYSE", "Petróleo Brasileiro S.A. - Petrobras", "US71654V4086", "0001119639", F, F, T, "us_adr", None),
    ("BATS.L", "LSE", "British American Tobacco p.l.c.", "GB0002875804", None, F, F, T, None, None),
    ("LIN", "NYSE", "Linde plc", "IE000S9YS762", None, F, F, F, None, None),
    ("PETR4.SA", "SAO", "Petróleo Brasileiro S.A. - Petrobras", "BRPETRACNPR6", None, F, F, F, None, None),
    ("KLBN11.SA", "SAO", "Klabin S.A.", "BRKLBNCDAM18", None, F, F, F, None, None),
    ("KLBN3.SA", "SAO", "Klabin S.A.", "brklbnacnor1", None, F, F, F, None, None),
    ("GGBR4.SA", "SAO", "Gerdau S.A.", None, None, F, F, F, None, None),
    ("GGBR3.SA", "SAO", "Gerdau S.A.", None, None, F, F, F, None, None),
    ("CMIG4.SA", "SAO", "Companhia Energética de Minas Gerais", "BRCMIGACNPR3", None, F, F, F, None, None),
    ("CMIG3.SA", "SAO", "Companhia Energética de Minas Gerais", None, None, F, F, F, None, None),
    ("AXIA6.SA", "SAO", "Centrais Elétricas Brasileiras S.A. - Eletrobras", "BRELETACNPB7", None, F, F, F, None, None),
    ("ELET3.SA", "SAO", "Centrais Elétricas Brasileiras S.A. - Eletrobras", "BRELETACNOR6", None, F, F, F, None, None),
    ("ABCD3.SA", "SAO", "Abcd Industria S.A.", " ", None, F, F, F, None, None),
    ("TAEE11.SA", "SAO", "Transmissora Aliança de Energia Elétrica S.A.", "BRTAEECDAM10", None, F, F, F,
     "brazil_class", None),
    ("XPML11.SA", "SAO", "XP Malls Fundo de Investimento Imobiliario", "BRXPMLCTF000", None, F, F, F,
     "brazil_class", None),
    ("JBSS32.SA", "SAO", "Jbs N.V.", "BRJBSSBDR002", None, F, F, F, "brazil_class", None),
    ("TAEE11.SA", "SAO", "Transmissora Aliança de Energia Elétrica S.A.", None, None, F, F, F, "brazil_class", None),
    ("COCE5.SA", "SAO", "Companhia Energética do Ceará - Coelce", None, None, F, F, F, "brazil_class", None),
    ("X3YZ4.SA", "SAO", "X3YZ Participacoes S.A.", None, None, F, F, F, "brazil_class", None),
    ("AURA33.SA", "SAO", "Aura Minerals Inc.", None, None, F, F, F, "brazil_class", None),
    ("ABCD4.SA", "SAO", "Abcd Industria S.A.", " ", None, F, F, F, None, None),
    ("FESA4.SA", "SAO", "Cia de Ferro Ligas da Bahia-Ferbasa Pfd", "BRFESAACNPR5", None, F, F, F, "brazil_class",
     "name_term"),
    ("PETR3.SA", "SAO", "Petróleo Brasileiro S.A. - Petrobras", "BRPETRACNOR9", None, F, F, F, None, None),
    ("JBSS3.SA", "SAO", "JBS S.A.", "BRJBSSACNOR8", None, F, F, F, None, None),
    ("B3SA3.SA", "SAO", "B3 S.A. - Brasil, Bolsa, Balcão", None, None, F, F, F, None, None),
    ("VALE3.SA", "SAO", "Vale S.A.", "", None, F, F, F, None, None),
    ("SEER3.SA", "SAO", "Ser Educacional S.A.", "BRSEERACNOR5", None, F, F, F, None, "name_term"),
    ("KARNEL-B.ST", "STO", "Karnell Group AB ser. B", "SE0017832173", None, F, F, F, None, "name_term"),
    ("SOLN", "NYSE", "Southern Company (The) 2019 Ser", "US8425876021", "0000092122", F, F, F, "name_term",
     "name_term"),
    ("4286.HK", "HKSE", "Government of Hong Kong Special Administrative Region 3.5% 17-DEC-2027", "HK0001086013",
     None, F, F, F, "name_term", "name_term"),
    ("JUP.L", "LSE", "Jupiter Fund Management Plc", "GB00B53P2009", None, T, F, F, None, "fund_flag"),
    ("1414.T", "JPX", "SHO-BOND Holdings Co.,Ltd.", "JP3360250009", None, F, F, F, None, "name_term"),
    ("4764.TW", "TAI", "Double Bond Chemical Ind. Co., Ltd.", "TW0004764006", None, F, F, F, None, "name_term"),
    ("ABE.AX", "ASX", "Australian Bond Exchange Holdings Limited", "AU0000187577", None, F, F, F, None, "name_term"),
    ("5243.T", "JPX", "Note Inc.", "JP3759300001", None, F, F, F, None, "name_term"),
    ("NOTE.ST", "STO", "NOTE AB (publ)", "SE0001161654", None, F, F, F, None, "name_term"),
    ("SALE", "NASDAQ", "RetailMeNot, Inc. - Series 1", None, "0001475274", F, F, F, None, "name_term"),
    ("PTRN", "NASDAQ", "Pattern Group Inc. Series A Common Stock", "US70339W1045", "0001811935", F, F, F, None,
     "name_term"),
    ("MINDSPACE.NS", "NSE", "Mindspace Business Parks REIT Unit", "INE0CCU25019", None, F, F, F, None, "name_term"),
    ("348950.KS", "KSC", "JR Global REIT", "KR7348950007", None, F, F, F, None, "name_term"),
    ("BCE-PY.TO", "TSX", "BCE Inc.", "CA05534B8511", None, F, F, F, None, "canadian_preferred"),
    ("BCE-PA.TO", "TSX", "BCE Inc.", "CA05534B7943", None, F, F, F, "canadian_preferred", "canadian_preferred"),
    ("BCE.TO", "TSX", "BCE Inc.", "CA05534B7604", None, F, F, F, None, None),
    ("AFGB", "NYSE", "American Financial Group, Inc.", "US0259328070", "0001042046", F, F, F, "known", None),
    ("AFGC", "NYSE", "American Financial Group, Inc.", "US0259328807", "0001042046", F, F, F, "known", None),
    ("AFGD", "NYSE", "American Financial Group, Inc.", "US0259328724", "0001042046", F, F, F, "known", None),
    ("AFGE", "NYSE", "American Financial Group, Inc.", "US0259328641", "0001042046", F, F, F, "known", None),
    ("AFG", "NYSE", "American Financial Group, Inc.", "US0259321042", "0001042046", F, F, F, None, None),
    ("MGR", "NYSE", "Affiliated Managers Group, Inc.", "US0082528508", "0001004434", F, F, F, "known", None),
    ("MGRB", "NYSE", "Affiliated Managers Group, Inc.", "US0082528433", "0001004434", F, F, F, "known", None),
    ("MGRD", "NYSE", "Affiliated Managers Group, Inc.", "US0082528359", "0001004434", F, F, F, "known", None),
    ("SCHP.SW", "SIX", "Schindler Holding AG", "CH0024638196", None, F, F, F, "known", None),
    ("SCHN.SW", "SIX", "Schindler Holding AG", "CH0024638212", None, F, F, F, None, None),
    ("PBR-A", "NYSE", "Petróleo Brasileiro S.A. - Petrobras", "US71654V1017", "0001119639", F, F, T, "known", None),
    ("AZN", "NYSE", "AstraZeneca PLC", "GB0009895292", None, F, F, F, "known", None),
    ("RDS-B", "NYSE", "Shell plc", "US7802591070", None, F, F, F, "known", None),
    ("WIMI", "NASDAQ", "WiMi Hologram Cloud Inc.", "KYG9687V2040", None, F, F, F, "known", None),
    ("JHX", "NYSE", "James Hardie Industries plc", "IE000R94NGM2", None, F, F, F, "known", None),
    ("MAN3.DE", "XETRA", "MAN SE", None, None, F, F, F, "known", None),
    ("MAN.DE", "XETRA", "MAN SE", "DE0005937007", None, F, F, F, None, None),
    ("BASA.DE", "XETRA", "BASF Se", None, None, F, F, F, "known", None),
    ("BAS.DE", "XETRA", "BASF Se", "DE000BASF111", None, F, F, F, None, None),
    ("4332.HK", "HKSE", "Amgen Inc.", "US0311621009", None, F, F, F, "known", None),
    ("4333.HK", "HKSE", "Cisco Systems, Inc.", "US17275R1023", None, F, F, F, "known", None),
    ("4335.HK", "HKSE", "Intel Corporation", "US4581401001", None, F, F, F, "known", None),
    ("4336.HK", "HKSE", "Applied Materials, Inc.", "US0382221051", None, F, F, F, "known", None),
    ("4337.HK", "HKSE", "Starbucks-t", "US8552441094", None, F, F, F, "known", None),
    ("4338.HK", "HKSE", "Microsoft Corporation", "US5949181045", None, F, F, F, "known", None),
    ("029960.KS", "KSC", "Korea Environment Technology Co Ltd", None, None, F, F, F, "known", None),
    ("049070.KS", "KSC", "Intops Co Ltd", None, None, F, F, F, "known", None),
    ("064760.KS", "KSC", "Tokai Carbon Korea Co Ltd", None, None, F, F, F, "known", None),
    ("064760.KQ", "KOE", "Tokai Carbon Korea Co., Ltd.", "KR7064760002", None, F, F, F, None, None),
    ("069080.KS", "KSC", "Webzen Inc", None, None, F, F, F, "known", None),
    ("265520.KS", "KSC", "Advanced Process Systems Corporation", "KR7265520007", None, F, F, F, "known", None),
    ("GUD.AX", "ASX", "Amotiv Ltd.", "AU000000GUD2", None, F, F, F, "known", None),
    ("AOV.AX", "ASX", "Amotiv Limited", "AU0000340770", None, F, F, F, None, None),
]
NEW_KNOWN = {**dict.fromkeys(("AFGB", "AFGC", "AFGD", "AFGE", "MGR", "MGRB", "MGRD"), "notes"),
             "SCHP.SW": "certificate", "PBR-A": "preferred ADR", "MAN3.DE": "preferred", "BASA.DE": "second line",
             **dict.fromkeys(("AZN", "RDS-B", "WIMI", "JHX"), "ADR"),
             **dict.fromkeys(("4332.HK", "4333.HK", "4335.HK", "4336.HK", "4337.HK", "4338.HK"), "pilot line"),
             **dict.fromkeys(("029960.KS", "049070.KS", "064760.KS", "069080.KS", "265520.KS"), "kosdaq duplicate"),
             "GUD.AX": "renamed line"}
KEEP = {"JUP.L", "1414.T", "4764.TW", "ABE.AX", "5243.T", "NOTE.ST", "SALE", "PTRN", "MINDSPACE.NS", "348950.KS",
        "BCE-PY.TO"}
V2_ORDER = ["fund_flag", "known", "korean_preferred", "german_preference", "canadian_preferred", "us_suffix",
            "nasdaq_fifth_letter", "brazil_class", "us_adr", "us_trust_lp", "name_term"]
V4_ORDER = V2_ORDER[:-1] + ["jpx_reit", "name_term"]


def v2_sql(p="p", profile="profile", **kw):
    return du.non_ordinary_sql(p, profile, cfg=du.UNIVERSE_RULES_V2, **kw)


def v3_sql(p="p", profile="profile", **kw):
    return du.non_ordinary_sql(p, profile, cfg=du.UNIVERSE_RULES_V3, **kw)


def v2_rows():
    """PROFILE_V2, then every ur-1 case (no CIK, isAdr NULL) wanting its ur-1 reason under both versions."""
    return PROFILE_V2 + [(s, ex, n, isin, None, fu, et, None, w, w) for s, ex, n, isin, fu, et, w in PROFILE]


def profile_v2_con(rows=None, industry=False):
    """The profile table on rows' first 8 fields, industry NULL; industry=True reads it from the 9th (ur-4's rows)."""
    con = duckdb.connect()
    con.execute("CREATE TABLE profile(i INTEGER, symbol VARCHAR, exchange VARCHAR, companyName VARCHAR, isin VARCHAR,"
                " cik VARCHAR, isFund BOOLEAN, isEtf BOOLEAN, isAdr BOOLEAN, industry VARCHAR)")
    n = 9 if industry else 8
    con.executemany(f"INSERT INTO profile VALUES ({', '.join('?' * (n + 1))}{'' if industry else ', NULL'})",
                    [(i, *r[:n]) for i, r in enumerate(v2_rows() if rows is None else rows)])
    return con


def v2_failures(sql_fn=v2_sql):
    """sql_fn's reasons on v2_rows (ur-2 column) and ur-1's on the same rows (ur-1 column)."""
    con, rows = profile_v2_con(), v2_rows()
    sql = sql_fn("p")
    f = [] if ";" not in sql and "\x08" not in sql else ["ur-2 SQL carries a ';' or a backspace"]
    for label, fn, col in (("ur-2", sql_fn, 8), ("ur-1", du.non_ordinary_sql, 9)):
        got = dict(con.execute(f"SELECT p.i, {fn('p')} FROM profile p").fetchall())
        f += [f"{label} {r[0]} ({r[3]!r}): {got[i]!r}, want {r[col]!r}" for i, r in enumerate(rows) if got[i] != r[col]]
    return f


def v2_mutants():
    us = du._sql_list(du.US_EXCHANGES)
    trust = f"regexp_matches(COALESCE(p.companyName, ''), '{du.US_TRUST_LP_TERMS}'"
    return {
        "keep list off": lambda p="p", profile="profile": du.non_ordinary_sql(
            p, profile, cfg=dict(du.UNIVERSE_RULES_V2, keep=())),
        "hand list empty": lambda p="p", profile="profile": v2_sql(p, profile, known=()),
        "Brazil class inverted": lambda p="p", profile="profile": v2_sql(p, profile).replace(
            "SUBSTR(UPPER(TRIM(p.isin)), 9, 2) = 'NO'", "SUBSTR(UPPER(TRIM(p.isin)), 9, 2) <> 'NO'", 1),
        "Brazil ticker route off": lambda p="p", profile="profile": v2_sql(p, profile).replace(
            "'[A-Z0-9]{4}3[A-Z]?[.]SA'", "'.*'", 1),
        "Brazil blank ISIN not routed": lambda p="p", profile="profile": v2_sql(p, profile).replace(
            "NULLIF(TRIM(p.isin), '') IS NOT NULL", "p.isin IS NOT NULL"),
        "Brazil no-ordinary test off": lambda p="p", profile="profile": v2_sql(p, profile).replace(
            " OR NOT EXISTS (SELECT 1 FROM profile _b", " OR FALSE AND NOT EXISTS (SELECT 1 FROM profile _b", 1),
        "Brazil BDRs as stand-ins": lambda p="p", profile="profile": v2_sql(p, profile).replace(
            "IN ('R0', 'F0')", "IN ('F0')", 1),
        "Brazil sibling ISIN case-sensitive": lambda p="p", profile="profile": v2_sql(p, profile).replace(
            "SUBSTR(UPPER(TRIM(_b.isin)), 9, 2) = 'NO'", "SUBSTR(TRIM(_b.isin), 9, 2) = 'NO'", 1),
        "Brazil issuer by ticker only": lambda p="p", profile="profile": v2_sql(p, profile).replace(
            "(CASE WHEN NULLIF(TRIM(p.isin), '') IS NOT NULL THEN SUBSTR(UPPER(TRIM(p.isin)), 3, 4)"
            " ELSE SUBSTR(p.symbol, 1, 4) END)", "SUBSTR(p.symbol, 1, 4)", 1),
        "ADR rule off": lambda p="p", profile="profile": v2_sql(p, profile).replace(
            "COALESCE(p.isAdr, FALSE)", "FALSE", 1),
        "ADR rule on every exchange": lambda p="p", profile="profile": v2_sql(p, profile).replace(
            f"p.exchange IN ({us}) AND COALESCE(p.isAdr", "COALESCE(p.isAdr", 1),
        "trust/LP rule off": lambda p="p", profile="profile": v2_sql(p, profile).replace(
            "THEN 'us_trust_lp'", "THEN NULL", 1),
        "trust/LP on every exchange": lambda p="p", profile="profile": v2_sql(p, profile).replace(
            f"p.exchange IN ({us}) AND {trust}", trust, 1),
        "trust/LP case-sensitive": lambda p="p", profile="profile": v2_sql(p, profile).replace(
            f"{trust}, 'i')", f"{trust})", 1),
        "ser anywhere in a name (ur-1's terms)": lambda p="p", profile="profile": v2_sql(p, profile).replace(
            f"'{du.NAME_TERMS_V2}'", f"'{du.NAME_TERMS}'", 1),
    }


def reason_failures(m=du):
    """Every reason each CASE can emit, in CASE order, is its rules' order; ur-2's and ur-3's order is V2_ORDER,
    ur-4's and ur-5's V4_ORDER, and their keep list is their first WHEN."""
    f = []
    sql = lambda v: m.non_ordinary_sql("p", cfg=getattr(m, f"UNIVERSE_RULES_{v}"))
    versions = (("ur-2", sql("V2"), m.ORDINARY_RULES_V2, V2_ORDER), ("ur-3", sql("V3"), m.ORDINARY_RULES_V3, V2_ORDER),
                ("ur-4", sql("V4"), m.ORDINARY_RULES_V4, V4_ORDER), ("ur-5", sql("V5"), m.ORDINARY_RULES_V5, V4_ORDER))
    for name, text, rules in (("ur-1", m.non_ordinary_sql("p"), m.ORDINARY_RULES), *(v[:3] for v in versions)):
        emitted = re.findall(r"THEN '([a-z_]+)'", text)
        if emitted != list(rules["order"]):
            f.append(f"{name} emits {emitted}, its rules order {list(rules['order'])}")
    keep = f"CASE WHEN p.symbol IN ({m._sql_list(s for s, _ in m.ORDINARY_KNOWN_V2)}) THEN NULL WHEN "
    for name, text, rules, order in versions:
        if list(rules["order"]) != order:
            f.append(f"{name} order {list(rules['order'])}")
        if not text.startswith(keep):
            f.append(f"{name}'s keep list is not its first WHEN")
    if "THEN NULL" in m.non_ordinary_sql("p"):
        f.append("ur-1 carries a keep list")
    return f


def v2_shape_failures():
    f = []
    known, keep, n1 = du.NON_ORDINARY_KNOWN_V2, du.ORDINARY_KNOWN_V2, len(du.NON_ORDINARY_KNOWN)
    if known[:n1] != du.NON_ORDINARY_KNOWN:
        f.append("ur-2's hand list does not start with ur-1's")
    if {s: k for s, k, _ in known[n1:]} != NEW_KNOWN or len(known) - n1 != len(NEW_KNOWN):
        f.append(f"ur-2's added lines {[e[:2] for e in known[n1:]]}")
    if {s for s, _ in keep} != KEEP:
        f.append(f"keep list {[s for s, _ in keep]}")
    for name, entries, width in (("hand list", known, 3), ("keep list", keep, 2)):
        syms = [e[0] for e in entries]
        if len(set(syms)) != len(syms):
            f.append(f"ur-2 {name} repeats a symbol")
        if not all(len(e) == width and all(isinstance(x, str) and x.strip() for x in e) for e in entries):
            f.append(f"ur-2 {name} has an empty or missing field")
    if {e[0] for e in known} & {e[0] for e in keep}:
        f.append("a symbol is on both the hand list and the keep list")
    r = du.ORDINARY_RULES_V2
    if list(r) != ["rule", "order", "kept", "known", "keep"]:
        f.append(f"ORDINARY_RULES_V2 keys {list(r)}")
    if r["known"] != [{"symbol": s, "kind": k, "evidence": e} for s, k, e in known] or \
            r["keep"] != [{"symbol": s, "evidence": e} for s, e in keep]:
        f.append("ORDINARY_RULES_V2's lists are not the hand list and the keep list")
    if re.search(r"#\d", json.dumps(r)):
        f.append("ur-2's rules text cites an issue or decision number")
    for name, terms in (("NAME_TERMS_V2", du.NAME_TERMS_V2), ("US_TRUST_LP_TERMS", du.US_TRUST_LP_TERMS)):
        if "'" in terms or ";" in terms or "\x08" in terms:
            f.append(f"{name} carries a quote, a ';' or a backspace")
    if du.NAME_TERMS_V2 != du.NAME_TERMS.replace(r"\bser\b", r"\bser$") or r"\bser\b" in du.NAME_TERMS_V2:
        f.append("NAME_TERMS_V2 is not ur-1's with ser anchored at the end")
    v2 = du.UNIVERSE_RULES_V2
    want = {"version": "ur-2", "ordinary": r, "known": known, "name_terms": du.NAME_TERMS_V2, "keep": keep,
            "v2": True, "dividend_yield": False, "class_twins": True, "line_starts": du.LINE_STARTS_V2}
    if v2 != want or v2["ordinary"] is not r or v2["known"] is not known or v2["keep"] is not keep:
        f.append("UNIVERSE_RULES_V2 is not ur-2's objects")
    b = du.UniverseRules(v2).block()
    if list(b) != ["version", "ordinary_shares", "class_stand_ins"] or b["version"] != "ur-2" or \
            b["ordinary_shares"]["rules"] is not r:
        f.append(f"UniverseRules(V2).block() keys {list(b)}, version {b.get('version')}")
    if re.search(r"#\d", du.CLASS_TWIN_RULE):
        f.append("the class-twin rule text cites an issue or decision number")
    # each keep line's row is one ur-2 would remove without the keep list
    nokeep = du.non_ordinary_sql("p", cfg=dict(du.UNIVERSE_RULES_V2, keep=()))
    got = dict(profile_v2_con().execute(f"SELECT p.symbol, {nokeep} FROM profile p"
                                        f" WHERE p.symbol IN ({du._sql_list(KEEP)})").fetchall())
    if sorted(s for s, w in got.items() if w) != sorted(KEEP):
        f.append(f"keep rows ur-2 would remove anyway: {sorted(s for s, w in got.items() if w)}")
    if {r[0] for r in PROFILE_V2 if r[8] == "known" and r[9] is None} != set(NEW_KNOWN):
        f.append("PROFILE_V2 lacks a row for an added hand-list line")
    return f


CLASS_TWIN_MAP = [   # isin_map rows: (symbol, isin), and the (sec_key, flag) mark_class_twins should leave
    ("PETR3.SA", "BRPETRACNOR9", None), ("PETR4.SA", "BRPETRACNPR6", "BRPETRACNOR9"),
    ("KLBN3.SA", "brklbnacnor1", None), ("KLBN11.SA", "BRKLBNCDAM18", "BRKLBNACNOR1"),
    ("GGBR3.SA", None, None), ("GGBR4.SA", "", "GGBR3.SA"),
    ("CMIG3.SA", None, None), ("CMIG4.SA", "BRCMIGACNPR3", "CMIG3.SA"),
    ("ELET3.SA", "BRELETACNOR6", None), ("AXIA6.SA", "BRELETACNPB7", "BRELETACNOR6"),
    ("FESA4.SA", "BRFESAACNPR5", None),
    ("PTT.BK", "TH0646010007", None), ("PTT-R.BK", "TH0646010R18", None), ("MSFT", "US5949181045", None),
]


def class_twin_failures():
    """mark_class_twins keys each SAO non-ordinary line to its company's ordinary line (ISIN, else symbol) and
    flags it, leaves ordinary lines, companies with no ordinary line and other markets alone, after check N too;
    ur-2's block records the stand-ins by date, ur-1's has no such key."""
    def isin_con():
        con = duckdb.connect()
        con.execute("CREATE TABLE isin_map(symbol VARCHAR, isin VARCHAR, isActivelyTrading BOOLEAN, home_ccy BOOLEAN)")
        con.executemany("INSERT INTO isin_map VALUES (?, ?, TRUE, TRUE)", [(s, i) for s, i, _ in CLASS_TWIN_MAP])
        return con

    f = []
    con = isin_con()
    nvdr = du.mark_nvdr_twins(con)
    n = du.mark_class_twins(con)
    got = {s: rest for s, *rest in con.execute("SELECT symbol, sec_key, nvdr, class_twin FROM isin_map").fetchall()}
    for s, _, key in CLASS_TWIN_MAP:
        want = [key, None, True if key else None]
        if s == "PTT-R.BK":
            want = ["TH0646010007", True, None]   # check N's own key and flag, untouched
        if got[s] != want:
            f.append(f"{s}: {got[s]}, want {want}")
    keyed = {s for s, _, k in CLASS_TWIN_MAP if k}
    if (nvdr, n, du.class_twin_symbols(con)) != (1, len(keyed), keyed):
        f.append(f"counts: check N {nvdr}, class twins {n}, want 1 and {len(keyed)}")
    # the leg's UniverseRules keys only its universe's lines, and its stand-ins are the class twins it picked
    con = isin_con()
    con.execute("CREATE TABLE universe AS SELECT symbol FROM isin_map WHERE symbol <> 'AXIA6.SA'")
    ur = du.UniverseRules(du.UNIVERSE_RULES_V2)
    ur.mark_twins(con)
    ur.stand_ins(["PETR4.SA", "PETR3.SA", "MSFT"], date(2021, 7, 1))
    ur.stand_ins(["ELET3.SA"], date(2022, 7, 1))
    ur.stand_ins(["KLBN11.SA", "CMIG4.SA", "AXIA6.SA"], date(2020, 7, 1))
    b = ur.block().get("class_stand_ins")
    want = {"rule": du.CLASS_TWIN_RULE, "lines_keyed": len(keyed) - 1, "picked": 3,
            "by_period": [{"rebalance_date": "2020-07-01", "symbols": ["CMIG4.SA", "KLBN11.SA"]},
                          {"rebalance_date": "2021-07-01", "symbols": ["PETR4.SA"]}]}
    if b != want:
        f.append(f"ur-2 class_stand_ins {b}")
    v1 = du.UniverseRules()
    v1.mark_twins(con)
    if "class_stand_ins" in v1.block() or v1.class_twins:
        f.append("ur-1 keys class twins or carries class_stand_ins")
    return f


def line_start_failures(rules=du.UniverseRules):
    """ur-2's line_starts: each entry is a line on neither hand list, with an ISO first day and evidence. A leg
    that keeps the line leaves it out of screens before that day, not on it, and its block lists it; a leg
    without the line, a leg that removed it, and ur-1 have no line_starts key and leave nothing out."""
    f = []
    starts = du.UNIVERSE_RULES_V2["line_starts"]
    listed = {s for s, _, _ in du.NON_ORDINARY_KNOWN_V2} | {s for s, _ in du.ORDINARY_KNOWN_V2}
    for s, d, e in starts:
        if s in listed or not e or date.fromisoformat(d).isoformat() != d:
            f.append(f"line_starts entry {s} {d}")
    if du.UNIVERSE_RULES_V1.get("line_starts"):
        f.append("ur-1 carries line_starts")
    row = lambda s, why=None: {"symbol": s, "exchange": "SAO", "cik": None, "companyName": s, "non_ordinary": why}
    ur = rules(du.UNIVERSE_RULES_V2)
    ur.sector_rows([row("AZZA3.SA"), row("ARZZ3.SA")])
    got = [ur.not_started(date(2024, 8, 26)), ur.not_started(date(2024, 8, 27)), ur.not_started(date(2016, 7, 1))]
    if got != [["AZZA3.SA"], [], ["AZZA3.SA"]]:
        f.append(f"not_started on 2024-08-26, 2024-08-27, 2016-07-01: {got}")
    evidence = {s: e for s, _, e in starts}["AZZA3.SA"]
    want = {"rule": du.LINE_START_RULE, "lines": [{"symbol": "AZZA3.SA", "first_day": "2024-08-27", "evidence": evidence}]}
    if ur.block().get("line_starts") != want:
        f.append(f"line_starts block {ur.block().get('line_starts')}")
    for label, rows, cfg in (("a leg without the line", [row("PETR3.SA")], du.UNIVERSE_RULES_V2),
                             ("a leg that removed it", [row("AZZA3.SA", "known")], du.UNIVERSE_RULES_V2),
                             ("ur-1", [row("AZZA3.SA")], du.UNIVERSE_RULES_V1)):
        u = rules(cfg)
        u.sector_rows(rows)
        if "line_starts" in u.block() or u.not_started(date(2016, 7, 1)):
            f.append(f"{label}: line_starts {u.block().get('line_starts')}, left out {u.not_started(date(2016, 7, 1))}")
    return f


def line_start_mutants():
    class OnTheDay(du.UniverseRules):
        def not_started(self, target_date):
            return sorted(s for s, (d, _) in self.starts.items() if target_date.isoformat() <= d)

    class EveryLeg(du.UniverseRules):
        def block(self):
            return {"line_starts": {}, **super().block()}

    class RemovedToo(du.UniverseRules):
        def sector_rows(self, rows):
            kept = super().sector_rows(rows)
            self.starts = {s: (d, e) for s, d, e in self.cfg.get("line_starts", ()) if s in {r["symbol"] for r in rows}}
            return kept

    return {"left out on its first day too": OnTheDay, "a block on every leg": EveryLeg,
            "a removed line still listed": RemovedToo}


def du_with(**names):
    """du's names with some replaced: a mutant of data_utils' constants for the checks below, which read every
    name through it."""
    return SimpleNamespace(**{**{k: getattr(du, k) for k in dir(du) if not k.startswith("__")}, **names})


# ---------------------------------------------------------------- ur-2, ur-3 and ur-4 frozen

# version: (data_utils suffix, the commit its committed results ran on, the topic whose results store it)
FROZEN_UR = {"ur-2": ("V2", FROZEN_V2, "asset-growth"), "ur-3": ("V3", FROZEN_V3, "fcf-conversion"),
             "ur-4": ("V4", FROZEN_V4, "52-week-high")}


def ur_cfg_run(m, v):
    """m.UniverseRules(m.UNIVERSE_RULES_<v>) after one sector query (PROFILE_V2 with its ur-2 reasons, AZZA3.SA
    beside ARZZ3.SA, BF-A beside BF-B, L1G.AX beside PTM.AX, COG beside CTRA, and for ur-4 a clipped line start,
    a J-REIT and a keep-list line's end) and one screen's class twins, as the JSON text a results file would hold."""
    rows = [(s, ex, n, cik, w) for s, ex, n, _, cik, _, _, _, w, _ in PROFILE_V2]
    rows += [("AZZA3.SA", "SAO", "Azzas 2154 S.A.", None, None), ("ARZZ3.SA", "SAO", "Arezzo", None, None),
             ("BF-A", "NYSE", "Brown-Forman Corporation", "0000014693", None),
             ("BF-B", "NYSE", "Brown-Forman Corporation", "0000014693", None),
             ("L1G.AX", "ASX", "L1 Group Limited", None, None), ("PTM.AX", "ASX", "Platinum", None, None),
             ("COG", "NYSE", "Cabot Oil & Gas", None, None), ("CTRA", "NYSE", "Coterra Energy", None, None)]
    if v == "V4":
        rows += [("1972.HK", "HKSE", "Swire Properties Limited", None, None),
                 ("8951.T", "JPX", "Nippon Building Fund Inc", None, "jpx_reit"),
                 ("BCE-PY.TO", "TSX", "BCE Inc.", None, None)]
    ur = m.UniverseRules(getattr(m, f"UNIVERSE_RULES_{v}"))
    ur.sector_rows([{"symbol": s, "exchange": ex, "cik": cik, "companyName": n, "non_ordinary": w}
                    for s, ex, n, cik, w in rows])
    con = duckdb.connect()
    con.execute("CREATE TABLE isin_map(symbol VARCHAR, isin VARCHAR, isActivelyTrading BOOLEAN, home_ccy BOOLEAN)")
    con.executemany("INSERT INTO isin_map VALUES (?, ?, TRUE, TRUE)", [(s, i) for s, i, _ in CLASS_TWIN_MAP])
    con.execute("CREATE TABLE universe AS SELECT symbol FROM isin_map")
    ur.mark_twins(con)
    ur.stand_ins(["PETR4.SA", "PETR3.SA", "CMIG4.SA"], date(2021, 7, 1))
    return json.dumps(ur.block())


def committed_docs(topic):
    """{basename: its JSON} of a topic's committed market files, diagnostics files and comparison."""
    res = os.path.join(ROOT, topic, "results")
    paths = (glob.glob(os.path.join(res, "returns_*.json")) + glob.glob(os.path.join(res, "diagnostics", "*.json"))
             + [os.path.join(res, "exchange_comparison.json")])
    out = {}
    for path in sorted(paths):
        with open(path) as fh:
            out[os.path.basename(path)] = json.load(fh)
    return out


def ur_freeze_failures(frozen, version, docs, m=du):
    """m's ur-2, ur-3 or ur-4 against its frozen commit's data_utils and its topic's committed results (market files,
    diagnostics and the comparison; docs: committed_docs of the topic, or a tampered copy of it)."""
    v, at, topic = FROZEN_UR[version]
    comparison = docs["exchange_comparison.json"]
    files = {n: d for n, d in docs.items() if n != "exchange_comparison.json"}
    cfg, f = f"UNIVERSE_RULES_{v}", []
    conf = getattr(m, cfg)
    for a, kw in (((), {}), (("q",), {}), (("p", "prof"), {}), ((), {"known": ()})):
        if m.non_ordinary_sql(*a, cfg=getattr(m, cfg), **kw) != \
                frozen.non_ordinary_sql(*a, cfg=getattr(frozen, cfg), **kw):
            f.append(f"non_ordinary_sql{a} {kw} under {version} differs from {at}'s")
    if json.dumps(getattr(m, cfg)) != json.dumps(getattr(frozen, cfg)):
        f.append(f"{cfg}'s JSON differs from {at}'s")
    if ur_cfg_run(m, v) != ur_cfg_run(frozen, v):
        f.append(f"UniverseRules({cfg}).block() JSON differs from {at}'s")
    f += [f"no committed {topic} returns_{leg}.json, which the comparison lists"
          for leg in comparison if f"returns_{leg}.json" not in files]
    for name, doc in files.items():   # a diagnostics file's name ends in its leg, whose block it stores
        leg = next((x for x in comparison if name.endswith(f"_{x}.json")), None)
        if leg is None:
            f.append(f"{name} has no node in {topic}'s comparison")
        elif doc["universe_rules"] != comparison[leg].get("universe_rules"):
            f.append(f"{name}'s universe_rules block isn't the comparison's")
    rules = json.loads(json.dumps(getattr(m, f"ORDINARY_RULES_{v}")))
    lines = {"line_starts": (conf.get("line_start_rule", m.LINE_START_RULE), "first_day",
                             getattr(m, f"LINE_STARTS_{v}")),
             "line_ends": (conf.get("line_end_rule", getattr(m, "LINE_END_RULE", None)), "last_day",
                           getattr(m, f"LINE_ENDS_{v}", ()))}
    for name, doc in files.items():
        stored = doc["universe_rules"]
        if stored["version"] != version or stored["ordinary_shares"]["rules"] != rules:
            f.append(f"ORDINARY_RULES_{v} differs from {name}'s rules block")
        for key, (rule, day, cfg_lines) in lines.items():
            listed = [{"symbol": s, day: d, "evidence": e} for s, d, e in cfg_lines]
            block = stored.get(key)
            if block and (block["rule"] != rule or any(x not in listed for x in block["lines"])):
                f.append(f"{name}'s {key} are not {key.upper()}_{v}'s")
        starts = (stored.get("line_starts") or {"lines": []})["lines"]
        want = [{"symbol": x["symbol"], "first_day": x["first_day"]} for x in starts
                if x["symbol"] in conf.get("lookback_clip", ())]
        if ((stored.get("lookback_clip") or {}).get("lines") or []) != want:
            f.append(f"{name}'s lookback_clip is not its LOOKBACK_CLIP_{v} line starts")
    if not files:
        f.append(f"no committed {topic} results file")
    return f


def ur_file_tampers(docs):
    """One copy of docs per tamper of a committed file, each of which the freeze must fail: {label: docs}. The edits
    to a market file are made to its diagnostics file and comparison node too, unless the tamper is that they
    disagree."""
    comp = "exchange_comparison.json"
    market = lambda key: next((n for n in sorted(docs) if n.startswith("returns_")
                               and key in docs[n]["universe_rules"]), None)
    leg = lambda n: n[len("returns_"):-len(".json")]
    first = market("version")

    def edit(fn, *names):
        d = dict(docs)
        for n in names:
            d[n] = copy.deepcopy(docs[n])
        fn(d)
        return d

    def every(n, fn):
        names = [x for x in docs if x.endswith(f"_{leg(n)}.json")]
        return edit(lambda d: [fn(x["universe_rules"]) for x in [d[k] for k in names] + [d[comp][leg(n)]]], comp, *names)

    out = {"a version changed": every(first, lambda u: u.update(version="ur-0")),
           "a rules block changed": every(first, lambda u: u["ordinary_shares"]["rules"].update(mut="x")),
           "a committed file missing": {n: d for n, d in docs.items() if n != first},
           "a comparison node that differs":
               edit(lambda d: d[comp][leg(first)]["universe_rules"].update(version="ur-0"), comp),
           "a comparison node missing": edit(lambda d: d[comp].pop(leg(first)), comp)}
    other = next((n for n in sorted(docs) if n != comp and not n.startswith("returns_")), None)
    if other:
        out["a diagnostics block changed"] = edit(
            lambda d: d[other]["universe_rules"]["ordinary_shares"].update(lines=-1), other)
    def change_line_date(u, key, day):
        line = u[key]["lines"][0]
        new_day = "1999-01-02" if line[day] == "1999-01-01" else "1999-01-01"
        line[day] = new_day
        if key == "line_starts" and "lookback_clip" in u:
            for c in u["lookback_clip"]["lines"]:
                if c["symbol"] == line["symbol"]:
                    c["first_day"] = new_day

    for key in ("line_starts", "line_ends"):
        n = market(key)
        if n:
            day = "first_day" if key == "line_starts" else "last_day"
            out[f"a {key} line dropped from the file"] = edit(
                lambda d, n=n, key=key: d[n]["universe_rules"][key]["lines"].pop(), n)
            out[f"a {key} rule text changed"] = every(n, lambda u, key=key: u[key].update(rule="changed"))
            out[f"a {key} line the list never held"] = every(n, lambda u, key=key: u[key]["lines"].append(
                {"symbol": "XMUT", day: "2025-01-02", "evidence": "x"}))
            out[f"a {key} line date changed"] = every(
                n, lambda u, key=key, day=day: change_line_date(u, key, day))
            out[f"a {key} line evidence changed"] = every(
                n, lambda u, key=key: u[key]["lines"][0].update(evidence="changed"))
    clipped = sorted((n for n in docs if n.startswith("returns_") and "lookback_clip" in docs[n]["universe_rules"]),
                     key=lambda n: len(docs[n]["universe_rules"]["lookback_clip"]["lines"]))
    if clipped:
        n, other_line = clipped[-1], docs[clipped[0]]["universe_rules"]["lookback_clip"]["lines"][0]
        clip = lambda u, change: u["lookback_clip"].update(lines=change(u["lookback_clip"]["lines"]))
        out["one of several lookback_clip lines dropped"] = every(n, lambda u: clip(u, lambda xs: xs[1:]))
        out["a lookback_clip emptied"] = every(n, lambda u: clip(u, lambda xs: []))
        out["a lookback_clip block removed"] = every(n, lambda u: u.pop("lookback_clip"))
        out["a lookback_clip date changed"] = every(
            n, lambda u: clip(u, lambda xs: [dict(xs[0], first_day="1999-01-01")] + xs[1:]))
        out["another market's lookback_clip line added"] = every(n, lambda u: clip(u, lambda xs: xs + [other_line]))
    return out


def ur_freeze_mutants(v):
    """ur-2, ur-3 or ur-4 grown in place: one line start, one hand-list entry, for ur-2 ur-3's line ends and for
    the others one more line end, and for ur-4 one more clipped line."""
    cfg = getattr(du, f"UNIVERSE_RULES_{v}")
    starts = getattr(du, f"LINE_STARTS_{v}") + (("XMUT3.SA", "2025-01-02", "a line start the frozen list never held"),)
    extra = ("XMUT", "notes", "a line the frozen hand list never held")
    known = getattr(du, f"NON_ORDINARY_KNOWN_{v}") + (extra,)
    ordinary = getattr(du, f"ORDINARY_RULES_{v}")
    rules = dict(ordinary, known=ordinary["known"] + [dict(zip(("symbol", "kind", "evidence"), extra))])
    if v == "V2":
        ends = ("ur-3's line ends on ur-2", du_with(UNIVERSE_RULES_V2=dict(cfg, line_ends=du.LINE_ENDS_V3)))
    else:
        more = getattr(du, f"LINE_ENDS_{v}") + (("XMUT", "2025-01-02", "a line end the frozen list never held"),)
        ends = (f"a line appended to LINE_ENDS_{v}",
                du_with(**{f"LINE_ENDS_{v}": more, f"UNIVERSE_RULES_{v}": dict(cfg, line_ends=more)}))
    clip = {}
    if v == "V4":
        longer = du.LOOKBACK_CLIP_V4 + ("L1G.AX",)   # a line start the committed ASX file lists unclipped
        clip = {"a line appended to LOOKBACK_CLIP_V4": du_with(
            LOOKBACK_CLIP_V4=longer, UNIVERSE_RULES_V4=dict(cfg, lookback_clip=longer))}
    return {
        **clip,
        f"a line appended to LINE_STARTS_{v}": du_with(
            **{f"LINE_STARTS_{v}": starts, f"UNIVERSE_RULES_{v}": dict(cfg, line_starts=starts)}),
        f"an entry appended to NON_ORDINARY_KNOWN_{v}": du_with(
            **{f"NON_ORDINARY_KNOWN_{v}": known, f"ORDINARY_RULES_{v}": rules,
               f"UNIVERSE_RULES_{v}": dict(cfg, ordinary=rules, known=known)}),
        ends[0]: ends[1],
    }


# ---------------------------------------------------------------- ur-3

NEW_KNOWN_V3 = {**dict.fromkeys(("FITBP", "76ID.L", "SANB.L", "SDIP-PREF.ST"), "preferred"),
                **dict.fromkeys(("AN3PH.AX", "AN3PI.AX", "AN3PJ.AX", "CBAPK.AX"), "notes"),
                **dict.fromkeys(("6288.HK", "ARION-SDB.ST", "SAMPO-SDB.ST"), "depositary receipt"),
                "NTCO3.SA": "renamed line", "9512.SR": "second line", "JP": "ADR"}
NEW_STARTS_V3 = {"L1G.AX": "2025-10-04", "MATR.TO": "2023-06-07", "TKO": "2023-09-12", "AXIA6.SA": "2025-12-05",
                 "AXIA3.SA": "2025-12-05", "BRSL": "2025-07-01", "DOC": "2024-03-29", "MAGN": "2024-12-04"}
OLD_LINE = {"AZZA3.SA": "ARZZ3.SA", "L1G.AX": "PTM.AX", "MATR.TO": "SCL.TO", "TKO": "WWE", "AXIA6.SA": "ELET6.SA",
            "AXIA3.SA": "ELET3.SA", "BRSL": "IGT", "DOC": "PEAK", "MAGN": "GLT"}
ELETROBRAS = "Centrais Elétricas Brasileiras S.A. - Eletrobras"
# symbol, exchange, companyName, isin, cik, isFund, isEtf, isAdr, then the ur-3, ur-2 and ur-1 reasons wanted.
# The profile rows of ur-3's added lines, the lines beside them, and the line-start lines with their old lines
# (kept: a line start acts at the screen, not on the universe).
PROFILE_V3 = [
    ("FITBP", "NYSE", "Fifth Third Bancorp", "US3167738869", None, F, F, F, "known", None, None),
    ("FITB", "NYSE", "Fifth Third Bancorp", "US3167731005", None, F, F, F, None, None, None),
    ("76ID.L", "LSE", "Rotork PLC", "GB0007530149", None, F, F, F, "known", None, None),
    ("ROR.L", "LSE", "Rotork plc", "GB00BVFNZH21", None, F, F, F, None, None, None),
    ("SANB.L", "LSE", "Santander UK plc", "GB0000044221", None, F, F, F, "known", None, None),
    ("SDIP-PREF.ST", "STO", "Sdiptech AB (publ)", "SE0006758348", None, F, F, F, "known", None, None),
    ("SDIP-B.ST", "STO", "Sdiptech AB (publ)", "SE0003756758", None, F, F, F, None, None, None),
    ("AN3PH.AX", "ASX", "Australia and New Zealand Banking Group Ltd", "AU0000261406", None, F, F, F, "known", None,
     None),
    ("AN3PI.AX", "ASX", "ANZ Group Holdings Ltd", "AU0000261422", None, F, F, F, "known", None, None),
    ("AN3PJ.AX", "ASX", "ANZ Group Holdings Limited", "AU0000261414", None, F, F, F, "known", None, None),
    ("ANZ.AX", "ASX", "ANZ Group Holdings Limited", "AU000000ANZ3", None, F, F, F, None, None, None),
    ("CBAPK.AX", "ASX", "Commonwealth Bank of Australia", "AU0000215618", None, F, F, F, "known", None, None),
    ("CBA.AX", "ASX", "Commonwealth Bank of Australia", "AU000000CBA7", None, F, F, F, None, None, None),
    ("6288.HK", "HKSE", "Fast Retailing Co., Ltd.", "US31188H2004", None, F, F, F, "known", None, None),
    ("9987.HK", "HKSE", "Yum China Holdings, Inc.", "US98850P1093", None, F, F, F, None, None, None),
    ("ARION-SDB.ST", "STO", "Arion banki hf.", "SE0010413567", None, F, F, F, "known", None, None),
    ("SAMPO-SDB.ST", "STO", "Sampo Oyj", "SE0018768707", None, F, F, F, "known", None, None),
    ("NTCO3.SA", "SAO", "Natura &Co Holding S.A.", "BRNTCOACNOR5", None, F, F, F, "known", None, None),
    ("NATU3.SA", "SAO", "Natura & Co Holding S.A.", "BRNATUACNOR6", None, F, F, F, None, None, None),
    ("9512.SR", "SAU", "Riyadh Cement Company", "SA153GA4KK14", None, F, F, F, "known", None, None),
    ("3092.SR", "SAU", "Riyadh Cement Company", "SA15TGH1GA14", None, F, F, F, None, None, None),
    ("JP", "NYSE", "Jupai Holdings Limited", "US48205B1070", None, F, F, F, "known", None, None),
    ("L1G.AX", "ASX", "L1 Group Limited", "AU0000423501", None, F, F, F, None, None, None),
    ("PTM.AX", "ASX", "Platinum Investment Management Limited", "AU000000PTM6", None, F, F, F, None, None, None),
    ("MATR.TO", "TSX", "Mattr Corp.", "CA57722Y1025", None, F, F, F, None, None, None),
    ("SCL.TO", "TSX", "Shawcor Ltd.", "CA8204391079", None, F, F, F, None, None, None),
    ("TKO", "NYSE", "TKO Group Holdings, Inc.", "US87256C1018", None, F, F, F, None, None, None),
    ("WWE", "NYSE", "World Wrestling Entertainment, Inc.", "US98156Q1085", None, F, F, F, None, None, None),
    ("AXIA6.SA", "SAO", "AXIA Energia S.A.", "BRAXIAACNPB1", None, F, F, F, None, None, None),
    ("AXIA3.SA", "SAO", "AXIA Energia", "BRAXIAACNOR0", None, F, F, F, None, None, None),
    ("ELET6.SA", "SAO", ELETROBRAS, "BRELETACNPB7", None, F, F, F, None, None, None),
    ("BRSL", "NYSE", "Brightstar Lottery PLC", "GB00BVG7F061", None, F, F, F, None, None, None),
    ("IGT", "NYSE", "International Game Technology PLC", "GB00BVG7F061", None, F, F, F, None, None, None),
    ("DOC", "NYSE", "Healthpeak Properties, Inc.", "US42250P1030", None, F, F, F, None, None, None),
    ("PEAK", "NYSE", "Healthpeak Properties, Inc.", "US42250P1030", None, F, F, F, None, None, None),
    ("MAGN", "NYSE", "Magnera Corp", "US55939A1079", None, F, F, F, None, None, None),
    ("GLT", "NYSE", "Glatfelter Corporation", "US3773201062", None, F, F, F, None, None, None),
]


def v3_rows():
    """PROFILE_V3, then every v2_rows case wanting its ur-2 reason under ur-3 too."""
    return PROFILE_V3 + [(*r[:8], r[8], r[8], r[9]) for r in v2_rows()]


def version_reason_failures(m, rows, versions, industry=False):
    """Each version's CASE on rows: versions is (label, its config's name in m, the rows' column holding the reason
    wanted); a CASE with a ';' or a backspace fails too."""
    con = profile_v2_con(rows, industry=industry)
    f = []
    for label, name, col in versions:
        sql = m.non_ordinary_sql("p", cfg=getattr(m, name))
        if ";" in sql or "\x08" in sql:
            f.append(f"{label} SQL carries a ';' or a backspace")
        got = dict(con.execute(f"SELECT p.i, {sql} FROM profile p").fetchall())
        f += [f"{label} {r[0]} ({r[3]!r}): {got[i]!r}, want {r[col]!r}" for i, r in enumerate(rows) if got[i] != r[col]]
    return f


def hand_list_failures(label, known, keep):
    """A version's hand list (symbol, kind, evidence): no symbol twice or on the keep list, no empty field."""
    f = []
    syms = [e[0] for e in known]
    if len(set(syms)) != len(syms) or set(syms) & {s for s, _ in keep}:
        f.append(f"{label}'s hand list repeats a symbol or shares one with the keep list")
    if not all(len(e) == 3 and all(isinstance(x, str) and x.strip() for x in e) for e in known):
        f.append(f"{label}'s hand list has an empty or missing field")
    return f


def v3_failures(m=du):
    """ur-3's, ur-2's and ur-1's reasons on v3_rows: each added line reads known under ur-3 alone."""
    return version_reason_failures(m, v3_rows(), (("ur-3", "UNIVERSE_RULES_V3", 8), ("ur-2", "UNIVERSE_RULES_V2", 9),
                                                  ("ur-1", "UNIVERSE_RULES_V1", 10)))


def v3_shape_failures(m=du):
    """ur-3 is ur-2's hand list plus NEW_KNOWN_V3, ur-2's keep list, name terms and rules, its own version,
    order entry and kept text, and v2 on, with line_ends after ur-2's keys."""
    f = []
    known, n2, keep = m.NON_ORDINARY_KNOWN_V3, len(m.NON_ORDINARY_KNOWN_V2), m.ORDINARY_KNOWN_V2
    if known[:n2] != m.NON_ORDINARY_KNOWN_V2:
        f.append("ur-3's hand list does not start with ur-2's")
    if {s: k for s, k, _ in known[n2:]} != NEW_KNOWN_V3 or len(known) - n2 != len(NEW_KNOWN_V3):
        f.append(f"ur-3's added lines {[e[:2] for e in known[n2:]]}")
    f += hand_list_failures("ur-3", known, keep)
    r, r2 = m.ORDINARY_RULES_V3, m.ORDINARY_RULES_V2
    if list(r) != list(r2) or r["rule"] != r2["rule"]:
        f.append(f"ORDINARY_RULES_V3 keys {list(r)}, or its rule is not ur-2's")
    others = lambda order: {k: v for k, v in order.items() if k != "known"}
    if list(r["order"]) != V2_ORDER or others(r["order"]) != others(r2["order"]) or \
            "NON_ORDINARY_KNOWN_V3" not in r["order"]["known"]:
        f.append("ur-3's order is not ur-2's with its own hand list named")
    kept = r["kept"]
    if kept == r2["kept"] or not all(t in kept for t in ("`known` list below", "until a book holds one",
                                                          "listed first elsewhere")):
        f.append(f"ur-3's kept text {kept!r}")
    if r["known"] != [{"symbol": s, "kind": k, "evidence": e} for s, k, e in known] or r["keep"] != r2["keep"]:
        f.append("ORDINARY_RULES_V3's lists are not its hand list and ur-2's keep list")
    ends = getattr(m, "LINE_ENDS_V3", None)
    if any(re.search(r"#\d", json.dumps(x)) for x in (r, m.LINE_STARTS_V3, ends)):
        f.append("ur-3's rules text, line starts or line ends cite an issue or decision number")
    v3, v2 = m.UNIVERSE_RULES_V3, m.UNIVERSE_RULES_V2
    want = {"version": "ur-3", "ordinary": r, "known": known, "name_terms": m.NAME_TERMS_V2, "keep": keep,
            "v2": True, "dividend_yield": False, "class_twins": True, "line_starts": m.LINE_STARTS_V3,
            "line_ends": ends}
    if v3 != want or list(v3) != list(v2) + ["line_ends"] or v3["ordinary"] is not r or v3["known"] is not known or \
            v3["keep"] is not keep or v3["line_starts"] is not m.LINE_STARTS_V3 or v3.get("line_ends") is not ends:
        f.append("UNIVERSE_RULES_V3 is not ur-3's objects in ur-2's keys and line_ends")
    b = m.UniverseRules(v3).block()
    if list(b) != ["version", "ordinary_shares", "class_stand_ins"] or b["version"] != "ur-3" or \
            b["ordinary_shares"]["rules"] is not r:
        f.append(f"UniverseRules(V3).block() keys {list(b)}, version {b.get('version')}")
    if {x[0] for x in PROFILE_V3 if x[8:] == ("known", None, None)} != set(NEW_KNOWN_V3):
        f.append("PROFILE_V3 lacks a row for an added hand-list line")
    return f


def v3_line_start_failures(m=du):
    """ur-3's line_starts: ur-2's, then NEW_STARTS_V3's, each on neither list, with an ISO day and evidence. A leg
    that keeps every listed line and its old line leaves each listed line out of a screen the day before its
    first own day, not on it, never the old line, and lists them all; ur-2 on the same leg lists AZZA3.SA
    alone."""
    f = []
    v3 = m.UNIVERSE_RULES_V3
    starts, n2 = v3["line_starts"], len(m.LINE_STARTS_V2)
    if starts[:n2] != m.LINE_STARTS_V2 or {s: d for s, d, _ in starts[n2:]} != NEW_STARTS_V3 or \
            len(starts) - n2 != len(NEW_STARTS_V3):
        f.append(f"ur-3's line starts {[e[:2] for e in starts]}")
    listed = {s for s, _, _ in v3["known"]} | {s for s, _ in v3["keep"]}
    for s, d, e in starts:
        if s in listed or not e.strip() or date.fromisoformat(d).isoformat() != d:
            f.append(f"line_starts entry {s} {d}")
    row = lambda s: {"symbol": s, "exchange": "X", "cik": None, "companyName": s, "non_ordinary": None}
    leg = [row(s) for s in sorted(set(OLD_LINE) | set(OLD_LINE.values()))]
    ur = m.UniverseRules(v3)
    ur.sector_rows(leg)
    for s, d, _ in starts:
        day = date.fromisoformat(d)
        before, on = ur.not_started(day - timedelta(days=1)), ur.not_started(day)
        if s not in before or s in on:
            f.append(f"{s}: left out the day before {d}: {s in before}, on it: {s in on}")
    if ur.not_started(date(2000, 7, 1)) != sorted(s for s, _, _ in starts):
        f.append(f"left out of a 2000 screen: {ur.not_started(date(2000, 7, 1))}")
    want = {"rule": m.LINE_START_RULE,
            "lines": [{"symbol": s, "first_day": d, "evidence": e} for s, d, e in sorted(starts)]}
    if ur.block().get("line_starts") != want:
        f.append(f"ur-3 line_starts block {ur.block().get('line_starts')}")
    u2 = m.UniverseRules(m.UNIVERSE_RULES_V2)
    u2.sector_rows(leg)
    if u2.not_started(date(2000, 7, 1)) != ["AZZA3.SA"]:
        f.append(f"ur-2 leaves out {u2.not_started(date(2000, 7, 1))}")
    return f


NEW_ENDS_V3 = {"COG": "2021-10-01", "CLR": "2022-11-22", "PEAK": "2024-03-28", "GLT": "2024-12-03"}


def v3_line_end_failures(m=du, rules=None):
    """ur-3's line_ends: NEW_ENDS_V3, each on neither list and no line start, with an ISO day and evidence that
    cites no issue number. A leg that keeps them all and CTRA (Coterra, which carries COG's company on) leaves each
    out of a screen the day after its last own day, not on it or before, never CTRA, and lists them; a leg
    without the lines, a leg that removed them, ur-2 and ur-1 write no line_ends key and leave nothing out."""
    rules = m.UniverseRules if rules is None else rules
    if not hasattr(rules, "ended"):
        return ["UniverseRules has no ended()"]
    f = []
    v3 = m.UNIVERSE_RULES_V3
    ends = v3.get("line_ends", ())
    if {s: d for s, d, _ in ends} != NEW_ENDS_V3 or len(ends) != len(NEW_ENDS_V3):
        f.append(f"ur-3's line ends {[e[:2] for e in ends]}")
    listed = {s for s, _, _ in v3["known"]} | {s for s, _ in v3["keep"]} | {s for s, _, _ in v3["line_starts"]}
    for s, d, e in ends:
        if s in listed or not e.strip() or re.search(r"#\d", e) or date.fromisoformat(d).isoformat() != d:
            f.append(f"line_ends entry {s} {d}")
    row = lambda s, why=None: {"symbol": s, "exchange": "NYSE", "cik": None, "companyName": s, "non_ordinary": why}
    leg = [row(s) for s in ("CLR", "COG", "CTRA", "GLT", "PEAK")]
    ur = rules(v3)
    ur.sector_rows(leg)
    for s, d, _ in ends:
        day = date.fromisoformat(d)
        before, on, after = (ur.ended(day + timedelta(days=k)) for k in (-1, 0, 1))
        if s in before or s in on or s not in after:
            f.append(f"{s}: left out the day before {d}: {s in before}, on it: {s in on}, the day after: {s in after}")
    late, early = ur.ended(date(2026, 7, 1)), ur.ended(date(2000, 7, 1))
    if late != sorted(NEW_ENDS_V3) or early:
        f.append(f"left out of a 2026 screen: {late}, of a 2000 one: {early}")
    want = {"rule": getattr(m, "LINE_END_RULE", None),
            "lines": [{"symbol": s, "last_day": d, "evidence": e} for s, d, e in sorted(ends)]}
    b = ur.block()
    if b.get("line_ends") != want or "line_starts" in b:
        f.append(f"ur-3 line_ends block {b.get('line_ends')}, line_starts {b.get('line_starts')}")
    for label, rows, cfg in (("a leg without the lines", [row("CTRA")], v3),
                             ("a leg that removed them", [row("CLR", "known"), row("COG", "known"), row("CTRA")], v3),
                             ("ur-2", leg, m.UNIVERSE_RULES_V2), ("ur-1", leg, m.UNIVERSE_RULES_V1)):
        u = rules(cfg)
        u.sector_rows(rows)
        if "line_ends" in u.block() or u.ended(date(2026, 7, 1)):
            f.append(f"{label}: line_ends {u.block().get('line_ends')}, left out {u.ended(date(2026, 7, 1))}")
    return f


def line_end_mutants():
    class OnTheDay(du.UniverseRules):
        def ended(self, target_date):
            return sorted(s for s, (d, _) in self.ends.items() if d <= target_date.isoformat())

    class Reversed(du.UniverseRules):
        def ended(self, target_date):
            return sorted(s for s, (d, _) in self.ends.items() if d > target_date.isoformat())

    class EveryLeg(du.UniverseRules):
        def block(self):
            return {"line_ends": {}, **super().block()}

    class NoBlock(du.UniverseRules):
        def block(self):
            return {k: v for k, v in super().block().items() if k != "line_ends"}

    class RemovedToo(du.UniverseRules):
        def sector_rows(self, rows):
            kept = super().sector_rows(rows)
            self.ends = {s: (d, e) for s, d, e in self.cfg.get("line_ends", ()) if s in {r["symbol"] for r in rows}}
            return kept

    return {"left out on its last day too": OnTheDay, "left out before its last day, not after": Reversed,
            "a block on every leg": EveryLeg, "no block": NoBlock, "a removed line still listed": RemovedToo}


def v3_mutants():
    """name: (data_utils with ur-3 changed, the checks each of which must fail)."""
    v3, drop = du.UNIVERSE_RULES_V3, "6288.HK"
    known = tuple(e for e in du.NON_ORDINARY_KNOWN_V3 if e[0] != drop)
    rules = dict(du.ORDINARY_RULES_V3, known=[x for x in du.ORDINARY_RULES_V3["known"] if x["symbol"] != drop])
    starts, ends = du.LINE_STARTS_V3[:-1], du.LINE_ENDS_V3[:-1]
    return {
        "a known entry dropped": (du_with(NON_ORDINARY_KNOWN_V3=known, ORDINARY_RULES_V3=rules,
                                          UNIVERSE_RULES_V3=dict(v3, ordinary=rules, known=known)),
                                  (v3_shape_failures, v3_failures)),
        "ur-2's rules under the ur-3 name": (du_with(UNIVERSE_RULES_V3=dict(du.UNIVERSE_RULES_V2, version="ur-3")),
                                             (v3_shape_failures, v3_failures, v3_line_start_failures,
                                              v3_line_end_failures)),
        "the v2 rules off": (du_with(UNIVERSE_RULES_V3=dict(v3, v2=False)), (v3_shape_failures, v3_failures)),
        "ur-2's kept text": (du_with(ORDINARY_RULES_V3=dict(du.ORDINARY_RULES_V3, kept=du.ORDINARY_RULES_V2["kept"])),
                             (v3_shape_failures,)),
        "a line start dropped": (du_with(LINE_STARTS_V3=starts, UNIVERSE_RULES_V3=dict(v3, line_starts=starts)),
                                 (v3_line_start_failures,)),
        "a line end dropped": (du_with(LINE_ENDS_V3=ends, UNIVERSE_RULES_V3=dict(v3, line_ends=ends)),
                               (v3_line_end_failures,)),
        "COG's last own day a day late": (
            du_with(UNIVERSE_RULES_V3=dict(v3, line_ends=(("COG", "2021-10-02", du.LINE_ENDS_V3[0][2]),
                                                           *du.LINE_ENDS_V3[1:]))), (v3_line_end_failures,)),
    }


# ---------------------------------------------------------------- ur-4

NEW_KNOWN_V4 = {
    **dict.fromkeys(("AAC", "JWSM", "CVII", "WWAC", "CRHC", "KAHC", "PRPB", "ASZ", "BIOS", "GIG", "AAM", "APXT",
                     "BSGA", "LACQ", "ENCP", "MUDS", "TPBA", "AHPA", "ZNTE"), "blank check"),
    **dict.fromkeys(("AV-A.L", "AV-B.L", "GACA.L", "GACB.L", "BP-A.L", "BP-B.L", "VOLO-PREF.ST", "HEIM-PREF.ST",
                     "NP3-PREF.ST", "NYTTO-PREF.ST", "ENRO-PREF-B.ST", "CORE-PREF.ST", "K2A-PREF.ST", "BC88.L",
                     "STRC"), "preferred"),
    **dict.fromkeys(("SAGA-D.ST", "AKEL-D.ST", "FPAR-D.ST", "SBB-D.ST", "CORE-D.ST"), "D share"),
    **dict.fromkeys(("CLDN.L", "BBGI.L", "BGHS.L", "TFGS.L", "APAX.L", "TPOS.L", "155900.KS", "SPCE.SW", "MAIN",
                     "ARCC", "GBDC", "HTGC", "FSK"), "fund"),
    **dict.fromkeys(("DANR.MI", "TITR.MI"), "savings share"),
    **dict.fromkeys(("ALIV-SDB.ST", "TIGO-SDB.ST", "910322.TW", "GEEC.L", "AGG.AX"), "depositary receipt"),
    "CEO": "ADR",
    "E1AIRTELPP.NS": "partly paid", **dict.fromkeys(("HGH", "RZA", "RZB", "RZC"), "debentures"),
    **dict.fromkeys(("ATCOL", "ASBA", "BSA", "HCXY", "HCXZ", "OXLCI", "PRS"), "notes"),
    **dict.fromkeys(("EXEEL", "HYMCL"), "warrant"),
    **dict.fromkeys(("STM.MI", "SIME.KL"), "second line"), **dict.fromkeys(("9086.T", "FFB.JO"), "vendor copy"),
    **dict.fromkeys(("REDD.L", "SNC.TO", "CLI"), "renamed line")}
# US receipt lines that became directly listed ordinary shares: their first own day is the switch
RECEIPT_SWITCHES = {"AU": "2023-09-25", "TTE": "2025-12-08", "TEVA": "2026-09-14", "JHX": "2025-07-01",
                    "AZN": "2026-02-02"}
# ur-3's hand-list lines among them, which ur-4 leaves off its hand list
DIRECT_LISTINGS = {"AZN", "JHX"}
DESPAC = {"CTOS": "2019-08-01", "GB": "2020-08-31", "FSR": "2020-10-30", "SDA": "2023-05-18", "MVST": "2021-07-26",
          "ECX": "2022-12-21", "GRND": "2022-11-18", "CNCK": "2024-12-11", "ARKO": "2020-12-23", "BTDR": "2023-04-14",
          "BWMX": "2020-03-13", "DM": "2020-12-10", "ENSC": "2021-07-02", "EVEX": "2022-05-10", "GRNT": "2022-10-25",
          "GTI": "2024-03-15", "HHRS": "2023-02-27", "IGIC": "2020-03-18", "INDI": "2021-06-11", "LTRY": "2021-11-01",
          "LVRO": "2023-03-01", "NKLA": "2020-06-04", "OABI": "2022-11-02", "PERF": "2022-10-31", "SPCE": "2019-10-28",
          "THCH": "2022-09-29", "CO": "2009-11-19", "DMS": "2020-07-16", "HYMC": "2020-06-01"}
# starts whose earlier bars are another company's or fund's that trades on (six spin-offs' parents, CALY's fund)
OTHER_BARS = {"145990.KS": "2011-12-05", "HUSQ-B.ST": "2006-06-13", "HUSQ-A.ST": "2006-06-13", "HLM.JO": "2007-06-25",
              "AIP.JO": "2008-08-25", "6888.KL": "2008-04-28", "VOD.JO": "2009-05-18", "CALY": "2026-01-16"}
# first listings whose earlier bars no source names: not clipped
FIRST_LISTINGS = {"BNS": "2002-06-07", "BILL.ST": "2001-11-20"}
NEW_STARTS_V4 = {"MER.TO": "2025-06-13", "VRN.TO": "2024-06-11", "SHA0.DE": "2024-10-29", "9A4U.SI": "2025-06-03",
                 "SET.SI": "2025-07-11", "SWR.L": "2025-03-15", "SW": "2024-07-06", "BGC": "2023-07-01",
                 "FLG": "2024-11-23", "GETY": "2022-07-23", "NVRI": "2023-06-17", "PSKY": "2025-08-09",
                 "PRMB": "2024-11-20", "ALOS3.SA": "2023-11-22", "MBRF3.SA": "2025-10-22", "ABG.AX": "2023-09-02",
                 "FPR.AX": "2023-05-24", "SEGG": "2025-08-05", "CTC-A.TO": "2006-05-05",
                 "1972.HK": "2012-01-18", "BRNK.DE": "2024-04-24", "UNITDSPR.NS": "2025-03-14",
                 "NORION.ST": "2023-10-04", "SHC.L": "2023-03-07", "AD": "2025-09-09", "TXNM": "2024-08-28",
                 "LUMI.ST": "2017-06-08", **RECEIPT_SWITCHES, **DESPAC, **OTHER_BARS, **FIRST_LISTINGS}
# the line starts whose earlier bars are a shell's, another company's or a fund's, or receipts'; renames are not
LOOKBACK_CLIP = set(DESPAC) | set(RECEIPT_SWITCHES) | set(OTHER_BARS) | {"1972.HK", "GETY", "LUMI.ST"}
NEW_ENDS_V4 = {"BCE-PY.TO": "2025-09-30"}
REFS = re.compile(r"#\d|\bcall \d|tracker|DECISIONS", re.I)
# symbol, exchange, companyName, isin, cik, isFund, isEtf, isAdr, industry, then the ur-4 and ur-3 reasons wanted.
# Real profile rows: ur-4's added lines, the lines beside them, J-REITs and JPX's other lines, and REITs elsewhere.
PROFILE_V4 = [
    ("AAC", "NYSE", "Ares Acquisition Corp. III Class A", "KYG3303U1040", "0002128115", F, F, F, "Shell Companies",
     "known", None),
    ("JWSM", "NYSE", "Jaws Mustang Acquisition Corporation", "KYG507371089", "0001831359", F, F, F, "Shell Companies",
     "known", None),
    ("CVII", "NYSE", "Churchill Capital Corp VII", "US17144M1027", "0001828248", F, F, F, "Shell Companies", "known",
     None),
    ("WWAC", "NASDAQ", "Worldwide Webb Acquisition Corp.", "KYG0136H1020", "0001853044", F, F, F, "Shell Companies",
     "known", None),
    ("CRHC", "NYSE", "Cohn Robbins Holdings Corp.", "KYG237261055", "0001818212", F, F, F, "Shell Companies", "known",
     None),
    ("KAHC", "NYSE", "KKR Acquisition Holdings I Corp.", "US48253T1097", "0001843212", F, F, F, "Shell Companies",
     "known", None),
    ("PRPB", "NYSE", "CC Neuberger Principal Holdings II", "KYG3166T1031", "0001812667", F, F, F, "Shell Companies",
     "known", None),
    ("ASZ", "NYSE", "Austerlitz Acquisition Corporation II", "KYG0633U1013", "0001839191", F, F, F, "Shell Companies",
     "known", None),
    ("BIOS", "NASDAQ", "BioPlus Acquisition Corp.", "KYG112171171", "0001856653", F, F, F, "Shell Companies", "known",
     None),
    ("GIG", "NASDAQ", "GigCapital7 Corp.", "US40500A1088", "0002023730", F, F, F, "Shell Companies", "known", None),
    ("AAM", "NYSE", "AA Mission Acquisition Corp.", "KYG1000R1011", "0002012964", F, F, F, "Shell Companies",
     "known", None),
    ("APXT", "NASDAQ", "Apex Treasury Corporation Class A", "KYG041041081", "0002079253", F, F, F,
     "Shell Companies", "known", None),
    ("BSGA", "NASDAQ", "Blue Safari Group Acquisition Corp.", "VGG1195R1064", "0001853084", F, F, F,
     "Shell Companies", "known", None),
    ("LACQ", "NASDAQ", "Leisure Acquisition Corp.", "US52539T1079", "0001716947", F, F, F, "Shell Companies",
     "known", None),
    ("ENCP", "NASDAQ", "Energem Corp.", "KYG304491056", "0001879373", F, F, F, "Shell Companies", "known", None),
    ("MUDS", "NASDAQ", "Mudrick Capital Acquisition Corporation II", "US6247451130", "0001820727", F, F, F,
     "Shell Companies", "known", None),
    ("TPBA", "NASDAQ", "TPB Acquisition Corporation I", "KYG8990L1014", "0001847090", F, F, F, "Shell Companies",
     "known", None),
    ("AHPA", "NASDAQ", "Avista Public Acquisition Corp. II", "KYG072471025", "0001846253", F, F, F,
     "Shell Companies", "known", None),
    ("ZNTE", "NASDAQ", "Zanite Acquisition Corp.", "US98907K1034", "0001823652", F, F, F, "Shell Companies",
     "known", None),
    ("AV-A.L", "LSE", "Aviva PLC", "GB0002124963", None, F, F, F, "Insurance - Diversified", "known", None),
    ("AV-B.L", "LSE", "Aviva PLC", "GB0002114154", None, F, F, F, "Insurance - Diversified", "known", None),
    ("GACA.L", "LSE", "General Accident PLC", "GB0003692737", None, F, F, F, "Financial - Credit Services", "known",
     None),
    ("GACB.L", "LSE", "General Accident PLC", "GB0003692513", None, F, F, F, "Financial - Credit Services", "known",
     None),
    ("BP-A.L", "LSE", "BP p.l.c.", "GB0001385250", None, F, F, F, "Oil & Gas Integrated", "known", None),
    ("BP-B.L", "LSE", "BP p.l.c.", "GB0001385474", None, F, F, F, "Oil & Gas Integrated", "known", None),
    ("VOLO-PREF.ST", "STO", "Volati AB", "SE0009143670", None, F, F, F, "Conglomerates", "known", None),
    ("SAGA-D.ST", "STO", "AB Sagax (publ)", "SE0009161052", None, F, F, F, "Real Estate - Development", "known", None),
    ("AKEL-D.ST", "STO", "Akelius Residential Property AB (publ)", "SE0013110186", None, F, F, F,
     "Real Estate - Services", "known", None),
    ("HEIM-PREF.ST", "STO", "Heimstaden AB (publ)", "SE0015949037", None, F, F, F, "Real Estate - Development",
     "known", None),
    ("NP3-PREF.ST", "STO", "NP3 Fastigheter AB (publ)", "SE0010820514", None, F, F, F, "Real Estate - Development",
     "known", None),
    ("FPAR-D.ST", "STO", "FastPartner AB (publ)", "SE0013512514", None, F, F, F, "Real Estate - Diversified", "known",
     None),
    ("NYTTO-PREF.ST", "STO", "Svenska Nyttobostäder AB (publ)", "SE0014808861", None, F, F, F,
     "Real Estate - Services", "known", None),
    ("ENRO-PREF-B.ST", "STO", "Eniro Group AB (publ)", None, None, F, F, F, "Advertising Agencies", "known", None),
    ("SBB-D.ST", "STO", "Samhällsbyggnadsbolaget i Norden AB (publ)", "SE0011844091", None, F, F, F,
     "Real Estate - Development", "known", None),
    ("CORE-PREF.ST", "STO", "Corem Property Group AB (publ)", "SE0010714311", None, F, F, F,
     "Real Estate - Diversified", "known", None),
    ("CORE-D.ST", "STO", "Corem Property Group AB (publ)", "SE0015961594", None, F, F, F, "Real Estate - Diversified",
     "known", None),
    ("K2A-PREF.ST", "STO", "K2A Knaust & Andersson Fastigheter AB (publ)", "SE0006852075", None, F, F, F,
     "Real Estate - Development", "known", None),
    ("CLDN.L", "LSE", "Caledonia Investments plc", "GB00BTNQ8K38", None, F, F, F, "Asset Management", "known", None),
    ("BBGI.L", "LSE", "BBGI Global Infrastructure S.A.", "LU0686550053", None, F, F, F, "Asset Management - Global",
     "known", None),
    ("BGHS.L", "LSE", "Boussard & Gavaudan Holding Limited", "GG00B39VMM07", None, F, F, F, "Asset Management",
     "known", None),
    ("TFGS.L", "LSE", "Tetragon Financial Group Limited", "GG00B1RMC548", None, F, F, F, "Asset Management", "known",
     None),
    ("APAX.L", "LSE", "Apax Global Alpha Limited", "GG00BWWYMV85", None, F, F, F, "Asset Management - Global",
     "known", None),
    ("TPOS.L", "LSE", "Third Point Investors Limited", "GG00B1YQ7219", None, F, F, F, "Asset Management", "known",
     None),
    ("155900.KS", "KSC", "Badaro No. 19 Ship Investment Company", None, None, F, F, F, "Marine Shipping", "known",
     None),
    ("SPCE.SW", "SIX", "Spice Private Equity AG", "CH0009153310", None, F, F, F, "Asset Management", "known", None),
    ("MAIN", "NYSE", "Main Street Capital Corporation", "US56035L1044", "0001396440", F, F, F, "Asset Management",
     "known", None),
    ("ARCC", "NASDAQ", "Ares Capital Corporation", "US04010L1035", "0001287750", F, F, F, "Asset Management", "known",
     None),
    ("GBDC", "NASDAQ", "Golub Capital BDC, Inc.", "US38173M1027", "0001476765", F, F, F, "Asset Management", "known",
     None),
    ("HTGC", "NYSE", "Hercules Capital, Inc.", "US4270965084", "0001280784", F, F, F, "Asset Management", "known",
     None),
    ("FSK", "NYSE", "FS KKR Capital Corp.", "US3026352068", "0001422183", F, F, F, "Asset Management", "known", None),
    ("DANR.MI", "MIL", "Danieli & C. Officine Meccaniche S.p.A.", "IT0000076486", None, F, F, F,
     "Industrial - Machinery", "known", None),
    ("TITR.MI", "MIL", "Telecom Italia S.p.A.", "IT0003497176", None, F, F, F, "Telecommunications Services", "known",
     None),
    ("ALIV-SDB.ST", "STO", "Autoliv, Inc.", "SE0021309614", None, F, F, F, "Auto - Parts", "known", None),
    ("TIGO-SDB.ST", "STO", "Millicom International Cellular S.A.", "SE0001174970", None, F, F, F,
     "Telecommunications Services", "known", None),
    ("910322.TW", "TAI", "Tingyi (Cayman Islands) Holding Corp.", "TW0009103226", None, F, F, F, "Packaged Foods",
     "known", None),
    ("GEEC.L", "LSE", "Great Eastern Energy Corporation Limited", "US39032T1060", None, F, F, F,
     "Oil & Gas Exploration & Production", "known", None),
    ("AGG.AX", "ASX", "AngloGold Ashanti Plc", None, None, F, F, F, "Gold", "known", None),
    ("TEVA", "NYSE", "Teva Pharmaceutical Industries Limited", "IL0006290147", "0000818686", F, F, F,
     "Drug Manufacturers - Specialty & Generic", None, None),
    ("TTE", "NYSE", "TotalEnergies SE", "FR0000120271", "0000879764", F, F, F, "Oil & Gas Integrated", None, None),
    ("AU", "NYSE", "AngloGold Ashanti Plc", "GB00BRXH2664", "0001973832", F, F, F, "Gold", None, None),
    ("AZN", "NYSE", "AstraZeneca PLC", "GB0009895292", "0000901832", F, F, F, "Drug Manufacturers - General", None,
     "known"),
    ("JHX", "NYSE", "James Hardie Industries plc", "IE000R94NGM2", "0001159152", F, F, F, "Construction Materials",
     None, "known"),
    ("CEO", "NYSE", "CNOOC Limited", "US1261321095", "0001095595", F, F, F, "Oil & Gas Exploration & Production",
     "known", None),
    ("E1AIRTELPP.NS", "NSE", "Bharti Airtel Ltd. - Ordinary Shares (Partly Paid Rs.1.25)", "IN9397D01014", None, F, F,
     F, "Telecommunications Services", "known", None),
    ("HGH", "NYSE", "The Hartford Financial Services Group, Inc. DEB FIX/FLT 42", None, "0000874766", F, F, F,
     "Insurance - Diversified", "known", None),
    ("ATCOL", "NASDAQ", "Atlas Corp.", "US04926V2034", "0001794846", F, F, F, "Asset Management", "known", None),
    ("EXEEL", "NASDAQ", "Expand Energy Corporation", "US1651671802", "0000895126", F, F, F, "Oil & Gas Energy",
     "known", None),
    ("HYMCL", "NASDAQ", "Hycroft Mining Holding Corporation", "US44862P1333", "0001718405", F, F, F, "Gold", "known",
     None),
    ("ASBA", "NYSE", "Associated Banc-Corp", "US0454876006", "0000007789", F, F, F, "Banks - Regional", "known",
     None),
    ("BSA", "NYSE", "BrightSphere Investment Group plc", "US10948W2026", "0001748824", F, F, F, "Asset Management",
     "known", None),
    ("HCXY", "NYSE", "Hercules Capital Inc", "US4270968476", "0001280784", F, F, F, "Asset Management", "known",
     None),
    ("HCXZ", "NYSE", "Hercules Capital, Inc.", "US4270968542", "0001280784", F, F, F, "Asset Management", "known",
     None),
    ("OXLCI", "NASDAQ", "Oxford Lane Capital Corp.", "US6915438625", "0001495222", F, F, F, "Asset Management",
     "known", None),
    ("PRS", "NYSE", "Prudential Financial, Inc. 5.62", "US7443208050", "0001137774", F, F, F, "Insurance - Life",
     "known", None),
    ("RZA", "NYSE", "Reinsurance Group of America, Incorporated", "US7593517037", "0000898174", F, F, F,
     "Insurance - Reinsurance", "known", None),
    ("RZB", "NYSE", "Reinsurance Group of America, Incorporated", "US7593518027", "0000898174", F, F, F,
     "Insurance - Life", "known", None),
    ("RZC", "NYSE", "Reinsurance Group of America, Incorporated", "US7593518852", "0000898174", F, F, F,
     "Insurance - Reinsurance", "known", None),
    ("STRC", "NASDAQ", "Strategy Inc", "US5949728530", "0001050446", F, F, F, "Software - Application", "known",
     None),
    ("STM.MI", "MIL", "STMicroelectronics N.V.", None, None, F, F, F, "Semiconductors", "known", None),
    ("9086.T", "JPX", "Hitachi Transport System, Ltd.", "JP3791200003", None, F, F, F,
     "Integrated Freight & Logistics", "known", None),
    ("FFB.JO", "JNB", "Fortress REIT Limited", "ZAE000248506", None, F, F, F, "REIT - Diversified", "known", None),
    ("SIME.KL", "KLS", "Sime Darby Berhad", "MYL4197OO009", None, F, F, F, "Industrial - Distribution", "known", None),
    ("REDD.L", "LSE", "Redde Northgate plc", "GB00B41H7391", None, F, F, F, "Rental & Leasing Services", "known",
     None),
    ("SNC.TO", "TSX", "SNC-Lavalin Group Inc.", "CA78460T1057", None, F, F, F, "Engineering & Construction", "known",
     None),
    ("CLI", "NYSE", "Mack-Cali Realty Corporation", None, "0000924901", F, F, F, "REIT - Office", "known", None),
    ("BC88.L", "LSE", "Chemring Group PLC", "GB0001904845", None, F, F, F, "Aerospace & Defense", "known", None),
    ("AV.L", "LSE", "Aviva plc", "GB00BPQY8M80", None, F, F, F, "Insurance - Diversified", None, None),
    ("BP.L", "LSE", "BP p.l.c.", "GB0007980591", None, F, F, F, "Oil & Gas Integrated", None, None),
    ("CHG.L", "LSE", "Chemring Group PLC", "GB00B45C9X44", None, F, F, F, "Aerospace & Defense", None, None),
    ("DAN.MI", "MIL", "Danieli & C. Officine Meccaniche S.p.A.", "IT0000076502", None, F, F, F,
     "Industrial - Machinery", None, None),
    ("TIT.MI", "MIL", "Telecom Italia S.p.A.", "IT0005712671", None, F, F, F, "Telecommunications Services", None,
     None),
    ("EXE", "NASDAQ", "Expand Energy Corporation", "US1651677353", "0000895126", F, F, F,
     "Oil & Gas Exploration & Production", None, None),
    ("EXEEZ", "NASDAQ", "Expand Energy Corporation", "US1651671729", "0000895126", F, F, F, "Oil & Gas Energy",
     "nasdaq_fifth_letter", "nasdaq_fifth_letter"),
    ("HIG", "NYSE", "The Hartford Insurance Group, Inc.", "US4165151048", "0000874766", F, F, F,
     "Insurance - Diversified", None, None),
    ("ASB", "NYSE", "Associated Banc-Corp", "US0454871056", "0000007789", F, F, F, "Banks - Regional", None, None),
    ("RGA", "NYSE", "Reinsurance Group of America, Incorporated", "US7593516047", "0000898174", F, F, F,
     "Insurance - Reinsurance", None, None),
    ("HYMC", "NASDAQ", "Hycroft Mining Holding Corporation", "US44862P2083", "0001718405", F, F, F, "Gold", None, None),
    ("BHARTIARTL.NS", "NSE", "Bharti Airtel Limited", "INE397D01024", None, F, F, F, "Telecommunications Services",
     None, None),
    ("VOLO.ST", "STO", "Volati AB", "SE0009143662", None, F, F, F, "Conglomerates", None, None),
    ("SAGA-B.ST", "STO", "AB Sagax (publ)", "SE0005127818", None, F, F, F, "Real Estate - Development", None, None),
    ("STMMI.MI", "MIL", "STMicroelectronics N.V.", "NL0000226223", None, F, F, F, "Semiconductors", None, None),
    ("6501.T", "JPX", "Hitachi, Ltd.", "JP3788600009", None, F, F, F, "Conglomerates", None, None),
    ("4197.KL", "KLS", "Sime Darby Berhad", "MYL4197OO009", None, F, F, F, "Auto - Manufacturers", None, None),
    ("ZIG.L", "LSE", "Zigup Plc", "GB00B41H7391", None, F, F, F, "Rental & Leasing Services", None, None),
    ("ATRL.TO", "TSX", "AtkinsRéalis Group Inc.", "CA04764T1049", None, F, F, F, "Engineering & Construction", None,
     None),
    ("GETY", "NYSE", "Getty Images Holdings, Inc.", "US3742751056", "0001898496", F, F, F,
     "Internet Content & Information", None, None),
    # J-REITs leave JPX books by their industry, whatever the name says; JPX's other lines and REITs elsewhere stay
    ("8951.T", "JPX", "Nippon Building Fund Incorporation", None, None, F, F, F, "REIT - Office", "jpx_reit", None),
    ("3269.T", "JPX", "Advance Residence Investment Corporation", None, None, F, F, F, "REIT - Residential",
     "jpx_reit", None),
    ("3289.T", "JPX", "Tokyu Fudosan Holdings Corporation", None, None, F, F, F, "Real Estate - Diversified", None,
     None),
    ("8801.T", "JPX", "Mitsui Fudosan Co., Ltd.", None, None, F, F, F, "Real Estate - Diversified", None, None),
    ("1495.T", "JPX", "Listed Index Fund Asian REIT ETF", None, None, F, T, F, "Asset Management - Global",
     "fund_flag", "fund_flag"),
    ("9A4U.SI", "SES", "ESR REIT", "SGXC55341835", None, F, F, F, "REIT - Industrial", None, None),
    ("FFA.JO", "JNB", "Fortress REIT Limited", "ZAE000248498", None, F, F, F, "REIT - Diversified", None, None),
    ("VRE", "NYSE", "Veris Residential, Inc.", "US5544891048", "0000924901", F, F, F, "REIT - Residential", None,
     None),
    ("MINDSPACE.NS", "NSE", "Mindspace Business Parks REIT Unit", "INE0CCU25019", None, F, F, F, "REIT - Office",
     None, None),
]


def v4_rows():
    """PROFILE_V4, then every v3_rows case (no industry) wanting its ur-3 reason under ur-4 too, but AZN and JHX
    kept: ur-4 starts them at their direct listing."""
    return PROFILE_V4 + [(*r[:8], None, None if r[0] in DIRECT_LISTINGS else r[8], r[8]) for r in v3_rows()]


def v4_sql(p="p", profile="profile", **kw):
    return du.non_ordinary_sql(p, profile, cfg=du.UNIVERSE_RULES_V4, **kw)


def v4_failures(m=du):
    """ur-4's and ur-3's reasons on v4_rows: each added line reads known and a JPX line the profile files under a
    REIT industry reads jpx_reit under ur-4 alone; JPX's other lines and REITs on other exchanges stay."""
    return version_reason_failures(m, v4_rows(), (("ur-4", "UNIVERSE_RULES_V4", 9), ("ur-3", "UNIVERSE_RULES_V3", 10)),
                                   industry=True)


def v4_shape_failures(m=du):
    """ur-4 is ur-3's hand list less AZN and JHX plus NEW_KNOWN_V4, ur-2's keep list and name terms, ur-3's order
    with its own hand list named and jpx_reit ahead of name_term, and ur-3's config plus the J-REIT switch, the
    lookback clip and its own line-start and line-end texts; no text cites an issue, a decision or a call."""
    f = []
    known, keep = m.NON_ORDINARY_KNOWN_V4, m.ORDINARY_KNOWN_V2
    base = tuple(e for e in m.NON_ORDINARY_KNOWN_V3 if e[0] not in DIRECT_LISTINGS)
    n3 = len(base)
    if known[:n3] != base or len(base) != len(m.NON_ORDINARY_KNOWN_V3) - len(DIRECT_LISTINGS):
        f.append("ur-4's hand list does not start with ur-3's less AZN and JHX")
    if {s: k for s, k, _ in known[n3:]} != NEW_KNOWN_V4 or len(known) - n3 != len(NEW_KNOWN_V4):
        f.append(f"ur-4's added lines {[e[:2] for e in known[n3:]]}")
    f += hand_list_failures("ur-4", known, keep)
    r, r3 = m.ORDINARY_RULES_V4, m.ORDINARY_RULES_V3
    if list(r) != list(r3):
        f.append(f"ORDINARY_RULES_V4 keys {list(r)}")
    others = lambda order: {k: v for k, v in order.items() if k not in ("known", "jpx_reit")}
    if list(r["order"]) != V4_ORDER or others(r["order"]) != others(r3["order"]) or \
            "NON_ORDINARY_KNOWN_V4" not in r["order"]["known"] or \
            not all(t in r["order"].get("jpx_reit", "") for t in ("JPX", "industry", "REIT")):
        f.append(f"ur-4's order {r['order']}")
    if r["known"] != [{"symbol": s, "kind": k, "evidence": e} for s, k, e in known] or r["keep"] != r3["keep"]:
        f.append("ORDINARY_RULES_V4's lists are not its hand list and ur-2's keep list")
    v4, v3 = m.UNIVERSE_RULES_V4, m.UNIVERSE_RULES_V3
    want = {**v3, "version": "ur-4", "ordinary": r, "known": known, "line_starts": m.LINE_STARTS_V4,
            "line_ends": m.LINE_ENDS_V4, "jpx_reit": True, "lookback_clip": m.LOOKBACK_CLIP_V4,
            "line_start_rule": m.LINE_START_RULE_V4, "line_end_rule": m.LINE_END_RULE_V4}
    if v4 != want or list(v4) != list(want) or v4["ordinary"] is not r or v4["known"] is not known or \
            v4["keep"] is not keep or v4["line_starts"] is not m.LINE_STARTS_V4 or \
            v4["line_ends"] is not m.LINE_ENDS_V4 or v4["lookback_clip"] is not m.LOOKBACK_CLIP_V4:
        f.append("UNIVERSE_RULES_V4 is not ur-3's config with ur-4's objects and keys")
    if any(k in v for v in (m.UNIVERSE_RULES_V1, m.UNIVERSE_RULES_V2, v3)
           for k in ("jpx_reit", "lookback_clip", "line_start_rule", "line_end_rule")):
        f.append("an older version carries one of ur-4's keys")
    if REFS.search(json.dumps(v4)):
        f.append("ur-4's config cites an issue, a decision or a call")
    b = m.UniverseRules(v4).block()
    if list(b) != ["version", "ordinary_shares", "class_stand_ins"] or b["version"] != "ur-4" or \
            b["ordinary_shares"]["rules"] is not r:
        f.append(f"UniverseRules(V4).block() keys {list(b)}, version {b.get('version')}")
    if {x[0] for x in PROFILE_V4 if x[9:] == ("known", None)} != set(NEW_KNOWN_V4):
        f.append("PROFILE_V4 lacks a row for an added hand-list line")
    return f


def v4_text_failures(m=du):
    """ur-4's texts: the rule adds the Nikkei 225 beside the S&P 500 and the Ibovespa; kept keeps REITs outside Japan
    only and share classes without the Swedish D shares and preference lines, its other clauses ur-3's; the
    line-start text is ur-3's plus the de-SPAC day and the lookback clip; the line-end text is ur-3's plus lines
    whose later bars are another instrument's."""
    f = []
    r, r3 = m.ORDINARY_RULES_V4, m.ORDINARY_RULES_V3
    rule = r["rule"]
    if rule == r3["rule"] or not all(t in rule for t in (
            "the S&P 500 holds no ADRs, royalty trusts or LPs", "the Ibovespa no BDRs", "the Nikkei 225 no REITs",
            "Nikkei Stock Average Index Guidebook", "section 2(1)", "ETFs and REITs", "`keep` line stays")):
        f.append(f"ur-4's rule text {rule!r}")
    kept = r["kept"]
    if kept == r3["kept"] or "REITs and their units outside Japan" not in kept or \
            "REITs and their units, " in kept or not all(t in kept for t in (
                "share classes (BF-B, MKC-V, CENTA, the Swedish ser. B lines; not the Swedish fixed-dividend D shares "
                "or preference lines, which the known list removes)", "until a book holds one",
                "listed first elsewhere", "trust units and LPs outside the US", "class twins", "`keep` lines below")):
        f.append(f"ur-4's kept text {kept!r}")
    start, end = m.UNIVERSE_RULES_V4.get("line_start_rule", ""), m.UNIVERSE_RULES_V4.get("line_end_rule", "")
    if not start.startswith(m.LINE_START_RULE) or start == m.LINE_START_RULE or not all(t in start for t in (
            "blank-check shell", "first trading day under", "lookback_clip", "price lookback", "first own day",
            "or a fund's")):
        f.append(f"ur-4's line-start text {start!r}")
    if not end.startswith(m.LINE_END_RULE) or end == m.LINE_END_RULE or not all(
            t in end for t in ("another instrument's", "BCE-PY.TO", "quarterly")):
        f.append(f"ur-4's line-end text {end!r}")
    if any(REFS.search(t) for t in (rule, kept, start, end)):
        f.append("a ur-4 text cites an issue, a decision or a call")
    return f


def leg_row(s, why=None, exchange="X"):
    return {"symbol": s, "exchange": exchange, "cik": None, "companyName": s, "non_ordinary": why}


def v4_line_start_failures(m=du, rules=None):
    """ur-4's line_starts: ur-3's, then NEW_STARTS_V4's, each on neither list, with an ISO day and evidence. A leg
    that keeps them all leaves each out of a screen the day before its first own day, not on it (the de-SPAC lines on
    their first day under the new ticker, LUMI.ST on its first day as directly listed shares, BNS and BILL.ST on their
    first listing day, unclipped), lists them with ur-4's line-start text, and lists the lookback_clip lines it holds
    under lookback_clip with their first own day; a leg with no clip line, a leg that removed one, and ur-3 write no
    lookback_clip key, and ur-3 keeps its own text."""
    rules = m.UniverseRules if rules is None else rules
    f = []
    v4 = m.UNIVERSE_RULES_V4
    starts, n3 = v4["line_starts"], len(m.LINE_STARTS_V3)
    if starts[:n3] != m.LINE_STARTS_V3 or {s: d for s, d, _ in starts[n3:]} != NEW_STARTS_V4 or \
            len(starts) - n3 != len(NEW_STARTS_V4):
        f.append(f"ur-4's line starts {[e[:2] for e in starts[n3:]]}")
    listed = {s for s, _, _ in v4["known"]} | {s for s, _ in v4["keep"]}
    for s, d, e in starts:
        if s in listed or not e.strip() or REFS.search(e) or date.fromisoformat(d).isoformat() != d:
            f.append(f"line_starts entry {s} {d}")
    clip = v4.get("lookback_clip", ())
    if set(clip) != LOOKBACK_CLIP or len(clip) != len(set(clip)) or not set(clip) <= {s for s, _, _ in starts}:
        f.append(f"lookback_clip {clip}")
    leg = [leg_row(s) for s in sorted({s for s, _, _ in starts})]
    ur = rules(v4)
    ur.sector_rows(leg)
    for s, d, _ in starts:
        day = date.fromisoformat(d)
        before, on = ur.not_started(day - timedelta(days=1)), ur.not_started(day)
        if s not in before or s in on:
            f.append(f"{s}: left out the day before {d}: {s in before}, on it: {s in on}")
    for s, out, kept in (("CTOS", date(2019, 7, 1), date(2019, 10, 1)), ("GRND", date(2022, 10, 1), date(2023, 1, 1)),
                         ("GETY", date(2022, 7, 1), date(2022, 10, 1)),
                         ("LUMI.ST", date(2017, 4, 1), date(2017, 7, 1)), ("BNS", date(2002, 4, 1), date(2002, 7, 1)),
                         ("ARKO", date(2020, 10, 1), date(2021, 1, 1)), ("THCH", date(2022, 7, 1), date(2022, 10, 1)),
                         ("HLM.JO", date(2007, 4, 1), date(2007, 7, 1)), ("ENSC", date(2021, 7, 1), date(2021, 10, 1)),
                         ("SW", date(2024, 7, 1), date(2024, 10, 1))):
        if s not in ur.not_started(out) or s in ur.not_started(kept):
            f.append(f"{s}: a quarterly screen on {out} keeps it or one on {kept} leaves it out")
    b = ur.block()
    want = {"rule": m.LINE_START_RULE_V4,
            "lines": [{"symbol": s, "first_day": d, "evidence": e} for s, d, e in sorted(starts)]}
    clipped = {"lines": [{"symbol": s, "first_day": d} for s, d, _ in sorted(starts) if s in LOOKBACK_CLIP]}
    if b.get("line_starts") != want or b.get("lookback_clip") != clipped:
        f.append(f"ur-4 block: line_starts text {b.get('line_starts', {}).get('rule')!r}, "
                 f"lookback_clip {b.get('lookback_clip')}")
    v3_starts = sorted(s for s, _, _ in m.LINE_STARTS_V3)
    for label, rows, cfg, lines, rule in (
            ("a leg with no clip line", [leg_row("MER.TO"), leg_row("AOI.TO")], v4, ["MER.TO"], m.LINE_START_RULE_V4),
            ("a leg that removed GETY", [leg_row("GETY", "known"), leg_row("MER.TO")], v4, ["MER.TO"],
             m.LINE_START_RULE_V4),
            ("a leg with no listed line", [leg_row("AOI.TO")], v4, [], None),
            ("ur-3", leg, m.UNIVERSE_RULES_V3, v3_starts, m.LINE_START_RULE)):
        u = rules(cfg)
        u.sector_rows(rows)
        b = u.block()
        got = [x["symbol"] for x in b.get("line_starts", {}).get("lines", [])]
        if "lookback_clip" in b or got != lines or ("line_starts" in b) != bool(lines) or \
                b.get("line_starts", {}).get("rule") != rule:
            f.append(f"{label}: lookback_clip {b.get('lookback_clip')}, line_starts {got}, keys {list(b)}")
    return f


def v4_line_end_failures(m=du, rules=None):
    """ur-4's line_ends: ur-3's, then BCE-PY.TO's, the one end on the keep list. BCE-PY.TO's profile row runs through
    the CASE, sector_rows, ended() and without_lines_sql: kept by the keep list, it stays in a 2025-07-01 screen and a
    2025-09-30 one and leaves a 2025-10-01 one under ur-4, and stays in all three under ur-3. A leg that keeps every
    end leaves each out the day after its last own day, not on it, and lists them with ur-4's line-end text; ur-3
    keeps its own."""
    rules = m.UniverseRules if rules is None else rules
    f = []
    v4 = m.UNIVERSE_RULES_V4
    ends, n3 = v4.get("line_ends", ()), len(m.LINE_ENDS_V3)
    if ends[:n3] != m.LINE_ENDS_V3 or {s: d for s, d, _ in ends[n3:]} != NEW_ENDS_V4 or len(ends) - n3 != 1:
        f.append(f"ur-4's line ends {[e[:2] for e in ends]}")
    keep = {s for s, _ in v4["keep"]}
    other = {s for s, _, _ in v4["known"]} | {s for s, _, _ in v4["line_starts"]}
    for s, d, e in ends:
        if s in other or (s in keep) != (s in NEW_ENDS_V4) or not e.strip() or REFS.search(e) or \
                date.fromisoformat(d).isoformat() != d:
            f.append(f"line_ends entry {s} {d}")
    bce = [r for r in v4_rows() if r[0] in ("BCE-PY.TO", "BCE-PA.TO", "BCE.TO")]
    con = profile_v2_con(bce, industry=True)
    days = (date(2025, 7, 1), date(2025, 9, 30), date(2025, 10, 1))
    cands = "SELECT * FROM (VALUES ('BCE-PY.TO'), ('BCE.TO')) t(symbol)"
    for label, cfg, out, block in (("ur-4", v4, [[], [], ["BCE-PY.TO"]], ["BCE-PY.TO"]),
                                   ("ur-3", m.UNIVERSE_RULES_V3, [[], [], []], None)):
        sql = m.non_ordinary_sql("p", cfg=cfg)
        u = rules(cfg)
        kept = u.sector_rows([leg_row(s, why, ex) for s, ex, why in con.execute(
            f"SELECT symbol, exchange, {sql} FROM profile p").fetchall()])
        if sorted(r["symbol"] for r in kept) != ["BCE-PY.TO", "BCE.TO"]:
            f.append(f"{label} keeps {sorted(r['symbol'] for r in kept)} of BCE's lines")
        for day, gone in zip(days, out):
            screen = m.without_lines_sql(cands, u.not_started(day) + u.ended(day))
            left = sorted(x[0] for x in con.execute(screen).fetchall())
            if u.ended(day) != gone or left != sorted({"BCE-PY.TO", "BCE.TO"} - set(gone)):
                f.append(f"{label} on {day}: ended {u.ended(day)}, screened {left}")
        listed = u.block().get("line_ends")
        if (listed and [x["symbol"] for x in listed["lines"]]) != (block or None):
            f.append(f"{label}'s block on BCE's leg: line_ends {listed}")
    leg = [leg_row(s) for s in sorted({s for s, _, _ in ends} | {"CTRA"})]
    ur = rules(v4)
    ur.sector_rows(leg)
    for s, d, _ in ends:
        day = date.fromisoformat(d)
        on, after = ur.ended(day), ur.ended(day + timedelta(days=1))
        if s in on or s not in after:
            f.append(f"{s}: left out on {d}: {s in on}, the day after: {s in after}")
    want = {"rule": m.LINE_END_RULE_V4,
            "lines": [{"symbol": s, "last_day": d, "evidence": e} for s, d, e in sorted(ends)]}
    if ur.block().get("line_ends") != want:
        f.append(f"ur-4 line_ends block {ur.block().get('line_ends')}")
    for label, rows, cfg, rule in (("a leg that removed COG", [leg_row("COG", "known"), leg_row("CTRA")], v4, None),
                                   ("ur-3", leg, m.UNIVERSE_RULES_V3, m.LINE_END_RULE)):
        u = rules(cfg)
        u.sector_rows(rows)
        if u.block().get("line_ends", {}).get("rule") != rule:
            f.append(f"{label}: line_ends {u.block().get('line_ends')}")
    return f


def v4_sql_mutant(old, new):
    """du with ur-4's CASE text changed, ur-1's to ur-3's as they are."""
    def sql(p="p", profile="profile", known=None, cfg=None):
        text = du.non_ordinary_sql(p, profile, known, cfg)
        return text.replace(old, new) if cfg is du.UNIVERSE_RULES_V4 else text
    check(sql("p", cfg=du.UNIVERSE_RULES_V4) != v4_sql("p"), f"ur-4 SQL mutant {old!r} changed nothing")
    return du_with(non_ordinary_sql=sql)


def v4_mutants():
    """name: (data_utils with ur-4 changed, the checks each of which must fail)."""
    v4, r4 = du.UNIVERSE_RULES_V4, du.ORDINARY_RULES_V4
    drop = "CEO"
    known = tuple(e for e in du.NON_ORDINARY_KNOWN_V4 if e[0] != drop)
    rules = dict(r4, known=[x for x in r4["known"] if x["symbol"] != drop])
    with_v4 = lambda **kw: du_with(UNIVERSE_RULES_V4=dict(v4, **kw))
    with_rules = lambda **kw: du_with(ORDINARY_RULES_V4=dict(r4, **kw),
                                      UNIVERSE_RULES_V4=dict(v4, ordinary=dict(r4, **kw)))
    kept = lambda old, new: with_rules(kept=r4["kept"].replace(old, new))
    starts = tuple(e for e in du.LINE_STARTS_V4 if e[0] != "GRND")
    lumi = tuple((s, "2017-06-09" if s == "LUMI.ST" else d, e) for s, d, e in du.LINE_STARTS_V4)
    bce = du.LINE_ENDS_V4[-1]
    shape, rows, texts = (v4_shape_failures,), (v4_failures,), (v4_text_failures,)
    starts_checks, ends_checks = (v4_line_start_failures,), (v4_line_end_failures,)
    listed = tuple(e for e in du.NON_ORDINARY_KNOWN_V3 if e[0] in DIRECT_LISTINGS)
    known_all = du.NON_ORDINARY_KNOWN_V4 + listed
    rules_all = dict(r4, known=r4["known"] + [{"symbol": s, "kind": k, "evidence": e} for s, k, e in listed])
    return {
        "a known entry dropped": (du_with(NON_ORDINARY_KNOWN_V4=known, ORDINARY_RULES_V4=rules,
                                          UNIVERSE_RULES_V4=dict(v4, ordinary=rules, known=known)), shape + rows),
        "AZN and JHX left on ur-4's hand list": (
            du_with(NON_ORDINARY_KNOWN_V4=known_all, ORDINARY_RULES_V4=rules_all,
                    UNIVERSE_RULES_V4=dict(v4, ordinary=rules_all, known=known_all)), shape + rows),
        "ur-3's rules under the ur-4 name": (du_with(UNIVERSE_RULES_V4=dict(du.UNIVERSE_RULES_V3, version="ur-4")),
                                             shape + rows + texts + starts_checks + ends_checks),
        "the J-REIT rule off in ur-4's config": (with_v4(jpx_reit=False), shape + rows),
        "the J-REIT rule on ur-3": (du_with(UNIVERSE_RULES_V3=dict(du.UNIVERSE_RULES_V3, jpx_reit=True)), shape + rows),
        "the J-REIT rule emits nothing": (v4_sql_mutant("THEN 'jpx_reit'", "THEN NULL"), rows),
        "the J-REIT rule on every exchange": (v4_sql_mutant("p.exchange = 'JPX' AND COALESCE(p.industry",
                                                            "COALESCE(p.industry"), rows),
        "the J-REIT rule read from the name": (v4_sql_mutant("COALESCE(p.industry, '') LIKE 'REIT%'",
                                                             "COALESCE(p.companyName, '') LIKE '%REIT%'"), rows),
        "jpx_reit after name_term in the order": (with_rules(order={**du.ORDINARY_RULES_V3["order"],
                                                                    "known": r4["order"]["known"],
                                                                    "jpx_reit": r4["order"]["jpx_reit"]}),
                                                  shape + (reason_failures,)),
        "ur-3's rule text": (with_rules(rule=du.ORDINARY_RULES_V3["rule"]), texts),
        "ur-3's kept text": (with_rules(kept=du.ORDINARY_RULES_V3["kept"]), texts),
        "REITs kept in Japan too": (kept(" outside Japan", ""), texts),
        "ur-3's share-class clause": (kept("; not the Swedish fixed-dividend D shares or preference lines, which the "
                                           "known list removes", ""), texts),
        "ur-3's line-start text": (with_v4(line_start_rule=du.LINE_START_RULE), texts + starts_checks),
        "the line-start text without the de-SPAC clause": (
            with_v4(line_start_rule=du.LINE_START_RULE_V4.replace("blank-check shell", "predecessor")), texts),
        "the line-start text without the lookback clip": (
            with_v4(line_start_rule=du.LINE_START_RULE_V4.replace("price lookback", "lookback")), texts),
        "the lookback clip's text without a fund's bars": (
            with_v4(line_start_rule=du.LINE_START_RULE_V4.replace("or a fund's ", "")), texts),
        "ur-3's line-end text": (with_v4(line_end_rule=du.LINE_END_RULE), texts + ends_checks),
        "a de-SPAC line start dropped": (with_v4(line_starts=starts), starts_checks),
        "LUMI.ST's first own day a day late": (with_v4(line_starts=lumi), starts_checks),
        "no lookback clip": (with_v4(lookback_clip=()), starts_checks),
        "every line start clipped": (with_v4(lookback_clip=tuple(s for s, _, _ in du.LINE_STARTS_V4)), starts_checks),
        "a first listing clipped": (with_v4(lookback_clip=du.LOOKBACK_CLIP_V4 + ("BNS",)), starts_checks),
        "BCE-PY.TO's end dropped": (with_v4(line_ends=du.LINE_ENDS_V3), ends_checks),
        "BCE-PY.TO's end a quarter late": (with_v4(line_ends=du.LINE_ENDS_V3 + (("BCE-PY.TO", "2025-12-31", bce[2]),)),
                                           ends_checks),
    }


def v4_rules_mutants():
    """UniverseRules mutants each ur-4 line check must fail: the keep list winning over a line end, and the
    lookback clip on every leg, on a removed line, or left out of the block."""
    class KeepFirst(du.UniverseRules):
        def sector_rows(self, rows):
            kept = super().sector_rows(rows)
            self.ends = {s: v for s, v in self.ends.items() if s not in {k for k, _ in self.cfg["keep"]}}
            return kept

    class ClipEveryLeg(du.UniverseRules):
        def block(self):
            return {"lookback_clip": {}, **super().block()}

    class ClipRemovedToo(du.UniverseRules):
        def sector_rows(self, rows):
            kept = super().sector_rows(rows)
            self.starts = {s: (d, e) for s, d, e in self.cfg.get("line_starts", ()) if s in {r["symbol"] for r in rows}}
            self.clips = sorted(s for s in self.cfg.get("lookback_clip", ()) if s in self.starts)
            return kept

    class NoClip(du.UniverseRules):
        def block(self):
            return {k: v for k, v in super().block().items() if k != "lookback_clip"}

    return {"the keep list ahead of a line end": (KeepFirst, v4_line_end_failures),
            "lookback_clip on every leg": (ClipEveryLeg, v4_line_start_failures),
            "a removed line still clipped": (ClipRemovedToo, v4_line_start_failures),
            "no lookback_clip in the block": (NoClip, v4_line_start_failures)}


# ---------------------------------------------------------------- shared screen helpers

def without_lines_failures(fn=None):
    """without_lines_sql leaves its SQL as it is with no line out, else drops the listed lines and no others
    (quotes too)."""
    fn = du.without_lines_sql if fn is None else fn
    sql = "SELECT symbol FROM lines"
    f = [] if fn(sql, []) == sql else ["without_lines_sql changes the SQL when no line is left out"]
    con = duckdb.connect()
    con.execute("CREATE TABLE lines AS SELECT * FROM (VALUES ('AZZA3.SA'), ('ARZZ3.SA'), ('O''X')) t(symbol)")
    got = sorted(r[0] for r in con.execute(fn(sql, ["AZZA3.SA", "O'X"])).fetchall())
    if got != ["ARZZ3.SA"]:
        f.append(f"without_lines_sql keeps {got}")
    return f


def row_guard_failures(cls=None):
    """RowGuard counts each screen's unranked candidates by reason (a reason off its list isn't counted, and a
    date screened again replaces its count), and its block holds rule, dropped, by_reason and by_period in date
    order, each with the reasons in the guard's order."""
    g = (du.RowGuard if cls is None else cls)("the rule text", ("late", "early"))
    g.record([("A", "early")], date(2021, 7, 1))
    g.record([("A", "early"), ("B", "late"), ("C", "early"), ("D", "other")], date(2021, 7, 1))
    g.record([], date(2020, 7, 1))
    want = {"rule": "the rule text", "dropped": 3, "by_reason": {"late": 1, "early": 2},
            "by_period": [{"rebalance_date": "2020-07-01", "late": 0, "early": 0},
                          {"rebalance_date": "2021-07-01", "late": 1, "early": 2}]}
    return [] if json.dumps(g.block()) == json.dumps(want) else [f"RowGuard block {g.block()}"]


def row_guard_mutants():
    class Adds(du.RowGuard):
        def record(self, rows, target_date):
            old = self.periods.get(target_date.isoformat(), {})
            super().record(rows, target_date)
            now = self.periods[target_date.isoformat()]
            self.periods[target_date.isoformat()] = {k: v + old.get(k, 0) for k, v in now.items()}

    class NameOrder(du.RowGuard):
        def block(self):
            b = super().block()
            return dict(b, by_reason=dict(sorted(b["by_reason"].items())))

    return {"a date screened again counted twice": Adds, "reasons in name order": NameOrder}


def guarded_failures(fn=None):
    """guarded_sql keeps the candidates whose guard column passes (IS NULL) or fails (IS NOT NULL), in the text
    asset growth's screen has always run."""
    fn = getattr(du, "guarded_sql", None) if fn is None else fn
    if fn is None:
        return ["data_utils has no guarded_sql"]
    f = []
    for rule in ("IS NULL", "IS NOT NULL"):
        if fn("prior_guard", "SELECT 1", rule) != f"SELECT * FROM (SELECT 1) _g WHERE _g.prior_guard {rule}":
            f.append(f"guarded_sql {rule}: {fn('prior_guard', 'SELECT 1', rule)}")
    if fn("pair_guard", "SELECT 1") != "SELECT * FROM (SELECT 1) _g WHERE _g.pair_guard IS NULL":
        f.append(f"guarded_sql's default rule: {fn('pair_guard', 'SELECT 1')}")
    return f


def one_copy_failures():
    """Asset growth and fcf-conversion each run data_utils' without_lines_sql (asset growth as _started, for its
    line starts; fcf-conversion for its line starts and line ends), load_universe, and guarded_sql as _paired,
    bound to their own guard column, and neither holds its own profile query; asset growth runs a no-argument
    RowGuard as PriorYearGuard."""
    ag, fcf = load_topic("asset-growth"), load_topic("fcf-conversion")
    f = []
    for mod, topic, col, without in ((ag, "asset-growth", "prior_guard", "_started"),
                                     (fcf, "fcf-conversion", "pair_guard", "without_lines_sql")):
        if getattr(mod, without, None) is not du.without_lines_sql:
            f.append(f"{topic}'s {without} is not data_utils.without_lines_sql")
        with open(mod.__file__) as fh:
            own_query = "FROM profile p" in fh.read()
        if getattr(mod, "load_universe", None) is not du.load_universe or own_query:
            f.append(f"{topic} does not fetch its universe through data_utils.load_universe alone")
        p, g = mod._paired, getattr(du, "guarded_sql", None)
        if g is None or getattr(p, "func", None) is not g or getattr(p, "args", None) != (col,) or \
                getattr(p, "keywords", None):
            f.append(f"{topic}'s _paired is not data_utils.guarded_sql bound to {col}")
    own = {k for k in vars(ag.PriorYearGuard) if not (k.startswith("__") and k.endswith("__"))} - {"RULE"}
    if not issubclass(ag.PriorYearGuard, du.RowGuard) or own:
        f.append(f"PriorYearGuard is not a RowGuard, or overrides {sorted(own)}")
    want = {"rule": ag.PriorYearGuard.RULE, "dropped": 0,
            "by_reason": {"currency_switch": 0, "no_prior_in_window": 0}, "by_period": []}
    if json.dumps(ag.PriorYearGuard().block()) != json.dumps(want):
        f.append(f"PriorYearGuard().block() {ag.PriorYearGuard().block()}")
    return f


# ---------------------------------------------------------------- ur-5

NOTES_V5 = ("AJXA", "CTBB", "GBLIL", "GMTA", "INBKL", "MHLA", "PRH", "UZA", "UZC", "AOMN", "TCPA", "ENBA", "WALA",
            "MHNC", "PFLA")
NEW_KNOWN_V5 = {"HFC": "renamed line", "MLHR": "renamed line", "OBDE": "fund", "MFIC": "fund",
                "BD15.L": "preferred", **{s: "notes" for s in NOTES_V5}, "AN3PG.AX": "notes", "AN3PL.AX": "notes",
                "WBCPL.AX": "notes",
                "PDPA": "preferred", "ASIZ.L": "preferred"}
# symbol, exchange, companyName, isin, cik, isFund, isEtf, isAdr, industry, then the ur-5 and ur-4 reasons wanted.
# Real profile rows (cik not read): ur-5's added lines and the lines that keep their history.
PROFILE_V5 = [
    ("HFC", "NYSE", "HF Sinclair Corporation", "US4361061082", None, F, F, F, "Oil & Gas Refining & Marketing",
     "known", None),
    ("DINO", "NYSE", "HF Sinclair Corporation", "US4039491000", None, F, F, F, "Oil & Gas Refining & Marketing",
     None, None),
    ("MLHR", "NASDAQ", "MillerKnoll, Inc.", None, None, F, F, F, "Home Improvement", "known", None),
    ("MLKN", "NASDAQ", "MillerKnoll, Inc.", "US6005441000", None, F, F, F, "Furnishings, Fixtures & Appliances",
     None, None),
    ("OBDE", "NYSE", "Blue Owl Capital Corporation III", "US69122G1022", None, F, F, F, "Asset Management",
     "known", None),
    ("MFIC", "NASDAQ", "MidCap Financial Investment Corporation", "US03761U5020", None, F, F, F, "Asset Management",
     "known", None),
    ("BD15.L", "LSE", "Tate & Lyle plc", None, None, F, F, F, "Packaged Foods", "known", None),
    ("TATE.L", "LSE", "Tate & Lyle plc", "GB00BP92CJ43", None, F, F, F, "Packaged Foods", None, None),
    ("AJXA", "NYSE", "Great Ajax Corp. 7.25 CV SR NT 24", "US38983D4097", None, F, F, F, "REIT - Industrial", "known",
     None),
    ("CTBB", "NYSE", "Qwest Corp. NT", "US74913G8814", None, F, F, F, "Telecommunications Services", "known", None),
    ("GBLIL", "NASDAQ", "Global Indemnity Limited SUB NT 47", "KYG3933F1393", None, F, F, F,
     "Insurance - Property & Casualty", "known", None),
    ("GMTA", "NYSE", "GATX Corporation SR NT 2066", "US3614486088", None, F, F, F, "Rental & Leasing Services", "known",
     None),
    ("INBKL", "NASDAQ", "First Internet Bancorp SB NT FXD FLG MA", "US3205572007", None, F, F, F, "Banks - Regional",
     "known", None),
    ("MHLA", "NYSE", "Maiden Holdings, Ltd. 6.625 NT 2046", "US5602923022", None, F, F, F, "Insurance - Reinsurance",
     "known", None),
    ("PRH", "NYSE", "Prudential Financial, Inc. 5.95", "US7443208704", None, F, F, F, "Insurance - Life", "known", None),
    ("PRU", "NYSE", "Prudential Financial, Inc.", "US7443201022", None, F, F, F, "Insurance - Life", None, None),
    ("UZA", "NYSE", "United States Cellular Corporation CALL SR NT 60", "US9116844054", None, F, F, F,
     "Telecommunications Services", "known", None),
    ("UZC", "NYSE", "United States Cellular Corporation SR NT 64", "US9116846034", None, F, F, F,
     "Telecommunications Services", "known", None),
    ("AOMN", "NYSE", "Angel Oak Mortgage REIT, Inc. 9", "US03464Y2072", None, F, F, F, "REIT - Mortgage", "known", None),
    ("TCPA", "NYSE", "TransCanada PipeLines Limited 6", "US8935266812", None, F, F, F, "Oil & Gas Midstream", "known",
     None),
    ("ENBA", "NYSE", "Enbridge Inc. 6.375 SNT18 B 78", None, None, F, F, F, "Oil & Gas Midstream", "known", None),
    ("WALA", "NYSE", "Western Alliance Bancorporation SUB DEBENTURS 56", "US9576382082", None, F, F, F,
     "Asset Management", "known", None),
    ("WAL", "NYSE", "Western Alliance Bancorporation", "US9576381092", None, F, F, F, "Banks - Regional", None, None),
    ("MHNC", "NYSE", "Maiden Holdings North America, Ltd.", "US56029Q4082", None, F, F, F, "Insurance - Reinsurance",
     "known", None),
    ("PFLA", "NYSE", "PennantPark Floating Rate Capital Ltd.", "US70806A2050", None, F, F, F, "Asset Management",
     "known", None),
    ("AN3PG.AX", "ASX", "Australia and New Zealand Banking Group Ltd", "AU000000ANZ3", None, F, F, F,
     "Banks - Diversified", "known", None),
    ("AN3PL.AX", "ASX", "Australia and New Zealand Banking Group Ltd", "AU0000321788", None, F, F, F,
     "Banks - Diversified", "known", None),
    ("WBCPL.AX", "ASX", "Westpac Banking Corporation", "AU0000229452", None, F, F, F, "Banks - Diversified", "known",
     None),
    ("WBC.AX", "ASX", "Westpac Banking Corporation", "AU000000WBC1", None, F, F, F, "Banks - Diversified", None, None),
    ("PDPA", "NYSE", "Pearl Diver Credit Company Inc.", "US70476Q2093", None, F, F, F, "Asset Management", "known",
     None),
    ("ASIZ.L", "LSE", "Aberforth Split Level Income ZDP 2024", "GB00BYPBD519", None, F, F, F,
     "Asset Management - Income", "known", None),
]


def v5_rows():
    """PROFILE_V5, then every v4_rows case wanting its ur-4 reason under ur-5 too."""
    return PROFILE_V5 + [(*r[:9], r[9], r[9]) for r in v4_rows()]


def v5_failures(m=du):
    """ur-5's and ur-4's reasons on v5_rows: each added line reads known under ur-5 alone, the line keeping its
    history stays, and every ur-4 case reads as it does under ur-4."""
    return version_reason_failures(m, v5_rows(), (("ur-5", "UNIVERSE_RULES_V5", 9), ("ur-4", "UNIVERSE_RULES_V4", 10)),
                                   industry=True)


def added_shape_failures(m, n, new_known, profile):
    """ur-n is ur-(n-1)'s hand list plus new_known, ur-(n-1)'s texts and order with its own hand list named, and
    ur-(n-1)'s config with ur-n's objects (its line starts and ends ur-(n-1)'s, under their own names); no text cites
    an issue, a decision or a call; profile holds a row for each added line."""
    f, v, p = [], f"ur-{n}", f"ur-{n - 1}"
    get = lambda name, k=n: getattr(m, f"{name}_V{k}")
    known, kp = get("NON_ORDINARY_KNOWN"), get("NON_ORDINARY_KNOWN", n - 1)
    if known[:len(kp)] != kp:
        f.append(f"{v}'s hand list does not start with {p}'s")
    if {s: k for s, k, _ in known[len(kp):]} != new_known or len(known) - len(kp) != len(new_known):
        f.append(f"{v}'s added lines {[e[:2] for e in known[len(kp):]]}")
    f += hand_list_failures(v, known, m.ORDINARY_KNOWN_V2)
    r, rp = get("ORDINARY_RULES"), get("ORDINARY_RULES", n - 1)
    if list(r) != list(rp) or {k: x for k, x in r.items() if k not in ("order", "known")} != \
            {k: x for k, x in rp.items() if k not in ("order", "known")}:
        f.append(f"ORDINARY_RULES_V{n} differs from {p}'s beyond its order and hand list: keys {list(r)}")
    if list(r["order"]) != V4_ORDER or {k: x for k, x in r["order"].items() if k != "known"} != \
            {k: x for k, x in rp["order"].items() if k != "known"} or \
            r["order"]["known"] != f"NON_ORDINARY_KNOWN_V{n}, the hand list below":
        f.append(f"{v}'s order {r['order']}")
    if r["known"] != [{"symbol": s, "kind": k, "evidence": e} for s, k, e in known]:
        f.append(f"ORDINARY_RULES_V{n}'s hand list is not NON_ORDINARY_KNOWN_V{n}")
    starts, ends = get("LINE_STARTS"), get("LINE_ENDS")
    if starts != get("LINE_STARTS", n - 1) or ends != get("LINE_ENDS", n - 1):
        f.append(f"{v}'s line starts or ends differ from {p}'s")
    cfg = get("UNIVERSE_RULES")
    want = {**get("UNIVERSE_RULES", n - 1), "version": v, "ordinary": r, "known": known, "line_starts": starts,
            "line_ends": ends}
    if cfg != want or list(cfg) != list(want) or cfg["ordinary"] is not r or cfg["known"] is not known or \
            cfg["line_starts"] is not starts or cfg["line_ends"] is not ends:
        f.append(f"UNIVERSE_RULES_V{n} is not {p}'s config with {v}'s objects")
    if REFS.search(json.dumps(cfg)):
        f.append(f"{v}'s config cites an issue, a decision or a call")
    b = m.UniverseRules(cfg).block()
    if list(b) != ["version", "ordinary_shares", "class_stand_ins"] or b["version"] != v or \
            b["ordinary_shares"]["rules"] is not r:
        f.append(f"UniverseRules(V{n}).block() keys {list(b)}, version {b.get('version')}")
    if {x[0] for x in profile if x[9:] == ("known", None)} != set(new_known):
        f.append(f"PROFILE_V{n} lacks a row for an added hand-list line")
    return f


def added_mutants(n, shape, rows, hand_lists):
    """name: (data_utils with ur-n changed, the checks each of which must fail): each of hand_lists' hand lists
    (name: a function of ur-n's list), then ur-(n-1)'s config under ur-n's name, ur-(n-1)'s order text and a line
    start added in ur-n."""
    v, p = f"ur-{n}", f"ur-{n - 1}"
    cfg, r = getattr(du, f"UNIVERSE_RULES_V{n}"), getattr(du, f"ORDINARY_RULES_V{n}")
    order = getattr(du, f"ORDINARY_RULES_V{n - 1}")["order"]
    starts = getattr(du, f"LINE_STARTS_V{n - 1}") + (("DINO", "2022-03-15", "x"),)

    def with_known(known):
        rules = dict(r, known=[{"symbol": s, "kind": k, "evidence": e} for s, k, e in known])
        return du_with(**{f"NON_ORDINARY_KNOWN_V{n}": known, f"ORDINARY_RULES_V{n}": rules,
                          f"UNIVERSE_RULES_V{n}": dict(cfg, ordinary=rules, known=known)})
    known = getattr(du, f"NON_ORDINARY_KNOWN_V{n}")
    return {
        **{name: (with_known(fn(known)), shape + rows) for name, fn in hand_lists.items()},
        f"{p}'s config under the {v} name": (du_with(**{f"UNIVERSE_RULES_V{n}": dict(
            getattr(du, f"UNIVERSE_RULES_V{n - 1}"), version=v)}), shape + rows),
        f"{p}'s order text": (du_with(**{f"ORDINARY_RULES_V{n}": dict(r, order=order),
                                         f"UNIVERSE_RULES_V{n}": dict(cfg, ordinary=dict(r, order=order))}), shape),
        f"a line start added in {v}": (du_with(**{f"LINE_STARTS_V{n}": starts,
                                                  f"UNIVERSE_RULES_V{n}": dict(cfg, line_starts=starts)}), shape),
    }


def without(sym):
    return lambda known: tuple(e for e in known if e[0] != sym)


def listed_for(sym, other):
    """other on the hand list in sym's place."""
    return lambda known: tuple((other,) + e[1:] if e[0] == sym else e for e in known)


def v5_shape_failures(m=du):
    return added_shape_failures(m, 5, NEW_KNOWN_V5, PROFILE_V5)


def v5_mutants():
    return added_mutants(5, (v5_shape_failures,), (v5_failures,), {
        "a ur-5 entry dropped": without("MLHR"),
        "the preference line dropped": without("BD15.L"),
        "a notes line dropped": without("PRH"),
        "the preference line's ordinary line listed for it": listed_for("BD15.L", "TATE.L"),
        "the new ticker removed for the old": listed_for("MLHR", "MLKN"),
    })


# ---------------------------------------------------------------- ur-6

PAR_V6 = ("AAIN", "APOS", "CIMN", "DCBG", "DCOMG", "ECCB", "ECCF", "ECCW", "EICB", "EICC", "FCRW", "FCRX", "FGN",
          "GAINI", "GLADL", "HTFB", "HTFC", "MBINL", "MGRE", "NEWTH", "NYMTG", "NYMTI", "PMTU", "PNNTG", "RWTQ", "SAY")
CIK_V6 = ("AIW", "PMTW", "BWNB", "BWSN", "CCZ", "FITBM", "RBCP", "RCB", "STRK", "STRD", "CHKEL", "KKRS", "IFFT",
          "SWT", "APE", "TDA", "HTIA")
KINDS_V6 = {"ECCB": "preferred", "ECCF": "preferred", "EICB": "preferred", "EICC": "preferred", "MBINL": "preferred",
            "FITBM": "preferred", "RBCP": "preferred", "STRK": "preferred", "STRD": "preferred", "APE": "preferred",
            "HTIA": "preferred", "IFFT": "units", "SWT": "units", "CHKEL": "warrant"}
NEW_KNOWN_V6 = {s: KINDS_V6.get(s, "notes") for s in PAR_V6 + CIK_V6}
# Real US profile rows (cik not read), the ur-6 and ur-5 reasons wanted: the added lines, then every line on their
# CIKs that ur-5 keeps with a positive-yield row, and PLGO (Fidelis's ordinary share, renamed), which stay.
PROFILE_V6 = [
    ("AAIN", "NYSE", "Arlington Asset Investment Corp", "US0413568090", None, F, F, F,
     "REIT - Mortgage", "known", None),
    ("APOS", "NYSE", "Apollo Global Management, Inc.", "US03769M2052", None, F, F, F,
     "Asset Management", "known", None),
    ("CIMN", "NYSE", "Chimera Investment Corporation", "US16934Q8859", None, F, F, F,
     "REIT - Mortgage", "known", None),
    ("DCBG", "NYSE", "Dime Commercial Bancshares, Inc.", "US25432X3008", None, F, F, F,
     "Banks - Regional", "known", None),
    ("DCOMG", "NASDAQ", "Dime Community Bancshares, Inc.", "US25432X3008", None, F, F, F,
     "Banks - Regional", "known", None),
    ("ECCB", "NYSE", "Eagle Point Credit Company Inc.", "US2698093075", None, F, F, F,
     "Asset Management", "known", None),
    ("ECCF", "NYSE", "Eagle Point Credit Company Inc.", "US2698098777", None, F, F, F,
     "Asset Management", "known", None),
    ("ECCW", "NYSE", "Eagle Point Credit Company Inc.", "US2698096045", None, F, F, F,
     "Asset Management", "known", None),
    ("EICB", "NYSE", "Eagle Point Income Company Inc.", "US2698173000", None, F, F, F,
     "Asset Management - Income", "known", None),
    ("EICC", "NYSE", "Eagle Point Income Company Inc.", "US2698174099", None, F, F, F,
     "Asset Management", "known", None),
    ("FCRW", "NYSE", "First Eagle Alternative Capital", None, None, F, F, F, "Asset Management", "known", None),
    ("FCRX", "NYSE", "Crescent Capital BDC, Inc.", "US2256552082", None, F, F, F, "Asset Management", "known", None),
    ("FGN", "NYSE", "F&G Annuities & Life, Inc.", "US30190A2033", None, F, F, F, "Insurance - Life", "known", None),
    ("GAINI", "NASDAQ", "Gladstone Investment Corporation", "US3765468679", None, F, F, F,
     "Asset Management", "known", None),
    ("GLADL", "NASDAQ", "Gladstone Capital Corporation", "US3765357047", None, F, F, F,
     "Asset Management", "known", None),
    ("HTFB", "NYSE", "Horizon Technology Finance Corporation", "US44045A4094", None, F, F, F,
     "Asset Management", "known", None),
    ("HTFC", "NYSE", "Horizon Technology Finance Corp", "US44045A5083", None, F, F, F,
     "Asset Management", "known", None),
    ("MBINL", "NASDAQ", "Merchants Bancorp", "US58844R8503", None, F, F, F, "Banks - Regional", "known", None),
    ("MGRE", "NYSE", "Affiliated Managers Group, Inc.", "US0082528276", None, F, F, F,
     "Asset Management", "known", None),
    ("NEWTH", "NASDAQ", "NewtekOne, Inc.", "US6525268727", None, F, F, F, "Banks - Regional", "known", None),
    ("NYMTG", "NASDAQ", "New York Mortgage Trust, Inc.", "US6496048249", None, F, F, F,
     "REIT - Diversified", "known", None),
    ("NYMTI", "NASDAQ", "New York Mortgage Trust, Inc.", "US6496048322", None, F, F, F,
     "REIT - Industrial", "known", None),
    ("PMTU", "NYSE", "PennyMac Mortgage Investment Trust", "US70931T6082", None, F, F, F,
     "REIT - Mortgage", "known", None),
    ("PNNTG", "NASDAQ", "PennantPark Investment Corporat", "US708062AC82", None, F, F, F,
     "Asset Management", "known", None),
    ("RWTQ", "NYSE", "Redwood Trust, Inc.", "US7580758578", None, F, F, F, "REIT - Mortgage", "known", None),
    ("SAY", "NYSE", "Saratoga Investment Corp.", "US80349A8779", None, F, F, F, "Asset Management", "known", None),
    ("AIW", "NYSE", "Arlington Asset Investment Corp.", "US0413563042", None, F, F, F,
     "REIT - Mortgage", "known", None),
    ("PMTW", "NYSE", "PennyMac Mortgage Investment Trust", "US70931T8062", None, F, F, F,
     "REIT - Mortgage", "known", None),
    ("BWNB", "NYSE", "Babcock & Wilcox Enterprises, I", "US05614L5066", None, F, F, F,
     "Industrial - Machinery", "known", None),
    ("BWSN", "NYSE", "Babcock & Wilcox Enterprises, I", "US05614L3087", None, F, F, F,
     "Consumer Electronics", "known", None),
    ("CCZ", "NYSE", "Comcast Holdings Corp.", "US2003005079", None, F, F, F,
     "Telecommunications Services", "known", None),
    ("FITBM", "NYSE", "Fifth Third Bancorp", "US3167738372", None, F, F, F, "Banks - Regional", "known", None),
    ("RBCP", "NYSE", "RBC Bearings Incorporated", "US75524B2034", None, F, F, F,
     "Manufacturing - Tools & Accessories", "known", None),
    ("RCB", "NYSE", "Ready Capital Corporation", "US75574U4085", None, F, F, F, "REIT - Mortgage", "known", None),
    ("STRK", "NASDAQ", "Strategy Inc", "US5949728878", None, F, F, F, "Software - Application", "known", None),
    ("STRD", "NASDAQ", "Strategy Inc", "US5949728613", None, F, F, F, "Software - Application", "known", None),
    ("CHKEL", "NASDAQ", "Chesapeake Energy Corporation", "US1651671802", None, F, F, F,
     "Oil & Gas Exploration & Production", "known", None),
    ("KKRS", "NYSE", "KKR Group Finance Co. IX LLC 4.", "US48253M1045", None, F, F, F,
     "Asset Management", "known", None),
    ("IFFT", "NYSE", "International Flavors & Fragrances Inc.", None, None, F, F, F,
     "Industrial Materials", "known", None),
    ("SWT", "NYSE", "Stanley Black & Decker Inc", "US8545028461", None, F, F, F,
     "Manufacturing - Tools & Accessories", "known", None),
    ("APE", "NYSE", "AMC Entertainment Holdings, Inc.", None, None, F, F, F, "Entertainment", "known", None),
    ("TDA", "NYSE", "Telephone and Data Systems, Inc.", "US8794337951", None, F, F, F,
     "Telecommunications Services", "known", None),
    ("HTIA", "NASDAQ", "Healthcare Trust, Inc.", "US42226B2043", None, F, F, F,
     "REIT - Healthcare Facilities", "known", None),
    ("AAIC", "NYSE", "Arlington Asset Investment Corp.", "US0413562051", None, F, F, F,
     "REIT - Mortgage", None, None),
    ("ADAM", "NASDAQ", "Adamas Trust, Inc.", "US6496048405", None, F, F, F, "REIT - Mortgage", None, None),
    ("AMC", "NYSE", "AMC Entertainment Holdings, Inc.", "US00165C3025", None, F, F, F, "Entertainment", None, None),
    ("AMG", "NYSE", "Affiliated Managers Group, Inc.", "US0082521081", None, F, F, F, "Asset Management", None, None),
    ("APO", "NYSE", "Apollo Global Management, Inc.", "US03769M1062", None, F, F, F, "Asset Management", None, None),
    ("BW", "NYSE", "Babcock & Wilcox Enterprises, Inc.", "US05614L2097", None, F, F, F,
     "Industrial - Machinery", None, None),
    ("CHK", "NASDAQ", "Chesapeake Energy Corporation", "US1651677353", None, F, F, F,
     "Oil & Gas Exploration & Production", None, None),
    ("CIM", "NYSE", "Chimera Investment Corporation", "US16934Q8024", None, F, F, F, "REIT - Mortgage", None, None),
    ("CMCSA", "NASDAQ", "Comcast Corporation", "US20030N1019", None, F, F, F,
     "Telecommunications Services", None, None),
    ("DCOM", "NYSE", "Dime Community Bancshares, Inc.", "US25432X1028", None, F, F, F,
     "Banks - Regional", None, None),
    ("EXE", "NASDAQ", "Expand Energy Corporation", "US1651677353", None, F, F, F,
     "Oil & Gas Exploration & Production", None, None),
    ("FCRD", "NASDAQ", "First Eagle Alternative Capital BDC, Inc.", "US26943B1008", None, F, F, F,
     "Asset Management", None, None),
    ("FG", "NYSE", "F&G Annuities & Life, Inc.", "US30190A1043", None, F, F, F, "Insurance - Life", None, None),
    ("FITB", "NYSE", "Fifth Third Bancorp", "US3167731005", None, F, F, F, "Banks - Regional", None, None),
    ("GAIN", "NASDAQ", "Gladstone Investment Corp.", "US3765461070", None, F, F, F, "Asset Management", None, None),
    ("GLAD", "NASDAQ", "Gladstone Capital Corporation", "US3765358789", None, F, F, F,
     "Asset Management", None, None),
    ("HRZN", "NASDAQ", "Horizon Technology Finance Corporation", "US44045A1025", None, F, F, F,
     "Asset Management", None, None),
    ("IFF", "NYSE", "International Flavors & Fragrances Inc.", "US4595061015", None, F, F, F,
     "Chemicals - Specialty", None, None),
    ("KKR", "NYSE", "KKR & Co. Inc.", "US48251W1045", None, F, F, F, "Asset Management", None, None),
    ("MBIN", "NASDAQ", "Merchants Bancorp", "US58844R1086", None, F, F, F, "Banks - Regional", None, None),
    ("MSTR", "NASDAQ", "Strategy Inc", "US5949724083", None, F, F, F, "Software - Application", None, None),
    ("NEWT", "NASDAQ", "NewtekOne, Inc.", "US6525262035", None, F, F, F, "Banks - Regional", None, None),
    ("NHP", "NASDAQ", "National Healthcare Properties, Inc. (NHP)", "US42226B6002", None, F, F, F,
     "REIT - Healthcare Facilities", None, None),
    ("NYMT", "NASDAQ", "New York Mortgage Trust, Inc.", "US6496048405", None, F, F, F, "REIT - Mortgage", None, None),
    ("PMT", "NYSE", "PennyMac Mortgage Investment Trust", "US70931T1034", None, F, F, F,
     "REIT - Mortgage", None, None),
    ("PNNT", "NYSE", "PennantPark Investment Corporation", "US7080621045", None, F, F, F,
     "Asset Management", None, None),
    ("RBC", "NYSE", "RBC Bearings Incorporated", "US75524B1044", None, F, F, F,
     "Manufacturing - Tools & Accessories", None, None),
    ("RC", "NYSE", "Ready Capital Corporation", "US75574U1016", None, F, F, F, "REIT - Mortgage", None, None),
    ("ROLL", "NASDAQ", "RBC Bearings Incorporated", "US75524B1044", None, F, F, F,
     "Manufacturing - Tools & Accessories", None, None),
    ("RWT", "NYSE", "Redwood Trust, Inc.", "US7580754023", None, F, F, F, "REIT - Mortgage", None, None),
    ("SAR", "NYSE", "Saratoga Investment Corp.", "US80349A2087", None, F, F, F, "Asset Management", None, None),
    ("SWK", "NYSE", "Stanley Black & Decker, Inc.", "US8545021011", None, F, F, F,
     "Manufacturing - Tools & Accessories", None, None),
    ("TDS", "NYSE", "Telephone and Data Systems, Inc.", "US8794338298", None, F, F, F,
     "Telecommunications Services", None, None),
    ("PLGO", "NYSE", "Pelagos Insurance Capital Limit", "BMG3398L1182", None, F, F, F,
     "Insurance - Diversified", None, None),
]


def v6_rows():
    """PROFILE_V6, then every v5_rows case wanting its ur-5 reason under ur-6 too."""
    return PROFILE_V6 + [(*r[:9], r[9], r[9]) for r in v5_rows()]


def v6_failures(m=du):
    """ur-6's and ur-5's reasons on v6_rows: each added line reads known under ur-6 alone, every ordinary line on
    their CIKs and PLGO stay, and every ur-5 case reads as it does under ur-5."""
    return version_reason_failures(m, v6_rows(), (("ur-6", "UNIVERSE_RULES_V6", 9), ("ur-5", "UNIVERSE_RULES_V5", 10)),
                                   industry=True)


def v6_shape_failures(m=du):
    return added_shape_failures(m, 6, NEW_KNOWN_V6, PROFILE_V6)


def v6_mutants():
    return added_mutants(6, (v6_shape_failures,), (v6_failures,), {
        "a par scan line dropped": without("APOS"),
        "a CIK scan line dropped": without("STRK"),
        "one of the one note's two lines dropped": without("DCBG"),
        "the ordinary line listed for its notes line": listed_for("APOS", "APO"),
        "the renamed ordinary share listed for a preferred": listed_for("STRD", "PLGO"),
    })


# ---------------------------------------------------------------- sr-1, the live screens' rule
INDEX_REASONS = ("us_adr", "us_trust_lp", "jpx_reit")
ADR_LINES = {"RDS-B", "WIMI", "JP", "CEO"}   # ur-6's hand-list lines of kind ADR: receipts the profile doesn't flag
SR1_ORDER = [r for r in V4_ORDER if r not in INDEX_REASONS]
# The lines sr-1 keeps and ur-6 removes, each by an index reason or as an unflagged ADR
SR1_KEPT = {"NVS", "PBR", "SJT", "DMLP", "EPD", "MPLX", "MARPS", "APLP", "NEN", "MSB", "FISK", "8951.T", "3269.T",
            "NS", *ADR_LINES}
# Lines shaped like the live screens' lists (symbol, exchange, companyName, isin, cik, isFund, isEtf, isAdr,
# industry, sr-1 reason wanted, ur-6 reason wanted): a warrant, a preferred, a SPAC unit, a SPAC right and a fund
SCREEN_KINDS = [
    ("RJAC-WT", "NYSE", "Jackson Acquisition Company", None, None, F, F, F, "Shell Companies", "us_suffix",
     "us_suffix"),
    ("CMS-PC", "NYSE", "CMS Energy Corporation", None, None, F, F, F, "Regulated Electric", "us_suffix", "us_suffix"),
    ("HORIU", "NASDAQ", "Emerging Markets Horizon Corp.", None, None, F, F, F, "Shell Companies",
     "nasdaq_fifth_letter", "nasdaq_fifth_letter"),
    ("FEXDR", "NASDAQ", "Fintech Ecosystem Development Corp.", None, None, F, F, F, "Shell Companies",
     "nasdaq_fifth_letter", "nasdaq_fifth_letter"),
    ("STSGX", "NASDAQ", "American Beacon Stephens Small Cap Growth Fund", None, None, T, F, F, None, "fund_flag",
     "fund_flag"),
]
# sr-1's own hand list, each line beside its common, which stays: the live finds as the profile read them on
# 2026-12-13, then the lines METHODOLOGY.md and DATA_QUALITY_ISSUES.md document and WHLRD, as it read them on
# 2026-12-19
SCREEN_FINDS = {"AGNCL": "preferred", "HBANL": "preferred", "BHFAL": "debentures", "ZIONL": "notes", "FGSN": "notes",
                "BNH": "notes", "SWH": "second line",
                "ADAMH": "notes", "CIMO": "notes", "CIMP": "notes", "FCRZ": "notes", "FITBI": "preferred",
                "GAINL": "notes", "NEWTL": "notes", "NYMTL": "preferred", "PMTV": "notes", "KTH": "certificate",
                "NSS": "notes", "TANNL": "notes", "DHCNL": "notes", "OPINL": "notes", "WHLRL": "notes",
                "WHLRD": "preferred"}
PROFILE_SR1 = [
    ("AGNCL", "NASDAQ", "AGNC Investment Corp.", "US00123Q8565", "0001423689", F, F, F, "REIT - Mortgage", "known", None),
    ("AGNC", "NASDAQ", "AGNC Investment Corp.", "US00123Q1040", "0001423689", F, F, F, "REIT - Mortgage", None, None),
    ("HBANL", "NASDAQ", "Huntington Bancshares Incorporated", "US4461507737", "0000049196", F, F, F, "Banks - Regional",
     "known", None),
    ("HBAN", "NASDAQ", "Huntington Bancshares Incorporated", "US4461501045", "0000049196", F, F, F, "Banks - Regional",
     None, None),
    ("BHFAL", "NASDAQ", "Brighthouse Financial, Inc.", "US10922N2027", "0001685040", F, F, F, "Insurance - Life", "known",
     None),
    ("BHF", "NASDAQ", "Brighthouse Financial, Inc.", "US10922N1037", "0001685040", F, F, F, "Insurance - Life", None,
     None),
    ("ZIONL", "NASDAQ", "Zions Bancorporation N.A. - 6.9", "US9897018183", "0000109380", F, F, F, "Banks", "known", None),
    ("ZION", "NASDAQ", "Zions Bancorporation, National Association", "US9897011071", "0000109380", F, F, F,
     "Banks - Regional", None, None),
    ("FGSN", "NYSE", "F&G Annuities & Life, Inc. 7.30", "US30190A6091", "0001934850", F, F, F, "Insurance - Life",
     "known", None),
    ("FG", "NYSE", "F&G Annuities & Life, Inc.", "US30190A1043", "0001934850", F, F, F, "Insurance - Life", None, None),
    ("BNH", "NYSE", "Brookfield Finance Inc.", "US11271L1026", "0001001085", F, F, F, "Asset Management", "known", None),
    ("BN", "NYSE", "Brookfield Corporation", "BMG162371022", "0001001085", F, F, F, "Asset Management", None, None),
    # flagged isAdr, so ur-6 removes it as us_adr and sr-1 only by its hand list
    ("SWH", "NYSE", "Stanley Black & Decker, Inc.", None, "0000093556", F, F, T, "Manufacturing - Tools & Accessories",
     "known", "us_adr"),
    ("SWK", "NYSE", "Stanley Black & Decker, Inc.", "US8545021011", "0000093556", F, F, F,
     "Manufacturing - Tools & Accessories", None, None),
    ("ADAMH", "NASDAQ", "Adamas Trust, Inc.", "US6496048165", "0001273685", F, F, F, "REIT - Mortgage", "known", None),
    ("ADAM", "NASDAQ", "Adamas Trust, Inc.", "US6496048405", "0001273685", F, F, F, "REIT - Mortgage", None, None),
    ("CIMO", "NYSE", "Chimera Investment Corporation", "US16934Q8776", "0001409493", F, F, F, "REIT - Mortgage",
     "known", None),
    ("CIMP", "NYSE", "Chimera Investment Corporation", "US16934Q8693", "0001409493", F, F, F, "REIT - Mortgage",
     "known", None),
    ("CIM", "NYSE", "Chimera Investment Corporation", "US16934Q8024", "0001409493", F, F, F, "REIT - Mortgage", None,
     None),
    ("FCRZ", "NYSE", "First Eagle Alternative Capital", None, "0001464963", F, F, F, "Asset Management", "known", None),
    ("FCRD", "NASDAQ", "First Eagle Alternative Capital BDC, Inc.", "US26943B1008", "0001464963", F, F, F,
     "Asset Management", None, None),
    # FITBI's ISIN trades as FITB-PI, which its suffix removes under both
    ("FITBI", "NASDAQ", "Fifth Third Bancorp", "US3167736053", "0000035527", F, F, F, "Banks - Regional", "known", None),
    ("FITB-PI", "NYSE", "Fifth Third Bancorp", "US3167736053", "0000035527", F, F, F, "Banks - Regional", "us_suffix",
     "us_suffix"),
    ("FITB", "NYSE", "Fifth Third Bancorp", "US3167731005", "0000035527", F, F, F, "Banks - Regional", None, None),
    ("GAINL", "NASDAQ", "Gladstone Investment Corporation", "US3765468752", "0001321741", F, F, F, "Asset Management",
     "known", None),
    ("GAIN", "NASDAQ", "Gladstone Investment Corp.", "US3765461070", "0001321741", F, F, F, "Asset Management", None,
     None),
    ("NEWTL", "NASDAQ", "Newtek Business Services Corp.", "US6525266093", "0001587987", F, F, F, "Asset Management",
     "known", None),
    ("NEWT", "NASDAQ", "NewtekOne, Inc.", "US6525262035", "0001587987", F, F, F, "Banks - Regional", None, None),
    # NYMTL's ISIN trades as ADAML, which its name removes under both
    ("NYMTL", "NASDAQ", "New York Mortgage Trust, Inc.", "US6496048652", "0001273685", F, F, F, "REIT - Mortgage",
     "known", None),
    ("ADAML", "NASDAQ", "Adamas Trust, Inc. - 6.875% Series F Fixed-to-Floating Rate Cumulative Redeemable Preferred "
     "Stock, $0.01 par value per share", "US6496048652", "0001273685", F, F, F, "REIT - Mortgage", "name_term",
     "name_term"),
    ("NYMT", "NASDAQ", "New York Mortgage Trust, Inc.", "US6496048405", "0001273685", F, F, F, "REIT - Mortgage", None,
     None),
    ("PMTV", "NYSE", "PennyMac Mortgage Investment Tr", "US70931T7072", "0001464423", F, F, F, "REIT - Mortgage",
     "known", None),
    ("PMT", "NYSE", "PennyMac Mortgage Investment Trust", "US70931T1034", "0001464423", F, F, F, "REIT - Mortgage",
     None, None),
    # on its own CIK, which no other line shares
    ("KTH", "NYSE", "Corts Trust Peco Energy Capital Trust III", "US22080R2067", "0001283464", F, F, F,
     "Asset Management", "known", None),
    # ur-6 removes NuStar's notes and its common as a trust or LP line; sr-1 keeps the common
    ("NSS", "NYSE", "NuStar Logistics, L.P. SB NT FX/FL 43", "US67059T2042", "0001110805", F, F, F,
     "Oil & Gas Midstream", "known", "us_trust_lp"),
    ("NS", "NYSE", "NuStar Energy L.P.", "US67058H1023", "0001110805", F, F, F, "Oil & Gas Midstream", None,
     "us_trust_lp"),
    ("TANNL", "NASDAQ", "TravelCenters of America LLC SR NT", None, "0001378453", F, F, F, "Banks - Diversified",
     "known", None),
    ("TA", "NASDAQ", "TravelCenters of America Inc.", "US89421B1098", "0001378453", F, F, F, "Specialty Retail", None,
     None),
    ("DHCNL", "NASDAQ", "Diversified Healthcare Trust", "US25525P3055", "0001075415", F, F, F,
     "REIT - Healthcare Facilities", "known", None),
    ("DHC", "NASDAQ", "Diversified Healthcare Trust", "US25525P1075", "0001075415", F, F, F,
     "REIT - Healthcare Facilities", None, None),
    ("OPINL", "NASDAQ", "Office Properties Income Trust", "US67623C2089", "0001456772", F, F, F, "REIT - Office",
     "known", None),
    ("OPI", "NASDAQ", "Office Properties Income Trust", "US67623C3079", "0001456772", F, F, F, "REIT - Office", None,
     None),
    ("WHLRL", "NASDAQ", "Wheeler Real Estate Investment Trust, Inc.", "US9630258047", "0001527541", F, F, F,
     "REIT - Retail", "known", None),
    ("WHLRD", "NASDAQ", "Wheeler Real Estate Investment Trust, Inc.", "US9630256066", "0001527541", F, F, F,
     "REIT - Retail", "known", None),
    ("WHLR", "NASDAQ", "Wheeler Real Estate Investment Trust, Inc.", "US9630256975", "0001527541", F, F, F,
     "REIT - Retail", None, None),
]


def sr1_rows():
    """SCREEN_KINDS and PROFILE_SR1, then every v6_rows case wanting its ur-6 reason under sr-1 too, but NULL for an
    index reason and for ur-6's hand-list ADRs."""
    return SCREEN_KINDS + PROFILE_SR1 + [(*r[:9], None if r[9] in INDEX_REASONS or r[0] in ADR_LINES else r[9], r[9])
                                         for r in v6_rows()]


def sr1_failures(m=du):
    """sr-1's and ur-6's reasons on sr1_rows: each kind the live screens listed reads its reason under both, the
    lines on sr-1's own hand list read known under sr-1 alone and their commons stay, the lines in SR1_KEPT read
    NULL under sr-1 alone, and every other ur-6 case reads as it does under ur-6."""
    rows = sr1_rows()
    f = version_reason_failures(m, rows, (("sr-1", "SCREEN_RULES_V1", 9), ("ur-6", "UNIVERSE_RULES_V6", 10)),
                                industry=True)
    flipped = {r[0] for r in rows if r[9] is None and r[10] is not None}
    added = {r[0] for r in rows if r[9] == "known" and r[10] != "known"}
    if flipped != SR1_KEPT:
        f.append(f"sr-1 keeps {sorted(flipped)}, want {sorted(SR1_KEPT)}")
    if added != set(SCREEN_FINDS):
        f.append(f"sr-1 alone removes {sorted(added)}, want {sorted(SCREEN_FINDS)}")
    return f


def sr1_shape_failures(m=du):
    """sr-1 is ur-6's config with its own version, hand list (ur-6's less its ADR lines, then its own lines) and
    texts, and the index rule off; its CASE emits its order."""
    f, cfg, r = [], m.SCREEN_RULES_V1, m.ORDINARY_RULES_SR1
    known = m.NON_ORDINARY_KNOWN_SR1
    base = tuple(e for e in m.NON_ORDINARY_KNOWN_V6 if e[0] not in ADR_LINES)
    if known[:len(base)] != base or {e[0] for e in m.NON_ORDINARY_KNOWN_V6 if e[1] == "ADR"} != ADR_LINES:
        f.append("sr-1's hand list does not start with ur-6's less its ADR lines")
    if {s: k for s, k, _ in known[len(base):]} != SCREEN_FINDS or len(known) - len(base) != len(SCREEN_FINDS):
        f.append(f"sr-1's added lines {[e[:2] for e in known[len(base):]]}, want {SCREEN_FINDS}")
    f += hand_list_failures("sr-1", known, m.ORDINARY_KNOWN_V2)
    want = {**m.UNIVERSE_RULES_V6, "version": "sr-1", "index_rule": False, "ordinary": r, "known": known}
    if cfg != want or cfg["ordinary"] is not r or cfg["known"] is not known:
        f.append("SCREEN_RULES_V1 is not ur-6's config with sr-1's objects and the index rule off")
    if list(r["order"]) != SR1_ORDER or r["order"]["known"] != "NON_ORDINARY_KNOWN_SR1, the hand list below" or \
            {k: x for k, x in r["order"].items() if k != "known"} != \
            {k: x for k, x in m.ORDINARY_RULES_V6["order"].items() if k in SR1_ORDER and k != "known"}:
        f.append(f"sr-1's order {r['order']}")
    if r["known"] != [{"symbol": s, "kind": k, "evidence": e} for s, k, e in known] or \
            r["keep"] != m.ORDINARY_RULES_V6["keep"]:
        f.append("ORDINARY_RULES_SR1's hand or keep list is not sr-1's")
    if not all(w in r["kept"] for w in ("ADR", "trust", "LP", "REIT")) or REFS.search(json.dumps(cfg)):
        f.append("sr-1's kept text doesn't name ADRs, trusts, LPs and REITs, or its config cites an issue")
    sql = m.non_ordinary_sql("p", cfg=cfg)
    emitted = re.findall(r"THEN '([a-z_]+)'", sql)
    if emitted != SR1_ORDER or ";" in sql:
        f.append(f"sr-1 emits {emitted}, want {SR1_ORDER}, with no ';'")
    return f


# A screen's candidates and their profile rows (symbol, exchange, companyName, isin, isFund, isAdr): each symbol is
# kept or not by the filter on DAY_AFTER (the day after BCE-PY.TO's last own day) and on BCE-PY.TO's last own day
FILTER_PROFILE = [
    ("ORD", "NYSE", "Ord Corp", "US0000000001", F, F), ("ORD", "NYSE", "Ord Corp", "US0000000001", F, F),
    ("TWIN", "NASDAQ", "Twin Corp", "US0000000002", F, F), ("TWIN", "NASDAQ", "Twin Fund", "US0000000002", T, F),
    ("ORD-WT", "NYSE", "Ord Corp", None, F, F), ("ADRX", "NYSE", "Adr Holdings plc", "US0000000003", F, T),
    ("WIMI", "NASDAQ", "WiMi Hologram Cloud Inc.", "US97727P1003", F, F),
    ("CHKEL", "NASDAQ", "Chesapeake Energy Corporation", "US1651671346", F, F),
    ("BCE.TO", "TSX", "BCE Inc.", "CA05534B7604", F, F), ("BCE-PY.TO", "TSX", "BCE Inc.", "CA05534B8180", F, F),
]
FILTER_CANDIDATES = ["ORD", "TWIN", "ORD-WT", "ADRX", "WIMI", "CHKEL", "BCE.TO", "BCE-PY.TO", "NOPROF"]
BCE_END = date(2025, 9, 30)
FILTER_KEPT = {BCE_END + timedelta(days=1): ["ORD", "ADRX", "WIMI", "BCE.TO", "NOPROF"],
               BCE_END: ["ORD", "ADRX", "WIMI", "BCE.TO", "BCE-PY.TO", "NOPROF"]}


def screen_filter_failures(m=du):
    """screen_ordinary_sql(symbol, day) as a screen pastes it: a symbol leaves when any of its profile rows reads a
    sr-1 reason (TWIN's fund-flagged row though its other row is clean), or when sr-1's line ends put its last own day
    before day; a symbol with no profile row stays, an ordinary symbol with two rows stays once, and an ADR stays."""
    con = profile_v2_con([(s, ex, n, isin, None, fund, F, adr) for s, ex, n, isin, fund, adr in FILTER_PROFILE])
    con.execute("CREATE TABLE cand(symbol VARCHAR)")
    con.executemany("INSERT INTO cand VALUES (?)", [(s,) for s in FILTER_CANDIDATES])
    f = []
    for day, want in FILTER_KEPT.items():
        sql = m.screen_ordinary_sql("c.symbol", day)
        if ";" in sql:
            f.append("screen_ordinary_sql carries a ';'")
        got = [r[0] for r in con.execute(f"SELECT c.symbol FROM cand c WHERE {sql} ORDER BY c.rowid").fetchall()]
        if got != want:
            f.append(f"screen_ordinary_sql on {day} keeps {got}, want {want}")
    got = [r[0] for r in con.execute(f"SELECT c.symbol FROM cand c WHERE {m.screen_ordinary_sql('c.symbol')}"
                                     " ORDER BY c.rowid").fetchall()]
    if got != FILTER_KEPT[BCE_END + timedelta(days=1)]:      # the screens pass no day: today, after every line end
        f.append(f"screen_ordinary_sql with no day keeps {got}")
    try:      # a bare name would bind to the profile row inside the anti-join, not the screen's line
        m.screen_ordinary_sql("symbol")
        f.append("screen_ordinary_sql took a bare symbol name")
    except ValueError:
        pass
    return f


def screen_filter_mutants():
    """name: a screen_ordinary_sql that must fail screen_filter_failures."""
    real, ended = du.non_ordinary_sql, lambda day: [s for s, d, _ in du.SCREEN_RULES_V1["line_ends"] if d < str(day)]
    anti = lambda sym, cfg: (f"NOT EXISTS (SELECT 1 FROM profile _x WHERE _x.symbol = {sym}"
                             f" AND ({real('_x', cfg=cfg)}) IS NOT NULL)")
    ends = lambda sym, day: f" AND {sym} NOT IN ({du._sql_list(ended(day))})"
    return {
        "ur-6 in place of sr-1": lambda sym, day=None: anti(sym, du.UNIVERSE_RULES_V6) + ends(sym, day),
        "the line ends ignored": lambda sym, day=None: anti(sym, du.SCREEN_RULES_V1),
        "any clean profile row keeps the line": lambda sym, day=None: (
            f"EXISTS (SELECT 1 FROM profile _x WHERE _x.symbol = {sym} AND ({real('_x', cfg=du.SCREEN_RULES_V1)})"
            f" IS NULL)" + ends(sym, day)),
        "a bare symbol name taken": lambda sym, day=None: du.screen_ordinary_sql(sym if "." in sym else f"c.{sym}",
                                                                                  day),
        "no line end without a day": lambda sym, day=None: du.screen_ordinary_sql(sym, day or date(2000, 1, 1)),
    }


TRADED_DAY = date(2026, 3, 16)
# symbol: (its stock_eod bars as (days before TRADED_DAY, adjClose, volume), kept)
TRADED_CASES = {
    "ONDAY": ([(0, 10.0, 100.0)], True),
    "EDGE": ([(13, 10.0, 100.0)], True),
    "MIXED": ([(20, 10.0, 100.0), (3, 10.0, 0.0), (5, 10.0, 50.0)], True),
    "PAST": ([(14, 10.0, 100.0)], False),
    "AFTER": ([(-1, 10.0, 100.0)], False),
    "ZERO": ([(2, 10.0, 0.0)], False),
    "NOPX": ([(2, 0.0, 100.0)], False),
    "NULLV": ([(2, 10.0, None)], False),
    "NULLP": ([(2, None, 100.0)], False),
    "NONE": ([], False),
}
TRADED_NOW = {"RECENT": 2, "STALE": 30}     # days before UTC today of each line's one traded bar


def traded_con(today):
    """cand (TRADED_CASES' symbols and TRADED_NOW's) and a stock_eod with a text date, as the warehouse holds it."""
    con = duckdb.connect()
    con.execute("CREATE TABLE stock_eod(symbol VARCHAR, date VARCHAR, adjClose DOUBLE, volume DOUBLE)")
    rows = [(s, str(TRADED_DAY - timedelta(days=back)), px, vol)
            for s, (bars, _) in TRADED_CASES.items() for back, px, vol in bars]
    rows += [(s, str(today - timedelta(days=back)), 10.0, 100.0) for s, back in TRADED_NOW.items()]
    con.executemany("INSERT INTO stock_eod VALUES (?, ?, ?, ?)", rows)
    con.execute("CREATE TABLE cand(symbol VARCHAR)")
    con.executemany("INSERT INTO cand VALUES (?)", [(s,) for s in [*TRADED_CASES, *TRADED_NOW]])
    return con


def screen_traded_failures(m=du):
    """screen_traded_sql(symbol, day) as a screen pastes it: a line stays with a bar of volume and adjClose above zero
    on the 14 days to day, day and the 13th day before it in; UTC today with no day; a bare or _td. symbol refused."""
    con, f = traded_con(datetime.now(timezone.utc).date()), []
    if m.SCREEN_TRADED_DAYS != 14:
        f.append(f"SCREEN_TRADED_DAYS is {m.SCREEN_TRADED_DAYS}, want 14")
    sql = m.screen_traded_sql("c.symbol", TRADED_DAY)
    if ";" in sql:
        f.append("screen_traded_sql carries a ';'")
    got = [r[0] for r in con.execute(f"SELECT c.symbol FROM cand c WHERE {sql} ORDER BY c.rowid").fetchall()]
    want = [s for s, (_, kept) in TRADED_CASES.items() if kept]
    if got != want:
        f.append(f"screen_traded_sql on {TRADED_DAY} keeps {got}, want {want}")
    got = [r[0] for r in con.execute(f"SELECT c.symbol FROM cand c WHERE {m.screen_traded_sql('c.symbol')}"
                                     " ORDER BY c.rowid").fetchall()]
    if got != ["RECENT"]:
        f.append(f"screen_traded_sql with no day keeps {got}, want ['RECENT']")
    for bad in ("symbol", "_td.symbol", "_TD.symbol"):   # a bare name, or the subquery's own alias in any case, binds inside it
        try:
            m.screen_traded_sql(bad)
            f.append(f"screen_traded_sql took {bad!r}")
        except ValueError:
            pass
    return f


def screen_traded_mutants():
    """name: a screen_traded_sql that must fail screen_traded_failures, each made from the real one's text."""
    real = du.screen_traded_sql

    def edit(fn):
        def sql(sym, day=None):
            return fn(real(sym, day), day or datetime.now(timezone.utc).date())
        return sql
    since = lambda d: f"'{d - timedelta(days=13)}'"
    return {
        "a 15-day window": edit(lambda s, d: s.replace(since(d), f"'{d - timedelta(days=14)}'")),
        "the lower bound exclusive": edit(lambda s, d: s.replace(f">= {since(d)}", f"> {since(d)}")),
        "no upper bound": edit(lambda s, d: s.replace(f"_td.date <= '{d}'", "TRUE")),
        "volume not tested": edit(lambda s, d: s.replace("_td.volume > 0", "TRUE")),
        "adjClose not tested": edit(lambda s, d: s.replace("_td.adjClose > 0", "TRUE")),
        "the symbol not linked": lambda sym, day=None: real(sym, day).replace(f"_td.symbol = {sym}", "TRUE"),
        "a bare symbol taken": lambda sym, day=None: real(sym if "." in sym else f"c.{sym}", day),
        "an _td. symbol taken": lambda sym, day=None: real(sym.replace("_td.", "c."), day),
        "an _TD. symbol taken": lambda sym, day=None: real(sym.replace("_TD.", "c."), day).replace("c.", "_TD.", 1)
        if sym.startswith("_TD.") else real(sym, day),
        "an old day by default": lambda sym, day=None: real(sym, day or TRADED_DAY),
    }


def sr1_mutants():
    """name: (data_utils with sr-1 or the index flag changed, the checks each of which must fail)."""
    cfg, real = du.SCREEN_RULES_V1, du.non_ordinary_sql

    def index_rule(on):
        """non_ordinary_sql with every cfg's index rule set to `on`."""
        return lambda p="p", profile="profile", known=None, cfg=None: real(
            p, profile, known, dict(cfg or du.UNIVERSE_RULES_V1, index_rule=on))
    with_known = lambda known: du_with(NON_ORDINARY_KNOWN_SR1=known, SCREEN_RULES_V1=dict(cfg, known=known))
    return {
        "the index rule on in sr-1": (du_with(SCREEN_RULES_V1=dict(cfg, index_rule=True)),
                                      (sr1_failures, sr1_shape_failures)),
        "the index flag ignored": (du_with(non_ordinary_sql=index_rule(True)), (sr1_failures,)),
        "the index rule off in every version": (du_with(non_ordinary_sql=index_rule(False)), (v6_failures,)),
        "the ADR lines kept on sr-1's hand list": (with_known(du.NON_ORDINARY_KNOWN_V6), (sr1_failures,)),
        "sr-1 on ur-5's hand list": (with_known(tuple(e for e in du.NON_ORDINARY_KNOWN_V5 if e[0] not in ADR_LINES)),
                                     (sr1_failures, sr1_shape_failures)),
        "a live find dropped": (with_known(without("HBANL")(du.NON_ORDINARY_KNOWN_SR1)),
                                (sr1_failures, sr1_shape_failures)),
        "the common listed for its preferred": (with_known(listed_for("AGNCL", "AGNC")(du.NON_ORDINARY_KNOWN_SR1)),
                                                (sr1_failures,)),
        "a documented line dropped": (with_known(without("KTH")(du.NON_ORDINARY_KNOWN_SR1)),
                                      (sr1_failures, sr1_shape_failures)),
        "a documented line ur-6 removes dropped": (with_known(without("NSS")(du.NON_ORDINARY_KNOWN_SR1)),
                                                   (sr1_failures, sr1_shape_failures)),
        "the common listed beside its notes": (with_known(du.NON_ORDINARY_KNOWN_SR1 + (("NS", "notes", "x"),)),
                                               (sr1_failures, sr1_shape_failures)),
        "a documented line's kind changed": (with_known(tuple((s, "notes" if s == "FITBI" else k, e)
                                                              for s, k, e in du.NON_ORDINARY_KNOWN_SR1)),
                                             (sr1_shape_failures,)),
        **{f"screen_ordinary_sql: {k}": (du_with(screen_ordinary_sql=fn), (screen_filter_failures,))
           for k, fn in screen_filter_mutants().items()},
        **{f"screen_traded_sql: {k}": (du_with(screen_traded_sql=fn), (screen_traded_failures,))
           for k, fn in screen_traded_mutants().items()},
        "a 15-day traded window": (du_with(SCREEN_TRADED_DAYS=15), (screen_traded_failures,)),
    }


def main():
    ran = []

    def expect(name, failures):
        check(failures == [], f"{name}: {failures}")
        ran.append(name)

    def expect_fail(name, failures):
        check(failures != [], f"must-fail mutant passed: {name}")
        ran.append(f"mutant {name}")

    expect("ordinary shares: every reason, every kept look-alike", ordinary_failures())
    for label, m in ordinary_mutants().items():
        expect_fail(f"ordinary shares, {label}", ordinary_failures(m))
    expect("yield rule: ceiling, cross-currency agreement, sub-units, bounds, missing data", yield_failures())
    for label, m in yield_mutants().items():
        check(m("v", "p", "c", "t", "r") != du.yield_rule_sql("v", "p", "c", "t", "r"),
              f"yield mutant {label} changed nothing")
        expect_fail(f"yield rule, {label}", yield_failures(m))
    expect("CIK report: kept US lines only", cik_failures())
    expect_fail("CIK report, removed lines counted", cik_failures(
        lambda rows: du.cik_shared([dict(r, non_ordinary=None) for r in rows])))
    check(len({s for s, _, _ in du.NON_ORDINARY_KNOWN}) == len(du.NON_ORDINARY_KNOWN), "hand list has no repeats")
    check(all(k and e for _, k, e in du.NON_ORDINARY_KNOWN), "every hand-list line has a kind and evidence")
    ran.append("hand list shape")
    with tempfile.TemporaryDirectory() as tmp:
        frozen = load_base(tmp, FROZEN)[0]
    expect(f"ur-1 frozen at {FROZEN}: SQL text, every committed rules block, the block JSON", freeze_failures(frozen))
    expect_fail("ur-1 freeze, one more hand-list line", freeze_failures(frozen, freeze_mutant()))
    expect("ur-2: keep list, hand list, Brazil classes, US ADRs, US trusts and LPs, ser at a name's end;"
           " ur-1 unchanged on the same rows", v2_failures())
    for label, m in v2_mutants().items():
        check(m("p") != v2_sql("p"), f"ur-2 mutant {label} changed nothing")
        expect_fail(f"ur-2, {label}", v2_failures(m))
    expect("ur-2 on the ur-1 cases, pasted as a filter too", ordinary_failures(v2_sql))
    expect("each CASE emits its rules' reasons in order; ur-2's keep list first", reason_failures())
    expect("ur-2 hand list, keep list, rules text and config", v2_shape_failures())
    expect("ur-2 class twins: keyed to the ordinary line, the rest untouched, stand-ins by date", class_twin_failures())
    expect("ur-2 line_starts: out before the first own day, listed on its leg only", line_start_failures())
    for label, cls in line_start_mutants().items():
        expect_fail(f"ur-2 line_starts, {label}", line_start_failures(cls))
    for version, (v, at, topic) in FROZEN_UR.items():
        with tempfile.TemporaryDirectory() as tmp:
            frozen = load_base(tmp, at)[0]
        docs = committed_docs(topic)
        expect(f"{version} frozen at {at}: config JSON, SQL text, an exercised block, every committed {topic}"
               " rules block", ur_freeze_failures(frozen, version, docs))
        for label, m in ur_freeze_mutants(v).items():
            expect_fail(f"{version} freeze, {label}", ur_freeze_failures(frozen, version, docs, m))
        for label, tampered in ur_file_tampers(docs).items():
            expect_fail(f"{version} freeze, {label}", ur_freeze_failures(frozen, version, tampered))
    expect("ur-3: the added lines known, the lines beside them kept, ur-2's reasons on ur-2's rows; ur-1 and ur-2"
           " unchanged on the same rows", v3_failures())
    expect("ur-3 on the ur-1 cases, pasted as a filter too", ordinary_failures(v3_sql))
    expect("ur-3 hand list, keep list, rules text and config", v3_shape_failures())
    expect("ur-3 line_starts: each out before its first own day, ur-2's leg unchanged", v3_line_start_failures())
    expect("ur-3 line_ends: each out after its last own day, listed on its leg only; none in ur-2 or ur-1",
           v3_line_end_failures())
    for label, cls in line_end_mutants().items():
        expect_fail(f"ur-3 line_ends, {label}", v3_line_end_failures(rules=cls))
    for label, (m, checks) in v3_mutants().items():
        for fn in checks:
            expect_fail(f"ur-3 {fn.__name__}, {label}", fn(m))
    expect("ur-4: the added lines known, J-REITs out of JPX books, JPX's other lines and REITs elsewhere kept; ur-3"
           " unchanged on the same rows", v4_failures())
    expect("ur-4 on the ur-1 cases, pasted as a filter too", ordinary_failures(v4_sql))
    expect("ur-4 hand list, keep list, order, config and empty block", v4_shape_failures())
    expect("ur-4 texts: the Nikkei 225, REITs outside Japan, share classes, de-SPAC starts, the lookback clip, a line"
           " end on another instrument's bars", v4_text_failures())
    expect("ur-4 line_starts and lookback_clip: each out before its first own day, the clip lines listed on their leg"
           " only", v4_line_start_failures())
    expect("ur-4 line_ends: BCE-PY.TO through the keep list, the CASE and the screen filter, out from 2025-10-01",
           v4_line_end_failures())
    for label, (m, checks) in v4_mutants().items():
        for fn in checks:
            expect_fail(f"ur-4 {fn.__name__}, {label}", fn(m))
    for label, (cls, fn) in v4_rules_mutants().items():
        expect_fail(f"ur-4 {fn.__name__}, {label}", fn(rules=cls))
    for label, cls in line_start_mutants().items():
        expect_fail(f"ur-4 line_starts, {label}", v4_line_start_failures(rules=cls))
    for label, cls in line_end_mutants().items():
        expect_fail(f"ur-4 line_ends, {label}", v4_line_end_failures(rules=cls))
    expect("ur-5: HFC, MLHR, OBDE, MFIC, BD15.L, PDPA, ASIZ.L, the three ASX capital notes and the fifteen US notes "
           "lines known, DINO, MLKN, TATE.L, PRU, WAL and WBC.AX kept, every ur-4 case unchanged", v5_failures())
    expect("ur-5 on the ur-1 cases, pasted as a filter too",
           ordinary_failures(lambda p="p", profile="profile", **kw: du.non_ordinary_sql(
               p, profile, cfg=du.UNIVERSE_RULES_V5, **kw)))
    expect("ur-5 hand list, texts, order, config and empty block", v5_shape_failures())
    for label, (m, checks) in v5_mutants().items():
        for fn in checks:
            expect_fail(f"ur-5 {fn.__name__}, {label}", fn(m))
    expect("ur-6: the par scan's 26 lines and the CIK scan's 17 known, the ordinary lines on their CIKs and PLGO kept, "
           "every ur-5 case unchanged", v6_failures())
    expect("ur-6 on the ur-1 cases, pasted as a filter too",
           ordinary_failures(lambda p="p", profile="profile", **kw: du.non_ordinary_sql(
               p, profile, cfg=du.UNIVERSE_RULES_V6, **kw)))
    expect("ur-6 hand list, texts, order, config and empty block", v6_shape_failures())
    for label, (m, checks) in v6_mutants().items():
        for fn in checks:
            expect_fail(f"ur-6 {fn.__name__}, {label}", fn(m))
    expect("sr-1: the live screens' kinds out, ADRs, US trusts and LPs, J-REITs and ur-6's hand-list ADRs kept, "
           "every other ur-6 case unchanged", sr1_failures())
    expect("sr-1 config, hand list, texts and order", sr1_shape_failures())
    expect("screen_ordinary_sql: any flagged profile row out, sr-1's line ends by day, ADRs and lines with no profile"
           " row kept", screen_filter_failures())
    expect("screen_traded_sql: a bar of volume and adjClose above zero on the 14 days to the day, UTC today by"
           " default, a bare or _td. symbol refused", screen_traded_failures())
    for label, (m, checks) in sr1_mutants().items():
        for fn in checks:
            expect_fail(f"sr-1 {fn.__name__}, {label}", fn(m))
    expect("without_lines_sql: unchanged with no line out, the listed lines dropped", without_lines_failures())
    expect_fail("without_lines_sql, nothing dropped", without_lines_failures(lambda sql, lines: sql))
    expect("RowGuard: counts by reason, a date replaced, block keys and order", row_guard_failures())
    for label, cls in row_guard_mutants().items():
        expect_fail(f"RowGuard, {label}", row_guard_failures(cls))
    expect("guarded_sql: the candidates a guard pairs or leaves unranked", guarded_failures())
    expect_fail("guarded_sql, the rule ignored", guarded_failures(lambda col, sql, rule="IS NULL":
                                                                   f"SELECT * FROM ({sql}) _g WHERE _g.{col} IS NULL"))
    expect("one copy: both topics' line filter, universe fetch and _paired, and asset growth's PriorYearGuard, are "
           "data_utils'", one_copy_failures())
    print("\n".join(f"ok {r}" for r in ran))
    print(f"test_universe_rules: PASS ({len(ran)} checks)")


if __name__ == "__main__":
    main()
