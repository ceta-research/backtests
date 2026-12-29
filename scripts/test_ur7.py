#!/usr/bin/env python3
"""Offline tests for the universe rules ur-7 (UNIVERSE_RULES_V7), on test_universe_rules.py's helpers.

ur-7 is ur-6 with a KOSDAQ listing rule (kosdaq_line: a KSC line that no longer trades and whose code has a KOSDAQ
line, trading or not), 22 more hand-list lines (BNY, and those in PLAIN_NAMED, each beside its issuer's common where
ur-7 keeps that), the six companies that moved to KOSPI on the keep list, BCE-PY.TO off it and off the line ends
(BCE.TO holds BCE's history now), six line starts, two line ends, four lookback clips and its own line-end text.
PROFILE_V7 holds rows for each reason and for the lines beside them that stay: companies that moved to KOSPI, still
trading or stopped, a line with its flag missing, a code on a third exchange. A name rule (us_note_name) removes US
notes whose name says NT, abbreviates or misspells debentures or ends in a coupon: NOTES_V7 holds real and made-up
names it reads and names it must leave alone, and the hand-list lines in BY_NAME read it with no hand list. sr-1's
finds join the hand list, on test_universe_rules.py's rows. ur-1 to ur-6 and sr-1 are compared with data_utils.py at
BASE, the commit ur-7 was added on: their configs and their SQL text. Each check also runs on mutants and has to fail.

Usage: python scripts/test_ur7.py
"""
import json
import os
import re
import sys
import tempfile
from datetime import date, timedelta

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)
import duckdb

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "scripts")]
import data_utils as du   # noqa: E402
from bulk_rows import insert_rows   # noqa: E402
from test_data_checks import load_base   # noqa: E402
from test_universe_rules import (PROFILE_SR1, REFS, SCREEN_FINDS, added_mutants, check, du_with,   # noqa: E402
                                 hand_list_failures, leg_row, line_end_mutants, line_start_mutants, listed_for, without)

BASE = "87508d6"   # the commit ur-7 was added on
# notes, units and a preferred under the issuer's plain name, each with its kind and its issuer's common, which stays
# (None where another ur-7 rule removes the issuer's main line: an ADR, a partnership or a fund)
PLAIN_NAMED = {"METCI": ("notes", "METC"), "NSLRL": ("notes", "NSLR"), "OXSQG": ("notes", "OXSQ"),
               "OXSQH": ("notes", "OXSQ"), "TPGXL": ("notes", "TPG"), "TRNI": ("notes", "TRIN"),
               "BOKFL": ("notes", "BOKF"), "CPTAG": ("notes", "LRFC"), "CPTAL": ("notes", "LRFC"),
               "ELAT": ("units", "ELAN"), "GFZ": ("debentures", "AFG"), "NMFCL": ("notes", "NMFC"),
               "RILYH": ("notes", "RILY"), "TCBIL": ("notes", "TCBI"), "TPVY": ("notes", "TPVG"),
               "PFXNL": ("notes", "PFX"), "AEFC": ("notes", None), "BEPJ": ("notes", None),
               "BIPI": ("notes", None), "BIPJ": ("notes", None), "SPME": ("preferred", None)}
# those lines and commons that no longer trade
STOPPED = {"BOKFL", "CPTAG", "CPTAL", "LRFC", "ELAT", "GFZ", "NMFCL", "RILYH", "TCBIL", "TCBI", "TPVY",
           "PFXNL"}
NEW_KNOWN = {**{s: kind for s, (kind, _) in PLAIN_NAMED.items()}, "BNY": "reused ticker", **SCREEN_FINDS}
# hand-list lines the name rule removes with no hand list: ur-6's and sr-1's
BY_NAME = ("AJXA", "CTBB", "GBLIL", "GMTA", "INBKL", "MHLA", "PRH", "UZA", "UZC", "AOMN", "TCPA", "ENBA", "WALA",
           "KKRS", "HGH", "ZIONL", "FGSN", "TANNL")
MOVED = ("022100.KS", "030190.KS", "034230.KS", "066970.KS", "090460.KS", "108320.KS")   # to KOSPI
NEW_KEEP = (*MOVED, "PFBC")
NEW_STARTS = {"1186.HK": "2008-03-13", "3636.HK": "2026-01-09", "MIND.L": "2018-06-28", "B": "2024-03-15",
              "TEN": "2024-07-01", "GOLD": "2025-12-08"}
NEW_ENDS = {"PARA": "2025-08-08", "SUPN": "2026-02-25"}
NEW_CLIPS = ("1186.HK", "3636.HK", "MIND.L", "GOLD")
T, F, N = True, False, None
# symbol, exchange, companyName, isActivelyTrading, then the ur-7 and ur-6 reasons wanted
PROFILE_V7 = [
    # a KOSDAQ company's stopped .KS line beside its trading .KQ line
    ("035760.KS", "KSC", "CJ ENM Co., Ltd.", F, "kosdaq_line", None),
    ("035760.KQ", "KOE", "CJ ENM Co., Ltd.", T, None, None),
    # the same with a letter in the code
    ("0126Z0.KS", "KSC", "Letter Code Co.", F, "kosdaq_line", None),
    ("0126Z0.KQ", "KOE", "Letter Code Co.", T, None, None),
    # a preferred's code reads korean_preferred first
    ("035765.KS", "KSC", "CJ ENM Co., Ltd.", F, "korean_preferred", "korean_preferred"),
    ("035765.KQ", "KOE", "CJ ENM Co., Ltd.", T, None, None),
    # a name term reads after the listing rule
    ("111110.KS", "KSC", "Example Co. Preferred Stock", F, "kosdaq_line", "name_term"),
    ("111110.KQ", "KOE", "Example Co.", T, None, None),
    # moved to KOSPI: the KSC line trades and the old KOSDAQ line doesn't
    ("121210.KS", "KSC", "Later Move Co.", T, None, None),
    ("121210.KQ", "KOE", "Later Move Co.", F, None, None),
    # the listed moves stay after their KSC lines stop too
    *((code, "KSC", "Moved Co.", F, None, None) for code in MOVED),
    *((code[:6] + ".KQ", "KOE", "Moved Co.", F, None, None) for code in MOVED),
    # both trade
    ("222220.KS", "KSC", "Both Trade Co.", T, None, None),
    ("222220.KQ", "KOE", "Both Trade Co.", T, None, None),
    # neither trades: a KOSDAQ company that has delisted since
    ("333330.KS", "KSC", "Neither Trades Co.", F, "kosdaq_line", None),
    ("333330.KQ", "KOE", "Neither Trades Co.", F, None, None),
    # a flag missing on either side
    ("444440.KS", "KSC", "Flag Missing Co.", N, None, None),
    ("444440.KQ", "KOE", "Flag Missing Co.", T, None, None),
    ("555550.KS", "KSC", "Other Flag Missing Co.", F, "kosdaq_line", None),
    ("555550.KQ", "KOE", "Other Flag Missing Co.", N, None, None),
    # a delisted KOSPI company with no KOSDAQ line
    ("666660.KS", "KSC", "Delisted Co.", F, None, None),
    # the .KQ code on an exchange that isn't KOSDAQ, and a KOSDAQ row whose symbol isn't the code and .KQ
    ("777770.KS", "KSC", "Third Exchange Co.", F, None, None),
    ("777770.KQ", "OTC", "Third Exchange Co.", T, None, None),
    ("888880.KS", "KSC", "Suffix Co.", F, None, None),
    ("888880-R.KQ", "KOE", "Suffix Co.", T, None, None),
    # the .KS code on an exchange that isn't KOSPI
    ("999990.KS", "OTC", "Not On KSC Co.", F, None, None),
    ("999990.KQ", "KOE", "Not On KSC Co.", T, None, None),
    # the hand list's lines, each beside the line that carries its company
    ("029960.KS", "KSC", "Komelon Corp", F, "known", "known"),
    ("BNY", "NYSE", "Bank of New York Mellon Corp", T, "known", None),
    ("BK", "NYSE", "The Bank of New York Mellon Corporation", T, None, None),
    # BCE: the preferred's line leaves the keep list, and a keep-list line whose name reads like a bond's stays
    ("BCE-PY.TO", "TSX", "BCE Inc.", T, "canadian_preferred", None),
    ("BCE-PA.TO", "TSX", "BCE Inc.", T, "canadian_preferred", "canadian_preferred"),
    ("BCE.TO", "TSX", "BCE Inc.", T, None, None),
    ("1414.T", "JPX", "SHO-BOND Holdings Co.,Ltd.", T, None, None),
]
# symbol, exchange, companyName, industry, then the ur-7 and ur-6 reasons wanted
NOTE, KNOWN = "us_note_name", "known"
NOTES_V7 = [
    # ur-6's hand-list lines the name rule removes with no hand list
    ("AJXA", "NYSE", "Great Ajax Corp. 7.25 CV SR NT 24", "REIT - Industrial", KNOWN, KNOWN),
    ("CTBB", "NYSE", "Qwest Corp. NT", "Telecommunications Services", KNOWN, KNOWN),
    ("GBLIL", "NASDAQ", "Global Indemnity Limited SUB NT 47", "Insurance - Property & Casualty", KNOWN, KNOWN),
    ("GMTA", "NYSE", "GATX Corporation SR NT 2066", "Rental & Leasing Services", KNOWN, KNOWN),
    ("INBKL", "NASDAQ", "First Internet Bancorp SB NT FXD FLG MA", "Banks - Regional", KNOWN, KNOWN),
    ("MHLA", "NYSE", "Maiden Holdings, Ltd. 6.625 NT 2046", "Insurance - Reinsurance", KNOWN, KNOWN),
    ("PRH", "NYSE", "Prudential Financial, Inc. 5.95", "Insurance - Life", KNOWN, KNOWN),
    ("UZA", "NYSE", "United States Cellular Corporation CALL SR NT 60", "Telecommunications Services", KNOWN, KNOWN),
    ("UZC", "NYSE", "United States Cellular Corporation SR NT 64", "Telecommunications Services", KNOWN, KNOWN),
    ("AOMN", "NYSE", "Angel Oak Mortgage REIT, Inc. 9", "REIT - Mortgage", KNOWN, KNOWN),
    ("TCPA", "NYSE", "TransCanada PipeLines Limited 6", "Oil & Gas Midstream", KNOWN, KNOWN),
    ("ENBA", "NYSE", "Enbridge Inc. 6.375 SNT18 B 78", "Oil & Gas Midstream", KNOWN, KNOWN),
    ("WALA", "NYSE", "Western Alliance Bancorporation SUB DEBENTURS 56", "Asset Management", KNOWN, KNOWN),
    ("KKRS", "NYSE", "KKR Group Finance Co. IX LLC 4.", "Asset Management", KNOWN, KNOWN),
    ("HGH", "NYSE", "The Hartford Financial Services Group, Inc. DEB FIX/FLT 42", "Insurance - Diversified",
     KNOWN, KNOWN),
    # ur-7's plain-named notes and units, which no name rule reads, each beside its issuer's common
    ("METCI", "NASDAQ", "Ramaco Resources, Inc.", "Coal", KNOWN, None),
    ("METC", "NASDAQ", "Ramaco Resources, Inc.", "Coal", None, None),
    ("NSLRL", "NASDAQ", "Neostellar Capital Corp.", "Asset Management", KNOWN, None),
    ("NSLR", "NASDAQ", "Neostellar Capital Corp.", "Asset Management", None, None),
    ("OXSQG", "NASDAQ", "Oxford Square Capital Corp.", "Asset Management", KNOWN, None),
    ("OXSQH", "NASDAQ", "Oxford Square Capital Corp.", "Asset Management", KNOWN, None),
    ("OXSQ", "NASDAQ", "Oxford Square Capital Corp.", "Asset Management", None, None),
    ("TPGXL", "NASDAQ", "TPG Inc.", "Asset Management", KNOWN, None),
    ("TPG", "NASDAQ", "TPG Inc.", "Asset Management", None, None),
    ("TRNI", "NYSE", "Trinity Capital Inc.", "Financial - Credit Services", KNOWN, None),
    ("TRIN", "NYSE", "Trinity Capital Inc.", "Asset Management", None, None),
    ("BOKFL", "NASDAQ", "BOK Financial Corporation", "Banks - Regional", KNOWN, None),
    ("BOKF", "NASDAQ", "BOK Financial Corporation", "Banks - Regional", None, None),
    ("CPTAG", "NASDAQ", "Capitala Finance Corp.", "Asset Management", KNOWN, None),
    ("CPTAL", "NASDAQ", "Capitala Finance Corp.", "Asset Management", KNOWN, None),
    ("LRFC", "NASDAQ", "Logan Ridge Finance Corporation", "Asset Management", None, None),
    ("ELAT", "NYSE", "Elanco Animal Health Inc", "Drug Manufacturers - Specialty & Generic", KNOWN, None),
    ("ELAN", "NYSE", "Elanco Animal Health Incorporated", "Drug Manufacturers - Specialty & Generic", None, None),
    ("GFZ", "NYSE", "American Financial Group", "Insurance - Property & Casualty", KNOWN, None),
    ("AFG", "NYSE", "American Financial Group, Inc.", "Insurance - Property & Casualty", None, None),
    ("NMFCL", "NASDAQ", "New Mountain Finance Corporation", "Asset Management", KNOWN, None),
    ("NMFC", "NASDAQ", "New Mountain Finance Corporation", "Asset Management", None, None),
    ("RILYH", "NASDAQ", "B. Riley Financial, Inc.", "Financial - Conglomerates", KNOWN, None),
    ("RILY", "NASDAQ", "BRC Group Holdings, Inc.", "Financial - Conglomerates", None, None),
    ("TCBIL", "NASDAQ", "Texas Capital Bancshares, Inc.", "Banks - Regional", KNOWN, None),
    ("TCBI", "NASDAQ", "Texas Capital Bancshares, Inc.", "Banks - Regional", None, None),
    ("TPVY", "NYSE", "TriplePoint Venture Growth BDC Corp.", "Asset Management", KNOWN, None),
    ("TPVG", "NYSE", "TriplePoint Venture Growth BDC Corp.", "Asset Management", None, None),
    ("PFXNL", "NASDAQ", "PhenixFIN Corporation", "Asset Management", KNOWN, None),
    ("PFX", "NASDAQ", "PhenixFIN Corporation", "Asset Management", None, None),
    ("AEFC", "NYSE", "Aegon Funding Company LLC", "Insurance - Diversified", KNOWN, None),
    ("BEPJ", "NYSE", "Brookfield BRP Holdings (Canada", "Renewable Utilities", KNOWN, None),
    ("BIPI", "NYSE", "BIP Bermuda Holdings I Limited", "Specialty Business Services", KNOWN, None),
    ("BIPJ", "NYSE", "Brookfield Infrastructure Finance ULC", "Diversified Utilities", KNOWN, None),
    ("SPME", "NYSE", "Sound Point Meridian Capital, Inc.", "Asset Management", KNOWN, None),
    # notes on no version's hand list
    ("PBB", "NYSE", "Prospect Capital Corporation NT 061524", "Asset Management", NOTE, None),
    ("PBC", "NYSE", "Prospect Capital Corporation 6.", "Asset Management", NOTE, None),
    ("SAB", "NYSE", "Saratoga Investment Corp. NT 23", "Asset Management", NOTE, None),
    ("ZBK", "NYSE", "Zions Bancorporation SUB NT FX/FLT 28", "Asset Management", NOTE, None),
    ("CRBD", "NYSE", "Corebridge Financial Inc. 6.375", "Asset Management", NOTE, None),
    ("RILYI", "NASDAQ", "B. Riley Financial, Inc. - 6.87", "Financial - Conglomerates", NOTE, None),
    ("GECCH", "NASDAQ", "Great Elm Capital Corp. - 8.125", "Asset Management", NOTE, None),
    ("CNFRL", "NASDAQ", "Conifer Holdings, Inc. - Senior", "Insurance - Property & Casualty", NOTE, None),
    ("RWAYL", "NASDAQ", "Runway Growth Finance Corp. - 7", "Financial - Credit Services", NOTE, None),
    # made-up notes: a lower-case name, the plurals, a blank-check company's, a two-digit coupon, a lone 4, no
    # industry, the third exchange
    ("XLOW", "NYSE", "Example Capital Corp. sr nt 30", "Asset Management", NOTE, None),
    ("XNTS", "NYSE", "Example Capital Corp. SR NTS 42", "Asset Management", NOTE, None),
    ("XDEBS", "NYSE", "Example Capital Corp. DEBS 42", "Asset Management", NOTE, None),
    ("XSHELLNT", "NYSE", "Example Acquisition Corp. SR NT 30", "Shell Companies", NOTE, None),
    ("XTEN", "NYSE", "Example Capital Corp. 10.25", "Asset Management", NOTE, None),
    ("XFOUR", "NYSE", "Example Capital Corp. 4", "Asset Management", NOTE, None),
    ("XNOIND", "NYSE", "Example Capital Corp. 5.5", None, NOTE, None),
    ("XAMEX", "AMEX", "Example Capital Corp. 5.5", "Asset Management", NOTE, None),
    # a blank after the name
    ("XPADC", "NYSE", "Example Capital Corp. 5.5 ", "Asset Management", NOTE, None),
    ("XPADS", "NYSE", "Example Capital Corp. - Senior ", "Asset Management", NOTE, None),
    # an older name term reads first
    ("ARGD", "NYSE", "Argo Group US, Inc. 6.5% SR NTS 42", "Insurance - Property & Casualty", "name_term",
     "name_term"),
    # a keep-list line stays whatever its name says
    ("PFBC", "NASDAQ", "Preferred Bank", "Banks - Regional", None, "name_term"),
    ("SALE", "NASDAQ", "RetailMeNot, Inc. 5.5", "Internet Content & Information", None, None),
    # US ordinary shares: numbers that aren't coupons, NT inside or at the start of a name, Senior in one
    ("PSX", "NYSE", "Phillips 66", "Oil & Gas Refining & Marketing", None, None),
    ("AOMR", "NYSE", "Angel Oak Mortgage, Inc.", "REIT - Mortgage", None, None),
    ("BKD", "NYSE", "Brookdale Senior Living Inc.", "Medical - Care Facilities", None, None),
    ("XSENIOR", "NYSE", "Example Homes - Senior Living Inc.", "Medical - Care Facilities", None, None),
    ("XENDSR", "NYSE", "Example Living Senior", "Medical - Care Facilities", None, None),
    ("XDEBT", "NYSE", "Debt Example Resolve Inc.", "Financial - Credit Services", None, None),
    ("XDEBTIN", "NYSE", "Example Debt Solutions Inc.", "Financial - Credit Services", None, None),
    ("XDEBLEAD", "NYSE", "DEB Example Corp.", "Specialty Retail", None, None),
    ("NTLS", "NASDAQ", "NTELOS Holdings Corp.", "Telecommunications Services", None, None),
    ("JONE", "NASDAQ", "Jones Ventures Intl Acquisition1", "Financial - Conglomerates", None, None),
    ("KRSP", "NYSE", "Rice Acquisition Corporation 3", "Shell Companies", None, None),
    ("XSHELL", "NYSE", "Example Acquisition Corp. 7", "Shell Companies", None, None),
    ("XSHELLD", "NYSE", "Example Acquisition 2.0", "Shell Companies", None, None),
    ("XTHREE", "NYSE", "Example Media 3", "Entertainment", None, None),
    ("XMID", "NYSE", "Example 4.0 Systems Inc.", "Software - Application", None, None),
    ("XRADIO", "NYSE", "Example Radio 101.5", "Broadcasting", None, None),
    ("XWEB", "NYSE", "Example Web2.0", "Software - Application", None, None),
    ("XLEAD", "NYSE", "NT Example Corp.", "Biotechnology", None, None),
    ("XPADL", "NYSE", " NT Example Corp.", "Biotechnology", None, None),
    ("XWORD", "NYSE", "Example Ntelos Corp.", "Telecommunications Services", None, None),
    ("XNONAME", "NYSE", None, None, None, None),
    # outside the US the rule reads nothing
    ("1011.HK", "HKSE", "China NT Pharma Group Company Limited", "Biotechnology", None, None),
    ("MLCNT.PA", "PAR", "Consort NT S.A.", "Information Technology Services", None, None),
    ("APTK.ME", "MCX", "Public Joint-Stock Company Pharmacy Chain 36.6", "Medical - Pharmaceuticals", None, None),
]


# every row as symbol, exchange, companyName, isActivelyTrading, industry, isAdr, ur-7 reason, ur-6 reason
ROWS = [(*r[:4], None, F, *r[4:]) for r in PROFILE_V7] + \
       [(*r[:3], r[0] not in STOPPED, r[3], F, *r[4:]) for r in NOTES_V7] + \
       [(*r[:3], T, r[8], r[7], KNOWN if r[0] in SCREEN_FINDS else r[10], r[10]) for r in PROFILE_SR1]


def profile_con():
    con = duckdb.connect()
    con.execute("CREATE TABLE profile(symbol VARCHAR, exchange VARCHAR, companyName VARCHAR, isin VARCHAR, cik VARCHAR,"
                " isFund BOOLEAN, isEtf BOOLEAN, isAdr BOOLEAN, industry VARCHAR, isActivelyTrading BOOLEAN)")
    insert_rows(con, "profile", [(*r[:3], None, None, F, F, r[5], r[4], r[3]) for r in ROWS])
    return con


def reason_failures(m=du, edit=lambda sql: sql):
    """ur-7's and ur-6's reasons on ROWS, ur-7's SQL passed through edit; and ur-7's pasted as a filter on a
    table under another name."""
    con, f = profile_con(), []
    for label, name, col in (("ur-7", "UNIVERSE_RULES_V7", 6), ("ur-6", "UNIVERSE_RULES_V6", 7)):
        sql = m.non_ordinary_sql("p", cfg=getattr(m, name))
        sql = edit(sql) if label == "ur-7" else sql
        if ";" in sql or "\x08" in sql:
            f.append(f"{label} SQL carries a ';' or a backspace")
        got = dict(con.execute(f"SELECT p.symbol, {sql} FROM profile p").fetchall())
        f += [f"{label} {r[0]}: {got[r[0]]!r}, want {r[col]!r}" for r in ROWS if got[r[0]] != r[col]]
    sql = edit(m.non_ordinary_sql("p", known=(), cfg=m.UNIVERSE_RULES_V7))
    got = dict(con.execute(f"SELECT p.symbol, {sql} FROM profile p").fetchall())
    f += [f"ur-7 with no hand list {s}: {got[s]!r}" for s in BY_NAME if got[s] != NOTE]
    con.execute("ALTER TABLE profile RENAME TO other_profile")
    sql = m.non_ordinary_sql("q", profile="other_profile", cfg=m.UNIVERSE_RULES_V7)
    kept = {s for s, in con.execute(f"SELECT q.symbol FROM other_profile q WHERE ({sql}) IS NULL").fetchall()}
    if kept != {r[0] for r in ROWS if r[6] is None}:
        f.append(f"as a filter on another table ur-7 keeps {sorted(kept)}")
    return f


def clause(ksc="p.exchange = 'KSC'", inactive="p.isActivelyTrading IS FALSE", koe="k.exchange = 'KOE'",
           code="k.symbol = SUBSTR(p.symbol, 1, 6) || '.KQ'", active="TRUE"):
    """The listing rule written out here, any of its terms replaced."""
    return (f"WHEN {ksc} AND regexp_full_match(p.symbol, '[0-9A-Z]{{6}}[.]KS') AND {inactive} AND EXISTS (SELECT 1 "
            f"FROM profile k WHERE {koe} AND {code} AND {active}) THEN 'kosdaq_line' ")


def note_clause(us="p.exchange IN ('NYSE', 'NASDAQ', 'AMEX')",
                words=r"\ss?nts?\d*\b|\sdeb(s|ent\w*)?\b|\s-\ssenior$", flag="'i'",
                shell="COALESCE(p.industry, '') <> 'Shell Companies'", end=r"\s([4-9]|\d{1,2}[.]\d*)$",
                name="TRIM(COALESCE(p.companyName, ''))"):
    """The name rule written out here, any of its terms replaced."""
    return (f"WHEN {us} AND (regexp_matches({name}, '{words}', {flag}) OR ({shell}"
            f" AND regexp_matches({name}, '{end}'))) THEN 'us_note_name' ")


def with_clause(text, first=False, reason="kosdaq_line"):
    """An edit of ur-7's SQL: reason's WHEN replaced by text, or moved ahead of every other with first."""
    when = re.compile(rf"WHEN (?:(?!WHEN ).)*? THEN '{reason}' ?")

    def edit(sql):
        check(len(when.findall(sql)) == 1, f"ur-7's SQL has one {reason} WHEN")
        if first:
            return when.sub("", sql).replace("CASE ", "CASE " + text, 1)
        return when.sub(lambda _: text, sql)
    return edit


def with_note(first=False, **terms):
    return with_clause(note_clause(**terms), first, NOTE)


CLAUSE_MUTANTS = {
    "a US hand-list line that no longer trades kept": lambda sql: sql.replace(
        ") THEN 'known'", ") AND (p.isActivelyTrading OR p.exchange NOT IN ('NYSE', 'NASDAQ', 'AMEX')) THEN 'known'"),
    "the rule off": with_clause(""),
    "the KSC exchange not read": with_clause(clause(ksc="TRUE")),
    "a trading KSC line removed": with_clause(clause(inactive="TRUE")),
    "a KSC line with no flag removed": with_clause(clause(inactive="p.isActivelyTrading IS NOT TRUE")),
    "a KOSDAQ line that no longer trades ignored": with_clause(clause(active="k.isActivelyTrading IS NOT FALSE")),
    "a KOSDAQ line with no flag ignored": with_clause(clause(active="k.isActivelyTrading IS NOT NULL")),
    "the KOSDAQ exchange not read": with_clause(clause(koe="TRUE")),
    "any KOSDAQ line counted": with_clause(clause(code="TRUE")),
    "a KOSDAQ symbol that only starts with the code": with_clause(
        clause(code="SUBSTR(k.symbol, 1, 6) = SUBSTR(p.symbol, 1, 6)")),
    "the rule ahead of the preferred one": with_clause(clause(), first=True),
    "the name rule off": with_clause("", reason=NOTE),
    "the name rule on every exchange": with_note(us="TRUE"),
    "the name rule not on AMEX": with_note(us="p.exchange IN ('NYSE', 'NASDAQ')"),
    "NT not read": with_note(words=r"\ssnts?\d*\b|\sdeb(s|ent\w*)?\b|\s-\ssenior$"),
    "SNT not read": with_note(words=r"\snts?\d*\b|\sdeb(s|ent\w*)?\b|\s-\ssenior$"),
    "NTS not read": with_note(words=r"\ss?nt\d*\b|\sdeb(s|ent\w*)?\b|\s-\ssenior$"),
    "digits after NT not read": with_note(words=r"\ss?nts?\b|\sdeb(s|ent\w*)?\b|\s-\ssenior$"),
    "NT read at a name's start": with_note(words=r"\bs?nts?\d*\b|\sdeb(s|ent\w*)?\b|\s-\ssenior$"),
    "NT read at a word's start": with_note(words=r"\ss?nts?\d*|\sdeb(s|ent\w*)?\b|\s-\ssenior$"),
    "debentures not read": with_note(words=r"\ss?nts?\d*\b|\s-\ssenior$"),
    "a cut-off Senior not read": with_note(words=r"\ss?nts?\d*\b|\sdeb(s|ent\w*)?\b"),
    "DEB not read": with_note(words=r"\ss?nts?\d*\b|\sdebent\w*\b|\s-\ssenior$"),
    "DEBS not read": with_note(words=r"\ss?nts?\d*\b|\sdeb(ent\w*)?\b|\s-\ssenior$"),
    "DEB read at a name's start": with_note(words=r"\ss?nts?\d*\b|\bdeb(s|ent\w*)?\b|\s-\ssenior$"),
    "a word starting deb read": with_note(words=r"\ss?nts?\d*\b|\sdeb(s|ent\w*)?|\s-\ssenior$"),
    "a final Senior read with no dash": with_note(words=r"\ss?nts?\d*\b|\sdeb(s|ent\w*)?\b|\ssenior$"),
    "a blank-check company's NT not read": with_note(
        us="p.exchange IN ('NYSE', 'NASDAQ', 'AMEX') AND COALESCE(p.industry, '') <> 'Shell Companies'"),
    "DEB read at a word's start": with_note(words=r"\ss?nts?\d*\b|\bdeb|\s-\ssenior$"),
    "Senior read inside a name": with_note(words=r"\ss?nts?\d*\b|\sdeb(s|ent\w*)?\b|\s-\ssenior\b"),
    "Senior read anywhere": with_note(words=r"\ss?nts?\d*\b|\sdeb(s|ent\w*)?\b|\ssenior\b"),
    "the name rule reading case": with_note(flag="'c'"),
    "blanks before a name not trimmed": with_note(name="RTRIM(COALESCE(p.companyName, ''))"),
    "blanks after a name not trimmed": with_note(name="LTRIM(COALESCE(p.companyName, ''))"),
    "a blank-check company's number read": with_note(shell="TRUE"),
    "no industry read as a blank check": with_note(shell="p.industry <> 'Shell Companies'"),
    "a lone 3 read": with_note(end=r"\s([1-9]|\d{1,2}[.]\d*)$"),
    "a lone 4 not read": with_note(end=r"\s([5-9]|\d{1,2}[.]\d*)$"),
    "a lone 9 not read": with_note(end=r"\s([4-8]|\d{1,2}[.]\d*)$"),
    "a whole number read": with_note(end=r"\s([4-9]|\d{1,2}[.]?\d*)$"),
    "decimals not read": with_note(end=r"\s[4-9]$"),
    "a coupon cut at its point not read": with_note(end=r"\s([4-9]|\d{1,2}[.]\d+)$"),
    "a two-digit coupon not read": with_note(end=r"\s([4-9]|\d[.]\d*)$"),
    "a three-digit number read": with_note(end=r"\s([4-9]|\d{1,3}[.]\d*)$"),
    "a number inside a name read": with_note(end=r"\s([4-9]|\d{1,2}[.]\d*)"),
    "a number joined to a word read": with_note(end=r"([4-9]|\d{1,2}[.]\d*)$"),
    "the name rule ahead of the others": with_note(first=True),
}


def shape_failures(m=du):
    """ur-7 is ur-6 with the changes this file's constants name and no other: the hand list, the keep list, the
    starts, ends and clips, the order text and the line-end text."""
    f, v6, v7 = [], m.UNIVERSE_RULES_V6, m.UNIVERSE_RULES_V7
    known, starts, ends = m.NON_ORDINARY_KNOWN_V7, m.LINE_STARTS_V7, m.LINE_ENDS_V7
    if known[:len(v6["known"])] != v6["known"] or [e[:2] for e in known[len(v6["known"]):]] != list(NEW_KNOWN.items()):
        f.append(f"the hand list adds {[e[:2] for e in known[len(v6['known']):]]}")
    if known[-len(m.SCREEN_FINDS_SR1):] != m.SCREEN_FINDS_SR1:
        f.append("sr-1's finds aren't on the hand list as sr-1 lists them")
    keep, old_keep = m.ORDINARY_KNOWN_V7, without("BCE-PY.TO")(m.ORDINARY_KNOWN_V2)
    if keep[:len(old_keep)] != old_keep or tuple(s for s, _ in keep[len(old_keep):]) != NEW_KEEP or v7["keep"] != keep \
            or not all(e.strip() for _, e in keep):
        f.append("the keep list isn't ur-2's without BCE-PY.TO and with the six moves and PFBC")
    f += hand_list_failures("ur-7", known, keep)
    if starts[:len(v6["line_starts"])] != v6["line_starts"] or \
            [e[:2] for e in starts[len(v6["line_starts"]):]] != list(NEW_STARTS.items()):
        f.append(f"the line starts add {[e[:2] for e in starts[len(v6['line_starts']):]]}")
    old = without("BCE-PY.TO")(v6["line_ends"])
    if ends[:len(old)] != old or [e[:2] for e in ends[len(old):]] != list(NEW_ENDS.items()):
        f.append(f"the line ends are {[e[:2] for e in ends]}")
    listed = {s for s, _, _ in known} | {s for s, _ in keep}
    for s, d, e in starts[len(v6["line_starts"]):] + ends[len(old):]:
        if s in listed or not e.strip() or date.fromisoformat(d).isoformat() != d:
            f.append(f"line entry {s} {d}")
    if v7["lookback_clip"] != v6["lookback_clip"] + NEW_CLIPS:
        f.append(f"the clips are {v7['lookback_clip'][len(v6['lookback_clip']):]}")
    rule = v7["line_end_rule"]
    if rule != m.LINE_END_RULE_V7 or not rule.startswith(m.LINE_END_RULE) or rule == m.LINE_END_RULE or "BCE" in rule:
        f.append(f"the line-end text reads {rule!r}")
    r6, r7 = v6["ordinary"], v7["ordinary"]
    order = list(r6["order"])
    order.insert(order.index("korean_preferred") + 1, "kosdaq_line")
    order.append(NOTE)
    same = lambda r: {k: x for k, x in r["order"].items() if k not in ("known", "kosdaq_line", NOTE)}
    if list(r7["order"]) != order or same(r7) != same(r6) or not r7["order"]["kosdaq_line"].strip() or \
            r7["order"]["known"] != "NON_ORDINARY_KNOWN_V7, the hand list below":
        f.append(f"the order reads {r7['order']}")
    text = r7["order"].get(NOTE, "")
    if not all(w in text for w in (m.US_NOTE_TERMS_V7, m.US_COUPON_END_V7, "Shell Companies", "NYSE, NASDAQ or AMEX")):
        f.append(f"the name rule's text reads {text!r}")
    emitted = re.findall(r"THEN '([a-z_]+)'", m.non_ordinary_sql("p", cfg=v7))
    if emitted != list(r7["order"]):
        f.append(f"ur-7 emits {emitted}")
    if r7 is not m.ORDINARY_RULES_V7 or r7["known"] != [dict(zip(("symbol", "kind", "evidence"), e)) for e in known] or \
            r7["keep"] != [dict(zip(("symbol", "evidence"), e)) for e in keep]:
        f.append("the rules text's lists aren't the config's")
    if list(r7) != list(r6) or any(r7[k] != r6[k] for k in r6 if k not in ("order", "known", "keep")):
        f.append(f"the rules text's keys are {list(r7)}, or another text changed")
    want = {**v6, "version": "ur-7", "ordinary": r7, "known": known, "keep": keep, "line_starts": starts,
            "line_ends": ends, "line_end_rule": rule, "lookback_clip": v7["lookback_clip"], "kosdaq_line": True,
            "us_note_terms": (m.US_NOTE_TERMS_V7, m.US_COUPON_END_V7)}
    if v7 != want:
        f.append(f"the config differs from ur-6's in {sorted(k for k in {**v7, **want} if v7.get(k) != want.get(k))}")
    if REFS.search(json.dumps(v7)):
        f.append("the config cites an issue, a decision or a call")
    return f


def day_failures(m=du, rules=None):
    """A leg holding every listed line leaves each new start out the day before its first own day and not on it, and
    each new end out the day after its last own day and not on it; its block lists them with ur-7's texts; and
    BCE-PY.TO, which the universe rule removes, has no line end."""
    rules, f = rules or m.UniverseRules, []
    ur = rules(m.UNIVERSE_RULES_V7)
    ur.sector_rows([leg_row(s) for s in sorted({*NEW_STARTS, *NEW_ENDS, "BK", "BCE-PY.TO"})])
    one = timedelta(days=1)
    for s, d in NEW_STARTS.items():
        day = date.fromisoformat(d)
        if s not in ur.not_started(day - one) or s in ur.not_started(day):
            f.append(f"{s}: a screen the day before {d} keeps it, or one on the day leaves it out")
    for s, d in NEW_ENDS.items():
        day = date.fromisoformat(d)
        if s in ur.ended(day) or s not in ur.ended(day + one):
            f.append(f"{s}: a screen on {d} leaves it out, or one the day after keeps it")
    if ur.ended(date(2030, 1, 1)) != sorted(NEW_ENDS):
        f.append(f"ended by 2030: {ur.ended(date(2030, 1, 1))}")
    b = ur.block()
    lines = lambda key, day: {x["symbol"]: x[day] for x in b.get(key, {}).get("lines", [])}
    if lines("line_starts", "first_day") != NEW_STARTS or lines("line_ends", "last_day") != NEW_ENDS or \
            lines("lookback_clip", "first_day") != {s: NEW_STARTS[s] for s in NEW_CLIPS}:
        f.append("the block's starts, ends or clips aren't the listed ones")
    if b.get("line_ends", {}).get("rule") != m.LINE_END_RULE_V7 or b["version"] != "ur-7":
        f.append("the block's version or line-end text isn't ur-7's")
    return f


def config_mutants():
    """name: (data_utils with ur-7's config changed, the checks that must fail)."""
    v7, r7 = du.UNIVERSE_RULES_V7, du.ORDINARY_RULES_V7

    def lines(key, name, fn):
        new = tuple(fn(v7[key]))
        return du_with(**{name: new, "UNIVERSE_RULES_V7": dict(v7, **{key: new})})

    move = lambda s, n: lambda es: ((s, (date.fromisoformat(d) + timedelta(days=n)).isoformat(), e) if x == s
                                    else (x, d, e) for x, d, e in es)
    def swapped(es):
        entry, other = {e[0]: e for e in es}, {"METCI": "NSLRL", "NSLRL": "METCI"}
        return tuple(entry[other.get(e[0], e[0])] for e in es)

    out = added_mutants(7, (shape_failures,), (), {
        "METCI's kind changed": lambda es: tuple((s, "preferred" if s == "METCI" else k, e) for s, k, e in es),
        "METCI and NSLRL swapped": swapped,
        "an issue cited": lambda es: tuple((s, k, e + " #123" if s == "METCI" else e) for s, k, e in es)})
    out.update(added_mutants(7, (shape_failures,), (reason_failures,), {
        **{f"{s} off the hand list": without(s) for s in NEW_KNOWN}, "BK listed for BNY": listed_for("BNY", "BK"),
        **{f"{common} listed for {s}": listed_for(s, common) for s, (_, common) in PLAIN_NAMED.items() if common},
        "METC listed beside METCI": lambda es: (*es, ("METC", "notes", "x"))}))
    for key, name, days in (("line_starts", "LINE_STARTS_V7", NEW_STARTS), ("line_ends", "LINE_ENDS_V7", NEW_ENDS)):
        for s in days:
            out[f"{s} off the {key}"] = (lines(key, name, without(s)), (shape_failures, day_failures))
            for n in (-1, 1):
                out[f"{s}'s day in {key} moved {n:+d}"] = (lines(key, name, move(s, n)), (shape_failures, day_failures))
    bce = next(e for e in du.LINE_ENDS_V6 if e[0] == "BCE-PY.TO")
    out["BCE-PY.TO's line end kept"] = (lines("line_ends", "LINE_ENDS_V7", lambda es: (*es, bce)),
                                        (shape_failures, day_failures))
    for s in NEW_KEEP:
        out[f"{s} off the keep list"] = (lines("keep", "ORDINARY_KNOWN_V7", without(s)),
                                         (reason_failures, shape_failures))
    out["ur-6's keep list"] = (du_with(ORDINARY_KNOWN_V7=du.ORDINARY_KNOWN_V2,
                                       UNIVERSE_RULES_V7=dict(v7, keep=du.ORDINARY_KNOWN_V2)),
                               (reason_failures, shape_failures))
    out["ur-6's keep list in the text alone"] = (
        du_with(ORDINARY_RULES_V7=(r := dict(r7, keep=du.ORDINARY_RULES_V6["keep"])),
                UNIVERSE_RULES_V7=dict(v7, ordinary=r)), (shape_failures,))
    out["ur-6's line-end text"] = (du_with(LINE_END_RULE_V7=du.LINE_END_RULE_V4,
                                           UNIVERSE_RULES_V7=dict(v7, line_end_rule=du.LINE_END_RULE_V4)),
                                   (shape_failures,))
    for s in NEW_CLIPS:
        clips = tuple(x for x in v7["lookback_clip"] if x != s)
        out[f"{s} not clipped"] = (du_with(UNIVERSE_RULES_V7=dict(v7, lookback_clip=clips)),
                                   (shape_failures, day_failures))
    out["B clipped too"] = (du_with(UNIVERSE_RULES_V7=dict(v7, lookback_clip=v7["lookback_clip"] + ("B",))),
                            (shape_failures, day_failures))
    out["the listing rule off in the config"] = (du_with(UNIVERSE_RULES_V7=dict(v7, kosdaq_line=False)),
                                                 (reason_failures, shape_failures))
    out["the name rule off in the config"] = (
        du_with(UNIVERSE_RULES_V7={k: x for k, x in v7.items() if k != "us_note_terms"}),
        (reason_failures, shape_failures))
    out["an inherited setting changed"] = (du_with(UNIVERSE_RULES_V7=dict(v7, jpx_reit=not v7["jpx_reit"])),
                                           (shape_failures,))
    return out


OLDER = [f"UNIVERSE_RULES_V{n}" for n in range(1, 7)] + ["SCREEN_RULES_V1"]


def older_failures(base, m=du):
    """Every older version's config and SQL text, and the live screens' filter, equal data_utils.py's at BASE."""
    f = []
    for name in OLDER:
        a, b = getattr(m, name), getattr(base, name)
        if json.dumps(a) != json.dumps(b):
            f.append(f"{name}'s config differs from {BASE}'s")
        for args in (("p",), ("q", "prof")):
            if m.non_ordinary_sql(*args, cfg=a) != base.non_ordinary_sql(*args, cfg=b):
                f.append(f"{name}'s SQL differs from {BASE}'s")
    if m.non_ordinary_sql() != base.non_ordinary_sql():
        f.append(f"the default SQL differs from {BASE}'s")
    if m.screen_ordinary_sql("k.symbol", date(2026, 12, 1)) != base.screen_ordinary_sql("k.symbol", date(2026, 12, 1)):
        f.append(f"screen_ordinary_sql differs from {BASE}'s")
    return f


def main():
    ran = 0

    def expect(name, failures, fail=False):
        nonlocal ran
        check(bool(failures) == fail, f"must-fail mutant passed: {name}" if fail else f"{name}: {failures}")
        ran += 1

    expect("ur-7's reasons, and ur-6's on the same rows", reason_failures())
    expect("the listing rule as this file writes it", reason_failures(edit=with_clause(clause())))
    expect("the name rule as this file writes it", reason_failures(edit=with_note()))
    for label, edit in CLAUSE_MUTANTS.items():
        expect(label, reason_failures(edit=edit), fail=True)
    expect("ur-7 is ur-6 with the listed changes", shape_failures())
    expect("ur-7's starts, ends and clips act on their days", day_failures())
    for label, (m, checks) in config_mutants().items():
        for fn in checks:
            expect(f"{fn.__name__}, {label}", fn(m), fail=True)
    for label, cls in {**line_start_mutants(), **line_end_mutants()}.items():
        # this leg removes no line and holds starts and ends, so two of the mutants can't show here
        if label not in ("a removed line still listed", "a block on every leg"):
            expect(f"days, {label}", day_failures(rules=cls), fail=True)
    with tempfile.TemporaryDirectory() as tmp:
        base = load_base(tmp, BASE)[0]
        expect(f"ur-1 to ur-6 and sr-1 as at {BASE}", older_failures(base))
        noted = lambda p="p", profile="profile", known=None, cfg=None: du.non_ordinary_sql(
            p, profile, known, dict(cfg or du.UNIVERSE_RULES_V1, us_note_terms=du.UNIVERSE_RULES_V7["us_note_terms"]))
        expect("the name rule on every version", older_failures(base, du_with(non_ordinary_sql=noted)), fail=True)
        for name in OLDER:
            changed = dict(getattr(du, name), known=getattr(du, name)["known"][:-1])
            expect(f"{name}, a line dropped", older_failures(base, du_with(**{name: changed})), fail=True)
    print(f"test_ur7: PASS ({ran} checks)")


if __name__ == "__main__":
    main()
