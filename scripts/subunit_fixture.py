"""Shared quote-unit checks for the size and valuation screens."""
from unittest.mock import patch

import duckdb

from data_utils import LOCAL_CURRENCY, QUOTE_CURRENCY, SUBUNIT_CURRENCY


def check_subunits(mod, chk):
    chk(mod.SUBUNIT_CCY is SUBUNIT_CURRENCY, "the topic reads the shared sub-unit map")
    chk(set(QUOTE_CURRENCY.values()) <= set(mod.SUBUNIT_CCY), "every QUOTE_CURRENCY sub-unit is scaled")
    chk(all(mod.SUBUNIT_CCY.get(q) == LOCAL_CURRENCY[e] for e, q in QUOTE_CURRENCY.items()),
        "sub-units map to the exchange's reporting currency")
    chk("GBP" not in mod.SUBUNIT_CCY and "ZAR" not in mod.SUBUNIT_CCY, "pounds and rand are not sub-units")
    with patch.dict(SUBUNIT_CURRENCY, {"ZZp": "ZZZ"}), duckdb.connect() as con:
        rows = con.execute(f"SELECT {mod.major_ccy_sql('ccy')} FROM (VALUES ('ZZp'), ('usd'), (NULL)) t(ccy)").fetchall()
        chk(rows == [("ZZZ",), ("usd",), (None,)], f"new sub-unit, other and null currencies: {rows}")


def check_subunit_mutants(run, cases):
    """Each change to the shared map must trip the named size or ratio check."""
    for quote, major, expect in cases:
        with patch.dict(SUBUNIT_CURRENCY):
            if major is None:
                del SUBUNIT_CURRENCY[quote]
            else:
                SUBUNIT_CURRENCY[quote] = major
            fails = run()
        if not any(expect in f for f in fails):
            raise SystemExit(f"FAIL: sub-unit mutant {quote} -> {major} not caught by '{expect}': {fails}")
    return len(cases)
