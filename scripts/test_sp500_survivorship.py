"""Rebuild membership and both low P/E books on synthetic data, offline."""
import contextlib
from datetime import date, timedelta
import io
import unittest

import duckdb_threads  # noqa: F401
import duckdb

from test_data_checks import FakeClient, load_topic
from data_utils import utc_epoch as ep
from lag_fixture import Warehouse, universe


study = load_topic("sp500-survivorship")
DAY = date(2020, 4, 1)
EXIT = date(2020, 7, 1)
FY = date(2019, 12, 31)


def event(day, add="", remove="", **fields):
    return {"symbol": add, "removedTicker": remove, "dateAdded": day.strftime("%B %d, %Y"),
            "dateAddedEpoch": ep(day), "addedSecurity": add, "removedSecurity": remove, **fields}


def member(symbol, first, fetched=EXIT, cik=None, **fields):
    return {"symbol": symbol, "cik": cik, "dateFirstAdded": first.isoformat(),
            "dateFirstAddedEpoch": max(ep(first), 0), "fetchedAtEpoch": ep(fetched), **fields}


class Membership(unittest.TestCase):
    def load(self, changes, snapshots):
        con = duckdb.connect()
        self.addCleanup(con.close)
        study.load_membership(con, changes, snapshots)
        return con

    def test_calendar_boundaries_and_disputed_epochs(self):
        old = date(1965, 1, 1)
        changes = [event(DAY, "SELF", "SELF"), event(DAY, "X"), event(DAY, remove="X"),
                   event(DAY + timedelta(days=1), "NEXT"), event(DAY, remove="OUT"),
                   event(DAY, "BACK"), event(FY, remove="BACK"), event(DAY, "X")]
        snapshots = [member("OLD", old), member("NEXT", DAY + timedelta(days=1)),
                     member("DAY", date(2021, 9, 20), date(2022, 1, 1), dateFirstAddedEpoch=1632096),
                     member("X", DAY), member("BACK", DAY)]
        snapshots += [member(r["symbol"], date.fromisoformat(r["dateFirstAdded"]), date(2022, 1, 1))
                      for r in snapshots if r["symbol"] != "DAY"]
        for order in (1, -1):
            con = self.load(changes[::order], snapshots[::order])
            if order == -1:
                con.execute("SET default_order='DESC'")
            at = lambda d: study.reconstruct_sp500_at_date(con, d)
            self.assertEqual(at(FY - timedelta(days=1)), {"OLD", "BACK", "SELF", "OUT"})
            self.assertEqual(at(FY), {"OLD", "SELF", "OUT"})
            self.assertEqual(at(DAY), {"OLD", "BACK", "X"})
            self.assertEqual(at(DAY + timedelta(days=1)), {"OLD", "BACK", "X", "NEXT"})
            self.assertEqual(at(date(2021, 9, 20)), {"OLD", "BACK", "X", "NEXT", "DAY"})
            self.assertEqual(study._members_at(con, FY)[1], 2)

    def test_only_the_dated_departure_of_the_other_issuer_is_ignored(self):
        examples = [("C", date(1998, 11, 12), "Chrysler Corp."),
                    ("CVX", date(1976, 7, 1), "Cleveland Electric Illuminating Co"),
                    ("T", date(2005, 11, 18), "AT&T Corp.")]
        rows = [event(date(1970, 1, 1), "STAY")]
        for symbol, when, issuer in examples:
            rows.extend([event(date(1975, 1, 1), symbol), event(when, remove=symbol, removedSecurity=issuer),
                         event(DAY, remove=symbol, removedSecurity=issuer)])
        con = self.load(rows, [member("STAY", FY)])
        self.assertEqual(study.reconstruct_sp500_at_date(con, FY), {"C", "T", "CVX", "STAY"})
        self.assertEqual(study.reconstruct_sp500_at_date(con, DAY), {"STAY"})
        other = self.load(rows + [event(examples[0][1], remove="C", removedSecurity="Other")],
                          [member("STAY", FY)])
        self.assertNotIn("C", study.reconstruct_sp500_at_date(other, FY))

    def test_snapshot_bounds_do_not_invent_a_switch_date(self):
        con = self.load([event(FY, "OLD")], [member("OLD", FY, DAY, "001"), member("NEW", FY, EXIT, "1")])
        self.assertEqual(study.reconstruct_sp500_at_date(con, FY), {"OLD"})
        self.assertEqual(study.reconstruct_sp500_at_date(con, EXIT), {"NEW"})
        with self.assertRaisesRegex(ValueError, "OLD"):
            study.reconstruct_sp500_at_date(con, DAY + timedelta(days=1))

    def test_snapshot_is_a_batch_and_cannot_restart_a_spell(self):
        early = member("LEFT", FY, DAY)
        previous = [early, member("KEPT", FY, DAY)]
        latest = [member("KEPT", FY)]
        change = event(DAY + timedelta(days=2), remove="LEFT")
        # A revision of the first-add date in a later snapshot isn't a re-entry.
        revision = member("LEFT", DAY + timedelta(days=4), DAY + timedelta(days=5))
        con = self.load([change], previous + [revision, member("KEPT", FY, DAY + timedelta(days=5))] + latest)
        self.assertEqual(study.reconstruct_sp500_at_date(con, EXIT), {"KEPT"})
        self.assertEqual(con.execute("SELECT symbol FROM current_sp500").fetchall(), [("KEPT",)])
        with self.assertRaisesRegex(ValueError, "LEFT"):
            self.load([event(FY, "KEPT")], previous + latest)
        with self.assertRaisesRegex(ValueError, "KEPT"):
            self.load([change], latest + [member("KEPT", FY, cik="17"), member("KEPT", FY, cik="19")])

    def test_rename_does_not_backdate_new_symbol_or_collapse_classes(self):
        changes = [event(DAY, "NEW", "OLD")]
        snapshots = [member("OLD", FY, DAY - timedelta(days=1), "001"),
                     member("NEW", FY, cik="1"), member("CLASS", FY, cik="1")]
        con = self.load(changes, snapshots)
        self.assertEqual(study.reconstruct_sp500_at_date(con, FY), {"OLD", "CLASS"})
        self.assertEqual(study.reconstruct_sp500_at_date(con, DAY), {"NEW", "CLASS"})
        with self.assertRaisesRegex(ValueError, "OLD"):
            self.load(changes, snapshots + [member("OLD", FY, cik="2")])

    def test_bad_evidence_does_not_create_members(self):
        with self.assertRaisesRegex(ValueError, "MISSING"):
            self.load([event(FY, "MISSING", dateAdded="bad")], [member("OTHER", FY)])
        with self.assertRaisesRegex(ValueError, "snapshot"):
            self.load([event(FY, "A")], [])
        with self.assertRaisesRegex(ValueError, "LOST"):
            self.load([event(FY, "LOST")], [member("OTHER", FY)])

    def test_ticker_changes_are_distinct_from_a_new_parent_company(self):
        changes = [event(date(2001, 3, 30), "FI", addedSecurity="Fiserv Inc"),
                   event(date(1994, 9, 29), "PARA", addedSecurity="Paramount Global"),
                   event(date(2006, 3, 31), "GOOGL"), event(date(2014, 4, 3), "GOOG")]
        stamp = date(2025, 12, 3)
        snapshots = [member("FISV", date(2001, 4, 1), stamp, "0000798354"),
                     member("PSKY", date(1994, 9, 30), stamp, "0002041610"),
                     member("GOOG", date(2006, 4, 3), stamp, "0001652044"),
                     member("GOOGL", date(2014, 4, 3), stamp, "0001652044")]
        later = date(2026, 10, 24)
        snapshots += [{**r, "symbol": "SKYD" if r["symbol"] == "PSKY" else r["symbol"],
                       "fetchedAtEpoch": ep(later)} for r in snapshots]
        con = self.load(changes, snapshots)
        self.assertEqual(study.reconstruct_sp500_at_date(con, date(2008, 1, 1)), {"FISV", "PARA", "GOOGL"})
        self.assertEqual(study.reconstruct_sp500_at_date(con, date(2023, 6, 7)),
                         {"FI", "PARA", "GOOG", "GOOGL"})
        self.assertEqual(study.reconstruct_sp500_at_date(con, stamp), {"FISV", "PSKY", "GOOG", "GOOGL"})
        self.assertEqual(study.reconstruct_sp500_at_date(con, later), {"FISV", "SKYD", "GOOG", "GOOGL"})
        with self.assertRaisesRegex(ValueError, "PARA"):
            study.reconstruct_sp500_at_date(con, date(2025, 10, 1))

    def test_first_add_in_future_prevents_removal_inference(self):
        con = self.load([event(EXIT, remove="LATE")], [member("LATE", DAY, DAY)])
        self.assertEqual(study.reconstruct_sp500_at_date(con, FY), set())
        self.assertEqual(study.reconstruct_sp500_at_date(con, DAY), {"LATE"})
        self.assertEqual(study.reconstruct_sp500_at_date(con, EXIT), set())


def source():
    rows = universe(["STAY", "FUTURE", "OLD"], "NYSE", [FY], lambda s, d: DAY,
                    FY, FY, shape=lambda t, s, pe: {"priceToEarningsRatio": 5.0, "marketCap": 1e9})
    for row in rows["profile"]:
        row["cik"] = None
    rows["historical_sp500_constituent"] = [event(DAY + timedelta(days=1), "FUTURE", "OLD")]
    rows["sp500_constituent_history"] = [member("STAY", FY), member("FUTURE", DAY + timedelta(days=1))]
    for d in (DAY, EXIT):
        rows["stock_eod"] += [{"symbol": s, "date": d.isoformat(), "dateEpoch": ep(d)}
                              for s in ("STAY", "OLD", "FUTURE", "SPY")]
    return rows


class Reads(unittest.TestCase):
    def fetch(self, rows):
        wh = Warehouse(rows)
        self.addCleanup(wh.con.close)
        client = FakeClient(wh)
        with contextlib.redirect_stdout(io.StringIO()):
            con = study.fetch_data(client, [DAY, EXIT])
        self.addCleanup(con.close)
        return con

    def test_actual_fetch_keeps_departed_names_and_does_not_read_current_again(self):
        con = self.fetch(source())
        self.assertEqual(study.reconstruct_sp500_at_date(con, DAY), {"STAY", "OLD"})
        self.assertEqual(study.screen_low_pe(con, DAY, {"STAY", "OLD"}),
                         [("OLD", 5.0, 1e9), ("STAY", 5.0, 1e9)])

    def test_conflicting_profile_ids_abort(self):
        rows = source()
        rows["profile"] += [{"symbol": "OLD", "exchange": "NYSE", "cik": key} for key in ("01", "02")]
        with self.assertRaisesRegex(ValueError, "OLD"):
            self.fetch(rows)

    def test_reused_symbol_does_not_take_a_different_issuers_profile(self):
        rows = source()
        rows["historical_sp500_constituent"].append(
            event(date(1994, 9, 29), "PARA", addedSecurity="Paramount Global"))
        rows["sp500_constituent_history"].append(member("PARA", date(1994, 9, 30)))
        rows["profile"].append({"symbol": "PARA", "exchange": "NYSE", "cik": "0001826011"})
        con = self.fetch(rows)
        self.assertEqual(con.execute("SELECT company FROM companies WHERE symbol = 'PARA'").fetchone(),
                         ("symbol:PARA",))

    def test_null_latest_pe_does_not_revive_an_earlier_ratio(self):
        rows = source()
        for r in rows["financial_ratios"]:
            if r["symbol"] == "OLD":
                r["priceToEarningsRatio"] = None
        con = self.fetch(rows)
        self.assertEqual(con.execute("SELECT count(*) FROM ratios_cache WHERE symbol = 'OLD'").fetchone(), (1,))
        con.execute("INSERT INTO ratios_cache VALUES ('OLD', 4, ?, ?)", [ep(FY) - 1, ep(DAY)])
        con.execute("UPDATE first_price SET first_epoch = ? WHERE symbol = 'OLD'", [ep(FY) - 1])
        self.assertEqual(study.screen_low_pe(con, DAY, {"OLD"}), [])

    def test_normalize_cik_and_keep_blank_ids_distinct(self):
        rows = source()
        for r, cik in zip(rows["profile"], [" 00017 ", "0", "17"]):
            r["cik"] = cik
        con = self.fetch(rows)
        self.assertEqual([s for s, _, _ in study.screen_low_pe(con, DAY, {"STAY", "FUTURE", "OLD"})],
                         ["FUTURE", "OLD"])

    def test_strict_reads_include_the_lag_lookups_and_reject_a_cut(self):
        class CutClient(FakeClient):
            def query(self, sql, **kw):
                if "FROM income_statement" in sql and kw.get("strict"):
                    raise ValueError("cut filing rows")
                return super().query(sql, **kw)

        wh = Warehouse(source())
        self.addCleanup(wh.con.close)
        with self.assertRaisesRegex(ValueError, "cut filing rows"), contextlib.redirect_stdout(io.StringIO()):
            study.fetch_data(CutClient(wh), [DAY, EXIT])

    def test_first_valid_price_after_fiscal_year_is_too_late(self):
        rows = source()
        rows["stock_eod"] = [r for r in rows["stock_eod"] if r["symbol"] != "OLD"]
        rows["stock_eod"].append({"symbol": "OLD", "date": "2020-01-01", "dateEpoch": ep(FY) + 86400})
        con = self.fetch(rows)
        self.assertEqual(study.screen_low_pe(con, DAY, {"STAY", "OLD"}), [("STAY", 5.0, 1e9)])

    def test_rank_companies_before_limit_and_filter_only_the_latest_readable_fy(self):
        con = self.fetch(source())
        names = [f"L{i:03}" for i in range(102)]
        con.executemany("INSERT INTO ratios_cache VALUES (?, ?, ?, ?)",
                        [(s, 1 + i / 1000, ep(FY), ep(DAY)) for i, s in enumerate(names)])
        con.executemany("INSERT INTO first_price VALUES (?, ?)", [(s, ep(FY)) for s in names])
        con.executemany("INSERT INTO companies VALUES (?, ?)",
                        [(s, "cik:1" if i < 2 else "symbol:" + s) for i, s in enumerate(names)])
        con.execute("INSERT INTO ratios_cache VALUES ('L002', 15, ?, ?), ('L003', 0, ?, ?)",
                    [ep(FY) + 1, ep(DAY), ep(FY) + 1, ep(DAY) + 1])
        got = study.screen_low_pe(con, DAY, set(names))
        self.assertEqual([s for s, _, _ in got], [names[0], *names[3:]])
        next_day = study.screen_low_pe(con, DAY + timedelta(days=1), set(names))
        self.assertEqual([s for s, _, _ in next_day], [names[0], *names[4:]])


if __name__ == "__main__":
    unittest.main()
