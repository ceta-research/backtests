"""Rebuild membership and both low P/E books on synthetic data, offline."""
import contextlib
from datetime import date, timedelta
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import duckdb_threads  # noqa: F401
import duckdb

from test_data_checks import FakeClient, load_topic
from data_utils import utc_epoch as ep
from bulk_rows import insert_rows
from lag_fixture import Warehouse, universe
from gate_ltp import strip_ltp


study = load_topic("sp500-survivorship")
DAY = date(2020, 4, 1)
EXIT = date(2020, 7, 1)
LAST = date(2020, 10, 1)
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
        self.assertEqual(study.reconstruct_sp500_at_date(con, DAY), {"OLD"})
        self.assertEqual(study.reconstruct_sp500_at_date(con, EXIT), {"NEW"})
        with self.assertRaisesRegex(ValueError, "OLD"):
            study.reconstruct_sp500_at_date(con, DAY + timedelta(days=1))

    def test_inferred_switch_requires_an_inactive_replacement_at_the_first_snapshot(self):
        snapshots = [member("OLD", FY, DAY, "001"), member("NEW", FY, EXIT, "1")]
        closed = [event(FY, "NEW"), event(DAY - timedelta(days=1), "OLD", "NEW")]
        conflicts = {
            "already active": [event(FY, "NEW"), event(FY, "OLD")],
            "readmitted that day": [*closed, event(DAY, "NEW")],
            "removed later": [event(FY, "NEW"), event(DAY + timedelta(days=1), remove="NEW")],
        }
        for order in (1, -1):
            for case, changes in conflicts.items():
                with self.subTest(order=order, case=case), self.assertRaisesRegex(ValueError, "NEW"):
                    self.load(changes[::order], snapshots[::order])
            con = self.load(closed[::order], snapshots[::order])
            self.assertEqual(study.reconstruct_sp500_at_date(con, FY), {"NEW"})
            self.assertEqual(study.reconstruct_sp500_at_date(con, DAY), {"OLD"})
            self.assertEqual(study.reconstruct_sp500_at_date(con, EXIT), {"NEW"})

    def test_switch_checks_both_tickers_at_the_earlier_snapshot(self):
        snapshots = [member("OLD", FY, DAY, "001"), member("NEW", FY, EXIT, "1")]
        later = DAY + timedelta(days=1)
        conflicts = [
            ("NEW", [event(FY, "NEW"), event(FY, "OLD"), event(later, remove="OLD")]),
            ("OLD", [event(FY, "OLD"), event(DAY - timedelta(days=1), remove="OLD"), event(later, "OLD")]),
            ("OLD", [event(later, "OLD")]),
        ]
        for order in (1, -1):
            batches, _ = study._snapshot_batches(snapshots[::order])
            for symbol, changes in conflicts:
                log, _, _ = study._change_log(changes[::order])
                with self.subTest(order=order, changes=changes), self.assertRaisesRegex(ValueError, symbol):
                    study._snapshot_transitions(log, batches)
            log, _, _ = study._change_log([event(later, "NEW", "OLD")])
            self.assertEqual(study._snapshot_transitions(log, batches), [])

    def test_snapshot_fetch_epochs_are_positive_integers_through_acquisition(self):
        first = date(1965, 1, 1)
        changes = [event(first, "A")]
        earlier = member("A", first, DAY)
        cutoff = ep(EXIT) + 60
        with patch.object(study, "time") as clock:
            clock.time.return_value = cutoff
            with self.subTest(stamp=cutoff):
                con = self.load(changes, [earlier, member("A", first, fetchedAtEpoch=cutoff)])
                self.assertEqual(con.execute("SELECT fetched_at FROM membership_source").fetchone(), (cutoff,))
                clock.time.assert_called_once_with()
            for stamp in (0, -1, 4294967295, cutoff + 1, cutoff - 0.5, True, str(cutoff), None):
                with self.subTest(stamp=stamp), self.assertRaisesRegex(ValueError, "fetchedAtEpoch"):
                    self.load(changes, [earlier, member("A", first, fetchedAtEpoch=stamp)])

    def test_placeholder_cik_cannot_establish_a_ticker_switch(self):
        snapshots = [member("OLD", FY, DAY, "N/A"), member("NEW", FY, EXIT, "N/A")]
        with self.assertRaisesRegex(ValueError, "OLD"):
            self.load([event(FY, "OLD")], snapshots)

    def test_conflicting_company_ids_on_one_calendar_day_are_ambiguous(self):
        snapshots = [member("A", FY, DAY, "1"), member("A", FY, DAY, "2", fetchedAtEpoch=ep(DAY) + 1)]
        for order in (1, -1):
            with self.assertRaisesRegex(ValueError, "A"):
                self.load([event(FY, "A")], snapshots[::order])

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
                     member("CLASS", FY, DAY - timedelta(days=1), "1"),
                     member("NEW", FY, cik="1"), member("CLASS", FY, cik="1")]
        for order in (1, -1):
            con = self.load(changes, snapshots[::order])
            self.assertEqual(study.reconstruct_sp500_at_date(con, FY), {"OLD", "CLASS"})
            self.assertEqual(study.reconstruct_sp500_at_date(con, DAY), {"NEW", "CLASS"})
        with self.assertRaisesRegex(ValueError, "OLD"):
            self.load(changes, snapshots + [member("OLD", FY, cik="2")])

    def test_future_removal_cannot_infer_a_member_absent_from_frozen_batch(self):
        snapshots = [member("STAY", FY, DAY)]
        for later in ([event(EXIT, remove="GONE")],
                      [event(EXIT, "GONE", "GONE"), event(EXIT + timedelta(days=1), "GONE")]):
            with self.assertRaisesRegex(ValueError, "GONE"):
                self.load(later, snapshots)
        # A genuine admission on the same day as a later removal wins.
        con = self.load([event(EXIT, remove="NEW"), event(EXIT, "NEW")], snapshots)
        self.assertEqual(study.reconstruct_sp500_at_date(con, DAY), {"STAY"})
        self.assertEqual(study.reconstruct_sp500_at_date(con, EXIT), {"STAY", "NEW"})

    def test_reentry_cannot_hide_a_contradictory_first_removal(self):
        snapshots = [member("STAY", FY, DAY), member("STAY", FY), member("BACK", EXIT)]
        changes = [event(DAY + timedelta(days=1), remove="BACK"), event(EXIT, "BACK")]
        with self.assertRaisesRegex(ValueError, "BACK"):
            self.load(changes, snapshots)

    def test_inherited_date_cannot_cross_an_earlier_absence(self):
        before = DAY - timedelta(days=1)
        for cik in ("1", "2", None):
            for first in (FY, before):
                snapshots = [member("OLD", FY, before, "1"), member("NEW", first, EXIT, cik)]
                with self.assertRaisesRegex(ValueError, "NEW"):
                    self.load([event(DAY, remove="OLD")], snapshots)
        # An unexplained gain can also occur without a matching loss.
        snapshots = [member("STAY", FY, before), member("STAY", FY), member("NEW", FY)]
        with self.assertRaisesRegex(ValueError, "NEW"):
            self.load([event(FY, "STAY"), event(EXIT + timedelta(days=1), remove="NEW")], snapshots)
        con = self.load([event(FY, "STAY")], snapshots[:-1] + [member("NEW", DAY)])
        self.assertEqual(study.reconstruct_sp500_at_date(con, before), {"STAY"})
        self.assertEqual(study.reconstruct_sp500_at_date(con, DAY), {"STAY", "NEW"})

    def test_inferred_switch_cannot_overwrite_a_dated_change(self):
        snapshots = [member("OLD", FY, DAY, "1"), member("NEW", FY, EXIT, "1")]
        for conflict in (event(EXIT, "OLD"), event(EXIT, remove="NEW")):
            with self.assertRaisesRegex(ValueError, "OLD|NEW"):
                self.load([event(FY, "OLD"), conflict], snapshots)

    def test_listing_and_merger_boundaries_preserve_explicit_same_day_changes(self):
        first = event(date(2001, 3, 30), "FI", addedSecurity="Fiserv Inc")
        observed = date(2025, 12, 3)
        current = [member("FISV", date(2001, 4, 1), observed, "0000798354")]
        for day, old, new in ((date(2023, 6, 7), "FISV", "FI"), (date(2025, 11, 11), "FI", "FISV")):
            for conflict in (event(day, old), event(day, remove=new)):
                with self.subTest(day=day, old_admission=bool(conflict["symbol"])):
                    with self.assertRaisesRegex(ValueError, "FI"):
                        self.load([first, conflict], current)
        # A genuine admission beats the separate removal of the new line.
        day = date(2023, 6, 7)
        con = self.load([first, event(day, remove="FI"), event(day, "FI")], current)
        self.assertEqual(study.reconstruct_sp500_at_date(con, day), {"FI"})
        paramount = event(date(1994, 9, 29), "PARA", addedSecurity="Paramount Global")
        with self.assertRaisesRegex(ValueError, "PARA"):
            self.load([paramount, event(date(2025, 8, 7), "PARA")],
                      [member("PSKY", date(1994, 9, 30), observed, "2041610")])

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

    def test_later_psky_exit_preserves_earliest_observation_and_gap(self):
        base = event(date(1994, 9, 29), "PARA", addedSecurity="Paramount Global")
        first = date(2025, 12, 3)
        left, back = date(2026, 1, 15), date(2026, 3, 5)
        snapshot = member("PSKY", date(1994, 9, 30), first, "0002041610")
        changes = [base, event(left, remove="PSKY"), event(back, "PSKY")]
        con = self.load(changes, [snapshot])
        self.assertEqual(study.reconstruct_sp500_at_date(con, date(2008, 1, 1)), {"PARA"})
        with self.assertRaisesRegex(ValueError, "PARA"):
            study.reconstruct_sp500_at_date(con, date(2025, 10, 1))
        self.assertEqual(study.reconstruct_sp500_at_date(con, first), {"PSKY"})
        self.assertEqual(study.reconstruct_sp500_at_date(con, left), set())
        self.assertEqual(study.reconstruct_sp500_at_date(con, back), {"PSKY"})
        admitted = date(2025, 9, 1)
        con = self.load([*changes, event(admitted, "PSKY")], [snapshot])
        self.assertEqual(study.reconstruct_sp500_at_date(con, admitted), {"PSKY"})
        with self.assertRaisesRegex(ValueError, "PSKY"):
            self.load([base, event(first, remove="PSKY")], [snapshot])
        with self.assertRaisesRegex(ValueError, "PSKY"):
            self.load([base], [{**snapshot, "cik": None}])

    def test_unobserved_psky_needs_a_bounded_admission(self):
        base = event(date(1994, 9, 29), "PARA", addedSecurity="Paramount Global")
        snapshot = [member("STAY", FY, date(2026, 1, 1))]
        removal = event(date(2025, 9, 30), remove="PSKY")
        for changes in ([removal], [event(date(2025, 8, 6), "PSKY"), removal]):
            with self.subTest(changes=changes), self.assertRaisesRegex(ValueError, "PSKY"):
                self.load([base, *changes], snapshot)
        admitted = date(2025, 8, 7)
        con = self.load([base, removal, event(admitted, "PSKY")], snapshot)
        self.assertEqual(study.reconstruct_sp500_at_date(con, DAY), {"STAY", "PARA"})
        self.assertEqual(study.reconstruct_sp500_at_date(con, admitted), {"STAY", "PSKY"})
        self.assertEqual(study.reconstruct_sp500_at_date(con, date(2025, 9, 30)), {"STAY"})
        con = self.load([base], snapshot)
        self.assertEqual(study.reconstruct_sp500_at_date(con, admitted), {"STAY"})


def source():
    rows = universe(["STAY", "FUTURE", "OLD"], "NYSE", [FY], lambda s, d: DAY,
                    FY, FY, shape=lambda t, s, pe: {"priceToEarningsRatio": 5.0, "marketCap": 1e9})
    for row in rows["profile"]:
        row["cik"] = None
    rows["historical_sp500_constituent"] = [event(DAY + timedelta(days=1), "FUTURE", "OLD")]
    rows["sp500_constituent_history"] = [member("STAY", FY), member("FUTURE", DAY + timedelta(days=1))]
    for d in (DAY, EXIT, LAST):
        rows["stock_eod"] += [{"symbol": s, "date": d.isoformat(), "dateEpoch": ep(d)}
                              for s in ("STAY", "OLD", "FUTURE", "SPY")]
    return rows


def add_ratios(con, rows):
    """These lines already traded by year end, so each row is readable on its public day."""
    insert_rows(con, "ratios_cache", [(s, pe, end, public, public) for s, pe, end, public in rows])


class Reads(unittest.TestCase):
    def warehouse(self, rows):
        wh = Warehouse(rows)
        self.addCleanup(wh.con.close)
        return wh

    def fetch(self, rows):
        client = FakeClient(self.warehouse(rows))
        with contextlib.redirect_stdout(io.StringIO()):
            con = study.fetch_data(client, [DAY, EXIT])
        self.addCleanup(con.close)
        return con

    def test_actual_fetch_keeps_departed_names_and_does_not_read_current_again(self):
        con = self.fetch(source())
        self.assertEqual(study.reconstruct_sp500_at_date(con, DAY), {"STAY", "OLD"})
        self.assertEqual(study.screen_low_pe(con, DAY, {"STAY", "OLD", "UNLISTED"}),
                         [("OLD", 5.0, 1e9), ("STAY", 5.0, 1e9)])
        self.assertEqual(study.screen_low_pe(con, DAY, {"UNLISTED"}), [])

    def test_conflicting_profile_ids_abort(self):
        rows = source()
        rows["profile"] += [{"symbol": "OLD", "exchange": "NYSE", "cik": key} for key in ("01", "02")]
        with self.assertRaisesRegex(ValueError, "OLD"):
            self.fetch(rows)

    def test_fetch_cannot_silently_discard_an_undated_snapshot(self):
        rows = source()
        rows["sp500_constituent_history"].append(member("STAY", FY, fetchedAtEpoch=None))
        with self.assertRaisesRegex(ValueError, "fetchedAtEpoch"):
            self.fetch(rows)

    def test_reused_symbol_does_not_take_a_different_issuers_profile(self):
        rows = source()
        rows["historical_sp500_constituent"].append(
            event(date(1994, 9, 29), " PARA ", addedSecurity="Paramount Global"))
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
        add_ratios(con, [("OLD", 4, ep(FY) - 1, ep(DAY))])
        con.execute("UPDATE first_price SET first_epoch = ? WHERE symbol = 'OLD'", [ep(FY) - 1])
        self.assertEqual(study.screen_low_pe(con, DAY, {"OLD"}), [])

    def test_normalize_cik_and_keep_blank_ids_distinct(self):
        rows = source()
        for r, cik in zip(rows["profile"], [" 00017 ", "0", "17"]):
            r["cik"] = cik
        con = self.fetch(rows)
        self.assertEqual([s for s, _, _ in study.screen_low_pe(con, DAY, {"STAY", "FUTURE", "OLD"})],
                         ["FUTURE", "OLD"])

    def test_nonnumeric_profile_ids_leave_unrelated_names_eligible(self):
        rows = source()
        for r in rows["profile"]:
            r["cik"] = " N/A "
        con = self.fetch(rows)
        self.assertEqual([s for s, _, _ in study.screen_low_pe(con, DAY, {"STAY", "OLD"})],
                         ["OLD", "STAY"])
        for value in ("000", "-1", "1.0", "１２", "X42", "12345678901"):
            self.assertIsNone(study._cik(value), value)

    def test_dated_classes_group_in_both_screens_and_saved_holdings(self):
        rows = source()
        rows["sp500_constituent_history"] = [
            member("FUTURE", DAY + timedelta(days=1), EXIT, "22"), member("STAY", FY, EXIT, "22"),
            member("STAY", FY, DAY, " 00017 "), member("OLD", FY, DAY, "17")]
        saved, _ = self.run_cli(self.warehouse(rows), "both")
        first, second = saved["quarterly_returns"]
        for suffix in ("", "_ltp"):
            for period, book, expected in (
                    (first, "unbiased", [("OLD", "cik:17")]),
                    (first, "biased", [("FUTURE", "symbol:FUTURE"), ("STAY", "cik:17")]),
                    (second, "unbiased", [("FUTURE", "cik:22")]),
                    (second, "biased", [("FUTURE", "cik:22")])):
                holdings = period[book + "_book" + suffix]["holdings"]
                self.assertEqual([(h["symbol"], h["company"]) for h in holdings], expected)
        self.assertEqual(first["historical_screen_only"], 0)

    def test_dated_company_does_not_carry_across_reentry(self):
        rows = source()
        gap = DAY + timedelta(days=2)
        rows["historical_sp500_constituent"] = [event(gap, remove="OLD"), event(EXIT, "OLD")]
        rows["sp500_constituent_history"] = [
            member("STAY", FY, DAY, "17"), member("OLD", FY, DAY, "17"),
            member("STAY", FY, gap, "17"), member("OLD", FY, gap, "17"),
            member("STAY", FY, EXIT), member("OLD", EXIT, EXIT)]
        con = self.fetch(rows)

        def picks(day):
            return [s for s, _, _ in study.screen_low_pe(con, day, {"STAY", "OLD"})]

        self.assertEqual(picks(DAY + timedelta(days=1)), ["OLD"])
        self.assertEqual(picks(gap), ["OLD", "STAY"])
        self.assertEqual(picks(EXIT), ["OLD", "STAY"])

    def test_later_profile_does_not_relabel_a_previous_spell(self):
        rows = source()
        for row in rows["profile"]:
            row["cik"] = "17"
        rows["historical_sp500_constituent"] = [event(DAY + timedelta(days=1), remove="OLD"),
                                                event(EXIT, "OLD")]
        rows["sp500_constituent_history"] = [
            member("STAY", FY, DAY, "17"), member("OLD", FY, DAY),
            member("STAY", FY, EXIT, "17"), member("OLD", EXIT, EXIT, "17")]
        saved, _ = self.run_cli(self.warehouse(rows), "drop")
        first, second = saved["quarterly_returns"]
        for book in ("biased_book", "unbiased_book"):
            self.assertEqual([h["company"] for h in first[book]["holdings"]], ["symbol:OLD", "cik:17"])
            self.assertEqual([h["company"] for h in second[book]["holdings"]], ["cik:17"])

    def test_conflicting_profile_cannot_merge_names_before_first_observation(self):
        rows = source()
        for row in rows["profile"]:
            row["cik"] = "17"
        rows["sp500_constituent_history"] = [
            member("STAY", FY, EXIT, "17"), member("FUTURE", DAY + timedelta(days=1), EXIT, "22")]
        saved, _ = self.run_cli(self.warehouse(rows), "drop")
        first, second = saved["quarterly_returns"]
        for period, expected in ((first, ["symbol:FUTURE", "cik:17"]), (second, ["cik:22", "cik:17"])):
            self.assertEqual([h["company"] for h in period["biased_book"]["holdings"]], expected)

    def test_strict_reads_include_the_lag_lookups_and_reject_a_cut(self):
        class CutClient(FakeClient):
            def query(self, sql, **kw):
                if "FROM income_statement" in sql and kw.get("strict"):
                    raise ValueError("cut filing rows")
                return super().query(sql, **kw)

        wh = self.warehouse(source())
        with self.assertRaisesRegex(ValueError, "cut filing rows"), contextlib.redirect_stdout(io.StringIO()):
            study.fetch_data(CutClient(wh), [DAY, EXIT])

    def test_first_valid_price_after_fiscal_year_is_too_late(self):
        rows = source()
        rows["stock_eod"] = [r for r in rows["stock_eod"] if r["symbol"] != "OLD"]
        rows["stock_eod"].append({"symbol": "OLD", "date": "2020-01-01", "dateEpoch": ep(FY) + 86400})
        con = self.fetch(rows)
        self.assertEqual(study.screen_low_pe(con, DAY, {"STAY", "OLD"}), [("STAY", 5.0, 1e9)])

    def test_rank_companies_before_limit_and_filter_only_the_latest_readable_fy(self):
        names = [f"L{i:03}" for i in range(103)]
        # L000 and L001 share a company. L101 and L102 tie for the last place.
        ratios = [(s, 1 + min(i, 101) / 1000, ep(FY), ep(DAY)) for i, s in enumerate(names)]
        ratios += [("L002", 15, ep(FY) + 1, ep(DAY)), ("L003", 0, ep(FY) + 1, ep(DAY) + 1)]
        companies = [(s, "cik:1" if i < 2 else "symbol:" + s) for i, s in enumerate(names)]
        for order in (1, -1):
            con = self.fetch(source())
            add_ratios(con, ratios[::order])
            insert_rows(con, "first_price", [(s, ep(FY)) for s in names[::order]])
            insert_rows(con, "companies", companies[::order])
            got = study.screen_low_pe(con, DAY, set(names))
            self.assertEqual([s for s, _, _ in got], [names[0], *names[3:-1]])
            next_day = study.screen_low_pe(con, DAY + timedelta(days=1), set(names))
            self.assertEqual([s for s, _, _ in next_day], [names[0], *names[4:]])

    def test_return_contributors_match_each_book_and_method(self):
        con = self.fetch(source())
        for symbol in ("CAP", "NOENTRY", "MISSED"):
            con.execute("INSERT INTO current_sp500 VALUES (?)", [symbol])
            con.execute("INSERT INTO changes VALUES (?, ?, TRUE)", [symbol, FY])
            con.execute("INSERT INTO companies VALUES (?, ?)", [symbol, "symbol:" + symbol])
            add_ratios(con, [(symbol, 5, ep(FY), ep(DAY))])
            con.execute("INSERT INTO first_price VALUES (?, ?)", [symbol, ep(FY)])
        con.execute("DELETE FROM prices_cache")
        for symbol in ("CAP", "NOENTRY", "MISSED", "STAY", "FUTURE", "OLD", "SPY"):
            con.execute("INSERT INTO prices_cache VALUES (?, ?, ?)",
                        [symbol, ep(DAY) + 86400, 0.5 if symbol == "NOENTRY" else 10])
        for symbol, price in (("STAY", 5), ("FUTURE", 12), ("SPY", 10)):
            con.execute("INSERT INTO prices_cache VALUES (?, ?, ?)", [symbol, ep(EXIT) + 86400, price])

        calls = []

        class Fill:
            def fill(self, symbols, *args, **kwargs):
                calls.append(symbols)
                return {"OLD": 20, "CAP": 40}

        def period(method):
            with contextlib.redirect_stdout(io.StringIO()):
                return study.run_backtest(con, [DAY, EXIT], use_costs=False,
                                          ltp=Fill() if method != "drop" else None, exit_method=method)[0]

        drop, both, ltp = (period(m) for m in ("drop", "both", "ltp"))
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0], ["CAP", "FUTURE", "MISSED", "NOENTRY", "STAY", "OLD"])
        self.assertEqual(strip_ltp(both), drop)
        self.assertEqual(both["ltp_audit"]["unbiased"]["filled"], ["CAP", "OLD"])
        for name in ("biased", "unbiased"):
            self.assertEqual(both[name + "_book_ltp"], ltp[name + "_book"])
            for p in (drop, ltp):
                book = p[name + "_book"]
                self.assertEqual((book["screened"], book["entered"]), (5, 4))
                self.assertEqual(book["unusable_entry"], ["NOENTRY"])
                self.assertEqual(book["rejected_return"], ["CAP"] if p is ltp else [])
                missing = ["MISSED"] if p is ltp else ["CAP", "MISSED"] + (["OLD"] if name == "unbiased" else [])
                self.assertEqual(book["missing_exit"], missing)
                holdings = book["holdings"]
                expected = (["FUTURE"] if name == "biased" else ["OLD"] if p is ltp else []) + ["STAY"]
                self.assertEqual([r["symbol"] for r in holdings], expected)
                self.assertEqual([r["company"] for r in holdings], ["symbol:" + s for s in expected])
                self.assertEqual(len(holdings), p[name + "_count"])
                self.assertEqual(holdings[-1]["net_return"], -0.5)
                self.assertAlmostEqual(sum(r["net_return"] for r in holdings) / len(holdings),
                                       p[name + "_return"], places=10)
        self.assertEqual(both["survivorship_victims"], 1)
        self.assertEqual(ltp["unbiased_return"], 0.25)
        second = {**both, "entry": EXIT.isoformat(), "exit": "2020-10-01", "quarter": 3,
                  "spy_return": 0.02}
        summary = study.build_output([both, second])
        row = summary["quarterly_returns"][0]
        self.assertEqual(row["spy"], 0.0)
        self.assertEqual(row["unbiased"], -50.0)
        self.assertEqual(row["biased"], -15.0)
        self.assertEqual(row["unbiased_book_ltp"], ltp["unbiased_book"])
        self.assertEqual(row["biased_book"], drop["biased_book"])
        self.assertEqual(row["entry"], DAY.isoformat())
        self.assertEqual(row["exit"], EXIT.isoformat())

    def test_empty_books_have_no_imputed_losses(self):
        con = self.fetch(source())
        con.execute("DELETE FROM ratios_cache")
        for method in ("drop", "both", "ltp"):
            with contextlib.redirect_stdout(io.StringIO()):
                p, = study.run_backtest(con, [DAY, EXIT], offset_days=0, exit_method=method)
            for key in ("biased", "unbiased"):
                self.assertEqual(p[key + "_book"]["holdings"], [])
                self.assertEqual(p[key + "_count"], 0)
                self.assertEqual(p[key + "_return"], 0)

    def test_default_costs_apply_to_each_contributor_before_averaging(self):
        con = self.fetch(source())
        con.execute("""UPDATE metrics_cache SET marketCap = CASE symbol
                       WHEN 'STAY' THEN 1e9 WHEN 'OLD' THEN 2e9 ELSE 10e9 END""")
        con.execute("""UPDATE prices_cache SET adjClose = CASE
                       WHEN trade_epoch = ? THEN 10 WHEN symbol = 'STAY' THEN 11
                       WHEN symbol = 'OLD' THEN 6 ELSE 12 END""", [ep(DAY)])
        with contextlib.redirect_stdout(io.StringIO()):
            period, = study.run_backtest(con, [DAY, EXIT], offset_days=0, exit_method="drop")
        # Round trips cost 1%, 0.6% and 0.2% in the three tiers.
        for name, expected in (("biased", {"FUTURE": 0.198, "STAY": 0.09}),
                               ("unbiased", {"OLD": -0.406, "STAY": 0.09})):
            holdings = period[name + "_book"]["holdings"]
            self.assertEqual([r["symbol"] for r in holdings], list(expected))
            for row in holdings:
                self.assertAlmostEqual(row["net_return"], expected[row["symbol"]], places=10)
            self.assertAlmostEqual(period[name + "_return"], sum(expected.values()) / 2, places=10)

    def test_missing_spy_prices_block_partial_and_too_short_summaries(self):
        con = self.fetch(source())
        october = date(2020, 10, 1)
        dates = [DAY, EXIT, october, date(2021, 1, 1)]
        con.execute("INSERT INTO prices_cache VALUES ('SPY', ?, 10)", [ep(october)])
        with tempfile.TemporaryDirectory() as tmp, contextlib.redirect_stdout(io.StringIO()):
            dest = Path(tmp) / "summary.json"
            previous = {"quarterly_returns": [{"spy": 1.0}]}
            study.save_output(dest, previous, 1)
            for n in (2, 1, 0):
                periods = study.run_backtest(con, dates, offset_days=0, exit_method="drop")
                self.assertEqual([p["spy_return"] is None for p in periods], [False] * n + [True] * (3 - n))
                summary = study.build_output(periods)
                if n == 2:
                    self.assertEqual([p["entry"] for p in summary["quarterly_returns"]],
                                     [DAY.isoformat(), EXIT.isoformat()])
                else:
                    self.assertIn("error", summary)
                with self.assertRaises(ValueError):
                    study.save_output(dest, summary, 3)
                self.assertEqual(json.loads(dest.read_text()), previous)
                con.execute("DELETE FROM prices_cache WHERE symbol = 'SPY' AND trade_epoch = ?", [ep(dates[n])])

    def test_incomplete_or_unserializable_run_preserves_previous_output(self):
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "summary.json"
            baseline = {"quarterly_returns": [{"spy": 0.0}]}
            study.save_output(dest, baseline, 1)
            for result in ({"error": "No valid periods"}, {"quarterly_returns": []},
                           {"quarterly_returns": [{"spy": float("nan")}]}):
                with self.assertRaises(ValueError):
                    study.save_output(dest, result, 1)
                self.assertEqual(json.loads(dest.read_text()), baseline)
                self.assertEqual(list(Path(tmp).iterdir()), [dest])

    def run_cli(self, wh, mode):
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "summary.json"
            text = self.invoke_cli(FakeClient(wh), mode, dest)
            return json.loads(dest.read_text()), text

    def invoke_cli(self, client, mode, dest):
        with contextlib.redirect_stdout(io.StringIO()) as output, \
                patch.object(study, "generate_rebalance_dates", return_value=[DAY, EXIT, LAST]), \
                patch.object(study, "CetaResearch", return_value=client):
            args = ["backtest.py", "--output", str(dest), "--exit-method", mode, "--no-next-day", "--verbose"]
            if mode != "ltp":
                args.append("--no-costs")
            with patch("sys.argv", args):
                study.main()
            return output.getvalue()

    def test_inconsistent_exchange_coverage_preserves_previous_summary(self):
        class IncompleteClient(FakeClient):
            def query(self, sql, **kw):
                if "SELECT DISTINCT symbol, cik FROM profile" in sql and missing_profile:
                    sql += f" AND symbol <> '{missing_profile}'"
                if "SELECT symbol, exchange FROM profile" in sql and missing_exchange:
                    if missing_exchange == "all":
                        return b""
                    sql += f" AND symbol <> '{missing_exchange}'"
                return super().query(sql, **kw)

        wh = self.warehouse(source())
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "summary.json"
            previous = b'{"quarterly_returns": [{"spy": 1.0}]}\n'
            for missing_profile, missing_exchange in ((None, "all"), (None, "OLD"), ("OLD", None), ("STAY", "OLD")):
                with self.subTest(profile=missing_profile, exchange=missing_exchange):
                    dest.write_bytes(previous)
                    with self.assertRaisesRegex(ValueError, "exchange.*OLD"):
                        self.invoke_cli(IncompleteClient(wh), "drop", dest)
                    self.assertEqual(dest.read_bytes(), previous)

    def test_absent_profile_and_unsupported_exchange_stay_unread(self):
        rows = source()
        rows["profile"] = [r for r in rows["profile"] if r["symbol"] != "OLD"]
        for row in rows["profile"]:
            row["exchange"] = "UNKNOWN"
        saved, _ = self.run_cli(self.warehouse(rows), "drop")
        self.assertEqual(saved["lag_rule"]["counts"]["unread"], {"UNKNOWN": 2, "none": 1})
        for period in saved["quarterly_returns"]:
            for key in ("biased_book", "unbiased_book"):
                self.assertEqual(period[key]["holdings"], [])

    def test_one_sided_spy_returns_print_the_available_capture_and_save(self):
        wh = self.warehouse(source())
        for start, end, available, missing in ((10, 12, "Up", "Down"), (12, 10, "Down", "Up")):
            with self.subTest(available=available):
                wh.con.execute("UPDATE stock_eod SET adjClose = CASE dateEpoch WHEN ? THEN ? "
                               "WHEN ? THEN ? ELSE 11 END", [ep(DAY), start, ep(LAST), end])
                saved, text = self.run_cli(wh, "drop")
                self.assertEqual(len(saved["quarterly_returns"]), 2)
                for key in ("biased_vs_spy", "unbiased_vs_spy"):
                    self.assertEqual(saved[key][available.lower() + "_capture"], 100.0)
                    self.assertIsNone(saved[key][missing.lower() + "_capture"])
                self.assertEqual(text.count(available + " Capture: 100.0%"), 2)
                self.assertEqual(text.count(missing + " Capture: N/A"), 2)

    def test_cli_writes_one_snapshot_and_reproducible_audits(self):
        rows = source()
        last_old = EXIT - timedelta(days=2)
        # OLD's last trade is outside both sparse price windows. Only the
        # shared LTP lookup through the offline client can find it.
        rows["stock_eod"] = [r for r in rows["stock_eod"]
                             if (r["symbol"], r["dateEpoch"]) != ("OLD", ep(EXIT))]
        rows["stock_eod"].append({"symbol": "OLD", "date": last_old.isoformat(), "dateEpoch": ep(last_old)})
        wh = self.warehouse(rows)
        wh.con.execute("UPDATE stock_eod SET adjClose = IF(dateEpoch = ?, 8, 10) WHERE symbol = 'OLD'",
                       [ep(last_old)])
        runs = {mode: self.run_cli(wh, mode)[0] for mode in ("drop", "both", "ltp")}
        self.assertEqual(strip_ltp(runs["both"]), runs["drop"])
        self.assertEqual(runs["ltp"]["exit_method"], "ltp")
        self.assertEqual(runs["ltp"]["transaction_costs"], "0.1-0.5% per trade (size-tiered)")
        self.assertEqual(runs["both"]["transaction_costs"], "none")
        for mode, key, expected in (("both", "unbiased_book_ltp", -0.20), ("ltp", "unbiased_book", -0.21)):
            fill, = runs[mode]["ltp"]["fills"]
            self.assertEqual((fill["symbol"], fill["last_bar"], fill["ltp"]), ("OLD", last_old.isoformat(), 8))
            holding = runs[mode]["quarterly_returns"][0][key]["holdings"][0]
            self.assertEqual(holding["symbol"], "OLD")
            self.assertAlmostEqual(holding["net_return"], expected, places=10)
        self.assertEqual(runs["drop"]["quarterly_returns"][0]["unbiased_book"]["missing_exit"], ["OLD"])
        self.assertEqual(runs["both"]["membership"]["fetched_at"], ep(EXIT))
        self.assertEqual(runs["both"]["membership"]["members"], 2)
        self.assertEqual(runs["both"]["period"], "2020-04-01 to 2020-10-01 (2 quarters)")
        for period, audit in zip(runs["both"]["quarterly_returns"], runs["both"]["period_ltp_audit"]):
            for key in ("biased", "unbiased"):
                self.assertEqual(len(period[key + "_book_ltp"]["holdings"]), audit[key + "_count_ltp"])


if __name__ == "__main__":
    unittest.main()
