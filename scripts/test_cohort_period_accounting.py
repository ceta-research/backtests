#!/usr/bin/env python3
"""Offline cohort tests. Run each annual strategy with a late and a complete benchmark."""
import copy
from contextlib import redirect_stderr, redirect_stdout
from datetime import date
import io
import json
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest

import duckdb_threads  # noqa: F401

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import chart_utils
import metrics
import scan_results_invariant as scan
from test_data_checks import load_topic
import verify_floor_guard as gate

# Independent of the scanner and source gate. The first book has a missing exit in 2011.
BOOKS = {
    "altman-z": ("safe", "distress"),
    "asset-light": ("light", "heavy"),
    "income-quality": ("high",),
    "margin-expansion": ("expanding", "contracting", "consecutive"),
    "roe-dupont": ("quality_roe", "margin_driven"),
    "sustained-roic": ("sustained",),
}
AUDIT_TOPICS = ("altman-z", "asset-light", "roe-dupont")
LATE = (None, None, 0.0, -0.02, 0.04)
FULL = (0.03, -0.01, *LATE[2:])


def selected(topic, year):
    """2010 has no scores. The first book holds in 2011, 2013 and 2015, the second misses 2013."""
    if year == 2010:
        return {}
    first = year in (2011, 2013, 2015)
    second = year != 2013
    if topic == "margin-expansion":
        stocks = {"S": dict(bucket="stable", mcap=1e10)}
        if first:
            stocks["A"] = dict(bucket="expanding", yoy_improving=year == 2015, mcap=1e10)
        if second:
            stocks["B"] = dict(bucket="contracting", mcap=1e10)
        return stocks
    if topic == "roe-dupont":
        # In 2015 one name belongs to both books.
        return {s: dict(is_quality=s == "A", is_margin_driven=s == "B" or year == 2015,
                        is_leverage_driven=False, market_cap=1e10)
                for s in ("A", "B") if (first if s == "A" else second and year != 2015)}
    if topic == "sustained-roic":
        return {"A": (0.25, 4, "sustained", 1e10)} if first else {"B": (0.02, 0, "low", 1e10)}
    a, b = {"asset-light": ("asset_light", "asset_heavy"),
            "altman-z": ("safe", "distress"), "income-quality": ("high", "medium")}[topic]
    stocks = {"A": (3.5, a, 1e10)} if first else {}
    if second:
        stocks["B"] = (0.5, b, 1e10)
    return stocks


def run(topic, method="drop", benchmark=LATE, *, skip_year=None):
    """Run real book selection, filter, returns, both exit summaries and JSON construction."""
    mod = load_topic(topic)
    mod.CetaResearch = lambda **kw: SimpleNamespace(query=lambda *args, **kw: [])
    mod.fetch_data_via_api = lambda *a, **kw: SimpleNamespace(close=lambda: None)
    mod.generate_rebalance_dates = lambda *a, **kw: [date(y, 4, 1) for y in range(2010, 2017)]
    mod.get_benchmark_return = lambda con, sym, d, x, **kw: benchmark[d.year - 2011]
    selector = {"altman-z": "compute_z_scores", "asset-light": "compute_asset_light_scores",
                "margin-expansion": "screen_stocks", "roe-dupont": "compute_dupont"}.get(topic, "classify_stocks")
    setattr(mod, selector, lambda con, d, minimum: {} if d.year == skip_year else selected(topic, d.year))

    def price(con, symbol, d, **kw):
        if symbol == "A" and d.year == 2012:
            return None
        return 110 if d.year == 2016 else 100  # a held flat year in 2013

    mod.get_price = price
    mod.get_prices = lambda con, names, d, **kw: {s: price(con, s, d) for s in names}

    class Exits(mod.LtpExits):
        def fill(self, names, ep, xp, d, x, **kw):
            return {"A": 105} if d.year == 2011 else {}

    mod.LtpExits = Exits
    args = SimpleNamespace(exit_method=method, no_costs=True, no_next_day=False, verbose=False,
                           risk_free_rate=0.02, api_key=None, base_url=None)
    rows = []
    backtest = mod.run_backtest

    def record(*a, **kw):
        rows.extend(backtest(*a, **kw))
        return rows

    mod.run_backtest = record
    stdout, stderr = io.StringIO(), io.StringIO()
    with redirect_stdout(stdout), redirect_stderr(stderr):
        out = mod.run_single_exchange(args, preset_data=dict(exchanges=["OSL"], name="OSL"))
    return json.loads(json.dumps(out)), rows, stdout.getvalue(), stderr.getvalue()


class Accounting(unittest.TestCase):
    def test_late_benchmark(self):
        for topic, books in BOOKS.items():
            with self.subTest(topic=topic):
                drop, rows, stdout, stderr = run(topic)
                self.assertEqual([r["spy_return"] for r in rows], list(LATE))
                self.assertEqual([r["year"] for r in rows], list(range(2011, 2016)))
                self.assertEqual(rows[2][books[0] + "_return"], 0)
                for key, counts in zip(books, ([0, 0, 1, 0, 1], [1, 1, 0, 1, 1], [0, 0, 0, 0, 1])):
                    self.assertEqual([r[key + "_count"] for r in rows], counts)
                self.assertEqual(drop["cash_periods"], dict(zip(books, (3, 1, 4))))
                self.assertEqual(drop["invested_periods"], dict(zip(books, (2, 4, 1))))
                self.assertEqual((drop["total_rebalances"], drop["n_periods"], drop["unmeasured_periods"]), (5, 3, 2))
                self.assertTrue(drop["window_truncated"])
                self.assertEqual(drop["window_label"], "2013-2016 (benchmark ^OSEAX; 2 of 5 rebalances unmeasured; "
                                 "requested 2011-2016)")
                self.assertEqual((drop["requested_start"], drop["requested_end"]), ("2011-04-01", "2016-04-01"))
                self.assertEqual((drop["measured_start"], drop["measured_end"]), ("2013-04-01", "2016-04-01"))
                self.assertEqual(stderr.count("WARNING OSL:"), 1)
                self.assertIn("Measured window is 2013-2016, NOT 2011-2016", stderr)
                self.assertIn(drop["window_label"], stdout)
                self.assertIn("5 rebalances", stdout)
                self.assertEqual([r["year"] for r in drop["annual_returns"]], [2013, 2014, 2015])
                measured = load_topic(topic).build_output(rows[2:], "OSL", 0.02, 1)
                for key in ("annual_returns", "avg_stock_counts", "portfolios", "period", "decade_breakdown"):
                    self.assertEqual(drop[key], measured[key])

    def test_complete_benchmark(self):
        for topic, books in BOOKS.items():
            with self.subTest(topic=topic):
                result, rows, _, err = run(topic, benchmark=FULL)
                old = {key: sum(r[key + "_count"] == 0 for r in rows if r["spy_return"] is not None)
                       for key in books}
                self.assertEqual(result["cash_periods"], old)
                self.assertEqual(result["invested_periods"], {k: 5 - n for k, n in old.items()})
                self.assertEqual(result["window_label"], "2011-2016")
                self.assertFalse(result["window_truncated"])
                self.assertEqual(result["n_periods"], result["total_rebalances"])
                self.assertNotIn("WARNING", err)

    def test_both_books(self):
        for topic, books in BOOKS.items():
            with self.subTest(topic=topic):
                both, rows, _, err = run(topic, "both")
                self.assertNotIn(books[0] + "_count_ltp", rows[1])
                self.assertEqual(rows[0][books[0] + "_count_ltp"], 1)
                self.assertEqual(both["ltp"]["cash_periods_ltp"], dict(zip(books, (2, 1, 4))))
                self.assertEqual(both["ltp"]["invested_periods_ltp"], dict(zip(books, (3, 4, 1))))
                drop, ltp = run(topic)[0], run(topic, "ltp")[0]
                for field in ("cash_periods", "invested_periods"):
                    self.assertEqual(both[field], drop[field])
                    self.assertEqual(both["ltp"][field + "_ltp"], ltp[field])
                self.assertEqual(both["ltp"]["drop_portfolio"], both["ltp"]["ltp_portfolio"])
                self.assertEqual(err.count("WARNING OSL:"), 1)

    def test_short_and_gapped(self):
        for topic, books in BOOKS.items():
            with self.subTest(topic=topic):
                empty = load_topic(topic).build_output([], "OSL", 0.02, 1)
                self.assertEqual(empty["total_rebalances"], 0)
                self.assertIsNone(scan.cohort_problem(empty, books))
                for n in (0, 1, 2):
                    result = run(topic, benchmark=(None,) * (5 - n) + (0.03, 0.04)[:n])[0]
                    self.assertEqual(result["n_periods"], n)
                    self.assertIsNone(scan.cohort_problem(result, books))
                    if n == 0:
                        self.assertEqual(result["window_label"], "NO MEASURED PERIODS (requested 2011-2016; "
                                         "benchmark ^OSEAX prices none of it; all 5 rebalances unmeasured)")
                    self.assertEqual(result["cash_periods"], dict(zip(books, (3, 1, 4))))
                    self.assertEqual("error" in result, n < 2)
                    self.assertEqual("portfolios" in result, n == 2)
                gap, _, _, err = run(topic, "both", (0.03, None, 0.0, -0.02, 0.04))
                self.assertEqual(gap["n_periods"], 4)
                self.assertIsNone(scan.cohort_problem(gap, books))
                self.assertEqual(gap["window_label"], "2011-2016 (benchmark ^OSEAX; 1 of 5 rebalances unmeasured; "
                                 "requested 2011-2016)")
                self.assertEqual(gap["unmeasured_periods"], 1)
                self.assertEqual(err.count("WARNING"), 1)
                self.assertIn("1 of 5 rebalances unmeasured", err)
                self.assertIn("gap", err.lower())
                self.assertIn("2011-2016", err)
                self.assertNotIn("NOT 2011-2016", err)

    def test_required_count_and_zero_override(self):
        rows = [dict(a_count=1, a_count_ltp=0, b_count=0, entry="2011", exit="2012")]
        before = copy.deepcopy(rows)
        acct = metrics.cohort_period_accounting
        self.assertEqual(acct(rows, rows, ("a", "b"))["invested_periods"], dict(a=1, b=0))
        self.assertEqual(acct(rows, rows, ("a", "b"), ltp=True)["cash_periods_ltp"], dict(a=1, b=1))
        self.assertEqual(rows, before)
        with self.assertRaises(KeyError):
            acct(rows, rows, ("missing",))


class Consumers(unittest.TestCase):
    def test_chart_counts(self):
        entry = dict(portfolios={"expanding": {"cagr": 9}, "sp500": {"cagr": 5}}, benchmark_name="DAX",
                     annual_returns=[{"year": year, "spy": 1.0} for year in range(2013, 2016)],
                     cash_periods=dict(expanding=2), invested_periods=dict(expanding=3), total_rebalances=5)
        data = {"XETRA": entry}
        self.assertIsNone(gate.benchmark_rank_problem(data, "XETRA"))
        self.assertIsNone(chart_utils.leg_invested(entry))
        for invested, total, want in ((3, 5, "ahead"), (2, 5, "thin"), (2, 4, "ahead")):
            entry.update(invested_periods=dict(expanding=invested), total_rebalances=total,
                         cash_periods=dict(expanding=total - invested))
            self.assertEqual(chart_utils.portfolio_verdict(data, "XETRA", "expanding", "excess"), want)
            if want == "thin":
                lines = chart_utils.not_ranked_lines(data, ["XETRA"], [want], cohort="expanding")
                self.assertIn("2 of 5", lines[0])
        del entry["invested_periods"], entry["total_rebalances"]
        self.assertEqual(chart_utils.portfolio_verdict(data, "XETRA", "expanding", "excess"), "thin")


def with_cash(result, name, cash, suffix=""):
    """Change one cohort's counts without breaking their sum."""
    changed = copy.deepcopy(result)
    book = changed["ltp"] if suffix else changed
    book["cash_periods" + suffix][name] = cash
    book["invested_periods" + suffix][name] = changed["total_rebalances"] - cash
    return changed


class Scan(unittest.TestCase):
    def test_cash_bounds(self):
        for topic, books in BOOKS.items():
            # Only the 2011 exit changes under LTP. It is unmeasured on the late leg.
            for prices, primary, alternate in ((FULL, (3, 1, 4), (2, 1, 4)), (LATE, (1, 1, 2), (1, 1, 2))):
                result = run(topic, "both", prices)[0]
                for suffix, measured in (("", primary), ("_ltp", alternate)):
                    for name, low in zip(books, measured):
                        high = low + prices.count(None)
                        if suffix and prices == LATE and topic in AUDIT_TOPICS:
                            # The audit proves both books held in 2011 and the second also held in 2012.
                            high = 2 if name == books[0] else 1
                        for cash in range(len(prices) + 1):
                            with self.subTest(topic=topic, field=name + suffix, cash=cash, bounds=(low, high)):
                                problem = scan.cohort_problem(with_cash(result, name, cash, suffix), books)
                                self.assertEqual(problem is None, low <= cash <= high, problem)

    def test_unpriced_audit_zero(self):
        for topic in AUDIT_TOPICS:
            books = BOOKS[topic]
            result = run(topic, "both")[0]
            result["period_ltp_audit"][0][books[0] + "_count_ltp"] = 0
            # 2011 and 2014 are cash. Only 2012 lacks a survivor count.
            for cash in (1, 2, 3, 4):
                with self.subTest(topic=topic, cash=cash):
                    changed = with_cash(result, books[0], cash, "_ltp")
                    self.assertEqual(scan.cohort_problem(changed, books) is None, cash in (2, 3))

    def test_survivor_fields(self):
        for topic, books in BOOKS.items():
            result = run(topic, "both", FULL)[0]
            for suffix in ("", "_ltp"):
                field = books[0] + "_count" + suffix
                rows = result["annual_returns"]
                if suffix:
                    rows = result.get("period_ltp_audit", rows)
                row = rows[2]  # 2013 has a surviving holding in both books.
                self.assertEqual(row.pop(field), 1)
                with self.subTest(topic=topic, field=field, missing=True):
                    self.assertEqual(scan.cohort_problem(result, books) is None, bool(suffix))
                for value in (None, True, -1, 1.0, "1", 0):
                    with self.subTest(topic=topic, field=field, value=value):
                        row[field] = value
                        self.assertIsNotNone(scan.cohort_problem(result, books))
                with self.subTest(topic=topic, field=field):
                    row[field] = 2
                    self.assertIsNone(scan.cohort_problem(result, books))
                    row[field] = 0
                    corrected = with_cash(result, books[0], 3 if suffix else 4, suffix)
                    self.assertIsNone(scan.cohort_problem(corrected, books))
                row[field] = 1

    def test_measured_windows(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            expected = {}
            for topic in BOOKS:
                folder = root / topic / "results"
                folder.mkdir(parents=True)
                late = run(topic, "both")[0]
                full, periods, _, _ = run(topic, "drop", FULL)
                gap = run(topic, "ltp", (0.03, None, 0.0, -0.02, 0.04))[0]
                skipped = load_topic(topic).build_output(periods[:1] + periods[2:], "OSL", 0.02, 1)
                rows = late["annual_returns"]
                gapped = gap["annual_returns"]
                self.assertEqual(rows[0]["spy"], 0.0)
                records = dict(late=late, full=full, gap=gap, skipped=skipped)
                bad = dict(null_rows=dict(late, annual_returns=[None] * 3),
                           reverse=dict(late, measured_start="2017-04-01"),
                           reversed_request=dict(late, requested_start="2017-04-01"),
                           outside=dict(late, requested_end="2016-03-31"),
                           invalid_date=dict(late, requested_start="2011-02-29"),
                           wrong_span=dict(late, window_label="2011-2016"),
                           wrong_count=dict(late, window_label=late["window_label"].replace("2 of 5", "1 of 5")),
                           hidden_gap=dict(gap, window_label="2011-2016"),
                           unordered=dict(gap, annual_returns=[gapped[i] for i in (0, 2, 1, 3)]))
                name = BOOKS[topic][0]
                bad["contradictory_cash"] = with_cash(full, name, 0)
                if topic in AUDIT_TOPICS:
                    sparse = run(topic, "ltp", (None, None, 0.03, -0.02, None), skip_year=2012)[0]
                    records["sparse"] = sparse
                    audit = late["period_ltp_audit"]
                    bad["invalid_audit"] = dict(late, period_ltp_audit=None)
                    bad["no_audit"] = dict(late)
                    del bad["no_audit"]["period_ltp_audit"]
                    bad["priced_only"] = dict(late, period_ltp_audit=audit[2:])
                    bad["missing_interior"] = dict(late, period_ltp_audit=audit[:1] + audit[2:])
                    bad["extra_row"] = dict(late, period_ltp_audit=[*audit, audit[0]])
                    bad["short_ltp"] = dict(gap, period_ltp_audit=gap["period_ltp_audit"][1:])
                    for case, leg, index, year in (
                            ("duplicate_year", late, 1, 2011), ("before_start", late, 0, 2010),
                            ("missing_start", sparse, 0, 2012), ("past_end", sparse, -1, 2016),
                            ("missing_measured", sparse, 1, 2012)):
                        bad[case] = copy.deepcopy(leg)
                        bad[case]["period_ltp_audit"][index]["year"] = year
                    bad["bad_survivors"] = copy.deepcopy(late)
                    bad["bad_survivors"]["period_ltp_audit"][0][name + "_count_ltp"] = -1
                for name, index, field, value in (
                        ("null_price", 1, "spy", None), ("non_number", 0, "spy", "0"),
                        ("bool_price", 0, "spy", False), ("nan", 0, "spy", float("nan")),
                        ("infinite", 0, "spy", float("inf")), ("text_year", 1, "year", "2014"),
                        ("float_year", 1, "year", 2014.0), ("duplicate", 1, "year", 2013),
                        ("first_year", 0, "year", 2012), ("last_year", 2, "year", 2016)):
                    changed = copy.deepcopy(rows)
                    changed[index][field] = value
                    bad[name] = dict(late, annual_returns=changed)
                expected[topic] = list(records), list(bad)
                records.update(bad)
                for market, record in records.items():
                    record["universe"] = market
                (folder / "exchange_comparison.json").write_text(json.dumps(records))

            buf = io.StringIO()
            with redirect_stdout(buf):
                ok = scan.cohort_scan(root, strict=True)
            report = buf.getvalue()
            for topic, (valid, markets) in expected.items():
                path = f"{topic}/results/exchange_comparison.json"
                for market in valid:
                    self.assertIn(f"{path} {market}: checked", report)
                with self.subTest(topic=topic):
                    self.assertEqual([m for m in markets if f"COHORT FAIL {path} {m}:" not in report], [])
                    self.assertIn(f"cohorts {topic}: {len(valid)} checked, 0 legacy, 0 errors", report)
            self.assertFalse(ok)

    def test_inventory(self):
        self.assertEqual(scan.COHORTS, BOOKS)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for topic in BOOKS:
                folder = root / topic / "results"
                folder.mkdir(parents=True)
                result = run(topic, "both")[0]
                (folder / "returns_OSL.json").write_text(json.dumps(result))
            buf = io.StringIO()
            with redirect_stdout(buf):
                self.assertTrue(scan.cohort_scan(root, strict=True))
            for topic in BOOKS:
                self.assertIn(f"{topic}/results/returns_OSL.json OSL", buf.getvalue())

            def check(data, expected, strict=True):
                comparison.write_text(json.dumps(data))
                output = io.StringIO()
                with redirect_stdout(output):
                    self.assertEqual(scan.cohort_scan(root, strict=strict), expected, output.getvalue())
                return output.getvalue()

            topic = "sustained-roic"
            folder = root / topic / "results"
            comparison = folder / "exchange_comparison.json"
            result = run(topic, "both")[0]
            good = dict(OSL=result, PAR=dict(universe="PAR", error="No data"))
            self.assertIn("exchange_comparison.json PAR", check(good, True))
            for mode in ("drop", "ltp"):
                check(dict(OSL=run(topic, mode)[0]), True)
            legacy = copy.deepcopy(result)
            for key in ("n_periods", "invested_periods", "total_rebalances", "window_label",
                        "window_truncated", "measured_start", "measured_end", "requested_start",
                        "requested_end", "unmeasured_periods", "benchmark_first_date", "ltp", "exit_method"):
                legacy.pop(key)
            check(dict(OSL=legacy), True, strict=False)
            check(dict(OSL=legacy), False)
            for broken in (None, [], {}, dict(universe="OSL"), dict(universe="OSL", error="Lookup failed")):
                check(dict(OSL=broken), False)
            for key, value in (("n_periods", True), ("total_rebalances", 2), ("window_label", " "),
                               ("window_truncated", False), ("invested_periods", {}),
                               ("cash_periods", {"sustained": False}), ("ltp", {}),
                               ("ltp", dict(exit_method="both")), ("exit_method", "drop"), ("annual_returns", []),
                               ("measured_start", None), ("requested_end", None), ("unmeasured_periods", False)):
                with self.subTest(key=key):
                    check(dict(OSL=dict(result, **{key: value})), False)
            bad = copy.deepcopy(result)
            bad["ltp"]["invested_periods_ltp"]["sustained"] += 1
            check(dict(OSL=bad), False)
            check(dict(OSL=bad), False, strict=False)
            for n in (0, 1):
                short = run(topic, benchmark=(None,) * (5 - n) + (0.01,) * n)[0]
                check(dict(OSL=short), True)
                short["cash_periods"]["sustained"] += 1
                check(dict(OSL=short), False)
            comparison.write_text("{")
            with redirect_stdout(io.StringIO()):
                self.assertFalse(scan.cohort_scan(root, strict=True))
            comparison.unlink()
            (folder / "returns_OSL.json").unlink()
            with redirect_stdout(io.StringIO()):
                self.assertFalse(scan.cohort_scan(root, strict=True))


class SourceGuard(unittest.TestCase):
    def test_producer(self):
        filtered = '[p for p in periods if p["spy_return"] is not None]'
        append = "        periods.append({"
        for topic in BOOKS:
            src = (ROOT / topic / "backtest.py").read_text()
            self.assertFalse(gate.cohort_wiring(topic, src))
            for original, replacement in (
                    ("    periods = []", "    periods = [{}]"),
                    ("    return periods", f"    return {filtered}"),
                    ("    return periods", f"    periods = {filtered}\n    return periods"),
                    ("    return periods", f"    periods[:] = {filtered}\n    return periods"),
                    ("    return periods", f"    if periods:\n        return {filtered}\n    return periods"),
                    (append, "        if spy_ret is not None:\n    " + append),
                    (append, "        if spy_ret is None:\n            continue\n" + append),
                    (append, "        if not spy_ret:\n            continue\n" + append)):
                with self.subTest(topic=topic, replacement=replacement):
                    mutant = src.replace(original, replacement, 1)
                    self.assertNotEqual(mutant, src)
                    self.assertTrue(gate.cohort_wiring(topic, mutant))

    def test_nested_book_writes(self):
        for topic, books in BOOKS.items():
            src = (ROOT / topic / "backtest.py").read_text()
            for book, suffix, anchor in (("output", "", "    return output"),
                                         ("block", "_ltp", "    con.close()"),
                                         ('output["ltp"]', "_ltp", "    con.close()")):
                for field in ("cash_periods", "invested_periods"):
                    target = f'{book}["{field}{suffix}"]'
                    for statement, reject in (
                            (f'count = {target}["{books[0]}"]', False),
                            (f'{target}["{books[0]}"] = sum(p["{books[0]}_count"] == 0 for p in valid)', True),
                            (f'del {target}["{books[0]}"]', True),
                            (f'{target}.pop("{books[0]}")', True),
                            (f'{target}.update({books[0]}=1)', True)):
                        with self.subTest(topic=topic, statement=statement):
                            mutant = src.replace(anchor, f"    {statement}\n{anchor}", 1)
                            self.assertNotEqual(mutant, src)
                            self.assertEqual(bool(gate.cohort_wiring(topic, mutant)), reject, statement)

    def test_window_overwrites(self):
        for topic in BOOKS:
            src = (ROOT / topic / "backtest.py").read_text()
            for key in ("window_truncated", "unmeasured_periods", "measured_start", "measured_end",
                        "requested_start", "requested_end", "benchmark_symbol", "benchmark_first_date",
                        "benchmark_name"):
                with self.subTest(topic=topic, key=key):
                    # Write once in the builder and once in the runner. The display name belongs to the topic.
                    mutant = src.replace("    return output", f'    output["{key}"] = "other"\n    return output')
                    problems = gate.cohort_wiring(topic, mutant)
                    self.assertEqual(len(problems), 0 if key == "benchmark_name" else 2, problems)

    def test_wiring(self):
        self.assertFalse(gate.cohort_problems(ROOT))
        with tempfile.TemporaryDirectory() as tmp:
            self.assertTrue(gate.cohort_problems(Path(tmp)))
        for topic in BOOKS:
            src = (ROOT / topic / "backtest.py").read_text()
            for original, replacement in (
                    ("periods, valid, (", "valid, valid, ("),
                    ('p["spy_return"] is not None', 'p["spy_return"]'),
                    ("n = len(valid)", "periods = valid\n    n = len(valid)"),
                    (f'periods, valid, ("{BOOKS[topic][0]}",', 'periods, valid, ("other",'),
                    ("benchmark_symbol=benchmark_symbol, universe_name=universe_name",
                     "benchmark_symbol=benchmark_symbol, universe_name=universe_name, ltp=True"),
                    ("        **acct,", "        **{},"),
                    ("block.update(cohort_period_accounting", "dict(cohort_period_accounting"),
                    ("output[\"cash_periods\"], ltp=True", "output[\"cash_periods\"], ltp=False"),
                    ('"ltp": block', '"ltp": {}'),
                    ("    con.close()", '    output["ltp"] = {}\n    con.close()'),
                    ("    con.close()", '    block["cash_periods_ltp"] = {}\n    con.close()'),
                    ("    return output", '    output["cash_periods"] = {}\n    return output'),
                    ("    return output", '    output.update(invested_periods={})\n    return output')):
                with self.subTest(topic=topic, replacement=replacement):
                    self.assertIn(original, src)
                    mutant = src.replace(original, replacement, 1)
                    self.assertTrue(gate.cohort_wiring(topic, mutant))
        src = (ROOT / "metrics.py").read_text()
        for new in ("for p in valid)", 'for p in periods if p["spy_return"] is not None)'):
            mutant = src.replace("for p in periods)", new, 1)
            self.assertNotEqual(mutant, src)
            self.assertTrue(gate.cohort_helper_problems(mutant))


if __name__ == "__main__":
    unittest.main()
