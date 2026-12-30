"""Offline regression checks for local returns measured against the S&P 500 in USD.

Run from the root with python3 scripts/test_unranked_benchmarks.py. Render into
the chart recorder so a test can't replace a published PNG.
"""
import contextlib
import io
import json
from datetime import date
from pathlib import Path
import runpy
import sys
import tempfile
from unittest.mock import MagicMock, patch

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

from chart_record import ROOT, no_layout, recorded, run_topics
from test_build_output_synthetic import load
from test_data_checks import FakeClient
import benchmark_yield_audit as audit
import patch_chart_footers as footers
import data_utils as du
import duckdb
import verify_floor_guard as guard
import chart_utils as charts
from matplotlib.colors import to_hex


def check_rule():
    leg = {"portfolio": {"cagr": 12}, "spy": {"cagr": 8}}
    for key in ("SouthAfrica", "South Africa", "France", "Saudi Arabia", "Shenzhen", "NEW", "NEW_dom"):
        assert charts.own_index_verdict({key: leg}, key) == "no_index", key
    for key in ("JSE", "SHZ", "SAU", "KLS", "PAR", "JKT", "AMS", "BME", "WSE"):
        # A stale label can't supply a missing index. This holds for either sign and for ties.
        record = dict(leg, benchmark_name="Old local label")
        for gap in (4, 0, -4):
            assert charts.own_index_verdict({key: record}, key, excess=gap) == "no_index", key
    for key in ("NYSE_NASDAQ_AMEX", "US_MAJOR", "SHZ_SHH", "SHH+SHZ", "NSE", "Japan", "LSE_dom"):
        assert charts.own_index_verdict({key: leg}, key) == "ahead", key
        expected = "ahead" if key in ("US_MAJOR", "NYSE_NASDAQ_AMEX") else "cross_currency"
        assert charts.sp500_comparison_verdict({key: leg}, key, 8) == expected, key
    for stamp in ({"benchmark": {"symbol": "SPY"}}, {"benchmark_name": "S&P 500, USD"},
                  {"benchmark_symbol": "^GSPC"}, {"benchmark": "spy"}):
        assert charts.own_index_verdict({"NSE": dict(leg, **stamp)}, "NSE") == "no_index", stamp
    # Same-year series can override a stale local name on a mapped exchange.
    annual = [{"year": year, "spy": year % 10} for year in range(2010, 2020)]
    data = {"US": dict(leg, annual_returns=annual), "NSE": dict(leg, annual_returns=annual, benchmark_name="Sensex")}
    assert charts.own_index_verdict(data, "NSE") == "no_index"
    assert charts.own_index_verdict({"us": data["US"], "NSE": data["NSE"]}, "NSE") == "no_index"
    with patch.dict(charts.LOCAL_INDEX_BENCHMARKS, {"NEW": "LOCAL"}):
        assert charts.own_index_verdict({"NEW": dict(leg, benchmark="SPY")}, "NEW") == "no_index"
    assert charts.unranked_note(["jse", "JNB"]).count("South Africa") == 1
    for names, want in (([], ""), (["A"], "A"), (["A", "B"], "A and B"), (["A", "B", "C"], "A, B and C")):
        assert charts._join_names(names) == want, names
    # No market to name: no footer sentence.
    assert not any((charts.unranked_note([]), charts.usd_proxy_note([]), charts.not_ranked_lines({}, [], []),
                    charts.short_window_lines({}, []), charts.spy_mismatch_lines({}, [], 8),
                    charts.own_index_cagr_lines([], [])[1:]))
    assert charts.usd_clearance_line([], [], []) == "In USD, none clears it."
    with patch.dict(charts.LOCAL_INDEX_BENCHMARKS, {"SHZ": "SPY"}):
        assert charts.own_index_verdict({"SHZ": leg}, "SHZ") == "no_index"
    with patch.dict(charts.LOCAL_INDEX_BENCHMARKS, {"SHZ": "LOCAL"}):
        assert charts.own_index_verdict({"SHZ": leg}, "SHZ") == "ahead"
        assert charts.own_index_verdict({"SHZ": dict(leg, benchmark="SPY")}, "SHZ") == "no_index"


def check_local_indices():
    cases = [("MIL", "FTSEMIB.MI", "FTSE MIB", 0.12), ("TLV", "^TA125.TA", "TA-125", -0.07)]
    for exchanges in (None, [], ["UNKNOWN"], ["MIL", "TLV"], ["NYSE"], ["MIL", "JNB"],
                      ["JNB", "MIL"], ["TLV", "OTHER"], ["OTHER", "TLV"]):
        assert du.get_local_benchmark(exchanges) == ("SPY", "S&P 500")
    assert du.get_local_benchmark(["SHH", "SHZ"]) == ("000001.SS", "SSE Composite")
    assert audit.registry_symbol("MIL_JNB") == audit.registry_symbol("OTHER+TLV") == "SPY"
    assert footers.resolve({}, "MIL + JNB") is None
    assert footers.resolve({}, "PAR + TLV") is None
    assert footers.resolve({}, "SHZ + SHH") == "SSE Composite"
    entry, exit_ = date(2021, 1, 4), date(2022, 1, 4)
    with duckdb.connect() as con:
        con.execute("""CREATE TABLE prices_cache AS SELECT * FROM (VALUES
            ('SPY', DATE '2021-01-04', 100), ('SPY', DATE '2022-01-04', 125),
            ('FTSEMIB.MI', DATE '2021-01-04', 100), ('FTSEMIB.MI', DATE '2022-01-04', 112),
            ('^TA125.TA', DATE '2021-01-04', 100), ('^TA125.TA', DATE '2022-01-04', 93)
        ) t(symbol, trade_date, adjClose)""")
        for key, symbol, name, expected in cases:
            selected = du.get_local_benchmark([key])
            assert selected == (symbol, name) == du.get_local_benchmark([key, key])
            assert du.get_benchmark_return(con, selected[0], entry, exit_) == expected
            assert du.get_benchmark_return(con, selected[0], entry, date(2023, 1, 4)) is None
            leg = {"benchmark_symbol": None, "portfolio": {"cagr": 12}, "spy": {"cagr": 8}}
            du.record_benchmark(leg, [key], *selected)
            assert (leg["benchmark_symbol"], leg["benchmark_name"]) == selected
            assert charts.benchmark_label({key: leg}, key) == name
            assert charts.own_index_verdict({key: leg}, key) == "ahead"
    other = {}
    du.record_benchmark(other, ["SET"], "^SET.BK", "SET Index")
    assert other == {}


def check_event_calendar():
    # One different trading day per index makes the calendar observable as well as the symbol.
    mod = load("earnings-surprise")
    cases = [(["MIL"], "FTSEMIB.MI", 4), (["TLV"], "^TA125.TA", 5), (["SHZ", "SHH"], "000001.SS", 6)]
    mixed = [["MIL", "JNB"], ["JNB", "MIL"], ["PAR", "TLV"], ["MIL", "TLV"]]
    with duckdb.connect() as src, contextlib.redirect_stdout(io.StringIO()):
        src.execute("""CREATE TABLE profile AS SELECT ex AS symbol, ex AS exchange FROM
                       (VALUES ('MIL'), ('TLV'), ('JNB'), ('PAR'), ('SHH'), ('SHZ')) t(ex);
                       CREATE TABLE earnings_surprises AS
                       SELECT symbol, DATE '2020-01-01' + i::INT AS date, 1.1 AS epsActual, 1 AS epsEstimated
                       FROM profile CROSS JOIN range(50) t(i);
                       CREATE TABLE key_metrics(symbol VARCHAR, period VARCHAR, dateEpoch BIGINT, marketCap DOUBLE);
                       CREATE TABLE stock_eod AS SELECT symbol, DATE '2021-01-01' + n - 1 AS date, 100 AS adjClose
                       FROM (VALUES ('FTSEMIB.MI', 4), ('^TA125.TA', 5), ('000001.SS', 6), ('SPY', 7)) t(symbol, n)""")
        for exchanges, symbol, day in cases + [(pair, "SPY", 7) for pair in mixed]:
            with mod.fetch_data(FakeClient(src), exchanges, 0) as con:
                assert con.execute("SELECT benchmark FROM config").fetchone() == (symbol,), exchanges
                assert con.execute("SELECT trade_date FROM trading_days").fetchall() == [(date(2021, 1, day),)], exchanges


def check_writers():
    # Drive each CLI through its real metrics and JSON writer, with no warehouse or strategy run.
    cases = {"MIL": ("FTSEMIB.MI", "FTSE MIB", 12), "TLV": ("^TA125.TA", "TA-125", -7)}
    topics = (
        "52-week-high", "52-week-low", "dcf-discount", "dividend-coverage",
        "dividend-sustainability", "earnings-consistency", "earnings-yield", "equity-growth",
        "etf-concentration", "etf-crowding", "etf-rebalancing", "etf-underowned", "ev-ebitda",
        "fcf-compounders", "fcf-growth", "garp", "graham-net-net", "graham-number", "high-yield",
        "industry-leader", "interest-coverage", "low-debt", "low-pe", "low-vol-quality",
        "magic-formula", "market-share", "net-debt-ebitda", "oversold-quality", "owner-earnings",
        "pairs-zscore", "pe-mean-revert", "peg-ratio", "piotroski", "price-momentum",
        "price-to-book", "price-to-sales", "qarp", "small-cap", "small-value", "tangible-book",
        "trending-value", "working-capital",
    )
    with tempfile.TemporaryDirectory() as tmp:
        for i, topic in enumerate(topics):
            key = "TLV" if i % 2 else "MIL"
            symbol, name, pct = cases[key]
            mod = load(topic)
            path = Path(tmp, topic + ".json")
            method = "ltp" if topic == "pairs-zscore" else "drop"
            args = [topic, "--exchange", key, "--output", str(path), "--exit-method", method, "--frequency", "annual"]
            if topic == "52-week-high":
                args += ["--end-year", "2025"]
            rows = [{"portfolio_return": 0.0, "spy_return": pct / 100, "stocks_held": 0,
                     "rebalance_date": f"{year}-01-01", "exit_date": f"{year + 1}-01-01"} for year in range(2015, 2020)]
            with (patch.object(sys, "argv", args), patch.object(mod, "CetaResearch"),
                  patch.object(mod, "fetch_data_via_api") as fetch, patch.object(mod, "run_backtest", return_value=rows) as run,
                  contextlib.redirect_stdout(io.StringIO())):
                if topic in ("graham-net-net", "graham-number"):
                    mod.ccy_excluded = lambda *a, **kw: 0
                    mod.figure_check_block = lambda *a: {}
                if topic == "piotroski":
                    for year, row in enumerate(rows, 2015):
                        row.update(year=year, high_return=0.1, low_return=-0.1, all_return=0,
                                   high_count=5, low_count=5, all_count=10)
                if topic == "pairs-zscore":
                    for year, row in enumerate(rows, 2015):
                        row.update(year=year, pairs_formed=0, pairs_entered=0, pairs_with_trades=0,
                                   total_trades=0, same_company_pairs=0, pairs=[])
                    fetch.return_value = (MagicMock(), {})
                    mod.load_delist_bounds = lambda cr: {}
                    run.return_value = (rows, {})
                mod.main()
            assert run.call_args.kwargs["benchmark_symbol"] == symbol, topic
            result = json.loads(path.read_text())
            assert (result.get("benchmark_symbol"), result.get("benchmark_name")) == (symbol, name), topic
            assert charts.benchmark_legend({key: result}, key) == name, topic
            assert [r["spy"] for r in result["annual_returns"]] == [pct] * 5, topic


def check_legacy_proxies():
    annual = [{"year": year, "spy": year % 10} for year in range(2010, 2020)]
    old = {"annual_returns": [*annual[:-1], {"year": 2019, "spy": 8.5}], "comparison": {"excess_cagr": 1}}
    data = {"US_MAJOR": {"annual_returns": annual}, "MIL": old, "TLV": dict(old, benchmark_name="TA-125")}
    for key in ("MIL", "TLV"):
        short = {"US": {"annual_returns": annual[-5:]}, key: {"annual_returns": old["annual_returns"][-5:]}}
        assert charts.own_index_verdict(short, key, excess=1) == "no_index"
        assert charts.benchmark_legend({key: old}, key) == "S&P 500, USD"
        assert charts.benchmark_label(data, key) == "S&P 500"
        assert charts.own_index_verdict(data, key, excess=1) == "no_index"
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        results = root / "example" / "results"
        results.mkdir(parents=True)
        (results / "exchange_comparison.json").write_text(json.dumps(data))
        (results / "italy.json").write_text(json.dumps(dict(old, universe="MIL")))
        (results / "israel.json").write_text(json.dumps({"universe": "TLV", "benchmark_symbol": "SPY"}))
        (results / "stale.json").write_text(json.dumps(dict(old, universe="TLV", benchmark_name="TA-125")))
        (results / "summary.json").write_text(json.dumps({"exchanges": {"TLV": {"excess_cagr": -1}}}))
        fresh = dict(old, universe="TLV", benchmark_name="TA-125", annual_returns=[dict(a, spy=-3) for a in annual])
        (results / "new.json").write_text(json.dumps(fresh))
        assert list(audit.spy_fallbacks(root)) == [
            "example/results/exchange_comparison.json [MIL]", "example/results/exchange_comparison.json [TLV]",
            "example/results/israel.json [TLV]", "example/results/italy.json [MIL]", "example/results/stale.json [TLV]",
            "example/results/summary.json [TLV]"]
        rows = audit.audit(root)["example"]["rows"]
        assert [row["benchmark"] for row in rows] == ["SPY", "SPY"]
        (results / "exchange_comparison.json").write_text(json.dumps({"TLV": fresh}))
        report = audit.audit(root)["example"]
        assert not report["all_spy"] and not report["surviving_beats"]
        assert report["rows"][0]["benchmark"] == "^TA125.TA" and report["rows"][0]["adjusted"] is None


def check_guard():
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        results = root / "example" / "results"
        results.mkdir(parents=True)
        returns = [{"year": year, "spy": 5} for year in range(2010, 2020)]
        for name, record in {
            "returns_NEW.json": {"portfolio": {}, "ranked": True},
            "france_results.json": {"universe": "PAR", "comparison": {"ranked": True}, "excess_cagr": 2},
            "exchange_comparison.json": {"JSE": {"rank": 1}, "SHZ_SHH": {"rank": 2},
                                         "NYSE": {"rank": 3, "annual_returns": returns}},
            "returns_TAI.json": {"annual_returns": returns, "ranked": True},
            "other.json": {"exchanges": {"NSE": {"benchmark": "SPY", "comparison": {"verdict": "behind"}}}},
        }.items():
            (results / name).write_text(json.dumps(record))
        checked, bad = guard.benchmark_rank_problems(root)
        assert checked == 7 and len(bad) == 5, (checked, bad)
        for key in ("NEW", "PAR", "JSE", "NSE", "TAI"):
            assert any(f"[{key}]" in problem for problem in bad), (key, bad)
        # References must never leak between topics.
        other = root / "second" / "results"
        other.mkdir(parents=True)
        (other / "returns_TAI.json").write_text(json.dumps({"annual_returns": returns, "ranked": True}))
        assert guard.benchmark_rank_problems(root) == (checked + 1, bad)
        # Its US file sorts after the ranked market. File order mustn't affect the decision.
        (other / "returns_US_MAJOR.json").write_text(json.dumps({"annual_returns": returns}))
        count, problems = guard.benchmark_rank_problems(root)
        assert count == checked + 2 and len(problems) == len(bad) + 1
        assert "second/results/returns_TAI.json" in problems[-1], problems
    data = {"NEW": {"ranked": False, "excess_cagr": 1.0}}
    assert not guard.benchmark_rank_problem(data, "NEW")
    for verdict in ("win", "loss", "tie", "Ahead"):
        assert guard.benchmark_rank_problem({"NEW": {"verdict": verdict}}, "NEW"), verdict
    assert not guard.benchmark_rank_problem({"NEW": {"verdict": "no_index"}}, "NEW")
    assert guard.benchmark_style_problem() is None
    with patch.object(charts, "hatch_unranked", return_value=None):
        assert guard.benchmark_style_problem()
    with patch.object(charts, "unranked_note", return_value=""):
        assert guard.benchmark_style_problem()
    for verdict in ("own_index_verdict", "sp500_comparison_verdict"):
        with patch.object(charts, verdict, return_value="ahead"):
            assert guard.benchmark_rank_problem(data, "NEW"), verdict


def snapshot(fig):
    ax = fig.axes[0]
    vertical = any(getattr(container, "orientation", None) == "vertical" for container in ax.containers)
    labels = [t.get_text() for t in (ax.get_xticklabels() if vertical else ax.get_yticklabels())]
    bars = [(b.get_hatch(), to_hex(b.get_facecolor())) for b in ax.patches]
    return labels, bars, " ".join(" ".join(t.get_text() for t in fig.texts).split())


def check_charts():
    no_layout()
    excluded = {
        "low-debt": ("1_comparison_cagr.png", "2_comparison_drawdown.png"),
        "dividend-growth": ("3_comparison_cagr.png",),
        "rising-yield": ("1_comparison_cagr.png", "2_comparison_drawdown.png"),
        "graham-number": ("1_comparison_cagr.png", "2_comparison_excess.png"),
    }
    runs = run_topics([*excluded, "dogs-of-dow", "ev-ebitda", "margin-expansion",
                       "small-value", "roe-dupont"], snapshot)
    for topic, run in runs.items():
        assert not run["error"], (topic, run["error"])
    for topic, files in excluded.items():
        for name in files:
            labels, _, note = runs[topic]["figures"][name]
            assert "Not ranked against the S&P 500 in USD" in note, (topic, name, note)
            for market in (("France", "South Africa") if topic == "graham-number" else ("South Africa",)):
                assert market in note and not any(market in label for label in labels), (topic, name, market)
    for topic, files, markets in (
        ("dogs-of-dow", [f"global_{metric}_comparison.png" for metric in ("cagr", "drawdown", "sharpe")],
         ["Saudi Arabia", "South Africa", "Shenzhen"]),
        ("ev-ebitda", ["comparison_cagr.png", "comparison_drawdown.png"], ["Italy", "South Africa", "Israel"]),
        ("margin-expansion", ["1_comparison_cagr.png", "2_comparison_drawdown.png"], ["South Africa"]),
        ("small-value", ["comparison_sharpe.png"], ["South Africa"]),
    ):
        for name in files:
            labels, bars, note = runs[topic]["figures"][name]
            assert "Not ranked" in note and "USD" in note, (topic, name, note)
            assert len(labels) == len(bars) > len(markets)
            for market in markets:
                hits = [bar for label, bar in zip(labels, bars) if market in label]
                assert market in note and hits == [("//", "#9e9e9e")], (topic, name, market, hits)
            assert sum(bool(hatch) for hatch, _ in bars) == len(markets), (topic, name)
            if topic == "dogs-of-dow":
                assert all(hatch for hatch, _ in bars[-len(markets):]), name

    # DuPont draws one container per portfolio, then a solid benchmark for every row.
    for name, portfolios in (("1_comparison_cagr.png", 3), ("2_comparison_drawdown.png", 1)):
        labels, bars, note = runs["roe-dupont"]["figures"][name]
        assert "Not ranked against the S&P 500 in USD: South Africa." in note, (name, note)
        assert len(bars) == (portfolios + 1) * len(labels), name
        index = labels.index("South Africa (S&P 500*)")
        row = bars[index::len(labels)]
        assert row == [("//", "#9e9e9e")] * portfolios + [(None, "#9e9e9e")], (name, row)
        assert sum(bool(hatch) for hatch, _ in bars) == portfolios, name


def check_local_charts():
    no_layout()
    topics = ("52-week-high", "earnings-consistency", "ev-ebitda", "pe-compression", "owner-earnings")
    read = json.load

    def chart_text(fig):
        ax = fig.axes[0]
        legend = ax.get_legend()
        return (ax.get_title(), " ".join(t.get_text() for t in legend.get_texts()) if legend else "",
                " ".join(t.get_text() for t in fig.texts))

    def results(file, *args, **kwargs):
        data = read(file, *args, **kwargs)
        if Path(file.name).name == "exchange_comparison.json":
            for key, symbol, name in (("MIL", "FTSEMIB.MI", "FTSE MIB"), ("TLV", "^TA125.TA", "TA-125")):
                if key not in data:
                    continue
                leg = data[key]
                # P/E Compression writes the symbol under benchmark, the others under benchmark_symbol.
                field = "benchmark" if "benchmark" in leg else "benchmark_symbol"
                leg[field] = symbol if local else "SPY"
                leg["benchmark_name"] = name if local else "S&P 500"
                if local:
                    for row in leg["annual_returns"]:
                        row["spy"] = -3.0
        return data

    for local in (False, True):
        with patch.object(json, "load", results):
            runs = run_topics(topics, chart_text)
        for topic, run in runs.items():
            assert not run["error"], (topic, run["error"])
            israel = topic == "owner-earnings"
            region = "israel" if israel else "italy"
            expected = ("TA-125" if israel else "FTSE MIB") if local else "S&P 500"
            figures = run["figures"]
            for kind in ("cumulative_growth", "annual_returns"):
                name, = [f for f in figures if f.endswith(f"{region}_{kind}.png")]
                title, legend, footer = figures[name]
                growth = kind == "cumulative_growth"
                assert expected in title and expected in legend, (topic, name, title, legend)
                if local:
                    assert "S&P 500" not in title + legend and "USD" not in legend + footer, (topic, name, footer)
                elif growth:
                    assert "S&P 500, USD" in legend, (topic, name, legend)
                    if topic == "earnings-consistency":
                        assert "S&P 500 (SPY)" in title, title
                if topic == "pe-compression" or (topic == "ev-ebitda" and growth):
                    want = "returns and benchmark in EUR" if local else "returns in EUR, benchmark in USD"
                    assert want in footer, (topic, name, footer)
            if israel:
                note = figures["1_comparison_cagr.png"][2]
                if local:
                    assert "TA-125 in ILS" in note and "TLV roughly" not in note, note
                else:
                    assert "JSE, TLV and SAU have no local index data" in note and "TLV roughly 7.0%" in note, note


def check_roe_legend():
    # An unknown exchange comes first in both sort orders. The legend should still
    # show the normal portfolio colours used for the US row.
    charts_roe = runpy.run_path(str(Path(ROOT, "roe-dupont", "generate_charts.py")))

    def leg(cagr):
        metrics = {"cagr": cagr, "max_drawdown": -10}
        return {"portfolios": dict.fromkeys(("quality_roe", "margin_driven", "leverage_driven", "sp500"), metrics)}

    def with_legend(fig):
        handles = fig.axes[0].get_legend().legend_handles
        return snapshot(fig), [(h.get_hatch(), to_hex(h.get_facecolor())) for h in handles]

    data = {"AAA": leg(-1), "US_MAJOR": leg(8)}
    with recorded(with_legend) as figures:
        charts_roe["chart_comparison_cagr"](data)
        charts_roe["chart_comparison_drawdown"](data)
    for name in ("1_comparison_cagr.png", "2_comparison_drawdown.png"):
        (labels, bars, note), legend = figures[name]
        assert labels[0].startswith("AAA ") and "AAA" in note, (name, labels, note)
        assert bars[::2] == [("//", "#9e9e9e")] * (len(legend) - 1) + [(None, "#9e9e9e")], name
        assert legend == bars[1::2], (name, legend, bars)


def check_new_market():
    # A new fallback outside the generator's curated list must be visible even
    # when its return would have put it first in an ordinary sort.
    omitted = {
        "analyst-revision": ["3_exchange_comparison_t21.png"],
        "beat-streaks": ["3_exchange_comparison.png"],
        "earnings-surprise": ["1_comparison_car_t1.png", "2_comparison_car_t63.png"],
        "post-earnings-dip": ["3_exchange_comparison.png"],
        "pre-earnings": ["1_comparison_t10.png"],
        "upgrade-cluster": ["3_exchange_comparison.png"],
        "pairs-zscore": ["1_comparison_cagr.png"],
        "pairs-multi-pair": ["4_exchange_comparison.png"],
        "dividend-coverage": ["1_comparison_cagr.png"],
    }
    load = json.load

    def add_market(file, *args, **kwargs):
        data = load(file, *args, **kwargs)
        if Path(file.name).name == "exchange_comparison.json":
            us = data.get("US_MAJOR") or data["NYSE_NASDAQ_AMEX"]
            data["NEW"] = dict(us, universe="NEW", portfolio={**us.get("portfolio", {}), "cagr": 99})
        return data

    with patch.object(json, "load", add_market):
        runs = run_topics(["dogs-of-dow", *omitted], snapshot)
    for topic, run in runs.items():
        assert not run["error"], (topic, run["error"])
        for name in omitted.get(topic, []):
            labels, _, note = run["figures"][name]
            assert labels and not any("NEW" in label for label in labels), (topic, name, labels)
            assert "NEW" in note and "Not ranked" in note, (topic, name, note)
            if topic.startswith("pairs-"):
                assert "South Africa not ranked: unreliable price data" in note, (topic, note)
    labels, bars, note = runs["dogs-of-dow"]["figures"]["global_cagr_comparison.png"]
    assert "NEW" in note and "Not ranked" in note, note
    index = labels.index("NEW")
    assert index > 0 and bars[index] == ("//", "#9e9e9e"), (index, bars)


def check_event_files():
    # PEAD reads individual market files. Its comparison JSON is a superseded run.
    with tempfile.TemporaryDirectory() as tmp:
        chart = runpy.run_path(str(Path(ROOT, "pead", "generate_charts.py")))["chart_exchange_comparison"]
        for key in ("NEW", "NYSE_NASDAQ_AMEX"):
            record = {"car_metrics": {"positive": {"car_63d": {"mean": 1.0}}}}
            Path(tmp, f"pead_{key}.json").write_text(json.dumps(record))
        with patch.dict(chart.__globals__, RESULTS_DIR=tmp), recorded(snapshot) as figures:
            chart({}, tmp)
        labels, _, note = figures["3_global_exchange_comparison.png"]
        assert labels == ["US"] and "NEW" in note and "Not ranked" in note, (labels, note)


if __name__ == "__main__":
    check_local_indices()
    check_event_calendar()
    check_writers()
    check_legacy_proxies()
    check_rule()
    check_guard()
    check_charts()
    check_local_charts()
    check_roe_legend()
    check_new_market()
    check_event_files()
    print("PASS: benchmark eligibility, ranking guard and comparison charts")
