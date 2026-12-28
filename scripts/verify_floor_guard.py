#!/usr/bin/env python3
"""Static gates for the post-price stock-floor guard (blocker B005).

Runs alongside scripts/test_floor_guard.py. That harness proves behaviour on
synthetic data; this proves the change landed everywhere it was supposed to and
nowhere it wasn't.

Gates:
  1 COMPILE    every .py at the root and one folder down compiles
  2 IMPORT     every */backtest.py imports clean (catches NameError at module scope)
  3 CENSUS     every floor topic is guarded, and the no-floor topics are still
               no-floor (proof no floor was invented, which the task forbids);
               BUCKET_FLOOR topics get their own per-bucket guard check
  4 SCHEMA     every floor topic publishes per-period data
  5 HOLDINGS   no invested-branch holdings expression still reads the pre-filter list
  6 SCOPE      nothing outside */backtest.py and scripts/ is modified
  7 CASHCOUNT  cash is counted over `executed`, never over the metrics window
 7b COHORT     six annual strategies count both books over all executed rows
  8 ACCOUNTING every accounting dict takes its counts from period_accounting()
  9 DENOMINATOR no cash percentage divides by the metrics window
 10 BINDING    every period_accounting() call site actually imports the callee
 11 PROVENANCE the measured window has a reader, not just a writer
 12 CHARTS     chart inclusion gates on window_truncated too
 13 FUNNEL     every period record carries an entry-knowable, decodable funnel
 14 EXITDEFAULT the exit-method default lives only in data_utils; runners and
               every call into an exit_method signature pass the resolved method
 15 DATACHECKS  only DATA_CHECKS_TOPICS use the data checks (twin_key=, traded_only=,
               a None cap by keyword or position, a non-number MAX_SINGLE_RETURN, the new
               data_utils names), each of them has
               dropped MAX_SINGLE_RETURN only with check M at every market-cap floor, passes its
               DataChecks cfg (cfg=dc.cfg) to LtpExits, calls dc.hand after each filter_returns, and
               their committed results hold no data_checks block but mode "on" (on dc-3 or later, also
               nothing scripts/factor_review.py's problems() refuses, and no
               unexplained identical-bars pair in same_bars), none holds
               BCE-PY.TO in a period exiting on or after BCE_PY_FROM or a stale one-off entry in its
               dividend_streak block, and one whose cost_model
               states its turnover convention reproduces each row from its holdings_full
               (scripts/cost_conventions.py); where a topic's backtest.py writes that
               convention, each of its committed files with a cost_model states one; where it
               writes lag_rule, each of its committed data-checks files carries its version's
               block, unless scripts/lag_pins.json pins it, by its sha256, as a
               file from before the move; and a file or comparison node on ur-7 or later is cleared,
               by its bytes, in its topic's record of scripts/instrument_scan.py
 16 LAGRULE    every file that reads FY rows is in LAG_TOPICS (names its LagRule version, dates its
               caches with lag.load, writes the lag_rule block, keeps no 45-day lag and no
               filing_epoch or filing_date <= cut, nor < ?) or LAG_PENDING, and no listed
               name is stale; every backtest.py on the rule, a pairs topic's included, hands
               its run's rule to each fetch (lag=lag), and neither side swaps it (lag_swaps)
 17 BENCHZERO  no topic backtest fills a missing per-period benchmark return with 0.0
 18 BENCHRANK  no market without a local index or using SPY in another currency gets a verdict
 19 YIELD      every dividendYield backtest uses YieldHandling and reports its block, with no separate
               yield SQL in its live screen, or is listed in YIELD_PENDING
 20 FIRSTBAR   every backtest is in FIRST_BAR_TOPICS, on lag rule lr-3-listed, or in FIRST_BAR_EXEMPT, on lr-3 or on
               none; pairs_universe.py runs lr-3. Age limits use public_epoch.

Usage:  python3 scripts/verify_floor_guard.py
"""
import ast
import hashlib
import json
import pathlib
import re
import subprocess
import sys
import tempfile
from datetime import date

sys.path[:0] = [str(pathlib.Path(__file__).resolve().parent), str(pathlib.Path(__file__).resolve().parent.parent)]
import chart_utils   # noqa: E402  (gate 18)
import cost_conventions   # noqa: E402  (gate 15 on a results file that states its cost convention)
import data_utils   # noqa: E402  (gate 15's DATA_CHECKS names)
import factor_review   # noqa: E402  (gate 15 on results with a hand list)
from factor_review import held_symbols   # noqa: E402
from data_utils import LAG_RULES_BY_VERSION, LAG_RULES_V1, LagRule, get_local_benchmark   # noqa: E402  (gate 15 on lag-rule results)
from rebuild_comparison import lean   # noqa: E402  (gate 15 on a comparison's nodes)
from scan_results_invariant import COHORTS   # noqa: E402  (gate 7b)

ROOT = pathlib.Path(__file__).resolve().parent.parent
FLOOR_NAMES = ("MIN_STOCKS", "MIN_PORTFOLIO_STOCKS")
# One floor per BUCKET (several books per period): gate 3 checks the guard statically, the named
# test proves behaviour. Kept out of floor_topics, so gates 4/5/13 and test_floor_guard.py (one book,
# period_data/holdings/stocks_held records) don't apply. topic -> (floor value, why).
BUCKET_FLOOR_NAME = "MIN_BUCKET_STOCKS"
BUCKET_FLOOR = {
    "cash-conversion": (10, "four CCC books per period with per-track {t}_screened/_buyable/_count "
                            "records; behaviour proven by scripts/test_cash_conversion_floor.py"),
}

# Documented exemptions, each with the reason it cannot satisfy the generic gate.
SCHEMA_EXEMPT = {
    # Different record schema (start_date/n_stocks/msg), and its per-exchange
    # output goes through cli_utils.save_results, which writes a metrics JSON plus
    # results/returns_{exchange}.csv. period_results reaches JSON only on the
    # --global path. So a re-run-population scan reads per-period stocks_held from
    # results/returns_*.csv for this topic, not from a returns_*.json.
    "capex-efficiency": "per-period data lands in results/returns_*.csv, not JSON",
}
HOLDINGS_EXEMPT = {
    "capex-efficiency": "has no holdings key at all",
}
# Topics rerun in the B005 campaign: their results/ and charts/ data files are in scope.
RERUN_TOPICS = {"cyclical-timing", "asset-growth", "fcf-conversion", "cash-conversion", "graham-net-net",
                # wave 2
                "dogs-of-dow", "low-debt", "fcf-compounders", "fcf-yield", "price-to-sales",
                "revenue-accel", "dividend-growth", "deleveraging", "pe-mean-revert",
                "dividend-sustainability", "rising-yield", "graham-number",
                # wave 3
                "52-week-high", "dcf-discount", "defensive-quality",
                "pairs-fundamentals", "pairs-zscore", "pairs-multi-pair",
                # B005 stage B wave 3, Norway (OSL) leg only: rerun with --exit-method drop to
                # match the topic's other markets, which are not rerun (scripts/gate_legs/wave3_osl.json).
                # The install replaces results/returns_OSL.json, the OSL node of exchange_comparison.json
                # (oversold-quality also oversold_quality_osl.json) and the charts that draw Norway.
                "earnings-consistency", "etf-rebalancing", "etf-underowned", "ev-ebitda",
                "ev-ebitda-relative", "garp", "oversold-quality", "pe-compression", "peg-ratio",
                "price-momentum", "price-to-book", "relative-strength", "value-momentum"}
# Files outside */backtest.py and scripts/ that this change is allowed to touch.
SCOPE_ALLOW = {
    ".github/workflows/tests.yml",
    # requirements.txt names every package the scripts import.
    "requirements.txt",
    # The audit and topic backtests share the cause and handling of a wrong vendor dividend yield.
    "dividend_yield.py",
    # The live screens' shared runner: a backtest's own fetch and selector on one day, and the printing.
    "screens.py",
    "window_backtest.py",   # the shared period loop and leg reporting
    "pairs_screens.py",   # the three pairs topics' live screens: the backtest's own fetch and pairs for a year
    # The live screens run defensive-quality's, asset growth's and fcf-conversion's own fetch and screen.
    "defensive-quality/screen.py",
    "asset-growth/screen.py",
    "fcf-conversion/screen.py",
    # The live screen runs 52-week-high's own fetch and screen: ur-4, check M's floor and the tie order.
    "52-week-high/screen.py",
    # The live screen runs dividend-growth's own fetch and screen: ur-5, the streak rules and check M's floor.
    "dividend-growth/screen.py",
    # The live screen runs rising-yield's own fetch and screen: ur-6, lr-3-listed, the yield rule and check M's floor.
    "rising-yield/screen.py",
    # The live screens run dividend-sustainability's, price-to-sales' and dcf-discount's own fetch and screen.
    "dividend-sustainability/screen.py",
    "price-to-sales/screen.py",
    "dcf-discount/screen.py",
    "graham-number/screen.py",
    # The live screens run fcf-yield's and pe-mean-revert's own fetch and screen.
    "fcf-yield/screen.py",
    "pe-mean-revert/screen.py",
    # The live screens run cash-conversion's and dogs-of-dow's own fetch and screen.
    "cash-conversion/screen.py",
    "dogs-of-dow/screen.py",
    # Three live screens stopped on a lone f-string brace in their --cloud code before running anything,
    # and deleveraging's SQL read its own date alias in place of CURRENT_DATE.
    "deleveraging/screen.py",
    "low-debt/screen.py",
    "revenue-accel/screen.py",
    # The live screen runs high-yield-quality's own fetch and screen; its README lists it under Usage again.
    "high-yield-quality/screen.py",
    "high-yield-quality/README.md",
    # Nine live screens compared stock_eod's text date with CURRENT_DATE, which DuckDB refuses at bind;
    # pairs-multi-pair's template also broke on a brace in a comment and nested one window inside another.
    "quality-momentum/screen.py",
    "price-momentum/screen.py",
    "relative-strength/screen.py",
    "value-momentum/screen.py",
    "volume-confirmed-momentum/screen.py",
    "oversold-quality/screen.py",
    "pairs-fundamentals/screen.py",
    "pairs-zscore/screen.py",
    "pairs-multi-pair/screen.py",
    # The pairs screen keeps one line per company and price series, as the pairs backtests do.
    "pairs-screening/screen.py",
    "pairs-screening/README.md",
    # Ten live screens named a column or table the warehouse doesn't hold; fcf-compounders' FCF window took its
    # backtest's rule, and cyclical-timing's screen now runs its backtest's own fetch, signal and screen.
    "52-week-low/screen.py",
    "cyclical-timing/screen.py",
    "etf-concentration/screen.py",
    "industry-leader/screen.py",
    "fcf-compounders/screen.py",
    "price-to-book/screen.py",
    "small-value/screen.py",
    "pead/screen.py",
    "pre-earnings/screen.py",
    # Three live screens that take the year before from data_utils.prior_fy_sql, as industry-leader's does.
    "fcf-growth/screen.py",
    "market-share/screen.py",
    "working-capital/screen.py",
    "graham-net-net/screen.py",
    # Seven of those screens keep ordinary shares only (screen rules sr-1, in data_utils.py), and the
    # three whose --cloud runs run_screen_cloud need data_utils.py uploaded with them.
    "cloud_runner.py",
    # Screens whose --cloud didn't run in the cloud call cloud_runner.run_this_screen (the others are listed above).
    "analyst-revision/screen.py",
    "asset-light/screen.py",
    "dividend-coverage/screen.py",
    "ev-ebitda/screen.py",
    "ev-ebitda-relative/screen.py",
    "garp/screen.py",
    "graham-timing/screen.py",
    "high-yield/screen.py",
    "income-quality/screen.py",
    "interest-coverage/screen.py",
    "margin-expansion/screen.py",
    "net-debt-ebitda/screen.py",
    "pe-compression/screen.py",
    "peg-ratio/screen.py",
    "roe-dupont/screen.py",
    "sector-correlation/screen.py",
    "sector-momentum/screen.py",
    "sector-rotation/screen.py",
    "stock-split/screen.py",
    "sustained-roic/screen.py",
    # The Projects example uses the shared wrapper and fits the free plan.
    "examples/projects_example.py",
    # The root CLAUDE.md's gotchas no longer list those four screens as not parsing.
    "CLAUDE.md",
    # Determinism pass (2026-10-10): the cluster LAG's new tie-break changes what
    # same-day duplicate rows compare against; the note records that and the prod
    # check to run before publishing.
    "upgrade-cluster/RESULTS_PROVENANCE.md",
    # B005 stage A: these runners build the backtest command by hand, so --exit-method
    # has to be passed through or multi-exchange runs silently stay on drop exits.
    "piotroski/run_all_exchanges.py",
    "qarp/run_all_exchanges.py",
    "graham-net-net/run_all_exchanges.py",
    "graham-number/run_all_exchanges.py",
    "low-pe/run_all_exchanges.py",
    # Carries period_data through to the combined comparison so one glob covers
    # every topic's per-period book size.
    "magic-formula/run_all_exchanges.py",
    # Stage B prep: calls run_backtest directly, so it takes --exit-method and passes it.
    "52-week-low/run_concentration.py",
    # Stage B prep, B039: FMP files Mexico under MEX, so the preset, risk-free, mktcap and FX
    # maps key on MEX (BMV kept as an alias).
    "cli_utils.py",
    "costs.py",
    # Stage B prep: ^OSEAX is a total-return index, so the README's list of exceptions changes.
    "revenue-accel/README.md",
    # B005 follow-up: hosts entry_usable/entry_buyable/entry_buyable_prices, the
    # entry-knowable count the cash rule is now decided on. Root .py files match
    # none of the allow rules below, so without this entry the scope gate
    # rejects the fix's own dependency.
    "data_utils.py",
    # B005 follow-up: records the exit-side survivorship question that change
    # deliberately does NOT fix, so the decision is written down where the 66
    # guard comments point rather than living only in a commit message. B006
    # appends to it too (graham-timing's 0.0 benchmark substitution,
    # capex-efficiency's invented invested_periods).
    "DATA_QUALITY_ISSUES.md",
    # B005 stage B wave 1: LTP exits become the default and rerun topics get the listing rules,
    # so the public methodology changes with the code.
    "METHODOLOGY.md",
    # Wave 1 rerun: each rerun topic's README restates its results.
    "cyclical-timing/README.md",
    "asset-growth/README.md",
    "fcf-conversion/README.md",
    "cash-conversion/README.md",
    "graham-net-net/README.md",
    # The lag rule's topics say which rule their code and their committed results read.
    "low-pe/README.md",
    "piotroski/README.md",
    "ev-ebitda/README.md",
    "net-debt-ebitda/README.md",
    "earnings-yield/README.md",
    "peg-ratio/README.md",
    "yield-gap/README.md",
    "high-yield/README.md",
    "dividend-coverage/README.md",
    "interest-coverage/README.md",
    "income-quality/README.md",
    "magic-formula/README.md",
    "capex-efficiency/README.md",
    "price-to-book/README.md",
    "tangible-book/README.md",
    "small-value/README.md",
    "ev-ebitda-relative/README.md",
    "low-vol-quality/README.md",
    "owner-earnings/README.md",
    "altman-z/README.md",
    "asset-light/README.md",
    "roe-dupont/README.md",
    "graham-timing/README.md",
    "etf-concentration/README.md",
    "etf-crowding/README.md",
    "etf-rebalancing/README.md",
    "etf-underowned/README.md",
    "dcf-threshold/README.md",
    "price-momentum/README.md",
    "relative-strength/README.md",
    "value-momentum/README.md",
    "volume-confirmed-momentum/README.md",
    "quality-momentum/README.md",
    "small-cap/README.md",
    "earnings-consistency/README.md",
    "margin-expansion/README.md",
    "pe-compression/README.md",
    "sustained-roic/README.md",
    "52-week-low/README.md",
    "oversold-quality/README.md",
    "qarp/README.md",
    "equity-growth/README.md",
    "ocf-growth/README.md",
    "revenue-surprise/README.md",
    "sector-pe-compression/README.md",
    "sp500-survivorship/README.md",
    "analyst-revision/README.md",
    "beat-streaks/README.md",
    "earnings-surprise/README.md",
    "ma-arbitrage/README.md",
    "pead/README.md",
    "post-earnings-dip/README.md",
    "pre-earnings/README.md",
    "stock-split/README.md",
    "upgrade-cluster/README.md",
    "fcf-growth/README.md",
    "industry-leader/README.md",
    "market-share/README.md",
    "working-capital/README.md",
    # dcf-threshold's strategy card and live screen state the 16.7% DCF discount wording alongside its README.
    "dcf-threshold/STRATEGY_CARD.yaml",
    "dcf-threshold/screen.py",
    # capex-efficiency's merge carries each market's lag_rule block into its comparison.
    "capex-efficiency/merge_results.py",
    # Wave 2 rerun: the same for its topics (revenue-accel/README.md is listed above).
    "dogs-of-dow/README.md",
    "low-debt/README.md",
    "fcf-compounders/README.md",
    "fcf-yield/README.md",
    "price-to-sales/README.md",
    "dividend-growth/README.md",
    "deleveraging/README.md",
    "pe-mean-revert/README.md",
    "dividend-sustainability/README.md",
    "rising-yield/README.md",
    "graham-number/README.md",
    # The shared chart helpers: the growth axis (period_end_years) and the benchmark series.
    "chart_utils.py",
    # Regenerated comparison charts outside the rerun topics.
    "fcf-growth/charts/comparison_cagr.png",
    "low-pe/charts/comparison_cagr.png",
    "low-pe/charts/comparison_drawdown.png",
    "low-pe/charts/comparison_sortino.png",
    "low-pe/charts/comparison_capture.png",
    "net-debt-ebitda/charts/1_comparison_cagr.png",
    "net-debt-ebitda/charts/2_comparison_drawdown.png",
    "owner-earnings/charts/2_comparison_drawdown.png",
    "owner-earnings/charts/3_comparison_sharpe.png",
    "sustained-roic/charts/1_comparison_cagr.png",
    "sustained-roic/charts/2_comparison_drawdown.png",
    "volume-confirmed-momentum/charts/1_comparison_cagr.png",
    "volume-confirmed-momentum/charts/2_comparison_drawdown.png",
    "working-capital/charts/comparison_drawdown.png",
    "working-capital/charts/comparison_sharpe.png",
    # pairs-cointegration reads and writes its own results/, which hold the published pairs file.
    "pairs-cointegration/screen.py",
    "pairs-cointegration/results/cointegrated_pairs.csv",
    # B006: its CAGR chart gated on `cash_periods < total_periods`, comparing a
    # full-run cash count against the truncated metrics window, so a truncated
    # leg was read as 100%-cash and dropped from the chart with no trace. The
    # gate now compares against total_rebalances.
    "magic-formula/generate_charts.py",
    # A results file outside the rerun topics (RERUN_TOPICS covers theirs). It
    # is a positive control for scripts/scan_results_invariant.py that was
    # gitignored and present only in the author's tree, so the scan reported
    # "the scanner lost its teeth" on every other checkout. Force-added, copied
    # byte-for-byte and verified with cmp; no backtest produced it and no other
    # results file is modified. Gate 6 flagged it correctly before this entry
    # existed -- that is the gate working, and the exemption is deliberate.
    "volume-confirmed-momentum/results/vcm_osl.json",
    # The published India run etf-crowding's chart generator reads (etf-rebalancing's is in scope as a rerun topic's).
    "etf-crowding/results/returns_NSE.json",
    # The published runs' market files that pead's and beat-streaks' chart generators read.
    *(f"pead/results/pead_{leg}.json" for leg in (
        "NYSE_NASDAQ_AMEX", "NSE", "JPX", "TAI_TWO", "TSX_TSXV", "SHZ_SHH", "HKSE", "KSC", "OSL", "SET", "SIX",
        "STO")),
    "beat-streaks/results/beat_streaks_NSE.json",
    # B006: hosts the shared period_accounting/warn_if_truncated helper. Root
    # .py files match none of the allow rules below, so without this entry the
    # scope gate rejects its own dependency.
    "metrics.py",
    # B041: the three pairs topics' shared per-year universe and pair-level exits (a root .py file).
    "pairs_universe.py",
    # The Python API client, its README and the SQL query examples.
    "cr_client.py",
    "examples/resume_query.py",
    "examples/query_frame.R",
    "examples/query_frame.py",
    "README.md",
    # These passed the client a limit argument the API never applied.
    "beat-streaks/screen.py",
    "earnings-surprise/screen.py",
    "ma-arbitrage/screen.py",
    "post-earnings-dip/screen.py",
    "upgrade-cluster/screen.py",
    "earnings-yield/generate_share_links.py",
    "market-share/generate_share_links.py",
    "pairs-fundamentals/generate_share_links.py",
    "examples/code_execution_example.py",
    # Wave 3 rerun: each rerun topic's README restates its results.
    "52-week-high/README.md",
    "dcf-discount/README.md",
    "defensive-quality/README.md",
    "pairs-fundamentals/README.md",
    "pairs-zscore/README.md",
    "pairs-multi-pair/README.md",
    # B005 stage B wave 3, Norway drop-mode repairs: these two READMEs quote the Norway row the
    # repair changed (both legs are now marked truncated and too thin to test).
    "ev-ebitda/README.md",
    "garp/README.md",
    # B006: both carry their own copy of the per-exchange accounting block
    # rather than importing the topic's build_output, so the counting fix has to
    # land in them directly.
    "dogs-of-dow/run_all_exchanges.py",
    "interest-coverage/run_all_exchanges.py",
    # B006: records two defects found while reworking period counting that are
    # NOT counting bugs and that need their own re-run (graham-timing's 0.0
    # benchmark substitution, capex-efficiency's invented invested_periods).
    "DATA_QUALITY_ISSUES.md",
} | {
    # B006 presentation layer: each renders a cash percentage read from a
    # results JSON, so each needs total_rebalances as its denominator or it
    # shows 168% cash on a truncated leg. oversold-quality additionally drops a
    # workaround that filtered out rows with negative invested_periods.
    f"{t}/generate_charts.py"
    for t in ("52-week-high", "quality-momentum", "earnings-consistency",
              "price-momentum", "value-momentum", "cyclical-timing",
              "pairs-zscore", "relative-strength", "oversold-quality",
              "pairs-fundamentals", "pairs-multi-pair")
} | {
    # Same denominator fix, plus it now carries window_label through to the
    # arena summary.
    "nse_arena/framework.py",
}


def topics():
    return sorted(p.parent.name for p in ROOT.glob("*/backtest.py"))


def window_call(tree, caller, target):
    """The adapter's return of the shared runner, so the gates follow the code it actually runs."""
    for fn in tree.body:
        if isinstance(fn, ast.FunctionDef) and fn.name == caller:
            for stmt in fn.body:
                if isinstance(stmt, ast.Return) and isinstance(stmt.value, ast.Call) and (
                        ast.unparse(stmt.value.func) == f"window_backtest.{target}"):
                    return stmt.value


def with_window_run(tree, shared=None):
    """Include the shared run in a caller's floor, holdings, funnel and data-checks gates."""
    if not window_call(tree, "run_backtest", "run_periods"):
        return tree
    if shared is None:
        shared = ast.parse((ROOT / "window_backtest.py").read_text())
    return ast.Module(body=tree.body + shared.body, type_ignores=[])


def parse(topic):
    return with_window_run(ast.parse((ROOT / topic / "backtest.py").read_text()))


def floors(tree):
    out = {}
    for n in tree.body:
        if isinstance(n, ast.Assign):
            for t in n.targets:
                if isinstance(t, ast.Name) and t.id in FLOOR_NAMES:
                    if isinstance(n.value, ast.Constant):
                        out[t.id] = n.value.value
    return out


def filter_vars(tree):
    out = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
            f = node.value.func
            nm = f.id if isinstance(f, ast.Name) else getattr(f, "attr", None)
            if nm == "filter_returns":
                t = node.targets[0]
                if isinstance(t, ast.Tuple) and isinstance(t.elts[0], ast.Name):
                    out.add(t.elts[0].id)
                elif isinstance(t, ast.Name):
                    out.add(t.id)
    return out


BUYABLE_FNS = ("entry_buyable", "entry_buyable_prices")


def buyable_vars(tree):
    """Names bound from an entry_buyable*() call -- the entry-knowable count."""
    out = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign) and isinstance(node.value, ast.Call):
            f = node.value.func
            nm = f.id if isinstance(f, ast.Name) else getattr(f, "attr", None)
            if nm in BUYABLE_FNS:
                out.update(t.id for t in node.targets if isinstance(t, ast.Name))
    return out


def guard_hits(tree):
    """Operator-agnostic: any Compare of an entry-buyable count against a floor
    constant. Catches graham-timing's inverted `>=` and sector-*'s
    MIN_PORTFOLIO_STOCKS without a separate rule for either. One rule now covers
    all 66 topics, including qarp/low-pe, which used to need their own.

    Anchored on the BOUND NAME, not on `len(...)`: len() of the post-filter book
    is now the DEFECT, not the fix -- see lookahead_hits."""
    fl, bv = floors(tree), buyable_vars(tree)
    return [(n.lineno, n.left.id, c.id)
            for n in ast.walk(tree)
            if isinstance(n, ast.Compare) and isinstance(n.left, ast.Name)
            and n.left.id in bv
            for c in n.comparators
            if isinstance(c, ast.Name) and c.id in fl]


def lookahead_hits(tree):
    """The DEFECT form: a floor compared against len() of the POST-FILTER book.

    filter_returns drops names for a missing EXIT price and for a realised
    return above max_single_return. A cash decision read off that count uses
    exit-date information at the rebalance date, and it resolves the flattering
    way: a period the strategy really held and really lost is rewritten as a
    flat 0.0%. Any such compare is a regression -- including in qarp/low-pe,
    where the post-price book is the inline `returns`/`held` list rather than a
    filter_returns binding."""
    fl, fv = floors(tree), filter_vars(tree)
    names = fv | {"returns", "held", "clean", "clean_returns"}
    return [(n.lineno, n.left.args[0].id, c.id)
            for n in ast.walk(tree)
            if isinstance(n, ast.Compare) and isinstance(n.left, ast.Call)
            and isinstance(n.left.func, ast.Name) and n.left.func.id == "len"
            and n.left.args and isinstance(n.left.args[0], ast.Name)
            and n.left.args[0].id in names
            for c in n.comparators
            if isinstance(c, ast.Name) and c.id in fl]


def bucket_guard_hits(tree, expected):
    """(guard linenos, problems) for a BUCKET_FLOOR topic.

    A guard compares `b[...]` with the floor, `b` bound to an expression holding an
    entry_buyable_prices() call (a dict comprehension, which buyable_vars can't see). Any other
    operand compared with the floor must be a published `*_buyable` count (build_output's
    p[f"{t}_buyable"]); track_data[name]["count"] or cnt is the post-filter book (B005)."""
    probs = []
    val = next((n.value.value for n in tree.body
                if isinstance(n, ast.Assign) and isinstance(n.value, ast.Constant)
                and any(isinstance(t, ast.Name) and t.id == BUCKET_FLOOR_NAME for t in n.targets)),
               None)
    if val != expected:
        probs.append((0, f"{BUCKET_FLOOR_NAME} is {val}, not {expected}"))
    bound = {t.id for n in ast.walk(tree) if isinstance(n, ast.Assign)
             and any(isinstance(c, ast.Call) and isinstance(c.func, ast.Name)
                     and c.func.id == "entry_buyable_prices" for c in ast.walk(n.value))
             for t in n.targets if isinstance(t, ast.Name)}
    guards = []
    for n in ast.walk(tree):
        if not isinstance(n, ast.Compare):
            continue
        ops = [n.left] + n.comparators
        if not any(isinstance(o, ast.Name) and o.id == BUCKET_FLOOR_NAME for o in ops):
            continue
        for o in ops:
            if isinstance(o, ast.Name) and o.id == BUCKET_FLOOR_NAME:
                continue
            if isinstance(o, ast.Subscript) and isinstance(o.value, ast.Name) and o.value.id in bound:
                guards.append(n.lineno)
            elif not (isinstance(o, ast.Subscript) and "buyable" in ast.unparse(o.slice)):
                probs.append((n.lineno, f"{ast.unparse(o)} compared with {BUCKET_FLOOR_NAME} "
                                        "is not an entry-buyable count"))
    if not guards:
        probs.append((0, f"no entry_buyable_prices() count compared with {BUCKET_FLOOR_NAME}"))
    return guards, probs


def _slot_names(elt, i):
    """Names appearing in slot `i` of a built (sym, entry, exit, mcap) tuple."""
    if isinstance(elt, ast.Tuple) and len(elt.elts) > i:
        return {n.id for n in ast.walk(elt.elts[i]) if isinstance(n, ast.Name)}
    return set()


def _one_level_sources(tree, names):
    """Expand `x` to the names on the right of a local `x = <expr>`.

    One level only. It is enough to see through `xp = exit_prices.get(sym)`,
    and it stops well short of dragging in half the function.
    """
    out = set(names)
    for n in ast.walk(tree):
        if (isinstance(n, ast.Assign) and len(n.targets) == 1
                and isinstance(n.targets[0], ast.Name)
                and n.targets[0].id in names):
            out |= {m.id for m in ast.walk(n.value) if isinstance(m, ast.Name)}
    return out


def _builders(tree, name):
    """Every construction site of `name`, as (element expr, [gating conditions])."""
    sites = []
    for node in ast.walk(tree):
        # form 1:  name = [ <elt> for <t> in ... if <cond> ]
        if isinstance(node, ast.Assign) and any(
                isinstance(t, ast.Name) and t.id == name for t in node.targets):
            v = node.value
            if isinstance(v, (ast.ListComp, ast.GeneratorExp, ast.SetComp)):
                sites.append((v.elt, [c for g in v.generators for c in g.ifs]))
        # form 2:  if <cond>: name.append(<elt>)
        if isinstance(node, ast.If):
            for inner in ast.walk(node):
                if (isinstance(inner, ast.Call)
                        and isinstance(inner.func, ast.Attribute)
                        and inner.func.attr == "append"
                        and isinstance(inner.func.value, ast.Name)
                        and inner.func.value.id == name and inner.args):
                    sites.append((inner.args[0], [node.test]))
    return sites


def provenance_hits(tree):
    """The look-ahead the BOUND NAME cannot see.

    guard_hits anchors on `buyable < MIN_STOCKS`, so it accepts the guard
    whatever `buyable` was counted from. But sector-rotation, sector-momentum
    and graham-timing build their symbol_data EXIT-FILTERED:

        symbol_data = [(sym, entry.get(sym), exit.get(sym), mcap.get(sym))
                       for sym in symbols
                       if entry.get(sym) and exit.get(sym)]     # <-- exit slot

    Counting THAT with entry_buyable() restores the exit-conditioned cash rule
    in full, with `buyable` still the bound name and every other gate green.
    That is why entry_buyable_prices(symbols, entry_map) exists as a separate
    helper for those three: it takes the entry map explicitly and cannot be fed
    an exit-filtered collection by accident.

    So: resolve the collection handed to entry_buyable(), and flag it if any
    condition gating its elements reads a name that feeds the tuple's EXIT slot
    and not its ENTRY slot. Subtracting the entry-slot names is what keeps the
    shared loop variable `sym` from flagging every comprehension ever written.
    """
    hits = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                and node.func.id in BUYABLE_FNS and node.args):
            continue
        if node.func.id == "entry_buyable_prices":
            continue          # takes the entry price map directly; nothing to resolve
        arg = node.args[0]
        if not isinstance(arg, ast.Name):
            continue
        for elt, conds in _builders(tree, arg.id):
            entry_side = _one_level_sources(tree, _slot_names(elt, 1))
            exit_only = _one_level_sources(tree, _slot_names(elt, 2)) - entry_side
            if not exit_only:
                continue
            for c in conds:
                used = {n.id for n in ast.walk(c) if isinstance(n, ast.Name)}
                bad = sorted(used & exit_only)
                if bad:
                    hits.append((node.lineno, arg.id, bad))
    return hits


# ---------------------------------------------------------------------------
# The entry funnel (gate 13). See the block comment above period_state() in
# data_utils.py for what the three fields mean and why min_stocks is one of them.
FUNNEL_KEYS = ("screened", "entry_buyable", "min_stocks")
# Names that hold the POST-FILTER book. Reading any of them into an
# entry-knowable field reintroduces B005 INSIDE the field built to audit it,
# which is strictly worse than not having the field: the artifact would then
# assert an exit-conditioned count as entry-knowable. filter_vars() adds each
# topic's own filter_returns binding on top of these.
EXIT_CONDITIONED = {"clean", "clean_returns", "returns", "held", "net_returns",
                    "skipped"}


def period_dicts(tree):
    """Every appended dict literal that is a per-period record.

    Anchored on `stocks_held`, the one key all 66 topics' records share --
    including capex-efficiency, whose records land in a CSV rather than JSON and
    whose other keys (start_date/n_stocks/msg) match nothing else.
    """
    for node in ast.walk(tree):
        if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                and node.func.attr == "append" and node.args
                and isinstance(node.args[0], ast.Dict)):
            d = node.args[0]
            if any(isinstance(k, ast.Constant) and k.value == "stocks_held"
                   for k in d.keys):
                yield d


def funnel_hits(tree):
    """Every way a period record's entry-funnel fields can be wrong.

    Four separate checks, because they fail independently:

    PRESENCE.    All three keys, in EVERY record of a floor topic -- cash
                 branches included. Not optional-when-unknown: cli_utils'
                 save_results derives its CSV header from period_results[0],
                 so a key missing from the first record is missing from the
                 whole file. Null carries "not measured"; absence carries
                 nothing.
    PROVENANCE.  `entry_buyable` must be None, a name bound from an
                 entry_buyable*() call, or a direct call to one. Anything else
                 is a hand-rolled count that no other gate inspects.
    FLOOR.       `min_stocks` must be the topic's floor CONSTANT, never a
                 literal. A literal 10 sitting beside a MIN_STOCKS that someone
                 later changes to 12 is the classic stale duplicate.
    TAINT.       Neither entry-knowable field may read the post-filter book.
                 This is what stops `"entry_buyable": len(clean)`.

    Plus null monotonicity: a record that never screened cannot know how many
    of the names it never screened were buyable.

    The ORDERING invariant (stocks_held <= entry_buyable <= screened) is a
    property of values, not of syntax, so it is not checkable here. It is
    asserted on real records by S7 in scripts/test_floor_guard.py and on the
    committed corpus by scripts/scan_results_invariant.py.
    """
    fl, bv = floors(tree), buyable_vars(tree)
    tainted = filter_vars(tree) | EXIT_CONDITIONED
    out = []
    for d in period_dicts(tree):
        vals = {k.value: v for k, v in zip(d.keys, d.values)
                if isinstance(k, ast.Constant)}
        missing = [k for k in FUNNEL_KEYS if k not in vals]
        if missing:
            out.append((d.lineno, f"period record is missing {missing}"))
            continue
        ms = vals["min_stocks"]
        if not (isinstance(ms, ast.Name) and ms.id in fl):
            out.append((d.lineno, f"min_stocks is {ast.unparse(ms)}, not this "
                                  f"topic's floor constant {sorted(fl)}"))
        eb = vals["entry_buyable"]
        if not ((isinstance(eb, ast.Constant) and eb.value is None)
                or (isinstance(eb, ast.Name) and eb.id in bv)
                or (isinstance(eb, ast.Call) and isinstance(eb.func, ast.Name)
                    and eb.func.id in BUYABLE_FNS)):
            out.append((d.lineno, f"entry_buyable is {ast.unparse(eb)}, not None "
                                  "and not an entry_buyable*() count"))
        for key in ("screened", "entry_buyable"):
            used = {n.id for n in ast.walk(vals[key]) if isinstance(n, ast.Name)}
            bad = sorted(used & tainted)
            if bad:
                out.append((d.lineno, f"{key} reads the POST-FILTER book {bad}; "
                                      "that count is exit-conditioned (B005)"))
        sc = vals["screened"]
        if (isinstance(sc, ast.Constant) and sc.value is None
                and not (isinstance(eb, ast.Constant) and eb.value is None)):
            out.append((d.lineno, "screened is None but entry_buyable is not; "
                                  "a period that never screened cannot know "
                                  "how many names were buyable"))
    return out


# ---------------------------------------------------------------------------
# The exit-method default (gate 14). data_utils.DEFAULT_EXIT_METHOD is the one
# place it lives, so stage B's flip to ltp is a one-line change. One detector
# per way of breaking that.
EXIT_METHOD_VALUES = ("drop", "ltp", "both")
SUBPROCESS_FNS = ("run", "Popen", "call", "check_call", "check_output")
# Runners that never name the exit method: their children run the data_utils
# default, so a flip reaches them unedited. Void once the file names it.
FORWARD_EXEMPT = {
    "scripts/batch_rerun_diff.py": "takes no --exit-method; children run the data_utils default",
    "scripts/test_cloud_run_size.py": "its child is a stub backtest.py that prints its arguments",
}


def exit_default_hits(tree):
    """(lineno, why) for an exit-method default set anywhere but data_utils."""
    out = []
    for n in ast.walk(tree):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute):
            kw = {k.arg: k.value for k in n.keywords}
            if n.func.attr == "add_argument" and any(
                    isinstance(a, ast.Constant) and a.value == "--exit-method" for a in n.args):
                d = kw.get("default")
            elif n.func.attr == "set_defaults" and "exit_method" in kw:
                d = kw["exit_method"]
            else:
                continue
            if d is None or ast.unparse(d).split(".")[-1] != "DEFAULT_EXIT_METHOD":
                out.append((n.lineno, f"--exit-method default is "
                                      f"{ast.unparse(d) if d is not None else 'unset'}, "
                                      "not data_utils.DEFAULT_EXIT_METHOD"))
        elif (isinstance(n, (ast.Assign, ast.AnnAssign)) and isinstance(n.value, ast.Constant)
              and n.value.value in EXIT_METHOD_VALUES):
            targets = n.targets if isinstance(n, ast.Assign) else [n.target]
            # `mod.DEFAULT_EXIT_METHOD = ...` patches the one source (a test simulating the flip).
            if any(isinstance(t, (ast.Name, ast.Attribute))
                   and "exit_method" in ast.unparse(t).lower()
                   and not (isinstance(t, ast.Attribute) and t.attr == "DEFAULT_EXIT_METHOD")
                   for t in targets):
                out.append((n.lineno, f"hardcodes {ast.unparse(n)}"))
    return out


def topic_run_backtest_calls(tree):
    """run_backtest calls bound to a topic's backtest module by a static import."""
    names, mods = set(), set()
    for n in ast.walk(tree):
        if isinstance(n, ast.ImportFrom):
            if (n.module or "").split(".")[-1] == "backtest":
                names |= {a.asname or a.name for a in n.names if a.name == "run_backtest"}
            mods |= {a.asname or a.name for a in n.names if a.name == "backtest"}
        elif isinstance(n, ast.Import):
            mods |= {a.asname or a.name for a in n.names if a.name.split(".")[-1] == "backtest"}
    return [n for n in ast.walk(tree) if isinstance(n, ast.Call) and (
        (isinstance(n.func, ast.Name) and n.func.id in names)
        or (isinstance(n.func, ast.Attribute) and n.func.attr == "run_backtest"
            and ast.unparse(n.func.value) in mods))]


def exit_method_calls(tree):
    """(call, positional index or None) for each call into an exit_method signature: an
    imported topic run_backtest, or an in-module call (main -> run_single -> run_backtest)."""
    local = {}
    for n in ast.walk(tree):
        if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)):
            pos = [a.arg for a in n.args.posonlyargs + n.args.args]
            if "exit_method" in pos:
                local[n.name] = pos.index("exit_method")
            elif any(a.arg == "exit_method" for a in n.args.kwonlyargs):
                local[n.name] = None
    imported = topic_run_backtest_calls(tree)
    return [(n, None) for n in imported] + [
        (n, local[n.func.id]) for n in ast.walk(tree)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
        and n.func.id in local and not any(n is c for c in imported)]


def implicit_exit_calls(tree):
    """(lineno, why) for a call that leaves the method to the signature default or a literal."""
    out = []
    for n, idx in exit_method_calls(tree):
        v = next((k.value for k in n.keywords if k.arg == "exit_method"), None)
        if v is None and idx is not None and len(n.args) > idx:
            v = n.args[idx]
        if v is None:
            out.append((n.lineno, f"calls {ast.unparse(n.func)} without exit_method=; the "
                                  "signature's default decides, not data_utils.DEFAULT_EXIT_METHOD"))
        elif isinstance(v, ast.Constant):
            out.append((n.lineno, f"calls {ast.unparse(n.func)} with exit_method={ast.unparse(v)}, "
                                  "not the resolved method"))
    return out


def spawns_topic_backtest(tree):
    """True for a runner: it shells out to `sys.executable ... backtest.py`."""
    nodes = list(ast.walk(tree))
    return (any(isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
                and n.func.attr in SUBPROCESS_FNS and ast.unparse(n.func.value) == "subprocess"
                for n in nodes)
            and any(isinstance(n, ast.Constant) and isinstance(n.value, str)
                    and n.value.endswith("backtest.py") for n in nodes)
            and any(isinstance(n, ast.Attribute) and ast.unparse(n) == "sys.executable"
                    for n in nodes))


def forward_hits(tree):
    """(lineno, why) for a runner that does not forward --exit-method unconditionally.

    A condition counts when it tests the method against a method name (`!= "drop"`): that
    omits the flag for a real method. gate_ltp.py's `default` run omits it on purpose.
    """
    parent = {c: p for p in ast.walk(tree) for c in ast.iter_child_nodes(p)}
    sites, out = [], []
    for n in ast.walk(tree):
        if not (isinstance(n, ast.Constant) and n.value == "--exit-method"):
            continue
        p = parent.get(n)
        if isinstance(p, ast.Call) and isinstance(p.func, ast.Attribute) and p.func.attr == "add_argument":
            continue   # a declaration, not a forward
        sites.append(n)
    if not sites:
        return [(0, "builds child commands but never forwards --exit-method")]
    for n in sites:
        p = parent.get(n)
        if isinstance(p, (ast.List, ast.Tuple)):
            i = p.elts.index(n)
            nxt = p.elts[i + 1] if i + 1 < len(p.elts) else None
            if nxt is None or isinstance(nxt, ast.Constant):
                out.append((n.lineno, "forwards --exit-method "
                                      f"{ast.unparse(nxt) if nxt is not None else 'with no value'}, "
                                      "not the resolved method"))
        while p is not None and not isinstance(p, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Module)):
            if isinstance(p, (ast.IfExp, ast.If)) and any(
                    isinstance(c, ast.Constant) and c.value in EXIT_METHOD_VALUES
                    for c in ast.walk(p.test)):
                out.append((n.lineno, "forwards --exit-method only under a condition, so "
                                      "otherwise the child's own default decides"))
                break
            p = parent.get(p)
    return out


# ---------------------------------------------------------------------------
# Data checks dc-1 to dc-4 (gate 15). They replace filter_returns' 200% return cap one topic at a time,
# each at its own rerun: a topic opts in by joining DATA_CHECKS_TOPICS with its number of
# market-cap floors. The cap may go only where check M reads every floor (cap_used): without M an
# inflated market cap lets a name into the book whose return only the cap used to drop (SOS, ZEST).
DATA_CHECKS_TOPICS = {"deleveraging": 1, "cyclical-timing": 2, "defensive-quality": 1, "asset-growth": 1,
                      "fcf-conversion": 1, "52-week-high": 1, "dividend-growth": 1, "rising-yield": 1}
# BCE-PY.TO stands in for BCE's common line (ur-2's keep list), but from 2026 its series is a preferred's price: a
# committed data-checks file may not hold it in a period that exits on or after this day.
BCE_PY_FROM = "2026-01-01"
# From ur-7 on, a data-checks topic's results file passes only with a clean entry in its topic's record of
# scripts/instrument_scan.py, by the file's own bytes.
UR_VERSION = re.compile(r"ur-([1-9][0-9]*)")
UR_SCAN_FROM = 7
INSTRUMENT_RECORD = "instrument_scan/legs.json"
# The names a topic can take dc-3 or a later version from: its run writes the same_bars block
DC_CONFIG_NAMES = tuple(n for n in vars(data_utils) if re.fullmatch(r"DATA_CHECKS_(V\d+|BY_VERSION)", n))
DC_SAME_BARS = tuple(n for n in DC_CONFIG_NAMES if n not in ("DATA_CHECKS_V1", "DATA_CHECKS_V2"))
DC_NAMES = (*DC_CONFIG_NAMES, "FACTOR_HAND", "FACTOR_HAND_V4", "FILL_HAND", "DataChecks",
            "clean_price_cache", "mark_nvdr_twins", "load_cap_check", "load_splits", "empty_cap_check",
            "window_backtest", "checked_metrics_sql", "cap_used_sql", "CAP_FAIL_TEST", "nvdr_twins_sql",
            "apply_cap_rule", "cap_check_sql", "stale_repeat_sql",
            "SAME_BARS_MIN_WINDOWS", "same_bars_twin", "same_bars_pairs")
DC_KWARGS = ("twin_key", "traded_only")
RAW_FLOOR = re.compile(r"\bmarketCap\s*>\s*\?")
USED_FLOOR = re.compile(r"\bcap_used\s*>\s*\?")


def _callee(call):
    f = call.func
    return f.id if isinstance(f, ast.Name) else getattr(f, "attr", None)


def dc_uses(tree):
    """(lineno, what) for every use of the data-checks surface in a module."""
    out = []
    for n in ast.walk(tree):
        if isinstance(n, ast.Name) and n.id in DC_NAMES:
            out.append((n.lineno, n.id))
        elif isinstance(n, ast.Attribute) and n.attr in DC_NAMES:
            out.append((n.lineno, n.attr))
        elif isinstance(n, ast.alias) and n.name in DC_NAMES:
            out.append((n.lineno, f"import {n.name}"))
        elif isinstance(n, ast.ImportFrom) and n.module == "window_backtest":
            out.append((n.lineno, "from window_backtest"))
        elif isinstance(n, ast.keyword) and n.arg in DC_KWARGS:
            out.append((n.lineno, f"{n.arg}="))
        elif (isinstance(n, ast.keyword) and n.arg == "max_single_return"
              and isinstance(n.value, ast.Constant) and n.value.value is None):
            out.append((n.lineno, "max_single_return=None"))
        elif (isinstance(n, (ast.Assign, ast.AnnAssign)) and n.value is not None
              and any(isinstance(x, ast.Name) and x.id == "MAX_SINGLE_RETURN"
                      for x in (n.targets if isinstance(n, ast.Assign) else [n.target]))
              and not (isinstance(n.value, ast.Constant) and type(n.value.value) in (int, float))):
            out.append((n.lineno, "MAX_SINGLE_RETURN set to a non-number"))
        elif (isinstance(n, ast.Call) and _callee(n) == "filter_returns" and len(n.args) >= 3
              and isinstance(n.args[2], ast.Constant) and n.args[2].value is None):
            out.append((n.lineno, "filter_returns positional None"))
    return out


def writes_turnover(tree):
    """True for a backtest.py that writes a turnover key into its cost_model: its results state their cost
    convention (scripts/cost_conventions.py)."""
    for n in ast.walk(tree):
        if not isinstance(n, ast.Dict):
            continue
        for k, v in zip(n.keys, n.values):
            if isinstance(k, ast.Constant) and k.value == "cost_model" and any(
                    isinstance(d, ast.Dict) and any(isinstance(x, ast.Constant) and x.value == "turnover" for x in d.keys)
                    for d in ast.walk(v)):
                return True
    return False


def writes_lag_rule(tree):
    """True for a backtest.py that writes a lag_rule key into a dict: its results carry its lag rule's block
    (data_utils.LagRule)."""
    return any(isinstance(n, ast.Dict) and any(isinstance(k, ast.Constant) and k.value == "lag_rule" for k in n.keys)
               for n in ast.walk(tree))


def lag_block(exchanges, rows, us_dated, version="lr-1", unread=None,
              held_to_first_bar=0, no_bars=0, late_lines=None):
    """The version's results block for these exchanges and counts."""
    return LagRule(LAG_RULES_BY_VERSION[version], exchanges=exchanges, rows=rows, us_dated=us_dated,
                   unread=unread, held_to_first_bar=held_to_first_bar, no_bars=no_bars, late_lines=late_lines).block()


def lag_results_problem(res):
    """Check the version's rule, markets, counts and any lines held to a late first bar."""
    b = res.get("lag_rule")
    if not isinstance(b, dict) or not isinstance(b.get("markets"), dict) or not isinstance(b.get("counts"), dict):
        return "no lag_rule block with its markets and counts: the topic's backtest.py writes one (rerun the leg)"
    v = b.get("version")
    cfg = LAG_RULES_BY_VERSION.get(v) if isinstance(v, str) else None
    if cfg is None:
        return f"lag_rule version {b.get('version')!r}: none of {sorted(LAG_RULES_BY_VERSION)}"
    markets, rows, dated = list(b["markets"]), b["counts"].get("rows"), b["counts"].get("us_filing_dated")
    count = lambda x: type(x) is int and x >= 0
    unread, rule = b["counts"].get("unread"), LagRule(cfg)
    if rule.per_row:
        if markets != sorted(markets) or not set(markets) <= rule.known():
            return f"lag_rule markets {markets}: {cfg['version']} lists entries of its own, by name"
        if not (isinstance(unread, dict) and all(count(n) for n in unread.values())
                and count(rows) and sum(unread.values()) <= rows):
            return f"lag_rule counts {b['counts']}: unread is whole numbers by exchange, at most rows in all"
        readable = rows - sum(unread.values())
        if set(unread) & rule.known() or bool(markets) != bool(readable) or (count(dated) and dated > readable):
            return (f"lag_rule counts {b['counts']} for {markets}: unread names only exchanges {cfg['version']} has no "
                    "entry for, the markets are those of the readable rows (rows less unread), and us_filing_dated "
                    "is at most those")
    else:
        try:
            rule.days(markets)
        except ValueError as e:
            return f"lag_rule markets: {e}"
    held, missing, late = b["counts"].get("held_to_first_bar"), b["counts"].get("no_bars"), b.get("late_lines")
    if cfg.get("first_bar"):
        if not (count(held) and count(missing) and held + missing <= readable):
            return "lag_rule held_to_first_bar and no_bars must be whole counts totalling at most rows less unread"
        if not isinstance(late, list) or len(late) > held:
            return "lag_rule late_lines must be a list of at most held_to_first_bar entries"
        previous = ""
        for line in late:
            if not (isinstance(line, dict) and set(line) == {"symbol", "first_bar"}
                    and isinstance(line["symbol"], str) and previous < line["symbol"]):
                return "lag_rule late_lines must list each symbol once, in order, with its first_bar"
            previous = line["symbol"]
            day = line["first_bar"]
            try:
                valid = date.fromisoformat(day).isoformat() == day and day >= cfg["late_from"]
            except (TypeError, ValueError):
                valid = False
            if not valid:
                return f"lag_rule late_lines first_bar must be a date on or after {cfg['late_from']}"
    elif "late_lines" in b:
        return f"lag_rule {v} has no late_lines"
    if b != lag_block(markets, rows, dated, v, unread, held, missing, late):
        return f"lag_rule is not {cfg['version']}'s block for {markets}: a stale rule, US setting or market entry"
    us = rule.has_us(markets)
    if not count(rows) or not (count(dated) and dated <= rows if us else dated is None):
        return f"lag_rule counts {b['counts']}: us_filing_dated is at most rows on a US leg and null elsewhere"
    return None


LAG_PINS = "scripts/lag_pins.json"   # {results path: sha256}: committed files from before their topic's lag rule


def lag_pins(root):
    """The pinned files under root ({} with no pins file)."""
    p = root / LAG_PINS
    return json.loads(p.read_text()) if p.exists() else {}


# ---------------------------------------------------------------------------
# Lag rule (gate 16). Every file that reads FY rows (each */backtest.py, and pairs_universe.py) sits in one of two
# sets: LAG_TOPICS dates its FY rows through a data_utils.LagRule, LAG_PENDING still cuts them at a fixed lag from
# the period end. A topic moves from one to the other in the PR that moves its code; LAG_PENDING ends empty.
LAG_TOPICS = {"52-week-high", "dividend-growth", "rising-yield", "low-pe", "piotroski", "dogs-of-dow",
              "pairs_universe", "ev-ebitda", "net-debt-ebitda", "earnings-yield", "peg-ratio", "rd-efficiency",
              "yield-gap", "fcf-yield", "high-yield", "dividend-coverage", "interest-coverage", "income-quality",
              "magic-formula", "capex-efficiency",
              "price-to-book", "tangible-book", "small-value", "ev-ebitda-relative", "low-vol-quality",
              "owner-earnings", "altman-z", "asset-light", "roe-dupont", "graham-timing", "pe-mean-revert",
              "price-to-sales", "dcf-discount", "graham-number", "graham-net-net", "dividend-sustainability", "low-debt",
              "etf-concentration", "etf-crowding", "etf-rebalancing", "etf-underowned", "dcf-threshold", "trending-value",
              "price-momentum", "relative-strength", "value-momentum", "volume-confirmed-momentum", "quality-momentum",
              "garp", "revenue-accel", "small-cap", "earnings-consistency", "cash-conversion",
              "fcf-compounders", "margin-expansion", "pe-compression", "sustained-roic",
              "fcf-growth", "industry-leader", "market-share", "working-capital",
              "52-week-low", "oversold-quality", "qarp",
              "analyst-revision", "beat-streaks", "earnings-surprise", "ma-arbitrage", "pead", "post-earnings-dip",
              "pre-earnings", "stock-split", "upgrade-cluster",
              "high-yield-quality", "equity-growth", "ocf-growth", "revenue-surprise", "sector-pe-compression",
              "sp500-survivorship",
              "asset-growth", "cyclical-timing", "defensive-quality", "deleveraging", "fcf-conversion"}
LAG_PENDING = set()
# A LAG_TOPICS file's read of quarterly rows, which no lag rule dates: its own cut, allowed once each.
QUARTERLY_READS = {"revenue-surprise": ("quarter_epoch = utc_epoch(target_date - timedelta(days=45))",
                                        "FROM revenue_cache\n            WHERE filing_epoch <= ?")}
READS_FY = re.compile(r"""period\s*=\s*['"]FY['"]|['"]FY['"]""")
FIXED_LAG = re.compile(r"\bdays\s*=\s*45\b|\b\w*LAG\w*\s*=\s*45\b|\b45\s*\*\s*86400\b")
FILING_CUT = re.compile(r"\bfiling_(?:epoch|date)\s*(?:<=|<\s*\?)")   # a read cut on the period end: <= anything, or < a bound parameter
LAG_MARKER = re.compile(r"\bLAG_RULES\b|\bLagRule\b|\bavail_epoch\b|[\"']lag_rule[\"']")   # a file's start on the rule


def lag_files():
    """{name: path} of every file gate 16 reads for FY rows: each */backtest.py by its topic, pairs_universe.py by its
    stem."""
    out = {t: ROOT / t / "backtest.py" for t in topics()}
    if (ROOT / "pairs_universe.py").exists():
        out["pairs_universe"] = ROOT / "pairs_universe.py"
    return out


def cache_loads(tree):
    """A source's <rule>.load(client, con, ...) calls: each dates its FY caches through LagRule.load."""
    return [n for n in ast.walk(tree) if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
            and n.func.attr == "load" and [getattr(a, "id", None) for a in n.args[:2]] == ["client", "con"]]


def fy_reads(name, src):
    """A file's source without its QUARTERLY_READS, each taken out once and its line kept."""
    for read in QUARTERLY_READS.get(name, ()):
        src = src.replace(read, "\n" * read.count("\n"), 1)
    return src


def lag_wiring(src):
    """Check the rule assignment, cache dating and results block. Flag fixed lags and period-end cuts."""
    why, tree = [], ast.parse(src)
    if not re.search(r"^LAG_RULES\s*=\s*LAG_RULES_V(?:\d+|3_LISTED)\s*$", src, re.M):
        why.append("names no rule (LAG_RULES = LAG_RULES_V<n> or LAG_RULES_V3_LISTED)")
    if not cache_loads(tree):
        why.append("dates no cache (lag.load(client, con, ...))")
    if not writes_lag_rule(tree):
        why.append('writes no "lag_rule" block')
    for pattern, what in ((FIXED_LAG, "a fixed 45-day lag"), (FILING_CUT, "reads FY rows by period end")):
        why += [f"line {src.count(chr(10), 0, m.start()) + 1}: {what} ({m.group(0)})" for m in pattern.finditer(src)]
    return why


# Each takes lag=None and builds a rule of its own without one.
LAG_FETCHES = {"fetch_data_via_api", "fetch_universe", "fetch_data", "fetch_splits_and_prices"}


LAG_RUN_BINDS = ("LagRule(LAG_RULES)", "rules['lag']")   # rules is what the topic's leg_rules gives
LAG_FETCH_BINDS = ("lag if lag is not None else LagRule(LAG_RULES)",)


def _bound(tree, name):
    """The values the tree's assignments give a name, one of a tuple's included."""
    pairs = [(t, n.value) for n in ast.walk(tree) if isinstance(n, ast.Assign) for t in n.targets]
    pairs += [p for t, v in pairs if isinstance(t, ast.Tuple) and isinstance(v, ast.Tuple) for p in zip(t.elts, v.elts)]
    return [v for t, v in pairs if getattr(t, "id", None) == name]


def lag_swaps(tree):
    """Where a file could date its rows by one rule and report another, as a list of (line, why). It passes only the
    forms the topics share. A run binds lag as LAG_RUN_BINDS says, hands it to its fetch, then uses it, leg after leg.
    A function given lag binds it as LAG_FETCH_BINDS says or not at all. Any other rule is built in leg_rules or to ask
    for its days. A dict's "lag" is a new rule. The caches load by lag, and "lag_rule" is written only as a dict's key
    for lag.block()."""
    nodes = list(ast.walk(tree))
    built = {id(n.value) for n in nodes if isinstance(n, ast.Attribute) and n.attr == "days"}
    keys = {id(k) for n in nodes if isinstance(n, ast.Dict) for k, v in zip(n.keys, n.values) if ast.unparse(v) == "lag.block()"}
    out = [(n.lineno, "the lag_rule block isn't lag's own") for n in nodes
           if isinstance(n, ast.keyword) and n.arg == "lag_rule"
           or isinstance(n, ast.Constant) and n.value == "lag_rule" and id(n) not in keys]
    out += [(v.lineno, "a dict's lag isn't a new rule") for n in nodes if isinstance(n, ast.Dict)
            for k, v in zip(n.keys, n.values) if getattr(k, "value", None) == "lag" and ast.unparse(v) != LAG_RUN_BINDS[0]]
    out += [(n.lineno, "loads its caches by a rule other than lag") for n in cache_loads(tree)
            if getattr(n.func.value, "id", None) != "lag"]
    for f in (n for n in nodes if isinstance(n, ast.FunctionDef)):
        inner, given = list(ast.walk(f)), any(a.arg == "lag" for a in f.args.args + f.args.kwonlyargs)
        fetches = [n for n in inner if isinstance(n, ast.Call) and _callee(n) in LAG_FETCHES]
        handed = {id(m) for n in fetches for m in ast.walk(n)}
        names = [n for n in inner if isinstance(n, ast.Name) and n.id == "lag" and id(n) not in handed]
        steps = "".join("fetch " if isinstance(n, ast.Call) else "bind " if isinstance(n.ctx, ast.Store) else "use "
                        for n in sorted(fetches + names, key=lambda n: (n.lineno, n.col_offset)))
        binds = [v for v in _bound(f, "lag") if ast.unparse(v) in (LAG_FETCH_BINDS if given else LAG_RUN_BINDS)]
        built |= {id(m) for v in binds for m in ast.walk(v)}
        if f.name == "leg_rules":
            built |= {id(v) for n in inner if isinstance(n, ast.Dict) for v in n.values}
        if steps.count("bind") != len(binds) or not (given or re.fullmatch("(bind (fetch )+(use )*)*", steps)):
            out.append((f.lineno, f"{f.name} swaps its rule, or uses it before its fetch ({steps.strip()})"))
    return out + [(n.lineno, "builds a rule of its own") for n in nodes
                  if isinstance(n, ast.Call) and _callee(n) == "LagRule" and id(n) not in built]


def lag_handoffs(src):
    """Why the rule a file's results report isn't the one that dated its rows, as a list (empty when it is): it calls
    a LAG_FETCHES function, each such call passes lag=lag, and nothing swaps the rule on either side (lag_swaps). A
    fetch given no rule dates its rows by one of its own."""
    tree = ast.parse(src)
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and _callee(n) in LAG_FETCHES]
    bad = [(n.lineno, f"{_callee(n)} isn't handed the run's rule (lag=lag)") for n in calls
           if not any(k.arg == "lag" and getattr(k.value, "id", None) == "lag" for k in n.keywords)]
    return ([f"line {line}: {why}" for line, why in bad + lag_swaps(tree)]
            + ([] if calls else ["calls no fetch that takes the run's rule (lag=lag)"]))


def lag_census(files):
    """Gate 16's problems over {name: source}, each a (name, why). A file that reads FY rows is in
    exactly one of LAG_TOPICS and LAG_PENDING; each listed name is such a file; a LAG_TOPICS file is wired
    (lag_wiring); a file on the rule, a topic that reads its FY rows through pairs_universe.py included, hands it to its
    fetches and reports that rule (lag_handoffs; pairs_universe.py itself runs no fetch); a LAG_PENDING file that already
    is belongs in LAG_TOPICS, and one that has started on the rule (LAG_MARKER) is finished first."""
    out = []
    for name in sorted((LAG_TOPICS | LAG_PENDING) - set(files)):
        out.append((name, "listed, but no such file"))
    for name in sorted(LAG_TOPICS & LAG_PENDING):
        out.append((name, "in both LAG_TOPICS and LAG_PENDING"))
    for name, src in sorted(files.items()):
        fy, topic, pending = bool(READS_FY.search(src)), name in LAG_TOPICS, name in LAG_PENDING
        if fy and not (topic or pending):
            out.append((name, "reads FY rows, but is in neither LAG_TOPICS nor LAG_PENDING"))
        elif not fy and (topic or pending):
            out.append((name, "listed, but reads no FY rows"))
        elif topic:
            out += [(name, w) for w in lag_wiring(fy_reads(name, src))]
        elif pending and not lag_wiring(fy_reads(name, src)):
            out.append((name, "wired to the lag rule: move it from LAG_PENDING to LAG_TOPICS"))
        elif pending and LAG_MARKER.search(src):
            out.append((name, "partly wired to the lag rule: finish it (gate 16's wiring) and move it to LAG_TOPICS"))
        if name != "pairs_universe" and not pending and LAG_MARKER.search(src):
            out += [(name, w) for w in lag_handoffs(src)]
    return out


# ---------------------------------------------------------------------------
# Zero-filled benchmark returns (gate 17). A period the benchmark cannot price
# must stay None and drop out of `valid` via period_accounting(), never be
# filled with 0.0 (which invents a 0% market return and hides window truncation).
# Intraday per-day bench_by_date maps (gap-up-scalp, nse_arena) are outside this
# rebalance-period gate.
BENCH_RECORD_KEYS = ("spy_return", "benchmark_return", "bench_return")
BENCH_SERIES_NAMES = ("spy_returns", "bench_returns", "benchmark_returns")
BENCH_VAR_NAMES = ("spy_return", "benchmark_return", "bench_return")
BENCH_ZERO_EXEMPT = {
    "event-index-recon": "monthly event-study simulator whose trading calendar is built from the benchmark ETF itself",
}


def _is_zero_const(node):
    return isinstance(node, ast.Constant) and type(node.value) in (int, float) and node.value == 0


def _zero_fallback(node):
    """True when `node` is a zero literal or substitutes zero for a missing value."""
    if _is_zero_const(node):
        return True
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "round" and node.args:
        return _zero_fallback(node.args[0])
    if isinstance(node, ast.IfExp):
        return _is_zero_const(node.body) or _is_zero_const(node.orelse)
    if isinstance(node, ast.BoolOp) and isinstance(node.op, ast.Or):
        return any(_is_zero_const(v) for v in node.values)
    if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "get":
        if len(node.args) >= 2 and _is_zero_const(node.args[1]):
            return True
        return any(kw.arg == "default" and _is_zero_const(kw.value) for kw in node.keywords)
    return False


def _reads_bench(node):
    for n in ast.walk(node):
        if isinstance(n, ast.Constant) and n.value in BENCH_RECORD_KEYS:
            return True
        if isinstance(n, ast.Name) and n.id in BENCH_VAR_NAMES:
            return True
        if isinstance(n, ast.Call) and _callee(n) == "get_benchmark_return":
            return True
    return False


def _stored_bench_vars(tree):
    """Variable names that flow into a per-period benchmark record or series."""
    out = set(BENCH_VAR_NAMES)
    skip = {"round", "None", "True", "False"}
    for n in ast.walk(tree):
        if isinstance(n, ast.Dict):
            for k, v in zip(n.keys, n.values):
                if isinstance(k, ast.Constant) and k.value in BENCH_RECORD_KEYS:
                    out |= {s.id for s in ast.walk(v) if isinstance(s, ast.Name) and s.id not in skip}
        elif (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
              and n.func.attr == "append" and n.args
              and isinstance(n.func.value, ast.Name)
              and (n.func.value.id in BENCH_SERIES_NAMES
                   or n.func.value.id.endswith(("_spy_returns", "_bench_returns", "_benchmark_returns")))):
            out |= {s.id for s in ast.walk(n.args[0]) if isinstance(s, ast.Name) and s.id not in skip}
    return out


def bench_zero_hits(tree):
    """(lineno, why) for every zero-filled per-period benchmark return in a backtest AST."""
    out = []
    stored = _stored_bench_vars(tree)
    for n in ast.walk(tree):
        if isinstance(n, ast.Dict):
            for k, v in zip(n.keys, n.values):
                if isinstance(k, ast.Constant) and k.value in BENCH_RECORD_KEYS and _zero_fallback(v):
                    out.append((v.lineno, f"{k.value!r} filled with zero ({ast.unparse(v)})"))
        elif (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
              and n.func.attr == "append" and n.args
              and isinstance(n.func.value, ast.Name)
              and (n.func.value.id in BENCH_SERIES_NAMES
                   or n.func.value.id.endswith(("_spy_returns", "_bench_returns", "_benchmark_returns")))
              and _zero_fallback(n.args[0])):
            out.append((n.lineno, f"{n.func.value.id}.append fills missing benchmark with zero "
                                  f"({ast.unparse(n.args[0])})"))
        elif isinstance(n, ast.ListComp) and _zero_fallback(n.elt) and _reads_bench(n.elt):
            out.append((n.lineno, f"benchmark comprehension fills missing return with zero "
                                  f"({ast.unparse(n.elt)})"))
        elif isinstance(n, (ast.Assign, ast.AnnAssign)) and n.value is not None and _zero_fallback(n.value):
            is_bench_call = any(isinstance(c, ast.Call) and _callee(c) == "get_benchmark_return"
                                for c in ast.walk(n.value))
            targets = n.targets if isinstance(n, ast.Assign) else [n.target]
            for t in targets:
                if isinstance(t, ast.Name) and (t.id in stored or is_bench_call):
                    out.append((n.lineno, f"{t.id} assigned zero fallback ({ast.unparse(n.value)})"))
                elif (isinstance(t, ast.Subscript) and isinstance(t.slice, ast.Constant)
                      and t.slice.value in BENCH_RECORD_KEYS):
                    out.append((n.lineno, f"{t.slice.value!r} assigned zero fallback ({ast.unparse(n.value)})"))
    return out


def same_bars_problem(res):
    """Why a results node's same_bars block cannot be committed, or None. Absent same_bars passes (clean runs
    omit the key); any malformed same_bars block or non-empty pairs list is refused fail-closed."""
    if not isinstance(res, dict) or "same_bars" not in res:
        return None
    sb = res["same_bars"]
    if not isinstance(sb, dict) or not isinstance(sb.get("pairs"), list):
        return f"same_bars block malformed: {sb!r}"
    if sb["pairs"]:
        names = [f"{p['pair'][0]}/{p['pair'][1]}"
                 if isinstance(p, dict) and isinstance(p.get("pair"), list) and len(p["pair"]) == 2
                 else repr(p) for p in sb["pairs"]]
        return (f"same_bars lists {len(names)} unexplained identical-bars pair(s): "
                + ", ".join(names[:3]) + (f" (+{len(names) - 3} more)" if len(names) > 3 else ""))
    return None


def dc_results_problem(res, stated=False, lagged=False):
    """Why a results file of an opted-in topic can't be committed, or None. A file with no data_checks
    block predates the opt-in; the uncapped attribution arm is never published; BCE-PY.TO is held only in
    periods that exit before BCE_PY_FROM (res and its rows may lack keys: the self-test probes do); a
    dividend_streak block lists no stale one-off entry; a file
    whose cost_model states its turnover convention carries holdings_full, and each row reproduces from it.
    stated: the topic's backtest.py writes that convention (writes_turnover), so a file of its with a cost_model
    must state one: a file that doesn't comes from older code. lagged: it writes lag_rule (writes_lag_rule), so a
    file of its carries its lag rule's block (lag_results_problem)."""
    if not isinstance(res, dict) or "data_checks" not in res:
        return None
    b = res["data_checks"]
    mode = b.get("mode") if isinstance(b, dict) else None
    if mode != "on":
        return f"data_checks mode {mode!r}: only mode 'on' is published"
    if lagged:
        why = lag_results_problem(res)
        if why:
            return why
    bce = [r.get("rebalance_date") for r in res.get("period_data") or []
           if "BCE-PY.TO" in held_symbols(r) and (r.get("exit_date") or "") >= BCE_PY_FROM]
    if bce:
        return f"BCE-PY.TO held in a period exiting on or after {BCE_PY_FROM} (rebalance {', '.join(map(str, bce))})"
    stale = ((res.get("dividend_streak") or {}).get("one_off") or {}).get("stale")
    if stale:   # dividend-growth: a one-off entry whose vendor row moved or changed is a list to fix first
        return f"dividend_streak lists one-off entries no vendor row matches: {stale[:3]}"
    why = same_bars_problem(res)
    if why:
        return why
    cm = res.get("cost_model")
    if stated and cm is not None and not (isinstance(cm, dict) and "turnover" in cm):
        return ("cost_model states no turnover convention, and the topic's backtest.py writes one: the file comes "
                "from older code (rerun the leg with --full-holdings)")
    if isinstance(cm, dict) and "turnover" in cm:   # a stated cost convention: the rows reproduce from holdings_full
        why = cost_conventions.problem(res)
        if why:
            return why
    probs = factor_review.problems(res)   # by its version: every flag that needs review has it, none stale
    return "; ".join(probs[:3]) + (f" (+{len(probs) - 3} more)" if len(probs) > 3 else "") if probs else None


def scanned_files(results):
    """(sha256s, why): the files a topic's instrument-scan record clears, each by one entry with nothing left; why
    says what is wrong with a record that is missing, unreadable or malformed, which clears none."""
    try:
        legs = json.loads((results / INSTRUMENT_RECORD).read_bytes())["legs"]
        shas = [x["sha256"] for x in legs]
        if not all(isinstance(s, str) and re.fullmatch("[0-9a-f]{64}", s) for s in shas) or \
                not all(isinstance(x[k], list) for x in legs for k in ("left", "covered")):
            raise ValueError("an entry without its sha256, left or covered")
    except (OSError, ValueError, KeyError, TypeError) as e:
        return set(), f"no readable {INSTRUMENT_RECORD} ({type(e).__name__}: {e})"
    return {x["sha256"] for x in legs if x["left"] == [] and shas.count(x["sha256"]) == 1}, None


def instrument_problem(node, cleared, why):
    """Why a results node on ur-7 or later can't be committed, or None: it isn't cleared by the instrument scan (why),
    or its universe_rules version doesn't read. A node on an older version or with no block passes."""
    if not isinstance(node, dict) or "universe_rules" not in node:
        return None
    b = node["universe_rules"]
    v = b.get("version") if isinstance(b, dict) else None
    m = UR_VERSION.fullmatch(v) if isinstance(v, str) else None
    if m is None:
        return f"universe_rules version {v!r} doesn't read as ur-N"
    return None if int(m[1]) < UR_SCAN_FROM or cleared else f"on {v}, and {why}"


def json_files(folder):
    """The folder's .json files at any depth, sorted. A folder with such a name is no file."""
    return sorted(p for p in folder.rglob("*.json") if p.is_file())


def instrument_problems(results, root):
    """[(path from root, why)] over a topic's results folder: each file with a universe_rules block by its own bytes,
    and each node of a comparison file by the cleared file it equals (its holdings_full lists left out)."""
    shas, broken = scanned_files(results)
    out, nodes, cleared = [], [], []
    for p in json_files(results):
        raw, rel = p.read_bytes(), p.relative_to(root).as_posix()
        try:
            res = json.loads(raw)
        except ValueError:
            continue
        if not isinstance(res, dict):
            continue
        if "universe_rules" not in res:
            nodes += [(f"{rel}[{leg}]", node) for leg, node in sorted(res.items())]
            continue
        ok = hashlib.sha256(raw).hexdigest() in shas
        if ok:
            cleared.append(lean(res))
        out.append((rel, instrument_problem(res, ok, broken or f"{INSTRUMENT_RECORD} doesn't clear these bytes: "
                                                               "run scripts/instrument_scan.py on the topic's legs")))
    out += [(name, instrument_problem(node, node in cleared, broken or "no cleared file of the topic equals it"))
            for name, node in nodes]
    return [(name, why) for name, why in out if why]


def dc_committed_problems(root):
    """(n, problems) over the committed results/*.json of every opted-in topic under root: n files that carry a
    data_checks block, and (path, why) for each file dc_results_problem refuses. Each topic's files are read with
    what its own backtest.py says of the turnover convention and the lag rule, but a file pinned in LAG_PINS (a
    results file from before its topic's code moved to the lag rule) is read as one with no lag rule, and refused
    when its bytes no longer match its pin; a pin naming no file is refused too. A file on ur-7 or later is refused
    unless the topic's instrument-scan record clears it (instrument_problems)."""
    n, found, walked = 0, [], set()
    pins = lag_pins(root)
    for t in DATA_CHECKS_TOPICS:
        found += instrument_problems(root / t / "results", root)
        src = root / t / "backtest.py"
        stated = src.exists() and writes_turnover(ast.parse(src.read_text()))
        lagged = src.exists() and writes_lag_rule(ast.parse(src.read_text()))
        for p in json_files(root / t / "results"):
            rel = p.relative_to(root).as_posix()
            walked.add(rel)
            if rel in pins and hashlib.sha256(p.read_bytes()).hexdigest() != pins[rel]:
                found.append((rel, f"changed since its pin in {LAG_PINS}: a rerun carries the lag rule, so unpin it"))
                continue
            try:
                res = json.loads(p.read_text())
            except ValueError:
                continue
            n += isinstance(res, dict) and "data_checks" in res
            why = dc_results_problem(res, stated, lagged and rel not in pins)
            if why:
                found.append((rel, why))
            elif isinstance(res, dict) and "data_checks" not in res:
                for leg, node in sorted(res.items()):
                    if isinstance(node, dict) and "data_checks" in node:
                        leg_why = same_bars_problem(node)
                        if leg_why:
                            found.append((f"{rel}[{leg}]", leg_why))
    found += [(rel, f"pinned in {LAG_PINS}, but no data-checks topic's results file") for rel in sorted(pins)
              if rel not in walked]
    return n, found


def _sql_strings(tree):
    """String constants that are not docstrings (SQL text, including f-string parts)."""
    docs = {id(n.value) for n in ast.walk(tree) if isinstance(n, ast.Expr) and isinstance(n.value, ast.Constant)}
    return [n.value for n in ast.walk(tree)
            if isinstance(n, ast.Constant) and isinstance(n.value, str) and id(n) not in docs]


def dc_wiring(tree, n_floors, shared=None):
    """(lineno, why) for an opted-in topic whose wiring is incomplete (see the gate 15 header)."""
    def passes(call, key):
        return call and any(k.arg == key and getattr(k.value, "id", None) == key for k in call.keywords)

    periods = window_call(tree, "run_backtest", "run_periods")
    leg = window_call(tree, "run_single", "run_leg")
    tree = with_window_run(tree, shared)
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call)]
    same_bars = any(what.removeprefix("import ") in DC_SAME_BARS for _, what in dc_uses(tree))
    out = [(n.lineno, "MAX_SINGLE_RETURN is still defined or read") for n in ast.walk(tree)
           if isinstance(n, ast.Name) and n.id == "MAX_SINGLE_RETURN"]
    if periods or leg:
        for call, name in ((periods, "run_periods"), (leg, "run_leg")):
            if not passes(call, "dc"):
                out.append((0, f"missing window_backtest.{name} with dc=dc"))
        if not passes(periods, "MIN_STOCKS") or not passes(periods, "MIN_ENTRY_PRICE"):
            out.append((0, "run_periods does not use the topic's floors"))
        if not passes(periods, "exit_method") or not leg or not any(
                isinstance(a, ast.Name) and a.id == "exit_method" for a in leg.args):
            out.append((0, "the shared run isn't passed the resolved exit method"))
        if leg and not any(k.arg == "run_backtest" and (
                isinstance(k.value, ast.Name) and k.value.id == "run_backtest" or
                isinstance(k.value, ast.Call) and _callee(k.value) == "partial" and k.value.args
                and getattr(k.value.args[0], "id", None) == "run_backtest") for k in leg.keywords):
            out.append((0, "run_leg isn't given the topic's run_backtest"))
        if sum(_callee(c) == "checked_metrics_sql" for c in calls) != n_floors:
            out.append((0, "each floor needs its checked metrics SELECT"))
        if same_bars and not passes(leg, "ur"):
            out.append((0, "run_leg does not pass ur for the same-bars check"))
    for c in calls:
        if _callee(c) != "filter_returns":
            continue
        v = next((k.value for k in c.keywords if k.arg == "max_single_return"), None)
        if len(c.args) >= 3 or not (isinstance(v, ast.Constant) and v.value is None):
            out.append((c.lineno, "filter_returns without max_single_return=None"))
    if not any(_callee(c) == "filter_returns" for c in calls):
        out.append((0, "no filter_returns call: the gate cannot see the book"))
    sql = _sql_strings(tree)
    raw = sum(len(RAW_FLOOR.findall(s)) for s in sql)
    used = sum(len(USED_FLOOR.findall(s)) for s in sql)
    if raw:
        out.append((0, f"{raw} market-cap floor(s) still read the raw marketCap"))
    if used != n_floors:
        out.append((0, f"{used} floor(s) read cap_used, expected {n_floors}"))
    for fn in ("load_cap_check", "clean_price_cache", "mark_nvdr_twins"):
        if not any(_callee(c) == fn for c in calls):
            out.append((0, f"never calls {fn}"))
    for c in calls:   # dc-2's rule S reaches LTP fills only through the topic's DataChecks cfg
        v = next((k.value for k in c.keywords if k.arg == "cfg"), None)
        if _callee(c) == "LtpExits" and not (v and ast.unparse(v) == "dc.cfg"):
            out.append((c.lineno, "LtpExits without cfg=dc.cfg: its fills would not follow the topic's data checks"))
    books = [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name in ("run_backtest", "run_periods")]
    book_calls = [c for b in books for c in ast.walk(b) if isinstance(c, ast.Call)]
    n_fr = sum(_callee(c) == "filter_returns" for c in book_calls)
    n_hand = sum(ast.unparse(c.func) == "dc.hand" for c in book_calls)
    if n_fr != n_hand:   # dc-3's hand list books after each filter_returns, the both-branch's included
        out.append((0, f"{n_hand} dc.hand call(s) for {n_fr} filter_returns call(s) in run_backtest"))
    runs = [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef) and n.name in ("run_single", "run_leg")]
    for fn in ("fetch_data_via_api", "run_backtest"):
        inner = [c for r in runs for c in ast.walk(r) if isinstance(c, ast.Call) and _callee(c) == fn]
        if not inner or not all(passes(c, "dc") for c in inner):
            out.append((0, f"run_single does not pass dc= to {fn}: the checks would default off"))
        # Gate 14 can't resolve the topic callback passed to run_leg as a parameter.
        if leg and fn == "run_backtest" and not all(passes(c, "exit_method") for c in inner):
            out.append((0, "run_leg does not forward exit_method to run_backtest"))
    if same_bars:
        is_dc_sb = lambda c: (isinstance(c, ast.Call) and isinstance(c.func, ast.Attribute)
                              and isinstance(c.func.value, ast.Name) and c.func.value.id == "dc"
                              and c.func.attr == "same_bars" and passes(c, "ur"))
        sb_vars = set()
        for r in runs:
            for n in ast.walk(r):
                if isinstance(n, ast.Assign) and is_dc_sb(n.value):
                    sb_vars |= {t.id for t in n.targets if isinstance(t, ast.Name)}
                elif isinstance(n, ast.AnnAssign) and is_dc_sb(n.value) and isinstance(n.target, ast.Name):
                    sb_vars.add(n.target.id)
        uses_sb = lambda v: is_dc_sb(v) or (isinstance(v, ast.Name) and v.id in sb_vars)
        dict_writes_sb = lambda node: any(
            isinstance(d, ast.Dict) and any(
                isinstance(k, ast.Constant) and k.value == "same_bars" and uses_sb(v)
                for k, v in zip(d.keys, d.values))
            for d in ast.walk(node))
        wired_sb = False
        for r in runs:
            for n in ast.walk(r):
                if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "update" \
                        and isinstance(n.func.value, ast.Name) and n.func.value.id == "output" \
                        and any(dict_writes_sb(a) for a in n.args):
                    wired_sb = True
                elif isinstance(n, ast.Assign) and any(
                        isinstance(t, ast.Subscript) and isinstance(t.value, ast.Name) and t.value.id == "output"
                        and isinstance(t.slice, ast.Constant) and t.slice.value == "same_bars"
                        for t in n.targets) and uses_sb(n.value):
                    wired_sb = True
                elif isinstance(n, ast.Assign) and any(
                        isinstance(t, ast.Name) and t.id == "output" for t in n.targets) and dict_writes_sb(n.value):
                    wired_sb = True
                elif isinstance(n, ast.Return) and n.value is not None and dict_writes_sb(n.value):
                    wired_sb = True
        if not wired_sb:
            out.append((0, 'run_single does not wire dc.same_bars(..., ur=...) into output["same_bars"]'))
    return out


def result_markets(path, record):
    """Single-market files, comparison maps and the exchanges wrapper used by Magic Formula."""
    if not isinstance(record, dict):
        return {}
    if isinstance(record.get("exchanges"), dict):
        return record["exchanges"]
    fields = {"portfolio", "portfolios", "benchmark", "benchmark_symbol", "benchmark_name", "annual_returns",
              "car_metrics", "ranked", "rank", "verdict", "excess_cagr", "comparison"}
    if path.name == "exchange_comparison.json":
        return {k: v for k, v in record.items() if isinstance(v, dict)}
    if fields.intersection(record):
        key = record.get("universe") or record.get("exchange") or record.get("market")
        if not isinstance(key, str):
            key = path.stem.removeprefix("returns_").removesuffix("_results").split("_metrics_")[-1]
        return {key: record}
    return {k: v for k, v in record.items() if isinstance(v, dict) and fields.intersection(v)}


def benchmark_rank_problem(data, key):
    """Check the file's verdict and the chart rule independently of the size or sign of excess."""
    codes = chart_utils.exchange_code(key).replace("+", "_").split("_")
    symbol, _ = get_local_benchmark(codes)
    if chart_utils.currency_code(key) == "USD":
        return None
    if chart_utils.sp500_comparison_verdict(data, key, 0) not in ("thin", "cross_currency"):
        return "S&P 500 chart ranks a local return against USD"
    if symbol != "SPY" and not chart_utils.unranked_benchmark(data, key):
        return None
    entry = data[key]
    for node in (entry, entry.get("comparison")):
        if not isinstance(node, dict):
            continue
        verdict = str(node.get("verdict", "")).strip().lower()
        if (node.get("ranked") is True or node.get("rank") is not None
                or verdict in (*chart_utils.RANKED_VERDICTS, "win", "loss")):
            return "results rank a local return against SPY in USD"
    # Supply an excess even for older formats with no portfolio/spy blocks.
    if chart_utils.own_index_verdict(data, key, excess=1) != "no_index":
        return "own-index chart ranks a leg without a comparable benchmark"
    return None


def benchmark_style_problem():
    """Probe the shared bar renderer without running a generator or writing a figure."""
    from matplotlib.colors import to_hex
    from matplotlib.figure import Figure

    data = {"NEW": {"portfolio": {"cagr": 99}}, "NYSE": {"portfolio": {"cagr": 5}}}
    markets, note = chart_utils.comparable_markets(data)
    if list(markets) != ["NYSE"] or "NEW" not in note:
        return "a comparison must name a missing index when it omits the market"
    fig = Figure()
    bar, us_bar = chart_utils.market_bars(fig.subplots(), data, list(data), [99, 5], ["red", "blue"])
    ranked = {chart_utils.OWN_INDEX_STYLE[v][0] for v in chart_utils.RANKED_VERDICTS}
    if not bar.get_hatch() or to_hex(bar.get_facecolor()) in ranked or us_bar.get_hatch():
        return "a missing index must produce a hatched bar without a verdict colour"
    if not any("NEW" in text.get_text() for text in fig.texts):
        return "a comparison must name the unranked market"


def benchmark_rank_problems(root):
    count, problems = 0, []
    for folder in sorted(root.glob("*/results")):
        # A standalone file may have no benchmark name. Keep the same topic's
        # US series available for the year-by-year check used by the charts.
        references, files = {}, []
        for path in sorted(folder.glob("*.json")):
            try:
                data = result_markets(path, json.loads(path.read_text()))
            except json.JSONDecodeError as exc:
                problems.append(f"{path.relative_to(root)}: {exc}")
                continue
            data = {k: v for k, v in data.items() if isinstance(v, dict) and "error" not in v}
            files.append((path, data))
            for key, entry in data.items():
                if chart_utils.currency_code(key) == "USD" and entry.get("annual_returns"):
                    references[key] = entry
        for path, data in files:
            context = references | data
            for key in data:
                count += 1
                problem = benchmark_rank_problem(context, key)
                if problem:
                    problems.append(f"{path.relative_to(root)} [{key}]: {problem}")
    return count, problems


# ---------------------------------------------------------------------------
# Dividend yield handling (gate 19).
YIELD_TOPICS = set()
YIELD_PENDING = {
    "defensive-quality": "The screen admits missing yields and must exclude flagged drops.",
    "dividend-coverage": "The coverage calculation and live screen still use the original inputs.",
    "dividend-sustainability": "The sustainability score still uses the vendor payout ratio and yield.",
    "dogs-of-dow": "Both ranking queries still use vendor yields.",
    "high-yield": "The backtest and the live screen's separate SQL still rank vendor yields.",
    "high-yield-quality": "The quality filter still reads the vendor payout ratio and yield.",
    "rising-yield": "All three fiscal years still use the vendor yield and its existing checks.",
}
YIELD_FIELD = re.compile(r"\bdividendYield\b", re.I)


def screen_reads_yield(screen):
    """Whether a live screen's strings name the field, a docstring or a row's key ("dividendYield" alone) aside."""
    return any(YIELD_FIELD.search(s) and s != "dividendYield" for s in _sql_strings(ast.parse(screen)))


def _defaulted(args):
    """The names of a function's arguments that have a default."""
    named = args.posonlyargs + args.args
    return {a.arg for a in named[len(named) - len(args.defaults):]} | {
        a.arg for a, d in zip(args.kwonlyargs, args.kw_defaults) if d is not None}


def yield_wiring(src, screen):
    """Why an opted-in topic isn't wired, as a list: its backtest builds one YieldHandling, so none can report another's
    decisions, and fetches, applies, records and writes its block by one name."""
    nodes = list(ast.walk(ast.parse(src)))
    built = sum(isinstance(n, ast.Call) and _callee(n) == "YieldHandling" for n in nodes)
    calls = {(ast.unparse(n.func.value), n.func.attr) for n in nodes
             if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)}
    blocks = {ast.unparse(v) for n in nodes if isinstance(n, ast.Dict) for k, v in zip(n.keys, n.values)
              if getattr(k, "value", None) == "yield_handling"}
    handlers = {h for h, method in calls if method == "block" and blocks == {f"{h}.block()"}}
    why = [] if built == 1 else [f"builds {built} YieldHandling, not one"]
    if not handlers:
        why.append('writes no "yield_handling" block of its handler')
    why += [f"never calls {h}.{m}" for h in handlers for m in ("fetch", "apply", "record") if (h, m) not in calls]
    why += [f"{n.name} gives {h} a default, so a caller can leave it out" for h in handlers for n in nodes
            if isinstance(n, ast.FunctionDef) and h in _defaulted(n.args)]
    if screen_reads_yield(screen):
        why.append("screen.py reads dividendYield in its own SQL")
    return why


def yield_census(files, screens, opted, pending):
    """Gate 19's problems as (topic, reason) pairs, including stale entries in either list."""
    out = []
    listed = opted | set(pending)
    for name in sorted(listed - set(files)):
        out.append((name, "listed, but no such backtest"))
    for name in sorted(opted.intersection(pending)):
        out.append((name, "in both YIELD_TOPICS and YIELD_PENDING"))
    for name, src in sorted(files.items()):
        if not YIELD_FIELD.search(src):
            if name in listed:
                out.append((name, "listed, but names no dividendYield"))
        elif name not in listed:
            out.append((name, "names dividendYield, but is in neither YIELD_TOPICS nor YIELD_PENDING"))
        elif name in opted:
            out += [(name, why) for why in yield_wiring(src, screens.get(name, ""))]
        elif re.search(r"\bYieldHandling\b", src):
            out.append((name, "names YieldHandling, move it from YIELD_PENDING to YIELD_TOPICS"))
    return out


def _one_binding(fn, name):
    values = _bound(fn, name)
    return values[0] if len(values) == 1 else None


def cohort_helper_problems(source):
    """Check the small shared loop too. A benchmark condition would silently narrow all six."""
    fn = next((f for f in ast.parse(source).body
               if isinstance(f, ast.FunctionDef) and f.name == "cohort_period_accounting"), None)
    if not fn:
        return ["missing cohort_period_accounting"]
    expected = ast.parse('sum((p.get(key + "_ltp", p[key]) if ltp else p[key]) == 0 for p in periods)', mode="eval")
    count = _one_binding(fn, "count")
    acct = _one_binding(fn, "acct")
    if (_bound(fn, "periods") or count is None or ast.dump(count) != ast.dump(expected.body)
            or not isinstance(acct, ast.Call) or _callee(acct) != "period_accounting"
            or [ast.unparse(a) for a in acct.args] != ["periods", "valid", "count"]):
        return ["count zero survivors over periods and pass the full grid to period_accounting"]
    return []


def _subscript_keys(target):
    """Follow a write through nested maps, ignoring reads inside an index expression."""
    while isinstance(target, ast.Subscript):
        yield target.slice
        target = target.value


def _cohort_producer_problem(fn):
    """Keep the original list from the first executed rebalance through the return."""
    if not fn:
        return "missing run_backtest"
    loops = [s for s in fn.body if isinstance(s, ast.For)]
    start = next((s for s in fn.body if isinstance(s, ast.Assign) and ast.unparse(s) == "periods = []"), None)
    if not start or len(loops) != 1 or start.lineno >= loops[0].lineno:
        return "run_backtest must start with an empty periods list before the rebalance loop"
    loop = loops[0]
    parents = {child: node for node in ast.walk(fn) for child in ast.iter_child_nodes(node)}
    if ([n for n in parents if isinstance(n, ast.Return)] != [fn.body[-1]]
            or ast.unparse(fn.body[-1]) != "return periods"):
        return "run_backtest must return all periods unchanged"

    # A date with no scores can skip the pricing step. Once priced, even a
    # missing benchmark must flow straight into an unconditional append.
    prices = [n for n in parents if isinstance(n, ast.Call) and _callee(n) == "get_benchmark_return"]
    if len(prices) != 1 or prices[0] is not _one_binding(fn, "spy_ret") or parents[prices[0]] not in loop.body:
        return "run_backtest must compute the benchmark in the rebalance loop"
    i = loop.body.index(parents[prices[0]]) + 1
    append = loop.body[i].value if i < len(loop.body) and isinstance(loop.body[i], ast.Expr) else None
    if (not isinstance(append, ast.Call) or ast.unparse(append.func) != "periods.append"
            or len(append.args) != 1 or not isinstance(append.args[0], ast.Dict)
            or [ast.unparse(v) for k, v in zip(append.args[0].keys, append.args[0].values)
                if getattr(k, "value", None) == "spy_return"] != ["spy_ret"]):
        return "run_backtest must append every period immediately after computing the benchmark"

    for node, parent in parents.items():
        if not isinstance(node, ast.Name) or node.id != "periods" or parent in (start, append.func, fn.body[-1]):
            continue
        if isinstance(parent, ast.Subscript) and isinstance(parent.ctx, ast.Load):
            continue  # LTP fields are added to the row just appended.
        if isinstance(parent, ast.Call) and ast.unparse(parent) == "len(periods)":
            continue
        return f"line {node.lineno} can change the periods list in run_backtest"


def cohort_wiring(topic, source):
    """Check the producer, builder and LTP block shared by the six annual topics."""
    functions = {f.name: f for f in ast.parse(source).body if isinstance(f, ast.FunctionDef)}
    build, run = functions.get("build_output"), functions.get("run_single_exchange")
    if not build or not run:
        return ["missing builder or runner"]
    producer = _cohort_producer_problem(functions.get("run_backtest"))
    problems = [producer] if producer else []
    periods = _one_binding(run, "periods")
    output = _one_binding(run, "output")
    if (not isinstance(periods, ast.Call) or _callee(periods) != "run_backtest" or _bound(build, "periods")
            or not isinstance(output, ast.Call) or _callee(output) != "build_output"
            or not output.args or ast.unparse(output.args[0]) != "periods"):
        problems.append("builder must receive all periods from run_backtest")
    published = []
    for fn in (build, run):
        valid = _one_binding(fn, "valid")
        if valid is None or ast.unparse(valid) != "[p for p in periods if p['spy_return'] is not None]":
            problems.append(f"{fn.name} must keep every priced row, including a zero return")
        if ast.unparse(fn.body[-1]) != "return output":
            problems.append(f"{fn.name} must return its output")
        # A later dict entry, subscript assignment or update would shadow the helper.
        owned = {"cash_periods", "invested_periods", "total_rebalances", "n_periods", "window_label",
                 "window_truncated", "unmeasured_periods", "measured_start", "measured_end",
                 "requested_start", "requested_end", "benchmark_symbol", "benchmark_first_date",
                 "cash_periods_ltp", "invested_periods_ltp"}
        for node in ast.walk(fn):
            if isinstance(node, ast.Dict):
                keys = node.keys
                published.extend((node, value) for k, value in zip(keys, node.values)
                                 if isinstance(k, ast.Constant) and k.value == "ltp")
            elif isinstance(node, ast.Subscript) and isinstance(node.ctx, (ast.Store, ast.Del)):
                keys = _subscript_keys(node)
                if isinstance(node.slice, ast.Constant) and node.slice.value == "ltp":
                    problems.append(f"line {node.lineno} overwrites the LTP block")
            elif isinstance(node, ast.Call) and _callee(node) == "update":
                keys = [ast.Constant(k.arg) for k in node.keywords]
                if isinstance(node.func, ast.Attribute):
                    keys.extend(_subscript_keys(node.func.value))
                if any(k.arg == "ltp" for k in node.keywords):
                    problems.append(f"line {node.lineno} overwrites the LTP block")
            elif (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                  and node.func.attr in {"pop", "popitem", "clear", "setdefault"}):
                keys = _subscript_keys(node.func.value)
            else:
                continue
            if any(isinstance(k, ast.Constant) and k.value in owned for k in keys):
                problems.append(f"line {node.lineno} redefines cohort accounting")

    acct = _one_binding(build, "acct")
    record = _one_binding(build, "output")
    if (not isinstance(acct, ast.Call) or _callee(acct) != "cohort_period_accounting"
            or [ast.unparse(a) for a in acct.args] != ["periods", "valid", repr(COHORTS[topic])]
            or {k.arg: ast.unparse(k.value) for k in acct.keywords}
            != {"benchmark_symbol": "benchmark_symbol", "universe_name": "universe_name"}
            or not isinstance(record, ast.Dict)
            or [ast.unparse(v) for k, v in zip(record.keys, record.values) if k is None] != ["acct"]):
        problems.append("successful output must include all cohort counts from the full grid")

    ltp = next((n for n in run.body if isinstance(n, ast.If)
                and ast.unparse(n.test) == "ltp and 'error' not in output"), None)
    update = "block.update(cohort_period_accounting(periods, valid, output['cash_periods'], ltp=True))"
    saved = ltp.body[-1].value if ltp and isinstance(ltp.body[-1], ast.Expr) else None
    if (not ltp or not _one_binding(run, "block")
            or not any(ast.unparse(s) == update for n in ltp.body if isinstance(n, ast.If)
                       and ast.unparse(n.test) == "args.exit_method == 'both'" for s in n.body)
            or not isinstance(saved, ast.Call) or ast.unparse(saved.func) != "output.update"
            or len(published) != 1 or saved.args != [published[0][0]] or ast.unparse(published[0][1]) != "block"):
        problems.append("both mode must publish the alternate counts in the saved LTP block")
    return problems


def cohort_problems(root):
    problems = []
    if len(COHORTS) != 6:
        problems.append(("cohort census", "expected six annual strategies"))
    for topic in (*COHORTS, "metrics"):
        path = root / ("metrics.py" if topic == "metrics" else f"{topic}/backtest.py")
        try:
            src = path.read_text()
            issues = cohort_helper_problems(src) if topic == "metrics" else cohort_wiring(topic, src)
        except (OSError, SyntaxError) as exc:
            issues = [str(exc)]
        problems.extend((topic, issue) for issue in issues)
    return problems


# ---------------------------------------------------------------------------
# First-bar rule (gate 20). Every backtest is in one of the two lists.
FIRST_BAR_TOPICS = {
    "52-week-high", "52-week-low", "altman-z", "asset-growth", "asset-light", "capex-efficiency", "cash-conversion",
    "cyclical-timing", "dcf-discount", "dcf-threshold", "defensive-quality", "deleveraging", "dividend-coverage",
    "dividend-growth", "dividend-sustainability", "dogs-of-dow", "earnings-consistency", "earnings-yield",
    "equity-growth", "etf-concentration", "etf-crowding", "etf-rebalancing", "etf-underowned", "ev-ebitda",
    "ev-ebitda-relative", "fcf-compounders", "fcf-conversion", "fcf-growth", "fcf-yield", "garp", "graham-net-net",
    "graham-number", "graham-timing", "high-yield", "high-yield-quality", "income-quality", "industry-leader",
    "interest-coverage", "low-debt", "low-pe", "low-vol-quality", "magic-formula", "margin-expansion",
    "market-share", "net-debt-ebitda", "ocf-growth", "oversold-quality", "owner-earnings", "pe-compression",
    "pe-mean-revert", "peg-ratio", "piotroski", "price-momentum", "price-to-book", "price-to-sales", "qarp",
    "quality-momentum", "rd-efficiency", "relative-strength", "revenue-accel", "revenue-surprise", "rising-yield",
    "roe-dupont", "small-cap", "small-value", "sp500-survivorship", "sustained-roic", "tangible-book",
    "trending-value", "value-momentum", "volume-confirmed-momentum", "working-capital", "yield-gap",
}
FIRST_BAR_EXEMPT = {
    **dict.fromkeys(("analyst-revision", "beat-streaks", "earnings-surprise", "event-index-recon", "ma-arbitrage",
                     "pead", "post-earnings-dip", "pre-earnings", "spinoff", "stock-split", "upgrade-cluster"),
                    "Event study"),
    **dict.fromkeys(("sector-correlation", "sector-pe-compression"), "Sector ETF book"),
    **dict.fromkeys(("pairs-cointegration", "pairs-fundamentals", "pairs-multi-pair", "pairs-zscore"), "Pair strategy"),
    "gap-up-scalp": "Intraday strategy",
    **dict.fromkeys(("sector-momentum", "sector-rotation"), "Ranks sectors on a return from a price a year earlier"),
}
FIRST_BAR_RULE = re.compile(r"^LAG_RULES\s*=\s*LAG_RULES_V3_LISTED\s*$", re.M)
OTHER_LAG_RULE = re.compile(r"^LAG_RULES\s*=(?!\s*LAG_RULES_V3(?:_LISTED)?\s*$)", re.M)
AVAIL_LOWER = re.compile(r"\bavail_epoch\s*(?:>=?|BETWEEN\b)|<=?\s*(?:\w+\.)?avail_epoch\b", re.I)


def first_bar_census(files, opted, exempt, **shared_sql):
    """Gate 20's adoption, exemption, lag rule and age-limit problems as (topic, reason) pairs."""
    users = {name for name, src in files.items() if FIRST_BAR_RULE.search(src)}
    out = [(name, "uses lr-3-listed outside FIRST_BAR_TOPICS") for name in sorted(users - opted)]
    out += [(name, "in FIRST_BAR_TOPICS without lr-3-listed") for name in sorted((opted & files.keys()) - users)]
    out += [(name, "in neither FIRST_BAR_TOPICS nor FIRST_BAR_EXEMPT")
            for name in sorted(files.keys() - opted - exempt.keys())]
    out += [(name, "exempt but uses lr-3-listed") for name in sorted(users & exempt.keys())]
    out += [(name, "exempt, on a lag rule other than lr-3") for name in sorted(files.keys() & exempt.keys())
            if OTHER_LAG_RULE.search(files[name])]
    out += [(name, "in both FIRST_BAR_TOPICS and FIRST_BAR_EXEMPT") for name in sorted(opted & exempt.keys())]
    out += [(name, "listed, but no such backtest") for name in sorted((opted | exempt.keys()) - files.keys())]
    reads = {name: files[name] for name in sorted(users)}
    reads.update({f"data_utils.py {name}": sql for name, sql in shared_sql.items()})
    out += [(name, "age limit on avail_epoch") for name, src in reads.items() if AVAIL_LOWER.search(src)]
    return out


def first_bar_problems(files, pairs_src, **shared_sql):
    """Gate 20's census over the backtests and pairs_universe.py, whose lag rule the pairs backtests import."""
    return first_bar_census({**files, "pairs_universe.py": pairs_src}, FIRST_BAR_TOPICS,
                            {**FIRST_BAR_EXEMPT, "pairs_universe.py": "Pair strategies"}, **shared_sql)


def main():
    fails = []
    all_topics = topics()

    # ---- gate 1: compile
    bad = []
    sources = sorted(ROOT.glob("*.py")) + sorted(ROOT.glob("*/*.py"))
    for f in sources:
        try:
            compile(f.read_text(), str(f), "exec")
        except Exception as e:
            bad.append((str(f.relative_to(ROOT)), str(e)[:120]))
    print(f"1 COMPILE   {len(sources) - len(bad)}/{len(sources)} ok (every .py at the root and one folder down)")
    for b in bad:
        print("    FAIL", b)
    fails += bad

    # ---- gate 2: import
    bad = []
    import importlib.util
    for t in all_topics:
        try:
            spec = importlib.util.spec_from_file_location(
                "chk_" + t.replace("-", "_"), ROOT / t / "backtest.py")
            m = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(m)
        except Exception as e:
            bad.append((t, f"{e.__class__.__name__}: {e}"))
    print(f"2 IMPORT    {len(all_topics) - len(bad)}/{len(all_topics)} ok")
    for b in bad:
        print("    FAIL", b)
    fails += bad

    # ---- gate 3: census
    #
    # Two questions, not one. Every floor topic must HAVE a post-price guard,
    # and no guard may be decided on the post-filter book. The second half is
    # the B005 blocker: filter_returns also drops a name for a missing EXIT
    # price and for a realised return above MAX_SINGLE_RETURN, neither of which
    # is knowable on the rebalance date, so `len(clean) < MIN_STOCKS` sends a
    # period to cash off exit-date information.
    floor_topics, nofloor, unguarded, lookahead, provenance = [], [], [], [], []
    bucket, bucket_bad = [], []
    for t in all_topics:
        tree = parse(t)
        if t in BUCKET_FLOOR:           # before floors(): a renamed floor fails here, loudly
            bucket.append(t)
            bucket_bad += [(t, ln, why) for ln, why in bucket_guard_hits(tree, BUCKET_FLOOR[t][0])[1]]
        elif floors(tree):
            floor_topics.append(t)
            if not guard_hits(tree):
                unguarded.append(t)
            for lineno, var, fl in lookahead_hits(tree):
                lookahead.append((t, lineno, f"floor {fl} compared against "
                                             f"len({var})"))
            for lineno, var, bad in provenance_hits(tree):
                provenance.append((t, lineno, f"entry_buyable({var}) where {var} "
                                              f"is built exit-filtered on {bad}"))
        else:
            nofloor.append(t)
    bucket_bad += [(t, 0, "in BUCKET_FLOOR but has no backtest.py")
                   for t in BUCKET_FLOOR if t not in all_topics]
    print(f"3 CENSUS    floor topics {len(floor_topics)} + per-bucket {len(bucket)}, "
          f"guarded {len(floor_topics) - len(unguarded)} + "
          f"{len(set(bucket) - {t for t, _, _ in bucket_bad})}, unguarded {len(unguarded)}; "
          f"no-floor {len(nofloor)} (must stay {len(nofloor)}: no floor invented); "
          f"exit-conditioned {len(lookahead)}; exit-filtered source {len(provenance)}")
    for t in unguarded:
        print("    UNGUARDED", t)
    for b in bucket_bad:
        print("    BUCKET FLOOR:", b)
    fails += [("bucket floor", b) for b in bucket_bad]
    for h in lookahead:
        print("    EXIT-CONDITIONED CASH:", h)
    for h in provenance:
        print("    EXIT-FILTERED SOURCE:", h)
    fails += [("unguarded", t) for t in unguarded]
    fails += [("exit-conditioned cash", h) for h in lookahead]
    fails += [("exit-filtered source", h) for h in provenance]
    # SELF-TEST 1, teeth against a topic with NO guard at all. Rewriting the
    # detector to anchor on a bound name rather than on `len(...)` could easily
    # leave it matching nothing, and a detector that matches nothing looks
    # exactly like a corpus with nothing wrong in it.
    p3_none = ast.parse("MIN_STOCKS = 10\ndef f(d):\n    return d\n")
    if guard_hits(p3_none) or floors(p3_none) != {"MIN_STOCKS": 10}:
        print("    SELF-TEST FAIL: gate 3 no longer recognises an UNGUARDED "
              "floor topic; a topic with no post-price guard would pass")
        fails.append(("gate 3 unguarded-probe", "unguarded probe not detected"))
    # SELF-TEST 2, teeth against the B005 form this change removes.
    p3_bad = ast.parse("MIN_STOCKS = 10\ndef f(d):\n"
                       "    clean, skipped = filter_returns(d)\n"
                       "    if len(clean) < MIN_STOCKS:\n        return 0\n")
    if not lookahead_hits(p3_bad) or guard_hits(p3_bad):
        print("    SELF-TEST FAIL: gate 3 no longer flags the exit-conditioned "
              "`len(clean) < MIN_STOCKS` guard it was rewritten to catch")
        fails.append(("gate 3 lookahead-probe", "probe not flagged"))
    # SELF-TEST 3, negative control: the corrected form must be ACCEPTED, or the
    # gate cannot be satisfied by fixing the code and gets disabled instead.
    p3_ok = ast.parse("MIN_STOCKS = 10\ndef f(d):\n"
                      "    buyable = entry_buyable(d, min_entry_price=1.0)\n"
                      "    if buyable < MIN_STOCKS:\n        return 0\n")
    if not guard_hits(p3_ok) or lookahead_hits(p3_ok):
        print("    SELF-TEST FAIL: gate 3 rejects the corrected form")
        fails.append(("gate 3 false positive", "clean probe flagged"))
    # SELF-TEST 4, teeth against the regression the bound name cannot see: the
    # guard reads `buyable`, but `buyable` was counted over an EXIT-FILTERED
    # collection. Both other probes stay green on this, which is the point.
    p3_prov = ast.parse(
        "MIN_STOCKS = 10\ndef f(symbols, e, x, m):\n"
        "    symbol_data = [(s, e.get(s), x.get(s), m.get(s)) for s in symbols\n"
        "                   if e.get(s) and x.get(s)]\n"
        "    buyable = entry_buyable(symbol_data)\n"
        "    if buyable < MIN_STOCKS:\n        return 0\n")
    if not provenance_hits(p3_prov):
        print("    SELF-TEST FAIL: gate 3 no longer flags entry_buyable() over an "
              "EXIT-FILTERED collection -- the look-ahead can be reintroduced "
              "under the corrected bound name")
        fails.append(("gate 3 provenance-probe", "exit-filtered source not flagged"))
    # SELF-TEST 5, negative control for the same detector. The two-argument
    # helper and an unfiltered comprehension must both stay clean, or the gate
    # is unsatisfiable and gets deleted rather than fixed.
    p3_prov_ok = ast.parse(
        "MIN_STOCKS = 10\ndef f(symbols, e, x, m):\n"
        "    symbol_data = [(s, e.get(s), x.get(s), m.get(s)) for s in symbols\n"
        "                   if e.get(s)]\n"
        "    a = entry_buyable(symbol_data)\n"
        "    b = entry_buyable_prices(symbols, e)\n"
        "    return a + b\n")
    if provenance_hits(p3_prov_ok):
        print("    SELF-TEST FAIL: gate 3 provenance check flags the CORRECT form")
        fails.append(("gate 3 provenance false positive", "clean probe flagged"))
    # SELF-TEST 6, per-bucket floor: each B005 form flagged, the current source shape accepted.
    _B = ("MIN_BUCKET_STOCKS = 10\ndef f(tracks, eps, track_data, valid):\n"
          "    buyable = {name: entry_buyable_prices(list(p), eps, 1.0) for name, p in tracks}\n"
          "    cash = {name for name, _ in tracks if %s}\n"
          "    return [p for p in valid if p[f'{t}_buyable'] >= MIN_BUCKET_STOCKS]\n")
    for label, cond in (
            ("cash read off the post-filter count", "track_data[name]['count'] < MIN_BUCKET_STOCKS"),
            ("the guard plus a post-filter clause", "buyable[name] < MIN_BUCKET_STOCKS "
                                                    "or track_data[name]['count'] < MIN_BUCKET_STOCKS"),
            ("the screened count", "len(dict(tracks)[name]) < MIN_BUCKET_STOCKS")):
        if not bucket_guard_hits(ast.parse(_B % cond), 10)[1]:
            print(f"    SELF-TEST FAIL: gate 3 no longer flags {label} on a per-bucket floor")
            fails.append(("gate 3 bucket probe", label))
    if not bucket_guard_hits(ast.parse((_B % "buyable[name] < MIN_BUCKET_STOCKS")
                                       .replace("= 10", "= 9")), 10)[1]:
        print("    SELF-TEST FAIL: gate 3 accepts a per-bucket floor of 9")
        fails.append(("gate 3 bucket probe", "floor value"))
    if bucket_guard_hits(ast.parse(_B % "buyable[name] < MIN_BUCKET_STOCKS"), 10)[1]:
        print("    SELF-TEST FAIL: gate 3 flags the CORRECT per-bucket guard")
        fails.append(("gate 3 bucket false positive", "clean probe flagged"))

    # ---- gate 4: schema (per-period data published)
    missing = []
    for t in floor_topics:
        if t in SCHEMA_EXEMPT:
            continue
        src = (ROOT / t / "backtest.py").read_text()
        if '"period_data"' not in src:
            missing.append(t)
    print(f"4 SCHEMA    {len(floor_topics) - len(missing) - len(SCHEMA_EXEMPT)}"
          f"/{len(floor_topics) - len(SCHEMA_EXEMPT)} publish period_data "
          f"(exempt: {list(SCHEMA_EXEMPT)})")
    for t in missing:
        print("    MISSING period_data:", t)
    fails += [("no period_data", t) for t in missing]

    # ---- gate 5: holdings reads the post-filter book
    bad = []
    for t in floor_topics:
        if t in HOLDINGS_EXEMPT:
            continue
        tree = parse(t)
        for node in ast.walk(tree):
            if isinstance(node, ast.Dict):
                for k, v in zip(node.keys, node.values):
                    if not (isinstance(k, ast.Constant) and k.value == "holdings"):
                        continue
                    expr = ast.unparse(v)
                    if expr.startswith("f'CASH") or expr.startswith('f"CASH'):
                        continue          # cash branches name no stocks
                    names = {n.id for n in ast.walk(v) if isinstance(n, ast.Name)}
                    if names & {"symbols", "portfolio", "stocks"}:
                        bad.append((t, node.lineno, expr[:70]))
    print(f"5 HOLDINGS  {len(floor_topics) - len(HOLDINGS_EXEMPT) - len(bad)}"
          f"/{len(floor_topics) - len(HOLDINGS_EXEMPT)} report the priced book")
    for b in bad:
        print("    PRE-FILTER LIST:", b)
    fails += bad

    # ---- gate 6: scope
    # Union of the working tree and everything already committed on this branch, so
    # the gate keeps its teeth after the work is committed. Checking only
    # `git status` would report a clean tree and pass vacuously.
    touched = set()
    for line in subprocess.run(["git", "status", "--porcelain"], cwd=ROOT,
                               capture_output=True, text=True).stdout.splitlines():
        touched.add(line[3:].strip().strip('"'))
    committed = subprocess.run(["git", "diff", "main...HEAD", "--name-only"], cwd=ROOT,
                               capture_output=True, text=True)
    if committed.returncode == 0:
        touched.update(p for p in committed.stdout.split() if p)
    stray = sorted(p for p in touched if not (
        p.endswith("/backtest.py")
        or p.startswith("scripts/")
        # Chart scripts are in scope as a CLASS, not one at a time. Fixing
        # invested_periods removes the accidental filter that kept
        # benchmark-truncated legs out of ranked comparisons, so every file
        # gating on it has to read window_truncated too -- 42 of them. An
        # enumerated allow-list here would have to be edited in lockstep with
        # gate 12 and would say less than gate 12 already says: gate 12 checks
        # the PREDICATE in every one of these files, which is a tighter
        # constraint than naming the files.
        or p.endswith("/generate_charts.py")
        # A rerun commits generated output: the rerun topics' results/ and charts/ data files.
        or (p.split("/")[0] in RERUN_TOPICS and p.count("/") >= 2
            and p.split("/")[1] in ("results", "charts") and p.endswith((".json", ".png", ".csv")))
        or p in SCOPE_ALLOW))
    print(f"6 SCOPE     {len(touched)} files changed, {len(stray)} outside "
          f"*/backtest.py + scripts/ + {len(SCOPE_ALLOW)} allowed")
    for s in stray:
        print("    OUT OF SCOPE:", s)
    fails += [("out of scope", s) for s in stray]

    # ---- gate 7: cash is counted over the EXECUTED collection, never `valid`
    #
    # B006. This gate previously asserted the opposite. That was convention (A):
    # make cash_periods share a denominator with n_periods by counting both over
    # `valid`. It bought coherence by discarding real cash periods, and it broke
    # the one topic that had already solved this correctly (52-week-low, commit
    # 3c39bcb), which counts cash over the full run and publishes
    # total_rebalances alongside a smaller n_periods.
    #
    # The convention now is that they are DIFFERENT populations:
    #   cash_periods   counted over `executed` -- every rebalance the strategy
    #                  ran (portfolio_return is not None, so trailing stubs drop)
    #   n_periods      len(valid) -- executed AND benchmark-priced
    # They are never compared. That is what preserves the honest full-window
    # cash rate: Norway sat in cash for 84 of 95 rebalances, not 84 of the 50
    # that ^OSEAX (which starts 2013-03-05) happened to price.
    py_files = sorted(ROOT.glob("*/*.py")) + [ROOT / "window_backtest.py"]
    wrong, checked = [], 0
    for f in py_files:
        src = f.read_text()
        rel = str(f.relative_to(ROOT))
        colls = re.findall(r"cash_periods\s*=\s*sum\(1 for \w+ in (\w+)", src)
        if colls:
            checked += 1
        for coll in colls:
            if coll == "valid":
                wrong.append((rel, f"counts cash over `{coll}`, not the "
                                   "executed collection"))
        if re.search(r'"invested_periods":\s*len\(valid\)\s*-\s*cash_periods', src):
            wrong.append((rel, "derives invested_periods from len(valid)"))
        # Anchored on the RATIO, not on the label. It used to require the
        # literal phrase "Cash periods: ", which sector-pe-compression spells
        # "SPY periods (no compression): " -- so the last surviving instance of
        # the shape sat in the corpus with this gate green over it. A label is
        # free to be reworded; the denominator is what this gate is about.
        if re.search(r"\{cash_periods\} / \{len\(valid\)\}", src):
            wrong.append((rel, "prints the cash rate over len(valid)"))
        # The pe-compression-style assert bound a full-window count to the
        # truncated metrics window. Anchored so the explanatory COMMENT that
        # replaced it does not match.
        if re.search(r"^\s*assert\s+0\s*<=\s*len\(valid\)\s*-\s*cash_periods",
                     src, re.M):
            wrong.append((rel, "pe-compression-style assert reintroduced"))
    wrong = sorted(set(wrong))
    print(f"7 CASHCOUNT {checked - len(set(w[0] for w in wrong))}/{checked} "
          "count cash over the executed collection")
    for rel, why in wrong:
        print(f"    WRONG SCOPE: {rel} -- {why}")
    fails += [("cash scope", f"{rel}: {why}") for rel, why in wrong]

    bad_cohorts = cohort_problems(ROOT)
    print(f"7b COHORT    {len(COHORTS)} annual strategies, {len(bad_cohorts)} accounting problems")
    for topic, why in bad_cohorts:
        print(f"    COHORT: {topic}: {why}")
    fails += bad_cohorts

    # ---- gate 8: universal adoption of the shared helper
    #
    # Scoped, not "every build_output". A build_output is IN SCOPE if the dict it
    # returns names one of the accounting keys; those with no period-accounting
    # concept at all are listed as exempt rather than forced to carry
    # meaningless fields.
    #
    # ***TRAP, hit for real while writing this***: ast.unparse renders string
    # literals with SINGLE quotes, so a substring test for '"cash_periods"'
    # against unparsed source matches NOTHING and the gate passes vacuously on
    # every file. This gate inspects ast.Dict key NODES, never unparsed text,
    # and the coverage self-test below catches a regression back to that.
    OWNED = {"n_periods", "cash_periods", "invested_periods", "total_rebalances"}

    def dict_literals(tree):
        return [n for n in ast.walk(tree) if isinstance(n, ast.Dict)]

    def owned_keys(d):
        """Owned keys this dict actually COMPUTES.

        Two shapes are deliberately not period accounting and are excluded by
        structure rather than by an exemption list, so a new topic in either
        shape needs no maintenance here:

        COHORT DICTS. Gate 7b checks the six annual topics sharing a single
        benchmark window but separate cohort counts. Cash-conversion has a
        separate per-bucket floor checked by gate 3.

        PASSTHROUGH READS. Merge and audit scripts copy a value straight out of
        a record already on disk (`v.get("invested_periods")`). They report what
        a run produced; they do not compute it. Rewriting them to call the
        helper would invent numbers rather than carry them.
        """
        out = set()
        for k, v in zip(d.keys, d.values):
            if not (isinstance(k, ast.Constant) and k.value in OWNED):
                continue
            if isinstance(v, ast.Dict):
                continue                       # cohort mapping, not a count
            src = ast.unparse(v)
            if re.search(r'\.get\(\s*[\'"]' + re.escape(k.value) + r'[\'"]', src):
                continue                       # passthrough read
            if re.search(r'\[\s*[\'"]' + re.escape(k.value) + r'[\'"]\s*\]', src):
                continue                       # passthrough subscript
            out.add(k.value)
        return out

    def has_acct_splat(d):
        """A None key in an ast.Dict is a ** splat. Accept it when its value is a
        period_accounting() call or a name bound from one."""
        for k, v in zip(d.keys, d.values):
            if k is not None:
                continue
            src = ast.unparse(v)
            if "period_accounting" in src or src.strip().lstrip("_") == "acct":
                return True
        return False

    # A dict is doing PERIOD ACCOUNTING, and so must use the helper, when it
    # computes a relationship between the counts: an invested_periods or a
    # total_rebalances, or both an n_periods and a cash_periods. The B006 defect
    # is precisely that relationship going wrong. A dict computing only ONE
    # count states a fact with nothing to contradict it, so there is nothing for
    # the helper to own -- e.g. sector-correlation's regime study and
    # 52-week-low/run_concentration.py publish n_periods alone, and
    # pairs-multi-pair's per-pair diversification table publishes cash_periods
    # alone.
    def is_accounting(keys):
        return bool(keys & {"invested_periods", "total_rebalances"}) or \
            {"n_periods", "cash_periods"} <= keys

    ACCOUNTING_EXEMPT = {
        # Merges per-exchange CSVs into a comparison JSON and publishes
        # "invested_periods": len(period_returns) with no cash count anywhere.
        # That number is really the count of periods that produced a return,
        # i.e. executed periods, mislabelled as invested. Fixing the label needs
        # a cash count this script's CSV inputs do not carry, so it needs a
        # re-run to fix properly and is logged in DATA_QUALITY_ISSUES.md rather
        # than papered over with an invented number here.
        "capex-efficiency/merge_results.py":
            "publishes invested_periods with no cash count; see "
            "DATA_QUALITY_ISSUES.md",
        # Declares the expected record shape as a key -> type map so it can
        # CHECK records. It does not produce one, so there is nothing here for
        # the helper to compute.
        "scripts/test_build_output_synthetic.py":
            "declares the expected schema as a key -> type map, not a record",
        # Read-only scanner. Its only accounting-shaped dicts are the synthetic
        # in-memory fixtures the truncation detector's self-test is built from,
        # which exist precisely so that detector is not tested solely against
        # the corpus it scans. It never writes a results record.
        "scripts/scan_results_invariant.py":
            "synthetic self-test fixtures; the scanner writes nothing",
    }

    in_scope, bad8 = [], []
    for f in py_files:
        try:
            tree = ast.parse(f.read_text())
        except SyntaxError:
            continue
        rel = str(f.relative_to(ROOT))
        if rel in ACCOUNTING_EXEMPT:
            continue
        for d in dict_literals(tree):
            ok = owned_keys(d)
            splat = has_acct_splat(d)
            if not splat and not is_accounting(ok):
                continue
            if not ok and not splat:
                continue
            in_scope.append((rel, d.lineno))
            if ok and splat:
                bad8.append((rel, d.lineno,
                             f"splats the helper AND hard-codes {sorted(ok)}"))
            elif ok and not splat:
                bad8.append((rel, d.lineno,
                             f"hard-codes {sorted(ok)} instead of splatting "
                             "period_accounting()"))
    print(f"8 ACCOUNTING {len(in_scope) - len(bad8)}/{len(in_scope)} "
          "accounting dicts take their counts from period_accounting() "
          f"(exempt: {list(ACCOUNTING_EXEMPT)})")
    for b in bad8:
        print("    HAND-ROLLED:", b)
    fails += [("hand-rolled accounting", b) for b in bad8]
    # SELF-TEST, positive control. Coverage alone does NOT protect this gate:
    # every conforming dict is in scope via its ** splat, so an owned_keys()
    # that silently matches nothing keeps the count at 71 while quietly failing
    # to flag a single hand-rolled dict. (Verified: with owned_keys() gated on
    # an ast.unparse substring -- which renders string literals with SINGLE
    # quotes, so a '"cash_periods"' test matches nothing -- a hand-rolled
    # build_output goes completely undetected.) So feed the detector a dict that
    # MUST be flagged and check that it is.
    probe = ast.parse(
        'x = {"universe": u, "n_periods": len(valid), '
        '"cash_periods": c, "invested_periods": len(valid) - c}')
    probe_dict = next(n for n in ast.walk(probe) if isinstance(n, ast.Dict))
    probe_keys = owned_keys(probe_dict)
    if not is_accounting(probe_keys) or has_acct_splat(probe_dict):
        print("    SELF-TEST FAIL: the detector no longer flags a hand-rolled "
              f"accounting dict (owned_keys returned {sorted(probe_keys)}); "
              "gate 8 is passing vacuously")
        fails.append(("gate 8 vacuous", sorted(probe_keys)))
    if len(in_scope) < 60:
        print(f"    SELF-TEST FAIL: only {len(in_scope)} accounting dicts found; "
              "the AST walk has probably stopped matching")
        fails.append(("gate 8 coverage", len(in_scope)))

    # ---- gate 9: no cash percentage still divides by the metrics window
    # Two distinct shapes. A single pattern anchored on the literal
    # "cash_periods" catches only the second and leaves all 55 printers unguarded.
    # Shape 1, the run_all summary printers: `cash_periods` is bound to `cp` on
    # an earlier line, so a pattern anchored on the literal never reaches the
    # division. 52 of the 68 denominators are this shape.
    PRINTER = re.compile(
        r'cp\s*=\s*r\.get\("cash_periods".*?\n.*?cp\s*\*\s*100\s*/\s*'
        r'(?:n|n_periods|n_years)\b', re.S)
    # Shape 2, chart files that divide inline by a named metrics-window key.
    INLINE = re.compile(
        r'cash_periods.{0,80}?/\s*(?:max\()?\s*(?:\w+\.get\(|\w+\[)?\s*'
        r'["\']?(?:n_periods|n_years)\b', re.S)
    # Shape 3, chart files that bind the metrics window to a local `n` first and
    # then divide by it. Missed by both patterns above, and it is how eight of
    # the generate_charts.py files were written.
    LOCAL_N = re.compile(
        r'n\s*=\s*\w+\.get\(\s*["\'](?:n_periods|n_years)["\'].*?\n.*?'
        r'cash_periods.{0,60}?/\s*n\b', re.S)
    # Shape 4, an f-string that prints "cash/window" as a RATIO rather than
    # dividing. Missed by all three patterns above: there is no arithmetic to
    # anchor on, and the `{r['` between the slash and n_periods defeats INLINE's
    # bounded gap. Both run_all_exchanges.py comparison tables were written this
    # way and stayed wrong while gate 9 reported 324/324 clean.
    # The negative lookahead lets the correct form through: a divisor that reads
    # `total_rebalances` first and falls back to n_periods for pre-B006 files is
    # right, and flagging it would make the gate unfixable-by-fixing.
    FSTRING_RATIO = re.compile(
        r"cash_periods.{0,40}?\}\s*/\s*\{(?![^}]*total_rebalances)"
        r"[^}]{0,60}?n_periods\b")
    bad9 = []
    for f in py_files:
        src = f.read_text()
        rel = str(f.relative_to(ROOT))
        # This file carries the shape-4 probe literals below, so without the
        # exclusion the gate flags its own self-test. (Gate 11 hit the same
        # trap on its anchor constant.) Everything else in scripts/ is still
        # scanned.
        if FSTRING_RATIO.search(src) and rel != "scripts/verify_floor_guard.py":
            bad9.append((rel, "f-string pairs the cash count with the metrics "
                              "window as a ratio"))
        if PRINTER.search(src):
            bad9.append((rel, "summary printer divides cash by the metrics window"))
        if INLINE.search(src):
            bad9.append((rel, "inline cash pct divides by the metrics window"))
        if LOCAL_N.search(src):
            bad9.append((rel, "cash pct divides by a local bound to the "
                              "metrics window"))
    print(f"9 DENOMINATOR {len(py_files) - len(set(b[0] for b in bad9))}"
          f"/{len(py_files)} files free of metrics-window cash denominators")
    for b in bad9:
        print("    WRONG DENOMINATOR:", b)
    fails += [("cash denominator", b) for b in bad9]
    # SELF-TEST for shape 4. It is the newest and the most regex-fragile of the
    # four (a negative lookahead plus two bounded gaps), and a pattern that
    # matches nothing is indistinguishable from a pattern that finds nothing.
    # Positive: the exact line both run_all comparison tables shipped with.
    # Negative: the fixed form, which must be allowed through or the gate could
    # not be satisfied by fixing the code.
    p9_bad = ("f\"{p['max_drawdown']:>7.1f}% "
              "{r['cash_periods']:>5}/{r['n_periods']:<1} \"")
    p9_ok = ("f\"{r['cash_periods']:>5}"
             "/{r.get('total_rebalances') or r['n_periods']:<1} \"")
    if not FSTRING_RATIO.search(p9_bad):
        print("    SELF-TEST FAIL: gate 9 shape 4 no longer flags the "
              "cash/n_periods f-string ratio it was added for")
        fails.append(("gate 9 shape 4 vacuous", "probe not flagged"))
    if FSTRING_RATIO.search(p9_ok):
        print("    SELF-TEST FAIL: gate 9 shape 4 flags the corrected form; "
              "the gate cannot be satisfied by fixing the code")
        fails.append(("gate 9 shape 4 false positive", "clean probe flagged"))

    # ---- gate 10: every call to the shared helper actually BINDS the callee
    #
    # This gate exists because the class it catches shipped. qarp/backtest.py
    # called period_accounting() while importing only
    # `compute_metrics as _compute_metrics, compute_annual_returns,
    # format_metrics` -- qarp is the one topic that ALIASES the metrics import,
    # so a mechanical edit keyed on the common `from metrics import
    # compute_metrics, ...` shape skipped it. Every gate above passed with that
    # defect live: the module IMPORTS clean (gate 2) because the call sits
    # inside build_output, which main() reaches only under `if args.output:`.
    # So the backtest ran to completion and then died with NameError while
    # writing its record -- after the work, discarding the results.
    #
    # Why the existing dynamic harnesses could not have caught it:
    # test_build_output_synthetic.py only drives the canonical 9-arg signature,
    # and test_noncanonical_build_output.py's binding check collects names from
    # a Call's `.args` and `.keywords` -- the ARGUMENTS -- and never inspects
    # the callee itself. 13 topics are executed by neither. A static gate over
    # every call site is the only check that reaches all of them.
    # entry_buyable/entry_buyable_prices are in here for the same reason: the
    # B005 correction added one call and one import to each of 66 files, and a
    # missed import is invisible to every other gate until a real run dies. Gate
    # 2 does not catch it (the call is inside run_backtest), and the dynamic
    # harness cannot reach graham-timing, sector-momentum or sector-rotation at
    # all. This static walk is the only check that covers all 66.
    HELPERS = {"period_accounting", "period_window_label", "cohort_period_accounting", "cohort_period_label",
               "warn_if_truncated", "entry_buyable", "entry_buyable_prices"}

    def bound_names(tree):
        """Names bound at any scope in the file: imports, defs, assignments.

        Deliberately scope-blind. A name bound anywhere is good enough to prove
        the callee is not simply absent, which is the defect class here; a
        genuine scoping error would surface as a NameError under the dynamic
        harnesses instead.
        """
        out = set()
        for n in ast.walk(tree):
            if isinstance(n, ast.ImportFrom):
                out.update(a.asname or a.name for a in n.names)
            elif isinstance(n, ast.Import):
                out.update((a.asname or a.name).split(".")[0] for a in n.names)
            elif isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef,
                                ast.ClassDef)):
                out.add(n.name)
            elif isinstance(n, ast.Assign):
                out.update(t.id for t in n.targets if isinstance(t, ast.Name))
            elif isinstance(n, (ast.AnnAssign, ast.NamedExpr)):
                if isinstance(n.target, ast.Name):
                    out.add(n.target.id)
            elif isinstance(n, ast.arg):
                out.add(n.arg)
        return out

    def unbound_helper_calls(tree):
        """(callee, lineno) for bare-name helper calls whose name is unbound.

        Attribute calls (`metrics.period_accounting(...)`) are not bare Names
        and are correctly ignored: their binding is the module import, which
        gate 2 already proves.
        """
        names = bound_names(tree)
        return [(n.func.id, n.lineno) for n in ast.walk(tree)
                if isinstance(n, ast.Call) and isinstance(n.func, ast.Name)
                and n.func.id in HELPERS and n.func.id not in names]

    # Root .py files host the helper itself, so scan them too.
    bind_files = [f for f in sorted(ROOT.glob("*/*.py")) + sorted(ROOT.glob("*.py"))
                  if any(h in f.read_text() for h in HELPERS)]
    bad10, call_sites = [], 0
    for f in bind_files:
        try:
            tree = ast.parse(f.read_text())
        except SyntaxError as e:
            bad10.append((str(f.relative_to(ROOT)), 0, f"does not parse: {e}"))
            continue
        call_sites += sum(1 for n in ast.walk(tree)
                          if isinstance(n, ast.Call)
                          and isinstance(n.func, ast.Name)
                          and n.func.id in HELPERS)
        for name, lineno in unbound_helper_calls(tree):
            bad10.append((str(f.relative_to(ROOT)), lineno,
                          f"calls {name}() but never binds the name -- "
                          "NameError at write time"))
    print(f"10 BINDING {call_sites - len(bad10)}/{call_sites} helper call sites "
          f"bind their callee ({len(bind_files)} files scanned)")
    for b in bad10:
        print("    UNBOUND CALLEE:", b)
    fails += [("unbound callee", b) for b in bad10]
    # SELF-TEST, positive control. A binding check that collects the wrong node
    # set passes vacuously on a clean tree and looks identical to a working one.
    # That is exactly how test_noncanonical_build_output.py's version went
    # blind. So feed the detector the qarp defect verbatim and require a flag.
    probe10 = ast.parse(
        "from metrics import compute_metrics as _compute_metrics, "
        "format_metrics\ndef build_output(results, valid, c):\n"
        "    return {**period_accounting(results, valid, c)}\n")
    if not unbound_helper_calls(probe10):
        print("    SELF-TEST FAIL: the detector no longer flags an unbound "
              "period_accounting() call; gate 10 is passing vacuously")
        fails.append(("gate 10 vacuous", "probe not flagged"))
    # And the negative control: a correctly-imported call must NOT be flagged,
    # or the gate is a tripwire that fires on everything and gets disabled.
    probe10_ok = ast.parse(
        "from metrics import period_accounting, warn_if_truncated\n"
        "x = period_accounting(a, b, c)\nwarn_if_truncated(x)\n")
    if unbound_helper_calls(probe10_ok):
        print("    SELF-TEST FAIL: gate 10 flags a correctly-imported call")
        fails.append(("gate 10 false positive", "clean probe flagged"))
    # MEASURED, not guessed: 170 call sites at this tip (101 period-accounting
    # plus the 66 entry_buyable* guards and the helper definitions themselves).
    # The floor sits a little under that so a topic being retired does not fail
    # the gate, while a walk that stops matching still does.
    if call_sites < 150:
        print(f"    SELF-TEST FAIL: only {call_sites} helper call sites found; "
              "the AST walk has probably stopped matching")
        fails.append(("gate 10 coverage", call_sites))

    # ---- gate 11: the measured window has a READER, not just a writer
    #
    # Defect (b) is a labelling failure, so writing window_label into the JSON
    # fixes nothing on its own -- a field nothing reads changes no heading. The
    # provenance block shipped with exactly one consumer in the whole repo, and
    # that one was a DEAD STORE (nse_arena/framework.py collected window_label
    # into its row dict and print_comparison never emitted it). Meanwhile the
    # stderr warning, the only live channel, was captured and discarded by
    # scripts/batch_rerun_diff.py -- the tool the re-run campaign uses to build
    # its log. Both are now wired, and this gate keeps them wired.
    #
    # Anchored on the summary printers because that table is where a blog or
    # README window actually gets copied from. It prints to STDOUT while the
    # warning goes to STDERR, so a `> log.txt` re-run keeps the numbers and
    # loses the caveat unless the note is in the table itself.
    PRINTER_ANCHOR = "cash_pct = round(cp * 100 / tr, 0) if tr > 0 else 0"
    bad11, printers = [], 0
    for f in py_files:
        src = f.read_text()
        rel = str(f.relative_to(ROOT))
        # Skip this file: it names the anchor as a literal, so without the
        # exclusion the gate counts itself as a 55th printer and passes on its
        # own comment text. Found by the count reading 55 against a known 54.
        if PRINTER_ANCHOR not in src or rel.startswith("scripts/"):
            continue
        printers += 1
        if "window_truncated" not in src or "window_label" not in src:
            bad11.append((rel, "summary printer does not surface the measured "
                               "window; a truncated leg prints its cash rate "
                               "with nothing to say the window was cut"))
    print(f"11 PROVENANCE {printers - len(bad11)}/{printers} summary printers "
          "surface the measured window")
    for b in bad11:
        print("    NO WINDOW NOTE:", b)
    fails += [("window note missing", b) for b in bad11]
    # The two single-file readers, checked by name because each is a distinct
    # channel and losing either is silent.
    READERS = {
        "scripts/batch_rerun_diff.py": (
            'ln.startswith("WARNING ")',
            "the re-run campaign's log would swallow every truncation warning"),
        "nse_arena/framework.py": (
            "MEASURED {r['window_label']}",
            "window_label would go back to being a dead store"),
    }
    for rel, (needle, why) in READERS.items():
        p = ROOT / rel
        if not p.exists() or needle not in p.read_text():
            print(f"    READER LOST: {rel} no longer contains {needle!r} -- {why}")
            fails.append(("provenance reader lost", rel))
    if printers < 50:
        print(f"    SELF-TEST FAIL: only {printers} summary printers found; "
              "the anchor has probably drifted")
        fails.append(("gate 11 coverage", printers))

    # ---- gate 12: chart inclusion must read the measured window
    #
    # Fixing invested_periods removes an ACCIDENTAL filter. `invested_periods
    # > 0` is the standard "did this leg produce data" gate in 42 chart files.
    # Under the old arithmetic a benchmark-truncated leg produced a NEGATIVE
    # invested_periods and silently failed it. Under
    # `invested_periods = total_rebalances - cash_periods` it is always >= 0, so
    # the leg re-enters -- measured over roughly half the window its siblings are
    # measured over, under a footer still claiming the full span. Seven legs flip
    # on the committed corpus (deleveraging, ev-ebitda, oversold-quality,
    # relative-strength, value-momentum, volume-confirmed-momentum, yield-gap),
    # all OSL, and the direction is flattering: max drawdown roughly half the
    # sibling median in every one, CAGR above the sibling median in six.
    #
    # So chart inclusion now reads window_truncated as well. That is not a new
    # editorial choice -- it reproduces deliberately what the old arithmetic did
    # by accident. Whether a truncated leg should instead appear WITH its
    # measured window annotated on the bar is a real editorial question and it
    # stays open for a human; excluding is the conservative default.
    #
    # These files json.load at module scope, so this gate is static. Importing
    # them would execute a file read on a clean checkout.
    def _mentions(node, name):
        return any(isinstance(n, ast.Constant) and n.value == name
                   for n in ast.walk(node))

    def chart_gate_hits(tree):
        """Gating expressions that read invested_periods but not window_truncated.

        Descends tracking the NEAREST enclosing function rather than walking the
        module and every function separately: the latter collects each condition
        twice, once with no function in scope, and the helper exemption below
        then never applies.
        """
        out = []

        def visit(node, fn):
            if isinstance(node, ast.FunctionDef):
                fn = node
            conds = []
            if isinstance(node, ast.comprehension):
                conds += node.ifs
            elif isinstance(node, ast.If):
                conds.append(node.test)
            elif isinstance(node, ast.Return) and node.value is not None:
                conds.append(node.value)
            for c in conds:
                if _mentions(c, "invested_periods") and not _mentions(c, "window_truncated"):
                    # A predicate helper (deleveraging's is_clean,
                    # interest-coverage's) may reject the truncated leg on an
                    # earlier line of its own body instead of inline.
                    if fn is not None and _mentions(fn, "window_truncated"):
                        continue
                    out.append(c.lineno)
            for ch in ast.iter_child_nodes(node):
                visit(ch, fn)

        visit(tree, None)
        return sorted(set(out))

    bad12, charts = [], 0
    for p in sorted(ROOT.glob("*/generate_charts.py")):
        src = p.read_text()
        if "invested_periods" not in src:
            continue
        charts += 1
        for lineno in chart_gate_hits(ast.parse(src)):
            bad12.append((f"{p.parent.name}/generate_charts.py", lineno))
    print(f"12 CHARTS     {charts - len({f for f, _ in bad12})}/{charts} chart files "
          "gate inclusion on window_truncated as well as invested_periods")
    for b in bad12:
        print("    TRUNCATED LEG COULD RE-ENTER:", b)
    fails += [("chart gate ignores window_truncated", b) for b in bad12]
    # SELF-TEST, both directions. A detector that matches nothing looks exactly
    # like a corpus with nothing wrong in it.
    p12_bad = ast.parse('x = [k for k, v in d.items() if v["invested_periods"] > 0]\n')
    if not chart_gate_hits(p12_bad):
        print("    SELF-TEST FAIL: gate 12 no longer flags a bare invested_periods gate")
        fails.append(("gate 12 probe", "bare gate not flagged"))
    p12_ok = ast.parse('x = [k for k, v in d.items() if v["invested_periods"] > 0\n'
                       '     and not v.get("window_truncated", False)]\n')
    if chart_gate_hits(p12_ok):
        print("    SELF-TEST FAIL: gate 12 flags the corrected chart gate")
        fails.append(("gate 12 false positive", "clean probe flagged"))
    if charts < 40:
        print(f"    SELF-TEST FAIL: only {charts} chart files found; anchor drifted")
        fails.append(("gate 12 coverage", charts))

    # ---- gate 13: the entry funnel is present, entry-knowable and decodable
    #
    # B005 corrected which count the floor is compared against. It left the
    # decision UNAUDITABLE: a committed cash period says `stocks_held: 0` and
    # nothing else, so pre-screen cash and post-price cash are the same record.
    # Five of the six topics where the guard actually fires serialize only the
    # aggregate cash_periods, which lumps the two together, so the class could
    # not be measured from published artifacts at all -- only by git forensics
    # or a re-run. Three keys per period record close that at zero compute cost.
    #
    # `min_stocks` is in the record because the funnel alone cannot separate
    # guard-fired cash from a ZERO-SURVIVOR invested period. Correcting the
    # guard made the latter reachable (S6 in scripts/test_floor_guard.py) and it
    # also records stocks_held 0. Measured on the harness: S1 writes
    # buyable=3 floor=10, S6 writes buyable=15 floor=10, and only the floor
    # tells them apart. The floor also VARIES -- 5 for dogs-of-dow,
    # 52-week-low, graham-net-net and oversold-quality, 8 for trending-value,
    # 10 elsewhere -- so no scanner can supply one itself.
    bad13, records = [], 0
    for t in floor_topics:
        tree = parse(t)
        records += sum(1 for _ in period_dicts(tree))
        for lineno, why in funnel_hits(tree):
            bad13.append((t, lineno, why))
    print(f"13 FUNNEL     {len(floor_topics) - len({t for t, _, _ in bad13})}"
          f"/{len(floor_topics)} floor topics carry a valid entry funnel "
          f"({records} period records)")
    for b in bad13:
        print("    FUNNEL:", b)
    fails += [("entry funnel", b) for b in bad13]

    # SELF-TESTS. Each probe is a mistake someone could actually make, and each
    # must be caught by a DIFFERENT check inside funnel_hits -- a gate with one
    # live check and four dead ones passes this block just as well.
    _P = ("MIN_STOCKS = 10\ndef f(d, symbols, e):\n"
          "    clean, skipped = filter_returns(d)\n"
          "    buyable = entry_buyable(d)\n"
          "    r = []\n    r.append({%s})\n")

    def probe(body):
        return funnel_hits(ast.parse(_P % body))

    # positive controls
    for label, body in (
        ("no funnel keys at all",
         '"stocks_held": 0'),
        ("entry_buyable counted off the POST-FILTER book (B005 inside the "
         "audit field)",
         '"stocks_held": 0, "screened": 30, "entry_buyable": len(clean), '
         '"min_stocks": MIN_STOCKS'),
        ("min_stocks written as a literal, free to drift from the constant",
         '"stocks_held": 0, "screened": 30, "entry_buyable": buyable, '
         '"min_stocks": 10'),
        ("screened counted off the post-filter book",
         '"stocks_held": 0, "screened": len(clean), "entry_buyable": buyable, '
         '"min_stocks": MIN_STOCKS'),
        ("screened null while entry_buyable claims a count",
         '"stocks_held": 0, "screened": None, "entry_buyable": buyable, '
         '"min_stocks": MIN_STOCKS'),
    ):
        if not probe(body):
            print(f"    SELF-TEST FAIL: gate 13 no longer flags {label}")
            fails.append(("gate 13 probe", label))
    # negative controls: both accepted spellings must pass, or the gate cannot
    # be satisfied by writing the field correctly and gets deleted rather than
    # fixed. The second is capex-efficiency's, which counts inline because its
    # no-prices branch runs before `buyable` is bound.
    for label, body in (
        ("the bound-name form",
         '"stocks_held": 0, "screened": 30, "entry_buyable": buyable, '
         '"min_stocks": MIN_STOCKS'),
        ("the inline entry_buyable_prices() form",
         '"stocks_held": 0, "screened": 30, '
         '"entry_buyable": entry_buyable_prices(symbols, e), '
         '"min_stocks": MIN_STOCKS'),
        ("the never-screened form, both counts null",
         '"stocks_held": 0, "screened": None, "entry_buyable": None, '
         '"min_stocks": MIN_STOCKS'),
    ):
        if probe(body):
            print(f"    SELF-TEST FAIL: gate 13 flags {label}, which is CORRECT")
            fails.append(("gate 13 false positive", label))
    # Coverage. 64 topics record 3 period dicts and 2 record 4
    # (capex-efficiency's no-prices branch, cyclical-timing's signal-off
    # branch), so the anchor should find 200. A walk that stops matching
    # reports a clean corpus, which is what this catches.
    if records < 190:
        print(f"    SELF-TEST FAIL: only {records} period records found; the "
              "`stocks_held` anchor has drifted and the gate is near-vacuous")
        fails.append(("gate 13 coverage", records))

    # ---- gate 14: the exit-method default lives in data_utils only
    #
    # Stage B flips DEFAULT_EXIT_METHOD to ltp; that must be the whole change.
    # (a) no other file sets a default. (b) every call into an exit_method
    # signature passes the resolved method, never a literal: the run_backtest and
    # run_single defaults stay "drop", so an omitted one ignores the flip while
    # LtpExits still fills and the JSON still says ltp. That is each topic's own
    # main -> run_single -> run_backtest chain plus a run_backtest bound by a
    # static import; test_floor_guard.py loads topics via importlib to drive the
    # drop path on synthetic data, which this walk does not see. (c) a runner
    # forwards --exit-method unconditionally: forwarding only when != "drop" lets
    # the child's default decide, so after the flip an explicit
    # `--exit-method drop` would run ltp.
    bad_a, bad_b, bad_c, runners, exempt14, direct14, calls14 = [], [], [], [], [], 0, 0
    for f in sorted(ROOT.glob("*.py")) + sorted(ROOT.glob("*/*.py")):
        src = f.read_text()
        rel = str(f.relative_to(ROOT))
        if not any(k in src for k in ("exit-method", "exit_method", "run_backtest", "subprocess")):
            continue
        try:
            tree = ast.parse(src)
        except SyntaxError as e:
            bad_a.append((rel, 0, f"does not parse: {e}"))
            continue
        if rel != "data_utils.py":
            bad_a += [(rel, ln, why) for ln, why in exit_default_hits(tree)]
        direct14 += len(topic_run_backtest_calls(tree))
        calls14 += len(exit_method_calls(tree))
        bad_b += [(rel, ln, why) for ln, why in implicit_exit_calls(tree)]
        if spawns_topic_backtest(tree):
            runners.append(rel)
            if rel in FORWARD_EXEMPT and "exit-method" not in src and "exit_method" not in src:
                exempt14.append(rel)
                continue
            bad_c += [(rel, ln, why) for ln, why in forward_hits(tree)]
    bad14 = bad_a + bad_b + bad_c
    print(f"14 EXITDEFAULT {len(bad_a)} defaults set outside data_utils.py; "
          f"{len(runners) - len(exempt14) - len({r for r, _, _ in bad_c})}"
          f"/{len(runners) - len(exempt14)} runners forward --exit-method unconditionally; "
          f"{calls14 - len(bad_b)}/{calls14} calls into an exit_method signature pass the "
          f"resolved method ({direct14} via import) (exempt: {exempt14})")
    for b in bad14:
        print("    EXIT DEFAULT:", b)
    fails += [("exit-method default", b) for b in bad14]
    # SELF-TESTS. Positive controls are the shapes this gate was written
    # against, verbatim; negative controls are the fixed forms.
    p14 = {
        "runner-local default": (exit_default_hits,
            'ap.add_argument("--exit-method", choices=("drop", "ltp", "both"), default="drop")\n'),
        "hardcoded constant": (exit_default_hits, 'EXIT_METHOD = "drop"\n'),
        "second DEFAULT_EXIT_METHOD": (exit_default_hits, 'DEFAULT_EXIT_METHOD = "drop"\n'),
        "set_defaults literal": (exit_default_hits, 'ap.set_defaults(exit_method="ltp")\n'),
        "run_concentration call": (implicit_exit_calls,
            "import backtest as bt\n"
            "r = bt.run_backtest(con, d, m, use_costs=True, benchmark_symbol='SPY')\n"),
        "ltp object without the method": (implicit_exit_calls,
            "from backtest import run_backtest\nr = run_backtest(con, d, ltp=ltp)\n"),
        "imported call with a literal method": (implicit_exit_calls,
            'import backtest as bt\nr = bt.run_backtest(con, d, ltp=ltp, exit_method="drop")\n'),
        "in-module call without the method": (implicit_exit_calls,
            'def run_backtest(con, exit_method="drop"):\n    pass\n'
            "def main():\n    run_backtest(con)\n"),
        "in-module call with a positional literal": (implicit_exit_calls,
            'def run_single(ex, exit_method="drop"):\n    pass\nrun_single(ex, "ltp")\n'),
        "conditional forward (IfExp)": (forward_hits,
            'cmd = [sys.executable, S] + (["--exit-method", M] if M != "drop" else [])\n'),
        "conditional forward (if)": (forward_hits,
            'cmd = [sys.executable, S]\nif m != "drop":\n    cmd += ["--exit-method", m]\n'),
        "no forward at all": (forward_hits, 'cmd = [sys.executable, S, "--preset", p]\n'),
        "literal value forwarded": (forward_hits,
            'cmd = [sys.executable, S, "--exit-method", "drop"]\n'),
    }
    for label, (fn, src) in p14.items():
        if not fn(ast.parse(src)):
            print(f"    SELF-TEST FAIL: gate 14 no longer flags the {label} form")
            fails.append(("gate 14 probe", label))
    n14 = {
        "add_exit_method_arg": (exit_default_hits, "add_exit_method_arg(ap)\n"),
        "default=DEFAULT_EXIT_METHOD": (exit_default_hits,
            'ap.add_argument("--exit-method", default=data_utils.DEFAULT_EXIT_METHOD)\n'),
        "legacy-file fallback": (exit_default_hits, 'm = d.get("exit_method", "drop")\n'),
        "test patching the one source": (exit_default_hits,
            'data_utils.DEFAULT_EXIT_METHOD = "ltp"\n'),
        "explicit exit_method=": (implicit_exit_calls,
            "import backtest as bt\nr = bt.run_backtest(con, d, ltp=ltp, exit_method=m)\n"),
        "unrelated run_backtest": (implicit_exit_calls,
            "import batch_rerun_diff as brd\nr = brd.run_backtest('t', preset='us')\n"),
        "in-module call threading the parsed method": (implicit_exit_calls,
            'def run_backtest(con, exit_method="drop"):\n    pass\n'
            "def main():\n    run_backtest(con, exit_method=args.exit_method)\n"),
        "in-module positional pass": (implicit_exit_calls,
            'def run_single(ex, exit_method="drop"):\n    pass\nrun_single(ex, exit_method)\n'),
        "unconditional forward": (forward_hits,
            'cmd = [sys.executable, S, "--exit-method", M]\nif v:\n    cmd.append("--verbose")\n'),
        "forward under the __main__ guard": (forward_hits,
            'if __name__ == "__main__":\n    cmd = [sys.executable, S, "--exit-method", M]\n'),
        "gate_ltp's deliberate no-flag `default` run": (forward_hits,
            'cmd = [sys.executable, S, *([] if mode == "default" else ["--exit-method", mode])]\n'),
    }
    for label, (fn, src) in n14.items():
        if fn(ast.parse(src)):
            print(f"    SELF-TEST FAIL: gate 14 flags the {label} form, which is CORRECT")
            fails.append(("gate 14 false positive", label))
    # Coverage, measured: 6 topic runners + batch_rerun_diff; dogs-of-dow,
    # interest-coverage and 52-week-low/run_concentration call run_backtest;
    # 186 calls in all into an exit_method signature, across 78 files.
    if len(runners) < 7 or direct14 < 3 or calls14 < 175:
        print(f"    SELF-TEST FAIL: found {len(runners)} runners, {direct14} imported "
              f"run_backtest calls and {calls14} exit_method calls; the walk has probably "
              "stopped matching")
        fails.append(("gate 14 coverage", (len(runners), direct14, calls14)))

    # ---- gate 15: data checks are opt-in per topic, and the cap goes only with M at every floor
    #
    # Every *.py at the root and under a topic directory (scripts/ holds the tests, data_utils the
    # definitions): outside DATA_CHECKS_TOPICS no use of the surface at all; inside it, each topic's
    # backtest.py must be fully wired (dc_wiring), and its committed results/*.json may carry only a
    # mode-on data_checks block (dc_committed_problems hands each file to dc_results_problem). A new
    # topic joins the dict in its own rerun.
    stray15, wiring15, used15 = [], [], {}
    for f in sorted(ROOT.glob("*.py")) + sorted(ROOT.glob("*/*.py")):
        rel = str(f.relative_to(ROOT))
        if rel.startswith("scripts/") or rel in ("data_utils.py", "window_backtest.py"):
            continue
        src = f.read_text()
        if not any(k in src for k in DC_NAMES + DC_KWARGS + ("max_single_return", "MAX_SINGLE_RETURN", "filter_returns")):
            continue
        try:
            tree = ast.parse(src)
        except SyntaxError:
            continue
        hits = dc_uses(tree)
        t = f.parent.name
        if t in DATA_CHECKS_TOPICS:
            used15[t] = used15.get(t, 0) + len(hits)
        else:
            stray15 += [(rel, ln, what) for ln, what in hits]
    for t, n_floors in DATA_CHECKS_TOPICS.items():
        p = ROOT / t / "backtest.py"
        if not p.exists():
            wiring15.append((t, 0, "in DATA_CHECKS_TOPICS but has no backtest.py"))
            continue
        wiring15 += [(t, ln, why) for ln, why in dc_wiring(ast.parse(p.read_text()), n_floors)]
        if not used15.get(t):
            wiring15.append((t, 0, "uses none of the data-checks surface"))
    n_res15, results15 = dc_committed_problems(ROOT)
    print(f"15 DATACHECKS {len(stray15)} uses outside {sorted(DATA_CHECKS_TOPICS)}; "
          f"{len(DATA_CHECKS_TOPICS) - len({t for t, _, _ in wiring15})}/{len(DATA_CHECKS_TOPICS)} opted-in "
          f"topics fully wired ({sum(used15.values())} uses); {n_res15} committed results carry a data_checks "
          f"block, {len(results15)} with a problem (not mode on, a hand-list fault, an unexplained same-bars pair, "
          f"a cost convention that isn't stated or doesn't reproduce, no or stale lag_rule, BCE-PY.TO in a period "
          f"exiting from {BCE_PY_FROM}, or a file on ur-{UR_SCAN_FROM} or later the instrument scan hasn't cleared)")
    for b in stray15:
        print("    NOT OPTED IN:", b)
    for b in wiring15:
        print("    WIRING:", b)
    for b in results15:
        print("    RESULTS:", b)
    fails += [("data checks outside the list", b) for b in stray15]
    fails += [("data checks wiring", b) for b in wiring15]
    fails += [("data checks results", b) for b in results15]
    # SELF-TESTS. Positive controls must be flagged, negative controls must pass.
    ok15 = ("from data_utils import filter_returns, DataChecks, load_cap_check, clean_price_cache, mark_nvdr_twins\n"
            "def fetch_data_via_api(c, e, d, dc=None):\n"
            "    load_cap_check(c, con, s, 1, dc.cfg)\n    clean_price_cache(con, b, d)\n    mark_nvdr_twins(con)\n"
            "def screen(con):\n    return con.execute(f'SELECT 1 FROM km WHERE {x} AND km.cap_used > ?')\n"
            "def run_backtest(con, dc=None):\n"
            "    clean, _ = filter_returns(d, min_entry_price=1.0, max_single_return=None)\n"
            "    clean = dc.hand(clean, e, x)\n"
            "def run_single(cr, data_checks='on'):\n    dc = DataChecks(data_checks)\n"
            "    con = fetch_data_via_api(cr, e, d, dc=dc)\n    run_backtest(con, dc=dc)\n")
    p15 = {
        "MAX_SINGLE_RETURN kept": ("MAX_SINGLE_RETURN = 2.0\n" + ok15),
        "the cap still passed": ok15.replace("max_single_return=None", "max_single_return=2.0"),
        "the cap left to the default": ok15.replace(", max_single_return=None", ""),
        "a raw marketCap floor": ok15.replace("km.cap_used > ?", "km.cap_used > ? AND km.marketCap > ?"),
        "a floor short": ok15.replace("km.cap_used > ?", "km.x > ?"),
        "M never loaded": ok15.replace("    load_cap_check(c, con, s, 1, dc.cfg)\n", ""),
        "run_single drops dc": ok15.replace("run_backtest(con, dc=dc)", "run_backtest(con)"),
        "the hand list skipped": ok15.replace("    clean = dc.hand(clean, e, x)\n", ""),
    }
    for label, src in p15.items():
        if not dc_wiring(ast.parse(src), 1):
            print(f"    SELF-TEST FAIL: gate 15 no longer flags {label}")
            fails.append(("gate 15 probe", label))
    if dc_wiring(ast.parse(ok15), 1):
        print(f"    SELF-TEST FAIL: gate 15 flags the CORRECT wiring: {dc_wiring(ast.parse(ok15), 1)}")
        fails.append(("gate 15 false positive", "wired probe"))
    ok15_v3 = (ok15.replace("from data_utils import ", "from data_utils import DATA_CHECKS_V3, ")
               .replace("\ndef fetch_data_via_api", "\nDATA_CHECKS = DATA_CHECKS_V3\ndef fetch_data_via_api")
               + "    sb = dc.same_bars(con, results, ur=ur)\n"
               + "    output.update({**({'same_bars': sb} if sb else {})})\n")
    for label, src in (
            ("dc-3 same_bars skipped", ok15_v3.replace("    sb = dc.same_bars(con, results, ur=ur)\n", "")),
            ("dc-3 same_bars drops ur", ok15_v3.replace(", ur=ur", "")),
            ("dc-3 same_bars on wrong receiver", ok15_v3.replace("dc.same_bars(", "other.same_bars(")),
            ("dc-3 same_bars key omitted", ok15_v3.replace("'same_bars': sb", "'other': sb")),
            ("dc-3 same_bars written to unused dict",
             ok15_v3.replace("output.update(", "unused = (")),
            ("dc-3 same_bars value ignored", ok15_v3.replace("'same_bars': sb", "'same_bars': None")),
            *((f"same_bars skipped by a topic on {name}", ok15_v3.replace("DATA_CHECKS_V3", name)
               .replace("    sb = dc.same_bars(con, results, ur=ur)\n", "")) for name in DC_SAME_BARS[1:])):
        if not dc_wiring(ast.parse(src), 1):
            print(f"    SELF-TEST FAIL: gate 15 no longer flags {label}")
            fails.append(("gate 15 probe", label))
    if dc_wiring(ast.parse(ok15_v3), 1):
        print(f"    SELF-TEST FAIL: gate 15 flags the CORRECT dc-3 wiring: {dc_wiring(ast.parse(ok15_v3), 1)}")
        fails.append(("gate 15 false positive", "wired dc-3 probe"))
    for label, src in (("twin_key=", "isin_dedup_sql(c, d, 1, 1.0, twin_key=True)\n"),
                       ("traded_only=", "LtpExits(cr, con, traded_only=True)\n"),
                       ("max_single_return=None", "filter_returns(d, max_single_return=None)\n"),
                       ("MAX_SINGLE_RETURN = None", "MAX_SINGLE_RETURN = None\n"),
                       ("MAX_SINGLE_RETURN = float('inf')", "MAX_SINGLE_RETURN: float = float('inf')\n"),
                       ("positional None", "filter_returns(d, 0.5, None, verbose=v)\n"),
                       ("a new name", "from data_utils import DataChecks\n")):
        if not dc_uses(ast.parse(src)):
            print(f"    SELF-TEST FAIL: gate 15 no longer sees {label} outside the list")
            fails.append(("gate 15 use probe", label))
    if dc_uses(ast.parse("MAX_SINGLE_RETURN = 3.0\nfilter_returns(d, max_single_return=MAX_SINGLE_RETURN)\n"
                         "filter_returns(d, 0.5, MAX_SINGLE_RETURN)\n"
                         "isin_dedup_sql(c, d, 1, 1.0)\nLtpExits(cr, con, verbose=v)\n")):
        print("    SELF-TEST FAIL: gate 15 flags a capped topic's ordinary calls")
        fails.append(("gate 15 use false positive", "capped topic"))
    bce = lambda entry, exit_: {"data_checks": {"mode": "on"}, "period_data": [
        {"rebalance_date": entry, "exit_date": exit_, "holdings": "BCE.TO,BCE-PY.TO"}]}
    # one name entered at 0.5% and up 10%: 0.095 on the trades convention, where a round trip reads 0.09
    trades = lambda stored, full=True: {"data_checks": {"mode": "on"}, "cost_model": {"turnover": "trades"}, "period_data": [
        {"rebalance_date": "2025-01-01", "exit_date": "2025-04-01", "portfolio_return": stored, "stocks_held": 1,
         **({"holdings_full": [{"symbol": "A", "return": 0.1, "cost_rate": 0.005}]} if full else {})}]}

    def held(events, version="dc-3"):
        # that name held three quarters, on a file with `version`'s hand terms and an empty list: 0.095, then 0.1
        # twice, since a name held alone has no drift to trade. The rows reproduce, so only the factor review can
        # fault its events.
        rows = [{"rebalance_date": d, "exit_date": x, "portfolio_return": p, "spy_return": 0.02, "stocks_held": 1,
                 "holdings_full": [{"symbol": "A", "return": 0.1, "cost_rate": 0.005}]}
                for d, x, p in (("2024-07-01", "2024-10-01", 0.095), ("2024-10-01", "2025-01-01", 0.1),
                                ("2025-01-01", "2025-04-01", 0.1))]
        res = {"frequency": "quarterly", "period_data": rows, "cost_model": {"turnover": "trades"},
               "data_checks": {"mode": "on", "version": version, "events": events, "rules": {
                   k: {**v, "entries": []} for k, v in data_utils.DATA_CHECKS_BY_VERSION[version].items()
                   if k in ("factor_hand", "fill_hand")}}}
        c, x = factor_review._cagr_excess(res, rows, [r["portfolio_return"] for r in rows])
        return {**res, "portfolio": {"cagr": round(c, 2)}, "comparison": {"excess_cagr": round(x, 2)}}

    # on dc-4, unlisted flags that each move that leg by about 0.09pp: one is under its 0.15pp joint bar, two aren't
    small = [{"rebalance_date": d, "symbol": "A", "check": "factor_flag", "reasons": ["band"], "r_adj": 0.1,
              "r_close": 0.1005} for d in ("2024-07-01", "2024-10-01")]

    # a file without its lists is refused whatever its row stores: 0.0 would pass a check that read the row as cash
    for res, bad in (({}, False), ({"data_checks": {"mode": "on"}}, False),
                     (trades(0.095), False), (trades(0.09), True), (trades(0.095, full=False), True),
                     (trades(0.0, full=False), True), (held([]), False),
                     (held([{"rebalance_date": "2024-10-01", "symbol": "A", "check": "hand_stale"}]), True),
                     (held(small[:1], "dc-4"), False), (held(small, "dc-4"), True), (held(small), False),
                     ({"data_checks": {"mode": "uncapped"}}, True), ({"data_checks": {}}, True),
                     (bce("2025-07-01", "2026-07-01"), True), (bce("2026-07-01", "2026-11-06"), True),
                     (bce("2024-07-01", "2025-07-01"), False), (bce("2025-10-01", "2026-01-01"), True),
                     ({"data_checks": {"mode": "on"}, "period_data": [
                         {"rebalance_date": "2025-07-01", "exit_date": "2026-07-01"}]}, False),
                     ({"data_checks": {"mode": "on"}, "period_data": [
                         {"rebalance_date": "2025-07-01", "exit_date": "2026-07-01", "holdings": "BCE.TO",
                          "holdings_full": [{"symbol": "BCE-PY.TO"}]}]}, True),
                     ({"data_checks": {"mode": "on"}, "same_bars": {"min_windows": 3, "pairs": []}}, False),
                     ({"data_checks": {"mode": "on"},
                       "same_bars": {"min_windows": 3, "pairs": [{"pair": ["AAA", "BBB"], "windows": ["2020-07-02"],
                                                                  "own_windows": ["2020-07-02"]}]}}, True),
                     ({"data_checks": {"mode": "on"}, "same_bars": None}, True),
                     ({"data_checks": {"mode": "on"}, "same_bars": {}}, True),
                     ({"data_checks": {"mode": "on"}, "same_bars": []}, True),
                     ({"data_checks": {"mode": "on"}, "same_bars": {"pairs": "bad"}}, True),
                     ({"data_checks": {"mode": "on"}, "same_bars": {"pairs": [123]}}, True)):
        if bool(dc_results_problem(res)) != bad:
            print(f"    SELF-TEST FAIL: gate 15's results check reads {res} wrong")
            fails.append(("gate 15 results probe", str(res)))
    # A topic whose backtest.py writes its turnover convention: a costed file of its states one, and a no-costs
    # file has none to state. The key is read under cost_model only.
    plain = {"data_checks": {"mode": "on"}, "cost_model": {"function": "costs.tiered_cost"}}
    writes = 'out = {"cost_model": {"function": "f", "turnover": "trades"} if use_costs else None}\n'
    for label, got, want in (
            ("a costed file without its convention, in a topic that writes one", dc_results_problem(plain, True), True),
            ("that file in a topic that writes none", dc_results_problem(plain), False),
            ("a no-costs file in a topic that writes its convention", dc_results_problem({**plain, "cost_model": None}, True), False),
            ("a file that states its convention and reproduces", dc_results_problem(trades(0.095), True), False),
            ("a null turnover", dc_results_problem({**plain, "cost_model": {"turnover": None}}), True),
            ("a backtest that writes turnover into cost_model", writes_turnover(ast.parse(writes)), True),
            ("a backtest that writes a two-key cost_model",
             writes_turnover(ast.parse(writes.replace(', "turnover": "trades"', ""))), False),
            ("a turnover key outside cost_model",
             writes_turnover(ast.parse('out = {"cost_model": {"function": "f"}, "liquidity": {"turnover": 0.4}}\n')), False)):
        if bool(got) != want:
            print(f"    SELF-TEST FAIL: gate 15 reads {label} wrong")
            fails.append(("gate 15 convention probe", label))
    # A topic whose backtest.py writes lag_rule: each data-checks file of its carries its rule's block for its leg.
    on = {"data_checks": {"mode": "on"}}
    lags = lambda block: dc_results_problem({**on, "lag_rule": block}, lagged=True)
    us, nse = LAG_RULES_V1["us"]["exchanges"], lag_block(["NSE"], 3, None)
    nse59 = {**nse, "markets": {"NSE": {**nse["markets"]["NSE"], "days": 59}}}
    hk = lag_block(["HKSE"], 3, None)
    hk_entry, hk_era = hk["markets"]["HKSE"], hk["markets"]["HKSE"]["eras"][0]
    hk_with = lambda entry: {**hk, "markets": {"HKSE": entry}}
    # lr-2: a block on each row's own exchange, its markets by name, its unread rows by exchange.
    v2 = lambda ex, rows, dated, unread: lag_block(ex, rows, dated, "lr-2", unread)
    mix = v2(["NYSE", "TSX", "TSXV"], 5, 1, {"SGX": 1})
    tsx_entry = mix["markets"]["TSX"]
    late = [{"symbol": "A", "first_bar": "2026-01-01"}, {"symbol": "B", "first_bar": "2026-02-01"}]
    listed = lag_block(["NSE"], 4, None, "lr-3-listed", {"SGX": 1}, 2, 1, late)
    listed_counts = lambda **kw: lags({**listed, "counts": {**listed["counts"], **kw}})
    for label, got, want in (
            ("a file without lag_rule, in a topic that writes it", dc_results_problem(on, lagged=True), True),
            ("lr-1's block for NSE", lags(nse), False),
            ("lr-1's block for the US", lags(lag_block(us, 3, 2)), False),
            ("lr-1's block for a US leg with every row dated", lags(lag_block(us, 3, 3)), False),
            ("lr-1's block for HKSE, its era included", lags(hk), False),
            ("an HKSE block without its era", lags(hk_with({k: v for k, v in hk_entry.items() if k != "eras"})), True),
            ("an HKSE block with its era a day later",
             lags(hk_with({**hk_entry, "eras": [{**hk_era, "period_end_before": "2011-01-01"}]})), True),
            ("an HKSE block with its era at 90 days",
             lags(hk_with({**hk_entry, "eras": [{**hk_era, "days": 90}]})), True),
            ("an NSE block with an era", lags({**nse, "markets": {"NSE": {**nse["markets"]["NSE"], "eras": [hk_era]}}}),
             True),
            ("a block with NSE at 59 days", lags(nse59), True),
            ("a block of another version", lags({**nse, "version": "lr-0"}), True),
            ("a TSXV block", lags({**nse, "markets": {"TSXV": {"days": 90}}}), True),
            ("a US block with no dated count", lags(lag_block(us, 3, None)), True),
            ("a US block dating more rows than it has", lags(lag_block(us, 3, 4)), True),
            ("an NSE block with a dated count", lags(lag_block(["NSE"], 3, 0)), True),
            ("a block counting True rows", lags(lag_block(["NSE"], True, None)), True),
            ("a block that is not a dict", lags("lr-1"), True),
            ("lr-3", lags(lag_block(["NSE"], 2, None, "lr-3")), False),
            ("lr-3-listed", lags(listed), False),
            ("fraction held", listed_counts(held_to_first_bar=2.5), True),
            ("boolean missing", listed_counts(no_bars=True), True),
            ("too many held and missing", listed_counts(no_bars=2), True),
            ("more lines than held rows", listed_counts(held_to_first_bar=1), True),
            ("unsorted lines", lags({**listed, "late_lines": late[::-1]}), True),
            ("repeated lines", lags({**listed, "late_lines": late[:1] * 2}), True),
            *[(f"bad first bar {d}", lags({**listed, "late_lines": [{"symbol": "A", "first_bar": d}]}), True)
              for d in ("2025-12-31", "2026-02-29", None)],
            ("lr-2 with late lines", lags({**mix, "late_lines": []}), True),
            ("lr-2 with first-bar counts", lags({**mix, "counts": {**mix["counts"], "no_bars": 0}}), True),
            ("lr-2's block for NYSE, TSX and TSXV", lags(mix), False),
            ("lr-2's block for a pooled book with nothing unread", lags(v2(["LSE", "NSE"], 3, None, {})), False),
            ("lr-2's markets out of name order", lags({**mix, "markets": dict(reversed(mix["markets"].items()))}), True),
            ("lr-2's block with an exchange it has no entry for", lags({**mix, "markets": {**mix["markets"],
                                                                                          "SGX": {"days": 60}}}), True),
            ("lr-2's TSX without Canada's era",
             lags({**mix, "markets": {**mix["markets"], "TSX": {k: v for k, v in tsx_entry.items() if k != "eras"}}}),
             True),
            ("lr-2's block with no unread counts", lags({**mix, "counts": {"rows": 5, "us_filing_dated": 1}}), True),
            ("lr-2's unread over its rows", lags(v2(["NSE"], 1, None, {"SGX": 2})), True),
            ("lr-2's unread count a fraction", lags(v2(["NSE"], 3, None, {"SGX": 0.5})), True),
            ("lr-2's US block with no dated count", lags(v2(["NYSE", "TSX"], 3, None, {})), True),
            ("lr-2's non-US block with a dated count", lags(v2(["TSX"], 3, 0, {})), True),
            ("lr-2's block with no rows", lags(v2([], 0, None, {})), False),
            ("lr-2's unread naming an exchange it dates", lags(v2(["NSE"], 3, None, {"NSE": 1})), True),
            ("lr-2's markets with every row unread", lags(v2(["NSE"], 2, None, {"SGX": 2})), True),
            ("lr-2's readable rows with no market", lags(v2([], 2, None, {"SGX": 1})), True),
            ("lr-2's US dated count over its readable rows", lags(v2(["NYSE"], 3, 3, {"SGX": 1})), True),
            ("a block whose version is a list", lags({**nse, "version": []}), True),
            ("a block whose version is a dict", lags({**nse, "version": {}}), True),
            ("lr-1's block named lr-2", lags({**nse, "version": "lr-2"}), True),
            ("lr-2's block named lr-1", lags({**mix, "version": "lr-1"}), True),
            ("a file without lag_rule, in a topic that writes none", dc_results_problem(on), False),
            ("a backtest that writes lag_rule", writes_lag_rule(ast.parse('out.update({"lag_rule": lag.block()})\n')), True),
            ("lag_rule outside a dict", writes_lag_rule(ast.parse('lag_rule = lag.block()\nkey = "lag_rule"\n')), False)):
        if bool(got) != want:
            print(f"    SELF-TEST FAIL: gate 15 reads {label} wrong")
            fails.append(("gate 15 lag-rule probe", label))
    # A pinned file (scripts/lag_pins.json) is read as one from before its topic's lag rule while its bytes hold.
    with tempfile.TemporaryDirectory() as tmp:
        root = pathlib.Path(tmp)
        topic = sorted(DATA_CHECKS_TOPICS)[0]
        (root / topic / "results").mkdir(parents=True)
        (root / topic / "backtest.py").write_text('out = {"lag_rule": lag.block()}\n')
        old = root / topic / "results" / "old.json"
        old.write_text(json.dumps(on))
        (root / LAG_PINS).parent.mkdir()

        def pin(pins):
            (root / LAG_PINS).write_text(json.dumps(pins))
            return dc_committed_problems(root)[1]

        sha = hashlib.sha256(old.read_bytes()).hexdigest()
        for label, got, want in (
                ("an unpinned file without lag_rule, in a topic that writes it", pin({}), True),
                ("that file pinned", pin({f"{topic}/results/old.json": sha}), False),
                ("that file pinned with another hash", pin({f"{topic}/results/old.json": "0" * 64}), True),
                ("a pin naming no file", pin({f"{topic}/results/old.json": sha, f"{topic}/results/gone.json": sha}),
                 True),
                ("a pin outside the data-checks topics", pin({f"{topic}/results/old.json": sha,
                                                               "qarp/results/old.json": sha}), True),
                ("a pin on the topic's backtest.py", pin({f"{topic}/results/old.json": sha,
                                                          f"{topic}/backtest.py": sha}), True)):
            if bool(got) != want:
                print(f"    SELF-TEST FAIL: gate 15 reads {label} wrong")
                fails.append(("gate 15 pin probe", label))
        old.write_text(json.dumps(on) + " ")
        if not pin({f"{topic}/results/old.json": sha}):
            print("    SELF-TEST FAIL: gate 15 passes a pinned file changed by one byte")
            fails.append(("gate 15 pin probe", "one byte"))

    # ---- gate 16: every file that reads FY rows dates them through the lag rule, or is listed as still pending
    files16 = {n: p.read_text() for n, p in lag_files().items()}
    bad16, fy16 = lag_census(files16), sum(bool(READS_FY.search(s)) for s in files16.values())
    print(f"16 LAGRULE    {len(LAG_TOPICS)} files on the lag rule, {len(LAG_PENDING)} pending; "
          f"{fy16} files read FY rows, {len(bad16)} problems")
    for b in bad16:
        print("    LAG:", b)
    fails += [("lag rule", b) for b in bad16]
    # SELF-TESTS. A wired file passes; each wiring fault, and each census fault, is flagged.
    ok16 = ('LAG_RULES = LAG_RULES_V1\n'
            'def fetch(client, con, ex, lag=None):\n'
            '    lag = lag if lag is not None else LagRule(LAG_RULES)\n'
            '    q = "SELECT symbol FROM key_metrics WHERE period = \'FY\'"\n'
            '    lag.load(client, con, ex, ["metrics_cache"], s)\n'
            'def screen(con, t):\n'
            '    return con.execute("SELECT 1 FROM metrics_cache WHERE avail_epoch <= ? AND filing_epoch >= ?")\n'
            'def run(client, ex):\n    lag = LagRule(LAG_RULES)\n    con = fetch_data_via_api(client, ex, lag=lag)\n'
            '    return {"lag_rule": lag.block()}\n')
    if lag_wiring(ok16):
        print(f"    SELF-TEST FAIL: gate 16 flags the CORRECT wiring: {lag_wiring(ok16)}")
        fails.append(("gate 16 false positive", "wired probe"))
    for label, src in (
            ("no rule named", ok16.replace("LAG_RULES = LAG_RULES_V1\n", "")),
            ("a rule named off the module's top", ok16.replace("LAG_RULES = LAG_RULES_V1\n", "X = 1  # LAG_RULES = LAG_RULES_V1\n")),
            ("no cache dated", ok16.replace("    lag.load(client, con, ex, [\"metrics_cache\"], s)\n", "")),
            ("the cache's dating commented out", ok16.replace("    lag.load(", "    # lag.load(")),
            ("another call's load", ok16.replace("lag.load(client, con,", "lag.load(con, client,")),
            ("no block written", ok16.replace('{"lag_rule": lag.block()}', "lag.block()")),
            ("a timedelta of 45 days", ok16 + "cut = t - timedelta(days=45)\n"),
            ("a 45-day constant", ok16 + "FILING_LAG_DAYS = 45\n"),
            ("45 days in seconds", ok16 + "cut = e - 45 * 86400\n"),
            ("an FY read cut on the period end", ok16.replace("avail_epoch <= ?", "filing_epoch <= ?")),
            ("a cut on an event day", ok16 + 'w = "m.filing_epoch <= EPOCH(s.event_date)"\n'),
            ("a strict cut on the period end", ok16.replace("avail_epoch <= ?", "filing_epoch > ? AND filing_epoch < ?")),
            ("a cut on a filing_date column", ok16 + 'w = "km.filing_date <= s.event_date"\n')):
        if not lag_wiring(src):
            print(f"    SELF-TEST FAIL: gate 16 no longer flags {label}")
            fails.append(("gate 16 wiring probe", label))
    if lag_wiring(ok16 + 'w = f"filing_epoch < CASE symbol {whens} END"\n'):
        print("    SELF-TEST FAIL: gate 16 reads a row's own-day bound (filing_epoch < CASE) as a read cut")
        fails.append(("gate 16 false positive", "own-day bound"))
    if lag_wiring(ok16 + "MAX_LAG_DAYS = 450\nstale = t - timedelta(days=450)\n"):
        print("    SELF-TEST FAIL: gate 16 reads a 450-day staleness bound as a 45-day lag")
        fails.append(("gate 16 false positive", "450 days"))
    fy, plain = "q = \"WHERE period = 'FY'\"\ncut = timedelta(days=45)\n", "x = 1\n"
    some_topic, some_pending = min(LAG_TOPICS), min(LAG_PENDING, default=None)   # LAG_PENDING ends empty
    # a topic with quarterly reads carries them here, so the clean census shows they pass
    quarterly = {n: "".join(f'q = """{r}"""\n' for r in reads) for n, reads in QUARTERLY_READS.items()}
    census = {**{n: ok16 + quarterly.get(n, "") for n in LAG_TOPICS}, **{n: fy for n in LAG_PENDING}}
    if clean16 := lag_census(census):
        print(f"    SELF-TEST FAIL: gate 16 faults a clean census: {clean16}")
        fails.append(("gate 16 census false positive", "clean"))
    for label, files in (
            ("an unlisted FY reader", {**census, "new-topic": fy}),
            ("a listed file that is gone", {k: v for k, v in census.items() if k != some_topic}),
            ("a listed file that reads no FY rows", {**census, some_topic: plain}),
            ("a LAG_TOPICS file back on 45 days", {**census, some_topic: fy}),
            *[(f"{n}'s quarterly read used twice ({r[:30]!r})", {**census, n: census[n] + f'q = """{r}"""\n'})
              for n, reads in QUARTERLY_READS.items() for r in reads],
            *[("another topic's quarterly read", {**census, some_topic: ok16 + q}) for q in quarterly.values()],
            *((("a pending file already wired", {**census, some_pending: ok16}),
               ("a pending file partly wired", {**census, some_pending: fy + "LAG_RULES = LAG_RULES_V2\n"}))
              if some_pending else ())):
        if not lag_census(files):
            print(f"    SELF-TEST FAIL: gate 16's census misses {label}")
            fails.append(("gate 16 census probe", label))
    pairs16 = ('def out(lag):\n    return {"lag_rule": lag.block()}\n'   # a pairs topic's backtest.py
               'def run(client, ex):\n    lag = LagRule(LAG_RULES)\n    uni = pu.fetch_universe(client, ex, lag=lag)\n'
               '    return out(lag)\n')
    unhanded, not_own = "isn't handed the run's rule", "block isn't lag's own"
    for label, name, src, why in (
            ("a fetch handed no rule", some_topic, ok16.replace(", lag=lag)", ")"), unhanded),
            ("a fetch handed None", some_topic, ok16.replace("lag=lag)", "lag=None)"), unhanded),
            ("a fetch handed a rule of its own", some_topic, ok16.replace("lag=lag)", "lag=LagRule(LAG_RULES))"), unhanded),
            ("one of its fetches handed no rule", some_topic,   # neither the first call the walk meets nor the last
             ok16 + "a = fetch_data_via_api(client, ex, lag=lag)\nb = fetch_data_via_api(client, ex)\n", unhanded),
            ("a fetch that swaps the rule it is given", some_topic, ok16.replace("lag if lag is not None else ", ""), "fetch swaps"),
            ("a fetch that drops the rule before its default", some_topic,
             ok16.replace("    lag = lag if", "    lag = None\n    lag = lag if"), "fetch swaps"),
            ("a fetch that keeps a rule of its own in a dict", some_topic,
             ok16.replace("    lag.load(", '    rules = {"lag": LagRule(LAG_RULES)}\n    lag.load('), "builds a rule of its own"),
            ("a fetch that loads by a rule other than lag", some_topic, ok16.replace("    lag.load(", '    rules["lag"].load('),
             "loads its caches by a rule other than lag"),
            ("a run with no rule", some_topic, ok16.replace("    lag = LagRule(LAG_RULES)\n", "    lag = None\n"), "run swaps"),
            ("a run whose leg_rules gives no rule", some_topic, 'def leg_rules(ex):\n    return {"lag": None}\n' + ok16.replace(
                "    lag = LagRule(LAG_RULES)\n", '    rules = leg_rules(ex)\n    lag = rules["lag"]\n'), "a dict's lag isn't"),
            ("a run that swaps its rule after the fetch", some_topic,
             ok16.replace("    return {", "    lag = LagRule(LAG_RULES)\n    return {"), "run swaps"),
            ("a run that swaps its rule before its output helper", "a-pairs-topic",
             pairs16.replace("    return out(", "    lag = LagRule(LAG_RULES)\n    return out("), "run swaps"),
            ("another rule's block in the results", some_topic,
             ok16.replace("lag.block()", "LagRule(LAG_RULES).block()"), not_own),
            ("a block through a name", some_topic,
             ok16.replace("    return {", "    lag_rule = None\n    return {").replace("lag.block()}", "lag_rule}"), not_own),
            ("an empty lag_rule block", some_topic, ok16.replace("lag.block()", "None"), not_own),
            ("a lag_rule block written over", some_topic,
             ok16.replace('    return {"lag_rule": lag.block()}', '    res = {"lag_rule": lag.block()}\n    res["lag_rule"] = None'), not_own),
            ("a lag_rule block updated over", some_topic,
             ok16.replace('    return {"lag_rule": lag.block()}', '    res = {"lag_rule": lag.block()}\n    res.update(lag_rule=None)'), not_own),
            ("a topic that calls no fetch", some_topic, ok16.replace("fetch_data_via_api(", "fetch_rows("), "calls no fetch"),
            ("a pairs topic's fetch_universe handed no rule", "a-pairs-topic", pairs16.replace(", lag=lag)", ")"), unhanded)):
        found = lag_census({**census, name: src})
        if {n for n, _ in found} != {name} or not any(why in w for _, w in found):
            print(f"    SELF-TEST FAIL: gate 16 no longer flags {label}: {found}")
            fails.append(("gate 16 hand-off probe", label))
    if lag_handoffs(ok16 + ok16[ok16.index("    lag = LagRule"):]):   # capex-efficiency's main: a rule a leg, twice over
        print("    SELF-TEST FAIL: gate 16 faults a run that builds a rule for each of two legs")
        fails.append(("gate 16 false positive", "two legs"))
    two_fetches = ok16.replace("lag=lag)\n", "lag=lag)\n    more = fetch_data_via_api(client, ex, lag=lag)\n")
    if two_fetches == ok16 or lag_handoffs(two_fetches):
        print("    SELF-TEST FAIL: gate 16 faults a run that hands one rule to two fetches")
        fails.append(("gate 16 false positive", "two fetches"))
    if lag_census({**census, "a-pairs-topic": pairs16}):
        print("    SELF-TEST FAIL: gate 16 faults a pairs topic that hands its rule over")
        fails.append(("gate 16 false positive", "pairs hand-off"))
    if lag_census({**census, "no-fy-topic": plain}):
        print("    SELF-TEST FAIL: gate 16 faults a topic that reads no FY rows and is in neither set")
        fails.append(("gate 16 census false positive", "no FY"))
    # Coverage, measured on 9cb68c5: 84 files read FY rows (83 topics and pairs_universe.py).
    if fy16 < 84:
        print("    SELF-TEST FAIL: gate 16 finds fewer than 84 FY readers; READS_FY has probably stopped matching")
        fails.append(("gate 16 coverage", "FY readers"))

    # ---- gate 17: no topic backtest fills a missing per-period benchmark return with 0.0
    bad17, scanned17 = [], 0
    for t in all_topics:
        if t in BENCH_ZERO_EXEMPT:
            continue
        tree = parse(t)
        if _reads_bench(tree):
            scanned17 += 1
        for lineno, why in bench_zero_hits(tree):
            bad17.append((t, lineno, why))
    in_scope17 = len(all_topics) - len(BENCH_ZERO_EXEMPT)
    print(f"17 BENCHZERO  {in_scope17 - len({t for t, _, _ in bad17})}/{in_scope17} "
          f"topics free of zero-filled benchmark returns ({scanned17} read per-period benchmarks; "
          f"exempt: {list(BENCH_ZERO_EXEMPT)})")
    for b in bad17:
        print("    ZERO BENCHMARK:", b)
    fails += [("zero-filled benchmark", b) for b in bad17]
    for label, src in (
            ("graham-timing append fallback",
             "spy_returns.append(bench_return if bench_return is not None else 0.0)\n"),
            ("capex-efficiency dict fallback",
             'r = {"spy_return": bench_return if bench_return is not None else 0.0}\n'),
            ("literal 0.0 in period record",
             'r = {"spy_return": 0.0}\n'),
            ("rounded zero fallback in record",
             'r = {"spy_return": round(bench_return or 0.0, 6)}\n'),
            ("comprehension or 0.0 fallback",
             'bench_returns = [r["spy_return"] or 0.0 for r in results]\n'),
            ("comprehension dict.get 0.0 default",
             'spy_returns = [r.get("spy_return", 0.0) for r in results]\n'),
            ("get_benchmark_return or 0.0 assignment",
             "b = get_benchmark_return(con, sym, d1, d2) or 0.0\n"),
            ("conditional zero assignment to bench_return",
             "if bench_return is None:\n    bench_return = 0.0\n"),
            ("subscript zero fallback",
             'rec["spy_return"] = bench_return or 0.0\n'),
            ("alias spy_ret flowing into period record (pairs-fundamentals / sp500-survivorship shape)",
             'spy_ret = (xp - ep) / ep if ep and xp else 0.0\nrec = {"spy_return": spy_ret}\n')):
        if not bench_zero_hits(ast.parse(src)):
            print(f"    SELF-TEST FAIL: gate 17 no longer flags {label}")
            fails.append(("gate 17 probe", label))
    for label, src in (
            ("raw append", "spy_returns.append(bench_return)\n"),
            ("raw dict value", 'r = {"spy_return": bench_return}\n'),
            ("rounded or None dict value",
             'r = {"spy_return": round(spy_return, 6) if spy_return is not None else None}\n'),
            ("valid comprehension", 'bench_returns = [r["spy_return"] for r in valid]\n'),
            ("display percentage formatting", "bench_pct = spy_ret * 100 if spy_ret else 0\n"),
            ("None init before price check", "bench_return = None\n"),
            ("split-divergence alias not stored in record (sector-pe-compression shape)",
             'spy_ret = spy_return if spy_return is not None else 0.0\n'
             'rec = {"spy_return": round(spy_return, 6) if spy_return is not None else None}\n')):
        if bench_zero_hits(ast.parse(src)):
            print(f"    SELF-TEST FAIL: gate 17 flags {label}, which is CORRECT")
            fails.append(("gate 17 false positive", label))
    if scanned17 < 80:
        print(f"    SELF-TEST FAIL: gate 17 scanned only {scanned17} benchmark-reading topics; "
              "the benchmark anchor has probably stopped matching")
        fails.append(("gate 17 coverage", scanned17))

    # ---- gate 18: a numeric excess can be retained without awarding it a rank
    checked, bad18 = benchmark_rank_problems(ROOT)
    if style_problem := benchmark_style_problem():
        bad18.append(style_problem)
    print(f"18 BENCHRANK  {checked} market records checked, {len(bad18)} failures")
    for problem in bad18:
        print("    BENCHRANK:", problem)
        fails.append(("cross-currency ranking", problem))
    probe = {"NEW": {"comparison": {"ranked": True}}}
    if not checked or not benchmark_rank_problem(probe, "NEW") or benchmark_rank_problem({"NEW": {}}, "NEW"):
        print("    SELF-TEST FAIL: gate 18 must distinguish an explicit rank from an unranked fallback")
        fails.append(("gate 18 coverage", checked))

    # ---- gate 19: each backtest that names dividendYield handles it or is listed as pending
    files19 = {t: files16[t] for t in all_topics}
    screens19 = {t: p.read_text() for t in YIELD_TOPICS if (p := ROOT / t / "screen.py").exists()}
    bad19 = yield_census(files19, screens19, YIELD_TOPICS, YIELD_PENDING)
    print(f"19 YIELD      {len(YIELD_TOPICS)} topics on yield handling, {len(YIELD_PENDING)} pending, "
          f"{len(bad19)} problems")
    for b in bad19:
        print("    YIELD:", b)
    fails += [("yield handling", b) for b in bad19]

    # SELF-TESTS. The same backtest passes both gates. Only its lag rule dates caches.
    ok19 = ok16.replace("SELECT symbol FROM key_metrics", "SELECT symbol, dividendYield FROM financial_ratios")
    ok19 = ok19.replace('    return {"lag_rule": lag.block()}',
                        '    yh = YieldHandling()\n'
                        '    yh.fetch(client, con, sym_filter_sql)\n'
                        '    yh.apply(con)\n'
                        '    yh.record(con, rows, day)\n'
                        '    return {"lag_rule": lag.block(), "yield_handling": yh.block()}')
    pending19 = 'q = "SELECT dividendYield FROM financial_ratios"\n'
    clean19 = {"ready": ok19, "waiting": pending19, "unrelated": plain}
    screen19 = ('"""Uses dividendYield from the backtest."""\nrows = bt.screen_stocks(con, day)\n'
                'print(rows[0]["dividendYield"])\n')

    def probe19(files, screen=screen19, opted=None):
        return yield_census(files, {"ready": screen}, {"ready"} if opted is None else opted, {"waiting": "pending"})

    handed19 = ok19 + "def fetch2(con, yh, s=None, *, k):\n    yh.apply(con)\n"
    for gate, problems in ((16, lag_census({**census, some_topic: ok19})),
                           (19, probe19(clean19) + probe19({**clean19, "ready": handed19}))):
        if problems:
            print(f"    SELF-TEST FAIL: gate {gate} faults a wired yield topic: {problems}")
            fails.append((f"gate {gate} yield false positive", problems))
    for label, src in (
            ("no handler", ok19.replace("YieldHandling()", "None")),
            *((f"no {m}", ok19.replace(f"yh.{m}(", f"# yh.{m}(")) for m in ("fetch", "apply", "record")),
            ("a second handler in another function",
             ok19 + "def fetch2(client, con, s):\n    yh = YieldHandling()\n    yh.fetch(client, con, s)\n"),
            ("a handler a caller can leave out", ok19 + "def fetch2(con, s, yh=None):\n    yh.apply(con)\n"),
            ("a keyword handler a caller can leave out", ok19 + "def fetch2(con, *, yh=None):\n    yh.apply(con)\n"),
            ("unrelated apply", ok19.replace("yh.apply(", "other.apply(")),
            ("no block", ok19.replace('"yield_handling"', '"other"')),
            ("empty block", ok19.replace("yh.block()", "None")),
            ("another handler's block", ok19.replace("yh.block()", "other.block()"))):
        if not probe19({**clean19, "ready": src}):
            print(f"    SELF-TEST FAIL: gate 19 misses {label}")
            fails.append(("gate 19 wiring probe", label))
    for label, found in (
            ("unlisted reader", probe19({**clean19, "new": pending19})),
            ("missing backtest", probe19({"ready": ok19})),
            ("stale entry", probe19({**clean19, "ready": plain})),
            ("listed twice", probe19({**clean19, "waiting": ok19}, opted={"ready", "waiting"})),
            ("pending import", probe19({**clean19, "waiting": pending19 + "from dividend_yield import YieldHandling"})),
            ("pending wired topic", probe19({**clean19, "waiting": ok19})),
            ("live SQL", probe19(clean19, 'q = f"SELECT {cols}, dividendYield {source}"')),
            ("live SQL from a list of columns",
             probe19(clean19, 'cols = "symbol, dividendYield"\nq = f"SELECT {cols} FROM financial_ratios"')),
            ("live SQL condition", probe19(clean19, 'where = "dividendYield > 0"'))):
        if not found:
            print(f"    SELF-TEST FAIL: gate 19 misses {label}")
            fails.append(("gate 19 census probe", label))

    # ---- gate 20: first-bar rule adoption
    shared20 = {
        "fiscal_year_pair_sql": data_utils.fiscal_year_pair_sql(0),
        "latest_fy_sql": data_utils.latest_fy_sql("t", "x", "x", "public"),
        "checked_metrics_sql": data_utils.checked_metrics_sql(age="public"),
    }
    pairs20 = (ROOT / "pairs_universe.py").read_text()
    bad20 = first_bar_problems(files19, pairs20, **shared20)
    print(f"20 FIRSTBAR   {len(FIRST_BAR_TOPICS)} adopted, {len(FIRST_BAR_EXEMPT)} exempt, {len(bad20)} problems")
    for b in bad20:
        print("    FIRSTBAR:", b)
    fails += [("first-bar rule", b) for b in bad20]

    # SELF-TESTS. One adopted topic, one exempt on lr-3 and one exempt with no lag rule.
    ready20 = 'LAG_RULES = LAG_RULES_V3_LISTED\nq = "WHERE avail_epoch <= ? AND public_epoch > ?"\n'
    event20 = "LAG_RULES = LAG_RULES_V3\n"
    clean20 = {"ready": ready20, "event": event20, "pair": plain}
    opted20, exempt20 = {"ready"}, {"event": "Event study", "pair": "Pair strategy"}
    problems = first_bar_census(clean20, opted20, exempt20, **shared20)
    if problems:
        print(f"    SELF-TEST FAIL: gate 20 faults a clean census: {problems}")
        fails.append(("gate 20 false positive", problems))
    for label, found in (
            ("exempt user", [why for _, why in first_bar_census({**clean20, "event": ready20}, opted20, exempt20)
                            if "exempt but" in why]),
            *[(f"age limit {cut}", first_bar_census({**clean20, "ready": ready20 + cut}, opted20, exempt20))
              for cut in ("avail_epoch > ?", "m.avail_epoch >= ?", "? < avail_epoch", "? <= m.avail_epoch",
                          "avail_epoch BETWEEN ? AND ?")],
            *[(f"age limit in {name}", first_bar_census(clean20, opted20, exempt20,
                                                       **{name: sql.replace("public_epoch", "avail_epoch")}))
              for name, sql in shared20.items()],
            ("unlisted user", [why for _, why in first_bar_census({**clean20, "new": ready20}, opted20, exempt20)
                               if "outside" in why]),
            ("topic in neither list", first_bar_census({**clean20, "new": plain}, opted20, exempt20)),
            *[(f"exempt on {rule}", first_bar_census({**clean20, "event": f"LAG_RULES = {rule}\n"}, opted20, exempt20))
              for rule in ("LAG_RULES_V2", "LAG_RULES_V1", "fixture()")],
            *[(f"pairs_universe.py on {rule}", [n for n, _ in first_bar_problems(files19, f"LAG_RULES = {rule}\n")
                                                if n == "pairs_universe.py"])
              for rule in ("LAG_RULES_V2", "LAG_RULES_V3_LISTED")],
            ("missing rule", first_bar_census({**clean20, "ready": plain}, opted20, exempt20)),
            ("listed twice", [why for _, why in first_bar_census(clean20, opted20, {**exempt20, "ready": "Event study"})
                              if "in both" in why]),
            ("missing backtest", first_bar_census(clean20, opted20 | {"gone"}, exempt20)),
            ("stale exemption", first_bar_census(clean20, opted20, {**exempt20, "gone": "Event study"}))):
        if not found:
            print(f"    SELF-TEST FAIL: gate 20 misses {label}")
            fails.append(("gate 20 census probe", label))

    print()
    print("ALL GATES PASS" if not fails else f"GATE FAILURES: {len(fails)}")
    return 0 if not fails else 1


if __name__ == "__main__":
    sys.exit(main())
