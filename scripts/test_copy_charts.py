#!/usr/bin/env python3
"""Offline checks for scripts/copy_charts_to_content.py (temporary directories only, no network).

Covers the topic table (main's pairs at ac956ee less high-yield's, plus the 22 pipeline pairs a backtest
draws, no content topic targeted twice), the content topics whose images come from elsewhere (CONTENT_OWN),
a bulk run naming each content topic it doesn't know and counting it in --apply's exit, a mapped topic with
no charts/ counted as unmatched, a single-topic run naming no other topic, roe-dupont's {key}_{N}_{key}_
chart names with Brazil, charts/<region alias>/ after charts/ (pre-earnings), the older name forms resolving as before, --apply writing only the named topic and
never a skipped region, the bare --apply refusal, CONTENT_DIR, a post that shows a chart under another name
(IMAGE_SOURCES) getting that chart and no other, the POSTS topics' generators drawing the listed post images
from the results files git tracks, event-index-recon's six images across three topics, low-pe's UK chart drawing the UK leg, dcf-threshold's output folder, pead
--global rewriting pead's files, and beat-streaks', post-earnings-dip's and upgrade-cluster's charts naming the
years their events fall in, with beat-streaks' legend clear of the plot, and
upgrade-cluster skipping a market without upgrades. The script runs with ROOT and CONTENT pointed at
temporary trees, so nothing of either repo is written. Needs the history (git show ac956ee) and matplotlib.

Usage:
    python scripts/test_copy_charts.py
"""
import contextlib
import importlib.util
import io
import json
import os
import shutil
import subprocess
import sys
import tempfile

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PATH = os.path.join(ROOT, "scripts", "copy_charts_to_content.py")
BASE = "ac956ee"

NEW_PAIRS = {
    ("stock-split", "event-03-stock-split"), ("interest-coverage", "risk-02-interest-coverage"),
    ("event-index-recon", "event-02-index-recon"), ("event-index-recon", "index-02-additions"),
    ("event-index-recon", "index-03-removals"), ("peg-ratio", "value-07-peg-ratio"),
    ("pead", "event-01-pead"), ("pre-earnings", "event-06-pre-earnings"),
    ("ma-arbitrage", "event-04-ma-arbitrage"), ("post-earnings-dip", "reversion-02-post-earnings-dip"),
    ("earnings-surprise", "momentum-03-earnings-surprise"), ("sector-correlation", "sector-02-correlation"),
    ("etf-overlap", "etf-01-overlap"), ("sector-pe-compression", "sector-06-pe-compression"),
    ("spinoff", "event-05-spinoff"), ("beat-streaks", "event-07-beat-streaks"),
    ("upgrade-cluster", "event-08-upgrade-cluster"), ("pairs-screening", "pairs-02-screening"),
    ("pairs-cointegration", "pairs-03-cointegration"), ("pairs-zscore", "pairs-04-zscore"),
    ("pairs-multi-pair", "pairs-06-multi-pair"), ("sp500-survivorship", "index-01-sp500-survivorship"),
}
OWN = {"dividend-01-high-yield", "ai-runbooks"}
QARP_CHART = ("qarp", "factor-02-qarp", "us", "1_us_cumulative_growth.png")
# topic: (generator flags, its posts' images)
POSTS = {
    "pead": ([], [f"{r}/1_{r}_car_by_window.png" for r in ("us", "india", "japan", "taiwan", "canada", "china")]
             + ["comparison/3_global_exchange_comparison.png"]),
    "beat-streaks": (["--all-exchanges"],
                     [f"{r}/{n}_{r}_{chart}.png" for r in ("us", "india", "japan", "taiwan", "canada", "brazil")
                      for n, chart in ((1, "car_by_streak"), (2, "car_progression"))]
                     + ["comparison/3_exchange_comparison.png"]),
    "dcf-threshold": ([], [f"{r}/{n}_{key}_{chart}.png" for r, key in (("us", "nyse_nasdaq_amex"), ("india", "bse_nse"),
                                                                       ("uk", "lse"), ("canada", "tsx"))
                           for n, chart in ((1, "cumulative_growth"), (2, "annual_returns"))]
                      + ["comparison/1_comparison_cagr.png", "comparison/2_comparison_drawdown.png"]),
    **{topic: ([], [f"{r}/1_{r}_cumulative_growth.png", f"{r}/2_{r}_annual_returns.png"])
       for topic, r in (("etf-crowding", "india"), ("etf-rebalancing", "india"), ("graham-timing", "us"))},
    "low-pe": ([], ["uk/1_uk_cumulative_growth.png"]),
    "fcf-compounders": ([], ["germany/1_germany_cumulative_growth.png"]),
    "market-share": ([], ["comparison/comparison_cagr_excess.png"]),
}
# The India posts' runs: (strategy CAGR, Sensex CAGR) as their tables print them.
INDIA_POSTS = {"etf-crowding": (6.39, 12.97), "etf-rebalancing": (6.51, 12.97)}
# The markets pead's comparison chart draws: it skips one with no file and says nothing.
PEAD_LEGS = {"NYSE_NASDAQ_AMEX", "NSE", "JPX", "TAI_TWO", "TSX_TSXV", "SHZ_SHH", "HKSE", "KSC", "OSL", "SET",
             "SIX", "STO"}


def need(cond, what):
    if not cond:
        raise AssertionError(what)


def load(src=None):
    spec = importlib.util.spec_from_file_location("copy_charts_under_test", PATH)
    mod = importlib.util.module_from_spec(spec)
    if src is None:
        spec.loader.exec_module(mod)
    else:
        exec(compile(src, PATH, "exec"), mod.__dict__)
    return mod


def pair_list(mod):
    return [(t, c) for t, v in mod.TOPIC_DIRS.items() for c in ([v] if isinstance(v, str) else v)]


class Trees:
    """A fake backtests root (<topic>/charts/) and a fake content/_ready, with the module pointed at them."""

    def __init__(self, mod, tmp):
        self.mod, self.root, self.content = mod, os.path.join(tmp, "bt"), os.path.join(tmp, "content")
        os.makedirs(self.root)
        os.makedirs(self.content)
        mod.ROOT, mod.CONTENT = self.root, self.content

    def chart(self, topic, name, data=None):
        return self._write(os.path.join(self.root, topic, "charts", name), data or f"{topic}/{name}")

    def blog(self, cdir, region, name, data=b"old"):
        return self._write(os.path.join(self.content, cdir, "blogs", region, name), data)

    def matched(self, topic, cdir, region, name):
        self.chart(topic, name)
        return self.blog(cdir, region, name)

    def _write(self, path, data):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as fh:
            fh.write(data if isinstance(data, bytes) else data.encode())
        return path

    def run(self, **kw):
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            ret = self.mod.run(**kw)
        return ret, buf.getvalue()


def read(path):
    with open(path, "rb") as fh:
        return fh.read()


def lines_with(out, word):
    return [ln for ln in out.splitlines() if word in ln]


def table_is_main_less_high_yield_plus_new(mod, tmp):
    base = load(subprocess.run(["git", "-C", ROOT, "show", f"{BASE}:scripts/copy_charts_to_content.py"],
                               capture_output=True, text=True, check=True).stdout)
    want = {p for p in pair_list(base) if p[0] != "high-yield"} | NEW_PAIRS
    have = pair_list(mod)
    need(not want - set(have), f"pairs missing: {sorted(want - set(have))}")
    need(not set(have) - want, f"pairs not expected: {sorted(set(have) - want)}")
    targets = [c for _, c in have]
    need(len(targets) == len(set(targets)), f"a content dir targeted twice: "
         f"{sorted({c for c in targets if targets.count(c) > 1})}")


def own_topics_have_no_source(mod, tmp):
    need("high-yield" not in mod.TOPIC_DIRS, "high-yield is still in TOPIC_DIRS")
    own = getattr(mod, "CONTENT_OWN", {})
    need(OWN <= set(own), f"CONTENT_OWN lacks {sorted(OWN - set(own))}")
    clash = set(own) & {c for _, c in pair_list(mod)}
    need(not clash, f"a table entry targets {sorted(clash)}")


def bulk_run_names_unknown_topics(mod, tmp):
    t = Trees(mod, tmp)
    t.matched(*QARP_CHART)
    t.blog("zz-99-new", "us", "1_x.png")
    t.blog("zz-99-new", "uk", "1_y.png")
    for site in ("cr", "ts"):
        t.blog("ai-runbooks", site, "step3-table-selector.png")
    os.makedirs(os.path.join(t.content, "zz-98-empty", "blogs", "us"))   # blogs, no image
    os.makedirs(os.path.join(t.content, "zz-97-bare"))                    # no blogs
    ret, out = t.run(apply=False)
    unknown = lines_with(out, "UNKNOWN")
    need(len(unknown) == 1 and "zz-99-new" in unknown[0], f"UNKNOWN lines: {unknown}\n{out[-800:]}")
    need("zz-98-empty" not in out and "zz-97-bare" not in out, out[-800:])
    ret, out = t.run(apply=True)
    need(ret >= 1, f"--apply --all returned {ret} with an unknown topic")
    need(read(os.path.join(t.content, "factor-02-qarp/blogs/us/1_us_cumulative_growth.png"))
         == b"qarp/1_us_cumulative_growth.png", "qarp's chart was not copied")
    t.blog("factor-02-qarp", "us", "2_us_nothing.png")
    ret, out = t.run(apply=True)
    need(ret == 2, f"one unmatched image and one unknown topic returned {ret}")


def known_topics_only_return_zero(mod, tmp):
    t = Trees(mod, tmp)
    t.matched(*QARP_CHART)
    ret, out = t.run(apply=True)
    need(ret == 0, f"returned {ret} with every image matched and no unknown topic\n{out[-800:]}")
    need(not lines_with(out, "UNKNOWN"), out[-800:])


def own_topic_is_never_written(mod, tmp):
    t = Trees(mod, tmp)
    for topic in ("high-yield", "high-yield-quality"):
        t.chart(topic, "1_us_cumulative_growth.png")
    blog = t.blog("dividend-01-high-yield", "us", "1_us_cumulative_growth.png", b"drawn by content")
    for cdir in OWN - {"dividend-01-high-yield"}:
        t.blog(cdir, "us", "1_x.png")
    ret, out = t.run(apply=True)
    need(read(blog) == b"drawn by content", "dividend-01's chart was overwritten")
    need(not lines_with(out, "UNKNOWN"), f"an own-images topic was named unknown\n{out[-800:]}")
    for cdir in OWN:
        need(any(cdir in ln for ln in lines_with(out, "own images")), f"{cdir} not listed under own images")


def single_topic_run_lists_no_others(mod, tmp):
    t = Trees(mod, tmp)
    t.matched(*QARP_CHART)
    t.blog("zz-99-new", "us", "1_x.png")
    t.blog("dividend-01-high-yield", "us", "1_us_cumulative_growth.png")
    ret, out = t.run(apply=False, only=["qarp"])
    need(not lines_with(out, "UNKNOWN") and not lines_with(out, "own images"), out)
    need("zz-99-new" not in out and "dividend-01" not in out, out)


def topic_without_charts_counts(mod, tmp):
    t = Trees(mod, tmp)
    t.blog("value-05-price-to-book", "us", "1_us_cumulative_growth.png")
    t.blog("value-05-price-to-book", "brazil", "1_brazil_cumulative_growth.png")   # a SKIP_REGIONS region
    ret, out = t.run(apply=True, only=["price-to-book"])
    need(ret == 1, f"a mapped topic with no charts/ and one live blog image returned {ret}\n{out}")
    need(any("1 blog images not copied" in ln for ln in lines_with(out, "NO charts/ dir")), out)


def roe_dupont_names(mod, tmp):
    t = Trees(mod, tmp)
    charts = os.path.join(t.root, "roe-dupont", "charts")
    for key in ("sao", "us_major", "nse"):
        for n, chart in ((1, "cumulative_growth"), (2, "annual_returns")):
            t.chart("roe-dupont", f"{key}_{n}_{key}_{chart}.png")
    t.chart("roe-dupont", "1_comparison_cagr.png")
    for region, key in (("brazil", "sao"), ("us", "us_major"), ("india", "nse")):
        for n, chart in ((1, "cumulative_growth"), (2, "annual_returns")):
            src, _ = mod.resolve(charts, f"x/{region}/{n}_{region}_{chart}.png", region)
            want = f"{key}_{n}_{key}_{chart}.png"
            need(src and os.path.basename(src) == want, f"roe-dupont {region} {n}_{chart} -> {src}, want {want}")
    src, _ = mod.resolve(charts, "x/comparison/1_comparison_cagr.png", "comparison")
    need(src and os.path.basename(src) == "1_comparison_cagr.png", f"comparison -> {src}")
    t.chart("clash", "us_1_us_annual_returns.png")
    t.chart("clash", "1_us_major_annual_returns.png")
    src, _ = mod.resolve(os.path.join(t.root, "clash", "charts"), "x/us/1_us_annual_returns.png", "us")
    need(src and os.path.basename(src) == "1_us_major_annual_returns.png",
         f"a roe-dupont form beat an existing alias form: {src}")


def region_subfolder_charts(mod, tmp):
    t = Trees(mod, tmp)
    charts = os.path.join(t.root, "pre-earnings", "charts")
    t.chart("pre-earnings", "comparison/1_comparison_t10.png")
    t.chart("pre-earnings", "korea/2_ksc_window_progression.png")
    t.chart("pre-earnings", "us_major/1_us_major_category_car.png")
    for region, blog, want in (("comparison", "1_comparison_t10.png", "comparison/1_comparison_t10.png"),
                               ("korea", "2_korea_window_progression.png", "korea/2_ksc_window_progression.png"),
                               ("us", "1_us_category_car.png", "us_major/1_us_major_category_car.png")):
        src, _ = mod.resolve(charts, f"x/{region}/{blog}", region)
        need(src == os.path.join(charts, want), f"pre-earnings {region}/{blog} -> {src}, want {want}")
    t.chart("both", "us/1_us_annual_returns.png", "sub")
    t.chart("both", "1_us_annual_returns.png", "flat")
    src, _ = mod.resolve(os.path.join(t.root, "both", "charts"), "x/us/1_us_annual_returns.png", "us")
    need(src and read(src) == b"flat", f"a region subfolder beat a flat chart: {src}")
    src, _ = mod.resolve(charts, "x/japan/2_ksc_window_progression.png", "japan")
    need(src is None, f"another region's subfolder answered: {src}")


def older_forms_resolve_as_before(mod, tmp):
    t = Trees(mod, tmp)
    cases = [  # (charts present, blog image, region, wanted source)
        (["1_china_cumulative_growth.png", "china_cumulative_growth.png"],
         "1_china_cumulative_growth.png", "china", "1_china_cumulative_growth.png"),
        (["china_cumulative_growth.png"], "1_china_cumulative_growth.png", "china", "china_cumulative_growth.png"),
        (["canada_cumulative_growth.png"], "1_cumulative_growth.png", "canada", "canada_cumulative_growth.png"),
        (["1_usmajor_annual_returns.png"], "1_annual_returns.png", "us", "1_usmajor_annual_returns.png"),
        (["1_nyse_nasdaq_amex_annual_returns.png"], "1_us_annual_returns.png", "us",
         "1_nyse_nasdaq_amex_annual_returns.png"),
        (["hkse_cumulative_growth.png"], "1_hongkong_cumulative_growth.png", "hongkong",
         "hkse_cumulative_growth.png"),
        (["amex+nasdaq+nyse_annual_returns.png", "nyse_nasdaq_amex_annual_returns.png"], "2_us_annual_returns.png", "us",
         "nyse_nasdaq_amex_annual_returns.png"),
    ]
    for i, (present, blog, region, want) in enumerate(cases):
        for name in present:
            t.chart(f"case{i}", name)
        src, _ = mod.resolve(os.path.join(t.root, f"case{i}", "charts"), f"x/{region}/{blog}", region)
        need(src and os.path.basename(src) == want, f"{blog} ({region}) with {present} -> {src}, want {want}")
    src, _ = mod.resolve(os.path.join(t.root, "case0", "charts"), "x/us/9_nothing.png", "us")
    need(src is None, f"an unmatched image resolved to {src}")


def apply_writes_only_the_named_topic(mod, tmp):
    t = Trees(mod, tmp)
    qarp = t.matched(*QARP_CHART)
    lowpe = t.matched("low-pe", "value-01-classic-pe", "us", "1_us_cumulative_growth.png")
    t.chart("graham-net-net", "1_us_cumulative_growth.png")
    gnn = [t.blog(c, "us", "1_us_cumulative_growth.png") for c in ("value-02-graham-net-net", "balance-01-ncav")]
    t.chart("price-to-book", "1_brazil_cumulative_growth.png")
    ptb = t.blog("value-05-price-to-book", "brazil", "1_brazil_cumulative_growth.png")
    t.run(apply=False)
    need(all(read(p) == b"old" for p in (qarp, lowpe, *gnn, ptb)), "a dry run wrote a file")
    t.run(apply=True, only=["qarp"])
    need(read(qarp) == b"qarp/1_us_cumulative_growth.png", "qarp not copied")
    need(read(lowpe) == b"old", "low-pe written by a qarp-only run")
    t.run(apply=True, only=["graham-net-net", "price-to-book"])
    need(all(read(p) == b"graham-net-net/1_us_cumulative_growth.png" for p in gnn),
         "a list entry did not copy into both content dirs")
    need(read(ptb) == b"old", "price-to-book's skipped brazil blog was written")


def cli_refusals_and_content_dir(mod, tmp):
    t = Trees(mod, tmp)
    blog = t.blog("zz-99-new", "us", "1_x.png")

    def cli(*argv, content=t.content):
        return subprocess.run([sys.executable, PATH, *argv], capture_output=True, text=True,
                              env={**os.environ, "CONTENT_DIR": content})
    r = cli("--apply")
    need(r.returncode != 0 and "refusing --apply without a topic" in r.stderr, f"bare --apply: {r}")
    need(read(blog) == b"old", "the refused run wrote a file")
    r = cli()
    need(r.returncode == 0 and "zz-99-new" in r.stdout, f"CONTENT_DIR not read:\n{(r.stdout + r.stderr)[-600:]}")
    r = cli("qarp", content=os.path.join(tmp, "no-such-dir"))
    need(r.returncode != 0 and "no content dir" in r.stderr, f"a missing CONTENT_DIR: {r.returncode} {r.stderr}")


def tracked(*paths):
    return subprocess.run(["git", "-C", ROOT, "ls-files", "--", *paths],
                          capture_output=True, text=True, check=True).stdout.split()


def staged_topics(tmp, *topics):
    """The root modules and the topics' files as staged, under tmp: an uncommitted file or edit in the checkout
    can't stand in for a missing one. An older BSE and NSE run is left out, so it can't stand in for the NSE one."""
    files = tracked(":(glob)*.py", *topics, ":(exclude)*/charts/*", ":(exclude)*.csv",
                    *(f":(exclude){t}/results/returns_BSE_NSE.json" for t in INDIA_POSTS))
    subprocess.run(["git", "-C", ROOT, "checkout-index", f"--prefix={tmp}/", "--", *files], check=True)


def draw(root, topic, *flags):
    return subprocess.run([sys.executable, os.path.join(root, topic, "generate_charts.py"), *flags],
                          capture_output=True, text=True, env={**os.environ, "MPLBACKEND": "Agg"})


def posts_draw_from_tracked_results(mod, tmp):
    legs = {os.path.basename(p)[len("pead_"):-len(".json")] for p in tracked("pead/results/pead_*.json")}
    need(legs == PEAD_LEGS, f"pead's tracked legs: missing {sorted(PEAD_LEGS - legs)}, extra {sorted(legs - PEAD_LEGS)}")
    t = Trees(mod, tmp)
    staged_topics(t.root, *POSTS)
    for topic, want in INDIA_POSTS.items():
        with open(os.path.join(t.root, topic, "results", "returns_NSE.json")) as fh:
            run = json.load(fh)
        got = (run["portfolio"]["cagr"], run["spy"]["cagr"])
        need(run["universe"] == "NSE" and got == want, f"{topic}'s India file: {run['universe']} {got}, want {want}")
    for topic, (flags, images) in POSTS.items():
        r = draw(t.root, topic, *flags)
        said = "its generator said:\n" + "\n".join(
            line.replace(t.root + os.sep, "") for line in (r.stderr + r.stdout).splitlines() if "Saved: " not in line)
        need(r.returncode == 0, f"{topic} stopped on the tracked files; {said[-1200:]}")
        posts = [t.blog(mod.TOPIC_DIRS[topic], *image.split("/")) for image in images]
        ret, out = t.run(apply=True, only=[topic])
        need(ret == 0, f"{topic}: {ret} post images have no chart; {said}\n{out}")
        old = [p for p in posts if not read(p).startswith(b"\x89PNG")]
        need(not old, f"{topic}: not replaced by a chart: {old}")


def three_topics_show_the_index_studys_charts(mod, tmp):
    t = Trees(mod, tmp)
    staged_topics(t.root, "event-index-recon")
    r = draw(t.root, "event-index-recon")
    need(r.returncode == 0, r.stderr[-1200:])
    shown = {("event-02-index-recon", "sp500", "1_car_by_window.png"): "car_by_window.png",
             ("event-02-index-recon", "ndx", "1_removal_car_comparison.png"): "removal_car_comparison.png",
             ("index-02-additions", "us", "1_us_event_returns.png"): "addition_car_comparison.png",
             ("index-02-additions", "us", "2_us_decade_comparison.png"): "addition_car_by_decade.png",
             ("index-03-removals", "us", "1_us_car_by_decade.png"): "car_by_window.png",
             ("index-03-removals", "us", "2_us_additions_vs_removals.png"): "removal_car_comparison.png"}
    posts = {t.blog(*image): chart for image, chart in shown.items()}
    ret, out = t.run(apply=True, only=["event-index-recon"])
    need(ret == 0, out)
    for post, chart in posts.items():
        need(read(post) == read(os.path.join(t.root, "event-index-recon", "charts", chart)), f"{post} doesn't show {chart}")


def image_sources_win_and_never_stand_in(mod, tmp):
    """A post image listed in IMAGE_SOURCES takes that one file of charts/, whatever else is there."""
    for (cdir, region, png), want, decoys in (
            (("cashflow-04-compounders", "germany", "1_germany_cumulative_growth.png"), "1_comparison_cagr.png",
             ("1_germany_cumulative_growth.png", "comparison_cagr.png", "germany/1_comparison_cagr.png")),
            (("growth-06-market-share", "comparison", "comparison_cagr_excess.png"), "comparison_cagr.png",
             ("comparison_cagr_excess.png", "comparison/comparison_cagr.png", "comparison_comparison_cagr.png"))):
        t = Trees(mod, tempfile.mkdtemp(dir=tmp))
        topic = next(k for k, c in pair_list(mod) if c == cdir)
        post = t.blog(cdir, region, png)
        for name in decoys:
            t.chart(topic, name)
        ret, out = t.run(apply=True, only=[topic])
        need(ret == 1 and read(post) == b"old", f"{cdir}/{region}/{png} took a stand-in for {want}: {read(post)}")
        need(any(f"no {want} in" in ln for ln in out.splitlines()), f"the miss doesn't name {want}:\n{out}")
        t.chart(topic, want)
        # The same file name in another region and in another topic is no part of the entry.
        other = t.blog(cdir, "zz", png)
        t.chart(topic, png)
        elsewhere = t.matched("low-debt", "risk-01-low-debt", region, png)
        ret, out = t.run(apply=True, only=[topic, "low-debt"])
        need(ret == 0 and read(post) == f"{topic}/{want}".encode(), f"{cdir}/{region}/{png} got {read(post)}\n{out}")
        need(read(other) == f"{topic}/{png}".encode(), f"another region's {png} got {read(other)}")
        need(read(elsewhere) == f"low-debt/{png}".encode(), f"another topic's {png} got {read(elsewhere)}")


def low_pe_uk_chart_draws_the_uk_leg(mod, tmp):
    root = os.path.join(tmp, "bt")
    staged_topics(root, "low-pe")
    results = os.path.join(root, "low-pe", "results", "exchange_comparison.json")
    with open(results) as fh:
        data = json.load(fh)
    charts = {"LSE": "uk_cumulative_growth.png", "XETRA": "germany_annual_returns.png"}
    paths = {leg: os.path.join(root, "low-pe", "charts", name) for leg, name in charts.items()}
    # A leg that can't be drawn leaves no chart, an earlier run's included, so the copier reports the post's image.
    for key, value in (("invested_periods", 0), ("window_truncated", True), (None, None)):
        legs = dict(data)
        for leg, path in paths.items():
            old = legs.pop(leg)
            if key:
                legs[leg] = dict(old)
                legs[leg][key] = value
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, "w") as fh:
                fh.write("an earlier run's chart")
        with open(results, "w") as fh:
            json.dump(legs, fh)
        r = draw(root, "low-pe")
        left = [charts[leg] for leg, path in paths.items() if os.path.exists(path)]
        need(r.returncode == 0 and not left, f"legs with {key} {value}: {left} left; {r.stderr[-600:]}")
    from chart_record import CHART_UTILS, run_topics, use_chart_utils
    use_chart_utils(CHART_UTILS)
    run = run_topics(["low-pe"], lambda fig: (fig.axes[0].get_title(),
                                              [t.get_text() for t in fig.axes[0].get_legend().get_texts()]
                                              if fig.axes[0].get_legend() else []))["low-pe"]
    need(not run["error"], run["error"])
    title, legend = run["figures"].get("uk_cumulative_growth.png", ("no UK chart", []))
    need("UK vs FTSE 100" in title and "GBP 10,000" in title, title)
    need(legend == ["FTSE 100 (1.36% CAGR)", "Low P/E LSE (UK) (13.56% CAGR)"], f"{title}: {legend}")


def dcf_threshold_output_folder(mod, tmp):
    """charts/ by default, the results folder when only that is given, and always the folder it is told."""
    root = os.path.join(tmp, "bt")
    staged_topics(root, "dcf-threshold")
    topic, other, out = os.path.join(root, "dcf-threshold"), os.path.join(tmp, "other"), os.path.join(tmp, "new", "out")
    shutil.copytree(os.path.join(topic, "results"), other, ignore=shutil.ignore_patterns("*.png"))
    charts, before = os.path.join(topic, "charts"), pngs(tmp)
    for flags, want in (([], charts), (["--results-dir", other], other),
                        (["--results-dir", other, "--output-dir", out], out)):
        r = draw(root, "dcf-threshold", "--exchange", "NYSE_NASDAQ_AMEX", *flags)
        need(r.returncode == 0, r.stderr[-800:])
        new = pngs(tmp) - before
        need({os.path.dirname(p) for p in new} == {want} and len(new) == 2, f"{flags}: wrote {sorted(new)}, want {want}")
        for p in new:
            os.remove(p)


def pngs(folder):
    return {os.path.join(d, f) for d, _, names in os.walk(folder) for f in names if f.endswith(".png")}


def topic_module(topic, name):
    spec = importlib.util.spec_from_file_location(f"{topic}_{name}".replace("-", "_"),
                                                  os.path.join(ROOT, topic, f"{name}.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def pead_global_run_rewrites_the_tracked_legs(mod, tmp):
    """Under another name, a rerun leaves the old file beside the new one and the comparison draws both."""
    pead, written, argv = topic_module("pead", "backtest"), set(), sys.argv
    pead.CetaResearch = lambda **k: None
    pead.run_single = lambda *a, output_path=None, **k: written.add(os.path.basename(output_path))
    sys.argv = ["pead", "--global", "--output", os.path.join(tmp, "exchange_comparison.json")]
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            pead.main()
    finally:
        sys.argv = argv
    stale = sorted({f"pead_{leg}.json" for leg in PEAD_LEGS} - written)
    need(not stale, f"pead --global leaves {stale} as they were; it writes {sorted(written)}")


def legend_is_clear_of_the_plot(fig):
    ax = fig.axes[0]
    fig.canvas.draw()
    legend = ax.get_legend().get_window_extent()
    need(legend.y1 < ax.bbox.y0, f"the legend covers the plot: {ax.get_title()!r}")
    need([t.get_text()[:19] for t in fig.texts] == ["Data: Ceta Research"], f"no source line: {ax.get_title()!r}")
    need(not legend.overlaps(fig.texts[0].get_window_extent()),
         f"the legend runs into the source line: {ax.get_title()!r}")


def names_their_events_years(topic, prefix, count, draws, tmp, look=lambda fig: None):
    """Both charts of every tracked market name the first and last year with a `count` in its yearly_stats."""
    charts, titles = topic_module(topic, "generate_charts"), []

    def save(fig, *a):
        look(fig)
        titles.append(fig.axes[0].get_title())
        charts.plt.close(fig)

    charts.save = save
    paths = tracked(f"{topic}/results/{prefix}*.json")
    legs = {key: charts.load_exchange_data(key) for key in
            (os.path.basename(p)[len(prefix):-len(".json")] for p in paths)}
    need(legs, f"{topic} has no tracked market file")
    # Every tracked file ends in 2025, so made-up years, out of order, show the last one is read too, and a year
    # without a counted event isn't, one that holds downgrades alone included.
    rows = [{"year": y, "downgrade_cluster": 3, count: n} for y, n in ((2003, 0), (2031, 15), (2007, 20), (2033, 0))]
    leg = next(iter(legs.values()))
    metrics = {**leg["car_metrics"], "overall": {**leg["car_metrics"]["overall"], "n": 35}}
    legs["A_B"] = {**leg, "yearly_stats": rows, "car_metrics": metrics}
    for key, data in legs.items():
        events = {row["year"]: row[count] for row in data["yearly_stats"] if row[count]}
        for draw_chart in draws:
            getattr(charts, draw_chart)(data, tmp, "Label", key)
        want = f"({key.replace('_', '+')}, {min(events)}–{max(events)}, N={sum(events.values()):,} "
        need(len(titles) == len(draws) and all(want in t for t in titles), f"{topic} {key}: {want!r} not in {titles}")
        titles.clear()


def beat_streaks_charts_name_their_events_years(mod, tmp):
    names_their_events_years("beat-streaks", "beat_streaks_", "total",
                             ("chart_car_by_streak", "chart_car_progression"), tmp, legend_is_clear_of_the_plot)


def post_earnings_dip_charts_name_their_events_years(mod, tmp):
    names_their_events_years("post-earnings-dip", "post_dip_", "total",
                             ("chart_car_by_dip", "chart_car_progression"), tmp)


def upgrade_cluster_charts_name_their_events_years(mod, tmp):
    names_their_events_years("upgrade-cluster", "upgrade_cluster_", "total_upgrade",
                             ("chart_car_by_category", "chart_car_progression"), tmp)


def upgrade_cluster_skips_a_market_without_upgrades(mod, tmp):
    """A run can save a market whose only events are downgrades: it has no years to name, and the next still draws."""
    charts, argv = topic_module("upgrade-cluster", "generate_charts"), sys.argv
    japan = charts.load_exchange_data("JPX")
    legs = {"JPX": japan, "NSE": {**japan, "car_metrics": {"downgrade_cluster": {"n": 3}},
                                  "yearly_stats": [{"year": 2022, "total_upgrade": 0, "downgrade_cluster": 3}]}}
    charts.load_exchange_data, charts.ALL_BLOG_EXCHANGES = legs.get, [("NSE", "India"), ("JPX", "Japan")]
    sys.argv = ["generate_charts", "--all-exchanges", "--no-comparison", "--output", tmp]
    try:
        with contextlib.redirect_stdout(io.StringIO()) as out:
            charts.main()
    finally:
        sys.argv = argv
    drawn = sorted(os.path.basename(p) for p in pngs(tmp))
    need(drawn == ["1_japan_car_by_category.png", "2_japan_car_progression.png"], f"drawn: {drawn}")
    need("Skipping India" in out.getvalue(), f"it doesn't say India was skipped: {out.getvalue()}")


def run_without_content_raises_nothing(mod, tmp):
    Trees(mod, tmp)
    mod.CONTENT = os.path.join(tmp, "no-such-dir")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        mod.run(apply=False)


CHECKS = [table_is_main_less_high_yield_plus_new, own_topics_have_no_source, bulk_run_names_unknown_topics,
          known_topics_only_return_zero, own_topic_is_never_written, single_topic_run_lists_no_others,
          topic_without_charts_counts, roe_dupont_names, region_subfolder_charts, older_forms_resolve_as_before,
          apply_writes_only_the_named_topic, cli_refusals_and_content_dir,
          image_sources_win_and_never_stand_in, three_topics_show_the_index_studys_charts, posts_draw_from_tracked_results,
          low_pe_uk_chart_draws_the_uk_leg, dcf_threshold_output_folder, pead_global_run_rewrites_the_tracked_legs,
          beat_streaks_charts_name_their_events_years, post_earnings_dip_charts_name_their_events_years,
          upgrade_cluster_charts_name_their_events_years, upgrade_cluster_skips_a_market_without_upgrades,
          run_without_content_raises_nothing]


def main():
    failed = 0
    for fn in CHECKS:
        mod = load()
        with tempfile.TemporaryDirectory() as tmp:
            try:
                fn(mod, tmp)
                print(f"ok    {fn.__name__}")
            except Exception as e:
                failed += 1
                print(f"FAIL  {fn.__name__}: {type(e).__name__}: {str(e)[:1500]}")
    print(f"\n{len(CHECKS) - failed} of {len(CHECKS)} checks pass")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
