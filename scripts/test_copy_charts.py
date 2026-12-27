#!/usr/bin/env python3
"""Offline checks for scripts/copy_charts_to_content.py (temporary directories only, no network).

Covers the topic table (main's pairs at ac956ee less high-yield's, plus the 20 pipeline pairs a backtest
draws, no content topic targeted twice), the content topics whose images come from elsewhere (CONTENT_OWN),
a bulk run naming each content topic it doesn't know and counting it in --apply's exit, a mapped topic with
no charts/ counted as unmatched, a single-topic run naming no other topic, roe-dupont's {key}_{N}_{key}_
chart names with Brazil, charts/<region alias>/ after charts/ (pre-earnings), the older name forms resolving as before, --apply writing only the named topic and
never a skipped region, the bare --apply refusal, CONTENT_DIR, pead's and beat-streaks' generators drawing
every image of their posts from the results files git tracks, pead --global rewriting those files, and
beat-streaks' charts naming the years their events fall in, with the legend clear of the plot. The script runs with ROOT and CONTENT pointed at
temporary trees, so nothing of either repo is written. Needs the history (git show ac956ee) and matplotlib.

Usage:
    python scripts/test_copy_charts.py
"""
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
from unittest.mock import patch

import duckdb_threads  # noqa: F401  (caps DuckDB's and OpenBLAS's threads: before any import outside the stdlib)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PATH = os.path.join(ROOT, "scripts", "copy_charts_to_content.py")
BASE = "ac956ee"

NEW_PAIRS = {
    ("stock-split", "event-03-stock-split"), ("interest-coverage", "risk-02-interest-coverage"),
    ("event-index-recon", "event-02-index-recon"), ("peg-ratio", "value-07-peg-ratio"),
    ("pead", "event-01-pead"), ("pre-earnings", "event-06-pre-earnings"),
    ("ma-arbitrage", "event-04-ma-arbitrage"), ("post-earnings-dip", "reversion-02-post-earnings-dip"),
    ("earnings-surprise", "momentum-03-earnings-surprise"), ("sector-correlation", "sector-02-correlation"),
    ("etf-overlap", "etf-01-overlap"), ("sector-pe-compression", "sector-06-pe-compression"),
    ("spinoff", "event-05-spinoff"), ("beat-streaks", "event-07-beat-streaks"),
    ("upgrade-cluster", "event-08-upgrade-cluster"), ("pairs-screening", "pairs-02-screening"),
    ("pairs-cointegration", "pairs-03-cointegration"), ("pairs-zscore", "pairs-04-zscore"),
    ("pairs-multi-pair", "pairs-06-multi-pair"), ("sp500-survivorship", "index-01-sp500-survivorship"),
}
OWN = {"dividend-01-high-yield", "index-02-additions", "index-03-removals", "ai-runbooks"}
QARP_CHART = ("qarp", "factor-02-qarp", "us", "1_us_cumulative_growth.png")
# topic: (generator flags, its posts' images)
EVENT_POSTS = {
    "pead": ([], [f"{r}/1_{r}_car_by_window.png" for r in ("us", "india", "japan", "taiwan", "canada", "china")]
             + ["comparison/3_global_exchange_comparison.png"]),
    "beat-streaks": (["--all-exchanges"],
                     [f"{r}/{n}_{r}_{chart}.png" for r in ("us", "india", "japan", "taiwan", "canada", "brazil")
                      for n, chart in ((1, "car_by_streak"), (2, "car_progression"))]
                     + ["comparison/3_exchange_comparison.png"]),
}
# The markets pead's comparison chart draws: it skips one with no file and says nothing.
PEAD_LEGS = {"NYSE_NASDAQ_AMEX", "NSE", "JPX", "TAI_TWO", "TSX_TSXV", "SHZ_SHH", "HKSE", "KSC", "OSL", "SET",
             "SIX", "STO"}


def need(cond, what):
    if not cond:
        raise AssertionError(what)


def load(src=None, path=PATH):
    spec = importlib.util.spec_from_file_location("copy_charts_under_test", path)
    mod = importlib.util.module_from_spec(spec)
    if src is None:
        spec.loader.exec_module(mod)
    else:
        exec(compile(src, path, "exec"), mod.__dict__)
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


def chart_tools_read_their_own_checkout(mod, tmp):
    root = Path(tmp) / "exchange_comparison" / "other checkout [1]"
    scripts = root / "scripts"
    scripts.mkdir(parents=True)
    topic = root / "fixture"
    topic.mkdir()
    (topic / "generate_charts.py").write_text("REGION_MAP = {'TEST': 'test'}\n")
    for name, function in (("patch_chart_benchmarks.py", "patch_topic"), ("patch_chart_titles.py", "patch")):
        tool = load(path=shutil.copy(Path(ROOT) / "scripts" / name, scripts))
        need(Path(tool.ROOT).resolve() == root.resolve(), f"{name} reads another checkout")
        need(getattr(tool, function)("fixture")[2] == 0, f"{name} would change an empty generator")
    (root / "data_utils.py").write_text("LOCAL_INDEX_BENCHMARKS = {}\n")
    (root / "chart_utils.py").write_text("RESULT_KEY_TO_EXCHANGE = {}\n")
    check = shutil.copy(Path(ROOT) / "scripts/check_rerun_vintage.py", scripts)
    results = topic / "results"
    results.mkdir()
    region = {"benchmark_name": "SPY", "benchmark_symbol": "SPY",
              "portfolios": {"high": {"cagr": 5}, "sp500": {"cagr": 4}}}
    (results / "test_region.json").write_text(json.dumps(region))
    for cagr, code, message in ((5, 0, "REGION_MAP keys=['TEST']"), (7, 1, "HI-DRIFT +2.00pp")):
        region["portfolios"]["high"]["cagr"] = cagr
        (Path(tmp) / "new.json").write_text(json.dumps({"US": {}, "TEST": region}))
        result = subprocess.run([sys.executable, "-I", check, "fixture", "new.json"], cwd=tmp,
                                capture_output=True, text=True)
        need(result.returncode == code and message in result.stdout, result.stderr or result.stdout)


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
    r = cli("qarp", content="")
    need(r.returncode != 0 and "no content dir" in r.stderr, "an empty override selected a default")

    scripts = os.path.join(tmp, "other checkout", "scripts")
    os.makedirs(scripts)
    copied = shutil.copy(PATH, scripts)
    expected = os.path.join(tmp, "ts-content-creator", "content", "_ready")
    with patch.dict(os.environ):
        os.environ.pop("CONTENT_DIR", None)
        default = load(path=copied).CONTENT
        need(os.path.normpath(default) == expected, "the default content directory isn't beside the checkout")
        r = subprocess.run([sys.executable, copied, "qarp"], capture_output=True, text=True, cwd=tmp)
        need(r.returncode != 0 and "no content dir" in r.stderr, "missing sibling was accepted")
        os.makedirs(expected)
        r = subprocess.run([sys.executable, copied, "qarp"], capture_output=True, text=True, cwd=tmp)
        need(r.returncode == 0 and "DRY RUN" in r.stdout, "the default didn't select the sibling for a dry run")


def tracked(*paths):
    return subprocess.run(["git", "-C", ROOT, "ls-files", "--", *paths],
                          capture_output=True, text=True, check=True).stdout.split()


def event_study_posts_draw_from_tracked_results(mod, tmp):
    legs = {os.path.basename(p)[len("pead_"):-len(".json")] for p in tracked("pead/results/pead_*.json")}
    need(legs == PEAD_LEGS, f"pead's tracked legs: missing {sorted(PEAD_LEGS - legs)}, extra {sorted(legs - PEAD_LEGS)}")
    t = Trees(mod, tmp)
    # The files as staged, so an uncommitted file or edit in the checkout can't stand in for a missing one.
    files = tracked(":(glob)*.py", *EVENT_POSTS, ":(exclude)*/charts/*", ":(exclude)*.csv")
    subprocess.run(["git", "-C", ROOT, "checkout-index", f"--prefix={t.root}/", "--", *files], check=True)
    for topic, (flags, images) in EVENT_POSTS.items():
        r = subprocess.run([sys.executable, os.path.join(t.root, topic, "generate_charts.py"), *flags],
                           capture_output=True, text=True, env={**os.environ, "MPLBACKEND": "Agg"})
        said = "its generator said:\n" + "\n".join(
            line.replace(t.root + os.sep, "") for line in (r.stderr + r.stdout).splitlines() if "Saved: " not in line)
        need(r.returncode == 0, f"{topic} stopped on the tracked files; {said[-1200:]}")
        posts = [t.blog(mod.TOPIC_DIRS[topic], *image.split("/")) for image in images]
        ret, out = t.run(apply=True, only=[topic])
        need(ret == 0, f"{topic}: {ret} post images have no chart; {said}\n{out}")
        old = [p for p in posts if not read(p).startswith(b"\x89PNG")]
        need(not old, f"{topic}: not replaced by a chart: {old}")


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


def beat_streaks_charts_name_their_events_years(mod, tmp):
    charts, titles = topic_module("beat-streaks", "generate_charts"), []

    def save(fig, *a):
        ax = fig.axes[0]
        fig.canvas.draw()
        legend = ax.get_legend().get_window_extent()
        need(legend.y1 < ax.bbox.y0, f"the legend covers the plot: {ax.get_title()!r}")
        need([t.get_text()[:19] for t in fig.texts] == ["Data: Ceta Research"], f"no source line: {ax.get_title()!r}")
        need(not legend.overlaps(fig.texts[0].get_window_extent()),
             f"the legend runs into the source line: {ax.get_title()!r}")
        titles.append(ax.get_title())
        charts.plt.close(fig)

    charts.save = save
    paths = tracked("beat-streaks/results/beat_streaks_*.json")
    keys = [os.path.basename(p)[len("beat_streaks_"):-len(".json")] for p in paths]
    legs = {key: charts.load_exchange_data(key) for key in keys}
    # Every tracked file ends in 2025, so made-up years show the last one is read too, and an empty year isn't.
    rows = [{"year": y, "total": n} for y, n in ((2003, 0), (2007, 2), (2011, 1), (2012, 0))]
    legs["A_B"] = {**legs[keys[0]], "yearly_stats": rows}
    for key, data in legs.items():
        years = [row["year"] for row in data["yearly_stats"] if row["total"]]
        charts.chart_car_by_streak(data, tmp, key, key)
        charts.chart_car_progression(data, tmp, key, key)
        want = f"({key.replace('_', '+')}, {min(years)}–{max(years)}, N="
        need(len(titles) == 2 and all(want in t for t in titles), f"{key}: {want!r} not in {titles}")
        titles.clear()


def run_without_content_raises_nothing(mod, tmp):
    Trees(mod, tmp)
    mod.CONTENT = os.path.join(tmp, "no-such-dir")
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        mod.run(apply=False)


CHECKS = [table_is_main_less_high_yield_plus_new, own_topics_have_no_source, bulk_run_names_unknown_topics,
          known_topics_only_return_zero, own_topic_is_never_written, single_topic_run_lists_no_others,
          topic_without_charts_counts, roe_dupont_names, region_subfolder_charts, older_forms_resolve_as_before,
          apply_writes_only_the_named_topic, cli_refusals_and_content_dir, chart_tools_read_their_own_checkout,
          event_study_posts_draw_from_tracked_results, pead_global_run_rewrites_the_tracked_legs,
          beat_streaks_charts_name_their_events_years, run_without_content_raises_nothing]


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
