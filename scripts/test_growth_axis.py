#!/usr/bin/env python3
"""A cumulative growth chart starts in the year of the first rebalance and puts each later point at its period's end.

annual_returns' "year" is the year a holding period starts (metrics.compute_annual_returns), so a line drawn from
it starts at the first year and puts each year's value at year + 1 (chart_utils.period_end_years), then a partial
year's at its year plus its year_fraction. Each generator runs from a copy in a temp dir on its committed results,
with savefig recorded (scripts/chart_record.py), so nothing is written under a topic's folder. A growth chart is a
figure saved as *cumulative_growth.png. A series is a list of rows with an int "year" in the loaded results, one
per numeric field (also over the rows that hold a number in it, and with None read as 0); an annual_returns
beside a partial_year counts only with that partial point after it. A growth line is a line of 3 or more points
whose step ratios compound a series to 1e-6: returns in percent or in fractions, or a cumulative return in percent.

  1 AXIS      every growth line starts in its series' first year and puts each later point at its period's end.
              On a numeric axis that is x = [first year] + [year + 1 ...] then the partial point, or for the
              generators FRACTIONAL lists (x from their periods' dates), floor(x[0]) is the first year and each
              later x lies in (year, year + 1]; a quarterly series asks the same. A short last year (an entry with
              no partial_year whose last year holds fewer periods than a year: by its period_data exit dates, else
              total_rebalances or n_periods against its frequency or n_periods / years) ends where its last
              period does, so the last
              x is that end, and every PINNED chart's lines end at its x. On an index axis (x is 0..m) the tick
              at 0 reads the first year, and a year tick at k >= 1 reads year[k-1] + 1 where a full year ends.
  2 LINES     every line of 3 or more points on a growth chart is a growth line or shares its x values with one
              on the same axes, so no strategy line goes unchecked
  3 SPANS     each filled vertical span on a growth chart (a year in cash) runs between two x values of a
              growth line on its axes, over which that line is flat (not on DATE_SPANS's, drawn from period dates)
  4 RUNS      every generator runs to the end on its committed results, except the ones SKIP says can't
  5 COVERAGE  every generator whose source says "cumulative" (any case) draws a growth chart with a growth line,
              or NO_GROWTH says why it has none; a full run checks at least MIN_LINES lines on MIN_CHARTS charts
  6 IMPORTS   every generate_charts.py that imports chart_utils, run here or not, puts its parent folder on
              sys.path first, since the runs here preload chart_utils and can't see a missing path
  7 MUTANTS   each check above fails on code that breaks it
  8 MONTHLY   MONTHLY's chart starts at $10,000 on its first month's start and puts each month's value at its end,
              each regime span running from a month's start to its end, also across months it can't count
  9 RULE      chart_utils.last_period_end gives RULE's answer on each made-up entry, and the axes built on it hold

Usage:  python scripts/test_growth_axis.py [--topic TOPIC[,TOPIC...]]   (a filtered run skips 7 and the floor)
"""
import argparse
import importlib.util
import json
import math
import os
import re
import sys
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from chart_record import (CHART_UTILS, ROOT, json_hook, mutant_copy, no_layout, run_child,   # noqa: E402
                          run_topics, use_chart_utils)

TOL = 1e-6
MIN_LINES, MIN_CHARTS = 1400, 650
GROWTH_CHART = "cumulative_growth.png"
PER_YEAR = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}
PINNED = {("qarp", "us_cumulative_growth.png"): (2, 2025.5)}   # (lines, last x): US_MAJOR's 51 half-years end mid-2025
MONTHLY = ("sector-correlation", "1_us_cumulative_growth.png", "results/backtest_results.json")
YEAR = re.compile(r"\d{4}")
IMPORT = re.compile(r"^\s*(from chart_utils import|import chart_utils)", re.M)
PATH = re.compile(r"sys\.path\.(insert|append)\(")
SKIP = {   # topic: (why it can't run here, a path under ROOT whose absence keeps it so, or None)
    "pairs-cointegration": ("reads pairs-screening's results, which a temp copy of the topic doesn't hold", None),
    "pead": ("has no US results file, and makes charts/ before it opens one",
             "pead/results/pead_US_MAJOR.json"),
}
NO_GROWTH = {
    "event-index-recon": "abnormal returns by event window",
    "pre-earnings": "abnormal returns by event window",
    "spinoff": "abnormal returns by event window",
    "stock-split": "abnormal returns by event window",
    "sector-correlation": "monthly returns on dates, no annual series (check 8 reads them)",
}
FRACTIONAL = {"price-to-sales", "deleveraging"}
DATE_SPANS = {"deleveraging"}
MUTANTS = [   # (check, file, anchor, replacement, topics): each topic's run must fail the check on its own
    (1, "chart_utils.py", "[years[0]] + [y + 1 for y in years], entry", "[years[0] - 1] + list(years), entry",
     ("qarp", "dcf-discount")),
    (1, "chart_utils.py", 'xs.append(py["year"] + py["year_fraction"])', 'xs.append(py["year"] + 1)',
     ("52-week-high",)),
    (1, "dcf-discount/generate_charts.py", "x_labels = [str(y) for y in period_end_years(years)]",
     "x_labels = [str(years[0] - 1)] + [str(y) for y in years]", ("dcf-discount",)),
    (1, "sp500-survivorship/generate_charts.py",
     'tick_positions = [i for i, q in enumerate(quarters) if q["quarter"] == 1]',
     'tick_positions = [i + 1 for i, q in enumerate(quarters) if q["quarter"] == 1]', ("sp500-survivorship",)),
    (1, "chart_utils.py", "span.get(y, [y, y + 1])[1] for y in years]",
     "span.get(y, [y, y + 1])[0] for y in years]", ("price-to-sales", "deleveraging")),
    (1, "chart_utils.py", "xs[-1] = end", "xs[-1] = xs[-1]", ("qarp", "volume-confirmed-momentum")),
    (1, "chart_utils.py", "end = year + k / ppy", "end = year + 1", ("qarp", "magic-formula")),
    (1, "chart_utils.py", "ppy = round(n / years)", "ppy = None", ("qarp",)),
    (1, "chart_utils.py", "end = max(ends)", "end = min(ends)", ("graham-timing", "relative-strength")),
    (9, "chart_utils.py", "ends = [end for start, end in _priced_periods(entry) if int(start) == year]", "ends = []",
     ()),
    (1, "qarp/generate_charts.py", 'period_end_years([ar["year"] for ar in ex["annual_returns"]], ex)',
     'period_end_years([ar["year"] for ar in ex["annual_returns"]])', ("qarp",)),
    (8, "sector-correlation/generate_charts.py", "dates.append(month_end(start))", "dates.append(start)",
     ("sector-correlation",)),
    (8, "sector-correlation/generate_charts.py", "ax.axvspan(start, end,", "ax.axvspan(end, end + (end - start),",
     ("sector-correlation",)),
    (8, "sector-correlation/generate_charts.py", "regimes.append((start, dates[-1],",
     "regimes.append((dates[-2], dates[-1],", ()),
    (3, "defensive-quality/generate_charts.py", "ax.axvspan(y, y + 1,", "ax.axvspan(y - 1, y,",
     ("defensive-quality",)),
    (9, "chart_utils.py", 'entry["annual_returns"][-1]["year"] == last_year', "True", ()),
    (9, "chart_utils.py", "max(1, ppy // 2) <= k < ppy", "1 <= k < ppy", ()),
    (9, "chart_utils.py", 'p.get("spy_return", 0) is None', 'p.get("spy_return") is None', ()),
    (9, "chart_utils.py", 'return PERIODS_PER_YEAR.get(entry["frequency"])', "pass", ()),
    (9, "chart_utils.py", "k = (int(total) - 1) % ppy + 1", "k = n - ppy * (len(annual) - 1)", ()),
    (9, "chart_utils.py", "total == int(total) and ", "", ()),
    (9, "chart_utils.py", "min(s[0], start)", "start", ()),
    (9, "chart_utils.py", " and 1 <= int(d[5:7]) <= 12", "", ()),
]
FAIL = []


def check(cond, what):
    if not cond:
        FAIL.append(what)
        print(f"  FAIL {what}")
    return cond


def generators():
    return sorted(t for t in os.listdir(ROOT) if os.path.isfile(os.path.join(ROOT, t, "generate_charts.py")))


def source(topic):
    with open(os.path.join(ROOT, topic, "generate_charts.py")) as fh:
        return fh.read()


# ---------------------------------------------------------------- child: run generators, record lines and series

def number(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def year_rows(obj):
    return isinstance(obj, list) and obj and all(
        isinstance(r, dict) and isinstance(r.get("year"), int) and not isinstance(r["year"], bool) for r in obj)


def month_x(date):
    """A YYYY-MM-DD date as a fractional year by its month."""
    d = datetime.strptime(date[:10], "%Y-%m-%d")
    return d.year + (d.month - 1) / 12


def short_end(entry):
    """Where the last annual_returns year of an entry with no partial_year ends, when it is short: the latest exit
    of its priced period_data rows, else what total_rebalances or its period count leaves after whole years, else
    None. None when it ends at year + 1 or later."""
    annual = entry.get("annual_returns")
    if entry.get("partial_year") or not year_rows(annual):
        return None
    last = annual[-1]["year"]
    exits = [month_x(p["exit_date"]) for p in entry.get("period_data") or [] if isinstance(p, dict)
             and isinstance(p.get("rebalance_date"), str) and isinstance(p.get("exit_date"), str)
             and p["rebalance_date"][:4] == str(last)
             and p.get("portfolio_return") is not None and p.get("spy_return", 0) is not None]
    if exits:
        end = max(exits)
    else:
        n, span, total = entry.get("n_periods"), entry.get("years"), entry.get("total_rebalances")
        if entry.get("frequency") is not None:
            per_year = PER_YEAR.get(entry["frequency"])
        else:
            per_year = round(n / span) if number(n) and number(span) and span > 0 and n > 0 else None
        if per_year not in PER_YEAR.values():
            return None
        if number(total) and total == int(total) and total > 0:
            k = (int(total) - 1) % per_year + 1
        elif number(n) and n == int(n):
            k = n - per_year * (len(annual) - 1)
        else:
            return None
        if not max(1, per_year // 2) <= k < per_year:
            return None
        end = last + k / per_year
    return end if end < last + 1 else None


def series_of(rows, partial, out, end=None):
    """A series per field over the rows that hold a number in it, and one with None read as 0 where some don't;
    each ends at `end` (its entry's short last year) when its last row is the entry's last."""
    for field in {k for r in rows for k in r if k != "year"}:
        kept = [r for r in rows if number(r.get(field))]
        if not kept:
            continue
        py = ((partial["year"] + partial["year_fraction"], float(partial[field]))
              if partial and number(partial.get(field)) and number(partial.get("year_fraction")) else None)
        last = end if kept[-1] is rows[-1] else None
        out.add((tuple(r["year"] for r in kept), field, tuple(float(r[field]) for r in kept), py, last))
        if len(kept) < len(rows):
            out.add((tuple(r["year"] for r in rows), field, tuple(float(r.get(field) or 0) for r in rows), py, end))


def series_in(obj, out):
    """Every series a loaded file holds; an annual_returns beside a partial_year only with its partial point, and
    one with a short last year ending there."""
    if year_rows(obj):
        series_of(obj, None, out)
    if isinstance(obj, dict):
        partial = obj.get("partial_year") if isinstance(obj.get("partial_year"), dict) else None
        for k, v in obj.items():
            if k == "annual_returns" and year_rows(v):
                series_of(v, partial, out, short_end(obj))
            else:
                series_in(v, out)
    elif isinstance(obj, list):
        for v in obj:
            series_in(v, out)


def ticks(ax):
    """(position, text) of each fixed x tick label."""
    import matplotlib.ticker as mticker
    loc, fmt = ax.xaxis.get_major_locator(), ax.xaxis.get_major_formatter()
    if not isinstance(loc, mticker.FixedLocator):
        return []
    return [(float(p), str(fmt(p, i))) for i, p in enumerate(loc.locs)]


def spans(ax):
    """(x0, x1) of each vertical span with a visible face: x in data, y in axes (a Rectangle from Matplotlib 3.9,
    a Polygon before)."""
    import matplotlib.patches as mpatches
    out = []
    for p in ax.patches:
        if (isinstance(p, (mpatches.Rectangle, mpatches.Polygon)) and p.get_facecolor()[3] > 0
                and tuple(p.get_transform().contains_branch_seperately(ax.transData)) == (True, False)):
            box = p.get_path().get_extents(p.get_patch_transform())
            out.append((float(box.x0), float(box.x1)))
    return out


def snapshot(fig):
    out = []
    for ax in fig.axes:
        lines = [{"label": ln.get_label(), "xy": [[float(a), float(b)] for a, b in ln.get_xydata()]}
                 for ln in ax.lines if len(ln.get_xydata()) >= 3]
        out.append({"ticks": ticks(ax), "spans": spans(ax) if lines else [], "lines": lines})
    return out


def child(out, chart_utils, topics):
    """Run each topic ("<topic>" or "<topic>=<source path>"); write its figures, error and loaded series to `out`."""
    loaded = []
    use_chart_utils(chart_utils)
    json_hook(lambda obj: loaded.append(obj) or obj)
    no_layout()
    result = {}
    for arg in topics:
        loaded.clear()
        topic = arg.partition("=")[0]
        result[topic] = run_topics([arg], snapshot)[topic]
        found = set()
        for obj in {id(o): o for o in loaded}.values():   # json.load hands its object to the hooked loads too
            series_in(obj, found)
        result[topic]["series"] = list(found)
    with open(out, "w") as fh:
        json.dump(result, fh)


# ---------------------------------------------------------------- parent: checks

def run(topics, chart_utils=CHART_UTILS, sources=None):
    return run_child(os.path.abspath(__file__), [chart_utils], topics, sources)


def curves(ys):
    """(curve, scale) for each reading of a line: values or a cumulative return in percent against percent returns,
    values against fractions; a curve with a zero before its last point is left out."""
    pct = [1 + y / 100 for y in ys]
    return [(c, s) for c, s in ((ys, 100), (pct, 100), (ys, 1)) if all(abs(v) >= 1e-12 for v in c[:-1])]


def compounds(cs, n, values, partial):
    """Whether a line of n points, read as cs, steps through values, then the partial point when the series has one."""
    if len(values) < 2 or n != len(values) + 1 + bool(partial):
        return False
    steps = list(values) + ([partial[1]] if partial else [])
    return any(all(abs(c[i + 1] / c[i] - 1 - v / s) <= TOL * (1 + abs(v / s)) for i, v in enumerate(steps))
               for c, s in cs)


def index_ok(years, ticks, end=None):
    """An index axis's year ticks: the first at 0 reads the first year, each later one a year's end; a short last
    year (`end`) never reads year + 1."""
    m = len(years)
    labels = {int(p): int(s) for p, s in ticks if p.is_integer() and 0 <= p <= m and YEAR.fullmatch(s.strip())}
    annual = len(set(years)) == m
    return labels.get(0) == years[0] and all(
        year == years[k - 1] + 1 and (years[k] != years[k - 1] if k < m else annual and end is None)
        for k, year in labels.items() if k)


def axis_ok(xs, years, partial, ticks, fractional, end=None):
    m = len(years)
    if xs[:m + 1] == list(range(m + 1)):
        return index_ok(years, ticks, end)
    if fractional or len(set(years)) < m:
        body = (math.floor(xs[0]) == years[0] and all(years[k - 1] < xs[k] <= years[k - 1] + 1 for k in range(1, m + 1)))
    else:
        body = xs[:m] == [years[0]] + [y + 1 for y in years[:-1]] and (end is not None or xs[m] == years[-1] + 1)
    return (body and (end is None or abs(xs[m] - end) <= 1e-9)
            and (not partial or abs(xs[m + 1] - partial[0]) <= 1e-9))


def start(xs, ticks):
    """The first point's place: its x, or on an index axis the tick label at 0."""
    label = [s for p, s in ticks if p == 0] if xs[0] == 0 else []
    return f"label {label[0]!r}" if label else f"x={xs[0]:g}"


def chart_lines(topic, r):
    """(chart, axes index, axes, line, verdict) for every recorded line: the verdict is None for a line that
    compounds no series, else whether a series it compounds passes check 1."""
    out = []
    for name, axes in r["figures"].items():
        for i, ax in enumerate(axes):
            for ln in ax["lines"]:
                xs, ys = [p[0] for p in ln["xy"]], [p[1] for p in ln["xy"]]
                cs = curves(ys)
                verdicts = [axis_ok(xs, years, partial, ax["ticks"], topic in FRACTIONAL, end)
                            for years, _, values, partial, end in r["series"]
                            if compounds(cs, len(ys), values, partial)]
                out.append((name, i, ax, ln, any(verdicts) if verdicts else None))
    return out


def analysed(runs):
    """{topic: (its run, its chart_lines)}, which checks 1, 2, 3 and 5 read."""
    return {t: (r, chart_lines(t, r)) for t, r in runs.items()}


def axis_failures(found):
    return [f"{topic}/{name}: line {ln['label']!r} starts at {start([p[0] for p in ln['xy']], ax['ticks'])} on a "
            f"series from another year, or a later point is not at its period's end"
            for topic, (_, lines) in found.items() for name, _, ax, ln, ok in lines if ok is False] + pinned(found)


def pinned(found):
    """Each PINNED chart holds its number of growth lines, each ending at its x."""
    out = []
    for (topic, chart), (n, end) in PINNED.items():
        if topic in found:
            xs = [ln["xy"][-1][0] for name, _, _, ln, ok in found[topic][1] if name == chart and ok is not None]
            if len(xs) != n or any(abs(x - end) > 1e-9 for x in xs):
                out.append(f"{topic}/{chart}: its growth lines end at {xs}, want {n} at {end:g}")
    return out


def monthly_failures(found):
    """Check 8: MONTHLY's chart draws the strategy, then SPY, from $10,000 at the first counted month's start, each
    month's value at its end (the next month's first day)."""
    import matplotlib.dates as mdates
    topic, chart, rel = MONTHLY
    if topic not in found:
        return []
    with open(os.path.join(ROOT, topic, rel)) as fh:
        rows = [r for r in json.load(fh)["monthly_returns"]
                if number(r.get("portfolio_return")) and number(r.get("spy_return"))]
    starts = [datetime.strptime(r["date"], "%Y-%m-%d") for r in rows]
    ends = [mdates.date2num((d + timedelta(days=32)).replace(day=1)) for d in starts]
    starts = [mdates.date2num(d) for d in starts]
    want_x = starts[:1] + ends
    axes = found[topic][0]["figures"].get(chart, [])
    lines = [ln for ax in axes for ln in ax["lines"]]
    out = [] if len(lines) == 2 else [f"{topic}/{chart}: {len(lines)} lines, not the strategy's and SPY's"]
    shaded = sorted(s for ax in axes for s in ax["spans"])
    if len(shaded) != len(rows) or any(abs(s[0] - a) > 1e-9 or abs(s[1] - b) > 1e-9
                                       for s, a, b in zip(shaded, starts, ends)):
        out.append(f"{topic}/{chart}: its {len(shaded)} regime spans don't each run from a month's start to its end")
    for ln, field in zip(lines, ("portfolio_return", "spy_return")):
        want_y = [10000.0]
        for r in rows:
            want_y.append(want_y[-1] * (1 + r[field]))
        xs, ys = [p[0] for p in ln["xy"]], [p[1] for p in ln["xy"]]
        if not (len(xs) == len(want_x) and all(abs(a - b) <= 1e-9 for a, b in zip(xs, want_x))
                and all(abs(a - b) <= TOL * b for a, b in zip(ys, want_y))):
            out.append(f"{topic}/{chart}: line {ln['label']!r} is not $10,000 at the first month's start, then each "
                       f"month's {field} compounded at that month's end")
    return out


def gap_failures(path=os.path.join(ROOT, MONTHLY[0], "generate_charts.py")):
    """Check 8 on months the results can't count: the generator at `path` shades each counted month alone."""
    spec = importlib.util.spec_from_file_location("monthly_generator", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    month = lambda m, spy: {"date": f"2020-{m:02d}-01", "portfolio_return": 0.01, "spy_return": spy, "regime": "low"}
    regimes = mod.build_cumulative([month(1, 0.01), month(2, None), month(4, 0.01)])[3]
    want = [(datetime(2020, 1, 1), datetime(2020, 2, 1), "low"), (datetime(2020, 4, 1), datetime(2020, 5, 1), "low")]
    return [] if regimes == want else [f"{MONTHLY[0]}: across a month it can't count, its regime spans are {regimes}"]


def line_failures(found):
    out = []
    for topic, (_, lines) in found.items():
        if topic in NO_GROWTH:
            continue
        xs = {id(ln): tuple(p[0] for p in ln["xy"]) for _, _, _, ln, _ in lines}
        checked = {(name, i, xs[id(ln)]) for name, i, _, ln, ok in lines if ok is not None}
        out += [f"{topic}/{name}: line {ln['label']!r} compounds no annual series and shares no growth line's x"
                for name, i, _, ln, ok in lines
                if ok is None and name.endswith(GROWTH_CHART) and (name, i, xs[id(ln)]) not in checked]
    return out


def span_failures(found):
    out = []
    for topic, (_, lines) in found.items():
        if topic in DATE_SPANS:
            continue
        growth = {}
        for name, i, ax, ln, ok in lines:
            if ok is not None:
                growth.setdefault((name, i), (ax, []))[1].append(dict(map(tuple, ln["xy"])))
        for (name, _), (ax, points) in growth.items():
            for x0, x1 in ax["spans"]:
                if not any(x0 in p and x1 in p and abs(p[x0] - p[x1]) <= TOL * max(1, abs(p[x0])) for p in points):
                    out.append(f"{topic}/{name}: the span {x0:g} to {x1:g} is not a flat stretch of a growth line")
    return out


def run_failures(runs):
    return [f"{topic}: {r['error']}" for topic, r in runs.items() if r["error"]]


def skip_failures():
    return [f"{topic}: SKIP says it {why}, but {path} exists" for topic, (why, path) in SKIP.items()
            if path and os.path.exists(os.path.join(ROOT, path))]


def coverage_failures(found, no_growth=NO_GROWTH):
    out = []
    for topic, (_, lines) in found.items():
        n = sum(1 for name, *_, ok in lines if ok is not None and name.endswith(GROWTH_CHART))
        if topic in no_growth and n:
            out.append(f"{topic}: NO_GROWTH says {no_growth[topic]!r}, but {n} growth lines were checked")
        elif not n and topic not in no_growth and "cumulative" in source(topic).lower():
            out.append(f"{topic}: its source says cumulative, but no growth chart holds a growth line")
    return out


def import_failures(sources):
    out = []
    for topic, src in sources.items():
        imp = IMPORT.search(src)
        path = PATH.search(src)
        if imp and not (path and path.start() < imp.start()):
            out.append(f"{topic}: imports chart_utils without putting its parent folder on sys.path first")
    return out


def leg(first, last, **kw):
    return {"annual_returns": [{"year": y} for y in range(first, last + 1)], **kw}


def held(start, end, **kw):
    return {"rebalance_date": start, "exit_date": end, "portfolio_return": 0.01, "spy_return": 0.01, **kw}


Q = {"frequency": "quarterly"}
RULE = [   # (case, entry, chart_utils.last_period_end(entry))
    ("half-years, no frequency", leg(2000, 2025, n_periods=51, years=25.5), 2025.5),
    ("three quarters", leg(2000, 2025, n_periods=103, **Q), 2025.75),
    ("two quarters", leg(2000, 2025, n_periods=102, **Q), 2025.5),
    ("one quarter, under the half-year floor", leg(2000, 2025, n_periods=101, **Q), None),
    ("four quarters", leg(2000, 2025, n_periods=104, **Q), None),
    ("periods of a dropped year", leg(2000, 2025, n_periods=106, **Q), None),
    ("five months", leg(2000, 2025, n_periods=305, frequency="monthly"), None),
    ("six months", leg(2000, 2025, n_periods=306, frequency="monthly"), 2025.5),
    ("annual", leg(2000, 2025, n_periods=26, frequency="annual"), None),
    ("one row", leg(2025, 2025, n_periods=2, **Q), 2025.5),
    ("a short first year, by total_rebalances", leg(2013, 2025, n_periods=50, total_rebalances=95, **Q), 2025.75),
    ("total_rebalances of whole years", leg(2013, 2025, n_periods=47, total_rebalances=96, **Q), None),
    ("total_rebalances not whole, by the count", leg(2000, 2025, n_periods=102, total_rebalances=95.5, **Q), 2025.5),
    ("daily_zscore", leg(2000, 2025, n_periods=51, years=25.5, frequency="daily_zscore"), None),
    ("an unknown frequency", leg(2000, 2025, n_periods=51, years=25.5, frequency="weekly"), None),
    ("years as text", leg(2005, 2024, n_periods=39, years="2005-2024"), None),
    ("years zero", leg(2000, 2025, n_periods=51, years=0), None),
    ("no n_periods", leg(2000, 2025, years=25.5), None),
    ("n_periods not whole", leg(2000, 2025, n_periods=51.5, years=25.5), None),
    ("a partial year", leg(2000, 2025, n_periods=51, years=25.5, partial_year={"year": 2026, "year_fraction": 0.5}),
     None),
    ("no annual_returns", {"n_periods": 4, **Q}, None),
    ("empty annual_returns", {"annual_returns": [], "n_periods": 4, **Q}, None),
    ("dated, out of order, over the count", leg(2024, 2025, n_periods=6, **Q, period_data=[
        held("2025-07-01", "2025-10-01"), held("2024-01-01", "2024-04-01"), held("2025-01-01", "2025-04-01"),
        held("2024-04-01", "2024-07-01"), held("2025-04-01", "2025-07-01")]), 2025.75),
    ("dated, a row with no spy_return counts", leg(2024, 2025, n_periods=5, **Q, period_data=[
        held("2025-01-01", "2025-04-01"), {"rebalance_date": "2025-04-01", "exit_date": "2025-07-01",
                                           "portfolio_return": 0.01}]), 2025.5),
    ("dated, an unpriced row doesn't", leg(2024, 2025, n_periods=5, **Q, period_data=[
        held("2025-01-01", "2025-04-01"), held("2025-04-01", "2025-07-01", spy_return=None)]), 2025.25),
    ("dated, ends in January", leg(2024, 2025, n_periods=6, **Q, period_data=[held("2025-07-01", "2026-01-01")]), None),
    ("dated rows it can't read fall back to the count", leg(2024, 2025, n_periods=6, **Q, period_data=[
        None, held(20250101, "2025-10-01"), held("2025-13-01", "2025-10-01"), held("2025-07-01", None),
        held("2025-07-01", "2025-13-01")]), 2025.5),
    ("no priced row in the last year", leg(2024, 2025, n_periods=6, **Q, period_data=[held("2024-01-01", "2025-01-01")]),
     2025.5),
]


def rule_failures(path=CHART_UTILS):
    """Check 9: chart_utils' short-year rule on made-up entries, and the axes built from it."""
    cu = use_chart_utils(path)
    out = []
    short = leg(2024, 2025, n_periods=6, **Q)
    dated = {case: entry for case, entry, _ in RULE}["dated, out of order, over the count"]
    calls = [(f"last_period_end, {case}", lambda e=entry: cu.last_period_end(e), want) for case, entry, want in RULE]
    calls += [("period_end_years on a short entry", lambda: cu.period_end_years([2024, 2025], short),
               [2024, 2025, 2025.5]),
              ("period_end_years on years that end before the entry's",
               lambda: cu.period_end_years([2023, 2024], short), [2023, 2024, 2025]),
              ("period_end_years with no entry", lambda: cu.period_end_years([2024, 2025]), [2024, 2025, 2026]),
              ("growth_x on dated rows out of order", lambda: cu.growth_x(dated), [2024, 2024.5, 2025.75])]
    for what, call, want in calls:
        try:
            got = call()
        except Exception as e:   # an entry it can't read must leave the axis alone, never stop a generator
            got = f"{type(e).__name__}: {e}"
        if got != want:
            out.append(f"{what}: {got!r}, want {want!r}")
    return out


CHECKS = {1: axis_failures, 3: span_failures, 8: monthly_failures}
DIRECT = {8: lambda copy: gap_failures(copy[1][MONTHLY[0]]), 9: lambda copy: rule_failures(copy[0])}


def mutant_failures(found):
    """Check 7: each mutant fails its check on every topic it names, and each list check fails without its entry."""
    out = []
    for n, rel, old, new, topics in MUTANTS:
        with mutant_copy(rel, old, new) as copy:
            if copy is None:
                out.append(f"anchor for check {n} in {rel} not found once")
                continue
            if not topics and not DIRECT[n](copy):
                out.append(f"check {n} passes with {rel}: {old.strip()!r} -> {new.strip()!r}")
            for topic in topics:
                if not CHECKS[n](analysed(run([topic], *copy))):
                    out.append(f"check {n} passes on {topic} with {rel}: {old.strip()!r} -> {new.strip()!r}")
    if not coverage_failures({"sector-correlation": found["sector-correlation"]},
                             {k: v for k, v in NO_GROWTH.items() if k != "sector-correlation"}):
        out.append("check 5 passes with sector-correlation left out of NO_GROWTH")
    r, _ = found["pairs-multi-pair"]
    shifted = {name: [{**ax, "lines": [{**ln, "xy": [[x + 0.5, y] for x, y in ln["xy"]]} if "idealised" in ln["label"]
                                       else ln for ln in ax["lines"]]} for ax in axes] for name, axes in r["figures"].items()}
    if not line_failures(analysed({"pairs-multi-pair": {**r, "figures": shifted}})):
        out.append("check 2 passes with pairs-multi-pair's idealised line off its growth lines' x")
    if not run_failures({"qarp": {"error": "KeyError: 'portfolio'"}}):
        out.append("check 4 passes on a generator that stopped")
    if not import_failures({"qarp": PATH.sub("sys.path.remove(", source("qarp"))}):
        out.append("check 6 passes on qarp with its sys.path line gone")
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", help="comma-separated topics (default: every generator)")
    only = ap.parse_args().topic
    topics = [t for t in generators() if t not in SKIP]
    if only:
        wanted = only.split(",")
        unknown = set(wanted) - set(topics)
        if unknown:
            ap.error(f"not a generator this test runs: {', '.join(sorted(unknown))}")
        topics = [t for t in topics if t in wanted]
    print(f"{len(topics)} generators ({len(SKIP)} skipped: {', '.join(sorted(SKIP))})")
    runs = run(topics)
    found = analysed(runs)
    for n, label, failures in ((1, "AXIS", axis_failures(found)), (2, "LINES", line_failures(found)),
                               (3, "SPANS", span_failures(found)), (4, "RUNS", run_failures(runs) + skip_failures()),
                               (5, "COVERAGE", coverage_failures(found)),
                               (6, "IMPORTS", import_failures({t: source(t) for t in generators()})),
                               (8, "MONTHLY", monthly_failures(found) + gap_failures()), (9, "RULE", rule_failures())):
        for what in failures:
            check(False, f"{n} {label} {what}")
    lines = [(t, name) for t, (_, ls) in found.items() for name, *_, ok in ls if ok is not None]
    print(f"  {len(lines)} growth lines on {len(set(lines))} charts checked")
    if not only:
        check(len(lines) >= MIN_LINES and len(set(lines)) >= MIN_CHARTS,
              f"5 COVERAGE only {len(lines)} growth lines on {len(set(lines))} charts")
        for what in mutant_failures(found):
            check(False, f"7 MUTANTS {what}")
    if FAIL:
        print(f"FAIL: {len(FAIL)} checks failed")
        sys.exit(1)
    print("PASS")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "--child":
        child(sys.argv[2], sys.argv[3], sys.argv[4:])
    else:
        main()
