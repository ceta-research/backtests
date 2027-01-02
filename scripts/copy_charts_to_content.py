"""Copy regenerated chart PNGs into the content repo's blog directories.

WHY THIS EXISTS instead of the shell loop in the bias-fix runbook. That loop
resolves a source by stripping the leading "N_" from the blog's filename:

    bare=$(basename "$blog_png" | sed 's/^[0-9]*_//')
    [ -f "$CHARTS_DIR/$bare" ] && cp ...

Topics disagree about whether charts/ carries the numeric prefix. low-debt
writes 1_china_cumulative_growth.png, so the stripped lookup for
china_cumulative_growth.png misses, and because the guard is `[ -f ] && cp`
the miss is SILENT: nothing is copied, nothing is reported, and the blog keeps
its old chart while the run looks successful.

So: try the exact filename first, then the stripped one, and report every
unmatched blog image loudly.

Set CONTENT_DIR to read another content/_ready (default: the TSCR checkout's).
Dry-run by default. Copy one topic with `<backtest-dir> --apply`; every topic
needs `--apply --all`.
"""
import os
import shutil
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CONTENT = os.environ.get("CONTENT_DIR", "/Users/swas/Desktop/Swas/TSCR/ts-content-creator/content/_ready")

# backtest dir -> content dir. The word order often reverses between the two,
# and a naive suffix match silently reports "no content dir" and skips.
TOPIC_DIRS = {
    "small-cap": "growth-04-small-cap",
    "low-debt": "risk-01-low-debt",
    "value-momentum": "factor-03-value-momentum",
    "price-momentum": "momentum-01-12-month",
    "small-value": "factor-05-small-value",
    "price-to-sales": "value-09-price-to-sales",
    "ev-ebitda": "value-03-ev-ebitda",
    "equity-growth": "balance-05-equity-growth",
    "working-capital": "balance-03-working-capital",
    "price-to-book": "value-05-price-to-book",
    "altman-z": "quality-02-altman-z",
    "oversold-quality": "reversion-03-oversold-quality",
    "ev-ebitda-relative": "timing-02-ev-ebitda-relative",
    "pe-mean-revert": "timing-01-pe-mean-revert",
    "qarp": "factor-02-qarp",
    "analyst-revision": "momentum-05-analyst-revision",
    # NOTE: two content dirs carry this name. reversion-05 is the one whose
    # regions match this backtest. sector-06-pe-compression belongs to sector-pe-compression.
    "pe-compression": "reversion-05-pe-compression",
    "margin-expansion": "quality-08-margin-expansion",
    "52-week-low": "reversion-01-52-week-low",
    "sector-rotation": "reversion-04-sector-rotation",
    "revenue-surprise": "momentum-04-revenue-surprise",
    # Topic slug is sector-01-rotation (see sector-momentum/README.md); the
    # content dir on disk is named sector-07-momentum.
    "sector-momentum": "sector-07-momentum",
    "fcf-growth": "growth-03-fcf-growth",
    "rd-efficiency": "growth-05-rd-efficiency",
    "yield-gap": "reversion-06-yield-gap",
    "volume-confirmed-momentum": "momentum-08-volume-confirmed",
    "52-week-high": "momentum-02-52-week-high",
    "asset-growth": "balance-04-asset-growth",
    "asset-light": "quality-07-asset-light",
    "beat-streaks": "event-07-beat-streaks",
    "capex-efficiency": "cashflow-03-capex-efficiency",
    "cash-conversion": "quality-04-cash-conversion",
    "cyclical-timing": "sector-05-cyclical-timing",
    "dcf-discount": "value-06-dcf-discount",
    "dcf-threshold": "timing-04-dcf-threshold",
    "defensive-quality": "sector-04-defensive",
    "deleveraging": "risk-03-deleveraging",
    "dividend-coverage": "dividend-03-coverage",
    "dividend-growth": "dividend-02-growth",
    "dividend-sustainability": "dividend-07-sustainability",
    "dogs-of-dow": "dividend-06-dogs-of-dow",
    "earnings-consistency": "growth-02-earnings-consistency",
    "earnings-surprise": "momentum-03-earnings-surprise",
    "earnings-yield": "value-08-earnings-yield",
    "etf-concentration": "etf-05-concentration",
    "etf-crowding": "etf-02-crowding",
    "etf-overlap": "etf-01-overlap",
    "etf-rebalancing": "etf-04-rebalancing",
    "etf-underowned": "etf-03-underowned",
    "event-index-recon": ["event-02-index-recon", "index-02-additions", "index-03-removals"],
    "fcf-compounders": "cashflow-04-compounders",
    "fcf-conversion": "cashflow-01-fcf-yield",
    "fcf-yield": "value-04-fcf-yield",
    "garp": "factor-08-garp",
    # One backtest feeds two topics. ncav's README runs graham-net-net/backtest.py.
    "graham-net-net": ["value-02-graham-net-net", "balance-01-ncav"],
    "graham-number": "value-10-graham-number",
    "graham-timing": "timing-03-graham-timing",
    "income-quality": "quality-06-income-quality",
    "industry-leader": "sector-03-industry-leader",
    "interest-coverage": "risk-02-interest-coverage",
    "low-pe": "value-01-classic-pe",
    "low-vol-quality": "factor-06-low-vol-quality",
    "ma-arbitrage": "event-04-ma-arbitrage",
    "magic-formula": "factor-01-magic-formula",
    "market-share": "growth-06-market-share",
    "net-debt-ebitda": "risk-04-net-debt-ebitda",
    "ocf-growth": "cashflow-02-ocf-growth",
    "owner-earnings": "cashflow-05-owner-earnings",
    "pairs-cointegration": "pairs-03-cointegration",
    "pairs-fundamentals": ["pairs-01-fundamentals", "pairs-05-backtest"],
    "pairs-multi-pair": "pairs-06-multi-pair",
    "pairs-screening": "pairs-02-screening",
    "pairs-zscore": "pairs-04-zscore",
    "pead": "event-01-pead",
    "peg-ratio": "value-07-peg-ratio",
    "piotroski": "quality-01-piotroski",
    "post-earnings-dip": "reversion-02-post-earnings-dip",
    "pre-earnings": "event-06-pre-earnings",
    "quality-momentum": "factor-04-quality-momentum",
    "relative-strength": "momentum-07-relative-strength",
    "revenue-accel": "growth-01-revenue-accel",
    "rising-yield": "dividend-05-rising-yield",
    "roe-dupont": "quality-05-roe-dupont",
    "sector-correlation": "sector-02-correlation",
    "sector-pe-compression": "sector-06-pe-compression",
    "sp500-survivorship": "index-01-sp500-survivorship",
    "spinoff": "event-05-spinoff",
    "stock-split": "event-03-stock-split",
    "sustained-roic": "quality-03-roic-sustained",
    "tangible-book": "balance-02-tangible-book",
    "upgrade-cluster": "event-08-upgrade-cluster",
}

# Content dirs whose blog images come from elsewhere.
CONTENT_OWN = {
    "ai-runbooks": "screenshots, not charts",
    "dividend-01-high-yield": "content/_ready/dividend-01-high-yield/generate_charts.py",
}

# Post images that show a chart under another name. Germany never invested, so its post shows the comparison.
# The two index posts' names are older than the charts they show.
IMAGE_SOURCES = {
    ("cashflow-04-compounders", "germany", "1_germany_cumulative_growth.png"): "1_comparison_cagr.png",
    ("growth-06-market-share", "comparison", "comparison_cagr_excess.png"): "comparison_cagr.png",
    ("index-02-additions", "us", "1_us_event_returns.png"): "addition_car_comparison.png",
    ("index-02-additions", "us", "2_us_decade_comparison.png"): "addition_car_by_decade.png",
    ("index-03-removals", "us", "1_us_car_by_decade.png"): "car_by_window.png",
    ("index-03-removals", "us", "2_us_additions_vs_removals.png"): "removal_car_comparison.png",
}

# Regions whose blog is not live; copying into them is harmless but noisy.
SKIP_REGIONS = {("value-05-price-to-book", "brazil")}   # unpublished, SAO data corrupt

# Chart files sometimes name a region differently from the blog directory.
REGION_ALIASES = {"us": ["us", "usmajor", "us_major", "nyse_nasdaq_amex", "amex+nasdaq+nyse"],
                  "hongkong": ["hongkong", "hkse"],
                  "southafrica": ["southafrica", "jse", "jnb"],
                  "korea": ["korea", "ksc"],
                  "uk": ["uk", "lse"],
                  "switzerland": ["switzerland", "six"],
                  "sweden": ["sweden", "sto"],
                  "taiwan": ["taiwan", "tai"],
                  # fcf-growth names its charts by exchange code, not country.
                  "india": ["india", "nse", "bse-nse"],
                  "brazil": ["brazil", "sao"],
                  "germany": ["germany", "xetra"],
                  "canada": ["canada", "tsx"],
                  "japan": ["japan", "jpx"],
                  "china": ["china", "shz-shh", "shh-shz"]}


def blog_images(cdir):
    """Sorted (region, png) pairs for live blogs in a content dir."""
    blogs = f"{CONTENT}/{cdir}/blogs"
    if not os.path.isdir(blogs):
        return []
    images = []
    for region in sorted(os.listdir(blogs)):
        rdir = f"{blogs}/{region}"
        if not os.path.isdir(rdir) or (cdir, region) in SKIP_REGIONS:
            continue
        for png in sorted(os.listdir(rdir)):
            if png.endswith(".png") and os.path.isfile(f"{rdir}/{png}"):
                images.append((region, png))
    return images


def resolve(charts_dir, blog_png, region):
    """Source path for a blog image, trying every naming convention in use.

    Topics disagree three ways: whether charts/ carries the leading "N_",
    whether the region appears in the filename at all (price-to-sales blogs
    are 1_cumulative_growth.png against canada_cumulative_growth.png), and
    what the region is called (altman-z writes usmajor for the us blog).
    Try roe-dupont's {key}_{N}_{key}_<chart>.png form last, then every form
    in charts/<alias>/ for each region alias, where pre-earnings writes.
    """
    name = os.path.basename(blog_png)
    stripped = name.split("_", 1)[1] if name[:1].isdigit() and "_" in name else name
    prefix = name.split("_", 1)[0] + "_" if name[:1].isdigit() and "_" in name else ""

    cands = [name, stripped]
    aliases = REGION_ALIASES.get(region, [region])
    rest = stripped[len(region) + 1:] if stripped.startswith(f"{region}_") else None
    for alias in aliases:
        # region-qualified: canada_cumulative_growth.png, 1_usmajor_annual_returns.png
        cands.append(f"{alias}_{stripped}")
        cands.append(f"{prefix}{alias}_{stripped}")
        # region swapped for the blog's own region token
        if rest is not None:
            cands.append(f"{alias}_{rest}")
            cands.append(f"{prefix}{alias}_{rest}")
    if rest is not None:
        cands += [f"{alias}_{prefix}{alias}_{rest}" for alias in aliases]

    cands = list(dict.fromkeys(cands))
    for folder in [charts_dir] + [os.path.join(charts_dir, alias) for alias in aliases]:
        for cand in cands:
            p = os.path.join(folder, cand)
            if os.path.isfile(p):
                return p, cand
    return None, stripped


def run(apply=False, only=None):
    """Copy charts into the content repo.

    only: optional list of backtest-dir names. Restricts the run to those
    topics, so a single-topic rerun doesn't sweep every other topic's charts
    into the content repo as a side effect.
    """
    copied = missing = unknown_dirs = 0
    misses = []
    items = {k: v for k, v in TOPIC_DIRS.items() if not only or k in only}
    if only:
        unknown = sorted(set(only) - set(TOPIC_DIRS))
        if unknown:
            print(f"  WARNING: not in TOPIC_DIRS, ignored: {unknown}")
    pairs = [(t, c) for t, v in sorted(items.items())
             for c in ([v] if isinstance(v, str) else v)]
    for topic, cdir in pairs:
        charts = f"{ROOT}/{topic}/charts"
        blogs = f"{CONTENT}/{cdir}/blogs"
        if not os.path.isdir(charts):
            n = len(blog_images(cdir))
            print(f"  {topic:<20} NO charts/ dir, {n} blog images not copied")
            missing += n
            continue
        if not os.path.isdir(blogs):
            print(f"  {topic:<20} NO content dir at {cdir}")
            continue
        c = m = 0
        for region, png in blog_images(cdir):
            dest = f"{blogs}/{region}/{png}"
            tried = IMAGE_SOURCES.get((cdir, region, png))
            if tried is None:
                src, tried = resolve(charts, dest, region)
            else:
                src = f"{charts}/{tried}" if os.path.isfile(f"{charts}/{tried}") else None
            if src is None:
                m += 1
                misses.append(f"{cdir}/{region}/{png}  (no {tried} in {topic}/charts)")
                continue
            if apply:
                shutil.copy2(src, dest)
            c += 1
        copied += c
        missing += m
        flag = "" if not m else f"   <-- {m} UNMATCHED"
        print(f"  {topic:<20} {c:>3} images{flag}")

    if not only and os.path.isdir(CONTENT):
        mapped = {cdir for _, cdir in pairs}
        for cdir in sorted(os.listdir(CONTENT)):
            if cdir in mapped or not os.path.isdir(f"{CONTENT}/{cdir}"):
                continue
            if cdir in CONTENT_OWN:
                print(f"  own images: {cdir} ({CONTENT_OWN[cdir]})")
                continue
            n = len(blog_images(cdir))
            if n:
                print(f"  UNKNOWN {cdir}: {n} blog images, no backtest folder in TOPIC_DIRS")
                unknown_dirs += 1

    print(f"\n{copied} images {'copied' if apply else 'would be copied'}, {missing} unmatched")
    if misses:
        print("\nUNMATCHED (blog keeps its old chart, investigate before publishing):")
        for x in misses:
            print(f"  {x}")
    if not apply:
        print("\nDRY RUN, nothing written")
    return missing + unknown_dirs


if __name__ == "__main__":
    only = [a for a in sys.argv[1:] if not a.startswith("-")] or None
    # A bare --apply once overwrote 90 PNGs across 16 unrelated topics (2026-09-30).
    if "--apply" in sys.argv and not only and "--all" not in sys.argv:
        sys.exit("refusing --apply without a topic: pass <backtest-dir> ... or --all")
    if not os.path.isdir(CONTENT):
        sys.exit(f"no content dir at {CONTENT} (set CONTENT_DIR)")
    sys.exit(1 if run(apply="--apply" in sys.argv, only=only) and "--apply" in sys.argv else 0)
