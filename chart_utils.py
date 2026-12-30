"""Shared chart helpers.

The one job here is getting the benchmark right. After the local-benchmark
reruns, each results entry's "spy" field holds whichever index that exchange
was actually measured against, which for non-US markets is the local index.
Chart code that hardcodes "S&P 500" therefore mislabels the line, and chart
code that pulls the series from a hardcoded US key plots the wrong data
entirely.

Use `benchmark_label(data, key)` for the legend and `benchmark_cumulative(
data, key)` for the series, both keyed on the exchange being charted.
"""
import math
import os
import re
import sys
import textwrap

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from data_utils import LOCAL_INDEX_BENCHMARKS, LOCAL_INDEX_NAMES, LOCAL_CURRENCY, PREVIOUSLY_SPY, get_local_benchmark

# Results files key exchanges inconsistently across topics. Normalise to the
# exchange codes used by LOCAL_INDEX_BENCHMARKS so a benchmark name can be
# recovered even when the results predate the benchmark_name field.
RESULT_KEY_TO_EXCHANGE = {
    # Lowercase region slugs: some generators pass the blog's directory slug
    # ("india", "uk") rather than an exchange code. Resolve those too, so a
    # money axis does not silently fall back to unlabelled.
    "us": "NYSE", "usa": "NYSE", "canada": "TSX", "uk": "LSE", "britain": "LSE",
    "germany": "XETRA", "india": "NSE", "japan": "JPX", "hongkong": "HKSE",
    "hong_kong": "HKSE", "china": "SHH", "korea": "KSC", "taiwan": "TAI",
    "sweden": "STO", "switzerland": "SIX", "thailand": "SET", "brazil": "SAO",
    "southafrica": "JNB", "south_africa": "JNB", "australia": "ASX",
    "norway": "OSL", "italy": "MIL", "malaysia": "KLS", "indonesia": "JKT",
    "singapore": "SGX", "netherlands": "AMS", "france": "PAR", "spain": "BME",
    "israel": "TLV", "poland": "WSE", "saudi": "SAU", "saudiarabia": "SAU",
    "shenzhen": "SHZ", "shanghai": "SHH", "unitedstates": "NYSE",

    "US_MAJOR": "NYSE", "NYSE_NASDAQ_AMEX": "NYSE", "US": "NYSE",
    "NYSE_NASDAQ": "NYSE", "NYSE": "NYSE", "NASDAQ": "NASDAQ", "AMEX": "AMEX",
    "Canada": "TSX", "TSX": "TSX",
    "UK": "LSE", "LSE": "LSE",
    "Germany": "XETRA", "XETRA": "XETRA",
    "India": "NSE", "NSE": "NSE", "BSE": "BSE", "BSE_NSE": "NSE",
    "Japan": "JPX", "JPX": "JPX",
    "HKSE": "HKSE", "HongKong": "HKSE", "Hong Kong": "HKSE",
    "China": "SHH", "SHH": "SHH", "SHZ": "SHZ", "SHZ_SHH": "SHH",
    "Korea": "KSC", "KSC": "KSC",
    "Taiwan": "TAI", "TAI": "TAI", "TWO": "TWO",
    "Switzerland": "SIX", "SIX": "SIX",
    "Sweden": "STO", "STO": "STO",
    "Norway": "OSL", "OSL": "OSL",
    "Thailand": "SET", "SET": "SET",
    "Australia": "ASX", "ASX": "ASX",
    "Brazil": "SAO", "SAO": "SAO",
    "JSE": "JNB", "JNB": "JNB",
    # Multi-exchange keys. Without these the lookup misses and the label
    # silently falls back to "S&P 500" with no error, so the chart stays
    # wrong while looking fixed. TAI_TWO alone appears in 24 topics.
    "Singapore": "SES", "SES": "SES", "SGX": "SES",
    "TAI_TWO": "TAI", "TAI+TWO": "TAI",
    "SHH_SHZ": "SHH", "SHH+SHZ": "SHH",
    "TSX+TSXV": "TSX",
    "AMEX+NASDAQ+NYSE": "NYSE",
}


def exchange_code(key):
    """Resolve result keys, including country names and domicile variants, to exchange codes."""
    key = str(key).strip().removesuffix("_dom")
    if key in RESULT_KEY_TO_EXCHANGE:
        return RESULT_KEY_TO_EXCHANGE[key]
    slug = re.sub(r"[ _-]", "", key.lower())
    return RESULT_KEY_TO_EXCHANGE.get(key.upper(), RESULT_KEY_TO_EXCHANGE.get(slug, key.upper()))


def _clean_benchmark_name(name):
    """Turn whatever the backtest recorded into something fit for a legend.

    Topics record this field three different ways: a friendly name
    ("FTSE 100"), a raw symbol ("^TWII"), or both ("FTSE 100 (^FTSE)").
    Printed verbatim the last two give legends like "^TWII (4.1% CAGR)" and
    "FTSE 100 (^FTSE) (7.8% CAGR)".
    """
    name = name.strip()
    if name in LOCAL_INDEX_NAMES:              # a raw symbol like ^TWII
        return LOCAL_INDEX_NAMES[name]
    if name.endswith(")") and " (" in name:    # "FTSE 100 (^FTSE)"
        head, _, tail = name.rpartition(" (")
        if tail[:-1].startswith("^") or tail[:-1] in LOCAL_INDEX_NAMES:
            return head
    return name


def _benchmark_names(entry):
    """The benchmark names a results entry records, in the order a legend prefers them."""
    entry = entry or {}
    bench = entry.get("benchmark")
    if isinstance(bench, dict):
        bench = [bench.get("name"), bench.get("symbol")]
    else:
        bench = [bench]
    names = [entry.get("benchmark_name"), *bench]
    return [n.strip() for n in names if isinstance(n, str) and n.strip()]


def benchmark_label(data, exchange_key, default="S&P 500"):
    """Human name of the benchmark an exchange was measured against.

    Prefers benchmark_name, then benchmark as a string or a dict's name
    or symbol. Falls back to the exchange's local index, then to `default`.
    """
    ex = exchange_code(exchange_key)
    if ex in PREVIOUSLY_SPY and is_usd_benchmark_proxy(data, exchange_key):
        return LOCAL_INDEX_NAMES["SPY"]
    names = _benchmark_names((data or {}).get(exchange_key))
    if names:
        return _clean_benchmark_name(names[0])
    symbol = LOCAL_INDEX_BENCHMARKS.get(ex)
    if symbol:
        return LOCAL_INDEX_NAMES.get(symbol, symbol)
    return default


def coverage_label(data, exchange_key, count="total"):
    """Return the exchanges and the first and last years with counted events."""
    years = [row["year"] for row in data["yearly_stats"] if row[count]]
    return f"{exchange_key.replace('_', '+')}, {min(years)}–{max(years)}"


PERIODS_PER_YEAR = {"monthly": 12, "quarterly": 4, "semi-annual": 2, "annual": 1}


DATE = re.compile(r"\d{4}-\d{2}-\d{2}")


def _number(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def _fractional_year(date):
    """A YYYY-MM-DD date as a fractional year by its month: 2025-07-01 is 2025.5."""
    return int(date[:4]) + (int(date[5:7]) - 1) / 12


def _priced_periods(entry):
    """(start, end) in fractional years of each period_data row that annual_returns counts: a dict whose
    portfolio_return is set, whose spy_return is set or absent, and whose two dates read as YYYY-MM-DD."""
    for p in entry.get("period_data") or []:
        if not isinstance(p, dict) or p.get("portfolio_return") is None or p.get("spy_return", 0) is None:
            continue
        dates = [p.get("rebalance_date"), p.get("exit_date")]
        if all(isinstance(d, str) and DATE.match(d) and 1 <= int(d[5:7]) <= 12 for d in dates):
            yield _fractional_year(dates[0]), _fractional_year(dates[1])


def periods_per_year(entry):
    """An entry's periods a year: from its frequency, else (no frequency field) from n_periods / years; None
    unless that gives 1, 2, 4 or 12."""
    if entry.get("frequency") is not None:
        return PERIODS_PER_YEAR.get(entry["frequency"])
    n, years = entry.get("n_periods"), entry.get("years")
    if not (_number(n) and _number(years) and n > 0 and years > 0):
        return None
    ppy = round(n / years)
    return ppy if ppy in PERIODS_PER_YEAR.values() else None


def last_period_end(entry):
    """Where an entry's last annual_returns year ends when it holds less than a year, else None.

    The latest exit of its dated periods that start that year, else its period count: k periods of a year of ppy
    end at year + k / ppy, for metrics.compute_annual_returns' floor (at least half a year) up to a whole year.
    k is what total_rebalances leaves after whole years, as each grid starts a year, else n_periods less the
    earlier rows' periods, which a short first year or a dropped period throws off.
    None for an entry with a partial_year, whose short year is that partial point.
    """
    annual = entry.get("annual_returns") or []
    if not annual or entry.get("partial_year") or not isinstance(annual[-1], dict):
        return None
    year = annual[-1].get("year")
    if not isinstance(year, int) or isinstance(year, bool):
        return None
    ends = [end for start, end in _priced_periods(entry) if int(start) == year]
    if ends:
        end = max(ends)
    else:
        ppy, n, total = periods_per_year(entry), entry.get("n_periods"), entry.get("total_rebalances")
        if not ppy:
            return None
        if _number(total) and total == int(total) and total > 0:
            k = (int(total) - 1) % ppy + 1
        elif _number(n) and n == int(n):
            k = n - ppy * (len(annual) - 1)
        else:
            return None
        if not max(1, ppy // 2) <= k < ppy:
            return None
        end = year + k / ppy
    return end if end < year + 1 else None


def _end_short_year(xs, entry, last_year):
    """xs with its last point moved to last_period_end(entry), when the entry's last year is last_year."""
    end = last_period_end(entry) if entry else None
    if end is not None and entry["annual_returns"][-1]["year"] == last_year:
        xs[-1] = end
    return xs


def growth_x(entry):
    """x of the start value, then of each annual_returns year's end, in fractional years.

    A year ends at its last period's exit date: a 2025 of three quarters at 2025.75, not 2026. An entry with no
    period_data puts each year's end at year + 1, its short last year's at last_period_end.
    """
    span = {}  # year -> [first period's start, last period's end], in any row order
    for start, end in _priced_periods(entry):
        s = span.setdefault(int(start), [start, end])
        s[0], s[1] = min(s[0], start), max(s[1], end)
    years = [ar["year"] for ar in entry["annual_returns"]]
    xs = [span.get(years[0], [years[0]])[0]] + [span.get(y, [y, y + 1])[1] for y in years]
    return _end_short_year(xs, entry, years[-1])


def period_end_years(years, entry=None):
    """The growth axis for periods that start in `years`: the first start year, then each period's end. Given the
    entry the years come from, a short last year ends at last_period_end(entry)."""
    return _end_short_year([years[0]] + [y + 1 for y in years], entry, years[-1])


def benchmark_cumulative(data, exchange_key, initial=10000):
    """Cumulative growth of THAT exchange's own benchmark series.

    Returns (years, values) on period_end_years' axis. Empty lists if the exchange has no annual returns.
    """
    entry = (data or {}).get(exchange_key) or {}
    annual = entry.get("annual_returns") or []
    if not annual:
        return [], []
    return period_end_years([ar["year"] for ar in annual], entry), _compound(annual, "spy", initial)


def _compound(rows, field, initial):
    """[initial, then initial compounded through each row's field (percent)]."""
    values = [initial]
    for r in rows:
        values.append(values[-1] * (1 + r.get(field, 0) / 100))
    return values


def benchmark_cagr(data, exchange_key):
    """Benchmark CAGR for an exchange, or None."""
    return (((data or {}).get(exchange_key) or {}).get("spy") or {}).get("cagr")


# ---------------------------------------------------------------------------
# Run-window results (METHODOLOGY.md, "Run Window"); a file without end_date charts as before.
# ---------------------------------------------------------------------------

def window_end(entry):
    """The close a run-window leg's last exit used (priced_to, else end_date), or None on a typed-year file."""
    if not entry.get("end_date"):
        return None
    return entry.get("priced_to") or entry["end_date"]


def window_text(entry, bars=False):
    """A leg's window for titles and footers, read from its results.

    '2000 to 2026-11-06' on a run-window file. A typed-year file gives its
    window_label ('2000-2025'), or with bars=True its bars' years ('2000-2024').
    """
    annual = entry.get("annual_returns") or []
    end = window_end(entry)
    if end:
        return f"{(entry.get('measured_start') or '')[:4]} to {end}"
    if bars and annual:
        return f"{annual[0]['year']}-{annual[-1]['year']}"
    label = (entry.get("window_label") or "").split(" (")[0]
    return label or (f"{annual[0]['year']}-{annual[-1]['year'] + 1}" if annual else "")


def windows_text(data, keys):
    """window_text over several legs, joined when they differ."""
    return " / ".join(sorted({window_text(data[k]) for k in keys}))


def leg_window(entry, bars=False):
    """', <window>' for a run-window leg's titles; '' for a typed-year file, whose titles stay as they were."""
    return f", {window_text(entry, bars=bars)}" if window_end(entry) else ""


def run_window(results, keys):
    """' (<window>)' for a comparison title when one of these legs is on the run window, else ''."""
    return f" ({windows_text(results, keys)})" if any(window_end(results[k]) for k in keys) else ""


def growth_series(entry, field="portfolio", initial=10000):
    """(xs, values): `initial` compounded through annual_returns[field] (percent), then partial_year's.

    The axis is period_end_years', then the partial year at its year plus its year_fraction.
    """
    annual = entry.get("annual_returns") or []
    py = entry.get("partial_year")
    if not annual and not py:
        return [], []
    xs = period_end_years([ar["year"] for ar in annual], entry) if annual else [py["year"]]
    if py:
        xs.append(py["year"] + py["year_fraction"])
    return xs, _compound(annual + ([py] if py else []), field, initial)


def annual_bars(entry, field="portfolio"):
    """(labels, values) for a year-by-year chart: annual_returns, then partial_year as '<year> (partial)'."""
    annual = entry.get("annual_returns") or []
    labels, values = [ar["year"] for ar in annual], [ar[field] for ar in annual]
    py = entry.get("partial_year")
    if py:
        labels.append(f"{py['year']} (partial)")
        values.append(py[field])
    return labels, values


def hatch_partial(groups, entry):
    """Hatch each bar group's last bar, annual_bars' partial year, when entry has one."""
    if entry.get("partial_year"):
        for g in groups:
            g[-1].set_hatch("//")
            g[-1].set_edgecolor("#2c3e50")


def partial_note(entry):
    """A footer sentence on the partial year's dates, or '' when there is none."""
    py = entry.get("partial_year")
    if not py:
        return ""
    return (f"{py['year']} (partial): {py['start']} to {py['end']}, "
            f"{py['year_fraction'] * 100:.0f}% of a year.")


# ---------------------------------------------------------------------------
# S&P 500 (USD) standing in for a missing local index.
#
# Exchanges with no local index (JNB, JKT, KLS, SAU, ...) ran against
# SPY, and so did some stale runs on exchanges that do have one. That line is
# in USD while the strategy line is local, so money() would print "ZAR 66K" for
# a US$66K value. Use benchmark_money() / benchmark_legend() for the benchmark.
# ---------------------------------------------------------------------------

_US_RESULT_KEYS = ("US_MAJOR", "NYSE_NASDAQ_AMEX", "NYSE_NASDAQ", "US", "us", "AMEX+NASDAQ+NYSE", "NYSE")


def _benchmark_series(entry):
    """{year: benchmark return in percent} from an entry's annual_returns."""
    series = {}
    for ar in (entry or {}).get("annual_returns") or []:
        if not isinstance(ar, dict):
            continue
        v = ar.get("spy", ar.get("benchmark"))
        try:
            year = int(ar.get("year"))
        except (TypeError, ValueError):
            continue
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            series[year] = float(v)
    if series and max(abs(v) for v in series.values()) < 1.5:  # fractions
        series = {y: v * 100 for y, v in series.items()}
    return series


def _series_matches_us(data, exchange_key, tol=0.02, min_years=5):
    """True/False if the entry's benchmark series is/isn't the US entry's, else None.

    Year-aligned and scale-aware (as scripts/check_rerun_vintage.py): windows
    differ across entries, and some topics store fractions. Only the first and
    last shared years may differ (partial periods: net-debt-ebitda's 2025 is
    15.34 on every non-US entry vs 15.47 on the US one); a local index misses
    nearly every year.
    """
    series = _benchmark_series((data or {}).get(exchange_key))
    if not series:
        return None
    verdict = None
    for us_key in _US_RESULT_KEYS:
        if us_key == exchange_key:
            continue
        us = _benchmark_series((data or {}).get(us_key))
        shared = sorted(set(series) & set(us))
        if len(shared) < min_years:
            continue
        misses = {y for y in shared if abs(series[y] - us[y]) > tol}
        if (misses <= {shared[0], shared[-1]}
                and len(shared) - len(misses) >= min_years):
            return True
        verdict = False
    return verdict


def _recorded_benchmark_is_spy(entry):
    """True if the recorded benchmark is SPY/S&P 500, False if it names another, None if none."""
    names = [(entry or {}).get("benchmark_symbol"), *_benchmark_names(entry)]
    names = [n for n in names if isinstance(n, str) and n.strip()]
    if not names:
        return None
    return any(_clean_benchmark_name(n).upper() in ("SPY", "^GSPC", "S&P 500", "S&P 500, USD", "S&P 500 (USD)")
               for n in names)


def _has_local_index(exchange_key):
    """Use the backtest's fallback for unknown exchanges and mixed markets."""
    parts = exchange_code(exchange_key).replace("+", "_").split("_")
    symbol, _ = get_local_benchmark([exchange_code(p) for p in parts])
    return symbol != "SPY" or currency_code(exchange_key) == "USD"


def is_usd_benchmark_proxy(data, exchange_key):
    """True when a non-USD exchange's benchmark line is the S&P 500 (so in USD).

    Evidence order: (a) a recorded SPY/S&P 500 benchmark; (b) the series test
    against the US entry in `data`: a match beats a recorded local name (those
    were hand-stamped over SPY series), a mismatch counts only where a local
    index exists or was recorded; (c) no local index for the key. A recorded
    local name with no per-year series to test means False.
    """
    code = currency_code(exchange_key)
    if code is None or code == "USD":
        return False
    entry = (data or {}).get(exchange_key) or {}
    recorded = _recorded_benchmark_is_spy(entry)
    # Before the switch even a summary without yearly returns could only
    # represent SPY. Local runs now identify their benchmark explicitly.
    if recorded or (recorded is None and entry and exchange_code(exchange_key) in PREVIOUSLY_SPY):
        return True
    matched = _series_matches_us(data, exchange_key)
    if matched is True:
        return True
    # A mismatch can be a different US-file vintage; it rules out a proxy only
    # where a local index exists or was recorded.
    if matched is False and (recorded is False or _has_local_index(exchange_key)):
        return False
    if recorded is False:
        return False
    return not _has_local_index(exchange_key)


def benchmark_currency_footer(data, exchange_key):
    """Currency disclosure for a leg that may have used a USD proxy in an earlier run."""
    code = currency_code(exchange_key)
    if not code:
        return exchange_key
    if is_usd_benchmark_proxy(data, exchange_key):
        return f"{exchange_key} (returns in {code}, benchmark in USD)"
    return f"{exchange_key} (returns and benchmark in {code})"


def benchmark_money(value, data, exchange_key, suffix="", decimals=0, prefix=None):
    """Benchmark end label: 'US$66K' for an S&P 500 proxy, else in `prefix` or the exchange's currency."""
    if is_usd_benchmark_proxy(data, exchange_key):
        prefix = "US$"
    return money(value, exchange_key, decimals=decimals, suffix=suffix, prefix=prefix)


def benchmark_legend(data, exchange_key, name=None):
    """Benchmark legend name: 'S&P 500, USD' for an S&P 500 proxy, else `name` or benchmark_label()."""
    if is_usd_benchmark_proxy(data, exchange_key):
        # not benchmark_label(): it guesses the local index ("OMX Stockholm 30")
        # for SPY runs on exchanges that have one
        return "S&P 500, USD"
    return benchmark_label(data, exchange_key) if name is None else name


# ---------------------------------------------------------------------------
# Currency on money-denominated axes.
#
# Backtest returns are in the exchange's LOCAL currency, so a cumulative-growth
# chart's axis, ticks and end annotations must be too. Hardcoding "$" produced
# charts reading "Growth of $10,000 ... $149K" over an INR series whose own
# footer said "returns in INR" — the plotted data was right, but a reader taking
# the unit literally overstates the implied wealth by the FX rate (87x for INR,
# 147x for JPY, 1380x for KRW).
#
# Percentage charts (annual returns, CAGR bars, drawdown) are currency-free and
# need none of this.
# ---------------------------------------------------------------------------

# ISO code -> display prefix. Symbols only where they are unambiguous to a
# global reader; otherwise the ISO code plus a space, which is always readable.
# "$" alone is reserved for USD.
CURRENCY_PREFIX = {
    "USD": "$",
    "INR": "Rs",
    "BRL": "R$",
    "CAD": "C$",
    "AUD": "A$",
    "SGD": "S$",
    "EUR": "EUR ",
    "GBP": "GBP ",
    "JPY": "JPY ",
    "SEK": "SEK ",
    "CHF": "CHF ",
    "HKD": "HKD ",
    "KRW": "KRW ",
    "TWD": "TWD ",
    "THB": "THB ",
    "ZAR": "ZAR ",
    "CNY": "CNY ",
    "NOK": "NOK ",
    "MYR": "MYR ",
    "IDR": "IDR ",
    "ILS": "ILS ",
    "PLN": "PLN ",
    "SAR": "SAR ",
}

_warned_currency = set()


def currency_code(exchange_key):
    """ISO currency code for a results key, or None if it cannot be resolved.

    Handles the key shapes results files actually use: plain codes ("STO"),
    composites ("SHZ_SHH", "TAI+TWO", "NYSE_NASDAQ_AMEX"), the domicile
    variants ("LSE_dom") and country names ("India").
    """
    if not exchange_key:
        return None
    parts = exchange_code(exchange_key).replace("+", "_").split("_")
    codes = {LOCAL_CURRENCY.get(exchange_code(p)) for p in parts} - {None}
    return codes.pop() if len(codes) == 1 else None


def currency_prefix(exchange_key):
    """Display prefix for money on `exchange_key`'s charts.

    Returns "" for an unresolved key rather than defaulting to "$". An
    unlabelled number is merely uninformative; a wrongly-labelled one asserts
    something false, which is the bug this exists to kill. Unresolved keys warn
    once so they get added to LOCAL_CURRENCY rather than silently degrading.
    """
    code = currency_code(exchange_key)
    if code is None:
        if exchange_key not in _warned_currency:
            _warned_currency.add(exchange_key)
            print(
                f"  chart_utils: no currency for {exchange_key!r}; money axis "
                f"will be unlabelled. Add it to data_utils.LOCAL_CURRENCY."
            )
        return ""
    return CURRENCY_PREFIX.get(code, code + " ")


def money(value, exchange_key, decimals=0, suffix="", prefix=None):
    """Format `value` as money in `exchange_key`'s currency, or with `prefix`."""
    return f"{currency_prefix(exchange_key) if prefix is None else prefix}{value:,.{decimals}f}{suffix}"


def money_formatter(exchange_key, decimals=0):
    """A matplotlib tick formatter for a money axis in the local currency.

    Usage: ax.yaxis.set_major_formatter(money_formatter(ex_key))
    """
    import matplotlib.ticker as _mticker

    prefix = currency_prefix(exchange_key)
    return _mticker.FuncFormatter(
        lambda x, p: f"{prefix}{x:,.{decimals}f}"
    )


def money_axis_label(exchange_key, base="Portfolio Value"):
    """Y-axis label carrying the currency, e.g. 'Portfolio Value (Rs)'."""
    code = currency_code(exchange_key)
    if code is None:
        return base
    return f"{base} ({CURRENCY_PREFIX.get(code, code).strip()})"


_MONEY_TITLE = re.compile(r"\$(\d[\d,]*)")


def localize_money_title(title, exchange_key):
    """Swap a '$10,000' style figure in a chart title into the local currency.

    Titles are usually literal strings passed in from the call sites
    ("Growth of $10,000: Strategy India vs Sensex"), so rewriting them here
    keeps the fix to one place per generator instead of one per chart.
    """
    if not title or "$" not in title:
        return title
    prefix = currency_prefix(exchange_key)
    if prefix == "$":
        return title
    return _MONEY_TITLE.sub(lambda m: f"{prefix}{m.group(1)}", title)


# ---------------------------------------------------------------------------
# Comparison charts: each market against its own index or the S&P 500 in USD.
# ---------------------------------------------------------------------------

TIE_BAND = 0.2  # excess CAGR points, either way, that count as a tie

OWN_INDEX_STYLE = {  # verdict -> (colour, hatch, legend label)
    "ahead": ("#27ae60", None, "Beat its own index"),
    "not_called": ("#a9cce3", None, "Ahead, within the 1.3%-3.5% dividend range: not called"),
    "dividend": ("#f0b429", None, "Ahead by less than the dividends its index leaves out"),
    "div_tie": ("#d5d8dc", None, "Ahead as measured, a tie after its index's missing dividends"),
    "tie": ("#d5d8dc", None, f"Within {TIE_BAND} pts of its own index (tie)"),
    "behind": ("#c0392b", None, "Trailed its own index"),
    "no_index": ("#9e9e9e", "//", "No local index in the data: not ranked"),
    "thin": ("#9e9e9e", "..", "Too thin to test: not ranked"),
}
RANKED_VERDICTS = ("ahead", "not_called", "dividend", "div_tie", "tie", "behind")

SP500_STYLE = {
    "ahead": (*OWN_INDEX_STYLE["ahead"][:2], "Ahead of the S&P 500 in USD"),
    "tie": (*OWN_INDEX_STYLE["tie"][:2], f"Within {TIE_BAND} pts of the S&P 500 (tie)"),
    "behind": (*OWN_INDEX_STYLE["behind"][:2], "Trailed the S&P 500 in USD"),
    "cross_currency": (*OWN_INDEX_STYLE["no_index"][:2], "Local return vs S&P 500 in USD: not ranked"),
    "thin": OWN_INDEX_STYLE["thin"],
}
SP500_NOTE = "Only USD returns can be ranked against the S&P 500 in USD. A cross-currency gap is unranked."


def has_cagrs(entry):
    """Both the strategy and benchmark have a measured CAGR."""
    return all((entry.get(series) or {}).get("cagr") is not None for series in ("portfolio", "spy"))


def cagr_keys(data):
    """Complete comparison rows in descending strategy CAGR order."""
    return sorted((k for k, v in data.items() if "error" not in v and has_cagrs(v)),
                  key=lambda k: data[k]["portfolio"]["cagr"], reverse=True)


def leg_excess(entry):
    """Excess CAGR over the leg's own benchmark, as the results file records it."""
    for v in (entry.get("excess_cagr"), (entry.get("comparison") or {}).get("excess_cagr")):
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            return v
    return round(entry["portfolio"]["cagr"] - entry["spy"]["cagr"], 2)


def leg_invested(entry):
    """(invested, total) periods, or None if the file doesn't record them."""
    invested = entry.get("invested_periods")
    total = entry.get("total_rebalances") or entry.get("n_periods")
    if invested is None or not total:
        return None
    return invested, total


def leg_is_too_thin(counts):
    """Invested in fewer than half its rebalance periods (METHODOLOGY)."""
    return counts is not None and counts[0] < counts[1] / 2


def tie_verdict(excess):
    """'ahead', 'tie' or 'behind' for an excess in CAGR points, as its 2dp label prints it."""
    if abs(round(excess, 2)) < TIE_BAND:
        return "tie"
    return "behind" if excess < 0 else "ahead"


def sp500_verdict(excess, invested=None):
    """Verdict against the S&P 500 in USD, in CAGR points."""
    return "thin" if leg_is_too_thin(invested) else tie_verdict(excess)


def sp500_cagr(data):
    """The S&P 500's CAGR: the US leg's benchmark, whatever index the other legs ran against."""
    for key in _US_RESULT_KEYS:
        cagr = benchmark_cagr(data, key)
        if cagr is not None:
            return cagr
    raise ValueError("no US leg to read the S&P 500 from")


def _on_sp500(data, key, spy):
    """Whether the leg ran against the S&P 500: told by its recorded benchmark, then its benchmark series, then an
    equal CAGR when it records neither."""
    entry = data[key]
    recorded = _recorded_benchmark_is_spy(entry)
    on_spy = recorded or _series_matches_us(data, key)
    if on_spy is None:
        on_spy = recorded is None and entry["spy"]["cagr"] == spy
    return on_spy


def _spy_mismatch(data, key, spy):
    """A leg on the S&P 500 whose recorded S&P 500 CAGR isn't the US leg's, so its excess isn't against `spy`."""
    return _on_sp500(data, key, spy) and round(data[key]["spy"]["cagr"], 2) != round(spy, 2)


def sp500_keys(data):
    """cagr_keys less the legs a ranking against the US leg's S&P 500 leaves out: truncated ones and those on a
    different S&P 500 CAGR. None without a US leg to read the S&P 500 from."""
    try:
        spy = sp500_cagr(data)
    except ValueError:
        return []
    return [k for k in cagr_keys(data) if not data[k].get("window_truncated") and not _spy_mismatch(data, k, spy)]


def sp500_excess(data, key, spy):
    """Excess CAGR over the S&P 500 (`spy`): the recorded excess when the leg ran against it, else measured here."""
    if _on_sp500(data, key, spy):
        return leg_excess(data[key])
    return round(data[key]["portfolio"]["cagr"] - spy, 2)


def unranked_benchmark(data, key):
    """A missing index or an actual SPY stand-in rules out a local benchmark verdict.

    Unlike a money label, a ranking needs positive evidence of an index.
    A new exchange may have neither a currency nor an index in the registry yet.
    """
    if not _has_local_index(key):
        return True
    if currency_code(key) is None:
        return bool(_recorded_benchmark_is_spy(data.get(key)) or _series_matches_us(data, key))
    return is_usd_benchmark_proxy(data, key)


def own_index_verdict(data, key, not_clear_win=(), dividend_ties=(), not_called=(),
                      excess=None, invested=None):
    """One leg's OWN_INDEX_STYLE key; the three sets carry the post's dividend calls. `excess` (CAGR points)
    and `invested` ((invested, total)) stand in for the file's where its shape differs."""
    entry = data[key]
    if unranked_benchmark(data, key):
        return "no_index"
    if leg_is_too_thin(leg_invested(entry) if invested is None else invested):
        return "thin"
    verdict = tie_verdict(leg_excess(entry) if excess is None else excess)
    if verdict != "ahead":
        return verdict
    if key in dividend_ties:
        return "div_tie"
    if key in not_called:
        return "not_called"
    return "dividend" if key in not_clear_win else "ahead"


def portfolio_verdict(data, key, name, excess_key):
    """Return the own-index verdict for one portfolio of a multi-portfolio entry."""
    entry = data[key]
    portfolios = entry["portfolios"]
    leg = {"portfolio": portfolios[name], "spy": portfolios["sp500"],
           "excess_cagr": entry.get(excess_key)}
    cash = (entry.get("cash_periods") or {}).get(name)
    total = len(entry.get("annual_returns") or [])
    invested = None if cash is None else (total - cash, total)
    return own_index_verdict(data, key, excess=leg_excess(leg), invested=invested)


MARKET_NAMES = {  # results key -> (market, exchange label) for comparison charts
    "NYSE_NASDAQ_AMEX": ("US", "NYSE+NASDAQ+AMEX"), "US_MAJOR": ("US", "NYSE+NASDAQ+AMEX"),
    "NYSE_NASDAQ": ("US", "NYSE+NASDAQ"), "BSE_NSE": ("India", "BSE+NSE"),
    "SHH": ("China", "SHH"), "NSE": ("India", "NSE"),
    "XETRA": ("Germany", "XETRA"), "STO": ("Sweden", "STO"), "TSX": ("Canada", "TSX"),
    "SHZ_SHH": ("China", "SHZ+SHH"), "SHH_SHZ": ("China", "SHH+SHZ"), "HKSE": ("Hong Kong", "HKSE"),
    "JPX": ("Japan", "JPX"), "LSE": ("UK", "LSE"), "KSC": ("Korea", "KSC"),
    "SIX": ("Switzerland", "SIX"), "TAI": ("Taiwan", "TAI"), "TAI_TWO": ("Taiwan", "TAI+TWO"),
    "SET": ("Thailand", "SET"), "JNB": ("South Africa", "JNB"), "SES": ("Singapore", "SES"),
    "KLS": ("Malaysia", "KLS"), "OSL": ("Norway", "OSL"), "MIL": ("Italy", "MIL"),
    "JKT": ("Indonesia", "JKT"), "SAU": ("Saudi Arabia", "SAU"), "WSE": ("Poland", "WSE"),
    "SAO": ("Brazil", "SAO"),
    "SHZ": ("Shenzhen", "SHZ"), "PAR": ("France", "PAR"), "TLV": ("Israel", "TLV"),
    "AMS": ("Netherlands", "AMS"), "BME": ("Spain", "BME"), "ASX": ("Australia", "ASX"),
    "BSE": ("India", "BSE"), "SGX": ("Singapore", "SGX"),
}


def market_name(key, short=False):
    """'UK (LSE)', or 'UK' with short=True."""
    market, exchange = MARKET_NAMES.get(key, (key, None))
    return market if short or not exchange else f"{market} ({exchange})"


def _join_names(names):
    return ", ".join([*names[:-2], " and ".join(names[-2:])])


def unranked_note(keys):
    """Name the markets whose local returns can't be ranked against SPY."""
    codes = list(dict.fromkeys(exchange_code(k) for k in keys))
    both_indian_exchanges = {"NSE", "BSE"}.issubset(codes)
    names = [market_name(code, short=not (both_indian_exchanges and code in ("NSE", "BSE"))) for code in codes]
    if not names:
        return ""
    return textwrap.fill(f"Not ranked against the S&P 500 in USD: {_join_names(names)}. "
                         "Returns are in local currency.", 120)


def proxy_keys(data):
    """Unranked legs, including those omitted from a chart for another reason."""
    return [k for k, v in data.items() if isinstance(v, dict) and "error" not in v and unranked_benchmark(data, k)]


def comparable_markets(data, excluded=()):
    """Omit cross-currency gaps and name them separately from any existing exclusions."""
    proxies = [k for k in proxy_keys(data) if k not in excluded]
    markets = {k: v for k, v in data.items()
               if isinstance(v, dict) and "error" not in v and k not in excluded and k not in proxies}
    return markets, unranked_note(proxies)


def own_index_cagr_lines(keys, verdicts, *, basis="Each market in its own currency against its own index."):
    """CAGR footer with the local-currency basis and any named dividend calls."""
    lines = [basis]
    for verdict, explanation in (
        ("dividend", "by less than the dividends that price indices leave out"),
        ("div_tie", "by less than the dividends that price indices leave out (a tie after dividends)"),
        ("not_called", "within the 1.3%-3.5% range of dividends that price indices leave out, not called either way"),
    ):
        names = [market_name(k, short=True) for k, v in zip(keys, verdicts) if v == verdict]
        if names:
            verb = "leads" if len(names) == 1 else "lead"
            lines.append(f"{_join_names(names)} {verb} {explanation}.")
    if len(lines) == 1:
        lines[0] += " Price indices leave out dividends."
    return lines


def usd_clearance_line(usd_cagrs, market_labels, beats):
    """Name the markets that clear the USD benchmark, in descending USD CAGR order."""
    ranked = sorted(((cagr, label.split(" (")[0]) for cagr, label, beat
                     in zip(usd_cagrs, market_labels, beats) if beat), reverse=True)
    if not ranked:
        return "In USD, none clears it."
    names = [name for _, name in ranked]
    return f"In USD, {_join_names(names)} {'clears' if len(names) == 1 else 'clear'} it."


def usd_proxy_note(names):
    return f"; {_join_names(names)} against the S&P 500 in USD" if names else ""


def not_ranked_lines(data, keys, verdicts, *, include_thin_proxies=False):
    """Footnote lines naming the unranked legs and why."""
    stand_ins, thin, stale = [], [], []
    for key, verdict in zip(keys, verdicts):
        if verdict == "no_index":
            if _has_local_index(key):
                stale.append(key)
            else:
                stand_ins.append(market_name(exchange_code(key), short=True))
        if verdict == "thin" or (include_thin_proxies and verdict == "no_index"
                                 and leg_is_too_thin(leg_invested(data[key]))):
            name = market_name(key, short=True)
            counts = leg_invested(data[key])
            thin.append(f"{name} ({counts[0]} of {counts[1]})" if counts else name)
    lines = []
    if stand_ins:
        lines.append(f"Not ranked: {_join_names(stand_ins)} {'has' if len(stand_ins) == 1 else 'have'} "
                     "no local index in the data, so the run used the S&P 500 in USD, "
                     "which isn't comparable with a local-currency return.")
    if stale:
        lines.append(unranked_note(stale))
    if thin:
        lines.append(f"Not ranked, too thin to test (invested in fewer than half its periods): "
                     f"{_join_names(thin)}.")
    return lines


def short_window_lines(data, keys):
    """Footnote naming legs measured over a shorter window, which aren't drawn."""
    parts = []
    for k in keys:
        entry = data[k]
        if not entry.get("window_truncated"):
            continue
        start, end = entry.get("measured_start"), entry.get("measured_end")
        span = f"{start[:4]}-{end[:4]}" if start and end else entry.get("window_label", "")
        parts.append(f"{market_name(k, short=True)} (measured {span} only)")
    if not parts:
        return []
    return [f"Not shown: {_join_names(parts)}, because its index covers only part of the "
            "window, so it isn't ranked with full-window markets."]


def spy_mismatch_lines(data, keys, spy):
    """Footnote naming legs on the S&P 500 whose recorded S&P 500 CAGR isn't the one shown, which aren't drawn."""
    names = [market_name(k, short=True) for k in keys
             if not data[k].get("window_truncated") and _spy_mismatch(data, k, spy)]
    if not names:
        return []
    cagr, them = ("CAGRs differ", "they aren't") if len(names) > 1 else ("CAGR differs", "it isn't")
    return [f"Not shown: {_join_names(names)}, whose recorded S&P 500 {cagr} from the {spy:.2f}% shown, so {them} "
            "ranked with these markets."]


def benchmark_tick(label="Benchmark CAGR"):
    """Legend handle for the benchmark marker on a comparison chart."""
    from matplotlib.lines import Line2D

    return Line2D([], [], color="black", marker="|", linestyle="none", markersize=14,
                  markeredgewidth=3, label=label)


def own_index_handles(verdicts, only=None, style=OWN_INDEX_STYLE):
    """Legend patches for the verdicts present, in the shared style order."""
    from matplotlib.patches import Patch

    present = set(verdicts)
    if only is not None:
        present.intersection_update(only)
    return [Patch(facecolor=colour, alpha=0.85, hatch=hatch,
                  edgecolor="white" if hatch else colour, label=label)
            for verdict, (colour, hatch, label) in style.items() if verdict in present]


def style_own_index_bars(bars, verdicts, style=OWN_INDEX_STYLE):
    """Apply each verdict's colour and hatch to an existing bar."""
    for bar, verdict in zip(bars, verdicts):
        colour, hatch, _ = style[verdict]
        bar.set_facecolor(colour)
        bar.set_hatch(hatch)
        if hatch:
            bar.set_edgecolor("white")
            bar.set_linewidth(0)


def comparison_legend(ax, handles):
    """Keep the legend below horizontal bars and their end labels."""
    ax.legend(handles=handles, loc="upper center", bbox_to_anchor=(0.5, -0.12),
              ncol=min(3, len(handles)), fontsize=9, frameon=False)


def add_footnotes(fig, *notes, fontsize=8):
    """Footnotes under the figure, empty notes dropped. Call after tight_layout."""
    text = "\n".join(n for n in notes if n)
    if text:
        fig.text(0.5, -0.01, text, ha="center", va="top", fontsize=fontsize, color="#555555")


def hatch_unranked(bars, data, keys, *, against_spy=False):
    """Hatch the local bars measured against USD, keeping other bars' series colours."""
    for bar, key in zip(bars, keys, strict=True):
        unranked = currency_code(key) != "USD" if against_spy else unranked_benchmark(data, key)
        if unranked:
            style_own_index_bars([bar], ["no_index"])


def market_bars(ax, data, keys, values, colors):
    """Horizontal market bars with a US reference line. Name even the omitted proxies."""
    bars = ax.barh(range(len(values)), values, color=colors, alpha=0.85, height=0.6)
    hatch_unranked(bars, data, keys)
    note = unranked_note(proxy_keys(data))
    if note:
        ax.figure.text(0.5, -0.065, note, ha="center", va="top", fontsize=8, color="#555555")
    return bars


def sp500_comparison_verdict(data, key, spy):
    """Only a dollar return can earn a verdict against the US leg's SPY."""
    if leg_is_too_thin(leg_invested(data[key])):
        return "thin"
    if currency_code(key) != "USD":
        return "cross_currency"
    return sp500_verdict(sp500_excess(data, key, spy))


def style_sp500_comparison(ax, bars, data, keys):
    """Style local-currency returns compared with SPY and return their legend patches."""
    spy = sp500_cagr(data)
    verdicts = [sp500_comparison_verdict(data, k, spy) for k in keys]
    style_own_index_bars(bars, verdicts, style=SP500_STYLE)
    left_out = [k for k in cagr_keys(data) if k not in keys]
    local = [k for k, v in zip(keys, verdicts) if v == "cross_currency"]
    add_footnotes(ax.figure, SP500_NOTE, unranked_note(local), *not_ranked_lines(data, keys, verdicts),
                  *short_window_lines(data, left_out), *spy_mismatch_lines(data, left_out, spy))
    return own_index_handles(verdicts, style=SP500_STYLE)


def estimated_usd_bars(ax, keys, names, cagrs, usds, spy_cagr, data=None):
    """Draw local CAGRs with USD markers and end labels; return the footer's bar, diamond and line sentences.
    `data` gives each leg's invested periods, so a thin leg is never coloured or named as clearing SPY."""
    from matplotlib.lines import Line2D

    verdicts = [sp500_verdict(u - spy_cagr, leg_invested(data[k]) if data else None) for k, u in zip(keys, usds)]
    bars = ax.barh(range(len(names)), cagrs, alpha=0.85, height=0.6)
    style_own_index_bars(bars, verdicts, style=SP500_STYLE)
    fx_rows = [i for i, k in enumerate(keys) if k != "NYSE_NASDAQ_AMEX"]
    ax.scatter([usds[i] for i in fx_rows], fx_rows, marker="D", s=40, color="black", zorder=3)
    line = ax.axvline(x=spy_cagr, color="#e74c3c", linewidth=1.5, linestyle="--",
                      label=f"S&P 500 ({spy_cagr}%, USD)")
    marker = Line2D([], [], color="black", marker="D", linestyle="none", markersize=6, label="Est. USD CAGR")
    comparison_legend(ax, own_index_handles(verdicts, style=SP500_STYLE) + [marker, line])
    for i, (k, c, u) in enumerate(zip(keys, cagrs, usds)):
        label = f"{c:.1f}%" if k == "NYSE_NASDAQ_AMEX" else f"{c:.1f}%  (USD ~{u:.1f}%)"
        ax.text(max(c, u, 0) + 0.45, i, label, va="center", fontsize=9.5, fontweight="bold",
                bbox=dict(facecolor="white", edgecolor="none", pad=1, alpha=0.85))
    clearance = usd_clearance_line(usds, names, [v == "ahead" for v in verdicts])
    return "\n".join(["Bars: CAGR in local currency. Diamonds: rough USD CAGR at each currency's move vs the dollar, "
                      "July 2000 to July 2025.",
                      f"Dashed line: S&P 500 total return (SPY) in USD. {clearance}",
                      *(not_ranked_lines(data, keys, verdicts) if data else [])])


def save_market_cagrs(data, keys, out_path, title, *, min_invested=0, cut_note=None, label=market_name,
                      footer=(), dividend_ties=(), not_clear_win=()):
    """Draw the study's selected markets in order, naming short and thin histories."""
    short = short_window_lines(data, keys) if cut_note is None else [cut_note]
    full = [k for k in keys if not data[k].get("window_truncated") and has_cagrs(data[k])]
    omitted = [k for k in full if (data[k].get("invested_periods") or 0) < min_invested]
    keys = [k for k in full if k not in omitted]
    if not keys:
        return

    calls = dict(dividend_ties=dividend_ties, not_clear_win=not_clear_win)
    verdicts = [own_index_verdict(data, k, **calls) for k in keys]
    lines = [*footer, *own_index_cagr_lines(keys, verdicts, basis="Ticks show comparable local indices.")]
    # A missing index determines the hatch. The footer still reports sparse investment.
    lines += not_ranked_lines(data, keys, verdicts, include_thin_proxies=True)
    if omitted:
        names = _join_names([market_name(k, short=True) for k in omitted])
        reason = "never invested" if min_invested == 1 else f"invested in fewer than {min_invested} periods"
        lines.append(f"Not shown, {reason}: {names}.")
    lines += short
    save_own_index_chart(
        data, keys, [label(k).replace("_", "+") for k in keys], out_path, title,
        [textwrap.fill(line, 150, break_on_hyphens=False) for line in lines if line], **calls)


def save_own_index_chart(data, keys, names, out_path, title, footer_lines,
                         metric="cagr", not_clear_win=(), bar_color="#5d6d7e",
                         figsize=None, decimals=2, dividend_ties=(), not_called=(), notes=None):
    """Horizontal bars, one per leg, each with its own index as a black tick.

    metric "cagr": bars coloured by own_index_verdict(). metric "max_drawdown":
    bars take `bar_color`. Unranked legs are grey and hatched and get no tick.
    `keys` are drawn top to bottom in the order given; `notes` overrides a bar's
    bracketed label by key. Returns the verdicts.
    """
    import matplotlib.pyplot as plt
    from matplotlib.patches import Patch

    verdicts = [own_index_verdict(data, k, not_clear_win, dividend_ties, not_called)
                for k in keys]
    values = [data[k]["portfolio"][metric] for k in keys]
    benches = [data[k]["spy"][metric] for k in keys]
    unranked = [v not in RANKED_VERDICTS for v in verdicts]

    fig, ax = plt.subplots(figsize=figsize or (12, max(5.5, 0.5 * len(keys) + 2)))
    for i, (val, verdict) in enumerate(zip(values, verdicts)):
        colour, hatch, _ = OWN_INDEX_STYLE[verdict]
        if metric != "cagr" and verdict in RANKED_VERDICTS:
            colour = bar_color
        ax.barh(i, val, color=colour, alpha=0.85, height=0.6, hatch=hatch,
                edgecolor="white" if hatch else None, linewidth=0)
    ticked = [(b, i) for i, (b, u) in enumerate(zip(benches, unranked)) if not u]
    if ticked:
        ax.scatter([b for b, _ in ticked], [i for _, i in ticked], marker="|", s=500,
                   linewidths=3, color="black", zorder=3)

    lo, hi = min(values + benches + [0]), max(values + benches + [0])
    span = hi - lo
    pad = span * 0.012
    if metric == "cagr":
        ax.set_xlim(min(lo * 1.15, 0), hi + span * 0.05)
    else:
        ax.set_xlim(lo - span * 0.05, 0)
    labels = []
    for i, (k, val, b, verdict) in enumerate(zip(keys, values, benches, verdicts)):
        if notes and k in notes:
            note = notes[k]
        elif verdict == "no_index":
            note = "no local index"
        elif verdict == "thin":
            inv, tot = leg_invested(data[k])
            note = f"too thin: invested {inv} of {tot} periods"
        elif metric == "cagr":
            note = f"{leg_excess(data[k]):+.2f} vs {benchmark_label(data, k)}"
        else:
            note = f"{benchmark_label(data, k)} {b:.{decimals}f}%"
        text = f"{val:.{decimals}f}% ({note})"
        if metric == "cagr":
            labels.append(ax.text(max(val, b if not unranked[i] else val, 0) + pad, i, text,
                                  va="center", fontsize=9))
        else:
            labels.append(ax.text(min(val, b if not unranked[i] else val, 0) - pad, i, text,
                                  va="center", ha="right", fontsize=9))

    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=10)
    ax.invert_yaxis()
    if metric == "cagr":
        ax.set_xlabel("CAGR (%, each market in its own currency)", fontsize=12, fontweight="bold")
    else:
        ax.set_xlabel("Max drawdown (%, each market in its own currency)", fontsize=12,
                      fontweight="bold")
    # widen the axis until every bar label fits (repeat: widening changes the scale)
    plt.tight_layout()
    for _ in range(6):
        fig.canvas.draw()
        renderer = fig.canvas.get_renderer()
        to_data = ax.transData.inverted()
        edges = [to_data.transform(t.get_window_extent(renderer))[:, 0] for t in labels]
        x0, x1 = ax.get_xlim()
        if metric == "cagr":
            need = max(e[1] for e in edges) + span * 0.02
            if need <= x1:
                break
            ax.set_xlim(x0, need)
        else:
            need = min(e[0] for e in edges) - span * 0.02
            if need >= x0:
                break
            ax.set_xlim(need, x1)
    ax.axvline(0, color="black", linewidth=0.6)
    ax.set_title(title, fontsize=14, fontweight="bold", pad=15)
    ax.grid(True, alpha=0.3, axis="x", linestyle="--")
    ax.set_axisbelow(True)

    if metric == "cagr":
        handles = own_index_handles(verdicts)
    else:
        handles = own_index_handles(verdicts, only=("no_index", "thin"))
        if not all(unranked):
            handles.insert(0, Patch(color=bar_color, alpha=0.85, label="Strategy max drawdown"))
    if ticked:
        handles.append(benchmark_tick("Its own index CAGR" if metric == "cagr" else "Its own index max drawdown"))
    # first corner where the legend covers no bar, tick or label; else below the axes
    plt.tight_layout()
    fig.canvas.draw()
    renderer = fig.canvas.get_renderer()
    taken = [t.get_window_extent(renderer) for t in labels]
    taken += [p.get_window_extent(renderer) for p in ax.patches]
    tick_px = ax.transData.transform(ticked) if ticked else []
    corners = (["lower right", "upper right", "lower left", "upper left"] if metric == "cagr"
               else ["upper left", "lower left", "upper right", "lower right"])
    legend, footer_y = None, -0.01
    for loc in corners:
        legend = ax.legend(handles=handles, fontsize=9, loc=loc)
        fig.canvas.draw()
        box = legend.get_window_extent(renderer).padded(4)
        if not any(box.overlaps(b) for b in taken) and \
                not any(box.contains(x, y) for x, y in tick_px):
            break
    else:
        legend = ax.legend(handles=handles, fontsize=9, loc="upper center", ncol=2,
                           bbox_to_anchor=(0.5, -0.1))
        fig.canvas.draw()
        footer_y = fig.transFigure.inverted().transform(
            legend.get_window_extent(renderer))[0, 1] - 0.01

    fig.text(0.5, footer_y, "\n".join(footer_lines), ha="center", va="top", fontsize=8.5,
             color="#555555")
    plt.savefig(out_path, dpi=200, bbox_inches="tight", facecolor="white")
    plt.close()
    print(f"  Saved: {out_path}")
    return verdicts
