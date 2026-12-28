"""Run a topic's own backtest fetch and selector on one day and print the picks.

A topic's screen.py hands its backtest module to screen and main. The backtest supplies leg_rules(exchanges)
for the floor and rules shared with the backtest, GLOBAL_LEGS for --global, fetch_data_via_api and screen_stocks.
The fetch takes win, a data_utils.RunWindow that ends its price windows. A backtest with a signal also gives
select, which returns (signal, picks) and calls screen_stocks only when the signal is active. A backtest whose
selector needs an entry bar (dogs-of-dow) takes provisional in both and uses a stand-in bar when it is True.
A backtest that picks from more exchanges than the leg names (dogs-of-dow's US leg, always the whole Dow) gives
traded_exchanges(exchanges), where the traded test then looks.

BACKTEST_START, DEFAULT_FREQUENCY and optional DEFAULT_REBALANCE_MONTHS set the rebalance calendar.
Topics with DATA_CHECKS fetch nearby windows for the sibling comparison. Without DATA_CHECKS the fetch
needs only the screen day and any calendar windows that overlap the topic's PRICE_LOOKBACK_DAYS.
With neither data checks nor a price lookback it takes just the day.

The graham-net-net screen passes ordinary=True. After the traded filter, this drops picks that fail
the sr-1 ordinary-share rule on the screen day without filling their places.
"""

import argparse
import contextlib
import csv
import inspect
import json
import sys
from datetime import date, datetime, timedelta, timezone

import duckdb

import cli_utils
import data_utils
from cr_client import CetaResearch

ENTRY_WINDOW_DAYS = 11   # each grid date's price window [d, d + 11]: the entry bar's [d + 1, d + 11] among them
# A pick must have traded (volume and adjusted close above zero) on one of the TRADED_DAYS calendar days ending on the
# screen day, about 10 trading days: the screen's stand-in for the entry bar a backtest reads after the day. Never
# under 52-week-high's own 11 days ([R - 10d, R]), so that screen loses nothing to it.
TRADED_DAYS = data_utils.SCREEN_TRADED_DAYS
TRADED_RULE = (f"Each pick traded on one of the {TRADED_DAYS} days to the screen day, a stand-in for the backtest's "
               "entry bar; a pick that didn't is dropped, not replaced.")
ORDINARY_RULE = "The screen drops picks that fail the sr-1 ordinary-share rule on the screen day without replacing them."


def utc_today():
    return datetime.now(timezone.utc).date()


def window_dates(mod, day, end):
    """Fetch day itself and the needed rebalance dates from BACKTEST_START through end.

    Without DATA_CHECKS, the dates whose [d, d + ENTRY_WINDOW_DAYS] meets the price lookback
    [day - PRICE_LOOKBACK_DAYS, day); with no lookback either, day alone.
    With DATA_CHECKS, check T also needs every window [d, d + fetch_window_days] that reaches within
    the sibling reference's ref_days of the day's window or one in the lookback.
    """
    cfg = getattr(mod, "DATA_CHECKS", None)
    lookback = getattr(mod, "PRICE_LOOKBACK_DAYS", 0)
    if cfg is None and not lookback:
        return [day]
    span = timedelta(days=cfg["sibling"]["ref_days"] if cfg else 0)
    fetch = timedelta(days=cfg["fetch_window_days"] if cfg else ENTRY_WINDOW_DAYS)
    first = day - timedelta(days=lookback) - span
    grid = data_utils.generate_rebalance_dates(
        max(mod.BACKTEST_START, first.year), day.year + 2, mod.DEFAULT_FREQUENCY,
        getattr(mod, "DEFAULT_REBALANCE_MONTHS", None))
    nearby = {d for d in grid if d + fetch >= first and d <= min(day + span, end)}
    return sorted(nearby | {day})


def screen_day(client, legs, today=None):
    """Return the latest good day before today shared by the legs with a line in profile.

    Report each leg left out of the date choice: it has no line, so its book is empty on any day.
    RunWindow.latest still refuses a leg with lines but no good day, or a request where every leg has no lines.
    """
    markets = data_utils.window_legs(legs)
    exchanges = sorted({e for exs, _ in markets.values() for e in exs})
    listed = {row["exchange"] for row in client.query(
        f"SELECT DISTINCT exchange FROM profile WHERE exchange IN ({data_utils._sql_list(exchanges)})") or []}
    active = {name: market for name, market in markets.items() if listed & set(market[0])} or markets
    for name in markets:
        if name not in active:
            print(f"screen day: {name} left out, no line listed on {', '.join(markets[name][0])}", file=sys.stderr)
    return data_utils.RunWindow.latest(client, active, today=today).end_date


def traded(client, exchanges, day, verbose=False):
    """The symbols on exchanges (every exchange when None) with a traded bar (volume and adjClose above zero)
    in stock_eod on one of the TRADED_DAYS days ending on day. Queries by exchange so the SQL stays short for
    a whole leg."""
    if exchanges is not None and not exchanges:
        return set()
    bar = data_utils.traded_bar_sql("e", day)
    if exchanges:
        sql = f"""
            SELECT DISTINCT e.symbol FROM stock_eod e
            JOIN (SELECT DISTINCT symbol FROM profile WHERE exchange IN ({data_utils._sql_list(exchanges)})) p
              ON p.symbol = e.symbol
            WHERE {bar}
        """
    else:
        sql = f"""
            SELECT DISTINCT e.symbol FROM stock_eod e
            WHERE e.symbol IS NOT NULL AND {bar}
        """
    con = duckdb.connect()
    try:
        n = data_utils.query_parquet(client, sql, con, "t", verbose=verbose)
        return {row[0] for row in con.execute("SELECT symbol FROM t WHERE symbol IS NOT NULL").fetchall()} if n else set()
    finally:
        con.close()


def non_ordinary(client, symbols, day):
    """The symbols among the picks that sr-1 (data_utils.screen_ordinary_sql) calls non-ordinary on day: one
    query driven by the picks, so a line with no profile row is judged by its ticker and line end alone."""
    if not symbols:
        return set()
    values = ", ".join(f"({data_utils._sql_list([symbol])})" for symbol in symbols)
    rows = client.query(f"""
        SELECT s.symbol FROM (VALUES {values}) s(symbol)
        WHERE NOT ({data_utils.screen_ordinary_sql('s.symbol', day)})
    """)
    return {row["symbol"] for row in rows or []}


def provisional(day, today=None, offset_days=1):
    """Whether day's picks can still change: its entry window, which the same-security dedup reads, isn't over."""
    return day + timedelta(days=ENTRY_WINDOW_DAYS - 1 + offset_days) >= (today or utc_today())


def _accepted_kwargs(func, values):
    parameters = inspect.signature(func).parameters
    return {key: value for key, value in values.items() if key in parameters}


def run_day(mod, client, exchanges, day, verbose=False, offset_days=1, today=None, signal=None, ordinary=False):
    """What the backtest selects on day on this leg, before its entry test and cash rule: (symbol,
    market cap, *the ranking figures) rows, with its leg_rules and its fetch over window_dates; [] with no data.
    If given, the signal dict is cleared and filled with the signal from the backtest's optional select.
    Each leg_rules value goes to the fetch, the selector or both, by argument name; one neither takes is an error.
    The fetch and selector also receive provisional if they take it, so they can use a stand-in entry bar.
    The fetch reads no bar from today (UTC), which can be unfinished, so day must be before it. On a provisional
    day whose entry window isn't over, the same-security dedup prefers a line that traded on the TRADED_DAYS days
    to day (loaded before selection); on every day, any selected line with no such bar leaves the list without a
    replacement."""
    if signal is not None:
        signal.clear()
    today = today or utc_today()
    if day >= today:
        raise ValueError(f"a screen's day must be before today ({today}): {day}'s bars can be unfinished")
    end = today - timedelta(days=1)
    rules = mod.leg_rules(exchanges)
    selector = getattr(mod, "select", None)
    with_signal = selector is not None
    if not with_signal:
        selector = mod.screen_stocks
    is_provisional = provisional(day, today, offset_days)
    options = {**rules, "provisional": is_provisional}
    fetch_kw = _accepted_kwargs(mod.fetch_data_via_api, options)
    select_kw = _accepted_kwargs(selector, {**options, "figures": True, "offset_days": offset_days})
    unused = set(rules) - set(fetch_kw) - set(select_kw)
    if unused:
        name = "select" if with_signal else "screen_stocks"
        raise ValueError(f"leg_rules gives {sorted(unused)}, which neither the fetch nor {name} takes")
    con = mod.fetch_data_via_api(client, exchanges, window_dates(mod, day, end), verbose=verbose,
                                 win=data_utils.RunWindow(end_date=end), **fetch_kw)
    if con is None:
        return []
    try:
        live = traded(client, getattr(mod, "traded_exchanges", lambda leg: leg)(exchanges), day, verbose=verbose)
        if is_provisional:
            con.execute("CREATE OR REPLACE TABLE traded_symbols AS SELECT UNNEST(?::VARCHAR[]) AS symbol",
                        [sorted(live)])
            dedup_ctx = data_utils.dedup_prefer_traded("traded_symbols")
        else:
            dedup_ctx = contextlib.nullcontext()
        with dedup_ctx:
            result = selector(con, day, **select_kw)
        if with_signal:
            day_signal, picks = result
            if signal is not None:
                signal.update(day_signal)
        else:
            picks = result
        rows = [tuple(row) for row in picks]
    finally:
        con.close()
    rows = [row for row in rows if row[0] in live]
    if ordinary:
        excluded = non_ordinary(client, [row[0] for row in rows], day)
        rows = [row for row in rows if row[0] not in excluded]
    return rows


def screen(mod, client, exchanges, day=None, verbose=False, today=None, ordinary=False):
    """A screen.py's screen(): run_day on day, the leg's screen_day when None."""
    return run_day(mod, client, exchanges, day or screen_day(client, {"leg": exchanges}, today), verbose,
                   today=today, ordinary=ordinary)


def names(client, symbols):
    """{symbol: profile companyName}, for display after the selection."""
    symbol_list = data_utils._sql_list(symbols)
    if not symbol_list:
        return {}
    rows = client.query(f"""
        SELECT symbol, FIRST(companyName) AS companyName
        FROM profile
        WHERE symbol IN ({symbol_list}) AND companyName IS NOT NULL
        GROUP BY symbol
    """)
    return {r["symbol"]: r["companyName"] for r in rows}


def _document(leg, book, day, provisional, figures, company_names, signal=None):
    if any(len(row) != 2 + len(figures) for row in book):
        raise ValueError(f"screen_stocks' rows don't carry the figures {figures}: {book[:1]}")
    picks = [
        {"rank": rank, "symbol": symbol, "name": company_names.get(symbol), "market_cap": cap,
         **dict(zip(figures, values))}
        for rank, (symbol, cap, *values) in enumerate(book, 1)
    ]
    doc = {"leg": leg, "day": day.isoformat(), "provisional": provisional, "picks": picks}
    if signal is not None:
        doc["signal"] = signal
    return doc


def _print_csv(documents, figures, global_run):
    columns = ["rank", "symbol", "name", "market_cap", *figures]
    if global_run:
        columns.insert(0, "leg")
    writer = csv.DictWriter(sys.stdout, fieldnames=columns, lineterminator="\n")
    writer.writeheader()
    for doc in documents:
        leg = {"leg": doc["leg"]} if global_run else {}
        writer.writerows({**leg, **pick} for pick in doc["picks"])


def _figure(value):
    return "N/A" if value is None else f"{value:.4f}" if isinstance(value, float) else str(value)


def _print_picks(doc, figures):
    columns = [(field, max(15, len(field))) for field in figures]
    print(f"{'Rank':>4}  {'Symbol':<14}  {'Name':<32}  {'MCap (B)':>10}" +
          "".join(f"  {field:>{width}}" for field, width in columns))
    for pick in doc["picks"]:
        cap = "N/A" if pick["market_cap"] is None else f"{pick['market_cap'] / 1e9:.2f}"
        print(f"{pick['rank']:>4}  {pick['symbol']:<14}  {(pick['name'] or '')[:32]:<32}  "
              f"{cap:>10}" +
              "".join(f"  {_figure(pick[field]):>{width}}" for field, width in columns))
    if not doc["picks"]:
        print("No qualifying stocks found.")


def _print_table(doc, title, figures, rules_text, signal_text=None):
    print(f"{title} Screen: {doc['leg']} on {doc['day']}")
    if doc["provisional"]:
        print("The picks are provisional: later prints and filings can still change them.")
    for line in rules_text:
        print(line)
    if signal_text is not None:
        print(signal_text(doc["signal"]))
    if signal_text is None or doc["signal"].get("signal_active"):
        _print_picks(doc, figures)
    print("Data: Ceta Research (FMP financial data warehouse)")


def main(mod, title, figures, rules_text, signal_text=None, ordinary=False):
    """Print each leg's picks as a table, --csv or --json and optionally write JSON to --output.

    figures names the values after market cap. rules_text gives the table's rule lines and signal_text
    formats an optional signal for the table or --csv's stderr. Without --date, screen_day chooses one
    day for all legs. Even a leg left out of that choice runs and prints its empty book. Picks are
    provisional on the default day or while the entry window is open. --no-next-day uses the backtest's
    same-day execution. Flags that only apply to backtests are refused.
    """
    parser = argparse.ArgumentParser(description=f"{title} screen")
    cli_utils.add_common_args(parser)
    parser.add_argument("--date", type=date.fromisoformat, metavar="YYYY-MM-DD", help="Screen on this date")
    parser.add_argument("--csv", action="store_true", help="Print picks as CSV")
    parser.add_argument("--json", action="store_true", help="Print picks as JSON")
    args = parser.parse_args()
    for flag, value in (("--frequency", args.frequency), ("--risk-free-rate", args.risk_free_rate),
                        ("--no-costs", args.no_costs or None)):
        if value is not None:
            parser.error(f"{flag} sets a backtest run, not a screen")
    today = utc_today()
    if args.date is not None and args.date >= today:
        parser.error(f"--date must be before today ({today}): that day's bars can be unfinished")

    client = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    if args.global_bt:
        legs = mod.GLOBAL_LEGS
    else:
        exchanges, name = cli_utils.resolve_exchanges(args)
        legs = [(name, exchanges)]
    day = args.date or screen_day(client, dict(legs), today)
    offset_days = 0 if args.no_next_day else 1
    if not hasattr(mod, "select"):
        signal_text = None
    books = []
    with contextlib.redirect_stdout(sys.stderr):   # the fetch's progress
        for name, exchanges in legs:
            signal = {} if signal_text is not None else None
            book = run_day(mod, client, exchanges, day, args.verbose, offset_days, today,
                           signal=signal, ordinary=ordinary)
            books.append((name, book, signal))
    company_names = names(client, {row[0] for _, book, _ in books for row in book})
    late = args.date is None or provisional(day, today, offset_days)
    documents = [_document(name, book, day, late, figures, company_names, signal) for name, book, signal in books]
    output = documents if args.global_bt else documents[0]
    screen_rules = (TRADED_RULE, ORDINARY_RULE) if ordinary else (TRADED_RULE,)
    if args.output:
        with open(args.output, "w", encoding="utf-8") as file:
            json.dump(output, file)
    if args.json:
        print(json.dumps(output))
    elif args.csv:
        print(f"{title} screen on {day}{', provisional' if late else ''}. " + "\n".join(screen_rules), file=sys.stderr)
        if signal_text is not None:
            for doc in documents:
                print(f"{doc['leg']}: {signal_text(doc['signal'])}", file=sys.stderr)
        _print_csv(documents, figures, args.global_bt)
    else:
        for index, doc in enumerate(documents):
            if index:
                print()
            _print_table(doc, title, figures, (*rules_text, *screen_rules), signal_text)


def live_screen(mod, client, exchanges, day=None, verbose=False, *, checks=None, prepare=None):
    """Run a single-date fetch and selector, defaulting to today UTC. These screens
    have no historical entry window or traded-bar test. A checks factory opts in to
    the topic's checked cap and universe. A fundamentals-only fetch needs no prices."""
    day = day or utc_today()
    floor = cli_utils.get_mktcap_threshold(exchanges)
    rules = {}
    if checks is not None:
        rules = dict(dc=checks("on", mod.DATA_CHECKS), ur=mod.UniverseRules(mod.UNIVERSE_RULES))
    fetch = dict(mktcap_min=floor, **rules) if rules else dict(prices=False)
    con = mod.fetch_data_via_api(client, exchanges, [day], verbose=verbose, **fetch)
    if con is None:
        return []
    with contextlib.closing(con):
        if prepare:
            rules.update(prepare(con, exchanges, verbose))
        return mod.screen_stocks(con, day, floor, **rules)


def live_main(screen, title, signal, headings, row, *, universe=None, csv_field=None, scale=1):
    """Print a single ranked book. The two dividend screens also offer a three-column book as CSV."""
    parser = argparse.ArgumentParser(description=f"{title} screen (live): the backtest's 30 picks today, "
                                                 "before its entry test")
    if csv_field:
        parser.add_argument("--exchange", help="Exchange code(s), comma-separated (e.g. SHZ,SHH)")
        parser.add_argument("--preset", choices=sorted(cli_utils.EXCHANGE_PRESETS), help="Exchange preset")
        parser.add_argument("--api-key", help="API key (or set CR_API_KEY env var)")
        parser.add_argument("--base-url")
        parser.add_argument("--csv", action="store_true", help="Output as CSV")
        parser.add_argument("--verbose", action="store_true")
        parser.set_defaults(global_bt=False)
    else:
        cli_utils.add_common_args(parser)
    args = parser.parse_args()
    exchanges, name = cli_utils.resolve_exchanges(args)
    client = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    day = utc_today()
    with contextlib.redirect_stdout(sys.stderr):
        book = screen(client, exchanges, day, verbose=args.verbose)

    ranked = [(i, s, a, b * scale) for i, (s, a, b) in enumerate(book, 1)]
    if csv_field and args.csv:
        print(f"rank,symbol,market_cap,{csv_field}")
        for values in ranked:
            print(",".join(map(str, values)))
        return
    floor = cli_utils.get_mktcap_threshold(exchanges) / 1e9
    print(f"{title} Screen: {', '.join(exchanges) if universe else name} on {day}")
    if universe:
        print(f"Universe: ordinary shares (universe rules {universe}), market cap over "
              f"{floor:g}B in the reporting currency (data checks dc-3)")
    print(f"Signal: {signal.format(year=day.year - 1, floor=floor)}\n")
    if not ranked:
        print("No qualifying stocks found.")
        return
    print(f"{'Rank':>4}  {'Symbol':<14} {headings}")
    for values in ranked:
        print(row(*values))
    print("\nData: Ceta Research (FMP financial data warehouse)")
