"""The live screens' shared runner: a topic backtest's own fetch and selector on one day, and the printing.

A topic's screen.py hands its backtest module to screen and main. The backtest gives leg_rules(exchanges) (its size
floor and rule objects, as run_single builds them), DEFAULT_FREQUENCY and, where its grid sets months,
DEFAULT_REBALANCE_MONTHS (its calendar), GLOBAL_LEGS (the legs --global runs), fetch_data_via_api and screen_stocks.
"""

import argparse
import contextlib
import csv
import inspect
import json
import sys
from datetime import date, timedelta

import cli_utils
import data_utils
from cr_client import CetaResearch

# (ref_days, fetch_window_days) for a topic without data checks: the same nearby windows, which its oscillation
# filter reads as a backtest run's does.
NO_CHECKS_WINDOW = (400, 11)


def window_dates(mod, day):
    """The dates the fetch takes for a screen on day: the topic's rebalance calendar's dates whose fetch window
    [d, d + fetch_window_days] reaches within the sibling reference's ref_days of day, either side, and day itself.
    So data check T and a lookback no longer than ref_days (52-week-high's 390 days) see what a backtest run sees."""
    cfg = getattr(mod, "DATA_CHECKS", None)
    days = (cfg["sibling"]["ref_days"], cfg["fetch_window_days"]) if cfg else NO_CHECKS_WINDOW
    span, fetch = (timedelta(days=n) for n in days)
    grid = data_utils.generate_rebalance_dates(
        day.year - 2, day.year + 2, mod.DEFAULT_FREQUENCY, getattr(mod, "DEFAULT_REBALANCE_MONTHS", None)
    )
    nearby = {d for d in grid if d + fetch >= day - span and d <= day + span}
    return sorted(nearby | {day})


def screen_day(client, legs, today=None):
    """The latest good day before today shared by all requested legs."""
    return data_utils.RunWindow.latest(client, data_utils.window_legs(legs), today=today).end_date


def _accepted_kwargs(func, values):
    parameters = inspect.signature(func).parameters
    return {key: value for key, value in values.items() if key in parameters}


def run_day(mod, client, exchanges, day, verbose=False):
    """What the backtest's screen_stocks selects on day on this leg, before its entry test and cash rule: (symbol,
    market cap, *the ranking figures) rows, with its leg_rules and its fetch over window_dates; [] with no data.
    Each leg_rules value goes to the fetch, the selector or both, by argument name; one neither takes is an error."""
    rules = mod.leg_rules(exchanges)
    fetch_kw = _accepted_kwargs(mod.fetch_data_via_api, rules)
    select_kw = _accepted_kwargs(mod.screen_stocks, {**rules, "figures": True})
    unused = set(rules) - set(fetch_kw) - set(select_kw)
    if unused:
        raise ValueError(f"leg_rules gives {sorted(unused)}, which neither the fetch nor screen_stocks takes")
    con = mod.fetch_data_via_api(client, exchanges, window_dates(mod, day), verbose=verbose, **fetch_kw)
    if con is None:
        return []
    try:
        return [tuple(row) for row in mod.screen_stocks(con, day, **select_kw)]
    finally:
        con.close()


def screen(mod, client, exchanges, day=None, verbose=False):
    """A screen.py's screen(): run_day on day, the leg's screen_day when None."""
    return run_day(mod, client, exchanges, day or screen_day(client, {"leg": exchanges}), verbose)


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


def _document(leg, book, day, provisional, figures, company_names):
    if any(len(row) != 2 + len(figures) for row in book):
        raise ValueError(f"screen_stocks' rows don't carry the figures {figures}: {book[:1]}")
    picks = [
        {"rank": rank, "symbol": symbol, "name": company_names.get(symbol), "market_cap": cap,
         **dict(zip(figures, values))}
        for rank, (symbol, cap, *values) in enumerate(book, 1)
    ]
    return {"leg": leg, "day": day.isoformat(), "provisional": provisional, "picks": picks}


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


def _print_table(doc, title, figures, rules_text, global_run):
    print(f"{title} Screen: {doc['leg']} on {doc['day']}")
    if doc["provisional"]:
        latest = "the latest good day shared by all legs" if global_run else "the leg's latest good day"
        print(f"On {latest}, picks are provisional. Later prints and filings can change them.")
    for line in rules_text:
        print(line)
    print(f"{'Rank':>4}  {'Symbol':<14}  {'Name':<32}  {'MCap (B)':>10}" +
          "".join(f"  {field:>15}" for field in figures))
    for pick in doc["picks"]:
        print(f"{pick['rank']:>4}  {pick['symbol']:<14}  {pick['name'] or '':<32}  "
              f"{pick['market_cap'] / 1e9:>10.2f}" + "".join(f"  {_figure(pick[field]):>15}" for field in figures))
    if not doc["picks"]:
        print("No qualifying stocks found.")
    print("Data: Ceta Research (FMP financial data warehouse)")


def main(mod, title, figures, rules_text):
    """A screen.py's command line: each leg's picks as a table, --csv or --json, and --output's JSON file. figures:
    the names of the values each pick carries after its market cap; rules_text: the table's rule lines. Without
    --date the day is screen_day's for every leg and the picks are marked provisional."""
    parser = argparse.ArgumentParser(description=f"{title} screen")
    cli_utils.add_common_args(parser)
    parser.add_argument("--date", type=date.fromisoformat, metavar="YYYY-MM-DD", help="Screen on this date")
    parser.add_argument("--csv", action="store_true", help="Print picks as CSV")
    parser.add_argument("--json", action="store_true", help="Print picks as JSON")
    args = parser.parse_args()

    client = CetaResearch(api_key=args.api_key, base_url=args.base_url)
    if args.global_bt:
        legs = mod.GLOBAL_LEGS
    else:
        exchanges, name = cli_utils.resolve_exchanges(args)
        legs = [(name, exchanges)]
    day = args.date or screen_day(client, dict(legs))
    with contextlib.redirect_stdout(sys.stderr):   # the fetch's progress
        books = [(name, run_day(mod, client, exchanges, day, args.verbose)) for name, exchanges in legs]
    company_names = names(client, {row[0] for _, book in books for row in book})
    documents = [_document(name, book, day, args.date is None, figures, company_names) for name, book in books]
    output = documents if args.global_bt else documents[0]
    if args.output:
        with open(args.output, "w", encoding="utf-8") as file:
            json.dump(output, file)
    if args.json:
        print(json.dumps(output))
    elif args.csv:
        _print_csv(documents, figures, args.global_bt)
    else:
        for index, doc in enumerate(documents):
            if index:
                print()
            _print_table(doc, title, figures, rules_text, args.global_bt)
