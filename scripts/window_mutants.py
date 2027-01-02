"""Apply a topic's mutations where its run-window code lives, and the edits and guard its year-before tests share."""
import ast
import contextlib
import re
import sys
import types
from pathlib import Path
from unittest.mock import patch

import data_utils

ROOT = Path(__file__).resolve().parents[1]


def fy_source(src):
    """Expose the actual SQL at each call site so a mutant changes just one cache's read.

    The arguments in these f-strings are literals except rising-yield's local order.
    Keep that as an interpolation in the topic, just like its other f-string arguments.
    """
    def render(match):
        call = ast.parse(match[1], mode="eval").body
        args = ["{order}" if isinstance(a, ast.Name) and a.id == "order" else ast.literal_eval(a) for a in call.args]
        kwargs = {k.arg: ast.literal_eval(k.value) for k in call.keywords}
        return getattr(data_utils, call.func.id)(*args, **kwargs)

    return re.sub(r"\{((?:checked_metrics_sql|latest_fy_sql)\([^{}]*?\))\}", render, src)


@contextlib.contextmanager
def mutated(src, edits, module="window_backtest"):
    """Mutate the topic or give it a private shared module for the duration of a check."""
    path = ROOT / (module + ".py")
    original = shared = path.read_text()
    for old, new in edits:
        if src.count(old) + shared.count(old) != 1:
            raise AssertionError(f"expected one anchor across the topic and {path.name}: {old!r}")
        src, shared = src.replace(old, new), shared.replace(old, new)
    if shared == original:
        yield src
        return
    mod = types.ModuleType(module)
    mod.__file__ = str(path)
    exec(compile(shared, str(path), "exec"), mod.__dict__)
    with patch.dict(sys.modules, {module: mod}):
        yield src


# data_utils.prior_fy_sql's day bounds and orders as its SQL writes them, and edits of that SQL
PRIOR_WINDOW = "t.filing_epoch <= cur.curr_epoch - 25920000 AND t.filing_epoch >= cur.curr_epoch - 37152000"
EARLIEST = '.replace("ORDER BY w.filing_epoch DESC", "ORDER BY w.filing_epoch ASC")'
ANY_CURRENCY = '.replace("WHERE w.reportedCurrency IS NOT DISTINCT FROM w.curr_ccy", "")'
NULLS_APART = '.replace("IS NOT DISTINCT FROM", "=")'
# The last tie-break between two rows of a newest year, and its flip
TIE, FLIPPED = "reportedCurrency DESC NULLS LAST", "reportedCurrency ASC NULLS LAST"
FLIP_TIE = f'.replace("{TIE}", "{FLIPPED}")'


def prior_edit(edit="", **days):
    """What replaces a source's `prior_fy_sql(`: the same call with other day bounds, or with edit applied to its SQL."""
    return f"(lambda *a, **k: prior_fy_sql(*a, **k{''.join(f', {k}={v}' for k, v in days.items())}){edit})("


def chain_edit(edit="", min_days=300, max_days=430):
    """What replaces a source's `year_chain_sql(`: as prior_edit, for every year the chain reads."""
    window = f't.filing_epoch <= cur.curr_epoch - {min_days * 86400} AND t.filing_epoch >= cur.curr_epoch - {max_days * 86400}'
    return f'(lambda *a, **k: year_chain_sql(*a, **k).replace("{PRIOR_WINDOW}", "{window}"){edit})('


def prior_call(cache, edit="", **days):
    """The mutant edits of a source's one prior_fy_sql call on cache."""
    return [(f'prior_fy_sql("{cache}",', f'{prior_edit(edit, **days)}"{cache}",')]


def tie_flipped(figures):
    """The mutant edits of an F-Score topic's current read whose tie-break on `figures` ends with the currency."""
    order = f"{{largest_first({figures})}}, "
    return [(order + TIE, order + FLIPPED)]


class SeenGuard(data_utils.RowGuard):
    """A RowGuard that keeps the rows of its last screen."""

    def __init__(self, reasons=("currency_switch", "no_prior_in_window")):
        super().__init__("the lines seen", reasons)
        self.rows = []

    def record(self, rows, target_date):
        self.rows = sorted(rows)
        super().record(rows, target_date)

    def failures(self, want, day):
        """What the one screen of day recorded, against want ({symbol: reason})."""
        block, got = self.block(), dict(self.rows)
        out = [f"guard: {s} {got.get(s)}, want {want.get(s)}" for s in sorted({*got, *want}) if got.get(s) != want.get(s)]
        if len(self.rows) != len(want) or block["dropped"] != len(want) or \
                [p["rebalance_date"] for p in block["by_period"]] != [day.isoformat()]:
            out.append(f"guard: {len(self.rows)} rows, block {block['dropped']} {block['by_period']}, want {len(want)}")
        return out
