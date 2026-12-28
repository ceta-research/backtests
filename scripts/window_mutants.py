"""Apply a topic's mutations where its run-window code lives."""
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
