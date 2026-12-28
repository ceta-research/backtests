"""The savefig recorder and generator runner the chart tests share. Importing it builds nothing."""
import contextlib
import importlib.util
import io
import json
import os
import runpy
import subprocess
import sys
import tempfile

import matplotlib
matplotlib.use("Agg")
import matplotlib.figure   # noqa: E402
import matplotlib.pyplot as plt   # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHART_UTILS = os.path.join(ROOT, "chart_utils.py")


@contextlib.contextmanager
def recorded(snapshot):
    """plt.savefig and Figure.savefig record snapshot(figure) under the file's name and write nothing."""
    figs, orig, orig_fig = {}, plt.savefig, matplotlib.figure.Figure.savefig
    plt.savefig = lambda out, *a, **k: figs.__setitem__(os.path.basename(str(out)), snapshot(plt.gcf()))
    matplotlib.figure.Figure.savefig = lambda self, out, *a, **k: figs.__setitem__(os.path.basename(str(out)),
                                                                                  snapshot(self))
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            yield figs
    finally:
        plt.savefig, matplotlib.figure.Figure.savefig = orig, orig_fig
        plt.close("all")


def topic_copy(tmp, topic, source=None):
    """tmp/<topic>/generate_charts.py, from `source` or the topic's own, beside links to the topic's other
    files, with an empty charts/."""
    src, dst = os.path.join(ROOT, topic), os.path.join(tmp, topic)
    os.makedirs(os.path.join(dst, "charts"))
    for name in os.listdir(src):
        if name not in ("generate_charts.py", "charts"):
            os.symlink(os.path.join(src, name), os.path.join(dst, name))
    with open(source or os.path.join(src, "generate_charts.py")) as fh, \
            open(os.path.join(dst, "generate_charts.py"), "w") as out:
        out.write(fh.read())
    return os.path.join(dst, "generate_charts.py")


def use_chart_utils(path):
    """Import chart_utils from `path` (a mutant's copy, say), so the generators run next take it."""
    sys.path.insert(0, ROOT)
    spec = importlib.util.spec_from_file_location("chart_utils", path)
    sys.modules["chart_utils"] = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(sys.modules["chart_utils"])
    return sys.modules["chart_utils"]


def json_hook(fn):
    """Every results file the generators load passes through fn first."""
    import json
    load, loads = json.load, json.loads
    json.load = lambda *a, **k: fn(load(*a, **k))
    json.loads = lambda *a, **k: fn(loads(*a, **k))


def no_layout():
    """tight_layout does nothing: each call is a full draw, and no recorded text or bar depends on it."""
    plt.tight_layout = matplotlib.figure.Figure.tight_layout = lambda *a, **k: None


def run_topics(topics, snapshot, beside=()):
    """{topic: {"figures": {file: snapshot}, "error": None or the exception}}: each "<topic>" or
    "<topic>=<source path>" runs as __main__ from a copy in a temp dir, its savefig recorded. Each topic
    in `beside` is linked into that dir whole, for a generator that reads another topic's results."""
    result = {}
    with tempfile.TemporaryDirectory() as tmp:
        for other in beside:
            os.symlink(os.path.join(ROOT, other), os.path.join(tmp, other))
        for arg in topics:
            topic, _, source = arg.partition("=")
            path, argv, cwd = topic_copy(tmp, topic, source), sys.argv, os.getcwd()
            sys.argv = [path]
            os.chdir(os.path.dirname(path))
            error = None
            try:
                with recorded(snapshot) as figs:
                    runpy.run_path(path, run_name="__main__")
            except BaseException as e:   # a script's own sys.exit counts as a failed run
                error = f"{type(e).__name__}: {e}"
            finally:
                sys.argv = argv
                os.chdir(cwd)
            result[topic] = {"figures": figs, "error": error}
    return result


def run_child(script, args, topics, sources=None):
    """What `python <script> --child <out> <args...> <topics...>` writes to <out> as JSON: a fresh process, so
    each run imports its own chart_utils and generators. `sources` maps a topic to a generate_charts.py to run
    in place of its own."""
    topics = [f"{t}={sources[t]}" if t in (sources or {}) else t for t in topics]
    with tempfile.TemporaryDirectory() as tmp:
        out = os.path.join(tmp, "figures.json")
        r = subprocess.run([sys.executable, script, "--child", out, *args, *topics], capture_output=True, text=True)
        if r.returncode or not os.path.exists(out):
            raise SystemExit(f"FAIL: the chart run stopped: {r.stderr.strip()[-2000:]}")
        with open(out) as fh:
            return json.load(fh)


def run_stock_python(script):
    """The finished run of `script`, by path, on this Python without its site packages."""
    return subprocess.run([sys.executable, "-I", "-S", script], capture_output=True, text=True)


@contextlib.contextmanager
def mutant_copy(rel, old, new):
    """(chart_utils path, sources) for a run on a copy of ROOT/rel with `old` replaced by `new`, or None when
    `old` isn't in it once."""
    src = open(os.path.join(ROOT, rel)).read()
    if src.count(old) != 1:
        yield None
        return
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, os.path.basename(rel))
        with open(path, "w") as fh:
            fh.write(src.replace(old, new))
        yield (path, None) if rel == "chart_utils.py" else (CHART_UTILS, {os.path.dirname(rel): path})
