"""The savefig recorder the chart tests share. Importing it builds nothing."""
import contextlib
import io
import os

import matplotlib
matplotlib.use("Agg")
import matplotlib.figure   # noqa: E402
import matplotlib.pyplot as plt   # noqa: E402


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
