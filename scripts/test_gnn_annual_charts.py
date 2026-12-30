"""Graham Net-Net labels April-to-April returns by the year the period starts."""
import duckdb_threads  # noqa: F401
from chart_record import CHART_UTILS, run_topics, use_chart_utils


def snapshot(fig):
    ax = fig.axes[0]
    return ax.get_title(), ax.get_xlabel(), [tick.get_text() for tick in ax.get_xticklabels()]


def main():
    use_chart_utils(CHART_UTILS)
    topic = "graham-net-net"
    result = run_topics([topic], snapshot)[topic]
    if result["error"]:
        raise SystemExit(result["error"])
    markets = ("us", "japan", "india", "korea", "canada", "hongkong", "uk", "taiwan")
    for market in markets:
        name = f"{market}_annual_returns.png"
        title, xlabel, years = result["figures"][name]
        if not title.endswith(f"Year-by-Year Returns ({years[0]}-{years[-1]})"):
            raise SystemExit(f"{name}: {title!r} disagrees with the start years {years[0]} to {years[-1]}")
        if xlabel != "April to April, by start year":
            raise SystemExit(f"{name}: unexpected x-axis label {xlabel!r}")


if __name__ == "__main__":
    main()
