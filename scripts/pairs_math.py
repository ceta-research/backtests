"""The plain arithmetic the pairs tests check the pairs topics against. It builds nothing on import."""
import math
from datetime import timedelta


def span(first, last):
    return [first + timedelta(days=i) for i in range((last - first).days + 1)]


def mean(xs):
    return sum(xs) / len(xs)


def cov(xs, ys):
    mx, my = mean(xs), mean(ys)
    return sum((x - mx) * (y - my) for x, y in zip(xs, ys))


def pearson(xs, ys):
    den = math.sqrt(cov(xs, xs) * cov(ys, ys))
    return cov(xs, ys) / den if den else float("nan")


def correlated_returns(rho, r):
    """Returns whose sample correlation with the returns `r` is exactly rho, with r's mean and variance."""
    e = [math.sin(1.7 * i) for i in range(len(r))]
    rc, ec = [x - mean(r) for x in r], [x - mean(e) for x in e]
    ec = [y - cov(e, r) / cov(r, r) * x for x, y in zip(rc, ec)]            # orthogonal to r
    scale = math.sqrt(cov(r, r) / sum(y * y for y in ec))
    return [mean(r) + rho * x + math.sqrt(1.0 - rho * rho) * scale * y for x, y in zip(rc, ec)]


def zscore(window):
    m = mean(window)
    return (window[-1] - m) / math.sqrt(sum((x - m) ** 2 for x in window) / (len(window) - 1))


def common_logs(pa, pb, first, last):
    days = [d for d in span(first, last) if d in pa and d in pb]
    return [math.log(pa[d]) for d in days], [math.log(pb[d]) for d in days]


def ols_beta(pa, pb, first, last):
    la, lb = common_logs(pa, pb, first, last)
    return cov(la, lb) / cov(lb, lb)


def spread_vol(pa, pb, first, last, beta=None):
    """Annualised deviation of the daily change of log A - beta * log B; beta: the window's own OLS slope."""
    beta = ols_beta(pa, pb, first, last) if beta is None else beta
    la, lb = common_logs(pa, pb, first, last)
    s = [x - beta * y for x, y in zip(la, lb)]
    ds = [y - x for x, y in zip(s, s[1:])]
    return math.sqrt(cov(ds, ds) / (len(ds) - 1)) * math.sqrt(252)
