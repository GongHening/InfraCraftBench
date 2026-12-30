"""Statistical decision rules (spec §11.3)."""

from __future__ import annotations

import math


def binom_cdf(k: int, n: int, p: float) -> float:
    """P(X <= k) for X ~ Binomial(n, p), computed in log space."""
    if k < 0:
        return 0.0
    if k >= n:
        return 1.0
    total = 0.0
    logp, logq = math.log(p), math.log1p(-p)
    for i in range(0, k + 1):
        lc = math.lgamma(n + 1) - math.lgamma(i + 1) - math.lgamma(n - i + 1)
        total += math.exp(lc + i * logp + (n - i) * logq)
    return min(total, 1.0)


def early_stopping_pass(n: int, bad: int, quantile: float = 0.99, confidence: float = 0.99) -> bool:
    """True if, with the given confidence, the fraction of good requests is at least
    `quantile`: P(Binomial(n, 1 - quantile) <= bad) <= 1 - confidence (MLPerf-style, d = 0)."""
    if n <= 0:
        return False
    return binom_cdf(bad, n, 1 - quantile) <= 1 - confidence


def min_requests(bad: int, quantile: float = 0.99, confidence: float = 0.99) -> int:
    n = bad + 1
    while not early_stopping_pass(n, bad, quantile, confidence):
        n += 1
    return n


def n_seed(p_detect: float, cap: int = 20) -> int:
    """N_seed = max(3, ceil(ln 0.01 / ln(1 - p))), capped (spec §11.5)."""
    if p_detect >= 1:
        return 3
    if p_detect <= 0:
        return cap
    return max(3, min(cap, math.ceil(math.log(0.01) / math.log(1 - p_detect))))
