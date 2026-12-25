"""Percentile and verdict rules (plan section 12). Lower is always better."""
import math
import statistics


def percentile(values, q):
    """Nearest rank. Errors enter as math.inf, so nothing is interpolated."""
    if not values:
        return None
    return sorted(values)[max(0, math.ceil(q / 100 * len(values)) - 1)]


def _exceeds(delta, base_median, pct, abs_):
    if math.isnan(delta) or delta <= 0:
        return False
    if math.isinf(delta):
        return True
    return delta > pct * base_median and delta > abs_


def noise_floor(base, twin):
    """Median difference of two arms that should be equal."""
    a, b = statistics.median(base), statistics.median(twin)
    return 0.0 if a == b else abs(a - b)


def verdict(base, new, pct, abs_=0.0, floor=None):
    """Per-run values. floor: values of the arm that is functionally equal to base."""
    if any(len(v) < 3 or None in v for v in (base, new, *([] if floor is None else [floor]))):
        return {"outcome": "insufficient"}
    mb, mn = statistics.median(base), statistics.median(new)
    out = {"base_median": mb, "new_median": mn}
    spread = 0 if max(base) == min(base) else max(base) - min(base)
    if (pct or abs_) and _exceeds(spread, mb, pct, abs_):    # a zero threshold means full separation only
        return {**out, "outcome": "cannot tell"}
    better, worse = "better", "worse"
    if floor is not None and mb != mn and abs(mb - mn) <= noise_floor(base, floor):
        better = worse = "within noise"
    if max(new) < min(base) and _exceeds(mb - mn, mb, pct, abs_):
        return {**out, "outcome": better}
    if min(new) > max(base) and _exceeds(mn - mb, mb, pct, abs_):
        return {**out, "outcome": worse}
    return {**out, "outcome": "no difference found"}
