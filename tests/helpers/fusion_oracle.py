# tests/helpers/fusion_oracle.py
"""Reference model of the aged overlap fusion, for tests only.

Rebuilt from the decision text (sigma_a = sigma_0 + v*dt, inverse-square
weights, the published point clamped to ``bound`` metres from the dominant
input) without importing the integration, so a test built on it checks the
integration against the rule and not against itself. Only ``speed`` and
``bound`` come from the module under test, passed in by the caller.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from typing import NamedTuple

# The integration measures with this mean Earth radius; another radius is
# another metric and would move a clamped point by ~1e-5 m per 10 m.
EARTH_RADIUS_M = 6_371_000.0
# Consumer GPS floor of the fusion (R5); not a tuning value of the aging rule.
FUSED_ACCURACY_FLOOR_M = 5.0

Point = tuple[float, float]


def normalize_epoch(ts: float) -> int:
    """Whole epoch seconds, as the integration stores report stamps.

    Milliseconds (>= 1e11) are scaled to seconds, then truncated; every gap
    and every bound in the rule is taken between such whole seconds.
    """
    if abs(ts) >= 1e11:
        ts /= 1000.0
    return int(ts)


def haversine_m(a: Point, b: Point) -> float:
    """Great-circle distance in metres on the integration's sphere."""
    la1, lo1, la2, lo2 = map(math.radians, (*a, *b))
    h = (
        math.sin((la2 - la1) / 2) ** 2
        + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    )
    return 2 * EARTH_RADIUS_M * math.asin(math.sqrt(h))


def place(origin: Point, east_m: float, north_m: float) -> Point:
    """Return (lat, lon) of an east/north offset in metres from ``origin``."""
    lat = origin[0] + math.degrees(north_m / EARTH_RADIUS_M)
    lon = origin[1] + math.degrees(
        east_m / (EARTH_RADIUS_M * math.cos(math.radians(origin[0])))
    )
    return lat, lon


class Step(NamedTuple):
    """One fusion step of the reference model."""

    fraction: float  # 0 = cached point, 1 = new report
    point: Point
    accuracy: float
    old_dominant: bool
    aged_sigma: float


def fraction_along(
    sigma_old: float,
    sigma_new: float,
    dist_m: float,
    dt_s: float,
    *,
    speed: float,
    bound: float,
) -> tuple[float, bool, float]:
    """Share of the way from the cached point to the report, clamped to ``bound``."""
    aged = sigma_old + speed * max(0.0, dt_s)
    w_old, w_new = aged**-2, sigma_new**-2
    mean = w_new / (w_old + w_new)
    old_dominant = aged < sigma_new
    if dist_m <= 0:
        return mean, old_dominant, aged
    reach = bound / dist_m
    f = min(mean, reach) if old_dominant else max(mean, 1.0 - reach)
    return f, old_dominant, aged


def fuse(
    old: Point,
    sigma_old: float,
    new: Point,
    sigma_new: float,
    dt_s: float,
    *,
    speed: float,
    bound: float,
) -> Step:
    """One overlap fusion step: point linearly interpolated, accuracy floored."""
    f, old_dominant, aged = fraction_along(
        sigma_old, sigma_new, haversine_m(old, new), dt_s, speed=speed, bound=bound
    )
    point = (old[0] + f * (new[0] - old[0]), old[1] + f * (new[1] - old[1]))
    accuracy = max(min(aged, sigma_new), FUSED_ACCURACY_FLOOR_M)
    return Step(f, point, accuracy, old_dominant, aged)


def honesty_bound(
    reports: Iterable[tuple[float, float]], t_new: float, *, speed: float
) -> float:
    """min_i(sigma_i + v*(t_new - t_i)) over (sigma_i, t_i), t_i <= t_new, whole seconds (R3)."""
    n_new = normalize_epoch(t_new)
    return min(
        s + speed * (n_new - normalize_epoch(t))
        for s, t in reports
        if normalize_epoch(t) <= n_new
    )
