# tests/test_cache_outlier_hold_cases.py
"""Outlier hold: table of the thirteen re-computed cases, limits, control cases.

Geometry is SHIFTED on purpose (public repository): every point is an east
offset in metres from a fictitious zone centre in the open Atlantic. Each case
keeps only the accuracy of the predecessor and of the report, the distance
between them and the age of the report; no tracker, place or date appears.

``case_01`` to ``case_13`` are the thirteen foreign exits of one observation
period: eight that a first look flagged (four of them confirmed by the next
report, two discarded, one confirmed late, one too precise to hold) and five far
exits that every later report confirmed. The rule must hold exactly seven.
"""

from __future__ import annotations

import math
from datetime import UTC, datetime

import pytest
from freezegun.api import FrozenDateTimeFactory
from homeassistant.core import HomeAssistant
from homeassistant.util.location import distance as ha_distance

from custom_components.googlefindmy.coordinator.helpers.geo import (
    outlier_hold_criteria_met,
)
from tests import test_cache_outlier_hold as base

ORIGIN = base.ORIGIN
ZONE_ID = base.ZONE_ID
T0 = base.T0
ZONE_RADIUS = 50.0  # literal on purpose; the fixture below makes the harness use it

_coordinator = base._coordinator
_foreign = base._foreign
_push = base._push
_place = base._place
_active_zone = base._active_zone
_hold_store = base._hold_store
_intercept_case = base._intercept_case


@pytest.fixture
def zone_50(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the shared zone set-up build a zone of 50 m instead of its own radius."""
    monkeypatch.setattr(base, "ZONE_RADIUS_M", ZONE_RADIUS)


def _east_at(metres: float, start: float = 0.0) -> float:
    """East offset whose Home Assistant distance from the centre is ``metres``.

    Home Assistant measures on the ellipsoid, the shared offset conversion on a
    sphere; at the zone edge the two differ by decimetres, so the edge tests
    calibrate against Home Assistant's own distance.
    """
    east = metres + start
    for _ in range(4):
        got = ha_distance(ORIGIN[0], ORIGIN[1], *_place(east, 0.0))
        east *= metres / got
    return east


# (predecessor accuracy, report accuracy, distance in metres, report age in s, held)
CASES = [
    pytest.param(5.0, 113.578, 251.0, 897, True, id="case_01"),
    pytest.param(5.0, 112.0, 3420.0, 914, False, id="case_02"),
    pytest.param(5.29, 139.112, 3545.0, 1396, False, id="case_03"),
    pytest.param(10.778, 149.76, 556.0, 703, True, id="case_04"),
    pytest.param(6.846, 187.1, 6659.0, 1057, False, id="case_05"),
    pytest.param(5.685, 106.54, 25003.0, 1856, False, id="case_06"),
    pytest.param(5.012, 101.5, 4964.0, 1390, False, id="case_07"),
    pytest.param(33.352, 194.396, 921.0, 791, True, id="case_08"),
    pytest.param(5.0, 125.217, 382.0, 1888, True, id="case_09"),
    pytest.param(15.471, 99.908, 709.0, 278, True, id="case_10"),
    pytest.param(13.533, 116.0, 173.0, 1149, True, id="case_11"),
    pytest.param(11.483, 55.472, 295.0, 956, False, id="case_12"),
    pytest.param(14.021, 141.067, 346.0, 1193, True, id="case_13"),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(("pred_acc", "acc", "dist", "age", "held"), CASES)
async def test_thirteen_cases(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    zone_50: None,
    pred_acc: float,
    acc: float,
    dist: float,
    age: int,
    held: bool,
) -> None:
    """Predecessor in the zone centre, report ``dist`` metres east, outside the zone."""
    await base._setup_zone(hass)
    coord = _coordinator(hass)
    report = _foreign((dist, 0.0), acc, T0 + age)
    assert dist - ZONE_RADIUS >= acc, "geometry: the report must lie outside the zone"
    assert _active_zone(hass, report) != ZONE_ID

    before = _push(coord, freezer, T0 + 43, _foreign((0.0, 0.0), pred_acc, T0))
    assert _active_zone(hass, before) == ZONE_ID
    after = _push(coord, freezer, T0 + age + 23, report)

    if held:
        assert after["last_seen"] == T0, "the exit was published instead of held"
        assert set(_hold_store(coord)) == {"dev"}
        assert coord.stat_counts["outlier_holds"] == 1
    else:
        assert after["last_seen"] == T0 + age, "the exit was not published"
        assert _hold_store(coord) == {}
        assert coord.stat_counts["outlier_holds"] == 0


def test_table_holds_seven_of_13() -> None:
    """Guard the table itself: seven held, six not, 13 distinct ids."""
    flags = [case.values[4] for case in CASES]
    assert len(CASES) == 13
    assert sum(flags) == 7
    assert len({case.id for case in CASES}) == 13


# ---------------------------------------------------------------------------
# The numeric half of the rule on exact numbers.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("new_acc", "existing_acc", "distance", "expected"),
    [
        (75.0, 5.0, 100.0, False),  # not above 75
        (75.1, 5.0, 100.0, True),
        (99.75, 25.0, 100.0, False),  # factor 3.99
        (100.0, 25.0, 100.0, True),  # factor 4.0
        (100.0, 10.0, 1000.0, True),  # 10.0 radii
        (100.0, 10.0, 1001.0, False),  # 10.01 radii
    ],
)
def test_limits_of_the_numeric_criteria(
    new_acc: float, existing_acc: float, distance: float, expected: bool
) -> None:
    assert (
        outlier_hold_criteria_met(
            new_acc=new_acc, existing_acc=existing_acc, distance_m=distance
        )
        is expected
    )


# ---------------------------------------------------------------------------
# The zone edge with the real zone lookup.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("margin", "held"), [(-0.01, False), (0.01, True)], ids=["inside", "outside"]
)
async def test_zone_edge(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    zone_50: None,
    margin: float,
    held: bool,
) -> None:
    """Distance to the zone minus its radius is the accuracy minus or plus 1 cm."""
    await base._setup_zone(hass)
    coord = _coordinator(hass)
    acc = 100.0
    report = _foreign((_east_at(ZONE_RADIUS + acc + margin), 0.0), acc, T0 + 1149)
    seen_from_centre = ha_distance(
        ORIGIN[0], ORIGIN[1], report["latitude"], report["longitude"]
    )
    assert math.isclose(seen_from_centre - ZONE_RADIUS, acc + margin, abs_tol=0.002)
    assert (_active_zone(hass, report) != ZONE_ID) is held

    _push(coord, freezer, T0 + 43, _foreign((0.0, 0.0), 10.0, T0))
    after = _push(coord, freezer, T0 + 1172, report)

    assert (after["last_seen"] == T0) is held
    assert bool(_hold_store(coord)) is held
    assert coord.stat_counts["outlier_holds"] == int(held)


# ---------------------------------------------------------------------------
# Freshness of the predecessor: the same limit as the accuracy gate (#216).
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("age", "fresh"), [(3899, True), (3900, True), (3901, False), (-1, False)]
)
async def test_freshness_limit_of_the_hold(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    zone_50: None,
    age: int,
    fresh: bool,
) -> None:
    """A report that would be held is held only while the predecessor is fresh."""
    await base._setup_zone(hass)
    coord = _coordinator(hass)
    existing = _push(coord, freezer, T0 + 43, _foreign((0.0, 0.0), 10.0, T0))
    raw = _foreign((150.0, 0.0), 100.0, T0 + 10)
    freezer.move_to(datetime.fromtimestamp(T0 + age, tz=UTC))

    assert _intercept_case(coord, raw, existing) is fresh
    assert bool(_hold_store(coord)) is fresh


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("age", "fresh"), [(3899, True), (3900, True), (3901, False), (-1, False)]
)
async def test_accuracy_gate_has_the_same_freshness_limit(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    zone_50: None,
    age: int,
    fresh: bool,
) -> None:
    """The rejection of #216 ends at the very age where the hold ends."""
    from custom_components.googlefindmy.coordinator import cache

    await base._setup_zone(hass)
    coord = _coordinator(hass)
    existing = _push(coord, freezer, T0 + 43, _foreign((0.0, 0.0), 10.0, T0))
    raw = _foreign((5000.0, 0.0), 1600.0, T0 + 10)
    metrics = cache._GateMetrics(
        new_acc=1600.0, new_acc_raw=1600.0, existing_acc=10.0, dist=5000.0
    )
    freezer.move_to(datetime.fromtimestamp(T0 + age, tz=UTC))

    rejected = cache._accuracy_gate_rejects(coord, "dev", dict(raw), existing, metrics)

    assert rejected is fresh


# ---------------------------------------------------------------------------
# Control cases: exits from outside any zone are never held.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("distance", "acc", "pred_acc", "age"),
    [
        (109.0, 100.0, 10.0, 600),  # numbers meet the rule, predecessor in no zone
        # factor 3.5 and a stale predecessor exclude it as well; only
        # control_01 binds the zone rule on its own
        (223.0, 105.0, 30.0, 9586),
    ],
    ids=["control_01", "control_02"],
)
async def test_predecessor_outside_every_zone_is_never_held(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    zone_50: None,
    distance: float,
    acc: float,
    pred_acc: float,
    age: int,
) -> None:
    """A tracker that was not in a zone leaves none: the report is published."""
    await base._setup_zone(hass)
    coord = _coordinator(hass)
    start = (1000.0, 0.0)
    before = _push(coord, freezer, T0 + 43, _foreign(start, pred_acc, T0))
    assert _active_zone(hass, before) is None
    report = _foreign((start[0] + distance, 0.0), acc, T0 + age)
    assert _active_zone(hass, report) is None

    after = _push(coord, freezer, T0 + age + 23, report)

    assert after["last_seen"] == T0 + age
    assert _hold_store(coord) == {}
    assert coord.stat_counts["outlier_holds"] == 0
    assert coord.get_outlier_hold_state("dev") == "none"
