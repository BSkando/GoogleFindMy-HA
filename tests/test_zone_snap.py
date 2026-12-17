# tests/test_zone_snap.py
"""Rules of ``zone_snap``: which point stands for a tracker inside its zone.

The geometry is checked against a dense grid, the zone rules against the zone
component of the installed Home Assistant. Zones and points are fictitious, see
``tests/test_device_tracker_zone_snap.py``.
"""

from __future__ import annotations

import math
from itertools import product
from types import SimpleNamespace
from typing import Any

import pytest
from homeassistant.core import HomeAssistant
from hypothesis import assume, given, settings
from hypothesis import strategies as st

from custom_components.googlefindmy import zone_snap
from custom_components.googlefindmy.const import OPT_SEMANTIC_LOCATIONS
from custom_components.googlefindmy.coordinator import cache
from custom_components.googlefindmy.coordinator.helpers.geo import recorded_position
from custom_components.googlefindmy.zone_snap import (
    SnapAnchor,
    SnapResult,
    is_assigned_position,
    nearest_lens_point,
    snap_into_active_zone,
    zone_membership,
)
from tests.helpers.config_entries_stub import make_config_entry
from tests.test_device_tracker_zone_snap import (
    ANCHOR,
    LAT,
    LON,
    OUTSIDE,
    RADIUS_M,
    at,
    from_centre,
    metres,
    set_zone,
    setup_zones,
)

SEEN = 1_900_000_000.0
MAX_AGE = 3900.0
PROPERTY = settings(max_examples=300, deadline=None, derandomize=True)


def _snap(  # noqa: PLR0913 - mirrors the function under test
    hass: HomeAssistant,
    east: float,
    north: float,
    accuracy: Any,
    previous: SnapResult | None = None,
    seen: float | None = SEEN,
) -> SnapResult:
    return snap_into_active_zone(
        hass,
        *at(east, north),
        accuracy,
        previous=previous,
        seen=seen,
        max_anchor_age=MAX_AGE,
    )


def _point(result: SnapResult) -> tuple[float, float]:
    return result.latitude, result.longitude


def _assert_measured(
    result: SnapResult, east: float, north: float, *, anchored: bool
) -> None:
    assert not result.snapped
    assert _point(result) == at(east, north)
    assert (result.anchor is not None) is anchored
    assert (result.key is not None) is anchored
    if result.anchor is not None:
        assert (result.anchor.latitude, result.anchor.longitude) == at(east, north)


# ---------------------------------------------------------------------------
# Which zones a fix touches: Home Assistant answers, not this module
# ---------------------------------------------------------------------------

_OFFSET = st.floats(-150, 150)
_RADIUS = st.floats(15, 120)
_ACCURACY = st.floats(5, 150)
_ZONE = st.tuples(_OFFSET, _OFFSET, _RADIUS)
_RANDOM_ZONES = {
    "test_a": (0.0, 0.0, RADIUS_M),
    "test_b": (10.0, 0.0, 20.0),
    "test_c": (0.0, 10.0, 30.0),
    "test_p": (0.0, 0.0, 40.0),
}


def _place(hass: HomeAssistant, drawn: tuple[tuple[float, float, float], ...]) -> None:
    for name, (east, north, radius) in zip(_RANDOM_ZONES, drawn, strict=True):
        set_zone(hass, name, at(east, north), radius, passive=name == "test_p")


@pytest.mark.asyncio
async def test_membership_matches_the_cache_zone_verdict(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """The tracker's question and the cache's question have one answer."""
    await setup_zones(hass, _RANDOM_ZONES, passive=("test_p",))
    active = 0

    @PROPERTY
    @given(
        st.tuples(_ZONE, _ZONE, _ZONE, _ZONE),
        st.floats(-400, 400),
        st.floats(-400, 400),
        _ACCURACY,
    )
    def check(drawn: Any, east: float, north: float, accuracy: float) -> None:
        nonlocal active
        _place(hass, drawn)
        membership = zone_membership(hass, *at(east, north), accuracy)
        verdict = cache._zone_verdict(hass, *at(east, north), accuracy)
        assert membership.active == verdict
        assert verdict is None or verdict in membership.zones
        active += verdict is not None

    check()
    assert active >= 50


def test_membership_delegates_to_ha_zone(monkeypatch: pytest.MonkeyPatch) -> None:
    """No zone rule of its own: what Home Assistant answers is what comes back."""
    asked: list[tuple[Any, ...]] = []

    def answer(*args: Any) -> tuple[Any, list[str]]:
        asked.append(args)
        return SimpleNamespace(entity_id="zone.one"), ["zone.one", "zone.two"]

    monkeypatch.setattr(zone_snap, "ha_zone", SimpleNamespace(async_in_zones=answer))
    hass: Any = object()
    membership = zone_membership(hass, 1.0, 2.0, 3.0)
    assert membership.active == "zone.one"
    assert membership.zones == {"zone.one", "zone.two"}
    assert asked == [(hass, 1.0, 2.0, 3.0)]


@pytest.mark.asyncio
async def test_floor_path_follows_the_installed_zone_rule(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without ``async_in_zones`` the nearest centre wins, as that release says."""
    from homeassistant.components import zone

    await setup_zones(
        hass,
        {
            "test_a": (0, 0, RADIUS_M),
            "test_b": (0, -200, 20),
            "test_p": (0, 60, 80),
        },
        passive=("test_p",),
    )
    fix = (*at(0, -97.5), 90.0)
    installed = zone_membership(hass, *fix)
    assert installed.zones == {"zone.test_a", "zone.test_b", "zone.test_p"}
    if hasattr(zone, "async_in_zones"):
        assert installed.active == "zone.test_b", "both rules choose the same here"

    def nearest_centre(hass: Any, lat: float, lon: float, radius: float) -> Any:
        touched = [
            state
            for state in hass.states.async_all("zone")
            if not state.attributes["passive"] and zone.in_zone(state, lat, lon, radius)
        ]
        return min(
            touched,
            key=lambda s: metres(
                (lat, lon), (s.attributes["latitude"], s.attributes["longitude"])
            ),
            default=None,
        )

    monkeypatch.setattr(
        zone_snap,
        "ha_zone",
        SimpleNamespace(async_active_zone=nearest_centre, in_zone=zone.in_zone),
    )
    membership = zone_membership(hass, *fix)
    assert membership.active == "zone.test_a"
    assert membership.zones == installed.zones

    result = _snap(hass, 0, -97.5, 90.0)
    assert result.snapped
    assert from_centre(_point(result)) < RADIUS_M


# ---------------------------------------------------------------------------
# The geometry: nearest point of a lens
# ---------------------------------------------------------------------------


def test_snap_is_the_nearest_lens_point_to_the_anchor() -> None:
    """No point of a dense grid over both discs is nearer to the anchor."""
    step = 0.25
    checked = 0

    @PROPERTY
    @given(
        st.tuples(*[st.floats(-25, 25)] * 4),
        st.floats(3, 20),
        st.floats(5, 20),
    )
    def check(drawn: Any, accuracy: float, radius: float) -> None:
        nonlocal checked
        ax, ay, px, py = drawn
        assume(math.hypot(px, py) < accuracy + radius)
        best = math.inf
        count = int(accuracy / step)
        for i in range(-count, count + 1):
            for j in range(-count, count + 1):
                x, y = px + i * step, py + j * step
                if (
                    math.hypot(x - px, y - py) <= accuracy
                    and math.hypot(x, y) <= radius
                ):
                    best = min(best, math.hypot(x - ax, y - ay))
        assume(best < math.inf)
        q = nearest_lens_point((ax, ay), (px, py), accuracy, (0.0, 0.0), radius)
        assert q is not None
        assert math.dist(q, (px, py)) <= accuracy + 1e-6
        assert math.hypot(*q) <= radius + 1e-6
        assert math.dist(q, (ax, ay)) <= best + 0.36
        checked += 1

    check()
    assert checked >= 100


def test_corner_of_the_lens_is_chosen_when_it_is_nearest() -> None:
    """Neither projection lies in both discs here, only the rims' crossing does."""
    q = nearest_lens_point((7.43, 4.16), (15.0, 0.0), 6.0, (0.0, 0.0), 10.0)
    assert q == pytest.approx((9.6333, 2.6833), abs=1e-3)


@pytest.mark.parametrize(
    ("anchor", "point", "accuracy", "expected"),
    [
        pytest.param((50, 0), (0, 0), 10, (10, 0), id="same_centre"),
        pytest.param((100, 0), (0, 0), 200, (94, 0), id="zone_within_accuracy"),
        pytest.param((50, 0), (20, 0), 10, (30, 0), id="accuracy_within_zone"),
        pytest.param((5, 5), (0, 0), 20, (5, 5), id="anchor_in_both"),
        pytest.param((0, 0), (200, 0), 50, None, id="apart"),
    ],
)
def test_concentric_and_degenerate_geometry(
    anchor: tuple[float, float],
    point: tuple[float, float],
    accuracy: float,
    expected: tuple[float, float] | None,
) -> None:
    q = nearest_lens_point(anchor, point, accuracy, (0.0, 0.0), 94.0)
    assert q == (None if expected is None else pytest.approx(expected))


@pytest.mark.asyncio
async def test_unusable_zone_radius_publishes_the_measured_point(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    await setup_zones(hass)
    for radius in (0.5, 1.0, "95", None, math.nan, math.inf):
        set_zone(hass, "test_a", (LAT, LON), radius)
        _assert_measured(_snap(hass, 10, 0, 20.0), 10, 0, anchored=False)


# ---------------------------------------------------------------------------
# When the point is moved and when it is not
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_point_outside_the_circle_but_in_the_zone_is_moved_inside(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    await setup_zones(hass)
    result = _snap(hass, *OUTSIDE)
    assert result.snapped
    assert from_centre(_point(result)) < RADIUS_M
    assert result.anchor == SnapAnchor("zone.test_a", *_point(result), SEEN)


@pytest.mark.asyncio
async def test_without_anchor_the_point_moves_to_the_nearest_zone_point(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """The shortest way into the circle, no deeper than the tolerance needs."""
    await setup_zones(hass)
    scale = 94.0 / math.hypot(*OUTSIDE[:2])
    expected = at(OUTSIDE[0] * scale, OUTSIDE[1] * scale)
    assert metres(_point(_snap(hass, *OUTSIDE)), expected) < 0.05


@pytest.mark.parametrize(
    ("east", "north"), [(0, 94.5), (0, 90), (50, 50), (0, 0)], ids=str
)
@pytest.mark.asyncio
async def test_point_inside_the_zone_circle_is_never_moved(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    east: float,
    north: float,
) -> None:
    """Also not within the tolerance of the rim, and not with an anchor."""
    await setup_zones(hass)
    previous = _snap(hass, *ANCHOR)
    for before in (None, previous):
        _assert_measured(
            _snap(hass, east, north, 60.0, before), east, north, anchored=True
        )


@pytest.mark.parametrize(
    ("large", "small", "fix"),
    [
        pytest.param(100.0, (60, 0, 20), (0, 0, 100.0), id="centre_of_the_large"),
        pytest.param(95.0, (125, 0, 26), (90, 0, 40.0), id="near_the_small"),
    ],
)
@pytest.mark.asyncio
async def test_point_in_a_larger_zone_is_not_pulled_into_a_smaller_neighbour(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    large: float,
    small: tuple[float, float, float],
    fix: tuple[float, float, float],
) -> None:
    """The active zone can be another one than the circle the point lies in."""
    await setup_zones(hass, {"test_a": (0, 0, large), "test_b": small})
    _assert_measured(_snap(hass, *fix), *fix[:2], anchored=True)


@pytest.mark.asyncio
async def test_edge_band_without_overlap_publishes_measured(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """The fix reaches into the zone by less than the tolerance."""
    await setup_zones(hass)
    assert zone_membership(hass, *at(154.5, 0), 60.0).active == "zone.test_a"
    _assert_measured(_snap(hass, 154.5, 0, 60.0), 154.5, 0, anchored=True)


@pytest.mark.asyncio
async def test_no_active_zone_means_no_snap(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    await setup_zones(hass)
    previous = _snap(hass, *ANCHOR)
    _assert_measured(_snap(hass, 300, 0, 20.0, previous), 300, 0, anchored=False)


@pytest.mark.asyncio
async def test_passive_only_means_no_snap(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    await setup_zones(hass, passive=("test_a",))
    assert zone_membership(hass, *at(120, 0), 60.0).zones == {"zone.test_a"}
    _assert_measured(_snap(hass, 120, 0, 60.0), 120, 0, anchored=False)


@pytest.mark.asyncio
async def test_large_zones_snap_in_every_direction(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """The plane is calibrated at the zone, so the rim is met all around."""
    await setup_zones(hass)
    sizes = [*product((0.0, 45.0, 65.0), (95.0, 300.0, 1000.0, 2000.0)), (78.0, 5000.0)]
    for (latitude, radius), step in product(sizes, range(8)):
        centre = (latitude, LON)
        set_zone(hass, "test_a", centre, radius)
        north = metres(centre, (latitude + 1e-4, LON)) / 1e-4
        east = metres(centre, (latitude, LON + 1e-4)) / 1e-4
        angle = step * math.pi / 4
        point = (
            latitude + (radius + 30) * math.cos(angle) / north,
            LON + (radius + 30) * math.sin(angle) / east,
        )
        result = snap_into_active_zone(
            hass, *point, 60.0, previous=None, seen=SEEN, max_anchor_age=MAX_AGE
        )
        assert result.snapped, (latitude, radius, step)
        shortfall = radius - metres(_point(result), centre)
        assert 0 < shortfall < 2 * max(1.0, 1e-3 * radius), (latitude, radius, step)


# ---------------------------------------------------------------------------
# What a moved point must keep
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_moved_point_keeps_the_active_zone_and_every_membership(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """State, zone triggers and ``in_zones`` do not depend on the moved point."""
    await setup_zones(hass, _RANDOM_ZONES, passive=("test_p",))
    moved = 0

    @PROPERTY
    @given(
        st.tuples(_ZONE, _ZONE, _ZONE, _ZONE),
        st.floats(-250, 250),
        st.floats(-250, 250),
        _ACCURACY,
    )
    def check(drawn: Any, east: float, north: float, accuracy: float) -> None:
        nonlocal moved
        _place(hass, drawn)
        result = _snap(hass, east, north, accuracy)
        if not result.snapped:
            assert _point(result) == at(east, north)
            return
        moved += 1
        before = zone_membership(hass, *at(east, north), accuracy)
        assert zone_membership(hass, *_point(result), accuracy) == before
        assert result.anchor is not None and result.anchor.zone_id == before.active
        index = [f"zone.{name}" for name in _RANDOM_ZONES].index(str(before.active))
        zone_east, zone_north, radius = drawn[index]
        assert metres(_point(result), at(zone_east, zone_north)) < radius

    check()
    # Only guards that the property is exercised at all. The count moves with
    # Hypothesis' pool of local constants, which it collects from every loaded
    # module of this repository, so it changes with the code base and with how
    # much of the suite is collected (49 to 60 of 300 observed); a floor near
    # that range fails for reasons unrelated to zone snapping.
    assert moved >= 25


@pytest.mark.asyncio
async def test_shift_never_exceeds_the_accuracy(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """The shown point is one the measurement allows, with and without an anchor."""
    await setup_zones(hass)
    moved = 0

    @PROPERTY
    @given(
        st.tuples(st.floats(-60, 60), st.floats(-60, 60)),
        st.floats(0, 2 * math.pi),
        st.floats(0, 1),
        _ACCURACY,
    )
    def check(
        anchor: tuple[float, float], angle: float, share: float, accuracy: float
    ) -> None:
        nonlocal moved
        reach = RADIUS_M + share * accuracy
        east, north = reach * math.cos(angle), reach * math.sin(angle)
        for previous in (None, _snap(hass, *anchor, 10.0)):
            result = _snap(hass, east, north, accuracy, previous)
            moved += result.snapped
            shift = metres(_point(result), at(east, north))
            assert shift <= accuracy * 1.001 + 0.05

    check()
    assert moved >= 50


@pytest.mark.asyncio
async def test_zone_centre_with_zone_radius_would_change_the_state(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """Why the point is not simply put on the centre: a nested zone takes over."""
    await setup_zones(hass, {"test_a": (0, 0, RADIUS_M), "test_b": (0, 0, 11)})
    assert zone_membership(hass, *at(120, 0), RADIUS_M).active == "zone.test_a"
    if hasattr(zone_snap.ha_zone, "async_in_zones"):
        assert zone_membership(hass, LAT, LON, RADIUS_M).active == "zone.test_b"
    assert zone_membership(hass, LAT, LON, RADIUS_M).zones != (
        zone_membership(hass, *at(120, 0), RADIUS_M).zones
    )


@pytest.mark.asyncio
async def test_snap_is_refused_when_it_would_enter_another_zone(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    await setup_zones(hass, {"test_a": (0, 0, RADIUS_M), "test_b": (20, 0, 20)})
    assert zone_membership(hass, *at(101, 0), 60.0).zones == {"zone.test_a"}
    assert "zone.test_b" in zone_membership(hass, *at(94, 0), 60.0).zones
    _assert_measured(_snap(hass, 101, 0, 60.0), 101, 0, anchored=True)


@pytest.mark.asyncio
async def test_snap_is_refused_when_it_would_leave_a_passive_zone(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """Passive zones are no target, but triggers watch them all the same."""
    await setup_zones(
        hass, {"test_a": (0, 0, RADIUS_M), "test_p": (190, 0, 15)}, passive=("test_p",)
    )
    touched = zone_membership(hass, *at(120, 0), 60.0)
    assert touched.zones == {"zone.test_a", "zone.test_p"}
    _assert_measured(_snap(hass, 120, 0, 60.0), 120, 0, anchored=True)


@pytest.mark.asyncio
async def test_snapped_point_is_inside_the_tolerance_band(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wrong plane is caught by the distance Home Assistant measures."""
    await setup_zones(hass)
    result = _snap(hass, 0, 115, 60.0)
    assert result.snapped
    assert RADIUS_M - 1.1 < from_centre(_point(result)) < RADIUS_M

    north, east = zone_snap._plane_scale(LAT, LON)
    monkeypatch.setattr(zone_snap, "_plane_scale", lambda *_: (north * 0.98, east))
    _assert_measured(_snap(hass, 0, 115, 60.0), 0, 115, anchored=True)


@pytest.mark.asyncio
async def test_shift_beyond_the_accuracy_is_refused(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A wrong plane may not move the point further than the accuracy allows.

    The anchor lies just outside the accuracy circle and well inside the zone, so
    only the limit on the shift can refuse it here.
    """
    await setup_zones(hass)
    previous = _snap(hass, 39.5, 0, 10.0)
    result = _snap(hass, 100, 0, 60.0, previous)
    assert result.snapped
    assert metres(_point(result), at(100, 0)) <= 60.0 * 1.001 + 0.05

    north, east = zone_snap._plane_scale(LAT, LON)
    monkeypatch.setattr(zone_snap, "_plane_scale", lambda *_: (north, east * 0.98))
    _assert_measured(_snap(hass, 100, 0, 60.0, previous), 100, 0, anchored=True)


# ---------------------------------------------------------------------------
# The anchor
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_projection_alone_would_leave_the_zone(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """The point nearest to the anchor within the accuracy lies outside here."""
    await setup_zones(hass)
    previous = _snap(hass, 69.8, 39.1, 10.0)
    ratio = 56.4 / math.dist((69.8, 39.1), (141, 0))
    alone = at(141 + ratio * (69.8 - 141), ratio * 39.1)
    assert from_centre(alone) > RADIUS_M

    result = _snap(hass, 141, 0, 56.4, previous)
    assert result.snapped
    assert from_centre(_point(result)) < RADIUS_M


@pytest.mark.asyncio
async def test_snap_stays_within_the_previous_circle_when_the_circles_overlap(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """Overlapping measurements: the shown point agrees with both of them."""
    await setup_zones(hass)
    previous = _snap(hass, 0, -80, 50.0)
    result = _snap(hass, 100, -50, 70.0, previous)
    assert result.snapped
    assert metres(_point(result), at(0, -80)) <= 50.0
    assert metres(_point(result), at(100, -50)) <= 70.05


@pytest.mark.asyncio
async def test_anchor_that_pulls_into_another_zone_is_set_aside(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """The anchor chooses among allowed points, it never prevents one.

    Drawn towards the anchor the point would touch the small zone and is refused;
    the nearest zone point touches no other zone and is shown.
    """
    await setup_zones(hass, {"test_a": (0, 0, RADIUS_M), "test_b": (0, 75.7, 10)})
    previous = _snap(hass, -15.7, 44.5, 10.0)
    assert previous.anchor is not None and previous.anchor.zone_id == "zone.test_a"
    alone = _snap(hass, -135.8, 76.3, 75.4)
    result = _snap(hass, -135.8, 76.3, 75.4, previous)
    assert result.snapped
    assert _point(result) == _point(alone)


@pytest.mark.parametrize(
    ("age", "pulls"),
    [(MAX_AGE - 1, True), (MAX_AGE, True), (MAX_AGE + 1, False), (-MAX_AGE - 1, False)],
)
@pytest.mark.asyncio
async def test_old_anchor_does_not_pull(
    hass: HomeAssistant, use_real_homeassistant_modules: None, age: float, pulls: bool
) -> None:
    await setup_zones(hass)
    previous = _snap(hass, *ANCHOR, seen=SEEN - age)
    result = _snap(hass, *OUTSIDE, previous)
    apart = metres(_point(result), _point(_snap(hass, *OUTSIDE)))
    assert apart > 10.0 if pulls else apart == 0.0


@pytest.mark.parametrize(("old", "new"), [(None, SEEN), (SEEN, None), (None, None)])
@pytest.mark.asyncio
async def test_missing_stamp_does_not_pull(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    old: float | None,
    new: float | None,
) -> None:
    """An unknown age is not a young one."""
    await setup_zones(hass)
    previous = _snap(hass, *ANCHOR, seen=old)
    result = _snap(hass, *OUTSIDE, previous, seen=new)
    assert _point(result) == _point(_snap(hass, *OUTSIDE))


# ---------------------------------------------------------------------------
# Same input, same result
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_same_input_reuses_the_result_without_recomputing(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    await setup_zones(hass)
    calls: list[Any] = []
    monkeypatch.setattr(
        zone_snap,
        "nearest_lens_point",
        lambda *args: (calls.append(args), nearest_lens_point(*args))[1],
    )
    first = _snap(hass, *OUTSIDE, _snap(hass, *ANCHOR))
    assert len(calls) == 1
    assert _snap(hass, *OUTSIDE, first) == first
    assert len(calls) == 1


@pytest.mark.asyncio
async def test_reused_result_takes_the_newer_stamp(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """The same point measured again is as young as the new measurement."""
    await setup_zones(hass)
    first = _snap(hass, *OUTSIDE)
    later = _snap(hass, *OUTSIDE, first, seen=SEEN + 100)
    unknown = _snap(hass, *OUTSIDE, later, seen=None)
    assert later.anchor is not None and unknown.anchor is not None
    assert later.anchor.seen == unknown.anchor.seen == SEEN + 100
    assert _point(first) == _point(later) == _point(unknown)


@pytest.mark.asyncio
async def test_zone_change_recomputes_the_point(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """A new zone may forbid the moved point, a removed one may allow it."""
    await setup_zones(hass)
    first = _snap(hass, 120, 0, 60.0)
    assert first.snapped

    set_zone(hass, "test_b", at(30, 0), 5)
    await hass.async_block_till_done()
    refused = _snap(hass, 120, 0, 60.0, first)
    _assert_measured(refused, 120, 0, anchored=True)

    hass.states.async_remove("zone.test_b")
    await hass.async_block_till_done()
    assert _snap(hass, 120, 0, 60.0, refused).snapped


@pytest.mark.parametrize("change", ["radius", "centre", "passive", "unavailable"])
@pytest.mark.asyncio
async def test_every_property_of_a_zone_counts_as_a_change(
    hass: HomeAssistant, use_real_homeassistant_modules: None, change: str
) -> None:
    """The moved point fits the zone as it is now, not as it was."""
    await setup_zones(hass)
    first = _snap(hass, 120, 0, 70.0)
    assert first.snapped
    if change == "unavailable":
        before = hass.states.get("zone.test_a")
        assert before is not None
        hass.states.async_set("zone.test_a", "unavailable", before.attributes)
    centre = at(0, 20) if change == "centre" else (LAT, LON)
    radius = 80.0 if change == "radius" else RADIUS_M
    if change != "unavailable":
        set_zone(hass, "test_a", centre, radius, passive=change == "passive")

    result = _snap(hass, 120, 0, 70.0, first)

    if change in ("passive", "unavailable"):
        _assert_measured(result, 120, 0, anchored=False)
    else:
        assert metres(_point(first), centre) > radius, "the change forbids the point"
        assert result.snapped
        assert metres(_point(result), centre) < radius


# ---------------------------------------------------------------------------
# Failures and provenance
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_unusable_accuracy_publishes_the_measured_point(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    await setup_zones(hass)
    for accuracy in (None, 0.0, -1.0, math.nan, math.inf):
        result = _snap(hass, *OUTSIDE[:2], accuracy)
        _assert_measured(result, *OUTSIDE[:2], anchored=False)


@pytest.mark.parametrize(
    "failure", ["exception", "unavailable", "no_radius", "no_hass"]
)
@pytest.mark.asyncio
async def test_failures_publish_the_measured_point(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    failure: str,
) -> None:
    """Whatever goes wrong, the measurement is shown and no place is logged."""
    await setup_zones(hass)
    previous = _snap(hass, *ANCHOR)
    caplog.set_level("DEBUG")
    caplog.clear()
    target: Any = hass
    if failure == "exception":

        def fail(*_args: Any) -> Any:
            raise RuntimeError(f"zone.test_a {at(*OUTSIDE[:2])}")

        monkeypatch.setattr(zone_snap, "zone_membership", fail)
    elif failure == "unavailable":
        hass.states.async_set("zone.test_a", "unavailable")
    elif failure == "no_radius":
        hass.states.async_set("zone.test_a", "0", {"latitude": LAT, "longitude": LON})
    else:
        target = SimpleNamespace()
    _assert_measured(_snap(target, *OUTSIDE, previous), *OUTSIDE[:2], anchored=False)
    ours = [r.getMessage() for r in caplog.records if r.name == zone_snap.__name__]
    assert len(ours) == (0 if failure == "unavailable" else 1)
    for text in ours:
        assert "test_a" not in text
        assert str(at(*OUTSIDE[:2])[0]) not in text


@pytest.mark.asyncio
async def test_zone_across_the_date_line_publishes_the_measured_point(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """Home Assistant measures across the line, the local plane does not."""
    await setup_zones(hass)
    set_zone(hass, "test_a", (LAT, 179.9995), RADIUS_M)
    point = (LAT, -179.9990)
    assert zone_membership(hass, *point, 60.0).active == "zone.test_a"
    result = snap_into_active_zone(
        hass, *point, 60.0, previous=None, seen=SEEN, max_anchor_age=MAX_AGE
    )
    assert result == SnapResult(*point, snapped=False, anchor=None, key=None)


def _assigned(
    hass: Any, east: float, north: float, accuracy: float, entry: Any = None
) -> bool:
    lat, lon = at(east, north)
    row = {"latitude": lat, "longitude": lon, "accuracy": accuracy}
    return is_assigned_position(hass, row, entry or make_config_entry())


@pytest.mark.asyncio
async def test_home_zone_centre_from_the_google_home_filter_stays_unchanged(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """The filter's row: radius of the home zone, at most a fusion step away."""
    await setup_zones(hass, {"home": (0, 0, 100), "test_b": (60, 0, 20)})
    assert not _snap(hass, 0, 0, 100.0).snapped
    assert _assigned(hass, 0, 0, 100.0)
    assert _assigned(hass, cache.FUSION_MAX_SHIFT_M, 0, 100.0)
    assert not _assigned(hass, cache.FUSION_MAX_SHIFT_M + 0.5, 0, 100.0)
    assert not _assigned(hass, 0, 0, 99.0)
    assert not _assigned(hass, 60, 0, 20.0), "only the home zone is the filter's"

    # The filter skips these two, so nothing it set can lie there.
    set_zone(hass, "home", (LAT, LON), 100, passive=True)
    assert not _assigned(hass, 0, 0, 100.0)
    hass.states.async_set("zone.home", "unavailable")
    assert not _assigned(hass, 0, 0, 100.0)


@pytest.mark.asyncio
async def test_place_mapping_is_read_like_the_coordinator_reads_it(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """Options before data, unusable entries skipped, in doubt not measured."""
    lat, lon = at(0, 110)
    shed = {"latitude": str(lat), "longitude": lon, "accuracy": 25.0}
    places = {"none": None, "half": {"latitude": lat}, "text": {"latitude": "x"}}
    key = OPT_SEMANTIC_LOCATIONS
    in_data = make_config_entry(data={key: {**places, "Shed": shed}})
    assert _assigned(hass, 0, 110, 25.0, in_data)
    assert not _assigned(hass, 0, 111, 25.0, in_data)
    in_data.options[key] = {}
    assert not _assigned(hass, 0, 110, 25.0, in_data)
    in_data.options[key] = None
    assert not _assigned(hass, 0, 110, 25.0, in_data)
    assert _assigned(SimpleNamespace(), 0, 110, 25.0), "no zones to rule it out"


# ---------------------------------------------------------------------------
# Reading a published position back
# ---------------------------------------------------------------------------


def test_recorded_position_prefers_the_measured_pair() -> None:
    attributes = {
        "latitude": 1.0,
        "longitude": 2.0,
        "measured_latitude": 3.0,
        "measured_longitude": 4.0,
        "last_latitude": 5.0,
        "last_longitude": 6.0,
    }
    assert recorded_position(attributes) == (3.0, 4.0)
    del attributes["measured_latitude"], attributes["measured_longitude"]
    assert recorded_position(attributes) == (1.0, 2.0)
    del attributes["latitude"], attributes["longitude"]
    assert recorded_position(attributes) == (5.0, 6.0)
    assert recorded_position({}) == (None, None)


@pytest.mark.parametrize(
    ("attributes", "expected"),
    [
        ({"measured_latitude": 3.0}, (None, None)),
        ({"measured_longitude": 4.0}, (None, None)),
        ({"measured_latitude": 3.0, "measured_longitude": None}, (None, None)),
        ({"measured_latitude": math.nan, "measured_longitude": 4.0}, (None, None)),
        ({"measured_latitude": 91.0, "measured_longitude": 4.0}, (None, None)),
        ({"latitude": None}, (5.0, 6.0)),
        ({"longitude": math.nan}, (5.0, 6.0)),
        ({"latitude": None, "last_longitude": None}, (None, None)),
    ],
)
def test_recorded_position_never_returns_half_or_mixed_pairs(
    attributes: dict[str, Any], expected: tuple[Any, Any]
) -> None:
    """One whole pair from one source, or nothing."""
    recorded = {
        "latitude": 1.0,
        "longitude": 2.0,
        "last_latitude": 5.0,
        "last_longitude": 6.0,
        **attributes,
    }
    assert recorded_position(recorded) == expected
