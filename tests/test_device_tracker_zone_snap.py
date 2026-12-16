# tests/test_device_tracker_zone_snap.py
"""The published position stays in the zone Home Assistant puts the tracker in.

Home Assistant assigns a tracker to a zone with its accuracy as tolerance, so a
tracker can be "in the zone" while its point lies outside the circle. These tests
pin what the tracker publishes in that case, what it leaves alone, and that the
readers which take a published state back into the coordinator read the measured
position, never the moved one.

Geometry is fictitious: east/north offsets in metres from a point in the open
Atlantic. The reported incidents keep their distances, accuracies and time
offsets; the zones around them are invented, without calendar dates.

This module imports no identifier of the feature, so it also runs against a
checkout without it and fails there on the published position.
"""

from __future__ import annotations

import math
import time
from collections.abc import Mapping
from datetime import UTC, datetime
from types import MappingProxyType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from freezegun.api import FrozenDateTimeFactory
from homeassistant.core import HomeAssistant
from homeassistant.util.location import distance

# Bound here, not inside a test: a first import of the platform under
# ``use_real_homeassistant_modules`` would keep a module generation that the
# fixture drops again, and patches of neighbouring tests would miss it.
from custom_components.googlefindmy import device_tracker as tracker_module
from custom_components.googlefindmy.const import DOMAIN, OPT_SEMANTIC_LOCATIONS
from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.coordinator import main as coordinator_main
from custom_components.googlefindmy.coordinator import registry as coordinator_registry
from custom_components.googlefindmy.location_row_markers import (
    substitute_zone_accuracy,
)
from tests.helpers.config_entries_stub import make_config_entry
from tests.test_cache_outlier_hold import _coordinator
from tests.test_device_tracker_tick_writes import _tracker, _wire_entity_write_path

LAT, LON = 40.0, -30.0  # fictitious, not a place anyone lives
RADIUS_M = 95.0
DEVICE = "dev-1"
OPTION = "zone_snap_enabled"
MEASURED = ("measured_latitude", "measured_longitude")

# (zone, east_m, north_m, radius_m); ``test_a`` is the zone most tests need.
Zones = Mapping[str, tuple[float, float, float]]
ONE_ZONE: Zones = {"test_a": (0.0, 0.0, RADIUS_M)}

_STEP_DEG = 1e-4
_NORTH = (distance(LAT, LON, LAT + _STEP_DEG, LON) or 0.0) / _STEP_DEG
_EAST = (distance(LAT, LON, LAT, LON + _STEP_DEG) or 0.0) / _STEP_DEG


def at(east_m: float, north_m: float) -> tuple[float, float]:
    """Return (lat, lon) of an east/north offset from the fictitious origin."""
    return LAT + north_m / _NORTH, LON + east_m / _EAST


def metres(a: tuple[float, float], b: tuple[float, float]) -> float:
    """Distance as Home Assistant computes it."""
    result = distance(*a, *b)
    assert result is not None
    return result


def from_centre(point: tuple[float, float]) -> float:
    return metres(point, (LAT, LON))


def set_zone(
    hass: HomeAssistant,
    name: str,
    centre: tuple[float, float],
    radius: Any,
    *,
    passive: bool = False,
) -> None:
    """Create or change one zone state."""
    hass.states.async_set(
        f"zone.{name}",
        "0",
        {
            "latitude": centre[0],
            "longitude": centre[1],
            "radius": radius,
            "friendly_name": name,
            "passive": passive,
        },
    )


async def setup_zones(
    hass: HomeAssistant, zones: Zones = ONE_ZONE, *, passive: tuple[str, ...] = ()
) -> None:
    """Load zones; every one of them must be found at its own centre."""
    from homeassistant.components import zone

    zone.async_setup_track_zone_entity_ids(hass)
    for name, (east, north, radius) in zones.items():
        set_zone(hass, name, at(east, north), radius, passive=name in passive)
    await hass.async_block_till_done()
    for name, (east, north, _radius) in zones.items():
        state = hass.states.get(f"zone.{name}")
        assert state is not None and zone.in_zone(state, *at(east, north), 0.0)
        if name not in passive:
            assert zone.async_active_zone(hass, *at(east, north), 0.0) is not None


def _row(
    east: float, north: float, accuracy: float, seen: float, **extra: Any
) -> dict[str, Any]:
    lat, lon = at(east, north)
    return {
        "id": DEVICE,
        "device_id": DEVICE,
        "name": "Pixel",
        "latitude": lat,
        "longitude": lon,
        "accuracy": accuracy,
        "last_seen": seen,
        **extra,
    }


def _report(
    east: float, north: float, accuracy: float, seen: float, **extra: Any
) -> dict[str, Any]:
    """A crowd report as the decrypt layer hands it to the cache, no type set."""
    lat, lon = at(east, north)
    return {
        "latitude": lat,
        "longitude": lon,
        "accuracy": accuracy,
        "last_seen": seen,
        "is_own_report": False,
        "status": "AGGREGATED",
        **extra,
    }


def _as_row(coord: Any) -> dict[str, Any]:
    """The cached row of the real coordinator as the tracker's stub serves it."""
    return {
        **coord._device_location_data[DEVICE],
        "id": DEVICE,
        "device_id": DEVICE,
        "name": "Pixel",
    }


def _entity(
    hass: HomeAssistant,
    *,
    last_location: bool = False,
    snapping: bool = True,
    legacy_zone_api: bool = False,
    entry: Any = None,
) -> Any:
    entity = _tracker(_row(0, 0, 10.0, time.time()), last_location=last_location)
    _wire_entity_write_path(entity, hass, legacy_zone_api=legacy_zone_api)
    if last_location:
        entity.entity_id += "_last_location"
    if entry is not None:
        entity.coordinator.config_entry = entry
    if not snapping:
        entity.coordinator.config_entry.options[OPTION] = False
    return entity


async def _publish(entity: Any, hass: HomeAssistant, row: dict[str, Any]) -> Any:
    """Hand ``row`` to the tracker and return the state Home Assistant then has."""
    entity.coordinator.row = row
    entity._handle_coordinator_update()
    await hass.async_block_till_done()
    state = hass.states.get(entity.entity_id)
    assert state is not None
    return state


def shown(state: Any) -> tuple[float, float]:
    return state.attributes["latitude"], state.attributes["longitude"]


def _is_snapped(state: Any) -> bool:
    present = [key in state.attributes for key in MEASURED]
    assert present[0] == present[1]
    return present[0]


def _wall(freezer: FrozenDateTimeFactory, epoch: float) -> None:
    freezer.move_to(datetime.fromtimestamp(epoch, tz=UTC))


# The lay-out most anchor tests share: a point inside the circle, then a report
# outside it whose circle reaches in. With and without the first point the second
# one is shown tens of metres apart, so a test can tell which happened.
ANCHOR = (0.0, -80.0, 10.0)
OUTSIDE = (120.0, -60.0, 60.0)


async def _without_anchor(hass: HomeAssistant, seen: float) -> tuple[float, float]:
    """Where ``OUTSIDE`` is shown by a tracker that has published nothing yet."""
    state = await _publish(_entity(hass), hass, _row(*OUTSIDE, seen))
    assert _is_snapped(state)
    return shown(state)


# ---------------------------------------------------------------------------
# What is published
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("legacy_zone_api", [False, True])
@pytest.mark.asyncio
async def test_published_state_and_coordinates_stay_in_the_zone(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    legacy_zone_api: bool,
) -> None:
    """State says "in the zone", so the point lies in its circle as well."""
    await setup_zones(hass)
    entity = _entity(hass, legacy_zone_api=legacy_zone_api)
    row = _row(*OUTSIDE, time.time())

    state = await _publish(entity, hass, row)

    assert state.state == "test_a"
    assert from_centre(shown(state)) < RADIUS_M
    # The core's own attributes and the extra attributes, which win when Home
    # Assistant merges them, name the same point.
    assert shown(state) == (entity._attr_latitude, entity._attr_longitude)
    assert (row["latitude"], row["longitude"]) == at(*OUTSIDE[:2]), "row was changed"


_INCIDENT_ZONES: Zones = {
    "test_a": (0, 0, RADIUS_M),
    "test_b": (-35, -45, 27),
    "test_c": (50, -62, 26),
    "test_d": (55, -20, 11),
    "test_e": (-215, -185, 32),
}
# (seconds, east_m, north_m, accuracy_m) around the centre of ``test_a``.
_INCIDENTS = {
    "raw_reports": [
        (0, -30, 66, 26.0),
        (680, 18, 136, 54.9),
        (2540, -16, 88, 46.2),
        (3020, -32, 91, 16.0),
    ],
    "after_a_smaller_zone": [
        (0, 12, 26, 91.8),
        (450, -79, 112, 80.9),
        (1090, -33, 79, 27.9),
        (2750, -36, 82, 12.2),
    ],
    "very_coarse_report": [
        (0, 95, -39, 231.0),
        (540, -282, -276, 449.0),
        (3240, 31, -13, 23.0),
    ],
}


def _zone_of(hass: HomeAssistant, row: Mapping[str, Any]) -> Any:
    """The zone the installed Home Assistant activates for a measured row."""
    from homeassistant.components import zone

    return zone.async_active_zone(
        hass, row["latitude"], row["longitude"], row["accuracy"]
    )


@pytest.mark.parametrize("name", list(_INCIDENTS))
@pytest.mark.asyncio
async def test_incident_sequence_stays_inside_the_zone(
    freezer: FrozenDateTimeFactory,
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    name: str,
) -> None:
    """The reported incidents: no published point leaves the zone of its state.

    The first sequence also runs through the real cache, so the rows are the
    fused ones and no protective check may have fired on the way.
    """
    await setup_zones(hass, _INCIDENT_ZONES)
    entity = _entity(hass)
    plain = _entity(hass, snapping=False)
    plain.entity_id += "_plain"
    coord = _coordinator(hass)
    start = float(int(time.time())) - 4000
    moved = 0
    for seconds, east, north, accuracy in _INCIDENTS[name]:
        _wall(freezer, start + seconds + 5)
        if name == "raw_reports":
            coord.update_device_cache(
                DEVICE, _report(east, north, accuracy, start + seconds)
            )
            row = _as_row(coord)
        else:
            row = _row(east, north, accuracy, start + seconds)
        state = await _publish(entity, hass, dict(row))
        measured = await _publish(plain, hass, dict(row))

        assert state.state == measured.state
        assert state.attributes.get("in_zones") == measured.attributes.get("in_zones")
        zone = _zone_of(hass, row)
        assert zone is not None
        centre = (zone.attributes["latitude"], zone.attributes["longitude"])
        in_some_circle = any(
            metres(shown(measured), at(*layout[:2])) < layout[2]
            for layout in _INCIDENT_ZONES.values()
        )
        if not in_some_circle:
            moved += 1
            assert metres(shown(state), centre) < zone.attributes["radius"], (
                f"{metres(shown(state), centre):.0f} m from the centre of a "
                f"{zone.attributes['radius']:.0f} m zone"
            )
        else:
            assert shown(state) == shown(measured)
    assert moved >= 1, "the sequence never reached the case it is about"
    for counter in ("outlier_holds", "accuracy_gate_rejects", "speed_gate_rejects"):
        assert coord.stat_counts[counter] == 0


@pytest.mark.asyncio
async def test_exit_is_published_as_measured(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """Leaving the zone shows at once, with the measured point and no extra write."""
    await setup_zones(hass)
    writes: dict[bool, int] = {}
    for snapping in (True, False):
        entity = _entity(hass, snapping=snapping)
        inner, calls = entity.async_write_ha_state, []
        entity.async_write_ha_state = lambda inner=inner, calls=calls: (
            calls.append(1),
            inner(),
        )
        now = time.time()
        await _publish(entity, hass, _row(*ANCHOR, now - 60))
        row = _row(300, 0, 20.0, now)
        state = await _publish(entity, hass, row)
        writes[snapping] = len(calls)

        assert state.state == "not_home"
        assert shown(state) == (row["latitude"], row["longitude"])
        assert not _is_snapped(state)
    assert writes[True] == writes[False] == 2


@pytest.mark.asyncio
async def test_point_inside_the_zone_circle_is_published_as_measured_even_with_an_anchor(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """Movement inside the circle is shown, the last point does not damp it."""
    await setup_zones(hass)
    entity = _entity(hass)
    now = time.time()
    await _publish(entity, hass, _row(*ANCHOR, now - 60))
    row = _row(50, 50, 60.0, now)

    state = await _publish(entity, hass, row)

    assert shown(state) == (row["latitude"], row["longitude"])
    assert not _is_snapped(state)


@pytest.mark.parametrize("anchored", [False, True])
@pytest.mark.asyncio
async def test_snapped_publication_keeps_accuracy_and_shows_the_measurement(
    hass: HomeAssistant, use_real_homeassistant_modules: None, anchored: bool
) -> None:
    """The radius is the measured one and the measurement stays visible."""
    await setup_zones(hass)
    entity = _entity(hass)
    now = time.time()
    if anchored:
        inside = await _publish(entity, hass, _row(*ANCHOR, now - 60))
        assert not _is_snapped(inside)
    row = _row(*OUTSIDE, now)

    state = await _publish(entity, hass, row)

    assert entity._attr_location_accuracy == row["accuracy"]
    assert state.attributes["accuracy_m"] == row["accuracy"]
    measured = tuple(state.attributes.get(key) for key in MEASURED)
    assert measured == (row["latitude"], row["longitude"])
    assert (
        1.0 < metres(shown(state), at(*OUTSIDE[:2])) <= row["accuracy"] * 1.001 + 0.05
    )


@pytest.mark.asyncio
async def test_option_off_publishes_the_measured_point_without_extra_attributes(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """The switch restores the former publication; the default is on."""
    await setup_zones(hass)
    row = _row(*OUTSIDE, time.time())

    state = await _publish(_entity(hass, snapping=False), hass, dict(row))

    assert shown(state) == (row["latitude"], row["longitude"])
    assert not _is_snapped(state)
    assert _is_snapped(await _publish(_entity(hass), hass, dict(row)))


@pytest.mark.asyncio
async def test_last_location_tracker_snaps_like_the_main_tracker(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    await setup_zones(hass)
    row = _row(*OUTSIDE, time.time())

    main = await _publish(_entity(hass), hass, dict(row))
    last = await _publish(_entity(hass, last_location=True), hass, dict(row))

    assert _is_snapped(main)
    assert shown(last) == shown(main)


def test_fake_hass_publishes_the_measured_point() -> None:
    """No state machine to ask for zones: the measured point is published."""
    entity = _tracker(_row(*OUTSIDE, time.time()))
    entity._sync_location_attrs()
    assert (entity._attr_latitude, entity._attr_longitude) == at(*OUTSIDE[:2])


@pytest.mark.asyncio
async def test_a_failure_in_the_tracker_publishes_the_measured_point(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The feature may fail, the publication may not; the log names no place."""
    await setup_zones(hass)
    entity = _entity(hass)
    now = time.time()
    await _publish(entity, hass, _row(*ANCHOR, now - 60))
    row = _row(*OUTSIDE, now)
    caplog.set_level("DEBUG")

    with monkeypatch.context() as patch:
        patch.setattr(
            tracker_module,
            "snap_into_active_zone",
            MagicMock(side_effect=RuntimeError(str(row["latitude"]))),
            raising=False,
        )
        state = await _publish(entity, hass, dict(row))

    assert shown(state) == (row["latitude"], row["longitude"])
    assert not _is_snapped(state)
    assert str(row["latitude"]) not in caplog.text
    # The anchor went with the failure: the next report starts afresh.
    again = await _publish(entity, hass, _row(*OUTSIDE, now + 1))
    assert shown(again) == await _without_anchor(hass, now + 1)


# ---------------------------------------------------------------------------
# The anchor: the point this tracker showed last
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_anchor_follows_the_published_point(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """The shown point is drawn towards the last shown one, not to the centre."""
    await setup_zones(hass)
    entity = _entity(hass)
    now = time.time()
    first = shown(await _publish(entity, hass, _row(*ANCHOR, now - 120)))
    fresh = await _without_anchor(hass, now)

    second = shown(await _publish(entity, hass, _row(*OUTSIDE, now - 60)))
    assert metres(second, fresh) > 10.0
    assert metres(second, first) < metres(fresh, first) - 10.0

    # A snapped point is the next anchor, not the measurement behind it.
    third = shown(await _publish(entity, hass, _row(125, -40, 60.0, now)))
    other = _entity(hass)
    from_measurement = shown(await _publish(other, hass, _row(125, -40, 60.0, now)))
    assert metres(third, second) < metres(from_measurement, second) - 5.0


@pytest.mark.parametrize("reason", ["zone_change", "exit", "option_off"])
@pytest.mark.asyncio
async def test_anchor_is_dropped_on_zone_change_exit_and_option_off(
    hass: HomeAssistant, use_real_homeassistant_modules: None, reason: str
) -> None:
    """A point shown for another zone, or before a gap, does not draw."""
    zones: dict[str, tuple[float, float, float]] = dict(ONE_ZONE)
    start = ANCHOR
    if reason == "zone_change":
        # Far enough from the next report that the point drawn towards it does not
        # touch ``test_b``; otherwise it is refused and the test proves nothing.
        start = (-70.0, -40.0, 10.0)
        zones["test_b"] = (-70.0, -40.0, 12.0)
    await setup_zones(hass, zones)
    entity = _entity(hass)
    now = time.time()
    # With the second zone the same point belongs to ``test_b`` and still lies
    # in the circle of ``test_a``, the zone of the next report.
    first = await _publish(entity, hass, _row(*start, now - 120))
    if reason == "zone_change":
        assert first.state == "test_b"
        assert from_centre(shown(first)) < RADIUS_M
    elif reason == "exit":
        gone = await _publish(entity, hass, _row(0, -400, 10.0, now - 60))
        assert gone.state == "not_home"
    else:
        entity.coordinator.config_entry.options[OPTION] = False
        await _publish(entity, hass, _row(*ANCHOR, now - 60))
        entity.coordinator.config_entry.options[OPTION] = True

    state = await _publish(entity, hass, _row(*OUTSIDE, now))

    assert state.state == "test_a"
    assert shown(state) == await _without_anchor(hass, now)
    control = _entity(hass)
    if reason != "zone_change":
        await _publish(control, hass, _row(*ANCHOR, now - 60))
        anchored = shown(await _publish(control, hass, _row(*OUTSIDE, now)))
        assert metres(anchored, shown(state)) > 10.0


@pytest.mark.asyncio
async def test_anchor_is_not_restored_after_restart(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The anchor lives in memory only and leaves no trace in the state."""
    await setup_zones(hass)
    now = time.time()
    before = _entity(hass)
    await _publish(before, hass, _row(*ANCHOR, now - 120))
    recorded = await _publish(before, hass, _row(*OUTSIDE, now - 60))
    plain = await _publish(
        _entity(hass, snapping=False), hass, _row(*OUTSIDE, now - 60)
    )
    assert set(recorded.attributes) - set(plain.attributes) == set(MEASURED)

    after = await _restarted(hass, monkeypatch, recorded.attributes)
    state = await _publish(after, hass, _row(*OUTSIDE, now))
    assert shown(state) == await _without_anchor(hass, now)


@pytest.mark.asyncio
async def test_tick_without_new_fix_republishes_the_identical_snapped_point(
    freezer: FrozenDateTimeFactory,
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
) -> None:
    """A coordinator tick is a heartbeat: only ``last_reported`` moves."""
    await setup_zones(hass)
    entity = _entity(hass)
    now = time.time()
    await _publish(entity, hass, _row(*ANCHOR, now - 60))
    row = _row(*OUTSIDE, now)
    first = await _publish(entity, hass, dict(row))
    assert _is_snapped(first)
    signature = entity._state_signature()
    changed, reported = first.last_updated, first.last_reported

    for _tick in range(3):
        freezer.tick(60)
        tick = await _publish(entity, hass, dict(row))
        assert entity._state_signature() == signature
        assert shown(tick) == shown(first)
        assert tick.last_updated == changed
        assert tick.last_reported > reported
        reported = tick.last_reported


@pytest.mark.asyncio
async def test_same_fix_keeps_its_point_after_being_withheld(
    freezer: FrozenDateTimeFactory,
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
) -> None:
    """Going stale says nothing about the position; the same fix returns as it was."""
    await setup_zones(hass)
    entity = _entity(hass)
    now = time.time()
    await _publish(entity, hass, _row(*ANCHOR, now - 600))
    row = _row(*OUTSIDE, now - 300)
    first = await _publish(entity, hass, dict(row))
    assert metres(shown(first), await _without_anchor(hass, now)) > 10.0

    freezer.tick(entity._get_stale_threshold() + 600)
    withheld = await _publish(entity, hass, dict(row))
    assert withheld.state == "unknown"
    assert "latitude" not in withheld.attributes

    # A place-only answer renews ``last_seen``; the geometry keeps its stamp.
    answer = {
        **row,
        "last_seen": time.time() - 10,
        "position_seen": row["last_seen"],
        "semantic_name": "Kitchen",
    }
    again = await _publish(entity, hass, answer)
    assert shown(again) == shown(first)


@pytest.mark.asyncio
async def test_both_trackers_show_one_point_after_a_long_silence(
    freezer: FrozenDateTimeFactory,
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
) -> None:
    """Past the stale threshold the old point draws neither tracker."""
    await setup_zones(hass)
    main, last = _entity(hass), _entity(hass, last_location=True)
    old = _row(*ANCHOR, time.time() - 60)
    for entity in (main, last):
        await _publish(entity, hass, dict(old))
    freezer.tick(86_400)
    for entity in (main, last):
        await _publish(entity, hass, dict(old))

    new = _row(*OUTSIDE, time.time() - 10)
    points = [shown(await _publish(entity, hass, dict(new))) for entity in (main, last)]

    assert points[0] == points[1] == await _without_anchor(hass, time.time() - 10)


@pytest.mark.asyncio
async def test_a_copied_position_does_not_renew_the_anchor(
    freezer: FrozenDateTimeFactory,
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
) -> None:
    """The anchor is as old as its measurement, whatever ``last_seen`` says."""
    await setup_zones(hass)
    entity = _entity(hass, last_location=True)
    start = time.time()
    await _publish(entity, hass, _row(*ANCHOR, start))
    freezer.tick(entity._get_stale_threshold() * 3)
    now = time.time()
    copy = _row(*ANCHOR, now - 10, position_seen=start, semantic_name="Kitchen")
    await _publish(entity, hass, copy)

    state = await _publish(entity, hass, _row(*OUTSIDE, now))

    assert shown(state) == await _without_anchor(hass, now)


@pytest.mark.asyncio
async def test_a_row_seen_only_while_unavailable_does_not_move_the_anchor(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """Only what the tracker really showed is an anchor."""
    await setup_zones(hass)
    now = time.time()
    entity, control = _entity(hass), _entity(hass)
    for tracker in (entity, control):
        await _publish(tracker, hass, _row(*ANCHOR, now - 600))

    entity.coordinator.visible = False
    hidden = await _publish(entity, hass, _row(0, 80, 10.0, now - 500))
    assert hidden.state == "unavailable"
    estimated = _row(0, 80, 200.0, now - 450, accuracy_estimated=True)
    await _publish(entity, hass, estimated)
    entity.coordinator.visible = True

    state = await _publish(entity, hass, _row(*OUTSIDE, now))
    expected = await _publish(control, hass, _row(*OUTSIDE, now))
    assert shown(state) == shown(expected)
    assert metres(shown(state), await _without_anchor(hass, now)) > 10.0


@pytest.mark.parametrize(
    "broken",
    [
        pytest.param({"longitude": None}, id="no_longitude"),
        pytest.param({"latitude": math.nan}, id="nan_latitude"),
        pytest.param({"latitude": None, "longitude": None}, id="no_position"),
    ],
)
@pytest.mark.asyncio
async def test_half_or_nan_row_keeps_the_anchor(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    broken: dict[str, Any],
) -> None:
    """A row that names no point is published as it is and says nothing."""
    await setup_zones(hass)
    now = time.time()
    entity, control = _entity(hass), _entity(hass)
    for tracker in (entity, control):
        await _publish(tracker, hass, _row(*ANCHOR, now - 600))
    row = {**_row(*ANCHOR, now - 300), **broken}
    state = await _publish(entity, hass, dict(row))
    assert not _is_snapped(state)
    for attr, key in (("_attr_latitude", "latitude"), ("_attr_longitude", "longitude")):
        assert getattr(entity, attr) is row[key]

    after = await _publish(entity, hass, _row(*OUTSIDE, now))
    expected = await _publish(control, hass, _row(*OUTSIDE, now))
    assert shown(after) == shown(expected)
    assert metres(shown(after), await _without_anchor(hass, now)) > 10.0


# ---------------------------------------------------------------------------
# Provenance: only a measured position with a measured radius is moved
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_estimated_radius_is_never_snapped(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """A fallback radius is no measurement and justifies no shift."""
    await setup_zones(hass)
    row = _row(250, 0, 200.0, time.time(), accuracy_estimated=True)
    state = await _publish(_entity(hass), hass, row)
    assert state.state == "test_a"
    assert shown(state) == (row["latitude"], row["longitude"])
    assert not _is_snapped(state)


@pytest.mark.parametrize("flag", [{}, {"accuracy_estimated": False}])
@pytest.mark.asyncio
async def test_measured_200_m_radius_still_snaps(
    hass: HomeAssistant, use_real_homeassistant_modules: None, flag: dict[str, Any]
) -> None:
    """The fallback's number means nothing when it was measured."""
    await setup_zones(hass)
    state = await _publish(
        _entity(hass), hass, _row(250, 0, 200.0, time.time(), **flag)
    )
    assert _is_snapped(state)
    assert from_centre(shown(state)) < RADIUS_M


@pytest.mark.asyncio
async def test_estimated_row_ends_the_anchor(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    await setup_zones(hass)
    entity = _entity(hass)
    now = time.time()
    await _publish(entity, hass, _row(*ANCHOR, now - 120))
    await _publish(entity, hass, _row(0, -80, 200.0, now - 60, accuracy_estimated=True))
    state = await _publish(entity, hass, _row(*OUTSIDE, now))
    assert shown(state) == await _without_anchor(hass, now)


def _places_entry(where: str) -> Any:
    """An entry with one user place, 110 m north, next to unusable ones."""
    lat, lon = at(0, 110)
    places = {
        OPT_SEMANTIC_LOCATIONS: {
            "broken": "no mapping",
            "half": {"latitude": lat},
            "Shed": {"latitude": lat, "longitude": lon, "accuracy": 25.0},
        }
    }
    return make_config_entry(**{where: places})


@pytest.mark.parametrize("where", ["options", "data"])
@pytest.mark.asyncio
async def test_user_assigned_place_is_never_snapped(
    hass: HomeAssistant, use_real_homeassistant_modules: None, where: str
) -> None:
    """The user put the tracker there; the magnet does not correct the user."""
    await setup_zones(hass)
    row = _row(0, 110, 25.0, time.time(), semantic_name="Shed")
    entity = _entity(hass, entry=_places_entry(where))

    state = await _publish(entity, hass, dict(row))

    assert state.state == "test_a"
    assert shown(state) == (row["latitude"], row["longitude"])
    assert not _is_snapped(state)
    # One metre beside the place is a measurement again.
    beside = await _publish(entity, hass, _row(1, 110, 25.0, time.time()))
    assert _is_snapped(beside)


@pytest.mark.asyncio
async def test_removed_places_in_the_options_hide_the_old_data(
    hass: HomeAssistant, use_real_homeassistant_modules: None
) -> None:
    """An empty mapping in the options means "no places", as the cache reads it."""
    await setup_zones(hass)
    entry = _places_entry("data")
    entry.options[OPT_SEMANTIC_LOCATIONS] = {}
    entity = _entity(hass, entry=entry)
    state = await _publish(entity, hass, _row(0, 110, 25.0, time.time()))
    assert _is_snapped(state)


@pytest.mark.asyncio
async def test_user_assigned_place_is_not_snapped_after_a_restart(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The row's type label does not survive a restart, the user's setting does."""
    await setup_zones(hass)
    entry = _places_entry("options")
    coord = _coordinator(hass)
    coord.config_entry = entry
    report = {"semantic_name": "Shed", "last_seen": time.time() - 60}
    assert coord._apply_semantic_mapping(report)
    coord.update_device_cache(DEVICE, report)
    before = await _publish(_entity(hass, entry=entry), hass, _as_row(coord))

    entity = await _restarted(hass, monkeypatch, before.attributes, entry=entry)
    assert "location_type" not in entity.coordinator.row
    state = await _publish(entity, hass, entity.coordinator.row)

    assert shown(state) == at(0, 110)
    assert not _is_snapped(state)


@pytest.mark.asyncio
async def test_measured_report_after_a_user_assigned_place_snaps_again(
    freezer: FrozenDateTimeFactory,
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
) -> None:
    """Through the real cache: the place does not switch the feature off for good."""
    await setup_zones(hass)
    entry = _places_entry("options")
    coord = _coordinator(hass)
    coord.config_entry = entry
    start = float(int(time.time())) - 3000
    _wall(freezer, start + 5)
    place = {"semantic_name": "Shed", "last_seen": start}
    assert coord._apply_semantic_mapping(place)
    coord.update_device_cache(DEVICE, place)
    entity = _entity(hass, entry=entry)
    assert not _is_snapped(await _publish(entity, hass, _as_row(coord)))

    _wall(freezer, start + 1505)
    coord.update_device_cache(DEVICE, _report(120, 0, 60.0, start + 1500))
    state = await _publish(entity, hass, _as_row(coord))

    assert _is_snapped(state)
    assert from_centre(shown(state)) < RADIUS_M


@pytest.mark.parametrize("accuracy", [59.0, 60.0, 61.0])
@pytest.mark.asyncio
async def test_measurement_near_a_passive_zone_centre_still_snaps(
    hass: HomeAssistant, use_real_homeassistant_modules: None, accuracy: float
) -> None:
    """Only the home zone marks a row of the Google Home filter."""
    zones = {"test_a": (0.0, 0.0, RADIUS_M), "test_p": (130.0, 0.0, 60.0)}
    await setup_zones(hass, zones, passive=("test_p",))
    state = await _publish(_entity(hass), hass, _row(133, 0, accuracy, time.time()))
    assert state.state == "test_a"
    assert from_centre(shown(state)) == pytest.approx(94.0, abs=0.5)


@pytest.mark.parametrize("measured_before", [False, True])
@pytest.mark.asyncio
async def test_google_home_centre_is_no_anchor(
    freezer: FrozenDateTimeFactory,
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    measured_before: bool,
) -> None:
    """The filter sets the centre of the home zone; nobody measured it.

    After an overlapping measurement the fusion moves that centre by a few metres
    and keeps the zone radius, so an exact comparison would miss the row.
    """
    await setup_zones(hass, {"home": (0.0, 0.0, 100.0)})
    coord = _coordinator(hass)
    start = float(int(time.time())) - 3500
    if measured_before:
        _wall(freezer, start + 5)
        coord.update_device_cache(DEVICE, _report(130, 0, 40.0, start))
    _wall(freezer, start + 305)
    centre = _report(0, 0, 0.0, start + 300)
    substitute_zone_accuracy(centre, 100.0)
    coord.update_device_cache(DEVICE, centre)
    row = _as_row(coord)
    offset = from_centre((row["latitude"], row["longitude"]))
    assert row["accuracy"] == 100.0
    assert (0.5 < offset <= 10.05) if measured_before else offset < 0.01
    entity = _entity(hass)
    await _publish(entity, hass, row)

    now = time.time()
    far = _row(150, 20, 100.0, now)
    state = await _publish(entity, hass, dict(far))

    assert shown(state) == shown(await _publish(_entity(hass), hass, dict(far)))
    assert from_centre(shown(state)) > 90.0


# ---------------------------------------------------------------------------
# Display only: the cache and every reader keep the measurement
# ---------------------------------------------------------------------------


async def _restarted(
    hass: HomeAssistant,
    monkeypatch: pytest.MonkeyPatch,
    attributes: Mapping[str, Any],
    *,
    entry: Any = None,
) -> Any:
    """A new tracker that has restored ``attributes`` into an empty coordinator."""
    entity = _entity(hass, entry=entry)
    entity.coordinator.row = None
    restored = SimpleNamespace(attributes=MappingProxyType(dict(attributes)))
    monkeypatch.setattr(
        entity, "async_get_last_state", AsyncMock(return_value=restored)
    )
    await entity.async_added_to_hass()
    assert entity.coordinator.row is not None
    return entity


# A recorded state with a moved point, written by hand so that the readers are
# judged on their own.
_MOVED, _MEASUREMENT = at(40, -70), at(120, -60)


def _recorded(**extra: Any) -> dict[str, Any]:
    return {
        "latitude": _MOVED[0],
        "longitude": _MOVED[1],
        "measured_latitude": _MEASUREMENT[0],
        "measured_longitude": _MEASUREMENT[1],
        "accuracy_m": 60.0,
        "last_seen": "2030-01-01T10:00:00Z",
        **extra,
    }


@pytest.mark.asyncio
async def test_restore_primes_the_measured_position(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """After a restart the checks judge against the measurement and its own age."""
    entity = await _restarted(
        hass, monkeypatch, _recorded(position_seen="2030-01-01T09:00:00Z")
    )
    row = entity.coordinator.row
    assert (row["latitude"], row["longitude"]) == _MEASUREMENT
    assert row["accuracy"] == 60.0
    assert row["last_seen"] - row["position_seen"] == 3600


@pytest.mark.asyncio
async def test_history_and_snapshot_fallbacks_read_the_measured_position(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both readers of ``coordinator/main.py`` take the measured pair."""
    stamp = datetime(2030, 1, 1, tzinfo=UTC)
    state = SimpleNamespace(attributes=_recorded(), last_updated=stamp)
    history = MagicMock()
    history.get_last_state_changes.return_value = {"entity": [state]}
    monkeypatch.setattr(coordinator_main, "recorder_history", history)
    row = coordinator_main._sync_get_last_gps_from_history(MagicMock(), "entity")
    assert row is not None
    assert (row["latitude"], row["longitude"]) == _MEASUREMENT

    entity_id = "device_tracker.pixel"
    registry = SimpleNamespace(
        async_get_entity_id=lambda platform, domain, unique_id: (
            entity_id if (domain, unique_id) == (DOMAIN, f"entry-1:{DEVICE}") else None
        )
    )
    monkeypatch.setattr(coordinator_registry.er, "async_get", lambda hass: registry)
    coord = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    coord.hass = SimpleNamespace(
        states=SimpleNamespace(get=lambda key: state if key == entity_id else None)
    )
    coord.allow_history_fallback = False
    coord._device_location_data = {}
    coord.location_poll_interval = 30
    coord.config_entry = make_config_entry(entry_id="entry-1")
    (entry,) = await coord._async_build_device_snapshot_with_fallbacks(
        devices=[{"id": DEVICE, "name": "Pixel"}]
    )
    assert entry["status"] == "Using current state"
    assert (entry["latitude"], entry["longitude"]) == _MEASUREMENT


@pytest.mark.asyncio
async def test_location_recorder_reads_the_measured_position(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The recorder helper lists measurements and skips half a measured pair."""
    from custom_components.googlefindmy import location_recorder

    half = _recorded()
    del half["measured_longitude"]
    states = [
        SimpleNamespace(
            state="test_a",
            attributes=attributes,
            last_changed=datetime(2030, 1, 1, tzinfo=UTC),
        )
        for attributes in (_recorded(), half)
    ]
    instance = AsyncMock()
    instance.async_add_executor_job.return_value = {"device_tracker.pixel": states}
    monkeypatch.setattr(location_recorder, "get_instance", lambda hass: instance)
    recorder = location_recorder.LocationRecorder(MagicMock())

    listed = await recorder.get_location_history("device_tracker.pixel")

    assert [(x["latitude"], x["longitude"]) for x in listed] == [_MEASUREMENT]


@pytest.mark.asyncio
async def test_cache_rows_are_identical_with_snapping_on_and_off(
    freezer: FrozenDateTimeFactory,
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
) -> None:
    """The tracker reads the cache; moving the shown point changes no row."""
    await setup_zones(hass)
    start = float(int(time.time())) - 3000
    results = []
    for snapping in (True, False):
        coord, entity = _coordinator(hass), _entity(hass, snapping=snapping)
        rows, moved = [], 0
        for offset, report in (
            (0, ANCHOR),
            (600, OUTSIDE),
            (1200, (110.0, 0.0, 30.0)),
            (1800, (-300.0, 0.0, 250.0)),
        ):
            _wall(freezer, start + offset + 5)
            coord.update_device_cache(DEVICE, _report(*report, start + offset))
            # The live row, not a copy: a write through it would show below.
            live = coord._device_location_data[DEVICE]
            live.update(id=DEVICE, device_id=DEVICE, name="Pixel")
            moved += _is_snapped(await _publish(entity, hass, live))
            rows.append(dict(live))
        results.append((rows, dict(coord.stat_counts)))
        assert (moved > 0) is snapping
    assert results[0] == results[1]


@pytest.mark.asyncio
async def test_next_report_is_judged_against_the_measured_row(
    freezer: FrozenDateTimeFactory,
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
) -> None:
    """The report after a moved point meets the same predecessor as before."""
    await setup_zones(hass)
    start = float(int(time.time())) - 900
    rows = []
    for published in (True, False):
        coord = _coordinator(hass)
        _wall(freezer, start + 5)
        coord.update_device_cache(DEVICE, _report(*OUTSIDE, start))
        if published:
            state = await _publish(_entity(hass), hass, _as_row(coord))
            assert _is_snapped(state)
        _wall(freezer, start + 65)
        coord.update_device_cache(DEVICE, _report(140, -50, 50.0, start + 60))
        rows.append(dict(coord._device_location_data[DEVICE]))
    assert rows[0] == rows[1]


_P = (110.0, 0.0, 25.0, 10)
_FAR = (420.0, 0.0, 120.0, 300)
_PLACE_ONLY = "place"
_TIMEOUT = "timeout"
_RESTART_SEQUENCES: dict[str, list[Any]] = {
    "held": [_FAR],
    "held_then_place_only": [_FAR, _PLACE_ONLY],
    "held_then_repeat_of_the_old_report": [_FAR, _P],
    "held_then_near_report": [_FAR, (112.0, 3.0, 30.0, 500)],
    "held_then_timeout": [_FAR, _TIMEOUT],
    "held_then_place_only_then_timeout": [_FAR, _PLACE_ONLY, _TIMEOUT],
    "coarse_250_m": [(-290.0, 0.0, 250.0, 300)],
    "measured_200_m": [(-290.0, 0.0, 200.0, 300)],
    "repeat_after_the_restart": [_P],
    "near_report": [(130.0, 15.0, 30.0, 300)],
    "place_only_then_near_report": [_PLACE_ONLY, (130.0, 15.0, 30.0, 500)],
    "far_in_a_short_time": [(3000.0, 0.0, 20.0, 30)],
}


@pytest.mark.asyncio
async def test_restart_differential_matches_with_option_on_and_off(
    freezer: FrozenDateTimeFactory,
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Publish, restart, go on: the real cache ends up the same either way.

    The stamps lie in the past on purpose: a stamp ahead of the clock switches
    the hold and the accuracy gate off and the comparison would prove nothing,
    hence the minimum counts at the end.
    """
    await setup_zones(hass)
    wall = float(int(time.time()))
    start = wall - 900

    async def run(snapping: bool, sequence: list[Any]) -> tuple[Any, ...]:
        _wall(freezer, wall)
        coord = _coordinator(hass)
        coord.update_device_cache(DEVICE, _report(*_P[:3], start + _P[3]))
        state = await _publish(_entity(hass, snapping=snapping), hass, _as_row(coord))
        assert _is_snapped(state) is snapping
        restored = await _restarted(hass, monkeypatch, state.attributes)

        after = _coordinator(hass)
        after.prime_device_location_cache(
            DEVICE,
            {
                key: value
                for key, value in restored.coordinator.row.items()
                if key not in ("id", "device_id", "name")
            },
        )
        trace = []
        for step in sequence:
            if step == _TIMEOUT:
                freezer.tick(1860)
                after._release_due_outlier_holds()
            elif step == _PLACE_ONLY:
                after.update_device_cache(
                    DEVICE,
                    {
                        "last_seen": start + 400,
                        "semantic_name": "Kitchen",
                        "status": "AGGREGATED",
                    },
                )
            else:
                after.update_device_cache(DEVICE, _report(*step[:3], start + step[3]))
            trace.append(
                (
                    dict(after._device_location_data[DEVICE]),
                    after.get_outlier_hold_state(DEVICE),
                )
            )
        return trace, after.stat_counts

    holds = rejects = 0
    for name, sequence in _RESTART_SEQUENCES.items():
        with_option, counts = await run(True, sequence)
        without_option, plain_counts = await run(False, sequence)
        assert with_option == without_option, name
        assert counts == plain_counts, name
        holds += counts["outlier_holds"]
        rejects += counts["accuracy_gate_rejects"]
    assert holds >= 1 and rejects >= 1, "no sequence reached the protective checks"


def test_measured_position_keys_are_redacted_in_diagnostics() -> None:
    """The second pair of coordinates is as private as the first."""
    from custom_components.googlefindmy import diagnostics

    keys = (*MEASURED, "last_latitude", "last_longitude")
    redacted = diagnostics.async_redact_data(
        {key: 1.5 for key in keys}, diagnostics.TO_REDACT
    )
    assert all(redacted[key] != 1.5 for key in keys)
