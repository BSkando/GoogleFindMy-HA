# tests/test_cache_reference_reused_position.py
"""A position the entry path copies from the cached row is no measurement.

A poll or manual-locate answer that only names a place (``semantic_name``)
gets the cached row's coordinates and radius copied in before the fusion runs:
either as the semantic-only fallback (``should_preserve_previous_coordinates``
on the poll path, its twin on the locate path) or by the Google
Home filter when it keeps the previous precise fix inside the home zone. The
report then looks like a fresh measurement at the old place, and the reference
fix behind the row was renewed with the answer's stamp, so a precise fix could
stay "fresh" for as long as such answers kept arriving (Codex review on #1531,
thread 4862435558).

FUSION-INV-21: these tests drive the real entry points (poll cycle and manual
locate, the fusion not stubbed), one per copying site, and pin that the
reference fix keeps its own position, radius and stamp.
"""

from __future__ import annotations

import time
from typing import Any

import pytest

from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from tests.test_cache_fusion_duplicate_paths import (
    _DEVICE,
    _coordinator,
    _locate,
    _poll,
)

# These tests examine what an automatic location request does, so every
# tracker in them is turned on; without a stored choice none would be polled.
pytestmark = pytest.mark.usefixtures("automatic_polling_on")

_LAT = 49.866
_LON = 10.839
# About 5 m and 600 m north of the precise fix, in degrees of latitude.
_NORTH_5_M = 5.0 / 111_195.0
_NORTH_600_M = 600.0 / 111_195.0


class _HomeFilter:
    """A Google Home filter that proposes the home zone around the precise fix."""

    def should_filter_detection(
        self, _dev_id: str, _semantic_name: str
    ) -> tuple[bool, dict[str, Any]]:
        return False, {"latitude": _LAT, "longitude": _LON, "radius": 200.0}


def _fix(seen: float, accuracy: float, north: float = 0.0) -> dict[str, Any]:
    return {
        "latitude": _LAT + north,
        "longitude": _LON,
        "accuracy": accuracy,
        "last_seen": seen,
        "status": "coordinate",
    }


def _reference(coordinator: GoogleFindMyCoordinator) -> dict[str, Any] | None:
    store = getattr(coordinator, "_device_reference_fix", None) or {}
    ref = store.get(_DEVICE)
    return None if ref is None else dict(ref)


def _rejects(counts: dict[str, int], name: str) -> int:
    return int(counts.get(name, 0))


_ENTRIES = {"poll": _poll, "locate": _locate}


@pytest.mark.asyncio
@pytest.mark.parametrize("site", ["semantic-only", "google-home"])
@pytest.mark.parametrize("entry", ["poll", "locate"])
async def test_copied_position_keeps_the_reference_fix(
    monkeypatch: pytest.MonkeyPatch, entry: str, site: str
) -> None:
    """FUSION-INV-21: the answer takes the row's position, the reference stays.

    The copy is committed (the row carries the answer's stamp), but the
    reference fix keeps the precise 10 m measurement with its own stamp.
    """

    now = float(int(time.time()))  # the cache keeps whole seconds
    t0 = now - 4100.0
    coordinator, _counts = _coordinator(monkeypatch, {})
    if site == "google-home":
        coordinator._get_google_home_filter = _HomeFilter  # type: ignore[method-assign]
    coordinator.update_device_cache(_DEVICE, _fix(t0, 10.0))
    before = _reference(coordinator)
    assert before is not None and before["last_seen"] == t0

    coordinator.api.report = {  # type: ignore[attr-defined]
        "semantic_name": "Kitchen speaker",
        "last_seen": t0 + 3800.0,
        "status": "semantic",
    }
    await _ENTRIES[entry](coordinator)

    row = coordinator._device_location_data[_DEVICE]
    assert row["last_seen"] == t0 + 3800.0  # the answer was committed
    assert row["latitude"] == pytest.approx(_LAT, abs=1e-9)  # with the old place
    after = _reference(coordinator)
    assert after is not None
    assert after["last_seen"] == t0
    assert after["accuracy"] == pytest.approx(10.0)
    assert after["latitude"] == pytest.approx(_LAT, abs=1e-9)


@pytest.mark.asyncio
@pytest.mark.parametrize("restart", [False, True], ids=["running", "after-restart"])
@pytest.mark.parametrize(
    "site",
    ["semantic-only", "google-home", "push-place-only", "push-place-with-radius"],
)
async def test_codex_sequence_accepts_the_coarse_report_once_the_fix_is_stale(
    monkeypatch: pytest.MonkeyPatch, site: str, restart: bool
) -> None:
    """The Codex sequence of thread 4862435558, and the copied row as stand-in.

    10 m fix at t0, a place-only answer at t0 + 3800, a 76 m fix 5 m away at
    t0 + 3900, a 280 m report 600 m away at t0 + 4100. All steps run at "now"
    (t0 + 4100), so the precise fix has expired (default ``stale_threshold``
    3900 s) when the 76 m fix arrives, and the previous row would stand in for
    it (``_advance_reference_fix``): that row is the copy, 10 m under the answer's stamp,
    and the accuracy gate #216 refused the 280 m report against it. The 76 m
    fix becomes the reference instead and accepts it (280 < 4 * 76).

    ``push-place-only`` and ``push-place-with-radius`` are the same copy made
    by the merge, which keeps the row's 10 m either way (FUSION-INV-19); the
    copy stands in only while the measurement behind it is fresh. ``after-restart`` starts the answer without a reference
    fix in RAM.
    """

    now = float(int(time.time()))  # the cache keeps whole seconds
    t0 = now - 4100.0
    coordinator, counts = _coordinator(monkeypatch, {})
    if site == "google-home":
        coordinator._get_google_home_filter = _HomeFilter  # type: ignore[method-assign]
    coordinator.update_device_cache(_DEVICE, _fix(t0, 10.0))
    if restart:
        coordinator._device_reference_fix.clear()
    answer = {
        "semantic_name": "Kitchen speaker",
        "last_seen": t0 + 3800.0,
        "status": "semantic",
    }
    if site == "push-place-with-radius":
        coordinator.update_device_cache(_DEVICE, {**answer, "accuracy": 10.0})
    elif site == "push-place-only":
        coordinator.update_device_cache(_DEVICE, answer)
    else:
        coordinator.api.report = answer  # type: ignore[attr-defined]
        await _poll(coordinator)
    assert coordinator._device_location_data[_DEVICE]["last_seen"] == t0 + 3800.0
    coordinator.update_device_cache(_DEVICE, _fix(t0 + 3900.0, 76.0, _NORTH_5_M))
    ref = _reference(coordinator)
    assert ref is not None and ref["last_seen"] == t0 + 3900.0
    assert ref["accuracy"] == pytest.approx(76.0)
    coordinator.update_device_cache(_DEVICE, _fix(t0 + 4100.0, 280.0, _NORTH_600_M))

    assert _rejects(counts, "accuracy_gate_rejects") == 0
    assert coordinator._device_location_data[_DEVICE]["last_seen"] == t0 + 4100.0


async def _place_only_answer(
    coordinator: GoogleFindMyCoordinator, site: str, entry: str, seen: float
) -> None:
    """Deliver a place-only answer through ``site`` on the ``entry`` path."""

    answer = {
        "semantic_name": "Kitchen speaker",
        "last_seen": seen,
        "status": "semantic",
    }
    if site == "push-place-with-radius":
        coordinator.update_device_cache(_DEVICE, {**answer, "accuracy": 10.0})
        return
    if site == "google-home":
        coordinator._get_google_home_filter = _HomeFilter  # type: ignore[method-assign]
    coordinator.api.report = answer  # type: ignore[attr-defined]
    await _ENTRIES[entry](coordinator)


_COPY_SITES = [
    ("semantic-only", "poll"),
    ("semantic-only", "locate"),
    ("google-home", "poll"),
    ("google-home", "locate"),
    ("push-place-with-radius", "push"),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("site", "entry"), _COPY_SITES, ids=[f"{s}-{e}" for s, e in _COPY_SITES]
)
async def test_copied_row_does_not_keep_an_expired_fix_fresh(
    monkeypatch: pytest.MonkeyPatch, site: str, entry: str
) -> None:
    """F1 of the review on 812c1dea: the copy must not judge as a fresh fix.

    10 m fix at t0, a place-only answer at t0 + 3800 whose entry path copies
    the cached position (or a push without coordinates but with the copied
    radius), then the 280 m report 600 m away at t0 + 4100 directly. The
    precise fix is 4100 s old, past the default ``stale_threshold`` (3900 s),
    so the accuracy gate #216 has nothing fresh to protect and must let the
    report through. Judged against the copied row instead, the old 10 m
    geometry looked 300 s old and refused it: a place-only answer every hour
    would keep the fix "fresh" for good.
    """

    now = float(int(time.time()))  # the cache keeps whole seconds
    t0 = now - 4100.0
    coordinator, counts = _coordinator(monkeypatch, {})
    coordinator.update_device_cache(_DEVICE, _fix(t0, 10.0))
    await _place_only_answer(coordinator, site, entry, t0 + 3800.0)
    row = coordinator._device_location_data[_DEVICE]
    assert row["last_seen"] == t0 + 3800.0  # the copy was committed
    assert row["accuracy"] == pytest.approx(10.0)

    coordinator.update_device_cache(_DEVICE, _fix(t0 + 4100.0, 280.0, _NORTH_600_M))

    assert _rejects(counts, "accuracy_gate_rejects") == 0
    assert coordinator._device_location_data[_DEVICE]["last_seen"] == t0 + 4100.0


async def _restart(
    monkeypatch: pytest.MonkeyPatch, coordinator: GoogleFindMyCoordinator
) -> tuple[GoogleFindMyCoordinator, dict[str, int]]:
    """Restart the way Home Assistant does: state attributes, restore, prime.

    The committed row is published through the real attribute builder
    (``_as_ha_attributes``), the tracker entity restores from those attributes
    (``async_added_to_hass``), and a fresh coordinator is primed with what the
    restore hands over. Nothing in RAM survives, only what the recorder keeps.
    """

    from custom_components.googlefindmy.coordinator.main import _as_ha_attributes
    from tests.test_device_tracker import (
        _build_restore_entity,
        _RestoreCoordinatorStub,
    )

    attributes = _as_ha_attributes(dict(coordinator._device_location_data[_DEVICE]))
    assert attributes is not None
    stub = _RestoreCoordinatorStub()
    entity = _build_restore_entity(stub, monkeypatch, attributes)
    await entity.async_added_to_hass()
    primed = stub.primed["data"]
    fresh, counts = _coordinator(monkeypatch, {})
    fresh.prime_device_location_cache(_DEVICE, dict(primed))
    return fresh, counts


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "between", ["direct", "via-76m-fix"], ids=["direct", "via-76m-fix"]
)
@pytest.mark.parametrize(
    ("site", "entry"),
    [("semantic-only", "poll"), ("push-place-with-radius", "push")],
    ids=["semantic-only-poll", "push-place-with-radius"],
)
async def test_copied_row_after_a_restart_does_not_judge_as_a_fresh_fix(
    monkeypatch: pytest.MonkeyPatch, site: str, entry: str, between: str
) -> None:
    """F2b of the review on 812c1dea: a restart must not revive the copy.

    The same copy as above, then a restart through the recorder round trip.
    ``direct``: the 280 m report 600 m away arrives at t0 + 4100. ``via-76m-fix``:
    a 76 m fix 5 m away arrives first at t0 + 3900, where the precise fix has
    expired and the previous row stands in; that row is the copy and must not
    become the reference under the answer's stamp. Either way the 280 m report
    has no fresh measurement against it and is taken.
    """

    now = float(int(time.time()))  # the cache keeps whole seconds
    t0 = now - 4100.0
    coordinator, _ = _coordinator(monkeypatch, {})
    coordinator.update_device_cache(_DEVICE, _fix(t0, 10.0))
    await _place_only_answer(coordinator, site, entry, t0 + 3800.0)
    assert coordinator._device_location_data[_DEVICE]["last_seen"] == t0 + 3800.0

    coordinator, counts = await _restart(monkeypatch, coordinator)
    row = coordinator._device_location_data[_DEVICE]
    assert row["last_seen"] == t0 + 3800.0  # the restore kept the copy's stamp
    assert row["accuracy"] == pytest.approx(10.0)

    if between == "via-76m-fix":
        coordinator.update_device_cache(_DEVICE, _fix(t0 + 3900.0, 76.0, _NORTH_5_M))
        ref = _reference(coordinator)
        assert ref is None or ref["accuracy"] == pytest.approx(76.0)
    coordinator.update_device_cache(_DEVICE, _fix(t0 + 4100.0, 280.0, _NORTH_600_M))

    assert _rejects(counts, "accuracy_gate_rejects") == 0
    assert coordinator._device_location_data[_DEVICE]["last_seen"] == t0 + 4100.0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("site", "entry"), _COPY_SITES, ids=[f"{s}-{e}" for s, e in _COPY_SITES]
)
async def test_measured_report_after_a_copy_dates_the_row_by_itself(
    monkeypatch: pytest.MonkeyPatch, site: str, entry: str
) -> None:
    """FUSION-INV-21: the geometry stamp of a copy never outlives the copy.

    After the copy, a measured 76 m fix 5 m away commits. Its geometry is its
    own, so the row is dated by its ``last_seen`` again; a stamp left from the
    copy would make the fresh measurement look 3900 s old to every check that
    reads the geometry's age, and after a restart nothing else would correct it.
    """

    from custom_components.googlefindmy.location_row_markers import geometry_seen

    now = float(int(time.time()))  # the cache keeps whole seconds
    t0 = now - 4100.0
    coordinator, _ = _coordinator(monkeypatch, {})
    coordinator.update_device_cache(_DEVICE, _fix(t0, 10.0))
    await _place_only_answer(coordinator, site, entry, t0 + 3800.0)
    row = coordinator._device_location_data[_DEVICE]
    assert geometry_seen(row) == t0  # the copy keeps the measurement's stamp

    coordinator.update_device_cache(_DEVICE, _fix(t0 + 3900.0, 76.0, _NORTH_5_M))

    row = coordinator._device_location_data[_DEVICE]
    assert row["last_seen"] == t0 + 3900.0
    assert geometry_seen(row) == t0 + 3900.0


@pytest.mark.asyncio
async def test_primed_position_drops_the_geometry_stamp_of_the_copy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A primed position replaces the copied geometry and its stamp with it."""

    from custom_components.googlefindmy.location_row_markers import geometry_seen

    now = float(int(time.time()))  # the cache keeps whole seconds
    t0 = now - 4100.0
    coordinator, _ = _coordinator(monkeypatch, {})
    coordinator.update_device_cache(_DEVICE, _fix(t0, 10.0))
    await _place_only_answer(coordinator, "semantic-only", "poll", t0 + 3800.0)
    assert geometry_seen(coordinator._device_location_data[_DEVICE]) == t0

    coordinator.prime_device_location_cache(_DEVICE, _fix(t0 + 4000.0, 30.0))

    assert geometry_seen(coordinator._device_location_data[_DEVICE]) == t0 + 4000.0


def test_aged_radius_grows_from_the_geometry_stamp() -> None:
    """The fusion ages a copied row from its measurement, not from the answer.

    ``_seen_gap_s`` feeds the aged radius of the fusion and of the clear-jump
    reach; a copy carried forward under a newer ``last_seen`` has not become
    more precise since it was measured.
    """

    from custom_components.googlefindmy.coordinator.cache import _seen_gap_s

    copied = {"last_seen": 3800.0, "position_seen": 1000.0}
    measured = {"last_seen": 3800.0}
    report = {"last_seen": 4100.0}
    assert _seen_gap_s(copied, report) == pytest.approx(3100.0)
    assert _seen_gap_s(measured, report) == pytest.approx(300.0)


@pytest.mark.asyncio
async def test_copied_row_standing_in_after_a_restart_keeps_the_measurement_stamp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A copy that stands in for the reference fix is dated by its measurement.

    10 m fix at t0, a place-only answer at t0 + 100, a restart, then a 76 m fix
    5 m away at t0 + 200. The precise fix is still fresh, so the restored copy
    stands in and, being the better radius, becomes the reference fix: with the
    stamp of the 10 m measurement (t0), not of the answer (t0 + 100), which
    would keep it "fresh" for 100 s past its real expiry.
    """

    now = float(int(time.time()))  # the cache keeps whole seconds
    t0 = now - 300.0
    coordinator, _ = _coordinator(monkeypatch, {})
    coordinator.update_device_cache(_DEVICE, _fix(t0, 10.0))
    await _place_only_answer(coordinator, "semantic-only", "poll", t0 + 100.0)
    coordinator, _ = await _restart(monkeypatch, coordinator)
    assert _reference(coordinator) is None  # nothing in RAM survived

    coordinator.update_device_cache(_DEVICE, _fix(t0 + 200.0, 76.0, _NORTH_5_M))

    ref = _reference(coordinator)
    assert ref is not None
    assert ref["accuracy"] == pytest.approx(10.0)
    assert ref["last_seen"] == t0


@pytest.mark.asyncio
async def test_manual_locate_does_not_return_the_copy_marker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The locate result does not carry the mark of a copied position.

    The semantic-only site marks the answer ``_position_reused``; the fusion
    pops it from its own copy, so the returned mapping kept it (review F5). Only
    that mark goes: ``_accuracy_substituted`` says what the returned radius is
    (``test_manual_locate_marks_a_substituted_zone_radius``).
    """

    from tests.test_cache_fusion_duplicate_paths import _clear_floor

    now = float(int(time.time()))  # the cache keeps whole seconds
    t0 = now - 4100.0
    coordinator, _ = _coordinator(monkeypatch, {})
    coordinator.update_device_cache(_DEVICE, _fix(t0, 10.0))
    coordinator.api.report = {  # type: ignore[attr-defined]
        "semantic_name": "Kitchen speaker",
        "last_seen": t0 + 3800.0,
        "status": "semantic",
    }
    _clear_floor(coordinator)

    result = await coordinator.async_locate_device(_DEVICE)

    assert result
    assert "_position_reused" not in result


@pytest.mark.asyncio
async def test_reference_view_does_not_carry_the_rows_geometry_stamp(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The view dates the reference fix's geometry by the fix alone.

    The row carries ``position_seen`` from a copy; the view replaces the row's
    geometry with the reference fix and its stamp, so the row's geometry stamp
    must not come along (FUSION-INV-21).
    """
    from custom_components.googlefindmy.coordinator import cache as cache_mod
    from custom_components.googlefindmy.location_row_markers import (
        POSITION_SEEN_KEY,
        geometry_seen,
    )

    now = float(int(time.time()))
    coordinator, _ = _coordinator(monkeypatch, {})
    ref = _fix(now - 600.0, 10.0)
    coordinator._device_reference_fix = {_DEVICE: dict(ref)}
    row = {**_fix(now - 60.0, 40.0, _NORTH_5_M), POSITION_SEEN_KEY: now - 300.0}

    view = cache_mod._reference_view(coordinator, _DEVICE, row)

    assert view is not row  # the reference fix judges
    assert view["accuracy"] == pytest.approx(10.0)
    assert POSITION_SEEN_KEY not in view
    assert geometry_seen(view) == now - 600.0


_HOLD_SITES = [(s, e) for s, e in _COPY_SITES if e != "push"]


def _home_within_50_m(_hass: Any, lat: float, _lon: float, _radius: float) -> str:
    """Zone verdict by distance alone: "home" up to 50 m north of the fix."""
    return "home" if abs(lat - _LAT) < 50.0 / 111_195.0 else "away"


def _moved_row_with_a_hold(
    monkeypatch: pytest.MonkeyPatch, t0: float, *, moved: bool = True
) -> tuple[GoogleFindMyCoordinator, dict[str, int]]:
    """A pending hold over a row the fusion has moved off its reference fix.

    10 m fix at t0, a 60 m fix 8 m north at t0 + 300 that moves the published
    row (left out with ``moved=False``), a 116 m report 175 m north at t0 + 600
    that is held.
    """
    from custom_components.googlefindmy.coordinator import cache as cache_mod

    monkeypatch.setattr(cache_mod, "_zone_verdict", _home_within_50_m)
    coordinator, counts = _coordinator(monkeypatch, {})
    coordinator.update_device_cache(_DEVICE, _fix(t0, 10.0))
    if moved:
        coordinator.update_device_cache(
            _DEVICE, _fix(t0 + 300.0, 60.0, 8.0 / 111_195.0)
        )
    reference = _reference(coordinator)
    assert reference is not None and reference["last_seen"] == t0
    row = coordinator._device_location_data[_DEVICE]
    assert (row["latitude"] != reference["latitude"]) is moved
    coordinator.update_device_cache(_DEVICE, _fix(t0 + 600.0, 116.0, 175.0 / 111_195.0))
    assert coordinator._device_outlier_hold[_DEVICE]["state"] == "held"
    return coordinator, counts


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("site", "entry"), _HOLD_SITES, ids=[f"{s}-{e}" for s, e in _HOLD_SITES]
)
async def test_copied_position_leaves_a_pending_hold_alone(
    monkeypatch: pytest.MonkeyPatch, site: str, entry: str
) -> None:
    """FUSION-INV-21: a place-only answer resolves no pending outlier hold.

    The copied position equals the published row, not the reference fix the
    hold is judged against, so comparing coordinates cannot recognise the copy;
    only the marker can (Codex review on #1531, thread 4865835041). The
    measured report at t0 + 1200 is the control: it does resolve the hold.
    """

    t0 = float(int(time.time())) - 1500.0  # the cache keeps whole seconds
    coordinator, counts = _moved_row_with_a_hold(monkeypatch, t0)
    row = dict(coordinator._device_location_data[_DEVICE])
    held = dict(coordinator._device_outlier_hold[_DEVICE])

    await _place_only_answer(coordinator, site, entry, t0 + 900.0)

    after = coordinator._device_location_data[_DEVICE]
    assert after["last_seen"] == t0 + 900.0  # the answer was committed
    assert after["latitude"] == pytest.approx(row["latitude"], abs=1e-9)
    assert coordinator._device_outlier_hold.get(_DEVICE) == held
    assert _rejects(counts, "outlier_hold_discards") == 0
    assert _rejects(counts, "outlier_hold_confirms") == 0

    coordinator.update_device_cache(_DEVICE, _fix(t0 + 1200.0, 20.0, _NORTH_5_M))
    assert _DEVICE not in coordinator._device_outlier_hold
    assert _rejects(counts, "outlier_hold_discards") == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("moved", [True, False], ids=["row-moved", "row-at-fix"])
async def test_measured_report_at_the_fix_itself_resolves_the_hold(
    monkeypatch: pytest.MonkeyPatch, moved: bool
) -> None:
    """A measurement is told from a copy by the marker, not by its coordinates.

    A report measured later at exactly the coordinates of the reference fix is
    back in the zone and discards the held report. Taken for a carried-on
    position it left the hold pending, and the next outlier confirmed it: a
    false exit from the zone.
    """

    t0 = float(int(time.time())) - 1500.0  # the cache keeps whole seconds
    coordinator, counts = _moved_row_with_a_hold(monkeypatch, t0, moved=moved)

    coordinator.update_device_cache(_DEVICE, _fix(t0 + 900.0, 20.0))

    assert _DEVICE not in coordinator._device_outlier_hold
    assert _rejects(counts, "outlier_hold_discards") == 1
    second = _fix(t0 + 1200.0, 116.0, -175.0 / 111_195.0)
    coordinator.update_device_cache(_DEVICE, second)
    assert coordinator._device_location_data[_DEVICE]["last_seen"] == t0 + 900.0
    assert coordinator._device_outlier_hold[_DEVICE]["state"] == "held"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("site", "entry"), _HOLD_SITES, ids=[f"{s}-{e}" for s, e in _HOLD_SITES]
)
async def test_copied_position_is_never_held(
    monkeypatch: pytest.MonkeyPatch, site: str, entry: str
) -> None:
    """FUSION-INV-21: the copy of a coarse row is committed, not held.

    10 m fix at t0, then the device's own 116 m report 90 m north at t0 + 300,
    which is never held and takes the row out of the zone while the 10 m fix
    stays the reference. The copy of that row is coarse, crowd-sourced by its
    flags and out of the zone the reference is in: every number of the hold
    rule is met, but it measured nothing.
    """

    from custom_components.googlefindmy.coordinator import cache as cache_mod

    monkeypatch.setattr(cache_mod, "_zone_verdict", _home_within_50_m)
    t0 = float(int(time.time())) - 1500.0  # the cache keeps whole seconds
    coordinator, counts = _coordinator(monkeypatch, {})
    coordinator.update_device_cache(_DEVICE, _fix(t0, 10.0))
    own = {**_fix(t0 + 300.0, 116.0, 90.0 / 111_195.0), "is_own_report": True}
    coordinator.update_device_cache(_DEVICE, own)
    reference = _reference(coordinator)
    assert reference is not None and reference["last_seen"] == t0
    row = dict(coordinator._device_location_data[_DEVICE])
    assert _home_within_50_m(None, row["latitude"], _LON, 0.0) == "away"

    await _place_only_answer(coordinator, site, entry, t0 + 900.0)

    assert _rejects(counts, "outlier_holds") == 0
    assert coordinator._device_location_data[_DEVICE]["last_seen"] == t0 + 900.0


@pytest.mark.asyncio
@pytest.mark.parametrize("entry", ["push", "poll", "locate"])
async def test_mapped_place_named_again_resolves_the_hold(
    monkeypatch: pytest.MonkeyPatch, entry: str
) -> None:
    """A configured place always gives the same coordinates, and is a report.

    The place is named at t0, a 116 m report 175 m north is held at t0 + 600,
    the place is named again at t0 + 900: the device is back, the held report
    is discarded.
    """

    from types import MappingProxyType

    from custom_components.googlefindmy.const import OPT_SEMANTIC_LOCATIONS
    from custom_components.googlefindmy.coordinator import cache as cache_mod
    from tests.helpers.config_entries_stub import make_config_entry

    monkeypatch.setattr(cache_mod, "_zone_verdict", _home_within_50_m)
    t0 = float(int(time.time())) - 1500.0  # the cache keeps whole seconds
    coordinator, counts = _coordinator(monkeypatch, {})
    place = {"Kitchen speaker": {"latitude": _LAT, "longitude": _LON, "accuracy": 10}}
    coordinator.config_entry = make_config_entry(
        entry_id="entry-id",
        options=MappingProxyType({OPT_SEMANTIC_LOCATIONS: place}),
        data={},
        title="Test Entry",
    )
    named = {"semantic_name": "Kitchen speaker", "status": "semantic"}
    coordinator.update_device_cache(_DEVICE, {**named, "last_seen": t0})
    row = coordinator._device_location_data[_DEVICE]
    assert row["location_type"] == "trusted" and row["latitude"] == _LAT
    coordinator.update_device_cache(_DEVICE, _fix(t0 + 600.0, 116.0, 175.0 / 111_195.0))
    assert coordinator._device_outlier_hold[_DEVICE]["state"] == "held"

    again = {**named, "last_seen": t0 + 900.0}
    if entry == "push":
        coordinator.update_device_cache(_DEVICE, again)
    else:
        coordinator.api.report = again  # type: ignore[attr-defined]
        await _ENTRIES[entry](coordinator)

    assert coordinator._device_location_data[_DEVICE]["last_seen"] == t0 + 900.0
    assert _DEVICE not in coordinator._device_outlier_hold
    assert _rejects(counts, "outlier_hold_discards") == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("repeat", ["same", "no-stamp", "same-stamp-other-radius"])
@pytest.mark.parametrize("entry", ["push", "poll", "locate"])
async def test_repeat_of_the_published_report_after_a_restart_resolves_nothing(
    monkeypatch: pytest.MonkeyPatch, entry: str, repeat: str
) -> None:
    """The report behind the row, delivered again, is no further report.

    In RAM its identity is remembered; a restart forgets it. 10 m fix at t0,
    restart, a 116 m report 175 m north held at t0 + 600, then the 10 m report
    again. At the predecessor's point only a later measurement is news, so the
    hold stays and the departure is still published at the timeout.
    """

    from custom_components.googlefindmy.coordinator import cache as cache_mod

    monkeypatch.setattr(cache_mod, "_zone_verdict", _home_within_50_m)
    t0 = float(int(time.time())) - 1500.0  # the cache keeps whole seconds
    coordinator, _ = _coordinator(monkeypatch, {})
    coordinator.update_device_cache(_DEVICE, _fix(t0, 10.0))
    coordinator, counts = await _restart(monkeypatch, coordinator)
    coordinator.update_device_cache(_DEVICE, _fix(t0 + 600.0, 116.0, 175.0 / 111_195.0))
    held = dict(coordinator._device_outlier_hold[_DEVICE])
    assert held["state"] == "held"

    report = _fix(t0, 20.0 if repeat == "same-stamp-other-radius" else 10.0)
    if repeat == "no-stamp":
        del report["last_seen"]
    if entry == "push":
        coordinator.update_device_cache(_DEVICE, report)
    else:
        coordinator.api.report = report  # type: ignore[attr-defined]
        await _ENTRIES[entry](coordinator)

    assert coordinator._device_outlier_hold.get(_DEVICE) == held
    assert _rejects(counts, "outlier_hold_discards") == 0
    coordinator._device_outlier_hold[_DEVICE]["held_at"] -= 1801.0
    coordinator._release_due_outlier_holds()
    assert _rejects(counts, "outlier_hold_timeouts") == 1
    assert coordinator._device_location_data[_DEVICE]["last_seen"] == t0 + 600.0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "own",
    [
        pytest.param({"latitude": None, "longitude": None}, id="decoder-form"),
        pytest.param({"latitude": 51.0, "accuracy": 35.0}, id="only-latitude"),
        pytest.param({"longitude": 11.0, "accuracy": 35.0}, id="only-longitude"),
        pytest.param({"accuracy": 0.0}, id="error-code-radius"),
        pytest.param({"accuracy": None}, id="no-radius"),
        pytest.param({"accuracy": 35.0}, id="place-radius"),
    ],
)
@pytest.mark.parametrize("entry", ["poll", "locate", "push"])
async def test_named_place_keeps_the_whole_cached_geometry(
    monkeypatch: pytest.MonkeyPatch, entry: str, own: dict[str, object]
) -> None:
    """FUSION-INV-19: position, radius and provenance stay together on every path.

    The manual locate filled in field by field: half a position mixed with the
    cached other half, an error-code radius turned the measured position into an
    estimate, and an answer in the decoder's own form (both keys, both None) was
    dropped. A coarse report afterwards is still refused in favour of the fix.
    """
    t0 = float(int(time.time())) - 1500.0  # the cache keeps whole seconds
    coordinator, counts = _coordinator(monkeypatch, {})
    coordinator.update_device_cache(_DEVICE, _fix(t0, 10.0))
    before = dict(coordinator._device_location_data[_DEVICE])
    answer = {"semantic_name": "Hall", "last_seen": t0 + 1200.0, **own}
    if entry == "push":
        coordinator.update_device_cache(_DEVICE, answer)
    else:
        coordinator.api.report = answer  # type: ignore[attr-defined]
        await _ENTRIES[entry](coordinator)
    row = coordinator._device_location_data[_DEVICE]
    assert row["last_seen"] == t0 + 1200.0
    for key in ("latitude", "longitude", "accuracy", "accuracy_estimated"):
        assert row[key] == before[key], key
    coordinator.update_device_cache(_DEVICE, _fix(t0 + 1300.0, 900.0, _NORTH_600_M * 3))
    assert _rejects(counts, "accuracy_gate_rejects") == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("entry", ["push", "poll", "locate"])
async def test_repeat_behind_an_averaged_row_after_a_restart_resolves_nothing(
    monkeypatch: pytest.MonkeyPatch, entry: str
) -> None:
    """The repeat is known by its stamp: an averaged row lies at no report's point.

    10 m fix at t0, a 12 m fix 5 m north at t0 + 300 averaged in, restart, a
    116 m report held at t0 + 600, then the 12 m report again.
    """
    from custom_components.googlefindmy.coordinator import cache as cache_mod

    monkeypatch.setattr(cache_mod, "_zone_verdict", _home_within_50_m)
    t0 = float(int(time.time())) - 1500.0  # the cache keeps whole seconds
    coordinator, _ = _coordinator(monkeypatch, {})
    coordinator.update_device_cache(_DEVICE, _fix(t0, 10.0))
    second = _fix(t0 + 300.0, 12.0, _NORTH_5_M)
    coordinator.update_device_cache(_DEVICE, dict(second))
    row = coordinator._device_location_data[_DEVICE]
    assert row["latitude"] not in (_LAT, second["latitude"])  # averaged
    coordinator, counts = await _restart(monkeypatch, coordinator)
    coordinator.update_device_cache(_DEVICE, _fix(t0 + 600.0, 116.0, 175.0 / 111_195.0))
    held = dict(coordinator._device_outlier_hold[_DEVICE])
    assert held["state"] == "held"
    if entry == "push":
        coordinator.update_device_cache(_DEVICE, dict(second))
    else:
        coordinator.api.report = dict(second)  # type: ignore[attr-defined]
        await _ENTRIES[entry](coordinator)
    assert coordinator._device_outlier_hold.get(_DEVICE) == held
    assert _rejects(counts, "outlier_hold_discards") == 0
