# tests/test_cache_fusion_reference.py
"""The protective checks judge new reports against the unaged reference fix.

The overlap fusion ages the cached radius (``tests/test_cache_fusion_aging.py``),
so after a gap the published row carries nearly the radius of the last foreign
report. The outlier hold (#1499), the accuracy gate (#216) and the overlap test
of the speed gate (#177) compare a new report against the measurement behind
the row instead: its raw position, raw radius and ``last_seen``, for as long as
it is fresh and the row has not moved away from it. Moved away, the fix rests;
once the row returns, it judges again.

Expectations come from the inputs, from the rule of the gate under test (the
accuracy gate refuses a fix at least 200 m and at least 4 times coarser than
its reference) and from ``tests/helpers/fusion_oracle.py``; none calls the
integration's own release test. Geometry is fictitious: east/north offsets in
metres from a point in the open Atlantic.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime
from typing import Any

import pytest
from freezegun.api import FrozenDateTimeFactory
from homeassistant.core import HomeAssistant

from custom_components.googlefindmy.coordinator import cache as cache_mod
from tests.helpers.fusion_oracle import Point, fuse, haversine_m
from tests.test_cache_fusion_aging import (
    FUSION_COMBOS,
    _assert_single_module_constant,
    inject_fusion_constants,
)
from tests.test_cache_fusion_duplicate_paths import _DEVICE, _prior_fix, _report
from tests.test_cache_fusion_duplicate_paths import _coordinator as _full_coordinator
from tests.test_cache_outlier_hold import (
    A_26,
    B2_26,
    ZONE_ID,
    _active_zone,
    _foreign,
    _hold_store,
    _setup_zone,
)
from tests.test_cache_update_branches import T0, _coordinator, _place, _row

FUSED = "Fused (Weighted)"
OWN_ACC = 11.466


@pytest.fixture(params=FUSION_COMBOS)
def fusion_constants(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> tuple[float, float]:
    """The same v and D grid as the aging suite (``inject_fusion_constants``)."""
    return inject_fusion_constants(request.param, monkeypatch)


def _clock(freezer: FrozenDateTimeFactory, wall: float) -> None:
    """Freeze the wall clock after the stamps: a future stamp is dropped."""
    freezer.move_to(datetime.fromtimestamp(wall, tz=UTC))


def _pos(row: dict[str, Any]) -> Point:
    return float(row["latitude"]), float(row["longitude"])


def _state(coord: Any, device_id: str = "dev") -> dict[str, Any]:
    return dict(coord._device_location_data[device_id])


def _reference(coord: Any, device_id: str = "dev") -> dict[str, Any] | None:
    store = getattr(coord, "_device_reference_fix", None) or {}
    ref = store.get(device_id)
    return None if ref is None else dict(ref)


def _assert_reference(
    coord: Any, point: Point, accuracy: float, seen: float, device_id: str = "dev"
) -> None:
    ref = _reference(coord, device_id)
    assert ref is not None, "no reference fix stored"
    assert haversine_m(_pos(ref), point) <= 0.01
    assert ref["accuracy"] == pytest.approx(accuracy)
    assert ref["last_seen"] == seen


def _rejects(coord: Any, name: str) -> int:
    return int(coord.stat_counts.get(name, 0))


# --- R11 (A-3), R12 (e) (A-4): the checks still decide as before ---------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("accuracy", "gap"),
    [(60.0, 600), (40.0, 300), (100.0, 120)],
    ids=["acc60-600s", "acc40-300s", "acc100-120s"],
)
async def test_l1_with_a_benign_report_in_between_still_holds_b2(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    fusion_constants: tuple[float, float],
    accuracy: float,
    gap: int,
) -> None:
    """FUSION-INV-11, FUSION-INV-15: a benign fusion before the outlier still lets it be held."""
    await _setup_zone(hass)
    coord = _coordinator(hass)
    _clock(freezer, T0 + 172)
    coord.update_device_cache("dev", _foreign(A_26, 13.53, T0))
    _clock(freezer, T0 + gap + 23)
    coord.update_device_cache(
        "dev", _foreign((A_26[0] + 5.0, A_26[1]), accuracy, T0 + gap)
    )
    before = _state(coord)
    assert before["status"] == FUSED  # reached the overlap branch
    _clock(freezer, T0 + 1172)
    coord.update_device_cache("dev", _foreign(B2_26, 116.0, T0 + 1149))
    assert coord.get_outlier_hold_state("dev") == "held"
    assert _rejects(coord, "outlier_holds") == 1
    assert _state(coord) == before
    assert _active_zone(hass, before) == ZONE_ID


def _s1(coord: Any) -> dict[str, Any]:
    """Own 10 m fix, then a harmless 76 m report 5 m away two minutes later."""
    coord.update_device_cache("dev", _row((0, 0), 10.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 5), 76.0, T0 + 120))
    return _state(coord)


def test_coarse_outlier_after_a_benign_fusion_is_still_rejected(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-15: the accuracy gate compares against the unaged reference fix."""
    _clock(freezer, T0 + 3000)
    coord = _coordinator(None)
    before = _s1(coord)
    assert before["status"] == FUSED  # reached the overlap branch
    coord.update_device_cache("dev", _row((0, 600), 280.0, T0 + 750))
    assert _rejects(coord, "accuracy_gate_rejects") == 1  # 280 >= max(200, 4 * 10)
    assert _state(coord) == before


def _s3(coord: Any) -> dict[str, Any]:
    """Own 10 m fix, a 2 km report 50 m away 35 min later; return the row."""
    coord.update_device_cache("dev", _row((0, 0), 10.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 50), 2000.0, T0 + 2100))
    return _state(coord)


def test_teleport_after_a_coarse_fusion_is_still_rejected_by_the_speed_gate(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-15: an aged row radius does not turn a teleport into an overlap."""
    _clock(freezer, T0 + 3000)
    coord = _coordinator(None)
    before = _s3(coord)
    coord.update_device_cache("dev", _row((0, 3500), 2000.0, T0 + 2105))
    assert _rejects(coord, "speed_gate_rejects") == 1
    assert _state(coord) == before


@pytest.mark.parametrize(
    ("first", "radiusless", "gap", "coarse"),
    [
        pytest.param(50.0, (0, 300), 60, ((0, -600), 300.0), id="beyond-the-frame"),
        pytest.param(50.0, (0, 200), 600, ((0, -600), 300.0), id="within-the-frame"),
        pytest.param(OWN_ACC, (0, 50), 900, ((0, 600), 280.0), id="close"),
    ],
)
def test_measured_report_after_an_estimated_position_is_published(
    freezer: FrozenDateTimeFactory,
    first: float,
    radiusless: tuple[float, float],
    gap: int,
    coarse: tuple[tuple[float, float], float],
) -> None:
    """FUSION-INV-22: behind an estimated position nothing precise is protected.

    Own precise fix, a report without a radius that replaces it on the map, then
    a measured coarse report. The gate used to refuse the measured report in
    favour of the fix, while the map showed neither but the estimate: a guess
    outlived a measurement. The measured report is published and is the
    measurement the next one is judged against.
    """
    _clock(freezer, T0 + 3000)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), first, T0, is_own_report=True))
    coord.update_device_cache("dev", _row(radiusless, None, T0 + gap))
    row = _state(coord)
    assert row["accuracy_estimated"] is True
    assert haversine_m(_pos(row), _place(*radiusless)) <= 0.01
    place, accuracy = coarse
    coord.update_device_cache("dev", _row(place, accuracy, T0 + gap + 60))
    after = _state(coord)
    assert _rejects(coord, "accuracy_gate_rejects") == 0
    assert haversine_m(_pos(after), _place(*place)) <= 0.01
    assert after["accuracy"] == accuracy
    assert after["accuracy_estimated"] is False
    _assert_reference(coord, _place(*place), accuracy, T0 + gap + 60)


def test_radiusless_report_the_fix_dominates_keeps_the_protection(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-22 ends where the position is still the measured one.

    Ten seconds after a 10 m fix a report without a radius is averaged into it:
    the row stays a measured position, so the coarse outlier is refused.
    """
    _clock(freezer, T0 + 3000)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 10.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 20), None, T0 + 10))
    before = _state(coord)
    assert before["status"] == FUSED
    assert before["accuracy_estimated"] is False
    coord.update_device_cache("dev", _row((0, 600), 280.0, T0 + 750))
    assert _rejects(coord, "accuracy_gate_rejects") == 1
    assert _state(coord) == before


@pytest.mark.asyncio
async def test_measured_report_after_an_estimated_position_is_not_held(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """FUSION-INV-22: the outlier hold needs a measured predecessor as well.

    The same departure as in the benign-report test above, but with a report
    without a radius in between: the map shows an estimate, so the measured
    116 m report is published instead of held.
    """
    await _setup_zone(hass)
    coord = _coordinator(hass)
    _clock(freezer, T0 + 172)
    coord.update_device_cache("dev", _foreign(A_26, 13.53, T0))
    _clock(freezer, T0 + 923)
    coord.update_device_cache(
        "dev", {**_foreign((A_26[0] + 5.0, A_26[1]), 1.0, T0 + 900), "accuracy": None}
    )
    assert _state(coord)["accuracy_estimated"] is True
    _clock(freezer, T0 + 1172)
    coord.update_device_cache("dev", _foreign(B2_26, 116.0, T0 + 1149))
    assert coord.get_outlier_hold_state("dev") != "held"
    assert _rejects(coord, "outlier_holds") == 0
    assert _state(coord)["last_seen"] == T0 + 1149


# --- R17: lifetime of the reference fix -----------------------------------------


@pytest.mark.parametrize(
    ("seen", "wall"),
    [pytest.param(3880, 3890, id="valid"), pytest.param(3950, 3960, id="expired")],
)
def test_reference_expires_after_the_stale_threshold(
    freezer: FrozenDateTimeFactory, seen: int, wall: int
) -> None:
    """FUSION-INV-15: the reference fix judges only until it is stale_threshold old."""
    _clock(freezer, T0 + 3010)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 10.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 5), 76.0, T0 + 3000))
    _clock(freezer, T0 + wall)
    coord.update_device_cache("dev", _row((0, 600), 280.0, T0 + seen))
    if wall <= 3900:  # stale_threshold: the fix of T0 still counts
        assert _rejects(coord, "accuracy_gate_rejects") == 1
    else:
        assert _rejects(coord, "accuracy_gate_rejects") == 0
        assert haversine_m(_pos(_state(coord)), _place(0, 600)) <= 0.01


@pytest.mark.parametrize("start", [3880, 3950], ids=["valid", "expired"])
def test_expired_reference_gives_way_to_the_next_report(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory, start: int
) -> None:
    """FUSION-INV-15: an expired reference fix is replaced by the next reliable report."""
    _clock(freezer, T0 + start + 10)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 10.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((5, 0), 76.0, T0 + start))
    assert _state(coord)["status"] == FUSED  # reached the overlap branch
    if start + 10 <= 3900:  # stale_threshold
        _assert_reference(coord, _place(0, 0), 10.0, T0)
    else:
        _assert_reference(coord, _place(5, 0), 76.0, T0 + start)


@pytest.mark.parametrize("variant", ["keep", "prime", "pop"])
def test_missing_reference_falls_back_to_the_row(
    fusion_constants: tuple[float, float],
    freezer: FrozenDateTimeFactory,
    variant: str,
) -> None:
    """FUSION-INV-15: without a reference fix (restart, primed row) the row judges."""
    speed, bound = fusion_constants
    _clock(freezer, T0 + 3000)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 10.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 5), 76.0, T0 + 300))
    row2 = _state(coord)
    assert row2["status"] == FUSED  # reached the overlap branch
    expected = fuse(
        _place(0, 0), 10.0, _place(0, 5), 76.0, 300, speed=speed, bound=bound
    )
    assert row2["accuracy"] == pytest.approx(expected.accuracy)
    # Premise with margin: against the row the outlier is less than 4x coarser.
    assert 4 * row2["accuracy"] - 280.0 >= 20.0
    if variant == "prime":
        coord.prime_device_location_cache("dev", dict(row2))
    elif variant == "pop":
        coord.__dict__.pop("_device_reference_fix", None)
    coord.update_device_cache("dev", _row((0, 600), 280.0, T0 + 750))
    if variant == "keep":
        assert _rejects(coord, "accuracy_gate_rejects") == 1  # 280 >= max(200, 4 * 10)
        assert _state(coord) == row2
    else:
        assert _rejects(coord, "accuracy_gate_rejects") == 0  # 280 < 4 * 76
        assert haversine_m(_pos(_state(coord)), _place(0, 600)) <= 0.01


def test_reference_keeps_the_better_raw_fix_and_follows_unaveraged_reports(
    freezer: FrozenDateTimeFactory,
) -> None:
    """FUSION-INV-15: the reference is the best raw fix; unaveraged rows replace it."""
    _clock(freezer, T0 + 3000)
    coord = _coordinator(None)
    _s1(coord)
    _assert_reference(coord, _place(0, 0), 10.0, T0)
    jump = _row((0, 1000), 30.0, T0 + 900)
    coord.update_device_cache("dev", dict(jump))
    assert haversine_m(_pos(_state(coord)), _place(0, 1000)) <= 0.01  # published
    _assert_reference(coord, _place(0, 1000), 30.0, T0 + 900)
    coord.update_device_cache("dev", dict(jump))  # the same report again
    _assert_reference(coord, _place(0, 1000), 30.0, T0 + 900)
    coord.update_device_cache(
        "dev", _row((0, 1000), 20.0, T0 + 1000, location_type="trusted")
    )
    assert _state(coord)["location_type"] == "trusted"
    assert _reference(coord) is None


def test_reference_does_not_change_the_published_position(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-15: the reference fix only judges; the shown position stays the fusion."""
    speed, bound = fusion_constants
    _clock(freezer, T0 + 3000)
    row = _s1(_coordinator(None))
    expected = fuse(
        _place(0, 0), 10.0, _place(0, 5), 76.0, 120, speed=speed, bound=bound
    )
    assert row["latitude"] == pytest.approx(expected.point[0], abs=1e-9)
    assert row["longitude"] == pytest.approx(expected.point[1], abs=1e-9)
    assert row["accuracy"] == pytest.approx(expected.accuracy)


# --- A-9, A-10: release while away, rest, rebind on return ------------------------

# Offsets (east_m, north_m) of the school run: home zone, school, gym.
_ZONES = (
    ("zone.home", (0.0, 0.0), 32.0),
    ("zone.schule", (0.0, 270.0), 95.0),
    ("zone.sporthalle", (10.0, 286.0), 26.0),
)
# A point inside each zone and outside the others. The school centre lies
# within the gym, and a lookup prefers the smaller zone, so the school is
# probed 70 m south of its centre (87 m from the gym, 200 m from home).
_ZONE_PROBES = (
    ("zone.home", (0.0, 0.0)),
    ("zone.schule", (0.0, 200.0)),
    ("zone.sporthalle", (10.0, 286.0)),
)
_SCHOOL_RUN = (
    ("06:16", (0.0, 0.0), OWN_ACC, 0, True),
    ("07:00", (0.0, 286.0), 300.0, 2640, False),
    ("07:10", (3.0, 286.0), 300.0, 3240, False),
    ("07:12", (0.0, 290.0), 300.0, 3360, False),
    ("07:15", (0.0, 880.0), 250.0, 3540, False),
    ("07:18", (0.0, 885.0), 250.0, 3720, False),
)


async def _setup_zones(hass: HomeAssistant) -> None:
    """Load the three zones of the school run and check that lookups find them."""
    from homeassistant.components import zone

    zone.async_setup_track_zone_entity_ids(hass)
    for entity_id, offset, radius in _ZONES:
        lat, lon = _place(*offset)
        hass.states.async_set(
            entity_id,
            "0",
            {
                "latitude": lat,
                "longitude": lon,
                "radius": radius,
                "friendly_name": entity_id,
            },
        )
    await hass.async_block_till_done()
    for entity_id, probe in _ZONE_PROBES:
        lat, lon = _place(*probe)
        active = zone.async_active_zone(hass, lat, lon, 0.0)
        assert active is not None and active.entity_id == entity_id, "zone not loaded"


async def _school_run(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory, *, until: str
) -> tuple[Any, dict[str, dict[str, Any]]]:
    """Play the school run up to and including ``until``; rows and counters per step."""
    await _setup_zones(hass)
    coord = _coordinator(hass)
    after: dict[str, dict[str, Any]] = {}
    for label, offset, accuracy, offset_s, own in _SCHOOL_RUN:
        _clock(freezer, T0 + offset_s + 30)
        coord.update_device_cache(
            "dev", _row(offset, accuracy, T0 + offset_s, is_own_report=own)
        )
        after[label] = {
            "row": _state(coord),
            "holds": _rejects(coord, "outlier_holds"),
            "hold_state": coord.get_outlier_hold_state("dev"),
            "accuracy_gate_rejects": _rejects(coord, "accuracy_gate_rejects"),
        }
        if label == until:
            break
    return coord, after


@pytest.mark.asyncio
async def test_school_run_onward_is_not_held_against_the_home_fix(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    fusion_constants: tuple[float, float],
) -> None:
    """FUSION-INV-15, FUSION-INV-17: once the row followed the tracker away, the home fix rests."""
    _speed, bound = fusion_constants
    coord, after = await _school_run(hass, freezer, until="07:12")
    at_0712 = after["07:12"]
    assert at_0712["holds"] == after["07:10"]["holds"]
    assert at_0712["hold_state"] != "held"
    assert at_0712["row"]["status"] == FUSED  # reached the overlap branch
    assert haversine_m(_pos(at_0712["row"]), _place(0, 290)) <= bound + 1e-6
    _assert_reference(coord, _place(0, 0), OWN_ACC, T0)  # resting, not replaced
    for label, offset, accuracy, offset_s, _own in _SCHOOL_RUN[4:]:
        _clock(freezer, T0 + offset_s + 30)
        coord.update_device_cache("dev", _row(offset, accuracy, T0 + offset_s))
        assert _rejects(coord, "accuracy_gate_rejects") == 0, label
        assert haversine_m(_pos(_state(coord)), _place(*offset)) <= bound + 1e-6, label
        if label == "07:15":
            _assert_reference(coord, _place(*offset), 250.0, T0 + offset_s)


@pytest.mark.parametrize(
    "times",
    [
        pytest.param((600, 700, 760), id="a10"),
        pytest.param((1500, 1600, 1660), id="wide"),
    ],
)
def test_released_reference_rebinds_when_the_row_returns(
    fusion_constants: tuple[float, float],
    freezer: FrozenDateTimeFactory,
    times: tuple[int, int, int],
) -> None:
    """FUSION-INV-17: a released reference fix rests and judges again once the row returns."""
    speed, bound = fusion_constants
    t_away, t_back, t_out = times
    _clock(freezer, T0 + 3000)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 10.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 200), 300.0, T0 + t_away))
    step = fuse(
        _place(0, 0), 10.0, _place(0, 200), 300.0, t_away, speed=speed, bound=bound
    )
    if t_away == 1500:
        assert not step.old_dominant  # premise of "wide": the row follows the report
    if not step.old_dominant:  # the row left the fix: the release is exercised
        assert haversine_m(_pos(_state(coord)), _place(0, 200)) <= bound + 1e-6
    coord.update_device_cache("dev", _row((0, 5), 80.0, T0 + t_back))
    back = _state(coord)
    assert back["status"] == FUSED  # reached the overlap branch
    assert (
        haversine_m(_pos(back), _place(0, 0)) <= 5.0 + bound + 1e-6
    )  # the row returned
    coord.update_device_cache("dev", _row((0, 600), 250.0, T0 + t_out))
    assert _rejects(coord, "accuracy_gate_rejects") == 1  # 250 >= max(200, 4 * 10)
    assert _state(coord) == back


def test_two_report_excursion_keeps_the_resting_reference(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-17: reports away from a resting reference fix do not replace it."""
    speed, bound = fusion_constants
    _clock(freezer, T0 + 3000)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 10.0, T0, is_own_report=True))
    first = fuse(
        _place(0, 0), 10.0, _place(0, 200), 300.0, 1500, speed=speed, bound=bound
    )
    assert not first.old_dominant  # premise: the row follows the reports away
    for north, t in ((200, 1500), (205, 1550)):
        coord.update_device_cache("dev", _row((0, north), 300.0, T0 + t))
        away = _pos(_state(coord))
        assert (
            haversine_m(away, _place(0, north)) <= bound + 1e-6
        )  # the row left the fix
    coord.update_device_cache("dev", _row((0, 5), 80.0, T0 + 1600))
    back = _state(coord)
    assert back["status"] == FUSED  # reached the overlap branch
    assert (
        haversine_m(_pos(back), _place(0, 0)) <= 5.0 + bound + 1e-6
    )  # the row returned
    coord.update_device_cache("dev", _row((0, 600), 250.0, T0 + 1660))
    assert _rejects(coord, "accuracy_gate_rejects") == 1  # 250 >= max(200, 4 * 10)
    assert _state(coord) == back


@pytest.mark.parametrize("accuracy", [None, 0.0], ids=["none", "zero"])
def test_accuracyless_pass_through_keeps_the_reference_fix(
    fusion_constants: tuple[float, float],
    freezer: FrozenDateTimeFactory,
    accuracy: float | None,
) -> None:
    """FUSION-INV-15, FUSION-INV-16: a pass-through without a radius measures nothing."""
    _clock(freezer, T0 + 930)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), OWN_ACC, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 50), accuracy, T0 + 900))
    row = _state(coord)
    assert haversine_m(_pos(row), _place(0, 50)) <= 0.01  # the pass-through branch
    assert row["accuracy_estimated"] is True
    _assert_reference(coord, _place(0, 0), OWN_ACC, T0)


@pytest.mark.parametrize("dt", [1, 30])
def test_measured_report_after_an_estimated_row_becomes_the_reference_fix(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory, dt: int
) -> None:
    """FUSION-INV-15, FUSION-INV-16: a measured report after an estimated row is the reference."""
    _clock(freezer, T0 + 3000)
    coord = _coordinator(None)
    first = _row((0, 0), None, T0)
    del first["accuracy"]
    coord.update_device_cache("dev", first)
    coord.update_device_cache("dev", _row((0, 100), 300.0, T0 + dt))
    row = _state(coord)
    assert haversine_m(_pos(row), _place(0, 100)) <= 1e-6  # unaveraged
    assert row.get("accuracy_estimated") is not True
    _assert_reference(coord, _place(0, 100), 300.0, T0 + dt)


def test_release_guard_catches_a_too_small_factor(
    freezer: FrozenDateTimeFactory, monkeypatch: pytest.MonkeyPatch
) -> None:
    """FUSION-INV-17: with a release factor of 3 the reference lets go too early."""
    monkeypatch.setattr(cache_mod, "FUSION_REFERENCE_RELEASE_K", 3.0, raising=True)
    _clock(freezer, T0 + 3000)
    coord = _coordinator(None)
    monkeypatch.setattr(cache_mod, "FUSION_AGING_SPEED_MPS", 2.0, raising=True)
    monkeypatch.setattr(cache_mod, "FUSION_MAX_SHIFT_M", 5.0, raising=True)
    _s3(coord)
    coord.update_device_cache("dev", _row((0, 3500), 2000.0, T0 + 2105))
    assert _rejects(coord, "speed_gate_rejects") == 0
    assert haversine_m(_pos(_state(coord)), _place(0, 3500)) <= 5.0 + 1e-6


@pytest.mark.asyncio
async def test_release_guard_catches_a_too_large_factor(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """FUSION-INV-17: a release factor of 24 keeps judging the school run against the home fix."""
    monkeypatch.setattr(cache_mod, "FUSION_REFERENCE_RELEASE_K", 24.0, raising=True)
    coord, after = await _school_run(hass, freezer, until="07:12")
    assert after["07:12"]["hold_state"] == "held"
    _label, offset, accuracy, offset_s, _own = _SCHOOL_RUN[4]
    _clock(freezer, T0 + offset_s + 30)
    coord.update_device_cache("dev", _row(offset, accuracy, T0 + offset_s))
    assert _rejects(coord, "accuracy_gate_rejects") >= 1


def test_release_factor_is_a_single_module_level_definition() -> None:
    """FUSION-INV-17: the release factor is one module constant, not an option."""
    _assert_single_module_constant(
        "FUSION_REFERENCE_RELEASE_K", ("reference_release", "release_k")
    )


def test_sibling_adopts_the_reference_fix_with_the_row(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-15: a sibling that adopts the fused row adopts its reference fix too."""
    _clock(freezer, T0 + 900)
    coord = _coordinator(None)
    key = bytes(range(32))
    coord._identity_key_to_devices = {key: {"a", "b"}}
    for device_id in ("a", "b"):
        coord.update_device_cache(
            device_id,
            _row((0, 0), 50.0, T0, is_own_report=True, identity_key=key.hex()),
        )
    coord.update_device_cache(
        "a", _row((0, 33), 50.0, T0 + 300, identity_key=key.hex())
    )
    row_a, row_b = _state(coord, "a"), _state(coord, "b")
    assert row_a["status"] == FUSED  # reached the overlap branch
    for field in ("latitude", "longitude", "accuracy", "last_seen"):
        assert row_b[field] == row_a[field], field  # the propagation reached b
    _assert_reference(coord, _place(0, 33), 50.0, T0 + 300, device_id="a")
    _assert_reference(coord, _place(0, 33), 50.0, T0 + 300, device_id="b")


def test_sibling_drops_its_reference_fix_when_the_source_has_none(
    freezer: FrozenDateTimeFactory,
) -> None:
    """FUSION-INV-15: a sibling that adopts a row without a reference fix keeps none.

    A trusted row clears the reference fix of its device. The sibling takes the
    same row over, so the fix of its own old position, 1 km away, must go too.
    """
    _clock(freezer, T0 + 900)
    coord = _coordinator(None)
    key = bytes(range(32))
    coord._identity_key_to_devices = {key: {"a", "b"}}
    for device_id in ("a", "b"):
        coord.update_device_cache(
            device_id,
            _row((0, 0), 50.0, T0, is_own_report=True, identity_key=key.hex()),
        )
    _assert_reference(coord, _place(0, 0), 50.0, T0, device_id="b")
    trusted = _row(
        (0, 1000), 20.0, T0 + 300, location_type="trusted", identity_key=key.hex()
    )
    coord.update_device_cache("a", trusted)
    assert haversine_m(_pos(_state(coord, "b")), _place(0, 1000)) <= 0.01
    assert _reference(coord, "a") is None
    assert _reference(coord, "b") is None


def test_late_report_behind_an_expired_fix_leaves_no_reference_fix(
    freezer: FrozenDateTimeFactory,
) -> None:
    """FUSION-INV-15: an expired fix goes even if the fused report cannot replace it.

    The second report is stamped ten seconds after the first but arrives more
    than stale_threshold late. It has no radius of its own, so it is fused with
    the fallback and measures nothing, and the row it meets is as old as the
    fix. Nothing is left to judge by, so no fix may stay behind.
    """
    coord = _coordinator(None)
    _clock(freezer, T0 + 60)
    coord.update_device_cache("dev", _row((0, 0), 10.0, T0, is_own_report=True))
    _assert_reference(coord, _place(0, 0), 10.0, T0)
    _clock(freezer, T0 + 3950)
    coord.update_device_cache("dev", _row((0, 20), None, T0 + 10))
    after = _state(coord)
    assert after["last_seen"] == T0 + 10
    assert after["status"] == FUSED  # reached the overlap branch
    assert _reference(coord) is None


@pytest.mark.asyncio
@pytest.mark.usefixtures("automatic_polling_on")
async def test_purge_forgets_the_reference_fix(monkeypatch: pytest.MonkeyPatch) -> None:
    """FUSION-INV-15: a device re-added under the same id starts without a reference fix."""
    now = time.time()
    coordinator, _counts = _full_coordinator(monkeypatch, _report(now))
    coordinator.update_device_cache(_DEVICE, _prior_fix(now))
    ref = _reference(coordinator, _DEVICE)
    assert ref is not None and ref["accuracy"] == 50.0
    coordinator.purge_device(_DEVICE)
    assert _reference(coordinator, _DEVICE) is None


@pytest.mark.parametrize(
    "position",
    [
        pytest.param({}, id="semantic_only"),
        pytest.param({"latitude": None, "longitude": None}, id="none"),
        pytest.param({"latitude": float("nan"), "longitude": 1.0}, id="nan"),
    ],
)
def test_reliable_row_without_a_position_sets_no_reference_fix(
    freezer: FrozenDateTimeFactory, position: dict[str, Any]
) -> None:
    """FUSION-INV-15: a committed row with a radius but no position is no reference fix.

    A semantic-only report (no coordinates) with a real radius is committed on
    an empty cache; it must neither break the commit nor become the
    measurement the checks judge against. The next located report still
    becomes the reference fix.
    """
    _clock(freezer, T0 + 60)
    coord = _coordinator(None)
    report: dict[str, Any] = {
        "accuracy": 10.0,
        "last_seen": T0,
        "semantic_name": "Home",
    }
    report.update(position)
    coord.update_device_cache("dev", report)
    assert "dev" in coord._device_location_data  # committed, not dropped
    assert _reference(coord) is None
    coord.update_device_cache("dev", _row((0, 0), 12.0, T0 + 30))
    _assert_reference(coord, _place(0, 0), 12.0, T0 + 30)


def test_dropped_report_leaves_the_reference_fix_alone(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-15: a report the significance check drops changes nothing."""
    _clock(freezer, T0 + 300)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 10.0, T0, is_own_report=True))
    before = _state(coord)
    coord.update_device_cache("dev", _row((0, 3), 8.0, T0 - 100))
    assert _rejects(coord, "invalid_ts_drop_count") == 1  # dropped as out of order
    assert _state(coord) == before
    _assert_reference(coord, _place(0, 0), 10.0, T0)


@pytest.mark.asyncio
async def test_held_report_leaves_the_reference_fix_alone(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    fusion_constants: tuple[float, float],
) -> None:
    """FUSION-INV-15: a held report changes nothing about the reference fix."""
    await _setup_zone(hass)
    coord = _coordinator(hass)
    _clock(freezer, T0 + 172)
    coord.update_device_cache("dev", _foreign(A_26, 13.53, T0))
    _clock(freezer, T0 + 623)
    coord.update_device_cache("dev", _foreign((A_26[0] + 5.0, A_26[1]), 60.0, T0 + 600))
    _clock(freezer, T0 + 1172)
    coord.update_device_cache("dev", _foreign(B2_26, 116.0, T0 + 1149))
    assert coord.get_outlier_hold_state("dev") == "held"  # reached the hold
    _assert_reference(coord, _place(*A_26), 13.53, T0)
    assert _hold_store(coord)  # the held report sits in the hold, not the reference


# --- FUSION-INV-15: one frame per check (Codex P2 on #1531) -------------------


def _moved_row(coord: Any) -> dict[str, Any]:
    """Own 10 m fix, then a 100 m report 80 m north five minutes later.

    The aged fusion moves the row towards the report while the 10 m fix stays
    the reference (the row is still within its release distance).
    """
    coord.update_device_cache("dev", _row((0, 0), 10.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 80), 100.0, T0 + 300))
    _assert_reference(coord, _place(0, 0), 10.0, T0)
    row = _state(coord)
    assert row["status"] == FUSED
    return row


def test_report_overlapping_the_reference_fix_is_fused_not_refused(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-12, FUSION-INV-15: the accuracy gate measures in one frame.

    A 200 m report 150 m south of the 10 m reference fix overlaps it
    (150 m <= 10 m + 200 m) although the moved row lies further away than that
    sum. The accuracy gate must not refuse it; it passes the speed gate (a slow
    move) and is fused with the row like any overlapping report.
    """
    speed, bound = fusion_constants
    _clock(freezer, T0 + 900)
    coord = _coordinator(None)
    row = _moved_row(coord)
    radius_sum = 10.0 + 200.0
    south = _place(0, -150)
    # The case only exists while the two frames disagree.
    assert haversine_m(_pos(row), south) > radius_sum
    assert haversine_m(_place(0, 0), south) <= radius_sum
    coord.update_device_cache("dev", _row((0, -150), 200.0, T0 + 600))
    assert _rejects(coord, "accuracy_gate_rejects") == 0
    assert _rejects(coord, "speed_gate_rejects") == 0
    after = _state(coord)
    assert after["last_seen"] == T0 + 600
    assert after["status"] == FUSED
    expected = fuse(
        _pos(row), float(row["accuracy"]), south, 200.0, 300.0, speed=speed, bound=bound
    )
    assert haversine_m(_pos(after), expected.point) <= 0.05


@pytest.mark.parametrize("corrupt", [None, "north"], ids=["none", "text"])
def test_unreadable_reference_position_falls_back_to_the_row_distance(
    fusion_constants: tuple[float, float],
    freezer: FrozenDateTimeFactory,
    corrupt: Any,
) -> None:
    """FUSION-INV-15: the accuracy gate fails open to the row frame.

    ``_is_reference_candidate`` keeps unreadable coordinates out of the store,
    and ``_reference_released`` keeps such a fix rather than releasing it. If
    one got there all the same, the gate's distance to it cannot be computed;
    it then measures from the row, as before the reference fix existed. The
    report of the Codex case lies beyond the row frame (see above), so the
    gate judges it against the 10 m fix and refuses it, without an error.
    """
    _clock(freezer, T0 + 900)
    coord = _coordinator(None)
    row = _moved_row(coord)
    coord._device_reference_fix["dev"]["latitude"] = corrupt
    south = _place(0, -150)
    assert haversine_m(_pos(row), south) > 10.0 + 200.0
    coord.update_device_cache("dev", _row((0, -150), 200.0, T0 + 600))
    assert _rejects(coord, "accuracy_gate_rejects") == 1
    assert _rejects(coord, "speed_gate_rejects") == 0
    assert _state(coord) == row


@pytest.mark.parametrize("corrupt", [None, "wide"], ids=["none", "text"])
def test_unreadable_reference_radius_falls_back_to_the_row(
    freezer: FrozenDateTimeFactory, corrupt: Any
) -> None:
    """FUSION-INV-15: a reference fix without a readable radius judges nothing.

    ``_is_reference_candidate`` keeps such a fix out of the store. If one got
    there all the same, the row judges, as after a restart: the 280 m report is
    less than 4 times coarser than the fused row and is published. Against the
    10 m fix it would be refused (``test_missing_reference_falls_back_to_the_row``,
    variant ``keep``); an error here would lose the report.
    """
    _clock(freezer, T0 + 3000)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 10.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 5), 76.0, T0 + 300))
    assert 4 * _state(coord)["accuracy"] > 280.0
    coord._device_reference_fix["dev"]["accuracy"] = corrupt
    coord.update_device_cache("dev", _row((0, 600), 280.0, T0 + 750))
    assert _rejects(coord, "accuracy_gate_rejects") == 0
    assert haversine_m(_pos(_state(coord)), _place(0, 600)) <= 0.01
    _assert_reference(coord, _place(0, 600), 280.0, T0 + 750)


def test_teleport_that_overlaps_the_reference_fix_is_still_speed_gated(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-15: the speed gate keeps the row frame.

    Two 300 m reports one second apart, 340 m north and 340 m south of a 50 m
    reference fix: both overlap the reference (340 m <= 50 m + 300 m), but the
    second lies about 670 m from the row, which no tracker covers in a second.
    Judging the entry into the speed gate by the reference distance would let
    the row jump back and forth. The first report comes 15 minutes after the
    fix, so the aged fix (50 m + v * 900 s) no longer outweighs it at any
    allowed v and the row follows it north.
    """
    _clock(freezer, T0 + 1000)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 50.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 340), 300.0, T0 + 900))
    before = _state(coord)
    assert haversine_m(_place(0, 0), _place(0, -340)) <= 50.0 + 300.0
    jump = haversine_m(_pos(before), _place(0, -340))
    assert jump > 50.0 + 300.0
    assert jump / 1.0 > cache_mod.DEFAULT_MAX_PLAUSIBLE_SPEED_MPS
    coord.update_device_cache("dev", _row((0, -340), 300.0, T0 + 901))
    assert _rejects(coord, "speed_gate_rejects") == 1
    assert _state(coord) == before


def test_report_near_a_row_moved_towards_it_is_fused_not_refused(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-15: the other direction stays an overlap of the row.

    After the row moved north towards a report, a 200 m report 240 m north of
    the reference lies outside the reference circle (240 m > 210 m) but within
    reach of the row. The row frame decides the entry, so it is fused as before
    the reference fix existed, not refused by the accuracy gate.
    """
    _clock(freezer, T0 + 900)
    coord = _coordinator(None)
    row = _moved_row(coord)
    north = _place(0, 240)
    assert haversine_m(_place(0, 0), north) > 10.0 + 200.0
    assert haversine_m(_pos(row), north) <= 10.0 + 200.0
    coord.update_device_cache("dev", _row((0, 240), 200.0, T0 + 600))
    assert _rejects(coord, "accuracy_gate_rejects") == 0
    after = _state(coord)
    assert after["last_seen"] == T0 + 600
    assert after["status"] == FUSED


@pytest.mark.parametrize("own", [False, True], ids=["crowd", "own"])
def test_fused_report_after_the_speed_gate_seeds_no_return_anchor(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory, own: bool
) -> None:
    """FUSION-INV-15: a report fused for overlapping the reference fix is no jump.

    Only an accepted jump seeds a return anchor, and only an accepted own jump
    supersedes one. A report that misses the row frame but overlaps the
    reference fix is fused, so it must neither overwrite nor clear the anchor
    of the earlier jump, the phone's own report included (F-2 of the review on
    #1531): the return to the start is still recovered.
    The 100 m report comes five minutes after the 20 m fix, so the aged fix
    (20 m + v * 300 s) no longer outweighs it at any allowed v and the row moves
    away from the reference fix.
    """
    _clock(freezer, T0 + 1000)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 10.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 3000), 20.0, T0 + 100))
    anchor = dict(coord._round_trip_anchors["dev"])
    assert haversine_m((anchor["lat"], anchor["lon"]), _place(0, 0)) <= 0.01
    coord.update_device_cache("dev", _row((0, 3060), 100.0, T0 + 400))
    row = _state(coord)
    assert row["status"] == FUSED
    _assert_reference(coord, _place(0, 3000), 20.0, T0 + 100)
    # Misses the row frame, overlaps the reference fix: the fall-through case.
    radius_sum = 20.0 + 200.0
    assert haversine_m(_pos(row), _place(0, 2785)) > radius_sum
    assert haversine_m(_place(0, 3000), _place(0, 2785)) <= radius_sum
    coord.update_device_cache(
        "dev", _row((0, 2785), 200.0, T0 + 410, is_own_report=own)
    )
    assert _state(coord)["last_seen"] == T0 + 410
    assert _state(coord)["status"] == FUSED
    assert coord._round_trip_anchors["dev"] == anchor
    coord.update_device_cache("dev", _row((0, 0), 20.0, T0 + 415))
    assert _rejects(coord, "speed_gate_rejects") == 0
    assert _rejects(coord, "round_trip_recoveries") == 1
    assert haversine_m(_pos(_state(coord)), _place(0, 0)) <= 0.01


def test_report_missing_the_aged_row_is_taken_unaveraged(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-15: overlapping the reference fix is no licence to fuse.

    After a fusion moved the row about 100 m to 115 m north of a 20 m reference
    fix, a 160 m report 170 m south overlaps the fix (170 m <= 20 m + 160 m) but
    misses the aged row circle: the row radius is 100 m and ages by at most
    2.3 m in the one second between the reports, so the reach is at most
    262.3 m against a distance of at least 270 m. The fusion weighs against the
    aged row, so averaging here would hold the row far from where the tracker
    is (F-1 of the review on #1531). The report is taken unaveraged, as before
    the reference fix judged the accuracy gate.
    """
    speed, _bound = fusion_constants
    _clock(freezer, T0 + 900)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 20.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 115), 100.0, T0 + 300))
    row = _state(coord)
    assert row["status"] == FUSED
    _assert_reference(coord, _place(0, 0), 20.0, T0)
    south = _place(0, -170)
    aged_reach = float(row["accuracy"]) + speed * 1.0 + 160.0
    assert haversine_m(_place(0, 0), south) <= 20.0 + 160.0
    assert haversine_m(_pos(row), south) > aged_reach
    coord.update_device_cache("dev", _row((0, -170), 160.0, T0 + 301))
    assert _rejects(coord, "accuracy_gate_rejects") == 0
    assert _rejects(coord, "speed_gate_rejects") == 0
    after = _state(coord)
    assert after["last_seen"] == T0 + 301
    assert after["status"] != FUSED
    assert after["accuracy"] == 160.0
    assert haversine_m(_pos(after), south) <= 0.05
    # Like any accepted jump: the return anchor is the row it left, and the
    # report (160 m is below the gate's floor) becomes the reference fix.
    anchor = coord._round_trip_anchors["dev"]
    assert haversine_m((anchor["lat"], anchor["lon"]), _pos(row)) <= 0.01
    assert anchor["ts"] == T0 + 301
    _assert_reference(coord, south, 160.0, T0 + 301)


def test_coarse_report_missing_the_aged_row_still_meets_the_accuracy_gate(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-15: the unaveraged path keeps the accuracy gate (#216).

    A 250 m report 260 m south overlaps the 20 m reference fix (260 m <= 270 m)
    and misses the aged row circle (at most 102.3 m + 250 m against at least
    360 m). Taken unaveraged without the gate it would replace the reference
    fix, and a 900 m outlier 2 km away would then pass for want of a precise
    fix to judge it (review of F-1 on #1531). The gate refuses it (250 m is at
    least 200 m and four times 20 m), so the row, the reference fix and the
    refusal of the outlier stay as before the F-1 change.
    """
    speed, _bound = fusion_constants
    _clock(freezer, T0 + 900)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 20.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 115), 100.0, T0 + 300))
    row = _state(coord)
    assert row["status"] == FUSED
    coarse = _place(0, -260)
    assert haversine_m(_place(0, 0), coarse) <= 20.0 + 250.0
    assert haversine_m(_pos(row), coarse) > float(row["accuracy"]) + speed + 250.0
    coord.update_device_cache("dev", _row((0, -260), 250.0, T0 + 301))
    assert _rejects(coord, "accuracy_gate_rejects") == 1
    assert _state(coord) == row
    _assert_reference(coord, _place(0, 0), 20.0, T0)
    coord.update_device_cache("dev", _row((0, -2000), 900.0, T0 + 800))
    assert _rejects(coord, "accuracy_gate_rejects") == 2
    assert _state(coord) == row


def test_report_reaching_only_the_aged_row_is_fused(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-15: the reach of the row is its aged radius, not its raw one.

    The same report as in the unaveraged case arrives 100 s after the row
    instead of one second. The raw row circle still misses it (100 m + 160 m
    against at least 270 m), but the row radius has aged by at least 33 m, so
    the aged reach (at least 293 m) covers the at most 285 m distance. The
    fusion weighs against exactly that aged circle, so the report is fused.
    """
    speed, bound = fusion_constants
    _clock(freezer, T0 + 900)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 20.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 115), 100.0, T0 + 300))
    row = _state(coord)
    assert row["status"] == FUSED
    south = _place(0, -170)
    dist = haversine_m(_pos(row), south)
    assert haversine_m(_place(0, 0), south) <= 20.0 + 160.0
    assert dist > float(row["accuracy"]) + 160.0
    assert dist <= float(row["accuracy"]) + speed * 100.0 + 160.0
    coord.update_device_cache("dev", _row((0, -170), 160.0, T0 + 400))
    assert _rejects(coord, "accuracy_gate_rejects") == 0
    after = _state(coord)
    assert after["last_seen"] == T0 + 400
    assert after["status"] == FUSED
    expected = fuse(
        _pos(row), float(row["accuracy"]), south, 160.0, 100.0, speed=speed, bound=bound
    )
    assert haversine_m(_pos(after), expected.point) <= 0.05


# --- FUSION-INV-15: only a report the fusion averages is fused ------------------


def test_coarse_reports_after_an_estimated_position_are_the_accepted_price(
    freezer: FrozenDateTimeFactory,
) -> None:
    """FUSION-INV-22: what giving up the replaced fix costs, stated as a test.

    A report without a radius 150 m north replaces a 20 m fix on the map. A
    300 m report 180 m south is then published although it is 15 times coarser
    than the fix, and a 900 m report 2 km away after it is judged against those
    300 m only (900 < 4 * 300) and published as well. With the fix still judging,
    both were refused and the map kept the estimate. A 1200 m report is refused
    again: the published measurement protects from there on.
    """
    _clock(freezer, T0 + 1300)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 20.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 150), None, T0 + 900))
    assert _state(coord)["accuracy_estimated"] is True
    coord.update_device_cache("dev", _row((0, -180), 300.0, T0 + 1000))
    assert haversine_m(_pos(_state(coord)), _place(0, -180)) <= 0.01
    _assert_reference(coord, _place(0, -180), 300.0, T0 + 1000)
    before = _state(coord)
    coord.update_device_cache("dev", _row((0, -2000), 1200.0, T0 + 1200))
    assert _rejects(coord, "accuracy_gate_rejects") == 1  # 1200 >= 4 * 300
    assert _state(coord) == before
    coord.update_device_cache("dev", _row((0, -2000), 900.0, T0 + 1200))
    assert _rejects(coord, "accuracy_gate_rejects") == 1
    assert haversine_m(_pos(_state(coord)), _place(0, -2000)) <= 0.01


def test_unconfirmed_row_beyond_its_frame_keeps_the_accuracy_gate(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-11, FUSION-INV-15: an unconfirmed row is never averaged, nor bypassed.

    Constructed state: the 20 m fix at the origin is the reference, the row is
    a measured 100 m report 150 m north that was published unconfirmed. A 300 m
    report 180 m south misses the row frame and overlaps the reference. The
    fusion never averages with an unconfirmed row, so the report would pass
    unaveraged; it is a displacement and meets the accuracy gate like one.
    """
    _clock(freezer, T0 + 900)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 20.0, T0, is_own_report=True))
    lat, lon = _place(0, 150)
    coord._device_location_data["dev"] = {
        **_state(coord),
        "latitude": lat,
        "longitude": lon,
        "accuracy": 100.0,
        "last_seen": T0 + 300,
        "is_own_report": False,
    }
    coord._device_outlier_hold = {
        "dev": {"state": "unconfirmed", "last_seen": T0 + 300}
    }
    row = _state(coord)
    _assert_reference(coord, _place(0, 0), 20.0, T0)
    south = _place(0, -180)
    assert haversine_m(_pos(row), south) > 20.0 + 300.0
    assert haversine_m(_place(0, 0), south) <= 20.0 + 300.0
    coord.update_device_cache("dev", _row((0, -180), 300.0, T0 + 400))
    assert _rejects(coord, "accuracy_gate_rejects") == 1
    assert _state(coord) == row
    assert "dev" not in coord._round_trip_anchors


def test_radiusless_report_beyond_the_row_frame_keeps_the_reference_fix(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-16: a radiusless report overlapping the reference measures nothing.

    The row moved about north of a 10 m reference fix. A report without a
    radius 180 m south overlaps the reference (180 m <= 10 m + 200 m) and misses
    the row frame. Ten minutes after the row, its aged radius no longer
    outweighs the 200 m fallback at any allowed v, so the fusion would pass it
    unaveraged: it takes the jump path, and like the pass-through within the
    frame it leaves the reference fix alone.
    """
    _clock(freezer, T0 + 1000)
    coord = _coordinator(None)
    row = _moved_row(coord)
    south = _place(0, -180)
    assert haversine_m(_place(0, 0), south) <= 10.0 + 200.0
    assert haversine_m(_pos(row), south) > 10.0 + 200.0
    coord.update_device_cache("dev", _row((0, -180), None, T0 + 900))
    after = _state(coord)
    assert after["last_seen"] == T0 + 900
    assert haversine_m(_pos(after), south) <= 0.05
    assert after["accuracy_estimated"] is True
    _assert_reference(coord, _place(0, 0), 10.0, T0)


# --- FUSION-INV-18: "both sides only the fallback" reads provenance -------------

_FAR_NORTH_M = 100_000.0


def _measured_200_row(coord: Any, kind: str) -> dict[str, Any]:
    """A row whose published radius is exactly 200 m and measured.

    ``fused``: an own 10 m fix, then a measured 200 m report 10 m north 900 s
    later. The aged cached radius (10 m + v * 900 s, at least 298 m for every
    allowed v) exceeds 200 m, so the fused radius is bounded by the better
    input, the report: exactly 200 m, from a real measurement (Codex P2 on
    #1531). ``measured``: a single own fix with a 200 m radius.
    """
    if kind == "fused":
        coord.update_device_cache("dev", _row((0, 0), 10.0, T0, is_own_report=True))
        coord.update_device_cache("dev", _row((0, 10), 200.0, T0 + 900))
    else:
        coord.update_device_cache(
            "dev", _row((0, 0), 200.0, T0 + 900, is_own_report=True)
        )
    row = _state(coord)
    assert row["accuracy"] == cache_mod.DEFAULT_ACCURACY_FALLBACK_M
    assert row["accuracy_estimated"] is False
    if kind == "fused":
        assert row["status"] == FUSED
    return row


@pytest.mark.parametrize("kind", ["fused", "measured"])
def test_measured_200_m_row_keeps_the_speed_gate(
    fusion_constants: tuple[float, float],
    freezer: FrozenDateTimeFactory,
    kind: str,
) -> None:
    """FUSION-INV-18: a measured radius equal to the fallback value is no fallback.

    A foreign 200 m report 100 km away, five seconds after a row that carries a
    measured 200 m radius, implies 20 km/s. Only two fallback radii skip the
    speed gate (FIX #155); a measured row is no fallback, whatever its value,
    so the teleport is refused and the row stays.
    """
    _clock(freezer, T0 + 1000)
    coord = _coordinator(None)
    before = _measured_200_row(coord, kind)
    coord.update_device_cache("dev", _row((0, _FAR_NORTH_M), 200.0, T0 + 905))
    assert _rejects(coord, "speed_gate_rejects") == 1
    assert _state(coord) == before


@pytest.mark.parametrize(
    ("accuracy", "extra"),
    [
        (None, {}),
        (0.0, {}),
        (float("nan"), {}),
        (200.0, {"accuracy_estimated": True}),
    ],
    ids=["missing", "error-code", "nan", "flagged-fallback"],
)
@pytest.mark.parametrize("north", [50.0, _FAR_NORTH_M], ids=["near", "far"])
def test_two_fallback_radii_still_pass_unaveraged(
    fusion_constants: tuple[float, float],
    freezer: FrozenDateTimeFactory,
    accuracy: float | None,
    extra: dict[str, Any],
    north: float,
) -> None:
    """FUSION-INV-18: two radii nobody measured still pass unaveraged (FIX #155).

    The row carries the fallback (an own fix without a radius); the next report
    carries none of its own either: missing, the error code, not finite, or the
    fallback value flagged estimated by its producer. The report is taken over
    as it is, 50 m away and 100 km away five seconds later. Only the flagged
    form 50 m away depends on the shortcut itself, which keeps two estimates
    from being averaged; the raw forms would also pass the fusion's radiusless
    exit, and far away no gate judges an unmeasured side. The raw arm of the
    shortcut is pinned by ``test_fusion_validity_value_matrix`` (error code
    against error code); this test pins the outcome for every form.
    """
    _clock(freezer, T0 + 1000)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), None, T0 + 900, is_own_report=True))
    row = _state(coord)
    assert row["accuracy_estimated"] is True
    coord.update_device_cache("dev", _row((0, north), accuracy, T0 + 905, **extra))
    assert _rejects(coord, "speed_gate_rejects") == 0
    assert _rejects(coord, "accuracy_gate_rejects") == 0
    after = _state(coord)
    assert after["last_seen"] == T0 + 905
    assert haversine_m(_pos(after), _place(0, north)) <= 0.01
    assert after["accuracy_estimated"] is True


def test_one_fallback_radius_alone_does_not_skip_the_fusion(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-18: the shortcut needs both sides to be fallbacks.

    A report without a radius 20 m from a fresh measured 10 m fix is weighed
    with the fallback; the aged fix (at most 10 m + 2.3 m/s * 10 s) outweighs it,
    so the fusion keeps the row within D of the fix instead of taking the
    report over unaveraged.
    """
    _, bound = fusion_constants
    _clock(freezer, T0 + 1000)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 10.0, T0 + 900, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 20), None, T0 + 910))
    after = _state(coord)
    assert after["last_seen"] == T0 + 910
    assert after["status"] == FUSED
    assert haversine_m(_pos(after), _place(0, 0)) <= bound + 0.01


@pytest.mark.parametrize(
    "update",
    [
        {"semantic_name": "Kitchen"},
        {"semantic_name": "Kitchen", "latitude": None, "longitude": None},
        {"semantic_name": "Kitchen", "accuracy": 76.0, "accuracy_estimated": True},
        {"accuracy": 76.0},
    ],
    ids=["semantic-only", "explicit-none", "estimated-radius", "measured-radius"],
)
def test_coordinate_free_update_keeps_the_reference_fix(
    fusion_constants: tuple[float, float],
    freezer: FrozenDateTimeFactory,
    update: dict[str, Any],
) -> None:
    """FUSION-INV-19: an update without a position of its own is no measurement.

    After a fusion the row carries the aged radius; a semantic or metadata-only
    update keeps the row's coordinates through the merge. It must neither replace
    the precise reference fix with that merged row nor clear it, so the coarse
    outlier of ``test_coarse_outlier_after_a_benign_fusion_is_still_rejected``
    is still refused afterwards (Codex review on #1531, thread 4860745003).
    """
    _clock(freezer, T0 + 3000)
    coord = _coordinator(None)
    before = _s1(coord)
    assert before["status"] == FUSED  # reached the overlap branch
    _assert_reference(coord, _place(0, 0), 10.0, T0)
    coord.update_device_cache("dev", {"last_seen": T0 + 300, **update})
    committed = _state(coord)
    assert committed["last_seen"] == T0 + 300  # committed, not dropped
    assert _pos(committed) == _pos(before)  # the merge kept the coordinates
    _assert_reference(coord, _place(0, 0), 10.0, T0)
    coord.update_device_cache("dev", _row((0, 600), 280.0, T0 + 750))
    assert _rejects(coord, "accuracy_gate_rejects") == 1  # 280 >= max(200, 4 * 10)


@pytest.mark.parametrize("north", [30.0, 0.0], ids=["30m-north", "same-point"])
@pytest.mark.parametrize(
    "first_extra",
    [{"is_own_report": True}, {}],
    ids=["own-row", "crowd-row"],
)
def test_reference_stays_when_the_merge_keeps_the_row(
    fusion_constants: tuple[float, float],
    freezer: FrozenDateTimeFactory,
    first_extra: dict[str, Any],
    north: float,
) -> None:
    """FUSION-INV-20: the reference only advances on a step the row adopted.

    A 5 m report 30 m north (or at the very same point, where only the radius
    tells the kept row apart) with the cached stamp is fused, but the merge keeps
    the cached geometry because the row outranks it (an own fix as in the Codex
    review on #1531, thread 4861238048, or an earlier crowd row). The discarded
    fix must not become the reference, or the gate #216 refuses a 200 m report
    250 m south that overlaps the published fix.
    """
    _clock(freezer, T0 + 1000)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 100.0, T0, **first_extra))
    before = _state(coord)
    _assert_reference(coord, _place(0, 0), 100.0, T0)
    coord.update_device_cache("dev", _row((0, north), 5.0, T0))
    kept = _state(coord)
    assert _pos(kept) == _pos(before)  # the merge kept the geometry
    assert kept["accuracy"] == before["accuracy"]
    _assert_reference(coord, _place(0, 0), 100.0, T0)
    coord.update_device_cache("dev", _row((0, -250), 200.0, T0 + 300))
    assert _rejects(coord, "accuracy_gate_rejects") == 0
    assert _state(coord)["last_seen"] == T0 + 300


def test_reference_stays_when_the_merge_keeps_the_row_unaveraged(
    fusion_constants: tuple[float, float], freezer: FrozenDateTimeFactory
) -> None:
    """FUSION-INV-20 on the unaveraged path: a discarded report stores nothing.

    Own 10 m fix, then an own report without a radius 20 m north (fused, the
    row carries 70 m). A crowd 10 m fix 40 m north with that row's stamp is
    taken over unaveraged, and the merge keeps the own row. Storing the kept
    row as the measurement would swap the precise 10 m reference for 70 m.
    """
    _clock(freezer, T0 + 1000)
    coord = _coordinator(None)
    coord.update_device_cache("dev", _row((0, 0), 10.0, T0, is_own_report=True))
    coord.update_device_cache("dev", _row((0, 20), None, T0 + 60, is_own_report=True))
    before = _state(coord)
    _assert_reference(coord, _place(0, 0), 10.0, T0)
    coord.update_device_cache("dev", _row((0, 40), 10.0, T0 + 60))
    kept = _state(coord)
    assert _pos(kept) == _pos(before)  # the merge kept the own row
    assert kept["accuracy"] == before["accuracy"]
    _assert_reference(coord, _place(0, 0), 10.0, T0)
