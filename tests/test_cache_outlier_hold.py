# tests/test_cache_outlier_hold.py
"""Outlier hold: a single coarse foreign report leaving a zone is held.

Geometry is SHIFTED on purpose (public repository): every point is an east/north
offset in metres from a fictitious zone centre in the open Atlantic. Distances,
accuracies and time offsets are those of two observed incidents (no calendar
dates in the public repository); the earlier incident is reconstructed from
measured distances only.
"""

from __future__ import annotations

import copy
import inspect
import json
import logging
import math
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Any

import pytest
from freezegun.api import FrozenDateTimeFactory
from homeassistant.core import HomeAssistant

from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.coordinator import cache as cache_mod
from custom_components.googlefindmy.coordinator.helpers.geo import ACCURACY_BUCKET_STATS
from custom_components.googlefindmy.location_row_markers import POSITION_REUSED_KEY
from tests.helpers.config_entries_stub import make_config_entry
from tests.helpers.fusion_oracle import fuse

ORIGIN = (45.0, -30.0)  # fictitious, not a place anyone lives
ZONE_RADIUS_M = 95.0
ZONE_ID = "zone.test_zone"
T0 = 1_800_000_000.0
_EARTH_RADIUS_M = 6_371_008.8

# Offsets (east_m, north_m) computed once from the measured incident distances.
A_26 = (15.7, -60.1)
B2_26 = (167.0, -144.7)
C2_26 = (1.4, -98.0)
A_25 = (15.7, -60.1)
B_25 = (517.7, -562.1)  # 710 m south-east of A
C_25 = (-24.3, -60.1)  # 40 m west of A
# Independent 1/acc**2 means, not the integration's code.
FUSED_A_C2 = (44.999444639, -29.999808257)
FUSED_B2_C2 = (44.999022183, -29.999498346)


def _place(east_m: float, north_m: float) -> tuple[float, float]:
    """Return (lat, lon) of an east/north offset from ``ORIGIN``."""
    lat = ORIGIN[0] + math.degrees(north_m / _EARTH_RADIUS_M)
    lon = ORIGIN[1] + math.degrees(
        east_m / (_EARTH_RADIUS_M * math.cos(math.radians(ORIGIN[0])))
    )
    return lat, lon


def _distance_m(a: tuple[float, float], b: tuple[float, float]) -> float:
    """Haversine distance, written here so the test does not reuse cache code."""
    la1, lo1, la2, lo2 = map(math.radians, (*a, *b))
    h = (
        math.sin((la2 - la1) / 2) ** 2
        + math.cos(la1) * math.cos(la2) * math.sin((lo2 - lo1) / 2) ** 2
    )
    return 2 * _EARTH_RADIUS_M * math.asin(math.sqrt(h))


def _oracle_fuse(
    old: tuple[tuple[float, float], float],
    new: tuple[tuple[float, float], float],
    dt_s: float,
) -> Any:
    """Expected fusion step from the oracle, with v and D read from the module now."""
    (old_point, old_acc), (new_point, new_acc) = old, new
    return fuse(
        old_point,
        old_acc,
        new_point,
        new_acc,
        dt_s,
        speed=cache_mod.FUSION_AGING_SPEED_MPS,
        bound=cache_mod.FUSION_MAX_SHIFT_M,
    )


def _foreign(
    offset: tuple[float, float], accuracy: float, seen: float
) -> dict[str, Any]:
    """A foreign (crowd) report as the decrypt layer hands it to the cache."""
    lat, lon = _place(*offset)
    return {
        "latitude": lat,
        "longitude": lon,
        "accuracy": accuracy,
        "last_seen": seen,
        "is_own_report": False,
        "status": "AGGREGATED",
        "location_type": "sensor",
    }


def _coordinator(hass: HomeAssistant) -> Any:
    """A coordinator wired for the real ``update_device_cache`` path.

    Same ``__new__`` pattern as ``tests/test_cache_round_trip.py``; the gate
    switches are the real methods (no config entry, so the defaults apply).
    """
    coord = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    coord.hass = hass
    coord._device_location_data = {}
    coord._device_names = {}
    coord._device_update_history = {}
    coord._round_trip_anchors = {}
    counts: Counter[str] = Counter()
    coord.increment_stat = lambda name, *_a, **_k: counts.update([name])
    coord.stat_counts = counts
    coord._apply_report_type_cooldown = lambda *_a, **_k: None
    coord._is_on_hass_loop = lambda: True
    coord._run_on_hass_loop = lambda *_a, **_k: None
    return coord


async def _setup_zone(hass: HomeAssistant) -> None:
    """Load one test zone; await the bus so ``async_in_zones`` sees it.

    The zone list is filled by a state-added listener, so without the
    ``async_block_till_done`` the zone exists as a state but no lookup finds it.
    The helper checks its own result: a zone no lookup finds would let every
    "not held" assertion pass without measuring anything.
    """
    from homeassistant.components import zone

    zone.async_setup_track_zone_entity_ids(hass)
    hass.states.async_set(
        ZONE_ID,
        "0",
        {
            "latitude": ORIGIN[0],
            "longitude": ORIGIN[1],
            "radius": ZONE_RADIUS_M,
            "friendly_name": "Test zone",
        },
    )
    await hass.async_block_till_done()
    centre = {"latitude": ORIGIN[0], "longitude": ORIGIN[1], "accuracy": 0.0}
    assert _active_zone(hass, centre) == ZONE_ID, "test zone was not loaded"
    in_zones = getattr(zone, "async_in_zones", None)
    if in_zones is not None:
        active, _zones = in_zones(hass, ORIGIN[0], ORIGIN[1], 0.0)
        assert active is not None and active.entity_id == ZONE_ID, (
            "test zone was not loaded"
        )


def _push(
    coord: Any,
    freezer: FrozenDateTimeFactory,
    wall: float,
    row: dict[str, Any],
) -> dict[str, Any]:
    """Deliver ``row`` on the push path at wall-clock ``wall``; return the cache row."""
    freezer.move_to(datetime.fromtimestamp(wall, tz=UTC))
    coord.update_device_cache("dev", dict(row))
    return dict(coord._device_location_data["dev"])


def _active_zone(hass: HomeAssistant, row: dict[str, Any]) -> str | None:
    from homeassistant.components import zone

    # async_in_zones is missing on the declared floor; its device tracker
    # asks async_active_zone, which is the first element of the pair later on.
    active = zone.async_active_zone(
        hass, row["latitude"], row["longitude"], row["accuracy"]
    )
    return None if active is None else active.entity_id


async def _run_26_11(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory
) -> tuple[Any, list[dict[str, Any]]]:
    await _setup_zone(hass)
    coord = _coordinator(hass)
    a = _foreign(A_26, 13.53, T0)
    b2 = _foreign(B2_26, 116.0, T0 + 1149)
    c2 = _foreign(C2_26, 63.35, T0 + 2300)
    after_a = _push(coord, freezer, T0 + 172, a)
    after_b2 = _push(coord, freezer, T0 + 1172, b2)
    after_c2 = _push(coord, freezer, T0 + 2685, c2)
    return coord, [after_a, after_b2, after_c2]


@pytest.mark.asyncio
async def test_incident_26_11_held_report_never_published(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """B2 (116 m, out of the zone A is in) is held; it is never the published row."""
    _coord, (after_a, after_b2, after_c2) = await _run_26_11(hass, freezer)

    assert after_a["last_seen"] == T0
    assert after_b2["last_seen"] == T0, "B2 was published instead of held"
    assert _active_zone(hass, after_b2) == ZONE_ID
    b2_position = _place(*B2_26)
    for row in (after_b2, after_c2):
        assert _distance_m((row["latitude"], row["longitude"]), b2_position) > 1.0
    assert _active_zone(hass, after_c2) == ZONE_ID


@pytest.mark.asyncio
async def test_incident_26_11_follow_up_fuses_with_predecessor_only(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """C2 fuses with A, not with the held B2 (FUSION-INV-11)."""
    _coord, (_after_a, _after_b2, after_c2) = await _run_26_11(hass, freezer)

    published = (after_c2["latitude"], after_c2["longitude"])
    with_a = _oracle_fuse((_place(*A_26), 13.53), (_place(*C2_26), 63.35), 2300).point
    assert _distance_m(published, with_a) <= 0.01, (
        f"published {published} is {_distance_m(published, with_a):.2f} m "
        f"from the A+C2 fusion ({_distance_m(published, FUSED_B2_C2):.2f} m from B2+C2)"
    )


@pytest.mark.asyncio
async def test_incident_26_11_follow_up_fuses_with_predecessor_only_close_in_time(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """FUSION-INV-11: seconds apart, C2 still fuses with A and not with the held B2.

    Over the original gap the aged A has little weight left, so the A and B2
    fusions lie close together; ten seconds keep them apart for any speed.
    """
    await _setup_zone(hass)
    coord = _coordinator(hass)
    _push(coord, freezer, T0 + 172, _foreign(A_26, 13.53, T0))
    after_b2 = _push(coord, freezer, T0 + 1172, _foreign(B2_26, 116.0, T0 + 5))
    assert after_b2["last_seen"] == T0
    assert _hold_store(coord)["dev"]["state"] == "held"  # reached the hold
    after_c2 = _push(coord, freezer, T0 + 2685, _foreign(C2_26, 63.35, T0 + 10))

    published = (after_c2["latitude"], after_c2["longitude"])
    with_a = _oracle_fuse((_place(*A_26), 13.53), (_place(*C2_26), 63.35), 10).point
    with_b2 = _oracle_fuse((_place(*B2_26), 116.0), (_place(*C2_26), 63.35), 5).point
    assert _distance_m(with_a, with_b2) >= 1.0  # the two fusions are apart
    assert _distance_m(published, with_a) <= 0.01


@pytest.mark.asyncio
async def test_incident_25_11_reconstructed_held_and_discarded(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """Geometry reconstructed from measured distances only.

    B (99.9 m, 710 m away, out of the zone) is held and never published; the
    zone judgement stays on the test zone through B and the follow-up C.
    """
    await _setup_zone(hass)
    coord = _coordinator(hass)
    a = _foreign(A_25, 15.5, T0)
    b = _foreign(B_25, 99.9, T0 + 278)
    c = _foreign(C_25, 100.0, T0 + 1179)

    after_a = _push(coord, freezer, T0 + 43, a)
    after_b = _push(coord, freezer, T0 + 713, b)
    after_c = _push(coord, freezer, T0 + 1619, c)

    assert after_a["last_seen"] == T0
    assert after_b["last_seen"] == T0, "B was published instead of held"
    b_position = _place(*B_25)
    for row in (after_b, after_c):
        assert _distance_m((row["latitude"], row["longitude"]), b_position) > 1.0
        assert _active_zone(hass, row) == ZONE_ID


# ---------------------------------------------------------------------------
# The fail-open arms, the order against the gates and the entry paths.
# ---------------------------------------------------------------------------

_MANIFEST = (
    Path(__file__).resolve().parents[1]
    / "custom_components"
    / "googlefindmy"
    / "manifest.json"
)


def _hold_store(coord: Any) -> dict[str, Any]:
    return dict(getattr(coord, "_device_outlier_hold", None) or {})


async def _a_then(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    b2: dict[str, Any],
    *,
    zones: bool = True,
) -> tuple[Any, dict[str, Any]]:
    """Publish A of the 26th, then deliver ``b2`` on the push path."""
    if zones:
        await _setup_zone(hass)
    coord = _coordinator(hass)
    _push(coord, freezer, T0 + 172, _foreign(A_26, 13.53, T0))
    return coord, _push(coord, freezer, T0 + 1172, b2)


def _b2(**extra: Any) -> dict[str, Any]:
    row = _foreign(B2_26, 116.0, T0 + 1149)
    row.update(extra)
    return row


@pytest.mark.asyncio
async def test_trusted_semantic_report_is_never_held(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A trusted row carries a configured radius, not a measurement."""
    coord, after = await _a_then(hass, freezer, _b2(location_type="trusted"))

    assert after["last_seen"] == T0 + 1149
    assert _hold_store(coord) == {}
    assert coord.stat_counts["outlier_holds"] == 0


@pytest.mark.asyncio
async def test_own_report_is_never_held(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """The device's own report is its own position; it is published."""
    coord, after = await _a_then(
        hass, freezer, _b2(is_own_report=True, is_network_report=False)
    )

    assert after["last_seen"] == T0 + 1149
    assert _hold_store(coord) == {}


@pytest.mark.asyncio
async def test_no_hass_means_no_hold(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """Without hass there is no zone judgement, so nothing is held."""
    await _setup_zone(hass)
    coord = _coordinator(hass)
    _push(coord, freezer, T0 + 172, _foreign(A_26, 13.53, T0))
    coord.hass = None
    after = _push(coord, freezer, T0 + 1172, _b2())

    assert after["last_seen"] == T0 + 1149
    assert _hold_store(coord) == {}


@pytest.mark.asyncio
async def test_no_zones_loaded_means_no_hold(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """Zone tracking set up but no zone defined: A is in no zone."""
    from homeassistant.components import zone

    zone.async_setup_track_zone_entity_ids(hass)
    coord, after = await _a_then(hass, freezer, _b2(), zones=False)

    assert after["last_seen"] == T0 + 1149
    assert _hold_store(coord) == {}


@pytest.mark.asyncio
async def test_substituted_accuracy_is_never_held(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A radius the Google Home filter substituted is not a measurement."""
    coord, after = await _a_then(hass, freezer, _b2(_accuracy_substituted=True))

    assert after["last_seen"] == T0 + 1149
    assert _hold_store(coord) == {}


@pytest.mark.asyncio
async def test_zone_check_error_means_no_hold_and_logs_no_coordinates(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A failing zone lookup publishes the report and logs only the error type."""
    from custom_components.googlefindmy.coordinator import cache as cache_module

    def _boom(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("zone lookup failed")

    await _setup_zone(hass)
    coord = _coordinator(hass)
    _push(coord, freezer, T0 + 172, _foreign(A_26, 13.53, T0))
    # Patch the name the hold calls: the fixture above reloads the Home Assistant
    # modules, so the module object in sys.modules is not the one cache.py bound.
    monkeypatch.setattr(cache_module, "ha_zone", SimpleNamespace(async_in_zones=_boom))
    caplog.set_level(logging.DEBUG, logger="custom_components.googlefindmy")
    after = _push(coord, freezer, T0 + 1172, _b2())

    assert after["last_seen"] == T0 + 1149
    assert _hold_store(coord) == {}
    assert "zone check failed (RuntimeError)" in caplog.text
    for offset in (A_26, B2_26, C2_26):
        for value in _place(*offset):
            assert f"{value:.4f}" not in caplog.text


@pytest.mark.asyncio
async def test_hold_works_where_only_async_active_zone_exists(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    monkeypatch: pytest.MonkeyPatch,
    freezer: FrozenDateTimeFactory,
) -> None:
    """Releases before ``async_in_zones`` (the declared floor) still hold B2.

    Their device tracker asks ``zone.async_active_zone``; the hold asks the same
    function there instead of failing open on the missing ``async_in_zones``.
    """
    from homeassistant.components import zone

    from custom_components.googlefindmy.coordinator import cache as cache_module

    monkeypatch.setattr(
        cache_module,
        "ha_zone",
        SimpleNamespace(async_active_zone=zone.async_active_zone),
    )
    coord, after = await _a_then(hass, freezer, _b2())

    assert after["last_seen"] == T0, "B2 was published instead of held"
    assert coord.stat_counts["outlier_holds"] == 1


def test_manifest_lists_zone_after_dependency() -> None:
    """The hold reads the zone helpers; zone loads first when present."""
    manifest = json.loads(_MANIFEST.read_text(encoding="utf-8"))

    assert "zone" in manifest["after_dependencies"]


@pytest.mark.asyncio
async def test_report_inside_the_zone_is_not_held(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """Coarse, much coarser and near, but still in the zone: published."""
    inside = _foreign((0.0, -40.0), 100.0, T0 + 1149)
    assert _active_zone(hass, inside) is None  # no zone loaded yet
    coord, after = await _a_then(hass, freezer, inside)

    assert _active_zone(hass, inside) == ZONE_ID
    assert after["last_seen"] == T0 + 1149
    assert _hold_store(coord) == {}
    assert coord.stat_counts["outlier_holds"] == 0


def _diag(metres: float) -> tuple[float, float]:
    """North-east offset ``metres`` from the zone centre: both coordinates move."""
    side = metres / math.sqrt(2.0)
    return (side, side)


def _weighted_mean(
    first: tuple[tuple[float, float], float], second: tuple[tuple[float, float], float]
) -> tuple[float, float]:
    """Independent 1/acc**2 mean of two (lat, lon) points, not the cache code."""
    (p1, a1), (p2, a2) = first, second
    w1, w2 = 1.0 / a1**2, 1.0 / a2**2
    return (
        (p1[0] * w1 + p2[0] * w2) / (w1 + w2),
        (p1[1] * w1 + p2[1] * w2) / (w1 + w2),
    )


async def _edge_then(
    hass: HomeAssistant,
    freezer: FrozenDateTimeFactory,
    edge: tuple[tuple[float, float], float],
    report: dict[str, Any],
) -> tuple[Any, dict[str, Any], dict[str, Any]]:
    """Publish a precise fix near the zone edge, then deliver ``report``."""
    await _setup_zone(hass)
    coord = _coordinator(hass)
    before = _push(coord, freezer, T0 + 172, _foreign(edge[0], edge[1], T0))
    assert _active_zone(hass, before) == ZONE_ID
    assert _active_zone(hass, report) != ZONE_ID  # the raw report has left
    return coord, before, _push(coord, freezer, T0 + 1172, report)


@pytest.mark.asyncio
async def test_report_the_fusion_keeps_in_the_zone_is_not_held(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """Overlapping coarse report: the hold judges the fused row, not the raw one.

    The raw report meets every number criterion and is out of the zone, but
    its circle overlaps the precise predecessor at the edge, so the fusion
    publishes a position about 1 m further out that is still in the zone.
    Holding the raw report would publish it unfused at the timeout: a
    departure the fusion never made.
    """
    edge = (_diag(95.0), 10.0)
    # One second after the edge fix (FUSION-INV-11): the purpose, a fused row
    # kept in the zone, does not depend on the gap; the long gap is below.
    report = _foreign(_diag(200.0), 100.0, T0 + 1)
    coord, _before, after = await _edge_then(hass, freezer, edge, report)

    expected = _oracle_fuse(
        (_place(*edge[0]), edge[1]), (_place(*_diag(200.0)), 100.0), 1
    ).point
    assert after["last_seen"] == T0 + 1
    assert _distance_m((after["latitude"], after["longitude"]), expected) <= 0.01
    assert _active_zone(hass, after) == ZONE_ID
    assert _hold_store(coord) == {}
    assert coord.stat_counts["outlier_holds"] == 0


@pytest.mark.asyncio
async def test_long_gap_coarse_report_out_of_zone_is_held(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """FUSION-INV-11: after a long gap the coarse report dominates and is held.

    The edge fix has aged past the report's radius, so the fusion stays near
    the report, out of the zone, and the hold keeps it back instead of
    publishing an average that never left.
    """
    await _setup_zone(hass)
    coord = _coordinator(hass)
    edge = (_diag(95.0), 10.0)
    before = _push(coord, freezer, T0 + 172, _foreign(edge[0], edge[1], T0))
    assert _active_zone(hass, before) == ZONE_ID
    report = _foreign(_diag(200.0), 100.0, T0 + 2300)
    assert _active_zone(hass, report) != ZONE_ID

    after = _push(coord, freezer, T0 + 2323, report)

    assert after["last_seen"] == T0
    assert coord.get_outlier_hold_state("dev") == "held"
    assert coord.stat_counts["outlier_holds"] == 1


@pytest.mark.asyncio
async def test_report_inside_by_its_own_radius_is_not_held(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A fused exit is not held while the raw report still reaches the zone.

    The fused row keeps the predecessor's 20 m and lies about 22 m beyond the
    radius, so it leaves the zone; the raw report lies 98 m beyond it at
    100 m and is still inside. Held, it would be published at the timeout
    inside the zone and marked unconfirmed without any exit, so the fusion
    publishes its exit at once, as without the hold.
    """
    await _setup_zone(hass)
    coord = _coordinator(hass)
    edge = (_diag(114.0), 20.0)
    before = _push(coord, freezer, T0 + 172, _foreign(edge[0], edge[1], T0))
    assert _active_zone(hass, before) == ZONE_ID
    # One second after the edge fix (FUSION-INV-11); the long gap is below.
    report = _foreign(_diag(193.0), 100.0, T0 + 1)
    assert _active_zone(hass, report) == ZONE_ID  # the raw radius reaches in

    after = _push(coord, freezer, T0 + 1172, report)

    expected = _oracle_fuse(
        (_place(*edge[0]), edge[1]), (_place(*_diag(193.0)), 100.0), 1
    ).point
    assert after["last_seen"] == T0 + 1
    assert _distance_m((after["latitude"], after["longitude"]), expected) <= 0.01
    assert after["accuracy"] == pytest.approx(20.0 + cache_mod.FUSION_AGING_SPEED_MPS)
    assert _active_zone(hass, after) != ZONE_ID
    assert _hold_store(coord) == {}
    assert coord.stat_counts["outlier_holds"] == 0


@pytest.mark.asyncio
async def test_long_gap_report_reaching_in_stays_published_in_zone(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """FUSION-INV-11: after a long gap the dominating report is published in the zone.

    The aged edge fix weighs little, the row stays near the raw report with
    its 100 m, and that radius still reaches the zone: nothing to hold.
    """
    await _setup_zone(hass)
    coord = _coordinator(hass)
    edge = (_diag(114.0), 20.0)
    before = _push(coord, freezer, T0 + 172, _foreign(edge[0], edge[1], T0))
    assert _active_zone(hass, before) == ZONE_ID
    report = _foreign(_diag(193.0), 100.0, T0 + 1149)

    after = _push(coord, freezer, T0 + 1172, report)

    step = _oracle_fuse(
        (_place(*edge[0]), edge[1]), (_place(*_diag(193.0)), 100.0), 1149
    )
    assert after["last_seen"] == T0 + 1149
    assert _distance_m((after["latitude"], after["longitude"]), step.point) <= 0.01
    assert after["accuracy"] == pytest.approx(step.accuracy)
    assert _active_zone(hass, after) == ZONE_ID
    assert _hold_store(coord) == {}
    assert coord.stat_counts["outlier_holds"] == 0


@pytest.mark.asyncio
async def test_overlapping_report_the_fusion_takes_out_of_the_zone_is_held(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """Overlap alone does not exempt a report: a fused exit is still held.

    The predecessor sits 1 m inside the edge (19 m beyond the radius at 20 m
    accuracy); the fused row would lie about 24.7 m beyond it at 20 m, so it
    would leave the zone, and the raw report is held as it arrived.
    """
    edge = (_diag(114.0), 20.0)
    report = _foreign(_diag(213.0), 81.0, T0 + 1149)
    fused = _weighted_mean((_place(*edge[0]), edge[1]), (_place(*_diag(213.0)), 81.0))
    coord, before, after = await _edge_then(hass, freezer, edge, report)

    assert (
        _active_zone(
            hass, {"latitude": fused[0], "longitude": fused[1], "accuracy": 20.0}
        )
        != ZONE_ID
    )
    assert after["last_seen"] == T0
    assert (after["latitude"], after["longitude"]) == (
        before["latitude"],
        before["longitude"],
    )
    held = _hold_store(coord)["dev"]
    assert held["state"] == "held"
    assert (held["row"]["latitude"], held["row"]["longitude"]) == (
        report["latitude"],
        report["longitude"],
    )
    assert coord.stat_counts["outlier_holds"] == 1


@pytest.mark.asyncio
async def test_accuracy_gate_rejection_still_belongs_to_216(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A fix #216 rejects is rejected by #216, not held.

    5,000 m away with 1,600 m: outside the zone, at most ten radii away and
    four times coarser than A, so the hold would take it if it ran first.
    """
    far = _foreign((5_000.0, -60.1), 1_600.0, T0 + 600)
    coord, after = await _a_then(hass, freezer, far)

    distance = _distance_m(_place(*A_26), (far["latitude"], far["longitude"]))
    assert 1_700.0 <= distance <= 16_000.0
    assert _active_zone(hass, far) != ZONE_ID
    assert after["last_seen"] == T0
    assert coord.stat_counts["accuracy_gate_rejects"] == 1
    assert coord.get_coarse_fix("dev") is not None
    assert coord.stat_counts["outlier_holds"] == 0
    assert _hold_store(coord) == {}


@pytest.mark.asyncio
async def test_speed_gate_rejection_leaves_hold_untouched(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """With B2 held, an impossible jump is the speed gate's; the hold stays.

    50 km in 100 s against A is 500 m/s, above the 400 m/s cap; 150 m keeps it
    below #216, which would otherwise reject it first.
    """
    coord, _after = await _a_then(hass, freezer, _b2())
    held = _hold_store(coord)
    assert held["dev"]["state"] == "held"

    teleport = _foreign((50_000.0, 0.0), 150.0, T0 + 100)
    after = _push(coord, freezer, T0 + 1200, teleport)

    assert coord.stat_counts["speed_gate_rejects"] == 1
    assert after["last_seen"] == T0
    assert _hold_store(coord) == held
    assert coord.stat_counts["outlier_holds"] == 1


@pytest.mark.asyncio
async def test_held_report_neither_seeds_nor_consumes_an_anchor(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A held report has no anchor contact, in both directions."""
    # Seed: at the base B2 passed the speed gate and seeded an anchor at A.
    coord, _after = await _a_then(hass, freezer, _b2())
    assert coord._round_trip_anchors == {}

    # Seed again, with an anchor already present: it stays exactly as it was.
    await hass.async_block_till_done()
    coord = _coordinator(hass)
    _push(coord, freezer, T0 + 172, _foreign(A_26, 13.53, T0))
    lat, lon = _place(-3_000.0, 0.0)
    coord._round_trip_anchors["dev"] = {"lat": lat, "lon": lon, "ts": T0 - 10}
    before = {k: dict(v) for k, v in coord._round_trip_anchors.items()}
    _push(coord, freezer, T0 + 1172, _b2())
    assert coord._round_trip_anchors == before

    # Consume: rescue geometry. The cached fix is far from the report, the
    # report lands on a remembered anchor and is too fast for the speed gate,
    # so without the hold the round-trip recovery would accept it and burn
    # the anchor after the commit.
    coord = _coordinator(hass)
    _push(coord, freezer, T0 + 10, _foreign((0.0, 0.0), 20.0, T0))
    lat, lon = _place(1_000.0, 0.0)
    coord._round_trip_anchors["dev"] = {"lat": lat, "lon": lon, "ts": T0}
    before = {k: dict(v) for k, v in coord._round_trip_anchors.items()}
    after = _push(coord, freezer, T0 + 12, _foreign((1_000.0, 0.0), 150.0, T0 + 2))

    assert coord.stat_counts["round_trip_recoveries"] == 1
    assert after["last_seen"] == T0
    assert _hold_store(coord)["dev"]["state"] == "held"
    assert coord._round_trip_anchors == before


@pytest.mark.asyncio
async def test_repeat_of_held_report_is_swallowed_without_resolution(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """B2 delivered again stays held, is not counted again."""
    coord, _after = await _a_then(hass, freezer, _b2())
    held = _hold_store(coord)

    after = _push(coord, freezer, T0 + 1232, _b2())

    assert after["last_seen"] == T0
    assert _hold_store(coord) == held
    assert coord.stat_counts["outlier_holds"] == 1


@pytest.mark.parametrize(
    "extra",
    [
        pytest.param({"is_own_report": True, "is_network_report": False}, id="own"),
        pytest.param({"location_type": "trusted"}, id="trusted"),
        pytest.param({"_accuracy_substituted": True}, id="substituted"),
    ],
)
@pytest.mark.asyncio
async def test_exempt_report_with_the_held_stamp_is_published(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    extra: dict[str, Any],
) -> None:
    """A report that is never held is not taken for a repeat of the held one.

    Same ``last_seen`` as the held B2, but own, trusted or with a substituted
    radius: the exemptions are checked before the repeat match, so the report
    is published instead of being swallowed as the held one again.
    """
    coord, _after = await _a_then(hass, freezer, _b2())
    assert _hold_store(coord)  # B2 is held

    after = _push(coord, freezer, T0 + 1232, _b2(**extra))

    assert after["last_seen"] == T0 + 1149


@pytest.mark.asyncio
async def test_regressed_stamp_is_left_to_the_significance_gate(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A stamp older than the published row is dropped, not held."""
    coord, after = await _a_then(hass, freezer, _foreign(B2_26, 116.0, T0 - 100))

    assert after["last_seen"] == T0
    assert _hold_store(coord) == {}
    assert coord.stat_counts["outlier_holds"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["push", "seed", "poll", "locate"])
async def test_entry_paths_hold_alike(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    path: str,
) -> None:
    """Every entry path that runs the fusion holds B2 the same way.

    Push and seed go through ``update_device_cache``; poll and manual locate
    call the fusion first and skip the commit on ``False`` (``polling.py``,
    ``locate.py``), which is what the direct call below does.
    """
    await _setup_zone(hass)
    coord = _coordinator(hass)
    _push(coord, freezer, T0 + 172, _foreign(A_26, 13.53, T0))
    freezer.move_to(datetime.fromtimestamp(T0 + 1172, tz=UTC))
    if path in ("push", "seed"):
        source = None if path == "push" else "seed"
        coord.update_device_cache("dev", _b2(), source=source)
    else:
        assert coord._apply_weighted_location_fusion("dev", _b2()) is False

    held = _hold_store(coord)["dev"]
    assert held["state"] == "held"
    assert held["last_seen"] == T0 + 1149
    assert held["zone"] == ZONE_ID
    assert coord._device_location_data["dev"]["last_seen"] == T0
    assert coord.stat_counts["outlier_holds"] == 1


def test_hold_counters_are_in_the_stats_table() -> None:
    """The four hold counters are declared where ``increment_stat`` looks."""
    src = inspect.getsource(GoogleFindMyCoordinator.__init__)

    for key in (
        "outlier_holds",
        "outlier_hold_confirms",
        "outlier_hold_discards",
        "outlier_hold_timeouts",
    ):
        assert f'"{key}": 0,' in src


# --- Repeat match keyed on the report identity, and the exits of the check ---

B3_26 = (175.0, -150.0)  # another coarse fix outside the zone, near B2


@pytest.mark.asyncio
async def test_other_report_of_the_held_second_is_not_a_repeat_precise(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A different, precise report from the held report's second is published.

    Two crowd reports of one second are two reports: only the identity makes a
    repeat, so the precise in-zone fix is not swallowed as the held B2 again.
    """
    coord, _after = await _a_then(hass, freezer, _b2())
    assert _hold_store(coord)["dev"]["state"] == "held"
    precise = _foreign(C2_26, 19.7, T0 + 1149)

    after = _push(coord, freezer, T0 + 1232, precise)

    assert after["last_seen"] == T0 + 1149
    assert after["accuracy"] == pytest.approx(19.7)


@pytest.mark.asyncio
async def test_other_report_of_the_held_second_is_not_a_repeat_coarse(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A different coarse report from the held second confirms the exit.

    It is not swallowed as the held B2 again (only the identity makes a
    repeat), it is out of the zone, so it resolves the hold as confirmed: B3 is
    published as it came, B2 never, the hold is gone and counted once.
    """
    coord, _after = await _a_then(hass, freezer, _b2())
    b3 = _foreign(B3_26, 110.0, T0 + 1149)

    after = _push(coord, freezer, T0 + 1232, b3)

    published = (after["latitude"], after["longitude"])
    assert after["last_seen"] == T0 + 1149
    assert after["accuracy"] == pytest.approx(110.0)
    assert _distance_m(published, _place(*B3_26)) <= 0.01
    assert _hold_store(coord) == {}
    assert coord.stat_counts["outlier_holds"] == 1
    assert coord.stat_counts["outlier_hold_confirms"] == 1
    assert coord.stat_counts["outlier_hold_discards"] == 0


def test_carry_unconfirmed_last_seen() -> None:
    """The no-fusion note survives a new hold; nothing else is invented."""
    from custom_components.googlefindmy.coordinator import cache

    carry = cache._carry_unconfirmed_last_seen
    assert carry(None) is None
    assert carry({}) is None
    assert carry({"state": "unconfirmed", "last_seen": T0}) == T0
    assert carry({"state": "held", "last_seen": T0, "unconfirmed_last_seen": 7}) == 7
    assert carry({"state": "held", "last_seen": T0}) is None


def _intercept_case(coord: Any, raw: dict[str, Any], existing: dict[str, Any]) -> bool:
    from custom_components.googlefindmy.coordinator import cache

    new_data = dict(raw)
    new_data["_fusion_report_id"] = cache._fusion_report_identity(raw)
    return cache._outlier_hold_intercepts(coord, "dev", new_data, raw, existing)


@pytest.mark.parametrize(
    "case",
    [
        "control",
        "fused_already",
        "no_longitude",
        "carried_coordinates",
        "non_finite_accuracy",
        "estimated_predecessor",
        "stale_predecessor",
    ],
)
@pytest.mark.asyncio
async def test_exits_of_the_hold_check(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    case: str,
) -> None:
    """Each exit changes one feature of a B2 that is held otherwise.

    The control case holds, so every other case proves its own exit and not
    a later one that would refuse the hold anyway. Carried coordinates do not
    isolate their exit (distance 0 fails the criteria); they pin the outcome
    only. An infinite radius isolates its exit where ``async_in_zones`` exists
    (no zone contains the report); on older Home Assistant releases, where
    ``async_active_zone`` decides, every zone contains it and the case only
    pins the outcome.
    """
    from custom_components.googlefindmy.const import DEFAULT_STALE_THRESHOLD

    await _setup_zone(hass)
    coord = _coordinator(hass)
    existing = _push(coord, freezer, T0 + 172, _foreign(A_26, 13.53, T0))
    raw = _b2()
    wall = T0 + 1172
    if case == "fused_already":
        from custom_components.googlefindmy.coordinator import cache

        coord._fused_report_ids = {"dev": [cache._fusion_report_identity(raw)]}
    elif case == "no_longitude":
        raw["longitude"] = None
    elif case == "carried_coordinates":
        raw["latitude"] = existing["latitude"]
        raw["longitude"] = existing["longitude"]
    elif case == "non_finite_accuracy":
        raw["accuracy"] = math.inf
    elif case == "estimated_predecessor":
        existing["accuracy_estimated"] = True
    elif case == "stale_predecessor":
        wall = T0 + DEFAULT_STALE_THRESHOLD + 60
    freezer.move_to(datetime.fromtimestamp(wall, tz=UTC))

    held = _intercept_case(coord, raw, existing)

    assert held is (case == "control")
    assert bool(_hold_store(coord)) is (case == "control")


@pytest.mark.asyncio
async def test_error_in_the_hold_check_publishes_the_report(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Fail-open of the whole step: an error publishes B2, logs no coordinate."""
    from custom_components.googlefindmy.coordinator import cache

    def _boom(*_a: Any, **_k: Any) -> bool:
        raise RuntimeError("boom")

    monkeypatch.setattr(cache, "_outlier_hold_intercepts", _boom)
    caplog.set_level(logging.DEBUG, logger=cache.__name__)

    coord, after = await _a_then(hass, freezer, _b2())

    assert after["last_seen"] == T0 + 1149
    assert _hold_store(coord) == {}
    assert "Outlier hold skipped for dev: RuntimeError" in caplog.text
    lat, lon = _b2()["latitude"], _b2()["longitude"]
    for text in (str(lat)[:8], f"{lat:.4f}", f"{lon:.4f}", f"{lat:.3f}"):
        assert text not in caplog.text


def test_repeat_match_is_keyed_on_the_identity() -> None:
    """Identity decides; ``last_seen`` only when an identity is missing."""
    from custom_components.googlefindmy.coordinator import cache

    repeat = cache._is_repeat_of_held_report
    held = {"state": "held", "last_seen": T0, "row": {"_fusion_report_id": "a"}}
    stampless = {"state": "held", "last_seen": None, "row": {}}

    assert repeat(held, "a", T0 + 5) is True
    assert repeat(held, "b", T0) is False
    assert repeat(held, None, T0) is True
    assert repeat(held, None, T0 + 1) is False
    assert repeat(held, None, None) is False
    assert repeat(stampless, "a", None) is False
    assert repeat({**held, "state": "unconfirmed"}, "a", T0) is False
    assert repeat(None, "a", T0) is False
    ring = {**held, "held_ids": ("a", "b"), "row": {"_fusion_report_id": "c"}}
    assert [repeat(ring, i, None) for i in ("a", "b", "c", "d")] == [
        True,
        True,
        True,
        False,
    ]


@pytest.mark.asyncio
async def test_held_report_again_after_the_confirmation_is_never_published(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """B2, then B3 of the same second, then B2 again on the next poll.

    B3 confirms the exit and is published; the B2 delivered again afterwards is
    neither held a second time nor published: the row stays B3.
    """
    coord, _after = await _a_then(hass, freezer, _b2())
    b3 = _foreign(B3_26, 110.0, T0 + 1149)
    _push(coord, freezer, T0 + 1232, b3)

    after = _push(coord, freezer, T0 + 1292, _b2())

    published = (after["latitude"], after["longitude"])
    assert _distance_m(published, _place(*B3_26)) <= 0.01
    assert _distance_m(published, _place(*B2_26)) > 1.0
    assert _hold_store(coord) == {}
    assert coord.stat_counts["outlier_holds"] == 1
    assert coord.stat_counts["outlier_hold_confirms"] == 1


# --- Resolving a hold: confirm, discard, and only after the commit ---


def _resolution_counts(coord: Any) -> tuple[int, int, int]:
    counts = coord.stat_counts
    return (
        counts["outlier_holds"],
        counts["outlier_hold_confirms"],
        counts["outlier_hold_discards"],
    )


@pytest.mark.asyncio
async def test_incident_26_11_counts_one_hold_one_discard(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """C2 is back in the zone: B2 is discarded, counted once, the hold is gone."""
    coord, _rows = await _run_26_11(hass, freezer)

    assert _resolution_counts(coord) == (1, 0, 1)
    assert coord.stat_counts["outlier_hold_timeouts"] == 0
    assert _hold_store(coord) == {}


@pytest.mark.parametrize("accuracy", [30.0, 100.0])
@pytest.mark.asyncio
async def test_exit_confirmed_by_next_report_outside_zone(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    accuracy: float,
) -> None:
    """B3, 0.4 m beside B2 and out of the zone, confirms the exit.

    Accuracy stays below distance minus zone radius (about 126 m), so B3 is out
    of the zone by the Home Assistant rule; at 150 m it would be inside.
    """
    coord, _after = await _a_then(hass, freezer, _b2())
    b3_offset = (B2_26[0] + 0.4, B2_26[1])
    b3 = _foreign(b3_offset, accuracy, T0 + 1209)
    assert _active_zone(hass, b3) != ZONE_ID

    after = _push(coord, freezer, T0 + 1232, b3)

    published = (after["latitude"], after["longitude"])
    assert after["last_seen"] == T0 + 1209
    assert _distance_m(published, _place(*b3_offset)) <= 0.01
    assert _hold_store(coord) == {}
    assert _resolution_counts(coord) == (1, 1, 0)


@pytest.mark.asyncio
async def test_report_the_fusion_brings_back_into_the_zone_discards(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """The resolving report is judged by the row it publishes, not its raw one.

    A is at the zone edge, the held report stands where B2 stands relative
    to A on the 26th. The next report is raw out of the zone, but it overlaps
    A and fuses into a position inside: the tracker never left, so the held
    report was wrong and is discarded, not confirmed.
    """
    edge = (_diag(95.0), 13.53)
    held_offset = (
        edge[0][0] + B2_26[0] - A_26[0],
        edge[0][1] + B2_26[1] - A_26[1],
    )
    # Seconds after the edge fix (FUSION-INV-11); the long gap is below.
    coord, _before, after_held = await _edge_then(
        hass, freezer, edge, _foreign(held_offset, 116.0, T0 + 5)
    )
    assert after_held["last_seen"] == T0
    assert _hold_store(coord)["dev"]["state"] == "held"
    back = _foreign(_diag(200.0), 100.0, T0 + 10)
    assert _active_zone(hass, back) != ZONE_ID

    after = _push(coord, freezer, T0 + 2685, back)

    expected = _oracle_fuse(
        (_place(*edge[0]), edge[1]), (_place(*_diag(200.0)), 100.0), 10
    ).point
    assert after["last_seen"] == T0 + 10
    assert _distance_m((after["latitude"], after["longitude"]), expected) <= 0.01
    assert _active_zone(hass, after) == ZONE_ID
    assert _hold_store(coord) == {}
    assert _resolution_counts(coord) == (1, 0, 1)


@pytest.mark.asyncio
async def test_long_gap_back_report_out_of_zone_confirms(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """FUSION-INV-11: after a long gap the next report out of the zone confirms.

    The aged edge fix no longer pulls the report back in, so the published
    row stays out of the zone and the held report is confirmed.
    """
    edge = (_diag(95.0), 13.53)
    held_offset = (
        edge[0][0] + B2_26[0] - A_26[0],
        edge[0][1] + B2_26[1] - A_26[1],
    )
    coord, _before, after_held = await _edge_then(
        hass, freezer, edge, _foreign(held_offset, 116.0, T0 + 1149)
    )
    assert after_held["last_seen"] == T0
    assert _hold_store(coord)["dev"]["state"] == "held"
    back = _foreign(_diag(200.0), 100.0, T0 + 2300)

    after = _push(coord, freezer, T0 + 2685, back)

    expected = _oracle_fuse(
        (_place(*edge[0]), edge[1]), (_place(*_diag(200.0)), 100.0), 2300
    ).point
    assert after["last_seen"] == T0 + 2300
    assert _distance_m((after["latitude"], after["longitude"]), expected) <= 0.01
    assert _active_zone(hass, after) != ZONE_ID
    assert _hold_store(coord) == {}
    assert _resolution_counts(coord) == (1, 1, 0)


@pytest.mark.asyncio
async def test_resolving_report_is_judged_with_the_published_radius(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A fused row out of the zone confirms, though its raw radius reaches in.

    The geometry of the held overlap case; the next report overlaps the edge
    fix again and fuses to about 24.7 m beyond the radius at 20 m, which is
    out of the zone. With its own 81 m radius the same position would count
    as inside and discard the held report. The raw report alone confirms as
    well, so this binds the radius, not the position, of the judged row.
    """
    edge = (_diag(114.0), 20.0)
    # Seconds after the edge fix (FUSION-INV-11); the long gap is below.
    coord, _before, _after = await _edge_then(
        hass, freezer, edge, _foreign(_diag(213.0), 81.0, T0 + 1)
    )
    assert _hold_store(coord)["dev"]["state"] == "held"
    again = _foreign(_diag(213.5), 81.0, T0 + 2)
    fused = _oracle_fuse(
        (_place(*edge[0]), edge[1]), (_place(*_diag(213.5)), 81.0), 2
    ).point
    as_raw_radius = {"latitude": fused[0], "longitude": fused[1], "accuracy": 81.0}
    assert _active_zone(hass, as_raw_radius) == ZONE_ID

    after = _push(coord, freezer, T0 + 1232, again)

    assert after["last_seen"] == T0 + 2
    assert _distance_m((after["latitude"], after["longitude"]), fused) <= 0.01
    assert after["accuracy"] == pytest.approx(
        20.0 + 2 * cache_mod.FUSION_AGING_SPEED_MPS
    )
    assert _active_zone(hass, after) != ZONE_ID
    assert _hold_store(coord) == {}
    assert _resolution_counts(coord) == (1, 1, 0)


@pytest.mark.asyncio
async def test_long_gap_resolving_report_carries_its_own_radius(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """FUSION-INV-11: after a long gap the resolving row carries the report's radius.

    The aged edge fix is wider than the report, so the fusion keeps the 81 m
    of the report and stays near it, out of the zone: the hold is confirmed.
    """
    edge = (_diag(114.0), 20.0)
    coord, _before, _after = await _edge_then(
        hass, freezer, edge, _foreign(_diag(213.0), 81.0, T0 + 1149)
    )
    assert _hold_store(coord)["dev"]["state"] == "held"
    again = _foreign(_diag(213.5), 81.0, T0 + 1209)

    after = _push(coord, freezer, T0 + 1232, again)

    step = _oracle_fuse(
        (_place(*edge[0]), edge[1]), (_place(*_diag(213.5)), 81.0), 1209
    )
    assert after["last_seen"] == T0 + 1209
    assert _distance_m((after["latitude"], after["longitude"]), step.point) <= 0.01
    assert after["accuracy"] == pytest.approx(step.accuracy)
    assert _active_zone(hass, after) != ZONE_ID
    assert _hold_store(coord) == {}
    assert _resolution_counts(coord) == (1, 1, 0)


@pytest.mark.asyncio
async def test_confirming_report_is_not_held_itself(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """B3 at 100 m meets the hold rule against A on its own, yet is published.

    The control without a hold shows B3 alone would be held; with B2 held, B3
    resolves the hold and is never held itself.
    """
    b3_offset = (B2_26[0] + 0.4, B2_26[1])
    b3 = _foreign(b3_offset, 100.0, T0 + 1209)
    await _setup_zone(hass)
    control = _coordinator(hass)
    _push(control, freezer, T0 + 172, _foreign(A_26, 13.53, T0))
    control_after = _push(control, freezer, T0 + 1232, b3)
    assert control_after["last_seen"] == T0, "control: B3 alone is held"
    assert control.stat_counts["outlier_holds"] == 1

    coord, _after = await _a_then(hass, freezer, _b2(), zones=False)
    after = _push(coord, freezer, T0 + 1232, b3)

    assert after["last_seen"] == T0 + 1209
    assert _hold_store(coord) == {}
    assert _resolution_counts(coord) == (1, 1, 0)


@pytest.mark.asyncio
async def test_own_report_back_in_zone_discards(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """The device's own report in the zone discards the held B2."""
    coord, _after = await _a_then(hass, freezer, _b2())
    own = _foreign(C2_26, 19.7, T0 + 2300)
    own.update(is_own_report=True, is_network_report=False)

    after = _push(coord, freezer, T0 + 2310, own)

    assert after["last_seen"] == T0 + 2300
    assert _active_zone(hass, after) == ZONE_ID
    assert _hold_store(coord) == {}
    assert _resolution_counts(coord) == (1, 0, 1)


@pytest.mark.asyncio
async def test_resolution_waits_for_commit(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A resolving report the significance gate drops resolves nothing."""
    coord, _after = await _a_then(hass, freezer, _b2())
    held = _hold_store(coord)

    after = _push(coord, freezer, T0 + 2310, _foreign(C2_26, 63.35, T0 - 100))

    assert after["last_seen"] == T0
    assert _hold_store(coord) == held
    assert _resolution_counts(coord) == (1, 0, 0)


@pytest.mark.asyncio
async def test_other_device_report_leaves_hold_alone(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A report of a second device in the zone does not touch the first hold.

    The second device has a published row first, so its report reaches the
    hold lookup: a store not keyed per device would hand it the first device's
    hold, and the report back in the zone would discard it.
    """
    coord, _after = await _a_then(hass, freezer, _b2())
    held = _hold_store(coord)

    freezer.move_to(datetime.fromtimestamp(T0 + 2210, tz=UTC))
    coord.update_device_cache("dev2", _foreign(A_26, 13.53, T0 + 2200))
    freezer.move_to(datetime.fromtimestamp(T0 + 2310, tz=UTC))
    coord.update_device_cache("dev2", _foreign(C2_26, 19.7, T0 + 2300))

    assert coord._device_location_data["dev2"]["last_seen"] == T0 + 2300
    assert _hold_store(coord) == held
    assert "dev2" not in _hold_store(coord)
    assert _resolution_counts(coord) == (1, 0, 0)


@pytest.mark.asyncio
async def test_second_device_holds_its_own_outlier_while_the_first_holds(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """Each device has its own hold: a pending hold elsewhere changes nothing.

    While the first device holds B2, the second device delivers the same kind
    of outlier from its own published fix. A lookup that found the first
    device's entry would take the second report for a resolution or a repeat
    and publish or swallow it instead of holding it.
    """
    coord, _after = await _a_then(hass, freezer, _b2())
    first = _hold_store(coord)["dev"]

    freezer.move_to(datetime.fromtimestamp(T0 + 1300, tz=UTC))
    coord.update_device_cache("dev2", _foreign(A_26, 13.53, T0 + 1290))
    freezer.move_to(datetime.fromtimestamp(T0 + 1400, tz=UTC))
    coord.update_device_cache("dev2", _foreign(B2_26, 116.0, T0 + 1390))

    assert coord._device_location_data["dev2"]["last_seen"] == T0 + 1290
    assert coord.get_outlier_hold_state("dev2") == "held"
    assert _hold_store(coord)["dev"] == first
    assert _resolution_counts(coord) == (2, 0, 0)


@pytest.mark.asyncio
async def test_zone_error_on_resolving_report_confirms(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No zone verdict for the resolving report confirms: only Z discards."""
    from custom_components.googlefindmy.coordinator import cache as cache_module

    def _boom(*_args: Any, **_kwargs: Any) -> Any:
        raise RuntimeError("zone lookup failed")

    coord, _after = await _a_then(hass, freezer, _b2())
    monkeypatch.setattr(cache_module, "ha_zone", SimpleNamespace(async_in_zones=_boom))

    after = _push(coord, freezer, T0 + 2310, _foreign(C2_26, 19.7, T0 + 2300))

    assert after["last_seen"] == T0 + 2300
    assert _hold_store(coord) == {}
    assert _resolution_counts(coord) == (1, 1, 0)


@pytest.mark.asyncio
async def test_metadata_only_push_resolves_nothing(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A push without coordinates of its own is no further report."""
    coord, _after = await _a_then(hass, freezer, _b2())
    held = _hold_store(coord)

    _push(
        coord,
        freezer,
        T0 + 1300,
        {"last_seen": T0 + 1290, "is_own_report": False, "status": "AGGREGATED"},
    )

    assert _hold_store(coord) == held
    assert _resolution_counts(coord) == (1, 0, 0)


@pytest.mark.asyncio
async def test_preserved_coordinates_resolve_nothing(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A poll that carries the published coordinates of A on is no further report.

    It carries the marker ``carry_reused_accuracy`` sets on every copied position.
    A's position is in the zone, so a resolution would discard B2: the hold
    staying ``held`` shows the report never reached the resolution.
    """
    coord, _after = await _a_then(hass, freezer, _b2())
    held = _hold_store(coord)

    copied = {**_foreign(A_26, 13.53, T0 + 1290), POSITION_REUSED_KEY: True}
    _push(coord, freezer, T0 + 1300, copied)

    assert _hold_store(coord) == held
    assert _resolution_counts(coord) == (1, 0, 0)


# --- Timeout in the tick, unconfirmed, no fusion with the unconfirmed ---

HELD_AT = T0 + 1172  # wall clock at which _a_then holds B2
TIMEOUT_S = 1800.0


def _tick(coord: Any, freezer: FrozenDateTimeFactory, wall: float) -> None:
    """Run the release step of the coordinator tick at wall-clock ``wall``."""
    freezer.move_to(datetime.fromtimestamp(wall, tz=UTC))
    coord._release_due_outlier_holds()


def _timeout_counts(coord: Any) -> tuple[int, int, int, int]:
    counts = coord.stat_counts
    return (
        counts["outlier_holds"],
        counts["outlier_hold_confirms"],
        counts["outlier_hold_discards"],
        counts["outlier_hold_timeouts"],
    )


def _position(row: dict[str, Any]) -> tuple[float, float]:
    return row["latitude"], row["longitude"]


@pytest.mark.parametrize(
    ("delta", "released"), [(1799, False), (1800, True), (1801, True)]
)
@pytest.mark.asyncio
async def test_hold_expires_at_first_tick_after_timeout(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    delta: int,
    released: bool,
) -> None:
    """With one held device, the first tick at or after 1,800 s publishes B2.

    One held device on purpose: the release empties the store before the
    commit, and the commit must still write the unconfirmed entry.
    """
    coord, _after = await _a_then(hass, freezer, _b2())
    assert set(_hold_store(coord)) == {"dev"}

    _tick(coord, freezer, HELD_AT + delta)

    row = coord._device_location_data["dev"]
    if released:
        assert row["last_seen"] == T0 + 1149
        assert not [key for key in row if key.startswith("_")]  # markers popped
        assert _distance_m(_position(row), _place(*B2_26)) <= 0.01
        assert _hold_store(coord) == {
            "dev": {"state": "unconfirmed", "last_seen": T0 + 1149}
        }
        assert _timeout_counts(coord) == (1, 0, 0, 1)
    else:
        assert row["last_seen"] == T0
        assert coord.get_outlier_hold_state("dev") == "held"
        assert _timeout_counts(coord) == (1, 0, 0, 0)


@pytest.mark.asyncio
async def test_expired_report_keeps_last_seen_and_skips_gates_and_fusion(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """The release is published as it arrived: no fusion, no second gate pass.

    Constructed state: the hold entry is written directly with B2 at 250 m,
    which the accuracy gate (#216) would reject on arrival. Released, it is
    published with its own position and ``last_seen`` and counts no gate drop.
    It was never tallied on arrival here, so the release must not tally it
    either: the accuracy distribution counts a report once, when it arrives.
    """
    await _setup_zone(hass)
    coord = _coordinator(hass)
    _push(coord, freezer, T0 + 172, _foreign(A_26, 13.53, T0))
    coarse = _foreign(B2_26, 250.0, T0 + 1149)
    coord._device_outlier_hold = {
        "dev": {
            "state": "held",
            "row": dict(coarse),
            "zone": ZONE_ID,
            "held_at": HELD_AT,
            "last_seen": T0 + 1149,
            "held_ids": (),
            "unconfirmed_last_seen": None,
        }
    }

    tallied = sum(coord.stat_counts[name] for name in ACCURACY_BUCKET_STATS.values())

    _tick(coord, freezer, HELD_AT + TIMEOUT_S)

    row = coord._device_location_data["dev"]
    assert row["last_seen"] == T0 + 1149
    assert row["accuracy"] == 250.0
    assert (
        sum(coord.stat_counts[name] for name in ACCURACY_BUCKET_STATS.values())
        == tallied
    )
    assert _distance_m(_position(row), _place(*B2_26)) <= 0.01
    assert row.get("status") != "Fused (Weighted)"
    assert coord.stat_counts["accuracy_gate_rejects"] == 0
    assert coord.stat_counts["speed_gate_rejects"] == 0
    assert coord.stat_counts["outlier_hold_timeouts"] == 1


@pytest.mark.asyncio
async def test_report_after_unconfirmed_is_not_fused(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """C2 overlaps the released B2 but is published raw, not fused with it."""
    coord, _after = await _a_then(hass, freezer, _b2())
    _tick(coord, freezer, HELD_AT + TIMEOUT_S)

    after = _push(
        coord, freezer, HELD_AT + TIMEOUT_S + 15, _foreign(C2_26, 63.35, T0 + 2300)
    )

    assert _distance_m(_position(after), _place(*C2_26)) <= 0.01
    assert _distance_m(_position(after), FUSED_B2_C2) > 1.0
    assert coord.get_outlier_hold_state("dev") == "none"


@pytest.mark.asyncio
async def test_unconfirmed_ends_with_next_published_report(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """``held`` -> ``unconfirmed`` -> ``none``; repeats and pushes without
    coordinates end nothing, and the no-fusion note follows the newer row."""
    coord = _coordinator(hass)
    assert coord.get_outlier_hold_state("dev") == "none"
    coord, _after = await _a_then(hass, freezer, _b2())
    assert coord.get_outlier_hold_state("dev") == "held"
    release = HELD_AT + TIMEOUT_S
    _tick(coord, freezer, release)
    assert coord.get_outlier_hold_state("dev") == "unconfirmed"

    _push(coord, freezer, release + 5, _b2())  # B2 delivered again
    assert coord.get_outlier_hold_state("dev") == "unconfirmed"
    carried = _foreign(B2_26, 116.0, T0 + 2100)  # B2's coordinates carried on
    _push(coord, freezer, release + 7, carried)
    assert coord.get_outlier_hold_state("dev") == "unconfirmed"
    meta = {"last_seen": T0 + 2200, "is_own_report": False, "status": "AGGREGATED"}
    after_meta = _push(coord, freezer, release + 10, meta)
    assert after_meta["last_seen"] == T0 + 2200
    assert coord.get_outlier_hold_state("dev") == "unconfirmed"
    assert _hold_store(coord)["dev"]["last_seen"] == T0 + 2200

    after = _push(coord, freezer, release + 15, _foreign(C2_26, 63.35, T0 + 2300))

    assert coord.get_outlier_hold_state("dev") == "none"
    assert _distance_m(_position(after), _place(*C2_26)) <= 0.01


@pytest.mark.asyncio
async def test_report_with_the_unconfirmed_stamp_does_not_end_the_state(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """Own, moved coordinates alone end nothing: ``last_seen`` must differ too.

    C2 arrives with B2's ``last_seen``. The merge publishes its position, but
    nothing tells the two reports apart in time, so the row stays unconfirmed
    and the next report is not fused with it.
    """
    coord, _after = await _a_then(hass, freezer, _b2())
    release = HELD_AT + TIMEOUT_S
    _tick(coord, freezer, release)

    after = _push(coord, freezer, release + 15, _foreign(C2_26, 63.35, T0 + 1149))

    assert after["last_seen"] == T0 + 1149
    assert _distance_m(_position(after), _place(*C2_26)) <= 0.01
    assert coord.get_outlier_hold_state("dev") == "unconfirmed"
    assert _hold_store(coord) == {
        "dev": {"state": "unconfirmed", "last_seen": T0 + 1149}
    }


@pytest.mark.asyncio
async def test_stale_threshold_below_timeout_applies_to_released_report(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """With a stale threshold of 600 s, the released row is already stale."""
    from custom_components.googlefindmy.coordinator.helpers.geo import (
        classify_location_status,
        location_age_seconds,
        resolve_stale_threshold,
    )

    await _setup_zone(hass)
    coord = _coordinator(hass)
    coord.config_entry = make_config_entry(options={"stale_threshold": 600})
    assert resolve_stale_threshold(coord) == 600
    _push(coord, freezer, T0 + 1010, _foreign(A_26, 13.53, T0 + 1000))
    _push(coord, freezer, HELD_AT, _b2())
    assert coord.get_outlier_hold_state("dev") == "held"

    _tick(coord, freezer, HELD_AT + TIMEOUT_S)

    row = coord._device_location_data["dev"]
    assert row["last_seen"] == T0 + 1149
    age = location_age_seconds(row, HELD_AT + TIMEOUT_S)
    assert classify_location_status(age, resolve_stale_threshold(coord)) == "stale"


def test_tick_releases_before_snapshot() -> None:
    """The release is the first step of the tick, before the snapshot."""
    from custom_components.googlefindmy.coordinator.polling import PollingOperations

    source = inspect.getsource(PollingOperations._async_update_data)
    call = "self._release_due_outlier_holds()"
    assert source.count(call) == 1
    assert source.index(call) < source.index(
        "_async_build_device_snapshot_with_fallbacks"
    )
    assert source.index(call) < source.index("# Check for fatal FCM errors")


@pytest.mark.asyncio
async def test_release_failure_does_not_break_the_tick(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """An error in the release is swallowed and counted as a discard."""
    coord, _after = await _a_then(hass, freezer, _b2())

    def _boom(*_a: Any, **_k: Any) -> None:
        raise RuntimeError("release failed")

    coord.update_device_cache = _boom

    _tick(coord, freezer, HELD_AT + TIMEOUT_S)

    assert _hold_store(coord) == {}
    assert _timeout_counts(coord) == (1, 0, 1, 0)


@pytest.mark.asyncio
async def test_release_runs_when_device_list_fails(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """The tick fails after the release step: the hold is released anyway.

    The failure sits in the first statement after the release call (reading the
    config entry's runtime data), standing in for the device list fetch.
    """
    from custom_components.googlefindmy.coordinator import polling

    # The class polling.py bound at import time (the suite stubs Home Assistant).
    UpdateFailed = polling.UpdateFailed
    coord, _after = await _a_then(hass, freezer, _b2())

    class _FailingEntry:
        @property
        def runtime_data(self) -> Any:
            raise UpdateFailed("device list unavailable")

    coord.config_entry = _FailingEntry()
    coord._set_api_status = lambda *_a, **_k: None
    coord._short_error_message = str
    freezer.move_to(datetime.fromtimestamp(HELD_AT + TIMEOUT_S, tz=UTC))

    with pytest.raises(UpdateFailed):
        await coord._async_update_data()

    assert coord.get_outlier_hold_state("dev") == "unconfirmed"
    assert coord._device_location_data["dev"]["last_seen"] == T0 + 1149


@pytest.mark.asyncio
async def test_release_rejected_by_significance_counts_discard(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A newer row published meanwhile supersedes the release: one discard.

    The newer row comes from a poll that carries A's coordinates on, which
    resolves nothing (see ``test_preserved_coordinates_resolve_nothing``). The
    release is decided before the update is called at all.
    """
    coord, _after = await _a_then(hass, freezer, _b2())
    copied = {**_foreign(A_26, 13.53, T0 + 1290), POSITION_REUSED_KEY: True}
    _push(coord, freezer, T0 + 1300, copied)
    assert coord.get_outlier_hold_state("dev") == "held"
    calls: list[str] = []
    real_update = coord.update_device_cache

    def _spy(device_id: str, row: dict[str, Any], **kwargs: Any) -> None:
        calls.append(device_id)
        real_update(device_id, row, **kwargs)

    coord.update_device_cache = _spy

    _tick(coord, freezer, HELD_AT + TIMEOUT_S)

    assert calls == []
    assert coord._device_location_data["dev"]["last_seen"] == T0 + 1290
    assert _hold_store(coord) == {}
    holds, confirms, discards, timeouts = _timeout_counts(coord)
    assert (discards, timeouts) == (1, 0)
    assert holds == confirms + discards + timeouts


@pytest.mark.asyncio
async def test_release_dropped_after_the_call_counts_discard(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A release the update drops without a settle is measured and counted.

    Constructed state: the published row carries a stamp slightly in the
    future. The pre-check skips such a row as authority, the significance gate
    does not; the release is dropped there, and only the measurement after the
    call sees it (decision (f)).
    """
    await _setup_zone(hass)
    coord = _coordinator(hass)
    release = HELD_AT + TIMEOUT_S
    _push(coord, freezer, release - 5, _foreign(A_26, 13.53, release + 60))
    coord._device_outlier_hold = {
        "dev": {
            "state": "held",
            "row": _b2(),
            "zone": ZONE_ID,
            "held_at": HELD_AT,
            "last_seen": T0 + 1149,
            "held_ids": (),
            "unconfirmed_last_seen": None,
        }
    }
    coord.stat_counts["outlier_holds"] += 1  # the constructed hold

    _tick(coord, freezer, release)

    assert coord._device_location_data["dev"]["last_seen"] == release + 60
    assert _hold_store(coord) == {}
    assert _timeout_counts(coord) == (1, 0, 1, 0)


def test_release_kept_out_by_the_merge_is_no_timeout() -> None:
    """A commit that kept the previous position publishes nothing unconfirmed."""
    from custom_components.googlefindmy.coordinator.cache import _settle_outlier_hold

    counts: Counter[str] = Counter()
    coord = SimpleNamespace(
        _device_outlier_hold={},
        increment_stat=lambda name: counts.update([name]),
    )
    kept = {"latitude": 45.0, "longitude": -30.0, "last_seen": T0}

    _settle_outlier_hold(
        coord,
        "dev",
        kept,
        own_point=(45.001, -30.001),
        previous_point=(45.0, -30.0),
        resolution=None,
        released=True,
    )

    assert coord._device_outlier_hold == {}
    assert counts["outlier_hold_timeouts"] == 0


@pytest.mark.asyncio
async def test_new_hold_over_unconfirmed_keeps_the_fusion_lock(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """``unconfirmed``, a new hold, then a follow-up: never fused with the row.

    Constructed state: A is marked unconfirmed directly (as if its own hold had
    timed out). B2 is held over it and carries the note on; C2 overlaps A and
    resolves the hold, but is published raw instead of fused with A.
    """
    await _setup_zone(hass)
    coord = _coordinator(hass)
    _push(coord, freezer, T0 + 172, _foreign(A_26, 13.53, T0))
    coord._device_outlier_hold = {"dev": {"state": "unconfirmed", "last_seen": T0}}
    _push(coord, freezer, HELD_AT, _b2())
    assert coord.get_outlier_hold_state("dev") == "held"
    assert _hold_store(coord)["dev"]["unconfirmed_last_seen"] == T0

    after = _push(coord, freezer, T0 + 2685, _foreign(C2_26, 63.35, T0 + 2300))

    assert _distance_m(_position(after), _place(*C2_26)) <= 0.01
    assert _distance_m(_position(after), FUSED_A_C2) > 1.0


@pytest.mark.asyncio
async def test_superseded_release_keeps_the_unconfirmed_note(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A discarded release over an unconfirmed row leaves that row unconfirmed.

    Constructed state as in ``test_new_hold_over_unconfirmed_keeps_the_fusion_lock``.
    A poll carries A's coordinates on with a newer stamp: the note follows the
    row, and the release of B2 is superseded. The row is still A, nobody
    confirmed it, so it stays unconfirmed and C2 is not fused with it.
    """
    await _setup_zone(hass)
    coord = _coordinator(hass)
    _push(coord, freezer, T0 + 172, _foreign(A_26, 13.53, T0))
    coord._device_outlier_hold = {"dev": {"state": "unconfirmed", "last_seen": T0}}
    _push(coord, freezer, HELD_AT, _b2())
    copied = {**_foreign(A_26, 13.53, T0 + 1290), POSITION_REUSED_KEY: True}
    _push(coord, freezer, T0 + 1300, copied)
    assert _hold_store(coord)["dev"]["unconfirmed_last_seen"] == T0 + 1290

    _tick(coord, freezer, HELD_AT + TIMEOUT_S)

    assert _hold_store(coord) == {
        "dev": {"state": "unconfirmed", "last_seen": T0 + 1290}
    }
    after = _push(
        coord, freezer, HELD_AT + TIMEOUT_S + 15, _foreign(C2_26, 63.35, T0 + 2300)
    )
    assert _distance_m(_position(after), _place(*C2_26)) <= 0.01


# --- Shared devices: the unconfirmed note follows the propagation ---

SHARED_KEY = "ab" * 32  # 32 bytes, so ``_register_identity_key`` accepts it


def _shared(row: dict[str, Any]) -> dict[str, Any]:
    return {**row, "identity_key": SHARED_KEY}


async def _shared_a_then_released(
    hass: HomeAssistant, freezer: FrozenDateTimeFactory
) -> Any:
    """A on ``dev`` reaches ``sib`` too; B2 is held on ``dev`` and times out."""
    await _setup_zone(hass)
    coord = _coordinator(hass)
    coord._identity_key_to_devices = {bytes.fromhex(SHARED_KEY): {"dev", "sib"}}
    _push(coord, freezer, T0 + 172, _shared(_foreign(A_26, 13.53, T0)))
    assert coord._device_location_data["sib"]["last_seen"] == T0
    _push(coord, freezer, T0 + 1172, _shared(_b2()))
    assert coord.get_outlier_hold_state("dev") == "held"
    _tick(coord, freezer, HELD_AT + TIMEOUT_S)
    return coord


@pytest.mark.asyncio
async def test_released_report_reaches_a_sibling_unconfirmed(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """The sibling adopts the released B2 unconfirmed; its C2 is not fused with it."""
    coord = await _shared_a_then_released(hass, freezer)

    sib = coord._device_location_data["sib"]
    assert sib["last_seen"] == T0 + 1149
    assert _distance_m(_position(sib), _place(*B2_26)) <= 0.01
    assert _hold_store(coord)["sib"] == {"state": "unconfirmed", "last_seen": T0 + 1149}
    assert coord.stat_counts["outlier_hold_timeouts"] == 1  # counted once, on dev

    freezer.move_to(datetime.fromtimestamp(HELD_AT + TIMEOUT_S + 15, tz=UTC))
    coord.update_device_cache("sib", _foreign(C2_26, 63.35, T0 + 2300))

    after = coord._device_location_data["sib"]
    assert _distance_m(_position(after), _place(*C2_26)) <= 0.01
    assert _distance_m(_position(after), FUSED_B2_C2) > 1.0
    assert coord.get_outlier_hold_state("sib") == "none"


@pytest.mark.asyncio
async def test_sibling_note_follows_and_ends_with_the_source(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A push without coordinates moves the sibling's note; C2 on dev ends it."""
    coord = await _shared_a_then_released(hass, freezer)
    release = HELD_AT + TIMEOUT_S

    meta = {"last_seen": T0 + 2200, "is_own_report": False, "status": "AGGREGATED"}
    _push(coord, freezer, release + 10, _shared(meta))
    assert coord._device_location_data["sib"]["last_seen"] == T0 + 2200
    assert _hold_store(coord)["sib"] == {"state": "unconfirmed", "last_seen": T0 + 2200}

    _push(coord, freezer, release + 15, _shared(_foreign(C2_26, 63.35, T0 + 2300)))

    assert coord.get_outlier_hold_state("dev") == "none"
    sib = coord._device_location_data["sib"]
    assert _distance_m(_position(sib), _place(*C2_26)) <= 0.01
    assert coord.get_outlier_hold_state("sib") == "none"


def test_mirror_on_a_sibling_hold_and_without_a_stamp() -> None:
    """A sibling's own hold stays: it carries, moves or loses the note; no stamp, no change."""
    from custom_components.googlefindmy.coordinator.cache import (
        _mirror_unconfirmed_note,
    )

    held = {"state": "held", "held_at": 1.0, "row": {}}
    old_note = {"state": "unconfirmed", "last_seen": T0 - 60}
    coord = SimpleNamespace(
        _device_outlier_hold={
            "dev": {"state": "unconfirmed", "last_seen": T0},
            "sib": dict(old_note),
        }
    )
    # No ``last_seen``: the sibling's note is left as it is, not ended.
    _mirror_unconfirmed_note(coord, "dev", "sib", {"latitude": 1.0, "longitude": 2.0})
    assert coord._device_outlier_hold["sib"] == old_note

    coord._device_outlier_hold["sib"] = {**held, "unconfirmed_last_seen": T0 - 60}
    _mirror_unconfirmed_note(coord, "dev", "sib", {"last_seen": T0})
    assert coord._device_outlier_hold["sib"] == {**held, "unconfirmed_last_seen": T0}

    # A confirmed row replaces the one the note named: the note goes, the hold stays.
    _mirror_unconfirmed_note(coord, "dev", "sib", {"last_seen": T0 + 30})
    assert coord._device_outlier_hold["sib"] == held


def test_mirror_of_a_confirmed_row_to_a_device_without_entry() -> None:
    """A confirmed row reaching a device with no entry leaves the store as it is."""
    from custom_components.googlefindmy.coordinator.cache import (
        _mirror_unconfirmed_note,
    )

    note = {"state": "unconfirmed", "last_seen": T0}
    coord = SimpleNamespace(_device_outlier_hold={"dev": dict(note)})
    _mirror_unconfirmed_note(coord, "dev", "sib", {"last_seen": T0 + 30})
    assert coord._device_outlier_hold == {"dev": note}


def test_resolution_without_a_radius_confirms_without_zone_check(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No readable accuracy: no zone check, and no verdict confirms the exit."""
    from custom_components.googlefindmy.coordinator import cache as cache_mod

    calls: list[tuple[Any, ...]] = []

    def _record(*args: Any) -> str:
        calls.append(args)
        return ZONE_ID

    monkeypatch.setattr(cache_mod, "_zone_verdict", _record)
    entry = {"state": "held", "zone": ZONE_ID}
    for accuracy in (None, "not a number"):
        assert (
            cache_mod._resolution_of(None, "dev", entry, _place(*A_26), accuracy)
            == "confirmed"
        )
    assert calls == []
    # Positive control: with a radius the same call asks the zone and discards.
    assert cache_mod._resolution_of(None, "dev", entry, _place(*A_26), 13.5) == (
        "discarded"
    )
    assert len(calls) == 1


def test_release_creates_the_store_when_the_coordinator_has_none() -> None:
    """A released report is marked unconfirmed even without a store attribute."""
    from custom_components.googlefindmy.coordinator.cache import _settle_outlier_hold

    counts: Counter[str] = Counter()
    coord = SimpleNamespace(
        increment_stat=lambda name, *_a, **_k: counts.update([name])
    )
    point = _place(*B2_26)
    committed = {"latitude": point[0], "longitude": point[1], "last_seen": T0}
    _settle_outlier_hold(
        coord,
        "dev",
        committed,
        own_point=point,
        previous_point=None,
        resolution=None,
        released=True,
    )
    assert coord._device_outlier_hold == {
        "dev": {"state": "unconfirmed", "last_seen": T0}
    }
    assert counts == Counter({"outlier_hold_timeouts": 1})


def test_release_step_skips_an_unconfirmed_entry() -> None:
    """The tick releases held reports only; an unconfirmed note is left alone."""
    coord = _coordinator(None)  # type: ignore[arg-type]
    note = {"state": "unconfirmed", "last_seen": T0}
    coord._device_outlier_hold = {"dev": dict(note)}
    # No ``held_at``: reading it would raise, so the skip is what keeps the tick.
    coord._release_due_outlier_holds()
    assert coord._device_outlier_hold == {"dev": note}
    assert coord.stat_counts == Counter()


# --- Lifecycle: prime, purge, restart, writer inventory ---


def _purgeable(coord: Any) -> Any:
    """Give the slim test coordinator the stores ``purge_device`` touches."""
    coord._device_last_good_location = {}
    coord._device_interval_history = {}
    coord._device_caps = {}
    coord._locate_inflight = set()
    coord._locate_cooldown_until = {}
    coord._sound_request_uuids = {}
    coord._sound_request_timestamps = {}
    coord._device_poll_cooldown_until = {}
    coord._present_device_ids = set()
    coord._present_last_seen = {}
    coord.data = []
    coord._ensure_device_name_cache = lambda: {}
    coord._refresh_subentry_index = lambda *_a, **_k: None
    coord._store_subentry_snapshots = lambda *_a, **_k: None
    coord.async_set_updated_data = lambda *_a, **_k: None

    async def _no_save() -> None:
        # The purge drops the device's tally claim and schedules a stats write.
        return None

    coord._async_save_stats = _no_save
    return coord


@pytest.mark.asyncio
async def test_prime_drops_hold_without_publishing(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """A primed row ends the hold; B2 is never published and nothing is counted."""
    coord, _after = await _a_then(hass, freezer, _b2())
    assert coord.get_outlier_hold_state("dev") == "held"
    lat, lon = _place(*A_26)

    coord.prime_device_location_cache(
        "dev", {"latitude": lat, "longitude": lon, "accuracy": 13.53, "last_seen": T0}
    )

    assert _hold_store(coord) == {}
    assert coord.get_outlier_hold_state("dev") == "none"
    row = coord._device_location_data["dev"]
    assert _distance_m(_position(row), _place(*B2_26)) > 100.0
    assert row["last_seen"] == T0
    assert _timeout_counts(coord) == (1, 0, 0, 0)
    _tick(coord, freezer, HELD_AT + TIMEOUT_S)
    assert coord._device_location_data["dev"]["last_seen"] == T0


@pytest.mark.asyncio
async def test_purge_drops_hold_without_publishing(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """Purging the device ends the hold; B2 is never published and nothing is counted."""
    coord, _after = await _a_then(hass, freezer, _b2())
    _purgeable(coord)
    assert coord.get_outlier_hold_state("dev") == "held"

    coord.purge_device("dev")

    assert _hold_store(coord) == {}
    assert coord.get_outlier_hold_state("dev") == "none"
    assert "dev" not in coord._device_location_data
    assert _timeout_counts(coord) == (1, 0, 0, 0)
    _tick(coord, freezer, HELD_AT + TIMEOUT_S)
    assert "dev" not in coord._device_location_data


def test_restart_starts_without_hold() -> None:
    """The hold store is created empty and never persisted."""
    init_source = inspect.getsource(GoogleFindMyCoordinator.__init__)
    assert "self._device_outlier_hold: dict[str, dict[str, Any]] = {}" in init_source
    save_source = inspect.getsource(GoogleFindMyCoordinator._async_save_stats)
    assert "_device_outlier_hold" not in save_source
    assert "outlier_hold" not in save_source


# File and function of every line that names the hold store. A new line
# elsewhere, or a listed function that no longer names it, turns this red.
# Not seen: a writer that reaches the store under another name (a parameter
# or local alias, ``getattr``/``setattr`` with a built string, ``vars()``);
# today every alias goes to a reading helper only.
_HOLD_STORE_INVENTORY = {
    ("coordinator/main.py", "__init__"),
    ("coordinator/main.py", "_forget_device_positions"),
    ("coordinator/cache.py", "_is_unconfirmed_row"),
    ("coordinator/cache.py", "_settle_outlier_hold"),
    ("coordinator/cache.py", "_mirror_unconfirmed_note"),
    ("coordinator/cache.py", "_outlier_hold_intercepts"),
    ("coordinator/cache.py", "_release_due_outlier_holds"),
    ("coordinator/cache.py", "get_outlier_hold_state"),
    ("coordinator/cache.py", "prime_device_location_cache"),
}


def test_every_line_naming_the_hold_store_is_known() -> None:
    """Every line naming ``_device_outlier_hold`` sits in a function of the inventory.

    The one exception is the bare type declaration on ``_MixinBase``: an
    annotation without a value writes nothing.
    """
    import ast

    package = Path(__file__).resolve().parents[1] / "custom_components" / "googlefindmy"
    found: set[tuple[str, str]] = set()
    declared: set[tuple[str, str]] = set()
    outside: list[str] = []
    for path in sorted(package.rglob("*.py")):
        text = path.read_text(encoding="utf-8")
        if "_device_outlier_hold" not in text:
            continue
        tree = ast.parse(text)
        spans = [
            (node.lineno, node.end_lineno or node.lineno, node.name)
            for node in ast.walk(tree)
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
        ]
        bare = {
            (item.lineno, node.name)
            for node in ast.walk(tree)
            if isinstance(node, ast.ClassDef)
            for item in node.body
            if isinstance(item, ast.AnnAssign)
            and item.value is None
            and isinstance(item.target, ast.Name)
            and item.target.id == "_device_outlier_hold"
        }
        rel = path.relative_to(package).as_posix()
        for number, line in enumerate(text.splitlines(), start=1):
            if "_device_outlier_hold" not in line:
                continue
            declared_here = {name for line_no, name in bare if line_no == number}
            if declared_here:
                declared.update((rel, name) for name in declared_here)
                continue
            enclosing = [s for s in spans if s[0] <= number <= s[1]]
            if not enclosing:
                outside.append(f"{rel}:{number}")
                continue
            innermost = max(enclosing, key=lambda s: s[0])
            found.add((rel, innermost[2]))

    assert outside == []
    assert found == _HOLD_STORE_INVENTORY
    assert declared == {("coordinator/_mixin_typing.py", "_MixinBase")}


# --- Option outlier_hold_enabled ---


@pytest.mark.asyncio
async def test_option_off_restores_base_behaviour(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """Switched off, B2 is published and C2 fuses with it, as before the hold."""
    await _setup_zone(hass)
    coord = _coordinator(hass)
    coord.config_entry = make_config_entry(
        entry_id="hold-off", data={}, options={"outlier_hold_enabled": False}
    )
    a = _foreign(A_26, 13.53, T0)
    b2 = _foreign(B2_26, 116.0, T0 + 1149)
    c2 = _foreign(C2_26, 63.35, T0 + 2300)
    _push(coord, freezer, T0 + 172, a)
    after_b2 = _push(coord, freezer, T0 + 1172, b2)
    after_c2 = _push(coord, freezer, T0 + 2685, c2)

    assert after_b2["last_seen"] == T0 + 1149, "B2 was held although the option is off"
    assert (
        _distance_m((after_b2["latitude"], after_b2["longitude"]), _place(*B2_26))
        <= 0.01
    )
    published = (after_c2["latitude"], after_c2["longitude"])
    with_b2 = _oracle_fuse((_place(*B2_26), 116.0), (_place(*C2_26), 63.35), 1151).point
    assert _distance_m(published, with_b2) <= 0.01, (
        f"published {published} is {_distance_m(published, with_b2):.2f} m "
        "from the B2+C2 fusion"
    )
    assert _hold_store(coord) == {}
    assert coord.stat_counts["outlier_holds"] == 0


@pytest.mark.asyncio
async def test_option_off_restores_base_behaviour_close_in_time(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """FUSION-INV-11: switched off, C2 seconds after B2 fuses with B2, not with A."""
    await _setup_zone(hass)
    coord = _coordinator(hass)
    coord.config_entry = make_config_entry(
        entry_id="hold-off", data={}, options={"outlier_hold_enabled": False}
    )
    _push(coord, freezer, T0 + 172, _foreign(A_26, 13.53, T0))
    after_b2 = _push(coord, freezer, T0 + 1172, _foreign(B2_26, 116.0, T0 + 1149))
    assert after_b2["last_seen"] == T0 + 1149, "B2 was held although the option is off"
    after_c2 = _push(coord, freezer, T0 + 1182, _foreign(C2_26, 63.35, T0 + 1159))

    published = (after_c2["latitude"], after_c2["longitude"])
    with_b2 = _oracle_fuse((_place(*B2_26), 116.0), (_place(*C2_26), 63.35), 10).point
    with_a = _oracle_fuse((_place(*A_26), 13.53), (_place(*C2_26), 63.35), 1159).point
    assert _distance_m(with_a, with_b2) >= 1.0  # the two fusions are apart
    assert _distance_m(published, with_b2) <= 0.01
    assert _hold_store(coord) == {}
    assert coord.stat_counts["outlier_holds"] == 0


@pytest.mark.parametrize(
    ("entry", "expected"),
    [
        (None, True),
        (SimpleNamespace(options=None), True),
        (make_config_entry(entry_id="e", data={}, options={}), True),
        (
            make_config_entry(
                entry_id="e", data={}, options={"outlier_hold_enabled": False}
            ),
            False,
        ),
        (
            make_config_entry(
                entry_id="e", data={}, options={"outlier_hold_enabled": True}
            ),
            True,
        ),
        # The core hands options out read-only; the factory makes a dict.
        (
            SimpleNamespace(options=MappingProxyType({"outlier_hold_enabled": False})),
            False,
        ),
    ],
    ids=["no-entry", "no-options", "key-missing", "off", "on", "read-only-off"],
)
def test_outlier_hold_switch_reads_the_options_live(entry: Any, expected: bool) -> None:
    """The switch defaults to on and follows ``entry.options``."""
    from custom_components.googlefindmy.coordinator.cache import _outlier_hold_enabled

    coord = SimpleNamespace(config_entry=entry)
    assert _outlier_hold_enabled(coord) is expected


@pytest.mark.asyncio
async def test_settings_change_schedules_reload_and_new_coordinator_has_no_hold(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Turning the option off in the real settings step reloads the entry.

    The reload builds a new coordinator, and a new coordinator starts without
    any hold: a held report is dropped, not published.
    """
    import asyncio
    from unittest.mock import AsyncMock

    from custom_components.googlefindmy.const import TRACKER_SUBENTRY_KEY
    from custom_components.googlefindmy.coordinator.cache import _outlier_hold_enabled
    from tests.test_options_flow_subentries import _build_flow, _EntryStub

    entry = _EntryStub()
    entry.add_subentry(key=TRACKER_SUBENTRY_KEY, title="Core")
    flow = await _build_flow(entry)

    result = await flow.async_step_settings({"outlier_hold_enabled": False})

    assert result["type"] == "create_entry"
    assert result["data"]["outlier_hold_enabled"] is False
    manager = flow.hass.config_entries
    assert manager.scheduled_reloads == [entry.entry_id]

    class _Cache:
        async def async_get_cached_value(self, _key: str) -> None:
            return None

        async def async_set_cached_value(self, _key: str, _value: Any) -> None:
            return None

    class _Hass:
        def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
            self.loop = loop
            self.data: dict[str, Any] = {}

        def async_create_task(self, coro: Any, *, name: str | None = None) -> Any:
            return self.loop.create_task(coro)

    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator."
        "GoogleFindMyCoordinator._async_load_stats",
        AsyncMock(return_value=None),
    )
    reloaded = GoogleFindMyCoordinator(
        _Hass(asyncio.get_running_loop()),  # type: ignore[arg-type]
        cache=_Cache(),
    )
    reloaded.config_entry = make_config_entry(
        entry_id=entry.entry_id, data={}, options=dict(result["data"])
    )
    assert reloaded._device_outlier_hold == {}
    assert _outlier_hold_enabled(reloaded) is False


@pytest.mark.asyncio
async def test_pending_hold_still_resolves_after_switching_off(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """Switched off with a hold pending and no reload, the next report resolves it.

    The switch only stops new holds: B3 outside the zone confirms the held B2
    as it would with the switch on, instead of leaving it to the timeout.
    """
    coord, _after = await _a_then(hass, freezer, _b2())
    assert _resolution_counts(coord) == (1, 0, 0)
    coord.config_entry = make_config_entry(
        entry_id="hold-off", data={}, options={"outlier_hold_enabled": False}
    )
    b3_offset = (B2_26[0] + 0.4, B2_26[1])

    after = _push(coord, freezer, T0 + 1232, _foreign(b3_offset, 30.0, T0 + 1209))

    assert after["last_seen"] == T0 + 1209
    assert _hold_store(coord) == {}
    assert _resolution_counts(coord) == (1, 1, 0)


@pytest.mark.asyncio
async def test_repeat_of_held_report_stays_swallowed_after_switching_off(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
) -> None:
    """Switched off with a hold pending, B2 delivered again is still swallowed.

    The switch only stops new holds: the repeat neither confirms the held B2
    with itself nor is published, exactly as with the switch on.
    """
    coord, _after = await _a_then(hass, freezer, _b2())
    held = copy.deepcopy(_hold_store(coord))
    coord.config_entry = make_config_entry(
        entry_id="hold-off", data={}, options={"outlier_hold_enabled": False}
    )

    after = _push(coord, freezer, T0 + 1232, _b2())

    assert after["last_seen"] == T0
    assert _hold_store(coord) == held
    assert _resolution_counts(coord) == (1, 0, 0)


@pytest.mark.parametrize(("delta", "released"), [(1799, False), (1800, True)])
@pytest.mark.asyncio
async def test_pending_hold_is_released_as_usual_after_switching_off(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    delta: int,
    released: bool,
) -> None:
    """Switched off with a hold pending and no further report, the tick releases it.

    Not earlier than with the switch on, and published as unconfirmed rather
    than dropped: the switch only stops new holds.
    """
    coord, _after = await _a_then(hass, freezer, _b2())
    coord.config_entry = make_config_entry(
        entry_id="hold-off", data={}, options={"outlier_hold_enabled": False}
    )

    _tick(coord, freezer, HELD_AT + delta)

    row = coord._device_location_data["dev"]
    if released:
        assert row["last_seen"] == T0 + 1149
        assert _distance_m(_position(row), _place(*B2_26)) <= 0.01
        assert _hold_store(coord) == {
            "dev": {"state": "unconfirmed", "last_seen": T0 + 1149}
        }
        assert _timeout_counts(coord) == (1, 0, 0, 1)
        assert not [key for key in row if key.startswith("_")]  # markers popped
    else:
        assert row["last_seen"] == T0
        assert coord.get_outlier_hold_state("dev") == "held"
        assert _timeout_counts(coord) == (1, 0, 0, 0)


# --- Nested zones: the verdict is the active zone, not zone membership ---

NEST_HOME_ID = "zone.test_nest_home"
NEST_HOME_RADIUS_M = 500.0
NEST_SMALL_ID = "zone.test_nest_small"
NEST_SMALL_OFFSET = (600.0, 0.0)
NEST_SMALL_RADIUS_M = 30.0
NEST_A = (0.0, 0.0)  # 10 m fix: in the large zone only
NEST_B = (560.0, 0.0)  # 100 m report: reaches into both zones


async def _setup_nested_zones(hass: HomeAssistant, *, small: bool) -> None:
    """Load a large zone and, with ``small``, a small zone at its edge.

    The small zone's centre lies outside the large one, so a report can reach
    into both by its radius while its active zone (the smallest one it reaches)
    is the small one.
    """
    from homeassistant.components import zone

    zone.async_setup_track_zone_entity_ids(hass)
    zones = [(NEST_HOME_ID, (0.0, 0.0), NEST_HOME_RADIUS_M)]
    if small:
        zones.append((NEST_SMALL_ID, NEST_SMALL_OFFSET, NEST_SMALL_RADIUS_M))
    for entity_id, offset, radius in zones:
        lat, lon = _place(*offset)
        hass.states.async_set(
            entity_id, "0", {"latitude": lat, "longitude": lon, "radius": radius}
        )
    await hass.async_block_till_done()
    a = {"accuracy": 10.0, **dict(zip(("latitude", "longitude"), _place(*NEST_A)))}
    assert _active_zone(hass, a) == NEST_HOME_ID, "nested zones were not loaded"


def _zones_of(hass: HomeAssistant, row: dict[str, Any]) -> tuple[str | None, set[str]]:
    """Active zone and every zone the row reaches, as the zone helper sees them."""
    from homeassistant.components import zone

    in_zones = getattr(zone, "async_in_zones", None)
    if in_zones is None:
        pytest.skip("async_in_zones is missing on this Home Assistant release")
    active, members = in_zones(hass, row["latitude"], row["longitude"], row["accuracy"])
    return (None if active is None else active.entity_id), set(members)


@pytest.mark.parametrize("small", [True, False])
@pytest.mark.asyncio
async def test_nested_zones_hold_on_a_change_of_the_active_zone_only(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    small: bool,
) -> None:
    """A coarse report still reaching the large zone is held only when its
    active zone is another one.

    With the small zone loaded, the report reaches both zones and its active
    zone is the small one: the tracker state would change, so the report is
    held, and after the timeout it is published as unconfirmed although it
    still reaches the large zone. Without the small zone the same report keeps
    the large zone as its active zone and is published at once.
    """
    await _setup_nested_zones(hass, small=small)
    coord = _coordinator(hass)
    _push(coord, freezer, T0 + 172, _foreign(NEST_A, 10.0, T0))
    b = _foreign(NEST_B, 100.0, T0 + 1149)
    active, members = _zones_of(hass, b)
    assert NEST_HOME_ID in members
    assert active == (NEST_SMALL_ID if small else NEST_HOME_ID)

    after_b = _push(coord, freezer, HELD_AT, b)

    if not small:
        assert after_b["last_seen"] == T0 + 1149
        assert coord.get_outlier_hold_state("dev") == "none"
        assert _timeout_counts(coord) == (0, 0, 0, 0)
        return
    assert after_b["last_seen"] == T0
    assert coord.get_outlier_hold_state("dev") == "held"

    _tick(coord, freezer, HELD_AT + TIMEOUT_S)

    row = coord._device_location_data["dev"]
    assert row["last_seen"] == T0 + 1149
    assert coord.get_outlier_hold_state("dev") == "unconfirmed"
    assert _timeout_counts(coord) == (1, 0, 0, 1)
    active, members = _zones_of(hass, row)
    assert active == NEST_SMALL_ID
    assert NEST_HOME_ID in members  # still in the large zone, state changed anyway


@pytest.mark.asyncio
@pytest.mark.parametrize("copy", [False, True], ids=["measured", "copied"])
async def test_copied_row_does_not_keep_the_predecessor_fresh_for_a_hold(
    hass: HomeAssistant,
    use_real_homeassistant_modules: None,
    freezer: FrozenDateTimeFactory,
    copy: bool,
) -> None:
    """FUSION-INV-21: the hold judges the predecessor by the age of its geometry.

    A (13.53 m, in the zone) at T0; ``copied``: a place-only push at T0 + 3800
    carries A's position on under the answer's stamp (the merge fills in the
    coordinates, ``position_seen`` keeps T0). B2 (116 m, out of the zone)
    arrives at T0 + 4100, when A is past the default ``stale_threshold``
    (3900 s): nothing fresh to protect, so B2 is published, not held. Judged by
    the copy's ``last_seen`` instead, A looked 300 s old and B2 was held.
    ``measured`` is the control: A measured again at T0 + 3800 is fresh and
    holds B2, so the scene reaches the hold at all.
    """
    from custom_components.googlefindmy.location_row_markers import (
        POSITION_SEEN_KEY,
    )

    await _setup_zone(hass)
    coord = _coordinator(hass)
    _push(coord, freezer, T0 + 172, _foreign(A_26, 13.53, T0))
    if copy:
        answer = {
            "semantic_name": "Kitchen speaker",
            "last_seen": T0 + 3800,
            "accuracy": 13.53,
            "status": "semantic",
        }
        after_answer = _push(coord, freezer, T0 + 3810, answer)
        assert after_answer.get(POSITION_SEEN_KEY) == T0  # the copy was committed
    else:
        after_answer = _push(
            coord, freezer, T0 + 3810, _foreign(A_26, 13.53, T0 + 3800)
        )
    assert after_answer["last_seen"] == T0 + 3800
    assert after_answer["latitude"] == pytest.approx(_place(*A_26)[0])

    after_b2 = _push(coord, freezer, T0 + 4110, _foreign(B2_26, 116.0, T0 + 4100))

    if copy:
        assert after_b2["last_seen"] == T0 + 4100, "B2 was held against a stale fix"
        assert coord.stat_counts["outlier_holds"] == 0
    else:
        assert after_b2["last_seen"] == T0 + 3800
        assert _hold_store(coord)["dev"]["state"] == "held"
