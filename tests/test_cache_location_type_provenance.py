# tests/test_cache_location_type_provenance.py
"""``location_type`` belongs to the position it was assigned to.

A semantic mapping puts the configured place into a report and labels it
``trusted``; the fusion then pulls overlapping reports back to that anchor. The
label used to outlive the position: the merge started from a copy of the cached
row, so a measurement that replaced the anchor inherited the label and became an
anchor itself.

FUSION-INV-23: the label comes from the row whose position the merged row
carries. The tests drive ``update_device_cache`` and
``prime_device_location_cache`` with the real fusion and the real mapping.
"""

from __future__ import annotations

import time
from typing import Any

import pytest

from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.coordinator.helpers.cache import (
    carry_reused_accuracy,
)
from tests.helpers.config_entries_stub import make_config_entry
from tests.test_cache_outlier_hold import _coordinator

pytestmark = pytest.mark.usefixtures("use_real_homeassistant_modules")

_DEVICE = "d"
_SIBLING = "s"
_KEY = "ab" * 32
_LAT = 40.0
_LON = -30.0
_METRES_PER_DEGREE = 111_195.0
_PLACE = "Office"
_PLACE_M = 300
_PLACE_RADIUS = 25
_ANCHOR = (_PLACE_M, _PLACE_RADIUS, "trusted")
# One report every 15 minutes, the series ends before "now".
_STEP = 900.0


@pytest.fixture
def start() -> float:
    """Return the stamp of the first report, safely in the past."""
    return float(int(time.time())) - 6000.0


@pytest.fixture
def coordinator(hass: Any) -> GoogleFindMyCoordinator:
    """Return a coordinator that maps one semantic place."""
    return _with_place(hass)


def _with_place(hass: Any) -> GoogleFindMyCoordinator:
    coordinator = _coordinator(hass)
    coordinator._identity_key_to_devices = {}
    place = {"latitude": _lat(_PLACE_M), "longitude": _LON, "accuracy": _PLACE_RADIUS}
    coordinator.config_entry = make_config_entry(
        options={"semantic_locations": {_PLACE: place}}
    )
    return coordinator


def _lat(metres_north: float) -> float:
    return _LAT + metres_north / _METRES_PER_DEGREE


def _measured(
    metres: float, radius: float, stamp: float, **extra: Any
) -> dict[str, Any]:
    return {
        "latitude": _lat(metres),
        "longitude": _LON,
        "accuracy": float(radius),
        "status": "AGGREGATED",
        "last_seen": stamp,
        **extra,
    }


def _at_place(stamp: float | None, **extra: Any) -> dict[str, Any]:
    report = {"semantic_name": _PLACE, "status": "SEMANTIC", **extra}
    if stamp is not None:
        report["last_seen"] = stamp
    return report


def _copied(coordinator: GoogleFindMyCoordinator, stamp: float) -> dict[str, Any]:
    """Return an unmapped place answer the entry path filled from the row."""
    row = coordinator._device_location_data[_DEVICE]
    report = {
        "semantic_name": "elsewhere",
        "status": "SEMANTIC",
        "last_seen": stamp,
        "latitude": row["latitude"],
        "longitude": row["longitude"],
    }
    carry_reused_accuracy(report, row)
    return report


def _shown(
    coordinator: GoogleFindMyCoordinator, device: str = _DEVICE
) -> tuple[int, int, str | None]:
    """Return position (metres north), radius and label of the cached row."""
    row = coordinator._device_location_data[device]
    metres = (row["latitude"] - _LAT) * _METRES_PER_DEGREE
    return round(metres), round(row["accuracy"]), row.get("location_type")


def test_reports_after_an_anchor_move_like_without_one(hass: Any, start: float) -> None:
    """FUSION-INV-23: a measurement that replaced the anchor is no anchor."""
    seen = []
    for anchored in (True, False):
        coordinator = _with_place(hass)
        if anchored:
            coordinator.update_device_cache(_DEVICE, _at_place(start))
            assert _shown(coordinator) == _ANCHOR
        series = []
        for metres, radius, delay in (
            (0, 60, 900),
            (-60, 55, 1500),
            (-50, 12, 2100),
            (-55, 10, 2700),
        ):
            coordinator.update_device_cache(
                _DEVICE, _measured(metres, radius, start + delay)
            )
            series.append(_shown(coordinator))
        seen.append(series)
    assert seen[0] == seen[1]
    assert seen[0][-1] == (-55, 10, None)


def test_a_sibling_row_loses_the_label_with_the_position(
    coordinator: GoogleFindMyCoordinator, start: float
) -> None:
    """FUSION-INV-23: the shared identity key propagates the same rule."""
    coordinator._identity_key_to_devices = {bytes.fromhex(_KEY): {_DEVICE, _SIBLING}}
    coordinator.update_device_cache(_DEVICE, _at_place(start, identity_key=_KEY))
    assert _shown(coordinator, _SIBLING) == _ANCHOR
    coordinator.update_device_cache(
        _DEVICE, _measured(0, 60, start + _STEP, identity_key=_KEY)
    )
    assert _shown(coordinator, _SIBLING) == (0, 60, None)


def test_priming_another_position_drops_the_label(
    coordinator: GoogleFindMyCoordinator, start: float
) -> None:
    """FUSION-INV-23: a restored position does not inherit the anchor."""
    coordinator.update_device_cache(_DEVICE, _at_place(start))
    coordinator.prime_device_location_cache(_DEVICE, _measured(0, 60, start - 100))
    assert _shown(coordinator) == (0, 60, None)


def test_a_discarded_place_report_does_not_label_the_kept_fix(
    coordinator: GoogleFindMyCoordinator, start: float
) -> None:
    """FUSION-INV-23: the label of a discarded position is discarded with it."""
    coordinator.update_device_cache(_DEVICE, _measured(280, 60, start))
    coordinator.update_device_cache(_DEVICE, _at_place(None))
    assert _shown(coordinator) == (280, 60, None)


def test_a_copied_measurement_is_no_anchor(
    coordinator: GoogleFindMyCoordinator, start: float
) -> None:
    """FUSION-INV-23: a copy of a measured row carries no stale label."""
    coordinator.update_device_cache(_DEVICE, _at_place(start))
    coordinator.update_device_cache(_DEVICE, _measured(0, 60, start + _STEP))
    coordinator.update_device_cache(_DEVICE, _copied(coordinator, start + 2 * _STEP))
    assert _shown(coordinator) == (0, 60, None)


def test_the_first_measurement_after_an_anchor_becomes_the_reference(
    hass: Any, start: float
) -> None:
    """FUSION-INV-23: the reference fix starts as it does without an anchor."""
    references = []
    for anchored in (True, False):
        coordinator = _with_place(hass)
        if anchored:
            coordinator.update_device_cache(_DEVICE, _at_place(start))
        coordinator.update_device_cache(_DEVICE, _measured(0, 60, start + _STEP))
        references.append(coordinator._device_reference_fix.get(_DEVICE))
    assert references[0] is not None
    assert references[0] == references[1]


def test_half_a_position_is_no_anchor(
    coordinator: GoogleFindMyCoordinator, start: float
) -> None:
    """FUSION-INV-23: one replaced coordinate already moves the row."""
    coordinator.update_device_cache(_DEVICE, _at_place(start))
    coordinator.prime_device_location_cache(_DEVICE, {"latitude": _LAT})
    assert _shown(coordinator)[2] is None


def test_a_label_without_a_position_is_dropped(
    coordinator: GoogleFindMyCoordinator,
) -> None:
    """FUSION-INV-23: without a position there is nothing to anchor."""
    coordinator.prime_device_location_cache(_DEVICE, {"name": "Keys"})
    coordinator.prime_device_location_cache(_DEVICE, {"location_type": "trusted"})
    assert "location_type" not in coordinator._device_location_data[_DEVICE]


def test_overlapping_reports_stay_at_the_anchor(
    coordinator: GoogleFindMyCoordinator, start: float
) -> None:
    """FUSION-INV-23: the anchor keeps its label while it keeps its position."""
    coordinator.update_device_cache(_DEVICE, _at_place(start))
    for count, metres in enumerate((310, 290, 330), start=1):
        coordinator.update_device_cache(
            _DEVICE, _measured(metres, 50, start + count * _STEP)
        )
        assert _shown(coordinator) == _ANCHOR


def test_a_report_without_a_position_keeps_the_anchor(
    coordinator: GoogleFindMyCoordinator, start: float
) -> None:
    """FUSION-INV-23: an unmapped place name moves nothing.

    The radius is not asserted: such a report raises it, with or without the
    rule under test.
    """
    coordinator.update_device_cache(_DEVICE, _at_place(start))
    coordinator.update_device_cache(
        _DEVICE,
        {
            "semantic_name": "elsewhere",
            "status": "SEMANTIC",
            "last_seen": start + _STEP,
        },
    )
    metres, _, label = _shown(coordinator)
    assert (metres, label) == (_PLACE_M, "trusted")


def test_priming_metadata_keeps_the_anchor(
    coordinator: GoogleFindMyCoordinator, start: float
) -> None:
    """FUSION-INV-23: metadata alone does not touch the label."""
    coordinator.update_device_cache(_DEVICE, _at_place(start))
    coordinator.prime_device_location_cache(_DEVICE, {"name": "Keys"})
    assert _shown(coordinator) == _ANCHOR


def test_priming_the_anchor_position_keeps_the_label(
    coordinator: GoogleFindMyCoordinator, start: float
) -> None:
    """FUSION-INV-23: the same position without a label is still the anchor."""
    coordinator.update_device_cache(_DEVICE, _at_place(start))
    row = coordinator._device_location_data[_DEVICE]
    coordinator.prime_device_location_cache(
        _DEVICE,
        {
            "latitude": row["latitude"],
            "longitude": row["longitude"],
            "accuracy": float(_PLACE_RADIUS),
        },
    )
    assert _shown(coordinator) == _ANCHOR


def test_a_repeated_report_stays_at_the_anchor(
    coordinator: GoogleFindMyCoordinator, start: float
) -> None:
    """FUSION-INV-23: the same report twice does not wear the anchor off."""
    coordinator.update_device_cache(_DEVICE, _at_place(start))
    report = _measured(310, 50, start + _STEP)
    coordinator.update_device_cache(_DEVICE, dict(report))
    coordinator.update_device_cache(_DEVICE, dict(report))
    assert _shown(coordinator) == _ANCHOR


def test_returning_to_the_place_restores_the_anchor(
    coordinator: GoogleFindMyCoordinator, start: float
) -> None:
    """FUSION-INV-23: a new place report brings its own label."""
    coordinator.update_device_cache(_DEVICE, _at_place(start))
    coordinator.update_device_cache(_DEVICE, _measured(0, 60, start + _STEP))
    coordinator.update_device_cache(_DEVICE, _at_place(start + 2 * _STEP))
    assert _shown(coordinator) == _ANCHOR


def test_a_place_report_labels_a_fix_at_the_same_point(
    coordinator: GoogleFindMyCoordinator, start: float
) -> None:
    """FUSION-INV-23: when both rows carry the position, either label counts."""
    coordinator.update_device_cache(_DEVICE, _measured(_PLACE_M, _PLACE_RADIUS, start))
    assert _shown(coordinator) == (_PLACE_M, _PLACE_RADIUS, None)
    coordinator.update_device_cache(_DEVICE, _at_place(start + _STEP))
    assert _shown(coordinator) == _ANCHOR


def test_a_copied_anchor_keeps_the_label(
    coordinator: GoogleFindMyCoordinator, start: float
) -> None:
    """FUSION-INV-23: a copy of the anchor position is still the anchor."""
    coordinator.update_device_cache(_DEVICE, _at_place(start))
    coordinator.update_device_cache(_DEVICE, _copied(coordinator, start + _STEP))
    assert _shown(coordinator) == _ANCHOR
