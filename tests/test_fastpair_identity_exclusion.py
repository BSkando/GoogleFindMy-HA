# tests/test_fastpair_identity_exclusion.py
"""Fast Pair rows must never become EID candidates.

A Fast Pair row (identifier type 5) has no EID identity key. Even when a cache
record under its ID carries one, ``get_active_device_identities`` must skip the
row. A tracker with the same cache shape stays a candidate, which pins that the
exclusion keys on ``identifier_type`` and not on the cache content.
"""

from __future__ import annotations

import pytest

import custom_components.googlefindmy.coordinator as coordinator_module
from tests.helpers.config_entries_stub import make_config_entry

_DEVICE_ID = "device-1"
_IDENTITY_KEY = b"\x42" * 32


class _StubDevice:
    def __init__(self, identifier: str, registry_id: str) -> None:
        self.identifier = identifier
        self.id = registry_id
        self.custom_fields: dict[str, object] = {}
        self.disabled_by: str | None = None


class _StubDeviceRegistry:
    def __init__(self, devices: list[_StubDevice]) -> None:
        self._stub_devices = devices

    def async_entries_for_config_entry(self, _entry_id: str) -> list[_StubDevice]:
        return list(self._stub_devices)


class _StubHass:
    def __init__(self) -> None:
        self.data: dict[str, object] = {}

    def async_create_task(self, coro):
        return coro


def _build_coordinator(
    monkeypatch: pytest.MonkeyPatch, identifier_type: str | None
) -> coordinator_module.GoogleFindMyCoordinator:
    registry = _StubDeviceRegistry([_StubDevice(_DEVICE_ID, "registry-1")])
    monkeypatch.setattr(coordinator_module.dr, "async_get", lambda hass: registry)

    coordinator = coordinator_module.GoogleFindMyCoordinator.__new__(
        coordinator_module.GoogleFindMyCoordinator
    )
    coordinator.hass = _StubHass()
    coordinator.config_entry = make_config_entry(entry_id="entry-1")
    coordinator._enabled_poll_device_ids = {_DEVICE_ID}
    coordinator._get_ignored_set = set
    coordinator._extract_our_identifier = lambda device: getattr(
        device, "identifier", None
    )
    coordinator.data = []
    row: dict[str, object] = {"id": _DEVICE_ID, "name": "Row"}
    if identifier_type is not None:
        row["identifier_type"] = identifier_type
    coordinator._last_device_list = [row]
    coordinator._device_location_data = {_DEVICE_ID: {"identity_key": _IDENTITY_KEY}}
    return coordinator


def test_fast_pair_row_with_cached_identity_key_is_not_an_eid_candidate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    coordinator = _build_coordinator(monkeypatch, "fastpair")

    identities = coordinator.get_active_device_identities()

    assert identities == []


def test_tracker_with_same_cache_shape_stays_a_candidate(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Tracker rows carry no ``identifier_type`` (only phone and Fast Pair rows do).
    coordinator = _build_coordinator(monkeypatch, None)

    identities = coordinator.get_active_device_identities()

    assert [identity.canonical_id for identity in identities] == [_DEVICE_ID]
    assert identities[0].identity_key == _IDENTITY_KEY


def test_tracker_stays_a_candidate_before_the_first_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    coordinator = _build_coordinator(monkeypatch, None)
    coordinator._last_device_list = None

    identities = coordinator.get_active_device_identities()

    assert [identity.canonical_id for identity in identities] == [_DEVICE_ID]
