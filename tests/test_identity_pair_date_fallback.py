# tests/test_identity_pair_date_fallback.py
"""An anchor date that stands in for a missing pairing date is marked as such.

Neither the automatic clock search (``clock_auto_search.py``) nor the check of
a stored clock anchor (``GoogleFindMyEIDResolver._valid_clock_anchor_epoch``)
must take it for a new provisioning (``DeviceIdentity.pair_date_is_fallback``).
"""

from __future__ import annotations

from typing import Any

import pytest

import custom_components.googlefindmy.coordinator as coordinator_module
from custom_components.googlefindmy.coordinator.main import DeviceIdentity
from custom_components.googlefindmy.eid_resolver import GoogleFindMyEIDResolver
from tests.helpers.config_entries_stub import make_config_entry

PAIR_DATE = 1_690_000_000
ANCHOR_DATE = 1_700_000_000


class _StubDevice:
    def __init__(self) -> None:
        self.identifier = "device-1"
        self.id = "registry-1"
        self.custom_fields: dict[str, object] = {}
        self.disabled_by: str | None = None


class _StubRegistry:
    def async_entries_for_config_entry(self, _entry_id: str) -> list[_StubDevice]:
        return [_StubDevice()]


class _StubHass:
    def __init__(self) -> None:
        self.data: dict[str, object] = {}

    def async_create_task(self, coro: Any) -> Any:
        return coro


def _identities(monkeypatch: pytest.MonkeyPatch, **row: Any) -> list[DeviceIdentity]:
    monkeypatch.setattr(
        coordinator_module.dr, "async_get", lambda hass: _StubRegistry()
    )
    coordinator = coordinator_module.GoogleFindMyCoordinator.__new__(
        coordinator_module.GoogleFindMyCoordinator
    )
    coordinator.hass = _StubHass()
    coordinator.config_entry = make_config_entry(entry_id="entry-1")
    coordinator._enabled_poll_device_ids = {"device-1"}
    coordinator._get_ignored_set = set
    coordinator._extract_our_identifier = lambda device: getattr(
        device, "identifier", None
    )
    coordinator.data = [{"id": "device-1", "identity_key": b"\x01" * 32, **row}]
    coordinator._last_device_list = []
    coordinator._device_location_data = {}
    coordinator._identity_key_to_devices = {}
    coordinator._propagating_location = False
    return coordinator.get_active_device_identities()


def test_the_default_is_a_reported_date() -> None:
    identity = DeviceIdentity(registry_id="r", canonical_id="c", identity_key=None)
    assert identity.pair_date_is_fallback is False


def test_a_reported_pairing_date_is_no_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    identities = _identities(
        monkeypatch, pair_date=PAIR_DATE, secrets_creation_date=ANCHOR_DATE
    )
    assert [(i.pair_date, i.pair_date_is_fallback) for i in identities] == [
        (PAIR_DATE, False)
    ]


def test_the_anchor_date_in_place_of_a_pairing_date_is_marked(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    identities = _identities(monkeypatch, secrets_creation_date=ANCHOR_DATE)
    assert [(i.pair_date, i.pair_date_is_fallback) for i in identities] == [
        (ANCHOR_DATE, True)
    ]


def test_every_candidate_carries_the_mark(monkeypatch: pytest.MonkeyPatch) -> None:
    identities = _identities(
        monkeypatch,
        secrets_creation_date=ANCHOR_DATE,
        identity_key_candidates=[b"\x01" * 32, b"\x02" * 32],
    )
    assert len(identities) == 2
    assert {(i.pair_date, i.pair_date_is_fallback) for i in identities} == {
        (ANCHOR_DATE, True)
    }


def test_without_any_date_there_is_no_mark(monkeypatch: pytest.MonkeyPatch) -> None:
    identities = _identities(monkeypatch)
    assert [(i.pair_date, i.pair_date_is_fallback) for i in identities] == [
        (None, False)
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(("value", "expected"), [(True, True), ("yes", False)])
async def test_the_resolver_mapping_branch_keeps_the_mark(
    value: object, expected: bool
) -> None:
    resolver = GoogleFindMyEIDResolver.__new__(GoogleFindMyEIDResolver)
    identity: dict[str, Any] = {
        "registry_id": "r",
        "canonical_id": "c",
        "identity_key": b"\x01" * 32,
        "pair_date": ANCHOR_DATE,
        "pair_date_is_fallback": value,
    }
    normalized = await resolver._normalize_identities([identity], cache=None)
    assert normalized[0].pair_date_is_fallback is expected
