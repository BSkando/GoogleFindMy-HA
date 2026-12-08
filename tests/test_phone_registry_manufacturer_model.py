# tests/test_phone_registry_manufacturer_model.py
"""A phone device in the registry carries the manufacturer and model Google lists.

The path runs end to end against Home Assistant's real device registry: the
decoder builds the row from a phone entry, the coordinator's registry sync writes
it, and the entity registers its ``device_info`` afterwards, as on every start.
A value Google leaves out falls back per attribute. Every value here is synthetic.
"""

from __future__ import annotations

import importlib
import sys
from collections.abc import Callable
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from custom_components.googlefindmy.const import (
    DOMAIN,
    PHONE_ID_PREFIX,
    TRACKER_SUBENTRY_KEY,
)
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2, decoder

try:
    from pytest_homeassistant_custom_component.common import MockConfigEntry
except ModuleNotFoundError:  # pragma: no cover - environment guard
    pytest.fail(
        "pytest-homeassistant-custom-component must be installed.",
        pytrace=False,
    )

pytest_plugins = ("pytest_homeassistant_custom_component",)

_ANDROID_ID = 1_234_567_890_123_456_789
_CANONIC_ID = "cid-phone-0001"
_NAME = "Phone"
_MANUFACTURER = "examplecorp"
_MODEL = "EX-1234"
_FALLBACK_MANUFACTURER = "Google"
_FALLBACK_MODEL = "Find My Device"

_KINDS = pytest.mark.parametrize("kind", ["canonicless", "canonic"])


@pytest.fixture(autouse=True)
def _use_real_ha_modules(use_real_homeassistant_modules: None) -> None:
    """Activate real Home Assistant modules from the central conftest fixture.

    Home Assistant and the integration modules that bind it are imported inside
    the tests, after this fixture has swapped the collection stubs out.
    """


def _dr() -> Any:
    return importlib.import_module("homeassistant.helpers.device_registry")


_PKG = "custom_components.googlefindmy"


@pytest.fixture
def fresh(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    """Import the coordinator and the entity fresh, bound to the real registry.

    A module imported earlier in the session may still hold the collection stubs;
    the originals return to ``sys.modules`` after the test. Every key the fresh
    import creates goes to ``monkeypatch`` in a ``finally`` block, before the
    binding check, so teardown removes it even when an import or that check
    fails during setup.
    """
    import custom_components

    def _ours() -> set[str]:
        return {n for n in sys.modules if n == _PKG or n.startswith(f"{_PKG}.")}

    before = _ours()
    for name in before:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setattr(
        custom_components,
        "googlefindmy",
        getattr(custom_components, "googlefindmy", None),
    )
    try:
        coordinator: ModuleType = importlib.import_module(f"{_PKG}.coordinator")
        registry: ModuleType = importlib.import_module(f"{_PKG}.coordinator.registry")
        entity: ModuleType = importlib.import_module(f"{_PKG}.entity")
    finally:
        for name in sorted(_ours() - before):
            monkeypatch.setitem(sys.modules, name, sys.modules.pop(name))
    assert registry.dr is _dr(), "registry sync still bound to a stub registry"
    return SimpleNamespace(
        coordinator_cls=coordinator.GoogleFindMyCoordinator,
        metadata_cls=coordinator.SubentryMetadata,
        entity_cls=entity.GoogleFindMyDeviceEntity,
    )


@pytest.fixture(autouse=True)
def _reset_decoder_state() -> None:
    decoder._reset_canonicless_warning_state()


def _phone_id_for(android_id: int) -> str:
    return f"{PHONE_ID_PREFIX}{android_id % 97:032x}"


def _phone_row(kind: str, *, manufacturer: str, model: str) -> dict[str, Any]:
    device = DeviceUpdate_pb2.DeviceMetadata()
    device.userDefinedDeviceName = _NAME
    ident = device.identifierInformation
    ident.type = DeviceUpdate_pb2.IDENTIFIER_ANDROID
    ident.phoneInformation.phoneInformationField1 = _ANDROID_ID
    if kind == "canonic":
        ident.phoneInformation.canonicIds.canonicId.add().id = _CANONIC_ID
    device.phoneInformation = DeviceUpdate_pb2.DeviceMetadata.PhoneInformation(
        manufacturer=manufacturer, modelNumber=model
    ).SerializeToString()
    listing = DeviceUpdate_pb2.DevicesList()
    listing.deviceMetadata.add().CopyFrom(device)
    rows = decoder.get_devices_with_location(
        listing, emit_canonicless_diagnostics=True, phone_id_for=_phone_id_for
    )
    assert len(rows) == 1
    return rows[0]


class _World:
    """One config entry with a tracker subentry and a real device registry."""

    def __init__(
        self,
        hass: Any,
        stub_coordinator_factory: Callable[..., type[Any]],
        fresh: SimpleNamespace,
    ) -> None:
        from homeassistant.config_entries import ConfigSubentryData

        self.hass = hass
        self._fresh = fresh
        self.entry = MockConfigEntry(
            domain=DOMAIN,
            title="Google Find My",
            data={},
            subentries_data=[
                ConfigSubentryData(
                    data={
                        "group_key": TRACKER_SUBENTRY_KEY,
                        "subentry_type": "tracker",
                    },
                    subentry_type="tracker",
                    title="Trackers",
                    unique_id="trk",
                ),
            ],
        )
        self.entry.add_to_hass(hass)
        self.tracker_subentry_id = next(
            key
            for key, value in self.entry.subentries.items()
            if value.unique_id == "trk"
        )
        self.registry = _dr().async_get(hass)
        self._stub_coordinator_factory = stub_coordinator_factory

    def namespaced_identifier(self, device_id: str) -> tuple[str, str]:
        return (DOMAIN, f"{self.entry.entry_id}:{device_id}")

    def sync(self, rows: list[dict[str, Any]]) -> None:
        """Run the coordinator's registry sync for ``rows``."""
        coordinator_cls = self._fresh.coordinator_cls
        coordinator = coordinator_cls.__new__(coordinator_cls)
        coordinator.hass = self.hass
        coordinator.config_entry = self.entry  # type: ignore[assignment]
        coordinator.data = rows
        coordinator._enabled_poll_device_ids = set()
        coordinator._subentry_metadata = {
            TRACKER_SUBENTRY_KEY: self._fresh.metadata_cls(
                key=TRACKER_SUBENTRY_KEY,
                config_subentry_id=self.tracker_subentry_id,
                features=(),
                title="Trackers",
                poll_intervals={},
                filters={},
                feature_flags={},
                visible_device_ids=(),
                enabled_device_ids=(),
            )
        }
        coordinator._subentry_snapshots = {}
        coordinator._feature_to_subentry = {}
        coordinator._default_subentry_key_value = TRACKER_SUBENTRY_KEY
        coordinator._subentry_manager = None
        coordinator._warned_bad_identifier_devices = set()
        coordinator._service_device_id = None
        coordinator._diag = SimpleNamespace(
            add_warning=lambda **kwargs: None,
            remove_warning=lambda *args, **kwargs: None,
        )
        # The sync must have written the row; a silent skip would let the entity's
        # registration alone decide the outcome.
        assert (
            coordinator._ensure_registry_for_devices(devices=rows, ignored=set()) == 1
        )

    def register_entity(self, row: dict[str, Any]) -> None:
        """Register the entity's ``device_info`` as the entity platform does."""
        coordinator = self._stub_coordinator_factory()(
            self.hass, cache=SimpleNamespace()
        )
        coordinator.config_entry = self.entry
        entity = self._fresh.entity_cls(
            coordinator,
            {"id": row["id"], "name": row["name"]},
            subentry_key=TRACKER_SUBENTRY_KEY,
            subentry_identifier=self.tracker_subentry_id,
        )
        entity.hass = self.hass
        self.registry.async_get_or_create(
            config_entry_id=self.entry.entry_id,
            config_subentry_id=self.tracker_subentry_id,
            **dict(entity.device_info),
        )

    def phone_device(self, row: dict[str, Any]) -> Any:
        # Through the shared resolver, not ``async_get_device_by_identifier``
        # directly: that method arrives in Core 2026.8, and this test also runs
        # on the declared minimum (the ``declared floor`` axis of ``ci.yml``).
        helpers = importlib.import_module(f"{_PKG}.coordinator.helpers.registry")
        device = helpers.resolve_device_by_identifiers(
            self.registry,
            (self.namespaced_identifier(row["id"]),),
            entry_id=self.entry.entry_id,
        )
        assert device is not None
        return device


@_KINDS
@pytest.mark.asyncio
async def test_phone_registry_carries_list_manufacturer_and_model(
    hass: Any,
    stub_coordinator_factory: Callable[..., type[Any]],
    fresh: SimpleNamespace,
    kind: str,
) -> None:
    world = _World(hass, stub_coordinator_factory, fresh)
    row = _phone_row(kind, manufacturer=_MANUFACTURER, model=_MODEL)
    world.sync([row])
    world.register_entity(row)
    device = world.phone_device(row)
    assert device.manufacturer == _MANUFACTURER
    assert device.model == _MODEL


@_KINDS
@pytest.mark.parametrize(
    ("manufacturer", "model", "expected"),
    [
        (_MANUFACTURER, "", (_MANUFACTURER, _FALLBACK_MODEL)),
        ("", _MODEL, (_FALLBACK_MANUFACTURER, _MODEL)),
    ],
    ids=["model-missing", "manufacturer-missing"],
)
@pytest.mark.asyncio
async def test_missing_value_keeps_fallback_per_attribute(
    hass: Any,
    stub_coordinator_factory: Callable[..., type[Any]],
    fresh: SimpleNamespace,
    kind: str,
    manufacturer: str,
    model: str,
    expected: tuple[str, str],
) -> None:
    world = _World(hass, stub_coordinator_factory, fresh)
    row = _phone_row(kind, manufacturer=manufacturer, model=model)
    world.sync([row])
    world.register_entity(row)
    device = world.phone_device(row)
    assert (device.manufacturer, device.model) == expected


@_KINDS
@pytest.mark.asyncio
async def test_existing_phone_keeps_ids_and_name(
    hass: Any,
    stub_coordinator_factory: Callable[..., type[Any]],
    fresh: SimpleNamespace,
    kind: str,
) -> None:
    world = _World(hass, stub_coordinator_factory, fresh)
    row = _phone_row(kind, manufacturer=_MANUFACTURER, model=_MODEL)
    before = world.registry.async_get_or_create(
        config_entry_id=world.entry.entry_id,
        config_subentry_id=world.tracker_subentry_id,
        identifiers={world.namespaced_identifier(row["id"])},
        manufacturer=_FALLBACK_MANUFACTURER,
        model=_FALLBACK_MODEL,
        name=_NAME,
    )
    world.sync([row])
    # Checked before the entity registers: its ``device_info`` sets the name again.
    synced = world.phone_device(row)
    assert synced.id == before.id
    assert synced.name == _NAME
    world.register_entity(row)
    after = world.phone_device(row)
    assert after.id == before.id
    assert before.identifiers <= after.identifiers
    assert after.name == _NAME
    phones = [
        device
        for device in _dr().async_entries_for_config_entry(
            world.registry, world.entry.entry_id
        )
        if any(ident[1].endswith(row["id"]) for ident in device.identifiers)
    ]
    assert [device.id for device in phones] == [before.id]
