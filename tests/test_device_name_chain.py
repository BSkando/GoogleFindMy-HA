# tests/test_device_name_chain.py
"""A device is named from Google's data or from its type, never from its id.

The name of a new device comes from the device list, then from the name in a
locate answer, then from the registered model; without any of them the registry
gets a translation key per device type, and Home Assistant names the device in
its own language. The phone model and the Fast Pair model id are never a name
source, and ``device_info`` leaves the name out rather than sending the id or a
placeholder. Every value here is synthetic.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from typing import Any, cast

import pytest
from homeassistant.config_entries import ConfigSubentry
from homeassistant.helpers import device_registry as dr

from custom_components.googlefindmy import const
from custom_components.googlefindmy.const import (
    DOMAIN,
    PHONE_ID_PREFIX,
    SUBENTRY_TYPE_TRACKER,
    TRACKER_SUBENTRY_KEY,
)
from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.coordinator.helpers.cache import (
    build_base_snapshot_entry,
)
from custom_components.googlefindmy.entity import (
    GoogleFindMyDeviceEntity,
    GoogleFindMyEntity,
)
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker import (
    decrypt_locations,
)
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2, decoder
from tests.helpers import fastpair_wire
from tests.helpers.config_entries_stub import make_config_entry

_ROOT = Path(__file__).resolve().parents[1] / "custom_components" / "googlefindmy"
_PLACEHOLDER = "Google Find My Device"
_ENTRY_TITLE = "Google Find My"
_FAST_PAIR_MODEL_ID = "F0F0E1"
_ANDROID_ID = 1_234_567_890_123_456_789
_PHONE_CANONIC_ID = "cid-phone-0001"
_PHONE_MODEL = "EX-1234"


@pytest.fixture(autouse=True)
def _reset_decoder_state() -> None:
    decoder._reset_canonicless_warning_state()


def _outcome(func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Call ``func`` and return its result, or the raised exception as a value."""
    try:
        return func(*args, **kwargs)
    except Exception as err:  # noqa: BLE001 - the test inspects the failure as a value
        return err


def _key_for() -> Callable[[int | None], str]:
    key_for = getattr(const, "device_type_translation_key", None)
    assert key_for is not None
    return key_for


def _coordinator(entry_id: str = "entry-chain") -> GoogleFindMyCoordinator:
    """Return a coordinator ready for the registry sync, on the shared registry stub."""
    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    coordinator.hass = SimpleNamespace(  # type: ignore[assignment]
        loop=SimpleNamespace(call_soon_threadsafe=lambda *args, **kwargs: None),
        data={DOMAIN: {}},
    )
    tracker = ConfigSubentry(
        data=MappingProxyType(
            {"group_key": TRACKER_SUBENTRY_KEY, "visible_device_ids": []}
        ),
        subentry_type=SUBENTRY_TYPE_TRACKER,
        title="Trackers",
        unique_id=f"{entry_id}-tracker",
        subentry_id=f"{entry_id}-tracker-subentry",
    )
    coordinator.config_entry = make_config_entry(  # type: ignore[assignment]
        entry_id=entry_id,
        title=_ENTRY_TITLE,
        subentries={tracker.subentry_id: tracker},
        tracker_subentry_id=tracker.subentry_id,
    )
    coordinator.data = []
    coordinator._enabled_poll_device_ids = set()
    coordinator._subentry_metadata = {}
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
    return coordinator


def _created(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Run the registry sync for ``rows`` and return what it created for the last."""
    coordinator = _coordinator()
    coordinator._ensure_registry_for_devices(devices=rows, ignored=set())
    registry = dr.async_get(coordinator.hass)
    assert registry.created
    return registry.created[-1]


def _rows(device: DeviceUpdate_pb2.DeviceMetadata) -> list[dict[str, Any]]:
    listing = DeviceUpdate_pb2.DevicesList()
    listing.deviceMetadata.add().CopyFrom(device)
    rows = _outcome(
        decoder.get_devices_with_location,
        listing,
        emit_canonicless_diagnostics=True,
        phone_id_for=lambda android_id: f"{PHONE_ID_PREFIX}{android_id % 97:032x}",
    )
    assert not isinstance(rows, BaseException), type(rows).__name__
    assert isinstance(rows, list)
    assert len(rows) == 1
    return rows


def _entity(device: dict[str, Any]) -> GoogleFindMyDeviceEntity:
    coordinator = SimpleNamespace(
        config_entry=make_config_entry(entry_id="entry-chain"),
        data=[],
    )
    return GoogleFindMyDeviceEntity(
        coordinator,  # type: ignore[arg-type]
        device,
        subentry_key=TRACKER_SUBENTRY_KEY,
        subentry_identifier="tracker-subentry",
    )


def _fields(info: Any) -> dict[str, Any]:
    """Return the fields of ``device_info``; the collection stub keeps them as attributes."""
    return dict(info) if isinstance(info, dict) else dict(vars(info))


def test_device_info_omits_name_without_source() -> None:
    device_id = fastpair_wire.FAST_PAIR_ID
    nameless = _fields(_entity({"id": device_id, "device_id": device_id}).device_info)
    named = _fields(
        _entity({"id": device_id, "name": fastpair_wire.FAST_PAIR_NAME}).device_info
    )

    assert "name" not in nameless
    assert named["name"] == fastpair_wire.FAST_PAIR_NAME


def test_translation_key_exists_in_every_language() -> None:
    key_for = _key_for()
    assert key_for(fastpair_wire.DEVICE_TYPE_EARBUDS) == "fmdn_device_earbuds"
    assert key_for(0) == key_for(None) == key_for(999) == "fmdn_device_generic"
    expected = {key_for(value) for _, value in DeviceUpdate_pb2.SpotDeviceType.items()}
    assert len(expected) == 26

    files = [_ROOT / "strings.json", *sorted((_ROOT / "translations").glob("*.json"))]
    assert len(files) == 11
    for path in files:
        device = json.loads(path.read_text(encoding="utf-8"))["device"]
        for key in sorted(expected):
            assert key in device, f"{path.name} {key}"
            name = device[key]["name"]
            assert isinstance(name, str) and name.strip(), f"{path.name} {key}"
            assert name not in {_PLACEHOLDER, _ENTRY_TITLE}, f"{path.name} {key}"


async def _locate_answer(monkeypatch: pytest.MonkeyPatch, name: str) -> Any:
    async def fake_identity_key(*_args: object, **_kwargs: object) -> list[bytes]:
        return [b"\x41" * 32]

    monkeypatch.setattr(
        decrypt_locations, "async_retrieve_identity_key", fake_identity_key
    )
    update = DeviceUpdate_pb2.DeviceUpdate()
    update.deviceMetadata.userDefinedDeviceName = name
    registration = update.deviceMetadata.information.deviceRegistration
    registration.pairDate = 1_700_000_101
    registration.encryptedUserSecrets.encryptedIdentityKey = b"\x00" * 32
    try:
        return await decrypt_locations.async_decrypt_location_response_locations(
            update, cache=object()
        )
    except Exception as err:  # noqa: BLE001 - the test inspects the failure as a value
        return err


@pytest.mark.asyncio
async def test_locate_answer_carries_the_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    named = await _locate_answer(monkeypatch, f"  {fastpair_wire.FAST_PAIR_NAME} ")
    blank = await _locate_answer(monkeypatch, "   ")

    assert not isinstance(named, BaseException), type(named).__name__
    assert not isinstance(blank, BaseException), type(blank).__name__
    assert [record.get("name") for record in named] == [fastpair_wire.FAST_PAIR_NAME]
    assert len(blank) == 1
    assert "name" not in blank[0]


def test_fast_pair_model_id_never_becomes_model_or_name() -> None:
    device = DeviceUpdate_pb2.DeviceMetadata()
    device.ParseFromString(fastpair_wire.fast_pair_entry(name=""))
    record = DeviceUpdate_pb2.DeviceMetadata.FastPairInformation()
    record.ParseFromString(bytes(device.fastPairInformation))
    record.information.deviceRegistration.fastPairModelId = _FAST_PAIR_MODEL_ID
    device.fastPairInformation = record.SerializeToString()

    rows = _rows(device)
    created = _created(rows)

    assert all(_FAST_PAIR_MODEL_ID not in str(value) for value in rows[0].values())
    assert _FAST_PAIR_MODEL_ID not in str(created["model"])
    assert _FAST_PAIR_MODEL_ID not in str(created["name"])


def test_phone_model_never_becomes_name() -> None:
    device = DeviceUpdate_pb2.DeviceMetadata()
    ident = device.identifierInformation
    ident.type = DeviceUpdate_pb2.IDENTIFIER_ANDROID
    ident.phoneInformation.phoneInformationField1 = _ANDROID_ID
    ident.phoneInformation.canonicIds.canonicId.add().id = _PHONE_CANONIC_ID
    device.phoneInformation = DeviceUpdate_pb2.DeviceMetadata.PhoneInformation(
        manufacturer="examplecorp", modelNumber=_PHONE_MODEL
    ).SerializeToString()

    rows = _rows(device)
    created = _created(rows)

    assert rows[0]["model"] == _PHONE_MODEL
    assert created["model"] == _PHONE_MODEL
    assert created["name"] is None
    assert created["translation_key"] == _key_for()(rows[0].get("device_type"))


def _label_sources() -> list[Any]:
    from custom_components.googlefindmy import button, event, tracker_config_entities

    return [
        pytest.param(lambda row: row.get("name"), id="sensor"),
        pytest.param(button._derive_device_label, id="button"),
        pytest.param(event._derive_device_label, id="event"),
        pytest.param(tracker_config_entities.derive_device_label, id="switch_number"),
    ]


@pytest.mark.parametrize("label_of", _label_sources())
@pytest.mark.parametrize("through_snapshot", [True, False])
def test_no_platform_sends_the_id_as_device_name(
    label_of: Callable[[dict[str, Any]], str | None], through_snapshot: bool
) -> None:
    """The snapshot fills a missing name with the id; no platform passes it on."""
    device_id = fastpair_wire.FAST_PAIR_ID
    row: dict[str, Any] = {"id": device_id, "device_id": device_id, "name": None}
    if through_snapshot:
        row = build_base_snapshot_entry(row)
        assert row["name"] == device_id
    entity = _entity(row)
    entity._fallback_label = label_of(row)

    assert "name" not in _fields(entity.device_info)


# Without the first source: the sensors read the name of the row directly.
@pytest.mark.parametrize("derive", _label_sources()[1:])
def test_label_source_returns_only_names(
    derive: Callable[[dict[str, Any]], str | None],
) -> None:
    assert derive({"id": "dev-1", "device_id": "dev-1", "name": " Keys "}) == "Keys"
    assert derive({"id": "dev-1", "device_id": "dev-1", "name": " "}) is None
    assert derive({"id": "dev-1", "device_id": "dev-1"}) is None


def test_label_refresh_never_writes_the_id_to_the_registry(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Neither the refresh nor the direct sync of the sensors takes the id."""
    written: list[str | None] = []
    monkeypatch.setattr(
        GoogleFindMyEntity,
        "maybe_update_device_registry_name",
        lambda _self, name: written.append(name),
    )
    device_id = fastpair_wire.FAST_PAIR_ID
    entity = _entity({"id": device_id, "name": None})
    answers = iter([device_id, fastpair_wire.FAST_PAIR_NAME])
    cast(Any, entity.coordinator).get_device_label_in_subentry = lambda _key, _id: next(
        answers
    )

    entity.refresh_device_label_from_coordinator()
    entity.maybe_update_device_registry_name(device_id)
    assert written == []
    assert entity._device["name"] is None

    entity.refresh_device_label_from_coordinator()
    assert written == [fastpair_wire.FAST_PAIR_NAME]
