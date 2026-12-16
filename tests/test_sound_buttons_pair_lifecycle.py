# tests/test_sound_buttons_pair_lifecycle.py
"""Life cycle of the Play and Stop buttons under the sound pair rule.

The button platform creates Play and Stop only for a device that reports a
complete sound pair (1 with 5, or 31 with 32) in a list that counts; Locate
exists for every device. Sound buttons of a device that reports actions but no
sound action go after two counting lists in a row; any sound action resets the
count, and a list that does not count (served from the store, or with a skip
reason) changes nothing. The buttons come back under the same unique id once a
pair is reported again. Every value here is synthetic.

Each test runs the real coordinator cycle over a fake device list and the real
button platform on the same coordinator. The poll harness (``_DummyAPI`` to
``_coordinator``) is taken over from ``tests/test_sound_availability.py``, the
hass and the entity sink from ``tests/test_button_subentry_setup.py``: test
modules do not import each other's fixtures. The entity registry is the stub
from ``tests/conftest.py``; a button added by the platform is recorded with
the entity id ``button.<unique_id>``, so a button that comes back under its old
unique id gets its old entity id, as Home Assistant restores a deleted entry.
"""

from __future__ import annotations

import asyncio
import logging
import types
from collections.abc import Iterable
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest
from homeassistant.config_entries import ConfigSubentry
from homeassistant.core import HomeAssistant
from homeassistant.helpers import entity_registry as er
from homeassistant.helpers.dispatcher import async_dispatcher_connect

from custom_components.googlefindmy import EntityRecoveryManager, button
from custom_components.googlefindmy.const import (
    DOMAIN,
    TRACKER_SUBENTRY_KEY,
    sound_buttons_removed_signal,
)
from custom_components.googlefindmy.phone_identity import phone_id_from_android_id
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2, decoder
from tests.helpers.config_entries_stub import make_config_entry

_KEY = bytes(range(32))
_ANDROID_ID = 0x0A1B2C3D4E5F6071
_SUBENTRY_ID = "tracker-subentry"
_SOUND = ("play_sound", "stop_sound")
_ALL = ("play_sound", "stop_sound", "locate_device")


@pytest.fixture(autouse=True)
def _reset_decoder_state() -> None:
    decoder._reset_canonicless_warning_state()


# ---------------------------------------------------------------------------
# Device list entries
# ---------------------------------------------------------------------------


def _action_bytes(number: int) -> bytes:
    action = DeviceUpdate_pb2.DeviceMetadata.SupportedActions()
    field = DeviceUpdate_pb2.ExecuteActionType.DESCRIPTOR.fields_by_number[number]
    getattr(action.type, field.name).SetInParent()
    return action.SerializeToString()


def _tracker(
    canonic_id: str, actions: tuple[int, ...]
) -> DeviceUpdate_pb2.DeviceMetadata:
    device = DeviceUpdate_pb2.DeviceMetadata()
    device.userDefinedDeviceName = "Tag"
    device.identifierInformation.type = DeviceUpdate_pb2.IDENTIFIER_SPOT
    device.identifierInformation.canonicIds.canonicId.add().id = canonic_id
    for number in actions:
        device.supportedActions.append(_action_bytes(number))
    return device


def _phone(
    actions: tuple[int, ...], *, canonic_id: str | None = None
) -> DeviceUpdate_pb2.DeviceMetadata:
    """A phone; with ``canonic_id`` listed in ``phoneInformation.canonicIds``."""
    device = DeviceUpdate_pb2.DeviceMetadata()
    device.userDefinedDeviceName = "Phone"
    ident = device.identifierInformation
    ident.type = DeviceUpdate_pb2.IDENTIFIER_ANDROID
    ident.phoneInformation.phoneInformationField1 = _ANDROID_ID
    if canonic_id is not None:
        ident.phoneInformation.canonicIds.canonicId.add().id = canonic_id
    for number in actions:
        device.supportedActions.append(_action_bytes(number))
    return device


def _rows(*devices: DeviceUpdate_pb2.DeviceMetadata) -> list[dict[str, Any]]:
    listing = DeviceUpdate_pb2.DevicesList()
    for device in devices:
        listing.deviceMetadata.add().CopyFrom(device)
    return decoder.get_devices_with_location(
        listing,
        cache=None,
        phone_id_for=lambda android_id: phone_id_from_android_id(_KEY, android_id),
    )


_PHONE_ROW = phone_id_from_android_id(_KEY, _ANDROID_ID)
# A row without an id makes the list carry a skip reason (dropped candidate).
_DROPPED = {"id": "", "name": "?"}


# ---------------------------------------------------------------------------
# Real coordinator and real button platform
# ---------------------------------------------------------------------------


class _DummyAPI:
    def __init__(self) -> None:
        self.device_list: list[dict[str, Any]] = []
        self.fcm: Any | None = None
        self.list_calls = 0

    async def async_get_basic_device_list(self) -> list[dict[str, Any]]:
        self.list_calls += 1
        return [dict(row) for row in self.device_list]

    def is_push_ready(self) -> bool:
        return True


class _DummyCache:
    def __init__(self) -> None:
        self._store: dict[str, Any] = {}

    async def async_get_cached_value(self, key: str) -> Any:
        return self._store.get(key)

    async def async_set_cached_value(self, key: str, value: Any) -> None:
        self._store[key] = value


class _DummyConfigEntries:
    def async_get_subentries(self, _entry_id: str) -> list[Any]:
        return []


def _make_hass(loop: asyncio.AbstractEventLoop) -> HomeAssistant:
    hass = HomeAssistant()
    hass.loop = loop
    hass.data = {"core.uuid": "test-instance", DOMAIN: {}}
    hass.bus = SimpleNamespace(
        async_listen=lambda *_args, **_kwargs: lambda: None,
        async_listen_once=lambda *_args, **_kwargs: lambda: None,
        async_fire=lambda *_args, **_kwargs: None,
    )
    hass.config_entries = _DummyConfigEntries()
    hass.async_create_task = lambda coro, *, name=None: loop.create_task(
        coro, name=name
    )
    hass.async_run_hass_job = lambda job, *args: getattr(
        job, "target", lambda *_: None
    )(*args)
    hass.verify_event_loop_thread = lambda *_args, **_kwargs: None
    return hass


@pytest.fixture
def poll_api(monkeypatch: pytest.MonkeyPatch) -> list[_DummyAPI]:
    """Patch the coordinator module so each coordinator gets its own API."""
    apis: list[_DummyAPI] = []

    def _new_api(*_args: Any, **_kwargs: Any) -> _DummyAPI:
        api = _DummyAPI()
        apis.append(api)
        return api

    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.main.GoogleFindMyAPI", _new_api
    )
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.GoogleFindMyCoordinator._async_load_stats",
        AsyncMock(return_value=None),
    )
    return apis


class _CapturingRecovery(EntityRecoveryManager):
    """Recovery manager that keeps the button registration for inspection."""

    def register_button_platform(self, **kwargs: Any) -> None:  # type: ignore[override]
        self.button_registration = kwargs


class _Account:
    """One config entry: coordinator, button platform, entity registry."""

    def __init__(
        self,
        hass: HomeAssistant,
        api: _DummyAPI,
        coordinator: Any,
        entry: Any,
        added: list[Any],
    ) -> None:
        self.hass = hass
        self.api = api
        self.coordinator = coordinator
        self.entry = entry
        self.added = added
        self.listeners: list[Any] = []

    def uid(self, device_id: str, action: str) -> str:
        return f"{DOMAIN}_{self.entry.entry_id}_{_SUBENTRY_ID}_{device_id}_{action}"

    @property
    def registry(self) -> Any:
        return er.async_get(self.hass)

    def registered(self, device_id: str) -> set[str]:
        """Return the actions of ``device_id`` with a registry entry."""
        return {
            action
            for action in _ALL
            if self.registry.async_get_entity_id(
                "button", DOMAIN, self.uid(device_id, action)
            )
            is not None
        }

    def record(self, device_id: str, actions: Iterable[str]) -> None:
        """Record buttons as an earlier version of the integration left them."""
        for action in actions:
            uid = self.uid(device_id, action)
            entry = self.registry.record_entity(
                f"button.{uid}",
                platform=DOMAIN,
                unique_id=uid,
                config_entry_id=self.entry.entry_id,
                config_entry_subentry_id=_SUBENTRY_ID,
            )
            entry.device_id = f"registry-device-{device_id}"

    async def cycle(self, *devices: Any, fetch: bool = True) -> None:
        """Run one coordinator cycle, then the listeners as HA does."""
        if devices:
            self.api.device_list = [
                row
                for device in devices
                for row in ([device] if isinstance(device, dict) else _rows(device))
            ]
        if fetch:
            self.coordinator.request_device_list_refresh(
                reason="test", schedule_refresh=False
            )
        await self.coordinator._async_update_data()
        for listener in list(self.listeners):
            listener()


async def _account(
    hass: HomeAssistant,
    apis: list[_DummyAPI],
    *,
    entry_id: str = "entry-sound",
    recovery: bool = False,
) -> _Account:
    from custom_components.googlefindmy.coordinator import (
        FcmStatus,
        GoogleFindMyCoordinator,
    )

    subentry = ConfigSubentry(
        data={"group_key": TRACKER_SUBENTRY_KEY, "features": ("button",)},
        subentry_type="tracker",
        title="Tracker",
        subentry_id=_SUBENTRY_ID,
    )
    entry = make_config_entry(
        entry_id=entry_id,
        options={},
        subentries=types.MappingProxyType({_SUBENTRY_ID: subentry}),
        async_start_reauth=lambda _hass: None,
        async_create_background_task=lambda hass, coro, *, name: hass.async_create_task(
            coro, name=name
        ),
    )
    # ``make_config_entry`` replaces an empty id, so it is set here.
    entry.entry_id = entry_id
    entry.async_on_unload = lambda _callback: None

    coord = GoogleFindMyCoordinator(hass, cache=_DummyCache())
    api = apis[-1]
    coord.config_entry = entry
    coord.async_set_updated_data = Mock()
    coord._async_build_device_snapshot_with_fallbacks = AsyncMock(return_value=[])
    coord._async_start_poll_cycle = AsyncMock()
    coord._ensure_registry_for_devices = lambda *_args, **_kwargs: 0
    coord._schedule_short_retry = lambda *_args, **_kwargs: None
    coord._get_ignored_set = set
    coord._is_fcm_ready_soft = lambda: True
    coord._set_fcm_status(FcmStatus.CONNECTED)
    coord._schedule_stats_persist = lambda: None
    # The platform reads the devices of its subentry; here: the stored list.
    coord.get_subentry_snapshot = lambda key=None, *, feature=None: [
        dict(row) for row in coord._last_device_list
    ]
    coord.is_device_visible_in_subentry = lambda _key, _device_id: True
    coord.stable_subentry_identifier = lambda *, key=None, feature=None: _SUBENTRY_ID

    added: list[Any] = []
    account = _Account(hass, api, coord, entry, added)
    coord.async_add_listener = lambda listener, *_a, **_k: (
        account.listeners.append(listener) or (lambda: None)
    )

    runtime = SimpleNamespace(coordinator=coord)
    if recovery:
        runtime.entity_recovery_manager = _CapturingRecovery(hass, entry, coord)
    entry.runtime_data = runtime

    def _add_entities(entities: Iterable[Any], **_kwargs: Any) -> None:
        for entity in entities:
            entity.hass = hass
            added.append(entity)
            uid = getattr(entity, "unique_id", None)
            if (
                isinstance(uid, str)
                and account.registry.async_get_entity_id("button", DOMAIN, uid) is None
            ):
                account.registry.record_entity(
                    f"button.{uid}",
                    platform=DOMAIN,
                    unique_id=uid,
                    config_entry_id=entry.entry_id,
                    config_entry_subentry_id=_SUBENTRY_ID,
                )

    await button.async_setup_entry(hass, entry, _add_entities)
    return account


def _added_actions(account: _Account, device_id: str) -> list[str]:
    return sorted(
        action
        for entity in account.added
        for action in _ALL
        if getattr(entity, "unique_id", None) == account.uid(device_id, action)
    )


# ---------------------------------------------------------------------------
# Creation
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("device", "row_id"),
    [
        pytest.param(_tracker("cid-tag", (31, 32)), "cid-tag", id="tracker_pair"),
        pytest.param(_phone((1, 5)), _PHONE_ROW, id="phone_pair"),
        pytest.param(
            _tracker("cid-tag", (30, 31, 32)), "cid-tag", id="tracker_pair_with_locate"
        ),
        pytest.param(_phone((31, 32)), _PHONE_ROW, id="canonicless_phone_tracker_pair"),
    ],
)
async def test_complete_pair_creates_both_buttons(
    poll_api: list[_DummyAPI], device: Any, row_id: str
) -> None:
    hass = _make_hass(asyncio.get_running_loop())
    account = await _account(hass, poll_api)
    await account.cycle(device)

    assert _added_actions(account, row_id) == sorted(_ALL)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "first", [pytest.param((32,), id="from_partial"), pytest.param((), id="from_empty")]
)
async def test_buttons_appear_in_the_cycle_the_pair_completes(
    poll_api: list[_DummyAPI], first: tuple[int, ...]
) -> None:
    hass = _make_hass(asyncio.get_running_loop())
    account = await _account(hass, poll_api)

    await account.cycle(_tracker("cid-tag", first))
    assert _added_actions(account, "cid-tag") == ["locate_device"]

    await account.cycle(_tracker("cid-tag", (31, 32)))
    assert _added_actions(account, "cid-tag") == sorted(_ALL)


@pytest.mark.asyncio
async def test_sound_buttons_follow_each_account_list(
    poll_api: list[_DummyAPI],
) -> None:
    hass = _make_hass(asyncio.get_running_loop())
    account_a = await _account(hass, poll_api, entry_id="entry-a")
    account_c = await _account(hass, poll_api, entry_id="entry-c")

    await account_a.cycle(_tracker("cid-shared", (31, 32)))
    await account_c.cycle(_tracker("cid-shared", (30,)))

    assert _added_actions(account_a, "cid-shared") == sorted(_ALL)
    assert _added_actions(account_c, "cid-shared") == ["locate_device"]


# ---------------------------------------------------------------------------
# Existing buttons
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("device", "row_id"),
    [
        pytest.param(_tracker("cid-tag", (30, 31, 32)), "cid-tag", id="tracker"),
        pytest.param(
            _phone((31, 32), canonic_id="cid-phone"), "cid-phone", id="canonic_phone"
        ),
        pytest.param(_phone((1, 5)), _PHONE_ROW, id="canonicless_phone"),
        pytest.param(_tracker("cid-buds", (30,)), "cid-buds", id="earbuds"),
    ],
)
async def test_existing_buttons_keep_their_ids(
    poll_api: list[_DummyAPI], device: Any, row_id: str
) -> None:
    hass = _make_hass(asyncio.get_running_loop())
    account = await _account(hass, poll_api)
    account.record(row_id, _ALL)
    before = {
        entity_id: (entry.unique_id, entry.device_id)
        for entity_id, entry in account.registry.entities.items()
    }

    await account.cycle(device)

    after = {
        entity_id: (entry.unique_id, entry.device_id)
        for entity_id, entry in account.registry.entities.items()
    }
    assert after == before
    if row_id != "cid-buds":
        # The platform attaches all three buttons of a complete pair to the
        # same unique ids. The earbuds keep Locate and their device; their
        # sound buttons are the subject of the removal tests below.
        assert _added_actions(account, row_id) == sorted(_ALL)


@pytest.mark.asyncio
async def test_restart_with_partial_pair_keeps_restored_buttons_unavailable(
    poll_api: list[_DummyAPI],
) -> None:
    hass = _make_hass(asyncio.get_running_loop())
    account = await _account(hass, poll_api)
    account.record("cid-tag", _ALL)

    await account.cycle(_tracker("cid-tag", (32,)))

    assert account.registered("cid-tag") == set(_ALL)
    assert account.coordinator.can_play_sound("cid-tag") is False
    assert account.coordinator.can_stop_sound("cid-tag") is False


# ---------------------------------------------------------------------------
# Removal and return
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_no_sound_action_removes_buttons_after_two_lists(
    poll_api: list[_DummyAPI], caplog: pytest.LogCaptureFixture
) -> None:
    hass = _make_hass(asyncio.get_running_loop())
    account = await _account(hass, poll_api)
    account.record("cid-buds", _ALL)
    caplog.set_level(logging.INFO, logger="custom_components.googlefindmy.button")

    await account.cycle(_tracker("cid-buds", (30,)))
    assert account.registered("cid-buds") == set(_ALL)

    await account.cycle(_tracker("cid-buds", (30,)))
    assert account.registered("cid-buds") == {"locate_device"}

    await account.cycle(_tracker("cid-buds", (30,)))
    assert account.registered("cid-buds") == {"locate_device"}

    removed = [
        record
        for record in caplog.records
        if "sound button(s) without a reported sound action" in record.getMessage()
    ]
    assert len(removed) == 1
    assert removed[0].levelno == logging.INFO
    assert "cid-buds" not in removed[0].getMessage()


@pytest.mark.asyncio
async def test_list_with_a_skip_reason_removes_nothing_and_still_creates(
    poll_api: list[_DummyAPI],
) -> None:
    hass = _make_hass(asyncio.get_running_loop())
    account = await _account(hass, poll_api)
    account.record("cid-buds", _ALL)

    for _ in range(3):
        await account.cycle(
            _tracker("cid-buds", (30,)), _tracker("cid-tag", (31, 32)), _DROPPED
        )

    # The entry without an id keeps the list from counting towards a removal.
    assert account.registered("cid-buds") == set(_ALL)
    assert account.coordinator._sound_button_misses == {}
    # It says nothing about the other devices: their buttons follow their actions.
    assert _added_actions(account, "cid-tag") == sorted(_ALL)


@pytest.mark.asyncio
async def test_cached_lists_do_not_count_misses(poll_api: list[_DummyAPI]) -> None:
    hass = _make_hass(asyncio.get_running_loop())
    account = await _account(hass, poll_api)
    account.record("cid-buds", _ALL)

    await account.cycle(_tracker("cid-buds", (30,)))
    calls = account.api.list_calls
    await account.cycle(fetch=False)
    await account.cycle(fetch=False)

    assert account.api.list_calls == calls
    # The fetched list counted once; the two stored ones did not count.
    assert account.coordinator._sound_button_misses == {"cid-buds": 1}
    assert account.registered("cid-buds") == set(_ALL)


@pytest.mark.asyncio
async def test_returning_sound_action_resets_the_count(
    poll_api: list[_DummyAPI],
) -> None:
    hass = _make_hass(asyncio.get_running_loop())
    account = await _account(hass, poll_api)
    account.record("cid-buds", _ALL)

    await account.cycle(_tracker("cid-buds", (30,)))
    await account.cycle(_tracker("cid-buds", (31,)))
    await account.cycle(_tracker("cid-buds", (30,)))

    assert account.coordinator._sound_button_misses == {"cid-buds": 1}
    assert account.registered("cid-buds") == set(_ALL)


@pytest.mark.asyncio
async def test_buttons_return_with_the_same_entity_id(
    poll_api: list[_DummyAPI],
) -> None:
    hass = _make_hass(asyncio.get_running_loop())
    account = await _account(hass, poll_api)
    account.record("cid-buds", _ALL)
    old = {
        action: account.registry.async_get_entity_id(
            "button", DOMAIN, account.uid("cid-buds", action)
        )
        for action in _SOUND
    }

    await account.cycle(_tracker("cid-buds", (30,)))
    await account.cycle(_tracker("cid-buds", (30,)))
    assert account.registered("cid-buds") == {"locate_device"}

    await account.cycle(_tracker("cid-buds", (31, 32)))

    assert _added_actions(account, "cid-buds") == sorted(_ALL)
    assert {
        action: account.registry.async_get_entity_id(
            "button", DOMAIN, account.uid("cid-buds", action)
        )
        for action in _SOUND
    } == old


@pytest.mark.asyncio
async def test_removal_without_registered_buttons_is_silent(
    poll_api: list[_DummyAPI], caplog: pytest.LogCaptureFixture
) -> None:
    hass = _make_hass(asyncio.get_running_loop())
    account = await _account(hass, poll_api)
    caplog.set_level(logging.INFO, logger="custom_components.googlefindmy.button")
    signal = sound_buttons_removed_signal(account.entry.entry_id)
    sent: list[set[str]] = []
    async_dispatcher_connect(hass, signal, lambda ids: sent.append(set(ids)))

    await account.cycle(_tracker("cid-buds", (30,)))
    await account.cycle(_tracker("cid-buds", (30,)))

    assert sent == [{"cid-buds"}]
    assert account.registered("cid-buds") == {"locate_device"}
    assert "without a reported sound action" not in caplog.text


# ---------------------------------------------------------------------------
# Incomplete input
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_row_without_id_gets_no_button(poll_api: list[_DummyAPI]) -> None:
    hass = _make_hass(asyncio.get_running_loop())
    account = await _account(hass, poll_api)
    account.coordinator.get_subentry_snapshot = lambda key=None, *, feature=None: [
        {"name": "No id"},
        *(dict(row) for row in account.coordinator._last_device_list),
    ]

    await account.cycle(_tracker("cid-tag", (31, 32)))

    device_buttons = [
        entity
        for entity in account.added
        if str(getattr(entity, "unique_id", "")).endswith(_ALL)
    ]
    assert _added_actions(account, "cid-tag") == sorted(_ALL)
    assert len(device_buttons) == len(_ALL)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("entry_id", "expected"),
    [pytest.param("entry-sound", 1, id="with_id"), pytest.param("", 0, id="empty")],
)
async def test_removal_signal_needs_an_entry_id(
    poll_api: list[_DummyAPI],
    monkeypatch: pytest.MonkeyPatch,
    entry_id: str,
    expected: int,
) -> None:
    signals: list[str] = []

    def _connect(_hass: Any, signal: str, _target: Any) -> Any:
        signals.append(signal)
        return lambda: None

    monkeypatch.setattr(button, "async_dispatcher_connect", _connect)
    await _account(_make_hass(asyncio.get_running_loop()), poll_api, entry_id=entry_id)

    assert signals.count(sound_buttons_removed_signal(entry_id)) == expected


# ---------------------------------------------------------------------------
# Recovery
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_recovery_expects_only_locate_without_sound_action(
    poll_api: list[_DummyAPI],
) -> None:
    hass = _make_hass(asyncio.get_running_loop())
    account = await _account(hass, poll_api, recovery=True)
    await account.cycle(_tracker("cid-buds", (30,)), _tracker("cid-tag", (31, 32)))
    # The recovery scope is the first tracker scope the setup resolved.
    recovery = account.entry.runtime_data.entity_recovery_manager
    expected = recovery.button_registration["expected_unique_ids"]()

    assert expected == {
        account.uid("cid-buds", "locate_device"),
        *(account.uid("cid-tag", action) for action in _ALL),
    }
