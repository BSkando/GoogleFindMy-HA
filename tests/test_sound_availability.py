# tests/test_sound_availability.py
"""Availability of Play and Stop under the sound pair rule.

The coordinator reads the actions of a fetched list that is not empty
(``_sound_actions_valid``) and offers Play and Stop only for a complete pair.
Half a pair, an empty or unparsable action list, a fetch that raises and an
empty answer leave the buttons unavailable. An entry without a usable id does
not touch the other devices, and a running fetch changes nothing. The push
cooldown blocks Play but not Stop. Every value here is synthetic.

The poll harness (``_DummyAPI`` to ``_coordinator``) is taken over from
``tests/test_device_tracker_entity_picture.py``: test modules do not import
each other's fixtures.
"""

from __future__ import annotations

import asyncio
import importlib
import time
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, Mock

import pytest
from homeassistant.helpers.update_coordinator import UpdateFailed

from custom_components.googlefindmy.const import DOMAIN
from custom_components.googlefindmy.phone_identity import phone_id_from_android_id
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2, decoder
from tests.helpers.config_entries_stub import make_config_entry
from tests.helpers.locate_mixin_stub import LocateStub

_KEY = bytes(range(32))
_ANDROID_ID = 0x0A1B2C3D4E5F6071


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


def _phone(actions: tuple[int, ...]) -> DeviceUpdate_pb2.DeviceMetadata:
    """A phone listed without a canonical ID."""
    device = DeviceUpdate_pb2.DeviceMetadata()
    device.userDefinedDeviceName = "Phone"
    ident = device.identifierInformation
    ident.type = DeviceUpdate_pb2.IDENTIFIER_ANDROID
    ident.phoneInformation.phoneInformationField1 = _ANDROID_ID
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


# ---------------------------------------------------------------------------
# Rows and the coordinator rule without a poll
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("device", "row_id"),
    [
        pytest.param(_phone((1,)), _PHONE_ROW, id="phone_only_action_1"),
        pytest.param(_tracker("cid-32", (32,)), "cid-32", id="tracker_only_action_32"),
    ],
)
def test_partial_pair_row_cannot_ring_or_stop(
    device: DeviceUpdate_pb2.DeviceMetadata, row_id: str
) -> None:
    (row,) = _rows(device)
    assert row["id"] == row_id
    assert row.get("can_ring") is False
    assert row.get("can_stop_ring") is False


def test_partial_pair_cannot_play_or_stop() -> None:
    coord = LocateStub()
    coord._device_caps["dev-1"] = {"can_ring": False, "supported_actions": (1,)}
    coord._sound_actions_valid = True

    assert coord.can_play_sound("dev-1") is False
    assert coord.can_stop_sound("dev-1") is False


def test_empty_actions_are_unknown() -> None:
    coord = LocateStub()
    coord._device_caps["dev-1"] = {"can_ring": False, "supported_actions": ()}
    coord._sound_actions_valid = True

    assert coord.can_stop_sound("dev-1") is False
    assert coord.can_play_sound("dev-1") is False
    assert coord.sound_pair_state("dev-1") == "unknown"


def test_unparsable_actions_are_unknown() -> None:
    device = _tracker("cid-garbage", ())
    device.supportedActions.append(b"\xff\xff\xff")
    (row,) = _rows(device)

    assert row.get("supported_actions") == ()
    assert row.get("can_ring") is False
    # Imported here: the module is new, and the pins of this file must load
    # without it (red/green probes against the previous commit).
    from custom_components.googlefindmy.sound_pair import pair_state

    assert pair_state(row.get("supported_actions")) == "unknown"


def test_absent_device_has_both_buttons_unavailable() -> None:
    coord = LocateStub()
    coord._device_caps["dev-1"] = {
        "can_ring": True,
        "can_stop_ring": True,
        "supported_actions": (31, 32),
    }
    coord._sound_actions_valid = True
    coord.is_device_present = lambda _device_id: False
    button_module = importlib.import_module("custom_components.googlefindmy.button")

    def _button(base: type) -> Any:
        class _Button(base):  # type: ignore[misc, valid-type]
            device_id = "dev-1"

            def device_label(self) -> str:
                return "Tag"

            def coordinator_has_device(self) -> bool:
                return True

        button = _Button.__new__(_Button)
        cast(Any, button).coordinator = coord
        return button

    play = _button(button_module.GoogleFindMyPlaySoundButton)
    stop = _button(button_module.GoogleFindMyStopSoundButton)

    assert play.available is False
    assert stop.available is False


# ---------------------------------------------------------------------------
# Through the real coordinator poll
# ---------------------------------------------------------------------------


class _DummyAPI:
    def __init__(self) -> None:
        self.device_list: list[dict[str, Any]] = []
        self.error: Exception | None = None
        self.fcm: Any | None = None
        self.list_calls = 0
        self.push_ready = True
        self.during_fetch: Callable[[], None] | None = None

    async def async_get_basic_device_list(self) -> list[dict[str, Any]]:
        self.list_calls += 1
        if self.during_fetch is not None:
            self.during_fetch()
        if self.error is not None:
            raise self.error
        return [dict(row) for row in self.device_list]

    def is_push_ready(self) -> bool:
        return self.push_ready


class _DummyCache:
    def __init__(self) -> None:
        self._store: dict[str, Any] = {}

    async def async_get_cached_value(self, key: str) -> Any:
        return self._store.get(key)

    async def async_set_cached_value(self, key: str, value: Any) -> None:
        self._store[key] = value


def _poll_entry() -> Any:
    return make_config_entry(
        entry_id="entry-sound",
        options={},
        async_start_reauth=lambda _hass: None,
        async_create_background_task=lambda hass, coro, *, name: hass.async_create_task(
            coro, name=name
        ),
    )


class _DummyConfigEntries:
    def async_get_subentries(self, _entry_id: str) -> list[Any]:
        return []


class _DummyHass:
    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.bus = SimpleNamespace(async_fire=lambda *_a, **_k: None)
        self.config_entries = _DummyConfigEntries()
        self.data: dict[str, dict[str, Any]] = {DOMAIN: {}}

    def async_create_task(self, coro: Any, *, name: str | None = None) -> Any:
        return self.loop.create_task(coro, name=name)


@pytest.fixture
def poll_coordinator(monkeypatch: pytest.MonkeyPatch) -> _DummyAPI:
    """Patch the coordinator module so it builds over ``_DummyAPI``."""
    api = _DummyAPI()
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.main.GoogleFindMyAPI",
        lambda *_a, **_k: api,
    )
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.GoogleFindMyCoordinator._async_load_stats",
        AsyncMock(return_value=None),
    )
    return api


def _coordinator() -> Any:
    """Build a coordinator on the running test loop (pytest-asyncio)."""
    from custom_components.googlefindmy.coordinator import (
        FcmStatus,
        GoogleFindMyCoordinator,
    )

    coord = GoogleFindMyCoordinator(
        _DummyHass(asyncio.get_running_loop()), cache=_DummyCache()
    )
    coord.config_entry = _poll_entry()
    coord.async_set_updated_data = Mock()
    coord._async_build_device_snapshot_with_fallbacks = AsyncMock(return_value=[])
    coord._async_start_poll_cycle = AsyncMock()
    coord._ensure_registry_for_devices = lambda *_args, **_kwargs: 0
    coord._schedule_short_retry = lambda *_args, **_kwargs: None
    coord._get_ignored_set = set
    coord._is_fcm_ready_soft = lambda: True
    coord._set_fcm_status(FcmStatus.CONNECTED)
    # No debounced stats writer: it would outlive the test as a pending task.
    coord._schedule_stats_persist = lambda: None
    return coord


async def _refetch(coord: Any) -> None:
    """Run one cycle that fetches the list instead of serving the stored one."""
    coord.request_device_list_refresh(reason="test", schedule_refresh=False)
    await coord._async_update_data()


@pytest.mark.asyncio
async def test_failed_list_fetch_makes_sound_unknown(
    poll_coordinator: _DummyAPI,
) -> None:
    api = poll_coordinator
    coord = _coordinator()
    api.device_list = _rows(_tracker("cid-tag", (31, 32)))
    await coord._async_update_data()
    assert coord.can_stop_sound("cid-tag") is True

    api.error = RuntimeError("list fetch failed")
    calls_before = api.list_calls
    with pytest.raises(UpdateFailed):
        await _refetch(coord)
    assert api.list_calls == calls_before + 1

    assert coord.can_stop_sound("cid-tag") is False
    assert coord.can_play_sound("cid-tag") is False
    assert coord.sound_pair_state("cid-tag") == "unknown"


@pytest.mark.asyncio
@pytest.mark.parametrize("reason", ["dropped_candidates", "canonicless_warn"])
async def test_entry_without_id_keeps_the_sound_of_the_other_devices(
    poll_coordinator: _DummyAPI, reason: str
) -> None:
    """One permanently incomplete entry must not silence the whole account."""
    api = poll_coordinator
    coord = _coordinator()
    api.device_list = _rows(_tracker("cid-tag", (31, 32)))
    if reason == "dropped_candidates":
        api.device_list.append({"id": "", "name": "?"})
    else:
        coord._refresh_canonicless_drop_stats = lambda _entry_id: (
            coord.stats.__setitem__("canonicless_drop_warn", 1)
        )

    for _ in range(3):
        await _refetch(coord)
        assert coord.sound_pair_state("cid-tag") == "complete"
        assert coord.can_play_sound("cid-tag") is True
        assert coord.can_stop_sound("cid-tag") is True


@pytest.mark.asyncio
async def test_running_fetch_keeps_play_and_stop(poll_coordinator: _DummyAPI) -> None:
    api = poll_coordinator
    coord = _coordinator()
    api.device_list = _rows(_tracker("cid-tag", (31, 32)))
    await coord._async_update_data()

    seen: list[tuple[bool, bool]] = []
    api.during_fetch = lambda: seen.append(
        (coord.can_play_sound("cid-tag"), coord.can_stop_sound("cid-tag"))
    )
    await _refetch(coord)

    assert seen == [(True, True)]


@pytest.mark.asyncio
async def test_empty_answer_makes_sound_unknown(poll_coordinator: _DummyAPI) -> None:
    api = poll_coordinator
    coord = _coordinator()
    api.device_list = _rows(_tracker("cid-tag", (31, 32)))
    await coord._async_update_data()
    api.device_list = []
    await _refetch(coord)

    assert coord.sound_pair_state("cid-tag") == "unknown"
    assert coord.can_stop_sound("cid-tag") is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("device", "row_id"),
    [
        pytest.param(_tracker("cid-tag", (31, 32)), "cid-tag", id="tracker"),
        pytest.param(_phone((1, 5)), _PHONE_ROW, id="phone"),
    ],
)
async def test_cooldown_blocks_play_but_not_stop_after_a_real_poll(
    poll_coordinator: _DummyAPI,
    device: DeviceUpdate_pb2.DeviceMetadata,
    row_id: str,
) -> None:
    api = poll_coordinator
    coord = _coordinator()
    api.device_list = _rows(device)
    await coord._async_update_data()

    api.push_ready = False
    coord._push_cooldown_until = time.monotonic() + 90

    assert coord.can_play_sound(row_id) is False
    assert coord.can_stop_sound(row_id) is True
