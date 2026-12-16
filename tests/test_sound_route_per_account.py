# tests/test_sound_route_per_account.py
"""The route of a sound request follows the actions each list reports.

One phone can report different actions in two accounts: in account A it
lists the tracker pair {31, 32}, in account B the phone pair {1, 5}. The API
reads the latest list of its own account (``_sound_actions``) and sends the
matching pair; it sends nothing when no pair has a path. An ``aphone-``
row never takes the tracker path. Without a processed list the former
route by id class stays. Every Android ID and key here is synthetic.
"""

from __future__ import annotations

import logging
from typing import Any, cast

import pytest

from custom_components.googlefindmy import api as api_module
from custom_components.googlefindmy.api import (
    GoogleFindMyAPI,
    SoundDispatchOutcome,
)
from custom_components.googlefindmy.phone_identity import phone_id_from_android_id
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2, decoder
from tests import test_phone_ring_paths as ring

pytestmark = pytest.mark.asyncio

_KEY = bytes(range(32))
_NO_PATH = "Sound not sent: no path for the reported actions"
_ACCOUNT_A = (2, 4, 6, 7, 13, 14, 31, 32)
_ACCOUNT_B = (1, 2, 4, 5, 6, 7, 13, 14)


@pytest.fixture(autouse=True)
def _reset_decoder_state() -> None:
    decoder._reset_canonicless_warning_state()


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
    ident.phoneInformation.phoneInformationField1 = ring._ANDROID_ID
    if canonic_id is not None:
        ident.phoneInformation.canonicIds.canonicId.add().id = canonic_id
    for number in actions:
        device.supportedActions.append(_action_bytes(number))
    return device


def _listing(*devices: DeviceUpdate_pb2.DeviceMetadata) -> str:
    listing = DeviceUpdate_pb2.DevicesList()
    for device in devices:
        listing.deviceMetadata.add().CopyFrom(device)
    return listing.SerializeToString().hex()


_PHONE_ROW = phone_id_from_android_id(_KEY, ring._ANDROID_ID)


def _listing_api(monkeypatch: pytest.MonkeyPatch) -> tuple[GoogleFindMyAPI, ring._Wire]:
    """An API that processes lists like the poll does, over a recording wire."""
    wire = ring._Wire()
    ring._install_wire(monkeypatch, wire)
    api = ring._api(monkeypatch, ring._Receiver())
    api._phone_targets.clear()
    api._phone_id_key = _KEY
    cache = cast(Any, api)._cache
    monkeypatch.setattr(api, "_decoder_token_cache", lambda: cache)
    return api, wire


def _sent(wire: ring._Wire) -> list[list[int]]:
    return [
        ring._raw_fields(ring._decode(p).action.SerializeToString())
        for p in wire.payloads
    ]


async def _press(api: GoogleFindMyAPI, device_id: str, kind: str) -> Any:
    if kind == "play":
        return (await api.async_play_sound(device_id)).outcome
    return await api.async_stop_sound(device_id, None)


@pytest.mark.parametrize(
    ("make_device", "device_id", "expected"),
    [
        pytest.param(
            lambda: _tracker("cid-account-a", _ACCOUNT_A),
            "cid-account-a",
            [[31], [32]],
            id="account_a_tracker",
        ),
        pytest.param(
            lambda: _phone(_ACCOUNT_B),
            _PHONE_ROW,
            [[1], [5]],
            id="account_b_phone",
        ),
        pytest.param(
            lambda: _tracker("cid-account-c", (30,)),
            "cid-account-c",
            [],
            id="account_c_nothing",
        ),
    ],
)
async def test_sound_follows_each_account_list(
    monkeypatch: pytest.MonkeyPatch,
    make_device: Any,
    device_id: str,
    expected: list[list[int]],
) -> None:
    api, wire = _listing_api(monkeypatch)
    api._process_device_list_response(_listing(make_device()))

    play = await _press(api, device_id, "play")
    stop = await _press(api, device_id, "stop")

    assert _sent(wire) == expected
    if not expected:
        assert play is SoundDispatchOutcome.NOT_SENT
        assert stop is SoundDispatchOutcome.NOT_SENT


@pytest.mark.parametrize(
    ("kind", "action"),
    [pytest.param("play", 1, id="play"), pytest.param("stop", 5, id="stop")],
)
async def test_both_pairs_send_the_phone_actions(
    monkeypatch: pytest.MonkeyPatch, kind: str, action: int
) -> None:
    api, wire = _listing_api(monkeypatch)
    api._process_device_list_response(_listing(_phone((1, 5, 31, 32))))

    await _press(api, _PHONE_ROW, kind)

    assert _sent(wire) == [[action]]


async def test_phone_pair_without_target_sends_nothing(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    api, wire = _listing_api(monkeypatch)
    api._process_device_list_response(_listing(_phone((1, 5))))
    api._phone_targets.pop(_PHONE_ROW)

    with caplog.at_level(logging.DEBUG, logger=api_module.__name__):
        outcome = await _press(api, _PHONE_ROW, "play")

    assert outcome is SoundDispatchOutcome.NOT_SENT
    assert wire.payloads == []
    assert caplog.text.count(_NO_PATH) == 1


async def test_phone_without_canonic_id_and_only_tracker_pair_sends_nothing(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    api, wire = _listing_api(monkeypatch)
    api._process_device_list_response(_listing(_phone((31, 32))))
    assert _PHONE_ROW in api._phone_targets

    with caplog.at_level(logging.DEBUG, logger=api_module.__name__):
        outcome = await _press(api, _PHONE_ROW, "play")

    assert outcome is SoundDispatchOutcome.NOT_SENT
    assert wire.payloads == []
    assert caplog.text.count(_NO_PATH) == 1


async def test_canonic_phone_without_target_falls_back_to_tracker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No action 4, so no target in ``_phone_targets``: the tracker pair goes."""
    api, wire = _listing_api(monkeypatch)
    api._process_device_list_response(
        _listing(_phone((1, 5, 31, 32), canonic_id="cid-own"))
    )
    assert "cid-own" not in api._phone_targets

    await _press(api, "cid-own", "play")

    assert _sent(wire) == [[31]]


async def test_next_press_follows_a_changed_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """List K, then a list with both pairs: the next press takes the phone pair."""
    api, wire = _listing_api(monkeypatch)
    api._process_device_list_response(
        _listing(_phone((4, 31, 32), canonic_id="cid-own"))
    )
    assert "cid-own" in api._phone_targets
    await _press(api, "cid-own", "play")

    api._process_device_list_response(
        _listing(_phone((1, 4, 5, 31, 32), canonic_id="cid-own"))
    )
    await _press(api, "cid-own", "play")

    assert _sent(wire) == [[31], [1]]


@pytest.mark.parametrize(
    ("device_id", "action"),
    [
        pytest.param(ring._PHONE, 1, id="phone"),
        pytest.param(ring._TRACKER, 31, id="tracker"),
    ],
)
async def test_without_a_list_the_former_route_stays(
    monkeypatch: pytest.MonkeyPatch, device_id: str, action: int
) -> None:
    wire = ring._Wire()
    ring._install_wire(monkeypatch, wire)
    api = ring._api(monkeypatch, ring._Receiver())
    assert getattr(api, "_sound_actions", None) is None

    await _press(api, device_id, "play")

    assert _sent(wire) == [[action]]
