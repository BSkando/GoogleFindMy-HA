# tests/test_decoder_entry_robustness.py
"""One malformed device entry never breaks the device list.

A phone whose supported actions cannot be read keeps its row (without ring
capabilities), and an Android ID whose comparison raises counts as absent instead
of escaping from the phone predicates. Every value here is synthetic.
"""

from __future__ import annotations

from collections.abc import Callable
from types import SimpleNamespace
from typing import Any

import pytest

from custom_components.googlefindmy.const import PHONE_ID_PREFIX
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2, decoder

_ANDROID_ID = 1_234_567_890_123_456_789


@pytest.fixture(autouse=True)
def _reset_decoder_state() -> None:
    decoder._reset_canonicless_warning_state()


def _outcome(func: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
    """Call ``func`` and return its result, or the raised exception as a value."""
    try:
        return func(*args, **kwargs)
    except Exception as err:  # noqa: BLE001 - the test inspects the failure as a value
        return err


def _action_bytes(number: int) -> bytes:
    action = DeviceUpdate_pb2.DeviceMetadata.SupportedActions()
    getattr(action.type, f"phoneActionField{number}").SetInParent()
    return action.SerializeToString()


def _phone_without_canonic_id(name: str) -> DeviceUpdate_pb2.DeviceMetadata:
    device = DeviceUpdate_pb2.DeviceMetadata()
    device.userDefinedDeviceName = name
    ident = device.identifierInformation
    ident.type = DeviceUpdate_pb2.IDENTIFIER_ANDROID
    ident.phoneInformation.phoneInformationField1 = _ANDROID_ID
    for number in (1, 4, 5):
        device.supportedActions.append(_action_bytes(number))
    return device


def _tracker(name: str, canonic_id: str) -> DeviceUpdate_pb2.DeviceMetadata:
    device = DeviceUpdate_pb2.DeviceMetadata()
    device.userDefinedDeviceName = name
    device.identifierInformation.type = DeviceUpdate_pb2.IDENTIFIER_SPOT
    device.identifierInformation.canonicIds.canonicId.add().id = canonic_id
    return device


def _listing(*devices: DeviceUpdate_pb2.DeviceMetadata) -> DeviceUpdate_pb2.DevicesList:
    listing = DeviceUpdate_pb2.DevicesList()
    for device in devices:
        listing.deviceMetadata.add().CopyFrom(device)
    return listing


def _phone_id_for(android_id: int) -> str:
    return f"{PHONE_ID_PREFIX}{android_id % 97:032x}"


class _HostileInt(int):
    """An ``int`` whose comparisons raise, as a broken proto runtime might."""

    def __eq__(self, other: object) -> bool:
        raise RuntimeError("comparison not available")

    def __ne__(self, other: object) -> bool:
        raise RuntimeError("comparison not available")

    __hash__ = int.__hash__


def _hostile_phone(*, canonic_id: str | None) -> SimpleNamespace:
    """A phone entry double whose Android ID is a ``_HostileInt``."""
    phone_ids = [SimpleNamespace(id=canonic_id)] if canonic_id else []
    return SimpleNamespace(
        identifierInformation=SimpleNamespace(
            type=DeviceUpdate_pb2.IDENTIFIER_ANDROID,
            phoneInformation=SimpleNamespace(
                canonicIds=SimpleNamespace(canonicId=phone_ids),
                phoneInformationField1=_HostileInt(_ANDROID_ID),
            ),
            canonicIds=SimpleNamespace(canonicId=[]),
        ),
        supportedActions=[_action_bytes(4)],
    )


def test_malformed_supported_actions_do_not_break_the_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _broken(_device: Any) -> frozenset[int]:
        raise RuntimeError("supported actions not readable")

    monkeypatch.setattr(decoder, "supported_action_numbers", _broken)
    rows = _outcome(
        decoder.get_devices_with_location,
        _listing(_phone_without_canonic_id("Phone"), _tracker("Tag", "cid-tag")),
        emit_canonicless_diagnostics=True,
        phone_id_for=_phone_id_for,
    )
    assert not isinstance(rows, BaseException), type(rows).__name__
    assert isinstance(rows, list)
    by_name = {row["name"]: row for row in rows}
    assert set(by_name) == {"Phone", "Tag"}
    assert by_name["Tag"]["id"] == "cid-tag"
    phone = by_name["Phone"]
    assert phone["id"].startswith(PHONE_ID_PREFIX)
    assert phone["can_ring"] is False
    assert phone["can_stop_ring"] is False


def test_malformed_supported_actions_on_a_tracker_keep_the_list(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Trackers read their actions too (sound pair rule): a failure costs the
    actions of the entry, never its row or the rest of the list."""

    def _broken(_device: Any) -> frozenset[int]:
        raise RuntimeError("supported actions not readable")

    monkeypatch.setattr(decoder, "supported_action_numbers", _broken)
    rows = _outcome(
        decoder.get_devices_with_location,
        _listing(_tracker("Tag", "cid-tag"), _tracker("Keys", "cid-keys")),
    )
    assert not isinstance(rows, BaseException), type(rows).__name__
    assert [row["id"] for row in rows] == ["cid-tag", "cid-keys"]
    for row in rows:
        assert row.get("supported_actions") == ()
        assert row.get("can_ring") is False
        assert row.get("can_stop_ring") is False


def test_owned_phone_target_survives_hostile_int_subtype() -> None:
    result = _outcome(decoder.owned_phone_target, _hostile_phone(canonic_id="cid-1"))
    assert not isinstance(result, BaseException), type(result).__name__
    assert result is None


def test_canonicless_android_id_survives_hostile_int_subtype() -> None:
    result = _outcome(decoder.canonicless_android_id, _hostile_phone(canonic_id=None))
    assert not isinstance(result, BaseException), type(result).__name__
    assert result is None
