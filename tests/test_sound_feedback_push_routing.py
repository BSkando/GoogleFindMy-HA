# tests/test_sound_feedback_push_routing.py
"""The push receiver feeds sound acknowledgements into the ring sessions (AP10).

Push 3 after an own Play Sound carries the outer field 1 with inner field 3 of
length 3, push 3 after an own Stop Sound the outer field 2 with inner field 3
of length 0 (measured, EE-76). The receiver hands such a push to the
coordinator of the channel's config entry before the locate-callback branch,
so a push 3 is not lost while a locate for the same device is running (P1,
EE-17). The feed is best effort: it never breaks the push path, it only reads
the coordinators of the entry whose channel delivered the push (R-15), and it
costs no executor job while no listening window is open.

The pushes are real ``DeviceUpdate`` messages; the inner bytes are the shapes
pinned in ``tests/test_sound_action_feedback.py`` (synthetic payload bytes,
measured wire shapes), none is copied from a live push.
"""

from __future__ import annotations

import base64
import logging
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from custom_components.googlefindmy.Auth import fcm_receiver_ha
from custom_components.googlefindmy.Auth.fcm_receiver_ha import FcmReceiverHA
from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.coordinator.ring_sessions import RingEvent
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2
from tests.helpers.config_entries_stub import make_config_entry

_DEVICE = "tracker-canonic-0123456789"
_PLAY = "0f1e2d3c-play-0000-0000-000000000001"
_STOP = "9a8b7c6d-stop-0000-0000-000000000002"
_ENTRY = "entry-1"
_OTHER_ENTRY = "entry-2"

# Inner fields, same shapes as tests/test_sound_action_feedback.py.
_I1 = "0a02a5a5"  # field 1, length 2: accepted (push 1)
_I3_START = "1a03a5a5a5"  # field 3, length 3: start executed (push 3)
_I3_STOP = "1a00"  # field 3, length 0: stop executed (push 3)


def _push_hex(request_uuid: str, outer: dict[int, str]) -> str:
    """Return a ``DeviceUpdate`` with canonical ID, request UUID and outer field."""
    update = DeviceUpdate_pb2.DeviceUpdate()
    update.fcmMetadata.requestUuid = request_uuid
    ids = update.deviceMetadata.identifierInformation.canonicIds
    ids.canonicId.add().id = _DEVICE
    location = update.deviceMetadata.information.locationInformation
    if 1 in outer:
        location.locationInformationField1 = bytes.fromhex(outer[1])
    if 2 in outer:
        location.locationInformationField2 = bytes.fromhex(outer[2])
    return update.SerializeToString().hex()


def _payload(hex_string: str, *, token: str | None = None) -> dict[str, Any]:
    envelope: dict[str, Any] = {
        "data": {
            "com.google.android.apps.adm.FCM_PAYLOAD": base64.b64encode(
                bytes.fromhex(hex_string)
            ).decode("ascii")
        }
    }
    if token is not None:
        envelope["to"] = token
    return envelope


def _coordinator(entry_id: str) -> Any:
    coordinator: Any = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    coordinator.config_entry = make_config_entry(entry_id=entry_id, options={})
    coordinator._sound_request_uuids = {}
    coordinator._sound_request_timestamps = {}
    return coordinator


def _events(coordinator: Any) -> list[RingEvent]:
    seen: list[RingEvent] = []
    coordinator.subscribe_ring_events(_DEVICE, seen.append)
    return seen


def _receiver(*coordinators: Any) -> tuple[FcmReceiverHA, AsyncMock]:
    receiver = FcmReceiverHA()
    receiver.coordinators = list(coordinators)
    background = AsyncMock()
    receiver._process_background_update = background  # type: ignore[method-assign]
    return receiver, background


def _open_play(coordinator: Any) -> None:
    coordinator._ring_sessions().note_play(
        _DEVICE, _PLAY, accepted=True, accepted_at=time.monotonic()
    )


@pytest.mark.asyncio
async def test_push3_reaches_ring_sessions_without_locate() -> None:
    coordinator = _coordinator(_ENTRY)
    _open_play(coordinator)
    events = _events(coordinator)
    receiver, background = _receiver(coordinator)

    # Push 1 alone (accepted, not executed) emits nothing.
    await receiver._handle_notification_async(
        _ENTRY, _payload(_push_hex(_PLAY, {1: _I1}))
    )
    assert events == []

    await receiver._handle_notification_async(
        _ENTRY, _payload(_push_hex(_PLAY, {1: _I3_START}))
    )

    assert [(e.kind, e.device_id, e.request_id) for e in events] == [
        ("ring_start_confirmed", _DEVICE, _PLAY[:8])
    ]
    # The push still takes the normal background path afterwards.
    assert background.await_count == 2


@pytest.mark.asyncio
async def test_push3_reaches_ring_sessions_while_locate_callback_registered() -> None:
    coordinator = _coordinator(_ENTRY)
    _open_play(coordinator)
    events = _events(coordinator)
    receiver, background = _receiver(coordinator)
    seen_by_locate: list[tuple[str, str]] = []
    receiver.location_update_callbacks[_DEVICE] = lambda cid, hx: seen_by_locate.append(
        (cid, hx)
    )
    hex_string = _push_hex(_PLAY, {1: _I3_START})

    await receiver._handle_notification_async(_ENTRY, _payload(hex_string))

    assert [e.kind for e in events] == ["ring_start_confirmed"]
    assert seen_by_locate == [(_DEVICE, hex_string)]
    background.assert_not_awaited()


@pytest.mark.asyncio
async def test_callback_read_before_feed_keeps_the_locate_route() -> None:
    """A locate that unregisters during the feed still gets the push (CA-7)."""

    coordinator = _coordinator(_ENTRY)
    _open_play(coordinator)
    receiver, background = _receiver(coordinator)
    seen_by_locate: list[str] = []
    receiver.location_update_callbacks[_DEVICE] = lambda cid, _hx: (
        seen_by_locate.append(cid)
    )
    original_note = coordinator.note_sound_feedback

    def _note_and_unregister(*args: Any) -> bool:
        receiver.location_update_callbacks.pop(_DEVICE, None)
        return bool(original_note(*args))

    coordinator.note_sound_feedback = _note_and_unregister

    await receiver._handle_notification_async(
        _ENTRY, _payload(_push_hex(_PLAY, {1: _I3_START}))
    )

    assert seen_by_locate == [_DEVICE]
    background.assert_not_awaited()


@pytest.mark.asyncio
async def test_stop_push_reaches_ring_sessions() -> None:
    coordinator = _coordinator(_ENTRY)
    coordinator._ring_sessions().note_stop_sent(_DEVICE, _STOP)
    events = _events(coordinator)
    receiver, _background = _receiver(coordinator)

    # Push 1 of the stop (accepted only) emits nothing.
    await receiver._handle_notification_async(
        _ENTRY, _payload(_push_hex(_STOP, {2: _I1}))
    )
    assert events == []

    await receiver._handle_notification_async(
        _ENTRY, _payload(_push_hex(_STOP, {2: _I3_STOP}))
    )
    # A repeated push 3 of the same ID emits nothing more.
    await receiver._handle_notification_async(
        _ENTRY, _payload(_push_hex(_STOP, {2: _I3_STOP}))
    )

    assert [(e.kind, e.request_id) for e in events] == [
        ("stop_reached_tracker", _STOP[:8])
    ]
    assert events[0].seconds_since_sent is not None


@pytest.mark.asyncio
async def test_feedback_ignored_for_other_entry_channel() -> None:
    """Only the channel's entry is asked, even when routing reaches another one."""

    other = _coordinator(_OTHER_ENTRY)
    other._ring_sessions().note_stop_sent(_DEVICE, _STOP)
    events = _events(other)
    receiver, background = _receiver(other)
    # Token routing names the other entry as target; the feed must not follow.
    receiver._token_to_entries["push-token"] = {_OTHER_ENTRY}

    await receiver._handle_notification_async(
        _ENTRY, _payload(_push_hex(_STOP, {2: _I3_STOP}), token="push-token")
    )

    assert events == []
    assert other._ring_sessions().expects_feedback(_DEVICE) is True
    background.assert_awaited_once()
    assert background.await_args is not None
    assert background.await_args.args[3] == {_OTHER_ENTRY}


@pytest.mark.asyncio
async def test_feedback_errors_never_break_push_path(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    broken = MagicMock()
    broken.config_entry = make_config_entry(entry_id=_ENTRY, options={})
    broken.is_ignored = MagicMock(return_value=False)
    broken.expects_sound_feedback = MagicMock(return_value=True)
    broken.note_sound_feedback = MagicMock(side_effect=RuntimeError(_PLAY))
    receiver, background = _receiver(broken)
    seen_by_locate: list[str] = []
    hex_string = _push_hex(_PLAY, {1: _I3_START})
    caplog.set_level(logging.DEBUG)

    # Coordinator raises: the background path still runs.
    await receiver._handle_notification_async(_ENTRY, _payload(hex_string))
    background.assert_awaited_once()
    broken.note_sound_feedback.assert_called_once()

    # Decoder helper raises: the locate callback still gets the push.
    monkeypatch.setattr(
        fcm_receiver_ha.decoder_module,
        "sound_action_feedback_of",
        MagicMock(side_effect=ValueError("bad")),
    )
    receiver.location_update_callbacks[_DEVICE] = lambda cid, _hx: (
        seen_by_locate.append(cid)
    )
    await receiver._handle_notification_async(_ENTRY, _payload(hex_string))
    assert seen_by_locate == [_DEVICE]

    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]
    text = caplog.text
    assert _PLAY not in text
    assert _DEVICE not in text
    assert hex_string not in text


@pytest.mark.asyncio
async def test_no_extra_parse_when_no_feedback_expected(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    coordinator = _coordinator(_ENTRY)
    events = _events(coordinator)
    receiver, _background = _receiver(coordinator)
    executor_calls: list[str] = []
    original = fcm_receiver_ha._call_in_executor

    async def _counting(func: Any, /, *args: Any, **kwargs: Any) -> Any:
        executor_calls.append(getattr(func, "__name__", repr(func)))
        return await original(func, *args, **kwargs)

    monkeypatch.setattr(fcm_receiver_ha, "_call_in_executor", _counting)
    hex_string = _push_hex(_STOP, {2: _I3_STOP})

    # No listening window: only the canonical-ID parse of today.
    await receiver._handle_notification_async(_ENTRY, _payload(hex_string))
    assert executor_calls == ["_extract_canonic_id_from_response"]
    assert events == []

    # Window open: exactly one extra parse, and the push becomes an event.
    executor_calls.clear()
    coordinator._ring_sessions().note_stop_sent(_DEVICE, _STOP)
    await receiver._handle_notification_async(_ENTRY, _payload(hex_string))
    assert executor_calls == [
        "_extract_canonic_id_from_response",
        "parse_device_update_protobuf",
    ]
    assert [e.kind for e in events] == ["stop_reached_tracker"]


@pytest.mark.asyncio
async def test_feed_skips_a_push_without_request_uuid(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    coordinator = _coordinator(_ENTRY)
    coordinator._ring_sessions().note_stop_sent(_DEVICE, _STOP)
    events = _events(coordinator)
    receiver, _background = _receiver(coordinator)
    feedback_of = MagicMock(
        wraps=fcm_receiver_ha.decoder_module.sound_action_feedback_of
    )
    monkeypatch.setattr(
        fcm_receiver_ha.decoder_module, "sound_action_feedback_of", feedback_of
    )

    await receiver._handle_notification_async(
        _ENTRY, _payload(_push_hex("", {2: _I3_STOP}))
    )
    # A push without any outer field is no acknowledgement.
    await receiver._handle_notification_async(_ENTRY, _payload(_push_hex(_STOP, {})))

    assert events == []
    # Both pushes were parsed and read once each, and neither was fed.
    assert feedback_of.call_count == 2


def test_coordinator_expects_sound_feedback_reads_ring_sessions() -> None:
    coordinator = _coordinator(_ENTRY)

    assert coordinator.expects_sound_feedback(_DEVICE) is False
    coordinator._ring_sessions().note_stop_sent(_DEVICE, _STOP)
    assert coordinator.expects_sound_feedback(_DEVICE) is True
    assert coordinator.expects_sound_feedback("another-device") is False


def test_coordinator_expects_sound_feedback_never_raises(
    caplog: pytest.LogCaptureFixture,
) -> None:
    coordinator = _coordinator(_ENTRY)
    sessions = MagicMock()
    sessions.expects_feedback = MagicMock(side_effect=RuntimeError(_DEVICE))
    coordinator._ring_sessions_store = sessions
    caplog.set_level(logging.DEBUG)

    assert coordinator.expects_sound_feedback(_DEVICE) is False
    assert _DEVICE not in caplog.text
