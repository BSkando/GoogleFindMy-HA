# tests/test_fcm_receiver_anchor.py
"""A push anchors the tracker's poll schedule only if it carries a location.

The receiver decides, because ``push_updated`` sees only device ids. The
decision reads the whole decoded answer, not the best record kept for the
display: a semantic row with a newer ``last_seen`` can win that record over a
coordinate. The flag travels next to the pending payload, keyed like it, and
is joined by OR within one debounce window: the window keeps only the latest
payload, and an acknowledgement after a location report must not drop the
anchor. A flush takes the flag, also when it finds no payload, and purging
an entry's debounce state drops it, so a leftover flag never joins a later
window.
"""

from __future__ import annotations

from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from custom_components.googlefindmy.Auth import fcm_receiver_ha
from custom_components.googlefindmy.Auth.fcm_receiver_ha import FcmReceiverHA

_ENTRY = "entry-anchor"
_DEVICE = "trk-a"
_KEY = (_ENTRY, _DEVICE)

_COORDINATE: dict[str, Any] = {
    "latitude": 49.89,
    "longitude": 10.89,
    "last_seen": 100.0,
}
_ACK: dict[str, Any] = {"metadata_only": True, "last_seen": 150.0}
_SEMANTIC: dict[str, Any] = {
    "semantic_name": "Home",
    "latitude": None,
    "longitude": None,
    "last_seen": 200.0,
}


class _Coordinator:
    """Records every ``push_updated`` call with its ``reset_baseline``."""

    def __init__(self) -> None:
        self.push_calls: list[tuple[list[str], bool]] = []

    def push_updated(
        self, device_ids: list[str], *, reset_baseline: bool = True
    ) -> None:
        self.push_calls.append((list(device_ids), reset_baseline))


def _receiver(
    monkeypatch: pytest.MonkeyPatch, coordinator: _Coordinator
) -> FcmReceiverHA:
    """A receiver whose decoder and fan-out reach ``coordinator`` directly."""
    receiver = FcmReceiverHA()
    receiver._entry_caches[_ENTRY] = MagicMock()
    monkeypatch.setattr(
        fcm_receiver_ha.decoder_module,
        "parse_device_update_protobuf",
        MagicMock(return_value=object()),
    )
    monkeypatch.setattr(receiver, "_is_sound_acknowledgement", lambda *_a: False)
    monkeypatch.setattr(receiver, "_note_decrypt_success_for_entry", lambda _e: None)
    # The debounce timer is out of scope: each test flushes by hand.
    monkeypatch.setattr(receiver, "_schedule_flush", lambda _key: None)
    monkeypatch.setattr(receiver, "_coordinators_for_entries", lambda _e: [coordinator])
    monkeypatch.setattr(
        receiver, "_prepare_coordinator_payload", lambda _c, _k, payload: dict(payload)
    )
    monkeypatch.setattr(receiver, "_write_coordinator_payload", lambda *_a: True)
    return receiver


async def _push(
    monkeypatch: pytest.MonkeyPatch,
    receiver: FcmReceiverHA,
    records: list[dict[str, Any]],
) -> None:
    """One background push whose answer decodes to ``records``."""
    monkeypatch.setattr(
        fcm_receiver_ha,
        "async_decrypt_location_response_locations",
        AsyncMock(return_value=[dict(record) for record in records]),
    )
    await receiver._process_background_update(_ENTRY, _DEVICE, "00", {_ENTRY})


@pytest.mark.asyncio
async def test_ack_push_does_not_anchor(monkeypatch: pytest.MonkeyPatch) -> None:
    """An acknowledgement updates the entities but anchors nothing."""
    coordinator = _Coordinator()
    receiver = _receiver(monkeypatch, coordinator)

    await _push(monkeypatch, receiver, [_ACK])
    await receiver._flush(_KEY)

    assert coordinator.push_calls == [([_DEVICE], False)]


@pytest.mark.asyncio
async def test_location_push_anchors(monkeypatch: pytest.MonkeyPatch) -> None:
    """A coordinate report anchors its tracker."""
    coordinator = _Coordinator()
    receiver = _receiver(monkeypatch, coordinator)

    await _push(monkeypatch, receiver, [_COORDINATE])
    await receiver._flush(_KEY)

    assert coordinator.push_calls == [([_DEVICE], True)]


@pytest.mark.asyncio
async def test_semantic_newer_than_coordinate_still_anchors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The flag reads the whole answer, not the record kept for the display."""
    coordinator = _Coordinator()
    receiver = _receiver(monkeypatch, coordinator)

    await _push(monkeypatch, receiver, [_COORDINATE, _SEMANTIC])
    # The newer semantic row won the display record over the coordinate.
    assert receiver._pending[_KEY]["semantic_name"] == "Home"
    assert receiver._pending[_KEY]["latitude"] is None
    await receiver._flush(_KEY)

    assert coordinator.push_calls == [([_DEVICE], True)]


@pytest.mark.asyncio
async def test_ack_after_location_in_debounce_keeps_anchor(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An acknowledgement replaces the payload of the window, not its anchor."""
    coordinator = _Coordinator()
    receiver = _receiver(monkeypatch, coordinator)

    await _push(monkeypatch, receiver, [_COORDINATE])
    await _push(monkeypatch, receiver, [_ACK])
    assert receiver._pending[_KEY].get("metadata_only") is True
    await receiver._flush(_KEY)

    assert coordinator.push_calls == [([_DEVICE], True)]


@pytest.mark.asyncio
@pytest.mark.parametrize("clear", ["flush_without_payload", "purge"])
async def test_anchor_flag_cleared_after_flush_and_purge(
    monkeypatch: pytest.MonkeyPatch, clear: str
) -> None:
    """A flag left behind would join the next window by OR and anchor an ack."""
    coordinator = _Coordinator()
    receiver = _receiver(monkeypatch, coordinator)

    await _push(monkeypatch, receiver, [_COORDINATE])
    if clear == "flush_without_payload":
        receiver._pending.pop(_KEY)
        await receiver._flush(_KEY)
        assert coordinator.push_calls == []
    else:
        receiver._purge_entry_debounce(_ENTRY)
    assert _KEY not in receiver._pending_anchor_map()

    await _push(monkeypatch, receiver, [_ACK])
    await receiver._flush(_KEY)

    assert coordinator.push_calls == [([_DEVICE], False)]


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", ["no_cache", "invalid_tag", "decode_error"])
async def test_failed_decode_yields_no_record_and_no_anchor(
    monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """Every early exit of the decoder reports no record and no location."""
    receiver = _receiver(monkeypatch, _Coordinator())
    if failure == "no_cache":
        receiver._entry_caches.pop(_ENTRY)
    else:
        error: Exception = (
            fcm_receiver_ha.InvalidTag()
            if failure == "invalid_tag"
            else RuntimeError("broken answer")
        )
        monkeypatch.setattr(
            fcm_receiver_ha,
            "async_decrypt_location_response_locations",
            AsyncMock(side_effect=error),
        )
    if failure == "decode_error":
        # A failure outside the decrypt guards reaches the outer handler.
        monkeypatch.setattr(
            fcm_receiver_ha.decoder_module,
            "parse_device_update_protobuf",
            MagicMock(side_effect=RuntimeError("broken protobuf")),
        )

    assert await receiver._decode_background_update_async(_ENTRY, "00") == ({}, False)
