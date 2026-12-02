# tests/test_stop_sound_fresh_request_uuid.py
"""Every tracker stop carries a fresh request UUID of its own (R-8, R-9).

The stop used to carry the request UUID of the play it was meant to cancel,
and none at all when no play of ours was known. A live probe proved that a
tracker stop with a fresh UUID silences the tracker as well, and Google's web
client sends exactly that: a new UUID per stop. The stop is device-scoped.

What these tests pin, on the protobuf payload that reaches Nova:

* a stop never carries the play UUID, and two stops carry two different UUIDs;
* a stop without a play of ours still carries one (no empty ``requestUuid``);
* the coordinator registers the stop UUID with ``RingSessions`` before the
  request leaves, so a push 3 that overtakes the HTTP answer becomes the
  ``stop_reached_tracker`` event;
* every accepted tracker stop is ``CANCELLED``, also with an aged play (V-4);
* ``GoogleFindMyAPI.async_stop_sound`` and the CLI helper generate the UUID
  themselves when none is passed;
* a caller-supplied UUID is ignored with a DEBUG line, never sent (V-3).

Fake clock throughout; nothing waits for wall-clock time.
"""

from __future__ import annotations

import logging
import time
import uuid
from collections.abc import Iterator
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any, cast

import pytest

from custom_components.googlefindmy import api as api_module
from custom_components.googlefindmy.api import GoogleFindMyAPI
from custom_components.googlefindmy.const import (
    PlaySoundOutcome,
    PlaySoundResult,
    SoundDispatchOutcome,
    StopSoundOutcome,
)
from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.coordinator import locate as locate_module
from custom_components.googlefindmy.coordinator.helpers.cache import (
    SOUND_UUID_MAX_AGE_S,
)
from custom_components.googlefindmy.coordinator.ring_sessions import (
    RingEvent,
    RingSessions,
)
from custom_components.googlefindmy.NovaApi.ExecuteAction.PlaySound import (
    stop_sound_request as stop_module,
)
from custom_components.googlefindmy.NovaApi.ListDevices import nbe_list_devices
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2
from custom_components.googlefindmy.ProtoDecoders.decoder import SoundActionFeedback
from tests.helpers.api_stub import FakeReceiver, StubCache, install_receiver_provider

_DEV = "tracker-1"
_PLAY = "0123456789abcdef-play-0001"
_PUSH3_STOP = SoundActionFeedback(phase="stop", accepted=False, executed=True)
# A play this old is past the hold (accepted_at + 12 s) but inside the
# listening window, so the stop goes out at once.
_STOP_AT = 20.0


class FakeClock:
    """A monotonic clock the test moves by hand."""

    def __init__(self, now: float = 0.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


def _no_timer(_delay: float, _callback: Any) -> Any:
    """Scheduler that must never be used: none of these stops is held."""

    raise AssertionError("a stop in this module must not be held back")


def _request_uuid_of(payload_hex: str) -> str:
    """Decode an ExecuteActionRequest payload and return its request UUID."""

    request = DeviceUpdate_pb2.ExecuteActionRequest()
    request.ParseFromString(bytes.fromhex(payload_hex))
    assert request.action.HasField("stopSound")
    return str(request.requestMetadata.requestUuid)


def _assert_fresh_uuid(value: str) -> None:
    """A non-empty, well-formed UUID4 string (what ``generate_random_uuid`` makes)."""

    assert value, "the stop left without a request UUID"
    assert uuid.UUID(value).version == 4


@pytest.fixture(autouse=True)
def _reset_fcm_provider() -> Iterator[None]:
    saved = api_module._FCM_ReceiverGetter
    yield
    api_module._FCM_ReceiverGetter = saved


@dataclass
class Harness:
    clock: FakeClock
    sessions: RingSessions
    coordinator: Any
    wire: list[str]
    events: list[RingEvent]


def _harness(monkeypatch: pytest.MonkeyPatch) -> Harness:
    """Coordinator -> real API -> real stop builder; only Nova is faked.

    The play is a stub that reports ``_PLAY`` as accepted. The stop goes
    through ``GoogleFindMyAPI.async_stop_sound`` and the real payload builder;
    the fake Nova request decodes the protobuf and records its request UUID.
    """

    clock = FakeClock()
    sessions = RingSessions(clock, _no_timer, listen_max_s=1800.0)
    monkeypatch.setattr(
        locate_module, "time", SimpleNamespace(monotonic=clock, time=time.time)
    )

    install_receiver_provider(monkeypatch, FakeReceiver(token="stop-token-1234567"))
    api = GoogleFindMyAPI(cache=StubCache(entry_id="entry-1"))

    wire: list[str] = []

    async def _fake_nova(_scope: str, payload_hex: str, **_kw: Any) -> str:
        wire.append(_request_uuid_of(payload_hex))
        return "00"

    monkeypatch.setattr(stop_module, "async_nova_request", _fake_nova)

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    c = cast(Any, coordinator)
    c._sound_request_uuids = {}
    c._sound_request_timestamps = {}
    c._ring_sessions_store = sessions
    c.can_play_sound = lambda _device_id: True
    c._note_push_transport_problem = lambda: None
    c._note_stop_transport_problem_without_extending = lambda: None
    c._set_auth_state = lambda **_kw: None
    c._api_push_ready = lambda: True
    c._push_cooldown_until = 0.0
    c.note_error = lambda *_a, **_kw: None

    async def _save() -> None:
        return None

    c._async_save_sound_uuids = _save

    async def _async_play_sound(_device_id: str) -> PlaySoundResult:
        return PlaySoundResult(SoundDispatchOutcome.ACCEPTED, _PLAY)

    c.api = SimpleNamespace(
        async_play_sound=_async_play_sound, async_stop_sound=api.async_stop_sound
    )
    events: list[RingEvent] = []
    coordinator.subscribe_ring_events(_DEV, events.append)
    return Harness(clock, sessions, coordinator, wire, events)


async def _play(h: Harness) -> None:
    h.clock.now = 0.0
    assert await h.coordinator.async_play_sound(_DEV) is PlaySoundOutcome.ACCEPTED
    assert h.coordinator._sound_request_uuids[_DEV] == _PLAY


async def _stop(h: Harness, request_uuid: str | None = None) -> StopSoundOutcome:
    h.clock.now = max(h.clock.now, _STOP_AT)
    return cast(
        StopSoundOutcome, await h.coordinator.async_stop_sound(_DEV, request_uuid)
    )


# ---------------------------------------------------------------------------
# F-8 (R-8, R-9): the payload on the wire
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_stop_carries_fresh_uuid_not_play_uuid(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The play UUID stays internal; the stop payload carries a new UUID."""

    h = _harness(monkeypatch)
    await _play(h)

    assert await _stop(h) is StopSoundOutcome.CANCELLED

    (sent,) = h.wire
    _assert_fresh_uuid(sent)
    assert sent != _PLAY
    # The play UUID is not spent by the stop: it still pairs push 3 of the play.
    assert h.coordinator._sound_request_uuids[_DEV] == _PLAY


@pytest.mark.asyncio
async def test_two_stops_two_distinct_uuids(monkeypatch: pytest.MonkeyPatch) -> None:
    """Each stop is its own request: two stops, two UUIDs, neither the play's."""

    h = _harness(monkeypatch)
    await _play(h)

    assert await _stop(h) is StopSoundOutcome.CANCELLED
    h.clock.now += 5.0
    assert await _stop(h) is StopSoundOutcome.CANCELLED

    first, second = h.wire
    _assert_fresh_uuid(first)
    _assert_fresh_uuid(second)
    assert first != second
    assert _PLAY not in h.wire


@pytest.mark.asyncio
async def test_stop_without_own_play_still_carries_uuid(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No play of ours is known: the stop still leaves with a request UUID."""

    h = _harness(monkeypatch)

    assert await _stop(h) is StopSoundOutcome.CANCELLED

    (sent,) = h.wire
    _assert_fresh_uuid(sent)


@pytest.mark.asyncio
async def test_stop_uuid_registered_before_send(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A push 3 for the stop that arrives before the HTTP answer is recognised.

    The fake Nova feeds the push for the UUID it just received while the
    request is still in flight, which is the order AE-6 has to survive.
    """

    h = _harness(monkeypatch)
    await _play(h)
    recognised: list[bool] = []

    async def _nova_with_early_push(_scope: str, payload_hex: str, **_kw: Any) -> str:
        sent = _request_uuid_of(payload_hex)
        h.wire.append(sent)
        # Own stop IDs count as own sound requests while their window is open
        # (push 1 and push 2 are recognised by the receiver this way).
        recognised.append(h.coordinator.is_own_sound_request_uuid(sent))
        h.clock.now += 3.8
        recognised.append(h.coordinator.note_sound_feedback(_DEV, sent, _PUSH3_STOP))
        return "00"

    monkeypatch.setattr(stop_module, "async_nova_request", _nova_with_early_push)

    assert await _stop(h) is StopSoundOutcome.CANCELLED

    (sent,) = h.wire
    assert recognised == [True, True]
    assert [(e.kind, e.request_id) for e in h.events] == [
        ("stop_reached_tracker", sent[:8])
    ]
    (event,) = h.events
    assert event.seconds_since_accepted is None
    assert event.seconds_since_sent is not None
    assert event.seconds_since_sent > 0


@pytest.mark.asyncio
async def test_accepted_stop_with_aged_play_is_cancelled(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """P-4/V-4: an aged play UUID changes nothing about the accepted stop.

    The stop is device-scoped and carries its own fresh UUID, so the age of
    the play UUID is irrelevant to it. No log line claims the ring may go on.
    """

    h = _harness(monkeypatch)
    h.coordinator._sound_request_uuids[_DEV] = _PLAY
    h.coordinator._sound_request_timestamps[_DEV] = (
        time.time() - SOUND_UUID_MAX_AGE_S - 60
    )
    caplog.set_level(logging.DEBUG)

    assert await _stop(h) is StopSoundOutcome.CANCELLED

    (sent,) = h.wire
    _assert_fresh_uuid(sent)
    assert sent != _PLAY
    assert "may keep" not in caplog.text
    assert "uncorrelated" not in caplog.text.lower()
    assert "without a cancel key" not in caplog.text


@pytest.mark.asyncio
async def test_caller_supplied_uuid_is_ignored(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """V-3: a foreign UUID from the caller is logged on DEBUG and never sent."""

    h = _harness(monkeypatch)
    await _play(h)
    caplog.set_level(logging.DEBUG, logger=locate_module._LOGGER.name)

    assert await _stop(h, "  caller-uuid-1  ") is StopSoundOutcome.CANCELLED

    (sent,) = h.wire
    _assert_fresh_uuid(sent)
    assert sent not in ("caller-uuid-1", _PLAY)
    ignored = [
        r
        for r in caplog.records
        if "ignored" in r.getMessage() and r.name == locate_module._LOGGER.name
    ]
    assert [r.levelno for r in ignored] == [logging.DEBUG]
    assert "caller-uuid-1" not in caplog.text


@pytest.mark.asyncio
async def test_own_play_uuid_from_the_caller_is_not_the_stop_id(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Passing our own play UUID is allowed and still yields a fresh stop UUID."""

    h = _harness(monkeypatch)
    await _play(h)
    caplog.set_level(logging.DEBUG, logger=locate_module._LOGGER.name)

    assert await _stop(h, _PLAY) is StopSoundOutcome.CANCELLED

    (sent,) = h.wire
    _assert_fresh_uuid(sent)
    assert sent != _PLAY
    assert not any("ignored" in r.getMessage() for r in caplog.records)


# ---------------------------------------------------------------------------
# AE-6: the API generates a UUID when none is passed
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_api_generates_uuid_when_none(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """``async_stop_sound(device, None)`` sends a fresh UUID, no warning."""

    install_receiver_provider(monkeypatch, FakeReceiver(token="stop-token-1234567"))
    api = GoogleFindMyAPI(cache=StubCache(entry_id="entry-1"))
    wire: list[str] = []

    async def _fake_nova(_scope: str, payload_hex: str, **_kw: Any) -> str:
        wire.append(_request_uuid_of(payload_hex))
        return "00"

    monkeypatch.setattr(stop_module, "async_nova_request", _fake_nova)
    caplog.set_level(logging.DEBUG, logger=api_module._LOGGER.name)

    for blank in (None, "", "   "):
        outcome = await api.async_stop_sound("device-1", blank)
        assert outcome is SoundDispatchOutcome.ACCEPTED

    assert len(wire) == 3
    for sent in wire:
        _assert_fresh_uuid(sent)
    assert len(set(wire)) == 3
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert "without a cancel key" not in caplog.text

    # A UUID the caller passes in is the UUID of THIS stop and goes out as is.
    assert await api.async_stop_sound("device-1", "stop-uuid-from-caller") is (
        SoundDispatchOutcome.ACCEPTED
    )
    assert wire[-1] == "stop-uuid-from-caller"


# ---------------------------------------------------------------------------
# CA-6 / F-8b: the CLI path
# ---------------------------------------------------------------------------


class _DummyCache:
    """Minimal async cache for the CLI helper."""

    def __init__(self, entry_id: str) -> None:
        self.entry_id = entry_id
        self._values: dict[str, Any] = {}

    async def async_get_cached_value(self, key: str) -> Any:
        return self._values.get(key)

    async def async_set_cached_value(self, key: str, value: Any) -> None:
        self._values[key] = value


@pytest.mark.asyncio
async def test_cli_stop_carries_fresh_uuid(monkeypatch: pytest.MonkeyPatch) -> None:
    """The CLI helper sends a fresh UUID per run, never an empty one."""

    monkeypatch.delenv("GOOGLEFINDMY_ENTRY_ID", raising=False)
    cache = _DummyCache("entry-one")
    monkeypatch.setattr(
        nbe_list_devices, "get_registered_entry_ids", lambda: ["entry-one"]
    )
    monkeypatch.setattr(nbe_list_devices, "get_cache_for_entry", lambda _e: cache)

    async def _fake_fetch(_cache: Any, _entry_id: str | None) -> str:
        return "cli-token-1234567"

    wire: list[str] = []

    async def _fake_nova(_scope: str, payload_hex: str, **_kw: Any) -> str:
        wire.append(_request_uuid_of(payload_hex))
        return "00"

    monkeypatch.setattr(stop_module, "async_fetch_cli_fcm_token", _fake_fetch)
    monkeypatch.setattr(stop_module, "async_nova_request", _fake_nova)
    monkeypatch.setattr(
        stop_module,
        "get_example_data",
        lambda key: "example-canonic-id" if key == "sample_canonic_device_id" else None,
    )

    await stop_module._async_cli_main("entry-one")
    await stop_module._async_cli_main("entry-one")

    first, second = wire
    _assert_fresh_uuid(first)
    _assert_fresh_uuid(second)
    assert first != second
