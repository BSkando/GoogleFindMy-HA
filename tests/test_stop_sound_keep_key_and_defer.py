# tests/test_stop_sound_keep_key_and_defer.py
"""Pin the two Stop Sound rules that came out of the live measurement series.

Both rules rest on a live test against a moto tag 2 (2026-10-17/18, ten rings,
recorded in the fork's issue tracker as the follow-up to BSkando#209):

* **The play key survives a stop.** A stop used to pop the key of our own
  play, so a second press lost the cooldown exception and the hold for a ring
  this integration had started itself. The key is now kept until it ages out
  or a newer play replaces it. It is never sent with a stop: every stop
  carries a fresh request UUID of its own (R-8).

* **A stop is not sent into the start of the ring.** In two of two runs a stop
  that reached the tracker roughly when the ring was about to start left the
  tracker silent (no BLE advertisements until a long button press). Stops that
  arrived 11.6 s or later after Nova accepted the play went through in four of
  four runs. A stop for OUR accepted play is therefore held back until its ring
  start is confirmed (push 3) plus ``STOP_SOUND_DELAY_AFTER_RING_START_S``, and
  at most until ``STOP_SOUND_RING_START_WAIT_MAX_S`` after the acceptance when
  no confirmation comes. Only our own accepted play arms the hold: a stop
  for a device without one, with an aged one, or after a merely ambiguous
  play is sent at once, because nothing tells us when that ring began. A
  caller-supplied UUID changes nothing (V-3). The full event-based timeline is
  pinned in ``tests/test_stop_waits_for_ring_start.py``.

Stop UUIDs are numbered (``stop-1``, ``stop-2``) by an autouse fixture, so each
send names the fresh UUID it carried.
"""

from __future__ import annotations

import itertools
import logging
import time
from collections.abc import Callable
from types import SimpleNamespace

import pytest

from custom_components.googlefindmy.const import (
    PlaySoundOutcome,
    PlaySoundResult,
    SoundDispatchOutcome,
    StopSoundOutcome,
)
from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.coordinator import locate as locate_module
from custom_components.googlefindmy.coordinator.ring_sessions import (
    AcceptedPlay,
    RingSessions,
)
from custom_components.googlefindmy.ProtoDecoders.decoder import SoundActionFeedback

# Literal on purpose: the measured boundary, not a re-export of the constant.
# test_ring_start_wait_max_matches_the_measured_boundary ties the two together.
_WAIT_MAX_S = 12.0
# Clock time at which every stop below is issued (fake clock).
_NOW = 100.0
_PUSH3_START = SoundActionFeedback(phase="start", accepted=False, executed=True)


@pytest.fixture(autouse=True)
def _numbered_stop_uuids(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every stop carries a fresh UUID; number them so a send can name it."""

    numbers = itertools.count(1)
    monkeypatch.setattr(
        locate_module, "generate_random_uuid", lambda: f"stop-{next(numbers)}"
    )


@pytest.fixture
def events() -> list[tuple[str, object]]:
    """The hold's waits and the sends of one test, in one ordered list."""

    return []


def _sessions(events: list[tuple[str, object]], clock: SimpleNamespace) -> RingSessions:
    """Ring sessions on a fake clock whose timers fire at once.

    Each timer records ``("wait", delay)``, moves the clock to its deadline and
    fires, so the production wait runs without waiting (tests/AGENTS.md: no
    sleeps) and the order of waits and sends stays observable.
    """

    def _schedule(delay: float, callback: Callable[[], None]) -> Callable[[], None]:
        events.append(("wait", delay))
        clock.now += delay
        callback()
        return lambda: None

    return RingSessions(lambda: clock.now, _schedule, listen_max_s=1800.0)


def _coordinator(
    events: list[tuple[str, object]],
    *,
    uuids: dict[str, str] | None = None,
    accepted_at: dict[str, tuple[str, float]] | None = None,
    clock: SimpleNamespace | None = None,
) -> GoogleFindMyCoordinator:
    """Build a bare coordinator whose sends land in ``events`` next to the waits.

    ``accepted_at`` maps a device to (play key, seconds before ``_NOW`` at
    which Nova accepted that play); each entry is registered as an accepted
    own play without a confirmed start.
    """

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    coordinator._sound_request_uuids = dict(uuids or {})  # type: ignore[attr-defined]
    coordinator._sound_request_timestamps = {  # type: ignore[attr-defined]
        device_id: time.time() for device_id in (uuids or {})
    }
    sessions = _sessions(events, clock or SimpleNamespace(now=_NOW))
    for device_id, (key, age) in (accepted_at or {}).items():
        sessions.note_play(device_id, key, accepted=True, accepted_at=_NOW - age)
    coordinator._ring_sessions_store = sessions  # type: ignore[attr-defined]
    coordinator._note_push_transport_problem = lambda: None  # type: ignore[attr-defined]
    coordinator._set_auth_state = lambda **kwargs: None  # type: ignore[attr-defined]
    coordinator._api_push_ready = lambda: True  # type: ignore[attr-defined]
    coordinator._push_cooldown_until = 0.0  # type: ignore[attr-defined]

    async def _save() -> None:
        return None

    coordinator._async_save_sound_uuids = _save  # type: ignore[attr-defined]

    async def _async_stop_sound(
        device_id: str, request_uuid: str | None
    ) -> SoundDispatchOutcome:
        events.append(("send", request_uuid))
        return SoundDispatchOutcome.ACCEPTED

    coordinator.api = SimpleNamespace(async_stop_sound=_async_stop_sound)  # type: ignore[attr-defined]
    return coordinator


def test_ring_start_wait_max_matches_the_measured_boundary() -> None:
    """The production upper bound is the boundary the live runs support."""

    from custom_components.googlefindmy.const import (
        STOP_SOUND_RING_START_WAIT_MAX_S,
    )

    assert STOP_SOUND_RING_START_WAIT_MAX_S == _WAIT_MAX_S


@pytest.mark.asyncio
async def test_a_correlated_stop_keeps_the_cancel_key_for_a_second_press(
    events: list[tuple[str, object]],
) -> None:
    """K9: the play key survives both presses; each press sends its own UUID."""

    coordinator = _coordinator(events, uuids={"device-1": "uuid-1"})

    first = await coordinator.async_stop_sound("device-1")
    second = await coordinator.async_stop_sound("device-1")

    assert first is StopSoundOutcome.CANCELLED
    assert second is StopSoundOutcome.CANCELLED
    assert events == [("send", "stop-1"), ("send", "stop-2")]
    assert coordinator._sound_request_uuids == {"device-1": "uuid-1"}  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_a_kept_key_lets_a_repeated_stop_through_a_running_cooldown(
    events: list[tuple[str, object]],
) -> None:
    """The cooldown exception still applies to the repeated stop, and cannot feed itself.

    Before the key was kept, the second press found no own play, so the gate
    suppressed it while a window ran. Now our own fresh play is still known:
    the stop goes out, and a transport failure on it leaves the
    running window exactly where it was
    (IRR-CA-STOP-BREAKS-SELF-INFLICTED-COOLDOWN).
    """

    coordinator = _coordinator(events, uuids={"device-1": "uuid-1"})
    first = await coordinator.async_stop_sound("device-1")
    assert first is StopSoundOutcome.CANCELLED

    window_ends_at = time.monotonic() + 60.0
    coordinator._push_cooldown_until = window_ends_at  # type: ignore[attr-defined]
    coordinator._api_push_ready = lambda: False  # type: ignore[attr-defined]

    def _arm_absolutely() -> None:
        coordinator._push_cooldown_until = time.monotonic() + 90.0  # type: ignore[attr-defined]

    coordinator._note_push_transport_problem = _arm_absolutely  # type: ignore[attr-defined]

    async def _failing_stop(
        device_id: str, request_uuid: str | None
    ) -> SoundDispatchOutcome:
        events.append(("send", request_uuid))
        return SoundDispatchOutcome.TRANSPORT_FAILED

    coordinator.api = SimpleNamespace(async_stop_sound=_failing_stop)  # type: ignore[attr-defined]

    second = await coordinator.async_stop_sound("device-1")

    assert second is StopSoundOutcome.FAILED
    assert events[-1] == ("send", "stop-2")
    assert coordinator._push_cooldown_until == window_ends_at  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_an_accepted_play_records_when_nova_accepted_it(
    events: list[tuple[str, object]],
) -> None:
    """The hold is measured from the acceptance of THIS play, tied to its key."""

    coordinator = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    coordinator._sound_request_uuids = {}  # type: ignore[attr-defined]
    coordinator._sound_request_timestamps = {}  # type: ignore[attr-defined]
    coordinator._note_push_transport_problem = lambda: None  # type: ignore[attr-defined]
    coordinator._set_auth_state = lambda **kwargs: None  # type: ignore[attr-defined]
    coordinator.can_play_sound = lambda _device_id: True  # type: ignore[assignment]

    async def _save() -> None:
        return None

    coordinator._async_save_sound_uuids = _save  # type: ignore[attr-defined]

    async def _async_play_sound(device_id: str) -> PlaySoundResult:
        return PlaySoundResult(SoundDispatchOutcome.ACCEPTED, "uuid-play")

    coordinator.api = SimpleNamespace(async_play_sound=_async_play_sound)  # type: ignore[attr-defined]

    before = time.monotonic()
    result = await coordinator.async_play_sound("device-1")
    after = time.monotonic()

    assert result is PlaySoundOutcome.ACCEPTED
    play = coordinator._ring_sessions().latest_accepted_play("device-1")
    assert play is not None
    assert play.play_uuid == "uuid-play"
    assert play.started_at is None
    assert before <= play.accepted_at <= after


@pytest.mark.asyncio
async def test_an_ambiguous_play_does_not_arm_the_delay(
    events: list[tuple[str, object]],
) -> None:
    """A play that was not accepted proves no start time, so nothing is held back."""

    coordinator = _coordinator(events)
    coordinator.can_play_sound = lambda _device_id: True  # type: ignore[assignment]

    async def _async_play_sound(device_id: str) -> PlaySoundResult:
        return PlaySoundResult(SoundDispatchOutcome.TRANSPORT_FAILED, "uuid-maybe")

    coordinator.api = SimpleNamespace(  # type: ignore[attr-defined]
        async_play_sound=_async_play_sound,
        async_stop_sound=coordinator.api.async_stop_sound,  # type: ignore[attr-defined]
    )

    await coordinator.async_play_sound("device-1")
    assert coordinator._sound_request_uuids == {"device-1": "uuid-maybe"}  # type: ignore[attr-defined]
    assert coordinator._ring_sessions().latest_accepted_play("device-1") is None

    await coordinator.async_stop_sound("device-1")
    assert [kind for kind, _ in events] == ["send"]


@pytest.mark.asyncio
async def test_a_stop_three_seconds_after_acceptance_waits_at_most_until_twelve(
    caplog: pytest.LogCaptureFixture,
    events: list[tuple[str, object]],
) -> None:
    """K15: without a confirmed start the stop waits until twelve, and says so."""

    coordinator = _coordinator(
        events,
        uuids={"device-1": "uuid-1"},
        accepted_at={"device-1": ("uuid-1", 3.0)},
    )

    with caplog.at_level(logging.INFO):
        result = await coordinator.async_stop_sound("device-1")

    assert result is StopSoundOutcome.CANCELLED
    assert events == [("wait", _WAIT_MAX_S - 3.0), ("send", "stop-1")]
    assert "Stop Sound deferred" in caplog.text


@pytest.mark.asyncio
async def test_a_stop_thirteen_seconds_after_acceptance_is_sent_at_once(
    events: list[tuple[str, object]],
) -> None:
    """Past the boundary there is nothing to wait for."""

    coordinator = _coordinator(
        events,
        uuids={"device-1": "uuid-1"},
        accepted_at={"device-1": ("uuid-1", 13.0)},
    )

    result = await coordinator.async_stop_sound("device-1")

    assert result is StopSoundOutcome.CANCELLED
    assert events == [("send", "stop-1")]


@pytest.mark.asyncio
async def test_a_stop_without_a_key_is_never_deferred(
    events: list[tuple[str, object]],
) -> None:
    """No play of ours, no known start: the stop goes out at once, CANCELLED (V-4)."""

    coordinator = _coordinator(events)

    result = await coordinator.async_stop_sound("device-1")

    assert result is StopSoundOutcome.CANCELLED
    assert events == [("send", "stop-1")]


@pytest.mark.asyncio
async def test_a_foreign_key_follows_our_own_recent_play(
    events: list[tuple[str, object]],
) -> None:
    """V-3: a caller-supplied foreign key is ignored; the hold of our play applies."""

    coordinator = _coordinator(
        events,
        uuids={"device-1": "uuid-ours"},
        accepted_at={"device-1": ("uuid-ours", 3.0)},
    )

    result = await coordinator.async_stop_sound("device-1", "uuid-foreign")

    assert result is StopSoundOutcome.CANCELLED
    assert events == [("wait", _WAIT_MAX_S - 3.0), ("send", "stop-1")]


@pytest.mark.asyncio
async def test_an_older_confirmed_start_does_not_release_a_newer_play(
    events: list[tuple[str, object]],
) -> None:
    """The hold follows the latest accepted play; an older play's start is not it."""

    coordinator = _coordinator(
        events,
        uuids={"device-1": "uuid-new"},
        accepted_at={"device-1": ("uuid-old", 60.0)},
    )
    sessions = coordinator._ring_sessions()
    assert sessions.note_feedback("device-1", "uuid-old", _PUSH3_START) is True
    sessions.note_play("device-1", "uuid-new", accepted=True, accepted_at=_NOW - 3.0)
    assert sessions.latest_accepted_play("device-1") == AcceptedPlay(
        "uuid-new", _NOW - 3.0, None
    )

    result = await coordinator.async_stop_sound("device-1")

    assert result is StopSoundOutcome.CANCELLED
    assert events == [("wait", _WAIT_MAX_S - 3.0), ("send", "stop-1")]


@pytest.mark.asyncio
async def test_a_confirmed_start_shortens_the_hold_to_the_pause_after_it(
    events: list[tuple[str, object]],
) -> None:
    """Push 3 two seconds after acceptance: the stop leaves 1.5 s after push 3."""

    clock = SimpleNamespace(now=_NOW - 1.0)
    coordinator = _coordinator(
        events,
        uuids={"device-1": "uuid-1"},
        accepted_at={"device-1": ("uuid-1", 3.0)},
        clock=clock,
    )
    sessions = coordinator._ring_sessions()
    assert sessions.note_feedback("device-1", "uuid-1", _PUSH3_START) is True
    clock.now = _NOW

    result = await coordinator.async_stop_sound("device-1")

    assert result is StopSoundOutcome.CANCELLED
    assert events == [("wait", 0.5), ("send", "stop-1")]


@pytest.mark.asyncio
async def test_a_suppressed_stop_does_not_wait_first(
    events: list[tuple[str, object]],
) -> None:
    """A stop the gate declines returns at once instead of sleeping and then declining."""

    coordinator = _coordinator(
        events,
        accepted_at={"device-1": ("uuid-1", 3.0)},
    )
    coordinator._api_push_ready = lambda: False  # type: ignore[attr-defined]

    result = await coordinator.async_stop_sound("device-1")

    assert result is StopSoundOutcome.SUPPRESSED
    assert events == []


@pytest.mark.asyncio
async def test_the_delay_follows_the_correlation_predicate_when_it_says_no(
    events: list[tuple[str, object]],
) -> None:
    """Only a stop ``_stop_would_be_correlated`` vouches for is held back.

    The session alone matches here (same key, accepted three seconds ago), so
    a hold that read the session without asking the predicate would wait. The predicate is
    the single definition behind the cooldown gate and this delay; the
    outcome does not depend on it (V-4). The counterpart in
    test_coordinator_locate_basics.py pins the "yes" direction.
    """

    coordinator = _coordinator(
        events,
        uuids={"device-1": "uuid-1"},
        accepted_at={"device-1": ("uuid-1", 3.0)},
    )
    coordinator._stop_would_be_correlated = lambda _d, _u: False  # type: ignore[method-assign]

    result = await coordinator.async_stop_sound("device-1")

    assert result is StopSoundOutcome.CANCELLED
    assert events == [("send", "stop-1")]
