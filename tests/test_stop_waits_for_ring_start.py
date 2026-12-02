# tests/test_stop_waits_for_ring_start.py
"""A tracker stop for our own play waits for the confirmed ring start.

A stop that reaches the tracker while its ring is starting can leave the
tracker silent until a button press (IRR-CA-STOP-NOT-INTO-RING-START). The hold
used to be a fixed 12 s after Nova accepted the play. It now ends with push 3
("executed", inner field 3) of the play: the stop goes out
``STOP_SOUND_DELAY_AFTER_RING_START_S`` (V-1) after push 3 arrived, and at the
latest ``STOP_SOUND_RING_START_WAIT_MAX_S`` (V-2) after the acceptance when no
push 3 comes. The release depends only on the session data of the latest
accepted own play (``accepted_at``, ``started_at``); the coordinator keeps no
"ringing" state.

The existing stop contracts stay (R-7): a suppressed stop returns at once, the
cooldown exception stays bound to our own fresh play, two parallel stops of a
device put one stop on the wire, and unload or a stopping Home Assistant
release every waiter.

Every case drives a fake clock and a fake scheduler injected into
``RingSessions``; nothing waits for wall-clock time. ``_settle`` only yields
to the event loop. Expected offsets come from each test's own timeline.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import pytest

from custom_components.googlefindmy.const import (
    STOP_SOUND_DELAY_AFTER_RING_START_S,
    STOP_SOUND_RING_START_WAIT_MAX_S,
    PlaySoundOutcome,
    PlaySoundResult,
    SoundDispatchOutcome,
    StopSoundOutcome,
)
from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.coordinator import locate as locate_module
from custom_components.googlefindmy.coordinator.ring_sessions import (
    RingEvent,
    RingSessions,
)
from custom_components.googlefindmy.ProtoDecoders.decoder import SoundActionFeedback
from tests.helpers.core_shutdown_state import seed_core_shutdown_state

# Literals on purpose: the decided values V-1 and V-2, not re-exports.
# test_hold_constants_are_the_decided_values ties them to the constants.
_V1 = 1.5
_V2 = 12.0
_LISTEN_MAX_S = 1800.0

_DEV = "tracker-1"
_PLAY = "0123456789abcdef-play-0001"
_PLAY_2 = "fedcba9876543210-play-0002"
# Every stop carries a fresh request UUID (R-8); the harness numbers them.
_STOP_1 = "stop-uuid-0001"
_STOP_2 = "stop-uuid-0002"

_PUSH3_START = SoundActionFeedback(phase="start", accepted=False, executed=True)
_PUSH1_START = SoundActionFeedback(phase="start", accepted=True, executed=False)


class FakeClock:
    """A monotonic clock the test moves by hand."""

    def __init__(self, now: float = 0.0) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


@dataclass
class _Timer:
    delay: float
    callback: Callable[[], None]
    cancelled: bool = False
    fired: bool = False

    def cancel(self) -> None:
        self.cancelled = True


@dataclass
class FakeScheduler:
    """Records ``schedule(delay, cb)``; the test fires timers by hand."""

    timers: list[_Timer] = field(default_factory=list)

    def __call__(
        self, delay: float, callback: Callable[[], None]
    ) -> Callable[[], None]:
        timer = _Timer(delay, callback)
        self.timers.append(timer)
        return timer.cancel

    def pending(self) -> list[_Timer]:
        return [t for t in self.timers if not t.cancelled and not t.fired]

    def fire_only_pending(self) -> None:
        (timer,) = self.pending()
        timer.fired = True
        timer.callback()


@dataclass
class Harness:
    clock: FakeClock
    scheduler: FakeScheduler
    sessions: RingSessions
    coordinator: Any
    sends: list[str | None]
    events: list[RingEvent]


async def _settle() -> None:
    """Yield to the loop until queued callbacks and task steps have run."""
    for _ in range(20):
        await asyncio.sleep(0)


def _harness(
    monkeypatch: pytest.MonkeyPatch,
    *,
    play_uuid: str = _PLAY,
    play_outcome: SoundDispatchOutcome = SoundDispatchOutcome.ACCEPTED,
) -> Harness:
    """Build a bare coordinator whose clock, timers and wire are all fakes."""

    clock = FakeClock()
    scheduler = FakeScheduler()
    sessions = RingSessions(clock, scheduler, listen_max_s=_LISTEN_MAX_S)
    # The play stamps ``answered_at`` with ``time.monotonic``; the module-level
    # name is swapped (not the global one the event loop uses) so the stamp and
    # the sessions read the same fake clock.
    monkeypatch.setattr(
        locate_module, "time", SimpleNamespace(monotonic=clock, time=time.time)
    )
    # Deterministic stop UUIDs, so a test can name the one that went out.
    stop_numbers = itertools.count(1)
    monkeypatch.setattr(
        locate_module,
        "generate_random_uuid",
        lambda: f"stop-uuid-{next(stop_numbers):04d}",
    )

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

    sends: list[str | None] = []

    async def _async_play_sound(device_id: str) -> PlaySoundResult:
        return PlaySoundResult(play_outcome, play_uuid)

    async def _async_stop_sound(
        device_id: str, request_uuid: str | None
    ) -> SoundDispatchOutcome:
        sends.append(request_uuid)
        return SoundDispatchOutcome.ACCEPTED

    c.api = SimpleNamespace(
        async_play_sound=_async_play_sound, async_stop_sound=_async_stop_sound
    )
    events: list[RingEvent] = []
    coordinator.subscribe_ring_events(_DEV, events.append)
    return Harness(clock, scheduler, sessions, coordinator, sends, events)


async def _play(h: Harness, at: float = 0.0) -> None:
    h.clock.now = at
    assert await h.coordinator.async_play_sound(_DEV) is PlaySoundOutcome.ACCEPTED


async def _stop_in_background(
    h: Harness, at: float, request_uuid: str | None = None
) -> asyncio.Task[StopSoundOutcome]:
    h.clock.now = at
    task = asyncio.create_task(h.coordinator.async_stop_sound(_DEV, request_uuid))
    await _settle()
    return task


def test_hold_constants_are_the_decided_values() -> None:
    """V-1 and V-2 as decided; the tests below use the literals."""

    assert STOP_SOUND_DELAY_AFTER_RING_START_S == _V1
    assert STOP_SOUND_RING_START_WAIT_MAX_S == _V2


# ---------------------------------------------------------------------------
# F-5 (R-5, R-6): the event-based hold
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_stop_waits_for_push3_then_v1(monkeypatch: pytest.MonkeyPatch) -> None:
    """Push 3 at t=3.0 s releases the stop at exactly t=3.0 s + V-1."""

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    task = await _stop_in_background(h, at=1.0)

    assert not task.done()
    assert h.sends == []
    assert [t.delay for t in h.scheduler.pending()] == [_V2 - 1.0]

    h.clock.now = 3.0
    assert h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START) is True
    await _settle()

    assert not task.done()
    assert [t.delay for t in h.scheduler.pending()] == [_V1]

    h.clock.now = 3.0 + _V1
    h.scheduler.fire_only_pending()
    await _settle()

    assert task.result() is StopSoundOutcome.CANCELLED
    assert h.sends == [_STOP_1]
    assert [(e.kind, e.seconds_since_accepted) for e in h.events] == [
        ("ring_start_confirmed", 3.0)
    ]


@pytest.mark.asyncio
async def test_stop_without_push3_goes_at_v2_without_start_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No push 3: the stop goes out at acceptance + V-2, and nothing is emitted."""

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    task = await _stop_in_background(h, at=2.0)

    assert [t.delay for t in h.scheduler.pending()] == [_V2 - 2.0]
    h.clock.now = _V2
    h.scheduler.fire_only_pending()
    await _settle()

    assert task.result() is StopSoundOutcome.CANCELLED
    assert h.sends == [_STOP_1]
    assert h.events == []


@pytest.mark.asyncio
async def test_late_push3_after_fallback_stop_emits_start_event(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """EE-78: push 3 can come 19.9 s after the play, after the V-2 fallback.

    The stop already went out at V-2; the late push 3 still yields its event
    with the measured latency and sends nothing more.
    """

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    task = await _stop_in_background(h, at=2.0)
    h.clock.now = _V2
    h.scheduler.fire_only_pending()
    await _settle()
    assert task.result() is StopSoundOutcome.CANCELLED

    h.clock.now = 19.9
    assert h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START) is True

    assert [e.kind for e in h.events] == ["ring_start_confirmed"]
    assert h.events[0].seconds_since_accepted == pytest.approx(19.9)
    assert h.sends == [_STOP_1]


@pytest.mark.asyncio
async def test_push3_before_play_answer_is_replayed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CA-2: push 3 overtakes the HTTP answer; the event comes, the stop skips V-2.

    A6-2: a replayed start carries no latency since acceptance (``None``).
    """

    h = _harness(monkeypatch)

    async def _play_answered_late(device_id: str) -> PlaySoundResult:
        h.clock.now = 0.4
        assert h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START) is False
        h.clock.now = 0.6
        return PlaySoundResult(SoundDispatchOutcome.ACCEPTED, _PLAY)

    h.coordinator.api.async_play_sound = _play_answered_late
    h.clock.now = 0.0
    assert await h.coordinator.async_play_sound(_DEV) is PlaySoundOutcome.ACCEPTED

    assert [(e.kind, e.seconds_since_accepted) for e in h.events] == [
        ("ring_start_confirmed", None)
    ]

    task = await _stop_in_background(h, at=1.0)
    (timer,) = h.scheduler.pending()
    assert timer.delay == pytest.approx(0.4 + _V1 - 1.0)
    assert all(t.delay < _V1 for t in h.scheduler.timers)

    h.clock.now = 0.4 + _V1
    h.scheduler.fire_only_pending()
    await _settle()
    assert task.result() is StopSoundOutcome.CANCELLED
    assert h.sends == [_STOP_1]


@pytest.mark.asyncio
async def test_receiver_gate_open_while_play_request_runs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CA-2 at the receiver gate: feedback is expected before Nova answers.

    The push receiver feeds a push only when ``expects_sound_feedback`` is
    True. A push 3 that overtakes the HTTP answer therefore depends on the
    play being registered as pending before the request is sent.
    """

    h = _harness(monkeypatch)
    seen_during_request: list[bool] = []

    async def _play(device_id: str) -> PlaySoundResult:
        seen_during_request.append(h.coordinator.expects_sound_feedback(_DEV))
        return PlaySoundResult(SoundDispatchOutcome.ACCEPTED, _PLAY)

    h.coordinator.api.async_play_sound = _play
    assert h.coordinator.expects_sound_feedback(_DEV) is False

    assert await h.coordinator.async_play_sound(_DEV) is PlaySoundOutcome.ACCEPTED

    assert seen_during_request == [True]


@pytest.mark.asyncio
async def test_hold_releases_without_any_state(monkeypatch: pytest.MonkeyPatch) -> None:
    """P-3: the release follows ``started_at`` + V-1 only; no ringing state exists."""

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    h.clock.now = 2.0
    assert h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START) is True

    task = await _stop_in_background(h, at=2.5)
    assert [t.delay for t in h.scheduler.pending()] == [1.0]
    h.clock.now = 2.0 + _V1
    h.scheduler.fire_only_pending()
    await _settle()
    assert task.result() is StopSoundOutcome.CANCELLED

    names = set(vars(h.coordinator)) | set(dir(type(h.coordinator)))
    assert [n for n in names if "ringing" in n.lower()] == []
    assert not hasattr(h.coordinator, "is_device_ringing")


@pytest.mark.asyncio
@pytest.mark.parametrize("stop_at", [3.0 + _V1, 5.0, 600.0])
async def test_stop_after_started_window_goes_immediately(
    monkeypatch: pytest.MonkeyPatch, stop_at: float
) -> None:
    """Once push 3 + V-1 has passed, the stop is sent at once, without a timer."""

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    h.clock.now = 3.0
    h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START)

    h.clock.now = stop_at
    assert await h.coordinator.async_stop_sound(_DEV) is StopSoundOutcome.CANCELLED
    assert h.sends == [_STOP_1]
    assert h.scheduler.timers == []


@pytest.mark.asyncio
async def test_stop_shortly_after_push3_waits_remaining_v1(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Push 3 at t=3.0 s, stop at t=3.5 s: the stop goes out at t=4.5 s (M5-2).

    The listening window of the play closed with push 3; V-1 still applies.
    """

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    h.clock.now = 3.0
    h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START)

    task = await _stop_in_background(h, at=3.5)
    assert [t.delay for t in h.scheduler.pending()] == [1.0]
    assert h.sends == []

    h.clock.now = 4.5
    h.scheduler.fire_only_pending()
    await _settle()
    assert task.result() is StopSoundOutcome.CANCELLED
    assert h.sends == [_STOP_1]


@pytest.mark.asyncio
async def test_push1_does_not_release_the_hold(monkeypatch: pytest.MonkeyPatch) -> None:
    """ER-1: only push 3 (executed) counts; push 1 (accepted) neither emits nor releases."""

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    task = await _stop_in_background(h, at=1.0)

    h.clock.now = 1.5
    assert h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH1_START) is False
    await _settle()

    assert not task.done()
    assert h.events == []
    assert [t.delay for t in h.scheduler.pending()] == [_V2 - 1.0]
    await h.coordinator._async_on_hass_stop(MagicMock())
    await _settle()
    assert task.result() is StopSoundOutcome.SUPPRESSED


@pytest.mark.asyncio
async def test_hold_follows_the_latest_accepted_play(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An older play's push 3 never releases the hold of a newer accepted play."""

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    h.clock.now = 3.0
    h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START)

    async def _second_play(device_id: str) -> PlaySoundResult:
        return PlaySoundResult(SoundDispatchOutcome.ACCEPTED, _PLAY_2)

    h.coordinator.api.async_play_sound = _second_play
    await _play(h, at=20.0)

    task = await _stop_in_background(h, at=21.0)
    assert [t.delay for t in h.scheduler.pending()] == [_V2 - 1.0]
    h.clock.now = 22.0
    h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START)
    await _settle()
    assert not task.done()

    h.coordinator.note_sound_feedback(_DEV, _PLAY_2, _PUSH3_START)
    await _settle()
    h.clock.now = 22.0 + _V1
    h.scheduler.fire_only_pending()
    await _settle()
    assert task.result() is StopSoundOutcome.CANCELLED
    assert h.sends == [_STOP_1]


@pytest.mark.asyncio
async def test_ambiguous_play_does_not_arm_the_hold(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CA-4: an ambiguous play proves no start time; its stop goes at once.

    Its push 3 still yields the start event (AE-4), without a latency.
    """

    h = _harness(monkeypatch, play_outcome=SoundDispatchOutcome.TRANSPORT_FAILED)
    h.clock.now = 0.0
    assert await h.coordinator.async_play_sound(_DEV) is PlaySoundOutcome.FAILED

    h.clock.now = 1.0
    assert await h.coordinator.async_stop_sound(_DEV) is StopSoundOutcome.CANCELLED
    assert h.sends == [_STOP_1]
    assert h.scheduler.timers == []

    h.clock.now = 6.0
    assert h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START) is True
    assert [(e.kind, e.seconds_since_accepted) for e in h.events] == [
        ("ring_start_confirmed", None)
    ]


@pytest.mark.asyncio
async def test_wait_is_logged_on_info_without_device_id(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The user notices the wait, so it is logged once on INFO, without the device."""

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    with caplog.at_level(logging.INFO, logger=locate_module.__name__):
        task = await _stop_in_background(h, at=1.0)
        h.clock.now = 3.0
        h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START)
        await _settle()
        h.clock.now = 4.5
        h.scheduler.fire_only_pending()
        await _settle()
    assert task.result() is StopSoundOutcome.CANCELLED

    info = [
        r
        for r in caplog.records
        if r.levelno == logging.INFO and r.name == locate_module.__name__
    ]
    assert len(info) == 1
    assert "Stop Sound deferred" in info[0].getMessage()
    assert _DEV not in info[0].getMessage()


@pytest.mark.asyncio
async def test_device_forgotten_during_hold_sends_at_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A forgotten session leaves no start time; the stop goes without V-1."""

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    task = await _stop_in_background(h, at=1.0)

    h.clock.now = 2.0
    h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START)
    h.sessions.forget_device(_DEV)
    await _settle()

    assert task.result() is StopSoundOutcome.CANCELLED
    assert h.sends == [_STOP_1]
    assert h.scheduler.pending() == []


# ---------------------------------------------------------------------------
# F-7 (R-7): contracts that must survive the new hold
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_suppressed_stop_does_not_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    """The readiness gate stands before every wait: SUPPRESSED at once."""

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    h.coordinator._api_push_ready = lambda: False

    h.clock.now = 1.0
    assert await h.coordinator.async_stop_sound(_DEV) is StopSoundOutcome.SUPPRESSED
    assert h.sends == []
    assert h.scheduler.timers == []


@pytest.mark.asyncio
async def test_cooldown_exception_only_for_own_fresh_play(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A running cooldown passes only a stop for a device with our own fresh play.

    The caller-supplied UUID plays no part (V-3, CA-10b): a stop with a foreign
    UUID follows our own play like any other, and without an own play a
    supplied UUID does not open the cooldown either.
    """

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    h.coordinator._api_push_ready = lambda: False
    h.coordinator._push_cooldown_until = 1000.0
    h.clock.now = 20.0

    foreign = await h.coordinator.async_stop_sound(_DEV, "uuid-foreign")
    own = await h.coordinator.async_stop_sound(_DEV)

    assert foreign is StopSoundOutcome.CANCELLED
    assert own is StopSoundOutcome.CANCELLED
    assert h.sends == [_STOP_1, _STOP_2]

    other = _harness(monkeypatch)
    other.coordinator._api_push_ready = lambda: False
    other.coordinator._push_cooldown_until = 1000.0
    assert await other.coordinator.async_stop_sound(_DEV) is StopSoundOutcome.SUPPRESSED
    assert (
        await other.coordinator.async_stop_sound(_DEV, _PLAY)
        is StopSoundOutcome.SUPPRESSED
    )
    assert other.sends == []


@pytest.mark.asyncio
async def test_parallel_stops_send_once(monkeypatch: pytest.MonkeyPatch) -> None:
    """Two stops of one device share one task: one stop on the wire."""

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    first = await _stop_in_background(h, at=1.0)
    second = await _stop_in_background(h, at=1.2, request_uuid=_PLAY)

    assert len(h.scheduler.pending()) == 1
    h.clock.now = 2.0
    h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START)
    await _settle()
    h.clock.now = 2.0 + _V1
    h.scheduler.fire_only_pending()
    await _settle()

    assert first.result() is StopSoundOutcome.CANCELLED
    assert second.result() is StopSoundOutcome.CANCELLED
    assert h.sends == [_STOP_1]

    # The shared task is gone; the next stop is a new one.
    h.clock.now = 30.0
    assert await h.coordinator.async_stop_sound(_DEV) is StopSoundOutcome.CANCELLED
    assert h.sends == [_STOP_1, _STOP_2]


@pytest.mark.asyncio
async def test_cancelled_first_caller_keeps_shared_stop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """CA-3: cancelling the caller that created the task does not cancel the stop."""

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    first = await _stop_in_background(h, at=1.0)
    second = await _stop_in_background(h, at=1.1)

    first.cancel()
    await _settle()
    assert first.cancelled()
    assert not second.done()

    h.clock.now = 2.0
    h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START)
    await _settle()
    h.clock.now = 2.0 + _V1
    h.scheduler.fire_only_pending()
    await _settle()

    assert second.result() is StopSoundOutcome.CANCELLED
    assert h.sends == [_STOP_1]


def _seed_for_shutdown(coordinator: Any) -> None:
    seed_core_shutdown_state(coordinator)
    coordinator._cancel_pending_subentry_repair = lambda: None
    coordinator._stats_save_task = None
    coordinator._hass_stop_unsub = None

    async def _noop() -> None:
        return None

    coordinator._async_save_stats = _noop
    coordinator._async_unload = _noop


@pytest.mark.asyncio
async def test_shutdown_releases_waiters(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unload: every waiting stop returns SUPPRESSED, unsent, within one loop turn."""

    h = _harness(monkeypatch)
    _seed_for_shutdown(h.coordinator)
    await _play(h, at=0.0)
    first = await _stop_in_background(h, at=1.0)
    second = await _stop_in_background(h, at=1.1)

    await h.coordinator.async_shutdown()
    await asyncio.sleep(0)

    assert first.result() is StopSoundOutcome.SUPPRESSED
    assert second.result() is StopSoundOutcome.SUPPRESSED
    assert h.sends == []
    assert h.scheduler.pending() == []

    # Idempotent: a second unload pass (the core calls it twice) is harmless.
    await h.coordinator.async_shutdown()


@pytest.mark.asyncio
async def test_hass_stop_closes_ring_sessions(monkeypatch: pytest.MonkeyPatch) -> None:
    """A stopping HA unloads no entries (EE-49); its stop handler closes too."""

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    task = await _stop_in_background(h, at=1.0)

    await h.coordinator._async_on_hass_stop(MagicMock())
    await asyncio.sleep(0)

    assert task.result() is StopSoundOutcome.SUPPRESSED
    assert h.sends == []
    h.clock.now = 3.0
    assert h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START) is False
    assert h.events == []


@pytest.mark.asyncio
@pytest.mark.parametrize("push3_first", [False, True])
async def test_closing_the_sessions_alone_suppresses_a_held_stop(
    monkeypatch: pytest.MonkeyPatch, push3_first: bool
) -> None:
    """``CLOSED`` from either wait (push 3 or the pause after it) is never sent."""

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    if push3_first:
        h.clock.now = 0.5
        h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START)
    task = await _stop_in_background(h, at=1.0)
    assert len(h.scheduler.pending()) == 1

    h.sessions.close()
    await _settle()

    assert task.result() is StopSoundOutcome.SUPPRESSED
    assert h.sends == []
    assert h.scheduler.pending() == []


@pytest.mark.asyncio
async def test_stop_after_close_is_suppressed(monkeypatch: pytest.MonkeyPatch) -> None:
    """A stop for our own play after unload is not sent (AE-8)."""

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    await h.coordinator._async_on_hass_stop(MagicMock())

    h.clock.now = 1.0
    assert await h.coordinator.async_stop_sound(_DEV) is StopSoundOutcome.SUPPRESSED
    assert h.sends == []


@pytest.mark.asyncio
async def test_shutdown_during_send_reports_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stop cancelled on the wire may have left; it is FAILED, not SUPPRESSED."""

    h = _harness(monkeypatch)
    release = asyncio.Event()

    async def _hanging_stop(
        device_id: str, request_uuid: str | None
    ) -> SoundDispatchOutcome:
        h.sends.append(request_uuid)
        await release.wait()
        return SoundDispatchOutcome.ACCEPTED

    h.coordinator.api.async_stop_sound = _hanging_stop
    await _play(h, at=0.0)
    task = await _stop_in_background(h, at=20.0)
    assert h.sends == [_STOP_1]

    await h.coordinator._async_on_hass_stop(MagicMock())
    await asyncio.sleep(0)

    assert task.result() is StopSoundOutcome.FAILED


@pytest.mark.asyncio
async def test_a_cancelled_stop_task_outside_close_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only our own close() turns a cancelled stop into an outcome."""

    h = _harness(monkeypatch)
    await _play(h, at=0.0)
    task = await _stop_in_background(h, at=1.0)
    shared = h.coordinator._pending_tracker_stops[_DEV]

    shared.cancel()
    await _settle()

    assert shared.cancelled()
    assert task.cancelled()
    assert h.sends == []
    assert _DEV not in h.coordinator._pending_tracker_stops


@pytest.mark.asyncio
async def test_a_cancelled_send_outside_close_propagates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Same rule on the wire: a foreign cancellation is not swallowed."""

    h = _harness(monkeypatch)
    release = asyncio.Event()

    async def _hanging_stop(
        device_id: str, request_uuid: str | None
    ) -> SoundDispatchOutcome:
        await release.wait()
        return SoundDispatchOutcome.ACCEPTED

    h.coordinator.api.async_stop_sound = _hanging_stop
    task = await _stop_in_background(h, at=1.0)
    h.coordinator._pending_tracker_stops[_DEV].cancel()
    await _settle()

    assert task.cancelled()


# ---------------------------------------------------------------------------
# Feedback and subscription never raise
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_subscribe_ring_events_never_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failing subscriber or a broken store never reaches the caller."""

    h = _harness(monkeypatch)
    received: list[RingEvent] = []

    def _boom(_event: RingEvent) -> None:
        raise RuntimeError("subscriber failed")

    h.coordinator.subscribe_ring_events(_DEV, _boom)
    unsubscribe = h.coordinator.subscribe_ring_events(_DEV, received.append)
    await _play(h, at=0.0)
    h.clock.now = 3.0
    assert h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START) is True
    assert [e.kind for e in received] == ["ring_start_confirmed"]
    unsubscribe()
    unsubscribe()

    def _broken() -> RingSessions:
        raise RuntimeError("store broken")

    h.coordinator._ring_sessions = _broken
    unsub = h.coordinator.subscribe_ring_events(_DEV, received.append)
    unsub()
    assert h.coordinator.note_sound_feedback(_DEV, _PLAY, _PUSH3_START) is False


@pytest.mark.asyncio
async def test_ring_sessions_are_created_lazily_once() -> None:
    """EE-24: coordinators built via ``__new__`` get the store on first use."""

    coordinator = cast(Any, GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator))
    first = coordinator._ring_sessions()
    assert isinstance(first, RingSessions)
    assert coordinator._ring_sessions() is first
