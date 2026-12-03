# tests/test_ring_sessions.py
"""``RingSessions`` turns push 3 of our own requests into ring events.

A Play Sound or Stop Sound is answered by three pushes. Push 3 carries the
inner field 3 ("executed by the tracker") and is the only push that becomes an
event: ``ring_start_confirmed`` for our own start ID, ``stop_reached_tracker``
for our own stop ID. The module keeps no "ringing" state and no display timer;
its only timer bounds ``async_wait_started``. Every time-dependent case below
drives an injected fake clock and a fake scheduler, so nothing waits for real
time. Expected values (offsets, prefixes, counts) come from the test's own
timeline, never from the module under test.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Literal

import pytest

from custom_components.googlefindmy.coordinator.ring_sessions import (
    AcceptedPlay,
    RingEvent,
    RingSessions,
    WaitResult,
)
from custom_components.googlefindmy.ProtoDecoders.decoder import SoundActionFeedback

_LOGGER_NAME = "custom_components.googlefindmy.coordinator.ring_sessions"

# The production value (SOUND_UUID_MAX_AGE_S) is 30 min; the tests use it too,
# so the late-push cases sit far inside and the boundary case right at it.
_LISTEN_MAX_S = 1800.0

_DEV = "dev-a"
_OTHER_DEV = "dev-b"
_PLAY = "0123456789abcdef-play-0001"
_PLAY_2 = "fedcba9876543210-play-0002"
_STOP = "a1b2c3d4e5f6a7b8-stop-0001"

_PUSH3_START = SoundActionFeedback(phase="start", accepted=False, executed=True)
_PUSH3_STOP = SoundActionFeedback(phase="stop", accepted=False, executed=True)
_PUSH1_START = SoundActionFeedback(phase="start", accepted=True, executed=False)
# EE-77: outer field 2 also follows a start that did not ring; executed is None.
_FIELD2_AFTER_SILENT_START = SoundActionFeedback(
    phase="stop", accepted=False, executed=None
)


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

    def cancel(self) -> None:
        self.cancelled = True


@dataclass
class FakeScheduler:
    """Records ``schedule(delay, cb)`` calls; the test fires them by hand."""

    timers: list[_Timer] = field(default_factory=list)

    def __call__(
        self, delay: float, callback: Callable[[], None]
    ) -> Callable[[], None]:
        timer = _Timer(delay, callback)
        self.timers.append(timer)
        return timer.cancel

    def fire(self, index: int = 0) -> None:
        timer = self.timers[index]
        assert not timer.cancelled
        timer.callback()


@dataclass
class Harness:
    clock: FakeClock
    scheduler: FakeScheduler
    sessions: RingSessions
    events: list[RingEvent]


def _harness(device_id: str = _DEV) -> Harness:
    clock = FakeClock()
    scheduler = FakeScheduler()
    sessions = RingSessions(clock, scheduler, listen_max_s=_LISTEN_MAX_S)
    events: list[RingEvent] = []
    sessions.subscribe(device_id, events.append)
    return Harness(clock, scheduler, sessions, events)


def _accepted_play(h: Harness, play_uuid: str = _PLAY, at: float = 0.0) -> None:
    h.clock.now = at
    h.sessions.note_play_pending(_DEV)
    h.sessions.note_play(_DEV, play_uuid, accepted=True, accepted_at=at)


def _event(
    kind: Literal["ring_start_confirmed", "stop_reached_tracker"],
    uuid: str,
    *,
    since_accepted: float | None = None,
    since_sent: float | None = None,
    device_id: str = _DEV,
) -> RingEvent:
    return RingEvent(
        kind=kind,
        device_id=device_id,
        request_id=uuid[:8],
        seconds_since_accepted=since_accepted,
        seconds_since_sent=since_sent,
    )


# --------------------------------------------------------------------------
# Start events (push 3, outer field 1, inner field 3)
# --------------------------------------------------------------------------


def test_push3_emits_start_event_once() -> None:
    h = _harness()
    _accepted_play(h)

    h.clock.now = 4.0
    first = h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)
    h.clock.now = 6.0
    second = h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)

    assert first is True
    assert second is False
    assert h.sessions.started_at(_PLAY) == 4.0
    assert h.events == [_event("ring_start_confirmed", _PLAY, since_accepted=4.0)]


def test_start_event_carries_id_prefix_and_latency() -> None:
    h = _harness()
    _accepted_play(h, at=2.0)

    h.clock.now = 7.5
    h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)

    assert len(h.events) == 1
    event = h.events[0]
    assert event.kind == "ring_start_confirmed"
    assert event.device_id == _DEV
    assert event.request_id == "01234567"
    assert len(event.request_id) == 8
    assert event.seconds_since_accepted == 5.5
    assert event.seconds_since_sent is None


def test_ambiguous_play_push3_emits_event_without_accepted_latency() -> None:
    h = _harness()
    h.sessions.note_play_pending(_DEV)
    h.sessions.note_play(_DEV, _PLAY, accepted=False, accepted_at=1.0)

    h.clock.now = 9.0
    emitted = h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)

    assert emitted is True
    assert h.events == [_event("ring_start_confirmed", _PLAY, since_accepted=None)]
    assert h.sessions.latest_accepted_play(_DEV) is None
    assert h.sessions.started_at(_PLAY) == 9.0


def test_feedback_before_play_answer_is_replayed() -> None:
    h = _harness()
    h.sessions.note_play_pending(_DEV)

    h.clock.now = 1.0
    early = h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)
    expects_while_pending = h.sessions.expects_feedback(_DEV)
    h.clock.now = 2.0
    h.sessions.note_play(_DEV, _PLAY, accepted=True, accepted_at=2.0)

    assert early is False
    assert expects_while_pending is True
    # Push 3 came before the HTTP answer: started_at is its arrival, and no
    # latency since acceptance is reported, because none was measured (A6-2).
    assert h.sessions.started_at(_PLAY) == 1.0
    assert h.events == [_event("ring_start_confirmed", _PLAY, since_accepted=None)]
    assert h.sessions.expects_feedback(_DEV) is False


def test_buffer_drops_after_30s_and_caps_entries() -> None:
    # Age: an entry is replayed below 30 s and dropped at 30 s or later.
    h = _harness()
    h.sessions.note_play_pending(_DEV)
    h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)
    h.sessions.note_feedback(_DEV, _PLAY_2, _PUSH3_START)
    h.clock.now = 29.9
    h.sessions.note_play(_DEV, _PLAY, accepted=True, accepted_at=29.9)
    h.clock.now = 30.0
    h.sessions.note_play(_DEV, _PLAY_2, accepted=True, accepted_at=30.0)

    assert h.events == [_event("ring_start_confirmed", _PLAY, since_accepted=None)]

    # Count: at most four entries per device; the oldest falls out first.
    h2 = _harness()
    h2.sessions.note_play_pending(_DEV)
    uuids = [f"buffered-{n}-uuid" for n in range(5)]
    for offset, uuid in enumerate(uuids):
        h2.clock.now = float(offset)
        h2.sessions.note_feedback(_DEV, uuid, _PUSH3_START)
    h2.clock.now = 5.0
    h2.sessions.note_play(_DEV, uuids[0], accepted=True, accepted_at=5.0)
    h2.sessions.note_play(_DEV, uuids[1], accepted=True, accepted_at=5.0)

    assert h2.events == [_event("ring_start_confirmed", uuids[1], since_accepted=None)]


def test_ambiguous_play_keeps_accepted_session() -> None:
    h = _harness()
    _accepted_play(h, "accepted-play", at=0.0)
    for offset, uuid in enumerate(("amb-1", "amb-2", "amb-3"), start=1):
        h.clock.now = float(offset)
        h.sessions.note_play(_DEV, uuid, accepted=False, accepted_at=float(offset))

    latest = h.sessions.latest_accepted_play(_DEV)

    assert latest == AcceptedPlay(
        play_uuid="accepted-play", accepted_at=0.0, started_at=None
    )
    # The oldest ambiguous session fell out, the two newer ones stay.
    assert h.sessions.owns("amb-1") is False
    assert h.sessions.owns("amb-2") is True
    assert h.sessions.owns("amb-3") is True


def test_session_cap_drops_oldest_when_all_accepted() -> None:
    h = _harness()
    for offset, uuid in enumerate(("p-1", "p-2", "p-3", "p-4")):
        _accepted_play(h, uuid, at=float(offset))

    h.clock.now = 5.0
    dropped = h.sessions.note_feedback(_DEV, "p-1", _PUSH3_START)
    kept = h.sessions.note_feedback(_DEV, "p-2", _PUSH3_START)

    assert h.sessions.owns("p-1") is False
    assert dropped is False
    assert kept is True
    assert h.sessions.latest_accepted_play(_DEV) == AcceptedPlay("p-4", 3.0, None)


def test_note_play_uses_given_accepted_at() -> None:
    h = _harness()
    h.clock.now = 10.0
    h.sessions.note_play_pending(_DEV)
    h.sessions.note_play(_DEV, _PLAY, accepted=True, accepted_at=7.0)

    latest = h.sessions.latest_accepted_play(_DEV)
    h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)

    assert latest == AcceptedPlay(play_uuid=_PLAY, accepted_at=7.0, started_at=None)
    assert h.events == [_event("ring_start_confirmed", _PLAY, since_accepted=3.0)]


def test_latest_accepted_play_picks_newest_and_reports_start() -> None:
    h = _harness()
    _accepted_play(h, _PLAY, at=0.0)
    _accepted_play(h, _PLAY_2, at=3.0)
    h.clock.now = 5.0
    h.sessions.note_feedback(_DEV, _PLAY_2, _PUSH3_START)

    assert h.sessions.latest_accepted_play(_DEV) == AcceptedPlay(_PLAY_2, 3.0, 5.0)
    assert h.sessions.latest_accepted_play(_OTHER_DEV) is None


def test_duplicate_note_play_keeps_first_session() -> None:
    h = _harness()
    _accepted_play(h, _PLAY, at=0.0)
    h.clock.now = 4.0
    h.sessions.note_play(_DEV, _PLAY, accepted=True, accepted_at=4.0)

    assert h.sessions.latest_accepted_play(_DEV) == AcceptedPlay(_PLAY, 0.0, None)


# --------------------------------------------------------------------------
# Stop events (push 3, outer field 2, inner field 3)
# --------------------------------------------------------------------------


def test_stop_push_emits_stop_event() -> None:
    h = _harness()
    h.clock.now = 10.0
    h.sessions.note_stop_sent(_DEV, _STOP)

    h.clock.now = 13.75
    emitted = h.sessions.note_feedback(_DEV, _STOP, _PUSH3_STOP)
    again = h.sessions.note_feedback(_DEV, _STOP, _PUSH3_STOP)

    assert emitted is True
    assert again is False
    assert h.events == [_event("stop_reached_tracker", _STOP, since_sent=3.75)]
    assert h.events[0].request_id == "a1b2c3d4"
    assert h.events[0].seconds_since_accepted is None


def test_stop_sent_alone_emits_nothing() -> None:
    h = _harness()
    h.sessions.note_stop_sent(_DEV, _STOP)

    h.clock.now = 600.0

    assert h.events == []
    assert h.sessions.expects_feedback(_DEV) is True


def test_late_stop_push_still_emits_event() -> None:
    h = _harness()
    h.clock.now = 20.0
    h.sessions.note_stop_sent(_DEV, _STOP)

    h.clock.now = 140.0
    emitted = h.sessions.note_feedback(_DEV, _STOP, _PUSH3_STOP)

    assert emitted is True
    assert h.events == [_event("stop_reached_tracker", _STOP, since_sent=120.0)]


def test_late_push3_still_emits_event() -> None:
    h = _harness()
    _accepted_play(h, at=0.0)

    h.clock.now = 300.0
    emitted = h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)

    assert emitted is True
    assert h.events == [_event("ring_start_confirmed", _PLAY, since_accepted=300.0)]


def test_late_push3_after_fallback_stop_emits_both_events() -> None:
    h = _harness()
    _accepted_play(h, at=0.0)
    h.clock.now = 12.0  # V-2: the stop went out without a confirmed start
    h.sessions.note_stop_sent(_DEV, _STOP)

    h.clock.now = 40.0
    start = h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)
    h.clock.now = 76.0
    stop = h.sessions.note_feedback(_DEV, _STOP, _PUSH3_STOP)

    assert (start, stop) == (True, True)
    assert h.events == [
        _event("ring_start_confirmed", _PLAY, since_accepted=40.0),
        _event("stop_reached_tracker", _STOP, since_sent=64.0),
    ]
    assert h.sessions.expects_feedback(_DEV) is False


def test_stop_push_before_push3_emits_in_arrival_order() -> None:
    h = _harness()
    _accepted_play(h, at=0.0)
    h.clock.now = 12.0
    h.sessions.note_stop_sent(_DEV, _STOP)

    h.clock.now = 16.0
    h.sessions.note_feedback(_DEV, _STOP, _PUSH3_STOP)
    h.clock.now = 19.9
    h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)

    assert h.events == [
        _event("stop_reached_tracker", _STOP, since_sent=4.0),
        _event("ring_start_confirmed", _PLAY, since_accepted=19.9),
    ]


def test_stop_push_never_emits_start_event() -> None:
    h = _harness()
    _accepted_play(h)

    h.clock.now = 5.0
    emitted = h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_STOP)

    assert emitted is False
    assert h.events == []
    assert h.sessions.started_at(_PLAY) is None


def test_start_push_never_emits_stop_event() -> None:
    h = _harness()
    h.sessions.note_stop_sent(_DEV, _STOP)

    h.clock.now = 4.0
    emitted = h.sessions.note_feedback(_DEV, _STOP, _PUSH3_START)

    assert emitted is False
    assert h.events == []
    assert h.sessions.owns(_STOP) is True


def test_stop_cap_four_per_device() -> None:
    h = _harness()
    stops = [f"stop-{n}-uuid" for n in range(5)]
    for offset, uuid in enumerate(stops):
        h.clock.now = float(offset)
        h.sessions.note_stop_sent(_DEV, uuid)

    h.clock.now = 10.0
    oldest = h.sessions.note_feedback(_DEV, stops[0], _PUSH3_STOP)
    second = h.sessions.note_feedback(_DEV, stops[1], _PUSH3_STOP)

    assert h.sessions.owns(stops[0]) is False
    assert all(h.sessions.owns(uuid) for uuid in stops[2:])
    assert oldest is False
    assert second is True
    assert h.events == [_event("stop_reached_tracker", stops[1], since_sent=9.0)]


def test_late_unknown_stop_push_does_not_evict_buffered_push3() -> None:
    h = _harness()
    h.sessions.note_play_pending(_DEV)
    h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)
    for n in range(4):
        h.sessions.note_feedback(_DEV, f"unknown-stop-{n}", _PUSH3_STOP)

    h.clock.now = 1.0
    h.sessions.note_play(_DEV, _PLAY, accepted=True, accepted_at=1.0)

    assert h.events == [_event("ring_start_confirmed", _PLAY, since_accepted=None)]


def test_pending_stop_without_session_is_owned() -> None:
    h = _harness()
    h.sessions.note_stop_sent(_DEV, _STOP)

    owned_before = h.sessions.owns(_STOP)
    expects_before = h.sessions.expects_feedback(_DEV)
    h.clock.now = 4.0
    h.sessions.note_feedback(_DEV, _STOP, _PUSH3_STOP)

    assert h.sessions.latest_accepted_play(_DEV) is None
    assert owned_before is True
    assert expects_before is True
    assert h.sessions.owns(_STOP) is False
    assert h.sessions.expects_feedback(_DEV) is False


# --------------------------------------------------------------------------
# Listening window
# --------------------------------------------------------------------------


def test_listen_window_closes_on_event() -> None:
    h = _harness()
    _accepted_play(h)
    open_before = h.sessions.expects_feedback(_DEV)
    owned_before = h.sessions.owns(_PLAY)

    h.clock.now = 3.0
    h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)

    assert open_before is True
    assert owned_before is True
    assert h.sessions.expects_feedback(_DEV) is False
    assert h.sessions.owns(_PLAY) is False
    # The session itself stays readable for the stop hold (AE-7, M5-2).
    assert h.sessions.started_at(_PLAY) == 3.0


def test_listen_window_bound_by_max_age(caplog: pytest.LogCaptureFixture) -> None:
    h = _harness()
    _accepted_play(h, at=0.0)

    h.clock.now = _LISTEN_MAX_S + 0.1
    with caplog.at_level(logging.DEBUG, logger=_LOGGER_NAME):
        emitted = h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)

    assert emitted is False
    assert h.events == []
    assert h.sessions.expects_feedback(_DEV) is False
    assert h.sessions.latest_accepted_play(_DEV) is None
    assert h.sessions.started_at(_PLAY) is None
    lines = [r for r in caplog.records if r.levelno == logging.DEBUG]
    assert any("outside its listening window" in r.getMessage() for r in lines)
    assert all(_PLAY not in r.getMessage() for r in caplog.records)


def test_listen_window_on_point_is_closed() -> None:
    h = _harness()
    _accepted_play(h, at=0.0)
    h.clock.now = _LISTEN_MAX_S - 0.1
    open_inside = h.sessions.expects_feedback(_DEV)

    h.clock.now = _LISTEN_MAX_S
    open_on_point = h.sessions.expects_feedback(_DEV)
    emitted = h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)

    assert open_inside is True
    assert open_on_point is False
    assert emitted is False


def test_stop_window_bound_by_max_age(caplog: pytest.LogCaptureFixture) -> None:
    h = _harness()
    h.sessions.note_stop_sent(_DEV, _STOP)
    h.clock.now = _LISTEN_MAX_S - 0.1
    owned_inside = h.sessions.owns(_STOP)

    h.clock.now = _LISTEN_MAX_S
    with caplog.at_level(logging.DEBUG, logger=_LOGGER_NAME):
        emitted = h.sessions.note_feedback(_DEV, _STOP, _PUSH3_STOP)

    assert owned_inside is True
    assert emitted is False
    assert h.sessions.owns(_STOP) is False
    assert h.sessions.expects_feedback(_DEV) is False
    assert any("outside its listening window" in r.getMessage() for r in caplog.records)


def test_pending_play_expects_feedback_for_30s_only() -> None:
    h = _harness()
    h.sessions.note_play_pending(_DEV)
    h.clock.now = 29.9
    inside = h.sessions.expects_feedback(_DEV)

    h.clock.now = 30.0
    on_point = h.sessions.expects_feedback(_DEV)

    assert inside is True
    assert on_point is False
    assert h.sessions.expects_feedback(_OTHER_DEV) is False


def test_expired_pending_is_not_used_as_request_time() -> None:
    h = _harness()
    h.sessions.note_play_pending(_DEV)
    h.clock.now = 40.0
    h.sessions.note_play_pending(_DEV)  # prunes the expired first one
    h.sessions.note_play(_DEV, _PLAY, accepted=False, accepted_at=41.0)

    # Window of an ambiguous play counts from its request (pending stamp 40).
    h.clock.now = 40.0 + _LISTEN_MAX_S - 0.1
    inside = h.sessions.owns(_PLAY)
    h.clock.now = 40.0 + _LISTEN_MAX_S

    assert inside is True
    assert h.sessions.owns(_PLAY) is False


def test_pending_stamps_are_capped_per_device() -> None:
    h = _harness()
    for offset in range(4):
        h.clock.now = float(offset)
        h.sessions.note_play_pending(_DEV)
    h.clock.now = 4.0
    for n in range(3):
        h.sessions.note_play(_DEV, f"amb-{n}", accepted=False, accepted_at=4.0)

    # Stamps 1, 2 and 3 survive the cap of three; stamp 0 fell out, so the
    # first ambiguous play counts from 1.0, not from 0.0.
    h.clock.now = 1.0 + _LISTEN_MAX_S - 0.1
    assert h.sessions.owns("amb-0") is True
    h.clock.now = 1.0 + _LISTEN_MAX_S
    assert h.sessions.owns("amb-0") is False


# --------------------------------------------------------------------------
# Pushes that never become an event
# --------------------------------------------------------------------------


def test_unknown_uuid_ignored() -> None:
    h = _harness()
    _accepted_play(h)

    h.clock.now = 4.0
    start = h.sessions.note_feedback(_DEV, "not-our-uuid", _PUSH3_START)
    stop = h.sessions.note_feedback(_DEV, "not-our-stop", _PUSH3_STOP)
    wrong_device = h.sessions.note_feedback(_OTHER_DEV, _PLAY, _PUSH3_START)

    assert (start, stop, wrong_device) == (False, False, False)
    assert h.events == []
    assert h.sessions.started_at(_PLAY) is None
    assert h.sessions.started_at("not-our-uuid") is None
    assert h.sessions.owns("not-our-uuid") is False


def test_push1_emits_nothing() -> None:
    h = _harness()
    _accepted_play(h)
    h.sessions.note_stop_sent(_DEV, _STOP)

    h.clock.now = 0.7
    push1 = h.sessions.note_feedback(_DEV, _PLAY, _PUSH1_START)
    silent = h.sessions.note_feedback(_DEV, _PLAY, _FIELD2_AFTER_SILENT_START)
    stop_push1 = h.sessions.note_feedback(
        _DEV, _STOP, SoundActionFeedback(phase="stop", accepted=True, executed=False)
    )
    # An unmeasured shape of inner field 3 (executed is None) to the matching
    # own ID is no proof either (ER-1).
    start_odd = h.sessions.note_feedback(
        _DEV, _PLAY, SoundActionFeedback(phase="start", accepted=False, executed=None)
    )
    stop_odd = h.sessions.note_feedback(
        _DEV, _STOP, SoundActionFeedback(phase="stop", accepted=False, executed=None)
    )

    assert (push1, silent, stop_push1) == (False, False, False)
    assert (start_odd, stop_odd) == (False, False)
    assert h.events == []
    assert h.sessions.owns(_PLAY) is True
    assert h.sessions.owns(_STOP) is True


# --------------------------------------------------------------------------
# async_wait_started
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_wait_started_timeout() -> None:
    h = _harness()
    _accepted_play(h, at=0.0)
    h.clock.now = 0.5

    task = asyncio.ensure_future(h.sessions.async_wait_started(_PLAY, 12.0))
    await asyncio.sleep(0)
    assert len(h.scheduler.timers) == 1
    assert h.scheduler.timers[0].delay == 11.5
    assert not task.done()
    h.scheduler.fire()
    result = await task

    assert result is WaitResult.TIMEOUT
    assert h.sessions.started_at(_PLAY) is None


@pytest.mark.asyncio
async def test_wait_started_returns_on_push3() -> None:
    h = _harness()
    _accepted_play(h, at=0.0)

    task = asyncio.ensure_future(h.sessions.async_wait_started(_PLAY, 12.0))
    await asyncio.sleep(0)
    h.clock.now = 3.0
    h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)
    result = await task

    assert result is WaitResult.STARTED
    assert h.scheduler.timers[0].cancelled is True


@pytest.mark.asyncio
async def test_wait_started_immediate_results() -> None:
    h = _harness()
    _accepted_play(h, _PLAY, at=0.0)
    _accepted_play(h, _PLAY_2, at=0.0)
    h.clock.now = 2.0
    h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)

    started = await h.sessions.async_wait_started(_PLAY, 12.0)
    past_deadline = await h.sessions.async_wait_started(_PLAY_2, 2.0)
    unknown = await h.sessions.async_wait_started("unknown-uuid", 12.0)

    assert started is WaitResult.STARTED
    assert past_deadline is WaitResult.TIMEOUT
    assert unknown is WaitResult.TIMEOUT
    assert h.scheduler.timers == []


@pytest.mark.asyncio
async def test_wait_is_per_play_uuid() -> None:
    h = _harness()
    _accepted_play(h, _PLAY, at=0.0)
    h.clock.now = 3.0
    h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)
    _accepted_play(h, _PLAY_2, at=20.0)

    task = asyncio.ensure_future(h.sessions.async_wait_started(_PLAY_2, 32.0))
    await asyncio.sleep(0)
    blocked = not task.done()
    h.scheduler.fire()
    result = await task

    assert blocked is True
    assert result is WaitResult.TIMEOUT


@pytest.mark.asyncio
async def test_close_releases_waiters_and_cancels_timers() -> None:
    h = _harness()
    _accepted_play(h, at=0.0)
    h.sessions.note_stop_sent(_DEV, _STOP)
    task = asyncio.ensure_future(h.sessions.async_wait_started(_PLAY, 12.0))
    await asyncio.sleep(0)

    h.sessions.close()
    h.sessions.close()  # idempotent
    result = await task

    assert result is WaitResult.CLOSED
    assert h.scheduler.timers[0].cancelled is True
    assert await h.sessions.async_wait_started(_PLAY, 12.0) is WaitResult.CLOSED
    # After close nothing is tracked and nothing is emitted any more.
    h.sessions.note_play_pending(_DEV)
    h.sessions.note_play(_DEV, _PLAY_2, accepted=True, accepted_at=1.0)
    h.sessions.note_stop_sent(_DEV, "late-stop")
    assert h.sessions.note_feedback(_DEV, _PLAY_2, _PUSH3_START) is False
    assert h.sessions.expects_feedback(_DEV) is False
    assert h.sessions.owns(_STOP) is False
    assert h.sessions.latest_accepted_play(_DEV) is None
    late_events: list[RingEvent] = []
    h.sessions.subscribe(_DEV, late_events.append)()
    assert late_events == []
    assert h.events == []


@pytest.mark.asyncio
async def test_cancelled_waiter_releases_its_timer() -> None:
    h = _harness()
    _accepted_play(h, at=0.0)
    task = asyncio.ensure_future(h.sessions.async_wait_started(_PLAY, 12.0))
    await asyncio.sleep(0)

    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task

    assert h.scheduler.timers[0].cancelled is True
    # A later push 3 finds no stale waiter and still emits its event.
    h.clock.now = 4.0
    assert h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START) is True


@pytest.mark.asyncio
async def test_close_right_after_cancel_does_not_touch_finished_waiter() -> None:
    h = _harness()
    _accepted_play(h, at=0.0)
    task = asyncio.ensure_future(h.sessions.async_wait_started(_PLAY, 12.0))
    await asyncio.sleep(0)

    # The cancel finishes the waiter's future at once; close() runs before
    # the waiting coroutine resumes and must leave that future alone.
    task.cancel()
    h.sessions.close()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert h.scheduler.timers[0].cancelled is True


@pytest.mark.asyncio
async def test_evicted_session_releases_its_waiter() -> None:
    h = _harness()
    _accepted_play(h, "p-1", at=0.0)
    task = asyncio.ensure_future(h.sessions.async_wait_started("p-1", 12.0))
    await asyncio.sleep(0)

    for offset, uuid in enumerate(("p-2", "p-3", "p-4"), start=1):
        _accepted_play(h, uuid, at=float(offset))
    result = await task

    assert result is WaitResult.TIMEOUT
    assert h.scheduler.timers[0].cancelled is True


@pytest.mark.asyncio
async def test_forget_device_drops_sessions_and_releases_waiters() -> None:
    h = _harness()
    _accepted_play(h, at=0.0)
    h.sessions.note_stop_sent(_DEV, _STOP)
    task = asyncio.ensure_future(h.sessions.async_wait_started(_PLAY, 12.0))
    await asyncio.sleep(0)

    h.sessions.forget_device(_DEV)
    result = await task
    h.clock.now = 4.0
    after = h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)
    h.sessions.forget_device("never-seen")

    assert result is WaitResult.TIMEOUT
    assert after is False
    assert h.sessions.expects_feedback(_DEV) is False
    assert h.sessions.owns(_STOP) is False
    # Subscribers belong to the entity's lifecycle and stay registered.
    h.sessions.note_play_pending(_DEV)
    h.sessions.note_play(_DEV, _PLAY_2, accepted=True, accepted_at=4.0)
    h.sessions.note_feedback(_DEV, _PLAY_2, _PUSH3_START)
    assert h.events == [_event("ring_start_confirmed", _PLAY_2, since_accepted=0.0)]


@pytest.mark.asyncio
async def test_default_scheduler_uses_running_loop(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock()
    sessions = RingSessions(clock, listen_max_s=_LISTEN_MAX_S)
    sessions.note_play(_DEV, _PLAY, accepted=True, accepted_at=0.0)
    loop = asyncio.get_running_loop()
    calls: list[tuple[float, Callable[[], None]]] = []
    handles: list[asyncio.TimerHandle] = []
    real_call_later = loop.call_later

    def _recording_call_later(
        delay: float, callback: Callable[[], None]
    ) -> asyncio.TimerHandle:
        calls.append((delay, callback))
        handle = real_call_later(3600.0, lambda: None)
        handles.append(handle)
        return handle

    monkeypatch.setattr(loop, "call_later", _recording_call_later)
    task = asyncio.ensure_future(sessions.async_wait_started(_PLAY, 12.0))
    await asyncio.sleep(0)
    assert [delay for delay, _ in calls] == [12.0]
    calls[0][1]()
    result = await task

    assert result is WaitResult.TIMEOUT
    assert handles[0].cancelled() is True


# --------------------------------------------------------------------------
# Subscribers
# --------------------------------------------------------------------------


def test_subscribe_called_per_event_only() -> None:
    h = _harness()
    other_events: list[RingEvent] = []
    h.sessions.subscribe(_OTHER_DEV, other_events.append)
    second: list[RingEvent] = []
    unsub = h.sessions.subscribe(_DEV, second.append)
    _accepted_play(h)
    h.sessions.note_stop_sent(_DEV, _STOP)

    h.clock.now = 1.0
    h.sessions.note_feedback(_DEV, _PLAY, _PUSH1_START)
    h.sessions.note_feedback(_DEV, "unknown", _PUSH3_START)
    h.clock.now = 4.0
    h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)
    h.sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)
    unsub()
    unsub()  # a second call is harmless
    h.clock.now = 8.0
    h.sessions.note_feedback(_DEV, _STOP, _PUSH3_STOP)

    assert h.events == [
        _event("ring_start_confirmed", _PLAY, since_accepted=4.0),
        _event("stop_reached_tracker", _STOP, since_sent=8.0),
    ]
    assert second == [_event("ring_start_confirmed", _PLAY, since_accepted=4.0)]
    assert other_events == []


def test_failing_subscriber_does_not_block_others(
    caplog: pytest.LogCaptureFixture,
) -> None:
    clock = FakeClock()
    sessions = RingSessions(clock, FakeScheduler(), listen_max_s=_LISTEN_MAX_S)

    def _boom(event: RingEvent) -> None:
        raise RuntimeError("subscriber failed")

    events: list[RingEvent] = []
    sessions.subscribe(_DEV, _boom)
    sessions.subscribe(_DEV, events.append)
    sessions.note_play(_DEV, _PLAY, accepted=True, accepted_at=0.0)

    clock.now = 2.0
    with caplog.at_level(logging.ERROR, logger=_LOGGER_NAME):
        emitted = sessions.note_feedback(_DEV, _PLAY, _PUSH3_START)

    assert emitted is True
    assert events == [_event("ring_start_confirmed", _PLAY, since_accepted=2.0)]
    assert any(r.levelno == logging.ERROR for r in caplog.records)


# ---------------------------------------------------------------------------
# AP7: the plain wait for the pause after a confirmed start (V-1)
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_wait_until_times_out_at_the_deadline() -> None:
    h = _harness()
    h.clock.now = 3.0
    task = asyncio.ensure_future(h.sessions.async_wait_until(4.5))
    await asyncio.sleep(0)

    assert [t.delay for t in h.scheduler.timers] == [1.5]
    h.clock.now = 4.5
    h.scheduler.fire(0)
    assert await task is WaitResult.TIMEOUT


@pytest.mark.asyncio
async def test_wait_until_past_deadline_returns_at_once() -> None:
    h = _harness()
    h.clock.now = 5.0
    assert await h.sessions.async_wait_until(5.0) is WaitResult.TIMEOUT
    assert h.scheduler.timers == []


@pytest.mark.asyncio
async def test_close_releases_wait_until_and_cancels_its_timer() -> None:
    h = _harness()
    task = asyncio.ensure_future(h.sessions.async_wait_until(10.0))
    await asyncio.sleep(0)

    assert h.sessions.closed is False
    h.sessions.close()

    assert h.sessions.closed is True
    assert await task is WaitResult.CLOSED
    assert h.scheduler.timers[0].cancelled
    assert await h.sessions.async_wait_until(20.0) is WaitResult.CLOSED


@pytest.mark.asyncio
async def test_cancelled_wait_until_cancels_its_timer() -> None:
    h = _harness()
    task = asyncio.ensure_future(h.sessions.async_wait_until(10.0))
    await asyncio.sleep(0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert h.scheduler.timers[0].cancelled
    h.sessions.close()  # nothing left to release


def test_now_reads_the_injected_clock() -> None:
    h = _harness()
    h.clock.now = 42.5
    assert h.sessions.now() == 42.5


# --------------------------------------------------------------------------
# Device IDs are matched case-insensitively (Codex P2 on PR #1512)
# --------------------------------------------------------------------------

# Four spellings of one canonical ID. Each call site below uses a different
# one, so a single key lookup that skips the normalisation splits the device.
_DEV_PLAY = "DEV-A"
_DEV_PUSH = "Dev-A"
_DEV_SUBSCRIBE = "dev-A"
_DEV_QUERY = "dEV-a"


def test_device_id_spelling_does_not_split_one_device() -> None:
    h = _harness(_DEV_SUBSCRIBE)
    h.sessions.note_play_pending(_DEV_PLAY)
    h.sessions.note_play(_DEV_PLAY, _PLAY, accepted=True, accepted_at=0.0)
    h.clock.now = 2.0
    h.sessions.note_stop_sent(_DEV_PLAY, _STOP)

    assert h.sessions.expects_feedback(_DEV_QUERY) is True
    assert h.sessions.latest_accepted_play(_DEV_QUERY) == AcceptedPlay(_PLAY, 0.0, None)

    h.clock.now = 4.0
    started = h.sessions.note_feedback(_DEV_PUSH, _PLAY, _PUSH3_START)
    h.clock.now = 6.0
    stopped = h.sessions.note_feedback(_DEV_PUSH, _STOP, _PUSH3_STOP)

    assert started is True
    assert stopped is True
    # The event keeps the spelling the push receiver passed in.
    assert h.events == [
        _event("ring_start_confirmed", _PLAY, since_accepted=4.0, device_id=_DEV_PUSH),
        _event("stop_reached_tracker", _STOP, since_sent=4.0, device_id=_DEV_PUSH),
    ]
    assert h.sessions.latest_accepted_play(_DEV_QUERY) == AcceptedPlay(_PLAY, 0.0, 4.0)


def test_forget_device_matches_any_spelling() -> None:
    h = _harness()
    _accepted_play(h)
    h.sessions.note_stop_sent(_DEV, _STOP)

    h.sessions.forget_device(_DEV.upper())

    assert h.sessions.expects_feedback(_DEV) is False
    assert h.sessions.owns(_STOP) is False
    assert h.sessions.latest_accepted_play(_DEV) is None
