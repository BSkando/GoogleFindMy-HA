# custom_components/googlefindmy/coordinator/ring_sessions.py
"""Ring sessions: our own Play/Stop Sound requests and the events push 3 proves.

A Play Sound or Stop Sound is answered by three pushes. Push 1 carries the
inner field 1 (accepted by Google), push 2 no extra field, and push 3 the inner
field 3 (executed by the tracker). Only push 3 to one of *our own* request IDs
becomes an event, and only when the decoder reports ``executed is True``:

* ``ring_start_confirmed``: push 3 of outer field 1 for our own start ID.
* ``stop_reached_tracker``: push 3 of outer field 2 for our own stop ID.

An event says that this push arrived, nothing about the state afterwards.
Pushes from foreign starts are invisible to Home Assistant, so this module
keeps no "ringing" state and no display timer. The only timers bound
:meth:`RingSessions.async_wait_started` and :meth:`RingSessions.async_wait_until`,
which the stop hold uses.

Listening window: the time in which an own ID waits for its push 3. It ends
with the event of that ID, at the latest ``listen_max_s`` after the request,
or when the per-device cap evicts the ID. It is a memory bound, not a
statement about ringing; a late push 3 still yields its event with the
measured latency, also after a fallback stop. Windows are trimmed against the
clock on access; no timer closes them.

The module has no Home Assistant dependency. Clock and scheduler are
injectable, so every time-dependent path is testable without real waiting.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Final, Literal

if TYPE_CHECKING:
    from ..ProtoDecoders.decoder import SoundActionFeedback

_LOGGER = logging.getLogger(__name__)

Cancel = Callable[[], None]
Schedule = Callable[[float, Callable[[], None]], Cancel]
RingEventKind = Literal["ring_start_confirmed", "stop_reached_tracker"]

# Sessions per device; on overflow the oldest ambiguous one goes first (AE-4).
MAX_SESSIONS_PER_DEVICE: Final = 3
# Pending stops per device; on overflow the oldest goes (AE-4, M3-7).
MAX_STOPS_PER_DEVICE: Final = 4
# Buffered start pushes with an unknown ID per device, and their maximum age.
# Push 3 can overtake the HTTP answer of the play (CA-2); note_play replays it.
FEEDBACK_BUFFER_MAX: Final = 4
FEEDBACK_BUFFER_MAX_AGE_S: Final = 30.0
# How long note_play_pending keeps the device listening without note_play.
PLAY_PENDING_MAX_AGE_S: Final = 30.0
# Events carry only this many leading characters of the request ID.
REQUEST_ID_PREFIX_LEN: Final = 8


class WaitResult(StrEnum):
    """Outcome of :meth:`RingSessions.async_wait_started`."""

    STARTED = "started"
    """Push 3 for this start ID arrived (before or during the wait)."""
    TIMEOUT = "timeout"
    """The deadline passed, or the session is unknown, evicted or forgotten."""
    CLOSED = "closed"
    """:meth:`RingSessions.close` ran; the caller must not send anything."""


@dataclass(frozen=True, slots=True)
class RingEvent:
    """One measured ring event for one of our own requests.

    Attributes:
        kind: ``ring_start_confirmed`` or ``stop_reached_tracker``.
        device_id: Canonical ID of the tracker the request was for, spelled
            as the emitting call passed it (the push, or ``note_play`` when a
            buffered push is replayed); compare it case-insensitively.
        request_id: The first eight characters of the request ID.
        seconds_since_accepted: Start only, and only for an accepted play:
            seconds from the HTTP answer to push 3. ``None`` otherwise,
            including when push 3 overtook the answer and was replayed from
            the buffer: no latency since acceptance was measured then.
        seconds_since_sent: Stop only: seconds from sending the stop to its
            push 3. ``None`` otherwise.
    """

    kind: RingEventKind
    device_id: str
    request_id: str
    seconds_since_accepted: float | None
    seconds_since_sent: float | None


@dataclass(frozen=True, slots=True)
class AcceptedPlay:
    """Snapshot of the latest accepted own play of a device (stop hold input)."""

    play_uuid: str
    accepted_at: float
    started_at: float | None


@dataclass(slots=True)
class _Waiter:
    future: asyncio.Future[WaitResult]
    cancel_timer: Cancel | None = None


@dataclass(slots=True)
class _Session:
    play_uuid: str
    pending_at: float
    accepted_at: float | None
    started_at: float | None = None
    waiters: list[_Waiter] = field(default_factory=list)

    @property
    def requested_at(self) -> float:
        """Start of the listening window: acceptance, else the request."""
        return self.accepted_at if self.accepted_at is not None else self.pending_at


@dataclass(slots=True)
class _PendingStop:
    stop_uuid: str
    sent_at: float
    reached_at: float | None = None


@dataclass(frozen=True, slots=True)
class _BufferedStart:
    request_uuid: str
    arrived_at: float


@dataclass(slots=True)
class _Device:
    pending: list[float] = field(default_factory=list)
    sessions: list[_Session] = field(default_factory=list)
    stops: list[_PendingStop] = field(default_factory=list)
    buffer: list[_BufferedStart] = field(default_factory=list)


def _request_id(uuid: str) -> str:
    return uuid[:REQUEST_ID_PREFIX_LEN]


def _device_key(device_id: str) -> str:
    """Return the dictionary key for ``device_id``: canonical IDs ignore case.

    The play/stop path and the push receiver may spell the same canonical ID
    differently; the repo compares these IDs case-insensitively elsewhere
    (``location_request``, ``foreign_reading_tracker``).
    """
    return device_id.lower()


class RingSessions:
    """Own ring sessions, pending stops and the events push 3 proves.

    One instance per coordinator. Commands (``note_*``, ``forget_device``,
    ``close``) change the bookkeeping; queries (``expects_feedback``,
    ``owns``, ``latest_accepted_play``, ``started_at``) only read it and trim
    expired windows against the clock without mutating anything. Every
    ``device_id`` argument is matched case-insensitively.

    Args:
        clock: Monotonic clock in seconds; ``time.monotonic`` by default.
        schedule: ``schedule(delay, callback) -> cancel``. Without it the
            running loop's ``call_later`` is used. It only bounds
            :meth:`async_wait_started`.
        listen_max_s: Upper bound of every listening window in seconds
            (``SOUND_UUID_MAX_AGE_S`` in production).

    Example:
        >>> sessions = RingSessions(listen_max_s=1800.0)  # doctest: +SKIP
        >>> sessions.note_play_pending("tracker")  # doctest: +SKIP
    """

    def __init__(
        self,
        clock: Callable[[], float] = time.monotonic,
        schedule: Schedule | None = None,
        *,
        listen_max_s: float,
    ) -> None:
        """Create an empty instance; see the class docstring for the args."""
        self._clock = clock
        self._schedule = schedule
        self._listen_max_s = listen_max_s
        self._devices: dict[str, _Device] = {}
        self._subscribers: dict[str, list[Callable[[RingEvent], None]]] = {}
        self._sleepers: list[_Waiter] = []
        self._closed = False

    # ------------------------------------------------------------------
    # Commands
    # ------------------------------------------------------------------

    def note_play_pending(self, device_id: str) -> None:
        """Record that a play request for ``device_id`` is about to be sent.

        Call it before the HTTP request, so a push 3 that overtakes the answer
        is buffered and the device counts as listening for up to
        ``PLAY_PENDING_MAX_AGE_S`` (CA-2).
        """
        if self._closed:
            return
        now = self._clock()
        device = self._device(device_id)
        self._prune(device, now)
        device.pending.append(now)
        del device.pending[:-MAX_SESSIONS_PER_DEVICE]

    def note_play(
        self,
        device_id: str,
        play_uuid: str,
        *,
        accepted: bool,
        accepted_at: float,
    ) -> None:
        """Register an own play under its start ID, accepted or ambiguous.

        Args:
            device_id: Canonical tracker ID.
            play_uuid: The start ID sent with the request.
            accepted: ``True`` for HTTP 200; ``False`` registers an ambiguous
                session, which can still ring and emit its event but is never
                returned by :meth:`latest_accepted_play` (CA-4).
            accepted_at: Clock time of the HTTP answer (``answered_at``).

        A buffered push 3 with the same ID is replayed here and emits the
        start event.
        """
        if self._closed:
            return
        now = self._clock()
        device = self._device(device_id)
        self._prune(device, now)
        if any(s.play_uuid == play_uuid for s in device.sessions):
            return
        pending_at = device.pending.pop(0) if device.pending else accepted_at
        session = _Session(
            play_uuid=play_uuid,
            pending_at=pending_at,
            accepted_at=accepted_at if accepted else None,
        )
        device.sessions.append(session)
        while len(device.sessions) > MAX_SESSIONS_PER_DEVICE:
            ambiguous = [s for s in device.sessions if s.accepted_at is None]
            pool = ambiguous or device.sessions
            evicted = min(pool, key=lambda s: s.requested_at)
            device.sessions.remove(evicted)
            self._release_waiters(evicted, WaitResult.TIMEOUT)

        for buffered in device.buffer:
            if buffered.request_uuid == play_uuid:
                device.buffer.remove(buffered)
                self._confirm_start(
                    device_id, session, buffered.arrived_at, replayed=True
                )
                break

    def note_stop_sent(self, device_id: str, stop_uuid: str) -> None:
        """Register an own stop ID before it goes on the wire (AE-6).

        Sending a stop emits nothing (R-16); only its push 3 does.
        """
        if self._closed:
            return
        now = self._clock()
        device = self._device(device_id)
        self._prune(device, now)
        device.stops.append(_PendingStop(stop_uuid=stop_uuid, sent_at=now))
        del device.stops[:-MAX_STOPS_PER_DEVICE]

    def note_feedback(
        self,
        device_id: str,
        request_uuid: str,
        feedback: SoundActionFeedback,
    ) -> bool:
        """Feed one decoded sound acknowledgement; return ``True`` on an event.

        Only ``feedback.executed is True`` for an own ID of the matching phase
        inside its listening window emits an event, once per ID. Push 1,
        push 2, the field-2 push after a silent start (``executed is None``),
        foreign or unknown IDs and repeats never do. An unknown start push is
        buffered for :meth:`note_play`; an unknown stop push is dropped,
        because every own stop ID is registered before it is sent.
        """
        if self._closed or feedback.executed is not True:
            return False
        now = self._clock()
        device = self._device(device_id)
        try:
            if feedback.phase == "start":
                return self._feed_start(device_id, device, request_uuid, now)
            return self._feed_stop(device_id, device, request_uuid, now)
        finally:
            self._prune(device, now)

    def forget_device(self, device_id: str) -> None:
        """Drop all bookkeeping of a removed device; waiters get ``TIMEOUT``.

        Subscribers stay registered; they belong to the entity's lifecycle.
        """
        device = self._devices.pop(_device_key(device_id), None)
        if device is None:
            return
        for session in device.sessions:
            self._release_waiters(session, WaitResult.TIMEOUT)

    def close(self) -> None:
        """Release every waiter with ``CLOSED``, cancel timers, forget all.

        Idempotent. Afterwards every command is a no-op and every query
        reports nothing (AE-8).
        """
        if self._closed:
            return
        self._closed = True
        for device in self._devices.values():
            for session in device.sessions:
                self._release_waiters(session, WaitResult.CLOSED)
        sleepers, self._sleepers = self._sleepers, []
        for waiter in sleepers:
            self._cancel_timer(waiter)
            self._resolve(waiter, WaitResult.CLOSED)
        self._devices.clear()
        self._subscribers.clear()

    def subscribe(
        self, device_id: str, callback: Callable[[RingEvent], None]
    ) -> Callable[[], None]:
        """Call ``callback`` synchronously for each event of ``device_id``.

        Returns an idempotent unsubscribe function.
        """
        if self._closed:
            return lambda: None
        callbacks = self._subscribers.setdefault(_device_key(device_id), [])
        callbacks.append(callback)

        def _unsubscribe() -> None:
            if callback in callbacks:
                callbacks.remove(callback)

        return _unsubscribe

    # ------------------------------------------------------------------
    # Wait
    # ------------------------------------------------------------------

    async def async_wait_started(self, play_uuid: str, deadline: float) -> WaitResult:
        """Wait for push 3 of ``play_uuid``, at most until clock time ``deadline``.

        Each start ID has its own waiters, so an older event never releases a
        wait on a newer play. Returns ``STARTED`` at once when push 3 already
        arrived, ``TIMEOUT`` at once for an unknown or expired ID or a past
        deadline, and ``CLOSED`` after :meth:`close`.
        """
        if self._closed:
            return WaitResult.CLOSED
        now = self._clock()
        session = self._find_session(play_uuid, now)
        if session is None:
            return WaitResult.TIMEOUT
        if session.started_at is not None:
            return WaitResult.STARTED
        delay = deadline - now
        if delay <= 0:
            return WaitResult.TIMEOUT

        loop = asyncio.get_running_loop()
        waiter = _Waiter(future=loop.create_future())
        session.waiters.append(waiter)
        waiter.cancel_timer = self._start_timer(
            loop, delay, lambda: self._resolve(waiter, WaitResult.TIMEOUT)
        )
        try:
            return await waiter.future
        finally:
            self._cancel_timer(waiter)
            if waiter in session.waiters:
                session.waiters.remove(waiter)

    async def async_wait_until(self, deadline: float) -> WaitResult:
        """Wait until clock time ``deadline``; ``TIMEOUT`` then, ``CLOSED`` on close.

        The stop hold uses it for the pause after a confirmed start (V-1), so
        that pause runs on the injected clock and scheduler and ends with
        :meth:`close` like every other wait. Returns ``TIMEOUT`` at once for a
        past deadline and ``CLOSED`` at once after :meth:`close`.
        """
        if self._closed:
            return WaitResult.CLOSED
        delay = deadline - self._clock()
        if delay <= 0:
            return WaitResult.TIMEOUT
        loop = asyncio.get_running_loop()
        waiter = _Waiter(future=loop.create_future())
        self._sleepers.append(waiter)
        waiter.cancel_timer = self._start_timer(
            loop, delay, lambda: self._resolve(waiter, WaitResult.TIMEOUT)
        )
        try:
            return await waiter.future
        finally:
            self._cancel_timer(waiter)
            if waiter in self._sleepers:
                self._sleepers.remove(waiter)

    # ------------------------------------------------------------------
    # Queries
    # ------------------------------------------------------------------

    @property
    def closed(self) -> bool:
        """Return ``True`` once :meth:`close` ran."""
        return self._closed

    def now(self) -> float:
        """Return the injected clock's time, the time base of every timestamp."""
        return self._clock()

    def latest_accepted_play(self, device_id: str) -> AcceptedPlay | None:
        """Return the newest accepted, unexpired own play, never an ambiguous one."""
        device = self._devices.get(_device_key(device_id))
        if device is None:
            return None
        now = self._clock()
        accepted = [
            AcceptedPlay(s.play_uuid, s.accepted_at, s.started_at)
            for s in device.sessions
            if s.accepted_at is not None and self._session_alive(s, now)
        ]
        return max(accepted, key=lambda p: p.accepted_at, default=None)

    def started_at(self, play_uuid: str) -> float | None:
        """Return the arrival time of push 3 for an unexpired own start ID."""
        session = self._find_session(play_uuid, self._clock())
        return None if session is None else session.started_at

    def owns(self, uuid: str) -> bool:
        """Return ``True`` while ``uuid`` is an own ID with an open window."""
        now = self._clock()
        for device in self._devices.values():
            if any(
                s.play_uuid == uuid and self._session_listening(s, now)
                for s in device.sessions
            ):
                return True
            if any(
                p.stop_uuid == uuid and self._stop_listening(p, now)
                for p in device.stops
            ):
                return True
        return False

    def expects_feedback(self, device_id: str) -> bool:
        """Return ``True`` while a play is pending or any window is open."""
        device = self._devices.get(_device_key(device_id))
        if device is None:
            return False
        now = self._clock()
        return (
            any(now - t < PLAY_PENDING_MAX_AGE_S for t in device.pending)
            or any(self._session_listening(s, now) for s in device.sessions)
            or any(self._stop_listening(p, now) for p in device.stops)
        )

    # ------------------------------------------------------------------
    # Internals
    # ------------------------------------------------------------------

    def _device(self, device_id: str) -> _Device:
        return self._devices.setdefault(_device_key(device_id), _Device())

    def _session_alive(self, session: _Session, now: float) -> bool:
        return now - session.requested_at < self._listen_max_s

    def _session_listening(self, session: _Session, now: float) -> bool:
        return session.started_at is None and self._session_alive(session, now)

    def _stop_listening(self, stop: _PendingStop, now: float) -> bool:
        return stop.reached_at is None and now - stop.sent_at < self._listen_max_s

    def _find_session(self, play_uuid: str, now: float) -> _Session | None:
        for device in self._devices.values():
            for session in device.sessions:
                if session.play_uuid == play_uuid and self._session_alive(session, now):
                    return session
        return None

    def _prune(self, device: _Device, now: float) -> None:
        device.pending = [t for t in device.pending if now - t < PLAY_PENDING_MAX_AGE_S]
        device.buffer = [
            b for b in device.buffer if now - b.arrived_at < FEEDBACK_BUFFER_MAX_AGE_S
        ]
        expired = [s for s in device.sessions if not self._session_alive(s, now)]
        for session in expired:
            device.sessions.remove(session)
            self._release_waiters(session, WaitResult.TIMEOUT)
        device.stops = [p for p in device.stops if now - p.sent_at < self._listen_max_s]

    def _feed_start(
        self, device_id: str, device: _Device, request_uuid: str, now: float
    ) -> bool:
        session = next(
            (s for s in device.sessions if s.play_uuid == request_uuid), None
        )
        if session is None:
            device.buffer.append(_BufferedStart(request_uuid, now))
            del device.buffer[:-FEEDBACK_BUFFER_MAX]
            _LOGGER.debug(
                "Ring start push for unknown request %s on %s buffered",
                _request_id(request_uuid),
                device_id,
            )
            return False
        if session.started_at is not None:
            return False
        if not self._session_alive(session, now):
            _LOGGER.debug(
                "Ring start push for request %s on %s arrived outside its "
                "listening window (%.1f s after the request); no event",
                _request_id(request_uuid),
                device_id,
                now - session.requested_at,
            )
            return False
        self._confirm_start(device_id, session, now)
        return True

    def _feed_stop(
        self, device_id: str, device: _Device, request_uuid: str, now: float
    ) -> bool:
        stop = next((p for p in device.stops if p.stop_uuid == request_uuid), None)
        if stop is None:
            _LOGGER.debug(
                "Stop push for unknown request %s on %s dropped",
                _request_id(request_uuid),
                device_id,
            )
            return False
        if stop.reached_at is not None:
            return False
        if now - stop.sent_at >= self._listen_max_s:
            _LOGGER.debug(
                "Stop push for request %s on %s arrived outside its listening "
                "window (%.1f s after sending); no event",
                _request_id(request_uuid),
                device_id,
                now - stop.sent_at,
            )
            return False
        stop.reached_at = now
        self._emit(
            RingEvent(
                kind="stop_reached_tracker",
                device_id=device_id,
                request_id=_request_id(stop.stop_uuid),
                seconds_since_accepted=None,
                seconds_since_sent=now - stop.sent_at,
            )
        )
        return True

    def _confirm_start(
        self,
        device_id: str,
        session: _Session,
        arrived_at: float,
        *,
        replayed: bool = False,
    ) -> None:
        session.started_at = arrived_at
        self._release_waiters(session, WaitResult.STARTED)
        since_accepted = (
            None
            if session.accepted_at is None or replayed
            else arrived_at - session.accepted_at
        )
        self._emit(
            RingEvent(
                kind="ring_start_confirmed",
                device_id=device_id,
                request_id=_request_id(session.play_uuid),
                seconds_since_accepted=since_accepted,
                seconds_since_sent=None,
            )
        )

    def _emit(self, event: RingEvent) -> None:
        for callback in list(self._subscribers.get(_device_key(event.device_id), ())):
            try:
                callback(event)
            except Exception:  # noqa: BLE001 - one subscriber must not block others
                _LOGGER.exception(
                    "Ring event subscriber failed for %s (%s)",
                    event.device_id,
                    event.kind,
                )

    def _start_timer(
        self,
        loop: asyncio.AbstractEventLoop,
        delay: float,
        callback: Callable[[], None],
    ) -> Cancel:
        if self._schedule is not None:
            return self._schedule(delay, callback)
        return loop.call_later(delay, callback).cancel

    @staticmethod
    def _resolve(waiter: _Waiter, result: WaitResult) -> None:
        if not waiter.future.done():
            waiter.future.set_result(result)

    @staticmethod
    def _cancel_timer(waiter: _Waiter) -> None:
        cancel, waiter.cancel_timer = waiter.cancel_timer, None
        if cancel is not None:
            cancel()

    def _release_waiters(self, session: _Session, result: WaitResult) -> None:
        waiters, session.waiters = session.waiters, []
        for waiter in waiters:
            self._cancel_timer(waiter)
            self._resolve(waiter, result)
