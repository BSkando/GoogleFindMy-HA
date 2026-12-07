# tests/test_fcm_receiver_manual_locate.py
"""Tests for manual locate registration and background decode helpers."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from typing import Any

import pytest

from custom_components.googlefindmy.Auth import fcm_receiver_ha as fcm_mod
from custom_components.googlefindmy.Auth.fcm_receiver_ha import FcmReceiverHA


class DummyCache:
    def __init__(self) -> None:
        self.data: dict[str, Any] = {}

    async def get(self, key: str) -> Any:
        return self.data.get(key)

    async def set(self, key: str, value: Any) -> None:
        self.data[key] = value


class DummyEntry:
    def __init__(self, entry_id: str) -> None:
        self.entry_id = entry_id


class DummyCoordinator:
    def __init__(self, entry_id: str, cache: DummyCache, tracked_id: str) -> None:
        self.config_entry = DummyEntry(entry_id)
        self.cache = cache
        self._tracked_id = tracked_id

    def is_device_present(self, device_id: str) -> bool:
        return device_id == self._tracked_id

    def get_device_display_name(self, device_id: str) -> str | None:
        if device_id == self._tracked_id:
            return "Tracked Device"
        return None


def test_manual_locate_registration_and_cleanup(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Registering manual locate stores callbacks and returns cached token."""

    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    device_id = "device-canonic"
    cache = DummyCache()
    coordinator = DummyCoordinator(entry_id, cache, device_id)

    ensure_calls: list[tuple[str, Any]] = []
    start_calls: list[tuple[str, Any]] = []
    register_calls: list[str] = []

    async def fake_ensure(
        eid: str, provided_cache: Any, generation: int | None = None
    ) -> object:
        ensure_calls.append((eid, provided_cache))
        return object()

    async def fake_start(eid: str, provided_cache: Any) -> None:
        start_calls.append((eid, provided_cache))

    async def fake_register(eid: str) -> bool:
        register_calls.append(eid)
        return True

    monkeypatch.setattr(receiver, "_ensure_client_for_entry", fake_ensure)
    monkeypatch.setattr(receiver, "_start_supervisor_for_entry", fake_start)
    monkeypatch.setattr(receiver, "_register_for_fcm_entry", fake_register)

    receiver.creds[entry_id] = {
        "fcm": {"registration": {"token": "token-123"}},
    }

    def manual_callback(canonic: str, payload_hex: str) -> None:
        return None

    async def _run() -> None:
        receiver.register_coordinator(coordinator)
        await asyncio.sleep(0)
        start_calls.clear()

        token = await receiver.async_register_for_location_updates(
            device_id, manual_callback
        )

        assert token == "token-123"
        assert receiver.location_update_callbacks[device_id] is manual_callback
        assert ensure_calls == [(entry_id, cache)]
        assert start_calls == [(entry_id, cache)]
        assert register_calls == []

        await receiver.async_unregister_for_location_updates(device_id)
        assert device_id not in receiver.location_update_callbacks

    asyncio.run(_run())


def test_run_callback_async_uses_thread(monkeypatch: pytest.MonkeyPatch) -> None:
    """The callback helper delegates work to ``asyncio.to_thread`` when available."""

    receiver = FcmReceiverHA()
    invoked: list[tuple[str, str]] = []
    recorded: list[tuple[object, tuple[str, str]]] = []

    async def fake_to_thread(func: Callable[[str, str], Any], /, *args: str) -> None:
        recorded.append((func, args))
        func(*args)

    monkeypatch.setattr(asyncio, "to_thread", fake_to_thread)

    def callback(canonic: str, payload_hex: str) -> None:
        invoked.append((canonic, payload_hex))

    async def _run() -> None:
        await receiver._run_callback_async(callback, "dev-1", "deadbeef")

    asyncio.run(_run())

    assert recorded == [(callback, ("dev-1", "deadbeef"))]
    assert invoked == [("dev-1", "deadbeef")]


def test_process_background_update_uses_thread(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Background decode is awaited directly and schedules a flush."""

    receiver = FcmReceiverHA()
    schedule_calls: list[tuple[str, str]] = []
    decode_calls: list[tuple[str, str]] = []

    async def decode_stub(
        entry_id: str, payload_hex: str
    ) -> tuple[dict[str, Any], bool]:
        decode_calls.append((entry_id, payload_hex))
        return {"latitude": 1.0, "payload": payload_hex, "entry_id": entry_id}, True

    monkeypatch.setattr(receiver, "_decode_background_update_async", decode_stub)
    monkeypatch.setattr(receiver, "_schedule_flush", schedule_calls.append)

    async def _run() -> None:
        await receiver._process_background_update(
            "entry-1", "canonic-1", "c0ffee", {"entry-1", "entry-2"}
        )

    asyncio.run(_run())

    key = ("entry-1", "canonic-1")
    assert key in receiver._pending
    assert receiver._pending[key]["latitude"] == 1.0
    assert receiver._pending_targets[key] == {"entry-1", "entry-2"}
    assert schedule_calls == [key]
    assert decode_calls == [("entry-1", "c0ffee")]
    assert receiver._pending_anchor_map() == {key: True}


# ---------------------------------------------------------------------------
# Readiness gate: fail-closed when the FCM client never reaches STARTED
# ---------------------------------------------------------------------------


class _RunState:
    """Minimal stand-in for FcmPushClientRunState (only STARTED is compared)."""

    STARTED = "STARTED"


class _DummyPc:
    """Push client double exposing only the polled ``run_state`` attribute."""

    def __init__(self, run_state: object) -> None:
        self.run_state = run_state


def _wire_manual_locate(
    monkeypatch: pytest.MonkeyPatch,
    receiver: FcmReceiverHA,
    entry_id: str,
    cache: DummyCache,
) -> None:
    """Stub every collaborator the readiness gate calls before the poll loop."""

    async def _ensure_client(eid: str, c: Any, generation: int | None = None) -> object:
        return object()

    async def _start(eid: str, c: Any) -> None:
        return None

    async def _ensure_token(eid: str) -> str:
        return "token-123"

    async def _persist(eid: str, tok: str) -> None:
        return None

    monkeypatch.setattr(
        receiver, "_select_manual_locate_entry", lambda cid: (entry_id, cache)
    )
    monkeypatch.setattr(receiver, "_ensure_client_for_entry", _ensure_client)
    monkeypatch.setattr(receiver, "_start_supervisor_for_entry", _start)
    monkeypatch.setattr(receiver, "_ensure_token_for_entry", _ensure_token)
    # The post-reconnect refresh reads the token strictly entry-scoped via
    # ``_entry_scoped_fcm_token`` (production seam), which via
    # ``_ensure_token_for_entry`` agrees with the token above.  Stub it to the
    # same value so the refresh sees an unchanged token by default; rotation and
    # fail-closed tests override this seam explicitly.  The cross-entry scoping
    # test deliberately leaves it unstubbed to exercise the real strict read.
    monkeypatch.setattr(receiver, "_entry_scoped_fcm_token", lambda eid: "token-123")
    monkeypatch.setattr(receiver, "_update_token_routing", lambda tok, ids: None)
    monkeypatch.setattr(receiver, "_persist_routing_token", _persist)
    monkeypatch.setattr(fcm_mod, "FcmPushClientRunState", _RunState)


@pytest.mark.asyncio
async def test_manual_locate_fails_closed_when_never_started(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A client that never reaches STARTED yields None and leaves no callback.

    Regression for the deterministic first-run locate timeout: the gate used to
    fall through to ``return token`` (fail-open), handing a token to a listener
    that was not yet connected so the caller blocked until an opaque 30s timeout.
    """
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    device_id = "device-canonic"
    cache = DummyCache()
    _wire_manual_locate(monkeypatch, receiver, entry_id, cache)

    receiver.pcs[entry_id] = _DummyPc(run_state="CONNECTING")  # type: ignore[assignment]

    # Do not actually sleep through the readiness budget.
    async def _no_sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr(asyncio, "sleep", _no_sleep)

    def manual_callback(canonic: str, payload_hex: str) -> None:
        return None

    token = await receiver.async_register_for_location_updates(
        device_id, manual_callback
    )

    assert token is None
    assert device_id not in receiver.location_update_callbacks


@pytest.mark.asyncio
async def test_manual_locate_returns_token_when_started(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """HA happy path: STARTED within budget returns the token, keeps the callback."""
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    device_id = "device-canonic"
    cache = DummyCache()
    _wire_manual_locate(monkeypatch, receiver, entry_id, cache)

    receiver.pcs[entry_id] = _DummyPc(run_state=_RunState.STARTED)  # type: ignore[assignment]

    def manual_callback(canonic: str, payload_hex: str) -> None:
        return None

    token = await receiver.async_register_for_location_updates(
        device_id, manual_callback
    )

    assert token == "token-123"
    assert receiver.location_update_callbacks[device_id] is manual_callback


@pytest.mark.asyncio
async def test_manual_locate_reads_replacement_client_during_poll(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A supervisor restart that swaps in a STARTED client mid-poll is honored.

    Regression (Codex): the gate captured ``pc`` once before waiting.  When a
    concurrent ``_start_supervisor_for_entry`` restart discards that client and
    replaces ``self.pcs[entry_id]`` with a fresh one that reaches STARTED, the
    stale object never transitions, so fail-closed used to abort a request the
    replacement client could actually serve.  The loop must re-read the live
    entry client during the poll.
    """
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    device_id = "device-canonic"
    cache = DummyCache()
    _wire_manual_locate(monkeypatch, receiver, entry_id, cache)

    stale = _DummyPc(run_state="CONNECTING")
    started = _DummyPc(run_state=_RunState.STARTED)
    receiver.pcs[entry_id] = stale  # type: ignore[assignment]

    # Simulate a concurrent supervisor restart swapping the entry client in
    # while the readiness gate is between polls (on the first ``await sleep``).
    swapped = {"done": False}

    async def _swap_then_no_sleep(_seconds: float) -> None:
        if not swapped["done"]:
            receiver.pcs[entry_id] = started  # type: ignore[assignment]
            swapped["done"] = True

    monkeypatch.setattr(asyncio, "sleep", _swap_then_no_sleep)

    def manual_callback(canonic: str, payload_hex: str) -> None:
        return None

    token = await receiver.async_register_for_location_updates(
        device_id, manual_callback
    )

    assert token == "token-123"
    assert receiver.location_update_callbacks[device_id] is manual_callback


# ---------------------------------------------------------------------------
# First-locate delivery reconnect (AP1, T-A): a fresh session can reach STARTED
# yet not deliver the first push until it reconnects.  The trigger fires only
# for a *young* session that has *not yet delivered* a data message.
# ---------------------------------------------------------------------------


class _ReconnectPc:
    """Push client double exposing run_state, persistent_ids and async stop()."""

    def __init__(
        self,
        run_state: object,
        persistent_ids: list[str] | None = None,
        started_monotonic: float | None = None,
        first_data_message_delivered: bool = False,
    ) -> None:
        self.run_state = run_state
        self.persistent_ids = list(persistent_ids or [])
        # Delivery proof read by ``_needs_first_locate_reconnect`` (split from
        # ``persistent_ids``, which now carries only the RMQ2 receipt list).
        self._first_data_message_delivered = first_data_message_delivered
        # STARTED-transition anchor consumed by ``_session_age_s``. Defaults to
        # "just reached STARTED" (young session) so the common case is terse;
        # the established-session test passes an old timestamp explicitly.
        self._started_monotonic = (
            time.monotonic() if started_monotonic is None else started_monotonic
        )
        self.stopped = False

    async def stop(self) -> None:
        self.stopped = True
        self.run_state = "STOPPED"


async def _no_sleep(_seconds: float) -> None:
    return None


@pytest.mark.asyncio
async def test_manual_locate_forces_reconnect_for_fresh_nondelivering_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Young + no delivery: force one reconnect and serve from the replacement.

    Regression for the deterministic first-locate timeout after a fresh FCM
    registration: the first client reaches STARTED but never receives the push,
    and only a reconnect (a session that subscribes after registration) heals it.
    """
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    device_id = "device-canonic"
    cache = DummyCache()
    _wire_manual_locate(monkeypatch, receiver, entry_id, cache)

    # Young session: the double defaults to a just-now STARTED stamp, so the
    # per-client age gate (``_session_age_s``) is open (age ~0 < _CHURN_WINDOW_S).
    stale = _ReconnectPc(run_state=_RunState.STARTED, persistent_ids=[])
    fresh = _ReconnectPc(run_state=_RunState.STARTED, persistent_ids=[])
    receiver.pcs[entry_id] = stale  # type: ignore[assignment]

    nudged: list[str | None] = []
    monkeypatch.setattr(
        receiver, "nudge_retry", lambda eid=None: bool(nudged.append(eid)) or True
    )

    # The forced-reconnect wait swaps in the replacement on its first sleep,
    # mirroring the supervisor rebuild.  The first readiness wait does not sleep
    # (stale is already STARTED).
    async def _swap_then_no_sleep(_seconds: float) -> None:
        if receiver.pcs[entry_id] is stale:
            receiver.pcs[entry_id] = fresh  # type: ignore[assignment]

    monkeypatch.setattr(asyncio, "sleep", _swap_then_no_sleep)

    def manual_callback(canonic: str, payload_hex: str) -> None:
        return None

    token = await receiver.async_register_for_location_updates(
        device_id, manual_callback
    )

    assert token == "token-123"
    assert stale.stopped is True  # the reconnect actually happened
    assert nudged == [entry_id]  # supervisor nudged to rebuild
    assert receiver.pcs[entry_id] is fresh  # replacement client is live


@pytest.mark.asyncio
async def test_manual_locate_no_reconnect_for_established_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Old session (age >= window): no reconnect, token returned unchanged."""
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    device_id = "device-canonic"
    cache = DummyCache()
    _wire_manual_locate(monkeypatch, receiver, entry_id, cache)

    # Established session: STARTED well beyond _CHURN_WINDOW_S (per-client age).
    stale = _ReconnectPc(
        run_state=_RunState.STARTED,
        persistent_ids=[],
        started_monotonic=time.monotonic() - 100.0,
    )
    receiver.pcs[entry_id] = stale  # type: ignore[assignment]

    nudged: list[str | None] = []
    monkeypatch.setattr(
        receiver, "nudge_retry", lambda eid=None: bool(nudged.append(eid)) or True
    )
    monkeypatch.setattr(asyncio, "sleep", _no_sleep)

    def manual_callback(canonic: str, payload_hex: str) -> None:
        return None

    token = await receiver.async_register_for_location_updates(
        device_id, manual_callback
    )

    assert token == "token-123"
    assert stale.stopped is False
    assert nudged == []
    assert receiver.pcs[entry_id] is stale


@pytest.mark.asyncio
async def test_manual_locate_no_reconnect_when_already_delivered(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Young but already-delivering session: the sharpening suppresses reconnect.

    Protects a healthy HA multi-entry session that the aggregate age anchor might
    otherwise mis-classify as young: a non-empty ``persistent_ids`` proves the
    session already delivered a data message, so no needless reconnect fires.
    """
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    device_id = "device-canonic"
    cache = DummyCache()
    _wire_manual_locate(monkeypatch, receiver, entry_id, cache)

    # Young (default STARTED stamp) but already delivered (delivery proof set).
    stale = _ReconnectPc(run_state=_RunState.STARTED, first_data_message_delivered=True)
    receiver.pcs[entry_id] = stale  # type: ignore[assignment]

    nudged: list[str | None] = []
    monkeypatch.setattr(
        receiver, "nudge_retry", lambda eid=None: bool(nudged.append(eid)) or True
    )
    monkeypatch.setattr(asyncio, "sleep", _no_sleep)

    def manual_callback(canonic: str, payload_hex: str) -> None:
        return None

    token = await receiver.async_register_for_location_updates(
        device_id, manual_callback
    )

    assert token == "token-123"
    assert stale.stopped is False
    assert nudged == []


@pytest.mark.asyncio
async def test_manual_locate_reconnect_fails_closed_when_replacement_never_starts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Forced reconnect whose replacement never reaches STARTED fails closed."""
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    device_id = "device-canonic"
    cache = DummyCache()
    _wire_manual_locate(monkeypatch, receiver, entry_id, cache)

    # Young (default STARTED stamp) and not delivered -> the trigger fires.
    stale = _ReconnectPc(run_state=_RunState.STARTED, persistent_ids=[])
    receiver.pcs[entry_id] = stale  # type: ignore[assignment]

    monkeypatch.setattr(receiver, "nudge_retry", lambda eid=None: True)
    # No replacement ever appears; the post-reconnect wait exhausts its budget.
    monkeypatch.setattr(asyncio, "sleep", _no_sleep)

    def manual_callback(canonic: str, payload_hex: str) -> None:
        return None

    token = await receiver.async_register_for_location_updates(
        device_id, manual_callback
    )

    assert token is None
    assert device_id not in receiver.location_update_callbacks
    assert stale.stopped is True  # reconnect was attempted before failing closed


@pytest.mark.asyncio
async def test_force_first_locate_reconnect_swallows_stop_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stop() error on the dying client is swallowed; the rebuild still runs."""
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    monkeypatch.setattr(fcm_mod, "FcmPushClientRunState", _RunState)

    class _BoomPc(_ReconnectPc):
        async def stop(self) -> None:
            self.stopped = True
            raise RuntimeError("boom")

    stale = _BoomPc(run_state="STOPPED", persistent_ids=[])
    fresh = _ReconnectPc(run_state=_RunState.STARTED, persistent_ids=[])
    receiver.pcs[entry_id] = stale  # type: ignore[assignment]

    nudged: list[str | None] = []
    monkeypatch.setattr(
        receiver, "nudge_retry", lambda eid=None: bool(nudged.append(eid)) or True
    )

    async def _swap(_seconds: float) -> None:
        receiver.pcs[entry_id] = fresh  # type: ignore[assignment]

    monkeypatch.setattr(asyncio, "sleep", _swap)

    result = await receiver._force_first_locate_reconnect(entry_id, stale, 5.0)  # type: ignore[arg-type]

    assert result is fresh
    assert stale.stopped is True
    assert nudged == [entry_id]


@pytest.mark.asyncio
async def test_force_reconnect_excludes_lingering_started_stale(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A stale client still STARTED after a failed stop() is not the replacement.

    Hardens the ``exclude_pc`` guard: if ``stop()`` raised and the stale client
    lingers in STARTED with no replacement swapped in, the post-reconnect wait
    must reject the stale instance and let the budget expire (return ``None`` =
    fail closed), rather than mistake the stale for the fresh client.
    """
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    monkeypatch.setattr(fcm_mod, "FcmPushClientRunState", _RunState)

    class _LingeringPc(_ReconnectPc):
        async def stop(self) -> None:
            # stop() fails and does NOT transition run_state: it lingers STARTED.
            self.stopped = True
            raise RuntimeError("stop failed; client lingers STARTED")

    stale = _LingeringPc(run_state=_RunState.STARTED, persistent_ids=[])
    receiver.pcs[entry_id] = stale  # type: ignore[assignment]

    monkeypatch.setattr(receiver, "nudge_retry", lambda eid=None: True)
    # No replacement is ever swapped in; the stale lingers in STARTED.
    monkeypatch.setattr(asyncio, "sleep", _no_sleep)

    result = await receiver._force_first_locate_reconnect(entry_id, stale, 1.0)  # type: ignore[arg-type]

    assert result is None  # stale-but-STARTED must not be taken as the replacement
    assert stale.stopped is True


@pytest.mark.asyncio
async def test_manual_locate_reconnect_for_slow_startup_fresh_session(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Slow-startup fresh session: churn age is measured from STARTED, not supervisor start.

    Codex #1150 follow-up: the supervisor records ``last_start_monotonic`` before
    ``pc.start()``, and the readiness gate allows a fresh MCS connection ~15-20s
    to reach STARTED.  A session that starts slowly (supervisor start long ago)
    but has only *just* reached STARTED and delivered nothing is exactly the case
    the reconnect must heal.  Anchoring the age on the client's own STARTED stamp
    fires the reconnect here; the old anchor (``last_start_monotonic``, set far in
    the past) would compute age >= _CHURN_WINDOW_S and wrongly skip it.  Setting a
    stale ``last_start_monotonic`` proves the decision no longer depends on it.
    """
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    device_id = "device-canonic"
    cache = DummyCache()
    _wire_manual_locate(monkeypatch, receiver, entry_id, cache)

    # Client only just reached STARTED (young), though the supervisor began the
    # start long ago (slow connection budget consumed before STARTED).
    stale = _ReconnectPc(run_state=_RunState.STARTED, persistent_ids=[])
    fresh = _ReconnectPc(run_state=_RunState.STARTED, persistent_ids=[])
    receiver.pcs[entry_id] = stale  # type: ignore[assignment]
    receiver.last_start_monotonic = time.monotonic() - 100.0  # stale supervisor stamp

    nudged: list[str | None] = []
    monkeypatch.setattr(
        receiver, "nudge_retry", lambda eid=None: bool(nudged.append(eid)) or True
    )

    async def _swap_then_no_sleep(_seconds: float) -> None:
        if receiver.pcs[entry_id] is stale:
            receiver.pcs[entry_id] = fresh  # type: ignore[assignment]

    monkeypatch.setattr(asyncio, "sleep", _swap_then_no_sleep)

    def manual_callback(canonic: str, payload_hex: str) -> None:
        return None

    token = await receiver.async_register_for_location_updates(
        device_id, manual_callback
    )

    assert token == "token-123"
    assert stale.stopped is True  # reconnect fired despite the stale supervisor stamp
    assert nudged == [entry_id]
    assert receiver.pcs[entry_id] is fresh


# ---------------------------------------------------------------------------
# First-locate reconnect serialization (Codex #1150 follow-up): concurrent or
# sequential manual locates for different trackers on the SAME entry must share
# a single reconnect instead of each tearing down the fresh session.
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_first_locate_reconnect_reuses_replacement_on_sequential_call(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A sequential second caller reuses the replacement instead of re-tearing.

    After the first caller reconnects to ``fresh``, ``fresh`` is itself young
    and has not delivered yet, so the naive age/no-delivery gate would fire
    again and tear down the very replacement the first caller just built.  The
    per-entry consumed-latch must make the second caller REUSE ``fresh``.
    """
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    monkeypatch.setattr(fcm_mod, "FcmPushClientRunState", _RunState)

    stale = _ReconnectPc(run_state=_RunState.STARTED, persistent_ids=[])
    fresh = _ReconnectPc(run_state=_RunState.STARTED, persistent_ids=[])
    receiver.pcs[entry_id] = stale  # type: ignore[assignment]

    nudged: list[str | None] = []
    monkeypatch.setattr(
        receiver, "nudge_retry", lambda eid=None: bool(nudged.append(eid)) or True
    )

    async def _swap_then_no_sleep(_seconds: float) -> None:
        if receiver.pcs[entry_id] is stale:
            receiver.pcs[entry_id] = fresh  # type: ignore[assignment]

    monkeypatch.setattr(asyncio, "sleep", _swap_then_no_sleep)

    first = await receiver._reconnect_for_first_locate(entry_id, 5.0)
    assert first is fresh
    assert stale.stopped is True
    assert nudged == [entry_id]

    second = await receiver._reconnect_for_first_locate(entry_id, 5.0)
    assert second is fresh  # reused, not reconnected again
    assert fresh.stopped is False  # replacement was NOT torn down
    assert nudged == [entry_id]  # still exactly one reconnect


@pytest.mark.asyncio
async def test_first_locate_reconnect_serialized_across_concurrent_callers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two concurrent callers on the same entry share one reconnect.

    Regression (Codex #1150): without per-entry serialization the second caller
    entered the reconnect branch independently and stopped the replacement the
    first caller had just waited for, so the first request timed out.  The
    per-entry lock must block the second caller until the first completes, after
    which the consumed-latch makes it reuse the replacement.
    """
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    monkeypatch.setattr(fcm_mod, "FcmPushClientRunState", _RunState)

    nudged: list[str | None] = []
    monkeypatch.setattr(
        receiver, "nudge_retry", lambda eid=None: bool(nudged.append(eid)) or True
    )

    in_crit = asyncio.Event()
    release = asyncio.Event()
    fresh = _ReconnectPc(run_state=_RunState.STARTED, persistent_ids=[])

    class _BarrierPc:
        """Stale client whose stop() parks inside the critical section."""

        def __init__(self) -> None:
            self.run_state: object = _RunState.STARTED
            self.persistent_ids: list[str] = []
            self._started_monotonic = time.monotonic()
            self.stopped = False

        async def stop(self) -> None:
            self.stopped = True
            in_crit.set()  # first caller holds the per-entry lock now
            await release.wait()  # park so the second caller can try to enter
            receiver.pcs[entry_id] = fresh  # type: ignore[assignment]

    stale = _BarrierPc()
    receiver.pcs[entry_id] = stale  # type: ignore[assignment]

    task_a = asyncio.create_task(receiver._reconnect_for_first_locate(entry_id, 5.0))
    await in_crit.wait()  # first caller is mid-reconnect, holding the lock
    task_b = asyncio.create_task(receiver._reconnect_for_first_locate(entry_id, 5.0))
    await asyncio.sleep(0)  # let the second caller run; it must block on the lock
    # B has not completed: it is parked on the per-entry lock the first caller
    # holds. (This alone is necessary, not sufficient -- the decisive proof of
    # serialization is the single reconnect asserted via ``nudged`` below.)
    assert not task_b.done()

    release.set()  # let the first caller finish the single reconnect
    result_a = await task_a
    result_b = await task_b

    assert result_a is fresh
    assert result_b is fresh  # second caller reused the same replacement
    assert fresh.stopped is False  # replacement never torn down
    assert nudged == [entry_id]  # exactly one reconnect happened


@pytest.mark.asyncio
async def test_first_locate_reconnect_relatches_for_new_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A genuinely new session generation is allowed its own single reconnect.

    The consumed-latch is keyed by client identity, not by ``entry_id``: once
    the supervisor rebuilds a brand-new young client (a different object), the
    stored replacement no longer matches, so the next caller may reconnect once
    more.  A key-based latch would wrongly suppress this.
    """
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    monkeypatch.setattr(fcm_mod, "FcmPushClientRunState", _RunState)

    nudged: list[str | None] = []
    monkeypatch.setattr(
        receiver, "nudge_retry", lambda eid=None: bool(nudged.append(eid)) or True
    )

    # State left by a prior reconnect: latch points at a now-superseded client,
    # while the supervisor has installed a brand-new young session (new_pc).
    old_fresh = _ReconnectPc(run_state=_RunState.STARTED, persistent_ids=[])
    receiver._first_locate_reconnect_done[entry_id] = old_fresh  # type: ignore[assignment]
    new_pc = _ReconnectPc(run_state=_RunState.STARTED, persistent_ids=[])
    newest = _ReconnectPc(run_state=_RunState.STARTED, persistent_ids=[])
    receiver.pcs[entry_id] = new_pc  # type: ignore[assignment]

    async def _swap_then_no_sleep(_seconds: float) -> None:
        if receiver.pcs[entry_id] is new_pc:
            receiver.pcs[entry_id] = newest  # type: ignore[assignment]

    monkeypatch.setattr(asyncio, "sleep", _swap_then_no_sleep)

    result = await receiver._reconnect_for_first_locate(entry_id, 5.0)

    assert result is newest  # new generation got its own reconnect
    assert new_pc.stopped is True
    assert nudged == [entry_id]
    assert receiver._first_locate_reconnect_done[entry_id] is newest


@pytest.mark.asyncio
async def test_first_locate_reconnect_fails_closed_when_client_gone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """No live client under the lock yields None (fail closed).

    A concurrent supervisor teardown can pop the entry client between the
    branch pre-check and the lock acquisition; the serialized decision must then
    return None so the caller fails closed instead of dereferencing nothing.
    """
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    monkeypatch.setattr(fcm_mod, "FcmPushClientRunState", _RunState)

    nudged: list[str | None] = []
    monkeypatch.setattr(
        receiver, "nudge_retry", lambda eid=None: bool(nudged.append(eid)) or True
    )

    # self.pcs has no entry for entry_id -> current is None.
    result = await receiver._reconnect_for_first_locate(entry_id, 5.0)

    assert result is None
    assert nudged == []  # no reconnect attempted


@pytest.mark.asyncio
async def test_first_locate_reconnect_uses_current_when_no_longer_fresh(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A client that has since delivered is used as-is, without a reconnect.

    Between the cheap branch pre-check and acquiring the per-entry lock the
    session may have delivered its first push (delivery proof set).  The
    authoritative re-check under the lock must then reuse it, never tear it down.
    """
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    monkeypatch.setattr(fcm_mod, "FcmPushClientRunState", _RunState)

    nudged: list[str | None] = []
    monkeypatch.setattr(
        receiver, "nudge_retry", lambda eid=None: bool(nudged.append(eid)) or True
    )

    delivered = _ReconnectPc(
        run_state=_RunState.STARTED, first_data_message_delivered=True
    )
    receiver.pcs[entry_id] = delivered  # type: ignore[assignment]

    result = await receiver._reconnect_for_first_locate(entry_id, 5.0)

    assert result is delivered  # reused as-is
    assert delivered.stopped is False  # no reconnect
    assert nudged == []


@pytest.mark.asyncio
async def test_first_locate_reconnect_fails_closed_on_unstarted_reuse(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A non-STARTED client reached via the reuse short-circuit fails closed.

    Regression (Codex #1150 follow-up review): a concurrent supervisor swap can
    install a fresh, not-yet-started client between the branch pre-check and the
    per-entry lock. ``_needs_first_locate_reconnect`` is False for a never-
    STARTED client (``_session_age_s`` is None), so the reuse path must NOT hand
    this non-listening client back -- doing so reproduces the very locate
    timeout the fix heals. It must fail closed instead, like the readiness gate.
    """
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    monkeypatch.setattr(fcm_mod, "FcmPushClientRunState", _RunState)

    nudged: list[str | None] = []
    monkeypatch.setattr(
        receiver, "nudge_retry", lambda eid=None: bool(nudged.append(eid)) or True
    )

    # Fresh, not-yet-started client swapped in under the lock: run_state is not
    # STARTED and it never reached STARTED, so the reuse path selects it.
    unstarted = _ReconnectPc(run_state="CONNECTING", persistent_ids=[])
    unstarted._started_monotonic = None  # type: ignore[assignment]  # never STARTED
    receiver.pcs[entry_id] = unstarted  # type: ignore[assignment]

    result = await receiver._reconnect_for_first_locate(entry_id, 5.0)

    assert result is None  # fail closed, not a non-listening client
    assert unstarted.stopped is False  # untouched
    assert nudged == []


@pytest.mark.asyncio
async def test_is_started_false_when_runstate_enum_unavailable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``_is_started`` fails safe when the library run-state enum is unavailable."""
    receiver = FcmReceiverHA()
    monkeypatch.setattr(fcm_mod, "FcmPushClientRunState", None)

    pc = _ReconnectPc(run_state="STARTED", persistent_ids=[])

    assert receiver._is_started(pc) is False  # type: ignore[arg-type]


# ---------------------------------------------------------------------------
# First-locate reconnect: refresh the FCM token after the forced reconnect.
# The reconnect drives a supervisor rebuild that may re-register and rotate the
# entry token; returning the stale token would send the locate to the old
# registration while the live listener is subscribed with the new one (Codex
# #1150 follow-up).
# ---------------------------------------------------------------------------


def _wire_forced_reconnect(
    monkeypatch: pytest.MonkeyPatch,
    receiver: FcmReceiverHA,
    entry_id: str,
) -> list[str | None]:
    """Set up a young, non-delivering session that forces exactly one reconnect."""

    stale = _ReconnectPc(run_state=_RunState.STARTED, persistent_ids=[])
    fresh = _ReconnectPc(run_state=_RunState.STARTED, persistent_ids=[])
    receiver.pcs[entry_id] = stale  # type: ignore[assignment]

    nudged: list[str | None] = []
    monkeypatch.setattr(
        receiver, "nudge_retry", lambda eid=None: bool(nudged.append(eid)) or True
    )

    async def _swap_then_no_sleep(_seconds: float) -> None:
        if receiver.pcs[entry_id] is stale:
            receiver.pcs[entry_id] = fresh  # type: ignore[assignment]

    monkeypatch.setattr(asyncio, "sleep", _swap_then_no_sleep)
    return nudged


@pytest.mark.asyncio
async def test_manual_locate_refreshes_rotated_token_after_reconnect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Rotated token: the refreshed token is returned and routing re-pointed.

    Regression (Codex): the forced reconnect nudges a supervisor rebuild that can
    re-register and rotate the entry FCM token after it was captured.  Returning
    the stale token would hand the locate to the dead registration while the live
    listener subscribes with the new one, reproducing the timeout.
    """
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    device_id = "device-canonic"
    cache = DummyCache()
    _wire_manual_locate(monkeypatch, receiver, entry_id, cache)
    nudged = _wire_forced_reconnect(monkeypatch, receiver, entry_id)

    # The supervisor rebuild rotated the token: _ensure_token_for_entry captured
    # "token-123", but the entry-scoped read now reports the post-reconnect token.
    monkeypatch.setattr(receiver, "_entry_scoped_fcm_token", lambda eid: "token-999")
    routed: list[tuple[str, set[str]]] = []
    monkeypatch.setattr(
        receiver, "_update_token_routing", lambda tok, ids: routed.append((tok, ids))
    )
    persisted: list[tuple[str, str]] = []

    async def _persist(eid: str, tok: str) -> None:
        persisted.append((eid, tok))

    monkeypatch.setattr(receiver, "_persist_routing_token", _persist)

    def manual_callback(canonic: str, payload_hex: str) -> None:
        return None

    token = await receiver.async_register_for_location_updates(
        device_id, manual_callback
    )

    assert token == "token-999"  # the fresh token, not the stale "token-123"
    assert nudged == [entry_id]  # the reconnect actually happened
    # Routing/persist re-pointed at the rotated token (the pre-reconnect path
    # also routes the captured token once; the refresh adds the new one).
    assert ("token-999", {entry_id}) in routed
    assert (entry_id, "token-999") in persisted
    assert receiver.location_update_callbacks[device_id] is manual_callback


@pytest.mark.asyncio
async def test_manual_locate_fails_closed_when_token_missing_after_reconnect(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Token gone after reconnect: fail closed (None) and leave no callback."""
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    device_id = "device-canonic"
    cache = DummyCache()
    _wire_manual_locate(monkeypatch, receiver, entry_id, cache)
    _wire_forced_reconnect(monkeypatch, receiver, entry_id)

    # The re-registration during the rebuild left the entry without a token.
    monkeypatch.setattr(receiver, "_entry_scoped_fcm_token", lambda eid: None)
    routed: list[tuple[str, set[str]]] = []
    monkeypatch.setattr(
        receiver, "_update_token_routing", lambda tok, ids: routed.append((tok, ids))
    )

    def manual_callback(canonic: str, payload_hex: str) -> None:
        return None

    token = await receiver.async_register_for_location_updates(
        device_id, manual_callback
    )

    assert token is None
    assert device_id not in receiver.location_update_callbacks
    # Fails closed before the rotation block: only the pre-reconnect path routed
    # (the captured token once); a missing token is never routed.
    assert routed == [("token-123", {entry_id})]


@pytest.mark.asyncio
async def test_manual_locate_unchanged_token_skips_routing_churn(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Unrotated token: return it unchanged and do not re-point routing.

    Pins the rotation guard: routing is touched only when the token actually
    changed, so a no-op reconnect does not churn the token map.
    """
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    device_id = "device-canonic"
    cache = DummyCache()
    _wire_manual_locate(monkeypatch, receiver, entry_id, cache)
    _wire_forced_reconnect(monkeypatch, receiver, entry_id)

    # The entry-scoped read still reports the captured token (no rotation).
    monkeypatch.setattr(receiver, "_entry_scoped_fcm_token", lambda eid: "token-123")
    routed: list[tuple[str, set[str]]] = []
    monkeypatch.setattr(
        receiver, "_update_token_routing", lambda tok, ids: routed.append((tok, ids))
    )

    def manual_callback(canonic: str, payload_hex: str) -> None:
        return None

    token = await receiver.async_register_for_location_updates(
        device_id, manual_callback
    )

    assert token == "token-123"
    # Only the pre-reconnect path routed the captured token once; the refresh
    # added nothing because the token did not rotate (no churn).
    assert routed == [("token-123", {entry_id})]


@pytest.mark.asyncio
async def test_manual_locate_refresh_stays_entry_scoped_across_accounts(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Multi-account: the post-reconnect refresh stays strictly entry-scoped.

    Regression (Codex #1150 follow-up): a cross-entry lookup (``get_fcm_token``
    had one before it became entry-scoped) returns the first token across all
    accounts.  If the forced reconnect leaves *this* entry momentarily tokenless
    while a *different* entry still holds a token, such a lookup would hand the
    foreign account's token to this entry (routed and returned).  The refresh
    must read strictly entry-scoped and fail closed instead.

    Uses real creds and the real ``_entry_scoped_fcm_token`` (unstubbed), so a
    revert to a cross-entry lookup turns this test red.
    """
    receiver = FcmReceiverHA()
    entry_id = "entry-1"
    device_id = "device-canonic"
    cache = DummyCache()

    async def _ensure_client(eid: str, c: Any, generation: int | None = None) -> object:
        return object()

    async def _start(eid: str, c: Any) -> None:
        return None

    async def _ensure_token(eid: str) -> str:
        return "token-123"

    async def _persist(eid: str, tok: str) -> None:
        return None

    monkeypatch.setattr(
        receiver, "_select_manual_locate_entry", lambda cid: (entry_id, cache)
    )
    monkeypatch.setattr(receiver, "_ensure_client_for_entry", _ensure_client)
    monkeypatch.setattr(receiver, "_start_supervisor_for_entry", _start)
    monkeypatch.setattr(receiver, "_ensure_token_for_entry", _ensure_token)
    routed: list[tuple[str, set[str]]] = []
    monkeypatch.setattr(
        receiver, "_update_token_routing", lambda tok, ids: routed.append((tok, ids))
    )
    monkeypatch.setattr(receiver, "_persist_routing_token", _persist)
    monkeypatch.setattr(fcm_mod, "FcmPushClientRunState", _RunState)

    # Real creds: this entry is tokenless after the rebuild, a *different* account
    # still holds a token.  The strict entry-scoped read must not leak it.  The
    # ``_entry_scoped_fcm_token`` seam is left unstubbed on purpose.
    receiver.creds = {  # type: ignore[assignment]
        entry_id: {},
        "entry-2": {"fcm": {"registration": {"token": "other-account-token"}}},
    }

    # Force exactly one reconnect; the fresh replacement double carries no
    # per-client credentials, so the strict read falls through to creds only.
    _wire_forced_reconnect(monkeypatch, receiver, entry_id)

    def manual_callback(canonic: str, payload_hex: str) -> None:
        return None

    token = await receiver.async_register_for_location_updates(
        device_id, manual_callback
    )

    # Fail closed: the foreign token is never returned to the caller ...
    assert token is None
    assert device_id not in receiver.location_update_callbacks
    # ... and never routed for this entry (only the pre-reconnect path routed the
    # captured token once; the foreign account's token must not appear at all).
    assert ("other-account-token", {entry_id}) not in routed
    assert routed == [("token-123", {entry_id})]


def test_entry_scoped_fcm_token_never_leaks_across_entries() -> None:
    """The strict entry-scoped read stays within its entry (no cross-entry fallback).

    Directly pins the invariant that ``get_fcm_token`` and the post-reconnect token
    refresh both rely on: read persisted creds, then the live client's credentials,
    and fail closed with ``None`` when only *another* entry holds a token.
    """
    receiver = FcmReceiverHA()
    receiver.creds = {  # type: ignore[assignment]
        "entry-1": {"fcm": {"registration": {"token": "tok-1"}}},
        "entry-2": {"fcm": {"registration": {"token": "tok-2"}}},
    }
    # Persisted-creds layer, strictly scoped (never entry-2's token for entry-1).
    assert receiver._entry_scoped_fcm_token("entry-1") == "tok-1"
    assert receiver._entry_scoped_fcm_token("entry-2") == "tok-2"

    # No persisted creds for the entry, but a live client exposes credentials.
    class _CredPc:
        credentials = {"fcm": {"registration": {"token": "live-tok"}}}

    receiver.creds = {  # type: ignore[assignment]
        "entry-3": {},
        "entry-2": {"fcm": {"registration": {"token": "tok-2"}}},
    }
    receiver.pcs["entry-3"] = _CredPc()  # type: ignore[assignment]
    assert receiver._entry_scoped_fcm_token("entry-3") == "live-tok"

    # A live client whose credentials access raises is swallowed (defensive path).
    class _RaisingPc:
        @property
        def credentials(self) -> dict[str, Any]:
            raise RuntimeError("creds unavailable")

    receiver.creds = {  # type: ignore[assignment]
        "entry-4": {},
        "entry-2": {"fcm": {"registration": {"token": "tok-2"}}},
    }
    receiver.pcs["entry-4"] = _RaisingPc()  # type: ignore[assignment]
    assert receiver._entry_scoped_fcm_token("entry-4") is None

    # Live client exposes a credentials dict but with an empty token: fall through
    # to None rather than leak another entry's token.
    class _CredPcEmpty:
        credentials = {"fcm": {"registration": {"token": ""}}}

    receiver.creds = {  # type: ignore[assignment]
        "entry-5": {},
        "entry-2": {"fcm": {"registration": {"token": "tok-2"}}},
    }
    receiver.pcs["entry-5"] = _CredPcEmpty()  # type: ignore[assignment]
    assert receiver._entry_scoped_fcm_token("entry-5") is None

    # Entry is tokenless (no creds, no live client) while another entry has a
    # token: must return None, never the foreign token.
    receiver.pcs.pop("entry-4", None)
    assert receiver._entry_scoped_fcm_token("entry-4") is None
