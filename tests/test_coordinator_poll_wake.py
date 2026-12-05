# tests/test_coordinator_poll_wake.py
"""The wake-up time per account: the only place a poll cycle starts.

A refresh (the 60 s tick of the core) stores the pollable rows and arms one
timer per account, ``_async_rearm_poll_wake``. The timer fires at the earliest
due time of any tracker, never sooner than ``device_poll_delay`` after the end
of the last cycle, and ``_async_on_poll_wake`` starts the cycle for the
trackers due then. Every change of state arms the timer again.

Most cases run on the fake clock of the cadence characterisation with the
timer recorded by ``tests/helpers/poll_wake.py``, once on an early and once on
a long host uptime. The suite stubs ``homeassistant.helpers.update_coordinator``
and ``homeassistant.helpers.event``, so the production coordinator is bound to
the stub base class. Two cases therefore reach the core separately:
``test_core_tick_model_matches_the_core`` holds the tick model used by (l) and
(l2) to the real ``DataUpdateCoordinator``, and (j) runs the wake-up on the
real ``async_call_later`` of a real ``hass``.
"""

from __future__ import annotations

import ast
import asyncio
import inspect
import logging
import sys
import textwrap
from collections.abc import Callable
from datetime import timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock

import pytest

from custom_components.googlefindmy.const import DOMAIN
from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.coordinator import polling as polling_module
from custom_components.googlefindmy.NovaApi import nova_request as nova_request_module
from tests.helpers.poll_wake import WakeRecorder
from tests.test_coordinator_per_tracker_interval import _PostFirstAPI, _setup
from tests.test_coordinator_poll_cadence_characterization import (
    _DEVICE_POLL_DELAY_S,
    _REQUEST_DURATION_S,
    _CadenceAPI,
    _drain,
    _FakeClock,
    _fire_wakes,
)

if TYPE_CHECKING:
    from tests.helpers.uptime_clock import UptimeClock

pytest_plugins = ("tests.helpers.uptime_clock",)

_TOLERANCE_S = 0.001
_TICK_S = 60.0
_A = {"id": "trk-a", "name": "Tag A"}
_B = {"id": "trk-b", "name": "Tag B"}
# The stored option is a contract with existing installations; spelled out.
_OPT_ENABLED = "automatic_polling_enabled"
# Push transport grace before a cycle is forced (``coordinator/polling.py``).
_PUSH_NOT_READY_TIMEOUT_S = 15.0


def _recorder(coord: GoogleFindMyCoordinator) -> WakeRecorder:
    return coord._poll_call_later


async def _tick(coord: GoogleFindMyCoordinator, clock: _FakeClock) -> None:
    """One refresh at the current time; the cached device list stays fresh."""
    coord._last_list_poll_mono = clock.mono
    coord.data = await coord._async_update_data()
    await _drain(coord)


async def _tick_on(coord: GoogleFindMyCoordinator, clock: _FakeClock) -> None:
    """One refresh on a hass that keeps no list of background tasks."""
    coord._last_list_poll_mono = clock.mono
    coord.data = await coord._async_update_data()


def _poll_tasks(coord: GoogleFindMyCoordinator) -> list[asyncio.Task[Any]]:
    return [t for t in coord.hass.background if t.get_name().endswith(".poll_cycle")]


# --------------------------------------------------------------------------
# (a) The wake-up alone carries the cadence.
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_wake_follows_single_tracker_301(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(a) A tracker alone at 301 s: ten POST stamps 301 s apart, no tick after the first.

    The request POSTs as it starts, so its start is its POST stamp. Only the
    first refresh runs; every later cycle starts from the wake-up that the end
    of the previous cycle armed. A tracker without an anchor is asked at once.
    """
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, _PostFirstAPI, devices=[_A], own={"trk-a": 301}
    )

    await _tick(coord, clock)
    await _fire_wakes(coord, clock, start + 301.0 * 9 + 1.0, inclusive=True)

    stamps = [mono for dev, mono in api.calls if dev == "trk-a"]
    assert len(stamps) == 10, stamps
    assert stamps[0] == start
    for earlier, later in zip(stamps, stamps[1:], strict=False):
        assert abs((later - earlier) - 301.0) <= _TOLERANCE_S, stamps


# --------------------------------------------------------------------------
# (b) (e) (h): when no wake-up is armed, and what a tick does.
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_switched_off_tracker_gets_no_wake(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(b) A tracker without an explicit choice wakes nothing; all off arms no timer."""
    coord, clock, _api, start = _setup(
        monkeypatch,
        uptime_clock,
        devices=[_A, _B],
        own={"trk-a": 300, "trk-b": 300},
        enabled=["trk-a"],
    )
    # trk-b is long overdue, trk-a is due in 300 s.
    coord._poll_anchor_mono["trk-b"] = start - 10_000.0
    coord._poll_last_sent_mono["trk-b"] = start - 10_000.0
    coord._poll_anchor_mono["trk-a"] = start
    coord._poll_last_sent_mono["trk-a"] = start

    await _tick(coord, clock)
    assert _recorder(coord).pending_at == pytest.approx(start + 300.0)

    def _update_entry(entry: Any, *, options: dict[str, Any]) -> bool:
        entry.options = options
        return True

    coord.hass.config_entries = SimpleNamespace(async_update_entry=_update_entry)
    coord.async_set_automatic_polling("trk-a", False)

    assert _recorder(coord).pending_at is None
    assert coord._poll_wake_cancel is None


@pytest.mark.asyncio
async def test_disabled_polling_in_system_options_arms_no_wake(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(e) ``pref_disable_polling`` on the entry: no timer, no request."""
    coord, clock, api, _start = _setup(monkeypatch, uptime_clock, devices=[_A])
    coord.config_entry.pref_disable_polling = True

    await _tick(coord, clock)

    assert _recorder(coord).armed == []
    assert coord._poll_wake_cancel is None
    assert api.calls == []


@pytest.mark.asyncio
async def test_tick_alone_starts_no_cycle(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(h) A refresh with a due tracker arms the wake-up for now and asks nothing."""
    coord, clock, api, start = _setup(monkeypatch, uptime_clock, devices=[_A])

    await _tick(coord, clock)

    assert api.calls == []
    assert _poll_tasks(coord) == []
    assert _recorder(coord).pending_at == start


# --------------------------------------------------------------------------
# (c) (d): clocks and teardown.
# --------------------------------------------------------------------------


@pytest.mark.parametrize("jump", [3600.0, -3600.0])
@pytest.mark.asyncio
async def test_wall_clock_jump_keeps_the_wake(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, jump: float
) -> None:
    """(c) A jump of the wall clock leaves the wake-up where it was."""
    coord, clock, _api, start = _setup(
        monkeypatch, uptime_clock, devices=[_A], own={"trk-a": 300}
    )
    coord._poll_anchor_mono["trk-a"] = start
    coord._poll_last_sent_mono["trk-a"] = start
    await _tick(coord, clock)
    before = _recorder(coord).pending_at

    clock.wall += jump
    coord._async_rearm_poll_wake()

    assert before == pytest.approx(start + 300.0)
    assert _recorder(coord).pending_at == before


@pytest.mark.asyncio
async def test_shutdown_removes_the_wake(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(d) ``async_shutdown`` removes the timer; a late call starts nothing."""
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, devices=[_A], own={"trk-a": 300}
    )
    await _tick(coord, clock)
    assert _recorder(coord).pending_at == start
    api.close = AsyncMock(return_value=None)

    await coord.async_shutdown()

    assert _recorder(coord).pending_at is None
    assert coord._poll_wake_cancel is None
    coord._async_on_poll_wake()
    await _drain(coord)
    coord._async_rearm_poll_wake()
    assert api.calls == []
    assert _recorder(coord).pending_at is None


# --------------------------------------------------------------------------
# (f) (i): one cycle at a time, and a gap between cycles.
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_wake_during_cycle_no_second_cycle(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(f) A wake-up while a cycle runs starts no second one; the cycle end arms the next."""
    coord, clock, api, _start = _setup(
        monkeypatch, uptime_clock, devices=[_A], own={"trk-a": 300}
    )
    await _tick(coord, clock)
    assert _recorder(coord).fire_due()
    # The cycle task exists but has not run yet.
    assert len(_poll_tasks(coord)) == 1

    coord._async_on_poll_wake()

    assert len(_poll_tasks(coord)) == 1
    await _drain(coord)
    assert len(api.calls) == 1
    # Armed again by the end of the cycle, for the next due time.
    assert _recorder(coord).pending_at is not None
    assert _recorder(coord).pending_at > clock.mono


@pytest.mark.asyncio
async def test_cycles_respect_device_poll_delay(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(i) Two cycles start at least ``device_poll_delay`` after the previous end.

    trk-b falls due one request after trk-a, while trk-a's cycle still runs.
    """
    coord, clock, _api, start = _setup(
        monkeypatch,
        uptime_clock,
        devices=[_A, _B],
        own={"trk-a": 300, "trk-b": 300},
    )
    gaps: list[float] = []
    original = coord._async_start_poll_cycle

    async def _measured(devices: list[dict[str, Any]], *, force: bool = False) -> None:
        if coord._last_poll_mono:
            gaps.append(clock.mono - coord._last_poll_mono)
        await original(devices, force=force)

    coord._async_start_poll_cycle = _measured

    await _tick(coord, clock)
    await _fire_wakes(coord, clock, start + 1800.0, inclusive=True)

    assert len(gaps) >= 10, gaps
    assert min(gaps) >= _DEVICE_POLL_DELAY_S - _TOLERANCE_S, gaps
    # The bound is reached, so the wake-up does not wait longer than it must.
    assert min(gaps) == pytest.approx(_DEVICE_POLL_DELAY_S)


# --------------------------------------------------------------------------
# (g) (k): push transport not ready.
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_wake_waits_for_push_then_forces(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(g) FCM not ready: the wake-up comes back after 5 s and forces after the grace."""
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, devices=[_A], own={"trk-a": 300}
    )
    coord._is_fcm_ready_soft = lambda: False
    forced: list[bool] = []
    original = coord._async_start_poll_cycle

    async def _seen(devices: list[dict[str, Any]], *, force: bool = False) -> None:
        forced.append(force)
        await original(devices, force=force)

    coord._async_start_poll_cycle = _seen

    await _tick(coord, clock)
    await _fire_wakes(coord, clock, start + _PUSH_NOT_READY_TIMEOUT_S, inclusive=True)

    offsets = [round(at - start, 3) for at in _recorder(coord).armed]
    assert offsets[:4] == [0.0, 5.0, 10.0, 15.0]
    assert forced == [True]
    assert [round(mono - start, 3) for _dev, mono in api.calls] == [15.0]


@pytest.mark.asyncio
async def test_cycle_start_gate_retries_through_a_new_wake(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(k) Push lost between wake-up and cycle start: the short retry arms a wake-up.

    The second gate inside ``_async_start_poll_cycle`` schedules the short
    retry, and a refresh alone no longer starts a cycle. The retry arms the
    wake-up, which starts the cycle once push transport is back.
    """
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, devices=[_A], own={"trk-a": 300}
    )
    retries: list[tuple[float, Callable[[Any], None]]] = []

    def _record_retry(_hass: Any, delay: float, action: Callable[[Any], None]) -> Any:
        retries.append((delay, action))
        return lambda: None

    monkeypatch.setattr(polling_module, "async_call_later", _record_retry)
    coord._dispatch_async_request_refresh = lambda **_kwargs: None
    original = coord._async_start_poll_cycle

    async def _push_lost(devices: list[dict[str, Any]], *, force: bool = False) -> None:
        # Ready at the wake-up, gone when the cycle takes its lock.
        coord._is_fcm_ready_soft = lambda: False
        await original(devices, force=force)

    coord._async_start_poll_cycle = _push_lost

    await _tick(coord, clock)
    assert _recorder(coord).fire_due()
    await _drain(coord)

    assert api.calls == []
    assert [delay for delay, _action in retries] == [5.0]
    assert _recorder(coord).pending_at is None

    coord._is_fcm_ready_soft = lambda: True
    coord._async_start_poll_cycle = original
    clock.advance(5.0)
    retries[0][1](None)

    assert _recorder(coord).pending_at == pytest.approx(start + 5.0)
    assert _recorder(coord).fire_due()
    await _drain(coord)
    assert [round(mono - start, 3) for _dev, mono in api.calls] == [5.0]


# --------------------------------------------------------------------------
# (l) (l2) (m): the 60 s tick of the core survives dense cycles and pushes.
# --------------------------------------------------------------------------


class _CoreTick:
    """The 60 s tick of the core's ``DataUpdateCoordinator``, timing only.

    After each refresh the core schedules the next one at
    ``int(loop.time()) + microsecond + update_interval`` (``_schedule_refresh``).
    ``async_set_updated_data`` removes the pending tick and, with a listener
    registered, schedules it again from now; ``async_update_listeners`` leaves
    it alone. ``test_core_tick_model_matches_the_core`` holds this model to the
    real class. The model assumes one listener, as every entity adds one.
    """

    def __init__(self, coord: GoogleFindMyCoordinator, clock: _FakeClock) -> None:
        self._coord = coord
        self._clock = clock
        self._fraction = clock.mono - int(clock.mono)
        self.next_at: float | None = None
        self.refreshes: list[float] = []
        coord.async_set_updated_data = self.async_set_updated_data

    def schedule(self) -> None:
        self.next_at = int(self._clock.mono) + self._fraction + _TICK_S

    def async_set_updated_data(self, data: Any) -> None:
        self.next_at = None
        self._coord.data = data
        self._coord.last_update_success = True
        self.schedule()
        self._coord.async_update_listeners()


class _ListAPI(_CadenceAPI):
    """A request of ``duration`` seconds; the device list is counted.

    While a request waits, the event loop runs other work. ``during`` is
    awaited with the end of the request so that a tick falling into it runs
    at its own time, as the core's tick does while a cycle waits for the
    network. With ``answer`` set, every request returns a fix stamped with
    the wall clock at its end, so every cycle changes the snapshot.
    """

    def __init__(
        self, clock: _FakeClock, rows: list[dict[str, Any]], duration: float
    ) -> None:
        super().__init__(clock)
        self._rows = rows
        self._duration = duration
        self.list_calls: list[float] = []
        self.during: Callable[[float], Any] | None = None

    async def async_get_basic_device_list(self) -> list[dict[str, Any]]:
        self.list_calls.append(self._clock.mono)
        return [dict(row) for row in self._rows]

    async def async_get_device_location(self, dev_id: str, _dev_name: str) -> Any:
        self.calls.append((dev_id, self._clock.mono))
        end = self._clock.mono + self._duration
        if self.during is not None:
            await self.during(end)
        self._clock.advance_to(end)
        nova_request_module._notify_request_dispatch()
        if self.answer is None:
            return {}
        return {**self.answer, "last_seen": self._clock.wall}


async def _run_with_core_tick(
    coord: GoogleFindMyCoordinator,
    clock: _FakeClock,
    tick: _CoreTick,
    until: float,
    events: list[tuple[float, Callable[[], None]]] | None = None,
) -> None:
    """Run core ticks, wake-ups and ``events`` in time order up to ``until``.

    At equal times the tick goes first, then the wake-up, then the event. The
    device list is left to its own 300 s clock.
    """
    pending = sorted(events or [], key=lambda item: item[0])
    tick.next_at = clock.mono

    async def _refresh() -> None:
        tick.next_at = None
        tick.refreshes.append(clock.mono)
        coord.data = await coord._async_update_data()
        tick.schedule()

    async def _ticks_until(end: float) -> None:
        while tick.next_at is not None and tick.next_at <= end:
            clock.advance_to(max(tick.next_at, clock.mono))
            await _refresh()

    api = coord.api
    if isinstance(api, _ListAPI):
        api.during = _ticks_until
    for _ in range(10_000):
        wake_at = _recorder(coord).pending_at
        event_at = pending[0][0] if pending else None
        times = [t for t in (tick.next_at, wake_at, event_at) if t is not None]
        if not times or min(times) > until:
            return
        at = min(times)
        clock.advance_to(max(at, clock.mono))
        if tick.next_at is not None and tick.next_at == at:
            await _refresh()
            await _drain(coord)
        elif wake_at is not None and wake_at == at:
            _recorder(coord).fire_due()
            await _drain(coord)
        else:
            _at, action = pending.pop(0)
            action()
            await _drain(coord)
    raise AssertionError("the run did not settle")


def _dense_setup(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    *,
    rows: list[dict[str, Any]],
    own: dict[str, int],
    duration: float,
) -> tuple[GoogleFindMyCoordinator, _FakeClock, _ListAPI, float, _CoreTick]:
    coord, clock, _api, start = _setup(monkeypatch, uptime_clock, devices=rows, own=own)
    api = _ListAPI(clock, rows, duration)
    coord.api = api
    tick = _CoreTick(coord, clock)
    return coord, clock, api, start, tick


@pytest.mark.asyncio
async def test_tick_survives_dense_cycles(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(l) Cycle ends every 36 s for 10 min: the tick still runs every 60 s.

    Eight trackers at 300 s, each request 31 s, ``device_poll_delay`` 5 s:
    from the second round on one cycle ends every 36 s. Before the wake-up per
    account the cycle end called ``async_set_updated_data``, which moves the
    tick to 60 s after every cycle end, so the tick (and with it the device
    list, the presence and the button release) would fall behind or stop.

    The first fix changes the crypto status, and ``_set_crypto_status`` moves
    the tick once through ``async_set_updated_data``; the cadence is held from
    the second round on.
    """
    rows = [{"id": f"trk-{i}", "name": f"Tag {i}"} for i in range(8)]
    coord, clock, api, start, tick = _dense_setup(
        monkeypatch,
        uptime_clock,
        rows=rows,
        own={row["id"]: 300 for row in rows},
        duration=31.0,
    )
    # Every cycle brings a new fix, so every cycle end publishes a new
    # snapshot, the case in which the call it guards also stores the data.
    api.answer = {"latitude": 49.89, "longitude": 10.89, "accuracy": 20.0}
    published: list[float] = []
    coord.async_update_listeners = lambda: published.append(clock.mono)

    await _run_with_core_tick(coord, clock, tick, start + 600.0)

    ends = sorted({round(mono - start + 31.0, 3) for _dev, mono in api.calls})
    late = [b - a for a, b in zip(ends, ends[1:], strict=False) if a >= 300.0]
    assert late and max(late) <= 36.0 + _TOLERANCE_S, ends
    refreshes = [round(t - start, 3) for t in tick.refreshes]
    second_round = [t for t in refreshes if t >= 300.0]
    gaps = [b - a for a, b in zip(second_round, second_round[1:], strict=False)]
    assert len(gaps) >= 3, refreshes
    assert max(gaps) <= _TICK_S + _TOLERANCE_S, refreshes
    assert any(at - start >= 300.0 for at in api.list_calls), api.list_calls
    assert len(published) >= 9, len(published)


@pytest.mark.asyncio
async def test_push_keeps_tick_raster(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(l2) A location push every 30 s for 10 min: the tick still runs every 60 s.

    Before, ``push_updated`` called ``async_set_updated_data`` and moved the
    tick to 60 s after every push. After a failed tick a push still marks the
    data as current again.
    """
    coord, clock, _api, start, tick = _dense_setup(
        monkeypatch, uptime_clock, rows=[_A], own={"trk-a": 3600}, duration=1.0
    )
    coord._poll_anchor_mono["trk-a"] = start
    coord._poll_last_sent_mono["trk-a"] = start
    pushes = [
        (start + 15.0 + 30.0 * n, lambda: coord.push_updated(["trk-a"]))
        for n in range(20)
    ]

    await _run_with_core_tick(coord, clock, tick, start + 600.0, pushes)

    assert len(tick.refreshes) >= 9, [round(t - start, 3) for t in tick.refreshes]

    coord.last_update_success = False
    coord.push_updated(["trk-a"])
    assert coord.last_update_success is True


@pytest.mark.asyncio
async def test_cycle_end_notifies_after_the_polling_flag_clears(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(m) Every cycle end notifies the listeners once the cycle is over.

    The notifications for the asked tracker run while the cycle still polls.
    Without one from the end, the polling sensor would read as running until
    the next refresh, also when the snapshot did not change.
    """
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, devices=[_A], own={"trk-a": 300}
    )
    notified: list[bool] = []
    coord.async_update_listeners = lambda: notified.append(coord._is_polling)

    await _tick(coord, clock)
    await _fire_wakes(coord, clock, start, inclusive=True)
    first = len(notified)
    assert notified and notified[-1] is False, notified
    # Same cache, same snapshot: two for the tracker's device lock while the
    # cycle polls, and one from the end after the flag cleared.
    await _fire_wakes(coord, clock, start + 310.0, inclusive=True)
    assert len(api.calls) == 2
    assert notified[first:] == [True, True, False], notified[first:]
    second = len(notified)

    # A fix changes the snapshot: the end still notifies exactly once.
    api.answer = {"latitude": 49.89, "longitude": 10.89, "accuracy": 20.0}
    await _fire_wakes(coord, clock, start + 620.0, inclusive=True)
    assert len(api.calls) == 3
    assert notified[second:].count(False) == 1, notified[second:]
    assert notified[-1] is False, notified[second:]


@pytest.mark.asyncio
async def test_cycle_end_marks_data_current_after_failed_tick(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(m2) After a failed tick a clean cycle makes the entities available again.

    Before, the cycle end called ``async_set_updated_data``, which also set
    ``last_update_success``. With an unchanged snapshot the end still notifies
    once, because availability follows that flag.
    """
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, devices=[_A], own={"trk-a": 300}
    )
    await _tick(coord, clock)
    await _fire_wakes(coord, clock, start, inclusive=True)
    notified: list[float] = []
    coord.async_update_listeners = lambda: notified.append(clock.mono)

    coord.last_update_success = False
    await _fire_wakes(coord, clock, start + 310.0, inclusive=True)

    assert len(api.calls) == 2
    assert coord.last_update_success is True
    # Two for the tracker's device lock, one from the cycle end.
    assert len(notified) == 3


@pytest.mark.asyncio
async def test_core_tick_model_matches_the_core(
    hass: Any, use_real_homeassistant_modules: None
) -> None:
    """The real ``DataUpdateCoordinator`` moves its tick as ``_CoreTick`` says.

    With a listener, ``async_set_updated_data`` replaces the pending tick and
    ``async_update_listeners`` leaves it. Without a listener the core removes
    the tick and schedules none, which is why the model assumes a listener.
    """
    from homeassistant.helpers.update_coordinator import DataUpdateCoordinator

    core = DataUpdateCoordinator(
        hass,
        logging.getLogger(__name__),
        config_entry=None,
        name="tick-probe",
        update_interval=timedelta(seconds=_TICK_S),
        update_method=AsyncMock(return_value=[]),
    )
    remove = core.async_add_listener(lambda: None)
    try:
        armed = core._unsub_refresh
        assert armed is not None

        core.async_update_listeners()
        assert core._unsub_refresh is armed

        core.async_set_updated_data([])
        assert core._unsub_refresh is not None
        assert core._unsub_refresh is not armed
        assert core.last_update_success is True
    finally:
        remove()

    core.async_set_updated_data([])
    assert core._unsub_refresh is None
    await core.async_shutdown()


# --------------------------------------------------------------------------
# (j): the real timer of Home Assistant.
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_wake_runs_on_the_core_timer_and_is_removed_on_unload(
    hass: Any,
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
) -> None:
    """(j) The wake-up fires on ``async_call_later`` and is removed on unload.

    The schedule reads the fake monotonic clock, the timer runs on the loop
    of the real ``hass``; the test moves both by the same amount.

    The timer helper is the one bound by the test helpers of
    ``pytest-homeassistant-custom-component``, from the same core as ``hass``.
    ``use_real_homeassistant_modules`` would import a second core: its
    ``HassJobType`` is not the one ``hass.async_run_hass_job`` compares
    against, and every timer action would land in the executor.
    """
    from pytest_homeassistant_custom_component import common

    async_call_later = common.event.async_call_later
    dt_util = common.dt_util
    async_fire_time_changed_exact = common.async_fire_time_changed_exact
    # The suite's conftest puts a stub under this name; the time helpers patch
    # ``time_tracker_utcnow`` by that name, so the real module goes back.
    monkeypatch.setitem(sys.modules, "homeassistant.helpers.event", common.event)

    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, devices=[_A], own={"trk-a": 300}
    )
    monkeypatch.setattr(polling_module, "async_call_later", async_call_later)
    # The suite's stub of ``callback`` marks nothing; the real decorator sets
    # this flag, and without it Home Assistant runs the action in its
    # executor. ``test_timer_actions_run_on_the_event_loop`` pins the
    # decorator itself.
    monkeypatch.setattr(
        polling_module.PollingOperations._async_on_poll_wake,
        "_hass_callback",
        True,
        raising=False,
    )
    del coord._poll_call_later
    hass.data.setdefault(DOMAIN, {})
    coord.hass = hass
    coord._poll_anchor_mono["trk-a"] = start
    coord._poll_last_sent_mono["trk-a"] = start

    async def _cycle_done() -> None:
        task = coord._poll_cycle_task
        if task is not None:
            await task

    await _tick_on(coord, clock)
    # Taken after the timer was armed, so a jump of 300 s reaches it.
    armed_by = dt_util.utcnow()
    assert coord._poll_wake_cancel is not None
    assert api.calls == []

    clock.advance(300.0)
    async_fire_time_changed_exact(hass, armed_by + timedelta(seconds=300))
    # The timer action runs on the next pass of the loop.
    await hass.async_block_till_done()
    await _cycle_done()
    assert [round(mono - start, 3) for _dev, mono in api.calls] == [300.0]
    assert coord._poll_wake_cancel is not None

    await coord._async_cancel_poll_cycle()

    assert coord._poll_wake_cancel is None
    clock.advance(300.0 + _REQUEST_DURATION_S)
    async_fire_time_changed_exact(hass, armed_by + timedelta(seconds=1000))
    await hass.async_block_till_done()
    assert len(api.calls) == 1


def _decorator_names(node: ast.FunctionDef) -> list[str]:
    names: list[str] = []
    for deco in node.decorator_list:
        target = deco.func if isinstance(deco, ast.Call) else deco
        if isinstance(target, ast.Name):
            names.append(target.id)
        elif isinstance(target, ast.Attribute):
            names.append(target.attr)
    return names


def test_timer_actions_run_on_the_event_loop() -> None:
    """The wake-up and the short retry carry ``@callback``.

    Home Assistant wraps a timer action in a ``HassJob``; a plain function
    without the ``callback`` mark runs in the executor, off the event loop
    (``get_hassjob_callable_job_type``). The suite stubs ``callback`` with a
    decorator that marks nothing, so only the source can show the mark.
    """
    wake = ast.parse(
        textwrap.dedent(
            inspect.getsource(polling_module.PollingOperations._async_on_poll_wake)
        )
    ).body[0]
    assert isinstance(wake, ast.FunctionDef)
    assert "callback" in _decorator_names(wake)

    retry_source = textwrap.dedent(
        inspect.getsource(polling_module.PollingOperations._schedule_short_retry)
    )
    retry_actions = [
        node
        for node in ast.walk(ast.parse(retry_source))
        if isinstance(node, ast.FunctionDef) and node.name == "_cb"
    ]
    assert len(retry_actions) == 1
    assert "callback" in _decorator_names(retry_actions[0])


# --------------------------------------------------------------------------
# Stub of the coordinator (``tests/conftest.py``).
# --------------------------------------------------------------------------


def test_conftest_coordinator_stub_knows_phone_readers(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """The stub carries the two readers of the phone route with their fallbacks."""
    stub = stub_coordinator_factory()(None, cache=None)

    assert stub.is_on_phone_route("device-1") is False
    assert stub.get_phone_status("device-1") is None


# --------------------------------------------------------------------------
# Diagnostics, stale remover and a second forced cycle.
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_poll_schedule_diagnostics_follow_the_wake(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """The diagnostics report the wake-up and each candidate without ids.

    Seconds are never negative: an overdue wake-up or candidate reads 0.0.
    A candidate with one attempt has no measured gap yet.
    """
    coord, clock, _api, start = _setup(
        monkeypatch, uptime_clock, devices=[_A], own={"trk-a": 300}
    )

    await _tick(coord, clock)
    assert coord.poll_schedule_diagnostics() == {
        "next_wake_in_s": 0.0,
        "wake_armed": True,
        # The cadence harness runs without a start offset; no cycle ran yet.
        "start_offset_s": 0.0,
        "last_cycle_s": None,
        "trackers": [{"due_in_s": 0.0, "last_gap_s": None}],
    }

    await _fire_wakes(coord, clock, start, inclusive=True)
    after_first = coord.poll_schedule_diagnostics()
    assert after_first["trackers"][0]["last_gap_s"] is None
    assert after_first["next_wake_in_s"] == after_first["trackers"][0]["due_in_s"]
    # The harness API POSTs at the end of its request, so the anchor is now.
    assert after_first["next_wake_in_s"] == 300.0

    await _fire_wakes(coord, clock, start + 305.0, inclusive=True)
    clock.advance_to(start + 620.0)
    overdue = coord.poll_schedule_diagnostics()
    assert overdue == {
        "next_wake_in_s": 0.0,
        "wake_armed": True,
        "start_offset_s": 0.0,
        # One request of 2.5 s per cycle.
        "last_cycle_s": 2.5,
        # Attempts started at 0 and at the anchor 302.5 (POST at the end).
        "trackers": [{"due_in_s": 0.0, "last_gap_s": 302.5}],
    }
    assert "trk-a" not in repr(overdue)


def test_diagnostics_survive_a_failing_schedule_reader(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """A reader that raises leaves ``poll_schedule`` empty, not the whole dump."""
    from custom_components.googlefindmy import diagnostics  # noqa: PLC0415
    from tests.test_diagnostics_p1_per_device import (  # noqa: PLC0415
        _make_entry_and_hass,
        _patch_registries,
        _PerDeviceCoordinator,
        _run,
    )

    coordinator = _PerDeviceCoordinator(data=[])
    entry, hass = _make_entry_and_hass(coordinator)
    _patch_registries(monkeypatch)

    def _broken() -> dict[str, Any]:
        raise RuntimeError("schedule unreadable")

    coordinator.poll_schedule_diagnostics = _broken  # type: ignore[method-assign]
    caplog.set_level(logging.DEBUG, logger="custom_components.googlefindmy")
    payload = _run(diagnostics.async_get_config_entry_diagnostics(hass, entry))
    assert payload["coordinator"]["poll_schedule"] is None
    assert any(
        "Poll schedule unavailable" in record.getMessage() for record in caplog.records
    ), [record.getMessage() for record in caplog.records]

    coordinator.poll_schedule_diagnostics = lambda: {"wake_armed": False}  # type: ignore[method-assign]
    payload = _run(diagnostics.async_get_config_entry_diagnostics(hass, entry))
    assert payload["coordinator"]["poll_schedule"] == {"wake_armed": False}


@pytest.mark.asyncio
async def test_stale_wake_remover_does_not_raise(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A remover that raises is dropped and logged; the next wake-up is armed."""
    caplog.set_level(logging.DEBUG, logger="custom_components.googlefindmy")
    coord, clock, _api, start = _setup(
        monkeypatch, uptime_clock, devices=[_A], own={"trk-a": 300}
    )

    def _stale() -> None:
        raise RuntimeError("timer already gone")

    coord._poll_wake_cancel = _stale
    await _tick(coord, clock)
    assert _recorder(coord).pending_at == pytest.approx(start)
    assert coord._poll_wake_cancel is not None
    assert coord._poll_wake_cancel is not _stale
    assert any(
        "failed poll wake-up remover" in record.getMessage()
        and "RuntimeError" in record.getMessage()
        for record in caplog.records
    ), [record.getMessage() for record in caplog.records]


@pytest.mark.asyncio
async def test_push_still_missing_forces_the_next_cycle_too(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """(g) continued: with push still missing the next cycle is forced as well.

    The warning comes once; later forced cycles log at debug level only.
    """
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, devices=[_A], own={"trk-a": 300}
    )
    coord._is_fcm_ready_soft = lambda: False
    forced: list[bool] = []
    original = coord._async_start_poll_cycle

    async def _seen(devices: list[dict[str, Any]], *, force: bool = False) -> None:
        forced.append(force)
        await original(devices, force=force)

    coord._async_start_poll_cycle = _seen

    with caplog.at_level(logging.DEBUG):
        await _tick(coord, clock)
        await _fire_wakes(coord, clock, start + 400.0, inclusive=True)

    assert forced == [True, True]
    assert len(api.calls) == 2
    warnings = [r for r in caplog.records if "forcing poll cycle" in r.getMessage()]
    assert [r.levelno for r in warnings] == [logging.WARNING, logging.DEBUG]


@pytest.mark.asyncio
async def test_purge_device_drops_its_candidate(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A purged tracker leaves the candidates; without candidates purge still runs."""
    coord, clock, _api, start = _setup(
        monkeypatch, uptime_clock, devices=[_A], own={"trk-a": 300}
    )
    await _tick(coord, clock)
    assert [row["id"] for row in coord._poll_candidates] == ["trk-a"]
    assert _recorder(coord).pending_at == pytest.approx(start)

    coord.purge_device("trk-a")

    assert coord._poll_candidates == []
    assert _recorder(coord).pending_at is None

    del coord._poll_candidates
    coord.purge_device("trk-a")
    assert not hasattr(coord, "_poll_candidates")
