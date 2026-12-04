# tests/test_coordinator_poll_cadence_characterization.py
"""Characterisation of today's automatic poll cadence.

These tests describe what the coordinator does today; they are not a
specification. They pin the moments at which the automatic poll cycle asks
each tracker for its location, so that a later change of the cadence shows up
as a reviewed diff of the expected sequences instead of arriving silently.

The harness drives the real ``_async_update_data`` the way Home Assistant's
``DataUpdateCoordinator`` does: one refresh per tick of a 60 s grid with a
fixed sub-second fraction (``int(loop.time()) + microsecond + interval`` in
``homeassistant/helpers/update_coordinator.py``). A refresh no longer starts a
poll cycle. It stores the pollable rows and arms the wake-up of the account
(``_async_rearm_poll_wake``); only that wake-up starts a cycle. The harness
replaces the timer with ``tests/helpers/poll_wake.py`` and runs ticks and
wake-ups in time order (``_run``); a wake-up at the moment of a tick runs
after it.

Time is a fake clock. It starts at the value of the ``uptime_clock`` fixture
(``tests/helpers/uptime_clock.py``), so every case runs once with an early and
once with a long host uptime. ``time`` in every module of
``uptime_clock.modules`` is replaced by a stand-in whose ``monotonic`` and
``time`` read the fake clock, and ``asyncio.sleep`` in
``coordinator/polling.py`` advances it instead of waiting. Each location request
takes ``_REQUEST_DURATION_S``, so a cycle has a duration *d* > 0.
``device_poll_delay`` is 5 s. Inside a cycle it is the pause before each
tracker, counted from the last POST of that cycle, whatever the previous
request returned (see ``_TRACKER_LAG_S``); between two cycles the wake-up keeps
it (``_last_poll_mono`` + ``device_poll_delay``). Each tracker is due one
interval *x* after its anchor, the POST stamp of its last request, but never
before the request floor (``tracker_request_floor_s()``, at least 300 s after
its previous POST). The request here POSTs at its end, ``_REQUEST_DURATION_S`` after it
starts, and the start offset that would make up for that is still 0, so a
tracker is asked every *x* + ``_REQUEST_DURATION_S`` seconds. Before the
wake-up per account the spacing was ``ceil((x + d) / 60) * 60`` seconds,
because only a tick could start a cycle.

The device list keeps its own 300 s clock (``DEVICE_LIST_POLL_INTERVAL``); it
does not gate the location poll, so the harness keeps the cached list fresh and
leaves that clock out of the measurement.
"""

from __future__ import annotations

import asyncio
import contextlib
import statistics
import time
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock

import pytest

from custom_components.googlefindmy.const import DOMAIN, PHONE_ID_PREFIX
from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.coordinator import main as main_module
from custom_components.googlefindmy.coordinator import polling as polling_module
from custom_components.googlefindmy.NovaApi import nova_request as nova_request_module
from custom_components.googlefindmy.phone_identity import is_phone_id
from tests.helpers.config_entries_stub import make_config_entry
from tests.helpers.poll_wake import WakeRecorder, install_wake_recorder

if TYPE_CHECKING:
    from tests.helpers.uptime_clock import UptimeClock

pytest_plugins = ("tests.helpers.uptime_clock",)
pytestmark = pytest.mark.asyncio

_TICK_S = 60.0
_TICK_FRACTION_S = 0.25
_DEVICE_POLL_DELAY_S = 5
_REQUEST_DURATION_S = 2.5
_WINDOW_S = 1800.0
_MIN_POLL_INTERVAL_S = 60
_WALL_START_S = 1_780_000_000.0
_ENTRY_ID = "entry-cadence"
_STATS_WRITER = f"{DOMAIN}.save_stats_debounced"
# The stored option is a contract with existing installations; the string
# itself is spelled out on purpose.
_OPT_ENABLED = "automatic_polling_enabled"
_TRACKERS = [
    {"id": "trk-a", "name": "Tag A"},
    {"id": "trk-b", "name": "Tag B"},
]

# Spacing of the cadence per account interval x: max(x, floor) plus the time
# from the start of a request to its POST stamp (``_REQUEST_DURATION_S``), the
# measurement this file pins. The test builds the coordinator with the raw
# account values, without the setup correction of stored values, so 60 and 241
# meet the request floor of 300 s. Before the floor per tracker it was x plus
# the same 2.5 s: {60: 62.5, 241: 243.5, 300: 302.5}. Before the wake-up per
# account it was ceil((x + d) / 60) * 60 s: {60: 120, 241: 300, 300: 360}.
_TODAY_SPACING_S = {60: 302.5, 241: 302.5, 300: 302.5}
# Guard against a wake-up loop that never settles in the harness.
_MAX_WAKES_PER_STEP = 1000


class _FakeClock:
    """Monotonic and wall clock that only move when the harness moves them."""

    def __init__(self, mono: float) -> None:
        self.mono = mono
        self.wall = _WALL_START_S

    def advance(self, seconds: float) -> None:
        self.mono += seconds
        self.wall += seconds

    def advance_to(self, mono: float) -> None:
        assert mono >= self.mono, f"clock would run backwards: {mono} < {self.mono}"
        self.advance(mono - self.mono)


class _FakeTime:
    """Stand-in for the ``time`` module, reading the fake clock."""

    def __init__(self, clock: _FakeClock) -> None:
        self._clock = clock

    def monotonic(self) -> float:
        return self._clock.mono

    def time(self) -> float:
        return self._clock.wall

    def __getattr__(self, name: str) -> Any:
        return getattr(time, name)


class _FakeAsyncio:
    """Stand-in for ``asyncio`` whose ``sleep`` advances the fake clock."""

    def __init__(self, clock: _FakeClock) -> None:
        self._clock = clock

    async def sleep(self, delay: float, result: Any = None) -> Any:
        self._clock.advance(float(delay))
        await asyncio.sleep(0)
        return result

    def __getattr__(self, name: str) -> Any:
        return getattr(asyncio, name)


class _Cache:
    async def async_get_cached_value(self, _key: str) -> None:
        return None

    async def async_set_cached_value(self, _key: str, _value: object) -> None:
        return None


class _Bus:
    def async_listen(self, *_args: object, **_kwargs: object) -> Any:
        return lambda: None

    def async_fire(self, *_args: object, **_kwargs: object) -> None:
        return None


class _Hass:
    """Minimal hass that keeps the background tasks a refresh starts."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.bus = _Bus()
        self.data: dict[str, Any] = {DOMAIN: {}}
        self.background: list[asyncio.Task[Any]] = []

    def async_create_task(self, coro: Any, *, name: str | None = None) -> Any:
        return self.loop.create_task(coro, name=name)

    def async_create_background_task(self, coro: Any, *, name: str) -> Any:
        task = self.loop.create_task(coro, name=name)
        self.background.append(task)
        return task


class _CadenceAPI:
    """Stands in for ``api.async_get_device_location`` and logs each request.

    Every request is logged with the fake monotonic time at which it was sent,
    takes ``_REQUEST_DURATION_S`` and calls the transport's dispatch observer
    where the real request POSTs. It returns no location, which leaves the
    location cache as it was, unless ``answer`` holds a fix: then the request
    returns a copy of it, stamped with the fake wall clock as ``last_seen``.
    """

    def __init__(self, clock: _FakeClock) -> None:
        self._clock = clock
        self.calls: list[tuple[str, float]] = []
        self.answer: dict[str, Any] | None = None

    def is_push_ready(self) -> bool:
        return True

    async def async_get_device_location(self, dev_id: str, _dev_name: str) -> Any:
        self.calls.append((dev_id, self._clock.mono))
        self._clock.advance(_REQUEST_DURATION_S)
        nova_request_module._notify_request_dispatch()
        if self.answer is None:
            return {}
        return {**self.answer, "last_seen": self._clock.wall}


def _make_coordinator(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    clock: _FakeClock,
    api: _CadenceAPI,
    *,
    interval: int,
    devices: list[dict[str, Any]] | None = None,
) -> GoogleFindMyCoordinator:
    rows = _TRACKERS if devices is None else devices
    fake_time = _FakeTime(clock)
    for module in uptime_clock.modules:
        monkeypatch.setattr(module, "time", fake_time)
    monkeypatch.setattr(polling_module, "asyncio", _FakeAsyncio(clock))
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.GoogleFindMyCoordinator._async_load_stats",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(main_module, "GoogleFindMyAPI", lambda *_a, **_k: api)
    hass = _Hass(asyncio.get_running_loop())
    coord = GoogleFindMyCoordinator(
        hass,
        cache=_Cache(),
        location_poll_interval=interval,
        min_poll_interval=_MIN_POLL_INTERVAL_S,
        device_poll_delay=_DEVICE_POLL_DELAY_S,
    )
    # A tracker without a stored choice is not polled automatically.
    options = {_OPT_ENABLED: [dev["id"] for dev in rows]}
    entry = make_config_entry(entry_id=_ENTRY_ID, options=options, data={})
    # Not part of the canonical factory (tests/AGENTS.md): the refresh hands
    # its poll cycle to the entry, which hands it to hass.
    entry.async_create_background_task = lambda h, coro, name: (
        h.async_create_background_task(coro, name=name)
    )
    coord.config_entry = entry
    coord.api = api
    # The cadence is measured without the random start offset of the
    # account; ``tests/test_poll_start_offset.py`` covers the offset.
    coord._poll_start_offset_s = 0.0
    install_wake_recorder(coord)
    coord.async_set_updated_data = lambda _data: None
    coord.async_set_update_error = lambda _exc: None
    coord._get_google_home_filter = lambda: None
    coord._is_fcm_ready_soft = lambda: True
    coord._last_device_list = [dict(dev) for dev in rows]
    coord._last_list_poll_mono = clock.mono
    monkeypatch.setattr(coord, "_ensure_service_device_exists", lambda: None)
    monkeypatch.setattr(coord, "_ensure_registry_for_devices", lambda *_a, **_k: 0)
    monkeypatch.setattr(coord, "_refresh_subentry_index", lambda *_a, **_k: None)
    monkeypatch.setattr(
        coord,
        "_async_build_device_snapshot_with_fallbacks",
        AsyncMock(return_value=[]),
    )
    monkeypatch.setattr(coord, "_store_subentry_snapshots", lambda _snap: None)
    return coord


async def _drain(coord: GoogleFindMyCoordinator) -> None:
    """Await the poll cycles a refresh started, then drop the stats writers."""
    hass: _Hass = coord.hass
    # The debounced stats writer is not part of the cadence. Each counted stat
    # cancels the pending writer and schedules a fresh one, so every writer
    # task is cancelled here instead of awaited.
    writers = [t for t in hass.background if t.get_name() == _STATS_WRITER]
    tasks = [t for t in hass.background if t.get_name() != _STATS_WRITER]
    hass.background.clear()
    if tasks:
        await asyncio.gather(*tasks)
    save_task = getattr(coord, "_stats_save_task", None)
    if save_task is not None:
        writers.append(save_task)
    for writer in writers:
        writer.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await writer


async def _fire_wakes(
    coord: GoogleFindMyCoordinator,
    clock: _FakeClock,
    until: float,
    *,
    inclusive: bool,
) -> None:
    """Run the wake-ups of the account up to ``until`` in time order.

    A wake-up whose time the clock has already passed (a cycle ran over it)
    runs at once, as the Home Assistant timer would run it late. Each
    wake-up's cycle finishes before the next wake-up is looked at.
    """
    recorder: WakeRecorder = coord._poll_call_later
    for _ in range(_MAX_WAKES_PER_STEP):
        at = recorder.pending_at
        if at is None or at > until or (at == until and not inclusive):
            return
        clock.advance_to(max(at, clock.mono))
        # Keep the cached device list: its 300 s clock is out of scope here.
        coord._last_list_poll_mono = clock.mono
        recorder.fire_due()
        await _drain(coord)
    raise AssertionError(f"wake-ups did not settle before {until}")


async def _refresh_at(
    coord: GoogleFindMyCoordinator, clock: _FakeClock, mono: float
) -> None:
    """Run one core refresh at ``mono``, then the wake-ups due by then.

    The refresh itself starts no cycle; it arms the wake-up of the account,
    which is ``mono`` itself when a tracker is due. Cycles finish here.
    """
    clock.advance_to(mono)
    # Keep the cached device list: its 300 s clock is out of scope here.
    coord._last_list_poll_mono = clock.mono
    coord.data = await coord._async_update_data()
    await _drain(coord)
    await _fire_wakes(coord, clock, mono, inclusive=True)


async def _advance(
    coord: GoogleFindMyCoordinator, clock: _FakeClock, mono: float
) -> None:
    """Move the clock to ``mono``, running the wake-ups due before it."""
    await _fire_wakes(coord, clock, mono, inclusive=False)
    clock.advance_to(mono)


def _grid(start: float, until: float) -> list[float]:
    """Ticks of the 60 s grid from ``start`` up to and including ``until``."""
    ticks: list[float] = []
    tick = start
    while tick <= until:
        ticks.append(tick)
        tick += _TICK_S
    return ticks


async def _run(
    coord: GoogleFindMyCoordinator, clock: _FakeClock, ticks: Iterable[float]
) -> None:
    """Run ``ticks`` and the wake-ups between them in time order.

    A wake-up at the same moment as a tick runs after it. A tick that a cycle
    has run past runs late, at the end of that cycle: the refresh starts no
    cycle, so its exact moment does not move any request.
    """
    for tick in ticks:
        await _fire_wakes(coord, clock, tick, inclusive=False)
        await _refresh_at(coord, clock, max(tick, clock.mono))


def _offsets(api: _CadenceAPI, dev_id: str, start: float) -> list[float]:
    """Request moments of one tracker, in seconds after ``start``."""
    return [round(mono - start, 3) for dev, mono in api.calls if dev == dev_id]


def _cycle_offsets(spacing: float, until: float = _WINDOW_S) -> list[float]:
    """Expected request moments of the first tracker up to ``until``."""
    count = int(until // spacing)
    return [round(n * spacing, 3) for n in range(count + 1)]


# The pause runs at the start of each tracker after the first, counted from
# the last POST of the cycle, so trk-b follows trk-a by one request plus
# ``device_poll_delay`` in the first cycle as well. Before, a request that
# returned no location skipped the pause and trk-b followed after 2.5 s. From
# the second cycle on the trackers fall due apart: trk-b one request after
# trk-a, while trk-a's cycle is still running. The wake-up for trk-b then waits
# for the end of that cycle plus ``device_poll_delay``, the same lag.
_TRACKER_LAG_S = _REQUEST_DURATION_S + _DEVICE_POLL_DELAY_S


@pytest.mark.parametrize("interval", sorted(_TODAY_SPACING_S))
async def test_cadence_today_account_intervals(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, interval: int
) -> None:
    """An account interval x is polled every max(x, floor) + 2.5 s.

    The 2.5 s are ``_REQUEST_DURATION_S``. Both trackers are asked in the
    first cycle; from then on each has its own cycle, trk-b
    ``_TRACKER_LAG_S`` after trk-a.
    """
    start = uptime_clock.start + _TICK_FRACTION_S
    clock = _FakeClock(start)
    api = _CadenceAPI(clock)
    coord = _make_coordinator(monkeypatch, uptime_clock, clock, api, interval=interval)

    await _run(coord, clock, _grid(start, start + _WINDOW_S))

    spacing = _TODAY_SPACING_S[interval]
    expected_a = _cycle_offsets(spacing)
    expected_b = [t + _TRACKER_LAG_S for t in expected_a]
    assert _offsets(api, "trk-a", start) == expected_a
    assert _offsets(api, "trk-b", start) == expected_b
    assert coord._last_poll_mono == pytest.approx(
        start + expected_b[-1] + _REQUEST_DURATION_S
    )


async def test_cadence_push_without_device_ids_moves_no_poll(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A push without device ids moves no schedule.

    Before the per-tracker schedule such a push reset the baseline of the
    whole account and moved both trackers to 540. A location report now
    anchors only the trackers it names; a push that names none reports no
    tracker and leaves every schedule and the account baseline as it was.
    """
    start = uptime_clock.start + _TICK_FRACTION_S
    clock = _FakeClock(start)
    api = _CadenceAPI(clock)
    coord = _make_coordinator(monkeypatch, uptime_clock, clock, api, interval=300)

    await _run(coord, clock, _grid(start, start + 180))
    await _advance(coord, clock, start + 200)
    coord.push_updated(reset_baseline=True)
    await _run(coord, clock, _grid(start + 240, start + 720))

    # As without the push (before the wake-up per account: 0, 360, 720, and
    # trk-b 2.5 s after trk-a; before the pause per tracker trk-b started at
    # 2.5).
    assert _offsets(api, "trk-a", start) == [0.0, 302.5, 605.0]
    assert _offsets(api, "trk-b", start) == [7.5, 310.0, 612.5]


# ``force_poll_due`` at 200 and at 400 s with an account interval of 900 s:
# request moments of trk-a and trk-b up to 1500 s. At 200 the request floor of
# trk-a (300 s after its POST at 2.5) still holds, so the poll waits for it;
# at 400 it has passed, so the poll runs at once. Before the floor per tracker
# (interval 300, force at 200): a [0, 200, 502.5], b [2.5, 202.5, 510];
# before the wake-up per account: 0, 240 (next tick), 600.
_FORCE_INTERVAL_S = 900
_FORCE_OFFSETS = {
    200.0: ([0.0, 302.5, 1205.0], [7.5, 310.0, 1212.5]),
    400.0: ([0.0, 400.0, 1302.5], [7.5, 407.5, 1310.0]),
}


@pytest.mark.parametrize("force_at", sorted(_FORCE_OFFSETS))
async def test_cadence_force_poll_due_polls_at_once(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, force_at: float
) -> None:
    """``force_poll_due`` polls at once, but not inside the request floor.

    It makes every tracker due and arms the wake-up for that moment; a tracker
    still inside its floor is asked when the floor ends. Before the wake-up
    per account the poll waited for the next tick.
    """
    start = uptime_clock.start + _TICK_FRACTION_S
    clock = _FakeClock(start)
    api = _CadenceAPI(clock)
    coord = _make_coordinator(
        monkeypatch, uptime_clock, clock, api, interval=_FORCE_INTERVAL_S
    )

    await _run(coord, clock, _grid(start, start + 180))
    await _advance(coord, clock, start + force_at)
    coord.force_poll_due()
    first_tick = (int(force_at // _TICK_S) + 1) * _TICK_S
    await _run(coord, clock, _grid(start + first_tick, start + 1500))

    expected_a, expected_b = _FORCE_OFFSETS[force_at]
    assert _offsets(api, "trk-a", start) == expected_a
    assert _offsets(api, "trk-b", start) == expected_b


async def test_cadence_today_restart_with_a_restored_location(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """After a restart without stored anchors the first poll runs at once.

    A tracker without an anchor is due at once, with or without a restored
    location, and the uptime of the host no longer matters. Before the
    wake-up per account the first cycle waited until the monotonic clock
    itself had passed the interval: 0 and 360 on a host up for long, 240 and
    600 on a host whose clock was still early.
    """
    start = uptime_clock.start + _TICK_FRACTION_S
    clock = _FakeClock(start)
    api = _CadenceAPI(clock)
    coord = _make_coordinator(monkeypatch, uptime_clock, clock, api, interval=300)
    coord._device_location_data["trk-a"] = {"latitude": 1.0, "longitude": 2.0}

    await _run(coord, clock, _grid(start, start + 600))

    assert _offsets(api, "trk-a", start) == [0.0, 302.5]
    assert _offsets(api, "trk-b", start) == [7.5, 310.0]


async def test_cadence_off_grid_refresh_moves_no_request(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A refresh between two ticks moves no request.

    It still re-anchors the grid of later ticks, but a tick no longer starts
    a cycle.
    """
    start = uptime_clock.start + _TICK_FRACTION_S
    clock = _FakeClock(start)
    api = _CadenceAPI(clock)
    coord = _make_coordinator(monkeypatch, uptime_clock, clock, api, interval=300)

    await _run(coord, clock, _grid(start, start + 60))
    # An off-grid refresh at 90 (short retry, button, push fallback); the core
    # schedules every later tick from it.
    await _run(coord, clock, _grid(start + 90, start + 690))

    # As without the refresh. Before the wake-up per account the re-anchored
    # grid decided: 0, 330, 690.
    assert _offsets(api, "trk-a", start) == [0.0, 302.5, 605.0]
    assert _offsets(api, "trk-b", start) == [7.5, 310.0, 612.5]


# A plausible fix for the manual locate; ``last_seen`` is added per request.
_MANUAL_FIX: dict[str, Any] = {"latitude": 49.89, "longitude": 10.89, "accuracy": 20.0}
_MANUAL_AT_S = 400.0
# Requests of both trackers over the window when trk-a is located by hand at
# 400. With 60 and 300 s the automatic request of trk-a POSTed at 305, so the
# request floor (300 s) still holds at 400: the manual locate is refused,
# sends nothing and both trackers keep their schedule. With 900 s the floor
# has passed: the manual locate is sent and moves only trk-a, which is due one
# interval after its POST stamp (402.5); trk-b keeps its schedule. Before the
# floor per tracker the manual locate ran at 200 for every interval and was
# never refused:
#   60:  a [0, 62.5, 125, 187.5, 200, 265, ...], b [2.5, 70, 132.5, ...]
#   300: a [0, 200, 502.5, 805, ...], b [2.5, 305, 607.5, ...]
#   900: a [0, 200, 1102.5], b [2.5, 905]
# Before the wake-up per account a tracker waited for the next cycle of the
# account on the tick grid.
_MANUAL_OFFSETS_A = {
    60: _cycle_offsets(302.5),
    300: _cycle_offsets(302.5),
    900: [0.0, 400.0, 1302.5],
}
_MANUAL_OFFSETS_B = {
    60: [t + _TRACKER_LAG_S for t in _cycle_offsets(302.5, 1800.0 - _TRACKER_LAG_S)],
    300: [t + _TRACKER_LAG_S for t in _cycle_offsets(302.5, 1800.0 - _TRACKER_LAG_S)],
    900: [7.5, 910.0],
}
# Anchor of trk-a after the manual locate: its POST stamp when it was sent,
# else the POST of the automatic request at 302.5.
_MANUAL_ANCHOR_S = {60: 305.0, 300: 305.0, 900: 402.5}
# End of the last cycle before the manual locate; the locate leaves it.
_MANUAL_BASELINE_S = {60: 312.5, 300: 312.5, 900: 10.0}


@pytest.mark.parametrize("interval", sorted(_MANUAL_OFFSETS_A))
async def test_cadence_manual_locate_anchors_only_its_tracker(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, interval: int
) -> None:
    """A manual locate anchors only its own tracker, and only past the floor.

    Before the per-tracker schedule it stamped ``_last_poll_mono`` and moved
    both trackers. Now a sent locate moves only the anchor of the located
    tracker, to the POST stamp of the request; the account baseline and the
    other tracker keep theirs. Inside the request floor of the tracker the
    locate is refused and sends nothing. The per-device cooldowns are gone.
    """
    start = uptime_clock.start + _TICK_FRACTION_S
    clock = _FakeClock(start)
    api = _CadenceAPI(clock)
    coord = _make_coordinator(monkeypatch, uptime_clock, clock, api, interval=interval)

    await _run(coord, clock, _grid(start, start + 360))
    await _advance(coord, clock, start + _MANUAL_AT_S)
    calls_before = len(api.calls)
    api.answer = _MANUAL_FIX
    result = await coord.async_locate_device("trk-a")
    api.answer = None
    await _drain(coord)

    sent = len(api.calls) > calls_before
    assert bool(result) is sent
    assert sent is (interval == 900)
    assert coord._last_poll_mono == pytest.approx(start + _MANUAL_BASELINE_S[interval])
    anchor = start + _MANUAL_ANCHOR_S[interval]
    assert coord._poll_anchor_mono["trk-a"] == pytest.approx(anchor)
    assert coord._device_poll_cooldown_until == {}
    assert not hasattr(coord, "_locate_cooldown_until")
    # The POST stamp of the manual locate (helpers/locate_clock.py) reads the
    # fake clock as well; the double POSTs at the end of its request.
    assert coord._locate_requested_mono["trk-a"] == pytest.approx(anchor)

    await _run(coord, clock, _grid(start + 420, start + _WINDOW_S))

    assert _offsets(api, "trk-a", start) == _MANUAL_OFFSETS_A[interval]
    assert _offsets(api, "trk-b", start) == _MANUAL_OFFSETS_B[interval]


# A phone listed without a canonical ID: its automatic request is the phone
# locate action. Without an own value it runs on the class default
# ``PHONE_DEFAULT_POLL_INTERVAL_S`` (900 s), anchored at the POST stamp of its
# previous request. Before the per-tracker schedule it was gated by a floor of
# the same 900 s, checked at its turn inside the cycle; the schedule checks it
# when the cycle starts and orders the rows by due time.
_PHONE_ID = f"{PHONE_ID_PREFIX}cadence"
_PHONE_ROWS: list[dict[str, Any]] = [
    {"id": "trk-a", "name": "Tag A"},
    {"id": _PHONE_ID, "name": "Phone", "locate_route": "phone"},
]
_PHONE_WINDOW_S = 5400.0
# Request moments of the phone. It is due 900 s after its POST stamp and asked
# then, 902.5 s apart; when the tracker's cycle is running at that moment, the
# phone waits for its end plus ``device_poll_delay``. In the first cycle it
# follows the tracker after the pause (7.5). Before the pause per tracker it
# started at 2.5: {300: [2.5, 905, 1807.5, ...], 600: [2.5, 905, 1810, ...],
# 840: [2.5, 905, 1807.5, ...], 900: [2.5, 910, 1812.5, ...]}. Before the
# wake-up per account the phone waited for the first cycle on the tick grid at
# or after its due time, spacing {300: 1080, 600: 1320, 840: 1800, 900: 960}.
_PHONE_OFFSETS = {
    300: [7.5, 915.0, 1822.5, 2730.0, 3637.5, 4545.0],
    600: [7.5, 910.0, 1815.0, 2717.5, 3622.5, 4525.0],
    840: [7.5, 910.0, 1812.5, 2715.0, 3617.5, 4520.0],
    900: [7.5, 910.0, 1812.5, 2715.0, 3617.5, 4520.0],
}
# Spacings of the tracker next to the phone: x + ``_REQUEST_DURATION_S``. The
# phone's cycle no longer holds the tracker up. Before the pause per tracker
# 300 s also showed 307.5; before the wake-up per account ceil((x + d) / 60) *
# 60 s: {300: 360, 600: 660, 840: 900, 900: 960}.
_PHONE_TRACKER_GAPS_S = {
    300: {302.5},
    600: {602.5},
    840: {842.5},
    900: {902.5},
}


@pytest.mark.parametrize("interval", sorted(_PHONE_OFFSETS))
async def test_cadence_today_phone_row_account_intervals(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, interval: int
) -> None:
    """A phone row is asked once its 900 s have passed, not on a tick.

    The phone and the tracker each have their own wake-up; neither waits for
    the cycle of the other beyond its end plus ``device_poll_delay``.
    """
    assert is_phone_id(_PHONE_ID)
    start = uptime_clock.start + _TICK_FRACTION_S
    clock = _FakeClock(start)
    api = _CadenceAPI(clock)
    coord = _make_coordinator(
        monkeypatch, uptime_clock, clock, api, interval=interval, devices=_PHONE_ROWS
    )

    await _run(coord, clock, _grid(start, start + _PHONE_WINDOW_S))

    phone = _offsets(api, _PHONE_ID, start)
    gaps = [b - a for a, b in zip(phone, phone[1:], strict=False)]
    print(
        f"PHONE_GAP konto={interval} n={len(gaps)} min={min(gaps):g} "
        f"mittel={statistics.fmean(gaps):g} max={max(gaps):g}"
    )
    assert len(gaps) >= 2
    assert phone == _PHONE_OFFSETS[interval]
    assert min(gaps) >= 900.0
    # Control: the tracker keeps its own spacing next to the phone.
    tracker = _offsets(api, "trk-a", start)
    assert tracker[0] == 0.0
    assert {b - a for a, b in zip(tracker, tracker[1:], strict=False)} == (
        _PHONE_TRACKER_GAPS_S[interval]
    )


async def _run_past_busy_ticks(
    coord: GoogleFindMyCoordinator, clock: _FakeClock, ticks: Iterable[float]
) -> None:
    """Run ``ticks`` and the wake-ups between them, leaving out busy ticks.

    A cycle over many rows lasts longer than one tick. A refresh starts no
    cycle, so a tick the clock has already passed is left out instead of
    being run late.
    """
    for tick in ticks:
        await _fire_wakes(coord, clock, tick, inclusive=False)
        if tick < clock.mono:
            continue
        await _refresh_at(coord, clock, tick)


def _late_phone_rows(before: int, after: int) -> list[dict[str, Any]]:
    """``before`` idle trackers, the phone row, then ``after`` idle trackers."""
    rows: list[dict[str, Any]] = [
        {"id": f"trk-{i:02d}", "name": f"Tag {i}"} for i in range(before)
    ]
    rows.append({"id": _PHONE_ID, "name": "Phone", "locate_route": "phone"})
    rows += [{"id": f"trk-z{i:02d}", "name": f"Tag Z{i}"} for i in range(after)]
    return rows


_LATE_PHONE_WINDOW_S = 7200.0
# (trackers before the phone, trackers after it, account interval) -> (set of
# spacings seen by the first tracker, set of phone spacings). Each row is
# asked once it is due; a long cycle only delays the rows that fall due while
# it runs, to its end plus ``device_poll_delay``. Every phone spacing stays at
# or above 900 s. Since the pause per tracker a cycle over 49 rows lasts
# 49 * 7.5 s, longer than an interval of 300 s. Before the pause per tracker
# the sets were:
# (48, 0, 300) {302.5, 305, 307.5} {905, 910, 920};
# (48, 0, 600) {602.5} {902.5, 910, 912.5, 920}; (48, 0, 840) {842.5} {902.5};
# (48, 0, 900) {902.5} {912.5, 917.5, 927.5, 932.5};
# (1, 24, 300) {302.5, 307.5} {902.5}; (1, 24, 600) {602.5} {902.5, 905};
# (1, 24, 840) {842.5} {902.5, 925}; (1, 24, 900) {902.5} {902.5, 907.5}.
# Before the wake-up per account a cycle started only on a tick and the sets
# were:
# (48, 0, 300) {420, 422.5, 477.5, 480} {1200, 1320};
# (48, 0, 600) {722.5, 777.5, 780} {1380, 1500};
# (48, 0, 840) {962.5, 1017.5, 1020} {1080, 1860}; (48, 0, 900) {1080} {1080};
# (1, 24, 300) {417.5, 420, 422.5} {1257.5, 1260};
# (1, 24, 600) {717.5, 720, 722.5} {1437.5, 1440};
# (1, 24, 840) {957.5, 960, 962.5} {965, 1017.5, 1857.5, 1860};
# (1, 24, 900) {1020} {1020}.
_LATE_PHONE_CASES: dict[tuple[int, int, int], tuple[set[float], set[float]]] = {
    (48, 0, 300): ({360.0, 367.5}, {967.5}),
    (48, 0, 600): ({602.5}, {902.5, 905.0, 910.0}),
    (48, 0, 840): ({842.5}, {902.5}),
    (48, 0, 900): ({902.5}, {902.5}),
    (1, 24, 300): ({302.5}, {907.5}),
    (1, 24, 600): ({602.5}, {902.5, 905.0}),
    (1, 24, 840): ({842.5}, {902.5}),
    (1, 24, 900): ({902.5}, {902.5}),
}


@pytest.mark.parametrize(("before", "after", "interval"), sorted(_LATE_PHONE_CASES))
async def test_cadence_today_phone_row_late_in_a_long_cycle(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    before: int,
    after: int,
    interval: int,
) -> None:
    """The phone spacing depends on how long the cycles last."""
    start = uptime_clock.start + _TICK_FRACTION_S
    clock = _FakeClock(start)
    api = _CadenceAPI(clock)
    coord = _make_coordinator(
        monkeypatch,
        uptime_clock,
        clock,
        api,
        interval=interval,
        devices=_late_phone_rows(before, after),
    )

    await _run_past_busy_ticks(coord, clock, _grid(start, start + _LATE_PHONE_WINDOW_S))

    phone = _offsets(api, _PHONE_ID, start)
    tracker = _offsets(api, "trk-00", start)
    phone_gaps = {b - a for a, b in zip(phone, phone[1:], strict=False)}
    tracker_gaps = {b - a for a, b in zip(tracker, tracker[1:], strict=False)}
    print(
        f"PHONE_LATE before={before} after={after} account={interval} "
        f"stamp={phone[0] + _REQUEST_DURATION_S:g} cycle={sorted(tracker_gaps)} "
        f"phone={sorted(phone_gaps)}"
    )
    assert len(phone) >= 3
    expected_cycle, expected_phone = _LATE_PHONE_CASES[(before, after, interval)]
    assert tracker_gaps == expected_cycle
    assert phone_gaps == expected_phone
    assert min(phone_gaps) >= 900.0
