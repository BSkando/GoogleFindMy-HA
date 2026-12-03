# tests/test_coordinator_poll_cadence_characterization.py
"""Characterisation of today's automatic poll cadence.

These tests describe what the coordinator does today; they are not a
specification. They pin the moments at which the automatic poll cycle asks
each tracker for its location, so that a later change of the cadence shows up
as a reviewed diff of the expected sequences instead of arriving silently.

The harness drives the real ``_async_update_data`` the way Home Assistant's
``DataUpdateCoordinator`` does: one refresh per tick of a 60 s grid with a
fixed sub-second fraction (``int(loop.time()) + microsecond + interval`` in
``homeassistant/helpers/update_coordinator.py``). A refresh outside the grid
(short retry, button, push fallback) re-anchors the grid, because the core
cancels the pending tick and schedules the next one from the end of that
refresh; ``test_cadence_today_off_grid_refresh_re_anchors_the_grid`` models
exactly that.

Time is a fake clock. It starts at the value of the ``uptime_clock`` fixture
(``tests/helpers/uptime_clock.py``), so every case runs once with an early and
once with a long host uptime. ``time`` in every module of
``uptime_clock.modules`` is replaced by a stand-in whose ``monotonic`` and
``time`` read the fake clock, and ``asyncio.sleep`` in
``coordinator/polling.py`` advances it instead of waiting. Each location request
takes ``_REQUEST_DURATION_S``, so a cycle has a duration *d* > 0.
``device_poll_delay`` is 5 s, but today it is skipped after a request that
returns no location (see ``_SECOND_TRACKER_LAG_S``). The cycle's baseline
(``_last_poll_mono``) is stamped at the END of a cycle, so today an account
interval *x* yields a spacing of ``ceil((x + d) / 60) * 60`` seconds.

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

# Spacing of today's cadence per account interval, ceil((x + d) / 60) * 60 s: the measurement
# this file pins.
_TODAY_SPACING_S = {60: 120, 241: 300, 300: 360}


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


async def _refresh_at(
    coord: GoogleFindMyCoordinator, clock: _FakeClock, mono: float
) -> None:
    """Run one core refresh at ``mono`` and let the cycle it starts finish."""
    clock.advance_to(mono)
    # Keep the cached device list: its 300 s clock is out of scope here.
    coord._last_list_poll_mono = clock.mono
    coord.data = await coord._async_update_data()
    await _drain(coord)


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
    for tick in ticks:
        await _refresh_at(coord, clock, tick)


def _offsets(api: _CadenceAPI, dev_id: str, start: float) -> list[float]:
    """Request moments of one tracker, in seconds after ``start``."""
    return [round(mono - start, 3) for dev, mono in api.calls if dev == dev_id]


def _cycle_offsets(spacing: int) -> list[float]:
    """Expected request moments of the first tracker over the window."""
    return [float(t) for t in range(0, int(_WINDOW_S) + 1, spacing)]


# Today a request that returns no location leaves the device loop through the
# ``if not location:`` branch, whose ``continue`` skips the inter-device sleep
# at the end of the loop body. With idle trackers the second request therefore
# follows the first without ``device_poll_delay``, and the cycle lasts only as
# long as its requests.
_SECOND_TRACKER_LAG_S = _REQUEST_DURATION_S
# Duration d of one cycle over both trackers.
_CYCLE_DURATION_S = 2 * _REQUEST_DURATION_S


@pytest.mark.parametrize("interval", sorted(_TODAY_SPACING_S))
async def test_cadence_today_account_intervals(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, interval: int
) -> None:
    """Today an account interval x is polled every ceil((x + d) / 60) * 60 s."""
    start = uptime_clock.start + _TICK_FRACTION_S
    clock = _FakeClock(start)
    api = _CadenceAPI(clock)
    coord = _make_coordinator(monkeypatch, uptime_clock, clock, api, interval=interval)

    await _run(coord, clock, _grid(start, start + _WINDOW_S))

    spacing = _TODAY_SPACING_S[interval]
    expected_a = _cycle_offsets(spacing)
    expected_b = [t + _SECOND_TRACKER_LAG_S for t in expected_a]
    assert _offsets(api, "trk-a", start) == expected_a
    assert _offsets(api, "trk-b", start) == expected_b
    assert coord._last_poll_mono == pytest.approx(
        start + expected_a[-1] + _CYCLE_DURATION_S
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
    clock.advance_to(start + 200)
    coord.push_updated(reset_baseline=True)
    await _run(coord, clock, _grid(start + 240, start + 720))

    # As without the push: 0, 360, 720.
    assert _offsets(api, "trk-a", start) == [0.0, 360.0, 720.0]
    assert _offsets(api, "trk-b", start) == [
        t + _SECOND_TRACKER_LAG_S for t in [0.0, 360.0, 720.0]
    ]


async def test_cadence_today_force_poll_due_polls_on_the_next_tick(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """``force_poll_due`` makes the next tick poll, whatever the interval."""
    start = uptime_clock.start + _TICK_FRACTION_S
    clock = _FakeClock(start)
    api = _CadenceAPI(clock)
    coord = _make_coordinator(monkeypatch, uptime_clock, clock, api, interval=300)

    await _run(coord, clock, _grid(start, start + 180))
    clock.advance_to(start + 200)
    coord.force_poll_due()
    await _run(coord, clock, _grid(start + 240, start + 720))

    # Next tick after the call is 240; from its end (245) the next due
    # moment is 545, the first tick at or after it 600.
    assert _offsets(api, "trk-a", start) == [0.0, 240.0, 600.0]


async def test_cadence_today_restart_with_a_restored_location(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """After a restart the first poll waits for monotonic time >= interval.

    A fresh coordinator starts with ``_last_poll_mono == 0.0``. With a restored
    location the cold-start shortcut does not apply, so the first cycle is due
    only once the monotonic clock itself has passed the interval: at once on a
    host that has been up for long, but after the remaining interval on a host
    whose clock is still early (for example right after a boot).
    """
    start = uptime_clock.start + _TICK_FRACTION_S
    clock = _FakeClock(start)
    api = _CadenceAPI(clock)
    coord = _make_coordinator(monkeypatch, uptime_clock, clock, api, interval=300)
    coord._device_location_data["trk-a"] = {"latitude": 1.0, "longitude": 2.0}

    await _run(coord, clock, _grid(start, start + 600))

    expected = {"long_uptime": [0.0, 360.0], "early_uptime": [240.0, 600.0]}
    assert _offsets(api, "trk-a", start) == expected[uptime_clock.run]


async def test_cadence_today_off_grid_refresh_re_anchors_the_grid(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A refresh between two ticks re-anchors the grid of all later ticks."""
    start = uptime_clock.start + _TICK_FRACTION_S
    clock = _FakeClock(start)
    api = _CadenceAPI(clock)
    coord = _make_coordinator(monkeypatch, uptime_clock, clock, api, interval=300)

    await _run(coord, clock, _grid(start, start + 60))
    # An off-grid refresh at 90 (short retry, button, push fallback); the core
    # schedules every later tick from it.
    await _run(coord, clock, _grid(start + 90, start + 690))

    # Due at 5 + 300 = 305; the re-anchored grid reaches it at 330, not at
    # 360 as the original grid would. Then due at 335 + 300 = 635, tick 690.
    assert _offsets(api, "trk-a", start) == [0.0, 330.0, 690.0]


# A plausible fix for the manual locate; ``last_seen`` is added per request.
_MANUAL_FIX: dict[str, Any] = {"latitude": 49.89, "longitude": 10.89, "accuracy": 20.0}
_MANUAL_AT_S = 200.0
# The owner cooldown of a manual locate is clamped into
# [_COOLDOWN_OWNER_MIN_S, _COOLDOWN_OWNER_MAX_S] of coordinator/locate.py.
_MANUAL_COOLDOWN_MAX_S = 600.0
# Requests of both trackers over the window, the manual locate of trk-a at
# 200 included. The account cycle keeps its own grid: the manual locate no
# longer moves its baseline. trk-a is due one interval after the POST stamp
# of the manual locate (202.5) and is asked by the first cycle at or after
# that; trk-b keeps its schedule and is asked alone, and so first, in a
# cycle that finds trk-a not yet due. With 900 s the next cycle after trk-a
# is due (1102.5) starts only at 1860, after the window: until the wake-up
# per account, a tracker waits for the account cycle.
_MANUAL_OFFSETS_A = {
    60: [0.0, 120.0, 200.0, *[float(t) for t in range(360, 1801, 120)]],
    300: [0.0, 200.0, 720.0, 1080.0, 1440.0, 1800.0],
    900: [0.0, 200.0],
}
_MANUAL_OFFSETS_B = {
    60: [2.5, 122.5, 240.0, *[float(t) + 2.5 for t in range(360, 1801, 120)]],
    300: [2.5, 360.0, 722.5, 1082.5, 1442.5, 1802.5],
    900: [2.5, 960.0],
}
# End of the last cycle before the manual locate; the locate leaves it.
_MANUAL_BASELINE_S = {60: 125.0, 300: 5.0, 900: 5.0}


@pytest.mark.parametrize("interval", sorted(_MANUAL_OFFSETS_A))
async def test_cadence_manual_locate_anchors_only_its_tracker(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, interval: int
) -> None:
    """A successful manual locate anchors its own tracker on its POST stamp.

    Before the per-tracker schedule it stamped ``_last_poll_mono`` and moved
    both trackers. Now only the anchor of the located tracker moves, to the
    POST stamp of the request; the account baseline and the other tracker
    keep theirs. The per-device cooldown of ``clamp(max(60, x), 60, 600)`` is
    still written (removed with the locate guards), but the poll cycle no
    longer reads it.
    """
    start = uptime_clock.start + _TICK_FRACTION_S
    clock = _FakeClock(start)
    api = _CadenceAPI(clock)
    coord = _make_coordinator(monkeypatch, uptime_clock, clock, api, interval=interval)

    await _run(coord, clock, _grid(start, start + 180))
    clock.advance_to(start + _MANUAL_AT_S)
    api.answer = _MANUAL_FIX
    result = await coord.async_locate_device("trk-a")
    api.answer = None
    await _drain(coord)

    manual_end = start + _MANUAL_AT_S + _REQUEST_DURATION_S
    cooldown_end = manual_end + min(float(interval), _MANUAL_COOLDOWN_MAX_S)
    assert result
    assert coord._last_poll_mono == pytest.approx(start + _MANUAL_BASELINE_S[interval])
    assert coord._poll_anchor_mono["trk-a"] == pytest.approx(manual_end)
    assert coord._device_poll_cooldown_until == {"trk-a": pytest.approx(cooldown_end)}
    assert coord._locate_cooldown_until == {"trk-a": pytest.approx(cooldown_end)}
    # The POST stamp of the manual locate (helpers/locate_clock.py) reads the
    # fake clock as well; the double POSTs at the end of its request.
    assert coord._locate_requested_mono["trk-a"] == pytest.approx(manual_end)
    assert cooldown_end <= manual_end + interval

    await _run(coord, clock, _grid(start + 240, start + _WINDOW_S))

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
# Spacing of the tracker next to the phone, ceil((x + d) / 60) * 60 s as in
# ``_TODAY_SPACING_S``.
_PHONE_TRACKER_SPACING_S = {300: 360, 600: 660, 840: 900, 900: 960}
# Spacing of the phone: the first cycle at or after its POST stamp plus 900 s.
# The first stamp lies inside the cycle, after its start, so a cycle spacing of
# exactly 900 s misses it by that offset and the phone waits a second spacing
# (account interval 840 s). Unchanged by the per-tracker schedule.
_PHONE_SPACING_S = {300: 1080, 600: 1320, 840: 1800, 900: 960}
# Whether the phone is due before the tracker in the cycles that ask it. With an
# account interval of 900 s the tracker is due at its anchor + 900 s, one
# request before the phone, and keeps its place.
_PHONE_ASKED_FIRST = {300: True, 600: True, 840: True, 900: False}


@pytest.mark.parametrize("interval", sorted(_PHONE_SPACING_S))
async def test_cadence_today_phone_row_account_intervals(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, interval: int
) -> None:
    """A phone row is asked at the first cycle after its 900 s have passed.

    From its second request on, the phone is due earlier than the tracker
    (its anchor is older) and is asked first in that cycle: the phone moves
    forward by one request, the tracker back by one in the same cycle. Not so
    with an account interval of 900 s (``_PHONE_ASKED_FIRST``).
    Before the per-tracker schedule both kept the order of the rows, so each
    phone request lay ``_SECOND_TRACKER_LAG_S`` after its cycle start.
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
    window = int(_PHONE_WINDOW_S) + 1
    phone_cycles = list(range(0, window, _PHONE_SPACING_S[interval]))
    first = _PHONE_ASKED_FIRST[interval]
    assert phone == [
        _SECOND_TRACKER_LAG_S,
        *(
            float(t) + (0.0 if first else _SECOND_TRACKER_LAG_S)
            for t in phone_cycles[1:]
        ),
    ]
    # Control: the tracker keeps the spacing of its cycles; it is asked second
    # in the cycles that ask the phone first.
    assert _offsets(api, "trk-a", start) == [
        float(t) + (_SECOND_TRACKER_LAG_S if first and t in phone_cycles[1:] else 0.0)
        for t in range(0, window, _PHONE_TRACKER_SPACING_S[interval])
    ]


async def _run_past_busy_ticks(
    coord: GoogleFindMyCoordinator, clock: _FakeClock, ticks: Iterable[float]
) -> None:
    """Run the refreshes of ``ticks``, leaving out those inside a running cycle.

    A cycle over many rows lasts longer than one tick. A refresh during a
    running cycle starts no new one (``not self._is_polling`` in
    ``_async_update_data``), so a tick the clock has already passed is left
    out instead of being run late.
    """
    for tick in ticks:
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
# cycle spacings seen by the first tracker, set of phone spacings). A cycle
# longer than about 60 s stretches the spacing beyond x + 60 s, and when the
# cycles with and without the phone fall on different ticks the spacing
# alternates. The rows are asked in due order, so the phone and the first
# tracker change places from cycle to cycle and their spacings vary by one
# request (2.5 s). Every phone spacing stays at or above 900 s. Before the
# per-tracker schedule the rows kept their list order and the sets were:
# (48, 0, 300) {420, 480} {1320}; (48, 0, 600) {720, 780} {1500};
# (48, 0, 840) {1020} {1020}; (1, 24, 300) {420} {1260};
# (1, 24, 600) {720} {1440}; (1, 24, 840) {960} {960}; the two cases with
# 900 s are unchanged.
_LATE_PHONE_CASES: dict[tuple[int, int, int], tuple[set[float], set[float]]] = {
    (48, 0, 300): ({420.0, 422.5, 477.5, 480.0}, {1200.0, 1320.0}),
    (48, 0, 600): ({722.5, 777.5, 780.0}, {1380.0, 1500.0}),
    (48, 0, 840): ({962.5, 1017.5, 1020.0}, {1080.0, 1860.0}),
    (48, 0, 900): ({1080.0}, {1080.0}),
    (1, 24, 300): ({417.5, 420.0, 422.5}, {1257.5, 1260.0}),
    (1, 24, 600): ({717.5, 720.0, 722.5}, {1437.5, 1440.0}),
    (1, 24, 840): ({957.5, 960.0, 962.5}, {965.0, 1017.5, 1857.5, 1860.0}),
    (1, 24, 900): ({1020.0}, {1020.0}),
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
