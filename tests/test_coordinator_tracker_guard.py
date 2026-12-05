# tests/test_coordinator_tracker_guard.py
"""Locks per tracker, the request floor and the release of the locate button.

A location request for one tracker never runs twice at the same time, never
waits behind another request for the same tracker, and never follows the
previous POST of that tracker sooner than ``tracker_request_floor_s()``.
Requests for different trackers run side by side, manual ones next to the
poll cycle.

The coordinator is the real one, built by the harness of
``tests/test_coordinator_poll_cadence_characterization.py``. Time is a fake
clock installed on the module attribute ``time`` of the coordinator modules
(never globally); the pause inside a cycle goes through a stand-in for
``polling.asyncio`` that only replaces ``sleep``. Every case runs once with an
early and once with a long host uptime (``uptime_clock``). The API below holds
each request at its POST or after it on an ``asyncio.Event`` the test sets, so
a "slow answer" is a request the test has not let go yet. Every wait for an
event is bounded and ends in an ``AssertionError`` with a message.
"""

from __future__ import annotations

import ast
import asyncio
import contextlib
import logging
from collections import defaultdict
from collections.abc import Awaitable, Callable
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pytest

from custom_components.googlefindmy import api as api_module
from custom_components.googlefindmy import services
from custom_components.googlefindmy.const import DOMAIN, SERVICE_LOCATE_DEVICE
from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.coordinator import polling as polling_module
from custom_components.googlefindmy.coordinator.helpers.poll_schedule import (
    REQUEST_SKIPPED_FLOOR,
)
from custom_components.googlefindmy.NovaApi import nova_request as nova_request_module
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker import (
    location_request as location_request_module,
)
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker.location_request import (
    LocationRequestNotAcceptedError,
)
from tests.helpers.config_entries_stub import make_config_entry
from tests.helpers.service_doubles import (
    FakeContext,
    FakeServiceCall,
    FakeServiceRegistry,
)
from tests.test_coordinator_poll_cadence_characterization import (
    _TICK_FRACTION_S,
    _FakeAsyncio,
    _FakeClock,
)
from tests.test_coordinator_poll_cadence_characterization import (
    _make_coordinator as _make_cadence_coordinator,
)

if TYPE_CHECKING:
    from tests.helpers.uptime_clock import UptimeClock

pytest_plugins = ("tests.helpers.uptime_clock",)

_FLOOR_S = 300.0
_INTERVAL_S = 900
_ROWS = [{"id": f"trk-{c}", "name": f"Tag {c.upper()}"} for c in "abcde"]
_A, _B, _C, _D, _E = (row["id"] for row in _ROWS)
_FIX: dict[str, Any] = {"latitude": 49.89, "longitude": 10.89, "accuracy": 20.0}
# Iterations of the event loop a bounded wait allows; nothing here waits on
# real time, so a few hundred turns are plenty.
_TURNS = 500
_REFUSAL = "Manual locate for device %s is currently disabled"


class _GateAPI:
    """Stands in for ``api.async_get_device_location`` with steerable timing.

    A request is held before its POST while ``hold[dev]`` is unset, and after
    its POST while ``hold_after[dev]`` is unset. The POST calls the transport's
    dispatch observer, which sets the POST stamp, and is logged with the fake
    clock. ``fail[dev]`` is raised before the POST. The answer is ``{}`` or a
    copy of ``answer[dev]`` stamped with the fake wall clock.
    """

    def __init__(self, clock: _FakeClock) -> None:
        self._clock = clock
        self.entered: list[str] = []
        self.posts: list[tuple[str, float]] = []
        self.hold: dict[str, asyncio.Event] = {}
        self.hold_after: dict[str, asyncio.Event] = {}
        self.posted: defaultdict[str, asyncio.Event] = defaultdict(asyncio.Event)
        self.fail: dict[str, BaseException] = {}
        self.answer: dict[str, dict[str, Any]] = {}

    def is_push_ready(self) -> bool:
        return True

    def post_times(self, dev_id: str) -> list[float]:
        return [mono for dev, mono in self.posts if dev == dev_id]

    async def async_get_device_location(self, dev_id: str, _dev_name: str) -> Any:
        self.entered.append(dev_id)
        gate = self.hold.get(dev_id)
        if gate is not None:
            await gate.wait()
        err = self.fail.get(dev_id)
        if err is not None:
            raise err
        nova_request_module._notify_request_dispatch()
        self.posts.append((dev_id, self._clock.mono))
        self.posted[dev_id].set()
        gate = self.hold_after.get(dev_id)
        if gate is not None:
            await gate.wait()
        fix = self.answer.get(dev_id)
        if fix is None:
            return {}
        return {**fix, "last_seen": self._clock.wall}


class _ReleaseRecorder:
    """Records the release timers of the locate button (``_release_call_later``)."""

    def __init__(self, clock: _FakeClock) -> None:
        self._clock = clock
        self.pending: dict[int, tuple[float, Callable[[Any], None]]] = {}
        self.armed: list[float] = []
        self._next = 0

    def __call__(self, _hass: Any, delay: float, action: Callable[[Any], None]) -> Any:
        key = self._next
        self._next += 1
        target = self._clock.mono + float(delay)
        self.pending[key] = (target, action)
        self.armed.append(target)

        def _remove() -> None:
            self.pending.pop(key, None)

        return _remove


class _Harness:
    def __init__(
        self,
        coord: GoogleFindMyCoordinator,
        clock: _FakeClock,
        api: _GateAPI,
        releases: _ReleaseRecorder,
    ) -> None:
        self.coord = coord
        self.clock = clock
        self.api = api
        self.releases = releases


def _harness(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    *,
    rows: list[dict[str, Any]] | None = None,
    interval: int = _INTERVAL_S,
) -> _Harness:
    start = uptime_clock.start + _TICK_FRACTION_S
    clock = _FakeClock(start)
    api = _GateAPI(clock)
    coord = _make_cadence_coordinator(
        monkeypatch,
        uptime_clock,
        clock,
        api,  # type: ignore[arg-type]
        interval=interval,
        devices=rows if rows is not None else _ROWS[:3],
    )
    releases = _ReleaseRecorder(clock)
    coord._release_call_later = releases  # type: ignore[attr-defined]
    coord.increment_stat = lambda _name: None  # type: ignore[method-assign]
    return _Harness(coord, clock, api, releases)


async def _eventually(check: Callable[[], bool], what: str) -> None:
    """Turn the event loop until ``check`` holds; fail with ``what`` if never."""
    for _ in range(_TURNS):
        if check():
            return
        await asyncio.sleep(0)
    raise AssertionError(f"timed out waiting for: {what}")


async def _bounded(awaitable: Awaitable[Any], what: str) -> Any:
    """Await ``awaitable`` with a short bound; fail with ``what`` on expiry."""
    try:
        return await asyncio.wait_for(awaitable, timeout=5.0)
    except TimeoutError:
        raise AssertionError(f"timed out waiting for: {what}") from None


def _cycle(h: _Harness, *ids: str) -> asyncio.Task[None]:
    rows = [dict(row) for row in _ROWS if row["id"] in ids]
    rows.sort(key=lambda row: ids.index(row["id"]))
    return asyncio.ensure_future(h.coord._async_start_poll_cycle(rows))


def _locate(h: _Harness, dev_id: str, **kwargs: Any) -> asyncio.Task[Any]:
    return asyncio.ensure_future(h.coord.async_locate_device(dev_id, **kwargs))


def _empty_counter(
    monkeypatch: pytest.MonkeyPatch, coord: GoogleFindMyCoordinator
) -> list[str]:
    """Record the trackers the cycle books an empty result for."""
    booked: list[str] = []
    real = coord._note_empty_location_result

    def _note(dev_id: str, dev_name: str) -> None:
        booked.append(dev_id)
        real(dev_id, dev_name)

    monkeypatch.setattr(coord, "_note_empty_location_result", _note)
    return booked


def _listener_log(
    monkeypatch: pytest.MonkeyPatch, coord: GoogleFindMyCoordinator, dev_id: str
) -> list[tuple[bool, bool]]:
    """Record (device lock held, ``can_request_location``) at every notification."""
    seen: list[tuple[bool, bool]] = []
    real = coord.async_update_listeners

    def _notify() -> None:
        seen.append(
            (
                coord._get_device_lock(dev_id).locked(),
                coord.can_request_location(dev_id),
            )
        )
        real()

    monkeypatch.setattr(coord, "async_update_listeners", _notify)
    return seen


# --- (a), (f): a running cycle blocks only the tracker it asks -------------


@pytest.mark.asyncio
async def test_manual_locate_not_blocked_by_other_tracker_cycle(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    h.api.hold[_B] = asyncio.Event()
    cycle = _cycle(h, _B)
    await _eventually(lambda: _B in h.api.entered, "the cycle asks B")

    assert h.coord._is_polling, "the cycle is not running; the check measures nothing"
    assert h.coord.can_request_location(_A) is True, (
        "a cycle asking another tracker blocked the manual locate of A"
    )

    h.api.hold[_B].set()
    await _bounded(cycle, "the cycle ends")


@pytest.mark.asyncio
async def test_manual_locate_blocked_while_same_tracker_requested(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    h.api.hold[_A] = asyncio.Event()
    cycle = _cycle(h, _A)
    await _eventually(lambda: _A in h.api.entered, "the cycle asks A")

    assert h.coord._get_device_lock(_A).locked()
    assert h.coord.can_request_location(_A) is False, (
        "the manual locate of A was offered while the cycle asks A"
    )

    h.api.hold[_A].set()
    await _bounded(cycle, "the cycle ends")


# --- (b), (c), (c2), (c3): manual locate and cycle side by side -------------


@pytest.mark.asyncio
async def test_manual_locate_parallel_to_cycle(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    booked = _empty_counter(monkeypatch, h.coord)
    h.api.hold_after[_A] = asyncio.Event()
    cycle = _cycle(h, _A, _B, _C)
    await _bounded(h.api.posted[_A].wait(), "the POST for A")

    manual = _locate(h, _C)
    await _bounded(h.api.posted[_C].wait(), "the manual POST for C")
    assert h.api.post_times(_C) == h.api.post_times(_A), (
        "the manual POST for C did not go out at once, next to the request for A"
    )
    await _bounded(manual, "the manual locate of C ends")

    caplog.set_level(logging.DEBUG, logger=polling_module.__name__)
    h.clock.advance(30.0)
    h.api.hold_after[_A].set()
    await _bounded(cycle, "the cycle ends")

    assert len(h.api.post_times(_C)) == 1, "the cycle asked C again inside the floor"
    assert _C not in booked, "the skipped C was booked as an empty result"
    assert any(
        "requested within the floor" in rec.getMessage() and "Tag C" in rec.getMessage()
        for rec in caplog.records
    ), "the cycle did not skip C for the floor"


@pytest.mark.asyncio
async def test_never_two_requests_same_tracker(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    h.api.hold[_A] = asyncio.Event()
    manual = _locate(h, _A)
    await _eventually(lambda: _A in h.api.entered, "the manual request for A starts")
    assert _A not in (h.coord._locate_requested_mono or {}), "A has a stamp already"

    cycle = _cycle(h, _A)
    await _bounded(cycle, "the cycle ends without waiting for the manual locate")
    h.api.hold[_A].set()
    await _bounded(manual, "the manual locate of A ends")

    assert h.api.entered.count(_A) == 1, "two requests for A were started"
    assert len(h.api.post_times(_A)) == 1


@pytest.mark.asyncio
async def test_cycle_skips_tracker_with_running_manual_locate(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    booked = _empty_counter(monkeypatch, h.coord)
    h.api.hold_after[_A] = asyncio.Event()
    manual = _locate(h, _A)
    await _bounded(h.api.posted[_A].wait(), "the manual POST for A")

    cycle = _cycle(h, _A, _B)
    try:
        await _bounded(
            h.api.posted[_B].wait(),
            "the POST for B while the manual locate of A still runs",
        )
        assert not h.api.hold_after[_A].is_set()
    finally:
        h.clock.advance(30.0)
        h.api.hold_after[_A].set()
    await _bounded(manual, "the manual locate of A ends")
    await _bounded(cycle, "the cycle ends")

    assert h.api.entered.count(_A) == 1, "the cycle asked A as well"
    assert _A not in booked


@pytest.mark.asyncio
async def test_cycle_rechecks_floor_before_post(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    results: list[Any] = []
    real_guarded = h.coord._async_guarded_request

    async def _guarded(device_id: str, call: Any, **kwargs: Any) -> Any:
        result = await real_guarded(device_id, call, **kwargs)
        results.append((device_id, result))
        return result

    monkeypatch.setattr(h.coord, "_async_guarded_request", _guarded)
    manual_done: list[Any] = []

    class _PauseWithLocate(_FakeAsyncio):
        """The pause before A: the manual locate of A runs and ends in it."""

        async def sleep(self, delay: float, result: Any = None) -> Any:
            await super().sleep(delay, result)
            if not manual_done:
                manual_done.append(await h.coord.async_locate_device(_A))
            return result

    monkeypatch.setattr(polling_module, "asyncio", _PauseWithLocate(h.clock))
    cycle = _cycle(h, _B, _A)
    await _bounded(cycle, "the cycle ends")

    assert manual_done, "the pause never ran, so the check measures nothing"
    assert len(h.api.post_times(_A)) == 1, "the cycle sent A within the floor"
    assert (_A, REQUEST_SKIPPED_FLOOR) in results


# --- (d), (e): spacing inside the cycle, parallel manual locates ------------


@pytest.mark.asyncio
@pytest.mark.parametrize("first", ["empty", "outer_timeout"])
async def test_cycle_spacing_device_poll_delay(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, first: str
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    if first == "outer_timeout":
        # A runs into the outer guard after its POST.
        h.api.hold_after[_A] = asyncio.Event()
        monkeypatch.setattr(polling_module, "POLL_DEVICE_OUTER_TIMEOUT_S", 0.05)
    cycle = _cycle(h, _A, _B)
    await _bounded(cycle, "the cycle ends")

    (post_a,) = h.api.post_times(_A)
    (post_b,) = h.api.post_times(_B)
    assert post_b - post_a >= h.coord.device_poll_delay, (
        f"two POSTs of one cycle only {post_b - post_a} s apart"
    )


@pytest.mark.asyncio
async def test_manual_post_right_after_auto_post_of_other_tracker(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    h.api.answer[_C] = _FIX
    cycle = _cycle(h, _A)
    await _bounded(cycle, "the cycle ends")

    called_at = h.clock.mono
    result = await _bounded(h.coord.async_locate_device(_C), "the manual locate")

    assert result, "the manual locate right after an automatic POST was refused"
    assert h.api.post_times(_C) == [called_at]


@pytest.mark.asyncio
async def test_many_manual_locates_parallel(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock, rows=_ROWS)
    ids = [row["id"] for row in _ROWS]
    for dev_id in ids:
        h.api.hold_after[dev_id] = asyncio.Event()
        h.api.answer[dev_id] = _FIX
    called_at = h.clock.mono
    tasks = [_locate(h, dev_id) for dev_id in ids]
    for dev_id in ids:
        await _bounded(h.api.posted[dev_id].wait(), f"the POST for {dev_id}")

    assert [h.api.post_times(dev_id) for dev_id in ids] == [[called_at]] * len(ids)
    h.clock.advance(30.0)
    for dev_id in ids:
        h.api.hold_after[dev_id].set()
    results = await _bounded(asyncio.gather(*tasks), "the manual locates end")
    assert all(results), "a parallel manual locate was refused"


@pytest.mark.asyncio
async def test_stale_release_removers_are_logged_not_raised(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A release remover that raises is dropped with a log line, on re-arm and unload."""
    caplog.set_level(logging.DEBUG, logger="custom_components.googlefindmy")
    h = _harness(monkeypatch, uptime_clock)

    def _stale() -> None:
        raise RuntimeError("timer already gone")

    # A pending release time, as after a POST.
    h.coord._locate_release_at = lambda _dev: h.clock.mono + 60.0  # type: ignore[method-assign]
    h.coord._button_release_cancel = {_A: _stale}
    h.coord._arm_button_release(_A)
    assert h.coord._button_release_cancel.get(_A) is not _stale
    rearm = [r.getMessage() for r in caplog.records]
    assert any("failed button release remover:" in m for m in rearm), rearm

    caplog.clear()
    h.coord._button_release_cancel = {_A: _stale}
    await h.coord._async_cancel_poll_cycle()
    assert not h.coord._button_release_cancel
    unload = [r.getMessage() for r in caplog.records]
    assert any("failed button release remover at shutdown" in m for m in unload), unload


@pytest.mark.asyncio
async def test_unload_during_manual_locate_leaves_no_handle(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    h.api.hold_after[_A] = asyncio.Event()
    manual = _locate(h, _A)
    await _bounded(h.api.posted[_A].wait(), "the manual POST for A")

    await h.coord._async_cancel_poll_cycle()
    h.api.hold_after[_A].set()
    await _bounded(manual, "the manual locate of A ends")

    assert h.releases.pending == {}, "a release timer outlived the unload"
    assert not h.coord._button_release_cancel


# --- (g), (h), (h2), (h3): the floor follows the POST stamp -----------------


async def _auto_request(h: _Harness, dev_id: str = _A) -> float:
    """Run one cycle over ``dev_id`` with an empty answer; return its POST."""
    await _bounded(_cycle(h, dev_id), "the cycle ends")
    (post,) = h.api.post_times(dev_id)
    return post


@pytest.mark.asyncio
async def test_floor_blocks_manual_after_auto_send(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    post = await _auto_request(h)
    h.clock.advance_to(post + _FLOOR_S - 0.1)
    caplog.set_level(logging.WARNING)

    result = await _bounded(h.coord.async_locate_device(_A), "the manual locate")

    assert result == {}
    assert len(h.api.post_times(_A)) == 1, "a manual locate inside the floor was sent"
    assert any(_REFUSAL % _A in rec.getMessage() for rec in caplog.records)


@pytest.mark.asyncio
async def test_floor_counts_empty_answer(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    post = await _auto_request(h)
    h.clock.advance_to(post + _FLOOR_S - 0.1)
    assert h.coord.can_request_location(_A) is False


@pytest.mark.asyncio
async def test_floor_releases_after_300s(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    post = await _auto_request(h)
    h.clock.advance_to(post + _FLOOR_S)
    assert h.coord.can_request_location(_A) is True


@pytest.mark.asyncio
async def test_floor_ignores_unsent_attempt(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    h.api.fail[_A] = LocationRequestNotAcceptedError(stage="no_fcm_token")
    h.api.hold[_B] = asyncio.Event()
    cycle = _cycle(h, _A, _B)
    await _eventually(lambda: _B in h.api.entered, "the cycle moves on to B")

    assert _A not in (h.coord._locate_requested_mono or {})
    assert h.coord.can_request_location(_A) is True, (
        "an attempt without a POST blocked A while the cycle asks B"
    )
    h.api.hold[_B].set()
    await _bounded(cycle, "the cycle ends")
    assert h.coord.can_request_location(_A) is True


@pytest.mark.asyncio
async def test_button_free_right_after_unsent_manual_attempt(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    seen = _listener_log(monkeypatch, h.coord, _A)
    h.api.fail[_A] = LocationRequestNotAcceptedError(stage="no_fcm_token")

    with contextlib.suppress(Exception):
        await _bounded(h.coord.async_locate_device(_A), "the manual locate")

    assert seen, "no notification at all"
    assert seen[-1] == (False, True), (
        f"last notification saw (lock held, offered) = {seen[-1]}"
    )


@pytest.mark.asyncio
async def test_button_free_right_after_unsent_cycle_attempt(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    seen = _listener_log(monkeypatch, h.coord, _A)
    # The cycle end always notifies last, after the lock is long free; the
    # polling flag tells the notifications inside the cycle apart from it.
    polling: list[bool] = []
    logged = h.coord.async_update_listeners

    def _notify() -> None:
        polling.append(h.coord._is_polling)
        logged()

    monkeypatch.setattr(h.coord, "async_update_listeners", _notify)
    h.api.fail[_A] = LocationRequestNotAcceptedError(stage="no_fcm_token")

    # The first cycle changes the snapshot; the second one ends on an
    # unchanged snapshot, and its end still notifies.
    await _bounded(_cycle(h, _A), "the first cycle ends")
    seen.clear()
    polling.clear()
    await _bounded(_cycle(h, _A), "the second cycle ends")
    assert h.api.entered == [_A, _A], "the second cycle did not ask A"

    in_cycle = [s for s, p in zip(seen, polling, strict=True) if p]
    assert in_cycle, "no notification inside the cycle"
    assert in_cycle[-1] == (False, True), (
        f"last notification inside the cycle saw (lock held, offered) = {in_cycle[-1]}"
    )
    assert seen[-1] == (False, True), (
        f"last notification saw (lock held, offered) = {seen[-1]}"
    )


class _StubCache:
    """Minimal cache the real ``GoogleFindMyAPI`` constructor accepts."""

    entry_id = "entry-tracker-guard"

    async def async_get_cached_value(self, _key: str) -> None:
        return None

    async def async_set_cached_value(self, _key: str, _value: object) -> None:
        return None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("abort", "level", "message"),
    [
        ("unregistered", logging.DEBUG, "Startup race: FCM provider not ready"),
        ("provider_none", logging.ERROR, "Runtime error while getting async location"),
    ],
)
async def test_floor_ignores_pre_post_runtime_abort(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    caplog: pytest.LogCaptureFixture,
    abort: str,
    level: int,
    message: str,
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    real_api = api_module.GoogleFindMyAPI(cache=_StubCache())
    monkeypatch.setattr(real_api, "is_push_ready", lambda: True, raising=False)
    h.coord.api = real_api
    seen = _listener_log(monkeypatch, h.coord, _A)
    if abort == "unregistered":
        monkeypatch.setattr(location_request_module, "_FCM_ReceiverGetter", None)
        monkeypatch.setitem(location_request_module._fcm_receiver_state, "getter", None)
    else:
        monkeypatch.setattr(
            location_request_module, "_FCM_ReceiverGetter", lambda *_a: None
        )
    real_lookup = location_request_module.get_location_data_for_device
    lookups: list[str] = []

    async def _lookup(*args: Any, **kwargs: Any) -> Any:
        lookups.append("entered")
        try:
            return await real_lookup(*args, **kwargs)
        except RuntimeError:
            lookups.append("raised")
            raise

    monkeypatch.setattr(api_module, "get_location_data_for_device", _lookup)
    caplog.set_level(logging.DEBUG, logger=api_module.__name__)

    await _bounded(_cycle(h, _A), "the cycle ends")

    assert lookups == ["entered", "raised"], (
        "the request never reached the provider check, so the empty answer says "
        "nothing about it"
    )
    assert _A not in (h.coord._locate_requested_mono or {})
    assert h.coord.can_request_location(_A) is True
    assert seen and seen[-1] == (False, True)
    assert h.releases.armed == [], "a release was planned without a POST"
    assert any(
        rec.levelno == level and message in rec.getMessage() for rec in caplog.records
    )


# --- (i), (j), (k): release timer, tick and a single POST -------------------


@pytest.mark.asyncio
async def test_button_release_scheduled(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    post = await _auto_request(h)

    assert h.releases.armed == [post + _FLOOR_S]
    assert len(h.releases.pending) == 1
    await h.coord._async_cancel_poll_cycle()
    assert h.releases.pending == {}, "the unload left the release timer behind"


@pytest.mark.asyncio
async def test_manual_locate_keeps_tick(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    h.api.answer[_A] = _FIX
    resets: list[Any] = []
    monkeypatch.setattr(h.coord, "async_set_updated_data", resets.append)

    result = await _bounded(h.coord.async_locate_device(_A), "the manual locate")

    assert result
    assert resets == [], "the manual locate reset the tick of the coordinator"


@pytest.mark.asyncio
async def test_manual_locate_sends_once_without_load(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    h.api.answer[_A] = _FIX

    result = await _bounded(h.coord.async_locate_device(_A), "the manual locate")

    assert result
    assert h.api.entered == [_A]
    assert len(h.api.post_times(_A)) == 1


# --- (l), (m), (n): counting, refusal without waiting, no idle cycles -------


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["floor", "lock"])
async def test_floor_skip_not_counted(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    caplog: pytest.LogCaptureFixture,
    why: str,
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    booked = _empty_counter(monkeypatch, h.coord)
    anchor = h.clock.mono - 10.0
    h.coord._poll_anchor_mono[_A] = anchor
    # A streak an accepted request would end; a skip must leave it alone.
    h.coord._consecutive_transient_auth_failures = 2
    lock = h.coord._get_device_lock(_A)
    if why == "floor":
        h.coord._locate_requested_mono[_A] = h.clock.mono - 1.0
    else:
        await lock.acquire()
    caplog.set_level(logging.DEBUG, logger=polling_module.__name__)
    try:
        await _bounded(_cycle(h, _A), "the cycle ends")
    finally:
        if lock.locked():
            lock.release()

    assert h.api.entered == []
    assert booked == []
    assert h.coord._consecutive_transient_auth_failures == 2
    assert h.coord._poll_anchor_mono[_A] == anchor
    assert any(
        "Completed polling cycle for 0 devices (1 skipped)" in rec.getMessage()
        for rec in caplog.records
    )


@pytest.mark.asyncio
async def test_skipped_and_unaccepted_still_report_the_cycle(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    errors: list[Exception] = []
    monkeypatch.setattr(h.coord, "async_set_update_error", errors.append)
    h.coord._locate_requested_mono[_A] = h.clock.mono - 1.0
    h.api.fail[_B] = LocationRequestNotAcceptedError(stage="server_error", status=503)

    await _bounded(_cycle(h, _A, _B), "the cycle ends")

    assert [type(err).__name__ for err in errors] == ["UpdateFailed"], errors
    assert "latest locate request was accepted" in str(errors[0])


@pytest.mark.asyncio
async def test_service_locate_rejects_busy_tracker_without_waiting(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    h.api.hold_after[_A] = asyncio.Event()
    cycle = _cycle(h, _A)
    await _bounded(h.api.posted[_A].wait(), "the POST of the cycle for A")
    caplog.set_level(logging.DEBUG)

    result = await _bounded(
        h.coord.async_locate_device(_A), "the refusal while the cycle asks A"
    )

    assert result == {}
    assert not h.api.hold_after[_A].is_set(), "the refusal waited for the cycle"
    warnings = [
        rec.getMessage() for rec in caplog.records if rec.levelno == logging.WARNING
    ]
    assert any(_REFUSAL % _A in msg for msg in warnings), warnings
    assert not any("Tag A" in msg for msg in warnings), (
        "the refusal warning carries the display name"
    )
    h.api.hold_after[_A].set()
    await _bounded(cycle, "the cycle ends")


@pytest.mark.asyncio
@pytest.mark.parametrize("posts", [True, False])
async def test_no_idle_cycles_while_manual_locate_runs(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, posts: bool
) -> None:
    h = _harness(monkeypatch, uptime_clock, rows=_ROWS[:1])
    wake = h.coord._poll_call_later
    cycles: list[float] = []
    real_start = h.coord._async_start_poll_cycle

    async def _start(*args: Any, **kwargs: Any) -> None:
        cycles.append(h.clock.mono)
        await real_start(*args, **kwargs)

    monkeypatch.setattr(h.coord, "_async_start_poll_cycle", _start)
    # A refresh stores the candidates; A has no anchor and is due at once.
    h.coord.data = await h.coord._async_update_data()
    gate = h.api.hold_after if posts else h.api.hold
    gate[_A] = asyncio.Event()
    if not posts:
        h.api.fail[_A] = LocationRequestNotAcceptedError(stage="no_fcm_token")
    manual = _locate(h, _A)
    await _eventually(lambda: _A in h.api.entered, "the manual request for A starts")

    h.coord._async_rearm_poll_wake()
    assert wake.pending_at is None, "a wake-up for A is planned while A is locked"
    for _ in range(30):
        h.clock.advance(1.0)
        wake.fire_due()
        await asyncio.sleep(0)
    assert len(cycles) <= 1, f"{len(cycles)} cycles while the manual locate ran"

    gate[_A].set()
    with contextlib.suppress(Exception):
        await _bounded(manual, "the manual locate of A ends")

    stamp = (h.coord._locate_requested_mono or {}).get(_A)
    assert (stamp is not None) is posts
    (cand,) = h.coord._poll_candidate_schedules(
        h.coord._live_poll_candidates(), h.clock.mono
    )[1]
    # Without a stamp A is still due, so the wake-up is now.
    assert wake.pending_at == pytest.approx(max(h.clock.mono, cand.eligible_at()))
    if posts:
        # The empty answer moves no anchor; the floor after its POST holds A.
        assert wake.pending_at == pytest.approx(stamp + _FLOOR_S)


# --- (q) to (v): the mixed release of the locate button on a tracker --------


def _pressed(h: _Harness, *, seen_ago: float | None) -> float:
    """Give A a POST stamp now and a report ``seen_ago`` s old; return the stamp."""
    stamp = h.clock.mono
    h.coord._locate_requested_mono[_A] = stamp
    if seen_ago is not None:
        h.coord._device_location_data[_A] = {
            **_FIX,
            "last_seen": h.clock.wall - seen_ago,
        }
    return stamp


@pytest.mark.asyncio
async def test_tracker_button_free_after_k_when_report_old(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    stamp = _pressed(h, seen_ago=600.0)
    h.clock.advance_to(stamp + 59.9)
    assert h.coord.can_press_locate(_A) is False
    h.clock.advance_to(stamp + 60.0)
    assert h.coord.can_press_locate(_A) is True
    assert h.coord.can_request_location(_A) is False
    h.clock.advance_to(stamp + _FLOOR_S)
    assert h.coord.can_request_location(_A) is True


@pytest.mark.asyncio
async def test_tracker_button_waits_for_fresh_report(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    stamp = _pressed(h, seen_ago=30.0)
    h.clock.advance_to(stamp + 269.9)
    assert h.coord.can_press_locate(_A) is False
    h.clock.advance_to(stamp + 270.0)
    assert h.coord.can_press_locate(_A) is True


@pytest.mark.asyncio
async def test_tracker_button_never_longer_than_floor(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    stamp = _pressed(h, seen_ago=None)
    # A report 10 s after the POST.
    h.coord._device_location_data[_A] = {**_FIX, "last_seen": h.clock.wall + 10.0}
    h.clock.advance_to(stamp + _FLOOR_S - 0.1)
    assert h.coord.can_press_locate(_A) is False
    h.clock.advance_to(stamp + _FLOOR_S)
    assert h.coord.can_press_locate(_A) is True


@pytest.mark.asyncio
async def test_phone_route_button_keeps_floor(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    monkeypatch.setattr(h.coord, "is_on_phone_route", lambda _dev_id: True)
    stamp = _pressed(h, seen_ago=600.0)
    h.clock.advance_to(stamp + 61.0)
    assert h.coord.can_press_locate(_A) is False
    h.clock.advance_to(stamp + _FLOOR_S)
    assert h.coord.can_press_locate(_A) is True


async def _press_through_service(h: _Harness, user_id: str | None) -> None:
    """Call the locate service the way the button does, with ``user_id``."""
    runtime = SimpleNamespace(coordinator=h.coord)
    entry = make_config_entry(
        entry_id="entry-cadence", domain=DOMAIN, runtime_data=runtime
    )
    manager = SimpleNamespace(
        async_entries=lambda domain: [entry] if domain == DOMAIN else [],
        async_get_entry=lambda entry_id: entry if entry_id == entry.entry_id else None,
        async_get_subentries=lambda _entry_id: [],
    )

    async def _get_user(_user_id: str) -> Any:
        return SimpleNamespace(is_admin=True)

    hass = SimpleNamespace(
        config_entries=manager,
        services=FakeServiceRegistry(),
        data={DOMAIN: {"entries": {entry.entry_id: runtime}}},
        auth=SimpleNamespace(async_get_user=_get_user),
    )
    ctx = {
        "resolve_canonical": lambda _hass, _raw_id: (_A, "Tag A"),
        "is_active_entry": lambda _entry: True,
    }
    await services.async_register_services(hass, ctx)
    handler = hass.services.registered[(DOMAIN, SERVICE_LOCATE_DEVICE)]
    call = FakeServiceCall(
        {"device_id": "device-a", "origin": "button"},
        context=FakeContext(user_id=user_id),
    )
    await _bounded(handler(call), "the locate service")


@pytest.mark.asyncio
async def test_button_press_inside_mixed_window_sends(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    monkeypatch.setattr(
        services.dr,
        "async_get",
        lambda _hass: SimpleNamespace(async_get=lambda _id: None),
    )
    stamp = _pressed(h, seen_ago=600.0)
    h.clock.advance_to(stamp + 61.0)

    await _press_through_service(h, "user-1")

    assert len(h.api.post_times(_A)) == 1, (
        "the press inside the mixed window sent nothing"
    )


@pytest.mark.asyncio
async def test_automation_button_press_keeps_floor(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    monkeypatch.setattr(
        services.dr,
        "async_get",
        lambda _hass: SimpleNamespace(async_get=lambda _id: None),
    )
    stamp = _pressed(h, seen_ago=600.0)
    h.clock.advance_to(stamp + 61.0)

    await _press_through_service(h, None)
    assert h.api.post_times(_A) == [], "a press without a user skipped the floor"

    h.clock.advance_to(stamp + _FLOOR_S)
    await _press_through_service(h, None)
    assert len(h.api.post_times(_A)) == 1


# --- (p): no path waits for a device lock -----------------------------------

_PACKAGE = Path(__file__).resolve().parents[1] / "custom_components" / "googlefindmy"


def _is_lock_call(node: ast.AST) -> bool:
    return isinstance(node, ast.Call) and (
        (isinstance(node.func, ast.Attribute) and node.func.attr == "_get_device_lock")
        or (isinstance(node.func, ast.Name) and node.func.id == "_get_device_lock")
    )


def _own_nodes(func: ast.AST) -> list[ast.AST]:
    """Nodes of ``func``'s body without those of nested functions."""
    found: list[ast.AST] = []
    stack = list(ast.iter_child_nodes(func))
    while stack:
        node = stack.pop()
        if isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef | ast.Lambda):
            continue
        found.append(node)
        stack.extend(ast.iter_child_nodes(node))
    return found


def _lock_takers(func: ast.AST) -> tuple[list[int], list[int], list[int]]:
    """Return (lines of takers, lines of ``.locked()`` checks, lines of awaits)."""
    nodes = _own_nodes(func)
    lock_names = {
        target.id
        for node in nodes
        if isinstance(node, ast.Assign) and _is_lock_call(node.value)
        for target in node.targets
        if isinstance(target, ast.Name)
    }

    def _is_lock(expr: ast.AST) -> bool:
        return _is_lock_call(expr) or (
            isinstance(expr, ast.Name) and expr.id in lock_names
        )

    takers = [
        node.lineno
        for node in nodes
        if isinstance(node, ast.AsyncWith | ast.With)
        for item in node.items
        if _is_lock(item.context_expr)
    ]
    checks = [
        node.lineno
        for node in nodes
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Attribute)
        and node.func.attr == "locked"
        and _is_lock(node.func.value)
    ]
    awaits = [node.lineno for node in nodes if isinstance(node, ast.Await)]
    return takers, checks, awaits


def test_every_device_lock_taker_checks_locked_first() -> None:
    """Every taker of a device lock checks ``locked()`` first, without an await."""
    counts: dict[str, int] = {}
    problems: list[str] = []
    for path in sorted(_PACKAGE.rglob("*.py")):
        rel = path.relative_to(_PACKAGE).as_posix()
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for func in ast.walk(tree):
            if not isinstance(func, ast.FunctionDef | ast.AsyncFunctionDef):
                continue
            takers, checks, awaits = _lock_takers(func)
            for line in takers:
                counts[rel] = counts.get(rel, 0) + 1
                before = [check for check in checks if check < line]
                if not before:
                    problems.append(f"{rel}:{line} takes a device lock unchecked")
                    continue
                last = max(before)
                if any(last < awaited < line for awaited in awaits):
                    problems.append(
                        f"{rel}:{line} awaits between the check at {last} and the take"
                    )
    assert problems == [], "\n".join(problems)
    assert counts == {"coordinator/polling.py": 1, "coordinator/locate.py": 1}, counts


# --- release timer of the button: firing, re-arming, replacing ---------------


def _fire(h: _Harness) -> None:
    """Run the one pending release timer at its time."""
    ((key, (target, action)),) = h.releases.pending.items()
    h.clock.advance_to(max(target, h.clock.mono))
    h.releases.pending.pop(key)
    action(None)


@pytest.mark.asyncio
async def test_button_release_fires_and_notifies(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    await _auto_request(h)
    seen = _listener_log(monkeypatch, h.coord, _A)

    _fire(h)

    assert seen == [(False, True)], seen
    assert h.releases.pending == {}, "the release armed itself again"
    assert not h.coord._button_release_cancel


@pytest.mark.asyncio
async def test_button_release_rearms_when_a_later_report_moves_it(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    stamp = _pressed(h, seen_ago=600.0)
    h.coord._arm_button_release(_A)
    assert h.releases.armed == [stamp + 60.0]
    # A report 30 s after the POST moves the release to the floor after it,
    # capped at the floor after the POST.
    h.coord._device_location_data[_A] = {**_FIX, "last_seen": h.clock.wall + 30.0}

    _fire(h)

    assert h.releases.armed == [stamp + 60.0, stamp + _FLOOR_S]
    assert len(h.releases.pending) == 1
    assert h.coord.can_press_locate(_A) is False


@pytest.mark.asyncio
async def test_button_release_stops_at_unload(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    _pressed(h, seen_ago=600.0)
    h.coord._arm_button_release(_A)
    h.coord._device_location_data[_A] = {**_FIX, "last_seen": h.clock.wall + 30.0}
    h.coord._poll_cycle_teardown = True

    _fire(h)

    assert h.releases.pending == {}, "a release was armed during the unload"


@pytest.mark.asyncio
async def test_button_release_replaces_the_older_timer(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    _pressed(h, seen_ago=600.0)
    h.coord._arm_button_release(_A)
    h.coord._arm_button_release(_A)
    assert len(h.releases.armed) == 2
    assert len(h.releases.pending) == 1, "the older release timer was kept"

    def _stale() -> None:
        raise RuntimeError("stale remover")

    h.coord._button_release_cancel[_A] = _stale
    h.coord._arm_button_release(_A)
    assert len(h.releases.armed) == 3


@pytest.mark.asyncio
async def test_button_release_needs_a_stamp_and_a_handle(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    h.coord._arm_button_release(_A)
    assert h.releases.armed == [], "a release was armed without a POST stamp"

    # A coordinator built without __init__ has no handle map; a timer that
    # returns no remover is not kept.
    del h.coord._button_release_cancel
    h.coord._release_call_later = lambda *_args: None  # type: ignore[attr-defined]
    _pressed(h, seen_ago=600.0)
    h.coord._arm_button_release(_A)
    assert h.coord._button_release_cancel == {}


@pytest.mark.asyncio
async def test_unload_survives_a_stale_release_remover(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)

    def _stale() -> None:
        raise RuntimeError("stale remover")

    h.coord._button_release_cancel[_A] = _stale
    await h.coord._async_cancel_poll_cycle()
    assert h.coord._button_release_cancel == {}


@pytest.mark.asyncio
async def test_guarded_request_refuses_a_press_inside_the_release_time(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    h = _harness(monkeypatch, uptime_clock)
    stamp = _pressed(h, seen_ago=600.0)
    h.clock.advance_to(stamp + 30.0)
    calls: list[str] = []

    async def _call() -> dict[str, Any]:
        calls.append(_A)
        return {}

    async with h.coord._get_device_lock(_A):
        result = await h.coord._async_guarded_request(
            _A, _call, outer_timeout=None, press=True
        )

    assert result is REQUEST_SKIPPED_FLOOR
    assert calls == []


@pytest.mark.asyncio
async def test_manual_locate_warns_when_the_guard_skips_it(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The guard's own floor check answers like the check before it."""
    h = _harness(monkeypatch, uptime_clock)
    h.coord._locate_requested_mono[_A] = h.clock.mono
    # Let the check before the request pass, so the guard decides.
    monkeypatch.setattr(h.coord, "_can_send_locate", lambda *_a, **_k: True)
    caplog.set_level(logging.WARNING)

    result = await _bounded(h.coord.async_locate_device(_A), "the manual locate")

    assert result == {}
    assert h.api.entered == []
    assert any(_REFUSAL % _A in rec.getMessage() for rec in caplog.records)
