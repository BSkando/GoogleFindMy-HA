# tests/test_coordinator_predictive_polling.py
from __future__ import annotations

import asyncio
import time
from collections import deque
from collections.abc import Coroutine
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import pytest

from custom_components.googlefindmy.const import DOMAIN
from custom_components.googlefindmy.coordinator import (
    _PREDICTION_BUFFER_S,
    GoogleFindMyCoordinator,
)

# These tests examine what an automatic location request does, so every
# tracker in them is turned on; without a stored choice none would be polled.
pytestmark = pytest.mark.usefixtures("automatic_polling_on")
from tests.helpers.poll_wake import install_wake_recorder

if TYPE_CHECKING:
    from tests.helpers.uptime_clock import UptimeClock

pytest_plugins = ("tests.helpers.uptime_clock",)


class _DummyCache:
    """Minimal cache stub satisfying the coordinator constructor."""

    async def async_get_cached_value(self, _key: str) -> None:
        return None

    async def async_set_cached_value(self, _key: str, _value: object) -> None:
        return None


class _DummyBus:
    """Provide async_listen placeholder used by the coordinator."""

    def async_listen(self, *_args, **_kwargs):
        return lambda: None


class _DummyHass:
    """Lightweight Home Assistant stub capturing created tasks."""

    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.bus = _DummyBus()
        self.data: dict[str, dict] = {DOMAIN: {}}
        self.created: list[tuple[asyncio.Task[object], str | None]] = []

    def async_create_task(
        self,
        coro: asyncio.Future | Coroutine[object, object, object],
        *,
        name: str | None = None,
    ) -> asyncio.Task:
        task = self.loop.create_task(coro, name=name)
        self.created.append((task, name))
        return task

    def async_create_background_task(
        self,
        coro: Coroutine[object, object, object],
        *,
        name: str,
    ) -> asyncio.Task:
        """Record background polls alongside other tasks for cadence assertions."""
        return self.async_create_task(coro, name=name)


class _DummyAPI:
    """No-op API placeholder injected into the coordinator."""

    def __init__(self, *_args, **_kwargs) -> None:
        pass

    def is_push_ready(self) -> bool:
        return True


@pytest.fixture
async def coordinator(monkeypatch: pytest.MonkeyPatch):
    """Instantiate a coordinator with patched dependencies for predictive tests."""

    loop = asyncio.get_running_loop()

    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.GoogleFindMyCoordinator._async_load_stats",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.main.GoogleFindMyAPI",
        lambda *args, **kwargs: _DummyAPI(),
    )

    hass = _DummyHass(loop)
    coord = GoogleFindMyCoordinator(
        hass,
        cache=_DummyCache(),
        location_poll_interval=200,
        min_poll_interval=60,
    )
    # The schedule is measured without the random start offset of the
    # account; ``tests/test_poll_start_offset.py`` covers the offset.
    coord._poll_start_offset_s = 0.0
    coord.async_set_updated_data = lambda _data: None
    # The refresh arms the wake-up of the account; the tests run it.
    install_wake_recorder(coord)

    yield coord
    await asyncio.sleep(0)


def _prime_cached_devices(
    coordinator: GoogleFindMyCoordinator, wall_now: float, mono_now: float
) -> None:
    """Seed a fresh device list; ``mono_now`` is a reading of the coordinator's clock."""
    coordinator._last_device_list = [{"id": "dev-id"}]
    coordinator._last_list_poll_mono = mono_now
    coordinator._last_poll_mono = mono_now
    coordinator._device_location_data["dev-id"] = {"last_seen": wall_now}


@pytest.mark.asyncio
async def test_prediction_holds_back_only_its_tracker(
    coordinator: GoogleFindMyCoordinator,
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
) -> None:
    """An imminent report holds back its own tracker, not the account cycle.

    ``dev-id`` reports every 120 s and its next report is predicted 120 s
    ahead, within its interval; ``dev-2`` has no history. The account cycle
    is due. It starts without a short retry and asks ``dev-2`` alone: the
    prediction blocks ``dev-id`` until the report plus the buffer.
    """

    wall_now = time.time()
    coordinator._device_update_history["dev-id"] = deque(
        [wall_now - 240, wall_now - 120, wall_now],
        maxlen=4,
    )
    _prime_cached_devices(coordinator, wall_now, uptime_clock.monotonic())
    coordinator._last_device_list = [{"id": "dev-id"}, {"id": "dev-2"}]
    effective_interval = max(
        coordinator.location_poll_interval, coordinator.min_poll_interval
    )
    coordinator._last_poll_mono = uptime_clock.monotonic() - effective_interval
    baseline_polls = sum(
        1 for _, name in coordinator.hass.created if name == f"{DOMAIN}.poll_cycle"
    )

    scheduled: list[float] = []
    coordinator._schedule_short_retry = scheduled.append

    poll_cycle = AsyncMock(return_value=None)
    coordinator._async_start_poll_cycle = poll_cycle

    monkeypatch.setattr(coordinator, "_ensure_service_device_exists", lambda: None)
    monkeypatch.setattr(
        coordinator, "_ensure_registry_for_devices", lambda *_args, **_kwargs: 0
    )
    monkeypatch.setattr(
        coordinator, "_refresh_subentry_index", lambda *_args, **_kwargs: None
    )
    monkeypatch.setattr(
        coordinator,
        "_async_build_device_snapshot_with_fallbacks",
        AsyncMock(return_value=[]),
    )
    monkeypatch.setattr(coordinator, "_store_subentry_snapshots", lambda _snap: None)

    await coordinator._async_update_data()
    # The refresh arms the wake-up for now; the wake-up starts the cycle.
    assert coordinator._poll_call_later.fire_due()
    poll_tasks = [
        task
        for task, name in coordinator.hass.created
        if name == f"{DOMAIN}.poll_cycle"
    ]
    assert len(poll_tasks) == baseline_polls + 1
    await asyncio.wait_for(poll_tasks[-1], timeout=1)

    assert not scheduled
    assert poll_cycle.await_count == 1
    asked = [dev["id"] for dev in poll_cycle.await_args.args[0]]
    assert asked == ["dev-2"]

    # The block ends at the predicted report plus the buffer.
    now = uptime_clock.monotonic()
    blocks = coordinator._predicted_poll_blocks(now)
    predicted = coordinator._get_predicted_poll_times()["dev-id"]
    assert set(blocks) == {"dev-id"}
    assert blocks["dev-id"] == pytest.approx(
        now + (predicted - time.time()) + _PREDICTION_BUFFER_S, abs=0.5
    )
    devices = [{"id": "dev-id"}, {"id": "dev-2"}]
    assert coordinator._order_due_poll_devices(devices, now) == [{"id": "dev-2"}]
    # Control: without the prediction the same tracker is due at once, so the
    # block, not its schedule, held it back.
    del coordinator._device_update_history["dev-id"]
    due = [dev["id"] for dev in coordinator._order_due_poll_devices(devices, now)]
    assert due == ["dev-id", "dev-2"]


@pytest.mark.asyncio
async def test_predictive_overdue_does_not_poll_below_cadence_floor(
    coordinator: GoogleFindMyCoordinator,
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
) -> None:
    """An overdue prediction must not pull polling below the cadence floor.

    The tracker's own interval governs its cadence: it is not asked before
    its anchor plus that interval. Here its anchor lies ``min_poll_interval``
    (the API safety floor) back, below its interval, so the wake-up starts no
    poll even though the device's prediction is overdue. Before the wake-up
    per account the same floor was the account baseline ``_last_poll_mono``.
    """

    wall_now = time.time()
    coordinator._device_update_history["dev-id"] = deque(
        [wall_now - 900, wall_now - 600, wall_now - 350],
        maxlen=4,
    )
    _prime_cached_devices(coordinator, wall_now, uptime_clock.monotonic())
    # The tracker's interval, as the schedule computes it (no magic value).
    interval = coordinator.effective_tracker_poll_interval("dev-id")
    assert coordinator.min_poll_interval < interval
    # Last asked min_poll_interval ago, below its interval: not yet due.
    anchor = uptime_clock.monotonic() - coordinator.min_poll_interval
    coordinator._poll_anchor_mono["dev-id"] = anchor
    coordinator._poll_last_sent_mono["dev-id"] = anchor
    # The last cycle of the account ran then, too.
    coordinator._last_poll_mono = anchor
    baseline_polls = sum(
        1 for _, name in coordinator.hass.created if name == f"{DOMAIN}.poll_cycle"
    )

    monkeypatch.setattr(coordinator, "_ensure_service_device_exists", lambda: None)
    monkeypatch.setattr(
        coordinator, "_ensure_registry_for_devices", lambda *_args, **_kwargs: 0
    )
    monkeypatch.setattr(
        coordinator, "_refresh_subentry_index", lambda *_args, **_kwargs: None
    )
    monkeypatch.setattr(
        coordinator,
        "_async_build_device_snapshot_with_fallbacks",
        AsyncMock(return_value=[]),
    )
    monkeypatch.setattr(coordinator, "_store_subentry_snapshots", lambda _snap: None)

    poll_cycle = AsyncMock(return_value=None)
    coordinator._async_start_poll_cycle = poll_cycle

    short_retries: list[float] = []
    coordinator._schedule_short_retry = short_retries.append

    await coordinator._async_update_data()
    # A refresh starts no cycle anyway; the wake-up is what must hold back.
    # Run it now, whatever time it was armed for.
    coordinator._async_on_poll_wake()
    poll_tasks = [
        task
        for task, name in coordinator.hass.created
        if name == f"{DOMAIN}.poll_cycle"
    ]
    # Below the tracker's interval the overdue prediction is suppressed: no poll,
    # and no short retry is scheduled.
    assert len(poll_tasks) == baseline_polls
    assert not short_retries
    assert poll_cycle.await_count == 0


@pytest.mark.asyncio
async def test_predictive_overdue_polls_at_cadence_floor(
    coordinator: GoogleFindMyCoordinator,
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
) -> None:
    """An overdue prediction does not suppress the poll at the cadence floor.

    Guard companion to the below-floor case: with the tracker's anchor one
    interval back the schedule admits the poll, and this test proves the
    overdue prediction neither blocks it nor triggers a short retry: a
    prediction in the past blocks nothing (``_predicted_poll_blocks``).
    Uses the interval the schedule computes (no magic value).
    """

    wall_now = time.time()
    coordinator._device_update_history["dev-id"] = deque(
        [wall_now - 900, wall_now - 600, wall_now - 350],
        maxlen=4,
    )
    _prime_cached_devices(coordinator, wall_now, uptime_clock.monotonic())
    interval = coordinator.effective_tracker_poll_interval("dev-id")
    # Last asked one interval ago, and at least the floor ago: due now.
    anchor = uptime_clock.monotonic() - max(
        interval, coordinator.tracker_request_floor_s()
    )
    coordinator._poll_anchor_mono["dev-id"] = anchor
    coordinator._poll_last_sent_mono["dev-id"] = anchor
    # The last cycle of the account ran then, too.
    coordinator._last_poll_mono = anchor
    baseline_polls = sum(
        1 for _, name in coordinator.hass.created if name == f"{DOMAIN}.poll_cycle"
    )

    monkeypatch.setattr(coordinator, "_ensure_service_device_exists", lambda: None)
    monkeypatch.setattr(
        coordinator, "_ensure_registry_for_devices", lambda *_args, **_kwargs: 0
    )
    monkeypatch.setattr(
        coordinator, "_refresh_subentry_index", lambda *_args, **_kwargs: None
    )
    monkeypatch.setattr(
        coordinator,
        "_async_build_device_snapshot_with_fallbacks",
        AsyncMock(return_value=[]),
    )
    monkeypatch.setattr(coordinator, "_store_subentry_snapshots", lambda _snap: None)

    poll_cycle = AsyncMock(return_value=None)
    coordinator._async_start_poll_cycle = poll_cycle

    short_retries: list[float] = []
    coordinator._schedule_short_retry = short_retries.append

    await coordinator._async_update_data()
    # The refresh arms the wake-up for now; the wake-up starts the cycle.
    assert coordinator._poll_call_later.fire_due()
    poll_tasks = [
        task
        for task, name in coordinator.hass.created
        if name == f"{DOMAIN}.poll_cycle"
    ]
    assert len(poll_tasks) == baseline_polls + 1
    await asyncio.wait_for(poll_tasks[-1], timeout=1)

    assert not short_retries
    assert poll_cycle.await_count == 1


@pytest.mark.asyncio
async def test_no_poll_cycle_is_scheduled_once_teardown_started(
    coordinator: GoogleFindMyCoordinator, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A refresh that resumes after the cancel helper ran schedules no cycle.

    The cancel helper can only cancel a task that exists. A refresh suspended
    before its scheduling step when unload or stop begins would otherwise create
    a fresh cycle afterwards, against a cache about to close or a core about to
    stop; the latch set by ``_async_cancel_poll_cycle`` closes that window.
    """

    wall_now = time.time()
    coordinator._device_update_history["dev-id"] = deque(
        [wall_now - 900, wall_now - 600, wall_now - 350],
        maxlen=4,
    )
    _prime_cached_devices(coordinator, wall_now, time.monotonic())
    effective_interval = max(
        coordinator.location_poll_interval, coordinator.min_poll_interval
    )
    # Same cadence as the at-floor case above: without the latch a poll is due.
    coordinator._last_poll_mono = time.monotonic() - effective_interval
    baseline_polls = sum(
        1 for _, name in coordinator.hass.created if name == f"{DOMAIN}.poll_cycle"
    )

    monkeypatch.setattr(coordinator, "_ensure_service_device_exists", lambda: None)
    monkeypatch.setattr(
        coordinator, "_ensure_registry_for_devices", lambda *_args, **_kwargs: 0
    )
    monkeypatch.setattr(
        coordinator, "_refresh_subentry_index", lambda *_args, **_kwargs: None
    )
    monkeypatch.setattr(
        coordinator,
        "_async_build_device_snapshot_with_fallbacks",
        AsyncMock(return_value=[]),
    )
    monkeypatch.setattr(coordinator, "_store_subentry_snapshots", lambda _snap: None)

    poll_cycle = AsyncMock(return_value=None)
    coordinator._async_start_poll_cycle = poll_cycle

    # Teardown began while this refresh was still ahead of its scheduling step.
    await coordinator._async_cancel_poll_cycle()
    assert coordinator._poll_cycle_teardown is True

    await coordinator._async_update_data()
    # No wake-up is armed during teardown, and a stray one starts nothing.
    assert coordinator._poll_call_later.pending_at is None
    coordinator._async_on_poll_wake()
    poll_tasks = [
        task
        for task, name in coordinator.hass.created
        if name == f"{DOMAIN}.poll_cycle"
    ]
    assert len(poll_tasks) == baseline_polls
    assert poll_cycle.await_count == 0
    assert coordinator._poll_cycle_task is None
