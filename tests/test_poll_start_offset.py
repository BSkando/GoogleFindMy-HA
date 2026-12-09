# tests/test_poll_start_offset.py
"""The start offset of an account.

Each coordinator draws one offset in ``[0, POLL_START_OFFSET_MAX_S]`` when it
is built and adds it to the due time of each tracker and to the start of
the schedule, nowhere else (``eligible_at`` in
``coordinator/helpers/poll_schedule.py``). Every anchor moves to the attempt
time minus the offset, so the offset cancels out of each distance: it shifts
the schedule of the account, not its cadence. The start term holds back a
tracker without an anchor or overdue, so two accounts started together part.

The cases run on the fake clock of the cadence characterisation, once on an
early and once on a long host uptime. That harness sets the offset to 0.0, so
each case here sets the offset it needs.
"""

from __future__ import annotations

import asyncio
import random
from typing import TYPE_CHECKING
from unittest.mock import AsyncMock

import pytest

from custom_components.googlefindmy.const import POLL_START_OFFSET_MAX_S
from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.coordinator import main as main_module
from tests.test_coordinator_per_tracker_interval import _PostFirstAPI, _setup
from tests.test_coordinator_poll_cadence_characterization import (
    _Cache,
    _drain,
    _fire_wakes,
    _Hass,
)
from tests.test_coordinator_poll_wake import _A, _B, _tick

if TYPE_CHECKING:
    from tests.helpers.uptime_clock import UptimeClock

pytest_plugins = ("tests.helpers.uptime_clock",)

_TOLERANCE_S = 0.001


def _built(
    monkeypatch: pytest.MonkeyPatch, rng: random.Random | None
) -> GoogleFindMyCoordinator:
    """A coordinator built by its constructor, nothing else set up."""
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.GoogleFindMyCoordinator._async_load_stats",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(main_module, "GoogleFindMyAPI", lambda *_a, **_k: object())
    return GoogleFindMyCoordinator(
        _Hass(asyncio.get_running_loop()), cache=_Cache(), rng=rng
    )


def _post_stamps(api: _PostFirstAPI, dev_id: str) -> list[float]:
    return [mono for dev, mono in api.calls if dev == dev_id]


@pytest.mark.asyncio
async def test_offset_drawn_once_from_the_given_rng(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A seeded source gives its first draw, inside the configured bounds."""
    coord = _built(monkeypatch, random.Random(7))

    expected = random.Random(7).uniform(0.0, POLL_START_OFFSET_MAX_S)
    assert coord._poll_start_offset_s == expected
    assert 0.0 <= coord._poll_start_offset_s <= POLL_START_OFFSET_MAX_S == 10.0


@pytest.mark.asyncio
async def test_offset_without_rng_comes_from_system_random(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without a source the offset is drawn from ``random.SystemRandom``."""
    drawn: list[tuple[float, float]] = []

    class _Recording(random.SystemRandom):
        def uniform(self, a: float, b: float) -> float:
            drawn.append((a, b))
            return 4.25

    monkeypatch.setattr(main_module.random, "SystemRandom", _Recording)

    coord = _built(monkeypatch, None)

    assert drawn == [(0.0, POLL_START_OFFSET_MAX_S)]
    assert coord._poll_start_offset_s == 4.25


@pytest.mark.asyncio
async def test_two_coordinators_draw_their_own_offset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Two accounts with different sources get different offsets."""
    first = _built(monkeypatch, random.Random(1))
    second = _built(monkeypatch, random.Random(2))

    assert first._poll_start_offset_s != second._poll_start_offset_s


@pytest.mark.asyncio
async def test_first_wake_is_the_earliest_due_time_plus_the_offset(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """An anchored tracker is first asked its offset after its due time."""
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, _PostFirstAPI, devices=[_A], own={"trk-a": 300}
    )
    coord._poll_start_offset_s = 3.0
    # Due 100 s after the start.
    coord._poll_anchor_mono["trk-a"] = start - 200.0

    await _tick(coord, clock)

    assert coord._poll_call_later.pending_at == start + 100.0 + 3.0
    await _fire_wakes(coord, clock, start + 103.0, inclusive=True)
    assert _post_stamps(api, "trk-a") == [start + 103.0]


@pytest.mark.asyncio
async def test_offset_added_once(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """x = 300 equals the floor: the offset must not stretch any distance.

    Were the offset added to the floor or to the wake-up as well, each
    distance would be 303 s.
    """
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, _PostFirstAPI, devices=[_A], own={"trk-a": 300}
    )
    coord._poll_start_offset_s = 3.0
    coord._poll_anchor_mono["trk-a"] = start - 200.0

    await _tick(coord, clock)
    await _fire_wakes(coord, clock, start + 103.0 + 300.0 * 6, inclusive=True)

    stamps = _post_stamps(api, "trk-a")
    assert len(stamps) == 7, stamps
    for earlier, later in zip(stamps, stamps[1:], strict=False):
        assert abs((later - earlier) - 300.0) <= _TOLERANCE_S, stamps


async def _stamps_with_offset(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, offset: float
) -> tuple[list[float], list[float], float]:
    """POST stamps of two trackers over one hour, relative to the start."""
    coord, clock, api, start = _setup(
        monkeypatch,
        uptime_clock,
        _PostFirstAPI,
        devices=[_A, _B],
        own={"trk-a": 301, "trk-b": 420},
    )
    coord._poll_start_offset_s = offset
    await _tick(coord, clock)
    await _fire_wakes(coord, clock, start + 3600.0, inclusive=True)
    rel_a = [mono - start for mono in _post_stamps(api, "trk-a")]
    rel_b = [mono - start for mono in _post_stamps(api, "trk-b")]
    return rel_a, rel_b, coord._poll_start_offset_s


@pytest.mark.asyncio
async def test_offset_fixed_per_coordinator(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """The offset stays over the cycles and cancels out of each distance.

    Two trackers without an anchor whose due times sometimes meet: the run
    with an offset asks at the moments of the run without one, each moved by
    the offset, collisions included. The offset shifts the schedule once at
    its start and changes no distance.
    """
    offset = random.Random(0).uniform(0.0, POLL_START_OFFSET_MAX_S)
    plain_a, plain_b, _ = await _stamps_with_offset(monkeypatch, uptime_clock, 0.0)
    with monkeypatch.context() as inner:
        shifted_a, shifted_b, kept = await _stamps_with_offset(
            inner, uptime_clock, offset
        )

    assert kept == offset
    assert len(plain_a) >= 10 and len(plain_b) >= 8
    assert shifted_a == pytest.approx(
        [stamp + offset for stamp in plain_a], abs=_TOLERANCE_S
    )
    assert shifted_b == pytest.approx(
        [stamp + offset for stamp in plain_b], abs=_TOLERANCE_S
    )


@pytest.mark.asyncio
async def test_report_anchor_keeps_one_interval_despite_the_offset(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A location report at t makes the next request due at t + x exactly."""
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, _PostFirstAPI, devices=[_A], own={"trk-a": 300}
    )
    coord._poll_start_offset_s = 6.0

    await _tick(coord, clock)
    await _fire_wakes(coord, clock, start + 6.0, inclusive=True)
    clock.advance_to(start + 120.0)
    coord._reanchor_poll_schedule("trk-a", clock.mono)
    coord._async_rearm_poll_wake()

    assert coord._poll_call_later.pending_at == start + 120.0 + 300.0
    await _fire_wakes(coord, clock, start + 420.0, inclusive=True)
    assert _post_stamps(api, "trk-a") == [start + 6.0, start + 420.0]


@pytest.mark.asyncio
async def test_unload_before_the_wake_starts_no_cycle(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """Unloading during the offset removes the wake-up; no request follows."""
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, _PostFirstAPI, devices=[_A], own={"trk-a": 300}
    )
    coord._poll_start_offset_s = 5.0
    coord._poll_anchor_mono["trk-a"] = start - 299.0

    await _tick(coord, clock)
    assert coord._poll_call_later.pending_at == start + 1.0 + 5.0
    api.close = AsyncMock(return_value=None)

    await coord.async_shutdown()
    await _drain(coord)
    clock.advance_to(start + 60.0)

    assert coord._poll_call_later.pending_at is None
    assert api.calls == []


@pytest.mark.asyncio
async def test_diagnostics_show_offset_and_cycle_duration(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """The offset to 0.1 s and the duration of the last cycle in seconds."""
    coord, clock, _api, start = _setup(
        monkeypatch, uptime_clock, _PostFirstAPI, devices=[_A], own={"trk-a": 300}
    )
    coord._poll_start_offset_s = 7.2549

    await _tick(coord, clock)
    before = coord.poll_schedule_diagnostics()
    assert before["start_offset_s"] == 7.3
    assert before["last_cycle_s"] is None

    await _fire_wakes(coord, clock, start + 7.2549, inclusive=True)
    after = coord.poll_schedule_diagnostics()
    assert after["start_offset_s"] == 7.3
    # One request of 2.5 s.
    assert after["last_cycle_s"] == 2.5


async def _stamps_of_one_account(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    offset: float,
    anchor_back_s: float | None,
) -> list[float]:
    """POST stamps of one tracker at 300 s over one hour, relative to the start.

    ``anchor_back_s`` places the anchor that far before the start; ``None``
    leaves the tracker without one.
    """
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, _PostFirstAPI, devices=[_A], own={"trk-a": 300}
    )
    coord._poll_start_offset_s = offset
    if anchor_back_s is not None:
        coord._poll_anchor_mono["trk-a"] = start - anchor_back_s
    await _tick(coord, clock)
    await _fire_wakes(coord, clock, start + 3600.0, inclusive=True)
    return [mono - start for mono in _post_stamps(api, "trk-a")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "anchor_back_s",
    [None, 1000.0],
    ids=["without_anchor", "overdue"],
)
async def test_two_accounts_started_together_part(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    anchor_back_s: float | None,
) -> None:
    """Two accounts started at once ask apart by the difference of their offsets.

    The case the offset exists for: a new install or the first start after an
    update (no anchor), and a start after a long pause (overdue). Without the
    start term both accounts would ask at the start and then in lockstep.
    """
    first = await _stamps_of_one_account(monkeypatch, uptime_clock, 2.0, anchor_back_s)
    with monkeypatch.context() as inner:
        second = await _stamps_of_one_account(inner, uptime_clock, 8.0, anchor_back_s)

    assert first[0] == pytest.approx(2.0, abs=_TOLERANCE_S)
    assert second[0] == pytest.approx(8.0, abs=_TOLERANCE_S)
    assert len(first) == len(second) >= 12
    for one, other in zip(first, second, strict=True):
        assert abs((other - one) - 6.0) <= _TOLERANCE_S, (first, second)


@pytest.mark.asyncio
async def test_wake_without_candidate_leaves_the_start_unset(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """No candidate, no start: a tracker added later still gets the offset.

    Were the start stamped by a wake-up without a candidate, a tracker that
    arrives with the next device list would find the start already past.
    """
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, _PostFirstAPI, devices=[_A], own={"trk-a": 300}
    )
    coord._poll_start_offset_s = 4.0
    live = coord._live_poll_candidates
    with monkeypatch.context() as inner:
        inner.setattr(coord, "_live_poll_candidates", lambda: [])
        coord._async_rearm_poll_wake()
    assert coord._poll_schedule_started_mono is None
    assert coord._poll_call_later.pending_at is None

    clock.advance_to(start + 50.0)
    assert coord._live_poll_candidates == live
    await _tick(coord, clock)

    assert coord._poll_schedule_started_mono == start + 50.0
    assert coord._poll_call_later.pending_at == start + 54.0
    await _fire_wakes(coord, clock, start + 54.0, inclusive=True)
    assert _post_stamps(api, "trk-a") == [start + 54.0]
