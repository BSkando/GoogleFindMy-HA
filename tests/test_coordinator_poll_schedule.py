# tests/test_coordinator_poll_schedule.py
"""Pure schedule of automatic location requests, one anchor per tracker.

The functions under test never read a clock, so these tests drive them with a
simulation of their own: a sequence of cycles on a plain float clock, each
asking every tracker that is due when it starts, in due order, with a fixed
delay between two trackers and a response time per request. The next cycle
starts at the earliest moment a tracker may be asked again, but not before the
previous cycle has ended plus the delay.

The module is imported in each test body by a helper that fails the test when
it is missing, so that on the commit before the module this file is collected
and fails test by test instead of erroring at collection or in setup.
"""

from __future__ import annotations

import importlib
import importlib.util
import math
import random
from collections.abc import Callable
from types import ModuleType
from typing import Any

import pytest

from custom_components.googlefindmy.const import (
    DEFAULT_MIN_POLL_INTERVAL,
    POLL_DEVICE_OUTER_TIMEOUT_S,
    TRACKER_POLL_INTERVAL_MAX_S,
)

_MODULE = "custom_components.googlefindmy.coordinator.helpers.poll_schedule"
_TOLERANCE_S = 0.001
_DAY_S = 24 * 3600.0


def _schedule() -> ModuleType:
    """The schedule module, or a failed test if it does not exist yet.

    Called in the test body, not as a fixture: ``pytest.fail`` in a fixture
    counts as an error in setup, not as a failed test.
    """
    if importlib.util.find_spec(_MODULE) is None:
        pytest.fail(f"{_MODULE} is missing")
    return importlib.import_module(_MODULE)


def _simulate(
    schedule: ModuleType,
    intervals: list[float],
    response: Callable[[int, int], float],
    *,
    delay: float = 5.0,
    offset: float = 3.0,
    floor: float = float(DEFAULT_MIN_POLL_INTERVAL),
    horizon: float = _DAY_S,
) -> list[list[float]]:
    """Return the send times of every tracker over ``horizon`` seconds.

    ``response(i, k)`` is the response time of the ``k``-th request (from 1) of
    tracker ``i``. Tracker ids are their positions, so equal due times keep the
    order of ``intervals``.
    """
    count = len(intervals)
    anchors: list[float | None] = [None] * count
    last_sent: list[float | None] = [None] * count
    sent: list[list[float]] = [[] for _ in intervals]
    now = 0.0
    cycle_end = -math.inf

    def candidates() -> list[Any]:
        return [
            schedule.PollCandidate(
                device_id=str(i),
                anchor=anchors[i],
                interval=intervals[i],
                last_sent=last_sent[i],
                floor=floor,
                offset=offset,
            )
            for i in range(count)
        ]

    while True:
        wake = schedule.next_wake_at(candidates())
        assert wake is not None
        now = max(now, wake, cycle_end + delay)
        if now > horizon:
            break
        due = [int(i) for i in schedule.order_due_devices(candidates(), now)]
        assert due, "a wake-up without a due tracker"
        for position, i in enumerate(due):
            sent[i].append(now)
            anchors[i] = schedule.advance_anchor(anchors[i], now, intervals[i], offset)
            last_sent[i] = now
            now += response(i, len(sent[i]))
            if position < len(due) - 1:
                now += delay
        cycle_end = now
    return sent


def _gaps(times: list[float]) -> list[float]:
    return [b - a for a, b in zip(times, times[1:], strict=False)]


def _assert_every_gap(times: list[float], expected: float) -> None:
    gaps = _gaps(times)
    assert len(gaps) >= 2, times
    assert all(abs(gap - expected) <= _TOLERANCE_S for gap in gaps), sorted(set(gaps))


def test_advance_anchor_variant() -> None:
    """(c0) The anchor moves to the attempt minus the offset, not to the due time."""
    schedule = _schedule()
    assert schedule.advance_anchor(0.0, 310.0, 300.0, 3.0) == 307.0
    # A pause of more than one interval gives the same rule.
    assert schedule.advance_anchor(0.0, 910.0, 300.0, 3.0) == 907.0
    assert schedule.advance_anchor(None, 50.0, 300.0, 3.0) == 47.0


@pytest.mark.parametrize("interval", [300, 301, 3600, TRACKER_POLL_INTERVAL_MAX_S])
def test_single_tracker_interval_is_setting(interval: int) -> None:
    """(a) One tracker: every gap is the setting, response 31 s, offset 3 s."""
    schedule = _schedule()
    sent = _simulate(
        schedule,
        [float(interval)],
        lambda _i, _k: 31.0,
        horizon=max(_DAY_S, 4.0 * interval),
    )
    _assert_every_gap(sent[0], float(interval))


def test_three_due_trackers_keep_interval_with_fixed_response() -> None:
    """(b) Three trackers at 300 s, response 31 s, delay 5 s: every gap 300 s."""
    schedule = _schedule()
    sent = _simulate(schedule, [300.0] * 3, lambda _i, _k: 31.0)
    for times in sent:
        _assert_every_gap(times, 300.0)


def test_varying_response_deviation_bounded() -> None:
    """(c) Response 2, 31 or 65 s over seven days: the gaps stay bounded.

    The tracker at position ``i`` (from 1) waits behind at most ``i - 1``
    others, each at most ``POLL_DEVICE_OUTER_TIMEOUT_S`` plus the delay, so no
    gap falls below the setting and none exceeds it by more than that.
    """
    schedule = _schedule()
    rng = random.Random(0)
    drawn: dict[tuple[int, int], float] = {}

    def response(i: int, k: int) -> float:
        if (i, k) not in drawn:
            drawn[(i, k)] = float(rng.choice((2, 31, 65)))
        return drawn[(i, k)]

    delay = 5.0
    sent = _simulate(schedule, [300.0] * 3, response, horizon=7 * _DAY_S)
    for index, times in enumerate(sent):
        upper = 300.0 + index * (POLL_DEVICE_OUTER_TIMEOUT_S + delay) + _TOLERANCE_S
        gaps = _gaps(times)
        assert len(gaps) > 1000
        assert min(gaps) >= 300.0 - _TOLERANCE_S, (index, min(gaps))
        assert max(gaps) <= upper, (index, max(gaps), upper)


def test_pause_is_not_caught_up() -> None:
    """(d) An anchor 1000 s old: one request now, the next one interval later."""
    schedule = _schedule()
    candidate = schedule.PollCandidate(device_id="t", anchor=-1000.0, interval=300.0)
    assert schedule.order_due_devices([candidate], 0.0) == ["t"]
    anchor = schedule.advance_anchor(-1000.0, 0.0, 300.0, 0.0)
    after = schedule.PollCandidate(device_id="t", anchor=anchor, interval=300.0)
    assert schedule.due_at(anchor, 300.0) == 300.0
    assert schedule.order_due_devices([after], 299.0) == []
    assert schedule.order_due_devices([after], 300.0) == ["t"]


def test_floor_never_undercut() -> None:
    """(e) Interval equal to the floor, falling response time: no gap below it."""
    schedule = _schedule()
    sent = _simulate(
        schedule,
        [300.0],
        lambda _i, k: max(2.0, 65.0 - 5.0 * k),
        floor=300.0,
        horizon=_DAY_S,
    )
    gaps = _gaps(sent[0])
    assert len(gaps) >= 2
    assert min(gaps) >= 300.0 - _TOLERANCE_S


def test_floor_equal_interval_keeps_setting_with_offset() -> None:
    """(e2) Interval equal to the floor, offset 3 s: every gap the setting."""
    schedule = _schedule()
    sent = _simulate(schedule, [300.0], lambda _i, _k: 31.0, floor=300.0)
    _assert_every_gap(sent[0], 300.0)


def test_slowest_answer_keeps_setting() -> None:
    """(e3) Response 65 s and delay 60 s do not stretch a 300 s setting."""
    schedule = _schedule()
    sent = _simulate(schedule, [300.0], lambda _i, _k: 65.0, delay=60.0)
    _assert_every_gap(sent[0], 300.0)


def test_overload_intervals_grow_not_shrink() -> None:
    """(e4) Ten trackers at 300 s do not fit one interval: the gaps grow to 360 s."""
    schedule = _schedule()
    sent = _simulate(schedule, [300.0] * 10, lambda _i, _k: 31.0)
    for times in sent:
        assert min(_gaps(times)) >= 300.0 - _TOLERANCE_S
        _assert_every_gap(times, 360.0)


def test_due_order_stable_ten_cycles() -> None:
    """(f) Equal due times keep the order of the candidates, cycle after cycle."""
    schedule = _schedule()
    ids = ["c", "a", "b"]
    anchor = 0.0
    for _cycle in range(10):
        candidates = [
            schedule.PollCandidate(device_id=dev_id, anchor=anchor, interval=300.0)
            for dev_id in ids
        ]
        assert schedule.order_due_devices(candidates, anchor + 300.0) == ids
        anchor += 300.0
    # A tracker without a schedule comes first, the others by due time.
    mixed = [
        schedule.PollCandidate(device_id="late", anchor=100.0, interval=300.0),
        schedule.PollCandidate(device_id="early", anchor=0.0, interval=300.0),
        schedule.PollCandidate(device_id="new", anchor=None, interval=300.0),
    ]
    assert schedule.order_due_devices(mixed, 1000.0) == ["new", "early", "late"]


@pytest.mark.parametrize("bad", [math.nan, math.inf, -math.inf, True, "300", None])
def test_unusable_numbers_give_the_sentinel(bad: Any) -> None:
    """(g) NaN, infinity, a flag or a non-number as anchor or interval: due at once."""
    schedule = _schedule()
    assert schedule.finite_or_none(bad) is None
    assert schedule.due_at(bad, 300.0) is None
    assert schedule.due_at(0.0, bad) is None
    as_anchor = schedule.eligible_at(
        bad, 300.0, None, floor=60.0, blocked_until=None, offset=0.0
    )
    as_interval = schedule.eligible_at(
        0.0, bad, None, floor=60.0, blocked_until=None, offset=0.0
    )
    assert as_anchor == -math.inf
    assert as_interval == -math.inf
    assert schedule.finite_or_none(300) == 300.0


def test_block_and_floor_hold_a_tracker_without_anchor() -> None:
    """Without an anchor a tracker is due at once, unless a block or the floor holds it."""
    schedule = _schedule()
    free = schedule.eligible_at(
        None, 300.0, None, floor=60.0, blocked_until=None, offset=3.0
    )
    blocked = schedule.eligible_at(
        None, 300.0, None, floor=60.0, blocked_until=500.0, offset=3.0
    )
    floored = schedule.eligible_at(
        None, 300.0, 100.0, floor=60.0, blocked_until=None, offset=3.0
    )
    assert free == -math.inf
    assert blocked == 500.0
    assert floored == 160.0
    assert schedule.next_wake_at([]) is None


def test_direction_b_300_under_3600() -> None:
    """(h) A tracker at 300 s next to one at 3600 s: each keeps its own setting."""
    schedule = _schedule()
    sent = _simulate(schedule, [300.0, 3600.0], lambda _i, _k: 31.0)
    _assert_every_gap(sent[0], 300.0)
    _assert_every_gap(sent[1], 3600.0)


def test_eligible_at_start_term_holds_back_a_tracker_without_anchor() -> None:
    """The start plus the offset bounds a tracker the due term does not."""
    schedule = _schedule()
    eligible_at = schedule.eligible_at
    assert (
        eligible_at(
            None, 300.0, None, floor=0.0, blocked_until=None, offset=5.0, started=100.0
        )
        == 105.0
    )
    # Overdue: the start term is the later one.
    assert (
        eligible_at(
            -900.0,
            300.0,
            None,
            floor=0.0,
            blocked_until=None,
            offset=5.0,
            started=100.0,
        )
        == 105.0
    )
    # Due after the start: the due term wins, the offset counts once.
    assert (
        eligible_at(
            0.0, 300.0, None, floor=0.0, blocked_until=None, offset=5.0, started=100.0
        )
        == 305.0
    )
    # A start that is not a finite number is left out.
    assert eligible_at(
        None,
        300.0,
        None,
        floor=0.0,
        blocked_until=None,
        offset=5.0,
        started=float("nan"),
    ) == float("-inf")
    assert (
        schedule.PollCandidate(
            "d", None, 300.0, offset=5.0, started=100.0
        ).eligible_at()
        == 105.0
    )
