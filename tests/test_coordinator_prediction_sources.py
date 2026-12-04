# tests/test_coordinator_prediction_sources.py
"""The poll prediction learns only from reports that came without a request.

``update_device_cache`` feeds the ``last_seen`` of each accepted row into the
report history behind ``_get_predicted_poll_times``. The answers to our own
requests (the poll cycle, ``source="poll"``, and the manual locate,
``source="locate"``) stay out of it: a prediction learned from them foresees
the next answer to our own request and holds that request back by the
prediction buffer, so every gap grows past the interval the user set.

Reports without a request (a background push, the start-up seed, a released
outlier) still enter the history, and a predicted report still holds back its
own tracker.

The cases run on the harness of
``tests/test_coordinator_poll_cadence_characterization.py``, once with an early
and once with a long host uptime (``uptime_clock``).
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

import pytest

from custom_components.googlefindmy.coordinator.helpers.poll_schedule import (
    next_wake_at,
)
from custom_components.googlefindmy.coordinator.polling import _PREDICTION_BUFFER_S
from tests.test_coordinator_per_tracker_interval import (
    _ROWS,
    _TRACKER_ROW,
    _PostFirstFixAPI,
    _setup,
)
from tests.test_coordinator_poll_cadence_characterization import (
    _drain,
    _fire_wakes,
    _offsets,
    _refresh_at,
)

if TYPE_CHECKING:
    from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
    from tests.helpers.uptime_clock import UptimeClock

pytest_plugins = ("tests.helpers.uptime_clock",)

_A = "trk-a"
_B = "trk-b"
_INTERVAL_S = 300
_TOLERANCE_S = 0.001
_WINDOW_S = 3601.0
_REPORT_GAP_S = 120.0
_FIX: dict[str, Any] = {"latitude": 49.89, "longitude": 10.89, "accuracy": 20.0}


def _history(coord: GoogleFindMyCoordinator, dev_id: str) -> list[float]:
    store = getattr(coord, "_device_update_history", None) or {}
    return list(store.get(dev_id, ()))


def _report(
    coord: GoogleFindMyCoordinator,
    dev_id: str,
    last_seen: float,
    source: str | None = None,
) -> None:
    """Write one report the way the push receiver does (``source`` omitted)."""
    payload = {**_FIX, "last_seen": last_seen}
    if source is None:
        coord.update_device_cache(dev_id, payload)
    else:
        coord.update_device_cache(dev_id, payload, source=source)


@pytest.mark.asyncio
@pytest.mark.parametrize("answer_s", [2.5, 31.0])
async def test_own_answers_keep_the_interval(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, answer_s: float
) -> None:
    """Every request answered with a fresh fix still leaves one interval after the last.

    One tracker at 300 s; each request POSTs as it starts and answers
    ``answer_s`` later with ``last_seen`` = now. Over one hour that is 13
    requests 300 s apart, and the answers leave no history behind.
    """
    coord, clock, api, start = _setup(
        monkeypatch,
        uptime_clock,
        _PostFirstFixAPI,
        devices=[_TRACKER_ROW],
        own={_A: _INTERVAL_S},
    )
    api.duration = answer_s

    await _refresh_at(coord, clock, start)
    await _fire_wakes(coord, clock, start + _WINDOW_S, inclusive=True)

    sends = _offsets(api, _A, start)
    gaps = [round(b - a, 3) for a, b in zip(sends, sends[1:], strict=False)]
    assert len(sends) == 13, f"sends at {sends}, gaps {gaps}"
    assert gaps == [pytest.approx(300.0, abs=_TOLERANCE_S)] * 12, f"gaps {gaps}"
    assert _history(coord, _A) == []
    assert coord._get_predicted_poll_times() == {}


@pytest.mark.asyncio
async def test_manual_locate_answer_stays_out_of_the_history(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A manual locate answer reaches the cache and the statistics, not the history."""
    coord, clock, _api, start = _setup(
        monkeypatch,
        uptime_clock,
        _PostFirstFixAPI,
        devices=[_TRACKER_ROW],
        own={_A: _INTERVAL_S},
    )
    await _refresh_at(coord, clock, start)
    background_before = coord.stats["background_updates"]

    clock.advance_to(start + 100.0)
    result = await coord.async_locate_device(_A)
    await _drain(coord)

    assert result
    assert _history(coord, _A) == []
    assert coord.stats["background_updates"] == background_before + 1
    cached = coord._device_location_data[_A]
    assert cached["latitude"] == pytest.approx(_FIX["latitude"])
    # The cache keeps whole seconds of ``last_seen``.
    assert cached["last_seen"] == pytest.approx(clock.wall, abs=1.0)


@pytest.mark.asyncio
async def test_report_without_request_enters_the_history(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """Pushes without a source and the start-up seed still feed the prediction."""
    coord, clock, _api, start = _setup(
        monkeypatch,
        uptime_clock,
        _PostFirstFixAPI,
        devices=[_TRACKER_ROW],
        own={_A: _INTERVAL_S},
    )
    clock.advance_to(start + 10.0)
    first = clock.wall

    _report(coord, _A, first)
    _report(coord, _A, first + _REPORT_GAP_S)
    _report(coord, _A, first + 2 * _REPORT_GAP_S, source="seed")
    await _drain(coord)

    assert _history(coord, _A) == [
        pytest.approx(first),
        pytest.approx(first + _REPORT_GAP_S),
        pytest.approx(first + 2 * _REPORT_GAP_S),
    ]
    predictions = coord._get_predicted_poll_times()
    assert predictions.get(_A) == pytest.approx(first + 3 * _REPORT_GAP_S)


@pytest.mark.asyncio
async def test_reports_without_request_still_hold_back_their_tracker(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A report predicted 30 s ahead blocks its tracker until 30 + 45 s; the other stays.

    Both trackers run at 300 s. ``trk-a`` has three reports without a request,
    120 s apart, the last 90 s ago, so the next is due in 30 s. ``trk-b`` has
    none. The block ends after ``trk-a``'s own due time, so the block decides
    its next wake-up.
    """
    coord, clock, _api, start = _setup(
        monkeypatch,
        uptime_clock,
        _PostFirstFixAPI,
        devices=_ROWS,
        own={_A: _INTERVAL_S, _B: _INTERVAL_S},
    )
    await _refresh_at(coord, clock, start)
    clock.advance_to(start + 290.0)
    now = clock.mono
    wall = clock.wall
    for back in (330.0, 210.0, 90.0):
        _report(coord, _A, wall - back)
    await _drain(coord)

    blocks = coord._predicted_poll_blocks(now)

    block_end = now + 30.0 + _PREDICTION_BUFFER_S
    assert blocks == {_A: pytest.approx(block_end, abs=_TOLERANCE_S)}
    _by_id, candidates = coord._poll_candidate_schedules(
        coord._live_poll_candidates() or list(_ROWS), now
    )
    by_device = {candidate.device_id: candidate for candidate in candidates}
    wake_a = next_wake_at([by_device[_A]])
    wake_b = next_wake_at([by_device[_B]])
    assert wake_a is not None
    assert wake_a >= block_end - _TOLERANCE_S
    # trk-b keeps its own due time: one interval after its POST stamp.
    assert by_device[_B].blocked_until is None
    assert wake_b is not None
    assert wake_b < block_end
