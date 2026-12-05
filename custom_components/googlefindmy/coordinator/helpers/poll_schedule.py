# custom_components/googlefindmy/coordinator/helpers/poll_schedule.py
"""Due times of automatic location requests, one schedule per tracker.

Every tracker carries an anchor on the monotonic clock. Its next automatic
request is due one interval after the anchor; the anchor moves to the moment of
each attempt, so the interval a user sets is the distance between two requests
of that tracker, measured from attempt to attempt.

The functions here are pure: they never read a clock and never import Home
Assistant. The coordinator passes readings of the monotonic clock in and keeps the
state (anchor, time of the last attempt) itself.

A tracker without an anchor (never asked since start, or its stored anchor was
not a usable number) is due at once, so a new tracker is not starved behind
trackers that already have a schedule. The floor after its last attempt, a
block (a held-back prediction) and the start offset still apply to it.
"""

from __future__ import annotations

import math
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Final

__all__ = [
    "PollCandidate",
    "advance_anchor",
    "due_at",
    "eligible_at",
    "finite_or_none",
    "next_wake_at",
    "order_due_devices",
]


class RequestSkipped(Enum):
    """Why a guarded location request sent nothing."""

    FLOOR = "floor"


# The tracker was requested within its floor since the caller checked.
REQUEST_SKIPPED_FLOOR: Final = RequestSkipped.FLOOR


def finite_or_none(value: object) -> float | None:
    """Return ``value`` as a float if it is a finite real number, else ``None``.

    ``bool`` is refused although it is an ``int`` subclass: a flag that slipped
    into a time field must not read as 0 or 1 seconds. NaN and both infinities
    are refused as well; one of them in an anchor would otherwise make a tracker
    due forever or never.
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    if not math.isfinite(number):
        return None
    return number


def due_at(anchor: float | None, interval: float) -> float | None:
    """Return the due time ``anchor + interval``, or ``None`` without a schedule.

    ``None`` means there is no usable schedule: no anchor, or an anchor or an
    interval that is not a finite number, or an interval that is not positive.
    """
    start = finite_or_none(anchor)
    step = finite_or_none(interval)
    if start is None or step is None or step <= 0:
        return None
    return start + step


def eligible_at(
    anchor: float | None,
    interval: float,
    last_sent: float | None,
    *,
    floor: float,
    blocked_until: float | None,
    offset: float,
    started: float | None = None,
) -> float:
    """Return the earliest moment the next automatic request may leave.

    That is the latest of four times: the due time plus the start offset, the
    start of the schedule plus the start offset, the last attempt plus the
    floor, and the end of a block. The offset is added here and nowhere else,
    so the wake-up time computed from this value carries it exactly once.

    The start term covers the trackers the due term misses: one without an
    anchor (a new install, the first start after an update) and one overdue
    after a long pause. Without it two accounts started together would ask
    such trackers in lockstep for good. After the first attempt the term lies
    in the past and no longer counts.

    Without a schedule (see ``due_at``) the due term is ``-inf``: the tracker is
    due at once. The other terms still count, so a tracker without an anchor
    stays held back until its floor, a block and the start offset have passed.
    A term that is not a finite number is left out; with none left the result
    is ``-inf``.
    """
    terms: list[float] = []
    due = due_at(anchor, interval)
    if due is not None:
        terms.append(due + (finite_or_none(offset) or 0.0))
    begin = finite_or_none(started)
    if begin is not None:
        terms.append(begin + (finite_or_none(offset) or 0.0))
    sent = finite_or_none(last_sent)
    minimum = finite_or_none(floor)
    if sent is not None and minimum is not None:
        terms.append(sent + minimum)
    block = finite_or_none(blocked_until)
    if block is not None:
        terms.append(block)
    return max(terms, default=-math.inf)


def advance_anchor(
    anchor: float | None, sent_at: float, interval: float, offset: float
) -> float:
    """Return the new anchor after an attempt at ``sent_at``.

    The next request is due one interval after this attempt, not one interval
    after the previous due time: a late attempt (a long cycle, a slow answer)
    moves the schedule with it instead of being made up by a shorter gap. A
    pause longer than an interval needs no branch of its own, because it gives
    the same value: one request, then the interval again, nothing caught up.

    The offset is subtracted because ``eligible_at`` adds it back; without the
    subtraction every gap would grow by the offset. ``anchor`` and ``interval``
    do not enter the result; they stay in the signature so every caller passes
    the full schedule and a change of the rule stays local to this function.
    """
    return sent_at - offset


@dataclass(frozen=True, slots=True)
class PollCandidate:
    """Schedule of one tracker as the selection sees it."""

    device_id: str
    anchor: float | None
    interval: float
    last_sent: float | None = None
    floor: float = 0.0
    blocked_until: float | None = None
    offset: float = 0.0
    started: float | None = None

    def eligible_at(self) -> float:
        """Return ``eligible_at`` for this candidate."""
        return eligible_at(
            self.anchor,
            self.interval,
            self.last_sent,
            floor=self.floor,
            blocked_until=self.blocked_until,
            offset=self.offset,
            started=self.started,
        )


def order_due_devices(candidates: Sequence[PollCandidate], now: float) -> list[str]:
    """Return the ids of all candidates that may be asked at ``now``, in order.

    A candidate may be asked when its ``eligible_at`` is at or before ``now``.
    The order is by due time, a candidate without a schedule first; equal due
    times keep the order of ``candidates``, so the order is stable from cycle to
    cycle.
    """
    due: list[tuple[float, int, str]] = []
    for position, candidate in enumerate(candidates):
        if candidate.eligible_at() <= now:
            when = due_at(candidate.anchor, candidate.interval)
            due.append(
                (-math.inf if when is None else when, position, candidate.device_id)
            )
    due.sort(key=lambda item: (item[0], item[1]))
    return [device_id for _when, _position, device_id in due]


def next_wake_at(candidates: Iterable[PollCandidate]) -> float | None:
    """Return the smallest ``eligible_at`` of ``candidates``, ``None`` without any."""
    return min(
        (candidate.eligible_at() for candidate in candidates),
        default=None,
    )
