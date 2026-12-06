# tests/helpers/poll_wake.py
"""Stand-in for the timer behind the poll wake-up of the coordinator.

Automatic location requests start only at the wake-up time of an account
(``_async_on_poll_wake`` in ``coordinator/polling.py``); a refresh only arms
that time. The coordinator takes its timer from the attribute
``_poll_call_later`` when set, else from ``async_call_later``.

``WakeRecorder`` takes that place. It keeps the one pending wake-up as a time
on the monotonic clock the coordinator reads, so it follows a fake clock that
a test installs on the coordinator modules. ``fire_due`` runs the pending
wake-up when that clock has reached it, which is what the Home Assistant timer
does. Use the full import path; nothing here is re-exported.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from custom_components.googlefindmy.coordinator import polling as polling_module

__all__ = ["WakeRecorder", "install_wake_recorder"]


def _coordinator_monotonic() -> float:
    """The monotonic clock as ``coordinator/polling.py`` reads it now."""
    return float(polling_module.time.monotonic())


class WakeRecorder:
    """Record the wake-up timer and fire it once its time has come."""

    def __init__(self, clock: Callable[[], float] = _coordinator_monotonic) -> None:
        self._clock = clock
        self._pending: list[Any] | None = None
        # Every time armed, in order, including the ones replaced later.
        self.armed: list[float] = []
        self.fired: list[float] = []

    def __call__(self, _hass: Any, delay: float, action: Callable[[Any], None]) -> Any:
        target = self._clock() + float(delay)
        entry: list[Any] = [target, action]
        self._pending = entry
        self.armed.append(target)

        def _remove() -> None:
            if self._pending is entry:
                self._pending = None

        return _remove

    @property
    def pending_at(self) -> float | None:
        """Time of the pending wake-up on the coordinator's clock, or ``None``."""
        return None if self._pending is None else float(self._pending[0])

    def fire_due(self) -> bool:
        """Run the pending wake-up if its time has come; return whether it ran."""
        entry = self._pending
        if entry is None or entry[0] > self._clock():
            return False
        self._pending = None
        self.fired.append(self._clock())
        entry[1](None)
        return True


def install_wake_recorder(coordinator: Any) -> WakeRecorder:
    """Put a fresh ``WakeRecorder`` on ``coordinator`` and return it."""
    recorder = WakeRecorder()
    coordinator._poll_call_later = recorder
    return recorder
