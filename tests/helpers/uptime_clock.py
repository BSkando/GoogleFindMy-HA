# tests/helpers/uptime_clock.py
"""Monotonic clock that starts early or late: the ``uptime_clock`` fixture.

``time.monotonic`` counts from the boot of the host. A test that puts a stamp
at ``0.0`` (or another small value) and lets the code under test compare it
with the real clock measures how long the machine has been up: it is green on
a host that has been running for weeks and red on a freshly started CI runner.

Every test that uses the fixture runs twice:

* ``long_uptime``: the monotonic clock reads the host's own reading plus
  1 000 000 s when the test starts, so it is far ahead of the real clock on
  every host;
* ``early_uptime``: it reads 100 s, as right after a boot.

The fixture replaces the module attribute ``time`` of the coordinator modules
that read the monotonic clock (``CLOCK_MODULES``) with a stand-in that
overrides ``monotonic`` only and hands every other attribute to the real
``time`` module. The global ``time.monotonic`` is never touched.

A test that drives its own fake clock starts that clock at
``uptime_clock.start`` and installs it on ``uptime_clock.modules``.

Use it from a test module with
``pytest_plugins = ("tests.helpers.uptime_clock",)`` and import ``UptimeClock``
only under ``TYPE_CHECKING``: a runtime import before ``pytest_plugins`` loads
the module keeps pytest from rewriting it and warns.
"""

from __future__ import annotations

import time
from types import ModuleType
from typing import Any

import pytest

from custom_components.googlefindmy.coordinator import locate, main, polling
from custom_components.googlefindmy.coordinator.helpers import locate_clock

__all__ = ["CLOCK_MODULES", "UPTIME_RUNS", "UptimeClock", "uptime_clock"]

# Reading of the monotonic clock when a test starts, per run. A run listed in
# ``_AHEAD_OF_HOST`` adds the host's own reading: a fixed 1 000 000 s lies
# behind the real clock on a host that has been up for more than about eleven
# days, and a test that stamps with the real clock while the code reads this
# one would then pass there and fail only on a freshly started CI runner.
UPTIME_RUNS: dict[str, float] = {
    "long_uptime": 1_000_000.0,
    "early_uptime": 100.0,
}
_AHEAD_OF_HOST: frozenset[str] = frozenset({"long_uptime"})

# Every coordinator module that reads ``time.monotonic`` through its own
# module attribute ``time``.
CLOCK_MODULES: tuple[ModuleType, ...] = (polling, main, locate, locate_clock)


class UptimeClock:
    """Real monotonic clock, shifted so that it reads ``start`` when created."""

    # The modules the fixture moves; a test with its own fake clock installs
    # that clock on the same modules.
    modules: tuple[ModuleType, ...] = CLOCK_MODULES

    def __init__(self, run: str, start: float) -> None:
        self.run = run
        self.start = start
        self.shift = start - time.monotonic()

    def monotonic(self) -> float:
        """Return the shifted monotonic time."""
        return time.monotonic() + self.shift


class _ShiftedTime:
    """Stand-in for the ``time`` module that overrides ``monotonic`` only."""

    def __init__(self, clock: UptimeClock) -> None:
        self._clock = clock

    def monotonic(self) -> float:
        return self._clock.monotonic()

    def __getattr__(self, name: str) -> Any:
        return getattr(time, name)


@pytest.fixture(params=sorted(UPTIME_RUNS))
def uptime_clock(
    request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch
) -> UptimeClock:
    """Run the test with an early and with a long host uptime."""
    run = str(request.param)
    start = UPTIME_RUNS[run]
    if run in _AHEAD_OF_HOST:
        start += time.monotonic()
    clock = UptimeClock(run, start)
    shifted = _ShiftedTime(clock)
    for module in CLOCK_MODULES:
        monkeypatch.setattr(module, "time", shifted)
    return clock
