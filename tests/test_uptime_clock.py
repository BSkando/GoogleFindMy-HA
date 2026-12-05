# tests/test_uptime_clock.py
"""Self-test of the ``uptime_clock`` fixture (``tests/helpers/uptime_clock.py``)."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

from custom_components.googlefindmy.coordinator import polling as polling_module

if TYPE_CHECKING:
    from tests.helpers.uptime_clock import UptimeClock

pytest_plugins = ("tests.helpers.uptime_clock",)

_REAL_MONOTONIC = time.monotonic
# What each run promises at the start of a test, spelled out here rather than
# read from the helper.
_EARLY_LIMIT_S = 200.0
_LONG_AT_LEAST_S = 1_000_000.0


def test_early_uptime_reads_early(uptime_clock: UptimeClock) -> None:
    """The coordinator's clock starts at the value of the run."""
    reading = polling_module.time.monotonic()

    assert uptime_clock.run in {"early_uptime", "long_uptime"}
    if uptime_clock.run == "early_uptime":
        assert reading <= _EARLY_LIMIT_S
    else:
        assert reading >= _LONG_AT_LEAST_S


def test_long_uptime_is_ahead_of_the_host(uptime_clock: UptimeClock) -> None:
    """The long run is ahead of the real clock on every host, however long it is up.

    A test that stamps with the real clock while the code under test reads
    the shifted one must fail on any machine, not only on a fresh CI runner.
    """
    if uptime_clock.run != "long_uptime":
        return
    lead = polling_module.time.monotonic() - _REAL_MONOTONIC()

    assert lead >= _LONG_AT_LEAST_S - 1.0


def test_clock_shift_is_local(uptime_clock: UptimeClock) -> None:
    """Only the module attribute moves; the global clock stays untouched."""
    assert time.monotonic is _REAL_MONOTONIC
    assert polling_module in uptime_clock.modules
    for module in uptime_clock.modules:
        assert module.time is not time
        assert module.time.monotonic() >= uptime_clock.start
        # Everything except ``monotonic`` is the real module's.
        assert module.time.time is time.time
        assert module.time.sleep is time.sleep
