# tests/test_coordinator_per_tracker_interval.py
"""Per-device poll interval: the cascade, its stored form and its writer.

The interval of one device comes from its own stored value, else from the
account interval, else from ``DEFAULT_LOCATION_POLL_INTERVAL``. Own values live
in the option ``tracker_poll_intervals`` (canonical id -> seconds), are read live
and clamped to the allowed range instead of being dropped. The writer replaces
the stored mapping (copy-on-write), because the core compares old and new
options with ``!=`` and would not store an in-place change.

The schedule built on that interval: every tracker carries its own anchor on
the monotonic clock (``_poll_anchor_mono``) and the moment of its last attempt
(``_poll_last_sent_mono``). After each attempt the cycle moves the anchor to the
POST stamp of that attempt, or to the end of the attempt when no request left
the integration. Those tests drive the real ``_async_update_data`` on the
harness of ``tests/test_coordinator_poll_cadence_characterization.py``: a fake
clock that starts at the value of the ``uptime_clock`` fixture, so every case
runs once with an early and once with a long host uptime.
"""

from __future__ import annotations

import ast
import asyncio
import importlib
import importlib.util
import math
from pathlib import Path
from types import MappingProxyType, ModuleType, SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock

import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

import custom_components.googlefindmy as integration
from custom_components.googlefindmy import const, diagnostics
from custom_components.googlefindmy.const import DOMAIN, PHONE_ID_PREFIX
from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.NovaApi import nova_request as nova_request_module
from custom_components.googlefindmy.NovaApi.ExecuteAction.LocateTracker.location_request import (
    LocationRequestNotAcceptedError,
)
from tests.helpers.config_entries_stub import make_config_entry
from tests.test_coordinator_automatic_polling import (
    _Cache,
    _DispatchingAPI,
    _Hass,
)
from tests.test_coordinator_poll_cadence_characterization import (
    _REQUEST_DURATION_S,
    _TICK_FRACTION_S,
    _CadenceAPI,
    _FakeClock,
    _grid,
    _offsets,
    _refresh_at,
)
from tests.test_coordinator_poll_cadence_characterization import (
    _make_coordinator as _make_cadence_coordinator,
)
from tests.test_coordinator_poll_cadence_characterization import (
    _run as _run_ticks,
)
from tests.test_diagnostics_p1_per_device import (
    _make_entry_and_hass,
    _patch_registries,
    _PerDeviceCoordinator,
    _run,
)

if TYPE_CHECKING:
    from tests.helpers.uptime_clock import UptimeClock

pytest_plugins = ("tests.helpers.uptime_clock",)

# The option key is spelled out on purpose: the stored option is a contract
# with existing installations, so the string itself is under test.
_OPT_INTERVALS = "tracker_poll_intervals"
_ENTRY_ID = "entry-interval"
_MIN = 300
_MAX = 86400


def _coordinator(
    monkeypatch: pytest.MonkeyPatch,
    *,
    account: Any,
    options: Any,
) -> GoogleFindMyCoordinator:
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.GoogleFindMyCoordinator._async_load_stats",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.main.GoogleFindMyAPI",
        lambda *_args, **_kwargs: _DispatchingAPI(),
    )
    coord = GoogleFindMyCoordinator(
        _Hass(asyncio.get_running_loop()),
        cache=_Cache(),
        location_poll_interval=600,
    )
    # Set after construction: the constructor converts with ``int()``, which
    # raises for NaN; the cascade must still cope with such an attribute.
    coord.location_poll_interval = account
    entry = make_config_entry(entry_id=_ENTRY_ID, options={}, data={})
    entry.options = options
    coord.config_entry = entry
    return coord


def test_constants_pin_the_decided_values() -> None:
    """Default, floor and ceiling of the interval, as numbers, not as names."""
    assert const.DEFAULT_LOCATION_POLL_INTERVAL == 7200
    assert const.TRACKER_POLL_INTERVAL_MIN_S == _MIN
    assert const.TRACKER_POLL_INTERVAL_MAX_S == _MAX
    assert const.OPT_TRACKER_POLL_INTERVALS == _OPT_INTERVALS
    assert _OPT_INTERVALS in const.OPTION_KEYS
    assert const.DEFAULT_OPTIONS[_OPT_INTERVALS] == {}
    for name in (
        "OPT_TRACKER_POLL_INTERVALS",
        "OPT_POLL_INTERVAL_EXACT",
        "TRACKER_POLL_INTERVAL_MIN_S",
        "TRACKER_POLL_INTERVAL_MAX_S",
        "coerce_tracker_poll_interval_mapping",
        "poll_interval_s_to_min",
        "poll_interval_min_to_s",
    ):
        assert name in const.__all__
    # The marker must be absent from both: its absence marks an old entry.
    assert const.OPT_POLL_INTERVAL_EXACT not in const.OPTION_KEYS
    assert const.OPT_POLL_INTERVAL_EXACT not in const.DEFAULT_OPTIONS
    field = const.CONFIG_FIELDS[const.OPT_LOCATION_POLL_INTERVAL]
    assert (field["min"], field["max"]) == (_MIN, _MAX)


@pytest.mark.asyncio
async def test_cascade_three_levels(monkeypatch: pytest.MonkeyPatch) -> None:
    """Own value > account value > default, each level decisive once."""
    coord = _coordinator(
        monkeypatch, account=900, options={_OPT_INTERVALS: {"dev-own": 1800}}
    )
    assert coord.get_tracker_poll_interval("dev-own") == 1800
    assert coord.get_tracker_poll_interval("dev-other") == 900

    coord.location_poll_interval = None
    assert coord.get_tracker_poll_interval("dev-other") == 7200
    assert coord.get_tracker_poll_interval("dev-own") == 1800


@pytest.mark.asyncio
async def test_account_value_301_is_used_as_is(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    coord = _coordinator(monkeypatch, account=301, options={})
    assert coord.get_tracker_poll_interval("dev") == 301


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "bad", [math.nan, math.inf, -math.inf, True, False, "900", 0, -60]
)
async def test_unusable_values_fall_back(
    monkeypatch: pytest.MonkeyPatch, bad: Any
) -> None:
    """An unusable own value falls to the account, an unusable account to the default."""
    coord = _coordinator(monkeypatch, account=900, options={_OPT_INTERVALS: {"d": bad}})
    expected_own = 900
    if isinstance(bad, int) and not isinstance(bad, bool):
        # A finite int is clamped, not dropped.
        expected_own = _MIN
    assert coord.get_tracker_poll_interval("d") == expected_own

    coord.location_poll_interval = bad
    assert coord.get_tracker_poll_interval("x") == 7200


@pytest.mark.parametrize(
    ("stored", "expected"),
    [
        (299, _MIN),
        (300, 300),
        (_MAX, _MAX),
        (_MAX + 1, _MAX),
        (1800.9, 1800),
    ],
)
def test_coercion_bounds(stored: Any, expected: int) -> None:
    result = const.coerce_tracker_poll_interval_mapping({"dev": stored})
    assert result == {"dev": expected}


def test_coercion_drops_bad_keys_and_shapes() -> None:
    raw = {"": 600, 5: 600, "ok": 600, "nan": math.nan, "s": "600"}
    assert const.coerce_tracker_poll_interval_mapping(raw) == {"ok": 600}
    assert const.coerce_tracker_poll_interval_mapping([("ok", 600)]) == {}
    assert const.coerce_tracker_poll_interval_mapping(None) == {}


@pytest.mark.asyncio
async def test_own_value_is_read_from_a_mapping_proxy(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The core hands out ``MappingProxyType``; a ``dict`` guard would miss it."""
    stored = MappingProxyType({"dev": 3600})
    options = MappingProxyType({_OPT_INTERVALS: stored})
    coord = _coordinator(monkeypatch, account=900, options=options)
    assert type(coord.config_entry.options[_OPT_INTERVALS]) is MappingProxyType
    assert coord.get_tracker_poll_interval("dev") == 3600


@pytest.mark.asyncio
async def test_unreadable_option_yields_no_own_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _Failing(dict[str, Any]):
        def get(self, key: Any, default: Any = None) -> Any:
            raise RuntimeError("options store unreadable")

    coord = _coordinator(monkeypatch, account=900, options=_Failing())
    assert coord.get_tracker_poll_interval("dev") == 900


def test_account_value_only_in_data_is_found_by_the_read_rule() -> None:
    """The setup reads options before data (``_opt``), so data alone is found."""
    entry = make_config_entry(
        entry_id=_ENTRY_ID,
        options={},
        data={const.OPT_LOCATION_POLL_INTERVAL: 1200},
    )
    value = integration._opt(
        entry, const.OPT_LOCATION_POLL_INTERVAL, const.DEFAULT_LOCATION_POLL_INTERVAL
    )
    assert value == 1200


# ---------------------------------------------------------------------------
# The writer, against the real config-entry manager (its ``!=`` decides)
# ---------------------------------------------------------------------------


def _core_coordinator(
    monkeypatch: pytest.MonkeyPatch, hass: Any, options: dict[str, Any]
) -> tuple[GoogleFindMyCoordinator, MockConfigEntry]:
    entry = MockConfigEntry(domain=DOMAIN, entry_id=_ENTRY_ID, options=options)
    entry.add_to_hass(hass)
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.GoogleFindMyCoordinator._async_load_stats",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.main.GoogleFindMyAPI",
        lambda *_args, **_kwargs: _DispatchingAPI(),
    )
    coord = GoogleFindMyCoordinator(_Hass(asyncio.get_running_loop()), cache=_Cache())
    coord.hass = hass
    coord.config_entry = entry
    return coord, entry


@pytest.mark.asyncio
async def test_writer_is_copy_on_write(
    hass: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    coord, entry = _core_coordinator(
        monkeypatch, hass, {_OPT_INTERVALS: {"dev-a": 600}}
    )
    stored_before = entry.options[_OPT_INTERVALS]

    assert coord.async_set_tracker_poll_interval("dev-b", 1200) is True

    assert entry.options[_OPT_INTERVALS] == {"dev-a": 600, "dev-b": 1200}
    assert entry.options[_OPT_INTERVALS] is not stored_before
    assert stored_before == {"dev-a": 600}
    assert const.DEFAULT_OPTIONS[_OPT_INTERVALS] == {}
    assert coord.get_tracker_poll_interval("dev-b") == 1200


@pytest.mark.asyncio
async def test_writer_starting_from_the_default_never_shares_it(
    hass: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    coord, entry = _core_coordinator(monkeypatch, hass, {})

    assert coord.async_set_tracker_poll_interval("dev", 10) is True

    assert entry.options[_OPT_INTERVALS] == {"dev": _MIN}
    assert entry.options[_OPT_INTERVALS] is not const.DEFAULT_OPTIONS[_OPT_INTERVALS]
    assert const.DEFAULT_OPTIONS[_OPT_INTERVALS] == {}


@pytest.mark.asyncio
async def test_writer_stores_nothing_for_an_unchanged_or_unusable_value(
    hass: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    coord, entry = _core_coordinator(monkeypatch, hass, {_OPT_INTERVALS: {"d": 600}})

    assert coord.async_set_tracker_poll_interval("d", 600) is False
    assert coord.async_set_tracker_poll_interval("d", math.nan) is False
    assert coord.async_set_tracker_poll_interval("", 600) is False
    assert entry.options[_OPT_INTERVALS] == {"d": 600}


def test_writer_without_entry_stores_nothing() -> None:
    coord = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    coord.hass = SimpleNamespace(config_entries=None)
    coord.config_entry = None
    assert coord.async_set_tracker_poll_interval("d", 600) is False


def test_reader_without_entry_falls_back_to_the_account_value() -> None:
    coord = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    coord.config_entry = None
    coord.location_poll_interval = 600
    assert coord.get_tracker_poll_interval("d") == 600


# ---------------------------------------------------------------------------
# Diagnostics: count, minimum and maximum; values without keys
# ---------------------------------------------------------------------------


def test_diagnostics_show_counts_and_values_without_ids(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    coordinator = _PerDeviceCoordinator(data=[{"device_id": "dev-a"}])
    entry, hass = _make_entry_and_hass(coordinator)
    entry.options = {_OPT_INTERVALS: {"dev-a": 1800, "dev-b": 600, "dev-c": 99999}}
    coordinator.config_entry = entry
    _patch_registries(monkeypatch)

    payload = _run(diagnostics.async_get_config_entry_diagnostics(hass, entry))

    config = payload["config"]
    assert config["tracker_poll_intervals_count"] == 3
    assert config["tracker_poll_interval_min"] == 600
    assert config["tracker_poll_interval_max"] == _MAX
    effective = payload["effective_config"]
    assert effective[_OPT_INTERVALS] == [600, 1800, _MAX]
    for dev in ("dev-a", "dev-b", "dev-c"):
        assert dev not in repr(effective)


def test_diagnostics_without_own_values(monkeypatch: pytest.MonkeyPatch) -> None:
    coordinator = _PerDeviceCoordinator(data=[])
    entry, hass = _make_entry_and_hass(coordinator)
    entry.options = {}
    coordinator.config_entry = entry
    _patch_registries(monkeypatch)

    payload = _run(diagnostics.async_get_config_entry_diagnostics(hass, entry))

    config = payload["config"]
    assert config["tracker_poll_intervals_count"] == 0
    assert config["tracker_poll_interval_min"] is None
    assert config["tracker_poll_interval_max"] is None
    assert _OPT_INTERVALS not in payload["effective_config"]


# ---------------------------------------------------------------------------
# Phone class: a phone row without a canonical ID has its own default
# ---------------------------------------------------------------------------

_PHONE = "aphone-0123456789abcdef"


@pytest.mark.asyncio
@pytest.mark.parametrize("account", [300, 3600])
async def test_phone_row_default_is_class_default(
    monkeypatch: pytest.MonkeyPatch, account: int
) -> None:
    coord = _coordinator(monkeypatch, account=account, options={})
    assert const.PHONE_DEFAULT_POLL_INTERVAL_S == 900
    assert coord.get_tracker_poll_interval(_PHONE) == 900
    # Control: a tracker of the same account follows the account.
    assert coord.get_tracker_poll_interval("tracker") == account


@pytest.mark.asyncio
async def test_phone_row_own_value_300_is_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The phone floor is the general one; there is no second, higher floor."""
    coord = _coordinator(
        monkeypatch, account=3600, options={_OPT_INTERVALS: {_PHONE: 300}}
    )
    assert coord.get_tracker_poll_interval(_PHONE) == 300


@pytest.mark.asyncio
async def test_owned_phone_with_canonic_id_follows_tracker_cascade(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A phone with a canonical ID is asked with the tracker request.

    Its row id is the canonical id, not an ``aphone-`` id, so the class
    decision by ``is_phone_id`` must leave it to the account interval even
    though the device has a phone target.
    """
    canonical = "6af52766-phone-with-canonical-id"
    coord = _coordinator(monkeypatch, account=480, options={})
    assert coord.get_tracker_poll_interval(canonical) == 480


# --- Schedule per tracker inside the coordinator ---

_SCHEDULE_MODULE = "custom_components.googlefindmy.coordinator.helpers.poll_schedule"
_PACKAGE = Path(__file__).resolve().parents[1] / "custom_components" / "googlefindmy"
_TOLERANCE_S = 0.001
_WINDOW_S = 1800.0
_PHONE_ID = f"{PHONE_ID_PREFIX}per-tracker"
_TRACKER_ROW = {"id": "trk-a", "name": "Tag A"}
_OTHER_ROW = {"id": "trk-b", "name": "Tag B"}
_PHONE_ROW = {"id": _PHONE_ID, "name": "Phone", "locate_route": "phone"}
# Spelled out for the same reason as ``_OPT_INTERVALS``.
_OPT_ENABLED = "automatic_polling_enabled"


class _SilentAPI(_CadenceAPI):
    """A request that takes its time but never POSTs and returns nothing."""

    async def async_get_device_location(self, dev_id: str, _dev_name: str) -> Any:
        self.calls.append((dev_id, self._clock.mono))
        self._clock.advance(_REQUEST_DURATION_S)
        return {}


class _PostFirstAPI(_CadenceAPI):
    """A request that POSTs as it starts and then waits for its answer."""

    async def async_get_device_location(self, dev_id: str, _dev_name: str) -> Any:
        self.calls.append((dev_id, self._clock.mono))
        nova_request_module._notify_request_dispatch()
        self._clock.advance(_REQUEST_DURATION_S)
        return {}


class _RefusingAPI(_CadenceAPI):
    """A phone request refused before its POST (FCM not ready)."""

    async def async_get_device_location(self, dev_id: str, _dev_name: str) -> Any:
        self.calls.append((dev_id, self._clock.mono))
        raise LocationRequestNotAcceptedError(stage="phone_fcm_not_ready")


def _schedule() -> ModuleType:
    """The schedule module, or a failed test if it does not exist yet.

    Called in the test body, not as a fixture: ``pytest.fail`` in a fixture
    counts as an error in setup, not as a failed test.
    """
    if importlib.util.find_spec(_SCHEDULE_MODULE) is None:
        pytest.fail(f"{_SCHEDULE_MODULE} is missing")
    return importlib.import_module(_SCHEDULE_MODULE)


def _setup(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    api_type: type[_CadenceAPI] = _CadenceAPI,
    *,
    devices: list[dict[str, Any]],
    own: dict[str, int] | None = None,
    enabled: list[str] | None = None,
    interval: int = 60,
) -> tuple[GoogleFindMyCoordinator, _FakeClock, Any, float]:
    """Coordinator on a fake clock, account interval ``interval``.

    ``own`` stores per-tracker intervals; ``enabled`` replaces the list of
    trackers whose automatic requests are turned on (default: all).
    """
    start = uptime_clock.start + _TICK_FRACTION_S
    clock = _FakeClock(start)
    api = api_type(clock)
    coord = _make_cadence_coordinator(
        monkeypatch, uptime_clock, clock, api, interval=interval, devices=devices
    )
    options = coord.config_entry.options
    if own is not None:
        options[_OPT_INTERVALS] = dict(own)
    if enabled is not None:
        options[_OPT_ENABLED] = list(enabled)
    return coord, clock, api, start


def _anchors(coord: GoogleFindMyCoordinator) -> dict[str, float]:
    return getattr(coord, "_poll_anchor_mono", None) or {}


def _last_sent(coord: GoogleFindMyCoordinator) -> dict[str, float]:
    return getattr(coord, "_poll_last_sent_mono", None) or {}


def _gaps(times: list[float]) -> list[float]:
    return [round(b - a, 3) for a, b in zip(times, times[1:], strict=False)]


@pytest.mark.asyncio
async def test_anchor_moves_to_the_post_stamp(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(i) The anchor is the POST stamp of the attempt, not its start."""
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, devices=[_TRACKER_ROW], own={"trk-a": 300}
    )

    await _refresh_at(coord, clock, start)

    assert api.calls == [("trk-a", start)]
    stamp = coord._locate_requested_mono["trk-a"]
    # The request POSTs at its end; its start and its POST differ.
    assert stamp == start + _REQUEST_DURATION_S
    assert _anchors(coord).get("trk-a") == stamp
    assert _last_sent(coord).get("trk-a") == stamp


@pytest.mark.asyncio
async def test_attempt_without_post_still_moves_the_schedule(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(j) A tracker at 300 s that never POSTs is tried 6 times in 30 min, not 30."""
    coord, clock, api, start = _setup(
        monkeypatch,
        uptime_clock,
        _SilentAPI,
        devices=[_TRACKER_ROW],
        own={"trk-a": 300},
    )

    await _run_ticks(coord, clock, _grid(start, start + _WINDOW_S))

    attempts = _offsets(api, "trk-a", start)
    assert "trk-a" not in coord._locate_requested_mono
    assert len(attempts) == 6, attempts
    assert min(_gaps(attempts)) >= 300.0, attempts
    # The anchor sits at the end of the last attempt.
    last = start + attempts[-1] + _REQUEST_DURATION_S
    assert _anchors(coord).get("trk-a") == pytest.approx(last, abs=_TOLERANCE_S)


@pytest.mark.asyncio
async def test_disabled_overdue_tracker_is_neither_asked_nor_moved(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(k) A tracker turned off keeps its overdue anchor and is not asked."""
    coord, clock, api, start = _setup(
        monkeypatch,
        uptime_clock,
        devices=[_TRACKER_ROW, _OTHER_ROW],
        own={"trk-a": 300, "trk-b": 300},
        enabled=["trk-a"],
    )
    overdue = start - 10_000.0
    coord._poll_anchor_mono["trk-b"] = overdue
    coord._poll_last_sent_mono["trk-b"] = overdue

    await _run_ticks(coord, clock, _grid(start, start + 600.0))

    assert _offsets(api, "trk-b", start) == []
    assert _offsets(api, "trk-a", start)
    assert _anchors(coord)["trk-b"] == overdue
    assert _last_sent(coord)["trk-b"] == overdue


@pytest.mark.asyncio
async def test_no_due_tracker_keeps_the_auth_streak(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(l) Trackers on, none due yet: the transient auth streak stands."""
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, devices=[_TRACKER_ROW], own={"trk-a": 3600}
    )
    coord._poll_anchor_mono["trk-a"] = start
    coord._poll_last_sent_mono["trk-a"] = start
    coord._consecutive_transient_auth_failures = 2

    await _refresh_at(coord, clock, start + 60.0)

    assert api.calls == []
    assert coord._consecutive_transient_auth_failures == 2


@pytest.mark.asyncio
async def test_manual_locate_stays_allowed(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(m) The schedule writes no poll cooldown; a manual locate stays allowed."""
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, devices=[_TRACKER_ROW], own={"trk-a": 3600}
    )

    await _refresh_at(coord, clock, start)

    assert api.calls == [("trk-a", start)]
    assert "trk-a" in _anchors(coord)
    assert coord._device_poll_cooldown_until == {}
    assert coord.can_request_location("trk-a") is True


@pytest.mark.asyncio
async def test_duplicate_row_is_asked_once(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A device listed twice enters the due list once, at its first position."""
    coord, _clock, _api, start = _setup(
        monkeypatch,
        uptime_clock,
        devices=[_TRACKER_ROW, _OTHER_ROW],
        own={"trk-a": 300, "trk-b": 300},
    )
    rows = [_TRACKER_ROW, _OTHER_ROW, dict(_TRACKER_ROW)]

    due = coord._order_due_poll_devices(rows, start)

    assert [dev["id"] for dev in due] == ["trk-a", "trk-b"]
    assert due[0] is _TRACKER_ROW


@pytest.mark.asyncio
async def test_phone_row_polled_at_own_interval_300(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(n) A phone row with its own 300 s: two POST stamps 300 s apart."""
    coord, clock, api, start = _setup(
        monkeypatch,
        uptime_clock,
        _PostFirstAPI,
        devices=[_PHONE_ROW],
        own={_PHONE_ID: 300},
    )

    await _refresh_at(coord, clock, start)
    first = coord._locate_requested_mono[_PHONE_ID]
    # Not asked a moment before its due time ...
    await _refresh_at(coord, clock, first + 300.0 - 0.5)
    assert coord._locate_requested_mono[_PHONE_ID] == first
    # ... and asked at it.
    await _refresh_at(coord, clock, first + 300.0)
    second = coord._locate_requested_mono[_PHONE_ID]

    assert len(api.calls) == 2
    assert abs((second - first) - 300.0) <= _TOLERANCE_S


@pytest.mark.asyncio
async def test_refused_phone_send_writes_no_stamp(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(o) A phone request refused before its POST leaves no POST stamp."""
    coord, clock, api, start = _setup(
        monkeypatch,
        uptime_clock,
        _RefusingAPI,
        devices=[_PHONE_ROW],
        own={_PHONE_ID: 300},
    )

    await _refresh_at(coord, clock, start)

    assert api.calls == [(_PHONE_ID, start)]
    assert _PHONE_ID not in coord._locate_requested_mono


@pytest.mark.asyncio
async def test_refused_phone_send_advances_due_time(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(o2) The refused attempt at t still moves the schedule: eligible at t + x."""
    schedule = _schedule()
    coord, clock, api, start = _setup(
        monkeypatch,
        uptime_clock,
        _RefusingAPI,
        devices=[_PHONE_ROW],
        own={_PHONE_ID: 300},
    )
    # An anchor exists already, so the schedule is moved, not created.
    old = start - 1000.0
    coord._poll_anchor_mono[_PHONE_ID] = old
    coord._poll_last_sent_mono[_PHONE_ID] = old

    await _refresh_at(coord, clock, start)

    assert api.calls == [(_PHONE_ID, start)]
    eligible = schedule.eligible_at(
        _anchors(coord).get(_PHONE_ID),
        float(coord.effective_tracker_poll_interval(_PHONE_ID)),
        _last_sent(coord).get(_PHONE_ID),
        floor=float(coord.min_poll_interval),
        blocked_until=None,
        offset=0.0,
    )
    assert math.isfinite(eligible)
    assert abs(eligible - (start + 300.0)) <= _TOLERANCE_S


def _is_observer_call(node: ast.AST) -> bool:
    if not isinstance(node, ast.Call):
        return False
    func = node.func
    name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
    return name == "observe_request_dispatch"


def test_one_post_stamp_source() -> None:
    """(p) The POST stamp has one writer: one call of the dispatch observer."""
    calls: list[str] = []
    for path in sorted(_PACKAGE.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        rel = path.relative_to(_PACKAGE).as_posix()
        calls.extend(
            f"{rel}:{node.lineno}" for node in ast.walk(tree) if _is_observer_call(node)
        )
    assert len(calls) == 1, calls
