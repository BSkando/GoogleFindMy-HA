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
import inspect
import math
from pathlib import Path
from types import MappingProxyType, ModuleType, SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock

import pytest
from homeassistant.helpers.update_coordinator import DataUpdateCoordinator
from pytest_homeassistant_custom_component.common import MockConfigEntry

import custom_components.googlefindmy as integration
from custom_components.googlefindmy import const, diagnostics
from custom_components.googlefindmy.const import DOMAIN, PHONE_ID_PREFIX
from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from custom_components.googlefindmy.coordinator import main as main_module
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
    _drain,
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


class _RejectingAPI(_CadenceAPI):
    """Every request reaches Google and is refused with HTTP 401."""

    async def async_get_device_location(self, dev_id: str, _dev_name: str) -> Any:
        await super().async_get_device_location(dev_id, _dev_name)
        raise nova_request_module.NovaAuthError(401, "expired")


def _staggered_rejections(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, count: int
) -> tuple[GoogleFindMyCoordinator, _FakeClock, Any, float, list[float]]:
    """``count`` trackers at 300 s, due 100 s apart, every request refused."""
    rows = [{"id": f"trk-{i}", "name": f"Tag {i}"} for i in range(count)]
    coord, clock, api, start = _setup(
        monkeypatch,
        uptime_clock,
        _RejectingAPI,
        devices=rows,
        own={row["id"]: 300 for row in rows},
        interval=300,
    )
    for i, row in enumerate(rows):
        coord._poll_anchor_mono[row["id"]] = start - 300.0 + 100.0 * i
        coord._poll_last_sent_mono[row["id"]] = start - 300.0 + 100.0 * i
    coord._request_poll_reauth = lambda _exc: None
    escalated: list[float] = []
    set_auth_state = coord._set_auth_state

    def _record(**kwargs: Any) -> None:
        if kwargs.get("failed"):
            escalated.append(clock.mono - start)
        set_auth_state(**kwargs)

    coord._set_auth_state = _record
    return coord, clock, api, start, escalated


@pytest.mark.asyncio
async def test_staggered_rejections_escalate_after_three_rounds(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(n) Three trackers refused one after the other are one round, not three.

    Each wake-up asks only the tracker due then, so every refusal is a cycle
    of its own. The streak still counts rounds: the login escalates at the
    third request of the first tracker (600 s), as it did when one cycle asked
    all three, and not after the third refusal of any tracker (200 s).
    """
    coord, clock, api, start, escalated = _staggered_rejections(
        monkeypatch, uptime_clock, 3
    )

    await _run_ticks(coord, clock, _grid(start, start + 550.0))
    assert [dev for dev, _ in api.calls] == ["trk-0", "trk-1", "trk-2"] * 2
    assert coord._consecutive_transient_auth_failures == 2
    assert escalated == []

    await _run_ticks(coord, clock, _grid(start + 560.0, start + 700.0))
    assert len(escalated) == 1
    assert 600.0 <= escalated[0] < 700.0
    assert coord._consecutive_transient_auth_failures == 3


class _OneRejectingAPI(_CadenceAPI):
    """``trk-0`` is refused with HTTP 401; every other tracker answers empty."""

    async def async_get_device_location(self, dev_id: str, _dev_name: str) -> Any:
        answer = await super().async_get_device_location(dev_id, _dev_name)
        if dev_id == "trk-0":
            raise nova_request_module.NovaAuthError(401, "expired")
        return answer


@pytest.mark.asyncio
async def test_empty_answer_of_a_sibling_does_not_break_the_streak(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A sibling's empty answer in its own cycle leaves the streak standing.

    ``trk-0`` is refused, ``trk-1`` answers empty 100 s later in a cycle of
    its own. When one cycle asked both, the empty answer stood next to the
    refusal and did not break the streak; it does not break it here either,
    so the login escalates at the third request of ``trk-0`` (600 s).
    """
    rows = [{"id": "trk-0", "name": "Tag 0"}, {"id": "trk-1", "name": "Tag 1"}]
    coord, clock, api, start = _setup(
        monkeypatch,
        uptime_clock,
        _OneRejectingAPI,
        devices=rows,
        own={"trk-0": 300, "trk-1": 300},
        interval=300,
    )
    for i, row in enumerate(rows):
        coord._poll_anchor_mono[row["id"]] = start - 300.0 + 100.0 * i
        coord._poll_last_sent_mono[row["id"]] = start - 300.0 + 100.0 * i
    coord._request_poll_reauth = lambda _exc: None
    escalated: list[float] = []
    set_auth_state = coord._set_auth_state

    def _record(**kwargs: Any) -> None:
        if kwargs.get("failed"):
            escalated.append(clock.mono - start)
        set_auth_state(**kwargs)

    coord._set_auth_state = _record

    await _run_ticks(coord, clock, _grid(start, start + 550.0))
    assert [dev for dev, _ in api.calls] == ["trk-0", "trk-1"] * 2
    assert coord._consecutive_transient_auth_failures == 2
    assert escalated == []

    await _run_ticks(coord, clock, _grid(start + 560.0, start + 700.0))
    assert len(escalated) == 1
    assert 600.0 <= escalated[0] < 700.0


@pytest.mark.asyncio
async def test_a_switched_off_tracker_leaves_the_auth_round(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A refused tracker turned off no longer holds the streak.

    ``trk-0`` is refused once, then turned off; ``trk-1`` keeps answering
    empty. The refused tracker cannot end its round any more, so the empty
    answers clear the streak, as they did when one cycle asked both.
    """
    rows = [{"id": "trk-0", "name": "Tag 0"}, {"id": "trk-1", "name": "Tag 1"}]
    coord, clock, api, start = _setup(
        monkeypatch,
        uptime_clock,
        _OneRejectingAPI,
        devices=rows,
        own={"trk-0": 300, "trk-1": 300},
        interval=300,
    )
    for i, row in enumerate(rows):
        coord._poll_anchor_mono[row["id"]] = start - 300.0 + 100.0 * i
        coord._poll_last_sent_mono[row["id"]] = start - 300.0 + 100.0 * i
    coord._request_poll_reauth = lambda _exc: None

    await _run_ticks(coord, clock, _grid(start, start + 50.0))
    assert [dev for dev, _ in api.calls] == ["trk-0"]
    assert coord._consecutive_transient_auth_failures == 1

    coord.config_entry.options[_OPT_ENABLED] = ["trk-1"]
    await _run_ticks(coord, clock, _grid(start + 60.0, start + 550.0))

    assert "trk-0" not in [dev for dev, _ in api.calls[1:]]
    assert "trk-1" in [dev for dev, _ in api.calls]
    assert coord._consecutive_transient_auth_failures == 0
    assert coord._last_transient_auth_error is None


@pytest.mark.asyncio
async def test_one_tracker_still_counts_each_cycle(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(o) With one tracker a round is a cycle: refusals 1, 2, 3 escalate."""
    coord, clock, api, start, escalated = _staggered_rejections(
        monkeypatch, uptime_clock, 1
    )

    await _run_ticks(coord, clock, _grid(start, start + 700.0))

    assert [dev for dev, _ in api.calls] == ["trk-0"] * 3
    assert len(escalated) == 1
    assert 600.0 <= escalated[0] < 700.0


@pytest.mark.asyncio
async def test_manual_locate_stays_allowed(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """(m) The schedule writes no poll cooldown; the floor alone blocks.

    Right after the cycle's POST the manual locate is blocked by the floor
    (300 s after that POST), not by a cooldown, and free again when it ends.
    """
    coord, clock, api, start = _setup(
        monkeypatch, uptime_clock, devices=[_TRACKER_ROW], own={"trk-a": 3600}
    )

    await _refresh_at(coord, clock, start)

    assert api.calls == [("trk-a", start)]
    assert "trk-a" in _anchors(coord)
    assert coord._device_poll_cooldown_until == {}
    assert coord.can_request_location("trk-a") is False
    clock.advance_to(coord._locate_requested_mono["trk-a"] + 300.0)
    assert coord.can_request_location("trk-a") is True


@pytest.mark.asyncio
async def test_force_poll_due_keeps_the_phone_interval_and_the_cycle_gap(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """``force_poll_due`` right after a cycle keeps two limits.

    ``trk-b`` is turned on only after the first cycle, so neither an anchor
    nor a floor holds it back: it is asked ``device_poll_delay`` after the end
    of that cycle, not at once. The phone row without a canonical ID is not
    asked again before its class interval of 900 s.
    """
    coord, clock, api, start = _setup(
        monkeypatch,
        uptime_clock,
        _PostFirstAPI,
        devices=[_TRACKER_ROW, _OTHER_ROW, _PHONE_ROW],
        own={"trk-a": 3600, "trk-b": 3600},
        enabled=["trk-a", _PHONE_ID],
    )

    await _refresh_at(coord, clock, start)
    assert [dev for dev, _ in api.calls] == ["trk-a", _PHONE_ID]
    cycle_end = coord._last_poll_mono
    phone_first = coord._locate_requested_mono[_PHONE_ID]

    coord.config_entry.options[_OPT_ENABLED] = ["trk-a", "trk-b", _PHONE_ID]
    coord.force_poll_due()
    await _run_ticks(coord, clock, _grid(cycle_end, start + 700.0))

    other_times = [t for dev, t in api.calls if dev == "trk-b"]
    assert other_times
    assert other_times[0] >= cycle_end + coord.device_poll_delay - _TOLERANCE_S
    phone_times = [t for dev, t in api.calls if dev == _PHONE_ID]
    assert phone_times == [phone_first]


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


# --- Stored anchor and restart ---

# Spelled out: the stored record is a contract with existing installations.
_ANCHOR_KEY = "poll_anchor_at"
# Above the early uptime (100 s): a reading of 0.0 for a missing last attempt
# would then hold the first request after a fresh boot back.
_FLOOR_S = 300
_EPS_S = 0.001
_A = _TRACKER_ROW["id"]
_B = _OTHER_ROW["id"]
_ROWS = [_TRACKER_ROW, _OTHER_ROW]


class _AnchorCache:
    """Entry cache that keeps what is written and returns what is stored."""

    def __init__(self, stored: Any = None) -> None:
        self.values: dict[str, Any] = {}
        if stored is not None:
            self.values[_ANCHOR_KEY] = stored
        self.writes: list[tuple[str, Any]] = []

    async def async_get_cached_value(self, key: str) -> Any:
        return self.values.get(key)

    async def async_set_cached_value(self, key: str, value: Any) -> None:
        self.writes.append((key, value))
        self.values[key] = value


def _restart_setup(
    monkeypatch: pytest.MonkeyPatch,
    uptime_clock: UptimeClock,
    stored: Any = None,
    *,
    location: bool = False,
) -> tuple[GoogleFindMyCoordinator, _FakeClock, _AnchorCache, float]:
    """Two trackers at 300 s on a fake clock; ``location`` stores a location."""
    coord, clock, _api, start = _setup(
        monkeypatch, uptime_clock, devices=_ROWS, own={_A: 300, _B: 300}
    )
    coord.min_poll_interval = _FLOOR_S
    cache = _AnchorCache(stored)
    coord._cache = cache
    if location:
        for row in _ROWS:
            coord._device_location_data[row["id"]] = {"last_seen": clock.wall - 60.0}
    return coord, clock, cache, start


async def _first_refresh(
    coord: GoogleFindMyCoordinator, monkeypatch: pytest.MonkeyPatch
) -> dict[str, float]:
    """Run the first refresh and return the anchors the core refresh saw."""
    seen: dict[str, float] = {}

    async def core_first_refresh(_self: Any) -> None:
        seen.update(_anchors(coord))

    monkeypatch.setattr(
        DataUpdateCoordinator, "async_config_entry_first_refresh", core_first_refresh
    )
    await coord.async_config_entry_first_refresh()
    return seen


def _due_ids(coord: GoogleFindMyCoordinator, at: float) -> list[str]:
    """Trackers the selection would ask at ``at``, without asking them."""
    return [row["id"] for row in coord._order_due_poll_devices(list(_ROWS), at)]


def _ask_due(coord: GoogleFindMyCoordinator, clock: _FakeClock, at: float) -> list[str]:
    """Ask the trackers that are due at ``at`` and move their schedules.

    The selection, not the 60 s tick, decides here: until the wake-up time
    replaces the account gate of the tick, a full refresh in the early run
    would not start a cycle at all.
    """
    clock.advance_to(at)
    due = _due_ids(coord, clock.mono)
    for dev_id in due:
        coord._advance_poll_schedule(dev_id, None)
    return due


def _forget_schedule(coord: GoogleFindMyCoordinator) -> None:
    """What a restart loses: the schedule in memory and the cycle baseline."""
    _anchors(coord).clear()
    _last_sent(coord).clear()
    coord._last_poll_mono = 0.0


@pytest.mark.asyncio
async def test_restart_polls_only_due_trackers(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """Stored anchors decide which tracker the restart asks first."""
    coord, clock, cache, start = _restart_setup(monkeypatch, uptime_clock)
    wall = clock.wall
    # Due 30 s after the start, and due 10 s before it.
    cache.values[_ANCHOR_KEY] = {_A: wall - 300 + 30, _B: wall - 300 - 10}

    seen = await _first_refresh(coord, monkeypatch)

    assert seen.get(_A) == pytest.approx(start - 270, abs=_EPS_S)
    assert seen.get(_B) == pytest.approx(start - 310, abs=_EPS_S)
    assert _ask_due(coord, clock, start) == [_B]
    assert _due_ids(coord, start + 30 - _EPS_S) == []
    assert _ask_due(coord, clock, start + 30) == [_A]


@pytest.mark.parametrize("jump_s", [3600.0, -3600.0], ids=["forward", "backward"])
@pytest.mark.asyncio
async def test_restart_after_a_wall_clock_jump(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, jump_s: float
) -> None:
    """The wall clock jumps between saving and loading the anchors."""
    coord, clock, cache, start = _restart_setup(monkeypatch, uptime_clock)
    assert _ask_due(coord, clock, start) == [_A, _B]
    coord._persist_poll_anchors()
    await asyncio.gather(*coord.hass.background)
    assert cache.values.get(_ANCHOR_KEY) == {
        _A: pytest.approx(clock.wall, abs=_EPS_S),
        _B: pytest.approx(clock.wall, abs=_EPS_S),
    }

    clock.advance(100.0)
    clock.wall += jump_s
    _forget_schedule(coord)
    await _first_refresh(coord, monkeypatch)
    now = clock.mono

    if jump_s > 0:
        # The anchors look 3700 s old: asked once at once, then 300 s again.
        assert _anchors(coord).get(_A) == pytest.approx(now - 100 - jump_s, abs=_EPS_S)
        assert _ask_due(coord, clock, now) == [_A, _B]
    else:
        # Stored anchors ahead of the wall clock count as now.
        assert _anchors(coord).get(_A) == pytest.approx(now, abs=_EPS_S)
        assert _due_ids(coord, now) == []
    assert _due_ids(coord, now + 300 - _EPS_S) == []
    assert _ask_due(coord, clock, now + 300) == [_A, _B]


@pytest.mark.parametrize(
    "stored",
    [
        None,
        "broken",
        [1.0, 2.0],
        {_A: "soon", _B: float("nan")},
        {_A: True, _B: float("inf")},
        {1: 5.0},
    ],
    ids=["missing", "text", "list", "text-and-nan", "bool-and-inf", "bad-key"],
)
@pytest.mark.asyncio
async def test_restart_with_empty_or_broken_store_polls_all_at_once(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, stored: Any
) -> None:
    """No usable stored anchor: every tracker is due at once, location or not."""
    coord, clock, _cache, start = _restart_setup(
        monkeypatch, uptime_clock, stored, location=True
    )

    await _first_refresh(coord, monkeypatch)

    assert _anchors(coord) == {}
    assert _ask_due(coord, clock, start) == [_A, _B]


@pytest.mark.asyncio
async def test_restart_without_anchor_with_stored_location_polls_at_once(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """First start after the update: no anchor yet, but stored locations.

    The cycle baseline starts at 0.0. Before per-tracker schedules, a stored
    location kept the cold-start path from firing, so after a fresh boot the
    first request waited for the baseline plus the interval.
    """
    coord, clock, _cache, start = _restart_setup(
        monkeypatch, uptime_clock, location=True
    )
    assert coord._last_poll_mono == 0.0

    await _first_refresh(coord, monkeypatch)

    assert _ask_due(coord, clock, start) == [_A, _B]
    assert _due_ids(coord, start + 300 - _EPS_S) == []
    assert _ask_due(coord, clock, start + 300) == [_A, _B]


@pytest.mark.asyncio
async def test_restart_after_two_hours_asks_each_tracker_once(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """An old anchor is kept: one request, then the interval, nothing caught up."""
    coord, clock, cache, start = _restart_setup(
        monkeypatch, uptime_clock, location=True
    )
    cache.values[_ANCHOR_KEY] = {_A: clock.wall - 7200, _B: clock.wall - 7200}

    seen = await _first_refresh(coord, monkeypatch)

    assert seen.get(_A) == pytest.approx(start - 7200, abs=_EPS_S)
    if uptime_clock.run == "early_uptime":
        # Negative after a fresh boot, and valid: not clamped to 0.
        assert (seen.get(_A) or 0.0) < 0
    assert _ask_due(coord, clock, start) == [_A, _B]
    assert _due_ids(coord, start + 300 - _EPS_S) == []
    assert _ask_due(coord, clock, start + 300) == [_A, _B]


@pytest.mark.asyncio
async def test_cycle_end_stores_the_anchors_as_wall_clock(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """The cycle end writes each anchor once, as a wall-clock epoch."""
    coord, clock, _api, start = _setup(
        monkeypatch, uptime_clock, devices=[_TRACKER_ROW], own={_A: 300}
    )
    cache = _AnchorCache()
    coord._cache = cache

    await _refresh_at(coord, clock, start)
    await asyncio.gather(*coord.hass.background)

    writes = [value for key, value in cache.writes if key == _ANCHOR_KEY]
    anchor = _anchors(coord)[_A]
    assert writes == [
        {_A: pytest.approx(clock.wall - (clock.mono - anchor), abs=_EPS_S)}
    ]


@pytest.mark.asyncio
async def test_failed_anchor_write_is_swallowed(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A cache that fails to write or to read never breaks the cycle or setup."""
    coord, clock, cache, start = _restart_setup(monkeypatch, uptime_clock)

    async def fail(*_args: Any) -> Any:
        raise OSError("cache unavailable")

    cache.async_set_cached_value = fail  # type: ignore[method-assign]
    cache.async_get_cached_value = fail  # type: ignore[method-assign]
    _ask_due(coord, clock, start)
    coord._persist_poll_anchors()
    await asyncio.gather(*coord.hass.background)
    _forget_schedule(coord)
    await _first_refresh(coord, monkeypatch)
    assert _anchors(coord) == {}

    coord.hass = None
    coord._persist_poll_anchors()
    coord._cache = None
    await coord._async_save_poll_anchors({_A: 1.0})


@pytest.mark.asyncio
async def test_anchor_save_falls_back_to_a_scheduler_without_name(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A scheduler that takes only the coroutine still gets the write."""
    coord, clock, cache, start = _restart_setup(monkeypatch, uptime_clock)
    _ask_due(coord, clock, start)
    scheduled: list[asyncio.Task[Any]] = []

    def create_task(coro: Any) -> asyncio.Task[Any]:
        task = asyncio.ensure_future(coro)
        scheduled.append(task)
        return task

    coord.hass = SimpleNamespace(async_create_task=create_task)
    coord._persist_poll_anchors()
    await asyncio.gather(*scheduled)

    assert len(scheduled) == 1
    assert [key for key, _value in cache.writes] == [_ANCHOR_KEY]


@pytest.mark.asyncio
async def test_anchor_save_closes_the_coroutine_when_no_scheduler_takes_it(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A scheduler that refuses both calls leaves no un-awaited coroutine."""
    coord, clock, cache, start = _restart_setup(monkeypatch, uptime_clock)
    _ask_due(coord, clock, start)
    offered: list[Any] = []

    def create_task(coro: Any, **_kwargs: Any) -> None:
        offered.append(coro)
        raise TypeError("scheduler refuses")

    coord.hass = SimpleNamespace(async_create_task=create_task)
    coord._persist_poll_anchors()

    assert len(offered) == 2
    assert offered[0] is offered[1]
    assert inspect.getcoroutinestate(offered[0]) == inspect.CORO_CLOSED
    assert cache.writes == []


@pytest.mark.asyncio
async def test_restore_creates_the_anchor_map_when_missing(
    uptime_clock: UptimeClock,
) -> None:
    """A coordinator built without its constructor still gets its anchors."""
    coord: Any = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    wall = 1_780_000_000.0
    cache = _AnchorCache({_A: wall - 100.0})
    coord._cache = cache
    stamp = uptime_clock.monotonic()

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(main_module.time, "time", lambda: wall, raising=False)
        await coord._async_restore_poll_anchors()

    anchor = coord._poll_anchor_mono.get(_A)
    assert anchor is not None
    assert stamp - 100.0 - _EPS_S <= anchor <= uptime_clock.monotonic() - 100.0


# ---------------------------------------------------------------------------
# Push, the cycle's own answer and the manual locate
# ---------------------------------------------------------------------------

# A plausible fix; ``last_seen`` is added per request.
_FIX: dict[str, Any] = {"latitude": 49.89, "longitude": 10.89, "accuracy": 20.0}


class _PostFirstFixAPI(_CadenceAPI):
    """A request that POSTs as it starts, takes ``duration`` and returns a fix."""

    duration = _REQUEST_DURATION_S

    async def async_get_device_location(self, dev_id: str, _dev_name: str) -> Any:
        self.calls.append((dev_id, self._clock.mono))
        nova_request_module._notify_request_dispatch()
        self._clock.advance(self.duration)
        return {**_FIX, "last_seen": self._clock.wall}


def _record_reanchors(
    monkeypatch: pytest.MonkeyPatch, coord: GoogleFindMyCoordinator
) -> list[tuple[str, float]]:
    """Log every anchor a location report sets, and still set it."""
    calls: list[tuple[str, float]] = []
    original = coord._reanchor_poll_schedule

    def record(dev_id: str, at: float) -> None:
        calls.append((dev_id, at))
        original(dev_id, at)

    monkeypatch.setattr(coord, "_reanchor_poll_schedule", record)
    return calls


@pytest.mark.asyncio
async def test_push_shifts_only_reported_tracker(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A location push moves the reported tracker's due time to push + x.

    Every other tracker keeps its due time, and the account baseline stays.
    """
    coord, clock, _api, start = _setup(
        monkeypatch, uptime_clock, devices=_ROWS, own={_A: 300, _B: 300}
    )
    await _refresh_at(coord, clock, start)
    before = dict(_anchors(coord))
    baseline = coord._last_poll_mono
    assert set(before) == {_A, _B}

    clock.advance_to(start + 100.0)
    coord.push_updated([_A])

    assert _anchors(coord)[_A] == pytest.approx(start + 100.0, abs=_TOLERANCE_S)
    assert _anchors(coord)[_B] == before[_B]
    assert coord._last_poll_mono == baseline
    # Due times: the reported tracker one interval after the push, the other
    # one interval after its own attempt.
    assert _due_ids(coord, before[_B] + 300.0 - _EPS_S) == []
    assert _due_ids(coord, before[_B] + 300.0) == [_B]
    assert _due_ids(coord, start + 400.0 - _EPS_S) == [_B]
    assert _due_ids(coord, start + 400.0) == [_B, _A]


@pytest.mark.asyncio
async def test_push_without_device_ids_moves_no_anchor(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A push that names no tracker anchors none and stores nothing."""
    coord, clock, _api, start = _setup(
        monkeypatch, uptime_clock, devices=_ROWS, own={_A: 300, _B: 300}
    )
    await _refresh_at(coord, clock, start)
    before = dict(_anchors(coord))
    cache = _AnchorCache()
    coord._cache = cache

    clock.advance_to(start + 100.0)
    coord.push_updated(reset_baseline=True)
    await asyncio.gather(*coord.hass.background)

    assert _anchors(coord) == before
    assert [key for key, _value in cache.writes if key == _ANCHOR_KEY] == []


@pytest.mark.asyncio
async def test_ack_keeps_tracker_anchor(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """An update without a location keeps the anchor and still marks presence."""
    coord, clock, _api, start = _setup(
        monkeypatch, uptime_clock, devices=_ROWS, own={_A: 300, _B: 300}
    )
    await _refresh_at(coord, clock, start)
    before = dict(_anchors(coord))

    clock.advance_to(start + 100.0)
    coord.push_updated([_A], reset_baseline=False)

    assert _anchors(coord) == before
    assert coord._present_last_seen[_A] == pytest.approx(clock.mono)


@pytest.mark.asyncio
async def test_push_stores_the_new_anchor(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A new anchor from a push is stored as a wall-clock epoch at once."""
    coord, clock, _api, start = _setup(
        monkeypatch, uptime_clock, devices=_ROWS, own={_A: 300, _B: 300}
    )
    await _refresh_at(coord, clock, start)
    cache = _AnchorCache()
    coord._cache = cache

    clock.advance_to(start + 100.0)
    coord.push_updated([_A])
    await asyncio.gather(*coord.hass.background)

    writes = [value for key, value in cache.writes if key == _ANCHOR_KEY]
    assert len(writes) == 1
    assert writes[0][_A] == pytest.approx(clock.wall, abs=_EPS_S)


@pytest.mark.asyncio
async def test_cycle_own_push_keeps_raster(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """The cycle's own answer anchors nothing; each gap stays x.

    Three trackers at x = 300 s; each request POSTs as it starts and answers
    with a fix r = 31 s later. The anchor is the POST stamp of the attempt,
    so every tracker is asked again exactly 300 s after its previous POST.
    The account gate is lowered to 1 s and each refresh runs at a due time,
    so the schedule alone decides who is asked; the 60 s tick and the
    account cycle are out of scope here.

    The answer comes before the attempt's own schedule step, which sets the
    anchor to the POST stamp again; an anchor the answer set would be
    overwritten before any gap could show it. So the test also asserts that
    the answer sets no anchor at all.

    The prediction stays on: the cycle's own answers do not enter the report
    history behind it, so it predicts nothing here and holds back no request.
    """
    rows = [_TRACKER_ROW, _OTHER_ROW, {"id": "trk-c", "name": "Tag C"}]
    coord, clock, api, start = _setup(
        monkeypatch,
        uptime_clock,
        _PostFirstFixAPI,
        devices=rows,
        own={"trk-a": 300, "trk-b": 300, "trk-c": 300},
    )
    api.duration = 31.0
    coord.location_poll_interval = 1
    coord.min_poll_interval = 1
    # No pause between trackers or cycles: the next tracker is due as the
    # previous answer arrives, and a pause after the end of a cycle would
    # shift it. The pause has its own tests (tracker guard).
    coord.device_poll_delay = 0
    reanchors = _record_reanchors(monkeypatch, coord)

    await _refresh_at(coord, clock, start)
    # One cycle asked all three: POSTs at 0, 31 and 62, one answer apart.
    posts = [0.0, 31.0, 62.0]
    assert [_offsets(api, row["id"], start) for row in rows] == [[t] for t in posts]
    for k in range(1, 6):
        for t in posts:
            # The next tracker is due as the previous answer arrives, so the
            # wake-ups may already have run its turn.
            await _refresh_at(coord, clock, max(clock.mono, start + 300.0 * k + t))

    assert reanchors == []
    for row in rows:
        times = _offsets(api, row["id"], start)
        assert len(times) == 6, (row["id"], times)
        assert _gaps(times) == [pytest.approx(300.0, abs=_TOLERANCE_S)] * 5
        assert _anchors(coord)[row["id"]] == pytest.approx(
            start + times[-1], abs=_TOLERANCE_S
        )


@pytest.mark.asyncio
async def test_manual_locate_anchors_only_its_tracker_on_its_post_stamp(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A manual locate anchors its own tracker on the POST stamp, not its end.

    The request POSTs as it starts and answers 2.5 s later, so the POST stamp
    and the end differ. A second anchoring by the update that publishes the
    answer would move the anchor to the end. The other tracker, the account
    baseline and the stored anchors of the other tracker stay.
    """
    coord, clock, api, start = _setup(
        monkeypatch,
        uptime_clock,
        _PostFirstFixAPI,
        devices=_ROWS,
        own={_A: 300, _B: 300},
        interval=600,
    )
    await _refresh_at(coord, clock, start)
    before = dict(_anchors(coord))
    baseline = coord._last_poll_mono
    cache = _AnchorCache()
    coord._cache = cache
    reanchors = _record_reanchors(monkeypatch, coord)

    clock.advance_to(start + 300.0)
    result = await coord.async_locate_device(_A)
    await _drain(coord)

    post = coord._locate_requested_mono[_A]
    assert result
    assert post == pytest.approx(start + 300.0)
    assert clock.mono == pytest.approx(start + 300.0 + _REQUEST_DURATION_S)
    assert reanchors == [(_A, post)]
    assert _anchors(coord)[_A] == post
    assert _anchors(coord)[_B] == before[_B]
    assert coord._last_poll_mono == baseline
    writes = [value for key, value in cache.writes if key == _ANCHOR_KEY]
    assert len(writes) == 1
    assert writes[0][_A] == pytest.approx(clock.wall - (clock.mono - post), abs=_EPS_S)


@pytest.mark.asyncio
async def test_manual_locate_due_again_one_tracker_interval_after_its_post(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """x = 300 under an account at 600: due 300 s after the manual POST.

    The anchor and the floor carry the distance; no owner cooldown enters
    the schedule. The selection decides here: until the wake-up time per
    account, the request itself waits for the next account cycle.
    """
    coord, clock, _api, start = _setup(
        monkeypatch,
        uptime_clock,
        _PostFirstFixAPI,
        devices=[_TRACKER_ROW],
        own={_A: 300},
        interval=600,
    )
    await _refresh_at(coord, clock, start)

    clock.advance_to(start + 300.0)
    assert await coord.async_locate_device(_A)
    await _drain(coord)
    post = coord._locate_requested_mono[_A]

    rows = [_TRACKER_ROW]
    clock.advance_to(post + 300.0 - _EPS_S)
    assert coord._order_due_poll_devices(rows, clock.mono) == []
    clock.advance_to(post + 300.0)
    assert coord._order_due_poll_devices(rows, clock.mono) == rows


@pytest.mark.parametrize("account", [360, 86400])
@pytest.mark.asyncio
async def test_presence_ttl_ignores_tracker_interval(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock, account: int
) -> None:
    """Presence follows the device list (300 s), not any poll interval."""
    coord, clock, _api, start = _setup(
        monkeypatch,
        uptime_clock,
        devices=[_TRACKER_ROW],
        own={_A: 86400},
        interval=account,
    )

    await _refresh_at(coord, clock, start)

    assert coord._presence_ttl_s == 600


@pytest.mark.asyncio
async def test_force_poll_due_makes_every_tracker_due(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """``force_poll_due`` drops every anchor; the floor (300 s) still holds."""
    coord, clock, _api, start = _setup(
        monkeypatch, uptime_clock, devices=_ROWS, own={_A: 3600, _B: 3600}
    )
    await _refresh_at(coord, clock, start)
    later = start + 120.0
    assert _due_ids(coord, later) == []

    coord.force_poll_due()

    assert _anchors(coord) == {}
    assert _due_ids(coord, later) == []
    floor_end = max(_last_sent(coord).values()) + coord.tracker_request_floor_s()
    assert _due_ids(coord, floor_end) == [_A, _B]


@pytest.mark.asyncio
async def test_purge_device_drops_its_schedule(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A purged device leaves no anchor and no attempt time behind."""
    coord, clock, _api, start = _setup(
        monkeypatch, uptime_clock, devices=_ROWS, own={_A: 300, _B: 300}
    )
    await _refresh_at(coord, clock, start)
    assert {_A, _B} <= set(_anchors(coord))

    coord.purge_device(_A)

    assert _A not in _anchors(coord)
    assert _A not in _last_sent(coord)
    assert _B in _anchors(coord)
    assert _B in _last_sent(coord)


@pytest.mark.asyncio
async def test_push_skips_an_ignored_tracker(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """An ignored tracker is not polled, so a push gives it no anchor."""
    coord, clock, _api, start = _setup(
        monkeypatch, uptime_clock, devices=_ROWS, own={_A: 300, _B: 300}
    )
    await _refresh_at(coord, clock, start)
    before = dict(_anchors(coord))
    monkeypatch.setattr(coord, "_get_ignored_set", lambda: {_A})

    clock.advance_to(start + 100.0)
    coord.push_updated([_A, _B])

    assert _anchors(coord)[_A] == before[_A]
    assert _anchors(coord)[_B] == pytest.approx(start + 100.0, abs=_TOLERANCE_S)


class _SpamFilter:
    """A Google Home filter that drops every semantic detection."""

    def should_filter_detection(
        self, _device_id: str, _semantic_name: str
    ) -> tuple[bool, None]:
        return True, None


class _PostFirstSemanticAPI(_PostFirstFixAPI):
    """Like ``_PostFirstFixAPI``, but the fix carries a semantic name."""

    async def async_get_device_location(self, dev_id: str, _dev_name: str) -> Any:
        fix = await super().async_get_device_location(dev_id, _dev_name)
        return {**fix, "semantic_name": "Living room speaker"}


@pytest.mark.asyncio
async def test_filtered_manual_locate_still_anchors_on_its_post_stamp(
    monkeypatch: pytest.MonkeyPatch, uptime_clock: UptimeClock
) -> None:
    """A locate the spam filter drops was still answered, so it anchors."""
    coord, clock, _api, start = _setup(
        monkeypatch,
        uptime_clock,
        _PostFirstSemanticAPI,
        devices=_ROWS,
        own={_A: 300, _B: 300},
        interval=600,
    )
    await _refresh_at(coord, clock, start)
    before = dict(_anchors(coord))
    monkeypatch.setattr(coord, "_get_google_home_filter", _SpamFilter)
    reanchors = _record_reanchors(monkeypatch, coord)

    clock.advance_to(start + 300.0)
    result = await coord.async_locate_device(_A)
    await _drain(coord)

    post = coord._locate_requested_mono[_A]
    assert result == {}
    assert reanchors == [(_A, post)]
    assert _anchors(coord)[_A] == post
    assert _anchors(coord)[_B] == before[_B]
