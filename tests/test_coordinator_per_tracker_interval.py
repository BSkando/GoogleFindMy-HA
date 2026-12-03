# tests/test_coordinator_per_tracker_interval.py
"""Per-device poll interval: the cascade, its stored form and its writer.

The interval of one device comes from its own stored value, else from the
account interval, else from ``DEFAULT_LOCATION_POLL_INTERVAL``. Own values live
in the option ``tracker_poll_intervals`` (canonical id -> seconds), are read live
and clamped to the allowed range instead of being dropped. The writer replaces
the stored mapping (copy-on-write), because the core compares old and new
options with ``!=`` and would not store an in-place change.
"""

from __future__ import annotations

import asyncio
import math
from types import MappingProxyType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

import custom_components.googlefindmy as integration
from custom_components.googlefindmy import const, diagnostics
from custom_components.googlefindmy.const import DOMAIN
from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from tests.helpers.config_entries_stub import make_config_entry
from tests.test_coordinator_automatic_polling import (
    _Cache,
    _DispatchingAPI,
    _Hass,
)
from tests.test_diagnostics_p1_per_device import (
    _make_entry_and_hass,
    _patch_registries,
    _PerDeviceCoordinator,
    _run,
)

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
    """V-16, V-17 and the floor of the plan, as numbers, not as names."""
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
        # A finite int is clamped, not dropped (RV-13).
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
