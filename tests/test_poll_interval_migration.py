# tests/test_poll_interval_migration.py
"""One-time conversion of the stored account interval at setup.

Before the marker ``poll_interval_exact`` existed, a stored account interval
``x`` produced cycles every ``60 * (x // 60 + 1)`` seconds. The setup converts
the stored value once to that spacing and sets the marker in the same write,
so the update does not raise the load; with the marker it does nothing.
"""

from __future__ import annotations

import logging
import math
from typing import Any

import pytest
from pytest_homeassistant_custom_component.common import MockConfigEntry

import custom_components.googlefindmy as integration
from custom_components.googlefindmy.const import DOMAIN
from tests.test_options_flow_poll_minutes import create_entry_options

# Spelled out on purpose: the stored keys are a contract with installations.
_OPT_ACCOUNT = "location_poll_interval"
_OPT_MARKER = "poll_interval_exact"
_OPT_INTERVALS = "tracker_poll_intervals"


def _entry(
    hass: Any, *, options: dict[str, Any], data: dict[str, Any] | None = None
) -> MockConfigEntry:
    entry = MockConfigEntry(domain=DOMAIN, options=options, data=data or {})
    entry.add_to_hass(hass)
    return entry


def _count_updates(hass: Any, monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    results: list[bool] = []
    original = hass.config_entries.async_update_entry

    def _spy(*args: Any, **kwargs: Any) -> bool:
        result = original(*args, **kwargs)
        results.append(result)
        return result

    monkeypatch.setattr(hass.config_entries, "async_update_entry", _spy)
    return results


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stored", "expected"),
    [
        (60, 300),
        (120, 300),
        (241, 300),
        (300, 360),
        # A finite float is read like the integer it truncates to.
        (300.0, 360),
        (3600, 3660),
        (86400, 86400),
    ],
)
async def test_stored_value_becomes_the_spacing_it_produced(
    hass: Any, monkeypatch: pytest.MonkeyPatch, stored: int, expected: int
) -> None:
    entry = _entry(hass, options={_OPT_ACCOUNT: stored})
    updates = _count_updates(hass, monkeypatch)

    await integration._async_soft_migrate_poll_interval(hass, entry)

    assert entry.options[_OPT_ACCOUNT] == expected
    assert entry.options[_OPT_MARKER] is True
    assert updates == [True]


@pytest.mark.asyncio
async def test_value_only_in_data_is_found_and_written_to_options(
    hass: Any,
) -> None:
    entry = _entry(hass, options={}, data={_OPT_ACCOUNT: 600})

    await integration._async_soft_migrate_poll_interval(hass, entry)

    assert entry.options[_OPT_ACCOUNT] == 660
    assert entry.options[_OPT_MARKER] is True
    assert entry.data[_OPT_ACCOUNT] == 600


@pytest.mark.asyncio
async def test_options_win_over_data(hass: Any) -> None:
    entry = _entry(hass, options={_OPT_ACCOUNT: 900}, data={_OPT_ACCOUNT: 120})

    await integration._async_soft_migrate_poll_interval(hass, entry)

    assert entry.options[_OPT_ACCOUNT] == 960


@pytest.mark.asyncio
@pytest.mark.parametrize("stored", [None, "600", math.nan, math.inf, True])
async def test_missing_or_unusable_value_sets_only_the_marker(
    hass: Any, stored: Any
) -> None:
    options: dict[str, Any] = {} if stored is None else {_OPT_ACCOUNT: stored}
    entry = _entry(hass, options=options)

    await integration._async_soft_migrate_poll_interval(hass, entry)

    assert entry.options[_OPT_MARKER] is True
    if stored is None:
        assert _OPT_ACCOUNT not in entry.options
    else:
        # Left exactly as stored (identity also covers NaN, which != itself).
        assert entry.options[_OPT_ACCOUNT] is stored


@pytest.mark.asyncio
async def test_poll_interval_migration_is_idempotent(
    hass: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    entry = _entry(hass, options={_OPT_ACCOUNT: 300})
    await integration._async_soft_migrate_poll_interval(hass, entry)
    assert entry.options[_OPT_ACCOUNT] == 360
    updates = _count_updates(hass, monkeypatch)

    await integration._async_soft_migrate_poll_interval(hass, entry)

    assert updates == []
    assert entry.options[_OPT_ACCOUNT] == 360


@pytest.mark.asyncio
async def test_marker_set_by_the_flow_leaves_the_value_alone(
    hass: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    entry = _entry(hass, options={_OPT_ACCOUNT: 300, _OPT_MARKER: True})
    updates = _count_updates(hass, monkeypatch)

    await integration._async_soft_migrate_poll_interval(hass, entry)

    assert updates == []
    assert entry.options[_OPT_ACCOUNT] == 300


@pytest.mark.asyncio
async def test_other_options_survive_the_conversion(hass: Any) -> None:
    entry = _entry(
        hass, options={_OPT_ACCOUNT: 300, "device_poll_delay": 7, _OPT_INTERVALS: {}}
    )

    await integration._async_soft_migrate_poll_interval(hass, entry)

    assert entry.options["device_poll_delay"] == 7
    assert entry.options.get(_OPT_INTERVALS) == {}


@pytest.mark.asyncio
async def test_one_info_line_without_device_names(
    hass: Any, caplog: pytest.LogCaptureFixture
) -> None:
    entry = _entry(hass, options={_OPT_ACCOUNT: 300})
    caplog.set_level(logging.DEBUG, logger="custom_components.googlefindmy")

    await integration._async_soft_migrate_poll_interval(hass, entry)
    await integration._async_soft_migrate_poll_interval(hass, entry)

    lines = [
        r for r in caplog.records if r.getMessage().startswith("POLL_INTERVAL_MIGRATED")
    ]
    assert [(r.levelno, r.getMessage()) for r in lines] == [
        (logging.INFO, "POLL_INTERVAL_MIGRATED old=300 new=360 phones=0")
    ]


def test_setup_runs_the_conversion_before_building_the_coordinator() -> None:
    """Order in ``async_setup_entry``: the coordinator must read the new value."""
    import inspect

    source = inspect.getsource(integration.async_setup_entry)
    migrate = source.index("await _async_soft_migrate_poll_interval(hass, entry)")
    build = source.index("coordinator = GoogleFindMyCoordinator(")
    assert migrate < build


# ---------------------------------------------------------------------------
# Phones without a canonical ID keep their previous spacing
# ---------------------------------------------------------------------------

_OPT_ENABLED = "automatic_polling_enabled"
_OPT_DISABLED = "automatic_polling_disabled"
_PHONE = "aphone-0123456789abcdef"
_PHONE_OFF = "aphone-fedcba9876543210"
_TRACKER = "tracker-canonical-1"


async def _migrated_interval(
    hass: Any, monkeypatch: pytest.MonkeyPatch, options: dict[str, Any], dev: str
) -> tuple[MockConfigEntry, int]:
    """Migrate, then ask a coordinator built on the migrated entry."""
    from tests.test_coordinator_per_tracker_interval import _coordinator

    entry = _entry(hass, options=options)
    await integration._async_soft_migrate_poll_interval(hass, entry)
    account = entry.options.get(_OPT_ACCOUNT)
    coord = _coordinator(monkeypatch, account=account, options=entry.options)
    return entry, coord.get_tracker_poll_interval(dev)


@pytest.mark.asyncio
async def test_phone_update_does_not_jump_to_300(
    hass: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    # (i) enabled phone, account 300: own value 1080, neither 300 nor 900.
    entry, value = await _migrated_interval(
        hass, monkeypatch, {_OPT_ACCOUNT: 300, _OPT_ENABLED: [_PHONE]}, _PHONE
    )
    assert entry.options.get(_OPT_INTERVALS) == {_PHONE: 1080}
    assert value == 1080

    # (ii) phone not enabled, account 300: no own value, class default 900.
    entry, value = await _migrated_interval(
        hass, monkeypatch, {_OPT_ACCOUNT: 300, _OPT_ENABLED: []}, _PHONE
    )
    assert _OPT_INTERVALS not in entry.options
    assert value == 900

    # (iii) account 3600 -> 3660: own value 3660; a second run writes nothing.
    entry, value = await _migrated_interval(
        hass, monkeypatch, {_OPT_ACCOUNT: 3600, _OPT_ENABLED: [_PHONE]}, _PHONE
    )
    assert entry.options.get(_OPT_INTERVALS) == {_PHONE: 3660}
    assert value == 3660
    updates = _count_updates(hass, monkeypatch)
    await integration._async_soft_migrate_poll_interval(hass, entry)
    assert updates == []


@pytest.mark.asyncio
@pytest.mark.parametrize(("stored", "expected"), [(900, 960), (840, 1800)])
async def test_phone_migration_threshold_uses_the_converted_account_value(
    hass: Any, stored: int, expected: int
) -> None:
    """The formula uses the converted account value, and 900 must be exceeded."""
    entry = _entry(hass, options={_OPT_ACCOUNT: stored, _OPT_ENABLED: [_PHONE]})
    await integration._async_soft_migrate_poll_interval(hass, entry)
    assert entry.options.get(_OPT_INTERVALS) == {_PHONE: expected}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("stored", "expected"),
    [(241, 1200), (300, 1080), (600, 1320), (840, 1800), (900, 960), (3600, 3660)],
)
async def test_phone_migration_smallest_multiple_above_900(
    hass: Any, stored: int, expected: int
) -> None:
    entry = _entry(hass, options={_OPT_ACCOUNT: stored, _OPT_ENABLED: [_PHONE]})
    await integration._async_soft_migrate_poll_interval(hass, entry)
    assert entry.options.get(_OPT_INTERVALS) == {_PHONE: expected}


@pytest.mark.asyncio
async def test_phone_migration_only_enabled_phone_ids(hass: Any) -> None:
    """Trackers, phones with a canonical ID and switched-off phones get nothing.

    An id in both lists is off (``is_automatic_polling_enabled``), so it gets
    no own value either.
    """
    entry = _entry(
        hass,
        options={
            _OPT_ACCOUNT: 300,
            _OPT_ENABLED: [_TRACKER, "6af52766-canonical-phone", _PHONE, _PHONE_OFF],
            _OPT_DISABLED: [_PHONE_OFF],
        },
    )
    await integration._async_soft_migrate_poll_interval(hass, entry)
    assert entry.options.get(_OPT_INTERVALS) == {_PHONE: 1080}


@pytest.mark.asyncio
async def test_phone_migration_keeps_an_existing_own_value(hass: Any) -> None:
    entry = _entry(
        hass,
        options={
            _OPT_ACCOUNT: 300,
            _OPT_ENABLED: [_PHONE],
            _OPT_INTERVALS: {_PHONE: 7200},
        },
    )
    await integration._async_soft_migrate_poll_interval(hass, entry)
    assert entry.options.get(_OPT_INTERVALS) == {_PHONE: 7200}


@pytest.mark.asyncio
@pytest.mark.parametrize("stored", [None, math.nan, True, "600"])
async def test_phone_migration_without_account_value_uses_legacy_default(
    hass: Any, stored: Any
) -> None:
    """No usable account value -> the phone gets 1080 (from 300 s).

    ``DEFAULT_LOCATION_POLL_INTERVAL`` (7200 s) would give 7260 s here.
    """
    options: dict[str, Any] = {_OPT_ENABLED: [_PHONE, _TRACKER]}
    if stored is not None:
        options[_OPT_ACCOUNT] = stored
    entry = _entry(hass, options=options)

    await integration._async_soft_migrate_poll_interval(hass, entry)

    assert entry.options.get(_OPT_INTERVALS) == {_PHONE: 1080}
    assert entry.options[_OPT_MARKER] is True
    if stored is None:
        assert _OPT_ACCOUNT not in entry.options
    else:
        assert entry.options[_OPT_ACCOUNT] is stored


@pytest.mark.asyncio
async def test_info_line_counts_the_phones(
    hass: Any, caplog: pytest.LogCaptureFixture
) -> None:
    entry = _entry(hass, options={_OPT_ACCOUNT: 300, _OPT_ENABLED: [_PHONE]})
    caplog.set_level(logging.INFO, logger="custom_components.googlefindmy")
    await integration._async_soft_migrate_poll_interval(hass, entry)
    messages = [r.getMessage() for r in caplog.records]
    assert "POLL_INTERVAL_MIGRATED old=300 new=360 phones=1" in messages
    assert _PHONE not in " ".join(messages)


@pytest.mark.asyncio
async def test_new_entry_keeps_entered_interval(
    hass: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An entry created in the form keeps its value through the first setup."""
    options = await create_entry_options({_OPT_ACCOUNT: 5})
    assert options[_OPT_ACCOUNT] == 300
    assert options[_OPT_MARKER] is True
    entry = _entry(hass, options=options)
    updates = _count_updates(hass, monkeypatch)

    await integration._async_soft_migrate_poll_interval(hass, entry)

    assert updates == []
    assert entry.options[_OPT_ACCOUNT] == 300


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"automatic_polling_enabled": ["a", "b"]},
        {"automatic_polling_enabled": ["a", "b"], "automatic_polling_disabled": ["b"]},
        {"automatic_polling_disabled": ["a"]},
        {"automatic_polling_enabled": "a", "automatic_polling_disabled": None},
        {
            "automatic_polling_enabled": ["a", "", 3, "c"],
            "automatic_polling_disabled": [],
        },
    ],
)
def test_enabled_ids_match_the_coordinator_switch(options: dict[str, Any]) -> None:
    """The setup reads the switch with the rule the coordinator uses afterwards.

    The poll interval migration runs before the coordinator exists, so it reads
    the switch through ``automatic_polling_enabled_ids``. Both must name the
    same trackers for every stored shape, or the migration keeps the spacing
    of a phone the coordinator then treats as off, or the other way round.
    """
    from types import SimpleNamespace  # noqa: PLC0415

    from custom_components.googlefindmy.const import (  # noqa: PLC0415
        automatic_polling_enabled_ids,
    )
    from custom_components.googlefindmy.coordinator import (  # noqa: PLC0415
        GoogleFindMyCoordinator,
    )

    coordinator: Any = GoogleFindMyCoordinator.__new__(GoogleFindMyCoordinator)
    coordinator.config_entry = SimpleNamespace(options=options)
    ids = {"a", "b", "c", "", "3"}

    enabled = set(automatic_polling_enabled_ids(options))

    assert enabled == {
        dev for dev in ids if coordinator.is_automatic_polling_enabled(dev)
    }
