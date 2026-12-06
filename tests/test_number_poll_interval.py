# tests/test_number_poll_interval.py
"""Per-tracker number ``location_poll_interval``.

The number is the user-facing side of the coordinator option
``tracker_poll_intervals``. These tests hold it to its contract: it shows the
interval the schedule runs on (raised to the account floor, rounded up to
whole minutes), its lower bound is that floor, setting a value stores what the
scheduler then uses and never reloads the entry, phone rows show their class
default, the attributes expose the next request and the measured interval,
and an existing entry whose stored features predate the platform loads it.

The interval values below are literals on purpose: the expected numbers are
the decided behaviour, not a copy of the code under test.
"""

from __future__ import annotations

import asyncio
import types
from collections.abc import Callable
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock

import pytest
from homeassistant.components.number import async_set_value
from homeassistant.config_entries import ConfigSubentry
from homeassistant.exceptions import ServiceValidationError
from homeassistant.helpers.entity import EntityCategory

from custom_components.googlefindmy import EntityRecoveryManager, number
from custom_components.googlefindmy.const import (
    DOMAIN,
    OPT_IGNORED_DEVICES,
    SERVICE_FEATURE_PLATFORMS,
    SERVICE_SUBENTRY_KEY,
    TRACKER_FEATURE_PLATFORMS,
    TRACKER_SUBENTRY_KEY,
)
from custom_components.googlefindmy.coordinator import GoogleFindMyCoordinator
from tests.helpers.config_entries_stub import make_config_entry
from tests.test_button_subentry_setup import _make_add_entities, _make_hass
from tests.test_coordinator_automatic_polling import _Cache, _DispatchingAPI, _Hass
from tests.test_switch_automatic_polling import _make_entry, _tracker_subentry

_OPT_INTERVALS = "tracker_poll_intervals"
_SUBENTRY_ID = "tracker-subentry"
_TRACKER = "dev-a"
_PHONE = "aphone-0123456789abcdef"


class _ConfigEntries:
    """Stores options like the core manager: only a changed value counts."""

    def __init__(self) -> None:
        self.updates = 0
        self.scheduled_reloads: list[str] = []

    def async_update_entry(self, entry: Any, *, options: Any) -> bool:
        if dict(entry.options) == dict(options):
            return False
        entry.options = options
        self.updates += 1
        return True

    def async_schedule_reload(self, entry_id: str) -> None:
        self.scheduled_reloads.append(entry_id)


def _coordinator(
    monkeypatch: pytest.MonkeyPatch,
    *,
    account: int,
    floor: int,
    options: dict[str, Any] | None = None,
) -> GoogleFindMyCoordinator:
    """A real coordinator: the number reads its interval cascade unchanged."""
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.GoogleFindMyCoordinator._async_load_stats",
        AsyncMock(return_value=None),
    )
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.main.GoogleFindMyAPI",
        lambda *_args, **_kwargs: _DispatchingAPI(),
    )
    hass = _Hass(asyncio.get_running_loop())
    hass.config_entries = _ConfigEntries()
    coord = GoogleFindMyCoordinator(hass, cache=_Cache())
    coord.location_poll_interval = account
    coord.min_poll_interval = floor
    coord.config_entry = make_config_entry(
        entry_id="entry-number", options=dict(options or {}), data={}
    )
    rearms: list[None] = []
    coord._async_rearm_poll_wake = lambda: rearms.append(None)
    coord._test_rearms = rearms
    return coord


def _number(
    coord: GoogleFindMyCoordinator, device_id: str = _TRACKER
) -> number.GoogleFindMyPollIntervalNumber:
    entity = number.GoogleFindMyPollIntervalNumber(
        coord,
        {"id": device_id, "name": "Keys"},
        None,
        subentry_key=TRACKER_SUBENTRY_KEY,
        subentry_identifier=_SUBENTRY_ID,
    )
    entity.async_write_ha_state = lambda: None
    return entity


# ---------------------------------------------------------------------------
# Description and shown value
# ---------------------------------------------------------------------------


def test_number_is_a_config_number_in_minutes() -> None:
    description = number.POLL_INTERVAL_DESCRIPTION
    assert description.key == "location_poll_interval"
    assert description.translation_key == "location_poll_interval"
    assert description.entity_category is EntityCategory.CONFIG
    assert description.native_unit_of_measurement == "min"
    assert description.native_max_value == 1440
    assert description.native_step == 1
    assert getattr(description, "device_class", None) is None
    assert "number" in TRACKER_FEATURE_PLATFORMS
    assert list(TRACKER_FEATURE_PLATFORMS) == sorted(TRACKER_FEATURE_PLATFORMS)


def test_attributes_stay_out_of_the_recorder() -> None:
    assert number.GoogleFindMyPollIntervalNumber._unrecorded_attributes == {
        "next_automatic_poll",
        "last_automatic_interval_s",
    }


@pytest.mark.asyncio
async def test_number_shows_raised_account_value(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An account interval below the floor shows (and runs) at the floor."""
    coord = _coordinator(monkeypatch, account=360, floor=600)
    entity = _number(coord)

    assert entity.native_value == 10
    assert coord.effective_tracker_poll_interval(_TRACKER) == 600


@pytest.mark.asyncio
async def test_number_rounds_up_legacy_value(monkeypatch: pytest.MonkeyPatch) -> None:
    """A stored value that is no whole minute shows rounded up, runs unchanged."""
    coord = _coordinator(
        monkeypatch, account=7200, floor=60, options={_OPT_INTERVALS: {_TRACKER: 601}}
    )
    entity = _number(coord)

    assert entity.native_value == 11
    assert coord.effective_tracker_poll_interval(_TRACKER) == 601


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("floor", "accepted", "rejected"),
    [
        (60, (5, 6, 1440), (4, 1441)),
        (600, (10,), (9,)),
        (601, (11,), (10,)),
    ],
)
async def test_number_bounds_match_floor(
    monkeypatch: pytest.MonkeyPatch,
    floor: int,
    accepted: tuple[int, ...],
    rejected: tuple[int, ...],
) -> None:
    """The lower bound is the larger of 5 min and the floor, rounded up."""
    coord = _coordinator(monkeypatch, account=7200, floor=floor)
    entity = _number(coord)

    for value in rejected:
        with pytest.raises(ValueError):
            await async_set_value(entity, value)
    assert _OPT_INTERVALS not in coord.config_entry.options

    for value in accepted:
        await async_set_value(entity, value)
        assert coord.config_entry.options[_OPT_INTERVALS][_TRACKER] == value * 60


# ---------------------------------------------------------------------------
# Setting a value
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_set_value_is_what_scheduler_uses(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    coord = _coordinator(monkeypatch, account=7200, floor=60)
    entity = _number(coord)

    await async_set_value(entity, 6)

    assert entity.native_value == 6
    assert coord.effective_tracker_poll_interval(_TRACKER) == 360
    assert coord.config_entry.options[_OPT_INTERVALS] == {_TRACKER: 360}
    assert coord._test_rearms, "a new interval moves the wake-up time"


@pytest.mark.parametrize("value", [7.9, 6.5, float("nan")])
@pytest.mark.asyncio
async def test_fractional_minutes_are_rejected_not_cut(
    monkeypatch: pytest.MonkeyPatch, value: float
) -> None:
    """A service call may skip the step; a part minute is refused, not cut.

    The core service handler checks only the bounds, so 7.9 reaches the entity
    (``nan`` passes the bounds too). Cutting it to 7 would store an interval
    nobody asked for; the entity raises and stores nothing instead.
    """
    coord = _coordinator(monkeypatch, account=7200, floor=60)
    entity = _number(coord)

    with pytest.raises(ServiceValidationError) as err:
        await async_set_value(entity, value)

    assert err.value.translation_key == "poll_interval_not_whole_minutes"
    assert err.value.translation_placeholders == {"value": str(value)}
    assert _OPT_INTERVALS not in coord.config_entry.options


@pytest.mark.asyncio
async def test_whole_minutes_as_float_are_accepted(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The service sends floats; 7.0 is a whole number of minutes."""
    coord = _coordinator(monkeypatch, account=7200, floor=60)

    await async_set_value(_number(coord), 7.0)

    assert coord.config_entry.options[_OPT_INTERVALS] == {_TRACKER: 420}


@pytest.mark.asyncio
async def test_set_value_is_copy_on_write(monkeypatch: pytest.MonkeyPatch) -> None:
    stored = {"dev-b": 1200}
    coord = _coordinator(
        monkeypatch, account=7200, floor=60, options={_OPT_INTERVALS: stored}
    )

    await async_set_value(_number(coord), 7)

    assert stored == {"dev-b": 1200}, "the stored mapping is never changed in place"
    assert coord.config_entry.options[_OPT_INTERVALS] == {
        "dev-b": 1200,
        _TRACKER: 420,
    }


@pytest.mark.asyncio
async def test_set_value_does_not_reload_entry(
    monkeypatch: pytest.MonkeyPatch,
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """Through the real setup and options listener, a set value never reloads.

    The entry is set up through ``async_setup_entry``, which installs the real
    options update listener; the stub manager calls the listeners as tasks on
    a change, like the core, and the tasks are awaited.
    """
    from tests.test_hass_data_layout import _prepare_async_setup_entry_harness

    harness = _prepare_async_setup_entry_harness(
        monkeypatch, stub_coordinator_factory, asyncio.get_running_loop()
    )
    integration = harness.integration
    entry = harness.entry
    hass = harness.hass
    harness.cache.values = {integration.username_string: "user@example.com"}
    assert await integration.async_setup(hass, {}) is True
    assert await integration.async_setup_entry(hass, entry) is True
    listeners = list(entry._update_listeners)
    assert listeners, "async_setup_entry installs the options update listener"

    stored = hass.config_entries.async_update_entry
    listener_tasks: list[asyncio.Task[Any]] = []

    def _core_like_update(target: Any, **kwargs: Any) -> bool:
        before = (dict(target.options), dict(target.data))
        stored(target, **kwargs)
        changed = before != (dict(target.options), dict(target.data))
        if changed:
            for listener in listeners:
                listener_tasks.append(
                    asyncio.get_running_loop().create_task(listener(hass, target))
                )
        return changed

    monkeypatch.setattr(hass.config_entries, "async_update_entry", _core_like_update)

    coordinator = entry.runtime_data.coordinator
    coordinator.hass = hass
    coordinator.config_entry = entry
    coordinator.location_poll_interval = 7200
    coordinator.min_poll_interval = 60
    for name in (
        "async_set_tracker_poll_interval",
        "effective_tracker_poll_interval",
        "get_tracker_poll_interval",
        "_get_tracker_poll_intervals",
        "_account_poll_interval",
    ):
        setattr(
            coordinator,
            name,
            types.MethodType(getattr(GoogleFindMyCoordinator, name), coordinator),
        )
    rearms: list[None] = []
    coordinator._async_rearm_poll_wake = lambda: rearms.append(None)
    entity = _number(coordinator)
    entity.hass = hass

    await async_set_value(entity, 6)
    await asyncio.gather(*listener_tasks)
    assert entry.options[_OPT_INTERVALS] == {_TRACKER: 360}
    assert entity.native_value == 6
    assert rearms

    await async_set_value(entity, 30)
    await asyncio.gather(*listener_tasks)
    assert entry.options[_OPT_INTERVALS] == {_TRACKER: 1800}

    assert len(listener_tasks) == 2, "each change notifies the listener once"
    assert hass.config_entries.scheduled_reloads == [], (
        "setting the poll interval must not reload the entry"
    )


# ---------------------------------------------------------------------------
# Phone rows
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_number_phone_row_shows_class_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A phone row without an own value shows the phone default of 15 min."""
    coord = _coordinator(monkeypatch, account=7200, floor=60)

    assert _number(coord, _PHONE).native_value == 15
    assert _number(coord, _TRACKER).native_value == 120


@pytest.mark.asyncio
async def test_number_phone_row_accepts_5_min(monkeypatch: pytest.MonkeyPatch) -> None:
    """Phones share the tracker bound: 5 min is accepted and scheduled."""
    coord = _coordinator(monkeypatch, account=7200, floor=60)
    entity = _number(coord, _PHONE)

    assert entity.min_value == 5
    await async_set_value(entity, 5)

    assert coord.config_entry.options[_OPT_INTERVALS] == {_PHONE: 300}
    assert coord.effective_tracker_poll_interval(_PHONE) == 300
    assert entity.native_value == 5


# ---------------------------------------------------------------------------
# Attributes
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_last_interval_attribute_equals_stamp_delta(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The measured interval is the difference of two attempt times."""
    coord = _coordinator(monkeypatch, account=300, floor=60)
    entity = _number(coord)
    assert entity.extra_state_attributes["last_automatic_interval_s"] is None

    coord._locate_requested_mono = {_TRACKER: 1000.0}
    coord._advance_poll_schedule(_TRACKER, None)
    assert entity.extra_state_attributes["last_automatic_interval_s"] is None

    coord._locate_requested_mono = {_TRACKER: 1301.0}
    coord._advance_poll_schedule(_TRACKER, 1000.0)
    assert entity.extra_state_attributes["last_automatic_interval_s"] == 301.0


@pytest.mark.asyncio
async def test_next_poll_attribute_is_an_utc_time_or_none(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Off by default; on and never asked it is due now, in UTC."""
    coord = _coordinator(monkeypatch, account=300, floor=60)
    entity = _number(coord)
    assert entity.extra_state_attributes["next_automatic_poll"] is None

    coord.config_entry.options = {
        **coord.config_entry.options,
        "automatic_polling_enabled": [_TRACKER],
    }
    before = datetime.now(UTC)
    shown = entity.extra_state_attributes["next_automatic_poll"]
    assert shown is not None
    parsed = datetime.fromisoformat(shown)
    assert parsed.utcoffset() == UTC.utcoffset(None)
    assert abs((parsed - before).total_seconds()) < 5

    coord.config_entry.options = {
        **coord.config_entry.options,
        "automatic_polling_disabled": [_TRACKER],
    }
    assert entity.extra_state_attributes["next_automatic_poll"] is None


@pytest.mark.asyncio
async def test_next_poll_attribute_is_none_for_an_ignored_tracker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An ignored tracker is never asked, even with automatic polling on."""
    coord = _coordinator(monkeypatch, account=300, floor=60)
    entity = _number(coord)
    coord.config_entry.options = {
        **coord.config_entry.options,
        "automatic_polling_enabled": [_TRACKER],
    }
    assert entity.extra_state_attributes["next_automatic_poll"] is not None

    coord.config_entry.options = {
        **coord.config_entry.options,
        OPT_IGNORED_DEVICES: [_TRACKER],
    }
    assert entity.extra_state_attributes["next_automatic_poll"] is None


# ---------------------------------------------------------------------------
# Platform setup
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_one_number_per_tracker(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _make_entry({_SUBENTRY_ID: _tracker_subentry(("number",))})
    base = stub_coordinator_factory(
        data=[{"id": "dev-a", "name": "Keys"}, {"id": "dev-b", "name": "Bag"}]
    )
    coordinator = base(hass, cache=SimpleNamespace(entry_id=entry.entry_id))
    coordinator.config_entry = entry
    entry.runtime_data = SimpleNamespace(coordinator=coordinator)
    add_entities, added, pending = _make_add_entities(hass, loop)

    await number.async_setup_entry(hass, entry, add_entities)
    await asyncio.gather(*pending)

    assert {entity.unique_id for entity, _ in added} == {
        f"{DOMAIN}_{entry.entry_id}_{_SUBENTRY_ID}_{dev}_location_poll_interval"
        for dev in ("dev-a", "dev-b")
    }
    assert {config for _, config in added} == {_SUBENTRY_ID}
    assert all(entity.available for entity, _ in added)


@pytest.mark.asyncio
async def test_recovery_knows_every_number(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """The recovery manager expects one number per tracker after setup."""
    loop = asyncio.get_running_loop()
    hass = _make_hass(loop)
    entry = _make_entry({_SUBENTRY_ID: _tracker_subentry(("number",))})
    base = stub_coordinator_factory(
        data=[{"id": "dev-a", "name": "Keys"}, {"id": "dev-b", "name": "Bag"}]
    )
    coordinator = base(hass, cache=SimpleNamespace(entry_id=entry.entry_id))
    coordinator.config_entry = entry
    manager = EntityRecoveryManager(hass, entry, coordinator)
    entry.runtime_data = SimpleNamespace(
        coordinator=coordinator, entity_recovery_manager=manager
    )
    add_entities, _added, pending = _make_add_entities(hass, loop)

    await number.async_setup_entry(hass, entry, add_entities)
    await asyncio.gather(*pending)

    assert manager.expected_unique_ids_for_platform("number") == {
        f"{DOMAIN}_{entry.entry_id}_{_SUBENTRY_ID}_{dev}_location_poll_interval"
        for dev in ("dev-a", "dev-b")
    }


@pytest.mark.asyncio
async def test_existing_entry_without_number_feature_loads_the_platform(
    monkeypatch: pytest.MonkeyPatch,
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    """Stored features from before the update are rewritten at setup."""
    from tests.test_hass_data_layout import _prepare_async_setup_entry_harness

    harness = _prepare_async_setup_entry_harness(
        monkeypatch, stub_coordinator_factory, asyncio.get_running_loop()
    )
    integration = harness.integration
    entry = harness.entry
    hass = harness.hass
    stored = (
        (
            "old-tracker",
            "tracker",
            TRACKER_SUBENTRY_KEY,
            ["button", "device_tracker", "sensor", "switch"],
        ),
        (
            "old-service",
            "service",
            SERVICE_SUBENTRY_KEY,
            list(SERVICE_FEATURE_PLATFORMS),
        ),
    )
    for subentry_id, subentry_type, key, features in stored:
        entry.subentries[subentry_id] = ConfigSubentry(
            data={"group_key": key, "features": features},
            subentry_type=subentry_type,
            title=key,
            subentry_id=subentry_id,
            unique_id=f"{entry.entry_id}-{key}",
        )
        hass.config_entries._registered_subentry_ids.add(subentry_id)
    harness.cache.values = {integration.username_string: "user@example.com"}

    assert await integration.async_setup(hass, {}) is True
    assert await integration.async_setup_entry(hass, entry) is True
    while pending := [task for task in hass._tasks if not task.done()]:
        await asyncio.gather(*pending, return_exceptions=True)

    tracker = entry.subentries["old-tracker"]
    assert "number" in tracker.data["features"]
    forwarded = {
        str(getattr(platform, "value", platform))
        for _entry, platforms in hass.config_entries.forward_calls
        for platform in platforms
    }
    assert "number" in forwarded
