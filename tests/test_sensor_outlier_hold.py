# tests/test_sensor_outlier_hold.py
"""Behavior tests for ``GoogleFindMyOutlierHoldSensor``.

The outlier hold keeps its state per device in the coordinator
(``_device_outlier_hold``) and exposes it through ``get_outlier_hold_state``.
This diagnostic enum sensor is the only place a user sees it; the tracker gets
no attribute for it. The tests pin:

- the value follows the hold of the device: ``held`` while a report is held,
  ``unconfirmed`` after the hold timed out, ``none`` once the next report is
  published, read through the coordinator's own accessor;
- ``None`` (HA state ``unknown``) without a device id, without the accessor or
  for a value outside the three states;
- the entity contract (enum with three options, diagnostic, enabled by
  default, its own unique id per device);
- every language file names the three states, and the sensor name in each
  of them is the one the ``outlier_hold_enabled`` option text quotes;
- the device_tracker attributes carry nothing of the hold.

The lifecycle itself (when a report is held, released or dropped) is covered
in ``tests/test_cache_outlier_hold.py``; here the store is set the way that
code leaves it. Time is driven by ``freezer``, listed first.
"""

from __future__ import annotations

import importlib
import json
from collections.abc import Callable, Iterable
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any

import pytest

from custom_components.googlefindmy.const import (
    OPT_STALE_THRESHOLD,
    SERVICE_SUBENTRY_KEY,
    TRACKER_SUBENTRY_KEY,
)
from tests.helpers.config_entries_stub import make_config_entry

if TYPE_CHECKING:
    from freezegun.api import FrozenDateTimeFactory

_ROOT = Path(__file__).resolve().parents[1] / "custom_components" / "googlefindmy"
_LANGUAGE_FILES = [
    _ROOT / "strings.json",
    *sorted((_ROOT / "translations").glob("*.json")),
]


def _coordinator(devices: Iterable[dict[str, Any]]) -> Any:
    """A coordinator inheriting the production cache and hold accessor."""

    device_tracker = importlib.import_module(
        "custom_components.googlefindmy.device_tracker"
    )

    class _Coordinator(device_tracker.GoogleFindMyCoordinator):
        def __init__(self) -> None:
            self._snapshot = list(devices)
            self.hass = SimpleNamespace()
            self.config_entry = make_config_entry(
                entry_id="entry-hold", options={OPT_STALE_THRESHOLD: 600}
            )
            self.stats: dict[str, int] = {}
            self._device_names: dict[str, str] = {}
            self._device_location_data: dict[str, Any] = {}
            self._device_last_good_location: dict[str, Any] = {}
            self._device_caps: dict[str, Any] = {}
            self._present_last_seen: dict[str, float] = {}
            self._device_outlier_hold: dict[str, dict[str, Any]] = {}

        def async_add_listener(
            self, listener: Callable[[], None]
        ) -> Callable[[], None]:
            return lambda: None

        def stable_subentry_identifier(
            self, *, key: str | None = None, feature: str | None = None
        ) -> str:
            assert key is not None
            return f"{key}-identifier"

        def get_subentry_metadata(
            self, *, key: str | None = None, feature: str | None = None
        ) -> Any:
            if key is not None:
                resolved = key
            elif feature == "binary_sensor":
                resolved = SERVICE_SUBENTRY_KEY
            else:
                resolved = TRACKER_SUBENTRY_KEY
            return SimpleNamespace(key=resolved)

        def get_subentry_snapshot(
            self, key: str | None = None, *, feature: str | None = None
        ) -> list[dict[str, Any]]:
            return list(self._snapshot)

        def is_device_visible_in_subentry(
            self, subentry_key: str, device_id: str
        ) -> bool:
            return True

    return _Coordinator()


def _entry(coordinator: Any) -> Any:
    return make_config_entry(
        entry_id="entry-hold",
        runtime_data=coordinator,
        async_on_unload=lambda _callback: None,
    )


async def _setup() -> tuple[Any, Any]:
    """Run ``sensor.async_setup_entry``; return coordinator and hold sensor."""

    sensor = importlib.import_module("custom_components.googlefindmy.sensor")
    coordinator = _coordinator([{"id": "dev-1", "name": "Pixel"}])
    added: list[Any] = []

    def _capture(entities: Iterable[Any], update_before_add: bool = False) -> None:
        for entity in entities:
            entity.entity_id = f"sensor.{entity.unique_id}"
            added.append(entity)

    await sensor.async_setup_entry(SimpleNamespace(), _entry(coordinator), _capture)
    hold = [e for e in added if isinstance(e, sensor.GoogleFindMyOutlierHoldSensor)]
    assert len(hold) == 1
    return coordinator, hold[0]


@pytest.mark.asyncio
async def test_states_follow_hold_lifecycle(freezer: FrozenDateTimeFactory) -> None:
    """``held`` while held, ``unconfirmed`` after the timeout, then ``none``."""

    coordinator, entity = await _setup()
    assert entity.native_value == "none"

    # As ``_outlier_hold_intercepts`` leaves the store when it holds a report.
    coordinator._device_outlier_hold["dev-1"] = {
        "state": "held",
        "row": {"last_seen": 1_000.0},
        "zone": "zone.home",
        "held_at": 1_000.0,
        "last_seen": 1_000.0,
    }
    assert entity.native_value == "held"

    # As ``_release_due_outlier_holds`` leaves it after the timeout.
    coordinator._device_outlier_hold["dev-1"] = {
        "state": "unconfirmed",
        "last_seen": 1_000.0,
    }
    assert entity.native_value == "unconfirmed"

    # The next published report clears the entry.
    del coordinator._device_outlier_hold["dev-1"]
    assert entity.native_value == "none"

    # Another device's hold does not leak into this sensor.
    coordinator._device_outlier_hold["dev-2"] = {"state": "held"}
    assert entity.native_value == "none"


@pytest.mark.asyncio
async def test_unknown_without_device_accessor_or_known_state(
    freezer: FrozenDateTimeFactory,
) -> None:
    """``None`` for no device id, no accessor, or a value outside the states."""

    coordinator, entity = await _setup()
    calls: list[str] = []

    def _bogus(device_id: str) -> str:
        calls.append(device_id)
        return "pending"

    coordinator.get_outlier_hold_state = _bogus
    assert entity.native_value is None
    assert calls == ["dev-1"]

    coordinator.get_outlier_hold_state = None
    assert entity.native_value is None

    # An attribute of that name that cannot be called is no accessor either.
    coordinator.get_outlier_hold_state = "held"
    assert entity.native_value is None

    coordinator.get_outlier_hold_state = lambda _device_id: "held"
    assert entity.native_value == "held"
    entity._device_id = None
    assert entity.native_value is None


@pytest.mark.asyncio
async def test_sensor_is_diagnostic_enum_with_three_options(
    freezer: FrozenDateTimeFactory,
) -> None:
    """ENUM, three literal options, diagnostic, enabled, own unique id."""

    from homeassistant.components.sensor import SensorDeviceClass
    from homeassistant.helpers.entity import EntityCategory

    _coordinator_obj, entity = await _setup()
    description = entity.entity_description
    assert description.key == "outlier_hold"
    assert description.translation_key == "outlier_hold"
    assert description.device_class == SensorDeviceClass.ENUM
    assert list(description.options) == ["none", "held", "unconfirmed"]
    assert description.entity_category == EntityCategory.DIAGNOSTIC
    assert entity._attr_entity_registry_enabled_default is True
    assert entity._attr_has_entity_name is True
    assert entity.unique_id.endswith("_dev-1_outlier_hold")


@pytest.mark.asyncio
async def test_availability_follows_the_device(freezer: FrozenDateTimeFactory) -> None:
    """Available while the coordinator knows the device, not without an id."""

    coordinator, entity = await _setup()
    entity.coordinator_has_device = lambda: True
    coordinator.last_update_success = True
    assert entity.available is True
    coordinator.last_update_success = False
    assert entity.available is False
    coordinator.last_update_success = True
    entity.coordinator_has_device = lambda: False
    assert entity.available is False
    entity.coordinator_has_device = lambda: True
    entity._device_id = None
    assert entity.available is False


@pytest.mark.asyncio
async def test_coordinator_update_writes_once(freezer: FrozenDateTimeFactory) -> None:
    """Every tick writes once; a known device also syncs its label."""

    _coordinator_obj, entity = await _setup()
    writes: list[None] = []
    entity.async_write_ha_state = lambda: writes.append(None)

    entity.coordinator_has_device = lambda: False
    entity._handle_coordinator_update()
    assert writes == [None]

    renames: list[str] = []
    labels: list[str] = []
    entity.coordinator_has_device = lambda: True
    entity.refresh_device_label_from_coordinator = lambda **kwargs: labels.append(
        kwargs["log_prefix"]
    )
    entity.maybe_update_device_registry_name = renames.append
    entity._handle_coordinator_update()
    assert writes == [None, None]
    assert renames == ["Pixel"]
    assert labels == ["OutlierHold"]

    entity._device = {"id": "dev-1"}
    entity._handle_coordinator_update()
    assert writes == [None, None, None]
    assert renames == ["Pixel"]
    assert entity.device_info is not None


@pytest.mark.parametrize("path", _LANGUAGE_FILES, ids=lambda p: p.name)
def test_every_locale_carries_the_three_states(path: Path) -> None:
    """Each language file names the sensor and its three states."""

    data = json.loads(path.read_text(encoding="utf-8"))
    entry = data["entity"]["sensor"]["outlier_hold"]
    assert isinstance(entry["name"], str) and entry["name"].strip()
    assert set(entry["state"]) == {"none", "held", "unconfirmed"}
    assert all(isinstance(v, str) and v.strip() for v in entry["state"].values())


@pytest.mark.parametrize("path", _LANGUAGE_FILES, ids=lambda p: p.name)
def test_sensor_name_is_the_one_the_option_text_quotes(path: Path) -> None:
    """The option description points the user at this sensor by its name."""

    data = json.loads(path.read_text(encoding="utf-8"))
    name = data["entity"]["sensor"]["outlier_hold"]["name"]
    option_text = data["options"]["step"]["settings"]["data_description"][
        "outlier_hold_enabled"
    ]
    assert f"'{name}'" in option_text


def test_eleven_language_files_are_checked() -> None:
    """The two tests above see every language file, not an empty list."""

    assert len(_LANGUAGE_FILES) == 11


@pytest.mark.asyncio
async def test_no_tracker_attribute_is_added(
    freezer: FrozenDateTimeFactory,
    deterministic_config_subentry_id: Callable[[Any, str, str | None], str],
) -> None:
    """With a report held, no tracker attribute names the hold."""

    del deterministic_config_subentry_id
    device_tracker = importlib.import_module(
        "custom_components.googlefindmy.device_tracker"
    )
    from homeassistant.util import dt as dt_util

    coordinator = _coordinator([{"id": "dev-1", "name": "Pixel"}])
    coordinator.last_update_success = True
    now = dt_util.utcnow().timestamp()
    row = {
        "id": "dev-1",
        "device_id": "dev-1",
        "name": "Pixel",
        "latitude": 45.0,
        "longitude": -30.0,
        "accuracy": 12.0,
        "last_seen": now,
    }
    coordinator._device_location_data["dev-1"] = dict(row)
    coordinator._record_last_good_location("dev-1", dict(row))

    trackers: list[Any] = []

    def _capture(entities: Iterable[Any], update_before_add: bool = False) -> None:
        trackers.extend(entities)

    hass = SimpleNamespace(data={}, async_create_task=lambda coro, **_: coro.close())
    await device_tracker.async_setup_entry(hass, _entry(coordinator), _capture)
    assert trackers

    for state in ("held", "unconfirmed"):
        coordinator._device_outlier_hold["dev-1"] = {
            "state": state,
            "last_seen": now,
        }
        for tracker in trackers:
            tracker.entity_id = f"device_tracker.{tracker.unique_id}"
            tracker.async_write_ha_state = lambda: None
            tracker._handle_coordinator_update()
            # The tracker builds this dict on every update; HA merges it into
            # the state attributes (the test stub has no merging property).
            attributes = getattr(tracker, "_attr_extra_state_attributes", None) or {}
            assert attributes, "the tracker publishes attributes for the row"
            assert not [key for key in attributes if "outlier" in key or "hold" in key]
            assert state not in attributes.values()
