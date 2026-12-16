# tests/test_push_unknown_device_dropped.py
"""A location push updates only a device of its own account.

``push_updated`` processes an id the last device list of the account names;
before the first list, an id of a device this config entry has in the device
registry. Any other id, an unknown device or one listed only in another
account, is dropped: its pushed location leaves the cache, no device appears
in the published data, and one DEBUG line without the id records it. A pushed
device is never named with the placeholder ``Google Find My Device``. Every
value here is synthetic.

The coordinator harness (``_DummyHass`` to ``_coordinator``) is taken over from
``tests/test_coordinator_status.py``: test modules do not import each other's
fixtures.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest
from homeassistant.helpers import device_registry as dr

from custom_components.googlefindmy.const import CONF_GOOGLE_EMAIL, DOMAIN
from custom_components.googlefindmy.coordinator import (
    FcmStatus,
    GoogleFindMyCoordinator,
)
from custom_components.googlefindmy.coordinator.main import _as_ha_attributes
from tests.helpers.poll_wake import install_wake_recorder

_DROP_LINE = "Dropped a location push for a device that is not in the last device list"
_PLACEHOLDER = "Google Find My Device"


class _DummyBus:
    def async_fire(self, _event: str, _data: dict | None = None) -> None:
        return None


class _DummyConfigEntries:
    def async_get_subentries(self, _entry_id: str) -> list[Any]:
        return []


class _DummyHass:
    def __init__(self, loop: asyncio.AbstractEventLoop) -> None:
        self.loop = loop
        self.bus = _DummyBus()
        self.config_entries = _DummyConfigEntries()
        self.data: dict[str, dict] = {DOMAIN: {}}

    def async_create_task(self, coro: Any, *, name: str | None = None) -> Any:
        return self.loop.create_task(coro, name=name)


class _DummyEntry:
    def __init__(self, entry_id: str) -> None:
        self.entry_id = entry_id
        self.data = {CONF_GOOGLE_EMAIL: "user@example.com"}

    def async_start_reauth(self, _hass: Any) -> None:
        return None

    def async_create_background_task(self, hass: Any, coro: Any, *, name: str) -> Any:
        return hass.async_create_task(coro, name=name)


class _DummyCache:
    def __init__(self) -> None:
        self._store: dict[str, Any] = {}

    async def async_get_cached_value(self, key: str) -> Any:
        return self._store.get(key)

    async def async_set_cached_value(self, key: str, value: Any) -> None:
        self._store[key] = value


class _DummyAPI:
    fcm: Any | None = None


@pytest.fixture
async def loop(monkeypatch: pytest.MonkeyPatch) -> asyncio.AbstractEventLoop:
    """Patch the API and stats loader; return the loop pytest-asyncio runs."""
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.main.GoogleFindMyAPI",
        lambda *_a, **_k: _DummyAPI(),
    )
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.GoogleFindMyCoordinator._async_load_stats",
        AsyncMock(return_value=None),
    )
    return asyncio.get_running_loop()


def _coordinator(
    loop: asyncio.AbstractEventLoop, entry_id: str = "entry-push"
) -> tuple[GoogleFindMyCoordinator, list[list[dict[str, Any]]]]:
    """Build a coordinator and capture what ``push_updated`` publishes."""
    coord = GoogleFindMyCoordinator(_DummyHass(loop), cache=_DummyCache())
    coord.config_entry = _DummyEntry(entry_id)
    coord.async_set_updated_data = Mock()
    coord._set_fcm_status(FcmStatus.CONNECTED)
    coord._get_ignored_set = set
    coord._is_on_hass_loop = lambda: True
    install_wake_recorder(coord)
    published: list[list[dict[str, Any]]] = []
    coord.async_update_listeners = lambda: published.append(list(coord.data or []))
    return coord, published


def _location(device_id: str) -> dict[str, Any]:
    return {
        "device_id": device_id,
        "latitude": 48.0,
        "longitude": 11.0,
        "accuracy": 10,
        "last_updated": time.time(),
    }


def _published_ids(published: list[list[dict[str, Any]]]) -> set[str]:
    return {row["device_id"] for row in published[-1]}


@pytest.mark.asyncio
async def test_unknown_id_creates_no_registry_device(
    loop: asyncio.AbstractEventLoop, caplog: pytest.LogCaptureFixture
) -> None:
    coord, published = _coordinator(loop)
    coord._last_device_list = [{"id": "tag-known", "name": "Keys"}]
    registry = dr.async_get(coord.hass)
    devices_before = dict(registry.devices)
    caplog.set_level(logging.DEBUG, logger="custom_components.googlefindmy")

    for _ in range(2):
        coord._device_location_data["tag-unknown"] = _location("tag-unknown")
        coord.push_updated(["tag-unknown"])

    assert dict(registry.devices) == devices_before
    assert registry.created == []
    assert "tag-unknown" not in coord._device_location_data
    assert "tag-unknown" not in _published_ids(published)
    dropped = [r for r in caplog.records if r.getMessage() == _DROP_LINE]
    assert len(dropped) == 1
    assert dropped[0].levelno == logging.DEBUG
    assert all("tag-unknown" not in r.getMessage() for r in caplog.records)


@pytest.mark.asyncio
async def test_known_id_is_processed(loop: asyncio.AbstractEventLoop) -> None:
    coord, published = _coordinator(loop)
    coord._last_device_list = [{"id": "tag-known", "name": "Keys"}]
    coord._device_location_data["tag-known"] = _location("tag-known")

    coord.push_updated(["tag-known"])

    assert _published_ids(published) == {"tag-known"}
    assert "tag-known" in coord._device_location_data


@pytest.mark.asyncio
async def test_id_listed_only_in_another_account_is_dropped(
    loop: asyncio.AbstractEventLoop,
) -> None:
    account_a, published_a = _coordinator(loop, entry_id="entry-a")
    account_b, published_b = _coordinator(loop, entry_id="entry-b")
    account_a._last_device_list = [{"id": "tag-shared", "name": "Keys"}]
    account_b._last_device_list = [{"id": "tag-other", "name": "Bag"}]

    for account in (account_a, account_b):
        account._device_location_data["tag-shared"] = _location("tag-shared")
        account.push_updated(["tag-shared"])

    assert _published_ids(published_a) == {"tag-shared"}
    assert "tag-shared" not in _published_ids(published_b)
    assert "tag-shared" not in account_b._device_location_data


@pytest.mark.asyncio
async def test_registry_device_is_processed_before_the_first_list(
    loop: asyncio.AbstractEventLoop,
) -> None:
    coord, published = _coordinator(loop)
    assert not coord._last_device_list
    dr.async_get(coord.hass).async_get_or_create(
        config_entry_id="entry-push",
        identifiers={(DOMAIN, "entry-push:tag-registered")},
        manufacturer="Google",
        model="Tracker",
        name="Keys",
    )
    coord._device_location_data["tag-registered"] = _location("tag-registered")

    coord.push_updated(["tag-registered"])

    assert _published_ids(published) == {"tag-registered"}


@pytest.mark.asyncio
async def test_push_never_names_a_device_google_find_my_device(
    loop: asyncio.AbstractEventLoop,
) -> None:
    coord, published = _coordinator(loop)
    coord._last_device_list = [{"id": "tag-nameless"}, {"id": "tag-self-named"}]
    coord._device_names["tag-self-named"] = "tag-self-named"
    for device_id in ("tag-nameless", "tag-self-named"):
        coord._device_location_data[device_id] = _location(device_id)

    coord.push_updated(["tag-nameless", "tag-self-named"])

    assert _published_ids(published) == {"tag-nameless", "tag-self-named"}
    assert all(row.get("name") != _PLACEHOLDER for row in published[-1])


@pytest.mark.asyncio
async def test_dropped_push_forgets_the_fused_reports_of_the_id(
    loop: asyncio.AbstractEventLoop,
) -> None:
    coord, _published = _coordinator(loop)
    coord._last_device_list = [{"id": "tag-known", "name": "Keys"}]
    coord._fused_report_ids = {
        "tag-unknown": ["report-1"],
        "tag-known": ["report-2"],
    }
    coord._device_location_data["tag-unknown"] = _location("tag-unknown")

    coord.push_updated(["tag-unknown"])

    assert "tag-unknown" not in coord._fused_report_ids
    assert coord._fused_report_ids["tag-known"] == ["report-2"]


@pytest.mark.asyncio
async def test_dropped_push_leaves_no_position_and_no_name(
    loop: asyncio.AbstractEventLoop,
) -> None:
    """Every store a location report writes is emptied, not only the row."""
    coord, _published = _coordinator(loop)
    coord.increment_stat = Mock()
    coord._last_device_list = [{"id": "tag-known", "name": None}]
    coord._device_coarse_fix = {}
    coord._device_outlier_hold = {}
    coord._device_reference_fix = {}
    stores = (
        coord._device_last_good_location,
        coord._round_trip_anchors,
        coord._device_coarse_fix,
        coord._device_outlier_hold,
        coord._device_reference_fix,
    )
    for device_id in ("tag-unknown", "tag-known"):
        coord.update_device_cache(
            device_id, {**_location(device_id), "last_seen": time.time(), "name": "Bag"}
        )
        assert coord._ensure_device_name_cache()[device_id] == "Bag"
        assert device_id in coord._device_last_good_location
        for store in stores[1:]:
            store[device_id] = _location(device_id)

    coord.push_updated(["tag-unknown"])

    assert coord.get_display_location_data("tag-unknown") is None
    assert "tag-unknown" not in coord._ensure_device_name_cache()
    assert coord._ensure_device_name_cache()["tag-known"] == "Bag"
    for store in stores:
        assert set(store) == {"tag-known"}


@pytest.mark.asyncio
async def test_registered_device_missing_from_one_list_keeps_its_last_good_position(
    loop: asyncio.AbstractEventLoop,
) -> None:
    """An incomplete list must not cost an own device its name and last place."""
    coord, published = _coordinator(loop)
    coord.increment_stat = Mock()
    coord._last_device_list = [{"id": "tag-known", "name": "Keys"}]
    dr.async_get(coord.hass).async_get_or_create(
        config_entry_id="entry-push",
        identifiers={(DOMAIN, "entry-push:tag-registered")},
        manufacturer="Google",
        model="Tracker",
        name="Bag",
    )
    coord.update_device_cache(
        "tag-registered",
        {**_location("tag-registered"), "last_seen": time.time(), "name": "Bag"},
    )
    coord._fused_report_ids = {"tag-registered": object(), "tag-known": object()}

    coord.push_updated(["tag-registered"])

    assert "tag-registered" not in _published_ids(published)
    assert "tag-registered" not in coord._device_location_data
    assert set(coord._fused_report_ids) == {"tag-known"}
    assert "tag-registered" in coord._device_last_good_location
    assert coord._ensure_device_name_cache()["tag-registered"] == "Bag"


@pytest.mark.asyncio
async def test_push_without_list_and_config_entry_is_dropped(
    loop: asyncio.AbstractEventLoop,
) -> None:
    coord, _published = _coordinator(loop)
    coord.config_entry = None
    coord._device_location_data["tag-early"] = _location("tag-early")

    coord.push_updated(["tag-early"])

    assert "tag-early" not in coord._device_location_data


@pytest.mark.asyncio
async def test_registry_device_of_another_domain_makes_no_id_known(
    loop: asyncio.AbstractEventLoop,
) -> None:
    coord, _published = _coordinator(loop)
    registry = dr.async_get(coord.hass)
    for identifier in (
        ("other_domain", "entry-push:tag-foreign"),
        (DOMAIN, "entry-push:tag-registered"),
    ):
        registry.async_get_or_create(
            config_entry_id="entry-push",
            identifiers={identifier},
            manufacturer="Example",
            model="Tracker",
            name="Keys",
        )

    assert coord._push_known_ids() == {"tag-registered"}


@pytest.mark.asyncio
async def test_list_name_wins_over_the_name_of_a_locate_answer(
    loop: asyncio.AbstractEventLoop,
) -> None:
    """After a rename the stored answer still names the old one; the list wins."""
    coord, published = _coordinator(loop)
    coord.increment_stat = Mock()
    listed = {"id": "tag-known", "name": "New name"}
    coord._last_device_list = [listed]
    coord._ensure_device_name_cache()["tag-known"] = "New name"
    coord.update_device_cache(
        "tag-known",
        {**_location("tag-known"), "last_seen": time.time(), "name": "Old name"},
    )

    (row,) = coord._build_snapshot_from_cache([listed], wall_now=time.time())
    assert row["name"] == "New name"
    assert row["latitude"] == 48.0

    coord.push_updated(["tag-known"])
    (pushed,) = published[-1]
    assert pushed["name"] == "New name"
    assert coord._ensure_device_name_cache()["tag-known"] == "New name"
    stored = _as_ha_attributes(coord._device_location_data["tag-known"])
    assert stored is not None
    assert stored["device_name"] == "New name"


@pytest.mark.asyncio
async def test_a_name_the_list_gives_later_wins_over_the_stored_one(
    loop: asyncio.AbstractEventLoop,
) -> None:
    """A row stored while the list gave no name must not outlive the list name."""
    coord, _published = _coordinator(loop)
    coord.increment_stat = Mock()
    coord._last_device_list = [{"id": "tag-known", "name": None}]
    coord.update_device_cache(
        "tag-known",
        {**_location("tag-known"), "last_seen": time.time() - 60, "name": "Old name"},
    )
    listed = {"id": "tag-known", "name": "New name"}
    coord._last_device_list = [listed]

    (row,) = coord._build_snapshot_from_cache([listed], wall_now=time.time())
    assert row["name"] == "New name"

    coord.update_device_cache(
        "tag-known", {**_location("tag-known"), "last_seen": time.time()}
    )
    assert coord._device_location_data["tag-known"]["name"] == "New name"


@pytest.mark.asyncio
async def test_a_shared_report_does_not_carry_the_name_to_the_other_device(
    loop: asyncio.AbstractEventLoop,
) -> None:
    coord, _published = _coordinator(loop)
    coord.increment_stat = Mock()
    coord._last_device_list = [{"id": "tag-a"}, {"id": "tag-b"}]
    coord._identity_key_to_devices = {bytes.fromhex("a1b2c3"): {"tag-a", "tag-b"}}

    coord.update_device_cache(
        "tag-b",
        {
            **_location("tag-b"),
            "last_seen": time.time(),
            "identity_key": bytes.fromhex("a1b2c3"),
            "name": "Keys",
        },
    )

    assert coord._device_location_data["tag-b"]["name"] == "Keys"
    assert coord._device_location_data["tag-a"]["latitude"] == 48.0
    assert "name" not in coord._device_location_data["tag-a"]

    # Once the list names the other device, the next shared report renews it.
    coord._last_device_list = [{"id": "tag-a", "name": "Bag"}, {"id": "tag-b"}]
    coord._device_location_data["tag-a"]["name"] = "Old bag"
    coord.update_device_cache(
        "tag-b",
        {
            **_location("tag-b"),
            "last_seen": time.time() + 5,
            "identity_key": bytes.fromhex("a1b2c3"),
            "name": "Keys",
        },
    )
    assert coord._device_location_data["tag-a"]["name"] == "Bag"


@pytest.mark.asyncio
async def test_answer_names_a_device_the_list_leaves_nameless(
    loop: asyncio.AbstractEventLoop,
) -> None:
    coord, published = _coordinator(loop)
    coord.increment_stat = Mock()
    coord._last_device_list = [{"id": "tag-known", "name": " "}]
    for seen, name in enumerate(("First", "Second")):
        coord.update_device_cache(
            "tag-known",
            {
                **_location("tag-known"),
                "last_seen": time.time() - 100 + seen,
                "name": name,
            },
        )
        assert coord._ensure_device_name_cache()["tag-known"] == name
        (row,) = coord._build_snapshot_from_cache(
            [{"id": "tag-known", "name": None}], wall_now=time.time()
        )
        assert row["name"] == name
        coord.push_updated(["tag-known"])
        assert published[-1][0]["name"] == name


@pytest.mark.asyncio
async def test_stored_list_keeps_showing_which_devices_have_no_name(
    loop: asyncio.AbstractEventLoop,
) -> None:
    """The snapshot gets the cached name; the stored list row stays nameless."""
    coord, _published = _coordinator(loop)
    coord._schedule_stats_persist = Mock()
    coord.api.async_get_basic_device_list = AsyncMock(
        return_value=[{"id": "dev-1", "name": None}]
    )
    coord.api.is_push_ready = lambda: True
    build = AsyncMock(return_value=[])
    coord._async_build_device_snapshot_with_fallbacks = build
    coord._async_start_poll_cycle = AsyncMock()
    coord._get_automatic_polling_enabled_set = lambda: {"dev-1"}
    coord._ensure_registry_for_devices = lambda *_args, **_kwargs: 0
    coord._schedule_short_retry = lambda *_args, **_kwargs: None
    coord._is_fcm_ready_soft = lambda: True
    coord._ensure_device_name_cache()["dev-1"] = "From an answer"

    await coord._async_update_data()

    assert build.await_args is not None
    (visible,) = build.await_args.args
    assert [row["name"] for row in visible] == ["From an answer"]
    assert [row["name"] for row in coord._last_device_list] == [None]
    assert [row["name"] for row in coord._poll_candidates] == ["From an answer"]


@pytest.mark.asyncio
async def test_cycle_end_publishes_the_cached_name_of_a_nameless_row(
    loop: asyncio.AbstractEventLoop,
) -> None:
    """The end of a poll cycle builds its snapshot from the stored list."""
    coord, _published = _coordinator(loop)
    coord._schedule_stats_persist = Mock()
    coord.api.async_get_device_location = AsyncMock(return_value={})
    coord.api.is_push_ready = lambda: True
    coord._is_fcm_ready_soft = lambda: True
    coord._schedule_short_retry = lambda *_args, **_kwargs: None
    coord._last_device_list = [{"id": "dev-1", "name": None}]
    coord._ensure_device_name_cache()["dev-1"] = "From the last list"

    await coord._async_start_poll_cycle(
        [{"id": "dev-1", "name": "From the last list"}], force=True
    )

    assert [row["name"] for row in coord.data] == ["From the last list"]
    assert coord._last_device_list == [{"id": "dev-1", "name": None}]
