# tests/test_fastpair_locate_cycle.py
"""A Fast Pair device row (identifier type 5) is located like a tracker.

The row comes from the decoder, fed with the wire bytes of a synthetic Fast Pair
entry. The regular poll cycle asks for its location; an own report becomes the
tracker's location, an answer without a report keeps the last one and logs it
at most once at INFO, and an unset owner key version (proto3 reads 0) is no
stale key. The device gets no battery or Wi-Fi sensor, and unknown fields of a
Fast Pair answer are logged by their structure only. Every value is synthetic.

The coordinator harness (``_DummyHass`` to ``_coordinator``) follows
``tests/test_push_unknown_device_dropped.py``: test modules do not import each
other's fixtures.
"""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Callable
from types import MappingProxyType, SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest
from homeassistant.config_entries import ConfigSubentry
from homeassistant.core import HomeAssistant

from custom_components.googlefindmy import sensor, unknown_field_tree
from custom_components.googlefindmy.const import (
    CONF_GOOGLE_EMAIL,
    DATA_SECRET_BUNDLE,
    DOMAIN,
)
from custom_components.googlefindmy.coordinator import (
    FcmStatus,
    GoogleFindMyCoordinator,
)
from custom_components.googlefindmy.ProtoDecoders import DeviceUpdate_pb2, decoder
from tests.helpers import fastpair_wire
from tests.helpers.config_entries_stub import make_config_entry
from tests.helpers.poll_wake import install_wake_recorder

pytestmark = pytest.mark.usefixtures("automatic_polling_on")

_FP_ID = fastpair_wire.FAST_PAIR_ID
_LATITUDE = 48.1
_LONGITUDE = 11.5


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
    def __init__(self) -> None:
        self.entry_id = "entry-fastpair"
        self.data = {CONF_GOOGLE_EMAIL: "owner@example.invalid"}
        self.reauth_calls = 0

    def async_start_reauth(self, _hass: Any) -> None:
        self.reauth_calls += 1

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

    def __init__(self) -> None:
        self.async_get_device_location = AsyncMock(return_value={})

    def is_push_ready(self) -> bool:
        return True


@pytest.fixture
async def loop(monkeypatch: pytest.MonkeyPatch) -> asyncio.AbstractEventLoop:
    """Patch the API and stats loader; return the loop pytest-asyncio runs."""
    api = _DummyAPI()
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.main.GoogleFindMyAPI",
        lambda *_a, **_k: api,
    )
    monkeypatch.setattr(
        "custom_components.googlefindmy.coordinator.GoogleFindMyCoordinator._async_load_stats",
        AsyncMock(return_value=None),
    )
    return asyncio.get_running_loop()


def _coordinator(loop: asyncio.AbstractEventLoop) -> GoogleFindMyCoordinator:
    coord = GoogleFindMyCoordinator(_DummyHass(loop), cache=_DummyCache())
    coord._poll_start_offset_s = 0.0
    coord.config_entry = _DummyEntry()
    coord.async_set_updated_data = Mock()
    coord.async_set_update_error = Mock()
    coord._ensure_registry_for_devices = lambda *_args, **_kwargs: 0
    coord._schedule_short_retry = lambda *_args, **_kwargs: None
    # Saving the statistics is out of scope; its debounced task would outlive the test.
    coord._schedule_stats_persist = lambda: None
    coord._get_ignored_set = set
    coord._is_fcm_ready_soft = lambda: True
    coord._set_fcm_status(FcmStatus.CONNECTED)
    install_wake_recorder(coord)
    return coord


def _fast_pair_rows() -> list[dict[str, Any]]:
    """Return the decoder's rows for one Fast Pair entry, as the poll gets them."""
    listing = DeviceUpdate_pb2.DevicesList.FromString(
        fastpair_wire.devices_list(fastpair_wire.fast_pair_entry())
    )
    rows = decoder.get_devices_with_location(listing)
    assert [row["id"] for row in rows] == [_FP_ID]
    return rows


def _own_report(**extra: Any) -> dict[str, Any]:
    return {
        "latitude": _LATITUDE,
        "longitude": _LONGITUDE,
        "accuracy": 12.0,
        "last_seen": time.time() - 30,
        "status": "LAST_KNOWN",
        "is_own_report": True,
        "owner_key_version": 1,
        **extra,
    }


async def _cycle(
    coord: GoogleFindMyCoordinator,
    rows: list[dict[str, Any]],
) -> None:
    # The cycle runs after the device-list fetch, which records the list; a
    # location push for a device outside that list is dropped.
    coord._last_device_list = rows
    coord.data = rows
    await coord._async_start_poll_cycle(rows)


@pytest.mark.asyncio
async def test_fast_pair_row_is_polled_and_own_report_sets_tracker_location(
    loop: asyncio.AbstractEventLoop,
) -> None:
    coord = _coordinator(loop)
    coord.api.async_get_device_location = AsyncMock(return_value=_own_report())

    await _cycle(coord, _fast_pair_rows())

    asked = [
        call.args[0] for call in coord.api.async_get_device_location.await_args_list
    ]
    assert asked == [_FP_ID]
    location = coord._device_location_data.get(_FP_ID)
    assert location is not None
    assert location["latitude"] == pytest.approx(_LATITUDE)
    assert location["longitude"] == pytest.approx(_LONGITUDE)


@pytest.mark.asyncio
async def test_no_report_keeps_last_location_and_logs_at_most_one_info(
    loop: asyncio.AbstractEventLoop, caplog: pytest.LogCaptureFixture
) -> None:
    coord = _coordinator(loop)
    rows = _fast_pair_rows()
    coord.api.async_get_device_location = AsyncMock(return_value=_own_report())
    await _cycle(coord, rows)
    before = dict(coord._device_location_data[_FP_ID])

    caplog.clear()
    caplog.set_level(logging.DEBUG, logger="custom_components.googlefindmy")
    coord.api.async_get_device_location = AsyncMock(
        return_value={"metadata_only": True, "owner_key_version": 1}
    )
    for _ in range(2):
        coord._last_poll_mono = 0.0
        await _cycle(coord, rows)

    assert coord.api.async_get_device_location.await_count == 2
    after = coord._device_location_data[_FP_ID]
    assert after["latitude"] == before["latitude"]
    assert after["longitude"] == before["longitude"]
    ours = [r for r in caplog.records if r.name.startswith("custom_components")]
    assert [r.getMessage() for r in ours if r.levelno >= logging.WARNING] == []
    assert len([r for r in ours if r.levelno == logging.INFO]) <= 1


@pytest.mark.asyncio
async def test_owner_key_version_zero_raises_no_stale_error(
    loop: asyncio.AbstractEventLoop, caplog: pytest.LogCaptureFixture
) -> None:
    coord = _coordinator(loop)
    rows = _fast_pair_rows()
    rows[0]["owner_key_version"] = 0
    coord.api.async_get_device_location = AsyncMock(
        return_value=_own_report(owner_key_version=0)
    )
    caplog.set_level(logging.DEBUG, logger="custom_components.googlefindmy")

    await _cycle(coord, rows)

    assert coord._device_location_data[_FP_ID]["latitude"] == pytest.approx(_LATITUDE)
    assert coord.config_entry.reauth_calls == 0
    ours = [r for r in caplog.records if r.name.startswith("custom_components")]
    assert [r.getMessage() for r in ours if r.levelno >= logging.WARNING] == []
    assert all("stale" not in r.getMessage().lower() for r in ours)


def test_unknown_fields_in_fast_pair_response_log_structure_only(
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret = fastpair_wire.FAST_PAIR_KEY
    unknown = fastpair_wire.len_field(999, secret)
    device = DeviceUpdate_pb2.DeviceMetadata.FromString(
        fastpair_wire.fast_pair_entry() + unknown
    )
    caplog.set_level(logging.DEBUG)

    unknown_field_tree.log_unknown_fields(
        "location", _FP_ID, fastpair_wire.FAST_PAIR_NAME, [device]
    )

    text = "\n".join(r.getMessage() for r in caplog.records)
    assert "999" in text
    assert f"len={len(secret)}" in text
    for form in (secret.decode(), secret.hex(), repr(secret)):
        assert form not in text


def _sensor_hass(loop: asyncio.AbstractEventLoop) -> HomeAssistant:
    """Return the ``HomeAssistant`` stand-in of ``tests/test_ble_battery_sensor_setup.py``."""
    hass = HomeAssistant()
    hass.loop = loop
    hass.data = {"core.uuid": "test-instance"}
    hass.bus = SimpleNamespace(
        async_listen=lambda *_args, **_kwargs: lambda: None,
        async_listen_once=lambda *_args, **_kwargs: lambda: None,
    )
    hass.async_create_task = lambda coro, *, name=None: loop.create_task(
        coro, name=name
    )
    hass.async_run_hass_job = lambda job, *args: getattr(
        job, "target", lambda *_: None
    )(*args)
    hass.verify_event_loop_thread = lambda *_args, **_kwargs: None
    return hass


@pytest.mark.asyncio
async def test_fast_pair_device_gets_no_battery_or_wifi_sensor(
    stub_coordinator_factory: Callable[..., type[Any]],
) -> None:
    hass = _sensor_hass(asyncio.get_running_loop())
    subentry_id = "tracker-subentry"
    entry = make_config_entry(
        entry_id="entry-fastpair-sensors",
        data={
            DATA_SECRET_BUNDLE: {"username": "owner@example.invalid"},
            CONF_GOOGLE_EMAIL: "owner@example.invalid",
        },
        subentries=MappingProxyType(
            {
                subentry_id: ConfigSubentry(
                    data={"group_key": "tracker", "features": ("sensor",)},
                    subentry_type="tracker",
                    title="Tracker",
                    subentry_id=subentry_id,
                )
            }
        ),
        async_on_unload=lambda _func: None,
    )
    rows = _fast_pair_rows()
    coordinator_cls = stub_coordinator_factory(
        snapshot_callback=lambda key, _feature: rows if key == "tracker" else [],
    )
    coordinator = coordinator_cls(hass, cache=SimpleNamespace(entry_id=entry.entry_id))
    coordinator.config_entry = entry
    coordinator.is_device_visible_in_subentry = lambda _key, _dev_id: True
    entry.runtime_data = SimpleNamespace(coordinator=coordinator)
    added: list[Any] = []

    def _add_entities(entities: list[Any], **_kwargs: Any) -> None:
        for entity in entities:
            entity.hass = hass
            added.append(entity)

    await sensor.async_setup_entry(hass, entry, _add_entities)
    await asyncio.sleep(0)

    ours = [entity for entity in added if _FP_ID in str(entity.unique_id)]
    assert ours, "the Fast Pair device got no sensor at all"
    unwanted = (
        sensor.GoogleFindMyBLEBatterySensor,
        sensor.GoogleFindMyPhoneBatterySensor,
        sensor.GoogleFindMyPhoneWifiSensor,
    )
    assert [type(e).__name__ for e in ours if isinstance(e, unwanted)] == []
