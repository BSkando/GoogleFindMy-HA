# tests/test_local_eid_resolution_services.py
"""Actions, diagnostics and platforms while local EID resolution is switched off.

The actions name the option only when the resolver is missing *and* no counted
entry has the option on. Everything else keeps its earlier behaviour. The
harnesses are those of the neighbouring files for each action and platform.
"""

from __future__ import annotations

import logging
import sys
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest
from homeassistant.config_entries import ConfigEntryState
from homeassistant.exceptions import ServiceValidationError

from custom_components.googlefindmy import binary_sensor, diagnostics, services
from custom_components.googlefindmy.beacon_actions import BeaconKeys
from custom_components.googlefindmy.const import DATA_EID_RESOLVER, DOMAIN
from tests import test_ble_battery_sensor_setup as battery
from tests import test_services_check_device_keys as check
from tests import test_services_read_beacon_state as beacon
from tests import test_services_recover_beacon_clock as recover
from tests import test_uwt_mode_binary_sensor_setup as uwt
from tests.test_diagnostics_p1_per_device import (
    _patch_registries,
    _PerDeviceCoordinator,
)

KEY = "local_eid_resolution_enabled"

pytestmark = pytest.mark.asyncio


def _set(hass: Any, *, on: bool, state: ConfigEntryState | None = None) -> None:
    """Put the only entry into ``state`` (LOADED) with the option ``on``."""
    entry = hass.config_entries.async_entries(DOMAIN)[0]
    entry.options = {KEY: on}
    entry.state = state or ConfigEntryState.LOADED


class _KeyResolver:
    async def _normalize_identities(self, *_args: Any, **_kwargs: Any) -> list[Any]:
        return [SimpleNamespace(identity_key=beacon.EIK)]


async def _read_beacon(
    monkeypatch: pytest.MonkeyPatch, *, on: bool, resolver: bool
) -> Any:
    """Call ``read_beacon_state`` with the real key lookup."""
    real_keys = services._async_beacon_keys
    harness = beacon._Harness(monkeypatch)
    monkeypatch.setattr(services, "_async_beacon_keys", real_keys)
    coordinator = harness.hass.data[DOMAIN]["entries"]["entry-1"].coordinator
    coordinator.get_active_device_identities = lambda: [
        SimpleNamespace(
            canonical_id=f"account:{beacon.DEVICE_ID}",
            identity_key=None,
            encrypted_account_key=None,
        )
    ]
    if resolver:
        harness.hass.data[DOMAIN][DATA_EID_RESOLVER] = _KeyResolver()
    _set(harness.hass, on=on)
    await harness.register()
    await harness.handler(harness.call())
    keys: BeaconKeys = harness.probe_calls[0]["keys"]
    return keys.eik


async def _recover_clock(
    monkeypatch: pytest.MonkeyPatch, *, on: bool, resolver: bool
) -> Any:
    harness = recover._Harness(monkeypatch)
    if not resolver:
        del harness.hass.data[DOMAIN][DATA_EID_RESOLVER]
    _set(harness.hass, on=on)
    await harness.register()
    return await harness.handler(harness.call())


async def test_read_beacon_state_names_the_switch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without this the user would look for a missing key."""
    with pytest.raises(ServiceValidationError) as info:
        await _read_beacon(monkeypatch, on=False, resolver=False)
    assert info.value.translation_key == "local_eid_resolution_disabled"


async def test_recover_beacon_clock_names_the_switch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The search needs the resolver, and the option is why it is missing."""
    with pytest.raises(ServiceValidationError) as info:
        await _recover_clock(monkeypatch, on=False, resolver=False)
    assert info.value.translation_key == "local_eid_resolution_disabled"


@pytest.mark.parametrize("action", [_read_beacon, _recover_clock])
async def test_missing_resolver_with_active_resolution_keeps_old_error(
    monkeypatch: pytest.MonkeyPatch, action: Any
) -> None:
    """Switched on, a missing resolver has another cause."""
    with pytest.raises(ServiceValidationError) as info:
        await action(monkeypatch, on=True, resolver=False)
    assert info.value.translation_key == "beacon_keys_unavailable"


async def test_resolver_still_present_after_option_saved_keeps_working(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Between saving the option and the reload both actions still work."""
    assert await _read_beacon(monkeypatch, on=False, resolver=True) == beacon.EIK
    with monkeypatch.context() as patch:
        assert "result" in await _recover_clock(patch, on=False, resolver=True)


@pytest.mark.parametrize("on", [False, True])
async def test_check_device_keys_reports_resolution_state(
    monkeypatch: pytest.MonkeyPatch, on: bool
) -> None:
    """The check stays a report; the field explains an empty resolver part."""
    harness = check._Harness(monkeypatch)
    if not on:
        del harness.hass.data[DOMAIN][DATA_EID_RESOLVER]
    _set(harness.hass, on=on)
    await harness.register()
    report = await harness.handler(harness.call())
    assert report["resolver"]["local_eid_resolution_active"] is on
    assert bool(report["resolver"]["identity_keys"]) is on


def _diagnostics_hass(
    monkeypatch: pytest.MonkeyPatch, *, scanners: int | None, resolver: bool
) -> tuple[SimpleNamespace, SimpleNamespace]:
    """Build hass and one entry; ``scanners=None`` leaves bluetooth unloaded."""
    _patch_registries(monkeypatch)
    entry = battery.make_config_entry(
        entry_id="entry-secret-id",
        runtime_data=SimpleNamespace(coordinator=_PerDeviceCoordinator(data=[])),
    )
    module = ModuleType("homeassistant.components.bluetooth")

    def _count(_hass: Any, connectable: bool = True) -> int:
        assert connectable is False
        assert scanners is not None
        return scanners

    module.async_scanner_count = _count  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, module.__name__, module)
    monkeypatch.setattr(
        sys.modules["homeassistant.components"], "bluetooth", module, raising=False
    )
    hass = SimpleNamespace(
        data={DOMAIN: {DATA_EID_RESOLVER: object()} if resolver else {}},
        config=SimpleNamespace(components=set() if scanners is None else {"bluetooth"}),
        config_entries=SimpleNamespace(async_entries=lambda _domain=None: [entry]),
    )
    return hass, entry


@pytest.mark.parametrize(
    ("on", "state", "resolver", "scanners", "expected"),
    [
        (True, "LOADED", True, 3, (True, True, True, 3)),
        (False, "LOADED", False, 0, (False, False, False, 0)),
        (False, "LOADED", True, None, (False, False, True, None)),
        # The only account waits for its next attempt: nothing is counted.
        (False, "SETUP_RETRY", False, None, (False, True, False, None)),
    ],
)
async def test_diagnostics_reports_switch_effective_state_and_scanners(
    monkeypatch: pytest.MonkeyPatch,
    on: bool,
    state: str,
    resolver: bool,
    scanners: int | None,
    expected: tuple[bool, bool, bool, int | None],
) -> None:
    """Option, effect, resolver and scanner count are four separate facts."""
    hass, entry = _diagnostics_hass(monkeypatch, scanners=scanners, resolver=resolver)
    _set(hass, on=on, state=getattr(ConfigEntryState, state))
    payload = await diagnostics.async_get_config_entry_diagnostics(hass, entry)
    config = payload["config"]
    assert (
        config["local_eid_resolution_enabled"],
        config["local_eid_resolution_active"],
        config["local_eid_resolver_present"],
        config["bluetooth_scanner_count"],
    ) == expected


async def test_diagnostics_fields_carry_no_identifier(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Dumps are pasted into public issues: only truth values and a count."""
    hass, entry = _diagnostics_hass(monkeypatch, scanners=2, resolver=True)
    block = diagnostics._local_eid_resolution_block(hass, entry)
    assert len(block) == 4
    assert {type(value) for value in block.values()} <= {bool, int, type(None)}


async def test_smoke_setup_platforms_and_diagnostics_when_disabled(
    monkeypatch: pytest.MonkeyPatch,
    stub_coordinator_factory: Any,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The two platforms that read the resolver and the dump work without it.

    Each platform sets up with one tracker whose Bluetooth entity is already
    registered, so the entity exists and its state is read without a resolver.
    """
    caplog.set_level(logging.WARNING)
    sensors = battery._Harness(
        stub_coordinator_factory, devices_by_key=battery._one_device(), resolver=None
    )
    uid = battery._ble_uid(battery.TRACKER_SUBENTRY_ID, battery.DEV_ID)
    sensors.register("sensor.tag_ble_battery", uid, battery.TRACKER_SUBENTRY_ID)
    binaries = uwt._Harness(
        stub_coordinator_factory, devices_by_key=uwt._one_device(), resolver=None
    )
    uid = uwt._uwt_uid(uwt.TRACKER_SUBENTRY_ID, uwt.DEV_ID)
    binaries.register("binary_sensor.tag_uwt_mode", uid, uwt.TRACKER_SUBENTRY_ID)
    for harness in (sensors, binaries):
        harness.entry.options = {KEY: False}
        harness.hass.data[DOMAIN] = {}
        await harness.setup()
        await harness.fire_listeners()

    (level, _), *_ = sensors.battery()
    assert level.native_value is None
    (mode,) = [
        entity
        for entity, _ in binaries.added
        if isinstance(entity, binary_sensor.GoogleFindMyUWTModeSensor)
    ]
    assert mode.is_on is None

    hass, entry = _diagnostics_hass(monkeypatch, scanners=None, resolver=False)
    _set(hass, on=False)
    payload = await diagnostics.async_get_config_entry_diagnostics(hass, entry)
    assert payload["fmdn_component_flags"] == []
    assert [r for r in caplog.records if r.exc_info] == []
