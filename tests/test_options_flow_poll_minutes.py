# tests/test_options_flow_poll_minutes.py
"""The forms take the poll interval in whole minutes; storage stays in seconds.

Initial setup (``device_selection``), its reconfigure path and the options step
``settings`` show and validate minutes. A value the user enters is stored as
seconds; a field submitted without input keeps the stored seconds unchanged,
never the minute prefill. Two traps are pinned here: the settings loop must not
fall back to the prefill ``current`` (6 instead of 360), and the reconfigure
fallback must not read the minute prefill of the initial form either.

The doubles are borrowed from the neighbouring files rather than copied: the
options entry and flow from ``tests/test_options_flow_subentries.py``, the
reconfigure world from ``tests/test_config_flow_initial_auth.py``. Stored keys
are spelled out, because they are a contract with installations.
"""

from __future__ import annotations

import inspect
from typing import Any

import pytest
import voluptuous as vol
from homeassistant.helpers import frame

from custom_components.googlefindmy import config_flow
from custom_components.googlefindmy.const import (
    CONF_GOOGLE_EMAIL,
    CONF_OAUTH_TOKEN,
    DATA_AUTH_METHOD,
    TRACKER_SUBENTRY_KEY,
    poll_interval_min_to_s,
    poll_interval_s_to_min,
)
from tests.helpers.config_flow import (
    ConfigEntriesDomainUniqueIdLookupMixin,
    attach_config_entries_flow_manager,
    prepare_flow_hass_config_entries,
    set_config_flow_unique_id,
)
from tests.test_config_flow_initial_auth import _prepare_reconfigure_flow
from tests.test_options_flow_subentries import _build_flow, _EntryStub

_OPT_ACCOUNT = "location_poll_interval"
_OPT_MARKER = "poll_interval_exact"


def _marker(schema: vol.Schema, key: str) -> Any:
    for marker in schema.schema:
        if getattr(marker, "schema", marker) == key:
            return marker
    raise AssertionError(f"field {key!r} not in the form")


def _suggested(result: dict[str, Any], key: str) -> Any:
    """Return the prefill the form shows for ``key``."""
    description = _marker(result["data_schema"], key).description or {}
    return description.get("suggested_value")


def _validates(result: dict[str, Any], key: str, value: object) -> bool:
    """Run the form's own validator on ``value`` for ``key``."""
    schema = result["data_schema"]
    validator = schema.schema[_marker(schema, key)]
    try:
        vol.Schema(validator)(value)
    except vol.Invalid:
        return False
    return True


async def _settings_flow(options: dict[str, Any]) -> Any:
    entry = _EntryStub()
    entry.add_subentry(key=TRACKER_SUBENTRY_KEY, title="Core")
    entry.options = dict(options)
    return await _build_flow(entry)


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


async def create_entry_options(user_input: dict[str, Any]) -> dict[str, Any]:
    """Run the initial ``device_selection`` and return the options it creates."""

    class _ConfigEntries(ConfigEntriesDomainUniqueIdLookupMixin):
        def __init__(self) -> None:
            attach_config_entries_flow_manager(self)

        def async_entries(self, domain: str | None = None) -> list[Any]:
            # No account exists yet, whichever domain is asked for.
            return []

    class _FlowHass:
        def __init__(self) -> None:
            prepare_flow_hass_config_entries(self, _ConfigEntries, frame_module=frame)

    captured: dict[str, Any] = {}

    def _create_entry(
        *, title: str, data: dict[str, Any], options: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        captured["options"] = dict(options or {})
        return {"type": "create_entry", "title": title, "data": data}

    flow = config_flow.ConfigFlow()
    flow.hass = _FlowHass()  # type: ignore[assignment]
    flow.context = {}
    set_config_flow_unique_id(flow, None)
    flow._auth_data = {  # type: ignore[attr-defined]
        CONF_GOOGLE_EMAIL: "minutes@example.com",
        CONF_OAUTH_TOKEN: "aas_et/MINUTES",
        DATA_AUTH_METHOD: config_flow._AUTH_METHOD_INDIVIDUAL,
    }
    flow._available_devices = [("Device", "device-id")]  # type: ignore[attr-defined]
    flow.async_create_entry = _create_entry  # type: ignore[assignment]

    result = await _maybe_await(flow.async_step_device_selection(user_input))
    assert result["type"] == "create_entry"
    return captured["options"]


def test_minutes_helpers() -> None:
    assert poll_interval_s_to_min(301) == 6
    assert poll_interval_s_to_min(360) == 6
    assert poll_interval_min_to_s(6) == 360


@pytest.mark.asyncio
async def test_options_flow_minutes_roundtrip() -> None:
    form = await (await _settings_flow({_OPT_ACCOUNT: 360})).async_step_settings()
    assert form["step_id"] == "settings"
    assert _suggested(form, _OPT_ACCOUNT) == 6
    assert _validates(form, _OPT_ACCOUNT, 5)
    assert _validates(form, _OPT_ACCOUNT, 1440)
    assert not _validates(form, _OPT_ACCOUNT, 4)
    assert not _validates(form, _OPT_ACCOUNT, 1441)

    for minutes, seconds in ((5, 300), (1440, 86400)):
        flow = await _settings_flow({_OPT_ACCOUNT: 360})
        result = await flow.async_step_settings({_OPT_ACCOUNT: minutes})
        assert result["type"] == "create_entry"
        assert result["data"][_OPT_ACCOUNT] == seconds


@pytest.mark.asyncio
async def test_options_flow_untouched_keeps_seconds() -> None:
    flow = await _settings_flow({_OPT_ACCOUNT: 360})

    result = await flow.async_step_settings({})

    assert result["type"] == "create_entry"
    assert result["data"].get(_OPT_ACCOUNT) == 360, (
        "a field submitted without input must keep the stored seconds"
    )


@pytest.mark.asyncio
async def test_options_flow_prefill_of_an_unusable_value_is_the_default() -> None:
    form = await (
        await _settings_flow({_OPT_ACCOUNT: float("nan")})
    ).async_step_settings()

    assert _suggested(form, _OPT_ACCOUNT) == 120
    assert _validates(form, _OPT_ACCOUNT, _suggested(form, _OPT_ACCOUNT))


@pytest.mark.asyncio
async def test_initial_flow_minutes() -> None:
    options = await create_entry_options({_OPT_ACCOUNT: 120})

    assert options[_OPT_ACCOUNT] == 7200
    assert options[_OPT_MARKER] is True


@pytest.mark.asyncio
async def test_initial_flow_form_shows_and_validates_minutes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    flow, _entry, _hass, _sync = _prepare_reconfigure_flow(monkeypatch)
    flow.context = {}
    flow._available_devices = [("Device", "device-id")]  # type: ignore[attr-defined]

    form = await _maybe_await(flow.async_step_device_selection())

    assert form["step_id"] == "device_selection"
    assert _suggested(form, _OPT_ACCOUNT) == 120
    assert _validates(form, _OPT_ACCOUNT, 5)
    assert _validates(form, _OPT_ACCOUNT, 1440)
    assert not _validates(form, _OPT_ACCOUNT, 4)
    assert not _validates(form, _OPT_ACCOUNT, 1441)


async def _reconfigure(
    monkeypatch: pytest.MonkeyPatch, stored: int, user_input: dict[str, Any]
) -> tuple[Any, Any]:
    flow, entry, hass, _sync = _prepare_reconfigure_flow(monkeypatch)
    entry.options[_OPT_ACCOUNT] = stored

    async def _async_reload(_entry_id: str) -> bool:
        return True

    hass.config_entries.async_reload = _async_reload  # type: ignore[assignment]

    form = await flow.async_step_reconfigure()
    flow._auth_data[CONF_OAUTH_TOKEN] = "new-token"
    flow._auth_data[DATA_AUTH_METHOD] = config_flow._AUTH_METHOD_INDIVIDUAL
    prefill = await _maybe_await(flow.async_step_device_selection())
    result = await flow.async_step_device_selection(user_input)
    assert result["type"] == "abort", form
    assert result["reason"] == "reconfigure_successful"
    return prefill, entry


@pytest.mark.asyncio
async def test_reconfigure_minutes_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    prefill, entry = await _reconfigure(monkeypatch, 360, {})
    assert _suggested(prefill, _OPT_ACCOUNT) == 6
    assert entry.options[_OPT_ACCOUNT] == 360, (
        "reconfigure without input must keep the stored seconds"
    )

    _prefill, entry = await _reconfigure(monkeypatch, 360, {_OPT_ACCOUNT: 10})
    assert entry.options[_OPT_ACCOUNT] == 600

    prefill, entry = await _reconfigure(monkeypatch, 3660, {})
    assert _suggested(prefill, _OPT_ACCOUNT) == 61
    assert _validates(prefill, _OPT_ACCOUNT, 61)
    assert entry.options[_OPT_ACCOUNT] == 3660

    _prefill, entry = await _reconfigure(monkeypatch, 3660, {_OPT_ACCOUNT: 61})
    assert entry.options[_OPT_ACCOUNT] == 3660
