# tests/test_options_flow_local_eid_resolution.py
"""The settings form offers the local EID resolution switch; one reader decides.

The option ``local_eid_resolution_enabled`` is stored per config entry and is on
by default, for new entries and for entries written before it existed. The form
tests use the options-flow doubles of the neighbouring files. The tests of the
reader run against the real ``cv.boolean``: the stub in ``tests/conftest.py``
repeats its spellings, and a test against the stub would only check the stub.
"""

from __future__ import annotations

import importlib
import sys
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from custom_components.googlefindmy import config_flow, const
from tests.helpers.config_entries_stub import make_config_entry
from tests.test_options_flow_subentries import (
    _build_flow,
    _EntryStub,
    _latch_is_free,
)

KEY = "local_eid_resolution_enabled"
MODULE = "custom_components.googlefindmy.local_eid_resolution"


def _entry(
    options: dict[str, Any] | None = None, data: dict[str, Any] | None = None
) -> SimpleNamespace:
    """Build the part of a config entry the reader looks at."""
    return make_config_entry(options=options or {}, data=data or {})


@pytest.fixture
def real_reader(
    use_real_homeassistant_modules: None, monkeypatch: pytest.MonkeyPatch
) -> ModuleType:
    """Import the reader afresh, bound to the real ``config_validation``."""
    package = importlib.import_module("custom_components.googlefindmy")
    monkeypatch.setattr(package, "local_eid_resolution", None, raising=False)
    monkeypatch.delitem(sys.modules, MODULE, raising=False)
    module = importlib.import_module(MODULE)
    created = sys.modules.pop(MODULE)
    monkeypatch.setitem(sys.modules, MODULE, created)
    # Positive control: the real validator, not the stub of conftest.py.
    assert module.cv.boolean.__module__ == "homeassistant.helpers.config_validation"
    return module


@pytest.mark.asyncio
async def test_settings_form_offers_switch_with_default_true() -> None:
    """An entry without the option sees the switch, suggested as on."""
    flow = await _build_flow(_EntryStub())

    result = await flow.async_step_settings()

    marker = next(m for m in result["data_schema"].schema if str(m) == KEY)
    assert marker.description == {"suggested_value": True}
    assert result["data_schema"].schema[marker] is bool
    assert const.DEFAULT_OPTIONS[KEY] is True
    assert KEY in const.OPTION_KEYS
    assert const.CONFIG_FIELDS[KEY] == {"type": "bool"}


@pytest.mark.asyncio
async def test_settings_change_schedules_reload() -> None:
    """Switching off is stored and owes one reload; the form then shows it."""
    entry = _EntryStub()
    flow = await _build_flow(entry)

    result = await flow.async_step_settings({KEY: False})

    assert result["type"] == "create_entry"
    assert result["data"][KEY] is False
    assert flow.hass.config_entries.scheduled_reloads == [entry.entry_id]  # type: ignore[attr-defined]
    assert not _latch_is_free(flow.hass, entry.entry_id)

    entry.options = dict(result["data"])
    shown = await (await _build_flow(entry)).async_step_settings()
    marker = next(m for m in shown["data_schema"].schema if str(m) == KEY)
    assert marker.description == {"suggested_value": False}


def test_entry_without_key_reads_enabled(real_reader: ModuleType) -> None:
    """Nothing changes for an entry that never saw the option."""
    assert real_reader._is_local_eid_resolution_enabled_for_entry(_entry()) is True


def test_option_read_falls_back_to_entry_data(real_reader: ModuleType) -> None:
    """``options`` win; ``data`` is read only when they lack the key."""
    read = real_reader._is_local_eid_resolution_enabled_for_entry
    assert read(_entry(data={KEY: False})) is False
    assert read(_entry(options={KEY: True}, data={KEY: False})) is True


@pytest.mark.parametrize(
    ("raw", "expected"),
    [("false", False), ("off", False), (0, False), ("true", True), (1, True)],
)
def test_non_bool_option_coerced(
    real_reader: ModuleType, raw: object, expected: bool
) -> None:
    """A stored string is read by its meaning, not by its truthiness."""
    read = real_reader._is_local_eid_resolution_enabled_for_entry
    assert read(_entry(options={KEY: raw})) is expected


@pytest.mark.parametrize("raw", [None, "foo", []])
def test_invalid_option_falls_back_to_enabled(
    real_reader: ModuleType, raw: object
) -> None:
    """An unreadable value keeps the feature on instead of failing the setup."""
    read = real_reader._is_local_eid_resolution_enabled_for_entry
    assert read(_entry(options={KEY: raw})) is True


@pytest.mark.asyncio
async def test_reconfigure_keeps_switched_off_option(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Reconfiguring the account leaves the stored switch alone.

    The setup form does not offer the switch, and reconfigure overlays only the
    fields of that form on the stored options. Offered there without its stored
    value, a reconfigure would switch the resolution back on.
    """
    email = "user@example.com"
    entry = make_config_entry(
        entry_id="entry-reconfigure",
        unique_id=email,
        title=email,
        data={
            const.CONF_GOOGLE_EMAIL: email,
            const.CONF_OAUTH_TOKEN: "token",
            const.DATA_AUTH_METHOD: config_flow._AUTH_METHOD_INDIVIDUAL,
        },
        options={KEY: False, const.OPT_MAP_VIEW_ENABLED: False},
    )
    updates: list[dict[str, Any]] = []
    manager = SimpleNamespace(
        async_get_entry=lambda entry_id: entry if entry_id == entry.entry_id else None,
        async_update_entry=lambda _entry, **kwargs: updates.append(kwargs),
    )
    flow = config_flow.ConfigFlow()
    flow.hass = SimpleNamespace(config_entries=manager, data={})  # type: ignore[assignment]
    flow.context = {
        "entry_id": entry.entry_id,
        "is_reconfigure": True,
        "reconfigure_options": dict(entry.options),
    }
    flow._auth_data = dict(entry.data)
    flow._available_devices = [("Keys", "device-1")]

    async def _nothing(*_args: Any, **_kwargs: Any) -> None:
        return None

    for name in (
        "_async_prepare_account_context",
        "_async_trigger_core_subentry_repair",
        "_async_sync_feature_subentries",
        "_async_cleanup_stale_subentries",
        "_async_reload_entry_after_reconfigure",
    ):
        monkeypatch.setattr(flow, name, _nothing)
    monkeypatch.setattr(flow, "_reset_reconfigure_subentry_context", lambda _entry: {})

    result = await flow.async_step_device_selection({const.OPT_MAP_VIEW_ENABLED: True})

    assert result["type"] == "abort"
    assert result["reason"] == "reconfigure_successful"
    assert len(updates) == 1
    # Positive control: a field of the form is written.
    assert updates[0]["options"][const.OPT_MAP_VIEW_ENABLED] is True
    assert updates[0]["options"][KEY] is False
