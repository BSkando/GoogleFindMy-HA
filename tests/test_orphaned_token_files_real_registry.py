# tests/test_orphaned_token_files_real_registry.py
"""The issue about unused token files in the real issue registry.

The stub world of ``test_orphaned_token_files.py`` cannot show what the user
sees after choosing "ignore": that state lives in Home Assistant's registry and
survives a restart only for an issue that keeps its id. The import technique is
the one of ``test_services_permissions.py``, explained there.
"""

from __future__ import annotations

import importlib
import importlib.util
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Any

import pytest

from tests.helpers import ha_plugin

if (
    importlib.util.find_spec(ha_plugin.PLUGIN) is None
):  # pragma: no cover - optional dependency
    pytest.skip(
        "a Home Assistant pytest plugin is required for the registry test",
        allow_module_level=True,
    )

if TYPE_CHECKING:
    from homeassistant.core import HomeAssistant

DOMAIN = "googlefindmy"
PACKAGE = "custom_components.googlefindmy"
KEPT = "01MAKXR8DW1DJD730MXG6ZYMFY"
UNUSED = "01MAKXR8DW1DJD730MXG6ZYMFZ"
LATER = "79d2cbde93ae4fa79b26cedb8f5550d5"


@pytest.fixture(autouse=True)
def _use_real_ha_modules(use_real_homeassistant_modules: None) -> None:
    """Activate real Home Assistant modules from the central conftest fixture."""


def _fresh_import(
    monkeypatch: pytest.MonkeyPatch, name: str, prefix: str
) -> ModuleType:
    """Import ``name`` freshly; ``monkeypatch`` removes every new key again."""

    def _keys() -> set[str]:
        return {k for k in sys.modules if k == prefix or k.startswith(f"{prefix}.")}

    before = _keys()
    monkeypatch.delitem(sys.modules, name, raising=False)
    parent_name, _, child = name.rpartition(".")
    parent = importlib.import_module(parent_name)
    monkeypatch.setattr(parent, child, getattr(parent, child, None), raising=False)
    module = importlib.import_module(name)
    for key in sorted(_keys() - before):
        created = sys.modules.pop(key)
        monkeypatch.setitem(sys.modules, key, created)
    return module


@pytest.fixture
def scanner(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    """Import the module under test against the real Home Assistant modules."""

    return _fresh_import(monkeypatch, f"{PACKAGE}.orphaned_token_files", PACKAGE)


@pytest.fixture
def ha_common(monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    """Import the plugin's ``common`` against the same Home Assistant modules."""

    return _fresh_import(monkeypatch, ha_plugin.COMMON, ha_plugin.COMMON)


@pytest.fixture
async def hass(ha_common: ModuleType, tmp_path: Path) -> AsyncIterator[HomeAssistant]:
    """Home Assistant on an empty configuration directory."""

    from homeassistant.helpers import frame

    (tmp_path / ".storage").mkdir()
    with ha_common.mock_storage():
        async with ha_common.async_test_home_assistant() as instance:
            frame.async_setup(instance)
            instance.config.config_dir = str(tmp_path)
            yield instance
            await instance.async_stop(force=True)


def _put(hass: HomeAssistant, entry_id: str) -> Path:
    path = Path(hass.config.path(".storage", f"{DOMAIN}_secrets_{entry_id}"))
    path.write_text("x", encoding="utf-8")
    return path


def _issues(hass: HomeAssistant) -> dict[str, Any]:
    from homeassistant.helpers import issue_registry as ir

    return {
        issue_id: issue
        for (domain, issue_id), issue in ir.async_get(hass).issues.items()
        if domain == DOMAIN
    }


@pytest.mark.asyncio
async def test_ignored_issue_survives_restart_and_returns_for_new_files(
    hass: HomeAssistant, ha_common: ModuleType, scanner: ModuleType
) -> None:
    from homeassistant.config_entries import ConfigEntryDisabler
    from homeassistant.helpers import issue_registry as ir

    ha_common.MockConfigEntry(
        domain=DOMAIN, entry_id=KEPT, disabled_by=ConfigEntryDisabler.USER
    ).add_to_hass(hass)
    kept, unused = _put(hass, KEPT), _put(hass, UNUSED)

    await scanner.async_refresh_issue(hass)
    (issue_id,) = _issues(hass)
    ir.async_ignore_issue(hass, DOMAIN, issue_id, True)
    await scanner.async_refresh_issue(hass)
    assert _issues(hass)[issue_id].dismissed_version is not None

    # Restart: loading replaces the issues by what the registry saves of them,
    # which for an issue that is not persistent is little more than "ignored".
    registry = ir.async_get(hass)
    await registry._store.async_save(registry._data_to_save())
    await registry.async_load()
    assert not _issues(hass)[issue_id].active
    await scanner.async_refresh_issue(hass)
    issue = _issues(hass)[issue_id]
    assert issue.active
    assert issue.dismissed_version is not None

    # Another account is being removed: Home Assistant no longer lists it, but its
    # file is still there. A scan now must not cost the user's "ignore".
    going = _put(hass, LATER)
    scanner.async_hold_removed_entry(hass, LATER)
    await scanner.async_refresh_issue(hass)
    going.unlink()
    await scanner.async_refresh_issue(hass, removed_entry_id=LATER)
    assert _issues(hass)[issue_id].dismissed_version is not None

    _put(hass, LATER)
    await scanner.async_refresh_issue(hass)
    ((new_id, new_issue),) = _issues(hass).items()
    assert new_id != issue_id
    assert new_issue.dismissed_version is None

    assert await scanner.async_delete(hass, [kept.name, unused.name]) == (1, 0)
    assert kept.exists()
    assert not unused.exists()
