# tests/test_ha_plugin_selection.py
"""The suite runs with exactly one Home Assistant pytest plugin.

``tests/helpers/ha_plugin.py`` picks ``pytest-homeassistant`` or the retired
``pytest-homeassistant-custom-component`` (declared floor) and refuses an
environment that carries both, because pytest would then load two plugins
with the same fixtures.
"""

from __future__ import annotations

from collections.abc import Callable
from importlib.machinery import ModuleSpec
from types import ModuleType

import pytest

from tests.helpers import ha_plugin


def _installed(*names: str) -> Callable[[str], ModuleSpec | None]:
    def _find_spec(name: str) -> ModuleSpec | None:
        return ModuleSpec(name, None) if name in names else None

    return _find_spec


def test_current_plugin_alone_is_selected() -> None:
    assert (
        ha_plugin.select_plugin(_installed(ha_plugin.CURRENT)) == "pytest_homeassistant"
    )


def test_legacy_plugin_alone_is_selected() -> None:
    assert (
        ha_plugin.select_plugin(_installed(ha_plugin.LEGACY))
        == "pytest_homeassistant_custom_component"
    )


def test_both_plugins_stop_the_run() -> None:
    with pytest.raises(ha_plugin.BothPluginsInstalledError) as excinfo:
        ha_plugin.select_plugin(_installed(ha_plugin.CURRENT, ha_plugin.LEGACY))
    message = str(excinfo.value)
    assert ha_plugin.CURRENT in message
    assert ha_plugin.LEGACY in message
    assert "poetry sync --with dev,test" in message


def test_no_plugin_selects_none() -> None:
    assert ha_plugin.select_plugin(_installed()) is None


def test_common_without_plugin_names_both_packages(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ha_plugin, "SELECTED", None)
    with pytest.raises(ModuleNotFoundError) as excinfo:
        ha_plugin.common()
    assert ha_plugin.CURRENT in str(excinfo.value)
    assert ha_plugin.LEGACY in str(excinfo.value)


def test_selection_matches_this_environment() -> None:
    """The module-level choice is the one ``select_plugin`` makes here."""

    assert ha_plugin.SELECTED == ha_plugin.select_plugin()
    assert ha_plugin.AVAILABLE is (ha_plugin.SELECTED is not None)
    if ha_plugin.AVAILABLE:
        assert ha_plugin.PLUGIN == ha_plugin.SELECTED
        assert ha_plugin.common().__name__ == ha_plugin.COMMON
        assert ha_plugin.MockConfigEntry is ha_plugin.common().MockConfigEntry


@pytest.mark.skipif(not ha_plugin.AVAILABLE, reason="needs the plugin")
def test_only_the_home_assistant_plugin_provides_the_http_client(
    pytestconfig: pytest.Config,
) -> None:
    """``pytest-aiohttp`` brings a second ``aiohttp_client`` fixture.

    Its version freezes the router of the app. With both loaded, the order of the
    installed packages decides on the declared floor which one a test gets.
    """

    providers = [
        plugin.__name__
        for plugin in pytestconfig.pluginmanager.get_plugins()
        if isinstance(plugin, ModuleType) and "aiohttp_client" in vars(plugin)
    ]
    assert providers == [f"{ha_plugin.PLUGIN}.plugins"]


def test_dunder_lookups_do_not_import_the_plugin() -> None:
    with pytest.raises(AttributeError):
        ha_plugin.__getattr__("__wrapped__")


def test_names_without_plugin_point_at_the_current_package(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Optional-dependency probes on ``PLUGIN`` find nothing without a plugin."""

    import importlib

    import tests.helpers.ha_plugin as module

    monkeypatch.setattr("importlib.util.find_spec", lambda name, package=None: None)
    try:
        reloaded = importlib.reload(module)
        assert reloaded.SELECTED is None
        assert reloaded.AVAILABLE is False
        assert reloaded.PLUGIN == "pytest_homeassistant"
        assert reloaded.COMMON == "pytest_homeassistant.common"
    finally:
        monkeypatch.undo()
        importlib.reload(module)
