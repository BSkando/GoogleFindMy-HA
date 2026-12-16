# tests/helpers/ha_plugin.py
"""Name the installed Home Assistant pytest plugin once for the whole suite.

Home Assistant 2026.11 moved its test harness to ``pytest-homeassistant``. The
declared floor (2025.9.1) only exists in the retired
``pytest-homeassistant-custom-component``, so each CI job installs exactly one
of the two. Tests import the plugin's ``common`` module through this helper
(``from tests.helpers.ha_plugin import MockConfigEntry``) instead of naming a
package.

With both packages installed, pytest would load two plugins that register the
same fixtures. Picking one would hide that broken environment (usually a stale
dependency cache), so importing this module fails instead.
"""

from __future__ import annotations

import importlib.util
from collections.abc import Callable
from importlib.machinery import ModuleSpec
from types import ModuleType
from typing import Any

CURRENT = "pytest_homeassistant"
LEGACY = "pytest_homeassistant_custom_component"


class BothPluginsInstalledError(RuntimeError):
    """Both Home Assistant pytest plugins are importable at the same time."""


def select_plugin(
    find_spec: Callable[[str], ModuleSpec | None] = importlib.util.find_spec,
) -> str | None:
    """Return the module name of the installed plugin, ``None`` without one."""

    current = find_spec(CURRENT) is not None
    legacy = find_spec(LEGACY) is not None
    if current and legacy:
        raise BothPluginsInstalledError(
            f"Both {CURRENT} and {LEGACY} are installed. Keep exactly one: "
            "pytest-homeassistant on Python 3.14.2 and later, "
            "pytest-homeassistant-custom-component for the declared floor. "
            "A stale dependency cache is the usual cause; rebuild the "
            "environment with 'poetry sync --with dev,test'."
        )
    if current:
        return CURRENT
    if legacy:
        return LEGACY
    return None


SELECTED = select_plugin()
AVAILABLE = SELECTED is not None
# Module names for imports and optional-dependency probes. Without a plugin
# they name the current package, so ``find_spec(PLUGIN)`` and
# ``importorskip(PLUGIN)`` find nothing and the module skips, as before.
PLUGIN = SELECTED if SELECTED is not None else CURRENT
COMMON = f"{PLUGIN}.common"


def common() -> ModuleType:
    """Import and return the ``common`` module of the installed plugin.

    One literal ``import`` per plugin instead of ``importlib.import_module``:
    readers, linters and SAST tools see exactly which two modules can load.
    """

    if SELECTED == CURRENT:
        import pytest_homeassistant.common as current_common

        return current_common
    if SELECTED == LEGACY:
        import pytest_homeassistant_custom_component.common as legacy_common

        return legacy_common
    raise ModuleNotFoundError(
        f"Neither {CURRENT} nor {LEGACY} is installed.", name=CURRENT
    )


def __getattr__(name: str) -> Any:
    """Resolve names such as ``MockConfigEntry`` from the plugin's ``common``."""

    if name.startswith("__"):
        raise AttributeError(name)
    return getattr(common(), name)
