# tests/fixtures/undefined_alias_probe/simulate_removal.py
"""Simulate the Core 2027.12 removal of ``UNDEFINED``/``UndefinedType``.

Usage: ``python -I simulate_removal.py <repository root>``

Works on every supported core, also on cores that still define the plain names:

1. import ``homeassistant.config_entries`` and the integration package first, so
   that Core modules which still import ``UNDEFINED`` themselves (for example
   ``homeassistant/helpers/entity_platform.py`` before 2026.12) are already
   loaded; deleting the names before this step breaks Home Assistant's own
   imports with and without any fix in this repository;
2. import ``config_flow`` once on the unmodified core and count the warnings
   that report a deprecated alias (only cores from 2026.12 on emit them);
3. drop ``config_flow`` from ``sys.modules`` and delete ``UNDEFINED``,
   ``UndefinedType`` and their ``_DEPRECATED_`` forms from
   ``homeassistant.helpers.typing``, whichever exist on this core;
4. import ``config_flow`` again and report which subentry flow class it bound.

The result is one JSON line on stdout. An ``ImportError`` in step 4 is reported
as ``import_error`` with exit code 0, so the caller can tell a failing
assertion from a broken child.
"""

from __future__ import annotations

import json
import logging
import sys

_ALIASES = ("UNDEFINED", "UndefinedType")
_CONFIG_FLOW = "custom_components.googlefindmy.config_flow"


class _AliasWarnings(logging.Handler):
    """Count warning records that report the use of a deprecated alias."""

    def __init__(self) -> None:
        super().__init__(level=logging.WARNING)
        self.count = 0

    def emit(self, record: logging.LogRecord) -> None:
        message = record.getMessage()
        if "deprecated" in message and any(name in message for name in _ALIASES):
            self.count += 1


def main(repo_root: str) -> dict[str, object]:
    sys.path.insert(0, repo_root)
    handler = _AliasWarnings()
    logging.getLogger().addHandler(handler)

    import homeassistant.const as ha_const  # noqa: PLC0415
    import homeassistant.helpers.typing as ha_typing  # noqa: PLC0415
    from homeassistant import config_entries  # noqa: PLC0415

    import custom_components.googlefindmy  # noqa: F401, PLC0415

    aliases_deprecated = any(
        f"_DEPRECATED_{name}" in ha_typing.__dict__ for name in _ALIASES
    )
    __import__(_CONFIG_FLOW)
    alias_warnings = handler.count

    sys.modules.pop(_CONFIG_FLOW, None)
    removed = []
    for name in (*_ALIASES, *(f"_DEPRECATED_{name}" for name in _ALIASES)):
        if name in ha_typing.__dict__:
            del ha_typing.__dict__[name]
            removed.append(name)

    result: dict[str, object] = {
        "ha_version": ha_const.__version__,
        "aliases_deprecated": aliases_deprecated,
        "alias_warnings": alias_warnings,
        "removed": removed,
    }
    try:
        config_flow = __import__(_CONFIG_FLOW, fromlist=["ConfigSubentryFlow"])
    except ImportError as err:
        result["import_error"] = str(err)
        return result
    result["fallback_active"] = (
        config_flow._FALLBACK_CONFIG_SUBENTRY_FLOW is not None  # noqa: SLF001
    )
    result["real"] = config_flow.ConfigSubentryFlow is config_entries.ConfigSubentryFlow
    return result


if __name__ == "__main__":
    print(json.dumps(main(sys.argv[1])))
