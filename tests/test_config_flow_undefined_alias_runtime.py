# tests/test_config_flow_undefined_alias_runtime.py
"""``config_flow`` keeps the real subentry flow once the ``UNDEFINED`` aliases are gone.

Home Assistant 2026.12 turned ``UNDEFINED``/``UndefinedType`` in
``homeassistant.helpers.typing`` into deprecated aliases that are removed in
2027.12. ``config_flow.py`` imports ``ConfigSubentryFlow`` in a ``try`` block
whose ``except ImportError`` branch installs a local stand-in. If that ``try``
block also imports the aliases, the removal raises ``ImportError`` there and
every subentry flow silently moves onto the stand-in.

``tests/test_guard_undefined_alias_imports.py`` checks the shape of the source.
This module checks the effect on the installed core: the child
``tests/fixtures/undefined_alias_probe/simulate_removal.py`` deletes the alias
names in a fresh interpreter and imports ``config_flow`` again. That works on
every supported core, so the test fails on the declared floor as well, not only
once the CI runs a core that has the deprecation.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[1]
_PROBE = (
    _REPO_ROOT / "tests" / "fixtures" / "undefined_alias_probe" / "simulate_removal.py"
)


@pytest.fixture(scope="module")
def probe_result() -> dict[str, Any]:
    """Run the removal probe once in a fresh, isolated interpreter."""
    completed = subprocess.run(  # noqa: S603
        [sys.executable, "-I", str(_PROBE), str(_REPO_ROOT)],
        capture_output=True,
        check=False,
        stdin=subprocess.DEVNULL,
        text=True,
        timeout=300,
    )
    if completed.returncode != 0:
        pytest.fail(
            "removal probe crashed instead of reporting a result "
            f"(exit code {completed.returncode}):\n{completed.stderr[-4000:]}"
        )
    lines = completed.stdout.strip().splitlines()
    if not lines:
        pytest.fail(f"removal probe printed nothing:\n{completed.stderr[-4000:]}")
    return json.loads(lines[-1])


def test_alias_removal_keeps_real_subentry_flow(probe_result: dict[str, Any]) -> None:
    """Without the alias names, ``config_flow`` still binds the core flow class."""
    assert "import_error" not in probe_result, probe_result
    assert probe_result["removed"], probe_result
    assert probe_result["fallback_active"] is False, probe_result
    assert probe_result["real"] is True, probe_result


def test_import_logs_no_deprecated_alias_warning(probe_result: dict[str, Any]) -> None:
    """On a core that deprecates the aliases, importing ``config_flow`` logs nothing about them."""
    if not probe_result["aliases_deprecated"]:
        pytest.skip(
            f"Home Assistant {probe_result['ha_version']} does not deprecate "
            "UNDEFINED/UndefinedType yet (deprecation starts with 2026.12)"
        )
    assert probe_result["positive_control_warnings"] >= 1, probe_result
    assert probe_result["alias_warnings"] == 0, probe_result
