# tests/test_map_panel_js.py
"""Run the behaviour tests of the map panel module with node.

The module is plain JavaScript without a build step, so node's own test runner
is enough. The CI runners have node; without it the test is skipped.
"""

from __future__ import annotations

import re
import shutil
import subprocess
from pathlib import Path

import pytest

from custom_components.googlefindmy import const, map_view

_ROOT = Path(__file__).resolve().parents[1]
_MODULE = (
    _ROOT / "custom_components/googlefindmy/frontend/googlefindmy-map-panel.js"
).read_text(encoding="utf-8")


def test_the_panel_module_behaves() -> None:
    node = shutil.which("node")
    if node is None:
        pytest.skip("node is not installed")
    result = subprocess.run(  # noqa: S603 - fixed arguments
        [node, "--test", str(_ROOT / "tests" / "test_map_panel_bridge.mjs")],
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_the_module_and_the_server_name_the_same_things() -> None:
    """Both sides repeat these names; a change on one side breaks the map."""

    assert f'const URL_PATH = "{const.MAP_PANEL_URL_PATH}";' in _MODULE
    assert f'const NONCE_HEADER = "{map_view._MAP_NONCE_HEADER}";' in _MODULE
    asked = set(
        re.findall(
            r"gfmyAskPanel\('([\w-]+)'",
            Path(map_view.__file__).read_text(encoding="utf-8"),
        )
    )
    assert asked == set(re.findall(r'case "gfmy-map:([\w-]+)"', _MODULE))
