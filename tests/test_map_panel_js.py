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

from custom_components.googlefindmy import const, map_links, map_view, map_websocket
from custom_components.googlefindmy.map_i18n import SHARE_LABELS

_ROOT = Path(__file__).resolve().parents[1]
_MODULE = (
    _ROOT / "custom_components/googlefindmy/frontend/googlefindmy-map-panel.js"
).read_text(encoding="utf-8")


@pytest.mark.parametrize("name", ["bridge", "share"])
def test_the_panel_module_behaves(name: str) -> None:
    node = shutil.which("node")
    if node is None:
        pytest.skip("node is not installed")
    result = subprocess.run(  # noqa: S603 - fixed arguments
        [node, "--test", str(_ROOT / "tests" / f"test_map_panel_{name}.mjs")],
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
    assert f"const LINK_DAYS = {list(map_websocket.LINK_DAYS)};" in _MODULE
    assert f"const NAME_MAX_LENGTH = {map_links.NAME_MAX_LENGTH};" in _MODULE
    commands = set(re.findall(r'"(googlefindmy/map/[\w/]+)"', _MODULE))
    server = Path(map_websocket.__file__).read_text(encoding="utf-8")
    assert commands == set(re.findall(r'"(googlefindmy/map/[\w/]+)"', server))
    asked = set(
        re.findall(
            r"gfmyAskPanel\('([\w-]+)'",
            Path(map_view.__file__).read_text(encoding="utf-8"),
        )
    )
    assert asked == set(re.findall(r'case "gfmy-map:([\w-]+)"', _MODULE))


def test_the_dialog_uses_every_label_and_no_other() -> None:
    """The keys are the quoted words of the module; a missing one breaks it."""

    dialog = _MODULE[_MODULE.index("export class ShareDialog") :]
    words = set(re.findall(r'"([a-z_]+)"', dialog)) | {"share"}
    known = set(SHARE_LABELS["en"])
    assert known <= words
    used = set(re.findall(r'_text\("(\w+)"', dialog))
    assert used <= known | {"unknown_device"}
