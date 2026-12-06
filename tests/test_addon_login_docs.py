# tests/test_addon_login_docs.py
"""Keep the add-on documentation consistent with the manifests and the UI.

* The repository URL users add in the add-on store appears identically in
  ``repository.yaml``, ``googlefindmy_login/DOCS.md`` and the root ``README.md``.
* ``DOCS.md`` names the output file, has an "After use" section and quotes the
  UI labels it refers to as they stand in ``strings.json`` (read from there, not
  copied into this test).
* ``DOCS.md`` documents every option of the option schema.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]
ADDON = ROOT / "googlefindmy_login"
STRINGS = ROOT / "custom_components" / "googlefindmy" / "strings.json"
OUTPUT_FILE = "/share/googlefindmy/secrets.json"


def _docs() -> str:
    return (ADDON / "DOCS.md").read_text(encoding="utf-8")


def _strings() -> dict[str, Any]:
    data = json.loads(STRINGS.read_text(encoding="utf-8"))
    assert isinstance(data, dict)
    return data


def _repository_url() -> str:
    data = yaml.safe_load((ROOT / "repository.yaml").read_text(encoding="utf-8"))
    url = data["url"]
    assert isinstance(url, str)
    return url


def test_repository_url_is_the_same_everywhere() -> None:
    url = _repository_url()
    assert f"`{url}`" in _docs()
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    option_c = [line for line in readme.splitlines() if "Option C" in line]
    assert len(option_c) == 1
    assert f"`{url}`" in option_c[0]
    assert "googlefindmy_login/DOCS.md" in option_c[0]


def test_docs_name_the_output_and_the_after_use_steps() -> None:
    docs = _docs()
    assert "## After use" in docs
    assert OUTPUT_FILE in docs


def test_docs_quote_the_ui_labels() -> None:
    strings = _strings()
    watch_label = strings["options"]["step"]["settings"]["data"][
        "secrets_extra_watch_paths"
    ]
    paste_label = strings["config"]["step"]["secrets_json"]["data"]["secrets_json"]
    docs = _docs()
    assert f"**{watch_label}**" in docs
    assert f"**{paste_label}**" in docs


def test_docs_describe_every_option() -> None:
    config = yaml.safe_load((ADDON / "config.yaml").read_text(encoding="utf-8"))
    docs = _docs()
    for option in config["schema"]:
        assert f"| `{option}` |" in docs, option


def test_store_readme_names_the_output() -> None:
    assert OUTPUT_FILE in (ADDON / "README.md").read_text(encoding="utf-8")
