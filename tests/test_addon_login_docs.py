# tests/test_addon_login_docs.py
"""Keep the add-on documentation consistent with the manifests and the UI.

* The repository URL users add in the add-on store appears identically in
  ``repository.yaml``, ``googlefindmy_login/DOCS.md`` and the root ``README.md``.
* Every guide that names the app repository names both, the one of the stable and
  the one of the development version, each with its button.
* ``DOCS.md`` names the output file, has an "After use" section and quotes the
  UI label it refers to as it stands in ``strings.json`` (read from there, not
  copied into this test).
* ``DOCS.md`` says the integration picks the output up by itself and no longer
  sends users to the extra watch path option, which now repeats a default.
* The ``Secrets watcher`` item of the root ``README.md`` names every default
  watch path of ``discovery._default_watch_paths``.
* ``DOCS.md`` documents every option of the option schema.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any
from urllib.parse import quote

import pytest
import yaml

from custom_components.googlefindmy import discovery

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


REPOSITORIES = ("BSkando/GoogleFindMy-HA", "jleinenbach/GoogleFindMy-HA")


def _readme_paragraph(start: str) -> str:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    (paragraph,) = [line for line in readme.splitlines() if line.startswith(start)]
    return paragraph


@pytest.mark.parametrize("repository", REPOSITORIES)
def test_every_guide_names_the_repository_of_either_version(repository: str) -> None:
    """The app has to come from where the integration came from."""
    guides = {
        "sign-in app": _readme_paragraph("**Sign-in app for Home Assistant OS"),
        "option C": _readme_paragraph("**Option C"),
        "login docs": _docs(),
        "sign-in docs": (ROOT / "googlefindmy_signin" / "DOCS.md").read_text(
            encoding="utf-8"
        ),
    }
    for name, text in guides.items():
        assert f"`https://github.com/{repository}`" in text, name
        assert "you installed the integration from" in text, name


@pytest.mark.parametrize("repository", REPOSITORIES)
@pytest.mark.parametrize(
    "guide", ["README.md", "googlefindmy_login/DOCS.md", "googlefindmy_signin/DOCS.md"]
)
def test_every_guide_has_the_button_of_either_version(
    guide: str, repository: str
) -> None:
    address = quote(f"https://github.com/{repository}", safe="")
    text = (ROOT / guide).read_text(encoding="utf-8")
    assert text.count(f"?repository_url={address})") == 1


@pytest.mark.parametrize("app", ["googlefindmy_login", "googlefindmy_signin"])
def test_the_steps_by_hand_prefer_no_repository(app: str) -> None:
    """They come after the table and must not name only one of the two."""
    docs = (ROOT / app / "DOCS.md").read_text(encoding="utf-8")
    steps = docs.split("Without it:\n", 1)[1].split("\n## ", 1)[0]
    assert "from the table above" in steps
    assert "github.com" not in steps


def test_docs_name_the_output_and_the_after_use_steps() -> None:
    docs = _docs()
    assert "## After use" in docs
    assert OUTPUT_FILE in docs


def test_docs_quote_the_ui_labels() -> None:
    strings = _strings()
    paste_label = strings["config"]["step"]["secrets_json"]["data"]["secrets_json"]
    assert f"**{paste_label}**" in _docs()


def test_docs_describe_the_automatic_import() -> None:
    """The output is a default watch path; the extra path advice is gone."""

    strings = _strings()
    watch_label = strings["options"]["step"]["settings"]["data"][
        "secrets_extra_watch_paths"
    ]
    docs = _docs()
    assert discovery.ADDON_SHARE_SECRETS_PATH == Path(OUTPUT_FILE)
    assert "watches `/share/googlefindmy/secrets.json` by itself" in docs
    assert "After the import the integration deletes the file." in docs
    assert watch_label not in docs


def _readme_watcher_item() -> str:
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    items = [
        line
        for line in readme.splitlines()
        if line.startswith("- **Secrets watcher (automatic pickup):**")
    ]
    assert len(items) == 1
    return items[0]


def test_readme_watcher_item_names_every_default_watch_path() -> None:
    """Each default path appears in the watcher item, not just anywhere."""

    item = _readme_watcher_item()
    integration = Path(discovery.__file__).resolve().parent
    for path in discovery._default_watch_paths():
        if integration in path.parents:
            shown = path.relative_to(integration).as_posix()
        else:
            shown = path.as_posix()
        assert f"`{shown}`" in item, shown


def test_docs_describe_every_option() -> None:
    config = yaml.safe_load((ADDON / "config.yaml").read_text(encoding="utf-8"))
    docs = _docs()
    for option in config["schema"]:
        assert f"| `{option}` |" in docs, option


def test_store_readme_names_the_output() -> None:
    assert OUTPUT_FILE in (ADDON / "README.md").read_text(encoding="utf-8")
