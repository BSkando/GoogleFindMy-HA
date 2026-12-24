# tests/test_config_flow_app_repository.py
"""The dialogs that ask for a ``secrets.json`` link the matching sign-in app.

The app store finds an app only through the repository the user adds, so the
link has to name the repository this integration was installed from. The release
workflow writes it into the HACS ZIP (``tests/test_stamp_version.py``).
"""

from __future__ import annotations

import inspect
import json
from pathlib import Path
from typing import Any

import pytest

from custom_components.googlefindmy import config_flow
from custom_components.googlefindmy.const import CONF_GOOGLE_EMAIL
from script.stamp_version import REPOSITORY_RE
from tests.test_config_flow_reauth_single_key import _build_reauth_flow
from tests.test_options_flow_credentials_cache import (
    _DummyEntry,
    _DummyHass,
    _MemoryCache,
)

INTEGRATION = Path(config_flow.__file__).resolve().parent
FORK = "jleinenbach/GoogleFindMy-HA"
UPSTREAM = "BSkando/GoogleFindMy-HA"
ADD_REPOSITORY = (
    "https://my.home-assistant.io/redirect/supervisor_add_addon_repository/"
    "?repository_url=https%3A%2F%2Fgithub.com%2F"
)
LINKS = {
    FORK: f"[{FORK}]({ADD_REPOSITORY}jleinenbach%2FGoogleFindMy-HA)",
    UPSTREAM: f"[{UPSTREAM}]({ADD_REPOSITORY}BSkando%2FGoogleFindMy-HA)",
}
STEPS = [
    ("config", "secrets_json"),
    ("config", "reauth_confirm"),
    ("options", "credentials"),
]


@pytest.mark.parametrize("source", [FORK, UPSTREAM])
def test_a_known_source_links_only_its_own_repository(source: str) -> None:
    assert config_flow._app_repository_links(source) == LINKS[source]


@pytest.mark.parametrize(
    "source",
    ["", "GoogleFindMy-HA", "a/b/c", "a/b](https://evil.example)", "a/b\n", "a b/c"],
)
def test_an_unknown_source_links_both_and_guesses_none(source: str) -> None:
    both = f"{LINKS[UPSTREAM]} / {LINKS[FORK]}"
    assert config_flow._app_repository_links(source) == both


def test_the_release_and_the_dialogs_accept_the_same_repositories() -> None:
    assert config_flow._REPOSITORY_RE.pattern == REPOSITORY_RE.pattern


async def _form(step: str, monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Open one of the three dialogs without any input."""
    result: Any
    if step == "secrets_json":
        result = await config_flow.ConfigFlow().async_step_secrets_json()
    elif step == "reauth_confirm":
        flow, _entry, _captured = _build_reauth_flow(monkeypatch)
        result = await flow.async_step_reauth_confirm()
    else:
        cache = _MemoryCache()
        entry = _DummyEntry(
            entry_id="entry-1",
            data={CONF_GOOGLE_EMAIL: "user@example.com"},
            cache=cache,
        )
        options = config_flow.OptionsFlowHandler()
        options.hass = _DummyHass(entry, cache)  # type: ignore[assignment]
        options.config_entry = entry  # type: ignore[attr-defined]
        result = await options.async_step_credentials()
    if inspect.isawaitable(result):
        result = await result
    assert isinstance(result, dict)
    return result


@pytest.mark.asyncio
@pytest.mark.parametrize("step", [step for _, step in STEPS])
async def test_each_dialog_fills_the_link_in(
    step: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A placeholder without a value would show the text with its braces."""
    result = await _form(step, monkeypatch)

    assert result["type"] == "form"
    assert result["step_id"] == step
    placeholders = result["description_placeholders"]
    # Nothing is stamped in the repository, so the source is unknown here.
    assert placeholders["app_repository"] == f"{LINKS[UPSTREAM]} / {LINKS[FORK]}"
    assert ("email" in placeholders) is (step == "reauth_confirm")


@pytest.mark.parametrize(
    "path",
    [INTEGRATION / "strings.json", *sorted((INTEGRATION / "translations").glob("*"))],
    ids=lambda path: path.name,
)
def test_every_language_offers_the_link_once_in_each_dialog(path: Path) -> None:
    texts = json.loads(path.read_text(encoding="utf-8"))
    for flow, step in STEPS:
        description = texts[flow]["step"][step]["description"]
        assert description.count("{app_repository}") == 1, step
        assert "github.com" not in description, step
