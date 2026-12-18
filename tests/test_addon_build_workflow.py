# tests/test_addon_build_workflow.py
"""Pin the shape of ``.github/workflows/addon-build.yml``.

The workflow builds the Home Assistant add-on ``googlefindmy_login`` and runs a
start smoke test. It is meant to stay a build check: it never pushes an image,
never logs in to a registry, reads no repository secret, holds only
``contents: read`` and is not bound to an environment (so it is not gated, see
the list of ungated workflows in ``AGENTS.md``). Its path filters must cover
every build input, or a change to one of them would skip the build. The smoke
test waits for a heading printed by ``Auth/auth_flow.py``; the last test keeps
both in step.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "addon-build.yml"
AUTH_FLOW = ROOT / "custom_components" / "googlefindmy" / "Auth" / "auth_flow.py"

REQUIRED_PATHS = {
    "googlefindmy_login/**",
    "repository.yaml",
    "custom_components/googlefindmy/requirements.txt",
    "custom_components/googlefindmy/docker-login/**",
    ".github/workflows/addon-build.yml",
}


def _text() -> str:
    return WORKFLOW.read_text(encoding="utf-8")


def _workflow() -> dict[Any, Any]:
    data = yaml.safe_load(_text())
    assert isinstance(data, dict)
    return data


def _triggers() -> dict[str, Any]:
    data = _workflow()
    # PyYAML reads the bare key ``on`` as the boolean True.
    triggers = data.get("on", data.get(True))
    assert isinstance(triggers, dict)
    return triggers


def test_workflow_never_pushes_or_reads_secrets() -> None:
    text = _text()
    assert not re.search(r"docker\s+(push|login)", text)
    # ``secrets.json`` is the bundle file the smoke test inspects, not a secret.
    assert not re.search(r"\bsecrets\.(?!json\b)", text)
    assert "secrets: inherit" not in text
    assert "docker/login-action" not in text
    assert "docker/build-push-action" not in text


def test_permissions_are_read_only() -> None:
    data = _workflow()
    assert data["permissions"] == {"contents": "read"}
    for name, job in data["jobs"].items():
        assert job.get("permissions") in (None, {"contents": "read"}), name


def test_path_filters_cover_every_build_input() -> None:
    triggers = _triggers()
    assert set(triggers) == {"pull_request", "push", "workflow_dispatch"}
    assert triggers["push"]["branches"] == ["main"]
    for event in ("pull_request", "push"):
        assert set(triggers[event]["paths"]) == REQUIRED_PATHS, event


def test_no_environment_and_every_job_has_a_timeout() -> None:
    for name, job in _workflow()["jobs"].items():
        assert "environment" not in job, name
        assert isinstance(job.get("timeout-minutes"), int), name


def test_both_architectures_are_built() -> None:
    job = _workflow()["jobs"]["build"]
    include = job["strategy"]["matrix"]["include"]
    assert {(entry["arch"], entry["runner"]) for entry in include} == {
        ("amd64", "ubuntu-latest"),
        ("aarch64", "ubuntu-24.04-arm"),
    }


def test_checkout_does_not_keep_the_token() -> None:
    steps = _workflow()["jobs"]["build"]["steps"]
    checkouts = [
        step
        for step in steps
        if str(step.get("uses", "")).startswith("actions/checkout@")
    ]
    assert len(checkouts) == 1
    assert checkouts[0]["with"]["persist-credentials"] is False


def test_smoke_line_matches_the_sign_in_heading() -> None:
    smoke_line = _workflow()["jobs"]["build"]["env"]["SMOKE_LINE"]
    assert f'heading="{smoke_line}"' in AUTH_FLOW.read_text(encoding="utf-8")


def test_smoke_test_expects_no_bundle_before_the_sign_in() -> None:
    """The add-on must not leave a file the integration would pick up."""
    steps = _workflow()["jobs"]["build"]["steps"]
    script = next(
        step["run"] for step in steps if step.get("name") == "Smoke test the start"
    )
    folder = script.index('if ! sudo test -d "$work/share/googlefindmy"; then')
    bundle = script.index(
        'if sudo test -e "$work/share/googlefindmy/secrets.json"; then'
    )
    assert folder < bundle
    assert "exit 1" in script[folder:bundle]
    assert "exit 1" in script[bundle:]
