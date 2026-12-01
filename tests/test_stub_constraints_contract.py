# tests/test_stub_constraints_contract.py
"""Keep the pip stub constraints on the Home Assistant release of the lock.

``custom_components/googlefindmy/constraints-test-stubs.txt`` pins
``homeassistant`` and ``pytest-homeassistant-custom-component`` for pip-based
installs. ``poetry.lock`` pins the same two packages for the Poetry
environment, and Dependabot only raises the lock. PR #1398 aligned the stub
pins once; the next Dependabot update left them one release behind again.

The expected versions come from ``poetry.lock``, so the stub file follows the
release Poetry last resolved into the lock. Dependabot raises the lock towards
the newest stable Home Assistant release for which a plugin release exists,
after its seven-day cooldown and once its PR is merged. Each plugin release requires one
exact Home Assistant release, so both pins move together; the failure message
names both replacement lines.

The ``test_legacy_python`` job in ``.github/workflows/ci.yml`` rewrites the two
pins for each Python 3.13 axis and then runs the whole suite. Its rewrite step
exports ``GFMY_STUB_PINS_REWRITTEN=1``, and the pin checks skip when it is set.
A further check pins that no other place of any workflow under
``.github/workflows`` mentions the variable (workflow, job, container, service
or step level), so the ``test`` job keeps running the pin checks. Blind spot:
a setter outside the workflows, such as ``conftest.py`` or the pytest
configuration, is not checked.

Dependabot puts both packages into the pip group ``ha-test-stack``, above
``python-minor``. Every lock update of the pair needs the manual follow-up in
the stub file; in a group of its own that turns only the pair PR red, not the
catch-all group PR. The group model is the one of
``tests/test_precommit_config_contract.py`` and has its blind spots.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import pytest
import yaml

from tests.test_precommit_config_contract import (
    CATCH_ALL_GROUP,
    CI_PATH,
    DEPENDABOT_PATH,
    NARROWING_GROUP_KEYS,
    _locked_version,
    _pip_entry,
    first_pip_group,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
STUB_PATH = (
    REPO_ROOT / "custom_components" / "googlefindmy" / "constraints-test-stubs.txt"
)
STUB_RELATIVE = STUB_PATH.relative_to(REPO_ROOT).as_posix()
PAIR = ("homeassistant", "pytest-homeassistant-custom-component")
GROUP = "ha-test-stack"
SKIP_VARIABLE = "GFMY_STUB_PINS_REWRITTEN"
REWRITE_JOB = "test_legacy_python"
REWRITE_STEP = "Rewrite the stub constraints for this axis"
WORKFLOWS_DIR = CI_PATH.parent


def _stub_pins() -> dict[str, str]:
    pins: dict[str, str] = {}
    for raw in STUB_PATH.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "==" not in line:
            continue
        name, version = line.split("==", 1)
        pins[name.strip()] = version.strip()
    return pins


def _axis_rewrite_reason() -> str | None:
    """Return why the pin checks do not apply here, or ``None`` if they do."""

    if os.environ.get(SKIP_VARIABLE) == "1":
        return (
            f"{SKIP_VARIABLE}=1: the HA axis job rewrote the stub pins for its "
            "axis, so they deliberately differ from poetry.lock"
        )
    return None


def test_axis_rewrite_reason_follows_the_variable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The skip depends on the exported value and nothing else."""

    monkeypatch.delenv(SKIP_VARIABLE, raising=False)
    assert _axis_rewrite_reason() is None
    monkeypatch.setenv(SKIP_VARIABLE, "0")
    assert _axis_rewrite_reason() is None
    monkeypatch.setenv(SKIP_VARIABLE, "1")
    reason = _axis_rewrite_reason()
    assert reason is not None
    assert SKIP_VARIABLE in reason


@pytest.mark.parametrize("package", PAIR)
def test_stub_pin_matches_the_locked_version(package: str) -> None:
    """A stub pin and the lock entry of the same package name one release."""

    reason = _axis_rewrite_reason()
    if reason is not None:
        pytest.skip(reason)

    expected = {name: _locked_version(name) for name in PAIR}
    replacement = " and ".join(f"`{name}=={expected[name]}`" for name in PAIR)

    assert _stub_pins().get(package) == expected[package], (
        f"{package}: {STUB_RELATIVE} pins {_stub_pins().get(package)!r}, "
        f"poetry.lock has {expected[package]}. Set the two pin lines of "
        f"{STUB_RELATIVE} to {replacement}."
    )


def _workflows() -> dict[str, dict[str, Any]]:
    loaded: dict[str, dict[str, Any]] = {}
    for path in sorted(WORKFLOWS_DIR.glob("*.y*ml")):
        workflow = yaml.safe_load(path.read_text(encoding="utf-8"))
        assert isinstance(workflow, dict), path.name
        loaded[path.name] = workflow
    return loaded


def skip_variable_setters(workflow: dict[str, Any]) -> list[str]:
    """Return every place of a workflow that mentions the skip variable.

    Everything outside ``jobs`` counts as workflow level, everything of a job
    outside ``steps`` (``env``, ``container``, ``services``, ``with``) as job
    level, and each step on its own.
    """

    places: list[str] = []
    if SKIP_VARIABLE in str({k: v for k, v in workflow.items() if k != "jobs"}):
        places.append("workflow level")
    for job_name, job in (workflow.get("jobs") or {}).items():
        if SKIP_VARIABLE in str({k: v for k, v in job.items() if k != "steps"}):
            places.append(f"{job_name}: job level")
        for step in job.get("steps") or []:
            if SKIP_VARIABLE in str(step):
                places.append(f"{job_name}: {step.get('name')}")
    return places


def test_only_the_axis_rewrite_step_sets_the_skip_variable() -> None:
    """A setter anywhere else would switch the pin checks off in the test job."""

    found = {
        name: places
        for name, workflow in _workflows().items()
        if (places := skip_variable_setters(workflow))
    }

    assert found == {CI_PATH.name: [f"{REWRITE_JOB}: {REWRITE_STEP}"]}, (
        f"{found}. Only the step {REWRITE_STEP!r} of the {REWRITE_JOB} job in "
        f".github/workflows/ci.yml may set {SKIP_VARIABLE}."
    )


def test_skip_variable_setters_finds_every_kind_of_setter() -> None:
    """Workflow level, job level (including ``container``) and steps all count."""

    ci = {
        "env": {SKIP_VARIABLE: "1"},
        "jobs": {
            "test": {"env": {SKIP_VARIABLE: "1"}, "steps": [{"name": "Lint"}]},
            "pytest": {
                "container": {"image": "python", "env": {SKIP_VARIABLE: "1"}},
                "steps": [],
            },
            REWRITE_JOB: {
                "steps": [{"name": REWRITE_STEP, "run": f'echo "{SKIP_VARIABLE}=1"'}]
            },
        },
    }

    assert skip_variable_setters(ci) == [
        "workflow level",
        "test: job level",
        "pytest: job level",
        f"{REWRITE_JOB}: {REWRITE_STEP}",
    ]


def test_pin_check_skips_on_a_rewritten_axis(monkeypatch: pytest.MonkeyPatch) -> None:
    """With the variable set, the pin check skips instead of comparing."""

    monkeypatch.setenv(SKIP_VARIABLE, "1")

    with pytest.raises(pytest.skip.Exception, match=SKIP_VARIABLE):
        test_stub_pin_matches_the_locked_version(PAIR[0])


def _dependabot() -> dict[str, Any]:
    loaded = yaml.safe_load(DEPENDABOT_PATH.read_text(encoding="utf-8"))
    assert isinstance(loaded, dict)
    return loaded


def ha_pair_group_defects(config: dict[str, Any]) -> list[str]:
    """Return why the Dependabot setup could split the pair or mix it with others.

    Both packages must land in ``GROUP``, which names only them and sets none
    of ``NARROWING_GROUP_KEYS``: Dependabot counts the yearly step of the
    calendar version (``2026.x`` to ``2027.1``) as a major update, and a group
    limited to some update types would let that update fall through.
    """

    groups = {name: first_pip_group(config, name) for name in PAIR}
    if groups != dict.fromkeys(PAIR, GROUP):
        return [f"pair in groups {groups}"]
    spec = (_pip_entry(config).get("groups") or {})[GROUP]
    defects: list[str] = []
    foreign = [str(p) for p in spec.get("patterns", []) if str(p) not in PAIR]
    if foreign:
        defects.append(f"group {GROUP!r} also matches {foreign}")
    narrowing = [key for key in NARROWING_GROUP_KEYS if key in spec]
    if narrowing:
        defects.append(f"group {GROUP!r} sets {narrowing}; leave these keys off")
    return defects


def _pip_config(groups: dict[str, Any]) -> dict[str, Any]:
    return {"updates": [{"package-ecosystem": "pip", "groups": groups}]}


_PAIR_GROUP: dict[str, Any] = {"patterns": list(PAIR)}
_CATCH_ALL: dict[str, Any] = {"patterns": ["*"], "update-types": ["minor", "patch"]}


@pytest.mark.parametrize(
    ("groups", "expected"),
    [
        ({GROUP: _PAIR_GROUP, CATCH_ALL_GROUP: _CATCH_ALL}, []),
        (
            {CATCH_ALL_GROUP: _CATCH_ALL, GROUP: _PAIR_GROUP},
            [f"pair in groups {dict.fromkeys(PAIR, CATCH_ALL_GROUP)}"],
        ),
        (
            {GROUP: {"patterns": [*PAIR, "aiohttp"]}, CATCH_ALL_GROUP: _CATCH_ALL},
            [f"group {GROUP!r} also matches ['aiohttp']"],
        ),
        (
            {
                GROUP: {**_PAIR_GROUP, "update-types": ["minor"]},
                CATCH_ALL_GROUP: _CATCH_ALL,
            },
            [f"group {GROUP!r} sets ['update-types']; leave these keys off"],
        ),
    ],
    ids=["clean", "below-catch-all", "foreign-pattern", "narrowed"],
)
def test_ha_pair_group_defects_finds_each_defect(
    groups: dict[str, Any], expected: list[str]
) -> None:
    """Each way of splitting or mixing the pair is reported on its own."""

    assert ha_pair_group_defects(_pip_config(groups)) == expected


def test_dependabot_moves_the_ha_pair_together() -> None:
    """Both packages land in one group of their own, above the catch-all group.

    The pin checks turn every PR red that raises the pair in the lock alone. In
    a group of their own that only affects the pair PR.
    """

    defects = ha_pair_group_defects(_dependabot())

    assert defects == [], (
        f"{defects}. Put {list(PAIR)} into the pip group {GROUP!r} above "
        f"{CATCH_ALL_GROUP!r} in .github/dependabot.yml, with no other pattern "
        f"and without {list(NARROWING_GROUP_KEYS)}."
    )
