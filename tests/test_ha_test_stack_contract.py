# tests/test_ha_test_stack_contract.py
"""Keep the Home Assistant test stack on one pin that Dependabot can raise.

``poetry.lock`` is the only place that pins the newest Home Assistant release.
``pytest-homeassistant``, Home Assistant's own test harness, carries the
version of the release it requires exactly, so the lock must hold a matching
pair, and Dependabot raises both in one PR of the pip group ``ha-test-stack``.
Before this layout a second pin file followed the lock by hand, and every
Dependabot PR for Home Assistant stayed red until someone updated it.

``custom_components/googlefindmy/requirements-dev.txt`` serves pip-based
installs and the Poetry-free ``test_legacy_python`` job (Python 3.13, declared
floor). It pins none of the stack and selects the plugin by Python version:
``pytest-homeassistant`` from 3.14.2 on, the retired
``pytest-homeassistant-custom-component`` below. The floor job adds its pins
from a constraints file under ``$RUNNER_TEMP`` and changes no repository file.
The file also holds ruff, bandit and codespell in the versions of
``poetry.lock``; the tests run the step that adds them. They do not run pip.

No check here names a fixed release: a Dependabot PR that raises the pair must
pass without a follow-up commit. Blind spots: the checks do not resolve the
files; whether a release pair exists on PyPI shows only when Poetry or pip
installs it.
"""

from __future__ import annotations

import os
import re
import shlex
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

import pytest
import yaml
from packaging.requirements import Requirement

from tests.test_precommit_config_contract import (
    CATCH_ALL_GROUP,
    CI_PATH,
    DEPENDABOT_PATH,
    LINT_TOOLS,
    LOCK_PATH,
    NARROWING_GROUP_KEYS,
    _pip_entry,
    first_pip_group,
)

REPO_ROOT = Path(__file__).resolve().parents[1]
PYPROJECT_PATH = REPO_ROOT / "pyproject.toml"
REQUIREMENTS_DEV_PATH = (
    REPO_ROOT / "custom_components" / "googlefindmy" / "requirements-dev.txt"
)
CURRENT_PLUGIN = "pytest-homeassistant"
LEGACY_PLUGIN = "pytest-homeassistant-custom-component"
PAIR = ("homeassistant", CURRENT_PLUGIN)
GROUP = "ha-test-stack"
# Exact pins on these would fight the lock or the floor job's constraints.
UNPINNED = ("homeassistant", CURRENT_PLUGIN, LEGACY_PLUGIN, "pytest-asyncio")
FLOOR_JOB = "test_legacy_python"


def _lock_versions(text: str) -> dict[str, str]:
    lock = tomllib.loads(text)
    return {str(entry["name"]): str(entry["version"]) for entry in lock["package"]}


def ha_lock_defects(versions: dict[str, str]) -> list[str]:
    """Return why a lock does not hold one matching Home Assistant test pair."""

    defects: list[str] = []
    ha = versions.get("homeassistant")
    plugin = versions.get(CURRENT_PLUGIN)
    if ha is None or plugin is None:
        defects.append(f"lock lacks {[n for n in PAIR if n not in versions]}")
    elif ha != plugin:
        defects.append(
            f"homeassistant {ha} and {CURRENT_PLUGIN} {plugin} differ; "
            "raise both together"
        )
    if LEGACY_PLUGIN in versions:
        defects.append(f"lock still holds {LEGACY_PLUGIN} {versions[LEGACY_PLUGIN]}")
    return defects


@pytest.mark.parametrize(
    ("versions", "expected"),
    [
        ({"homeassistant": "2030.1.0", CURRENT_PLUGIN: "2030.1.0"}, []),
        ({"homeassistant": "2030.2.1", CURRENT_PLUGIN: "2030.2.1"}, []),
        (
            {"homeassistant": "2030.2.0", CURRENT_PLUGIN: "2030.1.0"},
            [
                f"homeassistant 2030.2.0 and {CURRENT_PLUGIN} 2030.1.0 differ; "
                "raise both together"
            ],
        ),
        (
            {"homeassistant": "2030.1.0", LEGACY_PLUGIN: "0.13.999"},
            [
                f"lock lacks ['{CURRENT_PLUGIN}']",
                f"lock still holds {LEGACY_PLUGIN} 0.13.999",
            ],
        ),
    ],
    ids=["pair", "raised-pair", "one-raised", "legacy-only"],
)
def test_ha_lock_defects_finds_each_defect(
    versions: dict[str, str], expected: list[str]
) -> None:
    assert ha_lock_defects(versions) == expected


def test_lock_holds_a_matching_pair() -> None:
    defects = ha_lock_defects(_lock_versions(LOCK_PATH.read_text(encoding="utf-8")))

    assert defects == [], (
        f"{defects}. poetry.lock must hold homeassistant and {CURRENT_PLUGIN} "
        f"with the same version and no {LEGACY_PLUGIN}."
    )


def _requirement_lines() -> list[str]:
    lines: list[str] = []
    for raw in REQUIREMENTS_DEV_PATH.read_text(encoding="utf-8").splitlines():
        line = raw.split("#", 1)[0].strip()
        if line:
            lines.append(line)
    return lines


def _requirements() -> list[Requirement]:
    return [
        Requirement(line) for line in _requirement_lines() if not line.startswith("-")
    ]


@pytest.mark.parametrize(
    ("python_version", "plugin"),
    [
        ("3.13.9", LEGACY_PLUGIN),
        # pytest-homeassistant requires Python >=3.14.2 (its Requires-Python).
        ("3.14.1", LEGACY_PLUGIN),
        ("3.14.2", CURRENT_PLUGIN),
        ("3.15.0", CURRENT_PLUGIN),
    ],
)
def test_requirements_select_one_plugin_per_python(
    python_version: str, plugin: str
) -> None:
    """Both plugins together stop the run (tests/helpers/ha_plugin.py)."""

    selected = sorted(
        req.name
        for req in _requirements()
        if req.name in (CURRENT_PLUGIN, LEGACY_PLUGIN)
        and (
            req.marker is None
            or req.marker.evaluate(
                {
                    "python_version": python_version.rsplit(".", 1)[0],
                    "python_full_version": python_version,
                }
            )
        )
    )

    assert selected == [plugin]


def test_requirements_pin_nothing_of_the_stack() -> None:
    options = [
        line for line in _requirement_lines() if line.startswith(("-c", "--constraint"))
    ]
    pinned = [
        str(req)
        for req in _requirements()
        if req.name in UNPINNED
        and any(spec.operator in ("==", "===", "~=") for spec in req.specifier)
    ]

    assert (options, pinned) == ([], []), (
        f"{REQUIREMENTS_DEV_PATH.relative_to(REPO_ROOT)} carries {options + pinned}; "
        "poetry.lock pins the newest release and the floor job pins its own axis."
    )


def _pyproject_specs(name: str) -> list[str]:
    data: dict[str, Any] = tomllib.loads(PYPROJECT_PATH.read_text(encoding="utf-8"))
    groups = data["tool"]["poetry"]["group"]
    found = [
        str(group["dependencies"][name])
        for group in groups.values()
        if name in group.get("dependencies", {})
    ]
    return found


@pytest.mark.parametrize("package", PAIR)
def test_pyproject_sets_no_upper_bound(package: str) -> None:
    """An upper bound would stop Dependabot at that release."""

    specs = _pyproject_specs(package)

    assert specs, f"{package} is missing from the Poetry groups"
    for spec in specs:
        assert not re.search(r"<|\^|~|==", spec), (
            f"{package} = {spec!r} in pyproject.toml caps the release; use '>='"
        )
    assert not _pyproject_specs(LEGACY_PLUGIN), (
        f"{LEGACY_PLUGIN} belongs to the floor job only, not to the Poetry groups"
    )


#: Write targets outside the checkout: runner scratch space, step outputs, devices.
_SCRATCH_PREFIXES = ("$RUNNER_TEMP", "${RUNNER_TEMP}", "$GITHUB_", "${GITHUB_", "/dev/")
_ASSIGNMENT = re.compile(r"^\s*(?:export\s+|local\s+)?([A-Za-z_]\w*)=(\S+)")
_REDIRECT = re.compile(r"(?<![<>&])>>?(?!&)\s*([^\s;|&)]+)")
_COMMAND_SPLIT = re.compile(r"\|\|?|&&|;")
_IN_PLACE_FLAG = re.compile(r"^(?:--in-place\S*|-[A-Za-z]*i\S*)$")


#: Directories a floor step could write into by bare name (its working directories).
_FLOOR_WRITE_DIRECTORIES = (
    ".",
    REQUIREMENTS_DEV_PATH.parent.relative_to(REPO_ROOT).as_posix(),
    "tests",
)


def _git_env(root: Path) -> dict[str, str]:
    """Environment for git in this module: no caller ``GIT_*``, no repository above ``root``.

    A pre-commit hook runs pytest with ``GIT_INDEX_FILE`` set, and a temporary
    directory may sit inside another checkout; either would point git at the
    wrong repository.
    """

    env = {
        key: value for key, value in os.environ.items() if not key.startswith("GIT_")
    }
    env["GIT_CEILING_DIRECTORIES"] = str(root.resolve().parent)
    return env


def _repository_names(root: Path = REPO_ROOT) -> set[str]:
    """Paths and bare names of the committed files a floor step could hit.

    The set comes from ``git ls-files``, not from the directory: the floor step
    creates ``pytest_legacy_output.log`` before pytest starts, and a listing of
    the checkout took that log for a committed file.
    """

    result = subprocess.run(  # noqa: S603
        ["git", "ls-files", "-z"],  # noqa: S607
        cwd=root,
        env=_git_env(root),
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, (
        f"git ls-files failed in {root} (rc={result.returncode}), so no committed "
        f"file is known: {result.stderr.decode(errors='replace').strip()}"
    )
    names: set[str] = set()
    for name in result.stdout.decode().split("\0"):
        path = Path(name)
        if name and path.parent.as_posix() in _FLOOR_WRITE_DIRECTORIES:
            names.add(path.name)
            names.add(path.as_posix())
    return names


def _resolve(target: str, variables: dict[str, str]) -> str:
    target = target.strip("\"'")
    match = re.fullmatch(r"\$\{?([A-Za-z_]\w*)\}?", target)
    if match and match.group(1) in variables:
        return variables[match.group(1)].strip("\"'")
    return target


def _step_write_targets(script: str) -> list[str]:
    """Files a shell step writes: in-place edits, redirections and ``tee``."""

    variables: dict[str, str] = {}
    targets: list[str] = []
    for line in script.splitlines():
        if line.lstrip().startswith("#"):
            continue
        if assignment := _ASSIGNMENT.match(line):
            variables[assignment.group(1)] = assignment.group(2)
        targets.extend(_REDIRECT.findall(line))
        for command in _COMMAND_SPLIT.split(line):
            words = command.split()
            if not words:
                continue
            if words[0] == "tee":
                targets.extend(word for word in words[1:] if not word.startswith("-"))
            elif words[0] in ("sed", "perl") and any(
                _IN_PLACE_FLAG.match(word) for word in words[1:]
            ):
                targets.append(words[-1])
    return [_resolve(target, variables) for target in targets]


def floor_job_repository_writes(
    workflow: dict[str, Any], repository: set[str] | None = None
) -> list[str]:
    """Return ``step: target`` for every committed file the floor job writes.

    Blind spot: a write from inside an interpreter (``python -c``, a script
    file) names no target in the shell text and is not seen.
    """

    names = _repository_names() if repository is None else repository
    job = (workflow.get("jobs") or {}).get(FLOOR_JOB) or {}
    return [
        f"{step.get('name')}: {target}"
        for step in job.get("steps") or []
        for target in _step_write_targets(str(step.get("run", "")))
        if not target.startswith(_SCRATCH_PREFIXES)
        and (target in names or target.removeprefix("./") in names)
    ]


def test_floor_job_writes_no_repository_file() -> None:
    """The floor's pins go to $RUNNER_TEMP; the tests read the committed files."""

    workflow = yaml.safe_load(CI_PATH.read_text(encoding="utf-8"))

    assert floor_job_repository_writes(workflow) == []


def test_repository_names_ignore_files_the_checkout_did_not_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A log the job creates before pytest starts is not a repository file.

    The floor step pipes pytest into ``tee pytest_legacy_output.log``, so the
    log exists in the checkout while this module runs. A listing of the
    directory took it for a committed file and failed the job.
    """

    (tmp_path / "tests" / "deep").mkdir(parents=True)
    (tmp_path / "pyproject.toml").write_text("", encoding="utf-8")
    (tmp_path / "tests" / "conftest.py").write_text("", encoding="utf-8")
    (tmp_path / "tests" / "deep" / "data.txt").write_text("", encoding="utf-8")
    # As in a pre-commit hook: the caller's git variables point elsewhere.
    monkeypatch.setenv("GIT_DIR", str(tmp_path / "not-a-repository"))
    monkeypatch.setenv("GIT_INDEX_FILE", str(tmp_path / "foreign-index"))
    for command in (["git", "init", "-q"], ["git", "add", "-A"]):
        subprocess.run(  # noqa: S603
            command, cwd=tmp_path, env=_git_env(tmp_path), check=True
        )
    (tmp_path / "pytest_legacy_output.log").write_text("", encoding="utf-8")
    (tmp_path / "tests" / "scratch.log").write_text("", encoding="utf-8")
    workflow = {
        "jobs": {
            FLOOR_JOB: {
                "steps": [
                    {"name": "log", "run": "pytest | tee pytest_legacy_output.log"},
                    {"name": "pin", "run": "echo x >> pyproject.toml"},
                ]
            }
        }
    }

    names = _repository_names(tmp_path)

    assert names == {"pyproject.toml", "conftest.py", "tests/conftest.py"}
    assert floor_job_repository_writes(workflow, names) == ["pin: pyproject.toml"]
    assert not (tmp_path / "foreign-index").exists()


def test_repository_names_fail_loudly_outside_a_checkout(tmp_path: Path) -> None:
    """Without git the set would be empty and every write would pass unseen.

    The directory sits inside another checkout, so git must not search upwards.
    """

    subprocess.run(  # noqa: S603
        ["git", "init", "-q"],  # noqa: S607
        cwd=tmp_path,
        env=_git_env(tmp_path),
        check=True,
    )
    (tmp_path / "pyproject.toml").write_text("", encoding="utf-8")
    inner = tmp_path / "inner"
    inner.mkdir()

    with pytest.raises(AssertionError, match="git ls-files failed"):
        _repository_names(inner)


_REQS = "custom_components/googlefindmy/requirements-dev.txt"


@pytest.mark.parametrize(
    ("run", "expected"),
    [
        (f"sed -i -E '/x/d' {_REQS}", [_REQS]),
        (f"sed -E -i 's/a/b/' {_REQS}", [_REQS]),
        (f"sed -Ei 's/a/b/' {_REQS}", [_REQS]),
        (f"sed --in-place 's/a/b/' {_REQS}", [_REQS]),
        (f"perl -pi -e 's/a/b/' {_REQS}", [_REQS]),
        (f"echo 'x==1' >> {_REQS}", [_REQS]),
        (f'printf "x\\n" > "./{_REQS}"', [f"./{_REQS}"]),
        ("echo x | tee -a pyproject.toml", ["pyproject.toml"]),
        (f't="{_REQS}"\necho x >> "$t"', [_REQS]),
        ('echo x >> "$RUNNER_TEMP/axis-constraints.txt"', []),
        ('c="$RUNNER_TEMP/c.txt"\n: > "$c"\nprintf "a\\n" >> "$c"', []),
        (f'sed -i "s/a/b/" "$RUNNER_TEMP/{_REQS}"', []),
        ("pytest 2>&1 | tee pytest_legacy_output.log", []),
        ('{ echo x; } >> "$GITHUB_STEP_SUMMARY"', []),
        (f"sed -n 1p {_REQS} >&2", []),
        (f"# echo x >> {_REQS}", []),
    ],
)
def test_floor_job_repository_writes_sees_each_write_form(
    run: str, expected: list[str]
) -> None:
    workflow = {"jobs": {FLOOR_JOB: {"steps": [{"name": "s", "run": run}]}}}

    found = floor_job_repository_writes(
        workflow, repository={_REQS, "pyproject.toml", "requirements-dev.txt"}
    )

    assert found == [f"s: {target}" for target in expected]


LINTER_STEP = "Add the linter versions from poetry.lock"
CONSTRAINTS_STEP = "Write the constraints for this axis"
INSTALL_STEP = "Install dependencies without the Poetry lock"


def _floor_step(name: str) -> tuple[int, dict[str, Any]]:
    """Return position and content of the one floor job step with this name."""

    steps = yaml.safe_load(CI_PATH.read_text(encoding="utf-8"))["jobs"][FLOOR_JOB][
        "steps"
    ]
    found = [(i, step) for i, step in enumerate(steps) if step.get("name") == name]
    assert len(found) == 1, f"expected one step named {name!r}, got {len(found)}"
    return found[0]


def _linter_run_block() -> str:
    """Return the script of the linter step, checked for a verbatim run."""

    workflow = yaml.safe_load(CI_PATH.read_text(encoding="utf-8"))
    # defaults (shell, working-directory) and env (BASH_ENV) would reach the step
    # on the runner but not in this test.
    for owner in (workflow, workflow["jobs"][FLOOR_JOB]):
        assert not owner.get("defaults")
        assert not owner.get("env")
    _, step = _floor_step(LINTER_STEP)
    # Any other key (env, shell, if, continue-on-error, working-directory)
    # would make the runner do something this test does not do.
    assert set(step) == {"name", "run"}
    run = str(step["run"])
    assert "${{" not in run, "the runner would substitute the expression"
    return run


def _run_linter_step(
    tmp_path: Path, lock_text: str
) -> tuple[subprocess.CompletedProcess[str], list[str]]:
    """Run the linter step as ``bash -e`` in a checkout that holds this lock."""

    bash = shutil.which("bash")
    # Deliberately no skip: a skipped behaviour test would be a silent pass.
    assert bash is not None, "bash is required to execute the workflow step"
    checkout = tmp_path / "checkout"
    checkout.mkdir()
    (checkout / "poetry.lock").write_text(lock_text, encoding="utf-8")
    script = tmp_path / "step.sh"
    script.write_text(_linter_run_block(), encoding="utf-8")
    constraints = tmp_path / "axis-constraints.txt"
    constraints.write_text("homeassistant==1.2.3\n", encoding="utf-8")
    env = {
        "PATH": f"{Path(sys.executable).parent}:/usr/bin:/bin",
        "HOME": str(tmp_path),
        "RUNNER_TEMP": str(tmp_path),
    }
    # setup-python exports it so that its interpreter finds its libpython.
    if "LD_LIBRARY_PATH" in os.environ:
        env["LD_LIBRARY_PATH"] = os.environ["LD_LIBRARY_PATH"]
    proc = subprocess.run(
        [bash, "-e", str(script)],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
        cwd=checkout,
        env=env,
    )
    return proc, constraints.read_text(encoding="utf-8").splitlines()


def _lock_text(entries: list[tuple[str, str]]) -> str:
    return "".join(
        f'[[package]]\nname = "{name}"\nversion = "{version}"\n\n'
        for name, version in entries
    )


def test_floor_job_takes_the_linters_from_the_repository_lock(tmp_path: Path) -> None:
    """The step appends the locked version of every lint tool and nothing else."""

    lock_text = LOCK_PATH.read_text(encoding="utf-8")
    versions = _lock_versions(lock_text)

    proc, lines = _run_linter_step(tmp_path, lock_text)

    assert proc.returncode == 0, proc.stderr
    assert lines[0] == "homeassistant==1.2.3", "the axis pins must survive"
    assert sorted(lines[1:]) == [f"{tool}=={versions[tool]}" for tool in LINT_TOOLS]


def test_floor_job_follows_a_raised_lock(tmp_path: Path) -> None:
    """Other versions in the lock arrive; a name that only starts alike does not."""

    proc, lines = _run_linter_step(
        tmp_path,
        _lock_text(
            [
                ("bandit", "91.0.1"),
                ("codespell", "92.0.2"),
                ("homeassistant", "2099.1.0"),
                ("ruff", "93.0.3"),
                ("ruff-lsp", "94.0.4"),
            ]
        ),
    )

    assert proc.returncode == 0, proc.stderr
    assert sorted(lines[1:]) == ["bandit==91.0.1", "codespell==92.0.2", "ruff==93.0.3"]


@pytest.mark.parametrize("count", [0, 2])
@pytest.mark.parametrize("tool", LINT_TOOLS)
def test_floor_job_stops_without_one_locked_version(
    tmp_path: Path, tool: str, count: int
) -> None:
    """A tool missing from the lock must not fall back to its newest release."""

    entries = [(name, "1.0") for name in LINT_TOOLS if name != tool]
    entries += [(tool, f"{number}.0") for number in range(count)]

    proc, _ = _run_linter_step(tmp_path, _lock_text(entries))

    assert proc.returncode != 0
    assert f"poetry.lock holds {count} entries for {tool}" in proc.stderr


def test_floor_job_installs_with_the_linter_versions() -> None:
    """The step runs after creating the constraints file, right before the install.

    The first step empties the file, so the linter lines have to come after it,
    and pip has to read the same file. A further ``pip install`` anywhere in the
    job could raise a linter again.
    """

    written, _ = _floor_step(CONSTRAINTS_STEP)
    added, _ = _floor_step(LINTER_STEP)
    installed, install = _floor_step(INSTALL_STEP)
    assert written < added
    assert added + 1 == installed
    assert set(install) == {"name", "run"}

    steps = yaml.safe_load(CI_PATH.read_text(encoding="utf-8"))["jobs"][FLOOR_JOB][
        "steps"
    ]
    calls = [
        shlex.split(line)
        for step in steps
        for line in str(step.get("run", "")).replace("\\\n", " ").splitlines()
        if "pip install" in line
    ]
    assert calls == [
        ["python", "-m", "pip", "install", "--upgrade", "pip"],
        ["pip", "install", "-r", _REQS, "-c", "$RUNNER_TEMP/axis-constraints.txt"],
    ]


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
            {
                GROUP: {"patterns": ["homeassistant", LEGACY_PLUGIN]},
                CATCH_ALL_GROUP: _CATCH_ALL,
            },
            [
                "pair in groups "
                f"{ {'homeassistant': GROUP, CURRENT_PLUGIN: CATCH_ALL_GROUP} }"
            ],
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
    ids=["clean", "below-catch-all", "legacy-name", "foreign-pattern", "narrowed"],
)
def test_ha_pair_group_defects_finds_each_defect(
    groups: dict[str, Any], expected: list[str]
) -> None:
    """Each way of splitting or mixing the pair is reported on its own."""

    assert ha_pair_group_defects(_pip_config(groups)) == expected


def test_dependabot_moves_the_ha_pair_together() -> None:
    """Both packages land in one group of their own, above the catch-all group."""

    defects = ha_pair_group_defects(_dependabot())

    assert defects == [], (
        f"{defects}. Put {list(PAIR)} into the pip group {GROUP!r} above "
        f"{CATCH_ALL_GROUP!r} in .github/dependabot.yml, with no other pattern "
        f"and without {list(NARROWING_GROUP_KEYS)}."
    )
