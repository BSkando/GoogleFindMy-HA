# tests/test_workflow_run_expressions.py
"""Keep event and input data out of the shell source of GitHub workflows.

The runner replaces every ``${{ ... }}`` expression in a ``run:`` block before
bash reads the script. A value from the event payload or a ``workflow_dispatch``
input therefore becomes shell source, not data. Passed through ``env:`` it
reaches the script as an ordinary variable. The contract is documented in the
root ``AGENTS.md`` (bullet "Workflow expressions").

``ha-dependency-check.yml`` is held to a stricter rule: its version input also
travels through step and job outputs, so none of its ``run:`` blocks contains an
expression at all. Both steps that read the input check its form first; the
tests below run those blocks verbatim with ``bash -e`` and stubbed commands.

The same runner starts bash without ``pipefail``, so a pipeline into ``tee``
reports the status of ``tee``. The last section keeps such a step from passing
when the command before the pipe failed.

Blind spot: outputs, ``needs`` and ``matrix`` values in the other workflows are
not checked. They come from the repository's own scripts and matrices.

Blind spot: only ``.github/workflows`` is read; composite actions under
``.github/actions`` do not exist today.
"""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
WORKFLOW_DIR = REPO_ROOT / ".github" / "workflows"
DEPENDENCY_CHECK = WORKFLOW_DIR / "ha-dependency-check.yml"

# The body of one expression. ``}}`` inside a string literal does not end it.
_EXPRESSION_RE = re.compile(r"\$\{\{((?:'[^']*'|(?!\}\})[^'])*)\}\}")

# Event data, a ref name or an input anywhere in an expression, for example also
# inside ``format(...)`` or after ``||``. The last branch covers a whole context
# (``toJSON(github)``) and index access (``github['event']``). ``env`` counts too:
# ``${{ env.X }}`` pastes the value into the script, only ``$X`` keeps it data.
_OUTSIDE_DATA_RE = re.compile(
    r"(?<![\w.-])(?:"
    r"github\s*\.\s*(?:event|head_ref|base_ref|ref|ref_name|workflow_ref)(?![\w-])"
    r"|github\s*\.\s*\*"
    r"|(?:inputs|env)\s*\."
    r"|(?:github|inputs|env)\s*(?![\s\w.-])"
    r")",
    re.IGNORECASE,
)

# A value an earlier step or job hands over, as used in ``env:``.
_OUTPUT_REF_RE = re.compile(r"\b(steps|needs)\.([\w-]+)\.outputs\.([\w-]+)")

# (job, step name, output key the step writes)
VERSION_STEPS = (
    ("check-latest-ha", "Check compatibility with latest HA", "ha_version"),
    ("installation-test", "Get HA version to test", "version"),
)


def uses_outside_data(script: str) -> bool:
    """Return whether an expression in a script reads event data or an input."""

    return any(
        _OUTSIDE_DATA_RE.search(re.sub(r"'[^']*'", "''", body)) is not None
        for body in _EXPRESSION_RE.findall(script)
    )


def _load(path: Path) -> dict[str, Any]:
    document = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(document, dict)
    return document


def _run_blocks(path: Path) -> list[tuple[str, str]]:
    """Return ``(location, script)`` for every ``run:`` step of a workflow."""

    blocks: list[tuple[str, str]] = []
    for job_name, job in _load(path)["jobs"].items():
        for index, step in enumerate(job.get("steps") or []):
            if "run" in step:
                label = step.get("name", f"step {index}")
                blocks.append((f"{path.name}: {job_name} / {label}", step["run"]))
    return blocks


ALL_RUN_BLOCKS = [
    block for path in sorted(WORKFLOW_DIR.glob("*.y*ml")) for block in _run_blocks(path)
]


def test_reader_finds_run_blocks() -> None:
    """Fail if the reader stops seeing scripts, which would empty every check."""

    assert len(_run_blocks(DEPENDENCY_CHECK)) > 1
    assert len(ALL_RUN_BLOCKS) > len(_run_blocks(DEPENDENCY_CHECK))


def test_no_run_block_expands_event_or_input_data() -> None:
    """Event and input values reach a script through ``env:`` only."""

    offenders = [where for where, script in ALL_RUN_BLOCKS if uses_outside_data(script)]
    assert not offenders, (
        "pass these values through `env:` (AGENTS.md, Workflow expressions):\n"
        + "\n".join(offenders)
    )


def test_dependency_check_scripts_contain_no_expression() -> None:
    """The version input also travels through outputs, so no expression is left."""

    offenders = [
        where for where, script in _run_blocks(DEPENDENCY_CHECK) if "${{" in script
    ]
    assert not offenders, "pass these values through `env:`:\n" + "\n".join(offenders)


@pytest.mark.parametrize(
    ("script", "expected"),
    [
        ('echo "${{ github.event.inputs.x }}"', True),
        ('echo "${{github.event.inputs.x}}"', True),
        ('echo "${{  inputs.x  }}"', True),
        ("echo ${{ inputs['x'] }}", True),
        ("echo ${{ github.head_ref || github.ref_name }}", True),
        ("echo ${{ github.ref_name || github.head_ref }}", True),
        ("echo ${{ format('{0}', github.event.issue.title) }}", True),
        ("echo ${{ toJSON(github.event) }}", True),
        ("echo ${{ github['event'].issue.title }}", True),
        ("echo ${{ toJSON(github) }}", True),
        ("echo ${{ toJSON(inputs) }}", True),
        ("echo ${{ github }}", True),
        ('echo "${{ github.base_ref }}"', True),
        ("echo ${{ github.ref_name }}", True),
        ("echo ${{ github.ref }}", True),
        ("echo ${{ format('}}', github.head_ref) }}", True),
        ("echo ${{ steps.a.outputs.x }} ${{ inputs.x }}", True),
        ("echo ${{ env.BASE_REF }}", True),
        ("echo ${{ github.workflow_ref }}", True),
        ("echo ${{ join(github.*, ' ') }}", True),
        ("echo ${{ github.event_name }}", False),
        ("echo ${{ github.ref_type }}", False),
        ("echo ${{ github . sha }}", False),
        ("echo ${{ steps.a.outputs.x == 'inputs.z' }}", False),
        ("echo ${{ steps.a.outputs.x == 'a' }} ' inputs.x '", False),
        ("echo ${{ steps.inputs.outputs.x }}", False),
        ("echo ${{ needs.test.result }} inputs.x", False),
        ('echo "$HA_VERSION_INPUT"', False),
    ],
)
def test_predicate_separates_outside_data(script: str, expected: bool) -> None:
    """Positive and negative controls for the predicate the real check relies on."""

    assert uses_outside_data(script) is expected


def _version_step(job: str, name: str) -> dict[str, Any]:
    workflow = _load(DEPENDENCY_CHECK)
    for scope in (workflow, workflow["jobs"][job]):
        # bash -e below is the runner's shell only while no default overrides it.
        assert (scope.get("defaults") or {}).get("run", {}).get("shell") is None
    steps = [s for s in workflow["jobs"][job]["steps"] if s.get("name") == name]
    assert len(steps) == 1, f"expected one step named {name!r}, got {len(steps)}"
    step: dict[str, Any] = steps[0]
    assert "shell" not in step
    return step


def _run_script(
    tmp_path: Path, script: str, stubs: dict[str, str], env: dict[str, str]
) -> tuple[subprocess.CompletedProcess[str], str, str]:
    """Run a script as the runner does; return the result, outputs and stub calls."""

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    # Calls go to a file: inside ``$(...)`` a stdout marker would be captured.
    calls = tmp_path / "calls"
    calls.touch()
    for command, body in stubs.items():
        stub = bin_dir / command
        stub.write_text(
            f'#!/bin/sh\necho "{command} $*" >> "$STUB_CALLS"\n{body}\n',
            encoding="utf-8",
        )
        stub.chmod(0o755)
    output = tmp_path / "github_output"
    output.touch()
    result = subprocess.run(
        ["bash", "-e", "-c", script],
        cwd=tmp_path,
        env={
            "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
            "GITHUB_OUTPUT": str(output),
            "STUB_CALLS": str(calls),
            **env,
        },
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    return (
        result,
        output.read_text(encoding="utf-8"),
        calls.read_text(encoding="utf-8"),
    )


def _run_version_step(
    tmp_path: Path, job: str, name: str, value: str
) -> tuple[subprocess.CompletedProcess[str], str, str]:
    """Run a step that reads the version input."""

    script = _version_step(job, name)["run"]
    # The runner would substitute an expression, so a verbatim run of such a
    # block would test something else.
    assert "${{" not in script
    stubs = {
        "python": ":",
        "pip": 'if [ "$1" = index ]; then echo "homeassistant (2026.1.0)"; fi',
    }
    return _run_script(tmp_path, script, stubs, {"HA_VERSION_INPUT": value})


def test_dependency_check_reads_outputs_that_exist() -> None:
    """A misspelled output is an empty string to the runner, not an error.

    Reads ``env:`` and ``if:`` of the steps and the job outputs. An output counts
    as written when the script of the step with that id contains ``key=``.
    """

    jobs = _load(DEPENDENCY_CHECK)["jobs"]
    checked = 0
    for job_name, job in jobs.items():
        written: dict[str, str] = {}
        readers = [
            (
                step.get("name"),
                [*(step.get("env") or {}).values(), step.get("if")],
                step,
            )
            for step in job["steps"]
        ]
        job_outputs = list((job.get("outputs") or {}).values())
        for name, values, step in [*readers, ("outputs", job_outputs, {})]:
            # Joined, not ``str(values)``: repr would glue ``\\n`` to the next word.
            text = "\n".join(str(value) for value in values)
            for kind, source, key in _OUTPUT_REF_RE.findall(text):
                where = f"{job_name} / {name}: {kind}.{source}.outputs.{key}"
                if kind == "steps":
                    assert re.search(
                        rf"(?<![\w-]){re.escape(key)}=", written.get(source, "")
                    ), where
                else:
                    assert source in job["needs"], where
                    assert key in jobs[source]["outputs"], where
                checked += 1
            if "id" in step:
                written[step["id"]] = step.get("run", "")
    assert checked > 1


@pytest.mark.parametrize(("job", "name", "key"), VERSION_STEPS)
def test_version_steps_read_the_input_from_env(job: str, name: str, key: str) -> None:
    """The variable the tests below set is the one the workflow passes."""

    assert _version_step(job, name).get("env") == {
        "HA_VERSION_INPUT": "${{ github.event.inputs.ha_version }}"
    }


@pytest.mark.parametrize(("job", "name", "key"), VERSION_STEPS)
@pytest.mark.parametrize("value", ["2026.10.0", "2026.1.12", "2026.10.0b1"])
def test_version_step_accepts_a_release(
    tmp_path: Path, job: str, name: str, key: str, value: str
) -> None:
    """Release and beta versions pass and reach the step output unchanged."""

    result, output, _calls = _run_version_step(tmp_path, job, name, value)
    assert result.returncode == 0, result.stdout + result.stderr
    assert f"{key}={value}" in output.splitlines()


@pytest.mark.parametrize(
    ("job", "name", "expected"),
    [
        (*VERSION_STEPS[0][:2], "ha_version=latest (dev)"),
        (*VERSION_STEPS[1][:2], "version=2026.1.0"),
    ],
)
def test_version_step_without_input_tests_the_latest(
    tmp_path: Path, job: str, name: str, expected: str
) -> None:
    """Pull requests and scheduled runs leave the input empty."""

    result, output, _calls = _run_version_step(tmp_path, job, name, "")
    assert result.returncode == 0, result.stdout + result.stderr
    assert expected in output.splitlines()


@pytest.mark.parametrize(("job", "name", "key"), VERSION_STEPS)
@pytest.mark.parametrize(
    "value",
    [
        "1; id",
        "$(id)",
        "2026.10",
        "2026.10.0.dev1",
        " 2026.10.0",
        "2026.10.0\n",
        "2026.10.0\nsuccess=true",
        "success=true\n2026.10.0",
    ],
)
def test_version_step_rejects_anything_else(
    tmp_path: Path, job: str, name: str, key: str, value: str
) -> None:
    """A rejected value fails the step before any command or output uses it."""

    result, output, calls = _run_version_step(tmp_path, job, name, value)
    assert result.returncode == 1
    assert "::error::" in result.stdout
    assert calls == ""
    assert output == ""


# ------------------------- status of a piped command -------------------------

INSTALL_STEP = ("installation-test", "Create test environment and install")
MINIMUM_STEP = ("find-minimum-version", "Find minimum HA version")

# ``python`` creates the environment or lists the manifest requirements; ``pip``
# fails for the one call named in STUB_FAIL.
_INSTALL_STUBS = {
    "python": (
        'case "$*" in\n'
        '  "$STUB_FAIL") exit 1 ;;\n'
        '  "-m venv test_env") mkdir -p test_env/bin; : > test_env/bin/activate ;;\n'
        '  -c*) [ "$STUB_FAIL" = manifest ] && exit 1; echo "alpha>=1 beta==2" ;;\n'
        "esac"
    ),
    "pip": 'case "$*" in "$STUB_FAIL"*) echo "stub failure"; exit 1 ;; esac',
}


def _run_piped_step(
    tmp_path: Path, step: tuple[str, str], stubs: dict[str, str], **env: str
) -> tuple[subprocess.CompletedProcess[str], list[str], list[str]]:
    """Run a step verbatim; return the result, output lines and stub calls."""

    script = _version_step(*step)["run"]
    assert "${{" not in script
    result, output, calls = _run_script(tmp_path, script, stubs, env)
    return result, output.splitlines(), calls.splitlines()


@pytest.mark.parametrize("version", ["2026.1.0", "dev"])
def test_installation_test_passes_when_every_command_succeeds(
    tmp_path: Path, version: str
) -> None:
    """Control: the step installs Core and each requirement, then checks."""

    result, output, calls = _run_piped_step(
        tmp_path, INSTALL_STEP, _INSTALL_STUBS, HA_VERSION=version, STUB_FAIL="none"
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert output == ["success=true"]
    core = "homeassistant" if version == "dev" else f"homeassistant=={version}"
    assert [call for call in calls if call.startswith("pip")] == [
        "pip install --upgrade pip",
        f"pip install {core} --constraint ha_constraints.txt",
        "pip install alpha>=1 --constraint ha_constraints.txt",
        "pip install beta==2 --constraint ha_constraints.txt",
        "pip check",
    ]


@pytest.mark.parametrize(
    ("version", "failing"),
    [
        ("2026.1.0", "install homeassistant==2026.1.0"),
        ("dev", "install homeassistant"),
        ("2026.1.0", "install alpha"),
        ("2026.1.0", "install beta"),
        ("2026.1.0", "check"),
        ("2026.1.0", "manifest"),
    ],
)
def test_installation_test_fails_with_the_command_before_the_pipe(
    tmp_path: Path, version: str, failing: str
) -> None:
    """Each command the step depends on can turn it red."""

    result, output, _calls = _run_piped_step(
        tmp_path, INSTALL_STEP, _INSTALL_STUBS, HA_VERSION=version, STUB_FAIL=failing
    )
    assert result.returncode == 1, result.stdout + result.stderr
    assert output == ["success=false"]


def test_installation_test_stops_without_an_environment(tmp_path: Path) -> None:
    """Without the environment nothing is installed into the runner's Python."""

    result, output, calls = _run_piped_step(
        tmp_path,
        INSTALL_STEP,
        _INSTALL_STUBS,
        HA_VERSION="2026.1.0",
        STUB_FAIL="-m venv test_env",
    )
    assert result.returncode != 0
    assert output == []
    assert calls == ["python -m venv test_env"]


@pytest.mark.parametrize("pip_index", ["exit 1", "echo unexpected"])
def test_version_step_falls_back_to_dev(tmp_path: Path, pip_index: str) -> None:
    """An unknown latest release selects ``dev``, not an empty version."""

    stubs = {"pip": f'if [ "$1" = index ]; then {pip_index}; fi'}
    result, output, _calls = _run_piped_step(
        tmp_path, VERSION_STEPS[1][:2], stubs, HA_VERSION_INPUT=""
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert output == ["version=dev"]
    assert "::warning::" in result.stdout


@pytest.mark.parametrize(
    ("stub", "returncode", "expected"),
    [
        ('echo "Minimum compatible HA version: 2025.9.1"', 0, "2025.9.1"),
        ("echo boom; exit 1", 1, ""),
    ],
)
def test_minimum_search_reports_a_failed_script(
    tmp_path: Path, stub: str, returncode: int, expected: str
) -> None:
    """The manual search is red when the script fails, and still writes its output."""

    result, output, _calls = _run_piped_step(tmp_path, MINIMUM_STEP, {"python": stub})
    assert result.returncode == returncode, result.stdout + result.stderr
    assert output == [f"minimum_version={expected}"]


# ``cmd | tee``, ``cmd |& tee``, ``cmd |tee``, ``cmd | sudo /usr/bin/tee``.
_TEE_PIPE_RE = re.compile(r"\|&?\s*(?:sudo\s+)?(?:\S*/)?tee\b")
_PIPEFAIL_RE = re.compile(r"^\s*set\s[^#\n]*-\w*o\s+pipefail\b", re.M)


def handles_pipe_status(script: str) -> bool:
    """Return whether a block that pipes into ``tee`` reads the real status.

    ``pipefail`` has to be set before the first such pipeline and never unset;
    otherwise the block has to read ``PIPESTATUS``. Textual: a ``set`` line in
    a function body, subshell or heredoc counts, and where ``PIPESTATUS`` is read
    is not checked. Only the installation test and the minimum search run
    with failing stubs above.
    """

    first = _TEE_PIPE_RE.search(script)
    if first is None:
        return True
    pipefail = _PIPEFAIL_RE.search(script)
    if pipefail is not None and pipefail.start() < first.start():
        return re.search(r"\bset\s[^#\n]*\+\w*o\s+pipefail", script) is None
    return "${PIPESTATUS[" in script


@pytest.mark.parametrize(
    ("script", "expected"),
    [
        ("set -o pipefail\ncmd | tee log", True),
        ("set +e -o pipefail\ncmd | tee log", True),
        ("set -euo pipefail\ncmd | tee -a log", True),
        ("cmd | tee log\nRC=${PIPESTATUS[0]}", True),
        ("cmd > log", True),
        ("cmd | tee log", False),
        ("cmd |tee log", False),
        ("cmd |& tee log", False),
        ("cmd | sudo /usr/bin/tee log", False),
        ("cmd | tee log\nset -o pipefail\nother | tee log", False),
        ("set -o pipefail\nset +o pipefail\ncmd | tee log", False),
        ("# set -o pipefail\ncmd | tee log", False),
    ],
)
def test_pipe_status_predicate(script: str, expected: bool) -> None:
    """Positive and negative controls for the check below."""

    assert handles_pipe_status(script) is expected


def test_every_block_with_tee_reads_the_status_before_the_pipe() -> None:
    """A block that pipes into ``tee`` sets ``pipefail`` first or reads ``PIPESTATUS``."""

    piped = [
        (where, script)
        for where, script in ALL_RUN_BLOCKS
        if _TEE_PIPE_RE.search(script) is not None
    ]
    assert len(piped) > 1
    offenders = [where for where, script in piped if not handles_pipe_status(script)]
    assert not offenders, (
        "a pipeline reports the status of `tee` (AGENTS.md, Piped commands):\n"
        + "\n".join(offenders)
    )
