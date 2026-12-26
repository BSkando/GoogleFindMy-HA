# tests/test_semgrep_workflow_exit_codes.py
"""A failed Semgrep scan turns the job red and leaves no result file behind.

Semgrep exits with 0 or 1 when the scan completed (without ``--error`` it
exits 0 even with findings) and with 2 and above when the scan failed (a
crash, an unreachable registry, a usage error). Until 2026-12 the two
scan steps of ``.github/workflows/semgrep.yml`` turned exit code 2 into an empty
result with a ``::notice`` and ``exit 0``. When ``semgrep-core`` crashed in
the runs checked from 2026-10-29 on (first: 40872028836, Python 3.15), those
runs stayed green without scanning anything.

Semgrep also writes its output file when it fails: on a ``SemgrepError`` it
calls ``output_handler.output({}, ...)`` before re-raising (Semgrep 1.188.0,
``semgrep/commands/scan.py``). That SARIF is empty and carries the real driver
name ``Semgrep OSS``; uploaded, it could close open Semgrep alerts. A
failed step therefore removes the file, so the upload step, which runs only
when ``semgrep.sarif`` exists, is skipped.

The tests run each ``run:`` block verbatim with ``bash -e`` (the runner's form
for a step without ``shell:``) and the stub ``semgrep`` from
``tests/fixtures/semgrep_stub/`` first on ``PATH``.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = REPO_ROOT / ".github" / "workflows" / "semgrep.yml"

# (step name, output file the step owns)
SCAN_STEPS = (
    ("Run Semgrep scan (JSON)", "semgrep.json"),
    ("Run Semgrep scan (SARIF)", "semgrep.sarif"),
)
BASE_SHA = "0123456789abcdef0123456789abcdef01234567"

# Stand-in for the scanner, see tests/fixtures/semgrep_stub/__init__.py.
STUB_SOURCE = REPO_ROOT / "tests" / "fixtures" / "semgrep_stub" / "semgrep.py"


def _job() -> dict[str, Any]:
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    job: dict[str, Any] = workflow["jobs"]["semgrep"]
    # bash -e below is the runner's shell only while no default overrides it.
    for scope, owner in (("workflow", workflow), ("job", job)):
        shell = (owner.get("defaults") or {}).get("run", {}).get("shell")
        assert shell is None, f"{scope} sets defaults.run.shell={shell!r}"
    return job


def _step(name: str) -> dict[str, Any]:
    steps = [step for step in _job()["steps"] if step.get("name") == name]
    assert len(steps) == 1, (
        f"expected exactly one step named {name!r}, got {len(steps)}"
    )
    step: dict[str, Any] = steps[0]
    assert "shell" not in step, f"the step sets shell={step['shell']!r}"
    return step


def _run_block(name: str) -> str:
    step = _step(name)
    run = step["run"]
    assert isinstance(run, str)
    # The runner substitutes expressions before bash sees the script; running
    # it verbatim here is only the same script if there are none.
    assert "${{" not in run, (
        f"{name}: the run block must reach its inputs through env only"
    )
    assert set(step.get("env") or {}) == {"BASE_SHA"}, (
        f"{name}: env changed; extend this test"
    )
    return run


def _stub_env(
    tmp_path: Path, *, rc: int, content: str = ""
) -> tuple[Path, dict[str, str]]:
    """Install the stub ``semgrep`` and return its directory and the step env."""

    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    stub = bin_dir / "semgrep"
    shutil.copyfile(STUB_SOURCE, stub)
    stub.chmod(0o755)
    env = {
        # The stub's ``#!/usr/bin/env python3`` must find the interpreter that
        # runs pytest, also when its venv is not activated.
        "PATH": os.pathsep.join(
            (str(bin_dir), str(Path(sys.executable).parent), os.environ["PATH"])
        ),
        "HOME": str(tmp_path),
        "BASE_SHA": BASE_SHA,
        "STUB_RC": str(rc),
        "STUB_CONTENT": content,
        "STUB_ARGS": str(tmp_path / "args"),
    }
    return bin_dir, env


def _run_in(
    work: Path, name: str, env: dict[str, str]
) -> subprocess.CompletedProcess[str]:
    bash = shutil.which("bash")
    assert bash is not None
    return subprocess.run(  # noqa: S603 - fixed interpreter, script from the repo
        [bash, "-e", "-c", _run_block(name)],
        cwd=work,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )


def _execute(
    tmp_path: Path, name: str, *, rc: int, content: str = ""
) -> tuple[subprocess.CompletedProcess[str], list[str]]:
    _, env = _stub_env(tmp_path, rc=rc, content=content)
    work = tmp_path / "work"
    work.mkdir()
    result = _run_in(work, name, env)
    args_file = Path(env["STUB_ARGS"])
    args = (
        args_file.read_text(encoding="utf-8").splitlines() if args_file.exists() else []
    )
    return result, args


@pytest.mark.parametrize(("name", "output"), SCAN_STEPS)
@pytest.mark.parametrize("rc", [2, 3, 7])
def test_failed_scan_fails_step_and_removes_partial_output(
    tmp_path: Path, name: str, output: str, rc: int
) -> None:
    """Exit code 2 or above: the step fails, says why, and leaves no result file."""

    result, _ = _execute(tmp_path, name, rc=rc, content='{"results": []}')

    assert result.returncode == rc, result.stdout + result.stderr
    assert f"::error::Semgrep exited with code {rc}" in result.stdout
    assert not (tmp_path / "work" / output).exists(), (
        f"{output} survived a failed scan; the upload step would publish it"
    )


@pytest.mark.parametrize(("name", "output"), SCAN_STEPS)
def test_failed_scan_without_partial_output_still_fails(
    tmp_path: Path, name: str, output: str
) -> None:
    """The removal must not depend on Semgrep having written a file."""

    result, _ = _execute(tmp_path, name, rc=2)

    assert result.returncode == 2
    assert not (tmp_path / "work" / output).exists()


@pytest.mark.parametrize(("name", "output"), SCAN_STEPS)
@pytest.mark.parametrize("rc", [0, 1])
def test_completed_scan_passes_and_keeps_result(
    tmp_path: Path, name: str, output: str, rc: int
) -> None:
    """Exit code 0 or 1 is a finished scan; the gate step judges the findings."""

    content = '{"results": [], "runs": []}'
    result, args = _execute(tmp_path, name, rc=rc, content=content)

    assert result.returncode == 0, result.stdout + result.stderr
    assert "::error::" not in result.stdout
    assert (tmp_path / "work" / output).exists()
    assert args[args.index("--baseline-commit") + 1] == BASE_SHA
    assert f"--output={output}" in args


def test_json_step_writes_empty_result_when_semgrep_wrote_nothing(
    tmp_path: Path,
) -> None:
    """A finished JSON scan without a file still hands the gate a readable result."""

    result, _ = _execute(tmp_path, "Run Semgrep scan (JSON)", rc=0)

    assert result.returncode == 0
    assert (tmp_path / "work" / "semgrep.json").read_text(encoding="utf-8").strip() == (
        '{"results": []}'
    )


def test_failed_json_scan_removes_a_sarif_from_the_checkout(tmp_path: Path) -> None:
    """The SARIF step is skipped after a failed JSON step; no SARIF may be left."""

    work = tmp_path / "work"
    work.mkdir()
    (work / "semgrep.sarif").write_text("{}", encoding="utf-8")
    _, env = _stub_env(tmp_path, rc=2)

    result = _run_in(work, "Run Semgrep scan (JSON)", env)

    assert result.returncode == 2
    assert not (work / "semgrep.sarif").exists()
    assert not (work / "semgrep.json").exists()


def test_gate_step_runs_whenever_a_json_result_exists() -> None:
    """A failed SARIF scan must not hide the findings of a completed JSON scan."""

    gate = [
        s
        for s in _job()["steps"]
        if s.get("name") == "Fail on error, high or critical findings"
    ]
    assert len(gate) == 1
    condition = gate[0]["if"]
    assert "!cancelled()" in condition
    assert "hashFiles('semgrep.json') != ''" in condition


def test_upload_step_runs_only_with_a_sarif_file() -> None:
    """The upload condition is what makes removing the file sufficient."""

    upload = [
        s for s in _job()["steps"] if s.get("name") == "Upload Semgrep SARIF results"
    ]
    assert len(upload) == 1
    assert "hashFiles('semgrep.sarif') != ''" in upload[0]["if"]
