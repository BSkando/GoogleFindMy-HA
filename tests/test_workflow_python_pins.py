# tests/test_workflow_python_pins.py
"""Every ``actions/setup-python`` step requests a concrete Python minor version.

A floating request such as ``'3.x'`` follows the newest CPython release the day
it appears. ``semgrep.yml`` used ``'3.x'`` until 2026-12: in late October 2026
it moved to Python 3.15, for which Semgrep publishes no wheels (they declare
cp310 to cp314). pip installed the generic wheel anyway, ``semgrep-core``
crashed with exit code -11 in the runs checked, and the job stayed green. The first
crashing run was 40872028836 (2026-10-29, CPython 3.15.1, Semgrep 1.182.1),
the last good one 40290023778 (2026-10-26).

The value is resolved the way the runner resolves it: a literal is taken as is,
``${{ env.NAME }}`` is looked up in the step, job and workflow ``env`` (in that
order), and ``${{ matrix.NAME }}`` expands to every entry of the job's matrix
list and ``include`` entries. An expression the test cannot resolve fails, so a
new form of indirection cannot hide a floating version. A value YAML reads as a
number fails too: ``python-version: 3.10`` is the float 3.1.

Not seen (declared limits): local composite actions and reusable workflows
(``uses: ./...``, ``workflow_call``; none exist on 2026-12-07), and jobs that run
the runner's system Python without ``setup-python`` (``addon-build.yml`` and the
hassfest job in ``ci.yml`` do, standard library only). Those use whatever the
runner image ships and are outside this check.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
WORKFLOW_DIR = REPO_ROOT / ".github" / "workflows"

# A concrete minor ("3.14") or patch ("3.14.2") release. Everything else floats:
# "3.x", "3", "latest", ranges such as ">=3.13", pre-release suffixes.
_CONCRETE_RE = re.compile(r"3\.\d+(?:\.\d+)?")
_EXPRESSION_RE = re.compile(
    r"\$\{\{\s*(?P<scope>env|matrix)\.(?P<name>[A-Za-z0-9_-]+)\s*\}\}"
)


@dataclass(frozen=True)
class PythonRequest:
    """One ``python-version`` value of a ``setup-python`` step after resolution."""

    location: str
    raw: str
    resolved: tuple[str, ...]


def _matrix_values(job: dict[str, Any], name: str) -> list[str]:
    matrix = (job.get("strategy") or {}).get("matrix") or {}
    values: list[str] = []
    listed = matrix.get(name)
    if isinstance(listed, list):
        values.extend(_as_version_text(item) for item in listed)
    for entry in matrix.get("include") or []:
        if isinstance(entry, dict) and name in entry:
            values.append(_as_version_text(entry[name]))
    return values


def _as_version_text(value: Any) -> str:
    """Return ``value`` as text; a non-string becomes a marker that never matches.

    YAML reads an unquoted ``3.10`` as the float 3.1, so ``str()`` would turn a
    wrong value into a valid-looking one.
    """

    if isinstance(value, str):
        return value.strip()
    return f"<{type(value).__name__} {value!r}>"


def resolve_python_version(
    raw: Any,
    *,
    step: dict[str, Any],
    job: dict[str, Any],
    workflow: dict[str, Any],
) -> tuple[str, ...]:
    """Return the version strings ``raw`` stands for, or ``()`` if unresolvable."""

    text = _as_version_text(raw)
    match = _EXPRESSION_RE.fullmatch(text)
    if match is None:
        return () if "${{" in text else (text,)
    name = match.group("name")
    if match.group("scope") == "matrix":
        return tuple(_matrix_values(job, name))
    for owner in (step, job, workflow):
        env = owner.get("env") or {}
        if name in env:
            return (_as_version_text(env[name]),)
    return ()


def is_concrete(version: str) -> bool:
    """Return whether ``version`` names a fixed CPython release."""

    return bool(_CONCRETE_RE.fullmatch(version))


def requests_from_workflow(workflow: dict[str, Any], label: str) -> list[PythonRequest]:
    """Return the ``python-version`` requests of every setup-python step."""

    requests: list[PythonRequest] = []
    for job_id, job in (workflow.get("jobs") or {}).items():
        for index, step in enumerate(job.get("steps") or []):
            # GitHub resolves owner and repository case-insensitively.
            uses = str(step.get("uses", "")).lower()
            if not uses.startswith("actions/setup-python@"):
                continue
            raw = (step.get("with") or {}).get("python-version")
            location = f"{label}: jobs.{job_id}.steps[{index}]"
            resolved = resolve_python_version(
                raw, step=step, job=job, workflow=workflow
            )
            requests.append(
                PythonRequest(location=location, raw=str(raw), resolved=resolved)
            )
    return requests


def _collect_requests() -> list[PythonRequest]:
    requests: list[PythonRequest] = []
    for path in sorted(WORKFLOW_DIR.glob("*.y*ml")):
        workflow = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        requests.extend(
            requests_from_workflow(workflow, str(path.relative_to(REPO_ROOT)))
        )
    return requests


REQUESTS = _collect_requests()


def test_setup_python_steps_are_found() -> None:
    """The scan sees the known steps; an empty scan would pass every check."""

    locations = {request.location.split(":")[0] for request in REQUESTS}
    assert {
        ".github/workflows/ci.yml",
        ".github/workflows/semgrep.yml",
        ".github/workflows/ha-dependency-check.yml",
    } <= locations


@pytest.mark.parametrize("request_", REQUESTS, ids=lambda item: item.location)
def test_python_version_is_concrete(request_: PythonRequest) -> None:
    """Every requested version resolves to a fixed ``3.N`` or ``3.N.M`` release."""

    assert request_.resolved, (
        f"{request_.location}: python-version {request_.raw!r} could not be resolved; "
        "use a literal, an env value or a matrix list"
    )
    floating = [value for value in request_.resolved if not is_concrete(value)]
    assert not floating, (
        f"{request_.location}: python-version {request_.raw!r} floats ({floating}); "
        'pin a concrete minor such as "3.14"'
    )


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("3.14", True),
        ("3.14.2", True),
        ("3.x", False),
        ("3", False),
        ("latest", False),
        (">=3.13", False),
        ("3.15-dev", False),
        ("None", False),
    ],
)
def test_is_concrete(value: str, expected: bool) -> None:
    """The pattern accepts fixed releases only."""

    assert is_concrete(value) is expected


def test_resolve_python_version_forms() -> None:
    """Literals, env lookups (step before job before workflow) and matrix lists resolve."""

    workflow: dict[str, Any] = {"env": {"PY": "3.12"}}
    job: dict[str, Any] = {
        "env": {"PY": "3.13"},
        "strategy": {
            "matrix": {"py": ["3.14"], "include": [{"py": "3.13"}, {"other": 1}]}
        },
    }
    step: dict[str, Any] = {"env": {"PY": "3.14"}}

    assert resolve_python_version("3.14", step={}, job={}, workflow={}) == ("3.14",)
    assert resolve_python_version(
        "${{ env.PY }}", step=step, job=job, workflow=workflow
    ) == ("3.14",)
    assert resolve_python_version(
        "${{ env.PY }}", step={}, job=job, workflow=workflow
    ) == ("3.13",)
    assert resolve_python_version(
        "${{ env.PY }}", step={}, job={}, workflow=workflow
    ) == ("3.12",)
    assert resolve_python_version(
        "${{ matrix.py }}", step={}, job=job, workflow={}
    ) == ("3.14", "3.13")
    assert (
        resolve_python_version("${{ env.MISSING }}", step={}, job={}, workflow={}) == ()
    )
    assert (
        resolve_python_version("${{ inputs.py }}", step={}, job={}, workflow={}) == ()
    )
    assert (
        resolve_python_version("${{ matrix.py }}", step={}, job={}, workflow={}) == ()
    )


def test_yaml_number_is_not_a_version() -> None:
    """An unquoted ``3.10`` is the float 3.1 and must not pass as "3.1"."""

    workflow = yaml.safe_load(
        """
jobs:
  a:
    strategy:
      matrix:
        py: [3.10]
    steps:
      - uses: actions/setup-python@abc
        with:
          python-version: 3.10
      - uses: actions/setup-python@abc
        with:
          python-version: ${{ matrix.py }}
"""
    )
    requests = requests_from_workflow(workflow, "inline")
    assert len(requests) == 2
    for request_ in requests:
        assert not any(is_concrete(value) for value in request_.resolved)


def test_uses_is_matched_case_insensitively() -> None:
    """``Actions/Setup-Python@`` runs the same action and is checked as well."""

    workflow: dict[str, Any] = {
        "jobs": {
            "a": {
                "steps": [
                    {
                        "uses": "Actions/Setup-Python@abc",
                        "with": {"python-version": "3.x"},
                    },
                    {"uses": "actions/checkout@abc"},
                ]
            }
        }
    }
    requests = requests_from_workflow(workflow, "inline")
    assert [r.resolved for r in requests] == [("3.x",)]
    assert not is_concrete("3.x")


def test_missing_python_version_is_not_concrete() -> None:
    """A setup-python step without ``python-version`` floats with the runner."""

    workflow: dict[str, Any] = {
        "jobs": {"a": {"steps": [{"uses": "actions/setup-python@abc"}]}}
    }
    (request_,) = requests_from_workflow(workflow, "inline")
    assert not any(is_concrete(value) for value in request_.resolved)
