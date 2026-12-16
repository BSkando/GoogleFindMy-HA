# tests/test_guard_socket_blocked_fails.py
"""A swallowed network refusal still fails the test.

pytest-socket refuses a connection to anything but loopback by raising, and
code under test may catch that (Home Assistant's ``async_get_source_ip`` does).
The guard ``fail_on_blocked_socket`` in ``tests/conftest.py`` records the
refusal where it is created and fails the test phase it happened in.  This
test runs an inner pytest session in the repository, so the real
``tests/conftest.py`` loads, and counts the guard's reports per phase.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from tests.fixtures.socket_guard_probe.refusal_cases import (
    EXPECTED_REPORTS,
    PROBE_HOST,
)

_REPO = Path(__file__).resolve().parents[1]
_INNER_CASE = "tests/fixtures/socket_guard_probe/refusal_cases.py"


def _run_inner_case() -> subprocess.CompletedProcess[str]:
    """Run the inner case with the repository's own conftest, no coverage."""

    return subprocess.run(  # noqa: S603 - fixed argv, no shell, no user input
        [
            sys.executable,
            "-m",
            "pytest",
            "-p",
            "no:cacheprovider",
            "-q",
            "-rN",
            # In CI this plugin repeats every failure as a ``::error``
            # annotation, which would double the reports counted below.
            "-p",
            "no:pytest_github_actions_annotate_failures",
            # Home Assistant 2026.12 swaps httpx for httpx2 on import and
            # refuses once httpx is loaded, which the respx plugin does first.
            "-p",
            "no:respx",
            "-o",
            "addopts=",
            _INNER_CASE,
        ],
        cwd=_REPO,
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
        env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"},
    )


def test_every_swallowed_refusal_is_reported_in_its_phase() -> None:
    """The inner cases swallow their refusals; the guard must report each one."""

    result = _run_inner_case()
    output = result.stdout + result.stderr

    assert result.returncode == 1, output
    # Only the guard in the real tests/conftest.py writes this message.
    reports = {
        phase: output.count(
            "fail_on_blocked_socket: the test tried to reach the network "
            f"1 time(s) during {phase};"
        )
        for phase in EXPECTED_REPORTS
    }
    assert reports == EXPECTED_REPORTS, output
    assert f'"{PROBE_HOST}"' in output, output
