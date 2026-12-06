# tests/test_guard_socket_blocked_fails.py
"""A swallowed network refusal still fails the test.

pytest-socket refuses a connection to anything but loopback by raising, and
code under test may catch that (Home Assistant's ``async_get_source_ip`` does).
The guard ``fail_on_blocked_socket`` in ``tests/conftest.py`` records the
refusal where it is created.  This test runs an inner pytest session in the
repository, so the real ``tests/conftest.py`` loads, and checks that the inner
case fails and names the refused host.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from tests.helpers.socket_guard_probe_case import PROBE_HOST

_REPO = Path(__file__).resolve().parents[1]
_INNER_CASE = "tests/helpers/socket_guard_probe_case.py"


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


def test_a_swallowed_refusal_fails_the_test_and_names_the_host() -> None:
    """The inner case swallows the refusal; the guard must fail it anyway."""

    result = _run_inner_case()
    output = result.stdout + result.stderr

    assert result.returncode == 1, output
    # The fixture's name proves the real tests/conftest.py was loaded.
    assert "fail_on_blocked_socket" in output, output
    assert f'"{PROBE_HOST}"' in output, output
