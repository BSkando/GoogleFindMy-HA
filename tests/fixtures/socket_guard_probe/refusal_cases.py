# tests/fixtures/socket_guard_probe/refusal_cases.py
"""Inner cases for the network guard test.

Only ``tests/test_guard_socket_blocked_fails.py`` runs this file, as an
explicit argument of an inner pytest run, and imports its two constants;
without the ``test_`` prefix normal collection skips it.  Each case reaches a non-loopback address and swallows
the refusal, the way ``homeassistant.components.network.util`` does, so only
the guard ``fail_on_blocked_socket`` in ``tests/conftest.py`` can make it fail.
Besides the plain case they cover two spots a per-test fixture would miss (a
module fixture and a test that undoes its ``monkeypatch``) and phases that
end badly anyway (an error, a skip, an expected failure): their report must
stay with them, so an innocent test after them must get none.
"""

from __future__ import annotations

import contextlib
import socket
from collections.abc import Iterator

import pytest

#: TEST-NET-1 (RFC 5737): reserved for documentation, never routed.
PROBE_HOST = "192.0.2.1"

#: Reports the guard must make for this file, by test phase: three fixtures
#: in setup, six test bodies in call.  One more anywhere means a report moved on
#: to an innocent test.
EXPECTED_REPORTS = {"setup": 3, "call": 6}


def _swallowed_connect() -> None:
    """Connect to the documentation address and swallow whatever is raised."""

    with contextlib.suppress(Exception):
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            sock.connect((PROBE_HOST, 9))
        finally:
            sock.close()


@pytest.fixture(scope="module")
def module_level_refusal() -> Iterator[None]:
    """Reach the network while a module fixture is set up."""

    _swallowed_connect()
    yield


def test_a_swallowed_refusal() -> None:
    """SocketConnectBlockedError, raised in the test body."""

    _swallowed_connect()


def test_a_refusal_in_a_module_fixture(module_level_refusal: None) -> None:
    """The refusal happened before any function fixture was set up."""


def test_a_refusal_after_monkeypatch_undo(monkeypatch: pytest.MonkeyPatch) -> None:
    """Undoing the test's own patches must not switch the guard off."""

    monkeypatch.undo()
    _swallowed_connect()


@pytest.fixture
def refusal_then_broken_setup() -> Iterator[None]:
    """Reach the network, then fail the setup for an unrelated reason."""

    _swallowed_connect()
    raise RuntimeError("setup broke after the refusal")
    yield  # pragma: no cover - never reached


def test_a_refusal_in_a_setup_that_fails(refusal_then_broken_setup: None) -> None:
    """The setup error must carry the report."""


def test_innocent_after_a_failed_setup() -> None:
    """Must get no report from the test before."""


def test_a_refusal_then_a_failing_assert() -> None:
    """The assertion error must carry the report."""

    _swallowed_connect()
    raise AssertionError("the test fails on its own")


def test_innocent_after_a_failed_call() -> None:
    """Must get no report from the test before."""


def test_a_refusal_then_a_skip() -> None:
    """A skip must not hide the refusal."""

    _swallowed_connect()
    pytest.skip("skipped after the refusal")


@pytest.mark.xfail(reason="fails on purpose after the refusal", strict=True)
def test_a_refusal_in_an_expected_failure() -> None:
    """The xfail marker must not swallow the refusal."""

    _swallowed_connect()
    raise AssertionError("expected")


@pytest.mark.xfail(reason="expected to fail, but only the refusal happens")
def test_a_refusal_in_an_xfail_test_that_returns() -> None:
    """The xfail marker must not swallow the guard's own failure either."""

    _swallowed_connect()


@pytest.fixture
def refusal_in_a_quiet_setup() -> Iterator[None]:
    """Reach the network during setup and otherwise succeed."""

    _swallowed_connect()
    yield


@pytest.mark.xfail(reason="the setup refusal must still fail the test")
def test_a_refusal_in_the_setup_of_an_xfail_test(
    refusal_in_a_quiet_setup: None,
) -> None:
    """The xfail marker must not hide a refusal during setup."""


def test_innocent_after_a_skip_and_an_xfail() -> None:
    """Must get no report from the tests before."""
