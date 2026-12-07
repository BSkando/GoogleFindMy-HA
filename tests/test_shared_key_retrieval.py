# tests/test_shared_key_retrieval.py
"""Unit and regression tests for ``KeyBackup.shared_key_retrieval``.

These tests drive the entry-scoped shared-key retrieval helper towards full
line/branch coverage and lock in three previously fixed bugs:

* **Cross-account leakage** - the helper must read/write strictly against the
  per-entry ``TokenCache`` it is handed; two account caches must never bleed
  into each other (module docstring lines 13-15).
* **"Five browser windows" guard** - the interactive browser flow may run at
  most once per process; a second attempt must fail fast instead of opening
  another Chrome window (``_browser_flow_attempted`` guard).
* **base64 -> hex self-heal** - a stored base64/base64url/PEM-like value must be
  normalised to hex on first read so later reads stay on the fast hex path.
"""

from __future__ import annotations

import base64
import os
import sys
from collections.abc import Awaitable, Callable
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest

from custom_components.googlefindmy.KeyBackup import shared_key_retrieval as skr
from custom_components.googlefindmy.KeyBackup.vault_web_api import (
    SharedKeyFlowDeadlineError,
)

# A deterministic 32-byte key used across the suite.
_RAW_KEY = bytes(range(32))
_HEX_KEY = _RAW_KEY.hex()


# ---------------------------------------------------------------------------
# Test doubles
# ---------------------------------------------------------------------------


class FakeCache:
    """Duck-typed stand-in for ``TokenCache`` (get/set/get_or_set only).

    Mirrors the real ``is not None`` semantics of ``get_or_set`` so that a
    value stored as ``None`` is treated as absent and triggers regeneration.
    """

    def __init__(self, initial: dict[str, Any] | None = None) -> None:
        self._data: dict[str, Any] = dict(initial or {})
        self.set_calls: list[tuple[str, Any]] = []

    async def get(self, name: str) -> Any:
        return self._data.get(name)

    async def set(self, name: str, value: Any | None) -> None:
        self.set_calls.append((name, value))
        self._data[name] = value

    async def get_or_set(
        self, name: str, generator: Callable[[], Awaitable[Any] | Any]
    ) -> Any:
        existing = self._data.get(name)
        if existing is not None:
            return existing
        candidate = generator()
        if hasattr(candidate, "__await__"):
            candidate = await candidate
        await self.set(name, candidate)
        return candidate


class FailingSetCache(FakeCache):
    """``FakeCache`` whose first ``set`` raises, to exercise the guard path."""

    def __init__(self, initial: dict[str, Any] | None = None) -> None:
        super().__init__(initial)
        self._failed = False

    async def set(self, name: str, value: Any | None) -> None:
        if not self._failed:
            self._failed = True
            raise RuntimeError("simulated cache failure")
        await super().set(name, value)


@pytest.fixture(autouse=True)
def _reset_browser_guard() -> Any:
    """Isolate the module-level one-shot browser-flow guard between tests."""
    skr._browser_flow_attempted = False
    yield
    skr._browser_flow_attempted = False


@pytest.fixture
def tty_stdin(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pretend we are the command-line tool: a terminal *and* the CLI marker.

    A terminal alone is no longer enough. `main.py` sets the marker on its own
    process, because a foreground Home Assistant also has a terminal attached
    and must not reach the browser flow through it.
    """
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.setenv(skr._ENV_CLI_PROCESS, "1")


@pytest.fixture
def tty_stdin_without_cli_marker(monkeypatch: pytest.MonkeyPatch) -> None:
    """A terminal, but not the CLI tool: the Home Assistant foreground case."""
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: True))
    monkeypatch.delenv(skr._ENV_CLI_PROCESS, raising=False)
    monkeypatch.delenv(skr._ENV_ASSUME_INTERACTIVE, raising=False)


@pytest.fixture
def no_tty_stdin(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pretend we run head-less (Home Assistant / non-interactive mode)."""
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: False))
    monkeypatch.delenv(skr._ENV_CLI_PROCESS, raising=False)
    monkeypatch.delenv(skr._ENV_ASSUME_INTERACTIVE, raising=False)


# ---------------------------------------------------------------------------
# _decode_hex_32
# ---------------------------------------------------------------------------


def test_decode_hex_32_plain() -> None:
    assert skr._decode_hex_32(_HEX_KEY) == _RAW_KEY


def test_decode_hex_32_accepts_prefix_whitespace_and_uppercase() -> None:
    spaced = "0X" + " ".join(
        _HEX_KEY[i : i + 2].upper() for i in range(0, len(_HEX_KEY), 2)
    )
    assert skr._decode_hex_32(spaced) == _RAW_KEY


def test_decode_hex_32_pads_odd_length() -> None:
    # 63 hex chars (odd) that pad to a valid 32-byte value: drop one leading "0".
    odd = _HEX_KEY[1:]
    assert len(odd) % 2 == 1
    assert skr._decode_hex_32(odd) == _RAW_KEY


def test_decode_hex_32_rejects_non_hex() -> None:
    with pytest.raises(ValueError, match="non-hex"):
        skr._decode_hex_32("zz" * 32)


def test_decode_hex_32_rejects_wrong_length() -> None:
    with pytest.raises(ValueError, match="invalid length"):
        skr._decode_hex_32("ab" * 16)  # 16 bytes, not 32


def test_decode_hex_32_handles_none_like_empty() -> None:
    with pytest.raises(ValueError, match="invalid length"):
        skr._decode_hex_32("")


# ---------------------------------------------------------------------------
# _decode_base64_like_32
# ---------------------------------------------------------------------------


def test_decode_base64_like_32_standard() -> None:
    encoded = base64.b64encode(_RAW_KEY).decode()
    assert skr._decode_base64_like_32(encoded) == _RAW_KEY


def test_decode_base64_like_32_urlsafe_and_pem_and_whitespace() -> None:
    body = base64.urlsafe_b64encode(_RAW_KEY).decode()
    pem = f"-----BEGIN KEY-----\n{body[:20]}\n{body[20:]}\n-----END KEY-----"
    assert skr._decode_base64_like_32(pem) == _RAW_KEY


def test_decode_base64_like_32_rejects_wrong_length() -> None:
    encoded = base64.b64encode(b"short").decode()
    with pytest.raises(ValueError, match="invalid length"):
        skr._decode_base64_like_32(encoded)


# ---------------------------------------------------------------------------
# _user_scoped_key
# ---------------------------------------------------------------------------


def test_user_scoped_key_format() -> None:
    assert skr._user_scoped_key("alice") == "shared_key_alice"


# ---------------------------------------------------------------------------
# _get_or_generate_shared_key_hex
# ---------------------------------------------------------------------------


async def test_generate_requires_cache() -> None:
    with pytest.raises(ValueError, match="TokenCache instance is required"):
        await skr._get_or_generate_shared_key_hex(cache=None, username=None)  # type: ignore[arg-type]


async def test_generate_returns_cached_entry_scoped_value() -> None:
    cache = FakeCache({skr._CACHE_KEY_BASE: _HEX_KEY})
    result = await skr._get_or_generate_shared_key_hex(cache=cache, username="alice")
    assert result == _HEX_KEY
    assert cache.set_calls == []  # pure cache hit, no writes


async def test_generate_migrates_legacy_user_scoped_key() -> None:
    cache = FakeCache({skr._user_scoped_key("alice"): _HEX_KEY})
    result = await skr._get_or_generate_shared_key_hex(cache=cache, username="alice")
    assert result == _HEX_KEY
    # Migration persists the value under the canonical entry-scoped key.
    assert (skr._CACHE_KEY_BASE, _HEX_KEY) in cache.set_calls


async def test_generate_invokes_generator_when_absent(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_retrieve(**_kwargs: Any) -> str:
        return _HEX_KEY

    monkeypatch.setattr(skr, "_retrieve_shared_key_hex", fake_retrieve)
    cache = FakeCache()
    result = await skr._get_or_generate_shared_key_hex(cache=cache, username=None)
    assert result == _HEX_KEY


async def test_generate_rejects_non_string_generator_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_retrieve(**_kwargs: Any) -> Any:
        return 12345  # not a string

    monkeypatch.setattr(skr, "_retrieve_shared_key_hex", fake_retrieve)
    cache = FakeCache()
    with pytest.raises(RuntimeError, match="non-string value"):
        await skr._get_or_generate_shared_key_hex(cache=cache, username=None)


async def test_force_refresh_clears_then_regenerates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def fake_retrieve(**_kwargs: Any) -> str:
        return _HEX_KEY

    monkeypatch.setattr(skr, "_retrieve_shared_key_hex", fake_retrieve)
    cache = FakeCache({skr._CACHE_KEY_BASE: "deadbeef" * 8})
    result = await skr._get_or_generate_shared_key_hex(
        cache=cache, username="alice", force_refresh=True
    )
    assert result == _HEX_KEY
    # The stale value was explicitly cleared before regeneration.
    assert (skr._CACHE_KEY_BASE, None) in cache.set_calls
    assert (skr._user_scoped_key("alice"), None) in cache.set_calls


async def test_force_refresh_tolerates_clear_failure() -> None:
    cache = FailingSetCache({skr._CACHE_KEY_BASE: _HEX_KEY})
    # The first set() raises; the helper must swallow it and fall back to the
    # still-cached value rather than propagating the error.
    result = await skr._get_or_generate_shared_key_hex(
        cache=cache, username=None, force_refresh=True
    )
    assert result == _HEX_KEY


# ---------------------------------------------------------------------------
# _retrieve_shared_key_hex (TTY gating + one-shot guard)
# ---------------------------------------------------------------------------


async def test_retrieve_raises_in_non_interactive_mode(no_tty_stdin: None) -> None:
    # The absent-key case raises the TYPED SharedKeyUnavailableError (a
    # RuntimeError subclass) so downstream owner-key classification escalates to
    # reauth on the exception type, not the message wording.
    with pytest.raises(
        skr.SharedKeyUnavailableError, match="non-interactive environment"
    ):
        await skr._retrieve_shared_key_hex()
    assert issubclass(skr.SharedKeyUnavailableError, RuntimeError)


async def test_retrieve_returns_interactive_result(
    tty_stdin: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def fake_flow(**_kwargs: Any) -> str:
        return _HEX_KEY

    monkeypatch.setattr(skr, "_interactive_flow_hex", fake_flow)
    assert await skr._retrieve_shared_key_hex() == _HEX_KEY
    # The guard flips so a second call in the same process is refused.
    assert skr._browser_flow_attempted is True


async def test_retrieve_guard_blocks_second_browser_attempt(
    tty_stdin: None,
) -> None:
    """Regression: the browser flow must not open a second Chrome window."""
    skr._browser_flow_attempted = True
    with pytest.raises(RuntimeError, match="already attempted"):
        await skr._retrieve_shared_key_hex()


async def test_retrieve_wraps_interactive_failure(
    tty_stdin: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def boom(**_kwargs: Any) -> str:
        raise ValueError("no chrome")

    monkeypatch.setattr(skr, "_interactive_flow_hex", boom)
    with pytest.raises(RuntimeError, match="Shared key retrieval failed"):
        await skr._retrieve_shared_key_hex()


async def test_retrieve_names_the_alert_deadline_not_chrome(
    tty_stdin: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A sign-in left unfinished is reported as a timeout, never as a Chrome fault."""

    async def deadline(**_kwargs: Any) -> str:
        raise SharedKeyFlowDeadlineError("The sign-in was not finished within 300 s.")

    monkeypatch.setattr(skr, "_interactive_flow_hex", deadline)
    with pytest.raises(RuntimeError) as excinfo:
        await skr._retrieve_shared_key_hex()
    message = str(excinfo.value)
    assert message.startswith("Shared key retrieval timed out:")
    assert "within 300 s" in message
    assert "Chrome" not in message
    assert isinstance(excinfo.value.__cause__, SharedKeyFlowDeadlineError)


# ---------------------------------------------------------------------------
# _interactive_flow_hex
# ---------------------------------------------------------------------------


def _install_fake_flow(monkeypatch: pytest.MonkeyPatch, return_value: Any) -> None:
    """Inject a fake ``shared_key_flow`` module and a pass-through executor."""
    module = ModuleType("custom_components.googlefindmy.KeyBackup.shared_key_flow")
    module.request_shared_key_flow = lambda **_kwargs: return_value  # type: ignore[attr-defined]
    monkeypatch.setitem(
        sys.modules,
        "custom_components.googlefindmy.KeyBackup.shared_key_flow",
        module,
    )

    async def passthrough(func: Callable[..., Any], *args: Any) -> Any:
        return func(*args)

    monkeypatch.setattr(skr, "_run_in_executor", passthrough)


async def test_interactive_flow_accepts_bytes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_fake_flow(monkeypatch, _RAW_KEY)
    assert await skr._interactive_flow_hex() == _HEX_KEY


async def test_interactive_flow_rejects_wrong_length_bytes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_fake_flow(monkeypatch, b"too-short")
    with pytest.raises(RuntimeError, match="invalid length"):
        await skr._interactive_flow_hex()


async def test_interactive_flow_rejects_empty_result(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_fake_flow(monkeypatch, "   ")
    with pytest.raises(RuntimeError, match="empty/invalid result"):
        await skr._interactive_flow_hex()


async def test_interactive_flow_accepts_hex_string(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_fake_flow(monkeypatch, _HEX_KEY)
    assert await skr._interactive_flow_hex() == _HEX_KEY


async def test_interactive_flow_accepts_base64_string(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _install_fake_flow(monkeypatch, base64.urlsafe_b64encode(_RAW_KEY).decode())
    assert await skr._interactive_flow_hex() == _HEX_KEY


# ---------------------------------------------------------------------------
# async_get_shared_key (public API)
# ---------------------------------------------------------------------------


async def test_async_get_shared_key_requires_cache() -> None:
    with pytest.raises(ValueError, match="TokenCache instance is required"):
        await skr.async_get_shared_key(cache=None)  # type: ignore[arg-type]


async def test_async_get_shared_key_hex_fast_path() -> None:
    cache = FakeCache({skr._CACHE_KEY_BASE: _HEX_KEY})
    assert await skr.async_get_shared_key(cache=cache) == _RAW_KEY


async def test_async_get_shared_key_self_heals_base64_to_hex() -> None:
    """Regression: a stored base64 value is normalised to hex on first read."""
    b64_value = base64.urlsafe_b64encode(_RAW_KEY).decode()
    cache = FakeCache({skr._CACHE_KEY_BASE: b64_value})
    result = await skr.async_get_shared_key(cache=cache)
    assert result == _RAW_KEY
    # The cache now holds the normalised hex form, not the original base64.
    assert await cache.get(skr._CACHE_KEY_BASE) == _HEX_KEY


async def test_async_get_shared_key_isolates_accounts() -> None:
    """Regression: per-entry caches must not leak across accounts."""
    key_a = bytes([1]) * 32
    key_b = bytes([2]) * 32
    cache_a = FakeCache({skr._CACHE_KEY_BASE: key_a.hex()})
    cache_b = FakeCache({skr._CACHE_KEY_BASE: key_b.hex()})

    assert await skr.async_get_shared_key(cache=cache_a) == key_a
    assert await skr.async_get_shared_key(cache=cache_b) == key_b
    # Account B's read never wrote into account A's cache and vice versa.
    assert cache_a.set_calls == []
    assert cache_b.set_calls == []


async def test_retrieve_lets_the_install_hint_through(
    tty_stdin: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A missing pip install is not a broken Chrome installation.

    The browser packages are optional (they are not in `manifest.json`), so
    "they are not installed" is an ordinary way for this to fail. The generic
    wrapper tells the user to check their Chrome installation and to re-run,
    neither of which helps; the install command must survive.
    """

    from custom_components.googlefindmy.browser_deps import (
        INSTALL_COMMAND,
        MISSING_BROWSER_PACKAGES_HINT,
    )

    async def missing_packages(**_kwargs: Any) -> str:
        raise RuntimeError(MISSING_BROWSER_PACKAGES_HINT)

    monkeypatch.setattr(skr, "_interactive_flow_hex", missing_packages)

    with pytest.raises(RuntimeError) as excinfo:
        await skr._retrieve_shared_key_hex()

    assert INSTALL_COMMAND in str(excinfo.value)


async def test_retrieve_asks_the_packages_when_the_hint_is_gone(
    tty_stdin: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`request_shared_key_flow` turns every driver failure into `None`.

    By the time the failure arrives here it says "returned empty/invalid
    result", with no trace of the install hint raised inside `create_driver`.
    Matching on the text therefore cannot work for the case that matters; the
    packages themselves still answer.
    """

    from custom_components.googlefindmy import browser_deps
    from custom_components.googlefindmy.browser_deps import INSTALL_COMMAND

    monkeypatch.setattr(browser_deps, "browser_packages_missing", lambda: True)

    async def swallowed(**_kwargs: Any) -> str:
        raise RuntimeError("Interactive shared key flow returned empty/invalid result")

    monkeypatch.setattr(skr, "_interactive_flow_hex", swallowed)

    with pytest.raises(RuntimeError) as excinfo:
        await skr._retrieve_shared_key_hex()

    assert INSTALL_COMMAND in str(excinfo.value)


# ---------------------------------------------------------------------------
# The CLI marker: a terminal is not a command line
# ---------------------------------------------------------------------------


async def test_foreground_home_assistant_cannot_open_the_browser_flow(
    tty_stdin_without_cli_marker: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The regression this guard exists for.

    Home Assistant run in the foreground of a terminal answers ``isatty()`` with
    True. Under the old guard that was enough to open Chrome from inside the
    Home Assistant process, on a bundle without a shared key.
    """

    async def must_not_run(**_kwargs: Any) -> str:
        raise AssertionError("the browser flow must not be reached")

    monkeypatch.setattr(skr, "_interactive_flow_hex", must_not_run)
    skr._browser_flow_attempted = False

    with pytest.raises(skr.SharedKeyUnavailableError, match="not the Google Find My"):
        await skr._retrieve_shared_key_hex()


async def test_the_refusal_names_the_way_out(
    tty_stdin_without_cli_marker: None,
) -> None:
    """A silent loss would be the worse bug; the message has to be actionable."""

    skr._browser_flow_attempted = False
    with pytest.raises(skr.SharedKeyUnavailableError) as excinfo:
        await skr._retrieve_shared_key_hex()

    message = str(excinfo.value)
    assert "main.py" in message
    assert skr._ENV_CLI_PROCESS in message


async def test_an_unattended_cli_run_is_refused(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The marker is necessary, not sufficient.

    `main.py` sets it unconditionally, so a cron job or a container entrypoint
    with redirected stdin carries it too. Opening Chrome there would wait for a
    sign-in nobody can perform.
    """

    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: False))
    monkeypatch.setenv(skr._ENV_CLI_PROCESS, "1")
    monkeypatch.delenv(skr._ENV_ASSUME_INTERACTIVE, raising=False)
    monkeypatch.delenv(skr._ENV_CONTAINER_LOGIN, raising=False)
    skr._browser_flow_attempted = False

    async def must_not_run(**_kwargs: Any) -> str:
        raise AssertionError("the browser flow must not be reached unattended")

    monkeypatch.setattr(skr, "_interactive_flow_hex", must_not_run)

    with pytest.raises(skr.SharedKeyUnavailableError, match="no terminal is attached"):
        await skr._retrieve_shared_key_hex()


async def test_the_assume_interactive_opt_in_admits_a_tty_less_console(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Same opt-in `Auth/auth_flow.py` already offers for IDE run windows."""

    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: False))
    monkeypatch.setenv(skr._ENV_CLI_PROCESS, "1")
    monkeypatch.setenv(skr._ENV_ASSUME_INTERACTIVE, "1")
    skr._browser_flow_attempted = False

    async def fake_flow(**_kwargs: Any) -> str:
        return _HEX_KEY

    monkeypatch.setattr(skr, "_interactive_flow_hex", fake_flow)

    assert await skr._retrieve_shared_key_hex() == _HEX_KEY


async def test_the_container_login_opens_sign_in_two_without_a_tty(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sign-in 2 of 2 follows the container rule of sign-in 1 of 2.

    In the docker-login container Chrome runs inside the container and the user
    drives it through noVNC, so `Auth/auth_flow.py` has no stdin gate there. A
    launcher without a terminal (the Home Assistant add-on feeds stdin from a
    here-string) passed sign-in 1 and was refused at sign-in 2 before Chrome
    opened.
    """

    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: False))
    monkeypatch.setenv(skr._ENV_CLI_PROCESS, "1")
    monkeypatch.delenv(skr._ENV_ASSUME_INTERACTIVE, raising=False)
    monkeypatch.setenv(skr._ENV_CONTAINER_LOGIN, "1")
    skr._browser_flow_attempted = False

    async def fake_flow(**_kwargs: Any) -> str:
        return _HEX_KEY

    monkeypatch.setattr(skr, "_interactive_flow_hex", fake_flow)

    assert await skr._retrieve_shared_key_hex() == _HEX_KEY


def test_the_container_marker_does_not_open_the_flow_outside_the_cli(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The container rule only answers "is someone there", never "is this the CLI"."""

    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: False))
    monkeypatch.delenv(skr._ENV_CLI_PROCESS, raising=False)
    monkeypatch.delenv(skr._ENV_ASSUME_INTERACTIVE, raising=False)
    monkeypatch.setenv(skr._ENV_CONTAINER_LOGIN, "1")

    with pytest.raises(skr.SharedKeyUnavailableError) as excinfo:
        skr._require_attended_cli_session()

    # No terminal is attached here, so the refusal must not claim one.
    assert "a terminal is attached" not in str(excinfo.value)
    assert skr._ENV_CONTAINER_LOGIN in str(excinfo.value)


@pytest.mark.parametrize("value", [None, "1", "0", "true"])
def test_the_container_signal_matches_sign_in_one(
    monkeypatch: pytest.MonkeyPatch, value: str | None
) -> None:
    """Both sign-in steps read the container signal the same way."""

    from custom_components.googlefindmy.Auth import auth_flow

    if value is None:
        monkeypatch.delenv(skr._ENV_CONTAINER_LOGIN, raising=False)
    else:
        monkeypatch.setenv(skr._ENV_CONTAINER_LOGIN, value)
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: False))
    monkeypatch.delenv(skr._ENV_ASSUME_INTERACTIVE, raising=False)

    assert skr._attended_session() is auth_flow.in_container_login()


def test_the_cli_entry_point_sets_the_marker(monkeypatch: pytest.MonkeyPatch) -> None:
    """`main.py` marks its own process, so no user has to know the variable."""

    from custom_components.googlefindmy import main as cli_main

    monkeypatch.delenv(skr._ENV_CLI_PROCESS, raising=False)

    class _Stop(Exception):
        pass

    def _stop_after_marker(_argv: object = None) -> object:
        raise _Stop

    monkeypatch.setattr(cli_main, "_build_cli_parser", _stop_after_marker)

    with pytest.raises(_Stop):
        cli_main._main([])

    assert os.environ.get(skr._ENV_CLI_PROCESS) == "1"


# ---------------------------------------------------------------------------
# Owner-key vault: sink plumbing and the sign-in-only entry point
# ---------------------------------------------------------------------------


def _install_recording_flow(
    monkeypatch: pytest.MonkeyPatch, vault_result: Any = None
) -> dict[str, Any]:
    """Fake ``shared_key_flow`` that records how each entry point was called."""
    record: dict[str, Any] = {"shared": [], "vault_only": 0}
    module = ModuleType("custom_components.googlefindmy.KeyBackup.shared_key_flow")

    def request_shared_key_flow(**kwargs: Any) -> str:
        record["shared"].append(kwargs)
        return _HEX_KEY

    def request_vault_entries_flow() -> Any:
        record["vault_only"] += 1
        return vault_result

    module.request_shared_key_flow = request_shared_key_flow  # type: ignore[attr-defined]
    module.request_vault_entries_flow = request_vault_entries_flow  # type: ignore[attr-defined]
    monkeypatch.setitem(
        sys.modules,
        "custom_components.googlefindmy.KeyBackup.shared_key_flow",
        module,
    )

    async def passthrough(func: Callable[..., Any], *args: Any) -> Any:
        return func(*args)

    monkeypatch.setattr(skr, "_run_in_executor", passthrough)
    return record


async def test_async_get_shared_key_hands_the_vault_sink_to_the_flow(
    tty_stdin: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The sink travels unchanged from the public API down to the browser flow."""
    record = _install_recording_flow(monkeypatch)

    def sink(_result: Any) -> None:
        return None

    assert (
        await skr.async_get_shared_key(cache=FakeCache(), vault_sink=sink) == _RAW_KEY
    )
    assert record["shared"] == [{"vault_sink": sink}]


async def test_async_get_shared_key_without_sink_passes_none(
    tty_stdin: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Callers that know nothing about the vault keep the old behaviour."""
    record = _install_recording_flow(monkeypatch)

    await skr.async_get_shared_key(cache=FakeCache())
    assert record["shared"] == [{"vault_sink": None}]


async def test_cached_shared_key_never_calls_the_vault_sink(
    tty_stdin: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    record = _install_recording_flow(monkeypatch)

    def sink(_result: Any) -> None:
        raise AssertionError("no browser flow, no sink call")

    cache = FakeCache({"shared_key": _HEX_KEY})
    assert await skr.async_get_shared_key(cache=cache, vault_sink=sink) == _RAW_KEY
    assert record["shared"] == []


async def test_vault_entries_interactive_runs_the_sign_in_only_flow(
    tty_stdin: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Returns the flow's result, leaves the one-shot guard alone, writes nothing."""
    sentinel = object()
    record = _install_recording_flow(monkeypatch, vault_result=sentinel)
    started: list[int] = []

    result = await skr.async_fetch_vault_entries_interactive(
        on_start=lambda: started.append(record["vault_only"])
    )

    assert result is sentinel
    assert record == {"shared": [], "vault_only": 1}
    assert started == [0]
    assert skr._browser_flow_attempted is False


async def test_vault_entries_interactive_ignores_a_spent_browser_guard(
    tty_stdin: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The guard belongs to the shared-key flow; it neither blocks nor is reset here."""
    record = _install_recording_flow(monkeypatch, vault_result="r")
    skr._browser_flow_attempted = True

    assert await skr.async_fetch_vault_entries_interactive() == "r"
    assert record["vault_only"] == 1
    assert skr._browser_flow_attempted is True


@pytest.mark.parametrize(
    ("isatty", "marker"),
    [(True, False), (False, True), (False, False)],
    ids=["terminal_without_cli", "cli_without_terminal", "neither"],
)
async def test_vault_entries_interactive_refuses_like_the_shared_key_flow(
    isatty: bool, marker: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Same sessions refused, with the same words, and before any output."""
    monkeypatch.setattr(sys, "stdin", SimpleNamespace(isatty=lambda: isatty))
    monkeypatch.delenv(skr._ENV_ASSUME_INTERACTIVE, raising=False)
    if marker:
        monkeypatch.setenv(skr._ENV_CLI_PROCESS, "1")
    else:
        monkeypatch.delenv(skr._ENV_CLI_PROCESS, raising=False)
    record = _install_recording_flow(monkeypatch)
    started: list[bool] = []

    with pytest.raises(skr.SharedKeyUnavailableError) as vault_only:
        await skr.async_fetch_vault_entries_interactive(
            on_start=lambda: started.append(True)
        )
    with pytest.raises(skr.SharedKeyUnavailableError) as shared:
        await skr._retrieve_shared_key_hex()

    assert str(vault_only.value) == str(shared.value)
    assert record == {"shared": [], "vault_only": 0}
    assert started == []


async def test_vault_entries_interactive_reports_missing_packages_by_type(
    tty_stdin: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unimportable flow module becomes `BrowserPackagesUnusable` with the hint."""
    from custom_components.googlefindmy.browser_deps import (
        INSTALL_COMMAND,
        BrowserPackagesUnusable,
    )

    monkeypatch.setitem(
        sys.modules, "custom_components.googlefindmy.KeyBackup.shared_key_flow", None
    )
    started: list[bool] = []

    with pytest.raises(BrowserPackagesUnusable) as excinfo:
        await skr.async_fetch_vault_entries_interactive(
            on_start=lambda: started.append(True)
        )

    assert INSTALL_COMMAND in str(excinfo.value)
    assert started == []


async def test_retrieve_shared_key_reraises_unusable_browser_packages(
    tty_stdin: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A `BrowserPackagesUnusable` from the flow leaves unchanged, same instance."""
    from custom_components.googlefindmy.browser_deps import BrowserPackagesUnusable

    original = BrowserPackagesUnusable("chrome is installed but broken")

    async def _flow(*, vault_sink: object = None) -> str:
        raise original

    monkeypatch.setattr(skr, "_interactive_flow_hex", _flow)
    monkeypatch.setattr(skr, "_browser_flow_attempted", False)

    with pytest.raises(BrowserPackagesUnusable) as excinfo:
        await skr._retrieve_shared_key_hex()

    assert excinfo.value is original


# ---------------------------------------------------------------------------
# Account check of sign-in 2 of 2: the expected account travels to the flow
# only when it is set, and a mismatch leaves unchanged.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_async_get_shared_key_hands_the_expected_account_to_the_flow(
    tty_stdin: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    """With an account it is passed on; without, the call stays as before."""
    record = _install_recording_flow(monkeypatch)

    await skr.async_get_shared_key(cache=FakeCache(), expected_account="a@x")

    assert record["shared"] == [{"vault_sink": None, "expected_account": "a@x"}]


@pytest.mark.asyncio
async def test_retrieve_shared_key_passes_an_account_mismatch_through(
    tty_stdin: None,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The mismatch keeps its type and is not logged as a failed flow."""
    from custom_components.googlefindmy.KeyBackup import vault_web_api  # noqa: PLC0415

    mismatch_type: type[Exception] = vault_web_api.SignInAccountMismatch
    original = mismatch_type("masked text")

    async def _flow(**_kwargs: object) -> str:
        raise original

    monkeypatch.setattr(skr, "_interactive_flow_hex", _flow)
    monkeypatch.setattr(skr, "_browser_flow_attempted", False)

    with pytest.raises(Exception) as excinfo:
        await skr._retrieve_shared_key_hex(expected_account="a@x")

    assert excinfo.value is original
    assert "Interactive shared key flow failed" not in caplog.text
