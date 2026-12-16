# tests/test_login_helper_output.py
"""What the standalone login shows in its terminal, and when it ends.

Three things went wrong in a login on a real account (2026-12-10): ``--debug``
printed the Google bearer token (``hpack`` logs every HTTP/2 header), one line
per browser poll (``urllib3``) pushed the instructions out of view, and the
container stayed open at the tracker menu although the login was done.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from custom_components.googlefindmy import main as cli_main
from custom_components.googlefindmy.NovaApi.ListDevices import (
    nbe_list_devices as nbe,
)
from tests.test_cli_entry_selection import _DummyCache, _install_cli_stubs
from tests.test_main_cli_single_publish import (
    _STORED_PUSH_DATA,
    _bootstrap_world,
    _Fcm,
    _install_steps,
)

_CONTAINER = "GOOGLEFINDMY_CONTAINER_LOGIN"
_ADDON = "GOOGLEFINDMY_ADDON_LOGIN"
_CLEARTEXT = "GFMY_CLEARTEXT"
_TOUCHED_LOGGERS = (
    "",
    "__main__",
    "custom_components.googlefindmy",
    "hpack",
    "selenium",
    "urllib3.connectionpool",
)


@pytest.fixture(autouse=True)
def _outside_the_container(monkeypatch: pytest.MonkeyPatch) -> None:
    """The developer's own environment must not decide these tests."""
    monkeypatch.delenv(_CONTAINER, raising=False)
    monkeypatch.delenv(_ADDON, raising=False)
    monkeypatch.delenv(_CLEARTEXT, raising=False)


# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------


@contextmanager
def _bare_logging() -> Iterator[None]:
    """Give the test a process without root handlers, as the CLI starts with.

    ``basicConfig`` does nothing once pytest has installed its handlers, so a
    test that leaves them in place would measure pytest's levels. A context
    manager, not a fixture: pytest adds its handlers after the fixtures ran.
    """
    root = logging.getLogger()
    handlers = root.handlers[:]
    levels = {name: logging.getLogger(name).level for name in _TOUCHED_LOGGERS}
    root.handlers[:] = []
    for name in _TOUCHED_LOGGERS[1:]:
        logging.getLogger(name).setLevel(logging.NOTSET)
    try:
        yield
    finally:
        root.handlers[:] = handlers
        for name, level in levels.items():
            logging.getLogger(name).setLevel(level)


def test_debug_shows_this_package_and_neither_token_nor_browser_polls(
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The header goes through the real ``hpack``, which logs it at DEBUG."""
    from hpack import Encoder

    token = "-".join(("stand", "in", "token"))
    with _bare_logging():
        cli_main._configure_cli_logging(debug_flag=True, env={})
        Encoder().encode([("authorization", f"Bearer {token}")])
        logging.getLogger("urllib3.connectionpool").debug("poll-line 404")
        logging.getLogger("a_library_added_later").debug("foreign-debug-line")
        logging.getLogger("a_library_added_later").info("foreign-info-line")
        logging.getLogger("__main__").debug("script-line")
        logging.getLogger("custom_components.googlefindmy.Auth.x").debug("package-line")

    err = capsys.readouterr().err
    assert token not in err
    assert "poll-line" not in err
    assert "foreign-debug-line" not in err
    assert "foreign-info-line" in err
    assert "script-line" in err
    assert "package-line" in err


def test_a_normal_run_shows_warnings_only(capsys: pytest.CaptureFixture[str]) -> None:
    """Without ``--debug`` nothing competes with the sign-in instructions."""
    with _bare_logging():
        cli_main._configure_cli_logging(debug_flag=False, env={})
        for name in ("__main__", "custom_components.googlefindmy.Auth.x", "other"):
            logging.getLogger(name).info("quiet-line")
            logging.getLogger(name).warning("warning-line %s", name)

    err = capsys.readouterr().err
    assert "quiet-line" not in err
    assert err.count("warning-line") == 3


# ---------------------------------------------------------------------------
# Did this run sign in?
# ---------------------------------------------------------------------------


def test_sign_in_one_reports_whether_it_ran(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from custom_components.googlefindmy.Auth import auth_flow

    path = tmp_path / "secrets.json"
    monkeypatch.setenv("GOOGLEFINDMY_SECRETS_PATH", str(path))
    monkeypatch.setattr(
        auth_flow,
        "request_oauth_account_token_flow",
        lambda: ("oauth-value", "user@example.com"),
    )

    assert cli_main._ensure_authenticated() is True
    assert json.loads(path.read_text(encoding="utf-8"))["oauth_token"] == "oauth-value"
    assert cli_main._ensure_authenticated() is False


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("key_refreshed", "versions_written", "expected"),
    [(False, False, False), (True, False, True), (False, True, True)],
    ids=["nothing-stored", "new-shared-key", "versions-only"],
)
async def test_the_vault_step_reports_whether_it_stored_a_result(
    monkeypatch: pytest.MonkeyPatch,
    key_refreshed: bool,
    versions_written: bool,
    expected: bool,
) -> None:
    async def _shared(_cache: object, vault_sink: Any) -> None:
        vault_sink.shared_key_refreshed = key_refreshed

    async def _owner(_cache: object) -> None:
        return None

    async def _versions(_cache: object, _sink: object) -> bool:
        return versions_written

    monkeypatch.setattr(cli_main, "_ensure_shared_key", _shared)
    monkeypatch.setattr(cli_main, "_ensure_owner_key", _owner)
    monkeypatch.setattr(cli_main, "_ensure_owner_key_versions", _versions)

    assert await cli_main._ensure_vault_keys(object()) is expected


def test_the_run_hands_the_sign_in_result_to_the_bootstrap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[object] = []

    async def _bootstrap(*args: object) -> None:
        seen.append(args[2])

    monkeypatch.setattr(cli_main, "_configure_cli_logging", lambda **_kw: None)
    monkeypatch.setattr(cli_main, "_register_file_cache", lambda _entry: object())
    monkeypatch.setattr(cli_main, "_run_cli_bootstrap", _bootstrap)
    for signed_in in (True, False):
        monkeypatch.setattr(
            cli_main, "_ensure_authenticated", lambda result=signed_in: result
        )
        cli_main._main([])

    assert seen == [True, False]


# ---------------------------------------------------------------------------
# The end of the run
# ---------------------------------------------------------------------------


async def _finish(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *,
    signed_in: bool,
    vault_stored: bool,
    push_stored: bool = True,
) -> int:
    """Run the bootstrap into the real tracker list; return the menu prompts."""
    tracker_list = nbe._async_cli_main
    cache, _path, _writes = _bootstrap_world(
        monkeypatch, tmp_path, {"username": "user@example.com", "oauth_token": "o"}
    )
    _install_steps(monkeypatch)
    monkeypatch.setattr(nbe, "_async_cli_main", tracker_list)

    async def _vault(_cache: object) -> bool:
        return vault_stored

    async def _waited(_cache: object) -> None:
        return None

    async def _no_receiver(_cache: object) -> Any:
        return _Fcm()

    if not push_stored:
        monkeypatch.setattr(cli_main, "_setup_fcm_receiver", _no_receiver)
    monkeypatch.setattr(cli_main, "_ensure_vault_keys", _vault)
    monkeypatch.setattr(cli_main, "_await_push_credentials", _waited)
    _install_cli_stubs(monkeypatch, _DummyCache("entry-one"), None)
    prompts: list[str] = []

    def _quit(prompt: str = "") -> str:
        prompts.append(prompt)
        return "q"

    monkeypatch.setattr("builtins.input", _quit)
    await cli_main._run_cli_bootstrap(cache, "entry-one", signed_in)
    return len(prompts)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("signed_in", "vault_stored"), [(True, False), (False, True), (True, True)]
)
async def test_a_container_login_ends_without_a_key_press(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    signed_in: bool,
    vault_stored: bool,
) -> None:
    monkeypatch.setenv(_CONTAINER, "1")

    prompts = await _finish(
        monkeypatch, tmp_path, signed_in=signed_in, vault_stored=vault_stored
    )

    out = capsys.readouterr().out
    assert prompts == 0
    listed = out.index("1. Tracker: id-1")
    note = out.index("The login is complete;")
    assert listed < note < out.index("start the login again") < out.index("Goodbye!")
    assert out.endswith("Goodbye!\n")


@pytest.mark.asyncio
async def test_the_addon_gets_no_advice_it_cannot_follow(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """The add-on answers the menu itself, so its log names no way back to it."""
    monkeypatch.setenv(_CONTAINER, "1")
    monkeypatch.setenv(_ADDON, "1")

    assert await _finish(monkeypatch, tmp_path, signed_in=True, vault_stored=True) == 0

    out = capsys.readouterr().out
    assert "start the login again" not in out
    assert out.endswith("this run ends now.\nGoodbye!\n")


@pytest.mark.asyncio
async def test_the_cleartext_handoff_names_the_block_to_copy(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """entrypoint.sh prints and removes the file, so no later start has a menu."""
    monkeypatch.setenv(_CONTAINER, "1")
    monkeypatch.setenv(_CLEARTEXT, "1")

    assert await _finish(monkeypatch, tmp_path, signed_in=True, vault_stored=True) == 0

    out = capsys.readouterr().out
    assert "Copy the secrets.json block printed below" in out
    assert "tracker menu" not in out


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("container", "signed_in"),
    [("1", False), ("0", True), (None, True), (None, False)],
    ids=["saved-login", "container-off", "outside", "outside-saved-login"],
)
async def test_the_menu_stays_where_it_is_wanted(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    container: str | None,
    signed_in: bool,
) -> None:
    if container is not None:
        monkeypatch.setenv(_CONTAINER, container)

    prompts = await _finish(
        monkeypatch, tmp_path, signed_in=signed_in, vault_stored=False
    )

    assert prompts == 1
    assert "The login is complete" not in capsys.readouterr().out


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("addon", "advice"),
    [
        (None, "Start the login again without --reauth to complete it."),
        ("1", "Start the add-on again with the option reauth switched off"),
    ],
)
async def test_missing_push_data_are_named_and_do_not_hold_the_run(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    addon: str | None,
    advice: str,
) -> None:
    """The menu would block the event loop the receiver needs to finish."""
    monkeypatch.setenv(_CONTAINER, "1")
    if addon is not None:
        monkeypatch.setenv(_ADDON, addon)

    prompts = await _finish(
        monkeypatch, tmp_path, signed_in=True, vault_stored=True, push_stored=False
    )

    out = capsys.readouterr().out
    assert prompts == 0
    assert "The login is complete" not in out
    assert "the push registration is still missing" in out
    assert advice in out
    assert out.endswith("Goodbye!\n")


@pytest.mark.asyncio
async def test_the_readme_quotes_the_closing_text(
    capsys: pytest.CaptureFixture[str],
) -> None:
    class _Cache:
        async def get(self, _name: str) -> object:
            return _STORED_PUSH_DATA

    await cli_main._print_closing_text(_Cache())

    readme = Path(cli_main.__file__).resolve().parent / "docker-login" / "README.md"
    quoted = f"```{capsys.readouterr().out}```"
    assert quoted in readme.read_text(encoding="utf-8")
