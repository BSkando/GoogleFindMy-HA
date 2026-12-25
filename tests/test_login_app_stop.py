# tests/test_login_app_stop.py
"""The login app when it is stopped or something fails, without a browser.

Also what may reach its log, and that the script for the image runs nothing when
it is imported.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import logging
import os
import signal
import socket
import sys
import types
from pathlib import Path
from typing import Any

import pytest

from tests.test_login_app_browser import PATIENCE_S

ROOT = Path(__file__).parents[1]
APP = ROOT / "googlefindmy_signin" / "app" / "login.py"
RESULT = {"username": "ann@example.com", "aas_token": "t", "shared_key": "00" * 32}


def _load(path: Path = APP) -> Any:
    spec = importlib.util.spec_from_file_location(f"gfmy_stop_{path.stem}", path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _login(module: Any, output: Path, *, signed_in: bool) -> tuple[Any, asyncio.Event]:
    """Return a sign-in that waits in step 3, or before it, and says when."""
    login = module.Login(output=output)
    waiting = asyncio.Event()

    async def wait_forever(*_args: Any) -> None:
        waiting.set()
        await asyncio.Event().wait()

    async def done() -> dict[str, Any]:
        return dict(RESULT)

    login._sign_in = done if signed_in else wait_forever
    login._key_versions = wait_forever
    return login, waiting


def _use_free_port(module: Any) -> None:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        module.PORT = probe.getsockname()[1]


def _check_file(output: Path, *, signed_in: bool) -> None:
    assert output.exists() is signed_in
    if signed_in:
        assert json.loads(output.read_text(encoding="utf-8")) == RESULT


@pytest.mark.asyncio
@pytest.mark.parametrize("signed_in", [True, False])
async def test_a_stop_saves_a_finished_sign_in_only(
    tmp_path: Path, signed_in: bool
) -> None:
    """After step 2 the result is kept; before the Find Hub key nothing is."""
    output = tmp_path / "secrets.json"
    login, waiting = _login(_load(), output, signed_in=signed_in)
    task = asyncio.ensure_future(login.run())
    await asyncio.wait_for(waiting.wait(), PATIENCE_S)
    assert not output.exists()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    _check_file(output, signed_in=signed_in)


@pytest.mark.asyncio
@pytest.mark.parametrize("signed_in", [True, False])
async def test_sigterm_saves_a_finished_sign_in_only(
    tmp_path: Path, socket_enabled: None, signed_in: bool
) -> None:
    """The same through ``main``, the way the Supervisor stops the app."""
    module = _load()
    _use_free_port(module)
    output = tmp_path / "secrets.json"
    login, waiting = _login(module, output, signed_in=signed_in)
    module.Login = lambda: login
    task = asyncio.ensure_future(module.main())
    try:
        await asyncio.wait_for(waiting.wait(), PATIENCE_S)
        os.kill(os.getpid(), signal.SIGTERM)
        assert await asyncio.wait_for(task, PATIENCE_S) == 0
    finally:
        asyncio.get_running_loop().remove_signal_handler(signal.SIGTERM)
    _check_file(output, signed_in=signed_in)


@pytest.mark.asyncio
@pytest.mark.parametrize("fails", [False, True])
async def test_a_stop_closes_the_browser_and_the_server(
    tmp_path: Path, socket_enabled: None, fails: bool
) -> None:
    """Being cancelled skips no cleanup, and neither does a step that fails."""
    module = _load()
    _use_free_port(module)
    login, waiting = _login(module, tmp_path / "secrets.json", signed_in=False)
    stopped = []

    async def stop() -> None:
        stopped.append(True)
        if fails:
            raise RuntimeError("SENTINEL-VALUE")

    login.browser.stop = stop
    task = asyncio.ensure_future(module.serve(login))
    await asyncio.wait_for(waiting.wait(), PATIENCE_S)
    _reader, writer = await asyncio.open_connection("127.0.0.1", module.PORT)
    writer.close()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert stopped == [True]
    with pytest.raises(OSError):
        await asyncio.open_connection("127.0.0.1", module.PORT)


@pytest.mark.asyncio
async def test_a_command_does_not_wait_for_a_browser_that_is_gone() -> None:
    """The command of a page that is still open would hang for a minute."""
    browser = _load().Browser()

    class Socket:
        async def send_json(self, _message: Any) -> None:
            """Take the command; nobody will answer it."""

    browser._socket = Socket()
    waiting = asyncio.ensure_future(browser.send("Page.enable"))
    await asyncio.sleep(0)
    await browser.stop()
    done, _ = await asyncio.wait({waiting}, timeout=PATIENCE_S)
    assert done and waiting.cancelled()


@pytest.mark.asyncio
@pytest.mark.parametrize("row", [["key", "SENTINEL-VALUE", "finder_hw", 1], ["key"]])
async def test_no_value_of_an_answer_is_logged(
    caplog: pytest.LogCaptureFixture, row: list[Any]
) -> None:
    """Python's own error texts can quote a value; only the class is logged."""
    module = _load()
    payload = json.dumps([[None, None, None, None, None, [row]]])
    answer = json.dumps([["wrb.fr", "FAvFKc", payload]])
    module.NO_KEYS_RETRY_S = module.NO_KEYS_PAUSE_S = 0
    login = module.Login()

    async def nothing(*_args: Any, **_params: Any) -> dict[str, Any]:
        return {}

    async def evaluate(_script: str) -> str:
        return answer

    login.browser.send = nothing
    login.browser.evaluate = evaluate
    with caplog.at_level(logging.DEBUG):
        assert await login._key_versions(RESULT["shared_key"]) == {}
    assert "an answer in another form, ValueError" in caplog.text
    assert "SENTINEL-VALUE" not in caplog.text
    assert login.note == {"no_versions": "other_form"}


@pytest.mark.parametrize(
    ("error", "logged"),
    [
        ("BadAuthentication", "BadAuthentication"),
        (" needsbrowser ", "NeedsBrowser"),
        ("ann@example.com", "UNRECOGNIZED (15 chars)"),
        ("SecretTokenText", "UNRECOGNIZED (15 chars)"),
        (["SecretTokenText"], "UNRECOGNIZED (19 chars)"),
        (None, "no reason given"),
        ("", "no reason given"),
    ],
)
def test_only_a_known_error_of_google_is_logged(
    error: object,
    logged: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Without a link for the browser, no text of Google's reaches the log."""
    google = types.ModuleType("gpsoauth")
    answer = {} if error is None else {"Error": error}
    google.perform_oauth = lambda *_args, **_kwargs: answer  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "gpsoauth", google)
    caplog.set_level(logging.DEBUG)
    assert _load().signed_in_link("ann@example.com", "t", 1) is None
    assert [record.getMessage() for record in caplog.records] == [
        f"No link for the browser: {logged}"
    ]


def test_the_known_errors_are_those_of_the_integration() -> None:
    """The app cannot import the integration, so it holds a copy of the list."""
    from custom_components.googlefindmy.Auth.gpsoauth_loader import (  # noqa: PLC0415
        GPSOAUTH_ERROR_CODES,
        classify_gpsoauth_error,
    )

    module = _load()
    assert module.KNOWN_ERRORS == GPSOAUTH_ERROR_CODES
    for value in (*GPSOAUTH_ERROR_CODES, "unknown", "ann@example.com", ["x"], "", None):
        assert module.error_kind(value) == classify_gpsoauth_error(value)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ours",
    [403, "[]", '[["er",null]]', "[[broken", "[[" * 100_000],
    ids=["status", "empty", "error", "broken", "nested"],
)
async def test_the_answer_of_the_page_counts_whatever_ours_is(ours: object) -> None:
    """The page's answer may arrive while Google turns down the app's request."""
    module = _load()
    module.NO_KEYS_RETRY_S = module.NO_KEYS_PAUSE_S = 0
    login = module.Login()
    keys = {"2": {"version": 2}}

    def read(answer: str, _shared_key: str) -> dict[str, Any]:
        return keys if answer == "of the page" else real(answer, _shared_key)

    real, module.key_versions = module.key_versions, read
    asked = 0

    async def evaluate(_script: str) -> object:
        nonlocal asked
        asked += 1
        if asked == 2:  # at the point of giving up
            login.browser.versions.put_nowait("of the page")
        return ours

    login.browser.evaluate = evaluate
    found, _why = await login._ask_for_versions(RESULT["shared_key"])
    assert found == keys


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["request", "step", "error", "skip", "list"])
async def test_an_answer_of_the_page_is_never_left_unread(end: str) -> None:
    """Whatever ends the wait, keys that Google has already given are used."""
    module = _load()
    # The other limit must not end the wait before the test gives up.
    module.ASK_LIMIT_S = 0.1 if end == "request" else 2 * PATIENCE_S
    module.VERSIONS_LIMIT_S = 0.1 if end == "step" else 2 * PATIENCE_S
    module.key_versions = lambda answer, _shared_key: (
        {} if answer == "of ours" else {"2": {"version": 2}}
    )
    login = module.Login()

    async def nothing(*_args: Any, **_params: Any) -> dict[str, Any]:
        return {}

    async def evaluate(_script: str) -> object:
        login.browser.versions.put_nowait("of the page")
        if end == "error":
            raise RuntimeError
        if end == "skip":
            login.skipped.set()
            return None
        if end == "list":  # a list without a version that opens
            return "of ours"
        return await asyncio.Event().wait()

    login.browser.send = nothing
    login.browser.evaluate = evaluate
    async with asyncio.timeout(PATIENCE_S):
        found = await login._key_versions(RESULT["shared_key"])
    assert found == {"2": {"version": 2}}
    assert login.note == {"versions": 1}


@pytest.mark.asyncio
async def test_the_wait_for_keys_starts_again_after_a_sign_in() -> None:
    """Time on Google's sign-in page does not count as time without an answer."""
    module = _load()
    module.NO_KEYS_RETRY_S, module.NO_KEYS_PAUSE_S = 0.2, 0
    login = module.Login()
    answers = iter([403, None, 403, "keys"])
    module.key_versions = lambda _answer, _shared_key: {"1": {"version": 1}}

    async def evaluate(_script: str) -> object:
        return next(answers)

    login.browser.evaluate = evaluate
    assert (await login._ask_for_versions(RESULT["shared_key"]))[0]


def test_names_of_an_answer_are_logged_only_if_known() -> None:
    """A name in the unlock page's answer could be anything as well."""
    module = _load()
    answer = json.dumps({"finder_hw": [{"epoch": 1, "SecretToken": 2}], "ann@x.se": []})
    assert module.shape(answer) == "{'finder_hw': ['epoch', 'text11'], 'text8': []}"


def test_importing_the_script_for_the_image_runs_nothing() -> None:
    """Only its ``main`` puts a stand-in for pytest in place and signs in."""
    path = list(sys.path)
    script = _load(ROOT / "script" / "try_login_app.py")
    assert callable(script.main)
    assert sys.modules["pytest"] is pytest
    assert sys.path == path
