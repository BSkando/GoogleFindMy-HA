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
from pathlib import Path
from typing import Any

import pytest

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
    await asyncio.wait_for(waiting.wait(), 5)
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
        await asyncio.wait_for(waiting.wait(), 5)
        os.kill(os.getpid(), signal.SIGTERM)
        assert await asyncio.wait_for(task, 5) == 0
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
    await asyncio.wait_for(waiting.wait(), 5)
    _reader, writer = await asyncio.open_connection("127.0.0.1", module.PORT)
    writer.close()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert stopped == [True]
    with pytest.raises(OSError):
        await asyncio.open_connection("127.0.0.1", module.PORT)


@pytest.mark.asyncio
@pytest.mark.parametrize("row", [["key", "SENTINEL-VALUE", "finder_hw", 1], ["key"]])
async def test_no_value_of_an_answer_is_logged(
    caplog: pytest.LogCaptureFixture, row: list[Any]
) -> None:
    """Python's own error texts can quote a value; only the class is logged."""
    module = _load()
    payload = json.dumps([[None, None, None, None, None, [row]]])
    answer = json.dumps([["wrb.fr", "FAvFKc", payload]])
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
    assert "SENTINEL-VALUE" not in login.note


def test_importing_the_script_for_the_image_runs_nothing() -> None:
    """Only its ``main`` puts a stand-in for pytest in place and signs in."""
    path = list(sys.path)
    script = _load(ROOT / "script" / "try_login_app.py")
    assert callable(script.main)
    assert sys.modules["pytest"] is pytest
    assert sys.path == path
