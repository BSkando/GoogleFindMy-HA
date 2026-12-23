# tests/test_login_app_review_1571.py
"""What the reviews of #1571 found in the sign-in app, one test for each point.

Each failed before its point was fixed. They ask for the behaviour, not for one way
to get there. Those that need Chromium or Chrome are skipped without one.
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import json
import logging
import os
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from tests.test_login_app_browser import (
    CHROME,
    _free_port,
    _stop_heartbeats_of_closed_sockets,
    needs_chrome,
)
from tests.test_login_app_stop import _load

web = pytest.importorskip("aiohttp.web")
test_utils = pytest.importorskip("aiohttp.test_utils")

SHARED_KEY = bytes(range(32)).hex()


async def _comes_true(check: Callable[[], Awaitable[Any]], seconds: float) -> bool:
    """Say whether something happens in time; the caller words the failure."""
    try:
        async with asyncio.timeout(seconds):
            while not await check():
                await asyncio.sleep(0.05)
    except TimeoutError:
        return False
    return True


async def _crash(browser: Any) -> None:
    """End the process of the page, as Chromium does where memory is short."""
    devtools = browser._socket

    async def crashed() -> bool:
        # On a busy machine a crash can get lost; the page lives on then.
        with contextlib.suppress(ConnectionError):
            await devtools.send_json({"id": -1, "method": "Page.crash"})
            await asyncio.sleep(1)
        return bool(devtools.closed)

    assert await _comes_true(crashed, 20), "the page did not crash"


@asynccontextmanager
async def _users(module: Any, login: Any, count: int) -> AsyncIterator[Any]:
    """Serve the app's page; yield its address and browsers to open it with."""
    module.CHROMIUM = CHROME
    app = web.Application()
    app.add_routes([web.get("/", login.index), web.get("/ws", login.viewer)])
    users = [module.Browser(devtools_port=_free_port()) for _ in range(count)]
    try:
        async with test_utils.TestServer(app) as server:
            try:
                for user in users:
                    await user.start("en")
                yield f"http://127.0.0.1:{server.port}/", users
            finally:  # before the server, which waits for their sockets
                for user in users:
                    await user.stop()
                if login.browser.viewer is not None:
                    await login.browser.viewer.close()
    finally:
        _stop_heartbeats_of_closed_sockets()


@needs_chrome
@pytest.mark.asyncio
async def test_two_open_pages_do_not_take_turns(socket_enabled: None) -> None:
    """R10: a page that was replaced by a newer one stays away."""
    module = _load()
    login = module.Login(allowed="127.0.0.1")
    connected: asyncio.Queue[None] = asyncio.Queue()
    viewer = login.viewer

    async def counted(request: Any) -> Any:
        connected.put_nowait(None)
        return await viewer(request)

    login.viewer = counted
    async with _users(module, login, 2) as (url, users):
        for user in users:
            await user.send("Page.navigate", url=url)
            await asyncio.wait_for(connected.get(), 20)
        # The replaced page used to be back after one second.
        third = asyncio.ensure_future(connected.get())
        came_back, _ = await asyncio.wait({third}, timeout=4)
        third.cancel()
        await asyncio.gather(third, return_exceptions=True)
        assert not came_back, (
            "R10: the older page connected again and pushed out the newer one"
        )
        assert not login.browser.viewer.closed
        # As the page says: whoever wants to go on there loads it anew.
        newer = login.browser.viewer
        await users[0].send("Page.reload")

        async def back() -> bool:
            return login.browser.viewer is not newer and newer.closed

        assert await _comes_true(back, 10)
        assert not login.browser.viewer.closed


@needs_chrome
@pytest.mark.asyncio
async def test_the_picture_follows_the_footer_of_step_3(socket_enabled: None) -> None:
    """R11: Google's page gets the height that is left above the footer."""
    module = _load()
    login = module.Login(allowed="127.0.0.1")
    login.browser.fit = AsyncMock()
    await login.report(step=2)
    async with _users(module, login, 1) as (url, (user,)):
        await user.send("Page.navigate", url=url)
        await asyncio.wait_for(login.opened.wait(), 20)

        async def fits() -> bool:
            height = await user.evaluate("main.clientHeight")
            return bool(height == login.browser.size[1])

        assert await _comes_true(fits, 5)
        # Where the focus is after the PIN was confirmed with Enter.
        await user.evaluate("keys.focus()")
        await login.report(step=3)

        async def footer() -> bool:
            return bool(await user.evaluate("$('more').offsetHeight > 0"))

        assert await _comes_true(footer, 5)
        assert await _comes_true(fits, 5), (
            "R11: Google's page kept its old height of "
            f"{login.browser.size[1]} px; only "
            f"{await user.evaluate('main.clientHeight')} px are visible"
        )
        assert await user.evaluate(
            "main.getBoundingClientRect().bottom"
            " <= $('more').getBoundingClientRect().top"
        ), "R11: the footer lies over Google's page"


@needs_chrome
@pytest.mark.asyncio
async def test_a_crashed_page_ends_the_sign_in(
    tmp_path: Path, socket_enabled: None
) -> None:
    """R12: the user hears of it at once, not after reloading the page."""
    module = _load()
    module.CHROMIUM = CHROME

    async def page(_request: Any) -> Any:
        return web.Response(text="<title>ready</title>", content_type="text/html")

    app = web.Application()
    app.add_routes([web.get("/", page)])
    async with test_utils.TestServer(app) as server:
        module.SIGN_IN_URL = f"http://127.0.0.1:{server.port}/"
        login = module.Login(output=tmp_path / "secrets.json")
        login.browser = module.Browser(devtools_port=_free_port())
        login.opened.set()
        signing_in = asyncio.ensure_future(module._finish(login))

        async def is_open() -> bool:
            if login.status["step"] != 1:
                return False
            return await login.browser.evaluate("document.title") == "ready"

        try:
            assert await _comes_true(is_open, 30)
            await _crash(login.browser)
            ended, _ = await asyncio.wait({signing_in}, timeout=10)
            assert ended, "R12: the page crashed 10 s ago and the sign-in still waits"
            status, message = signing_in.result()
            assert status == 1
            assert message["failed"] == "browser_closed"
        finally:
            signing_in.cancel()
            await asyncio.gather(signing_in, return_exceptions=True)
            await login.browser.stop()


def _login_past_google(
    module: Any,
    monkeypatch: pytest.MonkeyPatch,
    *,
    typed: str,
    spelled: str,
    link: str | None,
) -> Any:
    """Return a sign-in whose browser and Google answer at once."""
    monkeypatch.setattr(module, "exchange_token", lambda *_args: ("aas_et/x", spelled))
    monkeypatch.setattr(module, "signed_in_link", lambda *_args: link)
    login = module.Login()
    login.browser = AsyncMock(size=(420, 720))
    login.browser.spawn = lambda work: work.close()
    login.browser.find_hub_key.return_value = SHARED_KEY
    login._token = AsyncMock(return_value="oauth2_4/once")
    login._find_address = AsyncMock(return_value=typed)
    login._signed_in = AsyncMock(return_value=True)
    login.opened.set()
    return login


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("spelled", "saved"),
    [
        ("ann@example.com", "ann@example.com"),
        ("", "a.n.n@example.com"),  # Google does not always name it
    ],
)
async def test_the_file_names_the_account_as_google_does(
    monkeypatch: pytest.MonkeyPatch, spelled: str, saved: str
) -> None:
    """R13: the typed address is only used where Google names none."""
    login = _login_past_google(
        _load(), monkeypatch, typed="a.n.n@example.com", spelled=spelled, link="link"
    )
    result = await login._sign_in()
    assert result["username"] == saved, "R13: the file has the typed address"
    assert f"android_id_{saved}" in result, "R13: the device ID has the typed address"


@pytest.mark.asyncio
async def test_a_wrong_address_does_not_admit_another_account(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """R13: the token is ann's, so a second sign-in as bob is refused.

    The user named bob when asked for the address; that does not make it his token.
    """
    module = _load()
    login = _login_past_google(
        module,
        monkeypatch,
        typed="bob@example.com",
        spelled="ann@example.com",
        link=None,
    )
    login.browser.evaluate.return_value = json.dumps(
        ["gaia.l.a.r", [["gaia.l.a", 1, "Bob", "bob@example.com"]]]
    )
    try:
        await login._sign_in()
    except module.LoginFailed:
        return
    pytest.fail("R13: bob's key was accepted next to the token of ann")


@pytest.mark.asyncio
async def test_an_unreadable_answer_of_the_page_is_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """R14: the log tells an answer that cannot be read from no answer at all."""

    async def log_of(*answers: str) -> list[str]:
        module = _load()
        module.NO_KEYS_RETRY_S = module.NO_KEYS_PAUSE_S = 0
        login = module.Login()
        login.browser.send = AsyncMock(return_value={})
        login.browser.evaluate = AsyncMock(return_value=403)
        for answer in answers:
            login.browser.versions.put_nowait(answer)
        caplog.clear()
        with caplog.at_level(logging.DEBUG):
            assert await login._key_versions(SHARED_KEY) == {}
        return [r.getMessage() for r in caplog.records if r.name == "login"]

    row = ["key", "SENTINEL-VALUE", "finder_hw", 1]
    payload = json.dumps([[None, None, None, None, None, [row]]])
    logged = await log_of(json.dumps([["wrb.fr", "FAvFKc", payload]]))
    assert "SENTINEL-VALUE" not in str(logged)
    assert logged != await log_of(), (
        "R14: the log says nothing about the answer that could not be read"
    )


@pytest.mark.parametrize("fails", ["write", "replace"])
def test_a_failed_write_leaves_no_token_behind(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fails: str
) -> None:
    """R15: a full disk costs the sign-in, but no file stays in /share."""
    module = _load()
    opened = os.fdopen

    def on_a_full_disk(handle: int, *args: Any, **kwargs: Any) -> Any:
        """Lead the writing to the device that never has space."""
        full = os.open("/dev/full", os.O_WRONLY)
        os.dup2(full, handle)
        os.close(full)
        return opened(handle, *args, **kwargs)

    def refused(*_args: Any) -> None:
        raise OSError(errno.ENOSPC, "No space left on device")

    if fails == "write":
        monkeypatch.setattr(os, "fdopen", on_a_full_disk)
    else:
        monkeypatch.setattr(os, "replace", refused)
    folder = tmp_path / "googlefindmy"
    with pytest.raises(OSError, match="No space left"):
        module.save({"aas_token": "t"}, folder / "secrets.json")
    left = [path.name for path in folder.iterdir()]
    assert left == [], f"R15: {len(left)} file(s) left behind in the shared folder"
