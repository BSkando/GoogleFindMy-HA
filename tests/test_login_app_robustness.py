# tests/test_login_app_robustness.py
"""The sign-in app when a page is slow, silent or not the expected one.

Each test failed before version 0.1.1 of the app. The one that asks what the user
sees needs Chromium or Chrome and is skipped without one.
"""

from __future__ import annotations

import asyncio
import json
import logging
import types
from typing import Any
from unittest.mock import AsyncMock

import pytest

from tests.test_login_app_browser import PATIENCE_S, needs_chrome
from tests.test_login_app_guarantees import _client, _hears, _login_past_google
from tests.test_login_app_review_1571 import PICTURE, _comes_true, _users
from tests.test_login_app_stop import _load

web = pytest.importorskip("aiohttp.web")

ANN, BOB = "ann@example.com", "bob@example.com"


def _log(caplog: pytest.LogCaptureFixture) -> list[tuple[int, str]]:
    return [(r.levelno, r.getMessage()) for r in caplog.records if r.name == "login"]


def _page_that_does_not_read(cancelled: bool = False) -> Any:
    """Return the connection of a phone that sleeps: closing it never ends.

    ``cancelled``: or it passes on that a write was cancelled, as aiohttp 3.14 does.
    """

    async def close() -> None:
        if cancelled:
            raise asyncio.CancelledError
        await asyncio.Event().wait()

    return types.SimpleNamespace(closed=False, close=close, send_json=AsyncMock())


@pytest.mark.asyncio
@pytest.mark.parametrize("cancelled", [False, True])
async def test_a_page_that_does_not_read_does_not_hold_up_the_end(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, cancelled: bool
) -> None:
    """The result is saved by then; the server still has to be shut down."""
    module = _load()
    monkeypatch.setattr(module, "CLOSE_LIMIT_S", 0.05)
    page = _page_that_does_not_read(cancelled)
    browser = types.SimpleNamespace(stop=AsyncMock(), viewer=page)
    runner = types.SimpleNamespace(cleanup=AsyncMock())
    with caplog.at_level(logging.INFO):
        async with asyncio.timeout(PATIENCE_S):
            await module._clean_up(types.SimpleNamespace(browser=browser), runner)
    runner.cleanup.assert_awaited_once()
    assert _log(caplog) == [(logging.INFO, "The open page could not be closed")]


@pytest.mark.asyncio
async def test_a_new_page_does_not_wait_for_the_one_before(
    socket_enabled: None,
) -> None:
    """The user takes up another device while the first one sleeps."""
    module = _load()
    module.CLOSE_LIMIT_S = 2 * PATIENCE_S  # a wait for the old page must not pass
    login = module.Login(allowed="127.0.0.1")
    before = login.browser.viewer = _page_that_does_not_read()
    async with _client(login) as client:
        newer = await client.ws_connect("/ws?page=new")
        try:
            assert (await _hears(newer))["step"] == 0
            assert not newer.closed
            before.send_json.assert_awaited_once_with({"elsewhere": True})
        finally:
            await newer.close()
            await login.browser.stop()


@pytest.mark.asyncio
async def test_closing_after_the_key_is_no_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Google's page does both; only a foreign page is worth a warning."""
    module = _load()
    browser = module.Browser()
    browser._origins = {1: module.ACCOUNTS, 2: "https://example.com"}

    def hand_over(context: int) -> list[int]:
        caplog.clear()
        browser._take_result(
            {"payload": '{"closed": true}', "executionContextId": context}
        )
        assert browser._results.empty()
        return [level for level, _ in _log(caplog)]

    with caplog.at_level(logging.INFO):
        assert hand_over(1) == [logging.INFO]
        browser._receiver = "1"
        assert hand_over(2) == [logging.WARNING]


@pytest.mark.parametrize(
    ("url", "followed"),
    [
        ("https://www.google.com/android/find/_/x/data/batchexecute", True),
        ("https://www.google.com/_/x/data/batchexecute", True),
        ("https://example.com/android/find/_/x/data/batchexecute", False),
        ("https://www.google.com.example.com/_/x/data/batchexecute", False),
        ("http://www.google.com/_/x/data/batchexecute", False),
    ],
)
def test_only_answers_of_find_hub_are_copied(url: str, followed: bool) -> None:
    """Another page could end step 3 early with a list of its own."""
    browser = _load().Browser()
    request = {"requestId": "7", "request": {"url": f"{url}?rpcids=FAvFKc&rt=c"}}
    browser._note_request("Network.requestWillBeSent", request)
    assert browser._versions_asked == ({"7"} if followed else set())


@pytest.mark.asyncio
async def test_a_missing_answer_is_logged(caplog: pytest.LogCaptureFixture) -> None:
    """Without a line, the log cannot tell it from a page that never asked."""
    browser = _load().Browser()
    browser.send = AsyncMock(return_value={})
    with caplog.at_level(logging.INFO):
        browser._note_request("Network.loadingFailed", {"requestId": "other"})
        assert _log(caplog) == []
        browser._versions_asked = {"1", "2"}
        browser._note_request("Network.loadingFailed", {"requestId": "1"})
        await browser._take_versions("2")
    assert _log(caplog) == [
        (logging.INFO, "Step 3 of 3: a request for the versions failed"),
        (logging.INFO, "Step 3 of 3: an answer to copy had no text"),
    ]
    assert not browser._versions_asked


@pytest.mark.asyncio
async def test_a_busy_page_does_not_end_the_sign_in() -> None:
    """One answer that takes too long is no answer yet, wherever it is asked for."""
    module = _load()
    login = module.Login()
    value = {"result": {"value": module.SIGNED_IN_URL}}
    login.browser.send = AsyncMock(side_effect=[{}, TimeoutError(), value])
    async with asyncio.timeout(PATIENCE_S):
        assert await login._signed_in("https://example.com/")
    login.browser.send = AsyncMock(
        side_effect=[TimeoutError(), {"result": {"value": ANN}}]
    )
    async with asyncio.timeout(PATIENCE_S):
        assert await login._find_address() == ANN


@pytest.mark.asyncio
async def test_a_silent_server_does_not_end_the_sign_in() -> None:
    """Chromium answers a navigation only once the server has answered it."""
    module = _load()
    login = module.Login()
    login.browser.send = AsyncMock(side_effect=TimeoutError)
    assert not await login.browser.open("https://example.com/")

    async def send(method: str, **_params: Any) -> dict[str, Any]:
        if method == "Page.navigate":
            await asyncio.Event().wait()
        return {"result": {"value": "about:blank"}}

    login.browser.send = send
    async with asyncio.timeout(PATIENCE_S):  # and the way without the link is open
        assert not await login._signed_in("https://example.com/", seconds=0.05)
    source = module.Path(module.__file__).read_text(encoding="utf-8")
    assert source.count('"Page.navigate"') == 1  # no way around ``open``


@pytest.mark.asyncio
@pytest.mark.parametrize("link", [None, "https://accounts.google.com/MergeSession"])
async def test_no_key_is_taken_without_the_check_of_the_account(
    monkeypatch: pytest.MonkeyPatch, link: str | None
) -> None:
    """The unlock page can come after the check, with the key of another account.

    With the link the user chose no account, so there is nothing to check.
    """
    module = _load()
    login = _login_past_google(module, monkeypatch, spelled=ANN, link=link)
    login.browser.open.return_value = False
    login.browser.evaluate.return_value = None  # no account page to ask
    monkeypatch.setattr(module, "ACCOUNT_CHECK_LIMIT_S", 0.01)
    if link:
        assert (await login._sign_in())["username"] == ANN
        return
    with pytest.raises(module.LoginFailed, match="too_long"):
        await login._sign_in()
    login.browser.find_hub_key.assert_not_awaited()


@pytest.mark.asyncio
async def test_an_answer_that_never_comes_is_logged(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The wait for it ends, and the log says that there was one."""
    module = _load()
    monkeypatch.setattr(module, "COPY_LIMIT_S", 0.01)
    browser = module.Browser()
    with caplog.at_level(logging.INFO):
        await browser.versions_copied()
        assert _log(caplog) == []
        browser._versions_asked = {"1"}
        await browser.versions_copied()
        assert len(_log(caplog)) == 1
        browser.send = AsyncMock(side_effect=TimeoutError)
        await browser._take_versions("1")  # which can also give up long before
    assert len(_log(caplog)) == 2
    assert not browser._versions_asked


@pytest.mark.asyncio
async def test_a_hanging_page_does_not_hold_up_the_address(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The user is asked soon, and the answer is taken soon."""
    module = _load()
    monkeypatch.setattr(module, "ASK_LIMIT_S", 0.05)
    login = module.Login()

    async def hang(_script: str) -> None:
        await asyncio.Event().wait()

    login.browser.evaluate = hang
    login.browser.tell = AsyncMock()
    asked = asyncio.ensure_future(login._find_address())
    try:

        async def is_asked() -> bool:
            return "ask_address" in login.status

        assert await _comes_true(is_asked)
        login.address.set_result(ANN)
        assert await asyncio.wait_for(asked, PATIENCE_S) == ANN
    finally:
        asked.cancel()
        await asyncio.gather(asked, return_exceptions=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("listed", "reason"),
    [
        ([ANN], None),
        ([ANN, BOB], "two_accounts"),
        ([BOB], "other_account"),
        ([BOB, "eve@example.com"], "other_account"),
    ],
)
async def test_the_reason_names_what_is_wrong_with_the_accounts(
    listed: list[str], reason: str | None
) -> None:
    """The right account next to another one is not "another account"."""
    module = _load()
    login = module.Login()
    rows = [["gaia.l.a", 1, "Name", address] for address in listed]
    login.browser.evaluate = AsyncMock(return_value=json.dumps(["gaia.l.a.r", rows]))
    if reason is None:
        await login._check_account(ANN)
        return
    with pytest.raises(module.LoginFailed, match=f"^{reason}$"):
        await login._check_account(ANN)


@pytest.mark.asyncio
@pytest.mark.parametrize("works", [True, False])
async def test_the_user_hears_that_there_is_no_picture(
    monkeypatch: pytest.MonkeyPatch, works: bool
) -> None:
    """Only after the last try, and not when a picture came."""
    module = _load()
    monkeypatch.setattr(module, "PICTURE_LIMIT_S", 0.01)
    browser = module.Browser()
    browser.tell = AsyncMock()

    async def send(method: str, **_params: Any) -> dict[str, Any]:
        if works and method == "Page.startScreencast":
            browser._pictured.set()
        return {}

    browser.send = send
    async with asyncio.timeout(PATIENCE_S):
        await browser.fit(390, 600)
    told = [call.kwargs for call in browser.tell.await_args_list]
    assert told == ([] if works else [{"no_picture": True}])


@needs_chrome
@pytest.mark.asyncio
async def test_the_page_says_so_without_a_picture(socket_enabled: None) -> None:
    """It takes the place of the old picture, and the next one takes it away."""
    module = _load()
    login = module.Login(allowed="127.0.0.1")
    login.browser.fit = AsyncMock()
    await login.report(step=1)
    async with _users(module, login, 1) as (url, (user,)):
        await user.send("Page.navigate", url=url)
        await asyncio.wait_for(login.opened.wait(), PATIENCE_S)

        async def shows(script: str) -> bool:
            async def check() -> bool:
                return bool(await user.evaluate(script))

            return await _comes_true(check)

        text = "!note.hidden && note.textContent.includes('sends no picture')"
        await login.browser.tell(image=PICTURE)
        assert await shows("!view.hidden && note.hidden")
        await login.browser.tell(no_picture=True)
        assert await shows(f"view.hidden && {text}")
        await login.browser.tell(image=PICTURE)
        assert await shows("!view.hidden && note.hidden")
        # The question for the address stays: its answer needs no picture.
        await login.report(step=1, ask_address=True)
        assert await shows("!!note.querySelector('input')")
        await login.browser.tell(no_picture=True)
        await login.browser.tell(not_an_address=True)
        assert await shows("$('hint').textContent !== ''")
        assert await user.evaluate("!!note.querySelector('input')")
        # Answered, it makes room for what is still true.
        await login.report(step=1)
        assert await shows(f"view.hidden && {text}")
        # The last message is the last one, whatever is still on its way.
        await login.browser.tell(done=True)
        await login.browser.tell(no_picture=True)
        await login.browser.tell(image=PICTURE)
        await login.browser.tell(passkey=True)  # so all of them have arrived
        assert await shows("$('step').textContent.startsWith('No passkeys')")
        assert await user.evaluate(
            "!note.hidden && note.textContent.startsWith('You are signed in')"
        )
