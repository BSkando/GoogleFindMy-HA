# tests/test_login_app_guarantees.py
"""What the sign-in app promises: who gets in, what is logged, how it ends.

Each test breaks when one of these promises is broken in ``login.py``. Most need no
browser; the two that ask what a page of Google's sees are skipped without one.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
import types
from base64 import b64encode
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock

import pytest

from tests.test_login_app_browser import (
    CHROME,
    PATIENCE_S,
    _free_port,
    _stop_heartbeats_of_closed_sockets,
    needs_chrome,
)
from tests.test_login_app_stop import _load

aiohttp = pytest.importorskip("aiohttp")
web = pytest.importorskip("aiohttp.web")
test_utils = pytest.importorskip("aiohttp.test_utils")

SECRET = "SENTINEL-VALUE"
ADDRESS = "ann@example.com"
ACCOUNT_TOKEN = "aas_et/account-token"
SIGN_IN_TOKEN = "oauth2_4/once"
SHARED_KEY = bytes(range(32)).hex()


async def _hears(page: Any) -> Any:
    """Return the next message; every ping would start a timeout of its own again."""
    return await asyncio.wait_for(page.receive_json(), PATIENCE_S)


@asynccontextmanager
async def _client(login: Any) -> AsyncIterator[Any]:
    """Serve the page and the socket of a sign-in that has not begun."""
    app = web.Application()
    app.add_routes([web.get("/", login.index), web.get("/ws", login.viewer)])
    try:
        async with test_utils.TestClient(test_utils.TestServer(app)) as client:
            yield client
    finally:
        await login.browser.stop()  # and what it runs for the page
        _stop_heartbeats_of_closed_sockets()


def _login_past_google(
    module: Any, monkeypatch: pytest.MonkeyPatch, *, spelled: str, link: str | None
) -> Any:
    """Return a sign-in whose browser and Google answer at once."""
    monkeypatch.setattr(
        module, "exchange_token", lambda *_args: (ACCOUNT_TOKEN, spelled)
    )
    monkeypatch.setattr(module, "signed_in_link", lambda *_args: link)
    login = module.Login()
    login.browser = AsyncMock(size=(420, 720))
    login.browser.spawn = lambda work: work.close()
    login.browser.find_hub_key.return_value = SHARED_KEY
    login._token = AsyncMock(return_value=SIGN_IN_TOKEN)
    login._find_address = AsyncMock(return_value=ADDRESS)
    login._signed_in = AsyncMock(return_value=True)
    login.browser.evaluate.return_value = _accounts(ADDRESS)
    login.opened.set()
    return login


def _accounts(address: str) -> str:
    """Return Google's list of the browser's accounts with this one in it."""
    return json.dumps(["gaia.l.a.r", [["gaia.l.a", 1, "Name", address]]])


# --- Who gets in ---------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_socket_admits_only_the_person_who_started(
    socket_enabled: None,
) -> None:
    """The picture and the keys go over the socket, so the page alone is no guard."""
    module = _load()
    login = module.Login(allowed="127.0.0.1")
    ann, bob = ({"X-Remote-User-Id": name} for name in ("ann", "bob"))
    async with _client(login) as client:
        assert (await client.get("/", headers=ann)).status == 200
        with pytest.raises(aiohttp.WSServerHandshakeError) as refused:
            await client.ws_connect("/ws", headers=bob)
        assert refused.value.status == 403
        await (await client.ws_connect("/ws", headers=ann)).close()
        login.allowed = module.INGRESS_PROXY
        with pytest.raises(aiohttp.WSServerHandshakeError):
            await client.ws_connect("/ws", headers=ann)


@pytest.mark.asyncio
async def test_a_newer_page_takes_over(socket_enabled: None) -> None:
    """Only one page gets the picture; the older connection is closed."""
    login = _load().Login(allowed="127.0.0.1")
    async with _client(login) as client:
        older = await client.ws_connect("/ws")
        assert (await _hears(older))["step"] == 0
        newer = await client.ws_connect("/ws")
        async with asyncio.timeout(PATIENCE_S):
            async for _message in older:  # whatever it is told before
                pass
        assert older.closed
        assert (await _hears(newer))["step"] == 0
        assert not newer.closed
        await newer.close()


@pytest.mark.asyncio
async def test_the_page_is_not_cached(socket_enabled: None) -> None:
    """After an update of the app the browser must not show the page of the old one."""
    async with _client(_load().Login(allowed="127.0.0.1")) as client:
        answer = await client.get("/")
        assert answer.headers["Cache-Control"] == "no-store"


# --- What is logged --------------------------------------------------------------


@pytest.mark.asyncio
async def test_steps_1_and_2_log_nothing_secret(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Neither the address nor a token or key is in the log of a sign-in."""
    module = _load()
    login = _login_past_google(module, monkeypatch, spelled=ADDRESS, link=None)
    with caplog.at_level(logging.DEBUG):
        result = await login._sign_in()
    assert result["aas_token"] == ACCOUNT_TOKEN
    assert "Step 2 of 3 is done" in caplog.text
    for secret in (ADDRESS, ACCOUNT_TOKEN, SIGN_IN_TOKEN, SHARED_KEY):
        assert secret not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("typed", [SECRET, "7"])
async def test_what_is_typed_is_not_logged(
    caplog: pytest.LogCaptureFixture, typed: str
) -> None:
    """A password can arrive in one piece or key by key."""
    browser = _load().Browser()
    browser.send = AsyncMock(return_value={})
    with caplog.at_level(logging.DEBUG):
        await browser.act({"text": typed})
    assert typed in str(browser.send.call_args_list)
    assert not [r for r in caplog.records if r.name == "login"]


@pytest.mark.asyncio
async def test_an_unexpected_error_is_logged_without_its_text(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The text of an exception can quote a token, for the log and for the page."""
    login = types.SimpleNamespace(run=AsyncMock(side_effect=RuntimeError(SECRET)))
    with caplog.at_level(logging.DEBUG):
        status, message = await _load()._finish(login)
    assert status == 1
    assert "RuntimeError" in caplog.text
    assert SECRET not in caplog.text + str(message)


@pytest.mark.asyncio
async def test_a_failing_cleanup_is_logged_without_its_text(
    caplog: pytest.LogCaptureFixture,
) -> None:
    """The same for the way out, where every step still has to run."""
    fail = AsyncMock(side_effect=RuntimeError(SECRET))
    login = types.SimpleNamespace(browser=types.SimpleNamespace(stop=fail, viewer=None))
    with caplog.at_level(logging.DEBUG):
        await _load()._clean_up(login, types.SimpleNamespace(cleanup=fail))
    assert fail.await_count == 2
    assert "RuntimeError" in caplog.text
    assert SECRET not in caplog.text


# --- What Google is asked and what is taken from it -----------------------------


def test_the_token_is_exchanged_for_the_account(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """``gpsoauth`` takes three values by position; an answer may lack the token."""
    module = _load()
    answers = {"good": {"Token": ACCOUNT_TOKEN, "Email": ADDRESS}}
    calls: list[tuple[Any, ...]] = []

    def exchange(*args: Any) -> dict[str, str]:
        calls.append(args)
        return answers.get(args[1], {"Error": SECRET})

    google = types.SimpleNamespace(exchange_token=exchange)
    monkeypatch.setitem(sys.modules, "gpsoauth", google)
    with caplog.at_level(logging.DEBUG):
        assert module.exchange_token(ADDRESS, "good", 7) == (ACCOUNT_TOKEN, ADDRESS)
        assert calls == [(ADDRESS, "good", 7)]
        with pytest.raises(module.LoginFailed):
            module.exchange_token(ADDRESS, SIGN_IN_TOKEN, 7)
    assert "Google refused the sign-in" in caplog.text
    for secret in (ADDRESS, ACCOUNT_TOKEN, SIGN_IN_TOKEN, SECRET):
        assert secret not in caplog.text


@pytest.mark.parametrize(
    ("link", "opened"),
    [
        ("https://accounts.google.com/MergeSession?x=1", True),
        ("https://example.com/MergeSession", False),
        ("https://accounts.google.com.example.com/", False),
    ],
)
def test_only_a_link_to_google_is_opened(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    link: str,
    opened: bool,
) -> None:
    """The browser is sent to this link with the user watching."""
    answer = {"Auth": link, "Error": SECRET}
    google = types.SimpleNamespace(perform_oauth=lambda *_a, **_k: answer)
    monkeypatch.setitem(sys.modules, "gpsoauth", google)
    with caplog.at_level(logging.DEBUG):
        found = _load().signed_in_link(ADDRESS, ACCOUNT_TOKEN, 7)
    assert found == (link if opened else None)
    # The link signs in whoever opens it.
    for secret in (ADDRESS, ACCOUNT_TOKEN, SECRET, link):
        assert secret not in caplog.text


def test_an_error_on_the_way_to_the_link_is_logged_without_its_text(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """An error of a network library can quote the request."""

    def fails(*_args: Any, **_options: Any) -> None:
        raise OSError(SECRET)

    google = types.SimpleNamespace(perform_oauth=fails)
    monkeypatch.setitem(sys.modules, "gpsoauth", google)
    with caplog.at_level(logging.DEBUG):
        assert _load().signed_in_link(ADDRESS, ACCOUNT_TOKEN, 7) is None
    assert "No link for the browser: OSError" in caplog.text
    assert SECRET not in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize("listed", ["name@gmail.com", "na.me@googlemail.com"])
async def test_a_second_sign_in_may_use_either_spelling(
    monkeypatch: pytest.MonkeyPatch, listed: str
) -> None:
    """Google's list can name the account as typed or as Google spells it."""
    module = _load()
    login = _login_past_google(
        module, monkeypatch, spelled="Na.Me@gmail.com", link=None
    )
    login.browser.evaluate.return_value = _accounts(listed)
    assert (await login._sign_in())["shared_key"] == SHARED_KEY


@pytest.mark.asyncio
async def test_an_unreadable_account_list_does_not_end_the_sign_in() -> None:
    """Only a list that names other accounts is a reason to stop."""
    module = _load()
    login = module.Login()
    login.browser.evaluate = AsyncMock(return_value="")  # what a refusal gives
    await login._check_account(ADDRESS)
    login.browser.evaluate = AsyncMock(return_value=_accounts("bob@example.com"))
    with pytest.raises(module.LoginFailed):
        await login._check_account(ADDRESS)


def test_of_two_equal_versions_the_last_one_counts() -> None:
    """The integration's parser decides the same way."""
    from Cryptodome.Cipher import AES  # noqa: PLC0415

    from custom_components.googlefindmy.KeyBackup import vault_web_api  # noqa: PLC0415

    rows = []
    for key in (b"a" * 32, b"b" * 32):
        cipher = AES.new(bytes.fromhex(SHARED_KEY), AES.MODE_GCM, nonce=bytes(12))
        blob = bytes(12) + b"".join(cipher.encrypt_and_digest(key))
        rows.append([b64encode(blob).decode(), 1, "finder_hw", 5, None])
    payload = json.dumps([[None, None, None, None, None, rows]])
    line = json.dumps([["wrb.fr", "FAvFKc", payload, None, None, None, "generic"]])
    answer = f")]}}'\n\n{len(line)}\n{line}\n"
    found = _load().key_versions(answer, SHARED_KEY)
    parsed = vault_web_api.parse_batchexecute(answer)
    assert found == vault_web_api.to_bundle_field(parsed.entries)
    assert found["1"]["key"] == blob.hex()


# --- How it ends ----------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_sign_in_has_a_time_limit(tmp_path: Path) -> None:
    """Without one the app would wait for ever for a page nobody opens."""
    module = _load()
    assert module.TIME_LIMIT_S == 15 * 60  # as DOCS.md promises
    module.TIME_LIMIT_S = 0.01
    login = module.Login(output=tmp_path / "secrets.json")
    async with asyncio.timeout(PATIENCE_S):
        assert await module._finish(login) == (1, {"failed": "too_long"})
    assert not login.output.exists()


@pytest.mark.asyncio
async def test_a_lost_browser_ends_step_2() -> None:
    """The wait for the key is not a command, so nothing else would end it."""
    module = _load()
    browser = module.Browser()

    async def nothing_more() -> AsyncIterator[Any]:
        for message in ():
            yield message

    browser._socket = nothing_more()
    await browser._read()
    async with asyncio.timeout(PATIENCE_S):
        with pytest.raises(module.LoginFailed, match="browser_closed"):
            await browser.find_hub_key()


@pytest.mark.asyncio
async def test_closing_googles_page_ends_step_2() -> None:
    """Google's page says so when the user cancels there."""
    module = _load()
    browser = module.Browser()
    browser._results.put_nowait({"closed": True})
    async with asyncio.timeout(PATIENCE_S):
        with pytest.raises(module.LoginFailed, match="cancelled"):
            await browser.find_hub_key()


# --- What the browser may do ------------------------------------------------------


@pytest.mark.asyncio
async def test_the_browser_gives_up_the_rights_of_root(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The app needs root for /share; the browser shows foreign pages without it."""
    module = _load()
    nobody = types.SimpleNamespace(pw_uid=65534, pw_gid=65533)
    owners: list[tuple[int, int]] = []
    monkeypatch.setattr(os, "geteuid", lambda: 0)
    monkeypatch.setattr(os, "chown", lambda _path, *owner: owners.append(owner))
    monkeypatch.setattr(module.pwd, "getpwnam", lambda _name: nobody)
    start = AsyncMock(side_effect=OSError("not started in this test"))
    monkeypatch.setattr(asyncio, "create_subprocess_exec", start)
    browser = module.Browser()
    try:
        with pytest.raises(OSError, match="not started"):
            await browser.start("en")
    finally:
        await browser.stop()
    assert owners == [(65534, 65533)]
    given = start.call_args.kwargs
    assert (given["user"], given["group"], given["extra_groups"]) == (65534, 65533, [])


@asynccontextmanager
async def _page_of_google() -> AsyncIterator[tuple[Any, Any, int]]:
    """Yield the app's browser and an empty page, reachable under two origins."""
    module = _load()
    module.CHROMIUM = CHROME

    async def page(_request: Any) -> Any:
        return web.Response(text="<title>ready</title>", content_type="text/html")

    app = web.Application()
    app.add_routes([web.get("/", page)])
    browser = module.Browser(devtools_port=_free_port())
    async with test_utils.TestServer(app) as server:
        try:
            await browser.start("en")
            yield module, browser, server.port
        finally:
            await browser.stop()


async def _open(browser: Any, url: str) -> None:
    await browser.send("Page.navigate", url=url)
    async with asyncio.timeout(PATIENCE_S):
        while not await browser.evaluate(
            f"location.href === '{url}' && document.title === 'ready'"
        ):
            pass


@needs_chrome
@pytest.mark.asyncio
async def test_a_phone_keyboard_does_not_resize_googles_page(
    socket_enabled: None,
) -> None:
    """It makes the window lower while somebody types; the page keeps its size."""
    module = _load()
    module.CHROMIUM = CHROME
    login = module.Login(allowed="127.0.0.1")
    login.browser.fit = AsyncMock()
    marked = asyncio.Event()

    async def act(event: dict[str, Any]) -> None:
        if event.get("text") == "mark":
            marked.set()

    login.browser.act = act
    await login.report(step=1)
    user = module.Browser(devtools_port=_free_port())

    async def window(height: int) -> None:
        await user.send(
            "Emulation.setDeviceMetricsOverride",
            width=390, height=height, deviceScaleFactor=1, mobile=True,
        )  # fmt: skip

    async with _client(login) as client:
        try:
            await user.start("en")
            await window(700)
            await user.send("Page.navigate", url=str(client.make_url("/")))
            async with asyncio.timeout(PATIENCE_S):
                await login.opened.wait()
                while login.browser.size[1] != await user.evaluate("main.clientHeight"):
                    pass
                size = login.browser.size
                await user.evaluate("keys.focus()")
                await window(400)
                while await user.evaluate("main.clientHeight") == size[1]:
                    pass
                # A new size would leave with the next picture, before the mark.
                await user.evaluate(
                    "new Promise(done => requestAnimationFrame(() =>"
                    " requestAnimationFrame(() => { send({text: 'mark'}); done(); })))"
                )
                await marked.wait()
            assert login.browser.size == size
        finally:
            await user.stop()  # first, or its page would connect again
            if login.browser.viewer is not None:
                await login.browser.viewer.close()


@needs_chrome
@pytest.mark.asyncio
async def test_only_googles_pages_can_hand_over_keys(socket_enabled: None) -> None:
    """A page of another origin finds no ``window.mm`` to pass a key to."""
    async with _page_of_google() as (module, browser, port):
        module.ACCOUNTS = f"http://127.0.0.1:{port}"
        await browser.receive_keys()
        await _open(browser, f"http://127.0.0.1:{port}/")
        assert await browser.evaluate("typeof window.mm") == "object"
        await _open(browser, f"http://localhost:{port}/")
        assert await browser.evaluate("typeof window.mm") == "undefined"


@needs_chrome
@pytest.mark.asyncio
async def test_a_key_counts_only_from_google_and_only_when_awaited(
    socket_enabled: None,
) -> None:
    """A page can call the binding behind ``window.mm`` itself, whatever its origin."""

    async def hand_over(url: str, keys: str) -> None:
        await _open(browser, url)
        await browser.evaluate(f'gfmyResult(\'{{"keys": "{keys}"}}\')')

    async with _page_of_google() as (module, browser, port):
        module.ACCOUNTS = f"http://127.0.0.1:{port}"
        google, company = f"{module.ACCOUNTS}/", f"http://localhost:{port}/"
        await hand_over(google, "too early")  # it would wait in the queue
        await browser.receive_keys()
        await hand_over(company, "another origin")
        await _open(browser, google)
        # A frame of another origin inside a page of Google's.
        await browser.evaluate(
            "new Promise(done => { const frame = document.createElement('iframe');"
            "frame.sandbox = 'allow-scripts'; frame.onload = done; frame.srcdoc ="
            "`<script>gfmyResult('{\"keys\": \"a frame\"}')</` + 'script>';"
            "document.body.append(frame); })"
        )
        await hand_over(google, "the one")
        await browser.forget_keys()
        await hand_over(google, "too late")
        assert browser._results.get_nowait() == {"keys": "the one"}
        assert browser._results.empty()


@needs_chrome
@pytest.mark.asyncio
async def test_google_sees_an_ordinary_browser(socket_enabled: None) -> None:
    """Google turns away a browser that says it has no screen."""
    async with _page_of_google() as (_module, browser, port):
        await _open(browser, f"http://127.0.0.1:{port}/")
        agent = await browser.evaluate("navigator.userAgent")
        assert "Chrome/" in agent
        assert "Headless" not in agent
